#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
관심 종목 공시·뉴스 텔레그램 알림 봇 (GitHub Actions용)

흐름
1) 텔레그램 getUpdates 로 본인이 보낸 /list, /add, /remove 명령을 처리해 portfolio.json 에 반영
2) DART OpenAPI 로 관심 종목의 최근 공시 수집 (corpCode.xml 자동 매핑 + 캐시)
3) Google News RSS 로 관심 종목의 최근 기사 수집
4) 새 항목(미발송)만 골라 Gemini 또는 OpenAI API 로 주가 시사점 분석
5) 텔레그램 sendMessage 로 전송 (4096자 초과 시 분할, 일반 텍스트라 HTML 파싱 오류 없음)
6) state/seen.json 에 처리 상태 저장 (워크플로우가 자동 커밋)

환경변수
- TELEGRAM_BOT_TOKEN (필수)
- TELEGRAM_CHAT_ID   (필수)
- DART_API_KEY       (공시 수집용, 없으면 공시만 건너뜀)
- GEMINI_API_KEY 또는 OPENAI_API_KEY (AI 분석용, 없으면 원문 목록만 전송)
- 선택: GEMINI_MODEL, OPENAI_MODEL, TEST_MESSAGE=true, DRY_RUN=true
"""

from __future__ import annotations

import hashlib
import html
import io
import json
import math
import os
import re
import sys
import time
import zipfile
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import requests

BASE_DIR = Path(__file__).resolve().parent
PORTFOLIO_PATH = BASE_DIR / "portfolio.json"
STATE_DIR = BASE_DIR / "state"
SEEN_PATH = STATE_DIR / "seen.json"
CORP_CACHE_PATH = STATE_DIR / "corp_codes.json"

KST = timezone(timedelta(hours=9))
UTC = timezone.utc

HTTP_TIMEOUT = 20
AI_TIMEOUT = 90
USER_AGENT = "Mozilla/5.0 (compatible; StockAlertBot/1.0)"

DART_LIST_URL = "https://opendart.fss.or.kr/api/list.json"
DART_CORPCODE_URL = "https://opendart.fss.or.kr/api/corpCode.xml"
DART_VIEW_URL = "https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcept_no}"
GOOGLE_NEWS_RSS_URL = "https://news.google.com/rss/search"
NAVER_STOCK_API = "https://m.stock.naver.com/api/stock/{code}/basic"

DEFAULT_SETTINGS: dict[str, Any] = {
    "max_stocks_per_run": 6,
    "max_news_per_stock": 3,
    "max_disclosures_per_stock": 5,
    "news_lookback_hours": 24,
    "disclosure_lookback_days": 2,
    "include_routine_disclosures": False,
    "news_enabled": True,
    "disclosures_enabled": True,
    "max_seen_items": 3000,
}

# 매 실행마다 반복 통지되는 형식적인 공시(주주명부 기준일, 임원 소유상황 등)는 기본적으로 건너뜀.
# portfolio.json settings.include_routine_disclosures = true 로 모두 받을 수 있음.
ROUTINE_DISCLOSURE_PATTERNS = [
    "주주명부폐쇄",
    "임원ㆍ주요주주",
    "임원·주요주주",
    "임원,주요주주",
    "소유상황보고서",
    "소유주식변동",
    "증권발행실적보고서",
    "의결권대리행사",
    "기업설명회",
    "주식매수선택권행사",
    "지속가능경영보고서",
]


# ---------------------------------------------------------------------------
# 공통 유틸
# ---------------------------------------------------------------------------

def log(message: str) -> None:
    stamp = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{stamp} KST] {message}", flush=True)


def env_flag(name: str, default: bool = False) -> bool:
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return default
    return value.strip().lower() in ("1", "true", "yes", "y", "on")


def load_json(path: Path, default: Any) -> Any:
    try:
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return json.loads(json.dumps(default))
    except Exception as exc:  # 깨진 JSON 이라도 봇이 멈추지 않도록 기본값 사용
        log(f"JSON 읽기 실패({path.name}): {exc}")
        return json.loads(json.dumps(default))


def save_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
        f.write("\n")
    tmp.replace(path)


def clean_text(value: Any) -> str:
    text = html.unescape(str(value or ""))
    text = text.replace("\xa0", " ")
    return re.sub(r"\s+", " ", text).strip()


def parse_iso(value: Any) -> datetime | None:
    if not value or not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC)
    except Exception:
        return None


def parse_pubdate(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        dt = parsedate_to_datetime(str(value))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC)
    except Exception:
        return None


def fmt_kst(dt: datetime, pattern: str = "%m/%d %H:%M") -> str:
    return dt.astimezone(KST).strftime(pattern)


def fmt_dart_date(value: Any) -> str:
    s = str(value or "").strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[4:6]}/{s[6:8]}"
    return s


def normalize_name(value: str) -> str:
    return re.sub(r"\s+", "", str(value or "")).lower()


def cap_list(items: list[str], max_items: int) -> list[str]:
    """중복 제거(순서 유지) 후 오래된 항목부터 잘라 최대 개수 유지."""
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        if item in seen:
            continue
        seen.add(item)
        out.append(item)
    if max_items > 0 and len(out) > max_items:
        out = out[-max_items:]
    return out


# ---------------------------------------------------------------------------
# portfolio.json
# ---------------------------------------------------------------------------

def load_portfolio() -> dict[str, Any]:
    data = load_json(PORTFOLIO_PATH, {})
    if not isinstance(data, dict):
        data = {}
    groups = data.get("groups")
    if not isinstance(groups, dict):
        groups = {}
    data["groups"] = groups
    for key, group in groups.items():
        if not isinstance(group, dict):
            group = {"stocks": []}
            groups[key] = group
        group.setdefault("label", key)
        group.setdefault("enabled", True)
        if not isinstance(group.get("stocks"), list):
            group["stocks"] = []
    if "custom" not in groups:
        groups["custom"] = {"label": "직접 추가", "enabled": True, "stocks": []}
    settings = dict(DEFAULT_SETTINGS)
    if isinstance(data.get("settings"), dict):
        settings.update(data["settings"])
    data["settings"] = settings
    return data


def iter_all_stocks(portfolio: dict[str, Any]):
    for group_name, group in portfolio["groups"].items():
        for stock in group.get("stocks", []):
            if isinstance(stock, dict) and stock.get("code"):
                yield group_name, group, stock


def iter_enabled_stocks(portfolio: dict[str, Any]):
    used_codes: set[str] = set()
    for group_name, group, stock in iter_all_stocks(portfolio):
        if not group.get("enabled", True):
            continue
        if not stock.get("enabled", True):
            continue
        code = str(stock.get("code", "")).strip()
        if not code or code in used_codes:
            continue
        used_codes.add(code)
        yield group_name, group, stock


def count_stocks(group: dict[str, Any]) -> int:
    return sum(1 for s in group.get("stocks", []) if isinstance(s, dict) and s.get("code"))


def fetch_official_name(code: str) -> tuple[str | None, str]:
    """네이버 금융 공개 API 로 종목명 확인. 반환: (이름, 상태 ok|not_found|error)."""
    try:
        r = requests.get(
            NAVER_STOCK_API.format(code=code),
            headers={"User-Agent": USER_AGENT},
            timeout=10,
        )
        if r.status_code in (400, 404, 409):
            return None, "not_found"
        if r.status_code != 200:
            return None, "error"
        data = r.json()
        name = data.get("stockName")
        if name:
            return str(name).strip(), "ok"
        return None, "not_found"
    except Exception as exc:
        log(f"종목명 확인 실패({code}): {exc}")
        return None, "error"


# ---------------------------------------------------------------------------
# 텔레그램
# ---------------------------------------------------------------------------

HELP_TEXT = (
    "🤖 사용 가능한 명령어\n"
    "/list — 등록된 관심 종목 보기\n"
    "/add 종목명 종목코드 [그룹] — 종목 추가\n"
    "   예) /add 한미반도체 042700\n"
    "   그룹 지정 예) /add 카카오 035720 custom\n"
    "   그룹: core, sub_materials, custom (생략 시 custom)\n"
    "/remove 종목명 또는 종목코드 — 종목 삭제\n"
    "/help — 이 도움말\n\n"
    "명령은 봇이 다음에 실행될 때(평일 30분 주기, 최대 30분 내) portfolio.json 에 반영됩니다."
)


def _split_by_lines(text: str, limit: int) -> list[str]:
    chunks: list[str] = []
    current = ""
    for line in text.split("\n"):
        while len(line) > limit:
            if current:
                chunks.append(current)
                current = ""
            chunks.append(line[:limit])
            line = line[limit:]
        if current and len(current) + len(line) + 1 > limit:
            chunks.append(current)
            current = line
        else:
            current = f"{current}\n{line}" if current else line
    if current:
        chunks.append(current)
    return chunks


def split_message(text: str, limit: int = 4000) -> list[str]:
    """텔레그램 4096자 제한에 맞춰 분할. 종목 블록(━━━ 구분선) 경계를 우선 유지."""
    text = text.strip()
    if not text:
        return []
    if len(text) <= limit:
        return [text]
    separator = "\n━━━━━━━━━━━━━━\n"
    chunks: list[str] = []
    current = ""
    for index, block in enumerate(text.split(separator)):
        piece = block if index == 0 else "━━━━━━━━━━━━━━\n" + block
        if len(piece) > limit:
            if current:
                chunks.append(current)
                current = ""
            chunks.extend(_split_by_lines(piece, limit))
            continue
        candidate = f"{current}\n{piece}" if current else piece
        if len(candidate) > limit and current:
            chunks.append(current)
            current = piece
        else:
            current = candidate
    if current:
        chunks.append(current)
    if len(chunks) > 1:
        total = len(chunks)
        chunks = [f"{c}\n— ({i + 1}/{total})" for i, c in enumerate(chunks)]
    return chunks


class Telegram:
    def __init__(self, token: str, chat_id: str, dry_run: bool = False):
        self.token = token
        self.chat_id = chat_id
        self.dry_run = dry_run
        self.base = f"https://api.telegram.org/bot{token}"

    def get_updates(self, offset: int) -> list[dict[str, Any]]:
        params = {
            "offset": offset,
            "timeout": 0,
            "limit": 100,
            "allowed_updates": json.dumps(["message"]),
        }
        r = requests.get(f"{self.base}/getUpdates", params=params, timeout=30)
        try:
            data = r.json()
        except Exception:
            data = {}
        if not r.ok or not data.get("ok"):
            raise RuntimeError(f"HTTP {r.status_code} {data.get('description') or r.text[:200]}")
        return data.get("result") or []

    def send_text(self, text: str) -> bool:
        chunks = split_message(text)
        if not chunks:
            return True
        if self.dry_run:
            for i, chunk in enumerate(chunks):
                print(
                    f"\n----- [DRY RUN] 텔레그램 메시지 {i + 1}/{len(chunks)} -----\n"
                    f"{chunk}\n----- end -----",
                    flush=True,
                )
            return True
        all_ok = True
        for chunk in chunks:
            ok = self._send_chunk(chunk)
            all_ok = all_ok and ok
            if not ok:
                break
            time.sleep(0.3)
        return all_ok

    def _send_chunk(self, text: str) -> bool:
        # parse_mode 를 쓰지 않아 HTML/특수문자 파싱 오류가 없음
        payload = {
            "chat_id": self.chat_id,
            "text": text,
            "disable_web_page_preview": True,
        }
        for _attempt in range(3):
            try:
                r = requests.post(f"{self.base}/sendMessage", json=payload, timeout=30)
            except Exception as exc:
                log(f"텔레그램 전송 오류: {exc}")
                time.sleep(2)
                continue
            try:
                data = r.json()
            except Exception:
                data = {}
            if r.ok and data.get("ok"):
                return True
            description = data.get("description") or r.text[:200]
            if r.status_code == 429:
                retry_after = int((data.get("parameters") or {}).get("retry_after", 3))
                log(f"텔레그램 rate limit — {retry_after}초 후 재시도")
                time.sleep(min(max(retry_after, 1), 30))
                continue
            log(f"텔레그램 전송 실패 HTTP {r.status_code}: {description}")
            if r.status_code >= 500:
                time.sleep(2)
                continue
            return False
        return False


def build_list_text(portfolio: dict[str, Any]) -> str:
    lines = [f"📋 관심 종목 목록 (총 {sum(count_stocks(g) for g in portfolio['groups'].values())}종목)"]
    for group_name, group in portfolio["groups"].items():
        stocks = [s for s in group.get("stocks", []) if isinstance(s, dict)]
        group_state = "켜짐" if group.get("enabled", True) else "꺼짐"
        lines.append("")
        lines.append(f"[{group.get('label', group_name)}] 그룹 {group_state} · {len(stocks)}종목")
        if not stocks:
            lines.append("  (비어 있음)")
        for i, stock in enumerate(stocks, 1):
            mark = "✅" if stock.get("enabled", True) else "⬜"
            lines.append(f"{i}. {stock.get('name', '?')} ({stock.get('code', '?')}) {mark}")
    lines.append("")
    lines.append("✅ 켜짐 · ⬜ 꺼짐")
    return "\n".join(lines)


def handle_command(text: str, portfolio: dict[str, Any]) -> tuple[str, bool]:
    """텔레그램 명령 처리. 반환: (답장 텍스트, portfolio 변경 여부)."""
    parts = text.strip().split()
    if not parts:
        return "", False
    cmd = parts[0].split("@")[0].lower()
    args = parts[1:]

    if cmd == "/list":
        return build_list_text(portfolio), False

    if cmd in ("/help", "/start"):
        return HELP_TEXT, False

    if cmd == "/add":
        group_name = "custom"
        if len(args) >= 3 and args[-1] in portfolio["groups"] and re.fullmatch(r"[0-9A-Za-z]{6}", args[-2]):
            group_name = args[-1]
            code = args[-2].upper()
            name = " ".join(args[:-2]).strip()
        elif len(args) >= 2:
            code = args[-1].upper()
            name = " ".join(args[:-1]).strip()
        else:
            return "사용법: /add 종목명 종목코드\n예) /add 한미반도체 042700", False

        if not name or not re.fullmatch(r"[0-9A-Z]{6}", code):
            return "사용법: /add 종목명 종목코드\n예) /add 한미반도체 042700\n(종목코드는 숫자·영문 6자리)", False

        for existing_group, _group, stock in iter_all_stocks(portfolio):
            if str(stock.get("code", "")).upper() == code or normalize_name(stock.get("name", "")) == normalize_name(name):
                return f"이미 등록되어 있어요: {stock.get('name')} ({stock.get('code')}) [{portfolio['groups'][existing_group].get('label', existing_group)}]", False

        note = ""
        official_name, status = fetch_official_name(code)
        if status == "not_found":
            return f"❌ 종목코드 {code}를 국내 증시에서 찾을 수 없어요.\n6자리 코드를 다시 확인해 주세요. (예: 삼성전자 005930)", False
        if status == "ok" and official_name:
            if normalize_name(official_name) != normalize_name(name):
                note = f"입력하신 이름 대신 공식 종목명 '{official_name}'(으)로 저장했어요.\n"
            name = official_name
        else:
            note = "지금은 종목명 자동 확인을 할 수 없어 입력하신 이름으로 저장했어요.\n"

        group = portfolio["groups"][group_name]
        group.setdefault("stocks", []).append({"name": name, "code": code, "enabled": True})
        reply = f"✅ 추가했어요: {name} ({code}) → [{group.get('label', group_name)}]\n{note}다음 실행부터 이 종목의 공시·뉴스를 알려드릴게요."
        if not group.get("enabled", True):
            reply += "\n참고: 이 그룹은 현재 꺼져 있어요. portfolio.json 에서 enabled 를 true 로 바꾸면 포함됩니다."
        return reply, True

    if cmd == "/remove":
        target = " ".join(args).strip()
        if not target:
            return "사용법: /remove 종목명 또는 종목코드\n예) /remove 한미반도체  또는  /remove 042700", False
        removed: list[str] = []
        target_upper = target.upper()
        for group_name, group in portfolio["groups"].items():
            stocks = group.get("stocks", [])
            kept = []
            for stock in stocks:
                code_match = str(stock.get("code", "")).upper() == target_upper
                name_match = normalize_name(stock.get("name", "")) == normalize_name(target)
                if code_match or name_match:
                    removed.append(f"{stock.get('name')} ({stock.get('code')}) [{group.get('label', group_name)}]")
                else:
                    kept.append(stock)
            group["stocks"] = kept
        if not removed:
            return f"'{target}' 와 일치하는 종목이 없어요.\n/list 로 등록된 이름을 확인해 주세요."
        return "🗑️ 삭제했어요:\n" + "\n".join(f"- {r}" for r in removed), True

    return f"알 수 없는 명령어예요: {cmd}\n\n{HELP_TEXT}", False


def process_telegram_commands(portfolio: dict[str, Any], seen: dict[str, Any], tg: Telegram) -> tuple[bool, bool]:
    """getUpdates 로 받은 명령 처리. (portfolio_changed, seen_changed) 반환."""
    portfolio_changed = False
    seen_changed = False
    offset = int(seen.get("last_update_id", 0)) + 1
    for _ in range(5):  # 밀린 업데이트가 100개 넘게 있을 때만 반복
        try:
            updates = tg.get_updates(offset)
        except Exception as exc:
            log(f"텔레그램 getUpdates 실패: {exc}")
            break
        if not updates:
            break
        for update in updates:
            update_id = update.get("update_id")
            if isinstance(update_id, int) and update_id > int(seen.get("last_update_id", 0)):
                seen["last_update_id"] = update_id
                seen_changed = True
                offset = update_id + 1
            message = update.get("message")
            if not isinstance(message, dict):
                continue
            chat = message.get("chat") or {}
            if str(chat.get("id", "")) != str(tg.chat_id).strip():
                continue  # 본인 채팅방이 아닌 메시지는 무시
            text = str(message.get("text") or "").strip()
            if not text.startswith("/"):
                continue
            reply, changed = handle_command(text, portfolio)
            if changed:
                portfolio_changed = True
            if reply:
                tg.send_text(reply)
        if len(updates) < 100:
            break
    if portfolio_changed:
        save_json(PORTFOLIO_PATH, portfolio)
        log("portfolio.json 변경 사항 저장")
    if seen_changed:
        save_json(SEEN_PATH, seen)
    return portfolio_changed, seen_changed


# ---------------------------------------------------------------------------
# DART 공시
# ---------------------------------------------------------------------------

def parse_dart_error(content: bytes) -> str:
    text = content.decode("utf-8", errors="replace")
    try:
        root = ET.fromstring(text)
        status = root.findtext("status")
        message = root.findtext("message")
        if status or message:
            return f"{status or ''} {message or ''}".strip()
    except Exception:
        pass
    try:
        data = json.loads(text)
        return f"{data.get('status', '')} {data.get('message', '')}".strip()
    except Exception:
        return text[:200]


def download_corp_codes(api_key: str, wanted_codes: set[str]) -> dict[str, dict[str, str]]:
    """corpCode.xml(ZIP)을 받아 wanted_codes 에 해당하는 stock_code → corp_code 매핑 반환."""
    r = requests.get(DART_CORPCODE_URL, params={"crtfc_key": api_key}, timeout=90)
    if r.status_code != 200:
        raise RuntimeError(f"corpCode.xml HTTP {r.status_code}")
    content = r.content
    if content[:2] != b"PK":
        raise RuntimeError(f"corpCode.xml 오류: {parse_dart_error(content)}")
    result: dict[str, dict[str, str]] = {}
    with zipfile.ZipFile(io.BytesIO(content)) as zf:
        xml_names = [name for name in zf.namelist() if name.lower().endswith(".xml")]
        if not xml_names:
            raise RuntimeError("corpCode.xml ZIP 안에 XML 파일이 없습니다")
        with zf.open(xml_names[0]) as f:
            for _event, elem in ET.iterparse(f, events=("end",)):
                if elem.tag != "list":
                    continue
                stock_code = (elem.findtext("stock_code") or "").strip()
                if stock_code in wanted_codes:
                    result[stock_code] = {
                        "corp_code": (elem.findtext("corp_code") or "").strip(),
                        "corp_name": (elem.findtext("corp_name") or "").strip(),
                    }
                elem.clear()
    return result


def ensure_corp_codes(enabled_stocks: list[tuple[str, dict[str, Any], dict[str, Any]]], api_key: str) -> dict[str, dict[str, str]]:
    cache = load_json(CORP_CACHE_PATH, {})
    if not isinstance(cache, dict):
        cache = {}
    wanted = {str(stock["code"]) for _g, _grp, stock in enabled_stocks}
    missing = wanted - set(cache.keys())
    if missing:
        log(f"DART corpCode.xml 에서 {len(missing)}개 종목의 corp_code 조회 중...")
        fetched = download_corp_codes(api_key, missing)
        cache.update(fetched)
        save_json(CORP_CACHE_PATH, cache)
        failed = sorted(missing - set(fetched.keys()))
        if failed:
            log(f"corp_code 매핑을 찾지 못한 종목코드: {', '.join(failed)}")
    return cache


def is_routine_disclosure(report_name: str) -> bool:
    return any(pattern in report_name for pattern in ROUTINE_DISCLOSURE_PATTERNS)


def fetch_dart_list(api_key: str, corp_code: str, bgn_de: str, end_de: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for page in range(1, 4):
        r = requests.get(
            DART_LIST_URL,
            params={
                "crtfc_key": api_key,
                "corp_code": corp_code,
                "bgn_de": bgn_de,
                "end_de": end_de,
                "page_count": 50,
                "page_no": page,
                "sort": "date",
                "sort_mth": "desc",
            },
            timeout=HTTP_TIMEOUT,
        )
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code}")
        try:
            data = r.json()
        except Exception:
            raise RuntimeError(f"응답 해석 실패: {r.text[:150]}")
        status = str(data.get("status", ""))
        if status == "013":  # 조회된 데이터 없음
            break
        if status != "000":
            raise RuntimeError(f"DART {status}: {data.get('message', '')}")
        rows.extend(data.get("list") or [])
        try:
            total_page = int(data.get("total_page") or 1)
        except Exception:
            total_page = 1
        if page >= total_page:
            break
        time.sleep(0.05)
    return rows


def fetch_disclosures(
    api_key: str,
    corp_cache: dict[str, dict[str, str]],
    enabled_stocks: list[tuple[str, dict[str, Any], dict[str, Any]]],
    settings: dict[str, Any],
    now_kst_dt: datetime,
) -> tuple[dict[str, list[dict[str, Any]]], list[str]]:
    lookback_days = max(1, min(7, int(settings.get("disclosure_lookback_days", 2))))
    include_routine = bool(settings.get("include_routine_disclosures", False))
    bgn_de = (now_kst_dt.date() - timedelta(days=lookback_days - 1)).strftime("%Y%m%d")
    end_de = now_kst_dt.strftime("%Y%m%d")
    by_code: dict[str, list[dict[str, Any]]] = {}
    errors: list[str] = []

    for _group_name, _group, stock in enabled_stocks:
        code = str(stock["code"])
        info = corp_cache.get(code)
        if not info or not info.get("corp_code"):
            continue
        try:
            rows = fetch_dart_list(api_key, info["corp_code"], bgn_de, end_de)
        except Exception as exc:
            errors.append(f"{stock.get('name', code)}: {exc}")
            log(f"DART 조회 실패({stock.get('name', code)}): {exc}")
            continue
        kept: list[dict[str, Any]] = []
        seen_rcepts: set[str] = set()
        for row in rows:
            report_name = clean_text(row.get("report_nm"))
            rcept_no = str(row.get("rcept_no") or "").strip()
            if not report_name or not rcept_no or rcept_no in seen_rcepts:
                continue
            seen_rcepts.add(rcept_no)
            if not include_routine and is_routine_disclosure(report_name):
                continue
            kept.append(
                {
                    "type": "disclosure",
                    "code": code,
                    "name": stock.get("name", code),
                    "rcept_no": rcept_no,
                    "report_nm": report_name,
                    "rcept_dt": str(row.get("rcept_dt") or "").strip(),
                    "url": DART_VIEW_URL.format(rcept_no=rcept_no),
                }
            )
        by_code[code] = kept
    return by_code, errors


# ---------------------------------------------------------------------------
# Google News RSS
# ---------------------------------------------------------------------------

def title_matches(terms: list[str], excludes: list[str], title: str) -> bool:
    t = title.lower()
    for ex in excludes:
        ex_l = ex.lower().strip()
        if ex_l:
            t = t.replace(ex_l, " ")
    t_compact = t.replace(" ", "")
    for term in terms:
        tl = term.lower().strip()
        if not tl:
            continue
        if re.fullmatch(r"[a-z0-9&.\- ]+", tl):
            # ISC, HPSP 처럼 영문 약어는 단어 경계까지 확인
            if re.search(r"(?<![a-z0-9])" + re.escape(tl) + r"(?![a-z0-9])", t):
                return True
        elif tl.replace(" ", "") in t_compact:
            return True
    return False


def news_hash(code: str, title: str) -> str:
    raw = f"{code}|{normalize_name(title)}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def fetch_news_for_stock(stock: dict[str, Any], settings: dict[str, Any], now_utc: datetime) -> list[dict[str, Any]]:
    name = str(stock["name"]).strip()
    terms = [name] + [str(a) for a in (stock.get("aliases") or []) if str(a).strip()]
    excludes = [str(e) for e in (stock.get("exclude_terms") or []) if str(e).strip()]
    lookback_hours = max(1, min(168, int(settings.get("news_lookback_hours", 24))))
    days = max(1, math.ceil(lookback_hours / 24))
    query = f'"{name}" when:{days}d'

    r = requests.get(
        GOOGLE_NEWS_RSS_URL,
        params={"q": query, "hl": "ko", "gl": "KR", "ceid": "KR:ko"},
        headers={"User-Agent": USER_AGENT},
        timeout=HTTP_TIMEOUT,
    )
    if r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code}")
    root = ET.fromstring(r.content)

    results: list[dict[str, Any]] = []
    seen_hashes: set[str] = set()
    oldest = now_utc - timedelta(hours=lookback_hours)
    newest_allowed = now_utc + timedelta(hours=2)  # 사이트 시계 오차 허용

    for item in root.findall("./channel/item"):
        title = clean_text(item.findtext("title"))
        source = clean_text(item.findtext("source"))
        link = (item.findtext("link") or "").strip()
        pub = parse_pubdate(item.findtext("pubDate"))
        if not title or not link or pub is None:
            continue
        if source and title.endswith(" - " + source):
            title = title[: -(len(source) + 3)].strip()
        if pub < oldest or pub > newest_allowed:
            continue
        if not title_matches(terms, excludes, title):
            continue
        digest = news_hash(str(stock["code"]), title)
        if digest in seen_hashes:
            continue
        seen_hashes.add(digest)
        results.append(
            {
                "type": "news",
                "code": str(stock["code"]),
                "name": name,
                "title": title,
                "source": source,
                "link": link,
                "pub": pub,
                "hash": digest,
            }
        )
    results.sort(key=lambda x: x["pub"], reverse=True)
    return results


def fetch_all_news(
    enabled_stocks: list[tuple[str, dict[str, Any], dict[str, Any]]],
    settings: dict[str, Any],
    now_utc: datetime,
) -> tuple[dict[str, list[dict[str, Any]]], list[str]]:
    by_code: dict[str, list[dict[str, Any]]] = {}
    errors: list[str] = []

    def task(stock: dict[str, Any]) -> list[dict[str, Any]]:
        return fetch_news_for_stock(stock, settings, now_utc)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(task, stock): stock for _g, _grp, stock in enabled_stocks}
        for future in as_completed(futures):
            stock = futures[future]
            code = str(stock["code"])
            try:
                by_code[code] = future.result()
            except Exception as exc:
                errors.append(f"{stock.get('name', code)}: {exc}")
                log(f"뉴스 조회 실패({stock.get('name', code)}): {exc}")
    return by_code, errors


# ---------------------------------------------------------------------------
# AI 분석 (Gemini / OpenAI)
# ---------------------------------------------------------------------------

def get_ai_provider() -> str | None:
    if os.environ.get("GEMINI_API_KEY", "").strip():
        return "gemini"
    if os.environ.get("OPENAI_API_KEY", "").strip():
        return "openai"
    return None


def call_gemini(prompt: str) -> str:
    key = os.environ["GEMINI_API_KEY"].strip()
    models: list[str] = []
    for model in [os.environ.get("GEMINI_MODEL", "").strip(), "gemini-2.5-flash", "gemini-2.0-flash"]:
        if model and model not in models:
            models.append(model)
    last_error: Exception | None = None
    for model in models:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        body = {
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.3},
        }
        try:
            r = requests.post(url, params={"key": key}, json=body, timeout=AI_TIMEOUT)
        except Exception as exc:
            last_error = exc
            continue
        if r.status_code == 404:
            last_error = RuntimeError(f"모델 {model} 없음(404)")
            continue
        if r.status_code >= 400:
            last_error = RuntimeError(f"Gemini HTTP {r.status_code}: {r.text[:200]}")
            if r.status_code in (400, 401, 403):
                break
            if r.status_code in (429, 500, 503):
                time.sleep(2)
                continue
            break
        try:
            data = r.json()
            candidates = data.get("candidates") or []
            parts = (candidates[0].get("content") or {}).get("parts") or [] if candidates else []
            text = "".join(str(p.get("text", "")) for p in parts).strip()
        except Exception as exc:
            last_error = exc
            text = ""
        if text:
            return text
        last_error = RuntimeError("Gemini 응답이 비어 있습니다")
    raise RuntimeError(str(last_error or "Gemini 호출 실패"))


def call_openai(prompt: str) -> str:
    key = os.environ["OPENAI_API_KEY"].strip()
    model = os.environ.get("OPENAI_MODEL", "").strip() or "gpt-4o-mini"
    body = {
        "model": model,
        "messages": [
            {
                "role": "system",
                "content": "당신은 한국 주식시장 애널리스트입니다. 제공된 정보만 근거로 한국어로 간결하게 분석합니다.",
            },
            {"role": "user", "content": prompt},
        ],
    }
    r = requests.post(
        "https://api.openai.com/v1/chat/completions",
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
        json=body,
        timeout=AI_TIMEOUT,
    )
    if r.status_code >= 400:
        raise RuntimeError(f"OpenAI HTTP {r.status_code}: {r.text[:200]}")
    data = r.json()
    return str((data["choices"][0]["message"].get("content") or "")).strip()


def call_ai(prompt: str) -> str:
    provider = get_ai_provider()
    if provider == "gemini":
        return call_gemini(prompt)
    if provider == "openai":
        return call_openai(prompt)
    raise RuntimeError("AI API 키가 없습니다")


def build_ai_prompt(selected: list[dict[str, Any]]) -> str:
    lines = [
        "아래는 한국 상장 관심 종목들의 새 공시와 뉴스입니다. 각 종목에 대해 주가 관점의 시사점을 한국어로 간결하게 분석하세요.",
        "",
        "출력 형식 (종목마다 정확히 이 형식으로):",
        "### 종목코드",
        "- 핵심 요약: ...",
        "- 판단: 호재 또는 악재 또는 중립 — 한 줄 이유",
        "- 주가·실적·수급 시사점: ...",
        "",
        "규칙:",
        "- 입력에 있는 종목 코드만 사용하세요. 입력에 없는 종목은 쓰지 마세요.",
        "- 입력에 없는 사실·수치·전망을 지어내지 마세요. 근거가 부족하면 '추가 확인 필요'라고 적으세요.",
        "- 매수·매도 추천이 아니라 참고용 해석으로 쓰세요.",
        "- 종목당 4줄 이내로, 전체적으로 짧고 명확하게 쓰세요.",
        "",
        "===== 입력 데이터 =====",
    ]
    for detail in selected:
        stock = detail["stock"]
        lines.append("")
        lines.append(f"[{stock.get('name')} ({stock.get('code')}) · {detail['group_label']}]")
        if detail["disclosures"]:
            lines.append("공시:")
            for disc in detail["disclosures"]:
                lines.append(f"- {disc['rcept_dt']} | {disc['report_nm']}")
        if detail["news"]:
            lines.append("뉴스:")
            for news in detail["news"]:
                lines.append(f"- {fmt_kst(news['pub'])} | {news.get('source') or '언론사 미상'} | {news['title']}")
        if not detail["disclosures"] and not detail["news"]:
            lines.append("(내용 없음)")
    return "\n".join(lines)


def parse_ai_sections(text: str) -> dict[str, str]:
    """'### 005930' 형태로 시작하는 종목별 블록을 코드 → 본문으로 파싱."""
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for raw_line in (text or "").splitlines():
        stripped = raw_line.strip()
        match = re.match(r"^#{1,4}\s*(\d{6})\b", stripped)
        if match:
            current = match.group(1)
            sections.setdefault(current, [])
            continue
        if current is not None:
            sections[current].append(raw_line)
    cleaned = {code: "\n".join(body).strip() for code, body in sections.items()}
    return {code: body for code, body in cleaned.items() if body}


# ---------------------------------------------------------------------------
# 알림 메시지
# ---------------------------------------------------------------------------

def build_alert_text(
    selected: list[dict[str, Any]],
    ai_sections: dict[str, str],
    ai_global: str | None,
    now_kst_dt: datetime,
    header_notes: list[str],
    ai_expected: bool = False,
) -> str:
    group_counts: dict[str, int] = {}
    for detail in selected:
        label = detail["group_label"]
        group_counts[label] = group_counts.get(label, 0) + 1
    group_summary = " · ".join(f"{label} {count}" for label, count in group_counts.items())

    lines = [
        "📈 관심종목 공시·뉴스 알림",
        f"{now_kst_dt.strftime('%Y-%m-%d %H:%M')} KST · 새 소식 {len(selected)}종목 ({group_summary})",
    ]
    for note in header_notes:
        lines.append(f"⚠️ {note}")

    for detail in selected:
        stock = detail["stock"]
        code = str(stock["code"])
        lines.append("")
        lines.append("━━━━━━━━━━━━━━")
        lines.append(f"■ {stock.get('name')} ({code}) · {detail['group_label']}")

        if detail["disclosures"]:
            lines.append("[공시]")
            for disc in detail["disclosures"]:
                lines.append(f"• {fmt_dart_date(disc['rcept_dt'])} {disc['report_nm']}")
                lines.append(f"  {disc['url']}")

        if detail["news"]:
            lines.append("[뉴스]")
            for news in detail["news"]:
                source = news.get("source") or ""
                when = fmt_kst(news["pub"], "%m/%d %H:%M")
                meta = f"{source} · {when}" if source else when
                lines.append(f"• {news['title']} ({meta})")
                lines.append(f"  {news['link']}")

        section = ai_sections.get(code)
        if section:
            lines.append("🤖 AI 분석")
            lines.append(section)
        elif ai_expected and not ai_global:
            lines.append("🤖 AI 분석: (이 종목은 분석 응답이 없습니다)")

    if ai_global:
        lines.append("")
        lines.append("━━━━━━━━━━━━━━")
        lines.append("🤖 AI 분석")
        lines.append(ai_global)

    lines.append("")
    lines.append("※ AI 분석은 공시·뉴스 헤드라인 기반 참고용 해석이며 투자 권유가 아닙니다.")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 상태
# ---------------------------------------------------------------------------

def load_seen() -> dict[str, Any]:
    data = load_json(SEEN_PATH, {})
    if not isinstance(data, dict):
        data = {}
    data.setdefault("last_update_id", 0)
    data.setdefault("disclosures", [])
    data.setdefault("news", [])
    data.setdefault("news_watermarks", {})
    data.setdefault("last_alert", {})
    data.setdefault("initialized", False)
    if not isinstance(data["disclosures"], list):
        data["disclosures"] = []
    if not isinstance(data["news"], list):
        data["news"] = []
    if not isinstance(data["news_watermarks"], dict):
        data["news_watermarks"] = {}
    if not isinstance(data["last_alert"], dict):
        data["last_alert"] = {}
    return data


# ---------------------------------------------------------------------------
# 메인
# ---------------------------------------------------------------------------

def main() -> int:
    now_utc = datetime.now(UTC)
    now_kst_dt = now_utc.astimezone(KST)
    dry_run = env_flag("DRY_RUN")
    test_message = env_flag("TEST_MESSAGE")

    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not dry_run and (not token or not chat_id):
        log("환경변수 TELEGRAM_BOT_TOKEN 과 TELEGRAM_CHAT_ID 가 필요합니다.")
        return 1

    tg = Telegram(token, chat_id, dry_run=dry_run)
    portfolio = load_portfolio()
    seen = load_seen()
    settings = portfolio["settings"]

    # 1) 텔레그램 명령어 (/list, /add, /remove) 처리
    if not dry_run:
        process_telegram_commands(portfolio, seen, tg)

    enabled = list(iter_enabled_stocks(portfolio))
    total_enabled = len(enabled)
    log(f"활성 종목 {total_enabled}개 · 시작")

    if total_enabled == 0:
        log("활성화된 종목이 없습니다. portfolio.json 의 groups/stocks enabled 를 확인하세요.")
        return 0

    # 설정 상태 점검 (첫 실행/테스트 메시지와 알림 헤더에 표시)
    config_warnings: list[str] = []
    if settings.get("disclosures_enabled", True) and not os.environ.get("DART_API_KEY", "").strip():
        config_warnings.append("DART_API_KEY 미설정 — 공시 조회를 건너뜁니다.")
    if not get_ai_provider():
        config_warnings.append("AI 분석 키(GEMINI_API_KEY 또는 OPENAI_API_KEY) 미설정 — AI 분석 없이 원문만 전달합니다.")

    # 2) 첫 실행 또는 수동 테스트 알림
    failed = False
    first_start = not bool(seen.get("initialized", False))
    if not dry_run and (test_message or first_start):
        if test_message:
            message = (
                "🔔 테스트 알림입니다.\n"
                f"관심종목 공시·뉴스 알림 봇 연결이 정상입니다. ({now_kst_dt.strftime('%Y-%m-%d %H:%M')} KST)\n"
                f"모니터링 종목: {total_enabled}개"
            )
        else:
            group_bits = [
                f"{group.get('label', name)} {count_stocks(group)}"
                for name, group in portfolio["groups"].items()
                if group.get("enabled", True) and count_stocks(group) > 0
            ]
            message = (
                "✅ 관심종목 공시·뉴스 알림 봇이 시작되었습니다.\n"
                f"모니터링 종목: {total_enabled}개 ({' · '.join(group_bits)})\n"
                "평일 08:00~18:00 (KST) 30분마다 새 공시·뉴스를 확인해 알려드릴게요.\n"
                "명령어: /list · /add 종목명 종목코드 · /remove 종목명"
            )
        for warning in config_warnings:
            message += f"\n⚠️ {warning}"
        if tg.send_text(message):
            seen["initialized"] = True
            if not dry_run:
                save_json(SEEN_PATH, seen)
        else:
            failed = True
            log("시작/테스트 알림 전송 실패")

    # 3) DART 공시 수집
    disclosures_by_code: dict[str, list[dict[str, Any]]] = {}
    if settings.get("disclosures_enabled", True):
        dart_key = os.environ.get("DART_API_KEY", "").strip()
        if dart_key:
            try:
                corp_cache = ensure_corp_codes(enabled, dart_key)
                disclosures_by_code, dart_errors = fetch_disclosures(dart_key, corp_cache, enabled, settings, now_kst_dt)
                if dart_errors:
                    log(f"DART 조회 오류 {len(dart_errors)}건 — 예: {dart_errors[0]}")
            except Exception as exc:
                log(f"DART 공시 조회 실패: {exc}")

    # 4) 뉴스 수집
    news_by_code: dict[str, list[dict[str, Any]]] = {}
    if settings.get("news_enabled", True):
        try:
            news_by_code, news_errors = fetch_all_news(enabled, settings, now_utc)
            if news_errors:
                log(f"뉴스 조회 오류 {len(news_errors)}건 — 예: {news_errors[0]}")
                if len(news_errors) >= total_enabled:
                    config_warnings.append("뉴스 RSS 조회가 모두 실패했습니다. 잠시 후 다시 시도해 주세요.")
        except Exception as exc:
            log(f"뉴스 수집 실패: {exc}")

    # 5) 새 항목만 선별 (중복 방지 + 공시 우선 + 오래 기다린 종목 우선 순한)
    seen_disc = set(seen.get("disclosures", []))
    seen_news = set(seen.get("news", []))
    watermarks: dict[str, str] = dict(seen.get("news_watermarks", {}))
    last_alert: dict[str, str] = dict(seen.get("last_alert", {}))

    max_stocks = max(1, min(25, int(settings.get("max_stocks_per_run", 6))))
    max_news = max(1, min(10, int(settings.get("max_news_per_stock", 3))))
    max_disc = max(1, min(10, int(settings.get("max_disclosures_per_stock", 5))))
    lookback_hours = max(1, min(168, int(settings.get("news_lookback_hours", 24))))

    group_order = {name: idx for idx, name in enumerate(portfolio["groups"].keys())}
    stock_order: dict[str, tuple[int, int]] = {}
    for group_name, group in portfolio["groups"].items():
        for stock_idx, stock in enumerate(group.get("stocks", [])):
            if isinstance(stock, dict) and stock.get("code"):
                stock_order[str(stock["code"])] = (group_order.get(group_name, 99), stock_idx)

    pending: list[dict[str, Any]] = []
    for group_name, group, stock in enabled:
        code = str(stock["code"])
        new_disc = [d for d in disclosures_by_code.get(code, []) if d["rcept_no"] not in seen_disc]
        items = news_by_code.get(code, [])
        watermark = parse_iso(watermarks.get(code))
        cutoff = (watermark - timedelta(minutes=15)) if watermark else (now_utc - timedelta(hours=lookback_hours))
        cand_news = [n for n in items if n["pub"] >= cutoff and n["hash"] not in seen_news]
        latest_pub = max((n["pub"] for n in items), default=None)
        if not new_disc and not cand_news:
            continue
        last_dt = parse_iso(last_alert.get(code)) or datetime.min.replace(tzinfo=UTC)
        gi, si = stock_order.get(code, (99, 99))
        pending.append(
            {
                "stock": stock,
                "group": group_name,
                "group_label": group.get("label", group_name),
                "disclosures": new_disc[:max_disc],
                "all_new_disclosures": new_disc,
                "news": cand_news[:max_news],
                "all_candidate_news": cand_news,
                "latest_pub": latest_pub,
                "sort_key": (0 if new_disc else 1, last_dt, gi, si),
            }
        )
    pending.sort(key=lambda d: d["sort_key"])

    # 한 실행 안에서 같은 기사가 여러 종목 제목에 걸린 경우 먼저 나오는 종목에만 표시
    selected: list[dict[str, Any]] = []
    hidden_dedup: list[dict[str, Any]] = []
    shown_titles: set[str] = set()
    for detail in pending:
        if len(selected) >= max_stocks:
            break
        filtered_news = [n for n in detail["news"] if normalize_name(n["title"]) not in shown_titles]
        if detail["disclosures"] or filtered_news:
            item = dict(detail)
            item["news"] = filtered_news
            for news_item in filtered_news:
                shown_titles.add(normalize_name(news_item["title"]))
            selected.append(item)
        else:
            # 다른 종목 블록에 이미 포함된 기사만 있던 종목: 표시하지 않되 처리 완료로 기록
            hidden_dedup.append(detail)

    if not selected:
        log("새 공시·뉴스 없음 — 보낼 알림이 없습니다.")
        return 1 if failed else 0

    consumed = len(selected) + len(hidden_dedup)
    log(
        "선택 종목: "
        + ", ".join(
            f"{d['stock'].get('name')}(공시 {len(d['disclosures'])}·뉴스 {len(d['news'])})" for d in selected
        )
        + (f" / 기사 중복으로 생략 {len(hidden_dedup)}종목" if hidden_dedup else "")
        + (f" / 대기 {len(pending) - consumed}종목은 다음 실행에서" if len(pending) > consumed else "")
    )

    # 6) AI 분석
    ai_sections: dict[str, str] = {}
    ai_global: str | None = None
    header_notes: list[str] = []
    ai_expected = False
    if get_ai_provider():
        try:
            prompt = build_ai_prompt(selected)
            ai_text = call_ai(prompt)
            ai_sections = parse_ai_sections(ai_text)
            if ai_sections:
                ai_expected = True
                missing = [
                    str(d["stock"].get("name", d["stock"]["code"]))
                    for d in selected
                    if str(d["stock"]["code"]) not in ai_sections
                ]
                if missing:
                    header_notes.append(f"일부 종목의 AI 분석이 누락되었습니다: {', '.join(missing)}")
            elif ai_text:
                ai_global = ai_text
                ai_expected = True
            else:
                header_notes.append("AI 분석 응답이 비어 있습니다.")
        except Exception as exc:
            message = f"AI 분석 호출 실패: {str(exc)[:180]}"
            log(message)
            header_notes.append(message)
    else:
        header_notes.append("AI 분석 키 미설정 — 원문 목록만 전달합니다.")
    if settings.get("disclosures_enabled", True) and not os.environ.get("DART_API_KEY", "").strip():
        header_notes.append("DART_API_KEY 미설정 — 공시 조회를 건너뜁니다.")

    # 7) 메시지 작성 및 전송
    text = build_alert_text(selected, ai_sections, ai_global, now_kst_dt, header_notes, ai_expected=ai_expected)
    ok = tg.send_text(text)
    if dry_run:
        log("[DRY RUN] 상태 파일은 변경하지 않았습니다.")
        return 0
    if not ok:
        log("텔레그램 전송 실패 — 상태를 변경하지 않았습니다. (다음 실행에서 다시 시도)")
        return 1

    # 8) 처리 상태 저장
    new_rcepts: list[str] = []
    new_hashes: list[str] = []

    def mark_processed(detail: dict[str, Any], update_last_alert: bool) -> None:
        code = str(detail["stock"]["code"])
        new_rcepts.extend(d["rcept_no"] for d in detail["all_new_disclosures"])
        new_hashes.extend(n["hash"] for n in detail["all_candidate_news"])
        latest = detail.get("latest_pub")
        if latest is not None:
            current_wm = parse_iso(watermarks.get(code))
            if current_wm is None or latest > current_wm:
                watermarks[code] = latest.isoformat()
        if update_last_alert:
            last_alert[code] = now_utc.isoformat()

    for detail in selected:
        mark_processed(detail, True)
    for detail in hidden_dedup:
        mark_processed(detail, False)

    max_seen = max(100, int(settings.get("max_seen_items", 3000)))
    seen["disclosures"] = cap_list(list(seen.get("disclosures", [])) + new_rcepts, max_seen)
    seen["news"] = cap_list(list(seen.get("news", [])) + new_hashes, max_seen)

    portfolio_codes = {str(stock["code"]) for _g, _grp, stock in iter_all_stocks(portfolio)}
    seen["news_watermarks"] = {k: v for k, v in watermarks.items() if k in portfolio_codes}
    seen["last_alert"] = {k: v for k, v in last_alert.items() if k in portfolio_codes}
    seen["initialized"] = True
    save_json(SEEN_PATH, seen)
    log(f"알림 전송 완료 · {len(selected)}종목 · seen 상태 저장")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
