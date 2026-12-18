#!/usr/bin/env python3
# -- coding: utf-8 --
"""
관심 종목 공시·뉴스 텔레그램 알림 봇 (GitHub Actions용)

흐름

1)	텔레그램 getUpdates 로 본인이 보낸 /list, /add, /remove 명령을 처리해 portfolio.json 에 반영
2)	DART OpenAPI 로 관심 종목의 최근 공시 수집 (corpCode.xml 자동 매핑 + 캐시, 제출인·비고 포함)
3)	Google News RSS 로 관심 종목의 최근 기사 수집 (요약문 스니펫 추출)
4)	새 항목(미발송)만 골라 Gemini 또는 OpenAI API 로 ① 공시·뉴스 요약 ② 주가 인사이트 생성
5)	텔레그램 sendMessage 로 전송 (HTML + 짧은 하이퍼링크, 4096자 초과 시 종목 블록 단위 분할)
6)	state/seen.json 에 처리 상태 저장 (워크플로우가 자동 커밋)

Gemini 모델
- 2026-12 기준 무료 티어에서 쓸 수 있는 Flash 계열을 기본 후보로 두고 순서대로 시도
- 후보가 모두 실패하면 ListModels(GET /v1beta/models)로 지금 사용 가능한 모델을 조회해
  generateContent 를 지원하는 최신 flash 계열을 동적으로 찾아 다시 시도 (모델명이 또 바뀌어도 멈추지 않음)

환경변수
- TELEGRAM_BOT_TOKEN (필수)
- TELEGRAM_CHAT_ID   (필수)
- DART_API_KEY       (공시 수집용, 없으면 공시만 건너뜀)
- GEMINI_API_KEY 또는 OPENAI_API_KEY (AI 분석용, 없으면 원문 목록만 전송)
- 선택: GEMINI_MODEL, OPENAI_MODEL, TEST_MESSAGE=true, DRY_RUN=true
"""

from future import annotations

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

BASE_DIR = Path(file).resolve().parent
PORTFOLIO_PATH = BASE_DIR / "portfolio.json"
STATE_DIR = BASE_DIR / "state"
SEEN_PATH = STATE_DIR / "seen.json"
CORP_CACHE_PATH = STATE_DIR / "corp_codes.json"

KST = timezone(timedelta(hours=9))
UTC = timezone.utc

HTTP_TIMEOUT = 20
AI_TIMEOUT = 90
USER_AGENT = "Mozilla/5.0 (compatible; StockAlertBot/1.1)"

DART_LIST_URL = "https://opendart.fss.or.kr/api/list.json"
DART_CORPCODE_URL = "https://opendart.fss.or.kr/api/corpCode.xml"
DART_VIEW_URL = "https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcept_no}"
GOOGLE_NEWS_RSS_URL = "https://news.google.com/rss/search"
NAVER_STOCK_API = "https://m.stock.naver.com/api/stock/{code}/basic"

GEMINI_API_BASE = "https://generativelanguage.googleapis.com/v1beta"

# 텔레그램 메시지 한도(4096자)에서 여유를 둔 실제 분할 기준
TELEGRAM_SPLIT_LIMIT = 4000
# 분할 시 각 메시지 끝에 붙는 " (1/3)" 자리
CHUNK_SUFFIX_RESERVE = 12

# AI 출력 토큰 한도 (Gemini 3·4 계열은 thinking 토큰도 출력에 포함되므로 넉넉히)
AI_MAX_OUTPUT_TOKENS = 8192
# 모델을 여러 개 시도할 때 전체에 쓰는 시간 한도(초). Actions 작업 시간(10분)을 넘기지 않게 함.
AI_TOTAL_BUDGET = 300

# 마지막으로 응답에 성공한 Gemini 모델 (state/seen.json 에 저장해 다음 실행에서 먼저 시도)
GEMINI_STATE: dict[str, str] = {"remembered": "", "used": ""}

SEPARATOR = "━━━━━━━━━━━━━━"

# 2026-12-17 기준, Google AI Studio 무료 티어에서 쓸 수 있는 Flash 계열 모델을 앞쪽에 둔다.
# (gemini-2.0-flash / gemini-2.5-flash / gemini-2.5-pro 는 2026-10-20 서비스 종료)
# 모두 실패하면 ListModels 로 자동 탐색하므로 이 목록이 낡아도 봇은 계속 동작한다.
DEFAULT_GEMINI_MODELS = [
    "gemini-3.8-flash",       # 최신 Flash (무료 티어 제공)
    "gemini-4-hydrogen",      # Gemini 4 계열 중 무료 티어 제공 모델
    "gemini-3.5-flash-lite",  # 빠르고 저렴한 Flash-Lite
    "gemini-3.6-flash",
    "gemini-3.1-flash-lite",
]

# 동적 탐색에서 제외할 모델 이름 토큰 (이미지·음성·영상·임베딩·특수 목적 모델)
GEMINI_MODEL_EXCLUDE_TOKENS = {
    "pro", "tts", "image", "audio", "live", "transcribe", "embedding", "embed",
    "nano", "banana", "omni", "genie", "lyria", "veo", "imagen", "robotics",
    "computer", "dialog", "medlm", "learnlm", "guard", "decision", "exp",
    "experimental", "thinking", "research", "aqa", "vision",
}

# 동적 탐색 시 한 번에 시도할 최대 모델 수 (무료 한도 보호)
MAX_DYNAMIC_MODEL_ATTEMPTS = 8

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

def esc(value: Any) -> str:
    """텔레그램 HTML 모드용 본문 이스케이프 (태그로 해석될 문자 차단)."""
    return html.escape(str(value if value is not None else ""), quote=False)

def esc_attr(value: Any) -> str:
    """HTML 속성(href)용 이스케이프."""
    return html.escape(str(value if value is not None else ""), quote=True)

def truncate_text(text: str, limit: int) -> str:
    text = str(text or "")
    if limit <= 1 or len(text) <= limit:
        return text
    return text[: max(1, limit - 1)] + "…"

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

# 메시지 한 줄: (HTML 렌더, 일반 텍스트 렌더)
Line = tuple[str, str]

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

def split_message(text: str, limit: int = TELEGRAM_SPLIT_LIMIT) -> list[str]:
    """일반 텍스트 분할 (명령 답장·테스트 알림용). 종목 블록 경계를 우선 유지."""
    limit = max(200, limit - CHUNK_SUFFIX_RESERVE)
    text = text.strip()
    if not text:
        return []
    if len(text) <= limit:
        return [text]
    separator = "\n" + SEPARATOR + "\n"
    chunks: list[str] = []
    current = ""
    for index, block in enumerate(text.split(separator)):
        piece = block if index == 0 else SEPARATOR + "\n" + block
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

def pack_blocks(blocks: list[list[Line]], limit: int = TELEGRAM_SPLIT_LIMIT) -> list[list[Line]]:
    """HTML 블록 목록을 텔레그램 길이 한도에 맞춰 나눈다.

    - 종목 블록 경계를 우선 유지하고, 한 줄은 통째로 유지하므로 HTML 태그가 잘리지 않는다.
    - 한 블록이 한도를 넘으면 그 블록만 줄 단위로 나눈다.
    """
    usable = max(200, limit - CHUNK_SUFFIX_RESERVE)
    chunks: list[list[Line]] = []
    current: list[Line] = []
    current_len = 0

    def flush() -> None:
        nonlocal current, current_len
        if current:
            chunks.append(current)
            current = []
            current_len = 0

    for block in blocks:
        block_len = sum(len(h) + 1 for h, _p in block)
        if block_len <= usable:
            if current_len + block_len > usable:
                flush()
            current.extend(block)
            current_len += block_len
            continue

        flush()
        for html_line, plain_line in block:
            if len(html_line) + 1 > usable:
                # 비정상적으로 긴 줄: 링크를 포기하고 안전하게 잘라 쓴다.
                safe_plain = truncate_text(plain_line, usable - 4)
                html_line, plain_line = esc(safe_plain), safe_plain
            line_len = len(html_line) + 1
            if current_len + line_len > usable:
                flush()
            current.append((html_line, plain_line))
            current_len += line_len
    flush()
    return chunks

def is_html_parse_error(description: str) -> bool:
    low = str(description or "").lower()
    if "parse" not in low and "entit" not in low and "tag" not in low:
        return False
    return any(
        key in low
        for key in (
            "can't parse entities",
            "cant parse entities",
            "parse entities",
            "unsupported start tag",
            "can't find end tag",
            "unexpected end tag",
            "entity",
        )
    )

class Telegram:
    def init(self, token: str, chat_id: str, dry_run: bool = False):
        self.token = token
        self.chat_id = chat_id
        self.dry_run = dry_run
        self.base = f"https://api.telegram.org/bot{token}"
        self.html_supported = True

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

    def _print_dry_run(self, text: str, index: int, total: int) -> None:
        print(
            f"\n----- [DRY RUN] 텔레그램 메시지 {index}/{total} -----\n{text}\n----- end -----",
            flush=True,
        )

    def _post(self, payload: dict[str, Any]) -> tuple[bool, str]:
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
                return True, ""
            description = str(data.get("description") or r.text[:200])
            if r.status_code == 429:
                retry_after = int((data.get("parameters") or {}).get("retry_after", 3))
                log(f"텔레그램 rate limit — {retry_after}초 후 재시도")
                time.sleep(min(max(retry_after, 1), 30))
                continue
            log(f"텔레그램 전송 실패 HTTP {r.status_code}: {description}")
            if r.status_code >= 500:
                time.sleep(2)
                continue
            return False, description
        return False, "재시도 한도 초과"

    def send_plain(self, text: str) -> bool:
        """parse_mode 없이 전송 (명령 답장·시작/테스트 알림)."""
        chunks = split_message(text)
        if not chunks:
            return True
        if self.dry_run:
            for i, chunk in enumerate(chunks):
                self._print_dry_run(chunk, i + 1, len(chunks))
            return True
        all_ok = True
        for chunk in chunks:
            ok, _desc = self._post(
                {"chat_id": self.chat_id, "text": chunk, "disable_web_page_preview": True}
            )
            if not ok:
                all_ok = False
                break
            time.sleep(0.3)
        return all_ok

    def send_rich(self, chunks: list[list[Line]]) -> bool:
        """HTML 모드로 전송. HTML 파싱 오류가 나면 그 메시지부터 일반 텍스트로 자동 폴백."""
        if not chunks:
            return True
        total = len(chunks)
        if self.dry_run:
            for i, chunk in enumerate(chunks):
                suffix = f" ({i + 1}/{total})" if total > 1 else ""
                text = "\n".join(plain for _html_line, plain in chunk) + suffix
                self._print_dry_run(text, i + 1, total)
            return True

        all_ok = True
        for i, chunk in enumerate(chunks):
            suffix = f" ({i + 1}/{total})" if total > 1 else ""
            html_text = "\n".join(html_line for html_line, _plain in chunk) + suffix
            plain_text = "\n".join(plain for _html_line, plain in chunk) + suffix

            payload, ok, desc = None, False, ""
            if self.html_supported:
                payload = {
                    "chat_id": self.chat_id,
                    "text": html_text,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                }
                ok, desc = self._post(payload)
                if not ok and is_html_parse_error(desc):
                    log("HTML 파싱 오류 — 이 메시지부터 일반 텍스트로 전환합니다.")
                    self.html_supported = False
                    ok = False
                elif not ok:
                    all_ok = False
                    break
            if not ok:
                ok, _d = self._post(
                    {"chat_id": self.chat_id, "text": plain_text, "disable_web_page_preview": True}
                )
            if not ok:
                all_ok = False
                break
            time.sleep(0.3)
        return all_ok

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
                tg.send_plain(reply)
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
                    "flr_nm": clean_text(row.get("flr_nm")),   # 제출인
                    "rm": clean_text(row.get("rm")),           # 비고
                    "corp_cls": clean_text(row.get("corp_cls")),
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
        if re.fullmatch(r"[a-z0-9&.- ]+", tl):
            # ISC, HPSP 처럼 영문 약어는 단어 경계까지 확인
            if re.search(r"(?<![a-z0-9])" + re.escape(tl) + r"(?![a-z0-9])", t):
                return True
        elif tl.replace(" ", "") in t_compact:
            return True
    return False

def extract_news_snippet(description: Any, title: str, source: str) -> str:
    """RSS <description> 의 HTML 을 걷어내고 본문 요약문만 남긴다.

    Google News RSS 는 보통 제목 링크와 언론사 이름만 담아 오므로, 그 경우 빈 문자열이 된다.
    다른 RSS(요약문을 주는 피드)로 바꿔도 그대로 쓸 수 있게 남겨 둔다.
    """
    raw = str(description or "").strip()
    if not raw:
        return ""
    text = re.sub(r"(?i)<br\s*/?>", "\n", raw)
    text = re.sub(r"<[^>]+>", " ", text)
    text = html.unescape(text)
    text = re.sub(r"https?://\S+", " ", text)
    text = clean_text(text)
    for noise in (title, source):
        noise = clean_text(noise)
        if noise:
            text = text.replace(noise, " ")
    text = clean_text(text)
    if len(re.sub(r"[^0-9A-Za-z가-힣]", "", text)) < 10:
        return ""
    return truncate_text(text, 240)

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

    r = None
    for attempt in range(3):
        r = requests.get(
            GOOGLE_NEWS_RSS_URL,
            params={"q": query, "hl": "ko", "gl": "KR", "ceid": "KR:ko"},
            headers={"User-Agent": USER_AGENT},
            timeout=HTTP_TIMEOUT,
        )
        if r.status_code == 200:
            break
        if r.status_code in (429, 500, 502, 503, 504) and attempt < 2:
            wait = 1.5 * (attempt + 1)
            log(f"뉴스 RSS HTTP {r.status_code}({name}) — {wait:.1f}초 후 재시도")
            time.sleep(wait)
            continue
        break
    if r is None or r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code if r is not None else '없음'}")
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
                "snippet": extract_news_snippet(item.findtext("description"), title, source),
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

class GeminiError(RuntimeError):
    """Gemini 호출 실패. fatal=True 면 다른 모델을 시도해도 결과가 같다(키/권한 문제)."""

    def init(self, message: str, status: int | None = None, fatal: bool = False):
        super().init(message)
        self.status = status
        self.fatal = fatal

def get_ai_provider() -> str | None:
    if os.environ.get("GEMINI_API_KEY", "").strip():
        return "gemini"
    if os.environ.get("OPENAI_API_KEY", "").strip():
        return "openai"
    return None

def gemini_api_error(r: requests.Response) -> str:
    try:
        data = r.json()
        err = data.get("error") or {}
        status = str(err.get("status") or "")
        message = str(err.get("message") or "")
        detail = " ".join(part for part in (status, message) if part)
        if detail:
            return detail.strip()
    except Exception:
        pass
    return r.text[:200]

def _is_fatal_gemini_error(description: str) -> bool:
    low = description.lower()
    if "api_key_invalid" in low or "api key expired" in low:
        return True
    return "api key" in low and ("not valid" in low or "invalid" in low or "expired" in low)

def model_tokens(model_name: str) -> list[str]:
    return [tok for tok in re.split(r"[-.]", model_name.lower()) if tok]

def _version_tuple(model_name: str) -> tuple[int, int, int]:
    nums = [int(n) for n in re.findall(r"\d+", model_name)][:3]
    while len(nums) < 3:
        nums.append(0)
    return (nums[0], nums[1], nums[2])

def rank_gemini_models(models: list[dict[str, Any]]) -> list[str]:
    """ListModels 응답에서 '지금 호출 가능한 일반 텍스트 모델'을 우선순위대로 정렬.

    우선순위: flash 계열 → 최신 버전 → (같은 버전이면) lite 보다 일반 flash → preview 뒤로.
    """
    scored: list[tuple[tuple[Any, ...], str]] = []
    for model in models:
        if not isinstance(model, dict):
            continue
        name = str(model.get("name") or "").strip()
        if not name:
            continue
        short = name.split("/", 1)[1] if "/" in name else name
        methods = model.get("supportedGenerationMethods") or []
        if "generateContent" not in methods:
            continue
        tokens = _model_tokens(short)
        if any(tok in GEMINI_MODEL_EXCLUDE_TOKENS for tok in tokens):
            continue
        is_flash = 1 if "flash" in tokens else 0
        is_lite = 1 if "lite" in tokens else 0
        is_preview = 1 if ("preview" in tokens or "latest" in tokens) else 0
        version = _version_tuple(short)
        key = (-is_flash, tuple(-v for v in version), is_lite, is_preview, short.lower())
        scored.append((key, short))
    scored.sort(key=lambda item: item[0])
    ranked: list[str] = []
    for _key, short in scored:
        if short not in ranked:
            ranked.append(short)
    return ranked

def list_gemini_models(key: str) -> list[dict[str, Any]]:
    """GET /v1beta/models — 지금 이 키로 쓸 수 있는 모델 목록."""
    models: list[dict[str, Any]] = []
    page_token = ""
    for _page in range(3):
        params: dict[str, Any] = {"key": key, "pageSize": 1000}
        if page_token:
            params["pageToken"] = page_token
        r = requests.get(f"{GEMINI_API_BASE}/models", params=params, timeout=HTTP_TIMEOUT)
        if r.status_code >= 400:
            description = gemini_api_error(r)
            raise GeminiError(
                f"HTTP {r.status_code} {description}",
                status=r.status_code,
                fatal=_is_fatal_gemini_error(description),
            )
        try:
            data = r.json()
        except Exception as exc:
            raise GeminiError(f"ListModels 응답 해석 실패: {exc}")
        batch = data.get("models") or []
        models.extend(m for m in batch if isinstance(m, dict))
        page_token = str(data.get("nextPageToken") or "")
        if not page_token:
            break
    return models

def _extract_gemini_text(data: dict[str, Any]) -> tuple[str, str]:
    """응답에서 (본문 텍스트, finishReason) 추출. thinking 파트는 제외."""
    candidates = data.get("candidates") or []
    if not candidates:
        feedback = data.get("promptFeedback") or {}
        block = str(feedback.get("blockReason") or "")
        if block:
            raise GeminiError(f"프롬프트가 차단되었습니다({block})")
        raise GeminiError("응답 후보가 없습니다")
    candidate = candidates[0] if isinstance(candidates[0], dict) else {}
    parts = (candidate.get("content") or {}).get("parts") or []
    text = "".join(
        str(part.get("text") or "")
        for part in parts
        if isinstance(part, dict) and not part.get("thought")
    ).strip()
    finish = str(candidate.get("finishReason") or "")
    return text, finish

def _gemini_generate(key: str, model: str, prompt: str, max_output_tokens: int = AI_MAX_OUTPUT_TOKENS) -> str:
    last_error = "빈 응답"
    for tokens in (max_output_tokens, max_output_tokens * 3):
        body = {
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.3, "maxOutputTokens": tokens},
        }
        r = requests.post(
            f"{GEMINI_API_BASE}/models/{model}:generateContent",
            params={"key": key},
            json=body,
            timeout=AI_TIMEOUT,
        )
        if r.status_code >= 400:
            description = gemini_api_error(r)
            raise GeminiError(
                f"HTTP {r.status_code} {description}",
                status=r.status_code,
                fatal=_is_fatal_gemini_error(description),
            )
        try:
            data = r.json()
        except Exception as exc:
            raise GeminiError(f"응답 해석 실패: {exc}")
        text, finish = _extract_gemini_text(data)
        if text:
            return text
        last_error = f"빈 응답(finishReason={finish or '없음'})"
        if finish != "MAX_TOKENS":
            break
        # thinking 토큰이 출력 한도를 다 쓴 경우: 한도를 늘려 한 번 더 시도
        time.sleep(1)
    raise GeminiError(last_error)

def call_gemini(prompt: str) -> str:
    """기본 후보 → (모두 실패 시) ListModels 동적 탐색 순으로 Gemini 를 호출한다."""
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key:
        raise RuntimeError("GEMINI_API_KEY 가 없습니다")

    preferred: list[str] = []
    for model in [
        os.environ.get("GEMINI_MODEL", "").strip(),
        GEMINI_STATE.get("remembered", "").strip(),
        *DEFAULT_GEMINI_MODELS,
    ]:
        if model and model not in preferred:
            preferred.append(model)

    errors: list[str] = []
    tried: set[str] = set()
    deadline = time.monotonic() + AI_TOTAL_BUDGET

    def try_models(models: list[str]) -> str | None:
        for model in models:
            model = str(model or "").strip()
            if not model or model in tried:
                continue
            if time.monotonic() > deadline:
                errors.append("시간 한도 초과 — 남은 모델 시도를 중단했습니다")
                log("AI 호출 시간 한도 초과 — 남은 모델 시도를 중단합니다.")
                return None
            tried.add(model)
            try:
                text = _gemini_generate(key, model, prompt)
            except GeminiError as exc:
                errors.append(f"{model}: {exc}")
                log(f"Gemini '{model}' 실패 — {exc}")
                if exc.fatal:
                    raise RuntimeError(f"Gemini 키/권한 오류: {exc}") from exc
                continue
            except Exception as exc:  # 네트워크 오류 등
                errors.append(f"{model}: {exc}")
                log(f"Gemini '{model}' 호출 예외 — {exc}")
                continue
            log(f"Gemini 모델 사용: {model}")
            GEMINI_STATE["used"] = model
            return text
        return None

    text = try_models(preferred)
    if text:
        return text

    log("기본 후보 모델이 모두 실패 — ListModels 로 지금 쓸 수 있는 모델을 자동 탐색합니다.")
    available: list[dict[str, Any]] = []
    try:
        available = list_gemini_models(key)
    except GeminiError as exc:
        errors.append(f"ListModels: {exc}")
        log(f"ListModels 실패 — {exc}")
        if exc.fatal:
            raise RuntimeError(f"Gemini 키/권한 오류: {exc}") from exc
    except Exception as exc:
        errors.append(f"ListModels: {exc}")
        log(f"ListModels 실패 — {exc}")

    dynamic_models = [m for m in rank_gemini_models(available) if m not in tried][:MAX_DYNAMIC_MODEL_ATTEMPTS]
    if dynamic_models:
        log(f"ListModels 후보: {', '.join(dynamic_models)}")
        text = try_models(dynamic_models)
        if text:
            return text
    elif available:
        errors.append("ListModels: generateContent 를 지원하는 사용 가능한 텍스트 모델이 없습니다")

    detail = " / ".join(errors[-4:]) if errors else "원인 미상"
    raise RuntimeError(f"Gemini 모델 호출 실패 — {detail}")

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
        "당신은 한국 상장 기업의 공시·뉴스를 주가 관점에서 해석하는 애널리스트입니다.",
        f"오늘은 {datetime.now(KST).strftime('%Y-%m-%d')} (KST) 입니다.",
        "아래 입력에 있는 종목만 다루고, 입력에 없는 사실·수치·전망은 절대 지어내지 마세요.",
        "",
        "출력 형식 (종목마다 정확히 이 형식으로, 다른 머리말 없이):",
        "### 종목코드",
        "[공시·뉴스 요약]",
        "- 무슨 내용인지 2~3줄로 풀어서 설명 (공시는 어떤 결정·계약·실적인지, 뉴스는 어떤 사안인지)",
        "[주가 인사이트]",
        "- 판단: 호재 / 악재 / 중립 중 하나",
        "- 이유: 한 줄 근거",
        "- 영향: 실적·수급·밸류에이션에 미칠 영향",
        "- 체크포인트: 앞으로 확인할 것 (근거가 부족하면 '추가 확인 필요')",
        "",
        "규칙:",
        "- 입력에 있는 종목 코드만 사용하세요.",
        "- 매수·매도 추천이 아니라 참고용 해석으로 쓰세요.",
        "- 종목당 8줄 이내, 전체적으로 짧고 명확한 한국어로 쓰세요.",
        "- 요약문이 없고 제목만 있는 뉴스는 제목에서 확인되는 사실만 서술하세요.",
        "",
        "===== 입력 데이터 =====",
    ]
    for detail in selected:
        stock = detail["stock"]
        lines.append("")
        lines.append(f"[{stock.get('name')} ({stock.get('code')}) · {detail['group_label']}]")
        news_total = int(detail.get("news_total") or 0)
        if detail["disclosures"]:
            lines.append(f"공시 {len(detail['disclosures'])}건:")
            for index, disc in enumerate(detail["disclosures"], 1):
                rcept_dt = str(disc.get("rcept_dt") or "-").strip()
                if len(rcept_dt) == 8 and rcept_dt.isdigit():
                    rcept_dt = f"{rcept_dt[:4]}-{rcept_dt[4:6]}-{rcept_dt[6:8]}"
                parts = [f"접수일 {rcept_dt}", f"공시명: {disc['report_nm']}"]
                if disc.get("flr_nm"):
                    parts.append(f"제출인: {disc['flr_nm']}")
                if disc.get("rm"):
                    parts.append(f"비고: {disc['rm']}")
                lines.append(f"  {index}) " + " | ".join(parts))
        if detail["news"]:
            shown = len(detail["news"])
            head = f"뉴스 {shown}건"
            if news_total > shown:
                head += f" (최근 {detail['news_lookback_hours']}시간 관련 기사 총 {news_total}건 중 상위 {shown}건)"
            lines.append(head + ":")
            for index, news in enumerate(detail["news"], 1):
                lines.append(
                    f"  {index}) {fmt_kst(news['pub'])} | {news.get('source') or '언론사 미상'} | {news['title']}"
                )
                if news.get("snippet"):
                    lines.append(f"     요약문: {news['snippet']}")
        if not detail["disclosures"] and not detail["news"]:
            lines.append("(내용 없음)")
    return "\n".join(lines)

def parse_ai_sections(text: str) -> dict[str, str]:
    """'### 005930' 형태로 시작하는 종목별 블록을 코드 → 본문으로 파싱."""
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for raw_line in (text or "").splitlines():
        stripped = raw_line.strip()
        if stripped.startswith("#"):
            match = re.match(r"^#{1,4}\s*(\d{6})\b", stripped)
            if match:
                current = match.group(1)
                sections.setdefault(current, [])
                continue
            current = None  # 종목 코드가 아닌 머리말: 이후 줄은 어느 종목에도 붙이지 않음
            continue
        if current is not None:
            sections[current].append(raw_line)
    cleaned = {code: "\n".join(body).strip() for code, body in sections.items()}
    return {code: body for code, body in cleaned.items() if body}

# ---------------------------------------------------------------------------
# 알림 메시지 (HTML + 짧은 하이퍼링크)
# ---------------------------------------------------------------------------

def _text_line(text: str) -> Line:
    return esc(text), text

def _ai_section_lines(section: str) -> list[Line]:
    out: list[Line] = []
    for raw in section.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("[") and line.endswith("]"):
            out.append((f"<b>{esc(line)}</b>", line))
        elif line.startswith(("-", "•", "", "·")):
            body = line.lstrip("-•· ").strip()
            if body.startswith("판단"):
                out.append((f"  <b>• {esc(body)}</b>", f"  • {body}"))
            else:
                out.append(_text_line(f"  • {body}"))
        else:
            out.append(_text_line(f"  {line}"))
    return out

def build_alert_blocks(
    selected: list[dict[str, Any]],
    ai_sections: dict[str, str],
    ai_global: str | None,
    now_kst_dt: datetime,
    header_notes: list[str],
    ai_expected: bool = False,
) -> list[list[Line]]:
    """텔레그램 메시지를 블록(종목 단위) 목록으로 만든다. 각 줄은 (HTML, 일반텍스트) 쌍."""
    group_counts: dict[str, int] = {}
    for detail in selected:
        label = detail["group_label"]
        group_counts[label] = group_counts.get(label, 0) + 1
    group_summary = " · ".join(f"{label} {count}" for label, count in group_counts.items())

    blocks: list[list[Line]] = []
    header: list[Line] = [("📈 <b>관심종목 공시·뉴스 알림</b>", "📈 관심종목 공시·뉴스 알림")]
    header.append(
        _text_line(f"{now_kst_dt.strftime('%Y-%m-%d %H:%M')} KST · 새 소식 {len(selected)}종목 ({group_summary})")
    )
    for note in header_notes:
        header.append(_text_line(f"⚠️ {truncate_text(note, 200)}"))
    blocks.append(header)

    for detail in selected:
        stock = detail["stock"]
        code = str(stock["code"])
        name = str(stock.get("name") or code)
        label = str(detail["group_label"])
        block: list[Line] = [("", ""), _text_line(SEPARATOR)]
        block.append((f"<b>■ {esc(name)} ({esc(code)})</b> · {esc(label)}", f"■ {name} ({code}) · {label}"))

        if detail["disclosures"]:
            block.append(("<b>[공시]</b>", "[공시]"))
            for disc in detail["disclosures"]:
                title = f"{fmt_dart_date(disc.get('rcept_dt'))} {disc['report_nm']}".strip()
                url = str(disc.get("url") or "")
                block.append(
                    (
                        f"• {esc(title)} · <a href="{esc_attr(url)}">공시</a>",
                        f"• {title} · {url}",
                    )
                )

        if detail["news"]:
            block.append(("<b>[뉴스]</b>", "[뉴스]"))
            for news in detail["news"]:
                source = str(news.get("source") or "")
                when = fmt_kst(news["pub"], "%m/%d %H:%M")
                meta = f"{source} · {when}" if source else when
                title = str(news["title"])
                url = str(news.get("link") or "")
                block.append(
                    (
                        f"• {esc(title)} ({esc(meta)}) · <a href="{esc_attr(url)}">원문</a>",
                        f"• {title} ({meta}) · {url}",
                    )
                )
                snippet = str(news.get("snippet") or "")
                if snippet:
                    block.append(_text_line(f"  ↳ {snippet}"))

        section = ai_sections.get(code)
        if section:
            block.append(("", ""))
            block.append(("🤖 <b>AI 분석</b>", "🤖 AI 분석"))
            block.extend(_ai_section_lines(section))
        elif ai_expected and not ai_global:
            block.append(_text_line("🤖 AI 분석: (이 종목은 분석 응답이 없습니다)"))

        blocks.append(block)

    if ai_global:
        block = [("", ""), _text_line(SEPARATOR), ("🤖 <b>AI 분석</b>", "🤖 AI 분석")]
        block.extend(_ai_section_lines(ai_global))
        blocks.append(block)

    blocks.append(
        [
            ("", ""),
            _text_line("※ AI 분석은 공시·뉴스 제목·요약을 바탕으로 한 참고용 해석이며 투자 권유가 아닙니다."),
        ]
    )
    return blocks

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
    data.setdefault("gemini_model", "")
    if not isinstance(data["gemini_model"], str):
        data["gemini_model"] = ""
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
        if tg.send_plain(message):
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
                "news_total": len(items),
                "news_lookback_hours": lookback_hours,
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
        GEMINI_STATE["remembered"] = str(seen.get("gemini_model") or "").strip()
        if GEMINI_STATE["remembered"]:
            log(f"지난 실행에서 성공한 Gemini 모델을 먼저 시도: {GEMINI_STATE['remembered']}")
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
    if GEMINI_STATE.get("used"):
        seen["gemini_model"] = GEMINI_STATE["used"]

    # 7) 메시지 작성 및 전송
    blocks = build_alert_blocks(selected, ai_sections, ai_global, now_kst_dt, header_notes, ai_expected=ai_expected)
    chunks = pack_blocks(blocks)
    log(f"알림 메시지 {len(chunks)}건으로 분할 전송")
    ok = tg.send_rich(chunks)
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

if name == "main":
    sys.exit(main())
