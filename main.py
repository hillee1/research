#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
관심 종목 공시·뉴스 텔레그램 알림 봇 (GitHub Actions용)

흐름
1) 텔레그램 getUpdates 로 본인이 보낸 /list, /add, /remove 명령을 처리해 portfolio.json 에 반영
2) DART OpenAPI 로 관심 종목의 최근 공시 수집 (corpCode.xml 자동 매핑 + 캐시, 제출인·비고 포함)
   - 국내 상장 관계회사(stock_code 가 있는 related_companies)의 공시도 함께 수집
3) Google News RSS 로 관심 종목의 최근 기사 수집 (요약문 스니펫 추출)
   - 관계회사(고객사·경쟁사·공급사)는 portfolio.json 의 related_companies 에 정의된 검색어/언어(en·ko·both)로 수집
4) 새 항목(미발송)만 골라 중요도를 분류 (urgent / normal)
   - urgent(실적 쇼크·회계문제·계약취소·가이던스 하향·유상증자·상장폐지·거래정지·리콜·사고 등)은
     시간대와 무관하게 발견 즉시 🚨 [긴급] 헤더로 발송
   - normal 은 평일 09:00~18:00 (KST) 정기 발송 창에서만 발송하고, 그 밖의 시간에 모인 소식은
     state/seen.json 의 pending_normal 큐에 쌓아 두었다가 다음 창에 함께 발송
5) Gemini 또는 OpenAI API 로 ① 공시·뉴스 요약 ② 주가 인사이트 생성
   - 관계회사 이슈는 "어떤 관심 종목의 고객사/경쟁사/공급사인지"를 함께 넘겨 시사점을 분석
6) 텔레그램 sendMessage 로 전송 (HTML + 짧은 하이퍼링크, 4096자 초과 시 종목 블록 단위 분할)
7) state/seen.json 에 처리 상태 저장 (워크플로우가 자동 커밋)

연속 실행 (Actions 무료 한도와 무관하게 1~2분 내 즉시 발송이 필요할 때, 개인 PC/서버에서)
- python3 main.py --loop --interval 120   (120초 간격으로 계속 실행, Ctrl+C 로 중지)
- python3 main.py                         (한 번만 실행 — GitHub Actions 와 동일)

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

from __future__ import annotations

import argparse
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
from typing import Any, Callable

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
    # --- v1.2: 중요도 2단계 발송 (urgent 즉시 / normal 정기 창) ---
    "normal_window_start_hour": 9,      # 평일 정기 발송 창 시작 (KST)
    "normal_window_end_hour": 18,       # 평일 정기 발송 창 끝 (KST)
    "normal_min_gap_minutes": 25,       # 마지막 일반 발송 후 이 시간이 지나면 다음 실행에서 발송
    "pending_normal_limit": 150,        # pending_normal 큐 최대 건수 (초과 시 오래된 것부터 버림)
    "pending_normal_ttl_hours": 168,    # 큐 보관 시간 (7일) — 넘긴 항목은 버림
    "urgent_include_earnings_release": True,  # 잠정실적 공시도 긴급으로 볼지
    "urgent_keywords_extra": [],        # 사용자가 추가하는 긴급 키워드 (공시명·뉴스 제목 공통)
    "urgent_keywords_exclude": [],      # 긴급에서 빼고 싶은 키워드 (예: '목표주가')
    # --- v1.2: 관계회사 (고객사·경쟁사·공급사) ---
    "related_enabled": True,
    "max_related_per_run": 4,           # 한 알림에 담을 최대 관계회사 수
    "max_related_news_per_company": 2,  # 관계회사당 한 알림에 담을 최대 뉴스 수
    "related_news_lookback_hours": 12,  # 관계회사 뉴스 검색 기간
    "related_fetch_interval_minutes": 0,  # 0=매 실행 수집, >0 이면 해당 간격마다만 수집 (429 완화용)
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
# 중요도 분류 (urgent 즉시 발송 / normal 정기 창 발송)
# ---------------------------------------------------------------------------

URGENT = "urgent"
NORMAL = "normal"

# 공시명·뉴스 제목 매칭용 정규화: DART 공시명은 'ㆍ', '·', ',', 공백이 제각각으로 들어온다.
# (예: '단일판매ㆍ공급계약해지' / '단일판매·공급계약 해지')
MATCH_NOISE_RE = re.compile(r"[\sㆍ·・,，.。\-_/\\()\[\]{}<>'\"“”‘’]+")


def compact_match(value: Any) -> str:
    """공백·구분자를 지우고 소문자로 만든 비교용 문자열."""
    return MATCH_NOISE_RE.sub("", str(value or "")).lower()


# 공시명 기준 긴급 유형 (회계문제·계약취소·가이던스 하향·유상증자·상장폐지·거래정지·리콜·사고 등)
URGENT_DISCLOSURE_PATTERNS = [
    # 회계 문제
    "분식회계", "횡령", "배임", "감사의견거절", "의견거절", "비적정의견", "재무제표정정",
    "회계처리기준위반", "회계부정", "감사보고서정정", "내부회계관리제도비적정",
    # 자본·상장 리스크
    "유상증자", "제3자배정", "무상감자", "감자결정", "상장폐지", "상장적격성",
    "거래정지", "관리종목", "불성실공시", "파산", "회생절차", "채무불이행",
    # 계약 취소·해지, 사업 중단
    "계약해지", "계약취소", "공급계약해지", "수주취소", "납품중단",
    "영업중단", "영업정지", "가동중단", "생산중단", "공장중단",
    # 가이던스·전망 하향
    "가이던스", "전망하향", "실적전망하향",
    # 사고·리콜
    "리콜", "화재", "폭발", "중대재해",
]

# 잠정실적 공시는 숫자가 좋은지 나쁜지 목록 API 로 알 수 없다. '실적 쇼크'를 놓치지 않기 위해
# 기본값(settings.urgent_include_earnings_release = true)에서는 긴급으로 분류한다.
EARNINGS_DISCLOSURE_PATTERNS = ["잠정실적", "영업실적", "연결잠정실적"]

# 뉴스 제목·요약문 기준 긴급 키워드 (한국어 — 공백 제거 후 부분일치)
URGENT_NEWS_KEYWORDS_KO = [
    # 실적 쇼크·어닝 미스
    "어닝쇼크", "실적쇼크", "어닝미스", "실적미스", "영업이익급감", "영업이익반토막",
    "실적악화", "적자전환", "영업손실", "순손실", "대규모적자",
    # 가이던스·전망 하향
    "가이던스하향", "가이던스컷", "실적전망하향", "전망하향",
    # 회계 문제
    "분식회계", "횡령", "배임", "감사의견거절", "의견거절", "비적정의견",
    "재무제표정정", "회계부정", "회계오류", "회계조작",
    # 계약 취소·해지, 공급 중단
    "계약취소", "계약해지", "수주취소", "납품중단", "공급중단",
    # 자본·상장
    "유상증자", "상장폐지", "거래정지", "관리종목", "불성실공시", "무상감자", "감자결정",
    # 사고·리콜
    "리콜", "가동중단", "생산중단", "공장중단", "공장화재", "화재", "폭발", "중대재해", "사망사고",
    # 법적 리스크 (회사 차원의 강제 수사)
    "압수수색", "파산", "회생절차", "법정관리",
]

# 위 키워드가 잡히더라도 이런 말이 함께 있으면 긴급이 아니다(오탐 방지).
# 예) '화재안전 점검', '삼성화재'(보험사), '폭발적 성장'
URGENT_KEYWORD_NOISE = {
    "화재": ["화재안전", "화재보험", "화재예방", "화재대비", "화재훈련", "화재감시", "화재위험", "소방", "삼성화재"],
    "폭발": ["폭발적"],
    "리콜": ["리콜없음"],
    "전망하향": ["목표주가", "증권사"],
    "거래정지": ["거래정지종목"],
}

# 뉴스 제목·요약문 기준 긴급 키워드 (영어 — 단어 경계까지 확인: 'recall' ≠ 'recalled by')
URGENT_NEWS_KEYWORDS_EN = [
    # 실적 쇼크·어닝 미스
    "earnings miss", "earnings misses", "misses estimates", "missed estimates",
    "profit warning", "earnings plunge", "profit plunge", "operating loss", "net loss", "shock loss",
    # 가이던스 하향
    "guidance cut", "cuts guidance", "cut guidance", "lowers guidance", "lowered guidance",
    "slashes guidance", "guidance lowered", "weak guidance",
    # 회계 문제
    "accounting fraud", "accounting irregularities", "accounting scandal", "restatement",
    "restates results", "misstatement",
    # 계약 취소·해지
    "contract termination", "terminates contract", "contract cancelled", "contract canceled",
    "cancels order", "cancelled order", "canceled order", "order cancellation",
    "loses order", "lost order",
    # 자본·상장
    "delisting", "trading halt", "trading suspended", "halts trading",
    # 사고·리콜
    "recall", "recalls", "halts production", "production halt", "plant shutdown",
    "plant fire", "factory fire", "fab fire", "explosion",
    # 법적 리스크
    "bankruptcy", "insolvency", "raided",
]

# 평일 정기 발송 창 (09:00~18:00 KST) — cron 지연을 감안해 종료 시각 뒤 10분까지 허용
NORMAL_WINDOW_START_HOUR = 9
NORMAL_WINDOW_END_HOUR = 18
NORMAL_WINDOW_END_DELAY_MINUTES = 10
NORMAL_MIN_GAP_MINUTES = 25
# 정기 슬롯: 분이 00~09 이거나 30~39 (10분 cron 이 정시에 돌면 매번, 늦게 돌면 다음 슬롯까지 기다리지 않고
# NORMAL_MIN_GAP_MINUTES 규칙으로 이어서 발송)
NORMAL_SLOT_MINUTE_RANGES = ((0, 10), (30, 40))


def _extra_urgent_keywords(settings: dict[str, Any] | None) -> list[str]:
    settings = settings or {}
    extra = settings.get("urgent_keywords_extra") or []
    if isinstance(extra, str):
        extra = [extra]
    return [str(k) for k in extra if str(k).strip()]


def _urgent_excluded(text_compact: str, settings: dict[str, Any] | None) -> bool:
    settings = settings or {}
    exclude = settings.get("urgent_keywords_exclude") or []
    if isinstance(exclude, str):
        exclude = [exclude]
    for keyword in exclude:
        key = compact_match(keyword)
        if key and key in text_compact:
            return True
    return False


def _hit_ko(text_compact: str, keyword: str) -> bool:
    key = compact_match(keyword)
    return bool(key) and key in text_compact


def _hit_en(text_low: str, keyword: str) -> bool:
    key = str(keyword or "").lower().strip()
    if not key:
        return False
    return re.search(r"(?<![a-z])" + re.escape(key) + r"(?![a-z])", text_low) is not None


def classify_disclosure(report_nm: Any, settings: dict[str, Any] | None = None) -> tuple[str, str]:
    """공시명으로 중요도를 분류한다. 반환: (urgent|normal, 사유)"""
    settings = settings or {}
    name = compact_match(report_nm)
    if not name:
        return NORMAL, ""
    if _urgent_excluded(name, settings):
        return NORMAL, ""
    for keyword in _extra_urgent_keywords(settings):
        if _hit_ko(name, keyword):
            return URGENT, f"긴급 키워드 '{keyword}'"
    for keyword in URGENT_DISCLOSURE_PATTERNS:
        if _hit_ko(name, keyword):
            return URGENT, f"공시 유형 '{keyword}'"
    if bool(settings.get("urgent_include_earnings_release", True)):
        for keyword in EARNINGS_DISCLOSURE_PATTERNS:
            if _hit_ko(name, keyword):
                return URGENT, "실적 발표 공시"
    return NORMAL, ""


def _keyword_noisy(text_compact: str, keyword: str) -> bool:
    """긴급 키워드가 잡혔어도 오탐 문구가 함께 있으면 긴급으로 보지 않는다."""
    for noise in URGENT_KEYWORD_NOISE.get(keyword, []):
        key = compact_match(noise)
        if key and key in text_compact:
            return True
    return False


def classify_news(
    title: Any,
    snippet: Any = "",
    settings: dict[str, Any] | None = None,
) -> tuple[str, str]:
    """뉴스 제목·요약문으로 중요도를 분류한다. 반환: (urgent|normal, 사유)"""
    settings = settings or {}
    text = f"{title or ''} {snippet or ''}"
    compact = compact_match(text)
    if _urgent_excluded(compact, settings):
        return NORMAL, ""
    for keyword in _extra_urgent_keywords(settings):
        if _hit_ko(compact, keyword):
            return URGENT, f"긴급 키워드 '{keyword}'"
    low = text.lower()
    for keyword in URGENT_NEWS_KEYWORDS_KO:
        if _hit_ko(compact, keyword):
            if _keyword_noisy(compact, keyword):
                continue
            return URGENT, f"'{keyword}'"
    for keyword in URGENT_NEWS_KEYWORDS_EN:
        if _hit_en(low, keyword):
            return URGENT, f"'{keyword}'"
    return NORMAL, ""


def classify_item(item: dict[str, Any], settings: dict[str, Any] | None = None) -> tuple[str, str]:
    if item.get("type") == "disclosure":
        return classify_disclosure(item.get("report_nm"), settings)
    return classify_news(item.get("title"), item.get("snippet"), settings)


def apply_importance(item: dict[str, Any], settings: dict[str, Any] | None = None) -> dict[str, Any]:
    """항목에 importance / importance_reason 을 계산해 넣는다."""
    level, reason = classify_item(item, settings)
    item["importance"] = level
    item["importance_reason"] = reason
    return item


# ---------------------------------------------------------------------------
# 발송 시간대 판단 (평일 09:00~18:00 KST 정기 창)
# ---------------------------------------------------------------------------

def is_weekday(dt: datetime) -> bool:
    return dt.weekday() < 5


def normal_window_state(
    now_kst: datetime,
    last_normal_at: datetime | None,
    settings: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    """지금이 일반 소식을 발송해도 되는 시각인지. 반환: (열림 여부, 사람이 읽는 사유)"""
    settings = settings or {}
    start_hour = int(settings.get("normal_window_start_hour", NORMAL_WINDOW_START_HOUR))
    end_hour = int(settings.get("normal_window_end_hour", NORMAL_WINDOW_END_HOUR))
    gap_minutes = int(settings.get("normal_min_gap_minutes", NORMAL_MIN_GAP_MINUTES))

    if now_kst.tzinfo is None:
        now_kst = now_kst.replace(tzinfo=KST)
    now_kst = now_kst.astimezone(KST)
    if not is_weekday(now_kst):
        return False, f"주말 — 평일 {start_hour:02d}:00~{end_hour:02d}:00 창까지 대기"

    start = now_kst.replace(hour=start_hour, minute=0, second=0, microsecond=0)
    end = now_kst.replace(hour=end_hour, minute=0, second=0, microsecond=0) + timedelta(
        minutes=NORMAL_WINDOW_END_DELAY_MINUTES
    )
    if now_kst < start:
        return False, f"업무 시간 전 — {start_hour:02d}:00 창까지 대기"
    if now_kst >= end:
        return False, f"업무 시간 종료 — 다음 평일 {start_hour:02d}:00 창까지 대기"

    for low, high in NORMAL_SLOT_MINUTE_RANGES:
        if low <= now_kst.minute < high:
            return True, f"정기 슬롯({low:02d}~{high - 1:02d}분)"

    if last_normal_at is not None:
        if last_normal_at.tzinfo is None:
            last_normal_at = last_normal_at.replace(tzinfo=UTC)
        elapsed = (now_kst - last_normal_at.astimezone(KST)).total_seconds() / 60
        if elapsed >= gap_minutes:
            return True, f"마지막 일반 발송 후 {elapsed:.0f}분 경과"
    return False, "정기 슬롯 아님 — 다음 창까지 대기"


def item_key(item: dict[str, Any]) -> str:
    """중복 판단 키: 공시는 접수번호, 뉴스는 제목 해시."""
    if item.get("type") == "disclosure":
        return "d:" + str(item.get("rcept_no") or "")
    return "n:" + str(item.get("hash") or "")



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
    data["related_companies"] = load_related_companies(data)
    return data


RELATED_LANG_CHOICES = ("ko", "en", "both")


def _slug(value: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(value or "").lower()).strip("_")


def rel_key(company_id: str) -> str:
    """관계회사 ID → AI 응답 구분자·상태 키 (REL_NVIDIA)."""
    slug = re.sub(r"[^A-Za-z0-9]+", "_", str(company_id or "")).strip("_").upper()
    return "REL_" + (slug or "COMPANY")


def load_related_companies(data: dict[str, Any]) -> list[dict[str, Any]]:
    """portfolio.json 의 related_companies 를 정규화한다.

    형식(각 항목):
      id(생략 가능) · name · query(검색어) · relation(고객사/경쟁사/공급사) ·
      linked_stocks(종목코드 또는 종목명) · search_lang(ko/en/both) · stock_code(국내 상장사면) ·
      aliases · exclude_terms · exclude_keywords · enabled
    종목 항목에 "related": ["nvidia", "tsmc"] 를 적으면 그 종목이 자동으로 연결된다.
    """
    raw = data.get("related_companies")
    if isinstance(raw, dict):
        raw = raw.get("companies") or []
    if not isinstance(raw, list):
        return []

    name_to_code: dict[str, str] = {}
    for group in (data.get("groups") or {}).values():
        if not isinstance(group, dict):
            continue
        for stock in group.get("stocks") or []:
            if not isinstance(stock, dict) or not stock.get("code"):
                continue
            code = str(stock["code"]).strip()
            name_to_code[normalize_name(stock.get("name", ""))] = code
            name_to_code[normalize_name(code)] = code

    def to_code(value: Any) -> str:
        text = str(value or "").strip()
        if re.fullmatch(r"\d{6}", text):
            return text
        return name_to_code.get(normalize_name(text), "")

    companies: list[dict[str, Any]] = []
    used_ids: set[str] = set()
    for index, entry in enumerate(raw, 1):
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("name") or entry.get("query") or "").strip()
        query = str(entry.get("query") or name).strip()
        if not name or not query:
            continue
        base_id = _slug(entry.get("id") or query or name) or f"company{index}"
        company_id = base_id
        suffix = 2
        while company_id in used_ids:
            company_id = f"{base_id}{suffix}"
            suffix += 1
        used_ids.add(company_id)

        linked: list[str] = []
        raw_linked = entry.get("linked_stocks") or entry.get("linked") or []
        if isinstance(raw_linked, (str, int)):
            raw_linked = [raw_linked]
        for value in raw_linked:
            code = to_code(value)
            if code and code not in linked:
                linked.append(code)

        stock_code = str(entry.get("stock_code") or "").strip()
        if not re.fullmatch(r"\d{6}", stock_code):
            stock_code = ""

        lang = str(entry.get("search_lang") or "").strip().lower()
        if lang not in RELATED_LANG_CHOICES:
            lang = "ko" if stock_code else "en"

        def str_list(key: str) -> list[str]:
            value = entry.get(key) or []
            if isinstance(value, str):
                value = [value]
            return [str(item).strip() for item in value if str(item).strip()]

        companies.append(
            {
                "id": company_id,
                "key": rel_key(company_id),
                "name": name,
                "query": query,
                "relation": str(entry.get("relation") or "관계사").strip() or "관계사",
                "linked_stocks": linked,
                "stock_code": stock_code,
                "search_lang": lang,
                "aliases": str_list("aliases"),
                "exclude_terms": str_list("exclude_terms"),
                "exclude_keywords": str_list("exclude_keywords"),
                "enabled": bool(entry.get("enabled", True)),
                "note": str(entry.get("note") or "").strip(),
            }
        )

    # 종목별 "related": [id 또는 이름] 로도 연결할 수 있다.
    by_id = {company["id"]: company for company in companies}
    for group in (data.get("groups") or {}).values():
        if not isinstance(group, dict):
            continue
        for stock in group.get("stocks") or []:
            if not isinstance(stock, dict) or not stock.get("code"):
                continue
            code = str(stock["code"]).strip()
            refs = stock.get("related") or []
            if isinstance(refs, str):
                refs = [refs]
            for ref in refs:
                ref_text = str(ref or "").strip()
                if not ref_text:
                    continue
                company = by_id.get(_slug(ref_text))
                if company is None:
                    company = next(
                        (
                            c
                            for c in companies
                            if normalize_name(c["name"]) == normalize_name(ref_text)
                            or normalize_name(c["query"]) == normalize_name(ref_text)
                        ),
                        None,
                    )
                if company is not None and code not in company["linked_stocks"]:
                    company["linked_stocks"].append(code)
    return companies


def iter_related_companies(portfolio: dict[str, Any]) -> list[dict[str, Any]]:
    """수집 대상 관계회사(켜진 항목) 목록."""
    return [c for c in portfolio.get("related_companies") or [] if c.get("enabled", True)]


def stock_name_map(portfolio: dict[str, Any]) -> dict[str, str]:
    return {str(stock["code"]): str(stock.get("name") or stock["code"]) for _g, _grp, stock in iter_all_stocks(portfolio)}


def stock_meta_map(portfolio: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """종목코드 → {stock, group, group_label}"""
    meta: dict[str, dict[str, Any]] = {}
    for group_name, group in portfolio["groups"].items():
        for stock in group.get("stocks", []):
            if isinstance(stock, dict) and stock.get("code"):
                meta[str(stock["code"])] = {
                    "stock": stock,
                    "group": group_name,
                    "group_label": group.get("label", group_name),
                }
    return meta


def linked_stock_text(company: dict[str, Any], names: dict[str, str]) -> str:
    codes = [str(c) for c in company.get("linked_stocks") or [] if str(c).strip()]
    if not codes:
        return "연결 종목 없음"
    return " · ".join(f"{names.get(code, code)}({code})" for code in codes)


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
    "/list — 등록된 관심 종목 + 관계회사 연동 현황 보기\n"
    "/add 종목명 종목코드 [그룹] — 종목 추가\n"
    "   예) /add 한미반도체 042700\n"
    "   그룹 지정 예) /add 카카오 035720 custom\n"
    "   그룹: core, sub_materials, custom (생략 시 custom)\n"
    "/remove 종목명 또는 종목코드 — 종목 삭제\n"
    "/help — 이 도움말\n\n"
    "발송 규칙\n"
    "· 긴급(실적 쇼크·회계문제·계약취소·가이던스 하향·유상증자 등) — 시간대와 상관없이 즉시\n"
    "· 일반 — 평일 09:00~18:00 (KST) 정기 창에 모아서 (그 밖의 시간은 다음 창으로 대기)\n\n"
    "명령은 봇이 다음에 실행될 때(최대 10분) portfolio.json 에 반영됩니다."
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
    def __init__(self, token: str, chat_id: str, dry_run: bool = False):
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

    companies = portfolio.get("related_companies") or []
    if companies:
        names = stock_name_map(portfolio)
        enabled_companies = [c for c in companies if c.get("enabled", True)]
        counts: dict[str, int] = {}
        for company in enabled_companies:
            for part in str(company.get("relation") or "관계사").replace(",", "·").split("·"):
                key = part.strip()
                if key:
                    counts[key] = counts.get(key, 0) + 1
        summary = " · ".join(f"{key} {value}" for key, value in counts.items())
        lines.append("")
        lines.append(f"🔗 관계회사 {len(enabled_companies)}곳 (켜짐) · {summary}")
        for i, company in enumerate(enabled_companies, 1):
            mark = "✅" if company.get("enabled", True) else "⬜"
            links = linked_stock_text(company, names)
            lang = str(company.get("search_lang") or "en")
            extra = f" · {lang}"
            if company.get("stock_code"):
                extra += " · DART"
            lines.append(f"{i}. {company.get('name')} [{company.get('relation')}]{extra} {mark}")
            lines.append(f"   → {links}")
        lines.append("")
        lines.append("관계회사는 portfolio.json 의 related_companies 에서 추가·수정할 수 있어요.")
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
            return f"'{target}' 와 일치하는 종목이 없어요.\n/list 로 등록된 이름을 확인해 주세요.", False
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
            try:
                reply, changed = handle_command(text, portfolio)
            except Exception as exc:  # 명령 하나 때문에 실행 전체가 멈추지 않게
                log(f"명령 처리 실패({text.split()[0] if text.split() else text}): {exc}")
                reply, changed = "⚠️ 명령을 처리하지 못했어요. 잠시 후 다시 시도해 주세요.", False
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


def ensure_corp_codes(
    enabled_stocks: list[tuple[str, dict[str, Any], dict[str, Any]]],
    api_key: str,
    extra_codes: set[str] | None = None,
) -> dict[str, dict[str, str]]:
    cache = load_json(CORP_CACHE_PATH, {})
    if not isinstance(cache, dict):
        cache = {}
    wanted = {str(stock["code"]) for _g, _grp, stock in enabled_stocks}
    if extra_codes:
        wanted |= {str(code).strip() for code in extra_codes if str(code).strip()}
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


def fetch_related_disclosures(
    api_key: str,
    corp_cache: dict[str, dict[str, str]],
    companies: list[dict[str, Any]],
    settings: dict[str, Any],
    now_kst_dt: datetime,
) -> tuple[list[dict[str, Any]], list[str]]:
    """국내 상장 관계회사(stock_code 보유)의 DART 공시 수집."""
    lookback_days = max(1, min(7, int(settings.get("disclosure_lookback_days", 2))))
    include_routine = bool(settings.get("include_routine_disclosures", False))
    bgn_de = (now_kst_dt.date() - timedelta(days=lookback_days - 1)).strftime("%Y%m%d")
    end_de = now_kst_dt.strftime("%Y%m%d")
    items: list[dict[str, Any]] = []
    errors: list[str] = []

    for company in companies:
        stock_code = str(company.get("stock_code") or "").strip()
        if not stock_code:
            continue
        info = corp_cache.get(stock_code)
        if not info or not info.get("corp_code"):
            continue
        name = str(company.get("name") or stock_code)
        try:
            rows = fetch_dart_list(api_key, info["corp_code"], bgn_de, end_de)
        except Exception as exc:
            errors.append(f"{name}: {exc}")
            log(f"DART 조회 실패(관계회사 {name}): {exc}")
            continue
        seen_rcepts: set[str] = set()
        for row in rows:
            report_name = clean_text(row.get("report_nm"))
            rcept_no = str(row.get("rcept_no") or "").strip()
            if not report_name or not rcept_no or rcept_no in seen_rcepts:
                continue
            seen_rcepts.add(rcept_no)
            if not include_routine and is_routine_disclosure(report_name):
                continue
            items.append(
                {
                    "type": "disclosure",
                    "code": "rel:" + str(company["id"]),
                    "name": name,
                    "rcept_no": rcept_no,
                    "report_nm": report_name,
                    "rcept_dt": str(row.get("rcept_dt") or "").strip(),
                    "flr_nm": clean_text(row.get("flr_nm")),
                    "rm": clean_text(row.get("rm")),
                    "corp_cls": clean_text(row.get("corp_cls")),
                    "url": DART_VIEW_URL.format(rcept_no=rcept_no),
                    "is_related": True,
                    "related_id": str(company["id"]),
                    "related_key": str(company["key"]),
                    "related_name": name,
                    "relation": str(company.get("relation") or "관계사"),
                    "linked_stocks": [str(c) for c in company.get("linked_stocks") or []],
                }
            )
    return items, errors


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


# Google News RSS 언어별 파라미터
NEWS_LANG_PARAMS = {
    "ko": {"hl": "ko", "gl": "KR", "ceid": "KR:ko"},
    "en": {"hl": "en-US", "gl": "US", "ceid": "US:en"},
}


def fetch_google_news(
    terms: list[str],
    excludes: list[str],
    lang: str,
    lookback_hours: int,
    now_utc: datetime,
    query_override: str | None = None,
) -> list[dict[str, Any]]:
    """Google News RSS 를 검색해 '제목에 terms 가 들어간' 기사만 돌려준다.

    반환 항목: title · source · link · pub(datetime) · snippet
    """
    primary = str(query_override or (terms[0] if terms else "")).strip()
    if not primary:
        return []
    days = max(1, math.ceil(max(1, lookback_hours) / 24))
    query = f'"{primary}" when:{days}d'
    params = {"q": query, **NEWS_LANG_PARAMS.get(lang, NEWS_LANG_PARAMS["ko"])}

    r = None
    for attempt in range(3):
        r = requests.get(
            GOOGLE_NEWS_RSS_URL,
            params=params,
            headers={"User-Agent": USER_AGENT},
            timeout=HTTP_TIMEOUT,
        )
        if r.status_code == 200:
            break
        if r.status_code in (429, 500, 502, 503, 504) and attempt < 2:
            wait = 1.5 * (attempt + 1)
            log(f"뉴스 RSS HTTP {r.status_code}({primary}) — {wait:.1f}초 후 재시도")
            time.sleep(wait)
            continue
        break
    if r is None or r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code if r is not None else '없음'}")
    root = ET.fromstring(r.content)

    results: list[dict[str, Any]] = []
    seen_titles: set[str] = set()
    oldest = now_utc - timedelta(hours=max(1, lookback_hours))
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
        digest = normalize_name(title)
        if digest in seen_titles:
            continue
        seen_titles.add(digest)
        results.append(
            {
                "title": title,
                "source": source,
                "link": link,
                "pub": pub,
                "snippet": extract_news_snippet(item.findtext("description"), title, source),
            }
        )
    return results


def fetch_news_for_stock(stock: dict[str, Any], settings: dict[str, Any], now_utc: datetime) -> list[dict[str, Any]]:
    name = str(stock["name"]).strip()
    terms = [name] + [str(a) for a in (stock.get("aliases") or []) if str(a).strip()]
    excludes = [str(e) for e in (stock.get("exclude_terms") or []) if str(e).strip()]
    lookback_hours = max(1, min(168, int(settings.get("news_lookback_hours", 24))))
    entries = fetch_google_news(terms, excludes, "ko", lookback_hours, now_utc, query_override=name)

    code = str(stock["code"])
    results: list[dict[str, Any]] = []
    seen_hashes: set[str] = set()
    for entry in entries:
        digest = news_hash(code, entry["title"])
        if digest in seen_hashes:
            continue
        seen_hashes.add(digest)
        results.append(
            {
                "type": "news",
                "code": code,
                "name": name,
                "title": entry["title"],
                "source": entry["source"],
                "link": entry["link"],
                "pub": entry["pub"],
                "hash": digest,
                "snippet": entry["snippet"],
            }
        )
    results.sort(key=lambda x: x["pub"], reverse=True)
    return results


def _company_terms(company: dict[str, Any]) -> tuple[list[str], str]:
    name = str(company.get("name") or "").strip()
    query = str(company.get("query") or name).strip()
    terms: list[str] = []
    for value in [query, name, *(company.get("aliases") or [])]:
        text = str(value or "").strip()
        if text and text not in terms:
            terms.append(text)
    return terms, query


def fetch_news_for_company(
    company: dict[str, Any],
    settings: dict[str, Any],
    now_utc: datetime,
) -> list[dict[str, Any]]:
    """관계회사(고객사·경쟁사·공급사) 뉴스 수집.

    search_lang 에 따라 국문(ko)·영문(en)·둘 다(both)로 검색하고, 제목 중복은 한 번만 남긴다.
    """
    name = str(company.get("name") or company.get("query") or "").strip()
    terms, query = _company_terms(company)
    excludes = [str(e) for e in (company.get("exclude_terms") or []) if str(e).strip()]
    exclude_keywords = [compact_match(k) for k in (company.get("exclude_keywords") or []) if compact_match(k)]
    lookback_hours = max(1, min(168, int(settings.get("related_news_lookback_hours", 12))))
    lang = str(company.get("search_lang") or "en")
    langs = ["ko", "en"] if lang == "both" else [lang if lang in NEWS_LANG_PARAMS else "en"]

    code = "rel:" + str(company["id"])
    results: list[dict[str, Any]] = []
    seen_titles: set[str] = set()
    seen_hashes: set[str] = set()

    for one_lang in langs:
        try:
            entries = fetch_google_news(terms, excludes, one_lang, lookback_hours, now_utc, query_override=query)
        except Exception as exc:
            log(f"관계회사 뉴스 조회 실패({name}/{one_lang}): {exc}")
            continue
        for entry in entries:
            title = entry["title"]
            compact_title = compact_match(title)
            if any(keyword in compact_title for keyword in exclude_keywords):
                continue
            norm = normalize_name(title)
            if norm in seen_titles:
                continue
            seen_titles.add(norm)
            digest = news_hash(code, title)
            if digest in seen_hashes:
                continue
            seen_hashes.add(digest)
            results.append(
                {
                    "type": "news",
                    "code": code,
                    "name": name,
                    "title": title,
                    "source": entry["source"],
                    "link": entry["link"],
                    "pub": entry["pub"],
                    "hash": digest,
                    "snippet": entry["snippet"],
                    "lang": one_lang,
                    "is_related": True,
                    "related_id": str(company["id"]),
                    "related_key": str(company["key"]),
                    "related_name": name,
                    "relation": str(company.get("relation") or "관계사"),
                    "linked_stocks": [str(c) for c in company.get("linked_stocks") or []],
                }
            )
    results.sort(key=lambda x: x["pub"], reverse=True)
    return results


def fetch_all_related_news(
    companies: list[dict[str, Any]],
    settings: dict[str, Any],
    now_utc: datetime,
) -> tuple[list[dict[str, Any]], list[str]]:
    """관계회사 뉴스를 병렬 수집해 한 목록으로 돌려준다."""
    items: list[dict[str, Any]] = []
    errors: list[str] = []
    if not companies:
        return items, errors

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(fetch_news_for_company, company, settings, now_utc): company for company in companies}
        for future in as_completed(futures):
            company = futures[future]
            try:
                items.extend(future.result())
            except Exception as exc:
                errors.append(f"{company.get('name', company.get('id', '?'))}: {exc}")
                log(f"관계회사 뉴스 조회 실패({company.get('name', company.get('id'))}): {exc}")
    items.sort(key=lambda x: x["pub"], reverse=True)
    return items, errors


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

    def __init__(self, message: str, status: int | None = None, fatal: bool = False):
        super().__init__(message)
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


def _model_tokens(model_name: str) -> list[str]:
    return [tok for tok in re.split(r"[-_.]", model_name.lower()) if tok]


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


def _prompt_item_lines(detail: dict[str, Any], names: dict[str, str] | None = None) -> list[str]:
    """AI 프롬프트에 넣을 공시·뉴스 목록 줄."""
    lines: list[str] = []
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
            if disc.get("importance") == URGENT:
                parts.append(f"중요도: 긴급({disc.get('importance_reason') or '분류'})")
            lines.append(f"  {index}) " + " | ".join(parts))
    if detail["news"]:
        shown = len(detail["news"])
        news_total = int(detail.get("news_total") or shown)
        lookback = detail.get("news_lookback_hours")
        head = f"뉴스 {shown}건"
        if lookback and news_total > shown:
            head += f" (최근 {lookback}시간 관련 기사 총 {news_total}건 중 상위 {shown}건)"
        lines.append(head + ":")
        for index, news in enumerate(detail["news"], 1):
            parts = [fmt_kst(news["pub"]), news.get("source") or "언론사 미상", news["title"]]
            if news.get("importance") == URGENT:
                parts.append(f"긴급({news.get('importance_reason') or '분류'})")
            lines.append(f"  {index}) " + " | ".join(parts))
            if news.get("snippet"):
                lines.append(f"     요약문: {news['snippet']}")
    if not lines:
        lines.append("(내용 없음)")
    return lines


def build_ai_prompt(
    selected: list[dict[str, Any]],
    related_selected: list[dict[str, Any]] | None = None,
    urgent: bool = False,
) -> str:
    related_selected = related_selected or []
    lines = [
        "당신은 한국 상장 기업의 공시·뉴스를 주가 관점에서 해석하는 애널리스트입니다.",
        f"오늘은 {datetime.now(KST).strftime('%Y-%m-%d')} (KST) 입니다.",
        "아래 입력에 있는 종목·관계회사만 다루고, 입력에 없는 사실·수치·전망은 절대 지어내지 마세요.",
    ]
    if urgent:
        lines.append("지금은 [긴급] 알림입니다. 긴급 소식이므로 종목당 5줄 이내로 핵심만 짧게 쓰세요.")
    lines.extend(
        [
            "",
            "출력 형식 — 관심 종목 블록 (입력의 6자리 종목코드마다):",
            "### 005930",
            "[공시·뉴스 요약]",
            "- 무슨 내용인지 2~3줄로 풀어서 설명 (공시는 어떤 결정·계약·실적인지, 뉴스는 어떤 사안인지)",
            "[주가 인사이트]",
            "- 판단: 호재 / 악재 / 중립 중 하나",
            "- 이유: 한 줄 근거",
            "- 영향: 실적·수급·밸류에이션에 미칠 영향",
            "- 체크포인트: 앞으로 확인할 것 (근거가 부족하면 '추가 확인 필요')",
            "",
            "출력 형식 — 관계회사 블록 (입력의 REL_… ID 그대로):",
            "### REL_NVIDIA",
            "[관계회사 이슈 요약]",
            "- 무슨 일인지 2~3줄",
            "[관심 종목 시사점]",
            "- 영향 종목: 삼성전자(005930) — 어떤 경로(수주·공급·가격·경쟁)로 영향을 주는지",
            "- 판단: 호재 / 악재 / 중립 중 하나",
            "- 이유: 한 줄 근거",
            "- 체크포인트: 앞으로 확인할 것 (근거가 부족하면 '추가 확인 필요')",
            "",
            "규칙:",
            "- 입력에 있는 종목 코드와 REL_ ID 만 사용하세요.",
            "- 관계회사 블록은 반드시 입력에 적힌 '연결 종목'을 기준으로 시사점을 쓰세요.",
            "- 매수·매도 추천이 아니라 참고용 해석으로 쓰세요.",
            "- 종목당 8줄 이내, 전체적으로 짧고 명확한 한국어로 쓰세요.",
            "- 요약문이 없고 제목만 있는 뉴스는 제목에서 확인되는 사실만 서술하세요.",
            "",
            "===== 입력 데이터 =====",
        ]
    )

    for detail in selected:
        stock = detail["stock"]
        lines.append("")
        lines.append(f"[{stock.get('name')} ({stock.get('code')}) · {detail['group_label']}]")
        lines.extend(_prompt_item_lines(detail))

    if related_selected:
        lines.append("")
        lines.append("[관계회사 뉴스]")
        lines.append(
            "아래는 관심 종목과 연결된 고객사·경쟁사·공급사 소식입니다. "
            "각 소식이 연결된 관심 종목의 주가에 어떤 경로로 영향을 주는지 함께 분석하세요."
        )
        for detail in related_selected:
            related = detail["related"]
            linked = detail.get("linked_text") or "연결 종목 없음"
            lines.append("")
            lines.append(
                f"### {related['key']} — {related['name']} · {related['relation']} · 연결 종목: {linked}"
            )
            if related.get("query") and str(related["query"]) != str(related["name"]):
                lines.append(f"검색어: {related['query']}")
            lines.extend(_prompt_item_lines(detail))
    return "\n".join(lines)


def parse_ai_sections(text: str) -> dict[str, str]:
    """'### 005930' / '### REL_NVIDIA' 형태로 시작하는 블록을 키 → 본문으로 파싱."""
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for raw_line in (text or "").splitlines():
        stripped = raw_line.strip()
        if stripped.startswith("#"):
            match = re.match(r"^#{1,4}\s*\[?\s*((?:\d{6})|(?i:REL_[a-z0-9_]+))", stripped)
            if match:
                key = match.group(1)
                if key.upper().startswith("REL_"):
                    key = key.upper()
                current = key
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
        elif line.startswith(("-", "•", "*", "·")):
            body = line.lstrip("-•*· ").strip()
            if body.startswith("판단"):
                out.append((f"  <b>• {esc(body)}</b>", f"  • {body}"))
            else:
                out.append(_text_line(f"  • {body}"))
        else:
            out.append(_text_line(f"  {line}"))
    return out


def _item_prefix(item: dict[str, Any]) -> str:
    return "🚨 " if item.get("importance") == URGENT else ""


def _urgent_reason_text(items: list[dict[str, Any]]) -> str:
    reasons: list[str] = []
    for item in items:
        if item.get("importance") != URGENT:
            continue
        reason = str(item.get("importance_reason") or "중요도 높음")
        if reason not in reasons:
            reasons.append(reason)
    return " · ".join(reasons)


def _detail_item_lines(
    detail: dict[str, Any],
    ai_section: str | None,
    ai_expected: bool,
    ai_global: str | None,
) -> list[Line]:
    """한 종목(또는 관계회사) 안의 공시·뉴스 + AI 분석 줄."""
    lines: list[Line] = []
    if detail["disclosures"]:
        lines.append(("<b>[공시]</b>", "[공시]"))
        for disc in detail["disclosures"]:
            title = f"{_item_prefix(disc)}{fmt_dart_date(disc.get('rcept_dt'))} {disc['report_nm']}".strip()
            url = str(disc.get("url") or "")
            lines.append(
                (
                    f"• {esc(title)} · <a href=\"{esc_attr(url)}\">공시</a>",
                    f"• {title} · {url}",
                )
            )
    if detail["news"]:
        lines.append(("<b>[뉴스]</b>", "[뉴스]"))
        for news in detail["news"]:
            source = str(news.get("source") or "")
            when = fmt_kst(news["pub"], "%m/%d %H:%M")
            meta = f"{source} · {when}" if source else when
            title = f"{_item_prefix(news)}{news['title']}"
            url = str(news.get("link") or "")
            lines.append(
                (
                    f"• {esc(title)} ({esc(meta)}) · <a href=\"{esc_attr(url)}\">원문</a>",
                    f"• {title} ({meta}) · {url}",
                )
            )
            snippet = str(news.get("snippet") or "")
            if snippet:
                lines.append(_text_line(f"  ↳ {snippet}"))

    if ai_section:
        lines.append(("", ""))
        lines.append(("🤖 <b>AI 분석</b>", "🤖 AI 분석"))
        lines.extend(_ai_section_lines(ai_section))
    elif ai_expected and not ai_global:
        lines.append(_text_line("🤖 AI 분석: (이 블록은 분석 응답이 없습니다)"))
    return lines


def build_alert_blocks(
    selected: list[dict[str, Any]],
    ai_sections: dict[str, str],
    ai_global: str | None,
    now_kst_dt: datetime,
    header_notes: list[str],
    ai_expected: bool = False,
    related_selected: list[dict[str, Any]] | None = None,
    urgent: bool = False,
) -> list[list[Line]]:
    """텔레그램 메시지를 블록(종목·관계회사 단위) 목록으로 만든다. 각 줄은 (HTML, 일반텍스트) 쌍."""
    related_selected = related_selected or []
    group_counts: dict[str, int] = {}
    for detail in selected:
        label = detail["group_label"]
        group_counts[label] = group_counts.get(label, 0) + 1
    group_summary = " · ".join(f"{label} {count}" for label, count in group_counts.items())

    blocks: list[list[Line]] = []
    if urgent:
        header: list[Line] = [("🚨 <b>[긴급] 관심종목 속보</b>", "🚨 [긴급] 관심종목 속보")]
    else:
        header = [("📈 <b>관심종목 공시·뉴스 알림</b>", "📈 관심종목 공시·뉴스 알림")]

    summary_bits = []
    if selected:
        summary_bits.append(f"새 소식 {len(selected)}종목")
        summary_bits.append(f"({group_summary})")
    if related_selected:
        if summary_bits:
            summary_bits.append(f"· 관계회사 {len(related_selected)}곳")
        else:
            summary_bits.append(f"관계회사 {len(related_selected)}곳")
    header.append(_text_line(f"{now_kst_dt.strftime('%Y-%m-%d %H:%M')} KST · " + " ".join(summary_bits)))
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
        reason = _urgent_reason_text(list(detail["disclosures"]) + list(detail["news"]))
        if reason:
            block.append(_text_line(f"🚨 긴급 사유: {reason}"))
        block.extend(_detail_item_lines(detail, ai_sections.get(code), ai_expected, ai_global))
        blocks.append(block)

    for detail in related_selected:
        related = detail["related"]
        key = str(related.get("key") or "")
        name = str(related.get("name") or "")
        relation = str(related.get("relation") or "관계사")
        block = [("", ""), _text_line(SEPARATOR)]
        block.append((f"🔗 <b>관계회사 · {esc(name)}</b> · {esc(relation)}", f"🔗 관계회사 · {name} · {relation}"))
        linked = str(detail.get("linked_text") or "")
        if linked:
            block.append(_text_line(f"   → 영향 종목: {linked}"))
        reason = _urgent_reason_text(list(detail["disclosures"]) + list(detail["news"]))
        if reason:
            block.append(_text_line(f"🚨 긴급 사유: {reason}"))
        block.extend(_detail_item_lines(detail, ai_sections.get(key), ai_expected, ai_global))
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
# 일반(normal) 소식 대기 큐 — 업무 시간 외에 모인 일반 소식은 pending_normal 에 쌓아 둔다
# ---------------------------------------------------------------------------

def serialize_pending_item(item: dict[str, Any], now_utc: datetime) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "key": item_key(item),
        "type": item.get("type"),
        "code": item.get("code"),
        "name": item.get("name"),
        "importance": item.get("importance", NORMAL),
        "importance_reason": item.get("importance_reason", ""),
        "queued_at": now_utc.isoformat(),
        "is_related": bool(item.get("is_related")),
        "related_id": item.get("related_id", ""),
        "related_key": item.get("related_key", ""),
        "related_name": item.get("related_name", ""),
        "relation": item.get("relation", ""),
        "linked_stocks": [str(code) for code in item.get("linked_stocks") or []],
        "group_label": item.get("group_label", ""),
    }
    if item.get("type") == "disclosure":
        for field in ("rcept_no", "report_nm", "rcept_dt", "flr_nm", "rm", "corp_cls", "url"):
            payload[field] = item.get(field, "")
    else:
        for field in ("title", "source", "link", "snippet", "hash", "lang"):
            payload[field] = item.get(field, "")
        pub = item.get("pub")
        payload["pub"] = pub.isoformat() if isinstance(pub, datetime) else str(pub or "")
    return payload


def deserialize_pending_item(payload: dict[str, Any]) -> dict[str, Any]:
    item = {k: v for k, v in payload.items() if k not in ("key", "queued_at")}
    if item.get("type") != "disclosure":
        item["pub"] = (
            parse_iso(payload.get("pub"))
            or parse_iso(payload.get("queued_at"))
            or datetime.now(UTC).replace(microsecond=0)
        )
        if not item.get("hash"):
            item["hash"] = str(payload.get("key") or "")[2:]
    return item


def prune_pending_normal(
    pending: list[dict[str, Any]],
    settings: dict[str, Any],
    now_utc: datetime,
    valid_codes: set[str] | None = None,
) -> list[dict[str, Any]]:
    """큐를 정리한다: 중복·사라진 종목·보관 기한 초과·상한 초과 제거."""
    limit = max(10, int(settings.get("pending_normal_limit", DEFAULT_SETTINGS["pending_normal_limit"])))
    ttl_hours = max(1, int(settings.get("pending_normal_ttl_hours", DEFAULT_SETTINGS["pending_normal_ttl_hours"])))
    cutoff = now_utc - timedelta(hours=ttl_hours)
    kept: list[dict[str, Any]] = []
    keys: set[str] = set()
    for entry in pending or []:
        if not isinstance(entry, dict):
            continue
        key = str(entry.get("key") or "") or item_key(deserialize_pending_item(entry))
        if not key or key == "d:" or key == "n:" or key in keys:
            continue
        code = str(entry.get("code") or "")
        if valid_codes is not None and code and code not in valid_codes:
            continue
        queued = parse_iso(entry.get("queued_at"))
        if queued is not None and queued < cutoff:
            continue
        cleaned = dict(entry)
        cleaned["key"] = key
        kept.append(cleaned)
        keys.add(key)
    if len(kept) > limit:
        kept = kept[-limit:]
    return kept


def queue_normal_items(
    seen: dict[str, Any],
    items: list[dict[str, Any]],
    settings: dict[str, Any],
    now_utc: datetime,
    valid_codes: set[str] | None = None,
) -> int:
    """새 일반 소식을 pending_normal 큐에 넣는다(종목·종류별 상한 적용). 반환: 추가 건수."""
    pending = [entry for entry in (seen.get("pending_normal") or []) if isinstance(entry, dict)]
    pending = prune_pending_normal(pending, settings, now_utc, valid_codes)
    existing = {str(entry.get("key") or "") for entry in pending}
    max_news = max(1, min(10, int(settings.get("max_news_per_stock", 3))))
    max_disc = max(1, min(10, int(settings.get("max_disclosures_per_stock", 5))))
    counts: dict[tuple[str, str], int] = {}
    for entry in pending:
        bucket = (str(entry.get("code") or ""), str(entry.get("type") or ""))
        counts[bucket] = counts.get(bucket, 0) + 1

    added = 0

    def queue_sort_key(item: dict[str, Any]):
        pub = item.get("pub")
        if isinstance(pub, datetime):
            return (0, -pub.timestamp())
        return (1, str(item.get("rcept_dt") or ""))

    ordered = sorted(items, key=queue_sort_key)
    for item in ordered:
        key = item_key(item)
        if not key or key.endswith(":") or key in existing:
            continue
        bucket = (str(item.get("code") or ""), str(item.get("type") or ""))
        cap = max_news if item.get("type") == "news" else max_disc
        if counts.get(bucket, 0) >= cap:
            continue
        pending.append(serialize_pending_item(item, now_utc))
        existing.add(key)
        counts[bucket] = counts.get(bucket, 0) + 1
        added += 1
    seen["pending_normal"] = prune_pending_normal(pending, settings, now_utc, valid_codes)
    return added


def group_details_from_items(
    items: list[dict[str, Any]],
    portfolio: dict[str, Any],
    settings: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """평평한 항목 목록 → (종목 detail 목록, 관계회사 detail 목록)."""
    settings = settings or {}
    meta = stock_meta_map(portfolio)
    names = stock_name_map(portfolio)
    companies = {str(c.get("id")): c for c in portfolio.get("related_companies") or []}
    stocks: dict[str, dict[str, Any]] = {}
    related: dict[str, dict[str, Any]] = {}

    for item in items:
        is_disclosure = item.get("type") == "disclosure"
        if item.get("is_related"):
            company_id = str(item.get("related_id") or "")
            if not company_id:
                continue
            bucket = related.get(company_id)
            if bucket is None:
                company = companies.get(company_id) or {}
                linked = [str(c) for c in (company.get("linked_stocks") or item.get("linked_stocks") or [])]
                bucket = {
                    "related": {
                        "id": company_id,
                        "key": str(item.get("related_key") or company.get("key") or rel_key(company_id)),
                        "name": str(item.get("related_name") or company.get("name") or company_id),
                        "relation": str(item.get("relation") or company.get("relation") or "관계사"),
                        "query": str(company.get("query") or ""),
                        "linked_stocks": linked,
                    },
                    "disclosures": [],
                    "news": [],
                    "linked_text": " · ".join(
                        f"{names[code]}({code})" if code in names else code for code in linked
                    ),
                }
                related[company_id] = bucket
            (bucket["disclosures"] if is_disclosure else bucket["news"]).append(item)
        else:
            code = str(item.get("code") or "")
            if not code:
                continue
            bucket = stocks.get(code)
            if bucket is None:
                info = meta.get(code) or {}
                bucket = {
                    "stock": info.get("stock") or {"name": item.get("name") or code, "code": code},
                    "group": info.get("group") or "custom",
                    "group_label": info.get("group_label") or item.get("group_label") or "직접 추가",
                    "disclosures": [],
                    "news": [],
                }
                stocks[code] = bucket
            (bucket["disclosures"] if is_disclosure else bucket["news"]).append(item)

    for bucket in list(stocks.values()) + list(related.values()):
        bucket["disclosures"].sort(
            key=lambda disc: (str(disc.get("rcept_dt") or ""), str(disc.get("rcept_no") or "")),
            reverse=True,
        )
        bucket["news"].sort(key=lambda news: news.get("pub") or datetime.min.replace(tzinfo=UTC), reverse=True)
    return list(stocks.values()), list(related.values())


def dedupe_detail_titles(
    stock_details: list[dict[str, Any]],
    related_details: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """한 번의 발송 안에서 같은 기사가 여러 블록에 중복되지 않게 한다.

    반환: (종목 detail, 관계회사 detail, 중복으로 뺀 항목 목록)
    """
    seen_titles: set[str] = set()
    dropped: list[dict[str, Any]] = []

    def clean(details: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for detail in details:
            kept_news: list[dict[str, Any]] = []
            for item in detail["news"]:
                norm = normalize_name(item.get("title", ""))
                if norm and norm in seen_titles:
                    dropped.append(item)
                    continue
                if norm:
                    seen_titles.add(norm)
                kept_news.append(item)
            new_detail = dict(detail)
            new_detail["news"] = kept_news
            if new_detail["disclosures"] or kept_news:
                out.append(new_detail)
        return out

    return clean(stock_details), clean(related_details), dropped


def order_stock_details(
    details: list[dict[str, Any]],
    portfolio: dict[str, Any],
    last_alert: dict[str, str],
) -> list[dict[str, Any]]:
    """공시가 있는 종목 먼저, 그다음 오래 알림을 못 받은 종목 먼저."""
    group_order = {name: index for index, name in enumerate(portfolio["groups"].keys())}
    stock_order: dict[str, tuple[int, int]] = {}
    for group_name, group in portfolio["groups"].items():
        for stock_index, stock in enumerate(group.get("stocks", [])):
            if isinstance(stock, dict) and stock.get("code"):
                stock_order[str(stock["code"])] = (group_order.get(group_name, 99), stock_index)

    def key(detail: dict[str, Any]):
        code = str(detail["stock"]["code"])
        last_dt = parse_iso(last_alert.get(code)) or datetime.min.replace(tzinfo=UTC)
        gi, si = stock_order.get(code, (99, 99))
        return (0 if detail["disclosures"] else 1, last_dt, gi, si)

    return sorted(details, key=key)


def order_related_details(
    details: list[dict[str, Any]],
    last_alert: dict[str, str],
) -> list[dict[str, Any]]:
    """공시가 있는 관계회사 먼저, 그다음 오래 알림을 못 받은 회사 먼저, 같으면 최신 뉴스 순."""
    def key(detail: dict[str, Any]):
        company_id = str(detail["related"]["id"])
        last_dt = parse_iso(last_alert.get("rel:" + company_id)) or datetime.min.replace(tzinfo=UTC)
        latest = max((news.get("pub") for news in detail["news"] if news.get("pub")), default=None)
        return (0 if detail["disclosures"] else 1, last_dt, -(latest.timestamp() if latest else 0.0))

    return sorted(details, key=key)


def cap_detail_items(detail: dict[str, Any], max_news: int, max_disc: int) -> dict[str, Any]:
    capped = dict(detail)
    capped["disclosures"] = list(detail["disclosures"])[:max_disc]
    capped["news"] = list(detail["news"])[:max_news]
    return capped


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
    data.setdefault("pending_normal", [])
    data.setdefault("last_normal_alert", "")
    data.setdefault("related_last_fetch", "")
    if not isinstance(data["gemini_model"], str):
        data["gemini_model"] = ""
    if not isinstance(data["pending_normal"], list):
        data["pending_normal"] = []
    if not isinstance(data["last_normal_alert"], str):
        data["last_normal_alert"] = ""
    if not isinstance(data["related_last_fetch"], str):
        data["related_last_fetch"] = ""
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

def analyze_with_ai(
    stock_details: list[dict[str, Any]],
    related_details: list[dict[str, Any]],
    urgent: bool,
    seen: dict[str, Any],
) -> tuple[dict[str, str], str | None, list[str], bool]:
    """AI 분석 호출. 반환: (블록별 분석, 전체 분석, 헤더 경고, 분석 기대 여부)."""
    ai_sections: dict[str, str] = {}
    ai_global: str | None = None
    header_notes: list[str] = []
    ai_expected = False
    if not get_ai_provider():
        header_notes.append("AI 분석 키 미설정 — 원문 목록만 전달합니다.")
        return ai_sections, ai_global, header_notes, ai_expected

    GEMINI_STATE["remembered"] = str(seen.get("gemini_model") or "").strip()
    if GEMINI_STATE["remembered"]:
        log(f"지난 실행에서 성공한 Gemini 모델을 먼저 시도: {GEMINI_STATE['remembered']}")
    try:
        prompt = build_ai_prompt(stock_details, related_details, urgent=urgent)
        ai_text = call_ai(prompt)
        ai_sections = parse_ai_sections(ai_text)
        if ai_sections:
            ai_expected = True
            missing = [
                str(detail["stock"].get("name", detail["stock"]["code"]))
                for detail in stock_details
                if str(detail["stock"]["code"]) not in ai_sections
            ]
            missing += [
                f"관계회사 {detail['related'].get('name')}"
                for detail in related_details
                if str(detail["related"].get("key")) not in ai_sections
            ]
            if missing:
                header_notes.append(f"일부 블록의 AI 분석이 누락되었습니다: {', '.join(missing)}")
        elif ai_text:
            ai_global = ai_text
            ai_expected = True
        else:
            header_notes.append("AI 분석 응답이 비어 있습니다.")
    except Exception as exc:
        message = f"AI 분석 호출 실패: {str(exc)[:180]}"
        log(message)
        header_notes.append(message)
    if GEMINI_STATE.get("used"):
        seen["gemini_model"] = GEMINI_STATE["used"]
    return ai_sections, ai_global, header_notes, ai_expected


def main(now: datetime | None = None) -> int:
    now_utc = now or datetime.now(UTC)
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=UTC)
    now_utc = now_utc.astimezone(UTC)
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
    related_companies = iter_related_companies(portfolio) if settings.get("related_enabled", True) else []
    names = stock_name_map(portfolio)
    log(f"활성 종목 {total_enabled}개 · 관계회사 {len(related_companies)}곳 · 시작")

    if total_enabled == 0 and not related_companies:
        log("활성화된 종목·관계회사가 없습니다. portfolio.json 의 enabled 를 확인하세요.")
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
                f"모니터링 종목: {total_enabled}개 · 관계회사 {len(related_companies)}곳"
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
                f"관계회사: {len(related_companies)}곳 (고객사·경쟁사·공급사)\n"
                "긴급 소식(실적 쇼크·회계문제·계약취소·가이던스 하향·유상증자 등)은 시간대와 상관없이 바로,\n"
                "일반 소식은 평일 09:00~18:00 (KST) 정기 창에 모아 알려드릴게요.\n"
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

    # 3) DART 공시 수집 (관심 종목 + 국내 상장 관계회사)
    disclosures_by_code: dict[str, list[dict[str, Any]]] = {}
    related_disclosures: list[dict[str, Any]] = []
    if settings.get("disclosures_enabled", True):
        dart_key = os.environ.get("DART_API_KEY", "").strip()
        if dart_key:
            try:
                extra_codes = {str(c["stock_code"]) for c in related_companies if c.get("stock_code")}
                corp_cache = ensure_corp_codes(enabled, dart_key, extra_codes)
                disclosures_by_code, dart_errors = fetch_disclosures(dart_key, corp_cache, enabled, settings, now_kst_dt)
                if dart_errors:
                    log(f"DART 조회 오류 {len(dart_errors)}건 — 예: {dart_errors[0]}")
                related_disclosures, rel_dart_errors = fetch_related_disclosures(
                    dart_key, corp_cache, related_companies, settings, now_kst_dt
                )
                if rel_dart_errors:
                    log(f"DART 조회 오류(관계회사) {len(rel_dart_errors)}건 — 예: {rel_dart_errors[0]}")
            except Exception as exc:
                log(f"DART 공시 조회 실패: {exc}")

    # 4) 뉴스 수집 (관심 종목 + 관계회사)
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

    related_news: list[dict[str, Any]] = []
    if settings.get("news_enabled", True) and related_companies:
        interval = int(settings.get("related_fetch_interval_minutes", 0) or 0)
        last_fetch = parse_iso(seen.get("related_last_fetch"))
        if interval > 0 and last_fetch is not None and (now_utc - last_fetch) < timedelta(minutes=interval):
            log(f"관계회사 뉴스는 {interval}분 간격 설정 — 이번 실행은 건너뜁니다.")
        else:
            related_news, rel_news_errors = fetch_all_related_news(related_companies, settings, now_utc)
            if rel_news_errors:
                log(f"관계회사 뉴스 조회 오류 {len(rel_news_errors)}건 — 예: {rel_news_errors[0]}")
            if interval > 0:
                seen["related_last_fetch"] = now_utc.isoformat()

    # 5) 새 항목만 선별하고 중요도를 분류
    seen_disc = set(seen.get("disclosures", []))
    seen_news = set(seen.get("news", []))
    watermarks: dict[str, str] = dict(seen.get("news_watermarks", {}))
    last_alert: dict[str, str] = dict(seen.get("last_alert", {}))

    valid_codes = {str(stock["code"]) for _g, _grp, stock in iter_all_stocks(portfolio)}
    valid_codes |= {"rel:" + str(c["id"]) for c in (portfolio.get("related_companies") or [])}
    # 대기 큐는 '지금 수집 중인' 종목·관계회사 것만 유지한다(끄거나 삭제한 대상의 대기는 버린다).
    queue_codes = {str(stock["code"]) for _g, _grp, stock in enabled}
    queue_codes |= {"rel:" + str(c["id"]) for c in related_companies}
    queue_entries = prune_pending_normal(
        [entry for entry in (seen.get("pending_normal") or []) if isinstance(entry, dict)],
        settings,
        now_utc,
        queue_codes,
    )
    seen["pending_normal"] = queue_entries
    pending_keys = {str(entry.get("key") or "") for entry in queue_entries}

    max_stocks = max(1, min(25, int(settings.get("max_stocks_per_run", 6))))
    max_news = max(1, min(10, int(settings.get("max_news_per_stock", 3))))
    max_disc = max(1, min(10, int(settings.get("max_disclosures_per_stock", 5))))
    lookback_hours = max(1, min(168, int(settings.get("news_lookback_hours", 24))))
    max_related = max(0, min(25, int(settings.get("max_related_per_run", 4))))
    max_related_news = max(1, min(10, int(settings.get("max_related_news_per_company", 2))))

    def news_is_new(item: dict[str, Any], code: str) -> bool:
        key = item_key(item)
        if key in pending_keys or str(item.get("hash")) in seen_news:
            return False
        watermark = parse_iso(watermarks.get(code))
        cutoff = (watermark - timedelta(minutes=15)) if watermark else (now_utc - timedelta(hours=lookback_hours))
        return item["pub"] >= cutoff

    def disclosure_is_new(item: dict[str, Any]) -> bool:
        return str(item.get("rcept_no")) not in seen_disc and item_key(item) not in pending_keys

    stock_items: list[dict[str, Any]] = []
    for group_name, group, stock in enabled:
        code = str(stock["code"])
        group_label = str(group.get("label", group_name))
        for disc in disclosures_by_code.get(code, []):
            if not disclosure_is_new(disc):
                continue
            disc["group_label"] = group_label
            apply_importance(disc, settings)
            stock_items.append(disc)
        for news in news_by_code.get(code, []):
            if not news_is_new(news, code):
                continue
            news["group_label"] = group_label
            apply_importance(news, settings)
            stock_items.append(news)

    related_items: list[dict[str, Any]] = []
    for company in related_companies:
        company_code = "rel:" + str(company["id"])
        for disc in related_disclosures:
            if str(disc.get("related_id")) != str(company["id"]) or not disclosure_is_new(disc):
                continue
            apply_importance(disc, settings)
            related_items.append(disc)
        for news in related_news:
            if str(news.get("related_id")) != str(company["id"]) or not news_is_new(news, company_code):
                continue
            apply_importance(news, settings)
            related_items.append(news)

    urgent_items = [item for item in stock_items + related_items if item.get("importance") == URGENT]
    normal_items = [item for item in stock_items + related_items if item.get("importance") != URGENT]
    log(f"새 소식 {len(stock_items) + len(related_items)}건 — 긴급 {len(urgent_items)}건 · 일반 {len(normal_items)}건")

    # 6) 긴급: 시간대와 무관하게 즉시 발송
    urgent_ok = True
    urgent_stock_details: list[dict[str, Any]] = []
    urgent_related_details: list[dict[str, Any]] = []
    if urgent_items:
        urgent_stock_details, urgent_related_details = group_details_from_items(urgent_items, portfolio, settings)
        urgent_stock_details, urgent_related_details, _urgent_dropped = dedupe_detail_titles(
            urgent_stock_details, urgent_related_details
        )
        urgent_stock_details = [
            cap_detail_items(detail, max_news, max_disc)
            for detail in order_stock_details(urgent_stock_details, portfolio, last_alert)
        ][:25]
        urgent_related_details = [
            cap_detail_items(detail, max_related_news, max_disc)
            for detail in order_related_details(urgent_related_details, last_alert)
        ][: max(1, max_related * 3)]

        ai_sections, ai_global, header_notes, ai_expected = analyze_with_ai(
            urgent_stock_details, urgent_related_details, True, seen
        )
        blocks = build_alert_blocks(
            urgent_stock_details,
            ai_sections,
            ai_global,
            now_kst_dt,
            header_notes,
            ai_expected=ai_expected,
            related_selected=urgent_related_details,
            urgent=True,
        )
        chunks = pack_blocks(blocks)
        log(
            f"[긴급] 종목 {len(urgent_stock_details)}개 · 관계회사 {len(urgent_related_details)}곳 "
            f"— 메시지 {len(chunks)}건 즉시 발송"
        )
        urgent_ok = tg.send_rich(chunks)
        if not urgent_ok:
            failed = True
            log("긴급 알림 전송 실패 — 다음 실행에서 다시 시도합니다.")

    # 7) 일반: 대기 큐에 넣고, 평일 09:00~18:00 정기 창이면 함께 발송
    queued_count = 0
    if normal_items:
        queued_count = queue_normal_items(seen, normal_items, settings, now_utc, queue_codes)
        log(
            f"일반 소식 {len(normal_items)}건 중 {queued_count}건을 대기 큐에 저장 "
            f"(대기 {len(seen['pending_normal'])}건)"
        )

    window_open, window_reason = normal_window_state(
        now_kst_dt, parse_iso(seen.get("last_normal_alert")), settings
    )
    normal_ok = True
    flushed_display_keys: set[str] = set()
    flushed_items: list[dict[str, Any]] = []
    if window_open and seen["pending_normal"]:
        batch_entries = list(seen["pending_normal"])
        batch_items = [deserialize_pending_item(entry) for entry in batch_entries]
        normal_stocks, normal_related = group_details_from_items(batch_items, portfolio, settings)
        normal_stocks, normal_related, deduped_items = dedupe_detail_titles(normal_stocks, normal_related)
        normal_stocks = [
            cap_detail_items(detail, max_news, max_disc)
            for detail in order_stock_details(normal_stocks, portfolio, last_alert)
        ][:max_stocks]
        normal_related = [
            cap_detail_items(detail, max_related_news, max_disc)
            for detail in order_related_details(normal_related, last_alert)
        ][:max_related] if max_related else []

        shown_items: list[dict[str, Any]] = []
        for detail in normal_stocks + normal_related:
            shown_items.extend(detail["disclosures"])
            shown_items.extend(detail["news"])
        flushed_items = shown_items + list(deduped_items)
        flushed_display_keys = {item_key(item) for item in flushed_items}

        if shown_items or deduped_items:
            older_count = 0
            for entry in batch_entries:
                if str(entry.get("key") or "") not in flushed_display_keys:
                    continue
                queued_at = parse_iso(entry.get("queued_at"))
                if queued_at is not None and queued_at < now_utc - timedelta(minutes=30):
                    older_count += 1
            header_notes = [f"업무 시간 외에 모아 둔 소식 {older_count}건을 함께 보냅니다."] if older_count else []
            if settings.get("disclosures_enabled", True) and not os.environ.get("DART_API_KEY", "").strip():
                header_notes.append("DART_API_KEY 미설정 — 공시 조회를 건너뜁니다.")

            ai_sections, ai_global, ai_notes, ai_expected = analyze_with_ai(
                normal_stocks, normal_related, False, seen
            )
            blocks = build_alert_blocks(
                normal_stocks,
                ai_sections,
                ai_global,
                now_kst_dt,
                header_notes + ai_notes,
                ai_expected=ai_expected,
                related_selected=normal_related,
                urgent=False,
            )
            chunks = pack_blocks(blocks)
            log(
                f"[일반] 정기 창({window_reason}) — 종목 {len(normal_stocks)}개 · "
                f"관계회사 {len(normal_related)}곳 · 메시지 {len(chunks)}건 발송"
            )
            normal_ok = tg.send_rich(chunks)
            if normal_ok:
                remaining = [
                    entry for entry in batch_entries if str(entry.get("key") or "") not in flushed_display_keys
                ]
                seen["pending_normal"] = remaining
                seen["last_normal_alert"] = now_utc.isoformat()
                log(f"정기 발송 완료 — 대기 큐 {len(remaining)}건 남음")
            else:
                failed = True
                log("일반 알림 전송 실패 — 대기 큐를 그대로 두고 다음 창에서 다시 시도합니다.")
    elif window_open:
        log(f"정기 창({window_reason})이지만 대기 중인 일반 소식이 없습니다.")
    else:
        log(
            f"일반 소식은 지금 보내지 않습니다({window_reason}) — 대기 {len(seen['pending_normal'])}건"
        )

    # 8) 처리 상태 저장
    new_rcepts: list[str] = []
    new_hashes: list[str] = []

    def mark_processed(items: list[dict[str, Any]]) -> None:
        for item in items:
            if item.get("type") == "disclosure":
                rcept = str(item.get("rcept_no") or "")
                if rcept:
                    new_rcepts.append(rcept)
            else:
                digest = str(item.get("hash") or "")
                if digest:
                    new_hashes.append(digest)

    def advance_watermarks(items: list[dict[str, Any]]) -> None:
        for item in items:
            if item.get("type") != "news":
                continue
            code = str(item.get("code") or "")
            pub = item.get("pub")
            if not code or not isinstance(pub, datetime):
                continue
            current = parse_iso(watermarks.get(code))
            if current is None or pub > current:
                watermarks[code] = pub.isoformat()

    def touch_last_alert(details: list[dict[str, Any]]) -> None:
        for detail in details:
            if "stock" in detail:
                code = str(detail["stock"]["code"])
            else:
                code = "rel:" + str(detail["related"]["id"])
            last_alert[code] = now_utc.isoformat()

    if urgent_ok and urgent_items:
        mark_processed(urgent_items)
        advance_watermarks(urgent_items)
        touch_last_alert(urgent_stock_details + urgent_related_details)

    if flushed_items and normal_ok:
        mark_processed(flushed_items)
        advance_watermarks(flushed_items)
        touch_last_alert(normal_stocks + normal_related)

    # 일반 소식을 큐에 넣었거나 큐에서 발송했으면 워터마크를 진행시켜 같은 기사를 다시 잡지 않는다.
    if normal_items or flushed_display_keys:
        advance_watermarks(normal_items)

    max_seen = max(100, int(settings.get("max_seen_items", 3000)))
    seen["disclosures"] = cap_list(list(seen.get("disclosures", [])) + new_rcepts, max_seen)
    seen["news"] = cap_list(list(seen.get("news", [])) + new_hashes, max_seen)
    seen["news_watermarks"] = {key: value for key, value in watermarks.items() if key in valid_codes}
    seen["last_alert"] = {key: value for key, value in last_alert.items() if key in valid_codes}
    seen["pending_normal"] = prune_pending_normal(
        [entry for entry in (seen.get("pending_normal") or []) if isinstance(entry, dict)],
        settings,
        now_utc,
        queue_codes,
    )
    seen["initialized"] = True

    if dry_run:
        log("[DRY RUN] 상태 파일은 변경하지 않았습니다.")
        return 0
    save_json(SEEN_PATH, seen)
    log(
        f"실행 완료 · 긴급 {len(urgent_items)}건 · 일반 대기 {len(seen['pending_normal'])}건 · seen 상태 저장"
    )
    return 1 if failed else 0


def run_loop(
    interval_seconds: int = 120,
    max_runs: int | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """연속 실행 모드: interval_seconds 간격으로 main() 을 반복한다."""
    interval_seconds = max(1, int(interval_seconds))
    runs = 0
    while True:
        started = time.monotonic()
        try:
            main()
        except KeyboardInterrupt:
            log("연속 실행을 중지합니다.")
            return 0
        except Exception as exc:
            log(f"실행 중 처리하지 못한 오류: {exc}")
        runs += 1
        if max_runs is not None and runs >= max_runs:
            return 0
        wait = max(1.0, interval_seconds - (time.monotonic() - started))
        log(f"{wait:.0f}초 후 다시 확인합니다. (연속 실행 {runs}회)")
        try:
            sleep(wait)
        except KeyboardInterrupt:
            log("연속 실행을 중지합니다.")
            return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="관심종목 공시·뉴스 텔레그램 알림 봇")
    parser.add_argument("--loop", action="store_true", help="종료하지 않고 반복 실행 (개인 PC/서버용)")
    parser.add_argument("--interval", type=int, default=120, help="--loop 실행 간격(초), 기본 120")
    parser.add_argument("--max-runs", type=int, default=0, help="--loop 최대 실행 횟수 (0=무제한, 시험용)")
    parser.add_argument("--dry-run", action="store_true", help="텔레그램으로 보내지 않고 화면에만 출력")
    parser.add_argument("--test-message", action="store_true", help="봇 연결 테스트 알림을 함께 전송")
    return parser.parse_args(argv)


def cli(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.dry_run:
        os.environ["DRY_RUN"] = "true"
    if args.test_message:
        os.environ["TEST_MESSAGE"] = "true"
    if args.loop:
        return run_loop(args.interval, args.max_runs or None)
    return main()


if __name__ == "__main__":
    sys.exit(cli())
