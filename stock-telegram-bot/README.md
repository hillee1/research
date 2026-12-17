# 📈 관심종목 공시·뉴스 텔레그램 알림 봇

GitHub Actions 에서 무료로 주기 실행되는 **개인용 주식 공시·뉴스 알림 봇**입니다.
`portfolio.json` 에 등록한 관심 종목에 대해

1. **DART 공시** (OpenAPI)와 **Google News 최신 기사** (RSS)를 새로 수집하고,
2. **Gemini (또는 OpenAI) API** 로 ① 핵심 요약 ② 호재/악재/중립 ③ 주가·실적·수급 시사점을 한국어로 분석해,
3. **텔레그램 봇**으로 알림을 보내고,
4. 처리 상태(`state/seen.json`)를 저장소에 자동 커밋합니다.

평일 한국장 시간대(08:00~18:00 KST)에 30분마다 자동 실행되며, GitHub Actions 화면에서 수동 실행도 가능합니다.
포트폴리오는 **GitHub 웹에서 직접 수정**하거나 **텔레그램 명령어(`/add`, `/remove`, `/list`)** 로 바꿀 수 있습니다.

> ⚠️ AI 분석은 공시·뉴스 헤드라인을 바탕으로 한 참고용 해석이며 투자 권유가 아닙니다. 매수·매도 판단의 책임은 본인에게 있습니다.

---

## 1. 파일 구성

```
stock-telegram-bot/
├─ .github/workflows/stock-alert.yml   # GitHub Actions 스케줄(평일 08~18시 KST, 30분 간격) + 실행/커밋
├─ main.py                             # 봇 본체 (수집 → AI 분석 → 텔레그램 발송 → 상태 저장)
├─ portfolio.json                      # 관심 종목 목록 + 설정
├─ requirements.txt                    # 의존성 (requests 하나만 사용)
├─ state/seen.json                     # 발송 이력·수신 update_id 등 (자동 갱신·커밋됨)
├─ state/corp_codes.json               # DART corp_code 캐시 (자동 생성·커밋됨)
├─ README.md                           # 이 문서
└─ .gitignore
```

---

## 2. 준비물

| 항목 | 어디서 | 비고 |
|---|---|---|
| `TELEGRAM_BOT_TOKEN` | 텔레그램 **@BotFather** 에서 받은 봇 토큰 | 이미 보유 |
| `TELEGRAM_CHAT_ID` | 봇과의 채팅방 chat_id | 이미 확인하신 값 |
| `DART_API_KEY` | [opendart.fss.or.kr](https://opendart.fss.or.kr) 회원가입 → **인증키 신청** | 무료, 공시 조회용 |
| `GEMINI_API_KEY` | [Google AI Studio](https://aistudio.google.com) → **Get API key** | 무료 티어로 사용 가능, 기본 선택 |
| (선택) `OPENAI_API_KEY` | [platform.openai.com](https://platform.openai.com) → API keys | Gemini 대신 쓸 때만. 둘 다 있으면 Gemini 우선 |

> 🔐 토큰·키는 절대 `main.py`·`portfolio.json`·README 에 적지 말고, 아래 **Secrets** 에만 넣으세요. 저장소는 **Private** 을 권장합니다.

---

## 3. 처음 설정하기 (순서대로)

### ① GitHub 저장소 만들기

1. GitHub 오른쪽 위 **+** → **New repository**
2. Repository name: 예) `stock-telegram-bot`
3. **Private** 선택 → **Create repository**
   (Public 으로 두면 `state/seen.json` 에 발송 이력만 남을 뿐이지만, 종목 목록이 공개되므로 Private 권장)

### ② 파일 업로드

1. 받은 `stock-telegram-bot.zip` 압축을 풉니다.
2. 저장소 페이지에서 **Add file → Upload files** 를 클릭합니다.
3. 압축을 푼 폴더 **안의 내용물 전체**를 드래그합니다.
   - `main.py`, `portfolio.json`, `requirements.txt`, `README.md`, `.gitignore`
   - `state` 폴더 (`seen.json`, `corp_codes.json`)
   - **`.github` 폴더** (숨김 폴더라 안 보일 수 있으니 탐색기에서 '숨김 항목 표시'를 켜고 `.github/workflows/stock-alert.yml` 이 함께 올라가게 하세요)
4. 아래 **Commit changes** → **Commit changes** 클릭.

> 💡 `.github` 폴더가 업로드되지 않았다면: 저장소에서 **Add file → Create new file** → 파일 이름 칸에 `.github/workflows/stock-alert.yml` 을 정확히 입력하고, 압축 파일 안의 같은 파일 내용을 붙여넣은 뒤 Commit 하세요.
> 업로드 후 저장소에 `.github/workflows/stock-alert.yml` 이 보이고, **Actions** 탭 왼쪽에 “관심종목 공시·뉴스 텔레그램 알림” 이 나타나면 정상입니다.

### ③ Secrets 등록

저장소 → **Settings → Secrets and variables → Actions → New repository secret** 에서 아래를 하나씩 등록합니다.

| Secret 이름 | 값 |
|---|---|
| `TELEGRAM_BOT_TOKEN` | BotFather 에서 받은 봇 토큰 (예: `123456789:AA...`) |
| `TELEGRAM_CHAT_ID` | 본인 chat_id (숫자, 예: `1234567890`) |
| `DART_API_KEY` | DART OpenAPI 인증키 (32자리) |
| `GEMINI_API_KEY` | Google AI Studio API 키 (**또는** `OPENAI_API_KEY` 하나만) |
| (선택) `OPENAI_API_KEY` | Gemini 대신 OpenAI 를 쓸 때 |

> 선택 사항: 같은 화면의 **Variables** 탭에 `GEMINI_MODEL` (예: `gemini-2.5-flash`) 또는 `OPENAI_MODEL` (예: `gpt-4o-mini`)을 등록하면 사용할 모델을 바꿀 수 있습니다. 비워 두면 기본값(`gemini-2.5-flash`→`gemini-2.0-flash` 순서로 시도, OpenAI 는 `gpt-4o-mini`)을 씁니다.

### ④ Actions 권한 켜기

1. 저장소 → **Settings → Actions → General**
2. **Workflow permissions** 에서 **Read and write permissions** 선택 → **Save**
   (봇이 `state/seen.json`·`portfolio.json` 을 저장소에 커밋할 수 있게 합니다. 워크플로우 파일에도 `permissions: contents: write` 가 적혀 있습니다.)
3. **Actions** 탭에서 꺼져 있다면 **I understand my workflows, go ahead and enable them** 클릭.

### ⑤ 수동 실행 테스트

1. 저장소 → **Actions** 탭 → 왼쪽에서 **관심종목 공시·뉴스 텔레그램 알림** 클릭
2. **Run workflow** → Branch `main` 유지 →
   - `test_message` 에 체크 ✅ → **Run workflow**
3. 1~2분 뒤 실행 로그를 확인합니다.
   - 로그에 `알림 전송 완료` 가 보이면 성공
   - 텔레그램 봇 채팅방에 **“🔔 테스트 알림입니다…”** 메시지와 함께 그 실행에서 찾은 새 공시·뉴스 알림이 도착합니다
4. 실패하면 **Actions 로그** 의 `환경변수 ...`, `HTTP 401`, `DART ...` 같은 줄을 확인하고 아래 [9. 문제 해결](#9-문제-해결)을 참고하세요.

> 첫 실행에서는 최근 24시간(뉴스)·최근 2일(공시) 안의 새 항목 중 종목별 최신 몇 건을 보내므로, 알림이 1~2개로 나뉘어 도착할 수 있습니다. 이후부터는 **직전 실행 이후 새로 나온 것만** 알려줍니다.

### ⑥ 자동 실행 확인

워크플로우 파일의 스케줄은 아래와 같습니다 (GitHub cron 은 **UTC** 기준).

| UTC | KST | 요일 |
|---|---|---|
| `0,30 23 * * 0-4` | 08:00, 08:30 | 월~금 |
| `0,30 0-8 * * 1-5` | 09:00 ~ 17:30 (30분 간격) | 월~금 |
| `0 9 * * 1-5` | 18:00 | 월~금 |

- GitHub Actions 무료 스케줄은 몇 분(때로 수십 분) 늦게 실행될 수 있습니다.
- 저장소에 60일 동안 아무 활동(커밋)이 없으면 GitHub 이 스케줄을 자동 비활성화합니다. 이 봇은 상태 파일을 커밋하지만, 그래도 **Actions 탭 → Enable workflow** 로 다시 켤 수 있습니다.
- **Private 저장소**의 Actions 무료 한도는 월 2,000분입니다. 이 봇은 하루 21회 × 30초~1분 남짓 ≈ **월 250~500분** 정도로 한도 안에 들어옵니다. 실행이 많다고 느껴지면 cron 을 1시간 간격으로 바꿔도 됩니다.

---

## 4. 포트폴리오 업데이트 방법 (2가지)

### 방법 1) GitHub 웹에서 `portfolio.json` 직접 수정

1. 저장소에서 **`portfolio.json`** 클릭 → 오른쪽 위 **연필(Edit this file)** 아이콘 클릭
2. 아래 예시처럼 종목을 추가·삭제하거나 `enabled` 를 `false` 로 바꿉니다.

```json
{
  "name": "카카오",
  "code": "035720",
  "enabled": true
}
```

3. 오른쪽 위 **Commit changes…** → **Commit changes** 클릭.
4. 다음 실행(최대 30분)부터 반영됩니다. 바로 확인하려면 **Actions → Run workflow** 로 수동 실행하세요.

**팁**
- **개별 종목 끄기**: 해당 종목의 `"enabled": false` (지우지 않고 잠시 끄기)
- **그룹 전체 끄기**: `"groups" → "sub_materials" → "enabled": false` (메모리 소부장 16종목 전체 끄기)
- 종목코드는 6자리 숫자입니다. 종목명은 뉴스 검색에 쓰이므로 **공식 종목명**을 적어 주세요.
- `aliases` (선택): 뉴스 제목에서 함께 찾을 별칭 배열. 예) `"SK하이닉스"` 종목에 `["SK하이닉스", "하이닉스"]`
- `exclude_terms` (선택): 제목에 이 단어가 들어간 기사는 제외. 예) `현대건설` 에 `["현대건설기계"]` (다른 회사 기사 섞임 방지)
- `settings` (아래 표)로 실행당 처리 종목 수, 뉴스 건수 등을 조절할 수 있습니다.

### 방법 2) 텔레그램 봇 채팅방에서 명령어 입력

봇과의 채팅방에 보내면 **다음 실행 때(최대 30분, 수동 실행하면 즉시)** `portfolio.json` 에 반영되고 봇이 결과를 답장합니다.

| 명령 | 설명 | 예 |
|---|---|---|
| `/list` | 등록된 전체 종목 보기 (그룹·켜짐 상태 포함) | `/list` |
| `/add 종목명 종목코드` | 직접 추가 그룹(`custom`)에 추가 | `/add 카카오 035720` |
| `/add 종목명 종목코드 그룹` | 원하는 그룹에 추가 (`core`, `sub_materials`, `custom`) | `/add 한미반도체 042700 sub_materials` |
| `/remove 종목명` 또는 `/remove 종목코드` | 종목 삭제 | `/remove 카카오` 또는 `/remove 035720` |
| `/help` | 명령어 도움말 | `/help` |

- 추가 시 네이버 금융 공개 API 로 종목코드·공식 종목명을 자동 확인합니다. 잘못된 코드면 등록하지 않고 답장합니다.
- 본인 `TELEGRAM_CHAT_ID` 의 채팅방에서 온 명령만 처리합니다.
- 처리한 마지막 메시지 번호(`last_update_id`)는 `state/seen.json` 에 저장됩니다.

---

## 5. 현재 등록된 종목 (25종목, 종목코드 검증 완료)

모든 종목코드는 네이버 금융 시세 API 로 종목명·시장을 교차 확인했습니다 (2026-12-17 기준).

### `core` — 최우선 관심 9종목 (`enabled: true`)

| 종목명 | 종목코드 | 시장 |
|---|---|---|
| 삼성전자 | 005930 | KOSPI |
| SK하이닉스 | 000660 | KOSPI |
| 심텍 | 222800 | KOSDAQ |
| 유니퀘스트 | 077500 | KOSPI |
| HD현대일렉트릭 | 267260 | KOSPI |
| 두산에너빌리티 | 034020 | KOSPI |
| HD건설기계 | 267270 | KOSPI |
| 현대건설 | 000720 | KOSPI |
| 삼성E&A | 028050 | KOSPI |

> **HD건설기계 확인 결과**: 2026-01-01 자로 HD현대인프라코어(구 042670)를 흡수합병하면서 사명을 **HD현대건설기계 → HD건설기계**로 변경했습니다. **종목코드는 267270 그대로 유지**되며, HD현대인프라코어(042670)는 2026-01-26 상장폐지되었습니다.

### `sub_materials` — 메모리 소부장 16종목 (`enabled: true`)

| 종목명 | 종목코드 | 시장 |
|---|---|---|
| 원익IPS | 240810 | KOSDAQ |
| 유진테크 | 084370 | KOSDAQ |
| 주성엔지니어링 | 036930 | KOSDAQ |
| 피에스케이 | 319660 | KOSDAQ |
| HPSP | 403870 | KOSDAQ |
| 한미반도체 | 042700 | KOSPI |
| 이오테크닉스 | 039030 | KOSDAQ |
| 리노공업 | 058470 | KOSDAQ |
| 테크윙 | 089030 | KOSDAQ |
| ISC | 095340 | KOSDAQ |
| 동진쎄미켐 | 005290 | KOSDAQ |
| 솔브레인 | 357780 | KOSDAQ |
| 하나머티리얼즈 | 166090 | KOSDAQ |
| 티씨케이 | 064760 | KOSDAQ |
| 원익QnC | 074600 | KOSDAQ |
| 디엔에프 | 092070 | KOSDAQ |

### `custom` — 직접 추가용 빈 그룹

---

## 6. 알림 동작 방식

- **공시 (DART)**: `corpCode.xml` 을 자동으로 받아 종목코드 → `corp_code` 를 매핑하고 `state/corp_codes.json` 에 캐시합니다. `portfolio.json` 에 종목을 추가해도 corp_code 를 직접 찾을 필요가 없습니다.
  - 최근 `disclosure_lookback_days`(기본 2일) 공시를 조회하고, **이미 보낸 `rcept_no`** 는 `state/seen.json` 에 기록해 중복 발송하지 않습니다.
  - 주주명부 기준일·임원 소유상황 등 형식적인 공시는 기본적으로 건너뜁니다. 모두 받으려면 `settings.include_routine_disclosures` 를 `true` 로 바꾸세요.
- **뉴스 (Google News RSS)**: 종목명으로 최근 `news_lookback_hours`(기본 24시간) 기사를 검색하고, **제목에 종목명(또는 `aliases`)이 들어간 기사만** 사용합니다. 기사 제목 해시와 종목별 마지막 확인 시각을 저장해 중복을 막습니다.
- **AI 분석**: `GEMINI_API_KEY` 가 있으면 Gemini REST API, 없으면 `OPENAI_API_KEY` 로 OpenAI API 를 호출합니다. 키가 없으면 AI 분석 없이 원문 목록만 전송합니다.
  - 출력: 종목별 `핵심 요약` / `판단(호재·악재·중립)` / `주가·실적·수급 시사점`
- **한 번에 보내는 양**: 새 소식이 있는 종목 중 **공시가 있는 종목 먼저**, 그다음 **오래 알림을 못 받은 종목 먼저** 골라 최대 `max_stocks_per_run`(기본 6종목)을 한 통의 다이제스트로 보냅니다. 종목별로 뉴스 최대 3건·공시 최대 5건. 다음 실행에서 나머지 종목이 이어서 처리됩니다.
- **텔레그램 전송**: 4096자 제한에 맞춰 분할 전송하며, `parse_mode`(HTML)를 쓰지 않아 특수문자 파싱 오류가 없습니다.

### `portfolio.json` → `settings` 설정값

| 설정 | 기본값 | 설명 |
|---|---|---|
| `max_stocks_per_run` | 6 | 한 실행에서 알림에 담을 최대 종목 수 (1~25). 25로 하면 새 소식이 있는 모든 종목을 매번 알림 |
| `max_news_per_stock` | 3 | 종목당 한 실행에 보낼 최대 뉴스 수 (1~10) |
| `max_disclosures_per_stock` | 5 | 종목당 한 실행에 보낼 최대 공시 수 (1~10) |
| `news_lookback_hours` | 24 | 뉴스 검색 기간(시간). 48·72 등으로 늘릴 수 있음 |
| `disclosure_lookback_days` | 2 | DART 공시 조회 기간(일, 1~7). 첫 실행에서 과거 공시가 쏟아지지 않게 유지 |
| `include_routine_disclosures` | false | true 면 주주명부·임원 소유상황 등 형식적 공시도 발송 |
| `news_enabled` | true | false 면 뉴스 수집 안 함 (공시만) |
| `disclosures_enabled` | true | false 면 공시 수집 안 함 (뉴스만) |
| `max_seen_items` | 3000 | `seen.json` 에 보관하는 최대 공시·뉴스 이력 수 (오래된 것부터 삭제) |

---

## 7. 환경변수 정리

| 이름 | 필수 | 설명 |
|---|---|---|
| `TELEGRAM_BOT_TOKEN` | ✅ | 텔레그램 봇 토큰 |
| `TELEGRAM_CHAT_ID` | ✅ | 알림 받을 본인 chat_id |
| `DART_API_KEY` | 공시 사용 시 | DART OpenAPI 인증키 |
| `GEMINI_API_KEY` | AI 분석용(택1) | Gemini 키 (있으면 OpenAI 보다 우선) |
| `OPENAI_API_KEY` | AI 분석용(택1) | OpenAI 키 |
| `GEMINI_MODEL` | 선택 | 기본 `gemini-2.5-flash` (실패 시 `gemini-2.0-flash` 자동 시도) |
| `OPENAI_MODEL` | 선택 | 기본 `gpt-4o-mini` |
| `TEST_MESSAGE` | 선택 | `true` 면 봇 연결 테스트 알림을 보냄 (수동 실행 체크박스) |
| `DRY_RUN` | 선택 | `true` 면 텔레그램으로 보내지 않고 로그만 출력 (상태 파일도 변경 안 함) |

---

## 8. 자주 쓰는 수정 예시

**종목 잠시 끄기** (`portfolio.json`)

```json
{ "name": "심텍", "code": "222800", "enabled": false }
```

**메모리 소부장 그룹 전체 끄기**

```json
"sub_materials": { "label": "메모리 소부장", "enabled": false, "stocks": [ ... ] }
```

**실행 주기를 1시간마다로 바꾸기** (`.github/workflows/stock-alert.yml`)

```yaml
  schedule:
    - cron: '0 23 * * 0-4'   # KST 월~금 08:00
    - cron: '0 0-8 * * 1-5'  # KST 월~금 09:00 ~ 17:00 (매시 정각)
    - cron: '0 9 * * 1-5'    # KST 월~금 18:00
```

**뉴스는 끄고 공시만 받기**: `settings.news_enabled` → `false`

---

## 9. 문제 해결

| 증상 | 해결 |
|---|---|
| Actions 탭에 워크플로우가 안 보임 | `.github/workflows/stock-alert.yml` 경로가 정확한지 확인 (`.github` 앞 점 포함). 저장소에 파일을 새로 만들었으면 Actions 탭을 새로고침 |
| 실행은 되는데 커밋·푸시 실패 (`403`, `Write access`) | Settings → Actions → General → **Workflow permissions → Read and write permissions** 로 변경 후 저장 |
| `환경변수 TELEGRAM_BOT_TOKEN ... 필요` | Secrets 이름 오타 확인 (대소문자 정확히). Secrets 는 `Settings → Secrets and variables → Actions` 에 있어야 함 |
| `텔레그램 전송 실패 HTTP 401` | 봇 토큰 오류 — BotFather 토큰을 다시 복사 |
| `HTTP 400 ... chat not found` | `TELEGRAM_CHAT_ID` 오류 — 봇과 채팅방에서 먼저 `/start` 를 보내 대화를 열어 둔 뒤 chat_id 재확인 |
| `DART ... 010` / `020` | DART 인증키 오류 또는 호출 한도 초과. [opendart.fss.or.kr](https://opendart.fss.or.kr) 에서 키 확인 |
| `AI 분석 호출 실패: Gemini HTTP 429` | 무료 티어 분당/일일 한도 초과. 잠시 후 재시도되며, 그 실행은 원문 목록만 전송됨. `OPENAI_API_KEY` 를 추가하거나 `max_stocks_per_run` 을 줄이세요 |
| 알림이 너무 자주 온다 | `max_stocks_per_run` 줄이기(예: 3), `max_news_per_stock` 줄이기, 또는 cron 을 1시간 간격으로 |
| 알림이 안 온다 | ① 정말 새 공시·뉴스가 없을 수 있음(30분마다 새 항목이 없으면 조용히 넘어감) ② `news_enabled`/`disclosures_enabled` 확인 ③ Actions 로그에서 `뉴스 조회 오류`/`DART 조회 실패` 확인 ④ 신규 종목은 corp_code 매핑이 첫 실행에 이뤄지므로 그 실행에서 반영 |
| 텔레그램 명령(`/add`)을 보냈는데 반응 없음 | 봇은 **다음 실행 때** 명령을 읽습니다. 수동 실행(또는 최대 30분 대기) 후 확인. 본인 chat_id 의 채팅방인지 확인 |
| 60일간 스케줄이 멈춤 | GitHub 이 비활성 저장소의 schedule 을 끕니다. Actions 탭 → **Enable workflow** |

---

## 10. 보안·개인정보 주의

- 봇 토큰과 API 키는 GitHub **Secrets** 에만 저장되고, Actions 실행 로그에도 출력되지 않습니다.
- `state/seen.json` 에는 발송한 공시 번호·뉴스 제목 해시·종목별 마지막 알림 시각만 저장됩니다.
- 저장소를 **Public** 으로 만들면 `portfolio.json` 의 관심 종목 목록이 공개됩니다. 반드시 **Private** 을 권장합니다.
- 봇은 읽기(공시·RSS)와 텔레그램 발송만 하며, 증권 계좌·주문과는 연결되지 않습니다.
