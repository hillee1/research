# 📈 관심종목 공시·뉴스 텔레그램 알림 봇 (v1.2)

GitHub Actions 에서 무료로 주기 실행되는 **개인용 주식 공시·뉴스 알림 봇**입니다.
`portfolio.json` 에 등록한 관심 종목 **+ 고객사·경쟁사·공급사(관계회사)** 에 대해

1. **DART 공시**(OpenAPI)와 **Google News 최신 기사**(RSS, 국문·영문)를 새로 수집하고,
2. **중요도**를 두 단계로 나눠 — **긴급은 시간대와 무관하게 즉시**, **일반은 평일 09:00~18:00 정기 창에 모아** — 보냅니다.
3. **Gemini(또는 OpenAI) API** 로 ① 공시·뉴스 요약 ② 호재/악재/중립 판단 ③ 관계회사 이슈가 **어떤 관심 종목에 어떤 경로로 영향**을 주는지 분석해,
4. **텔레그램 봇**으로 알림을 보내고 처리 상태(`state/seen.json`)를 저장소에 자동 커밋합니다.

> ⚠️ AI 분석은 공시·뉴스 헤드라인을 바탕으로 한 참고용 해석이며 투자 권유가 아닙니다. 매수·매도 판단의 책임은 본인에게 있습니다.

---

## 0. 2026-12-17 업데이트 (v1.2) — 무엇이 바뀌었나

| # | 요청 | 반영 내용 |
|---|---|---|
| 1 | 중요도에 따라 발송 방식을 다르게 | 항목마다 **`urgent`(긴급) / `normal`(일반)** 로 분류합니다. 긴급은 실적 쇼크·어닝 미스, 회계문제(분식·횡령·감사의견·재무제표 정정), 계약 취소/해지, 가이던스 하향, 유상증자·상장폐지·거래정지·대규모 리콜/사고·핵심 고객사 수주 취소 등입니다(키워드 사전은 `main.py` 의 `URGENT_…` 목록, 추가는 `settings.urgent_keywords_extra`). |
| 2 | 긴급은 09:00~18:00 외에도 발송 | 긴급은 **시간대·요일과 무관하게 발견 즉시** `🚨 [긴급]` 헤더로 보냅니다. 일반은 **평일 09:00~18:00(KST)** 정기 창에서만 보내고, 그 밖의 시간에 모인 일반 소식은 `state/seen.json` 의 **`pending_normal` 큐**에 쌓아 두었다가 다음 창에 함께 보냅니다(큐 상한·보관 기한 설정 가능). |
| 3 | 관계회사(고객사·경쟁사·공급사) 포함 | `portfolio.json` 에 **`related_companies`**(25곳 기본 제공)를 추가했습니다. 항목마다 `relation`(고객사/경쟁사/공급사), `linked_stocks`(영향 받는 관심 종목), `search_lang`(`ko`/`en`/`both`)을 지정하고, **국내 상장사는 `stock_code` 를 넣으면 DART 공시까지** 확인합니다. AI 프롬프트에 “어떤 관심 종목의 고객사/경쟁사/공급사인지”를 함께 넘겨 시사점을 분석하고, 알림에는 `🔗 관계회사` 블록으로 표시합니다. `/list` 로 연동 현황을 볼 수 있습니다. |
| 4 | Actions 무료 한도에 맞춘 주기 | 평일 09:00~18:00 **10분 간격**, 그 밖(평일 야간·주말)은 **1시간 간격**으로 재편했습니다(하루 평일 69회·주말 24회 ≈ **월 1,700회**, 2,000분 한도 내). 1~2분 내 즉시 발송이 필요할 때를 위한 **연속 실행 모드**(`python main.py --loop --interval 120`)도 추가했습니다. |

**저장소에서 교체해야 하는 파일 4개**

| 파일 | 필수 | 내용 |
|---|---|---|
| `main.py` | ✅ 필수 | 2단계 발송·관계회사 수집·연속 실행 모드 |
| `portfolio.json` | ✅ 필수 | `related_companies` 25곳 + 새 `settings` 키 |
| `.github/workflows/stock-alert.yml` | ✅ 필수 | 새 cron 6줄(10분·1시간 간격) |
| `README.md` | 선택 | 이 문서 |

`state/` 폴더는 그대로 두어도 됩니다. 새 `state/seen.json` 키(`pending_normal`, `last_normal_alert` 등)는 첫 실행 때 자동으로 채워집니다.
GitHub 웹에서 각 파일을 열어 **전체 내용을 지우고 새 내용으로 붙여넣은 뒤 Commit** 하면 다음 실행부터 적용됩니다.

---

## 1. 파일 구성

```
stock-telegram-bot/
├─ .github/workflows/stock-alert.yml   # Actions 스케줄(평일 10분·그 외 1시간) + 실행/커밋
├─ main.py                             # 봇 본체 (수집 → 중요도 분류 → AI 분석 → 텔레그램 발송 → 상태 저장)
├─ portfolio.json                      # 관심 종목 + 관계회사 + 설정
├─ requirements.txt                    # 의존성 (requests 하나만 사용)
├─ state/seen.json                     # 발송 이력·일반 소식 대기 큐·수신 update_id (자동 갱신·커밋)
├─ state/corp_codes.json               # DART corp_code 캐시 (자동 생성·커밋)
├─ README.md                           # 이 문서
└─ .gitignore
```

---

## 2. 준비물

| 항목 | 어디서 | 비고 |
|---|---|---|
| `TELEGRAM_BOT_TOKEN` | 텔레그램 **@BotFather** 에서 받은 봇 토큰 | 이미 보유 |
| `TELEGRAM_CHAT_ID` | 봇과의 채팅방 chat_id | 이미 확인하신 값 |
| `DART_API_KEY` | [opendart.fss.or.kr](https://opendart.fss.or.kr) 회원가입 → **인증키 신청** | 무료, 공시 조회용(관심 종목 + 국내 상장 관계회사) |
| `GEMINI_API_KEY` | [Google AI Studio](https://aistudio.google.com) → **Get API key** | 무료 티어 사용 가능, 기본 선택 |
| (선택) `OPENAI_API_KEY` | [platform.openai.com](https://platform.openai.com) → API keys | Gemini 대신 쓸 때만. 둘 다 있으면 Gemini 우선 |

> 🔐 토큰·키는 절대 `main.py`·`portfolio.json`·README 에 적지 말고, 아래 **Secrets** 에만 넣으세요. 저장소는 **Private** 을 권장합니다.

---

## 3. 처음 설정하기 (순서대로)

### ① GitHub 저장소 만들기

1. GitHub 오른쪽 위 **+** → **New repository**
2. Repository name: 예) `stock-telegram-bot`
3. **Private** 선택 → **Create repository**

### ② 파일 업로드

1. 받은 `stock-telegram-bot.zip` 압축을 풉니다.
2. 저장소 페이지에서 **Add file → Upload files** 를 클릭합니다.
3. 압축을 푼 폴더 **안의 내용물 전체**를 드래그합니다.
   - `main.py`, `portfolio.json`, `requirements.txt`, `README.md`, `.gitignore`
   - `state` 폴더 (`seen.json`, `corp_codes.json`)
   - **`.github` 폴더** (숨김 폴더이니 탐색기에서 '숨김 항목 표시'를 켜고 `.github/workflows/stock-alert.yml` 이 함께 올라가게 하세요)
4. **Commit changes** → **Commit changes**.

> 💡 `.github` 폴더가 업로드되지 않았다면: **Add file → Create new file** → 파일 이름에 `.github/workflows/stock-alert.yml` 을 정확히 입력하고 압축 파일 안의 같은 내용을 붙여넣은 뒤 Commit 하세요.

### ③ Secrets 등록

저장소 → **Settings → Secrets and variables → Actions → New repository secret**

| Secret 이름 | 값 |
|---|---|
| `TELEGRAM_BOT_TOKEN` | BotFather 에서 받은 봇 토큰 (예: `123456789:AA...`) |
| `TELEGRAM_CHAT_ID` | 본인 chat_id (숫자) |
| `DART_API_KEY` | DART OpenAPI 인증키 (32자리) |
| `GEMINI_API_KEY` | Google AI Studio API 키 (**또는** `OPENAI_API_KEY` 하나만) |
| (선택) `OPENAI_API_KEY` | Gemini 대신 OpenAI 를 쓸 때 |

> 선택: 같은 화면의 **Variables** 에 `GEMINI_MODEL`(예: `gemini-3.8-flash`) 또는 `OPENAI_MODEL`(예: `gpt-4o-mini`)을 등록하면 모델을 고정할 수 있습니다. 비워 두면 기본 후보를 순서대로 시도하고, 모두 실패하면 사용 가능한 모델을 자동 탐색합니다.

### ④ Actions 권한 켜기

1. 저장소 → **Settings → Actions → General**
2. **Workflow permissions** → **Read and write permissions** → **Save**
3. **Actions** 탭에서 **I understand my workflows, go ahead and enable them** 클릭

### ⑤ 수동 실행 테스트

1. 저장소 → **Actions** → 왼쪽 **관심종목 공시·뉴스 텔레그램 알림** → **Run workflow**
2. `test_message` 체크 ✅ → **Run workflow**
3. 1~2분 뒤 로그 확인: `실행 완료 · 긴급 N건 …` 이 보이면 성공. 텔레그램에 “🔔 테스트 알림입니다…” 와 그 실행에서 찾은 소식이 도착합니다.
4. 로그에서 확인할 줄
   - `새 소식 N건 — 긴급 N건 · 일반 N건` : 중요도 분류 결과
   - `[긴급] … 즉시 발송` / `[일반] 정기 창(…) …` : 어떤 기준으로 보냈는지
   - `일반 소식은 지금 보내지 않습니다(…) — 대기 N건` : 창 밖이라 큐에 쌓은 경우

> 첫 실행은 워터마크가 없어 최근 24시간(뉴스)·최근 2일(공시) 소식이 한꺼번에 “일반”으로 잡힙니다. 이때는 긴급만 즉시 오고, 일반은 큐에 쌓여 다음 정기 창부터 조금씩 도착합니다. 두 번째 실행부터는 직전 실행 이후 새 소식만 대상입니다.

### ⑥ 자동 실행 확인

워크플로우 스케줄은 아래와 같습니다(GitHub cron 은 **UTC**, 표의 시각은 **KST**). 자세한 계산은 [8장](#8-실행-주기--무료-한도-계산) 참고.

| cron (UTC) | KST 실행 시각 | 횟수 |
|---|---|---|
| `*/10 0-8 * * 1-5` | 평일 09:00 ~ 17:50, 10분 간격 | 54회/일 |
| `0 9 * * 1-5` | 평일 18:00 | 1회/일 |
| `0 10-14 * * 1-5` | 평일 19:00 ~ 23:00, 1시간 간격 | 5회/일 |
| `0 15-23 * * *` | 매일 00:00 ~ 08:00, 1시간 간격 | 9회/일 |
| `0 0-9 * * 0,6` | 토·일 09:00 ~ 18:00, 1시간 간격 | 10회/일 |
| `0 10-14 * * 0,6` | 토·일 19:00 ~ 23:00, 1시간 간격 | 5회/일 |

- GitHub Actions 무료 스케줄은 몇 분(때로 수십 분) 늦게 실행될 수 있습니다. 늦게 실행돼도 긴급은 그 실행에서 바로, 일반은 “마지막 일반 발송 후 25분 경과” 규칙으로 다음 실행에서 보냅니다.
- 저장소에 60일간 커밋이 없으면 GitHub 이 스케줄을 끕니다. 이 봇은 상태를 커밋하지만, 그래도 **Actions → Enable workflow** 로 다시 켤 수 있습니다.

---

## 4. 관심 종목 추가·수정 (2가지)

### 방법 1) GitHub 웹에서 `portfolio.json` 직접 수정

`portfolio.json` → 연필 아이콘 → 아래처럼 종목을 추가/수정 → **Commit changes**.

```json
{
  "name": "카카오",
  "code": "035720",
  "enabled": true
}
```

- **개별 종목 끄기**: `"enabled": false` / **그룹 전체 끄기**: `"groups" → "sub_materials" → "enabled": false`
- `aliases` (선택): 뉴스 제목에서 함께 찾을 별칭. 예) `["SK하이닉스", "하이닉스"]`
- `exclude_terms` (선택): 제목에 이 단어가 들어간 기사는 제외. 예) `현대건설` 에 `["현대건설기계"]`
- `related` (선택): 이 종목과 연결할 관계회사 id 목록. 예) `"related": ["nvidia", "tsmc"]` (5장 참고)

### 방법 2) 텔레그램 채팅방에서 명령어

| 명령 | 설명 | 예 |
|---|---|---|
| `/list` | 등록 종목 + **관계회사 연동 현황** 보기 | `/list` |
| `/add 종목명 종목코드` | 직접 추가(`custom`) 그룹에 추가 | `/add 카카오 035720` |
| `/add 종목명 종목코드 그룹` | 원하는 그룹에 추가 (`core`, `sub_materials`, `custom`) | `/add 한미반도체 042700 sub_materials` |
| `/remove 종목명` 또는 `/remove 종목코드` | 종목 삭제 | `/remove 카카오` |
| `/help` | 명령어 도움말 | `/help` |

- 명령은 **다음 실행 때(최대 10분)** 반영되고 결과를 답장합니다.
- 추가 시 네이버 금융 공개 API 로 종목코드·공식 종목명을 확인합니다.
- 본인 `TELEGRAM_CHAT_ID` 채팅방에서 온 명령만 처리합니다.

---

## 5. 관계회사(고객사·경쟁사·공급사) 추가·수정

`portfolio.json` 의 **`related_companies`** 배열에 항목을 추가하면 됩니다. 기본으로 25곳이 들어 있습니다(엔비디아·마이크론·TSMC·마이크로소프트·애플·구글·메타·아마존·브로드컴, ASML·도쿄일렉트론·램리서치·어플라이드머티리얼즈·KLA, GE버노바·지멘스에너지·이튼, 삼성전자·SK하이닉스·대덕전자·효성중공업·LS일렉트릭·산일전기·한국전력·대우건설).

```json
{
  "id": "nvidia",
  "name": "엔비디아",
  "query": "NVIDIA",
  "aliases": ["NVIDIA", "엔비디아"],
  "relation": "고객사",
  "linked_stocks": ["005930", "000660", "042700", "403870"],
  "search_lang": "both",
  "exclude_keywords": ["price target", "stock forecast", "주가 전망", "목표주가"],
  "note": "AI 서버·HBM 수요처"
}
```

| 필드 | 필수 | 설명 |
|---|---|---|
| `name` | ✅ | 알림에 표시할 이름 |
| `query` | ✅ | Google News 검색어. **해외 기업은 영문**(예: `GE Vernova`), 국내 기업은 한글 |
| `relation` | ✅ | `고객사` / `경쟁사` / `공급사` (겸하는 경우 `고객사·경쟁사` 처럼 표기) |
| `linked_stocks` | ✅ | 이 회사 이슈가 영향을 주는 **관심 종목코드** 배열. 종목명으로 적어도 코드로 바꿔 인식합니다 |
| `search_lang` | | `ko` / `en` / `both`. 생략 시 국내 상장(`stock_code` 있음)은 `ko`, 해외는 `en` |
| `stock_code` | | **국내 상장사**면 6자리 코드. 넣으면 **DART 공시까지** 함께 확인합니다 |
| `id` | | AI 응답·상태 키로 쓰는 영문 식별자. 생략하면 `query` 로 자동 생성 |
| `aliases` | | 제목 매칭용 별칭 배열 (예: `["TSMC", "타이완반도체"]`) |
| `exclude_keywords` | | 제목에 이 말이 있으면 그 기사를 버립니다(잡음 줄이기, 예: `price target`) |
| `exclude_terms` | | 제목 매칭에서 지울 단어(다른 회사 기사 섞임 방지) |
| `enabled` | | `false` 면 이 관계회사는 수집하지 않습니다 |
| `note` | | 관리용 메모(알림에는 나오지 않음) |

**동작 방식**

- 뉴스: `query` 로 Google News RSS 를 검색하고 **제목에 회사명·별칭이 들어간 기사만** 사용합니다. `search_lang: both` 면 국문·영문을 함께 찾고 같은 제목은 한 번만 씁니다.
- 공시: `stock_code` 가 있는 국내 상장 관계회사는 DART 공시 목록도 조회합니다(관심 종목과 같은 중복 방지 규칙).
- AI: 프롬프트에 `REL_<ID>` 블록으로 **“무엇의 고객사/경쟁사/공급사인지, 연결 종목은 무엇인지”** 를 함께 넘겨, 그 이슈가 내 종목에 미치는 경로(수주·공급·가격·경쟁)를 분석하게 합니다.
- 표시: 알림에 `🔗 관계회사 · 엔비디아 · 고객사 → 영향 종목: 삼성전자(005930) …` 블록으로 나옵니다.
- 한 번에 보내는 관계회사 수는 `settings.max_related_per_run`(기본 4곳), 회사당 뉴스는 `max_related_news_per_company`(기본 2건)로 제한됩니다. 나머지는 다음 정기 창에서 이어서 나옵니다.

> Google News 요청이 많은 것 같으면(로그에 `뉴스 RSS HTTP 429`) `settings.related_fetch_interval_minutes` 를 `30` 처럼 올려 관계회사 수집을 30분에 한 번으로 줄이거나, `related_companies` 일부를 `"enabled": false` 로 두세요.

---

## 6. 알림 동작 방식 (긴급 / 일반)

### 6-1. 중요도 분류

| 구분 | 기준(요약) | 발송 |
|---|---|---|
| 🚨 **긴급(urgent)** | **공시**: 유상증자·감자, 상장폐지·거래정지·관리종목·불성실공시, 횡령·배임·감사의견 거절·재무제표 정정, 계약 해지·수주 취소, 영업/가동/생산 중단, 가이던스·전망 하향, 리콜·화재·폭발, 파산·회생절차, **잠정실적 공시**(`settings.urgent_include_earnings_release`)<br>**뉴스**: 어닝 쇼크·어닝 미스·영업이익 급감·적자전환, 가이던스 하향, 분식회계·횡령·배임·회계 오류, 계약 취소·해지·납품 중단, 유상증자·상장폐지·거래정지, 리콜·공장 중단·화재, 압수수색, (영문) *earnings miss / guidance cut / recall / delisting / bankruptcy* 등 | **시간대·요일 무관 즉시** (`🚨 [긴급]` 헤더) |
| **일반(normal)** | 그 밖의 모든 공시·뉴스 | **평일 09:00~18:00(KST) 정기 창**에서만. 창 밖에 모인 소식은 대기 큐에 저장 후 다음 창에 함께 발송 |

- 긴급 판단은 AI 가 아니라 **키워드 사전(결정적 규칙)** 으로 합니다. 오탐이 있으면 `settings.urgent_keywords_exclude`(예: `["목표주가"]`)로 빼고, 놓친 유형은 `settings.urgent_keywords_extra`(예: `["단일판매", "공급계약 취소"]`)로 추가하세요.
- `'화재안전 점검'`, `삼성화재`(보험사), `폭발적 성장` 처럼 뜻이 다른 표현은 긴급에서 제외합니다.

### 6-2. 일반 소식 정기 창

- **평일(월~금) 09:00 ~ 18:00 KST** 안에서만 발송합니다. 판정 규칙:
  1. 분이 `00~09` 또는 `30~39` (10분 cron 이 정시에 돌면 매번 발송)
  2. 또는 **마지막 일반 발송 후 25분 이상** 경과 (cron 이 늦게 돌아 슬롯을 놓친 경우)
- 창 밖(평일 야간·주말·공휴일 포함)에 모인 일반 소식은 `state/seen.json` → `pending_normal` 에 쌓입니다.
  - 상한 `settings.pending_normal_limit`(기본 150건), 보관 `pending_normal_ttl_hours`(기본 168시간=7일), 종목·종류별 상한(`max_news_per_stock`, `max_disclosures_per_stock`)으로 **큐가 무한정 커지지 않습니다.**
  - 다음 정기 창에서 `max_stocks_per_run`(기본 6종목)·`max_related_per_run`(기본 4곳)만큼 꺼내 보내고, 나머지는 큐에 남아 다음 창에 이어서 나옵니다.
  - 업무 시간 외에 쌓인 소식이 섞여 있으면 헤더에 `⚠️ 업무 시간 외에 모아 둔 소식 N건을 함께 보냅니다.` 가 붙습니다.
- **공휴일**은 따로 구분하지 않습니다(평일이면 창이 열립니다). 긴급은 어느 경우든 즉시 발송입니다.

### 6-3. 수집·분석·표시

- **공시(DART)**: `corpCode.xml` 을 자동으로 받아 종목코드 → `corp_code` 를 매핑·캐시합니다. 관심 종목 + `stock_code` 가 있는 관계회사. 최근 `disclosure_lookback_days`(기본 2일), 이미 보낸 `rcept_no` 는 중복 발송하지 않으며, 주주명부·임원 소유상황 같은 형식적 공시는 기본 제외(`include_routine_disclosures`).
- **뉴스(Google News RSS)**: 관심 종목은 국문, 관계회사는 `search_lang` 대로. 제목에 종목명·별칭이 들어간 기사만, 제목 해시+종목별 마지막 확인 시각으로 중복 차단.
- **AI 분석**: `GEMINI_API_KEY` 우선, 없으면 `OPENAI_API_KEY`, 둘 다 없으면 원문 목록만 전송.
  - 종목 블록: `[공시·뉴스 요약]`(2~3줄) + `[주가 인사이트]`(판단·이유·영향·체크포인트)
  - 관계회사 블록: `[관계회사 이슈 요약]` + `[관심 종목 시사점]`(영향 종목·판단·이유·체크포인트)
  - 모델: `GEMINI_MODEL` → 지난 실행에서 성공한 모델 → 기본 후보(`gemini-3.8-flash` → `gemini-4-hydrogen` → `gemini-3.5-flash-lite` …) → 모두 실패하면 `ListModels` 로 현재 사용 가능한 flash 계열을 찾아 재시도. 어떤 모델을 썼는지는 로그의 `Gemini 모델 사용: …` 에 남습니다.
- **텔레그램 전송**: `parse_mode: HTML`, 긴 URL 은 `원문`·`공시` 짧은 하이퍼링크. 4096자 제한은 **종목·관계회사 블록과 줄 단위**로 나눠 태그가 잘리지 않게 하고, HTML 파싱 오류가 나면 **그 메시지부터 일반 텍스트로 자동 폴백**합니다. 본문은 모두 이스케이프합니다.

### 6-4. 알림 예시

**긴급(밤 22:00, 평일)**

```
🚨 [긴급] 관심종목 속보
2026-12-17 22:00 KST · 새 소식 1종목 (최우선 관심 1) · 관계회사 1곳

━━━━━━━━━━━━━━
■ 삼성전자 (005930) · 최우선 관심
🚨 긴급 사유: 공시 유형 '유상증자'
[공시]
• 🚨 12/17 주요사항보고서(유상증자결정) · 공시

🤖 AI 분석
[공시·뉴스 요약]
  • 1조원 규모 유상증자 결정 …
[주가 인사이트]
  • 판단: 악재
  …
```

**일반(평일 10:30, 대기 큐 포함)**

```
📈 관심종목 공시·뉴스 알림
2026-12-18 10:30 KST · 새 소식 2종목 (메모리 소부장 2) · 관계회사 1곳
⚠️ 업무 시간 외에 모아 둔 소식 3건을 함께 보냅니다.

━━━━━━━━━━━━━━
■ 한미반도체 (042700) · 메모리 소부장
[뉴스]
• 한미반도체, HBM 본더 4세대 수주 확대 … (연합뉴스 · 12/18 09:52) · 원문

🤖 AI 분석
…

━━━━━━━━━━━━━━
🔗 관계회사 · 엔비디아 · 고객사
   → 영향 종목: 삼성전자(005930) · SK하이닉스(000660) · 한미반도체(042700) · HPSP(403870)
[뉴스]
• 엔비디아, 차세대 AI 칩 출하 앞당겨 … (로이터 · 12/18 08:10) · 원문

🤖 AI 분석
[관계회사 이슈 요약]
  • …
[관심 종목 시사점]
  • 영향 종목: 한미반도체(042700) — 본더 발주 확대 기대
  • 판단: 호재
```

---

## 7. 설정값 (`portfolio.json` → `settings`)

| 설정 | 기본값 | 설명 |
|---|---|---|
| `max_stocks_per_run` | 6 | 한 알림에 담을 최대 종목 수(1~25) |
| `max_news_per_stock` | 3 | 종목당 한 알림의 최대 뉴스 수(1~10) |
| `max_disclosures_per_stock` | 5 | 종목당 한 알림의 최대 공시 수(1~10) |
| `news_lookback_hours` | 24 | 뉴스 검색 기간(시간) |
| `disclosure_lookback_days` | 2 | DART 공시 조회 기간(일, 1~7) |
| `include_routine_disclosures` | false | true 면 주주명부·임원 소유상황 등 형식적 공시도 발송 |
| `news_enabled` | true | 뉴스 수집 on·off (false 면 공시만) |
| `disclosures_enabled` | true | 공시 수집 on·off (false 면 뉴스만) |
| `max_seen_items` | 3000 | `seen.json` 에 보관하는 발송 이력 수 |
| `normal_window_start_hour` | 9 | 일반 소식 정기 창 시작(KST) |
| `normal_window_end_hour` | 18 | 일반 소식 정기 창 끝(KST, cron 지연 10분 허용) |
| `normal_min_gap_minutes` | 25 | 마지막 일반 발송 후 이 시간이 지나면 다음 실행에서 발송 |
| `pending_normal_limit` | 150 | 대기 큐 최대 건수(넘으면 오래된 것부터 버림) |
| `pending_normal_ttl_hours` | 168 | 대기 큐 보관 시간(시간) |
| `urgent_include_earnings_release` | true | 잠정실적 공시도 긴급으로 볼지 |
| `urgent_keywords_extra` | [] | 긴급으로 추가할 키워드(공시명·뉴스 제목 공통) |
| `urgent_keywords_exclude` | [] | 긴급에서 뺄 키워드 |
| `related_enabled` | true | 관계회사 수집 on·off |
| `max_related_per_run` | 4 | 한 알림에 담을 최대 관계회사 수 |
| `max_related_news_per_company` | 2 | 관계회사당 최대 뉴스 수 |
| `related_news_lookback_hours` | 12 | 관계회사 뉴스 검색 기간(시간) |
| `related_fetch_interval_minutes` | 0 | 0=매 실행 수집, >0 이면 그 간격마다만(429 완화용) |

---

## 8. 실행 주기 · 무료 한도 계산

GitHub Actions 과금은 **실행 1회당 최소 1분으로 올림**됩니다(1분 1초 걸려도 2분). Private 저장소 무료 한도는 **월 2,000분**입니다.

| 구간 (KST) | 간격 | 하루 횟수 |
|---|---|---|
| 평일 09:00 ~ 17:50 | 10분 | 54 |
| 평일 18:00 | – | 1 |
| 평일 19:00 ~ 23:00 | 1시간 | 5 |
| 매일 00:00 ~ 08:00 | 1시간 | 9 |
| 토·일 09:00 ~ 18:00 | 1시간 | 10 |
| 토·일 19:00 ~ 23:00 | 1시간 | 5 |
| **합계** | | **평일 69회 · 주말 24회** |

- 월(약 4.3주) 기준 **약 1,700회** → 실행 1회가 1분 이내로 끝나면 **월 1,700분**으로 한도(2,000분) 안입니다.
- 워크플로우는 체크아웃 최소화(`fetch-depth: 1`), 캐시 없는 `pip install`(의존성 1개), `timeout-minutes: 8` 로 실행 시간을 줄였습니다. 로그의 `소요 시간: N초` 로 실제 시간을 확인하세요.
- **실행이 60초를 넘겨 2분으로 과금되기 시작하면** 한도가 빠듯해집니다. 그럴 때는 아래 “절약 모드”로 cron 을 줄이세요(월 약 1,100회 → 1분 과금이면 1,100분, 2분 과금이어도 2,200분 수준).

**절약 모드 예시** (`.github/workflows/stock-alert.yml` 의 `schedule` 만 교체)

```yaml
  schedule:
    - cron: '*/15 0-8 * * 1-5'   # 평일 09:00~17:45, 15분 간격 (36회/일)
    - cron: '0 9 * * 1-5'        # 평일 18:00
    - cron: '0 10-14 * * 1-5'    # 평일 19:00~23:00
    - cron: '0 15-23 * * *'      # 매일 00:00~08:00
    - cron: '0 0-9 * * 0,6'      # 토·일 09:00~18:00
    - cron: '0 10-14 * * 0,6'    # 토·일 19:00~23:00
```

- 사용량은 GitHub **Settings → Billing** 에서 확인할 수 있습니다.
- cron 을 아예 멈추려면 `schedule` 블록을 지우고 `workflow_dispatch` 만 남기세요.

---

## 9. 1~2분 내 즉시 발송이 필요할 때 (연속 실행 모드)

GitHub Actions 는 무료·스케줄 실행이 수 분 늦을 수 있습니다. 정말 빠른 긴급 대응이 필요하면 **개인 PC·서버·NAS** 에서 봇을 계속 돌릴 수 있습니다.

```bash
pip install -r requirements.txt
export TELEGRAM_BOT_TOKEN=... TELEGRAM_CHAT_ID=... DART_API_KEY=... GEMINI_API_KEY=...

python main.py                        # 한 번만 실행 (Actions 와 동일)
python main.py --loop --interval 120  # 2분마다 계속 실행 (Ctrl+C 로 중지)
python main.py --loop --interval 60 --max-runs 5   # 시험용: 1분 간격 5회
python main.py --dry-run              # 텔레그램으로 보내지 않고 화면에만 출력
```

- 연속 실행 중에도 **긴급은 발견 즉시**, 일반은 평일 09:00~18:00 정기 창에서만 발송합니다(같은 규칙).
- 이 모드에서는 GitHub Actions 스케줄을 꺼 두거나(절약), 그대로 두어도 됩니다. 두 곳에서 동시에 돌리면 같은 소식을 두 번 보낼 수 있으니 **한 곳만** 운영하세요.
- 상태는 같은 `state/seen.json` 을 쓰므로, 옮겨 다닐 때는 파일을 함께 복사하세요.

---

## 10. 환경변수 정리

| 이름 | 필수 | 설명 |
|---|---|---|
| `TELEGRAM_BOT_TOKEN` | ✅ | 텔레그램 봇 토큰 |
| `TELEGRAM_CHAT_ID` | ✅ | 알림 받을 본인 chat_id |
| `DART_API_KEY` | 공시 사용 시 | DART OpenAPI 인증키 |
| `GEMINI_API_KEY` | AI 분석용(택1) | Gemini 키 (있으면 OpenAI 보다 우선) |
| `OPENAI_API_KEY` | AI 분석용(택1) | OpenAI 키 |
| `GEMINI_MODEL` | 선택 | 사용할 Gemini 모델 고정 |
| `OPENAI_MODEL` | 선택 | 기본 `gpt-4o-mini` |
| `TEST_MESSAGE` | 선택 | `true` 면 봇 연결 테스트 알림 전송 |
| `DRY_RUN` | 선택 | `true` 면 텔레그램으로 보내지 않고 로그만 (상태 파일도 변경 안 함) |

---

## 11. 자주 쓰는 수정 예시

**종목 잠시 끄기**

```json
{ "name": "심텍", "code": "222800", "enabled": false }
```

**관계회사 하나 추가 (국내 상장사, 공시까지)**

```json
{
  "id": "hanmi_customer",
  "name": "SK하이닉스",
  "query": "SK하이닉스",
  "relation": "고객사",
  "linked_stocks": ["042700"],
  "search_lang": "ko",
  "stock_code": "000660"
}
```

**해외 경쟁사 하나 추가 (영문 뉴스만)**

```json
{
  "id": "advantest",
  "name": "어드반테스트",
  "query": "Advantest",
  "aliases": ["Advantest", "어드반테스트"],
  "relation": "경쟁사",
  "linked_stocks": ["042700", "089030"],
  "search_lang": "en",
  "exclude_keywords": ["price target"]
}
```

**긴급 키워드 손보기**

```json
"urgent_keywords_extra": ["단일판매", "공급계약 취소", "어닝 서프라이즈"],
"urgent_keywords_exclude": ["목표주가", "증권사"]
```

**뉴스는 끄고 공시만**: `settings.news_enabled` → `false`

---

## 12. 문제 해결

| 증상 | 해결 |
|---|---|
| Actions 탭에 워크플로우가 안 보임 | `.github/workflows/stock-alert.yml` 경로 확인(`.github` 앞 점 포함) 후 Actions 탭 새로고침 |
| 커밋·푸시 실패(`403`) | Settings → Actions → General → **Workflow permissions → Read and write permissions** |
| `환경변수 TELEGRAM_BOT_TOKEN ... 필요` | Secrets 이름 오타 확인(대소문자) |
| `텔레그램 전송 실패 HTTP 401` | 봇 토큰 오류 — BotFather 토큰 재확인 |
| `HTTP 400 ... chat not found` | `TELEGRAM_CHAT_ID` 오류 — 봇과 대화방에서 `/start` 후 재확인 |
| `DART ... 010` / `020` | DART 인증키 오류 또는 호출 한도 초과 |
| `AI 분석 호출 실패: Gemini HTTP 429` | 무료 티어 한도. 다음 후보 모델로 자동 재시도하고, 모두 막히면 그 실행은 원문만 전송. `OPENAI_API_KEY` 추가 또는 `max_stocks_per_run` 축소 |
| `AI 분석 호출 실패: … 없음(404)` | 자동으로 ListModels 탐색. 그래도 보이면 로그의 `Gemini '모델명' 실패` / `ListModels 실패` 줄 확인 |
| `Gemini 키/권한 오류: API key not valid` | `GEMINI_API_KEY` 재발급 후 Secrets 교체 |
| 긴급 알림이 너무 자주 온다 | `urgent_keywords_exclude` 에 잡음 키워드 추가, `urgent_include_earnings_release` 를 `false` 로 |
| 긴급인데 일반으로 왔다 | `urgent_keywords_extra` 에 표현 추가(예: `["단일판매"]`) |
| 밤에 일반 알림이 왔다 | 정상 동작이 아닙니다. 로그의 `[일반] 정기 창(...)` 줄과 서버 시각을 확인하세요(창은 KST 기준) |
| 정기 창인데 알림이 안 온다 | ① 새 소식·대기 큐가 없을 수 있음(로그 `대기 0건`) ② `news_enabled`/`disclosures_enabled` ③ `뉴스 조회 오류`/`DART 조회 실패` ④ 신규 종목은 corp_code 매핑이 첫 실행에 필요 |
| 어제 봤던 뉴스가 또 온다 | 같은 사건의 다른 제목 기사는 별개로 처리됩니다. `state/seen.json` 을 지우면 이력이 초기화됩니다(다음 실행은 24시간치를 다시 잡음) |
| 관계회사 알림이 너무 많다 | `max_related_per_run`(4→2), `max_related_news_per_company`(2→1), 또는 해당 회사 `"enabled": false` |
| `뉴스 RSS HTTP 429` | 동시 요청이 많을 때. 자동 재시도 후에도 실패한 종목만 빠집니다. `related_fetch_interval_minutes`(예: 30)로 관계회사 수집 주기를 늘리세요 |
| 알림이 너무 자주 온다 | `max_stocks_per_run`↓, `max_news_per_stock`↓, cron 간격 완화 |
| 60일간 스케줄이 멈춤 | Actions 탭 → **Enable workflow** |

---

## 13. 보안·개인정보 주의

- 봇 토큰과 API 키는 GitHub **Secrets** 에만 저장되고 Actions 로그에도 출력되지 않습니다.
- `state/seen.json` 에는 발송한 공시 번호·뉴스 제목 해시·종목별 마지막 알림 시각·대기 큐(제목/링크)만 저장됩니다.
- 저장소를 **Public** 으로 만들면 `portfolio.json` 의 관심 종목·관계회사 목록이 공개됩니다. **Private** 을 권장합니다.
- 봇은 읽기(공시·RSS)와 텔레그램 발송만 하며, 증권 계좌·주문과는 연결되지 않습니다.
