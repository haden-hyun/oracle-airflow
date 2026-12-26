# Airflow — 개인 데이터 파이프라인

- 개인 자산·시장 데이터 수집·적재용 Airflow 3.3.2
- 프로젝트 단위 구성: `plugins/<project>/` 라이브러리 + `dags/` DAG 파일
- 현재 프로젝트: **asset-flow** (KIS·Upbit·FnGuide API + 수기 원장 → 일별 자산·시세·배당)
- 변경·사고 이력: [docs/history.md](docs/history.md)

## 규칙

- dag_id = 파일명 = `{도메인}_{동사}_{대상}` (예: `account_ingest_asset_daily`)
  - 도메인 `account`·`market`·`auth` / 동사 `ingest`·`rebuild`·`upsert`·`issue`
- 프로젝트 간 import 금지, 공통 코드는 `plugins/shared/` (필요해지면 생성 — 현재 없음)
- 설정 분리
  - 비밀(키·계좌번호): `secrets/*.yaml` (서버 전용)
  - 비밀 아닌 설정: `dags/config/*.yaml` (커밋)
  - 인프라 비밀: `.env` (서버 전용)
- DAG 최상위(파싱 시점)에서 secrets·Variable·DB 접근 금지
- 모든 함수 docstring `Purpose / Parameter / Input / Output` (`tests/test_style.py` 강제)
- 스키마 변경 = `db/migrations/NNN_*.sql` (사람이 적용 → [db/migrations/README.md](db/migrations/README.md))
- 적재 행 1회성 보정 = `scripts/oneoff/YYYY-MM-DD_*.sql` (`BEGIN`/`COMMIT` 한 파일, 재실행 안전, 가드 실패 시 `RAISE`, 적용법은 migrations 와 같음)

## 인프라

| 항목 | 값 |
|---|---|
| 버전 | Airflow 3.3.2, Python 3.12, 이미지 `local/airflow:3.3.2-py3.12` |
| Executor | LocalExecutor (단일 서버) |
| 컴포넌트 | `api-server` · `scheduler` · `dag-processor` · `postgres` (triggerer 는 profile `triggerer`, 미기동) |
| 메타 DB | postgres:16 컨테이너, 볼륨 `airflow_pgdata16`, 포트 미노출 |
| 자산 DB | 호스트 PostgreSQL `asset` (`host.docker.internal`, conn `postgres_asset`, role `haejun`) |
| 인증 | FAB, 관리자 = `.env` `_AIRFLOW_WWW_USER_*` |
| 알림 | Discord (`ASSET_FLOW_ENV=prod` → `discord_alert`, 그 외 → `discord_alert_test`) |
| UI | `http://<서버>:8080` |

```bash
docker compose build
docker compose up -d postgres && docker compose up airflow-init   # 최초 1회
docker compose up -d
docker compose down          # -v 금지 (메타 DB 삭제)
docker compose restart airflow-scheduler airflow-dag-processor airflow-apiserver   # plugins/ 변경 후 필수
```

- 평소 반영은 아래 [배포 절차](#배포-절차) 의 `scripts/deploy.sh`

### 변경 반영

| 변경 | 반영 시점 | 할 일 |
|---|---|---|
| `dags/*.py` | dag-processor 자동 재파싱 | 없음 |
| `dags/config/*.yaml` · `secrets/*.yaml` | 다음 태스크 실행부터 (매번 다시 읽음) | 없음 |
| **`plugins/**`** | **재시작 전까지 옛 모듈로 실행** (태스크 프로세스가 스케줄러에서 fork) | 위 `restart` 3종 필수 |
| `Dockerfile` · `requirements.txt` · `docker-compose.yaml` | 재빌드·재생성 시 | `build` + `up -d` |
| `db/migrations/*.sql` | 적용 시 | 사람이 컨테이너 psql 로 적용 |

- 배포·재시작은 **05:50~08:00 KST 피함** (07:20 배당 DAG 센서가 최대 30분 대기 → 07:50 전후까지 실행)

### 배포 절차

```bash
git config core.hooksPath scripts/git-hooks   # 최초 1회 (clone 마다) — 훅 설치
scripts/deploy.sh                             # fetch + merge --ff-only → 변경 범위만큼 재시작/재빌드 → 검증
scripts/deploy.sh --check                     # 반영 없이 검증만 (언제든 안전)
```

- `deploy.sh` 순서: main 확인 → `merge --ff-only @{u}` → 변경 파일 판별(위 표) → 재시작/재빌드 → 검증
  - 검증: 3종 healthy · 드리프트(plugins/·이미지 입력이 scheduler 기동보다 새로우면 실패) · `list-import-errors` · 새 프로세스로 `load_app_config()`
  - 05:50~08:00 KST · 실행 중/대기 dag_run 있으면 반영하지 않고 경고 (`--force` 로 무시) · `--dry-run` 은 할 일만 출력
- 훅 (`scripts/git-hooks/`, 메인 worktree 의 main 에서만 동작 — 한 스크립트, 나머지는 symlink)
  - 아래 훅은 변경 범위만큼 `deploy.sh --range` **자동 실행** — 사람이 잊는 게 사고 원인이라 경고만으로는 부족
  - `post-commit`: 라이브 트리 직접 커밋 · amend · cherry-pick · revert — 직전 HEAD(`HEAD@{1}`) 기준
  - `post-merge` · `post-rewrite`(rebase 만, amend 는 post-commit): `ORIG_HEAD` 기준
  - `post-checkout`: 브랜치 전환 경고만 (라이브 작업 트리에서 checkout 금지)
  - 자동 대신 경고만: `AIRFLOW_DEPLOY_HOOK=warn git commit|pull ...`
  - 훅이 반영을 미룬 경우(금지 시간대 등) 안내된 `scripts/deploy.sh --range <이전> HEAD` 를 나중에 실행
- plugins/ 편집 후 커밋 전이라도 `scripts/deploy.sh --check` 로 드리프트 확인 (파일 mtime > scheduler 기동 → 실패, 훅은 커밋 전 편집을 못 잡음)
- 브랜치 작업은 별도 `git worktree` 에서, 라이브 트리에는 `scripts/deploy.sh`(또는 `git merge --ff-only`) 로만 반영

### `.env` (gitignore)

| 키 | 용도 |
|---|---|
| `AIRFLOW_UID` | 컨테이너 UID (1001) |
| `META_DB_PASSWORD` · `FERNET_KEY` · `AIRFLOW__API_AUTH__JWT_SECRET` · `AIRFLOW__API__SECRET_KEY` | 인프라 비밀 |
| `_AIRFLOW_WWW_USER_USERNAME` / `_PASSWORD` | 관리자 계정 |
| `AIRFLOW__API__BASE_URL` | 알림 링크 URL |
| `AIRFLOW_HOST_BIND` / `AIRFLOW_HOST_PORT` | UI 바인드 (운영 `0.0.0.0:8080`) |
| `ASSET_FLOW_ENV` | `prod` = 운영 DB 쓰기·운영 채널, 그 외(기본 `test`) = `*_staging` DB 만 |
| `TOKEN_ISSUE_ENABLED` | `true` 일 때만 KIS 토큰 발급 (기본 false) |
| `TOKEN_HOST_DIR` / `TOKEN_MOUNT_MODE` | 토큰 디렉터리 마운트 (`./data/tokens` / `rw`) |
| `AIRFLOW_CONN_POSTGRES_ASSET` | 자산 DB URI |
| `AIRFLOW_CONN_DISCORD_ALERT` / `_TEST` | Discord 웹후크 (`{"conn_type": "http", "password": "<URL>"}`) |

## 디렉터리

```
airflow/
├── dags/
│   ├── config/asset_flow.yaml     # 비밀 아닌 설정
│   └── *.py                       # DAG 11개 (아래 표)
├── plugins/
│   ├── alerts.py                  # Discord 실패·복구 콜백, redact(키·계좌번호 가림)
│   ├── import_error_alert.py      # DAG import 오류 → Discord
│   └── asset_flow/                # 비즈니스 로직
├── secrets/                       # asset_flow.secrets.yaml (서버 전용) + example + README
├── db/migrations/                 # Airflow 소유 market·account DDL (사람이 적용)
├── tests/                         # pytest (순수 로직, Airflow 런타임 불필요)
├── scripts/                       # deploy.sh (배포·검증) · git-hooks/ (core.hooksPath) · oneoff/ (1회성 보정 SQL)
├── docs/history.md                # 변경·사고 이력
├── data/tokens/tokens.json        # KIS 토큰 캐시 (gitignore)
└── Dockerfile · docker-compose.yaml · requirements.txt · .env
```

# asset-flow

- 대상: 해외·국내주식, RP/발행어음, ISA, 연금저축, 암호화폐, IRP, DC, 적금, 주택청약 (CMA 는 입출금 경유 계좌라 제외 — `enabled: false`)
- 매일 T-1 기준 자산 현황 → `account.asset_daily`, 보유 상품 시세 → `market.product_price_daily`, 배당 → `market.dividend_event`·`account.dividend_receipt`
- 시장 기준 데이터(보유와 무관): 환율 → `market.exchange_rate_daily`, 펀드 기준가 → `market.fund_price_daily`, 주요 지수 → `market.index_daily`, 월 지수(소비자물가지수 `KR_CPI`) → `market.index_monthly`, KRX 금시세(`KRX_GOLD`, 원/g) → `market.index_daily`

## 스케줄 (KST)

```
06:00  market_ingest_trading_holiday          (독립, 변경 없으면 알림 skip)
06:50  auth_issue_api_tokens                  ← KIS 토큰 발급은 여기서만
         │ 센서: 유효 토큰
06:55  market_ingest_reference_daily          [exchange_rate] [fund_price] [market_index] [gold_price] — 그룹끼리 독립
         │ 센서: 기준일 환율 4종 · 필요 펀드 기준가 (지수·금은 하류 센서 없음)
07:00  account_ingest_asset_daily
         collect_account × 활성 계좌 → refresh_dashboard_views
         │ 센서: T-1 asset_daily (데이터 존재)
07:10  market_ingest_product_price_daily      (센서: 토큰 · API 수집 계좌 전부의 T-1 asset_daily)
07:20  account_ingest_dividend                (센서: 토큰 · 미국 추정 단계만 kis_stock 계좌 T-1 asset_daily)
10:00  market_ingest_cpi_monthly              (독립, ECOS 소비자물가지수 — 공표 다음 run 에 새 달)
수동   market_ingest_krx_gold_daily           (예비, KRX 금시세 data.go.kr — KIS gold_price 그룹이 막혔을 때만)
```

## DAG

| DAG | 스케줄 | 적재 대상 | 핵심 |
|---|---|---|---|
| `market_ingest_trading_holiday` | 06:00 | `market.trading_holiday` | 평일 휴장일 3년치, `is_manual` 보호, 변경 시 알림 |
| `auth_issue_api_tokens` | 06:50 | `data/tokens/tokens.json` | 활성 계좌·services 참조 KIS 키만 발급, 지문 변경 키만 재발급 / 키 만료 알림 D-14·D-7·D-3~ |
| `market_ingest_reference_daily` | 06:55 | `market.exchange_rate_daily` · `market.fund_price_daily` · `market.index_daily` | 시장 기준 데이터 TaskGroup 4개 (아래 표) |
| `account_ingest_asset_daily` | 07:00 | `account.asset_daily` | 계좌당 1 태스크, 0건이면 DELETE 전 실패(기존분 보존) |
| `market_ingest_product_price_daily` | 07:10 | `market.product` · `market.product_price_daily` · `market.fund_price_daily`(빈 날짜) | 원주가 1년 유지, 빈 구간 + 최근 5거래일 재수집, 추적 종목 3거래일 지연 시 실패 |
| `account_ingest_dividend` | 07:20 | `market.dividend_event` · `account.dividend_receipt` | 일정 T−400~+60(국내)/+120(미국)·원장 T−100, UPSERT(DELETE 없음), 미국은 추정 원장(원천징수 15%) |
| `market_ingest_cpi_monthly` | 10:00 | `market.index_monthly` | 지수 목록 = `config/ecos.py` `ECOS.MONTHLY_INDEXES` (지금 `KR_CPI` = ECOS 901Y009 총지수, 월, 2020=100). 매일 `from_month`(2024-01)부터 지수별 전체 재조회 → `(standard_date, index_code)` upsert, 기준연도 개편(unit_name 변경) = Discord 알림, `stale_after_day` 10일 지나도 전월 없으면 실패. 키 `services.cpi_credential` (없거나 ECOS 인증키 무효 INFO-100 이면 재시도 없이 실패) |
| `market_ingest_krx_gold_daily` | 수동 (예비) | `market.index_daily` (`KRX_GOLD`) | **KIS 가 막혔을 때만 수동 실행** (정기 적재 = 06:55 `gold_price`). data.go.kr 금융위원회_일반상품시세정보 금시세 → 대표 종목 **금 99.99_1Kg** 일봉(원/g), `market=KR`·`source=FSC_KRX_GOLD`, 거래일만. 창 = 신규 `from_date`(2025-10-01) / 이후 마지막+1 ∪ 최근 5거래일 ~ T-1, PK upsert. 공표(다음 영업일 13시 → 그 뒤 실행) 기준 `max_lag_trading_days` 1 넘게 비면 실패. 키 `services.krx_gold_credential` (data_go_kr, 없거나 게이트웨이 키 오류면 재시도 없이 실패). 수동 `start_date`/`end_date` |
| `account_upsert_manual_position_ledger` | 수동 | `account.manual_position_ledger` | 수기 원장 입력 → 해당 계좌 재계산 |
| `account_rebuild_ledger_assets` | 수동 | `account.asset_daily` | 수기 계좌 기간 재계산 (`end_date` 비우면 최종 계산일) |

### 기준 데이터 DAG `market_ingest_reference_daily` (06:55)

| 그룹 | 적재 | 내용 |
|---|---|---|
| `exchange_rate` | `market.exchange_rate_daily` | USD·JPY·GBP·EUR T-1, 달력일(주말·휴일 = 직전 고시). GBP·EUR 은 달러 기준 → 원/달러로 교차 환산 |
| `fund_price` | `market.fund_price_daily` | FnGuide 기준가(T-1 이하 최신 = 휴일 이월), 값 없거나 지연된 코드는 실패·알림 (다음 날 `fill_nav_gaps` 가 보충) |
| `market_index` | `market.index_daily` | 코스피·코스닥(FHKUP03500100) · S&P 500·나스닥 종합(FHKST03030100 `N`) 일봉, 거래일만, 최근 5거래일 재수집, 신규면 `reference_ingest.market_index.from_date` 부터 |
| `gold_price` | `market.index_daily` | KRX 금 99.99_1Kg 일봉 원/g (`KRX_GOLD`, `market=KR`, `source=KIS_KRX_GOLD`) — KIS 국내 종목 일봉 FHKST03010100 `M04020000`, 창·검증 규칙은 코스피와 같음, 신규면 `krx_gold_ingest.from_date`(2025-10-01) 부터 |

- 그룹 사이 의존 없음 — 한 그룹 실패가 다른 그룹을 막지 않음 (run 은 실패 표시). 공통 선행은 `wait_for_token` (환율·지수·금만)
- 늦은 정기 run skip: 환율·펀드만 (현재값 API). 지수·금은 이력 API 라 skip 없음
- 금 코드 `M04020000` 은 KIS 공식 문서에 없음 → 막히면 `gold_price` 만 실패(0행·창 끝 거래일 행 없음 = 재시도 후 알림), 지수·환율은 적재. 계속 실패하면 예비 `market_ingest_krx_gold_daily` 수동 실행
  - 창 끝 거래일(T-1) 행을 매번 검증하므로 별도 지연 점검 없음 (1거래일만 늦어도 실패·알림)
- 환율 오류 응답(rt_cd≠0 · output1 없음)은 fetch 에서 실패(msg_cd·msg1) → 재시도 = 재조회 (5회, 최소 30·60·120·120·120초, 최대 약 9분 — 07:00 센서 600초 안)
- 지수 US 상한 = 뉴욕 16:30 이 지난 마지막 날짜 (장중 수동 run 이 확정 전 값을 넣지 않게). 창 끝 거래일 행이 없으면 실패·재시도
- KIS 기간 조회(FHKST03030100)는 1회 100행이면서 **요청 구간의 한국 영업일 수**만큼만 준다 → `get_chart_history` 가 끝 날짜를 당겨 반복 (국내 업종은 50행)
- 수동 Param: `groups`(실행할 그룹) · `start_date`/`end_date` · `extra_fund_codes`
  - 환율 백필: `groups=[exchange_rate]`, `start_date` 지정 → 이력 → 달력일 이월 → **빈 날만** INSERT (매일 경로는 skip). 끝나면 `CALL dashboard.refresh_views()`
  - 지수·금 재수집: `groups=[market_index]` 또는 `[gold_price]`, `start_date`/`end_date` → upsert (가격이나 `source` 가 다른 행만 갱신)
- 지수 MV 갱신: `reference_ingest.market_index.refresh_dashboard_views` (현재 false → skip), 금은 `krx_gold_ingest.refresh_dashboard_views`

### 시세 DAG `market_ingest_product_price_daily` (07:10)

| 항목 | 내용 |
|---|---|
| 상품 목록 | asset_daily 비현금 상품 → `market.product` upsert, `is_tracked` = 보유 중 또는 매도 후 30일 |
| 수집 창 | 신규 T-365~T-1 / 기존 [마지막 적재일+1 ∪ 최근 5거래일] ~ T-1 |
| 소스 | `KIS_KR_DAILY`(FHKST03010100) · `KIS_US_DAILY`(HHDFS76240000) 원주가, `UPBIT_DAY` 60분봉 → KST 일봉 (아래). 펀드(`FUND_NAV`)는 제외 |
| 격리 | 상품 단위 — 실패 상품이 있으면 성공분 적재 후 태스크 실패 |
| 수동 Param | `product_codes`(비우면 추적 종목) · `start_date` · `end_date` · `full_refresh` |

### Upbit 가격 기준 (잔고·시세 공통)

- 기준일 d 가격 = **d+1 00:00 KST 직전 체결가** (KIS 의 "T 아침에 T-1 종가" 와 같은 흐름)
- 00:00~07:00 체결은 보정 안 함 (07:00 잔고 수량 × 00:00 가격)

| 적재 | API | 값 |
|---|---|---|
| `asset_daily` CRYPTO `unit_market_price` | 60분봉 `to=T 00:00+09:00`, count 1 (`get_kst_closes`) | T-1 체결 없으면 경고 후 직전 체결가, 7일 넘게 오래됐거나 응답 없으면 실패 (상폐·거래정지 의심) |
| `product_price_daily` `UPBIT_DAY` | 60분봉 기간 조회 (`get_hour_candles`, 200개씩) → `kst_day_ohlc` | KST 날짜별 시가(첫 캔들)·고가·저가·종가(마지막 캔들)·거래량 합, d+1 00:00 지난 날만 |

- 07:10 에 T-1 이 이미 마감 → 당일 적재 (지연 허용 없음)
- 거래 없는 시간: 그날 마지막 캔들 종가 사용, 그 캔들이 22:00 전 시작이면 경고 로그
- 두 경로 정의가 같아 `asset_daily.unit_market_price` = 같은 날 `product_price_daily.closing_price`

### 펀드 기준가

- `market.fund_price_daily` 쓰기는 06:55 `market_ingest_reference_daily` `fund_price` 그룹만 (07:10 시세 DAG 는 펀드 제외)

| | `fund_price` T-1 경로 | `fund_price.fill_nav_gaps` |
|---|---|---|
| 역할 | **자산 평가 입력 (T-1)** | 최근 365일 빈 날짜 보충 (며칠 실패 후 자동 복구) |
| 소스 | FnGuide 펀드가이드 JSON `GetFundRateGrid` (인증 없음, 기간 `term_gb`) | FnGuide (빈 날 있는 펀드만 펀드당 1회) |
| 쓰기 | 기준일·코드 DELETE 후 INSERT | `INSERT … ON CONFLICT DO NOTHING` (기존 행 불변) |
| 실행 조건 | 늦은 정기 run 이면 skip | `all_done` — T-1 실패·skip·늦은 run 에도 실행 |
| 알림 | 실패 시 | **보충이 있을 때만** Discord 1건 (+ 수기 계좌 재계산 구간: 연속 구간 최근 5개 + 외 n구간) |

- 기준일 값 = 기준일 이하 최신 FnGuide 기준가 (주말·휴일 이월). 마지막 영업일 값이 없으면 지연 → 레코드 없음 → `check_fund_coverage` 실패 알림
- 보충도 같은 규칙(`nav_for_date`) → 매일 적재분과 사후 보충분이 같은 모양 (주말·휴일 포함 모든 달력일에 행)
- 보충 알림을 받으면 IRP·DC `asset_daily` 는 `account_rebuild_ledger_assets` 로 안내된 구간별 재계산 (KIS·업비트 계좌는 과거 잔고 API 없음 → 복구 불가)
- 못 채운 날(FnGuide 에도 값 없음)은 로그만 — T-1 누락은 `check_fund_coverage` 가 실패 알림

### 배당 DAG `account_ingest_dividend` (07:20)

| 항목 | 내용 |
|---|---|
| 일정 | 국내 HHKDB669102C0 / 미국 CTRGT011R(금액) + HHDFS78330900(일정) |
| 원장 | 국내 CTRGA011R, 계좌별 매핑 (`dividend.receipt_kinds`, 계좌 자기 키) / 미국 = asset_daily 수량 × 일정 추정 (`is_estimated`) |
| 대상 종목 | `market.product`(없으면 asset_daily) 400일 보유 이력 ∪ 원장 종목 ∪ `extra_kr_codes` |
| 멱등 | PK UPSERT + `last_seen_date`, DELETE 없음 → 정정된 옛 행은 읽는 쪽이 거름 |
| MV 갱신 | `dividend.refresh_dashboard_views` (현재 false → skip) |
| 수동 Param | `start_date`·`end_date` = 백필 (전체 = `2000-01-01`) |

## 공통 동작

- 기준일 `standard_date` = 실행일 T-1 (정기: `data_interval_end`, 수동: `run_after`)
- **수동 run 의 T = 트리거 시각(KST)** → 07:00 전 수동 실행은 T-1 asset_daily 가 아직 없어 센서가 대기(최대 30분 후 실패)
- 센서는 상류 run 이 아닌 **데이터 존재**로 판정 (30초 간격, reschedule) → 수동 재실행 가능

| 센서 최대 대기 | DAG |
|---|---|
| 10분 | `market_ingest_reference_daily` · `account_ingest_asset_daily` |
| 30분 | `market_ingest_product_price_daily` · `account_ingest_dividend` |

- 지연 정기 run (3시간 초과) → 수집 skip (현재값 API 가 과거 기준일을 덮지 않게)
  - 시세·배당 DAG · 기준 데이터 `market_index`·`gold_price` 그룹은 예외 — 이력 API 라 skip 없음
- KIS 토큰 발급은 `auth_issue_api_tokens` 만, 그것도 `TOKEN_ISSUE_ENABLED=true` 일 때만
  - 기준 데이터·시세·배당 DAG 는 발급 안 함, 토큰 없으면 센서 대기 → 실패·알림
  - 환율·지수·금·시세·배당 일정은 `services.exchange_rate_credential` 키, 배당 원장은 각 계좌 키 사용
- MV 갱신 `CALL dashboard.refresh_views()`: 자산·수기 DAG 마지막 태스크 (일부 실패해도 갱신, run 은 실패 유지)
  - 시세 DAG · 기준 데이터 환율·펀드는 갱신 안 함, 배당 DAG · 지수·금 그룹은 config 스위치
- Airflow Asset = 계보·이력 표시 전용 (스케줄 미사용, 대시보드 '데이터 › 흐름' 탭이 REST 로 읽음)
  - `outlets`: 적재 테이블 · `refresh_dashboard_views`(finalize) → MV `dashboard.mv_position_daily`·`mv_cost_basis_krw`
  - `inlets`: 외부 API·수기 입력 → `source.kis`·`upbit`·`fnguide`·`kasi`·`ecos`·`data_go_kr`·`manual` (이름만), 다른 DAG 가 쓴 테이블을 읽으면 그 테이블 (같은 DAG 가 쓰는 테이블은 제외 — 자기 순환 방지. DAG 사이 고리는 남음: 자산 DAG → `asset_daily` → 시세 DAG → `fund_price_daily` → 자산 DAG)
  - `group`: `market`·`account`·`dividend`(배당 2개)·`dashboard`·`source`
  - 이벤트 메모 공통 키: `data_date`(YYYY-MM-DD, 구간이면 끝)·`rows`(쓴 행 수, 변경 없음 0 — 휴장일 DAG 는 변경 없어도 `rows=0` 이벤트)·`env`, 구간은 `data_from`·`data_to`, 계좌 단위는 `account_id` (계좌번호 금지). 옛 키(`standard_date`·`base_date`·`end`·`rebuild`·`days`)는 당분간 함께
- 알림: 태스크 최종 실패 시 Discord, 직전 run 실패였으면 복구 알림
  - 본문의 키·계좌번호는 `alerts.redact` 로 가림 (DB DETAIL·HTTP URL 포함)
  - `fail_if_upstream_failed`: 마지막 점검 성공이 앞 단계 실패를 가리지 않게 run 실패 처리

## 계좌 kind (`secrets` `accounts[].kind`)

| kind | 수집 |
|---|---|
| `kis_stock` | 위탁: 해외·국내 주식 + RP/발행어음 1행 (`CASH`/`RP_NOTE`) + 예수금 `DEPOSIT`(D+2 정산) · `DEPOSIT_USD` |
| `kis_domestic_stock` | ISA 국내 주식 + 예수금 `DEPOSIT` |
| `kis_pension_fund` | 연금저축: 펀드(평가금액 ÷ NAV) + 국내 주식 + 예수금 `DEPOSIT` |
| `kis_cma_cash` | CMA 현금 (ISA 키 공유) — 현재 비활성 |
| `upbit` | 코인 잔고 × T-1 KST 자정 종가 ([기준](#upbit-가격-기준-잔고시세-공통)) + 원화 예수금 `DEPOSIT`(balance + locked) |
| `manual_fund` | IRP·DC: 원장 좌수 × NAV × multiplier |
| `manual_cash` | 적금·청약: 원장 원금 이월 |

- 예수금: 0원이면 행 없음 (대시보드가 0원 처리). 전날 종목이 있었는데 오늘 예수금만 오면 빈 응답으로 보고 실패 — 실제 전량 매도면 Param `allow_cash_only`

## 수기 원장 입력 (`account_upsert_manual_position_ledger`)

- 입력 경로: 대시보드 "수기 입력" 탭(REST API 트리거) 또는 Airflow UI → Trigger DAG w/ config. 입금·결제 때마다 실행
- 정기 실행 시간(06:50~07:30)에 시작한 validate·upsert·rebuild_from_ledger 는 실패(대기 run·clear 재실행 포함), 동시 실행 1개(`max_active_runs=1`)

| Param | IRP·DC | 적금·청약 |
|---|---|---|
| `account_id` | `IRP` / `DC` | `INSTALLMENT_SAVINGS` / `HOUSING_SUBSCRIPTION` |
| `standard_date` | 결제 완료일 (비우면 오늘) | 납입일 |
| `holding_quantity` | 보유 좌수 (누적) | 비움 |
| `total_purchase_amount` | 누적 매입원금 (필수) | 누계 직접 입력(잔액 맞추기) — `deposit_amount` 와 하나만 |
| `deposit_amount` | 비움 (입력 시 실패) | 입금금액 — 새 누계 = 기준일 직전 누계 + 입금금액 |
| `evaluation_amount` | 평가금액 (검증용, 미저장) | 비움 (입력 시 실패) |
| `allow_backdate` | 최신 원장일보다 과거 입력 시만 `true` | 같음 |
| `allow_decrease` | — | 누계 직접 입력이 직전 누계보다 작을 때만 `true` (중도 인출·해지·정정) |

- 성공 알림(`report_entry`, 재계산 뒤 MV 갱신과 나란히, 알림 오류는 run 을 실패시키지 않음): 계좌·기준일·입력값·총 납입액 변화(예적금, 기준일 직전 누계 → 새 누계)·이후 기록 조정·재계산 일수·입력 경로(대시보드/Airflow UI). 앞 단계 실패면 실패 알림만
- 같은 `(standard_date, account_id)` 재실행 = 덮어쓰기 (오타 정정) → 같은 날 여러 번 입금은 **합계**로 입력
- 적금·청약
  - `deposit_amount`·`total_purchase_amount` 둘 다 / 둘 다 없음 / `deposit_amount <= 0` → 실패
  - 첫 입력(원장 없음)은 입금금액이 곧 누계
  - 누계 직접 입력이 기준일 직전 누계보다 작으면 실패 → 중도 인출·해지·정정이면 `allow_decrease=true` 로 다시 실행
  - 누계 직접 입력이 직전 누계 대비 ±50%(`manual_ledger.change_warn_ratio`) 넘게 변하면 경고 로그만 (계좌 뒤바뀜·자릿수 오타 의심, 저장은 진행)
  - 그날 누계가 바뀌면 `새 누계 − 기존 누계`(그날 행, 없으면 직전 행)를 이후 원장 행 전부에 가산 (한 트랜잭션) → 과거 날짜 입력·정정도 이후 누계와 일관
    - 가정: 이후 행은 모두 앞 누계를 이월한 값. 이후 행을 앱 총액으로 직접 맞춰 넣었다면(그 입금이 이미 포함) 같은 차이가 한 번 더 더해진다 → 그런 행이 있으면 과거 입금 대신 그 행들을 총 납입액으로 정정
    - 조정 후 이후 행 누계가 음수가 되면 실패(전체 롤백)
  - 이자는 반영 안 함 (원금만 이월)
- 검증: 좌수 × NAV × multiplier vs `evaluation_amount`, 1% 초과 오차 시 실패
  - 당일 입력은 기준가 없음 → 최신 기준가로 자릿수 검증
  - `evaluation_amount` 비우면 매입원금으로 검증
- 날짜: 미래·수집 시작일 이전 실패, 누락된 과거 날짜는 `allow_backdate=true` 필요
- 재계산: 해당 계좌만 기준일 ~ 최종 계산일, 기준일이 오늘이면 skip
  - 기준가 결측일 있으면 나머지 적재 후 실패 → 기준가 보충 후 이 태스크만 재실행 (06:50~07:30 제외)
- `upsert` 만 clear 해 재실행할 때 직전 누계가 검증 뒤 바뀌었으면 실패 → validate 부터 다시 실행

### 대시보드 트리거 계정 (`dashboard_owner`)

- 대시보드 백엔드가 `POST /auth/token` → `POST /api/v2/dags/account_upsert_manual_position_ledger/dagRuns` 로 트리거, run·태스크·로그를 폴링
- 접속 정보: 대시보드 `.env` `AIRFLOW_BASE_URL=http://127.0.0.1:8080` · `AIRFLOW_USERNAME` · `AIRFLOW_PASSWORD`
- 대시보드 '데이터 › 흐름' 탭도 이 계정으로 `/api/v2/dags`·`/dags/~/dagRuns`·`/dags/~/dagRuns/~/taskInstances`·`/assets`·`/assets/events` 를 읽는다
- 권한 = 전체 DAG·Asset **읽기** + 이 DAG 만 **쓰기**(트리거)
  - DAG 단위: 코드 `access_control` (`DAGs` read·edit, `DAG Runs` read·create) — 역할이 없으면 DAG import 오류
  - 전역 읽기 `DAGs`·`Assets`·`Asset Aliases`·`Task Instances`·`Task Logs`·`DAG Runs`: 흐름 탭·태스크·로그 조회용 (`GET /assets` 는 `Asset Aliases` 읽기도 필요)
  - 전역 `can_edit`·`can_create` 는 주지 않는다 — FAB 는 트리거에 `DAGs` edit + `DAG Runs` create 를 함께 확인 → 다른 DAG POST dagRuns 403
- 메타 DB 상태라 새로 만들 때 (Airflow 4 에서 `access_control` 제거 예정 — 그때 재검토):

  ```bash
  docker exec airflow-airflow-scheduler-1 airflow roles create dashboard_owner
  docker exec airflow-airflow-scheduler-1 airflow roles add-perms dashboard_owner -a can_read -r "Task Instances" "Task Logs" "DAG Runs" "DAGs" "Assets" "Asset Aliases"
  docker exec -it airflow-airflow-scheduler-1 airflow users create --username dashboard_owner --role dashboard_owner \
    --firstname Dashboard --lastname Owner --email dashboard_owner@localhost   # 비밀번호 입력 → 대시보드 .env
  docker exec airflow-airflow-scheduler-1 airflow sync-perm --include-dags
  ```

- 기존 역할에 흐름 탭 읽기만 더할 때 (재시작 불필요):

  ```bash
  docker exec airflow-airflow-scheduler-1 airflow roles add-perms dashboard_owner -a can_read -r "DAGs" "Assets" "Asset Aliases"
  ```

## 설정

| 파일 | 내용 |
|---|---|
| `secrets/asset_flow.secrets.yaml` | `credentials[]`(키·만료일), `accounts[]`(계좌번호·kind·표시명·활성), `services` — [secrets/README.md](secrets/README.md) |
| `dags/config/asset_flow.yaml` | 아래 표 |

| config 키 | 내용 |
|---|---|
| `tables` | 적재 테이블명 |
| `funds` | 연금 기본 펀드 · 수집 대상(`crawl_codes`) |
| `manual_asset_types` | 수기 유형 product_code·multiplier |
| `credential_check` | 키 만료 알림 규칙 |
| `dashboard.refresh_procedure` | MV 갱신 프로시저명 |
| `manual_ledger` | `change_warn_ratio` 0.50 — 예적금 누계 직접 입력 변동 경고 임계 |
| `price_ingest` | `lookback_days` 365 · `refetch_trading_days` 5 · `tracked_after_sale_days` 30 · `request_interval_sec` 0.35 |
| `cpi_ingest` | `from_month` 2024-01-01 · `stale_after_day` 10 · `refresh_dashboard_views` false |
| `krx_gold_ingest` | KIS `gold_price`·예비 DAG 공통 `from_date` 2025-10-01 · `refetch_trading_days` 5 · `refresh_dashboard_views` false / 예비 DAG 만 `publish_hour` 13 · `max_lag_trading_days` 1 |
| `dividend` | 조회 창(`windows`) · `receipt_kinds` · `us_withholding_rate` 0.15 · `extra_kr_codes` · `refresh_dashboard_views` false |

- 계좌 추가·해지(`enabled: false`)·키 교체 = secrets 만 수정
- `display_name` = `account_master.account_name` (불일치 시 매일 알림)

## plugins/asset_flow

| 모듈 | 역할 |
|---|---|
| `secrets_config.py` | secrets 로더 (pydantic strict, 마스킹) + 검증 CLI |
| `app_config.py` | config yaml 로더 |
| `assets.py` | Asset 정의(테이블·MV·외부 출처)·이벤트 메모(`data_date`·`rows` 필수) |
| `finalize.py` | MV 갱신 + 상류 실패 반영 |
| `tokens.py` | KIS 토큰 (credential 단위·flock·원자적 저장, `existing_token` = 발급 없이 조회) |
| `pipeline/dispatch.py` | kind → 수집 핸들러, `collect_account` |
| `pipeline/price_plan.py` | 시세 수집 창 계산·소스별 수집·지연 점검 |
| `pipeline/dividend.py` | 배당 조회 창·일정·원장·미국 추정 |
| `pipeline/ledger_rebuild.py` | 수기 계좌 재계산 |
| `pipeline/fund_nav.py` | 펀드 기준가 수집 (FnGuide) · 빈 날짜 보충 · 보충 알림 |
| `pipeline/reference_data.py` | 지수·KRX 금(KIS) 창·수집·창 끝 행 검증, 환율 이력 백필 |
| `pipeline/krx_gold.py` | KRX 금시세(예비 data.go.kr) 창·응답 해석·대표 종목 선택·공표 규칙 지연 점검 |
| `ops/key_expiry.py` | 키 만료·설정 정합성 점검 |
| `holiday.py` | 휴장일 계산·변경 비교 |
| `db_manager.py` | 자산 DB 읽기·쓰기 (쓰기 가드) |
| `runtime.py` | 기준일 계산, 지연 run skip |
| `clients/` | KIS(`_request`·`_get_pages`)·Upbit·FnGuide·ECOS·data.go.kr 금시세 |
| `transformers/` | KIS·Upbit·원장·시세·배당 변환 |
| `config/` | API 상수·스키마 |

## 테스트

```bash
docker run --rm -u 1001:0 -v $PWD:/w:ro -w /w -e HOME=/tmp -e PYTHONDONTWRITEBYTECODE=1 \
  --entrypoint bash local/airflow:3.3.2-py3.12 \
  -c "pip install -q --no-deps --target /tmp/pt pytest iniconfig pluggy && PYTHONPATH=/w/plugins:/tmp/pt python -m pytest -q -p no:cacheprovider tests"
```

- `:ro` + `no:cacheprovider` → 저장소에 캐시 파일 안 남김
