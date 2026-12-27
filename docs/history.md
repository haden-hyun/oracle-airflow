# 변경·사고 이력

- 현재 규칙은 [README](../README.md), 여기는 날짜별 기록만 (KST)

## 2026-10-13 — Airflow 3.3.2 전환 (`a92f702`)

- 2.10.4(블루) → 3.3.2 독립 스택, 01:00 KST 운영 전환 (블루 원본: `archive/airflow-2.10` 브랜치 · `v2.10.4-final` 태그)
- 메타 DB 새로 설치 (postgres:16, 볼륨 `airflow_pgdata16`)
- 3시간 넘게 늦게 시작한 정기 run 은 수집 skip (`runtime.standard_dates`) — 현재값 API 가 과거 기준일을 덮지 않게

## 2026-10-14 — 시세·배당 DAG, KOFIA 일원화 (`9f44a62` · `2f81c06` · `bacb717`)

- 시세 `market_ingest_product_price_daily` 07:10 · 배당 `account_ingest_dividend` 07:20 추가, 마이그레이션 001~003
- 펀드 기준가 수집 KOFIA 일원화 (fundguide 는 대체·대조)
- 사고: plugins/ 변경 후 재시작 누락 → 옛 `AppConfig`(extra=forbid) 가 새 config 키 거부 → `load_app_config()` 쓰는 태스크 전부 실패
  - 재시작 3종으로 복구, README 에 plugins/ 재시작 규칙 추가

## 2026-10-17~18 — KOFIA User-Agent 차단 대응 (`8e9117f`)

- 10-17 부터 KOFIA 가 Python UA 요청을 180초 붙잡고 끊음 (curl UA ~105초, 브라우저 UA 2초 미만, IP 차단 아님)
- 브라우저 UA 전송 · 타임아웃 (10, 150) · 펀드 병렬 조회 · 07:10 은 빈 거래일 있을 때만 호출

## 2026-11-18 — KIS 환율 응답 KeyError 로 asset_daily 누락

- 11-19 07:00 run: KIS 환율 응답에 `output1` 없음 → KeyError → KIS·Upbit 계좌 11-18 asset_daily 없음 (수기 계좌만 적재)
- KIS 는 과거 잔고 API 없음 → 복구 불가
- 원인: EUR(FX@EUR) 만 `rt_cd=1 OPSQ0008 호출 후처리(MCI전송) 오류` (같은 아침 배당·지수에도 간헐 발생) → `get_exchange_rate` 가 rt_cd 미검사로 fetch 성공 처리 → transform KeyError. transform 재시도는 같은 XCom 재변환이라 무의미
- 조치: `get_exchange_rate` 가 rt_cd≠0 → `KisApiError`(msg_cd·msg1), output1 없음 → `RuntimeError` → fetch 재시도(5회, 최소 30·60·120·120·120초 — 11-19 오류가 약 6분 지속돼 07:05 전후까지 버티도록)가 재조회. transform `retries=0`

## 2026-11-23~24 — plugins/ 재시작 누락 재발 → 배포 절차 (`f072bd7` → `9446eef`)

- 11-23 라이브 트리에서 `f072bd7` 직접 커밋, 재시작 누락 → 정기 DAG 5개 이틀 실패 (KIS·Upbit 11-22·11-23 asset_daily 없음)
- 11-24 `scripts/deploy.sh`(검증·드리프트 점검) + `scripts/git-hooks/`(post-commit·post-merge·post-rewrite 자동 반영) 도입

## 2026-11-24 — 펀드 기준가 빈 날짜 자동 보충 (`3b1045a`)

- 06:55 `fund_price.fill_nav_gaps`: 최근 365일 빈 달력일 KOFIA 보충, 보충 시 Discord
- 07:10 시세 DAG FUND_NAV 경로는 `price_ingest.fund_nav_enabled: false` 로 끔 (관찰 후 삭제)

## 2026-11-25 — Upbit 가격 KST 자정 종가 통일

- 기존: asset_daily = T 07:00 현재가(미마감 일봉 trade_price), product_price_daily = 09:00 마감 공식 일봉 → 정의 불일치
- 변경: 기준일 d 가격 = d+1 00:00 KST 직전 체결가 (60분봉), 잔고·시세 공통, source 라벨 `UPBIT_DAY` 유지
- 경로: 잔고 `get_daily_candles` → `get_kst_closes`, 시세 `/v1/candles/days` → `/v1/candles/minutes/60` + `kst_day_ohlc` (KST 일별 집계)
- 시세 지연 판정의 CRYPTO +1일 허용 제거 (07:10 에 T-1 이미 마감)
- 운영 반영 (11-24 23시대)
  - ppd 백업 `market.product_price_daily_upbit_bak_20261125` 808행 → 시세 DAG 수동 run(REST, logical_date 11-22 12:00 — 11-23 asset_daily 결측으로 센서 우회)으로 BTC·ETH 2025-10-13~11-23 407행씩 재작성
  - `scripts/oneoff/2026-11-25_upbit_kst_reprice.sql`: CRYPTO 590행 재평가(수량·매입 불변, 평가액 평균 −0.04%, 일별 −12.9~+10.4%) + UPBIT 11-18·22·23 9행 복구, 백업 `account.asset_daily_crypto_bak_20261125`
  - 11-22·23 은 다음 정상일 행이 없어 현재 잔고 = 11-21 을 API 로 확인하고 `asset_fix.upbit_live_verified` 로 적용

## 2026-11-25 — KIS asset_daily 빈 날 복구 (11-18·22·23)

- `scripts/oneoff/2026-11-25_kis_asset_daily_fill.sql`: 5계좌 88행, 수량 이어쓰기 × 그날 가격
  - 11-18 = 11-17 (11-19 와 보유 동일), 11-22·23 = 11-21 (현재 잔고와 동일, 11월 체결 0건)
  - 가격: 주식 = 그날 이하 마지막 종가 (정상 적재 4일 STOCK 전 행으로 규칙 검증), 펀드 = 그날 기준가 × 좌수 (KIS 평가액과 ±1원)
  - 연금 펀드 현재 잔고 좌수 차이는 CTRP6548R 이 11-24 기준가로 평가한 착시 (비율 = NAV 11-24/11-23)
- 제외 (사용자 결정): 중개형ISA 11-18 예수금(48,291원 또는 0원 불명), CMA 11-22·23 (11-21 0원 → 11-24 330,023원, 입금일 불명)
- 선행: 시세 KR·US 11-21~23 수동 run, 지수 `market_index` 그룹 수동 run (11-23 까지)
- KIS 11-22·23 행은 다음 정상일이 없어 `asset_fix.kis_live_verified` 로 적용 → `dashboard.refresh_views()`
- 백업 2개는 2026-12-09 이후 DROP

## 2026-11-26 — CMA 제외 · 청년미래적금 정정

- CMA: 입출금 경유 계좌(RP 아님)라 투자 자산에서 제외
  - secrets `KIS_CMA` `enabled: false` (다음 정기 run 부터 미수집, 키는 ISA 와 공유라 그대로)
  - `scripts/oneoff/2026-11-26_cma_remove.sql`: asset_daily CMA 177행 삭제, 백업 `account.asset_daily_cma_bak_20261126` (2026-12-10 이후 DROP)
  - 대시보드 저장소의 `LIQUIDITY` 범위 CMA 매핑은 그대로 (빈 범위)
- 청년미래적금 (수기 원장 DAG): 11-20 입금 50만 원 취소(누계 230만 → 180만, `allow_decrease`) · 11-23 20만 원 입금(누계 200만), 11-20~25 재계산

## 2026-11-26 — fundguide 대체·대조 제거 (KOFIA 단일 소스)

- 근거
  - 10-16~11-25 `compare_with_fundguide` 39회 성공(skip 7·상류 실패 1)·불일치 0 (README 의 1~2주 검증 조건 충족)
  - fundguide robots.txt `Disallow: /`
  - KOFIA 결측은 다음 날 06:55 `fill_nav_gaps` 가 자동 보충 (11-24 도입), T-1 누락은 `check_fund_coverage` 실패 알림
- 삭제: `compare_with_fundguide` 태스크 · `collect_fund_prices` 크롤러 대체 경로 · `plugins/asset_flow/crawler/` · `compare_sources` · `SOURCE_FUNDGUIDE` · config `funds.crawler_fallback`·`shadow_compare` · Playwright(requirements·Dockerfile Chromium 단계)
- 보충 알림 재계산 안내: min~max 한 범위 → 연속 구간별 (최근 5구간 + 외 n구간) — 흩어진 빈 날에 1년 전체 재계산을 안내하지 않게
- 배포: plugins·config 같은 커밋 → 재시작, 이미지 재빌드 (Playwright 제거)

## 2026-11-26 — 관찰 기간 단축, 정리 3건 (사용자 결정)

- 시세 DAG FUND_NAV 경로 삭제: `ingest_fund_nav` · `price_plan` FUND_NAV 분기·머리 갭·`fund_window_needed` · `to_fund_frame` · `price_ingest.fund_nav_enabled`
  - `fund_price_daily` 쓰기는 06:55 `fund_price` 그룹(T-1 + `fill_nav_gaps`)만, 상품 분류값 `price_source='FUND_NAV'` 은 유지
- 백업 DROP: `market.product_price_daily_upbit_bak_20261125`(808행) · `account.asset_daily_crypto_bak_20261125`(590행) · `account.asset_daily_cma_bak_20261126`(177행)
  - 삭제 전 확인: UPBIT_DAY ppd 818행, CRYPTO asset_daily 600행 가격 불일치 0, CMA 행 0

## 2026-11-28 — KOFIA 접속 차단 → FnGuide JSON API 단일 소스

- 11-28 06:55 run 부터 `dis.kofia.or.kr`·`www.kofia.or.kr`·`fundsupermarket.co.kr` (203.248.174.x 등) 이 이 서버(Oracle Cloud egress IP)에서 TCP 접속 불가 (SYN 단계 timeout, UA 차단(10-17)과 다름). 다른 사이트는 정상
- 영향: `check_fund_coverage`·`fill_nav_gaps` 실패 → `wait_for_fund_price_daily` 10분 timeout → `account_ingest_asset_daily` → `market_ingest_product_price_daily`·`account_ingest_dividend` 연쇄 실패 (KOFIA 가 이전에도 UA 차단 등 반복 문제)
- 조치: KOFIA 제거, 소스를 FnGuide `GET /Api/Fund/GetFundRateGrid` (`fund_cd`·`term_gb`·`time_gb=3`·`row_cnt`) 로 교체 — 브라우저 불필요(Chromium 복원 안 함), 한 번에 최대 5년 이력
  - `clients/fnguide_client.py` (`term_for` 가 조회 시작일을 덮는 최단 기간 선택), `config/fnguide.py`, Asset `source.kofia` → `source.fnguide`
  - 반환 형식이 KOFIA 와 같아 `nav_for_date`·`gap_records` 불변
- 검증: 2025-11~2026-11 FnGuide 526일 vs DB(KOFIA 적재분) 불일치 0건. 테스트 329 passed
- 주의: `fundguide.net/robots.txt` 가 `Disallow: /` (11-26 에 크롤러를 지운 이유와 같음). 호출은 펀드 2개 × 하루 1~2회로 최소화
- 복구 (11-29 01:00~01:30): fill_nav_gaps·check_fund_coverage clear → 11-27 기준가 보충, 수기 4계좌 `account_rebuild_ledger_assets` (11-27)
  - KIS 4·Upbit 11-27 asset_daily: 시세 `build_plan`·`run_source` 직접 호출(센서 우회, 창 11-27~28, 19종목 실패 0) → `collect_account` 5계좌 재수집
    (일요일 새벽이라 KIS·Upbit 잔고·현재가 = 금요일 종가 — 정기 DAG 와 같은 코드·값). 검증: 11-27 = 9계좌 36행, 수량 불일치 0, 가격 ppd·기준가 일치 0불일치
  - 이어서 asset·시세·배당 DAG 실패 run 을 `tasks clear -f` 로 재실행 → 4개 run 모두 success (get_standard_date 는 성공 상태라 지연 skip 에 걸리지 않음)
  - 11-28 은 11-29 07:00 정기 run 기준일이라 결측 아님 (환율·기준가는 06:55 reference run 이 선행)
  - `scripts/oneoff/2026-11-29_kis_upbit_asset_daily_fill.sql`: 이어쓰기 SQL 방식 초안 (11-28 보유 대조 가드) — 위 재수집으로 대체돼 적용 안 함


## 2026-12-22 — CPI(소비자물가지수) 수집 추가 (미배포)

- airflow-handoff H5: 대시보드 실질 수익률 · 물가선 · CPI 행의 원천
- DAG `market_ingest_cpi_monthly` 매일 10:00 — ECOS StatisticSearch 901Y009(4.2.1. 소비자물가지수) · 항목 0(총지수) · 주기 M · `2020=100`
  - 매일 2024-01(config `cpi_ingest.from_month`)부터 전체 재조회 → `market.cpi_monthly` month PK upsert (정정·기준연도 개편 흡수) — 12-23 `market.index_monthly` 로 재설계 (아래)
  - `released_date` = 처음 본 KST 날짜(최초 적재·백필 NULL), 10일 지나도 전월 없으면 실패·알림
  - `refresh_dashboard_views` false — 현 MV(position·cost_basis)는 CPI 를 쓰지 않음
- 키: secrets `credentials[provider: ecos]` + `services.cpi_credential` (선택 항목 — 없으면 이 DAG 만 실패). ECOS 키는 URL 경로라 로그·예외에서 가림
- 마이그레이션 `007_market_cpi_monthly` (미적용). 남은 일: 마이그레이션 적용 → 키 입력 → 배포 → 첫 run 확인

## 2026-12-23 — CPI 테이블 재설계: `market.cpi_monthly` → `market.index_monthly` (미배포)

- 사용자 결정: `index_daily` 와 짝인 월 지수 테이블 하나로 — 지수가 늘어도 테이블은 그대로
  - 열: `standard_date`(그 달 1일, CHECK) · `index_code`(`KR_CPI`) · `index_value numeric(20,6)` · `unit_name` · `announce_date` · `source`(`ECOS_STAT`, CHECK) · `insert_datetime` · `update_datetime`, PK `(standard_date, index_code)`
  - 값 열 `index_value`: index_daily `closing_price` 와 같은 타입, 이름은 OHLC 종가가 아닌 월 대표값이라 `closing_*` 대신 `index_value`
  - `announce_date` = 처음 본 KST 날짜 (`dividend_event.announce_date` 와 같은 이름, 최초 적재·백필 NULL)
- 지수 목록 = `plugins/asset_flow/config/ecos.py` `ECOS.MONTHLY_INDEXES` (index_code → ECOS 통계표·항목, `KIS.MARKET_INDEXES` 와 같은 방식) — DAG 는 목록 전체를 지수별로 처리
- VA 권고: ECOS 인증키 무효(`INFO-100`) = 재시도 없이 즉시 실패 / 기준연도 개편(적재된 단위와 다른 `unit_name`) = 로그·Discord 알림(실패 아님)
- Asset `market.cpi_monthly` → `market.index_monthly` (대시보드 '데이터 › 흐름' 노드 이름)
- 마이그레이션 007 을 `007_market_index_monthly` 로 고쳐 씀 (어디에도 미적용이라 번호 유지, db/migrations/README). 일회용 postgres:16 에 적용·재적용 + 실제 upsert 경로(멱등·announce_date 보존·개편 갱신) 확인
- 남은 일: 마이그레이션 적용 → 키 입력 → 배포 → 첫 run 확인 (대시보드 B7 은 `market.index_monthly` `index_code='KR_CPI'` 로 읽기)

## 2026-12-23 — KRX 금시세 수집 추가 (미배포)

- 사용자 결정: 대시보드 홈 '시장' 카드에서 원/100엔 대신 **금(KRX, 원/g)**. 새 테이블 없이 `market.index_daily` 에 `index_code=KRX_GOLD`
- 원천: data.go.kr '금융위원회_일반상품시세정보'(15094805) `GetGeneralProductInfoService_V3/getGoldPriceInfo_V3` — 공식 Swagger 로 경로·파라미터·필드 확인. 공표 = 기준일 다음 영업일 13:00 이후
- 대표 종목 금 99.99_1Kg (KRX 금시장 주력·기준 시세, 원/g) — 종목명 정규식으로 고르고 하루 0·2건이면 실패 (종목명 바뀜 감지)
- `market=KR`(휴장 판정 단위 — CHECK 그대로), `source=FSC_KRX_GOLD` → 마이그레이션 `008_index_daily_krx_gold`(source CHECK 확장·COMMENT, 미적용)
- 별도 DAG `market_ingest_krx_gold_daily` 14:30 — 06:55 기준 데이터 DAG 에 넣으면 T-1 이 아직 공개 전이라 늘 하루 늦음. 토큰·센서 없음, 하류 없음
- 키: secrets `services.krx_gold_credential` (data_go_kr, 선택). 운영 secrets 에 data_go_kr 키가 아직 없음 → 사용자 활용신청·키 입력 필요. 키 없음·게이트웨이 키 오류(401/403, 사유 20·30 등) = 재시도 없이 실패
- 남은 일: 활용신청·키 입력 → 키로 1회 호출해 실제 응답 형식(종목명·숫자 형식) 확인 → 008 적용 → 배포 → 첫 run(2025-10-01 백필) 확인

## 2026-12-26 — KRX 금시세 출처 전환: 공공데이터포털 → KIS (미배포)

- 사용자 결정. 근거: KIS 국내 종목 일봉 FHKST03010100 `M04020000` 이 공공데이터포털과 겹치는 299거래일의 시·고·저·종가 불일치 0, 1거래일 빠름 (T-1 을 06:55 에 받는지는 2026-12-29 정기 run 으로 확인 예정). KRX 단축코드 `04020000` 은 0행
- `market_ingest_reference_daily` 에 `gold_price` 그룹 추가 — 창·재수집·창 끝 거래일 행 검증은 지수(KR)와 같은 코드. `M04020000` 은 KIS 공식 문서에 없어 막힐 수 있음 → 지수와 TaskGroup 을 나눠 금만 실패하게
- `source=KIS_KRX_GOLD` → 마이그레이션 `009_index_daily_kis_krx_gold` (CHECK 확장·COMMENT, 미적용)
- `upsert_index_prices`: `source` 도 비교·갱신 (전에는 가격이 같으면 출처가 옛 값으로 남고, 가격이 달라도 출처는 안 바뀜). 출처만 바뀌어도 `update_datetime` 갱신
- `market_ingest_krx_gold_daily` 는 수동 예비 (`schedule=None`) — KIS 가 막혔을 때 실행. 코드·키 설정 유지. 정기 지연 점검(`check_gold_freshness`)의 역할은 `gold_price` 의 창 끝 거래일 행 검증이 대신함
- 남은 일: 009 적용 → 배포(재시작) → `groups=[gold_price]`·`start_date=2025-10-01` 수동 run (기존 FSC 행 source 전환)

## 2026-12-26 — 공공데이터포털 금 DAG 제거 · 시가 0 적재 실패 수정 (미배포)

- 사용자 결정: 예비로 남겼던 `market_ingest_krx_gold_daily` 제거. 금은 `market_ingest_reference_daily` `gold_price`(KIS `M04020000`)만 — 막히면 예비 없이 실패·알림
- 삭제: DAG, `clients/krx_gold_client.py`, `config/krx_gold.py`, `pipeline/krx_gold.py`, `tests/test_krx_gold.py`, Asset `source.data_go_kr`, secrets `services.krx_gold_credential`, config `krx_gold_ingest.publish_hour`·`max_lag_trading_days`
- 유지: `krx_gold_ingest` 나머지 키(`gold_price` 가 씀), provider `data_go_kr`·`holiday_api_credential`(휴장일 DAG), source CHECK 의 `FSC_KRX_GOLD`(마이그레이션 007~009 그대로, 새 마이그레이션 없음)
- ⚠ 배포 순서: 운영 secrets 에서 `services.krx_gold_credential` 줄을 **먼저** 지운 뒤 코드 배포 — 새 코드는 모르는 키를 거부(extra=forbid)해 secrets 를 읽는 모든 태스크가 실패
- 되살리는 법: 커밋 `1e5475b` 의 위 파일을 `git checkout 1e5475b -- <파일>` 로 꺼내고, `app_config`·`secrets_config`·`assets`·config yaml·테스트의 해당 줄도 `git diff 1e5475b` 를 보고 되돌림 → 운영 secrets 에 `krx_gold_credential` 다시 입력
- 결함 수정: 시가·고가·저가가 0 이면 NaN 이 되고 XCom JSON 직렬화가 거부해 금(지수도 같은 구조) 전체 적재가 실패 → `to_index_frame` 이 None(DB NULL)으로 넘김. 테스트가 NaN 을 정상으로 단언하던 것도 직렬화 검사로 바꿈

## 2026-12-27 — 금·CPI 추가 뒤 설정·코드 정리

- 동작 보존 리팩토링: dag_id·task_id·의존·재시도·Asset 이벤트·적재 레코드 그대로
- config: 최상위 `krx_gold_ingest` → `reference_ingest.gold_price` (값 그대로). 옛 키는 extra=forbid 로 거부 — yaml 과 모델을 함께 배포하고 재시작
- `config/kis.py`: 지수·금 대상을 `IndexTarget`(시장·KIS 코드·조회 방식·source) 한 구조로 — `INDEX_SOURCES`·`GOLD_SOURCE` 제거
- 지수·금 중복 제거: `reference_data.fetch_index_windows`(조회·검증), DAG `index_daily_group`(창·수집·MV 갱신)·`upsert_index_daily`(적재) — 적재 태스크와 Asset 이벤트는 그룹별 선언. 실패 규칙·문구는 그룹별 그대로
- `pipeline/cpi.py` `INDEX_COLUMNS` → `INDEX_MONTHLY_COLUMNS` (`schemas.INDEX_COLUMNS` 와 이름 겹침)
