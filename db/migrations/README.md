# db/migrations — Airflow 소유 스키마 변경

- Airflow 가 채우는 원천 테이블(`market.*`, `account.*` 중 Airflow 적재분) 정의
- `dashboard.*` 는 대시보드 저장소 `db/migrations/` 소유 (Airflow 는 프로시저 CALL·읽기만)
- 컨테이너에 마운트하지 않음 → **사람이 적용** (DAG 는 DDL 실행 안 함)

## 규약

| 항목 | 규칙 |
|---|---|
| 이름 | `NNN_짧은_설명.sql`, 번호 재사용 금지 |
| 트랜잭션 | 파일 하나 = `BEGIN; … COMMIT;` |
| 재실행 | 안전해야 함 (`IF NOT EXISTS`, `CREATE OR REPLACE`) |
| 비파괴 | 적재 테이블 행 `DROP`·`TRUNCATE`·`DELETE`·`UPDATE` 금지 |
| 머리 주석 | 첫 줄 `-- NNN — 무엇을`, 이어서 왜·주의점 |
| 적용 후 | 고치지 않음, 바꾸려면 다음 번호 |
| 권한 | 단일 role `haejun` 소유 → GRANT 없음 |
| 배포 순서 | 마이그레이션 적용 → 그 테이블을 쓰는 DAG·plugins 배포 (plugins 는 재시작) |

## 적용 (스케줄러 컨테이너 psql + `AIRFLOW_CONN_POSTGRES_ASSET`)

```bash
cd ~/airflow
# 1) 접속 대상 확인 → haejun | asset
docker compose exec -T airflow-scheduler sh -c 'psql "$AIRFLOW_CONN_POSTGRES_ASSET" -Atc "select current_user, current_database()"'
# 2) 적용 (파일은 stdin 으로 전달 — 컨테이너에 db/ 가 없음)
docker compose exec -T airflow-scheduler sh -c 'psql "$AIRFLOW_CONN_POSTGRES_ASSET" -v ON_ERROR_STOP=1 -f -' < db/migrations/NNN_xxx.sql
# 3) 검증 (파일 끝 '-- 검증' 주석의 쿼리, 예)
docker compose exec -T airflow-scheduler sh -c 'psql "$AIRFLOW_CONN_POSTGRES_ASSET" -At -f -' <<< "select to_regclass('market.product')"
```

- 호스트 psql 은 `host.docker.internal` 을 못 풀어 실패 → 위 컨테이너 방식만
- 대시보드 테스트용 개발 DB(`127.0.0.1:55432` 의 `asset` · `asset_nosrc`, 대시보드 저장소 소유)에도 같은 파일을 적용해야 대시보드 pytest 가 맞음 (004·005 는 대시보드 세션이 적용함)
- `-T` 필수 (stdin 리다이렉트), `ON_ERROR_STOP=1` 로 첫 오류에서 중단 → 트랜잭션 롤백

## 컬럼 이름 규칙 (기존 account·market 테이블 관례)

- 약어 없이 단어 그대로 (`holding_quantity`, `total_evaluation_amount`)
- 끝말: `_code` · `_name` · `_type` · `_date` · `_amount` · `_price` · `_rate` · `_quantity` · `_datetime`, 불리언 `is_`
- 기록 시각: `insert_datetime` (+ 갱신 감지가 필요하면 `update_datetime`)

## 이력

| 파일 | 만드는 것 | 채우는 DAG | 적용일 |
|---|---|---|---|
| `001_market_product` | `market.product`, `market.product_price_daily` | `market_ingest_product_price_daily` (07:10) | 2026-10-14 |
| `002_dividend` | `market.dividend_event`, `account.dividend_receipt` | `account_ingest_dividend` (07:20) | 2026-10-14 |
| `003_dividend_column_names` | 배당 컬럼명 표준화 (`per_share_dividend_amount` · `dividend_type` · `exchange_rate`) | — | 2026-10-14 |
| `004_market_index_daily` | `market.index_daily` (코스피·코스닥·S&P 500·나스닥 종합 일봉) | `market_ingest_reference_daily` `market_index` (06:55) | 2026-10-17 |
| `005_exchange_rate_column_names` | 환율 `symbol` → `source_symbol`, `source`·`update_datetime` 추가 / 펀드 PK 이름 `fund_price_daily_pkey` | — (대시보드와 동시 배포) | 2026-10-17 |
| `006_ppd_upbit_kst_comment` | `market.product_price_daily` 가상자산 컬럼 COMMENT → KST 자정 종가 정의 | — | 2026-11-24 |
| `007_market_index_monthly` | `market.index_monthly` (월 지수, `KR_CPI` 소비자물가지수 총지수) | `market_ingest_cpi_monthly` (10:00) | 적용됨 (2026-12-26 확인) |
| `008_index_daily_krx_gold` | `market.index_daily` source CHECK 에 `FSC_KRX_GOLD` 추가 (KRX 금시세 `KRX_GOLD`, 원/g) | — (`market_ingest_krx_gold_daily` 는 2026-12-26 제거, 새 적재 없음) | 적용됨 (2026-12-24 첫 적재) |
| `009_index_daily_kis_krx_gold` | `market.index_daily` source CHECK 에 `KIS_KRX_GOLD` 추가 (금 출처 KIS 전환, `FSC_KRX_GOLD` 유지) | `market_ingest_reference_daily` `gold_price` (06:55) | 2026-12-26 |

- 007 번호 재사용 근거: 2026-12-22 커밋의 `007_market_cpi_monthly`(market.cpi_monthly 초안)는 운영 `asset`·대시보드 개발 DB 어디에도 적용 전에 `index_monthly` 로 재설계(2026-12-23)돼 같은 번호로 고쳐 씀 — '적용 후 고치지 않음' 규약 위반 아님. 운영에 `market.cpi_monthly` 가 생긴 적 없음
- 001 이전 테이블(asset_daily·fund_price_daily·exchange_rate_daily 등)은 이 디렉터리에 정의 없음
  - 예: `market.trading_holiday` = 대시보드 저장소 `db/migrations/006` (002 머리 주석)
- `market.product_price_daily` → `market.product` FK 있음 / `dividend_*` → `market.product` FK 없음 (배당은 product 없이도 동작)
- `account.dividend_receipt` → `account.account_master` FK 있음

### 핵심 제약

| 테이블 | PK | 비고 |
|---|---|---|
| `market.product` | `product_code` | `price_source` ∈ KIS_KR_DAILY·KIS_US_DAILY·UPBIT_DAY·FUND_NAV·NONE |
| `market.product_price_daily` | `(product_code, standard_date)` | 원주가, 거래일만, `closing_price > 0`, 펀드 제외 |
| `market.index_daily` | `(index_code, standard_date)` | 현지 거래일만(이월 없음), `market` ∈ KR·US, `closing_price > 0`, `source` ∈ KIS_KR_INDEX·KIS_US_INDEX·FSC_KRX_GOLD (008)·KIS_KRX_GOLD (009), `KRX_GOLD` 단위 원/g |
| `market.index_monthly` | `(standard_date, index_code)` | `standard_date` 그 달 1일(이월 없음), `index_value > 0`, `source` = ECOS_STAT, `announce_date` 처음 본 날(백필 NULL) |
| `market.exchange_rate_daily` | `(standard_date, source_symbol, currency_code)` | 달력일 전부(주말 = 직전 고시), `source` = KIS_FX_DAILY (005) |
| `market.dividend_event` | `(product_code, record_date, dividend_type)` | `dividend_type` ∈ CASH·SPECIAL, `last_seen_date` |
| `account.dividend_receipt` | `(account_code, product_code, record_date, right_type_code)` | `right_type_code` ∈ 32·03·EST03·EST75, `EST*` ⇔ `is_estimated` |

- `last_seen_date` < 같은 종목·계좌 최신값 이고 기준일이 재조회 창 안 → 정정으로 사라진 행 (읽는 쪽이 거름)
