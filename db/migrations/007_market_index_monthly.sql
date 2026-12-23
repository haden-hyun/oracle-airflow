-- 007 — market.index_monthly (월 지수: 소비자물가지수 총지수 KR_CPI — market.index_daily 의 월 짝)
--
-- 왜: 대시보드 실질 수익률 · 물가선 · CPI 행(G-20 · P-06f · P-08f)의 원천. DB 에 CPI 가 없었다 (airflow-handoff H5).
-- 채우는 DAG: market_ingest_cpi_monthly (매일 10:00 KST, 첫 run 이 2024-01 부터 백필)
-- 출처: 한국은행 ECOS StatisticSearch, index_code 별 통계표·항목 = plugins config/ecos.py ECOS.MONTHLY_INDEXES
--   KR_CPI = 901Y009(4.2.1. 소비자물가지수, 원자료 통계청) · 항목 0(총지수) · 주기 M
-- 번호: 2026-12-22 의 007(market.cpi_monthly 초안)은 운영·개발 DB 어디에도 적용 전이라 같은 번호로 다시 씀 (README)
-- 규칙
--   - 월 단위 그대로 (일별 보간·이월 없음). standard_date = 그 달 1일 (CHECK)
--   - 매일 지수별 표 전체를 다시 받아 PK upsert (정정·기준연도 개편 흡수). 행 삭제 없음
--   - 열 이름은 index_daily 관례 (standard_date · index_code · numeric(20,6) · source · insert/update_datetime).
--     값 열은 index_value: 일봉의 closing_price 는 OHLC 중 종가라는 뜻인데, 월 통계 지수는 기간 대표값 하나라 '종가'가 아님
--   - announce_date = Airflow 가 그 달을 처음 본 KST 날짜 (매일 확인 → 공표일 당일~다음 날, dividend_event.announce_date 와 같은 이름).
--     최초 적재·백필로 들어온 달은 NULL (공표일 모름). 통계청 공식 공표일 API 는 쓰지 않는다
--   - unit_name 은 기준연도 ('2020=100'). 개편되면 같은 날 표 전체가 새 기준으로 바뀐다 → 비율(I(m_e)/I(m_s))은 그대로
-- index_code 에 CHECK 를 두지 않는다 (004 와 같음): 지수 추가는 코드 상수(ECOS.MONTHLY_INDEXES)만 바꾸면 되게.
-- source 에 CHECK 를 둔다: 출처가 바뀌면(KOSIS 등) 값 정의를 함께 검토하도록.
BEGIN;

CREATE TABLE IF NOT EXISTS market.index_monthly (
    standard_date    date          NOT NULL,
    index_code       varchar(20)   NOT NULL,
    index_value      numeric(20,6) NOT NULL,
    unit_name        varchar(20)   NOT NULL,
    announce_date    date,
    source           varchar(20)   NOT NULL,
    insert_datetime  timestamp     NOT NULL DEFAULT now(),
    update_datetime  timestamp     NOT NULL DEFAULT now(),
    CONSTRAINT index_monthly_pkey         PRIMARY KEY (standard_date, index_code),
    CONSTRAINT index_monthly_month_check  CHECK (extract(day FROM standard_date) = 1),
    CONSTRAINT index_monthly_value_check  CHECK (index_value > 0),
    CONSTRAINT index_monthly_source_check CHECK (source IN ('ECOS_STAT'))
);

COMMENT ON TABLE  market.index_monthly IS '월 지수 (소비자물가지수 총지수 KR_CPI 등, 월 1행). 이월·보간 없음. Airflow market_ingest_cpi_monthly 가 매일 10:00 KST 지수별 표 전체 upsert';
COMMENT ON COLUMN market.index_monthly.standard_date   IS '대상 월의 1일 (예: 2026-11-01 = 2026년 11월 지수)';
COMMENT ON COLUMN market.index_monthly.index_code      IS 'KR_CPI(소비자물가지수 총지수, 전국) — 대시보드가 이 값으로 읽는다. 목록 = Airflow config/ecos.py ECOS.MONTHLY_INDEXES';
COMMENT ON COLUMN market.index_monthly.index_value     IS '지수 값 (unit_name 기준연도 = 100)';
COMMENT ON COLUMN market.index_monthly.unit_name       IS 'ECOS UNIT_NAME, 예: 2020=100 — 기준연도 개편 시 그 지수의 표 전체가 함께 바뀜';
COMMENT ON COLUMN market.index_monthly.announce_date   IS 'Airflow 가 그 달을 처음 본 KST 날짜(공표일 당일~다음 날). 최초 적재·백필분은 NULL';
COMMENT ON COLUMN market.index_monthly.source          IS 'ECOS_STAT = 한국은행 ECOS StatisticSearch 주기 M (통계표·항목은 index_code 별, KR_CPI = 901Y009 항목 0)';
COMMENT ON COLUMN market.index_monthly.insert_datetime IS '행 최초 적재 시각';
COMMENT ON COLUMN market.index_monthly.update_datetime IS '값·단위가 바뀐 upsert 때만 갱신 (정정·개편 감지)';

COMMIT;

-- 검증 (적용 직후)
-- SELECT to_regclass('market.index_monthly');
-- SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'market.index_monthly'::regclass ORDER BY 1;
