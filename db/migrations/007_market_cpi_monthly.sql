-- 007 — market.cpi_monthly (소비자물가지수 총지수, 월)
--
-- 왜: 대시보드 실질 수익률 · 물가선 · CPI 행(G-20 · P-06f · P-08f)의 원천. DB 에 CPI 가 없었다 (airflow-handoff H5).
-- 채우는 DAG: market_ingest_cpi_monthly (매일 10:00 KST, 첫 run 이 2024-01 부터 백필)
-- 출처: 한국은행 ECOS StatisticSearch 901Y009(4.2.1. 소비자물가지수, 원자료 통계청) · 항목 0(총지수) · 주기 M
-- 규칙
--   - 월 단위 그대로 (일별 보간·이월 없음). month = 그 달 1일
--   - 매일 표 전체를 다시 받아 month PK upsert (정정·기준연도 개편 흡수). 행 삭제 없음
--   - released_date = Airflow 가 그 달을 처음 본 KST 날짜 (매일 확인 → 공표일 당일~다음 날).
--     최초 적재·백필로 들어온 달은 NULL (공표일 모름). 통계청 공식 공표일 API 는 쓰지 않는다
--   - unit_name 은 기준연도 ('2020=100'). 개편되면 같은 날 표 전체가 새 기준으로 바뀐다 → 비율(CPI(m_e)/CPI(m_s))은 그대로
-- source 에 CHECK 를 둔다: 출처가 바뀌면(KOSIS 등) 값 정의를 함께 검토하도록.
BEGIN;

CREATE TABLE IF NOT EXISTS market.cpi_monthly (
    month            date          NOT NULL,
    index_value      numeric(12,4) NOT NULL,
    unit_name        varchar(20)   NOT NULL,
    released_date    date,
    source           varchar(20)   NOT NULL,
    insert_datetime  timestamp     NOT NULL DEFAULT now(),
    update_datetime  timestamp     NOT NULL DEFAULT now(),
    CONSTRAINT cpi_monthly_pkey         PRIMARY KEY (month),
    CONSTRAINT cpi_monthly_month_check  CHECK (extract(day FROM month) = 1),
    CONSTRAINT cpi_monthly_value_check  CHECK (index_value > 0),
    CONSTRAINT cpi_monthly_source_check CHECK (source IN ('ECOS_CPI'))
);

COMMENT ON TABLE  market.cpi_monthly IS '소비자물가지수 총지수(전국, 월). Airflow market_ingest_cpi_monthly 가 매일 10:00 KST 표 전체 upsert';
COMMENT ON COLUMN market.cpi_monthly.month           IS '대상 월의 1일 (예: 2026-11-01 = 2026년 11월 지수)';
COMMENT ON COLUMN market.cpi_monthly.index_value     IS '총지수 (unit_name 기준연도 = 100)';
COMMENT ON COLUMN market.cpi_monthly.unit_name       IS 'ECOS UNIT_NAME, 예: 2020=100 — 기준연도 개편 시 표 전체가 함께 바뀜';
COMMENT ON COLUMN market.cpi_monthly.released_date   IS 'Airflow 가 그 달을 처음 본 KST 날짜(공표일 당일~다음 날). 최초 적재·백필분은 NULL';
COMMENT ON COLUMN market.cpi_monthly.source          IS 'ECOS_CPI = 한국은행 ECOS 901Y009 항목 0 주기 M';
COMMENT ON COLUMN market.cpi_monthly.update_datetime IS '값·단위가 바뀐 upsert 때만 갱신 (정정·개편 감지)';

COMMIT;

-- 검증 (적용 직후)
-- SELECT to_regclass('market.cpi_monthly');
-- SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'market.cpi_monthly'::regclass ORDER BY 1;
