-- 008 — market.index_daily 에 KRX 금시세(KRX_GOLD, 원/g) 허용: source CHECK 에 FSC_KRX_GOLD 추가 · COMMENT 갱신
--
-- 왜: 대시보드 홈 '시장' 카드에서 원/100엔 대신 KRX 금시장 금 99.99_1Kg 종가(원/g)를 보이기로 함 (2026-12-23 사용자 결정).
--     새 테이블 없이 지수 일봉 테이블에 함께 둔다 (같은 OHLC·거래일만·PK upsert 규칙).
-- 채우는 DAG: market_ingest_krx_gold_daily (매일 14:30 KST, 첫 run 이 2025-10-01 부터 백필)
-- 출처: 공공데이터포털 '금융위원회_일반상품시세정보'(15094805) 금시세 getGoldPriceInfo_V3 → source = FSC_KRX_GOLD
-- 규칙 (004 와 같음)
--   - 거래일만 (KRX 휴장일 = market.trading_holiday KR) → market = 'KR' (CHECK 변경 없음 — market 은 날짜·휴장 판정 단위)
--   - closing_price 단위는 index_code 마다 다르다: 지수 = 포인트, KRX_GOLD = 원/g
--   - 거래량 열 없음 (004 결정 유지)
-- 재실행 안전: 제약을 DROP IF EXISTS 후 같은 이름으로 다시 만든다 (기존 행은 새 CHECK 를 모두 만족 — 값 집합을 넓히기만 함)
BEGIN;

ALTER TABLE market.index_daily DROP CONSTRAINT IF EXISTS index_daily_source_check;
ALTER TABLE market.index_daily ADD CONSTRAINT index_daily_source_check
    CHECK (source IN ('KIS_KR_INDEX', 'KIS_US_INDEX', 'FSC_KRX_GOLD'));

COMMENT ON TABLE  market.index_daily IS '주요 지수·시장 시세 일봉. 거래일만 있다(휴장일 행 없음, 이월 없음). 지수 = Airflow market_ingest_reference_daily(market_index), KRX_GOLD = market_ingest_krx_gold_daily 가 매일 upsert';
COMMENT ON COLUMN market.index_daily.index_code    IS 'KOSPI | KOSDAQ | SPX(S&P 500) | COMP(나스닥 종합) | KRX_GOLD(KRX 금시장 금 99.99_1Kg, 원/g) — 대시보드가 이 값으로 읽는다';
COMMENT ON COLUMN market.index_daily.closing_price IS '종가 (지수 = 포인트, KRX_GOLD = 원/g)';
COMMENT ON COLUMN market.index_daily.source        IS 'KIS_KR_INDEX(FHKUP03500100 업종 0001·1001) | KIS_US_INDEX(FHKST03030100 FID_COND_MRKT_DIV_CODE=N, SPX·COMP) | FSC_KRX_GOLD(data.go.kr 금융위원회_일반상품시세정보 getGoldPriceInfo_V3)';

COMMIT;

-- 검증 (적용 직후)
-- SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'market.index_daily'::regclass AND conname = 'index_daily_source_check';
