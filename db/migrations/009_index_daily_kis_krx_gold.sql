-- 009 — market.index_daily source CHECK 에 KIS_KRX_GOLD 추가 (KRX 금시세 출처를 KIS 로 전환) · COMMENT 갱신
--
-- 왜: KIS 국내 종목 일봉(FHKST03010100, 종목코드 M04020000)이 같은 금 99.99_1Kg 시세를 준다. 공공데이터포털(008)과 겹치는
--     299거래일의 시·고·저·종가가 모두 같고 1거래일 빠르다 (2026-12-26 실조회, 사용자 결정).
-- 채우는 DAG: market_ingest_reference_daily 의 gold_price 그룹 (06:55)
-- 주의
--   - M04020000 은 KIS 공식 문서에 없는 코드 → 막히면 market_ingest_krx_gold_daily(공공데이터포털)를 수동 실행. 그래서 FSC_KRX_GOLD 도 남긴다
--   - 기존 FSC_KRX_GOLD 행은 여기서 고치지 않는다 — gold_price 그룹 수동 재수집(start_date=2025-10-01)의 upsert 가 source 를 바꾼다
-- 재실행 안전: 008 과 같이 제약을 DROP IF EXISTS 후 같은 이름으로 다시 만든다 (값 집합을 넓히기만 함)
BEGIN;

ALTER TABLE market.index_daily DROP CONSTRAINT IF EXISTS index_daily_source_check;
ALTER TABLE market.index_daily ADD CONSTRAINT index_daily_source_check
    CHECK (source IN ('KIS_KR_INDEX', 'KIS_US_INDEX', 'FSC_KRX_GOLD', 'KIS_KRX_GOLD'));

COMMENT ON TABLE  market.index_daily IS '주요 지수·시장 시세 일봉. 거래일만 있다(휴장일 행 없음, 이월 없음). Airflow market_ingest_reference_daily(지수 = market_index, KRX_GOLD = gold_price)가 매일 upsert. KRX_GOLD 예비 = market_ingest_krx_gold_daily(수동)';
COMMENT ON COLUMN market.index_daily.source IS 'KIS_KR_INDEX(FHKUP03500100 업종 0001·1001) | KIS_US_INDEX(FHKST03030100 FID_COND_MRKT_DIV_CODE=N, SPX·COMP) | KIS_KRX_GOLD(FHKST03010100 종목 M04020000) | FSC_KRX_GOLD(예비 — data.go.kr 금융위원회_일반상품시세정보 getGoldPriceInfo_V3)';
COMMENT ON COLUMN market.index_daily.update_datetime IS '가격 또는 source 가 바뀐 upsert 때만 갱신 (정정·출처 전환 감지)';

COMMIT;

-- 검증 (적용 직후)
-- SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'market.index_daily'::regclass AND conname = 'index_daily_source_check';
