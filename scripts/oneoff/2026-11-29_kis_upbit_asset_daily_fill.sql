-- 2026-11-29 1회성 — KIS 4계좌 + UPBIT asset_daily 빈 날(11-27) 복구 (수량 이어쓰기 × 그날 가격)
--
-- 배경: 11-28 06:55 run 에서 KOFIA 접속 불가 → fund_price 실패 → asset DAG 센서 timeout → 11-27 행 없음
--       (수기 4계좌는 account_rebuild_ledger_assets 로 이미 복구). KIS·Upbit 은 과거 잔고 API 없음 → 이 SQL
-- 근거
--   - 11-27 = 11-26 ↔ 11-28 보유 동일 (가드 4·5), 복구 대상일 하루
--   - 가격 규칙 = 2026-11-25_kis_asset_daily_fill.sql 과 같음 (가드 2 가 11-26 저장값으로 재현 확인)
--     - 국내·해외 주식: product_price_daily 에서 그날 이하 마지막 종가 (KR=KIS_KR_DAILY, US=KIS_US_DAILY)
--     - 펀드: fund_price_daily 그날 기준가, 평가 = 좌수 × 기준가 × multiplier 원 단위 반올림
--     - 현금: 원본 행 그대로
--     - Upbit CRYPTO: ppd UPBIT_DAY 그날 종가 (KST 자정 종가), 평가 = 수량 × 종가 × multiplier
-- 선행 (안 지키면 가드가 RAISE → 전체 롤백)
--   1) 11-29 07:00 정기 asset run 성공 (11-28 행 존재 — 보유 대조용)
--   2) ppd KIS_KR_DAILY·KIS_US_DAILY·UPBIT_DAY 11-27 적재 (07:10 시세 run 또는 수동 run)
--   3) fund_price_daily 11-27 (적재 완료)
-- 재실행 안전: (계좌, 날짜) 에 행이 있으면 건너뜀
-- 되돌리기: DELETE FROM account.asset_daily WHERE standard_date = '2026-11-27'
--             AND account_code IN (KIS 4계좌, 'UPBIT') AND insert_datetime >= <적용 시각>;
-- 적용 후: CALL dashboard.refresh_views();

BEGIN;

CREATE TEMP VIEW kis_src AS
SELECT date '2026-11-27' AS target_date, a.*
  FROM account.asset_daily a
 WHERE a.standard_date = '2026-11-26' AND a.account_code <> 'UPBIT'
   AND NOT EXISTS (SELECT 1 FROM account.asset_daily x
                    WHERE x.standard_date = '2026-11-27' AND x.account_code = a.account_code);

CREATE TEMP VIEW kis_priced AS
SELECT s.*,
       CASE s.asset_type
            WHEN 'STOCK' THEN (SELECT p.closing_price FROM market.product_price_daily p
                                WHERE p.product_code = s.product_code AND p.standard_date <= s.target_date
                                  AND p.source = CASE s.currency_code WHEN 'USD' THEN 'KIS_US_DAILY' ELSE 'KIS_KR_DAILY' END
                                ORDER BY p.standard_date DESC LIMIT 1)
            WHEN 'FUND'  THEN (SELECT f.standard_price FROM market.fund_price_daily f
                                WHERE f.product_code = s.product_code AND f.standard_date = s.target_date)
            ELSE s.unit_market_price
       END AS new_price
  FROM kis_src s;

DO $$
DECLARE
    n int;
BEGIN
    -- 가드 0: 대상 = KIS 4계좌 (수기 계좌는 11-27 행이 있어 빠짐, UPBIT 제외)
    SELECT count(DISTINCT account_code) INTO n FROM kis_src;
    IF n <> 4 THEN
        RAISE EXCEPTION '대상 KIS 계좌 수 % (기대 4) — kis_src 확인', n;
    END IF;

    -- 가드 1: 가격 있음 + 11-27 일봉 적재 (KR·US·UPBIT)
    SELECT count(*) INTO n FROM kis_priced WHERE new_price IS NULL;
    IF n > 0 THEN
        RAISE EXCEPTION '가격 없는 행 % — ppd·fund_price_daily 적재 먼저', n;
    END IF;
    SELECT count(*) INTO n FROM (VALUES ('KIS_KR_DAILY'), ('KIS_US_DAILY'), ('UPBIT_DAY')) v(src)
     WHERE NOT EXISTS (SELECT 1 FROM market.product_price_daily WHERE source = v.src AND standard_date = '2026-11-27');
    IF n > 0 THEN
        RAISE EXCEPTION 'ppd 11-27 KR·US·UPBIT 일봉 중 % 소스 없음 — 시세 DAG 먼저', n;
    END IF;

    -- 가드 2: 가격 규칙이 원본일(11-26) 저장 가격을 재현하는지 (STOCK·FUND)
    SELECT count(*) INTO n FROM kis_src s
     WHERE s.asset_type = 'STOCK'
       AND s.unit_market_price IS DISTINCT FROM
           (SELECT p.closing_price FROM market.product_price_daily p
             WHERE p.product_code = s.product_code AND p.standard_date <= s.standard_date
               AND p.source = CASE s.currency_code WHEN 'USD' THEN 'KIS_US_DAILY' ELSE 'KIS_KR_DAILY' END
             ORDER BY p.standard_date DESC LIMIT 1)
        OR s.asset_type = 'FUND'
       AND s.unit_market_price IS DISTINCT FROM
           (SELECT f.standard_price FROM market.fund_price_daily f
             WHERE f.product_code = s.product_code AND f.standard_date = s.standard_date);
    IF n > 0 THEN
        RAISE EXCEPTION '원본일 가격 재현 실패 %행 — 가격 규칙 확인', n;
    END IF;

    -- 가드 3: 배당락 (11-27·28 배당락이면 07:00 가격 = 종가 − 분배금 → 이 규칙 불가)
    SELECT count(*) INTO n FROM market.dividend_event d
     WHERE d.ex_date BETWEEN '2026-11-26' AND '2026-11-28'
       AND d.product_code IN (SELECT product_code FROM kis_src);
    IF n > 0 THEN
        RAISE EXCEPTION '복구 기간 배당락 %건 — 수동 확인', n;
    END IF;

    -- 가드 4: KIS 11-26 ↔ 11-28 보유 동일 (수량·매입단가·현금 평가액), 11-28 행 필수
    IF (SELECT count(DISTINCT account_code) FROM account.asset_daily
         WHERE standard_date = '2026-11-28' AND account_code IN (SELECT account_code FROM kis_src)) <> 4 THEN
        RAISE EXCEPTION 'KIS 11-28 행이 4계좌 모두 없음 — 11-29 07:00 asset run 먼저';
    END IF;
    SELECT count(*) INTO n FROM (
        (SELECT account_code, product_code, holding_quantity, unit_purchase_price,
                total_evaluation_amount * (asset_type = 'CASH')::int
           FROM account.asset_daily
          WHERE standard_date = '2026-11-26' AND account_code IN (SELECT account_code FROM kis_src)
         EXCEPT
         SELECT account_code, product_code, holding_quantity, unit_purchase_price,
                total_evaluation_amount * (asset_type = 'CASH')::int
           FROM account.asset_daily
          WHERE standard_date = '2026-11-28' AND account_code IN (SELECT account_code FROM kis_src))
        UNION ALL
        (SELECT account_code, product_code, holding_quantity, unit_purchase_price,
                total_evaluation_amount * (asset_type = 'CASH')::int
           FROM account.asset_daily
          WHERE standard_date = '2026-11-28' AND account_code IN (SELECT account_code FROM kis_src)
         EXCEPT
         SELECT account_code, product_code, holding_quantity, unit_purchase_price,
                total_evaluation_amount * (asset_type = 'CASH')::int
           FROM account.asset_daily
          WHERE standard_date = '2026-11-26' AND account_code IN (SELECT account_code FROM kis_src))
    ) d;
    IF n > 0 THEN
        RAISE EXCEPTION 'KIS 11-26 ↔ 11-28 보유 불일치 %행 — 11-27 복구 불가', n;
    END IF;

    -- 가드 5: UPBIT 11-26 ↔ 11-28 보유 동일, 11-26·28 행 필수, 11-27 행 없음
    IF NOT EXISTS (SELECT 1 FROM account.asset_daily WHERE account_code = 'UPBIT' AND standard_date = '2026-11-26')
       OR NOT EXISTS (SELECT 1 FROM account.asset_daily WHERE account_code = 'UPBIT' AND standard_date = '2026-11-28') THEN
        RAISE EXCEPTION 'UPBIT 11-26 또는 11-28 행 없음';
    END IF;
    SELECT count(*) INTO n FROM (
        (SELECT product_code, holding_quantity, unit_purchase_price, total_evaluation_amount * (asset_type = 'CASH')::int
           FROM account.asset_daily WHERE account_code = 'UPBIT' AND standard_date = '2026-11-26'
         EXCEPT
         SELECT product_code, holding_quantity, unit_purchase_price, total_evaluation_amount * (asset_type = 'CASH')::int
           FROM account.asset_daily WHERE account_code = 'UPBIT' AND standard_date = '2026-11-28')
        UNION ALL
        (SELECT product_code, holding_quantity, unit_purchase_price, total_evaluation_amount * (asset_type = 'CASH')::int
           FROM account.asset_daily WHERE account_code = 'UPBIT' AND standard_date = '2026-11-28'
         EXCEPT
         SELECT product_code, holding_quantity, unit_purchase_price, total_evaluation_amount * (asset_type = 'CASH')::int
           FROM account.asset_daily WHERE account_code = 'UPBIT' AND standard_date = '2026-11-26')
    ) d;
    IF n > 0 THEN
        RAISE EXCEPTION 'UPBIT 11-26 ↔ 11-28 보유 불일치 %행 — 11-27 복구 불가', n;
    END IF;
    -- 가드 6: UPBIT CRYPTO 코드마다 ppd UPBIT_DAY 11-27 종가
    SELECT count(*) INTO n FROM account.asset_daily a
     WHERE a.account_code = 'UPBIT' AND a.standard_date = '2026-11-26' AND a.asset_type = 'CRYPTO'
       AND NOT EXISTS (SELECT 1 FROM market.product_price_daily p
                        WHERE p.source = 'UPBIT_DAY' AND p.product_code = a.product_code AND p.standard_date = '2026-11-27');
    IF n > 0 THEN
        RAISE EXCEPTION 'UPBIT ppd 11-27 종가 없는 코인 % — 시세 DAG 먼저', n;
    END IF;
END $$;

-- KIS
INSERT INTO account.asset_daily (standard_date, account_code, account_name, product_code, product_name, asset_type,
                                 currency_code, exchange_code, multiplier, holding_quantity, unit_purchase_price,
                                 unit_market_price, total_purchase_amount, total_evaluation_amount,
                                 total_profit_amount, valuation_profit_rate)
SELECT target_date, account_code, account_name, product_code, product_name, asset_type,
       currency_code, exchange_code, multiplier, holding_quantity, unit_purchase_price,
       new_price, total_purchase_amount, ev, ev - total_purchase_amount,
       CASE WHEN total_purchase_amount = 0 THEN 0 ELSE round((ev - total_purchase_amount) / total_purchase_amount * 100, 2) END
  FROM (SELECT p.*,
               CASE asset_type
                    WHEN 'STOCK' THEN round(holding_quantity * new_price * multiplier, 2)
                    WHEN 'FUND'  THEN round(holding_quantity * new_price * multiplier, 0)
                    ELSE total_evaluation_amount
               END AS ev
          FROM kis_priced p) q;

-- UPBIT (11-26 행 복사 → CRYPTO 재평가)
INSERT INTO account.asset_daily (standard_date, account_code, account_name, product_code, product_name, asset_type,
                                 currency_code, exchange_code, multiplier, holding_quantity, unit_purchase_price,
                                 unit_market_price, total_purchase_amount, total_evaluation_amount,
                                 total_profit_amount, valuation_profit_rate)
SELECT date '2026-11-27', a.account_code, a.account_name, a.product_code, a.product_name, a.asset_type,
       a.currency_code, a.exchange_code, a.multiplier, a.holding_quantity, a.unit_purchase_price,
       a.unit_market_price, a.total_purchase_amount, a.total_evaluation_amount,
       a.total_profit_amount, a.valuation_profit_rate                -- CRYPTO 가격은 아래 재평가가 덮음
  FROM account.asset_daily a
 WHERE a.standard_date = '2026-11-26' AND a.account_code = 'UPBIT'
   AND NOT EXISTS (SELECT 1 FROM account.asset_daily x
                    WHERE x.standard_date = '2026-11-27' AND x.account_code = 'UPBIT');

UPDATE account.asset_daily a
   SET unit_market_price       = p.closing_price,
       total_evaluation_amount = round(a.holding_quantity * p.closing_price * a.multiplier, 2),
       total_profit_amount     = round((a.holding_quantity * p.closing_price
                                        - a.holding_quantity * a.unit_purchase_price) * a.multiplier, 2),
       valuation_profit_rate   = CASE WHEN a.holding_quantity * a.unit_purchase_price = 0 THEN 0
                                      ELSE round((p.closing_price - a.unit_purchase_price) / a.unit_purchase_price * 100, 2)
                                 END
  FROM market.product_price_daily p
 WHERE a.account_code = 'UPBIT' AND a.asset_type = 'CRYPTO' AND a.standard_date = '2026-11-27'
   AND p.source = 'UPBIT_DAY' AND p.product_code = a.product_code AND p.standard_date = a.standard_date;

COMMIT;

-- 검증 (적용 후 실행, 기대값)
-- 1) 11-27 계좌 수 = 9 (수기 4 + KIS 4 + UPBIT 1), 행 수 = 11-26 과 같음 (36)
--    SELECT standard_date, count(*), count(DISTINCT account_code) FROM account.asset_daily
--     WHERE standard_date IN ('2026-11-26', '2026-11-27', '2026-11-28') GROUP BY 1 ORDER BY 1;
-- 2) 복구 행 수량 = 11-26 수량 (불일치 0)
--    SELECT count(*) FROM account.asset_daily t JOIN account.asset_daily s
--        ON s.account_code = t.account_code AND s.product_code = t.product_code AND s.standard_date = '2026-11-26'
--     WHERE t.standard_date = '2026-11-27' AND t.holding_quantity <> s.holding_quantity;
-- 3) CALL dashboard.refresh_views();
