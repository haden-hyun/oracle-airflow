"""
KRX 금시장 일별 시세 수집·적재 DAG (수동 예비 — KIS 가 막혔을 때만 실행) → market.index_daily (index_code = KRX_GOLD, 원/g)

- 매일 적재는 06:55 market_ingest_reference_daily gold_price 그룹 (KIS, 2026-12-26 전환). KIS 코드는 공식 문서에 없어 이 DAG 를 예비로 유지
- 원천: 공공데이터포털 '금융위원회_일반상품시세정보' 금시세(getGoldPriceInfo_V3), 대표 종목 금 99.99_1Kg
- 공표: 기준일 다음 영업일 13:00 이후 (금요일분 = 월요일) → 13:00 이후 실행해야 T-1 까지 받음
- 창: 신규 = config krx_gold_ingest.from_date(2025-10-01), 이후 = 마지막+1 과 최근 n 거래일 중 이른 날 ~ T-1 → PK upsert (멱등)
- 키: secrets services.krx_gold_credential (data_go_kr). 없거나 게이트웨이 키 오류(활용신청 안 됨 등)면 재시도 없이 실패
- 독립 DAG (아침 06:00~07:50 체인과 무관, 토큰·센서 없음, 하류 센서 없음)
"""

from datetime import datetime, timedelta

from airflow.sdk import Param, dag, get_current_context, task

from alerts import discord_failure_callback, discord_recovery_callback
from asset_flow.assets import (MARKET_INDEX, MV_COST_BASIS_KRW, MV_POSITION_DAILY, SOURCE_DATA_GO_KR, TRADING_HOLIDAY,
                               mark)
from asset_flow.runtime import KST, kst_run_end

DAG_DOC = """
### 수동 예비 (정기 실행 없음)
매일 적재는 06:55 `market_ingest_reference_daily` 의 `gold_price` 그룹(KIS)이 한다. **KIS 가 막혔을 때(그 그룹이 계속 실패할 때) 수동 실행**한다.
- 기준일 다음 영업일 13:00 이후 실행해야 T-1 까지 받는다. KIS 가 복구될 때까지 필요한 날마다 실행 (비워 두면 마지막+1 부터 자동 창)
- 적재 행의 `source` 는 `FSC_KRX_GOLD` 가 된다. KIS 가 복구되면 최근 5거래일은 다음 run 이, 그 이전은 `groups=[gold_price]` 재수집이 KIS 로 되돌린다

### 목적
대시보드 홈 '시장' 카드의 **금(KRX, 원/g)** 원천. KRX 금시장 금 99.99_1Kg 일봉(시가·고가·저가·종가, 원/g)을
`market.index_daily` 에 `index_code = KRX_GOLD`, `market = KR`, `source = FSC_KRX_GOLD` 로 적재한다 (거래일만, 이월 없음).

| Task | 내용 |
|---|---|
| `plan_gold_window` | 창 = 신규면 config `from_date`, 이후 마지막+1 과 최근 n 거래일 중 이른 날 ~ T-1 (수동 `start_date`/`end_date` 우선) |
| `fetch_gold_prices` | 금시세 조회(페이지 반복) → 대표 종목만 레코드 (키 없음·게이트웨이 키 오류 = 재시도 없이 실패, 네트워크·그 밖 = 재시도) |
| `upload_gold_prices` | `(index_code, standard_date)` upsert — 값이 바뀐 행만 `update_datetime` 갱신 |
| `check_gold_freshness` | 공표됐어야 할 마지막 거래일보다 `max_lag_trading_days` 넘게 뒤처지면 실패·알림 |
| `refresh_dashboard_views` | config `krx_gold_ingest.refresh_dashboard_views=true` 일 때만 |

수동: `start_date`/`end_date` (YYYY-MM-DD) — 예: 백필 `start_date=2025-10-01`
"""


@dag(
    dag_id="market_ingest_krx_gold_daily",
    description="[수동 예비 — KIS 가 막혔을 때 실행] KRX 금시장 금 99.99_1Kg 일봉(원/g) 수집·적재 → market.index_daily KRX_GOLD",
    doc_md=DAG_DOC,
    schedule=None,                         # 수동 예비 — 정기 적재는 market_ingest_reference_daily gold_price (KIS)
    start_date=datetime(2024, 1, 1, tzinfo=KST),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "haejun", "retries": 1, "retry_delay": timedelta(minutes=5),
                  "on_failure_callback": discord_failure_callback},
    on_success_callback=discord_recovery_callback,
    tags=["market", "gold", "KRX", "data.go.kr", "manual", "fallback", "ingestion"],
    params={
        "start_date": Param("", type="string", description="YYYY-MM-DD. 비우면 자동 창 (신규 = config from_date)"),
        "end_date": Param("", type="string", description="YYYY-MM-DD. 비우면 T-1 (T-1 보다 늦으면 T-1)"),
    },
)
def market_ingest_krx_gold_daily():
    """
    Purpose: DAG 구성 (창 → 조회 → upsert → 점검 · MV 갱신)
    Parameter: 없음
    Input: 없음
    Output: 없음
    """

    @task(task_id="plan_gold_window", inlets=[TRADING_HOLIDAY])
    def plan_gold_window() -> dict:
        """
        Purpose: 수집 창 계산 (늦은 run 도 skip 안 함 — 이력 API)
        Parameter: 없음
        Input: market.index_daily(KRX_GOLD 마지막 날짜), market.trading_holiday, config krx_gold_ingest, params
        Output: {"window": {"start","end"} 또는 None, "holiday_from": YYYY-MM-DD}
        """
        from datetime import date

        from asset_flow import db_manager as db
        from asset_flow.app_config import load_app_config
        from asset_flow.config.krx_gold import KRX_GOLD
        from asset_flow.pipeline import krx_gold

        ctx = get_current_context()
        base, cfg = kst_run_end(ctx).date(), load_app_config().krx_gold_ingest
        p_start = ctx["params"]["start_date"]
        hol_from = min(cfg.from_date, date.fromisoformat(p_start)) if p_start else cfg.from_date
        hol_from = (hol_from - timedelta(days=40)).isoformat()
        engine = db.asset_engine()
        holidays = db.get_holiday_sets(engine, hol_from, base.isoformat())
        last = db.get_index_last_dates(engine).get(KRX_GOLD.INDEX_CODE)
        window = krx_gold.plan_window(last, base, holidays, cfg.from_date, cfg.refetch_trading_days, ctx["params"])
        print(f"T={base} {KRX_GOLD.INDEX_CODE} 마지막 {last} → 창 {window}")
        return {"window": window, "holiday_from": hol_from}

    @task(task_id="fetch_gold_prices", inlets=[SOURCE_DATA_GO_KR], retries=3, retry_delay=timedelta(minutes=2),
          retry_exponential_backoff=2.0)
    def fetch_gold_prices(plan: dict) -> list:
        """
        Purpose: 금시세 조회 → 대표 종목(금 99.99_1Kg) index_daily 레코드
        Parameter:
            - plan: plan_gold_window 결과
        Input: secrets services.krx_gold_credential, 공공데이터포털 금시세 API
        Output: INDEX_COLUMNS 레코드 리스트 (창 없음 = []). 키 미설정·게이트웨이 키 오류는 AirflowFailException
                (재시도 없음), 네트워크·응답 형식·종목 판별 오류는 예외 → 재시도
        """
        from airflow.sdk.exceptions import AirflowFailException

        from asset_flow.clients.krx_gold_client import DataGoKrFatalError, KrxGoldClient
        from asset_flow.pipeline import krx_gold
        from asset_flow.secrets_config import load_secrets

        if not (w := plan["window"]):
            print("창 없음 (이미 최신) — 호출 생략")
            return []
        cfg = load_secrets()
        if cfg.services.krx_gold_credential is None:
            raise AirflowFailException(
                "공공데이터포털 키 미설정 — secrets/asset_flow.secrets.yaml 에 provider: data_go_kr credential 과 "
                "services.krx_gold_credential 을 넣고, data.go.kr '금융위원회_일반상품시세정보' 활용신청 후 재실행")
        client = KrxGoldClient(cfg.credential(cfg.services.krx_gold_credential).app_key)
        try:
            items = krx_gold.fetch_items(client, w["start"], w["end"])
        except DataGoKrFatalError as e:
            raise AirflowFailException(str(e)) from None
        records = krx_gold.to_records(items, w["start"], w["end"])
        span = f"{records[0]['standard_date']}~{records[-1]['standard_date']}" if records else "-"
        print(f"금시세 {w['start']}~{w['end']}: 전 종목 {len(items)}행 → 대표 종목 {len(records)}행 ({span})")
        return records

    @task(task_id="upload_gold_prices", outlets=[MARKET_INDEX])
    def upload_gold_prices(plan: dict, records: list) -> int:
        """
        Purpose: KRX_GOLD 일봉 upsert + Asset 이벤트
        Parameter:
            - plan: plan_gold_window 결과 (이벤트 메모용)
            - records: fetch_gold_prices 결과
        Input: 없음
        Output: 넘긴 행 수 (+ market.index_daily 쓰기, 쓰기 가드 적용)
        """
        from asset_flow import db_manager as db

        n = db.upsert_index_prices(db.asset_engine(), records)
        if w := plan["window"]:
            last = records[-1]["standard_date"] if records else w["end"]
            mark(MARKET_INDEX, data_date=last, rows=n, data_from=w["start"], data_to=w["end"], index_code="KRX_GOLD")
        else:
            t_1 = kst_run_end(get_current_context()).subtract(days=1).to_date_string()
            mark(MARKET_INDEX, data_date=t_1, rows=n, index_code="KRX_GOLD")
        print(f"KRX_GOLD {n}행 upsert (창 {plan['window']})")
        return n

    @task(task_id="check_gold_freshness", retries=0)
    def check_gold_freshness(plan: dict, rows: int) -> None:
        """
        Purpose: 적재 후 지연 점검 — 공표됐어야 할 마지막 거래일 대비 몇 거래일 뒤처졌는지
        Parameter:
            - plan: plan_gold_window 결과 (휴장일 조회 시작일)
            - rows: upload_gold_prices 결과 (순서 의존용)
        Input: market.index_daily, market.trading_holiday, config krx_gold_ingest.publish_hour · max_lag_trading_days
        Output: 없음. 적재분 없음 · 허용 넘는 지연이면 RuntimeError (Discord 알림)
        """
        from asset_flow import db_manager as db
        from asset_flow.app_config import load_app_config
        from asset_flow.config.krx_gold import KRX_GOLD
        from asset_flow.pipeline import krx_gold

        cfg, now = load_app_config().krx_gold_ingest, kst_run_end(get_current_context())
        engine = db.asset_engine()
        hol = db.get_holiday_sets(engine, plan["holiday_from"], now.date().isoformat())["KR"]
        expected = krx_gold.published_until(now.naive(), hol, cfg.publish_hour)
        latest = db.get_index_last_dates(engine).get(KRX_GOLD.INDEX_CODE)
        lag = krx_gold.lag_trading_days(latest, expected, hol)
        print(f"KRX_GOLD 마지막 {latest}, 공표됐어야 할 날 {expected}, 지연 {lag}거래일 (이번 upsert {rows}행)")
        if lag is None or lag > cfg.max_lag_trading_days:
            raise RuntimeError(f"KRX_GOLD 지연: 마지막 {latest} · 기대 {expected} · {lag}거래일 > 허용 "
                               f"{cfg.max_lag_trading_days} — data.go.kr 공표 지연 또는 수집 실패 (다음 run 이 다시 채움)")

    @task(task_id="refresh_dashboard_views", retries=1, retry_delay=timedelta(seconds=30),
          outlets=[MV_POSITION_DAILY, MV_COST_BASIS_KRW])
    def refresh_dashboard_views(rows: int) -> None:
        """
        Purpose: 대시보드 MV 갱신 (config krx_gold_ingest.refresh_dashboard_views=true · 넘긴 행 있음 일 때만)
        Parameter:
            - rows: upload_gold_prices 결과
        Input: config krx_gold_ingest.refresh_dashboard_views, dashboard.refresh_procedure
        Output: 없음 (+ 프로시저 CALL, MV Asset 이벤트). 스위치 off · 0행이면 skip
        """
        from airflow.sdk.exceptions import AirflowSkipException

        from asset_flow import db_manager as db
        from asset_flow.app_config import load_app_config

        app = load_app_config()
        if not app.krx_gold_ingest.refresh_dashboard_views:
            raise AirflowSkipException("refresh_dashboard_views=false — 금 시세는 MV 입력 아님 (홈 카드는 index_daily 직접 조회)")
        if not rows:
            raise AirflowSkipException("upsert 0행")
        db.call_procedure(db.asset_engine(), app.dashboard.refresh_procedure)

    plan = plan_gold_window()
    rows = upload_gold_prices(plan, fetch_gold_prices(plan))
    check_gold_freshness(plan, rows)
    refresh_dashboard_views(rows)


market_ingest_krx_gold_daily()
