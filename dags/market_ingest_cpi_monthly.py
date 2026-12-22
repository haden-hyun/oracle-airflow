"""
소비자물가지수(CPI) 월별 수집·적재 DAG (매일 10:00 KST, 공표 후 반영 확인)

- 출처: 한국은행 ECOS StatisticSearch 901Y009(소비자물가지수, 원자료 통계청) 항목 0(총지수), 주기 M, 2020=100
- 매일 config cpi_ingest.from_month(또는 표의 가장 이른 달)부터 이번 달까지 전체 재조회 → month PK upsert (멱등)
  - 월 지수라 수십 행 — 정정·기준연도 개편(예: 2025=100)도 표 전체가 같은 날 함께 바뀜
- 새 달은 공표(보통 월초 첫 주 08:00) 다음 10:00 run 에 들어옴. config stale_after_day 가 지나도 전월이 없으면 실패·알림
- 키: secrets services.cpi_credential (ecos). 없으면 fetch 가 재시도 없이 실패 — 다른 DAG 영향 없음
- 독립 DAG (아침 06:00~07:50 체인과 무관, 토큰·센서 없음)
"""

from datetime import datetime, timedelta

from airflow.sdk import Param, dag, get_current_context, task

from alerts import discord_failure_callback, discord_recovery_callback
from asset_flow.assets import CPI_MONTHLY, MV_COST_BASIS_KRW, MV_POSITION_DAILY, SOURCE_ECOS, mark
from asset_flow.runtime import KST, kst_run_end

DAG_DOC = """
### 목적
대시보드 실질 수익률 · 물가선 · CPI 행의 원천인 **소비자물가지수 총지수(월, 2020=100)** 를 `market.cpi_monthly` 에 적재한다.

| Task | 내용 |
|---|---|
| `plan_cpi_window` | 조회 월 구간 = min(config `from_month`, 표의 가장 이른 달) ~ 이번 달 (수동 `start_month`/`end_month` 우선) |
| `fetch_cpi` | ECOS 901Y009/M/총지수 조회 → 검증 (키 없음 = 재시도 없이 실패, 네트워크·ECOS 오류 = 재시도) |
| `upsert_cpi` | month PK upsert — 값·단위가 바뀐 행만 갱신, `released_date` 는 처음 본 날 유지 |
| `check_cpi_freshness` | `stale_after_day` 가 지나도 전월 없음 · 단위 혼재 → 실패·알림 |
| `refresh_dashboard_views` | config `cpi_ingest.refresh_dashboard_views=true` 이고 바뀐 행이 있을 때만 |

수동: `start_month`/`end_month` (YYYY-MM) — 예: 더 앞선 달 백필 `start_month=2020-01`
"""


@dag(
    dag_id="market_ingest_cpi_monthly",
    description="매일 10:00 소비자물가지수(ECOS 총지수, 월) 확인·적재",
    doc_md=DAG_DOC,
    schedule="0 10 * * *",
    start_date=datetime(2024, 1, 1, tzinfo=KST),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "haejun", "retries": 1, "retry_delay": timedelta(minutes=5),
                  "on_failure_callback": discord_failure_callback},
    on_success_callback=discord_recovery_callback,
    tags=["market", "cpi", "ECOS", "monthly", "ingestion"],
    params={
        "start_month": Param("", type="string", description="YYYY-MM. 비우면 config from_month 와 표의 가장 이른 달 중 이른 달"),
        "end_month": Param("", type="string", description="YYYY-MM. 비우면 이번 달 (공표된 데까지만 옴)"),
    },
)
def market_ingest_cpi_monthly():
    """
    Purpose: DAG 구성 (창 → 조회 → upsert → 점검 · MV 갱신)
    Parameter: 없음
    Input: 없음
    Output: 없음
    """

    def _base():
        """
        Purpose: run 의 KST 날짜
        Parameter: 없음
        Input: 태스크 컨텍스트
        Output: date
        """
        return kst_run_end(get_current_context()).date()

    @task(task_id="plan_cpi_window")
    def plan_cpi_window() -> dict:
        """
        Purpose: ECOS 조회 월 구간
        Parameter: 없음
        Input: market.cpi_monthly, config cpi_ingest.from_month, params
        Output: {"start": "YYYYMM", "end": "YYYYMM"} (Param 형식 오류·시작>끝은 ValueError)
        """
        from asset_flow import db_manager as db
        from asset_flow.app_config import load_app_config
        from asset_flow.pipeline import cpi

        months = db.get_cpi_state(db.asset_engine())["months"]
        window = cpi.plan_window(_base(), load_app_config().cpi_ingest.from_month, min(months, default=None),
                                 get_current_context()["params"])
        print(f"T={_base()} 적재 {len(months)}개월 → 조회 {window}")
        return window

    @task(task_id="fetch_cpi", inlets=[SOURCE_ECOS], retries=3, retry_delay=timedelta(minutes=2),
          retry_exponential_backoff=2.0)
    def fetch_cpi(window: dict) -> list:
        """
        Purpose: ECOS 소비자물가지수 총지수 월 이력 조회·검증
        Parameter:
            - window: plan_cpi_window 결과
        Input: secrets services.cpi_credential, ECOS API
        Output: parse_cpi_payload 결과 (빈 리스트면 RuntimeError — 구간에 공표분이 하나도 없음).
                키 미설정은 AirflowFailException (재시도 없음), ECOS·네트워크 오류는 예외 → 재시도
        """
        from airflow.sdk.exceptions import AirflowFailException

        from asset_flow.clients.ecos_client import EcosClient
        from asset_flow.pipeline import cpi
        from asset_flow.secrets_config import load_secrets

        cfg = load_secrets()
        if cfg.services.cpi_credential is None:
            raise AirflowFailException(
                "ECOS API 키 미설정 — secrets/asset_flow.secrets.yaml 에 provider: ecos credential 과 "
                "services.cpi_credential 을 넣은 뒤 재실행 (secrets/README.md)")
        client = EcosClient(cfg.credential(cfg.services.cpi_credential).app_key)
        rows = cpi.parse_cpi_payload(client.get_cpi_payload(window["start"], window["end"]))
        if not rows:
            raise RuntimeError(f"ECOS {window['start']}~{window['end']} 공표분 없음 — 구간·통계표 확인")
        print(f"ECOS {len(rows)}개월 {rows[0]['month'][:7]}~{rows[-1]['month'][:7]} ({rows[-1]['unit_name']})")
        return rows

    @task(task_id="upsert_cpi", outlets=[CPI_MONTHLY])
    def upsert_cpi(window: dict, rows: list) -> dict:
        """
        Purpose: 월별 CPI upsert + Asset 이벤트
        Parameter:
            - window: plan_cpi_window 결과 (이벤트 메모용)
            - rows: fetch_cpi 결과
        Input: market.cpi_monthly (기존 달)
        Output: {"inserted","updated","unchanged","latest_month"} (+ DB 쓰기, 쓰기 가드 적용)
        """
        from asset_flow import db_manager as db
        from asset_flow.pipeline import cpi

        engine, base = db.asset_engine(), _base()
        records = cpi.cpi_records(rows, db.get_cpi_state(engine)["months"], base)
        counts = db.upsert_cpi_monthly(engine, records)
        latest = records[-1]["month"]
        mark(CPI_MONTHLY, data_date=latest, rows=counts["inserted"] + counts["updated"], latest_month=latest[:7],
             data_from=f"{window['start'][:4]}-{window['start'][4:]}-01", data_to=latest,
             unit_name=records[-1]["unit_name"], **counts)
        print(f"CPI upsert {counts}, 최신 {latest[:7]}")
        return {**counts, "latest_month": latest[:7]}

    @task(task_id="check_cpi_freshness", retries=0)
    def check_cpi_freshness(result: dict) -> None:
        """
        Purpose: 적재 후 점검 — 공표 지연(stale_after_day 경과 후 전월 없음) · 단위(기준연도) 혼재
        Parameter:
            - result: upsert_cpi 결과 (순서 의존용)
        Input: market.cpi_monthly, config cpi_ingest.stale_after_day
        Output: 없음. 문제가 있으면 RuntimeError (Discord 알림)
        """
        from asset_flow import db_manager as db
        from asset_flow.app_config import load_app_config
        from asset_flow.pipeline import cpi

        state = db.get_cpi_state(db.asset_engine())
        issues = cpi.freshness_issues(max(state["months"], default=None), state["units"], _base(),
                                      load_app_config().cpi_ingest.stale_after_day)
        if issues:
            raise RuntimeError(" / ".join(issues))
        print(f"CPI 정상: 최신 {result['latest_month']}, 단위 {state['units']}")

    @task(task_id="refresh_dashboard_views", retries=1, retry_delay=timedelta(seconds=30),
          outlets=[MV_POSITION_DAILY, MV_COST_BASIS_KRW])
    def refresh_dashboard_views(result: dict) -> None:
        """
        Purpose: 대시보드 MV 갱신 (config cpi_ingest.refresh_dashboard_views=true · 바뀐 행 있음 일 때만)
        Parameter:
            - result: upsert_cpi 결과
        Input: config cpi_ingest.refresh_dashboard_views, dashboard.refresh_procedure
        Output: 없음 (+ 프로시저 CALL, MV Asset 이벤트). 스위치 off · 변경 없음이면 skip
        """
        from airflow.sdk.exceptions import AirflowSkipException

        from asset_flow import db_manager as db
        from asset_flow.app_config import load_app_config

        app = load_app_config()
        if not app.cpi_ingest.refresh_dashboard_views:
            raise AirflowSkipException("refresh_dashboard_views=false — CPI 는 아직 MV 입력 아님")
        if not result["inserted"] + result["updated"]:
            raise AirflowSkipException("바뀐 CPI 행 없음")
        db.call_procedure(db.asset_engine(), app.dashboard.refresh_procedure)

    window = plan_cpi_window()
    result = upsert_cpi(window, fetch_cpi(window))
    check_cpi_freshness(result)
    refresh_dashboard_views(result)


market_ingest_cpi_monthly()
