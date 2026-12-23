"""
소비자물가지수(CPI) 월별 수집·적재 DAG (매일 10:00 KST, 공표 후 반영 확인) → market.index_monthly

- 대상: config ECOS.MONTHLY_INDEXES (index_code → ECOS 통계표·항목). 지금 KR_CPI = 901Y009 항목 0(총지수), 주기 M, 2020=100
- 매일 config cpi_ingest.from_month(또는 그 지수의 가장 이른 달)부터 이번 달까지 전체 재조회 → (standard_date, index_code) upsert (멱등)
  - 월 지수라 수십 행 — 정정·기준연도 개편(예: 2025=100)도 표 전체가 같은 날 함께 바뀜 → 개편 감지 시 로그·Discord 알림
- 새 달은 공표(보통 월초 첫 주 08:00) 다음 10:00 run 에 들어옴. config stale_after_day 가 지나도 전월이 없으면 실패·알림
- 키: secrets services.cpi_credential (ecos). 없거나 ECOS 가 인증키 무효(INFO-100)로 답하면 재시도 없이 실패 — 다른 DAG 영향 없음
- 독립 DAG (아침 06:00~07:50 체인과 무관, 토큰·센서 없음)
"""

from datetime import datetime, timedelta

from airflow.sdk import Param, dag, get_current_context, task

from alerts import discord_failure_callback, discord_recovery_callback
from asset_flow.assets import INDEX_MONTHLY, MV_COST_BASIS_KRW, MV_POSITION_DAILY, SOURCE_ECOS, mark
from asset_flow.runtime import KST, kst_run_end

DAG_DOC = """
### 목적
대시보드 실질 수익률 · 물가선 · CPI 행의 원천인 **소비자물가지수 총지수(월, 2020=100)** 를 `market.index_monthly`
(`index_code = KR_CPI`) 에 적재한다. 대상 지수는 plugins `config/ecos.py` `MONTHLY_INDEXES`.

| Task | 내용 |
|---|---|
| `plan_cpi_window` | 지수별 조회 월 구간 = min(config `from_month`, 그 지수의 가장 이른 달) ~ 이번 달 (수동 `start_month`/`end_month` 우선) |
| `fetch_cpi` | ECOS 조회 → 검증 (키 없음·인증키 무효 INFO-100 = 재시도 없이 실패, 네트워크·그 밖의 ECOS 오류 = 재시도) |
| `upsert_cpi` | (standard_date, index_code) upsert — 값·단위가 바뀐 행만 갱신, `announce_date` 는 처음 본 날 유지. 단위(기준연도) 변경 = 로그·Discord 알림 |
| `check_cpi_freshness` | `stale_after_day` 가 지나도 전월 없음 · 단위 혼재 → 실패·알림 |
| `refresh_dashboard_views` | config `cpi_ingest.refresh_dashboard_views=true` 이고 바뀐 행이 있을 때만 |

수동: `start_month`/`end_month` (YYYY-MM, 모든 지수에 적용) — 예: 더 앞선 달 백필 `start_month=2020-01`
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
        Purpose: 지수별 ECOS 조회 월 구간
        Parameter: 없음
        Input: market.index_monthly, config cpi_ingest.from_month · ECOS.MONTHLY_INDEXES, params
        Output: {index_code: {"start": "YYYYMM", "end": "YYYYMM"}} (Param 형식 오류·시작>끝은 ValueError)
        """
        from asset_flow import db_manager as db
        from asset_flow.app_config import load_app_config
        from asset_flow.config.ecos import ECOS
        from asset_flow.pipeline import cpi

        engine, base = db.asset_engine(), _base()
        from_month, params = load_app_config().cpi_ingest.from_month, get_current_context()["params"]
        windows = {}
        for code in ECOS.MONTHLY_INDEXES:
            months = db.get_index_monthly_state(engine, code)["months"]
            windows[code] = cpi.plan_window(base, from_month, min(months, default=None), params)
            print(f"T={base} {code} 적재 {len(months)}개월 → 조회 {windows[code]}")
        return windows

    @task(task_id="fetch_cpi", inlets=[SOURCE_ECOS], retries=3, retry_delay=timedelta(minutes=2),
          retry_exponential_backoff=2.0)
    def fetch_cpi(windows: dict) -> dict:
        """
        Purpose: 지수별 ECOS 월 이력 조회·검증
        Parameter:
            - windows: plan_cpi_window 결과
        Input: secrets services.cpi_credential, ECOS API, config ECOS.MONTHLY_INDEXES
        Output: {index_code: parse_series_payload 결과} (어느 지수든 빈 리스트면 RuntimeError — 구간에 공표분 없음).
                키 미설정·인증키 무효(INFO-100)는 AirflowFailException (재시도 없음), 네트워크·그 밖의 ECOS 오류는 예외 → 재시도
        """
        from airflow.sdk.exceptions import AirflowFailException

        from asset_flow.clients.ecos_client import EcosClient
        from asset_flow.config.ecos import ECOS
        from asset_flow.pipeline import cpi
        from asset_flow.secrets_config import load_secrets

        cfg = load_secrets()
        if cfg.services.cpi_credential is None:
            raise AirflowFailException(
                "ECOS API 키 미설정 — secrets/asset_flow.secrets.yaml 에 provider: ecos credential 과 "
                "services.cpi_credential 을 넣은 뒤 재실행 (secrets/README.md)")
        client = EcosClient(cfg.credential(cfg.services.cpi_credential).app_key)
        out = {}
        for code, w in windows.items():
            series = ECOS.MONTHLY_INDEXES[code]
            try:
                rows = cpi.parse_series_payload(client.get_series_payload(series, w["start"], w["end"]), series)
            except cpi.EcosFatalError as e:
                raise AirflowFailException(f"{code}: {e}") from None
            if not rows:
                raise RuntimeError(f"{code} ECOS {w['start']}~{w['end']} 공표분 없음 — 구간·통계표 확인")
            print(f"{code} ECOS {len(rows)}개월 {rows[0]['standard_date'][:7]}~{rows[-1]['standard_date'][:7]} "
                  f"({rows[-1]['unit_name']})")
            out[code] = rows
        return out

    @task(task_id="upsert_cpi", outlets=[INDEX_MONTHLY])
    def upsert_cpi(windows: dict, fetched: dict) -> dict:
        """
        Purpose: 지수별 월 값 upsert + 기준연도 개편 감지(로그·Discord) + Asset 이벤트
        Parameter:
            - windows: plan_cpi_window 결과 (이벤트 메모·알림용)
            - fetched: fetch_cpi 결과
        Input: market.index_monthly (기존 달·단위), config ECOS.MONTHLY_INDEXES
        Output: {"inserted","updated","unchanged","latest": {index_code: "YYYY-MM"}}
                (+ DB 쓰기, 쓰기 가드 적용, 개편 감지 시 Discord 1건 — 전송 실패해도 태스크는 성공)
        """
        from alerts import make_payload, post_discord
        from asset_flow import db_manager as db
        from asset_flow.config.ecos import ECOS
        from asset_flow.pipeline import cpi

        engine, base = db.asset_engine(), _base()
        total, latest = {"inserted": 0, "updated": 0, "unchanged": 0}, {}
        for code, rows in fetched.items():
            state = db.get_index_monthly_state(engine, code)
            records = cpi.index_records(rows, code, state["months"], base)
            counts = db.upsert_index_monthly(engine, records)
            total = {k: total[k] + counts[k] for k in total}
            latest[code] = records[-1]["standard_date"][:7]
            print(f"{code} upsert {counts}, 최신 {latest[code]}")
            if change := cpi.unit_change(state["units"], records[-1]["unit_name"]):
                print(f"[경고] {code} 기준연도 개편 감지: {change} — {windows[code]} 새 기준으로 다시 적재")
                post_discord(make_payload(cpi.unit_change_embed(code, ECOS.MONTHLY_INDEXES[code], change,
                                                                windows[code], counts)))
        last = max(latest.values())
        first = min(w["start"] for w in windows.values())
        mark(INDEX_MONTHLY, data_date=f"{last}-01", rows=total["inserted"] + total["updated"],
             data_from=f"{first[:4]}-{first[4:]}-01", data_to=f"{last}-01",
             index_codes=",".join(sorted(latest)), latest_month=last, **total)
        return {**total, "latest": latest}

    @task(task_id="check_cpi_freshness", retries=0)
    def check_cpi_freshness(result: dict) -> None:
        """
        Purpose: 적재 후 점검 — 지수별 공표 지연(stale_after_day 경과 후 전월 없음) · 단위(기준연도) 혼재
        Parameter:
            - result: upsert_cpi 결과 (순서 의존용)
        Input: market.index_monthly, config cpi_ingest.stale_after_day · ECOS.MONTHLY_INDEXES
        Output: 없음. 문제가 있으면 RuntimeError (Discord 알림)
        """
        from asset_flow import db_manager as db
        from asset_flow.app_config import load_app_config
        from asset_flow.config.ecos import ECOS
        from asset_flow.pipeline import cpi

        engine, stale_after_day, issues = db.asset_engine(), load_app_config().cpi_ingest.stale_after_day, []
        for code in ECOS.MONTHLY_INDEXES:
            state = db.get_index_monthly_state(engine, code)
            issues += cpi.freshness_issues(code, max(state["months"], default=None), state["units"], _base(),
                                           stale_after_day)
            print(f"{code}: 최신 {result['latest'].get(code)}, 단위 {state['units']}")
        if issues:
            raise RuntimeError(" / ".join(issues))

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

    windows = plan_cpi_window()
    result = upsert_cpi(windows, fetch_cpi(windows))
    check_cpi_freshness(result)
    refresh_dashboard_views(result)


market_ingest_cpi_monthly()
