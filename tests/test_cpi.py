"""CPI(소비자물가지수) 월 지수 수집 → market.index_monthly — ECOS 응답 해석 · 창 · announce_date · 개편 감지 · 점검 · upsert SQL · 키 처리 (네트워크 없음)."""

import contextlib
from datetime import date
from types import SimpleNamespace

import pytest
import requests

from asset_flow import db_manager as db
from asset_flow.clients.ecos_client import EcosClient
from asset_flow.config.ecos import ECOS
from asset_flow.pipeline import cpi

KEY = "ABCDEFGH12345678WXYZ"
CPI = ECOS.MONTHLY_INDEXES["KR_CPI"]


def _row(time: str, value: str, **over) -> dict:
    """
    Purpose: ECOS StatisticSearch 행 (2026-12-22 실제 응답 형식 그대로)
    Parameter:
        - time: TIME (YYYYMM)
        - value: DATA_VALUE
        - over: 바꿀 필드
    Input: 없음
    Output: 행 dict
    """
    r = {"STAT_CODE": "901Y009", "STAT_NAME": "4.2.1. 소비자물가지수", "ITEM_CODE1": "0", "ITEM_NAME1": "총지수",
         "ITEM_CODE2": None, "ITEM_NAME2": None, "ITEM_CODE3": None, "ITEM_NAME3": None, "ITEM_CODE4": None,
         "ITEM_NAME4": None, "UNIT_NAME": "2020=100", "WGT": "1000", "TIME": time, "DATA_VALUE": value}
    return r | over


def _payload(*rows, total=None) -> dict:
    """
    Purpose: 정상 응답 본문
    Parameter:
        - rows: 행
        - total: list_total_count (기본 행 수)
    Input: 없음
    Output: dict
    """
    return {"StatisticSearch": {"list_total_count": len(rows) if total is None else total, "row": list(rows)}}


# ── 응답 해석 ──
def test_parse_real_shape_sorted():
    rows = cpi.parse_series_payload(_payload(_row("202611", "120.4"), _row("202609", "120.43"), _row("202610", "120.73")),
                                    CPI)
    assert rows == [{"standard_date": "2026-09-01", "index_value": "120.43", "unit_name": "2020=100"},
                    {"standard_date": "2026-10-01", "index_value": "120.73", "unit_name": "2020=100"},
                    {"standard_date": "2026-11-01", "index_value": "120.4", "unit_name": "2020=100"}]


def test_cpi_series_config():
    assert (CPI.stat_code, CPI.item_code) == ("901Y009", "0") and ECOS.CYCLE == "M"


def test_parse_no_data_is_empty():
    assert cpi.parse_series_payload({"RESULT": {"CODE": "INFO-200", "MESSAGE": "해당하는 데이터가 없습니다."}}, CPI) == []


def test_parse_bad_key_is_fatal():
    # 인증키 무효 = 재시도해도 같음 → EcosFatalError (태스크가 AirflowFailException 으로 바꿔 재시도 없이 실패)
    with pytest.raises(cpi.EcosFatalError, match="INFO-100"):
        cpi.parse_series_payload({"RESULT": {"CODE": "INFO-100", "MESSAGE": "인증키가 유효하지 않습니다."}}, CPI)


def test_parse_other_ecos_error_is_retryable():
    with pytest.raises(RuntimeError, match="ERROR-500") as e:
        cpi.parse_series_payload({"RESULT": {"CODE": "ERROR-500", "MESSAGE": "서버 오류"}}, CPI)
    assert not isinstance(e.value, cpi.EcosFatalError)


@pytest.mark.parametrize("payload,match", [
    (_payload(_row("202611", "120.4"), total=2), "잘림"),
    (_payload(_row("202611", "120.4", ITEM_CODE1="A")), "다른 통계"),
    (_payload(_row("202611", "120.4", STAT_CODE="901Y010")), "다른 통계"),
    (_payload(_row("2026-11", "120.4")), "월 형식"),
    (_payload(_row("202613", "120.4")), "월 형식"),
    (_payload(_row("202611", "")), "값 이상"),
    (_payload(_row("202611", None)), "값 이상"),
    (_payload(_row("202611", "0")), "값 이상"),
    (_payload(_row("202611", "NaN")), "값 이상"),
    (_payload(_row("202611", "120.4"), _row("202611", "120.5")), "중복"),
    (_payload(_row("202610", "120.4"), _row("202611", "101.2", UNIT_NAME="2025=100")), "단위 혼재"),
    ({"foo": 1}, "형식 이상"),
])
def test_parse_rejects_bad_payloads(payload, match):
    with pytest.raises(RuntimeError, match=match):
        cpi.parse_series_payload(payload, CPI)


# ── 조회 구간 ──
@pytest.mark.parametrize("db_min,params,expect", [
    (None, {}, {"start": "202401", "end": "202612"}),                                   # 최초 = from_month 백필
    (date(2024, 1, 1), {"start_month": "", "end_month": ""}, {"start": "202401", "end": "202612"}),
    (date(2020, 1, 1), {}, {"start": "202001", "end": "202612"}),                       # 수동 백필분까지 매일 재조회
    (date(2024, 1, 1), {"start_month": "2019-01", "end_month": "2019-12"}, {"start": "201901", "end": "201912"}),
])
def test_plan_window(db_min, params, expect):
    assert cpi.plan_window(date(2026, 12, 22), date(2024, 1, 1), db_min, params) == expect


@pytest.mark.parametrize("params", [{"start_month": "2024-1"}, {"start_month": "2024-13"},
                                    {"start_month": "2026-12", "end_month": "2026-01"}])
def test_plan_window_rejects_bad_params(params):
    with pytest.raises(ValueError):
        cpi.plan_window(date(2026, 12, 22), date(2024, 1, 1), None, params)


# ── announce_date ──
def _parsed(*months):
    """
    Purpose: parse_series_payload 결과 모양 행
    Parameter:
        - months: "YYYY-MM"
    Input: 없음
    Output: 행 리스트
    """
    return [{"standard_date": f"{m}-01", "index_value": "120", "unit_name": "2020=100"} for m in months]


def test_announce_date_only_for_newly_seen_recent_month():
    known = {date(2026, 9, 1), date(2026, 10, 1)}
    recs = cpi.index_records(_parsed("2026-09", "2026-10", "2026-11"), "KR_CPI", known, date(2026, 12, 2))
    assert [r["announce_date"] for r in recs] == [None, None, "2026-12-02"]
    assert {r["source"] for r in recs} == {ECOS.SOURCE} and {r["index_code"] for r in recs} == {"KR_CPI"}
    assert set(recs[0]) == set(cpi.INDEX_MONTHLY_COLUMNS)


def test_announce_date_none_on_first_load_and_backfill():
    # 최초 적재(그 지수 행 없음) — 공표일 모름
    recs = cpi.index_records(_parsed("2026-10", "2026-11"), "KR_CPI", set(), date(2026, 12, 22))
    assert {r["announce_date"] for r in recs} == {None}
    # 수동 백필로 처음 보는 옛 달 — 공표일 아님
    recs = cpi.index_records(_parsed("2019-01"), "KR_CPI", {date(2024, 1, 1)}, date(2026, 12, 22))
    assert recs[0]["announce_date"] is None


# ── 기준연도 개편 감지 ──
@pytest.mark.parametrize("old,new,changed", [
    ([], "2020=100", False),                         # 최초 적재
    (["2020=100"], "2020=100", False),
    (["2020=100"], "2025=100", True),                # 개편
    (["2020=100", "2025=100"], "2025=100", False),   # 혼재는 check_cpi_freshness 담당
])
def test_unit_change(old, new, changed):
    assert (cpi.unit_change(old, new) is not None) is changed


def test_unit_change_embed():
    change = cpi.unit_change(["2020=100"], "2025=100")
    e = cpi.unit_change_embed("KR_CPI", CPI, change, {"start": "202401", "end": "202612"},
                              {"inserted": 0, "updated": 36, "unchanged": 0})
    assert "KR_CPI" in e["title"] and "2020=100 → 2025=100" in e["description"]
    assert "901Y009" in e["description"] and "변경 36" in e["description"]


# ── 적재 후 점검 ──
@pytest.mark.parametrize("base,latest,ok", [
    (date(2026, 12, 10), date(2026, 10, 1), True),     # 10일까지는 전전월이면 충분 (공표 전)
    (date(2026, 12, 11), date(2026, 10, 1), False),    # 11일부터 전월(11월) 필요
    (date(2026, 12, 11), date(2026, 11, 1), True),
    (date(2027, 1, 22), date(2026, 12, 1), True),      # 해 넘김
    (date(2027, 1, 22), date(2026, 11, 1), False),
])
def test_freshness(base, latest, ok):
    assert (cpi.freshness_issues("KR_CPI", latest, ["2020=100"], base, 10) == []) is ok


def test_freshness_empty_and_mixed_units():
    issues = cpi.freshness_issues("KR_CPI", None, ["2020=100", "2025=100"], date(2026, 12, 22), 10)
    assert any("KR_CPI 행 없음" in i for i in issues) and any("KR_CPI 단위 혼재" in i for i in issues)


def test_add_months_across_years():
    assert cpi.add_months(date(2026, 1, 15), -1) == date(2025, 12, 1)
    assert cpi.add_months(date(2026, 12, 1), 1) == date(2027, 1, 1)
    assert cpi.expected_latest_month(date(2026, 1, 5), 10) == date(2025, 11, 1)


# ── upsert SQL ──
def _fake_engine(results, dbname="asset_staging"):
    """
    Purpose: execute 를 기록하고 RETURNING 결과를 차례로 돌려주는 가짜 엔진
    Parameter:
        - results: 건별 .first() 반환값 (None = 변경 없음, (True,) = INSERT, (False,) = UPDATE)
        - dbname: DB 이름 (쓰기 가드)
    Input: 없음
    Output: (engine, calls) — calls 는 (sql 문자열, params) 리스트
    """
    calls, it = [], iter(results)

    def execute(sql, params=None):
        """
        Purpose: Connection.execute 대역
        Parameter:
            - sql: TextClause
            - params: 바인드 값
        Input: 없음
        Output: .first() 를 가진 결과
        """
        calls.append((str(sql), params))
        res = next(it)
        return SimpleNamespace(first=lambda: res)

    @contextlib.contextmanager
    def begin():
        """
        Purpose: Engine.begin 대역
        Parameter: 없음
        Input: 없음
        Output: 가짜 커넥션
        """
        yield SimpleNamespace(execute=execute)

    return SimpleNamespace(url=SimpleNamespace(database=dbname), begin=begin), calls


def test_upsert_counts_and_binds(monkeypatch):
    monkeypatch.delenv("ASSET_FLOW_ENV", raising=False)
    recs = cpi.index_records(_parsed("2026-09", "2026-10", "2026-11"), "KR_CPI",
                             {date(2026, 9, 1), date(2026, 10, 1)}, date(2026, 12, 2))
    engine, calls = _fake_engine([None, (False,), (True,)])
    assert db.upsert_index_monthly(engine, recs) == {"inserted": 1, "updated": 1, "unchanged": 1}
    assert [p for _, p in calls] == [{k: r[k] for k in cpi.INDEX_MONTHLY_COLUMNS} for r in recs]


def test_upsert_sql_shape():
    sql = " ".join(str(db.INDEX_MONTHLY_UPSERT_SQL).split())
    assert ("INSERT INTO market.index_monthly AS t (standard_date, index_code, index_value, unit_name, announce_date, "
            "source)") in sql
    assert "ON CONFLICT (standard_date, index_code) DO UPDATE SET" in sql
    update_set = sql.split("DO UPDATE SET")[1].split("WHERE")[0]
    assert "announce_date" not in update_set                  # 처음 본 날 유지
    assert "update_datetime = now()" in update_set
    assert "IS DISTINCT FROM" in sql and "RETURNING (xmax = 0)" in sql


def test_upsert_empty_does_not_touch_db():
    engine, calls = _fake_engine([], dbname="asset")             # 가드보다 먼저 빈 입력 반환
    assert db.upsert_index_monthly(engine, []) == {"inserted": 0, "updated": 0, "unchanged": 0} and calls == []


def test_upsert_guarded(monkeypatch):
    monkeypatch.delenv("ASSET_FLOW_ENV", raising=False)
    engine, calls = _fake_engine([None], dbname="asset")
    with pytest.raises(RuntimeError, match="쓰기 차단"):
        db.upsert_index_monthly(engine, cpi.index_records(_parsed("2026-11"), "KR_CPI", set(), date(2026, 12, 2)))
    assert calls == []


# ── 클라이언트 (키는 URL 경로 — 로그·예외에 남지 않아야 함) ──
def test_client_builds_url(monkeypatch):
    seen = {}

    def fake(method, url, **kw):
        """
        Purpose: requests.request 대역 (인자 기록)
        Parameter:
            - method / url / kw: requests 인자
        Input: 없음
        Output: 고정 JSON 응답
        """
        seen.update(kw, method=method, url=url)
        return SimpleNamespace(json=lambda: _payload(_row("202611", "120.4")), raise_for_status=lambda: None)

    monkeypatch.setattr("asset_flow.clients.base_client.requests.request", fake)
    payload = EcosClient(KEY).get_series_payload(CPI, "202401", "202612")
    assert cpi.parse_series_payload(payload, CPI)[0]["standard_date"] == "2026-11-01"
    assert seen["url"] == f"{ECOS.URL}/{KEY}/json/kr/1/{ECOS.MAX_ROWS}/901Y009/M/202401/202612/0"
    assert seen["method"] == "GET" and seen["timeout"] == ECOS.TIMEOUT


def test_client_error_hides_key(monkeypatch, caplog):
    def fake(method, url, **kw):
        """
        Purpose: 키가 본문·메시지에 섞인 HTTP 500 응답 흉내
        Parameter:
            - method / url / kw: requests 인자
        Input: 없음
        Output: 없음 (HTTPError)
        """
        resp = SimpleNamespace(status_code=500, text=f"error for {url}")
        raise requests.exceptions.HTTPError(f"500 for url: {url}", response=resp)

    monkeypatch.setattr("asset_flow.clients.base_client.requests.request", fake)
    with pytest.raises(requests.exceptions.HTTPError) as e:
        EcosClient(KEY).get_series_payload(CPI, "202401", "202612")
    assert KEY not in str(e.value) and ECOS.KEY_PLACEHOLDER in str(e.value)
    assert KEY not in caplog.text and "status=500" in caplog.text


def test_client_requires_key():
    with pytest.raises(ValueError, match="비어"):
        EcosClient("")


# ── 설정 · secrets ──
def test_app_config_cpi(app):
    assert app.cpi_ingest.from_month == date(2024, 1, 1) and app.cpi_ingest.refresh_dashboard_views is False
    assert (app.tables.index_monthly.db_schema, app.tables.index_monthly.table_name) == ("market", "index_monthly")


def test_app_config_from_month_must_be_first_day(write_yaml):
    from asset_flow.app_config import load_app_config
    from conftest import APP_CONFIG

    bad = APP_CONFIG.read_text(encoding="utf-8").replace("from_month: 2024-01-01", "from_month: 2024-01-15")
    with pytest.raises(ValueError, match="from_month"):
        load_app_config(write_yaml(bad))


def test_secrets_cpi_credential(cfg, template_text, write_yaml):
    from asset_flow import secrets_config as sc

    assert cfg.services.cpi_credential == "ECOS" and cfg.credential("ECOS").app_secret is None
    assert cfg.used_by("ECOS") == ("cpi",)
    assert cfg.credential("ECOS").app_key in sc.secret_values(cfg)          # 로그 마스킹 대상
    bad = template_text.replace("cpi_credential: ECOS", "cpi_credential: DATA_GO_KR")
    with pytest.raises(sc.SecretsConfigError, match="ecos"):
        sc.load_secrets(write_yaml(bad), mask=False)
    # 키 자리 없는 기존 운영 파일도 그대로 통과 (선택 항목)
    old = template_text.replace("  cpi_credential: ECOS", "  # cpi 없음")
    assert sc.load_secrets(write_yaml(old), mask=False).services.cpi_credential is None


# ── DAG 구조 ──
def test_cpi_dag_structure():
    from test_finalize import _load_dag

    dag = _load_dag("market_ingest_cpi_monthly")
    t = dag.task_dict
    assert set(t) == {"plan_cpi_window", "fetch_cpi", "upsert_cpi", "check_cpi_freshness", "refresh_dashboard_views"}
    assert t["upsert_cpi"].upstream_task_ids == {"plan_cpi_window", "fetch_cpi"}
    assert t["check_cpi_freshness"].upstream_task_ids == {"upsert_cpi"}
    assert t["refresh_dashboard_views"].upstream_task_ids == {"upsert_cpi"}
    assert {o.name for o in t["upsert_cpi"].outlets} == {"market.index_monthly"}
    assert {i.name for i in t["fetch_cpi"].inlets} == {"source.ecos"}
    assert t["fetch_cpi"].retries == 3 and t["check_cpi_freshness"].retries == 0
    assert dag.max_active_runs == 1 and not dag.catchup


# ── 태스크 동작 (VA 권고: 인증키 무효 즉시 실패 · 기준연도 개편 알림) ──
def _dag_module():
    """
    Purpose: DAG 파일 모듈 (태스크 함수의 전역을 바꾸기 위해)
    Parameter: 없음
    Input: dags/market_ingest_cpi_monthly.py
    Output: 모듈 객체
    """
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "dags" / "market_ingest_cpi_monthly.py"
    spec = importlib.util.spec_from_file_location("_cpi_dag_mod", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _fake_secrets():
    """
    Purpose: load_secrets 대역 (ecos 키 1개)
    Parameter: 없음
    Input: 없음
    Output: services.cpi_credential · credential() 을 가진 객체
    """
    return SimpleNamespace(services=SimpleNamespace(cpi_credential="ECOS"),
                           credential=lambda _id: SimpleNamespace(app_key=KEY))


def test_fetch_bad_key_fails_without_retry(monkeypatch):
    from airflow.sdk.exceptions import AirflowFailException

    monkeypatch.setattr("asset_flow.secrets_config.load_secrets", _fake_secrets)
    monkeypatch.setattr(EcosClient, "get_series_payload",
                        lambda self, s, a, b: {"RESULT": {"CODE": "INFO-100", "MESSAGE": "인증키가 유효하지 않습니다."}})
    fetch = _dag_module().market_ingest_cpi_monthly().task_dict["fetch_cpi"]
    with pytest.raises(AirflowFailException, match="KR_CPI: ECOS 오류 INFO-100"):
        fetch.python_callable({"KR_CPI": {"start": "202401", "end": "202612"}})


def test_fetch_returns_rows_per_index_code(monkeypatch):
    monkeypatch.setattr("asset_flow.secrets_config.load_secrets", _fake_secrets)
    monkeypatch.setattr(EcosClient, "get_series_payload", lambda self, s, a, b: _payload(_row("202611", "120.4")))
    fetch = _dag_module().market_ingest_cpi_monthly().task_dict["fetch_cpi"]
    out = fetch.python_callable({"KR_CPI": {"start": "202401", "end": "202612"}})
    assert list(out) == ["KR_CPI"] and out["KR_CPI"][0]["standard_date"] == "2026-11-01"


@pytest.mark.parametrize("old_units,alerts", [(["2020=100"], 0), (["2015=100"], 1), ([], 0)])
def test_upsert_alerts_on_base_year_change(monkeypatch, old_units, alerts):
    import alerts as alert_mod

    mod = _dag_module()
    sent, marks = [], []
    monkeypatch.setattr(mod, "kst_run_end", lambda ctx: SimpleNamespace(date=lambda: date(2026, 12, 22)))
    monkeypatch.setattr(mod, "get_current_context", lambda: {})
    monkeypatch.setattr(mod, "mark", lambda asset, **kw: marks.append((asset.name, kw)))
    monkeypatch.setattr(alert_mod, "post_discord", lambda payload: sent.append(payload) or True)
    monkeypatch.setattr(db, "asset_engine", lambda: None)
    months = {date(2026, 10, 1)} if old_units else set()
    monkeypatch.setattr(db, "get_index_monthly_state", lambda e, c: {"months": months, "units": old_units})
    monkeypatch.setattr(db, "upsert_index_monthly",
                        lambda e, recs: {"inserted": 1, "updated": len(recs) - 1, "unchanged": 0})
    upsert = mod.market_ingest_cpi_monthly().task_dict["upsert_cpi"]
    res = upsert.python_callable({"KR_CPI": {"start": "202401", "end": "202612"}},
                                 {"KR_CPI": _parsed("2026-10", "2026-11")})
    assert res == {"inserted": 1, "updated": 1, "unchanged": 0, "latest": {"KR_CPI": "2026-11"}}
    assert len(sent) == alerts
    if alerts:
        assert "2015=100 → 2020=100" in sent[0]["embeds"][0]["description"]
    assert marks == [("market.index_monthly", {"data_date": "2026-11-01", "rows": 2, "data_from": "2024-01-01",
                                                "data_to": "2026-11-01", "index_codes": "KR_CPI",
                                                "latest_month": "2026-11", "inserted": 1, "updated": 1,
                                                "unchanged": 0})]
