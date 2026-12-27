"""KRX 금(KRX_GOLD) KIS 수집 — market_ingest_reference_daily gold_price 그룹: 창 · 0행/누락 실패 · source · 지수와 격리 (네트워크·DB 없음)."""

import importlib.util
import json
import re
from datetime import date
from pathlib import Path

import pendulum
import pytest

from asset_flow import db_manager as db
from asset_flow.config.kis import KIS
from asset_flow.config.schemas import INDEX_COLUMNS
from asset_flow.pipeline import reference_data as rd

ROOT = Path(__file__).resolve().parents[1]
HOL = {"KR": {date(2026, 12, 25)}, "US": set()}           # 성탄절
WINDOW = {"index_code": "KRX_GOLD", "market": "KR", "start": "2026-12-18", "end": "2026-12-25"}


def _row(day: str, close: str = "186000", **over) -> dict:
    """
    Purpose: FHKST03010100 output2 행 1건 (문자열 숫자)
    Parameter:
        - day: YYYYMMDD
        - close: 종가
        - over: 바꿀 필드
    Input: 없음
    Output: dict
    """
    return {"stck_bsop_date": day, "stck_oprc": "185500", "stck_hgpr": "187000", "stck_lwpr": "185000",
            "stck_clpr": close, "acml_vol": "123456", "flng_cls_code": "00"} | over


class Kis:
    """가짜 KIS — 금은 rows, 지수는 늘 창 끝 거래일(12/24) 행을 준다."""

    def __init__(self, rows: list[dict]):
        """
        Purpose: 금 응답 지정
        Parameter:
            - rows: get_domestic_daily_price 결과
        Input: 없음
        Output: 없음
        """
        self.rows, self.calls = rows, []

    def get_domestic_daily_price(self, code: str, start: str, end: str) -> list[dict]:
        """
        Purpose: 금 일봉 대역 (호출 인자 기록)
        Parameter:
            - code: 종목코드
            - start: 시작 YYYYMMDD
            - end: 끝 YYYYMMDD
        Input: 없음
        Output: 원시 행
        """
        self.calls.append((code, start, end))
        return self.rows

    def get_chart_history(self, name: str, code: str, start: str, end: str) -> list[dict]:
        """
        Purpose: 지수 이력 대역
        Parameter:
            - name: KIS 키
            - code: 지수 코드
            - start: 시작 YYYYMMDD
            - end: 끝 YYYYMMDD
        Input: 없음
        Output: 원시 행 1건
        """
        return [{"stck_bsop_date": d, "bstp_nmix_prpr": "10", "ovrs_nmix_prpr": "10"} for d in ("20261224", "20261225")]


def _plan(last=None, params=None, base=date(2026, 12, 26)) -> list[dict]:
    """
    Purpose: 금 창 계산 도우미
    Parameter:
        - last: 적재된 마지막 날짜
        - params: DAG Param
        - base: 실행일 T
    Input: 없음
    Output: 창 리스트
    """
    return rd.plan_index_windows({"KRX_GOLD": last} if last else {}, base, HOL, date(2025, 10, 1), 5, params or {},
                                 indexes=KIS.GOLD_CODES)


# ── 창 ──
def test_window_same_rule_as_kr_index():
    assert _plan() == [{"index_code": "KRX_GOLD", "market": "KR", "start": "2025-10-01", "end": "2026-12-25"}]
    # 최근 5거래일 = 12/18·21·22·23·24 (12/25 휴장), 끝 = T-1
    assert [(w["start"], w["end"]) for w in _plan(date(2026, 12, 24))] == [("2026-12-18", "2026-12-25")]
    # 오래 비었으면 마지막+1 부터
    assert _plan(date(2026, 11, 2))[0]["start"] == "2026-11-03"
    kospi = rd.plan_index_windows({"KOSPI": date(2026, 12, 24)}, date(2026, 12, 26), HOL, date(2025, 10, 1), 5, {})[0]
    assert (kospi["start"], kospi["end"]) == ("2026-12-18", "2026-12-25")


def test_window_params_capped_at_t_minus_1():
    w = _plan(date(2026, 12, 24), {"start_date": "2025-10-01", "end_date": "2030-01-01"})
    assert [(x["start"], x["end"]) for x in w] == [("2025-10-01", "2026-12-25")]


# ── 수집 ──
def test_collect_records_source_and_no_intraday():
    kis = Kis([_row("20261226", "999999"), _row("20261224"), _row("20261223", "185900", stck_oprc="0")])
    recs = rd.collect_gold_prices(kis, [WINDOW], HOL)
    assert kis.calls == [("M04020000", "20261218", "20261225")]
    assert [r["standard_date"] for r in recs] == ["2026-12-23", "2026-12-24"]          # T(12/26) 장중 행 없음
    assert all(list(r) == INDEX_COLUMNS for r in recs)
    last = recs[-1]
    assert (last["index_code"], last["market"], last["source"]) == ("KRX_GOLD", "KR", "KIS_KRX_GOLD")
    assert [last[c] for c in INDEX_COLUMNS[3:7]] == [185500, 187000, 185000, 186000]
    assert recs[0]["opening_price"] is None                                             # 0 = 값 없음 (NULL)


@pytest.mark.parametrize("over,empty", [
    ({"stck_oprc": "0", "stck_hgpr": "0", "stck_lwpr": "0"}, {"opening_price", "highest_price", "lowest_price"}),
    ({"stck_oprc": ""}, {"opening_price"}),
    ({}, set()),
])
def test_gold_zero_ohl_is_json_serializable(over, empty):
    # XCom 은 NaN 을 거부한다 (allow_nan=False) — 시·고·저 0 인 날 하나 때문에 전체 적재가 실패하면 안 됨
    from airflow.sdk.serde import serialize

    recs = rd.collect_gold_prices(Kis([_row("20261224", **over), _row("20261223")]), [WINDOW], HOL)
    assert json.loads(json.dumps(serialize(recs), allow_nan=False)) == recs
    assert {k for k, v in recs[-1].items() if v is None} == empty and recs[-1]["closing_price"] == 186000


def test_index_zero_ohl_is_json_serializable():
    from airflow.sdk.serde import serialize

    windows = [{"index_code": c, "market": m, "start": "2026-12-18", "end": "2026-12-25"}
               for c, (m, *_) in KIS.MARKET_INDEXES.items()]
    recs = rd.collect_index_prices(Kis([]), windows, HOL)           # 대역 응답에 시·고·저가 없음
    assert {r["index_code"] for r in recs} == set(KIS.MARKET_INDEXES)
    assert json.loads(json.dumps(serialize(recs), allow_nan=False)) == recs
    assert all(r["opening_price"] is None and r["closing_price"] == 10 for r in recs)


@pytest.mark.parametrize("rows", [[], [_row("20261223")], [_row("20261224", "0")]])
def test_collect_fails_without_last_trading_day(rows):
    with pytest.raises(RuntimeError, match=r"KRX_GOLD 2026-12-24.*막힘"):
        rd.collect_gold_prices(Kis(rows), [WINDOW], HOL)


def test_collect_holiday_only_window_is_ok():
    assert rd.collect_gold_prices(Kis([]), [WINDOW | {"start": "2026-12-25"}], HOL) == []


# ── 상수 · 마이그레이션 · upsert ──
def test_constants_and_migration():
    assert KIS.GOLD_CODES == {"KRX_GOLD": ("KR", "M04020000", "domestic_daily_price", "KIS_KRX_GOLD")}
    assert not set(KIS.GOLD_CODES) & set(KIS.MARKET_INDEXES)          # 지수 창·수집에 섞이지 않음
    gold_source = KIS.GOLD_CODES["KRX_GOLD"].source
    assert len(gold_source) <= 20 and gold_source == "KIS_KRX_GOLD"
    sql = (ROOT / "db" / "migrations" / "009_index_daily_kis_krx_gold.sql").read_text(encoding="utf-8")
    allowed = set(re.findall(r"'(\w+)'", re.search(r"CHECK \(source IN \((.*?)\)\)", sql).group(1)))
    index_sources = {t.source for t in KIS.MARKET_INDEXES.values()}
    assert allowed == {*index_sources, "FSC_KRX_GOLD", gold_source}                    # FSC = 옛 공공데이터포털 행


def test_gold_config(app):
    g = app.reference_ingest.gold_price
    assert g.from_date == date(2025, 10, 1) and g.from_date < date(2025, 10, 13)   # 대시보드 데이터 시작 이전
    assert g.refetch_trading_days == 5 and g.refresh_dashboard_views is False


def test_old_gold_config_key_rejected(write_yaml):
    # 옛 최상위 krx_gold_ingest 는 거부 (yaml·모델은 같은 커밋으로 배포)
    from asset_flow.app_config import load_app_config
    from conftest import APP_CONFIG

    old = APP_CONFIG.read_text(encoding="utf-8") + (
        "\nkrx_gold_ingest: {from_date: 2025-10-01, refetch_trading_days: 5, refresh_dashboard_views: false}\n")
    with pytest.raises(ValueError, match="krx_gold_ingest"):
        load_app_config(write_yaml(old))


def test_upsert_updates_source(monkeypatch):
    # FSC 행을 같은 값의 KIS 로 재수집해도 source 가 바뀌어야 함
    sent = []

    class Conn:
        def __enter__(self):
            """
            Purpose: 트랜잭션 대역 진입
            Parameter: 없음
            Input: 없음
            Output: self
            """
            return self

        def __exit__(self, *a):
            """
            Purpose: 트랜잭션 대역 종료
            Parameter:
                - a: 예외 정보
            Input: 없음
            Output: None
            """

        def execute(self, sql, params):
            """
            Purpose: SQL 기록
            Parameter:
                - sql: text()
                - params: 레코드
            Input: 없음
            Output: 없음
            """
            sent.append(" ".join(str(sql).split()))

    monkeypatch.setattr(db, "ensure_writable", lambda e: None)
    engine = type("E", (), {"begin": lambda self: Conn()})()
    assert db.upsert_index_prices(engine, rd.collect_gold_prices(Kis([_row("20261224")]), [WINDOW], HOL)) == 1
    update, where = sent[0].split("DO UPDATE SET")[1].split(" WHERE ")
    assert "source = EXCLUDED.source" in update and "t.source" in where and "EXCLUDED.source" in where


# ── DAG: 지수와 격리 ──
@pytest.fixture
def ref(monkeypatch):
    """
    Purpose: 기준 데이터 DAG 모듈 + 가짜 DB·컨텍스트 (T = 2026-12-26 06:55)
    Parameter:
        - monkeypatch: pytest monkeypatch
    Input: dags/market_ingest_reference_daily.py
    Output: (모듈, params dict)
    """
    from conftest import APP_CONFIG

    spec = importlib.util.spec_from_file_location("_ref_dag_mod", ROOT / "dags" / "market_ingest_reference_daily.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    params = {"groups": list(mod.GROUPS), "start_date": "", "end_date": ""}
    monkeypatch.setenv("ASSET_FLOW_CONFIG", str(APP_CONFIG))
    monkeypatch.setattr(mod, "get_current_context", lambda: {"params": params})
    monkeypatch.setattr(mod, "kst_run_end", lambda ctx: pendulum.datetime(2026, 12, 26, 6, 55, tz="Asia/Seoul"))
    monkeypatch.setattr(db, "asset_engine", lambda: None)
    monkeypatch.setattr(db, "get_holiday_sets", lambda e, s, t: HOL)
    monkeypatch.setattr(db, "get_index_last_dates",
                        lambda e: dict.fromkeys([*KIS.MARKET_INDEXES, "KRX_GOLD"], date(2026, 12, 24)))
    return mod, params


def test_blocked_gold_code_does_not_touch_index(ref, monkeypatch):
    mod, _ = ref
    kis = Kis([])                                          # 금 코드가 막힘 = 0행
    monkeypatch.setattr("asset_flow.secrets_config.load_secrets", lambda: type("C", (), {
        "services": type("S", (), {"exchange_rate_credential": "K"}), "credential": lambda s, i: type("R", (), {"id": i})})())
    monkeypatch.setattr("asset_flow.secrets_config.kis_client_config", lambda c: {})
    monkeypatch.setattr("asset_flow.tokens.TokenManager", lambda cfg: type("T", (), {"token_for": lambda s, i: "t"})())
    monkeypatch.setattr("asset_flow.clients.kis_client.KISApiClient", lambda tok, cfg: kis)
    t = mod.market_ingest_reference_daily().task_dict
    index_plan = t["market_index.plan_index_windows"].python_callable()
    gold_plan = t["gold_price.plan_gold_window"].python_callable()
    assert {w["index_code"] for w in index_plan["windows"]} == set(KIS.MARKET_INDEXES)
    assert [w["index_code"] for w in gold_plan["windows"]] == ["KRX_GOLD"]
    assert {r["index_code"] for r in t["market_index.collect_index_prices"].python_callable(index_plan)} \
        == set(KIS.MARKET_INDEXES)
    with pytest.raises(RuntimeError, match="KRX_GOLD"):
        t["gold_price.collect_gold_prices"].python_callable(gold_plan)
    assert t["gold_price.collect_gold_prices"].retries == 3


def test_gold_group_selection(ref):
    from airflow.sdk.exceptions import AirflowSkipException

    mod, params = ref
    t = mod.market_ingest_reference_daily().task_dict
    assert "gold_price" in mod.KIS_GROUPS and "gold_price" in mod.GROUPS
    params |= {"groups": ["gold_price"], "start_date": "2025-10-01"}
    assert t["gold_price.plan_gold_window"].python_callable()["windows"][0]["start"] == "2025-10-01"
    with pytest.raises(AirflowSkipException):
        t["market_index.plan_index_windows"].python_callable()
    params["groups"] = ["market_index", "gold_price"]
    with pytest.raises(ValueError, match="그룹 하나만"):
        t["gold_price.plan_gold_window"].python_callable()


def test_gold_upload_marks(ref, monkeypatch):
    mod, _ = ref
    marks = []
    monkeypatch.setattr(mod, "mark", lambda asset, **kw: marks.append((asset.name, kw)))
    monkeypatch.setattr(db, "upsert_index_prices", lambda e, recs: len(recs))
    upload = mod.market_ingest_reference_daily().task_dict["gold_price.upload_gold_prices"].python_callable
    assert upload({"windows": [WINDOW], "holiday_from": "x"}, [{}, {}]) == 2
    assert marks == [("market.index_daily", {"data_date": "2026-12-25", "rows": 2, "data_from": "2026-12-18",
                                             "data_to": "2026-12-25", "index_code": "KRX_GOLD"})]
