"""KRX 금시세(KRX_GOLD, 원/g) 수집 → market.index_daily — 응답 해석 · 대표 종목 · 창 · 공표 규칙 · 클라이언트 오류 · 키 처리 · DAG (네트워크 없음).

고정 응답은 공식 Swagger(data.go.kr 15094805, getGoldPriceInfo_V3) 필드 + 금융위원회 API 공통 JSON 골격으로 만든 것
(2026-12-23 운영 키가 없어 실제 응답은 아직 못 봄 — 키 등록 후 1회 호출로 형식 재확인).
"""

from datetime import date, datetime
from types import SimpleNamespace

import pytest
import requests

from asset_flow import db_manager as db
from asset_flow.clients.krx_gold_client import DataGoKrFatalError, KrxGoldClient, gateway_error
from asset_flow.config.krx_gold import KRX_GOLD
from asset_flow.config.schemas import INDEX_COLUMNS
from asset_flow.pipeline import krx_gold

KEY = "GOLDKEY+abc/123=="
HOL = {date(2025, 10, 3), date(2025, 10, 6), date(2025, 10, 7), date(2025, 10, 8), date(2025, 10, 9),
       date(2025, 12, 25), date(2025, 12, 31)}


def _item(bas: str, name: str = "금 99.99_1Kg", clpr="185000", **over) -> dict:
    """
    Purpose: 금시세 item 1건 (숫자는 문자열 — 금융위원회 API 관례)
    Parameter:
        - bas: basDt YYYYMMDD
        - name: itmsNm
        - clpr: 종가
        - over: 바꿀 필드
    Input: 없음
    Output: item dict
    """
    r = {"basDt": bas, "srtnCd": "04020000", "isinCd": "KRD040200002", "itmsNm": name, "clpr": clpr,
         "vs": "-500", "fltRt": "-.27", "mkp": "185500", "hipr": "186000", "lopr": "184200",
         "trqu": "123456", "trPrc": "22800000000"}
    return r | over


def _payload(*items, total=None, code="00", single=False) -> dict:
    """
    Purpose: 정상(또는 resultCode 오류) 응답 본문
    Parameter:
        - items: item
        - total: totalCount (기본 item 수)
        - code: header.resultCode
        - single: True 면 item 을 dict 1건으로 (1건 응답 형식)
    Input: 없음
    Output: dict
    """
    item = items[0] if single else list(items)
    return {"response": {"header": {"resultCode": code, "resultMsg": "NORMAL SERVICE."},
                         "body": {"numOfRows": 1000, "pageNo": 1, "totalCount": len(items) if total is None else total,
                                  "items": {"item": item} if items else ""}}}


# ── 응답 해석 ──
def test_parse_list_single_and_empty():
    assert krx_gold.parse_page(_payload(_item("20251001"), _item("20251002"))) == (2, [_item("20251001"),
                                                                                       _item("20251002")])
    assert krx_gold.parse_page(_payload(_item("20251001"), single=True)) == (1, [_item("20251001")])
    assert krx_gold.parse_page(_payload()) == (0, [])


@pytest.mark.parametrize("payload,match", [
    (_payload(code="99"), "resultCode=99"),
    ({"foo": 1}, "response 없음"),
    ({"response": {"header": {"resultCode": "00"}, "body": {"totalCount": "x"}}}, "totalCount"),
])
def test_parse_errors_are_retryable(payload, match):
    with pytest.raises(RuntimeError, match=match) as e:
        krx_gold.parse_page(payload)
    assert not isinstance(e.value, DataGoKrFatalError)


def test_records_pick_main_item_only():
    items = [_item("20251002"), _item("20251002", name="미니금 99.99_100g", clpr="190000"),
             _item("20251001", clpr="184,500.00"), _item("20250930")]          # 창 밖 행은 버림
    recs = krx_gold.to_records(items, "2025-10-01", "2025-10-02")
    assert [r["standard_date"] for r in recs] == ["2025-10-01", "2025-10-02"]
    assert recs[0] == {"standard_date": "2025-10-01", "index_code": "KRX_GOLD", "market": "KR",
                       "opening_price": "185500", "highest_price": "186000", "lowest_price": "184200",
                       "closing_price": "184500", "source": "FSC_KRX_GOLD"}
    assert list(recs[0]) == INDEX_COLUMNS


@pytest.mark.parametrize("name", ["금 99.99_1Kg", "금 99.99_1kg", "금99.99_1KG", " 금 99.99 1Kg "])
def test_item_pattern_variants(name):
    assert KRX_GOLD.ITEM_PATTERN.match(name)


@pytest.mark.parametrize("name", ["미니금 99.99_100g", "금 99.99_100g", "금 99.99_10Kg"])
def test_item_pattern_rejects_others(name):
    assert not KRX_GOLD.ITEM_PATTERN.match(name)


def test_records_fail_when_main_item_missing_or_duplicated():
    with pytest.raises(RuntimeError, match=r"없음 \['2025-10-01'\].*미니금"):
        krx_gold.to_records([_item("20251001", name="미니금 99.99_100g")], "2025-10-01", "2025-10-01")
    with pytest.raises(RuntimeError, match=r"중복 \['2025-10-01'\]"):
        krx_gold.to_records([_item("20251001"), _item("20251001")], "2025-10-01", "2025-10-01")


def test_records_value_rules():
    rec = krx_gold.to_records([_item("20251001", mkp="0", hipr="", lopr=None)], "2025-10-01", "2025-10-01")[0]
    assert (rec["opening_price"], rec["highest_price"], rec["lowest_price"]) == (None, None, None)
    for bad in ("0", "", "abc"):
        with pytest.raises(RuntimeError, match="clpr"):
            krx_gold.to_records([_item("20251001", clpr=bad)], "2025-10-01", "2025-10-01")
    with pytest.raises(RuntimeError, match="basDt"):
        krx_gold.to_records([_item("2025-10-01")], "2025-10-01", "2025-10-01")


# ── 페이지 반복 ──
class _Pages:
    """get_page 대역 — 페이지별 고정 응답, 호출 인자 기록"""

    def __init__(self, pages):
        """
        Purpose: 페이지 응답 목록 보관
        Parameter:
            - pages: 페이지 순서대로의 응답 dict
        Input: 없음
        Output: 없음
        """
        self.pages, self.calls = pages, []

    def get_page(self, begin, end_exclusive, page_no):
        """
        Purpose: page_no 번째 응답 반환
        Parameter:
            - begin / end_exclusive: 기준일 구간
            - page_no: 페이지
        Input: 없음
        Output: 응답 dict
        """
        self.calls.append((begin, end_exclusive, page_no))
        return self.pages[page_no - 1]


def test_fetch_items_pages_and_end_exclusive():
    c = _Pages([_payload(_item("20251001"), total=3), _payload(_item("20251002"), _item("20251002", name="x"),
                                                               total=3)])
    assert len(krx_gold.fetch_items(c, "2025-10-01", "2025-10-31")) == 3
    assert c.calls == [("20251001", "20251101", 1), ("20251001", "20251101", 2)]   # endBasDt 는 '미만' → +1일


def test_fetch_items_short_is_error():
    with pytest.raises(RuntimeError, match="1/5"):
        krx_gold.fetch_items(_Pages([_payload(_item("20251001"), total=5), _payload(total=5)]), "2025-10-01",
                             "2025-10-02")


# ── 창 ──
@pytest.mark.parametrize("last,params,expected", [
    (None, {}, {"start": "2025-10-01", "end": "2026-12-22"}),                          # 신규 = from_date
    (date(2026, 12, 22), {}, {"start": "2026-12-16", "end": "2026-12-22"}),            # 최근 5거래일 재수집
    (date(2026, 11, 30), {}, {"start": "2026-12-01", "end": "2026-12-22"}),            # 빈 구간 우선
    (date(2026, 12, 22), {"start_date": "2025-10-01", "end_date": "2025-12-31"},
     {"start": "2025-10-01", "end": "2025-12-31"}),                                    # 수동 백필
    (date(2026, 12, 22), {"start_date": "2026-12-20", "end_date": "2027-01-10"},
     {"start": "2026-12-20", "end": "2026-12-22"}),                                    # end 는 T-1 상한
])
def test_plan_window(last, params, expected):
    assert krx_gold.plan_window(last, date(2026, 12, 23), {"KR": HOL}, date(2025, 10, 1), 5, params) == expected


def test_plan_window_empty_when_start_after_end():
    assert krx_gold.plan_window(None, date(2026, 12, 23), {"KR": HOL}, date(2025, 10, 1), 5,
                                {"start_date": "2026-12-23"}) is None


# ── 공표 규칙 (기준일 다음 영업일 publish_hour 이후) ──
@pytest.mark.parametrize("now,expected", [
    (datetime(2026, 12, 23, 13, 30), date(2026, 12, 22)),    # 수 13:30 → 화
    (datetime(2026, 12, 23, 10, 0), date(2026, 12, 21)),     # 수 10:00 → 월 (화요일분 아직)
    (datetime(2026, 12, 21, 13, 30), date(2026, 12, 18)),    # 월 13:30 → 금
    (datetime(2026, 12, 19, 13, 30), date(2026, 12, 17)),    # 토 → 목 (금요일분은 월 공개)
    (datetime(2025, 10, 10, 13, 30), date(2025, 10, 2)),     # 추석 연휴 뒤 금 → 연휴 앞 목
])
def test_published_until(now, expected):
    assert krx_gold.published_until(now, HOL, 13) == expected


def test_lag_trading_days():
    assert krx_gold.lag_trading_days(date(2026, 12, 22), date(2026, 12, 22), HOL) == 0
    assert krx_gold.lag_trading_days(date(2026, 12, 23), date(2026, 12, 22), HOL) == 0
    assert krx_gold.lag_trading_days(date(2026, 12, 18), date(2026, 12, 22), HOL) == 2   # 금 → 월·화
    assert krx_gold.lag_trading_days(date(2025, 10, 2), date(2025, 10, 10), HOL) == 1    # 연휴는 세지 않음
    assert krx_gold.lag_trading_days(None, date(2026, 12, 22), HOL) is None


# ── 클라이언트 (키는 쿼리스트링 — 로그·예외에 남지 않아야 함) ──
def _resp(status: int, text: str, payload=None):
    """
    Purpose: requests.Response 대역
    Parameter:
        - status: HTTP 상태
        - text: 본문
        - payload: json() 반환값 (None 이면 ValueError)
    Input: 없음
    Output: SimpleNamespace
    """
    def _json():
        """
        Purpose: json() 흉내
        Parameter: 없음
        Input: 없음
        Output: payload (없으면 ValueError)
        """
        if payload is None:
            raise ValueError("not json")
        return payload

    def _raise():
        """
        Purpose: raise_for_status() 흉내
        Parameter: 없음
        Input: 없음
        Output: 없음 (4xx·5xx 면 HTTPError)
        """
        if status >= 400:
            raise requests.exceptions.HTTPError(f"{status} for url: {KRX_GOLD.URL}?serviceKey={KEY}",
                                                response=r)

    r = SimpleNamespace(status_code=status, text=text, json=_json, raise_for_status=_raise)
    return r


GW_JSON = ('{"OpenAPI_ServiceResponse": {"cmmMsgHeader": {"errMsg": "%s", "returnAuthMsg": "x", '
           '"returnReasonCode": "%s"}}}')
GW_XML = ("<OpenAPI_ServiceResponse><cmmMsgHeader><errMsg>%s</errMsg><returnAuthMsg>x</returnAuthMsg>"
          "<returnReasonCode>%s</returnReasonCode></cmmMsgHeader></OpenAPI_ServiceResponse>")


def test_client_sends_params(monkeypatch):
    seen = {}

    def fake(method, url, **kw):
        """
        Purpose: requests.request 대역 (인자 기록)
        Parameter:
            - method / url / kw: requests 인자
        Input: 없음
        Output: 정상 응답
        """
        seen.update(kw, method=method, url=url)
        return _resp(200, "{}", _payload(_item("20251001")))

    monkeypatch.setattr("asset_flow.clients.base_client.requests.request", fake)
    out = KrxGoldClient(KEY).get_page("20251001", "20251002", 1)
    assert krx_gold.parse_page(out)[0] == 1
    assert seen["url"] == KRX_GOLD.URL and "?" not in seen["url"]
    assert seen["params"] == {"serviceKey": KEY, "resultType": "json", "numOfRows": KRX_GOLD.PAGE_ROWS, "pageNo": 1,
                              "beginBasDt": "20251001", "endBasDt": "20251002"}
    assert seen["timeout"] == KRX_GOLD.TIMEOUT


@pytest.mark.parametrize("status,body", [
    (401, GW_JSON % ("SERVICE_KEY_IS_NULL", "20")),                        # 2026-12-23 실제 확인 (키 없음)
    (403, GW_JSON % ("SERVICE_KEY_IS_NOT_REGISTERED_ERROR", "30")),        # 2026-12-23 실제 확인 (미등록 키)
    (200, GW_XML % ("SERVICE_ACCESS_DENIED_ERROR", "20")),                 # 활용신청 안 된 키 (200 + XML)
    (200, GW_XML % ("LIMITED_NUMBER_OF_SERVICE_REQUESTS_EXCEEDS_ERROR", "22")),
    (401, "Unauthorized"),                                                 # 본문 형식 모름 → 상태 코드로 판정
])
def test_client_key_errors_are_fatal(monkeypatch, caplog, status, body):
    monkeypatch.setattr("asset_flow.clients.base_client.requests.request",
                        lambda m, u, **kw: _resp(status, body + f" {KEY}"))
    with pytest.raises(DataGoKrFatalError, match="활용신청") as e:
        KrxGoldClient(KEY).get_page("20251001", "20251002", 1)
    assert KEY not in str(e.value) and KEY not in caplog.text


def test_client_other_errors_are_retryable(monkeypatch, caplog):
    monkeypatch.setattr("asset_flow.clients.base_client.requests.request",
                        lambda m, u, **kw: _resp(500, f"oops {KEY}"))
    with pytest.raises(requests.exceptions.HTTPError) as e:
        KrxGoldClient(KEY).get_page("20251001", "20251002", 1)
    assert KEY not in str(e.value) and KEY not in caplog.text and "status=500" in caplog.text
    monkeypatch.setattr("asset_flow.clients.base_client.requests.request",
                        lambda m, u, **kw: _resp(200, GW_XML % ("APPLICATION_ERROR", "1")))
    with pytest.raises(RuntimeError, match="APPLICATION_ERROR") as e2:
        KrxGoldClient(KEY).get_page("20251001", "20251002", 1)
    assert not isinstance(e2.value, DataGoKrFatalError)
    monkeypatch.setattr("asset_flow.clients.base_client.requests.request",
                        lambda m, u, **kw: _resp(200, f"<html>{KEY}</html>"))
    with pytest.raises(ValueError, match="JSON 아님") as e3:
        KrxGoldClient(KEY).get_page("20251001", "20251002", 1)
    assert KEY not in str(e3.value)


def test_gateway_error_parse():
    assert gateway_error(GW_JSON % ("SERVICE_KEY_IS_NULL", "20")) == ("20", "SERVICE_KEY_IS_NULL")
    assert gateway_error(GW_XML % ("SERVICE_ACCESS_DENIED_ERROR", "20")) == ("20", "SERVICE_ACCESS_DENIED_ERROR")
    assert gateway_error('{"response": {}}') is None


def test_client_requires_key():
    with pytest.raises(ValueError, match="비어"):
        KrxGoldClient("")


# ── 설정 · secrets ──
def test_app_config_krx_gold(app):
    g = app.krx_gold_ingest
    assert g.from_date == date(2025, 10, 1) and g.from_date < date(2025, 10, 13)   # 대시보드 데이터 시작 이전
    assert (g.refetch_trading_days, g.publish_hour, g.max_lag_trading_days) == (5, 13, 1)
    assert g.refresh_dashboard_views is False


def test_constants_fit_index_daily():
    # varchar(20)/(10) · CHECK (market IN KR, US) · source CHECK (migration 008)
    from pathlib import Path

    assert len(KRX_GOLD.INDEX_CODE) <= 20 and len(KRX_GOLD.SOURCE) <= 20 and KRX_GOLD.MARKET in ("KR", "US")
    sql = (Path(__file__).resolve().parents[1] / "db" / "migrations" / "008_index_daily_krx_gold.sql").read_text()
    assert f"'{KRX_GOLD.SOURCE}'" in sql and "'KIS_KR_INDEX', 'KIS_US_INDEX'" in sql


def test_secrets_krx_gold_credential(cfg, template_text, write_yaml):
    from asset_flow import secrets_config as sc

    assert cfg.services.krx_gold_credential == "DATA_GO_KR"
    assert "krx_gold" in cfg.used_by("DATA_GO_KR")
    bad = template_text.replace("krx_gold_credential: DATA_GO_KR", "krx_gold_credential: ECOS")
    with pytest.raises(sc.SecretsConfigError, match="krx_gold_credential"):
        sc.load_secrets(write_yaml(bad), mask=False)
    old = template_text.replace("  krx_gold_credential: DATA_GO_KR", "  # 금 없음")      # 기존 운영 파일 = 선택 항목
    assert sc.load_secrets(write_yaml(old), mask=False).services.krx_gold_credential is None


# ── DAG ──
def _dag_module():
    """
    Purpose: DAG 파일 모듈 (태스크 함수의 전역을 바꾸기 위해)
    Parameter: 없음
    Input: dags/market_ingest_krx_gold_daily.py
    Output: 모듈 객체
    """
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "dags" / "market_ingest_krx_gold_daily.py"
    spec = importlib.util.spec_from_file_location("_gold_dag_mod", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _tasks(mod=None):
    """
    Purpose: DAG 태스크 dict
    Parameter:
        - mod: _dag_module() 결과 (없으면 새로 로드)
    Input: DAG 파일
    Output: {task_id: 태스크}
    """
    return (mod or _dag_module()).market_ingest_krx_gold_daily().task_dict


def test_dag_structure():
    mod = _dag_module()
    dag = mod.market_ingest_krx_gold_daily()
    t = dag.task_dict
    assert set(t) == {"plan_gold_window", "fetch_gold_prices", "upload_gold_prices", "check_gold_freshness",
                      "refresh_dashboard_views"}
    assert t["upload_gold_prices"].upstream_task_ids == {"plan_gold_window", "fetch_gold_prices"}
    assert t["check_gold_freshness"].upstream_task_ids == {"plan_gold_window", "upload_gold_prices"}
    assert {o.name for o in t["upload_gold_prices"].outlets} == {"market.index_daily"}
    assert t["fetch_gold_prices"].retries == 3 and t["check_gold_freshness"].retries == 0
    assert dag.max_active_runs == 1 and not dag.catchup and dag.dag_id == "market_ingest_krx_gold_daily"
    assert dag.schedule is None and "KIS 가 막혔을 때" in dag.description      # 수동 예비 (정기 적재 = KIS gold_price)


def _secrets(cred="DATA_GO_KR"):
    """
    Purpose: load_secrets 대역
    Parameter:
        - cred: services.krx_gold_credential 값 (None = 미설정)
    Input: 없음
    Output: services · credential() 을 가진 객체
    """
    return lambda: SimpleNamespace(services=SimpleNamespace(krx_gold_credential=cred),
                                   credential=lambda _id: SimpleNamespace(app_key=KEY))


PLAN = {"window": {"start": "2025-10-01", "end": "2025-10-02"}, "holiday_from": "2025-08-22"}


def test_fetch_without_key_fails_without_retry(monkeypatch):
    from airflow.sdk.exceptions import AirflowFailException

    monkeypatch.setattr("asset_flow.secrets_config.load_secrets", _secrets(None))
    with pytest.raises(AirflowFailException, match="활용신청"):
        _tasks()["fetch_gold_prices"].python_callable(PLAN)


def test_fetch_gateway_key_error_fails_without_retry(monkeypatch):
    from airflow.sdk.exceptions import AirflowFailException

    monkeypatch.setattr("asset_flow.secrets_config.load_secrets", _secrets())
    monkeypatch.setattr("asset_flow.clients.base_client.requests.request",
                        lambda m, u, **kw: _resp(403, GW_JSON % ("SERVICE_KEY_IS_NOT_REGISTERED_ERROR", "30")))
    with pytest.raises(AirflowFailException, match="SERVICE_KEY_IS_NOT_REGISTERED_ERROR"):
        _tasks()["fetch_gold_prices"].python_callable(PLAN)


def test_fetch_returns_records(monkeypatch):
    monkeypatch.setattr("asset_flow.secrets_config.load_secrets", _secrets())
    monkeypatch.setattr(KrxGoldClient, "get_page", lambda self, b, e, p: _payload(
        _item("20251001"), _item("20251001", name="미니금 99.99_100g"), _item("20251002", clpr="186000")))
    out = _tasks()["fetch_gold_prices"].python_callable(PLAN)
    assert [(r["standard_date"], r["closing_price"]) for r in out] == [("2025-10-01", "185000"),
                                                                        ("2025-10-02", "186000")]
    assert _tasks()["fetch_gold_prices"].python_callable({"window": None, "holiday_from": "x"}) == []


def test_upload_upserts_and_marks(monkeypatch):
    mod = _dag_module()
    marks, sent = [], []
    monkeypatch.setattr(mod, "mark", lambda asset, **kw: marks.append((asset.name, kw)))
    monkeypatch.setattr(db, "asset_engine", lambda: None)
    monkeypatch.setattr(db, "upsert_index_prices", lambda e, recs: sent.append(recs) or len(recs))
    recs = krx_gold.to_records([_item("20251001"), _item("20251002")], "2025-10-01", "2025-10-02")
    assert _tasks(mod)["upload_gold_prices"].python_callable(PLAN, recs) == 2
    assert sent == [recs]
    assert marks == [("market.index_daily", {"data_date": "2025-10-02", "rows": 2, "data_from": "2025-10-01",
                                             "data_to": "2025-10-02", "index_code": "KRX_GOLD"})]


@pytest.mark.parametrize("latest,ok", [(date(2026, 12, 22), True), (date(2026, 12, 21), True),
                                       (date(2026, 12, 18), False), (None, False)])
def test_freshness(monkeypatch, latest, ok):
    import pendulum

    from conftest import APP_CONFIG

    mod = _dag_module()
    monkeypatch.setenv("ASSET_FLOW_CONFIG", str(APP_CONFIG))
    monkeypatch.setattr(mod, "kst_run_end", lambda ctx: pendulum.datetime(2026, 12, 23, 13, 30, tz="Asia/Seoul"))
    monkeypatch.setattr(mod, "get_current_context", lambda: {})
    monkeypatch.setattr(db, "asset_engine", lambda: None)
    monkeypatch.setattr(db, "get_holiday_sets", lambda e, s, t: {"KR": HOL, "US": set()})
    monkeypatch.setattr(db, "get_index_last_dates", lambda e: {"KOSPI": date(2026, 12, 22)} |
                        ({"KRX_GOLD": latest} if latest else {}))
    check = _tasks(mod)["check_gold_freshness"].python_callable
    if ok:
        check(PLAN, 0)
    else:
        with pytest.raises(RuntimeError, match="KRX_GOLD 지연"):
            check(PLAN, 0)
