"""
소비자물가지수(CPI) 수집 순수 로직 — market_ingest_cpi_monthly

- plan_window: 조회 월 구간 (기본 = 적재된 가장 이른 달·config from_month 중 이른 달 ~ 이번 달 → 매일 표 전체 재조회)
- parse_cpi_payload: ECOS StatisticSearch 응답 검증·해석 (통계표·항목·월 형식·값·단위·건수)
- cpi_records: 적재 레코드 (released_date = 새로 보인 최근 달만 오늘, 백필·최초 적재는 None)
- freshness_issues: 최신 공표월 지연·단위(기준연도) 혼재 점검
"""

from __future__ import annotations

import re
from datetime import date
from decimal import Decimal, InvalidOperation

from asset_flow.config.ecos import ECOS

CPI_COLUMNS = ("month", "index_value", "unit_name", "released_date", "source")


def month_start(d: date) -> date:
    """
    Purpose: 그 달 1일
    Parameter:
        - d: 날짜
    Input: 없음
    Output: date (day=1)
    """
    return d.replace(day=1)


def add_months(m: date, n: int) -> date:
    """
    Purpose: 달 더하기 (결과는 1일)
    Parameter:
        - m: 기준 날짜
        - n: 더할 달 수 (음수 가능)
    Input: 없음
    Output: date (day=1)
    """
    k = m.year * 12 + (m.month - 1) + n
    return date(k // 12, k % 12 + 1, 1)


def parse_month(text: str) -> date:
    """
    Purpose: Param 의 월 문자열 해석
    Parameter:
        - text: "YYYY-MM"
    Input: 없음
    Output: 그 달 1일 (형식이 틀리면 ValueError)
    """
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", text):
        raise ValueError(f"월은 YYYY-MM 형식이어야 함: {text!r}")
    return date(int(text[:4]), int(text[5:]), 1)


def plan_window(base: date, from_month: date, db_min: date | None, params: dict) -> dict:
    """
    Purpose: ECOS 조회 월 구간
    Parameter:
        - base: run 의 KST 날짜
        - from_month: config cpi_ingest.from_month (첫 적재 시작 달)
        - db_min: 적재된 가장 이른 달 (없으면 None)
        - params: DAG Param (start_month·end_month, "YYYY-MM" 또는 "")
    Input: 없음
    Output: {"start": "YYYYMM", "end": "YYYYMM"}. 기본 = min(from_month, db_min) ~ 이번 달 — 월 지수는 수십 행이라
            매일 표 전체를 다시 받아 정정·기준연도 개편을 함께 흡수. 시작 > 끝이면 ValueError
    """
    start = parse_month(params["start_month"]) if params.get("start_month") else min(
        month_start(from_month), db_min or month_start(from_month))
    end = parse_month(params["end_month"]) if params.get("end_month") else month_start(base)
    if start > end:
        raise ValueError(f"start_month {start:%Y-%m} 가 end_month {end:%Y-%m} 보다 늦음")
    return {"start": f"{start:%Y%m}", "end": f"{end:%Y%m}"}


def parse_cpi_payload(payload: dict) -> list[dict]:
    """
    Purpose: ECOS StatisticSearch 응답 → 월별 지수 (검증 포함)
    Parameter:
        - payload: EcosClient.get_cpi_payload 결과
    Input: config ECOS (통계표·항목 코드)
    Output: [{"month": "YYYY-MM-01", "index_value": "120.43", "unit_name": "2020=100"}] 월 오름차순.
            RESULT INFO-200(데이터 없음) → []. 그 밖의 RESULT(인증키 오류 INFO-100 등) · 형식 이상 ·
            list_total_count 와 행 수 불일치(잘림) · 다른 통계표/항목 · 값 없음·0 이하 · 같은 달 중복 · 단위 혼재 → RuntimeError
    """
    if "RESULT" in payload:
        res = payload["RESULT"] or {}
        if res.get("CODE") == ECOS.NO_DATA_CODE:
            return []
        raise RuntimeError(f"ECOS 오류 {res.get('CODE')}: {res.get('MESSAGE')}")
    body = payload.get("StatisticSearch")
    if not isinstance(body, dict) or not isinstance(body.get("row"), list):
        raise RuntimeError(f"ECOS 응답 형식 이상: 키 {sorted(payload)}")
    rows = body["row"]
    if int(body.get("list_total_count", -1)) != len(rows):
        raise RuntimeError(f"ECOS 응답 잘림: list_total_count={body.get('list_total_count')} 행={len(rows)}")
    out: dict[str, dict] = {}
    for r in rows:
        if (r.get("STAT_CODE"), r.get("ITEM_CODE1")) != (ECOS.STAT_CODE, ECOS.ITEM_CODE):
            raise RuntimeError(f"다른 통계 행: {r.get('STAT_CODE')}/{r.get('ITEM_CODE1')}")
        t = str(r.get("TIME") or "")
        if not re.fullmatch(r"\d{4}(0[1-9]|1[0-2])", t):
            raise RuntimeError(f"월 형식 이상 TIME={t!r}")
        try:
            value = Decimal(str(r.get("DATA_VALUE")).replace(",", ""))
        except InvalidOperation:
            raise RuntimeError(f"{t} 값 이상 DATA_VALUE={r.get('DATA_VALUE')!r}") from None
        if not value.is_finite() or value <= 0:
            raise RuntimeError(f"{t} 값 이상 DATA_VALUE={r.get('DATA_VALUE')!r}")
        month = f"{t[:4]}-{t[4:]}-01"
        if month in out:
            raise RuntimeError(f"같은 달 중복 {t}")
        out[month] = {"month": month, "index_value": str(value), "unit_name": str(r.get("UNIT_NAME") or "")}
    if len(units := {v["unit_name"] for v in out.values()}) > 1:
        raise RuntimeError(f"한 응답에 단위 혼재 {sorted(units)}")
    return [out[k] for k in sorted(out)]


def cpi_records(rows: list[dict], known_months: set[date], base: date) -> list[dict]:
    """
    Purpose: 적재 레코드 (source·released_date 부여)
    Parameter:
        - rows: parse_cpi_payload 결과
        - known_months: 이미 적재된 달
        - base: run 의 KST 날짜
    Input: config ECOS.SOURCE
    Output: CPI_COLUMNS 레코드. released_date = base 는 '처음 보인 달 · 표가 비어 있지 않음 · 전월 이후 달'일 때만
            (매일 확인하므로 공표일 당일~다음 날), 나머지(최초 적재·백필·옛 달)는 None. 기존 행의 값은 upsert 가 보존
    """
    recent = add_months(month_start(base), -1)
    out = []
    for r in rows:
        m = date.fromisoformat(r["month"])
        fresh = bool(known_months) and m not in known_months and m >= recent
        out.append({**r, "released_date": base.isoformat() if fresh else None, "source": ECOS.SOURCE})
    return out


def expected_latest_month(base: date, stale_after_day: int) -> date:
    """
    Purpose: base 날짜에 공표돼 있어야 하는 가장 최근 달
    Parameter:
        - base: run 의 KST 날짜
        - stale_after_day: 이 날짜(일)가 지나면 전월 지수가 있어야 함 (통계청 공표 = 보통 월초 첫 주)
    Input: 없음
    Output: 그 달 1일 (base.day > stale_after_day → 전월, 아니면 전전월)
    """
    return add_months(month_start(base), -1 if base.day > stale_after_day else -2)


def freshness_issues(latest: date | None, units: list[str], base: date, stale_after_day: int) -> list[str]:
    """
    Purpose: 적재 후 점검 — 공표 지연·단위(기준연도) 혼재
    Parameter:
        - latest: 표의 최신 달 (없으면 None)
        - units: 표에 있는 unit_name 종류
        - base: run 의 KST 날짜
        - stale_after_day: expected_latest_month 참고
    Input: 없음
    Output: 문제 문장 리스트 (없으면 [])
    """
    issues = []
    expected = expected_latest_month(base, stale_after_day)
    if latest is None:
        issues.append("market.cpi_monthly 가 비어 있음")
    elif latest < expected:
        issues.append(f"최신 공표월 {latest:%Y-%m} < 기대 {expected:%Y-%m} — ECOS 반영 지연 또는 수집 실패")
    if len(units) > 1:
        issues.append(f"단위 혼재 {sorted(units)} — 기준연도 개편 후 일부 달만 다시 받음. "
                      f"start_month 를 가장 이른 달로 수동 실행")
    return issues
