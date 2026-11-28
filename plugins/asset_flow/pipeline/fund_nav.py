"""
펀드 기준가 수집 (market_ingest_reference_daily fund_price 그룹 본체) — FnGuide(fundguide.net) 단일 소스

- nav_for_date: FnGuide 기준일 이력 → 기준일 값 (T-1 이하 최신 기준가 = 주말·휴일 이월, 지연이면 None)
- fetch_all: 조회 병렬 실행 (응답 지연이 생겨도 펀드 수만큼 늘지 않게)
- collect_fund_prices: 코드별 FnGuide 조회(병렬) → 기준일 레코드 (값 없는 코드는 빠짐 → check_fund_coverage 알림)
- missing_dates / gap_records: 최근 1년 빈 날짜 보충 (fill_nav_gaps 본체, 매일 경로와 같은 nav_for_date 규칙)
- date_runs / gap_embed: 보충 알림 (흩어진 빈 날은 연속 구간별 재계산 안내)
"""

from __future__ import annotations

import datetime as dt
import logging
from concurrent.futures import ThreadPoolExecutor

from asset_flow.config.fnguide import FNGUIDE

log = logging.getLogger(__name__)

LOOKBACK_DAYS = 20          # 조회 창 — 추석·설 연휴(최장 10일)에도 직전 기준가가 창 안에 있게
GAP_WINDOW_DAYS = 365       # 빈 날짜 보충 탐색 범위 (T-1 기준 과거 1년)
MAX_ALERT_RUNS = 5          # 보충 알림에 나열할 재계산 구간 수 (나머지는 "외 n구간")


def expected_nav_date(standard_date: dt.date, holidays: set[dt.date]) -> dt.date:
    """
    Purpose: 기준일에 쓸 기준가가 최소한 이 날짜 것이어야 함 (기준일 이하 마지막 영업일)
    Parameter:
        - standard_date: 기준일 T-1
        - holidays: KR 평일 휴장일
    Input: 없음
    Output: 기준일 이하 마지막 평일·비휴장일 (KRX 휴장인 12/31 은 펀드 기준가가 있어도 그 전 영업일)
    """
    d = standard_date
    while d.weekday() >= 5 or d in holidays:
        d -= dt.timedelta(days=1)
    return d


def nav_for_date(rows: list[dict], standard_date: dt.date, holidays: set[dt.date]) -> tuple[float, dt.date] | None:
    """
    Purpose: 기준일 값 = 기준일 이하 최신 FnGuide 기준가 (주말·휴일은 직전 기준가 이월)
    Parameter:
        - rows: get_fund_nav_history 결과 [{"standard_date": YYYYMMDD, "standard_price": str}]
        - standard_date: 기준일 T-1
        - holidays: KR 평일 휴장일 (지연 판정용)
    Input: 없음
    Output: (기준가, 기준가 날짜) 또는 None (기준일 이하 행 없음 · 마지막 영업일보다 오래됨 = 공시 지연)
    """
    navs = sorted((dt.datetime.strptime(r["standard_date"], "%Y%m%d").date(), float(r["standard_price"]))
                  for r in rows if r.get("standard_date") and r.get("standard_price"))
    past = [(d, p) for d, p in navs if d <= standard_date and p > 0]
    if not past:
        return None
    nav_date, price = past[-1]
    if nav_date < expected_nav_date(standard_date, holidays):
        return None
    return price, nav_date


def fetch_all(fetch, keys: list, workers: int = FNGUIDE.MAX_WORKERS) -> dict:
    """
    Purpose: 조회 함수를 키마다 병렬 실행
    Parameter:
        - fetch: key → 결과 함수
        - keys: 조회 키 리스트 (hashable, 중복 없음)
        - workers: 동시 요청 상한
    Input: 외부 API (fetch 가 호출)
    Output: {key: 결과 또는 발생한 Exception} — 예외는 호출자가 키 단위로 처리
    """
    def run(key):
        """
        Purpose: 키 1개 조회 (예외를 값으로 돌려 다른 키에 영향 없게)
        Parameter:
            - key: 조회 키
        Input: fetch
        Output: 결과 또는 Exception
        """
        try:
            return fetch(key)
        except Exception as e:                    # noqa: BLE001 — 키 단위 격리, 호출자에게 그대로 넘김
            return e

    if not keys:
        return {}
    pool = ThreadPoolExecutor(max_workers=max(1, min(workers, len(keys))))
    try:
        futures = [pool.submit(run, k) for k in keys]
        return {k: f.result() for k, f in zip(keys, futures)}
    finally:                                      # 태스크 중단(BaseException) 시 대기 중 요청은 버림
        pool.shutdown(wait=False, cancel_futures=True)


def collect_fund_prices(codes: list[str], standard_date: str, names: dict[str, str], holidays: set[dt.date],
                        client) -> tuple[list[dict], dict[str, str]]:
    """
    Purpose: 기준일 펀드 기준가 레코드 수집 (FnGuide)
    Parameter:
        - codes: 대상 펀드 표준코드
        - standard_date: 기준일 YYYY-MM-DD
        - names: {코드: 펀드명} (DB 기존 이름, 없으면 코드)
        - holidays: KR 평일 휴장일
        - client: get_fund_nav_history 를 가진 클라이언트
    Input: FnGuide
    Output: (fund_price_daily 레코드, {코드: 출처 "FnGuide <기준가 날짜>" | "missing: 사유"}) — 값 없는 코드는 레코드에 없음
    """
    std = dt.date.fromisoformat(standard_date)
    start = (std - dt.timedelta(days=LOOKBACK_DAYS)).strftime("%Y%m%d")
    records, source = [], {}
    fetched = fetch_all(lambda c: client.get_fund_nav_history(c, start, std.strftime("%Y%m%d")), codes)
    for code in codes:
        try:
            if isinstance(fetched[code], Exception):
                raise fetched[code]
            hit = nav_for_date(fetched[code], std, holidays)
        except Exception as e:                    # noqa: BLE001 — 코드 단위 격리, 누락은 check_fund_coverage 가 알림
            log.warning("[FnGuide] %s 조회 실패: %s", code, type(e).__name__)
            hit = None
        if hit is None:
            source[code] = "missing: FnGuide 값 없음·지연"
            continue
        price, nav_date = hit
        records.append({"standard_date": standard_date, "product_code": code,
                        "product_name": names.get(code) or code, "standard_price": price})
        source[code] = f"FnGuide {nav_date}"
    return records, source


def missing_dates(loaded: set[dt.date], start: dt.date, end: dt.date) -> list[dt.date]:
    """
    Purpose: 적재 안 된 달력일 (주말·휴일 포함 — 매일 경로가 이월 행을 만들므로 모든 날에 행이 있어야 함)
    Parameter:
        - loaded: 이 펀드의 적재일
        - start: 탐색 시작일 (포함)
        - end: 탐색 종료일 (포함)
    Input: 없음
    Output: 빈 날짜 오름차순
    """
    days = (start + dt.timedelta(days=i) for i in range((end - start).days + 1))
    return [d for d in days if d not in loaded]


def gap_records(rows: list[dict], gaps: list[dt.date], code: str, name: str,
                holidays: set[dt.date]) -> tuple[list[dict], list[dt.date]]:
    """
    Purpose: 빈 날짜별 기준가 레코드 (매일 경로와 같은 nav_for_date 규칙 — 주말·휴일은 직전 기준가 이월)
    Parameter:
        - rows: FnGuide 이력 (가장 이른 빈 날짜 - LOOKBACK_DAYS 부터 — 이월할 직전 기준가 포함)
        - gaps: missing_dates 결과
        - code: 펀드 표준코드
        - name: 표시명
        - holidays: KR 평일 휴장일
    Input: 없음
    Output: (fund_price_daily 레코드, 못 채운 날짜). FnGuide 첫 행(설정일 또는 조회 시작) 이전 날짜는 둘 다에서 제외
    """
    dates = [r["standard_date"] for r in rows if r.get("standard_date")]
    if not dates:
        return [], []
    first = dt.datetime.strptime(min(dates), "%Y%m%d").date()
    records, unfilled = [], []
    for d in gaps:
        if d < first:
            continue
        hit = nav_for_date(rows, d, holidays)
        if hit is None:
            unfilled.append(d)
            continue
        records.append({"standard_date": d.isoformat(), "product_code": code,
                        "product_name": name, "standard_price": hit[0]})
    return records, unfilled


def date_runs(dates: list[str]) -> list[tuple[str, str, int]]:
    """
    Purpose: 날짜들을 연속 달력일 구간으로 묶음
    Parameter:
        - dates: YYYY-MM-DD 리스트 (순서·중복 무관)
    Input: 없음
    Output: [(시작, 끝, 일수)] 시작일 오름차순
    """
    runs: list[list] = []
    for d in sorted({dt.date.fromisoformat(x) for x in dates}):
        if runs and d - runs[-1][1] == dt.timedelta(days=1):
            runs[-1][1] = d
        else:
            runs.append([d, d])
    return [(a.isoformat(), b.isoformat(), (b - a).days + 1) for a, b in runs]


def gap_embed(filled: dict[str, list[str]], unfilled: dict[str, list[str]]) -> dict | None:
    """
    Purpose: 빈 날짜 보충 알림 embed (보충이 있을 때만 — 못 채운 날만 있으면 로그만, 매일 같은 경고 반복 방지)
    Parameter:
        - filled: {코드: 보충한 날짜 YYYY-MM-DD 오름차순}
        - unfilled: {코드: FnGuide 에 값이 없어 못 채운 날짜}
    Input: 없음
    Output: Discord embed 또는 None (보충 0건). 재계산 안내 = 전 코드 보충일의 연속 구간 (최근 MAX_ALERT_RUNS 개 + 외 n구간)
    """
    if not filled:
        return None
    fields = [{"name": code, "value": f"{d[0]} ~ {d[-1]} · {len(d)}일 보충", "inline": False}
              for code, d in filled.items()]
    fields += [{"name": f"⚠ {code} 못 채움", "value": ", ".join(d[:10]) + (" …" if len(d) > 10 else ""),
                "inline": False} for code, d in unfilled.items()]
    runs = date_runs([x for d in filled.values() for x in d])
    lines = [f"start_date={a} end_date={b} ({n}일)" for a, b, n in runs[-MAX_ALERT_RUNS:]]
    if rest := runs[:-MAX_ALERT_RUNS]:
        lines.append(f"외 {len(rest)}구간 ({rest[0][0]} ~ {rest[-1][1]})")
    fields.append({"name": "수기 계좌(IRP·DC) 재계산 — account_rebuild_ledger_assets",
                   "value": "\n".join(lines), "inline": False})
    return {"title": "🩹 펀드 기준가 빈 날짜 보충", "color": 0x1E88E5,
            "description": "market.fund_price_daily — FnGuide 이력으로 빈 날짜만 INSERT (기존 행 불변)",
            "fields": fields}
