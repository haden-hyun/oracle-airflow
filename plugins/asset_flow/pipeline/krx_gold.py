"""
KRX 금시장 일별 시세 수집 순수 로직 — market_ingest_krx_gold_daily → market.index_daily (index_code = KRX_GOLD)

- plan_window: 수집 창 (신규 = config from_date, 이후 = 마지막+1 과 최근 n 거래일 중 이른 날 ~ T-1, Param 우선)
- parse_page / fetch_items: 금시세 응답 검증·해석, 페이지 반복 (totalCount 까지)
- to_records: 대표 종목(금 99.99_1Kg) 만 골라 index_daily 레코드 (하루 0·2건 이상 = 오류, 종목명 바뀜 감지)
- published_until / lag_trading_days: 공표 규칙(다음 영업일 13시 이후)상 지금 있어야 할 마지막 거래일 · 지연 거래일 수
- 단위: 원/g (KRX 금시장 호가 단위 그대로 — 1Kg 종목도 g 당 가격으로 거래)
"""

from __future__ import annotations

import datetime as dt
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation

from asset_flow.config.krx_gold import KRX_GOLD
from asset_flow.config.schemas import INDEX_COLUMNS
from asset_flow.pipeline.price_plan import recent_start


def is_trading_day(d: date, holidays: set[date]) -> bool:
    """
    Purpose: KRX 거래일 여부 (주말·평일 휴장일 제외)
    Parameter:
        - d: 날짜
        - holidays: KR 평일 휴장일
    Input: 없음
    Output: bool
    """
    return d.weekday() < 5 and d not in holidays


def next_trading_day(d: date, holidays: set[date]) -> date:
    """
    Purpose: d 다음 거래일 (d 제외)
    Parameter:
        - d: 날짜
        - holidays: KR 평일 휴장일
    Input: 없음
    Output: date
    """
    n = d + timedelta(days=1)
    while not is_trading_day(n, holidays):
        n += timedelta(days=1)
    return n


def plan_window(last: date | None, base: date, holidays: dict[str, set[date]], from_date: date, refetch_n: int,
                params: dict) -> dict | None:
    """
    Purpose: 수집 창 계산 (거래일 기준 — 최근 n 거래일 재수집으로 정정 흡수)
    Parameter:
        - last: KRX_GOLD 적재된 마지막 날짜 (없으면 None = 신규)
        - base: 실행일 T (KST)
        - holidays: {"KR": {date}} 평일 휴장일
        - from_date: 신규 시작일 (config krx_gold_ingest.from_date)
        - refetch_n: 매일 재수집 거래일 수
        - params: DAG Param {start_date, end_date} (있으면 자동 규칙 대신, end 는 T-1 과 비교해 작은 값)
    Input: 없음
    Output: {"start": YYYY-MM-DD, "end": YYYY-MM-DD} 또는 None (start > end)
    """
    cap = base - timedelta(days=1)
    p_start, p_end = params.get("start_date") or None, params.get("end_date") or None
    end = min(cap, date.fromisoformat(p_end)) if p_end else cap
    if p_start:
        start = date.fromisoformat(p_start)
    elif last is None:
        start = from_date
    else:
        start = max(from_date, min(last + timedelta(days=1), recent_start(end, KRX_GOLD.MARKET, holidays, refetch_n)))
    return {"start": start.isoformat(), "end": end.isoformat()} if start <= end else None


def parse_page(payload: dict) -> tuple[int, list[dict]]:
    """
    Purpose: 금시세 응답 1페이지 검증·해석
    Parameter:
        - payload: 응답 JSON
    Input: config KRX_GOLD.OK_CODE
    Output: (totalCount, item 리스트) — item 이 1건 dict / 여러 건 list / 0건 빈 문자열 모두 리스트로.
            resultCode 가 정상이 아니거나 형식이 다르면 RuntimeError (재시도 대상)
    """
    resp = payload.get("response") if isinstance(payload, dict) else None
    if not isinstance(resp, dict):
        raise RuntimeError(f"금시세 응답 형식 오류 (response 없음): {str(payload)[:200]!r}")
    header, body = resp.get("header") or {}, resp.get("body") or {}
    if str(header.get("resultCode")) != KRX_GOLD.OK_CODE:
        raise RuntimeError(f"금시세 오류 resultCode={header.get('resultCode')} {header.get('resultMsg')}")
    items = body.get("items") or {}
    item = items.get("item", []) if isinstance(items, dict) else []
    rows = [item] if isinstance(item, dict) else list(item)
    try:
        total = int(body.get("totalCount") or 0)
    except (TypeError, ValueError):
        raise RuntimeError(f"금시세 totalCount 형식 오류: {body.get('totalCount')!r}") from None
    return total, rows


def fetch_items(client, start: str, end: str) -> list[dict]:
    """
    Purpose: 기준일 구간 전체 item 조회 (페이지 반복)
    Parameter:
        - client: KrxGoldClient (get_page)
        - start: 시작일 YYYY-MM-DD (포함)
        - end: 끝일 YYYY-MM-DD (포함 — API endBasDt 는 미만이라 +1일로 보냄)
    Input: 금시세 API
    Output: item 리스트 (전 종목). totalCount 만큼 못 받으면 RuntimeError
    """
    begin = start.replace("-", "")
    end_excl = (date.fromisoformat(end) + timedelta(days=1)).strftime("%Y%m%d")
    out: list[dict] = []
    for page in range(1, KRX_GOLD.MAX_PAGES + 1):
        total, rows = parse_page(client.get_page(begin, end_excl, page))
        out += rows
        if len(out) >= total or not rows:
            break
    if len(out) < total:
        raise RuntimeError(f"금시세 {start}~{end} {len(out)}/{total}건만 받음 — 페이지 상한·응답 잘림")
    return out


def _num(value, field: str, day: str, required: bool) -> str | None:
    """
    Purpose: 가격 문자열·숫자 → 정규화한 십진 문자열 (numeric 바인딩용, float 오차 없음)
    Parameter:
        - value: 원 값 (문자열·숫자·None)
        - field: 필드명 (오류 메시지)
        - day: 기준일 (오류 메시지)
        - required: True 면 양수 필수 (종가)
    Input: 없음
    Output: 십진 문자열, 값 없음·0 이하는 None (required 면 RuntimeError)
    """
    try:
        d = Decimal(str(value).replace(",", "").strip()) if value not in (None, "") else None
    except InvalidOperation:
        raise RuntimeError(f"금시세 {day} {field} 숫자 아님: {value!r}") from None
    if d is None or d <= 0:
        if required:
            raise RuntimeError(f"금시세 {day} {field} 값 없음·0 이하: {value!r}")
        return None
    return format(d.normalize(), "f")


def to_records(items: list[dict], start: str, end: str) -> list[dict]:
    """
    Purpose: 대표 종목(금 99.99_1Kg) 행만 골라 index_daily 레코드로
    Parameter:
        - items: fetch_items 결과 (전 종목)
        - start / end: 창 YYYY-MM-DD (밖의 행은 버림)
    Input: config KRX_GOLD.ITEM_PATTERN · INDEX_CODE · MARKET · SOURCE
    Output: INDEX_COLUMNS 레코드 (standard_date 오름차순). 행은 있는데 대표 종목이 없는 날(종목명 바뀜) ·
            하루 2건 이상이면 RuntimeError (본 종목명 목록 포함)
    """
    by_day: dict[str, list[dict]] = {}
    names: set[str] = set()
    for it in items:
        raw = str(it.get("basDt") or "")
        try:
            day = dt.datetime.strptime(raw, "%Y%m%d").date().isoformat()
        except ValueError:
            raise RuntimeError(f"금시세 basDt 형식 오류: {raw!r}") from None
        if not start <= day <= end:
            continue
        names.add(str(it.get("itmsNm")))
        if KRX_GOLD.ITEM_PATTERN.match(str(it.get("itmsNm") or "")):
            by_day.setdefault(day, []).append(it)
        else:
            by_day.setdefault(day, [])
    no_main = sorted(d for d, v in by_day.items() if not v)
    dup = sorted(d for d, v in by_day.items() if len(v) > 1)
    if no_main or dup:
        raise RuntimeError(f"금시세 대표 종목({KRX_GOLD.ITEM_LABEL}) 판별 실패 — 없음 {no_main[:5]} · 중복 {dup[:5]}, "
                           f"본 종목명 {sorted(names)} (config/krx_gold.py ITEM_PATTERN 확인)")
    records = []
    for day in sorted(by_day):
        it = by_day[day][0]
        rec = {
            "standard_date": day, "index_code": KRX_GOLD.INDEX_CODE, "market": KRX_GOLD.MARKET,
            "opening_price": _num(it.get("mkp"), "mkp", day, False),
            "highest_price": _num(it.get("hipr"), "hipr", day, False),
            "lowest_price": _num(it.get("lopr"), "lopr", day, False),
            "closing_price": _num(it.get("clpr"), "clpr", day, True),
            "source": KRX_GOLD.SOURCE,
        }
        records.append({c: rec[c] for c in INDEX_COLUMNS})
    return records


def published_until(now: dt.datetime, holidays: set[date], publish_hour: int) -> date:
    """
    Purpose: 공표 규칙상 지금 받을 수 있어야 하는 마지막 거래일 (기준일 다음 거래일 publish_hour 시 이후 공개)
    Parameter:
        - now: 현재 KST 시각 (naive 면 KST 로 간주)
        - holidays: KR 평일 휴장일
        - publish_hour: 공개로 볼 시각 (config, 공식 13시 + 여유)
    Input: 없음
    Output: date — 예: 화 13:30 → 월, 월 10:00 → 목, 토 → 금 (금요일분은 월 공개라 토요일엔 목)
    """
    today = now.date()
    d = today - timedelta(days=1)
    while True:
        if is_trading_day(d, holidays):
            nt = next_trading_day(d, holidays)
            if nt < today or (nt == today and now.hour >= publish_hour):
                return d
        d -= timedelta(days=1)


def lag_trading_days(latest: date | None, expected: date, holidays: set[date]) -> int | None:
    """
    Purpose: 적재된 마지막 날짜가 기대 날짜보다 몇 거래일 뒤처졌는지
    Parameter:
        - latest: 적재된 마지막 날짜 (없으면 None)
        - expected: published_until 결과
        - holidays: KR 평일 휴장일
    Input: 없음
    Output: 0 이상 정수 (latest ≥ expected 면 0), 적재분 없으면 None
    """
    if latest is None:
        return None
    n, d = 0, latest
    while d < expected:
        d = next_trading_day(d, holidays)
        n += 1
    return n
