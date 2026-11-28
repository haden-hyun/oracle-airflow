"""
FnGuide(fundguide.net) 펀드 기준가 조회 클라이언트

- 공개 화면이 쓰는 JSON API (GetFundRateGrid), 인증 없음 — 브라우저(Chromium) 불필요
- get_fund_nav_history(code, start, end): 기준일별 기준가 (영업일만)
"""

from __future__ import annotations

import datetime as dt
import time

from asset_flow.clients.base_client import BaseApiClient
from asset_flow.config.fnguide import FNGUIDE


def term_for(start: dt.date, today: dt.date) -> str:
    """
    Purpose: 조회 시작일을 덮는 가장 짧은 term_gb
    Parameter:
        - start: 조회 시작일
        - today: 오늘 (이력은 오늘 기준 과거 n개월)
    Input: config FNGUIDE.TERMS
    Output: term_gb ("01"·"03"·…·"60"). 5년보다 길면 "60" (설정일까지 있는 만큼)
    """
    days = (today - start).days
    return next((t for t, span in FNGUIDE.TERMS if days <= span), FNGUIDE.TERMS[-1][0])


class FnGuideClient(BaseApiClient):
    """FnGuide 펀드가이드 JSON API 클라이언트."""

    def __init__(self):
        """
        Purpose: 기본 URL 설정
        Parameter: 없음
        Input: 없음
        Output: 없음
        """
        super().__init__(base_url=FNGUIDE.URL)

    def _build_headers(self) -> dict[str, str]:
        """
        Purpose: 요청 헤더
        Parameter: 없음
        Input: 없음
        Output: 헤더 dict (브라우저 User-Agent)
        """
        return {"User-Agent": FNGUIDE.USER_AGENT, "Accept": "application/json"}

    def get_fund_nav_history(self, code: str, start: str, end: str, interval: float = 0.35) -> list[dict]:
        """
        Purpose: 펀드 기준가 이력 조회
        Parameter:
            - code: 펀드 표준코드 (K55105D43299 등)
            - start / end: 기준일 YYYYMMDD (양끝 포함)
            - interval: 호출 전 대기 초 (기본 0.35)
        Input: www.fundguide.net
        Output: [{"standard_date": "YYYYMMDD", "standard_price": "1557.50"}] — 영업일만(주말·휴장 없음), 없으면 [].
                응답 형식이 다르면 KeyError·ValueError (재시도·알림 대상)
        """
        time.sleep(interval)
        first = dt.datetime.strptime(start, "%Y%m%d").date()
        params = {"fund_cd": code, "term_gb": term_for(first, dt.date.today()), "time_gb": FNGUIDE.TIME_GB,
                  "page_no": 1, "row_cnt": FNGUIDE.ROW_CNT}
        resp = self.safe_request("GET", self.base_url, headers=self._build_headers(), params=params,
                                 timeout=FNGUIDE.TIMEOUT)
        rows = resp.json()["Data"][0]
        out = []
        for r in rows:
            day, price = r["TRD_DT"].replace(".", ""), r["STD_PRC"].replace(",", "")
            if start <= day <= end and price:
                out.append({"standard_date": day, "standard_price": price})
        return sorted(out, key=lambda x: x["standard_date"])
