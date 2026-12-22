"""
한국은행 ECOS Open API 상수 (월 지수 — market.index_monthly)

- 통계 조회: GET {URL}/{인증키}/json/kr/{시작행}/{끝행}/{통계표}/{주기}/{시작}/{끝}/{항목1}
- 인증키가 URL 경로에 들어간다 → 로그·예외에는 KEY_PLACEHOLDER 로 바꾼 URL 만 남긴다
- 응답: 정상 {"StatisticSearch": {"list_total_count", "row": [...]}} / 오류·없음 {"RESULT": {"CODE", "MESSAGE"}}
- MONTHLY_INDEXES: index_code → ECOS 통계표·항목. 지수 추가 = 여기 한 줄 (index_code 에 DB CHECK 없음,
  market.index_daily 의 KIS.MARKET_INDEXES 와 같은 방식). 지금은 KR_CPI 하나
"""

from typing import NamedTuple


class EcosSeries(NamedTuple):
    """ECOS 통계표 1개 항목 (월 주기)"""

    stat_code: str                                     # 통계표 코드
    item_code: str                                     # 항목1 코드
    name: str                                          # 로그·알림용 이름


class ECOS:
    """ECOS 월 지수 조회 설정"""

    URL: str = "https://ecos.bok.or.kr/api/StatisticSearch"
    KEY_PLACEHOLDER: str = "<ECOS_KEY>"               # 로그·예외용 URL 의 키 자리
    TIMEOUT: tuple[int, int] = (10, 30)                # (접속, 응답) 초
    CYCLE: str = "M"                                   # 월 (TIME = YYYYMM)
    MAX_ROWS: int = 1000                               # 한 번에 받을 행 수 상한 (월 지수 83년치)
    NO_DATA_CODE: str = "INFO-200"                     # '해당하는 데이터가 없습니다' — 오류 아님 (빈 결과)
    FATAL_CODES: frozenset[str] = frozenset({"INFO-100"})  # '인증키가 유효하지 않습니다' — 재시도해도 같음 → 즉시 실패
    SOURCE: str = "ECOS_STAT"                          # market.index_monthly.source 값 (ECOS StatisticSearch)
    # 901Y009 = 4.2.1. 소비자물가지수 (전국, 원자료 통계청), 항목 0 = 총지수
    MONTHLY_INDEXES: dict[str, EcosSeries] = {
        "KR_CPI": EcosSeries("901Y009", "0", "소비자물가지수 총지수"),
    }
