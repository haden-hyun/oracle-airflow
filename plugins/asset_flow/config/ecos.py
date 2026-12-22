"""
한국은행 ECOS Open API 상수 (소비자물가지수)

- 통계 조회: GET {URL}/{인증키}/json/kr/{시작행}/{끝행}/{통계표}/{주기}/{시작}/{끝}/{항목1}
- 인증키가 URL 경로에 들어간다 → 로그·예외에는 KEY_PLACEHOLDER 로 바꾼 URL 만 남긴다
- 통계표 901Y009 = 4.2.1. 소비자물가지수 (전국, 2020=100, 원자료 통계청), 항목 0 = 총지수, 주기 M = 월 (TIME = YYYYMM)
- 응답: 정상 {"StatisticSearch": {"list_total_count", "row": [...]}} / 오류·없음 {"RESULT": {"CODE", "MESSAGE"}}
"""


class ECOS:
    """ECOS 소비자물가지수 조회 설정"""

    URL: str = "https://ecos.bok.or.kr/api/StatisticSearch"
    KEY_PLACEHOLDER: str = "<ECOS_KEY>"               # 로그·예외용 URL 의 키 자리
    TIMEOUT: tuple[int, int] = (10, 30)                # (접속, 응답) 초
    STAT_CODE: str = "901Y009"                         # 4.2.1. 소비자물가지수
    ITEM_CODE: str = "0"                               # 총지수
    CYCLE: str = "M"                                   # 월
    MAX_ROWS: int = 1000                               # 한 번에 받을 행 수 상한 (월 지수 83년치)
    NO_DATA_CODE: str = "INFO-200"                     # '해당하는 데이터가 없습니다' — 오류 아님 (빈 결과)
    SOURCE: str = "ECOS_CPI"                           # market.cpi_monthly.source 값
