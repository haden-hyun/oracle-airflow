"""
FnGuide(fundguide.net) 펀드 기준가 조회 상수

- 공개 화면이 쓰는 JSON API (/Api/Fund/GetFundRateGrid), 키·로그인 없음
- 이력 길이는 term_gb 로 고름 (개월 수 문자열) — 응답은 최신일이 먼저
"""


class FNGUIDE:
    """FnGuide 펀드가이드 설정"""

    URL: str = "https://www.fundguide.net/Api/Fund/GetFundRateGrid"
    TIMEOUT: tuple[int, int] = (10, 30)                # (접속, 응답) 초
    MAX_WORKERS: int = 2                               # 동시 요청 상한 — 대상이 몇 개뿐이라 서버 부담 최소화
    TIME_GB: str = "3"                                 # 비교 시점 "현재 기준" (이력 조회엔 영향 없음, 화면 기본값)
    ROW_CNT: int = 2000                                # 한 번에 받을 행 수 상한 (5년 ≈ 1300 영업일)
    # (term_gb, 포괄 일수) 오름차순 — 조회 시작일이 포함되는 가장 짧은 기간을 고름 (마지막 60개월은 설정일부터)
    TERMS: tuple[tuple[str, int], ...] = (("01", 31), ("03", 92), ("06", 183), ("12", 366), ("24", 731),
                                          ("36", 1096), ("60", 1827))
    USER_AGENT: str = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/124.0 Safari/537.36")
