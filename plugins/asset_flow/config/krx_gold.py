"""
KRX 금시장 일별 시세 상수 — 공공데이터포털 '금융위원회_일반상품시세정보'(15094805) 금시세 오퍼레이션 (수동 예비 출처)

- 매일 적재는 KIS (config/kis.py GOLD_CODES, market_ingest_reference_daily gold_price 그룹) — 이 출처는 KIS 가 막혔을 때만
- 조회: GET {URL}?serviceKey=…&resultType=json&beginBasDt=YYYYMMDD&endBasDt=YYYYMMDD(미만)&pageNo&numOfRows
- 응답: {"response": {"header": {"resultCode": "00", …}, "body": {"totalCount", "items": {"item": [...]}}}}
  item 필드: basDt · srtnCd · isinCd · itmsNm · clpr(종가) · vs · fltRt · mkp(시가) · hipr(고가) · lopr(저가) · trqu · trPrc
- 게이트웨이 키 오류는 HTTP 401/403 + {"OpenAPI_ServiceResponse": {"cmmMsgHeader": {"errMsg", "returnReasonCode"}}}
  (2026-12-23 키 없이 호출해 확인: 20 SERVICE_KEY_IS_NULL / 30 SERVICE_KEY_IS_NOT_REGISTERED_ERROR)
- 갱신: 기준일 다음 영업일 13:00 이후 (금요일분 = 다음 월요일) — 공식 문서 문구
- 대표 종목: 금 99.99_1Kg (KRX 금시장 주력 상품, 원/g) — 종목명으로 고르고 하루 정확히 1건이어야 함
"""

import re


class KRX_GOLD:
    """KRX 금시세 조회 설정"""

    URL: str = "https://apis.data.go.kr/1160100/GetGeneralProductInfoService_V3/getGoldPriceInfo_V3"
    TIMEOUT: tuple[int, int] = (10, 30)                # (접속, 응답) 초
    PAGE_ROWS: int = 1000                              # 한 페이지 행 수 (하루 2종목 → 1페이지 ≈ 2년)
    MAX_PAGES: int = 20                                # 페이지 반복 상한 (무한 루프 방지)
    OK_CODE: str = "00"                                # header.resultCode 정상
    # 재시도해도 같은 게이트웨이 오류 (returnReasonCode) — 12 서비스 없음·20 접근 거부(활용신청 안 됨)·22 일 트래픽 초과
    #   ·30 미등록 키·31 기간 만료·32 미등록 IP·33 서명 없음
    FATAL_REASON_CODES: frozenset[str] = frozenset({"12", "20", "22", "30", "31", "32", "33"})
    FATAL_HTTP: frozenset[int] = frozenset({401, 403})
    INDEX_CODE: str = "KRX_GOLD"                       # market.index_daily.index_code
    MARKET: str = "KR"                                 # market.index_daily.market (휴장 판정 = KRX 휴장일)
    SOURCE: str = "FSC_KRX_GOLD"                       # market.index_daily.source (migration 008)
    ITEM_LABEL: str = "금 99.99_1Kg"                   # 로그·문서용 이름
    # 종목명으로 대표 종목 선택 — '금 99.99_1Kg' (미니금 99.99_100g 은 제외). 공백·대소문자 차이 허용
    ITEM_PATTERN: re.Pattern = re.compile(r"^\s*금\s*99\.99\s*_?\s*1\s*kg\s*$", re.IGNORECASE)
