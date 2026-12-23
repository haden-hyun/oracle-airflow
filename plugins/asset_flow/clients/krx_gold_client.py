"""
공공데이터포털 금융위원회_일반상품시세정보 금시세(getGoldPriceInfo_V3) 클라이언트

- get_page(begin, end_exclusive, page_no): 원 응답 JSON dict 1페이지 — 해석·검증·페이지 반복은 pipeline/krx_gold
- 게이트웨이 키 오류(HTTP 401/403 · returnReasonCode 20·30 등)는 DataGoKrFatalError — 재시도해도 같음
- serviceKey 는 쿼리스트링으로만 보낸다 → 로그·예외에는 쿼리 없는 URL 과 키를 가린 본문만 남긴다
"""

from __future__ import annotations

import re

import requests

from asset_flow.clients.base_client import BaseApiClient
from asset_flow.config.krx_gold import KRX_GOLD

KEY_PLACEHOLDER = "<DATA_GO_KR_KEY>"
_REASON = re.compile(r'returnReasonCode"?\s*[:>]\s*"?(\d+)')
_ERRMSG = re.compile(r'errMsg"?\s*[:>]\s*"?([A-Z_]+)')


class DataGoKrFatalError(RuntimeError):
    """재시도해도 결과가 같은 공공데이터포털 오류 (키 없음·미등록·활용신청 안 됨·만료 등) — 태스크는 재시도 없이 실패"""


def gateway_error(text: str) -> tuple[str, str] | None:
    """
    Purpose: 공공데이터포털 게이트웨이 오류 본문(JSON·XML 공통)에서 사유 코드·메시지 추출
    Parameter:
        - text: 응답 본문
    Input: 없음
    Output: (returnReasonCode, errMsg) — 게이트웨이 오류 형식이 아니면 None
    """
    if "OpenAPI_ServiceResponse" not in text and "cmmMsgHeader" not in text:
        return None
    code, msg = _REASON.search(text), _ERRMSG.search(text)
    return (code.group(1) if code else "?", msg.group(1) if msg else "?")


class KrxGoldClient(BaseApiClient):
    """KRX 금시세 조회 클라이언트."""

    def __init__(self, service_key: str):
        """
        Purpose: 인증키·기본 URL 설정
        Parameter:
            - service_key: 공공데이터포털 일반 인증키 Decoding (secrets credentials[provider=data_go_kr].app_key)
        Input: 없음
        Output: 없음 (키가 비어 있으면 ValueError)
        """
        if not service_key:
            raise ValueError("공공데이터포털 인증키가 비어 있음")
        super().__init__(base_url=KRX_GOLD.URL)
        self._key = service_key

    def _build_headers(self) -> dict[str, str]:
        """
        Purpose: 요청 헤더 (헤더 인증 없음)
        Parameter: 없음
        Input: 없음
        Output: Accept 헤더 dict
        """
        return {"Accept": "application/json"}

    def _redact(self, text: str) -> str:
        """
        Purpose: 실패 로그 본문에서 인증키 가리기
        Parameter:
            - text: 응답 본문
        Input: 없음
        Output: 키를 KEY_PLACEHOLDER 로 바꾼 문자열
        """
        return text.replace(self._key, KEY_PLACEHOLDER)

    def _raise_if_gateway_error(self, status: int | None, text: str) -> None:
        """
        Purpose: 게이트웨이 오류면 예외 (치명 코드·401/403 = DataGoKrFatalError, 그 밖 = RuntimeError → 재시도)
        Parameter:
            - status: HTTP 상태 코드
            - text: 응답 본문
        Input: config KRX_GOLD.FATAL_REASON_CODES · FATAL_HTTP
        Output: 없음 (오류 형식이 아니고 401/403 도 아니면 그냥 반환)
        """
        err = gateway_error(text)
        if err is None and status not in KRX_GOLD.FATAL_HTTP:
            return
        code, msg = err or ("?", "?")
        detail = f"공공데이터포털 게이트웨이 오류 HTTP {status} {msg}(사유 {code})"
        if code in KRX_GOLD.FATAL_REASON_CODES or status in KRX_GOLD.FATAL_HTTP:
            raise DataGoKrFatalError(f"{detail} — 인증키·'금융위원회_일반상품시세정보' 활용신청 확인 (재시도 안 함)")
        raise RuntimeError(detail)

    def get_page(self, begin: str, end_exclusive: str, page_no: int) -> dict:
        """
        Purpose: 기준일 구간 금시세 1페이지 원 응답
        Parameter:
            - begin: 시작 기준일 YYYYMMDD (이상)
            - end_exclusive: 끝 기준일 YYYYMMDD (미만 — API 규약)
            - page_no: 페이지 번호 (1부터)
        Input: apis.data.go.kr
        Output: 응답 JSON dict. 게이트웨이 키 오류는 DataGoKrFatalError, 그 밖 HTTP 오류는 키 없는 RequestException,
                JSON 이 아니면 ValueError (모두 재시도 대상, 치명 오류 제외)
        """
        params = {"serviceKey": self._key, "resultType": "json", "numOfRows": KRX_GOLD.PAGE_ROWS, "pageNo": page_no,
                  "beginBasDt": begin, "endBasDt": end_exclusive}
        try:
            resp = self.safe_request("GET", self.base_url, params=params, headers=self._build_headers(),
                                     timeout=KRX_GOLD.TIMEOUT)
        except requests.exceptions.RequestException as e:
            if e.response is not None:
                self._raise_if_gateway_error(e.response.status_code, self._redact(e.response.text or ""))
            raise
        self._raise_if_gateway_error(resp.status_code, self._redact(resp.text))
        try:
            return resp.json()
        except ValueError:
            raise ValueError(f"금시세 응답이 JSON 아님: {self._redact(resp.text)[:200]!r}") from None
