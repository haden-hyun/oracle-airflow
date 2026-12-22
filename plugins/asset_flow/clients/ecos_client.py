"""
한국은행 ECOS Open API 클라이언트 (소비자물가지수 총지수, 월)

- get_cpi_payload(start, end): StatisticSearch 원 응답(JSON dict) — 해석·검증은 pipeline/cpi.parse_cpi_payload
- 인증키는 URL 경로에 들어가므로 실패 로그·예외에는 키 자리를 ECOS.KEY_PLACEHOLDER 로 바꾼 URL 만 남긴다
"""

from __future__ import annotations

from asset_flow.clients.base_client import BaseApiClient
from asset_flow.config.ecos import ECOS


class EcosClient(BaseApiClient):
    """ECOS StatisticSearch 클라이언트."""

    def __init__(self, api_key: str):
        """
        Purpose: 인증키·기본 URL 설정
        Parameter:
            - api_key: ECOS 인증키 (secrets credentials[provider=ecos].app_key)
        Input: 없음
        Output: 없음 (키가 비어 있으면 ValueError)
        """
        if not api_key:
            raise ValueError("ECOS 인증키가 비어 있음")
        super().__init__(base_url=ECOS.URL)
        self._api_key = api_key

    def _build_headers(self) -> dict[str, str]:
        """
        Purpose: 요청 헤더 (ECOS 는 헤더 인증 없음)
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
        return text.replace(self._api_key, ECOS.KEY_PLACEHOLDER)

    def cpi_url(self, start: str, end: str, key: str | None = None) -> str:
        """
        Purpose: 소비자물가지수 총지수 월 조회 URL
        Parameter:
            - start / end: 조회 월 YYYYMM (양끝 포함)
            - key: URL 에 넣을 키 (None 이면 실제 키, 로그용은 KEY_PLACEHOLDER)
        Input: config ECOS
        Output: URL 문자열
        """
        k = self._api_key if key is None else key
        return (f"{self.base_url}/{k}/json/kr/1/{ECOS.MAX_ROWS}/"
                f"{ECOS.STAT_CODE}/{ECOS.CYCLE}/{start}/{end}/{ECOS.ITEM_CODE}")

    def get_cpi_payload(self, start: str, end: str) -> dict:
        """
        Purpose: 소비자물가지수 총지수 월 이력 원 응답 조회
        Parameter:
            - start / end: 조회 월 YYYYMM (양끝 포함)
        Input: ecos.bok.or.kr
        Output: 응답 JSON dict (정상·RESULT 오류 모두 그대로). HTTP 오류는 키 없는 메시지의 RequestException,
                JSON 이 아니면 ValueError
        """
        resp = self.safe_request("GET", self.cpi_url(start, end), log_url=self.cpi_url(start, end, ECOS.KEY_PLACEHOLDER),
                                 headers=self._build_headers(), timeout=ECOS.TIMEOUT)
        try:
            return resp.json()
        except ValueError:
            raise ValueError(f"ECOS 응답이 JSON 아님: {self._redact(resp.text)[:200]!r}") from None
