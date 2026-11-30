"""Lớp cơ sở cho mọi crawler: HTTP session, retry, rate limit."""

from __future__ import annotations

import logging
import time
from abc import ABC, abstractmethod
from collections.abc import Iterator

import requests

log = logging.getLogger(__name__)

# User-Agent trình duyệt phổ biến; không giả mạo danh tính cụ thể nào.
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/130.0 Safari/537.36"
)
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class BaseCrawler(ABC):
    """Mỗi nguồn kế thừa lớp này và hiện thực `fetch()`.

    Crawler CHỈ lấy dữ liệu thô và trả về nguyên trạng (không làm sạch) — việc chuẩn hóa
    thuộc về tầng Silver. Nhờ vậy landing zone luôn có thể dùng để chạy lại (replay) pipeline.
    """

    source: str
    # Trường định danh duy nhất của bản ghi trong dữ liệu thô
    id_field: str

    def __init__(
        self,
        session: requests.Session | None = None,
        delay_seconds: float = 1.5,
        max_retries: int = 3,
        timeout: float = 30,
    ) -> None:
        self.session = session or requests.Session()
        self.session.headers.setdefault("User-Agent", DEFAULT_USER_AGENT)
        self.delay_seconds = delay_seconds
        self.max_retries = max_retries
        self.timeout = timeout
        self.requests_made = 0

    @abstractmethod
    def fetch(self) -> Iterator[dict]:
        """Trả về từng bản ghi thô (dict) đúng như nguồn cung cấp."""

    def request(self, method: str, url: str, **kwargs) -> requests.Response:
        """HTTP request có rate limit + retry với exponential backoff."""
        for attempt in range(1, self.max_retries + 1):
            if self.requests_made:
                time.sleep(self.delay_seconds)
            self.requests_made += 1
            try:
                resp = self.session.request(method, url, timeout=self.timeout, **kwargs)
            except requests.RequestException as exc:
                if attempt == self.max_retries:
                    raise
                log.warning("Lỗi mạng (%s), thử lại %d/%d", exc, attempt, self.max_retries)
            else:
                if resp.status_code not in RETRYABLE_STATUS:
                    resp.raise_for_status()
                    return resp
                if attempt == self.max_retries:
                    resp.raise_for_status()
                log.warning("HTTP %s, thử lại %d/%d", resp.status_code, attempt, self.max_retries)
            time.sleep(2**attempt)
        raise RuntimeError("unreachable")
