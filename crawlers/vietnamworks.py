"""VietnamWorks: dùng API JSON mà chính website gọi (không cần Selenium)."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator

from crawlers.base import BaseCrawler

log = logging.getLogger(__name__)

SEARCH_URL = "https://ms.vietnamworks.com/job-search/v1.0/search"
# Ngành "Công Nghệ Thông Tin/Viễn Thông" trong taxonomy của VietnamWorks
IT_JOB_FUNCTION_ID = 5


class VietnamWorksCrawler(BaseCrawler):
    source = "vietnamworks"
    id_field = "jobId"

    def __init__(self, page_size: int = 100, max_pages: int = 50, **kwargs) -> None:
        super().__init__(**kwargs)
        self.page_size = page_size
        # Chốt chặn an toàn: tránh vòng lặp vô hạn nếu API thay đổi cách phân trang
        self.max_pages = max_pages

    def _payload(self, page: int) -> dict:
        job_function = [{"parentId": IT_JOB_FUNCTION_ID, "childrenIds": [-1]}]
        return {
            "userId": 0,
            "query": "",
            "filter": [{"field": "jobFunction", "value": json.dumps(job_function)}],
            "ranges": [],
            "order": [],
            "hitsPerPage": self.page_size,
            "page": page,
        }

    def fetch(self) -> Iterator[dict]:
        seen: set[int] = set()
        page, total_pages = 0, 1
        while page < min(total_pages, self.max_pages):
            resp = self.request("POST", SEARCH_URL, json=self._payload(page))
            body = resp.json()
            meta = body.get("meta") or {}
            total_pages = int(meta.get("nbPages") or 0)
            jobs = body.get("data") or []
            log.info("page %d/%d: %d jobs (nbHits=%s)", page + 1, total_pages, len(jobs), meta.get("nbHits"))
            if not jobs:
                break
            for job in jobs:
                # Danh sách có thể xê dịch giữa các trang khi có tin mới -> loại trùng ngay tại nguồn
                job_id = job.get(self.id_field)
                if job_id in seen:
                    continue
                seen.add(job_id)
                yield job
            page += 1
