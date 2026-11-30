"""Crawler thu thập tin tuyển dụng IT -> MinIO landing zone."""

from crawlers.vietnamworks import VietnamWorksCrawler

# Đăng ký nguồn: thêm crawler mới chỉ cần thêm một dòng ở đây.
CRAWLERS = {
    VietnamWorksCrawler.source: VietnamWorksCrawler,
}

__all__ = ["CRAWLERS"]
