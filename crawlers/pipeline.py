"""Crawl -> validate -> ghi landing / quarantine cho một nguồn, một ngày.

Bố cục trên MinIO:
    s3://landing/{source}/dt={YYYY-MM-DD}/part-0000.jsonl      bản ghi hợp lệ (nguyên trạng)
    s3://landing/{source}/dt={YYYY-MM-DD}/_manifest.json       thống kê lần chạy
    s3://quarantine/{source}/dt={YYYY-MM-DD}/part-0000.jsonl   bản ghi sai schema + lý do

Idempotent: chạy lại cùng ngày sẽ xóa và ghi đè partition của ngày đó.
"""

from __future__ import annotations

import logging
import os
from datetime import date, datetime, timezone

from crawlers import CRAWLERS
from crawlers.storage import delete_prefix, put_json, put_jsonl
from crawlers.validation import validate_records

log = logging.getLogger(__name__)

LANDING_BUCKET = os.environ.get("LANDING_BUCKET", "landing")
QUARANTINE_BUCKET = os.environ.get("QUARANTINE_BUCKET", "quarantine")
# Quá ngưỡng này nhiều khả năng nguồn đã đổi cấu trúc (schema drift) -> dừng pipeline để người kiểm tra.
MAX_INVALID_RATIO = float(os.environ.get("MAX_INVALID_RATIO", "0.2"))


class DataQualityError(RuntimeError):
    pass


def run(source: str, crawl_date: str) -> dict:
    date.fromisoformat(crawl_date)  # kiểm tra định dạng YYYY-MM-DD
    if source not in CRAWLERS:
        raise ValueError(f"Nguồn không hỗ trợ: {source}. Có: {sorted(CRAWLERS)}")

    crawler = CRAWLERS[source]()
    started_at = datetime.now(timezone.utc)
    records = list(crawler.fetch())
    result = validate_records(source, records)

    prefix = f"{source}/dt={crawl_date}/"
    delete_prefix(LANDING_BUCKET, prefix)
    delete_prefix(QUARANTINE_BUCKET, prefix)
    if result.valid:
        put_jsonl(LANDING_BUCKET, prefix + "part-0000.jsonl", result.valid)
    if result.invalid:
        put_jsonl(QUARANTINE_BUCKET, prefix + "part-0000.jsonl", result.invalid)

    stats = {
        "source": source,
        "crawl_date": crawl_date,
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "http_requests": crawler.requests_made,
        "total": result.total,
        "valid": len(result.valid),
        "invalid": len(result.invalid),
        "invalid_ratio": round(result.invalid_ratio, 4),
    }
    put_json(LANDING_BUCKET, prefix + "_manifest.json", stats)
    log.info("Crawl stats: %s", stats)

    # Kiểm tra SAU khi đã ghi quarantine để có dữ liệu mà điều tra
    if result.total == 0:
        raise DataQualityError(f"{source}: không lấy được bản ghi nào")
    if result.invalid_ratio > MAX_INVALID_RATIO:
        raise DataQualityError(
            f"{source}: {result.invalid_ratio:.1%} bản ghi sai schema (> {MAX_INVALID_RATIO:.0%}). "
            f"Xem s3://{QUARANTINE_BUCKET}/{prefix}"
        )
    return stats
