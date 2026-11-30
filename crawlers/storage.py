"""Ghi/xóa object trên MinIO (S3 API) bằng boto3."""

from __future__ import annotations

import json
import os
from functools import lru_cache

import boto3


@lru_cache
def s3_client():
    # Credentials lấy từ AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY (boto3 tự đọc)
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT_URL", "http://localhost:9000"),
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
    )


def delete_prefix(bucket: str, prefix: str) -> int:
    """Xóa mọi object dưới prefix -> giúp chạy lại một ngày không để lại file cũ."""
    client = s3_client()
    deleted = 0
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if keys:
            client.delete_objects(Bucket=bucket, Delete={"Objects": keys})
            deleted += len(keys)
    return deleted


def put_jsonl(bucket: str, key: str, records: list[dict]) -> None:
    """JSON Lines: mỗi dòng một bản ghi — Spark đọc song song được, không cần parse cả file."""
    body = "\n".join(json.dumps(r, ensure_ascii=False) for r in records).encode("utf-8")
    s3_client().put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/x-ndjson")


def put_json(bucket: str, key: str, obj: dict) -> None:
    body = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
    s3_client().put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
