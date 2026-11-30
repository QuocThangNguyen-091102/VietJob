"""Tiện ích chung cho các Spark job."""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    # Cấu hình catalog/S3 nằm ở spark-defaults.conf của image -> job không cần lặp lại.
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parse_args(description: str, with_source: bool = True) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="Ngày xử lý YYYY-MM-DD")
    if with_source:
        parser.add_argument("--source", required=True, help="Tên nguồn, ví dụ: vietnamworks")
    return parser.parse_args()
