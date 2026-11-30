"""Landing (JSON Lines trên MinIO) -> bronze.job_postings_raw (Iceberg).

Bronze giữ NGUYÊN chuỗi JSON thô (schema-on-read) cộng metadata nạp dữ liệu:
- Nguồn đổi cấu trúc cũng không làm hỏng Bronze; chỉ parser ở Silver cần sửa.
- Có thể chạy lại Silver/Gold từ Bronze mà không phải crawl lại.
Một bảng dùng chung cho mọi nguồn, partition theo (source, crawl_date).

Chạy: spark-submit spark_jobs/bronze/ingest_landing.py --source vietnamworks --date 2026-11-30
"""

import os

from pyspark.sql import functions as F

from spark_jobs.common.spark import get_spark, parse_args

TABLE = "bronze.job_postings_raw"
LANDING_BUCKET = os.environ.get("LANDING_BUCKET", "landing")
# Đường dẫn JSON tới mã định danh bản ghi trong dữ liệu thô của từng nguồn
SOURCE_ID_PATH = {
    "vietnamworks": "$.jobId",
}


def main() -> None:
    args = parse_args("Ingest landing JSONL into Bronze")
    if args.source not in SOURCE_ID_PATH:
        raise SystemExit(f"Chưa khai báo SOURCE_ID_PATH cho nguồn '{args.source}'")

    spark = get_spark(f"bronze-{args.source}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS bronze")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            source            STRING    COMMENT 'Tên nguồn crawl',
            source_record_id  STRING    COMMENT 'Mã tin tuyển dụng phía nguồn',
            raw_json          STRING    COMMENT 'Bản ghi thô nguyên trạng',
            record_hash       STRING    COMMENT 'SHA-256 của raw_json, dùng phát hiện thay đổi',
            source_file       STRING    COMMENT 'File landing chứa bản ghi',
            crawl_date        DATE      COMMENT 'Ngày crawl (partition)',
            ingested_at       TIMESTAMP COMMENT 'Thời điểm nạp vào Bronze'
        )
        USING iceberg
        PARTITIONED BY (source, crawl_date)
        COMMENT 'Bronze: tin tuyển dụng thô từ mọi nguồn'
        """
    )

    path = f"s3a://{LANDING_BUCKET}/{args.source}/dt={args.date.isoformat()}/part-*.jsonl"
    # Đọc dạng text (mỗi dòng một bản ghi) thay vì spark.read.json: giữ nguyên chuỗi gốc,
    # không để Spark tự suy luận schema hay âm thầm biến dòng hỏng thành _corrupt_record.
    raw = spark.read.text(path)

    bronze = raw.select(
        F.lit(args.source).alias("source"),
        F.get_json_object("value", SOURCE_ID_PATH[args.source]).alias("source_record_id"),
        F.col("value").alias("raw_json"),
        F.sha2("value", 256).alias("record_hash"),
        F.col("_metadata.file_path").alias("source_file"),
        F.lit(args.date).cast("date").alias("crawl_date"),
        F.current_timestamp().alias("ingested_at"),
    )

    missing_id = bronze.filter(F.col("source_record_id").isNull()).count()
    if missing_id:
        raise SystemExit(f"{missing_id} bản ghi không có mã định danh — kiểm tra schema landing")

    # Ghi đè đúng partition (source, crawl_date) đang xử lý -> chạy lại không sinh trùng.
    bronze.writeTo(TABLE).overwritePartitions()

    written = spark.table(TABLE).filter(
        (F.col("source") == args.source) & (F.col("crawl_date") == F.lit(args.date))
    ).count()
    print(f"[bronze] {args.source} {args.date}: {written} bản ghi -> {TABLE}")
    spark.stop()


if __name__ == "__main__":
    main()
