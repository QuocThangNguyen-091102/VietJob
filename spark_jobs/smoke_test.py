"""Smoke test giai đoạn 0: kiểm tra Spark <-> Hive Metastore <-> MinIO <-> Iceberg.

Chạy:
    docker compose exec spark spark-submit spark_jobs/smoke_test.py

Sau đó kiểm tra phía Trino đọc được cùng bảng:
    docker compose exec trino trino --execute "SELECT * FROM iceberg.smoke.hello ORDER BY id"
"""

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("vietjob-smoke-test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS smoke")
spark.sql(
    """
    CREATE TABLE IF NOT EXISTS smoke.hello (
        id          INT,
        source      STRING,
        title       STRING,
        crawled_at  TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (source)
    """
)

# MERGE INTO thay vì INSERT -> chạy lại bao nhiêu lần cũng không sinh bản ghi trùng (idempotent).
spark.sql(
    """
    MERGE INTO smoke.hello AS t
    USING (
        SELECT * FROM VALUES
            (1, 'topcv',        'Data Engineer',     current_timestamp()),
            (2, 'itviec',       'Backend Developer', current_timestamp()),
            (3, 'vietnamworks', 'Data Analyst',      current_timestamp())
        AS v(id, source, title, crawled_at)
    ) AS s
    ON t.id = s.id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """
)

print("\n=== Dữ liệu bảng smoke.hello ===")
spark.table("smoke.hello").orderBy("id").show(truncate=False)

print("=== Lịch sử snapshot (Iceberg time travel) ===")
spark.sql(
    "SELECT snapshot_id, committed_at, operation FROM smoke.hello.snapshots ORDER BY committed_at"
).show(truncate=False)

location = spark.sql("DESCRIBE TABLE EXTENDED smoke.hello").filter("col_name = 'Location'").first()
print(f"Location trên MinIO: {location.data_type if location else '?'}")

spark.stop()
