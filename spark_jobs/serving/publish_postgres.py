"""Publish Gold (Iceberg) -> Postgres theo mô hình Blue/Green.

Postgres database `serving`:
    serving_blue.*   ┐ hai bản sao dữ liệu; mỗi lần publish ghi vào bản ĐANG KHÔNG dùng
    serving_green.*  ┘
    analytics.*      view trỏ vào bản đang dùng — Superset / ứng dụng chỉ đọc schema này
    serving_meta.state  slot đang active, thời điểm publish, số dòng

Quy trình:
    1. Xác định slot đích = slot không active.
    2. Ghi toàn bộ bảng Gold vào slot đích (người dùng vẫn đọc slot cũ, không bị ảnh hưởng).
    3. Kiểm tra số dòng trong Postgres khớp Iceberg. Sai -> dừng, không chuyển.
    4. Một transaction: tạo lại toàn bộ view analytics.* trỏ sang slot đích + cập nhật state.
       DDL của Postgres có tính transaction -> người dùng thấy dữ liệu cũ hoặc mới, không bao giờ thấy nửa vời.
Rollback: chạy lại bước 4 với slot cũ (dữ liệu cũ vẫn còn nguyên ở slot đó).

Chạy: spark-submit spark_jobs/serving/publish_postgres.py --date 2026-11-30
"""

import json
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark_jobs.common.spark import get_spark, parse_args

JDBC_URL = os.environ.get("SERVING_DB_URL", "jdbc:postgresql://postgres:5432/serving")
DB_USER = os.environ.get("SERVING_DB_USER", "serving")
DB_PASSWORD = os.environ["SERVING_DB_PASSWORD"]

SLOTS = ("serving_blue", "serving_green")
PUBLIC_SCHEMA = "analytics"
META_TABLE = "serving_meta.state"

TABLES = [
    "dim_date", "dim_company", "dim_skill", "dim_location",
    "fact_job_posting", "bridge_job_skill", "bridge_job_location",
    "mart_overview", "mart_skill_demand", "mart_location_demand", "mart_salary_by_level",
    "mart_job_function", "mart_top_companies", "mart_daily_postings",
]


class Postgres:
    """Kết nối JDBC qua JVM của Spark -> không cần cài thêm thư viện Python (psycopg2)."""

    def __init__(self, spark):
        self.conn = spark._jvm.java.sql.DriverManager.getConnection(JDBC_URL, DB_USER, DB_PASSWORD)

    def execute(self, *statements: str) -> None:
        stmt = self.conn.createStatement()
        try:
            for sql in statements:
                stmt.execute(sql)
        finally:
            stmt.close()

    def scalar(self, sql: str):
        stmt = self.conn.createStatement()
        try:
            rs = stmt.executeQuery(sql)
            return rs.getObject(1) if rs.next() else None
        finally:
            stmt.close()

    def transaction(self, *statements: str) -> None:
        self.conn.setAutoCommit(False)
        try:
            self.execute(*statements)
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            self.conn.setAutoCommit(True)

    def close(self) -> None:
        self.conn.close()


def flatten_arrays(df: DataFrame) -> DataFrame:
    """Mảng -> chuỗi phân tách bằng dấu phẩy, để công cụ BI nào cũng đọc được."""
    for field in df.schema.fields:
        if isinstance(field.dataType, T.ArrayType):
            df = df.withColumn(field.name, F.array_join(F.col(field.name), ", "))
    return df


def main() -> None:
    args = parse_args("Publish Gold -> Postgres (Blue/Green)", with_source=False)
    spark = get_spark("serving-publish")
    pg = Postgres(spark)

    pg.execute(
        *(f"CREATE SCHEMA IF NOT EXISTS {s}" for s in (*SLOTS, PUBLIC_SCHEMA, "serving_meta")),
        f"""CREATE TABLE IF NOT EXISTS {META_TABLE} (
                id            INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
                active_slot   TEXT NOT NULL,
                as_of_date    DATE NOT NULL,
                published_at  TIMESTAMPTZ NOT NULL,
                row_counts    JSONB NOT NULL
            )""",
    )
    active = pg.scalar(f"SELECT active_slot FROM {META_TABLE}")
    target = SLOTS[1] if active == SLOTS[0] else SLOTS[0]
    print(f"[serving] slot đang active: {active or '(chưa có)'} -> ghi vào: {target}")

    # 2. Ghi vào slot đích
    expected = {}
    props = {"user": DB_USER, "password": DB_PASSWORD, "driver": "org.postgresql.Driver"}
    for table in TABLES:
        df = flatten_arrays(spark.table(f"gold.{table}")).cache()
        expected[table] = df.count()
        df.write.jdbc(JDBC_URL, f"{target}.{table}", mode="overwrite", properties=props)
        df.unpersist()

    # 3. Kiểm tra trước khi chuyển
    mismatches = {}
    for table, count in expected.items():
        actual = pg.scalar(f"SELECT count(*) FROM {target}.{table}")
        if int(actual) != count:
            mismatches[table] = {"iceberg": count, "postgres": int(actual)}
    if mismatches:
        raise SystemExit(f"[serving] Số dòng không khớp, KHÔNG chuyển slot: {mismatches}")
    if expected["fact_job_posting"] == 0:
        raise SystemExit("[serving] fact_job_posting trống, KHÔNG chuyển slot")

    # 4. Chuyển slot: DROP + CREATE (thay vì CREATE OR REPLACE) để chịu được thay đổi cột
    swap = []
    for table in TABLES:
        swap += [
            f"DROP VIEW IF EXISTS {PUBLIC_SCHEMA}.{table}",
            f"CREATE VIEW {PUBLIC_SCHEMA}.{table} AS SELECT * FROM {target}.{table}",
        ]
    counts_json = json.dumps(expected).replace("'", "''")
    swap.append(
        f"""INSERT INTO {META_TABLE} (id, active_slot, as_of_date, published_at, row_counts)
            VALUES (1, '{target}', DATE '{args.date.isoformat()}', now(), '{counts_json}'::jsonb)
            ON CONFLICT (id) DO UPDATE SET active_slot = EXCLUDED.active_slot,
                as_of_date = EXCLUDED.as_of_date, published_at = EXCLUDED.published_at,
                row_counts = EXCLUDED.row_counts"""
    )
    pg.transaction(*swap)
    pg.close()

    print(f"[serving] đã chuyển {PUBLIC_SCHEMA}.* -> {target}: {expected}")
    spark.stop()


if __name__ == "__main__":
    main()
