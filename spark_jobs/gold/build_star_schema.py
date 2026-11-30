"""Silver -> Gold: Star Schema phục vụ phân tích.

    fact_job_posting ─┬─ dim_company
                      ├─ dim_date (posted / expires / first_seen / last_seen)
                      ├─ bridge_job_skill ── dim_skill        (nhiều-nhiều)
                      └─ bridge_job_location ── dim_location  (nhiều-nhiều)

Gold được dựng lại toàn bộ mỗi lần chạy (createOrReplace): dữ liệu vài nghìn đến vài trăm
nghìn dòng nên rebuild rẻ, đơn giản và luôn nhất quán; Iceberg vẫn giữ snapshot cũ để time travel.
Khi dữ liệu lớn hơn nhiều mới cần chuyển sang cập nhật tăng dần.

Chạy: spark-submit spark_jobs/gold/build_star_schema.py --date 2026-11-30
  --date: ngày "tính đến" — tin có last_seen_date = ngày này và chưa hết hạn được coi là đang tuyển.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from spark_jobs.common.spark import get_spark, parse_args

SILVER_TABLE = "silver.job_postings"


def date_key(col: Column) -> Column:
    return F.date_format(col, "yyyyMMdd").cast("int")


def name_key(col: Column) -> Column:
    """Khóa theo tên: không phân biệt hoa/thường, khoảng trắng thừa."""
    return F.md5(F.lower(F.regexp_replace(F.trim(col), r"\s+", " ")))


def write(df: DataFrame, table: str, comment: str) -> int:
    df.writeTo(f"gold.{table}").using("iceberg").tableProperty("comment", comment).createOrReplace()
    count = df.sparkSession.table(f"gold.{table}").count()
    print(f"[gold] gold.{table}: {count} dòng")
    return count


def build_dim_date(silver: DataFrame) -> DataFrame:
    bounds = silver.select(
        F.least(F.min(F.to_date("posted_at")), F.min("first_seen_date")).alias("lo"),
        F.greatest(F.max(F.to_date("expires_at")), F.max("last_seen_date")).alias("hi"),
    )
    days = bounds.select(F.explode(F.sequence("lo", "hi")).alias("date"))
    return days.select(
        date_key(F.col("date")).alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.weekofyear("date").alias("week_of_year"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def build_dim_company(silver: DataFrame) -> DataFrame:
    # Gộp công ty theo tên chuẩn hóa -> cùng công ty trên nhiều nguồn là một dòng
    named = silver.filter(F.col("company_name").isNotNull())
    return named.groupBy(name_key(F.col("company_name")).alias("company_key")).agg(
        F.max_by("company_name", "source_updated_at").alias("company_name"),
        F.max_by("company_size", F.when(F.col("company_size").isNotNull(), F.col("source_updated_at"))).alias(
            "company_size"
        ),
        F.array_sort(F.collect_set("source")).alias("sources"),
        F.count("*").alias("total_postings"),
    )


def build_skill(silver: DataFrame) -> tuple[DataFrame, DataFrame]:
    exploded = silver.select("job_key", F.explode("skills").alias("skill_name")).withColumn(
        "skill_key", name_key(F.col("skill_name"))
    )
    # Tên hiển thị = cách viết phổ biến nhất của kỹ năng
    dim = exploded.groupBy("skill_key").agg(
        F.mode("skill_name").alias("skill_name"),
        F.countDistinct("job_key").alias("total_postings"),
    )
    bridge = exploded.select("job_key", "skill_key").distinct()
    return dim, bridge


def build_location(silver: DataFrame) -> tuple[DataFrame, DataFrame]:
    exploded = silver.select("job_key", F.explode("cities").alias("city")).withColumn(
        "location_key", name_key(F.col("city"))
    )
    dim = exploded.groupBy("location_key").agg(F.first("city").alias("city"))
    bridge = exploded.select("job_key", "location_key").distinct()
    return dim, bridge


def build_fact(silver: DataFrame, as_of) -> DataFrame:
    salary_mid = (
        F.when(F.col("salary_min_vnd").isNotNull() & F.col("salary_max_vnd").isNotNull(),
               (F.col("salary_min_vnd") + F.col("salary_max_vnd")) / 2)
        .otherwise(F.coalesce("salary_min_vnd", "salary_max_vnd"))
    )
    is_active = (F.col("last_seen_date") == F.lit(as_of)) & (
        F.col("expires_at").isNull() | (F.to_date("expires_at") >= F.lit(as_of))
    )
    return silver.select(
        "job_key",
        "source",
        "source_job_id",
        "title",
        F.when(F.col("company_name").isNotNull(), name_key(F.col("company_name"))).alias("company_key"),
        "job_function",
        "job_level",
        "years_experience",
        date_key(F.col("posted_at")).alias("posted_date_key"),
        date_key(F.col("expires_at")).alias("expires_date_key"),
        date_key(F.col("first_seen_date")).alias("first_seen_date_key"),
        date_key(F.col("last_seen_date")).alias("last_seen_date_key"),
        "is_salary_visible",
        "salary_min_vnd",
        "salary_max_vnd",
        F.round(salary_mid, -3).alias("salary_mid_vnd"),
        F.size("skills").alias("skill_count"),
        is_active.alias("is_active"),
        (F.datediff("last_seen_date", "first_seen_date") + 1).alias("days_observed"),
        "job_url",
    )


def main() -> None:
    args = parse_args("Silver -> Gold star schema", with_source=False)
    spark = get_spark("gold-star-schema")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS gold")

    silver = spark.table(SILVER_TABLE).cache()
    if silver.isEmpty():
        raise SystemExit("silver.job_postings trống — chạy silver trước")

    dim_skill, bridge_skill = build_skill(silver)
    dim_location, bridge_location = build_location(silver)

    write(build_dim_date(silver), "dim_date", "Dimension ngày")
    write(build_dim_company(silver), "dim_company", "Dimension công ty (gộp theo tên chuẩn hóa)")
    write(dim_skill, "dim_skill", "Dimension kỹ năng")
    write(dim_location, "dim_location", "Dimension tỉnh/thành")
    write(bridge_skill, "bridge_job_skill", "Bridge tin tuyển dụng - kỹ năng")
    write(bridge_location, "bridge_job_location", "Bridge tin tuyển dụng - địa điểm")
    fact_rows = write(build_fact(silver, args.date), "fact_job_posting", "Fact: mỗi dòng một tin tuyển dụng")

    active = spark.table("gold.fact_job_posting").filter("is_active").count()
    print(f"[gold] as_of={args.date}: {fact_rows} tin, {active} đang tuyển")
    spark.stop()


if __name__ == "__main__":
    main()
