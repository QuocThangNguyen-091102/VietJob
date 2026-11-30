"""Bronze -> silver.job_postings: parse, làm sạch, chuẩn hóa, loại trùng, MERGE (SCD type 1).

Mỗi tin tuyển dụng (source, source_job_id) là một dòng mang trạng thái mới nhất, kèm:
- first_seen_date / last_seen_date: ngày đầu tiên / gần nhất tin xuất hiện khi crawl
  -> biết tin nào còn đang tuyển, tin tồn tại bao lâu.

Chạy: spark-submit spark_jobs/silver/job_postings.py --source vietnamworks --date 2026-11-30
"""

from itertools import chain

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from spark_jobs.common import reference as ref
from spark_jobs.common.spark import get_spark, parse_args
from spark_jobs.silver.parsers import COMMON_COLUMNS, PARSERS

BRONZE_TABLE = "bronze.job_postings_raw"
TABLE = "silver.job_postings"

DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    job_key             STRING    COMMENT 'md5(source|source_job_id) — khóa duy nhất toàn hệ thống',
    source              STRING,
    source_job_id       STRING,
    job_url             STRING,
    title               STRING,
    company_source_id   STRING,
    company_name        STRING    COMMENT 'NULL nếu tin ẩn danh',
    company_size        STRING,
    job_function        STRING,
    job_level           STRING    COMMENT 'Intern | Fresher | Experienced | Manager | Director',
    years_experience    INT       COMMENT 'NULL = không yêu cầu',
    is_salary_visible   BOOLEAN,
    salary_currency     STRING    COMMENT 'Đơn vị tiền gốc',
    salary_min_vnd      DOUBLE    COMMENT 'Lương tháng tối thiểu (VND), NULL nếu không công bố / "Tới X"',
    salary_max_vnd      DOUBLE    COMMENT 'Lương tháng tối đa (VND), NULL nếu không công bố / "Từ X"',
    skills              ARRAY<STRING> COMMENT 'Kỹ năng đã chuẩn hóa',
    cities              ARRAY<STRING> COMMENT 'Tỉnh/thành đã chuẩn hóa',
    description         STRING    COMMENT 'Mô tả công việc (đã bỏ HTML)',
    requirements        STRING    COMMENT 'Yêu cầu ứng viên (đã bỏ HTML)',
    posted_at           TIMESTAMP,
    expires_at          TIMESTAMP,
    source_updated_at   TIMESTAMP,
    first_seen_date     DATE,
    last_seen_date      DATE,
    updated_at          TIMESTAMP COMMENT 'Thời điểm dòng được ghi vào Silver'
)
USING iceberg
PARTITIONED BY (source)
COMMENT 'Silver: tin tuyển dụng đã làm sạch, mỗi tin một dòng (trạng thái mới nhất)'
"""


def literal_map(mapping: dict) -> Column:
    return F.create_map(*[F.lit(x) for x in chain(*mapping.items())])


def lookup(mapping: Column, value: Column) -> Column:
    """Tra bảng theo lower(trim(value)); không có trong bảng thì giữ nguyên giá trị đã trim."""
    cleaned = F.trim(value)
    return F.coalesce(F.element_at(mapping, F.lower(cleaned)), cleaned)


def html_to_text(col: Column) -> Column:
    text = F.regexp_replace(col, r"(?i)<br\s*/?>|</p>|</li>", "\n")
    text = F.regexp_replace(text, r"<[^>]+>", " ")
    for entity, char in {"&nbsp;": " ", "&amp;": "&", "&lt;": "<", "&gt;": ">", "&quot;": '"', "&#39;": "'"}.items():
        text = F.regexp_replace(text, entity, char)
    text = F.regexp_replace(text, r"[ \t]+", " ")
    text = F.regexp_replace(text, r"\s*\n\s*", "\n")
    return F.nullif(F.trim(text), F.lit(""))


def clean_array(arr: Column, mapping: Column) -> Column:
    """Chuẩn hóa từng phần tử, bỏ rỗng, bỏ trùng."""
    normalized = F.transform(arr, lambda x: lookup(mapping, x))
    return F.array_distinct(F.filter(normalized, lambda x: x.isNotNull() & (x != "")))


def monthly_vnd(amount: Column) -> Column:
    """Quy đổi về lương THÁNG bằng VND; 0 nghĩa là không có giá trị (ví dụ 'Tới 30tr' có min = 0).

    Sửa hai lỗi nhập liệu hay gặp (quan sát từ dữ liệu thật):
    - Chọn USD nhưng nhập số VND ("$ 30tr-50tr"): USD >= 100.000/tháng là phi thực tế -> coi là VND.
    - Chọn VND nhưng nhập theo đơn vị triệu ("18-30 ₫"): VND < 1.000 -> nhân 1.000.000.
    """
    currency = F.col("salary_currency")
    in_vnd = (
        F.when((currency == "USD") & (amount >= ref.USD_MISLABELED_THRESHOLD), amount)
        .when(currency == "USD", amount * F.lit(ref.USD_VND_RATE))
        .when(amount < 1000, amount * F.lit(1_000_000.0))
        .otherwise(amount)
    )
    per_month = F.when(F.col("salary_period") == "year", F.lit(12.0)).otherwise(F.lit(1.0))
    value = in_vnd / per_month
    in_range = value.between(ref.SALARY_MONTHLY_VND_MIN, ref.SALARY_MONTHLY_VND_MAX)
    return F.when(F.col("salary_visible") & (amount > 0) & in_range, F.round(value, -3))


def normalize(parsed: DataFrame, source: str) -> DataFrame:
    skill_map = literal_map(ref.SKILL_ALIASES)
    city_map = literal_map(ref.CITY_ALIASES)
    level_map = literal_map(ref.JOB_LEVEL_MAP)

    df = parsed.select(
        F.md5(F.concat_ws("|", F.lit(source), "source_job_id")).alias("job_key"),
        F.lit(source).alias("source"),
        "source_job_id",
        "job_url",
        F.trim("title").alias("title"),
        "company_source_id",
        F.nullif(F.trim("company_name"), F.lit("")).alias("company_name"),
        F.nullif(F.trim("company_size"), F.lit("")).alias("company_size"),
        "job_function",
        lookup(level_map, F.col("job_level_raw")).alias("job_level"),
        F.when(F.col("years_experience_raw") >= 0, F.col("years_experience_raw")).alias("years_experience"),
        F.coalesce("salary_visible", F.lit(False)).alias("is_salary_visible"),
        "salary_currency",
        monthly_vnd(F.col("salary_min_raw")).alias("salary_min_vnd"),
        monthly_vnd(F.col("salary_max_raw")).alias("salary_max_vnd"),
        clean_array(F.coalesce("skills_raw", F.array()), skill_map).alias("skills"),
        clean_array(F.coalesce("cities_raw", F.array()), city_map).alias("cities"),
        html_to_text(F.col("description_html")).alias("description"),
        html_to_text(F.col("requirement_html")).alias("requirements"),
        "posted_at",
        "expires_at",
        "source_updated_at",
        "crawl_date",
    )
    # min > max là dữ liệu nhập sai -> bỏ cả hai thay vì đoán
    # (tính cờ một lần trước, vì sau khi gán NULL cho min thì so sánh lại sẽ ra NULL)
    df = df.withColumn("_bad_range", F.coalesce(F.col("salary_min_vnd") > F.col("salary_max_vnd"), F.lit(False)))
    for c in ("salary_min_vnd", "salary_max_vnd"):
        df = df.withColumn(c, F.when(~F.col("_bad_range"), F.col(c)))
    df = df.drop("_bad_range")

    # Loại trùng trong cùng lô: giữ bản cập nhật mới nhất của mỗi tin
    latest = Window.partitionBy("source_job_id").orderBy(F.col("source_updated_at").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")


def merge_into_silver(spark, updates: DataFrame) -> None:
    updates.createOrReplaceTempView("silver_updates")
    data_cols = [c for c in updates.columns if c not in ("crawl_date", "job_key", "source", "source_job_id")]
    set_latest = ",\n            ".join(f"t.{c} = s.{c}" for c in data_cols)
    insert_cols = ["job_key", "source", "source_job_id", *data_cols, "first_seen_date", "last_seen_date", "updated_at"]
    insert_vals = [f"s.{c}" for c in ["job_key", "source", "source_job_id", *data_cols]]
    insert_vals += ["s.crawl_date", "s.crawl_date", "current_timestamp()"]

    # Nhánh 1: lô mới hơn hoặc bằng -> cập nhật toàn bộ thuộc tính.
    # Nhánh 2: lô cũ hơn (backfill) -> chỉ lùi first_seen_date, không ghi đè dữ liệu mới bằng dữ liệu cũ.
    spark.sql(
        f"""
        MERGE INTO {TABLE} t
        USING silver_updates s
        ON t.source = s.source AND t.source_job_id = s.source_job_id
        WHEN MATCHED AND s.crawl_date >= t.last_seen_date THEN UPDATE SET
            {set_latest},
            t.first_seen_date = least(t.first_seen_date, s.crawl_date),
            t.last_seen_date = s.crawl_date,
            t.updated_at = current_timestamp()
        WHEN MATCHED THEN UPDATE SET
            t.first_seen_date = least(t.first_seen_date, s.crawl_date)
        WHEN NOT MATCHED THEN INSERT ({", ".join(insert_cols)})
            VALUES ({", ".join(insert_vals)})
        """
    )


def print_quality_report(df: DataFrame) -> None:
    row = df.agg(
        F.count("*").alias("rows"),
        F.sum(F.col("is_salary_visible").cast("int")).alias("salary_visible"),
        F.sum(F.col("salary_min_vnd").isNotNull().cast("int")).alias("has_salary_min"),
        F.sum(F.col("salary_max_vnd").isNotNull().cast("int")).alias("has_salary_max"),
        F.sum((F.size("skills") == 0).cast("int")).alias("no_skills"),
        F.sum((F.size("cities") == 0).cast("int")).alias("no_city"),
        F.sum(F.col("company_name").isNull().cast("int")).alias("anonymous_company"),
        F.sum(F.col("job_level").isNull().cast("int")).alias("no_level"),
    ).first()
    print("[silver] chất lượng lô:", row.asDict())


def main() -> None:
    args = parse_args("Bronze -> Silver job postings")
    if args.source not in PARSERS:
        raise SystemExit(f"Chưa có parser cho nguồn '{args.source}'")

    spark = get_spark(f"silver-{args.source}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS silver")
    spark.sql(DDL)

    bronze = spark.table(BRONZE_TABLE).filter(
        (F.col("source") == args.source) & (F.col("crawl_date") == F.lit(args.date))
    )
    parsed = PARSERS[args.source](bronze)
    missing = set(COMMON_COLUMNS) - set(parsed.columns)
    if missing:
        raise SystemExit(f"Parser {args.source} thiếu cột: {sorted(missing)}")

    updates = normalize(parsed, args.source).cache()
    count = updates.count()
    if count == 0:
        raise SystemExit(f"Bronze không có dữ liệu cho {args.source} ngày {args.date} — chạy bronze trước")

    print_quality_report(updates)
    merge_into_silver(spark, updates)

    total = spark.table(TABLE).filter(F.col("source") == args.source).count()
    print(f"[silver] {args.source} {args.date}: merge {count} tin; tổng trong {TABLE}: {total}")
    spark.stop()


if __name__ == "__main__":
    main()
