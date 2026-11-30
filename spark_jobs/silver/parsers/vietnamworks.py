"""Parser VietnamWorks: raw_json -> cột chung.

Chỉ khai báo những trường cần dùng (~20/117 trường) trong schema của from_json.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

RAW_SCHEMA = T.StructType(
    [
        T.StructField("jobId", T.LongType()),
        T.StructField("jobTitle", T.StringType()),
        T.StructField("jobUrl", T.StringType()),
        T.StructField("companyId", T.LongType()),
        T.StructField("companyName", T.StringType()),
        T.StructField("companySize", T.StringType()),
        T.StructField("jobLevel", T.StringType()),
        T.StructField("yearsOfExperience", T.IntegerType()),
        T.StructField("isSalaryVisible", T.BooleanType()),
        T.StructField("salaryMin", T.DoubleType()),
        T.StructField("salaryMax", T.DoubleType()),
        T.StructField("salaryCurrency", T.StringType()),
        T.StructField("salaryPeriodId", T.IntegerType()),
        T.StructField("skills", T.ArrayType(T.StructType([T.StructField("skillName", T.StringType())]))),
        T.StructField(
            "workingLocations", T.ArrayType(T.StructType([T.StructField("cityNameVI", T.StringType())]))
        ),
        T.StructField(
            "jobFunction",
            T.StructType(
                [T.StructField("children", T.ArrayType(T.StructType([T.StructField("name", T.StringType())])))]
            ),
        ),
        T.StructField("jobDescription", T.StringType()),
        T.StructField("jobRequirement", T.StringType()),
        T.StructField("approvedOn", T.StringType()),
        T.StructField("expiredOn", T.StringType()),
        T.StructField("lastUpdatedOn", T.StringType()),
    ]
)


def _ts(col: Column) -> Column:
    # "2026-11-23T15:54:45+07:00" -> timestamp (Spark tự hiểu ISO-8601 có offset)
    return F.to_timestamp(col)


def parse(bronze: DataFrame) -> DataFrame:
    j = F.from_json("raw_json", RAW_SCHEMA).alias("j")
    df = bronze.select("crawl_date", j)
    return df.select(
        "crawl_date",
        F.col("j.jobId").cast("string").alias("source_job_id"),
        F.col("j.jobUrl").alias("job_url"),
        F.col("j.jobTitle").alias("title"),
        F.col("j.companyId").cast("string").alias("company_source_id"),
        F.col("j.companyName").alias("company_name"),
        F.col("j.companySize").alias("company_size"),
        # Một tin có thể thuộc nhiều nhóm nghề con; lấy nhóm đầu tiên làm nhóm chính
        F.element_at("j.jobFunction.children.name", 1).alias("job_function"),
        F.col("j.jobLevel").alias("job_level_raw"),
        F.col("j.yearsOfExperience").alias("years_experience_raw"),
        F.col("j.isSalaryVisible").alias("salary_visible"),
        F.col("j.salaryMin").alias("salary_min_raw"),
        F.col("j.salaryMax").alias("salary_max_raw"),
        F.col("j.salaryCurrency").alias("salary_currency"),
        F.when(F.col("j.salaryPeriodId") == 2, "year").otherwise("month").alias("salary_period"),
        F.col("j.skills.skillName").alias("skills_raw"),
        F.col("j.workingLocations.cityNameVI").alias("cities_raw"),
        F.col("j.jobDescription").alias("description_html"),
        F.col("j.jobRequirement").alias("requirement_html"),
        _ts(F.col("j.approvedOn")).alias("posted_at"),
        _ts(F.col("j.expiredOn")).alias("expires_at"),
        _ts(F.col("j.lastUpdatedOn")).alias("source_updated_at"),
    )
