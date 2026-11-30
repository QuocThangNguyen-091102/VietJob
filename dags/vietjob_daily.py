"""
### VietJob daily pipeline

Mỗi sáng: crawl tin tuyển dụng IT -> Bronze -> Silver -> Gold -> Postgres (Superset đọc).

```
check_spark ─► [vietnamworks: crawl ─► bronze ─► silver] ─► gold ─► marts ─► publish_serving
                [<nguồn khác>: crawl ─► bronze ─► silver] ─┘
```

- **crawl** (Python, chạy trong Airflow): gọi API nguồn, kiểm tra JSON Schema,
  ghi `s3://landing/...`; bản ghi lỗi vào `s3://quarantine/...`. Task fail nếu > 20% bản ghi lỗi.
- **bronze / silver / gold / marts** (Spark): `docker exec` vào container `spark`.
- **publish_serving** (Spark): copy Gold sang Postgres theo Blue/Green — dashboard không bị gián đoạn;
  nếu kiểm tra số dòng sai thì giữ nguyên dữ liệu cũ.
- Mọi bước idempotent theo ngày xử lý -> có thể **Clear** để chạy lại an toàn.

**Ngày xử lý** = ngày (giờ Việt Nam) của `run_after`, áp dụng cho cả run theo lịch lẫn run thủ công
(Airflow 3 không gán `logical_date` cho run thủ công nên không dùng macro `ds`).
Muốn xử lý lại một ngày cũ từ dữ liệu landing đã có: Trigger kèm param `process_date`
rồi chỉ chạy các task từ bronze trở đi (crawl luôn lấy dữ liệu hiện tại).

Yêu cầu: container spark đang chạy (`docker compose --profile compute up -d`).
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, TaskGroup, task

# Thêm nguồn: hiện thực crawler + parser Silver rồi thêm tên vào đây.
SOURCES = ["vietnamworks"]
SPARK_CONTAINER = os.environ.get("SPARK_CONTAINER", "vietjob-spark-1")
LOCAL_TZ = "Asia/Ho_Chi_Minh"

# Template ngày xử lý dùng chung cho mọi task (YYYY-MM-DD)
PROCESS_DATE = "{{ params.process_date or local_date(dag_run.run_after) }}"


def local_date(dt) -> str:
    return pendulum.instance(dt).in_timezone(LOCAL_TZ).to_date_string()


def spark_submit(task_id: str, job: str, args: str) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"docker exec {SPARK_CONTAINER} spark-submit spark_jobs/{job} {args}",
        execution_timeout=timedelta(minutes=30),
    )


with DAG(
    dag_id="vietjob_daily",
    description="Crawl tin tuyển dụng IT -> Bronze -> Silver -> Gold",
    schedule="0 7 * * *",  # 7h sáng giờ Việt Nam
    start_date=pendulum.datetime(2026, 11, 1, tz=LOCAL_TZ),
    catchup=False,  # không thể crawl ngược quá khứ -> không backfill tự động
    max_active_runs=1,
    user_defined_macros={"local_date": local_date},
    params={
        "process_date": Param(
            None, type=["null", "string"], format="date",
            description="Để trống = ngày hôm nay (giờ VN). Điền YYYY-MM-DD để xử lý lại ngày cũ.",
        ),
    },
    default_args={
        "owner": "vietjob",
        "retries": 1,
        "retry_delay": timedelta(minutes=3),
    },
    doc_md=__doc__,
    tags=["vietjob", "lakehouse"],
) as dag:
    check_spark = BashOperator(
        task_id="check_spark",
        bash_command=(
            f'[ -n "$(docker ps -q --filter name=^{SPARK_CONTAINER}$ --filter status=running)" ] '
            f'|| {{ echo "Container {SPARK_CONTAINER} chưa chạy: docker compose --profile compute up -d"; exit 1; }}'
        ),
        retries=0,
    )

    @task(retries=2, retry_delay=timedelta(minutes=5), execution_timeout=timedelta(minutes=20))
    def crawl(source: str, crawl_date: str) -> dict:
        # Import trong hàm: dag-processor parse DAG nhanh, không phụ thuộc thư viện crawler
        from crawlers.pipeline import run

        return run(source, crawl_date)

    gold = spark_submit("gold", "gold/build_star_schema.py", f"--date {PROCESS_DATE}")
    marts = spark_submit("marts", "gold/build_marts.py", f"--date {PROCESS_DATE}")
    publish = spark_submit("publish_serving", "serving/publish_postgres.py", f"--date {PROCESS_DATE}")
    gold >> marts >> publish

    for source in SOURCES:
        with TaskGroup(group_id=source) as source_group:
            crawled = crawl.override(task_id="crawl")(source, PROCESS_DATE)
            bronze = spark_submit(
                "bronze", "bronze/ingest_landing.py", f"--source {source} --date {PROCESS_DATE}"
            )
            silver = spark_submit(
                "silver", "silver/job_postings.py", f"--source {source} --date {PROCESS_DATE}"
            )
            crawled >> bronze >> silver
        check_spark >> source_group >> gold
