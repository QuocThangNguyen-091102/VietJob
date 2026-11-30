# Hướng dẫn chạy môi trường local

## Yêu cầu

- Docker Desktop (WSL2 backend), Docker Compose v2
- RAM: cấp cho Docker tối thiểu ~6 GB (khuyến nghị 8–9 GB khi bật thêm Airflow/Superset)

### Giới hạn RAM cho WSL2

Tạo/sửa file `%UserProfile%\.wslconfig`:

```ini
[wsl2]
memory=8GB
swap=4GB
```

Sau đó chạy `wsl --shutdown` và mở lại Docker Desktop.

## Khởi động

```bash
cp .env.example .env          # rồi đổi các mật khẩu change-me-*
docker compose --profile compute build

# Lõi: MinIO + Postgres + Hive Metastore
docker compose up -d

# Thêm Spark + Trino
docker compose --profile compute up -d

# Thêm Airflow (cần profile compute để DAG gọi được Spark)
docker compose --profile compute --profile orchestration up -d

# Thêm Superset
docker compose --profile compute --profile orchestration --profile serving up -d
```

**Lần đầu tiên:** sau khi pipeline publish dữ liệu thành công (xem mục "Chạy pipeline"), tạo dashboard:

```bash
docker compose exec superset python /app/vietjob/bootstrap_dashboard.py          # --force để tạo lại
```

| Service | URL | Ghi chú |
|---|---|---|
| MinIO Console | http://localhost:9001 | đăng nhập bằng `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| MinIO S3 API | http://localhost:9000 | |
| Trino UI | http://localhost:8080 | user bất kỳ |
| Airflow UI | http://localhost:8081 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| Superset | http://localhost:8088/superset/dashboard/vietjob-market/ | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` |
| Spark UI | http://localhost:4040 | chỉ có khi job đang chạy |
| Postgres | localhost:5432 | DB: `metastore`, `airflow`, `superset`, `serving` |
| Hive Metastore | thrift://localhost:9083 | |

## Kiểm tra (smoke test)

```bash
# Spark tạo bảng Iceberg smoke.hello và ghi 3 dòng (MERGE INTO -> chạy lại không trùng)
docker compose exec spark spark-submit spark_jobs/smoke_test.py

# Trino đọc cùng bảng đó qua Hive Metastore
docker compose exec trino trino --execute "SELECT * FROM iceberg.smoke.hello ORDER BY id"
```

Kết quả mong đợi: cả hai đều thấy 3 dòng; file Parquet nằm trong `lakehouse/warehouse/smoke.db/hello/` trên MinIO Console.

## Chạy pipeline

**Qua Airflow (khuyến nghị):** mở http://localhost:8081, bật DAG `vietjob_daily` (mặc định chạy 7h sáng),
hoặc bấm **Trigger** để chạy ngay. Cần **Clear** một task để chạy lại: mọi bước đều idempotent theo ngày.
Xử lý lại một ngày cũ: Trigger với param `process_date = YYYY-MM-DD`.

**Chạy tay từng bước** (để debug):

```bash
# 1. Crawl -> landing/quarantine (chạy trên host)
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt
set -a; . ./.env; set +a
export AWS_ACCESS_KEY_ID=$MINIO_ROOT_USER AWS_SECRET_ACCESS_KEY=$MINIO_ROOT_PASSWORD
.venv/Scripts/python -m crawlers --source vietnamworks --date 2026-11-30

# 2-4. Bronze -> Silver -> Gold
docker compose exec spark spark-submit spark_jobs/bronze/ingest_landing.py --source vietnamworks --date 2026-11-30
docker compose exec spark spark-submit spark_jobs/silver/job_postings.py  --source vietnamworks --date 2026-11-30
docker compose exec spark spark-submit spark_jobs/gold/build_star_schema.py --date 2026-11-30
docker compose exec spark spark-submit spark_jobs/gold/build_marts.py      --date 2026-11-30
docker compose exec spark spark-submit spark_jobs/serving/publish_postgres.py --date 2026-11-30
```

**Test:** `.venv/Scripts/python -m pytest`

## Dừng / reset

```bash
P="--profile compute --profile orchestration --profile serving"
docker compose $P stop     # dừng, giữ dữ liệu
docker compose $P down     # xóa container, giữ volume
docker compose $P down -v  # XÓA toàn bộ dữ liệu (MinIO, Postgres, log Airflow) -> init lại từ đầu
```

## Lỗi thường gặp

- **Git Bash báo `C:/Program Files/Git/opt/...: no such file`**: Git Bash tự đổi đường dẫn bắt đầu bằng `/`.
  Thêm `MSYS_NO_PATHCONV=1` trước lệnh, hoặc dùng PowerShell.
- **Đổi mật khẩu trong `.env` nhưng Postgres không nhận**: script tạo user/database chỉ chạy khi volume còn trống.
  Dùng `down -v` (mất dữ liệu) hoặc tự `ALTER USER` trong Postgres.
- **Sửa file `.sh` trên Windows rồi container báo `bad interpreter`**: file bị đổi sang CRLF.
  `.gitattributes` đã ép LF; nếu vẫn lỗi, đổi line ending về LF trong editor.

## Các quyết định kỹ thuật

- **MinIO image `pgsty/minio`**: MinIO Inc. ngừng phát hành image cộng đồng trên Docker Hub (2025);
  `pgsty/minio` là bản fork tiếp tục build từ mã nguồn AGPL, giữ nguyên S3 API và Console.
- **Hive Metastore 3.1.3, không phải 4.x**: Spark 3.5 dùng client Hive 2.3.9 để nói chuyện với metastore;
  HMS 4.x đã bỏ một số Thrift API cũ mà client này gọi, còn HMS 3.x tương thích ổn định.
- **Image Hive tự build**: thay driver Postgres cũ (không hỗ trợ scram-sha-256), đưa `hadoop-aws` vào classpath,
  và thay entrypoint gốc (vốn `initSchema` mỗi lần start nên lỗi khi restart).
- **Spark local mode**: một JVM đóng cả driver lẫn executor — đủ cho khối lượng tin tuyển dụng, tiết kiệm 2–3 GB RAM so với cluster.
- **Airflow 3.3 + LocalExecutor**: không cần Celery/Redis; task chạy trong scheduler. Không bật triggerer vì chưa dùng deferrable operator.
- **Airflow gọi Spark bằng `docker exec`**: không phải cài Java/Spark vào image Airflow, code job được mount sẵn vào container spark.
  Đánh đổi là phải mount `docker.sock` (Airflow có quyền điều khiển Docker), chỉ chấp nhận được ở môi trường dev local.
  Production sẽ dùng SparkKubernetesOperator / EMR / Spark Connect.
- **Superset 6.1 tự build**: image chính thức không kèm driver Postgres từ bản 4.x, nên phải cài thêm `psycopg2-binary`.
  Dashboard được tạo bằng script gọi REST API ([superset/bootstrap_dashboard.py](../superset/bootstrap_dashboard.py)), có version trong git.
- **Run thủ công trong Airflow 3 không có `logical_date`**: DAG lấy ngày xử lý từ `dag_run.run_after` (giờ VN) thay vì `{{ ds }}`.
- **Iceberg dùng `S3FileIO`** (AWS SDK v2) cho bảng lakehouse; **S3A** (Hadoop) chỉ dùng để đọc file JSON thô ở bucket `landing`.
