# VietJob: Data Lakehouse phân tích thị trường tuyển dụng IT Việt Nam

Pipeline tự động: mỗi sáng thu thập tin tuyển dụng IT, xử lý qua kiến trúc Medallion trên lakehouse (Spark + Apache Iceberg), rồi phục vụ dashboard phân tích thị trường.

![Dashboard](docs/images/dashboard.png)

## Kiến trúc

```
VietnamWorks API ─► Crawler (Python) ─► JSON Schema ─┬─► MinIO landing/      (hợp lệ)
                    [Airflow 07:00]                  └─► MinIO quarantine/   (lỗi + lý do)
                                                               │
                         ┌───────────── Spark + Apache Iceberg (Hive Metastore) ─────────────┐
                         │  Bronze ──────────► Silver ──────────► Gold                       │
                         │  JSON thô,          làm sạch, chuẩn hóa,  star schema + marts     │
                         │  schema-on-read     MERGE (SCD1)                                  │
                         └───────────────────────────────────────────┬───────────────────────┘
                                         │                           │
                                       Trino            Postgres (Blue/Green) ─► Superset
                                   (SQL ad-hoc)
```

| Thành phần | Công nghệ |
|---|---|
| Thu thập | Python (requests), JSON Schema |
| Lưu trữ | MinIO (S3-compatible) |
| Table format / catalog | Apache Iceberg 1.8, Hive Metastore 3.1 |
| Xử lý | Apache Spark 3.5 |
| Truy vấn | Trino |
| Điều phối | Apache Airflow 3.3 |
| Serving / BI | PostgreSQL 16, Apache Superset 6.1 |
| Hạ tầng | Docker Compose (chạy trong khoảng 6 GB RAM) |

## Các điểm kỹ thuật chính

- **Idempotent ở mọi tầng.** Có thể chạy lại bất kỳ ngày nào mà không sinh dữ liệu trùng:
  - Landing: ghi đè partition của ngày.
  - Bronze: `overwritePartitions`.
  - Silver: `MERGE INTO` theo khóa nghiệp vụ.
  - Gold: dựng lại toàn bộ từ Silver.
- **Kiểm tra dữ liệu ngay từ đầu vào.** Bản ghi sai schema được tách sang quarantine kèm lý do lỗi. Pipeline dừng nếu hơn 20% bản ghi lỗi, vì đó là dấu hiệu nguồn đổi cấu trúc dữ liệu.
- **Bronze lưu nguyên JSON thô.** Khi nguồn đổi cấu trúc, chỉ cần sửa parser ở Silver, không phải crawl lại.
- **Chuẩn hóa dựa trên dữ liệu thật:**
  - Lương được quy về VND/tháng, kể cả lương ghi bằng USD hoặc theo năm.
  - Tự sửa lỗi nhập liệu: số tiền VND nhưng chọn đơn vị USD, hoặc ghi theo đơn vị triệu.
  - Gộp kỹ năng trùng nghĩa giữa tiếng Việt và tiếng Anh ("Phân tích dữ liệu" = "Data Analysis").
  - Theo dõi `first_seen` / `last_seen` để biết tin nào còn đang tuyển.
- **Blue/Green serving.** Dữ liệu mới được ghi vào schema đang không dùng, kiểm tra số dòng khớp, rồi mới chuyển view trong một transaction. Dashboard không bao giờ thấy dữ liệu đang ghi dở, và có thể rollback tức thì.
- **Dashboard-as-code.** Dashboard Superset được tạo bằng script gọi REST API, có version trong git.

## Chạy thử

```bash
cp .env.example .env    # đổi các mật khẩu change-me-*
docker compose --profile compute --profile orchestration --profile serving up -d
```

1. Mở Airflow tại http://localhost:8081 → bật và trigger DAG `vietjob_daily` (khoảng 2 phút).
2. Tạo dashboard: `docker compose exec superset python /app/vietjob/bootstrap_dashboard.py`
3. Mở dashboard tại http://localhost:8088/superset/dashboard/vietjob-market/

Chi tiết: [docs/setup.md](docs/setup.md). Sơ đồ kiến trúc dữ liệu, ERD star schema và quy tắc chuẩn hóa: [docs/data-model.md](docs/data-model.md).

## Cấu trúc thư mục

```
crawlers/      crawler theo nguồn, kiểm tra schema, ghi MinIO
schemas/       JSON Schema hợp đồng dữ liệu đầu vào
spark_jobs/    bronze/ silver/ gold/ serving/ + common/ (bảng chuẩn hóa)
dags/          Airflow DAG
superset/      dashboard-as-code
docker/        Dockerfile và cấu hình từng service
tests/         pytest
docs/          hướng dẫn và mô hình dữ liệu
```

## Lộ trình

- [x] MVP: VietnamWorks → lakehouse → dashboard, chạy tự động hằng ngày
- [ ] Thêm nguồn ITviec, CareerViet, TopCV
- [ ] Discord bot tra cứu tin tuyển dụng (truy vấn qua Trino)
- [ ] Data quality tests ở tầng Silver/Gold, CI
