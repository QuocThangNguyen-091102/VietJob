# Mô hình dữ liệu

## Kiến trúc dữ liệu

Toàn bộ luồng do Airflow điều phối (DAG `vietjob_daily`, 07:00 hằng ngày). Sơ đồ thể hiện dữ liệu nằm ở đâu ở từng tầng.

```mermaid
flowchart LR
    src["VietnamWorks API<br/>(các nguồn khác ở giai đoạn 5)"]
    crawl["Crawler Python<br/>kiểm tra JSON Schema"]

    subgraph MINIO["MinIO — object storage"]
        landing[("landing/<br/>JSONL theo ngày")]
        quarantine[("quarantine/<br/>bản ghi lỗi + lý do")]
        subgraph LH["lakehouse/ — bảng Apache Iceberg (Parquet + metadata)"]
            bronze[("Bronze<br/>job_postings_raw")]
            silver[("Silver<br/>job_postings")]
            gold[("Gold<br/>star schema + marts")]
        end
    end

    hms["Hive Metastore<br/>danh mục bảng, lưu trong<br/>Postgres DB metastore"]
    trino["Trino<br/>SQL ad-hoc"]

    subgraph PG["PostgreSQL — DB serving"]
        blue[("serving_blue")]
        green[("serving_green")]
        analytics["analytics.*<br/>view trỏ vào slot active"]
    end

    superset["Apache Superset<br/>dashboard"]

    src --> crawl
    crawl -- "hợp lệ" --> landing
    crawl -- "sai schema" --> quarantine
    landing -- "Spark: ingest" --> bronze
    bronze -- "Spark: làm sạch, MERGE" --> silver
    silver -- "Spark: star schema, marts" --> gold
    hms -. "metadata" .- LH
    gold -. "đọc" .-> trino
    gold -- "Spark: publish Blue/Green" --> blue & green
    blue & green --> analytics --> superset

    classDef bad fill:#fde2e2,stroke:#c53030,color:#1a202c
    classDef bronzeL fill:#f3e0cc,stroke:#9c5b1f,color:#1a202c
    classDef silverL fill:#e7eaee,stroke:#6b7280,color:#1a202c
    classDef goldL fill:#fbefc4,stroke:#b7791f,color:#1a202c
    classDef serve fill:#dbeafe,stroke:#2b6cb0,color:#1a202c
    class quarantine bad
    class bronze bronzeL
    class silver silverL
    class gold goldL
    class blue,green,analytics serve
```

| Nơi lưu | Chứa gì |
|---|---|
| MinIO `landing/`, `quarantine/` | file JSON thô theo ngày crawl |
| MinIO `lakehouse/` | dữ liệu các bảng Bronze/Silver/Gold (Parquet) và metadata Iceberg (snapshot, schema) |
| Postgres `metastore` | danh mục bảng của Hive Metastore: tên bảng → file metadata Iceberg hiện tại |
| Postgres `serving` | bản sao Gold cho dashboard (Blue/Green) |
| Postgres `airflow`, `superset` | metadata của Airflow và Superset |

| Tầng | Cách ghi | Idempotent nhờ |
|---|---|---|
| Landing / Quarantine | xóa prefix ngày rồi ghi lại | ghi đè cả partition ngày |
| Bronze | `overwritePartitions()` | partition `(source, crawl_date)` |
| Silver | `MERGE INTO` theo `(source, source_job_id)` | upsert theo khóa nghiệp vụ |
| Gold (star schema, marts) | `createOrReplace()` toàn bộ | dựng lại từ Silver |
| Serving (Postgres) | ghi vào slot không active, rồi chuyển view | Blue/Green, kiểm tra số dòng trước khi chuyển |

Chất lượng dữ liệu:
- Crawl fail nếu không lấy được bản ghi nào, hoặc hơn 20% bản ghi sai schema (dấu hiệu nguồn đổi cấu trúc). Bản ghi lỗi vẫn được lưu ở quarantine để điều tra.
- Silver in báo cáo chất lượng mỗi lô vào log: số tin có lương, số tin không có kỹ năng/địa điểm, số tin ẩn danh...

## Bronze: `bronze.job_postings_raw`

Lưu chuỗi JSON nguyên trạng (schema-on-read). Một bảng chung cho mọi nguồn.

| Cột | Ý nghĩa |
|---|---|
| source, crawl_date | partition |
| source_record_id | mã tin phía nguồn |
| raw_json | bản ghi thô |
| record_hash | SHA-256 của raw_json |
| source_file, ingested_at | lineage |

## Silver: `silver.job_postings`

Mỗi tin một dòng, mang trạng thái mới nhất (SCD type 1). Parser riêng cho từng nguồn đưa dữ liệu về cột chung, sau đó áp dụng chuẩn hóa chung.

| Nhóm | Cột | Quy tắc |
|---|---|---|
| Khóa | job_key | `md5(source \| source_job_id)` |
| Lương | salary_min_vnd, salary_max_vnd | quy về **VND/tháng**; USD × `USD_VND_RATE` (mặc định 26.000); lương năm ÷ 12; giá trị 0 hiểu là "không có" (ví dụ "Tới 30tr" → min = NULL) |
| | | sửa lỗi nhập liệu: USD ≥ 100.000 thực chất là VND chọn nhầm đơn vị; VND < 1.000 là ghi theo đơn vị triệu |
| | | ngoài khoảng 1 triệu–1 tỷ/tháng, hoặc min > max → NULL |
| Kỹ năng | skills | trim, tra bảng `SKILL_ALIASES` (gộp hoa/thường, gộp Việt–Anh: "Phân tích dữ liệu" = "Data Analysis"), bỏ trùng |
| Địa điểm | cities | tra bảng `CITY_ALIASES` |
| Cấp bậc | job_level | Intern / Fresher / Experienced / Manager / Director |
| Kinh nghiệm | years_experience | `-1` (không yêu cầu) → NULL |
| Văn bản | description, requirements | bỏ thẻ HTML, giải mã entity |
| Theo dõi | first_seen_date, last_seen_date | ngày đầu tiên / gần nhất tin xuất hiện khi crawl; backfill ngày cũ chỉ lùi first_seen, không ghi đè dữ liệu mới |

Bảng tham chiếu nằm ở `spark_jobs/common/reference.py`.

## Gold: star schema

### ERD

```mermaid
erDiagram
    dim_company  |o--o{ fact_job_posting    : "company_key"
    dim_date     ||--o{ fact_job_posting    : "posted_date_key"
    dim_date     |o--o{ fact_job_posting    : "expires_date_key"
    dim_date     ||--o{ fact_job_posting    : "first_seen_date_key"
    dim_date     ||--o{ fact_job_posting    : "last_seen_date_key"
    fact_job_posting ||--o{ bridge_job_skill    : "job_key"
    dim_skill        ||--|{ bridge_job_skill    : "skill_key"
    fact_job_posting ||--o{ bridge_job_location : "job_key"
    dim_location     ||--|{ bridge_job_location : "location_key"

    fact_job_posting {
        string  job_key              PK "md5 của source và source_job_id"
        string  source                  "nguồn crawl"
        string  source_job_id           "mã tin phía nguồn (degenerate dimension)"
        string  title
        string  company_key          FK "NULL nếu tin ẩn danh"
        string  job_function            "nhóm nghề chính"
        string  job_level               "Intern, Fresher, Experienced, Manager, Director"
        int     years_experience        "NULL = không yêu cầu"
        int     posted_date_key      FK "ngày đăng"
        int     expires_date_key     FK "ngày hết hạn"
        int     first_seen_date_key  FK "lần đầu thấy khi crawl"
        int     last_seen_date_key   FK "lần gần nhất thấy khi crawl"
        boolean is_salary_visible
        double  salary_min_vnd          "VND/tháng"
        double  salary_max_vnd          "VND/tháng"
        double  salary_mid_vnd          "trung bình min và max, hoặc giá trị có sẵn"
        int     skill_count
        boolean is_active               "thấy trong lần crawl gần nhất và chưa hết hạn"
        int     days_observed           "số ngày từ first_seen đến last_seen"
        string  job_url
    }

    dim_company {
        string company_key    PK "md5 của tên công ty chuẩn hóa"
        string company_name
        string company_size
        string[] sources         "danh sách nguồn có tin của công ty"
        bigint total_postings
    }

    dim_date {
        int     date_key     PK "yyyyMMdd"
        date    date
        int     year
        int     quarter
        int     month
        int     week_of_year
        int     day
        string  day_name
        boolean is_weekend
    }

    dim_skill {
        string skill_key      PK "md5 của tên kỹ năng viết thường"
        string skill_name        "cách viết phổ biến nhất"
        bigint total_postings
    }

    dim_location {
        string location_key PK "md5 của tên tỉnh/thành"
        string city
    }

    bridge_job_skill {
        string job_key   PK, FK
        string skill_key PK, FK
    }

    bridge_job_location {
        string job_key      PK, FK
        string location_key PK, FK
    }
```

Cách đọc ký hiệu quan hệ: `||` đúng một, `|o` không hoặc một, `o{` không hoặc nhiều, `|{` một hoặc nhiều.

**Các quyết định mô hình hóa:**
- **Bridge table cho quan hệ nhiều–nhiều.** Một tin cần nhiều kỹ năng và có thể tuyển ở nhiều tỉnh/thành. Tách ra `bridge_job_skill` / `bridge_job_location` để mỗi dòng fact vẫn đúng một tin (giữ nguyên grain), tránh đếm trùng khi tính tổng.
- **Role-playing dimension.** `dim_date` được nối 4 lần với fact theo 4 vai trò: ngày đăng, ngày hết hạn, ngày đầu tiên thấy, ngày gần nhất thấy. Chỉ cần một bảng ngày cho cả 4.
- **Thuộc tính ít giá trị đặt thẳng trong fact.** `source`, `job_level`, `job_function` chỉ có vài giá trị, nên giữ ngay trong fact thay vì tạo thêm dim, giúp truy vấn đơn giản hơn. `source_job_id` là degenerate dimension: mã định danh không có thuộc tính đi kèm.
- **Khóa là quan hệ logic, không có ràng buộc vật lý.** Iceberg không hỗ trợ foreign key, và các bảng ghi sang Postgres cũng không đặt FK. Tính toàn vẹn do pipeline đảm bảo: các khóa được sinh bằng cùng một hàm `md5`, và toàn bộ Gold được dựng lại đồng bộ trong một lần chạy. Đây là cách làm phổ biến trong data warehouse/lakehouse, vì kiểm tra FK khi ghi dữ liệu lớn rất tốn kém.
- **Khóa sinh từ giá trị nghiệp vụ** (md5 của tên chuẩn hóa) thay vì số tự tăng. Rebuild bao nhiêu lần, cùng một công ty hay kỹ năng vẫn nhận cùng một khóa. Cùng một công ty xuất hiện trên nhiều nguồn cũng tự gộp thành một dòng.
- Bản sao trong Postgres (`serving_blue` / `serving_green`) có **đúng cấu trúc này**, trừ cột mảng `sources` được ghi thành chuỗi phân tách bằng dấu phẩy.

### Các bảng

| Bảng | Hạt (grain) | Ghi chú |
|---|---|---|
| fact_job_posting | 1 tin tuyển dụng | salary_min/max/mid_vnd, is_active, days_observed, skill_count |
| dim_company | 1 công ty | gộp theo tên chuẩn hóa → cùng công ty trên nhiều nguồn chỉ là một dòng |
| dim_skill | 1 kỹ năng | gộp theo lower-case; tên hiển thị là cách viết phổ biến nhất |
| dim_location | 1 tỉnh/thành | |
| dim_date | 1 ngày | date_key = yyyyMMdd |
| bridge_job_skill / bridge_job_location | quan hệ nhiều–nhiều | |

`is_active` = tin xuất hiện trong lần crawl của ngày `--date` và chưa hết hạn.

Ví dụ truy vấn (Trino):

```sql
-- Kỹ năng được tuyển nhiều nhất và lương trung vị
SELECT s.skill_name, count(*) AS jobs,
       approx_percentile(f.salary_mid_vnd, 0.5) AS median_salary_vnd
FROM iceberg.gold.fact_job_posting f
JOIN iceberg.gold.bridge_job_skill b USING (job_key)
JOIN iceberg.gold.dim_skill s USING (skill_key)
WHERE f.is_active
GROUP BY 1 ORDER BY jobs DESC LIMIT 20;
```

## Marts: `gold.mart_*`

Các bảng tổng hợp sẵn cho dashboard, tính trên tin đang tuyển. Lương trung vị/phân vị chỉ được tính khi có ít nhất 3 tin công khai lương; ít hơn thì để NULL, tránh đưa ra con số dựa trên 1–2 mẫu.

| Mart | Nội dung |
|---|---|
| mart_overview | 1 dòng KPI: số tin, số công ty, % tin có lương, lương trung vị |
| mart_skill_demand | số tin và lương trung vị theo kỹ năng, kèm `demand_rank` |
| mart_location_demand | số tin, số tin Intern/Fresher, lương theo tỉnh/thành |
| mart_salary_by_level | P25 / trung vị / P75 lương theo cấp bậc |
| mart_job_function | số tin và lương theo nhóm nghề |
| mart_top_companies | số tin theo công ty, kèm `demand_rank` |
| mart_daily_postings | số tin đăng theo ngày và nguồn |

## Serving: Postgres database `serving`

| Schema | Vai trò |
|---|---|
| `serving_blue`, `serving_green` | hai bản sao toàn bộ bảng Gold; mỗi lần publish ghi vào bản đang không dùng |
| `analytics` | các view trỏ vào bản đang dùng. **Superset và mọi ứng dụng chỉ đọc schema này** |
| `serving_meta.state` | slot đang active, ngày dữ liệu, thời điểm publish, số dòng từng bảng |

Mảng (ví dụ `dim_company.sources`) được ghi thành chuỗi phân tách bằng dấu phẩy.
Rollback thủ công: tạo lại các view `analytics.*` trỏ về slot cũ (dữ liệu cũ vẫn còn nguyên ở slot đó).

## Hạn chế đã biết

- **Lương:** khoảng 79% tin VietnamWorks để "Thương lượng", nên các thống kê lương chỉ dựa trên khoảng 20% số tin.
- **Tên tỉnh/thành:** dữ liệu nguồn vẫn dùng tên tỉnh trước đợt sáp nhập 2025 (ví dụ Bình Dương, Hải Dương). Chưa quy đổi sang đơn vị hành chính mới.
- **Top công ty:** có cả công ty headhunt (ví dụ Navigos Search) đăng tin thay cho khách hàng. Chưa tách loại công ty này ra.
- **Kỹ năng:** chỉ gộp các biến thể phổ biến. Phần đuôi dài (khoảng 1.400 kỹ năng riêng biệt) vẫn còn nhiễu.
