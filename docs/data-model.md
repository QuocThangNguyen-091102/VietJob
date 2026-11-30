# Mô hình dữ liệu

## Luồng dữ liệu

```
API nguồn ──crawl──► validate (JSON Schema)
                       ├── hợp lệ ──► s3://landing/{source}/dt={date}/part-0000.jsonl  (+ _manifest.json)
                       └── lỗi    ──► s3://quarantine/{source}/dt={date}/part-0000.jsonl  ({errors, record})
landing ──► bronze.job_postings_raw ──► silver.job_postings ──► gold.* (star schema + marts)
                                                                    │
                                     Postgres serving_blue / serving_green ◄─ publish (Blue/Green)
                                                    │
                                     analytics.* (view) ──► Superset
```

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

```
                 dim_date
                    │ (posted / expires / first_seen / last_seen)
dim_company ── fact_job_posting ── bridge_job_skill ── dim_skill
                    │
              bridge_job_location ── dim_location
```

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
