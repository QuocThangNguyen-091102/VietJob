"""Dashboard-as-code: tạo database connection, dataset, chart và dashboard qua REST API của Superset.

Lợi ích so với tạo tay trên UI: có version trong git, dựng lại được trên máy mới chỉ bằng một lệnh.

Chạy (sau khi pipeline đã publish dữ liệu lần đầu):
    docker compose exec superset python /app/vietjob/bootstrap_dashboard.py           # tạo nếu chưa có
    docker compose exec superset python /app/vietjob/bootstrap_dashboard.py --force   # xóa và tạo lại
"""

from __future__ import annotations

import argparse
import json
import os
import uuid
from urllib.parse import quote

import requests

BASE_URL = os.environ.get("SUPERSET_URL", "http://localhost:8088")
DATABASE_NAME = "VietJob Serving"
SCHEMA = "analytics"
DASHBOARD_SLUG = "vietjob-market"
DASHBOARD_TITLE = "Thị trường tuyển dụng IT Việt Nam"


# ----------------------------------------------------------------------------- API client
class Superset:
    def __init__(self, username: str, password: str) -> None:
        self.s = requests.Session()
        token = self._call("POST", "/api/v1/security/login",
                           json={"username": username, "password": password, "provider": "db", "refresh": True})
        self.s.headers["Authorization"] = f"Bearer {token['access_token']}"
        csrf = self._call("GET", "/api/v1/security/csrf_token/")["result"]
        self.s.headers.update({"X-CSRFToken": csrf, "Referer": BASE_URL})

    def _call(self, method: str, path: str, **kwargs) -> dict:
        resp = self.s.request(method, BASE_URL + path, timeout=60, **kwargs)
        if resp.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {resp.status_code}: {resp.text[:500]}")
        return resp.json() if resp.content else {}

    def get(self, path: str) -> dict:
        return self._call("GET", path)

    def post(self, path: str, body: dict) -> dict:
        return self._call("POST", path, json=body)

    def put(self, path: str, body: dict) -> dict:
        return self._call("PUT", path, json=body)

    def delete(self, path: str) -> dict:
        return self._call("DELETE", path)

    def find(self, resource: str, **filters: str) -> list[dict]:
        """Tìm theo điều kiện bằng (dạng rison mà API Superset yêu cầu)."""
        conds = ",".join(f"(col:{k},opr:eq,value:'{v}')" for k, v in filters.items())
        return self.get(f"/api/v1/{resource}/?q={quote(f'(filters:!({conds}))')}")["result"]


# ----------------------------------------------------------------------------- helpers
def metric(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def where(sql: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE"}


SALARY_TRIEU = "triệu ₫/tháng"


def chart_specs() -> list[dict]:
    """Mỗi phần tử: một chart. row/width dùng để xếp bố cục (lưới 12 cột)."""
    return [
        # --- Hàng 1: KPI
        {"name": "Tin đang tuyển", "dataset": "mart_overview", "row": 1, "width": 3, "height": 22,
         "params": {"viz_type": "big_number_total", "metric": metric("MAX(active_jobs)", "Tin đang tuyển"),
                    "y_axis_format": "SMART_NUMBER"}},
        {"name": "Công ty đang tuyển", "dataset": "mart_overview", "row": 1, "width": 3, "height": 22,
         "params": {"viz_type": "big_number_total", "metric": metric("MAX(companies_hiring)", "Công ty"),
                    "y_axis_format": "SMART_NUMBER"}},
        {"name": "Tỷ lệ tin công khai lương (%)", "dataset": "mart_overview", "row": 1, "width": 3, "height": 22,
         "params": {"viz_type": "big_number_total", "metric": metric("MAX(pct_with_salary)", "% có lương"),
                    "y_axis_format": ",.1f"}},
        {"name": f"Lương trung vị ({SALARY_TRIEU})", "dataset": "mart_overview", "row": 1, "width": 3, "height": 22,
         "params": {"viz_type": "big_number_total",
                    "metric": metric("MAX(median_salary_vnd) / 1000000.0", "Lương trung vị"),
                    "y_axis_format": ",.1f"}},
        # --- Hàng 2: kỹ năng + nhóm nghề
        {"name": "Top 15 kỹ năng được tuyển nhiều nhất", "dataset": "mart_skill_demand", "row": 2, "width": 7,
         "height": 60,
         "params": {"viz_type": "echarts_timeseries_bar", "x_axis": "skill_name",
                    "metrics": [metric("SUM(active_jobs)", "Số tin")], "groupby": [],
                    "adhoc_filters": [where("demand_rank <= 15")], "row_limit": 15,
                    "orientation": "horizontal", "x_axis_sort": "Số tin", "x_axis_sort_asc": True,
                    "show_value": True, "show_legend": False, "y_axis_format": "SMART_NUMBER"}},
        {"name": "Phân bổ theo nhóm nghề", "dataset": "mart_job_function", "row": 2, "width": 5, "height": 60,
         "params": {"viz_type": "pie", "groupby": ["job_function"], "metric": metric("SUM(active_jobs)", "Số tin"),
                    "row_limit": 10, "sort_by_metric": True, "donut": True, "show_labels": True,
                    "label_type": "key_percent", "labels_outside": True, "show_legend": False}},
        # --- Hàng 3: địa điểm + lương theo cấp bậc
        {"name": "Top 10 tỉnh/thành theo số tin", "dataset": "mart_location_demand", "row": 3, "width": 6,
         "height": 55,
         "params": {"viz_type": "echarts_timeseries_bar", "x_axis": "city",
                    "metrics": [metric("SUM(active_jobs)", "Số tin"),
                                metric("SUM(entry_level_jobs)", "Intern/Fresher")],
                    "groupby": [], "adhoc_filters": [where("demand_rank <= 10")], "row_limit": 10,
                    "x_axis_sort": "Số tin", "x_axis_sort_asc": False, "xAxisLabelRotation": 45,
                    "show_value": True, "show_legend": True, "y_axis_format": "SMART_NUMBER"}},
        {"name": f"Lương theo cấp bậc ({SALARY_TRIEU})", "dataset": "mart_salary_by_level", "row": 3, "width": 6,
         "height": 55,
         # Chế độ aggregate để đặt nhãn cột tiếng Việt và quy đổi sang triệu ngay trong metric
         "params": {"viz_type": "table", "query_mode": "aggregate",
                    "groupby": ["job_level"],
                    "metrics": [metric("SUM(active_jobs)", "Số tin"),
                                metric("SUM(jobs_with_salary)", "Có công khai lương"),
                                metric("MAX(p25_salary_vnd) / 1000000.0", "P25"),
                                metric("MAX(median_salary_vnd) / 1000000.0", "Trung vị"),
                                metric("MAX(p75_salary_vnd) / 1000000.0", "P75")],
                    "timeseries_limit_metric": metric("MIN(level_order)", "level_order"),
                    "order_desc": False, "row_limit": 100, "show_cell_bars": False,
                    "column_config": {c: {"d3NumberFormat": ",.1f"} for c in ("P25", "Trung vị", "P75")}}},
        # --- Hàng 4: công ty + xu hướng
        {"name": "Top 10 công ty tuyển nhiều nhất", "dataset": "mart_top_companies", "row": 4, "width": 5,
         "height": 55,
         "params": {"viz_type": "table", "query_mode": "aggregate",
                    "groupby": ["company_name", "company_size"],
                    "metrics": [metric("SUM(active_jobs)", "Số tin")],
                    "adhoc_filters": [where("demand_rank <= 10")],
                    "timeseries_limit_metric": metric("SUM(active_jobs)", "Số tin"),
                    "order_desc": True, "row_limit": 100, "show_cell_bars": True}},
        {"name": "Số tin đăng theo ngày", "dataset": "mart_daily_postings", "row": 4, "width": 7, "height": 55,
         "params": {"viz_type": "echarts_timeseries_bar", "x_axis": "posting_date", "time_grain_sqla": "P1D",
                    "metrics": [metric("SUM(jobs_posted)", "Số tin")], "groupby": ["source"],
                    "row_limit": 1000, "stack": "Stack", "show_legend": True,
                    "y_axis_format": "SMART_NUMBER", "x_axis_time_format": "%d/%m"}},
    ]


# ----------------------------------------------------------------------------- steps
def ensure_database(api: Superset) -> int:
    found = api.find("database", database_name=DATABASE_NAME)
    if found:
        return found[0]["id"]
    uri = f"postgresql+psycopg2://serving:{quote(os.environ['SERVING_DB_PASSWORD'])}@postgres:5432/serving"
    created = api.post("/api/v1/database/", {"database_name": DATABASE_NAME, "sqlalchemy_uri": uri,
                                             "expose_in_sqllab": True})
    print(f"  + database '{DATABASE_NAME}' (id={created['id']})")
    return created["id"]


def ensure_dataset(api: Superset, database_id: int, table: str) -> int:
    found = [d for d in api.find("dataset", table_name=table) if d.get("schema") == SCHEMA]
    if found:
        dataset_id = found[0]["id"]
        # Đồng bộ lại danh sách cột phòng khi mart thay đổi cấu trúc
        api.put(f"/api/v1/dataset/{dataset_id}/refresh", {})
        return dataset_id
    created = api.post("/api/v1/dataset/", {"database": database_id, "schema": SCHEMA, "table_name": table})
    print(f"  + dataset {SCHEMA}.{table} (id={created['id']})")
    return created["id"]


def delete_dashboard(api: Superset, dashboard: dict) -> None:
    for chart in api.get(f"/api/v1/dashboard/{dashboard['id']}/charts")["result"]:
        api.delete(f"/api/v1/chart/{chart['id']}")
    api.delete(f"/api/v1/dashboard/{dashboard['id']}")
    print(f"  - đã xóa dashboard cũ (id={dashboard['id']}) và các chart của nó")


def build_layout(charts: list[dict]) -> dict:
    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": DASHBOARD_TITLE}},
    }
    for chart in charts:
        row_id = f"ROW-{chart['row']}"
        if row_id not in layout:
            layout[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                              "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            layout["GRID_ID"]["children"].append(row_id)
        chart_key = f"CHART-{chart['id']}"
        layout[row_id]["children"].append(chart_key)
        layout[chart_key] = {
            "type": "CHART", "id": chart_key, "children": [], "parents": ["ROOT_ID", "GRID_ID", row_id],
            "meta": {"chartId": chart["id"], "width": chart["width"], "height": chart["height"],
                     "sliceName": chart["name"], "uuid": chart["uuid"]},
        }
    return layout


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true", help="Xóa dashboard hiện có rồi tạo lại")
    args = parser.parse_args()

    api = Superset(os.environ["SUPERSET_ADMIN_USER"], os.environ["SUPERSET_ADMIN_PASSWORD"])
    existing = api.find("dashboard", slug=DASHBOARD_SLUG)
    if existing and not args.force:
        print(f"Dashboard '{DASHBOARD_SLUG}' đã tồn tại -> bỏ qua (dùng --force để tạo lại)")
        return
    if existing:
        delete_dashboard(api, existing[0])

    database_id = ensure_database(api)
    specs = chart_specs()
    dataset_ids = {t: ensure_dataset(api, database_id, t) for t in sorted({c["dataset"] for c in specs})}

    dashboard = api.post("/api/v1/dashboard/", {"dashboard_title": DASHBOARD_TITLE, "slug": DASHBOARD_SLUG,
                                                "published": True})
    dashboard_id = dashboard["id"]

    for spec in specs:
        ds_id = dataset_ids[spec["dataset"]]
        params = {"datasource": f"{ds_id}__table", "adhoc_filters": [], **spec["params"]}
        spec["uuid"] = str(uuid.uuid4())
        created = api.post("/api/v1/chart/", {
            "slice_name": spec["name"], "viz_type": params["viz_type"],
            "datasource_id": ds_id, "datasource_type": "table",
            "params": json.dumps(params), "dashboards": [dashboard_id],
        })
        spec["id"] = created["id"]
        print(f"  + chart '{spec['name']}' (id={spec['id']})")

    api.put(f"/api/v1/dashboard/{dashboard_id}", {
        "position_json": json.dumps(build_layout(specs)),
        "json_metadata": json.dumps({"color_scheme": "supersetColors", "refresh_frequency": 0}),
    })
    print(f"Xong: http://localhost:8088/superset/dashboard/{DASHBOARD_SLUG}/")


if __name__ == "__main__":
    main()
