"""Cấu hình Superset (được nạp tự động vì nằm trong PYTHONPATH=/app/pythonpath)."""

import os
from urllib.parse import quote

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Metadata của Superset (user, dashboard, chart) lưu ở database `superset` trên Postgres dùng chung
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{quote(os.environ['SUPERSET_DB_PASSWORD'])}@postgres:5432/superset"
)

ROW_LIMIT = 5000
SQLLAB_TIMEOUT = 60
