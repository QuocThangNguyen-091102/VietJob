#!/bin/bash
# Chạy MỘT LẦN khi volume Postgres còn trống (cơ chế docker-entrypoint-initdb.d).
# Tạo user + database riêng cho từng service để cô lập quyền.
# Muốn chạy lại: docker compose down -v (xóa volume) rồi up lại.
set -euo pipefail

create_db() {
  local db="$1" user="$2" password="$3"
  echo "Creating database '$db' owned by '$user'"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-SQL
    CREATE USER $user WITH PASSWORD '$password';
    CREATE DATABASE $db OWNER $user;
SQL
}

create_db metastore metastore "$METASTORE_DB_PASSWORD"
create_db airflow   airflow   "$AIRFLOW_DB_PASSWORD"
create_db superset  superset  "$SUPERSET_DB_PASSWORD"
create_db serving   serving   "$SERVING_DB_PASSWORD"
