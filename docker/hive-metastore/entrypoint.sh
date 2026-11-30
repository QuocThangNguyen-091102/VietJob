#!/bin/bash
# Thay entrypoint gốc của apache/hive:3.1.3, vốn chạy `schematool -initSchema` mỗi lần start
# và sẽ lỗi từ lần restart thứ 2 (schema đã tồn tại). Ở đây chỉ init khi chưa có schema.
set -euo pipefail

: "${METASTORE_DB_PASSWORD:?METASTORE_DB_PASSWORD chưa được đặt}"

export HIVE_CONF_DIR="$HIVE_HOME/conf"
# Mật khẩu DB truyền qua system property thay vì ghi cứng trong hive-site.xml
export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS:-} -Xmx${METASTORE_HEAP:-512m} -Djavax.jdo.option.ConnectionPassword=${METASTORE_DB_PASSWORD}"

SCHEMATOOL=("$HIVE_HOME/bin/schematool" -dbType postgres -userName metastore -passWord "$METASTORE_DB_PASSWORD")

if "${SCHEMATOOL[@]}" -info >/dev/null 2>&1; then
  echo "[vietjob] Metastore schema đã tồn tại -> bỏ qua init"
else
  echo "[vietjob] Chưa có metastore schema -> khởi tạo"
  "${SCHEMATOOL[@]}" -initSchema
fi

echo "[vietjob] Khởi động Hive Metastore trên cổng 9083"
exec "$HIVE_HOME/bin/hive" --skiphadoopversion --skiphbasecp --service metastore
