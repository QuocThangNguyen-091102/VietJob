# Superset 6.1 + driver Postgres.
# Từ bản 4.x image chính thức không kèm driver database -> tự cài vào virtualenv của Superset.
FROM apache/superset:6.1.0

USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache psycopg2-binary==2.9.10
USER superset
