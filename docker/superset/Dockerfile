
FROM apache/superset:6.1.0

USER root

RUN uv pip install --python /app/.venv/bin/python \
    "duckdb==1.5.6" \
    "duckdb-engine"

USER superset
