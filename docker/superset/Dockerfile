# Superset + driver để kết nối Trino
FROM apache/superset:6.0.0
USER root
RUN uv pip install --python /app/.venv/bin/python "trino[sqlalchemy]==0.336.0"
USER superset
