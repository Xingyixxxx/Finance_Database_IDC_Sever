# 构建上下文为仓库根目录：docker compose -f deploy/docker-compose.yml build
FROM python:3.12-slim

ARG PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_INDEX_URL=${PIP_INDEX_URL} \
    TZ=Asia/Shanghai \
    HOME=/tmp \
    DS_WAREHOUSE=/warehouse \
    DS_DATA_DIR=/data \
    DS_PIPELINE_DATASETS=/app/pipeline/tsdb/datasets.py \
    DS_CATALOG_DIR=/app/catalog \
    DS_CA_CERT=/certs/ca.crt \
    PYTHONPATH=/app/pipeline \
    TSDB_WH=/warehouse \
    TSDB_LOGS=/data/updater/pipeline_logs \
    TSDB_TMP=/data/updater/tmp \
    TSDB_KEYS_FILE=/data/updater/keys.json \
    TSDB_DUCKDB_MEMORY=3GB \
    TSDB_DUCKDB_THREADS=2

WORKDIR /app
# 先装依赖（利用缓存），再拷代码
COPY server/pyproject.toml /app/server/
COPY server/dataserver/__init__.py /app/server/dataserver/__init__.py
RUN pip install "/app/server[updater]" && pip uninstall -y dataserver

COPY server/dataserver /app/server/dataserver
COPY pipeline/tsdb /app/pipeline/tsdb
COPY catalog /app/catalog
RUN pip install --no-deps /app/server \
    && find /app -name '._*' -delete

USER 1000:1000
EXPOSE 8000
CMD ["uvicorn", "dataserver.web.app:app", "--host", "0.0.0.0", "--port", "8000", \
     "--proxy-headers", "--forwarded-allow-ips", "*"]
