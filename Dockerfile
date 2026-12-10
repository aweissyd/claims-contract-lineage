FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /opt/claimwatch
COPY pyproject.toml README.md ./
COPY src ./src
COPY dbt ./dbt
COPY contracts ./contracts
RUN pip install . && useradd --create-home cw && mkdir -p /data && chown cw /data /opt/claimwatch/dbt
USER cw
ENV CLAIMWATCH_DB=/data/warehouse.duckdb
EXPOSE 8200
CMD ["claimwatch", "serve", "--port", "8200"]
