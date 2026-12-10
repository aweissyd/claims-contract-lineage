# claims-contract-lineage task runner (https://github.com/casey/just)
set dotenv-load := false
py := ".venv/bin/python"
cw := ".venv/bin/claimwatch"

default: lint test

install:
    uv venv -p 3.12 .venv && uv pip install -p {{py}} -e ".[dev]" && .venv/bin/pre-commit install

lint:
    .venv/bin/ruff check src tests dags

# unit tests: X12 round trip, contracts, profiles (<1 s)
test:
    {{py}} -m pytest -m "not e2e"

# generate -> ingest -> dbt build -> detect, through the same CLI stages the DAG runs (~1 min)
e2e:
    {{py}} -m pytest -m e2e

# 8 isolated incidents + a clean run -> reports/bench.json (~9 min)
bench:
    {{cw}} bench

# landing dir -> warehouse -> incidents.json, step by step
demo:
    {{cw}} generate --out-dir data/landing
    {{cw}} ingest --files-dir data/landing --db data/warehouse.duckdb
    {{cw}} build --db data/warehouse.duckdb
    {{cw}} detect --db data/warehouse.duckdb --out data/incidents.json
    {{cw}} violations --db data/warehouse.duckdb --severity block

serve:
    CLAIMWATCH_DB=data/warehouse.duckdb {{cw}} serve

lineage model column:
    {{cw}} lineage {{model}} {{column}}
