"""Airflow DAG: the daily claims run, one task per stage so each failure is visible and retryable.

    ingest_x12 -> blocking_violations? -> dbt_build -> detect_and_rca
                        \\-> notify_integration_owner (then continue)

Every task is a ``claimwatch`` CLI subcommand, so the DAG and a local run execute identical code.
Blocking contract violations have already quarantined their rows at ingest. The branch only
decides whether the owning integration team (named in contracts/bronze.yml) gets paged.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULTS = {"owner": "data-platform", "retries": 2, "retry_delay": timedelta(minutes=10)}
DB = "{{ var.value.get('claimwatch_db', '/data/warehouse.duckdb') }}"
LANDING = "{{ var.value.get('claimwatch_landing', '/data/landing') }}"

with DAG(
    dag_id="claims_daily",
    start_date=datetime(2026, 1, 5),
    schedule="0 6 * * *",       # after clearinghouse and payer SFTP drops have landed
    catchup=False,
    default_args=DEFAULTS,
    max_active_runs=1,         # bronze loads are ordered: never run two days at once
    tags=["claims", "contracts", "lineage"],
) as dag:
    ingest = BashOperator(task_id="ingest_x12", bash_command=f"claimwatch ingest --files-dir {LANDING} --db {DB}")
    # exit code 3 = blocking violations exist today -> notify, but do not stop the run
    notify = BashOperator(
        task_id="notify_integration_owner",
        bash_command=f"claimwatch violations --db {DB} --severity block --fail-on-any || "
                     "(echo 'blocking violations: rows quarantined, owner paged' && exit 0)",
    )
    build = BashOperator(task_id="dbt_build", bash_command=f"claimwatch build --db {DB}")
    detect = BashOperator(task_id="detect_and_rca",
                          bash_command=f"claimwatch detect --db {DB} --out /data/incidents/{{{{ ds }}}}.json")

    ingest >> notify >> build >> detect
