"""CSC5355 analytics pipeline: Bronze -> Silver -> Gold -> dbt marts.

Runs the EXISTING SQL scripts (sql/silver, sql/gold) and the EXISTING dbt
project (dbt_project, target prod). Ingestion (PostgreSQL -> Debezium -> Kafka ->
Iceberg Bronze) runs continuously outside Airflow; this DAG only checks it.

Order:
    check_trino -> check_bronze_table ─┐
    check_cdc_connectors ──────────────┴> silver.create_tables -> silver.quarantine
      -> silver.merge_current_state -> silver.validate
      -> gold.create_tables -> gold.refresh -> gold.validate
      -> dbt.run_prod -> dbt.test_prod -> record_completion

Every task needs all upstream tasks to succeed: a failed Silver validation stops
Gold and dbt; a failed Gold validation stops dbt; a failed dbt test fails the run.

Params (test runs only): bronze_table / silver_schema / gold_schema redirect the
SQL steps to other iceberg namespaces. dbt refuses to run unless they are the
production values.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.sdk import Param, TaskGroup, dag, get_current_context, task

import csc5355_platform as platform

DBT_DIR = os.environ.get("CSC5355_DBT_DIR", "/opt/airflow/dbt_project")
DBT_BIN = os.environ.get("CSC5355_DBT_BIN", "/opt/dbt-venv/bin/dbt")


def _dbt_base() -> str:
    """Per-run scratch directory for dbt artefacts (the project mount is read-only)."""
    run_id = get_current_context()["run_id"]
    safe = "".join(ch if ch.isalnum() or ch in "-_." else "_" for ch in run_id)
    return f"/tmp/dbt/{safe}"


def _dbt_command(step: str, params: dict) -> str:
    platform.require_production_targets(params)
    base = _dbt_base()
    return (
        "set -euo pipefail\n"
        f"export DBT_TARGET_PATH={base}/{step} DBT_LOG_PATH={base}/logs\n"
        f"mkdir -p {base}\n"
        f"echo \"dbt {step} --target prod (project {DBT_DIR}, artefacts $DBT_TARGET_PATH)\"\n"
        f"{DBT_BIN} --version\n"
        f"{DBT_BIN} {step} --target prod\n"
    )


@dag(
    dag_id="csc5355_data_platform_pipeline",
    description="Bronze -> Silver -> Gold -> dbt marts, with validation gates",
    schedule="0 2 * * *",  # daily 02:00 UTC
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,  # Silver/Gold MERGEs must never overlap
    dagrun_timeout=timedelta(minutes=60),
    default_args={
        "owner": "csc5355",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=10),
    },
    params={
        "bronze_table": Param(platform.PRODUCTION_TARGETS["BRONZE_TABLE"], type="string",
                              description="Bronze CDC table (tests only)"),
        "silver_schema": Param(platform.PRODUCTION_TARGETS["SILVER_SCHEMA"], type="string",
                               description="Silver schema (tests only)"),
        "gold_schema": Param(platform.PRODUCTION_TARGETS["GOLD_SCHEMA"], type="string",
                             description="Gold schema (tests only)"),
    },
    tags=["csc5355", "medallion", "dbt"],
    doc_md=__doc__,
)
def csc5355_data_platform_pipeline():

    @task(retries=2, retry_delay=timedelta(minutes=1), execution_timeout=timedelta(minutes=2))
    def check_trino():
        return platform.check_trino()

    @task(retries=1, retry_delay=timedelta(minutes=2), execution_timeout=timedelta(minutes=2))
    def check_cdc_connectors():
        return platform.check_cdc_connectors()

    @task(retries=1, retry_delay=timedelta(minutes=1), execution_timeout=timedelta(minutes=3))
    def check_bronze_table(params=None):
        return platform.check_bronze_table(params)

    def sql_task(task_id: str, relpath: str, validation: bool = False):
        @task(task_id=task_id, retries=0 if validation else 1)
        def _run(params=None):
            return platform.run_sql_file(relpath, params, validation=validation)
        return _run()

    trino_ok = check_trino()
    bronze_ok = check_bronze_table()
    connectors_ok = check_cdc_connectors()
    trino_ok >> bronze_ok

    with TaskGroup("silver") as silver:
        s_create = sql_task("create_tables", "silver/00_create_silver.sql")
        s_quarantine = sql_task("quarantine", "silver/01_quarantine_invalid_events.sql")
        s_merge = sql_task("merge_current_state", "silver/02_merge_current_state.sql")
        s_validate = sql_task("validate", "silver/03_validate_silver.sql", validation=True)
        s_create >> s_quarantine >> s_merge >> s_validate

    with TaskGroup("gold") as gold:
        g_create = sql_task("create_tables", "gold/00_create_gold.sql")
        g_refresh = sql_task("refresh", "gold/01_refresh_gold.sql")
        g_validate = sql_task("validate", "gold/02_validate_gold.sql", validation=True)
        g_create >> g_refresh >> g_validate

    with TaskGroup("dbt") as dbt:
        @task.bash(task_id="run_prod", cwd=DBT_DIR, retries=1, execution_timeout=timedelta(minutes=15))
        def dbt_run_prod(params=None):
            return _dbt_command("run", params)

        @task.bash(task_id="test_prod", cwd=DBT_DIR, retries=0, execution_timeout=timedelta(minutes=15))
        def dbt_test_prod(params=None):
            return _dbt_command("test", params)

        dbt_run_prod() >> dbt_test_prod()

    @task(retries=0, execution_timeout=timedelta(minutes=3))
    def record_completion(params=None):
        return platform.summarize_run(params, _dbt_base())

    [bronze_ok, connectors_ok] >> silver >> gold >> dbt >> record_completion()


csc5355_data_platform_pipeline()
