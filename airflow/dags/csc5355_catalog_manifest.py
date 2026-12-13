"""CSC5355 Iceberg catalog recovery manifest.

Every hour, reads the Iceberg REST catalog (HTTP GET only) and records, for every
registered table, its location, current metadata file and current snapshot. It
writes, in the airflow-logs volume (/opt/airflow/logs/catalog-manifest/):

* latest.tsv            - the current manifest
* latest_register.sql   - Trino `register_table` statements that re-create every
                          registration (recovery runbook: docs/phase6-reliability.md)
* history/manifest_<UTC>.tsv

The REST catalog keeps its registrations in memory only. If it lists fewer than
all production tables, the run fails and the last good manifest is NOT
overwritten. This DAG never registers, unregisters or changes a table.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import dag, task

import csc5355_iceberg_ops as ops


@dag(
    dag_id="csc5355_catalog_manifest",
    description="Hourly read-only snapshot of the Iceberg catalog registrations for recovery",
    schedule="15 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    default_args={"owner": "csc5355", "retries": 1, "retry_delay": timedelta(minutes=2),
                  "execution_timeout": timedelta(minutes=3)},
    tags=["csc5355", "iceberg", "recovery"],
    doc_md=__doc__,
)
def csc5355_catalog_manifest():

    @task
    def export_manifest():
        return ops.export_catalog_manifest()

    export_manifest()


csc5355_catalog_manifest()
