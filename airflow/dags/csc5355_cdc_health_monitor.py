"""CSC5355 ingestion health monitor.

Every 30 minutes: checks that Trino answers and that the CDC connectors
(Debezium `postgres-cdc`, Iceberg sink `iceberg-sink-bronze-access-logs`) and
all their tasks are RUNNING. A failure turns the run red in the Airflow UI with
the connector state and the first line of the task trace in the log.

It NEVER restarts or reconfigures a connector. Recovery stays an explicit
operator decision.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import dag, task

import csc5355_platform as platform


@dag(
    dag_id="csc5355_cdc_health_monitor",
    description="Report-only health check of Trino and the CDC connectors",
    schedule="*/30 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    default_args={"owner": "csc5355", "retries": 0, "execution_timeout": timedelta(minutes=2)},
    tags=["csc5355", "monitoring", "cdc"],
    doc_md=__doc__,
)
def csc5355_cdc_health_monitor():

    @task
    def check_cdc_connectors():
        return platform.check_cdc_connectors()

    @task
    def check_trino():
        return platform.check_trino()

    check_cdc_connectors()
    check_trino()


csc5355_cdc_health_monitor()
