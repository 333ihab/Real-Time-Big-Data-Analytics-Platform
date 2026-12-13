"""CSC5355 weekly Iceberg maintenance.

Sundays 04:00 UTC, two hours after the daily pipeline (02:00 UTC, 60 min run
timeout), so maintenance never overlaps the Silver/Gold MERGEs or dbt.

For each table on the allow-list in csc5355_iceberg_ops.MAINTENANCE_TABLES, through Trino:

1. optimize(file_size_threshold => '128MB')   - compacts small files
2. expire_snapshots(retention_threshold => '7d') - Bronze: stretched to keep the
   newest snapshot committed by the Iceberg sink (it holds the sink's offsets)
3. remove_orphan_files(retention_threshold => '7d')

Each table task checks that its row count is unchanged (Bronze: not lower, the
sink may append meanwhile).

Safeguards:
* raw.access_logs and every table outside the allow-list are refused before any
  SQL is built. The raw snapshot list is fingerprinted before and after; a
  difference fails the run.
* Bronze is maintained only when both connectors are RUNNING and the sink has
  not committed for 10 minutes (the gate retries 3 times, 5 minutes apart).
  Iceberg's optimistic concurrency also rejects and retries any commit that
  would conflict, so a late sink commit cannot be lost.
* The catalog recovery manifest is refreshed before and after, because
  maintenance changes every table's current metadata file.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import dag, task, task_group

import csc5355_iceberg_ops as ops
import csc5355_platform as platform


@dag(
    dag_id="csc5355_iceberg_maintenance",
    description="Weekly optimize / expire_snapshots / remove_orphan_files (7 days) on Bronze, Silver, Gold",
    schedule="0 4 * * 0",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=90),
    default_args={"owner": "csc5355", "retries": 1, "retry_delay": timedelta(minutes=3),
                  "execution_timeout": timedelta(minutes=15)},
    tags=["csc5355", "iceberg", "maintenance"],
    doc_md=__doc__,
)
def csc5355_iceberg_maintenance():

    @task(retries=2, retry_delay=timedelta(minutes=1), execution_timeout=timedelta(minutes=2))
    def check_trino():
        return platform.check_trino()

    @task(retries=0)
    def protected_tables_before():
        return ops.protected_fingerprint()

    @task(task_id="manifest_before")
    def manifest_before():
        return ops.export_catalog_manifest()

    def maintain(table: str):
        @task(task_id="maintain_" + table.split(".")[2])
        def _maintain():
            return ops.maintain_table(table)
        return _maintain()

    @task_group(group_id="bronze")
    def bronze():
        @task(retries=3, retry_delay=timedelta(minutes=5), execution_timeout=timedelta(minutes=2))
        def check_sink_quiet():
            return ops.check_sink_quiet()

        check_sink_quiet() >> [maintain(t) for t in ops.MAINTENANCE_TABLES["bronze"]]

    @task_group(group_id="silver")
    def silver():
        [maintain(t) for t in ops.MAINTENANCE_TABLES["silver"]]

    @task_group(group_id="gold")
    def gold():
        [maintain(t) for t in ops.MAINTENANCE_TABLES["gold"]]

    @task(retries=0, trigger_rule="all_done")
    def protected_tables_after(before: dict):
        return ops.compare_protected(before, ops.protected_fingerprint())

    @task(task_id="manifest_after", trigger_rule="all_done")
    def manifest_after():
        return ops.export_catalog_manifest()

    @task(retries=0)
    def maintenance_succeeded():
        """Leaf with all_success: the run is FAILED if any maintenance or check failed
        (manifest_after runs regardless and would otherwise decide the run state)."""
        return "all maintenance tasks and the protected-table check succeeded"

    before = protected_tables_before()
    groups = [bronze(), silver(), gold()]
    check_trino() >> before >> manifest_before() >> groups
    after = protected_tables_after(before)
    groups >> after >> manifest_after()
    [*groups, after] >> maintenance_succeeded()


csc5355_iceberg_maintenance()
