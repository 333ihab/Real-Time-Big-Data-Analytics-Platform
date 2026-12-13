"""Offline tests of the Phase 6 maintenance guards and manifest generation.

No Trino or catalog access: run inside an Airflow container with the DAGs folder
on the path:

    docker exec -i csc5355-airflow-scheduler env PYTHONPATH=/opt/airflow/dags \
        python - < airflow/tests/test_iceberg_ops.py
"""
import csc5355_iceberg_ops as ops


def expect_refused(table):
    try:
        ops.guard_table(table)
    except ops.ProtectedTableError as exc:
        print(f"PASS refused {table}: {exc}")
        return
    raise AssertionError(f"FAIL {table} was not refused")


# 1. raw and everything outside the allow-list is refused before any SQL is built.
for t in ("iceberg.raw.access_logs", "iceberg.raw.anything", "iceberg.phase3_test.bronze_cdc",
          "iceberg.airflow_failtest.access_logs", "iceberg.dbt_dev.mart_daily_traffic",
          "iceberg.gold.unknown_table", "iceberg.gold.daily_traffic; DROP TABLE x", "gold.daily_traffic"):
    expect_refused(t)

# 2. maintain_table refuses raw before touching Trino (guard is its first statement).
try:
    ops.maintain_table("iceberg.raw.access_logs")
    raise AssertionError("FAIL maintain_table accepted raw")
except ops.ProtectedTableError:
    print("PASS maintain_table refuses iceberg.raw.access_logs without running SQL")

# 3. the allow-list is exactly the 11 Bronze/Silver/Gold production tables.
allowed = sorted(t for ts in ops.MAINTENANCE_TABLES.values() for t in ts)
assert len(allowed) == 11, allowed
assert not any(".raw." in t for t in allowed)
for t in allowed:
    ops.guard_table(t)
print(f"PASS {len(allowed)} allow-listed tables accepted, none in raw")

# 4. raw is required in the manifest (it must stay recoverable) but never maintained.
assert "raw.access_logs" in ops.REQUIRED_TABLES and len(ops.REQUIRED_TABLES) == 12
print("PASS manifest requires the 12 production tables, raw included")

# 5. register statements: one CREATE SCHEMA per namespace, one CALL per table, quoted safely.
sql = ops.register_statements([
    {"table": "bronze.access_logs_cdc", "location": "s3://iceberg/bronze/access_logs_cdc",
     "metadata_location": "s3://iceberg/bronze/access_logs_cdc/metadata/00006-abc.metadata.json"},
    {"table": "gold.o'brien", "location": "s3://iceberg/gold/x", "metadata_location": "s3://iceberg/gold/x/metadata/00001-y.metadata.json"},
])
assert sql.count("CREATE SCHEMA IF NOT EXISTS") == 2 and sql.count("CALL iceberg.system.register_table") == 2
assert "metadata_file_name => '00006-abc.metadata.json'" in sql and "'o''brien'" in sql
print("PASS register_table statements generated and quoted")
print("ALL OFFLINE TESTS PASSED")
