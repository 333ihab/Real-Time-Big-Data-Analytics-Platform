"""Iceberg operations helpers for the CSC5355 DAGs (Phase 6).

Two jobs, neither of which contains business logic:

1. Catalog recovery manifest. The Iceberg REST catalog keeps its table
   pointers in memory only. The manifest records, for every registered table,
   its location, current metadata file and current snapshot, and generates the
   Trino `register_table` statements that would re-create each registration.
   Reading the catalog is read-only (HTTP GET); nothing is ever registered,
   unregistered or changed here.

2. Table maintenance through Trino: optimize (small-file compaction),
   expire_snapshots and remove_orphan_files, with a 7-day retention, on an
   explicit allow-list of Bronze, Silver and Gold tables.

   * raw.access_logs, and every table outside the allow-list, is refused before
     any statement is built. Its snapshots and history are never touched.
   * Bronze is written by the Iceberg Kafka sink, which stores its consumer
     offsets in the summary of each snapshot it commits and, after a restart,
     walks back through the snapshot history to find the newest one. The
     Bronze retention is therefore stretched so that the newest sink-committed
     snapshot is never expired.
"""
from __future__ import annotations

import json
import logging
import os
import re
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import csc5355_platform as platform

log = logging.getLogger(__name__)

ICEBERG_REST_URL = os.environ.get("CSC5355_ICEBERG_REST_URL", "http://iceberg-rest:8181")
TRINO_CATALOG = "iceberg"
# The airflow-logs named volume is the only writable, persistent mount of the
# Airflow containers; it is independent of the catalog and object storage.
MANIFEST_DIR = Path(os.environ.get("CSC5355_MANIFEST_DIR", "/opt/airflow/logs/catalog-manifest"))
MANIFEST_HISTORY_KEEP = 200

# ------------------------------------------------------------------ maintenance
RETENTION = "7d"            # snapshots and orphan files younger than this are kept
OPTIMIZE_THRESHOLD = "128MB"  # same as the tables' write.target-file-size-bytes
SINK_QUIET_MINUTES = 10     # Bronze is maintained only if the sink has not committed recently
SINK_OFFSETS_PREFIX = "kafka.connect.offsets."
BRONZE_TABLE = "iceberg.bronze.access_logs_cdc"

# Explicit allow-list. Anything else (raw, test namespaces, dbt_dev, ...) is refused.
MAINTENANCE_TABLES = {
    "bronze": (BRONZE_TABLE,),
    "silver": (
        "iceberg.silver.access_logs",
        "iceberg.silver.access_logs_quarantine",
    ),
    "gold": (
        "iceberg.gold.daily_traffic",
        "iceberg.gold.hourly_traffic",
        "iceberg.gold.server_performance",
        "iceberg.gold.status_code_summary",
        "iceberg.gold.mart_daily_traffic",
        "iceberg.gold.mart_hourly_traffic",
        "iceberg.gold.mart_server_performance",
        "iceberg.gold.mart_status_code_summary",
    ),
}
PROTECTED_SCHEMAS = frozenset({"raw"})
PROTECTED_TABLES = ("iceberg.raw.access_logs",)
_ALLOWED = frozenset(t for tables in MAINTENANCE_TABLES.values() for t in tables)
_TABLE_RE = re.compile(r"^iceberg\.([a-z][a-z0-9_]*)\.([a-z][a-z0-9_]*)$")

assert not any(t.split(".")[1] in PROTECTED_SCHEMAS for t in _ALLOWED), "protected schema in allow-list"


class ProtectedTableError(platform.PlatformCheckError):
    """Raised before any SQL is built for a table that must not be maintained."""


def guard_table(table: str) -> tuple[str, str]:
    m = _TABLE_RE.match(table)
    if not m:
        raise ProtectedTableError(f"not a valid iceberg table name: {table!r}")
    schema, name = m.groups()
    if schema in PROTECTED_SCHEMAS:
        raise ProtectedTableError(f"{table} is in protected schema {schema!r}; maintenance is refused.")
    if table not in _ALLOWED:
        raise ProtectedTableError(f"{table} is not on the maintenance allow-list; maintenance is refused.")
    return schema, name


def _scalar(sql: str):
    return platform.query(sql)[0][0]


def table_stats(table: str) -> dict:
    schema, name = table.split(".")[1:]
    snaps, newest = platform.query(
        f'SELECT count(*), cast(max(committed_at) AS varchar) FROM {TRINO_CATALOG}.{schema}."{name}$snapshots"')[0]
    data_files, delete_files, size = platform.query(
        f"SELECT count_if(content = 0), count_if(content <> 0), coalesce(sum(file_size_in_bytes), 0) "
        f'FROM {TRINO_CATALOG}.{schema}."{name}$files"')[0]
    rows = _scalar(f"SELECT count(*) FROM {table}")
    return {"rows": rows, "snapshots": snaps, "newest_snapshot": newest, "data_files": data_files,
            "delete_files": delete_files, "bytes": size}


def protected_fingerprint() -> dict:
    """Snapshot count and id checksum of every protected table (read-only)."""
    out = {}
    for table in PROTECTED_TABLES:
        schema, name = table.split(".")[1:]
        count, checksum, newest = platform.query(
            f"SELECT count(*), checksum(snapshot_id), cast(max(committed_at) AS varchar) "
            f'FROM {TRINO_CATALOG}.{schema}."{name}$snapshots"')[0]
        out[table] = {"snapshots": count, "snapshot_id_checksum": checksum.hex() if isinstance(checksum, (bytes, bytearray)) else str(checksum),
                      "newest_snapshot": newest}
    log.info("Protected tables: %s", json.dumps(out))
    return out


def compare_protected(before: dict, after: dict) -> dict:
    if before != after:
        raise platform.PlatformCheckError(
            f"PROTECTED TABLE CHANGED during maintenance: before={before} after={after}")
    log.info("Protected tables unchanged: %s", json.dumps(after))
    return after


def newest_sink_snapshot() -> dict:
    """Newest Bronze snapshot committed by the Iceberg sink (summary holds its offsets)."""
    rows = platform.query(
        "SELECT snapshot_id, cast(committed_at AS varchar), "
        "date_diff('minute', committed_at, current_timestamp) "
        f'FROM {TRINO_CATALOG}.bronze."access_logs_cdc$snapshots" '
        f"WHERE any_match(map_keys(summary), k -> k LIKE '{SINK_OFFSETS_PREFIX}%') "
        "ORDER BY committed_at DESC LIMIT 1")
    if not rows:
        return {}
    sid, committed_at, age_min = rows[0]
    return {"snapshot_id": sid, "committed_at": committed_at, "age_minutes": age_min}


def check_sink_quiet() -> dict:
    """Gate for Bronze maintenance: connectors healthy and no recent sink commit."""
    platform.check_cdc_connectors()
    latest = platform.query(
        "SELECT snapshot_id, date_diff('minute', committed_at, current_timestamp) "
        f'FROM {TRINO_CATALOG}.bronze."access_logs_cdc$snapshots" ORDER BY committed_at DESC LIMIT 1')
    if not latest:
        raise platform.PlatformCheckError("Bronze has no snapshot; not maintaining it.")
    sid, age = latest[0]
    result = {"latest_snapshot_id": sid, "minutes_since_last_commit": age,
              "required_quiet_minutes": SINK_QUIET_MINUTES, "newest_sink_snapshot": newest_sink_snapshot()}
    if age < SINK_QUIET_MINUTES:
        raise platform.PlatformCheckError(
            f"The sink committed to Bronze {age} min ago (< {SINK_QUIET_MINUTES}); events are flowing. "
            "Bronze maintenance waits (task retry) so it does not race the sink's commits.")
    log.info("Sink quiet, Bronze maintenance may run: %s", result)
    return result


def retention_for(table: str) -> str:
    """7 days, stretched for Bronze so the newest sink-committed snapshot survives."""
    if table != BRONZE_TABLE:
        return RETENTION
    sink = newest_sink_snapshot()
    if not sink:
        raise platform.PlatformCheckError("No sink-committed snapshot found in Bronze; refusing to expire.")
    hours = max(7 * 24, sink["age_minutes"] // 60 + 24)
    log.info("Bronze retention %dh keeps the newest sink snapshot %s", hours, sink)
    return f"{hours}h"


def maintain_table(table: str) -> dict:
    """optimize -> expire_snapshots -> remove_orphan_files on one allow-listed table."""
    guard_table(table)
    before = table_stats(table)
    retention = retention_for(table)
    sink_before = newest_sink_snapshot() if table == BRONZE_TABLE else None
    statements = [
        f"ALTER TABLE {table} EXECUTE optimize(file_size_threshold => '{OPTIMIZE_THRESHOLD}')",
        f"ALTER TABLE {table} EXECUTE expire_snapshots(retention_threshold => '{retention}')",
        f"ALTER TABLE {table} EXECUTE remove_orphan_files(retention_threshold => '{RETENTION}')",
    ]
    for stmt in statements:
        guard_table(table)
        log.info("Executing: %s", stmt)
        result = platform.query(stmt)
        log.info("Result: %s", result)
    after = table_stats(table)

    problems = []
    if table == BRONZE_TABLE:
        # The sink may append between the two counts; it never removes rows.
        if after["rows"] < before["rows"]:
            problems.append(f"row count fell {before['rows']} -> {after['rows']}")
        kept = _scalar(f'SELECT count(*) FROM {TRINO_CATALOG}.bronze."access_logs_cdc$snapshots" '
                       f"WHERE snapshot_id = {sink_before['snapshot_id']}")
        if kept != 1:
            problems.append(f"newest sink snapshot {sink_before['snapshot_id']} is no longer present")
    elif after["rows"] != before["rows"]:
        problems.append(f"row count changed {before['rows']} -> {after['rows']}")
    report = {"table": table, "retention": retention, "before": before, "after": after}
    if sink_before:
        report["newest_sink_snapshot"] = sink_before
    log.info("Maintenance report: %s", json.dumps(report, default=str))
    if problems:
        raise platform.PlatformCheckError(f"MAINTENANCE CHECK FAILED for {table}: {'; '.join(problems)}")
    return report


# ------------------------------------------------------------ catalog manifest
def _rest_get(path: str):
    req = urllib.request.Request(f"{ICEBERG_REST_URL}/v1{path}", headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def read_catalog() -> list[dict]:
    """Every table registered in the REST catalog (read-only GET requests)."""
    entries = []
    for ns in _rest_get("/namespaces")["namespaces"]:
        namespace = ".".join(ns)
        for ident in _rest_get(f"/namespaces/{namespace}/tables").get("identifiers", []):
            loaded = _rest_get(f"/namespaces/{namespace}/tables/{ident['name']}")
            meta = loaded["metadata"]
            # Only these fields are kept; the response's "config" block is ignored.
            entries.append({
                "table": f"{namespace}.{ident['name']}",
                "location": meta["location"],
                "metadata_location": loaded["metadata-location"],
                "current_snapshot_id": meta.get("current-snapshot-id"),
                "snapshots": len(meta.get("snapshots") or []),
                "format_version": meta.get("format-version"),
            })
    return sorted(entries, key=lambda e: e["table"])


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def register_statements(entries: list[dict]) -> str:
    lines = [
        "-- Re-create the Iceberg catalog registrations from the recovery manifest.",
        "-- Run ONLY after the in-memory REST catalog has lost its tables. A statement for a",
        "-- table that is still registered fails with 'already exists' and changes nothing.",
        "-- See docs/phase6-reliability.md (catalog recovery runbook) before running it.",
    ]
    for schema in sorted({e["table"].split(".")[0] for e in entries}):
        lines.append(f"CREATE SCHEMA IF NOT EXISTS {TRINO_CATALOG}.{schema};")
    for e in entries:
        schema, name = e["table"].split(".", 1)
        file_name = e["metadata_location"].rsplit("/", 1)[1]
        lines.append(
            f"CALL {TRINO_CATALOG}.system.register_table(schema_name => {_sql_str(schema)}, "
            f"table_name => {_sql_str(name)}, table_location => {_sql_str(e['location'])}, "
            f"metadata_file_name => {_sql_str(file_name)});")
    return "\n".join(lines) + "\n"


# Production tables that must be registered for a manifest to replace latest.tsv.
REQUIRED_TABLES = frozenset(t.split(".", 1)[1] for t in _ALLOWED | set(PROTECTED_TABLES))


def export_catalog_manifest() -> dict:
    entries = read_catalog()
    captured = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    missing = sorted(REQUIRED_TABLES - {e["table"] for e in entries})
    if missing:
        # Never overwrite the last good manifest with an incomplete catalog listing.
        MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
        (MANIFEST_DIR / f"INCOMPLETE_{captured}.json").write_text(
            json.dumps({"listed": entries, "missing": missing}, indent=1), encoding="utf-8")
        raise platform.PlatformCheckError(
            f"The Iceberg REST catalog at {ICEBERG_REST_URL} is missing {len(missing)} production tables: "
            f"{missing}. If it was restarted it has lost its in-memory registrations. latest.tsv and "
            "latest_register.sql were NOT overwritten; follow the recovery runbook in docs/phase6-reliability.md.")
    header = "captured_at\ttable\tlocation\tmetadata_location\tcurrent_snapshot_id\tsnapshots\tformat_version"
    rows = [f"{captured}\t{e['table']}\t{e['location']}\t{e['metadata_location']}\t"
            f"{e['current_snapshot_id']}\t{e['snapshots']}\t{e['format_version']}" for e in entries]
    tsv = header + "\n" + "\n".join(rows) + "\n"
    sql = register_statements(entries)

    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    history = MANIFEST_DIR / "history"
    history.mkdir(exist_ok=True)
    (history / f"manifest_{captured}.tsv").write_text(tsv, encoding="utf-8")
    for fname, content in (("latest.tsv", tsv), ("latest_register.sql", sql)):
        tmp = MANIFEST_DIR / f".{fname}.tmp"
        tmp.write_text(content, encoding="utf-8")
        tmp.replace(MANIFEST_DIR / fname)  # atomic: a reader never sees a half-written file
    old = sorted(history.glob("manifest_*.tsv"))[:-MANIFEST_HISTORY_KEEP]
    for f in old:
        f.unlink()

    log.info("Catalog manifest (%d tables) written to %s:\n%s", len(entries), MANIFEST_DIR, tsv)
    return {"captured_at": captured, "tables": len(entries), "dir": str(MANIFEST_DIR),
            "namespaces": sorted({e["table"].split(".")[0] for e in entries})}
