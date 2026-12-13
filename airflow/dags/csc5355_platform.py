"""Shared helpers for the CSC5355 DAGs.

No transformation logic lives here. The helpers:
  * run the existing SQL files from sql/ through Trino (same placeholder
    substitution as sql/run_sql.sh),
  * turn the PASS/FAIL rows of the validation scripts into task failures,
  * check Trino, the Bronze table and the Kafka Connect connectors,
  * summarise a pipeline run.

Health checks only report. They never restart a connector or a service:
recovery is an explicit operator decision.
"""
from __future__ import annotations

import json
import logging
import os
import re
import urllib.error
import urllib.request
from pathlib import Path

log = logging.getLogger(__name__)

SQL_DIR = Path(os.environ.get("CSC5355_SQL_DIR", "/opt/airflow/project/sql"))
TRINO_URL = os.environ.get("CSC5355_TRINO_URL", "http://trino:8080")
CONNECT_URL = os.environ.get("CSC5355_CONNECT_URL", "http://kafka-connect:8083")
TRINO_CONN_ID = "trino_default"
EXPECTED_CONNECTORS = ("postgres-cdc", "iceberg-sink-bronze-access-logs")

# Production objects; identical to the defaults of sql/run_sql.sh.
PRODUCTION_TARGETS = {
    "BRONZE_TABLE": "iceberg.bronze.access_logs_cdc",
    "SILVER_SCHEMA": "iceberg.silver",
    "GOLD_SCHEMA": "iceberg.gold",
}
_TABLE_RE = re.compile(r"^iceberg\.[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")
_SCHEMA_RE = re.compile(r"^iceberg\.[a-z][a-z0-9_]*$")
_PLACEHOLDER_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


class PlatformCheckError(RuntimeError):
    """A health check or validation failed. The message explains what to do."""


# --------------------------------------------------------------------- targets
def resolve_targets(params: dict | None) -> dict[str, str]:
    """Map DAG params to SQL placeholders, rejecting anything but iceberg names."""
    params = params or {}
    targets = {
        "BRONZE_TABLE": params.get("bronze_table") or PRODUCTION_TARGETS["BRONZE_TABLE"],
        "SILVER_SCHEMA": params.get("silver_schema") or PRODUCTION_TARGETS["SILVER_SCHEMA"],
        "GOLD_SCHEMA": params.get("gold_schema") or PRODUCTION_TARGETS["GOLD_SCHEMA"],
    }
    if not _TABLE_RE.match(targets["BRONZE_TABLE"]):
        raise ValueError(f"bronze_table must look like iceberg.<schema>.<table>: {targets['BRONZE_TABLE']!r}")
    for key in ("SILVER_SCHEMA", "GOLD_SCHEMA"):
        if not _SCHEMA_RE.match(targets[key]):
            raise ValueError(f"{key.lower()} must look like iceberg.<schema>: {targets[key]!r}")
    return targets


def is_production(targets: dict[str, str]) -> bool:
    return targets == PRODUCTION_TARGETS


def require_production_targets(params: dict | None) -> None:
    """dbt prod always reads production Silver; refuse runs with overridden targets."""
    targets = resolve_targets(params)
    if not is_production(targets):
        raise PlatformCheckError(
            "dbt production tasks only run for the production targets "
            f"{PRODUCTION_TARGETS}; this run uses {targets}. Refusing to publish "
            "gold.mart_* from a non-production pipeline run."
        )


# ------------------------------------------------------------------ SQL runner
def render_sql(relpath: str, targets: dict[str, str]) -> str:
    path = SQL_DIR / relpath
    text = path.read_text(encoding="utf-8")
    missing = sorted({m for m in _PLACEHOLDER_RE.findall(text) if m not in targets})
    if missing:
        raise ValueError(f"{relpath}: unknown placeholders {missing}")
    return _PLACEHOLDER_RE.sub(lambda m: targets[m.group(1)], text)


def split_statements(sql_text: str) -> list[str]:
    """Split on ';' outside strings and comments (comments contain ';')."""
    import sqlparse

    cleaned = sqlparse.format(sql_text, strip_comments=True)
    statements = []
    for raw in sqlparse.split(cleaned):
        stmt = raw.strip().rstrip(";").strip()
        if stmt:
            statements.append(stmt)
    return statements


def _trino_connection():
    from airflow.providers.trino.hooks.trino import TrinoHook

    return TrinoHook(trino_conn_id=TRINO_CONN_ID).get_conn()


def _format_rows(columns: list[str], rows: list) -> str:
    if not columns:
        return "(no result set)"
    widths = [max(len(str(c)), *(len(str(r[i])) for r in rows)) if rows else len(str(c))
              for i, c in enumerate(columns)]
    line = lambda vals: " | ".join(str(v).ljust(w) for v, w in zip(vals, widths))
    out = [line(columns), "-+-".join("-" * w for w in widths)]
    out += [line(r) for r in rows]
    out.append(f"({len(rows)} row{'s' if len(rows) != 1 else ''})")
    return "\n".join(out)


def run_sql_file(relpath: str, params: dict | None, validation: bool = False) -> dict:
    """Execute every statement of an existing SQL file, in order, through Trino.

    validation=True: every result row that has a `result` column must be PASS;
    otherwise the task fails with the failing check names.
    """
    targets = resolve_targets(params)
    statements = split_statements(render_sql(relpath, targets))
    log.info("Running sql/%s (%d statements) with %s", relpath, len(statements), targets)

    summary = {"file": relpath, "targets": targets, "statements": []}
    failed_checks, checks_seen = [], 0
    conn = _trino_connection()
    try:
        cur = conn.cursor()
        for i, stmt in enumerate(statements, 1):
            head = " ".join(stmt.split())[:150]
            log.info("[%d/%d] %s", i, len(statements), head)
            cur.execute(stmt)
            rows = cur.fetchall()
            columns = [d[0] for d in cur.description] if cur.description else []
            log.info("result:\n%s", _format_rows(columns, rows))
            entry = {"statement": i, "kind": head.split(" ", 1)[0].upper(), "rows": len(rows)}
            if columns == ["rows"] and rows:
                entry["rows_affected"] = rows[0][0]
            if "result" in columns:
                idx = columns.index("result")
                for r in rows:
                    checks_seen += 1
                    if r[idx] != "PASS":
                        failed_checks.append(dict(zip(columns, r)))
            summary["statements"].append(entry)
    finally:
        conn.close()

    if validation:
        summary["checks"] = checks_seen
        summary["failed_checks"] = failed_checks
        if checks_seen == 0:
            raise PlatformCheckError(f"sql/{relpath} returned no PASS/FAIL checks; cannot validate.")
        if failed_checks:
            names = ", ".join(
                f"{c.get('check_name')} ({', '.join(f'{k}={v}' for k, v in c.items() if k not in ('check_name', 'result'))})"
                for c in failed_checks
            )
            raise PlatformCheckError(
                f"VALIDATION FAILED in sql/{relpath}: {len(failed_checks)} of {checks_seen} checks failed: "
                f"{names}. Downstream tasks will not run. Inspect the checks above, fix the data or "
                "the cause, then clear this task."
            )
        log.info("All %d checks PASS in sql/%s", checks_seen, relpath)
    return summary


def query(sql: str) -> list[tuple]:
    conn = _trino_connection()
    try:
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall()
    finally:
        conn.close()


# --------------------------------------------------------------- health checks
def _http_json(url: str, timeout: int = 15):
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def check_trino() -> dict:
    try:
        info = _http_json(f"{TRINO_URL}/v1/info")
    except (urllib.error.URLError, OSError) as exc:
        raise PlatformCheckError(f"Trino is not reachable at {TRINO_URL}: {exc}") from exc
    if info.get("starting") or info.get("state") != "ACTIVE":
        raise PlatformCheckError(f"Trino is not ready: state={info.get('state')} starting={info.get('starting')}")
    one = query("SELECT 1")
    if one != [[1]] and one != [(1,)]:
        raise PlatformCheckError(f"Trino test query returned {one!r}")
    result = {"version": info.get("nodeVersion", {}).get("version"), "state": info.get("state"),
              "uptime": info.get("uptime")}
    log.info("Trino healthy: %s", result)
    return result


def check_bronze_table(params: dict | None) -> dict:
    targets = resolve_targets(params)
    table = targets["BRONZE_TABLE"]
    catalog, schema, name = table.split(".")
    try:
        rows, coords, max_offset = query(
            f"SELECT count(*), count(DISTINCT (_kafka_partition, _kafka_offset)), max(_kafka_offset) FROM {table}")[0]
        snap = query(
            f'SELECT snapshot_id, committed_at FROM {catalog}.{schema}."{name}$snapshots" '
            "ORDER BY committed_at DESC LIMIT 1")
    except Exception as exc:  # table missing, catalog lost, Trino error
        raise PlatformCheckError(
            f"Bronze table {table} is not available: {exc}. If the Iceberg REST catalog was "
            "restarted, its in-memory catalog lost the table pointers (see docs/phase2-iceberg-bronze-sink.md)."
        ) from exc
    if rows == 0 or not snap:
        raise PlatformCheckError(f"Bronze table {table} is empty or has no snapshot.")
    result = {"table": table, "rows": rows, "distinct_kafka_coordinates": coords,
              "max_kafka_offset": max_offset, "current_snapshot_id": snap[0][0],
              "snapshot_committed_at": str(snap[0][1])}
    if coords != rows:
        log.warning("Bronze holds %d redelivered events (handled by the Silver duplicate rule).", rows - coords)
    log.info("Bronze available: %s", result)
    return result


def check_cdc_connectors() -> dict:
    """Verify every expected connector and task is RUNNING. Never restarts anything."""
    try:
        status = _http_json(f"{CONNECT_URL}/connectors?expand=status")
    except (urllib.error.URLError, OSError) as exc:
        raise PlatformCheckError(f"Kafka Connect REST API is not reachable at {CONNECT_URL}: {exc}") from exc

    report, problems = {}, []
    for name in EXPECTED_CONNECTORS:
        entry = status.get(name)
        if entry is None:
            problems.append(f"connector {name!r} is not registered")
            continue
        st = entry["status"]
        conn_state = st["connector"]["state"]
        tasks = st.get("tasks", [])
        report[name] = {"connector": conn_state, "tasks": {t["id"]: t["state"] for t in tasks}}
        if conn_state != "RUNNING":
            problems.append(f"connector {name!r} is {conn_state}")
        if not tasks:
            problems.append(f"connector {name!r} has no tasks")
        for t in tasks:
            if t["state"] != "RUNNING":
                first = (t.get("trace") or "").strip().splitlines()[:1]
                problems.append(f"{name!r} task {t['id']} is {t['state']} on {t.get('worker_id')}"
                                + (f": {first[0]}" if first else ""))
    log.info("Connector status: %s", json.dumps(report))
    if problems:
        raise PlatformCheckError(
            "CDC CONNECTOR UNHEALTHY: " + "; ".join(problems) + ". No automatic restart is attempted. "
            "Recovery is an operator decision: inspect the task trace "
            f"({CONNECT_URL}/connectors/<name>/status) and the Kafka Connect logs first."
        )
    return report


# --------------------------------------------------------------- run summary
def summarize_run(params: dict | None, dbt_base: str) -> dict:
    targets = resolve_targets(params)
    silver, gold = targets["SILVER_SCHEMA"], targets["GOLD_SCHEMA"]
    counts = query(
        f"SELECT (SELECT count(*) FROM {targets['BRONZE_TABLE']}), "
        f"(SELECT count(*) FROM {silver}.access_logs), "
        f"(SELECT count(*) FROM {silver}.access_logs_quarantine), "
        f"(SELECT count(*) FROM {gold}.mart_daily_traffic), "
        f"(SELECT count(*) FROM {gold}.mart_status_code_summary), "
        f"(SELECT count(*) FROM {gold}.mart_server_performance), "
        f"(SELECT count(*) FROM {gold}.mart_hourly_traffic)")[0]
    keys = ["bronze_events", "silver_rows", "quarantined_events", "mart_daily_traffic",
            "mart_status_code_summary", "mart_server_performance", "mart_hourly_traffic"]
    summary = {"counts": dict(zip(keys, counts)), "dbt": {}}
    for step in ("run", "test"):
        path = Path(dbt_base) / step / "run_results.json"
        if path.exists():
            results = json.loads(path.read_text(encoding="utf-8"))["results"]
            by_status: dict[str, int] = {}
            for r in results:
                by_status[r["status"]] = by_status.get(r["status"], 0) + 1
            summary["dbt"][step] = by_status
    log.info("PIPELINE COMPLETED SUCCESSFULLY: %s", json.dumps(summary, default=str))
    return summary
