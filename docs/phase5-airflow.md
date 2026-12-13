# Phase 5: Apache Airflow orchestration

Airflow 3.3.2 orchestrates the analytics part of the platform:
Bronze → Silver → Gold → dbt marts, with validation gates between the layers.

It also monitors the ingestion pipeline (PostgreSQL → Debezium → Kafka → Iceberg
Bronze), which keeps running continuously outside Airflow. Airflow never starts a
second ingestion process and never restarts a connector.

## 1. Architecture

```
            ┌────────────── Compose project "csc5355-airflow" (airflow/compose.airflow.yaml) ──────────────┐
            │  airflow-apiserver  :8090 ─┐   airflow-scheduler (LocalExecutor, runs the tasks)            │
            │  airflow-dag-processor      ├── airflow-postgres (metadata DB, volume airflow-postgres-data)  │
            │  airflow-init (one-shot: db migrate + admin user)   task logs → volume airflow-logs           │
            └───────────────┬──────────────────────────────────────────────────────────────────────────────┘
                            │ joins the existing network csc5355-dataplatform_default (external)
            ┌───────────────┴──────── Compose project "csc5355-dataplatform" (compose.yaml, unchanged) ────────┐
            │ trino:8080 ── iceberg-rest (in-memory catalog) ── minio (Silo)    kafka-connect:8083 (Debezium,   │
            │ postgres (source)   kafka                                          Iceberg sink)                 │
            └──────────────────────────────────────────────────────────────────────────────────────────────────┘
```

The two projects are deliberately separate. Airflow joins the platform's existing
Docker network as an *external* network and has its own Compose project, so
`docker compose up`, `down` or `--build` on Airflow can never recreate or restart
a platform container. This protects the in-memory Iceberg REST catalog.

### Docker services

| Service | Image | Role | Health check | Restart | Memory limit |
|---|---|---|---|---|---|
| `airflow-postgres` | `postgres:16-alpine` | Airflow metadata DB (separate from the source PostgreSQL) | `pg_isready` | unless-stopped | 256 MiB |
| `airflow-init` | `csc5355-airflow:3.3.2` | One-shot: `airflow db migrate`, creates the admin user, prepares the log volume | – (must exit 0) | no | – |
| `airflow-apiserver` | `csc5355-airflow:3.3.2` | UI and REST API, host port **8090** (Trino uses 8080) | `GET /api/v2/monitor/health` | unless-stopped | 1 GiB |
| `airflow-scheduler` | `csc5355-airflow:3.3.2` | Scheduling plus LocalExecutor (task processes, including dbt, run here) | `GET :8974/health` | unless-stopped | 1.5 GiB |
| `airflow-dag-processor` | `csc5355-airflow:3.3.2` | Parses the DAG files (a separate component in Airflow 3) | `airflow jobs check --job-type DagProcessorJob` (every 60 s) | unless-stopped | 768 MiB |

Not deployed: Celery, Redis, workers, triggerer (no deferrable tasks), Flower.

The metadata DB is its own container rather than a database on the source
PostgreSQL. Airflow's writes would otherwise add WAL on the CDC source cluster,
which the Debezium replication slot has to retain.

### Resources

Docker Desktop has 4 CPUs and 7.76 GiB. Before Airflow, the platform used about
4.3 GiB (Trino 1.6 GiB, Kafka 1.0 GiB, Kafka Connect 0.8 GiB, ...), leaving about
3.1 GiB.

Measured Airflow usage after the test runs:

| Service | Memory |
|---|---|
| scheduler | 0.50 GiB |
| apiserver | 0.31 GiB |
| dag-processor | 0.23 GiB |
| metadata DB | 0.07 GiB |
| **Total** | **≈ 1.1 GiB** |

To stay within the remaining capacity:
- memory limits are set per service;
- the API server runs 1 worker;
- `parallelism` is 4.

### Image

`airflow/Dockerfile` builds on the official `apache/airflow:3.3.2-python3.12` and adds:

| Addition | Version | How |
|---|---|---|
| `apache-airflow-providers-trino` | 6.6.1 | Pinned by Airflow's official constraints file for 3.3.2 / Python 3.12 |
| dbt in its own virtual environment `/opt/dbt-venv` | dbt-core 1.12.8, dbt-trino 1.12.0 | Installed from the same pinned `dbt_project/requirements.txt` |

`airflow/Dockerfile.dockerignore` limits the build context to that one requirements
file, so no `.env`, data, plugins or virtual environment is ever sent to Docker.

**Why not `dbt_project/.venv`:** that environment is a Windows one
(`Scripts\dbt.exe`), and Airflow runs only in Linux containers. The image therefore
has its own dbt environment, built from the same pinned versions. It runs the same
`dbt_project` (mounted read-only) with the same `prod` target, so there is no
second dbt project and no model change.

### Mounts

| Host | Container | Mode |
|---|---|---|
| `airflow/dags` | `/opt/airflow/dags` | read-only |
| `sql/` | `/opt/airflow/project/sql` | read-only |
| `dbt_project/` | `/opt/airflow/dbt_project` | read-only (dbt writes its target and log folders under `/tmp/dbt/<run_id>`) |
| volume `airflow-logs` | `/opt/airflow/logs` | task logs, persistent |

### Timezone

- **Containers:** `TZ=UTC` and `AIRFLOW__CORE__DEFAULT_TIMEZONE=utc`. All platform data (Debezium timestamps, Silver `created_at`, Gold dates and hours) is in UTC, so schedules use UTC too.
- **Schedule:** the daily run is at 02:00 UTC, which is 03:00 in Morocco (the host's time zone, Africa/Casablanca, currently UTC+1).
- **UI:** the user menu can switch the display to local time.

### Credentials

`airflow/.env` (git-ignored, generated with random values) holds:
- the metadata DB password;
- the Fernet key;
- the JWT and API secret keys;
- the admin user name and password.

`airflow/.env.example` is the template with placeholders.

The Trino connection (`AIRFLOW_CONN_TRINO_DEFAULT`) has no secret, because Trino has
no authentication in this project. dbt reads its connection from environment
variables (`TRINO_HOST=trino`, and so on), as in Phase 4.

The two plaintext credential files found in Phase 4
(`kafka-connect/config/postgres-connector.json` and
`trino/catalog/iceberg.properties`) are **not** used, read or mounted by Airflow.
Their remediation is still pending approval.

## 2. DAGs

### `csc5355_data_platform_pipeline`

```
check_trino ──► check_bronze_table ──┐
check_cdc_connectors ────────────────┴─► silver.create_tables ─► silver.quarantine ─► silver.merge_current_state ─► silver.validate
   ─► gold.create_tables ─► gold.refresh ─► gold.validate ─► dbt.run_prod ─► dbt.test_prod ─► record_completion
```

| Task | What it runs | Retries | Timeout |
|---|---|---|---|
| `check_trino` | `GET http://trino:8080/v1/info` (must be ACTIVE, not starting) plus `SELECT 1` | 2 (1 min apart) | 2 min |
| `check_cdc_connectors` | Kafka Connect `GET /connectors?expand=status`: `postgres-cdc` and `iceberg-sink-bronze-access-logs`, connector and every task must be RUNNING. **Report only, never restarts.** | 1 (2 min apart) | 2 min |
| `check_bronze_table` | Bronze row count, distinct Kafka coordinates, latest snapshot; fails if missing or empty | 1 | 3 min |
| `silver.create_tables` | `sql/silver/00_create_silver.sql` (`IF NOT EXISTS`) | 1 | 10 min |
| `silver.quarantine` | `sql/silver/01_quarantine_invalid_events.sql` | 1 (idempotent MERGE) | 10 min |
| `silver.merge_current_state` | `sql/silver/02_merge_current_state.sql` | 1 (idempotent MERGE) | 10 min |
| `silver.validate` | `sql/silver/03_validate_silver.sql`; **fails if any check is not PASS** | 0 | 10 min |
| `gold.create_tables` | `sql/gold/00_create_gold.sql` | 1 | 10 min |
| `gold.refresh` | `sql/gold/01_refresh_gold.sql` | 1 (idempotent) | 10 min |
| `gold.validate` | `sql/gold/02_validate_gold.sql`; **fails if any check is not PASS** | 0 | 10 min |
| `dbt.run_prod` | `dbt run --target prod` | 1 | 15 min |
| `dbt.test_prod` | `dbt test --target prod` (62 tests) | 0 | 15 min |
| `record_completion` | Logs and returns (as XCom) a JSON summary: Bronze/Silver/quarantine/mart counts and dbt result counts | 0 | 3 min |

**DAG settings:**

| Setting | Value | Why |
|---|---|---|
| `schedule` | `0 2 * * *` (daily, UTC) | |
| `catchup` | False | |
| `max_active_runs` | 1 | Silver and Gold MERGEs never overlap |
| `dagrun_timeout` | 60 min | |
| Defaults | retries 1, `retry_delay` 2 min, `execution_timeout` 10 min | |

Every retry count is finite, so there is no infinite retry loop. Validation and
dbt-test tasks are never retried, because their result is deterministic.

**Gates:**
- Every task uses the default trigger rule `all_success`.
- A failed Silver validation marks every Gold and dbt task `upstream_failed`, so they never start.
- A failed Gold validation stops dbt.
- A failed dbt test fails `dbt.test_prod`; `record_completion` becomes `upstream_failed` and the run ends FAILED.
- An unhealthy connector also stops the run before Silver.

**No transformation logic in Python.** The DAG executes the existing files in
`sql/` and the existing dbt project. The helper module
(`airflow/dags/csc5355_platform.py`) only does the following:
- It substitutes `${BRONZE_TABLE}`, `${SILVER_SCHEMA}` and `${GOLD_SCHEMA}`, exactly like `sql/run_sql.sh`.
- It splits each file into statements with `sqlparse`, which handles comments; the SQL comments contain `;`.
- It runs the statements in order through the Airflow Trino connection and logs every result set.
- It turns any `result <> 'PASS'` row of a validation script into a task failure.

**Params (for tests only):**
- `bronze_table`, `silver_schema` and `gold_schema` default to production (`iceberg.bronze.access_logs_cdc`, `iceberg.silver`, `iceberg.gold`).
- They let the SQL steps run against an isolated namespace, and are validated against `iceberg.<schema>[.<table>]`.
- The dbt tasks refuse to run unless all three are the production values, because dbt prod always reads production Silver.

### `csc5355_cdc_health_monitor`

Every 30 minutes (`*/30 * * * *`, no retries), it runs `check_cdc_connectors` and
`check_trino` in parallel.
- **A failure** turns the run red in the UI. The task log holds the connector, the
  failing state, the worker, and the first line of the Kafka Connect task trace,
  followed by:
  "No automatic restart is attempted. Recovery is an operator decision".
- **Recovery** stays an explicit operator decision. For the known Iceberg-sink
  commit-timeout risk, see `docs/phase3-medallion.md` §6.

## 3. Monitoring and logging

| Need | Where |
|---|---|
| Execution history | UI → DAG → Runs (state, duration, run type, note); REST `GET /api/v2/dags/{dag_id}/dagRuns` |
| Task logs | UI → task instance → Logs. Stored as JSON lines in the `airflow-logs` volume (`/opt/airflow/logs/dag_id=…/run_id=…/task_id=…/attempt=N.log`). Every SQL statement, its result table, every dbt line and every check result is logged. |
| Failure notification | The failed task and the run turn red in the UI. The exception message states what failed and what to do, e.g. `VALIDATION FAILED in sql/silver/03_validate_silver.sql: 2 of 8 checks failed: …`. No external service. |
| Connector health | `check_cdc_connectors` (pipeline and monitor DAG) |
| Trino health | `check_trino` (pipeline and monitor DAG) |
| Airflow health | `http://localhost:8090/api/v2/monitor/health` (metadata DB, scheduler, DAG processor), plus the Docker health checks |
| Run summary | `record_completion` log line `PIPELINE COMPLETED SUCCESSFULLY: {…}` and its XCom |

## 4. Deployment and operation

Run from the repository root. On this machine the Docker CLI is used through WSL
Ubuntu, from `/mnt/c/Users/Justk/source/repos/CSC5355-DataPlatform`.

```bash
# first time: create airflow/.env from airflow/.env.example with random values
docker compose -f airflow/compose.airflow.yaml build
docker compose -f airflow/compose.airflow.yaml up -d          # Airflow services only
docker compose -f airflow/compose.airflow.yaml ps
```

- **UI:** http://localhost:8090. The user is `admin`; the password is `_AIRFLOW_WWW_USER_PASSWORD` in `airflow/.env`.
- **Pausing:** new DAGs start paused. Both DAGs were unpaused on 2026-12-10.
- **Manual run:** UI → *Trigger*, or `airflow dags trigger csc5355_data_platform_pipeline` inside the scheduler container.
- **Stop Airflow only:** `docker compose -f airflow/compose.airflow.yaml stop`. Do **not** add `-v`, which would delete the metadata DB and logs volumes.
- **After a failure:** read the failed task's log, fix the cause, then *Clear* the failed task in the UI. Clearing re-runs it and its downstream tasks.
- **Never** run the platform's `compose.yaml` with `down`/`up --force-recreate` to "fix" Airflow. The Airflow project is independent.

## 5. Test results (2026-12-10)

Before the tests I recorded the following state, to compare against afterwards:
- the snapshot ids of every production Iceberg table (1,179 snapshots);
- the row counts;
- the connector status;
- the platform containers' start times.

| # | Test | Evidence | Result |
|---|---|---|---|
| 1 | Airflow services start | `airflow-init` exited 0 (DB migrated, `User "admin" created with role "Admin"`, version 3.3.2). apiserver, scheduler, dag-processor and airflow-postgres all `healthy` 46 s after start. | PASS |
| 2 | UI/API reachable | `GET /api/v2/monitor/health` → metadatabase, scheduler and dag_processor `healthy`. `GET /` → HTTP 200 HTML. Token login (`POST /auth/token`) and authenticated REST calls → HTTP 200. | PASS |
| 3 | DAG discovered | `airflow dags list` shows `csc5355_data_platform_pipeline` and `csc5355_cdc_health_monitor` (owner csc5355). | PASS |
| 4 | DAG parses without errors | `airflow dags list-import-errors` → `No data found`. | PASS |
| 5 | Dependencies correct | REST `GET /api/v2/dags/csc5355_data_platform_pipeline/tasks`: the downstream ids form exactly the chain in §2; every trigger rule is `all_success`; retries and timeouts as in the table. | PASS |
| 6 | Successful run | Run `scheduled__2026-12-10T02:00:00+00:00` (scheduled; started when the DAG was unpaused) → **success** in 53 s, all 13 tasks success on the first try. See the details below. | PASS |
| 7 | Controlled validation failure blocks downstream | See below. | PASS |
| 8 | Subsequent successful run | Manual run `test8_successful_run_after_failure` → **success** in 43 s, 13/13 tasks success on the first try. Silver 8/8, Gold 7/7, dbt 62/62. Same summary counts as test 6. | PASS |
| 9 | Connectors stay RUNNING | `postgres-cdc` and `iceberg-sink-bronze-access-logs`: connector and task 0 RUNNING after all runs. The health-monitor run `scheduled__2026-12-10T17:30` succeeded. Kafka Connect logged 0 `ERROR`/`InvalidTxnState`/`NotRunningException` lines since 17:30. No platform container restarted: every start time predates Phase 5 and the restart count is 0. | PASS |
| 10 | Iceberg tables and snapshots preserved | See below. | PASS |

**Test 6 details:**
- **Checks:** both connectors RUNNING; Bronze 21 events, 21 distinct Kafka coordinates, snapshot `5715379237547314456`.
- **SQL:** Silver checks 8/8 PASS and Gold checks 7/7 PASS. The quarantine, merge and Gold MERGE/DELETE statements changed 0 rows (no new CDC data).
- **dbt:** `dbt run --target prod` PASS=9; `dbt test --target prod` PASS=62.
- **Summary logged:** `{"bronze_events": 21, "silver_rows": 8, "quarantined_events": 3, "mart_daily_traffic": 6, "mart_status_code_summary": 6, "mart_server_performance": 3, "mart_hourly_traffic": 3}`, dbt `{"run": {"success": 9}, "test": {"pass": 62}}`.

**Test 7 details:**
- **Setup:** an isolated namespace `iceberg.airflow_failtest` holding a copy of Silver plus one injected invalid row (id 990001, `response_time_ms = -1`, not present in Bronze).
- **Trigger:** manual run `test7_controlled_validation_failure` with conf `silver_schema` = `gold_schema` = `iceberg.airflow_failtest`.
- **Result:** `silver.validate` failed on its first try with `VALIDATION FAILED in sql/silver/03_validate_silver.sql: 2 of 8 checks failed: silver_rows_pass_dq_rules (violations=1), silver_equals_latest_valid_state (violations=1)`.
  - Every Gold task, every dbt task and `record_completion` show `upstream_failed` and never started.
  - The run ended **failed**, and no Gold table was created in the test namespace.

**Test 10 details:**
- All 1,179 snapshots recorded before Phase 5 still exist; 0 are missing.
- The only new snapshots are 2 per `gold.mart_*` table, one per successful run, from `CREATE OR REPLACE TABLE`.
- Bronze, Silver, quarantine, the 4 SQL Gold tables and `raw.access_logs` have no new snapshot: their data is unchanged.
- Counts are unchanged: Bronze 21 (21 distinct offsets), Silver 8, quarantine 3, raw 1,158.

Run history in Airflow: `scheduled__…02:00` success, `test7_controlled_validation_failure` failed (as intended), `test8_successful_run_after_failure` success.

## 6. Limitations

- **dbt environment in the image.** dbt runs from an environment inside the image (`/opt/dbt-venv`), not from the host's Windows `dbt_project/.venv`. Both are pinned by `dbt_project/requirements.txt`, so their versions match.
- **Snapshot growth.**
  - Every successful pipeline run adds one snapshot to each `gold.mart_*` table (`CREATE OR REPLACE`).
  - Bronze keeps growing from CDC.
  - No snapshot expiry or compaction is scheduled yet; that would be a maintenance DAG in a later phase.
- **The sink risk remains.** The Iceberg sink's idle-commit timeout and transaction-state risk (Phase 3) is unchanged. A failure is detected and reported (pipeline gate plus the monitor DAG), but not repaired.
- **In-memory catalog.** Losing the REST catalog would make `check_bronze_table` fail with an explanatory message. Airflow does not try to recreate tables.
- **Test namespace kept as evidence.** `iceberg.airflow_failtest` holds the injected-failure copy of Silver and its quarantine table. It is isolated from production and was not dropped.
- **Single-node setup.** LocalExecutor, one scheduler, and a 30-minute monitor interval are sized for one laptop. If Docker Desktop is short of memory, Trino is the first service at risk.
- **Two DAGs active.** The pipeline runs daily at 02:00 UTC and the monitor every 30 minutes. Pause them in the UI if the laptop needs the resources.
