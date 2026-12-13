# CSC5355 - Data Platform

## Project Overview
A data platform for batch and real-time access log processing.

## Architecture
- PostgreSQL
- Apache Kafka
- MinIO
- Apache Iceberg
- Apache Airflow
- Trino
- dbt

## Deployment
Docker Compose

## Data flow (implemented so far)
PostgreSQL → Debezium (Kafka Connect) → Kafka `csc5355.public.access_logs`
→ Apache Iceberg Kafka Connect Sink → Iceberg Bronze table `iceberg.bronze.access_logs_cdc` (Parquet) → Trino.

See [docs/phase2-iceberg-bronze-sink.md](docs/phase2-iceberg-bronze-sink.md) for installation,
configuration, the Bronze schema, delivery guarantees, verification queries and known limitations.

Bronze → Silver → Gold (Trino SQL, Iceberg/Parquet):

- `iceberg.silver.access_logs`: latest valid state per `id` (inserts, updates, deletes applied).
- `iceberg.silver.access_logs_quarantine`: every rejected CDC event, with the reasons and the raw images.
- `iceberg.gold.daily_traffic`, `status_code_summary`, `server_performance`, `hourly_traffic`: built from Silver.

Run order (from the repository root):

```bash
bash sql/run_sql.sh sql/silver/00_create_silver.sql sql/silver/01_quarantine_invalid_events.sql \
                    sql/silver/02_merge_current_state.sql sql/silver/03_validate_silver.sql
bash sql/run_sql.sh sql/gold/00_create_gold.sql sql/gold/01_refresh_gold.sql sql/gold/02_validate_gold.sql
```

See [docs/phase3-medallion.md](docs/phase3-medallion.md) for the design, data-quality rules,
ordering and duplicate handling, the test harness, test results and known limitations.

Analytics with dbt (Phase 4): `dbt_project/` builds staging, intermediate and mart models
from `iceberg.silver.access_logs` through Trino (dbt-core 1.12.8, dbt-trino 1.12.0, Python 3.12).
The marts reproduce the Gold tables above, are covered by 62 tests and are published in
production as `iceberg.gold.mart_*` (next to the SQL-built Gold tables, which are unchanged). Connection settings come
from environment variables only. See [dbt_project/README.md](dbt_project/README.md) for setup,
targets, commands, tests and verification results.

## Orchestration (Phase 5)

Apache Airflow 3.3.2 runs as its own Compose project (`airflow/compose.airflow.yaml`) on the
platform network, with LocalExecutor and its own metadata PostgreSQL. It never restarts the platform services.

- `csc5355_data_platform_pipeline` runs daily at 02:00 UTC:
  1. Trino, Bronze and connector checks;
  2. the Silver SQL, then Silver validation;
  3. the Gold SQL, then Gold validation;
  4. `dbt run --target prod`, then `dbt test --target prod`;
  5. a completion summary.

  A failed validation stops every downstream task.
- `csc5355_cdc_health_monitor` runs every 30 minutes and only reports: it checks the Debezium and Iceberg sink
  connectors and Trino, and never restarts anything.

```bash
docker compose -f airflow/compose.airflow.yaml up -d --build   # UI: http://localhost:8090
```

Secrets live in `airflow/.env` (git-ignored; template `airflow/.env.example`). See
[docs/phase5-airflow.md](docs/phase5-airflow.md) for the services, DAG structure, retries and timeouts,
monitoring, operations and test results.

## Reliability and maintenance (Phase 6, steps 1–3)

- **Catalog recovery.** The Iceberg REST catalog keeps its table registrations in memory only.
  - `csc5355_catalog_manifest` runs hourly and records every table's location, metadata file and snapshot.
  - It writes the Trino statements that re-create each registration to `/opt/airflow/logs/catalog-manifest/` (`latest.tsv`, `latest_register.sql`).
  - Trino's `register_table` procedure is enabled (`trino/catalog/iceberg.properties`).
  - Re-registration was rehearsed in a scratch namespace.
- **Iceberg maintenance.** `csc5355_iceberg_maintenance` runs on Sundays at 04:00 UTC.
  - It runs `optimize`, `expire_snapshots` and `remove_orphan_files` with a 7-day retention.
  - Only an allow-list of 11 Bronze, Silver and Gold tables is maintained.
  - `raw.access_logs` is excluded and is verified to be unchanged.
  - Bronze is maintained only when the sink has been quiet for 10 minutes, and the snapshot holding the sink's offsets is never expired.
- **Trino memory.** The heap is capped at 1 GiB (`trino/etc/jvm.config`, mounted by `compose.yaml`), instead of the image's default of 80% of the VM.

See [docs/phase6-reliability.md](docs/phase6-reliability.md) for the recovery runbook, safeguards and test results.

## Team
Individual project
