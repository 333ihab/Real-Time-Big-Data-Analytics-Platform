# Phase 6: Reliability, replication and performance (steps 1–3)

Phase 6 started with a read-only audit against the assignment (`CSC5355 Project.pdf`). The audit ranked
the gaps and proposed an eight-step plan. This document covers the three approved steps:

1. Catalog recovery
2. Iceberg table maintenance
3. Trino memory cap

Steps 4–8 are **not implemented** (see [Remaining plan](#remaining-plan-steps-48-not-started)).

## Audit summary (10 December 2026)

| Area | State found | Priority |
|---|---|---|
| Iceberg catalog | `tabulario/iceberg-rest` keeps every table registration in memory; Trino could not re-register a table | Critical |
| Kafka | 1 combined broker/controller; every topic has replication factor 1, and the CDC topic has 1 partition | Critical |
| Object storage | Silo (a MinIO fork) on 1 node and 1 drive; the assignment asks for MinIO on 3 nodes | High |
| Sink properties | 60 s commit interval (time-based rotation); 128 MB target files (size roll); no `flush.size` equivalent; idle commits time out (30 s timeout < 60 s worker flush) | High |
| Snapshot growth | No maintenance; `raw.access_logs` has 1,155 snapshots and 2.0 GB of metadata for 9.2 MB of data; Bronze had 5 files averaging 13 KB | High |
| PostgreSQL | 1 node; the only replication client is Debezium | High |
| Partitioning | Only Bronze is partitioned, by `day(_kafka_ts)` | Medium |
| Monitoring | Checks connector state only; a sink that is RUNNING but stalled would go unnoticed | Medium |
| Memory | Docker VM 7.76 GiB, about 2.3 GiB available; Trino could grow its heap to 80% of the VM (about 6.2 GiB) | Medium |

## Step 1: catalog recovery

### Problem

The REST catalog stores the pointer from each table name to its current `metadata.json` in memory.
Data and metadata files are safe in object storage, but the pointers would be lost by:
- a restart of `csc5355-iceberg-rest`;
- a Docker Desktop or WSL restart;
- a host reboot.

### What was changed

| Change | File |
|---|---|
| `iceberg.register-table-procedure.enabled=true` (enables `CALL iceberg.system.register_table(...)`) | `trino/catalog/iceberg.properties` |
| Hourly recovery manifest | `airflow/dags/csc5355_catalog_manifest.py`, `airflow/dags/csc5355_iceberg_ops.py` |

The REST catalog was not restarted, reconfigured or written to. The manifest reads it with HTTP `GET` only.

### The manifest

The `csc5355_catalog_manifest` DAG runs every hour at :15. The maintenance DAG also refreshes the manifest before and after each run.

For every registered table it writes, into the Airflow logs volume (`/opt/airflow/logs/catalog-manifest/`):

| File | Content |
|---|---|
| `latest.tsv` | Capture time, table, location, current metadata file, current snapshot id, snapshot count, format version |
| `latest_register.sql` | `CREATE SCHEMA IF NOT EXISTS` per namespace, plus one `CALL iceberg.system.register_table(schema_name, table_name, table_location, metadata_file_name)` per table |
| `history/manifest_<UTC>.tsv` | Every capture; the last 200 are kept |

The 12 production tables must all be listed: Bronze, the 2 Silver tables, the 8 Gold tables, and `raw.access_logs`.
If any is missing, the run **fails** and `latest.*` is **not overwritten**. An `INCOMPLETE_<UTC>.json` file records what was listed.
So a catalog that has just lost its registrations cannot destroy the last good manifest.

Read it:

```bash
docker exec csc5355-airflow-scheduler cat /opt/airflow/logs/catalog-manifest/latest.tsv
docker exec csc5355-airflow-scheduler cat /opt/airflow/logs/catalog-manifest/latest_register.sql
```

### Recovery runbook (only after the catalog has lost its tables)

1. **Confirm the loss.**
   - `curl -s localhost:8181/v1/namespaces` returns no or few namespaces, or Trino reports `Table ... does not exist`.
   - The manifest DAG fails with "missing N production tables".
   - Do not restart anything else.
2. **Bronze first.**
   - The sink has `iceberg.tables.auto-create-enabled=true`, and Bronze's location (`s3://iceberg/bronze/access_logs_cdc`) has no unique suffix.
   - If CDC events arrive before Bronze is registered again, the sink could auto-create a new, empty Bronze table in the same directory.
   - Pausing the sink (`PUT /connectors/iceberg-sink-bronze-access-logs/pause`) before re-registering is an operator decision. It is never automated.
3. **Check for newer commits than the manifest.**
   - For each table, compare the manifest's `metadata_file_name` with the highest-numbered `*.metadata.json` in the table's `metadata/` directory (`mc ls`, or `ls /data/iceberg/<schema>/<table>/metadata` in `csc5355-minio`).
   - The manifest is at most one hour old. A higher-numbered file means a later commit (for example a sink commit). Use that file name once its snapshot chain contains the manifest's snapshot.
   - Each `metadata.json` file lists its snapshots, and the current one is `current-snapshot-id`.
4. **Register.** `docker exec -i csc5355-trino trino < latest_register.sql`, after any edits from step 3. Statements for tables that are still registered fail with "already exists" and change nothing.
5. **Verify.**
   - Row counts.
   - `SELECT * FROM "<table>$snapshots"`.
   - A manual run of `csc5355_catalog_manifest`, which must succeed with all production tables.
   - A manual run of `csc5355_data_platform_pipeline`.
6. **Resume the sink** if it was paused.

### Rehearsal (isolated namespace)

Done on 10 December 2026 in `iceberg.p6_recovery_rehearsal`. No production table was registered, unregistered or aliased.

| Step | Result |
|---|---|
| CTAS copy of Bronze, then a second INSERT | 26 rows; 2 snapshots `6406068110597157465` → `1016699995170962206`; content checksum `55 db 4b 61 fb 53 d6 44` |
| Manifest DAG run `p6_step1_rehearsal_capture` | Table listed with metadata file `00001-6567c53e-….metadata.json`; `register_table` statement generated |
| `CALL iceberg.system.unregister_table(...)` (simulated loss; files kept) | REST `loadTable` HTTP 404; Trino "does not exist"; 8 metadata objects still in object storage |
| Generated `register_table` statement, run unchanged | `CALL` succeeded |
| Verification after re-registration | 26 rows, same checksum, same 2-snapshot chain; `FOR VERSION AS OF 6406068110597157465` returns 21 rows |
| Cleanup | Scratch table and namespace dropped; the catalog lists 21 tables in 9 namespaces again |

## Step 2: Iceberg maintenance

The `csc5355_iceberg_maintenance` DAG runs on Sundays at 04:00 UTC. That is two hours after the daily pipeline (02:00 UTC, 60-minute run timeout), so it never overlaps the Silver/Gold MERGEs or dbt.

```
check_trino → protected_tables_before → manifest_before
  → bronze: check_sink_quiet → maintain_access_logs_cdc
  → silver: maintain_access_logs, maintain_access_logs_quarantine
  → gold:   maintain_<8 tables>
→ protected_tables_after (all_done) → manifest_after (all_done)
→ maintenance_succeeded (all_success; makes the run FAILED if anything failed)
```

Each table task runs, through Trino:

| Operation | Statement | Effect |
|---|---|---|
| Compaction | `ALTER TABLE t EXECUTE optimize(file_size_threshold => '128MB')` | Rewrites small files and merge-on-read delete files into target-size files |
| Snapshot expiry | `ALTER TABLE t EXECUTE expire_snapshots(retention_threshold => '7d')` | Removes snapshots, and files only they reference, older than 7 days |
| Orphan cleanup | `ALTER TABLE t EXECUTE remove_orphan_files(retention_threshold => '7d')` | Deletes unreferenced files older than 7 days (never in-flight writes) |

After each table, the task checks that the row count is unchanged. For Bronze, the count must not fall (the sink may append meanwhile).

### Safeguards

- **Allow-list only.** These 11 tables are maintained:
  - `bronze.access_logs_cdc`;
  - `silver.access_logs` and `silver.access_logs_quarantine`;
  - the 4 SQL Gold tables and the 4 `gold.mart_*` tables.

  Every other table is refused before any SQL is built: `raw`, the test namespaces, `dbt_*`, and any malformed name (`ProtectedTableError`). This is covered by offline tests.
- **`raw.access_logs` is fully excluded.**
  - Its schema is protected in code.
  - Its snapshot count, a snapshot-id checksum and its newest snapshot are fingerprinted before and after every run; any difference fails the run.
  - It stays in the recovery manifest, so it remains recoverable.
- **No race with the sink.**
  - Bronze is maintained only if both connectors are RUNNING and the sink has not committed for 10 minutes. The gate retries 3 times, 5 minutes apart; then Bronze is skipped and the run fails, while Silver and Gold still run.
  - If a sink commit arrives during maintenance anyway, Iceberg's optimistic concurrency makes the later commit refresh and retry. An append never conflicts with a compaction, so no commit is lost.
- **The sink's offsets are preserved.**
  - The Iceberg sink writes its consumer offsets into the summary of each snapshot it commits (`kafka.connect.offsets.csc5355-iceberg-control.connect-iceberg-sink-bronze-access-logs`).
  - After a restart it walks back through the snapshot history to find the newest one.
  - Bronze's retention is therefore stretched to at least the age of the newest sink-committed snapshot plus one day, so that snapshot is never expired. The task re-checks that it still exists.
- **Retries.** Table tasks have 1 retry (for example after a concurrency conflict) and a 15-minute timeout. The run times out after 90 minutes.

Old `metadata.json` files are not pruned by a property change. `raw` is untouched, and Silver/Gold keep Iceberg's default of 100 previous versions.

## Step 3: Trino memory cap

- **Before:** the image's `jvm.config` used `-XX:InitialRAMPercentage=80 -XX:MaxRAMPercentage=80`, so the heap could grow to about 6.2 GiB of the 7.76 GiB VM. Resident memory was 1.65 GiB.
- **Change:**
  - `trino/etc/jvm.config` is a copy of the image's file with `-Xms512M -Xmx1G` in place of those two lines.
  - `compose.yaml` mounts it read-only at `/etc/trino/jvm.config`.
- **Restart:** the Trino container was recreated once (`docker compose up -d --no-deps trino`, 18:15:42 UTC). A dry run confirmed that only `csc5355-trino` would be touched. Trino 484 was healthy about 20 seconds later.
- **After:** the JVM runs with `-Xms512M -Xmx1G`. Resident memory was 918 MiB at startup and 1.41 GiB after a full pipeline and dbt run (heap plus code cache, metaspace and native memory).
- **Effect:**
  - Steady state is about 0.25 GiB lower, less than the 0.6 GiB estimated in the audit.
  - The main gain is the ceiling: Trino can no longer take several GiB of the VM under load.
  - The CSC5355 queries are small, and the run below showed no memory errors.

## Test results (10 December 2026)

| # | Test | Result |
|---|---|---|
| 1 | DAG parsing | **PASS**: `airflow dags list-import-errors` shows "No data found"; 4 DAGs listed; 18 maintenance tasks |
| 2 | Offline guard tests (`airflow/tests/test_iceberg_ops.py`) | **PASS**: 8 refused names (raw, test namespaces, dbt_dev, unknown, injection, unqualified); `maintain_table` refuses raw without SQL; 11 tables allowed; 12 required in the manifest; generated SQL quoted |
| 3 | Trino after recreate | **PASS**: healthy, version 484, `-Xms512M -Xmx1G` in the JVM arguments; 21 tables visible |
| 4 | Manifest | **PASS**: runs `p6_step1_manifest_initial` and `scheduled__2026-12-10T18:15` succeeded; 21 tables; table, metadata file and snapshot identical to the audit capture |
| 5 | Registration rehearsal | **PASS** (see the rehearsal table above) |
| 6 | Maintenance run `scheduled__2026-12-06T04:00` | **PASS**: 18/18 tasks succeeded on the first try in 22 s |
| 7 | Compaction effect | Bronze 5 files / 65,805 B → 1 file / 9,148 B; Silver 2 data + 2 delete files / 8,481 B → 1 file / 3,380 B; quarantine compacted; rows unchanged (21, 8, 3); Gold and marts already a single file (no-op) |
| 8 | Expiry and orphans | 0 snapshots expired and 0 files deleted: all data is younger than 7 days, as expected |
| 9 | Sink gate | Quiet for 82 min; newest sink snapshot `5715379237547314456` retained (Bronze retention 168h) |
| 10 | Raw protected | **PASS**: 1,155 snapshots; checksum `a201ff499188ecec` before and after; 4,622 metadata and 1,156 data objects in storage unchanged |
| 11 | Production pipeline `p6_post_maintenance_verification` | **PASS**: 13/13 tasks in 53 s; Silver 8/8 and Gold 7/7 checks PASS; Silver MERGE changed 0 rows; `dbt run --target prod` PASS=9; `dbt test --target prod` PASS=62 |
| 12 | Snapshot comparison (1,211 before, 1,218 after) | **PASS**: 0 earlier snapshots missing; new: 3 `replace` (Bronze, Silver, quarantine compaction) + 4 mart `append` (dbt run) |
| 13 | Catalog registrations | **PASS**: 21 tables in 9 namespaces before and after |
| 14 | Kafka Connect | **PASS**: both connectors and tasks RUNNING; sink lag 0 (offset 21/21); 0 ERROR lines since 18:15; coordinator commit cycles continue (18:19:58, 18:20:58) |
| 15 | Health monitor after the Trino restart | **PASS**: `csc5355_cdc_health_monitor` run `scheduled__2026-12-10T18:30` succeeded (connectors and Trino) |
| 16 | Other containers | **PASS**: postgres, kafka, minio, iceberg-rest and kafka-connect start times and restart counts unchanged |

Evidence was captured with read-only scripts, in before and after files outside the repository.

## Limitations

- **Manifest location.** The manifest lives in the `airflow-logs` Docker volume, the only writable persistent mount of the Airflow containers. Deleting that volume removes the manifest history. Copy `latest.*` elsewhere for off-machine backup.
- **Manifest age.** The manifest can be up to one hour old (see runbook step 3).
- **The catalog itself is still in-memory.** Steps 1–3 make it recoverable, not durable or highly available. Step 6 (a persistent JDBC-backed catalog) remains the real fix.
- **The `raw` growth problem is unchanged on purpose.** `raw.access_logs` still holds 2.0 GB of metadata for 9.2 MB of data, as required.
- **The Trino image is still `trinodb/trino:latest`.** It currently resolves to 484; the recreate used the local image.

## Remaining plan (steps 4–8, not started)

| Step | Work |
|---|---|
| 4 | PostgreSQL: 2 streaming hot standbys and a replication role |
| 5 | Kafka: brokers 2 and 3, all topics moved to replication factor 3, 3 CDC partitions |
| 6 | Persistent JDBC catalog, plus sink timeout/interval tuning, in one write-paused window |
| 7 | 3-node distributed object storage, then copy and switch over |
| 8 | Silver/Gold partition evolution, extended monitoring (sink lag, replication slot WAL, catalog), documentation of departures from the reference architecture |
