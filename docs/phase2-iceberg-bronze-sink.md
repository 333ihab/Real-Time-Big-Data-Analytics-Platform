# Phase 2: Kafka → Iceberg Bronze ingestion (Apache Iceberg Kafka Connect Sink)

Status: implemented and verified on 2026-12-10.

## 1. Architecture

```
PostgreSQL 16 (public.access_logs, logical replication / pgoutput)
   │  slot csc5355_debezium_slot, publication dbz_publication
   ▼
Kafka Connect 4.2.0 (single worker, container csc5355-kafka-connect)
   ├─ source: postgres-cdc                      (Debezium 3.5.0.Final)
   │     └─► Kafka topic csc5355.public.access_logs   (JSON + embedded schema)
   └─ sink:   iceberg-sink-bronze-access-logs   (Apache Iceberg 1.12.0)
         ├─ coordination: Kafka topic csc5355-iceberg-control
         ├─ catalog:      Iceberg REST catalog  http://iceberg-rest:8181
         └─ data files:   S3-compatible storage  s3://iceberg/bronze/access_logs_cdc/
                                   ▼
                     Iceberg table iceberg.bronze.access_logs_cdc
                                   ▼
                          Trino (catalog "iceberg")
```

The legacy Python path (`src/producers`, `src/processors`, topic `access-logs`,
table `iceberg.raw.access_logs`) is untouched and runs independently.

## 2. Role of each component

| Component | Role |
|---|---|
| Kafka Connect | Runs connectors as managed, restartable tasks. It keeps offsets and status in Kafka (`connect_offsets`, `connect_status`, `connect_configs`) and exposes the REST API on port 8083. |
| Debezium (`postgres-cdc`) | Streams every committed row change of `public.access_logs` from the WAL to Kafka as a change envelope. Its configuration was **not changed** in Phase 2. |
| Iceberg sink (`iceberg-sink-bronze-access-logs`) | Consumes the CDC topic and writes Parquet data files. It commits them to the Iceberg table atomically, through a coordinator/worker protocol on the control topic. |
| Control topic `csc5355-iceberg-control` | Carries `START_COMMIT`, `DATA_WRITTEN`, `DATA_COMPLETE` and `COMMIT_COMPLETE` events between the sink's workers and its single coordinator. |
| Iceberg REST catalog | Holds the table pointer (current `metadata.json`). |
| Trino | Query engine used for verification. |

## 3. Installation

There is no pre-built runtime ZIP for the sink on Maven Central, so it is built
from the official Apache source release:

```bash
bash kafka-connect/build-iceberg-sink.sh   # requires Docker, curl, sha512sum, unzip or python3
```

The script:
1. Downloads `apache-iceberg-1.12.0.tar.gz` from archive.apache.org and verifies its SHA-512.
2. Builds the `:iceberg-kafka-connect:iceberg-kafka-connect-runtime:distZip` target inside an `eclipse-temurin:21-jdk` container. This takes about 17 minutes the first time.
3. Extracts the result to `kafka-connect/plugins/iceberg-kafka-connect-runtime-1.12.0/`, which holds 257 JARs. Git ignores this folder.

The plugin folder is mounted read-only into the Connect container (`compose.yaml`):

```yaml
volumes:
  - ./kafka-connect/plugins/iceberg-kafka-connect-runtime-1.12.0:/kafka/connect/iceberg-kafka-connect-runtime-1.12.0:ro
```

Other `compose.yaml` changes, in the `kafka-connect` service only:
- `CONNECT_KEY_CONVERTER_SCHEMAS_ENABLE` and `CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE` are set to `"true"`.
  - The previous unprefixed variables were ignored by the Debezium image, so the worker already ran with `schemas.enable=true`.
  - The new lines make the effective setting explicit; Debezium's output is unchanged.
- `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_REGION` are set.
  - The two keys are read from `.env` (`SILO_ACCESS_KEY`, `SILO_SECRET_KEY`), and the S3 client picks them up through the AWS default credential chain.
  - **No credentials are stored in connector JSON.**

Apply and register:

```bash
docker compose up -d --no-deps kafka-connect          # recreates only kafka-connect
docker exec csc5355-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic csc5355-iceberg-control --partitions 1 --replication-factor 1
docker exec -i csc5355-kafka-connect curl -s -X POST -H 'Content-Type: application/json' \
  --data-binary @- http://localhost:8083/connectors < kafka-connect/config/iceberg-sink-bronze.json
curl -s http://localhost:8083/connectors/iceberg-sink-bronze-access-logs/status
```

## 4. Sink configuration (`kafka-connect/config/iceberg-sink-bronze.json`)

| Setting | Value | Why |
|---|---|---|
| `topics` | `csc5355.public.access_logs` | The Debezium CDC topic. |
| converters | `JsonConverter`, `schemas.enable=true` | The embedded Connect schema gives the sink typed columns for auto-create. |
| `transforms.kafkaMeta` | `InsertField$Value` | Adds `_kafka_topic`, `_kafka_partition`, `_kafka_offset` and `_kafka_ts` to every row, for lineage and dedup. |
| `iceberg.tables` | `bronze.access_logs_cdc` | Bronze target table. |
| `auto-create-enabled` / `evolve-schema-enabled` | true | Creates the table from the first record's schema. New source columns are added rather than causing failures. |
| `partition-by` | `day(_kafka_ts)` | Daily partitions. Bronze is append-only, so this keeps time-range scans cheap without producing many small partitions. |
| `format-version` | 2 | Iceberg v2 (supports the row-level operations used later in Silver). |
| `write.format.default` / codec | parquet / zstd | Columnar and compressed (see §6). |
| `write.target-file-size-bytes` | 128 MiB | Upper bound per file. |
| `iceberg.control.commit.interval-ms` | 60000 | One commit per minute. This bounds the number of files to at most about one per minute per partition, avoiding the small-file pattern of `iceberg.raw.access_logs` (1,154 files for 1,158 rows). |
| `iceberg.control.commit.timeout-ms` | 30000 | See the limitation in §10. |
| `errors.tolerance` | none | Fail-fast (see §8). |

## 5. Bronze table schema: `iceberg.bronze.access_logs_cdc`

Bronze stores the **unmodified Debezium envelope**: one row per change event, append-only.

| Column | Type | Content |
|---|---|---|
| `before` | ROW(id, ip_address, method, endpoint, status_code, response_time_ms, created_at, event_id) | Row image before the change. |
| `after` | same ROW | Row image after the change; NULL for deletes. |
| `source` | ROW(version, connector, name, ts_ms, snapshot, db, sequence, ts_us, ts_ns, schema, table, **txId**, **lsn**, xmin, origin, origin_lsn) | Debezium source metadata, including PostgreSQL transaction id and WAL LSN. |
| `transaction` | ROW(id, total_order, data_collection_order) | NULL (transaction metadata is not enabled). |
| `op` | varchar | `r` snapshot read, `c` insert, `u` update, `d` delete. |
| `ts_ms`, `ts_us`, `ts_ns` | bigint | When Debezium processed the event. |
| `_kafka_topic`, `_kafka_partition`, `_kafka_offset` | varchar, int, bigint | Kafka coordinates, unique per event. |
| `_kafka_ts` | timestamp(6) with time zone | Kafka record timestamp; the partition source. |

- Primary key of the source row: `coalesce(after.id, before.id)`.
- `created_at` is a Debezium `MicroTimestamp`, stored as bigint microseconds since the epoch.

## 6. Why Parquet

- **Columnar:** analytical queries read only the columns they need, for example `op` and `source.lsn`. Nested ROW fields are also stored column by column.
- **Compressed:** ZSTD on repetitive CDC metadata. 8 events fit in a 13.7 KB file, most of which is footer and statistics.
- **Statistics:** min/max statistics per column and row group, plus Iceberg manifest statistics, let Trino skip whole files.
- **Default format:** Parquet is the default and best-supported Iceberg format in Trino, Spark and dbt adapters, which matters for Silver and Gold.

## 7. CDC handling

- **Every event is a separate row.** INSERT, UPDATE and DELETE are never merged in Bronze, and the sink runs in append mode with no id-columns and no upsert. The full history is kept for audit and replay.
- **Snapshot events (`op = r`)** from the initial Debezium snapshot are kept as well.
- **Deletes.** The source table uses `REPLICA IDENTITY DEFAULT`, so:
  - Delete events carry only the primary key in `before`; other fields are NULL and `event_id` is an empty string.
  - Update events have `before = NULL`.
  - This is a source-side property, not a sink limitation (see §10).
- **No tombstones.** Debezium emits no tombstone records, so no null-value records reach the sink.
- **Current state is rebuilt in Silver (Phase 3).** The latest event per `coalesce(after.id, before.id)`, ordered by `source.lsn`, gives each row's state. Rows whose latest event is `op = 'd'` are removed.

## 8. Error handling and delivery guarantees

- **No silent skipping.** With `errors.tolerance=none`, a record that cannot be converted or written fails the task (state `FAILED`, visible in `/connectors/<name>/status`). Offsets are not advanced past it; nothing is dropped.
  - Recovery: fix the cause, then `POST /connectors/iceberg-sink-bronze-access-logs/tasks/0/restart`.
- **Commit protocol.** Workers write Parquet files, then report them on the control topic. In the same Kafka transaction, they record the consumer offsets of the records those files contain.
  - The coordinator commits the files to Iceberg and stores the control-topic offsets in the snapshot summary (`kafka.connect.offsets...`).
  - Uncommitted files are invisible to readers.
- **Delivery guarantee:**
  - Sink side (Kafka → Iceberg): the connector is designed for exactly-once.
  - Observed in testing: 11 events in, 11 rows out, 11 distinct `(_kafka_topic, _kafka_partition, _kafka_offset)` keys, no gaps (offsets 0–10). This held across one unplanned restart and rebalance caused by host standby.
  - **Exactly-once has not been proven.** No deliberate crash-injection test was run.
  - Source side (PostgreSQL → Kafka): Debezium is **at-least-once**. After a crash it may re-publish events, which then get new Kafka offsets.
  - So Silver must deduplicate by `(source.lsn, coalesce(after.id, before.id), op)`, not only by Kafka offset.
- **Late worker responses** are buffered by the coordinator and included in the next commit. They are not discarded (observed, see §10).

## 9. Verification with Trino

```sql
-- events and CDC metadata
SELECT _kafka_offset, op, coalesce(after.id, before.id) AS pk,
       coalesce(after.event_id, before.event_id) AS event_id,
       source.lsn, source.txId, source.snapshot
FROM iceberg.bronze.access_logs_cdc ORDER BY _kafka_offset;

-- duplicate check (must return total = distinct_keys)
SELECT count(*) total,
       count(DISTINCT (_kafka_topic, _kafka_partition, _kafka_offset)) distinct_keys
FROM iceberg.bronze.access_logs_cdc;

-- files and snapshots
SELECT file_format, record_count, file_size_in_bytes, partition FROM iceberg.bronze."access_logs_cdc$files";
SELECT snapshot_id, committed_at, summary['added-records'] FROM iceberg.bronze."access_logs_cdc$snapshots";
```

### Test results (2026-12-10)

| Kafka offset | op | id | Detail | source.txId |
|---|---|---|---|---|
| 0–4 | r | 1–5 | Snapshot of legacy rows | 1937 |
| 5 / 6 / 7 | c / u / d | 6 | Phase 1 test `phase1-cdc-test-20261210T153842Z` | 1938 / 1939 / 1940 |
| 8 | c | 7 | Phase 2 test `phase2-bronze-test-20261210T162122Z`, status 200, rt 11 | 1941 |
| 9 | u | 7 | status 404, rt 22 | 1942 |
| 10 | d | 7 | `before.id = 7` only | 1943 |

- The txIds of the Phase 2 test rows match the values PostgreSQL returned for each statement.
- Two snapshots: `3702224126559924115` (+8 records) and `4887340553788181453` (+3, total 11).
- Two Parquet data files, both under `data/_kafka_ts_day=2026-12-10/`. Each object begins and ends with the `PAR1` magic bytes.
- `iceberg.raw.access_logs` still has 1,158 rows; historical data is unchanged.

## 10. Known limitations

1. **Commit latency (up to about 2 commit intervals).**
   - When the CDC topic is idle, Kafka Connect calls the sink task only about once per `offset.flush.interval.ms` (60 s). The worker therefore answers a `START_COMMIT` only after that interval, which exceeds `commit.timeout-ms` (30 s).
   - The coordinator times out, buffers the late answer and commits it in the next cycle. Data is delayed (observed about 2 minutes), never lost.
   - Possible tuning, not applied: raise `iceberg.control.commit.timeout-ms` above the flush interval (for example 90000).
2. **REPLICA IDENTITY DEFAULT.** Updates have no `before` image, and deletes carry only the key. `REPLICA IDENTITY FULL` would fix this but changes the source DB and needs approval.
3. **In-memory Iceberg REST catalog.** Restarting `csc5355-iceberg-rest` loses every table pointer, both `raw` and `bronze`. The data files survive in storage, but the tables would need re-registering.
4. **Single broker, replication factor 1** for all topics, including the control topic and the transaction state log. This is not fault-tolerant.
5. **Kafka retention is 7 days.** Bronze can be rebuilt from Kafka only within that window. After that, Bronze itself is the system of record.
6. **Host sleep.** Windows connected standby freezes the WSL VM. On resume, the PostgreSQL walsender times out and Debezium restarts its task automatically from its stored offset (observed at 16:19 UTC, no data loss).
7. **Small-file accumulation over time.** At most one file per minute per partition when changes flow. Periodic compaction (`ALTER TABLE ... EXECUTE optimize` in Trino) and snapshot expiry are needed in later phases.
8. **Plaintext database password** in `kafka-connect/config/postgres-connector.json`. This predates Phase 2; it should move to a Connect config provider.
