-- Phase 3 test harness: duplicate delivery, late-arriving events and invalid
-- events that the live pipeline cannot produce on demand.
--
-- Production Bronze is only READ. The harness copies it into an isolated
-- namespace and appends crafted events to the COPY:
--     iceberg.phase3_test.bronze_cdc
-- The unchanged Silver scripts then run against the copy with:
--     BRONZE_TABLE=iceberg.phase3_test.bronze_cdc SILVER_SCHEMA=iceberg.phase3_test
--
-- Crafted events use Kafka offsets >= 1000001 (later deliveries than any real
-- event) and are based on the Phase 3 controlled records:
--   id 7  Phase 2 test record (inserted, updated, deleted)
--   id 8  record A (inserted, updated, deleted)
--   id 9  record B (inserted; invalid update quarantined)
--   id 10 record C (inserted, updated to 302)
--   id 11 record D (inserted)
-- Idempotent: the copy is created once; each crafted event is added only if
-- its offset is not present yet.

CREATE SCHEMA IF NOT EXISTS iceberg.phase3_test;

CREATE TABLE IF NOT EXISTS iceberg.phase3_test.bronze_cdc
WITH (format = 'PARQUET', format_version = 2)
AS SELECT * FROM iceberg.bronze.access_logs_cdc;

-- H1 duplicate delivery of record B's INSERT (exact copy, new offset)
INSERT INTO iceberg.phase3_test.bronze_cdc
SELECT before, after, source, transaction, op, ts_ms, ts_us, ts_ns,
       _kafka_topic, _kafka_partition, 1000001, current_timestamp
FROM iceberg.bronze.access_logs_cdc
WHERE op = 'c' AND after.id = 9
  AND NOT EXISTS (SELECT 1 FROM iceberg.phase3_test.bronze_cdc WHERE _kafka_offset = 1000001);

-- H2 duplicate delivery of record 7's DELETE
INSERT INTO iceberg.phase3_test.bronze_cdc
SELECT before, after, source, transaction, op, ts_ms, ts_us, ts_ns,
       _kafka_topic, _kafka_partition, 1000002, current_timestamp
FROM iceberg.bronze.access_logs_cdc
WHERE op = 'd' AND before.id = 7
  AND NOT EXISTS (SELECT 1 FROM iceberg.phase3_test.bronze_cdc WHERE _kafka_offset = 1000002);

-- Helper shape used by H3..H7: rebuild after/source with modified fields.
-- H3 late, OLDER update of record C: status 418 at LSN(create)+1, i.e. older
--    than C's real update (302). Delivered last. Must NOT overwrite 302.
INSERT INTO iceberg.phase3_test.bronze_cdc
SELECT NULL,
       CAST(ROW(after.id, after.ip_address, after.method, after.endpoint, 418,
                after.response_time_ms, after.created_at, after.event_id, after.server_id)
            AS ROW(id bigint, ip_address varchar, method varchar, endpoint varchar,
                   status_code integer, response_time_ms integer, created_at bigint,
                   event_id varchar, server_id varchar)),
       CAST(ROW(source.version, source.connector, source.name, source.ts_ms, source.snapshot,
                source.db, source.sequence, source.ts_us, source.ts_ns, source.schema,
                source."table", source.txId, source.lsn + 1, source.xmin, source.origin,
                source.origin_lsn)
            AS ROW(version varchar, connector varchar, name varchar, ts_ms bigint,
                   snapshot varchar, db varchar, sequence varchar, ts_us bigint, ts_ns bigint,
                   schema varchar, "table" varchar, txId bigint, lsn bigint, xmin bigint,
                   origin varchar, origin_lsn bigint)),
       transaction, 'u', ts_ms, ts_us, ts_ns,
       _kafka_topic, _kafka_partition, 1000003, current_timestamp
FROM iceberg.bronze.access_logs_cdc
WHERE op = 'c' AND after.id = 10
  AND NOT EXISTS (SELECT 1 FROM iceberg.phase3_test.bronze_cdc WHERE _kafka_offset = 1000003);

-- H4 late, OLDER update of record A after A was deleted. Must NOT resurrect A.
INSERT INTO iceberg.phase3_test.bronze_cdc
SELECT NULL,
       CAST(ROW(after.id, after.ip_address, after.method, after.endpoint, 418,
                after.response_time_ms, after.created_at, after.event_id, after.server_id)
            AS ROW(id bigint, ip_address varchar, method varchar, endpoint varchar,
                   status_code integer, response_time_ms integer, created_at bigint,
                   event_id varchar, server_id varchar)),
       CAST(ROW(source.version, source.connector, source.name, source.ts_ms, source.snapshot,
                source.db, source.sequence, source.ts_us, source.ts_ns, source.schema,
                source."table", source.txId, source.lsn + 1, source.xmin, source.origin,
                source.origin_lsn)
            AS ROW(version varchar, connector varchar, name varchar, ts_ms bigint,
                   snapshot varchar, db varchar, sequence varchar, ts_us bigint, ts_ns bigint,
                   schema varchar, "table" varchar, txId bigint, lsn bigint, xmin bigint,
                   origin varchar, origin_lsn bigint)),
       transaction, 'u', ts_ms, ts_us, ts_ns,
       _kafka_topic, _kafka_partition, 1000004, current_timestamp
FROM iceberg.bronze.access_logs_cdc
WHERE op = 'c' AND after.id = 8
  AND NOT EXISTS (SELECT 1 FROM iceberg.phase3_test.bronze_cdc WHERE _kafka_offset = 1000004);

-- H5 invalid CDC operation type 'x' for record D (newest LSN). Must be quarantined
--    and must not change D.
INSERT INTO iceberg.phase3_test.bronze_cdc
SELECT before, after,
       CAST(ROW(source.version, source.connector, source.name, source.ts_ms, source.snapshot,
                source.db, source.sequence, source.ts_us, source.ts_ns, source.schema,
                source."table", source.txId, source.lsn + 1000000000, source.xmin, source.origin,
                source.origin_lsn)
            AS ROW(version varchar, connector varchar, name varchar, ts_ms bigint,
                   snapshot varchar, db varchar, sequence varchar, ts_us bigint, ts_ns bigint,
                   schema varchar, "table" varchar, txId bigint, lsn bigint, xmin bigint,
                   origin varchar, origin_lsn bigint)),
       transaction, 'x', ts_ms, ts_us, ts_ns,
       _kafka_topic, _kafka_partition, 1000005, current_timestamp
FROM iceberg.bronze.access_logs_cdc
WHERE op = 'c' AND after.id = 11
  AND NOT EXISTS (SELECT 1 FROM iceberg.phase3_test.bronze_cdc WHERE _kafka_offset = 1000005);

-- H6 new record 900001 without event_id. Must be quarantined (missing_event_id).
INSERT INTO iceberg.phase3_test.bronze_cdc
SELECT NULL,
       CAST(ROW(900001, after.ip_address, after.method, after.endpoint, after.status_code,
                after.response_time_ms, after.created_at, NULL, after.server_id)
            AS ROW(id bigint, ip_address varchar, method varchar, endpoint varchar,
                   status_code integer, response_time_ms integer, created_at bigint,
                   event_id varchar, server_id varchar)),
       CAST(ROW(source.version, source.connector, source.name, source.ts_ms, source.snapshot,
                source.db, source.sequence, source.ts_us, source.ts_ns, source.schema,
                source."table", source.txId, source.lsn + 1000000001, source.xmin, source.origin,
                source.origin_lsn)
            AS ROW(version varchar, connector varchar, name varchar, ts_ms bigint,
                   snapshot varchar, db varchar, sequence varchar, ts_us bigint, ts_ns bigint,
                   schema varchar, "table" varchar, txId bigint, lsn bigint, xmin bigint,
                   origin varchar, origin_lsn bigint)),
       transaction, 'c', ts_ms, ts_us, ts_ns,
       _kafka_topic, _kafka_partition, 1000006, current_timestamp
FROM iceberg.bronze.access_logs_cdc
WHERE op = 'c' AND after.id = 11
  AND NOT EXISTS (SELECT 1 FROM iceberg.phase3_test.bronze_cdc WHERE _kafka_offset = 1000006);

-- H7 event without a primary key. Must be quarantined (missing_id).
INSERT INTO iceberg.phase3_test.bronze_cdc
SELECT NULL,
       CAST(ROW(NULL, after.ip_address, after.method, after.endpoint, after.status_code,
                after.response_time_ms, after.created_at, 'phase3-harness-no-id', after.server_id)
            AS ROW(id bigint, ip_address varchar, method varchar, endpoint varchar,
                   status_code integer, response_time_ms integer, created_at bigint,
                   event_id varchar, server_id varchar)),
       CAST(ROW(source.version, source.connector, source.name, source.ts_ms, source.snapshot,
                source.db, source.sequence, source.ts_us, source.ts_ns, source.schema,
                source."table", source.txId, source.lsn + 1000000002, source.xmin, source.origin,
                source.origin_lsn)
            AS ROW(version varchar, connector varchar, name varchar, ts_ms bigint,
                   snapshot varchar, db varchar, sequence varchar, ts_us bigint, ts_ns bigint,
                   schema varchar, "table" varchar, txId bigint, lsn bigint, xmin bigint,
                   origin varchar, origin_lsn bigint)),
       transaction, 'c', ts_ms, ts_us, ts_ns,
       _kafka_topic, _kafka_partition, 1000007, current_timestamp
FROM iceberg.bronze.access_logs_cdc
WHERE op = 'c' AND after.id = 11
  AND NOT EXISTS (SELECT 1 FROM iceberg.phase3_test.bronze_cdc WHERE _kafka_offset = 1000007);

SELECT _kafka_offset, op, coalesce(after.id, before.id) AS record_id,
       after.status_code, after.event_id, source.lsn
FROM iceberg.phase3_test.bronze_cdc
WHERE _kafka_offset >= 1000001
ORDER BY _kafka_offset;
