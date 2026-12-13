-- Step 2 of the Bronze -> Silver transformation (run after step 1).
--
-- Rebuilds the current state of every record from the complete, append-only
-- Bronze change log and applies the difference to ${SILVER_SCHEMA}.access_logs
-- with one atomic MERGE (a single Iceberg snapshot).
--
-- 1. Candidate events = all Bronze events that are not in the quarantine.
-- 2. For each record id, keep its latest candidate event. Order:
--      source.lsn DESC        WAL position of the change. For one row it increases
--                             with every committed change (row locks serialise
--                             writers to the same row).
--      op rank DESC           snapshot reads (r) all carry the snapshot's LSN, so
--                             at an equal LSN a streamed change (c/u/d) wins over r.
--      source.ts_us DESC      source commit time
--      ts_us DESC             Debezium processing time
--      _kafka_ts, partition, offset DESC   final deterministic tie-break
--    LSN alone is not enough: snapshot events share one LSN, and re-delivered
--    copies have the same LSN (those are already quarantined as duplicates).
-- 3. Apply:
--      latest op = d          -> the record is removed from Silver (DELETE)
--      latest op = c/u/r      -> insert, or replace the existing row (UPDATE)
--
-- Late-arriving events: the latest state is computed over the whole log, not
-- over "new" events only. An older event delivered late (lower LSN) can never
-- win, and an old create delivered after the delete cannot resurrect a deleted
-- record. The UPDATE also requires s.cdc_lsn >= t.cdc_lsn as a second guard.
--
-- Idempotent: if Bronze has not changed, the chosen events equal the stored
-- lineage (kafka coordinates), so no row matches any WHEN clause.
--
-- An invalid latest event (quarantined) is skipped: the record keeps its last
-- valid state, and the rejected event is visible in the quarantine table.

MERGE INTO ${SILVER_SCHEMA}.access_logs t
USING (
    WITH candidates AS (
        SELECT b.*,
               CASE WHEN b.op = 'd' THEN b.before.id ELSE b.after.id END AS record_id
        FROM ${BRONZE_TABLE} b
        WHERE NOT EXISTS (
            SELECT 1
            FROM ${SILVER_SCHEMA}.access_logs_quarantine q
            WHERE q.kafka_topic     = b._kafka_topic
              AND q.kafka_partition = b._kafka_partition
              AND q.kafka_offset    = b._kafka_offset)
    ),
    ranked AS (
        SELECT c.*,
               row_number() OVER (
                   PARTITION BY record_id
                   ORDER BY source.lsn DESC,
                            CASE WHEN op = 'r' THEN 0 ELSE 1 END DESC,
                            source.ts_us DESC,
                            ts_us DESC,
                            _kafka_ts DESC,
                            _kafka_partition DESC,
                            _kafka_offset DESC) AS rn
        FROM candidates c
    )
    SELECT
        record_id                     AS id,
        after.event_id                AS event_id,
        after.ip_address              AS ip_address,
        after.method                  AS method,
        after.endpoint                AS endpoint,
        after.status_code             AS status_code,
        after.response_time_ms        AS response_time_ms,
        after.server_id               AS server_id,
        -- Debezium MicroTimestamp: microseconds since epoch of a PostgreSQL
        -- "timestamp without time zone"; kept as a zone-less timestamp(6)
        CAST(from_unixtime_nanos(after.created_at * 1000) AT TIME ZONE 'UTC' AS timestamp(6)) AS created_at,
        op                            AS cdc_op,
        source.lsn                    AS cdc_lsn,
        source.txId                   AS cdc_tx_id,
        CAST(from_unixtime_nanos(source.ts_us * 1000) AS timestamp(6) with time zone) AS cdc_source_ts,
        _kafka_topic                  AS kafka_topic,
        _kafka_partition              AS kafka_partition,
        _kafka_offset                 AS kafka_offset
    FROM ranked
    WHERE rn = 1
) s
ON t.id = s.id
WHEN MATCHED AND s.cdc_op = 'd' THEN
    DELETE
WHEN MATCHED AND s.cdc_op <> 'd'
             AND s.cdc_lsn >= t.cdc_lsn
             AND (s.kafka_topic     <> t.kafka_topic
               OR s.kafka_partition <> t.kafka_partition
               OR s.kafka_offset    <> t.kafka_offset) THEN
    UPDATE SET
        event_id          = s.event_id,
        ip_address        = s.ip_address,
        method            = s.method,
        endpoint          = s.endpoint,
        status_code       = s.status_code,
        response_time_ms  = s.response_time_ms,
        server_id         = s.server_id,
        created_at        = s.created_at,
        cdc_op            = s.cdc_op,
        cdc_lsn           = s.cdc_lsn,
        cdc_tx_id         = s.cdc_tx_id,
        cdc_source_ts     = s.cdc_source_ts,
        kafka_topic       = s.kafka_topic,
        kafka_partition   = s.kafka_partition,
        kafka_offset      = s.kafka_offset,
        silver_updated_at = current_timestamp
WHEN NOT MATCHED AND s.cdc_op <> 'd' THEN
    INSERT (id, event_id, ip_address, method, endpoint, status_code,
            response_time_ms, server_id, created_at,
            cdc_op, cdc_lsn, cdc_tx_id, cdc_source_ts,
            kafka_topic, kafka_partition, kafka_offset, silver_updated_at)
    VALUES (s.id, s.event_id, s.ip_address, s.method, s.endpoint, s.status_code,
            s.response_time_ms, s.server_id, s.created_at,
            s.cdc_op, s.cdc_lsn, s.cdc_tx_id, s.cdc_source_ts,
            s.kafka_topic, s.kafka_partition, s.kafka_offset, current_timestamp);
