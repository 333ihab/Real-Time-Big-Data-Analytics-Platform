-- Step 1 of the Bronze -> Silver transformation.
--
-- Classifies every Bronze CDC event and records each rejected event in
-- ${SILVER_SCHEMA}.access_logs_quarantine. This table is the single source of
-- truth for "rejected"; step 2 uses every Bronze event that is NOT quarantined.
--
-- Idempotent: an event is inserted only if its Kafka coordinates are not
-- already in the quarantine (WHEN NOT MATCHED). Re-running changes nothing.
--
-- Rules (the image checked is `after` for c/u/r and `before` for d):
--   invalid_cdc_op           op is NULL or not one of c, u, d, r
--   missing_id               primary key id is NULL
--   missing_source_lsn       source.lsn is NULL (event cannot be ordered)
--   missing_after_image      c/u/r event without an after image
--   missing_event_id         c/u/r: event_id NULL or blank
--   invalid_http_method      c/u/r: method NULL or not GET/POST/PUT/PATCH/DELETE/HEAD/OPTIONS
--   invalid_http_status_code c/u/r: status_code NULL or outside 100..599
--   negative_response_time   c/u/r: response_time_ms < 0
--   missing_timestamp        c/u/r: created_at NULL or <= 0. Debezium declares the
--                            column default (CURRENT_TIMESTAMP) as 0 and the JSON
--                            converter replaces NULL with that default, so a NULL
--                            created_at reaches Bronze as 0 (1970-01-01).
--   duplicate_event          a second copy of the same change, identified by
--                            (record id, source.lsn, op); the earliest delivered
--                            copy (Kafka timestamp, partition, offset) is kept.
-- Delete events only need an id: with REPLICA IDENTITY DEFAULT their before
-- image carries only the primary key (event_id is empty), which is expected.

MERGE INTO ${SILVER_SCHEMA}.access_logs_quarantine t
USING (
    WITH ev AS (
        SELECT
            b._kafka_topic, b._kafka_partition, b._kafka_offset, b._kafka_ts,
            b.op, b.before, b.after,
            b.source.lsn  AS lsn,
            b.source.txId AS tx_id,
            CASE WHEN b.op = 'd' THEN b.before.id
                 ELSE coalesce(b.after.id, b.before.id) END AS record_id
        FROM ${BRONZE_TABLE} b
    ),
    numbered AS (
        SELECT ev.*,
               row_number() OVER (
                   PARTITION BY record_id, lsn, op
                   ORDER BY _kafka_ts, _kafka_partition, _kafka_offset) AS copy_no
        FROM ev
    ),
    checked AS (
        SELECT n.*,
            filter(ARRAY[
                CASE WHEN op IS NULL OR op NOT IN ('c', 'u', 'd', 'r')
                     THEN 'invalid_cdc_op' END,
                CASE WHEN record_id IS NULL THEN 'missing_id' END,
                CASE WHEN lsn IS NULL THEN 'missing_source_lsn' END,
                CASE WHEN op IN ('c', 'u', 'r') AND after IS NULL
                     THEN 'missing_after_image' END,
                CASE WHEN op IN ('c', 'u', 'r')
                      AND (after.event_id IS NULL OR trim(after.event_id) = '')
                     THEN 'missing_event_id' END,
                CASE WHEN op IN ('c', 'u', 'r')
                      AND (after.method IS NULL
                           OR after.method NOT IN ('GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'HEAD', 'OPTIONS'))
                     THEN 'invalid_http_method' END,
                CASE WHEN op IN ('c', 'u', 'r')
                      AND (after.status_code IS NULL OR after.status_code NOT BETWEEN 100 AND 599)
                     THEN 'invalid_http_status_code' END,
                CASE WHEN op IN ('c', 'u', 'r') AND after.response_time_ms < 0
                     THEN 'negative_response_time' END,
                CASE WHEN op IN ('c', 'u', 'r')
                      AND (after.created_at IS NULL OR after.created_at <= 0)
                     THEN 'missing_timestamp' END,
                CASE WHEN copy_no > 1 AND record_id IS NOT NULL AND lsn IS NOT NULL
                     THEN 'duplicate_event' END
            ], r -> r IS NOT NULL) AS dq_reasons
        FROM numbered n
    )
    SELECT * FROM checked WHERE cardinality(dq_reasons) > 0
) s
ON  t.kafka_topic     = s._kafka_topic
AND t.kafka_partition = s._kafka_partition
AND t.kafka_offset    = s._kafka_offset
WHEN NOT MATCHED THEN INSERT (
    kafka_topic, kafka_partition, kafka_offset, kafka_ts,
    record_id, event_id, cdc_op, cdc_lsn, cdc_tx_id,
    dq_reasons, raw_before, raw_after, quarantined_at)
VALUES (
    s._kafka_topic, s._kafka_partition, s._kafka_offset, s._kafka_ts,
    s.record_id, coalesce(s.after.event_id, s.before.event_id), s.op, s.lsn, s.tx_id,
    s.dq_reasons,
    json_format(CAST(s.before AS JSON)),
    json_format(CAST(s.after AS JSON)),
    current_timestamp);
