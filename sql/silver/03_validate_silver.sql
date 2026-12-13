-- Silver validation. Read-only. Every check must return PASS.
-- The expected state is recomputed independently of 02_merge_current_state.sql
-- (max_by over a ROW ordering key instead of row_number()).

WITH bronze AS (
    SELECT b.*,
           CASE WHEN b.op = 'd' THEN b.before.id ELSE b.after.id END AS rid
    FROM ${BRONZE_TABLE} b
),
quarantined AS (
    SELECT b.*
    FROM bronze b
    JOIN ${SILVER_SCHEMA}.access_logs_quarantine q
      ON q.kafka_topic = b._kafka_topic
     AND q.kafka_partition = b._kafka_partition
     AND q.kafka_offset = b._kafka_offset
),
valid AS (
    SELECT b.*
    FROM bronze b
    WHERE NOT EXISTS (
        SELECT 1 FROM ${SILVER_SCHEMA}.access_logs_quarantine q
        WHERE q.kafka_topic = b._kafka_topic
          AND q.kafka_partition = b._kafka_partition
          AND q.kafka_offset = b._kafka_offset)
),
latest AS (
    SELECT rid,
           max_by(op, ROW(source.lsn, IF(op = 'r', 0, 1), source.ts_us, ts_us,
                          _kafka_ts, _kafka_partition, _kafka_offset)) AS last_op,
           max_by(_kafka_offset, ROW(source.lsn, IF(op = 'r', 0, 1), source.ts_us, ts_us,
                          _kafka_ts, _kafka_partition, _kafka_offset)) AS last_offset
    FROM valid
    GROUP BY rid
),
expected AS (SELECT rid AS id, last_offset AS kafka_offset FROM latest WHERE last_op <> 'd'),
actual   AS (SELECT id, kafka_offset FROM ${SILVER_SCHEMA}.access_logs),
checks AS (
    SELECT 'silver_primary_key_unique' AS check_name,
           (SELECT count(*) - count(DISTINCT id) FROM ${SILVER_SCHEMA}.access_logs) AS violations
    UNION ALL
    SELECT 'silver_equals_latest_valid_state',
           (SELECT count(*) FROM ((SELECT * FROM expected EXCEPT SELECT * FROM actual)
                                  UNION ALL
                                  (SELECT * FROM actual EXCEPT SELECT * FROM expected)))
    UNION ALL
    SELECT 'deleted_records_absent_from_silver',
           (SELECT count(*) FROM ${SILVER_SCHEMA}.access_logs s
            JOIN latest l ON l.rid = s.id WHERE l.last_op = 'd')
    UNION ALL
    SELECT 'no_quarantined_event_in_silver',
           (SELECT count(*) FROM ${SILVER_SCHEMA}.access_logs s
            JOIN ${SILVER_SCHEMA}.access_logs_quarantine q
              ON q.kafka_topic = s.kafka_topic AND q.kafka_partition = s.kafka_partition
             AND q.kafka_offset = s.kafka_offset)
    UNION ALL
    SELECT 'silver_rows_pass_dq_rules',
           (SELECT count(*) FROM ${SILVER_SCHEMA}.access_logs
            WHERE trim(event_id) = ''
               OR method NOT IN ('GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'HEAD', 'OPTIONS')
               OR status_code NOT BETWEEN 100 AND 599
               OR response_time_ms < 0
               OR created_at <= TIMESTAMP '1970-01-01 00:00:00'
               OR cdc_op NOT IN ('c', 'u', 'r'))
    UNION ALL
    SELECT 'silver_values_match_source_event',
           (SELECT count(*) FROM ${SILVER_SCHEMA}.access_logs s
            JOIN bronze b
              ON b._kafka_topic = s.kafka_topic AND b._kafka_partition = s.kafka_partition
             AND b._kafka_offset = s.kafka_offset
            WHERE b.after.id IS DISTINCT FROM s.id
               OR b.after.event_id IS DISTINCT FROM s.event_id
               OR b.after.method IS DISTINCT FROM s.method
               OR b.after.status_code IS DISTINCT FROM s.status_code
               OR b.after.response_time_ms IS DISTINCT FROM s.response_time_ms
               OR b.after.server_id IS DISTINCT FROM s.server_id
               OR b.source.lsn IS DISTINCT FROM s.cdc_lsn)
    UNION ALL
    SELECT 'quarantine_one_row_per_event',
           (SELECT count(*) - count(DISTINCT (kafka_topic, kafka_partition, kafka_offset))
            FROM ${SILVER_SCHEMA}.access_logs_quarantine)
    UNION ALL
    SELECT 'every_bronze_event_valid_or_quarantined',
           (SELECT count(*) FROM bronze)
             - (SELECT count(*) FROM valid) - (SELECT count(*) FROM quarantined)
)
SELECT check_name, violations, IF(violations = 0, 'PASS', 'FAIL') AS result
FROM checks;

-- Data-quality summary: rejected events per reason
SELECT reason, count(*) AS events
FROM ${SILVER_SCHEMA}.access_logs_quarantine
CROSS JOIN UNNEST(dq_reasons) AS r(reason)
GROUP BY reason
ORDER BY reason;
