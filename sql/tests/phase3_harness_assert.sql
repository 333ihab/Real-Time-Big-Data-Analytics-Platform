-- Assertions for the Phase 3 harness (run after the Silver scripts ran against
-- iceberg.phase3_test). Read-only. Every row must report PASS.
--
-- The crafted events are either older than the live state, duplicates or
-- invalid, so the harness Silver must equal production Silver exactly
-- (business columns and lineage), and the harness quarantine must hold the
-- production quarantine plus exactly the 5 rejected crafted events.

WITH prod AS (
    SELECT id, event_id, method, status_code, response_time_ms, server_id, created_at,
           cdc_op, cdc_lsn, kafka_offset
    FROM iceberg.silver.access_logs
),
test AS (
    SELECT id, event_id, method, status_code, response_time_ms, server_id, created_at,
           cdc_op, cdc_lsn, kafka_offset
    FROM iceberg.phase3_test.access_logs
),
q AS (SELECT kafka_offset, dq_reasons FROM iceberg.phase3_test.access_logs_quarantine),
checks AS (
    SELECT 'T4 duplicate INSERT (H1) quarantined as duplicate_event' AS test,
           (SELECT count(*) FROM q WHERE kafka_offset = 1000001
              AND contains(dq_reasons, 'duplicate_event')) = 1 AS ok
    UNION ALL
    SELECT 'T4 duplicate DELETE (H2) quarantined as duplicate_event',
           (SELECT count(*) FROM q WHERE kafka_offset = 1000002
              AND contains(dq_reasons, 'duplicate_event')) = 1
    UNION ALL
    SELECT 'T4 record B (id 9) still exactly one Silver row',
           (SELECT count(*) FROM test WHERE id = 9) = 1
    UNION ALL
    SELECT 'T5 late older update (H3) did not overwrite record C (status stays 302)',
           (SELECT status_code FROM test WHERE id = 10) = 302
    UNION ALL
    SELECT 'T5 late older update (H3) is a valid event (not quarantined)',
           (SELECT count(*) FROM q WHERE kafka_offset = 1000003) = 0
    UNION ALL
    SELECT 'T5 late older update after delete (H4) did not resurrect record A (id 8)',
           (SELECT count(*) FROM test WHERE id = 8) = 0
    UNION ALL
    SELECT 'DQ invalid op x (H5) quarantined as invalid_cdc_op',
           (SELECT count(*) FROM q WHERE kafka_offset = 1000005
              AND contains(dq_reasons, 'invalid_cdc_op')) = 1
    UNION ALL
    SELECT 'DQ missing event_id (H6) quarantined, id 900001 not in Silver',
           (SELECT count(*) FROM q WHERE kafka_offset = 1000006
              AND contains(dq_reasons, 'missing_event_id')) = 1
           AND (SELECT count(*) FROM test WHERE id = 900001) = 0
    UNION ALL
    SELECT 'DQ missing id (H7) quarantined as missing_id',
           (SELECT count(*) FROM q WHERE kafka_offset = 1000007
              AND contains(dq_reasons, 'missing_id')) = 1
    UNION ALL
    SELECT 'Harness Silver equals production Silver',
           (SELECT count(*) FROM ((SELECT * FROM prod EXCEPT SELECT * FROM test)
                       UNION ALL (SELECT * FROM test EXCEPT SELECT * FROM prod))) = 0
    UNION ALL
    SELECT 'Harness quarantine = production quarantine + 5 crafted events',
           (SELECT count(*) FROM q)
             = (SELECT count(*) FROM iceberg.silver.access_logs_quarantine) + 5
)
SELECT test, IF(ok, 'PASS', 'FAIL') AS result FROM checks;
