-- Gold refresh: recompute each aggregate from Silver and reconcile the table.
--   MERGE  : insert new keys, update keys whose values changed (refreshed_at
--            changes only for rows that actually changed)
--   DELETE : remove keys that no longer exist in Silver (e.g. every record of a
--            group was deleted)
-- Idempotent: a second run with unchanged Silver modifies 0 rows.
-- Non-destructive: Iceberg keeps the previous snapshots (time travel).

------------------------------------------------------------------ A. daily_traffic
MERGE INTO ${GOLD_SCHEMA}.daily_traffic t
USING (
    SELECT request_date, method, request_count,
           sum(request_count) OVER (PARTITION BY request_date) AS day_total_requests
    FROM (
        SELECT CAST(created_at AS date) AS request_date, method, count(*) AS request_count
        FROM ${SILVER_SCHEMA}.access_logs
        GROUP BY 1, 2
    )
) s
ON t.request_date = s.request_date AND t.method = s.method
WHEN MATCHED AND (t.request_count <> s.request_count
               OR t.day_total_requests <> s.day_total_requests) THEN
    UPDATE SET request_count = s.request_count,
               day_total_requests = s.day_total_requests,
               refreshed_at = current_timestamp
WHEN NOT MATCHED THEN
    INSERT (request_date, method, request_count, day_total_requests, refreshed_at)
    VALUES (s.request_date, s.method, s.request_count, s.day_total_requests, current_timestamp);

DELETE FROM ${GOLD_SCHEMA}.daily_traffic
WHERE (request_date, method) NOT IN (
    SELECT DISTINCT CAST(created_at AS date), method FROM ${SILVER_SCHEMA}.access_logs);

------------------------------------------------------------ B. status_code_summary
MERGE INTO ${GOLD_SCHEMA}.status_code_summary t
USING (
    SELECT status_code,
           CASE
               WHEN status_code BETWEEN 100 AND 199 THEN 'informational'
               WHEN status_code BETWEEN 200 AND 299 THEN 'success'
               WHEN status_code BETWEEN 300 AND 399 THEN 'redirect'
               WHEN status_code BETWEEN 400 AND 499 THEN 'client_error'
               ELSE 'server_error'                      -- 500..599 (Silver guarantees 100..599)
           END AS status_class,
           count(*) AS request_count,
           round(100.0 * count(*) / sum(count(*)) OVER (), 4) AS pct_of_requests
    FROM ${SILVER_SCHEMA}.access_logs
    GROUP BY status_code
) s
ON t.status_code = s.status_code
WHEN MATCHED AND (t.request_count <> s.request_count
               OR t.pct_of_requests <> s.pct_of_requests
               OR t.status_class <> s.status_class) THEN
    UPDATE SET status_class = s.status_class,
               request_count = s.request_count,
               pct_of_requests = s.pct_of_requests,
               refreshed_at = current_timestamp
WHEN NOT MATCHED THEN
    INSERT (status_code, status_class, request_count, pct_of_requests, refreshed_at)
    VALUES (s.status_code, s.status_class, s.request_count, s.pct_of_requests, current_timestamp);

DELETE FROM ${GOLD_SCHEMA}.status_code_summary
WHERE status_code NOT IN (SELECT DISTINCT status_code FROM ${SILVER_SCHEMA}.access_logs);

------------------------------------------------------------- C. server_performance
MERGE INTO ${GOLD_SCHEMA}.server_performance t
USING (
    SELECT CAST(created_at AS date)                 AS request_date,
           coalesce(server_id, 'unknown')            AS server_id,
           count(*)                                  AS request_count,
           round(avg(response_time_ms), 4)           AS avg_response_time_ms,
           min(response_time_ms)                     AS min_response_time_ms,
           max(response_time_ms)                     AS max_response_time_ms,
           count_if(status_code BETWEEN 500 AND 599) AS server_error_count
    FROM ${SILVER_SCHEMA}.access_logs
    GROUP BY 1, 2
) s
ON t.request_date = s.request_date AND t.server_id = s.server_id
WHEN MATCHED AND (t.request_count <> s.request_count
               OR t.avg_response_time_ms IS DISTINCT FROM s.avg_response_time_ms
               OR t.min_response_time_ms IS DISTINCT FROM s.min_response_time_ms
               OR t.max_response_time_ms IS DISTINCT FROM s.max_response_time_ms
               OR t.server_error_count <> s.server_error_count) THEN
    UPDATE SET request_count = s.request_count,
               avg_response_time_ms = s.avg_response_time_ms,
               min_response_time_ms = s.min_response_time_ms,
               max_response_time_ms = s.max_response_time_ms,
               server_error_count = s.server_error_count,
               refreshed_at = current_timestamp
WHEN NOT MATCHED THEN
    INSERT (request_date, server_id, request_count, avg_response_time_ms,
            min_response_time_ms, max_response_time_ms, server_error_count, refreshed_at)
    VALUES (s.request_date, s.server_id, s.request_count, s.avg_response_time_ms,
            s.min_response_time_ms, s.max_response_time_ms, s.server_error_count, current_timestamp);

DELETE FROM ${GOLD_SCHEMA}.server_performance
WHERE (request_date, server_id) NOT IN (
    SELECT DISTINCT CAST(created_at AS date), coalesce(server_id, 'unknown')
    FROM ${SILVER_SCHEMA}.access_logs);

----------------------------------------------------------------- D. hourly_traffic
MERGE INTO ${GOLD_SCHEMA}.hourly_traffic t
USING (
    SELECT date_trunc('hour', created_at)    AS request_hour,
           coalesce(server_id, 'unknown')     AS server_id,
           count(*)                           AS request_count,
           round(avg(response_time_ms), 4)    AS avg_response_time_ms
    FROM ${SILVER_SCHEMA}.access_logs
    GROUP BY 1, 2
) s
ON t.request_hour = s.request_hour AND t.server_id = s.server_id
WHEN MATCHED AND (t.request_count <> s.request_count
               OR t.avg_response_time_ms IS DISTINCT FROM s.avg_response_time_ms) THEN
    UPDATE SET request_count = s.request_count,
               avg_response_time_ms = s.avg_response_time_ms,
               refreshed_at = current_timestamp
WHEN NOT MATCHED THEN
    INSERT (request_hour, server_id, request_count, avg_response_time_ms, refreshed_at)
    VALUES (s.request_hour, s.server_id, s.request_count, s.avg_response_time_ms, current_timestamp);

DELETE FROM ${GOLD_SCHEMA}.hourly_traffic
WHERE (request_hour, server_id) NOT IN (
    SELECT DISTINCT date_trunc('hour', created_at), coalesce(server_id, 'unknown')
    FROM ${SILVER_SCHEMA}.access_logs);
