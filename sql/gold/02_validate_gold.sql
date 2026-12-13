-- Gold validation. Read-only. Each Gold table is compared with an independent
-- recalculation from Silver (written differently from 01_refresh_gold.sql:
-- sum(1) / sum(IF(...)) / sum()/count() instead of count / count_if / avg).
-- Every check must report 0 differences.

WITH s AS (
    SELECT CAST(created_at AS date)          AS d,
           date_trunc('hour', created_at)    AS h,
           coalesce(server_id, 'unknown')    AS srv,
           method, status_code, response_time_ms
    FROM ${SILVER_SCHEMA}.access_logs
),
exp_daily AS (
    SELECT d, method, sum(1) AS n,
           (SELECT sum(1) FROM s s2 WHERE s2.d = s.d) AS day_total
    FROM s GROUP BY d, method
),
exp_status AS (
    SELECT status_code, sum(1) AS n FROM s GROUP BY status_code
),
exp_server AS (
    SELECT d, srv, sum(1) AS n,
           round(CAST(sum(response_time_ms) AS double) / count(response_time_ms), 4) AS avg_rt,
           min(response_time_ms) AS min_rt, max(response_time_ms) AS max_rt,
           sum(IF(status_code >= 500, 1, 0)) AS errors_5xx
    FROM s GROUP BY d, srv
),
exp_hourly AS (
    SELECT h, srv, sum(1) AS n,
           round(CAST(sum(response_time_ms) AS double) / count(response_time_ms), 4) AS avg_rt
    FROM s GROUP BY h, srv
),
gold_daily AS (
    SELECT request_date AS d, method, request_count AS n, day_total_requests AS day_total
    FROM ${GOLD_SCHEMA}.daily_traffic
),
gold_status AS (SELECT status_code, request_count AS n FROM ${GOLD_SCHEMA}.status_code_summary),
gold_server AS (
    SELECT request_date AS d, server_id AS srv, request_count AS n, avg_response_time_ms AS avg_rt,
           min_response_time_ms AS min_rt, max_response_time_ms AS max_rt, server_error_count AS errors_5xx
    FROM ${GOLD_SCHEMA}.server_performance
),
gold_hourly AS (
    SELECT request_hour AS h, server_id AS srv, request_count AS n, avg_response_time_ms AS avg_rt
    FROM ${GOLD_SCHEMA}.hourly_traffic
),
checks AS (
    SELECT 'daily_traffic_matches_silver' AS check_name,
           (SELECT count(*) FROM ((SELECT * FROM exp_daily EXCEPT SELECT * FROM gold_daily)
                       UNION ALL (SELECT * FROM gold_daily EXCEPT SELECT * FROM exp_daily))) AS differences
    UNION ALL
    SELECT 'status_code_summary_matches_silver',
           (SELECT count(*) FROM ((SELECT * FROM exp_status EXCEPT SELECT * FROM gold_status)
                       UNION ALL (SELECT * FROM gold_status EXCEPT SELECT * FROM exp_status)))
    UNION ALL
    SELECT 'status_class_correct',
           (SELECT count(*) FROM ${GOLD_SCHEMA}.status_code_summary
            WHERE status_class <> element_at(
                      MAP(ARRAY[1, 2, 3, 4, 5],
                          ARRAY['informational', 'success', 'redirect', 'client_error', 'server_error']),
                      status_code / 100))
    UNION ALL
    SELECT 'status_pct_sums_to_100',
           (SELECT IF(abs(sum(pct_of_requests) - 100) < 0.01 OR count(*) = 0, 0, 1)
            FROM ${GOLD_SCHEMA}.status_code_summary)
    UNION ALL
    SELECT 'server_performance_matches_silver',
           (SELECT count(*) FROM ((SELECT * FROM exp_server EXCEPT SELECT * FROM gold_server)
                       UNION ALL (SELECT * FROM gold_server EXCEPT SELECT * FROM exp_server)))
    UNION ALL
    SELECT 'hourly_traffic_matches_silver',
           (SELECT count(*) FROM ((SELECT * FROM exp_hourly EXCEPT SELECT * FROM gold_hourly)
                       UNION ALL (SELECT * FROM gold_hourly EXCEPT SELECT * FROM exp_hourly)))
    UNION ALL
    SELECT 'gold_totals_equal_silver_rows',
           (SELECT count(*) FROM (
                      SELECT sum(request_count) AS total FROM ${GOLD_SCHEMA}.daily_traffic
                      UNION ALL SELECT sum(request_count) FROM ${GOLD_SCHEMA}.status_code_summary
                      UNION ALL SELECT sum(request_count) FROM ${GOLD_SCHEMA}.server_performance
                      UNION ALL SELECT sum(request_count) FROM ${GOLD_SCHEMA}.hourly_traffic) v
            WHERE v.total IS DISTINCT FROM (SELECT count(*) FROM ${SILVER_SCHEMA}.access_logs))
)
SELECT check_name, differences, IF(differences = 0, 'PASS', 'FAIL') AS result
FROM checks;
