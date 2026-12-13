-- Gold layer DDL. Idempotent (IF NOT EXISTS). Source of every Gold table:
-- ${SILVER_SCHEMA}.access_logs (current state; deleted and rejected records excluded).
--
-- Parquet + ZSTD. No partitioning: each table holds one row per
-- (day|hour) x (method|server|status), a few hundred rows a year at the current
-- volume, so partitions would only create small files. Files are sorted by
-- the time column, which lets Trino skip files for time-range filters.
--
-- server_id = 'unknown' marks records whose source row has no server_id
-- (rows created before the column existed). It is a label, not a server.

CREATE SCHEMA IF NOT EXISTS ${GOLD_SCHEMA};

-- A. Requests per day and HTTP method, with the day's total.
CREATE TABLE IF NOT EXISTS ${GOLD_SCHEMA}.daily_traffic (
    request_date        date                        NOT NULL,
    method              varchar                     NOT NULL,
    request_count       bigint                      NOT NULL,
    day_total_requests  bigint                      NOT NULL,
    refreshed_at        timestamp(6) with time zone NOT NULL
)
WITH (format = 'PARQUET', format_version = 2, compression_codec = 'ZSTD',
      sorted_by = ARRAY['request_date']);

-- B. Requests per HTTP status code with its class.
CREATE TABLE IF NOT EXISTS ${GOLD_SCHEMA}.status_code_summary (
    status_code      integer                     NOT NULL,
    status_class     varchar                     NOT NULL,  -- informational, success, redirect, client_error, server_error
    request_count    bigint                      NOT NULL,
    pct_of_requests  double                      NOT NULL,
    refreshed_at     timestamp(6) with time zone NOT NULL
)
WITH (format = 'PARQUET', format_version = 2, compression_codec = 'ZSTD',
      sorted_by = ARRAY['status_code']);

-- C. Per-server performance per day.
CREATE TABLE IF NOT EXISTS ${GOLD_SCHEMA}.server_performance (
    request_date          date                        NOT NULL,
    server_id             varchar                     NOT NULL,
    request_count         bigint                      NOT NULL,
    avg_response_time_ms  double,
    min_response_time_ms  integer,
    max_response_time_ms  integer,
    server_error_count    bigint                      NOT NULL,  -- 5xx responses
    refreshed_at          timestamp(6) with time zone NOT NULL
)
WITH (format = 'PARQUET', format_version = 2, compression_codec = 'ZSTD',
      sorted_by = ARRAY['request_date']);

-- D. Requests per hour and server.
CREATE TABLE IF NOT EXISTS ${GOLD_SCHEMA}.hourly_traffic (
    request_hour          timestamp(6)                NOT NULL,  -- start of the hour
    server_id             varchar                     NOT NULL,
    request_count         bigint                      NOT NULL,
    avg_response_time_ms  double,
    refreshed_at          timestamp(6) with time zone NOT NULL
)
WITH (format = 'PARQUET', format_version = 2, compression_codec = 'ZSTD',
      sorted_by = ARRAY['request_hour']);
