-- Silver layer DDL. Idempotent: safe to run repeatedly (IF NOT EXISTS).
-- Parquet + ZSTD, Iceberg format v2 (row-level deletes for MERGE).
-- No partitioning: the current-state table is small (one row per live record)
-- and every refresh touches arbitrary ids; files are sorted by id instead.

CREATE SCHEMA IF NOT EXISTS ${SILVER_SCHEMA};

-- Current state: exactly one row per live access-log record (primary key id).
CREATE TABLE IF NOT EXISTS ${SILVER_SCHEMA}.access_logs (
    id                bigint                    NOT NULL,
    event_id          varchar                   NOT NULL,
    ip_address        varchar,
    method            varchar                   NOT NULL,
    endpoint          varchar,
    status_code       integer                   NOT NULL,
    response_time_ms  integer,
    server_id         varchar,                  -- NULL for records created before server_id existed
    created_at        timestamp(6)              NOT NULL,
    -- lineage of the CDC event that produced this state
    cdc_op            varchar                   NOT NULL,  -- r, c or u (never d)
    cdc_lsn           bigint                    NOT NULL,
    cdc_tx_id         bigint,
    cdc_source_ts     timestamp(6) with time zone,
    kafka_topic       varchar                   NOT NULL,
    kafka_partition   integer                   NOT NULL,
    kafka_offset      bigint                    NOT NULL,
    silver_updated_at timestamp(6) with time zone NOT NULL
)
WITH (
    format = 'PARQUET',
    format_version = 2,
    compression_codec = 'ZSTD',
    sorted_by = ARRAY['id']
);

-- Quarantine: every Bronze event rejected by a data-quality rule or as a
-- duplicate delivery, with the reasons and the raw row images.
-- One row per Bronze event (key: kafka_topic, kafka_partition, kafka_offset).
CREATE TABLE IF NOT EXISTS ${SILVER_SCHEMA}.access_logs_quarantine (
    kafka_topic      varchar                    NOT NULL,
    kafka_partition  integer                    NOT NULL,
    kafka_offset     bigint                     NOT NULL,
    kafka_ts         timestamp(6) with time zone,
    record_id        bigint,
    event_id         varchar,
    cdc_op           varchar,
    cdc_lsn          bigint,
    cdc_tx_id        bigint,
    dq_reasons       array(varchar)             NOT NULL,
    raw_before       varchar,                   -- JSON text of the before image
    raw_after        varchar,                   -- JSON text of the after image
    quarantined_at   timestamp(6) with time zone NOT NULL
)
WITH (
    format = 'PARQUET',
    format_version = 2,
    compression_codec = 'ZSTD'
);
