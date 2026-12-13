{{
    config(
        properties={
            "format": "'PARQUET'",
            "format_version": "2",
            "compression_codec": "'ZSTD'",
            "sorted_by": "ARRAY['request_date']"
        }
    )
}}
-- Published mart: same columns and types as gold.server_performance.
-- Business logic lives in int_server_performance; this model fixes the contract.
select
    request_date,
    server_id,
    cast(request_count as bigint)          as request_count,
    cast(avg_response_time_ms as double)   as avg_response_time_ms,
    min_response_time_ms,
    max_response_time_ms,
    cast(server_error_count as bigint)     as server_error_count,
    cast(current_timestamp as timestamp(6) with time zone) as refreshed_at
from {{ ref('int_server_performance') }}
