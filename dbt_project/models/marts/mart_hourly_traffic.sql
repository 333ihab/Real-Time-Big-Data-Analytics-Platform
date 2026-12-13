{{
    config(
        properties={
            "format": "'PARQUET'",
            "format_version": "2",
            "compression_codec": "'ZSTD'",
            "sorted_by": "ARRAY['request_hour']"
        }
    )
}}
-- Published mart: same columns and types as gold.hourly_traffic.
-- Business logic lives in int_hourly_traffic; this model fixes the contract.
select
    request_hour,
    server_id,
    cast(request_count as bigint)          as request_count,
    cast(avg_response_time_ms as double)   as avg_response_time_ms,
    cast(current_timestamp as timestamp(6) with time zone) as refreshed_at
from {{ ref('int_hourly_traffic') }}
