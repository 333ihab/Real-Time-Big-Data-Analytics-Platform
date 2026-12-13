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
-- Published mart: same columns and types as gold.daily_traffic.
-- Business logic lives in int_daily_traffic; this model fixes the contract.
select
    request_date,
    method,
    cast(request_count as bigint)      as request_count,
    cast(day_total_requests as bigint) as day_total_requests,
    cast(current_timestamp as timestamp(6) with time zone) as refreshed_at
from {{ ref('int_daily_traffic') }}
