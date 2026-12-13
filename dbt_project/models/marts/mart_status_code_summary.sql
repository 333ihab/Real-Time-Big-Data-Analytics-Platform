{{
    config(
        properties={
            "format": "'PARQUET'",
            "format_version": "2",
            "compression_codec": "'ZSTD'",
            "sorted_by": "ARRAY['status_code']"
        }
    )
}}
-- Published mart: same columns and types as gold.status_code_summary.
-- Business logic lives in int_status_codes; this model fixes the contract.
select
    status_code,
    status_class,
    cast(request_count as bigint)    as request_count,
    cast(pct_of_requests as double)  as pct_of_requests,
    cast(current_timestamp as timestamp(6) with time zone) as refreshed_at
from {{ ref('int_status_codes') }}
