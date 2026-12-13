-- Response-time statistics and 5xx errors per day and server (same logic as
-- gold.server_performance in sql/gold/01_refresh_gold.sql). Records without a
-- server_id are grouped under the label 'unknown'.
select
    request_date,
    server_label                      as server_id,
    count(*)                          as request_count,
    round(avg(response_time_ms), 4)   as avg_response_time_ms,
    min(response_time_ms)             as min_response_time_ms,
    max(response_time_ms)             as max_response_time_ms,
    count_if(is_server_error)         as server_error_count
from {{ ref('stg_access_logs') }}
group by request_date, server_label
