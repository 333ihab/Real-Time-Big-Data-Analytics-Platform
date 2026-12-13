-- Requests and average response time per hour and server (same logic as
-- gold.hourly_traffic in sql/gold/01_refresh_gold.sql).
select
    request_hour,
    server_label                      as server_id,
    count(*)                          as request_count,
    round(avg(response_time_ms), 4)   as avg_response_time_ms
from {{ ref('stg_access_logs') }}
group by request_hour, server_label
