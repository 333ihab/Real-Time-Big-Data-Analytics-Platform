-- Requests per day and HTTP method, with the day's total (same logic as
-- gold.daily_traffic in sql/gold/01_refresh_gold.sql).
with per_method as (

    select
        request_date,
        method,
        count(*) as request_count
    from {{ ref('stg_access_logs') }}
    group by request_date, method

)

select
    request_date,
    method,
    request_count,
    sum(request_count) over (partition by request_date) as day_total_requests
from per_method
