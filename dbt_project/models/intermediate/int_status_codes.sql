-- Requests per HTTP status code with class and share of all requests (same
-- logic as gold.status_code_summary in sql/gold/01_refresh_gold.sql).
select
    status_code,
    status_class,
    count(*)                                                          as request_count,
    cast(round(100.0 * count(*) / sum(count(*)) over (), 4) as double) as pct_of_requests
from {{ ref('stg_access_logs') }}
group by status_code, status_class
