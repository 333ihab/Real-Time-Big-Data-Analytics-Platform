-- Every mart accounts for every Silver record exactly once.
with silver_total as (
    select count(*) as n from {{ source('silver', 'access_logs') }}
),
mart_totals as (
    select 'mart_daily_traffic' as mart, sum(request_count) as n from {{ ref('mart_daily_traffic') }}
    union all select 'mart_status_code_summary', sum(request_count) from {{ ref('mart_status_code_summary') }}
    union all select 'mart_server_performance', sum(request_count) from {{ ref('mart_server_performance') }}
    union all select 'mart_hourly_traffic', sum(request_count) from {{ ref('mart_hourly_traffic') }}
)
select m.mart, m.n as mart_total, s.n as silver_rows
from mart_totals m cross join silver_total s
where m.n is distinct from s.n
