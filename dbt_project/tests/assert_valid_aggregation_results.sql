-- Internal consistency of every mart. Each returned row is a violation.
with daily_check as (
    select request_date, sum(request_count) as s, max(day_total_requests) as mx, min(day_total_requests) as mn
    from {{ ref('mart_daily_traffic') }}
    group by request_date
)
select 'daily: day_total differs from sum of methods' as violation, cast(request_date as varchar) as key_value
from daily_check where s <> mx or mx <> mn
union all
select 'daily: non-positive count', cast(request_date as varchar)
from {{ ref('mart_daily_traffic') }} where request_count <= 0
union all
select 'status: non-positive count or pct outside 0..100', cast(status_code as varchar)
from {{ ref('mart_status_code_summary') }}
where request_count <= 0 or pct_of_requests <= 0 or pct_of_requests > 100
union all
select 'status: percentages do not sum to 100', cast(sum(pct_of_requests) as varchar)
from {{ ref('mart_status_code_summary') }}
having count(*) > 0 and abs(sum(pct_of_requests) - 100) >= 0.01
union all
select 'status: class does not match code', cast(status_code as varchar)
from {{ ref('mart_status_code_summary') }}
where status_class <> {{ status_class('status_code') }}
union all
select 'server: count/min/avg/max/errors inconsistent', cast(request_date as varchar) || ' ' || server_id
from {{ ref('mart_server_performance') }}
where request_count <= 0
   or server_error_count < 0 or server_error_count > request_count
   or min_response_time_ms > max_response_time_ms
   or avg_response_time_ms < min_response_time_ms
   or avg_response_time_ms > max_response_time_ms
union all
select 'hourly: non-positive count', cast(request_hour as varchar) || ' ' || server_id
from {{ ref('mart_hourly_traffic') }} where request_count <= 0
union all
select 'hourly: totals per day differ from server_performance', cast(h.d as varchar) || ' ' || h.server_id
from (select cast(request_hour as date) as d, server_id, sum(request_count) as n
      from {{ ref('mart_hourly_traffic') }} group by 1, 2) h
full outer join {{ ref('mart_server_performance') }} p
  on p.request_date = h.d and p.server_id = h.server_id
where h.n is distinct from p.request_count
