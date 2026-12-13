{{ config(tags=['gold_parity']) }}
-- The dbt marts reproduce the Phase 3 SQL Gold tables (all columns except the
-- build timestamp refreshed_at). Compared in both directions. Valid when both
-- were built from the same Silver data: run sql/gold/01_refresh_gold.sql first
-- after a Silver change.
{% set pairs = [
    ('mart_daily_traffic',       'daily_traffic',       'request_date, method, request_count, day_total_requests'),
    ('mart_status_code_summary', 'status_code_summary', 'status_code, status_class, request_count, pct_of_requests'),
    ('mart_server_performance',  'server_performance',  'request_date, server_id, request_count, avg_response_time_ms, min_response_time_ms, max_response_time_ms, server_error_count'),
    ('mart_hourly_traffic',      'hourly_traffic',      'request_hour, server_id, request_count, avg_response_time_ms'),
] %}
{% for mart, gold, cols in pairs %}
select '{{ mart }}' as mart, 'only in dbt mart' as side, count(*) as rows_differing
from (select {{ cols }} from {{ ref(mart) }} except select {{ cols }} from {{ source('gold_sql', gold) }})
having count(*) > 0
union all
select '{{ mart }}', 'only in SQL gold', count(*)
from (select {{ cols }} from {{ source('gold_sql', gold) }} except select {{ cols }} from {{ ref(mart) }})
having count(*) > 0
{% if not loop.last %}union all{% endif %}
{% endfor %}
