-- Quarantine rule negative_response_time: no live record may have a negative
-- response time. Checked on the Silver source and on staging.
select 'silver' as layer, id, response_time_ms
from {{ source('silver', 'access_logs') }}
where response_time_ms < 0
union all
select 'stg_access_logs', id, response_time_ms
from {{ ref('stg_access_logs') }}
where response_time_ms < 0
