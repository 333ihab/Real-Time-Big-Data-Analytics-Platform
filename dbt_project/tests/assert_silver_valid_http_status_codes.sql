-- Quarantine rule invalid_http_status_code: status code present and within
-- {{ var('min_http_status_code') }}..{{ var('max_http_status_code') }}.
select 'silver' as layer, id, status_code
from {{ source('silver', 'access_logs') }}
where status_code is null or not {{ is_valid_status_code('status_code') }}
union all
select 'stg_access_logs', id, status_code
from {{ ref('stg_access_logs') }}
where status_code is null or not {{ is_valid_status_code('status_code') }}
