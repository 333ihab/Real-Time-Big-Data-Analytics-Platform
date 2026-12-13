-- Silver is a current-state table: exactly one row per source id.
select id, count(*) as row_count
from {{ source('silver', 'access_logs') }}
group by id
having count(*) > 1
