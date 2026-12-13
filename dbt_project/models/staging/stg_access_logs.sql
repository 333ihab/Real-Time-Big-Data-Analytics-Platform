{#
  Staging: one row per live access-log record, read from the Silver
  current-state table. Silver has already applied CDC ordering, deletes and
  the quarantine rules; this model only standardises names and derives the
  attributes every downstream model needs, so the rules live in one place.
  No rows are filtered here: rows that break a rule fail the dbt tests instead
  of disappearing silently.
#}
with source as (

    select * from {{ source('silver', 'access_logs') }}

)

select
    id,
    event_id,
    nullif(trim(ip_address), '')                         as ip_address,
    method,
    nullif(trim(endpoint), '')                           as endpoint,
    status_code,
    {{ status_class('status_code') }}                    as status_class,
    (status_code between 500 and 599)                    as is_server_error,
    response_time_ms,
    server_id,                                           -- NULL for records older than the column; never filled in
    coalesce(server_id, '{{ var("unknown_server_label") }}') as server_label,
    created_at                                           as request_ts,
    cast(created_at as date)                             as request_date,
    date_trunc('hour', created_at)                       as request_hour,
    cdc_op,
    cdc_lsn,
    cdc_tx_id,
    kafka_offset
from source
