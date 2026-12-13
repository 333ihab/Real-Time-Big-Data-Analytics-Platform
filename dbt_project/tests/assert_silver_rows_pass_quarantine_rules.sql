-- Every Silver row passes every row-level quarantine rule of
-- sql/silver/01_quarantine_invalid_events.sql (same predicates, shared macro).
select s.id, s.event_id, s.method, s.status_code, s.response_time_ms, s.created_at
from {{ source('silver', 'access_logs') }} s
where {{ breaks_quarantine_rules('s') }}
