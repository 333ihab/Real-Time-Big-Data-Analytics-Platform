{#
  Business rules shared by models and tests. They mirror the Silver quarantine
  rules in sql/silver/01_quarantine_invalid_events.sql and the Gold refresh in
  sql/gold/01_refresh_gold.sql.
#}

{# HTTP status class, identical to the CASE in sql/gold/01_refresh_gold.sql #}
{% macro status_class(status_code) -%}
    CASE
        WHEN {{ status_code }} BETWEEN 100 AND 199 THEN 'informational'
        WHEN {{ status_code }} BETWEEN 200 AND 299 THEN 'success'
        WHEN {{ status_code }} BETWEEN 300 AND 399 THEN 'redirect'
        WHEN {{ status_code }} BETWEEN 400 AND 499 THEN 'client_error'
        ELSE 'server_error'
    END
{%- endmacro %}

{# SQL list literal of the accepted HTTP methods, e.g. ('GET', 'POST', ...) #}
{% macro valid_http_methods_sql() -%}
    ({%- for m in var('valid_http_methods') -%}'{{ m }}'{%- if not loop.last %}, {% endif -%}{%- endfor -%})
{%- endmacro %}

{# TRUE when the status code is a valid HTTP status (quarantine rule) #}
{% macro is_valid_status_code(status_code) -%}
    ({{ status_code }} BETWEEN {{ var('min_http_status_code') }} AND {{ var('max_http_status_code') }})
{%- endmacro %}

{# Predicate that is TRUE when a row breaks any Silver quarantine rule #}
{% macro breaks_quarantine_rules(rel) -%}
    (   {{ rel }}.id IS NULL
     OR {{ rel }}.event_id IS NULL OR trim({{ rel }}.event_id) = ''
     OR {{ rel }}.method IS NULL OR {{ rel }}.method NOT IN {{ valid_http_methods_sql() }}
     OR {{ rel }}.status_code IS NULL OR NOT {{ is_valid_status_code(rel ~ '.status_code') }}
     OR {{ rel }}.response_time_ms < 0
     OR {{ rel }}.created_at IS NULL )
{%- endmacro %}
