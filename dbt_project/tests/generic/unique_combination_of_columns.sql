{#
  Generic test: the combination of the given columns is unique (grain check).
  Written here instead of installing a package (dbt_utils) to keep the project
  dependency-free.
#}
{% test unique_combination_of_columns(model, combination_of_columns) %}

select {{ combination_of_columns | join(', ') }}, count(*) as row_count
from {{ model }}
group by {{ combination_of_columns | join(', ') }}
having count(*) > 1

{% endtest %}
