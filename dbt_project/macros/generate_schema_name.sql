{#
  Schema placement:
    prod target -> the model's configured schema as is
                   (staging -> dbt_staging, intermediate -> dbt_intermediate, marts -> gold)
    any other target (dev) -> the target schema only (default dbt_dev), so development
                   runs never write into the production gold schema.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if target.name == 'prod' and custom_schema_name is not none -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ target.schema }}
    {%- endif -%}
{%- endmacro %}
