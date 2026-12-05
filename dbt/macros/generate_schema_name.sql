{#
  Use the custom schema name as-is (SILVER, GOLD) instead of dbt's default
  "<target_schema>_<custom_schema>". The database (DEALER_PROD / DEALER_DEV)
  comes from the target, so prod and dev stay separated by database.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}{{ target.schema | trim }}{%- else -%}{{ custom_schema_name | trim | upper }}{%- endif -%}
{%- endmacro %}
