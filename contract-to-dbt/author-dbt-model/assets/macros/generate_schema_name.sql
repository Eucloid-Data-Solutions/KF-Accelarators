{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- set verify_prefix = env_var('C2DBT_VERIFY_SCHEMA_PREFIX', '') -%}
  {%- set verify_catalog = env_var('C2DBT_VERIFY_CATALOG', '') -%}
  {%- if verify_catalog and verify_prefix -%}
    {{ verify_prefix ~ '__' ~ custom_schema_name if custom_schema_name else verify_prefix }}
  {%- else -%}
    {{ custom_schema_name or target.schema }}
  {%- endif -%}
{%- endmacro %}
