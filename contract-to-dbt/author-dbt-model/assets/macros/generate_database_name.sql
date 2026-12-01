{% macro generate_database_name(custom_database_name=none, node=none) -%}
  {%- set verify_catalog = env_var('C2DBT_VERIFY_CATALOG', '') -%}
  {%- set verify_prefix = env_var('C2DBT_VERIFY_SCHEMA_PREFIX', '') -%}
  {{ verify_catalog if verify_catalog and verify_prefix else (custom_database_name or target.database) }}
{%- endmacro %}
