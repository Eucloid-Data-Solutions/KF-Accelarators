{% macro generate_database_name(custom_database_name=none, node=none) -%}

    {%- set branch = env_var('DBT_GIT_BRANCH', 'main') | replace('feature/', '') | replace('/', '_') | replace('-', '_') | lower -%}
    {%- if target.name == 'dev' and branch not in ('main', 'develop') -%}
        {{ branch ~ '_' ~ custom_database_name ~ '_' ~ target.name ~ '_sandbox'}}
    {%- else -%}
        {{ custom_database_name ~ '_' ~ target.name }}
    {%- endif -%}

{%- endmacro %}
