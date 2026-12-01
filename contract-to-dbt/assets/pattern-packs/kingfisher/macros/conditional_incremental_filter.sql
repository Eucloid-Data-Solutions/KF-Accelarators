-- macros/conditional_incremental_filter.sql
{% macro conditional_incremental_filter(column) %}
    {% set relation = adapter.get_relation(
        database=this.database,
        schema=this.schema,
        identifier=this.identifier
    ) %}

    {% if relation is not none %}
        where {{ column }} > (select max({{ column }}) from {{ this }})
    {% endif %}
{% endmacro %}
