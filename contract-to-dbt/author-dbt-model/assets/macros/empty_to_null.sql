{% macro empty_to_null(col) %}
nullif(trim({{ col }}), '')
{% endmacro %}
