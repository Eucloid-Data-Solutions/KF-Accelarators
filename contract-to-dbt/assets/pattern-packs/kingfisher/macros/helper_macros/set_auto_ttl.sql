{% macro set_auto_ttl(ttl_column, expiration_days) %}
    ALTER TABLE {{ this }} DELETE ROWS {{ expiration_days }} DAYS AFTER {{ ttl_column }};
{% endmacro %}
