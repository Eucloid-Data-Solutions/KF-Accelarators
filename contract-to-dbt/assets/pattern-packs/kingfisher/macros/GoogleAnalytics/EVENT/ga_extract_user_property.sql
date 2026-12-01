{% macro ga_extract_user_property(key, array_column='user_properties') %}
    {%- set element = "get(filter(" ~ array_column ~ ", x -> x.key = '" ~ key ~ "'),0).value" -%}
    coalesce(
        CAST({{ element }}.string_value AS STRING),
        CAST({{ element }}.int_value AS STRING),
        CAST({{ element }}.float_value AS STRING),
        CAST({{ element }}.double_value AS STRING)
    )
{% endmacro %}
