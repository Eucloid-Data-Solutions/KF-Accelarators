{% macro ga_extract_event_param(key) %}
    {{ return(ga_extract_user_property(key, 'event_params')) }}
{% endmacro %}
