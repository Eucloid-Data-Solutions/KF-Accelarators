{# The ORC source carries a JSON `param` column; explode it to flat bronze fields. `fields` is a
   list of (json_path, alias) pairs. get_json_object is the portable Databricks extraction. #}
{% macro explode_param(param_col, fields) %}
{%- for path, alias in fields %}
get_json_object({{ param_col }}, '$.{{ path }}') as {{ alias }}{% if not loop.last %},{% endif %}
{%- endfor %}
{% endmacro %}
