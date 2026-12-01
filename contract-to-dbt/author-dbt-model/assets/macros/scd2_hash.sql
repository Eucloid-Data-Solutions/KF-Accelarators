{% macro scd2_hash(columns) %}
xxhash64(
  {%- for c in columns %}
  coalesce(cast({{ c }} as string), ''){% if not loop.last %},{% endif %}
  {%- endfor %}
)
{% endmacro %}
