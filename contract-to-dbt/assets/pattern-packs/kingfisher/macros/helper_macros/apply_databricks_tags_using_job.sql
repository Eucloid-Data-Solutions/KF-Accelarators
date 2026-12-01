{% macro apply_databricks_tags_using_job(table, tag, set=true, column='') %}

  {% set remove_tags_query %}
    ALTER TABLE {{ table }}
    {% if column %}
    ALTER COLUMN {{ column }}
    {% endif %}
    {% if set %}
    SET TAGS ({% if tag is mapping %}'{{ tag.keys() | first }}' = '{{ tag.values() | first }}'{% else %}'{{ tag }}'{% endif %});
    {% else %}
    UNSET TAGS ('{{ tag }}');
    {% endif %}
  {% endset %}
  {% do run_query(remove_tags_query) %}

{% endmacro %}
