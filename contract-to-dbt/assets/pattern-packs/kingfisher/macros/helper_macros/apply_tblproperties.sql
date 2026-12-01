{# NOTE: Renamed to avoid shadowing dbt-databricks built-in apply_tblproperties(relation, tblproperties) #}
{% macro apply_tblproperties_local(properties_dict) %}
    ALTER TABLE {{ this }}
    SET TBLPROPERTIES(
        {% for k, v in properties_dict.items() %}
          {{ k }} = {{ v | tojson }}{% if not loop.last %}, {% endif %}
        {% endfor %}
    );
{% endmacro %}
