{% macro apply_row_tracking() %}
    ALTER TABLE {{ this }}
    SET TBLPROPERTIES ('delta.enableRowTracking' = 'true');
{% endmacro %}
