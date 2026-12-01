{% macro generate_raw_volume_path() %}
    {{- '/Volumes/' ~ this.database ~ '/raw/volume/raw_static_data/' -}}
{% endmacro %}
