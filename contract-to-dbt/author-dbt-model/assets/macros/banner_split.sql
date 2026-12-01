{# Bronze rows are split by banner into per-banner catalogs. This returns the banner catalog
   identifier for a row; adapt the source column if the estate names it differently. #}
{% macro banner_catalog(banner_col='Meta_BannerCatalog') %}
{{ banner_col }}
{% endmacro %}
