{% macro kingfisher_key(columns, include_meta_key=false, return_minus_one=true) %}
    {%- set default_meta_column = "Meta_DataProviderKey" -%}
    {%- set default_null_value = "" -%}

    {% if columns is none %}
        {{ exceptions.raise_compiler_error("unique_key not set in snapshot config for " ~ model.name) }}
    {% endif %}

    {% if columns is string %}
        {% set columns = [columns] %}
    {% endif %}

    {%- if include_meta_key and default_meta_column not in columns -%}
        {%- set columns = [default_meta_column] + columns -%}
    {%- endif -%}

    {%- set cols_expr = [] -%}

    {%- for col in columns -%}

        {%- do cols_expr.append(
           "coalesce(lower(trim(cast(" ~ col ~ " as " ~ dbt.type_string() ~ "))), '" ~ default_null_value  ~"')"
        ) -%}
        {%- if not loop.last -%}
            {%- do cols_expr.append("'-'") -%}
        {%- endif -%}

    {%- endfor -%}

    {%- if return_minus_one -%}
        {%- set null_checks = [] -%}
        {%- for col in columns -%}
            {%- if col != default_meta_column -%}
                {%- do null_checks.append("nullif(trim(cast(" ~ col ~ " as " ~ dbt.type_string() ~ ")), '') is null") -%}
            {%- endif -%}
        {%- endfor -%}
        CASE WHEN {{ null_checks | join(' AND ') }}
        THEN cast(-1 as {{ dbt.type_string() }})
        ELSE md5({{ dbt.concat(cols_expr) }})
        END
    {%- else -%}
        md5({{ dbt.concat(cols_expr) }})
    {%- endif -%}
{% endmacro %}
