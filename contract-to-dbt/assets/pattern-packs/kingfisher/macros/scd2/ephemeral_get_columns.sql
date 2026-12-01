{%- macro ephemeral_get_columns() -%}
    {%- if not execute -%}
        {{ return('') }}
    {%- endif -%}

    {%- set configured_columns = model.meta.get('columns') -%}
    {%- if not configured_columns -%}
        {{ exceptions.raise_compiler_error("Config for model '" ~ model.name ~ "' must define a 'columns' list before calling get_columns().") }}
    {%- endif -%}

    {%- set source_columns = [] -%}
    {%- for column in configured_columns -%}
        {%- if not column is mapping -%}
            {{ exceptions.raise_compiler_error("Each column entry for model '" ~ model.name ~ "' must be a mapping with at least 'name' and 'data_type'. Problematic entry: " ~ column) }}
        {%- endif -%}

        {%- set column_name = column.get('name') -%}
        {%- set column_type = column.get('data_type') -%}

        {%- if column_name is none -%}
            {{ exceptions.raise_compiler_error("Column entry without 'name' detected in config for model '" ~ model.name ~ "'.") }}
        {%- endif -%}

        {%- if column_type is none -%}
            {{ exceptions.raise_compiler_error("Column '" ~ column_name ~ "' in model '" ~ model.name ~ "' must define 'data_type'.") }}
        {%- endif -%}

        {%- if column_name.startswith('Meta_') -%}
            {%- if column_name in ['Meta_SlotDateTime', 'Meta_RecordCPKHash', 'Meta_RecordVersionHash', 'Meta_BannerCatalog', 'Meta_RecordOrigin', 'Meta_ScdIdBronze', 'Meta_DataProviderKey', 'Meta_SourceUpdatedDateTime', 'Meta_SourceSlotId'] -%}
                {%- do source_columns.append({'name': column_name, 'data_type': column_type}) -%}
            {%- endif -%}
        {%- else -%}
            {%- do source_columns.append({'name': column_name, 'data_type': column_type}) -%}
        {%- endif -%}
    {%- endfor -%}

    {%- if source_columns | length == 0 -%}
        {{ exceptions.raise_compiler_error("After filtering meta fields no columns remained for model '" ~ model.name ~ "'.") }}
    {%- endif -%}
    {{ return(source_columns) }}
{%- endmacro -%}
