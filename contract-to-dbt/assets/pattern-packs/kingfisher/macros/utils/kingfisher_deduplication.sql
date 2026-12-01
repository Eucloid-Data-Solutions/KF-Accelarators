{#
This macro deduplicates rows in a table based on specified partition (partition and order) columns.

Parameters:
- table_name (str): The name of the table from which to select and deduplicate rows.
- partition_cols (list): A list of column names to partition the data by.
- order_by_cols (dict, optional): A dictionary where keys are column names and values are sort directions ('asc' or 'desc').
  If not provided or empty, uses simple ROW_NUMBER() without ordering.
- sql_condition (str, optional): Additional WHERE clause applied before QUALIFY to pre-filter rows.

Usage:
Use this macro in dbt models to remove duplicate rows from a table based on specified partition or (partition and order) criteria.

Examples:
1. With order by clause:
WITH
deduplicated_sales AS (
    {{ kingfisher_deduplication('fact_sale_item', ['col1', 'col2'], {'updated_at': 'desc'}) }}
)

2. Without order by clause:
WITH
deduplicated_users AS (
    {{ kingfisher_deduplication('dim_users', ['user_id']) }}
)

3. With additional SQL condition:
WITH
active_latest AS (
    {{ kingfisher_deduplication(
        'fact_sale_item',
        ['store_id', 'sku_id'],
        {'updated_at': 'desc'},
        "Meta_IsCurrent and not Meta_IsDeleted"
    ) }}
)
#}
{% macro kingfisher_deduplication(table_name, partition_cols, order_by_cols=none, sql_condition=none) %}
    {%- set partition_by = partition_cols | join(", ") -%}

    {%- if order_by_cols is none -%}
        {%- set order_by_sql = 1 -%}
    {% else -%}
        {%- set order_by_cols_new = [] -%}

        {%- for column_name, sort_by in order_by_cols.items() -%}
            {%- if sort_by == "asc" -%}
                {%- do order_by_cols_new.append(column_name ~ " ASC NULLS LAST") -%}
            {%- elif sort_by == "desc" -%}
                {%- do order_by_cols_new.append(column_name ~ " DESC NULLS LAST") -%}
            {%- else -%}
                {%- do exceptions.raise_compiler_error(
                    "You have used a bad argument: "
                    ~ sort_by
                    ~ ". You can choose only 'asc' or 'desc'"
                ) -%}
            {%- endif -%}
        {%- endfor -%}

        {%- set order_by_sql = order_by_cols_new | join(", ") -%}
    {%- endif -%}

    select *
    from {{ table_name }}
    {% if sql_condition is not none %}
    where {{ sql_condition }}
    {% endif %}
    qualify
        row_number() over (partition by {{ partition_by }} order by {{ order_by_sql }})
        = 1
{% endmacro %}
