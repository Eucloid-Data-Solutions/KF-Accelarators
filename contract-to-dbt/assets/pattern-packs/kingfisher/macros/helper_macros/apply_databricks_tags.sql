{% macro apply_databricks_tags(table_tags, column_tags_dict={}, column_tags_to_unset={}) %}
  {%- if table_tags is mapping and table_tags -%}
    {%- set tags_list = [] -%}
    {%- for key, value in table_tags.items() -%}
      {%- do tags_list.append("'" ~ key ~ "' = '" ~ value ~ "'") -%}
    {%- endfor -%}
    {%- set table_tag_query -%}
      ALTER TABLE {{ this }}
      SET TAGS ({{ tags_list | join(', ') }})
    {%- endset -%}
    {%- do run_query(table_tag_query) -%}
  {%- endif -%}

  {#- SET TAGS is idempotent and updates corrected values, so apply every supplied column. -#}
  {%- if column_tags_dict is mapping -%}
    {%- for column, col_tags in column_tags_dict.items() -%}
      {%- set col_tags_list = [] -%}
      {%- if col_tags is mapping -%}
        {%- for key, value in col_tags.items() -%}
          {%- do col_tags_list.append("'" ~ key ~ "' = '" ~ value ~ "'") -%}
        {%- endfor -%}
      {%- elif col_tags is iterable and col_tags is not string -%}
        {%- for tag in col_tags -%}
          {%- if tag is mapping -%}
            {%- for key, value in tag.items() -%}
              {%- do col_tags_list.append("'" ~ key ~ "' = '" ~ value ~ "'") -%}
            {%- endfor -%}
          {%- elif tag is string -%}
            {%- do col_tags_list.append("'" ~ tag ~ "' = ''") -%}
          {%- endif -%}
        {%- endfor -%}
      {%- endif -%}

      {%- if col_tags_list -%}
        {%- set col_tag_query -%}
          ALTER TABLE {{ this }}
          ALTER COLUMN {{ column }}
          SET TAGS ({{ col_tags_list | join(', ') }})
        {%- endset -%}
        {%- do run_query(col_tag_query) -%}
      {%- endif -%}
    {%- endfor -%}
  {%- endif -%}

  {%- if column_tags_to_unset is mapping -%}
    {%- for column, tag_keys in column_tags_to_unset.items() -%}
      {%- if tag_keys is iterable and tag_keys is not string and tag_keys -%}
        {%- set quoted_keys = [] -%}
        {%- for key in tag_keys -%}
          {%- do quoted_keys.append("'" ~ key ~ "'") -%}
        {%- endfor -%}
        {%- set unset_query -%}
          ALTER TABLE {{ this }}
          ALTER COLUMN {{ column }}
          UNSET TAGS ({{ quoted_keys | join(', ') }})
        {%- endset -%}
        {%- do run_query(unset_query) -%}
      {%- endif -%}
    {%- endfor -%}
  {%- endif -%}
{% endmacro %}
