-- macros/get_slot_variable.sql
{%- macro get_slot_variable() -%}

    {%- set slot_date = var('slot_date', none) -%}
    {%- if slot_date is none or slot_date | string | trim in ['', 'None', '0001-01-01T00:00:00Z'] -%}
        current_date()
    {%- else -%}
        '{{ slot_date }}'
    {%- endif -%}
{%- endmacro -%}
