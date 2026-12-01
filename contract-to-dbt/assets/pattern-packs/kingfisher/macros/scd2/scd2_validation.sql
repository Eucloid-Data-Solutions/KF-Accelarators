{% macro scd2_validation(ephemeral_name,
            raw_table) %}

{% set identifier = ephemeral_name.identifier %}
{% if identifier.startswith('eph_') %}
    {% set table_tgt = identifier.replace('eph_', '', 1) %}
{% endif %}

{% set target_table = adapter.get_relation(
        database=ephemeral_name.database,
        schema=ephemeral_name.schema,
        identifier=table_tgt
    ) %}

{% if target_table is not none %}
    {% set query_max_tgt %}
        SELECT
            cast(max(Meta_SlotDateTime) as timestamp) AS MaxTimestamp,
            cast('{{ var("slot_date") }}' as timestamp) AS SlotCurrent
        FROM {{ target_table }}
    {% endset %}

        {% set results_max_tgt = run_query(query_max_tgt) %}
        {% if execute and flags.WHICH in ['run', 'build','test'] and  var("slot_date")  !='0001-01-01T00:00:00Z' %}
            {% set max_ts = results_max_tgt.columns[0].values()[0] %}
            {% set slot_current = results_max_tgt.columns[1].values()[0] %}

            {% if max_ts is not none and slot_current is not none %}
                {% if max_ts > slot_current %}
                    {{ exceptions.raise_compiler_error(
                        "Validation failed: max timestamp in table (" ~ max_ts ~ ") >=  processed slot_date (" ~ slot_current ~ ").Executing past-dated slots is not allowed."
                    ) }}
                {% endif %}
                {% set query_src %}
                        SELECT DISTINCT
                            cast(Meta_SlotDateTime as timestamp) AS raw_slot_date_time

                        FROM {{ raw_table }}
                        ORDER BY raw_slot_date_time
                {% endset %}

                {% set results_src = run_query(query_src) %}
                {% set raw_slots = results_src.columns[0].values()| list | sort %}
                {% set index_max_dt = raw_slots.index(max_ts) if max_ts in raw_slots else none %}
                {% set index_slot_dt = raw_slots.index(slot_current) if slot_current in raw_slots else none %}
                {%if index_slot_dt is none %}
                    {{ exceptions.raise_compiler_error(
                        "Validation failed: Processed slot_date (" ~ slot_current ~ ") is not avaialble in source raw table. Please check  (" ~ raw_table ~ ") for available slots"
                    ) }}
                {% elif (index_slot_dt - index_max_dt) >1 %}
                        {% set exp_slot = raw_slots[index_max_dt + 1] %}
                        {{ exceptions.raise_compiler_error(
                        "Validation failed: max timestamp in table (" ~ max_ts ~ ") , the next slot expected is (" ~ exp_slot ~ "). Processed slot_date: " ~ slot_current ~ ". Please check  (" ~ raw_table ~ ") for slot_date order"
                    ) }}
                {% endif %}

            {% endif %}

        {% endif %}
{% endif %}
{% endmacro %}
