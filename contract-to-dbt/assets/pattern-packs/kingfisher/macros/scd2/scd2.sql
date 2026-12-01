{% macro scd2(
    source_ref,
    source_columns,
    load_type,
    date_marker,
    is_first_load_datetime_1900=false
) %}

{% if source_columns is none %}
    {{ exceptions.raise_compiler_error("source columns not loaded from " ~ model.name) }}
{% endif %}

{% if load_type not in ['incremental', 'full', 'pseudo'] %}
    {{ exceptions.raise_compiler_error("Invalid load_type. Use 'incremental', 'full', or 'pseudo'.") }}
{% elif load_type == 'incremental' and not date_marker %}
    {{ exceptions.raise_compiler_error("For 'incremental' load_type, 'date_marker' timestamp column must be specified.") }}
{% elif load_type == 'full' and date_marker %}
    {{ exceptions.raise_compiler_error("For 'full' load_type, 'date_marker' is ignored.") }}
{% elif load_type == 'pseudo' and date_marker %}
    {{ exceptions.raise_compiler_error("For 'pseudo' load_type, 'date_marker' is ignored. Please remove it.") }}
{% endif %}

{#-
    If 'slot_date' not in --vars, fall back to current_date().
    It prevents a silent empty load using the default value
    from dbt_project.yml ('0001-01-01T00:00:00Z')
-#}
{%- set slot_date = var('slot_date', none) -%}
{%- if slot_date is none or slot_date | string | trim in ['', 'None', '0001-01-01T00:00:00Z'] -%}
    {%- set slot_date_sql = 'current_date()' -%}
{%- else -%}
    {%- set slot_date_sql = "'" ~ slot_date ~ "'" -%}
{%- endif -%}

{% if is_first_load_datetime_1900 or load_type == 'pseudo' %}
    {% set initial_valid_from_date_time = "to_timestamp('1900-01-01')" %}
{% elif not is_first_load_datetime_1900 and load_type =="incremental" %}
    {% set initial_valid_from_date_time = 'to_timestamp(E.S_' ~ date_marker ~ ')' %}
{% elif not is_first_load_datetime_1900 and load_type == "full" %}
    {% set initial_valid_from_date_time = "to_timestamp(" ~ slot_date_sql ~ ")" %}
{% else %}
    {{ exceptions.raise_compiler_error("Invalid combination of 'initial_load' and 'load_type' parameters.") }}
{% endif %}

{% set date_marker_ts_sql_delete = "to_timestamp(" ~ slot_date_sql ~ ")" %}

{% if load_type == 'full' %}
    {% set date_marker_ts_sql = "to_timestamp(" ~ slot_date_sql ~ ")" %}
{% elif load_type == 'incremental' %}
    {% set date_marker_ts_sql = 'to_timestamp(E.S_' ~ date_marker ~ ')' %}
{% elif load_type == 'pseudo' %}
    {% set date_marker_ts_sql = "to_timestamp('9999-12-31')" %}
{% else %}
    {{ exceptions.raise_compiler_error("Invalid load_type '" ~ load_type ~ "'. Must be 'full', 'incremental', or 'pseudo'.") }}
{% endif %}

{% set scd_ts_case_sql = '(CASE WHEN E.is_new THEN ' ~ initial_valid_from_date_time ~ ' ELSE ' ~ date_marker_ts_sql ~ ' END)' %}

{% if load_type == 'pseudo' %}
SELECT
    {% for col in source_columns %}
        {{ col['name'] }},
    {% endfor %}
    to_timestamp('1900-01-01') AS Meta_ValidFromDateTime,
    to_timestamp('9999-12-31') AS Meta_ValidToDateTime,
    CAST(TRUE AS BOOLEAN) AS Meta_IsCurrent,
    CAST(FALSE AS BOOLEAN) AS Meta_IsDeleted,
    current_timestamp() AS Meta_InsertedDateTime,
    current_timestamp() AS Meta_UpdatedDateTime,
    CAST(NULL AS STRING) AS Meta_ScdId
FROM {{ source_ref }}
{% else %}
WITH SourceData AS (
    SELECT
        *
    FROM {{ source_ref }}
),
{% if load_type == 'full' %}
    SourceDataCount AS (
        SELECT
            CASE
                WHEN NOT _is_rows THEN raise_error('[EMPTY SLOT FOR FULL_LOAD]. You can not procced empty slot it because all of your scd2 records became marked as Meta_IsDeleted')
                ELSE TRUE
            END AS is_rows_in_source
        FROM (
            SELECT CAST(COUNT(*) as INTEGER) > 0 AS _is_rows
            FROM SourceData
        )
),
{% endif %}
-- take a last processed timestamp from existing table SCD2
MaxExistingTimestamp AS (
    {% if is_incremental() %}
        {% if load_type == 'full' %}
            -- FULL: GLOBAL watermark - single watermark for entire table
            SELECT
                max(Meta_SlotDateTime) AS MaxTimestamp
            FROM {{ this }} WHERE Meta_IsCurrent
        {% else %}
            select 1
        {% endif %}
    {% else %}
        SELECT
            cast('1900-01-01' AS timestamp) AS MaxTimestamp
    {% endif %}
),
CurrentSCD2 AS (
    {% if is_incremental() %}
        {% if load_type == 'incremental' %}
            SELECT * FROM {{ this }} WHERE Meta_IsCurrent
        {% elif load_type == 'full' %}
            SELECT * EXCEPT(is_rows_in_source) FROM {{ this }} current
            CROSS JOIN SourceDataCount source
            WHERE source.is_rows_in_source
            AND current.Meta_IsCurrent
        {% endif %}
    {% else %}
        SELECT
            {% for col in source_columns %}
                CAST(NULL AS {{ col['data_type'] }}) AS {{ col['name'] }},
            {% endfor %}
            to_timestamp(NULL) AS Meta_ValidFromDateTime,
            to_timestamp(NULL) AS Meta_ValidToDateTime,
            CAST(NULL AS BOOLEAN) AS Meta_IsCurrent,
            CAST(NULL AS BOOLEAN) AS Meta_IsDeleted,
            to_timestamp(NULL) AS Meta_InsertedDateTime,
            to_timestamp(NULL) AS Meta_UpdatedDateTime,
            CAST(NULL AS STRING) AS Meta_ScdId
        WHERE 1=0
    {% endif %}
),
Events AS (
    SELECT
        {% for col in source_columns %}
            S.{{ col['name'] }} AS S_{{ col['name'] }},
            C.{{ col['name'] }} AS C_{{ col['name'] }},
        {% endfor %}
        C.Meta_ValidFromDateTime AS C_Meta_ValidFromDateTime,
        C.Meta_IsDeleted AS C_Meta_IsDeleted,
        C.Meta_InsertedDateTime AS C_Meta_InsertedDateTime,
        C.Meta_UpdatedDateTime AS C_Meta_UpdatedDateTime,
        C.Meta_ScdId AS C_Meta_ScdId,
        (C.Meta_RecordCPKHash IS NULL) AS is_new,
        (S.Meta_RecordCPKHash IS NULL AND C.Meta_RecordCPKHash IS NOT NULL AND NOT C.Meta_IsDeleted) AS is_deleted,
        (S.Meta_RecordCPKHash IS NOT NULL AND C.Meta_RecordCPKHash IS NOT NULL AND C.Meta_IsDeleted) AS is_reactivated,
        (
          C.Meta_RecordCPKHash IS NOT NULL AND NOT C.Meta_IsDeleted AND
                    S.Meta_RecordVersionHash != C.Meta_RecordVersionHash
        ) AS is_changed
    FROM SourceData S
    FULL OUTER JOIN CurrentSCD2 C ON S.Meta_RecordCPKHash = C.Meta_RecordCPKHash
    {% if is_incremental() %}
        {% if load_type == 'full' %}
            -- TODO: Refactor to not use CROSS JOIN after FULL OUTER JOIN
            CROSS JOIN MaxExistingTimestamp m
            WHERE date_format({{ slot_date_sql }}, "yyyy-MM-dd'T'hh:mm:ss'Z'") >= m.MaxTimestamp
        {% elif load_type == 'incremental' %}
            WHERE to_timestamp(S.{{ date_marker }}) > coalesce(to_timestamp(C.{{ date_marker }}), cast('1900-01-01' AS timestamp))
        {% endif %}
    {% endif %}
),
ClosedRecords AS (
    SELECT
        {% for col in source_columns %}
            E.C_{{ col['name'] }} AS {{ col['name'] }},
        {% endfor %}
        E.C_Meta_ValidFromDateTime AS Meta_ValidFromDateTime,
        CASE
            WHEN E.is_deleted THEN {{ date_marker_ts_sql_delete }} - INTERVAL 1 MICROSECOND
            ELSE {{ date_marker_ts_sql }} - INTERVAL 1 MICROSECOND
        END AS Meta_ValidToDateTime,
        false AS Meta_IsCurrent,
        E.C_Meta_IsDeleted AS Meta_IsDeleted,
        E.C_Meta_InsertedDateTime AS Meta_InsertedDateTime,
        current_timestamp() AS Meta_UpdatedDateTime,
        E.C_Meta_ScdId AS Meta_ScdId
    FROM Events E
    WHERE E.is_changed
        {% if load_type == 'full' %}
        OR E.is_deleted
        OR E.is_reactivated
        {% endif %}
),
NewRecords AS (
    SELECT
        {% for col in source_columns %}
            E.S_{{ col['name'] }} AS {{ col['name'] }},
        {% endfor %}
        {{scd_ts_case_sql}} AS Meta_ValidFromDateTime,
        to_timestamp('9999-12-31') AS Meta_ValidToDateTime,
        true AS Meta_IsCurrent,
        false AS Meta_IsDeleted,
        current_timestamp() AS Meta_InsertedDateTime,
        current_timestamp() AS Meta_UpdatedDateTime,
        {{ kingfisher_key(['E.S_Meta_RecordCPKHash', scd_ts_case_sql]) }} AS Meta_ScdId
    FROM Events E
    WHERE E.is_new OR E.is_changed
        {% if load_type == 'full' %}
        OR E.is_reactivated
        {% endif %}

    {% if load_type == 'full' %}
    UNION ALL
    SELECT
        {% for col in source_columns %}
            E.C_{{ col['name'] }} AS {{ col['name'] }},
        {% endfor %}
        {{ date_marker_ts_sql_delete }} AS Meta_ValidFromDateTime,
        to_timestamp('9999-12-31') AS Meta_ValidToDateTime,
        true AS Meta_IsCurrent,
        true AS Meta_IsDeleted,
        current_timestamp() AS Meta_InsertedDateTime,
        current_timestamp() AS Meta_UpdatedDateTime,
        {{ kingfisher_key(['E.C_Meta_RecordCPKHash', date_marker_ts_sql_delete]) }} AS Meta_ScdId
    FROM Events E
    WHERE E.is_deleted
    {% endif %}
)
SELECT * FROM ClosedRecords
UNION ALL
SELECT * FROM NewRecords
{% endif %}
{% endmacro %}
