{% macro scd2_cdc(
    source_ref,
    source_columns,
    cdc_timestamp_col='timestamp',
    cdc_operation_type_col='operation_type',
    per_cpk_watermark=true,
    is_first_load_datetime_1900=false,
    remove_cdc_source_columns=false,
    skip_update_for_same_version_hash=true
) %}

{% if source_columns is none %}
    {{ exceptions.raise_compiler_error("source columns not loaded from " ~ model.name) }}
{% endif %}

--commented out as source_columns are now passed in from the model
{# {% set source_columns = adapter.get_columns_in_relation(source_ref) %} #}

WITH SourceData AS (
    {% if is_first_load_datetime_1900 %}
        SELECT
            cast('1900-01-01' AS timestamp) AS {{cdc_timestamp_col}},
            * FROM
        (SELECT * EXCEPT({{ cdc_timestamp_col }}) FROM {{ source_ref }})
    {% else %}
        SELECT
            *
        FROM {{ source_ref }}
    {% endif %}
),
-- take a last processed timestamp from existing table
{% if is_incremental() %}
    MaxExistingTimestamp AS (
        {% if per_cpk_watermark %}
            -- PER CPK: track max timestamp for each record separately
            SELECT
                Meta_RecordCPKHash,
                max(Meta_ValidFromDateTime) AS MaxTimestamp
            FROM {{ this }}
            GROUP BY Meta_RecordCPKHash
        {% else %}
            -- GLOBAL: single watermark for entire table
            SELECT
                CAST(NULL AS STRING) AS Meta_RecordCPKHash,
                max(Meta_ValidFromDateTime) AS MaxTimestamp
            FROM {{ this }}
        {% endif %}
    ),
{% endif %}

-- filter source data to only new records since last run
FilteredSource AS (
    SELECT s.*
    FROM SourceData s
    {% if is_incremental() %}
        {% if per_cpk_watermark %}
            LEFT JOIN MaxExistingTimestamp m
                ON s.Meta_RecordCPKHash = m.Meta_RecordCPKHash
            WHERE s.{{ cdc_timestamp_col }} > coalesce(m.MaxTimestamp, cast('1900-01-01' AS timestamp))
        {% else %}
            CROSS JOIN MaxExistingTimestamp m
            WHERE s.{{ cdc_timestamp_col }} > m.MaxTimestamp
        {% endif %}
    {% endif %}
),
-- get only current records from existing table
Current AS (
    {% if is_incremental() %}
        SELECT * FROM {{ this }} WHERE Meta_IsCurrent = true
    {% else %}
        SELECT
            {% for col in source_columns %}
                CAST(NULL AS {{ col['data_type'] }}) AS {{ col.name }},
            {% endfor %}
            CAST(NULL AS TIMESTAMP) AS Meta_ValidFromDateTime,
            CAST(NULL AS TIMESTAMP) AS Meta_ValidToDateTime,
            CAST(NULL AS BOOLEAN) AS Meta_IsCurrent,
            CAST(NULL AS BOOLEAN) AS Meta_IsDeleted,
            CAST(NULL AS TIMESTAMP) AS Meta_InsertedDateTime,
            CAST(NULL AS TIMESTAMP) AS Meta_UpdatedDateTime,
            CAST(NULL AS STRING) AS Meta_ScdId
        WHERE 1=0
    {% endif %}
),

-- Close existing records (for update/delete)
ClosedRecords AS (
    SELECT
        {% for col in source_columns %}
            {% if remove_cdc_source_columns %}
                {% if not (col.name == cdc_timestamp_col or col.name == cdc_operation_type_col) %}
                    C.{{ col['name'] }},
                {% endif %}
            {% else %}
                C.{{ col['name'] }},
            {% endif %}
        {% endfor %}
        C.Meta_ValidFromDateTime,
        S.{{ cdc_timestamp_col }} - INTERVAL 1 MICROSECOND AS Meta_ValidToDateTime,
        false AS Meta_IsCurrent,
        C.Meta_IsDeleted,
        C.Meta_InsertedDateTime,
        current_timestamp() AS Meta_UpdatedDateTime,
        C.Meta_ScdId
    FROM FilteredSource S
    INNER JOIN Current C ON S.Meta_RecordCPKHash = C.Meta_RecordCPKHash
    {% if is_incremental() %}
        WHERE
            (
                -- Delete: close active record
                S.{{ cdc_operation_type_col }} = 'X'
                AND C.Meta_IsDeleted = false
            )
            OR
            (
                -- Insert/Load on deleted record
                S.{{ cdc_operation_type_col }} IN ('I', 'L', 'A')
                AND C.Meta_IsDeleted = true
            )
            OR
            (
                -- I/A/L on active record: close when data changed
                S.{{ cdc_operation_type_col }} IN ('I', 'L', 'A')
                AND C.Meta_IsDeleted = false
            {% if skip_update_for_same_version_hash %}
                AND S.Meta_RecordVersionHash <> C.Meta_RecordVersionHash
            {% endif %}
            )
    {% endif %}
),

-- Insert new versions (no duplicate deletes)
NewRecords AS (
    SELECT
        {% for col in source_columns %}
            {% if remove_cdc_source_columns %}
                {% if not (col.name == cdc_timestamp_col or col.name == cdc_operation_type_col) %}
                    S.{{ col['name'] }},
                {% endif %}
            {% else %}
                S.{{ col['name'] }},
            {% endif %}
        {% endfor %}
        S.{{ cdc_timestamp_col }} AS Meta_ValidFromDateTime,
        CAST('9999-12-31' AS TIMESTAMP) AS Meta_ValidToDateTime,
        true AS Meta_IsCurrent,
        CASE WHEN S.{{ cdc_operation_type_col }} = 'X' THEN true ELSE false END AS Meta_IsDeleted,
        current_timestamp() AS Meta_InsertedDateTime,
        current_timestamp() AS Meta_UpdatedDateTime,
        {{ kingfisher_key(['S.Meta_RecordCPKHash', 'S.' ~ cdc_timestamp_col]) }} AS Meta_ScdId
    FROM FilteredSource S
    LEFT JOIN Current C
        ON S.Meta_RecordCPKHash = C.Meta_RecordCPKHash
    {% if is_incremental() %}
        WHERE
            (
                -- Brand-new record: no match in Current at all
                C.Meta_RecordCPKHash IS NULL
                AND S.{{ cdc_operation_type_col }} IN ('I', 'L', 'A', 'X')
            )
            OR
            (
                -- Delete: mark existing active record as deleted
                S.{{ cdc_operation_type_col }} = 'X'
                AND C.Meta_RecordCPKHash IS NOT NULL
                AND C.Meta_IsDeleted = false
            )
            OR
            (
                -- Insert/Load on deleted record: re-insert
                S.{{ cdc_operation_type_col }} IN ('I', 'L', 'A')
                AND C.Meta_IsDeleted = true
            )
            OR
            (
                -- I/A/L on active record: insert new version when data changed
                S.{{ cdc_operation_type_col }} IN ('I', 'L', 'A')
                AND C.Meta_IsDeleted = false
            {% if skip_update_for_same_version_hash %}
                AND S.Meta_RecordVersionHash <> C.Meta_RecordVersionHash
            {% endif %}
            )
    {% endif %}
)

SELECT * FROM ClosedRecords
UNION ALL
SELECT * FROM NewRecords

{% endmacro %}
