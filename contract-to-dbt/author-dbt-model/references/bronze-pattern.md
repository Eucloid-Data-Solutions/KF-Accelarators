# Fixed bronze-layer pattern

A bronze SCD2 table is **TWO model files**: an **ephemeral** `eph_<name>` staging model and the final
`<name>` model whose body is a single `{{ scd2(...) }}` call. History comes from that macro, not from
a dbt snapshot and not hand-computed.

**Why two files, not one:** `scd2()` emits its own `WITH SourceData AS (SELECT * FROM {{ source_ref }})`,
so `source_ref` must be a real relation (`ref('eph_<name>')`), NOT an in-model CTE. dbt inlines the
ephemeral model as a CTE, so it stays a single built table.

## eph_<name>.sql (ephemeral staging)

- `{{ config(materialized='ephemeral', meta={...}) }}` - the meta lives HERE (this is where
  `generate_scd2_and_meta_fields` runs and reads it), never on the final model.
- **Dedup FIRST, over the RAW source columns**, before typing. `kingfisher_deduplication` returns a
  whole `SELECT ... qualify row_number()=1`, so use it as a CTE **body**. Partition on the raw source
  fields that map to the CPK Key columns; order by the raw slot/event timestamp (the mapping's own -
  do NOT invent `Meta_SlotDateTime` if the source has no such column).
- Then type/rename, and finally `select *, {{ generate_scd2_and_meta_fields() }}` (emits
  `Meta_DataProviderKey`, `Meta_BannerCatalog`, `Meta_RecordCPKHash`, `Meta_RecordVersionHash`).
- The source is ORC with a JSON `param` column: explode with `{{ explode_param('param', [...]) }}`.
  Convert empty strings to NULL with `{{ empty_to_null(col) }}`. Never hand-roll `xxhash64`.

```sql
{{ config(materialized='ephemeral', meta={
    'scd2_record_cpk_hash': ['order_id', 'order_ts'],
    'scd2_record_version_hash': ['customer_id', 'amount', 'status'],
    'banner_catalog': '{{ banner from the mapping }}',
    'data_provider_key': '{{ provider key from the mapping }}',
}) }}

with src as (
    select * from {{ source('raw', 'orders_src') }}
),
dedup as (
    -- raw source column names; order by the mapping's real slot/event ts column
    {{ kingfisher_deduplication('src', ['id', 'EventDateTime'], {'EventDateTime': 'desc'}) }}
),
typed as (
    select
        cast(id as bigint)                              as order_id,
        cast(get_json_object(cust, '$.id') as bigint)   as customer_id,
        timestamp_millis(cast(EventDateTime as bigint)) as order_ts,
        cast(amt as double)                             as amount,
        {{ empty_to_null('status') }}                   as status
    from dedup
)
select *, {{ generate_scd2_and_meta_fields() }}
from typed
```

## <name>.sql (final SCD2 model)

- Body is a single `{{ scd2(...) }}` call over `ref('eph_<name>')`. Do NOT set `materialized` here:
  emit's `schema.yml` makes it an incremental merge keyed on `Meta_ScdId` and owns the enforced
  contract.
- **`source_columns` = the eph_ model's OUTPUT columns only** = business columns + the four
  `generate_scd2_and_meta_fields` columns. Do NOT include the history columns
  (`Meta_ValidFrom/To/IsCurrent/IsDeleted/Inserted/Updated/ScdId`) - `scd2()` GENERATES those and
  appends them. `date_marker` is the typed timestamp column (e.g. `order_ts`).

```sql
{{ scd2(
    source_ref=ref('eph_orders'),
    source_columns=[
        {'name': 'order_id',    'data_type': 'bigint'},
        {'name': 'customer_id', 'data_type': 'bigint'},
        {'name': 'order_ts',    'data_type': 'timestamp'},
        {'name': 'amount',      'data_type': 'double'},
        {'name': 'status',      'data_type': 'string'},
        {'name': 'Meta_DataProviderKey',   'data_type': 'string'},
        {'name': 'Meta_BannerCatalog',     'data_type': 'string'},
        {'name': 'Meta_RecordCPKHash',     'data_type': 'string'},
        {'name': 'Meta_RecordVersionHash', 'data_type': 'string'}
    ],
    load_type='incremental',
    date_marker='order_ts'
) }}
```

The final model's output (source_columns + the seven `scd2()` history columns) must equal the
contract's full column list. In the emit manifest: final model under `sql`, staging under
`staging: {"eph_<name>": <path>}`.
