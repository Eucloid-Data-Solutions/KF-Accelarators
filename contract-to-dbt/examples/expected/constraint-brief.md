Target table: bronze_demo.sales.orders_v1

Fixed Kingfisher bronze-layer conventions - author TWO files: an EPHEMERAL eph_<name> staging model
and the final <name> model whose body is a single scd2() call. scd2() emits its own WITH clause, so
source_ref MUST be ref('eph_<name>'), never an in-model CTE. NO dbt snapshot; NO hand-rolled MERGE.

eph_<name>.sql (ephemeral staging):
- Header: `{{ config(materialized='ephemeral', meta={'scd2_record_cpk_hash': [<CDC Key columns>],
  'scd2_record_version_hash': [<CDC Compare columns>], 'banner_catalog': '<catalog>',
  'data_provider_key': '<key>'}) }}`. The meta lives HERE - it is where generate_scd2_and_meta_fields
  runs and reads it. (See the 'SCD2 config meta' values below.)
- DEDUP FIRST, over the RAW source columns, BEFORE typing. kingfisher_deduplication returns a whole
  SELECT (`select ... qualify row_number()=1`), so use it as a CTE BODY:
  `dedup as ( {{ kingfisher_deduplication('src', [<raw source fields for the CPK>],
  {'<raw slot/event ts col>': 'desc'}) }} )`. Use the mapping's real timestamp column - do NOT invent
  Meta_SlotDateTime if the source has none.
- Then a `typed` CTE (cast/rename per the mapping; explode the ORC JSON `param` with explode_param;
  empty-string -> NULL with empty_to_null), then `select *, {{ generate_scd2_and_meta_fields() }}`
  (emits Meta_DataProviderKey, Meta_BannerCatalog, Meta_RecordCPKHash, Meta_RecordVersionHash as md5
  hashes via kingfisher_key). Do NOT hand-roll the hashes.

<name>.sql (final SCD2 model) - body is ONE call, no config() (emit's schema.yml owns materialization
+ the enforced contract, keyed on Meta_ScdId):
  `{{ scd2(source_ref=ref('eph_<name>'),
  source_columns=[{'name':..,'data_type':..}, ...],
  load_type='incremental', date_marker='<typed ts column, e.g. order_ts>') }}`.
- source_columns = the eph_ model's OUTPUT columns ONLY = business columns + the four
  generate_scd2_and_meta_fields columns. Do NOT list the history columns (Meta_ValidFrom/To/IsCurrent/
  IsDeleted/Inserted/Updated/ScdId) - scd2() GENERATES and appends those.
- The final output (source_columns + scd2()'s seven history columns) must equal the contract's full
  column list. In the emit manifest: final model under `sql`, staging under
  `staging: {"eph_<name>": <path>}`.

SCD2 config meta (for generate_scd2_and_meta_fields):
  banner_catalog: NEEDS KINGFISHER INPUT (set in config meta)
  data_provider_key: NEEDS KINGFISHER INPUT (set in config meta)

SCD2 CDC Key columns (scd2_record_cpk_hash):
  order_id
  order_ts

SCD2 CDC Compare columns (scd2_record_version_hash):
  customer_id
  amount
  status

Column renames (source field -> bronze field):
  id -> order_id
  cust.id -> customer_id
  ts -> order_ts
  amt -> amount
  status -> status

Per-column transformation logic (apply verbatim where given):
  order_ts: timestamp_millis(EventDateTime)
  status: empty string -> NULL