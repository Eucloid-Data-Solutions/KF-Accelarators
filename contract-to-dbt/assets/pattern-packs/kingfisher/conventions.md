# Kingfisher dbt conventions

Firm conventions the authored dbt must follow for a Kingfisher (Nucleus) conversion. These call the
macros bundled in this pack (`macros/`) so the output matches the customer's production dbt repo
rather than hand-rolled equivalents. Apply them as hard rules, not suggestions.

## Layout and contracts
- Medallion layout: raw to bronze to silver to gold on the catalogs `raw_core`, `bronze_core`,
  `silver_core`, `gold_core`. Let `generate_schema_name` / `generate_database_name` set the target
  namespace; do not hardcode it.
- Enforce data contracts on Nucleus models: `+contract: {enforced: true}` and
  `+on_schema_change: fail`.

## Naming
- snake_case for tables, CTEs, and columns.
- Booleans prefixed `is_` / `has_`. Timestamps `<event>_at` in UTC. Dates `<event>_date`.
- Business keys, never `*_WID` surrogate columns carried through from the source.

## SQL style
- Trailing commas, four-space indent, lowercase keywords, explicit `AS` on aliases.
- Explicit `INNER JOIN` (never right or full joins). Qualify columns when joining two or more tables.

## References
- Reference models, seeds, and snapshots via `{{ ref() }}` and sources via `{{ source() }}`. Never a
  raw `catalog.schema.table` string.

## Keys, audit columns, SCD2
- Surrogate keys via `{{ kingfisher_key([cols], include_meta_key=true) }}` (md5 with a -1 null
  sentinel).
- Meta_ audit and hash columns via `{{ generate_scd2_and_meta_fields() }}` (produces
  `Meta_RecordCPKHash` and `Meta_RecordVersionHash` as md5 STRINGs, plus `Meta_BannerCatalog` and
  `Meta_DataProviderKey`). Do not hand-roll the hashes and do not use `xxhash64`.
- Deduplicate source rows with
  `{{ kingfisher_deduplication('<cte>', [<cpk cols>], {'Meta_SlotDateTime': 'desc'}) }}`.
- SCD2 history via the `{{ scd2(...) }}` / `{{ scd2_cdc(...) }}` macros called INSIDE the target
  model, over a staged CTE (or an ephemeral `eph_<name>` model). Author the one incremental target
  model and call the macro; do not hand-roll a MERGE. The macro owns `Meta_ValidFromDateTime`,
  `Meta_ValidToDateTime`, `Meta_IsCurrent`, `Meta_IsDeleted` (and `Meta_InsertedDateTime`,
  `Meta_UpdatedDateTime`, `Meta_ScdId`). There is no dbt snapshot.
- `__END_AT` (or the valid-to column) is null for the current record.

## House rules carried from the source estate
- Drop `DW${INSTANCE}_` wrappers, `BEGIN`/`END TRANSACTION`, `COLLECT STATISTICS`, `SET QUERY_BAND`.
- Keep business rules verbatim; convert mechanics, not meaning.
