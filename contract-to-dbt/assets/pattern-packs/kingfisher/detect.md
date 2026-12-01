# Detecting a Kingfisher (Nucleus) mapping

Load this pattern pack when the input spreadsheet matches a Kingfisher Nucleus mapping. Signals, any
one is strong:

- Sheets named `Header` + `Attributes` (Bronze revision) or `Source to Cleansed - Header` +
  `Source to Cleansed - Attributes` (Cleansed revision).
- Column labels beginning `Bronze ` (Bronze revision) or `Cleansed ` (Cleansed revision), for
  example `Bronze Field Name`, `Bronze Data Type`, `Cleansed Field Name`.
- SCD2 audit columns in the grid: `Meta_ValidFromDateTime`, `Meta_ValidToDateTime`,
  `Meta_IsCurrent`, `Meta_IsDeleted`, `Meta_RecordCPKHash`, `Meta_RecordVersionHash`.
- A `Change Data Capture` column whose cells are `Key` or `Compare` (Bronze revision).

When matched:
1. Parse with the KF branch of `parse-mapping-spec` (Bronze `.ods` or Cleansed `.xlsx`).
2. Copy this pack's `macros/` into the emitted dbt project verbatim.
3. Inject `conventions.md` into the authoring step as firm rules.
4. For a Bronze (SCD2) table, author one incremental target model: stage typed cols + hashes in a CTE
   (or an ephemeral `eph_<name>` model), then call `{{ scd2() }}` in the same model to build history.

If none of the signals are present, do not load this pack. Fall through to the generic
contract-to-dbt flow.
