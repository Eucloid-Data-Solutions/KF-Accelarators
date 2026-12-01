# Mapping template layout

## Official layer templates

The code-authoritative manifest identifies one of four packages with `template_kind`:

- `bronze`: Source fields map to Bronze fields.
- `silver`: Bronze fields map to Silver fields.
- `gold`: Silver fields map to Gold fields.
- `lite_gold`: Bronze, Silver, or Gold fields map to Lite Gold fields.

Each package uses `Header`, `Attributes`, and `Version History` sheets. The parser finds columns by
their labels. It does not use fixed positions.

`template_kind` identifies this workbook layout. For layer-template manifests, `target_layer` sets
the contract's `x-layer`. Legacy Derived inputs use the Gold workbook and target layer because the
V1 migration does not populate Silver; their dbt models are emitted under `models/gold/`.

The schema-v2 manifest relation is authoritative. The workbook can contain
`TBD_NEEDS_REVIEW` for an unknown catalog or schema. The parser keeps the semantic value blank and
adds a structured review item.

The parser preserves all target fields, source contributors, descriptions, PII, UC tags, FK
metadata, DQ rules, comments, Header content, and Version History. Each `TBD_NEEDS_REVIEW` cell adds
one review item. The parsed total must equal `metadata_review_count` in the manifest.

## Legacy and review templates

Two sheets carry the mapping. A free-text preamble floats above each grid, so locate every value by
matching a label, never by a fixed row or column index. Headers may carry trailing parenthetical
notes (for example `BronzeNullable(TRUE/FALSE)`), so match by prefix.

## Header sheet

A label row containing these three labels, with the values on the row directly below it:

- `Bronze Database Catalog Name`
- `Bronze Database Schema Name`
- `Bronze Table Name`

The target table is `<catalog>.<schema>.<table>`. If any of the three is blank, the block is
incomplete: stop.

## Current Cleansed Header sheet

Canonical mapping documents use `Source to Cleansed - Header` and
`Source to Cleansed - Attributes`. The Header has a labelled row with:

- `Cleansed Database Catalog Name`
- `Cleansed Database Schema Name`
- `Cleansed Table Name`

Read the values directly below those labels. This declared relation is authoritative. Do not derive
the target from `Source File/Table Name`, which identifies a contributor instead. Plain legacy
Cleansed workbooks can omit this block only when parsing one workbook for compatibility. A document
manifest must reject such workbooks.

In the Attributes grid, `Source File/Table Name`, `Source Field Name`, and `Transformation Logic`
describe one contributor. Group rows by `Cleansed Field Name` case-insensitively, retain the first
target field definition, and record every contributor as `x-source-contributors` on that one ODCS
property. This preserves joins and unions without duplicate target columns.

## Multi-stage current workbooks

A workbook can contain several copies of the canonical pair. The manifest identifies the pair and
its layer names for each relation:

- `Source to Cleansed - Header/Attributes`
- `Cleansed-Presented - Header/Attributes`
- `Presented-View - Header/Attributes`
- `Presented-Derived - Header/Attributes`

For each pair, replace `Source` and `Cleansed` in the rules above with its declared source and target
layers. Parse every manifest output. Do not stop after the first pair in the workbook.

Bare `struct` maps to `STRUCT`. It remains a bare type. If its comment requires review for a field
shape, preserve that review item and do not invent child fields or replace it with `STRING`.

## Attributes sheet

A label row containing these labels, then one row per bronze column:

- `Bronze Field Name` : the output column name.
- `Bronze Data Type` : the type (see `type-map.md`).
- `Source Field Name` : the source field or JSON path (the left side of a rename).
- `BronzeTransformation Logic` : per-column transform expression, carried verbatim into the brief.
- `BronzeNullable` : `TRUE` means the column is nullable.
- `Source Key` : `PK` or `CPK` marks a primary key.
- `Change Data Capture` : `Key` marks an SCD2 business key, `Compare` marks a version-hash column.

## Derivations

- `required` = the `BronzeNullable` cell is not `TRUE`.
- `primaryKey` = the `Source Key` cell contains `PK` or `CPK`.
- `unique` = the table has exactly one primary-key property. Composite members are not individually
  unique.
- Each required column adds a `columnname IS NOT NULL` invariant.
- SCD2 `keys` = every column whose `Change Data Capture` cell is `Key`.
- The materialization is always `scd2` with `valid_from=Meta_ValidFromDateTime`,
  `valid_to=Meta_ValidToDateTime`, `current_flag=Meta_IsCurrent`.
- A rename is recorded for every non-blank `Source Field Name` as `source -> bronze`.
- A transform line is recorded for every non-blank `BronzeTransformation Logic`.
