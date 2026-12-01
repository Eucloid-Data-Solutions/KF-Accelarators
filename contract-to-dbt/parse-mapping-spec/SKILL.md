---
name: parse-mapping-spec
description: Parse a mapping spreadsheet or code-authoritative manifest into ODCS data contracts and constraint briefs. Supports official Bronze, Silver, Gold, and Lite Gold templates.
---

# parse-mapping-spec

Turn a bronze-layer mapping spreadsheet into two artifacts the rest of the pipeline consumes:

- `contract.yaml` : an Open Data Contract Standard (ODCS v3.1.0) document. One object is the target
  `catalog.schema.table`, one property per column, object-level `quality` SQL checks for each
  NOT NULL invariant, and an `x-materialization` custom property carrying the SCD2 mode, business
  keys, and the temporal columns.
- `constraint-brief.md` : the prose the authoring stage writes against. The target table, the fixed
  bronze conventions, the source-to-bronze rename map, and per-column transform logic verbatim.

For a generic mapping-document run, parse `document.outputs.json` rather than an individual
workbook. `parse_document_manifest(manifest_path, out_dir)` reads every listed current-format
transition, writes one relation directory containing `contract.yaml` and `constraint-brief.md`, and
writes `contract-manifest.json` for the downstream dbt stage.

For a code-authoritative run, pass `code-authoritative-specs.outputs.json` directly. In layer-template
manifests, `template_kind` selects the official workbook parser. The manifest's `target_layer` sets
`x-layer` and therefore the dbt model directory. The manifest's resolved relation wins
over an unresolved workbook namespace. Mapped relation identities remain as provenance.

Manifests may point to workbooks created before template metadata was removed at generation time.
During manifest parsing, the parser ignores a `Meta_` row whose Comments cell says
`Inherited from approved layer template`. It keeps metadata rows declared by the source specification
or live code. Plain workbook parsing keeps every declared row because it has no manifest provenance.

The official template parser preserves:

- every declared output column, exact type, nullability, key role, transform, and DQ rule;
- descriptions, PII, UC tags, FK metadata, sample values, length, precision, comments, and source metadata;
- the Header and Version History content in `x-workbook-metadata`;
- source contributors, dependencies, external sources, relation logic, selected implementation,
  code-fidelity evidence, and per-column generation provenance;
- every `TBD_NEEDS_REVIEW` cell as a structured contract review item.

Each property also carries `x-classification`. Direct PII uses the live Kingfisher values:
`pii_level=level_<n>` and `pii_dtype=level_<n>_<normalised type>`, with recognised govern tags such
as `email` and `phone` applying the same overrides as the live generator. `LIMITED` is indirect PII:
it emits no masking tags and does not block. Legacy `TRUE`, conflicting contributors, and unresolved
values require review and block dbt emission. Manifest mode writes `pii-columns.json` for the data
designers alongside `contract-manifest.json`.

Code-authoritative manifests may include checksum-verified `sql-prefix-v1` or
`relational-plan-v1` authoring plans. Copy those sidecars into the portable contract pack so
downstream dbt generation never reparses Excel or needs the implementation repository. Raw
implementation source is not a compiler input. A missing executable plan makes the specification
incomplete.

Every new portable entry may declare its origin. Design entries use
`{"mode": "design", "approved_by": "<identity>"}` and cannot carry implementation source as
authoring evidence. Migration entries use `{"mode": "migration"}` and require SHA-256 records for
the approved implementation files. The parser preserves this object in the contract manifest.
Legacy manifests without origin metadata remain readable.

When a document manifest includes a checksum-verified `authoring_plan`, copy it into the relation's
contract directory as `authoring-plan.json`. The emitted contract manifest uses relative paths so the
contract pack remains portable and can be authored without access to the implementation repository.

An unresolved target type is preserved as `TBD_NEEDS_REVIEW`. Parsing succeeds so the complete
review set is visible, but dbt emission stops until that type is resolved.

## Path A: a Python runtime is available (Claude Code, Genie Code, dbt Wizard CLI)

Run the bundled parser:

```
python scripts/parse.py <spreadsheet> <out_dir>
```

For a new designer-authored ODCS contract, package it directly. The plan is optional when the
contract itself contains all executable mapping facts:

```
python scripts/parse.py contract.yaml <out_dir> --approved-by <identity> \
  [--authoring-plan authoring-plan.json]
```

If the read engine or pandas is missing:

```
pip install pandas==2.2.3 odfpy==1.4.1 openpyxl==3.1.5 pyyaml==6.0.3 sqlglot==30.11.0
```

The parser fails loud on a spreadsheet that is not the expected template (missing `Header` or
`Attributes` sheet, missing labelled columns) and on an unknown data type. That is correct. Do not
paper over it with an empty contract, surface the error and ask.

Current-format Cleansed workbooks declare their target relation in the Header. The Header catalog,
schema, and table are authoritative, not `Source File/Table Name`. The parser stores them in
`x-relation`, uses the declared table as the ODCS schema name, sets `x-layer` to the target layer, and emits
`x-materialization.mode: view`. A workbook without that Header target still parses in plain-workbook
compatibility mode with an `x-warning`; document-manifest mode rejects it.

Multi-stage workbooks declare the selected sheet pair in each manifest output. Parse every output,
even when several outputs point to the same workbook. Supported pairs include `Source to Cleansed`,
`Cleansed-Presented`, `Presented-View`, and `Presented-Derived`. Their source and target layer names
replace the `Source` and `Cleansed` prefixes in the same canonical grid. Manifest dependencies retain
the model order for dbt assembly.

Several source rows may map to the same target field. The parser groups their target names
case-insensitively into one ODCS property and stores every source relation, source field, and
transform in that property's `x-source-contributors`. It never chooses one union input and drops
the others. Manifest dependencies become `x-dependencies` and stay in `contract-manifest.json`.

## Path B: no Python runtime (a constrained agent)

Read the two sheets yourself and hand-build the same `contract.yaml`. Follow:

- `references/template-layout.md` : where each value lives and how to derive `required`,
  `primaryKey`, and the SCD2 keys.
- `references/type-map.md` : the bronze-vocabulary to Spark type mapping.
- `references/odcs-shape.md` : the exact `contract.yaml` shape, with a filled example.

Anchor on the label row, never a fixed row number: a preamble floats above each grid. An unlisted
data type is a hard stop, ask rather than guess.

## Honesty

Never fabricate a column, a type, or a key. If the sheet is not the expected template, say so and
stop. An empty or wrong contract that flows downstream is worse than a clear failure here.

## Handoff

`contract.yaml` and `constraint-brief.md` feed `author-dbt-model`.

For cleansed mappings, recognised `PROPOSAL:`, `HUMAN REVIEW REQUIRED:`, `ACCEPTED:`, `REJECTED:`,
and `DEFERRED:` comments are carried to each affected property as `x-review`. The last recognised
marker on a row is effective. A JSON payload is preserved as the original `note` and exposes its
`kind`, `column`, `current`, and `proposed` fields. Invalid JSON stays a plain note. The contract has
`x-review-items` and `x-review-summary`; a review row without a cleansed field appears there but does
not create a schema property. A later decision marker inherits structured fields from the earlier
pending marker when its own payload is plain or partial. These comments do not change mapped values.

For batch mappings, mark every `PK` or `CPK` property with `primaryKey: true`. Add `unique: true` only
when the table has one primary-key property. Composite-key uniqueness is emitted later as one model
test.
