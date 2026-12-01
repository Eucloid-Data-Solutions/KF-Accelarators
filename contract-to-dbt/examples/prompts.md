# Example prompts

Prompts you can paste into a runtime that has the skills installed (Claude Code, Databricks Genie
Code, or dbt Wizard). The `contract-to-dbt` orchestrator picks up the rest. Replace the paths,
schema, and profile with your own.

Two things the orchestrator will ask for if you do not state them, so state them up front:

- **Target project**: a path to an existing dbt repo (adds into it) or "a new project" (scaffolds one).
- **Seed source schema**: the Unity Catalog schema the verify build seeds empty source tables into.
  If you skip it, emit uses a placeholder and the build fails late. Set it early (see the env knobs).
  Sample replacement accepts names starting with `tmp_` or containing `_seed`, `_test`, `_demo`, or
  `_tmp`.

## Regenerate approved mappings and create contracts

```text
Use the installed spec-drift-detector and contract-to-dbt skills.
Approved mapping: /path/to/spec-code-mapping.json
Original specifications: /path/to/source-specs
Repository bindings: ingestion=/repos/Ingestion and security=/repos/Security
Target dbt project: /repos/customer_lakehouse
Seed schema: mapping_demo_seed

Regenerate every official layer workbook from live code. Treat live code as authoritative. Pass the
schema-v2 output manifest directly to contract-to-dbt. Create every ODCS contract and retain all
metadata review items. Do not ask for accept/reject decisions on code-derived facts.
```

## Legacy: establish a mapping through review

```
Use the installed spec-drift-detector and contract-to-dbt skills.
Mapping directory: /path/to/mappings
Implementation repositories: /repos/ingestion and /repos/security
Target dbt project: /repos/customer_lakehouse
Seed schema: mapping_demo_seed

Compare the mappings with both repositories. Create the layer-template proposals and native review
notebook, then stop for review. After I supply decisions, use reviewed.outputs.json for contract and
dbt generation. If I say "Proceed as supplied", keep every unresolved item in the final review
summary and continue.
```

## Convert a mapping into an existing dbt project

```
Convert this Kingfisher bronze mapping into a dbt model and add it into our existing dbt project.
Mapping: /path/to/kf-bronze-orders.ods
Existing project: /repos/customer_lakehouse
Seed the verify sources into the schema `kf_bronze_seed`.
Do not disturb our hand-written models or config.
```

## Scaffold a fresh, standalone project

```
Convert this mapping into a brand-new standalone dbt project at /tmp/orders_dbt.
Mapping: /path/to/kf-bronze-orders.ods
Seed schema: kf_bronze_seed.
```

For a code-authoritative schema-v2 manifest, use the first prompt. It does not require a review decision
round.

## Convert a cleansed (batch) mapping

```
Convert this Kingfisher cleansed mapping to a dbt model and add it to /repos/customer_lakehouse.
Mapping: /path/to/kf-cleansed-customers.xlsx
It is a typed, renamed projection (no SCD2, no history).
```

## Convert several mappings into one project (estate run)

```
Convert all the mappings in /path/to/mappings/ into our dbt project at /repos/customer_lakehouse.
Follow every declared Source, Cleansed, Presented, View, and Derived transition. Integrated logic is
part of its declared target model unless the mapping declares a real integrated relation. Author each
model, then assemble them in one pass so names de-dup and source refs stay consistent.
Seed schema: kf_bronze_seed.
```

## Recreate dbt from final multi-stage specifications

```
Use the installed contract-to-dbt skill with /path/to/final-specs.outputs.json.
Read every manifest output, including outputs that point to different sheet pairs in the same
workbook. Generate the complete dependency chain and fail if any declared relation is omitted.
Target project: /repos/customer_lakehouse
Seed schema: kf_bronze_seed.
```

## Re-convert a mapping after the spreadsheet changed

```
The orders mapping was updated. Re-run the conversion into /repos/customer_lakehouse.
Mapping: /path/to/kf-bronze-orders.ods
Update the existing model in place, do not create a second copy.
```

## Build and verify on a warehouse

```
Emit the project, then run dbt build with the Databricks profile that I select and give me the verdict.
Confirm the seed source schema before building.
```

## Parse only (upstream handoff for dbt Wizard)

dbt Wizard is dbt-scoped and may not read a binary spreadsheet. Run the parser once elsewhere, commit
the outputs, then let dbt Wizard start from the contract.

```
Parse this mapping and write contract.yaml + constraint-brief.md so I can commit them into the dbt project.
Mapping: /path/to/kf-bronze-orders.ods
```

## Env knobs (set before emit)

| Variable | Purpose |
|---|---|
| `C2DBT_MODE` | `update` (default) adds into an existing project; `new` rewrites the scaffolding. |
| `C2DBT_SOURCE_SCHEMA` | The confirmed seed source schema baked into `sources.yml`. Set it early. |
| `C2DBT_PATTERN_PACK` | Path to the pattern pack whose macros are copied in (or pass it as an arg). |
| `C2DBT_ESTATE` | Deprecated and ignored. Use the contract manifest for relationship targets. |

## Preflight before a build

```
python verify-against-contract/scripts/seed_sources.py --check <project_dir>
```

Errors if the seed source schema is missing or still the unconfirmed placeholder, so you catch it
before the build rather than after.
