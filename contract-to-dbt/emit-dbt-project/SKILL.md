---
name: emit-dbt-project
description: Assemble a runnable Databricks dbt project (project/profiles/models/schema/sources/macros plus contract.yaml) from an authored model and its contract. Use after author-dbt-model.
---

# emit-dbt-project

Assemble the runnable dbt project. This stage only writes files, no reasoning about SQL.

## Inputs

- `contract-manifest.json` from `parse-mapping-spec`, with a contract path for every `node_id`.
- An authored-SQL manifest: `{"authored_sql": {"node_id": "path"}, "staging": {"node_id":
  {"stage_name": "path"}}}`. Its authored SQL keys must match the contract manifest exactly.
- The macros the authored SQL calls (from `author-dbt-model`).
- The connection details: `catalog`, `schema`, `host`, `http_path`, and a `project_name`.
- The target `out_dir`, and whether it is a brand-new project or an existing one to add to.

## Update an existing project vs scaffold a new one

`emit.py` runs in one of two modes, set by the `C2DBT_MODE` env var. **Default is `update`.**

- **`update` (default): add to whatever is already in `out_dir`.** It never overwrites the
  customer's `dbt_project.yml` or `profiles.yml` (written only if absent), merges `packages.yml`
  (keeps their packages, ensures `dbt_utils` is pinned), never clobbers a macro the project already
  ships, and merges the model's source into an existing `raw` source rather than defining a rival
  one. Re-converting the same table updates that model in place, it does not spray `_2`/`_3` copies.
  Running it against an empty dir just scaffolds a fresh project, so `update` is always safe.
- **`new`: rewrite the scaffolding** (`dbt_project.yml`/`profiles.yml`/`packages.yml`) from the
  templates. Use only when the caller explicitly wants a clean regeneration.

**Ask the user which one** if it is not obvious from the request (e.g. they gave you a path to an
existing dbt repo => `update`; "spin me up a fresh project" => `new`). Default to `update`.

## Emission rules

Run the public wrapper once:

```text
python emit-dbt-project/scripts/assemble_estate.py \
  <contract-manifest.json> <authored-manifest.json> <out_dir> [pattern_pack_dir]
```

It rejects missing or unknown node IDs before writing the project.

Fill the templates in `assets/templates/` and write:

1. `dbt_project.yml` and `profiles.yml` from the templates (update mode: only if absent; an existing
   project keeps its own config and profile name). The token stays
   `{{ env_var('DBT_DATABRICKS_TOKEN') }}`, never a real secret on disk.
2. `models/<layer>/<schema>__<table>.sql` : the authored model verbatim. Models mirror the source layer:
   `scd2` => `models/bronze/`, `batch` => `models/cleansed/` (or the contract's explicit `x-layer`).
   For a KF SCD2 table the manifest unit's `staging` map (e.g. `eph_<name>`) is written beside it as a
   plain model (no enforced contract); the source ref is read from that staging model. The final SCD2
   model is materialized as an incremental merge keyed on `Meta_ScdId` (no dbt snapshot). The generic
   transform macros (`empty_to_null`, `explode_param`, `scd2_hash`, ...) are always copied in.
3. `models/<layer>/schema.yml` : list only the columns the contract actually carries. Never fabricate
   column docs. Preserve contract descriptions and `x-mapping-metadata` in dbt column metadata;
   preserve `x-workbook-metadata` in model metadata. A model with no documented columns is listed by
   name only. Preserve `x-classification` and emit the existing `apply_databricks_tags` post-hook for
   approved column tags. The macro applies every supplied column on every run, so new or corrected
   tags are not skipped merely because another tag already exists, and explicit non-personal or
   indirect classifications remove tool-owned PII tags. Apply tags to tables and incremental models,
   not views; views inherit masking from their tagged base tables. Do not emit `grants`; access to a
   consolidated schema remains restricted until its ABAC policy is live and verified. If a table has several
   `primaryKey` properties, suppress member-level `unique` tests even when an input property already
   says `unique: true`; emit one `dbt_utils.unique_combination_of_columns` model test.
4. `models/<layer>/sources.yml` : one entry per distinct actual `{{ source('raw', 'table') }}` leaf
   reference. Internal declared dependencies must use `ref('<schema>__<table>')`; they never create
   raw source entries. Set
   `C2DBT_SOURCE_SCHEMA` before emit to bake the confirmed seed schema in; otherwise it defaults to
   the disposable placeholder `contract_verify_tmp`, which `seed_sources.py --check` still rejects
   until the user confirms the schema. Sample replacement accepts only schemas that start with `tmp_`
   or contain `_seed`, `_test`, `_demo`, or `_tmp`.
5. `macros/<name>.sql` : write every macro the model calls, using the bundled macro source (update
   mode leaves a macro the project already has untouched). Install the bundled generic namespace
   macros; do not copy same-named pattern-pack macros.
6. `contract.yaml` : copy into the project root for governance and `datacontract` CLI interop.
   `contract-manifest.json` records each relation, node ID, dependencies, and unresolved reviews.

Emission stops when any property type is `TBD_NEEDS_REVIEW`. A runnable enforced contract cannot
guess that type.

The contract's `x-relation` controls the published dbt alias, schema, and database exactly. Its
node ID is internal and schema-qualified. Equal full relation identities coalesce. A conflicting
contract or an internal node collision stops emission; the emitter never appends `_2`.

## Verify the project is well-formed

Run `dbt parse` in the emitted project. Fix any parse error before handing off. If a warehouse is
available, `dbt build` then hand off to `verify-against-contract`.
