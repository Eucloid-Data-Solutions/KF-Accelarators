---
name: author-dbt-model
description: Author a Databricks dbt model from an ODCS data contract and constraint brief, following the fixed bronze SCD2 pattern and reusing the bundled macros. Use after parse-mapping-spec.
---

# author-dbt-model

Author the dbt model that satisfies the contract. You are the author: this is your reasoning, not a
call to some other engine.

## Inputs

- `contract.yaml` : the target table, columns, invariants, and `x-materialization` (SCD2 keys and
  temporal columns).
- `constraint-brief.md` : the fixed bronze conventions, the rename map, and per-column transforms.

## Deterministic first

Run `python author-dbt-model/scripts/plan.py <contract-manifest.json> <workdir>/authoring` before
authoring SQL yourself. It renders exact projections, casts, constants, dependency projections, and
ordinal union branches without an LLM. Unsupported models are listed in `agent-work.json`; author
every listed model. The packet has a two-turn budget, a stable input fingerprint, and local copies
of each residue contract plus its declared dependency contracts and briefs. Deterministic models
unrelated to the residue remain fingerprinted but are not copied into the agent context.
The packet brief is intentionally compact because the adjacent contract carries the exact executable
facts; the complete original brief remains checksummed in the portable pack and planner fingerprint.
The budget is an orchestration limit, not a value the agent can prove about itself. The Genie/Codex
runner must enforce it from observed turns and usage; standalone residue metadata is advisory only.

A contract manifest may carry a checksum-verified `authoring_plan` sidecar. Drift detection writes
this sidecar while it can inspect approved implementation code; contract parsing copies it into the
portable contract pack. `sql-prefix-v1` preserves exact approved SQL. `relational-plan-v1` carries a
JSON plan of declared inputs and ordered `filter`, `project`, and `join` stages with structured
expressions. The planner reads only the contract pack and renders the final typed projection itself.
Never reopen an implementation repository or reparse the original Excel workbook during
contract-to-dbt generation.
The contract manifest may mark each entry as `design` or `migration`. A design entry requires a
designer identity in `approved_by`; its pack checksum binds that approval to the contract and plan.
A migration entry requires checksummed implementation provenance, and every implementation hash
used by its plan must match an approved record in the contract. Both modes use this same compiler.
Raw ADF, PySpark, SQL, or repository files are not valid authoring inputs. If the contract and
relational sidecar do not contain enough executable facts, return `insufficient_information`.

Write the residue as the normal authored manifest, containing exactly the node IDs in
`agent-work.json`. Add `agent` metadata with the packet fingerprint and `status: success`. The
merge rejects mismatched work and verifies deterministic
SQL checksums before copying agent output:

`python author-dbt-model/scripts/plan.py <contract-manifest.json> <workdir>/authoring --residue-authored <residue-manifest.json>`

Before reporting `status: success`, run the packet-only validator and require exit zero:

`python author-dbt-model/scripts/validate_residue.py <authoring-dir> <residue-manifest.json>`

The validator independently parses SQL, checks exact columns and types, and checks every declared
`ref()` and `source()`. Never use `NATURAL JOIN` or invent a broad join to consume declared inputs.
Translate each join predicate and join type from the supplied authoring evidence. If exact
translation does not fit the two-turn budget, return `insufficient_information` with the validator
findings. An agent-authored `status: success` is not accepted without validator success.

Use the returned `authored-manifest.merged.json` for lint and emission. If `agent-work.json` has no
models, use the generated `authored-manifest.json` directly.

## How to author

1. Read the contract and the brief. Branch on `x-materialization.mode`:
   - `scd2` (bronze): follow `references/bronze-pattern.md`. Author TWO model files: an ephemeral
     typed staging model with `generate_scd2_and_meta_fields`, and a final incremental model that
     calls `{{ scd2(...) }}` over `ref('eph_<name>')`. History is in the final model.
   - `batch` (cleansed / non-SCD2): follow `references/cleansed-pattern.md` (typed, renamed
     projection, no history, no Meta_ columns).
   - `view` or `table` from an official layer template: emit exactly the contract columns, including
     declared `Meta_*` fields. Use `x-layer`, `x-dependencies`, `x-external-sources`, and
     `x-relation-logic`. The old Cleansed no-metadata rule does not apply to this path.
2. Use `references/transform-cheatsheet.md` to turn the brief's transform phrasings into Databricks
   SQL. Apply every verbatim transform in the brief exactly as written.
   For a contract with `x-dependencies`, read `references/relational-patterns.md`. Each declared
   dependency must appear as its exact `ref()` node ID. For every `x-external-sources` entry, use
   `source('raw', source_name)` from the entry's mapping. No other executable `source()` call is
   allowed.
3. **Naming precedence.** The contract's column names are authoritative (the customer's declared
   target). Emit them exactly, even camelCase, and never re-case a contract-specified name to
   snake_case. The snake_case convention applies only to columns you introduce. A contract-specified
   name is not a naming-convention violation.
4. Reuse before you reinvent: call the macros the BRIEF names, never inline their logic and never
   hand-roll `xxhash64`. With the Kingfisher pack active the brief names `{{ generate_scd2_and_meta_fields() }}`,
   `{{ kingfisher_key([...]) }}`, and `{{ kingfisher_deduplication(...) }}`. The generic pack names
   `{{ scd2_hash([...]) }}`, `{{ empty_to_null(col) }}`, `{{ explode_param('param', [...]) }}`.
5. Every required column in the contract must appear in the model output with the right type.
6. **Output EXACTLY the contract's columns** - same names, same count. An enforced contract fails the
   build on any missing, extra, or misnamed column. Author from the contract's column list, not freehand.
7. **Complex types need parsing, not casting.** For a `map`/`array`/`struct` column use
   `from_json(<col>, '<type>')` (see `references/transform-cheatsheet.md`), never `cast(... as map<...>)` -
   Databricks rejects the cast.
8. **Use the declared graph.** A source leaf reads each declared `x-external-sources` entry with
   its exact `source('raw', source_name)` mapping. A model with `x-dependencies` reads every declared
   internal relation with its required `ref()`.
   Do not invent a raw source for an internal relation.
   If the contract contains `x-relation-logic`, follow it for source CTEs, pre-source transforms,
   aliases, joins, join conditions, and filters. Treat those entries as authored mapping logic and
   do not guess a different source or join when an entry is present.

Before handing off, run:

`python verify-against-contract/scripts/author_lint.py <contract-manifest.json> <authored-manifest.json>`

It flags
complex-cast, missing/extra columns, source-ref drift, missing dependency refs, invented raw
sources, and **type drift** (a `cast(... as bigint)` where the contract wants `int`) offline so you can repair before the build. Fix each cast to the
contract's exact `physicalType`; do not widen (`int`->`bigint`) or the enforced contract fails.

## Columns flagged `x-needs-derivation` (no source, no rule)

The parser flags columns the mapping declares but gives no source field and no derivation for (KF's
`submission`, `Meta_DataProviderKey` - the note is "ask Designer"). Inspect the complete packet for
another explicit derivation. If none exists, do not invent a value or emit executable SQL. Return
`status: insufficient_information` with a `missing_facts` entry naming the required derivation.

## Data-quality tests: you do NOT hand-write them

`emit-dbt-project` generates the DQ tests (`not_null`, `unique`, `relationships`, `expression_is_true`)
into `schema.yml` deterministically from the contract's DQ rules - valid by construction. Do not
author those tests yourself. Your only DQ job: for any column that carries a `meta.dq_unmapped: [...]`
note (a rule emit could not map - a regex, a range, an external FK), add the right test (e.g. a
`dbt_expectations.expect_column_values_to_match_regex` for an email rule) and delete the note. Leave
the deterministic tests untouched.

## Output

Emit the model SQL keyed by the contract's node ID (`<schema>__<table>`) and the list of macros it
references (by file name from `assets/macros/`). Hand both to `emit-dbt-project`. Do not write
project files here, that is the emit stage.

For a Kingfisher SCD2 table you produce TWO files: the ephemeral `eph_<name>` staging model (typed
cols + `generate_scd2_and_meta_fields`, reads `source('raw', ...)`) and the final model whose body is
`{{ scd2(source_ref=ref('eph_<name>'), source_columns=[...], load_type='incremental',
date_marker='<ts>') }}`. In the emit manifest, put the final model under `sql` and the staging model
under `staging: {"eph_<name>": <path>}`. Do NOT set `materialized` in either file - emit's schema.yml
makes the final model an incremental merge (keyed on `Meta_ScdId`) and owns the enforced contract.
