---
name: contract-to-dbt
description: Compile a portable specification pack into a runnable, contract-verified Databricks dbt project. Use for Kingfisher (Nucleus) or generic ODCS-to-dbt generation.
---

# contract-to-dbt

Conductor for the spreadsheet-to-dbt journey. The stage skills hold the detail; this one sequences
them, decides order, and passes each output to the next. It is dbt-native: verification is a real
`dbt build` (enforced contracts + tests), not a bespoke check.

See `references/pipeline.md` for the flow and the per-runtime matrix.

## Role in the pipeline

This skill is the second stage. Its input is the code-corrected specification or output manifest from
`spec-drift-detector`. Do not ask for an approved mapping, review decisions, or a second drift run.
The detector's inconsistency findings are evidence, not an approval queue.

Generate dbt from that specification. If the target directory contains a dbt project, add or update
the generated models in place. Otherwise scaffold a new dbt project there. Downstream generation
never reopens the implementation repositories.

## Run

1. **Detect the pattern pack.** Read `assets/pattern-packs/kingfisher/detect.md`. If the specification
   is a Kingfisher Nucleus mapping, load that pack: its `macros/` are copied into the project and its
   `conventions.md` becomes firm authoring rules. If not, run the generic flow with no pack.
2. **Parse the corrected specification.** Run `parse-mapping-spec` on the drift detector manifest or
   corrected workbook. This produces `contract.yaml` plus the optional `authoring-plan.json` and a
   checksummed `contract-manifest.json`.
   The parser accepts the drift detector's code-authoritative manifest and the official Bronze,
   Silver, Gold, and Lite Gold template packages. It treats the manifest relation as authoritative,
   rewrites dependencies from mapped identities to resolved physical identities, and preserves
   workbook Header, Version History, descriptions, PII, UC tags, FK metadata, DQ rules, and
   code-generation evidence as contract metadata.
   It normalises direct PII to the live `pii_level` and `pii_dtype` governed-tag values and writes
   `pii-columns.json`. `LIMITED` is indirect PII without masking tags. `TRUE` and conflicting
   classifications remain review-required.
   Every `TBD_NEEDS_REVIEW` cell becomes a structured human-review item. Confirm that the summed
   contract review count equals the manifest `metadata_review_count`. An unresolved data type stays
   `TBD_NEEDS_REVIEW` and blocks emission; never replace it with STRING.
   A manifest with `code_authoritative: true` is the normal handoff. Parse and author it without an
   accept/reject round. Preserve its inconsistency findings in the final evidence.
   If the contract carries an `x-warning` (or the brief starts with `WARNING:`), a likely mapping data
   error was detected (e.g. the Source File/Table Name disagrees with the workbook entity). Surface it
   verbatim in your report and to the user. You cannot fix the customer's data; do not convert silently.
   If `x-review-summary` is present, report its counts for every contract unit before authoring. These
   are the detector's inconsistency findings. Do not ask the user to accept or reject them; the
   corrected specification is already authoritative.
3. **Author.** Run the deterministic author planner first. It renders supported projection and union
   models and writes only unsupported residue to `agent-work.json`. The agent authors that residue in
   one batch from the self-contained packet, validates it with
   `python author-dbt-model/scripts/validate_residue.py <authoring-dir> <residue-manifest.json>`,
   then merges it with the deterministic manifest. The agent may report success only after this
   command exits zero. Resume
   only with `--residue-authored`; never accept a complete authored manifest. If a required fact is
   absent, return `insufficient_information` instead of inventing SQL. Official layer-template contracts emit
   exactly their declared columns, including `Meta_*` fields. Do not apply the legacy Cleansed rule
   that removes metadata columns. For a Kingfisher SCD2 table, author
   TWO model files: an ephemeral typed staging model with `generate_scd2_and_meta_fields` and
   `kingfisher_deduplication`, plus a final incremental `scd2()` model that references the staging
   model. Never hand-roll xxhash64 or a MERGE. There is no dbt snapshot.
   Relation-level filters, deduplication, joins, and source transforms must be consumed by the chosen
   deterministic renderer. Otherwise route the model to agent residue. Missing source or dependency
   evidence is `insufficient_information`, not agent work.
   The handoff from drift detection is the portable contract pack: ODCS `contract.yaml` plus a
   checksum-verified authoring sidecar where relational logic is required. Downstream authoring never
   reparses the Excel workbook or reads implementation code. A relational contract without an
   executable sidecar is incomplete.
4. **Lint before build.** Run
   `python verify-against-contract/scripts/author_lint.py <contract-manifest.json> <authored-manifest.json>`:
   it flags naive casts to complex types (use `from_json`), missing/extra contract columns, and
   source-ref drift, offline. Repair any findings now; these are the exact defects a live dbt build
   would reject.
5. **Emit.** `emit-dbt-project` assembles the runnable project: enforced-contract `schema.yml`, the
   DQ tests generated deterministically from the contract's DQ rules
   (`not_null`/`unique`/`relationships`/`expression_is_true`), an SCD2 model materialized as an
   incremental merge plus a one-current-per-key test, and the pack macros. You do NOT hand-write DQ
   tests; emit fills them valid-by-construction.
   Classified columns use the existing `apply_databricks_tags` post-hook. The emitted project does
   not grant schema access. Until masking is active and verified, only PII-cleared groups may receive
   access outside this workflow.
   **Always emit via `assemble_estate.py`, single model or many.** Use the checksummed authored
   manifest produced by the planner or residue merge. The authored SQL keys must match contract
   manifest node IDs exactly. **For a Kingfisher SCD2 table you author TWO files** - the
   ephemeral `eph_<name>` staging model and the `scd2()` final model - so put its path under
   `"staging": {"<node_id>": {"eph_<name>": "<eph.sql>"}}`; emit writes the staging model beside the
   final one and reads the source ref from it. Then call it ONCE:
   `python emit-dbt-project/scripts/assemble_estate.py <contract-manifest.json> <authored-manifest.json> <out_dir> [<pattern_pack_dir>]`.
   It validates the node IDs, copies pattern-pack macros, and assembles one coherent project.
   Relationship tests resolve only to models named in the
   manifest. `C2DBT_ESTATE` is deprecated and ignored for relationship tests because it supplies no
   target-column evidence. Use `assemble_estate.py` for authored models; `emit.py` is its library
   implementation.
   **Pass the pattern pack** (`<pattern_pack_dir>` arg or `C2DBT_PATTERN_PACK`) or NO macros are copied.
   **New project or add to an existing one?** emit defaults to `C2DBT_MODE=update`: it adds models
   into the target project (mirrored by layer, `models/bronze/` or `models/cleansed/`) and never
   overwrites the customer's `dbt_project.yml`/`profiles.yml`/macros. If the user pointed you at an
   existing dbt repo, emit straight into it. Only set `C2DBT_MODE=new` when they explicitly want a
   fresh, standalone project. If it is unclear, ask; default to `update`.
   **Confirm the seed source schema UP FRONT (do this before you emit, not at build time).** The
   verify build seeds empty source tables into the schema written in `sources.yml`. If you leave the
   unconfirmed placeholder `contract_verify_tmp`, the build fails late (sources seeded into a schema
   the caller can't write, or the wrong one). Ask the user which schema to seed into and set
   `C2DBT_SOURCE_SCHEMA` before emit so it is baked into `sources.yml`. The verify sandbox notebook is
   the one exception (it owns the placeholder and sets its own catalog).
   **Then resolve `meta.dq_unmapped`:** any column emit could not map (regex/range/external FK) carries
   a `meta.dq_unmapped` note - turn each into a real test (e.g. `dbt_expectations` regex) and clear it.
6. **Build + verify.** First run the seed-schema preflight and STOP if it fails:
   `python verify-against-contract/scripts/seed_sources.py --check <out_dir>` (it errors if the seed
   schema is missing or still the unconfirmed placeholder). Then run `dbt build` over the project. In
   Genie Code this needs credentials the
   sandbox does not have, so trigger the bundled `verify-against-contract/scripts/verify_notebook.py`
   as a notebook against the `/Workspace/.../kf-verify-run` workdir (see `verify-against-contract`),
   with `sample_rows=5` unless an empty-source compile check is intended. Sample replacement is allowed
   only when the source schema starts with `tmp_` or contains `_seed`, `_test`, `_demo`, or `_tmp`.
   Use an explicit disposable schema such as `kf_campaign_demo_seed`. The notebook creates
   deterministic source rows, so source casts and DQ tests run. The bundled migration-automation
   `raw_sources.yml` snapshot is used automatically. Override it with explicit `--raw-sources` files
   or the notebook's comma-separated `raw_sources` widget. Matching tables use the predicted raw columns and types; unmatched tables
   retain the all-STRING fallback. Set `sample_rows=0`
   to replace old sample tables with empty source tables in the same disposable schema. Missing
   `seed_sources.py` produces `unverified`. Any sample SQL failure produces `environment_blocked` and
   stops before dbt. The notebook removes stale dbt results, records both return codes, stops after a
   failed parse, and trusts only current fail, error, or warning results after a failed build. Negative
   values fail before the build, then read `verdict.json`. In dbt Wizard, run `dbt build` natively.
   Copy the pack's
   `verify-against-contract/scripts/verdict.py` next to the notebook so it can import it.
7. **Prose conformance (two-pass).** Run `conformance_prose.py collect` over the authored models with
   `assets/pattern-packs/kingfisher/conventions.md`. It writes `pending.json`. Judge every item in
   ONE batch against the rubric below, write `{key: {verdict, reason}}` into the cache file, then run
   `merge` to get findings. A cached `fail` is a finding; `pass`/`unsure`/pending never are.
8. **Repair.** If `dbt build` returned `divergent` or the prose merge returned any finding, feed ALL
   findings (the whole delta) back into a fresh `author` turn. Stop on all-pass, no-progress, or a
   max of 3 repair rounds.
## Prose conformance rubric (state once, judge all pending items against it)

For each pending item, decide `pass`, `fail`, or `unsure`, with a one-line reason:
- **pass**: the code obeys every convention in `conventions.md` that applies to it.
- **fail**: the code violates a convention (e.g. hand-rolled xxhash64 instead of the KF macro, a raw
  `catalog.schema.table` string instead of `ref()`/`source()`, a `*_WID` surrogate instead of a
  business key, right/full joins). **Exception:** a column name that matches the contract is NOT a
  naming violation, even if camelCase. The contract's names are authoritative; the snake_case
  convention applies only to columns the author introduced, never to re-casing contract-specified
  names.
- **unsure**: you cannot tell from the code alone. Use `unsure`, never a guessed pass.
Write one JSON object mapping each item `key` to `{verdict, reason}`, one file write, then continue.

## I/O discipline (this harness truncates large output)

- Read `pending.json` once, judge all items, write the cache once. Do not page item by item.
- The rubric is here in the skill body, not repeated per item; the work-items are compact.
- Signal completion positively: when `merge` returns no findings and `verdict.json` is `equivalent`,
  say so explicitly and write the final status into a durable workdir file. Absence of output is not
  success.

## Constrained runtimes

If the runtime cannot read a binary spreadsheet (dbt Wizard), run step 2 upstream, commit
`contract.yaml` + `constraint-brief.md` into the project, and start at step 3. See the handoff note
in `references/pipeline.md`.

## Report

End with a summary: the target table, the emitted model path, the `dbt build` verdict,
`sample_rows_per_table`, `sample_rows_requested`, `sample_rows_loaded`, any prose findings, and any
`unverified`/`environment_blocked` reasons. Requested and loaded are totals across source tables.
Never claim a pass the verify stage did not give you.
