# PII Tag Propagation Plan

## Goal

Preserve approved column classifications from source mappings through drift review, contract
generation, dbt output, and Unity Catalog governed tags. Keep PII and non-PII columns in the same
schema. Let the centrally managed ABAC policy mask tagged columns.

## Phase 1: Classification contract

Define one canonical classification record and the review states used by both skills.

- Preserve the workbook PII value, explicit Unity Catalog tags, and cell provenance separately.
- Port the live `build_pii_abac_tags`, `normalize_dtype`, and `normalize_govern_tag` behaviour into
  one shared classification helper. Its output must be byte-identical to the live generator:
  `pii_level` is the lowercased spec value with spaces replaced by underscores, and `pii_dtype` is
  `<pii_level>_<normalised datatype>` unless a recognised UC govern tag overrides it. For example,
  `Level 2` and `STRING` produce `level_2` and `level_2_string`; `email` overrides the second value
  to `level_2_email`; phone, fax, telephone, and mobile tags map to `level_2_fax_phone`.
- Preserve every explicit `Column Level UC Tags` value. Only the live `normalize_govern_tag` mapping
  may override `pii_dtype`; do not reinterpret other tags.
- Use four states: `classified`, `non_personal`, `indirect`, and `needs_review`. Blank,
  `Non Personal`, and `nan` produce no PII tags. `LIMITED` produces no PII tags, does
  not block deployment, and records `classification: indirect` in provenance. `TRUE`,
  `TBD_NEEDS_REVIEW`, and conflicting contributor classifications are blocking `needs_review`.
- Do not add `pii_level` or `pii_dtype` to a non-personal column.
- Keep unknown classifications visible during dbt authoring, but block production governance
  deployment while any output column remains `needs_review`.
- Record masking function names, exempt service principals, and target policy scope as deployment
  inputs. The skills must not create account-level governed tags or central policies.

## Phase 2: Drift-detector preservation

Carry classification evidence into proposed, reviewed, and code-authoritative workbooks without
guessing how transformed columns inherit PII.

- Retain PII and Unity Catalog tags through every mapping parser and layer enrichment step.
- In code-authoritative mode, inherit classification only for an exact output-column match with one
  unambiguous original field. New columns, renamed columns, multi-source outputs, and transformed
  outputs become `needs_review` until the downstream propagation rule is agreed.
- Emit the original classification and tag values into proposed and reviewed rows. Template rows
  never contribute classifications or `Meta_` columns.
- Add per-column classification provenance to the schema-v2 manifest and a fidelity check that fails
  when a classified source column becomes blank or changes value without a recorded review decision.
- Update final workbook validation to accept the current template vocabulary (`Non Personal` and
  `Level 1` through `Level 4`) as well as approved legacy values during transition.
- Keep the existing review path for accepted overrides. A reviewer can classify a derived output,
  but an agent cannot mark it non-personal merely because no matching source field was found.

## Phase 3: Contract and dbt propagation

Convert workbook classifications into contract metadata and deployable Unity Catalog tag statements.

- Add an `x-classification` property per contract column. Keep `x-mapping-metadata` for compatibility,
  but stop making downstream code decode security meaning from a free-form metadata object.
- Preserve the exact governed tag map in `schema.yml` metadata for audit evidence.
- Generate the existing `apply_databricks_tags` dbt post-hook with the approved table and column tag
  dictionaries. Do not create a second tagging macro or raw SQL path.
- Fix `apply_databricks_tags` so it reconciles each supplied column instead of skipping all work when
  any tag already exists on the table. This allows new PII columns and corrected classifications to
  land on an existing relation.
- Generate `UNSET TAGS` only for keys this tool owns and only when the contract explicitly records
  `non_personal` or a reviewed removal. Never remove an unknown customer-managed tag.
- Require the dbt execution identity to have `APPLY TAG`. The account team retains ownership of
  governed-tag creation, Jerry's masking functions, ABAC policies, and exemption groups.
- Keep ABAC policy SQL outside each generated project. One catalog or schema policy should match
  governed column tags with `has_tag()` or `has_tag_value()` and call the approved masking UDF.
- The current emitter produces no `grants` or permission configuration. Preserve that behaviour.
  Until a domain mask policy is live and verified, do not grant the old non-PII audience access to
  the consolidated schema. If grant generation is added later, allow only PII-cleared groups during
  this interval and add a regression test for the restriction.
- Tag and mask underlying tables. Verify that the masked result is preserved through consolidated
  views. Do not depend on ABAC on views, which is Beta, needs Runtime 19 or above, and loses tags when
  dbt runs `CREATE OR REPLACE VIEW`.
- Add a production preflight requiring serverless compute or Runtime 16.4 or above for ABAC-secured
  tables. If that requirement is not met, stop before claiming masking is active.

## Phase 4: Schema consolidation

Build only the V1 PII object, publish it under the plain V2 schema name, and retire the V1 non-PII
copy.

- Add an approved relation rewrite map from each V1 PII object to the plain V2 schema relation and
  from each retired non-PII object to that same consumer target. Do not act on a suffix alone.
- Apply the rewrite before relation identity, dependency, and node-ID generation in both skills.
- Use only the PII version as conversion input. Keep the non-PII version as reconciliation and
  consumer-repoint evidence, never as a second model or a source of output columns.
- Ensure manifests retain the original relation names as provenance while contracts and dbt models
  use only the retained schema.
- Add corpus checks that no obsolete schema survives in outputs, dependencies, source declarations,
  or generated file paths.

## Phase 5: Verification and rollout

Test classification fidelity at every handoff and verify masking as both privileged and ordinary users.

1. Add unit tests for parser preservation, code-authoritative inheritance, review overrides, and
   conflicting derived-column classifications.
2. Add a two-repository end-to-end fixture that starts with tagged and non-personal columns, runs
   proposed and reviewed manifests, emits dbt, and checks the generated tag SQL.
3. Rebuild the drift-detector skill bundle and confirm the bundled scripts match repository sources.
4. Ask Eoin to select a Databricks profile. In that non-production workspace, run the generated
   project and query the catalog's `information_schema.column_tags` for exact column tag assignments.
   First confirm that the account-level governed tags allow the exact live Kingfisher values. A
   workspace with a different `pii_level` value set will reject the post-hook even when the macro is
   correct.
5. Query representative tables as an exempt principal and an ordinary principal. Confirm original
   values for the exempt identity and masked values for the ordinary identity.
6. Rebuild a consolidated view and confirm masking still comes from the tagged base table. Test one
   unresolved derived column and confirm production governance deployment stops.
7. Roll out by domain after the tag taxonomy, Jerry's masking functions, service-principal
   exemptions, and downstream propagation rule are approved.

## Decisions still required

- Whether direct renames and lossless casts inherit PII automatically.
- How classifications combine for multi-source and derived expressions.
- The approved relation rewrite list from PII and retired non-PII objects to plain V2 schemas.
- The level assigned to each legacy `TRUE` column.
