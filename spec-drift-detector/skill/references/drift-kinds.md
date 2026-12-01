# Drift kinds

## Deterministic (always run, no judgment needed)
- `MISSING_TABLE` - the spec's table has no implementing pipeline in the repo.
- `MISSING_MODULE` (high) - a pipeline's transform module was not found under `--repo`, so its
  columns, transforms and filters cannot be read. The spec is preserved, not reconciled, and the
  run reports `MODULE_MISSING` instead of `MISSING_TABLE`. Add the module to the repo and rerun.
- `MISSING_COLUMN` - a spec column has no matching output column in the code.
- `EXTRA_COLUMN` - the code produces a column the spec does not define.
- `CASE_MISMATCH` - names match except for case (low severity, not a missing/extra pair).
- `TYPE_MISMATCH` - the spec and code types differ after canonicalisation.
- `RENAME_MISMATCH` - a rename in the spec is not reflected in the code (or vice versa).
- `FILTER_MISMATCH` - the row filter differs between spec and code.
- `KEY_DRIFT` - the key columns look different (heuristic).
- `SOURCE_MISSING` / `SOURCE_EXTRA` / `SOURCE_INLINE` - source-set drift, banner-scoped.
- `JOIN_TYPE_DRIFT` - a join's type (inner/left/etc.) differs.
- `INTEGRATED_LINEAGE` - spec-internal lineage check for dimension specs.
- `TEMPLATE_PLACEHOLDER` - a specification header cell still holds the template's instruction
  text (`<< ... >>`); the corrected specification leaves it empty until the owner fills it in.
- `MODULE_RESOLVED_BY_NAME` (low) - a transform module was found only by its file name, because the
  code was copied without its package folders; confirm it is the intended module.

Framework partition columns (`slot`, `submission`) are never flagged missing or extra;
they come from a path segment or transform argument, not `schema.columns`.

## Judged (you decide, via the pending.json handshake)
- `TRANSFORM_DRIFT` - the spec's per-column derivation and the code's PySpark
  expression are not semantically equivalent.
- `JOIN_CONDITION_DRIFT` - a spec join condition does not match any code join condition.
- `TRANSFORM_UNVERIFIED` (low) - the spec defines logic but the static parser captured no
  code expression (passthrough or unparsed). Only emitted for the endpoint/Ollama LLM paths,
  which cannot read the code. In the `--agent` path you resolve these from source instead
  (the prompt names the transform files); they become `same` or `TRANSFORM_DRIFT`.

## Verdict rubric (applied in step 2)
Semantic equivalence, not surface syntax: different spelling that computes the same
result is `same`. Be strict: answer `same` only when confident the code fully
implements the spec including edge cases. On any doubt, `different`. A false `same`
that hides real drift is worse than a false `different`.
