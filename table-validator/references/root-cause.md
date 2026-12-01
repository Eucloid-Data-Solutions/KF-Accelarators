# Root-cause playbook

`root_cause.py` gathers evidence per issue from four layers and proposes ranked causes. Use this playbook
to confirm or reject them. The layers, in the order data passes through them:

```
spec (mapping .xlsx -> contract.yaml) -> generated dbt model (.sql) -> built target table
original code (.pipeline.yml + .py)   -> production table (source / reference)
drift report = spec vs original code, already compared
```

A mismatch between target and source always comes from one of: **the spec** (says something production
doesn't do), **the generated model** (doesn't do what the spec says), **the original code** (production
differs from its own spec) or **the data** (different inputs, window or seeded samples).

## Decide the layer

| Evidence | Layer at fault |
|---|---|
| Drift report already lists the column / type | Spec and production disagree - spec owner decides |
| Contract says X, model implements X, source shows Y | Spec vs production (not the model) |
| Contract says X, model implements Z | Generated model (re-author) |
| Column in production code, not in contract | Spec is missing it (drift) |
| Column in contract, not in production code | Spec adds it; production never had it |
| Target built from `kf_verify_src` / seeded rows | Data - not comparable with production volumes |
| Same code path, different counts by partition | Data / load window / `scope_filter` |

## Symptom -> causes

| Symptom | Check first | Usual causes |
|---|---|---|
| `table_exists` missing | model name, alias, `_test` suffix, schema | wrong target name |
| column MISSING / EXTRA pair with similar names | spelling | renamed (`behaviour`/`behavior`, casing) |
| column MISSING_IN_TARGET only | contract, model | spec drops it, or model drops it |
| meta columns (`Meta_*`, `Fivetran*`, `BannerId`, `S3*`) | framework | added by ingestion framework, not the transform |
| `data_type` | contract type, model CAST, yml `dataType` | spec type differs from production; model casts differently |
| `row_count` lower in target | model WHERE/QUALIFY/JOIN, seeded source | filter, inner join, dedup, seeded data, window |
| `row_count` higher in target | `.py` dropDuplicates / row_number | production de-dups, model doesn't |
| `row_hash_sum` only (counts equal) | `column_fingerprint` drill-down | one or more columns' values differ |
| hash differs, no profile difference | value_diff samples | formatting: timestamp precision/TZ, decimal scale, trimming, JSON key order |
| `null_count` higher in target | from_json, CAST, `x-source-field` | parse failures, failed casts, wrong source field, spec "empty -> NULL" |
| `null_count` lower in target | coalesce / defaults | default applied on one side only |
| `min`/`max` differ | type, timezone | TZ shift, precision, rounding, filter |
| `distinct_count` / hashed keys | xxhash64 inputs | different inputs, order, casing or null handling in the hash |
| `duplicate_keys` | de-dup logic, key definition | missing de-dup or wrong key |
| `stage_error` | error text | permissions, missing column, type not castable |

## Drill-downs (drilldown_notebook)

- `column_fingerprint::<target>` - per-column hash sums on each side; `differs` lists the columns whose
  values differ. Works in both modes. Use it first when `row_hash_sum` fails.
- `key_diff::<target>` - keys only in source / only in target (local mode, needs key columns).
- `value_diff::<target>::<column>` - up to 10 rows where the column differs for the same key (local).
- `dup_keys::<target>` - duplicated keys in the target.

## Writing the conclusion

State the cause as "X differs because Y (layer), evidence: ...; fix: ...". Group issues that share a
cause (a rename causes one MISSING and one EXTRA; a row-count gap causes the hash failure). Never present a
hypothesis as confirmed without a drift finding, a code/model/spec line, or a drill-down result behind it.
