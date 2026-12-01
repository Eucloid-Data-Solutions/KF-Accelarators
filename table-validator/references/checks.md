# Checks, statuses and verdict

Every check runs the same generated SQL on both sides; only the table name differs. Column types are
taken from the **source** (the reference). Content checks use the columns present on both sides.

| Group | Check | What it compares | Severity |
|---|---|---|---|
| inventory | `mapping_completeness` | every table in `scope_databases` (source side) has a pair in the config | Critical |
| inventory | `table_exists` | both tables exist | Critical |
| schema | `column_presence` | each column exists on both sides (case-insensitive) | Critical |
| schema | `data_type` | same type; pairs in `allowed_type_changes` (default `int -> bigint`) are WARN | Critical |
| volume | `row_count` | rows per partition (`partition_col`) or whole table | Critical |
| volume | `total_row_count` | sum over partitions (only with `partition_col`) | Critical |
| fingerprint | `row_hash_sum` | order-independent sum of `xxhash64` over every common column, per segment | Critical |
| key_integrity | `duplicate_keys` | number of key values appearing more than once | Critical |
| key_integrity | `null_keys` | rows with any key column NULL | Critical |
| profile | `null_count` | NULLs per column | Major |
| profile | `min` / `max` | numeric, decimal, date, timestamp columns | Major |
| profile | `sum` | integer/decimal exact; float/double with tolerance (WARN within 1e-9 relative / 1e-6 absolute) | Major |
| profile | `distinct_count` | exact distinct values for `distinct_cols` (default: key columns) | Major |
| execution | `stage_error` | a stage's query failed; later stages still run | Critical |

Hash inputs: complex types via `to_json`, binary via `base64`, everything else `CAST AS STRING`;
NULL becomes `<NULL>` so `(NULL,'x')` and `('x',NULL)` hash differently. Both sessions run in UTC.

## Statuses

`PASS` · `WARN` (accepted difference) · `FAIL` · `MISSING_IN_TARGET` · `EXTRA_IN_TARGET` · `ERROR`.
In `azure` mode the display labels are Azure / GCP; the JSON keys are always `source_*` / `target_*`.

## Verdict

Three verdicts per table: **READY** (no Critical failure), **READY WITH EXCLUDED-COLUMN FAILURES** (every
failure is on a column listed in `exclude_columns`, and the content fingerprint computed without those columns
matches), **NOT READY** (any other Critical failure). Overall: READY FOR SIGN-OFF, READY FOR SIGN-OFF WITH
EXCLUDED-COLUMN FAILURES, or NOT READY FOR SIGN-OFF. Excluded columns are still checked and reported.

A table pair is **READY** when it has no Critical check with status FAIL, MISSING_IN_TARGET,
EXTRA_IN_TARGET or ERROR. Overall **READY FOR SIGN-OFF** when every pair is READY.

## Config JSON

```json
{
  "mode": "local",                          // or "azure"
  "output_dir": "/Workspace/Users/<you>/.../validation",
  "secret_scope": "azure-validation",       // azure mode only
  "endpoint_label": "azure-sql-warehouse",  // optional label for the report
  "side_names": ["Production", "dbt model"],// optional display names
  "pipeline": "Campaign (Braze) Cleansed to Presented", // optional, shown in the report (FALSE if absent)
  "layer": "Presented",                     // optional, shown in the report
  "load_type": "SCD1 merge",                // optional, shown in the report
  "exclude_columns": ["Meta_*"],            // optional, DEFAULT ["Meta_*"]: checked, but failures do not
                                            // block sign-off; [] switches exclusions off
                                            // (per-table "exclude_columns" overrides the run-level list)
  "source_identity": null,                  // online mode only: identity used to read the source
  "target_identity": null,                  // online mode only: identity used to read the target
  "scope_databases": [],                    // optional, source side
  "allowed_type_changes": [["int", "bigint"]],
  "tables": [{
    "source_table": "cat.schema.table",     // azure mode: db.table (Hive)
    "target_table": "cat.schema.table",
    "key_cols": ["CampaignId"],             // [] skips key checks and row drill-downs
    "partition_col": null,                  // per-partition volume + hash
    "distinct_cols": null,                  // null = key_cols
    "scope_filter": null                    // e.g. "UpdatedDateTime >= '2026-01-01'"
  }]
}
```
`azure_table` / `gcp_table` are accepted as aliases for `source_table` / `target_table`.
