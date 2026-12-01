# End to end in one chat: detect drift -> generate -> validate -> explain

The three skills share one work folder and hand files to each other.

```
<work>/                                   e.g. /Workspace/Users/<you>/kf-campaign-pilot/work/<run>
  report.md, proposed/ ...                spec-drift-detector  (spec vs original code)
  contract.yaml, dbt_project/, verdict.json   contract-to-dbt  (spec -> dbt model, dbt build + tests)
  validation/config.json, run_<ts>/       table-validator      (built table vs reference table + why)
```

| Step | Skill | Needs | Produces |
|---|---|---|---|
| 1. Drift | spec-drift-detector | spec .xlsx, original code folder | `report.md`, proposed workbook |
| 2. Generate | contract-to-dbt | spec (original or reviewed) | `contract.yaml`, dbt project, built model |
| 3. Validate | table-validator | reference table, built model table | `summary.json`, `issues.json` |
| 4. Explain | table-validator | outputs of 1-3 | `root_cause.md`, drill-down results |

For step 3 to mean anything against production, the model must be built from the **real source** table,
not contract-to-dbt's seeded sample rows. Validating against seeded data only proves the schema.

## Two validation set-ups

- **Same catalog / workspace (`local`)** - reference = production (or prod-like) table in this workspace,
  target = the dbt-built table (e.g. `..._test` / `..._real` in your sandbox schema).
- **Azure -> GCP (`azure`)** - reference = Azure Hive table via the SQL warehouse and secret scope,
  target = the migrated GCP table.

## Root-cause inputs map

| root_cause.py flag | Comes from |
|---|---|
| `--contract` | `<work>/contract.yaml` (contract-to-dbt) |
| `--model` | `<work>/dbt_project` (contract-to-dbt) |
| `--code` | original `.pipeline.yml` / `.py` folder (the one given to spec-drift-detector) |
| `--drift-report` | `<work>/report.md` (spec-drift-detector) |
