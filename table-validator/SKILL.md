---
name: table-validator
description: Validate a table against a reference table (schema, volume, content fingerprint, column profile, key integrity) and explain every mismatch by tracing it through the spec, the generated dbt model, the original pipeline code and the drift report. Two modes - same workspace (catalog vs catalog, e.g. a contract-to-dbt model vs the production table) and Azure -> GCP cross-cloud. Use after contract-to-dbt builds a model, after a migration, or whenever someone asks "do these two tables match, and if not, why?"
---

# table-validator

Compares a **target** table (the candidate) with a **source** table (the reference, treated as correct)
and, when they differ, works out **why**. Read-only on both tables. Writes only to the output folder.

| Mode | Source (reference) | Target (candidate) | Typical use |
|---|---|---|---|
| `local` | table in this workspace | table in this workspace | dbt model vs production cleansed table; dev vs prod catalog |
| `azure` | Azure Hive-metastore table via SQL warehouse + secret scope | table in this GCP workspace | Azure -> GCP migration sign-off |

In `azure` mode only metrics (counts, sums, hashes) cross clouds, never raw rows.

## Files

- `scripts/make_config.py` - writes the config JSON (keys come from `contract.yaml` when given).
- `scripts/validate_notebook.py` - **runs as a notebook**; does all checks, writes `run_<ts>/` with
  `summary.json`, `issues.json`, `results.json`, `config.json`, `validation_report.xlsx`.
- `scripts/report_excel.py` - writes `validation_report.xlsx`: an Overview (run details incl. who ran it and whether a
  service principal was used, a plain-language summary, one row per table with its issues and confirmed causes,
  most failures first), an All failures sheet, and one sheet per table (details, issues, checks with failures first).
  `root_cause.py` refreshes it so confirmed causes appear; a cause is shown only when backed by evidence.
- Readable outputs: `run_summary.md` (the Overview in plain language) and `root_cause.md` (per table and column:
  what differs, confirmed cause, possible causes, evidence). The JSON files are the hand-off between the tool's steps.
- `scripts/root_cause.py` - offline; explains each issue from spec / model / code / drift report and
  writes `root_cause.md`, `root_cause.json`, `drilldown.json`.
- `scripts/drilldown_notebook.py` - **runs as a notebook**; executes `drilldown.json` and writes
  `drilldown_results.json` (which columns differ, keys on one side only, sample rows).
- `scripts/publish_jira_notebook.py` - **runs as a notebook**; turns a run into a Jira story for
  stakeholder sign-off (dry run by default; attaches the Excel report and evidence).
- `scripts/validation_lib.py` - the check logic (imported by the notebooks).
- `references/checks.md` - every check, status, severity and the verdict rule.
- `references/root-cause.md` - symptom -> cause playbook used to reason about findings.
- `references/end-to-end.md` - chaining spec-drift-detector -> contract-to-dbt -> table-validator in one chat.

## Steps

1. **Collect inputs. Ask for anything missing; never guess a table name.**
   - Required: source table, target table (fully qualified), mode, an output folder you can write to
     (e.g. `/Workspace/Users/<you>/kf-campaign-pilot/work/<run>/validation`).
   - For root cause (use whatever already exists in this chat): `contract.yaml` and the dbt project
     (from contract-to-dbt), the original code folder (`.pipeline.yml` / `.py`), the drift `report.md`.
   - `azure` mode also needs the secret scope name (keys `azure-host`, `azure-http-path`, `azure-token`).
   - Key columns: from the contract's primary key, or ask. Without keys, key checks and row-level
     drill-downs are skipped.
2. **Write the config:**
   `python scripts/make_config.py --out <output folder>/config.json --output-dir <output folder> --mode <local|azure> --source <src> --target <tgt> [--contract <contract.yaml>] [--key-cols a,b] [--secret-scope <scope>] [--side-names "Production,dbt model"] [--pipeline "<name>"] [--layer <layer>] [--load-type "<load type>"] [--source-identity <id>] [--target-identity <id>] [--exclude-cols "Meta_*"]`
   `--exclude-cols` lists columns that are still checked but do not block sign-off (glob patterns, case-insensitive).
   **Default: `Meta_*`** (every Meta_ column). Give your own list to replace it, or `none` to switch exclusions off.
   Pipeline, layer and load type appear in the report; if not given they show as FALSE. Source/target identity are for online (azure) mode only.
   Repeat with `--append` for more pairs.
3. **Run the validation.** The Genie Code `executeCode` sandbox has no warehouse credentials, so run
   `scripts/validate_notebook` **as a notebook** - `dbutils.notebook.run(NB, 3600, {"config_path": ...})` - (it executes with the user's workspace auth) with widget
   `config_path=<output folder>/config.json`. It prints `OUTPUT_DIR=<run folder>` and exits with
   `{"overall_verdict", "output_dir", "not_pass", "total_checks"}`.
4. **Read `<run folder>/summary.json`.** `READY FOR SIGN-OFF` = no Critical issue. `READY FOR SIGN-OFF WITH EXCLUDED-COLUMN
   FAILURES` = the only failures are on `exclude_columns`; report those columns explicitly. If everything passed,
   report and stop.
5. **Explain the mismatches:**
   `python scripts/root_cause.py --run-dir <run folder> [--contract <contract.yaml>] [--model <dbt project dir>] [--code <original code dir>] [--drift-report <report.md>]`
6. **Confirm with data.** Run `scripts/drilldown_notebook.py` as a notebook with widget
   `run_dir=<run folder>`, then re-run step 5 adding `--drilldown-results <run folder>/drilldown_results.json`.
7. **Report** (see below). Read `references/root-cause.md` before writing conclusions.
8. **Sign-off in Jira (only when asked).** Run the publish notebook - never call the Jira API yourself:
   ```python
   NB = "<this skill's folder>/scripts/publish_jira_notebook"
   args = {"run_dir": "<run folder>", "secret_scope": "<scope>", "deployment": "cloud",
           "project_key": "<KEY>", "issue_type": "<Story|Task>", "approvers": "<names>", "dry_run": "true"}
   print(dbutils.notebook.run(NB, 600, args))      # writes <run folder>/jira_payload.json
   ```
   Show the user the summary and description from `jira_payload.json` and **stop**. Only after the user
   replies "publish", run it again with `args["dry_run"] = "false"` and report the key and URL from
   `<run folder>/jira.json`. The publish succeeded only if `jira.json` exists; otherwise report the error.
   It refuses a run that is not `READY FOR SIGN-OFF` unless the user asks for `allow_not_ready=true`.
   Re-running for the same run comments on the existing issue instead of creating a duplicate.

## Rules

- **Never write to the source or target tables**, never create or drop objects. Every query is a SELECT.
- **Source is the reference.** A difference means "target differs from source", not "target is wrong":
  the spec, the generated model, or production can each be the one at fault. Say which layer the
  evidence points to.
- **Hypotheses need evidence.** Quote the spec entry, model line, code line, drift finding or drill-down
  result behind each cause. If the evidence does not decide it, say "unconfirmed" and name the check that
  would decide it.
- **Seeded data is not real data.** If the target was built by contract-to-dbt's verify step on seeded
  sample rows (`kf_verify_src` / `contract_verify_src`), volume and content checks against production are
  meaningless; say so and stop at the schema result unless the model has been rebuilt on the real source.
- Quote catalog names that start with a digit in backticks (`` `62506_access_...`.schema.table ``).
- `azure` mode cannot join across clouds: use the column-fingerprint drill-down, not row samples.
- If a notebook run fails, report the error text; do not substitute your own queries for the checks.
- **Never create a Jira issue without the user's explicit go-ahead after the dry-run preview, and never
  with your own API code** - only through `publish_jira_notebook` (it uses the secret keys `jira-url`,
  `jira-user`, `jira-token` and attaches the evidence). Never
  publish a validation whose target was built on seeded sample data as a sign-off.

## Report format

1. Verdict per table pair and overall (`READY` / `NOT READY`), checks run, issues by severity.
2. For each issue group: what differs (source vs target values), the most likely cause, the layer at
   fault (spec / generated model / original code / data), the evidence, and the fix.
3. Anything unconfirmed and what would settle it.
4. Paths: run folder, `summary.json`, `root_cause.md`, `validation_report.xlsx`, `drilldown_results.json`.
