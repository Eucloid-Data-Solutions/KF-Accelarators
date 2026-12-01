# KF Accelerators

Accelerators for migrating Kingfisher (KF) mapping specifications and pipelines to dbt on Databricks.
The three tools form one pipeline: correct the specification against the live code, generate a
contract-verified dbt project from it, then validate the resulting tables against production.

```
 mapping spec (.ods / .xlsx)  +  pipeline / view code
                 │
                 ▼
     ┌───────────────────────┐   corrected layer workbooks,
     │  spec-drift-detector  │── drift report, document.outputs.json
     └───────────────────────┘
                 │
                 ▼
     ┌───────────────────────┐   contract.yaml, dbt models,
     │    contract-to-dbt    │── dbt build verdict
     └───────────────────────┘
                 │
                 ▼
     ┌───────────────────────┐   pass / fail per check,
     │    table-validator    │── root cause, Excel report, Jira sign-off
     └───────────────────────┘
```

| Folder | Stage | What it answers |
|---|---|---|
| [`spec-drift-detector/`](spec-drift-detector/) | 1. Correct the spec | Where does the spec disagree with the code that implements it? |
| [`contract-to-dbt/`](contract-to-dbt/) | 2. Build the dbt project | What dbt model does the corrected spec describe, and does it pass its contract? |
| [`table-validator/`](table-validator/) | 3. Validate the output | Do the new table and the reference table match, and if not, why? |

Each tool is also packaged as an Agent Skill, so it can run from Claude Code or Databricks Genie Code.
Pass outputs straight from one stage to the next; there is no approval step in between.

---

## spec-drift-detector

Compares a KF source-to-target mapping (STTM) specification with the code that implements it
(`.pipeline.yml` plus Python transforms in the ingestion repo, and `CREATE VIEW` definitions in a
served-layer repo) and reports every place they have drifted apart. **Code is treated as the source of
truth**: the tool writes corrected specification workbooks that match the code, and keeps metadata the
code doesn't declare from the original spec.

- **Inputs:** one spec file or a folder of specs (Bronze STTM `.ods`, Cleansed, Derived and Presented
  Mapping `.xlsx`), plus one `--repo` per implementation root.
- **Detects:** missing or extra tables and columns, type, case, rename, filter, key, source and join
  drift. With an LLM (Databricks `ai_query` or a local Ollama model) it also checks transform and
  join-condition equivalence.
- **Outputs:** corrected Bronze / Lite Gold / Gold layer workbooks, an inconsistency report,
  `run-summary.md`, and `document.outputs.json` (or `directory.outputs.json` for a folder), which
  feeds `contract-to-dbt`.
- **Runs:** locally with Python, as a serverless Databricks job deployed with a bundle
  (`databricks.yml`), or as a Genie Code skill (`skill/`).

```bash
pip install -r spec-drift-detector/requirements.txt
python spec-drift-detector/drift_detector.py "<spec-or-folder>" \
  --repo /path/to/ingestion --repo /path/to/security --out <workdir>
```

Full guide: [spec-drift-detector/README.md](spec-drift-detector/README.md)

---

## contract-to-dbt

A pack of Agent Skills that turns the corrected specification into a runnable, contract-verified
Databricks dbt project. It never reads pipeline code itself; it works only from the spec pack that
`spec-drift-detector` produces.

- **Skills in the pack:**
  - `contract-to-dbt`: orchestrator for the whole spec-to-dbt journey.
  - `parse-mapping-spec`: spreadsheet to an ODCS `contract.yaml` plus a constraint brief.
  - `author-dbt-model`: writes the dbt model from the contract (including the bronze SCD2 pattern).
  - `emit-dbt-project`: assembles a new dbt project, or adds the model to an existing one.
  - `verify-against-contract`: runs `dbt build` with enforced contracts and tests and reduces the
    results to a verdict.
- **Inputs:** `document.outputs.json` / `directory.outputs.json` from `spec-drift-detector`, or a
  Bronze / Silver / Gold / Lite Gold workbook.
- **Outputs:** `contract.yaml` per relation, dbt models with `schema.yml` / `sources.yml`, PII tags
  through the KF `apply_databricks_tags` post-hook, and a `verdict.json` from `dbt build`.
- **KF pattern pack:** `assets/pattern-packs/kingfisher/` bundles the KF dbt macros and naming
  conventions, applied automatically for KF Nucleus workbooks.
- **Runs:** Claude Code (copy the skill folders into `.claude/skills/`), Databricks Genie Code
  (`scripts/install.sh <profile>`), or dbt Wizard.

```bash
python contract-to-dbt/scripts/run_mapping_document_e2e.py \
  /path/to/document.outputs.json \
  --drift-repo /path/to/spec-drift-detector \
  --workdir /path/to/evidence \
  --source-schema tmp_mapping_seed
```

Full guide: [contract-to-dbt/README.md](contract-to-dbt/README.md) ·
Ready-made prompts: [contract-to-dbt/examples/prompts.md](contract-to-dbt/examples/prompts.md)

---

## table-validator

Compares a **target** table (the candidate, for example a model built by `contract-to-dbt`) with a
**source** table (the reference, for example the production table) and, when they differ, explains
why by tracing each mismatch through the spec, the generated dbt model, the original pipeline code and
the drift report. It is read-only on both tables.

- **Modes:**
  - `local`: both tables in the same Databricks workspace (dbt model vs production, dev vs prod).
  - `azure`: Azure Hive-metastore source vs a table in the GCP workspace, for migration sign-off.
    Only metrics (counts, sums, hashes) cross clouds, never raw rows.
- **Checks:** schema, row volume, content fingerprint, column profile and key integrity.
- **Outputs:** `summary.json` with a `READY FOR SIGN-OFF` / `NOT READY` verdict, `validation_report.xlsx`,
  `root_cause.md`, and drill-down results with the differing columns and keys.
- **Sign-off:** optionally publishes the run as a Jira story with the report attached (dry run first).
- **Runs:** as a Genie Code skill; the validation and drill-down steps run as Databricks notebooks.

Full guide: [table-validator/SKILL.md](table-validator/SKILL.md) ·
Running all three tools in one chat: [table-validator/references/end-to-end.md](table-validator/references/end-to-end.md)
