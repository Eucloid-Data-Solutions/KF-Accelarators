# contract-to-dbt skills

A portable Agent Skills pack that turns a code-corrected mapping specification into a runnable,
contract-verified Databricks dbt project. The skills follow the open Agent Skills format
(agentskills.io), so they load unmodified in Claude Code, Databricks Genie Code, and dbt Wizard.

Its only semantic input is the portable specification pack: an ODCS contract plus a checksummed
relational sidecar when the model needs executable logic beyond the contract fields. Implementation
inspection belongs to `spec-drift-detector`; contract-to-dbt never opens ADF, PySpark, or repository
sources.

See [CHANGELOG.md](CHANGELOG.md) for release history.

## Workflow

Run `spec-drift-detector` against the specification and implementation code first. Pass its
`document.outputs.json` or `directory.outputs.json` directly to this runner:

```bash
python scripts/run_mapping_document_e2e.py \
  /path/to/document.outputs.json \
  --drift-repo /path/to/spec-drift-detector \
  --workdir /path/to/evidence \
  --source-schema mapping_demo_seed
```

The runner creates every contract without an accept/reject round. It preserves the detector's
inconsistency findings as evidence. The parser stores them in `inconsistency_summary`. The emitter
writes `unresolved_reviews: []` for this findings-only handoff.

The manifest may carry checksum-verified SQL-prefix or structured relational plans. Deterministic
authoring supports direct source and dependency projections, single-dependency embedded SQL with
deduplication, multi-branch unions with lookups and framework fields, two-stage SQL, and structured
joins. If implementation logic cannot be represented faithfully, planning stops instead of
substituting an identity projection.

The parser accepts code-authoritative detector manifests and the official Bronze, Silver, Gold, and Lite
Gold workbook families. It preserves workbook governance metadata and converts every visible
`TBD_NEEDS_REVIEW` cell into structured contract review evidence.
`template_kind` selects the workbook layout; `target_layer` sets the contract's `x-layer` and dbt
model directory. A legacy Derived relation maps to the Gold target layer and emits under
`models/gold/`.

PII classification is preserved as `x-classification`. Direct PII emits the live Kingfisher
`pii_level` and typed `pii_dtype` values through the existing `apply_databricks_tags` dbt post-hook.
`LIMITED` is indirect PII and emits no masking tags. Legacy `TRUE`, conflicting contributors, and
derived classifications remain recorded inconsistencies. Table and incremental models reconcile supplied
column tags on each run; views rely on masking from their tagged base tables. The generated project
does not grant schema access. Manifest parsing also writes `pii-columns.json` for data-design review.

The final renderer also rejects generic descriptions, transformation drift, blank nullable or PII
values, missing dbt DQ rules, duplicate contributors, and incomplete source headers.
An undeclared target schema is shown as `TBD_NEEDS_REVIEW` and normalised to a blank semantic schema.
Generation stops because the target namespace is missing. The compiler never deploys the marker.

## The skills

- `contract-to-dbt` : orchestrator, runs the whole spreadsheet-to-dbt journey.
- `parse-mapping-spec` : spreadsheet (.ods/.xlsx/.xls) to an ODCS `contract.yaml` + a constraint brief.
- `author-dbt-model` : author the dbt model from the contract + brief, bronze SCD2 pattern, macro reuse.
- `verify-against-contract` : dbt-native verifier, runs `dbt build` (enforced contracts + tests) and reduces `run_results.json` to an honest verdict.
- `emit-dbt-project` : assemble the runnable dbt project + `contract.yaml`, or add to an existing one.

## Kingfisher pattern pack

`assets/pattern-packs/kingfisher/` bundles the Kingfisher dbt macros (verbatim), the firm
`conventions.md`, and `detect.md` (how to recognise a Nucleus mapping). When the input is a KF
Nucleus workbook, the orchestrator loads this pack: the macros are copied into the emitted project
and the conventions become firm authoring rules. Drop in another pack under `pattern-packs/<id>/`
to support a new customer, no code change.

## Add to an existing dbt project

By default (`C2DBT_MODE=update`), `emit.py` adds the converted model into whatever dbt project the
`out_dir` already holds, instead of scaffolding a throwaway. It mirrors the contract's explicit
`x-layer` when present, otherwise inferring `scd2` -> `models/bronze/` and `batch` ->
`models/cleansed/`. It merges `schema.yml`/`sources.yml`/
`packages.yml` in place, and never overwrites the project's `dbt_project.yml`, `profiles.yml`, or
macros. Re-converting the same table updates that model in place. Point it at an empty dir and it
scaffolds a fresh project, so `update` is always safe. Set `C2DBT_MODE=new` only to force a clean
scaffold that rewrites the project config from the templates.

## Verification is dbt-native

The emitted project carries enforced contracts (`+contract: enforced`), `not_null`/`unique` tests,
and a one-current-per-key test for each SCD2 table. `dbt build` runs them all; the verdict is
dbt's own result. In dbt Wizard this runs natively with no extra step. In Genie Code the sandbox has
no warehouse credentials, so `verify-against-contract/scripts/verify_notebook.py` runs as a notebook
(it executes with your workspace auth) against a shared `/Workspace/Users/<you>/kf-verify-run`
workdir, and writes `verdict.json` there. It runs `dbt deps`, `dbt parse`, and `dbt build` in that
order and records each return code. No UC Volume is used.
The serverless job environment installs `dbt-databricks==1.9.0`. The notebook does not run inline
`%pip` or call `restartPython`.

Sample replacement requires an explicit sample mode and a disposable source schema. Accepted schema
names start with `tmp_` or contain `_seed`, `_test`, `_demo`, or `_tmp`. For example:

```
python verify-against-contract/scripts/seed_sources.py <project_dir> <catalog> \
  --sample-mode --sample-rows 5
```

The pack includes the migration automation `raw_sources.yml` snapshot under `assets/raw-sources/`
and loads it automatically. Repeat `--raw-sources /path/to/raw_sources.yml` to override the bundled
snapshot with explicit files. Each file is standard dbt sources version 2. Matching source tables use its predicted column names
and Databricks SQL types; columns without `data_type` and unmatched source tables remain STRING.
Bare `decimal` becomes `decimal(10,0)`. In the verification notebook, provide the same files as
comma-separated paths in the `raw_sources` widget, or leave it blank for the bundled snapshot. A matched `predicted: false` source or
`schema_evidence: missing` table is reported and prevents an `equivalent` verdict.
Generated sample values follow the physical source type, so numeric, boolean, date, timestamp, and
complex fixtures are not populated with incompatible string literals.

The legacy command without `--sample-mode` uses `CREATE TABLE IF NOT EXISTS`. There is no replacement
override for a non-disposable schema. The verification notebook stops before dbt when the seeder is
missing or any sample SQL statement fails.

Verification removes stale dbt results before each run. A failed parse stops before build. A failed
build trusts current fail, error, or warning results. Without them, known platform failures are
`environment_blocked` and unknown failures are `unverified`. Empty, skipped-only, and mixed
success-plus-skipped results are `unverified`. Warning results are never `equivalent`.

## Install

**Claude Code** : copy each skill folder into `.claude/skills/` (project or user scope), or package
the pack as a plugin marketplace entry. Skills load on demand when a prompt matches.

**Databricks Genie Code** : package with `bash scripts/package.sh`, then install every
runtime file as RAW (so Python remains a workspace file):

```
bash scripts/install.sh <databricks-profile>
```

The package command also prints an optional workbook upload command with the same profile.

For Genie CLI acceptance, use the two prompts in `examples/workspace-genie-prompts.md` in one
conversation. Select the Databricks profile, verification catalog, and disposable source schema
before the live run. The older `scripts/run_genie_cli_acceptance.py` remains a legacy compatibility
runner for the former review workflow.

**dbt Wizard** : install via the Agent Skills path (`npx skills add`, or the dbt-agent-skills
mechanism). dbt Wizard is dbt-scoped and may not read a binary spreadsheet, so run
`parse-mapping-spec` upstream once (Claude Code, Genie Code, or a human running the parser), commit
`contract.yaml` + `constraint-brief.md` into the dbt project, and let dbt Wizard start at
`author-dbt-model`.

## Parser dependencies

`parse-mapping-spec/scripts/parse.py` needs:

```
pip install pandas==2.2.3 odfpy==1.4.1 openpyxl==3.1.5 pyyaml==6.0.3 sqlglot==30.11.0
```

(`.xls` legacy files also need `xlrd`.)

## Quickstart

```bash
python scripts/run_mapping_document_e2e.py \
  /path/to/document.outputs.json \
  --drift-repo /path/to/spec-drift-detector \
  --workdir /tmp/mapping-run \
  --source-schema tmp_mapping_seed
```

This command produces every contract and deterministically authors supported projection and union
models. If unsupported models remain it stops with `authoring_required` and an `agent-work.json`
packet. The agent authors every listed model from that packet, then resume with
`--residue-authored <residue-manifest.json>`. A complete external authored manifest is never accepted.

The [legacy review example](examples/current-mapping-document/README.md) contains a source workbook,
proposals, and reviewed workbooks. The older `sample-mapping.xlsx` and `examples/expected/` files
remain as the single-table parser example.

After a fresh `dbt parse`, generate a model-per-task bundle with `scripts/generate_dbt_bundle.py`.
It creates one task per non-ephemeral model and uses
`dbt build --indirect-selection empty --select <model>` for every task.
`examples/prompts.md` has ready-to-paste prompts for the common jobs (add to an existing project,
scaffold a fresh one, cleansed mapping, estate run, re-convert, parse-only).
