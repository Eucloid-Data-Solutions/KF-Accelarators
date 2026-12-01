---
name: spec-drift-detector
description: Compare Kingfisher mapping specifications with pipeline or view code, correct the specifications to match the code, and report inconsistencies.
---

# Spec-drift detector

This skill is the first stage of one pipeline:

```bash
python <scripts_dir>/drift_detector.py <spec-or-directory> \
  --repo <implementation-root> --out <workdir>
```

Repeat `--repo` for every implementation root. Code is authoritative. The input specification
supplies metadata that code does not declare. The run writes corrected layer-template workbooks plus
`document.outputs.json` or `directory.outputs.json`. The manifest has `code_authoritative: true`.
Its `review_items` list reports every inconsistency found; those findings do not create an approval
step and do not revert the corrected fields.

Pass the output manifest directly to the installed `contract-to-dbt` skill. Do not ask for an
approved mapping, accept/reject decisions, or a reviewed manifest.

## Genie Chat execution

Genie Chat is the default Databricks interaction. Use a Databricks Python execution context or the
deployed serverless job when the run needs workspace authentication. The ephemeral shell has no
ambient workspace identity.

## Output rules

The installed template is selected from the input format: Bronze stays Bronze, Cleansed becomes Lite
Gold unless `Lite Table = FALSE`, and Presented or Derived becomes Gold. The output contains the
code-corrected columns, types, transformations, dependencies, and relation logic. Metadata with no
code equivalent is preserved from the input specification.

Run once over the whole specification folder, or over a spec export with `--select <text>`: the run
searches its subfolders for specifications whose file name contains the text, leaves Archive out,
and takes a file under Completed before the same file under Work in progress. A specification the
parser cannot read is listed under Failed and the rest of the run completes.

Each Presented specification pairs with the pipelines
that implement it: by name, or by output columns where the code spells the name differently
(`dim_canvas_stepseq` for `dim_canvas_step_sequence`). Each Derived specification pairs with its served
view, by table name when the specification names the wrong schema. Pins are optional: `--pipeline`
pins a single-specification run, and `--pins <file>` pins specifications in a folder run (one line
per pin: the specification's file name and a pipeline, separated by a comma or a tab). A pin holds for
every step of the run. `--inventory <file>` pairs every specification with the pipeline your spec and
code inventory names for it (its Pipeline-wise sheet's "Spec file" and "yml file" columns, or the
Wave 0 check file's), so a specification whose columns the code renamed still pairs; explicit pins
win. Where the inventory lists several pipelines for one specification, the run takes the one whose
columns match best (the live pipeline over `_initial_load`, backup or test copies); pins instead
combine every pipeline listed for the specification, so pin only the pipelines that write its table.
A pipeline whose yml writes several tables (`targets:` with different `dfName`s) is read as one
table per output, and a specification pairs with the output that writes its columns.
A Cleansed specification pairs with the pipeline whose transform class produces its columns; a module
holding several classes is read through the class the pipeline names. Code copied into one flat folder
pairs as well as the repository layout. A landing pipeline takes its raw source table from the
raw-source manifests bundled with `contract-to-dbt`, or from `--raw-sources`. A column's type comes from what the
transform writes; an empty-input `StructType` that disagrees is reported as a code finding.

Every confidently paired relation is derived from its code with the code-authoritative derivation,
recorded under `<workdir>/code-resolution/`, and that derivation is its corrected specification:

- every column the code outputs, with the code's types; a union branch that projects a literal
  (`1 AS IsCampaign`) types its column from the literal, and a served column takes the code type of
  the table it reads;
- every union branch with its source and expression, including target cells merged across branch
  rows in the input workbook;
- the `fact1` framework columns (`Meta_FactKeyHash`, `Meta_ProcessingSlotId`) when the framework
  files are under a `--repo` root;
- the physical table name: a pipeline writes a storage path, so a pipeline-built table takes the name
  its served view reads, and views reference the relations derived in the same run;
- the PII classification the input specification declares for the same output column, or for the
  column built from the same sources when the code renamed it; framework columns are non-personal,
  and a legacy `TRUE` or `LIMITED` takes Kingfisher's level (Level 2 or Level 1).

Served views carry a checksummed authoring plan that `contract-to-dbt` compiles; pipeline relations are
authored from their corrected specification. Each manifest output records `correction_source` (`code`,
or `findings` for a relation the derivation cannot produce, printed with its reason under
`not derived:`) and `authoring` (`plan` or `agent`). The run refuses to reuse a derivation after an
implementation file changes.

Every run writes `<workdir>/run-summary.md`: one row per output relation with its correction, authoring,
column counts, and findings. `--run-log <file>` appends one line per run to a shared log; pass
`--run-user <name>` on a cluster, whose own identity is not the person running it.

`--deliver <folder>` keeps the latest corrected specifications for handover: each specification's
corrected workbook is copied to the same relative path and file name it has in the input (a
specification declaring several relations becomes a folder of that name), replacing an earlier
delivery, and `delivery-index.xlsx` lists every specification with its run, correction, findings and
remaining PII gaps. Legacy PII values take Kingfisher's levels: `TRUE` is Level 2 and `LIMITED` is
Level 1. `--publish-pii-plain` publishes relations from `*_pii` schemas under the plain schema.

If the implementation cannot be paired confidently, preserve the affected input relation and record
the reason in `review_items`. Never guess against unrelated code.

Corrections never depend on semantic judgments, so a default run omits `--agent`; transformation
findings are then reported as unverified. Use `--agent` only when the user asks for those verdicts:

```bash
mkdir -p <workdir>
python <scripts_dir>/drift_detector.py <spec> --repo <repo> --agent \
    --out <workdir> --cache <workdir>/.drift_cache.json \
    --pending <workdir>/pending.json
```

Repeat `--repo` for each code root. This command performs deterministic checks without Databricks.
It writes unresolved transform and join judgments to `pending.json`. If residue exists, continue at
Resolve uncertain comparisons. The run also writes `report.review.html` as a read-only findings
report. Do not create a decisions notebook or an approval step.

### Live SQL AI or serverless job

Ask which Databricks profile to use. Never infer it from local configuration. For a local SQL AI
run, pass the profile and a Serverless SQL warehouse explicitly:

```bash
python <scripts_dir>/drift_detector.py <spec> --repo <repo> \
    --profile <profile> --warehouse-id <warehouse-id> --endpoint <endpoint> --out <workdir>
```

For the serverless job, deploy and run the bundle from the repository root:

```bash
databricks bundle validate --strict -t dev --profile <profile>
databricks bundle deploy -t dev --profile <profile>
databricks bundle run spec_drift_detector -t dev --profile <profile> --params \
  spec=<workspace-spec>,repo=<workspace-repo>,workdir=<workspace-workdir>,warehouse_id=<warehouse-id>
```

For a non-campaign legacy input, include
`campaign_template=<workspace-current-campaign-workbook>` in `--params`.

The local CLI uses the selected profile. The notebook uses its ambient Databricks job identity. Both
paths call the selected AI endpoint through SQL `ai_query`. The job uses `--concurrency` for SQL
statements. Keep the offline `--agent` run at concurrency one.

## Resolve uncertain comparisons

An earlier offline or serverless pass wrote a workdir with `report.md`, `.drift_cache.json`, and
possibly `pending.json`. Resolve the remaining judgments from code, record the verdicts in the cache,
then merge the report. The merge uses cache hits only.

### Inputs
- `workdir` - the workspace dir the job produced. Holds `report.md`, `.drift_cache.json`, and
  (if there is residue) `pending.json`.
- `repo` - the checked-out kingfisher code (workspace path). You read it to judge the residue.
- `spec` - the spec file the job ran (needed to re-render on merge).
- `scripts_dir` - this skill's `scripts/` dir (holds `drift_detector.py`, `campaign_workbook.py`, and
  `drift_query.py`).

### Step 0: dependencies
Run `python <scripts_dir>/drift_detector.py --help`. If it prints
`missing Python deps - run: pip install ...`, run exactly that, then continue.

### Step 1: is there residue?
If `<workdir>/pending.json` is missing or empty, the run is already complete - deliver
`<workdir>/report.md` and stop. Otherwise `pending.json` holds the
residue: a list of `{"key": "...", "spec": "<what the spec requires>", "code": "<PySpark expression,
or a note naming transform .py files with the relevant source lines embedded>"}`.

### Step 2: resolve the residue
Read it **bounded**, never whole (the harness truncates large reads):
- `python <scripts_dir>/drift_query.py --pending <workdir>/pending.json index` - one line per item.
- `python <scripts_dir>/drift_query.py --pending <workdir>/pending.json item <key>` - full context for
  one or more items. A key prefix is fine **for this lookup only**, as a convenience; the verdict keys
  you write to the cache (Step 2, below) must be the complete key, never a prefix.
- Residue is usually primary-key / hash columns. **Front-load the key-builders once:**
  `python <scripts_dir>/drift_query.py grep "def add_(primary|foreign)_key" --repo <repo>` and follow
  that call chain; one grep can cover several columns. `--repo` is repeatable - pass every repo root
  (e.g. the Ingestion repo and the Security repo whose views back the served layer).

**Rubric.** Judge semantic equivalence, not surface syntax: different spelling that computes the same
result is `same`. Be strict: answer `same` only when confident the code fully implements the spec
including edge cases (nulls, rounding, truncation, date formats, sign, ordering). On any doubt,
`different`. Use `unsure` only when genuinely too vague. A false `same` that hides drift is worse than
a false `different`. When `code` names transform source FILES, judge from the **embedded source lines
in the item first** (that is why `item <key>` embeds them); only open the named file if those lines are
insufficient, and even then read just the relevant function, never the whole file (the "read bounded"
rule still holds). Not every pipeline has a Python transform to grep: many cleansed specs (e.g. SAP DI
sources) declare their logic **in the `.pipeline.yml` config itself** - column renames plus `dataType`
casts, written by a generic writer - so there is no helper function. There, judge the spec against the
column/`dataType` declarations in that config (the `item` CODE note names the file), and don't be
misled by a generic "produced by <writer/parser>" attribution into assuming a transform that the config
doesn't actually apply. A plain passthrough where the spec needs real logic is `different`. Give a
one-sentence `reason`.

**`pending.json` is the source of truth for what is still open** - judge exactly the items in it.
Key each verdict by the item's **full `key`**: the complete ~40-char hex string from `pending.json`
(e.g. `c426875eeccd9dce1e3d2133f4ae3758a420f7e9`), which `index` prints in full. Copy it verbatim.
An abbreviated or truncated key does not error - it just **silently fails to match on merge**, and the
item stays in the residue. This is the single most common mistake, so paste the whole string.

Write all verdicts into `<workdir>/.drift_cache.json` as one JSON object keyed by each item's `key`,
merging with the existing keys (do not clobber them). Use the full keys, shown abbreviated here only
for space:
```json
{"c426875eeccd9dce1e3d2133f4ae3758a420f7e9": {"verdict": "different", "reason": "epoch is ms not s"},
 "b7ccbadd4b40e019882395d7d922d0b5949d5cab": {"verdict": "same", "reason": "same cast"}}
```
Judge every item in one pass and write once. Categorising the items first by drift kind (hash / join /
calc) and judging each group together is expected and efficient, not a violation of "one pass".

### Worked example (one item, end to end)
`item <key>` prints two sections, `--- SPEC ---` (what the spec requires) and `--- CODE ---` (either a
captured PySpark expression, or - when the parser couldn't capture one - the source lines that mention
the column, plus the transform file that produces it):
```
===== ITEM 87954f047dce64d392fb23dadb5ac70434bba4c2 =====
--- SPEC ---
xxhash64 of MetaDataProviderKey for SAP_ECC + EAN14
--- CODE ---
(no expression captured for column 'DimProductKey'). Source lines mentioning 'DimProductKey':
fact_stocksite.py:179:  stocksite = add_foreign_key_beta(stocksite, 'DimProductKey', DataProviderKey.SAP_ECC.value, ['EAN14'])
It is produced by FactStockSiteTransform in: .../transforms/target/master/facts/fact_stocksite.py.
Judge how 'DimProductKey' is derived; if it calls a helper (add_primary_key / hash / business_key),
grep only that helper. Do NOT read whole files.
===== END ITEM =====
```
The code calls a helper, so confirm the helper does what the spec says (one grep covers every column
that calls it): `drift_query.py grep "def add_foreign_key_beta" --repo <repo>`. It hashes the provider
key for the given system with the listed business-key columns - here SAP_ECC + `EAN14`, exactly the
spec's `xxhash64 of MetaDataProviderKey for SAP_ECC + EAN14`. Verdict `same`. The cache line, keyed by
the item's full key:
```json
{"87954f047dce64d392fb23dadb5ac70434bba4c2": {"verdict": "same", "reason": "add_foreign_key_beta hashes SAP_ECC provider key + EAN14, matches spec"}}
```

### Step 3: merge
```
python <scripts_dir>/drift_detector.py <spec> --compatibility-report --repo <repo> --agent \
    --out <workdir> --cache <workdir>/.drift_cache.json --pending <workdir>/pending.json
```
Repeat `--repo` for each root (the served View layer resolves its `CREATE VIEW` from any of them).
Add `--campaign-template <workbook>` only for an explicit template override. This re-renders the
code-corrected specifications with the cached verdicts folded in. It is cache-hits only. Success has
two signals: `pending.json` is deleted, and the top of `drift-report.md` reads
`LLM judgments: all resolved; report is complete`. If it still says `N unsure
residue`, those keys were not matched: your `.drift_cache.json` is malformed or mis-keyed - fix and
re-run; nothing is corrupted. To see exactly which keys failed to match, diff the two key sets:
```
python -c "import json; p=set(i['key'] for i in json.load(open('<workdir>/pending.json'))); c=set(json.load(open('<workdir>/.drift_cache.json'))); print('in pending, not judged:', p-c); print('judged, no pending match (typo/truncation):', c-p)"
```
The usual cause is a truncated key or stray whitespace - copy the full string from `index` and re-run.

### Step 4: deliver
Show `<workdir>/run-summary.md`. Pass the manifest directly to `contract-to-dbt`; a folder run writes
one `directory.outputs.json`, so the converter needs no merge. See `references/drift-kinds.md` for each
finding type.

## Notes
- Everything is in the workspace, never `/tmp` (the job and you are different contexts).
- A single-file run writes its corrected specifications to `<workdir>/corrected/`, a folder run to
  `<workdir>/documents/corrected/`; `plans/` beside them holds the authoring plans.
- `<workdir>/code-resolution/` is derivation evidence. Pass only the manifest to `contract-to-dbt`.
- Malformed cache JSON is safe: the tool ignores it and re-lists the residue, it never corrupts.
