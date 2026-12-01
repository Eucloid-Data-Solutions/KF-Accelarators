# Spec-to-Code Drift Detector

Reports where a Kingfisher STTM spec has drifted from its implementing code: a
`.pipeline.yml` + Python transform in the ingestion (`kingfisher`) repo, and/or a
`CREATE VIEW` served-layer definition that can live in a separate repo (e.g. the Security repo).

See [CHANGELOG.md](CHANGELOG.md) for release history.

## Install
    pip install -r requirements.txt

## Run the detector

Provide the specification and the code repositories that implement it:

```bash
python drift_detector.py "<spec-or-directory>" \
  --repo /path/to/ingestion --repo /path/to/security --out <workdir>
```

Code is authoritative. The run writes corrected layer workbooks, an inconsistency report, and
`document.outputs.json` for one input or `directory.outputs.json` for a directory. Pass that manifest
directly to `contract-to-dbt`; there is no approval step between the tools.
Repeat `--repo` for every implementation root. The command rejects missing or unreadable roots before
processing any mapping.

Use normalization-only when no code comparison is wanted:

    python drift_detector.py "<spec-or-directory>" --normalize-only --out <workdir>

Both modes select the bundled output template from the input format:

- Bronze STTM: `resources/bronze_template.xlsx`
- Cleansed Mapping: `resources/lite_gold_template.xlsx`
- Cleansed Mapping with `Lite Table = FALSE`: `resources/bronze_template.xlsx`
- Derived Mapping: `resources/gold_template.xlsx` with `target_layer: Gold`
- Presented Mapping: `resources/gold_template.xlsx`

Pass `--campaign-template <path>` to override this selection. `--compatibility-report` is a
deprecated alias for the default drift workflow.

- `--repo` is repeatable. Referenced Python transform modules and served `CREATE VIEW`
  definitions are resolved across every root, so add both the ingestion repo and any repo that
  holds the served views. Repo-relative paths in the report pick the containing root.
- `<spec>` may be a single file or a directory. Four spec formats are supported:
  - `.ods` bronze STTM specs (single source -> bronze table).
  - `.xlsx` "Cleansed Mapping" specs (source -> cleansed, the newest format; e.g. braze campaigns).
  - `.xlsx` "Derived Mapping" specs.
  - `.xlsx` "Presented Mapping" dimension specs. The tool reads the Presented + View layers,
    the Base Object join graph, and the Integrated layer's derivation logic. It discovers the
    per-banner `configs/target/**/<dim>_*.pipeline.yml` and diffs each pipeline separately,
    then collapses identical drifts into one row tagged with the banner set (the Pipelines
    column; `all` = every banner). Each pipeline's repo-relative yaml path is listed under the
    header. Source-set and join checks are banner-scoped: a source is only expected in a
    pipeline whose source system matches and whose per-banner TRUE flag is set (`sap` is
    system-scoped, feeds all banners), which removes cross-system false positives.
    Integrated-layer output columns are verified transitively via the served (Presented/View)
    layer; with an LLM the Integrated derivation logic is checked against the code as
    TRANSFORM_DRIFT `[Integrated]`.
    The corrected output includes every declared Presented and View relation. The detector fills an
    untyped served-view column from one unambiguous pipeline type. A same-name passthrough keeps its
    source field.
- Served views: View and Derived layers can be implemented by a `CREATE VIEW ... AS SELECT`, not the
  banner PySpark. When a view named after the served `schema.table` resolves in any `--repo` root,
  that served layer diffs and proposes against the view (its SELECT expressions, WHERE filter, joins).
  Per-banner views (`<table>_<banner>`, e.g. `_bqui`/`_capl`) are matched and unioned. Every branch of
  a UNION contributes column lineage and the set-operation type. When no banner pipeline exists, the
  served view supplies the drift count, proposals, and stable review items. Parsing uses sqlglot
  (Databricks dialect).
- Enable the LLM equivalence checks (transform + join-condition) one of two ways, else skipped:
  - `--profile <databricks_profile> --warehouse-id <serverless_sql_warehouse>`: Databricks SQL
    `ai_query`. Pick the profile at run time. The default AI endpoint is
    `databricks-claude-sonnet-4-5`; override it with `--endpoint`.
  - `--ollama-model <name>`: a local Ollama model (free, private, no round-trip), e.g.
    `--ollama-model qwen2.5:14b`. Host defaults to `http://localhost:11434` (`--ollama-host`).
    A local model is slower and less sharp than a frontier endpoint; sanity-check a few rows.
  If both are given, Ollama wins. The verdict cache key does not include the model, so switch
  models with `--no-cache` (or a separate `--cache` file) to avoid replaying another model's
  verdicts.
- `--pipeline <path>` pins the implementing pipeline(s) when auto-discovery gets it wrong. Discovery
  matches by name, then by output columns when the code abbreviates the name, so a folder run
  normally needs no pins
  (`--pipelines` and `--yml` are aliases for the same flag). Repeatable (`--pipeline a --pipeline b`)
  to name the exact set of pipelines that implement one spec; for a bronze/Cleansed spec their
  columns are unioned before diffing (the per-pipeline action-filter check is skipped then), for
  a Presented dim/fact each pinned pipeline is diffed separately (same as auto-discovery, but only
  over the pins). Single spec only.
  Each value can be the `.pipeline.yml`, the `.py` transform, or the bare stem
  (e.g. `--pipeline fact_stocksite`); a `.py`/stem resolves to the same-named `.pipeline.yml`
  across the `--repo` roots. A value that resolves to nothing warns and is ignored.
  Use this when the spec's table name differs from the code's (e.g. spec `fact_stock_site`
  vs pipelines `fact_stocksite` / `fact_stocksite_OBI`): the underscore mismatch makes
  auto-discovery match the wrong `fact_stock_site_*` derived/agg pipelines, so pin the real ones.

## What it detects
Deterministic: MISSING_TABLE, MISSING_COLUMN, EXTRA_COLUMN, CASE_MISMATCH, TYPE_MISMATCH,
RENAME_MISMATCH, FILTER_MISMATCH, KEY_DRIFT (heuristic), SOURCE_MISSING, SOURCE_EXTRA,
SOURCE_INLINE, JOIN_TYPE_DRIFT, and INTEGRATED_LINEAGE (spec-internal). Column matching is
case-insensitive: a name that matches except for case is a low-severity CASE_MISMATCH, not a
MISSING + EXTRA pair. `slot`/`submission` are framework partition columns (produced via a
lakeLocation path segment / transform arg, not `schema.columns`), so they are never flagged
MISSING or EXTRA. LLM (with `--profile`/`--ollama-model`):
TRANSFORM_DRIFT and JOIN_CONDITION_DRIFT, plus TRANSFORM_UNVERIFIED (low) where the spec defines
logic but no per-column code expression was captured (comparing against nothing is not drift). For
Integrated fields whose spec bundles per-banner branches (`//ATG … //SAP …`), only the branch
matching the pipeline's source system is compared. For bronze specs, pairing is by output-column
Jaccard; the report prints the paired pipeline + score, and top candidates when no pair clears
the threshold, so a wrong or missing pair is visible.

## Corrected layer workbook
With `--out`, the tool writes one corrected workbook per declared relation under
`<out-dir>/corrected/`. The selected Bronze, Silver, Gold, or Lite Gold workbook is copied at the OOXML
package level. Queries, validation, relationships, styles, and unused sheets remain intact. The writer
clears every prefilled Attributes row and emits the code-corrected column set. Metadata without a
code equivalent is preserved from the input specification.

A confidently paired relation is derived from its implementation with the code-authoritative
derivation (`resolve_start_mode.py`), so its corrected workbook holds every column, type, union branch,
and framework column the code produces, under the physical table name. Served views also carry an
authoring plan that `contract-to-dbt` compiles. `<out-dir>/run-summary.md` lists every output relation
with its `correction_source` and `authoring`; `--run-log <file>` appends one line per run.
Layer-template outputs record `workbook_interface: layer-v1`, `template_kind`, and `target_layer`.
Legacy transition-template outputs record `workbook_interface: transition-v1` plus their header and
attributes sheet names. Derived mappings become Gold because the V1 migration does not populate
Silver; downstream dbt generation therefore uses `models/gold/`.

RETYPE and RECASE use the code value. REMOVE drops the obsolete field. ADD includes the code field.
The manifest and drift report retain the inconsistency, its old value, and its code value.

Reconciliation treats the code as truth, so it runs only on a confident pairing (match score over a
bar and no FILTER_MISMATCH for bronze; a resolved served view for a dim). When the implementing code
cannot be confidently identified (low-confidence pair, wrong-event filter mismatch, no served view,
no pipeline), the corrected spec is instead a faithful echo of the source spec (every column kept,
nothing dropped or invented), with the reason in the `Comments` column. This stops a mispaired or
unresolved run from silently deleting real columns or ballooning the spec.

## Mapping document manifests

The default drift run writes one layer workbook
for each declared relation and records them in `document.outputs.json`. The manifest records the input
hash, declared catalog/schema/table, materialisation, row counts, and inconsistency summary. It sets
`code_authoritative: true` and keeps `review_summary` empty. `dependencies`
lists generated relations referenced by an output. `external_sources` lists referenced leaves that this
run does not generate. The relation stored in each workbook is the declared relation. A filename hash is
used only when two relations would otherwise collide on disk.

`run_mapping_directory(input_dir, template, out_dir=...)` writes `directory.outputs.json`. It groups
relations by case-insensitive declared identity and a normalised relation graph, coalesces equal copies,
reports differing graphs as `human_review_required`, and records documents that failed to parse without
stopping the rest of the directory. Findings remain in `review_items` and `inconsistency_summary`.
The status is `canonical_specs_ready` unless an input fails to parse. A parse failure makes the status
`incomplete`.

`fixtures/production_corpus_snapshot.json` is a customer-scrubbed structural acceptance record. CI
checks its public counts and shape. Machines with the private corpus also compare a live run with the
snapshot. The file contains no source filenames, relation names, or field content.

## Legacy compatibility APIs

The commands below remain for existing saved runs. The default skill does not invoke them, and they
are not part of the specification-to-dbt pipeline described above.

### Reviewed-manifest finalisation

Use this path only when no approved portable mapping exists. After the coding agent has authored and
verified the dbt estate, generate the final Excel specifications in two stages:

```bash
python finalize_code_specs.py prepare \
  reviewed.outputs.json contract-manifest.json target/manifest.json authoring-packet.json

# A coding assistant reads the packet, the original specs, and the final SQL. It writes
# authoring.json with a decision and rationale for every semantic row.

python finalize_code_specs.py render \
  reviewed.outputs.json contract-manifest.json target/manifest.json \
  authoring.json final-specs/
```

The renderer selects `bronze_template.xlsx`, `silver_template.xlsx`, `gold_template.xlsx`, or
`lite_gold_template.xlsx` from the original relation kind. It refuses the suggestion packet and
accepts only a completed coding-agent authoring manifest whose input hashes still match.

Every original field must be translated into a final field or receive an agent-authored removal
disposition in the sidecar evidence. The renderer writes one workbook per final relation and records
its template kind in the manifest. The template supplies formatting and lookup values only. The
workbook contains exactly the authored final columns, including only `Meta_*` fields declared by the
final dbt schema. The renderer
checks coverage, verifies visible target columns and types against the enforced dbt manifest, and
deduplicates semantically identical source workbooks. Deterministic code extracts and verifies facts.
It does not choose ambiguous mappings, descriptions, or transformations.

The original Version rows are carried forward and followed by the code-matching revision. Query
lookup values remain in the selected workbook package. Source metadata, version history, banner
coverage, relation logic, and review markers are carried into the layer template.
The renderer also carries source variants, iServer codes, banner coverage, update frequency,
ownership, and permission metadata into the current Header shape. Deprecated tabs, legacy temporary
table labels, generic implementation comments, and placeholder lookup values fail the final pass.

Rendering also checks specification quality: exact final SQL expressions, explicit nullable and PII
values, dbt DQ-test coverage, business descriptions, unique contributor rows, and one populated Header
row per source relation. Generic descriptions, placeholder source labels, code-like descriptions,
blank-linked formulas, or transformation drift stop the render.

When code does not declare a Unity Catalog target schema, the workbook displays
`TBD_NEEDS_REVIEW`. The parser treats it as an unresolved blank schema, the sidecar records the review
state, and the final manifest reports `review_required`; the marker is never a deployable namespace.

### Approved mapping regeneration

`regenerate_code_specs.py` regenerates the layer-template workbooks from a portable approved mapping.
The mapping stores repository IDs and relative paths. Existing automated runs may continue using it.

For an approved PII consolidation, a mapping entry sets `source_variant: pii`, `publish_relation` to
the plain V2 schema relation, and `retired_relations` to the V1 non-PII objects retained only for
reconciliation and consumer repointing. The PII relation remains the sole conversion input.

This command is the normal repeatable path. It reads live implementation files and the original
specifications. Prior generated workbooks and the earlier dbt authoring project are not inputs. The
output manifest records the selected implementation and the source of each field's type, transform,
nullability, key, PII value, and Unity Catalog tags. Derived, transformed, or multi-source outputs do
not inherit PII before D78 is agreed. It refuses changed repository commits, implementation files, or
source specifications. Reapprove the mapping when live code changes.

The manifest also carries checksum-verified authoring plans when the approved code can be represented
faithfully. Supported plans include direct source or dependency projections, single-dependency
embedded SQL with deduplication, two-stage SQL, multi-branch unions with lookups and framework fields,
and structured joins. If approved Python calls `spark.sql()` or `deduplicate_by_slot()` and specialised
extraction cannot represent its logic, regeneration emits no generic identity plan.

## Genie Code runner (hybrid SQL AI + agent)
For large runs the LLM transform checks are split so no single step hits the Genie 900s notebook-run
cap:

- `--concurrency N` (N>1) sends transform judgments through SQL `ai_query` in parallel.
- The coding agent reviews only `unsure` helper-chain columns.
- Run this path as a serverless **job** with `databricks jobs submit` on
  `drift_detector_notebook`. The job has no 900-second notebook limit.
- Supply the repository roots in the comma-separated `repo` widget.
- `--agent` makes the coding agent (Genie Code, or a local worker) the judge: uncached judgments
  are written to `pending.json`; the agent resolves them into `.drift_cache.json`; re-running merges
  them. The verdict cache IS the agent's answers, so a rerun is instant and the residue shrinks to
  zero. Agent mode also emits `report.review.html` for exporting `decisions.json`. `skill/SKILL.md`
  covers initial and finish modes; `drift_query.py` gives the agent bounded
  (`index` / `item` / `grep`) reads so it never fights output truncation.
- Everything lives in the workspace (not `/tmp`): the job and the agent are separate contexts.
- A rerun reuses the workdir cache, so clear `.drift_cache.json` first for a genuinely fresh run
  (otherwise SQL AI resolves everything from cache and the agent gets no residue).

The single-process paths still work for local use: `--profile <databricks> --warehouse-id <id>`
(one SQL statement per judgment) or `--ollama-model <name>` (local, free, private).

## Deploy the job with DAB

Deploy the serverless job into a selected workspace:

    databricks bundle validate --strict -t dev --profile <profile>
    databricks bundle deploy -t dev --profile <profile>

Run it with workspace paths for the spec and code repositories:

    databricks bundle run spec_drift_detector -t dev --profile <profile> --params \
      spec=/Workspace/path/to/spec.xlsx,repo=/Workspace/path/to/Ingestion,warehouse_id=<warehouse-id>

`repo` accepts comma-separated workspace paths when the implementation spans multiple repositories.
The local bundle commands use the selected profile. The notebook uses its ambient job identity.
The deployed job defaults to the `Fact_Stock_Site.xlsx` test run against the Nucleus and Security
workspace folders, writing results under `/Workspace/Users/<you>/kf-drift-run-fact`. Override any
parameter in the Jobs UI or with `--params`.

## Deploy the skill
    bash skill/build.sh
    bash skill/package.sh /tmp/spec-drift-detector-skill.zip
    bash skill/install.sh --profile <profile> [user@email]

The installer uploads every file with `--format RAW`, so Python remains a workspace file. The archive
contains only `SKILL.md`, runtime scripts, requirements, and the drift-kind reference. It excludes
plans, specs, caches, internal reports, and local review output.

## Test
    pytest test_drift_detector.py -v
