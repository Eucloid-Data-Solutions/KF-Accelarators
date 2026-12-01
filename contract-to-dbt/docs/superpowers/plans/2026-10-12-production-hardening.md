# Mapping Factory Production Hardening Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the two-repository mapping factory repeatable for production code generation with default code drift, immutable review handoff, five-row full-graph sample validation, and accurate operator documentation.

**Architecture:** `spec-drift-detector` normalizes mappings, compares them with explicitly supplied repositories, and publishes proposed or reviewed manifests. `contract-to-dbt-skills` consumes either manifest state, generates stable dbt nodes, creates a deterministic sample plan, runs full dbt validation, and emits durable evidence. Existing modules remain the implementation surface; this plan adds only focused helpers and fixtures where current files cannot express the contract cleanly.

**Tech Stack:** Python 3.12, pytest, pandas/openpyxl, PyYAML, sqlglot, dbt-core/dbt-databricks, Databricks CLI/DABs, Genie Code CLI.

**Spec:** `docs/superpowers/specs/2026-10-12-production-hardening-design.md`

## Global Constraints

- Default drift requires one or more explicit readable implementation repositories.
- `--normalize-only` is the only repo-free normalization path.
- `--compatibility-report` is a deprecated alias for default drift in the first production-hardening release.
- Proposed manifests are immutable; review writes `reviewed.outputs.json`.
- Review completion never prevents contract-to-dbt code generation or execution.
- Full relation identity controls dbt node IDs and published names.
- Five deterministic rows per external source are mandatory for production acceptance.
- Sample domains come from contract relationships and lineage, never field-name suffixes.
- Tests are omitted only when selected specification metadata already marks the rule unresolved.
- Real-data reconciliation, business metric comparison, and deployment policy remain out of scope.
- Never create git tags.
- Ask for the Databricks profile before every live Databricks workflow; use `vm` only when the user selects it.
- Preserve exact workbook formatting through the existing OOXML writer.
- Reuse existing parser, writer, emitter, verdict, and installer paths before adding code.

## Review Focus

- **Mixed current and history sources:** five rows must join without null-producing domain mismatches; covered in Task 6.
- **One logical key used by both relationships and independent union branches:** relationships share values while independent unique branches remain disjoint; covered in Task 6.
- **Directory with valid, duplicate, conflicting, and invalid documents together:** outputs and failures remain explicit with no false complete status; covered in Tasks 1 and 4.
- **Review rerun and replay:** proposed manifests remain byte-stable, repeated decisions are idempotent, and reviewed generation updates the same dbt nodes; covered in Tasks 2 and 5.
- **CLI mode confusion:** default, normalize-only, deprecated alias, and incompatible options select exactly one behavior; covered in Task 1.

## File map

### Drift repository

- `drift_detector.py`: CLI routing, mapping composition, summaries, reviewed-manifest writer.
- `build_review_notebook.py`: native notebook render/install and mapping-mode review invocation.
- `test_drift_detector.py`: CLI, manifests, directory, decisions, corpus snapshot.
- `test_review_notebook.py`: repo-free mapping notebook execution.
- `README.md`, `skill/SKILL.md`: public workflow and operator contract.
- `fixtures/production_corpus_snapshot.json`: customer-scrubbed 49/47/59 structural acceptance snapshot.

### Contract repository

- `scripts/run_mapping_document_e2e.py`: manifest selection, directory orchestration, repeat-run state and deltas.
- `verify-against-contract/scripts/author_lint.py`: executable manifest-driven lint CLI.
- `verify-against-contract/scripts/seed_sources.py`: source metadata extraction and sample SQL rendering.
- `verify-against-contract/scripts/sample_plan.py`: deterministic relationship and uniqueness domain planning.
- `scripts/run_live_demo.py`: durable sample-plan and validation evidence.
- `scripts/generate_dbt_bundle.py`: model-per-task DAB generation.
- `scripts/run_genie_cli_acceptance.py`: recorded profile verification.
- `tests/`: focused tests for every public interface above.
- `examples/current-mapping-document/`: portable current-format multi-relation input and expected manifests.
- `README.md`, stage `SKILL.md` files, examples, and references: one consistent production workflow.
- `docs/production-acceptance.md`: final reproducible acceptance record.

---

### Task 1: Make code comparison the default drift operation

**Repository:** `/Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e`

**Files:**
- Modify: `drift_detector.py:3669-3995`
- Modify: `test_drift_detector.py:1110-1260`
- Modify: `README.md:8-45`
- Modify: `skill/SKILL.md:38-105`

**Interfaces:**
- Consumes: one mapping file or directory, repeatable explicit repo roots, existing `_run_specs()`, `run_mapping_document()`, and `run_mapping_directory()`.
- Produces: `run_default_drift(args) -> dict`, `run_normalize_only(args) -> dict`, and one manifest-centered default CLI behavior.

- [ ] **Step 1: Write failing CLI mode tests**

Add these tests beside `test_cli_defaults_to_document_manifests_for_file_and_directory_inputs`:

```python
def test_default_drift_requires_explicit_repo(tmp_path, capsys):
    source = _presented_fixture(tmp_path / "input.xlsx", presented_table="Dim_Campaign",
                                view_table="dim_campaign")
    with pytest.raises(SystemExit) as error:
        dd.main([str(source), "--out", str(tmp_path / "run")])
    assert error.value.code == 2
    assert "at least one --repo" in capsys.readouterr().err


def test_default_drift_rejects_missing_repository_before_processing(tmp_path, capsys):
    source = _campaign_fixture(tmp_path / "campaign.xlsx")
    with pytest.raises(SystemExit) as error:
        dd.main([str(source), "--repo", str(tmp_path / "missing"),
                 "--out", str(tmp_path / "run")])
    assert error.value.code == 2
    assert "repository is not a readable directory" in capsys.readouterr().err


def test_normalize_only_is_repo_free(tmp_path):
    source = _presented_fixture(tmp_path / "input.xlsx", presented_table="Dim_Campaign",
                                view_table="dim_campaign")
    out = tmp_path / "run"
    assert dd.main([str(source), "--normalize-only", "--out", str(out)]) == 0
    assert (out / "document.outputs.json").is_file()


def test_compatibility_report_is_deprecated_alias_for_default(tmp_path, monkeypatch, capsys):
    source = _campaign_fixture(tmp_path / "campaign.xlsx")
    repo = tmp_path / "repo"
    repo.mkdir()
    calls = []
    monkeypatch.setattr(dd, "run_default_drift", lambda args: calls.append(args) or {"manifest": "m"})
    assert dd.main([str(source), "--repo", str(repo), "--compatibility-report",
                    "--out", str(tmp_path / "run")]) == 0
    assert len(calls) == 1
    assert "deprecated" in capsys.readouterr().err.casefold()


@pytest.mark.parametrize("arguments", [
    ["--normalize-only", "--agent"],
    ["--normalize-only", "--apply", "decisions.json"],
    ["--normalize-only", "--pipeline", "orders"],
])
def test_normalize_only_rejects_drift_options(tmp_path, arguments, capsys):
    source = _campaign_fixture(tmp_path / "campaign.xlsx")
    with pytest.raises(SystemExit):
        dd.main([str(source), "--out", str(tmp_path / "run"), *arguments])
    assert "normalize-only" in capsys.readouterr().err
```

- [ ] **Step 2: Run the mode tests and verify they fail**

Run:

```bash
cd /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e
pytest -q test_drift_detector.py -k 'default_drift_requires or normalize_only or compatibility_report_is_deprecated'
```

Expected: failures because `--normalize-only` and `run_default_drift` do not exist and default mode accepts no repo.

- [ ] **Step 3: Extract the existing code-comparison body**

Move the code after the current `if not args.compatibility_report: ... return 0` branch into this existing-module helper without changing its comparison or rendering logic:

```python
def run_default_drift(args) -> dict:
    specs = _input_specs(args.spec)
    ymls = _resolve_pinned_ymls(args.yml or [], args.repo)
    cache, client, pending, parallel = _comparison_client(args)
    comparison = _run_specs(specs, args.repo, ymls, client, cache)
    all_items = rank_review_items(comparison["all_items"])
    _persist_judgments(args, pending, cache, parallel)
    _render_compatibility_report(args, comparison, all_items)

    template = args.campaign_template or default_mapping_template()
    out_dir = _mapping_out_dir(args.spec, args.out)
    manifest = (run_mapping_document(args.spec, template, out_dir=out_dir, review_items=all_items)
                if os.path.isfile(args.spec)
                else run_mapping_directory(args.spec, template, out_dir=out_dir,
                                           review_items=all_items))
    return manifest


def run_normalize_only(args) -> dict:
    template = args.campaign_template or default_mapping_template()
    out_dir = _mapping_out_dir(args.spec, args.out)
    return (run_mapping_document(args.spec, template, out_dir=out_dir)
            if os.path.isfile(args.spec)
            else run_mapping_directory(args.spec, template, out_dir=out_dir))
```

The named helpers `_input_specs`, `_resolve_pinned_ymls`, `_comparison_client`,
`_persist_judgments`, `_render_compatibility_report`, and `_mapping_out_dir` are extractions of the
corresponding existing blocks in `main()`. They accept the existing argparse namespace and return the
same values those blocks already compute. Do not create a second comparison implementation.

- [ ] **Step 4: Replace CLI routing and help text**

Add `--normalize-only`, retain the alias, require repos for default drift, list Derived inputs, and
reject incompatible combinations:

```python
ap.add_argument("--normalize-only", action="store_true",
                help="convert supported mappings to current canonical workbooks without code comparison")
ap.add_argument("--compatibility-report", action="store_true",
                help="deprecated alias for the default drift workflow")

args = ap.parse_args(argv)
if args.normalize_only:
    incompatible = [name for name, value in {
        "--agent": args.agent, "--apply": args.apply, "--pipeline": args.yml,
        "--profile": args.profile, "--ollama-model": args.ollama_model,
    }.items() if value]
    if incompatible:
        ap.error(f"--normalize-only cannot be combined with {', '.join(incompatible)}")
    result = run_normalize_only(args)
elif not args.repo:
    ap.error("default drift requires at least one --repo; use --normalize-only for format conversion")
else:
    invalid = [path for path in args.repo
               if not os.path.isdir(path) or not os.access(path, os.R_OK)]
    if invalid:
        ap.error(f"repository is not a readable directory: {invalid[0]}")
    if args.compatibility_report:
        print("warning: --compatibility-report is deprecated; code comparison is now the default",
              file=sys.stderr)
    result = run_default_drift(args)
print(f"wrote {result['manifest']}")
return 0
```

Change positional help to `.ods Bronze or .xlsx Cleansed, Presented, or Derived Mapping` and update
all epilog examples to show explicit `--repo` and work-directory output.

- [ ] **Step 5: Update the root and skill mode descriptions**

In `README.md` and `skill/SKILL.md`, lead with the default drift command and place normalization-only
after it. State that canonical conversion is an output of drift, not a competing default operation.

- [ ] **Step 6: Run focused and full drift tests**

Run:

```bash
pytest -q test_drift_detector.py -k 'default_drift_requires or normalize_only or compatibility_report_is_deprecated or document_review_item'
pytest -q
git diff --check
```

Expected: all 253 existing tests plus the new mode tests pass; adjust the expected total to the actual
collected count.

- [ ] **Step 7: Commit the drift CLI change**

```bash
git add drift_detector.py test_drift_detector.py README.md skill/SKILL.md
git commit -m "feat: make code drift the default workflow"
```

### Task 2: Publish immutable reviewed manifests and fix the native notebook handoff

**Repository:** `/Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e`

**Files:**
- Modify: `drift_detector.py:499-587`
- Modify: `build_review_notebook.py:75-125,235-265`
- Modify: `test_drift_detector.py:1740-1835`
- Modify: `test_review_notebook.py:16-95`

**Interfaces:**
- Consumes: proposed `document.outputs.json` or `directory.outputs.json` plus a decisions object.
- Produces: `apply_document_decisions(manifest_path, decisions, output_manifest=None) -> dict` and `<workdir>/reviewed.outputs.json` without modifying the proposed manifest.

- [ ] **Step 1: Write failing immutable-manifest tests**

Replace the mutation-oriented test with explicit before/after assertions and add idempotency:

```python
def test_apply_document_decisions_preserves_proposed_manifest_and_writes_reviewed_manifest(tmp_path):
    run = dd.run_mapping_document(
        str(_presented_fixture(tmp_path / "input.xlsx", presented_table="Dim_Campaign",
                               view_table="dim_campaign")),
        str(_template()), out_dir=str(tmp_path / "run"))
    proposed = Path(run["manifest"])
    before = proposed.read_bytes()

    reviewed = dd.apply_document_decisions(str(proposed), {"decisions": {}})

    assert proposed.read_bytes() == before
    assert Path(reviewed["manifest"]).name == "reviewed.outputs.json"
    assert Path(reviewed["manifest"]).is_file()
    assert reviewed["source_manifest"] == str(proposed)
    assert len(reviewed["outputs"]) == 2


def test_replaying_same_document_decisions_is_idempotent(tmp_path):
    run, decisions = _reviewable_document_run(tmp_path)
    first = dd.apply_document_decisions(run["manifest"], decisions)
    first_bytes = Path(first["manifest"]).read_bytes()
    second = dd.apply_document_decisions(run["manifest"], decisions)
    assert Path(second["manifest"]).read_bytes() == first_bytes
    assert [Path(item["spec"]).read_bytes() for item in second["outputs"]] == [
        Path(item["spec"]).read_bytes() for item in first["outputs"]]


def test_directory_decisions_write_one_reviewed_manifest_without_mutating_proposed(tmp_path):
    run, decisions = _reviewable_directory_run(tmp_path)
    proposed = Path(run["manifest"])
    before = proposed.read_bytes()
    reviewed = dd.apply_document_decisions(str(proposed), decisions)
    assert proposed.read_bytes() == before
    assert Path(reviewed["manifest"]).name == "reviewed.outputs.json"
    assert len(reviewed["outputs"]) == len(run["outputs"])


@pytest.mark.parametrize("defect", ["missing_fingerprint", "wrong_fingerprint", "unknown_id"])
def test_document_decisions_reject_stale_or_unknown_records(tmp_path, defect):
    run, decisions = _reviewable_document_run(tmp_path)
    if defect == "missing_fingerprint":
        decisions.pop("review_fingerprint")
    elif defect == "wrong_fingerprint":
        decisions["review_fingerprint"] = "stale"
    else:
        decisions["decisions"]["unknown-relation-scoped-id"] = {"verdict": "accept"}
    with pytest.raises(ValueError, match="fingerprint|finding ID"):
        dd.apply_document_decisions(run["manifest"], decisions)
```

Add the helper in the test file using the existing `_campaign_datetime_source`, `ReviewItem`, and
`run_mapping_document` fixtures. It must return one accepted and one deferred relation-scoped item so
the reviewed summary is exercised. Extend the existing rejection test to assert its current value and
note survive in the new reviewed workbook and that `review_summary.rejected` increments.

- [ ] **Step 2: Run the decision tests and verify mutation is exposed**

Run:

```bash
pytest -q test_drift_detector.py -k 'preserves_proposed_manifest or replaying_same_document'
```

Expected: failure because `apply_document_decisions()` rewrites the input manifest and returns its path.

- [ ] **Step 3: Write a separate reviewed manifest**

Change the public function as follows. Its existing output loop already handles either top-level
manifest shape, so do not retain the runner's per-document `approved.outputs.json` composition:

```python
def apply_document_decisions(manifest_path: str, decisions: dict,
                             output_manifest: str | None = None) -> dict:
    with open(manifest_path, encoding="utf-8") as handle:
        manifest = json.load(handle)
    output_manifest = output_manifest or os.path.join(
        os.path.dirname(manifest_path), "reviewed.outputs.json")
    reviewed_dir = os.path.join(os.path.dirname(output_manifest), "reviewed")
    # Reuse the existing split, per-relation application, and workbook writer.
    result = {
        **manifest,
        "schema_version": 1,
        "source_manifest": os.path.abspath(manifest_path),
        "outputs": outputs,
        "review_summary": _review_summary_from_split(items, split),
    }
    with open(output_manifest, "w", encoding="utf-8") as handle:
        json.dump(result, handle, indent=2)
        handle.write("\n")
    return {**result, "manifest": output_manifest}
```

Extract `_review_summary_from_split(items, split) -> dict[str, int]` beside the function. It must
count proposal, human-review-required, deferred, accepted, and rejected from each item's effective
decision state. Do not derive unresolved counts from parser warnings alone.

Before applying any decision, require the decisions document's `review_fingerprint` to equal the
proposed manifest's `review_fingerprint`; reject missing or mismatched fingerprints with `ValueError`
instead of applying partial stale decisions. Reject unknown finding IDs and IDs whose complete
relation-scoped item is absent. Add `review_fingerprint` to `_write_mapping_manifest()` using the
existing `review_fingerprint()` helper.

- [ ] **Step 4: Make mapping notebook repos optional and use the returned reviewed manifest**

Change the builder parser and mapping branch:

```python
parser.add_argument("--repo", action="append", default=[])

if os.path.exists(mapping_manifest):
    reviewed_manifest = os.path.join(workdir, "reviewed.outputs.json")
    output_doc = dd.apply_document_decisions(
        mapping_manifest, decision_doc, output_manifest=reviewed_manifest)
    manifest = output_doc["manifest"]
    outputs = [output["spec"] for output in output_doc["outputs"]]
else:
    if not repos:
        raise ValueError("compatibility review requires at least one repository")
    # Keep the existing legacy apply invocation.
```

Do not rerun code comparison from the mapping branch. The proposed manifest already contains its
relation-scoped findings.

- [ ] **Step 5: Add executable notebook-builder tests**

Add:

```python
def test_mapping_notebook_renders_without_repo(tmp_path):
    result = subprocess.run([
        sys.executable, str(SCRIPT), "--workdir", str(tmp_path / "run"),
        "--spec", str(tmp_path / "input.xlsx"), "--scripts-dir", str(ROOT), "--render-only",
    ], text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    assert "reviewed.outputs.json" in result.stdout
    assert "output_manifest=reviewed_manifest" in result.stdout


def test_compatibility_notebook_requires_repo_only_when_no_mapping_manifest(tmp_path):
    source = _load_builder().render_review_notebook(
        str(tmp_path), "spec.xlsx", [], str(ROOT), "")
    assert "compatibility review requires at least one repository" in source
```

- [ ] **Step 6: Run focused and full drift tests**

```bash
pytest -q test_drift_detector.py -k 'document_decisions or review_summary or review_fingerprint'
pytest -q test_review_notebook.py
pytest -q
git diff --check
```

- [ ] **Step 7: Commit the review handoff**

```bash
git add drift_detector.py build_review_notebook.py test_drift_detector.py test_review_notebook.py
git commit -m "fix: publish immutable reviewed mapping manifests"
```

### Task 3: Make drift summaries and corpus evidence portable

**Repository:** `/Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e`

**Files:**
- Modify: `drift_detector.py:499-538,782-850`
- Modify: `test_drift_detector.py:1735-1910,2035-2095`
- Create: `fixtures/production_corpus_snapshot.json`
- Modify: `README.md:110-126`

**Interfaces:**
- Consumes: relation-scoped `ReviewItem` objects and directory composition results.
- Produces: `_review_summary(items, decisions=None) -> dict[str, int]`, complete per-output and top-level summaries, explicit directory status, and a customer-scrubbed structural snapshot.

- [ ] **Step 1: Write failing review-summary tests**

Add:

```python
def test_mapping_manifest_summarises_relation_scoped_proposals_and_reviews(tmp_path):
    source = _campaign_fixture(tmp_path / "campaign.xlsx")
    relation = dd.document_relations(dd.parse_mapping_document(str(source)))[0]
    relation_name = ".".join(filter(None, dd.relation_identity(relation)))
    proposal = dd.ReviewItem(
        "proposal", "TYPE_MISMATCH", "medium", "deterministic", "all", "Cleansed",
        "CreatedDateTime", "datetime", "timestamp", "", dd.Proposal(
            "CreatedDateTime", "timestamp", "RETYPE", "datetime", spec_type="datetime"),
        str(source), relation_name)
    review = dd.ReviewItem(
        "review", "HUMAN_REVIEW_REQUIRED", "medium", "deterministic", "all", "Cleansed",
        "", "", "", "ambiguous source", None, str(source), relation_name)

    result = dd.run_mapping_document(str(source), str(_template()), out_dir=str(tmp_path / "run"),
                                     review_items=[proposal, review])
    assert result["review_summary"] == {
        "proposal": 1, "human_review_required": 1, "deferred": 0,
        "accepted": 0, "rejected": 0,
    }
    assert result["outputs"][0]["review_summary"] == result["review_summary"]
```

Add a directory status test:

```python
def test_directory_with_parse_failure_is_incomplete_but_preserves_successes(tmp_path):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    _presented_fixture(inputs / "valid.xlsx", presented_table="Dim_Campaign",
                       view_table="dim_campaign")
    (inputs / "invalid.xlsx").write_bytes(b"not an xlsx")
    result = dd.run_mapping_directory(str(inputs), str(_template()), out_dir=str(tmp_path / "run"))
    assert result["status"] == "incomplete"
    assert len(result["outputs"]) == 2
    assert result["failures"][0]["path"].endswith("invalid.xlsx")
```

- [ ] **Step 2: Run summary tests and verify they fail**

```bash
pytest -q test_drift_detector.py -k 'summarises_relation_scoped or parse_failure_is_incomplete'
```

Expected: missing top-level summary and status; per-output proposal count is zero.

- [ ] **Step 3: Add one summary reducer and use it everywhere**

Add beside `_item_to_dict`:

```python
REVIEW_COUNTS = ("proposal", "human_review_required", "deferred", "accepted", "rejected")


def _review_summary(items: list[ReviewItem], decisions: dict | None = None) -> dict[str, int]:
    counts = {name: 0 for name in REVIEW_COUNTS}
    decisions = decisions or {}
    for item in items:
        verdict = (decisions.get(item.id) or {}).get("verdict")
        if verdict == "accept":
            counts["accepted"] += 1
        elif verdict == "reject":
            counts["rejected"] += 1
        elif verdict == "defer":
            counts["deferred"] += 1
        elif item.kind == "HUMAN_REVIEW_REQUIRED" or item.proposal is None:
            counts["human_review_required"] += 1
        else:
            counts["proposal"] += 1
    return counts
```

In `_write_mapping_manifest`, filter items by exact relation and source before computing each output's
summary. Add the aggregate summary and `review_fingerprint` to the payload. In directory mode, compute
the aggregate from all emitted review items and add:

```python
"status": "incomplete" if failures else (
    "review_required" if any(review_summary[name]
                             for name in ("proposal", "human_review_required", "deferred"))
    else "canonical_specs_ready"),
"review_summary": review_summary,
```

Conflicts count as human-review-required items with stable relation-scoped IDs rather than living only
in a separate uncounted list.

- [ ] **Step 4: Add the portable structural snapshot**

Create `fixtures/production_corpus_snapshot.json` with no filenames, relations, or field content:

```json
{
  "schema_version": 1,
  "physical_documents": 49,
  "logical_documents": 47,
  "relation_count": 59,
  "mapping_rows": 1140,
  "materializations": {"table": 1, "view": 58}
}
```

Extract the structural projection in the test:

```python
def _corpus_shape(result):
    materializations = Counter(output["materialization"] for output in result["outputs"])
    return {
        "schema_version": 1,
        "physical_documents": result["physical_documents"],
        "logical_documents": result["logical_documents"],
        "relation_count": len(result["outputs"]),
        "mapping_rows": result["mapping_rows_emitted"],
        "materializations": dict(sorted(materializations.items())),
    }


def test_checked_in_corpus_shape_is_customer_scrubbed():
    snapshot = json.loads((Path(__file__).parent / "fixtures/production_corpus_snapshot.json").read_text())
    assert snapshot == {
        "schema_version": 1, "physical_documents": 49, "logical_documents": 47,
        "relation_count": 59, "mapping_rows": 1140,
        "materializations": {"table": 1, "view": 58},
    }
```

Update the optional real-corpus test to assert `_corpus_shape(result) == snapshot`. CI always checks
the snapshot schema; machines with the corpus also check the live projection.

- [ ] **Step 5: Define manifest fields in README**

Document `dependencies` as generated relations, `external_sources` as non-generated leaves, directory
status semantics, complete review counts, and the structural snapshot's portable-versus-local role.

- [ ] **Step 6: Run focused and full drift tests**

```bash
pytest -q test_drift_detector.py -k 'review_summary or directory_with_parse_failure or corpus_shape or real_campaign_corpus'
pytest -q
git diff --check
```

- [ ] **Step 7: Commit summaries and snapshot**

```bash
git add drift_detector.py test_drift_detector.py fixtures/production_corpus_snapshot.json README.md
git commit -m "fix: make drift manifests production evidence"
```

### Task 4: Connect the generic runner and author lint CLI

**Repository:** `/Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e`

**Files:**
- Modify: `scripts/run_mapping_document_e2e.py:86-321`
- Modify: `verify-against-contract/scripts/author_lint.py:1-128`
- Modify: `tests/test_mapping_document_e2e.py:240-360`
- Modify: `tests/test_author_lint.py:1-125`
- Modify: `tests/test_package_content.py`
- Modify: `author-dbt-model/SKILL.md:13-24,50-92`
- Modify: `contract-to-dbt/SKILL.md:28-69`

**Interfaces:**
- Consumes: a current workbook or directory, a proposed `document.outputs.json` or
  `directory.outputs.json`, or a `reviewed.outputs.json`; a contract manifest; and an authored
  manifest.
- Produces: `_select_mapping_input(input_path, drift_repo, drift_out) -> tuple[Path, str]`, where the
  state is `current`, `proposed`, or `reviewed`; `lint_manifests(contract_manifest, authored_manifest)
  -> dict`; and an informational unresolved-review branch selected by
  `--proceed-as-supplied`.

- [ ] **Step 1: Write failing manifest-selection and proceed-as-supplied tests**

Extend `_options()` with `proceed_as_supplied=False` and add:

```python
def test_runner_accepts_proposed_manifest_and_proceeds_without_decisions(tmp_path):
    runner = _load_runner()
    mapping = _presented_workbook(tmp_path / "presented.xlsx")
    proposed = _mapping_manifest(tmp_path, mapping, reviewed=False)
    options = _options(tmp_path, apply_decisions=False)
    options.input = proposed
    options.proceed_as_supplied = True

    result = runner.run(options)

    assert result["selected_spec_state"] == "proposed"
    assert result["status"] == "review_required"
    assert result["dbt"]["parse_returncode"] == 0
    assert result["dbt"]["build_returncode"] == 0


def test_runner_accepts_reviewed_manifest_without_reapplying_decisions(tmp_path):
    runner = _load_runner()
    reviewed = _mapping_manifest(tmp_path, _presented_workbook(tmp_path / "input.xlsx"),
                                 reviewed=True)
    options = _options(tmp_path, apply_decisions=False)
    options.input = reviewed

    result = runner.run(options)

    assert result["selected_spec_state"] == "reviewed"
    assert result["manifest"] == str(reviewed.resolve())
    assert result["stage"] == "verified"


def test_runner_directory_input_uses_normalize_only_and_keeps_every_output(tmp_path, monkeypatch):
    runner = _load_runner()
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    _presented_workbook(inputs / "first.xlsx", relation_suffix="first")
    _presented_workbook(inputs / "second.xlsx", relation_suffix="second")
    options = _options(tmp_path, apply_decisions=False)
    options.input = inputs
    options.proceed_as_supplied = True
    commands = []
    real_run = runner._run
    monkeypatch.setattr(runner, "_run", lambda command, **kwargs:
                        commands.append(command) or real_run(command, **kwargs))

    result = runner.run(options)

    drift_command = next(command for command in commands if command[-2:] != ["dbt", "parse"]
                         and "drift_detector.py" in command[1])
    assert "--normalize-only" in drift_command
    assert len(result["canonical_specs"]) == 4


def test_incomplete_directory_manifest_records_selected_outputs_and_failures(tmp_path):
    runner = _load_runner()
    manifest = _incomplete_directory_manifest(tmp_path)
    options = _options(tmp_path, apply_decisions=False, authored=False)
    options.input, options.proceed_as_supplied = manifest, True
    result = runner.run(options)
    assert result["selected_outputs"] == json.loads(manifest.read_text())["outputs"]
    assert result["omitted_failures"] == json.loads(manifest.read_text())["failures"]
    assert result["status"] == "contracts_ready"
```

Implement `_mapping_manifest()` in the test with the sibling drift module's existing
`run_mapping_document()` helper. For `reviewed=True`, call `apply_document_decisions()` with an empty
decision set plus the proposed manifest's required `review_fingerprint`, and return its distinct
reviewed manifest. Extend the workbook fixture with `relation_suffix` so the directory case declares
four distinct relations rather than coalescing equal duplicates. Do not fabricate a second manifest
shape in the test.

- [ ] **Step 2: Run the runner tests and verify the missing paths**

```bash
pytest -q tests/test_mapping_document_e2e.py -k 'proposed_manifest or reviewed_manifest or directory_input'
```

Expected: failures because every new run invokes drift without `--normalize-only`, JSON manifests are
treated as spreadsheets, and unresolved review cannot proceed.

- [ ] **Step 3: Select mapping input by content and record the state**

Add these focused helpers and reuse `_manifest_outputs()`:

```python
def _manifest_state(path: Path, payload: dict) -> str:
    if path.name == "reviewed.outputs.json" or payload.get("source_manifest"):
        return "reviewed"
    return "proposed"


def _select_mapping_input(input_path: Path, drift_repo: Path,
                          drift_out: Path) -> tuple[Path, str]:
    if input_path.is_file() and input_path.suffix.casefold() == ".json":
        payload = json.loads(input_path.read_text())
        _manifest_outputs(input_path)
        return input_path.resolve(), _manifest_state(input_path, payload)
    _run([sys.executable, str(drift_repo / "drift_detector.py"), str(input_path),
          "--normalize-only", "--out", str(drift_out)])
    name = "document.outputs.json" if input_path.is_file() else "directory.outputs.json"
    return drift_out / name, "current"
```

Use the selected manifest in `_initial_state()`. Store `selected_spec_state`, the manifest fingerprint,
its review summary, selected outputs, omitted directory failures, and canonical workbook paths in
`state.json`. A proposed manifest with
unresolved items returns at `review_required` unless `--proceed-as-supplied` or `--apply-decisions` is
explicit. A reviewed or current manifest advances directly to contract parsing. Keep
`--apply-decisions` and `--proceed-as-supplied` mutually exclusive in `_arguments()`.

This normalization call is only for an already-current workbook entering the downstream contract
runner. The full migration flow runs default drift first, with explicit repositories, and passes its
proposed or reviewed manifest here.

- [ ] **Step 4: Write failing author-lint CLI tests**

Add manifest fixtures that use the real contract-manifest and authored-manifest shapes:

```python
def test_manifest_cli_writes_json_and_returns_zero_for_clean_models(tmp_path, capsys):
    contracts, authored = _manifest_pair(tmp_path, faithful=True)
    assert lint.main([str(contracts), str(authored)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report == {"models_checked": 1, "finding_count": 0, "findings": []}


def test_manifest_cli_returns_one_with_node_scoped_findings(tmp_path, capsys):
    contracts, authored = _manifest_pair(tmp_path, faithful=False)
    assert lint.main([str(contracts), str(authored)]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["findings"][0]["node_id"] == "nucleus__Email_event"
    assert {item["code"] for item in report["findings"]} >= {"missing-column"}


def test_bare_complex_output_requires_parser_or_reviewed_placeholder():
    contract = {"schema": [{"name": "events", "properties": [
        {"name": "attributes", "physicalType": "MAP<STRING,STRING>"}]}]}
    sql = "select attributes as attributes from {{ source('raw', 'events') }}"
    assert "untyped-complex" in {
        finding["code"] for finding in lint.lint_model(sql, contract, "events")}


def test_reviewed_complex_placeholder_is_allowed():
    contract = {"schema": [{"name": "events", "properties": [{
        "name": "attributes", "physicalType": "MAP<STRING,STRING>",
        "customProperties": [{"property": "x-needs-derivation", "value": "review deferred"}],
    }]}]}
    sql = "select cast(null as map<string,string>) as attributes"
    assert lint.lint_model(sql, contract, "events") == []


@pytest.mark.parametrize("which", ["contract", "authored"])
def test_manifest_cli_rejects_malformed_or_mismatched_manifests(tmp_path, which, capsys):
    contracts, authored = _manifest_pair(tmp_path, faithful=True)
    Path(contracts if which == "contract" else authored).write_text("{}")
    assert lint.main([str(contracts), str(authored)]) == 2
    assert "manifest" in capsys.readouterr().err.casefold()
```

- [ ] **Step 5: Add the minimal author-lint manifest CLI**

Reuse `emit-dbt-project/scripts/assemble_estate.py::_units()` for path resolution and node-ID
validation. Extend `lint_model()` with keyword-only `check_columns=True`, then add one adapter:

```python
def lint_manifests(contract_manifest: str, authored_manifest: str) -> dict:
    assemble = _load_assemble_estate()
    units = assemble._units(Path(contract_manifest), Path(authored_manifest))
    findings = []
    for contract, sql, staging in units:
        node_id = assemble.emit._node_id(contract)
        model_name = contract["schema"][0]["name"]
        materialization = _custom_property(contract, "x-materialization") or {}
        if materialization.get("mode") == "scd2":
            refs = set(_REF.findall(sql))
            if len(staging) != 1 or refs != set(staging):
                findings.append({"node_id": node_id, "code": "scd2-staging",
                                 "detail": "SCD2 requires one declared staging model "
                                           "referenced by the final model"})
            unit_findings = lint_model("\n".join(staging.values()), contract, model_name,
                                       check_columns=False)
        else:
            unit_findings = lint_model(sql, contract, model_name)
        findings.extend({"node_id": node_id, **finding} for finding in unit_findings)
    return {"models_checked": len(units), "finding_count": len(findings),
            "findings": findings}
```

In `lint_model()`, emit `untyped-complex` when a map, array, or struct output has neither a matching
`from_json` expression nor an explicit reviewed `cast(null as <type>)` placeholder backed by
`x-needs-derivation` or deferred review metadata. Keep the existing `complex-cast` finding for real
source values.

Add `main(argv=None) -> int` with two positional paths and optional `--out`. Print or write one JSON
object containing `models_checked`, `finding_count`, and `findings`. Return `0` for no findings, `1` for
lint findings, and argparse's `2` for malformed input. For SCD2 units, reuse the authored manifest's
existing staging map and the contract's `x-materialization` metadata: lint the typed staging
projection for casts and source use, and validate the final SQL's required `ref('eph_<name>')` and
`scd2()` call without demanding literal aliases for macro-generated history columns.

- [ ] **Step 6: Invoke author lint before assembly**

In the runner's `contracts_ready` branch, execute:

```python
lint_report = workdir / "author-lint.json"
lint_result = subprocess.run([
    sys.executable,
    str(Path(options.contract_repo) / "verify-against-contract/scripts/author_lint.py"),
    str(contract_manifest), str(authored), "--out", str(lint_report),
], text=True, capture_output=True)
if lint_result.returncode:
    raise RuntimeError(f"author lint failed ({lint_result.returncode}): "
                       f"{lint_result.stderr.strip() or lint_report.read_text()}")
state["author_lint"] = str(lint_report)
```

Record the lint report with `dbt_ready` evidence. It reports unresolved review metadata but never
treats that metadata as a lint finding.

- [ ] **Step 7: Correct the SCD2 skill instructions**

In both skill files, remove the earlier one-model CTE instruction. State one rule only: SCD2 authoring
produces an ephemeral typed staging file and a final incremental `scd2()` file, and the authored
manifest records both. Replace the per-model lint example with the exact two-manifest CLI command.
Add a package-content assertion that both skills say `TWO model files` and neither contains
`author ONE incremental model`.

- [ ] **Step 8: Run focused and full contract tests**

```bash
pytest -q tests/test_author_lint.py tests/test_mapping_document_e2e.py
pytest -q tests/test_package_content.py -k 'scd2 or package'
pytest -q
git diff --check
```

Expected: the new CLI, directory branch, reviewed input, and proceed-as-supplied path pass with no
regression in the existing suite.

- [ ] **Step 9: Commit the runner and lint connection**

```bash
git add scripts/run_mapping_document_e2e.py verify-against-contract/scripts/author_lint.py \
  tests/test_mapping_document_e2e.py tests/test_author_lint.py \
  author-dbt-model/SKILL.md contract-to-dbt/SKILL.md tests/test_package_content.py
git commit -m "feat: connect generic mapping runner and author lint"
```

### Task 5: Make proposed and reviewed contract runs idempotent

**Repository:** `/Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e`

**Files:**
- Modify: `scripts/run_mapping_document_e2e.py:135-321`
- Modify: `emit-dbt-project/scripts/emit.py:472-558`
- Modify: `emit-dbt-project/scripts/assemble_estate.py:37-96`
- Modify: `tests/test_mapping_document_e2e.py:240-390`
- Modify: `tests/test_emit.py:438-585`

**Interfaces:**
- Consumes: independent proposed or reviewed runs and an optional shared `--project-dir`.
- Produces: `emit.assemble_estate(...) -> dict`, `assemble_estate.py --report <path>`, a stable
  caller-selected dbt project, and `<workdir>/contract-sql-delta.json` for each run.

- [ ] **Step 1: Write failing shared-project revision tests**

Add one full proposed-to-reviewed test and one no-op replay test:

```python
def test_reviewed_revision_updates_same_nodes_without_duplicate_models(tmp_path):
    runner = _load_runner()
    proposed, reviewed = _proposed_and_reviewed_manifests(tmp_path)
    project = tmp_path / "shared-dbt"
    first_options = _options(tmp_path / "first", apply_decisions=False)
    first_options.input = proposed
    first_options.project_dir = project
    first_options.proceed_as_supplied = True
    first = runner.run(first_options)
    before = sorted(path.relative_to(project) for path in project.rglob("*.sql"))

    second_options = _options(tmp_path / "second", apply_decisions=False)
    second_options.input = reviewed
    second_options.project_dir = project
    second_options.authored_manifest = _reviewed_authored_manifest(tmp_path)
    second = runner.run(second_options)
    after = sorted(path.relative_to(project) for path in project.rglob("*.sql"))

    assert second["project"] == first["project"]
    assert after == before
    assert len({path.stem.casefold() for path in after}) == len(after)
    delta = json.loads(Path(second["delta_report"]).read_text())
    assert delta["added_nodes"] == []
    assert delta["changed_contracts"] == ["nucleus__Dim_Campaign"]
    assert delta["changed_sql"] == ["nucleus__Dim_Campaign"]


def test_replaying_same_manifest_and_sql_reports_unchanged_nodes(tmp_path):
    runner, manifest, authored, project = _completed_manifest_run(tmp_path)
    options = _options(tmp_path / "repeat", apply_decisions=False)
    options.input, options.authored_manifest, options.project_dir = manifest, authored, project
    repeated = runner.run(options)
    delta = json.loads(Path(repeated["delta_report"]).read_text())
    assert delta["added_nodes"] == delta["changed_contracts"] == delta["changed_sql"] == []
    assert delta["unchanged_nodes"]
```

- [ ] **Step 2: Run the revision tests and verify current short-circuits**

```bash
pytest -q tests/test_mapping_document_e2e.py -k 'reviewed_revision or replaying_same_manifest'
```

Expected: the runner deletes the supplied project or `assemble_estate()` returns no delta report.

- [ ] **Step 3: Make the project location explicit and preserve it**

Add `--project-dir` to `_arguments()`. Default it to `<workdir>/dbt`, resolve it, and reject a path
inside a generated contracts or evidence directory. Replace project deletion and forced new mode:

```python
project = Path(options.project_dir or workdir / "dbt").resolve()
project.mkdir(parents=True, exist_ok=True)
env = {**os.environ, "C2DBT_MODE": "update",
       "C2DBT_SOURCE_SCHEMA": options.source_schema}
```

Independent workdirs keep their own immutable evidence while both invocations update the same dbt
project. Do not add a second state-machine concept for revisions. Existing `--resume` continues only
an interrupted invocation.

- [ ] **Step 4: Write failing assembler delta tests**

Extend `test_reemit_same_table_is_idempotent` with exact contract and SQL changes:

```python
def test_repeat_assembly_updates_same_node_and_reports_delta(tmp_path):
    out = tmp_path / "project"
    first = _contract("main", "cleansed", "orders")
    emit.assemble_estate([(first, "select cast(1 as bigint) as id")], str(out))

    reviewed = _contract("main", "cleansed", "orders")
    reviewed["schema"][0]["properties"][0]["physicalType"] = "STRING"
    report = emit.assemble_estate(
        [(reviewed, "select cast(1 as string) as id")], str(out))

    assert report["added_nodes"] == []
    assert report["changed_contracts"] == ["cleansed__orders"]
    assert report["changed_sql"] == ["cleansed__orders"]
    assert [path.name for path in (out / "models").rglob("*.sql")] == ["cleansed__orders.sql"]
    manifest = json.loads((out / "contract-manifest.json").read_text())
    assert [entry["node_id"] for entry in manifest].count("cleansed__orders") == 1
```

- [ ] **Step 5: Return the delta from the existing assembly path**

In `emit.py`, use canonical JSON plus `hashlib.sha256()` to fingerprint each selected contract and its
model/staging SQL. Compare those values with the existing `contract-manifest.json` entries before
replacement. Extend, rather than replace, each manifest entry with `contract_fingerprint` and
`sql_fingerprint`. Return:

```python
report = {
    "schema_version": 1,
    "added_nodes": sorted(added),
    "changed_contracts": sorted(contract_changes),
    "changed_sql": sorted(sql_changes),
    "unchanged_nodes": sorted(unchanged),
    "untouched_existing_nodes": sorted(existing_nodes - selected_nodes),
}
```

Do not change the existing full-relation identity, equality, or conflict checks. Never suffix a
conflicting name. Equal relations still coalesce to one entry.

- [ ] **Step 6: Expose `--report` through the sole assembly command**

Extend `assemble_estate.py` to accept `--report <path>` after its existing arguments, write the
returned JSON with a trailing newline, and leave stdout human-readable. Use `argparse` so `--help`
exits successfully while retaining the existing positional arguments. The runner always supplies
`<workdir>/contract-sql-delta.json`, records it with `dbt_ready` evidence, and stores its path as
`state["delta_report"]`.

- [ ] **Step 7: Run focused and full tests**

```bash
pytest -q tests/test_emit.py -k 'repeat_assembly or reemit_same_table'
pytest -q tests/test_mapping_document_e2e.py -k 'reviewed_revision or replaying_same_manifest'
pytest -q
git diff --check
```

- [ ] **Step 8: Commit repeat-run support**

```bash
git add scripts/run_mapping_document_e2e.py emit-dbt-project/scripts/emit.py \
  emit-dbt-project/scripts/assemble_estate.py tests/test_mapping_document_e2e.py tests/test_emit.py
git commit -m "feat: update stable dbt nodes across reviewed revisions"
```

### Task 6: Build deterministic five-row sample domains

**Repository:** `/Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e`

**Files:**
- Create: `verify-against-contract/scripts/sample_plan.py`
- Create: `tests/test_sample_plan.py`
- Create: `tests/fixtures/sample-plan-59-model.json`
- Modify: `verify-against-contract/scripts/seed_sources.py:22-213,303-490`
- Modify: `verify-against-contract/scripts/verdict.py`
- Modify: `verify-against-contract/scripts/verify_notebook.py`
- Modify: `scripts/run_mapping_document_e2e.py:220-295`
- Modify: `scripts/run_live_demo.py:331-475`
- Modify: `tests/test_seed.py`
- Modify: `tests/test_verdict.py`
- Modify: `tests/test_verify_notebook.py`
- Modify: `tests/test_mapping_document_e2e.py`
- Modify: `tests/test_live_demo.py`
- Modify: `tests/test_package_content.py`

**Interfaces:**
- Consumes: emitted `contract.yaml`, `models/**/sources.yml`, `models/**/schema.yml`, contributor
  metadata, relation logic, and a fresh dbt manifest.
- Produces: `build_sample_plan(project_dir, rows=5) -> dict`,
  `write_sample_plan(project_dir, output_path, rows=5) -> dict`,
  `build_sample_sql(..., plan=None) -> list[str]`, and
  `validate_result_coverage(manifest_path, run_results_path) -> tuple[int, int, list[str]]`.

- [ ] **Step 1: Write failing domain-planner tests**

Create small project builders from the same contract and `sources.yml` shapes already used in
`test_seed.py`, then add:

```python
def test_relationship_fields_share_domain_without_name_heuristics(tmp_path):
    project = _relationship_project(
        tmp_path,
        left=("orders", "CustomerCode", "raw_orders", "customer_code"),
        right=("customers", "NaturalCode", "raw_customers", "natural_code"))
    plan = sample_plan.build_sample_plan(project)
    assert _field(plan, "raw_orders", "customer_code")["domain"] == \
           _field(plan, "raw_customers", "natural_code")["domain"]


def test_unrelated_id_suffixes_do_not_share_domains(tmp_path):
    project = _independent_unique_project(
        tmp_path, ("orders", "order_id"), ("customers", "customer_id"))
    plan = sample_plan.build_sample_plan(project)
    assert _field(plan, "orders", "order_id")["domain"] != \
           _field(plan, "customers", "customer_id")["domain"]


def test_union_branches_for_unique_output_are_disjoint(tmp_path):
    plan = sample_plan.build_sample_plan(_union_project(tmp_path, output_unique=True))
    assert _field(plan, "current", "key")["domain"] != \
           _field(plan, "history", "key")["domain"]


def test_direct_source_type_wins_over_transformed_target_type(tmp_path):
    plan = sample_plan.build_sample_plan(_mixed_evidence_project(tmp_path))
    field = _field(plan, "shared", "CanvasId")
    assert field["chosen_type"] == "STRING"
    assert field["evidence"][0]["kind"] == "direct_mapping"


def test_every_external_source_has_exactly_five_rows(tmp_path):
    plan = sample_plan.build_sample_plan(_multi_source_project(tmp_path))
    assert plan["rows_per_source"] == 5
    assert {source["row_count"] for source in plan["sources"]} == {5}
```

- [ ] **Step 2: Run the planner tests and verify the module is absent**

```bash
pytest -q tests/test_sample_plan.py
```

Expected: collection fails because `sample_plan.py` does not exist.

- [ ] **Step 3: Move existing source analysis into the focused planner**

Move these existing helpers from `seed_sources.py`; import them back there to keep the public
behavior and tests stable:

```text
_source_fields
_external_source_entries
_source_entry_aliases
_contributor_matches
_source_field_candidate
_prefer_direct_fields
_preserves_source_type
_merge_source_field
_resolved_type
```

Keep SQL quoting and typed-value rendering in `seed_sources.py`. Reuse `source_name_for_relation`
instead of adding another relation normalizer.

- [ ] **Step 4: Build domains only from explicit metadata**

Implement `build_sample_plan()` with a small union-find over exact `(source_name, field_name)` keys.
Connect fields only through generated relationship-test endpoints, explicit equality join conditions,
or contributor records that identify the same logical source key. Accept simple identifier equality
joined with `AND`; reject an ambiguous free-form condition instead of guessing.

Assign stable domain labels from sorted members with `hashlib.sha256`, never Python `hash()`. A
unique target with independent union contributors gets one domain per branch. An explicit
relationship equality takes precedence and joins those branches. Composite uniqueness applies to the
tuple, not to each member.

Sort sources, fields, evidence, relationship members, and omitted rules. Emit this shape:

```json
{
  "schema_version": 1,
  "rows_per_source": 5,
  "sources": [{
    "source_name": "raw",
    "relation": "sales.orders",
    "schema": "tmp_mapping_seed",
    "table": "sales_orders",
    "identifier": "sales_orders",
    "row_count": 5,
    "fields": [{
      "name": "CustomerKey",
      "chosen_type": "STRING",
      "domain": "relationship:customers.CustomerKey",
      "unique_required": true,
      "relationship_group": "customers.CustomerKey",
      "row_count": 5,
      "evidence": [{"kind": "direct_mapping", "model": "orders",
                    "target_field": "CustomerKey", "source_relation": "sales.orders",
                    "source_field": "CustomerKey", "physical_type": "STRING",
                    "transform": ""}]
    }]
  }],
  "omitted_rules": [{
    "model": "orders", "field": "DerivedKey", "rule": "unique",
    "reason": {"kind": "x-needs-derivation", "value": "ask Designer"}
  }]
}
```

An omitted rule requires matching unresolved metadata in the selected contract, such as
`x-needs-derivation` or a deferred conditional requirement. Otherwise the planner raises
`ValueError`.

- [ ] **Step 5: Validate every constraint before rendering replacement SQL**

Change the SQL API without breaking existing callers:

```python
def build_sample_sql(project_dir: str, catalog: str, rows: int = 5, *,
                     sample_mode: bool, plan: dict | None = None) -> list[str]:
    plan = plan or sample_plan.build_sample_plan(project_dir, rows)
    sample_plan.validate(plan)
    # Existing quoting and typed-value helpers render the validated plan.
```

Use a deterministic domain offset when calling `_sample_value()` so equal domains receive equal
values and disjoint domains cannot overlap. Before returning the first SQL statement, reject
incompatible types, impossible unique cardinality such as five distinct booleans, and any equality
plus disjointness contradiction.

Add this regression:

```python
def test_contradiction_fails_before_any_source_replacement(tmp_path, monkeypatch):
    project = _unique_boolean_project(tmp_path)
    executed = []
    monkeypatch.setattr(live, "_execute_sql", lambda statement, *_: executed.append(statement))
    with pytest.raises(ValueError, match="cannot create 5 distinct values"):
        seed.build_sample_sql(str(project), "demo", rows=5, sample_mode=True)
    assert executed == []
```

- [ ] **Step 6: Persist the plan before executing sample SQL**

Add `--plan-out <path>` to the seed CLI and bring its existing `--check` mode into the same argparse
parser so both appear in `--help`. In `run_mapping_document_e2e.py`, `run_live_demo.py`, and
`verify_notebook.py`, use this exact order:

1. Run `dbt parse` and require a fresh `target/manifest.json`.
2. Build and write `sample-plan.json`.
3. Render every SQL statement in memory.
4. Execute schema creation, table replacement, and inserts.
5. Run the complete `dbt build`.

Record the sample plan path and hash beside sample SQL, manifest, run results, and verdict. Remove no
test from `schema.yml` or the dbt selection to make synthetic data pass. There is no retry with one
row.

- [ ] **Step 7: Require complete model and test result coverage**

Add in `verdict.py`:

```python
def validate_result_coverage(manifest_path: str,
                             run_results_path: str) -> tuple[int, int, list[str]]:
    manifest = json.loads(Path(manifest_path).read_text())
    results = json.loads(Path(run_results_path).read_text())
    expected = {unique_id for unique_id, node in manifest["nodes"].items()
                if node.get("package_name") == manifest["metadata"]["project_name"]
                and node.get("resource_type") in {"model", "test"}
                and node.get("config", {}).get("enabled", True)
                and not (node.get("resource_type") == "model"
                         and node.get("config", {}).get("materialized") == "ephemeral")}
    actual = {item["unique_id"] for item in results.get("results", [])}
    model_count = sum(unique_id.startswith("model.") for unique_id in expected)
    test_count = sum(unique_id.startswith("test.") for unique_id in expected)
    return model_count, test_count, sorted(expected - actual)
```

Every full-graph runner calls it before reducing the verdict. Missing results yield `unverified`, not
`equivalent`. A `run_live_demo.py --select` run remains scoped evidence and cannot claim full-graph
acceptance.

- [ ] **Step 8: Add the 59-model portable acceptance fixture**

Create `tests/fixtures/sample-plan-59-model.json` with 59 models, 60 external tables, 59 `not_null`
tests, 59 `unique` tests, and 58 relationship tests. Build the temporary project from this compact
fixture in the test rather than committing generated dbt files.

```python
def test_59_model_fixture_has_five_rows_and_complete_results(tmp_path):
    project, manifest, results = _materialize_59_model_fixture(tmp_path)
    plan = sample_plan.build_sample_plan(project)
    assert len(plan["sources"]) == 60
    assert {source["row_count"] for source in plan["sources"]} == {5}
    models, tests, missing = verdict.validate_result_coverage(manifest, results)
    assert (models, tests, missing) == (59, 176, [])


def test_missing_generated_test_is_not_complete(tmp_path):
    _, manifest, results = _materialize_59_model_fixture(tmp_path)
    payload = json.loads(Path(results).read_text())
    removed = payload["results"].pop()["unique_id"]
    Path(results).write_text(json.dumps(payload))
    assert verdict.validate_result_coverage(manifest, results)[2] == [removed]
```

- [ ] **Step 9: Run focused and full contract tests**

```bash
pytest -q tests/test_sample_plan.py tests/test_seed.py
pytest -q tests/test_live_demo.py tests/test_verify_notebook.py \
  tests/test_mapping_document_e2e.py tests/test_verdict.py tests/test_package_content.py
pytest -q
git diff --check
```

Expected: every external source gets five deterministic rows, joins remain populated, every enabled
project model and test has a current result, and contradictions fail before SQL execution.

- [ ] **Step 10: Commit the planner and full-graph proof**

```bash
git add verify-against-contract/scripts/sample_plan.py \
  verify-against-contract/scripts/seed_sources.py tests/test_sample_plan.py tests/test_seed.py
git commit -m "feat: plan deterministic sample domains"

git add verify-against-contract/scripts/verdict.py \
  verify-against-contract/scripts/verify_notebook.py scripts/run_mapping_document_e2e.py \
  scripts/run_live_demo.py tests/fixtures/sample-plan-59-model.json tests/test_verdict.py \
  tests/test_verify_notebook.py tests/test_mapping_document_e2e.py tests/test_live_demo.py \
  tests/test_package_content.py
git commit -m "test: prove five-row full-graph validation"
```

### Task 7: Harden DAB and Genie profile evidence

**Repository:** `/Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e`

**Files:**
- Modify: `tests/test_generate_dbt_bundle.py`
- Modify only if the new characterization test fails: `scripts/generate_dbt_bundle.py`
- Modify: `scripts/run_genie_cli_acceptance.py:1-110,590-630`
- Modify: `tests/test_genie_cli_acceptance.py`
- Modify: `examples/genie-cli-prompts.md`

**Interfaces:**
- Consumes: a parsed dbt manifest; three Genie JSONL transcripts; one explicitly selected Databricks
  profile; and one or more explicit implementation repositories.
- Produces: 59 non-ephemeral DAB tasks, `_recorded_databricks_commands(path) -> list[list[str]]`,
  `_verify_recorded_profile(path, selected, require_command) -> dict`, and profile proof in
  `summary.json`.

- [ ] **Step 1: Add the 59-model DAB characterization test**

Reuse `_dbt_project()` and `_bundle_job()`:

```python
@pytest.fixture
def dbt_project_59(tmp_path):
    models = {"model_001": []}
    models.update({f"model_{index:03d}": [f"model_{index - 1:03d}"]
                   for index in range(2, 59)})
    models["eph_bridge"] = ["model_010", "model_011"]
    models["model_059"] = ["eph_bridge"]
    return _dbt_project(tmp_path, models)


def test_bundle_59_model_acceptance_fixture(dbt_project_59, tmp_path):
    out = tmp_path / "bundle"
    _bundle_module().generate(dbt_project_59, out, "catalog", "tmp_models", "warehouse")
    tasks = {task["description"].removeprefix("dbt model: "): task
             for task in _bundle_job(out)["tasks"]}
    assert len(tasks) == 59
    assert tasks["model_059"]["depends_on"] == [
        {"task_key": tasks["model_010"]["task_key"]},
        {"task_key": tasks["model_011"]["task_key"]},
    ]
    for model, task in tasks.items():
        assert task["dbt_task"]["commands"] == [
            "dbt deps", f"dbt build --indirect-selection empty --select {model}"]
    deployment = json.loads((out / "deployment-manifest.json").read_text())
    assert deployment["model_count"] == 59
```

Run it before changing the generator. It should pass; change production code only if the fixture
exposes a real count or ephemeral-traversal defect.

- [ ] **Step 2: Write failing profile-proof tests**

```python
def test_profile_proof_uses_tool_calls_not_prompt_text(tmp_path):
    events = _tool_call_jsonl(tmp_path, "databricks jobs list -o json",
                              prose="databricks jobs list --profile selected")
    with pytest.raises(ValueError, match="missing --profile"):
        acceptance._verify_recorded_profile(events, "selected", require_command=True)


@pytest.mark.parametrize("command", [
    "databricks jobs list -o json",
    "databricks jobs list --profile wrong -o json",
    'databricks jobs list --profile "$PROFILE" -o json',
])
def test_profile_proof_rejects_missing_inferred_or_wrong_profile(tmp_path, command):
    with pytest.raises(ValueError, match="profile"):
        acceptance._verify_recorded_profile(
            _tool_call_jsonl(tmp_path, command), "selected", require_command=True)


def test_profile_proof_accepts_every_literal_selected_profile(tmp_path):
    events = _tool_call_jsonl(
        tmp_path,
        "DATABRICKS_AUTH_STORAGE=plaintext databricks jobs list --profile selected -o json; "
        "databricks warehouses list --profile=selected -o json")
    assert acceptance._verify_recorded_profile(
        events, "selected", require_command=True) == {
            "profile": "selected", "command_count": 2}
```

The fixture writes real `response_item` / `custom_tool_call` events. Assistant prose and prompt text
must not count as command proof.

- [ ] **Step 3: Parse recorded Databricks commands with the standard library**

Use `json`, `re`, and `shlex`. Inspect only custom `exec` tool-call inputs. Extract JSON-quoted `cmd`
values, split shell statements, and recognise `databricks` after optional environment assignments.
Reject every recorded command that omits a literal `--profile selected` or
`--profile=selected`. Reject variables and a different profile. When `require_command=True`, reject
zero commands.

Call `_verify_recorded_profile()` for the resumed handoff transcript and any other transcript that
issued a Databricks command. Add this to the durable summary:

```python
summary = {
    "doctor": doctor,
    "databricks_profile": options.databricks_profile,
    "recorded_databricks_command_count": sum(proof["command_count"] for proof in proofs),
    "runs": [drift, contract, handoff],
}
```

- [ ] **Step 4: Require explicit implementation repositories in Genie acceptance**

Add a repeatable required option:

```python
parser.add_argument("--implementation-repo", action="append", type=Path, required=True)
```

Resolve and validate each directory before starting Genie. Render every drift prompt with:

```text
Compare only with these explicitly supplied implementation repositories:
<one absolute path per line>
Do not infer another repository.
```

Retain `--databricks-profile` as required. Never read a default profile from configuration or the
environment.

- [ ] **Step 5: Run focused and full tests**

```bash
pytest -q tests/test_generate_dbt_bundle.py tests/test_genie_cli_acceptance.py
pytest -q
git diff --check
```

- [ ] **Step 6: Commit DAB and profile evidence**

```bash
git add scripts/run_genie_cli_acceptance.py examples/genie-cli-prompts.md \
  tests/test_genie_cli_acceptance.py tests/test_generate_dbt_bundle.py
git commit -m "test: prove DAB tasks and Genie profile use"
```

### Task 8: Replace stale documentation and examples

**Repositories:** both repositories.

**Files in drift repository:**
- Modify: `README.md`
- Modify: `skill/SKILL.md`
- Modify: `skill/install.sh`
- Modify: `test_drift_detector.py`

**Files in contract repository:**
- Modify: `README.md`
- Modify: `contract-to-dbt/SKILL.md`
- Modify: `contract-to-dbt/references/pipeline.md`
- Modify: `verify-against-contract/SKILL.md`
- Modify: `examples/prompts.md`
- Modify: `examples/live-demo.md`
- Modify: `examples/live-demo-runbook.md`
- Modify: `examples/workspace-genie-prompts.md`
- Modify: `examples/run_campaign_demo.sh`
- Modify: `examples/scripts/build_example.py`
- Modify: `parse-mapping-spec/scripts/parse.py:771-784`
- Create: `examples/current-mapping-document/README.md`
- Create: `examples/current-mapping-document/input.xlsx`
- Create: `examples/current-mapping-document/document.outputs.json`
- Create: `examples/current-mapping-document/reviewed.outputs.json`
- Modify: `scripts/run_live_demo.py:58-75`
- Create: `tests/test_documentation.py`
- Modify: `tests/test_live_demo.py`
- Modify: `tests/test_genie_demo_prompts.py`
- Modify: `tests/test_package_content.py`

**Interfaces:**
- Consumes: every public README, installed skill, example, runbook, browser prompt, and CLI help page.
- Produces: one consistent workflow, a generated customer-free current-format example, valid relative
  links, tested shell commands, and a generic live runner that requires `--select` or `--all`.

- [ ] **Step 1: Write failing documentation and CLI-discovery tests**

Add in the contract repository:

```python
PUBLIC_COMMANDS = [
    [sys.executable, "scripts/run_mapping_document_e2e.py", "--help"],
    [sys.executable, "parse-mapping-spec/scripts/parse.py", "--help"],
    [sys.executable, "emit-dbt-project/scripts/assemble_estate.py", "--help"],
    [sys.executable, "verify-against-contract/scripts/author_lint.py", "--help"],
    [sys.executable, "verify-against-contract/scripts/seed_sources.py", "--help"],
    [sys.executable, "scripts/run_live_demo.py", "--help"],
    [sys.executable, "scripts/generate_dbt_bundle.py", "--help"],
    [sys.executable, "scripts/run_genie_cli_acceptance.py", "--help"],
]


@pytest.mark.parametrize("command", PUBLIC_COMMANDS)
def test_public_commands_have_checked_help(command):
    result = subprocess.run(command, cwd=ROOT, text=True, capture_output=True)
    assert result.returncode == 0
    assert "usage:" in result.stdout.casefold()


def test_active_docs_publish_one_current_workflow():
    text = "\n".join(path.read_text() for path in PUBLIC_DOCS)
    assert "run_mapping_document_e2e.py" in text
    assert "review_required" in text
    assert "--indirect-selection empty" in text
    assert "C2DBT_ESTATE` | Comma-separated" not in text
    assert "author ONE incremental model" not in text


def test_all_relative_markdown_links_exist():
    for document in PUBLIC_DOCS:
        for target in RELATIVE_LINK.findall(document.read_text()):
            assert (document.parent / target.split("#", 1)[0]).resolve().exists(), (document, target)
```

In the drift repository, add assertions that help lists all four formats, default examples contain
`--repo`, normalization examples contain `--normalize-only`, and the install script's discovered
files include `resources/current_campaign_template.xlsx`.

- [ ] **Step 2: Run the doc tests and capture the stale statements**

```bash
cd /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e
pytest -q tests/test_documentation.py tests/test_genie_demo_prompts.py \
  tests/test_live_demo.py tests/test_package_content.py

cd /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e
pytest -q test_drift_detector.py -k 'help or package or install'
```

Expected: failures for the absent lint help, generic runner coverage, current example, Derived format,
template installation, stale SCD2 text, and campaign-only live default.

- [ ] **Step 3: Make the generic live runner require an explicit selection**

Replace `_DEFAULT_SELECTION` use with:

```python
selection = parser.add_mutually_exclusive_group(required=True)
selection.add_argument("--select")
selection.add_argument("--all", action="store_true")
```

Keep the campaign compatibility shell wrapper, but make it pass
`--select Campaign_conversion_event` explicitly. Add CLI tests for missing, conflicting, selected,
and all-model modes.

Replace `parse.py`'s length-based usage branch with two argparse positional arguments so `--help`
returns zero and the existing invocation stays unchanged. The assembler and seed CLIs receive their
argparse help in Tasks 5 and 6.

- [ ] **Step 4: Publish the drift workflow accurately**

Rewrite the first drift README and skill examples in this order:

1. Default code comparison with one or more explicit `--repo` arguments.
2. Canonical proposed workbooks and immutable proposed manifests.
3. Native review and the separate `reviewed.outputs.json`.
4. Repo-free `--normalize-only` format upgrade.
5. Deprecated `--compatibility-report` alias.

List `.ods` Bronze plus `.xlsx` Cleansed, Presented, and Derived. Define `dependencies` as generated
relations and `external_sources` as non-generated leaves. Explain complete/incomplete directory
status and all review counts. State that one logical document can emit several relation workbooks.

Change `skill/install.sh` so its allowlist includes `.xlsx`; retain explicit `--profile` on every
Databricks CLI call. Do not modify the already-correct package script.

- [ ] **Step 5: Lead the contract docs with the generic runner**

The root README and root skill start with a mapping file, mapping directory, or proposed/reviewed
manifest and the checked `run_mapping_document_e2e.py` command. Document both explicit unresolved
choices: apply a decision file or `--proceed-as-supplied`. Make clear that either path generates code
and a clean build can report `review_required`.

Use the two-file SCD2 pattern everywhere. Add the real two-manifest author-lint command. Mark
`C2DBT_ESTATE` deprecated and ignored everywhere. Add `review_required` to the pipeline statuses.
Document `generate_dbt_bundle.py`, its required fresh `target/manifest.json`, one task per
non-ephemeral model, and `--indirect-selection empty`.

- [ ] **Step 6: Generate and verify a current-format example**

Extend `examples/scripts/build_example.py` to use the existing synthetic Presented workbook builder
and canonical template to write a two-relation current workbook. Generate proposed and reviewed
manifests with relative paths and no customer identifiers. Do not hand-edit OOXML.

Test that the example has the current PII headers, parses into two exact relation identities, keeps
the proposed manifest unchanged, and points the reviewed manifest at separate reviewed workbooks.
The example README shows directory and single-manifest handoffs.

- [ ] **Step 7: Simplify browser prompts for installed Genie Code skills**

Each browser prompt names both `spec-drift-detector` and `contract-to-dbt`. It tells Genie Code which
attached mapping input and implementation repositories to use, permits proceed-as-supplied, and asks
for concise evidence. Browser prompts contain no job IDs, run IDs, local filesystem paths, profile
names, or CLI upload instructions.

Keep CLI prompts in `genie-cli-prompts.md` separate. They may name local paths and the selected
profile because the acceptance runner substitutes explicit values and validates the transcript.

- [ ] **Step 8: Run both documentation suites and full suites**

```bash
cd /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e
pytest -q tests/test_documentation.py tests/test_genie_demo_prompts.py \
  tests/test_live_demo.py tests/test_package_content.py
pytest -q
git diff --check

cd /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e
pytest -q
git diff --check
```

- [ ] **Step 9: Commit documentation in each repository**

```bash
cd /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e
git add README.md contract-to-dbt verify-against-contract/SKILL.md examples \
  scripts/run_live_demo.py parse-mapping-spec/scripts/parse.py \
  tests/test_documentation.py tests/test_genie_demo_prompts.py \
  tests/test_live_demo.py tests/test_package_content.py
git commit -m "docs: publish the production mapping workflow"

cd /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e
git add README.md skill test_drift_detector.py
git commit -m "docs: correct drift workflow and installation"
```

### Task 9: Run cross-repository production acceptance

**Repositories:** both repositories plus one explicitly selected Databricks workspace.

**Files:**
- Create in contract repository: `docs/production-acceptance.md`
- Do not commit: raw workbooks, decisions containing customer text, Databricks output, Genie JSONL,
  tokens, workspace exports, or generated dbt artifacts.

**Interfaces:**
- Consumes: reviewed commits from both repositories, the local 49-workbook corpus, explicit
  implementation repository roots, one user-selected Databricks profile, a warehouse ID, a writable
  catalog, and disposable schemas.
- Produces: reproducible local and live evidence, 59 successful model tasks, three Genie session
  records, workspace/local hash equality, smell-review results, and a sanitized acceptance record.

- [ ] **Step 1: Stop and ask for the live profile and workspace inputs**

List every configured profile and workspace URL:

```bash
databricks auth profiles
```

Ask the user to choose one profile, even if only one authenticates. Also require explicit values for
every implementation repository root, warehouse ID, writable catalog, disposable source schema, and
disposable model schema. Do not infer any value and do not use a config default. Run every later
Databricks command with the literal `--profile <selected>` argument.

- [ ] **Step 2: Capture clean local baselines and commit identities**

```bash
git -C /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e status --short
git -C /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e rev-parse HEAD
git -C /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e status --short
git -C /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e rev-parse HEAD

cd /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e
pytest -q
pytest -q test_drift_detector.py -k real_campaign_corpus_acceptance

cd /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e
pytest -q
```

Require the corpus projection to report 49 physical workbooks, 47 logical documents, 59 relations,
1,140 mappings, and zero unrecorded failures or conflicts.

- [ ] **Step 3: Run default drift and prove proposed artifacts are immutable**

Create a fresh evidence directory outside both repositories and run:

```bash
python /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e/drift_detector.py \
  /Users/eoin/Downloads/kf_campaigns \
  --repo <IMPLEMENTATION_REPO_1> \
  --repo <IMPLEMENTATION_REPO_2> \
  --out <EVIDENCE_DIR>/drift
```

Use one `--repo` per user-supplied root. Before review, write a sorted SHA-256 manifest for every
proposed workbook and proposed JSON manifest. Build a decisions file from existing relation-scoped
finding IDs with at least one accept, one reject, and one defer. If the run has too few applicable
findings, record the mismatch and stop rather than inventing findings.

Apply the decisions. Require `<EVIDENCE_DIR>/drift/reviewed.outputs.json`, reviewed workbooks in a
separate directory, and byte-identical proposed hashes after review.

- [ ] **Step 4: Generate from proposed and reviewed manifests into one dbt project**

Run `contract-to-dbt` with its `author-dbt-model` stage in fresh local subagent sessions to produce
node-ID-keyed proposed and reviewed authored manifests from their respective contract manifests.
Require the two-file staging/final pattern for the SCD2 node and one authored entry for every other
node. Do not reuse proposed SQL blindly when a reviewed contract or transform changed.

Run the proposed state explicitly, keeping unresolved review informational:

```bash
python scripts/run_mapping_document_e2e.py <PROPOSED_MANIFEST> \
  --drift-repo /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e \
  --contract-repo /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e \
  --workdir <EVIDENCE_DIR>/proposed-contract \
  --project-dir <EVIDENCE_DIR>/shared-dbt \
  --authored-manifest <PROPOSED_AUTHORED_MANIFEST> \
  --proceed-as-supplied \
  --source-schema <DISPOSABLE_SOURCE_SCHEMA> \
  --sample-rows 5 \
  --stop-after-parse
```

Then run the reviewed state in a new evidence workdir and the same project:

```bash
python scripts/run_mapping_document_e2e.py <REVIEWED_MANIFEST> \
  --drift-repo /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e \
  --contract-repo /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e \
  --workdir <EVIDENCE_DIR>/reviewed-contract \
  --project-dir <EVIDENCE_DIR>/shared-dbt \
  --authored-manifest <REVIEWED_AUTHORED_MANIFEST> \
  --source-schema <DISPOSABLE_SOURCE_SCHEMA> \
  --sample-rows 5 \
  --stop-after-parse
```

Require zero author-lint findings on both runs. Compare node IDs and model paths before and after:
the sets are identical, no suffixed duplicates exist, and the delta report names every expected
contract or SQL change.

- [ ] **Step 5: Run five-row live dbt validation**

```bash
python scripts/run_live_demo.py \
  --project <EVIDENCE_DIR>/shared-dbt \
  --profile <SELECTED_PROFILE> \
  --catalog <WRITABLE_CATALOG> \
  --source-schema <DISPOSABLE_SOURCE_SCHEMA> \
  --model-schema <DISPOSABLE_MODEL_SCHEMA> \
  --warehouse <WAREHOUSE_ID> \
  --sample-rows 5 \
  --all \
  --artifacts-dir <EVIDENCE_DIR>/live
```

Read the fresh result, sample plan, dbt manifest, and run results. Assert:

```python
assert result["sample_rows_per_table"] == 5
assert result["sample_rows_requested"] == result["sample_rows_loaded"]
assert validation["project_model_count"] == 59
assert len(model_results) == 59
assert not missing_result_ids
assert all(item["status"] in {"success", "pass"}
           for item in model_results + test_results)
```

Record the exact test count from the manifest and results. Do not hard-code the earlier 654 count if
the reviewed contracts legitimately change it. Any automatic retry with one row fails acceptance.

- [ ] **Step 6: Generate, validate, deploy, and run the 59-task bundle**

```bash
python scripts/generate_dbt_bundle.py \
  --project <EVIDENCE_DIR>/shared-dbt \
  --out <EVIDENCE_DIR>/bundle \
  --catalog <WRITABLE_CATALOG> \
  --schema <DISPOSABLE_MODEL_SCHEMA> \
  --warehouse <WAREHOUSE_ID> \
  --name mapping-document-production-acceptance
```

Read `deployment-manifest.json` and the job YAML before deployment; require 59 tasks, valid dependency
keys, and `dbt build --indirect-selection empty --select <model>` for every task. Then run, with the
user-selected literal profile on each command:

```bash
cd <EVIDENCE_DIR>/bundle
databricks bundle validate --strict --profile <SELECTED_PROFILE>
databricks bundle deploy --profile <SELECTED_PROFILE>
databricks bundle run mapping_document_production_acceptance \
  --profile <SELECTED_PROFILE> --output json
```

Capture the real run ID returned by the command. Do not place a guessed job or run ID in a script.
Retrieve the final run with:

```bash
databricks jobs get-run --run-id <RETURNED_RUN_ID> \
  --profile <SELECTED_PROFILE> --output json
```

Require the parent run to terminate successfully and exactly 59 model task records to report
`SUCCESS`.

- [ ] **Step 7: Run three Genie CLI skill sessions with transcript checks**

```bash
python scripts/run_genie_cli_acceptance.py \
  --genie "$(command -v genie)" \
  --drift-repo /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e \
  --contract-repo /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e \
  --implementation-repo <IMPLEMENTATION_REPO_1> \
  --implementation-repo <IMPLEMENTATION_REPO_2> \
  --input /Users/eoin/Downloads/kf_campaigns \
  --workdir <EVIDENCE_DIR>/genie \
  --databricks-profile <SELECTED_PROFILE>
```

Require two fresh sessions, drift and contract-only, plus one resumed handoff session. Require all
three structured evidence records and the selected profile in `summary.json`. The resumed JSONL must
contain at least one Databricks CLI tool call, and every recorded Databricks command must contain the
literal selected profile.

- [ ] **Step 8: Compare installed workspace runtime hashes with local files**

Build each skill package locally and write sorted `relative_path sha256` manifests. Install both
skills with their checked installers and the explicit selected profile. Export every installed runtime
file with the same explicit profile into a fresh temporary directory, hash it, and require
`diff -u` to be empty. Redact any auth output before storing evidence.

Use the checked installers exactly:

```bash
cd /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e
bash skill/install.sh --profile <SELECTED_PROFILE>

cd /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e
bash scripts/install.sh <SELECTED_PROFILE>
```

Resolve the workspace user with `databricks current-user me --profile <SELECTED_PROFILE> -o json`.
Export the two installed `.assistant/skills/` trees with that same profile; do not use ambient auth.

- [ ] **Step 9: Run final review and write the sanitized record**

```bash
smell-review /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e
smell-review /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e
git -C /Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e diff --check
git -C /Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e diff --check
```

Resolve new source duplication and dead code. Record documented false positives separately. Write
`docs/production-acceptance.md` with commit hashes, selected profile name, evidence paths, SHA-256
values, exact model/test/task counts, command exit states, Genie session IDs, and any remaining
non-critical limitation. Never include tokens, customer workbook content, or raw JSONL.

Dispatch one fresh reviewer per repository with the approved design, full branch diff, and acceptance
evidence. Resolve every critical or important finding, then rerun the affected focused tests, the full
suite, `git diff --check`, and `smell-review`. Record reviewer outcomes in the sanitized acceptance
document.

- [ ] **Step 10: Commit only the acceptance record**

```bash
git add docs/production-acceptance.md
git commit -m "docs: record production acceptance evidence"
```

Do not create a git tag, merge either feature branch, push, or remove deployed workspace resources
without separate user instruction.
