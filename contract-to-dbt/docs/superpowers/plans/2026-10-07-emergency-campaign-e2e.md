# Emergency Campaign Spec to dbt Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Convert any supported mapping into the latest campaign workbook format, carry pending review metadata into contract-to-dbt, generate sample source rows, and prove the complete flow locally before live Databricks verification.

**Architecture:** The drift repo owns canonical campaign workbook emission and decision application. The contract repo owns review-marker parsing, runner interaction, sample SQL, dbt generation, and verification. Fresh local subagents execute the packaged skills in temporary directories to reproduce Genie Code behavior.

**Tech Stack:** Python 3.12, stdlib OOXML/ZIP processing, pandas, PyYAML, dbt-core 1.11, dbt-databricks 1.12, Databricks CLI 1.17.

**Spec:** `docs/superpowers/specs/2026-10-07-emergency-campaign-e2e-design.md`

## Global Constraints

- Every proposed and approved output is a latest-format campaign workbook.
- Campaign inputs supply their own template; legacy inputs require `--campaign-template` or a campaign workbook in the same directory.
- Preserve non-target OOXML parts byte-for-byte and preserve existing Comments text.
- Pending review never blocks parsing or code generation and is never silently treated as accepted.
- Reuse existing proposal, review, parser, emitter, seeder, and verdict code before adding helpers.
- Use tests before implementation for every behavior change.
- Do not run a Databricks command until the user selects a profile.
- Do not create a git tag.

## Review Focus

- Campaign templates with shared strings, formulas, hidden sheets, and extended validation XML retain those structures.
- Legacy inputs without a campaign template fail with a precise message instead of emitting a partial workbook.
- Existing free-form Comments survive proposal notes and repeated runs without duplicate markers.
- A contract with pending human review remains authorable with `proceed-as-supplied` and reports unresolved fields.
- Sample source SQL uses `x-source-field`, quotes identifiers and literals, and emits parseable values for all supported types.

---

### Task 1: Canonical campaign workbook writer

**Repo:** `/Users/eoin/git/spec-drift-detector-emergency-campaign-e2e`

**Files:**
- Create: `campaign_workbook.py`
- Modify: `drift_detector.py`
- Modify: `test_drift_detector.py`
- Modify: `README.md`
- Modify: `skill/SKILL.md`

**Interfaces:**
- Produces: `write_campaign_workbook(template_path: str, output_path: str, table: str, source_system: str, rows: list[dict]) -> None`
- Produces: `is_campaign_workbook(path: str) -> bool`
- Produces: `choose_campaign_template(source_path: str, explicit_template: str | None, input_dir: str | None) -> str`
- Row dictionaries include `Source Field`, `Column`, `Data Type`, `Nullable`, `Key`, `PII`, `Transformation Logic`, `Change`, and `Review Note`.

- [ ] **Step 1: Add failing package-preservation tests**

Create a compact campaign fixture in the test using `openpyxl`, then inject a sentinel custom ZIP part and relationship with `zipfile`. Assert that writing a proposal leaves every ZIP entry except the attributes sheet byte-identical, retains all original sheet names, formulas, validations, and existing Comments, and appends `PROPOSAL:` once.

```python
def test_campaign_writer_preserves_package_and_appends_proposal(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx", comment="owner note")
    before = _zip_parts(source)
    out = tmp_path / "proposed.xlsx"
    cw.write_campaign_workbook(str(source), str(out), "Campaign", "Fivetran", [{
        "Source Field": "created_at", "Column": "CreatedDateTime",
        "Data Type": "timestamp", "Nullable": "TRUE", "Key": "", "PII": "FALSE",
        "Transformation Logic": "", "Change": "RETYPE",
        "Review Note": "PROPOSAL: RETYPE datetime to timestamp",
    }])
    after = _zip_parts(out)
    changed = {name for name in before if before[name] != after[name]}
    assert changed == {"xl/worksheets/sheet4.xml"}
    assert _cell(out, "Source to Cleansed - Attributes", "W4") == (
        "owner note\nPROPOSAL: RETYPE datetime to timestamp")
```

- [ ] **Step 2: Run the focused tests and verify RED**

Run: `python -m pytest test_drift_detector.py -k 'campaign_writer or campaign_template' -v`

Expected: FAIL because `campaign_workbook` and the new interfaces do not exist.

- [ ] **Step 3: Implement the minimum OOXML writer**

Use `zipfile` and stdlib XML readers to resolve the attributes worksheet. Replace only target cell nodes in that worksheet XML, writing values as inline strings while retaining each cell's style. Reuse existing blank formatted rows for new mappings. Copy every other ZIP member unchanged. Do not open and save the output through OpenPyXL.

Template selection rules:

```python
if is_campaign_workbook(source_path):
    return source_path
if explicit_template:
    return explicit_template
if input_dir:
    candidates = sorted(Path(input_dir).glob("*.xlsx"))
    if campaign := next((str(p) for p in candidates if is_campaign_workbook(str(p))), None):
        return campaign
raise ValueError("legacy input requires --campaign-template <current campaign workbook>")
```

- [ ] **Step 4: Wire proposal metadata and the CLI**

Add `--campaign-template`. Carry each source spec path into `spec_props`. Mark `RETYPE` and `RECASE` as `PROPOSAL`. Mark `ADD`, `REMOVE`, unresolved pairing, filter mismatch, and unsure model judgments as `HUMAN REVIEW REQUIRED`. Populate `Source File/Table Name` on every output row. Replace `write_campaign_spec()` calls with `write_campaign_workbook()`.

- [ ] **Step 5: Verify the campaign and legacy paths**

Run:

```bash
python -m pytest test_drift_detector.py -k 'campaign_writer or campaign_template or campaign_spec_output' -v
python -m pytest -q
```

Expected: focused tests PASS; full suite reports at least 99 passing tests and zero failures.

- [ ] **Step 6: Update the drift skill contract and commit**

Document that output is always campaign format, legacy inputs need a campaign template, and pending markers remain advisory.

```bash
bash skill/build.sh
git add campaign_workbook.py drift_detector.py test_drift_detector.py README.md skill
git commit -m "feat: emit canonical campaign proposal workbooks"
```

### Task 2: Review decisions and cross-repo parser handoff

**Repos:** both emergency worktrees

**Files:**
- Modify: `/Users/eoin/git/spec-drift-detector-emergency-campaign-e2e/drift_detector.py`
- Modify: `/Users/eoin/git/spec-drift-detector-emergency-campaign-e2e/test_drift_detector.py`
- Modify: `parse-mapping-spec/scripts/parse.py`
- Modify: `tests/test_parse_kf.py`
- Modify: `contract-to-dbt/SKILL.md`
- Modify: `parse-mapping-spec/SKILL.md`

**Interfaces:**
- Produces: campaign-format `--apply` output using the same `write_campaign_workbook()` interface from Task 1.
- Produces: per-column ODCS custom property `{"property": "x-review", "value": {"status": ..., "note": ...}}`.
- Produces: top-level ODCS custom property `x-review-summary` with proposal and human-review counts.

- [ ] **Step 1: Reproduce the current skill failures with fresh local agents**

Dispatch one cold subagent against the current drift skill and one against the current contract skill. Give each only its skill path, the real `Campaign_conversion_event.xlsx`, an isolated temporary output directory, and the user request. Record that the drift output is not a full campaign workbook and that contract-to-dbt does not report review markers. These reports are the skill RED evidence.

- [ ] **Step 2: Add failing decision-application tests in the drift repo**

```python
def test_apply_writes_campaign_workbook_with_accept_reject_defer(tmp_path):
    items = _review_items_for_type_case_and_add()
    decisions = {
        items[0].id: {"verdict": "accept"},
        items[1].id: {"verdict": "reject"},
        items[2].id: {"verdict": "defer", "note": "ask owner"},
    }
    out = tmp_path / "approved.xlsx"
    dd.run_apply(items, decisions, str(out), source_spec=str(_campaign_fixture(tmp_path / "in.xlsx")))
    assert dd.parse_spec(str(out)).columns
    assert "accepted" in _comments_for(out, items[0].column).lower()
    assert "rejected" in _comments_for(out, items[1].column).lower()
    assert "deferred" in _comments_for(out, items[2].column).lower()
```

Run: `python -m pytest test_drift_detector.py -k 'apply_writes_campaign' -v`

Expected: FAIL because `run_apply` still writes a one-sheet review matrix.

- [ ] **Step 3: Implement campaign-format decision application**

Group review items by source workbook. Apply accepted mechanical fixes. Retain input values for reject and defer. Append the decision to Comments. Keep worklist markdown outputs for accepted non-mechanical fixes, rejected code findings, and deferred questions.

- [ ] **Step 4: Add failing parser metadata tests in the contract repo**

```python
def test_cleansed_parser_preserves_pending_review_metadata(tmp_path):
    workbook = _cleansed_workbook(tmp_path / "review.xlsx", comments=[
        "PROPOSAL: RETYPE datetime to timestamp",
        "HUMAN REVIEW REQUIRED: add CampaignChannel",
    ])
    contract, brief = parse.parse_mapping(str(workbook))
    summary = _contract_cp(contract, "x-review-summary")
    assert summary == {"proposal": 1, "human_review_required": 1}
    assert "1 HUMAN REVIEW REQUIRED" in brief
```

Run: `python -m pytest tests/test_parse_kf.py -k review_metadata -v`

Expected: FAIL because Comments are not parsed into the contract.

- [ ] **Step 5: Parse markers into ODCS without changing mapped values**

Read the Comments column only for cleansed mappings. Preserve free text following recognised markers. Attach `x-review` to the property. Add `x-review-summary` to the contract. Put a concise pending-review section in the brief. Do not interpret a pending proposal as accepted.

- [ ] **Step 6: Update and forward-test the skills**

Change `contract-to-dbt/SKILL.md` to report proposal and human-review counts, propose treatment, and ask accept, reject, defer, or `proceed-as-supplied`. State that `proceed-as-supplied` authors against current mapped values and includes unresolved items in the final summary.

Run a fresh subagent with the changed skill and a contract containing six human-review fields. It passes only if it asks the runner, states its proposed treatment, and explains that code generation can continue. Then answer `proceed-as-supplied` and verify it continues authoring.

- [ ] **Step 7: Run both suites and commit each repo**

```bash
python -m pytest -q
git add drift_detector.py test_drift_detector.py
git commit -m "feat: apply review decisions to campaign specs"
```

```bash
python -m pytest -q
git add parse-mapping-spec contract-to-dbt tests/test_parse_kf.py
git commit -m "feat: carry pending spec review into dbt authoring"
```

### Task 3: Contract-derived sample source rows

**Repo:** `/Users/eoin/git/contract-to-dbt-skills-emergency-campaign-e2e`

**Files:**
- Modify: `verify-against-contract/scripts/seed_sources.py`
- Modify: `verify-against-contract/scripts/verify_notebook.py`
- Modify: `verify-against-contract/SKILL.md`
- Modify: `contract-to-dbt/SKILL.md`
- Modify: `tests/test_seed.py`

**Interfaces:**
- Preserve: `build_seed_sql(project_dir: str, catalog: str) -> list[str]`.
- Add: `build_sample_sql(project_dir: str, catalog: str, rows: int = 5) -> list[str]`.
- Add CLI form: `python seed_sources.py <project_dir> <catalog> --sample-rows 5`.

- [ ] **Step 1: Add failing tests for source names and sample values**

```python
def test_sample_sql_uses_source_fields_and_parseable_values(tmp_path):
    project = _project_with_contract(tmp_path, properties=[
        _property("CreatedDateTime", "timestamp", source="created_at"),
        _property("Count", "int", source="event_count"),
        _property("Enabled", "boolean", source="enabled"),
    ])
    sql = "\n".join(seed.build_sample_sql(str(project), "demo", rows=2))
    assert "`created_at` STRING" in sql
    assert "`event_count` STRING" in sql
    assert "`enabled` STRING" in sql
    assert "2026-01-02 03:04:05" in sql
    assert sql.count("INSERT INTO") == 1
```

Add coverage for string, integer family, decimal, float/double, date, timestamp/datetime, boolean,
binary, map, array, and struct. Add identifier and quote escaping tests.

- [ ] **Step 2: Run focused tests and verify RED**

Run: `python -m pytest tests/test_seed.py -k sample -v`

Expected: FAIL because `build_sample_sql` does not exist.

- [ ] **Step 3: Implement deterministic sample generation**

Reuse the contract reader and schema creation logic from `build_seed_sql`. Resolve source columns from `x-source-field`, falling back to the target property name. Create all source columns as `STRING`. Use fixed, parseable values so reruns are stable. Replace the isolated sample table before inserting rows. Keep `build_seed_sql` unchanged for empty-source callers.

- [ ] **Step 4: Wire notebook and skill behavior**

Add a `sample_rows` widget or environment value to `verify_notebook.py`, defaulting to `5` for the demo. Run `build_sample_sql` when positive and the existing empty seed path when zero. Document both modes and require the final summary to state how many sample rows were loaded.

- [ ] **Step 5: Verify and commit**

Run:

```bash
python -m pytest tests/test_seed.py -v
python -m pytest -q
```

Expected: all seed tests and the full suite PASS.

```bash
git add verify-against-contract contract-to-dbt tests/test_seed.py
git commit -m "feat: generate contract-derived sample source rows"
```

### Task 4: Local Genie Code simulation and dbt proof

**Repos:** both emergency worktrees

**Artifacts:** use a new `mktemp -d` directory outside both repos. Do not write demo output into either worktree.

**Interfaces:**
- Drift agent consumes the packaged `skill/SKILL.md`, campaign folder, and Kingfisher repo.
- Contract agent consumes `contract-to-dbt/SKILL.md` and the selected proposed workbook.
- Reviewer agents inspect outputs without receiving the implementers' reasoning.

- [ ] **Step 1: Package and validate both skills**

Run:

```bash
cd /Users/eoin/git/spec-drift-detector-emergency-campaign-e2e
bash skill/build.sh
python -m pytest -q

cd /Users/eoin/git/contract-to-dbt-skills-emergency-campaign-e2e
python -m pytest -q
bash scripts/package.sh
```

Validate modified skill frontmatter with the skill-creator validator when available. Confirm packaged scripts match their repo sources.

- [ ] **Step 2: Run a cold drift-skill subagent**

Give the agent this request and no implementation history:

```text
Use the spec-drift-detector skill at <drift-worktree>/skill/SKILL.md.
Run drift detection for every workbook in /Users/eoin/Downloads/kf_campaigns against
/Users/eoin/git/kingfisher. Write all output under <temp>/drift. Do not use Databricks or Ollama.
Return the report path, proposed workbook count, pending review counts, and exact commands run.
```

The controller verifies independently:

- 29 inputs were analysed.
- Every proposed output has the full campaign sheet set.
- The `Campaign_conversion_event` proposal contains `PROPOSAL: RETYPE datetime to timestamp`.
- The proposed workbook parses through both repos.
- Non-target package parts match the input.

- [ ] **Step 3: Run a cold contract-to-dbt subagent**

Give the agent the proposed `Campaign_conversion_event` workbook, a fresh output directory, seed schema `kf_campaign_demo_seed`, and this request:

```text
Use the contract-to-dbt skill at <contract-worktree>/contract-to-dbt/SKILL.md.
Convert this proposed campaign workbook into a new dbt project. Generate five sample source rows.
Do not use Databricks. When pending review appears, report what you propose and ask me how to proceed.
```

Verify that the agent reports pending markers. Reply `proceed-as-supplied`. It must then parse the contract, author cleansed SQL, assemble the project, generate sample SQL, and run author lint.

- [ ] **Step 4: Run local dbt checks**

In the generated project, run:

```bash
dbt deps --project-dir . --profiles-dir .
dbt parse --project-dir . --profiles-dir .
python <contract-worktree>/verify-against-contract/scripts/seed_sources.py --check .
```

Expected: all commands exit 0. Inspect compiled SQL and confirm the output aliases and casts match the contract exactly.

- [ ] **Step 5: Dispatch independent artifact reviewers**

One reviewer checks workbook format and decision semantics. A second checks the ODCS contract, authored SQL, dbt manifest, and sample SQL. Fix every correctness finding, rerun the relevant local agent, then rerun both test suites and `dbt parse`.

- [ ] **Step 6: Run smell review and final verification**

Run `smell-review` in both repos and report all findings or false positives. Then run fresh full test suites, package checks, the 29-workbook drift run, the cross-repo parser handoff, author lint, `dbt deps`, and `dbt parse`.

- [ ] **Step 7: Prepare live verification**

List every Databricks profile with workspace URL and ask the user to choose one. After selection, validate and deploy the drift DAB with `--profile <chosen>`, install both skills, upload the selected workbook and code inputs, run the serverless drift job, and execute the dbt build against a selected SQL warehouse. Record the actual build verdict.

Provide paste-ready Genie Code prompts for:

1. Drift detection and campaign proposal generation.
2. Review-marker summary and runner choice.
3. Contract-to-dbt generation with five sample rows.
4. Live `dbt build` verification and verdict.
