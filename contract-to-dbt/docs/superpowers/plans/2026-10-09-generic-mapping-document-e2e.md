# Generic Mapping Document End-to-End Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Convert one mapping document from any supported input family into current-format reviewed specifications and runnable dependency-aware dbt, with directory mode implemented as repeated document runs.

**Architecture:** Extend the existing `SpecTable` and `DimensionSpec` structures instead of adding a parallel graph library. The drift skill normalises each document and emits one canonical workbook per declared relation plus a manifest. Contract-to-dbt consumes only those canonical workbooks and the manifest, preserves declared relation names through dbt aliases, and builds the resulting dependency graph.

**Tech Stack:** Python 3, pandas, OpenPyXL for reading, `zipfile` and `xml.etree.ElementTree` for OOXML-preserving writes, PyYAML, dbt-databricks, Databricks Declarative Automation Bundles.

**Spec:** `docs/superpowers/specs/2026-10-09-generic-mapping-document-e2e-design.md`

## Global Constraints

- One mapping document is the primary unit of work. Directory mode calls the same interface once per file.
- Every proposed and approved output workbook uses the packaged current campaign-format template.
- The input workbook is immutable.
- Declared catalog, schema, table, case, and materialization remain authoritative.
- Filename disagreements produce `HUMAN REVIEW REQUIRED`; they do not rename a relation.
- dbt internal node identifiers can be qualified, but published relation names must equal the spec.
- No production code contains campaign names, fixed document counts, fixed model counts, or fixed task counts.
- Unresolved review items can reach code generation, but verification must report them honestly.
- All implementation follows test-first red, green, refactor cycles.
- Genie Code CLI acceptance uses `genie exec --sandbox workspace-write --approve-for-me`; it never uses the dangerous sandbox bypass.
- Databricks commands launched by Genie Code CLI use the already selected `vm` profile explicitly.
- Preserve the untracked `/Users/eoin/git/spec-drift-detector/MEMORY.md`; never add, delete, or overwrite it.

## Review Focus

- Two declared relations with the same leaf name in different schemas must publish both exact names. Task 5 tests this with `test_same_leaf_name_uses_qualified_node_ids_and_exact_aliases`.
- A union or aggregate with repeated target-field rows must retain every contributor. Task 1 tests this with `test_derived_repeated_target_keeps_all_contributors`.
- Download aliases must coalesce only when semantically equal; a conflicting copy must remain unresolved. Task 3 tests this with `test_directory_coalesces_equal_relations_and_reports_conflicts`.
- Legacy input and current input must both emit the same current template without losing custom OOXML. Task 2 tests this with `test_canonical_writer_upgrades_legacy_and_preserves_template_parts`.
- An incomplete complex type such as bare `STRUCT` must stay unresolved and must never receive invented fields. Task 4 tests this with `test_unshaped_struct_remains_human_review_required`.

## Repository and File Map

`spec-drift-detector`:

- Modify `drift_detector.py`: input-family detection, normalised relation graph, Derived parsing, exact identity, per-document manifests, duplicate handling.
- Modify `campaign_workbook.py`: current-template validation and canonical Header/Attributes OOXML writing.
- Create `build_canonical_template.py`: reproducibly remove customer mapping values from an approved current workbook while retaining workbook structure.
- Add `resources/current_campaign_template.xlsx`: installed current-format blank template.
- Modify `build_review_notebook.py`: review several canonical outputs from one document.
- Modify `skill/SKILL.md`: document single-document and directory workflows.
- Modify `test_drift_detector.py` and `test_review_notebook.py`: parser, writer, manifest, review, and corpus-facing tests.

`contract-to-dbt-skills`:

- Modify `parse-mapping-spec/scripts/parse.py`: canonical target metadata, dependencies, provenance, and document-manifest parsing.
- Modify `parse-mapping-spec/SKILL.md` and references: define the canonical workbook and manifest contract.
- Modify `author-dbt-model/SKILL.md`; create `author-dbt-model/references/relational-patterns.md` and safe namespace macros: projection, join, union, aggregate, and exact relation naming.
- Modify `emit-dbt-project/scripts/emit.py` and `assemble_estate.py`: qualified dbt node identifiers, exact aliases, refs, schemas, and duplicate refusal.
- Modify `verify-against-contract/scripts/seed_sources.py` and `verify_notebook.py`: seed external leaves only and retain review status in evidence.
- Create `scripts/generate_dbt_bundle.py`; retain `generate_campaign_dbt_bundle.py` as a compatibility wrapper.
- Modify `scripts/run_live_demo.py`, installation scripts, runtime packaging lists, skills, and focused tests.
- Create `scripts/run_mapping_document_e2e.py`: generic local acceptance runner used for one document or a directory.
- Create `scripts/run_genie_cli_acceptance.py`: run and validate cold Genie Code CLI skill tests with durable redacted evidence.

---

### Task 1: Parse every mapping family into the existing drift graph

**Repository:** `spec-drift-detector`

**Files:**
- Modify: `drift_detector.py`
- Modify: `test_drift_detector.py`

**Interfaces:**
- Produces: `parse_mapping_document(path: str) -> DimensionSpec`
- Produces: `document_relations(spec: SpecTable | DimensionSpec) -> list[SpecTable]`
- Produces: `relation_identity(table: SpecTable) -> tuple[str, str, str]`
- Extends: `SpecColumn.contributors: list[SourceContribution]`
- Extends: `SpecTable.materialization`, `SpecTable.warnings`, and provenance fields
- Consumed by: Tasks 2 and 3

- [ ] **Step 1: Add failing tests for workbook-family detection and declared target identity**

Use existing workbook fixture helpers and add minimal Derived fixtures with `Base Object to Table Mapping` and `Derived View` sheets:

```python
def test_parse_mapping_document_detects_all_families(tmp_path):
    assert dd.parse_mapping_document(_cleansed_fixture(tmp_path / "c.xlsx")).kind == "cleansed"
    assert dd.parse_mapping_document(_presented_fixture(tmp_path / "p.xlsx")).kind == "presented"
    assert dd.parse_mapping_document(_derived_fixture(tmp_path / "d.xlsx")).kind == "derived"

def test_declared_target_wins_and_filename_mismatch_requires_review(tmp_path):
    path = _derived_fixture(
        tmp_path / "Nucleus Derived Mapping - s.wrong_name.xlsx",
        delivered_schema="marketing_and_behaviour",
        delivered_table="right_name",
    )
    document = dd.parse_mapping_document(path)
    assert dd.relation_identity(document.layers[0]) == (
        "", "marketing_and_behaviour", "right_name")
    assert any("HUMAN REVIEW REQUIRED" in warning for warning in document.layers[0].warnings)
```

- [ ] **Step 2: Run the focused tests and verify the expected failures**

Run: `pytest -q test_drift_detector.py -k 'parse_mapping_document or declared_target_wins'`

Expected: FAIL because `parse_mapping_document` and Derived dispatch do not exist.

- [ ] **Step 3: Extend the existing dataclasses without creating a parallel graph hierarchy**

Add these types and defaulted fields after the existing graph types in `drift_detector.py`:

```python
@dataclass(frozen=True)
class CellProvenance:
    sheet: str
    row: int
    column: str

@dataclass
class SourceContribution:
    relation: str = ""
    source_field: str = ""
    transform: str = ""
    filter: str = ""
    provenance: list[CellProvenance] = field(default_factory=list)
```

Add `contributors` and `provenance` to `SpecColumn`; add `materialization`, `warnings`, and
`provenance` to `SpecTable`; add `kind` and `source_path` to `DimensionSpec`. Keep defaults so
existing constructors remain valid.

- [ ] **Step 4: Implement sheet-shape dispatch and the compatibility wrapper**

```python
def parse_mapping_document(path: str) -> DimensionSpec:
    names = workbook_sheet_names(path)
    if {"Source to Cleansed - Header", "Source to Cleansed - Attributes"} <= names:
        table = parse_cleansed_mapping(path)
        return DimensionSpec([table], kind="cleansed", source_path=path)
    if {"Base Object to Table Mapping", "Derived View"} <= names:
        return parse_derived_mapping(path)
    if {"Base Object to Table Mapping", "Presented"} <= names:
        spec = parse_presented_mapping(path)
        spec.kind, spec.source_path = "presented", path
        return spec
    if {"Header", "Attributes"} <= names:
        table = parse_ods_spec(path)
        return DimensionSpec([table], kind="bronze", source_path=path)
    raise ValueError(f"unrecognised mapping document sheets: {sorted(names)}")
```

Keep `parse_spec()` as a compatibility wrapper returning its historic type where required, while all
new document workflows call `parse_mapping_document()`.

- [ ] **Step 5: Add failing tests for Presented section boundaries and Derived contributors**

```python
def test_presented_base_mapping_stops_before_delivered_assets(tmp_path):
    document = dd.parse_mapping_document(_presented_fixture(tmp_path / "p.xlsx"))
    assert {join.source_table for join in document.joins} == {"nucleus.Campaign"}
    assert "Table Name" not in {join.source_table for join in document.joins}

def test_derived_repeated_target_keeps_all_contributors(tmp_path):
    document = dd.parse_mapping_document(_derived_union_fixture(tmp_path / "d.xlsx"))
    target = next(c for c in document.layers[0].columns if c.bronze_field == "CampaignKey")
    assert [(c.relation, c.source_field) for c in target.contributors] == [
        ("nucleus.Dim_Campaign", "CampaignKey"),
        ("nucleus.Dim_Canvas", "CanvasKey"),
    ]
```

- [ ] **Step 6: Run the focused tests and verify they fail for the audited defects**

Run: `pytest -q test_drift_detector.py -k 'base_mapping_stops or repeated_target'`

Expected: FAIL because Presented currently reads three fake joins and Derived currently crashes.

- [ ] **Step 7: Implement label-anchored Derived parsing and bounded join parsing**

Implement `parse_derived_mapping()` using header labels, never fixed J/M/R positions. Read declared
targets from the delivered-assets section. Read contributors from `Derived View`, group target names
case-insensitively, retain the first complete target definition, and append every source contributor.
When repeated rows conflict on target type or nullability, retain the declared first value and add a
`HUMAN REVIEW REQUIRED` warning containing both source-cell locations.

Change `_base_object_joins()` to stop at the `Derived/Presented views delivered by this design`
section and accept both `Base Object Table` and `Base Object File/Table Name` labels.

- [ ] **Step 8: Add corpus-shaped regression tests for names and incomplete complex types**

Cover the six audited Derived target names and field counts in a parameterized fixture test. Add a
bare `STRUCT` field test that asserts the type is preserved and a review warning is present. Cover
the Presented intermediate and served relations for `Dim_Campaign` and `dim_campaign`.

- [ ] **Step 9: Run Task 1 tests and the full drift suite**

Run: `pytest -q test_drift_detector.py -k 'mapping_document or derived or presented or struct'`

Expected: PASS.

Run: `pytest -q`

Expected: all tests pass.

- [ ] **Step 10: Commit Task 1**

```bash
git add drift_detector.py test_drift_detector.py
git commit -m "feat: parse generic mapping documents"
```

### Task 2: Emit current-format canonical workbooks

**Repository:** `spec-drift-detector`

**Files:**
- Create: `build_canonical_template.py`
- Add: `resources/current_campaign_template.xlsx`
- Modify: `campaign_workbook.py`
- Modify: `skill/build.sh`
- Modify: `skill/package.sh`
- Modify: `test_drift_detector.py`

**Interfaces:**
- Consumes: `DimensionSpec`, `SpecTable`, `SpecColumn.contributors` from Task 1
- Produces: `sanitize_campaign_template(source: str, output: str) -> None`
- Produces: `write_canonical_workbook(template_path: str, output_path: str, relation: SpecTable, rows: list[dict]) -> dict`
- Produces: a manifest-ready output record with relation identity, mapping count, review count, and provenance

- [ ] **Step 1: Add failing tests for a sanitized packaged template**

```python
def test_packaged_template_is_current_and_contains_no_source_mapping_values():
    template = Path(__file__).parent / "resources/current_campaign_template.xlsx"
    assert cw.is_campaign_workbook(str(template))
    all_text = _xlsx_text(template)
    assert "Fivetran.braze" not in all_text
    assert "/Users/" not in all_text and "/Workspace/" not in all_text

def test_template_builder_preserves_package_parts_and_clears_mapping_rows(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx", custom_part=True)
    output = tmp_path / "template.xlsx"
    build_canonical_template.sanitize_campaign_template(str(source), str(output))
    assert _zip_part(output, "customXml/item1.xml") == _zip_part(source, "customXml/item1.xml")
    assert _mapped_rows(output) == []
```

- [ ] **Step 2: Run the template tests and verify they fail**

Run: `pytest -q test_drift_detector.py -k 'packaged_template or template_builder'`

Expected: FAIL because the builder and packaged template do not exist.

- [ ] **Step 3: Implement the template sanitizer using existing OOXML helpers**

`sanitize_campaign_template()` must copy the full package, then:

- clear variable values from the Header and Attributes mapping areas;
- clear customer rows from `Source to Cleansed OLD`, `Query`, and `Version` while keeping sheet XML,
  formatting, formulas, dimensions, and validation;
- retain the `Lists of values` sheet used by validation;
- preserve relationships and unknown custom parts byte-for-byte;
- leave one blank styled mapping row for later cloning.

The CLI is exact and reproducible:

```text
python build_canonical_template.py <approved-current-workbook.xlsx> <blank-template.xlsx>
```

Generate `resources/current_campaign_template.xlsx` from an approved current workbook, then run the
source-string scan before adding the binary resource.

For this implementation, run:

```bash
python build_canonical_template.py \
  '/Users/eoin/Downloads/kf_campaigns/Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx' \
  resources/current_campaign_template.xlsx
```

- [ ] **Step 4: Add failing tests for exact target metadata and mapping round-trip**

```python
def test_canonical_writer_publishes_declared_identity_and_all_contributors(tmp_path):
    relation = _relation(
        catalog="main", schema="marketing_and_behaviour", table="dim_campaign",
        columns=[_column("CampaignKey", contributors=[
            _contributor("nucleus.Dim_Campaign", "CampaignKey"),
            _contributor("nucleus.Dim_Canvas", "CanvasKey"),
        ])],
    )
    output = tmp_path / "dim_campaign.xlsx"
    record = cw.write_canonical_workbook(_template(), str(output), relation, _review_rows(relation))
    parsed = dd.parse_mapping_document(str(output))
    assert dd.relation_identity(parsed.layers[0]) == (
        "main", "marketing_and_behaviour", "dim_campaign")
    assert len(parsed.layers[0].columns[0].contributors) == 2
    assert record["mapping_rows"] == 2
```

- [ ] **Step 5: Run the writer test and verify it fails**

Run: `pytest -q test_drift_detector.py -k canonical_writer_publishes`

Expected: FAIL because the writer currently changes only Attributes and accepts only a table string.

- [ ] **Step 6: Implement the canonical writer as a wrapper around `write_campaign_workbook()`**

Add a typed wrapper that updates both canonical sheets:

```python
def write_canonical_workbook(template_path, output_path, relation, rows):
    write_campaign_workbook(
        template_path, output_path, relation.table, relation.source_system, rows,
        catalog=relation.catalog, schema=relation.schema,
    )
    return {
        "spec": output_path,
        "relation": {"catalog": relation.catalog, "schema": relation.schema,
                     "table": relation.table},
        "mapping_rows": len(rows),
        "warnings": list(relation.warnings),
    }
```

Extend the underlying writer with optional catalog and schema arguments. Update the Header sheet by
label, not fixed cells. Emit one mapping row per contributor. Put relation filters and join or union
context in `Transformation Logic`; put structured review payloads in `Comments`.

- [ ] **Step 7: Add the legacy upgrade and custom-part regression test**

```python
def test_canonical_writer_upgrades_legacy_and_preserves_template_parts(tmp_path):
    output = _write_from_legacy_input(tmp_path)
    assert cw.is_campaign_workbook(str(output))
    assert not cw.is_legacy_campaign_workbook(str(output))
    assert _zip_part(output, "customXml/item1.xml") == _zip_part(_template(), "customXml/item1.xml")
```

- [ ] **Step 8: Package the template in every runtime artifact**

Update build and package allowlists. Add a packaging test that opens the built skill archive and
asserts `resources/current_campaign_template.xlsx` exists and passes `is_campaign_workbook()`.

- [ ] **Step 9: Run Task 2 tests and the full drift suite**

Run: `pytest -q test_drift_detector.py -k 'template or canonical_writer or legacy'`

Expected: PASS.

Run: `pytest -q`

Expected: all tests pass.

- [ ] **Step 10: Commit Task 2**

```bash
git add build_canonical_template.py campaign_workbook.py resources/current_campaign_template.xlsx \
  skill/build.sh skill/package.sh test_drift_detector.py
git commit -m "feat: emit current mapping specifications"
```

### Task 3: Run review and apply per document, with directory composition

**Repository:** `spec-drift-detector`

**Files:**
- Modify: `drift_detector.py`
- Modify: `build_review_notebook.py`
- Modify: `skill/SKILL.md`
- Modify: `README.md`
- Modify: `test_drift_detector.py`
- Modify: `test_review_notebook.py`

**Interfaces:**
- Consumes: `parse_mapping_document()` and `write_canonical_workbook()`
- Produces: `run_mapping_document(source_spec: str, template: str, ...) -> dict`
- Produces: `run_mapping_directory(input_dir: str, template: str, ...) -> dict`
- Writes: `document.outputs.json` for one input and `directory.outputs.json` for repeated inputs

- [ ] **Step 1: Add a failing single-document output-manifest test**

```python
def test_presented_document_emits_one_canonical_spec_per_declared_relation(tmp_path):
    result = dd.run_mapping_document(
        _presented_fixture(tmp_path / "input.xlsx"), _template(), out_dir=tmp_path / "run")
    assert [(o["relation"]["schema"], o["relation"]["table"]) for o in result["outputs"]] == [
        ("nucleus", "Dim_Campaign"),
        ("marketing_and_behaviour", "dim_campaign"),
    ]
    assert all(cw.is_campaign_workbook(o["spec"]) for o in result["outputs"])
    assert result["input"]["kind"] == "presented"
```

- [ ] **Step 2: Run the test and verify it fails**

Run: `pytest -q test_drift_detector.py -k presented_document_emits`

Expected: FAIL because the document runner and multi-output manifest do not exist.

- [ ] **Step 3: Implement the one-document runner and stable manifest shape**

Write `document.outputs.json` with this structure:

```json
{
  "schema_version": 1,
  "input": {"path": "...", "sha256": "...", "kind": "presented"},
  "outputs": [{
    "spec": ".../proposed/marketing_and_behaviour.dim_campaign.xlsx",
    "relation": {"catalog": "", "schema": "marketing_and_behaviour", "table": "dim_campaign"},
    "materialization": "view",
    "dependencies": ["nucleus.Dim_Campaign"],
    "mapping_rows": 24,
    "review_summary": {"proposal": 0, "human_review_required": 0}
  }],
  "mapping_rows_parsed": 48,
  "mapping_rows_emitted": 48
}
```

Use a filesystem-safe hash only in output filenames when two declared relations would otherwise
share a filename. Never change the relation stored inside the workbook.

- [ ] **Step 4: Add failing review/apply tests for several relation outputs**

```python
def test_apply_decisions_rewrites_each_relation_and_keeps_manifest(tmp_path):
    run = _run_presented_document(tmp_path)
    decisions = _accept_first_and_defer_second(run)
    reviewed = dd.apply_document_decisions(run["manifest"], decisions)
    assert len(reviewed["outputs"]) == 2
    assert all(Path(o["spec"]).exists() for o in reviewed["outputs"])
    assert reviewed["review_summary"]["accepted"] == 1
    assert reviewed["review_summary"]["deferred"] == 1
```

- [ ] **Step 5: Run the review test and verify it fails**

Run: `pytest -q test_drift_detector.py -k apply_decisions_rewrites_each_relation`

Expected: FAIL because apply currently rejects `DimensionSpec` and assumes one output stem.

- [ ] **Step 6: Generalise review items, decisions, and the native notebook**

Use `document_relations()` in proposal generation and apply. Include relation identity in every
review ID. Update the notebook to load `document.outputs.json`, show findings grouped by relation,
and apply decisions to all canonical outputs in one click. Keep JSON upload as an advanced fallback.

- [ ] **Step 7: Add failing directory duplicate tests**

```python
def test_directory_coalesces_equal_relations_and_reports_conflicts(tmp_path):
    _write_semantically_equal_copies(tmp_path, "dim_campaign")
    _write_conflicting_copy(tmp_path, "dim_campaign_tag")
    result = dd.run_mapping_directory(str(tmp_path), _template(), out_dir=tmp_path / "run")
    assert result["physical_documents"] == 3
    assert result["logical_documents"] == 2
    assert len(result["duplicates"]["coalesced"]) == 1
    assert result["conflicts"][0]["status"] == "human_review_required"
    assert "_2" not in json.dumps(result)
```

- [ ] **Step 8: Implement semantic duplicate grouping and failure isolation**

Fingerprint the normalised relation graph, not XLSX bytes or copy-suffixed filenames. Group by
case-insensitive declared relation identity. Coalesce equal graphs while preserving every source
path. Record differing graphs as unresolved conflicts. Catch errors per document and continue; write
passed, review-required, and failed summaries.

- [ ] **Step 9: Update CLI and skill instructions**

Keep the existing file or directory positional input. Default to the installed packaged template;
retain `--campaign-template` as an explicit pin. Document the one-document output manifest first and
directory composition second. Remove fixed campaign counts from runtime instructions.

- [ ] **Step 10: Run Task 3 tests and the full drift suite**

Run: `pytest -q test_drift_detector.py test_review_notebook.py -k 'document or directory or review'`

Expected: PASS.

Run: `pytest -q`

Expected: all tests pass.

- [ ] **Step 11: Commit Task 3**

```bash
git add drift_detector.py build_review_notebook.py skill/SKILL.md README.md \
  test_drift_detector.py test_review_notebook.py
git commit -m "feat: review mapping documents generically"
```

### Task 4: Parse canonical document manifests into contracts

**Repository:** `contract-to-dbt-skills`

**Files:**
- Modify: `parse-mapping-spec/scripts/parse.py`
- Modify: `parse-mapping-spec/SKILL.md`
- Modify: `parse-mapping-spec/references/odcs-shape.md`
- Modify: `parse-mapping-spec/references/template-layout.md`
- Modify: `tests/test_parse_kf.py`

**Interfaces:**
- Consumes: `document.outputs.json` and current-format workbooks from Task 3
- Produces: `parse_document_manifest(manifest_path: str, out_dir: str) -> list[dict]`
- Writes: one `contract.yaml` and `constraint-brief.md` per relation plus `contract-manifest.json`
- Consumed by: Tasks 5 and 6

- [ ] **Step 1: Add failing tests for declared Header identity instead of source-table identity**

```python
def test_canonical_parser_uses_declared_target_not_source_table(tmp_path):
    workbook = _canonical_workbook(
        tmp_path / "spec.xlsx",
        catalog="main", schema="marketing_and_behaviour", table="dim_campaign",
        source_table="nucleus.Dim_Campaign",
    )
    contract, _ = parse.parse_mapping(str(workbook))
    assert _contract_cp(contract, "x-relation") == {
        "catalog": "main", "schema": "marketing_and_behaviour", "table": "dim_campaign"}
    assert _table(contract)["name"] == "dim_campaign"
```

- [ ] **Step 2: Run the identity test and verify it fails**

Run: `pytest -q tests/test_parse_kf.py -k declared_target_not_source_table`

Expected: FAIL because `_cleansed_target()` currently reads the first `Source File/Table Name`.

- [ ] **Step 3: Parse canonical Header metadata by label and retain compatibility**

Add `_canonical_relation(header, attrs) -> dict[str, str]`. It reads the canonical target catalog,
schema, and table labels. If canonical metadata is absent, retain the old Cleansed fallback for
backward compatibility and add `x-warning`; canonical document mode rejects that fallback before
dbt generation.

Add these contract custom properties:

```yaml
- property: x-relation
  value: {catalog: main, schema: marketing_and_behaviour, table: dim_campaign}
- property: x-layer
  value: served
- property: x-materialization
  value: {mode: view}
```

- [ ] **Step 4: Add failing tests for dependencies, contributors, and review status**

```python
def test_document_manifest_preserves_dependencies_and_contributors(tmp_path):
    manifest = _canonical_document_manifest(tmp_path, outputs=[
        _output("nucleus", "Dim_Campaign", dependencies=[]),
        _output("marketing_and_behaviour", "dim_campaign",
                dependencies=["nucleus.Dim_Campaign"]),
    ])
    units = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))
    served = next(u for u in units if u["relation"]["table"] == "dim_campaign")
    contract = yaml.safe_load(Path(served["contract"]).read_text())
    assert _contract_cp(contract, "x-dependencies") == ["nucleus.Dim_Campaign"]
    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 1
    assert len(_prop(contract, "CampaignKey", "x-source-contributors")) == 2
```

- [ ] **Step 5: Run the manifest test and verify it fails**

Run: `pytest -q tests/test_parse_kf.py -k document_manifest_preserves`

Expected: FAIL because the parser accepts one spreadsheet only and discards multi-contributor data.

- [ ] **Step 6: Implement document-manifest parsing with one output directory per relation**

`parse_document_manifest()` validates `schema_version == 1`, resolves every spec path relative to the
manifest, calls `parse_mapping()`, and merges relation-level metadata into custom properties. It
writes stable directories using a safe qualified identifier such as
`marketing_and_behaviour__dim_campaign`, never changing the relation stored inside the contract.

Write `contract-manifest.json` entries with this exact minimum shape:

```json
{
  "relation": {"catalog": "", "schema": "marketing_and_behaviour", "table": "dim_campaign"},
  "node_id": "marketing_and_behaviour__dim_campaign",
  "contract": ".../contract.yaml",
  "brief": ".../constraint-brief.md",
  "dependencies": ["nucleus.Dim_Campaign"],
  "review_summary": {"human_review_required": 1}
}
```

- [ ] **Step 7: Add the incomplete complex-type review test**

```python
def test_unshaped_struct_remains_human_review_required(tmp_path):
    contract, _ = parse.parse_mapping(str(_canonical_struct_workbook(tmp_path)))
    assert _table(contract)["properties"][0]["physicalType"] == "STRUCT"
    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 1
    assert "field shape" in _contract_cp(contract, "x-review-items")[0]["note"]
```

The parser must never replace bare `STRUCT` with a guessed structure or `STRING`.

- [ ] **Step 8: Update skill and reference contracts**

Document canonical Header target identity, contributor metadata, `document.outputs.json`, and
`contract-manifest.json`. State that plain workbook mode remains supported for compatibility, while
the generic end-to-end path uses the document manifest.

- [ ] **Step 9: Run Task 4 tests and the full contract suite**

Run: `pytest -q tests/test_parse_kf.py`

Expected: PASS.

Run: `pytest -q`

Expected: all tests pass.

- [ ] **Step 10: Commit Task 4**

```bash
git add parse-mapping-spec tests/test_parse_kf.py
git commit -m "feat: parse canonical mapping documents"
```

### Task 5: Author and emit dependency-aware dbt with exact relation names

**Repository:** `contract-to-dbt-skills`

**Files:**
- Modify: `author-dbt-model/SKILL.md`
- Create: `author-dbt-model/references/relational-patterns.md`
- Create: `author-dbt-model/assets/macros/generate_database_name.sql`
- Create: `author-dbt-model/assets/macros/generate_schema_name.sql`
- Modify: `emit-dbt-project/scripts/emit.py`
- Modify: `emit-dbt-project/scripts/assemble_estate.py`
- Modify: `emit-dbt-project/SKILL.md`
- Modify: `contract-to-dbt/SKILL.md`
- Modify: `tests/test_emit.py`
- Modify: `tests/test_author_lint.py`

**Interfaces:**
- Consumes: `contract-manifest.json` and authored SQL keyed by internal `node_id`
- Produces: `_node_id(contract: dict) -> str`
- Produces: exact `alias`, `schema`, and `database` configs from `x-relation`
- Produces: dependency refs between internal node identifiers

- [ ] **Step 1: Add failing tests for exact published names and qualified node identifiers**

```python
def test_same_leaf_name_uses_qualified_node_ids_and_exact_aliases(tmp_path):
    units = [
        (_contract("main", "nucleus", "Dim_Campaign"), "select 1 as CampaignKey"),
        (_contract("main", "marketing_and_behaviour", "Dim_Campaign"),
         "select CampaignKey from {{ ref('nucleus__Dim_Campaign') }}"),
    ]
    emit.assemble_estate(units, str(tmp_path), mode="new")
    assert (tmp_path / "models/presented/nucleus__Dim_Campaign.sql").exists()
    assert (tmp_path / "models/served/marketing_and_behaviour__Dim_Campaign.sql").exists()
    served = _schema_model(tmp_path, "marketing_and_behaviour__Dim_Campaign")
    assert served["config"]["alias"] == "Dim_Campaign"
    assert served["config"]["schema"] == "marketing_and_behaviour"
    assert served["config"]["database"] == "main"
```

- [ ] **Step 2: Run the naming test and verify it fails**

Run: `pytest -q tests/test_emit.py -k same_leaf_name`

Expected: FAIL because emit currently suffixes duplicate leaf names and publishes the suffix.

- [ ] **Step 3: Implement relation and node identity helpers**

```python
def _relation(contract):
    return _custom_property(contract, "x-relation") or {
        "catalog": "", "schema": "", "table": contract["schema"][0]["name"]}

def _node_id(contract):
    relation = _relation(contract)
    return _model_name("__".join(x for x in (relation["schema"], relation["table"]) if x))
```

Use `_node_id()` for dbt filenames and schema-model names. Add `alias`, `schema`, and `database`
config from `_relation()`. Add safe generic `generate_schema_name` and `generate_database_name`
macros that return an explicit custom value unchanged. Pattern-pack namespace macros remain ignored.

Use these exact macro behaviours:

```sql
{% macro generate_database_name(custom_database_name=none, node=none) -%}
  {%- set verify_catalog = env_var('C2DBT_VERIFY_CATALOG', '') -%}
  {{ verify_catalog if verify_catalog else (custom_database_name or target.database) }}
{%- endmacro %}
```

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- set declared = custom_schema_name or target.schema -%}
  {%- set verify_prefix = env_var('C2DBT_VERIFY_SCHEMA_PREFIX', '') -%}
  {{ verify_prefix ~ '__' ~ declared if verify_prefix else declared }}
{%- endmacro %}
```

Change macro copying so these two generic macros are installed, while same-named pattern-pack macros
remain excluded.

- [ ] **Step 4: Add failing tests for dependency refs and refusal to fabricate sources**

```python
def test_internal_dependency_emits_ref_and_no_raw_source(tmp_path):
    upstream = _contract("main", "nucleus", "Dim_Campaign")
    served = _contract("main", "marketing_and_behaviour", "dim_campaign",
                       dependencies=["nucleus.Dim_Campaign"])
    emit.assemble_estate([
        (upstream, "select 1 as CampaignKey"),
        (served, "select CampaignKey from {{ ref('nucleus__Dim_Campaign') }}"),
    ], str(tmp_path), mode="new")
    assert "dim_campaign" not in _source_table_names(tmp_path)

def test_emit_requires_authored_sql_instead_of_writing_stub(tmp_path):
    with pytest.raises(ValueError, match="authored SQL"):
        emit.emit_project(_contract("main", "s", "t"), {}, str(tmp_path), mode="new")
```

- [ ] **Step 5: Run the source tests and verify they fail**

Run: `pytest -q tests/test_emit.py -k 'internal_dependency or requires_authored_sql'`

Expected: FAIL because emit currently falls back to a raw-source stub and source declaration.

- [ ] **Step 6: Make project assembly dependency-aware and conflict-safe**

Plan every contract by case-insensitive full relation identity. Coalesce semantically equal contracts;
raise on different contracts for the same relation. Never append `_2`. Require authored SQL for each
node. Create `sources.yml` only from actual `source()` calls found in SQL and staging models. Validate
that every declared dependency maps to a unit and that authored SQL contains the expected `ref()`.

- [ ] **Step 7: Add relational authoring patterns and lint tests**

Create `relational-patterns.md` with executable patterns:

```sql
-- join
select s.CampaignKey, d.Channel
from {{ ref('nucleus__Fact_Campaign') }} s
left join {{ ref('nucleus__Dim_Campaign') }} d on s.CampaignKey = d.CampaignKey

-- union
select CampaignKey, 'campaign' as SourceKind from {{ ref('nucleus__Dim_Campaign') }}
union all
select CanvasKey as CampaignKey, 'canvas' as SourceKind from {{ ref('nucleus__Dim_Canvas') }}
```

Add aggregate guidance that groups only by declared non-aggregate outputs. Update `author_lint.py`
tests so undeclared sources, missing refs, and invented columns fail before dbt.

- [ ] **Step 8: Update the orchestrator skill to summarise unresolved review items**

Before authoring, report counts from each contract unit. Present Accept, Reject, Defer, and
proceed-as-supplied choices. When proceeding, keep the declared current value and copy unresolved
items into the emitted project manifest.

- [ ] **Step 9: Run Task 5 tests and the full contract suite**

Run: `pytest -q tests/test_emit.py tests/test_author_lint.py tests/test_compliance.py`

Expected: PASS.

Run: `pytest -q`

Expected: all tests pass.

- [ ] **Step 10: Commit Task 5**

```bash
git add author-dbt-model emit-dbt-project contract-to-dbt tests/test_emit.py tests/test_author_lint.py
git commit -m "feat: emit dependency-aware dbt models"
```

### Task 6: Generate samples, verification evidence, and dynamic workspace tasks

**Repository:** `contract-to-dbt-skills`

**Files:**
- Modify: `verify-against-contract/scripts/seed_sources.py`
- Modify: `verify-against-contract/scripts/verdict.py`
- Modify: `verify-against-contract/scripts/verify_notebook.py`
- Modify: `verify-against-contract/SKILL.md`
- Modify: `scripts/run_live_demo.py`
- Create: `scripts/generate_dbt_bundle.py`
- Modify: `scripts/generate_campaign_dbt_bundle.py`
- Modify: `scripts/runtime-files.sh`
- Modify: `scripts/install.sh`
- Modify: `scripts/package.sh`
- Create: `tests/test_generate_dbt_bundle.py`
- Modify: `tests/test_generate_campaign_dbt_bundle.py`
- Modify: `tests/test_seed.py`
- Modify: `tests/test_live_demo.py`
- Modify: `tests/test_verdict.py`
- Modify: `tests/test_verify_notebook.py`

**Interfaces:**
- Consumes: emitted dbt project, dbt `manifest.json`, contract review summaries
- Produces: sample SQL for actual external `source()` leaves only
- Produces: disposable verification mapping without changing production relation config
- Produces: a DAB job with one task per non-ephemeral model and manifest-derived dependencies

- [ ] **Step 1: Add failing sample-generation tests for a model-only dependency graph**

```python
def test_sample_generation_seeds_external_leaves_only(tmp_path):
    project = _project_with_models(
        sources=["raw_campaign"],
        refs=[("nucleus__Dim_Campaign", "marketing_and_behaviour__dim_campaign")],
    )
    sql = seed.build_sample_sql(str(project), "demo", rows=2, sample_mode=True)
    joined = "\n".join(sql)
    assert "raw_campaign" in joined
    assert "Dim_Campaign" not in joined
    assert "dim_campaign" not in joined
```

- [ ] **Step 2: Run the sample test and verify it fails if internal sources are fabricated**

Run: `pytest -q tests/test_seed.py -k external_leaves_only`

Expected: FAIL until Task 5 source emission and seed lookup agree on external leaves.

- [ ] **Step 3: Add safe multi-schema verification tests**

Production relation configuration remains exact. Live verification remaps it only when both
`C2DBT_VERIFY_CATALOG` and `C2DBT_VERIFY_SCHEMA_PREFIX` are set to disposable targets:

```python
def test_live_demo_maps_declared_schemas_into_disposable_verification_schemas(tmp_path):
    manifest = _manifest_nodes([
        ("nucleus__Dim_Campaign", "demo_catalog", "tmp_mapping__nucleus", "Dim_Campaign"),
        ("marketing_and_behaviour__dim_campaign", "demo_catalog",
         "tmp_mapping__marketing_and_behaviour", "dim_campaign"),
    ])
    allowed = live._declared_verification_targets(_contract_manifest(tmp_path),
                                                   "demo_catalog", "tmp_mapping")
    assert live._validate_manifest_targets(manifest, allowed) == 2

def test_live_demo_refuses_non_disposable_verification_prefix():
    with pytest.raises(live.SafetyError, match="disposable"):
        live._verification_namespace("main", "nucleus")
```

- [ ] **Step 4: Run the safety tests and verify they fail**

Run: `pytest -q tests/test_live_demo.py -k 'declared_schemas or verification_prefix'`

Expected: FAIL because live demo currently requires one global model schema and forbids namespace macros.

- [ ] **Step 5: Implement explicit verification namespace mapping**

The safe generic namespace macros created in Task 5 use exact declared catalog and schema when verify
variables are absent. When both verify variables are present, they map every declared catalog to the
requested disposable catalog and every schema to `<prefix>__<declared_schema>`.

Replace the single-schema manifest check with an allowlist built from `contract-manifest.json` and
the verification mapping. Require every mapped schema to match the existing disposable-schema rule.
Persist the declared-to-verification mapping in `manifest-validation.json`.

- [ ] **Step 6: Add failing verdict tests for unresolved review items**

```python
def test_successful_build_with_unresolved_review_returns_review_required(tmp_path):
    results = _successful_run_results(tmp_path)
    status, errors = verdict.verdict_from_run_results(
        str(results), dbt_available=True,
        review_summary={"human_review_required": 2, "deferred": 1},
    )
    assert status == "review_required"
    assert "2 human-review-required" in errors[0]
```

Update notebook and local evidence to include review counts. A successful build can prove SQL runs,
but it cannot call unresolved business decisions equivalent.

- [ ] **Step 7: Add failing generic bundle graph tests**

```python
def test_bundle_creates_dynamic_tasks_with_dependencies(tmp_path):
    project = _dbt_project(tmp_path, models={
        "nucleus__Dim_Campaign": [],
        "marketing_and_behaviour__dim_campaign": ["nucleus__Dim_Campaign"],
    })
    bundle.generate(project, tmp_path / "bundle", "demo_catalog", "tmp_models", "warehouse")
    job = _bundle_job(tmp_path / "bundle")
    assert len(job["tasks"]) == 2
    tasks = {task["description"].removeprefix("dbt model: "): task for task in job["tasks"]}
    assert tasks["marketing_and_behaviour__dim_campaign"]["depends_on"] == [{
        "task_key": tasks["nucleus__Dim_Campaign"]["task_key"]}]
```

- [ ] **Step 8: Run the bundle test and verify it fails**

Run: `pytest -q tests/test_generate_dbt_bundle.py -k dynamic_tasks`

Expected: FAIL because the existing script requires 29 models, removes `event`, and has no dependencies.

- [ ] **Step 9: Implement the generic bundle generator and compatibility wrapper**

Read non-ephemeral project models and their model dependencies from dbt `manifest.json`. Copy the
same positive allowlist of project files used by the campaign script. Create one task per model,
using manifest dependencies as DAB `depends_on`. Include every model. Name the bundle and resource
from a safe `--name` argument with default `mapping-document-dbt`.

Replace `generate_campaign_dbt_bundle.py` with a thin import-and-call wrapper. Existing callers keep
working, but fixed counts and exclusions disappear. Update its regression tests to assert equivalence
with the generic generator rather than 28 tasks.

- [ ] **Step 10: Run Task 6 tests and the full contract suite**

Run: `pytest -q tests/test_seed.py tests/test_live_demo.py tests/test_verdict.py \
  tests/test_verify_notebook.py tests/test_generate_dbt_bundle.py \
  tests/test_generate_campaign_dbt_bundle.py`

Expected: PASS.

Run: `pytest -q`

Expected: all tests pass.

- [ ] **Step 11: Commit Task 6**

```bash
git add verify-against-contract scripts tests
git commit -m "feat: verify generic dbt dependency graphs"
```

### Task 7: Prove the generic flow against the campaign acceptance corpus

**Repositories:** `spec-drift-detector` and `contract-to-dbt-skills`

**Files:**
- Create: `contract-to-dbt-skills/scripts/run_mapping_document_e2e.py`
- Create: `contract-to-dbt-skills/scripts/run_genie_cli_acceptance.py`
- Create: `contract-to-dbt-skills/tests/test_mapping_document_e2e.py`
- Create: `contract-to-dbt-skills/tests/test_genie_cli_acceptance.py`
- Create: `contract-to-dbt-skills/examples/genie-cli-prompts.md`
- Modify: `contract-to-dbt-skills/examples/workspace-genie-prompts.md`
- Modify: `contract-to-dbt-skills/examples/live-demo-runbook.md`
- Modify: `contract-to-dbt-skills/tests/test_genie_demo_prompts.py`
- Modify: `contract-to-dbt-skills/tests/test_package_content.py`
- Modify: `spec-drift-detector/skill/SKILL.md`
- Modify: packaging and installation lists in both repositories if acceptance finds missing runtime files

**Interfaces:**
- Consumes: one mapping path or directory, installed drift skill, installed contract skill
- Produces: a resumable work directory with drift, review, contract, dbt, sample, and build evidence
- Produces: two short browser Genie prompts that name the installed skills and hide internal IDs
- Produces: three non-interactive Genie Code CLI test records with JSONL and final-message evidence

- [ ] **Step 1: Add a failing orchestration test with one Presented document**

```python
def test_runner_stops_for_review_then_resumes_into_contract_flow(tmp_path):
    first = runner.run(_options(tmp_path, apply_decisions=False))
    assert first["status"] == "review_required"
    assert len(first["canonical_specs"]) == 2
    _write_accept_decisions(first)
    second = runner.run(_options(tmp_path, apply_decisions=True, resume=first["workdir"]))
    assert second["status"] in {"equivalent", "review_required"}
    assert second["dbt"]["parse_returncode"] == 0
    assert second["dbt"]["build_returncode"] == 0
```

The unit test stubs external agent authoring with checked fixture SQL. It exercises real manifests,
parsers, emitter, seeder, and verdict code.

- [ ] **Step 2: Run the orchestration test and verify it fails**

Run: `pytest -q tests/test_mapping_document_e2e.py -k stops_for_review`

Expected: FAIL because the generic resumable runner does not exist.

- [ ] **Step 3: Implement the smallest resumable orchestration script**

The runner must call existing scripts instead of duplicating their logic. It writes `state.json`
after each stage and accepts `--resume <workdir>`. It never authors SQL itself. In agent use, the
contract skill authors SQL between the `contracts_ready` and `dbt_ready` states. Tests inject fixture
SQL through `--authored-manifest`.

Supported stages are exact: `canonical_specs_ready`, `review_required`, `contracts_ready`,
`dbt_ready`, and `verified`. Every state contains paths and fingerprints needed to resume without
reusing stale evidence.

- [ ] **Step 4: Update browser Genie prompts and their regression tests**

Prompt 1:

```text
Use the installed spec-drift-detector skill on this mapping document. Convert every declared model
to the latest canonical spec format, create the native review notebook, and stop for my review.
```

Prompt 2:

```text
I completed the review. Use the installed contract-to-dbt skill on the approved canonical specs.
Generate sample data and runnable dbt, then run dbt parse and dbt build. Show exact published relation
names, review counts, sample counts, and the final verdict.
```

Tests reject job IDs, profile names, CLI commands, fingerprints, and local implementation paths in
the browser prompts.

- [ ] **Step 5: Add failing tests for safe Genie Code CLI command construction**

```python
def test_genie_cli_uses_workspace_sandbox_and_captures_evidence(tmp_path):
    command = acceptance.genie_exec_command(
        cwd=tmp_path / "repo", writable=[tmp_path / "work"],
        prompt="Use the installed spec-drift-detector skill.", ephemeral=True,
        jsonl=tmp_path / "events.jsonl", final_message=tmp_path / "final.txt")
    assert command[:2] == ["genie", "exec"]
    assert "--sandbox" in command and "workspace-write" in command
    assert "--approve-for-me" in command and "--ephemeral" in command
    assert "--json" in command and "--output-last-message" in command
    assert not any("dangerously-bypass" in value for value in command)
    assert "-p" not in command  # Genie -p selects a Genie config, not the Databricks profile.

def test_genie_cli_resume_uses_recorded_session_id_not_last(tmp_path):
    session_id = acceptance.session_id_from_jsonl(_session_events(tmp_path, "session-123"))
    command = acceptance.genie_resume_command(session_id, "Continue after review.")
    assert command[:3] == ["genie", "exec", "resume"]
    assert "session-123" in command
    assert "--last" not in command
```

- [ ] **Step 6: Run the CLI harness tests and verify they fail**

Run: `pytest -q tests/test_genie_cli_acceptance.py`

Expected: FAIL because the Genie Code CLI acceptance harness does not exist.

- [ ] **Step 7: Implement the Genie Code CLI acceptance harness and prompts**

`run_genie_cli_acceptance.py` first runs `genie doctor --json` and records the redacted report. It
requires Genie Code CLI `0.1.0-beta.2` or newer. If `doctor` reports that a newer release is required,
the operator runs `genie update` and repeats `doctor` before the tests.

The harness runs `genie exec` through `subprocess.Popen`, writes stdout JSONL directly to an evidence
file, writes the final message with `--output-last-message`, and redacts bearer tokens before any
summary is persisted. It passes `--sandbox workspace-write --approve-for-me`; it does not use the
dangerous bypass. It parses the saved session identifier from JSONL for the resumed handoff run.

Create these cold prompts in `examples/genie-cli-prompts.md`:

1. **Drift-only:** process one Presented workbook with the installed `spec-drift-detector` skill,
   emit both declared relations in the latest spec format, create native review, and stop.
2. **Contract-only:** process an approved canonical Derived workbook with the installed
   `contract-to-dbt` skill, generate fixture samples and dbt, then run local `dbt parse`.
3. **Resumed handoff:** resume the recorded drift session after fixture decisions exist, run the
   installed `contract-to-dbt` skill, and complete sample loading plus `dbt build`. The prompt states
   that every Databricks CLI call must include `--profile vm`.

The command builder uses `-C` for the owning repository and `--add-dir` for the other repository,
the selected input, and the isolated work directory. It does not pass `-p vm`; that option belongs to
Genie configuration, not Databricks authentication.

- [ ] **Step 8: Run all local unit suites before corpus work**

Run in `spec-drift-detector`: `pytest -q`

Run in `contract-to-dbt-skills`: `pytest -q`

Expected: both pass.

- [ ] **Step 9: Run the generic directory workflow over the 49-file corpus**

Use `/Users/eoin/Downloads/kf_campaigns` as input. Do not copy customer workbooks into git. Verify
from manifests:

- 49 physical inputs and 47 logical documents;
- 29 Cleansed, 12 unique Presented, and six Derived documents;
- five legacy Cleansed inputs upgraded to current format;
- 59 canonical relation workbooks;
- each workbook passes current-format validation and parse-back equality;
- every input mapping row is emitted or appears in a reported conflict;
- `nucleus.Dim_Campaign`, `marketing_and_behaviour.dim_campaign`,
  `nucleus.Dim_Campaign_Tag`, and `marketing_and_behaviour.dim_campaign_tag` remain exact.

If the parsed manifests yield a different relation count, inspect the evidence and update the test
fixture expectation only when the spec proves the count, never to make the run green.

- [ ] **Step 10: Dispatch local author subagents by independent document manifest**

Each subagent runs the installed local `contract-to-dbt` skill on a disjoint manifest set and writes
authored SQL plus its unit manifest. Assemble all units once. A fresh reviewer checks the combined
project for unresolved refs, missing mappings, invented sources, and relation-name drift.

- [ ] **Step 11: Run local parse and live build verification**

Run `dbt parse` on the assembled project locally. Use the already selected Databricks profile `vm`
for the live verification step. Create only disposable source and model schemas. Run sample loading
and `dbt build --select '*'`. Record fresh run results and require zero parse or build failures.

- [ ] **Step 12: Deploy updated skills and the dynamic DAB to `vm`**

Use Databricks core, DAB, and Jobs skills. Deploy both runtime skill directories, compare every local
runtime-file hash with its workspace copy, deploy the generated job, and run every model task. Wait
for a terminal result and record task counts plus failures. Browser prompts must not contain the job
identifier.

- [ ] **Step 13: Run three cold Genie Code CLI acceptance tests**

Run:

```bash
python scripts/run_genie_cli_acceptance.py \
  --genie "$(command -v genie)" \
  --drift-repo /path/to/spec-drift-worktree \
  --contract-repo /path/to/contract-to-dbt-worktree \
  --input /Users/eoin/Downloads/kf_campaigns \
  --workdir /tmp/mapping-genie-acceptance \
  --databricks-profile vm
```

Require all three records to report success for their expected stopping point. Validate produced
workbooks, manifests, dbt parse evidence, resumed session identity, live build evidence, and exact
relation names. A final message without matching files and fresh command evidence is a failure.

- [ ] **Step 14: Run a cold browser-Genie simulation**

Give the two prompts to a fresh local subagent with no implementation context. It must locate the
installed skills, process one Presented document, stop for native review, resume, and report parse and
build evidence without asking for internal IDs or shell commands.

- [ ] **Step 15: Run smell review and both full suites**

Run: `smell-review /path/to/spec-drift-worktree`

Run: `smell-review /path/to/contract-to-dbt-worktree`

Run both `pytest -q` suites again after any fixes. Report false positives from notebook magic,
generated fixtures, or internal plan examples explicitly.

- [ ] **Step 16: Commit docs and orchestrator updates in their owning repositories**

In `contract-to-dbt-skills`:

```bash
git add scripts/run_mapping_document_e2e.py scripts/run_genie_cli_acceptance.py examples \
  tests/test_mapping_document_e2e.py tests/test_genie_cli_acceptance.py \
  tests/test_genie_demo_prompts.py tests/test_package_content.py \
  scripts/runtime-files.sh scripts/install.sh scripts/package.sh
git commit -m "feat: run mapping documents end to end"
```

In `spec-drift-detector`, if acceptance required runtime-list or instruction fixes:

```bash
git add skill README.md
git commit -m "docs: finalise generic mapping workflow"
```

## Final Verification

- [ ] Run `git diff --check` in both worktrees.
- [ ] Run `pytest -q` in both worktrees and record pass counts.
- [ ] Confirm no customer workbook is tracked with `git ls-files | rg 'Nucleus .* Mapping'`.
- [ ] Confirm no fixed campaign counts remain in runtime code with `rg 'EXPECTED_TOTAL|campaign_dbt_28|28-model'`.
- [ ] Confirm no `_2` collision fallback remains in the generic emitter or directory combiner.
- [ ] Confirm every canonical workbook passes current-format validation.
- [ ] Confirm local dbt parse and the fresh `vm` dbt build both succeeded.
- [ ] Confirm `genie doctor --json` reports a usable Genie Code CLI installation.
- [ ] Confirm drift-only, contract-only, and resumed handoff Genie Code CLI records contain matching artifacts and fresh evidence.
- [ ] Confirm Genie Code CLI commands used workspace-write sandboxing and did not use the dangerous bypass.
- [ ] Confirm all deployed model tasks reached success or report each exact failure.
- [ ] Confirm local and workspace runtime hashes match for both skills.
- [ ] Run a final whole-branch code review, fix Important findings, and re-run affected checks.
- [ ] Use `superpowers:finishing-a-development-branch` for both repositories. Do not create git tags.
