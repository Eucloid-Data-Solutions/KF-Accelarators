from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import openpyxl


ROOT = Path(__file__).resolve().parent.parent
CURRENT = ROOT / "examples/current-mapping-document"
DRIFT_REPO = ROOT.parent / "spec-drift-detector-generic-mapping-document-e2e"
BUILDER = ROOT / "examples/scripts/build_example.py"

_builder_spec = importlib.util.spec_from_file_location("current_example_test_builder", BUILDER)
builder = importlib.util.module_from_spec(_builder_spec)
_builder_spec.loader.exec_module(builder)


def _manifest(name: str) -> dict:
    return json.loads((CURRENT / name).read_text())


def _repo_path(value: str) -> Path:
    path = Path(value)
    assert not path.is_absolute()
    return CURRENT / path


def test_current_example_parses_two_relations_and_uses_current_headers():
    drift = builder._drift_module(DRIFT_REPO)
    document = drift.parse_mapping_document(str(CURRENT / "input.xlsx"))
    relations = {drift.relation_identity(item) for item in drift.document_relations(document)}

    assert relations == {
        ("", "nucleus", "Dim_Campaign"),
        ("", "marketing_and_behaviour", "dim_campaign"),
    }
    proposed = _manifest("document.outputs.json")
    assert {tuple(output["relation"][key] for key in ("catalog", "schema", "table"))
            for output in proposed["outputs"]} == relations
    workbook = openpyxl.load_workbook(_repo_path(proposed["outputs"][0]["spec"]), read_only=True)
    headers = {" ".join(str(value).split()) for row in workbook["Source to Cleansed - Attributes"].iter_rows(
        values_only=True) for value in row if value}
    assert "Source PII (TRUE/FALSE/ LIMITED)" in headers
    assert "Cleansed PII (TRUE/FALSE/ LIMITED)" in headers


def test_reviewed_example_preserves_proposal_and_uses_separate_workbooks(tmp_path):
    drift = builder._drift_module(DRIFT_REPO)
    proposed_source = CURRENT / "document.outputs.json"
    proposed = proposed_source
    before = proposed_source.read_bytes()
    payload = json.loads(before)
    decisions = {
        "review_fingerprint": payload["review_fingerprint"],
        "source_manifest_sha256": drift._sha256(str(proposed)),
        "decisions": {payload["review_items"][0]["id"]: {"verdict": "defer"}},
    }

    applied = drift.apply_document_decisions(
        str(proposed), decisions, output_manifest=str(tmp_path / "reviewed.outputs.json"))

    assert proposed.read_bytes() == before
    assert all(Path(output["spec"]).parent == tmp_path / "reviewed" for output in applied["outputs"])
    reviewed = _manifest("reviewed.outputs.json")
    assert reviewed["source_manifest_sha256"] == drift._sha256(str(proposed_source))
    assert reviewed["decision_ids"] == [payload["review_items"][0]["id"]]
    assert all(_repo_path(output["spec"]).parent == CURRENT / "reviewed"
               for output in reviewed["outputs"])


def test_checked_runner_resolves_manifest_relative_paths():
    spec = importlib.util.spec_from_file_location(
        "current_example_runner", ROOT / "scripts/run_mapping_document_e2e.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)

    outputs = runner._manifest_outputs(CURRENT / "reviewed.outputs.json")

    assert len(outputs) == 2
    assert all(Path(output["spec"]).is_file() for output in outputs)
