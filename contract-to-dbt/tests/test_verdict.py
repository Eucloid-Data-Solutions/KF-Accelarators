"""Honest verdicts from dbt build evidence.

No dbt or unknown execution failure is unverified. Known platform failures are environment_blocked.
Explicit failed or warning tests are divergent.
"""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest
import yaml

_V = Path(__file__).resolve().parent.parent / "verify-against-contract" / "scripts" / "verdict.py"
_spec = importlib.util.spec_from_file_location("kf_verdict", _V)
verdict = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(verdict)

_S = Path(__file__).resolve().parent.parent / "verify-against-contract" / "scripts" / "sample_plan.py"
_sample_spec = importlib.util.spec_from_file_location("sample_plan_59_fixture", _S)
sample_plan = importlib.util.module_from_spec(_sample_spec)
_sample_spec.loader.exec_module(sample_plan)


def test_no_dbt_is_unverified():
    assert verdict.dbt_verdict(dbt_available=False, build_ok=False, errors=[]) == "unverified"


def test_clean_build_is_equivalent():
    assert verdict.dbt_verdict(dbt_available=True, build_ok=True, errors=[]) == "equivalent"


def test_missing_source_is_environment_blocked():
    errs = ["Runtime Error: [TABLE_OR_VIEW_NOT_FOUND] Table or view not found: raw.orders"]
    assert verdict.dbt_verdict(dbt_available=True, build_ok=False, errors=errs) == "environment_blocked"


def test_unknown_execution_failure_is_unverified():
    errs = ["Compilation Error in model users: 'ref' is undefined"]
    assert verdict.dbt_verdict(dbt_available=True, build_ok=False, errors=errs) == "unverified"


def test_unreachable_warehouse_is_environment_blocked():
    errs = ["Runtime Error: Could not connect to any endpoint at http_path /sql/1.0/warehouses/x",
            "TTransportException: Could not connect"]
    assert verdict.dbt_verdict(dbt_available=True, build_ok=False, errors=errs) == "environment_blocked"


@pytest.mark.parametrize("message", [
    "Authentication failed: invalid token",
    "PERMISSION_DENIED on catalog",
    "Warehouse is stopped",
    "Catalog not found",
])
def test_known_platform_failure_is_environment_blocked(message):
    assert verdict.dbt_verdict(
        dbt_available=True, build_ok=False, errors=[message]) == "environment_blocked"


def test_classify_permission_error_is_environment():
    assert verdict.classify_exec_error("PERMISSION_DENIED: user lacks SELECT") == "environment"


def test_classify_connection_error_is_environment():
    assert verdict.classify_exec_error("Could not connect to SQL warehouse") == "environment"


def test_classify_generic_error_is_other():
    assert verdict.classify_exec_error("syntax error near 'FROM'") == "other"


def test_empty_run_results_are_unverified(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": []}))
    assert verdict.verdict_from_run_results(str(path)) == (
        "unverified", ["run_results.json has no current model or test result"])


def test_malformed_run_results_are_unverified(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text("{not json")
    status, errors = verdict.verdict_from_run_results(str(path))
    assert status == "unverified"
    assert errors and errors[0].startswith("unreadable run_results.json:")


def test_unreadable_run_results_are_unverified(tmp_path):
    path = tmp_path / "run_results.json"
    path.mkdir()
    status, errors = verdict.verdict_from_run_results(str(path))
    assert status == "unverified"
    assert errors and errors[0].startswith("unreadable run_results.json:")


def test_skipped_only_run_results_are_unverified(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.orders", "status": "skipped", "message": ""},
        {"unique_id": "test.demo.not_null_orders_id", "status": "skipped", "message": ""},
    ]}))
    assert verdict.verdict_from_run_results(str(path)) == (
        "unverified", ["run_results.json contains skipped or unknown model/test results"])


def test_successful_model_result_is_equivalent(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.orders", "status": "success", "message": ""},
    ]}))
    assert verdict.verdict_from_run_results(str(path)) == ("equivalent", [])


def _coverage_files(tmp_path, nodes, result_ids):
    manifest = tmp_path / "manifest.json"
    results = tmp_path / "run_results.json"
    manifest.write_text(json.dumps({"metadata": {"project_name": "demo"}, "nodes": nodes}))
    results.write_text(json.dumps({"results": [{"unique_id": item} for item in result_ids]}))
    return manifest, results


def test_result_coverage_counts_enabled_non_ephemeral_project_nodes(tmp_path):
    manifest, results = _coverage_files(tmp_path, {
        "model.demo.orders": {"package_name": "demo", "resource_type": "model", "config": {}},
        "model.demo.stage": {"package_name": "demo", "resource_type": "model",
                             "config": {"materialized": "ephemeral"}},
        "test.demo.unique": {"package_name": "demo", "resource_type": "test", "config": {}},
    }, ["model.demo.orders", "test.demo.unique"])
    assert verdict.validate_result_coverage(manifest, results) == (1, 1, [])


def test_result_coverage_reports_missing_test(tmp_path):
    manifest, results = _coverage_files(tmp_path, {
        "model.demo.orders": {"package_name": "demo", "resource_type": "model", "config": {}},
        "test.demo.unique": {"package_name": "demo", "resource_type": "test", "config": {}},
    }, ["model.demo.orders"])
    assert verdict.validate_result_coverage(manifest, results)[2] == ["test.demo.unique"]


def _materialize_59_model_fixture(tmp_path):
    fixture = json.loads((Path(__file__).parent / "fixtures/sample-plan-59-model.json").read_text())
    project = tmp_path / "project"
    models_dir = project / "models"
    models_dir.mkdir(parents=True)
    (project / "contract.yaml").write_text(yaml.safe_dump({"schema": []}))
    (models_dir / "sources.yml").write_text(yaml.safe_dump({"sources": [{
        "name": "raw",
        "schema": "tmp_sample_seed",
        "tables": [{"name": f"source_{index:03d}"}
                   for index in range(1, fixture["external_tables"] + 1)],
    }]}))
    nodes = {
        f"model.demo.model_{index:03d}": {
            "package_name": "demo", "resource_type": "model", "config": {}}
        for index in range(1, fixture["models"] + 1)
    }
    test_count = sum(fixture["tests"].values())
    nodes.update({
        f"test.demo.test_{index:03d}": {
            "package_name": "demo", "resource_type": "test", "config": {}}
        for index in range(1, test_count + 1)
    })
    manifest = tmp_path / "manifest.json"
    results = tmp_path / "run_results.json"
    manifest.write_text(json.dumps({"metadata": {"project_name": "demo"}, "nodes": nodes}))
    results.write_text(json.dumps({"results": [{"unique_id": unique_id} for unique_id in nodes]}))
    return project, manifest, results


def test_59_model_fixture_has_five_rows_and_complete_results(tmp_path):
    project, manifest, results = _materialize_59_model_fixture(tmp_path)
    plan = sample_plan.build_sample_plan(project)

    assert len(plan["sources"]) == 60
    assert {source["row_count"] for source in plan["sources"]} == {5}
    assert verdict.validate_result_coverage(manifest, results) == (59, 176, [])


def test_missing_generated_test_is_not_complete(tmp_path):
    _, manifest, results = _materialize_59_model_fixture(tmp_path)
    payload = json.loads(results.read_text())
    removed = payload["results"].pop()["unique_id"]
    results.write_text(json.dumps(payload))

    assert verdict.validate_result_coverage(manifest, results)[2] == [removed]


def test_successful_build_with_unresolved_review_returns_review_required(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.orders", "status": "success", "message": ""},
    ]}))
    status, errors = verdict.verdict_from_run_results(
        str(path), dbt_available=True,
        review_summary={"human_review_required": 2, "deferred": 1},
    )
    assert status == "review_required"
    assert "2 human-review-required" in errors[0]


def test_review_required_cannot_override_missing_dbt(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.orders", "status": "success", "message": ""},
    ]}))
    status, _ = verdict.verdict_from_run_results(
        str(path), dbt_available=False, review_summary={"human_review_required": 1})
    assert status == "unverified"


def test_model_result_without_status_is_unverified(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.orders", "message": ""},
    ]}))
    assert verdict.verdict_from_run_results(str(path)) == (
        "unverified", ["run_results.json contains skipped or unknown model/test results"])


def test_mixed_success_and_skipped_results_are_unverified(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.orders", "status": "success", "message": ""},
        {"unique_id": "test.demo.not_null_orders_id", "status": "skipped", "message": ""},
    ]}))
    assert verdict.verdict_from_run_results(str(path)) == (
        "unverified", ["run_results.json contains skipped or unknown model/test results"])


def test_warning_result_is_divergent(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.orders", "status": "success", "message": ""},
        {"unique_id": "test.demo.accepted_values", "status": "warn", "message": "2 failures"},
    ]}))
    assert verdict.verdict_from_run_results(str(path)) == ("divergent", ["2 failures"])


def test_failed_test_remains_divergent_when_message_looks_environmental(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "test.demo.relationship", "status": "fail",
         "message": "table does not exist in asserted relationship"},
    ]}))
    assert verdict.verdict_from_run_results(str(path)) == (
        "divergent", ["table does not exist in asserted relationship"])


def test_connection_error_result_is_environment_blocked(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.orders", "status": "error",
         "message": "Could not connect to SQL warehouse"},
    ]}))
    assert verdict.verdict_from_run_results(str(path)) == (
        "environment_blocked", ["Could not connect to SQL warehouse"])


def test_unknown_error_result_is_unverified(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.orders", "status": "error",
         "message": "unexpected adapter failure"},
    ]}))
    assert verdict.verdict_from_run_results(str(path)) == (
        "unverified", ["unexpected adapter failure"])


def _run_results(path, status, message):
    path.write_text(json.dumps({"results": [
        {"unique_id": "test.demo.contract", "status": status, "message": message},
    ]}))


def test_failed_build_uses_current_test_failure(tmp_path):
    path = tmp_path / "run_results.json"
    _run_results(path, "fail", "contract assertion failed")
    assert verdict.build_command_verdict(
        str(path), returncode=1, stdout="", stderr="dbt returned 1") == (
            "divergent", ["contract assertion failed"])


def test_failed_build_uses_current_warning(tmp_path):
    path = tmp_path / "run_results.json"
    _run_results(path, "warn", "accepted values warning")
    assert verdict.build_command_verdict(
        str(path), returncode=1, stdout="", stderr="dbt returned 1") == (
            "divergent", ["accepted values warning"])


@pytest.mark.parametrize("message", [
    "Could not connect to SQL warehouse",
    "Authentication failed: invalid token",
    "PERMISSION_DENIED on catalog",
    "Warehouse does not exist",
    "Catalog not found",
    "TABLE_OR_VIEW_NOT_FOUND raw.orders",
])
def test_failed_build_without_results_classifies_known_environment(tmp_path, message):
    assert verdict.build_command_verdict(
        str(tmp_path / "missing.json"), returncode=1, stdout="", stderr=message) == (
            "environment_blocked", [f"dbt build failed with return code 1: {message}"])


def test_failed_build_without_results_leaves_unknown_failure_unverified(tmp_path):
    assert verdict.build_command_verdict(
        str(tmp_path / "missing.json"), returncode=9,
        stdout="strange output", stderr="unknown failure") == (
            "unverified",
            ["dbt build failed with return code 9: strange output\nunknown failure"],
        )
