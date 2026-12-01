"""Fail-closed checks for the Databricks verification notebook."""
from __future__ import annotations

import json
import os
import runpy
import shutil
from types import SimpleNamespace
from pathlib import Path

import pytest
import yaml


_NOTEBOOK = (Path(__file__).resolve().parent.parent / "verify-against-contract" /
             "scripts" / "verify_notebook.py")
_SEEDER = _NOTEBOOK.with_name("seed_sources.py")
_PLANNER = _NOTEBOOK.with_name("sample_plan.py")
_VERDICT = _NOTEBOOK.with_name("verdict.py")


def test_serverless_auth_uses_workspace_client_not_browser_context():
    source = _NOTEBOOK.read_text()
    assert "%pip" not in source
    assert "restartPython" not in source
    assert "WorkspaceClient()" in source
    assert "config.authenticate()" in source
    assert "browserHostName" not in source
    assert "apiToken" not in source
    assert 'dbutils.widgets.text("catalog", "")' in source
    assert 'dbutils.widgets.text("schema", "")' in source
    assert 'dbutils.widgets.get("catalog")' in source
    assert 'dbutils.widgets.get("schema")' in source
    assert 'or "tmp_verify"' in source


class NotebookExit(Exception):
    pass


class _Config:
    host = "https://example.databricks.com"

    @staticmethod
    def authenticate():
        return {"Authorization": "Bearer test-token"}


class _WorkspaceClient:
    config = _Config()
    current_user = SimpleNamespace(me=lambda: SimpleNamespace(user_name="tester@example.com"))


class _Widgets:
    def __init__(self, workdir: Path, sample_rows: str = "1", schema: str = "tmp_verify"):
        self.values = {"workdir": str(workdir), "http_path": "/sql/test", "sample_rows": sample_rows,
                       "catalog": "demo_catalog", "schema": schema,
                       "raw_sources": str(workdir / "raw_sources.yml")
                       if (workdir / "raw_sources.yml").exists() else ""}

    def text(self, name, default):
        self.values.setdefault(name, default)

    def get(self, name):
        return self.values[name]


class _Notebook:
    @staticmethod
    def exit(status):
        raise NotebookExit(status)


class _Dbutils:
    def __init__(self, workdir: Path, sample_rows: str = "1", schema: str = "tmp_verify"):
        self.widgets = _Widgets(workdir, sample_rows, schema)
        self.notebook = _Notebook()


def _run_notebook(workdir: Path, spark, monkeypatch):
    monkeypatch.chdir(workdir.parent)
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", _WorkspaceClient)
    monkeypatch.setattr("subprocess.run", lambda *args, **kwargs: pytest.fail("dbt ran after seed failure"))
    with pytest.raises(NotebookExit):
        runpy.run_path(str(_NOTEBOOK), init_globals={"dbutils": _Dbutils(workdir), "spark": spark})
    return json.loads((workdir / "verdict.json").read_text())


def _project(workdir: Path):
    project = workdir / "project"
    models = project / "models"
    models.mkdir(parents=True)
    (models / "sources.yml").write_text(yaml.safe_dump({
        "version": 2,
        "sources": [{"name": "raw", "schema": "kf_verify_tmp", "tables": [{"name": "orders"}]}],
    }))
    (project / "contract.yaml").write_text(yaml.safe_dump({
        "schema": [{"name": "orders", "properties": [{"name": "id", "physicalType": "INT"}]}],
    }))
    (project / "contract-manifest.json").write_text(json.dumps([{
        "node_id": "orders", "relation": {"catalog": "main", "schema": "sales", "table": "orders"},
    }]))


def _install_seeder(workdir: Path):
    scripts = workdir / "scripts"
    scripts.mkdir(exist_ok=True)
    shutil.copyfile(_SEEDER, scripts / "seed_sources.py")
    shutil.copyfile(_PLANNER, scripts / "sample_plan.py")
    shutil.copyfile(_VERDICT, scripts / "verdict.py")


def _run_with_dbt(workdir: Path, monkeypatch, runner, schema: str = "tmp_verify"):
    monkeypatch.chdir(workdir.parent)
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", _WorkspaceClient)
    monkeypatch.setattr("shutil.which", lambda name: "/usr/bin/dbt")
    monkeypatch.setattr("subprocess.run", runner)
    with pytest.raises(NotebookExit):
        runpy.run_path(
            str(_NOTEBOOK),
            init_globals={"dbutils": _Dbutils(workdir, schema=schema), "spark": SimpleNamespace(sql=lambda _: None)},
        )
    return json.loads((workdir / "verdict.json").read_text())


def _parsed_manifest(
    workdir: Path,
    schema: str = "tmp_verify__sales",
    models: list[tuple[str, str]] | None = None,
) -> None:
    target = workdir / "project" / "target"
    target.mkdir(exist_ok=True)
    models = models or [("orders", schema)]
    (target / "manifest.json").write_text(json.dumps({
        "metadata": {"project_name": "demo"},
        "nodes": {f"model.demo.{name}": {
            "resource_type": "model", "package_name": "demo", "name": name,
            "database": "demo_catalog", "schema": model_schema,
        } for name, model_schema in models},
    }))


def _runner_with_run_results(run_results: Path, status: str, message: str, returncode: int):
    def runner(command, **kwargs):
        if command[1] == "parse":
            _parsed_manifest(run_results.parents[2])
            return SimpleNamespace(returncode=0, stdout="parse ok", stderr="")
        run_results.parent.mkdir(exist_ok=True)
        run_results.write_text(json.dumps({"results": [
            {"unique_id": "model.demo.orders", "status": status, "message": message},
        ]}))
        return SimpleNamespace(returncode=returncode, stdout="build output", stderr="dbt returned 1")

    return runner


def test_missing_seed_sources_stops_before_dbt_with_unverified_report(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    report = _run_notebook(workdir, object(), monkeypatch)
    assert report["verdict"] == "unverified"
    assert "seed_sources.py" in report["errors"][0]


def test_sample_sql_failure_stops_before_dbt_with_environment_blocked_report(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)

    class FailingSpark:
        @staticmethod
        def sql(statement):
            raise RuntimeError(f"no CREATE permission: {statement}")

    report = _run_notebook(workdir, FailingSpark(), monkeypatch)
    assert report["verdict"] == "environment_blocked"
    assert "no CREATE permission" in report["errors"][0]


def test_unknown_current_build_failure_cannot_reuse_stale_success_results(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    run_results = workdir / "project" / "target" / "run_results.json"
    run_results.parent.mkdir()
    run_results.write_text(json.dumps({"results": [
        {"unique_id": "model.old.orders", "status": "success", "message": "old success"},
    ]}))

    def runner(command, **kwargs):
        assert not run_results.exists(), "stale run_results.json survived into the current run"
        if command[1] == "parse":
            _parsed_manifest(workdir)
            return SimpleNamespace(returncode=0, stdout="parse ok", stderr="")
        return SimpleNamespace(returncode=1, stdout="current build output", stderr="current build failed")

    report = _run_with_dbt(workdir, monkeypatch, runner)
    assert report["verdict"] == "unverified"
    assert report["parse_returncode"] == 0
    assert report["build_returncode"] == 1
    assert "current build failed" in report["errors"][0]
    assert "old success" not in json.dumps(report)


def test_current_test_failure_makes_failed_build_divergent(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    run_results = workdir / "project" / "target" / "run_results.json"

    report = _run_with_dbt(workdir, monkeypatch, _runner_with_run_results(
        run_results, "fail", "current contract failure", 1))
    assert report["verdict"] == "divergent"
    assert report["errors"] == ["current contract failure"]


def test_successful_notebook_build_records_unresolved_review_counts(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    manifest = workdir / "project" / "contract-manifest.json"
    manifest.write_text(json.dumps([{
        "node_id": "orders", "relation": {"catalog": "main", "schema": "sales", "table": "orders"},
        "unresolved_reviews": [
            {"status": "human_review_required"}, {"status": "deferred"},
        ],
    }]))
    run_results = workdir / "project" / "target" / "run_results.json"

    report = _run_with_dbt(workdir, monkeypatch, _runner_with_run_results(
        run_results, "success", "", 0))
    assert report["verdict"] == "review_required"
    assert report["review_summary"] == {"human_review_required": 1, "deferred": 1}


def test_raw_shape_warning_prevents_silent_equivalent_verdict(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    (workdir / "raw_sources.yml").write_text(yaml.safe_dump({
        "version": 2, "sources": [{"name": "raw", "database": "native_gcp",
            "meta": {"predicted": False, "type_basis": "connector-defined"},
            "tables": [{"name": "orders", "meta": {"v1_columns_removed": []},
                        "columns": [{"name": "id", "data_type": "int"}]}]}],
    }))
    run_results = workdir / "project" / "target" / "run_results.json"

    report = _run_with_dbt(workdir, monkeypatch, _runner_with_run_results(
        run_results, "success", "", 0))

    assert report["verdict"] == "unverified"
    assert report["seed_warnings"] == [
        "raw source raw is not predicted: connector-defined"]
    assert report["errors"] == report["seed_warnings"]


def test_notebook_uses_disposable_namespace_and_persists_declared_target_mapping(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    run_results = workdir / "project" / "target" / "run_results.json"
    environments = []

    def runner(command, **kwargs):
        environments.append(dict(os.environ))
        if command[1] == "parse":
            _parsed_manifest(workdir)
            return SimpleNamespace(returncode=0, stdout="parse ok", stderr="")
        run_results.parent.mkdir(exist_ok=True)
        run_results.write_text(json.dumps({"results": [
            {"unique_id": "model.demo.orders", "status": "success", "message": ""},
        ]}))
        return SimpleNamespace(returncode=0, stdout="build ok", stderr="")

    report = _run_with_dbt(workdir, monkeypatch, runner)
    assert all(env["C2DBT_VERIFY_CATALOG"] == "demo_catalog" for env in environments)
    assert all(env["C2DBT_VERIFY_SCHEMA_PREFIX"] == "tmp_verify" for env in environments)
    assert report["target_mapping"] == [{
        "declared_catalog": "main", "declared_schema": "sales",
        "verification_catalog": "demo_catalog", "verification_schema": "tmp_verify__sales",
    }]


def test_notebook_accepts_blank_and_nonblank_declared_schemas(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    (workdir / "project" / "contract-manifest.json").write_text(json.dumps([
        {"node_id": "orders", "relation": {"catalog": "main", "schema": "", "table": "orders"}},
        {"node_id": "served", "relation": {"catalog": "main", "schema": "sales", "table": "served"}},
    ]))
    run_results = workdir / "project" / "target" / "run_results.json"

    def runner(command, **kwargs):
        if command[1] == "parse":
            _parsed_manifest(workdir, models=[
                ("orders", "tmp_verify"), ("served", "tmp_verify__sales"),
            ])
            return SimpleNamespace(returncode=0, stdout="parse ok", stderr="")
        run_results.write_text(json.dumps({"results": [
            {"unique_id": "model.demo.orders", "status": "success", "message": ""},
            {"unique_id": "model.demo.served", "status": "success", "message": ""},
        ]}))
        return SimpleNamespace(returncode=0, stdout="build ok", stderr="")

    report = _run_with_dbt(workdir, monkeypatch, runner)
    assert report["verdict"] == "equivalent"
    assert report["target_isolation"] == "passed"
    assert report["project_model_count"] == 2
    assert report["target_mapping"] == [
        {"declared_catalog": "main", "declared_schema": "",
         "verification_catalog": "demo_catalog", "verification_schema": "tmp_verify"},
        {"declared_catalog": "main", "declared_schema": "sales",
         "verification_catalog": "demo_catalog", "verification_schema": "tmp_verify__sales"},
    ]


def test_notebook_refuses_mismatched_manifest_target_before_build(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    calls = []

    def runner(command, **kwargs):
        calls.append(command[1])
        if command[1] == "parse":
            _parsed_manifest(workdir, schema="evil_schema")
            return SimpleNamespace(returncode=0, stdout="parse ok", stderr="")
        pytest.fail("dbt build ran with an unsafe manifest target")

    report = _run_with_dbt(workdir, monkeypatch, runner)
    assert calls == ["parse"]
    assert report["verdict"] == "unverified"
    assert "declared disposable verification target" in report["errors"][0]


def test_notebook_does_not_validate_a_stale_manifest(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    _parsed_manifest(workdir, schema="stale_schema")
    manifest = workdir / "project" / "target" / "manifest.json"
    run_results = workdir / "project" / "target" / "run_results.json"

    def runner(command, **kwargs):
        if command[1] == "parse":
            assert not manifest.exists(), "stale manifest survived into the current parse"
            _parsed_manifest(workdir)
            return SimpleNamespace(returncode=0, stdout="parse ok", stderr="")
        run_results.write_text(json.dumps({"results": [
            {"unique_id": "model.demo.orders", "status": "success", "message": ""},
        ]}))
        return SimpleNamespace(returncode=0, stdout="build ok", stderr="")

    assert _run_with_dbt(workdir, monkeypatch, runner)["verdict"] == "equivalent"


def test_notebook_refuses_non_disposable_model_schema_before_dbt(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    report = _run_with_dbt(
        workdir, monkeypatch, lambda *_args, **_kwargs: pytest.fail("dbt ran with a production schema"),
        schema="production")
    assert report["verdict"] == "unverified"
    assert "disposable schema policy" in report["errors"][0]


def test_parse_failure_stops_before_build_and_reports_unverified(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    calls = []

    def runner(command, **kwargs):
        calls.append(command[1])
        return SimpleNamespace(returncode=2, stdout="", stderr="current parse failed")

    report = _run_with_dbt(workdir, monkeypatch, runner)
    assert calls == ["parse"]
    assert report["verdict"] == "unverified"
    assert report["parse_returncode"] == 2
    assert report["build_returncode"] is None
    assert "current parse failed" in report["errors"][0]


def test_notebook_installs_declared_packages_before_parse(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)
    (workdir / "project" / "packages.yml").write_text(yaml.safe_dump({
        "packages": [{"package": "dbt-labs/dbt_utils", "version": "1.3.3"}],
    }))
    run_results = workdir / "project" / "target" / "run_results.json"
    calls = []

    def runner(command, **kwargs):
        calls.append(command[1])
        if command[1] == "deps":
            return SimpleNamespace(returncode=0, stdout="deps ok", stderr="")
        if command[1] == "parse":
            _parsed_manifest(workdir)
            return SimpleNamespace(returncode=0, stdout="parse ok", stderr="")
        run_results.write_text(json.dumps({"results": [
            {"unique_id": "model.demo.orders", "status": "success", "message": ""},
        ]}))
        return SimpleNamespace(returncode=0, stdout="build ok", stderr="")

    report = _run_with_dbt(workdir, monkeypatch, runner)

    assert calls == ["deps", "parse", "build"]
    assert report["deps_returncode"] == 0
    assert report["verdict"] == "equivalent"


def test_parse_permission_failure_is_environment_blocked(tmp_path, monkeypatch):
    workdir = tmp_path / "run"
    _project(workdir)
    _install_seeder(workdir)

    def runner(command, **kwargs):
        return SimpleNamespace(returncode=2, stdout="", stderr="PERMISSION_DENIED on catalog")

    report = _run_with_dbt(workdir, monkeypatch, runner)
    assert report["verdict"] == "environment_blocked"
    assert report["parse_returncode"] == 2
