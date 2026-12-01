"""Checks for the local live-demo runner without contacting Databricks."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml


_RUNNER = Path(__file__).resolve().parent.parent / "scripts" / "run_live_demo.py"


def _load_runner():
    spec = importlib.util.spec_from_file_location("live_demo", _RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _project(tmp_path: Path, source_schema: str = "campaign_demo_source") -> Path:
    project = tmp_path / "project"
    models = project / "models"
    models.mkdir(parents=True)
    (models / "sources.yml").write_text(yaml.safe_dump({
        "version": 2,
        "sources": [{"name": "raw", "schema": source_schema,
                     "tables": [{"name": "events"}]}],
    }))
    (project / "contract.yaml").write_text(yaml.safe_dump({
        "schema": [{"name": "events", "properties": [
            {"name": "event_id", "physicalType": "INT"},
        ]}],
    }))
    (project / "contract-manifest.json").write_text(json.dumps([{
        "node_id": "campaign_conversion_event",
        "relation": {"catalog": "main", "schema": "campaign", "table": "conversion_event"},
    }]))
    (project / "dbt_project.yml").write_text(yaml.safe_dump({"name": "demo", "profile": "actual_profile"}))
    (project / "profiles.yml").write_text(yaml.safe_dump({"actual_profile": {"outputs": {
        "prod": {"catalog": "dangerous_catalog", "schema": "dangerous_schema"},
    }}}))
    return project


def _args(project: Path, *extra: str, source_schema: str = "campaign_demo_source",
          model_schema: str = "campaign_demo_model", artifacts_dir: Path | None = None) -> list[str]:
    selection = list(extra) if any(item in {"--select", "--all"} for item in extra) \
        else ["--select", "campaign_conversion_event", *extra]
    args = [
        "--project", str(project), "--profile", "demo-profile", "--catalog", "demo_catalog",
        "--source-schema", source_schema, "--model-schema", model_schema,
        "--warehouse", "warehouse-123", *selection,
    ]
    if artifacts_dir:
        args.extend(["--artifacts-dir", str(artifacts_dir)])
    return args


def test_live_demo_requires_explicit_selection(tmp_path):
    live = _load_runner()
    with pytest.raises(SystemExit):
        live._parser().parse_args(_args(_project(tmp_path))[:-2])


def _result(stdout: str = "{}", returncode: int = 0, stderr: str = ""):
    return SimpleNamespace(stdout=stdout, stderr=stderr, returncode=returncode)


def _artifact_path(command: list[str]) -> Path:
    return Path(command[command.index("--target-path") + 1])


def _manifest(target: Path, *, database: str = "demo_catalog", schema: str = "campaign_demo_model__campaign",
              model_names: tuple[str, ...] = ("campaign_conversion_event",)):
    target.mkdir(exist_ok=True)
    (target / "manifest.json").write_text(json.dumps({
        "metadata": {"project_name": "demo"},
        "nodes": {f"model.demo.{name}": {
            "resource_type": "model", "package_name": "demo", "name": name,
            "database": database, "schema": schema,
        } for name in model_names},
    }))


def _contract_manifest(tmp_path: Path, entries: list[dict] | None = None) -> Path:
    path = tmp_path / "contract-manifest.json"
    path.write_text(json.dumps(entries or [
        {"node_id": "nucleus__Dim_Campaign",
         "relation": {"catalog": "main", "schema": "nucleus", "table": "Dim_Campaign"}},
        {"node_id": "marketing_and_behaviour__dim_campaign",
         "relation": {"catalog": "main", "schema": "marketing_and_behaviour",
                      "table": "dim_campaign"}},
    ]))
    return path


def _manifest_nodes(nodes: list[tuple[str, str, str, str]]) -> dict:
    return {"metadata": {"project_name": "demo"}, "nodes": {
        f"model.demo.{name}": {"resource_type": "model", "package_name": "demo",
                                "name": name, "database": database, "schema": schema}
        for name, database, schema, _ in nodes
    }}


def test_live_demo_maps_declared_schemas_into_disposable_verification_schemas(tmp_path):
    live = _load_runner()
    manifest = _manifest_nodes([
        ("nucleus__Dim_Campaign", "demo_catalog", "tmp_mapping__nucleus", "Dim_Campaign"),
        ("marketing_and_behaviour__dim_campaign", "demo_catalog",
         "tmp_mapping__marketing_and_behaviour", "dim_campaign"),
    ])
    allowed = live._declared_verification_targets(
        _contract_manifest(tmp_path), "demo_catalog", "tmp_mapping")
    assert live._validate_manifest_targets(manifest, allowed) == 2


def test_live_demo_maps_blank_and_nonblank_declared_schemas(tmp_path):
    live = _load_runner()
    manifest = _manifest_nodes([
        ("default_schema", "demo_catalog", "tmp_mapping", "default_schema"),
        ("served", "demo_catalog", "tmp_mapping__served", "served"),
    ])
    allowed = live._declared_verification_targets(_contract_manifest(tmp_path, [
        {"node_id": "default_schema",
         "relation": {"catalog": "main", "schema": "", "table": "default_schema"}},
        {"node_id": "served",
         "relation": {"catalog": "main", "schema": "served", "table": "served"}},
    ]), "demo_catalog", "tmp_mapping")
    assert live._validate_manifest_targets(manifest, allowed) == 2
    assert {entry["verification_schema"] for entry in allowed.values()} == {
        "tmp_mapping", "tmp_mapping__served"}


def test_live_demo_refuses_non_disposable_verification_prefix():
    live = _load_runner()
    with pytest.raises(live.SafetyError, match="disposable"):
        live._verification_namespace("main", "nucleus")


def _runner(project: Path, calls: list[list[str]], *, token_output: str | None = None,
            query_output: str = "[]", query_returncode: int = 0, deps_returncode: int = 0,
            manifest_database: str = "demo_catalog", manifest_schema: str = "campaign_demo_model__campaign",
            build_status: str = "success", build_message: str = "",
            model_names: tuple[str, ...] = ("campaign_conversion_event",)):
    def run(command, **kwargs):
        calls.append(command)
        assert kwargs["capture_output"] is True
        assert kwargs["text"] is True
        if command[:3] == ["databricks", "warehouses", "get"]:
            return _result(json.dumps({"odbc_params": {
                "hostname": "demo.cloud.databricks.com", "path": "/sql/1.0/warehouses/warehouse-123",
            }}))
        if command[:3] == ["databricks", "auth", "token"]:
            return _result(token_output or json.dumps({"access_token": "never-print-this-token"}))
        if command[:5] == ["databricks", "experimental", "aitools", "tools", "query"]:
            return _result(query_output, returncode=query_returncode)
        if command[:2] == ["dbt", "deps"]:
            return _result(returncode=deps_returncode)
        if command[:2] == ["dbt", "--warn-error"]:
            _manifest(_artifact_path(command), database=manifest_database, schema=manifest_schema,
                      model_names=model_names)
        if command[:2] == ["dbt", "build"]:
            run_results = _artifact_path(command) / "run_results.json"
            run_results.parent.mkdir(exist_ok=True)
            run_results.write_text(json.dumps({"results": [
                {"unique_id": f"model.demo.{model_names[0]}", "status": build_status,
                 "message": build_message},
            ]}))
        return _result()

    return run


def test_runs_sql_in_phases_with_explicit_profile_and_warehouse(tmp_path, monkeypatch, capsys):
    live = _load_runner()
    project = _project(tmp_path)
    calls: list[list[str]] = []
    dbt_envs = []
    runner = _runner(project, calls)

    def run(command, **kwargs):
        if command[0] == "dbt":
            dbt_envs.append(kwargs["env"])
        return runner(command, **kwargs)

    monkeypatch.delenv("DBT_DATABRICKS_TOKEN", raising=False)
    monkeypatch.setattr(live.subprocess, "run", run)

    assert live.main(_args(project)) == 0

    sql_calls = [call for call in calls
                 if call[:5] == ["databricks", "experimental", "aitools", "tools", "query"]]
    statements = [call[-1] for call in sql_calls]
    assert [statement.split(" ", 2)[:2] for statement in statements] == [
        ["CREATE", "SCHEMA"], ["CREATE", "OR"], ["INSERT", "INTO"],
    ]
    for call in [call for call in calls if call[0] == "databricks"]:
        assert "--profile" in call and call[call.index("--profile") + 1] == "demo-profile"
    for call in sql_calls:
        assert "--warehouse" in call and call[call.index("--warehouse") + 1] == "warehouse-123"
        assert call[:-1] == [
            "databricks", "experimental", "aitools", "tools", "query", "--profile", "demo-profile",
            "--warehouse", "warehouse-123", "--output", "json",
        ]
    dbt_build = next(call for call in calls if call[:2] == ["dbt", "build"])
    dbt_deps = next(call for call in calls if call[:2] == ["dbt", "deps"])
    dbt_parse = next(call for call in calls if call[:2] == ["dbt", "--warn-error"])
    assert calls.index(next(call for call in calls if call[:2] == ["dbt", "--warn-error"])) < calls.index(sql_calls[0])
    assert calls.index(sql_calls[-1]) < calls.index(dbt_build)
    assert "--target-path" not in dbt_deps
    target_path = _artifact_path(dbt_parse)
    assert target_path.is_absolute()
    assert _artifact_path(dbt_build) == target_path
    assert dbt_build[-2:] == ["--select", "campaign_conversion_event"]
    assert dbt_envs and all(env["DBT_DATABRICKS_TOKEN"] == "never-print-this-token" for env in dbt_envs)
    assert all(env["DBT_CATALOG"] == "demo_catalog" for env in dbt_envs)
    assert all(env["C2DBT_VERIFY_CATALOG"] == "demo_catalog" for env in dbt_envs)
    assert all(env["C2DBT_VERIFY_SCHEMA_PREFIX"] == "campaign_demo_model" for env in dbt_envs)
    assert all("never-print-this-token" not in command for command in calls)
    assert "DBT_DATABRICKS_TOKEN" not in live.os.environ
    summary = json.loads(capsys.readouterr().out)
    assert summary["verdict"] == "equivalent"
    assert summary["sample_rows_requested"] == 5
    assert summary["sample_rows_loaded"] == 5
    assert summary["project"] == str(project)
    assert summary["run_results"] == summary["artifacts"]["run_results"]
    assert all(Path(path).exists() for path in summary["artifacts"].values())
    assert all("contract-to-dbt-live-artifacts-" not in path for path in summary["artifacts"].values())
    assert "never-print-this-token" not in json.dumps(summary)


def test_accepts_the_query_tool_ddl_success_message(tmp_path, monkeypatch):
    live = _load_runner()
    project = _project(tmp_path)
    calls: list[list[str]] = []
    monkeypatch.setattr(
        live.subprocess, "run",
        _runner(project, calls, query_output="Query executed successfully (no results)"),
    )

    assert live.main(_args(project)) == 0


def test_uses_temporary_profile_and_ignores_project_profiles(tmp_path, monkeypatch):
    live = _load_runner()
    project = _project(tmp_path)
    calls: list[list[str]] = []
    profiles = []
    runner = _runner(project, calls)

    def run(command, **kwargs):
        if command[0] == "dbt":
            profile_dir = Path(command[command.index("--profiles-dir") + 1])
            profiles.append((profile_dir, (profile_dir / "profiles.yml").read_text()))
        return runner(command, **kwargs)

    monkeypatch.setattr(live.subprocess, "run", run)
    assert live.main(_args(project)) == 0

    assert len(profiles) == 3
    assert all(directory != project for directory, _ in profiles)
    assert all("dangerous_catalog" not in text for _, text in profiles)
    assert all("actual_profile:" in text for _, text in profiles)
    assert all("demo_catalog" in text and "campaign_demo_model" in text for _, text in profiles)
    assert all("demo.cloud.databricks.com" in text and "/sql/1.0/warehouses/warehouse-123" in text
               for _, text in profiles)
    assert all("DBT_DATABRICKS_TOKEN" in text and "never-print-this-token" not in text
               for _, text in profiles)


def test_uses_empty_runner_artifacts_before_deps(tmp_path, monkeypatch, capsys):
    live = _load_runner()
    project = _project(tmp_path)
    stale = project / "target" / "run_results.json"
    stale.parent.mkdir()
    stale.write_text("old result")
    calls: list[list[str]] = []
    runner = _runner(project, calls, deps_returncode=1)

    monkeypatch.setattr(live.subprocess, "run", runner)
    assert live.main(_args(project)) == 1
    assert [call[:2] for call in calls if call[0] == "dbt"] == [["dbt", "deps"]]
    assert stale.exists()
    summary = json.loads(capsys.readouterr().out)
    assert summary["created"] == {"schemas": [], "replaced_source_tables": []}


@pytest.mark.parametrize(("extra", "expected_selection"), [
    (["--select", "CAMPAIGN_CONVERSION_EVENT"], ["--select", "campaign_conversion_event"]),
    (["--select", "campaign_conversion_event"], ["--select", "campaign_conversion_event"]),
    (["--all"], []),
])
def test_resolves_selection_and_all_control_dbt_build(tmp_path, monkeypatch, extra, expected_selection):
    live = _load_runner()
    project = _project(tmp_path)
    calls: list[list[str]] = []
    monkeypatch.setattr(live.subprocess, "run", _runner(project, calls))

    assert live.main(_args(project, *extra)) == 0

    build = next(call for call in calls if call[:2] == ["dbt", "build"])
    assert build[-len(expected_selection):] == expected_selection if expected_selection else "--select" not in build


@pytest.mark.parametrize(("selection", "model_names"), [
    ("missing_model", ("campaign_conversion_event",)),
    ("camel_case", ("camel_case", "CAMEL_CASE")),
])
def test_rejects_selection_without_one_casefold_match_before_source_sql(
    tmp_path, monkeypatch, capsys, selection, model_names,
):
    live = _load_runner()
    project = _project(tmp_path)
    calls: list[list[str]] = []
    monkeypatch.setattr(live.subprocess, "run", _runner(project, calls, model_names=model_names))

    assert live.main(_args(project, "--select", selection)) == 2

    summary = json.loads(capsys.readouterr().out)
    assert "exactly one project model" in summary["errors"][0]
    assert summary["created"] == {"schemas": [], "replaced_source_tables": []}
    assert not any(call[:5] == ["databricks", "experimental", "aitools", "tools", "query"] for call in calls)
    assert not any(call[:2] == ["dbt", "build"] for call in calls)


@pytest.mark.parametrize(("project_schema", "source_schema", "model_schema", "message"), [
    ("campaign_demo_source", "production", "campaign_demo_model", "disposable"),
    ("campaign_demo_source", "campaign_demo_source", "campaign_demo_source", "different"),
    ("campaign_demo_source", "CAMPAIGN_DEMO_SOURCE", "campaign_demo_source", "different"),
    ("other_demo_source", "campaign_demo_source", "campaign_demo_model", "does not match"),
])
def test_refuses_unsafe_source_or_model_schema_before_cli(
    tmp_path, monkeypatch, capsys, project_schema, source_schema, model_schema, message,
):
    live = _load_runner()
    project = _project(tmp_path, source_schema=project_schema)
    calls: list[list[str]] = []
    monkeypatch.setattr(live.subprocess, "run", _runner(project, calls))

    assert live.main(_args(project, source_schema=source_schema, model_schema=model_schema)) == 2
    assert message in capsys.readouterr().err
    assert calls == []


@pytest.mark.parametrize(("query_output", "query_returncode"), [
    ("{}", 0),
    ('{"status":{"state":"PENDING"}}', 0),
    ("not JSON", 0),
    ("[]", 1),
])
def test_invalid_query_response_stops_before_dbt_and_token_never_leaks(
    tmp_path, monkeypatch, capsys, query_output, query_returncode,
):
    live = _load_runner()
    project = _project(tmp_path)
    calls: list[list[str]] = []
    monkeypatch.setattr(
        live.subprocess, "run",
        _runner(project, calls, query_output=query_output, query_returncode=query_returncode),
    )

    assert live.main(_args(project)) == 1

    assert not any(call[:2] == ["dbt", "build"] for call in calls)
    output = capsys.readouterr()
    assert "never-print-this-token" not in output.out + output.err


@pytest.mark.parametrize("token_output", [
    json.dumps({"token": "never-print-this-token"}),
    json.dumps({"access_token": {"value": "never-print-this-token"}}),
])
def test_accepts_supported_token_response_shapes(tmp_path, monkeypatch, token_output):
    live = _load_runner()
    project = _project(tmp_path)
    calls: list[list[str]] = []
    monkeypatch.setattr(live.subprocess, "run", _runner(project, calls, token_output=token_output))

    assert live.main(_args(project)) == 0


def test_token_failure_reports_u2m_requirement_without_response_text(tmp_path, monkeypatch, capsys):
    live = _load_runner()
    project = _project(tmp_path)
    calls: list[list[str]] = []

    def run(command, **kwargs):
        if command[:3] == ["databricks", "auth", "token"]:
            return _result("secret token response", returncode=1, stderr="Bearer secret token response")
        return _runner(project, calls)(command, **kwargs)

    monkeypatch.setattr(live.subprocess, "run", run)
    assert live.main(_args(project)) == 2
    error = capsys.readouterr().err
    assert "U2M OAuth" in error
    assert "secret token response" not in error


def _config_target_override(project: Path) -> None:
    (project / "dbt_project.yml").write_text(yaml.safe_dump({
        "name": "demo", "profile": "actual_profile", "models": {"demo": {"+schema": "evil"}},
    }))


def _macro_target_override(project: Path) -> None:
    macros = project / "macros"
    macros.mkdir()
    (macros / "override.sql").write_text("{% macro generate_schema_name(custom_schema_name, node) %}{% endmacro %}")


@pytest.mark.parametrize(("project_change", "runner_kwargs", "message"), [
    (_config_target_override, {}, "dbt_project.yml"),
    (_macro_target_override, {}, "generate_schema_name"),
    (None, {"manifest_database": "evil_catalog"}, "manifest"),
    (None, {"manifest_schema": "evil_schema"}, "manifest"),
])
def test_refuses_target_overrides_before_sample_sql(
    tmp_path, monkeypatch, capsys, project_change, runner_kwargs, message,
):
    live = _load_runner()
    project = _project(tmp_path)
    if project_change:
        project_change(project)
    calls: list[list[str]] = []
    monkeypatch.setattr(live.subprocess, "run", _runner(project, calls, **runner_kwargs))

    assert live.main(_args(project)) == 2
    assert message in capsys.readouterr().err
    assert not any(call[:5] == ["databricks", "experimental", "aitools", "tools", "query"] for call in calls)
    assert not any(call[:2] == ["dbt", "build"] for call in calls)


def test_redacts_token_from_failed_run_results(tmp_path, monkeypatch, capsys):
    live = _load_runner()
    project = _project(tmp_path)
    calls: list[list[str]] = []
    monkeypatch.setattr(
        live.subprocess, "run",
        _runner(project, calls, build_status="fail", build_message="Authorization: Bearer never-print-this-token"),
    )

    assert live.main(_args(project)) == 1
    output = capsys.readouterr()
    assert "never-print-this-token" not in output.out + output.err
    assert "[redacted]" in output.out
    assert "never-print-this-token" not in output.out


def test_persists_unique_redacted_evidence_for_failed_run(tmp_path, monkeypatch, capsys):
    live = _load_runner()
    project = _project(tmp_path)
    artifact_root = tmp_path / "evidence"
    prior_run = artifact_root / "prior-run"
    prior_run.mkdir(parents=True)
    (prior_run / "result.json").write_text("prior evidence")
    calls: list[list[str]] = []
    monkeypatch.setattr(
        live.subprocess, "run",
        _runner(project, calls, build_status="fail", build_message="Authorization: Bearer never-print-this-token"),
    )

    assert live.main(_args(project, artifacts_dir=artifact_root)) == 1

    output = capsys.readouterr().out
    summary = json.loads(output)
    paths = [Path(path) for path in summary["artifacts"].values()]
    assert all(path.exists() for path in paths)
    assert all(path.parent.parent == artifact_root for path in paths)
    assert (prior_run / "result.json").read_text() == "prior evidence"
    assert len([path for path in artifact_root.iterdir() if path.is_dir()]) == 2
    assert "never-print-this-token" not in output
    assert all("never-print-this-token" not in path.read_text() for path in paths)
    validation = json.loads(Path(summary["artifacts"]["manifest_validation"]).read_text())
    assert validation["target_isolation"] == "passed"
    assert validation["project_model_count"] == 1
    assert validation["declared_to_verification"] == [{
        "declared_catalog": "main", "declared_schema": "campaign",
        "verification_catalog": "demo_catalog", "verification_schema": "campaign_demo_model__campaign",
    }]


def test_runner_owned_artifacts_ignore_project_and_environment_target_paths(tmp_path, monkeypatch, capsys):
    live = _load_runner()
    project = _project(tmp_path)
    project_target = project / "project-target"
    environment_target = tmp_path / "environment-target"
    (project / "dbt_project.yml").write_text(yaml.safe_dump({
        "name": "demo", "profile": "actual_profile", "target-path": str(project_target),
    }))
    _manifest(project / "target", database="evil_catalog")
    stale_results = project / "target" / "run_results.json"
    stale_results.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.stale", "status": "success"},
    ]}))
    calls: list[list[str]] = []
    monkeypatch.setenv("DBT_TARGET_PATH", str(environment_target))
    monkeypatch.setattr(
        live.subprocess, "run",
        _runner(project, calls, build_status="fail", build_message="fresh failure"),
    )

    assert live.main(_args(project)) == 1

    dbt_commands = [call for call in calls if call[0] == "dbt"]
    artifact_paths = [_artifact_path(call) for call in dbt_commands if "--target-path" in call]
    assert "--target-path" not in next(call for call in dbt_commands if call[:2] == ["dbt", "deps"])
    assert all(path.is_absolute() for path in artifact_paths)
    assert len(set(artifact_paths)) == 1
    assert artifact_paths[0] not in {project_target, environment_target, project / "target"}
    summary = json.loads(capsys.readouterr().out)
    assert summary["verdict"] == "divergent"
    assert summary["errors"] == ["fresh failure"]


def test_wrapper_uses_python3():
    wrapper = _RUNNER.parent.parent / "examples" / "run_campaign_demo.sh"
    assert 'exec python3 "$(dirname "$0")/../scripts/run_live_demo.py"' in wrapper.read_text()


@pytest.mark.parametrize(("status", "expected"), [("success", 0), ("fail", 1)])
def test_verdict_controls_exit_code(tmp_path, monkeypatch, status, expected):
    live = _load_runner()
    project = _project(tmp_path)
    calls: list[list[str]] = []
    runner = _runner(project, calls)

    def run(command, **kwargs):
        result = runner(command, **kwargs)
        if command[:2] == ["dbt", "build"]:
            run_results = _artifact_path(command) / "run_results.json"
            run_results.write_text(json.dumps({"results": [
                {"unique_id": "model.demo.Campaign_conversion_event", "status": status},
            ]}))
        return result

    monkeypatch.setattr(live.subprocess, "run", run)
    assert live.main(_args(project)) == expected
