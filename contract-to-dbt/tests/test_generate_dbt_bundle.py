"""Behaviour checks for the generic manifest-driven DAB generator."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest
import yaml


_SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "generate_dbt_bundle.py"


def _bundle_module():
    spec = importlib.util.spec_from_file_location("dbt_bundle", _SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _dbt_project(tmp_path: Path, models: dict[str, list[str]]) -> Path:
    project = tmp_path / "project"
    model_dir = project / "models"
    model_dir.mkdir(parents=True)
    (project / "dbt_project.yml").write_text(yaml.safe_dump({"name": "demo", "model-paths": ["models"]}))
    for model in models:
        (model_dir / f"{model}.sql").write_text("select 1 as value\n")
    (project / "target").mkdir()
    (project / "target" / "manifest.json").write_text(json.dumps({
        "metadata": {"project_name": "demo"},
        "nodes": {
            f"model.demo.{model}": {
                "resource_type": "model", "package_name": "demo", "name": model,
                "config": {"materialized": "ephemeral" if model.startswith("eph_") else "view"},
                "depends_on": {"nodes": [f"model.demo.{item}" for item in dependencies]},
            }
            for model, dependencies in models.items()
        },
    }))
    return project


def _bundle_job(out: Path) -> dict:
    resources = yaml.safe_load((out / "resources" / "mapping_document_dbt.job.yml").read_text())
    return resources["resources"]["jobs"]["mapping_document_dbt"]


def test_bundle_creates_dynamic_tasks_with_dependencies(tmp_path):
    bundle = _bundle_module()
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
    assert tasks["nucleus__Dim_Campaign"]["dbt_task"] == {
        "source": "WORKSPACE", "project_directory": "../src/dbt_project",
        "warehouse_id": "${var.warehouse}", "catalog": "${var.catalog}", "schema": "${var.schema}",
        "commands": ["dbt deps", "dbt build --indirect-selection empty --select nucleus__Dim_Campaign"],
    }
    assert job["environments"][0]["spec"]["client"] == "4"
    root = yaml.safe_load((tmp_path / "bundle" / "databricks.yml").read_text())
    assert root["variables"] == {"catalog": {"default": "demo_catalog"},
                                 "schema": {"default": "tmp_models"},
                                 "warehouse": {"default": "warehouse"}}


def test_bundle_uses_only_manifest_non_ephemeral_models(tmp_path):
    bundle = _bundle_module()
    project = _dbt_project(tmp_path, models={"eph_stage": [], "served": ["eph_stage"]})
    bundle.generate(project, tmp_path / "bundle", "demo_catalog", "tmp_models", "warehouse")
    assert [task["description"] for task in _bundle_job(tmp_path / "bundle")["tasks"]] == [
        "dbt model: served"
    ]


def test_bundle_traverses_ephemeral_dependencies_to_taskable_ancestor(tmp_path):
    bundle = _bundle_module()
    project = _dbt_project(tmp_path, models={
        "upstream": [], "eph_stage": ["upstream"], "served": ["eph_stage"],
    })
    bundle.generate(project, tmp_path / "bundle", "demo_catalog", "tmp_models", "warehouse")
    tasks = {task["description"].removeprefix("dbt model: "): task
             for task in _bundle_job(tmp_path / "bundle")["tasks"]}
    assert tasks["served"]["depends_on"] == [{"task_key": tasks["upstream"]["task_key"]}]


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


@pytest.mark.parametrize("models", [
    {"eph_left": ["eph_right"], "eph_right": ["eph_left"], "served": ["eph_left"]},
    {"served": ["missing"]},
])
def test_bundle_rejects_invalid_manifest_dependency_graph(tmp_path, models):
    bundle = _bundle_module()
    project = _dbt_project(tmp_path, models=models)
    with pytest.raises(ValueError, match="dependency"):
        bundle.generate(project, tmp_path / "bundle", "demo_catalog", "tmp_models", "warehouse")


def test_bundle_rejects_manifest_file_mismatch_duplicate_names_and_unsafe_names(tmp_path):
    bundle = _bundle_module()
    project = _dbt_project(tmp_path, models={"first": [], "second": []})
    manifest = project / "target" / "manifest.json"
    data = json.loads(manifest.read_text())
    data["nodes"]["model.demo.first"]["name"] = "manifest_only"
    manifest.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="manifest model names do not match"):
        bundle.generate(project, tmp_path / "mismatch", "demo_catalog", "tmp_models", "warehouse")

    project = _dbt_project(tmp_path / "duplicate", models={"first": [], "second": []})
    manifest = project / "target" / "manifest.json"
    data = json.loads(manifest.read_text())
    data["nodes"]["model.demo.second"]["name"] = "first"
    manifest.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="duplicate manifest model names"):
        bundle.generate(project, tmp_path / "duplicate-bundle", "demo_catalog", "tmp_models", "warehouse")

    project = _dbt_project(tmp_path / "unsafe", models={"unsafe-model": []})
    with pytest.raises(ValueError, match="unsafe model names"):
        bundle.generate(project, tmp_path / "unsafe-bundle", "demo_catalog", "tmp_models", "warehouse")
    with pytest.raises(ValueError, match="unsafe task key"):
        bundle._task_key("unsafe-model")


def test_bundle_rejects_symlinks_and_unsafe_output_directories(tmp_path):
    bundle = _bundle_module()
    project = _dbt_project(tmp_path, models={"served": []})
    outside = tmp_path / "secret.txt"
    outside.write_text("secret")
    (project / "target" / "escape").symlink_to(outside)
    with pytest.raises(ValueError, match="symbolic links are not allowed"):
        bundle.generate(project, tmp_path / "bundle", "demo_catalog", "tmp_models", "warehouse")

    project = _dbt_project(tmp_path / "inside", models={"served": []})
    with pytest.raises(ValueError, match="outside the dbt project"):
        bundle.generate(project, project / "bundle", "demo_catalog", "tmp_models", "warehouse")
    out = tmp_path / "nonempty"
    out.mkdir()
    (out / "present").write_text("present")
    with pytest.raises(ValueError, match="output directory is not empty"):
        bundle.generate(project, out, "demo_catalog", "tmp_models", "warehouse")


@pytest.mark.parametrize(("relative", "content", "error"), [
    ("models/credentials.yml", "version: 2\nmodels: []\n", "sensitive YAML filename"),
    ("models/schema.yml", "- models\n", "top-level mapping"),
    ("models/schema.yml", "version: 2\npassword: no\n", "unknown dbt YAML keys"),
])
def test_bundle_rejects_sensitive_and_malformed_project_yaml(tmp_path, relative, content, error):
    bundle = _bundle_module()
    project = _dbt_project(tmp_path, models={"served": []})
    path = project / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    with pytest.raises(ValueError, match=error):
        bundle.generate(project, tmp_path / "bundle", "demo_catalog", "tmp_models", "warehouse")


def test_bundle_copies_only_allowlisted_project_files(tmp_path):
    bundle = _bundle_module()
    project = _dbt_project(tmp_path, models={"served": []})
    for relative in ("packages.yml", "macros/helper.sql", "tests/assert_served.sql", "seeds/data.csv",
                     "snapshots/snapshot.sql", "analyses/query.sql", "models/schema.yml"):
        path = project / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("version: 2\nmodels: []\n" if path.suffix in {".yml", ".yaml"} else "select 1\n")
    for relative in ("profiles.yml", "target/result.json", "models/notes.md", "macros/config.yml",
                     "tests/config.yaml", "models/.hidden.sql", "models/credentials.json"):
        path = project / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("do not copy\n")
    out = tmp_path / "bundle"
    bundle.generate(project, out, "demo_catalog", "tmp_models", "warehouse")
    copied = out / "src" / "dbt_project"
    for relative in ("dbt_project.yml", "packages.yml", "macros/helper.sql", "tests/assert_served.sql",
                     "seeds/data.csv", "snapshots/snapshot.sql", "analyses/query.sql", "models/schema.yml"):
        assert (copied / relative).is_file()
    for relative in ("profiles.yml", "target", "models/notes.md", "macros/config.yml",
                     "tests/config.yaml", "models/.hidden.sql", "models/credentials.json"):
        assert not (copied / relative).exists()
