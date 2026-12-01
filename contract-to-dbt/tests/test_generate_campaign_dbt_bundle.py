"""Compatibility checks for the former campaign-specific bundle entry point."""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import yaml


_ROOT = Path(__file__).resolve().parent.parent
_GENERIC = _ROOT / "scripts" / "generate_dbt_bundle.py"
_CAMPAIGN = _ROOT / "scripts" / "generate_campaign_dbt_bundle.py"


def _project(tmp_path: Path) -> Path:
    project = tmp_path / "project"
    models = project / "models"
    models.mkdir(parents=True)
    (project / "dbt_project.yml").write_text(yaml.safe_dump({"name": "campaign", "model-paths": ["models"]}))
    for model in ("event", "campaign_conversion_event"):
        (models / f"{model}.sql").write_text("select 1 as value\n")
    (project / "target").mkdir()
    (project / "target" / "manifest.json").write_text(json.dumps({
        "metadata": {"project_name": "campaign"}, "nodes": {
            f"model.campaign.{model}": {"resource_type": "model", "package_name": "campaign",
                                          "name": model, "config": {"materialized": "view"},
                                          "depends_on": {"nodes": []}}
            for model in ("event", "campaign_conversion_event")
        },
    }))
    return project


def _run(script: Path, project: Path, out: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run([
        sys.executable, str(script), "--project", str(project), "--out", str(out),
        "--catalog", "demo_catalog", "--schema", "tmp_models", "--warehouse", "warehouse-123",
    ], capture_output=True, text=True)


def test_campaign_wrapper_matches_generic_generator_and_includes_event(tmp_path):
    project = _project(tmp_path)
    generic = _run(_GENERIC, project, tmp_path / "generic")
    campaign = _run(_CAMPAIGN, project, tmp_path / "campaign")

    assert generic.returncode == campaign.returncode == 0, campaign.stderr
    for relative in ("databricks.yml", "deployment-manifest.json", "resources/mapping_document_dbt.job.yml"):
        assert (tmp_path / "generic" / relative).read_text() == (tmp_path / "campaign" / relative).read_text()
    job = yaml.safe_load((tmp_path / "campaign" / "resources" / "mapping_document_dbt.job.yml").read_text())
    models = {task["description"] for task in job["resources"]["jobs"]["mapping_document_dbt"]["tasks"]}
    assert models == {"dbt model: event", "dbt model: campaign_conversion_event"}
