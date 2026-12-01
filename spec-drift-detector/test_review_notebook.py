import base64
import ast
import importlib.util
import subprocess
import sys
import zipfile
from pathlib import Path


ROOT = Path(__file__).parent
SCRIPT = ROOT / "build_review_notebook.py"


def _load_builder():
    assert SCRIPT.exists(), "review notebook builder is missing"
    spec = importlib.util.spec_from_file_location("build_review_notebook", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_rendered_notebook_reviews_decisions_and_generates_updated_spec():
    result = subprocess.run([
        sys.executable, str(SCRIPT),
        "--workdir", "/Workspace/Users/demo/kf-drift-run",
        "--spec", "/Workspace/Users/demo/spec.xlsx",
        "--repo", "/Workspace/Repos/ingestion",
        "--repo", "/Workspace/Repos/security",
        "--scripts-dir", "/Workspace/Users/demo/.assistant/skills/spec-drift-detector/scripts",
        "--campaign-template", "/Workspace/Users/demo/current-campaign.xlsx",
        "--profile", "vm",
        "--render-only",
    ], text=True, capture_output=True)

    assert result.returncode == 0, result.stderr
    source = result.stdout
    assert source.startswith("# Databricks notebook source")
    assert "%pip install pandas odfpy pyyaml openpyxl databricks-sdk sqlglot ipywidgets" in source
    assert "dbutils.library.restartPython()" in source
    assert "displayHTML" in source
    assert "report.review.html" in source
    assert "widgets.FileUpload" in source
    assert "widgets.Textarea" in source
    assert "widgets.ToggleButtons" in source
    assert "def _decisions_from_controls" in source
    assert "Use the decision controls below" in source
    assert "json.dumps(_decisions_from_controls())" in source
    assert "decisions.json" in source
    assert '"--apply"' in source
    assert 'manifest = os.path.join(workdir, "reviewed.outputs.json")' in source
    assert 'output_doc["reviewed_specs"]' in source
    assert "if os.path.exists(decisions_path):\n    apply_decisions()" not in source
    assert "Run apply_decisions() only after reviewing the uploaded file" in source
    assert 'dbutils.widgets.get("apply_existing_decisions").lower() == "true"' in source
    assert 'document.outputs.json' in source
    assert "reviewed.outputs.json" in source
    assert "output_manifest=reviewed_manifest" in source
    assert 'directory.outputs.json' in source
    assert 'findings_by_relation' in source
    assert "/Workspace/Repos/ingestion" in source
    assert "/Workspace/Repos/security" in source
    assert "__DEFAULTS__" not in source
    compile(source, "review_and_apply", "exec")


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


def test_install_imports_rendered_source_as_python_notebook():
    builder = _load_builder()
    calls = []

    class FakeWorkspace:
        def import_(self, **kwargs):
            calls.append(kwargs)

    class FakeClient:
        workspace = FakeWorkspace()

    path = builder.install_review_notebook(
        workdir="/Workspace/Users/demo/kf-drift-run",
        spec="/Workspace/Users/demo/spec.xlsx",
        repos=["/Workspace/Repos/ingestion"],
        scripts_dir="/Workspace/Users/demo/.assistant/skills/spec-drift-detector/scripts",
        client=FakeClient(),
    )

    assert path == "/Users/demo/kf-drift-run/review_and_apply"
    assert len(calls) == 1
    call = calls[0]
    assert call["path"] == path
    assert call["overwrite"] is True
    assert str(call["format"]).endswith("SOURCE")
    assert str(call["language"]).endswith("PYTHON")
    source = base64.b64decode(call["content"]).decode()
    assert "displayHTML" in source
    assert "/Workspace/Users/demo/spec.xlsx" in source


def test_install_uses_explicit_profile_outside_workspace(monkeypatch):
    import databricks.sdk

    builder = _load_builder()
    auth_calls = []

    class FakeWorkspace:
        def import_(self, **kwargs):
            pass

    class FakeClient:
        workspace = FakeWorkspace()

    def client_factory(**kwargs):
        auth_calls.append(kwargs)
        return FakeClient()

    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", client_factory)
    builder.install_review_notebook(
        workdir="/Workspace/Users/demo/kf-drift-run",
        spec="/Workspace/Users/demo/spec.xlsx",
        repos=["/Workspace/Repos/ingestion"],
        scripts_dir="/Workspace/Users/demo/.assistant/skills/spec-drift-detector/scripts",
        profile="vm",
    )

    assert auth_calls == [{"profile": "vm"}]


def test_rendered_notebook_widget_defaults_are_always_strings():
    builder = _load_builder()
    source = builder.render_review_notebook(
        workdir="/Workspace/Users/demo/run",
        spec="/Workspace/Users/demo/spec.xlsx",
        repos=["/Workspace/Repos/code"],
        scripts_dir="/Workspace/Users/demo/skills",
        campaign_template=None,
    )
    defaults_line = next(line for line in source.splitlines() if line.startswith("DEFAULTS = "))
    defaults = ast.literal_eval(defaults_line.removeprefix("DEFAULTS = "))
    assert defaults["campaign_template"] == ""
    assert all(isinstance(value, str) for value in defaults.values())


def test_hybrid_job_installs_review_notebook_after_drift_run():
    source = (ROOT / "drift_detector_notebook.py").read_text()
    assert "import build_review_notebook as review_notebook" in source
    assert "review_notebook.install_review_notebook(" in source
    assert 'dbutils.widgets.text("campaign_template"' in source
    assert '"--campaign-template"' in source
    assert "campaign_template=campaign_template" in source


def test_skill_build_bundles_review_notebook_builder():
    source = (ROOT / "skill" / "build.sh").read_text()
    assert 'build_review_notebook.py" "$here/scripts/build_review_notebook.py' in source


def test_skill_documents_code_corrected_spec_handoff():
    source = (ROOT / "skill" / "SKILL.md").read_text()
    normalized = " ".join(source.split())
    assert "Code is authoritative" in source
    assert "corrected layer-template workbooks" in source
    assert "`code_authoritative: true`" in source
    assert "Pass the output manifest directly" in source
    assert "those findings do not create an approval step" in normalized
    assert "reviewed.outputs.json" not in source
    assert "review_and_apply" not in source


def test_skill_defaults_to_genie_chat_without_changing_output_authority():
    source = (ROOT / "skill" / "SKILL.md").read_text()
    normalized = " ".join(source.split())
    assert "Genie Chat is the default Databricks interaction" in normalized
    assert "`code_authoritative: true`" in source
    assert "## Genie Chat execution" in source
    assert "Databricks Python execution context" in source
    assert "ephemeral shell has no ambient workspace identity" in normalized


def test_skill_package_contains_review_notebook_builder(tmp_path):
    output = tmp_path / "skill.zip"
    result = subprocess.run(["bash", "skill/package.sh", str(output)], cwd=ROOT,
                            text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    with zipfile.ZipFile(output) as archive:
        assert "spec-drift-detector/scripts/build_review_notebook.py" in archive.namelist()
