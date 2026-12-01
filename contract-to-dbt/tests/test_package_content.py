"""Package only files a skill user needs."""
from __future__ import annotations

import os
import subprocess
import tempfile
import zipfile
from pathlib import Path


PACK = Path(__file__).resolve().parent.parent


def test_package_contains_runtime_files_and_prints_raw_install_command():
    """Changing the runtime allowlist must fail this before internal files ship."""
    with tempfile.TemporaryDirectory() as temp_dir:
        archive = Path(temp_dir) / "contract-to-dbt-skills.zip"
        result = subprocess.run(
            ["bash", "scripts/package.sh"],
            cwd=PACK,
            env={**os.environ, "PACKAGE_OUT": str(archive)},
            text=True,
            capture_output=True,
            check=True,
        )

        with zipfile.ZipFile(archive) as package:
            entries = set(package.namelist())

    assert {
        "contract-to-dbt/SKILL.md",
        "author-dbt-model/scripts/plan.py",
        "author-dbt-model/scripts/validate_residue.py",
        "parse-mapping-spec/scripts/parse.py",
        "assets/pattern-packs/kingfisher/macros/scd2/scd2.sql",
        "examples/sample-mapping.xlsx",
        "examples/current-mapping-document/input.xlsx",
        "examples/current-mapping-document/document.outputs.json",
        "examples/current-mapping-document/reviewed.outputs.json",
        "scripts/install.sh",
        "scripts/package.sh",
        "scripts/run_live_demo.py",
        "scripts/generate_dbt_bundle.py",
        "scripts/generate_campaign_dbt_bundle.py",
        "scripts/run_mapping_document_e2e.py",
        "scripts/run_genie_cli_acceptance.py",
        "verify-against-contract/scripts/sample_plan.py",
        "examples/genie-cli-prompts.md",
    } <= entries
    assert "contract-to-dbt/scripts/inspect_adf.py" not in entries
    assert not any(
        entry.startswith((
            ".superpowers/", "docs/", "plans/", "specs/", "reports/", "tests/", ".pytest_cache/",
        ))
        or "__pycache__" in entry
        or "slopo" in entry.lower()
        or "smell" in entry.lower()
        for entry in entries
    )
    assert "bash scripts/install.sh <databricks-profile>" in result.stdout
    assert "--profile <databricks-profile>" in result.stdout
    assert "import-dir" not in result.stdout


def test_install_imports_the_root_skill_and_its_pipeline_reference():
    """The root alias must retain the relative link in its SKILL.md."""
    source = PACK / "contract-to-dbt/references/pipeline.md"
    with tempfile.TemporaryDirectory() as temp_dir:
        temp = Path(temp_dir)
        command_log = temp / "databricks.log"
        fake_bin = temp / "bin"
        fake_bin.mkdir()
        fake_databricks = fake_bin / "databricks"
        fake_databricks.write_text(
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> \"$COMMAND_LOG\"\n",
            encoding="utf-8",
        )
        fake_databricks.chmod(0o755)
        subprocess.run(
            ["bash", "scripts/install.sh", "test-profile", "user@example.com"],
            cwd=PACK,
            env={
                **os.environ,
                "COMMAND_LOG": str(command_log),
                "PATH": f"{fake_bin}:{os.environ['PATH']}",
            },
            text=True,
            capture_output=True,
            check=True,
        )

        commands = command_log.read_text(encoding="utf-8")

    assert source.is_file()
    assert (
        "workspace import /Workspace/Users/user@example.com/.assistant/skills/contract-to-dbt/SKILL.md "
        "--file contract-to-dbt/SKILL.md --format RAW --overwrite --profile test-profile"
    ) in commands
    assert (
        "workspace import /Workspace/Users/user@example.com/.assistant/skills/contract-to-dbt/references/pipeline.md "
        "--file contract-to-dbt/references/pipeline.md --format RAW --overwrite --profile test-profile"
    ) in commands


def test_scd2_skills_require_two_model_files_and_manifest_lint():
    for path in (PACK / "author-dbt-model/SKILL.md", PACK / "contract-to-dbt/SKILL.md"):
        source = path.read_text()
        assert "TWO model files" in source
        assert "author ONE incremental model" not in source
        assert "author_lint.py <contract-manifest.json> <authored-manifest.json>" in source


def test_runtime_package_includes_shared_sql_parser():
    files = subprocess.run(
        ["bash", "-lc", "source scripts/runtime-files.sh; runtime_files"],
        cwd=PACK, text=True, capture_output=True, check=True).stdout.splitlines()

    assert "scripts/sql_validation.py" in files
