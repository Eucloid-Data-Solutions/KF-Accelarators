from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).parents[1]
PUBLIC_COMMANDS = [
    [sys.executable, "scripts/run_mapping_document_e2e.py", "--help"],
    [sys.executable, "parse-mapping-spec/scripts/parse.py", "--help"],
    [sys.executable, "emit-dbt-project/scripts/assemble_estate.py", "--help"],
    [sys.executable, "verify-against-contract/scripts/author_lint.py", "--help"],
    [sys.executable, "author-dbt-model/scripts/validate_residue.py", "--help"],
    [sys.executable, "verify-against-contract/scripts/seed_sources.py", "--help"],
    [sys.executable, "scripts/run_live_demo.py", "--help"],
    [sys.executable, "scripts/generate_dbt_bundle.py", "--help"],
    [sys.executable, "scripts/run_genie_cli_acceptance.py", "--help"],
]


@pytest.mark.parametrize("command", PUBLIC_COMMANDS)
def test_public_commands_have_checked_help(command):
    result = subprocess.run(command, cwd=ROOT, text=True, capture_output=True)
    assert result.returncode == 0
    assert "usage:" in result.stdout.casefold()


def test_active_docs_publish_current_runner_and_scd2_rules():
    documents = [ROOT / "README.md", ROOT / "contract-to-dbt/SKILL.md",
                 ROOT / "verify-against-contract/SKILL.md"]
    text = "\n".join(path.read_text() for path in documents)
    assert "run_mapping_document_e2e.py" in text
    assert "review_required" in text
    assert "--indirect-selection empty" in text
    assert "inspect_adf.py" not in text
    assert "ADF not assessed" not in text
    assert "never opens ADF" in text
    assert "author ONE incremental model" not in text
    assert "unresolved_reviews: []" in text
    assert "dbt-databricks==1.9.0" in text
    assert "three-stage Genie CLI acceptance" not in text
