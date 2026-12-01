from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def _prompt_blocks(text: str) -> list[str]:
    import re
    return re.findall(r"```text\n(.*?)\n```", text, re.DOTALL)


def test_browser_demo_has_two_short_generic_prompts():
    blocks = [" ".join(block.split()) for block in _prompt_blocks(
        (ROOT / "examples/workspace-genie-prompts.md").read_text())]

    assert len(blocks) == 2
    assert "spec-drift-detector" in blocks[0]
    assert "contract-to-dbt" not in blocks[0]
    assert "contract-to-dbt" in blocks[1]
    assert "spec-drift-detector" not in blocks[1]
    assert "implementation repositories" in blocks[0]
    assert "corrected Bronze, Silver, Gold, or Lite Gold specification" in blocks[0]
    assert "code_authoritative set to true" in blocks[0]
    assert "highlight every inconsistency" in blocks[0]
    assert "Stop after producing the corrected specifications" in blocks[0]
    assert "corrected manifest from the previous step" in blocks[1]
    assert "add or update" in blocks[1]
    assert "create a new dbt project" in blocks[1]
    assert "dbt parse" in blocks[1] and "dbt build" in blocks[1]
    assert all(len(block) < 1_200 for block in blocks)


def test_browser_demo_defaults_to_genie_chat_without_changing_authority():
    prompts = ROOT / "examples/workspace-genie-prompts.md"
    skill = ROOT / "contract-to-dbt/SKILL.md"
    skill_text = " ".join(skill.read_text().split())

    assert "# Genie Chat prompts" in prompts.read_text()
    assert "Chat is the default interaction mode" in prompts.read_text()
    assert "This skill is the second stage" in skill_text
    assert "Do not ask for an approved mapping" in skill_text


def test_browser_prompts_hide_operator_plumbing():
    prompts = "\n".join(_prompt_blocks(
        (ROOT / "examples/workspace-genie-prompts.md").read_text())).casefold()

    for operator_detail in (
        "genie exec", "--profile", "job id", "run id", "workspace import", "--format raw",
        "fingerprint", "one-time serverless", "/tmp/", "/users/", "/workspace/",
        "drift_detector.py", "run_mapping_document_e2e.py", "vm workspace",
        "browser-demo work folder",
    ):
        assert operator_detail not in prompts


def test_runbook_uses_the_generic_browser_handoff():
    runbook = (ROOT / "examples/live-demo-runbook.md").read_text()
    runbook_lower = runbook.lower()
    overview = (ROOT / "examples/live-demo.md").read_text()

    assert "examples/workspace-genie-prompts.md" in runbook
    assert "corrected layer" in runbook
    assert "inconsistency count" in runbook
    assert "creates a new project" in runbook
    assert "exact published relation names" in runbook_lower
    assert "inconsistency counts" in runbook_lower
    assert "sample counts" in runbook_lower
    assert "final verdict" in runbook_lower
    assert "genie exec" not in runbook
    assert "job ID" not in runbook
    assert "/tmp/" not in runbook
    assert "examples/live-demo-runbook.md" in overview
    assert "examples/workspace-genie-prompts.md" in overview
