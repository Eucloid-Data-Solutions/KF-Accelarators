from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace

import openpyxl
import pytest


ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts/run_genie_cli_acceptance.py"
RELATIONS = [
    {"catalog": "main", "schema": "nucleus", "table": "Dim_Campaign"},
    {"catalog": "main", "schema": "marketing", "table": "dim_campaign"},
]


def _model_nodes():
    return {
        f"model.demo.node_{index}": {"resource_type": "model", "name": f"node_{index}",
                                     "database": relation["catalog"], "schema": relation["schema"],
                                     "alias": relation["table"], "config": {"materialized": "view"}}
        for index, relation in enumerate(RELATIONS, start=1)
    }


def _add_duplicate_model(path):
    manifest = json.loads(Path(path).read_text())
    manifest["nodes"]["model.demo.duplicate"] = {
        **manifest["nodes"]["model.demo.node_1"], "name": "duplicate"}
    Path(path).write_text(json.dumps(manifest))


def _load_acceptance():
    spec = importlib.util.spec_from_file_location("genie_cli_acceptance", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _session_events(tmp_path: Path, session_id: str) -> Path:
    path = tmp_path / "events.jsonl"
    path.write_text("\n".join([
        json.dumps({"type": "turn.started", "turn": {"id": "turn-1"}}),
        json.dumps({"type": "session.created", "session_id": session_id}),
        json.dumps({"type": "message.completed", "message": {"text": "done"}}),
    ]) + "\n")
    return path


def _tool_call_jsonl(tmp_path: Path, command: str, prose: str = "") -> Path:
    path = tmp_path / "tool-events.jsonl"
    path.write_text("\n".join([
        json.dumps({"type": "message", "text": prose}),
        json.dumps({"type": "response_item", "item": {
            "type": "custom_tool_call", "name": "exec", "input": {"cmd": command}}}),
    ]) + "\n")
    return path


def test_profile_proof_uses_tool_calls_not_prompt_text(tmp_path):
    acceptance = _load_acceptance()
    events = _tool_call_jsonl(tmp_path, "databricks jobs list -o json",
                              prose="databricks jobs list --profile selected")
    with pytest.raises(ValueError, match="profile"):
        acceptance._verify_recorded_profile(events, "selected", require_command=True)


@pytest.mark.parametrize("command", [
    "databricks jobs list -o json",
    "databricks jobs list --profile wrong -o json",
    'databricks jobs list --profile "$PROFILE" -o json',
])
def test_profile_proof_rejects_missing_inferred_or_wrong_profile(tmp_path, command):
    acceptance = _load_acceptance()
    with pytest.raises(ValueError, match="profile"):
        acceptance._verify_recorded_profile(
            _tool_call_jsonl(tmp_path, command), "selected", require_command=True)


def test_profile_proof_accepts_every_literal_selected_profile(tmp_path):
    acceptance = _load_acceptance()
    events = _tool_call_jsonl(
        tmp_path,
        "DATABRICKS_AUTH_STORAGE=plaintext databricks jobs list --profile selected -o json; "
        "databricks warehouses list --profile=selected -o json")
    assert acceptance._verify_recorded_profile(
        events, "selected", require_command=True) == {
        "profile": "selected", "command_count": 2}


def test_profile_proof_ignores_command_lookup(tmp_path):
    acceptance = _load_acceptance()
    events = _tool_call_jsonl(tmp_path, "command -v databricks")

    assert acceptance._verify_recorded_profile(
        events, "selected", require_command=False) == {
            "profile": "selected", "command_count": 0}


def test_profile_proof_ignores_local_cli_introspection(tmp_path):
    acceptance = _load_acceptance()
    events = _tool_call_jsonl(
        tmp_path,
        "databricks --version; databricks -v; databricks version; "
        "databricks auth profiles; "
        "databricks jobs list --profile selected -o json",
    )

    assert acceptance._verify_recorded_profile(
        events, "selected", require_command=True) == {
            "profile": "selected", "command_count": 1}


def test_profile_proof_accepts_genie_command_execution_events(tmp_path):
    acceptance = _load_acceptance()
    events = tmp_path / "command-events.jsonl"
    events.write_text(json.dumps({
        "type": "item.completed",
        "item": {
            "type": "command_execution",
            "command": "/bin/zsh -lc 'databricks jobs list --profile selected -o json && "
                       "databricks warehouses list --profile selected -o json'",
        },
    }) + "\n")

    assert acceptance._verify_recorded_profile(
        events, "selected", require_command=True) == {
        "profile": "selected", "command_count": 2}


def test_profile_proof_splits_multiline_shell_commands(tmp_path):
    acceptance = _load_acceptance()
    events = _tool_call_jsonl(
        tmp_path,
        "databricks workspace import /tmp/one --profile selected\n"
        "databricks jobs submit --profile selected --json @/tmp/job.json\n",
    )

    assert acceptance._verify_recorded_profile(
        events, "selected", require_command=True) == {
            "profile": "selected", "command_count": 2}


def _canonical_spec(path: Path, relation: dict) -> Path:
    workbook = openpyxl.Workbook()
    header = workbook.active
    header.title = "Source to Cleansed - Header"
    header.append(["Cleansed Database Catalog Name", "Cleansed Database Schema Name",
                   "Cleansed Table Name"])
    header.append([relation["catalog"], relation["schema"], relation["table"]])
    attributes = workbook.create_sheet("Source to Cleansed - Attributes")
    attributes.append(["Source PII (TRUE/FALSE/ LIMITED)", "Cleansed Field Name",
                       "Cleansed PII (TRUE/FALSE/ LIMITED)"])
    attributes.append(["FALSE", "CampaignKey", "FALSE"])
    workbook.save(path)
    return path


def test_workbook_relation_accepts_wrapped_current_template_headers(tmp_path):
    acceptance = _load_acceptance()
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Source to Cleansed - Header"
    sheet.append([
        "Cleansed Database Catalog Name",
        "Cleansed Database Schema Name\n(Only required for Lite Tables)",
        "Cleansed Table Name\n(Only required for Lite Tables).\n(Insert rows below)",
    ])
    sheet.append(["", "nucleus", "Dim_Campaign"])
    path = tmp_path / "current.xlsx"
    workbook.save(path)
    assert acceptance._workbook_relation(path) == ("", "nucleus", "Dim_Campaign")


def test_workbook_relation_accepts_current_gold_header(tmp_path):
    acceptance = _load_acceptance()
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Header"
    sheet.append([
        "Gold Database Catalog Name",
        "Gold Database Schema Name",
        "Gold Fact or Dimension Table Name\n(Insert rows below)",
    ])
    sheet.append(["", "", ""])
    sheet.append([
        "Gold Database Catalog Name",
        "Gold Database Schema Name",
        "Gold Fact or Dimension Table Name\n(Insert rows below)",
    ])
    sheet.append(["TBD_NEEDS_REVIEW", "nucleus", "Dim_Device"])
    path = tmp_path / "gold.xlsx"
    workbook.save(path)

    assert acceptance._workbook_relation(path) == ("", "nucleus", "Dim_Device")


def test_canonical_headers_accept_official_layer_workbook(tmp_path):
    acceptance = _load_acceptance()
    workbook = openpyxl.Workbook()
    header = workbook.active
    header.title = "Header"
    header.append(["Gold Database Schema Name", "Gold Table Name"])
    header.append(["nucleus", "Dim_Campaign"])
    attributes = workbook.create_sheet("Attributes")
    attributes.append(["Silver Field Name", "Gold Field Name"])
    attributes.append(["CampaignId", "CampaignKey"])
    path = tmp_path / "gold.xlsx"
    workbook.save(path)

    acceptance._canonical_headers(path)


def _drift_evidence(tmp_path: Path, *, review: bool = True) -> tuple[dict, Path]:
    specs = [_canonical_spec(tmp_path / f"spec-{index}.xlsx", relation)
             for index, relation in enumerate(RELATIONS, start=1)]
    manifest = tmp_path / "document.outputs.json"
    manifest.write_text(json.dumps({
        "outputs": [{"spec": str(spec), "relation": relation,
                     "review_summary": {"proposal": 0, "human_review_required": int(review),
                                        "deferred": 0}}
                    for spec, relation in zip(specs, RELATIONS)],
        "review_items": ([{"id": "review-1", "relation": "main.nucleus.Dim_Campaign"}]
                         if review else []),
    }))
    notebook = tmp_path / "review_and_apply.py"
    notebook.write_text("# Databricks notebook source\n")
    evidence = tmp_path / "drift-evidence.json"
    evidence.write_text(json.dumps({
        "status": "review_required" if review else "canonical_specs_ready",
        "document_manifest": str(manifest),
        "canonical_specs": [str(path) for path in specs],
        "native_review_notebook": str(notebook),
        "declared_relations": RELATIONS,
        "review_counts": {"proposal": 0, "human_review_required": 2 if review else 0,
                          "deferred": 0},
    }))
    return {"name": "drift-only", "started_ns": 0}, evidence


def _contract_evidence(tmp_path: Path) -> tuple[dict, Path]:
    contract_manifest = tmp_path / "contract-manifest.json"
    units = [{"relation": relation, "node_id": f"node_{index}"}
             for index, relation in enumerate(RELATIONS, start=1)]
    contract_manifest.write_text(json.dumps(units))
    target = tmp_path / "target"
    target.mkdir(exist_ok=True)
    dbt_manifest = target / "manifest.json"
    dbt_manifest.write_text(json.dumps({
        "nodes": _model_nodes(),
        "sources": {
            "source.demo.raw_one": {"name": "raw_one"},
            "source.demo.raw_two": {"name": "raw_two"},
        },
    }))
    sample_sql = tmp_path / "sample.sql"
    sample_sql.write_text(
        "INSERT INTO main.raw.one (id) VALUES ('1'), ('2');\n"
        "INSERT INTO main.raw.two (id) VALUES ('1'), ('2');\n")
    runner_result = tmp_path / "prebuild-result.json"
    runner_result.write_text(json.dumps({
        "stage": "dbt_ready", "parse_returncode": 0,
        "contract_manifest": str(contract_manifest), "dbt_manifest": str(dbt_manifest),
        "sample_sql": str(sample_sql),
    }))
    runner_state = tmp_path / "state.json"
    runner_state.write_text(json.dumps({
        "stage": "dbt_ready", "status": "dbt_ready",
        "prebuild_result": str(runner_result), "contract_manifest": str(contract_manifest),
        "samples": {"sql": str(sample_sql)},
        "dbt": {"parse_returncode": 0, "manifest": str(dbt_manifest)},
    }))
    evidence = tmp_path / "contract-evidence.json"
    evidence.write_text(json.dumps({
        "status": "dbt_ready", "contract_manifest": str(contract_manifest),
        "dbt_manifest": str(dbt_manifest), "runner_state": str(runner_state),
        "runner_result": str(runner_result),
        "exact_relations": RELATIONS,
    }))
    return {"name": "contract-only", "started_ns": 0}, evidence


def _handoff_evidence(tmp_path: Path, session_id: str = "session-123") -> tuple[dict, Path]:
    target = tmp_path / "handoff-target"
    target.mkdir(exist_ok=True)
    dbt_manifest = target / "manifest.json"
    nodes = _model_nodes()
    nodes.update({
        "test.demo.not_null_1": {"resource_type": "test",
                                 "depends_on": {"nodes": ["model.demo.node_1"]}},
        "test.demo.not_null_2": {"resource_type": "test",
                                 "depends_on": {"nodes": ["model.demo.node_2"]}},
    })
    dbt_manifest.write_text(json.dumps({
        "nodes": nodes, "sources": {"source.demo.raw": {"name": "raw"}}}))
    run_results = tmp_path / "run_results.json"
    run_results.write_text(json.dumps({"results": [
        {"unique_id": "model.demo.node_1", "status": "success"},
        {"unique_id": "model.demo.node_2", "status": "success"},
        {"unique_id": "test.demo.not_null_1", "status": "pass"},
        {"unique_id": "test.demo.not_null_2", "status": "pass"},
    ]}))
    verdict = tmp_path / "verdict.json"
    verdict.write_text(json.dumps({
        "verdict": "equivalent", "sample_rows_requested": 4, "sample_rows_loaded": 4,
        "review_summary": {"proposal": 0, "human_review_required": 0, "deferred": 0,
                           "accepted": 1, "rejected": 0},
    }))
    reviewed = tmp_path / "reviewed.outputs.json"
    reviewed.write_text(json.dumps({
        "review_summary": {"accepted": 1, "rejected": 0, "deferred": 0}}))
    jsonl = tmp_path / "resumed-handoff.jsonl"
    jsonl.write_text(json.dumps({"thread_id": session_id}) + "\n")
    evidence = tmp_path / "handoff-evidence.json"
    evidence.write_text(json.dumps({
        "status": "equivalent", "session_id": session_id,
        "run_results": str(run_results), "dbt_manifest": str(dbt_manifest),
        "verdict_json": str(verdict), "reviewed_manifest": str(reviewed),
        "review_counts": {"proposal": 0, "human_review_required": 0, "deferred": 0,
                          "accepted": 1, "rejected": 0},
        "verdict": "equivalent",
        "exact_relations": RELATIONS,
    }))
    relations = " ".join(".".join(filter(None, (
        item["catalog"], item["schema"], item["table"]))) for item in RELATIONS)
    return {"name": "resumed-handoff", "started_ns": 0, "jsonl": str(jsonl),
            "final_text": f"equivalent {relations}"}, evidence


def test_genie_cli_uses_workspace_sandbox_and_captures_evidence(tmp_path):
    acceptance = _load_acceptance()
    command = acceptance.genie_exec_command(
        cwd=tmp_path / "repo", writable=[tmp_path / "work"],
        prompt="Use the installed spec-drift-detector skill.", ephemeral=True,
        jsonl=tmp_path / "events.jsonl", final_message=tmp_path / "final.txt")

    assert command[:2] == ["genie", "exec"]
    assert "--sandbox" not in command
    assert "--approve-for-me" in command and "--ephemeral" in command
    assert "--json" in command and "--output-last-message" in command
    assert not any("dangerously-bypass" in value for value in command)
    assert "-p" not in command
    assert command[command.index("-C") + 1] == str(tmp_path / "repo")
    assert command[command.index("--add-dir") + 1] == str(tmp_path / "work")


def test_genie_cli_resume_uses_recorded_session_id_not_last(tmp_path):
    acceptance = _load_acceptance()
    session_id = acceptance.session_id_from_jsonl(_session_events(tmp_path, "session-123"))
    command = acceptance.genie_resume_command(
        session_id, "Continue after review.",
        jsonl=tmp_path / "resume.jsonl", final_message=tmp_path / "resume.final.txt")

    assert command[:2] == ["genie", "exec"]
    assert "--sandbox" not in command
    assert command.index("--approve-for-me") < command.index("resume")
    assert command.index("--json") < command.index("resume")
    assert "session-123" in command
    assert "--last" not in command
    assert "--json" in command and "--output-last-message" in command
    assert not any("dangerously-bypass" in value for value in command)
    assert "-p" not in command


def test_arguments_require_explicit_verification_namespace(tmp_path):
    acceptance = _load_acceptance()
    base = [
        "--drift-repo", str(tmp_path / "drift"),
        "--contract-repo", str(tmp_path / "contract"),
        "--input", str(tmp_path / "input"),
        "--workdir", str(tmp_path / "work"),
        "--databricks-profile", "selected",
        "--implementation-repo", str(tmp_path / "implementation"),
    ]
    with pytest.raises(SystemExit):
        acceptance._arguments(base)

    options = acceptance._arguments([
        *base,
        "--verification-catalog", "demo_catalog",
        "--source-schema", "campaign_demo_seed",
    ])
    assert options.verification_catalog == "demo_catalog"
    assert options.source_schema == "campaign_demo_seed"


def test_session_parser_rejects_ambiguous_or_missing_ids(tmp_path):
    acceptance = _load_acceptance()
    events = tmp_path / "events.jsonl"
    events.write_text(
        json.dumps({"session_id": "first"}) + "\n" + json.dumps({"sessionId": "second"}) + "\n")
    with pytest.raises(ValueError, match="multiple session"):
        acceptance.session_id_from_jsonl(events)

    events.write_text(json.dumps({"type": "message.completed"}) + "\n")
    with pytest.raises(ValueError, match="session identifier"):
        acceptance.session_id_from_jsonl(events)


def test_session_parser_accepts_thread_started_event(tmp_path):
    acceptance = _load_acceptance()
    events = tmp_path / "events.jsonl"
    events.write_text(json.dumps({"type": "thread.started", "thread_id": "thread-123"}) + "\n")

    assert acceptance.session_id_from_jsonl(events) == "thread-123"


@pytest.mark.parametrize(("version", "supported"), [
    ("0.1.0-beta.1", False),
    ("0.1.0-beta.2", True),
    ("0.1.0-beta.12", True),
    ("0.1.0-rc.1", True),
    ("0.1.0", True),
    ("0.2.0-alpha.1", True),
])
def test_genie_version_requires_beta_2_or_newer(version, supported):
    acceptance = _load_acceptance()
    assert acceptance.supported_genie_version(version) is supported


def test_genie_prerelease_order_is_alpha_then_beta_then_rc_then_release():
    acceptance = _load_acceptance()

    assert (acceptance._version_key("0.1.0-alpha.9")
            < acceptance._version_key("0.1.0-beta.1")
            < acceptance._version_key("0.1.0-rc.1")
            < acceptance._version_key("0.1.0"))


def test_relation_records_allow_an_undeclared_catalog():
    acceptance = _load_acceptance()

    assert acceptance._relations([
        {"catalog": "", "schema": "marketing", "table": "campaign"}], "evidence") == {
        ("", "marketing", "campaign")}


def test_doctor_preserves_prerelease_separator(tmp_path, monkeypatch):
    acceptance = _load_acceptance()
    monkeypatch.setattr(acceptance.subprocess, "run", lambda *args, **kwargs: SimpleNamespace(
        returncode=0, stdout=json.dumps({"version": "0.1.0-beta.2", "status": "ok"}), stderr=""))

    report = acceptance._doctor("genie", tmp_path)

    assert report["version"] == "0.1.0-beta.2"


def test_doctor_uses_genie_version_not_an_environment_version(tmp_path, monkeypatch):
    acceptance = _load_acceptance()
    output = {"python": {"version": "3.12.1"}, "genie": {"version": "0.1.0-beta.2"}}
    monkeypatch.setattr(acceptance.subprocess, "run", lambda *args, **kwargs: SimpleNamespace(
        returncode=0, stdout=json.dumps(output), stderr=""))

    report = acceptance._doctor("genie", tmp_path)

    assert report["version"] == "0.1.0-beta.2"


def test_doctor_uses_a_real_terminal_in_headless_shells(tmp_path, monkeypatch):
    acceptance = _load_acceptance()
    monkeypatch.setenv("TERM", "dumb")

    def run(*args, **kwargs):
        assert kwargs["env"]["TERM"] == "xterm-256color"
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps({"version": "0.1.0-beta.2", "overallStatus": "ok"}),
            stderr="")

    monkeypatch.setattr(acceptance.subprocess, "run", run)

    assert acceptance._doctor("genie", tmp_path)["version"] == "0.1.0-beta.2"


def test_doctor_reports_the_actual_failed_check(tmp_path, monkeypatch):
    acceptance = _load_acceptance()
    output = {
        "version": "0.1.0-beta.2",
        "checks": {"config.load": {"status": "fail", "summary": "config is unreadable"}},
    }
    monkeypatch.setattr(acceptance.subprocess, "run", lambda *args, **kwargs: SimpleNamespace(
        returncode=1, stdout=json.dumps(output), stderr=""))

    with pytest.raises(RuntimeError, match="config.load: config is unreadable"):
        acceptance._doctor("genie", tmp_path)


def test_redaction_covers_bearer_and_json_token_values():
    acceptance = _load_acceptance()
    text = 'Authorization: Bearer secret-value\n{"access_token":"another-secret","ok":true}'

    redacted = acceptance.redact(text)

    assert "secret-value" not in redacted
    assert "another-secret" not in redacted
    assert redacted.count("[REDACTED]") == 2


def test_redaction_preserves_escaped_bearer_text_in_json():
    acceptance = _load_acceptance()
    event = json.dumps({"output": 'authorization.startswith("Bearer ")'})

    redacted = acceptance.redact(event)

    assert json.loads(redacted) == json.loads(event)


def test_execute_does_not_accept_a_stale_final_message(tmp_path, monkeypatch):
    acceptance = _load_acceptance()
    (tmp_path / "drift-only.jsonl").write_text('{"thread_id":"stale"}\n')
    (tmp_path / "drift-only.final.txt").write_text("stale success")

    class Process:
        returncode = 0

        def __init__(self, command, stdout, **kwargs):
            del command, kwargs
            stdout.write('{"type":"done"}\n')

        def communicate(self):
            return None, ""

    monkeypatch.setattr(acceptance.subprocess, "Popen", Process)

    with pytest.raises(RuntimeError, match="final-message evidence"):
        acceptance._execute(
            "drift-only",
            ["genie", "exec", "--output-last-message", str(tmp_path / "drift-only.final.txt")],
            tmp_path,
        )


def test_execute_redacts_the_durable_evidence_files(tmp_path, monkeypatch):
    acceptance = _load_acceptance()

    class Process:
        returncode = 0

        def __init__(self, command, stdout, **kwargs):
            del kwargs
            stdout.write('{"access_token":"jsonl-secret","thread_id":"thread-1"}\n')
            final = Path(command[command.index("--output-last-message") + 1])
            final.write_text("Authorization: Bearer final-secret")

        def communicate(self):
            return None, ""

    monkeypatch.setattr(acceptance.subprocess, "Popen", Process)
    acceptance._execute(
        "drift-only",
        ["genie", "exec", "--output-last-message", str(tmp_path / "drift-only.final.txt")],
        tmp_path,
    )

    jsonl = (tmp_path / "drift-only.jsonl").read_text()
    final = (tmp_path / "drift-only.final.txt").read_text()
    assert "jsonl-secret" not in jsonl
    assert "final-secret" not in final
    assert "[REDACTED]" in jsonl and "[REDACTED]" in final


def test_execute_capture_survives_agent_clearing_the_evidence_directory(tmp_path, monkeypatch):
    acceptance = _load_acceptance()

    class Process:
        returncode = 0

        def __init__(self, command, stdout, **kwargs):
            del kwargs
            for path in tmp_path.iterdir():
                path.unlink()
            stdout.write('{"thread_id":"thread-1"}\n')
            final = Path(command[command.index("--output-last-message") + 1])
            final.write_text("done")

        def communicate(self):
            return None, ""

    monkeypatch.setattr(acceptance.subprocess, "Popen", Process)

    record = acceptance._execute(
        "drift-only",
        ["genie", "exec", "--output-last-message", str(tmp_path / "drift-only.final.txt")],
        tmp_path,
    )

    assert Path(record["jsonl"]).read_text() == '{"thread_id":"thread-1"}\n'


def test_cold_prompts_cover_drift_contract_and_recorded_handoff():
    acceptance = _load_acceptance()
    prompts = acceptance._prompt_blocks(ROOT / "examples/genie-cli-prompts.md")

    assert "installed spec-drift-detector skill" in prompts[0]
    assert "drift-evidence.json" in prompts[0]
    assert "status canonical_specs_ready" in prompts[0]
    assert "review_required" in prompts[0]
    assert "document_manifest" in prompts[0]
    assert "canonical_specs" in prompts[0]
    assert "native_review_notebook" in prompts[0]
    assert "declared_relations" in prompts[0]
    assert "review_counts" in prompts[0]
    assert "native review" in prompts[0]
    assert "stop" in prompts[0]
    assert "installed contract-to-dbt skill" in prompts[1]
    assert "approved canonical Derived workbook" in prompts[1]
    assert "fixture sample SQL" in prompts[1]
    assert "dbt parse" in prompts[1]
    assert "contract-evidence.json" in prompts[1]
    assert "runner_result" in prompts[1]
    assert "runner_state" in prompts[1]
    assert "exact_relations" in prompts[1]
    assert "installed contract-to-dbt skill" in prompts[2]
    assert "dbt build" in prompts[2]
    assert "handoff-evidence.json" in prompts[2]
    assert "session_id" in prompts[2]
    assert "session_id set exactly to {session_id}" in prompts[2]
    assert "run_results" in prompts[2]
    assert "dbt_manifest" in prompts[2]
    assert "verdict_json" in prompts[2]
    assert "reviewed_manifest" in prompts[2]
    assert "exactly those relations" in prompts[2]
    assert "Do not copy or reuse a broader existing dbt project" in prompts[2]
    assert "proceed as supplied" in prompts[2]
    assert "explicitly authorised" in prompts[2]
    assert "Do not ask for confirmation" in prompts[2]
    assert "dotted form" in prompts[2]
    assert "JSON relation objects do not satisfy this" in prompts[2]
    assert "verification catalog `{verification_catalog}`" in prompts[2]
    assert "source schema prefix `{source_schema}`" in prompts[2]
    assert "Do not discover or substitute either value" in prompts[2]
    assert "string value of the top-level `verdict` field" in prompts[2]
    assert "--profile {databricks_profile}" in prompts[2]
    assert "--profile" not in prompts[0]
    assert "--profile" not in prompts[1]


def test_structured_records_validate_real_artifact_contents(tmp_path):
    acceptance = _load_acceptance()
    drift, _ = _drift_evidence(tmp_path)
    contract, _ = _contract_evidence(tmp_path)
    handoff, _ = _handoff_evidence(tmp_path)

    drift_relations = acceptance._validate_drift_record(drift, tmp_path)
    contract_relations = acceptance._validate_contract_record(contract, tmp_path)
    acceptance._validate_handoff_record(
        handoff, tmp_path, session_id="session-123", exact_relations=contract_relations)

    assert drift_relations == contract_relations == {
        ("main", "nucleus", "Dim_Campaign"),
        ("main", "marketing", "dim_campaign"),
    }


def test_handoff_record_accepts_declared_disposable_target_mapping(tmp_path):
    acceptance = _load_acceptance()
    record, evidence = _handoff_evidence(tmp_path)
    payload = json.loads(evidence.read_text())
    manifest_path = Path(payload["dbt_manifest"])
    manifest = json.loads(manifest_path.read_text())
    for node, relation in zip(
            (manifest["nodes"][f"model.demo.node_{index}"] for index in (1, 2)), RELATIONS):
        node["database"] = "demo_catalog"
        node["schema"] = f"tmp_verify__{relation['schema']}"
    manifest_path.write_text(json.dumps(manifest))
    verdict_path = Path(payload["verdict_json"])
    verdict = json.loads(verdict_path.read_text())
    verdict["target_isolation"] = "passed"
    verdict["target_mapping"] = [
        {
            "declared_catalog": relation["catalog"],
            "declared_schema": relation["schema"],
            "verification_catalog": "demo_catalog",
            "verification_schema": f"tmp_verify__{relation['schema']}",
        }
        for relation in RELATIONS
    ]
    verdict_path.write_text(json.dumps(verdict))

    acceptance._validate_handoff_record(
        record,
        tmp_path,
        session_id="session-123",
        exact_relations={(item["catalog"], item["schema"], item["table"]) for item in RELATIONS},
    )


@pytest.mark.parametrize("missing", ["accepted", "rejected", "deferred"])
def test_review_summary_requires_real_drift_statuses(tmp_path, missing):
    acceptance = _load_acceptance()
    summary = {"accepted": 1, "rejected": 0, "deferred": 0}
    summary.pop(missing)
    manifest = tmp_path / "reviewed.outputs.json"
    manifest.write_text(json.dumps({"review_summary": summary}))

    with pytest.raises(ValueError, match="invalid review_summary"):
        acceptance._review_summary(manifest)


@pytest.mark.parametrize("value", [True, 1.5, "1"])
def test_review_summary_rejects_non_integer_counts(tmp_path, value):
    acceptance = _load_acceptance()
    manifest = tmp_path / "reviewed.outputs.json"
    manifest.write_text(json.dumps({
        "review_summary": {"accepted": value, "rejected": 0, "deferred": 0}}))

    with pytest.raises(ValueError, match="invalid review_summary"):
        acceptance._review_summary(manifest)


def test_drift_record_accepts_zero_review_canonical_specs(tmp_path):
    acceptance = _load_acceptance()
    record, _ = _drift_evidence(tmp_path, review=False)

    assert acceptance._validate_drift_record(record, tmp_path) == {
        (item["catalog"], item["schema"], item["table"]) for item in RELATIONS}


@pytest.mark.parametrize(("defect", "message"), [
    ("outside", "outside isolated workdir"),
    ("stale", "missing or stale"),
    ("no_review", "needs unresolved review items"),
    ("workbook_relation", "target disagrees"),
])
def test_drift_record_rejects_unrelated_stale_or_malformed_evidence(tmp_path, defect, message):
    acceptance = _load_acceptance()
    record, evidence = _drift_evidence(tmp_path)
    payload = json.loads(evidence.read_text())
    if defect == "outside":
        outside = tmp_path.parent / "unrelated.xlsx"
        _canonical_spec(outside, RELATIONS[0])
        payload["canonical_specs"][0] = str(outside)
        evidence.write_text(json.dumps(payload))
    elif defect == "stale":
        os.utime(payload["canonical_specs"][0], ns=(1, 1))
        record["started_ns"] = 2
    elif defect == "no_review":
        manifest = Path(payload["document_manifest"])
        manifest_payload = json.loads(manifest.read_text())
        manifest_payload["review_items"] = []
        manifest.write_text(json.dumps(manifest_payload))
    else:
        _canonical_spec(Path(payload["canonical_specs"][0]), {
            "catalog": "main", "schema": "wrong", "table": "Wrong"})

    with pytest.raises(ValueError, match=message):
        acceptance._validate_drift_record(record, tmp_path)


@pytest.mark.parametrize(("defect", "message"), [
    ("failed_parse", "parse_returncode 0"),
    ("relation_mismatch", "relation sets disagree"),
    ("duplicate_model", "relation sets disagree"),
])
def test_contract_record_rejects_failed_parse_or_relation_mismatch(tmp_path, defect, message):
    acceptance = _load_acceptance()
    record, evidence = _contract_evidence(tmp_path)
    payload = json.loads(evidence.read_text())
    if defect == "failed_parse":
        runner = json.loads(Path(payload["runner_result"]).read_text())
        runner["parse_returncode"] = 1
        Path(payload["runner_result"]).write_text(json.dumps(runner))
    elif defect == "relation_mismatch":
        payload["exact_relations"] = [RELATIONS[0]]
        evidence.write_text(json.dumps(payload))
    else:
        _add_duplicate_model(payload["dbt_manifest"])

    with pytest.raises(ValueError, match=message):
        acceptance._validate_contract_record(record, tmp_path)


@pytest.mark.parametrize(("defect", "message"), [
    ("missing_model", "one successful result"),
    ("missing_test", "missing test result"),
    ("duplicate_model", "relations disagree"),
    ("unresolved_equivalent", "verdict disagrees"),
    ("sample_mismatch", "sample rows"),
    ("failed_test", "failed test"),
    ("wrong_session", "recorded session"),
    ("final_message", "final message"),
    ("verdict_token", "final message"),
])
def test_handoff_record_rejects_failed_or_unrelated_evidence(tmp_path, defect, message):
    acceptance = _load_acceptance()
    record, evidence = _handoff_evidence(tmp_path)
    payload = json.loads(evidence.read_text())
    if defect == "missing_model":
        Path(payload["run_results"]).write_text(json.dumps({"results": [
            {"unique_id": "model.demo.node_1", "status": "success"},
            {"unique_id": "test.demo.not_null_1", "status": "pass"},
            {"unique_id": "test.demo.not_null_2", "status": "pass"}]}))
    elif defect == "missing_test":
        results = json.loads(Path(payload["run_results"]).read_text())
        results["results"] = [result for result in results["results"]
                              if result["unique_id"] != "test.demo.not_null_2"]
        Path(payload["run_results"]).write_text(json.dumps(results))
    elif defect == "duplicate_model":
        _add_duplicate_model(payload["dbt_manifest"])
    elif defect == "unresolved_equivalent":
        reviewed = json.loads(Path(payload["reviewed_manifest"]).read_text())
        reviewed["review_summary"]["proposal"] = 1
        Path(payload["reviewed_manifest"]).write_text(json.dumps(reviewed))
        verdict = json.loads(Path(payload["verdict_json"]).read_text())
        verdict["review_summary"]["proposal"] = 1
        Path(payload["verdict_json"]).write_text(json.dumps(verdict))
        payload["review_counts"]["proposal"] = 1
        evidence.write_text(json.dumps(payload))
    elif defect == "sample_mismatch":
        verdict = json.loads(Path(payload["verdict_json"]).read_text())
        verdict["sample_rows_loaded"] = 3
        Path(payload["verdict_json"]).write_text(json.dumps(verdict))
    elif defect == "failed_test":
        results = json.loads(Path(payload["run_results"]).read_text())
        results["results"][-1]["status"] = "fail"
        Path(payload["run_results"]).write_text(json.dumps(results))
    elif defect == "wrong_session":
        payload["session_id"] = "other-session"
        evidence.write_text(json.dumps(payload))
    elif defect == "verdict_token":
        record["final_text"] = record["final_text"].replace("equivalent", "equivalent-ish")
    else:
        record["final_text"] = "equivalent main.nucleus.Dim_Campaign"

    with pytest.raises(ValueError, match=message):
        acceptance._validate_handoff_record(
            record, tmp_path, session_id="session-123",
            exact_relations={(item["catalog"], item["schema"], item["table"]) for item in RELATIONS})
