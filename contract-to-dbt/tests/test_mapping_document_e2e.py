from __future__ import annotations

import importlib.util
import hashlib
import json
from argparse import Namespace
from pathlib import Path

import openpyxl
import pytest


ROOT = Path(__file__).resolve().parent.parent
DRIFT_REPO = ROOT.parent / "spec-drift-detector-generic-mapping-document-e2e"
SCRIPT = ROOT / "scripts/run_mapping_document_e2e.py"
EXAMPLE_SCRIPT = ROOT / "examples/scripts/build_example.py"
pytestmark = pytest.mark.filterwarnings(
    "ignore:Data Validation extension is not supported and will be removed:UserWarning")

_example_spec = importlib.util.spec_from_file_location("mapping_example_builder", EXAMPLE_SCRIPT)
example_builder = importlib.util.module_from_spec(_example_spec)
_example_spec.loader.exec_module(example_builder)


def _load_runner():
    spec = importlib.util.spec_from_file_location("mapping_document_e2e", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _presented_workbook(path: Path, relation_suffix: str = "") -> Path:
    return example_builder.build_presented_workbook(path, relation_suffix)


def _lineage_base(workbook):
    base = workbook.active
    base.title = "Base Object to Table Mapping"
    base.append(["Base Object Schema", "Base Object File/Table Name", "Pre-Join Source Transformation",
                 "Join Type", "Join Condition", "Where Clause", "Post-Join Temporary Table Name"])
    return base


def _presented_lineage_workbook(path: Path) -> Path:
    workbook = openpyxl.Workbook()
    base = _lineage_base(workbook)
    base.append(["Temporary Table", "Campaign", "SELECT * FROM Campaign", None, None, "rn = 1", "Campaign"])
    base.append(["Presented table delivered by this design"])
    base.append(["Schema", "Table Name"])
    base.append(["nucleus", "Dim_Campaign"])
    base.append(["Views delivered by this design"])
    base.append(["Schema", "View Name"])
    base.append(["marketing_and_behaviour", "dim_campaign"])

    integrated = workbook.create_sheet("Integrated")
    integrated.append([])
    integrated.append([])
    integrated.append([
        "Base Object Schema Name (Optional)", "Base Object File/Table Name", "Base Object Field Name",
        "Integrated Table Name", "Integrated Field Name", "Integrated Data Type",
        "Integrated Key (PK or FK)", "Integrated Nullable", "Integrated PII",
        "Transformation Logic", "DQ Validation Rule(s)",
    ])
    for source_field, transform in (("CampaignId", "xxhash64(CampaignId)"),
                                    ("Campaign", "xxhash64(Campaign)")):
        integrated.append([
            "Temporary Table", "Campaign", source_field, "Dim_Campaign", "CampaignKey", "Bigint",
            "PK", "False", "False", transform, "F: Not Null",
        ])

    presented = workbook.create_sheet("Presented")
    presented.append([])
    presented.append([])
    presented.append([
        "Presented Field Name", "Presented Data Type", "Presented Key (PK or FK)",
        "Presented Nullable", "Presented PII", "Transformation Logic", "Presented Database Schema Name",
        "Presented Table Name", "View Layer Database Schema Name", "View Layer Field Name",
        "View Layer Data Type", "View Layer Nullable", "View Layer PII", "View Layer Table Name",
    ])
    presented.append([
        "CampaignKey", "", "", "", "", "", "nucleus", "Dim_Campaign",
        "marketing_and_behaviour", "CampaignKey", "", "", "", "dim_campaign",
    ])
    workbook.save(path)
    return path


def _derived_lineage_workbook(path: Path) -> Path:
    workbook = openpyxl.Workbook()
    base = _lineage_base(workbook)
    base.append(["Cleansed", "raw.Campaign", "SELECT * FROM raw.Campaign", None, None, "rn = 1", "Campaign"])
    base.append(["Nucleus", "History.Event", "SELECT * FROM History.Event", "FULL OUTER JOIN",
                 "Campaign.Id = historical.Id", "", "historical"])
    base.append(["Views delivered by this design"])
    base.append(["Delivered Database Schema Name", "Delivered Table Name", "Materialization"])
    base.append(["marketing_and_behaviour", "dim_campaign", "view"])

    derived = workbook.create_sheet("Derived View")
    derived.append(["Source Table", "Source Field", "Derived View Field Name", "Derived View Data Type",
                    "Derived View Nullable", "Transformation Logic"])
    derived.append(["raw.Campaign", "CampaignId", "CampaignKey", "BIGINT", "False", "--"])
    workbook.save(path)
    return path


def test_presented_lineage_crosses_canonical_and_contract_interfaces(tmp_path):
    import importlib.util
    import sys
    from yaml import safe_load

    drift_path = DRIFT_REPO / "drift_detector.py"
    sys.path.insert(0, str(DRIFT_REPO))
    spec = importlib.util.spec_from_file_location("drift_detector_lineage", drift_path)
    drift = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = drift
    spec.loader.exec_module(drift)
    source = _presented_lineage_workbook(tmp_path / "Nucleus Presented Mapping - marketing_and_behaviour.dim_campaign.xlsx")
    result = drift.run_mapping_document(
        str(source), str(DRIFT_REPO / "resources/current_campaign_template.xlsx"),
        out_dir=str(tmp_path / "run"))
    assert result["mapping_rows_parsed"] == result["mapping_rows_emitted"] == 3
    assert result["outputs"][0]["relation_logic"][0]["source_transform"] == "SELECT * FROM Campaign"
    assert result["outputs"][0]["relation_logic"][0]["where_clause"] == "rn = 1"

    # Import the contract parser directly so this test covers the canonical workbook boundary.
    parser_path = ROOT / "parse-mapping-spec/scripts/parse.py"
    parser_spec = importlib.util.spec_from_file_location("mapping_parser_lineage", parser_path)
    parser = importlib.util.module_from_spec(parser_spec)
    sys.modules[parser_spec.name] = parser
    parser_spec.loader.exec_module(parser)
    units = parser.parse_document_manifest(result["manifest"], str(tmp_path / "contracts"))

    intermediate = next(unit for unit in units if unit["relation"]["table"] == "Dim_Campaign")
    served = next(unit for unit in units if unit["relation"]["table"] == "dim_campaign")
    intermediate_contract = safe_load(Path(intermediate["contract"]).read_text())
    served_contract = safe_load(Path(served["contract"]).read_text())
    assert intermediate["relation_logic"][0]["temporary_name"] == "Campaign"
    assert served["relation_logic"][0]["source_table"] == "nucleus.Dim_Campaign"

    properties = intermediate_contract["schema"][0]["properties"]
    campaign_key = next(prop for prop in properties if prop["name"] == "CampaignKey")
    contributors = next(cp["value"] for cp in campaign_key["customProperties"]
                        if cp["property"] == "x-source-contributors")
    assert {(item["source_relation"], item["source_field"], item["transform"])
            for item in contributors} == {
        ("Temporary Table.Campaign", "CampaignId", "xxhash64(CampaignId)"),
        ("Temporary Table.Campaign", "Campaign", "xxhash64(Campaign)"),
    }
    assert not any(cp["property"] == "x-needs-derivation"
                   for prop in properties for cp in prop.get("customProperties", []))
    assert next(cp["value"] for cp in campaign_key["customProperties"]
                if cp["property"] == "x-dq") == "F: Not Null"

    served_property = next(prop for prop in served_contract["schema"][0]["properties"]
                           if prop["name"] == "CampaignKey")
    served_contributor = next(cp["value"] for cp in served_property["customProperties"]
                              if cp["property"] == "x-source-contributors")[0]
    assert served_contributor == {
        "source_relation": "nucleus.Dim_Campaign",
        "source_field": "CampaignId",
        "transform": "xxhash64(CampaignId)",
    }
    assert next(cp["value"] for cp in served_contract["customProperties"]
                if cp["property"] == "x-dependencies") == ["nucleus.Dim_Campaign"]
    intermediate_logic = next(cp["value"] for cp in intermediate_contract["customProperties"]
                              if cp["property"] == "x-relation-logic")
    assert intermediate_logic[0]["source_transform"] == "SELECT * FROM Campaign"
    assert "Relation logic:" in Path(intermediate["brief"]).read_text()


def test_derived_relation_logic_crosses_canonical_and_contract_interfaces(tmp_path):
    import importlib.util
    import sys
    from yaml import safe_load

    sys.path.insert(0, str(DRIFT_REPO))
    drift_path = DRIFT_REPO / "drift_detector.py"
    drift_spec = importlib.util.spec_from_file_location("drift_detector_derived_lineage", drift_path)
    drift = importlib.util.module_from_spec(drift_spec)
    sys.modules[drift_spec.name] = drift
    drift_spec.loader.exec_module(drift)
    source = _derived_lineage_workbook(tmp_path / "Nucleus Derived Mapping - marketing_and_behaviour.dim_campaign.xlsx")
    result = drift.run_mapping_document(
        str(source), str(DRIFT_REPO / "resources/current_campaign_template.xlsx"),
        out_dir=str(tmp_path / "run"))

    parser_path = ROOT / "parse-mapping-spec/scripts/parse.py"
    parser_spec = importlib.util.spec_from_file_location("mapping_parser_derived_lineage", parser_path)
    parser = importlib.util.module_from_spec(parser_spec)
    sys.modules[parser_spec.name] = parser
    parser_spec.loader.exec_module(parser)
    units = parser.parse_document_manifest(result["manifest"], str(tmp_path / "contracts"))
    unit = units[0]
    logic = unit["relation_logic"]
    assert logic[0]["source_transform"] == "SELECT * FROM raw.Campaign"
    assert logic[0]["temporary_name"] == "Campaign"
    assert logic[0]["where_clause"] == "rn = 1"
    assert logic[1]["join_type"] == "full"
    assert logic[1]["join_condition"] == "Campaign.Id = historical.Id"
    contract = safe_load(Path(unit["contract"]).read_text())
    assert next(cp["value"] for cp in contract["customProperties"]
                if cp["property"] == "x-relation-logic") == logic
    assert "SELECT * FROM raw.Campaign" in Path(unit["brief"]).read_text()


def _fake_dbt(path: Path) -> Path:
    path.write_text(
        "#!/usr/bin/env python3\n"
        "import json, pathlib, sys\n"
        "target = pathlib.Path('target'); target.mkdir(exist_ok=True)\n"
        "if sys.argv[1] == 'parse':\n"
        "    nodes = {'model.test.first': {}, 'model.test.second': {}}\n"
        "    (target / 'manifest.json').write_text(json.dumps({'nodes': nodes}))\n"
        "elif sys.argv[1] == 'build':\n"
        "    (target / 'run_results.json').write_text(json.dumps({'results': [\n"
        "        {'unique_id': 'model.test.first', 'status': 'success'},\n"
        "        {'unique_id': 'model.test.second', 'status': 'success'},\n"
        "        {'unique_id': 'test.test.not_null', 'status': 'pass'}]}))\n"
    )
    path.chmod(0o755)
    return path


def _authored_manifest(path: Path) -> Path:
    sql = path.parent / "authored"
    sql.mkdir(exist_ok=True)
    first = sql / "nucleus__Dim_Campaign.sql"
    first.write_text(
        "select cast(1 as bigint) as CampaignKey, cast('campaign' as string) as CampaignName "
        "from {{ source('raw', 'raw_Campaign') }}\n"
    )
    second = sql / "marketing_and_behaviour__dim_campaign.sql"
    second.write_text(
        "select CampaignKey as CampaignKey, CampaignName as CampaignName "
        "from {{ ref('nucleus__Dim_Campaign') }}\n"
    )
    path.write_text(json.dumps({
        "authored_sql": {
            "nucleus__Dim_Campaign": str(first),
            "marketing_and_behaviour__dim_campaign": str(second),
        },
        "staging": {},
    }))
    return path


def _options(tmp_path: Path, *, apply_decisions: bool, resume: str | None = None,
             authored: bool = True, stop_after_parse: bool = False) -> Namespace:
    tmp_path.mkdir(parents=True, exist_ok=True)
    input_path = tmp_path / "presented.xlsx"
    if not input_path.exists():
        _presented_workbook(input_path)
    return Namespace(
        input=input_path,
        drift_repo=DRIFT_REPO,
        contract_repo=ROOT,
        workdir=tmp_path / "run",
        resume=Path(resume) if resume else None,
        decisions=tmp_path / "run/decisions.json",
        apply_decisions=apply_decisions,
        proceed_as_supplied=False,
        residue_authored=None,
        project_dir=None,
        dbt=str(_fake_dbt(tmp_path / "dbt")),
        sample_rows=2,
        catalog="main",
        source_schema="contract_verify_tmp",
        stop_after_parse=stop_after_parse,
    )


def _agent_result(tmp_path: Path, state: dict, authored_manifest: Path | None = None) -> Path:
    work = json.loads(Path(state["workdir"], "authoring", "agent-work.json").read_text())
    authored_manifest = authored_manifest or _authored_manifest(tmp_path / "authored-manifest.json")
    authored = json.loads(authored_manifest.read_text())["authored_sql"]
    result_dir = tmp_path / "agent-result"
    result_dir.mkdir(parents=True, exist_ok=True)
    residue = {}
    for item in work["models"]:
        node_id = item["node_id"]
        source = Path(authored[node_id])
        target = result_dir / f"{node_id}.sql"
        target.write_text(source.read_text())
        residue[node_id] = target.name
    result = result_dir / "residue.json"
    result.write_text(json.dumps({
        "agent": {"fingerprint": work["fingerprint"], "status": "success"},
        "authored_sql": residue, "staging": {},
    }))
    return result


def _resume_with_agent(runner, tmp_path: Path, state: dict, *,
                       authored_manifest: Path | None = None,
                       project_dir: Path | None = None,
                       stop_after_parse: bool = False) -> dict:
    options = _options(
        tmp_path, apply_decisions=False, resume=state["workdir"], authored=False,
        stop_after_parse=stop_after_parse)
    options.residue_authored = _agent_result(tmp_path, state, authored_manifest)
    options.project_dir = project_dir
    return runner.run(options)


def _write_accept_decisions(result: dict) -> None:
    manifest = json.loads(Path(result["manifest"]).read_text())
    decisions = {item["id"]: {"verdict": "accept"} for item in manifest.get("review_items", [])}
    Path(result["decisions"]).write_text(json.dumps({
        "review_fingerprint": manifest["review_fingerprint"],
        "source_manifest_sha256": hashlib.sha256(Path(result["manifest"]).read_bytes()).hexdigest(),
        "decisions": decisions}))


def _drift_module():
    spec = importlib.util.spec_from_file_location("mapping_document_test_drift", DRIFT_REPO / "drift_detector.py")
    module = importlib.util.module_from_spec(spec)
    import sys
    sys.modules[spec.name] = module
    sys.path.insert(0, str(DRIFT_REPO))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(DRIFT_REPO))
    return module


def _mapping_manifest(tmp_path: Path, mapping: Path, *, reviewed: bool) -> Path:
    drift = _drift_module()
    relation = drift.document_relations(drift.parse_mapping_document(str(mapping)))[0]
    relation_name = ".".join(filter(None, drift.relation_identity(relation)))
    item = drift.ReviewItem(
        "runner-review", "HUMAN_REVIEW_REQUIRED", "medium", "deterministic", "all", "Presented",
        "", "", "", "review source", None, str(mapping), relation_name)
    run = drift.run_mapping_document(
        str(mapping), str(DRIFT_REPO / "resources/current_campaign_template.xlsx"),
        out_dir=str(tmp_path / "mapping-run"), review_items=[item])
    if not reviewed:
        return Path(run["manifest"])
    result = drift.apply_document_decisions(run["manifest"], {
        "review_fingerprint": run["review_fingerprint"], "decisions": {}})
    return Path(result["manifest"])


def _incomplete_directory_manifest(tmp_path: Path) -> Path:
    drift = _drift_module()
    inputs = tmp_path / "mapping-inputs"
    inputs.mkdir()
    _presented_workbook(inputs / "valid.xlsx")
    (inputs / "invalid.xlsx").write_bytes(b"not an xlsx")
    result = drift.run_mapping_directory(
        str(inputs), str(DRIFT_REPO / "resources/current_campaign_template.xlsx"),
        out_dir=str(tmp_path / "mapping-run"))
    return Path(result["manifest"])


def _proposed_and_reviewed_manifests(tmp_path: Path):
    drift = _drift_module()
    mapping = _presented_workbook(tmp_path / "revision.xlsx")
    relations = drift.document_relations(drift.parse_mapping_document(str(mapping)))
    relation = relations[0]
    relation_name = ".".join(filter(None, drift.relation_identity(relation)))
    item = drift.ReviewItem(
        "reviewed-type", "TYPE_MISMATCH", "medium", "deterministic", "all", "Presented",
        "CampaignKey", "bigint", "string", "", drift.Proposal(
            "CampaignKey", "string", "RETYPE", "bigint", spec_name="CampaignKey", spec_type="bigint"),
        str(mapping), relation_name)
    run = drift.run_mapping_document(
        str(mapping), str(DRIFT_REPO / "resources/current_campaign_template.xlsx"),
        out_dir=str(tmp_path / "revision-manifests"), review_items=[item])
    reviewed = drift.apply_document_decisions(run["manifest"], {
        "review_fingerprint": run["review_fingerprint"],
        "source_manifest_sha256": drift._sha256(run["manifest"]),
        "decisions": {item.id: {"verdict": "accept"}},
    })
    return Path(run["manifest"]), Path(reviewed["manifest"])


def _reviewed_authored_manifest(tmp_path: Path) -> Path:
    manifest = _authored_manifest(tmp_path / "reviewed-authored-manifest.json")
    payload = json.loads(manifest.read_text())
    first = Path(payload["authored_sql"]["nucleus__Dim_Campaign"])
    first.write_text(first.read_text().replace("bigint", "string"))
    return manifest


def _completed_manifest_run(tmp_path):
    runner = _load_runner()
    proposed, _ = _proposed_and_reviewed_manifests(tmp_path)
    project = tmp_path / "shared-dbt"
    options = _options(tmp_path / "initial", apply_decisions=False)
    options.input, options.project_dir, options.proceed_as_supplied = proposed, project, True
    pending = runner.run(options)
    result = _resume_with_agent(
        runner, tmp_path / "initial-agent", pending, project_dir=project)
    return runner, proposed, Path(result["authored_manifest"]), project


def test_reviewed_revision_updates_same_nodes_without_duplicate_models(tmp_path):
    runner = _load_runner()
    proposed, reviewed = _proposed_and_reviewed_manifests(tmp_path)
    project = tmp_path / "shared-dbt"
    first_options = _options(tmp_path / "first", apply_decisions=False)
    first_options.input = proposed
    first_options.project_dir = project
    first_options.proceed_as_supplied = True
    first_pending = runner.run(first_options)
    first = _resume_with_agent(
        runner, tmp_path / "first-agent", first_pending, project_dir=project)
    before = sorted(path.relative_to(project) for path in project.rglob("*.sql"))

    second_options = _options(tmp_path / "second", apply_decisions=False)
    second_options.input = reviewed
    second_options.project_dir = project
    second_pending = runner.run(second_options)
    second = _resume_with_agent(
        runner, tmp_path / "second-agent", second_pending,
        authored_manifest=_reviewed_authored_manifest(tmp_path), project_dir=project)
    after = sorted(path.relative_to(project) for path in project.rglob("*.sql"))

    assert second["project"] == first["project"]
    assert after == before
    assert len({path.stem.casefold() for path in after}) == len(after)
    delta = json.loads(Path(second["delta_report"]).read_text())
    assert delta["added_nodes"] == []
    assert delta["changed_contracts"] == ["nucleus__Dim_Campaign"]
    assert delta["changed_sql"] == ["nucleus__Dim_Campaign"]


def test_replaying_same_manifest_and_sql_reports_unchanged_nodes(tmp_path):
    runner, manifest, authored, project = _completed_manifest_run(tmp_path)
    options = _options(tmp_path / "repeat", apply_decisions=False)
    options.input, options.project_dir = manifest, project
    options.proceed_as_supplied = True
    repeated_pending = runner.run(options)
    repeated = _resume_with_agent(
        runner, tmp_path / "repeat-agent", repeated_pending,
        authored_manifest=_authored_manifest(tmp_path / "repeat-authored.json"),
        project_dir=project)
    delta = json.loads(Path(repeated["delta_report"]).read_text())
    assert delta["added_nodes"] == delta["changed_contracts"] == delta["changed_sql"] == []
    assert delta["unchanged_nodes"]


def test_verified_resume_rejects_changed_project_sql(tmp_path):
    runner, _manifest, _authored, project = _completed_manifest_run(tmp_path)
    model = next(project.rglob("*.sql"))
    model.write_text(model.read_text() + "\n-- changed after verification\n")

    with pytest.raises(ValueError, match="verified evidence changed"):
        runner.run(_options(
            tmp_path / "resume", apply_decisions=False,
            resume=str(tmp_path / "initial/run"), authored=False))


def test_verified_resume_rejects_added_project_file(tmp_path):
    runner, _manifest, _authored, project = _completed_manifest_run(tmp_path)
    (project / "models" / "injected.sql").write_text("select 1 as injected")

    with pytest.raises(ValueError, match="membership changed"):
        runner.run(_options(
            tmp_path / "resume", apply_decisions=False,
            resume=str(tmp_path / "initial/run"), authored=False))


def test_runner_accepts_proposed_manifest_and_proceeds_without_decisions(tmp_path):
    runner = _load_runner()
    mapping = _presented_workbook(tmp_path / "presented.xlsx")
    proposed = _mapping_manifest(tmp_path, mapping, reviewed=False)
    options = _options(tmp_path, apply_decisions=False)
    options.input = proposed
    options.proceed_as_supplied = True

    pending = runner.run(options)
    result = _resume_with_agent(runner, tmp_path / "proposed-agent", pending)

    assert result["selected_spec_state"] == "proposed"
    assert result["status"] == "review_required"
    assert result["dbt"]["parse_returncode"] == 0
    assert result["dbt"]["build_returncode"] == 0


def test_runner_sums_code_authoritative_output_review_counts():
    runner = _load_runner()

    assert runner._manifest_review_summary({"outputs": [
        {"review_summary": {"human_review_required": 7}},
        {"metadata_review_count": 5},
    ]}) == {"human_review_required": 12}


def test_runner_classifies_code_authoritative_manifest(tmp_path):
    runner = _load_runner()

    assert runner._manifest_state(
        tmp_path / "code-authoritative-specs.outputs.json", {"code_authoritative": True}
    ) == "code_authoritative"


def test_runner_does_not_pause_detector_handoff_for_approval(tmp_path):
    runner = _load_runner()
    manifest = _mapping_manifest(tmp_path, _presented_workbook(tmp_path / "input.xlsx"), reviewed=False)
    payload = json.loads(manifest.read_text())
    payload["code_authoritative"] = True
    manifest.write_text(json.dumps(payload))
    options = _options(tmp_path / "runner", apply_decisions=False, authored=False)
    options.input = manifest

    state = runner._initial_state(options)

    assert state["selected_spec_state"] == "code_authoritative"
    assert state["stage"] == "canonical_specs_ready"
    assert state["status"] == "canonical_specs_ready"


def test_runner_accepts_legacy_manifest_authority_flag(tmp_path):
    runner = _load_runner()

    assert runner._manifest_state(
        tmp_path / "code-authoritative-specs.outputs.json", {runner._LEGACY_AUTHORITY_FLAG: True}
    ) == "code_authoritative"


def test_runner_accepts_reviewed_manifest_without_reapplying_decisions(tmp_path):
    runner = _load_runner()
    reviewed = _mapping_manifest(tmp_path, _presented_workbook(tmp_path / "input.xlsx"), reviewed=True)
    options = _options(tmp_path, apply_decisions=False)
    options.input = reviewed

    pending = runner.run(options)
    result = _resume_with_agent(runner, tmp_path / "reviewed-agent", pending)

    assert result["selected_spec_state"] == "reviewed"
    assert result["manifest"] == str(reviewed.resolve())
    assert result["stage"] == "verified"


def test_runner_directory_input_uses_normalize_only_and_keeps_every_output(tmp_path, monkeypatch):
    runner = _load_runner()
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    _presented_workbook(inputs / "first.xlsx", relation_suffix="first")
    _presented_workbook(inputs / "second.xlsx", relation_suffix="second")
    options = _options(tmp_path, apply_decisions=False, authored=False)
    options.input = inputs
    options.proceed_as_supplied = True
    commands = []
    real_run = runner._run
    monkeypatch.setattr(runner, "_run", lambda command, **kwargs:
                        commands.append(command) or real_run(command, **kwargs))

    result = runner.run(options)

    drift_command = next(command for command in commands if "drift_detector.py" in command[1])
    assert "--normalize-only" in drift_command
    assert len(result["canonical_specs"]) == 4


def test_incomplete_directory_manifest_records_selected_outputs_and_failures(tmp_path):
    runner = _load_runner()
    manifest = _incomplete_directory_manifest(tmp_path)
    options = _options(tmp_path, apply_decisions=False, authored=False)
    options.input, options.proceed_as_supplied = manifest, True
    result = runner.run(options)
    assert result["selected_outputs"] == json.loads(manifest.read_text())["outputs"]
    assert result["omitted_failures"] == json.loads(manifest.read_text())["failures"]
    assert result["status"] == "authoring_required"
    assert Path(result["authoring"]["generation_plan"]).is_file()
    assert Path(result["authoring"]["agent_work"]).is_file()


def test_runner_stops_for_review_then_resumes_into_contract_flow(tmp_path):
    runner = _load_runner()
    options = _options(tmp_path, apply_decisions=False)
    options.input = _mapping_manifest(tmp_path, options.input, reviewed=False)
    first = runner.run(options)

    assert first["status"] == "review_required"
    assert len(first["canonical_specs"]) == 2
    assert first["stage"] == "review_required"

    _write_accept_decisions(first)
    pending = runner.run(_options(tmp_path, apply_decisions=True, resume=first["workdir"]))
    second = _resume_with_agent(runner, tmp_path / "decision-agent", pending)

    assert second["status"] in {"equivalent", "review_required"}
    assert second["dbt"]["parse_returncode"] == 0
    assert second["dbt"]["build_returncode"] == 0
    assert second["stage"] == "verified"
    assert Path(second["samples"]["sql"]).read_text().count("INSERT INTO") == 1
    prebuild = json.loads(Path(second["prebuild_result"]).read_text())
    assert prebuild == {
        "stage": "dbt_ready",
        "parse_returncode": 0,
        "contract_manifest": second["contract_manifest"],
        "dbt_manifest": second["dbt"]["manifest"],
        "sample_sql": second["samples"]["sql"],
    }
    assert [entry["stage"] for entry in second["history"]] == [
        "canonical_specs_ready", "review_required", "contracts_ready", "dbt_ready", "verified"]


def test_cli_resume_uses_the_recorded_workdir_without_repeating_input(tmp_path):
    runner = _load_runner()

    options = runner._arguments([
        "--resume", str(tmp_path / "run"),
        "--drift-repo", str(DRIFT_REPO),
        "--contract-repo", str(ROOT),
        "--apply-decisions",
    ])

    assert options.input is None
    assert options.workdir == tmp_path / "run"
    assert options.decisions == tmp_path / "run/decisions.json"


def test_runner_resumes_from_contracts_ready_after_external_authoring(tmp_path):
    runner = _load_runner()
    options = _options(tmp_path, apply_decisions=False, authored=False)
    options.input = _mapping_manifest(tmp_path, options.input, reviewed=False)
    first = runner.run(options)
    _write_accept_decisions(first)

    contracts = runner.run(_options(
        tmp_path, apply_decisions=True, resume=first["workdir"], authored=False))
    assert contracts["stage"] == "contracts_ready"

    verified = _resume_with_agent(runner, tmp_path / "resume-agent", contracts)

    assert verified["stage"] == "verified"
    assert [entry["stage"] for entry in verified["history"]] == [
        "canonical_specs_ready", "review_required", "contracts_ready", "dbt_ready", "verified"]


def test_runner_records_agent_insufficient_information(tmp_path):
    runner = _load_runner()
    options = _options(tmp_path, apply_decisions=False, authored=False)
    options.input = _mapping_manifest(tmp_path, options.input, reviewed=True)
    pending = runner.run(options)
    work = json.loads(Path(pending["authoring"]["agent_work"]).read_text())
    residue = tmp_path / "insufficient.json"
    residue.write_text(json.dumps({
        "agent": {"fingerprint": work["fingerprint"],
                  "status": "insufficient_information"},
        "missing_facts": ["CampaignKey derivation"],
        "authored_sql": {}, "staging": {},
    }))
    resumed = _options(tmp_path, apply_decisions=False, resume=pending["workdir"], authored=False)
    resumed.residue_authored = residue

    result = runner.run(resumed)

    assert result["status"] == "insufficient_information"
    assert result["missing_facts"] == ["CampaignKey derivation"]


def test_runner_refuses_residue_inside_regenerated_authoring_directory(tmp_path):
    runner = _load_runner()
    options = _options(tmp_path, apply_decisions=False, authored=False)
    options.input = _mapping_manifest(tmp_path, options.input, reviewed=True)
    pending = runner.run(options)
    residue = Path(pending["workdir"], "authoring", "residue.json")
    residue.write_text("{}")
    resumed = _options(tmp_path, apply_decisions=False, resume=pending["workdir"], authored=False)
    resumed.residue_authored = residue

    with pytest.raises(ValueError, match="outside the generated authoring directory"):
        runner.run(resumed)


def test_runner_can_stop_after_parse_with_deterministic_prebuild_state(tmp_path):
    runner = _load_runner()
    options = _options(tmp_path, apply_decisions=False)
    options.input = _mapping_manifest(tmp_path, options.input, reviewed=False)
    first = runner.run(options)
    _write_accept_decisions(first)

    pending = runner.run(_options(
        tmp_path, apply_decisions=True, resume=first["workdir"], stop_after_parse=True))
    result = _resume_with_agent(
        runner, tmp_path / "parse-agent", pending, stop_after_parse=True)

    assert result["stage"] == "dbt_ready"
    assert result["status"] == "dbt_ready"
    assert result["status"] == "dbt_ready"
    assert result["dbt"]["parse_returncode"] == 0
    assert Path(result["prebuild_result"]).is_file()
    assert not Path(result["workdir"], "dbt-build.json").exists()
