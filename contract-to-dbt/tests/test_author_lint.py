"""Pre-build authoring lint: catch the defects a live dbt build would, but offline and earlier, so
they feed a repair round instead of a warehouse round-trip. Covers the three failure modes the live
estate validation surfaced: naive casts to complex types, contract-column drift, and source-ref drift.
"""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

_L = Path(__file__).resolve().parent.parent / "verify-against-contract" / "scripts" / "author_lint.py"
_spec = importlib.util.spec_from_file_location("kf_lint", _L)
lint = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(lint)

_CONTRACT = {"schema": [{"name": "Email_event", "properties": [
    {"name": "EventId", "physicalType": "BIGINT"},
    {"name": "message_extras", "physicalType": "MAP<STRING,STRING>"},
]}]}


def _codes(sql):
    return {f["code"] for f in lint.lint_model(sql, _CONTRACT, "Email_event")}


def _manifest_pair(tmp_path, *, faithful):
    contract = {
        **_CONTRACT,
        "customProperties": [{"property": "x-relation", "value": {
            "catalog": "", "schema": "nucleus", "table": "Email_event"}}],
    }
    contract_path = tmp_path / "contract.yaml"
    contract_path.write_text(json.dumps(contract))
    contracts = tmp_path / "contract-manifest.json"
    contracts.write_text(json.dumps([{
        "node_id": "nucleus__Email_event", "contract": contract_path.name}]))
    sql = tmp_path / "nucleus__Email_event.sql"
    projection = ("cast(EventId as bigint) as EventId, "
                  "from_json(message_extras, 'map<string,string>') as message_extras"
                  if faithful else "cast(EventId as bigint) as EventId")
    sql.write_text(f"select {projection} from {{{{ source('raw', 'Email_event') }}}}")
    authored = tmp_path / "authored-manifest.json"
    authored.write_text(json.dumps({
        "authored_sql": {"nucleus__Email_event": sql.name}, "staging": {}}))
    return contracts, authored


def test_manifest_cli_writes_json_and_returns_zero_for_clean_models(tmp_path, capsys):
    contracts, authored = _manifest_pair(tmp_path, faithful=True)
    assert lint.main([str(contracts), str(authored)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report == {"models_checked": 1, "finding_count": 0, "findings": []}


def test_manifest_cli_returns_one_with_node_scoped_findings(tmp_path, capsys):
    contracts, authored = _manifest_pair(tmp_path, faithful=False)
    assert lint.main([str(contracts), str(authored)]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["findings"][0]["node_id"] == "nucleus__Email_event"
    assert {item["code"] for item in report["findings"]} >= {"missing-column"}


def test_bare_complex_output_requires_parser_or_reviewed_placeholder():
    contract = {"schema": [{"name": "events", "properties": [
        {"name": "attributes", "physicalType": "MAP<STRING,STRING>"}]}]}
    sql = "select attributes as attributes from {{ source('raw', 'events') }}"
    assert "untyped-complex" in {
        finding["code"] for finding in lint.lint_model(sql, contract, "events")}


def test_reviewed_complex_placeholder_is_allowed():
    contract = {"schema": [{"name": "events", "properties": [{
        "name": "attributes", "physicalType": "MAP<STRING,STRING>",
        "customProperties": [{"property": "x-needs-derivation", "value": "review deferred"}],
    }]}]}
    sql = "select cast(null as map<string,string>) as attributes"
    assert lint.lint_model(sql, contract, "events") == []


@pytest.mark.parametrize("which", ["contract", "authored"])
def test_manifest_cli_rejects_malformed_or_mismatched_manifests(tmp_path, which, capsys):
    contracts, authored = _manifest_pair(tmp_path, faithful=True)
    Path(contracts if which == "contract" else authored).write_text("{}")
    assert lint.main([str(contracts), str(authored)]) == 2
    assert "manifest" in capsys.readouterr().err.casefold()


def test_naive_cast_to_complex_type_is_flagged():
    sql = ("select cast(EventId as bigint) as EventId, "
           "cast(message_extras as map<string,string>) as message_extras "
           "from {{ source('raw','Email_event') }}")
    assert "complex-cast" in _codes(sql)


def test_complex_cast_through_nested_function_flagged():
    """The blind spot: cast wrapping a nested call, cast(coalesce(x,y) as array<string>)."""
    contract = {"schema": [{"name": "M", "properties": [{"name": "tags", "physicalType": "ARRAY<STRING>"}]}]}
    sql = "select cast(coalesce(a, b) as array<string>) as tags from {{ source('raw','M') }}"
    assert "complex-cast" in {f["code"] for f in lint.lint_model(sql, contract, "M")}


def test_from_json_for_complex_type_is_clean():
    sql = ("select cast(EventId as bigint) as EventId, "
           "from_json(message_extras, 'map<string,string>') as message_extras "
           "from {{ source('raw','Email_event') }}")
    codes = _codes(sql)
    assert "complex-cast" not in codes


def test_missing_contract_column_is_flagged():
    sql = "select cast(EventId as bigint) as EventId from {{ source('raw','Email_event') }}"
    findings = lint.lint_model(sql, _CONTRACT, "Email_event")
    assert any(f["code"] == "missing-column" and f.get("column") == "message_extras" for f in findings)


def test_source_ref_drift_is_flagged():
    sql = ("select cast(EventId as bigint) as EventId, "
           "from_json(message_extras,'map<string,string>') as message_extras "
           "from {{ source('raw','email_event') }}")  # lowercased, drifts from model name
    assert "source-ref" in _codes(sql)


def test_cast_type_mismatch_flagged():
    contract = {"schema": [{"name": "M", "properties": [{"name": "slot", "physicalType": "INT"}]}]}
    sql = "select cast(x as bigint) as slot from {{ source('raw','M') }}"
    finds = lint.lint_model(sql, contract, "M")
    assert any(f["code"] == "type-mismatch" and f.get("column") == "slot" for f in finds)


def test_cast_type_match_is_clean():
    contract = {"schema": [{"name": "M", "properties": [{"name": "slot", "physicalType": "INT"}]}]}
    sql = "select cast(x as int) as slot from {{ source('raw','M') }}"
    assert "type-mismatch" not in {f["code"] for f in lint.lint_model(sql, contract, "M")}


def test_natural_join_is_rejected_as_unproven_agent_scaffolding():
    contract = {"schema": [{"name": "M", "properties": [
        {"name": "id", "physicalType": "BIGINT"},
    ]}], "customProperties": [{"property": "x-external-sources", "value": [
        {"relation": "left", "source_name": "left"},
        {"relation": "right", "source_name": "right"},
    ]}]}
    sql = ("select cast(id as bigint) as id "
           "from {{ source('raw','left') }} natural full outer join "
           "{{ source('raw','right') }}")

    assert "natural-join" in {
        finding["code"] for finding in lint.lint_model(sql, contract, "M")}


def test_null_placeholder_is_rejected_when_contract_has_executable_source():
    contract = {"schema": [{"name": "M", "properties": [{
        "name": "id", "physicalType": "BIGINT",
        "customProperties": [{"property": "x-source-field", "value": "source_id"}],
    }]}]}

    findings = lint.lint_model("select cast(null as bigint) as id", contract, "M")

    assert any(finding["code"] == "null-placeholder" for finding in findings)


def test_explicit_null_transform_remains_allowed():
    contract = {"schema": [{"name": "M", "properties": [{
        "name": "retired", "physicalType": "STRING",
        "customProperties": [{"property": "x-transform", "value": "lit(None)"}],
    }]}]}

    assert lint.lint_model("select cast(null as string) as retired", contract, "M") == []


def test_type_mismatch_through_nested_function_cast():
    """The drift hides in computed columns: cast(func(...) as bigint) where the contract wants int."""
    contract = {"schema": [{"name": "M", "properties": [{"name": "slot", "physicalType": "INT"}]}]}
    sql = "select cast(date_format(x, 'yyyyMMdd') as bigint) as slot from {{ source('raw','M') }}"
    finds = lint.lint_model(sql, contract, "M")
    assert any(f["code"] == "type-mismatch" and f.get("column") == "slot" for f in finds)


def test_type_synonyms_are_not_mismatch():
    contract = {"schema": [{"name": "M", "properties": [{"name": "n", "physicalType": "INTEGER"}]}]}
    sql = "select cast(x as int) as n from {{ source('raw','M') }}"
    assert "type-mismatch" not in {f["code"] for f in lint.lint_model(sql, contract, "M")}


def test_faithful_model_is_clean():
    sql = ("select cast(EventId as bigint) as EventId, "
           "from_json(message_extras,'map<string,string>') as message_extras "
           "from {{ source('raw','Email_event') }}")
    assert lint.lint_model(sql, _CONTRACT, "Email_event") == []


def test_cte_helper_aliases_are_not_model_outputs():
    contract = {"schema": [{"name": "events", "properties": [
        {"name": "EventId", "physicalType": "BIGINT"},
    ]}], "customProperties": [{"property": "x-external-sources", "value": [
        {"relation": "events", "source_name": "events"}]}]}
    sql = ("with base as (select source_id as helper_id from {{ source('raw', 'events') }}) "
           "select cast(helper_id as bigint) as EventId from base")

    assert lint.lint_model(sql, contract, "events") == []


def test_declared_dependency_requires_its_ref_and_rejects_raw_source():
    contract = {"schema": [{"name": "served", "properties": [
        {"name": "id", "physicalType": "BIGINT"}]}], "customProperties": [
        {"property": "x-relation", "value": {
            "catalog": "main", "schema": "served", "table": "served"}},
        {"property": "x-dependencies", "value": ["nucleus.Dim_Campaign"]},
    ]}
    findings = lint.lint_model(
        "select cast(id as bigint) as id from {{ source('raw', 'served') }}", contract, "served")
    assert {finding["code"] for finding in findings} >= {"missing-ref", "undeclared-source"}


def test_declared_dependency_ref_is_clean():
    contract = {"schema": [{"name": "served", "properties": [
        {"name": "id", "physicalType": "BIGINT"}]}], "customProperties": [
        {"property": "x-dependencies", "value": ["nucleus.Dim_Campaign"]},
    ]}
    sql = "select cast(id as bigint) as id from {{ ref('nucleus__Dim_Campaign') }}"
    assert lint.lint_model(sql, contract, "served") == []


def test_mixed_dependency_and_declared_external_source_is_clean():
    contract = {"schema": [{"name": "aggregate", "properties": [
        {"name": "id", "physicalType": "BIGINT"}]}], "customProperties": [
        {"property": "x-dependencies", "value": ["nucleus.Dim_Campaign"]},
        {"property": "x-external-sources", "value": [
            {"relation": "nucleus.fact_campaign_event", "source_name": "nucleus_fact_campaign_event"}]},
    ]}
    sql = ("select cast(d.id as bigint) as id from {{ ref('nucleus__Dim_Campaign') }} d "
           "join {{ source('raw', 'nucleus_fact_campaign_event') }} e on d.id = e.id")
    assert lint.lint_model(sql, contract, "aggregate") == []


def test_known_scd2_macro_is_not_a_sql_parse_finding():
    contract = {"schema": [{"name": "orders", "properties": []}]}
    sql = "{{ scd2(source_ref=ref('eph_orders'), source_columns=[]) }}"

    assert lint.lint_model(sql, contract, "orders", check_columns=False) == []
