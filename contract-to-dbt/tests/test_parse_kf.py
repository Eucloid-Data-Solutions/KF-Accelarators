"""Parity tests for the KF spreadsheet parser: Bronze (.ods) + Cleansed (.xlsx) revisions.

Fixtures are built synthetically at test time (no committed binaries, no real KF data). Both grids
carry a floating preamble above the label row to exercise label-anchoring.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import warnings
from pathlib import Path

import pandas as pd
import pytest
import yaml

_PARSE = Path(__file__).resolve().parent.parent / "parse-mapping-spec" / "scripts" / "parse.py"
_spec = importlib.util.spec_from_file_location("kf_parse", _PARSE)
parse = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(parse)


_BRONZE_ATTR_HEADER = ["Bronze Field Name", "Bronze Data Type", "Source Field Name",
                       "BronzeTransformation Logic", "BronzeNullable(TRUE/FALSE)",
                       "Source Key", "Change Data Capture"]


def _write_ods(path: Path, header: list, attrs: list) -> None:
    """Write a Header + Attributes .ods (the bronze template shape) from row lists."""
    with pd.ExcelWriter(path, engine="odf") as xw:
        pd.DataFrame(header).to_excel(xw, sheet_name="Header", header=False, index=False)
        pd.DataFrame(attrs).to_excel(xw, sheet_name="Attributes", header=False, index=False)


def _write_cleansed(path: Path, hdr: list, attrs: list) -> None:
    """Write the two 'Source to Cleansed - *' sheets (.xlsx) from row lists."""
    with pd.ExcelWriter(path, engine="openpyxl") as xw:
        pd.DataFrame(hdr).to_excel(xw, sheet_name="Source to Cleansed - Header",
                                   header=False, index=False)
        pd.DataFrame(attrs).to_excel(xw, sheet_name="Source to Cleansed - Attributes",
                                     header=False, index=False)


def _official_layer_workbook(path: Path, kind: str, *, table: str = "campaign") -> Path:
    config = {
        "bronze": ("Source", "Bronze"),
        "silver": ("Bronze", "Silver"),
        "gold": ("Silver", "Gold"),
    }
    source, target = config[kind]
    if kind == "bronze":
        source_columns = ["Source File/Table Name", "Source Field Name", "Source Data Type",
                          "Field Description", "Source Nullable (TRUE/FALSE)",
                          "Source PII (Non Personal / Level 1 / Level 2 / Level 3 / Level 4)"]
        source_values = ["raw.campaign", "id", "string", "Source identifier", "FALSE", "Non Personal"]
    else:
        source_columns = [f"{source} Database Catalog Name", f"{source} Database Schema Name",
                          f"{source} Table Name", f"{source} Field Name", f"{source} Data Type"]
        source_values = ["main", source.casefold(), "campaign", "id", "string"]
    transform = f"{target} Transformation Logic" if kind != "gold" else "Transformation Logic"
    target_key = "Change Data Capture" if kind == "bronze" else f"{target} Key (CPK or PK or FK)"
    attrs_header = [
        *source_columns, f"{target} Field Name", f"{target} Field Description (to be loaded into DBT and UC)",
        transform, f"{target} Data Type", target_key, f"{target} Nullable (TRUE/FALSE)",
        f"{target} PII (Non Personal / Level 1 / Level 2 / Level 3)",
        "Column Level UC Tags (in a comma separated list)", "DQ Validation Rule(s)",
        "Advanced Business Rules to be built in Anomalo", "Comments",
    ]
    attrs_row = [*source_values, "CampaignId", "Campaign identifier", "cast(id as string)",
                 "string", "PK", "FALSE", "TBD_NEEDS_REVIEW", "classification=identifier",
                 "F: Not Null", "detect unexpected cardinality", "Needs PII review"]
    header = [
        [f"{target} Layer Description", "Campaign output"],
        [f"{target} Database Catalog Name", f"{target} Database Schema Name", f"{target} Table Name"],
        ["main", target.casefold(), table],
    ]
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        pd.DataFrame([["Version #", "Framework"], ["1", "dbt"]]).to_excel(
            writer, sheet_name="Version History", header=False, index=False)
        pd.DataFrame(header).to_excel(writer, sheet_name="Header", header=False, index=False)
        pd.DataFrame([attrs_header, attrs_row]).to_excel(
            writer, sheet_name="Attributes", header=False, index=False)
    return path


def _open_official_layer(path: Path, *, table: str = "campaign"):
    import openpyxl

    workbook = _official_layer_workbook(path, "gold", table=table)
    book = openpyxl.load_workbook(workbook)
    attrs = book["Attributes"]
    headings = {cell.value: cell.column for cell in attrs[1]}
    return workbook, book, attrs, headings


def _layer_manifest(path: Path, workbook: Path, *, schema_version=1, relation=None, **output):
    record = {
        "spec": workbook.name, "sha256": hashlib.sha256(workbook.read_bytes()).hexdigest(),
        "template_kind": "gold", "target_layer": "Gold",
        "relation": relation or {"catalog": "main", "schema": "gold", "table": "campaign"},
        "dependencies": [], "external_sources": [], "relation_logic": [],
        **output,
    }
    path.write_text(json.dumps({"schema_version": schema_version, "outputs": [record]}))
    return path


def _build_bronze(path: Path) -> None:
    header = [
        ["Kingfisher Bronze Mapping (SYNTHETIC)", "", ""],
        ["", "", ""],
        ["Bronze Database Catalog Name", "Bronze Database Schema Name", "Bronze Table Name"],
        ["bronze_demo", "sales", "orders_v1"],
    ]
    rows = [
        ["order_id", "bigint", "id", "", "FALSE", "PK", "Key"],
        ["order_ts", "timestamp", "ts", "timestamp_millis(EventDateTime)", "FALSE", "", "Key"],
        ["amount", "double", "amt", "", "TRUE", "", "Compare"],
        ["status", "string", "st", "empty string -> NULL", "TRUE", "", "Compare"],
        ["Meta_RecordCPKHash", "bigint", "", "xxhash64 of Key columns", "FALSE", "", ""],
        ["Meta_IsCurrent", "boolean", "", "", "FALSE", "", ""],
    ]
    # leading preamble rows exercise the parser's label-anchoring
    _write_ods(path, header, [["preamble"], [""], _BRONZE_ATTR_HEADER, *rows])


def _build_cleansed(path: Path) -> None:
    hdr = [["Kingfisher Cleansed Mapping (SYNTHETIC)", ""], ["", ""]]
    # Wrapped multi-line headers exercise whitespace-normalised label matching.
    attr_header = ["Cleansed Field Name", "Cleansed Data Type", "Source Field Name",
                   "Source File/Table Name", "Transformation Logic",
                   "Cleansed\nNullable\n(TRUE/FALSE)", "Source Key", "DQ Validation Rule(s)"]
    rows = [
        ["customer_key", "bigint", "cust_id", "src_customers", "", "FALSE", "PK", "not null"],
        ["email", "string", "email_addr", "src_customers", "lower(trim(x))", "TRUE", "", "valid email"],
    ]
    attrs = [["preamble", "", "", "", "", "", "", ""], attr_header, *rows]
    _write_cleansed(path, hdr, attrs)


def _table(contract: dict) -> dict:
    return contract["schema"][0]


def _mat(contract: dict) -> dict:
    for cp in contract["customProperties"]:
        if cp["property"] == "x-materialization":
            return cp["value"]
    raise AssertionError("no x-materialization")


def _contract_cp(contract: dict, name: str):
    for cp in contract["customProperties"]:
        if cp["property"] == name:
            return cp["value"]
    raise AssertionError(f"missing {name}")


def _prop(contract: dict, name: str, custom_property: str):
    prop = next(prop for prop in _table(contract)["properties"] if prop["name"] == name)
    return next(cp["value"] for cp in prop.get("customProperties", [])
                if cp["property"] == custom_property)


_CANONICAL_ATTR_HEADER = [
    "Source Field Order", "Source File/Table Name", "Source Field Name", "Field Description",
    "Example Values", "Source Data Type", "Source Length", "Source Precision",
    "Source Key (PK or FK)", "Source Nullable (TRUE/FALSE)", "Source PII (TRUE/FALSE/ LIMITED)",
    "Version", "Field Order", "Cleansed Field Name", "Cleansed Data Type", "Cleansed Length",
    "Cleansed Precision", "Cleansed Nullable (TRUE/FALSE)", "Cleansed PII (TRUE/FALSE/ LIMITED)",
    "Transformation Logic", "Default Value", "DQ Validation Rule(s)", "Comments",
]


def _canonical_workbook(path: Path, *, catalog: str = "main",
                        schema: str = "marketing_and_behaviour", table: str = "dim_campaign",
                        source_table: str = "nucleus.Dim_Campaign", data_type: str = "string",
                        review: str = "") -> Path:
    header = [["Cleansed Database Catalog Name", "Cleansed Database Schema Name", "Cleansed Table Name"],
              [catalog, schema, table]]
    rows = [
        [1, source_table, "CampaignKey", "", "", data_type, "", "", "PK", "FALSE", "FALSE", "",
         1, "CampaignKey", data_type, "", "", "FALSE", "FALSE", "cast(CampaignKey as string)", "", "", review],
        [2, "nucleus.Dim_Canvas", "CanvasKey", "", "", data_type, "", "", "", "TRUE", "FALSE", "",
         2, "campaignkey", data_type, "", "", "FALSE", "FALSE", "cast(CanvasKey as string)", "", "", ""],
    ]
    _write_cleansed(path, header, [["preamble"], _CANONICAL_ATTR_HEADER, *rows])
    return path


_RELATION_LOGIC_KEYS = {
    "join_condition", "join_type", "source_schema", "source_table",
    "source_transform", "temporary_name", "where_clause", "provenance",
}
_VALID_RELATION_LOGIC = {
    "join_condition": "a.id = b.id", "join_type": "full", "source_schema": "Nucleus",
    "source_table": "History.Event", "source_transform": "SELECT * FROM History.Event",
    "temporary_name": "historical", "where_clause": "",
    "provenance": [{"sheet": "Base Object to Table Mapping", "row": 2, "column": "B"}],
}


def _append_relation_logic(path: Path, *payloads: list[dict]) -> Path:
    import openpyxl

    book = openpyxl.load_workbook(path)
    attrs = book["Source to Cleansed - Attributes"]
    for payload in payloads:
        row = [""] * len(_CANONICAL_ATTR_HEADER)
        row[1] = "__RELATION_LOGIC__"
        row[19] = "RELATION LOGIC: " + json.dumps(payload)
        attrs.append(row)
    book.save(path)
    return path


_RELATION_WARNING = "HUMAN REVIEW REQUIRED: missing target schema for Cleansed relation event"
_COLUMN_WARNING = "HUMAN REVIEW REQUIRED: confirm nullable with owner"


def _writer_shaped_warning_workbook(path: Path, reviews: list[str]) -> Path:
    header = [["Cleansed Database Catalog Name", "Cleansed Database Schema Name", "Cleansed Table Name"],
              ["main", "", "event"]]
    rows = []
    for index in range(45):
        rows.append([
            index + 1, "event", f"source_{index}", "", "", "string", "", "", "", "TRUE",
            "FALSE", "", index + 1, f"Field{index}", "string", "", "", "TRUE", "FALSE", "",
            "", "", reviews[index],
        ])
    _write_cleansed(path, header, [["preamble"], _CANONICAL_ATTR_HEADER, *rows])
    return path


def _parse_writer_warning_manifest(tmp_path: Path, *, reviews: list[str] | None = None,
                                   manifest_warnings: list[str] | None = None,
                                   review_summary: dict | None = None) -> dict:
    if reviews is None:
        reviews = [_RELATION_WARNING, *([""] * 44)]
    workbook = _writer_shaped_warning_workbook(tmp_path / "event.xlsx", reviews)
    output = {
        "spec": workbook.name,
        "relation": {"catalog": "main", "schema": "", "table": "event"},
        "dependencies": [],
        "warnings": [_RELATION_WARNING] if manifest_warnings is None else manifest_warnings,
    }
    if review_summary is not None:
        output["review_summary"] = review_summary
    manifest = _canonical_document_manifest(tmp_path, outputs=[output])
    unit = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))[0]
    return yaml.safe_load(Path(unit["contract"]).read_text())


def _output(tmp_path: Path, schema: str, table: str, *, dependencies: list[str],
            provenance: list[dict] | None = None, warnings: list[str] | None = None) -> dict:
    review = "HUMAN REVIEW REQUIRED: confirm union source" if dependencies else ""
    spec = _canonical_workbook(tmp_path / f"{schema}.{table}.xlsx", schema=schema, table=table,
                               source_table="nucleus.Dim_Campaign", review=review)
    return {
        "spec": spec.name,
        "relation": {"catalog": "main", "schema": schema, "table": table},
        "materialization": "view",
        "dependencies": dependencies,
        "review_summary": {"human_review_required": 1 if review else 0},
        "provenance": provenance or [],
        "warnings": warnings or [],
    }


def _canonical_document_manifest(tmp_path: Path, outputs: list[dict]) -> Path:
    manifest = tmp_path / "document.outputs.json"
    manifest.write_text(json.dumps({"schema_version": 1, "outputs": outputs}))
    return manifest


def _cleansed_workbook(path: Path, comments: list[str]) -> Path:
    hdr = [["Kingfisher Cleansed Mapping (SYNTHETIC)", ""]]
    attr_header = ["Cleansed Field Name", "Cleansed Data Type", "Source Field Name",
                   "Source File/Table Name", "Transformation Logic", "Cleansed Nullable",
                   "Source Key", "DQ Validation Rule(s)", "Comments"]
    rows = [
        ["created_at", "timestamp", "created_at", "Campaign", "", "TRUE", "", "", comments[0]],
        ["campaign_channel", "string", "campaign_channel", "Campaign", "", "TRUE", "", "", comments[1]],
    ]
    _write_cleansed(path, hdr, [attr_header, *rows])
    return path


def _review_workbook(path: Path, comments: list[str], note_only: str = "") -> Path:
    hdr = [["Kingfisher Cleansed Mapping (SYNTHETIC)", ""]]
    attr_header = ["Cleansed Field Name", "Cleansed Data Type", "Source Field Name",
                   "Source File/Table Name", "Transformation Logic", "Cleansed Nullable",
                   "Source Key", "DQ Validation Rule(s)", "Comments"]
    rows = [[f"field_{index}", "string", f"field_{index}", "Campaign", "", "TRUE", "", "", comment]
            for index, comment in enumerate(comments, start=1)]
    if note_only:
        rows.append(["", "", "", "Campaign", "", "", "", "", note_only])
    _write_cleansed(path, hdr, [attr_header, *rows])
    return path


def _review_value(prop: dict):
    return next(cp["value"] for cp in prop.get("customProperties", []) if cp["property"] == "x-review")


def test_cleansed_parser_preserves_pending_review_metadata(tmp_path):
    workbook = _cleansed_workbook(tmp_path / "review.xlsx", comments=[
        "PROPOSAL: RETYPE datetime to timestamp",
        "HUMAN REVIEW REQUIRED: add CampaignChannel",
    ])
    contract, brief = parse.parse_mapping(str(workbook))
    summary = _contract_cp(contract, "x-review-summary")
    assert summary == {"proposal": 1, "human_review_required": 1,
                       "accepted": 0, "rejected": 0, "deferred": 0}
    props = {prop["name"]: prop for prop in _table(contract)["properties"]}
    assert props["created_at"]["customProperties"][-1] == {
        "property": "x-review", "value": {"status": "proposal", "note": "RETYPE datetime to timestamp"}}
    assert "1 HUMAN REVIEW REQUIRED" in brief


def test_cleansed_parser_uses_last_marker_and_ignores_free_form_comments(tmp_path):
    workbook = _review_workbook(tmp_path / "review.xlsx", [
        "PROPOSAL: old type\nACCEPTED: use timestamp",
        "HUMAN REVIEW REQUIRED: add field\nREJECTED: no source",
        "HUMAN REVIEW REQUIRED: owner input\nDEFERRED: ask owner",
        "PROPOSAL: initial\nHUMAN REVIEW REQUIRED: final owner check",
        "owner note only",
    ])
    contract, brief = parse.parse_mapping(str(workbook))
    assert _contract_cp(contract, "x-review-summary") == {
        "proposal": 0, "human_review_required": 1, "accepted": 1, "rejected": 1, "deferred": 1}
    props = {prop["name"]: prop for prop in _table(contract)["properties"]}
    assert _review_value(props["field_1"]) == {"status": "accepted", "note": "use timestamp"}
    assert _review_value(props["field_2"]) == {"status": "rejected", "note": "no source"}
    assert _review_value(props["field_3"]) == {"status": "deferred", "note": "ask owner"}
    assert _review_value(props["field_4"]) == {"status": "human_review_required", "note": "final owner check"}
    assert all(cp["property"] != "x-review" for cp in props["field_5"].get("customProperties", []))
    assert "1 DEFERRED" in brief and "1 HUMAN REVIEW REQUIRED" in brief


def test_cleansed_parser_ignores_note_only_review_rows(tmp_path):
    workbook = _review_workbook(tmp_path / "review.xlsx", [""], note_only="REJECTED: remove old field")
    contract, _ = parse.parse_mapping(str(workbook))
    assert [prop["name"] for prop in _table(contract)["properties"]] == ["field_1"]
    assert _contract_cp(contract, "x-review-summary")["rejected"] == 1


@pytest.mark.parametrize(("prefix", "status"), [
    ("PROPOSAL", "proposal"),
    ("HUMAN REVIEW REQUIRED", "human_review_required"),
    ("ACCEPTED", "accepted"),
    ("REJECTED", "rejected"),
    ("DEFERRED", "deferred"),
])
def test_cleansed_parser_structures_json_review_payloads(tmp_path, prefix, status):
    payload = ('{"kind":"RETYPE","column":"field_1","current":"datetime",'
               '"proposed":"timestamp"}')
    workbook = _review_workbook(tmp_path / "review.xlsx", [f"{prefix}: {payload}"])
    contract, _ = parse.parse_mapping(str(workbook))
    prop = _table(contract)["properties"][0]
    assert _review_value(prop) == {
        "status": status,
        "kind": "RETYPE",
        "column": "field_1",
        "current": "datetime",
        "proposed": "timestamp",
        "note": payload,
    }


def test_cleansed_parser_keeps_malformed_json_review_as_plain_note(tmp_path):
    note = '{"kind":"RETYPE","column":'
    workbook = _review_workbook(tmp_path / "review.xlsx", [f"PROPOSAL: {note}"])
    contract, _ = parse.parse_mapping(str(workbook))
    assert _review_value(_table(contract)["properties"][0]) == {
        "status": "proposal", "note": note}


def test_cleansed_parser_exposes_note_only_review_items_without_schema_property(tmp_path):
    payload = ('{"kind":"ADD","column":"EventBrazeId","current":null,'
               '"proposed":{"type":"string","transform":"cast(event_id as string)"}}')
    workbook = _review_workbook(
        tmp_path / "review.xlsx", [""], note_only=f"HUMAN REVIEW REQUIRED: {payload}")
    contract, _ = parse.parse_mapping(str(workbook))
    assert [prop["name"] for prop in _table(contract)["properties"]] == ["field_1"]
    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 1
    assert _contract_cp(contract, "x-review-items") == [{
        "status": "human_review_required",
        "kind": "ADD",
        "column": "EventBrazeId",
        "current": None,
        "proposed": {"type": "string", "transform": "cast(event_id as string)"},
        "note": payload,
    }]


def test_plain_decision_retains_structured_pending_review_fields(tmp_path):
    payload = ('{"kind":"RETYPE","column":"field_1","current":"datetime",'
               '"proposed":"timestamp"}')
    workbook = _review_workbook(
        tmp_path / "review.xlsx", [f"PROPOSAL: {payload}\nACCEPTED: approved by owner"])
    contract, _ = parse.parse_mapping(str(workbook))
    review = _review_value(_table(contract)["properties"][0])
    assert review == {
        "status": "accepted",
        "kind": "RETYPE",
        "column": "field_1",
        "current": "datetime",
        "proposed": "timestamp",
        "note": "approved by owner",
    }
    assert _contract_cp(contract, "x-review-items") == [review]


def test_partial_decision_payload_overrides_only_supplied_review_fields(tmp_path):
    pending = ('{"kind":"RETYPE","column":"field_1","current":"datetime",'
               '"proposed":"timestamp"}')
    decision = '{"column":"renamed_field"}'
    workbook = _review_workbook(
        tmp_path / "review.xlsx", [f"PROPOSAL: {pending}\nACCEPTED: {decision}"])
    contract, _ = parse.parse_mapping(str(workbook))
    assert _review_value(_table(contract)["properties"][0]) == {
        "status": "accepted",
        "kind": "RETYPE",
        "column": "renamed_field",
        "current": "datetime",
        "proposed": "timestamp",
        "note": decision,
    }


def test_cleansed_parser_ignores_malformed_marker_like_comments(tmp_path):
    workbook = _review_workbook(tmp_path / "review.xlsx", ["PROPOSAL maybe", "HUMAN REVIEW NEEDED: x"])
    contract, _ = parse.parse_mapping(str(workbook))
    assert all(cp["property"] != "x-review-summary" for cp in contract["customProperties"])
    assert all(cp["property"] != "x-review"
               for prop in _table(contract)["properties"] for cp in prop.get("customProperties", []))


def test_bronze_scd2_target_and_keys(tmp_path):
    f = tmp_path / "b.ods"
    _build_bronze(f)
    contract, brief = parse.parse_mapping(str(f))
    assert _table(contract)["name"] == "bronze_demo.sales.orders_v1"
    mat = _mat(contract)
    assert mat["mode"] == "scd2"
    assert mat["keys"] == ["order_id", "order_ts"]


def test_bronze_md5_hash_column_is_string(tmp_path):
    f = tmp_path / "b.ods"
    _build_bronze(f)
    contract, _ = parse.parse_mapping(str(f))
    props = {p["name"]: p for p in _table(contract)["properties"]}
    assert props["Meta_RecordCPKHash"]["physicalType"] == "STRING"


def test_bronze_brief_uses_kf_macros_not_xxhash(tmp_path):
    f = tmp_path / "b.ods"
    _build_bronze(f)
    _, brief = parse.parse_mapping(str(f))
    assert "generate_scd2_and_meta_fields" in brief
    assert "xxhash64" not in brief


def test_bronze_natural_key_not_marked_unique(tmp_path):
    """SCD2 keeps many history rows per business key, so the natural/PK key must NOT be unique (a
    unique test would fail once history exists). The CPK is still captured via the CDC Key columns."""
    f = tmp_path / "b.ods"
    _build_bronze(f)
    contract, _ = parse.parse_mapping(str(f))
    props = {p["name"]: p for p in _table(contract)["properties"]}
    assert "unique" not in props["order_id"]
    assert "primaryKey" not in props["order_id"]
    assert props["order_id"].get("required") is True  # still not_null
    assert _mat(contract)["keys"] == ["order_id", "order_ts"]  # CPK still captured


def _build_bronze_full(path: Path) -> None:
    """A fuller bronze mapping: header carries the banner catalog + data provider key, and the grid
    declares the Meta_ScdId surrogate."""
    header = [
        ["Kingfisher Bronze Mapping (SYNTHETIC)", "", ""],
        ["Banner Catalog", "sainsburys", ""],
        ["Data Provider Key", "orders_provider", ""],
        ["Bronze Database Catalog Name", "Bronze Database Schema Name", "Bronze Table Name"],
        ["bronze_demo", "sales", "orders_v1"],
    ]
    rows = [
        ["order_id", "bigint", "id", "", "FALSE", "PK", "Key"],
        ["amount", "double", "amt", "", "TRUE", "", "Compare"],
        ["Meta_ScdId", "string", "", "", "TRUE", "", ""],
        ["Meta_IsCurrent", "boolean", "", "", "FALSE", "", ""],
    ]
    _write_ods(path, header, [_BRONZE_ATTR_HEADER, *rows])


def test_bronze_scd_id_is_unique_and_merge_key(tmp_path):
    f = tmp_path / "bf.ods"
    _build_bronze_full(f)
    contract, _ = parse.parse_mapping(str(f))
    props = {p["name"]: p for p in _table(contract)["properties"]}
    assert props["Meta_ScdId"].get("unique") is True
    assert _mat(contract).get("scd_id") == "Meta_ScdId"


def test_bronze_banner_and_provider_extracted_to_materialization(tmp_path):
    f = tmp_path / "bf.ods"
    _build_bronze_full(f)
    contract, brief = parse.parse_mapping(str(f))
    mat = _mat(contract)
    assert mat.get("banner_catalog") == "sainsburys"
    assert mat.get("data_provider_key") == "orders_provider"
    assert "sainsburys" in brief and "orders_provider" in brief


def test_bronze_meta_config_flagged_when_absent(tmp_path):
    """The minimal fixture has no banner/provider header - the brief must flag them for input, not
    silently default (the author would otherwise guess a wrong banner)."""
    f = tmp_path / "b.ods"
    _build_bronze(f)
    _, brief = parse.parse_mapping(str(f))
    assert "NEEDS KINGFISHER INPUT" in brief


def test_bronze_compare_columns_captured(tmp_path):
    f = tmp_path / "b.ods"
    _build_bronze(f)
    contract, _ = parse.parse_mapping(str(f))
    assert _mat(contract).get("compare") == ["amount", "status"]


def test_bronze_transform_embedded_on_column(tmp_path):
    f = tmp_path / "b.ods"
    _build_bronze(f)
    contract, _ = parse.parse_mapping(str(f))
    props = {p["name"]: p for p in _table(contract)["properties"]}
    assert props["order_ts"]["customProperties"] == [
        {"property": "x-transform", "value": "timestamp_millis(EventDateTime)"},
        {"property": "x-source-field", "value": "ts"},
    ]


def test_cleansed_batch_projection_with_dq(tmp_path):
    f = tmp_path / "c.xlsx"
    _build_cleansed(f)
    contract, brief = parse.parse_mapping(str(f))
    assert _table(contract)["name"] == "src_customers"
    assert _mat(contract)["mode"] == "batch"
    assert "valid email" in brief
    names = [p["name"] for p in _table(contract)["properties"]]
    assert names == ["customer_key", "email"]


def test_cleansed_single_primary_key_is_unique(tmp_path):
    f = tmp_path / "c.xlsx"
    _build_cleansed(f)
    contract, _ = parse.parse_mapping(str(f))
    key = _table(contract)["properties"][0]
    assert key["primaryKey"] is True
    assert key["unique"] is True


def test_cleansed_composite_primary_key_members_are_not_individually_unique(tmp_path):
    f = tmp_path / "composite.xlsx"
    header = ["Cleansed Field Name", "Cleansed Data Type", "Source Field Name",
              "Source File/Table Name", "Transformation Logic", "Cleansed Nullable",
              "Source Key", "DQ Validation Rule(s)"]
    rows = [
        ["campaign_id", "string", "campaign_id", "CampaignEvent", "", "FALSE", "PK", ""],
        ["event_id", "string", "event_id", "CampaignEvent", "", "FALSE", "PK", ""],
    ]
    _write_cleansed(f, [["header"]], [header, *rows])
    contract, _ = parse.parse_mapping(str(f))
    keys = _table(contract)["properties"]
    assert [key.get("primaryKey") for key in keys] == [True, True]
    assert all("unique" not in key for key in keys)


def _warnings(contract):
    return [cp["value"] for cp in contract["customProperties"] if cp["property"] == "x-warning"]


def test_filename_entity_mismatch_is_surfaced(tmp_path):
    """A Kingfisher data error: the Source File/Table Name cell disagrees with the workbook's own
    entity (Segment.xlsx whose cells say 'Canvas'). Parser can't fix the data but must surface it."""
    f = tmp_path / "Fivetran.braze.Segment.xlsx"
    hdr = [["Kingfisher Cleansed Mapping", ""]]
    attr_header = ["Cleansed Field Name", "Cleansed Data Type", "Source Field Name",
                   "Source File/Table Name", "Transformation Logic", "Cleansed Nullable",
                   "Source Key", "DQ Validation Rule(s)"]
    rows = [["id", "bigint", "id", "Canvas", "", "FALSE", "PK", "F: Not Null"]]
    _write_cleansed(f, hdr, [attr_header, *rows])
    contract, _ = parse.parse_mapping(str(f))
    warns = _warnings(contract)
    assert any("Segment" in w and "Canvas" in w for w in warns), warns


def _needs_derivation(contract):
    out = []
    for p in contract["schema"][0]["properties"]:
        if any(cp["property"] == "x-needs-derivation" for cp in p.get("customProperties", [])):
            out.append(p["name"])
    return out


def test_no_source_column_surfaced_as_needs_derivation(tmp_path):
    """A cleansed column with no Source Field Name can't be projected - it needs a derivation rule or
    customer input (e.g. KF's Meta_DataProviderKey 'ask Designer'). Surface it, don't drop it."""
    f = tmp_path / "Fivetran.braze.Widget.xlsx"
    hdr = [["hdr", ""]]
    ah = ["Cleansed Field Name", "Cleansed Data Type", "Source Field Name", "Source File/Table Name",
          "Transformation Logic", "Cleansed Nullable", "Source Key", "DQ Validation Rule(s)"]
    rows = [
        ["id", "bigint", "src_id", "Widget", "", "FALSE", "PK", ""],       # has source
        ["provider_key", "bigint", "", "Widget", "ask Designer", "TRUE", "", ""],  # NO source
    ]
    _write_cleansed(f, hdr, [ah, *rows])
    contract, brief = parse.parse_mapping(str(f))
    assert _needs_derivation(contract) == ["provider_key"]      # only the source-less column
    assert any("provider_key" in w for w in _warnings(contract))  # surfaced at model level
    assert "provider_key" in brief


def test_matching_filename_entity_has_only_compatibility_warning(tmp_path):
    f = tmp_path / "Fivetran.braze.Canvas.xlsx"
    hdr = [["hdr", ""]]
    attr_header = ["Cleansed Field Name", "Cleansed Data Type", "Source Field Name",
                   "Source File/Table Name", "Transformation Logic", "Cleansed Nullable",
                   "Source Key", "DQ Validation Rule(s)"]
    rows = [["id", "bigint", "id", "Canvas", "", "FALSE", "PK", ""]]
    _write_cleansed(f, hdr, [attr_header, *rows])
    contract, _ = parse.parse_mapping(str(f))
    assert _warnings(contract) == [
        "Canonical Header target is absent; using Source File/Table Name for compatibility."]


def test_blank_type_is_hard_error(tmp_path):
    """A named column with an empty type cell must fail loud, never silently become STRING."""
    f = tmp_path / "blank.ods"
    header = [["Bronze Database Catalog Name", "Bronze Database Schema Name", "Bronze Table Name"],
              ["c", "s", "t"]]
    _write_ods(f, header, [_BRONZE_ATTR_HEADER, ["amount", "", "amt", "", "TRUE", "", ""]])
    with pytest.raises(ValueError, match="type"):
        parse.parse_mapping(str(f))


def test_unknown_type_is_hard_error(tmp_path):
    f = tmp_path / "bad.ods"
    header = [["Bronze Database Catalog Name", "Bronze Database Schema Name", "Bronze Table Name"],
              ["c", "s", "t"]]
    _write_ods(f, header, [_BRONZE_ATTR_HEADER, ["x", "frobnicate", "sx", "", "TRUE", "", ""]])
    with pytest.raises(ValueError, match="unknown"):
        parse.parse_mapping(str(f))


def test_canonical_parser_uses_declared_target_not_source_table(tmp_path):
    workbook = _canonical_workbook(
        tmp_path / "spec.xlsx",
        catalog="main", schema="marketing_and_behaviour", table="dim_campaign",
        source_table="nucleus.Dim_Campaign",
    )
    contract, _ = parse.parse_mapping(str(workbook))
    assert _contract_cp(contract, "x-relation") == {
        "catalog": "main", "schema": "marketing_and_behaviour", "table": "dim_campaign"}
    assert _table(contract)["name"] == "dim_campaign"


def test_document_manifest_reads_every_transition_from_one_workbook(tmp_path):
    workbook = tmp_path / "campaign.xlsx"
    transitions = [
        ("Cleansed", "Presented", "nucleus", "Dim_Campaign", "Campaign", "CampaignId"),
        ("Presented", "View", "marketing_and_behaviour", "dim_campaign",
         "nucleus.Dim_Campaign", "DimCampaignKey"),
    ]
    with pd.ExcelWriter(workbook, engine="openpyxl") as writer:
        for source_layer, target_layer, schema, table, source_table, source_field in transitions:
            prefix = f"{source_layer}-{target_layer}"
            header = [[f"{target_layer} Database Catalog Name",
                       f"{target_layer} Database Schema Name", f"{target_layer} Table Name"],
                      ["", schema, table]]
            attr_header = [value.replace("Source", "__SOURCE__").replace("Cleansed", "__TARGET__")
                           .replace("__SOURCE__", source_layer).replace("__TARGET__", target_layer)
                           for value in _CANONICAL_ATTR_HEADER]
            row = [1, source_table, source_field, "", "", "string", "", "", "PK", "FALSE",
                   "FALSE", "", 1, "DimCampaignKey", "string", "", "", "FALSE", "FALSE",
                   source_field, "", "", ""]
            pd.DataFrame(header).to_excel(
                writer, sheet_name=f"{prefix} - Header", header=False, index=False)
            pd.DataFrame([attr_header, row]).to_excel(
                writer, sheet_name=f"{prefix} - Attributes", header=False, index=False)
    manifest = tmp_path / "final-specs.outputs.json"
    manifest.write_text(json.dumps({"schema_version": 1, "outputs": [
        {"spec": workbook.name, "relation": {"catalog": "", "schema": "nucleus",
                                                "table": "Dim_Campaign"},
         "header_sheet": "Cleansed-Presented - Header",
         "attributes_sheet": "Cleansed-Presented - Attributes",
         "source_layer": "Cleansed", "target_layer": "Presented"},
        {"spec": workbook.name, "relation": {"catalog": "", "schema": "marketing_and_behaviour",
                                                "table": "dim_campaign"},
         "header_sheet": "Presented-View - Header",
         "attributes_sheet": "Presented-View - Attributes",
         "source_layer": "Presented", "target_layer": "View",
         "dependencies": ["nucleus.Dim_Campaign"]},
    ]}))

    units = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))

    assert [(unit["relation"]["schema"], unit["relation"]["table"]) for unit in units] == [
        ("nucleus", "Dim_Campaign"), ("marketing_and_behaviour", "dim_campaign")]
    assert units[1]["dependencies"] == ["nucleus.Dim_Campaign"]


def test_parameterised_complex_type_is_preserved():
    assert parse._map_type("map<string,string>") == "MAP<STRING,STRING>"


@pytest.mark.parametrize("data_type", ["varchar2(40)", "varchar(255)", "char(3)"])
def test_parameterised_oracle_string_type_maps_to_string(data_type):
    assert parse._map_type(data_type) == "STRING"


@pytest.mark.parametrize(("data_type", "expected"), [
    ("tinyint", "TINYINT"),
    ("time", "TIME"),
])
def test_promotions_scalar_types_are_preserved(data_type, expected):
    assert parse._map_type(data_type) == expected


@pytest.mark.parametrize("kind", ["bronze", "silver", "gold"])
def test_official_layer_template_preserves_contract_and_governance_metadata(tmp_path, kind):
    workbook = _official_layer_workbook(tmp_path / f"{kind}.xlsx", kind)

    contract, brief = parse.parse_mapping(str(workbook))
    prop = _table(contract)["properties"][0]

    assert _contract_cp(contract, "x-layer") == kind
    assert _contract_cp(contract, "x-relation")["table"] == "campaign"
    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 1
    assert _contract_cp(contract, "x-metadata-review-count") == 1
    assert _contract_cp(contract, "x-workbook-metadata")["template_kind"] == kind
    assert prop["description"] == "Campaign identifier"
    assert _prop(contract, "CampaignId", "x-mapping-metadata") == {
        "pii": "TBD_NEEDS_REVIEW", "uc_tags": "classification=identifier",
        "advanced_business_rules": "detect unexpected cardinality", "comments": "Needs PII review",
        "source_type": "string",
        **({"source_description": "Source identifier", "source_nullable": "FALSE",
            "source_pii": "Non Personal"} if kind == "bronze" else {}),
    }
    assert _prop(contract, "CampaignId", "x-classification") == {
        "state": "needs_review", "spec_value": "TBD_NEEDS_REVIEW",
        "source_uc_tags": ["classification=identifier"], "governed_tags": {},
    }
    assert "including Meta_ fields" in brief


def test_official_layer_template_normalizes_direct_and_indirect_pii(tmp_path):
    workbook, book, attrs, headings = _open_official_layer(tmp_path / "gold.xlsx")
    pii = headings["Gold PII (Non Personal / Level 1 / Level 2 / Level 3)"]
    tags = headings["Column Level UC Tags (in a comma separated list)"]
    attrs.cell(2, pii).value = "Level 2"
    attrs.cell(2, tags).value = "email"
    second = attrs.max_row + 1
    for column in range(1, attrs.max_column + 1):
        attrs.cell(second, column).value = attrs.cell(2, column).value
    attrs.cell(second, headings["Gold Field Name"]).value = "IndirectId"
    attrs.cell(second, pii).value = "LIMITED"
    attrs.cell(second, tags).value = ""
    book.save(workbook)

    contract, _ = parse.parse_mapping(str(workbook))

    assert _prop(contract, "CampaignId", "x-classification") == {
        "state": "classified", "spec_value": "Level 2", "source_uc_tags": ["email"],
        "governed_tags": {"pii_level": "level_2", "pii_dtype": "level_2_email"},
    }
    assert _prop(contract, "IndirectId", "x-classification") == {
        "state": "indirect", "spec_value": "LIMITED", "source_uc_tags": [],
        "governed_tags": {},
    }
    manifest = _layer_manifest(tmp_path / "document.outputs.json", workbook)
    units = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))
    pii_columns = json.loads((tmp_path / "contracts" / "pii-columns.json").read_text())
    assert units[0]["pii_columns"][0]["column"] == "CampaignId"
    assert pii_columns[0]["relation"]["table"] == "campaign"
    assert pii_columns[0]["governed_tags"]["pii_dtype"] == "level_2_email"


def test_conflicting_contributor_classifications_need_review(tmp_path):
    workbook, book, attrs, headings = _open_official_layer(tmp_path / "gold.xlsx")
    pii = headings["Gold PII (Non Personal / Level 1 / Level 2 / Level 3)"]
    attrs.cell(2, pii).value = "Level 2"
    duplicate = attrs.max_row + 1
    for column in range(1, attrs.max_column + 1):
        attrs.cell(duplicate, column).value = attrs.cell(2, column).value
    attrs.cell(duplicate, pii).value = "Non Personal"
    book.save(workbook)

    contract, _ = parse.parse_mapping(str(workbook))
    classification = _prop(contract, "CampaignId", "x-classification")

    assert classification["state"] == "needs_review"
    assert {item["state"] for item in classification["conflicts"]} == {
        "classified", "non_personal"}
    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 1


def test_v2_code_authoritative_manifest_rewrites_identity_and_keeps_evidence(tmp_path):
    workbook = _official_layer_workbook(tmp_path / "gold.xlsx", "gold", table="dim_campaign_bqui")
    manifest = _layer_manifest(
        tmp_path / "code-authoritative-specs.outputs.json", workbook, schema_version=2,
        relation={"catalog": "main", "schema": "marketing_and_behaviour",
                  "table": "dim_campaign_bqui"},
        node_id="marketing_and_behaviour__dim_campaign",
        mapped_relation={"catalog": "main", "schema": "marketing_and_behaviour",
                         "table": "dim_campaign"},
        dependencies=["marketing_and_behaviour.dim_campaign"],
        materialization={"mode": "view", "provenance": "live code"},
        metadata_review_count=1, generation={"basis": {"name": {"code": 1}}})

    unit = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))[0]
    contract = yaml.safe_load(Path(unit["contract"]).read_text())

    assert unit["node_id"] == "marketing_and_behaviour__dim_campaign_bqui"
    assert unit["dependencies"] == ["main.marketing_and_behaviour.dim_campaign_bqui"]
    assert unit["review_summary"]["human_review_required"] == 1
    assert _contract_cp(contract, "x-mapped-node-id") == "marketing_and_behaviour__dim_campaign"
    assert _contract_cp(contract, "x-code-generation") == {"basis": {"name": {"code": 1}}}


def test_corrected_detector_findings_are_evidence_not_review_blockers(tmp_path):
    workbook = _official_layer_workbook(tmp_path / "gold.xlsx", "gold")
    manifest = _layer_manifest(
        tmp_path / "document.outputs.json", workbook, metadata_review_count=1,
        review_summary={}, inconsistency_summary={"human_review_required": 1})
    payload = json.loads(manifest.read_text())
    payload.update(code_authoritative=True,
                   inconsistency_summary={"human_review_required": 1})
    manifest.write_text(json.dumps(payload))

    unit = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))[0]
    contract = yaml.safe_load(Path(unit["contract"]).read_text())

    assert unit["review_summary"] == {}
    assert unit["inconsistency_summary"] == {"human_review_required": 1}
    assert _contract_cp(contract, "x-review-summary") == {}
    assert _contract_cp(contract, "x-inconsistency-summary") == {"human_review_required": 1}


def test_manifest_ignores_only_inherited_template_meta(tmp_path):
    workbook, book, attrs, headings = _open_official_layer(tmp_path / "gold.xlsx")
    for name, comment in (("Meta_IsCurrent", "Inherited from approved layer template"),
                          ("Meta_SourceSlotId", "Additional live-code metadata field")):
        row = attrs.max_row + 1
        attrs.cell(row, headings["Gold Field Name"]).value = name
        attrs.cell(row, headings["Gold Field Description (to be loaded into DBT and UC)"]).value = name
        attrs.cell(row, headings["Transformation Logic"]).value = "source_slot"
        attrs.cell(row, headings["Gold Data Type"]).value = "integer"
        attrs.cell(row, headings["Gold Nullable (TRUE/FALSE)"]).value = "FALSE"
        attrs.cell(row, headings["Gold PII (Non Personal / Level 1 / Level 2 / Level 3)"]).value = "Non Personal"
        attrs.cell(row, headings["Comments"]).value = comment
    book.save(workbook)
    direct, _ = parse.parse_mapping(str(workbook))
    assert "Meta_IsCurrent" in {prop["name"] for prop in _table(direct)["properties"]}
    manifest = _layer_manifest(
        tmp_path / "code-authoritative-specs.outputs.json", workbook, metadata_review_count=1)

    unit = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))[0]
    contract = yaml.safe_load(Path(unit["contract"]).read_text())

    assert {prop["name"] for prop in _table(contract)["properties"]} == {
        "CampaignId", "Meta_SourceSlotId"}


@pytest.mark.parametrize("schema_version", [1, 2])
def test_layer_manifest_keeps_architecture_layer_separate_from_template_kind(
        tmp_path, schema_version):
    workbook = _official_layer_workbook(tmp_path / "derived.xlsx", "gold")
    manifest = _layer_manifest(
        tmp_path / "code-authoritative-specs.outputs.json", workbook,
        schema_version=schema_version, node_id="gold__campaign", metadata_review_count=1)

    unit = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))[0]
    contract = yaml.safe_load(Path(unit["contract"]).read_text())

    assert _contract_cp(contract, "x-template-kind") == "gold"
    assert _contract_cp(contract, "x-layer") == "gold"


def test_v2_manifest_rejects_review_count_that_disagrees_with_workbook(tmp_path):
    workbook = _official_layer_workbook(tmp_path / "gold.xlsx", "gold")
    manifest = tmp_path / "outputs.json"
    manifest.write_text(json.dumps({"schema_version": 2, "outputs": [{
        "spec": workbook.name, "sha256": hashlib.sha256(workbook.read_bytes()).hexdigest(),
        "template_kind": "gold", "node_id": "gold__campaign",
        "relation": {"catalog": "main", "schema": "gold", "table": "campaign"},
        "dependencies": [], "external_sources": [], "relation_logic": [],
        "metadata_review_count": 2,
    }]}))

    with pytest.raises(ValueError, match="metadata review count disagrees"):
        parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))


def test_external_source_object_preserves_authored_source_name():
    assert parse._external_source_entries([
        {"relation": "braze.device", "source_name": "device"}
    ]) == [{"relation": "braze.device", "source_name": "device"}]


def test_canonical_parser_preserves_blank_schema_and_manifest_warning(tmp_path):
    warning = "HUMAN REVIEW REQUIRED: missing target schema for Cleansed relation event"
    manifest = _canonical_document_manifest(tmp_path, outputs=[
        _output(tmp_path, "", "event", dependencies=[], warnings=[warning]),
    ])

    unit = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))[0]
    contract = yaml.safe_load(Path(unit["contract"]).read_text())

    assert unit["relation"] == {"catalog": "main", "schema": "", "table": "event"}
    assert _contract_cp(contract, "x-review-items") == [{
        "status": "human_review_required",
        "relation": {"catalog": "main", "schema": "", "table": "event"},
        "note": warning,
    }]


def test_canonical_parser_treats_schema_review_placeholder_as_blank(tmp_path):
    workbook = _canonical_workbook(
        tmp_path / "schema-review.xlsx", schema="TBD_NEEDS_REVIEW", table="event")

    contract, _brief = parse.parse_mapping(str(workbook))

    assert _contract_cp(contract, "x-relation")["schema"] == ""


def test_document_manifest_merges_writer_warning_with_manifest_warning(tmp_path):
    contract = _parse_writer_warning_manifest(
        tmp_path, review_summary={"human_review_required": 1})

    assert len(_table(contract)["properties"]) == 45
    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 1
    assert _contract_cp(contract, "x-review-items") == [{
        "status": "human_review_required",
        "note": "missing target schema for Cleansed relation event",
        "relation": {"catalog": "main", "schema": "", "table": "event"},
    }]


def test_document_manifest_deduplicates_legacy_repeated_relation_warning(tmp_path):
    contract = _parse_writer_warning_manifest(
        tmp_path, reviews=[_RELATION_WARNING] * 45,
        review_summary={"human_review_required": 1})

    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 1
    assert len(_contract_cp(contract, "x-review-items")) == 1


def test_document_manifest_preserves_identical_column_reviews_without_manifest_warning(tmp_path):
    contract = _parse_writer_warning_manifest(
        tmp_path, reviews=[_COLUMN_WARNING] * 45, manifest_warnings=[],
        review_summary={"human_review_required": 1})

    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 45
    assert len(_contract_cp(contract, "x-review-items")) == 45
    assert all(_review_value(prop) == {
        "status": "human_review_required", "note": "confirm nullable with owner"}
        for prop in _table(contract)["properties"])


def test_document_manifest_counts_relation_warning_and_repeated_column_reviews(tmp_path):
    contract = _parse_writer_warning_manifest(
        tmp_path, reviews=[_RELATION_WARNING, *([_COLUMN_WARNING] * 44)])
    items = _contract_cp(contract, "x-review-items")

    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 45
    assert len(items) == 45
    assert sum(item["note"] == "missing target schema for Cleansed relation event"
               for item in items) == 1
    assert sum(item["note"] == "confirm nullable with owner" for item in items) == 44


def test_document_manifest_ignores_stale_supplied_review_summary(tmp_path):
    contract = _parse_writer_warning_manifest(
        tmp_path, reviews=[_RELATION_WARNING] * 45,
        review_summary={"human_review_required": 45, "deferred": 3})

    assert _contract_cp(contract, "x-review-summary") == {
        "proposal": 0, "human_review_required": 1, "accepted": 0,
        "rejected": 0, "deferred": 3,
    }
    assert len(_contract_cp(contract, "x-review-items")) == 1


def test_document_manifest_preserves_summary_only_review_state(tmp_path):
    contract = _parse_writer_warning_manifest(
        tmp_path, reviews=[""] * 45, manifest_warnings=[],
        review_summary={"human_review_required": 2, "deferred": 1})

    assert _contract_cp(contract, "x-review-summary") == {
        "proposal": 0, "human_review_required": 2, "accepted": 0,
        "rejected": 0, "deferred": 1,
    }


def test_document_manifest_combines_parsed_and_supplied_review_statuses(tmp_path):
    contract = _parse_writer_warning_manifest(
        tmp_path,
        reviews=["ACCEPTED: approved by owner", *([""] * 44)],
        manifest_warnings=[],
        review_summary={"accepted": 1, "deferred": 2},
    )

    assert _contract_cp(contract, "x-review-summary") == {
        "proposal": 0, "human_review_required": 0, "accepted": 1,
        "rejected": 0, "deferred": 2,
    }


@pytest.mark.parametrize(("review_summary", "message"), [
    ({"human_review_required": -1}, "non-negative integers"),
    ({"deferred": 1.5}, "non-negative integers"),
    ({"accepted": True}, "non-negative integers"),
    ({"unknown": 1}, "unknown status"),
])
def test_document_manifest_rejects_invalid_review_summary(tmp_path, review_summary, message):
    with pytest.raises(ValueError, match=message):
        _parse_writer_warning_manifest(
            tmp_path, reviews=[""] * 45, manifest_warnings=[], review_summary=review_summary)


def test_canonical_parser_rejects_blank_table(tmp_path):
    workbook = _canonical_workbook(tmp_path / "missing-table.xlsx", schema="", table="")

    with pytest.raises(ValueError, match="canonical Header target is incomplete"):
        parse.parse_mapping(str(workbook))


def test_canonical_parser_preserves_relation_logic_note(tmp_path):
    workbook = _append_relation_logic(
        _canonical_workbook(tmp_path / "relation-logic.xlsx"), [_VALID_RELATION_LOGIC])

    contract, brief = parse.parse_mapping(str(workbook))

    logic = _contract_cp(contract, "x-relation-logic")
    assert logic[0]["source_table"] == "History.Event"
    assert logic[0]["join_type"] == "full"
    assert "Relation logic:" in brief


def test_canonical_parser_accepts_empty_relation_logic_note(tmp_path):
    workbook = _append_relation_logic(
        _canonical_workbook(tmp_path / "empty-relation-logic.xlsx"), [])

    parse.parse_mapping(str(workbook))


def test_canonical_parser_rejects_duplicate_relation_logic_notes(tmp_path):
    workbook = _append_relation_logic(
        _canonical_workbook(tmp_path / "duplicate-relation-logic.xlsx"),
        [_VALID_RELATION_LOGIC], [_VALID_RELATION_LOGIC])

    with pytest.raises(ValueError, match="exactly one relation logic note row"):
        parse.parse_mapping(str(workbook))


@pytest.mark.parametrize(("payload", "message"), [
    ({"unexpected": "value"}, "exactly keys"),
    ({key: value for key, value in _VALID_RELATION_LOGIC.items() if key != "where_clause"},
     "exactly keys"),
    ({**_VALID_RELATION_LOGIC, "unexpected": "value"}, "exactly keys"),
    ({**_VALID_RELATION_LOGIC, "source_table": 7}, "source_table must be a string"),
    ({**_VALID_RELATION_LOGIC, "provenance": [{"sheet": "Base", "row": 0, "column": "B"}]},
     "provenance.*row must be a positive integer"),
    ({**_VALID_RELATION_LOGIC, "provenance": [{"sheet": "Base", "row": True, "column": "B"}]},
     "provenance.*row must be a positive integer"),
])
def test_canonical_parser_rejects_invalid_relation_logic(tmp_path, payload, message):
    workbook = _append_relation_logic(
        _canonical_workbook(tmp_path / "invalid-relation-logic.xlsx"), [payload])

    with pytest.raises(ValueError, match=message):
        parse.parse_mapping(str(workbook))


def test_manifest_rejects_relation_logic_mismatch(tmp_path):
    output = _output(tmp_path, "marketing_and_behaviour", "dim_campaign", dependencies=[])
    _append_relation_logic(tmp_path / output["spec"], [_VALID_RELATION_LOGIC])
    output["relation_logic"] = [{**_VALID_RELATION_LOGIC, "source_table": "wrong"}]
    manifest = _canonical_document_manifest(tmp_path, outputs=[output])

    with pytest.raises(ValueError, match="relation_logic disagrees"):
        parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))


def test_manifest_supplies_relation_logic_without_workbook_marker_rows(tmp_path):
    output = _output(tmp_path, "marketing_and_behaviour", "dim_campaign", dependencies=[])
    output["relation_logic"] = [_VALID_RELATION_LOGIC]
    manifest = _canonical_document_manifest(tmp_path, outputs=[output])

    unit = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))[0]
    contract = yaml.safe_load(Path(unit["contract"]).read_text())
    brief = Path(unit["brief"]).read_text()

    assert _contract_cp(contract, "x-relation-logic") == [_VALID_RELATION_LOGIC]
    assert "Relation logic:" in brief


def test_manifest_reuses_relation_logic_validation(tmp_path):
    output = _output(tmp_path, "marketing_and_behaviour", "dim_campaign", dependencies=[])
    output["relation_logic"] = [{"unexpected": "value"}]
    manifest = _canonical_document_manifest(tmp_path, outputs=[output])

    with pytest.raises(ValueError, match="exactly keys"):
        parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))


def test_document_manifest_preserves_dependencies_and_contributors(tmp_path):
    manifest = _canonical_document_manifest(tmp_path, outputs=[
        _output(tmp_path, "nucleus", "Dim_Campaign", dependencies=[]),
        _output(tmp_path, "marketing_and_behaviour", "dim_campaign",
                dependencies=["nucleus.Dim_Campaign"]),
    ])
    units = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))
    served = next(unit for unit in units if unit["relation"]["table"] == "dim_campaign")
    contract = yaml.safe_load(Path(served["contract"]).read_text())
    assert _contract_cp(contract, "x-dependencies") == ["nucleus.Dim_Campaign"]
    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 1
    assert [prop["name"] for prop in _table(contract)["properties"]] == ["CampaignKey"]
    assert len(_prop(contract, "CampaignKey", "x-source-contributors")) == 2


def test_document_manifest_preserves_external_sources_and_brief_mapping(tmp_path):
    output = _output(tmp_path, "marketing_and_behaviour", "fact_campaign_event_aggregate_bqui",
                     dependencies=["nucleus.Dim_Campaign"])
    output["external_sources"] = ["nucleus.fact_campaign_event", "History_Braze.Event_Bqui"]
    unit = parse.parse_document_manifest(
        str(_canonical_document_manifest(tmp_path, outputs=[output])), str(tmp_path / "contracts"))[0]
    contract = yaml.safe_load(Path(unit["contract"]).read_text())
    assert _contract_cp(contract, "x-external-sources") == [
        {"relation": "nucleus.fact_campaign_event", "source_name": "nucleus_fact_campaign_event"},
        {"relation": "History_Braze.Event_Bqui", "source_name": "History_Braze_Event_Bqui"},
    ]
    brief = Path(unit["brief"]).read_text()
    assert "External sources:" in brief
    assert "nucleus.fact_campaign_event ->" in brief


def _parse_sidecar(tmp_path, field, record):
    output = _output(tmp_path, "marketing_and_behaviour", "event", dependencies=[])
    output[field] = record
    manifest = _canonical_document_manifest(tmp_path, outputs=[output])
    unit = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))[0]
    manifest_record = json.loads(
        (tmp_path / "contracts" / "contract-manifest.json").read_text())[0][field]
    return unit, manifest_record


def test_document_manifest_copies_verified_authoring_plan(tmp_path):
    plan = tmp_path / "plans" / "event.json"
    plan.parent.mkdir()
    plan.write_text(json.dumps({"schema_version": 1, "kind": "sql_prefix_projection"}) + "\n")
    record = {
        "format": "sql-prefix-v1", "path": "plans/event.json",
        "sha256": hashlib.sha256(plan.read_bytes()).hexdigest(),
    }
    unit, manifest_plan = _parse_sidecar(tmp_path, "authoring_plan", record)

    copied = Path(unit["authoring_plan"]["path"])
    assert copied.name == "authoring-plan.json"
    assert copied.read_bytes() == plan.read_bytes()
    assert manifest_plan == {
        **unit["authoring_plan"],
        "path": "marketing_and_behaviour__event/authoring-plan.json",
    }


def test_document_manifest_copies_relational_authoring_plan(tmp_path):
    plan = tmp_path / "plans" / "event.json"
    plan.parent.mkdir()
    plan.write_text(json.dumps({
        "schema_version": 1, "kind": "relational_plan", "inputs": [], "stages": [],
        "final_stage": "event", "output_columns": ["CampaignKey"],
    }) + "\n")
    record = {
        "format": "relational-plan-v1", "path": "plans/event.json",
        "sha256": hashlib.sha256(plan.read_bytes()).hexdigest(),
    }

    unit, manifest_plan = _parse_sidecar(tmp_path, "authoring_plan", record)

    assert unit["authoring_plan"]["format"] == "relational-plan-v1"
    assert manifest_plan["format"] == "relational-plan-v1"


def test_document_manifest_preserves_designer_approved_origin(tmp_path):
    workbook = _official_layer_workbook(tmp_path / "gold.xlsx", "gold")
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({
        "schema_version": 1, "kind": "relational_plan", "inputs": [], "stages": [],
        "final_stage": "campaign", "output_columns": ["CampaignId"],
        "provenance": [{"kind": "designer_authored"}],
    }))
    manifest = _layer_manifest(
        tmp_path / "outputs.json", workbook, schema_version=2,
        node_id="gold__campaign", metadata_review_count=1,
        origin={"mode": "design", "approved_by": "data-design"},
        authoring_plan={"format": "relational-plan-v1", "path": plan.name,
                        "sha256": hashlib.sha256(plan.read_bytes()).hexdigest()})

    unit = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))[0]
    portable = json.loads((tmp_path / "contracts/contract-manifest.json").read_text())[0]

    assert unit["origin"] == {"mode": "design", "approved_by": "data-design"}
    assert portable["origin"] == unit["origin"]


def test_document_manifest_rejects_migration_without_sha256_provenance(tmp_path):
    workbook = _official_layer_workbook(tmp_path / "gold.xlsx", "gold")
    manifest = _layer_manifest(
        tmp_path / "outputs.json", workbook, schema_version=2,
        node_id="gold__campaign", metadata_review_count=1,
        origin={"mode": "migration"}, implementation_files=[{"sha256": "not-a-sha"}])

    with pytest.raises(ValueError, match="checksummed implementation_files"):
        parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))


def test_package_design_contract_builds_portable_pack(tmp_path):
    workbook = _official_layer_workbook(tmp_path / "gold.xlsx", "gold")
    contract, _ = parse.parse_mapping(str(workbook))
    contract_path = tmp_path / "contract.yaml"
    contract_path.write_text(yaml.safe_dump(contract, sort_keys=False))
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps({
        "schema_version": 1, "kind": "relational_plan", "inputs": [], "stages": [],
        "final_stage": "campaign", "output_columns": ["CampaignId"],
        "provenance": [{"kind": "designer_authored"}],
    }))

    entry = parse.package_design_contract(
        str(contract_path), str(tmp_path / "pack"), "data-design", str(plan_path))
    manifest = json.loads((tmp_path / "pack/contract-manifest.json").read_text())

    assert manifest == [entry]
    assert entry["origin"] == {"mode": "design", "approved_by": "data-design"}
    assert entry["authoring_plan"]["format"] == "relational-plan-v1"
    assert (tmp_path / "pack/contract-pack.sha256").is_file()


def test_document_manifest_rejects_implementation_authoring_evidence(tmp_path):
    record = {
        "format": "pyspark-source-v1", "path": "evidence/event.json",
        "sha256": "a" * 64,
    }

    with pytest.raises(ValueError, match="not a compiler input"):
        _parse_sidecar(tmp_path, "authoring_evidence", record)


def test_document_manifest_rejects_changed_authoring_plan(tmp_path):
    plan = tmp_path / "plan.json"
    plan.write_text("{}\n")
    output = _output(tmp_path, "marketing_and_behaviour", "event", dependencies=[])
    output["authoring_plan"] = {
        "format": "sql-prefix-v1", "path": "plan.json", "sha256": "wrong",
    }
    manifest = _canonical_document_manifest(tmp_path, outputs=[output])

    with pytest.raises(ValueError, match="authoring plan checksum mismatch"):
        parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))


def test_v2_document_manifest_rejects_absolute_and_escaping_members(tmp_path):
    workbook = _official_layer_workbook(tmp_path / "gold.xlsx", "gold")
    base = {
        "sha256": hashlib.sha256(workbook.read_bytes()).hexdigest(),
        "template_kind": "gold", "target_layer": "Gold", "node_id": "gold__campaign",
        "relation": {"catalog": "main", "schema": "gold", "table": "campaign"},
        "dependencies": [], "external_sources": [], "relation_logic": [],
        "metadata_review_count": 1,
    }
    for value in (str(workbook), "../gold.xlsx"):
        manifest = tmp_path / f"{hashlib.sha256(value.encode()).hexdigest()}.json"
        manifest.write_text(json.dumps({"schema_version": 2, "outputs": [
            {**base, "spec": value}]}))
        with pytest.raises(ValueError, match="path"):
            parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))


def test_v2_document_manifest_rejects_changed_workbook(tmp_path):
    workbook = _official_layer_workbook(tmp_path / "gold.xlsx", "gold")
    manifest = _layer_manifest(
        tmp_path / "outputs.json", workbook, schema_version=2,
        node_id="gold__campaign", metadata_review_count=1)
    workbook.write_bytes(workbook.read_bytes() + b"changed")

    with pytest.raises(ValueError, match="canonical workbook checksum mismatch"):
        parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))


def test_v2_document_manifest_rejects_sidecar_from_unapproved_implementation(tmp_path):
    workbook = _official_layer_workbook(tmp_path / "gold.xlsx", "gold")
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({
        "schema_version": 1, "kind": "sql_prefix_projection",
        "provenance": [{"implementation_sha256": "rogue"}],
    }))
    manifest = _layer_manifest(
        tmp_path / "outputs.json", workbook, schema_version=2,
        node_id="gold__campaign", metadata_review_count=1,
        implementation_files=[{"sha256": "approved"}],
        authoring_plan={"format": "sql-prefix-v1", "path": plan.name,
                        "sha256": hashlib.sha256(plan.read_bytes()).hexdigest()})

    with pytest.raises(ValueError, match="provenance does not match"):
        parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))


def test_document_manifest_rejects_non_list_external_sources(tmp_path):
    output = _output(tmp_path, "marketing_and_behaviour", "event", dependencies=[])
    output["external_sources"] = "nucleus.event"
    with pytest.raises(ValueError, match="external_sources must be strings"):
        parse.parse_document_manifest(
            str(_canonical_document_manifest(tmp_path, outputs=[output])), str(tmp_path / "contracts"))


def test_unshaped_struct_remains_human_review_required(tmp_path):
    workbook = _canonical_workbook(
        tmp_path / "struct.xlsx", data_type="struct",
        review="HUMAN REVIEW REQUIRED: needs field shape before generation",
    )
    contract, _ = parse.parse_mapping(str(workbook))
    assert _table(contract)["properties"][0]["physicalType"] == "STRUCT"
    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 1
    assert "field shape" in _contract_cp(contract, "x-review-items")[0]["note"]


def test_document_manifest_preserves_output_provenance_and_warnings(tmp_path):
    warning = "HUMAN REVIEW REQUIRED: filename dim_campaign.xlsx disagrees with dim_campaign"
    manifest = _canonical_document_manifest(tmp_path, outputs=[
        _output(
            tmp_path, "marketing_and_behaviour", "dim_campaign", dependencies=[],
            provenance=[{"sheet": "Derived View", "row": 42, "column": "Cleansed Field Name"}],
            warnings=[warning, warning],
        ),
    ])
    unit = parse.parse_document_manifest(str(manifest), str(tmp_path / "contracts"))[0]
    contract = yaml.safe_load(Path(unit["contract"]).read_text())
    assert _contract_cp(contract, "x-provenance") == "authored"
    assert _contract_cp(contract, "x-source-provenance") == [
        {"sheet": "Derived View", "row": 42, "column": "Cleansed Field Name"}]
    warnings = [item for item in _contract_cp(contract, "x-review-items")
                if item.get("note") == warning]
    assert warnings == [{
        "status": "human_review_required",
        "relation": {"catalog": "main", "schema": "marketing_and_behaviour", "table": "dim_campaign"},
        "note": warning,
    }]
    assert _contract_cp(contract, "x-review-summary")["human_review_required"] == 1


def test_contract_workbook_read_suppresses_only_exact_data_validation_warning(
        tmp_path, monkeypatch):
    workbook = _canonical_workbook(tmp_path / "spec.xlsx")
    original_read_excel = pd.read_excel

    def data_validation_warning(*args, **kwargs):
        warnings.warn("Data Validation extension is not supported and will be removed", UserWarning)
        return original_read_excel(*args, **kwargs)

    monkeypatch.setattr(pd, "read_excel", data_validation_warning)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        parse.parse_mapping(str(workbook))

    def different_warning(*args, **kwargs):
        warnings.warn("different workbook warning", UserWarning)
        return original_read_excel(*args, **kwargs)

    monkeypatch.setattr(pd, "read_excel", different_warning)
    with pytest.warns(UserWarning, match="different workbook warning"):
        parse.parse_mapping(str(workbook))


def test_cli_parses_document_manifest_json(tmp_path, capsys):
    manifest = _canonical_document_manifest(tmp_path, outputs=[
        _output(tmp_path, "nucleus", "Dim_Campaign", dependencies=[]),
        _output(tmp_path, "marketing_and_behaviour", "dim_campaign",
                dependencies=["nucleus.Dim_Campaign"]),
    ])
    out = tmp_path / "contracts"

    assert parse.main(["parse.py", str(manifest), str(out)]) == 0

    stdout = capsys.readouterr().out
    assert str(out / "contract-manifest.json") in stdout
    assert "2 contract units" in stdout
    assert len(json.loads((out / "contract-manifest.json").read_text())) == 2


def test_cli_keeps_spreadsheet_mode(tmp_path, capsys):
    workbook = _canonical_workbook(tmp_path / "spec.xlsx")
    out = tmp_path / "contract"

    assert parse.main(["parse.py", str(workbook), str(out)]) == 0

    stdout = capsys.readouterr().out
    assert str(out / "contract.yaml") in stdout
    assert str(out / "constraint-brief.md") in stdout


def test_cli_usage_mentions_spreadsheet_or_document_manifest(capsys):
    assert parse.main(["parse.py"]) == 2

    assert "<spreadsheet-or-document-manifest>" in capsys.readouterr().err


def test_manifest_propagates_reviewed_type_to_incomplete_dependent_complex(tmp_path):
    source_path = tmp_path / "source.yaml"
    target_path = tmp_path / "target.yaml"
    source_path.write_text(yaml.safe_dump({"schema": [{"name": "source", "properties": [
        {"name": "payload", "physicalType": "STRING"}]}]}))
    target_path.write_text(yaml.safe_dump({"schema": [{"name": "target", "properties": [{
        "name": "payload", "physicalType": "STRUCT", "customProperties": [{
            "property": "x-source-contributors", "value": [{
                "source_relation": "nucleus.s_ource", "source_field": "payload"}]}]}]}]}))
    units = [
        {"relation": {"catalog": "", "schema": "nucleus", "table": "source"},
         "contract": str(source_path)},
        {"relation": {"catalog": "", "schema": "served", "table": "target"},
         "contract": str(target_path)},
    ]
    parse._propagate_reviewed_source_types(units)
    target = yaml.safe_load(target_path.read_text())["schema"][0]["properties"][0]
    assert target["physicalType"] == "STRING"
    assert any(item["property"] == "x-reviewed-source-type"
               for item in target["customProperties"])


@pytest.mark.parametrize(("labels", "missing"), [
    (["Cleansed Database Catalog Name"],
     ["Cleansed Database Schema Name", "Cleansed Table Name"]),
    (["Cleansed Database Catalog Name", "Cleansed Database Schema Name"],
     ["Cleansed Table Name"]),
])
def test_canonical_parser_rejects_partial_header_target_labels(tmp_path, labels, missing):
    workbook = tmp_path / "partial-header.xlsx"
    _write_cleansed(workbook, [labels, ["main", "marketing_and_behaviour"]], [
        _CANONICAL_ATTR_HEADER,
        [1, "nucleus.Dim_Campaign", "CampaignKey", "", "", "string", "", "", "PK", "FALSE",
         "FALSE", "", 1, "CampaignKey", "string", "", "", "FALSE", "FALSE", "", "", "", ""],
    ])
    with pytest.raises(ValueError, match="missing canonical Header labels: " + ", ".join(missing)):
        parse.parse_mapping(str(workbook))
