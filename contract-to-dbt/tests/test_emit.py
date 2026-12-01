"""dbt-native emit: enforced contracts, tests, snapshots, dot-safe model names, macro copy."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest
import yaml

_EMIT = Path(__file__).resolve().parent.parent / "emit-dbt-project" / "scripts" / "emit.py"
_spec = importlib.util.spec_from_file_location("kf_emit", _EMIT)
emit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(emit)

_ASSEMBLE = Path(__file__).resolve().parent.parent / "emit-dbt-project" / "scripts" / "assemble_estate.py"
_assemble_spec = importlib.util.spec_from_file_location("kf_assemble", _ASSEMBLE)
assemble = importlib.util.module_from_spec(_assemble_spec)
_assemble_spec.loader.exec_module(assemble)

_PACK = Path(__file__).resolve().parent.parent
_KF_PACK = _PACK / "assets" / "pattern-packs" / "kingfisher"

_CONTRACT = {
    "schema": [{
        "name": "Fivetran.braze.users",
        "properties": [
            {"name": "user_id", "physicalType": "BIGINT", "required": True,
             "primaryKey": True, "unique": True},
            {"name": "email", "physicalType": "STRING"},
            {"name": "Meta_IsCurrent", "physicalType": "BOOLEAN", "required": True},
        ],
        "quality": [],
    }],
    "customProperties": [
        {"property": "x-conversion-target", "value": "dbt"},
        {"property": "x-materialization", "value": {
            "mode": "scd2", "keys": ["user_id"], "compare": ["email"],
            "valid_from": "Meta_ValidFromDateTime", "valid_to": "Meta_ValidToDateTime",
            "current_flag": "Meta_IsCurrent"}},
    ],
}
_MODELS = {"Fivetran_braze_users": "select 1 as user_id, 'a@b.c' as email, true as Meta_IsCurrent"}


def _emit(tmp_path) -> Path:
    out = tmp_path / "proj"
    emit.emit_project(_CONTRACT, _MODELS, str(out), pattern_pack=str(_KF_PACK))
    return out


def _schema(out: Path) -> dict:
    """Models mirror the source layer into models/<layer>/, so schema.yml lives in a subdir now."""
    return yaml.safe_load(next((out / "models").rglob("schema.yml")).read_text())


def _sources(out: Path) -> dict:
    return yaml.safe_load(next((out / "models").rglob("sources.yml")).read_text())


def test_scaffold_files_exist(tmp_path):
    out = _emit(tmp_path)
    for rel in ("dbt_project.yml", "profiles.yml", "packages.yml"):
        assert (out / rel).exists(), f"missing {rel}"
    assert list((out / "models").rglob("schema.yml")), "no schema.yml emitted"


def test_profiles_uses_env_var_never_literal_token(tmp_path):
    out = _emit(tmp_path)
    text = (out / "profiles.yml").read_text()
    assert "env_var(" in text
    assert "dapi" not in text  # no literal Databricks PAT ever written


def test_packages_pins_dbt_utils_exactly(tmp_path):
    out = _emit(tmp_path)
    pkgs = yaml.safe_load((out / "packages.yml").read_text())
    entries = {p.get("package", ""): p.get("version", "") for p in pkgs["packages"]}
    du = next(k for k in entries if "dbt-utils" in k or "dbt_utils" in k)
    assert entries[du] and not any(c in entries[du] for c in "><~^"), "dbt_utils not pinned =="


def test_schema_enforces_contract_with_column_types_and_tests(tmp_path):
    out = _emit(tmp_path)
    schema = _schema(out)
    model = schema["models"][0]
    assert model["config"]["contract"]["enforced"] is True
    cols = {c["name"]: c for c in model["columns"]}
    assert cols["user_id"]["data_type"].lower() == "bigint"
    tests = cols["user_id"].get("data_tests") or cols["user_id"].get("tests") or []
    assert "not_null" in tests and "unique" in tests


def test_composite_primary_key_emits_one_model_level_combination_test(tmp_path):
    contract = _batch_contract("campaign_event")
    contract["schema"][0]["properties"] = [
        {"name": "campaign_id", "physicalType": "STRING", "primaryKey": True, "unique": True},
        {"name": "event_id", "physicalType": "STRING", "primaryKey": True, "unique": True},
    ]
    out = tmp_path / "composite_key"
    emit.emit_project(contract, {"campaign_event": "select 'c' campaign_id, 'e' event_id"}, str(out))
    model = _schema(out)["models"][0]
    assert all("unique" not in column.get("data_tests", []) for column in model["columns"])
    assert model["data_tests"] == [{
        "dbt_utils.unique_combination_of_columns": {
            "arguments": {"combination_of_columns": ["campaign_id", "event_id"]},
        },
    }]


def test_needs_derivation_column_keeps_metadata_without_impossible_tests(tmp_path):
    contract = _batch_contract("orders")
    contract["schema"][0]["properties"].append({
        "name": "Meta_DataProviderKey", "physicalType": "BIGINT", "required": True,
        "unique": True, "customProperties": [
            {"property": "x-needs-derivation", "value": "ask Designer"},
            {"property": "x-dq", "value": "F: Not Null\nF: Unique"},
        ],
    })
    out = tmp_path / "derivation"
    emit.emit_project(contract, {"orders": "select cast(null as bigint) as Meta_DataProviderKey, 1 as id"},
                      str(out))
    column = {c["name"]: c for c in _schema(out)["models"][0]["columns"]}["Meta_DataProviderKey"]
    assert column["config"]["meta"]["needs_derivation"] == "ask Designer"
    assert column.get("data_tests", []) == []


def test_column_meta_and_test_arguments_use_dbt_1_11_shape(tmp_path):
    contract = _batch_contract("orders")
    contract["schema"][0]["properties"].extend([
        {"name": "CreatedDateTime", "physicalType": "TIMESTAMP"},
        {"name": "UpdatedDateTime", "physicalType": "TIMESTAMP", "customProperties": [
            {"property": "x-dq", "value": "A: >= CreatedDateTime"},
        ]},
        {"name": "unmapped", "physicalType": "STRING", "customProperties": [
            {"property": "x-dq", "value": "F: Regex /x/"},
        ]},
    ])
    out = tmp_path / "dbt_1_11"
    emit.emit_project(contract, {"orders": "select 1 as id"}, str(out))
    columns = {c["name"]: c for c in _schema(out)["models"][0]["columns"]}
    assert columns["unmapped"]["config"]["meta"]["dq_unmapped"] == ["Regex /x/"]
    expression = columns["UpdatedDateTime"]["data_tests"][0]
    assert expression["dbt_utils.expression_is_true"]["arguments"] == {
        "expression": ">= CreatedDateTime"}


def test_scd2_no_snapshot_and_one_current_test_on_model(tmp_path):
    """KF-native SCD2: history lives in the model, so there is NO dbt snapshot, and the
    one-current-per-key test probes the current-flag column on the model relation itself."""
    out = _emit(tmp_path)
    assert not (out / "snapshots").exists()  # KF-native: model owns history, no snapshot
    singular = list((out / "tests").glob("*.sql"))
    assert singular, "no singular test emitted"
    body = "\n".join(p.read_text() for p in singular)
    assert "dbt_valid_to" not in body  # not a snapshot column
    assert "Meta_IsCurrent" in body  # the mapping's current-flag on the model
    assert "ref('Fivetran_braze_users')" in body


def test_scd2_model_is_contract_enforced_incremental_merge(tmp_path):
    """KF-native: the model computes history in-place and materializes as an incremental merge keyed
    on the CPK. enforced contracts are legal on incremental models (only ephemeral is forbidden)."""
    out = _emit(tmp_path)
    cfg = _schema(out)["models"][0]["config"]
    assert cfg.get("materialized") == "incremental"
    assert cfg.get("incremental_strategy") == "merge"
    assert cfg.get("unique_key") == ["Meta_ScdId"]  # SCD row surrogate, not the business key
    assert cfg["contract"]["enforced"] is True


def test_scd2_history_columns_stay_in_model_contract(tmp_path):
    """KF-native: the model produces the SCD2 meta columns, so they MUST be in the enforced contract
    (the current-flag is a real model column, not a snapshot artefact)."""
    out = _emit(tmp_path)
    cols = {c["name"] for c in _schema(out)["models"][0]["columns"]}
    assert "Meta_IsCurrent" in cols
    assert "user_id" in cols and "email" in cols


def test_model_file_names_have_no_dot(tmp_path):
    out = _emit(tmp_path)
    for p in (out / "models").rglob("*.sql"):
        assert p.stem.count(".") == 0, f"dotted model name would break dbt parse: {p.name}"
    # scd2 -> bronze layer subdir
    assert (out / "models" / "bronze" / "Fivetran_braze_users.sql").exists()


def test_pattern_pack_macros_copied_verbatim(tmp_path):
    out = _emit(tmp_path)
    copied = list((out / "macros").rglob("*.sql"))
    names = {p.name for p in copied}
    assert "kingfisher_key.sql" in names and "scd2.sql" in names


def test_generic_namespace_macros_replace_pattern_pack_overrides(tmp_path):
    """Portable generic macros take precedence over the pattern pack's environment-specific ones."""
    out = _emit(tmp_path)
    database = (out / "macros" / "generate_database_name.sql").read_text()
    schema = (out / "macros" / "generate_schema_name.sql").read_text()
    assert "C2DBT_VERIFY_CATALOG" in database
    assert "C2DBT_VERIFY_SCHEMA_PREFIX" in database
    assert "verify_catalog and verify_prefix" in database
    assert "custom_database_name or target.database" in database
    assert "C2DBT_VERIFY_SCHEMA_PREFIX" in schema
    assert "C2DBT_VERIFY_CATALOG" in schema
    assert "verify_catalog and verify_prefix" in schema
    assert "custom_schema_name or target.schema" in schema
    assert "verify_prefix ~ '__' ~ custom_schema_name if custom_schema_name else verify_prefix" in schema


def test_sources_yml_is_not_written_without_a_source_ref(tmp_path):
    out = _emit(tmp_path)
    assert not list((out / "models").rglob("sources.yml"))


def test_contract_yaml_copied_to_project_root(tmp_path):
    out = _emit(tmp_path)
    assert (out / "contract.yaml").exists()


def test_source_schema_is_not_shared_raw(tmp_path):
    """Seeding into a shared 'raw' schema silently keeps pre-existing real tables (IF NOT EXISTS),
    so the verify build must point sources at a dedicated seed schema, never 'raw'."""
    out = tmp_path / "source_schema"
    emit.emit_project(_batch_contract("orders"),
                      {"orders": "select 1 as id from {{ source('raw', 'orders') }}"}, str(out))
    src = _sources(out)
    assert src["sources"][0]["schema"] != "raw"


def test_default_source_schema_is_disposable_for_zero_row_sample_mode(tmp_path):
    out = tmp_path / "source_schema_default"
    emit.emit_project(_batch_contract("orders"),
                      {"orders": "select 1 as id from {{ source('raw', 'orders') }}"}, str(out))
    assert _sources(out)["sources"][0]["schema"] == "contract_verify_tmp"


def test_generic_transform_macros_copied(tmp_path):
    """A live dbt build failed with 'empty_to_null is undefined' - the generic transform macros the
    brief tells authors to call must be copied into every project, not just the pattern-pack macros."""
    out = _emit(tmp_path)
    names = {p.name for p in (out / "macros").rglob("*.sql")}
    assert "empty_to_null.sql" in names
    assert "scd2_hash.sql" in names


def test_staging_model_written_and_source_scanned_from_it(tmp_path):
    """KF SCD2 is two models: an ephemeral eph_<name> (which holds the source ref) feeding the scd2()
    final model. emit writes the staging model and reads sources.yml from ITS source() ref."""
    out = tmp_path / "scd2proj"
    eph = "with s as (select * from {{ source('raw','orders_src') }}) select * from s"
    final = "{{ scd2(source_ref=ref('eph_orders'), source_columns=[], load_type='incremental', date_marker='ts') }}"
    emit.emit_project(_CONTRACT, {"Fivetran_braze_users": final}, str(out),
                      staging={"eph_orders": eph})
    # staging model written beside the final, with NO schema.yml entry (ephemeral, no contract)
    assert (out / "models" / "bronze" / "eph_orders.sql").exists()
    schema_names = {m["name"] for m in _schema(out)["models"]}
    assert "eph_orders" not in schema_names
    # source table comes from the staging model's ref, not the final model name
    tables = {t["name"] for t in _sources(out)["sources"][0]["tables"]}
    assert tables == {"orders_src"}


def _batch_contract(table):
    return {"schema": [{"name": table, "properties": [
        {"name": "id", "physicalType": "BIGINT", "required": True, "primaryKey": True, "unique": True}]}],
        "customProperties": [{"property": "x-materialization", "value": {"mode": "batch"}}]}


def _contract(catalog, schema, table, *, dependencies=None, external_sources=None):
    contract = _batch_contract(table)
    contract["customProperties"].extend([
        {"property": "x-relation", "value": {
            "catalog": catalog, "schema": schema, "table": table}},
        {"property": "x-layer", "value": "served"},
    ])
    if dependencies is not None:
        contract["customProperties"].append({"property": "x-dependencies", "value": dependencies})
    if external_sources is not None:
        contract["customProperties"].append({"property": "x-external-sources", "value": external_sources})
    return contract


def _schema_model(out, name):
    return next(model for model in _schema(out)["models"] if model["name"] == name)


def _source_table_names(out):
    files = list((out / "models").rglob("sources.yml"))
    if not files:
        return set()
    return {table["name"] for source in yaml.safe_load(files[0].read_text())["sources"]
            for table in source["tables"]}


def _classification_contract(state, spec_value, *, source_tags=None, governed_tags=None,
                             mode="table"):
    contract = _contract("main", "gold", "campaign")
    next(cp for cp in contract["customProperties"]
         if cp["property"] == "x-materialization")["value"]["mode"] = mode
    contract["schema"][0]["properties"][0]["customProperties"] = [{
        "property": "x-classification", "value": {
            "state": state, "spec_value": spec_value,
            "source_uc_tags": source_tags or [], "governed_tags": governed_tags or {},
        }}]
    return contract


def test_schema_yml_preserves_workbook_descriptions_and_mapping_metadata():
    contract = _contract("main", "gold", "campaign")
    prop = contract["schema"][0]["properties"][0]
    prop["description"] = "Campaign identifier"
    prop["customProperties"] = [{"property": "x-mapping-metadata", "value": {
        "pii": "Non Personal", "uc_tags": "classification=identifier",
        "sample_data": "{{ unsafe_template }}", "source_sample_data": "raw"}}]
    contract["customProperties"].append({"property": "x-workbook-metadata", "value": {
        "template_kind": "gold", "target": {"Data Asset": "Campaign"}}})

    model = emit._schema_yml(contract, "gold__campaign")["models"][0]
    column = model["columns"][0]

    assert column["description"] == "Campaign identifier"
    assert column["config"]["meta"]["mapping"] == {
        "pii": "Non Personal", "uc_tags": "classification=identifier"}
    assert model["config"]["meta"]["mapping_workbook"]["template_kind"] == "gold"


def test_schema_yml_emits_live_compatible_pii_tag_hook_without_grants():
    contract = _classification_contract(
        "classified", "Level 2", source_tags=["email"],
        governed_tags={"pii_level": "level_2", "pii_dtype": "level_2_email"})

    model = emit._schema_yml(contract, "gold__campaign")["models"][0]

    assert "grants" not in model["config"]
    assert model["config"]["post_hook"] == [
        '{{ apply_databricks_tags({}, {"id": ["email", {"pii_level": "level_2"}, '
        '{"pii_dtype": "level_2_email"}]}, {}) }}']
    assert model["columns"][0]["config"]["meta"]["classification"]["state"] == "classified"


def test_schema_yml_blocks_unresolved_pii_but_allows_indirect():
    contract = _classification_contract("needs_review", "TRUE")
    prop = contract["schema"][0]["properties"][0]
    with pytest.raises(ValueError, match="unresolved PII classification: id"):
        emit._schema_yml(contract, "gold__campaign")

    prop["customProperties"][0]["value"]["state"] = "indirect"
    prop["customProperties"][0]["value"]["spec_value"] = "LIMITED"
    model = emit._schema_yml(contract, "gold__campaign")["models"][0]
    assert model["config"]["post_hook"] == [
        '{{ apply_databricks_tags({}, {}, {"id": ["pii_level", "pii_dtype"]}) }}']


def test_tag_macro_never_skips_a_table_with_existing_tags():
    macro = (_KF_PACK / "macros/helper_macros/apply_databricks_tags.sql").read_text()
    assert "information_schema.column_tags" not in macro
    assert "Skipping tag application" not in macro
    assert "ALTER COLUMN {{ column }}" in macro
    assert "UNSET TAGS" in macro


def test_view_preserves_classification_metadata_without_applying_tags():
    contract = _classification_contract(
        "classified", "Level 2", mode="view",
        governed_tags={"pii_level": "level_2", "pii_dtype": "level_2_bigint"})

    model = emit._schema_yml(contract, "gold__campaign")["models"][0]

    assert model["config"]["materialized"] == "view"
    assert "post_hook" not in model["config"]
    assert model["columns"][0]["config"]["meta"]["classification"]["state"] == "classified"


def test_schema_yml_rejects_unresolved_contract_type():
    contract = _contract("main", "gold", "campaign")
    contract["schema"][0]["properties"][0]["physicalType"] = "TBD_NEEDS_REVIEW"

    with pytest.raises(ValueError, match="unresolved contract data type"):
        emit._schema_yml(contract, "gold__campaign")


@pytest.mark.parametrize("physical_type", ["MAP", "ARRAY", "STRUCT"])
def test_schema_yml_rejects_incomplete_complex_type(physical_type):
    contract = _contract("main", "gold", "campaign")
    contract["schema"][0]["properties"][0]["physicalType"] = physical_type

    with pytest.raises(ValueError, match="incomplete complex contract data type"):
        emit._schema_yml(contract, "gold__campaign")


def test_same_leaf_name_uses_qualified_node_ids_and_exact_aliases(tmp_path):
    units = [
        (_contract("main", "nucleus", "Dim_Campaign"), "select 1 as id"),
        (_contract("main", "marketing_and_behaviour", "Dim_Campaign",
                   dependencies=["nucleus.Dim_Campaign"]),
         "select id from {{ ref('nucleus__Dim_Campaign') }}"),
    ]
    emit.assemble_estate(units, str(tmp_path), mode="new")
    assert (tmp_path / "models/served/nucleus__Dim_Campaign.sql").exists()
    assert (tmp_path / "models/served/marketing_and_behaviour__Dim_Campaign.sql").exists()
    served = _schema_model(tmp_path, "marketing_and_behaviour__Dim_Campaign")
    assert served["config"]["alias"] == "Dim_Campaign"
    assert served["config"]["schema"] == "marketing_and_behaviour"
    assert served["config"]["database"] == "main"


def test_internal_dependency_emits_ref_and_no_raw_source(tmp_path):
    upstream = _contract("main", "nucleus", "Dim_Campaign")
    served = _contract("main", "marketing_and_behaviour", "dim_campaign",
                       dependencies=["nucleus.Dim_Campaign"])
    emit.assemble_estate([
        (upstream, "select 1 as id"),
        (served, "select id from {{ ref('nucleus__Dim_Campaign') }}"),
    ], str(tmp_path), mode="new")
    assert "dim_campaign" not in _source_table_names(tmp_path)
    assert _source_table_names(tmp_path) == set()


def test_mixed_internal_and_external_inputs_are_allowed(tmp_path):
    upstream = _contract("main", "nucleus", "Dim_Campaign")
    mixed = _contract("main", "marketing_and_behaviour", "fact_campaign_event_aggregate_bqui",
                      dependencies=["nucleus.Dim_Campaign"],
                      external_sources=[{"relation": "nucleus.fact_campaign_event",
                                         "source_name": "nucleus_fact_campaign_event"}])
    emit.assemble_estate([
        (upstream, "select 1 as id"),
        (mixed, "select d.id from {{ ref('nucleus__Dim_Campaign') }} d "
                "join {{ source('raw', 'nucleus_fact_campaign_event') }} e on d.id = e.id"),
    ], str(tmp_path), mode="new")
    assert _source_table_names(tmp_path) == {"nucleus_fact_campaign_event"}
    table = yaml.safe_load(next((tmp_path / "models").rglob("sources.yml")).read_text())[
        "sources"][0]["tables"][0]
    assert table["name"] == "nucleus_fact_campaign_event"
    assert table["identifier"] == "nucleus_fact_campaign_event"
    assert table["config"]["meta"]["declared_relation"] == "nucleus.fact_campaign_event"


def test_external_source_identifier_is_safe_and_declared_relation_is_metadata(tmp_path):
    contract = _contract("main", "s", "presented",
                         external_sources=[{"relation": "Nucleus.dim campaign",
                                            "source_name": "Nucleus_dim_campaign"}])
    emit.emit_project(
        contract,
        {"presented": "select * from {{ source('raw', 'Nucleus_dim_campaign') }}"},
        str(tmp_path), mode="new")
    table = yaml.safe_load(next((tmp_path / "models").rglob("sources.yml")).read_text())[
        "sources"][0]["tables"][0]
    assert table["name"] == "Nucleus_dim_campaign"
    assert table["identifier"] == "Nucleus_dim_campaign"
    assert table["config"]["meta"] == {"declared_relation": "Nucleus.dim campaign"}
    assert "." not in table["identifier"]
    assert " " not in table["identifier"]


def test_external_source_metadata_survives_sources_file_merge(tmp_path):
    first = _contract("main", "s", "first",
                      external_sources=[{"relation": "nucleus.dim_campaign",
                                         "source_name": "nucleus_dim_campaign"}])
    second = _contract("main", "s", "second",
                       external_sources=[{"relation": "nucleus.dim_campaign",
                                          "source_name": "nucleus_dim_campaign"}])
    emit.emit_project(first, {
        "first": "select * from {{ source('raw', 'nucleus_dim_campaign') }}",
    }, str(tmp_path), mode="new")
    emit.emit_project(second, {
        "second": "select * from {{ source('raw', 'nucleus_dim_campaign') }}",
    }, str(tmp_path), mode="update")
    tables = yaml.safe_load(next((tmp_path / "models").rglob("sources.yml")).read_text())[
        "sources"][0]["tables"]
    table = next(item for item in tables if item["name"] == "nucleus_dim_campaign")
    assert table["identifier"] == "nucleus_dim_campaign"
    assert table["config"]["meta"]["declared_relation"] == "nucleus.dim_campaign"


def test_external_source_must_be_declared_and_used(tmp_path):
    contract = _contract("main", "s", "t",
                         external_sources=[{"relation": "raw.orders", "source_name": "raw_orders"}])
    with pytest.raises(ValueError, match="undeclared source"):
        emit.assemble_estate([(contract, "select * from {{ source('raw', 'other') }}")], str(tmp_path))
    with pytest.raises(ValueError, match="must be used"):
        emit.assemble_estate([(contract, "select 1 as id")], str(tmp_path / "missing"))


def test_commented_source_calls_do_not_count(tmp_path):
    contract = _contract("main", "s", "t",
                         external_sources=[{"relation": "raw.orders", "source_name": "raw_orders"}])
    with pytest.raises(ValueError, match="must be used"):
        emit.assemble_estate([(contract, "-- source('raw', 'raw_orders')\nselect 1 as id")],
                              str(tmp_path))


def test_emit_requires_authored_sql_instead_of_writing_stub(tmp_path):
    with pytest.raises(ValueError, match="authored SQL"):
        emit.emit_project(_contract("main", "s", "t"), {}, str(tmp_path), mode="new")


def test_conflicting_contracts_for_one_relation_fail(tmp_path):
    first = _contract("main", "s", "t")
    conflicting = _contract("main", "s", "t")
    conflicting["schema"][0]["properties"].append({"name": "other", "physicalType": "STRING"})
    with pytest.raises(ValueError, match="conflicting"):
        emit.assemble_estate([(first, "select 1 as id"), (conflicting, "select 1 as id")], str(tmp_path))


def test_estate_manifest_preserves_unresolved_reviews(tmp_path):
    contract = _contract("main", "s", "t")
    unresolved = {"status": "proposal", "column": "id", "current": "id", "proposed": "Id"}
    contract["customProperties"].append({"property": "x-review-items", "value": [unresolved]})
    emit.assemble_estate([(contract, "select 1 as id")], str(tmp_path), mode="new")
    manifest = json.loads((tmp_path / "contract-manifest.json").read_text())
    assert len(manifest) == 1
    assert {key: manifest[0][key] for key in (
        "relation", "node_id", "dependencies", "external_sources", "unresolved_reviews")} == {
        "relation": {"catalog": "main", "schema": "s", "table": "t"},
        "node_id": "s__t", "dependencies": [], "external_sources": [],
        "unresolved_reviews": [unresolved]}
    assert manifest[0]["contract_fingerprint"] and manifest[0]["sql_fingerprint"]


def test_estate_manifest_keeps_detector_findings_non_blocking(tmp_path):
    contract = _contract("main", "s", "t")
    finding = {"status": "human_review_required", "column": "id"}
    contract["customProperties"] += [
        {"property": "x-review-items", "value": [finding]},
        {"property": "x-inconsistency-summary", "value": {"human_review_required": 1}},
    ]

    emit.assemble_estate([(contract, "select 1 as id")], str(tmp_path), mode="new")
    manifest = json.loads((tmp_path / "contract-manifest.json").read_text())

    assert manifest[0]["unresolved_reviews"] == []
    assert manifest[0]["inconsistency_summary"] == {"human_review_required": 1}


def test_assemble_estate_coalesces_identical_relations(tmp_path):
    """Identical contract units collapse to one named relation, never a suffixed duplicate."""
    out = tmp_path / "estate"
    sql = "select cast(1 as bigint) as id from {{ source('raw','orders') }}"
    contract = _contract("main", "cleansed", "orders")
    emit.assemble_estate([(contract, sql), (contract, sql)],
                         str(out), estate={"orders"})
    layer = out / "models" / "served"
    files = sorted(p.name for p in layer.glob("*.sql"))
    assert files == ["cleansed__orders.sql"]
    assert "source('raw','orders')" in (layer / files[0]).read_text()
    schema = _schema(out)
    assert {m["name"] for m in schema["models"]} == {"cleansed__orders"}


def test_assemble_estate_coalesces_equal_contracts_with_reordered_properties(tmp_path):
    first = _contract("main", "cleansed", "orders")
    reordered = _contract("main", "cleansed", "orders")
    reordered["customProperties"].reverse()
    emit.assemble_estate([(first, "select 1 as id"), (reordered, "select 1 as id")], str(tmp_path))
    assert list((tmp_path / "models" / "served").glob("*.sql")) == [
        tmp_path / "models" / "served" / "cleansed__orders.sql"]


def test_assemble_cli_uses_canonical_and_authored_manifests(tmp_path):
    contract = _contract("main", "cleansed", "orders")
    contract_path = tmp_path / "contract.yaml"
    sql_path = tmp_path / "orders.sql"
    contracts_path = tmp_path / "contract-manifest.json"
    authored_path = tmp_path / "authored-manifest.json"
    contract_path.write_text(yaml.safe_dump(contract))
    sql_path.write_text("select 1 as id")
    contracts_path.write_text(json.dumps([{
        "relation": {"catalog": "main", "schema": "cleansed", "table": "orders"},
        "node_id": "cleansed__orders", "contract": contract_path.name, "dependencies": [],
    }]))
    authored_path.write_text(json.dumps({"authored_sql": {"cleansed__orders": sql_path.name},
                                         "staging": {}}))
    out = tmp_path / "project"
    assert assemble.main(["assemble_estate.py", str(contracts_path), str(authored_path), str(out)]) == 0
    assert (out / "models" / "served" / "cleansed__orders.sql").exists()


@pytest.mark.parametrize("authored, message", [
    ({"authored_sql": {}, "staging": {}}, "missing authored SQL"),
    ({"authored_sql": {"cleansed__orders": "orders.sql", "extra": "extra.sql"}, "staging": {}},
     "unknown authored SQL"),
])
def test_assemble_cli_rejects_manifest_node_mismatch(tmp_path, authored, message):
    contract = _contract("main", "cleansed", "orders")
    contract_path = tmp_path / "contract.yaml"
    contracts_path = tmp_path / "contract-manifest.json"
    authored_path = tmp_path / "authored-manifest.json"
    contract_path.write_text(yaml.safe_dump(contract))
    contracts_path.write_text(json.dumps([{
        "node_id": "cleansed__orders", "contract": contract_path.name, "dependencies": [],
    }]))
    authored_path.write_text(json.dumps(authored))
    with pytest.raises(ValueError, match=message):
        assemble.main(["assemble_estate.py", str(contracts_path), str(authored_path), str(tmp_path / "out")])


def test_assemble_rejects_artifact_path_escape_and_unsafe_staging_name(tmp_path):
    contract = _contract("main", "cleansed", "orders")
    contract_path = tmp_path / "contract.yaml"
    contract_path.write_text(yaml.safe_dump(contract))
    contracts = tmp_path / "contract-manifest.json"
    contracts.write_text(json.dumps([{
        "node_id": "cleansed__orders", "contract": contract_path.name,
    }]))
    authored = tmp_path / "authored-manifest.json"
    authored.write_text(json.dumps({
        "authored_sql": {"cleansed__orders": "../outside.sql"}, "staging": {},
    }))
    with pytest.raises(ValueError, match="escapes"):
        assemble._units(contracts, authored)

    sql = tmp_path / "orders.sql"
    sql.write_text("select 1 as id")
    authored.write_text(json.dumps({
        "authored_sql": {"cleansed__orders": sql.name},
        "staging": {"cleansed__orders": {"../../outside": sql.name}},
    }))
    with pytest.raises(ValueError, match="invalid staging map"):
        assemble._units(contracts, authored)


def test_dependency_rejects_executable_source_call(tmp_path):
    upstream = _contract("main", "nucleus", "Dim_Campaign")
    served = _contract("main", "served", "campaign", dependencies=["nucleus.Dim_Campaign"])
    sql = "select id from {{ ref('nucleus__Dim_Campaign') }} join {{ source('raw', 'campaign') }} using (id)"
    with pytest.raises(ValueError, match=r"source\(\) calls"):
        emit.assemble_estate([(upstream, "select 1 as id"), (served, sql)], str(tmp_path))


def test_dependency_rejects_executable_staging_source_call(tmp_path):
    upstream = _contract("main", "nucleus", "Dim_Campaign")
    served = _contract("main", "served", "campaign", dependencies=["nucleus.Dim_Campaign"])
    sql = "select id from {{ ref('nucleus__Dim_Campaign') }}"
    staging = {"eph_campaign": "select * from {{ source('raw', 'campaign') }}"}
    with pytest.raises(ValueError, match=r"source\(\) calls"):
        emit.assemble_estate([(upstream, "select 1 as id"), (served, sql, staging)], str(tmp_path))


def test_commented_ref_does_not_satisfy_dependency(tmp_path):
    upstream = _contract("main", "nucleus", "Dim_Campaign")
    served = _contract("main", "served", "campaign", dependencies=["nucleus.Dim_Campaign"])
    sql = "-- {{ ref('nucleus__Dim_Campaign') }}\nselect 1 as id"
    with pytest.raises(ValueError, match="Jinja inside SQL comments"):
        emit.assemble_estate([(upstream, "select 1 as id"), (served, sql)], str(tmp_path))


def test_commented_source_does_not_create_source_yaml(tmp_path):
    sql = "{# {{ source('raw', 'ignored') }} #}\n/* {{ source('raw', 'ignored') }} */\n-- {{ source('raw', 'ignored') }}\nselect 1 as id"
    with pytest.raises(ValueError, match="Jinja inside SQL comments"):
        emit.assemble_estate([(_contract("main", "s", "leaf"), sql)], str(tmp_path), mode="new")


def test_commented_staging_source_does_not_create_source_yaml(tmp_path):
    staging = {"eph_leaf": "-- {{ source('raw', 'ignored') }}\nselect 1 as id"}
    with pytest.raises(ValueError, match="Jinja inside SQL comments"):
        emit.assemble_estate([(_contract("main", "s", "leaf"), "select 1 as id", staging)],
                             str(tmp_path), mode="new")


def test_assemble_estate_resolves_relationship_through_table_alias(tmp_path):
    canvas = _batch_contract("Fivetran.braze.Canvas")
    canvas["schema"][0]["properties"] = [{"name": "CanvasId", "physicalType": "STRING"}]
    event = _batch_contract("canvas_event")
    event["schema"][0]["properties"] = [{
        "name": "CanvasId", "physicalType": "STRING", "customProperties": [
            {"property": "x-dq", "value": "F: Maps to Canvas.CanvasId"},
        ],
    }]
    out = tmp_path / "estate_alias"
    emit.assemble_estate([
        (canvas, "select 'canvas' as CanvasId"),
        (event, "select 'canvas' as CanvasId"),
    ], str(out))
    schema = _schema(out)
    event_model = next(model for model in schema["models"] if model["name"] == "canvas_event")
    test = event_model["columns"][0]["data_tests"][0]
    assert test["relationships"]["arguments"]["to"] == "ref('Fivetran_braze_Canvas')"


def test_assemble_estate_unmaps_relationship_with_missing_target_field(tmp_path):
    campaign = _batch_contract("Campaign")
    campaign["schema"][0]["properties"] = [{"name": "CampaignId", "physicalType": "STRING"}]
    event = _batch_contract("campaign_event")
    event["schema"][0]["properties"] = [{
        "name": "CampaignId", "physicalType": "STRING", "customProperties": [
            {"property": "x-dq", "value": "F: Maps to Campaign.id"},
        ],
    }]
    out = tmp_path / "estate_missing_relationship_field"
    emit.assemble_estate([
        (campaign, "select 'campaign' as CampaignId"),
        (event, "select 'campaign' as CampaignId"),
    ], str(out))
    event_model = next(model for model in _schema(out)["models"] if model["name"] == "campaign_event")
    column = event_model["columns"][0]
    assert column.get("data_tests", []) == []
    assert column["config"]["meta"]["dq_unmapped"] == ["Maps to Campaign.id"]


def test_reemit_same_table_is_idempotent(tmp_path):
    """The point of update mode: re-converting the same table UPDATES the model in place, it does not
    spray orders_2/orders_3 on every run. schema/sources/contract still MERGE."""
    out = tmp_path / "multi"
    emit.emit_project(_batch_contract("orders"),
                      {"orders": "select 1 as id from {{ source('raw', 'orders') }}"}, str(out))
    emit.emit_project(_batch_contract("orders"), {"orders": "select 2 as id"}, str(out))
    model_files = sorted(p.name for p in (out / "models").rglob("*.sql"))
    assert model_files == ["orders.sql"]  # one model, overwritten
    assert "select 2 as id" in (out / "models" / "cleansed" / "orders.sql").read_text()
    schema = _schema(out)
    assert {m["name"] for m in schema["models"]} == {"orders"}


def test_repeat_assembly_updates_same_node_and_reports_delta(tmp_path):
    out = tmp_path / "project"
    first = _contract("main", "cleansed", "orders")
    emit.assemble_estate([(first, "select cast(1 as bigint) as id")], str(out))

    reviewed = _contract("main", "cleansed", "orders")
    reviewed["schema"][0]["properties"][0]["physicalType"] = "STRING"
    report = emit.assemble_estate(
        [(reviewed, "select cast(1 as string) as id")], str(out))

    assert report["added_nodes"] == []
    assert report["changed_contracts"] == ["cleansed__orders"]
    assert report["changed_sql"] == ["cleansed__orders"]
    assert [path.name for path in (out / "models").rglob("*.sql")] == ["cleansed__orders.sql"]
    manifest = json.loads((out / "contract-manifest.json").read_text())
    assert [entry["node_id"] for entry in manifest].count("cleansed__orders") == 1


def test_models_mirror_source_layer(tmp_path):
    """scd2 -> models/bronze/, batch -> models/cleansed/."""
    out = tmp_path / "layers"
    emit.emit_project(_CONTRACT, _MODELS, str(out))  # scd2
    emit.emit_project(_batch_contract("orders"), {"orders": "select 1 as id"}, str(out))  # batch
    assert (out / "models" / "bronze" / "Fivetran_braze_users.sql").exists()
    assert (out / "models" / "cleansed" / "orders.sql").exists()


def test_update_never_overwrites_existing_project_config(tmp_path):
    """Pointed at a real dbt project, update mode leaves dbt_project.yml + profiles.yml untouched."""
    out = tmp_path / "existing"
    out.mkdir()
    (out / "dbt_project.yml").write_text("name: their_project\nprofile: their_profile\nvars:\n  foo: bar\n")
    (out / "profiles.yml").write_text("their_profile:\n  target: prod\n")
    emit.emit_project(_batch_contract("orders"),
                      {"orders": "select 1 as id from {{ source('raw', 'orders') }}"}, str(out))
    assert "their_project" in (out / "dbt_project.yml").read_text()
    assert "foo: bar" in (out / "dbt_project.yml").read_text()  # their vars survive
    assert "target: prod" in (out / "profiles.yml").read_text()


def test_packages_merge_keeps_existing_and_adds_dbt_utils(tmp_path):
    out = tmp_path / "pkg"
    out.mkdir()
    (out / "packages.yml").write_text(yaml.safe_dump(
        {"packages": [{"package": "calogica/dbt_expectations", "version": "0.10.4"}]}))
    emit.emit_project(_batch_contract("orders"), {"orders": "select 1 as id"}, str(out))
    pkgs = yaml.safe_load((out / "packages.yml").read_text())["packages"]
    names = {p["package"] for p in pkgs}
    assert "calogica/dbt_expectations" in names  # existing kept
    assert "dbt-labs/dbt_utils" in names  # ours added


def test_macros_not_clobbered_in_update_mode(tmp_path):
    """A macro the target project already ships wins; update mode must not overwrite it."""
    out = tmp_path / "macros_proj"
    (out / "macros" / "utils").mkdir(parents=True)
    (out / "macros" / "utils" / "kingfisher_key.sql").write_text("-- CUSTOMER OWNED, DO NOT TOUCH")
    emit.emit_project(_CONTRACT, _MODELS, str(out), pattern_pack=str(_KF_PACK))
    assert (out / "macros" / "utils" / "kingfisher_key.sql").read_text() == "-- CUSTOMER OWNED, DO NOT TOUCH"
    # other pack macros still copied in
    assert (out / "macros" / "scd2" / "scd2.sql").exists()


def test_known_table_wide_tag_skip_macro_is_upgraded_in_update_mode(tmp_path):
    out = tmp_path / "tag_macro_proj"
    macro = out / "macros" / "helper_macros" / "apply_databricks_tags.sql"
    macro.parent.mkdir(parents=True)
    macro.write_text('{% macro apply_databricks_tags(x) %}Skipping tag application{% endmacro %}')

    emit.emit_project(_CONTRACT, _MODELS, str(out), pattern_pack=str(_KF_PACK))

    upgraded = macro.read_text()
    assert "Skipping tag application" not in upgraded
    assert "UNSET TAGS" in upgraded


def test_sources_merged_into_existing_raw_source_no_duplicate(tmp_path):
    """A project that already defines source 'raw' must get our table appended to THAT file, never a
    second competing 'raw' source (dbt errors on a duplicated source)."""
    out = tmp_path / "src_proj"
    (out / "models" / "staging").mkdir(parents=True)
    (out / "models" / "staging" / "sources.yml").write_text(yaml.safe_dump(
        {"version": 2, "sources": [{"name": "raw", "schema": "real_upstream",
                                     "tables": [{"name": "existing"}]}]}))
    emit.emit_project(_batch_contract("orders"),
                      {"orders": "select 1 as id from {{ source('raw', 'orders') }}"}, str(out))
    src_files = list((out / "models").rglob("sources.yml"))
    assert len(src_files) == 1  # merged in place, no rival file
    raws = [s for f in src_files for s in yaml.safe_load(f.read_text())["sources"] if s["name"] == "raw"]
    assert len(raws) == 1
    assert {t["name"] for t in raws[0]["tables"]} == {"existing", "orders"}
    assert raws[0]["schema"] == "real_upstream"  # their schema preserved


def test_new_mode_rewrites_scaffolding(tmp_path):
    out = tmp_path / "newmode"
    out.mkdir()
    (out / "dbt_project.yml").write_text("name: stale\n")
    emit.emit_project(_batch_contract("orders"), {"orders": "select 1 as id"}, str(out), mode="new")
    assert "name: kf_contract" in (out / "dbt_project.yml").read_text()
