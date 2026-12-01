from __future__ import annotations

import ast
import importlib.util
import hashlib
import json
from pathlib import Path
import shutil

import yaml
import pytest


SCRIPT = Path(__file__).parents[1] / "author-dbt-model/scripts/plan.py"
SPEC = importlib.util.spec_from_file_location("deterministic_author", SCRIPT)
planner = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(planner)
PARSER_SCRIPT = Path(__file__).parents[1] / "parse-mapping-spec/scripts/parse.py"
PARSER_SPEC = importlib.util.spec_from_file_location("design_contract_packager", PARSER_SCRIPT)
parser = importlib.util.module_from_spec(PARSER_SPEC)
PARSER_SPEC.loader.exec_module(parser)


def _property(name, data_type="STRING", *, source="", transform="", contributors=None):
    custom = []
    if source:
        custom.append({"property": "x-source-field", "value": source})
    if transform:
        custom.append({"property": "x-transform", "value": transform})
    if contributors is not None:
        custom.append({"property": "x-source-contributors", "value": contributors})
    return {"name": name, "physicalType": data_type, "customProperties": custom}


def _contract(name, properties, *, schema="", external=None, dependencies=None, logic=None):
    custom = [
        {"property": "x-relation", "value": {"catalog": "", "schema": schema, "table": name}},
        {"property": "x-materialization", "value": {"mode": "view"}},
    ]
    if external is not None:
        custom.append({"property": "x-external-sources", "value": external})
    if dependencies is not None:
        custom.append({"property": "x-dependencies", "value": dependencies})
    if logic is not None:
        custom.append({"property": "x-relation-logic", "value": logic})
    return {"schema": [{"name": name, "properties": properties}], "customProperties": custom}


def _manifest(tmp_path, contracts, plans=None, evidence=None, origins=None):
    plans = plans or {}
    evidence = evidence or {}
    origins = origins or {}
    entries = []
    for node_id, contract in contracts.items():
        directory = tmp_path / node_id
        directory.mkdir()
        path = directory / "contract.yaml"
        path.write_text(yaml.safe_dump(contract, sort_keys=False))
        brief = directory / "constraint-brief.md"
        brief.write_text(f"Target table: {contract['schema'][0]['name']}\n")
        entry = {
            "node_id": node_id,
            "contract": str(path.relative_to(tmp_path)),
            "contract_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "brief": str(brief.relative_to(tmp_path)),
            "brief_sha256": hashlib.sha256(brief.read_bytes()).hexdigest(),
        }
        if node_id in origins:
            entry["origin"] = origins[node_id]
        if node_id in plans:
            plan_path = directory / "authoring-plan.json"
            plan_path.write_text(json.dumps(plans[node_id], indent=2) + "\n")
            plan_format = ("relational-plan-v1"
                           if plans[node_id].get("kind") == "relational_plan"
                           else "sql-prefix-v1")
            entry["authoring_plan"] = {
                "format": plan_format, "path": str(plan_path.relative_to(tmp_path)),
                "sha256": hashlib.sha256(plan_path.read_bytes()).hexdigest(),
            }
        if node_id in evidence:
            evidence_path = directory / "authoring-evidence.json"
            evidence_path.write_text(json.dumps(evidence[node_id], indent=2) + "\n")
            entry["authoring_evidence"] = {
                "format": "pyspark-source-v1",
                "path": str(evidence_path.relative_to(tmp_path)),
                "sha256": hashlib.sha256(evidence_path.read_bytes()).hexdigest(),
            }
        entries.append(entry)
    path = tmp_path / "contract-manifest.json"
    path.write_text(json.dumps(entries, indent=2) + "\n")
    path.with_name("contract-pack.sha256").write_text(
        hashlib.sha256(path.read_bytes()).hexdigest() + "\n")
    return path


def _planned_events(tmp_path):
    contract = _contract("events", [_property("EventId", source="event_id")],
                         external=[{"relation": "events", "source_name": "events"}])
    manifest = _manifest(tmp_path, {"events": contract})
    return manifest, planner.plan_manifest(manifest, tmp_path / "out")


def test_planner_renders_external_projection_and_resolves_derived_aliases(tmp_path):
    contract = _contract("Campaign_tag", [
        _property("CampaignId", source="campaign_id"),
        _property("FivetranSyncedDateTime", "TIMESTAMP", source="_fivetran_synced"),
        _property("Meta_SourceSlotId", "INT", transform='col("slot")'),
        _property("slot", "INT", transform=(
            'date_format(col("FivetranSyncedDateTime"), \'yyyyMMdd\').cast(IntegerType())')),
    ], external=[{"relation": "Campaign_tag", "source_name": "Campaign_tag"}])

    result = planner.plan_manifest(_manifest(tmp_path, {"Campaign_tag": contract}), tmp_path / "out")
    sql = (tmp_path / "out/sql/Campaign_tag.sql").read_text()

    assert result["all_supported"] is True
    assert result["summary"] == {"total": 1, "deterministic": 1, "agent_required": 0}
    assert "cast(`campaign_id` as string) as CampaignId" in sql
    assert "cast(date_format(`_fivetran_synced`, 'yyyyMMdd') as int) as Meta_SourceSlotId" in sql
    assert "from {{ source('raw', 'Campaign_tag') }}" in sql


@pytest.mark.parametrize(("name", "transform", "expected"), [
    ("SystemInstanceID", "SystemInstanceID = '201'",
     "cast('201' as string) as SystemInstanceID"),
    ("SystemInstanceID", "Filter for : SystemInstanceID = '201'",
     "cast('201' as string) as SystemInstanceID"),
    ("Type", "Not included in lite_atg_campaign", "cast(null as string) as Type"),
])
def test_planner_renders_documented_simple_transform(tmp_path, name, transform, expected):
    contract = _contract("campaign", [
        _property("CampaignId", source="campaign_id"),
        _property(name, source=name, transform=transform),
    ], external=[{"relation": "campaign", "source_name": "campaign"}])

    result = planner.plan_manifest(_manifest(
        tmp_path, {"campaign": contract}), tmp_path / "out")
    sql = (tmp_path / "out/sql/campaign.sql").read_text()

    assert result["summary"] == {"total": 1, "deterministic": 1, "agent_required": 0}
    assert expected in sql


def test_planner_renders_documented_plus_hash(tmp_path):
    contract = _contract("promotion", [
        _property("Meta_DataProviderKey", "INT", source="provider_key"),
        _property("PromotionID", source="promotion_id"),
        _property("SalesOrganisationID", source="sales_organisation_id"),
        _property("DimPromotionKey", "BIGINT", source="DimPromotionKey",
                  transform=(
                      "xxhash64(Meta_DataProviderKey + PromotionID + SalesOrganisationID)")),
    ], external=[{"relation": "promotion", "source_name": "promotion"}])

    result = planner.plan_manifest(_manifest(
        tmp_path, {"promotion": contract}), tmp_path / "out")
    sql = (tmp_path / "out/sql/promotion.sql").read_text()

    assert result["summary"]["deterministic"] == 1
    assert "xxhash64(cast(`provider_key` as int), cast(`promotion_id` as string), " in sql


def test_planner_renders_union_contributors_by_branch(tmp_path):
    campaign = _contract("Dim_Campaign_Tag", [_property("CampaignTag", source="CampaignTag")],
                         schema="nucleus", external=[{"relation": "campaign", "source_name": "campaign"}])
    canvas = _contract("dim_canvas_tag", [_property("CanvasTag", source="CanvasTag")],
                       schema="nucleus", external=[{"relation": "canvas", "source_name": "canvas"}])
    target = _contract("dim_campaign_canvas_tag_bqui", [
        _property("CampaignCanvasTag", contributors=[
            {"source_relation": "nucleus.Dim_Campaign_Tag", "source_field": "CampaignTag", "transform": ""},
            {"source_relation": "nucleus.dim_canvas_tag", "source_field": "CanvasTag", "transform": ""},
        ]),
        _property("IsCampaign", "BOOLEAN", contributors=[
            {"source_relation": "nucleus.Dim_Campaign_Tag", "source_field": "CampaignTag",
             "transform": "(COALESCE(NOT CampaignTag IS NULL, FALSE))"},
            {"source_relation": "nucleus.dim_canvas_tag", "source_field": "", "transform": "FALSE"},
        ]),
    ], schema="marketing_and_behaviour",
       dependencies=["nucleus.Dim_Campaign_Tag", "nucleus.dim_canvas_tag"], logic=[
           {"join_type": "union", "source_schema": "nucleus",
            "source_table": "dim_campaign_tag"},
           {"join_type": "", "source_schema": "nucleus", "source_table": "dim_canvas_tag"},
       ])
    manifest = _manifest(tmp_path, {
        "nucleus__Dim_Campaign_Tag": campaign,
        "nucleus__dim_canvas_tag": canvas,
        "marketing_and_behaviour__dim_campaign_canvas_tag_bqui": target,
    })

    result = planner.plan_manifest(manifest, tmp_path / "out")
    sql = (tmp_path / "out/sql/marketing_and_behaviour__dim_campaign_canvas_tag_bqui.sql").read_text()

    assert result["all_supported"] is True
    assert "cast(`CampaignTag` as string) as CampaignCanvasTag" in sql
    assert "cast(`CanvasTag` as string) as CampaignCanvasTag" in sql
    assert "cast((COALESCE(NOT CampaignTag IS NULL, FALSE)) as boolean) as IsCampaign" in sql
    assert "cast(FALSE as boolean) as IsCampaign" in sql
    assert "union distinct" in sql


@pytest.mark.parametrize(("logic", "reason"), [
    ([{"join_type": "projection", "source_table": "events", "where_clause": "rn = 1"}],
     "where_clause"),
    ([{"join_type": "union", "source_table": "events", "source_transform": "deduplicate"}],
     "source_transform"),
    ([{"join_type": "projection", "source_table": "events", "join_condition": "a.id = b.id"}],
     "join_condition"),
    ([{"join_type": "projection", "source_table": "events",
       "source_transform": "row_number() over (partition by id order by ts desc) = 1"}],
     "source_transform"),
    ([{"join_type": "projection", "source_table": "events",
       "source_transform": "exclude test accounts"}], "source_transform"),
    ([{"join_type": "projection", "source_table": "events",
       "source_transform": "to_json(attributes)"}], "source_transform"),
])
def test_planner_routes_unconsumed_relation_logic_to_agent(tmp_path, logic, reason):
    source = _contract("events", [_property("EventId", source="event_id")],
                       external=[{"relation": "events", "source_name": "events"}])
    target = _contract("event_view", [_property("EventId", source="EventId")],
                       dependencies=["events"], logic=logic)

    result = planner.plan_manifest(_manifest(
        tmp_path, {"events": source, "event_view": target}), tmp_path / "out")
    work = json.loads(Path(result["agent_work"]).read_text())

    assert result["summary"] == {"total": 2, "deterministic": 1, "agent_required": 1}
    assert reason in work["models"][0]["reasons"][0]


def test_planner_matches_dependency_columns_case_insensitively(tmp_path):
    source = _contract("message_variation", [
        _property("CampaignID", source="campaign_id"),
    ], external=[{"relation": "message_variation", "source_name": "message_variation"}])
    target = _contract("Dim_Campaign_MessageVariation", [
        _property("DimCampaignKey", "BIGINT", transform=(
            "when(col('CampaignId').isNotNull(), xxhash64(lit(80), "
            "col('CampaignId'), lit(None))).otherwise(lit(None))")),
        _property("CampaignID", source="CampaignID"),
    ], schema="nucleus", dependencies=["message_variation"])

    result = planner.plan_manifest(_manifest(tmp_path, {
        "message_variation": source,
        "nucleus__Dim_Campaign_MessageVariation": target,
    }), tmp_path / "out")

    assert result["all_supported"] is True
    sql = (tmp_path / "out/sql/nucleus__Dim_Campaign_MessageVariation.sql").read_text()
    assert "case when `CampaignId` is not null" in sql


def test_planner_renders_single_source_aggregate(tmp_path):
    source = _contract("events", [
        _property("CustomerId", source="customer_id"),
        _property("SendCount", "INT", source="send_count"),
    ], external=[{"relation": "events", "source_name": "events"}])
    target = _contract("event_totals", [
        _property("CustomerId", source="CustomerId"),
        _property("TotalSends", "INT", source="SendCount",
                  transform="SUM(COALESCE(SendCount, 0))"),
    ], dependencies=["events"], logic=[{
        "join_type": "aggregate", "source_table": "events",
    }])

    result = planner.plan_manifest(_manifest(tmp_path, {
        "events": source, "event_totals": target,
    }), tmp_path / "out")

    assert result["all_supported"] is True
    sql = (tmp_path / "out/sql/event_totals.sql").read_text()
    assert "cast(SUM(COALESCE(SendCount, 0)) as int) as TotalSends" in sql
    assert "group by `CustomerId`" in sql


def test_planner_omits_empty_group_by_for_aggregate_only_model(tmp_path):
    source = _contract("events", [_property("SendCount", "INT", source="send_count")],
                       external=[{"relation": "events", "source_name": "events"}])
    target = _contract("event_totals", [
        _property("TotalSends", "INT", source="SendCount",
                  transform="SUM(COALESCE(SendCount, 0))"),
    ], dependencies=["events"], logic=[{"join_type": "aggregate", "source_table": "events"}])

    planner.plan_manifest(_manifest(
        tmp_path, {"events": source, "event_totals": target}), tmp_path / "out")
    sql = (tmp_path / "out/sql/event_totals.sql").read_text()

    assert "group by" not in sql.casefold()


def test_planner_renders_complex_model_from_contract_pack_plan(tmp_path):
    source = _contract("events", [_property("EventId", source="event_id")],
                       external=[{"relation": "events", "source_name": "events"}])
    target = _contract("event_rollup", [
        _property("EventId", source="EventId"),
    ], dependencies=["events"], logic=[{
        "join_type": "left", "source_table": "events",
    }])
    plan = {
        "schema_version": 1, "kind": "sql_prefix_projection",
        "sql_prefix": "with prepared as (select EventId from {{ ref('events') }})",
        "final_source": "prepared", "output_columns": ["EventId"],
        "provenance": [{"implementation_sha256": "abc"}],
        "relation_logic_sha256": hashlib.sha256(json.dumps(
            target["customProperties"][-1]["value"],
            sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
    }

    result = planner.plan_manifest(_manifest(tmp_path, {
        "events": source, "event_rollup": target,
    }, {"event_rollup": plan}), tmp_path / "out")

    assert result["all_supported"] is True
    assert result["summary"] == {"total": 2, "deterministic": 2, "agent_required": 0}
    sql = (tmp_path / "out/sql/event_rollup.sql").read_text()
    assert "with prepared as" in sql
    assert "from prepared" in sql


def test_authoring_plan_does_not_repeat_prefix_transforms(tmp_path):
    source = _contract("events", [
        _property("Payload", "MAP<STRING,STRING>", source="payload"),
    ], external=[{"relation": "events", "source_name": "events"}])
    target = _contract("event_rollup", [
        _property("Payload", "STRING", source="Payload",
                  transform="to_json(col('Payload'))"),
        _property("PayloadHash", "BIGINT", source="PayloadHash",
                  transform="xxhash64(col('Payload'))"),
    ], dependencies=["events"], logic=[{"join_type": "left", "source_table": "events"}])
    plan = {
        "schema_version": 1, "kind": "sql_prefix_projection",
        "sql_prefix": (
            "with prepared as (select to_json(Payload) as Payload "
            "from {{ ref('events') }})"),
        "final_source": "prepared", "output_columns": ["Payload", "PayloadHash"],
        "provenance": [{"implementation_sha256": "abc"}],
    }

    planner.plan_manifest(_manifest(
        tmp_path, {"events": source, "event_rollup": target},
        {"event_rollup": plan}), tmp_path / "out")
    sql = (tmp_path / "out/sql/event_rollup.sql").read_text()

    assert sql.casefold().count("to_json(") == 1
    assert "xxhash64(cast(`Payload` as string))" in sql


def test_planner_compiles_relational_join_plan(tmp_path):
    target = _contract("customer_orders", [
        _property("OrderId", "BIGINT", source="OrderId"),
        _property("CustomerName", "STRING", source="CustomerName"),
    ], external=[
        {"relation": "raw.orders", "source_name": "raw_orders"},
        {"relation": "raw.customers", "source_name": "raw_customers"},
    ])
    plan = {
        "schema_version": 1,
        "kind": "relational_plan",
        "inputs": [
            {"id": "left_input", "kind": "source", "source_name": "raw_orders"},
            {"id": "right_input", "kind": "source", "source_name": "raw_customers"},
        ],
        "stages": [{
            "id": "joined", "operation": "join", "left": "left_input", "right": "right_input",
            "left_alias": "orders", "right_alias": "customers", "join_type": "left",
            "condition": {"op": "eq", "args": [
                {"column": "orders.CustomerId"}, {"column": "customers.CustomerId"}]},
            "select": [
                {"name": "OrderId", "expression": {"column": "orders.OrderId"}},
                {"name": "CustomerName", "expression": {"column": "customers.Name"}},
            ],
        }],
        "final_stage": "joined",
        "output_columns": ["OrderId", "CustomerName"],
        "provenance": [{"relative_path": "transform.py", "implementation_sha256": "sha"}],
    }

    result = planner.plan_manifest(
        _manifest(tmp_path, {"customer_orders": target}, {"customer_orders": plan}),
        tmp_path / "out")

    sql = (tmp_path / "out/sql/customer_orders.sql").read_text()
    assert result["all_supported"] is True
    assert "{{ source('raw', 'raw_orders') }}" in sql
    assert "{{ source('raw', 'raw_customers') }}" in sql
    assert "from left_input as orders" in sql.casefold()
    assert "left join right_input as customers" in sql.casefold()
    assert "orders.CustomerId = customers.CustomerId" in sql
    assert "cast(`OrderId` as bigint) as OrderId" in sql


def test_planner_compiles_designer_approved_plan_without_implementation(tmp_path):
    target = _contract("customer_orders", [
        _property("OrderId", "BIGINT", source="OrderId"),
    ], external=[{"relation": "raw.orders", "source_name": "raw_orders"}])
    plan = {
        "schema_version": 1, "kind": "relational_plan",
        "inputs": [{"id": "orders", "kind": "source", "source_name": "raw_orders"}],
        "stages": [{
            "id": "projected", "operation": "project", "input": "orders",
            "select": [{"name": "OrderId", "expression": {"column": "OrderId"}}],
        }],
        "final_stage": "projected", "output_columns": ["OrderId"],
        "provenance": [{"kind": "designer_authored"}],
    }
    contract_path = tmp_path / "contract.yaml"
    contract_path.write_text(yaml.safe_dump(target, sort_keys=False))
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps(plan, indent=2) + "\n")
    pack = tmp_path / "pack"
    parser.package_design_contract(
        str(contract_path), str(pack), "data-design", str(plan_path))

    result = planner.plan_manifest(pack / "contract-manifest.json", tmp_path / "out")

    assert result["all_supported"] is True
    assert "from orders" in (tmp_path / "out/sql/customer_orders.sql").read_text().casefold()


def test_planner_rejects_unapproved_design_origin(tmp_path):
    contract = _contract("events", [_property("EventId", source="event_id")],
                         external=[{"relation": "events", "source_name": "events"}])

    with pytest.raises(ValueError, match="design origin requires approved_by"):
        planner.plan_manifest(_manifest(
            tmp_path, {"events": contract}, origins={"events": {"mode": "design"}}),
            tmp_path / "out")


def test_planner_checks_migration_plan_against_implementation_provenance(tmp_path):
    approved = "a" * 64
    contract = _contract("events", [_property("EventId", source="event_id")],
                         external=[{"relation": "events", "source_name": "events"}])
    contract["customProperties"].append({
        "property": "x-implementation-files",
        "value": [{"relative_path": "events.py", "sha256": approved}],
    })
    plan = {
        "schema_version": 1, "kind": "sql_prefix_projection",
        "sql_prefix": "with prepared as (select event_id as EventId from {{ source('raw', 'events') }})",
        "final_source": "prepared", "output_columns": ["EventId"],
        "provenance": [{"implementation_sha256": approved}],
    }

    result = planner.plan_manifest(_manifest(
        tmp_path, {"events": contract}, {"events": plan},
        origins={"events": {"mode": "migration"}},
    ), tmp_path / "out")

    assert result["all_supported"] is True

    plan["provenance"] = [{"implementation_sha256": "b" * 64}]
    mismatch_root = tmp_path / "mismatch"
    mismatch_root.mkdir()
    with pytest.raises(ValueError, match="authoring plan provenance does not match"):
        planner.plan_manifest(_manifest(
            mismatch_root, {"events": contract}, {"events": plan},
            origins={"events": {"mode": "migration"}},
        ), tmp_path / "mismatch-out")


def test_planner_renders_evidence_backed_pyspark_derivations(tmp_path):
    source = _contract("Campaign_tag", [
        _property("CampaignId", source="campaign_id"),
        _property("CampaignTag", source="campaign_tag"),
        _property("Attributes", "MAP<STRING,STRING>", source="attributes"),
    ],
                       external=[{"relation": "campaign", "source_name": "campaign"}])
    target = _contract("Dim_Campaign_Tag", [
        _property("DimCampaignTagKey", "BIGINT", source="DimCampaignTagKey",
                  transform=("xxhash64(col('Meta_DataProviderKey'), col('CampaignId'), "
                             "col('CampaignTag'))")),
        _property("DimCampaignKey", "BIGINT", source="DimCampaignKey",
                  transform=("when(col('CampaignId').isNotNull(), xxhash64(lit(80), "
                             "col('CampaignId'), lit(None))).otherwise(lit(None))")),
        _property("CampaignId", source="CampaignId", transform="col('CampaignId').cast(StringType())"),
        _property("CampaignTag", source="CampaignTag", transform="col('CampaignTag').cast(StringType())"),
        _property("Banner", source="Banner", transform="'BQUI'"),
        _property("IsTrade", "BOOLEAN", source="IsTrade",
                  transform="when(lit('BQUI') == 'TPUK', lit(1)).otherwise(lit(0))"),
        _property("Meta_DataProviderKey", "INT", source="Meta_DataProviderKey", transform="lit(80)"),
        _property("Attributes", "MAP<STRING,STRING>", source="Attributes"),
        _property("Meta_ProcessingSlotId", "INT", source="Meta_ProcessingSlotId",
                  transform="date_format(current_date(), 'yyyyMMdd').cast(IntegerType())"),
        _property("Meta_DataHash", "BIGINT", source="Meta_DataHash",
                  transform=("xxhash64(col('DimCampaignTagKey'), col('DimCampaignKey'), "
                             "col('CampaignId'), col('CampaignTag'), col('Attributes'))")),
    ], schema="nucleus", dependencies=["Campaign_tag"])

    result = planner.plan_manifest(_manifest(tmp_path, {
        "Campaign_tag": source, "nucleus__Dim_Campaign_Tag": target,
    }), tmp_path / "out")

    sql = (tmp_path / "out/sql/nucleus__Dim_Campaign_Tag.sql").read_text()
    assert result["all_supported"] is True
    assert result["summary"] == {"total": 2, "deterministic": 2, "agent_required": 0}
    assert "xxhash64(cast(80 as int), cast(`CampaignId` as string), " in sql
    assert "cast(`CampaignTag` as string)" in sql
    assert "case when cast(`CampaignId` as string) is not null" in sql
    assert "cast('BQUI' as string) as Banner" in sql
    assert "case when 'BQUI' = 'TPUK' then 1 else 0 end" in sql
    assert "date_format(current_date(), 'yyyyMMdd')" in sql
    assert "to_json(from_json(`Attributes`, 'map<string,string>'))" in sql


def test_planner_preserves_inner_pyspark_casts_in_hashes():
    properties = {"CampaignId": _property("CampaignId", source="campaign_id")}
    expression = ast.parse(
        "xxhash64(col('CampaignId').cast(StringType()))", mode="eval").body

    rendered = planner._pyspark_expression(expression, properties, ())

    assert "xxhash64(" in rendered
    assert "cast(" in rendered
    assert "as string" in rendered


def test_planner_preserves_direct_column_and_date_format_casts():
    properties = {
        "Price": _property("Price", "STRING", source="price",
                           transform="col('price').cast(IntegerType())"),
        "Slot": _property("Slot", "STRING", source="created_at",
                          transform="date_format(col('created_at'), 'yyyyMMdd').cast(LongType())"),
    }

    assert planner._raw_expression("Price", properties) == "cast(`price` as int)"
    assert planner._raw_expression("Slot", properties) == (
        "cast(date_format(`created_at`, 'yyyyMMdd') as bigint)")


def test_planner_renders_to_date_derivation():
    properties = {
        "RecordDate": _property(
            "RecordDate", "STRING", source="RecordDate",
            transform='to_date(col("Meta_SourceSlotId").cast("string"), "yyyyMMdd")'),
    }

    assert planner._raw_expression("RecordDate", properties) == (
        "to_date(cast(`Meta_SourceSlotId` as string), 'yyyyMMdd')")


def test_planner_renders_safe_to_json_derivation():
    properties = {"Attributes": _property(
        "Attributes", "STRING", source="Attributes",
        transform="to_json(col('Attributes'))")}

    assert planner._raw_expression("Attributes", properties) == "to_json(`Attributes`)"


def test_planner_escapes_quotes_and_backslashes_in_string_literals():
    assert planner._sql_literal("O'Neil\\archive\\") == "'O''Neil\\\\archive\\\\'"


def test_planner_does_not_parse_an_already_typed_complex_dependency(tmp_path):
    source = _contract("events", [
        _property("Attributes", "MAP<STRING,STRING>", source="attributes"),
    ], external=[{"relation": "events", "source_name": "events"}])
    target = _contract("event_view", [
        _property("Attributes", "MAP<STRING,STRING>", source="Attributes"),
    ], dependencies=["events"])

    result = planner.plan_manifest(_manifest(
        tmp_path, {"events": source, "event_view": target}), tmp_path / "out")
    sql = (tmp_path / "out/sql/event_view.sql").read_text()

    assert result["all_supported"] is True
    assert "from_json(`Attributes`" not in sql
    assert "`Attributes` as Attributes" in sql


def test_planner_emits_bounded_agent_residue_for_unsupported_computation(tmp_path):
    source = _contract("Campaign_tag", [_property("CampaignId", source="campaign_id")],
                       external=[{"relation": "campaign", "source_name": "campaign"}])
    target = _contract("Dim_Campaign_Tag", [
        _property("DimCampaignTagKey", "BIGINT", source="DimCampaignTagKey",
                  transform="unknown_hash(col('CampaignId'))"),
    ], schema="nucleus", dependencies=["Campaign_tag"])

    result = planner.plan_manifest(_manifest(tmp_path, {
        "Campaign_tag": source, "nucleus__Dim_Campaign_Tag": target,
    }), tmp_path / "out")
    work = json.loads(Path(result["agent_work"]).read_text())

    assert result["all_supported"] is False
    assert result["summary"] == {"total": 2, "deterministic": 1, "agent_required": 1}
    assert work["budget"] == {"max_turns": 2, "max_input_tokens": 120000}
    assert work["models"][0]["node_id"] == "nucleus__Dim_Campaign_Tag"
    assert "unsupported transform" in work["models"][0]["reasons"][0]

    residue_sql = tmp_path / "agent.sql"
    residue_sql.write_text(
        "select cast(1 as bigint) as DimCampaignTagKey "
        "from {{ ref('Campaign_tag') }}\n")
    residue = tmp_path / "residue.json"
    residue.write_text(json.dumps({
        "agent": {"fingerprint": work["fingerprint"], "turns_used": 1, "input_tokens": 12000},
        "authored_sql": {"nucleus__Dim_Campaign_Tag": residue_sql.name}, "staging": {},
    }))
    merged = json.loads(Path(planner.merge_residue(tmp_path / "out", residue)).read_text())
    assert set(merged["authored_sql"]) == {"Campaign_tag", "nucleus__Dim_Campaign_Tag"}
    assert merged["authored_sql"]["nucleus__Dim_Campaign_Tag"]["mode"] == "agent"
    assert Path(tmp_path / "out" / merged["authored_sql"][
        "nucleus__Dim_Campaign_Tag"]["path"]).read_text() == residue_sql.read_text()

    insufficient = json.loads(residue.read_text())
    insufficient["agent"]["status"] = "insufficient_information"
    insufficient["missing_facts"] = ["missing join condition"]
    residue.write_text(json.dumps(insufficient))
    try:
        planner.merge_residue(tmp_path / "out", residue)
    except ValueError as error:
        assert "insufficient information" in str(error)
    else:
        raise AssertionError("insufficient agent output was accepted")


def _blocked_plan(tmp_path, target):
    result = planner.plan_manifest(
        _manifest(tmp_path, {"events": target}), tmp_path / "out")
    return result, json.loads(Path(result["blocked"]).read_text())


def test_planner_blocks_missing_evidence_before_agent_authoring(tmp_path):
    property_ = _property("EventId")
    property_["customProperties"].append({
        "property": "x-needs-derivation", "value": "ask designer"})
    target = _contract("events", [property_],
                       external=[{"relation": "events", "source_name": "events"}])

    result, blocked = _blocked_plan(tmp_path, target)

    assert result["all_supported"] is False
    assert result["summary"] == {"total": 1, "deterministic": 0, "agent_required": 0}
    assert result["blocked_count"] == 1
    assert blocked["models"][0]["node_id"] == "events"
    assert "missing" in blocked["models"][0]["reasons"][0]
    assert json.loads(Path(result["agent_work"]).read_text())["models"] == []


def test_planner_blocks_unresolved_physical_type_before_sql_generation(tmp_path):
    target = _contract("events", [
        _property("EventId", "TBD_NEEDS_REVIEW", source="event_id")],
        external=[{"relation": "events", "source_name": "events"}])

    result, blocked = _blocked_plan(tmp_path, target)

    assert result["summary"] == {"total": 1, "deterministic": 0, "agent_required": 0}
    assert result["blocked_count"] == 1
    assert "physical type needs review" in blocked["models"][0]["reasons"][0]
    assert not (tmp_path / "out/sql/events.sql").exists()


def test_merge_rejects_agent_success_that_fails_author_lint(tmp_path):
    target = _contract("events", [
        _property("EventId", "BIGINT", transform="unknown(col('event_id'))")],
        external=[{"relation": "events", "source_name": "events"}])
    result = planner.plan_manifest(
        _manifest(tmp_path, {"events": target}), tmp_path / "out")
    work = json.loads(Path(result["agent_work"]).read_text())
    sql = tmp_path / "bad.sql"
    sql.write_text(
        "select cast({{ kingfisher_key(['event_id']) } as bigint) as EventId "
        "from {{ source('raw', 'events') }}")
    residue = tmp_path / "residue.json"
    residue.write_text(json.dumps({
        "agent": {"fingerprint": work["fingerprint"], "status": "success"},
        "authored_sql": {"events": sql.name}, "staging": {},
    }))

    with pytest.raises(ValueError, match="agent SQL validation failed"):
        planner.merge_residue(tmp_path / "out", residue)

    report = json.loads((tmp_path / "out/agent-validation.json").read_text())
    assert report["finding_count"] == 1
    assert report["findings"][0]["code"] == "sql-parse"


def test_merge_rejects_modified_deterministic_sql(tmp_path):
    _, result = _planned_events(tmp_path)
    sql = Path(result["generation_plan"]).parent / "sql/events.sql"
    sql.write_text("select 999 as EventId\n")
    residue = tmp_path / "residue.json"
    work = json.loads(Path(result["agent_work"]).read_text())
    residue.write_text(json.dumps({
        "agent": {"fingerprint": work["fingerprint"], "status": "success"},
        "authored_sql": {}, "staging": {},
    }))

    with pytest.raises(ValueError, match="checksum mismatch"):
        planner.merge_residue(tmp_path / "out", residue)


def test_assembly_rejects_contract_manifest_changed_after_planning(tmp_path):
    manifest, result = _planned_events(tmp_path)
    manifest.write_text(manifest.read_text() + "\n")

    with pytest.raises(ValueError, match="contract pack manifest checksum mismatch"):
        planner.assemble._units(manifest, Path(result["authored_manifest"]))


def test_assembly_rejects_legacy_authored_manifest_for_portable_pack(tmp_path):
    contract = _contract("events", [_property("EventId", source="event_id")],
                         external=[{"relation": "events", "source_name": "events"}])
    manifest = _manifest(tmp_path, {"events": contract})
    sql = tmp_path / "events.sql"
    sql.write_text("select cast(event_id as string) as EventId from {{ source('raw', 'events') }}")
    authored = tmp_path / "hand-authored.json"
    authored.write_text(json.dumps({"authored_sql": {"events": sql.name}, "staging": {}}))

    with pytest.raises(ValueError, match="planner-authored manifest"):
        planner.assemble._units(manifest, authored)


def test_assembly_reruns_planner_and_rejects_forged_deterministic_sql(tmp_path):
    manifest, result = _planned_events(tmp_path)
    authored_path = Path(result["authored_manifest"])
    authored = json.loads(authored_path.read_text())
    sql = authored_path.parent / authored["authored_sql"]["events"]["path"]
    sql.write_text(sql.read_text().replace("event_id", "forged_id"))
    authored["authored_sql"]["events"]["sha256"] = hashlib.sha256(sql.read_bytes()).hexdigest()
    authored_path.write_text(json.dumps(authored))

    with pytest.raises(ValueError, match="deterministic SQL checksum mismatch"):
        planner.assemble._units(manifest, authored_path)


def test_merge_rejects_agent_artifact_outside_result_directory(tmp_path):
    contract = _contract("events", [
        _property("EventId", transform="unknown(col('event_id'))")],
        external=[{"relation": "events", "source_name": "events"}])
    result = planner.plan_manifest(
        _manifest(tmp_path, {"events": contract}), tmp_path / "out")
    work = json.loads(Path(result["agent_work"]).read_text())
    outside = tmp_path / "outside.sql"
    outside.write_text("select 1 as EventId")
    residue = tmp_path / "residue.json"
    residue.write_text(json.dumps({
        "agent": {"fingerprint": work["fingerprint"], "status": "success"},
        "authored_sql": {"events": str(outside)}, "staging": {},
    }))

    with pytest.raises(ValueError, match="must be relative"):
        planner.merge_residue(tmp_path / "out", residue)


def test_invalid_supplied_authoring_plan_fails_instead_of_becoming_residue(tmp_path):
    source = _contract("events", [_property("EventId", source="event_id")],
                       external=[{"relation": "events", "source_name": "events"}])
    target = _contract("rollup", [_property("EventId", source="EventId")],
                       dependencies=["events"])
    invalid = {
        "schema_version": 1, "kind": "sql_prefix_projection",
        "sql_prefix": "with bad as (select EventId from main.raw.events)",
        "final_source": "bad", "output_columns": ["EventId"], "provenance": [],
    }

    with pytest.raises(ValueError, match="invalid authoring plan"):
        planner.plan_manifest(_manifest(
            tmp_path, {"events": source, "rollup": target}, {"rollup": invalid}),
            tmp_path / "out")


def test_authoring_plan_must_bind_semantic_relation_logic(tmp_path):
    source = _contract("events", [_property("EventId", source="event_id")],
                       external=[{"relation": "events", "source_name": "events"}])
    target = _contract("rollup", [_property("EventId", source="EventId")],
                       dependencies=["events"], logic=[{
                           "join_type": "projection", "source_table": "events",
                           "where_clause": "is_active = true"}])
    incomplete = {
        "schema_version": 1, "kind": "sql_prefix_projection",
        "sql_prefix": "with prepared as (select EventId from {{ ref('events') }})",
        "final_source": "prepared", "output_columns": ["EventId"], "provenance": [],
    }

    with pytest.raises(ValueError, match="does not bind declared relation logic"):
        planner.plan_manifest(_manifest(
            tmp_path, {"events": source, "rollup": target}, {"rollup": incomplete}),
            tmp_path / "out")


def test_agent_packet_paths_are_local_and_brief_changes_change_fingerprint(tmp_path):
    target = _contract("events", [
        _property("EventId", transform="unknown(col('event_id'))")],
        external=[{"relation": "events", "source_name": "events"}])
    manifest = _manifest(tmp_path, {"events": target})
    first = planner.plan_manifest(manifest, tmp_path / "first")
    work = json.loads(Path(first["agent_work"]).read_text())
    model = work["models"][0]
    assert not Path(model["contract"]).is_absolute()
    assert (tmp_path / "first" / model["contract"]).is_file()

    brief = tmp_path / "events/constraint-brief.md"
    brief.write_text(brief.read_text() + "More evidence\n")
    entries = json.loads(manifest.read_text())
    entries[0]["brief_sha256"] = hashlib.sha256(brief.read_bytes()).hexdigest()
    manifest.write_text(json.dumps(entries))
    manifest.with_name("contract-pack.sha256").write_text(
        hashlib.sha256(manifest.read_bytes()).hexdigest() + "\n")
    second = planner.plan_manifest(manifest, tmp_path / "second")
    assert json.loads(Path(second["agent_work"]).read_text())["fingerprint"] != work["fingerprint"]


def test_agent_packet_contains_only_residue_and_direct_dependencies(tmp_path):
    dependency = _contract("events", [_property("EventId", source="event_id")],
                           external=[{"relation": "events", "source_name": "events"}])
    target = _contract("rollup", [
        _property("EventId", transform="unknown(col('EventId'))")],
        dependencies=["events"])
    target["customProperties"].append({"property": "x-review-items", "value": ["noise"]})
    target["schema"][0]["properties"][0]["customProperties"].append(
        {"property": "x-mapping-metadata", "value": {"cell": "R4C2"}})
    unrelated = _contract("unrelated", [_property("Id", source="id")],
                          external=[{"relation": "unrelated", "source_name": "unrelated"}])

    result = planner.plan_manifest(_manifest(tmp_path, {
        "events": dependency, "rollup": target, "unrelated": unrelated,
    }), tmp_path / "out")
    work = json.loads(Path(result["agent_work"]).read_text())
    packet_contracts = {path.stem for path in (tmp_path / "out/agent-input/contracts").iterdir()}

    assert packet_contracts == {"events", "rollup"}
    assert work["models"][0]["dependency_nodes"] == ["events"]
    assert work["models"][0]["dependency_contracts"][0]["node_id"] == "events"
    packet = (tmp_path / "out/agent-input/contracts/rollup.yaml").read_text()
    brief = (tmp_path / "out/agent-input/briefs/rollup.md").read_text()
    assert "x-transform" in packet
    assert "x-review-items" not in packet
    assert "x-mapping-metadata" not in packet
    assert "Compact agent brief" in brief


def test_planner_rejects_implementation_authoring_evidence(tmp_path):
    target = _contract("rollup", [
        _property("EventId", transform="unknown(col('EventId'))")],
        external=[{"relation": "events", "source_name": "events"}])
    evidence = {
        "schema_version": 1,
        "kind": "pyspark_source",
        "files": [{
            "relative_path": "rollup.py",
            "implementation_sha256": "source-sha",
            "source": "def transform(df): return df\n",
        }],
    }

    with pytest.raises(ValueError, match="not a compiler input"):
        planner.plan_manifest(
            _manifest(tmp_path, {"rollup": target}, evidence={"rollup": evidence}),
            tmp_path / "out")


def test_multi_source_projection_without_plan_is_blocked(tmp_path):
    target = _contract("combined", [_property("Id", source="Id")], external=[
        {"relation": "left", "source_name": "left"},
        {"relation": "right", "source_name": "right"},
    ])
    result = planner.plan_manifest(
        _manifest(tmp_path, {"combined": target}),
        tmp_path / "out")

    assert result["blocked_count"] == 1
    assert result["summary"] == {"total": 1, "deterministic": 0, "agent_required": 0}


def test_contract_pack_remains_runnable_after_move(tmp_path):
    pack = tmp_path / "pack"
    pack.mkdir()
    contract = _contract("events", [_property("EventId", source="event_id")],
                         external=[{"relation": "events", "source_name": "events"}])
    _manifest(pack, {"events": contract})
    moved = tmp_path / "moved-pack"
    shutil.move(pack, moved)

    result = planner.plan_manifest(
        moved / "contract-manifest.json", tmp_path / "authoring")

    assert result["all_supported"] is True


def test_planner_rejects_checksummed_entries_without_pack_checksum(tmp_path):
    contract = _contract("events", [_property("EventId", source="event_id")],
                         external=[{"relation": "events", "source_name": "events"}])
    manifest = _manifest(tmp_path, {"events": contract})
    manifest.with_name("contract-pack.sha256").unlink()

    with pytest.raises(ValueError, match="checksum is missing"):
        planner.plan_manifest(manifest, tmp_path / "out")
