"""Source seeder: create empty all-STRING source() tables so dbt build resolves refs.

Mirrors the engine's seed step (a missing upstream is a data gap, not a conversion defect). Pure SQL
generation, unit-testable without a warehouse.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
import yaml

_S = Path(__file__).resolve().parent.parent / "verify-against-contract" / "scripts" / "seed_sources.py"
_spec = importlib.util.spec_from_file_location("kf_seed", _S)
seed = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(seed)
_E = Path(__file__).resolve().parent.parent / "emit-dbt-project" / "scripts" / "emit.py"
_e_spec = importlib.util.spec_from_file_location("kf_emit_for_seed", _E)
emit = importlib.util.module_from_spec(_e_spec)
_e_spec.loader.exec_module(emit)


def _project(tmp_path) -> Path:
    p = tmp_path / "proj" / "models"
    p.mkdir(parents=True)
    (p / "sources.yml").write_text(yaml.safe_dump({
        "version": 2,
        "sources": [{"name": "raw", "schema": "kf_demo_seed", "tables": [{"name": "orders"}]}],
    }))
    (tmp_path / "proj" / "contract.yaml").write_text(yaml.safe_dump({
        "schema": [{"name": "orders", "properties": [
            {"name": "order_id", "physicalType": "BIGINT",
             "customProperties": [{"property": "x-source-field", "value": "id"}]},
            {"name": "amount", "physicalType": "DOUBLE"},
        ]}],
    }))
    return tmp_path / "proj"


def _property(name: str, physical_type: str, source: str | None = None,
              primary_key: bool = False, unique: bool = False) -> dict:
    prop = {"name": name, "physicalType": physical_type}
    if source:
        prop["customProperties"] = [{"property": "x-source-field", "value": source}]
    if primary_key:
        prop["primaryKey"] = True
    if unique:
        prop["unique"] = True
    return prop


def _project_with_contract(tmp_path, properties: list[dict], table: str = "orders",
                           schema: str = "kf_demo_seed") -> Path:
    project = tmp_path / "proj"
    models = project / "models"
    models.mkdir(parents=True)
    (models / "sources.yml").write_text(yaml.safe_dump({
        "version": 2,
        "sources": [{"name": "raw", "schema": schema, "tables": [{"name": table}]}],
    }))
    (project / "contract.yaml").write_text(yaml.safe_dump({
        "schema": [{"name": table, "properties": properties}],
    }))
    return project


def test_seed_creates_schema_and_empty_source_table(tmp_path):
    sql = seed.build_seed_sql(str(_project(tmp_path)), catalog="cat")
    joined = "\n".join(sql)
    assert "CREATE SCHEMA IF NOT EXISTS cat.kf_demo_seed" in joined
    assert "CREATE TABLE IF NOT EXISTS cat.kf_demo_seed.orders" in joined


def test_sample_generation_seeds_external_leaves_only(tmp_path):
    project = _project_with_contract(
        tmp_path, [_property("id", "INT")], table="raw_campaign", schema="tmp_mapping_source")
    models = project / "models"
    (models / "nucleus__Dim_Campaign.sql").write_text(
        "select * from {{ ref('marketing_and_behaviour__dim_campaign') }}\n")
    (models / "marketing_and_behaviour__dim_campaign.sql").write_text("select 1 as id\n")
    sql = seed.build_sample_sql(str(project), "demo", rows=2, sample_mode=True)
    joined = "\n".join(sql)
    assert "raw_campaign" in joined
    assert "Dim_Campaign" not in joined
    assert "dim_campaign" not in joined


def test_seed_uses_source_field_names_all_string(tmp_path):
    sql = seed.build_seed_sql(str(_project(tmp_path)), catalog="cat")
    create = next(s for s in sql if "CREATE TABLE" in s)
    # renamed via x-source-field -> the SOURCE name 'id', not the output 'order_id'
    assert "id STRING" in create
    assert "amount STRING" in create
    assert "order_id" not in create  # output name must not leak into the source table


def test_predicted_raw_shape_types_matches_declared_relation_and_warns(tmp_path):
    project = tmp_path / "proj"
    models = project / "models"
    models.mkdir(parents=True)
    (models / "sources.yml").write_text(yaml.safe_dump({
        "version": 2, "sources": [{"name": "raw", "schema": "kf_demo_seed", "tables": [
            {"name": "campaign", "config": {"meta": {
                "declared_relation": "Fivetran.braze.campaign"}}},
            {"name": "unmatched"},
        ]}],
    }))
    (project / "contract.yaml").write_text(yaml.safe_dump({"schema": [
        {"name": "campaign", "properties": [
            {"name": "legacy_id", "physicalType": "STRING"}]},
        {"name": "unmatched", "properties": [
            {"name": "fallback_id", "physicalType": "BIGINT"}]},
    ]}))
    raw = tmp_path / "raw_sources.yml"
    raw.write_text(yaml.safe_dump({"version": 2, "sources": [{
        "name": "braze", "database": "native_gcp",
        "meta": {"source_system": "Braze", "native_pattern": "unknown",
                 "predicted": False, "type_basis": "connector-defined"},
        "tables": [{"name": "campaign", "meta": {"v1_columns_removed": [],
                                                      "schema_evidence": "missing"},
                    "columns": [{"name": "id", "data_type": "bigint"},
                                {"name": "amount", "data_type": "decimal"},
                                {"name": "payload", "meta": {"v1_type": "MapType"}}]}],
    }, {"name": "other", "database": "native_gcp", "meta": {"predicted": True},
        "tables": [{"name": "campaign", "meta": {"v1_columns_removed": []},
                    "columns": [{"name": "wrong", "data_type": "string"}]}]}]}))
    warnings = []

    empty_sql = seed.build_seed_sql(str(project), "cat", [str(raw)], warnings)
    plan = seed._sample_plan_module().build_sample_plan(str(project), 1, [str(raw)])
    sample_sql = seed.build_sample_sql(
        str(project), "cat", 1, sample_mode=True, plan=plan)

    typed_empty = next(sql for sql in empty_sql if ".campaign" in sql)
    unmatched_empty = next(sql for sql in empty_sql if ".unmatched" in sql)
    typed_sample = next(sql for sql in sample_sql if "`campaign`" in sql
                        and sql.startswith("CREATE OR REPLACE"))
    assert "`id` BIGINT" in typed_empty and "`amount` DECIMAL(10,0)" in typed_empty
    assert "`payload` STRING" in typed_empty
    assert "fallback_id STRING" in unmatched_empty
    assert "`id` BIGINT" in typed_sample and "`amount` DECIMAL(10,0)" in typed_sample
    assert warnings == ["raw source braze is not predicted: connector-defined",
                        "raw source table braze.campaign has schema_evidence: missing"]
    assert plan["warnings"] == warnings


def test_predicted_raw_shape_rejects_missing_declared_source_fields(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("CampaignId", "STRING", source="campaign_id"),
        _property("FivetranSyncedDateTime", "TIMESTAMP", source="_fivetran_synced"),
        {"name": "slot", "physicalType": "INT", "customProperties": [
            {"property": "x-transform", "value": "date_format(col('FivetranSyncedDateTime'))"},
        ]},
    ], table="campaign")
    raw = tmp_path / "raw_sources.yml"
    raw.write_text(yaml.safe_dump({"version": 2, "sources": [{
        "name": "braze", "meta": {"predicted": True}, "tables": [{
            "name": "campaign", "columns": [{"name": "campaign_id", "data_type": "string"}],
        }],
    }]}))

    with pytest.raises(ValueError, match="absent from predicted raw shape"):
        seed._sample_plan_module().build_sample_plan(str(project), 1, [str(raw)])


def test_predicted_raw_shape_ignores_fields_generated_by_transforms(tmp_path):
    project = _project_with_contract(tmp_path, [], table="campaign")
    contract_path = project / "contract.yaml"
    contract_path.write_text(yaml.safe_dump({
        "schema": [{
            "name": "campaign",
            "customProperties": [{"property": "x-external-sources", "value": [{
                "relation": "braze.campaign", "source_name": "campaign"}]}],
            "properties": [
                {"name": "CampaignId", "physicalType": "STRING", "customProperties": [{
                    "property": "x-source-contributors", "value": [{
                        "source_relation": "braze.campaign", "source_field": "id",
                        "transform": "col('id').cast(StringType())"}]}]},
                {"name": "submission", "physicalType": "INT", "customProperties": [{
                    "property": "x-source-contributors", "value": [{
                        "source_relation": "braze.campaign", "source_field": "",
                        "transform": "lit(1)"}]}]},
                {"name": "slot", "physicalType": "INT", "customProperties": [{
                    "property": "x-source-contributors", "value": [{
                        "source_relation": "braze.campaign", "source_field": "slot",
                        "transform": "date_format(col('FivetranSyncedDateTime'), 'yyyyMMdd')"}]}]},
            ],
        }],
    }, sort_keys=False))
    raw = tmp_path / "raw_sources.yml"
    raw.write_text(yaml.safe_dump({"version": 2, "sources": [{
        "name": "braze", "meta": {"predicted": True}, "tables": [{
            "name": "campaign", "columns": [{"name": "id", "data_type": "string"}],
        }],
    }]}))

    plan = seed._sample_plan_module().build_sample_plan(str(project), 1, [str(raw)])

    assert [field["name"] for field in plan["sources"][0]["fields"]] == ["id"]


def test_predicted_string_shape_uses_contract_type_for_sample_value(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("Attributes", "MAP<STRING,STRING>", source="attributes"),
    ], table="events")
    raw = tmp_path / "raw_sources.yml"
    raw.write_text(yaml.safe_dump({"version": 2, "sources": [{
        "name": "raw", "meta": {"predicted": True}, "tables": [{
            "name": "events", "columns": [{"name": "attributes", "data_type": "string"}],
        }],
    }]}))

    sql = "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=1, sample_mode=True, raw_sources=[str(raw)]))

    assert "`attributes` STRING" in sql
    assert '{"key":"value"}' in sql


def test_typed_raw_shape_uses_its_physical_type_for_sample_value(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("CreatedDateTimeFullInteger", "STRING"),
    ], table="events")
    raw = tmp_path / "raw_sources.yml"
    raw.write_text(yaml.safe_dump({"version": 2, "sources": [{
        "name": "raw", "meta": {"predicted": True}, "tables": [{
            "name": "events", "columns": [{
                "name": "CreatedDateTimeFullInteger", "data_type": "bigint"}],
        }],
    }]}))

    sql = "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=1, sample_mode=True, raw_sources=[str(raw)]))

    assert "`CreatedDateTimeFullInteger` BIGINT" in sql
    assert "VALUES ('1')" in sql


def test_bundled_raw_source_shapes_are_the_default(tmp_path):
    project = _project_with_contract(
        tmp_path, [_property("legacy", "STRING")], table="campaign")
    sources_path = project / "models" / "sources.yml"
    sources = yaml.safe_load(sources_path.read_text())
    sources["sources"][0]["tables"][0]["config"] = {
        "meta": {"declared_relation": "Fivetran.braze.campaign"}}
    sources_path.write_text(yaml.safe_dump(sources))
    warnings = []

    create = next(statement for statement in seed.build_seed_sql(
        str(project), "cat", warnings=warnings) if "CREATE TABLE" in statement)

    assert "`updated_at` TIMESTAMP" in create
    assert "`_rescued_data` STRING" in create
    assert warnings == []


def test_seed_external_source_fields_follow_matching_contributors(tmp_path):
    properties = [
        {"name": "event_id", "physicalType": "BIGINT", "customProperties": [
            {"property": "x-source-contributors", "value": [
                {"relation": "nucleus.fact_campaign_event", "source_field": "CampaignId"},
                {"relation": "nucleus.dim_campaign", "source_field": "CampaignKey"},
            ]}]},
        {"name": "campaign_name", "physicalType": "STRING", "customProperties": [
            {"property": "x-source-contributors", "value": [
                {"relation": "nucleus.dim_campaign", "source_field": "CampaignName"},
            ]}]},
    ]
    project = _project_with_contract(tmp_path, properties, table="nucleus_fact_campaign_event")
    contract = yaml.safe_load((project / "contract.yaml").read_text())
    contract["customProperties"] = [{"property": "x-external-sources", "value": [
        {"relation": "nucleus.fact_campaign_event", "source_name": "nucleus_fact_campaign_event"}]}]
    (project / "contract.yaml").write_text(yaml.safe_dump(contract))
    create = next(statement for statement in seed.build_seed_sql(str(project), "cat")
                  if "CREATE TABLE" in statement)
    assert "CampaignId STRING" in create
    assert "CampaignName" not in create


def test_seed_scans_all_models_for_external_source_contributors(tmp_path):
    project = tmp_path / "multi"
    models = project / "models"
    models.mkdir(parents=True)
    source_name = "nucleus_fact_campaign_event"
    (models / "sources.yml").write_text(yaml.safe_dump({
        "version": 2,
        "sources": [{"name": "raw", "schema": "seed", "tables": [{"name": source_name}]}],
    }))
    (project / "contract.yaml").write_text(yaml.safe_dump({
        "schema": [
            {"name": "first_model", "properties": [{"name": "wrong", "physicalType": "STRING",
                "customProperties": [{"property": "x-source-contributors", "value": [
                    {"relation": "nucleus.fact_campaign_event", "source_field": "WrongField"}]}]}]},
            {"name": "second_model", "properties": [{"name": "right", "physicalType": "BIGINT",
                "primaryKey": True, "customProperties": [{"property": "x-source-contributors", "value": [
                    {"relation": "nucleus.fact_campaign_event", "source_field": "RightField"}]}]}]},
        ],
        "customProperties": [{"property": "x-external-sources", "value": [
            {"relation": "nucleus.fact_campaign_event", "source_name": source_name}]}],
    }))
    fields = seed._source_fields(yaml.safe_load((project / "contract.yaml").read_text()), source_name)
    assert {field for field, _, _ in fields} == {"WrongField", "RightField"}
    assert next(unique for field, _, unique in fields if field == "RightField")


def test_seed_unrelated_external_source_uses_placeholder(tmp_path):
    contract = {"schema": [
        {"name": "model", "properties": [{"name": "id", "physicalType": "BIGINT",
            "customProperties": [{"property": "x-source-contributors", "value": [
                {"relation": "nucleus.events", "source_field": "EventId"}]}]}]},
    ], "customProperties": [{"property": "x-external-sources", "value": [
        {"relation": "nucleus.other", "source_name": "nucleus_other"}]}]}
    assert seed._source_fields(contract, "nucleus_other") == []
    assert seed._source_fields(contract, "model") == []


def test_seed_legacy_source_fields_require_target_table_match():
    contract = {"schema": [{"name": "orders", "properties": [
        {"name": "order_id", "physicalType": "BIGINT",
         "customProperties": [{"property": "x-source-field", "value": "id"}]}]}]}
    assert seed._source_fields(contract, "orders")[0][0] == "id"
    assert seed._source_fields(contract, "unrelated") == []


def test_seed_two_emitted_external_sources_are_isolated(tmp_path):
    contract = {"schema": [
        {"name": "model", "customProperties": [{"property": "x-external-sources", "value": [
            {"relation": "nucleus.events", "source_name": "nucleus_events"},
            {"relation": "nucleus.users", "source_name": "nucleus_users"}]}],
         "properties": [
             {"name": "event", "physicalType": "STRING", "customProperties": [
                 {"property": "x-source-contributors", "value": [
                     {"source_relation": "nucleus.events", "source_field": "EventId"}]}]},
             {"name": "user", "physicalType": "STRING", "customProperties": [
                 {"property": "x-source-contributors", "value": [
                     {"source_relation": "nucleus.users", "source_field": "UserId"}]}]},
         ]}], "customProperties": []}
    assert [f[0] for f in seed._source_fields(contract, "nucleus_events")] == ["EventId"]
    assert [f[0] for f in seed._source_fields(contract, "nucleus_users")] == ["UserId"]


def test_seed_matches_presented_source_through_relation_logic_alias():
    contract = {"schema": [{
        "name": "presented",
        "customProperties": [
            {"property": "x-external-sources", "value": [
                {"relation": "Nucleus.Presented", "source_name": "Nucleus_Presented"},
            ]},
            {"property": "x-relation-logic", "value": [{
                "source_schema": "Nucleus", "source_table": "Presented",
                "temporary_name": "presented_alias",
            }]},
        ],
        "properties": [{"name": "PresentedId", "physicalType": "BIGINT",
                         "customProperties": [{"property": "x-source-contributors", "value": [
                             {"source_relation": "Temporary Table.presented_alias",
                              "source_field": "actual_id"},
                         ]}]}],
    }]}
    assert [field[0] for field in seed._source_fields(contract, "Nucleus_Presented")] == ["actual_id"]


def test_seed_falls_back_to_owning_table_for_union_source_without_contributor():
    contract = {"schema": [{
        "name": "presented",
        "customProperties": [{"property": "x-external-sources", "value": [
            {"relation": "Nucleus.Presented", "source_name": "Nucleus_Presented"},
        ]}],
        "properties": [{"name": "PresentedId", "physicalType": "STRING",
                         "customProperties": [{"property": "x-source-field", "value": "union_id"}]}],
    }, {
        "name": "unrelated",
        "properties": [{"name": "WrongId", "physicalType": "STRING",
                         "customProperties": [{"property": "x-source-field", "value": "wrong_id"}]}],
    }]}
    assert [field[0] for field in seed._source_fields(contract, "Nucleus_Presented")] == ["union_id"]


def test_seed_keeps_external_sources_isolated_to_their_own_owner():
    contract = {"schema": [{
        "name": "first_owner",
        "customProperties": [{"property": "x-external-sources", "value": [
            {"relation": "Nucleus.First", "source_name": "Nucleus_First"},
        ]}],
        "properties": [{"name": "FirstId", "physicalType": "STRING",
                         "customProperties": [{"property": "x-source-contributors", "value": [
                             {"source_relation": "Nucleus.First", "source_field": "first_id"},
                         ]}]}],
    }, {
        "name": "second_owner",
        "customProperties": [{"property": "x-external-sources", "value": [
            {"relation": "Nucleus.Second", "source_name": "Nucleus_Second"},
        ]}],
        "properties": [{"name": "SecondId", "physicalType": "STRING",
                         "customProperties": [{"property": "x-source-contributors", "value": [
                             {"source_relation": "Nucleus.First", "source_field": "wrong_id"},
                         ]}]}],
    }]}
    assert [field[0] for field in seed._source_fields(contract, "Nucleus_First")] == ["first_id"]


def test_seed_merges_same_source_across_owners_and_separates_sources_within_owner():
    shared = {"relation": "Nucleus.Shared", "source_name": "Nucleus_Shared"}
    contract = {"schema": [{
        "name": "first_owner",
        "customProperties": [{"property": "x-external-sources", "value": [
            shared, {"relation": "Nucleus.Other", "source_name": "Nucleus_Other"},
        ]}],
        "properties": [
            {"name": "SharedFirst", "physicalType": "STRING", "customProperties": [
                {"property": "x-source-contributors", "value": [
                    {"source_relation": "Nucleus.Shared", "source_field": "shared_first"},
                ]}]},
            {"name": "Other", "physicalType": "STRING", "customProperties": [
                {"property": "x-source-contributors", "value": [
                    {"source_relation": "Nucleus.Other", "source_field": "other"},
                ]}]},
        ],
    }, {
        "name": "second_owner",
        "customProperties": [{"property": "x-external-sources", "value": [shared]}],
        "properties": [{"name": "SharedSecond", "physicalType": "INT", "customProperties": [
            {"property": "x-source-contributors", "value": [
                {"source_relation": "Nucleus.Shared", "source_field": "shared_second"},
            ]}]}],
    }]}
    assert [field[0] for field in seed._source_fields(contract, "Nucleus_Shared")] == [
        "shared_first", "shared_second"]
    assert [field[0] for field in seed._source_fields(contract, "Nucleus_Other")] == ["other"]


def test_seed_prefers_direct_type_across_owners_of_the_same_source():
    shared = {"relation": "Nucleus.Shared", "source_name": "Nucleus_Shared"}
    contract = {"schema": [{
        "name": "key_owner",
        "customProperties": [{"property": "x-external-sources", "value": [shared]}],
        "properties": [{"name": "CanvasId", "physicalType": "BIGINT", "unique": True,
                        "customProperties": [{"property": "x-source-contributors", "value": [{
                            "source_relation": "Nucleus.Shared", "source_field": "CanvasId",
                            "transform": "xxhash64(CanvasId)",
                        }]}]}],
    }, {
        "name": "id_owner",
        "customProperties": [{"property": "x-external-sources", "value": [shared]}],
        "properties": [{"name": "CanvasId", "physicalType": "STRING",
                        "customProperties": [{"property": "x-source-contributors", "value": [{
                            "source_relation": "Nucleus.Shared", "source_field": "CanvasId",
                            "transform": "COALESCE(current.CanvasId, history.CanvasId)",
                        }]}]}],
    }]}

    assert seed._source_fields(contract, "Nucleus_Shared") == [("CanvasId", ["STRING"], False)]


def test_seed_merges_source_fields_case_insensitively_preserving_first_spelling():
    out = []
    positions = {}
    seed._merge_source_field(out, positions, "CampaignId", "BIGINT", False)
    seed._merge_source_field(out, positions, "CampaignID", "STRING", True)
    seed._merge_source_field(out, positions, "EventId", "STRING", False)

    assert out == [("CampaignId", ["BIGINT", "STRING"], True),
                   ("EventId", ["STRING"], False)]


def test_seed_splits_relation_logic_source_table_tokens():
    contract = {"schema": [{
        "name": "presented",
        "customProperties": [{"property": "x-external-sources", "value": [
            {"relation": "Nucleus.First", "source_name": "Nucleus_First"},
            {"relation": "Nucleus.Second", "source_name": "Nucleus_Second"},
        ]}, {"property": "x-relation-logic", "value": [{
            "source_schema": "Nucleus", "source_table": "First,\n Second",
            "temporary_name": "second_alias",
        }]}],
        "properties": [{"name": "SecondId", "physicalType": "STRING",
                         "customProperties": [{"property": "x-source-contributors", "value": [
                             {"source_relation": "Temporary Table.second_alias",
                              "source_field": "second_id"},
                         ]}]}],
    }]}
    assert [field[0] for field in seed._source_fields(contract, "Nucleus_Second")] == ["second_id"]


def test_seed_relation_alias_does_not_repeat_source_schema():
    owner = {"customProperties": [{"property": "x-relation-logic", "value": [{
        "source_schema": "Nucleus", "source_table": "First", "temporary_name": "FirstAlias",
    }]}]}
    aliases = seed._source_entry_aliases(
        owner, {"relation": "Nucleus.First", "source_name": "Nucleus_First"})
    assert "nucleus.first" in aliases
    assert "nucleus.nucleus.first" not in aliases


def test_seed_matches_layer_prefixed_contributors_to_relation_logic_source():
    contract = {"schema": [{
        "name": "presented",
        "customProperties": [{"property": "x-external-sources", "value": [{
            "relation": "fivetran.braze.canvas_step",
            "source_name": "fivetran_braze_canvas_step",
        }]}, {"property": "x-relation-logic", "value": [{
            "source_schema": "Cleansed",
            "source_table": "fivetran.braze.canvas_step",
            "temporary_name": "CanvasStep",
        }]}],
        "properties": [
            {"name": "CanvasStepId", "physicalType": "STRING",
             "customProperties": [{"property": "x-source-contributors", "value": [{
                 "source_relation": "Cleansed.fivetran.braze.canvas_step",
                 "source_field": "CanvasStepId",
             }]}]},
            {"name": "Unrelated", "physicalType": "STRING",
             "customProperties": [{"property": "x-source-contributors", "value": [{
                 "source_relation": "Temporary Table.Other",
                 "source_field": "Unrelated",
             }]}]},
        ],
    }]}

    assert [field[0] for field in seed._source_fields(
        contract, "fivetran_braze_canvas_step")] == ["CanvasStepId"]


def test_seed_prefers_direct_source_type_over_transformed_key_type():
    fields = seed._prefer_direct_fields([
        ("CanvasId", "BIGINT", True, True),
        ("CanvasId", "STRING", False, False),
        ("OnlyTransformed", "BIGINT", True, True),
    ])
    assert fields == [("CanvasId", "STRING", False), ("OnlyTransformed", "BIGINT", True)]


def test_seed_integration_preserves_emitted_relation_logic_and_mapped_fields(tmp_path):
    contract = {
        "schema": [{"name": "presented", "properties": [
            {"name": "ActualId", "physicalType": "BIGINT", "customProperties": [
                {"property": "x-source-contributors", "value": [
                    {"source_relation": "Temporary Table.Event", "source_field": "actual_id"},
                ]}]},
            {"name": "Unrelated", "physicalType": "STRING", "customProperties": [
                {"property": "x-source-contributors", "value": [
                    {"source_relation": "Temporary Table.Other", "source_field": "unrelated"},
                ]}]},
        ]}],
        "customProperties": [
            {"property": "x-external-sources", "value": [
                {"relation": "Nucleus.Event", "source_name": "Nucleus_Event"},
            ]},
            {"property": "x-relation-logic", "value": [{
                "source_schema": "Nucleus", "source_table": "Event",
                "temporary_name": "Event",
            }]},
        ],
    }
    project = tmp_path / "emitted"
    emit.emit_project(
        contract,
        {"presented": "select * from {{ source('raw', 'Nucleus_Event') }}"},
        str(project), mode="new")
    emitted_contract = yaml.safe_load((project / "contract.yaml").read_text())
    table = emitted_contract["schema"][0]
    properties = {cp["property"] for cp in table.get("customProperties", [])}
    assert properties == {"x-external-sources", "x-relation-logic"}
    create = next(statement for statement in seed.build_sample_sql(
        str(project), "cat", rows=1, sample_mode=True)
                  if statement.startswith("CREATE OR REPLACE TABLE"))
    assert "`actual_id` STRING" in create
    assert "unrelated" not in create
    seed_create = next(statement for statement in seed.build_seed_sql(str(project), "cat")
                       if statement.startswith("CREATE TABLE"))
    assert ".Nucleus_Event (" in seed_create
    assert "Nucleus.Event" not in seed_create


def test_seed_uses_source_name_when_legacy_identifier_is_invalid(tmp_path):
    project = _project_with_contract(tmp_path, [_property("id", "INT")], table="safe_source")
    sources_path = next((project / "models").rglob("sources.yml"))
    sources = yaml.safe_load(sources_path.read_text())
    sources["sources"][0]["tables"][0]["identifier"] = "legacy.schema table"
    sources_path.write_text(yaml.safe_dump(sources))
    create = next(statement for statement in seed.build_seed_sql(str(project), "cat")
                  if statement.startswith("CREATE TABLE"))
    assert ".safe_source (" in create
    assert "legacy.schema table" not in create


def test_emitted_mixed_contract_seeds_matching_external_fields(tmp_path):
    source_name = "nucleus_fact_campaign_event"
    contract = {"schema": [{"name": "aggregate", "properties": [
        {"name": "event_id", "physicalType": "BIGINT", "customProperties": [
            {"property": "x-source-contributors", "value": [
                {"source_relation": "nucleus.fact_campaign_event", "source_field": "CampaignId"}]}]},
        {"name": "wrong", "physicalType": "STRING", "customProperties": [
            {"property": "x-source-contributors", "value": [
                {"source_relation": "nucleus.dim_campaign", "source_field": "CampaignName"}]}]},
    ]}], "customProperties": [
        {"property": "x-relation", "value": {"catalog": "main", "schema": "s", "table": "aggregate"}},
        {"property": "x-external-sources", "value": [
            {"relation": "nucleus.fact_campaign_event", "source_name": source_name}]},
    ]}
    project = tmp_path / "emitted"
    emit.emit_project(contract, {"s__aggregate":
        f"select * from {{{{ source('raw', '{source_name}') }}}}"}, str(project), mode="new")
    statements = seed.build_seed_sql(str(project), "cat")
    create = next(statement for statement in statements if source_name in statement)
    assert "CampaignId STRING" in create
    assert "CampaignName" not in create
    assert "_placeholder" not in create


def test_seed_adds_external_source_fields_used_by_deduplication_logic(tmp_path):
    source_name = "nucleus_pii_dim_customer_account"
    contract = {"schema": [{
        "name": "fact_event",
        "properties": [_property("DimCustomerAccountKey", "BIGINT")],
        "customProperties": [
            {"property": "x-external-sources", "value": [{
                "relation": "nucleus_pii.dim_customer_account", "source_name": source_name}]},
            {"property": "x-relation-logic", "value": [{
                "source_schema": "nucleus_pii", "source_table": "dim_customer_account",
                "source_transform": (
                    "deduplicate by CustomerAccountSAPID ordered by CustomerAccountATGID descending"),
            }]},
        ],
    }]}

    fields = seed._source_fields(contract, source_name)

    assert {field for field, _, _ in fields} >= {
        "DimCustomerAccountKey", "CustomerAccountSAPID", "CustomerAccountATGID"}


def test_seed_skips_source_less_needs_derivation_placeholder(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("id", "BIGINT", source="source_id"),
        {"name": "Meta_DataProviderKey", "physicalType": "BIGINT", "customProperties": [
            {"property": "x-needs-derivation", "value": "ask Designer"},
        ]},
    ])
    create = next(statement for statement in seed.build_seed_sql(str(project), "cat")
                  if "CREATE TABLE" in statement)
    sample = "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=1, sample_mode=True))
    assert "Meta_DataProviderKey" not in create
    assert "Meta_DataProviderKey" not in sample


def test_sample_sql_uses_source_fields_and_parseable_values(tmp_path):
    project = _project_with_contract(tmp_path, properties=[
        _property("CreatedDateTime", "timestamp", source="created_at"),
        _property("Count", "int", source="event_count"),
        _property("Enabled", "boolean", source="enabled"),
    ])
    sql = "\n".join(seed.build_sample_sql(
        str(project), "demo", rows=2, sample_mode=True))
    assert "`created_at` STRING" in sql
    assert "`event_count` STRING" in sql
    assert "`enabled` STRING" in sql
    assert "2026-01-02 03:04:05" in sql
    assert sql.count("INSERT INTO") == 1


@pytest.mark.parametrize(("physical_type", "value"), [
    ("string", "sample"),
    ("smallint", "1"),
    ("int", "1"),
    ("integer", "1"),
    ("bigint", "1"),
    ("long", "1"),
    ("decimal(10,2)", "0.01"),
    ("float", "1.5"),
    ("double", "1.5"),
    ("date", "2026-01-02"),
    ("timestamp", "2026-01-02 03:04:05"),
    ("datetime", "2026-01-02 03:04:05"),
    ("boolean", "true"),
    ("binary", "AQID"),
    ("map<string,string>", '{"key":"value"}'),
    ("map<string,int>", '{"key":1}'),
    ("array<string>", '["value"]'),
    ("array<int>", "[1]"),
    ("struct<name:string>", '{"name":"value"}'),
    ("struct<count:int,enabled:boolean>", '{"count":1,"enabled":true}'),
    ("struct<Count:int>", '{"Count":1}'),
])
def test_sample_sql_has_parseable_values_for_contract_types(tmp_path, physical_type, value):
    project = _project_with_contract(tmp_path, [_property("value", physical_type)])
    sql = "\n".join(seed.build_sample_sql(
        str(project), "demo", rows=1, sample_mode=True))
    assert value in sql


def test_sample_sql_escapes_identifiers_and_literals(tmp_path):
    project = _project_with_contract(
        tmp_path,
        [_property("quote`field", "string", source="source`field")],
        table="order`items",
        schema="raw`data_demo",
    )
    sql = "\n".join(seed.build_sample_sql(
        str(project), "demo`catalog", rows=1, sample_mode=True))
    assert "`demo``catalog`.`raw``data_demo`.`order``items`" in sql
    assert "`source``field` STRING" in sql
    assert "'sample''s value'" in sql


def test_sample_sql_replaces_table_and_skips_insert_for_zero_rows(tmp_path):
    project = _project(tmp_path)
    sample_sql = "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=5, sample_mode=True))
    empty_sql = "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=0, sample_mode=True))
    assert "CREATE OR REPLACE TABLE" in empty_sql
    assert "INSERT INTO" not in empty_sql
    assert next(line for line in sample_sql.splitlines() if "CREATE OR REPLACE TABLE" in line) == next(
        line for line in empty_sql.splitlines() if "CREATE OR REPLACE TABLE" in line)


def test_cli_sample_rows_prints_sample_insert(tmp_path, capsys):
    assert seed.main(["seed_sources.py", str(_project(tmp_path)), "cat",
                      "--sample-mode", "--sample-rows", "1"]) == 0
    assert "INSERT INTO" in capsys.readouterr().out


def test_cli_zero_sample_rows_replaces_with_empty_table(tmp_path, capsys):
    assert seed.main(["seed_sources.py", str(_project(tmp_path)), "cat",
                      "--sample-mode", "--sample-rows", "0"]) == 0
    sql = capsys.readouterr().out
    assert "CREATE OR REPLACE TABLE" in sql
    assert "INSERT INTO" not in sql


def test_sample_sql_uses_distinct_primary_source_values(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("OrderId", "int", source="order_id", primary_key=True),
    ])
    insert = next(stmt for stmt in seed.build_sample_sql(
        str(project), "cat", rows=5, sample_mode=True)
                  if stmt.startswith("INSERT INTO"))
    assert all(f"('{value}')" in insert for value in range(1, 6))
    assert insert.count("('") == 5


def test_sample_sql_rejects_too_many_rows_for_unique_boolean_source(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("IsActive", "boolean", source="is_active", unique=True),
    ])
    with pytest.raises(ValueError, match="cannot create 5 distinct values"):
        seed.build_sample_sql(str(project), "cat", rows=5, sample_mode=True)


def test_sample_plan_propagates_relationships_only_through_declared_dependencies(tmp_path):
    project = tmp_path / "project"
    models = project / "models"
    models.mkdir(parents=True)

    def owner(name, source=None, dependency=None):
        custom = []
        if source:
            custom.append({"property": "x-external-sources", "value": [
                {"relation": source, "source_name": source}]})
        if dependency:
            custom.append({"property": "x-dependencies", "value": [dependency]})
        return {"name": name, "properties": [{
            "name": "Id", "physicalType": "STRING", "customProperties": [
                {"property": "x-source-field",
                 "value": "raw_id" if source and not dependency else "Id"},
            ]}], "customProperties": custom}

    (project / "contract.yaml").write_text(yaml.safe_dump({"schema": [
        owner("upstream", source="raw_upstream"),
        owner("fact", source="raw_lookup", dependency="upstream"),
        owner("dim", source="raw_dim"),
        owner("unrelated", source="raw_unrelated"),
    ]}, sort_keys=False))
    (models / "sources.yml").write_text(yaml.safe_dump({"version": 2, "sources": [{
        "name": "raw", "schema": "tmp_seed", "tables": [
            {"name": name} for name in (
                "raw_upstream", "raw_lookup", "raw_dim", "raw_unrelated")],
    }]}, sort_keys=False))
    (models / "schema.yml").write_text(yaml.safe_dump({"version": 2, "models": [
        {"name": "fact", "columns": [{"name": "Id", "data_tests": [{
            "relationships": {"arguments": {"to": "ref('dim')", "field": "Id"}},
        }]}]},
        {"name": "dim", "columns": [{"name": "Id"}]},
    ]}, sort_keys=False))

    plan = seed._sample_plan_module().build_sample_plan(project, rows=2, raw_sources=[])
    domains = {(source["relation"], field["name"]): field["domain"]
               for source in plan["sources"] for field in source["fields"]}

    assert domains[("raw_upstream", "raw_id")] == domains[("raw_dim", "raw_id")]
    assert domains[("raw_lookup", "Id")] != domains[("raw_dim", "raw_id")]
    assert domains[("raw_unrelated", "raw_id")] != domains[("raw_dim", "raw_id")]


@pytest.mark.parametrize(("physical_type", "value"), [
    ("decimal(38,38)", "0." + "0" * 37 + "1"),
    ("decimal(1,0)", "1"),
    ("decimal(3,2)", "0.01"),
])
def test_sample_sql_decimal_values_fit_precision_and_scale(tmp_path, physical_type, value):
    project = _project_with_contract(tmp_path, [_property("amount", physical_type)])
    assert value in "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=1, sample_mode=True))


def test_sample_sql_map_key_follows_declared_key_type(tmp_path):
    project = _project_with_contract(tmp_path, [_property("attributes", "map<int,string>")])
    assert '{"1":"value"}' in "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=1, sample_mode=True))


def test_sample_sql_uses_typed_value_for_compatible_duplicate_source_field(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("IdText", "string", source="id"),
        _property("IdNumber", "int", source="id"),
    ])
    sql = "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=1, sample_mode=True))
    assert sql.count("`id` STRING") == 1
    assert "VALUES ('1')" in sql


def test_sample_sql_uses_integer_value_for_compatible_numeric_duplicates(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("IdInt", "int", source="id"),
        _property("IdBigint", "bigint", source="id"),
    ])
    assert "VALUES ('1')" in "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=1, sample_mode=True))


@pytest.mark.parametrize("physical_types", [
    ["STRING", "BIGINT", "BOOLEAN"],
    ["STRING", "DOUBLE", "BOOLEAN"],
    ["STRING", "BOOLEAN"],
])
def test_resolved_type_uses_integer_for_compatible_mixed_types(physical_types):
    assert seed._resolved_type("shared", physical_types) == "int"


def test_sample_sql_uses_distinct_integer_values_for_compatible_mixed_types(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("IdText", "string", source="id"),
        _property("IdNumber", "bigint", source="id"),
        _property("IdFlag", "boolean", source="id"),
    ])
    assert "VALUES ('1'), ('2')" in "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=2, sample_mode=True))


@pytest.mark.parametrize("physical_types", [
    ["STRING", "DATE"],
    ["STRING", "MAP<STRING,STRING>"],
])
def test_resolved_type_rejects_incompatible_mixed_types(physical_types):
    with pytest.raises(ValueError) as error:
        seed._resolved_type("shared", physical_types)
    assert all(physical_type in str(error.value) for physical_type in physical_types)


def test_sample_sql_rejects_integer_and_fractional_decimal_duplicates(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("IdInt", "int", source="id"),
        _property("IdDecimal", "decimal(1,1)", source="id"),
    ])
    with pytest.raises(ValueError, match="incompatible physical types.*id"):
        seed.build_sample_sql(str(project), "cat", rows=5, sample_mode=True)


def test_sample_sql_rejects_incompatible_duplicate_source_field_types(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("Id", "int", source="shared"),
        _property("Created", "timestamp", source="shared"),
    ])
    with pytest.raises(ValueError, match="incompatible physical types.*shared"):
        seed.build_sample_sql(str(project), "cat", rows=5, sample_mode=True)


def test_sample_sql_handles_decimal_parentheses_inside_struct_and_nested_map(tmp_path):
    project = _project_with_contract(tmp_path, [
        _property("details", "struct<small:decimal(1,1),name:string>"),
        _property("nested", "array<map<string,decimal(1,1)>>"),
    ])
    sql = "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=1, sample_mode=True))
    assert '{"small":0.1,"name":"value"}' in sql
    assert '[{"key":0.1}]' in sql


def test_sample_rows_reject_negative_values_in_api_and_cli(tmp_path, capsys):
    project = _project(tmp_path)
    with pytest.raises(ValueError, match="zero or a positive integer"):
        seed.build_sample_sql(str(project), "cat", rows=-1, sample_mode=True)
    assert seed.main(["seed_sources.py", str(project), "cat",
                      "--sample-mode", "--sample-rows", "-1"]) == 2
    assert "zero or a positive integer" in capsys.readouterr().err


def test_sample_row_counts_are_per_table_and_total():
    statements = [
        "CREATE OR REPLACE TABLE `cat`.`raw`.`orders` (`id` STRING)",
        "INSERT INTO `cat`.`raw`.`orders` (`id`) VALUES ('1')",
        "CREATE OR REPLACE TABLE `cat`.`raw`.`items` (`id` STRING)",
        "INSERT INTO `cat`.`raw`.`items` (`id`) VALUES ('1')",
    ]
    assert seed.sample_row_counts(statements, 5) == (5, 10)


def test_sample_sql_requires_explicit_sample_mode(tmp_path):
    with pytest.raises(TypeError, match="sample_mode"):
        seed.build_sample_sql(str(_project(tmp_path)), "cat", rows=1)


def test_sample_sql_rejects_non_disposable_schema(tmp_path):
    project = _project_with_contract(tmp_path, [_property("id", "int")], schema="prod_raw")
    with pytest.raises(ValueError, match="prod_raw.*not disposable"):
        seed.build_sample_sql(str(project), "cat", rows=1, sample_mode=True)


def test_sample_sql_accepts_disposable_schema(tmp_path):
    project = _project_with_contract(
        tmp_path, [_property("id", "int")], schema="kf_campaign_demo_seed")
    sql = "\n".join(seed.build_sample_sql(
        str(project), "cat", rows=1, sample_mode=True))
    assert "CREATE OR REPLACE TABLE `cat`.`kf_campaign_demo_seed`.`orders`" in sql


def test_cli_rejects_sample_rows_without_sample_mode(tmp_path, capsys):
    project = _project(tmp_path)
    assert seed.main(["seed_sources.py", str(project), "cat", "--sample-rows", "1"]) == 2
    captured = capsys.readouterr()
    assert "--sample-mode" in captured.err
    assert "CREATE OR REPLACE" not in captured.out


def test_cli_rejects_non_disposable_schema(tmp_path, capsys):
    project = _project_with_contract(tmp_path, [_property("id", "int")], schema="prod_raw")
    assert seed.main([
        "seed_sources.py", str(project), "cat", "--sample-mode", "--sample-rows", "1",
    ]) == 2
    captured = capsys.readouterr()
    assert "prod_raw" in captured.err and "not disposable" in captured.err
    assert "CREATE OR REPLACE" not in captured.out


def test_removed_replacement_override_is_not_an_api_keyword(tmp_path):
    project = _project_with_contract(tmp_path, [_property("id", "int")], schema="prod_raw")
    with pytest.raises(TypeError, match="allow_replace_non_demo_schema"):
        seed.build_sample_sql(
            str(project), "cat", rows=1, sample_mode=True,
            allow_replace_non_demo_schema=True)


def test_removed_replacement_override_is_not_a_cli_option(tmp_path, capsys):
    project = _project_with_contract(tmp_path, [_property("id", "int")], schema="prod_raw")
    assert seed.main([
        "seed_sources.py", str(project), "cat", "--sample-mode",
        "--allow-replace-non-demo-schema",
    ]) == 2
    captured = capsys.readouterr()
    assert "unrecognized arguments" in captured.err
    assert "CREATE OR REPLACE" not in captured.out


def test_legacy_cli_mode_remains_non_destructive(tmp_path, capsys):
    assert seed.main(["seed_sources.py", str(_project(tmp_path)), "cat"]) == 0
    sql = capsys.readouterr().out
    assert "CREATE TABLE IF NOT EXISTS" in sql
    assert "CREATE OR REPLACE" not in sql


def _project_with_schema(tmp_path, schema: str):
    p = tmp_path / "proj" / "models"
    p.mkdir(parents=True)
    (p / "sources.yml").write_text(yaml.safe_dump({
        "version": 2, "sources": [{"name": "raw", "schema": schema, "tables": [{"name": "orders"}]}]}))
    return tmp_path / "proj"


def test_check_seed_schema_rejects_unconfirmed_placeholder(tmp_path):
    """The whole point: catch the missing seed schema EARLY. The emit placeholder must fail the
    preflight so the user provides a real schema before a late build failure."""
    proj = _project_with_schema(tmp_path, seed.PLACEHOLDER_SCHEMA)
    with pytest.raises(ValueError, match="placeholder"):
        seed.check_seed_schema(str(proj))
    # the verify sandbox owns the placeholder deliberately
    assert seed.check_seed_schema(str(proj), allow_placeholder=True) == [seed.PLACEHOLDER_SCHEMA]


def test_check_seed_schema_passes_when_confirmed(tmp_path):
    proj = _project_with_schema(tmp_path, "kf_bronze_seed")
    assert seed.check_seed_schema(str(proj)) == ["kf_bronze_seed"]


def test_check_seed_schema_errors_when_no_source(tmp_path):
    (tmp_path / "proj" / "models").mkdir(parents=True)
    with pytest.raises(ValueError, match="no 'raw' source schema"):
        seed.check_seed_schema(str(tmp_path / "proj"))
