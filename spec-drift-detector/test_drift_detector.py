import ast
import json
import os
import shutil
import subprocess
import sys
import types
import re
import warnings
import zipfile
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path

import pandas as pd
import pytest

import build_canonical_template
import campaign_workbook as cw
import drift_detector as dd
import drift_query as dq
import finalize_code_specs as fcs
import regenerate_code_specs as rcs

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def test_regeneration_repository_bindings_are_explicit_and_portable(tmp_path):
    bindings = rcs._repo_bindings([f"ingestion={tmp_path / 'Ingestion'}",
                                   f"security={tmp_path / 'Security'}"])

    assert bindings == {"ingestion": (tmp_path / "Ingestion").resolve(),
                        "security": (tmp_path / "Security").resolve()}
    with pytest.raises(ValueError, match="id=/path"):
        rcs._repo_bindings([str(tmp_path)])
    with pytest.raises(ValueError, match="present and unique"):
        rcs._repo_bindings([f"ingestion={tmp_path}", f"ingestion={tmp_path}"])


def test_code_authoritative_rejects_unapproved_repository_binding(tmp_path):
    manifest = {"policy": rcs.POLICY, "repositories": [], "mappings": []}

    with pytest.raises(ValueError, match="match the approved repository IDs"):
        rcs.validate_mapping(manifest, {"rogue": tmp_path}, tmp_path)


def test_code_authoritative_rejects_paths_outside_approved_root(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()

    with pytest.raises(ValueError, match="escapes its approved root"):
        rcs._contained_file(root, "../secret.py", "implementation file")


def test_code_authoritative_regeneration_reads_spark_schema_and_projection(tmp_path):
    implementation = tmp_path / "campaign.py"
    implementation.write_text('''
from pyspark.sql.functions import col
from pyspark.sql.types import MapType, StringType, StructField, LongType

campaign_schema = {"Payload": MapType(StringType(), StringType())}
declared = StructField("CampaignKey", LongType(), False)

def final_select(df):
    return df.select(col("SourceId").cast(LongType()).alias("CampaignKey"))
''')

    assert rcs._schema_dict(implementation, "campaign_schema") == [
        ("Payload", "map<string,string>")]
    assert rcs._struct_fields(implementation) == {"campaignkey": ("bigint", False)}
    projection = rcs._python_projection(implementation)
    assert [(column.source_field, column.bronze_field, column.bronze_type)
            for column in projection] == [("SourceId", "CampaignKey", "bigint")]
    assert "alias(\"CampaignKey\")" in projection[0].transform_expr


def test_code_authoritative_projection_preserves_intermediate_derivations(tmp_path):
    package = tmp_path / "demo"
    package.mkdir()
    (package / "keys.py").write_text("""
from enum import Enum
class DataProviderKey(Enum):
    BRAZE_BQUI = 80
""")
    implementation = package / "campaign.py"
    implementation.write_text('''
from demo.keys import DataProviderKey
from pyspark.sql.functions import col, current_date, date_format, lit, when
from pyspark.sql.types import BooleanType, IntegerType, LongType, StringType

def transform(df):
    provider_mapping = {"BQUI": DataProviderKey.BRAZE_BQUI.value}
    hash_columns = ["DimCampaignTagKey", "CampaignId"]
    banner = "runtime"
    df = spark.sql("SELECT CampaignId, CampaignTag, 'BQUI' AS Banner, 'Braze' AS SourceSystem FROM t")
    df = df.withColumn("Meta_DataProviderKey", lit(provider_mapping[banner]))
    df = df.withColumn("Meta_ProcessingSlotId", date_format(current_date(), "yyyyMMdd").cast(IntegerType()))
    df = df.withColumn("IsTrade", when(lit(banner) == "TPUK", lit(1)).otherwise(lit(0)))
    df = add_primary_key(df, "DimCampaignTagKey", ["CampaignId", "CampaignTag"])
    df = add_foreign_key(df, "DimCampaignKey", provider_mapping[banner], ["CampaignId"])
    df = add_data_hash(df, "Meta_DataHash", hash_columns)
    return df.select(
        col("DimCampaignTagKey").cast(LongType()),
        col("DimCampaignKey").cast(LongType()),
        col("CampaignId").cast(StringType()),
        col("Banner").cast(StringType()),
        col("SourceSystem").cast(StringType()),
        col("IsTrade").cast(BooleanType()),
        col("Meta_DataHash").cast(LongType()),
        col("Meta_DataProviderKey").cast(IntegerType()),
        col("Meta_ProcessingSlotId").cast(IntegerType()),
    )
''')

    by_name = {column.bronze_field: column for column in rcs._python_projection(implementation)}

    assert by_name["DimCampaignTagKey"].transform_expr == (
        "xxhash64(col('Meta_DataProviderKey'), col('CampaignId'), col('CampaignTag'))")
    assert "xxhash64(lit(80), col('CampaignId'), lit(None))" in by_name[
        "DimCampaignKey"].transform_expr
    assert by_name["Meta_DataHash"].transform_expr == (
        "xxhash64(col('DimCampaignTagKey'), col('CampaignId'))")
    assert by_name["Meta_DataProviderKey"].transform_expr == "lit(80)"
    assert "current_date()" in by_name["Meta_ProcessingSlotId"].transform_expr
    assert "lit('BQUI') == 'TPUK'" in by_name["IsTrade"].transform_expr
    assert by_name["Banner"].transform_expr == "'BQUI'"
    assert by_name["SourceSystem"].transform_expr == "'Braze'"


def test_code_authoritative_does_not_read_unapproved_imported_constants(tmp_path):
    package = tmp_path / "demo"
    package.mkdir()
    constants = package / "keys.py"
    constants.write_text("from enum import Enum\nclass Keys(Enum):\n    VALUE = 80\n")
    implementation = package / "campaign.py"
    implementation.write_text('''
from demo.keys import Keys
def transform(df):
    provider_mapping = {"BQUI": Keys.VALUE.value}
    banner = "runtime"
    df = spark.sql("SELECT 'BQUI' AS Banner")
    df = df.withColumn("Meta_DataProviderKey", lit(provider_mapping[banner]))
    return df.select(col("Meta_DataProviderKey").cast(IntegerType()))
''')

    with pytest.raises(ValueError, match="imported constants file is not approved"):
        rcs._python_projection(implementation, {implementation.resolve()})
    approved = rcs._python_projection(
        implementation, {implementation.resolve(), constants.resolve()})[0]

    assert approved.transform_expr == "lit(80)"


def test_code_authoritative_projection_recovers_constants_from_malformed_spark_sql(tmp_path):
    implementation = tmp_path / "event.py"
    implementation.write_text('''
def transform(df):
    banner = "runtime"
    provider_mapping = {"BQUI": 80}
    df = spark.sql("SELECT 'BQUI' AS Banner, broken( FROM source")
    df = df.withColumn("Meta_DataProviderKey", lit(provider_mapping[banner]))
    return df.select(col("Banner").cast(StringType()),
                     col("Meta_DataProviderKey").cast(IntegerType()))
''')

    by_name = {column.bronze_field: column for column in rcs._python_projection(implementation)}

    assert by_name["Banner"].transform_expr == "'BQUI'"
    assert by_name["Meta_DataProviderKey"].transform_expr == "lit(80)"


@pytest.mark.parametrize("sql", [
    "SELECT 'BQUI' AS Banner UNION ALL SELECT 'TPUK' AS Banner",
    "SELECT 1 AS Banner UNION ALL SELECT 2 AS Banner",
    "SELECT TRUE AS Banner UNION ALL SELECT FALSE AS Banner",
])
def test_code_authoritative_does_not_promote_conflicting_union_literals(sql):
    tree = ast.parse(f'''
def transform():
    return spark.sql({sql!r})
''')

    assert "Banner" not in rcs._spark_sql_constants(tree)


def test_code_authoritative_preserves_safe_to_json_sql_derivation(tmp_path):
    implementation = tmp_path / "conversion.py"
    implementation.write_text('''
def transform(df):
    df = spark.sql("SELECT to_json(Attributes) AS Attributes FROM source")
    return df.select(col("Attributes").cast(StringType()))
''')

    projection = rcs._python_projection(implementation)

    assert projection[0].transform_expr == "to_json(col('Attributes'))"


def test_code_authoritative_preserves_to_date_derivation(tmp_path):
    implementation = tmp_path / "discount.py"
    implementation.write_text('''
def transform(df):
    return df.withColumn(
        "RecordDate", to_date(col("Meta_SourceSlotId").cast("string"), "yyyyMMdd"))
''')

    projection = dd.extract_python(implementation.read_text())["columns"]

    assert projection[0].bronze_field == "RecordDate"
    assert projection[0].transform_expr == (
        'to_date(col("Meta_SourceSlotId").cast("string"), "yyyyMMdd")')


def test_code_authoritative_extracts_fact1_framework_derivations(tmp_path):
    fact1 = tmp_path / "src/databricks/kingfisher/custom_modellers/fact1.py"
    system = tmp_path / "src/databricks/configs/system.yml"
    fact1.parent.mkdir(parents=True)
    system.parent.mkdir(parents=True)
    fact1.write_text("helpers.add_hash_column(df, business_keys, fact_key_hash_column)\n")
    system.write_text("defaultHashAlgoritm: xxhash64\n")
    data = {
        "target": {"outputType": "fact1"},
        "schema": {"businessKeys": ["FactKey"]},
    }

    facts, paths = rcs._framework_facts(data, {fact1.resolve(), system.resolve()})

    assert paths == [fact1.resolve(), system.resolve()]
    assert facts["Meta_FactKeyHash"] == {
        "pyspark_expression": "xxhash64(col('FactKey'))",
        "dbt_sql": "{{ kingfisher_key(['FactKey']) }}",
        "provenance": "fact1 businessKeys with system defaultHashAlgoritm=xxhash64",
        "inline_in_plan": False,
    }
    assert "var('processing_slot_id'" in facts["Meta_ProcessingSlotId"]["dbt_sql"]
    assert facts["Meta_ProcessingSlotId"]["inline_in_plan"] is True


def test_code_authoritative_finds_nullable_union_branch_columns(tmp_path):
    implementation = tmp_path / "event.py"
    implementation.write_text('''
def transform(df):
    return spark.sql("SELECT id AS EventId, NULL AS CampaignId FROM events")
''')

    assert rcs._python_null_columns(implementation) == {"campaignid"}


def _plan_entry(relation, implementation_files=None):
    return {
        "item": {"relation": {"catalog": relation.catalog, "schema": relation.schema,
                               "table": relation.table},
                 "implementation_files": implementation_files or []},
        "relation": relation,
    }


def _basic_union_plan_context(tmp_path):
    dependencies = [dd.SpecTable("", "raw", name, "", "")
                    for name in ("dep_one", "dep_two")]
    relation = dd.SpecTable("", "gold", "event", "", "", [
        dd.SpecColumn("id", "", "id", "string", True, "", "", "", False),
    ], dependencies=["raw.dep_one", "raw.dep_two"])
    record = {"repo": "ingestion", "relative_path": "event.py", "sha256": "source-sha"}
    entry = _plan_entry(relation, [record])
    return entry, [*[_plan_entry(item) for item in dependencies], entry]


def test_code_authoritative_emits_union_authoring_plan(tmp_path):
    implementation = tmp_path / "event.py"
    implementation.write_text('''
def build(dep_one, dep_two, lookup):
    dep_one.createOrReplaceTempView("dep_one")
    dep_two.createOrReplaceTempView("dep_two")
    df = spark.sql("""WITH one AS (SELECT id, slot FROM dep_one),
two AS (SELECT id, slot FROM dep_two)
SELECT * FROM one UNION ALL SELECT * FROM two""")
    df = deduplicate_by_slot(df, ["id"], {"slot"})
    lookup = lookup.select("lookup_key", "id")
    return df
''')
    dependency_one = dd.SpecTable("", "raw", "dep_one", "", "")
    dependency_two = dd.SpecTable("", "raw", "dep_two", "", "")
    relation = dd.SpecTable("", "gold", "event", "", "", [
        dd.SpecColumn("id", "", "id", "string", True, "", "", "", False),
        dd.SpecColumn("lookup_key", "", "lookup_key", "bigint", True, "", "", "", False),
    ], dependencies=["raw.dep_one", "raw.dep_two"], external_sources=[{
        "relation": "raw.lookup", "source_name": "raw_lookup"}], relation_logic=[{
            "join_condition": "unioned.id = lookup.id", "temporary_name": "lookup",
            "source_transform": "deduplicate by id ordered by updated_at descending",
        }])
    record = {"repo": "ingestion", "relative_path": "event.py", "sha256": "source-sha"}
    entry = _plan_entry(relation, [record])
    entry["evidence"] = {"framework_facts": {
        "Meta_ProcessingSlotId": {
            "dbt_sql": "cast(20260101 as int)", "inline_in_plan": True},
        "Meta_FactKeyHash": {
            "dbt_sql": "{{ kingfisher_key(['id']) }}", "inline_in_plan": False},
    }}
    prepared = [_plan_entry(dependency_one), _plan_entry(dependency_two), entry]

    plan = rcs._authoring_plan(entry, prepared, {"ingestion": tmp_path})

    assert plan["kind"] == "sql_prefix_projection"
    assert plan["final_source"] == "with_framework"
    assert plan["output_columns"] == ["id", "lookup_key"]
    assert "{{ ref('raw__dep_one') }}" in plan["sql_prefix"]
    assert "{{ ref('raw__dep_two') }}" in plan["sql_prefix"]
    assert "{{ source('raw', 'raw_lookup') }}" in plan["sql_prefix"]
    assert "partition by id" in plan["sql_prefix"]
    assert "id,\n        updated_at\n    from" in plan["sql_prefix"]
    assert "lookup.lookup_key" in plan["sql_prefix"]
    assert "cast(20260101 as int) as Meta_ProcessingSlotId" in plan["sql_prefix"]
    assert "Meta_FactKeyHash" not in plan["sql_prefix"]


def test_code_authoritative_union_plan_matches_lookup_side_by_alias(tmp_path):
    implementation = tmp_path / "event.py"
    implementation.write_text('''
def build(dep_one, dep_two, lookup):
    dep_one.createOrReplaceTempView("dep_one")
    dep_two.createOrReplaceTempView("dep_two")
    df = spark.sql("SELECT * FROM dep_one UNION ALL SELECT * FROM dep_two")
    df = deduplicate_by_slot(df, ["event_id"], ["slot"])
    lookup = lookup.select("lookup_key", "lookup_id")
    return df
''')
    dependencies = [dd.SpecTable("", "raw", name, "", "")
                    for name in ("dep_one", "dep_two")]
    relation = dd.SpecTable("", "gold", "event", "", "", [
        dd.SpecColumn("event_id", "", "event_id", "string", True, "", "", "", False),
        dd.SpecColumn("lookup_key", "", "lookup_key", "bigint", True, "", "", "", False),
    ], dependencies=["raw.dep_one", "raw.dep_two"], external_sources=[{
        "relation": "raw.lookup", "source_name": "raw_lookup"}], relation_logic=[{
            "join_condition": "lookup.lookup_id = unioned.event_id", "temporary_name": "lookup",
            "source_transform": "deduplicate by lookup_id ordered by updated_at descending",
        }])
    record = {"repo": "ingestion", "relative_path": "event.py", "sha256": "source-sha"}
    entry = _plan_entry(relation, [record])

    plan = rcs._authoring_plan(
        entry, [*[_plan_entry(item) for item in dependencies], entry], {"ingestion": tmp_path})

    assert "lookup.lookup_key" in plan["sql_prefix"]
    assert "lookup.lookup_id = unioned.event_id" in plan["sql_prefix"]


def test_code_authoritative_union_plan_rejects_unmapped_temp_view(tmp_path):
    implementation = tmp_path / "event.py"
    implementation.write_text('''
def build(dep_one, dep_two, rogue):
    dep_one.createOrReplaceTempView("dep_one")
    dep_two.createOrReplaceTempView("dep_two")
    rogue.createOrReplaceTempView("rogue")
    df = spark.sql("SELECT * FROM dep_one UNION ALL SELECT * FROM dep_two")
    return deduplicate_by_slot(df, ["id"], ["slot"])
''')
    entry, prepared = _basic_union_plan_context(tmp_path)

    with pytest.raises(ValueError, match="temporary view rogue"):
        rcs._authoring_plan(entry, prepared, {"ingestion": tmp_path})


def test_code_authoritative_sql_extraction_rejects_multiple_queries(tmp_path):
    implementation = tmp_path / "event.py"
    implementation.write_text('''
def build():
    first = spark.sql("SELECT 1 AS id")
    return spark.sql("SELECT 2 AS id")
''')

    with pytest.raises(ValueError, match="exactly one"):
        rcs._embedded_spark_sql(implementation)


def test_code_authoritative_sql_extraction_ignores_dead_functions_and_docstrings(tmp_path):
    implementation = tmp_path / "event.py"
    implementation.write_text('''
def unused():
    "SELECT * FROM dead_table UNION ALL SELECT * FROM other_dead_table"
    return spark.sql("SELECT * FROM dead_table")
def build():
    return spark.sql("SELECT 1 AS id")
''')

    assert rcs._embedded_spark_sql(implementation) == "SELECT 1 AS id"


def test_code_authoritative_plan_rejects_unhandled_dataframe_logic(tmp_path):
    implementation = tmp_path / "event.py"
    implementation.write_text('''
def build(dep_one, dep_two):
    dep_one.createOrReplaceTempView("dep_one")
    dep_two.createOrReplaceTempView("dep_two")
    df = spark.sql("SELECT * FROM dep_one UNION ALL SELECT * FROM dep_two")
    df = df.filter("is_valid = true")
    return deduplicate_by_slot(df, ["id"], ["slot"])
''')
    entry, prepared = _basic_union_plan_context(tmp_path)

    with pytest.raises(ValueError, match="unhandled DataFrame operation: filter"):
        rcs._authoring_plan(entry, prepared, {"ingestion": tmp_path})


def test_code_authoritative_emits_two_stage_authoring_plan(tmp_path):
    stage = tmp_path / "aggregate_stg1.py"
    stage.write_text('''
def build(fact):
    fact.createOrReplaceTempView("fact")
    expr = "WITH base AS (SELECT id FROM fact) (SELECT id FROM base)"
    return spark.sql(expr)
''')
    final = tmp_path / "aggregate.py"
    final.write_text('''
def build(stage, dim):
    stage.createOrReplaceTempView("aggregate_stg1")
    dim.createOrReplaceTempView("dim")
    return spark.sql("SELECT s.id, d.name FROM aggregate_stg1 s LEFT JOIN dim d ON s.id = d.id")
''')
    fact = dd.SpecTable("", "gold", "fact", "", "")
    dim = dd.SpecTable("", "gold", "dim", "", "")
    relation = dd.SpecTable("", "gold", "aggregate", "", "", [
        dd.SpecColumn("id", "", "id", "string", True, "", "", "", False),
        dd.SpecColumn("name", "", "name", "string", True, "", "", "", False),
    ], dependencies=["gold.fact", "gold.dim"])
    records = [
        {"repo": "ingestion", "relative_path": "aggregate_stg1.py", "sha256": "stage-sha"},
        {"repo": "ingestion", "relative_path": "aggregate.py", "sha256": "final-sha"},
    ]
    entry = _plan_entry(relation, records)
    prepared = [_plan_entry(fact), _plan_entry(dim), entry]

    plan = rcs._authoring_plan(entry, prepared, {"ingestion": tmp_path})

    assert plan["final_source"] == "joined"
    assert "{{ ref('gold__fact') }}" in plan["sql_prefix"]
    assert "{{ ref('gold__dim') }}" in plan["sql_prefix"]
    assert "from stg1 s" in plan["sql_prefix"].casefold()
    assert len(plan["provenance"]) == 2


def test_code_authoritative_emits_exact_sql_view_plan(tmp_path):
    implementation = tmp_path / "views.sql"
    implementation.write_text("""
CREATE OR REPLACE VIEW served.event AS
WITH filtered AS (
    SELECT id FROM physical.events WHERE active = true
)
SELECT filtered.id, lookup.name
FROM filtered
LEFT JOIN raw.lookup AS lookup ON filtered.id = lookup.id
""")
    upstream = dd.SpecTable("", "served", "upstream", "", "")
    relation = dd.SpecTable("", "served", "event", "", "", [
        dd.SpecColumn("id", "", "id", "string", True, "", "", "", False),
        dd.SpecColumn("name", "", "name", "string", True, "", "", "", False),
    ], dependencies=["served.upstream"], external_sources=["raw.lookup"])
    record = {"repo": "security", "relative_path": "views.sql", "sha256": "source-sha"}
    entry = _plan_entry(relation, [record])
    entry["dependency_aliases"] = {"physical.events": "served.upstream"}
    entry["evidence"] = {
        "kind": "sql", "path": implementation,
        "physical_relation": "served.event",
    }

    plan = rcs._authoring_plan(
        entry, [_plan_entry(upstream), entry], {"security": tmp_path})

    assert plan["final_source"] == "code_authoritative"
    assert "{{ ref('served__upstream') }}" in plan["sql_prefix"]
    assert "{{ source('raw', 'raw_lookup') }}" in plan["sql_prefix"]
    assert "FROM filtered" in plan["sql_prefix"]
    assert "active = TRUE" in plan["sql_prefix"]
    assert plan["provenance"] == [{
        "implementation_sha256": "source-sha", "relative_path": "views.sql"}]


def test_code_authoritative_emits_relational_plan_for_simple_pyspark_join(tmp_path):
    pipeline = tmp_path / "customer_orders.pipeline.yml"
    pipeline.write_text("""
name: customer_orders
orientation: target
sources:
  left: {pipeline: left.pipeline.yml}
  right: {pipeline: right.pipeline.yml}
target: {lakeLocation: [served, customer_orders]}
schema:
  columns:
    - {name: OrderId, dataType: LongType}
    - {name: CustomerName, dataType: StringType}
""")
    implementation = tmp_path / "customer_orders.py"
    implementation.write_text('''
class CustomerOrders:
    def transform(self):
        left = self.input_dfs.get("left")
        right = self.input_dfs.get("right")
        joined = left.alias("orders").join(
            other=right.alias("customers"),
            on=col("orders.CustomerId") == col("customers.CustomerId"),
            how="left")
        return joined.select(
            col("orders.OrderId").alias("OrderId"),
            col("customers.Name").alias("CustomerName"))
''')
    relation = dd.SpecTable("", "served", "customer_orders", "", "", [
        dd.SpecColumn("OrderId", "", "OrderId", "bigint", True, "", "", "", False),
        dd.SpecColumn("CustomerName", "", "CustomerName", "string", True, "", "", "", False),
    ], external_sources=["raw.left", "raw.right"])
    records = [
        {"repo": "ingestion", "relative_path": pipeline.name, "sha256": "pipeline-sha"},
        {"repo": "ingestion", "relative_path": implementation.name, "sha256": "python-sha"},
    ]
    entry = _plan_entry(relation, records)
    entry["evidence"] = {"kind": "yml", "path": pipeline, "orientation": "target"}
    entry["code"] = dd.CodeTable(
        "customer_orders", [], "", [],
        source_module_paths=[str(pipeline), str(implementation)])

    plan = rcs._authoring_plan(entry, [entry], {"ingestion": tmp_path})

    assert plan["kind"] == "relational_plan"
    assert plan["inputs"] == [
        {"id": "left", "kind": "source", "source_name": "raw_left"},
        {"id": "right", "kind": "source", "source_name": "raw_right"},
    ]
    assert plan["stages"][0] == {
        "id": "joined", "operation": "join", "left": "left", "right": "right",
        "left_alias": "orders", "right_alias": "customers", "join_type": "left",
        "condition": {"op": "eq", "args": [
            {"column": "orders.CustomerId"}, {"column": "customers.CustomerId"}]},
        "select": [
            {"name": "OrderId", "expression": {"column": "orders.OrderId"}},
            {"name": "CustomerName", "expression": {"column": "customers.Name"}},
        ],
    }
    assert plan["final_stage"] == "joined"
    assert plan["output_columns"] == ["OrderId", "CustomerName"]


def test_code_authoritative_emits_single_input_projection_plan(tmp_path):
    implementation = tmp_path / "events.py"
    implementation.write_text("def transform(): pass\n")
    relation = dd.SpecTable("", "served", "events", "", "", [
        dd.SpecColumn("event_id", "", "EventId", "string", True, "", "", "", False),
    ], external_sources=[{"relation": "raw.events", "source_name": "raw_events"}])
    record = {"repo": "ingestion", "relative_path": implementation.name,
              "sha256": "implementation-sha"}
    entry = _plan_entry(relation, [record])
    entry["evidence"] = {"kind": "python", "path": implementation}

    plan = rcs._authoring_plan(entry, [entry], {"ingestion": tmp_path})

    assert plan["kind"] == "sql_prefix_projection"
    assert plan["final_source"] == "code_authoritative"
    assert "{{ source('raw', 'raw_events') }}" in plan["sql_prefix"]
    assert plan["output_columns"] == ["EventId"]
    assert plan["provenance"] == [{
        "implementation_sha256": "implementation-sha",
        "relative_path": "events.py",
    }]


def test_code_authoritative_emits_single_dependency_sql_plan_with_dedup(tmp_path):
    implementation = tmp_path / "served.py"
    implementation.write_text('''
def build(events):
    events.createOrReplaceTempView("events")
    df = spark.sql("SELECT id, slot FROM events")
    return deduplicate_by_slot(df, ["id"], ["slot"])
''')
    dependency = dd.SpecTable("", "raw", "events", "", "")
    relation = dd.SpecTable("", "served", "events", "", "", [
        dd.SpecColumn("id", "", "id", "string", True, "", "", "", False),
    ], dependencies=["raw.events"])
    record = {"repo": "ingestion", "relative_path": implementation.name,
              "sha256": "implementation-sha"}
    entry = _plan_entry(relation, [record])

    plan = rcs._authoring_plan(
        entry, [_plan_entry(dependency), entry], {"ingestion": tmp_path})

    assert plan["kind"] == "sql_prefix_projection"
    assert plan["final_source"] == "code_authoritative"
    assert "{{ ref('raw__events') }}" in plan["sql_prefix"]
    assert "partition by id" in plan["sql_prefix"]
    assert "order by slot desc" in plan["sql_prefix"]


def test_single_dependency_sql_does_not_fallback_after_unhandled_logic(tmp_path):
    implementation = tmp_path / "served.py"
    implementation.write_text('''
def build(events):
    events.createOrReplaceTempView("events")
    df = spark.sql("SELECT id FROM events")
    return df.filter("id is not null")
''')
    dependency = dd.SpecTable("", "raw", "events", "", "")
    relation = dd.SpecTable("", "served", "events", "", "", [
        dd.SpecColumn("id", "", "id", "string", True, "", "", "", False),
    ], dependencies=["raw.events"])
    record = {"repo": "ingestion", "relative_path": implementation.name,
              "sha256": "implementation-sha"}
    entry = _plan_entry(relation, [record])
    entry["evidence"] = {"kind": "yml", "path": implementation}
    entry["code"] = dd.CodeTable(
        "events", [], "", [], source_module_paths=[str(implementation)])

    assert rcs._authoring_plan(
        entry, [_plan_entry(dependency), entry], {"ingestion": tmp_path}) is None


def _stale_graph_context(source_tables):
    source = dd.SpecTable("", "served", "event", "", "")
    code = dd.CodeTable(
        "served.event", ["served", "event"], "",
        [dd.CodeColumn("id", "id", "string", "")],
        source_tables=source_tables,
    )
    item = {
        "relation": {"catalog": "", "schema": "served", "table": "event"},
        "dependencies": ["stale.dependency"],
        "external_sources": ["Calculated", "stale.source"],
        "relation_logic": [{"source_table": "stale.source"}],
    }
    return source, code, item


def test_code_authoritative_sql_graph_replaces_stale_mapping_graph():
    source, code, item = _stale_graph_context(["raw.events", "raw.lookup"])

    relation, _ = rcs._derived_relation(
        item, [], source, code,
        {"kind": "sql", "nullability": {}, "origins": {}, "keys": set(),
         "physical_relation": "served.event"})

    assert relation.dependencies == []
    assert relation.external_sources == ["raw.events", "raw.lookup"]
    assert relation.relation_logic == []


def test_code_authoritative_assigns_standard_framework_metadata_types():
    source = dd.SpecTable("", "served", "event", "", "", [
        dd.SpecColumn("slot", "", "slot", "TBD_NEEDS_REVIEW", None, "", "", "", False),
        dd.SpecColumn("Meta_DataProviderKey", "", "Meta_DataProviderKey",
                      "TBD_NEEDS_REVIEW", None, "", "", "", False),
    ])
    code = dd.CodeTable("served.event", [], "", [
        dd.CodeColumn("slot", "slot", "", ""),
        dd.CodeColumn("Meta_DataProviderKey", "Meta_DataProviderKey", "", ""),
    ])
    item = {"relation": {"catalog": "", "schema": "served", "table": "event"},
            "dependencies": [], "external_sources": ["raw.event"], "relation_logic": []}

    relation, derivation = rcs._derived_relation(
        item, [], source, code,
        {"kind": "sql", "nullability": {}, "origins": {}, "keys": set(),
         "physical_relation": "served.event"})

    assert [column.bronze_type for column in relation.columns] == ["integer", "integer"]
    assert [item["type"] for item in derivation] == ["framework", "framework"]


def test_code_authoritative_target_pipeline_graph_replaces_stale_mapping_graph():
    source, code, item = _stale_graph_context(["WAKH_promotions_v3", "raw_lookup_v2"])

    relation, _ = rcs._derived_relation(
        item, [], source, code,
        {"kind": "yml", "orientation": "target", "nullability": {}, "origins": {},
         "keys": set(), "physical_relation": None})

    assert relation.dependencies == []
    assert relation.external_sources == ["WAKH", "raw_lookup"]
    assert relation.relation_logic == []


def test_code_authoritative_retains_approved_logic_for_code_observed_lookup():
    source = dd.SpecTable("", "served", "event", "", "")
    code = dd.CodeTable(
        "served.event", ["served", "event"], "",
        [dd.CodeColumn("id", "id", "string", "")],
        source_tables=["raw.events", "nucleus_pii.dim_customer_account"],
    )
    logic = {"source_schema": "nucleus_pii", "source_table": "dim_customer_account",
             "join_type": "left", "join_condition": "event.id = customer.id",
             "where_clause": "", "source_transform": "deduplicate by id",
             "temporary_name": "customer", "provenance": []}
    item = {"relation": {"catalog": "", "schema": "served", "table": "event"},
            "dependencies": [], "external_sources": [], "relation_logic": [logic]}

    relation, _ = rcs._derived_relation(
        item, [], source, code,
        {"kind": "yml", "orientation": "target", "nullability": {}, "origins": {},
         "keys": set(), "physical_relation": None})

    assert relation.relation_logic == [logic]


def test_code_authoritative_candidate_selection_respects_execution_stage():
    assert rcs._stage_score({"target_layer": "View"}, {"kind": "sql"}) > rcs._stage_score(
        {"target_layer": "View"}, {"kind": "python"})
    assert rcs._stage_score({"target_layer": "Presented"}, {
        "kind": "yml", "orientation": "target"}) > rcs._stage_score(
            {"target_layer": "Presented"}, {"kind": "python"})
    assert rcs._stage_score({"target_layer": "Cleansed"}, {
        "kind": "yml", "orientation": "source"}) > rcs._stage_score(
            {"target_layer": "Cleansed"}, {"kind": "sql"})


def test_code_authoritative_sql_candidate_uses_approved_pipeline_schema_types(tmp_path):
    view = tmp_path / "views.sql"
    view.write_text(
        "CREATE OR REPLACE VIEW served.event AS "
        "WITH names AS (SELECT PromotionName AS ParentPromotionName, slot FROM raw.event) "
        "SELECT ParentPromotionName AS PublishedPromotionName, slot FROM names")
    pipeline = tmp_path / "event.pipeline.yml"
    pipeline.write_text("""
name: raw_event
orientation: source
target:
  lakeLocation: [raw, event]
schema:
  columns:
    - {name: PromotionName, dataType: StringType}
    - {name: slot, dataType: IntegerType}
""")
    item = {
        "relation": {"catalog": "", "schema": "served", "table": "event"},
        "target_layer": "View",
        "implementation_files": [
            {"repo": "security", "relative_path": view.name, "sha256": "view-sha"},
            {"repo": "security", "relative_path": pipeline.name, "sha256": "pipeline-sha",
             "purpose": "type_schema"},
        ],
    }
    source = dd.SpecTable("", "served", "event", "", "", [
        dd.SpecColumn("PromotionName", "", "PublishedPromotionName", "TBD_NEEDS_REVIEW",
                      None, "", "", "", False),
        dd.SpecColumn("slot", "", "slot", "TBD_NEEDS_REVIEW",
                      None, "", "", "", False),
    ])

    code, evidence = rcs._code_candidate(item, {"security": tmp_path}, source)

    assert evidence["kind"] == "sql"
    assert evidence["path"] == view
    assert {column.bronze_field: column.bronze_type for column in code.columns} == {
        "PublishedPromotionName": "string", "slot": "integer"}
    assert evidence["origins"] == {
        "publishedpromotionname": "Approved pipeline schema",
        "slot": "Approved pipeline schema"}


def test_code_authoritative_identity_uses_physical_target_location():
    item = {"relation": {
        "catalog": "", "schema": "nucleus", "table": "fact_order_basket_item_event_bqui"}}
    bqui = dd.CodeTable(
        "Fact Sale Order Item Event Transactions",
        ["Master", "Sales", "FactOrderBasketItemEventBQUI", "schemaVersion="], "")
    capl = dd.CodeTable(
        "Fact Sale Order Item Event Transactions",
        ["Master", "Sales", "FactOrderBasketItemEventCAPL", "schemaVersion="], "")

    assert rcs._identity_score(item, bqui, "yml") > rcs._identity_score(item, capl, "yml")


def test_code_authoritative_resolves_passthrough_type_from_live_dependency():
    dependency_column = dd.SpecColumn("", "", "SourceId", "string", None, "", "", "", False)
    dependency = dd.SpecTable("", "nucleus", "source", "", "", [dependency_column])
    served_column = dd.SpecColumn("SourceId", "", "TargetId", "", None, "", "", "", False)
    served = dd.SpecTable("", "served", "view", "", "", [served_column])
    served.dependencies = ["nucleus.source"]
    code_column = dd.CodeColumn("SourceId", "TargetId", "", "")
    prepared = [
        {"item": {"relation": {"catalog": "", "schema": "nucleus", "table": "source"},
                  "dependencies": []},
         "relation": dependency, "code": dd.CodeTable("source", [], "", []),
         "derivation": [{"column": "SourceId", "type": "code"}],
         "evidence": {"origins": {}}},
        {"item": {"relation": {"catalog": "", "schema": "served", "table": "view"},
                  "dependencies": []},
         "relation": served, "code": dd.CodeTable("view", [], "", [code_column]),
         "derivation": [{"column": "TargetId", "type": "review"}],
         "evidence": {"origins": {}}},
    ]

    rcs._resolve_dependency_types(prepared)

    assert code_column.bronze_type == "string"
    assert served_column.bronze_type == served_column.source_type == "string"
    assert prepared[1]["derivation"][0]["type"] == "code"


def test_code_authoritative_dependency_types_converge_through_stale_intermediate():
    upstream = dd.SpecTable("", "served", "upstream", "", "", [
        dd.SpecColumn("", "", "Value", "string", None, "", "", "", False)])
    middle_column = dd.SpecColumn("", "", "Value", "struct", None, "", "", "", False)
    middle = dd.SpecTable("", "served", "middle", "", "", [middle_column],
                          dependencies=["served.upstream"])
    downstream_column = dd.SpecColumn("", "", "Value", "binary", None, "", "", "", False)
    downstream = dd.SpecTable("", "served", "downstream", "", "", [downstream_column],
                              dependencies=["served.middle"])

    def entry(relation, type_basis, with_code=False):
        code = [dd.CodeColumn("Value", "Value", "", "")] if with_code else []
        return {
            "item": {"relation": {"catalog": "", "schema": relation.schema,
                                   "table": relation.table}},
            "relation": relation, "code": dd.CodeTable(relation.table, [], "", code),
            "derivation": [{"column": "Value", "type": type_basis}],
            "evidence": {"origins": {}},
        }

    prepared = [entry(downstream, "source_spec", True),
                entry(middle, "source_spec", True), entry(upstream, "code")]

    rcs._resolve_dependency_types(prepared)

    assert middle_column.bronze_type == downstream_column.bronze_type == "string"


def test_code_authoritative_promotes_generated_external_source_to_dependency():
    upstream = dd.SpecTable("", "served", "upstream", "", "")
    downstream = dd.SpecTable("", "served", "downstream", "", "",
                              external_sources=[{
                                  "relation": "served.upstream", "source_name": "served_upstream"}])
    prepared = [
        {"item": {"relation": {"catalog": "", "schema": "served", "table": "upstream"}},
         "relation": upstream},
        {"item": {"relation": {"catalog": "", "schema": "served", "table": "downstream"}},
         "relation": downstream},
    ]

    rcs._promote_internal_sources(prepared)

    assert downstream.external_sources == []
    assert downstream.dependencies == ["served.upstream"]
    assert prepared[1]["dependency_aliases"] == {
        "served.upstream": "served.upstream"}


def test_code_authoritative_promotes_physical_source_and_rewrites_relation_logic():
    upstream = dd.SpecTable(
        "", "", "Canvas_step", "", "",
        external_sources=[{"relation": "canvas_step", "source_name": "canvas_step"}],
    )
    downstream = dd.SpecTable(
        "", "nucleus", "dim_canvas_step", "", "",
        external_sources=[{"relation": "braze.canvas_step", "source_name": "canvas_step"}],
        relation_logic=[{
            "source_schema": "", "source_table": "braze.canvas_step",
            "join_type": "projection", "join_condition": "", "where_clause": "",
            "source_transform": "", "temporary_name": "", "provenance": [],
        }],
    )
    prepared = [
        {"item": {"relation": {"catalog": "", "schema": "", "table": "Canvas_step"},
                  "source_layer": "Source", "target_layer": "Cleansed"},
         "relation": upstream, "evidence": {"physical_relation": "canvas_step"}},
        {"item": {"relation": {"catalog": "", "schema": "nucleus",
                                "table": "dim_canvas_step"},
                  "source_layer": "Cleansed", "target_layer": "Presented"},
         "relation": downstream, "evidence": {}},
    ]

    rcs._promote_internal_sources(prepared)

    assert downstream.external_sources == []
    assert downstream.dependencies == ["Canvas_step"]
    assert downstream.relation_logic[0]["source_schema"] == ""
    assert downstream.relation_logic[0]["source_table"] == "Canvas_step"
    assert upstream.dependencies == []
    assert upstream.external_sources == [
        {"relation": "canvas_step", "source_name": "canvas_step"}]


def test_code_authoritative_does_not_promote_ambiguous_physical_source():
    first = dd.SpecTable("", "", "first", "", "")
    second = dd.SpecTable("", "", "second", "", "")
    downstream = dd.SpecTable(
        "", "served", "downstream", "", "",
        external_sources=[{"relation": "raw.shared", "source_name": "shared"}],
    )
    prepared = [
        {"item": {"relation": {"catalog": "", "schema": "", "table": "first"}},
         "relation": first, "evidence": {"physical_relation": "raw.shared"}},
        {"item": {"relation": {"catalog": "", "schema": "", "table": "second"}},
         "relation": second, "evidence": {"physical_relation": "raw.shared"}},
        {"item": {"relation": {"catalog": "", "schema": "served",
                                "table": "downstream"}},
         "relation": downstream, "evidence": {}},
    ]

    rcs._promote_internal_sources(prepared)

    assert downstream.dependencies == []
    assert downstream.external_sources == [
        {"relation": "raw.shared", "source_name": "shared"}]


def test_pii_source_publishes_to_plain_schema_and_rewrites_dependencies():
    source = dd.SpecTable("main", "customer_pii", "customer", "", "", [
        dd.SpecColumn("email", "string", "Email", "string", True, "", "Level 2", "", False,
                      metadata={"Column Level UC Tags": "email"}),
    ])
    item = {
        "relation": {"catalog": "main", "schema": "customer_pii", "table": "customer"},
        "publish_relation": {"catalog": "main", "schema": "customer", "table": "customer"},
        "source_variant": "pii", "retired_relations": [
            {"catalog": "main", "schema": "customer", "table": "customer"}],
        "dependencies": ["customer_pii.parent"], "relation_logic": [],
        "external_sources": [], "materialization": {"mode": "table"},
    }
    code = dd.CodeTable("customer_pii.customer", [], "", [
        dd.CodeColumn("email", "Email", "string", "")])
    evidence = {"kind": "sql", "origins": {"email": "served SQL projection"},
                "nullability": {}, "keys": set(), "physical_relation": "customer_pii.customer"}

    relation, derivation = rcs._derived_relation(
        item, [dd.DimensionSpec([source])], source, code, evidence)
    parent_item = {
        "relation": {"catalog": "main", "schema": "customer_pii", "table": "parent"}}
    parent = dd.SpecTable("main", "customer", "parent", "", "")
    prepared = [{"item": item, "relation": relation},
                {"item": parent_item, "relation": parent}]
    rcs._rewrite_published_dependencies(prepared)

    assert dd.relation_identity(relation) == ("main", "customer", "customer")
    assert relation.dependencies == ["main.customer.parent"]
    assert derivation[0]["classification"] == {"pii": "Level 2", "uc_tags": "email"}


def test_code_authoritative_transform_does_not_inherit_pii_before_d78():
    source = dd.SpecTable("main", "customer_pii", "customer", "", "", [
        dd.SpecColumn("email", "string", "EmailDomain", "string", True, "", "Level 2", "", False,
                      metadata={"Column Level UC Tags": "email"}),
    ])
    item = {"relation": {"catalog": "main", "schema": "customer_pii", "table": "customer"},
            "dependencies": [], "relation_logic": [], "external_sources": []}
    code = dd.CodeTable("customer", [], "", [
        dd.CodeColumn("email", "EmailDomain", "string", "split(email, '@')[1]")])
    evidence = {"kind": "sql", "origins": {"emaildomain": "served SQL projection"},
                "nullability": {}, "keys": set(), "physical_relation": "customer_pii.customer"}

    relation, derivation = rcs._derived_relation(
        item, [dd.DimensionSpec([source])], source, code, evidence)

    assert relation.columns[0].pii == ""
    assert "Column Level UC Tags" not in relation.columns[0].metadata
    assert derivation[0]["pii"] == "review"


def test_code_authoritative_sql_passthrough_replaces_stale_spec_transform():
    source = dd.SpecTable("", "nucleus", "dim_device", "", "", [
        dd.SpecColumn("DeviceId", "string", "DimDeviceKey", "bigint", False, "PK", "FALSE",
                      "xxhash64(Meta_DataProviderKey, DeviceId)", False,
                      dq_rule="F: Not Null\nF: Unique"),
    ])
    code = dd._parse_view_file("""
        CREATE VIEW marketing_and_behaviour.dim_device AS
        SELECT DimDeviceKey FROM nucleus.dim_device
    """)["marketing_and_behaviour.dim_device"]
    item = {
        "relation": {"catalog": "", "schema": "marketing_and_behaviour",
                     "table": "dim_device"},
        "dependencies": ["nucleus.dim_device"], "relation_logic": [],
        "external_sources": [],
    }
    evidence = {
        "kind": "sql", "origins": {"dimdevicekey": "served SQL projection"},
        "nullability": {"dimdevicekey": True}, "keys": set(),
        "physical_relation": "marketing_and_behaviour.dim_device",
    }

    relation, _ = rcs._derived_relation(
        item, [dd.DimensionSpec([source])], source, code, evidence)

    assert relation.columns[0].source_field == "DimDeviceKey"
    assert relation.columns[0].nullable is True
    assert "Not Null" not in relation.columns[0].dq_rule
    assert "Unique" in relation.columns[0].dq_rule
    assert relation.columns[0].transform_text == ""
    assert relation.columns[0].contributors[0].source_field == "DimDeviceKey"
    assert relation.columns[0].contributors[0].transform == ""

    transformed, _ = rcs._derived_relation(
        item, [dd.DimensionSpec([source])], source,
        dd.CodeTable("view", [], "", [dd.CodeColumn("", "DimDeviceKey", "bigint", "lit(1)")]),
        evidence)
    assert transformed.columns[0].transform_text == "lit(1)"


def test_code_authoritative_union_keeps_each_branch_column_lineage():
    code = dd._parse_view_file("""
        CREATE VIEW marketing_and_behaviour.dim_campaign_canvas_tag_bqui AS
        SELECT CampaignTag AS CampaignCanvasTag, 1 AS IsCampaign
        FROM nucleus.dim_campaign_tag
        UNION DISTINCT
        SELECT CanvasTag, 0
        FROM nucleus.dim_canvas_tag
    """)["marketing_and_behaviour.dim_campaign_canvas_tag_bqui"]
    source_column = dd.SpecColumn(
        "CampaignTag", "string", "CampaignCanvasTag", "string", False, "", "FALSE", "",
        False, [dd.SourceContribution("nucleus.dim_campaign_tag", "CampaignTag")])
    source = dd.SpecTable(
        "", "marketing_and_behaviour", "dim_campaign_canvas_tag_bqui", "", "",
        [source_column])
    item = {
        "relation": {"catalog": "", "schema": "marketing_and_behaviour",
                     "table": "dim_campaign_canvas_tag_bqui"},
        "dependencies": [], "relation_logic": [], "external_sources": [],
    }
    evidence = {
        "kind": "sql", "origins": {"campaigncanvastag": "served SQL projection"},
        "nullability": {}, "keys": set(),
        "physical_relation": "marketing_and_behaviour.dim_campaign_canvas_tag_bqui",
    }

    relation, _ = rcs._derived_relation(
        item, [dd.DimensionSpec([source])], source, code, evidence)

    assert [(value.relation, value.source_field) for value in relation.columns[0].contributors] == [
        ("nucleus.dim_campaign_tag", "CampaignTag"),
        ("nucleus.dim_canvas_tag", "CanvasTag"),
    ]
    assert [(value.relation, value.transform) for value in relation.columns[1].contributors] == [
        ("nucleus.dim_campaign_tag", "1"),
        ("nucleus.dim_canvas_tag", "0"),
    ]
    assert {join.join_type for join in code.joins} == {"union"}


def test_code_authoritative_fidelity_accepts_blank_uc_tag_placeholder(tmp_path):
    column = dd.SpecColumn(
        "CampaignTag", "string", "CampaignCanvasTag", "string", False, "", "", "",
        False, [dd.SourceContribution("nucleus.dim_campaign_tag", "CampaignTag")],
        metadata={"Classification Review": "Multi-source output needs review"})
    relation = dd.SpecTable(
        "", "marketing_and_behaviour", "dim_campaign_canvas_tag_bqui", "", "", [column],
        layer="Derived", template_kind="gold")
    path = tmp_path / "dim_campaign_canvas_tag_bqui.xlsx"
    cw.write_canonical_workbook(
        dd.default_layer_template("gold"), str(path), relation,
        dd._mapping_rows_for_relation(relation), context={"code_authoritative": True})
    code = dd.CodeTable(
        "marketing_and_behaviour.dim_campaign_canvas_tag_bqui", [], "",
        [dd.CodeColumn("CampaignTag", "CampaignCanvasTag", "string", "")])
    evidence = {"nullability": {}, "origins": {}}

    assert rcs._verify_fidelity(code, relation, path, evidence)["status"] == "matched"


def test_final_authoring_accepts_current_pii_level_vocabulary():
    rows = [{"Column": "Email", "Source File/Table Name": "customer", "Source Field": "email",
             "Field Description": "Email address", "Transformation Logic": "email",
             "Nullable": "TRUE", "PII": "Level 2", "DQ Validation Rule(s)": ""}]
    node = {"raw_code": "select email as Email from customer"}

    assert not any("PII is not explicit" in issue
                   for issue in fcs._quality_issues(rows, node, {}))


def test_legacy_pii_values_take_kingfishers_levels_in_generated_workbooks():
    assert cw._display_pii("TRUE") == "Level 2"
    assert cw._display_pii("LIMITED") == "Level 1"
    assert cw._display_pii("INDIRECT") == "Level 1"
    assert cw._display_pii("FALSE") == "Non Personal"
    assert cw._display_pii("Level 3") == "Level 3"


def _zip_parts(path):
    with zipfile.ZipFile(path) as archive:
        return {name: archive.read(name) for name in archive.namelist()}


def _zip_part(path, name):
    return _zip_parts(path)[name]


def _xlsx_text(path):
    return "\n".join(part.decode("utf-8", errors="ignore") for part in _zip_parts(path).values())


def _package_xml_text(path):
    return "\n".join(content.decode("utf-8", errors="ignore")
                     for name, content in _zip_parts(path).items()
                     if name.endswith((".xml", ".rels")))


def _relationships(parts):
    return {name: sorted(tuple(sorted(node.attrib.items())) for node in ET.fromstring(content)
                         if node.tag.endswith("Relationship"))
            for name, content in parts.items() if name.endswith(".rels")}


def _mapped_rows(path):
    parts = _zip_parts(path)
    worksheet = cw._worksheet_path(parts, "Source to Cleansed - Attributes")
    root = ET.fromstring(parts[worksheet])
    header, headers = cw._header_cells(root, cw._shared_strings(parts))
    return [row for row in cw._rows(root) if cw._row_number(row) > cw._row_number(header)
            and (cw._row_values(row, cw._shared_strings(parts)).get(headers["source field name"])
                 or cw._row_values(row, cw._shared_strings(parts)).get(headers["cleansed field name"]))]


def _cell(path, sheet, ref):
    import openpyxl
    return openpyxl.load_workbook(path, data_only=False)[sheet][ref].value


def _campaign_fixture(path, comment="", blank_rows=3, sentinel="keep", custom_part=True):
    import openpyxl
    from openpyxl.formatting.rule import CellIsRule
    from openpyxl.worksheet.datavalidation import DataValidation

    wb = openpyxl.Workbook()
    header = wb.active
    header.title = "Source to Cleansed - Header"
    header["A1"] = "Source System Name"
    header["A2"] = "Fivetran"
    lookup = wb.create_sheet("Lookup")
    lookup["A1"] = "keep me"
    notes = wb.create_sheet("Notes")
    notes["A1"] = "formula"
    notes["B1"] = "=1+1"
    attrs = wb.create_sheet("Source to Cleansed - Attributes")
    attrs.append([])
    attrs.append([])
    attrs.append(dd._CAMPAIGN_ATTR_HEADER)
    attrs.append([1, "Campaign", "created_at", "Created", "", "datetime", "", "", "", "TRUE", "FALSE",
                  "", 1, "CreatedDateTime", "datetime", "", "", "TRUE", "FALSE", "", "", "", comment])
    attrs["A4"].number_format = "0"
    attrs["N4"].number_format = "@"
    for row in range(5, 5 + blank_rows):
        attrs.cell(row=row, column=1).number_format = "@"
    if blank_rows:
        attrs["A5"].number_format = "0"
        attrs["N5"].number_format = "@"
    validation = DataValidation(type="list", formula1='"TRUE,FALSE"')
    attrs.add_data_validation(validation)
    validation.add(f"R4:R{attrs.max_row}")
    attrs.conditional_formatting.add(f"A4:A{attrs.max_row}", CellIsRule(operator="greaterThan", formula=["0"]))
    attrs.auto_filter.ref = f"A3:W{attrs.max_row}"
    wb.save(path)
    if custom_part:
        with zipfile.ZipFile(path, "a") as archive:
            archive.writestr("customXml/item1.xml", f"<sentinel>{sentinel}</sentinel>".encode())
            archive.writestr("customXml/_rels/item1.xml.rels", b"<Relationships><Relationship Id=\"rId1\" Type=\"sentinel\" Target=\"target.xml\"/></Relationships>")
    return path


def _legacy_campaign_fixture(path, comment="", blank_rows=3, sentinel="keep"):
    import openpyxl

    _campaign_fixture(path, comment, blank_rows, sentinel)
    workbook = openpyxl.load_workbook(path)
    attributes = workbook["Source to Cleansed - Attributes"]
    for cell in attributes[3]:
        if cell.value in {"Source PII (TRUE/FALSE/ LIMITED)", "Cleansed PII (TRUE/FALSE/ LIMITED)"}:
            cell.value = cell.value.replace("LIMITED", "INDIRECT")
    workbook.save(path)
    with zipfile.ZipFile(path, "a") as archive:
        archive.writestr("customXml/item1.xml", f"<sentinel>{sentinel}</sentinel>".encode())
        archive.writestr("customXml/_rels/item1.xml.rels", b"<Relationships><Relationship Id=\"rId1\" Type=\"sentinel\" Target=\"target.xml\"/></Relationships>")
    return path


def _campaign_footer_fixture(path, auto_filter=True):
    source = _campaign_fixture(path, blank_rows=2)
    workbook = __import__("openpyxl").load_workbook(source)
    attributes = workbook["Source to Cleansed - Attributes"]
    if not auto_filter:
        attributes.auto_filter.ref = None
    attributes["A8"] = "Owner footer"
    attributes["A8"].number_format = "@"
    workbook.save(source)
    return source


def _add_extension_validation(path, *sqrefs, uri="{test}"):
    parts = _zip_parts(path)
    worksheet = "xl/worksheets/sheet4.xml"
    validations = "".join(f"<dataValidation sqref=\"{sqref}\"/>" for sqref in sqrefs)
    extension = (f"<extLst><ext uri=\"{uri}\"><dataValidations "
                 "xmlns=\"http://schemas.microsoft.com/office/spreadsheetml/2009/9/main\">"
                 f"{validations}</dataValidations></ext></extLst>").encode()
    parts[worksheet] = parts[worksheet].replace(b"</worksheet>", extension + b"</worksheet>")
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in parts.items():
            archive.writestr(name, content)


def _add_hyperlink_relationships(path):
    parts = _zip_parts(path)
    worksheet = cw._worksheet_path(parts, "Source to Cleansed - Header")
    relationship = "xl/worksheets/_rels/" + Path(worksheet).name + ".rels"
    sheet = ET.fromstring(parts[worksheet])
    hyperlinks = ET.SubElement(sheet, cw._tag("hyperlinks"))
    ET.SubElement(hyperlinks, cw._tag("hyperlink"), {
        "ref": "A1", f"{{{cw._DOC_REL}}}id": "rIdCustomer", "display": "Customer portal"})
    ET.SubElement(hyperlinks, cw._tag("hyperlink"), {
        "ref": "B1", f"{{{cw._DOC_REL}}}id": "rIdSafe", "display": "Documentation"})
    rels = ET.fromstring(parts[relationship]) if relationship in parts else ET.Element(
        f"{{{cw._PKG_REL}}}Relationships")
    ET.SubElement(rels, f"{{{cw._PKG_REL}}}Relationship", {
        "Id": "rIdCustomer", "Type": "http://schemas.openxmlformats.org/officeDocument/2006/relationships/hyperlink",
        "Target": "https://customer.example/Fivetran", "TargetMode": "External"})
    ET.SubElement(rels, f"{{{cw._PKG_REL}}}Relationship", {
        "Id": "rIdSafe", "Type": "http://schemas.openxmlformats.org/officeDocument/2006/relationships/hyperlink",
        "Target": "https://docs.example/safe", "TargetMode": "External"})
    parts[worksheet] = ET.tostring(sheet, encoding="utf-8", xml_declaration=True)
    parts[relationship] = ET.tostring(rels, encoding="utf-8", xml_declaration=True)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in parts.items():
            archive.writestr(name, content)
    return worksheet, relationship


def _campaign_row(source, column, data_type="string"):
    return {"Source Field": source, "Column": column, "Data Type": data_type, "Nullable": "TRUE",
            "Key": "", "PII": "FALSE", "Transformation Logic": "", "Review Note": ""}


def _campaign_datetime_source(tmp_path):
    template = _campaign_fixture(tmp_path / "template.xlsx", blank_rows=2)
    source = tmp_path / "source.xlsx"
    cw.write_campaign_workbook(str(template), str(source), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"),
    ])
    return template, source


def _xml_cell(root, reference):
    return next(cell for cell in root.findall("main:sheetData/main:row/main:c", cw._NS)
                if cell.get("r") == reference)


def _ordered_campaign_fixture(path):
    template = _campaign_fixture(path.parent / "order-template.xlsx", blank_rows=5)
    cw.write_campaign_workbook(str(template), str(path), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"),
        _campaign_row("alpha", "Alpha"),
        _campaign_row("beta", "Beta"),
    ])
    workbook = __import__("openpyxl").load_workbook(path)
    attributes = workbook["Source to Cleansed - Attributes"]
    attributes["A4"], attributes["M4"] = 7, "=A4"
    attributes["A5"], attributes["M5"] = "008", 80
    attributes["A6"], attributes["M6"] = "=ROW()", "009"
    attributes["C5"] = "--"
    attributes["D4"], attributes["E4"], attributes["F4"] = '=CONCAT("current"," description")', 1.5, "DateTime"
    attributes["J4"], attributes["K4"], attributes["V5"] = True, "FALSE", "F: Not Null"
    attributes["T4"], attributes["T6"] = "spec_transform", "--"
    attributes["C6"], attributes["N6"] = None, "Beta  "
    workbook.save(path)
    return path


def _mapping_xml_state(path):
    parts = _zip_parts(path)
    worksheet = cw._worksheet_path(parts, "Source to Cleansed - Attributes")
    root = ET.fromstring(parts[worksheet])
    shared = cw._shared_strings(parts)
    header, headers = cw._header_cells(root, shared)
    state = []
    for row in cw._rows(root):
        if cw._row_number(row) <= cw._row_number(header):
            continue
        target = cw._find_cell(row, headers["cleansed field name"])
        name = cw._cell_text(target, shared) if target is not None else ""
        if name:
            cells = tuple(ET.tostring(cw._find_cell(row, column))
                          if cw._find_cell(row, column) is not None else None
                          for column in range(1, headers["comments"]))
            state.append((cw._row_number(row), name, cells))
    return state


def _mapping_order_state(path):
    return [(name, cells[0], cells[12]) for _, name, cells in _mapping_xml_state(path)]


def test_skill_bundle_runs_detector_help_without_repo_pythonpath(tmp_path):
    subprocess.run(["bash", "skill/build.sh"], check=True)
    bundle = tmp_path / "bundle"
    shutil.copytree("skill", bundle / "skill")
    environment = {key: value for key, value in os.environ.items()
                   if key not in {"PYTHONPATH", "PYTHONHOME"}}

    result = subprocess.run([sys.executable, "scripts/drift_detector.py", "--help"],
                            cwd=bundle / "skill", env=environment, text=True,
                            capture_output=True)

    assert result.returncode == 0, result.stderr
    assert "usage:" in result.stdout


def test_dependency_preflight_runs_before_argparse_help(monkeypatch, capsys):
    monkeypatch.setattr(dd, "_missing_deps", lambda: ["openpyxl", "sqlglot"])

    assert dd.main(["--help"]) == 0
    assert capsys.readouterr().out == "missing Python deps - run:  pip install openpyxl sqlglot  then re-run\n"


def test_skill_installer_imports_each_file_as_raw_with_selected_profile(tmp_path):
    subprocess.run(["bash", "skill/build.sh"], check=True)
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_databricks = fake_bin / "databricks"
    fake_databricks.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$*" >> "$DATABRICKS_LOG"\n')
    fake_databricks.chmod(0o755)
    log = tmp_path / "databricks.log"
    environment = {**os.environ, "PATH": f"{fake_bin}:{os.environ['PATH']}", "DATABRICKS_LOG": str(log)}

    result = subprocess.run(["bash", "skill/install.sh", "--profile", "campaign-demo", "user@example.com"],
                            env=environment, text=True, capture_output=True)

    assert result.returncode == 0, result.stderr
    commands = log.read_text().splitlines()
    imports = [command for command in commands if command.startswith("workspace import ")]
    assert imports
    assert all("--format RAW" in command and "--profile campaign-demo" in command for command in imports)
    assert not any("import-dir" in command for command in commands)


def test_skill_package_contains_only_runtime_files(tmp_path):
    output = tmp_path / "spec-drift-detector-skill.zip"

    result = subprocess.run(["bash", "skill/package.sh", str(output)], text=True, capture_output=True)

    assert result.returncode == 0, result.stderr
    with zipfile.ZipFile(output) as archive:
        names = set(archive.namelist())
    assert "spec-drift-detector/SKILL.md" in names
    assert "spec-drift-detector/scripts/drift_detector.py" in names
    assert "spec-drift-detector/scripts/finalize_code_specs.py" in names
    assert "spec-drift-detector/scripts/regenerate_code_specs.py" in names
    template_name = "spec-drift-detector/resources/current_campaign_template.xlsx"
    assert template_name in names
    assert {f"spec-drift-detector/resources/{kind}_template.xlsx"
            for kind in ("bronze", "silver", "gold", "lite_gold")} <= names
    assert "spec-drift-detector/resources/nucleus_mapping_reference_data.xlsx" in names
    template = tmp_path / "current_campaign_template.xlsx"
    with zipfile.ZipFile(output) as archive:
        template.write_bytes(archive.read(template_name))
    assert cw.is_campaign_workbook(str(template))
    assert not any(marker in _package_xml_text(template).casefold()
                   for marker in build_canonical_template.CUSTOMER_MARKERS)
    assert not any(part in name for name in names for part in (
        ".superpowers", "docs/plans", "docs/specs", "__pycache__", ".pytest_cache",
        ".ruff_cache", "reports/", "slopo-report", ".drift_cache", "pending.json"))


def test_packaged_template_is_current_and_contains_no_source_mapping_values():
    template = Path(__file__).parent / "resources/current_campaign_template.xlsx"
    assert cw.is_campaign_workbook(str(template))
    all_text = _xlsx_text(template)
    assert "Fivetran.braze" not in all_text
    assert "/Users/" not in all_text and "/Workspace/" not in all_text
    assert "APP_13973" not in all_text
    workbook = __import__("openpyxl").load_workbook(template, data_only=False)
    lists = workbook["Lists of values"]
    assert not any(lists.cell(row, column).value not in (None, "")
                   for row in range(1, lists.max_row + 1)
                   for column in range(5, lists.max_column + 1))
    workbook.close()


def test_packaged_template_scrubs_customer_text_from_every_xml_part():
    text = _package_xml_text(Path(__file__).parent / "resources/current_campaign_template.xlsx").casefold()
    assert not any(marker in text for marker in build_canonical_template.CUSTOMER_MARKERS)


def test_template_builder_preserves_package_parts_and_clears_mapping_rows(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx", custom_part=True)
    output = tmp_path / "template.xlsx"

    build_canonical_template.sanitize_campaign_template(str(source), str(output))

    assert _zip_part(output, "customXml/item1.xml") == _zip_part(source, "customXml/item1.xml")
    assert _mapped_rows(output) == []


def test_template_builder_retains_one_styled_mapping_row_and_formula_structure(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx", blank_rows=4)
    workbook = __import__("openpyxl").load_workbook(source)
    header = workbook["Source to Cleansed - Header"]
    attributes = workbook["Source to Cleansed - Attributes"]
    header["A2"] = '=CONCAT("customer", " source")'
    attributes["M4"] = "=A4"
    workbook.save(source)
    with zipfile.ZipFile(source, "a") as archive:
        archive.writestr("customXml/item1.xml", b"<sentinel>keep</sentinel>")
        archive.writestr("customXml/_rels/item1.xml.rels",
                         b"<Relationships><Relationship Id=\"rId1\" Type=\"sentinel\" Target=\"target.xml\"/></Relationships>")
    _add_extension_validation(source, "S4:S8")
    output = tmp_path / "template.xlsx"

    build_canonical_template.sanitize_campaign_template(str(source), str(output))

    before, after = _zip_parts(source), _zip_parts(output)
    attr_path = cw._worksheet_path(before, "Source to Cleansed - Attributes")
    header_path = cw._worksheet_path(before, "Source to Cleansed - Header")
    attr_before, attr_after = ET.fromstring(before[attr_path]), ET.fromstring(after[attr_path])
    header_before, header_after = ET.fromstring(before[header_path]), ET.fromstring(after[header_path])
    assert len(cw._template_rows(attr_after, *cw._header_cells(attr_after, cw._shared_strings(after)),
                                 cw._shared_strings(after))) == 1
    assert _xml_cell(attr_after, "M4").find("main:f", cw._NS).text == "A4"
    assert _xml_cell(header_after, "A2").find("main:f", cw._NS).text == 'CONCAT("customer", " source")'
    assert _xml_cell(attr_after, "A4").get("s") == _xml_cell(attr_before, "A4").get("s")
    assert attr_after.find("main:dimension", cw._NS).get("ref").endswith("4")
    assert attr_before.find("main:dataValidations", cw._NS) is not None
    assert attr_after.find("main:dataValidations/main:dataValidation", cw._NS).get("sqref") == "R4:R4"
    assert [node.get("sqref") for node in attr_after.iter()
            if node.tag.endswith("dataValidation")] == ["R4:R4", "S4:S4"]
    assert header_before.find("main:sheetData", cw._NS) is not None
    assert _zip_part(output, "customXml/item1.xml") == _zip_part(source, "customXml/item1.xml")
    assert _zip_part(output, "customXml/_rels/item1.xml.rels") == _zip_part(source, "customXml/_rels/item1.xml.rels")
    assert _relationships(before) == _relationships(after)


def test_template_builder_removes_customer_hyperlinks_without_corrupting_safe_relationships(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx")
    worksheet, relationship = _add_hyperlink_relationships(source)
    output = tmp_path / "template.xlsx"

    build_canonical_template.sanitize_campaign_template(str(source), str(output))

    before, after = _zip_parts(source), _zip_parts(output)
    safe = re.search(rb"<(?:[A-Za-z_][\w.-]*:)?Relationship\b[^>]*\bId=\"rIdSafe\"[^>]*/>",
                     before[relationship]).group()
    assert b'Target=""' not in after[relationship]
    assert b'rIdCustomer' not in after[relationship]
    assert safe in after[relationship]
    assert b'rIdCustomer' not in after[worksheet]
    assert b'rIdSafe' in after[worksheet]
    assert __import__("openpyxl").load_workbook(output).sheetnames


def test_template_builder_rejects_customer_non_hyperlink_relationship(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx")
    _, relationship = _add_hyperlink_relationships(source)
    parts = _zip_parts(source)
    rels = ET.fromstring(parts[relationship])
    ET.SubElement(rels, f"{{{cw._PKG_REL}}}Relationship", {
        "Id": "rIdBad", "Type": "http://schemas.openxmlformats.org/officeDocument/2006/relationships/printerSettings",
        "Target": "../printerSettings/Fivetran.bin"})
    parts[relationship] = ET.tostring(rels, encoding="utf-8", xml_declaration=True)
    with zipfile.ZipFile(source, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in parts.items():
            archive.writestr(name, content)

    with pytest.raises(ValueError, match="customer-bearing non-hyperlink relationship"):
        build_canonical_template.sanitize_campaign_template(str(source), str(tmp_path / "template.xlsx"))


def _template():
    return Path(__file__).parent / "resources/current_campaign_template.xlsx"


def test_default_mapping_template_resolves_repo_and_installed_skill_layout(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()
    repo_script = repo / "drift_detector.py"
    repo_script.touch()
    repo_template = repo / "resources" / "current_campaign_template.xlsx"
    repo_template.parent.mkdir()
    repo_template.touch()
    monkeypatch.setattr(dd, "__file__", str(repo_script))
    assert dd.default_mapping_template() == str(repo_template)

    installed = tmp_path / "installed" / "scripts"
    installed.mkdir(parents=True)
    installed_script = installed / "drift_detector.py"
    installed_script.touch()
    installed_template = installed.parent / "resources" / "current_campaign_template.xlsx"
    installed_template.parent.mkdir()
    installed_template.touch()
    monkeypatch.setattr(dd, "__file__", str(installed_script))
    assert dd.default_mapping_template() == str(installed_template)


def _contributor(relation, source_field, transform="", filter=""):
    return dd.SourceContribution(relation, source_field, transform, filter)


def _column(name, contributors):
    return dd.SpecColumn("", "", name, "string", True, "", "FALSE", "", False, contributors)


def _relation(catalog, schema, table, columns, provenance=()):
    return dd.SpecTable(catalog, schema, table, "Fivetran", "", columns, provenance=list(provenance))


def _review_rows(relation):
    return [{"Source File/Table Name": contributor.relation, "Source Field": contributor.source_field,
             "Column": column.bronze_field, "Data Type": column.bronze_type,
             "Nullable": "TRUE", "Key": column.cdc_role, "PII": column.pii,
             "Transformation Logic": contributor.transform, "Review Note": ""}
            for column in relation.columns for contributor in column.contributors]


@pytest.mark.filterwarnings("ignore:Data Validation extension is not supported and will be removed:UserWarning")
def test_canonical_writer_publishes_declared_identity_and_all_contributors(tmp_path):
    relation = _relation(
        catalog="main", schema="marketing_and_behaviour", table="dim_campaign",
        columns=[_column("CampaignKey", contributors=[
            _contributor("nucleus.Dim_Campaign", "CampaignKey"),
            _contributor("nucleus.Dim_Canvas", "CanvasKey"),
        ])],
    )
    output = tmp_path / "dim_campaign.xlsx"

    record = cw.write_canonical_workbook(str(_template()), str(output), relation, _review_rows(relation))

    parsed = dd.parse_mapping_document(str(output))
    assert dd.relation_identity(parsed.layers[0]) == (
        "main", "marketing_and_behaviour", "dim_campaign")
    assert [(item.relation, item.source_field) for item in parsed.layers[0].columns[0].contributors] == [
        ("nucleus.Dim_Campaign", "CampaignKey"), ("nucleus.Dim_Canvas", "CanvasKey")]
    assert record["mapping_rows"] == 2
    assert record["review_count"] == 0
    assert record["provenance"] == []


@pytest.mark.filterwarnings("ignore:Data Validation extension is not supported and will be removed:UserWarning")
def test_latest_template_writer_populates_complete_spec_fields(tmp_path):
    output = tmp_path / "campaign.xlsx"
    cw.write_campaign_workbook(
        str(_template()), str(output), "Campaign", "Fivetran", [{
            "Order": 1,
            "Source File/Table Name": "braze.campaign",
            "Source Field": "id",
            "Field Description": "Unique campaign identifier.",
            "Example Values": "abc-123",
            "Source Data Type": "string",
            "Source Length": "255",
            "Source Precision": "",
            "Source Nullable": "FALSE",
            "Source PII": "FALSE",
            "Version": "1",
            "Column": "CampaignId",
            "Data Type": "string",
            "Cleansed Length": "255",
            "Cleansed Precision": "",
            "Nullable": "FALSE",
            "PII": "FALSE",
            "Transformation Logic": "cast(id as string)",
            "Default Value": "",
            "DQ Validation Rule(s)": "F: Not Null",
            "Comments": "Matched to the final dbt model.",
        }], catalog="main", schema="braze",
        header_values={
            "Target Table Description": "Cleansed campaign reference data.",
            "data asset": "Campaign",
            "lite table": "FALSE",
            "design comments": "Coding-agent reviewed.",
        },
        version_entry={
            "Version #": "1.0", "By": "Coding agent", "Date": "2026-10-13",
            "Description": "Migrated to the latest template.",
        },
        header_rows=[
            {"source system name": "Nucleus", "source {schema name}": "nucleus",
             "source table name": "Dim_Campaign", "data asset": "Campaign",
             "cleansed database schema name": "marketing", "cleansed table name": "dim_campaign",
             "design comments": "Coding-agent reviewed."},
            {"source system name": "Nucleus", "source {schema name}": "nucleus",
             "source table name": "dim_canvas", "data asset": "Campaign",
             "cleansed database schema name": "marketing", "cleansed table name": "dim_campaign"},
        ],
    )

    assert _cell(output, "Version", "A2") == "1.0"
    assert _cell(output, "Version", "D2") == "Migrated to the latest template."
    assert _cell(output, "Source to Cleansed - Header", "B4") == "Cleansed campaign reference data."
    assert _cell(output, "Source to Cleansed - Header", "R9") == "Campaign"
    assert _cell(output, "Source to Cleansed - Header", "W9") == "Coding-agent reviewed."
    assert _cell(output, "Source to Cleansed - Header", "D9") == "Dim_Campaign"
    assert _cell(output, "Source to Cleansed - Header", "D10") == "dim_canvas"
    assert _cell(output, "Source to Cleansed - Attributes", "D4") == "Unique campaign identifier."
    assert _cell(output, "Source to Cleansed - Attributes", "E4") == "abc-123"
    assert _cell(output, "Source to Cleansed - Attributes", "G4") == "255"
    assert _cell(output, "Source to Cleansed - Attributes", "U4") in (None, "")
    assert _cell(output, "Source to Cleansed - Attributes", "W4") == "Matched to the final dbt model."
    parsed = dd.parse_mapping_document(str(output)).layers[0]
    assert parsed.data_asset == "Campaign"
    assert parsed.columns[0].metadata["Field Description"] == "Unique campaign identifier."
    assert parsed.columns[0].metadata["Example Values"] == "abc-123"


def test_combined_transition_workbook_round_trips_every_relation(tmp_path):
    presented = tmp_path / "presented.xlsx"
    view = tmp_path / "view.xlsx"
    output = tmp_path / "combined.xlsx"
    cw.write_campaign_workbook(
        str(_template()), str(presented), "Dim_Campaign", "Nucleus", [{
            "Order": 1, "Source File/Table Name": "Campaign", "Source Field": "CampaignId",
            "Column": "DimCampaignKey", "Data Type": "bigint", "Nullable": "FALSE",
            "PII": "FALSE", "Transformation Logic": "xxhash64(CampaignId)",
        }], schema="nucleus", header_values={"data asset": "Campaign", "lite table": "FALSE"},
        header_rows=[{"source system name": "Nucleus", "source table name": "Campaign",
                      "data asset": "Campaign", "cleansed database schema name": "nucleus",
                      "cleansed table name": "Dim_Campaign"}],
    )
    cw.write_campaign_workbook(
        str(_template()), str(view), "dim_campaign", "Nucleus", [{
            "Order": 1, "Source File/Table Name": "nucleus.Dim_Campaign",
            "Source Field": "DimCampaignKey", "Column": "DimCampaignKey", "Data Type": "bigint",
            "Nullable": "FALSE", "PII": "FALSE", "Transformation Logic": "DimCampaignKey",
        }], schema="marketing_and_behaviour",
        header_values={"data asset": "Campaign", "lite table": "FALSE"},
        header_rows=[{"source system name": "Nucleus", "source {schema name}": "nucleus",
                      "source table name": "Dim_Campaign", "data asset": "Campaign",
                      "cleansed database schema name": "marketing_and_behaviour",
                      "cleansed table name": "dim_campaign"}],
    )

    cw.combine_transition_workbooks(
        [(str(presented), "Cleansed", "Presented"), (str(view), "Presented", "View")],
        str(output),
        version_entries=[{"Version #": "1", "Description": "Original"},
                         {"Version #": "2", "Description": "Migrated"}],
        query_values={"Nullable": ["False", "True"], "PII": ["LIMITED", "False", "True"]},
    )

    book = __import__("openpyxl").load_workbook(output, data_only=False)
    assert book.sheetnames == [
        "Version", "Cleansed-Presented - Header",
        "Cleansed-Presented - Attributes", "Presented-View - Header",
        "Presented-View - Attributes", "Query", "Lists of values",
    ]
    assert book["Version"]["A3"].value == "2"
    assert [book["Query"].cell(row, 2).value for row in range(2, 4)] == ["False", "True"]
    book.close()
    document = dd.parse_mapping_document(str(output))
    assert [(item.layer, item.schema, item.table) for item in document.layers] == [
        ("Presented", "nucleus", "Dim_Campaign"),
        ("View", "marketing_and_behaviour", "dim_campaign"),
    ]


def test_final_spec_header_context_preserves_source_variants_and_banners(tmp_path):
    source = tmp_path / "source.xlsx"
    shutil.copy2(_template(), source)
    book = __import__("openpyxl").load_workbook(source)
    header = book["Source to Cleansed - Header"]
    header["F8"], header["G8"] = "Retail\n(TRUE/FALSE)", "Trade\n(TRUE/FALSE)"
    for row, retail, trade in ((9, True, False), (10, False, True)):
        header.cell(row, 1).value = "Connector"
        header.cell(row, 2).value = "APP_1" if row == 10 else "=Query!N3"
        header.cell(row, 4).value = "Campaign"
        header.cell(row, 5).value = "table"
        header.cell(row, 6).value = retail
        header.cell(row, 7).value = trade
    book.save(source)
    context = fcs._header_context(source)
    job = {
        "header_rows": [{"source system name": "Connector", "source table name": "Campaign",
                         "design comments": "Reviewed."}],
        "contract": {"customProperties": [{"property": "x-relation-logic", "value": [{
            "source_table": "Campaign", "join_type": "projection",
        }]}]},
    }

    fcs._enrich_header_rows(job, context, 0)

    assert context["banner_labels"] == ["Retail\n(TRUE/FALSE)", "Trade\n(TRUE/FALSE)"]
    assert len(job["header_rows"]) == 2
    assert job["header_rows"][0]["source system iserver code"] == "APP_1"
    assert job["header_rows"][0]["Retail\n(TRUE/FALSE)"] == "TRUE"
    assert job["header_rows"][1]["Trade\n(TRUE/FALSE)"] == "TRUE"
    assert job["header_rows"][1]["design comments"] == ""


def _final_spec_test_case(tmp_path):
    original = dd.SpecColumn("id", "string", "CampaignId", "string", False, "PK", "FALSE", "",
                             False)
    relation = dd.SpecTable("", "braze", "Campaign", "Fivetran", "", [original])
    source = tmp_path / "source.xlsx"
    original_id = fcs._original_id(source, relation, original)
    node = {"columns": {"CampaignId": {"name": "CampaignId", "data_type": "string"}}}
    row = {"Column": "CampaignId", "Data Type": "string", "Original IDs": [original_id],
           "Source File/Table Name": "Campaign", "Decision Status": "requires-agent",
           "Decision Rationale": "", "Field Description": "Campaign identifier.",
           "Transformation Logic": "Direct mapping from id.", "Nullable": "FALSE", "PII": "FALSE"}
    return [(source, relation)], node, row


def test_final_spec_renderer_refuses_unreviewed_semantic_rows(tmp_path):
    originals, node, row = _final_spec_test_case(tmp_path)
    with pytest.raises(ValueError, match="agent decision"):
        fcs._authored_rows({"rows": [row], "original_dispositions": []},
                           originals, node, "braze.Campaign")

    row["Decision Status"] = "agent-authored"
    row["Decision Rationale"] = "Name and type match the final SQL."
    assert fcs._authored_rows({"rows": [row], "original_dispositions": []},
                              originals, node, "braze.Campaign") == [row]


def test_final_spec_renderer_rejects_semantic_quality_regression(tmp_path):
    originals, node, row = _final_spec_test_case(tmp_path)
    node["raw_code"] = "select cast(id as string) as CampaignId from Campaign"
    row.update({"Source Field": "id", "Decision Status": "agent-authored",
                "Decision Rationale": "Reviewed against SQL.",
                "Field Description": "cast(id as string)", "Transformation Logic": "id", "PII": ""})

    with pytest.raises(ValueError, match="code expression used as description"):
        fcs._authored_rows({"rows": [row], "original_dispositions": []},
                           originals, node, "braze.Campaign")


def test_target_schema_review_placeholder_parses_as_unresolved(tmp_path):
    output = tmp_path / "schema-review.xlsx"
    cw.write_campaign_workbook(str(_template()), str(output), "Campaign", "Fivetran", [{
        "Source File/Table Name": "Campaign", "Source Field": "id", "Column": "CampaignId",
        "Data Type": "string", "Nullable": "FALSE", "PII": "FALSE",
        "Transformation Logic": "CAST(id AS STRING)",
    }], catalog="", schema=dd.TARGET_SCHEMA_REVIEW_PLACEHOLDER,
       header_values={"lite table": "FALSE"})

    relation = dd.parse_mapping_document(str(output)).layers[0]

    assert relation.schema == ""
    assert any("missing target schema" in warning for warning in relation.warnings)


def test_final_spec_sources_deduplicate_equal_documents(tmp_path):
    first = _campaign_fixture(tmp_path / "campaign.xlsx")
    duplicate = tmp_path / "campaign (1).xlsx"
    shutil.copy2(first, duplicate)
    parsed = {path: dd.parse_mapping_document(str(path)) for path in (first, duplicate)}

    canonical, duplicates = fcs._dedupe_sources([duplicate, first], parsed)

    assert canonical == [first]
    assert duplicates == {str(first): [str(duplicate)]}


def test_relation_warning_is_emitted_once_across_mapping_rows():
    warning = "HUMAN REVIEW REQUIRED: missing target schema for Cleansed relation event"
    relation = _relation("", "", "event", [
        _column(f"Field{index}", [_contributor("event", f"source_{index}")])
        for index in range(45)
    ])
    relation.warnings = [warning]

    rows = dd._mapping_rows_for_relation(relation)

    assert len(rows) == 45
    assert [row["Review Note"] for row in rows].count(warning) == 1
    assert sum(bool(row["Review Note"]) for row in rows) == 1


def test_canonical_writer_record_counts_review_rows_and_serialises_provenance(tmp_path):
    provenance = [dd.CellProvenance("Derived View", 12, "C")]
    relation = _relation("main", "marketing_and_behaviour", "dim_campaign", [
        _column("CampaignKey", [_contributor("nucleus.Dim_Campaign", "CampaignKey")]),
    ], provenance)
    rows = _review_rows(relation)
    rows[0]["Review Note"] = '{"kind":"REVIEW"}'

    record = cw.write_canonical_workbook(str(_template()), str(tmp_path / "dim_campaign.xlsx"), relation, rows)

    assert record["review_count"] == 1
    assert record["provenance"] == [{"sheet": "Derived View", "row": 12, "column": "C"}]


def test_canonical_writer_upgrades_legacy_and_preserves_template_parts(tmp_path):
    legacy = _legacy_campaign_fixture(tmp_path / "legacy.xlsx", sentinel="legacy-template")
    relation = _relation("main", "marketing_and_behaviour", "dim_campaign", [
        _column("CampaignKey", [_contributor("nucleus.Dim_Campaign", "CampaignKey")]),
    ])
    output = tmp_path / "dim_campaign.xlsx"

    cw.write_canonical_workbook(str(legacy), str(output), relation, _review_rows(relation))

    assert cw.is_campaign_workbook(str(output))
    assert not cw.is_legacy_campaign_workbook(str(output))
    assert _zip_part(output, "customXml/item1.xml") == _zip_part(legacy, "customXml/item1.xml")


def test_campaign_writer_preserves_package_and_appends_proposal(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx", comment="owner note")
    before = _zip_parts(source)
    out = tmp_path / "proposed.xlsx"
    cw.write_campaign_workbook(str(source), str(out), "Campaign", "Fivetran", [{
        "Source Field": "created_at", "Column": "CreatedDateTime",
        "Data Type": "timestamp", "Nullable": "TRUE", "Key": "", "PII": "FALSE",
        "Transformation Logic": "", "Change": "RETYPE",
        "Review Note": "PROPOSAL: RETYPE datetime to timestamp",
    }])
    after = _zip_parts(out)
    changed = {name for name in before if before[name] != after[name]}
    assert changed == {"xl/worksheets/sheet4.xml"}
    assert _cell(out, "Source to Cleansed - Attributes", "W4") == (
        "owner note\nPROPOSAL: RETYPE datetime to timestamp")
    assert _cell(out, "Source to Cleansed - Attributes", "F4") == "datetime"
    wb = __import__("openpyxl").load_workbook(out, data_only=False)
    assert wb.sheetnames == ["Source to Cleansed - Header", "Lookup", "Notes", "Source to Cleansed - Attributes"]
    assert wb["Notes"]["B1"].value == "=1+1"
    assert len(wb["Source to Cleansed - Attributes"].data_validations.dataValidation) == 1
    assert after["customXml/item1.xml"] == before["customXml/item1.xml"]
    assert after["customXml/_rels/item1.xml.rels"] == before["customXml/_rels/item1.xml.rels"]


def test_campaign_proposal_replaces_path_like_source_table_identities(tmp_path):
    source = _campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.campaign_conversion_event.xlsx")
    workbook = __import__("openpyxl").load_workbook(source)
    workbook["Source to Cleansed - Attributes"]["B4"] = "/Users/eoin/specs/campaign_conversion_event.xlsx"
    workbook.save(source)
    out = tmp_path / "proposed.xlsx"
    reviewed = dd._campaign_review_rows([
        {"Source Field": "created_at", "Column": "CreatedDateTime", "Data Type": "timestamp",
         "Nullable": "TRUE", "Key": "", "PII": "FALSE", "Transformation Logic": "", "Change": "RETYPE"},
        {"Source Field": "", "Column": "NewEventField", "Data Type": "string", "Nullable": "TRUE",
         "Key": "", "PII": "FALSE", "Transformation Logic": "", "Change": "ADD",
         "Source File/Table Name": "specs/new_event.xlsx"},
        {"Source Field": "", "Column": "FallbackEventField", "Data Type": "string", "Nullable": "TRUE",
         "Key": "", "PII": "FALSE", "Transformation Logic": "", "Change": "ADD"},
        {"Source Field": "", "Column": "DottedEventField", "Data Type": "string", "Nullable": "TRUE",
         "Key": "", "PII": "FALSE", "Transformation Logic": "", "Change": "ADD",
         "Source File/Table Name": "raw.campaign_conversion_event"},
    ], str(source))

    cw.write_campaign_workbook(str(source), str(out), "raw.campaign_conversion_event", "Fivetran", reviewed)

    attrs = __import__("openpyxl").load_workbook(out)["Source to Cleansed - Attributes"]
    source_tables = {attrs.cell(row, 14).value: attrs.cell(row, 2).value
                     for row in range(4, attrs.max_row + 1) if attrs.cell(row, 14).value}
    assert source_tables == {"CreatedDateTime": "raw.campaign_conversion_event"}
    assert _comments_for(out, "CreatedDateTime") == (
        'PROPOSAL: {"kind":"RETYPE","column":"CreatedDateTime","current":"datetime",'
        '"proposed":"timestamp"}')
    assert len(_note_only_comments(out)) == 3


def test_campaign_writer_preserves_matched_formulas_and_comments(tmp_path):
    source = _campaign_fixture(tmp_path / "SMS_Event.xlsx", comment="--")
    workbook = __import__("openpyxl").load_workbook(source)
    attrs = workbook["Source to Cleansed - Attributes"]
    attrs["B4"] = "=A4"
    attrs["M4"] = "=A4"
    attrs["R4"] = "=J4"
    attrs["S4"] = "=K4"
    workbook.save(source)
    out = tmp_path / "SMS_Event.proposed.xlsx"

    cw.write_campaign_workbook(str(source), str(out), "SMS_Event", "Fivetran", [{
        "Source Field": "created_at", "Column": "CreatedDateTime", "Data Type": "timestamp",
        "Nullable": "TRUE", "Key": "", "PII": "FALSE", "Transformation Logic": "", "Change": "RETYPE",
        "Review Note": "PROPOSAL: RETYPE",
    }])

    assert [_cell(out, "Source to Cleansed - Attributes", ref) for ref in ("B4", "M4", "R4", "S4")] == [
        "=A4", "=A4", "=J4", "=K4"]
    assert _cell(out, "Source to Cleansed - Attributes", "O4") == "timestamp"
    assert _comments_for(out, "CreatedDateTime") == "--\nPROPOSAL: RETYPE"


def test_campaign_writer_preserves_formula_comment_without_review_note(tmp_path):
    source = _campaign_fixture(tmp_path / "SMS_Event.xlsx")
    workbook = __import__("openpyxl").load_workbook(source)
    workbook["Source to Cleansed - Attributes"]["W4"] = "=A4"
    workbook.save(source)
    out = tmp_path / "SMS_Event.proposed.xlsx"

    cw.write_campaign_workbook(str(source), str(out), "SMS_Event", "Fivetran", [_campaign_row("created_at", "CreatedDateTime")])

    assert _cell(out, "Source to Cleansed - Attributes", "W4") == "=A4"


@pytest.mark.parametrize(("table", "source_table"), [
    ("Segment", "--"),
    ("Segment_tag", "/Users/eoin/specs/Segment_tag.xlsx"),
    ("Canvas_step_seq", "canvas_step"),
])
def test_campaign_writer_corrects_literal_source_table_identity_and_round_trips(tmp_path, table, source_table):
    source = _campaign_fixture(tmp_path / f"{table}.xlsx")
    workbook = __import__("openpyxl").load_workbook(source)
    workbook["Source to Cleansed - Attributes"]["B4"] = source_table
    workbook.save(source)
    out = tmp_path / f"{table}.proposed.xlsx"

    cw.write_campaign_workbook(str(source), str(out), table, "Fivetran", [_campaign_row("created_at", "CreatedDateTime")])

    assert _cell(out, "Source to Cleansed - Attributes", "B4") == table
    assert [column.bronze_field for column in dd.parse_spec(str(out)).columns] == ["CreatedDateTime"]


def test_campaign_writer_preserves_all_matched_meta_comments(tmp_path):
    source = _campaign_fixture(tmp_path / "SMS_Event.xlsx", blank_rows=5)
    workbook = __import__("openpyxl").load_workbook(source)
    attrs = workbook["Source to Cleansed - Attributes"]
    for row in range(4, 9):
        attrs.cell(row, 2).value = "SMS_Event"
        attrs.cell(row, 3).value = f"meta_{row}"
        attrs.cell(row, 14).value = "Meta_DataProviderKey"
        attrs.cell(row, 23).value = "--"
    workbook.save(source)
    out = tmp_path / "SMS_Event.proposed.xlsx"
    rows = [_campaign_row(f"meta_{row}", "Meta_DataProviderKey") for row in range(4, 9)]

    cw.write_campaign_workbook(str(source), str(out), "SMS_Event", "Fivetran", rows)

    workbook = __import__("openpyxl").load_workbook(out)
    attrs = workbook["Source to Cleansed - Attributes"]
    assert [attrs.cell(row, 23).value for row in range(4, 9)] == ["--"] * 5


@pytest.mark.filterwarnings("ignore:Unknown extension is not supported and will be removed")
def test_campaign_writer_expands_a_full_template_for_an_add_proposal(tmp_path):
    source = _campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx",
                               blank_rows=0, sentinel="capacity")
    workbook = __import__("openpyxl").load_workbook(source)
    workbook["Source to Cleansed - Attributes"]["D4"] = "=ROW()"
    workbook.save(source)
    with zipfile.ZipFile(source, "a") as archive:
        archive.writestr("customXml/item1.xml", b"<sentinel>capacity</sentinel>")
    _add_extension_validation(source, "S4:S4")
    before = _zip_parts(source)
    out = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Proposed.xlsx"

    cw.write_campaign_workbook(str(source), str(out), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"),
        _campaign_row("", "Added"),
    ])

    after = _zip_parts(out)
    assert {name for name in before if before[name] != after[name]} == {"xl/worksheets/sheet4.xml"}
    parsed = {column.bronze_field: (column.source_field, column.bronze_type)
              for column in dd.parse_spec(str(out)).columns}
    assert parsed == {"CreatedDateTime": ("created_at", "datetime"), "Added": ("", "string")}
    attrs = __import__("openpyxl").load_workbook(out)["Source to Cleansed - Attributes"]
    assert attrs["A5"].style_id == attrs["A4"].style_id
    assert attrs["D5"].value is None
    assert attrs.calculate_dimension().endswith(":W5")
    assert attrs.auto_filter.ref == "A3:W5"
    assert str(attrs.data_validations.dataValidation[0].sqref) == "R4:R5"
    assert b'sqref="S4:S5"' in after["xl/worksheets/sheet4.xml"]
    assert after["customXml/item1.xml"] == before["customXml/item1.xml"]


def test_campaign_writer_expands_multiple_mapping_rows(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx", blank_rows=0)
    workbook = __import__("openpyxl").load_workbook(source)
    attrs = workbook["Source to Cleansed - Attributes"]
    attrs["X1"] = "=SUM(1,1)"
    attrs["Y1"] = 7
    attrs.row_dimensions[4].height = 24
    validation = __import__("openpyxl").worksheet.datavalidation.DataValidation(
        type="list", formula1='"TRUE,FALSE"')
    attrs.add_data_validation(validation)
    validation.add("T1:T1")
    workbook.save(source)
    _add_extension_validation(source, "S4:S4")
    before = _zip_parts(source)
    out = tmp_path / "proposed.xlsx"

    cw.write_campaign_workbook(str(source), str(out), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"),
        _campaign_row("", "AddedOne"),
        _campaign_row("", "AddedTwo"),
    ])

    after = _zip_parts(out)
    root_before = ET.fromstring(before["xl/worksheets/sheet4.xml"])
    root_after = ET.fromstring(after["xl/worksheets/sheet4.xml"])
    assert root_after.find("main:dimension", cw._NS).get("ref") == "A1:Y6"
    assert root_after.find("main:autoFilter", cw._NS).get("ref") == "A3:W6"
    ordinary_before = [node.get("sqref") for node in root_before.findall("main:dataValidations/main:dataValidation", cw._NS)]
    ordinary = [node.get("sqref") for node in root_after.findall("main:dataValidations/main:dataValidation", cw._NS)]
    assert ordinary[0] == "R4:R6"
    assert ordinary[1:] == ordinary_before[1:]
    extension = [node.get("sqref") for node in root_after.iter()
                 if node.tag == "{http://schemas.microsoft.com/office/spreadsheetml/2009/9/main}dataValidation"]
    assert extension == ["S4:S6"]
    for reference in ("X1", "Y1"):
        assert ET.tostring(_xml_cell(root_after, reference)) == ET.tostring(_xml_cell(root_before, reference))
    for reference in ("A", "N"):
        assert _xml_cell(root_after, f"{reference}5").get("s") == _xml_cell(root_after, f"{reference}4").get("s")
        assert _xml_cell(root_after, f"{reference}6").get("s") == _xml_cell(root_after, f"{reference}4").get("s")
    rows = {row.get("r"): row for row in root_after.findall("main:sheetData/main:row", cw._NS)}
    assert rows["5"].get("ht") == rows["4"].get("ht") == rows["6"].get("ht") == "24"


@pytest.mark.parametrize("auto_filter", [True, False], ids=["with-autofilter", "without-autofilter"])
def test_campaign_writer_does_not_clear_footer_rows(tmp_path, auto_filter):
    source = _campaign_footer_fixture(tmp_path / "source.xlsx", auto_filter=auto_filter)
    output = tmp_path / "output.xlsx"

    cw.write_campaign_workbook(str(source), str(output), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"),
    ])

    attributes = __import__("openpyxl").load_workbook(output)["Source to Cleansed - Attributes"]
    assert attributes["A8"].value == "Owner footer"


def test_campaign_writer_ignores_header_only_autofilter(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx", blank_rows=2)
    workbook = __import__("openpyxl").load_workbook(source)
    workbook["Source to Cleansed - Attributes"].auto_filter.ref = "A3:W3"
    workbook.save(source)
    output = tmp_path / "output.xlsx"

    cw.write_campaign_workbook(str(source), str(output), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"),
        {**_campaign_row("", ""), "Review Note": "HUMAN REVIEW REQUIRED: add", "Note Only": True},
    ])

    assert [column.bronze_field for column in dd.parse_spec(str(output)).columns] == ["CreatedDateTime"]
    assert _note_only_comments(output) == ["HUMAN REVIEW REQUIRED: add"]


def test_campaign_writer_expands_multiple_notes_without_consuming_footer(tmp_path):
    source = _campaign_footer_fixture(tmp_path / "source.xlsx", auto_filter=False)
    output = tmp_path / "output.xlsx"
    notes = [
        {**_campaign_row("", ""), "Review Note": f"HUMAN REVIEW REQUIRED: note {number}", "Note Only": True}
        for number in range(3)
    ]

    cw.write_campaign_workbook(str(source), str(output), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"), *notes,
    ])

    attributes = __import__("openpyxl").load_workbook(output)["Source to Cleansed - Attributes"]
    assert attributes["A8"].value == "Owner footer"
    assert _note_only_comments(output) == [row["Review Note"] for row in notes]


def test_campaign_writer_inserts_new_mapping_before_footer(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx", blank_rows=0)
    workbook = __import__("openpyxl").load_workbook(source)
    attributes = workbook["Source to Cleansed - Attributes"]
    attributes["A5"] = "Owner footer"
    attributes["W5"] = "Keep this note"
    workbook.save(source)
    output = tmp_path / "output.xlsx"

    cw.write_campaign_workbook(str(source), str(output), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"),
        _campaign_row("added", "AddedField"),
    ])

    attributes = __import__("openpyxl").load_workbook(output)["Source to Cleansed - Attributes"]
    assert attributes["N5"].value == "AddedField"
    assert (attributes["A6"].value, attributes["W6"].value) == ("Owner footer", "Keep this note")


def test_choose_campaign_template_follows_campaign_then_explicit_then_directory(tmp_path):
    legacy = tmp_path / "legacy.xlsx"
    _write_cleansed_xlsx(str(legacy))
    campaign = _campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx")
    explicit_dir = tmp_path / "explicit"
    explicit_dir.mkdir()
    explicit = _campaign_fixture(explicit_dir / "Nucleus Cleansed Mapping - Fivetran.braze.Explicit.xlsx")
    assert cw.choose_campaign_template(str(campaign), None, None) == str(campaign)
    assert cw.choose_campaign_template(str(campaign), str(explicit), None) == str(campaign)
    assert cw.choose_campaign_template(str(legacy), str(campaign), None) == str(campaign)
    assert cw.choose_campaign_template(str(legacy), None, str(tmp_path)) == str(campaign)
    with pytest.raises(ValueError, match="legacy input requires --campaign-template <current campaign workbook>"):
        cw.choose_campaign_template(str(legacy), None, None)


def test_legacy_campaign_revision_self_upgrades_with_its_own_capacity(tmp_path):
    legacy = _legacy_campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.SMS_Event.xlsx",
                                      blank_rows=43, sentinel="legacy")
    current = _campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx",
                                blank_rows=29, sentinel="current")
    output = tmp_path / "proposed.xlsx"
    rows = [{"Source Field": f"source_{index:02}", "Column": f"Column{index:02}",
             "Data Type": "string", "Nullable": "TRUE", "Key": "", "PII": "FALSE",
             "Transformation Logic": "", "Review Note": ""} for index in range(43)]

    assert not cw.is_campaign_workbook(str(legacy))
    assert cw.is_legacy_campaign_workbook(str(legacy))
    template = cw.choose_campaign_template(str(legacy), str(current), None)
    assert template == str(legacy)
    cw.write_campaign_workbook(template, str(output), "SMS_Event", "Fivetran", rows)
    assert cw.is_campaign_workbook(str(output))
    workbook = __import__("openpyxl").load_workbook(output)
    attributes = workbook["Source to Cleansed - Attributes"]
    headers = [cell.value for cell in attributes[3]]
    assert "Source PII (TRUE/FALSE/ LIMITED)" in headers
    assert "Cleansed PII (TRUE/FALSE/ LIMITED)" in headers
    assert not any("INDIRECT" in str(value) for value in headers)
    source_col = headers.index("Source Field Name") + 1
    target_col = headers.index("Cleansed Field Name") + 1
    assert [(attributes.cell(row, source_col).value, attributes.cell(row, target_col).value)
            for row in range(4, attributes.max_row + 1) if attributes.cell(row, source_col).value] == [
                (row["Source Field"], row["Column"]) for row in rows]
    assert _zip_parts(output)["customXml/item1.xml"] == b"<sentinel>legacy</sentinel>"


def test_choose_campaign_template_rejects_legacy_explicit_template(tmp_path):
    legacy = tmp_path / "legacy.xlsx"
    _write_cleansed_xlsx(str(legacy))
    old_template = _legacy_campaign_fixture(tmp_path / "old-template.xlsx")

    with pytest.raises(ValueError, match=r"Cleansed PII \(TRUE/FALSE/ LIMITED\)"):
        cw.choose_campaign_template(str(legacy), str(old_template), None)


def test_choose_campaign_template_requires_explicit_choice_for_multiple_candidates(tmp_path):
    legacy = tmp_path / "legacy.xlsx"
    _write_cleansed_xlsx(str(legacy))
    _campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.One.xlsx")
    _campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Two.xlsx")
    with pytest.raises(ValueError, match="legacy input requires --campaign-template <current campaign workbook>"):
        cw.choose_campaign_template(str(legacy), None, str(tmp_path))
    first = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.One.xlsx"
    second = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Two.xlsx"
    assert cw.choose_campaign_template(str(first), None, str(tmp_path)) == str(first)
    assert cw.choose_campaign_template(str(second), None, str(tmp_path)) == str(second)


def test_campaign_writer_keeps_duplicate_source_fields_in_distinct_rows(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx")
    out = tmp_path / "proposed.xlsx"
    rows = [{"Source Field": "same", "Column": "First", "Data Type": "string", "Nullable": "TRUE",
             "Key": "", "PII": "FALSE", "Transformation Logic": "", "Review Note": ""},
            {"Source Field": "same", "Column": "Second", "Data Type": "string", "Nullable": "TRUE",
             "Key": "", "PII": "FALSE", "Transformation Logic": "", "Review Note": ""}]
    cw.write_campaign_workbook(str(source), str(out), "Campaign", "Fivetran", rows)
    ws = __import__("openpyxl").load_workbook(out)["Source to Cleansed - Attributes"]
    assert [ws.cell(row=row, column=14).value for row in range(4, 8) if ws.cell(row=row, column=14).value] == ["First", "Second"]


def test_campaign_review_rows_keep_remove_and_mark_advisory_changes():
    spec = dd.SpecTable("c", "s", "t", "Fivetran", "", [
        dd.SpecColumn("old", "string", "Old", "string", True, "", "FALSE", "", False),
        dd.SpecColumn("created", "datetime", "Created", "datetime", True, "", "FALSE", "", False),
    ])
    code = dd.CodeTable("t", ["s", "t"], "", [
        dd.CodeColumn("created", "Created", "timestamp", ""),
        dd.CodeColumn("", "New", "string", ""),
    ])
    rows = dd._resulting_spec_rows("s.t", spec.columns, dd.propose_spec(spec, code))
    reviewed = dd._campaign_review_rows(rows, "/specs/source.xlsx", [
        dd.Drift("FILTER_MISMATCH", "", "old", "new", "high"),
    ])
    by_column = {row["Column"]: row for row in reviewed if row["Column"]}
    assert by_column["Old"]["Change"] == "REMOVE"
    notes = [row["Review Note"] for row in reviewed if row.get("Note Only")]
    assert any('"kind":"ADD"' in note and '"column":"New"' in note for note in notes)
    assert any('"kind":"FILTER_MISMATCH"' in note for note in notes)
    assert '"kind":"RETYPE"' in by_column["Created"]["Review Note"]
    assert all("Source File/Table Name" not in row for row in reviewed)
    unresolved = dd._campaign_review_rows([{"Change": "no implementing code found; spec preserved"}],
                                           "/specs/source.xlsx")
    assert unresolved[0]["Review Note"] == (
        'HUMAN REVIEW REQUIRED: {"kind":"UNRESOLVED_PAIRING","column":"",'
        '"current":"no implementing code found; spec preserved","proposed":null}')


def test_campaign_review_rows_mark_submission_drifts_only_on_the_affected_column():
    columns = ["submission", "SubmissionId", "SubmissionTime", "SubmissionStatus", "Meta_SourceSubmissionId"]
    rows = [{"Column": column} for column in columns] + [{"Column": "JoinTarget"}, {"Column": "Unrelated"}]
    drifts = [dd.Drift("TRANSFORM_DRIFT", column, "spec", "code", "medium", "different")
              for column in columns]
    drifts.append(dd.Drift("JOIN_CONDITION_DRIFT", "JoinTarget", "spec", "code", "medium", "different"))
    drifts.append(dd.Drift("JOIN_CONDITION_DRIFT", "submission_source", "spec", "code", "medium", "different"))

    reviewed = dd._campaign_review_rows(rows, "/specs/submission.xlsx", drifts)

    by_column = {row["Column"]: row for row in reviewed if row["Column"]}
    assert all('"kind":"TRANSFORM_DRIFT"' in by_column[column]["Review Note"]
               for column in columns)
    assert by_column["JoinTarget"]["Review Note"] == ""
    assert by_column["Unrelated"]["Review Note"] == ""
    notes = [row for row in reviewed if row.get("Note Only")]
    assert len(notes) == 2
    assert all('"kind":"JOIN_CONDITION_DRIFT"' in row["Review Note"] for row in notes)


def test_campaign_review_rows_scope_unsure_findings_by_column_or_note_only():
    rows = [{"Column": "Affected"}, {"Column": "Unrelated"}]
    drifts = [
        dd.Drift("LINEAGE_GAP", "Affected", "spec", "code", "low", "unsure: trace incomplete"),
        dd.Drift("LINEAGE_GAP", "", "spec", "code", "low", "unsure: table-wide trace incomplete"),
    ]

    reviewed = dd._campaign_review_rows(rows, "/specs/source.xlsx", drifts)

    by_column = {row["Column"]: row for row in reviewed if row["Column"]}
    assert '"kind":"LINEAGE_GAP"' in by_column["Affected"]["Review Note"]
    assert by_column["Unrelated"]["Review Note"] == ""
    notes = [row for row in reviewed if row.get("Note Only")]
    assert len(notes) == 1 and '"kind":"LINEAGE_GAP"' in notes[0]["Review Note"]


def test_campaign_review_rows_emit_one_note_per_table_wide_or_unmatched_finding():
    reviewed = dd._campaign_review_rows([{"Column": "A"}, {"Column": "B"}], "/specs/source.xlsx", [
        dd.Drift("FILTER_MISMATCH", "", "old filter", "new filter", "high", "different"),
        dd.Drift("LINEAGE_GAP", "Missing", "old lineage", "new lineage", "low", "unsure: unresolved"),
    ])

    mapped = [row for row in reviewed if row.get("Column")]
    notes = [row for row in reviewed if row.get("Note Only")]
    assert [row["Review Note"] for row in mapped] == ["", ""]
    assert len(notes) == 2
    assert sum('"kind":"FILTER_MISMATCH"' in row["Review Note"] for row in notes) == 1
    assert sum('"kind":"LINEAGE_GAP"' in row["Review Note"] for row in notes) == 1


@pytest.mark.parametrize(("source_system", "schema", "table"), [
    ("../outside", "braze", "Campaign"),
    ("Fivetran", "../../outside", "Campaign"),
    ("Fivetran", "braze", "../outside/escape"),
    (r"C:\\tmp", r"..\\schema", r"folder\\table"),
])
def test_campaign_spec_filename_cannot_escape_output_directory(source_system, schema, table):
    filename = dd.campaign_spec_filename(schema, table, source_system)

    assert Path(filename).name == filename
    assert "/" not in filename and "\\" not in filename and ".." not in filename
    assert filename.endswith(".xlsx")


def test_pending_campaign_changes_keep_current_mapping_and_emit_structured_metadata(tmp_path):
    template = _campaign_fixture(tmp_path / "template.xlsx", blank_rows=8)
    source = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    cw.write_campaign_workbook(str(template), str(source), "Campaign", "Fivetran", [
        {**_campaign_row("created_at", "CreatedDateTime", "datetime"), "Review Note": "owner note"},
        _campaign_row("campaign_id", "CampaignId"),
        _campaign_row("old", "OldField"),
        {**_campaign_row("amount", "Calculated"), "Transformation Logic": "spec_transform"},
    ])
    spec = dd.parse_spec(str(source))
    code = dd.CodeTable("campaign", ["braze", "Campaign"], "", [
        dd.CodeColumn("created_at", "CreatedDateTime", "timestamp", ""),
        dd.CodeColumn("campaign_id", "CampaignID", "string", ""),
        dd.CodeColumn("amount", "Calculated", "string", "code_transform"),
        dd.CodeColumn("new", "EventBrazeId", "string", "code_add_transform"),
    ])
    proposals = dd.propose_spec(spec, code)
    drifts = [dd.Drift("TRANSFORM_DRIFT", "Calculated", "spec_transform", "code_transform",
                       "medium", "different")]
    rows = dd._campaign_review_rows(
        dd._resulting_spec_rows("braze.Campaign", spec.columns, proposals), str(source), drifts)
    output = tmp_path / "proposed.xlsx"
    cw.write_campaign_workbook(str(source), str(output), "Campaign", "Fivetran", rows)

    parsed = {column.bronze_field: (column.bronze_type, column.transform_text)
              for column in dd.parse_spec(str(output)).columns}
    assert parsed == {
        "CreatedDateTime": ("datetime", ""),
        "CampaignId": ("string", ""),
        "OldField": ("string", ""),
        "Calculated": ("string", "spec_transform"),
    }
    expected = {
        "CreatedDateTime": ("PROPOSAL", {
            "kind": "RETYPE", "column": "CreatedDateTime",
            "current": "datetime", "proposed": "timestamp"}),
        "CampaignId": ("PROPOSAL", {
            "kind": "RECASE", "column": "CampaignId",
            "current": "CampaignId", "proposed": "CampaignID"}),
        "OldField": ("HUMAN REVIEW REQUIRED", {
            "kind": "REMOVE", "column": "OldField",
            "current": {"type": "string", "transform": ""}, "proposed": None}),
        "Calculated": ("HUMAN REVIEW REQUIRED", {
            "kind": "TRANSFORM_DRIFT", "column": "Calculated",
            "current": "spec_transform", "proposed": "code_transform"}),
    }
    for column, (prefix, payload) in expected.items():
        lines = _comments_for(output, column).splitlines()
        marker = next(line for line in lines if line.startswith(prefix + ": "))
        assert marker == f"{prefix}: {json.dumps(payload, separators=(',', ':'))}"
        assert json.loads(marker.split(": ", 1)[1]) == payload
    assert _comments_for(output, "CreatedDateTime").splitlines()[0] == "owner note"
    add_marker = next(line for line in _note_only_comments(output)
                      if '"kind":"ADD"' in line)
    assert add_marker == (
        'HUMAN REVIEW REQUIRED: {"kind":"ADD","column":"EventBrazeId","current":null,'
        '"proposed":{"type":"string","transform":"code_add_transform"}}')
    assert json.loads(add_marker.split(": ", 1)[1])["column"] == "EventBrazeId"


def test_pending_dimension_transform_keeps_integrated_logic(monkeypatch):
    view = dd.SpecTable("", "s", "fact_x", "", "", [
        dd.SpecColumn("", "", "FactKey", "bigint", False, "PK", "", "", False),
    ], layer="Presented")
    dimension = dd.DimensionSpec(layers=[view], integrated=[
        dd.SpecColumn("", "", "FactKey", "bigint", False, "PK", "", "integrated_transform", False),
    ])
    monkeypatch.setattr(dd, "parse_spec", lambda _: dimension)
    rows = [{"Column": "FactKey", "Data Type": "bigint", "Nullable": "FALSE", "Key": "PK",
             "PII": "", "Transformation Logic": "code_transform", "Change": ""}]

    reviewed = dd._campaign_review_rows(rows, "dimension.xlsx", [
        dd.Drift("TRANSFORM_DRIFT", "FactKey", "integrated_transform", "code_transform",
                 "medium", "different"),
    ])

    assert reviewed[0]["Transformation Logic"] == "integrated_transform"


def test_pending_campaign_preserves_physical_and_cell_order_when_code_order_differs(tmp_path):
    source = _ordered_campaign_fixture(tmp_path / "source.xlsx")
    spec = dd.parse_spec(str(source))
    code = dd.CodeTable("campaign", ["braze", "Campaign"], "", [
        dd.CodeColumn("beta", "Beta", "string", ""),
        dd.CodeColumn("pending", "PendingAdd", "string", "pending_transform"),
        dd.CodeColumn("created_at", "CreatedDateTime", "timestamp", ""),
    ])
    drifts = [dd.Drift("TRANSFORM_DRIFT", "Beta", "--", "code_transform", "medium", "different")]
    rows = dd._campaign_review_rows(
        dd._resulting_spec_rows("braze.Campaign", spec.columns, dd.propose_spec(spec, code)), str(source), drifts)
    output = tmp_path / "proposed.xlsx"

    cw.write_campaign_workbook(str(source), str(output), "Campaign", "Fivetran", rows)

    assert _mapping_order_state(output) == _mapping_order_state(source)
    assert _mapping_xml_state(output) == _mapping_xml_state(source)
    assert '"kind":"RETYPE"' in _comments_for(output, "CreatedDateTime")
    assert '"kind":"REMOVE"' in _comments_for(output, "Alpha")
    assert '"kind":"TRANSFORM_DRIFT"' in _comments_for(output, "Beta  ")
    workbook = __import__("openpyxl").load_workbook(output, data_only=False)
    attributes = workbook["Source to Cleansed - Attributes"]
    note_row = next(row for row in range(4, attributes.max_row + 1)
                    if attributes.cell(row, 23).value and '"kind":"ADD"' in attributes.cell(row, 23).value)
    assert attributes.cell(note_row, 1).value is None
    assert attributes.cell(note_row, 13).value is None


@pytest.mark.parametrize("verdict", ["reject", "defer"])
def test_apply_non_accept_preserves_mapping_order_cells(tmp_path, verdict):
    source = _ordered_campaign_fixture(tmp_path / "source.xlsx")
    item = dd.ReviewItem("type", "TYPE_MISMATCH", "medium", "deterministic", "all", "",
                         "CreatedDateTime", "datetime", "timestamp", "",
                         dd.Proposal("CreatedDateTime", "timestamp", "RETYPE", "type `datetime`", "",
                                     spec_name="CreatedDateTime", spec_type="datetime"))
    output = tmp_path / f"{verdict}.xlsx"

    dd.run_apply([item], {item.id: {"verdict": verdict}}, str(output), source_spec=str(source))

    assert _mapping_order_state(output) == _mapping_order_state(source)


def test_apply_accepted_add_assigns_only_new_mapping_order(tmp_path):
    source = _ordered_campaign_fixture(tmp_path / "source.xlsx")
    item = dd.ReviewItem("add", "MISSING_COLUMN", "medium", "deterministic", "all", "",
                         "AcceptedAdd", "", "string", "",
                         dd.Proposal("AcceptedAdd", "string", "ADD", "not in spec", "new_transform"))
    output = tmp_path / "accepted.xlsx"

    dd.run_apply([item], {item.id: {"verdict": "accept"}}, str(output), source_spec=str(source))

    before, after = _mapping_order_state(source), _mapping_order_state(output)
    assert after[:3] == before
    assert [row[0] for row in after] == ["CreatedDateTime", "Alpha", "Beta  ", "AcceptedAdd"]
    workbook = __import__("openpyxl").load_workbook(output, data_only=False)
    attributes = workbook["Source to Cleansed - Attributes"]
    added_row = next(row for row in range(4, attributes.max_row + 1)
                     if attributes.cell(row, 14).value == "AcceptedAdd")
    assert attributes.cell(added_row, 1).value == "4"
    assert attributes.cell(added_row, 13).value == "4"


@pytest.mark.parametrize(("item", "changed_column"), [
    (dd.ReviewItem("type", "TYPE_MISMATCH", "medium", "deterministic", "all", "",
                   "CreatedDateTime", "datetime", "timestamp", "",
                   dd.Proposal("CreatedDateTime", "timestamp", "RETYPE", "type `datetime`", "",
                               spec_name="CreatedDateTime", spec_type="datetime")), 15),
    (dd.ReviewItem("case", "CASE_MISMATCH", "medium", "deterministic", "all", "",
                   "Alpha", "Alpha", "ALPHA", "",
                   dd.Proposal("ALPHA", "string", "RECASE", "was `Alpha`", "",
                               spec_name="Alpha", spec_type="string")), 14),
    (dd.ReviewItem("transform", "TRANSFORM_DRIFT", "medium", "llm-different", "all", "",
                   "Beta", "--", "code_transform", "different"), 20),
])
def test_apply_accept_changes_only_the_decided_mapping_cell(tmp_path, item, changed_column):
    source = _ordered_campaign_fixture(tmp_path / "source.xlsx")
    output = tmp_path / f"{item.id}.xlsx"

    dd.run_apply([item], {item.id: {"verdict": "accept"}}, str(output), source_spec=str(source))

    before, after = _mapping_xml_state(source), _mapping_xml_state(output)
    assert [row[0] for row in after] == [row[0] for row in before]
    for source_row, output_row in zip(before, after):
        row_number, source_name, source_cells = source_row
        output_number, _, output_cells = output_row
        assert output_number == row_number
        if source_name.strip().casefold() == item.column.casefold():
            assert all(source == output for index, (source, output) in enumerate(zip(source_cells, output_cells), 1)
                       if index != changed_column)
        else:
            assert output_row == source_row


def test_cli_writes_selected_layer_template_without_rebuilding_it(tmp_path):
    source = _campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx")
    output = tmp_path / "report.md"
    assert dd.main([str(source), "--repo", str(tmp_path), "--compatibility-report", "--out", str(output)]) == 0
    proposed = next((tmp_path / "corrected").glob("*.xlsx"))
    template = Path(dd.default_layer_template("lite_gold"))
    assert cw.layer_workbook_kind(str(proposed)) == "lite_gold"
    assert _zip_parts(proposed)["customXml/item1.xml"] == _zip_parts(template)["customXml/item1.xml"]


def test_cli_defaults_to_document_manifests_for_file_and_directory_inputs(tmp_path):
    source = _presented_fixture(tmp_path / "input.xlsx", presented_table="Dim_Campaign",
                                view_table="dim_campaign")
    file_out = tmp_path / "file-run"

    assert dd.main([str(source), "--normalize-only", "--out", str(file_out)]) == 0
    assert (file_out / "document.outputs.json").exists()

    inputs = tmp_path / "inputs"
    inputs.mkdir()
    _presented_fixture(inputs / "input.xlsx", presented_table="Dim_Campaign", view_table="dim_campaign")
    directory_out = tmp_path / "directory-run"

    assert dd.main([str(inputs), "--normalize-only", "--out", str(directory_out)]) == 0
    assert (directory_out / "directory.outputs.json").exists()


def test_cli_help_lists_formats_and_explicit_modes(capsys):
    with pytest.raises(SystemExit) as error:
        dd.main(["--help"])
    assert error.value.code == 0
    help_text = capsys.readouterr().out
    for format_name in ("Bronze", "Cleansed", "Presented", "Derived"):
        assert format_name in help_text
    assert "--repo" in help_text
    assert "--normalize-only" in help_text


def test_skill_install_includes_current_workbook_template():
    source = (Path(__file__).parent / "skill/install.sh").read_text()
    assert "-name '*.xlsx'" in source
    assert (Path(__file__).parent / "skill/resources/current_campaign_template.xlsx").is_file()


def test_default_drift_requires_explicit_repo(tmp_path, capsys):
    source = _presented_fixture(tmp_path / "input.xlsx", presented_table="Dim_Campaign",
                                view_table="dim_campaign")
    with pytest.raises(SystemExit) as error:
        dd.main([str(source), "--out", str(tmp_path / "run")])
    assert error.value.code == 2
    assert "at least one --repo" in capsys.readouterr().err


def test_default_drift_rejects_missing_repository_before_processing(tmp_path, capsys):
    source = _campaign_fixture(tmp_path / "campaign.xlsx")
    with pytest.raises(SystemExit) as error:
        dd.main([str(source), "--repo", str(tmp_path / "missing"),
                 "--out", str(tmp_path / "run")])
    assert error.value.code == 2
    assert "repository is not a readable directory" in capsys.readouterr().err


def test_normalize_only_is_repo_free(tmp_path):
    source = _presented_fixture(tmp_path / "input.xlsx", presented_table="Dim_Campaign",
                                view_table="dim_campaign")
    out = tmp_path / "run"
    assert dd.main([str(source), "--normalize-only", "--out", str(out)]) == 0
    assert (out / "document.outputs.json").is_file()


def test_compatibility_report_is_deprecated_alias_for_default(tmp_path, monkeypatch, capsys):
    source = _campaign_fixture(tmp_path / "campaign.xlsx")
    repo = tmp_path / "repo"
    repo.mkdir()
    calls = []
    monkeypatch.setattr(dd, "run_default_drift", lambda args: calls.append(args) or {"manifest": "m"})
    assert dd.main([str(source), "--repo", str(repo), "--compatibility-report",
                    "--out", str(tmp_path / "run")]) == 0
    assert len(calls) == 1
    assert "deprecated" in capsys.readouterr().err.casefold()


@pytest.mark.parametrize("arguments", [
    ["--normalize-only", "--agent"],
    ["--normalize-only", "--apply", "decisions.json"],
    ["--normalize-only", "--pipeline", "orders"],
    ["--normalize-only", "--repo", "missing-repo"],
    ["--normalize-only", "--compatibility-report"],
    ["--normalize-only", "--ambient-workspace-auth"],
    ["--normalize-only", "--concurrency", "2"],
    ["--normalize-only", "--cache", "cache.json"],
    ["--normalize-only", "--pending", "pending.json"],
    ["--normalize-only", "--no-cache"],
    ["--normalize-only", "--endpoint", "custom-endpoint"],
    ["--normalize-only", "--ollama-host", "http://localhost:11434"],
])
def test_normalize_only_rejects_drift_options(tmp_path, arguments, capsys):
    source = _campaign_fixture(tmp_path / "campaign.xlsx")
    with pytest.raises(SystemExit):
        dd.main([str(source), "--out", str(tmp_path / "run"), *arguments])
    assert "normalize-only" in capsys.readouterr().err


@pytest.mark.filterwarnings("ignore:Data Validation extension is not supported and will be removed:UserWarning")
def test_default_drift_outputs_code_corrected_spec_with_findings(tmp_path):
    template, source = _campaign_datetime_source(tmp_path)
    repo = tmp_path / "repo" / "configs" / "source" / "fivetran"
    repo.mkdir(parents=True)
    (repo / "campaign.pipeline.yml").write_text(
        "orientation: target\nname: campaign\ntarget:\n  lakeLocation: [fivetran, Campaign]\n"
        "schema:\n  columns:\n    - name: CreatedDateTime\n      dataType: TimestampType\n")
    out_dir = tmp_path / "run"

    assert dd.main([str(source), "--repo", str(tmp_path / "repo"),
                    "--campaign-template", str(template), "--out", str(out_dir)]) == 0

    manifest = json.loads((out_dir / "document.outputs.json").read_text())
    corrected = dd.parse_spec(manifest["outputs"][0]["spec"])

    assert manifest["code_authoritative"] is True
    assert manifest["status"] == "canonical_specs_ready"
    assert manifest["review_summary"] == {}
    assert manifest["inconsistency_summary"]["proposal"] == 1
    assert corrected.columns[0].bronze_type == "timestamp"
    assert any(item["kind"] == "TYPE_MISMATCH" for item in manifest["review_items"])


@pytest.mark.filterwarnings("ignore:Data Validation extension is not supported and will be removed:UserWarning")
def test_cli_document_review_item_applies_by_review_id(tmp_path):
    template, source = _campaign_datetime_source(tmp_path)
    repo = tmp_path / "repo" / "configs" / "source" / "fivetran"
    repo.mkdir(parents=True)
    (repo / "campaign.pipeline.yml").write_text(
        "orientation: target\nname: campaign\ntarget:\n  lakeLocation: [fivetran, Campaign]\n"
        "schema:\n  columns:\n    - name: CreatedDateTime\n      dataType: TimestampType\n")
    out_dir = tmp_path / "run"

    assert dd.main([str(source), "--repo", str(tmp_path / "repo"),
                    "--campaign-template", str(template), "--out", str(out_dir)]) == 0
    manifest = json.loads((out_dir / "document.outputs.json").read_text())
    assert manifest["review_items"]
    item = next(item for item in manifest["review_items"] if item["fix"])
    assert item["relation"]

    reviewed = dd.apply_document_decisions(str(out_dir / "document.outputs.json"), {
        "review_fingerprint": manifest["review_fingerprint"],
        "source_manifest_sha256": dd._sha256(str(out_dir / "document.outputs.json")),
        "decisions": {item["id"]: {"verdict": "accept"}},
    })

    assert dd.parse_spec(reviewed["outputs"][0]["spec"]).columns[0].bronze_type == "timestamp"


@pytest.mark.filterwarnings("ignore:Data Validation extension is not supported and will be removed:UserWarning")
def test_cli_presented_document_reviews_and_applies_each_declared_relation(tmp_path):
    source = _presented_fixture(tmp_path / "Nucleus Presented Mapping - wrong.target.xlsx",
                                presented_table="Dim_Campaign", view_table="dim_campaign")
    repo = tmp_path / "repo" / "configs" / "source" / "generic"
    repo.mkdir(parents=True)
    for name in ("campaign_a", "campaign_b"):
        (repo / f"{name}.pipeline.yml").write_text(
            "orientation: target\nname: campaign\ntarget:\n  lakeLocation: [generic, campaign]\n"
            "schema:\n  columns:\n    - name: DimPromotionKey\n      dataType: StringType\n"
            "    - name: ProductCategoryID\n      dataType: StringType\n")
    out_dir = tmp_path / "run"

    assert dd.main([str(source), "--repo", str(tmp_path / "repo"), "--out", str(out_dir)]) == 0
    manifest = json.loads((out_dir / "document.outputs.json").read_text())
    output_relations = {".".join(filter(None, (output["relation"]["catalog"], output["relation"]["schema"],
                                                 output["relation"]["table"]))) for output in manifest["outputs"]}
    item_relations = {item["relation"] for item in manifest["review_items"]}
    assert output_relations <= item_relations
    accepted = next(item for item in manifest["review_items"] if item["fix"] and item["relation"] ==
                    "Marketing_and_behaviour.Dim_Campaign")

    reviewed = dd.apply_document_decisions(str(out_dir / "document.outputs.json"), {
        "review_fingerprint": manifest["review_fingerprint"],
        "source_manifest_sha256": dd._sha256(str(out_dir / "document.outputs.json")),
        "decisions": {accepted["id"]: {"verdict": "accept"}},
    })
    by_relation = {".".join(filter(None, (output["relation"]["catalog"], output["relation"]["schema"],
                                            output["relation"]["table"]))): output["spec"]
                   for output in reviewed["outputs"]}

    presented = dd.parse_spec(by_relation["Marketing_and_behaviour.Dim_Campaign"])
    view = dd.parse_spec(by_relation["promotions_and_discounts.dim_campaign"])
    assert next(column for column in presented.columns if not column.is_meta).bronze_type == "string"
    assert next(column for column in view.columns if not column.is_meta).bronze_type == "bigint"


def test_cli_agent_mode_writes_review_html(tmp_path):
    source = _campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx")
    output = tmp_path / "report.md"
    repo = tmp_path / "repo" / "configs" / "source" / "braze"
    repo.mkdir(parents=True)
    (repo / "campaign.pipeline.yml").write_text(
        "orientation: target\nname: campaign\ntarget:\n  lakeLocation: [braze, Campaign]\n"
        "schema:\n  columns:\n    - name: CreatedDateTime\n      dataType: TimestampType\n")

    assert dd.main([str(source), "--repo", str(tmp_path / "repo"), "--compatibility-report", "--agent", "--out", str(output),
                    "--cache", str(tmp_path / "cache.json"),
                    "--pending", str(tmp_path / "pending.json")]) == 0

    review = tmp_path / "report.review.html"
    assert review.exists()
    html = review.read_text()
    assert "Export decisions" in html and 'a.download="decisions.json"' in html


def test_cli_explicit_template_overrides_layer_selection(tmp_path):
    source = _campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx")
    explicit = _campaign_fixture(
        tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Explicit.xlsx", sentinel="explicit")
    assert dd.main([str(source), "--repo", str(tmp_path), "--compatibility-report", "--out", str(tmp_path / "report.md"),
                    "--campaign-template", str(explicit)]) == 0
    proposed = next((tmp_path / "corrected").glob("*.xlsx"))
    assert cw.is_campaign_workbook(str(proposed))
    assert _zip_parts(proposed)["customXml/item1.xml"] == b"<sentinel>explicit</sentinel>"


def test_cli_mixed_directory_uses_one_campaign_template_for_legacy_input(tmp_path):
    campaign = _campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx",
                                 sentinel="current")
    _legacy_campaign_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Legacy.xlsx")
    output = tmp_path / "report.md"
    assert dd.main([str(tmp_path), "--repo", str(tmp_path), "--compatibility-report", "--out", str(output),
                    "--campaign-template", str(campaign)]) == 0
    manifest = json.loads((tmp_path / "directory.outputs.json").read_text())
    outputs = [Path(item["spec"]) for item in manifest["outputs"]]
    legacy_output = next(path for path in outputs if "Legacy" in path.name)
    assert len(outputs) == 2
    assert {column.bronze_field for column in dd.parse_spec(str(legacy_output)).columns} == {"CreatedDateTime"}
    assert _zip_parts(legacy_output)["customXml/item1.xml"] == b"<sentinel>current</sentinel>"


def test_drift_query_index_item_grep(tmp_path, capsys):
    pend = tmp_path / "pending.json"
    pend.write_text(json.dumps([
        {"key": "aaaa1111bbbb", "spec": "compute a hash of the promotion key",
         "code": "(no expression captured by the static parser for column 'DimPromotionProductKey')."},
        {"key": "cccc2222dddd", "spec": "cast to timestamp", "code": "col('X').cast(TimestampType())"},
    ]))
    (tmp_path / "t.py").write_text("def add_primary_key(df):\n    return xxhash64('DimPromotionProductKey')\n")

    dq.main(["--pending", str(pend), "index"])
    out = capsys.readouterr().out
    assert "2 pending" in out and "aaaa1111bbbb"[:12] in out and " R " in out and " X " in out

    dq.main(["--pending", str(pend), "item", "aaaa"])          # prefix match
    out = capsys.readouterr().out
    assert "compute a hash" in out and "DimPromotionProductKey" in out

    dq.main(["grep", "add_primary_key", "--repo", str(tmp_path)])
    out = capsys.readouterr().out
    assert "t.py:1:" in out and "add_primary_key" in out


# --- Task 1: data model + canonical_type ---

def test_canonical_type_collapses_sql_and_spark():
    assert dd.canonical_type("Bigint") == dd.canonical_type("LongType") == "bigint"
    assert dd.canonical_type("String") == dd.canonical_type("StringType") == "string"
    assert dd.canonical_type("Timestamp") == dd.canonical_type("TimestampType") == "timestamp"
    assert dd.canonical_type("Boolean") == dd.canonical_type("bool") == "boolean"
    assert dd.canonical_type("  Integer ") == "integer"


def test_canonical_type_unknown_is_lowercased_verbatim():
    assert dd.canonical_type("Geography") == "geography"


def test_dataclasses_exist():
    c = dd.SpecColumn(source_field="params.ip", source_type="string",
                      bronze_field="IpAddress", bronze_type="string",
                      nullable=True, cdc_role="Compare", pii="Non Personal",
                      transform_text="", is_meta=False)
    assert c.bronze_field == "IpAddress"
    d = dd.Drift(kind="TYPE_MISMATCH", column="X", spec_value="string",
                 code_value="integer", severity="high", note="")
    assert d.kind == "TYPE_MISMATCH"


# --- Task 2: spec parsing ---

def _attributes_df():
    header = {2: "Source Field Name", 5: "Source Data Type", 10: "SourceNullable(TRUE/FALSE)",
              11: "Source PII", 16: "Bronze Field Name", 18: "BronzeTransformation Logic",
              19: "Bronze Data Type", 22: "Change Data Capture", 23: "BronzeNullable(TRUE/FALSE)",
              24: "Bronze PII"}
    meta_row = {16: "Meta_RecordCPKHash", 19: "Bigint", 23: "False", 24: "Non Personal"}
    data_row = {2: "time", 5: "String", 10: "False", 11: "Non Personal",
                16: "EventDateTime", 18: "Convert Unix Epoch to standard timestamp",
                19: "Timestamp", 22: "Compare", 23: "False", 24: "Non Personal"}
    rows = [{}, {}, header, meta_row, data_row]  # header at index 2
    return pd.DataFrame([[r.get(i) for i in range(29)] for r in rows])


def test_attributes_to_columns():
    cols = dd._attributes_to_columns(_attributes_df())
    by = {c.bronze_field: c for c in cols}
    assert by["Meta_RecordCPKHash"].is_meta is True
    ev = by["EventDateTime"]
    assert ev.is_meta is False
    assert ev.source_field == "time"
    assert ev.source_type == "string"          # canonicalised
    assert ev.bronze_type == "timestamp"        # canonicalised
    assert ev.nullable is False
    assert ev.cdc_role == "Compare"
    assert ev.transform_text == "Convert Unix Epoch to standard timestamp"


def _header_df():
    rows = [
        [None, None, None],
        ["Source System Name", "Source Query definitione.g...", None],
        ["Synerise", "WHERE lower(Synerise.Event.action) = 'x'", None],
        ["Bronze Database Catalog Name", "Bronze Database Schema Name", "Bronze Table Name(Insert...)"],
        ["bronze_capl", "synerise", "Event_Automation_Client_End_Path"],
    ]
    return pd.DataFrame(rows)


def test_header_to_meta():
    m = dd._header_to_meta(_header_df())
    assert m["catalog"] == "bronze_capl"
    assert m["schema"] == "synerise"
    assert m["table"] == "Event_Automation_Client_End_Path"
    assert m["source_system"] == "Synerise"
    assert "WHERE lower" in m["action_filter"]


# --- Task 3: yml parsing ---

def test_resolve_pinned_yml_accepts_py_and_basename(tmp_path):
    (tmp_path / "configs").mkdir()
    (tmp_path / "transforms").mkdir()
    yml = tmp_path / "configs" / "fact_stocksite.pipeline.yml"
    yml.write_text("name: x\n")
    py = tmp_path / "transforms" / "fact_stocksite.py"
    py.write_text("def transform(df):\n    return df\n")
    repo = str(tmp_path)
    assert dd._resolve_pinned_yml(str(yml), repo) == str(yml)         # existing .pipeline.yml as-is
    assert dd._resolve_pinned_yml(str(py), repo) == str(yml)          # .py transform -> sibling yml
    assert dd._resolve_pinned_yml("fact_stocksite", repo) == str(yml) # bare basename
    assert dd._resolve_pinned_yml("nope", repo) is None               # unresolved -> None (caller warns)


def test_parse_yml():
    data = {
        "name": "event_client_add",
        "target": {"lakeLocation": ["Synerise", "Event_Client_Add", "schemaVersion=", "slot="]},
        "schema": {"columns": [
            {"name": "businessProfileId", "dataType": "IntegerType"},
            {"name": "time", "dataType": "LongType"},
        ]},
        "transformations": [
            {"rename": {"from": "time", "to": "EventDateTime"}},
            {"rename": {"from": "clientId", "to": "CustomerAccountSyneriseId"}},
            {"function": {"module": "kingfisher.transforms.source.Synerise.event_client_add",
                          "transformation": "EventClientAdd", "args": {}}},
        ],
    }
    p = dd.parse_yml(data)
    assert p["name"] == "event_client_add"
    assert p["target_location"][1] == "Event_Client_Add"
    assert ("time", "EventDateTime") in p["renames"]
    assert p["function_modules"] == ["kingfisher.transforms.source.Synerise.event_client_add"]
    assert p["schema_types"]["businessProfileId"] == "integer"


# --- Task 4: Python transform extraction ---

def test_extract_python():
    with open(os.path.join(FIX, "mini_transform.py")) as fh:
        out = dd.extract_python(fh.read())
    assert out["action_filter"] == "client.add"
    by = {c.bronze_field: c for c in out["columns"]}
    assert set(by) >= {"CustomerAccountSyneriseId", "EventDateTime", "WorkspaceSyneriseId",
                       "ApiSyneriseId", "IpAddress", "IsTablet"}
    assert by["IpAddress"].bronze_type == "string"
    assert by["IsTablet"].bronze_type == "boolean"
    assert by["WorkspaceSyneriseId"].bronze_type == "integer"
    assert by["IpAddress"].source_field == "$.ip"          # from dict
    assert by["ApiSyneriseId"].source_field == "$.apiKey"   # from inline get_json_object
    assert "1000" in by["EventDateTime"].transform_expr      # withColumn expr captured


# --- Task 5: extract_code glue ---

def test_extract_code_merges_yml_and_python():
    ct = dd.extract_code(os.path.join(FIX, "mini.pipeline.yml"), repo_root=FIX)
    assert ct.name == "mini_event"
    assert ct.target_location[1] == "Mini_Event"
    assert ct.action_filter == "client.add"
    by = {c.bronze_field: c for c in ct.columns}
    assert by["IpAddress"].bronze_type == "string"          # from python final select
    assert by["IpAddress"].source_field == "$.ip"           # from python json_map
    assert by["CustomerAccountSyneriseId"].source_field == "clientId"  # enriched from yml rename
    assert "1000" in by["EventDateTime"].transform_expr      # python withColumn


# --- Task 6: pairing ---

def _spec(names):
    return dd.SpecTable("c", "s", "t", "Synerise", "",
        [dd.SpecColumn("", "", n, "string", None, "", "", "", n.startswith("Meta_")) for n in names])


def _code(name, names):
    return dd.CodeTable(name, ["Synerise", name], "",
        [dd.CodeColumn("", n, "string", "") for n in names])


def test_pair_ranks_by_overlap():
    spec = _spec(["A", "B", "C", "D", "Meta_X"])
    good = _code("good", ["A", "B", "C", "D"])
    poor = _code("poor", ["A", "Z"])
    ranked = dd.pair(spec, [poor, good])
    assert ranked[0][1].name == "good"
    assert ranked[0][0] == 1.0                 # exact set match, meta excluded
    assert ranked[0][0] >= dd.PAIR_THRESHOLD
    assert ranked[1][0] < dd.PAIR_THRESHOLD    # poor overlap


# --- Task 7: diff engine ---

def test_diff_emits_each_kind():
    spec = dd.SpecTable("bronze_capl", "synerise", "T", "Synerise",
        "WHERE lower(action) = 'client.add'",
        [
            dd.SpecColumn("clientId", "bigint", "CustomerAccountSyneriseId", "bigint", None, "", "", "", False),
            dd.SpecColumn("businessProfileId", "string", "WorkspaceSyneriseId", "string", None, "", "", "", False),
            dd.SpecColumn("params.journeyId", "string", "JourneyId", "string", None, "", "", "", False),
            dd.SpecColumn("", "", "Meta_IsCurrent", "boolean", None, "", "", "", True),
        ])
    code = dd.CodeTable("t", ["Synerise", "T"], "profile.updated",
        [
            dd.CodeColumn("clientId", "CustomerAccountSyneriseId", "bigint", ""),
            dd.CodeColumn("businessProfileId", "WorkspaceSyneriseId", "integer", ""),  # type drift
            dd.CodeColumn("", "EventJson", "string", ""),                               # extra
        ])
    kinds = {d.kind for d in dd.diff(spec, code)}
    assert "FILTER_MISMATCH" in kinds       # 'profile.updated' not in spec WHERE
    assert "TYPE_MISMATCH" in kinds         # WorkspaceSyneriseId string vs integer
    assert "MISSING_COLUMN" in kinds        # JourneyId absent in code
    assert "EXTRA_COLUMN" in kinds          # EventJson absent in spec
    cols = {d.column for d in dd.diff(spec, code)}
    assert "Meta_IsCurrent" not in cols


def test_diff_clean_when_aligned():
    spec = dd.SpecTable("c", "s", "t", "Synerise", "",
        [dd.SpecColumn("clientId", "bigint", "CustomerAccountSyneriseId", "bigint", None, "", "", "", False)])
    code = dd.CodeTable("t", ["s", "t"], "",
        [dd.CodeColumn("clientId", "CustomerAccountSyneriseId", "bigint", "")])
    assert dd.diff(spec, code) == []


# --- Task 8: LLM transform check + cache ---

def test_transform_checks_and_cache():
    spec = dd.SpecTable("c", "s", "t", "Synerise", "", [
        dd.SpecColumn("time", "bigint", "EventDateTime", "timestamp", None, "Compare", "",
                      "Convert Unix Epoch to standard timestamp", False),
        dd.SpecColumn("uuid", "string", "DeviceId", "string", None, "Compare", "", "", False),  # no transform -> skipped
        dd.SpecColumn("", "", "Meta_IsCurrent", "boolean", None, "", "", "should be skipped", True),
    ])
    code = dd.CodeTable("t", ["s", "t"], "", [
        dd.CodeColumn("time", "EventDateTime", "timestamp", "(col('EventDateTime') / 1000).cast(TimestampType())"),
        dd.CodeColumn("uuid", "DeviceId", "string", ""),
    ])
    calls = {"n": 0}

    def fake_client(_spec_text, _code_expr):
        calls["n"] += 1
        return {"verdict": "different", "reason": "epoch is ms not s"}

    cache = {}
    drifts = dd.apply_transform_checks(spec, code, fake_client, cache)
    assert [d.kind for d in drifts] == ["TRANSFORM_DRIFT"]
    assert drifts[0].column == "EventDateTime"
    assert calls["n"] == 1                     # DeviceId (no transform) + Meta skipped
    dd.apply_transform_checks(spec, code, fake_client, cache)
    assert calls["n"] == 1                     # served from cache


def test_agent_handshake_pending_then_seed_then_merge():
    """Genie-Code path: run 1 records a pending judgment and emits no drift; after the agent
    seeds the cache with a verdict, run 2 merges it into a real TRANSFORM_DRIFT row."""
    spec = dd.SpecTable("c", "s", "t", "Synerise", "", [
        dd.SpecColumn("time", "bigint", "EventDateTime", "timestamp", None, "Compare", "",
                      "Convert Unix Epoch to standard timestamp", False),
    ])
    code = dd.CodeTable("t", ["s", "t"], "", [
        dd.CodeColumn("time", "EventDateTime", "timestamp", "(col('EventDateTime') / 1000).cast(TimestampType())"),
    ])
    pending = []
    client = dd.make_agent_client(pending)
    cache = {}

    # Run 1: judgment recorded, sentinel not cached, no drift row.
    assert dd.apply_transform_checks(spec, code, client, cache) == []
    assert len(pending) == 1
    assert "Convert Unix Epoch" in pending[0]["spec"]     # compact item: {key, spec, code}, no fat rubric
    assert "TimestampType" in pending[0]["code"]
    assert cache == {}                          # pending sentinel must never be cached

    # Agent answers into the cache under the same key, then re-run merges it.
    cache[pending[0]["key"]] = {"verdict": "different", "reason": "epoch is ms not s"}
    drifts = dd.apply_transform_checks(spec, code, client, cache)
    assert [d.kind for d in drifts] == ["TRANSFORM_DRIFT"]
    assert drifts[0].column == "EventDateTime"


# --- Dimension support: data model ---

def test_dimension_model():
    j = dd.SpecJoin("SAPECC.WAKR", "left outer", "a.x = b.x", "")
    cj = dd.CodeJoin("left", "col('a.x') == col('b.x')", ["a", "b"])
    st = dd.SpecTable("", "promotions_and_discounts", "Dim_Promotion_Product", "", "", [], layer="View")
    ct = dd.CodeTable("Dim_Promotion_Product", ["Master"], "", [], source_tables=["wakr"], joins=[cj])
    ds = dd.DimensionSpec(layers=[st], joins=[j], integrated=[])
    assert st.layer == "View"
    assert ct.source_tables == ["wakr"] and ct.joins[0].join_type == "left"
    assert ds.layers[0].table == "Dim_Promotion_Product"


def test_yaml_load_tolerates_include():
    text = (
        "name: 'Dim_X'\n"
        "orientation: target\n"
        "sources:\n"
        "  s1:\n"
        "    pipeline: !include ../../source/SAP_ECC/WAKP_promotions_v2.pipeline.yml\n"
        "schema:\n"
        "  columns:\n"
        "    - name: A\n"
        "      dataType: LongType\n"
    )
    d = dd._yaml_load(text)
    assert d["name"] == "Dim_X"
    assert d["orientation"] == "target"
    assert d["schema"]["columns"][0]["name"] == "A"


# --- Dimension support: xlsx parser ---

def _cleansed_fixture(path):
    _write_cleansed_xlsx(str(path))
    return path


def _presented_fixture(path, presented_table="dim_promotion_product", view_table="Dim_Promotion_Product"):
    import openpyxl

    wb = openpyxl.Workbook()
    base = wb.active
    base.title = "Base Object to Table Mapping"
    base.append(["Base Object File/Table Name", "Join Type", "Join Condition"])
    base.append(["nucleus.Campaign", None, None])
    base.append(["Derived/Presented views delivered by this design"])
    base.append(["Table Name", "Join Type", "Join Condition"])
    base.append(["not.a.join", "LEFT OUTER JOIN", "bad = data"])
    presented = wb.create_sheet("Presented")
    dataframe = _presented_df()
    dataframe.iat[3, 9] = presented_table
    dataframe.iat[3, 14] = view_table
    for row in dataframe.itertuples(index=False, name=None):
        presented.append(list(row))
    wb.save(path)
    return path


def _derived_fixture(path, delivered_schema="marketing_and_behaviour", delivered_table="Dim_Campaign", field_count=1):
    import openpyxl

    wb = openpyxl.Workbook()
    base = wb.active
    base.title = "Base Object to Table Mapping"
    base.append(["Base Object File/Table Name", "Join Type", "Join Condition"])
    base.append(["nucleus.Dim_Campaign", None, None])
    base.append(["Derived/Presented views delivered by this design"])
    base.append(["Delivered Database Schema Name", "Delivered Table Name", "Materialization"])
    base.append([delivered_schema, delivered_table, "view"])
    derived = wb.create_sheet("Derived View")
    derived.append(["Source Table", "Source Field", "Derived View Field Name", "Derived View Data Type",
                    "Derived View Nullable", "Transformation Logic"])
    derived.append(["nucleus.Dim_Campaign", "CampaignKey", "CampaignKey", "BIGINT", "False", "--"])
    for number in range(2, field_count + 1):
        derived.append(["nucleus.Dim_Campaign", f"Source{number}", f"Field{number}", "STRING", "True", "--"])
    wb.save(path)
    return path


def _derived_data_asset_fixture(path, delivered_table, field_count=1):
    path = _derived_fixture(path, delivered_table=delivered_table, field_count=field_count)
    workbook = __import__("openpyxl").load_workbook(path)
    base = workbook["Base Object to Table Mapping"]
    base["A3"] = "Derived views delivered by this design"
    for column, value in enumerate(
            ("Data Asset", "Schema Name", "View Name", "Update Frequency", "Materialised"), 1):
        base.cell(4, column).value = value
    for column, value in enumerate(
            ("Campaign", "marketing_and_behaviour", delivered_table, "DAILY", True), 1):
        base.cell(5, column).value = value
    derived = workbook["Derived View"]
    derived.delete_rows(1, derived.max_row)
    derived.append([
        "Base Object Schema Name", "Base Object File/Table Name", "Base Object Field Name",
        "Base Object Field Description", "Base Object Data Type", "Base Object Length",
        "Base Object Precision", "Version", "Derived Field Order", "Derived View Field Name",
        "Derived View Field Description", "Derived View Sample Data", "Derived View Data Type",
        "Derived View Length", "Derived View Precision", "Derived View Key (PK or FK)",
        "Table or view that FK joins to", "Derived View Nullable (TRUE/FALSE)",
        "Derived View PII (TRUE/FALSE/ INDIRECT)", "Transformation Logic",
    ])
    for number in range(1, field_count + 1):
        derived.append([
            "nucleus", "source_table", f"Source{number}", "", "String", "", "", 1, number,
            f"Field{number}", "", "", "String", "", "", "", "", True, False, "--",
        ])
    workbook.save(path)
    return path


def _derived_union_fixture(path):
    _derived_fixture(path)
    workbook = __import__("openpyxl").load_workbook(path)
    workbook["Derived View"].append(
        ["nucleus.Dim_Canvas", "CanvasKey", "CampaignKey", "BIGINT", "False", "--"])
    workbook.save(path)
    return path


def _derived_promoted_definition_fixture(path, conflict_type=""):
    path = _derived_union_fixture(path)
    workbook = __import__("openpyxl").load_workbook(path)
    derived = workbook["Derived View"]
    derived["D2"], derived["E2"] = "--", None
    derived["D3"], derived["E3"] = "STRING", "True"
    if conflict_type:
        derived.append(["nucleus.Dim_Third", "ThirdKey", "CampaignKey", conflict_type, "True", "--"])
    workbook.save(path)
    return path


def _derived_catalog_fixture(path, schema):
    path = _derived_fixture(path)
    workbook = __import__("openpyxl").load_workbook(path)
    base = workbook["Base Object to Table Mapping"]
    base.insert_cols(1)
    base["A4"], base["B4"], base["C4"], base["D4"] = (
        "Delivered Catalog Name", "Delivered Database Schema Name", "Delivered Table Name", "Materialization")
    base["A5"], base["B5"], base["C5"], base["D5"] = ("main", schema, "Dim_Campaign", "view")
    workbook.save(path)
    return path


def test_parse_mapping_document_detects_all_families(tmp_path):
    assert dd.parse_mapping_document(_cleansed_fixture(tmp_path / "c.xlsx")).kind == "cleansed"
    assert dd.parse_mapping_document(_presented_fixture(tmp_path / "p.xlsx")).kind == "presented"
    derived = dd.parse_mapping_document(_derived_fixture(tmp_path / "d.xlsx"))
    assert derived.kind == "derived"
    assert derived.layers[0].layer == "Derived"


def test_declared_target_wins_and_filename_mismatch_requires_review(tmp_path):
    path = _derived_fixture(
        tmp_path / "Nucleus Derived Mapping - s.wrong_name.xlsx",
        delivered_schema="marketing_and_behaviour",
        delivered_table="right_name",
    )
    document = dd.parse_mapping_document(path)
    assert dd.relation_identity(document.layers[0]) == ("", "marketing_and_behaviour", "right_name")
    assert any("HUMAN REVIEW REQUIRED" in warning for warning in document.layers[0].warnings)


def test_presented_base_mapping_stops_before_delivered_assets(tmp_path):
    document = dd.parse_mapping_document(_presented_fixture(tmp_path / "p.xlsx"))
    assert {join.source_table for join in document.joins} == {"nucleus.Campaign"}
    assert "Table Name" not in {join.source_table for join in document.joins}


def test_derived_repeated_target_keeps_all_contributors(tmp_path):
    document = dd.parse_mapping_document(_derived_union_fixture(tmp_path / "d.xlsx"))
    target = next(c for c in document.layers[0].columns if c.bronze_field == "CampaignKey")
    assert [(c.relation, c.source_field) for c in target.contributors] == [
        ("nucleus.Dim_Campaign", "CampaignKey"),
        ("nucleus.Dim_Canvas", "CanvasKey"),
    ]


def _merge_derived_branch_rows(path):
    """Merge the union fixture's target name, type and nullable cells across both branch rows,
    the way Kingfisher's Derived View sheets lay out a union."""
    workbook = __import__("openpyxl").load_workbook(path)
    derived = workbook["Derived View"]
    last = derived.max_row
    for column in "CDE":
        derived[f"{column}{last}"] = None
        derived.merge_cells(f"{column}{last - 1}:{column}{last}")
    workbook.save(path)
    return path


def test_derived_merged_target_keeps_every_branch_contributor(tmp_path):
    path = _merge_derived_branch_rows(_derived_union_fixture(tmp_path / "d.xlsx"))

    target = next(c for c in dd.parse_mapping_document(path).layers[0].columns
                  if c.bronze_field == "CampaignKey")

    assert [(c.relation, c.source_field) for c in target.contributors] == [
        ("nucleus.Dim_Campaign", "CampaignKey"),
        ("nucleus.Dim_Canvas", "CanvasKey"),
    ]
    assert (target.bronze_type, target.nullable) == ("bigint", False)


def test_cleansed_merged_target_keeps_every_contributor(tmp_path):
    path = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    _write_cleansed_xlsx(str(path))
    workbook = __import__("openpyxl").load_workbook(path)
    attributes = workbook["Source to Cleansed - Attributes"]
    attributes.insert_rows(5)
    attributes["A5"], attributes["B5"], attributes["H5"] = "legacy_id", "string", "--"
    for column in "DEFG":
        attributes.merge_cells(f"{column}4:{column}5")
    workbook.save(path)

    target = next(c for c in dd.parse_cleansed_mapping(str(path)).columns
                  if c.bronze_field == "CampaignId")

    assert [c.source_field for c in target.contributors] == ["id", "legacy_id"]


def test_merged_header_label_is_not_copied_into_data_rows(tmp_path):
    path = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    _write_cleansed_xlsx(str(path))
    workbook = __import__("openpyxl").load_workbook(path)
    attributes = workbook["Source to Cleansed - Attributes"]
    attributes["H4"] = None
    attributes.merge_cells("H3:H4")
    workbook.save(path)

    target = next(c for c in dd.parse_cleansed_mapping(str(path)).columns
                  if c.bronze_field == "CampaignId")

    assert target.transform_text == ""


def test_derived_repeated_target_keeps_first_complete_definition(tmp_path):
    target = dd.parse_mapping_document(_derived_promoted_definition_fixture(tmp_path / "d.xlsx")).layers[0].columns[0]

    assert (target.bronze_type, target.nullable) == ("string", True)


def test_derived_conflicting_repeated_target_names_source_cells(tmp_path):
    path = _derived_union_fixture(tmp_path / "d.xlsx")
    workbook = __import__("openpyxl").load_workbook(path)
    workbook["Derived View"]["D3"] = "STRING"
    workbook.save(path)

    warnings = dd.parse_mapping_document(path).layers[0].warnings

    assert any("Derived View!D2" in warning and "Derived View!D3" in warning for warning in warnings)


def test_derived_bare_struct_is_preserved_and_requires_review(tmp_path):
    path = _derived_fixture(tmp_path / "d.xlsx")
    workbook = __import__("openpyxl").load_workbook(path)
    workbook["Derived View"]["D2"] = "STRUCT"
    workbook.save(path)

    document = dd.parse_mapping_document(path)

    assert document.layers[0].columns[0].bronze_type == "struct"
    assert any("HUMAN REVIEW REQUIRED" in warning for warning in document.layers[0].warnings)


def test_presented_intermediate_and_served_relations_keep_declared_case(tmp_path):
    document = dd.parse_mapping_document(_presented_fixture(
        tmp_path / "p.xlsx", presented_table="Dim_Campaign", view_table="dim_campaign"))
    assert [dd.relation_identity(layer)[2] for layer in document.layers] == ["Dim_Campaign", "dim_campaign"]


# --- mapping document composition (Task 3) ---

def test_presented_document_emits_one_canonical_spec_per_declared_relation(tmp_path):
    result = dd.run_mapping_document(
        str(_presented_fixture(tmp_path / "input.xlsx", presented_table="Dim_Campaign",
                               view_table="dim_campaign")),
        str(_template()), out_dir=str(tmp_path / "run"))

    assert [(item["relation"]["schema"], item["relation"]["table"])
            for item in result["outputs"]] == [
        ("Marketing_and_behaviour", "Dim_Campaign"),
        ("promotions_and_discounts", "dim_campaign"),
    ]
    assert all(cw.is_campaign_workbook(item["spec"]) for item in result["outputs"])
    assert result["input"]["kind"] == "presented"
    assert Path(result["manifest"]).exists()


def test_mapping_manifest_summarises_relation_scoped_proposals_and_reviews(tmp_path):
    source = _campaign_fixture(tmp_path / "campaign.xlsx")
    relation = dd.document_relations(dd.parse_mapping_document(str(source)))[0]
    relation_name = ".".join(filter(None, dd.relation_identity(relation)))
    proposal = dd.ReviewItem(
        "proposal", "TYPE_MISMATCH", "medium", "deterministic", "all", "Cleansed",
        "CreatedDateTime", "datetime", "timestamp", "", dd.Proposal(
            "CreatedDateTime", "timestamp", "RETYPE", "datetime", spec_type="datetime"),
        str(source), relation_name)
    review = dd.ReviewItem(
        "review", "HUMAN_REVIEW_REQUIRED", "medium", "deterministic", "all", "Cleansed",
        "", "", "", "ambiguous source", None, str(source), relation_name)

    result = dd.run_mapping_document(str(source), str(_template()), out_dir=str(tmp_path / "run"),
                                     review_items=[proposal, review])
    assert result["review_summary"] == {
        "proposal": 1, "human_review_required": 1, "deferred": 0,
        "accepted": 0, "rejected": 0,
    }
    assert result["status"] == "review_required"
    assert result["outputs"][0]["review_summary"] == result["review_summary"]

@pytest.mark.filterwarnings("ignore:Data Validation extension is not supported and will be removed:UserWarning")
def test_canonical_manifest_carries_relation_logic_outside_workbook_rows(tmp_path):
    result = dd.run_mapping_document(
        str(_presented_lineage_fixture(tmp_path / "input.xlsx")),
        str(_template()), out_dir=str(tmp_path / "run"))

    assert result["mapping_rows_parsed"] == result["mapping_rows_emitted"] == 2
    assert all(output["relation_logic"] for output in result["outputs"])
    workbook = __import__("openpyxl").load_workbook(result["outputs"][0]["spec"], data_only=False)
    rows = workbook["Source to Cleansed - Attributes"].iter_rows(values_only=True)
    assert not any(str(row[1] or "").startswith("__") for row in rows)


def test_layer_manifest_describes_legacy_campaign_template_truthfully(tmp_path):
    source = _presented_lineage_fixture(tmp_path / "input.xlsx")
    result = dd.run_mapping_document(
        str(source), str(_template()), out_dir=str(tmp_path / "run")
    )
    output = result["outputs"][0]
    assert "template_kind" not in output
    assert output["workbook_interface"] == "transition-v1"
    assert output["header_sheet"] == "Source to Cleansed - Header"
    assert output["attributes_sheet"] == "Source to Cleansed - Attributes"


def _two_relation_document_run(tmp_path):
    return dd.run_mapping_document(
        str(_presented_fixture(tmp_path / "input.xlsx", presented_table="Dim_Campaign",
                               view_table="dim_campaign")),
        str(_template()), out_dir=str(tmp_path / "run"))


@pytest.mark.filterwarnings("ignore:Data Validation extension is not supported and will be removed:UserWarning")
def test_apply_document_decisions_preserves_proposed_manifest_and_writes_reviewed_manifest(tmp_path):
    run = _two_relation_document_run(tmp_path)
    proposed = Path(run["manifest"])
    before = proposed.read_bytes()

    decisions = {"decisions": {}}
    reviewed = dd.apply_document_decisions(str(proposed), decisions)

    assert proposed.read_bytes() == before
    assert Path(reviewed["manifest"]).name == "reviewed.outputs.json"
    assert Path(reviewed["manifest"]).is_file()
    assert reviewed["source_manifest"] == str(proposed)
    assert reviewed["source_manifest_sha256"] == dd._sha256(str(proposed))
    assert reviewed["decision_ids"] == []
    assert len(reviewed["outputs"]) == 2
    assert all(Path(item["spec"]).exists() for item in reviewed["outputs"])
    assert all(item["decision_ids"] == [] for item in reviewed["outputs"])
    assert reviewed["review_summary"]["accepted"] == 0
    assert reviewed["review_summary"]["deferred"] == 0
    assert reviewed["status"] == "canonical_specs_ready"


def test_apply_document_decisions_resolves_specs_relative_to_manifest(tmp_path):
    run = _two_relation_document_run(tmp_path)
    proposed = Path(run["manifest"])
    payload = json.loads(proposed.read_text())
    for output in payload["outputs"]:
        output["spec"] = os.path.relpath(output["spec"], proposed.parent)
    proposed.write_text(json.dumps(payload))

    reviewed = dd.apply_document_decisions(str(proposed), {"decisions": {}})

    assert len(reviewed["outputs"]) == 2
    assert all(Path(output["spec"]).is_file() for output in reviewed["outputs"])


def _reviewable_document_run(tmp_path):
    template, source = _campaign_datetime_source(tmp_path)
    relation = dd.document_relations(dd.parse_mapping_document(str(source)))[0]
    relation_name = ".".join(filter(None, dd.relation_identity(relation)))
    accepted = dd.ReviewItem(
        "accepted-type", "TYPE_MISMATCH", "medium", "deterministic", "all", "Cleansed",
        "CreatedDateTime", "datetime", "timestamp", "", dd.Proposal(
            "CreatedDateTime", "timestamp", "RETYPE", "datetime",
            spec_name="CreatedDateTime", spec_type="datetime"), str(source), relation_name)
    deferred = dd.ReviewItem(
        "deferred-transform", "TRANSFORM_DRIFT", "medium", "deterministic", "all", "Cleansed",
        "CreatedDateTime", "", "to_timestamp(CreatedDateTime)", "review transform", None,
        str(source), relation_name)
    run = dd.run_mapping_document(str(source), str(template), out_dir=str(tmp_path / "run"),
                                  review_items=[accepted, deferred])
    decisions = {
        "review_fingerprint": run["review_fingerprint"],
        "source_manifest_sha256": dd._sha256(run["manifest"]),
        "decisions": {
            accepted.id: {"verdict": "accept"},
            deferred.id: {"verdict": "defer"},
        },
    }
    return run, decisions


def _reviewable_directory_run(tmp_path):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    source = _campaign_fixture(inputs / "campaign.xlsx")
    relation = dd.document_relations(dd.parse_mapping_document(str(source)))[0]
    relation_name = ".".join(filter(None, dd.relation_identity(relation)))
    item = dd.ReviewItem(
        "directory-review", "HUMAN_REVIEW_REQUIRED", "medium", "deterministic", "all", "Cleansed",
        "", "", "", "review source", None, str(source), relation_name)
    run = dd.run_mapping_directory(str(inputs), str(_template()), out_dir=str(tmp_path / "run"),
                                   review_items=[item])
    return run, {
        "review_fingerprint": run["review_fingerprint"],
        "source_manifest_sha256": dd._sha256(run["manifest"]),
        "decisions": {item.id: {"verdict": "defer"}},
    }


def test_replaying_same_document_decisions_is_idempotent(tmp_path):
    run, decisions = _reviewable_document_run(tmp_path)
    first = dd.apply_document_decisions(run["manifest"], decisions)
    first_bytes = Path(first["manifest"]).read_bytes()
    second = dd.apply_document_decisions(run["manifest"], decisions)
    assert Path(second["manifest"]).read_bytes() == first_bytes
    assert [Path(item["spec"]).read_bytes() for item in second["outputs"]] == [
        Path(item["spec"]).read_bytes() for item in first["outputs"]]


def test_document_rejection_keeps_current_value_and_records_note(tmp_path):
    run, decisions = _reviewable_document_run(tmp_path)
    decisions["decisions"]["accepted-type"] = {"verdict": "reject", "note": "source is correct"}
    reviewed = dd.apply_document_decisions(run["manifest"], decisions)
    output = reviewed["outputs"][0]["spec"]
    assert dd.parse_spec(output).columns[0].bronze_type == "datetime"
    assert "REJECTED" in _comments_for(output, "CreatedDateTime")
    assert "source is correct" in _comments_for(output, "CreatedDateTime")
    assert reviewed["review_summary"]["rejected"] == 1


def test_directory_decisions_write_one_reviewed_manifest_without_mutating_proposed(tmp_path):
    run, decisions = _reviewable_directory_run(tmp_path)
    proposed = Path(run["manifest"])
    before = proposed.read_bytes()
    reviewed = dd.apply_document_decisions(str(proposed), decisions)
    assert proposed.read_bytes() == before
    assert Path(reviewed["manifest"]).name == "reviewed.outputs.json"
    assert len(reviewed["outputs"]) == len(run["outputs"])


@pytest.mark.parametrize("defect", [
    "missing_fingerprint", "wrong_fingerprint", "missing_source_fingerprint",
    "wrong_source_fingerprint", "unknown_id",
])
def test_document_decisions_reject_stale_or_unknown_records(tmp_path, defect):
    run, decisions = _reviewable_document_run(tmp_path)
    if defect == "missing_fingerprint":
        decisions.pop("review_fingerprint")
    elif defect == "wrong_fingerprint":
        decisions["review_fingerprint"] = "stale"
    elif defect == "missing_source_fingerprint":
        decisions.pop("source_manifest_sha256")
    elif defect == "wrong_source_fingerprint":
        decisions["source_manifest_sha256"] = "stale"
    else:
        decisions["decisions"]["unknown-relation-scoped-id"] = {"verdict": "accept"}
    with pytest.raises(ValueError, match="fingerprint|finding ID"):
        dd.apply_document_decisions(run["manifest"], decisions)

@pytest.mark.filterwarnings("ignore:Data Validation extension is not supported and will be removed:UserWarning")
def test_apply_document_decisions_retains_relation_logic_in_sidecar_only(tmp_path):
    run = dd.run_mapping_document(
        str(_presented_lineage_fixture(tmp_path / "input.xlsx")),
        str(_template()), out_dir=str(tmp_path / "run"))

    reviewed = dd.apply_document_decisions(run["manifest"], {"decisions": {}})
    output = reviewed["outputs"][0]["spec"]
    workbook = __import__("openpyxl").load_workbook(output, data_only=False)
    rows = workbook["Source to Cleansed - Attributes"].iter_rows(values_only=True)
    assert not any(str(row[1] or "").startswith("__") for row in rows)
    assert reviewed["outputs"][0]["relation_logic"]


@pytest.mark.filterwarnings("ignore:Data Validation extension is not supported and will be removed:UserWarning")
def test_document_review_id_applies_its_fix_to_the_matching_canonical_workbook(tmp_path):
    template, source = _campaign_datetime_source(tmp_path)
    declared = dd.document_relations(dd.parse_mapping_document(str(source)))[0]
    relation_name = ".".join(filter(None, dd.relation_identity(declared)))
    item = dd.ReviewItem(
        "review-type", "TYPE_MISMATCH", "medium", "deterministic", "all", "", "CreatedDateTime",
        "datetime", "timestamp", "", dd.Proposal("CreatedDateTime", "timestamp", "RETYPE",
                                                       "type `datetime`", spec_name="CreatedDateTime",
                                                       spec_type="datetime"), str(source), relation_name)
    run = dd.run_mapping_document(str(source), str(template), out_dir=str(tmp_path / "run"), review_items=[item])

    reviewed = dd.apply_document_decisions(run["manifest"], {
        "review_fingerprint": run["review_fingerprint"],
        "source_manifest_sha256": dd._sha256(run["manifest"]), "decisions": {
        item.id: {"verdict": "accept"},
    }})

    assert dd.parse_spec(reviewed["outputs"][0]["spec"]).columns[0].bronze_type == "timestamp"
    assert reviewed["review_summary"]["accepted"] == 1
    assert reviewed["outputs"][0]["review_summary"]["accepted"] == 1
    assert reviewed["decision_ids"] == reviewed["outputs"][0]["decision_ids"] == [item.id]
    assert reviewed["status"] == "canonical_specs_ready"


def test_directory_coalesces_equal_relations_and_reports_conflicts(tmp_path):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    for name in ("first.xlsx", "second.xlsx", "conflict.xlsx"):
        _presented_fixture(inputs / name, presented_table="Dim_Campaign", view_table="dim_campaign")
    workbook = __import__("openpyxl").load_workbook(inputs / "conflict.xlsx")
    presented = workbook["Presented"]
    header = next(row for row in presented.iter_rows()
                  if any(cell.value == "Presented Data Type" for cell in row))
    type_column = next(cell.column for cell in header if cell.value == "Presented Data Type")
    first_mapping = next(row for row in range(header[0].row + 1, presented.max_row + 1)
                         if presented.cell(row, type_column).value)
    presented.cell(first_mapping, type_column).value = "Integer"
    workbook.save(inputs / "conflict.xlsx")

    result = dd.run_mapping_directory(str(inputs), str(_template()), out_dir=str(tmp_path / "run"))

    assert result["physical_documents"] == 3
    assert result["logical_documents"] == 2
    assert len(result["duplicates"]["coalesced"]) == 2
    assert result["conflicts"][0]["status"] == "human_review_required"
    assert "_2" not in json.dumps(result)


def test_directory_records_parse_failures_without_stopping(tmp_path):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    _presented_fixture(inputs / "valid.xlsx")
    (inputs / "broken.xlsx").write_text("not a workbook")

    result = dd.run_mapping_directory(str(inputs), str(_template()), out_dir=str(tmp_path / "run"))

    assert len(result["outputs"]) == 2
    assert result["failures"][0]["status"] == "failed"


def test_source_classification_ignores_calculated_sentinel():
    relation = dd.SpecTable("", "sales", "discount_share", "", "", [
        dd.SpecColumn("RecordDate", "", "RecordDate", "date", None, "", "", "", False,
                      [dd.SourceContribution("Calculated", "RecordDate")]),
        dd.SpecColumn("PROMOID", "", "PromotionID", "string", None, "", "", "", False,
                      [dd.SourceContribution("raw.discount_share", "PROMOID")]),
    ])

    dd._classify_sources([relation])

    assert relation.dependencies == []
    assert relation.external_sources == ["raw.discount_share"]


def test_sql_view_sources_ignore_cte_names():
    views = dd._parse_view_file("""
CREATE OR REPLACE VIEW served.event AS
WITH filtered AS (SELECT id FROM raw.events)
SELECT filtered.id, lookup.name
FROM filtered
LEFT JOIN raw.lookup AS lookup ON filtered.id = lookup.id
""")

    assert views["served.event"].source_tables == ["raw.lookup", "raw.events"]


def test_directory_with_parse_failure_is_incomplete_but_preserves_successes(tmp_path):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    _presented_fixture(inputs / "valid.xlsx", presented_table="Dim_Campaign",
                       view_table="dim_campaign")
    (inputs / "invalid.xlsx").write_bytes(b"not an xlsx")
    result = dd.run_mapping_directory(str(inputs), str(_template()), out_dir=str(tmp_path / "run"))
    assert result["status"] == "incomplete"
    assert len(result["outputs"]) == 2
    assert result["failures"][0]["path"].endswith("invalid.xlsx")


def test_directory_browser_download_copies_are_one_semantic_document(tmp_path):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    for suffix in ("", " (1)", " (2)"):
        path = _presented_fixture(
            inputs / f"Nucleus Presented Mapping - marketing_and_behaviour.dim_campaign{suffix}.xlsx",
            presented_table="Dim_Campaign", view_table="ignored")
        workbook = __import__("openpyxl").load_workbook(path)
        presented = workbook["Presented"]
        header = next(row for row in presented.iter_rows()
                      if any(cell.value == "View Layer Table Name" for cell in row))
        presented_schema_column = next(cell.column for cell in header
                                       if cell.value == "Presented Database Schema Name")
        table_column = next(cell.column for cell in header if cell.value == "View Layer Table Name")
        schema_column = next(cell.column for cell in header if cell.value == "View Layer Database Schema")
        for row in range(header[0].row + 1, presented.max_row + 1):
            presented.cell(row, presented_schema_column).value = "nucleus"
            presented.cell(row, table_column).value = None
            presented.cell(row, schema_column).value = None
        workbook.save(path)

    result = dd.run_mapping_directory(str(inputs), str(_template()), out_dir=str(tmp_path / "run"))
    relations = [(output["relation"]["schema"], output["relation"]["table"])
                 for output in result["outputs"]]

    assert result["physical_documents"] == 3
    assert result["logical_documents"] == 1
    assert relations.count(("marketing_and_behaviour", "dim_campaign")) == 1
    assert len(result["outputs"]) == 2
    assert any(len(item["sources"]) == 3 for item in result["duplicates"]["coalesced"])


def test_directory_manifest_accounts_for_every_mapping_row(tmp_path):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    _presented_fixture(inputs / "input.xlsx")

    result = dd.run_mapping_directory(str(inputs), str(_template()), out_dir=str(tmp_path / "run"))
    persisted = json.loads(Path(result["manifest"]).read_text())

    assert result["mapping_rows_parsed"] == result["mapping_rows_emitted"]
    assert persisted["mapping_rows_parsed"] == persisted["mapping_rows_emitted"]
    assert result["mapping_rows_emitted"] == sum(output["mapping_rows"] for output in result["outputs"])


def test_directory_resolves_matching_contributors_without_mutating_lineage(tmp_path, monkeypatch):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    names = ["campaign.xlsx", "canvas.xlsx", "fact.xlsx", "served.xlsx"]
    for name in names:
        (inputs / name).write_text(name)

    def relation(schema, table, contributors=(), dependencies=()):
        column = dd.SpecColumn(
            "id", "", "id", "string", None, "", "", "", False,
            [dd.SourceContribution(item, "id") for item in contributors],
        )
        return dd.SpecTable("", schema, table, "", "", [column], dependencies=list(dependencies))

    documents = {
        "campaign.xlsx": dd.DimensionSpec([relation("nucleus", "Dim_Campaign",
                                                     ["NUCLEUS.dim_campaign"])]),
        "canvas.xlsx": dd.DimensionSpec([relation("nucleus", "dim_canvas")]),
        "fact.xlsx": dd.DimensionSpec([relation(
            "marketing", "fact", ["nucleus.dim_campaign", "NUCLEUS.DIM_CANVAS", "external.table"])]),
        "served.xlsx": dd.DimensionSpec([relation(
            "marketing", "served", ["nucleus.Dim_Campaign"], ["external.Upstream"])]),
    }
    monkeypatch.setattr(dd, "parse_mapping_document",
                        lambda path: documents[Path(path).name])
    written = []

    def capture_write(source, document, relations, template, out_dir, filename, review_items=(),
                      corrected_specs=(), code_resolution=None):
        item = relations[0]
        written.append(item)
        return {"outputs": [{"relation": {"catalog": item.catalog, "schema": item.schema,
                                             "table": item.table},
                                  "dependencies": list(item.dependencies),
                                  "external_sources": list(item.external_sources), "mapping_rows": 0}],
                "mapping_rows_parsed": 0, "mapping_rows_emitted": 0}

    monkeypatch.setattr(dd, "_write_mapping_manifest", capture_write)
    result = dd.run_mapping_directory(str(inputs), "template.xlsx", out_dir=str(tmp_path / "run"))
    by_table = {output["relation"]["table"]: output for output in result["outputs"]}

    assert by_table["Dim_Campaign"]["dependencies"] == []
    assert by_table["Dim_Campaign"]["external_sources"] == ["NUCLEUS.dim_campaign"]
    assert by_table["fact"]["dependencies"] == ["nucleus.Dim_Campaign", "nucleus.dim_canvas"]
    assert by_table["served"]["dependencies"] == ["nucleus.Dim_Campaign"]
    assert written[0].columns[0].contributors[0].relation == "NUCLEUS.dim_campaign"


def test_single_document_derived_mapping_keeps_dependencies_conservative(tmp_path):
    source = _derived_union_fixture(tmp_path / "derived.xlsx")

    result = dd.run_mapping_document(str(source), str(_template()), out_dir=str(tmp_path / "run"))

    assert result["outputs"][0]["dependencies"] == []


@pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")
def test_cli_composition_suppresses_only_openpyxl_data_validation_warning(tmp_path, monkeypatch):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    source = _campaign_fixture(inputs / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx")
    _add_extension_validation(
        source, "R4:R4", uri="{CCE6A557-97BC-4B89-ADB6-D9C93CAAB3DF}")

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        result = dd.run_mapping_directory(str(inputs), str(_template()), out_dir=str(tmp_path / "run"))
    assert not result["failures"]

    original_read_excel = pd.read_excel

    def warn_then_read(*args, **kwargs):
        warnings.warn("different workbook warning", UserWarning)
        return original_read_excel(*args, **kwargs)

    monkeypatch.setattr(pd, "read_excel", warn_then_read)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        result = dd.run_mapping_directory(str(inputs), str(_template()), out_dir=str(tmp_path / "other-run"))
    assert result["failures"][0]["error"] == "different workbook warning"


@pytest.mark.parametrize(("target", "field_count"), [
    ("dim_campaign_canvas_bqui", 27),
    ("dim_campaign_canvas_conversion_behaviour_bqui", 17),
    ("dim_campaign_canvas_tag_bqui", 11),
    ("fact_campaign_customer_event_conversion_aggregate_bqui", 27),
    ("fact_campaign_event_aggregate_bqui", 36),
    ("fact_campaign_event_conversion_aggregate_bqui", 28),
])
def test_derived_audited_targets_keep_declared_identity_and_fields(tmp_path, target, field_count):
    document = dd.parse_mapping_document(_derived_data_asset_fixture(
        tmp_path / f"Nucleus Derived Mapping - s.{target}.xlsx",
        delivered_table=target,
        field_count=field_count,
    ))
    relation = document.layers[0]
    assert dd.relation_identity(relation) == ("", "marketing_and_behaviour", target)
    assert relation.data_asset == "Campaign"
    assert relation.update_frequency == "DAILY"
    assert relation.materialization == "table"
    assert len(relation.columns) == field_count


@pytest.mark.parametrize(("raw_value", "expected"), [
    (True, "table"),
    ("True", "table"),
    (False, "view"),
    ("False", "view"),
    ("", "view"),
])
def test_derived_materialised_value_normalises_to_contract_materialization(tmp_path, raw_value, expected):
    path = _derived_data_asset_fixture(tmp_path / "derived.xlsx", delivered_table="derived_target")
    workbook = __import__("openpyxl").load_workbook(path)
    workbook["Base Object to Table Mapping"]["E5"] = raw_value
    workbook.save(path)

    relation = dd.parse_mapping_document(path).layers[0]

    assert relation.materialization == expected
    assert any(item.column == "E" and item.row == 5 for item in relation.provenance)


def test_derived_mapping_without_materialisation_header_defaults_to_view(tmp_path):
    path = _derived_fixture(tmp_path / "derived-without-materialisation.xlsx")
    workbook = __import__("openpyxl").load_workbook(path)
    workbook["Base Object to Table Mapping"].delete_cols(3)
    workbook.save(path)

    relation = dd.parse_mapping_document(path).layers[0]

    assert relation.materialization == "view"
    assert {item.column for item in relation.provenance} == {"A", "B"}


@pytest.mark.skipif(not Path("/Users/eoin/Downloads/kf_campaigns").is_dir(),
                    reason="optional read-only campaign corpus is absent")
def test_real_campaign_corpus_acceptance(tmp_path):
    result = dd.run_mapping_directory(
        "/Users/eoin/Downloads/kf_campaigns", str(_template()), out_dir=str(tmp_path / "run"))
    snapshot = json.loads((Path(__file__).parent / "fixtures/production_corpus_snapshot.json").read_text())
    assert _corpus_shape(result) == snapshot
    relations = {(output["relation"]["catalog"], output["relation"]["schema"],
                  output["relation"]["table"]) for output in result["outputs"]}
    required = {
        ("", "nucleus", "Dim_Campaign"),
        ("", "marketing_and_behaviour", "dim_campaign"),
        ("", "nucleus", "Dim_Campaign_Tag"),
        ("", "marketing_and_behaviour", "dim_campaign_tag"),
    }

    assert (result["physical_documents"], result["logical_documents"], len(result["outputs"])) == (49, 47, 59)
    assert not result["failures"]
    assert not result["conflicts"]
    assert all(cw.is_campaign_workbook(output["spec"]) for output in result["outputs"])
    assert required <= relations
    assert len(relations) == 59
    assert result["mapping_rows_parsed"] == result["mapping_rows_emitted"] == 1147

    derived_outputs = [output for output in result["outputs"]
                       if output["relation"]["table"].endswith("_bqui")]
    assert len(derived_outputs) == 6
    assert [output["relation"]["table"] for output in derived_outputs
            if output["materialization"] == "table"] == ["fact_campaign_event_aggregate_bqui"]
    assert sum(output["materialization"] == "view" for output in derived_outputs) == 5

    presented_tables = {
        "Dim_Device", "Fact_Campaign_Event", "dim_campaign", "dim_campaign_conversion_behaviour",
        "dim_campaign_message_variation", "dim_campaign_tag", "dim_canvas",
        "dim_canvas_conversion_behaviour", "dim_canvas_step", "dim_canvas_step_sequence",
        "dim_canvas_tag", "dim_canvas_variation",
    }
    presented_outputs = [output for output in result["outputs"]
                        if output["relation"]["table"] in presented_tables
                        and output["relation"]["schema"] in {
                            "marketing_and_behaviour", "marketing_and_behaviour_pii"}]
    assert len(presented_outputs) == 12
    assert all(output["dependencies"] for output in presented_outputs)

    event_aggregate = next(output for output in result["outputs"]
                            if output["relation"]["table"] == "fact_campaign_event_aggregate_bqui")
    assert {dependency.casefold() for dependency in event_aggregate["dependencies"]} == {
        "nucleus.dim_campaign", "nucleus.dim_canvas", "nucleus.dim_device",
    }
    assert "nucleus.fact_campaign_event" not in {
        dependency.casefold() for dependency in event_aggregate["dependencies"]}
    pii_fact = next(output for output in result["outputs"]
                    if output["relation"]["schema"] == "marketing_and_behaviour_pii"
                    and output["relation"]["table"] == "Fact_Campaign_Event")
    assert "nucleus.fact_campaign_event" not in {
        dependency.casefold() for dependency in pii_fact["dependencies"]}


def _corpus_shape(result):
    materializations = Counter(output["materialization"] for output in result["outputs"])
    return {
        "schema_version": 1,
        "physical_documents": result["physical_documents"],
        "logical_documents": result["logical_documents"],
        "relation_count": len(result["outputs"]),
        "mapping_rows": result["mapping_rows_emitted"],
        "materializations": dict(sorted(materializations.items())),
    }


def test_checked_in_corpus_shape_is_customer_scrubbed():
    snapshot = json.loads((Path(__file__).parent / "fixtures/production_corpus_snapshot.json").read_text())
    assert snapshot == {
        "schema_version": 1, "physical_documents": 49, "logical_documents": 47,
        "relation_count": 59, "mapping_rows": 1147,
        "materializations": {"table": 1, "view": 58},
    }


def test_derived_declared_asset_wins_for_audited_filename_mismatch(tmp_path):
    document = dd.parse_mapping_document(_derived_fixture(
        tmp_path / "Nucleus Derived Mapping - marketing_and_behaviour.dim_campaign_canvas_conversion_bqui.xlsx",
        delivered_table="dim_campaign_canvas_conversion_behaviour_bqui",
    ))
    assert dd.relation_identity(document.layers[0])[2] == "dim_campaign_canvas_conversion_behaviour_bqui"
    assert any("HUMAN REVIEW REQUIRED" in warning for warning in document.layers[0].warnings)


def test_cleansed_declared_identity_wins_and_filename_mismatch_requires_review(tmp_path):
    path = _cleansed_fixture(tmp_path / "Nucleus Cleansed Mapping - Fivetran.filename_schema.filename_table.xlsx")
    workbook = __import__("openpyxl").load_workbook(path)
    header = workbook["Source to Cleansed - Header"]
    header["B9"], header["C9"] = "declared_schema", "declared_table"
    workbook.save(path)

    document = dd.parse_mapping_document(path)

    assert dd.relation_identity(document.layers[0]) == ("", "declared_schema", "declared_table")
    assert any("HUMAN REVIEW REQUIRED" in warning for warning in document.layers[0].warnings)


def test_presented_declared_identity_mismatch_requires_review(tmp_path):
    document = dd.parse_mapping_document(_presented_fixture(
        tmp_path / "Nucleus Presented Mapping - wrong_schema.wrong_table.xlsx"))

    assert dd.relation_identity(document.layers[1]) == ("", "promotions_and_discounts", "Dim_Promotion_Product")
    assert any("HUMAN REVIEW REQUIRED" in warning for warning in document.layers[1].warnings)


def test_derived_catalog_and_case_mismatch_require_review(tmp_path):
    path = _derived_catalog_fixture(
        tmp_path / "Nucleus Derived Mapping - marketing_and_behaviour.Dim_Campaign.xlsx",
        "Marketing_and_behaviour")

    document = dd.parse_mapping_document(path)

    assert dd.relation_identity(document.layers[0]) == ("main", "Marketing_and_behaviour", "Dim_Campaign")
    assert any("HUMAN REVIEW REQUIRED" in warning for warning in document.layers[0].warnings)


def test_derived_catalog_with_matching_filename_does_not_require_review(tmp_path):
    document = dd.parse_mapping_document(_derived_catalog_fixture(
        tmp_path / "Nucleus Derived Mapping - marketing_and_behaviour.Dim_Campaign.xlsx",
        "marketing_and_behaviour"))

    assert dd.relation_identity(document.layers[0]) == ("main", "marketing_and_behaviour", "Dim_Campaign")
    assert not any("filename target" in warning for warning in document.layers[0].warnings)


def test_derived_promoted_definition_updates_conflict_provenance(tmp_path):
    warnings = dd.parse_mapping_document(
        _derived_promoted_definition_fixture(tmp_path / "d.xlsx", conflict_type="INTEGER")).layers[0].warnings

    assert any("Derived View!D3" in warning and "Derived View!D4" in warning for warning in warnings)

def _presented_df():
    header = {2: "Presented Field Name", 3: "Presented Data Type", 4: "Presented Key (PK or FK)",
              5: "Presented Layer table name of FK", 6: "Presented Nullable", 7: "Transformation Logic",
              8: "Presented Database Schema Name", 9: "Presented Table Name",
              10: "View Layer Database Schema", 11: "View Layer Field Name", 12: "View Layer Data Type",
              13: "View Layer Nullable", 14: "View Layer Table Name"}
    r1 = {2: "DimPromotionKey", 3: "Bigint", 4: "FK", 5: "Dim_Promotion", 6: "False", 7: "--",
          8: "Marketing_and_behaviour", 9: "dim_promotion_product",
          10: "promotions_and_discounts", 11: "DimPromotionKey", 12: "Bigint", 13: "False",
          14: "Dim_Promotion_Product"}
    r2 = {2: "ProductCategoryID", 3: "String", 4: "FK", 5: "Dim_ProductCategory", 6: "True", 7: "--",
          8: "Marketing_and_behaviour", 9: "dim_promotion_product",
          10: "promotions_and_discounts", 11: "ProductCategoryID", 12: "String", 13: "True",
          14: "Dim_Promotion_Product"}
    rows = [{}, {}, header, r1, r2]
    return pd.DataFrame([[r.get(i) for i in range(15)] for r in rows])


def _base_object_df():
    header = {0: "Base Object Schema", 1: "Base Object File/Table Name", 2: "Join Type",
              3: "Join Condition", 4: "Where Clause"}
    r1 = {0: "Cleansed", 1: "ATG.dcs_discount_promo"}
    r2 = {0: "Cleansed", 1: "SAPECC.WAKR", 2: "LEFT OUTER JOIN", 3: "a.PromotionID = b.PromotionID"}
    rows = [{}, {}, {}, {}, header, r1, r2]
    return pd.DataFrame([[r.get(i) for i in range(5)] for r in rows])


def test_presented_columns_two_layers():
    df = _presented_df()
    schema_p, table_p, cols_p = dd._presented_columns(df, "Presented")
    schema_v, table_v, cols_v = dd._presented_columns(df, "View")
    assert (schema_p, table_p) == ("Marketing_and_behaviour", "dim_promotion_product")
    assert (schema_v, table_v) == ("promotions_and_discounts", "Dim_Promotion_Product")
    by_p = {c.bronze_field: c for c in cols_p}
    assert by_p["DimPromotionKey"].cdc_role == "FK"
    assert by_p["DimPromotionKey"].source_field == "Dim_Promotion"   # FK target dim
    assert by_p["ProductCategoryID"].bronze_type == "string"


def _integrated_df():
    header = {12: "Integrated Field Name", 14: "Integrated\nData Type", 20: "Transformation Logic"}
    r1 = {12: "DimProductKey", 14: "Bigint", 20: "XxHash64(COALESCE(ProductEAN, ProductCategoryID))"}
    contributor = {2: "WAKP_tr", 3: "PromotionID"}     # blank Integrated Field Name -> ignored
    r2 = {12: "PromotionID", 14: "String", 20: "--"}   # passthrough, no real logic
    rows = [{}, {}, header, r1, contributor, r2]
    return pd.DataFrame([[r.get(i) for i in range(21)] for r in rows])


def test_integrated_columns_capture_transform_logic():
    cols = {c.bronze_field: c for c in dd._integrated_columns(_integrated_df())}
    assert cols["DimProductKey"].transform_text.startswith("XxHash64")
    assert cols["PromotionID"].transform_text == ""      # "--" normalises to empty (passthrough)
    assert "WAKP_tr" not in cols                          # contributor row (blank field name) skipped


def test_integrated_columns_keep_qualified_contributors_and_metadata():
    header = {
        1: "Base Object Schema Name (Optional)",
        2: "Base Object File/Table Name/(Source System.Table Name)",
        3: "Base Object Field Name",
        11: "Integrated Table Name",
        12: "Integrated Field Name",
        14: "Integrated/Data Type",
        17: "Integrated/Key/(PK or FK)",
        18: "Integrated/Nullable/(TRUE/FALSE)",
        19: "Integrated PII/(TRUE/FALSE/ INDIRECT)",
        20: "Transformation Logic",
        22: "DQ Validation Rule(s)",
    }
    rows = [
        {}, {}, header,
        {1: "Temporary Table", 2: "Campaign", 3: "CampaignId", 11: "Dim_Campaign",
         12: "CampaignKey", 14: "Bigint", 17: "PK", 18: "False", 19: "False",
         20: "xxhash64(CampaignId)", 22: "F: Not Null"},
        {1: "Temporary Table", 2: "Campaign", 3: "Campaign", 11: "Dim_Campaign",
         12: "CampaignKey", 14: "Bigint", 17: "PK", 18: "False", 19: "False",
         20: "xxhash64(Campaign)", 22: "F: Not Null"},
    ]
    df = pd.DataFrame([[row.get(i) for i in range(23)] for row in rows])

    columns = dd._integrated_columns(df)

    assert len(columns) == 1
    column = columns[0]
    assert column.cdc_role == "PK"
    assert column.nullable is False
    assert column.pii == "False"
    assert column.dq_rule == "F: Not Null"
    assert [(item.relation, item.source_field, item.transform) for item in column.contributors] == [
        ("Temporary Table.Campaign", "CampaignId", "xxhash64(CampaignId)"),
        ("Temporary Table.Campaign", "Campaign", "xxhash64(Campaign)"),
    ]


def test_base_object_joins():
    joins = dd._base_object_joins(_base_object_df())
    types = {j.join_type for j in joins}
    assert "left" in types                         # "LEFT OUTER JOIN" -> canonical "left"
    assert any(j.source_table == "SAPECC.WAKR" for j in joins)


def _base_object_df_bannered():
    header = {0: "Base Object Schema", 1: "Base Object File/Table Name\n(Source System.Table Name)",
              2: "Join Type", 3: "Join Condition", 4: "Where Clause",
              5: "B&Q UK\n(TRUE / FALSE)", 6: "Castorama France\n(TRUE / FALSE)",
              7: "Castorama Poland\n(TRUE / FALSE)"}
    r1 = {0: "Cleansed", 1: "ATG.dcs_discount_promo", 5: "True", 6: "True", 7: "False"}
    r2 = {0: "Cleansed", 1: "SAPECC.MARA", 2: "LEFT OUTER JOIN", 3: "x=y",
          5: "True", 6: "True", 7: "True"}
    rows = [{}, {}, {}, {}, header, r1, r2]
    return pd.DataFrame([[r.get(i) for i in range(8)] for r in rows])


def test_base_object_joins_parses_banner_flags():
    by = {j.source_table: j for j in dd._base_object_joins(_base_object_df_bannered())}
    assert by["ATG.dcs_discount_promo"].banner_flags["B&Q UK"] is True
    assert by["ATG.dcs_discount_promo"].banner_flags["Castorama Poland"] is False
    assert by["SAPECC.MARA"].banner_flags["Castorama Poland"] is True


def test_base_object_joins_no_banner_cols_gives_empty_flags():
    assert all(j.banner_flags == {} for j in dd._base_object_joins(_base_object_df()))


def test_base_object_joins_stops_at_presented_and_view_sections():
    rows = [
        {}, {}, {}, {},
        {0: "Base Object Schema", 1: "Base Object Table", 2: "Join Type"},
        {0: "Cleansed", 1: "real.source"},
        {0: "Presented table delivered by this design"},
        {0: "Table Name", 1: "fake.presented", 2: "LEFT OUTER JOIN"},
        {0: "Views delivered by this design"},
        {0: "Table Name", 1: "fake.view", 2: "LEFT OUTER JOIN"},
    ]
    df = pd.DataFrame([[row.get(i) for i in range(3)] for row in rows])

    assert [join.source_table for join in dd._base_object_joins(df)] == ["real.source"]


def test_base_object_joins_preserves_relation_logic_labels():
    rows = [
        {}, {}, {}, {},
        {0: "Base Object Schema", 1: "Base Object File/Table Name", 2: "Pre-Join Source Transformation",
         3: "Join Type", 4: "Join Condition", 5: "Where Clause",
         6: "Post-Join Temporary Table Name"},
        {0: "Cleansed", 1: "raw.Campaign", 2: "SELECT * FROM raw.Campaign", 5: "rn = 1", 6: "Campaign"},
        {0: "Nucleus", 1: "History.Event", 3: "FULL OUTER JOIN", 4: "a.id = b.id", 6: "historical"},
        {0: "Presented table delivered by this design"},
    ]
    df = pd.DataFrame([[row.get(i) for i in range(7)] for row in rows])

    joins = dd._base_object_joins(df)

    assert joins[0].source_schema == "Cleansed"
    assert joins[0].source_transform == "SELECT * FROM raw.Campaign"
    assert joins[0].temporary_name == "Campaign"
    assert joins[0].where_clause == "rn = 1"
    assert joins[1].join_type == "full"
    assert joins[1].join_condition == "a.id = b.id"
    assert joins[1].temporary_name == "historical"
    assert joins[0].provenance


# --- Dimension support: join AST extraction ---

JOIN_PY = '''
from pyspark.sql.functions import col
def transform(a, b, c):
    d = a.join(b.alias('b'), col('a.k') == col('b.k'), 'left')
    e = d.join(c.alias('c'), (col('a.k') == col('c.k')), 'anti')
    f = e.join(b.alias('b2'), col('a.k') == col('b2.k'))          # default inner
    return f.unionByName(a, allowMissingColumns=True)
'''


def test_extract_joins():
    js = dd._extract_joins(JOIN_PY)
    types = [j.join_type for j in js]
    assert "left" in types
    assert "anti" in types
    assert "inner" in types          # default when how omitted
    assert "union" in types
    left = [j for j in js if j.join_type == "left"][0]
    assert "a.k" in left.condition and "b" in left.aliases


# --- Dimension support: target extract_code + union ---

def test_extract_code_target_dimension():
    ct = dd.extract_code(os.path.join(FIX, "dim_mini.pipeline.yml"), repo_root=FIX)
    by = {c.bronze_field: c for c in ct.columns}
    assert by["DimMiniKey"].bronze_type == "bigint"        # from schema.columns (authoritative)
    assert "WAKR_promotions_v2" in ct.source_tables        # from sources: !include basename
    assert any(j.join_type == "left" for j in ct.joins)    # from the transform Python


def test_union_merges_joins_and_sources():
    a = dd.extract_code(os.path.join(FIX, "dim_mini.pipeline.yml"), repo_root=FIX)
    u = dd.union_code_tables([a, a])
    assert "WAKR_promotions_v2" in u.source_tables
    assert len(u.joins) >= 1


# --- Dimension support: source-set + join-type diff ---

def test_norm_table():
    assert dd._norm_table("SAPECC.WAKR") == dd._norm_table("WAKR_promotions_v2") == "wakr"
    assert dd._norm_table("ATG.dcs_discount_promo") == "dcs_discount_promo"
    assert dd._norm_table("-- inline SQL\nSELECT x") == ""       # inline SQL not a table


def _recording_client():
    """Fake LLM client that records the spec text it was asked about; always votes 'different'."""
    calls = []
    def fake(spec, code):
        calls.append(spec)
        return {"verdict": "different", "reason": "x"}
    return calls, fake


def test_transform_unverified_when_code_expr_empty():
    spec = dd.SpecTable("", "", "", "", "",
        [dd.SpecColumn("", "", "X", "string", None, "", "", "compute a hash of things", False)], layer="Integrated")
    code = dd.CodeTable("D", ["m"], "", [dd.CodeColumn("", "X", "string", "")])   # X exists, no expr captured
    calls = []
    def fake(s, e):
        calls.append(s)
        return {"verdict": "different", "reason": "x"}
    out = dd.apply_transform_checks(spec, code, fake, {})
    assert calls == []                                       # never asked the LLM against nothing
    assert [d.kind for d in out] == ["TRANSFORM_UNVERIFIED"]
    assert out[0].severity == "low" and "[Integrated]" in out[0].note


def test_agent_resolves_unverified_from_source():
    """In --agent mode an uncaptured column is NOT a dead end: it becomes a resolve-from-source
    judgment pointing at the transform files, then merges to same/TRANSFORM_DRIFT on re-run."""
    spec = dd.SpecTable("", "", "", "", "",
        [dd.SpecColumn("", "", "X", "string", None, "", "", "compute a hash of things", False)], layer="Integrated")
    code = dd.CodeTable("D", ["m"], "", [dd.CodeColumn("", "X", "string", "")],
                        source_module_paths=["/repo/kingfisher/transforms/dim_x.py"])
    pending = []
    client = dd.make_agent_client(pending)
    cache = {}

    # Run 1: no UNVERIFIED row; instead a pending judgment naming the source file.
    assert dd.apply_transform_checks(spec, code, client, cache) == []
    assert len(pending) == 1
    assert "dim_x.py" in pending[0]["code"] and "compute a hash" in pending[0]["spec"]

    # Agent reads the file, votes 'different' -> merges to TRANSFORM_DRIFT on re-run.
    cache[pending[0]["key"]] = {"verdict": "different", "reason": "code passes X through unchanged"}
    out = dd.apply_transform_checks(spec, code, client, cache)
    assert [d.kind for d in out] == ["TRANSFORM_DRIFT"] and out[0].column == "X"


def test_resolve_pending_via_query_caches_confident_skips_unsure():
    """Hybrid Part 1: parallel fan-out caches same/different, leaves unsure uncached so it becomes the
    agent's residue. cache_only render client then returns unsure only for that residue."""
    pending = [
        {"key": "k_same", "spec": "cast to int", "code": "col('x').cast('int')"},
        {"key": "k_unsure", "spec": "hash key", "code": "(no expression captured ...)"},
    ]
    def fake_endpoint(spec, code):
        return {"verdict": "unsure", "reason": "deep"} if "no expression" in code else {"verdict": "same", "reason": "ok"}
    cache = {}
    resolved, queried = dd.resolve_pending_via_query(pending, cache, fake_endpoint, concurrency=4)
    assert queried == 2 and resolved == 1
    assert cache["k_same"]["verdict"] == "same" and "k_unsure" not in cache   # unsure stays uncached

    residue = [p for p in pending if p["key"] not in cache]
    assert [p["key"] for p in residue] == ["k_unsure"]                        # exactly the residue
    render = dd.make_cache_only_client()
    assert render("hash key", "(no expression captured ...)")["verdict"] == "unsure"
    assert render.model_id == "agent:genie-code"                             # shares the collect key namespace


def test_databricks_sql_ai_query_requires_profile_and_warehouse(monkeypatch):
    from databricks.sdk.service.sql import StatementState
    clients, statements = [], []

    class FakeStatementExecution:
        def execute_statement(self, **kwargs):
            statements.append(kwargs)
            return types.SimpleNamespace(
                status=types.SimpleNamespace(state=StatementState.SUCCEEDED, error=None),
                result=types.SimpleNamespace(data_array=[[
                    '{"verdict":"same","reason":"equivalent"}', None]]),
            )

    class FakeWorkspaceClient:
        def __init__(self, **kwargs):
            clients.append(kwargs)
            self.statement_execution = FakeStatementExecution()

    monkeypatch.setattr("databricks.sdk.WorkspaceClient", FakeWorkspaceClient)

    with pytest.raises(ValueError, match="profile"):
        dd.make_sql_ai_query_client(None, "warehouse")
    with pytest.raises(ValueError, match="warehouse ID"):
        dd.make_sql_ai_query_client("campaign-demo", "")
    with pytest.raises(ValueError, match="endpoint name"):
        dd.make_sql_ai_query_client("campaign-demo", "warehouse", "bad'endpoint")
    client = dd.make_sql_ai_query_client("campaign-demo", "warehouse")
    assert client("cast to int", "col('x').cast('int')")["verdict"] == "same"
    assert clients == [{"profile": "campaign-demo"}]
    assert statements[0]["warehouse_id"] == "warehouse"
    assert "ai_query(" in statements[0]["statement"]
    assert "response.result" in statements[0]["statement"]
    assert "serving_endpoints" not in statements[0]["statement"]
    assert statements[0]["parameters"][0].name == "prompt"

    dd.make_sql_ai_query_client(None, "warehouse", ambient=True)
    assert clients[-1] == {}


def test_parallel_sql_ai_cli_requires_explicit_profile(tmp_path, capsys):
    source = _campaign_fixture(tmp_path / "source.xlsx")

    with pytest.raises(SystemExit) as error:
        dd.main([str(source), "--repo", FIX, "--compatibility-report", "--agent", "--concurrency", "2"])

    assert error.value.code == 2
    assert "--concurrency > 1 requires --profile or --ambient-workspace-auth" in capsys.readouterr().err


def test_databricks_sql_cli_requires_warehouse(tmp_path, capsys):
    source = _campaign_fixture(tmp_path / "source.xlsx")

    with pytest.raises(SystemExit) as error:
        dd.main([str(source), "--repo", FIX, "--profile", "campaign-demo"])

    assert error.value.code == 2
    assert "Databricks SQL ai_query requires --warehouse-id" in capsys.readouterr().err


def test_serverless_notebook_uses_ambient_workspace_auth():
    notebook = Path("drift_detector_notebook.py").read_text()
    job = Path("resources/spec_drift_detector.job.yml").read_text()

    assert "WorkspaceClient()" in notebook
    assert "WorkspaceClient(profile=" not in notebook
    assert '"--profile", profile' not in notebook
    assert '"--warehouse-id", dbutils.widgets.get("warehouse_id")' in notebook
    assert "- name: profile" not in job
    assert "- name: warehouse_id" in job
    assert "- name: campaign_template" in job
    assert 'campaign_template: "{{job.parameters.campaign_template}}"' in job


def test_native_review_notebook_records_source_manifest_fingerprint():
    notebook_builder = Path("build_review_notebook.py").read_text()

    assert '"source_manifest_sha256": dd._sha256(mapping_manifest)' in notebook_builder
    assert '"source_manifest_sha256": review_data["source_manifest_sha256"]' in notebook_builder


def test_branch_for_system_splits_bundled_logic():
    text = "//ATG if a then X\n//SAP if DiscountOfferTypeCode then Y"
    atg, sap = dd._branch_for_system(text, "ATG"), dd._branch_for_system(text, "SAP")
    assert "X" in atg and "Y" not in atg
    assert "Y" in sap and "X" not in sap
    assert dd._branch_for_system("single branch, no markers", "SAP") == "single branch, no markers"


def test_apply_transform_checks_uses_banner_branch():
    spec = dd.SpecTable("", "", "", "", "", [dd.SpecColumn("", "", "DiscountType", "string", None, "", "",
        "//ATG map percentOff to Percentage\n//SAP when DiscountOfferTypeCode='03' then Value", False)],
        layer="Integrated")
    code = dd.CodeTable("D", ["m"], "",
        [dd.CodeColumn("", "DiscountType", "string", "when(DiscountOfferTypeCode=='03','Value')")])
    seen = []
    def fake(s, e):
        seen.append(s)
        return {"verdict": "same", "reason": ""}
    dd.apply_transform_checks(spec, code, fake, {}, label="sap")
    assert len(seen) == 1 and "DiscountOfferTypeCode" in seen[0] and "percentOff" not in seen[0]   # SAP branch only


def test_join_condition_checks_skip_inline_rows():
    calls, fake = _recording_client()
    ds = dd.DimensionSpec(layers=[], joins=[
        dd.SpecJoin("ATG.dcs_cat_chldprd", "left", "a.x = b.y", ""),          # resolvable -> checked
        dd.SpecJoin("--extn\nSELECT ...", "left", "coalesce(a) = tr.SKUID", ""),  # inline -> skipped
    ], integrated=[])
    code = dd.CodeTable("D", ["m"], "", [], source_tables=[], joins=[dd.CodeJoin("left", "a.x=b.y", [])])
    out = dd._join_condition_checks(ds, code, fake, {})
    assert calls == ["a.x = b.y"]                    # only the resolvable row reached the LLM
    assert all(d.kind == "JOIN_CONDITION_DRIFT" for d in out) and len(out) == 1


def test_diff_dimension_checks_integrated_transform_logic():
    calls, fake = _recording_client()
    integ = [dd.SpecColumn("", "", "DimProductKey", "bigint", None, "", "", "XxHash64(COALESCE(a,b))", False)]
    ds = dd.DimensionSpec(layers=[], joins=[], integrated=integ)
    code = dd.CodeTable("D", ["m"], "",
        [dd.CodeColumn("", "DimProductKey", "bigint", "xxhash64(coalesce(a,b))")], source_tables=[], joins=[])
    td = [d for d in dd.diff_dimension(ds, code, client=fake, cache={}) if d.kind == "TRANSFORM_DRIFT"]
    assert calls == ["XxHash64(COALESCE(a,b))"]        # the integrated derivation reached the LLM
    assert len(td) == 1 and "[Integrated]" in td[0].note


def test_join_condition_checks_scoped_by_label():
    calls, fake = _recording_client()
    ds = dd.DimensionSpec(layers=[], joins=[
        dd.SpecJoin("ATG.dcs_cat_chldprd", "left", "atg.x = b.y", "", {"B&Q UK": True}),
        dd.SpecJoin("SAPECC.MARA", "left", "sap.a = b.b", "", {"B&Q UK": True}),
    ], integrated=[])
    code = dd.CodeTable("D", ["m"], "", [], source_tables=[], joins=[dd.CodeJoin("left", "", [])])
    dd._join_condition_checks(ds, code, fake, {}, label="sap")
    assert calls == ["sap.a = b.b"]      # sap pipeline: only the SAP-system join condition is checked


def test_cache_key_varies_by_model_and_prompt():
    a = dd._cache_key("ollama:qwen2.5:14b", "spec", "code")
    b = dd._cache_key("fmapi:databricks-claude-sonnet-4-5", "spec", "code")
    assert a != b                                              # different model -> different key
    assert a == dd._cache_key("ollama:qwen2.5:14b", "spec", "code")   # stable for same inputs
    assert a != dd._cache_key("ollama:qwen2.5:14b", "spec", "OTHER")  # different code -> different key


def test_judge_equivalence_keys_by_client_model():
    cache = {}
    def mk(mid, verdict):
        def c(s, e): return {"verdict": verdict, "reason": mid}
        c.model_id = mid
        return c
    v1 = dd.judge_equivalence("s", "e", mk("ollama:x", "different"), cache)
    v2 = dd.judge_equivalence("s", "e", mk("fmapi:y", "same"), cache)
    assert v1["verdict"] == "different" and v2["verdict"] == "same"   # models not cross-served
    assert len(cache) == 2                                            # cached separately


def test_ollama_client_sets_model_id():
    assert dd.make_ollama_client("qwen2.5:14b").model_id == "ollama:qwen2.5:14b"


def test_write_xlsx_has_table_header_and_rows(tmp_path):
    import openpyxl
    p = tmp_path / "out.xlsx"
    rows = [{"Table": "s.Dim_X", "Kind": "TYPE_MISMATCH", "Column": "A", "Spec": "string",
             "Code": "integer", "Pipelines": "sap", "Severity": "high", "Note": "n"}]
    dd.write_xlsx(str(p), rows)
    ws = openpyxl.load_workbook(str(p))["Drifts"]
    assert [c.value for c in ws[1]][:3] == ["Table", "Kind", "Column"]
    assert ws["B2"].value == "TYPE_MISMATCH"
    assert ws.tables                                             # a real Excel table object exists


def test_write_xlsx_cover_sheet(tmp_path):
    import openpyxl
    p = tmp_path / "out.xlsx"
    rows = [{"Table": "s.Dim_X", "Kind": "TYPE_MISMATCH", "Column": "A", "Spec": "string",
             "Code": "integer", "Pipelines": "sap", "Severity": "high", "Note": "n"}]
    meta = {"repo": "/repo", "model": "ollama:qwen2.5:14b", "generated": "2026-08-13 14:00",
            "specs": [{"spec_file": "/abs/spec.xlsx", "table": "s.Dim_X",
                       "pipelines": [("sap", "/repo/Ingestion/x/dim_sap.pipeline.yml")]}]}
    dd.write_xlsx(str(p), rows, meta)
    wb = openpyxl.load_workbook(str(p))
    assert wb.sheetnames[0] == "Cover"                           # cover is the first tab
    text = "\n".join(str(c.value) for row in wb["Cover"].iter_rows() for c in row if c.value)
    for expect in ("/abs/spec.xlsx", "/repo/Ingestion/x/dim_sap.pipeline.yml", "s.Dim_X",
                   "Total", "Generated"):
        assert expect in text
    assert "ollama:qwen2.5:14b" not in text                      # judge model not shown on cover
    assert wb.sheetnames[1] == "Drifts"                          # table still present


def test_verdict_prompt_includes_spec_and_code():
    p = dd._verdict_prompt("map A to B", "col('A')")
    assert "map A to B" in p and "col('A')" in p
    assert "PySpark" in p and "semantic equivalence" in p       # language named, syntax-noise suppressed
    assert "no expression produced" in dd._verdict_prompt("s", "")   # empty code expr labelled


def test_ollama_client_posts_and_parses(monkeypatch):
    import json as _json
    import urllib.request
    seen = {}

    class FakeResp:
        def __init__(self, payload): self._p = payload
        def read(self): return self._p
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def fake_urlopen(req, timeout=0):   # noqa: ARG001  (matches urlopen signature)
        seen["url"] = req.full_url
        seen["body"] = _json.loads(req.data)
        return FakeResp(_json.dumps({"message": {"content": '{"verdict":"same","reason":"ok"}'}}).encode())

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    client = dd.make_ollama_client("llama3.1", host="http://localhost:11434")
    assert client("spec text", "code expr") == {"verdict": "same", "reason": "ok"}
    assert seen["url"].endswith("/api/chat")
    assert seen["body"]["model"] == "llama3.1" and seen["body"]["stream"] is False
    assert "spec text" in seen["body"]["messages"][0]["content"]


def test_parse_verdict_strips_json_fence():
    fenced = '```json\n{"verdict": "same", "reason": "equivalent"}\n```'
    assert dd._parse_verdict(fenced) == {"verdict": "same", "reason": "equivalent"}
    assert dd._parse_verdict('{"verdict": "different", "reason": "x"}')["verdict"] == "different"
    assert dd._parse_verdict("no json here")["verdict"] == "unsure"      # graceful fallback


def test_norm_system():
    assert dd._norm_system("SAPECC.WAKR") == "SAP"
    assert dd._norm_system("SAP_ECC.MARA") == "SAP"
    assert dd._norm_system("ATG.dcs_discount_promo") == "ATG"
    assert dd._norm_system("--extn\nSELECT x FROM SAPECC.WAKP") == ""   # inline SQL: unresolvable
    assert dd._norm_system("Cleansed") == ""                           # no prefix -> unknown


def test_scoped_spec_joins_sap_is_system_only():
    joins = [dd.SpecJoin("ATG.dcs_discount_promo", "", "", "", {"B&Q UK": True}),
             dd.SpecJoin("SAPECC.MARA", "left", "", "", {"B&Q UK": True, "Castorama France": True})]
    tables = {j.source_table for j in dd._scoped_spec_joins(joins, "sap")}
    assert tables == {"SAPECC.MARA"}          # SAP system only; ATG dropped regardless of flags


def test_scoped_spec_joins_atg_needs_system_and_flag():
    joins = [dd.SpecJoin("ATG.dcs_discount_promo", "", "", "",
                         {"Castorama France": True, "Castorama Poland": False}),
             dd.SpecJoin("ATG.kf_product_auto_keywords", "left", "", "", {"Castorama France": False}),
             dd.SpecJoin("SAPECC.MARA", "left", "", "", {"Castorama France": True})]
    cafr = {j.source_table for j in dd._scoped_spec_joins(joins, "atg_cafr")}
    assert cafr == {"ATG.dcs_discount_promo"}    # ATG + CAFR=True only; FALSE-flagged and SAP dropped


def test_scoped_spec_joins_keeps_inline_and_unknown_label():
    inline = [dd.SpecJoin("--extn\nSELECT x FROM ATG.foo", "left", "", "", {})]
    assert len(dd._scoped_spec_joins(inline, "sap")) == 1          # inline passes through (inline counter)
    real = [dd.SpecJoin("ATG.x", "", "", "", {}), dd.SpecJoin("SAPECC.y", "left", "", "", {})]
    assert len(dd._scoped_spec_joins(real, "mystery")) == 2         # unknown label -> no filter


def test_diff_joins():
    spec_joins = [dd.SpecJoin("SAPECC.WAKR", "left", "a=b", ""),
                  dd.SpecJoin("ATG.dcs_discount_promo", "", "", "")]
    code = dd.CodeTable("D", ["m"], "", [], source_tables=["WAKR_promotions_v2"],
                        joins=[dd.CodeJoin("left", "a=b", [])])
    kinds = {d.kind for d in dd.diff_joins(spec_joins, code)}
    assert "SOURCE_MISSING" in kinds      # dcs_discount_promo declared in spec, not in code sources


def test_diff_joins_label_scopes_out_cross_system():
    spec_joins = [dd.SpecJoin("SAPECC.MARA", "left", "", "", {"B&Q UK": True}),
                  dd.SpecJoin("ATG.dcs_discount_promo", "", "", "", {"B&Q UK": True})]
    code = dd.CodeTable("D", ["m"], "", [], source_tables=["MARA_v1"], joins=[])
    assert "SOURCE_MISSING" in {d.kind for d in dd.diff_joins(spec_joins, code)}   # unscoped: ATG flagged
    scoped = [d for d in dd.diff_joins(spec_joins, code, label="sap") if d.kind == "SOURCE_MISSING"]
    assert scoped == []                                    # sap scope drops the ATG row -> no false positive


def test_diff_dimension_grouped_scopes_sources_per_banner():
    ds = dd.DimensionSpec(layers=[dd.SpecTable("", "s", "Dim_X", "", "", [], layer="View")],
        joins=[dd.SpecJoin("SAPECC.MARA", "left", "", "", {"B&Q UK": True}),
               dd.SpecJoin("ATG.dcs_discount_promo", "", "", "", {"B&Q UK": True})], integrated=[])
    sap = dd.CodeTable("Dim_X", ["m"], "", [], source_tables=["MARA_v1"], joins=[])
    bquk = dd.CodeTable("Dim_X", ["m"], "", [], source_tables=["dcs_discount_promo"], joins=[])
    grouped = dd.diff_dimension_grouped(ds, {"sap": sap, "atg_bquk": bquk})
    assert [(d, b) for d, b in grouped if d.kind == "SOURCE_MISSING"] == []   # each reads its scoped source


# --- Dimension support: dimension diff ---

def test_diff_dimension():
    view = dd.SpecTable("", "promotions_and_discounts", "Dim_X", "", "",
        [dd.SpecColumn("", "", "DimXKey", "bigint", None, "PK", "", "", False),
         dd.SpecColumn("", "", "Amount", "integer", None, "", "", "", False)], layer="View")
    pres = dd.SpecTable("", "Marketing", "dim_x", "", "",
        [dd.SpecColumn("", "", "Amount", "string", None, "", "", "", False)], layer="Presented")
    ds = dd.DimensionSpec(layers=[pres, view],
        joins=[dd.SpecJoin("SAPECC.WAKR", "left", "", "")], integrated=[])
    code = dd.CodeTable("Dim_X", ["m"], "",
        [dd.CodeColumn("", "DimXKey", "bigint", ""), dd.CodeColumn("", "Amount", "integer", "")],
        source_tables=[], joins=[dd.CodeJoin("left", "", [])])
    drifts = dd.diff_dimension(ds, code)
    kinds = {d.kind for d in drifts}
    assert "TYPE_MISMATCH" in kinds      # Presented Amount string vs code integer
    assert "SOURCE_MISSING" in kinds     # WAKR not among code sources
    tm = [d for d in drifts if d.kind == "TYPE_MISMATCH"]
    assert any("Presented" in d.note for d in tm)   # layer-tagged
    assert not any("View" in d.note for d in tm)     # View Amount matches code integer


# --- Dimension support: dispatch + discovery + render ---

def test_render_dimension_missing():
    ds = dd.DimensionSpec(layers=[dd.SpecTable("", "promotions_and_discounts", "Dim_X", "", "", [], layer="View")])
    out = dd.render_dimension(ds, [], [], missing=True)
    assert "MISSING_TABLE" in out and "promotions_and_discounts.Dim_X" in out


def test_discover_dim_ymls():
    repo = "/Users/eoin/git/kingfisher"
    if not os.path.isdir(repo):
        pytest.skip("kingfisher repo not present")
    found = dd._discover_dim_ymls(repo, "Dim_Promotion_Product")
    bases = {os.path.basename(f) for f in found}
    assert any(b.startswith("dim_promotion_product_") for b in bases)
    assert all("product" in b for b in bases)   # must not pull sibling dim_promotion_*


def test_diff_dimension_grouped_tags_banners():
    view = dd.SpecTable("", "s", "Dim_X", "", "",
        [dd.SpecColumn("", "", "A", "integer", None, "", "", "", False),
         dd.SpecColumn("", "", "B", "integer", None, "", "", "", False)], layer="View")
    ds = dd.DimensionSpec(layers=[view], joins=[], integrated=[])
    # both banners drift A (string vs integer); only sap also has an extra source-join drift
    sap = dd.CodeTable("Dim_X", ["m"], "", [dd.CodeColumn("", "A", "string", ""),
                                            dd.CodeColumn("", "B", "integer", "")],
                       source_tables=["only_in_sap"], joins=[])
    atg = dd.CodeTable("Dim_X", ["m"], "", [dd.CodeColumn("", "A", "string", ""),
                                            dd.CodeColumn("", "B", "integer", "")],
                       source_tables=[], joins=[])
    grouped = dd.diff_dimension_grouped(ds, {"sap": sap, "atg_bquk": atg})
    tm = [(d, b) for d, b in grouped if d.kind == "TYPE_MISMATCH" and d.column == "A"]
    assert len(tm) == 1                       # identical drift collapsed to one row
    assert tm[0][1] == ["atg_bquk", "sap"]    # tagged with both banners (sorted)
    se = [(d, b) for d, b in grouped if d.kind == "SOURCE_EXTRA"]
    assert len(se) == 1 and se[0][1] == ["sap"]   # sap-only, tagged sap


def test_served_view_without_banner_pipeline_reports_structural_drift(monkeypatch):
    derived = dd.SpecTable("", "s", "t", "", "", [
        dd.SpecColumn("", "", "LegacyOnly", "string", None, "", "", "", False),
    ], layer="Derived")
    document = dd.DimensionSpec(layers=[derived], kind="derived")
    served = dd.CodeTable("s.t", [], "", [])
    monkeypatch.setattr(dd, "parse_spec", lambda _path: document)
    monkeypatch.setattr(dd, "_discover_dim_ymls", lambda _repo, _table: [])
    monkeypatch.setattr(dd, "find_view", lambda _repo, _schema, _table: served)

    result = dd._run_specs(["mapping.xlsx"], ["repo"], {}, None, {})

    assert result["roll"] == [("s.t", "1 drift(s)")]
    assert "Resolved served view `s.t`" in result["sections"][0]
    assert "Implemented by 0" not in result["sections"][0]
    assert "No drift detected." not in result["sections"][0]
    assert [(item.kind, item.fix.change) for item in result["all_items"]] == [
        ("MISSING_COLUMN", "REMOVE"),
    ]


def test_mapping_review_uses_served_view_without_banner_pipeline(tmp_path, monkeypatch):
    source = tmp_path / "mapping.xlsx"
    source.touch()
    derived = dd.SpecTable("", "s", "t", "", "", [
        dd.SpecColumn("", "", "LegacyOnly", "string", None, "", "", "", False),
    ], layer="Derived")
    document = dd.DimensionSpec(layers=[derived], kind="derived")
    served = dd.CodeTable("s.t", [], "", [])
    monkeypatch.setattr(dd, "parse_mapping_document", lambda _path: document)
    monkeypatch.setattr(dd, "parse_spec", lambda _path: document)
    monkeypatch.setattr(dd, "_discover_dim_ymls", lambda _repo, _table: [])
    monkeypatch.setattr(dd, "find_view", lambda _repo, _schema, _table: served)
    monkeypatch.setattr(dd, "load_code_tables", lambda *_args: [])

    items = dd.mapping_review_items(str(source), ["repo"])
    comparison = dd._run_specs([str(source)], ["repo"], {}, None, {})

    assert [(item.kind, item.fix.change) for item in items] == [
        ("MISSING_COLUMN", "REMOVE"),
    ]
    assert [item.id for item in items] == [item.id for item in comparison["all_items"]]


def test_render_dimension_shows_pipelines_column():
    ds = dd.DimensionSpec(layers=[dd.SpecTable("", "s", "Dim_X", "", "", [], layer="View")])
    grouped = [(dd.Drift("TYPE_MISMATCH", "A", "integer", "string", "high", "[View]"), ["atg_bquk", "sap"]),
               (dd.Drift("SOURCE_EXTRA", "x", "", "x", "medium", ""), ["sap"])]
    out = dd.render_dimension(ds, ["sap", "atg_bquk"], grouped)
    assert "Pipelines" in out          # provenance column present
    assert "| all |" in out            # drift in every banner shown as "all"
    assert "| sap |" in out            # sap-only drift tagged


# --- Task 9: render ---

def test_render_missing_table():
    spec = dd.SpecTable("bronze_capl", "synerise", "Event_Automation_Client_End_Path", "Synerise", "", [])
    out = dd.render(spec, 0.12, None, [])
    assert "MISSING_TABLE" in out
    assert "bronze_capl.synerise.Event_Automation_Client_End_Path" in out


def test_md_truncates_by_default_but_not_when_uncapped():
    long = "x" * 200
    assert dd._md(long).endswith("...") and len(dd._md(long)) == 80    # default 80-char cap
    assert dd._md(long, limit=None) == long                            # uncapped keeps full text
    assert dd._md("a\nb|c", limit=None) == "a b\\|c"                   # still strips newline, escapes pipe


def test_render_dimension_shows_yaml_paths():
    view = dd.SpecTable("", "s", "Dim_X", "", "", [], layer="View")
    ds = dd.DimensionSpec(layers=[view], joins=[], integrated=[])
    grouped = [(dd.Drift("TYPE_MISMATCH", "A", "string", "integer", "high", ""), ["sap"])]
    rel = "Ingestion/src/databricks/configs/target/dimensions/dim_promotion_product_sap.pipeline.yml"
    out = dd.render_dimension(ds, ["sap"], grouped, label_paths={"sap": rel})
    assert rel in out and "`sap`" in out       # relative yaml path shown next to its label


def test_render_dimension_keeps_full_note():
    view = dd.SpecTable("", "s", "Dim_X", "", "", [], layer="View")
    ds = dd.DimensionSpec(layers=[view], joins=[], integrated=[])
    reason = "different: code only implements the ATG branch and is completely missing the SAP union path entirely"
    grouped = [(dd.Drift("TRANSFORM_DRIFT", "SalePrice", "spec", "codeexpr", "medium", reason), ["sap"])]
    out = dd.render_dimension(ds, ["sap"], grouped)
    assert reason in out          # full LLM reason survives into the table, not truncated at 77 chars


def test_render_drift_table_sorted_and_escaped():
    spec = dd.SpecTable("c", "s", "t", "Synerise", "", [])
    code = dd.CodeTable("impl", ["s", "t"], "", [])
    drifts = [
        dd.Drift("EXTRA_COLUMN", "EventJson", "", "string", "medium", "a|b"),
        dd.Drift("TYPE_MISMATCH", "X", "string", "integer", "high", ""),
    ]
    out = dd.render(spec, 0.9, code, drifts)
    assert "Paired with `impl`" in out
    assert "2 drift(s)" in out
    assert out.index("TYPE_MISMATCH") < out.index("EXTRA_COLUMN")   # high before medium
    assert "a\\|b" in out                                           # pipe escaped


def test_render_clean():
    spec = dd.SpecTable("c", "s", "t", "Synerise", "", [])
    code = dd.CodeTable("impl", ["s", "t"], "", [])
    assert "No drift detected" in dd.render(spec, 1.0, code, [])


# --- Task 10: discovery + analyse_spec ---

def test_load_and_analyse():
    tables = dd.load_code_tables(FIX)
    names = {t.name for t in tables}
    assert {"mini_event", "other_event"} <= names

    matching = dd.SpecTable("bronze_capl", "synerise", "MiniLike", "Synerise", "",
        [dd.SpecColumn("", "", n, "string", None, "", "", "", False)
         for n in ["CustomerAccountSyneriseId", "EventDateTime", "WorkspaceSyneriseId", "IpAddress", "IsTablet"]])
    score, code, drifts = dd.analyse_spec(matching, tables)
    assert code is not None and code.name == "mini_event"

    orphan = dd.SpecTable("c", "s", "Ghost", "Synerise", "",
        [dd.SpecColumn("", "", n, "string", None, "", "", "", False) for n in ["Nope1", "Nope2", "Nope3"]])
    score2, code2, drifts2 = dd.analyse_spec(orphan, tables)
    assert code2 is None                      # MISSING_TABLE


# --- multi-yml union + pinned label ---

def test_union_code_tables():
    a = dd.extract_code(os.path.join(FIX, "mini.pipeline.yml"), repo_root=FIX)
    b = dd.extract_code(os.path.join(FIX, "other.pipeline.yml"), repo_root=FIX)
    u = dd.union_code_tables([a, b])
    names = {c.bronze_field for c in u.columns}
    assert {"IpAddress", "Foo", "Bar"} <= names   # columns unioned from both ymls
    assert u.action_filter == ""                   # cleared when >1 source pipeline


def test_render_pinned_label():
    spec = dd.SpecTable("c", "s", "t", "Synerise", "", [])
    code = dd.CodeTable("impl", ["s", "t"], "", [])
    out = dd.render(spec, 1.0, code, [], pinned=True)
    assert "Pinned to `impl`" in out
    assert "match" not in out


# --- Cleansed Mapping xlsx (source->cleansed bronze STTM in xlsx clothing) ---

def _write_cleansed_xlsx(path):
    import openpyxl
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    h = wb.create_sheet("Source to Cleansed - Header")
    h.append([])                                   # r0 note
    h.append(["Source", None, "Cleansed Layer"])   # r6-style two-tier banner (here r1)
    # header labels + one data row; schema/table left blank (as real files do)
    hdr_row = 7
    for _ in range(len(h["A"]), hdr_row):
        h.append([])
    h.append(["Source System Name", "Cleansed Database Schema Name", "Cleansed Table Name"])
    h.append(["Fivetran", None, None])

    a = wb.create_sheet("Source to Cleansed - Attributes")
    a.append([])                                                        # r0 guidance
    a.append(["Source", None, "Cleansed Layer"])                        # r1 two-tier banner
    a.append(["Source Field Name", "Source\nData Type", "Source\nKey\n(PK or FK)",
              "Cleansed Field Name", "Cleansed\nData Type", "Cleansed\nNullable",
              "Cleansed PII", "Transformation Logic"])                  # r2 real header, multi-line
    a.append(["id", "string", "PK", "CampaignId", "String", "False", "False", "--"])
    a.append(["archived", "boolean", "--", "IsArchived", "Boolean", "False", "False", "--"])
    a.append(["x", "string", "--", "Meta_Ignore", "String", "True", "False", "--"])
    wb.create_sheet("Query")                                            # extra sheets tolerated
    wb.save(path)


def test_parse_cleansed_mapping(tmp_path):
    p = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    _write_cleansed_xlsx(str(p))
    spec = dd.parse_cleansed_mapping(str(p))
    assert (spec.schema, spec.table) == ("braze", "Campaign")   # from filename, header blank
    assert spec.source_system == "Fivetran"
    by = {c.bronze_field: c for c in spec.columns}
    assert set(by) == {"CampaignId", "IsArchived", "Meta_Ignore"}
    assert by["CampaignId"].source_field == "id" and by["CampaignId"].bronze_type == "string"
    assert by["CampaignId"].cdc_role == "PK"
    assert by["IsArchived"].bronze_type == "boolean" and by["IsArchived"].nullable is False
    assert by["Meta_Ignore"].is_meta is True                   # Meta_* excluded from diff downstream


def test_parse_cleansed_mapping_ignores_a_merge_below_the_last_row(tmp_path):
    # SharePoint.Brand_Name_Cleansing: an empty merged range below the data rows, which pandas
    # drops, crashed the merge fill with IndexError.
    import openpyxl
    p = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    _write_cleansed_xlsx(str(p))
    workbook = openpyxl.load_workbook(p)
    workbook["Source to Cleansed - Attributes"].merge_cells("A20:A22")
    workbook.save(p)
    spec = dd.parse_cleansed_mapping(str(p))
    assert {c.bronze_field for c in spec.columns} == {"CampaignId", "IsArchived", "Meta_Ignore"}


def test_parse_cleansed_mapping_accepts_unsuffixed_attributes_sheet(tmp_path):
    p = tmp_path / "Nucleus Cleansed Mapping - ATG.item_discount_share.xlsx"
    _write_cleansed_xlsx(str(p))
    workbook = __import__("openpyxl").load_workbook(p)
    workbook["Source to Cleansed - Attributes"].title = "Source to Cleansed"
    workbook.create_sheet("Source to Cleansed OLD")
    workbook.save(p)

    document = dd.parse_mapping_document(str(p))

    assert len(document.layers) == 1
    assert document.layers[0].table == "item_discount_share"
    assert [column.bronze_field for column in document.layers[0].columns] == [
        "CampaignId", "IsArchived", "Meta_Ignore"]


def _non_lite_event_fixture(path):
    _write_cleansed_xlsx(str(path))
    workbook = __import__("openpyxl").load_workbook(path)
    header = workbook["Source to Cleansed - Header"]
    header["D8"], header["D9"] = "Lite Table (TRUE/FALSE)", False
    attributes = workbook["Source to Cleansed - Attributes"]
    attributes["I3"] = "Source File/Table Name"
    for row in range(4, 7):
        attributes.cell(row, 9).value = "event"
    workbook.save(path)
    return path


def test_cleansed_event_source_is_an_external_dependency(tmp_path):
    path = _non_lite_event_fixture(
        tmp_path / "Nucleus Cleansed Mapping - RedpointBQ.event.xlsx")

    result = dd.run_mapping_document(str(path), str(_template()), out_dir=str(tmp_path / "run"))

    assert result["outputs"][0]["dependencies"] == []


def test_non_lite_cleansed_mapping_keeps_blank_schema_and_requires_review(tmp_path):
    path = _non_lite_event_fixture(
        tmp_path / "Nucleus Cleansed Mapping - RedpointBQ.event.xlsx")

    relation = dd.parse_mapping_document(str(path)).layers[0]

    assert dd.relation_identity(relation) == ("", "", "event")
    assert any("HUMAN REVIEW REQUIRED" in warning and "missing target schema" in warning
               for warning in relation.warnings)


@pytest.mark.parametrize("layer", ["Presented", "View"])
def test_declared_relation_layers_use_explicit_dependencies_only(layer):
    relation = dd.SpecTable("", "served", "target", "", "", [
        dd.SpecColumn("id", "", "id", "string", False, "", "", "", False, [
            dd.SourceContribution("nucleus.Upstream", "id"),
        ]),
    ], layer=layer)

    assert dd._relation_dependencies(relation) == []
    relation.dependencies.append("nucleus.Upstream")
    assert dd._relation_dependencies(relation) == ["nucleus.Upstream"]


def _presented_lineage_fixture(path):
    import openpyxl

    wb = openpyxl.Workbook()
    base = wb.active
    base.title = "Base Object to Table Mapping"
    base.append(["Base Object Schema", "Base Object Table", "Join Type"])
    base.append(["Temporary Table", "Campaign", None])
    base.append(["Presented table delivered by this design"])
    base.append(["Schema", "Table Name"])
    base.append(["nucleus", "Dim_Campaign"])
    base.append(["Views delivered by this design"])
    base.append(["Schema", "View Name"])
    base.append(["marketing_and_behaviour", "dim_campaign"])

    integrated = wb.create_sheet("Integrated")
    integrated.append([])
    integrated.append([])
    integrated.append([
        "Base Object Schema Name (Optional)", "Base Object File/Table Name", "Base Object Field Name",
        "Integrated Table Name", "Integrated Field Name", "Integrated Data Type",
        "Integrated Key (PK or FK)", "Integrated Nullable", "Integrated PII", "Transformation Logic",
        "DQ Validation Rule(s)",
    ])
    integrated.append([
        "Temporary Table", "Campaign", "CampaignId", "Dim_Campaign", "CampaignKey", "Bigint",
        "PK", "False", "False", "xxhash64(CampaignId)", "F: Not Null",
    ])

    presented = wb.create_sheet("Presented")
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
    wb.save(path)
    return path


def test_presented_layers_inherit_integrated_lineage_and_view_dependency(tmp_path):
    document = dd.parse_mapping_document(_presented_lineage_fixture(tmp_path / "mapping.xlsx"))
    presented, view = document.layers
    integrated = document.integrated[0]

    assert [(item.relation, item.source_field, item.transform) for item in integrated.contributors] == [
        ("Temporary Table.Campaign", "CampaignId", "xxhash64(CampaignId)")]
    assert presented.dependencies == []
    assert presented.columns[0].source_field == "CampaignId"
    assert presented.columns[0].transform_text == "xxhash64(CampaignId)"
    assert presented.columns[0].cdc_role == "PK"
    assert presented.columns[0].nullable is False
    assert presented.columns[0].contributors[0].relation == "Temporary Table.Campaign"
    assert view.dependencies == ["nucleus.Dim_Campaign"]
    assert [(item.relation, item.source_field, item.transform) for item in view.columns[0].contributors] == [
        ("nucleus.Dim_Campaign", "CampaignId", "xxhash64(CampaignId)")]


def test_presented_layers_preserve_relation_logic_and_projection(tmp_path):
    document = dd.parse_mapping_document(_presented_lineage_fixture(tmp_path / "mapping.xlsx"))
    presented, view = document.layers

    assert presented.relation_logic == [
        {
            "join_condition": "",
            "join_type": "",
            "source_schema": "Temporary Table",
            "source_table": "Campaign",
            "source_transform": "",
            "temporary_name": "",
            "where_clause": "",
            "provenance": presented.relation_logic[0]["provenance"],
        }]
    assert view.relation_logic == [{
        "join_condition": "",
        "join_type": "projection",
        "source_schema": "",
        "source_table": "nucleus.Dim_Campaign",
        "source_transform": "",
        "temporary_name": "",
        "where_clause": "",
        "provenance": [],
    }]


def test_parse_spec_routes_cleansed_to_bronze(tmp_path):
    p = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    _write_cleansed_xlsx(str(p))
    spec = dd.parse_spec(str(p))                                # .xlsx dispatch must NOT hit dimension parser
    assert isinstance(spec, dd.SpecTable) and not isinstance(spec, dd.DimensionSpec)


@pytest.mark.parametrize("kind", ["bronze", "silver", "gold", "lite_gold"])
def test_supplied_layer_templates_are_bundled_and_recognised(kind):
    template = dd.default_layer_template(kind)

    assert Path(template).is_file()
    assert cw.layer_workbook_kind(template) == kind


@pytest.mark.parametrize("fixture, expected, target_layers", [
    (lambda path: _write_cleansed_xlsx(str(path)), "lite_gold", {"Lite Gold"}),
    (lambda path: _non_lite_event_fixture(path), "bronze", {"Bronze"}),
    (lambda path: _derived_fixture(path), "gold", {"Gold"}),
    (lambda path: _presented_fixture(path), "gold", {"Gold"}),
])
def test_default_output_uses_the_layer_template_for_each_spec(
        tmp_path, fixture, expected, target_layers):
    source = fixture(tmp_path / "input.xlsx") or tmp_path / "input.xlsx"

    result = dd.run_mapping_document(str(source), out_dir=str(tmp_path / "run"))

    assert result["outputs"]
    assert {output["target_layer"] for output in result["outputs"]} == target_layers
    assert all(output["template_kind"] == expected for output in result["outputs"])
    assert all(cw.layer_workbook_kind(output["spec"]) == expected for output in result["outputs"])
    for output in result["outputs"]:
        parsed = dd.parse_mapping_document(output["spec"])
        assert parsed.layers[0].template_kind == expected
        assert not any(column.metadata.get("Comments") == "Inherited from approved layer template"
                       for column in parsed.layers[0].columns)
        assert not any("other columns" in column.bronze_field.casefold()
                       for column in parsed.layers[0].columns)


def test_code_authoritative_derived_uses_gold_template():
    source = dd.SpecTable("", "served", "campaign", "", "", [], layer="Derived")
    document = dd.DimensionSpec([source], kind="derived")

    assert rcs._template_kind([document], source) == "gold"


def test_layer_writer_extends_past_the_templates_preformatted_rows(tmp_path):
    columns = [dd.SpecColumn(
        f"source_{index}", "string", f"Field{index}", "string", True, "", "Non Personal", "--", False,
        [dd.SourceContribution("raw.demo.source", f"source_{index}")],
        metadata={"Key Semantics": "target"},
    ) for index in range(30)]
    relation = dd.SpecTable("main", "demo", "wide_table", "", "", columns,
                            materialization="table", template_kind="silver")
    output = tmp_path / "wide.xlsx"

    cw.write_canonical_workbook(dd.default_layer_template("silver"), str(output), relation,
                                dd._mapping_rows_for_relation(relation))

    parsed = dd.parse_mapping_document(str(output)).layers[0]
    assert [column.bronze_field for column in parsed.columns if not column.is_meta] == [
        f"Field{index}" for index in range(30)]


def test_layer_output_realises_legacy_header_version_and_review_metadata(tmp_path):
    source = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    _write_cleansed_xlsx(str(source))
    workbook = __import__("openpyxl").load_workbook(source)
    header = workbook["Source to Cleansed - Header"]
    header["A4"], header["B4"] = "Target Table Description", "Campaign records loaded daily."
    labels = ["Source System Name", "Source System iServer Code", "Source {Schema name}",
              "Source Table Name", "Source Type", "B&Q UK (TRUE/FALSE)", "Data Asset",
              "Lite Table (TRUE/FALSE)", "Design Comments"]
    values = ["Fivetran", "APP_13973", "braze", "campaign", "table", True, "Campaign", False,
              "Original design note"]
    for column, value in enumerate(labels, 1):
        header.cell(8, column).value = value
    for column, value in enumerate(values, 1):
        header.cell(9, column).value = value
    version = workbook.create_sheet("Version")
    version.append(["Version #", "By", "Date", "Description", "Mapping Tab(s) changed",
                    "Fields Impacted (List fields affected by change)"])
    version.append(["1", "Designer", "2026-01-02", "Initial design", "All", "All"])
    workbook["Source to Cleansed - Attributes"]["G4"] = "LIMITED"
    workbook.save(source)

    result = dd.run_mapping_document(str(source), out_dir=str(tmp_path / "run"))
    output = result["outputs"][0]["spec"]
    rendered = __import__("openpyxl").load_workbook(output, data_only=False)

    assert rendered["Header"]["B8"].value == "Campaign records loaded daily."
    assert rendered["Header"]["A13"].value == "Fivetran"
    assert "APP_13973" in rendered["Header"]["AD13"].value
    assert [rendered["Version History"].cell(row, 1).value for row in (3, 4)] == ["1", "2"]
    attributes = rendered["Attributes"]
    headers = {" ".join(str(cell.value or "").split()).casefold(): cell.column for cell in attributes[3]}
    row = next(row for row in range(4, attributes.max_row + 1)
               if attributes.cell(row, headers["bronze field name"]).value == "CampaignId")
    assert attributes.cell(row, headers["source data type"]).value == "String"
    assert attributes.cell(row, headers["field order"]).value == "1"
    assert attributes.cell(row, headers["bronze pii (non personal / level 1 / level 2 / level 3)"]).value == "Level 1"
    assert "PII classification needs review" not in attributes.cell(row, headers["comments"]).value
    assert result["status"] == "review_required"  # other blank classifications still need review
    rendered.close()


def test_final_verifier_accepts_authored_layer_workbook_with_mandatory_metadata(tmp_path):
    relation = dd.SpecTable("main", "demo", "final_table", "", "", [],
                            materialization="table", template_kind="silver")
    output = tmp_path / "final.xlsx"
    rows = [{
        "Source File/Table Name": "bronze.demo.source", "Source Field": "id",
        "Source Data Type": "string", "Column": "Id", "Data Type": "string",
        "Nullable": "FALSE", "Key": "PK", "Key Semantics": "target",
        "PII": "Non Personal", "Field Description": "Identifier",
        "Transformation Logic": "id", "Decision Status": "agent-authored",
        "Decision Rationale": "Direct mapping",
    }]
    context = {"description": "Final table.", "sources": [{
        "source {schema name}": "demo", "source table name": "source",
    }], "targets": [], "version_entries": []}
    cw.write_canonical_workbook(dd.default_layer_template("silver"), str(output), relation, rows,
                                context=context)

    result = fcs._verify_workbook(output, {"catalog": "main", "schema": "demo", "table": "final_table"}, {
        "columns": {"Id": {"name": "Id", "data_type": "string"}},
    })

    assert result["status"] == "matched"


def test_layer_writer_preserves_parameterised_code_types_in_the_lookup(tmp_path):
    relation = dd.SpecTable("main", "demo", "complex_table", "", "", [],
                            materialization="table", template_kind="gold")
    output = tmp_path / "complex.xlsx"
    rows = [{
        "Source File/Table Name": "silver.demo.source", "Source Field": "payload",
        "Source Data Type": "map<string,string>", "Column": "Payload",
        "Data Type": "map<string,string>", "Nullable": "TRUE", "Key": "--",
        "Key Semantics": "target", "PII": "Non Personal",
        "Field Description": "Payload values", "Transformation Logic": "payload",
    }]
    context = {"description": "Complex table.", "sources": [{
        "source {schema name}": "demo", "source table name": "source",
    }], "targets": [], "version_entries": [], "code_authoritative": True}

    record = cw.write_canonical_workbook(dd.default_layer_template("gold"), str(output), relation,
                                         rows, context=context)
    parsed = dd.parse_mapping_document(str(output)).layers[0]

    assert next(column for column in parsed.columns
                if column.bronze_field == "Payload").bronze_type == "map<string,string>"
    assert record["audit"]["status"] == "passed"


def test_layer_writer_replaces_template_meta_with_declared_meta(tmp_path):
    relation = dd.SpecTable("main", "demo", "events", "", "", [],
                            materialization="table", template_kind="gold")
    output = tmp_path / "events.xlsx"
    rows = [{
        "Source File/Table Name": "silver.demo.events", "Source Field": "event_id",
        "Source Data Type": "string", "Column": "EventId", "Data Type": "string",
        "Nullable": "FALSE", "Key": "PK", "Key Semantics": "target",
        "PII": "Non Personal", "Field Description": "Event identifier",
        "Transformation Logic": "event_id", "Column Level UC Tags": "email",
    }, {
        "Source File/Table Name": "silver.demo.events", "Source Field": "source_slot",
        "Source Data Type": "integer", "Column": "Meta_SourceSlotId", "Data Type": "integer",
        "Nullable": "FALSE", "Key": "--", "Key Semantics": "target",
        "PII": "Non Personal", "Field Description": "Source slot identifier",
        "Transformation Logic": "source_slot",
    }]
    context = {"description": "Events.", "sources": [{
        "source {schema name}": "demo", "source table name": "events",
    }], "targets": [], "version_entries": []}

    cw.write_canonical_workbook(dd.default_layer_template("gold"), str(output), relation, rows,
                                context=context)

    parsed = dd.parse_mapping_document(str(output)).layers[0]
    assert {column.bronze_field for column in parsed.columns} == {
        "EventId", "Meta_SourceSlotId"}
    assert next(column for column in parsed.columns
                if column.bronze_field == "EventId").metadata["Column Level UC Tags"] == "email"


def test_find_pipeline_ymls_scope_fallback(tmp_path):
    (tmp_path / "configs" / "source" / "Braze").mkdir(parents=True)
    (tmp_path / "configs" / "source" / "Braze" / "campaign.pipeline.yml").write_text("name: c\n")
    (tmp_path / "configs" / "source" / "Other").mkdir(parents=True)
    (tmp_path / "configs" / "source" / "Other" / "z.pipeline.yml").write_text("name: z\n")
    # 'fivetran' misses (no such folder) -> falls through to 'braze'
    found = dd._find_pipeline_ymls(str(tmp_path), "Fivetran", "braze")
    assert len(found) == 1 and found[0].endswith("campaign.pipeline.yml")


# --- withColumn-added columns (Braze slot/submission shape) ---

WITHCOL_PY = '''
from pyspark.sql.functions import col, lit, date_format
from pyspark.sql.types import IntegerType

def add_slot_and_submission(df):
    return (
        df.withColumn("slot", date_format(col("FivetranSyncedDateTime"), 'yyyyMMdd').cast(IntegerType()))
          .withColumn("submission", lit(1))
          .withColumn("Meta_SourceSlotId", col("slot"))
    )
'''

SELECT_PY = '''
from pyspark.sql.functions import col
def transform(df):
    df = df.withColumn("Helper", col("x") + 1)          # intermediate, must NOT leak
    return df.select(col("a").alias("A"), col("b").alias("B"))
'''


def _technical_spec_and_code(role=""):
    spec = dd.SpecTable("", "s", "t", "Fivetran", "", [
        dd.SpecColumn("", "", "EventId", "string", None, role, "", "", False)])
    code = dd.CodeTable("t", ["s"], "", [
        dd.CodeColumn("", "EventId", "string", ""),
        dd.CodeColumn("", "slot", "integer", "date_format(...)"),
        dd.CodeColumn("", "submission", "", "lit(1)")])
    return spec, code


def test_withcolumn_columns_extracted_when_no_select():
    out = dd.extract_python(WITHCOL_PY)
    by = {c.bronze_field: c for c in out["columns"]}
    assert "slot" in by and "submission" in by
    assert "Meta_SourceSlotId" not in by                  # Meta_ stays internal
    assert "date_format" in by["slot"].transform_expr and by["slot"].bronze_type == "integer"
    assert by["submission"].transform_expr == "lit(1)"    # nontrivial via lit(


def test_select_based_module_does_not_leak_intermediate_withcolumns():
    by = {c.bronze_field for c in dd.extract_python(SELECT_PY)["columns"]}
    assert by == {"A", "B"}                               # Helper not emitted (guarded by `not seen`)


def test_technical_cols_not_flagged_extra():
    spec, code = _technical_spec_and_code("PK")
    kinds = {(d.kind, d.column) for d in dd.diff(spec, code)}
    assert ("EXTRA_COLUMN", "slot") not in kinds and ("EXTRA_COLUMN", "submission") not in kinds


# --- case-insensitive matching + technical-column MISSING suppression ---

def test_case_only_diff_is_case_mismatch_not_missing():
    spec = dd.SpecTable("", "s", "t", "Fivetran", "", [
        dd.SpecColumn("", "", "CanvasID", "string", None, "", "", "", False)])
    code = dd.CodeTable("t", ["s"], "", [dd.CodeColumn("", "CanvasId", "string", "")])
    kinds = {(d.kind, d.column) for d in dd.diff(spec, code)}
    assert ("CASE_MISMATCH", "CanvasID") in kinds
    assert not any(k == "MISSING_COLUMN" for k, _ in kinds)   # not "missing"
    assert not any(k == "EXTRA_COLUMN" for k, _ in kinds)     # nor a phantom extra
    sev = {d.severity for d in dd.diff(spec, code)}
    assert sev == {"low"}


def test_case_mismatch_still_checks_type():
    spec = dd.SpecTable("", "s", "t", "Fivetran", "", [
        dd.SpecColumn("", "", "CanvasID", "string", None, "", "", "", False)])
    code = dd.CodeTable("t", ["s"], "", [dd.CodeColumn("", "CanvasId", "bigint", "")])
    kinds = {d.kind for d in dd.diff(spec, code)}
    assert "CASE_MISMATCH" in kinds and "TYPE_MISMATCH" in kinds   # type still compared on the pair


def test_technical_col_in_spec_not_flagged_missing():
    # Pawel's case: spec lists slot/submission; code defines them via a path location the extractor
    # can't see. They are framework partition columns -> not MISSING.
    spec = dd.SpecTable("", "s", "t", "Fivetran", "", [
        dd.SpecColumn("", "", "EventId", "string", None, "", "", "", False),
        dd.SpecColumn("", "", "slot", "integer", None, "", "", "", False),
        dd.SpecColumn("", "", "submission", "integer", None, "", "", "", False)])
    code = dd.CodeTable("t", ["s"], "", [dd.CodeColumn("", "EventId", "string", "")])
    kinds = {(d.kind, d.column) for d in dd.diff(spec, code)}
    assert ("MISSING_COLUMN", "slot") not in kinds
    assert ("MISSING_COLUMN", "submission") not in kinds


# --- proposed spec ---

def test_propose_spec_reconciles_to_code():
    spec = dd.SpecTable("", "s", "t", "Fivetran", "", [
        dd.SpecColumn("", "", "CanvasID", "string", None, "", "", "", False),   # -> RECASE
        dd.SpecColumn("", "", "Amount", "string", None, "", "", "", False),     # -> RETYPE
        dd.SpecColumn("", "", "DimKey", "bigint", None, "", "", "", False),     # -> KEEP
        dd.SpecColumn("", "", "OldCol", "string", None, "", "", "", False),     # -> REMOVE
        dd.SpecColumn("", "", "slot", "integer", None, "", "", "", False)])     # -> KEEP (framework)
    code = dd.CodeTable("t", ["s"], "", [
        dd.CodeColumn("", "CanvasId", "string", ""),
        dd.CodeColumn("", "Amount", "integer", "col('x').cast('integer')"),
        dd.CodeColumn("", "DimKey", "bigint", ""),
        dd.CodeColumn("", "NewCol", "bigint", "lit(1)"),                        # -> ADD
        dd.CodeColumn("", "Meta_IsCurrent", "boolean", "")])                    # -> ignored
    by = {p.column: p for p in dd.propose_spec(spec, code)}
    assert by["CanvasId"].change == "RECASE" and "CanvasID" in by["CanvasId"].current
    assert by["Amount"].change == "RETYPE" and by["Amount"].proposed_type == "integer"
    assert by["Amount"].transform == "col('x').cast('integer')"   # code PySpark carried verbatim
    assert by["NewCol"].change == "ADD" and by["NewCol"].transform == "lit(1)"
    assert by["OldCol"].change == "REMOVE"
    assert by["DimKey"].change == "KEEP"
    assert by["slot"].change == "KEEP"                            # framework col kept, not removed
    assert "Meta_IsCurrent" not in by


def test_render_proposal_omits_keep_rows():
    props = [dd.Proposal("A", "bigint", "KEEP", "matches", ""),
             dd.Proposal("B", "string", "RETYPE", "type `integer`", "col('b')")]
    out = dd.render_proposal("s.t", props)
    assert "RETYPE" in out and "| A |" not in out                 # KEEP omitted from the changelist
    assert dd.render_proposal("s.t", props[:1]) == ""             # all-KEEP -> no section


# --- firm LLM verdict prompt ---

def test_verdict_prompt_is_firm():
    p = dd._verdict_prompt("keep last 4 digits", "substr(x, 1, 4)")
    low = p.lower()
    assert "only" in low and "different" in low
    assert "when in doubt" in low or "any doubt" in low           # prefer flagging over false 'same'


def test_propose_spec_does_not_add_framework_cols():
    # code emits slot/submission (framework) but spec omits them -> not proposed as ADD (matches the
    # EXTRA-drift suppression; the spec legitimately leaves partition columns out).
    spec, code = _technical_spec_and_code()
    changes = {p.column: p.change for p in dd.propose_spec(spec, code)}
    assert "slot" not in changes and "submission" not in changes
    assert changes["EventId"] == "KEEP"


# --- review page: ReviewItem model + build_review_items (Task 1) ---

def test_review_id_stable_across_runs():
    a = dd._review_id("all", "Presented", "StockUnitPrice", "TYPE_MISMATCH")
    b = dd._review_id("all", "Presented", "StockUnitPrice", "TYPE_MISMATCH")
    assert a == b and len(a) == 8


def test_review_ids_include_source_workbook_and_worklists_show_it(tmp_path):
    drift = [(dd.Drift("TYPE_MISMATCH", "StockUnitPrice", "decimal", "double", "medium"), "all")]
    first = dd.build_review_items(drift, [], source_spec=str(tmp_path / "first" / "same.xlsx"))[0]
    second = dd.build_review_items(drift, [], source_spec=str(tmp_path / "second" / "same.xlsx"))[0]
    assert first.id != second.id
    decisions = {first.id: {"verdict": "accept"}, second.id: {"verdict": "reject"}}
    split = dd.split_decisions([first, second], decisions)
    assert [item.id for item in split["spec_fixes"]] == [first.id]
    assert [item.id for item in split["code_bugs"]] == [second.id]
    out = tmp_path / "review.html"
    dd.write_review_html(str(out), [first, second], {"spec": "two", "generated": "now"})
    assert first.source_spec in out.read_text() and second.source_spec in out.read_text()
    dd._write_worklist(str(tmp_path / "work.code-bugs.md"), "Code bugs", [second], {})
    assert "Source workbook" in (tmp_path / "work.code-bugs.md").read_text()
    assert second.source_spec in (tmp_path / "work.code-bugs.md").read_text()


def test_review_ids_include_declared_relation():
    drift = [(dd.Drift("TYPE_MISMATCH", "StockUnitPrice", "decimal", "double", "medium"), "all")]
    first = dd.build_review_items(drift, [], relation="sales.dim_price")[0]
    second = dd.build_review_items(drift, [], relation="marketing.dim_price")[0]

    assert first.id != second.id
    assert dd._item_to_dict(first)["relation"] == "sales.dim_price"


def test_build_review_items_attaches_fix_and_keeps_transform_drift():
    drifts = [
        (dd.Drift("TYPE_MISMATCH", "StockUnitPrice", "decimal", "double",
                  "medium", "[Presented] type differs"), "all"),
        (dd.Drift("TRANSFORM_DRIFT", "BlockedStockValue", "spec logic",
                  "f.col('BlockedStocked')*x", "high",
                  "[Integrated] different: typo"), "storagelocation"),
    ]
    proposals = [
        dd.Proposal("StockUnitPrice", "double", "RETYPE", "type `decimal`", ""),
        dd.Proposal("BlockedStockValue", "decimal", "KEEP", "matches", "x"),
    ]
    items = dd.build_review_items(drifts, proposals)
    by_col = {i.column: i for i in items}
    assert by_col["StockUnitPrice"].fix is not None
    assert by_col["StockUnitPrice"].fix.change == "RETYPE"
    assert by_col["BlockedStockValue"].fix is None
    assert by_col["BlockedStockValue"].confidence == "llm-different"
    assert by_col["StockUnitPrice"].confidence == "deterministic"
    assert by_col["BlockedStockValue"].layer == "Integrated"


def _same_column_type_transform_items(*extra_drifts):
    proposal = dd.Proposal("CreatedDateTime", "timestamp", "RETYPE", "type `datetime`",
                           "code_transform", spec_name="CreatedDateTime", spec_type="datetime")
    items = dd.build_review_items([
        (dd.Drift("TYPE_MISMATCH", "CreatedDateTime", "datetime", "timestamp", "high"), "campaign"),
        (dd.Drift("TRANSFORM_DRIFT", "CreatedDateTime", "spec_transform", "code_transform",
                  "medium", "different"), "campaign"),
        *extra_drifts,
    ], [proposal])
    return proposal, items


def test_build_review_items_does_not_attach_structural_fix_to_same_column_transform():
    proposal, items = _same_column_type_transform_items(
        (dd.Drift("KEY_DRIFT", "CreatedDateTime", "PK", "", "low"), "campaign"))

    by_kind = {item.kind: item for item in items}
    assert by_kind["TYPE_MISMATCH"].fix is proposal
    assert by_kind["TRANSFORM_DRIFT"].fix is None
    assert by_kind["KEY_DRIFT"].fix is None


def test_build_review_items_distinguishes_add_remove_same_name():
    remove = dd.Proposal("Collision", "string", "REMOVE", "not in code", "",
                         spec_name="Collision", spec_type="string")
    add = dd.Proposal("Collision", "integer", "ADD", "not in spec", "")
    items = dd.build_review_items([
        (dd.Drift("MISSING_COLUMN", "Collision", "string", "", "high"), "all"),
        (dd.Drift("EXTRA_COLUMN", "Collision", "", "integer", "medium"), "all"),
    ], [remove, add])

    by_kind = {item.kind: item for item in items}
    assert by_kind["MISSING_COLUMN"].fix is remove
    assert by_kind["EXTRA_COLUMN"].fix is add


def test_same_column_type_and_transform_decisions_apply_independently(tmp_path):
    source = _ordered_campaign_fixture(tmp_path / "source.xlsx")
    _, items = _same_column_type_transform_items()
    by_kind = {item.kind: item for item in items}

    transform_output = tmp_path / "transform.xlsx"
    dd.run_apply(items, {
        by_kind["TYPE_MISMATCH"].id: {"verdict": "reject"},
        by_kind["TRANSFORM_DRIFT"].id: {"verdict": "accept"},
    }, str(transform_output), source_spec=str(source))
    source_cells = _mapping_xml_state(source)[0][2]
    transform_cells = _mapping_xml_state(transform_output)[0][2]
    assert all(current == reviewed for column, (current, reviewed) in enumerate(
        zip(source_cells, transform_cells), 1) if column != 20)
    assert _cell(transform_output, "Source to Cleansed - Attributes", "O4") == "datetime"
    assert _cell(transform_output, "Source to Cleansed - Attributes", "T4") == "code_transform"
    transform_comments = _comments_for(transform_output, "CreatedDateTime")
    assert 'REJECTED: {"kind":"RETYPE"' in transform_comments
    assert 'ACCEPTED: {"kind":"TRANSFORM_DRIFT"' in transform_comments

    type_output = tmp_path / "type.xlsx"
    dd.run_apply(items, {
        by_kind["TYPE_MISMATCH"].id: {"verdict": "accept"},
        by_kind["TRANSFORM_DRIFT"].id: {"verdict": "defer"},
    }, str(type_output), source_spec=str(source))
    type_cells = _mapping_xml_state(type_output)[0][2]
    assert all(current == reviewed for column, (current, reviewed) in enumerate(
        zip(source_cells, type_cells), 1) if column != 15)
    assert _cell(type_output, "Source to Cleansed - Attributes", "O4") == "timestamp"
    assert _cell(type_output, "Source to Cleansed - Attributes", "T4") == "spec_transform"
    type_comments = _comments_for(type_output, "CreatedDateTime")
    assert 'ACCEPTED: {"kind":"RETYPE"' in type_comments
    assert 'DEFERRED: {"kind":"TRANSFORM_DRIFT"' in type_comments


def _combined_case_type_items():
    proposal = dd.Proposal("CreatedDatetime", "timestamp", "RECASE+RETYPE",
                           "was `CreatedDateTime`; type `datetime`", "",
                           spec_name="CreatedDateTime", spec_type="datetime")
    items = dd.build_review_items([
        (dd.Drift("CASE_MISMATCH", "CreatedDateTime", "CreatedDateTime", "CreatedDatetime", "low"),
         "campaign"),
        (dd.Drift("TYPE_MISMATCH", "CreatedDateTime", "datetime", "timestamp", "high"), "campaign"),
    ], [proposal])
    return {item.kind: item for item in items}


def test_combined_case_type_proposal_creates_field_specific_fixes():
    items = _combined_case_type_items()

    assert items["CASE_MISMATCH"].fix.change == "RECASE"
    assert items["CASE_MISMATCH"].fix.column == "CreatedDatetime"
    assert items["TYPE_MISMATCH"].fix.change == "RETYPE"
    assert items["TYPE_MISMATCH"].fix.proposed_type == "timestamp"


@pytest.mark.parametrize(("case_verdict", "type_verdict", "expected_name", "expected_type"), [
    ("accept", "reject", "CreatedDatetime", "datetime"),
    ("defer", "accept", "CreatedDateTime", "timestamp"),
    ("accept", "accept", "CreatedDatetime", "timestamp"),
    ("reject", "reject", "CreatedDateTime", "datetime"),
])
def test_combined_case_type_decisions_apply_per_field(
        tmp_path, case_verdict, type_verdict, expected_name, expected_type):
    template = _campaign_fixture(tmp_path / "template.xlsx", blank_rows=2)
    source = tmp_path / "source.xlsx"
    cw.write_campaign_workbook(str(template), str(source), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"),
    ])
    items = _combined_case_type_items()
    output = tmp_path / f"{case_verdict}-{type_verdict}.xlsx"

    dd.run_apply(list(items.values()), {
        items["CASE_MISMATCH"].id: {"verdict": case_verdict},
        items["TYPE_MISMATCH"].id: {"verdict": type_verdict},
    }, str(output), source_spec=str(source))

    parsed = dd.parse_spec(str(output))
    assert [(column.bronze_field, column.bronze_type) for column in parsed.columns] == [
        (expected_name, expected_type)]
    comments = _comments_for(output, expected_name).splitlines()
    payloads = {payload["kind"]: payload for payload in
                (json.loads(line.split(": ", 1)[1]) for line in comments)}
    case_prefix = {"accept": "ACCEPTED", "reject": "REJECTED", "defer": "DEFERRED"}[case_verdict]
    type_prefix = {"accept": "ACCEPTED", "reject": "REJECTED", "defer": "DEFERRED"}[type_verdict]
    assert any(line.startswith(case_prefix) and '"kind":"RECASE"' in line for line in comments)
    assert any(line.startswith(type_prefix) and '"kind":"RETYPE"' in line for line in comments)
    assert all("RECASE+RETYPE" not in line for line in comments)
    assert payloads["RECASE"] == {"kind": "RECASE", "column": "CreatedDateTime",
                                   "current": "CreatedDateTime", "proposed": "CreatedDatetime"}
    assert payloads["RETYPE"] == {"kind": "RETYPE", "column": "CreatedDateTime",
                                   "current": "datetime", "proposed": "timestamp"}


# --- review page: ranking (Task 2) ---

def _item(kind, col, sev="medium", conf="deterministic", note="[Presented] x"):
    return dd.ReviewItem(
        id=dd._review_id("all", "Presented", col, kind),
        kind=kind, severity=sev, confidence=conf, pipelines="all",
        layer="Presented", column=col, spec_value="", code_value="", reason=note)


def test_transform_drift_outranks_recase():
    ranked = dd.rank_review_items([
        _item("CASE_MISMATCH", "AaA", sev="low"),
        _item("TRANSFORM_DRIFT", "Bbb", sev="high", conf="llm-different"),
    ])
    assert ranked[0].kind == "TRANSFORM_DRIFT"


def test_novelty_demotion_sinks_repeated_shape():
    missing = [_item("MISSING_COLUMN", f"Col{i}", note="[Presented] spec column not produced by code")
               for i in range(4)]
    distinct = _item("CASE_MISMATCH", "Zzz", sev="low", note="[Presented] case differs")
    ranked = dd.rank_review_items(missing + [distinct])
    pos_distinct = next(n for n, i in enumerate(ranked) if i.column == "Zzz")
    pos_fourth_missing = max(n for n, i in enumerate(ranked) if i.kind == "MISSING_COLUMN")
    assert pos_fourth_missing > pos_distinct


# --- review page: fingerprint (Task 3) ---

def test_fingerprint_stable_and_sensitive():
    a = [_item("MISSING_COLUMN", "X"), _item("TYPE_MISMATCH", "Y")]
    b = [_item("TYPE_MISMATCH", "Y"), _item("MISSING_COLUMN", "X")]   # same set, different order
    c = [_item("MISSING_COLUMN", "X")]                                # a finding removed
    assert dd.review_fingerprint(a) == dd.review_fingerprint(b)
    assert dd.review_fingerprint(a) != dd.review_fingerprint(c)
    changed = [_item("MISSING_COLUMN", "X"), _item("TYPE_MISMATCH", "Y")]
    changed[1].code_value = "new target type"
    assert dd.review_fingerprint(a) != dd.review_fingerprint(changed)


# --- review page: HTML emission (Task 4) ---

def test_write_review_html_is_self_contained(tmp_path):
    items = dd.rank_review_items([
        _item("TRANSFORM_DRIFT", "Bbb", sev="high", conf="llm-different"),
        _item("MISSING_COLUMN", "Ccc"),
    ])
    out = tmp_path / "r.review.html"
    dd.write_review_html(str(out), items, {"spec": "s.t", "generated": "2026-09-22T10:00:00"})
    html = out.read_text()
    assert "<html" in html.lower()
    assert 'src="http' not in html and 'href="http' not in html
    assert "Bbb" in html and "Ccc" in html
    assert '"fingerprint"' in html
    assert "Copy decisions JSON" in html
    assert "navigator.clipboard.writeText" in html
    assert html.count('window.prompt("Copy decisions JSON",text)') == 2
    assert chr(0x2014) not in html


def test_review_page_is_removed_when_findings_disappear(tmp_path):
    report = tmp_path / "report.md"
    review = tmp_path / "report.review.html"
    review.write_text("stale")

    assert dd.write_or_remove_review_html(str(report), [], {"spec": "s.t"}) is None
    assert not review.exists()


# --- review page: decision splitter + reviewed spec (Task 5) ---

def test_split_decisions_buckets_each_verdict_and_flags_orphans():
    fix = dd.Proposal("Col", "int", "RETYPE", "type `str`", "")
    it_fix   = dd.ReviewItem("id1","TYPE_MISMATCH","med","deterministic","all","Presented","Col","str","int","",fix)
    it_tx    = dd.ReviewItem("id2","TRANSFORM_DRIFT","high","llm-different","p1","Integrated","B","s","c","diff",None)
    it_bug   = dd.ReviewItem("id3","TRANSFORM_DRIFT","high","llm-different","p1","Integrated","D","s","c","diff",None)
    it_defer = dd.ReviewItem("id4","JOIN_CONDITION_DRIFT","med","llm-unsure","p1","","J","s","c","?",None)
    items = [it_fix, it_tx, it_bug, it_defer]
    decisions = {"id1":{"verdict":"accept"}, "id2":{"verdict":"accept"},
                 "id3":{"verdict":"reject","note":"typo"}, "id4":{"verdict":"defer"},
                 "id9":{"verdict":"accept"}}
    r = dd.split_decisions(items, decisions)
    assert [i.id for i in r["apply_fixes"]] == ["id1"]
    assert [i.id for i in r["spec_fixes"]] == ["id2"]
    assert [i.id for i in r["code_bugs"]] == ["id3"]
    assert [i.id for i in r["open_questions"]] == ["id4"]
    assert r["orphans"] == ["id9"]


def test_write_reviewed_spec_marks_decisions(tmp_path):
    import openpyxl
    fix = dd.Proposal("Col", "int", "RETYPE", "type `str`", "", spec_name="Col", spec_type="str")
    it  = dd.ReviewItem("id1","TYPE_MISMATCH","med","deterministic","all","Presented","Col","str","int","",fix)
    out = tmp_path / "reviewed.proposed.xlsx"
    dd.write_reviewed_spec(str(out), [it], {"id1":"accept"})
    wb = openpyxl.load_workbook(out)
    ws = wb.active
    headers = [c.value for c in ws[1]]
    assert "Decision" in headers
    row2 = {h: c.value for h, c in zip(headers, ws[2])}
    assert row2["Decision"] == "accept" and row2["Column"] == "Col"
    assert row2["Current (spec)"] == "str" and row2["Proposed (code)"] == "int"  # current vs proposed


# --- review page: run_apply CLI core (Task 6) ---

def _review_items_for_type_case_and_defer():
    return [
        dd.ReviewItem("type", "TYPE_MISMATCH", "medium", "deterministic", "all", "", "CreatedDateTime",
                      "datetime", "timestamp", "", dd.Proposal("CreatedDateTime", "timestamp", "RETYPE",
                                                                      "type `datetime`", spec_name="CreatedDateTime",
                                                                      spec_type="datetime")),
        dd.ReviewItem("case", "CASE_MISMATCH", "medium", "deterministic", "all", "", "CampaignId",
                      "CampaignId", "CampaignID", "", dd.Proposal("CampaignID", "string", "RECASE",
                                                                        "was `CampaignId`", spec_name="CampaignId",
                                                                        spec_type="string")),
        dd.ReviewItem("defer", "TYPE_MISMATCH", "medium", "deterministic", "all", "", "CampaignChannel",
                      "string", "integer", "", dd.Proposal("CampaignChannel", "integer", "RETYPE",
                                                                   "type `string`", spec_name="CampaignChannel",
                                                                   spec_type="string")),
    ]


def _comments_for(path, column):
    import openpyxl
    ws = openpyxl.load_workbook(path)["Source to Cleansed - Attributes"]
    headers = [cell.value for cell in ws[3]]
    field_col, comments_col = headers.index("Cleansed Field Name") + 1, headers.index("Comments") + 1
    for row in range(4, ws.max_row + 1):
        if ws.cell(row, field_col).value == column:
            return ws.cell(row, comments_col).value or ""
    return ""


def _note_only_comments(path):
    import openpyxl
    ws = openpyxl.load_workbook(path)["Source to Cleansed - Attributes"]
    headers = [cell.value for cell in ws[3]]
    field_col, comments_col = headers.index("Cleansed Field Name") + 1, headers.index("Comments") + 1
    return [ws.cell(row, comments_col).value or "" for row in range(4, ws.max_row + 1)
            if not ws.cell(row, field_col).value and ws.cell(row, comments_col).value]


def test_apply_records_unmapped_add_remove_decisions_as_note_only_rows(tmp_path):
    template = _campaign_fixture(tmp_path / "template.xlsx", blank_rows=4)
    source = tmp_path / "source.xlsx"
    cw.write_campaign_workbook(str(template), str(source), "Campaign", "Fivetran", [
        {"Source File/Table Name": "Campaign", "Source Field": "old", "Column": "Old",
         "Data Type": "string", "Nullable": "TRUE", "Key": "", "PII": "FALSE", "Transformation Logic": ""},
    ])
    remove = dd.ReviewItem("remove", "EXTRA_COLUMN", "medium", "deterministic", "all", "", "Old", "", "", "",
                           dd.Proposal("Old", "string", "REMOVE", "code does not produce it", spec_name="Old"))
    reject_add = dd.ReviewItem("reject-add", "MISSING_COLUMN", "medium", "deterministic", "all", "", "New", "", "", "",
                               dd.Proposal("New", "string", "ADD", "not in spec"))
    defer_add = dd.ReviewItem("defer-add", "MISSING_COLUMN", "medium", "deterministic", "all", "", "Later", "", "", "",
                              dd.Proposal("Later", "string", "ADD", "not in spec"))
    out = tmp_path / "applied.xlsx"
    dd.run_apply([remove, reject_add, defer_add], {
        "remove": {"verdict": "accept"}, "reject-add": {"verdict": "reject"},
        "defer-add": {"verdict": "defer"},
    }, str(out), source_spec=str(source))
    assert not dd.parse_spec(str(out)).columns
    notes = "\n".join(_note_only_comments(out)).lower()
    assert "accepted" in notes and "rejected" in notes and "deferred" in notes


def test_apply_recase_preserves_owner_comment_without_source_field(tmp_path):
    template = _campaign_fixture(tmp_path / "template.xlsx", blank_rows=2)
    source = tmp_path / "source.xlsx"
    cw.write_campaign_workbook(str(template), str(source), "Campaign", "Fivetran", [
        {"Source File/Table Name": "Campaign", "Source Field": "", "Column": "CampaignId",
         "Data Type": "string", "Nullable": "TRUE", "Key": "", "PII": "FALSE", "Transformation Logic": "",
         "Review Note": ('owner note\nPROPOSAL: {"kind":"RECASE","column":"CampaignId",'
                         '"current":"CampaignId","proposed":"CampaignID"}')},
    ])
    item = dd.ReviewItem("recase", "CASE_MISMATCH", "medium", "deterministic", "all", "", "CampaignId", "", "", "",
                         dd.Proposal("CampaignID", "string", "RECASE", "was `CampaignId`", spec_name="CampaignId"))
    out = tmp_path / "applied.xlsx"
    dd.run_apply([item], {"recase": {"verdict": "accept"}}, str(out), source_spec=str(source))
    assert _comments_for(out, "CampaignID") == (
        'owner note\nPROPOSAL: {"kind":"RECASE","column":"CampaignId","current":"CampaignId",'
        '"proposed":"CampaignID"}\n'
        'ACCEPTED: {"kind":"RECASE","column":"CampaignId","current":"CampaignId",'
        '"proposed":"CampaignID"}')


@pytest.mark.parametrize("verdict", ["accept", "reject", "defer"])
@pytest.mark.parametrize(("kind", "column"), [
    ("JOIN_CONDITION_DRIFT", "JoinTarget"),
    ("FILTER_MISMATCH", ""),
    ("LINEAGE_GAP", "MissingColumn"),
])
def test_apply_unmatched_findings_write_one_structured_decision_note(tmp_path, verdict, kind, column):
    template = _campaign_fixture(tmp_path / "template.xlsx", blank_rows=3)
    source = tmp_path / "source.xlsx"
    cw.write_campaign_workbook(str(template), str(source), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"),
    ])
    item = dd.ReviewItem("finding", kind, "medium", "llm-unsure", "all", "", column,
                         "current value", "proposed value", "unsure")
    output = tmp_path / f"{kind}-{verdict}.xlsx"

    dd.run_apply([item], {item.id: {"verdict": verdict, "note": "runner note"}}, str(output),
                 source_spec=str(source))

    comments = _note_only_comments(output)
    assert len(comments) == 1
    prefix = {"accept": "ACCEPTED", "reject": "REJECTED", "defer": "DEFERRED"}[verdict]
    marker = comments[0]
    assert marker.startswith(prefix + ": ")
    assert json.loads(marker.split(": ", 1)[1]) == {
        "kind": kind, "column": column, "current": "current value",
        "proposed": "proposed value", "note": "runner note",
    }
    assert [column.bronze_field for column in dd.parse_spec(str(output)).columns] == ["CreatedDateTime"]


def test_apply_writes_distinct_campaign_outputs_for_same_basename_sources(tmp_path):
    first_dir, second_dir = tmp_path / "first", tmp_path / "second"
    first_dir.mkdir()
    second_dir.mkdir()
    first = _campaign_fixture(first_dir / "same.xlsx")
    second = _campaign_fixture(second_dir / "same.xlsx")
    fix = dd.Proposal("CreatedDateTime", "timestamp", "RETYPE", "type `datetime`", spec_name="CreatedDateTime")
    items = [
        dd.ReviewItem(dd._review_id("all", "", "CreatedDateTime", "TYPE_MISMATCH", str(first)), "TYPE_MISMATCH",
                      "medium", "deterministic", "all", "", "CreatedDateTime", "datetime", "timestamp", "", fix,
                      str(first)),
        dd.ReviewItem(dd._review_id("all", "", "CreatedDateTime", "TYPE_MISMATCH", str(second)), "TYPE_MISMATCH",
                      "medium", "deterministic", "all", "", "CreatedDateTime", "datetime", "timestamp", "", fix,
                      str(second)),
    ]
    dd.run_apply(items, {item.id: {"verdict": "accept"} for item in items}, str(tmp_path / "applied.xlsx"))
    outputs = sorted((tmp_path / "applied.applied").glob("*.xlsx"))
    assert len(outputs) == 2 and outputs[0].name != outputs[1].name
    assert all(dd.parse_spec(str(path)).columns[0].bronze_type == "timestamp" for path in outputs)
    manifest = json.loads((tmp_path / "applied.outputs.json").read_text())
    assert set(manifest["reviewed_specs"]) == {str(path) for path in outputs}


def test_apply_manifest_reports_single_finding_source_output(tmp_path):
    source = _campaign_fixture(tmp_path / "source.xlsx")
    fix = dd.Proposal("CreatedDateTime", "timestamp", "RETYPE", "type `datetime`",
                      spec_name="CreatedDateTime")
    item = dd.ReviewItem(
        dd._review_id("all", "", "CreatedDateTime", "TYPE_MISMATCH", str(source)),
        "TYPE_MISMATCH", "medium", "deterministic", "all", "", "CreatedDateTime",
        "datetime", "timestamp", "", fix, str(source))
    stem = str(tmp_path / "reviewed")

    dd.run_apply([item], {item.id: {"verdict": "accept"}}, stem)

    assert json.loads(Path(stem + ".outputs.json").read_text()) == {
        "reviewed_specs": [stem + ".proposed.xlsx"]
    }


def test_apply_writes_campaign_outputs_for_mixed_campaign_and_legacy_sources(tmp_path):
    campaign = _campaign_fixture(tmp_path / "campaign.xlsx")
    legacy = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Legacy.xlsx"
    _write_cleansed_xlsx(str(legacy))
    template = _campaign_fixture(tmp_path / "template.xlsx")
    campaign_fix = dd.Proposal("CreatedDateTime", "timestamp", "RETYPE", "type `datetime`",
                               spec_name="CreatedDateTime")
    legacy_fix = dd.Proposal("CampaignId", "integer", "RETYPE", "type `string`", spec_name="CampaignId")
    items = [
        dd.ReviewItem(dd._review_id("all", "", "CreatedDateTime", "TYPE_MISMATCH", str(campaign)),
                      "TYPE_MISMATCH", "medium", "deterministic", "all", "", "CreatedDateTime", "datetime",
                      "timestamp", "", campaign_fix, str(campaign)),
        dd.ReviewItem(dd._review_id("all", "", "CampaignId", "TYPE_MISMATCH", str(legacy)),
                      "TYPE_MISMATCH", "medium", "deterministic", "all", "", "CampaignId", "string",
                      "integer", "", legacy_fix, str(legacy)),
    ]
    dd.run_apply(items, {item.id: {"verdict": "accept"} for item in items}, str(tmp_path / "applied.xlsx"),
                 campaign_template=str(template))
    outputs = sorted((tmp_path / "applied.applied").glob("*.xlsx"))
    assert len(outputs) == 2 and len({path.name for path in outputs}) == 2
    assert all(cw.is_campaign_workbook(str(path)) for path in outputs)
    columns = [{column.bronze_field: column.bronze_type for column in dd.parse_spec(str(path)).columns}
               for path in outputs]
    assert {"CreatedDateTime": "timestamp"} in columns
    assert {"CampaignId": "integer", "IsArchived": "boolean", "Meta_Ignore": "string"} in columns


def test_apply_writes_campaign_workbook_with_accept_reject_defer(tmp_path):
    template = _campaign_fixture(tmp_path / "template.xlsx", blank_rows=4)
    source = tmp_path / "in.xlsx"
    cw.write_campaign_workbook(str(template), str(source), "Campaign", "Fivetran", [
        {"Source File/Table Name": "Campaign", "Source Field": "created_at", "Column": "CreatedDateTime",
         "Data Type": "datetime", "Nullable": "TRUE", "Key": "", "PII": "FALSE", "Transformation Logic": ""},
        {"Source File/Table Name": "Campaign", "Source Field": "campaign_id", "Column": "CampaignId",
         "Data Type": "string", "Nullable": "TRUE", "Key": "", "PII": "FALSE", "Transformation Logic": ""},
        {"Source File/Table Name": "Campaign", "Source Field": "campaign_channel", "Column": "CampaignChannel",
         "Data Type": "string", "Nullable": "TRUE", "Key": "", "PII": "FALSE", "Transformation Logic": ""},
    ])
    items = _review_items_for_type_case_and_defer()
    decisions = {
        items[0].id: {"verdict": "accept"},
        items[1].id: {"verdict": "reject"},
        items[2].id: {"verdict": "defer", "note": "ask owner"},
    }
    out = tmp_path / "approved.xlsx"
    dd.run_apply(items, decisions, str(out), source_spec=str(source))
    parsed = dd.parse_spec(str(out))
    assert {column.bronze_field: column.bronze_type for column in parsed.columns} == {
        "CreatedDateTime": "timestamp", "CampaignId": "string", "CampaignChannel": "string"}
    expected = {
        "CreatedDateTime": ("ACCEPTED", {
            "kind": "RETYPE", "column": "CreatedDateTime", "current": "datetime", "proposed": "timestamp"}),
        "CampaignId": ("REJECTED", {
            "kind": "RECASE", "column": "CampaignId", "current": "CampaignId", "proposed": "CampaignID"}),
        "CampaignChannel": ("DEFERRED", {
            "kind": "RETYPE", "column": "CampaignChannel", "current": "string", "proposed": "integer",
            "note": "ask owner"}),
    }
    for column, (prefix, payload) in expected.items():
        marker = _comments_for(out, column)
        assert marker.startswith(prefix + ": ")
        assert json.loads(marker.split(": ", 1)[1]) == payload


def test_apply_accept_materialises_shape_and_transform_proposals(tmp_path):
    template = _campaign_fixture(tmp_path / "template.xlsx", blank_rows=8)
    source = tmp_path / "source.xlsx"
    cw.write_campaign_workbook(str(template), str(source), "Campaign", "Fivetran", [
        _campaign_row("created_at", "CreatedDateTime", "datetime"),
        _campaign_row("campaign_id", "CampaignId"),
        _campaign_row("old", "OldField"),
        {**_campaign_row("amount", "Calculated"), "Transformation Logic": "spec_transform"},
    ])
    items = [
        dd.ReviewItem("type", "TYPE_MISMATCH", "medium", "deterministic", "all", "",
                      "CreatedDateTime", "datetime", "timestamp", "",
                      dd.Proposal("CreatedDateTime", "timestamp", "RETYPE", "type `datetime`", "",
                                  spec_name="CreatedDateTime", spec_type="datetime")),
        dd.ReviewItem("case", "CASE_MISMATCH", "medium", "deterministic", "all", "",
                      "CampaignId", "CampaignId", "CampaignID", "",
                      dd.Proposal("CampaignID", "string", "RECASE", "was `CampaignId`", "",
                                  spec_name="CampaignId", spec_type="string")),
        dd.ReviewItem("add", "MISSING_COLUMN", "medium", "deterministic", "all", "",
                      "EventBrazeId", "", "string", "",
                      dd.Proposal("EventBrazeId", "string", "ADD", "not in spec", "code_add_transform")),
        dd.ReviewItem("remove", "EXTRA_COLUMN", "medium", "deterministic", "all", "",
                      "OldField", "string", "", "",
                      dd.Proposal("OldField", "string", "REMOVE", "not in code", "",
                                  spec_name="OldField", spec_type="string")),
        dd.ReviewItem("transform", "TRANSFORM_DRIFT", "medium", "llm-different", "all", "",
                      "Calculated", "spec_transform", "code_transform", "different"),
    ]
    output = tmp_path / "accepted.xlsx"

    dd.run_apply(items, {item.id: {"verdict": "accept"} for item in items}, str(output),
                 source_spec=str(source))

    parsed = {column.bronze_field: (column.bronze_type, column.transform_text)
              for column in dd.parse_spec(str(output)).columns}
    assert parsed == {
        "CreatedDateTime": ("timestamp", ""),
        "CampaignID": ("string", ""),
        "EventBrazeId": ("string", "code_add_transform"),
        "Calculated": ("string", "code_transform"),
    }


@pytest.mark.parametrize("verdict", ["reject", "defer"])
def test_apply_reject_and_defer_keep_current_transform(tmp_path, verdict):
    template = _campaign_fixture(tmp_path / "template.xlsx", blank_rows=2)
    source = tmp_path / "source.xlsx"
    cw.write_campaign_workbook(str(template), str(source), "Campaign", "Fivetran", [
        {**_campaign_row("amount", "Calculated"), "Transformation Logic": "spec_transform"},
    ])
    item = dd.ReviewItem("transform", "TRANSFORM_DRIFT", "medium", "llm-different", "all", "",
                         "Calculated", "spec_transform", "code_transform", "different")
    output = tmp_path / f"{verdict}.xlsx"

    dd.run_apply([item], {item.id: {"verdict": verdict}}, str(output), source_spec=str(source))

    parsed = dd.parse_spec(str(output))
    assert parsed.columns[0].transform_text == "spec_transform"


def test_run_apply_writes_all_artifacts_and_tally(tmp_path):
    import os
    fix = dd.Proposal("Col", "int", "RETYPE", "type `str`", "")
    items = [
        dd.ReviewItem("id1","TYPE_MISMATCH","med","deterministic","all","Presented","Col","str","int","",fix),
        dd.ReviewItem("id2","TRANSFORM_DRIFT","high","llm-different","p1","Integrated","B","s","c","diff",None),
        dd.ReviewItem("id3","TRANSFORM_DRIFT","high","llm-different","p1","Integrated","D","s","c","diff",None),
        dd.ReviewItem("id4","JOIN_CONDITION_DRIFT","med","llm-unsure","p1","","J","s","c","?",None),
        dd.ReviewItem("id5","MISSING_COLUMN","low","deterministic","all","Presented","E","x","","",None),
    ]
    decisions = {"id1":{"verdict":"accept"}, "id2":{"verdict":"accept"},
                 "id3":{"verdict":"reject","note":"typo"}, "id4":{"verdict":"defer","note":"check keys"}}
    stem = str(tmp_path / "reviewed")
    tally = dd.run_apply(items, decisions, stem)
    assert os.path.exists(stem + ".proposed.xlsx")
    assert os.path.exists(stem + ".spec-fixes.md")
    assert os.path.exists(stem + ".code-bugs.md")
    assert os.path.exists(stem + ".open-questions.md")
    assert json.loads(Path(stem + ".outputs.json").read_text()) == {
        "reviewed_specs": [stem + ".proposed.xlsx"]
    }
    assert "spec-applied 1" in tally and "spec-fixes 1" in tally
    assert "code-bugs 1" in tally and "open-questions 1" in tally
    assert "unreviewed 1" in tally
    assert "typo" in open(stem + ".code-bugs.md").read()


# --- harden: propose_spec carries structured original spec name/type ---

def test_propose_spec_records_original_spec_name_and_type():
    spec = dd.SpecTable("c", "s", "t", "Synerise", "", [
        dd.SpecColumn("", "", "StockValue", "decimal", None, "", "", "", False),  # RETYPE target
        dd.SpecColumn("", "", "CanvasId", "string", None, "", "", "", False),     # RECASE target
    ])
    code = dd.CodeTable("t", ["Synerise", "t"], "", [
        dd.CodeColumn("", "StockValue", "double", ""),   # type drift -> RETYPE
        dd.CodeColumn("", "CanvasID", "string", ""),     # case drift -> RECASE
    ])
    by_change = {p.change: p for p in dd.propose_spec(spec, code)}
    assert by_change["RETYPE"].spec_name == "StockValue" and by_change["RETYPE"].spec_type == "decimal"
    assert by_change["RECASE"].spec_name == "CanvasId" and by_change["RECASE"].column == "CanvasID"


# --- multi-repo: module resolution + SQL view resolution across several roots ---

def test_resolve_module_path_searches_multiple_roots(tmp_path):
    # module lives in the SECOND root only; a single-root search misses it, multi-root finds it.
    other = tmp_path / "other_repo"
    (other / "pkg").mkdir(parents=True)
    (other / "pkg" / "mod.py").write_text("x = 1\n")
    assert dd._resolve_module_path("pkg.mod", FIX) is None
    assert dd._resolve_module_path("pkg.mod", [FIX, str(other)]).endswith("pkg/mod.py")


def test_resolve_module_path_caches_repeated_repository_search(tmp_path):
    root = tmp_path / "repo"
    (root / "pkg").mkdir(parents=True)
    (root / "pkg" / "mod.py").write_text("x = 1\n")
    dd._resolve_module_path_cached.cache_clear()
    assert dd._resolve_module_path("pkg.mod", [str(root)])
    assert dd._resolve_module_path("pkg.mod", [str(root)])
    assert dd._resolve_module_path_cached.cache_info().hits == 1


def test_extract_code_caches_repeated_pipeline_parse():
    path = os.path.join(FIX, "mini.pipeline.yml")
    dd._extract_code_cached.cache_clear()
    assert dd.extract_code(path, FIX) is dd.extract_code(path, FIX)
    assert dd._extract_code_cached.cache_info().hits == 1
    assert path in dd.extract_code(path, FIX).source_module_paths


def test_find_view_resolves_and_captures_view_expressions():
    ct = dd.find_view(FIX, "synerise", "mini_event_served")
    assert ct is not None and ct.name == "synerise.mini_event_served"
    assert any(path.endswith("mini_views.sql") for path in ct.source_module_paths)
    assert ct.action_filter == "E.Action = 'client.add'"
    assert "synerise.mini_event" in ct.source_tables
    assert any(j.join_type == "left" for j in ct.joins)
    by = {c.bronze_field: c for c in ct.columns}
    assert by["CustomerAccountSyneriseId"].transform_expr == ""          # passthrough
    assert "COALESCE" in by["IpAddress"].transform_expr                  # real transform captured
    assert by["SourceTime"].source_field == "time"                      # rename source captured


@pytest.mark.parametrize("layer", ["View", "Derived"])
def test_diff_dimension_uses_view_for_served_layer(layer):
    # The banner code does not produce this served column. Its resolved CREATE VIEW does.
    view_layer = dd.SpecTable("", "synerise", "mini_event_served", "", "", [
        dd.SpecColumn("", "", "IpAddress", "string", None, "", "", "coalesce to 'unknown'", False),
    ], layer=layer)
    dimspec = dd.DimensionSpec(layers=[view_layer])
    banner = {"b": dd.CodeTable("banner", ["x"], "", [])}   # banner produces nothing for the View layer
    view_code = dd.find_view(FIX, "synerise", "mini_event_served")

    without = diff_kinds(d for d, _ in dd.diff_dimension_grouped(dimspec, banner))
    with_view = diff_kinds(d for d, _ in dd.diff_dimension_grouped(dimspec, banner, view_code=view_code))
    assert "MISSING_COLUMN" in without            # banner alone can't satisfy the View layer
    assert "MISSING_COLUMN" not in with_view       # the view supplies the column
    assert any(c.transform_expr for c in view_code.columns if c.bronze_field == "IpAddress")


def diff_kinds(drifts):
    return {d.kind for d in drifts}


# --- proposed spec IS a spec, in the campaign (Cleansed Mapping) format, whatever the input was ---

def test_campaign_spec_output_round_trips_through_parser(tmp_path):
    spec = dd.SpecTable("c", "braze", "Canvas_step", "Fivetran", "", [
        dd.SpecColumn("id", "string", "CanvasStepId", "string", False, "PK", "False", "", False),
        dd.SpecColumn("", "", "CanvasStep", "string", True, "", "False", "trim", False),
    ])
    # code renames one col's case and adds a new one -> proposals cover KEEP/RECASE/ADD
    code = dd.CodeTable("t", ["braze", "Canvas_step"], "", [
        dd.CodeColumn("id", "CanvasStepId", "string", ""),
        dd.CodeColumn("", "CanvasStep", "string", "TRIM(step)"),
        dd.CodeColumn("", "IsChannelEmail", "boolean", ""),
    ])
    props = dd.propose_spec(spec, code)
    rows = dd._resulting_spec_rows("braze.Canvas_step", spec.columns, props)
    out = tmp_path / dd.campaign_spec_filename("braze", "Canvas_step", "Fivetran")
    template = _campaign_fixture(tmp_path / "campaign-template.xlsx")
    cw.write_campaign_workbook(str(template), str(out), "Canvas_step", "Fivetran", rows)

    reparsed = dd.parse_spec(str(out))                 # must re-parse AS a Cleansed Mapping spec
    assert isinstance(reparsed, dd.SpecTable)
    assert reparsed.table == "Canvas_step" and reparsed.schema == "braze"
    assert reparsed.source_system == "Fivetran"
    names = {c.bronze_field for c in reparsed.columns}
    assert names == {"CanvasStepId", "CanvasStep", "IsChannelEmail"}
    by = {c.bronze_field: c for c in reparsed.columns}
    assert by["CanvasStep"].transform_text == "TRIM(step)"            # code expression baked in
    assert by["CanvasStepId"].cdc_role == "PK"                        # spec key preserved
    assert by["IsChannelEmail"].source_field == "IsChannelEmail"      # direct passthrough evidence


def test_dimension_correction_covers_presented_and_view_layers(monkeypatch):
    presented = dd.SpecTable("", "nucleus", "Dim_Campaign", "", "", [
        dd.SpecColumn("", "", "CampaignKey", "bigint", None, "", "", "", False),
    ], layer="Presented")
    view = dd.SpecTable("", "marketing", "dim_campaign", "", "", [
        dd.SpecColumn("", "", "CampaignKey", "bigint", None, "", "", "", False),
    ], layer="View")
    document = dd.DimensionSpec([presented, view], kind="presented")
    pipeline = dd.CodeTable("dim_campaign", [], "", [
        dd.CodeColumn("", "DimCampaignKey", "bigint", ""),
    ])
    served = dd.CodeTable("marketing.dim_campaign", [], "", [
        dd.CodeColumn("", "DimCampaignKey", "", ""),
    ])
    monkeypatch.setattr(dd, "parse_spec", lambda _path: document)
    monkeypatch.setattr(dd, "_discover_dim_ymls", lambda *_args: ["dim_campaign.pipeline.yml"])
    monkeypatch.setattr(dd, "extract_code", lambda *_args: pipeline)
    monkeypatch.setattr(dd, "find_view", lambda *_args: served)

    result = dd._run_specs(["mapping.xlsx"], ["repo"], {}, None, {})
    corrected = {item["table"]: item["rows"] for item in result["spec_props"]}

    for table in ("Dim_Campaign", "dim_campaign"):
        row = next(item for item in corrected[table] if item["Column"] == "DimCampaignKey")
        assert row["Data Type"] == "bigint"
        assert row["Source Field"] == "DimCampaignKey"


def test_resulting_rows_pull_transform_from_integrated_layer():
    # A dim/fact served (View) layer carries no transform text; the derivation lives in the Integrated
    # layer. The proposed spec must surface that, not leave the column blank.
    view = dd.SpecTable("", "s", "fact_x", "", "", [
        dd.SpecColumn("", "", "FactKey", "bigint", False, "PK", "", "", False),
    ], layer="View")
    code = dd.CodeTable("v", ["s", "fact_x"], "", [dd.CodeColumn("", "FactKey", "bigint", "")])
    props = dd.propose_spec(view, code)                              # code has no captured expr
    integ_tx = {"FactKey": "xxhash64 of MetaDataProviderKey + SiteCode"}
    rows = dd._resulting_spec_rows("s.fact_x", view.columns, props, extra_tx=integ_tx)
    row = next(r for r in rows if r["Column"] == "FactKey")
    assert row["Transformation Logic"] == "xxhash64 of MetaDataProviderKey + SiteCode"
    assert row["Nullable"] == "FALSE"                               # campaign format, not "No"


def test_spec_transform_map_merges_all_layers():
    # Logic may live in any layer; the map merges across all of them, Integrated winning per column.
    presented = dd.SpecTable("", "s", "t", "", "", [
        dd.SpecColumn("", "", "A", "string", None, "", "", "presented-A", False),   # only in Presented
        dd.SpecColumn("", "", "B", "string", None, "", "", "presented-B", False),
    ], layer="Presented")
    view = dd.SpecTable("", "s", "t", "", "", [
        dd.SpecColumn("", "", "A", "string", None, "", "", "", False),              # blank in View
    ], layer="View")
    integ = [dd.SpecColumn("", "", "B", "string", None, "", "", "integrated-B", False)]  # wins for B
    ds = dd.DimensionSpec(layers=[presented, view], integrated=integ)
    tx = dd._spec_transform_map(ds)
    assert tx["A"] == "presented-A"          # picked up from a non-Integrated layer
    assert tx["B"] == "integrated-B"         # Integrated wins over Presented for the same column


def test_resulting_rows_preserve_declared_meta_columns():
    # Meta_* columns are omitted from proposals (framework-produced) but declared in the source spec;
    # the proposed spec must keep them so no source column is silently dropped.
    spec = dd.SpecTable("", "s", "t", "", "", [
        dd.SpecColumn("", "", "Id", "string", False, "PK", "", "", False),
        dd.SpecColumn("", "", "Meta_SourceSlotId", "integer", None, "", "", "load date YYYYMMDD", True),
    ])
    code = dd.CodeTable("t", ["s", "t"], "", [dd.CodeColumn("", "Id", "string", "")])
    props = dd.propose_spec(spec, code)                              # excludes Meta_
    rows = dd._resulting_spec_rows("s.t", spec.columns, props)
    names = {r["Column"] for r in rows}
    assert "Meta_SourceSlotId" in names                             # preserved, not dropped
    meta = next(r for r in rows if r["Column"] == "Meta_SourceSlotId")
    assert meta["Transformation Logic"] == "load date YYYYMMDD"


def test_echo_spec_rows_preserves_every_source_column():
    # The low-confidence / no-code fallback: keep every source column verbatim, none dropped/added.
    cols = [dd.SpecColumn("src", "int", "A", "int", True, "PK", "TRUE", "cast", False),
            dd.SpecColumn("", "", "B", "string", None, "", "", "", False)]
    rows = dd._echo_spec_rows("s.t", cols, note="no implementing code found; spec preserved")
    assert [r["Column"] for r in rows] == ["A", "B"]
    assert rows[0]["Key"] == "PK" and rows[0]["Nullable"] == "TRUE" and rows[0]["Transformation Logic"] == "cast"
    assert all(r["Change"] == "no implementing code found; spec preserved" for r in rows)


def test_implementers_drops_sibling_tables():
    # Served dim has 4 columns. The base pipeline + its per-banner variant cover them; sibling tables
    # (address, type) that name-discovery swept in produce their own columns and must be dropped.
    view = dd.SpecTable("", "s", "dim_x", "", "", [
        dd.SpecColumn("", "", c, "string", None, "", "", "", False) for c in ("K", "A", "B", "C")
    ], layer="View")
    def ct(name, cols):
        return dd.CodeTable(name, ["s", name], "", [dd.CodeColumn("", c, "string", "") for c in cols])
    banners = {
        "dim_x":   ct("dim_x", ["K", "A", "B", "C"]),        # base: 4/4
        "bqui":    ct("dim_x_bqui", ["K", "A", "B", "C", "x"]),  # banner: 4/4 (+extra)
        "address": ct("dim_x_address", ["K", "Street", "City"]),  # sibling: 1/4
        "type":    ct("dim_x_type", ["TypeCode", "TypeName"]),    # sibling: 0/4
    }
    kept = dd._implementers(view.columns, banners)
    assert set(kept) == {"dim_x", "bqui"}
    # Nothing clears the bar -> keep the original set (better a wide union the check echoes than empty).
    only_siblings = {"address": banners["address"], "type": banners["type"]}
    assert dd._implementers(view.columns, only_siblings) == only_siblings


def test_view_reconcile_target_falls_back_to_banner_union():
    view = dd.SpecTable("", "s", "fact_x", "", "", [
        dd.SpecColumn("", "", "FactKey", "bigint", False, "PK", "", "", False),
        dd.SpecColumn("", "", "TotalQty", "decimal", True, "", "", "", False),
    ], layer="View")
    # A served CREATE VIEW is authoritative, returned as-is regardless of match.
    sv = dd.CodeTable("v", ["s", "fact_x"], "", [dd.CodeColumn("", "FactKey", "bigint", "")])
    assert dd._view_reconcile_target(sv, {}, view, "s.fact_x") is sv
    untyped = dd.CodeTable("v", ["s", "fact_x"], "", [dd.CodeColumn("", "FactKey", "", "")])
    typed = dd.CodeTable("sap", ["s", "fact_x"], "", [dd.CodeColumn("", "FactKey", "bigint", "")])
    resolved = dd._view_reconcile_target(untyped, {"sap": typed}, view, "s.fact_x")
    assert resolved is not untyped
    assert resolved.columns[0].bronze_type == "bigint"
    # No served view, but banner pipelines match the spec well (a fact served by its pipelines):
    # union the banners, don't echo.
    banners = {"sap": dd.CodeTable("sap", ["s", "fact_x"], "", [dd.CodeColumn("", "FactKey", "bigint", "")]),
               "obi": dd.CodeTable("obi", ["s", "fact_x"], "", [dd.CodeColumn("", "TotalQty", "decimal", "")])}
    target = dd._view_reconcile_target(None, banners, view, "s.fact_x")
    assert target is not None
    assert {c.bronze_field for c in target.columns} == {"FactKey", "TotalQty"}
    # Mis-paired discovery: a wide, different-granularity pipeline scores below CONFIDENT_PAIR ->
    # echo (None), so a wrong pairing never balloons the proposed spec.
    wrong = {"agg": dd.CodeTable("agg", ["s", "other"], "", [
        dd.CodeColumn("", f"C{i}", "string", "") for i in range(20)])}
    assert dd._view_reconcile_target(None, wrong, view, "s.fact_x") is None
    # Neither view nor banner code: None, so the caller echoes.
    assert dd._view_reconcile_target(None, {}, view, "s.fact_x") is None


def test_discover_dim_ymls_anchors_on_collapsed_served_spelling(tmp_path):
    # Served pipelines spell the stem collapsed (fact_stocksite); derived variants spell it out
    # (fact_stock_site_coreiq). Discovery for `fact_stock_site` must find the served set and its
    # source/banner sibling, NOT the different-granularity derived variants.
    for name in ("fact_stocksite", "fact_stocksite_OBI", "fact_stocksite_history",
                 "fact_stock_site_coreiq", "fact_stock_site_storagelocation", "svt_fact_stock_site_map"):
        (tmp_path / f"{name}.pipeline.yml").write_text("")
    found = {os.path.basename(p).replace(".pipeline.yml", "").lower()
             for p in dd._discover_dim_ymls(str(tmp_path), "fact_stock_site")}
    assert found == {"fact_stocksite", "fact_stocksite_obi", "fact_stocksite_history"}

    # No collapsed anchor -> fall back to the plain stem prefix rule, unchanged: it matches every
    # `<stem>_*` (sibling-table pruning happens later via _debanner/pairing, not at discovery).
    for name in ("dim_customer_account_bqui", "dim_customer_account_capl", "dim_customer_account_address_bqui"):
        (tmp_path / f"{name}.pipeline.yml").write_text("")
    dims = {os.path.basename(p).replace(".pipeline.yml", "").lower()
            for p in dd._discover_dim_ymls(str(tmp_path), "dim_customer_account")}
    assert dims == {"dim_customer_account_bqui", "dim_customer_account_capl", "dim_customer_account_address_bqui"}


def test_debanner_strips_fascia_suffix_only():
    assert dd._debanner("customer_pii.dim_customer_account_bqui") == "customer_pii.dim_customer_account"
    # a different-granularity variant is NOT collapsed to the base (avoids unioning a wider snapshot)
    assert dd._debanner("customer_pii.dim_customer_account_capl_current") == "customer_pii.dim_customer_account_capl_current"
    # a sibling table keeps its own stem (must NOT collapse to dim_customer_account)
    assert dd._debanner("customer_pii.dim_customer_account_address_bqui") == "customer_pii.dim_customer_account_address"
    # no banner suffix: unchanged
    assert dd._debanner("site_and_stock.fact_stock_site") == "site_and_stock.fact_stock_site"


def test_find_view_matches_per_banner_views(tmp_path):
    (tmp_path / "v.sql").write_text(
        "CREATE OR REPLACE VIEW cust.dim_account_bqui AS SELECT a.Id, a.Name FROM base.acct AS a;\n"
        "CREATE OR REPLACE VIEW cust.dim_account_capl AS SELECT a.Id, a.Name, a.Extra FROM base.acct AS a;\n"
        "CREATE OR REPLACE VIEW cust.dim_account_address_bqui AS SELECT a.Line1 FROM base.addr AS a;\n")
    ct = dd.find_view([str(tmp_path)], "cust", "dim_account")
    assert ct is not None
    names = {c.bronze_field for c in ct.columns}
    assert names == {"Id", "Name", "Extra"}          # both banners unioned
    assert "Line1" not in names                        # sibling table not swept in


def test_classify_mixed_sources_uses_relation_logic_and_generated_outputs():
    generated = [
        dd.SpecTable("", "nucleus", "Dim_Campaign", "", ""),
        dd.SpecTable("", "nucleus", "Dim_Canvas", "", ""),
    ]
    mixed = dd.SpecTable(
        "", "marketing_and_behaviour", "fact_campaign_event_aggregate_bqui", "", "",
        columns=[dd.SpecColumn("", "", "id", "string", True, "", "", "", False,
                               [dd.SourceContribution("nucleus.Dim_Campaign", "id"),
                                dd.SourceContribution("nucleus.fact_campaign_event", "id")])],
        relation_logic=[
            {"source_schema": "nucleus", "source_table": "Dim_Campaign", "temporary_name": "campaign"},
            {"source_schema": "nucleus", "source_table": "Dim_Canvas", "temporary_name": "canvas"},
            {"source_schema": "nucleus", "source_table": "fact_campaign_event", "temporary_name": "events"},
        ],
    )
    dd._classify_sources([*generated, mixed])
    assert mixed.dependencies == ["nucleus.Dim_Campaign", "nucleus.Dim_Canvas"]
    assert mixed.external_sources == ["nucleus.fact_campaign_event"]


def test_classify_sources_uses_unique_collapsed_generated_relation_name():
    generated = dd.SpecTable("", "nucleus", "Dim_Campaign_ConversionBehaviour", "", "")
    served = dd.SpecTable(
        "", "marketing", "combined", "", "",
        columns=[dd.SpecColumn("", "", "value", "string", True, "", "", "", False,
                               [dd.SourceContribution(
                                   "nucleus.dim_campaign_conversion_behaviour", "value")])],
    )
    dd._classify_sources([generated, served])
    assert served.dependencies == ["nucleus.Dim_Campaign_ConversionBehaviour"]
    assert served.external_sources == []


def test_classify_sources_excludes_temporary_alias_and_keeps_cleansed_base():
    relation = dd.SpecTable(
        "", "nucleus", "Dim_Campaign", "", "",
        columns=[dd.SpecColumn("", "", "id", "string", True, "", "", "", False,
                               [dd.SourceContribution("Temporary Table.Campaign", "id")])],
        relation_logic=[{"source_schema": "Cleansed", "source_table": "fivetran.braze.campaign",
                         "temporary_name": "Campaign"},
                        {"source_schema": "Nucleus", "source_table": "History_Braze.Event_Bqui",
                         "temporary_name": "historical"}],
    )
    dd._classify_sources([relation])
    assert relation.dependencies == []
    assert relation.external_sources == ["fivetran.braze.campaign", "History_Braze.Event_Bqui"]


def test_layerless_cleansed_self_named_contributor_is_external():
    relation = dd.SpecTable(
        "", "", "Campaign", "", "",
        columns=[dd.SpecColumn("", "", "CampaignId", "string", True, "", "", "", False,
                               [dd.SourceContribution("Campaign", "CampaignId")])],
    )
    dd._classify_sources([relation])
    assert relation.dependencies == []
    assert relation.external_sources == ["Campaign"]


def test_classify_sources_resolves_temporary_aliases_to_generated_outputs():
    generated = [
        dd.SpecTable("", "nucleus", "dim_canvas_conversion_behaviour", "", "", layer="Presented"),
        dd.SpecTable("", "nucleus", "Dim_Campaign_ConversionBehaviour", "", "", layer="Presented"),
    ]
    relation = dd.SpecTable(
        "", "nucleus", "dim_canvas_step_sequence", "", "",
        columns=[dd.SpecColumn("", "", "id", "string", True, "", "", "", False, [
            dd.SourceContribution("Temporary Table.CanvasConversionBehaviour", "id"),
            dd.SourceContribution("Temporary Table.CampaignConversionBehaviour", "id"),
            dd.SourceContribution("raw.orders", "id"),
        ])],
        relation_logic=[{"source_schema": "Cleansed", "source_table": "fivetran.braze.canvas_step_seq",
                         "temporary_name": "Canvas_StepSequence"}],
    )

    dd._classify_sources([*generated, relation])

    assert {dependency.casefold() for dependency in relation.dependencies} == {
        "nucleus.dim_canvas_conversion_behaviour", "nucleus.dim_campaign_conversionbehaviour",
    }
    assert relation.external_sources == ["fivetran.braze.canvas_step_seq", "raw.orders"]


def test_classify_sources_discards_prefixed_self_aliases_and_reviews_ambiguous_aliases():
    generated = [
        dd.SpecTable("", "nucleus", "dim_canvas_step", "", "", layer="Presented"),
        dd.SpecTable("", "nucleus", "dim_ambiguous", "", "", layer="Presented"),
        dd.SpecTable("", "other", "fact_ambiguous", "", "", layer="Presented"),
    ]
    relation = dd.SpecTable(
        "", "nucleus", "dim_canvas_step", "", "",
        columns=[dd.SpecColumn("", "", "id", "string", True, "", "", "", False, [
            dd.SourceContribution("Cleansed.fivetran.braze.canvas_step", "id"),
            dd.SourceContribution("historical.fivetran.braze.canvas_step", "id"),
            dd.SourceContribution("Temporary Table.fivetran.braze.canvas_step", "id"),
            dd.SourceContribution("Temporary Table.Ambiguous", "id"),
        ])],
        relation_logic=[
            {"source_schema": "Cleansed", "source_table": "fivetran.braze.canvas_step",
             "temporary_name": "CanvasStep"},
            {"source_schema": "Nucleus", "source_table": "History_Braze.Event_Bqui",
             "temporary_name": "historical"},
        ],
    )

    dd._classify_sources([*generated, relation])

    assert relation.dependencies == []
    assert relation.external_sources == ["fivetran.braze.canvas_step", "History_Braze.Event_Bqui"]
    assert any("Temporary Table.Ambiguous" in warning and "HUMAN REVIEW REQUIRED" in warning
               for warning in relation.warnings)


def _union_view_case(tmp_path):
    """A merged-cell Derived union spec and the served UNION view that implements it."""
    import openpyxl

    repo, specs, work = tmp_path / "repo", tmp_path / "specs", tmp_path / "work"
    (repo / "views").mkdir(parents=True)
    specs.mkdir()
    work.mkdir()
    (repo / "views" / "campaign.sql").write_text("""
CREATE VIEW marketing_and_behaviour.dim_campaign_canvas AS
SELECT CampaignKey AS CampaignCanvasKey, lower(CampaignName) AS Name, 1 AS IsCampaign
FROM nucleus.dim_campaign
UNION ALL
SELECT CanvasKey, lower(CanvasName), 0
FROM nucleus.dim_canvas
""")
    wb = openpyxl.Workbook()
    base = wb.active
    base.title = "Base Object to Table Mapping"
    for row in (["Base Object File/Table Name", "Join Type", "Join Condition"],
                ["nucleus.dim_campaign", None, None], ["nucleus.dim_canvas", "UNION", None],
                ["Derived/Presented views delivered by this design"],
                ["Delivered Database Schema Name", "Delivered Table Name", "Materialization"],
                ["marketing_and_behaviour", "dim_campaign_canvas", "view"]):
        base.append(row)
    derived = wb.create_sheet("Derived View")
    for row in (["Source Table", "Source Field", "Derived View Field Name", "Derived View Data Type",
                 "Derived View Nullable", "Transformation Logic"],
                ["nucleus.dim_campaign", "CampaignKey", "CampaignCanvasKey", "BIGINT", "False", "--"],
                ["nucleus.dim_canvas", "CanvasKey", None, None, None, "--"],
                ["nucleus.dim_campaign", "CampaignName", "Name", "STRING", "True", "upper(CampaignName)"],
                ["nucleus.dim_canvas", "CanvasName", None, None, None, "upper(CanvasName)"],
                ["nucleus.dim_campaign", "OldField", "OldField", "STRING", "True", "--"]):
        derived.append(row)
    for top in (2, 4):
        for column in "CDE":
            derived.merge_cells(f"{column}{top}:{column}{top + 1}")
    spec = specs / "Nucleus Derived Mapping - marketing_and_behaviour.dim_campaign_canvas.xlsx"
    wb.save(spec)
    args = [str(spec), "--repo", str(repo), "--agent", "--out", str(work),
            "--cache", str(work / ".drift_cache.json"), "--pending", str(work / "pending.json")]
    return repo, work, args


def _corrected_union_run(tmp_path):
    _repo, work, args = _union_view_case(tmp_path)
    dd.main(args)
    pending = json.loads((work / "pending.json").read_text())
    (work / ".drift_cache.json").write_text(json.dumps(
        {item["key"]: {"verdict": "different", "reason": "code lowercases"} for item in pending}))
    dd.main(args)
    return work, json.loads((work / "document.outputs.json").read_text())


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_corrected_spec_is_code_derived_for_every_union_branch(tmp_path):
    _work, manifest = _corrected_union_run(tmp_path)

    output = manifest["outputs"][0]
    columns = {column.bronze_field: column for column in
               dd.document_relations(dd.parse_mapping_document(output["spec"]))[0].columns}
    assert (manifest["status"], manifest["code_authoritative"]) == ("canonical_specs_ready", True)
    assert output["correction_source"] == "code"
    assert [(c.source_field, c.transform) for c in columns["Name"].contributors] == [
        ("CampaignName", "LOWER(CampaignName)"), ("CanvasName", "LOWER(CanvasName)")]
    assert [c.source_field for c in columns["CampaignCanvasKey"].contributors] == ["CampaignKey", "CanvasKey"]
    assert [c.transform for c in columns["IsCampaign"].contributors] == ["1", "0"]
    assert columns["IsCampaign"].bronze_type == "integer"
    assert output["code_derivation_changes"]["added"] == ["IsCampaign"]
    assert output["code_derivation_changes"]["removed"] == ["OldField"]
    assert output["inconsistency_summary"]["proposal"] == 2


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_corrected_spec_carries_a_checksummed_authoring_plan(tmp_path):
    work, manifest = _corrected_union_run(tmp_path)

    plan = manifest["outputs"][0]["authoring_plan"]
    assert plan["format"] == "sql-prefix-v1"
    assert Path(plan["path"]).is_relative_to(work / "corrected")
    assert dd._sha256(plan["path"]) == plan["sha256"]


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_relation_keeps_finding_correction_when_derivation_fails(tmp_path, monkeypatch):
    import resolve_start_mode

    def fail(*_args):
        raise ValueError("derivation unavailable")

    monkeypatch.setattr(resolve_start_mode, "resolve", fail)
    work, manifest = _corrected_union_run(tmp_path)

    assert manifest["outputs"][0]["correction_source"] == "findings"
    assert "authoring_plan" not in manifest["outputs"][0]
    assert not (work / dd.CODE_RESOLUTION_DIR).exists()


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_code_resolution_fails_closed_when_implementation_changes(tmp_path):
    repo, work, args = _union_view_case(tmp_path)
    dd.main(args)
    (repo / "views" / "campaign.sql").write_text("-- edited after the drift run\n")

    with pytest.raises(ValueError, match="implementation changed after derivation"):
        dd.load_code_resolution(str(work / dd.CODE_RESOLUTION_DIR))


def test_literal_union_branches_fix_the_column_type():
    import resolve_start_mode as rsm

    assert [rsm._literal_type(value) for value in ("1", "-7", "false", "'Braze'", "NULL", "a + 1")] == [
        "int", "int", "boolean", "string", "", None]


def test_start_mode_resolution_records_underivable_relation(tmp_path):
    import resolve_start_mode

    repo = tmp_path / "repo"
    repo.mkdir()
    unrelated = repo / "other.sql"
    unrelated.write_text("CREATE VIEW other.unrelated AS SELECT 1 AS One")
    spec = _derived_fixture(tmp_path / "Nucleus Derived Mapping - marketing_and_behaviour.Dim_Campaign.xlsx")

    result = resolve_start_mode.resolve({str(spec): [str(unrelated)]}, [str(repo)], tmp_path / "out")

    assert result["resolved"] == []
    assert result["unresolved"][0]["relation"]["table"] == "Dim_Campaign"
    assert "no executable projection" in result["unresolved"][0]["reason"]




def test_find_view_pairs_by_table_when_spec_schema_is_wrong(tmp_path):
    (tmp_path / "agg.sql").write_text(
        "CREATE OR REPLACE VIEW marketing_and_behaviour_pii.fact_agg AS SELECT 1 AS One FROM nucleus_pii.f")

    view = dd.find_view(str(tmp_path), "marketing_and_behaviour", "fact_agg")

    assert view is not None
    assert [column.bronze_field for column in view.columns] == ["One"]
    assert view.source_module_paths == [str(tmp_path / "agg.sql")]


def test_find_view_does_not_guess_between_schemas(tmp_path):
    (tmp_path / "a.sql").write_text("CREATE VIEW schema_a.fact_agg AS SELECT 1 AS One FROM t")
    (tmp_path / "b.sql").write_text("CREATE VIEW schema_b.fact_agg AS SELECT 2 AS Two FROM t")

    assert dd.find_view(str(tmp_path), "marketing_and_behaviour", "fact_agg") is None


def _prepared(kind, schema, table, *, depends_on=(), reads=(), columns=()):
    ns = types.SimpleNamespace
    relation = ns(schema=schema, table=table, catalog="", external_sources=list(reads),
                  columns=[ns(bronze_field=name, bronze_type="", source_type="", metadata={},
                              contributors=[ns(relation=rel, source_field=field) for rel, field in branches])
                           for name, branches in columns])
    return {"item": {"relation": {"catalog": "", "schema": schema, "table": table},
                     "dependencies": list(depends_on)},
            "evidence": {"kind": kind, "origins": {}}, "relation": relation,
            "code": ns(columns=[ns(bronze_field=name, bronze_type="") for name, _ in columns]),
            "derivation": [{"column": name, "type": "review"} for name, _ in columns]}


def test_pipeline_table_takes_the_name_its_served_view_reads():
    import resolve_start_mode as rsm

    table = _prepared("yml", "nucleus_pii", "Dim_Campaign_Event")
    view = _prepared("sql", "marketing_and_behaviour_pii", "fact_campaign_event_bqui",
                     depends_on=["nucleus_pii.Dim_Campaign_Event"], reads=["nucleus_pii.fact_campaign_event_bqui"])

    rsm._name_pipeline_tables_from_views([table, view])

    assert (table["relation"].schema, table["relation"].table) == ("nucleus_pii", "fact_campaign_event_bqui")


def test_union_column_is_typed_from_tables_derived_by_an_earlier_run():
    import resolve_start_mode as rsm

    view = _prepared("sql", "mb", "union_bqui", columns=[
        ("ConversionBehaviourId", [("nucleus.dim_campaign_cb", "CampaignCbId"),
                                   ("nucleus.dim_canvas_cb", "CanvasCbId")])])
    ns = types.SimpleNamespace
    siblings = {"nucleus.dim_campaign_cb": ns(columns=[ns(bronze_field="CampaignCbId", bronze_type="string")]),
                "nucleus.dim_canvas_cb": ns(columns=[ns(bronze_field="CanvasCbId", bronze_type="string")])}

    rsm._infer_sibling_types([view], siblings)

    assert view["relation"].columns[0].bronze_type == dd.canonical_type("string")
    assert view["derivation"][0]["type"] == "code"


def test_union_column_stays_untyped_when_branch_types_disagree():
    import resolve_start_mode as rsm

    view = _prepared("sql", "mb", "union_bqui", columns=[
        ("Flag", [("nucleus.a", "Flag"), ("nucleus.b", "Flag")])])
    ns = types.SimpleNamespace
    siblings = {"nucleus.a": ns(columns=[ns(bronze_field="Flag", bronze_type="boolean")]),
                "nucleus.b": ns(columns=[ns(bronze_field="Flag", bronze_type="int")])}

    rsm._infer_sibling_types([view], siblings)

    assert view["relation"].columns[0].bronze_type == ""


def _classified(name, pii, branches=()):
    ns = types.SimpleNamespace
    return ns(bronze_field=name, pii=pii, metadata={"Classification Review": "x"},
              contributors=[ns(relation=rel, source_field=field) for rel, field in branches])


def _classification_entry(monkeypatch, declared, derived):
    import resolve_start_mode as rsm
    monkeypatch.setattr(rsm.authoritative, "_source_relation",
                        lambda _documents, _relation: types.SimpleNamespace(columns=declared))
    return {"documents": [], "item": {"relation": {}},
            "relation": types.SimpleNamespace(columns=derived),
            "derivation": [{"column": c.bronze_field, "pii": "review", "classification": {"pii": ""}}
                           for c in derived]}


def test_code_derived_column_keeps_the_spec_classification(monkeypatch):
    import resolve_start_mode as rsm
    derived = [_classified("CampaignId", "TBD_NEEDS_REVIEW"), _classified("Meta_DataHash", ""),
               _classified("Banner", ""), _classified("Unknown", "")]
    entry = _classification_entry(monkeypatch, [_classified("CampaignId", "False")], derived)

    rsm._carry_declared_classification([entry])

    assert [c.pii for c in derived] == ["False", "False", "False", "False"]
    assert [d["pii"] for d in entry["derivation"]] == ["source_spec", "framework", "framework", "code_only_default"]
    assert "Classification Review" not in derived[0].metadata


def test_renamed_column_takes_the_classification_of_the_same_sources(monkeypatch):
    import resolve_start_mode as rsm
    branches = [("nucleus.a", "CampaignCbId"), ("nucleus.b", "CanvasCbId")]
    derived = [_classified("ConversionBehaviourId", "", branches)]
    entry = _classification_entry(
        monkeypatch, [_classified("CampaignCanvasConversionBehaviourId", "LIMITED", branches)], derived)

    rsm._carry_declared_classification([entry])

    assert derived[0].pii == "LIMITED"


def _pipeline(path, columns):
    path.write_text("orientation: target\nname: x\ntarget:\n  lakeLocation: [x]\nschema:\n  columns:\n"
                    + "".join(f"    - name: {name}\n      dataType: StringType\n" for name in columns))
    return path


def _served_columns(*names):
    return [types.SimpleNamespace(bronze_field=name, is_meta=False) for name in names]


def test_pipeline_pairs_by_output_when_the_code_abbreviates_the_name(tmp_path):
    _pipeline(tmp_path / "dim_canvas_stepseq.pipeline.yml", ["CanvasStepSequenceId", "StepId"])
    _pipeline(tmp_path / "dim_canvas_tag.pipeline.yml", ["CanvasTagId"])

    found = dd._discover_by_output(str(tmp_path), "dim_canvas_step_sequence",
                                   _served_columns("CanvasStepSequenceId", "StepId"))

    assert [Path(path).name for path in found] == ["dim_canvas_stepseq.pipeline.yml"]


def test_output_pairing_requires_name_affinity(tmp_path):
    _pipeline(tmp_path / "campaign_a.pipeline.yml", ["CampaignKey", "CampaignId"])

    assert dd._discover_by_output(str(tmp_path), "dim_campaign",
                                  _served_columns("CampaignKey", "CampaignId")) == []


def _linked(table, schema, *, reads=()):
    relation = dd.SpecTable("", schema, table, "", "", external_sources=list(reads), relation_logic=[
        {"source_schema": source.split(".")[0], "source_table": source.split(".")[1]} for source in reads])
    return {"item": {"relation": {"catalog": "", "schema": schema, "table": table}}, "relation": relation}


def test_source_links_to_the_relation_named_after_it_when_several_views_read_it():
    import resolve_start_mode as rsm

    table = _linked("dim_campaign", "nucleus")
    served = _linked("dim_campaign_bqui", "mb", reads=["nucleus.dim_campaign"])
    union = _linked("dim_campaign_canvas_bqui", "mb", reads=["nucleus.dim_campaign"])

    rsm._link_by_physical_name([table, served, union])

    for view in (served, union):
        assert view["relation"].dependencies == ["nucleus.dim_campaign"]
        assert view["relation"].external_sources == []
        assert view["relation"].relation_logic[0]["source_table"] == "nucleus.dim_campaign"


def test_fact1_framework_columns_are_added_when_the_projection_omits_them():
    import resolve_start_mode as rsm

    entry = {"evidence": {"origins": {}, "nullability": {}, "framework_facts": {
                 "Meta_FactKeyHash": {"pyspark_expression": "xxhash64(col('EventKey'))",
                                      "provenance": "fact1 businessKeys"}}},
             "relation": types.SimpleNamespace(columns=[]), "code": types.SimpleNamespace(columns=[]),
             "derivation": []}

    rsm._add_framework_columns([entry])

    column = entry["relation"].columns[0]
    assert (column.bronze_field, column.bronze_type, column.transform_text) == (
        "Meta_FactKeyHash", dd.canonical_type("bigint"), "xxhash64(col('EventKey'))")
    assert entry["code"].columns[0].bronze_field == "Meta_FactKeyHash"


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_run_writes_its_summary_and_appends_to_the_run_log(tmp_path):
    _repo, work, args = _union_view_case(tmp_path)
    log = tmp_path / "shared" / "RUN_LOG.md"

    dd.main([argument for argument in args if argument != "--agent"] + ["--run-log", str(log)])
    dd.main([argument for argument in args if argument != "--agent"] + ["--run-log", str(log)])

    summary = (work / "run-summary.md").read_text()
    assert "| marketing_and_behaviour.dim_campaign_canvas | " in summary
    assert "| code | plan |" in summary
    lines = log.read_text().splitlines()
    assert len(lines) == 2
    assert lines[0].endswith("1/1 derived from code")


_TWO_CLASS_MODULE = '''
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, LongType

class DimCampaign(Transform):
    def transform(self):
        final_columns = ["CampaignID", "Budget"]
        df = df.withColumnRenamed("campaign_id", "CampaignID").select(*final_columns)
        schema = StructType([StructField("CampaignID", StringType(), True),
                             StructField("Budget", DecimalType(38, 9), True)])
        return {"df_default": df}

class DimTeam(Transform):
    def transform(self):
        return {"df_default": clean_team(df)}

def clean_team(df):
    return df.withColumnRenamed("team_id", "TeamID").select("TeamID", "TeamName", "RowCount")

def unused(df):
    return df.select("A", "B", "C", "D", "E", "F")
'''


def test_python_extraction_reads_only_the_class_the_pipeline_runs():
    campaign = dd.extract_python(_TWO_CLASS_MODULE, ["DimCampaign"])["columns"]
    team = dd.extract_python(_TWO_CLASS_MODULE, ["DimTeam"])["columns"]

    assert [(c.bronze_field, c.bronze_type) for c in campaign] == [
        ("CampaignID", dd.canonical_type("StringType")), ("Budget", dd.canonical_type("DecimalType"))]
    assert [c.bronze_field for c in team] == ["TeamID", "TeamName", "RowCount"]


def test_python_extraction_without_a_class_keeps_reading_the_whole_module():
    assert [c.bronze_field for c in dd.extract_python(_TWO_CLASS_MODULE)["columns"]] == ["A", "B", "C", "D", "E", "F"]


def test_struct_types_fill_a_select_by_name():
    source = '''
class T(Transform):
    def transform(self):
        schema = StructType([StructField("Amount", LongType(), True)])
        return df.select("Amount")
'''
    assert [(c.bronze_field, c.bronze_type) for c in dd.extract_python(source, ["T"])["columns"]] == [
        ("Amount", dd.canonical_type("LongType"))]


def test_module_resolves_in_a_flat_folder_only_when_its_name_is_unique(tmp_path):
    flat = tmp_path / "flat"
    flat.mkdir()
    (flat / "CitrusAdTransforms.py").write_text("")
    dd._resolve_module_path_cached.cache_clear()

    assert dd._resolve_module_path("kingfisher.transforms.source.CitrusAd.CitrusAdTransforms", str(flat)) == str(
        flat / "CitrusAdTransforms.py")
    (flat / "other").mkdir()
    (flat / "other" / "CitrusAdTransforms.py").write_text("")
    dd._resolve_module_path_cached.cache_clear()
    assert dd._resolve_module_path("kingfisher.transforms.source.CitrusAd.CitrusAdTransforms", str(flat)) is None


def _landing(name, yml, *, sources=()):
    relation = dd.SpecTable("", "", name.lower(), "", "", external_sources=list(sources))
    return {"evidence": {"kind": "yml"}, "relation": relation,
            "code": types.SimpleNamespace(name=name, source_module_paths=[yml])}


def test_landing_pipeline_takes_its_raw_table_from_the_raw_source_manifest(tmp_path):
    import resolve_start_mode as rsm

    manifest = tmp_path / "raw_sources.yml"
    manifest.write_text("version: 2\nsources:\n- name: citrusad\n  tables:\n"
                        "  - name: citrusadcampaign\n  - name: citrusadadrequestaggview\n")
    campaign = _landing("CitrusAdCampaign", "/c/CitrusAdCampaign.pipeline.yml")
    renamed = _landing("CitrusAdAdRequestView", "/c/CitrusAdAdRequestAggView.pipeline.yml")
    sourced = _landing("CitrusAdCampaign", "/c/CitrusAdCampaign.pipeline.yml", sources=["cleansed.x"])

    rsm._attach_raw_sources([campaign, renamed, sourced], rsm._raw_source_tables([tmp_path]))

    assert campaign["relation"].external_sources == ["citrusad.citrusadcampaign"]
    assert renamed["relation"].external_sources == ["citrusad.citrusadadrequestaggview"]
    assert sourced["relation"].external_sources == ["cleansed.x"]


_EMPTY_INPUT_MODULE = '''
class TransformCatalog(Transform):
    def transform(self):
        if count_source_records != 0:
            BannerId = (when(col("env") == 'EU_b-q', lit('BQUK'))
                        .when(col("env") == 'EU2', lit(None))
                        .when(col("env") == 'EU3', lit('CAPL')))
            df = (df.withColumn("BannerId", BannerId)
                    .withColumn("UpdatedDateTime", col("updated_at").cast(TimestampType()))
                    .withColumn("RecordDate", to_date(col("slot")))
                    .select("BannerId", "UpdatedDateTime", "RecordDate", "Name"))
        else:
            schema = StructType([StructField("BannerId", BooleanType(), False),
                                 StructField("UpdatedDateTime", StringType(), True),
                                 StructField("RecordDate", DateType(), True),
                                 StructField("Name", StringType(), True)])
        return {"df_default": df}
'''


def test_column_type_follows_the_data_path_before_the_empty_input_schema():
    extracted = dd.extract_python(_EMPTY_INPUT_MODULE, ["TransformCatalog"])

    assert {c.bronze_field: c.bronze_type for c in extracted["columns"]} == {
        "BannerId": "string", "UpdatedDateTime": dd.canonical_type("timestamp"),
        "RecordDate": "date", "Name": "string"}
    assert [(name, produced, declared) for name, produced, declared, _line in extracted["schema_conflicts"]] == [
        ("BannerId", "string", "boolean"), ("UpdatedDateTime", dd.canonical_type("timestamp"), "string")]


def test_expression_types_cover_casts_literals_and_known_functions():
    def kind(expression, **names):
        return dd._expression_type(ast.parse(expression, mode="eval").body,
                                   {name: ast.parse(value, mode="eval").body for name, value in names.items()})

    assert kind("col('a').cast('int')") == dd.canonical_type("int")
    assert kind("lit(1)") == "integer"
    assert kind("lit(True)") == "boolean"
    assert kind("xxhash64(col('a'))") == "bigint"
    assert kind("when(c, lit('A')).otherwise(lit(2))") == ""
    assert kind("when(c, lit(None))") == "null"
    assert kind("flag", flag="when(c, lit('Y')).otherwise(lit('N'))") == "string"
    assert kind("col('a')") == ""


def test_empty_input_schema_conflict_is_a_finding_for_the_code_owners():
    code = dd.CodeTable("CitrusAdCatalog", [], "", [dd.CodeColumn("", "BannerId", "string", "")],
                        schema_conflicts=[("BannerId", "string", "boolean", "Catalog.py:172")])
    spec = types.SimpleNamespace(action_filter="", columns=[])

    drifts = [d for d in dd.diff(spec, code) if d.kind == "HUMAN_REVIEW_REQUIRED"]

    assert [(d.column, d.spec_value, d.code_value) for d in drifts] == [("BannerId", "boolean", "string")]
    assert "Catalog.py:172" in drifts[0].note


def test_derivation_keeps_declared_precision_but_not_a_different_base_type(monkeypatch, tmp_path):
    import resolve_start_mode as rsm

    written = types.SimpleNamespace(columns=[dd.CodeColumn("", "BannerId", "string", ""),
                                             dd.CodeColumn("", "Budget", "decimal", "")])
    monkeypatch.setattr(dd._extract_code_cached, "__wrapped__", lambda path, roots: written)
    derived = [dd.SpecColumn("", "", "BannerId", "boolean", True, "", "", "", False),
               dd.SpecColumn("", "", "Budget", "decimal(38,9)", True, "", "", "", False)]
    code = [dd.CodeColumn("", "BannerId", "boolean", ""), dd.CodeColumn("", "Budget", "decimal(38,9)", "")]
    entry = {"evidence": {"kind": "yml", "path": tmp_path / "x.pipeline.yml",
                          "origins": {"bannerid": "Spark StructField", "budget": "Spark StructField"}},
             "relation": types.SimpleNamespace(columns=derived), "code": types.SimpleNamespace(columns=code),
             "derivation": [{"column": "BannerId", "type": "code"}, {"column": "Budget", "type": "code"}]}

    rsm._prefer_produced_types([entry], {"repo1": tmp_path})

    assert [c.bronze_type for c in derived] == ["string", "decimal(38,9)"]


def test_module_found_only_by_file_name_is_reported_for_confirmation(tmp_path):
    (tmp_path / "CitrusAdTransforms.py").write_text("class DimTeam(Transform):\n    def transform(self):\n"
                                                    "        return df.select('TeamID')\n")
    yml = tmp_path / "CitrusAdTeam.pipeline.yml"
    yml.write_text("name: CitrusAdTeam\norientation: source\ntransformations:\n  - function:\n"
                   "      module: kingfisher.transforms.source.CitrusAd.CitrusAdTransforms\n"
                   "      transformation: DimTeam\n")
    dd._resolve_module_path_cached.cache_clear()
    dd._extract_code_cached.cache_clear()

    code = dd.extract_code(str(yml), str(tmp_path))
    drifts = [d for d in dd.diff(types.SimpleNamespace(action_filter="", columns=[]), code)
              if d.kind == "MODULE_RESOLVED_BY_NAME"]

    assert [c.bronze_field for c in code.columns] == ["TeamID"]
    assert [(d.column, d.severity) for d in drifts] == [
        ("kingfisher.transforms.source.CitrusAd.CitrusAdTransforms", "low")]


def _without_module(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    shutil.copy(os.path.join(FIX, "mini.pipeline.yml"), repo / "mini.pipeline.yml")   # mini_transform.py left out
    dd._resolve_module_path_cached.cache_clear()
    dd._extract_code_cached.cache_clear()
    return repo


def test_missing_transform_module_is_recorded_on_the_code(tmp_path):
    repo = _without_module(tmp_path)

    code = dd.extract_code(str(repo / "mini.pipeline.yml"), str(repo))

    assert code.missing_modules == ["mini_transform"]


def test_code_with_a_missing_module_is_reported_instead_of_compared(tmp_path):
    repo = _without_module(tmp_path)
    code = dd.extract_code(str(repo / "mini.pipeline.yml"), str(repo))
    spec = types.SimpleNamespace(action_filter="", columns=[
        dd.SpecColumn("x", "string", "NotInCode", "string", True, "", "", "", False)])

    drifts = dd.diff(spec, code)

    assert [(d.kind, d.column, d.code_value, d.severity) for d in drifts] == [
        ("MISSING_MODULE", "mini_event", "mini_transform", "high")]


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_pinned_pipeline_with_a_missing_module_never_reconciles_the_spec(tmp_path):
    repo = _without_module(tmp_path)
    spec = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    _write_cleansed_xlsx(str(spec))
    out = tmp_path / "out"

    dd.main([str(spec), "--repo", str(repo), "--pipeline", str(repo / "mini.pipeline.yml"), "--out", str(out)])

    manifest = json.loads((out / "document.outputs.json").read_text())
    kinds = [item["kind"] for item in manifest["review_items"]]
    assert "MISSING_MODULE" in kinds
    assert not any((item.get("fix") or {}).get("change") == "REMOVE" for item in manifest["review_items"])
    assert all(output.get("correction_source") != "code" for output in manifest["outputs"])


def test_unreadable_pipeline_is_named_for_a_spec_that_found_no_code():
    readable = dd.CodeTable("CitrusAdCatalog", [], "")
    campaign = dd.CodeTable("CitrusAdCampaign", [], "", missing_modules=["pkg.CitrusAdTransforms"])
    team = dd.CodeTable("CitrusAdTeam", [], "", missing_modules=["pkg.CitrusAdTransforms"])
    spec = types.SimpleNamespace(source_system="CitrusAd", table="campaign")

    assert [code.name for code in dd._unreadable_candidates(spec, [readable, campaign, team])] == ["CitrusAdCampaign"]


def test_template_instruction_text_reads_as_empty():
    assert fcs._meaningful("<< Please replace this text with a description >>") == ""
    assert fcs._workbook_text("  << Please replace this text >>") == ""
    assert fcs._meaningful("Campaign attributes") == "Campaign attributes"


def test_template_placeholder_in_a_header_is_a_finding(tmp_path):
    import openpyxl

    path = tmp_path / "Nucleus Cleansed Mapping - X.campaign.xlsx"
    book = openpyxl.Workbook()
    book.active.title = "Source to Cleansed - Header"
    book.active["A4"], book.active["B4"] = "Target Table Description", "<< Please replace this text >>"
    book.create_sheet("Backfill")["A1"] = "<< Free format area >>"
    book.save(path)
    document = types.SimpleNamespace()

    items = []
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(dd, "document_relations",
                      lambda _: [dd.SpecTable("", "", "campaign", "", "")])
        items = dd._mapping_warning_items(str(path), document)

    assert [(item.kind, item.column) for item in items] == [("TEMPLATE_PLACEHOLDER", "B4")]


def test_workbook_failing_its_audit_is_never_left_as_an_output(tmp_path, monkeypatch):
    output = tmp_path / "team.xlsx"
    monkeypatch.setattr(cw, "audit_layer_workbook",
                        lambda path, template: {"status": "failed", "issues": ["Header contains 1 placeholder"]})
    relation = dd.SpecTable("", "citrusad", "team", "", "")

    with pytest.raises(ValueError, match=r"citrusad\.team \(team\.xlsx\) failed audit"):
        cw.write_canonical_workbook(dd.default_layer_template("silver"), str(output), relation, [])

    assert sorted(path.name for path in tmp_path.iterdir()) == []


def test_one_failing_relation_does_not_stop_a_folder_run(tmp_path, monkeypatch):
    specs = tmp_path / "specs"
    specs.mkdir()
    for name in ("Campaign", "Device"):
        _write_cleansed_xlsx(str(specs / f"Nucleus Cleansed Mapping - Fivetran.braze.{name}.xlsx"))
    real = dd._write_mapping_manifest

    def failing(source, *args, **kwargs):
        if "Device" in source:
            raise ValueError("generated layer workbook failed audit")
        return real(source, *args, **kwargs)

    monkeypatch.setattr(dd, "_write_mapping_manifest", failing)
    result = dd.run_mapping_directory(str(specs), out_dir=str(tmp_path / "out"))

    assert result["status"] == "incomplete"
    assert [Path(failure["path"]).name for failure in result["failures"]] == [
        "Nucleus Cleansed Mapping - Fivetran.braze.Device.xlsx"]
    assert len(result["outputs"]) >= 1


def test_imported_helper_module_travels_with_the_transform_as_an_approved_file(tmp_path):
    package = tmp_path / "demo"
    package.mkdir()
    constants = package / "keys.py"
    constants.write_text("from enum import Enum\nclass Keys(Enum):\n    VALUE = 80\n")
    implementation = package / "campaign.py"
    implementation.write_text('''
from demo.keys import Keys
def transform(df):
    provider_mapping = {"BQUI": Keys.VALUE.value}
    banner = "runtime"
    df = spark.sql("SELECT 'BQUI' AS Banner")
    df = df.withColumn("Meta_DataProviderKey", lit(provider_mapping[banner]))
    return df.select(col("Meta_DataProviderKey").cast(IntegerType()))
''')
    yml = tmp_path / "campaign.pipeline.yml"
    yml.write_text("name: campaign\norientation: source\ntransformations:\n  - function:\n"
                   "      module: demo.campaign\n      transformation: transform\n")
    dd._extract_code_cached.cache_clear()

    code = dd.extract_code(str(yml), str(tmp_path))
    approved = {Path(path).resolve() for path in code.source_module_paths}

    assert constants.resolve() in approved
    assert rcs._python_projection(implementation, approved)[0].bronze_field == "Meta_DataProviderKey"


def test_import_lookup_treats_a_rejected_path_as_absent(tmp_path, monkeypatch):
    import errno

    package = tmp_path / "demo"
    package.mkdir()
    (package / "keys.py").write_text("class Keys:\n    VALUE = 80\n")
    transform = package / "campaign.py"
    transform.write_text("from typing import Any\nfrom demo.keys import Keys\n")
    real = Path.is_file

    def volume_is_file(path):
        if path.name == "typing.py":   # a Volume answers EINVAL at the top of the mount
            raise OSError(errno.EINVAL, "Invalid argument", str(path))
        return real(path)

    monkeypatch.setattr(Path, "is_file", volume_is_file)

    assert dd._local_imports(str(transform)) == [str(package / "keys.py")]


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_unreadable_specification_is_listed_and_the_rest_of_the_folder_runs(tmp_path):
    import openpyxl

    specs = tmp_path / "specs"
    specs.mkdir()
    _write_cleansed_xlsx(str(specs / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"))
    book = openpyxl.Workbook()
    book.active.title = "Mapping"
    book.save(specs / "Nucleus Cleansed Mapping - Old.template.xlsx")
    out = tmp_path / "out"

    assert dd.main([str(specs), "--repo", FIX, "--out", str(out)]) == 0

    manifest = json.loads((out / "directory.outputs.json").read_text())
    assert manifest["status"] == "incomplete"
    assert [Path(failure["path"]).name for failure in manifest["failures"]] == [
        "Nucleus Cleansed Mapping - Old.template.xlsx"]
    assert manifest["outputs"]
    assert "Old.template.xlsx" in (out / "run-summary.md").read_text()


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_review_items_compare_only_with_the_pinned_pipeline(tmp_path):
    spec = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    _write_cleansed_xlsx(str(spec))
    other = dd._resolve_pinned_ymls(["other.pipeline.yml"], [FIX])
    other_name = dd.extract_code(other[0], FIX).name

    items = dd.mapping_review_items(str(spec), [FIX], {str(spec): other})

    assert {item.pipelines for item in items if item.pipelines} <= {other_name}


def test_pins_file_pins_specifications_in_a_folder_run(tmp_path):
    specs = [str(tmp_path / "Nucleus Cleansed Mapping - A.one.xlsx"), str(tmp_path / "Nucleus Cleansed Mapping - B.two.xlsx")]
    pins = tmp_path / "pins.csv"
    pins.write_text("# spec, pipeline\nNucleus Cleansed Mapping - A.one.xlsx, mini.pipeline.yml\n"
                    "Nucleus Cleansed Mapping - B.two\tother.pipeline.yml\nMissing.xlsx, mini.pipeline.yml\n")

    table = dd._pin_table(specs, [], str(pins), [FIX])

    assert {Path(spec).name: [Path(path).name for path in ymls] for spec, ymls in table.items()} == {
        "Nucleus Cleansed Mapping - A.one.xlsx": ["mini.pipeline.yml"],
        "Nucleus Cleansed Mapping - B.two.xlsx": ["other.pipeline.yml"]}


def test_pipeline_pin_applies_only_to_a_single_specification_run(capsys):
    assert dd._pin_table(["a.xlsx", "b.xlsx"], ["mini.pipeline.yml"], None, [FIX]) == {}
    assert "use --pins" in capsys.readouterr().err
    assert list(dd._pin_table(["a.xlsx"], ["mini.pipeline.yml"], None, [FIX])) == ["a.xlsx"]


def test_select_takes_completed_before_work_in_progress_and_skips_archive(tmp_path):
    for folder, name in [("Completed/Sourced to Cleansed", "Nucleus Cleansed Mapping - CitrusAd.team.xlsx"),
                         ("Work in progress", "Nucleus Cleansed Mapping - CitrusAd.team.xlsx"),
                         ("Work in progress", "Nucleus Cleansed Mapping - CitrusAd.wallet.xlsx"),
                         ("Archive", "Nucleus Cleansed Mapping - CitrusAd.catalog.xlsx"),
                         ("Completed", "Nucleus Cleansed Mapping - Braze.device.xlsx")]:
        (tmp_path / folder).mkdir(parents=True, exist_ok=True)
        (tmp_path / folder / name).write_text("")

    selected = dd._select_specs(str(tmp_path), ["citrusad"])

    assert [Path(path).relative_to(tmp_path).as_posix() for path in selected] == [
        "Completed/Sourced to Cleansed/Nucleus Cleansed Mapping - CitrusAd.team.xlsx",
        "Work in progress/Nucleus Cleansed Mapping - CitrusAd.wallet.xlsx"]


def test_delivery_mirrors_the_input_path_and_a_rerun_replaces_it(tmp_path, monkeypatch):
    import openpyxl

    monkeypatch.setattr(dd, "document_relations", lambda document: [types.SimpleNamespace(columns=[])])
    monkeypatch.setattr(dd, "parse_mapping_document", lambda path: None)
    run = tmp_path / "run"
    run.mkdir()
    for name in ("one.xlsx", "table.xlsx", "view.xlsx"):
        (run / name).write_text(name)
    root = tmp_path / "export"
    single = str(root / "Completed" / "Spec - one.xlsx")
    double = str(root / "Completed" / "Spec - two.xlsx")
    result = {"sources": {single: [str(run / "one.xlsx")], double: [str(run / "table.xlsx"), str(run / "view.xlsx")]},
              "outputs": [{"spec": str(run / "one.xlsx"), "correction_source": "code"}],
              "failures": [{"path": str(root / "Completed" / "Spec - old.xlsx"), "error": "unrecognised sheets"}]}
    deliver = tmp_path / "deliver"

    dd._deliver_specs(str(deliver), result, str(root), {}, "run-1")
    (run / "one.xlsx").write_text("rerun")
    dd._deliver_specs(str(deliver), {"sources": {single: [str(run / "one.xlsx")]}}, str(root), {}, "run-2")

    assert (deliver / "Completed" / "Spec - one.xlsx").read_text() == "rerun"
    assert sorted(p.name for p in (deliver / "Completed" / "Spec - two").iterdir()) == ["table.xlsx", "view.xlsx"]
    rows = {row[0]: row for row in openpyxl.load_workbook(deliver / "delivery-index.xlsx").active.iter_rows(
        min_row=2, values_only=True)}
    assert rows["Completed/Spec - one.xlsx"][2] == "run-2"
    assert rows["Completed/Spec - two.xlsx"][2] == "run-1"
    assert "unrecognised sheets" in rows["Completed/Spec - old.xlsx"][6]


def test_pairing_ignores_case_and_framework_metadata_columns():
    spec = types.SimpleNamespace(columns=[
        dd.SpecColumn("", "", name, "string", True, "", "", "", False) for name in ("PromotionId", "Name")])
    code = dd.CodeTable("promo", [], "", [dd.CodeColumn("", name, "string", "")
                                          for name in ("PromotionID", "Name", "Meta_DataHash", "Meta_SourceSlotId")])

    assert dd.pair(spec, [code])[0][0] == 1.0


def test_landing_pipeline_takes_types_from_its_generic_parse_transforms(tmp_path):
    yml = tmp_path / "wallet.pipeline.yml"
    yml.write_text("""name: wallet
orientation: source
transformations:
  - rename: {from: balance, to: Balance}
  - rename: {from: updated, to: UpdatedDate}
  - function:
      module: kingfisher.transforms.source.generic_transformations
      transformation: decimal_parse
      args:
        columns_to_decimal: [Balance]
        decimal_precision: 38
        decimal_scale: 18
  - function:
      module: kingfisher.transforms.source.generic_transformations
      transformation: dateparse
      args:
        columns_to_date: UpdatedDate
""")
    dd._extract_code_cached.cache_clear()

    types_by_name = {c.bronze_field: c.bronze_type for c in dd.extract_code(str(yml), str(tmp_path)).columns}

    assert types_by_name["Balance"] == "decimal(38,18)"
    assert types_by_name["UpdatedDate"] == "date"
    assert dd._generic_type_casts({"transformation": "booleanparse", "args": {"columns_to_boolean": ["IsActive"]}}) == [
        ("IsActive", "boolean")]


def test_raw_source_matches_a_pipeline_named_with_dots(tmp_path):
    import resolve_start_mode as rsm

    manifest = tmp_path / "raw_sources.yml"
    manifest.write_text("version: 2\nsources:\n- name: redpoint_sfx\n  tables:\n  - name: redpoint_sfx_account\n")
    landing = _landing("Redpoint_SFX", "/c/Redpoint_SFX.account.pipeline.yml")

    rsm._attach_raw_sources([landing], rsm._raw_source_tables([tmp_path]))

    assert landing["relation"].external_sources == ["redpoint_sfx.redpoint_sfx_account"]


def test_run_log_records_the_given_user(tmp_path):
    log = tmp_path / "RUN_LOG.md"

    dd._append_run_log(str(log), "/out/run", {"outputs": [], "status": "canonical_specs_ready"}, 1, "prajjawal.chomiyal")

    assert log.read_text().split(" | ")[1] == "prajjawal.chomiyal"


def test_pii_relations_are_published_under_the_plain_schema_and_readers_follow():
    import resolve_start_mode as rsm

    table = _linked("fact_event", "nucleus_pii")
    view = _linked("fact_event", "marketing_pii", reads=["nucleus_pii.fact_event"])
    view["relation"].dependencies = ["nucleus_pii.fact_event"]
    taken = _linked("dim_customer", "customer_pii")
    plain_twin = _linked("dim_customer", "customer")

    clashes = rsm._publish_pii_plain([table, view, taken, plain_twin])

    assert (table["relation"].schema, view["relation"].schema) == ("nucleus", "marketing")
    assert view["relation"].dependencies == ["nucleus.fact_event"]
    assert taken["relation"].schema == "customer_pii"
    assert clashes == ["customer_pii.dim_customer not published as customer.dim_customer: "
                       "that relation already exists in this run"]


def test_run_summary_counts_delivered_relations_and_lists_conflicts(tmp_path):
    result = {"status": "canonical_specs_ready", "outputs": [], "review_items": [],
              "conflicts": [{"relation": {"catalog": "", "schema": "sales", "table": "detail_dt"},
                             "sources": ["/specs/a.xlsx", "/specs/b.xlsx"]}]}

    summary = Path(dd._write_run_summary(str(tmp_path), result, 2, {"derived": 2})).read_text()

    assert "Derived from code: 0 of 0" in summary
    assert "`sales.detail_dt`: declared by `a.xlsx`, `b.xlsx`" in summary


def test_renamed_column_keeps_the_classification_of_the_spec_column_it_replaces(monkeypatch):
    import resolve_start_mode as rsm

    def spec_column(name, pii, source=""):
        return dd.SpecColumn(source, "", name, "string", True, "", pii, "", False)

    declared = [spec_column("EstimatedVisitCount", "False", "estimated_visits"),
                spec_column("FRCNumber", "True"), spec_column("OriginLoadType", ""),
                spec_column("PageViews", "False")]
    derived = [spec_column("EstimatedVisits", "", "estimated_visits"), spec_column("FCRNumber", ""),
               spec_column("NewCodeColumn", ""), spec_column("PageViews", "")]
    for column in derived:
        column.metadata = {}
    monkeypatch.setattr(rsm.authoritative, "_source_relation",
                        lambda documents, relation: types.SimpleNamespace(columns=declared))
    entry = {"documents": [], "item": {"relation": {}}, "relation": types.SimpleNamespace(columns=derived),
             "derivation": [{"column": c.bronze_field, "pii": "review", "classification": {"pii": ""}}
                            for c in derived]}

    rsm._carry_declared_classification([entry])

    assert {c.bronze_field: c.pii for c in derived} == {
        "EstimatedVisits": "False", "FCRNumber": "True", "NewCodeColumn": "False", "PageViews": "False"}
    assert {d["column"]: d["pii"] for d in entry["derivation"]}["NewCodeColumn"] == "code_only_default"


def test_a_later_transform_step_types_a_column_an_earlier_one_produced(tmp_path):
    package = tmp_path / "pkg"
    package.mkdir()
    (package / "visits.py").write_text(
        "class Visits(Transform):\n    def transform(self):\n"
        "        return df.select('Domain', 'RecordDate', 'EstimatedVisits')\n")
    (package / "record_field.py").write_text(
        "class RecordField(Transform):\n    def transform(self):\n"
        "        return df.withColumn('RecordDate', to_date(col('Meta_SourceSlotId').cast('string'), 'yyyyMMdd'))\n")
    yml = tmp_path / "visits.pipeline.yml"
    yml.write_text("name: visits\norientation: source\ntransformations:\n"
                   "  - function: {module: pkg.visits, transformation: Visits}\n"
                   "  - function: {module: pkg.record_field, transformation: RecordField}\n")
    dd._extract_code_cached.cache_clear()

    types_by_name = {c.bronze_field: c.bronze_type for c in dd.extract_code(str(yml), str(tmp_path)).columns}

    assert types_by_name["RecordDate"] == "date"


def test_pipeline_pinned_to_one_specification_is_not_a_candidate_for_another():
    pinned = dd.CodeTable("clicks_beta", [], "", source_module_paths=["/repo/clicks_beta.pipeline.yml"])
    own = dd.CodeTable("desktop", [], "", source_module_paths=["/repo/desktop.pipeline.yml"])
    pins = {"/specs/clicks.xlsx": ["/repo/clicks_beta.pipeline.yml"]}

    assert dd._unpinned([pinned, own], pins) == [own]
    assert dd._unpinned(["/repo/clicks_beta.pipeline.yml", "/repo/desktop.pipeline.yml"], pins) == [
        "/repo/desktop.pipeline.yml"]
    assert dd._unpinned([pinned, own], {}) == [pinned, own]


def test_columns_defaulted_to_non_personal_are_listed_for_designer_review(tmp_path):
    resolved = [{"relation": {"catalog": "", "schema": "web", "table": "clicks"},
                 "generation": {"columns": [{"column": "Clicks", "pii": "source_spec"},
                                            {"column": "BrowserFamily", "pii": "code_only_default"}]}}]
    defaulted = dd._pii_defaulted(resolved)
    result = {"status": "canonical_specs_ready", "outputs": [], "review_items": []}

    summary = Path(dd._write_run_summary(str(tmp_path), result, 1, {"pii_defaulted": defaulted})).read_text()

    assert defaulted == {"web.clicks": ["BrowserFamily"]}
    assert "## PII defaulted: for designer review" in summary
    assert "`web.clicks`: `BrowserFamily`" in summary


def test_saved_workbook_keeps_the_namespace_prefixes_excel_requires(tmp_path):
    import re, zipfile

    out = tmp_path / "out.xlsx"
    relation = dd.SpecTable("", "citrusad", "team", "", "")
    cw.write_canonical_workbook(dd.default_layer_template("silver"), str(out), relation, [])

    with zipfile.ZipFile(out) as archive:
        for name in archive.namelist():
            if not name.endswith(".xml") or name.startswith("customXml/"):
                continue
            text = archive.read(name).decode("utf-8", errors="ignore")
            root = re.search(r"<[A-Za-z][^?!>]*>", text)
            ignorable = re.search(r'mc:Ignorable="([^"]*)"', root.group()) if root else None
            assert not re.search(r"\bns\d+:", text), name
            if ignorable:
                assert all(f"xmlns:{prefix}=" in root.group() for prefix in ignorable.group(1).split()), name


def test_pin_resolves_as_written_relative_to_the_repo_and_refuses_an_ambiguous_name(tmp_path, capsys):
    repo = tmp_path / "repo"
    for folder in ("src/databricks/configs/target/dimensions", "src/databricks/configs/source/StaticSource"):
        (repo / folder).mkdir(parents=True)
        (repo / folder / "dim_banner.pipeline.yml").write_text("name: dim_banner\n")
    (repo / "src/databricks/configs/source/StaticSource/seller_name.pipeline.yml").write_text("name: seller\n")
    target = repo / "src/databricks/configs/target/dimensions/dim_banner.pipeline.yml"

    assert dd._resolve_pinned_yml("src/databricks/configs/target/dimensions/dim_banner.pipeline.yml",
                                  [str(repo)]) == str(target)
    assert dd._resolve_pinned_yml("configs/target/dimensions/dim_banner.pipeline.yml", [str(repo)]) == str(target)
    assert dd._resolve_pinned_yml("dim_banner.pipeline.yml", [str(repo)]) is None
    assert "2 pipelines share its file name" in capsys.readouterr().err
    assert dd._resolve_pinned_yml("seller_name.pipeline.yml", [str(repo)]).endswith("seller_name.pipeline.yml")
    assert "not found as written" in capsys.readouterr().err


def test_pipeline_whose_transformations_create_no_columns_writes_its_schema_columns(tmp_path):
    yml = tmp_path / "seller_name.pipeline.yml"
    yml.write_text("name: SellerName\norientation: source\nschema:\n  columns:\n"
                   "    - name: SellerName\n      dataType: StringType\n"
                   "    - name: SellerDescription\n      dataType: StringType\n")
    dd._extract_code_cached.cache_clear()

    code = dd.extract_code(str(yml), str(tmp_path))

    assert [(c.bronze_field, c.bronze_type) for c in code.columns] == [
        ("SellerName", "string"), ("SellerDescription", "string")]


def test_rename_only_pipeline_also_writes_the_schema_columns_it_does_not_rename(tmp_path):
    # CEV CHEQUE_v1 renames 7 of its 8 schema columns; TypeEnregistrement is written unrenamed.
    yml = tmp_path / "CHEQUE_v1.pipeline.yml"
    yml.write_text("name: Loyalty\norientation: source\nschema:\n  columns:\n"
                   "    - name: TypeEnregistrement\n      dataType: IntegerType\n"
                   "    - name: NoDeCarte\n      dataType: LongType\n"
                   "    - name: DateUtilisation\n      dataType: DateType\n"
                   "transformations:\n"
                   "  - rename:\n      from: NoDeCarte\n      to: CardNumber\n"
                   "  - rename:\n      from: DateUtilisation\n      to: LastUsedDate\n")
    dd._extract_code_cached.cache_clear()

    code = dd.extract_code(str(yml), str(tmp_path))

    assert [(c.source_field, c.bronze_field, c.bronze_type) for c in code.columns] == [
        ("NoDeCarte", "CardNumber", "bigint"), ("DateUtilisation", "LastUsedDate", "date"),
        ("TypeEnregistrement", "TypeEnregistrement", "integer")]


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_derivation_with_no_columns_keeps_the_specification(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "empty.pipeline.yml").write_text("name: empty\norientation: source\n")
    spec = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    _write_cleansed_xlsx(str(spec))
    out = tmp_path / "out"

    assert dd.main([str(spec), "--repo", str(repo), "--pipeline", "empty.pipeline.yml", "--out", str(out)]) == 0

    manifest = json.loads((out / "document.outputs.json").read_text())
    assert [output.get("correction_source") for output in manifest["outputs"]] == ["findings"]
    resolution = json.loads((out / "code-resolution" / "code-resolution.json").read_text())
    assert [item["reason"] for item in resolution["unresolved"]] == [
        "code derivation found no columns in the implementing code"]


def test_delivered_path_starts_at_the_export_top_folder_whatever_the_run_was_given():
    whole = "/Volumes/x/specs/completed_2026-11-16/Completed/Cleansed/Redpoint Redshift (BQ)/Spec - a.xlsx"
    wip = "/Volumes/x/specs/wip_2026-11-16/Work in progress/Spec - b.xlsx"

    assert dd._delivered_path(whole, "/Volumes/x/specs").as_posix() == "Completed/Cleansed/Redpoint Redshift (BQ)/Spec - a.xlsx"
    assert dd._delivered_path(whole, "/Volumes/x/specs/completed_2026-11-16/Completed/Cleansed").as_posix() == (
        "Completed/Cleansed/Redpoint Redshift (BQ)/Spec - a.xlsx")
    assert dd._delivered_path(wip, None).as_posix() == "Work in progress/Spec - b.xlsx"
    assert dd._delivered_path("/tmp/specs/Spec - c.xlsx", "/tmp/specs").as_posix() == "Spec - c.xlsx"


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_inventory_pairs_each_specification_with_its_pipeline_and_picks_the_closest_version(tmp_path):
    repo = tmp_path / "repo"
    folder = repo / "src/databricks/configs/source/Demo"
    folder.mkdir(parents=True)
    (folder / "campaign.pipeline.yml").write_text(
        "name: campaign\norientation: source\nschema:\n  columns:\n    - name: Unrelated\n      dataType: StringType\n")
    (folder / "campaign_v1.pipeline.yml").write_text(
        "name: campaign_v1\norientation: source\nschema:\n  columns:\n"
        + "".join(f"    - name: {name}\n      dataType: StringType\n" for name in ("CampaignId", "IsArchived")))
    (folder / "other.pipeline.yml").write_text("name: other\norientation: source\n")
    spec = tmp_path / "Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx"
    _write_cleansed_xlsx(str(spec))
    inventory = tmp_path / "inventory.csv"
    inventory.write_text("Pipeline,Spec file,yml file\n"
                         "campaign,Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx,configs/source/Demo/campaign.pipeline.yml\n"
                         "campaign_v1,Nucleus Cleansed Mapping - Fivetran.braze.Campaign.xlsx,configs/source/Demo/campaign_v1.pipeline.yml\n"
                         "other,,configs/source/Demo/other.pipeline.yml\n")
    dd._extract_code_cached.cache_clear()

    pins = dd._inventory_pins([str(spec)], str(inventory), [str(repo)], {})
    explicit = dd._inventory_pins([str(spec)], str(inventory), [str(repo)], {str(spec): ["pinned.pipeline.yml"]})

    assert [Path(path).name for path in pins[str(spec)]] == ["campaign_v1.pipeline.yml"]
    assert explicit == {str(spec): ["pinned.pipeline.yml"]}


def test_inventory_is_read_from_whichever_sheet_has_the_spec_and_yml_columns(tmp_path):
    import openpyxl

    book = openpyxl.Workbook()
    book.active.title = "Summary"
    book.active.append(["Wave 0 - Spec and Code Check"])
    sheet = book.create_sheet("Wave 0 pipelines")
    sheet.append(["Stage", "Pipeline", "Spec file", "yml file"])
    sheet.append(["Source stage", "BazaarVoiceBDFR", "Spec - bv.xlsx", "configs/source/BazaarVoice/BazaarVoiceBDFR.pipeline.yml"])
    sheet.append(["Source stage", "NoSpec", None, "configs/source/X/NoSpec.pipeline.yml"])
    book.save(tmp_path / "wave0.xlsx")

    assert dd._inventory_rows(str(tmp_path / "wave0.xlsx")) == [
        ("Spec - bv.xlsx", "configs/source/BazaarVoice/BazaarVoiceBDFR.pipeline.yml")]


def test_unaliased_qualified_reference_is_named_after_its_last_part():
    source = ("class Demo(Transform):\n    def transform(self):\n        return df.alias('t').select(\n"
              "            col('t.Meta_SourceSlotId'), col('Review.id'), col('t.Name').alias('FullName'), 'Plain')\n")

    columns = [c.bronze_field for c in dd.extract_python(source, ["Demo"])["columns"]]

    assert columns == ["Meta_SourceSlotId", "id", "FullName", "Plain"]


def test_spark_sql_query_outputs_its_projection():
    source = '''
class SpFact(Transform):
    def transform(self):
        query = f"""
            SELECT a.Key AS FactKey, a.EAN14, CAST(YEAR(a.SaleDate) AS INT) AS Year
            FROM {self.view} a
            UNION ALL
            SELECT b.Key AS FactKey, b.EAN14, 2024 AS Year FROM other b"""
        df = spark.sql(query)
        return {self.get_df_name(): df}
'''
    columns = dd.extract_python(source, ["SpFact"])["columns"]

    assert [(c.bronze_field, c.bronze_type) for c in columns] == [("FactKey", ""), ("EAN14", ""), ("Year", "integer")]


def test_select_by_dataframe_subscript_names_the_column():
    source = '''
class T(Transform):
    def transform(self):
        out = left.join(right, "Id").select(left["BasketId"], right["PromotionType"].cast("string"),
                                             col("x").alias("Amount"))
        return {self.get_df_name(): out}
'''
    assert [c.bronze_field for c in dd.extract_python(source, ["T"])["columns"]] == [
        "BasketId", "PromotionType", "Amount"]


def test_schema_declared_inside_the_source_block_is_read(tmp_path):
    yml = tmp_path / "vouchers.pipeline.yml"
    yml.write_text("name: Vouchers\norientation: source\nsource:\n  schema:\n    columns:\n"
                   "      - name: VoucherNumber\n        dataType: StringType\n")
    dd._extract_code_cached.cache_clear()

    assert [c.bronze_field for c in dd.extract_code(str(yml), str(tmp_path)).columns] == ["VoucherNumber"]


def test_target_pipeline_without_a_schema_takes_the_python_columns(tmp_path):
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "derived.py").write_text(
        "class D(Transform):\n    def transform(self):\n"
        "        return {self.get_df_name(): df.select(col('A').alias('Key'), col('B'))}\n")
    yml = tmp_path / "derived.pipeline.yml"
    yml.write_text("name: D\norientation: target\ntransformations:\n  - function:\n"
                   "      module: pkg.derived\n      transformation: D\n")
    dd._extract_code_cached.cache_clear()

    assert [c.bronze_field for c in dd.extract_code(str(yml), str(tmp_path)).columns] == ["Key", "B"]


def _multi_output_repo(tmp_path):
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "helpers.py").write_text('''
def map_columns(df, mappings):
    for mapping in mappings:
        df = df.withColumn(mapping[0], f.col(mapping[2]).cast(mapping[1]))
    return df

def get_sales(df):
    sale = map_columns(df, [('SaleAmount', DoubleType(), 'Sale.Amount'), ('ItemId', StringType(), 'Sale.Item')])
    sale = sale.withColumn('Currency', f.lit('GBP')).drop('Body')
    return sale

def split(df):
    tenders = df.select(col('TenderType'), col('Amount').alias('TenderAmount'))
    totals = df.groupBy('Till').agg(f.sum('Amount').alias('Total'))
    return tenders, totals
''')
    (tmp_path / "pkg" / "poslog.py").write_text('''
from pkg.helpers import get_sales, split

class PosLog(Transform):
    def transform(self):
        df = parse_xml(self.get_inputs().get(self.get_df_name()))
        df_sale = get_sales(df)
        df_tender, df_total = split(df)
        df_tender = df_tender.withColumnRenamed('TenderType', 'TenderCode')
        return {'df_sale': df_sale, 'df_tender': df_tender, 'df_total': df_total}
''')
    yml = tmp_path / "poslog.pipeline.yml"
    yml.write_text("name: POSLog\norientation: source\ntargets:\n"
                   "  sale:\n    dfName: df_sale\n    lakeLocation: [Pos, Sale]\n"
                   "  tender:\n    dfName: df_tender\n    lakeLocation: [Pos, Tender]\n"
                   "  total:\n    dfName: df_total\n    lakeLocation: [Pos, Total]\n"
                   "transformations:\n  - function:\n      module: pkg.poslog\n      transformation: PosLog\n")
    dd._extract_code_cached.cache_clear()
    return yml


def test_pipeline_writing_several_tables_gets_one_code_table_per_output(tmp_path):
    yml = _multi_output_repo(tmp_path)

    code = dd.extract_code(str(yml), str(tmp_path))

    outputs = {o.output_key: [(c.bronze_field, c.bronze_type) for c in o.columns] for o in code.outputs}
    assert outputs == {
        "sale": [("SaleAmount", "double"), ("ItemId", "string"), ("Currency", "")],
        "tender": [("TenderCode", ""), ("TenderAmount", "")],
        "total": [("Till", ""), ("Total", "")],
    }
    assert [o.target_location for o in code.outputs] == [["Pos", "Sale"], ["Pos", "Tender"], ["Pos", "Total"]]


def test_spec_pairs_with_the_output_that_writes_its_columns(tmp_path):
    yml = _multi_output_repo(tmp_path)
    code = dd.extract_code(str(yml), str(tmp_path))

    assert dd._best_output(code, {"tendercode", "tenderamount"}).output_key == "tender"
    assert [t.output_key for t in dd.load_code_tables(str(tmp_path))] == ["sale", "tender", "total"]


def test_output_not_returned_separately_has_the_pipelines_columns(tmp_path):
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "fnr.py").write_text(
        "class Fnr(Transform):\n    def transform(self):\n"
        "        df = self.get_inputs().get(self.get_df_name())\n"
        "        return {self.get_df_name(): df.select(col('Location'), col('Product'))}\n")
    yml = tmp_path / "fnr.pipeline.yml"
    yml.write_text("name: FNR\norientation: source\ntargets:\n"
                   "  current:\n    dfName: df_fnr\n  full:\n    dfName: df_fnr_full\n"
                   "transformations:\n  - function:\n      module: pkg.fnr\n      transformation: Fnr\n")
    dd._extract_code_cached.cache_clear()

    code = dd.extract_code(str(yml), str(tmp_path))

    assert {o.output_key: [c.bronze_field for c in o.columns] for o in code.outputs} == {
        "current": ["Location", "Product"], "full": ["Location", "Product"]}


def test_modules_a_helper_imports_travel_with_the_transform(tmp_path):
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "schemas.py").write_text("class Shapes:\n    WIDTH = 'Width'\n")
    (tmp_path / "pkg" / "parsing.py").write_text("from pkg.schemas import Shapes\n\ndef parse(df):\n    return df\n")
    (tmp_path / "pkg" / "floor.py").write_text(
        "from pkg.parsing import parse\n\nclass Floor(Transform):\n    def transform(self):\n"
        "        return {self.get_df_name(): parse(df).select(col('Width'))}\n")
    yml = tmp_path / "floor.pipeline.yml"
    yml.write_text("name: Floor\norientation: source\ntransformations:\n  - function:\n"
                   "      module: pkg.floor\n      transformation: Floor\n")
    dd._extract_code_cached.cache_clear()

    paths = [os.path.basename(p) for p in dd.extract_code(str(yml), str(tmp_path)).source_module_paths]

    assert "parsing.py" in paths and "schemas.py" in paths


DECLARED_TABLE_THEN_DERIVED_PY = '''
from pyspark.sql.functions import col, lit, to_date, explode_outer
from pyspark.sql.types import StringType

META_COLS = [col("Meta_SourceSlotId"), col("Meta_SourceSubmissionId"), col("Meta_DataProviderKey")]


class CategoriesTransform(Transform):
    def transform(self):
        df = self.get_inputs().get(self.get_df_name())
        df1 = df.withColumn("level1", explode_outer("children_data"))
        select_columns = []
        for specification in get_specs():
            select_columns.append(specification.get_transformation_for_select())
        out = (df1.select(*select_columns, *META_COLS)
               .withColumn("RecordDate", to_date(col("Meta_SourceSlotId").cast(StringType()), "yyyyMMdd"))
               .withColumn("Banner", lit("SFFR")))
        return {"df_categories": out}


def get_specs():
    column_specs_list = [
        ColumnSpecification("id", "CategoryId", "IntegerType", False, 10),
        ColumnSpecification("name", "CategoryName", "StringType", True, 1000),
        ColumnSpecification("level1.id", "Level1CategoryId", "IntegerType", True, 10),
    ]
    return column_specs_list
'''

DECLARED_MAPPING_THEN_SPLIT_PY = '''
import pyspark.sql.functions as f
from pyspark.sql.functions import col, lit
from pyspark.sql.types import StringType


class unnest_cols_of51(Transform):
    def transform(self):
        df_name = self.get_df_name()
        df_raw = self.get_inputs().get(df_name)
        df_raw = df_raw.withColumn("RawPayload", col("value").cast(StringType()))
        return {df_name: renamer(df_raw)}


def renamer(df):
    mapping = {
        "offer-id": ("OfferId", StringType),
        "price-ranges": ("PriceRanges", StringType),
        "discount-ranges": ("DiscountRanges", StringType),
    }
    selected = []
    for old_name, cleansed in mapping.items():
        df = df.withColumn(cleansed[0], col(old_name).cast(cleansed[1]()))
        selected.append(cleansed[0])
    df = df.select(*selected, "Meta_SourceSlotId", "Meta_SourceSubmissionId", "Meta_DataProviderKey")
    split_col = f.split(df["DiscountRanges"], "\\\\|")
    out = df.withColumn("MinDiscount", split_col.getItem(0)).withColumn("MaxDiscount", split_col.getItem(1))
    split_col = f.split(out["PriceRanges"], "\\\\|")
    out = out.withColumn("MinPrice", split_col.getItem(0)).withColumn("MaxPrice", split_col.getItem(1))
    return out.withColumn("Banner", lit("BQUK"))
'''


def test_declared_table_keeps_derived_columns_added_after_its_projection(tmp_path):
    # MagentoSFFR categories: RecordDate is derived after the ColumnSpecification select and is written.
    module = tmp_path / "categories.py"
    module.write_text(DECLARED_TABLE_THEN_DERIVED_PY)
    names = [c.bronze_field for c in dd.extract_python(
        DECLARED_TABLE_THEN_DERIVED_PY, ("CategoriesTransform",), module_path=str(module),
        repo_roots=(str(tmp_path),))["columns"]]

    assert names[:3] == ["CategoryId", "CategoryName", "Level1CategoryId"]
    assert "RecordDate" in names and "Banner" in names
    assert "level1" not in names   # exploded before the select, not written


def test_declared_mapping_keeps_split_columns_added_after_its_projection(tmp_path):
    # Mirakl OF51: Min/Max price and discount are split out of the ranges after the mapping select.
    module = tmp_path / "of51.py"
    module.write_text(DECLARED_MAPPING_THEN_SPLIT_PY)
    names = [c.bronze_field for c in dd.extract_python(
        DECLARED_MAPPING_THEN_SPLIT_PY, ("unnest_cols_of51",), module_path=str(module),
        repo_roots=(str(tmp_path),))["columns"]]

    assert {"OfferId", "PriceRanges", "DiscountRanges", "Banner"} <= set(names)
    assert {"MinDiscount", "MaxDiscount", "MinPrice", "MaxPrice"} <= set(names)
    assert "RawPayload" not in names   # added before the select, not written


DECLARED_TABLE_SEVERAL_OUTPUTS_PY = '''
from pyspark.sql.functions import col, to_json


class nps(Transform):
    def transform(self):
        df = self.get_inputs().get(self.get_df_name())
        payload = df.withColumn("items", to_json(col("items")))
        statement = []
        for specification in QUESTIONS:
            statement.append(specification.get_transformation_for_select())
        questions = df.select(*statement)
        return {"df_payload": payload.withColumn("survey_id", col("SurveyID")),
                "df_question": questions.withColumn("survey_id", col("SurveyID"))}


QUESTIONS = [
    ColumnSpecification("items.id", "QuestionId", "IntegerType", True),
    ColumnSpecification("items.name", "QuestionName", "StringType", True),
]
'''


def test_declared_table_with_several_outputs_keeps_only_columns_every_output_writes(tmp_path):
    # Forsta NPS: survey_id is added to every returned frame; items is rewritten in the payload only.
    module = tmp_path / "nps.py"
    module.write_text(DECLARED_TABLE_SEVERAL_OUTPUTS_PY)
    names = [c.bronze_field for c in dd.extract_python(
        DECLARED_TABLE_SEVERAL_OUTPUTS_PY, ("nps",), module_path=str(module),
        repo_roots=(str(tmp_path),))["columns"]]

    assert {"QuestionId", "QuestionName", "survey_id"} <= set(names)
    assert "items" not in names


SELECT_HELPER_PY = '''
from pyspark.sql.functions import col


def construct_select_statement(column_specs_list, df):
    select_columns = [spec.get_transformation_for_select() for spec in column_specs_list]
    META_COLS = [col("Meta_SourceSlotId"), col("Meta_SourceSubmissionId"), col("Meta_DataProviderKey")]
    select_columns.extend(META_COLS)
    return select_columns
'''

SELECT_HELPER_CALLER_PY = '''
from pkg.parsing import construct_select_statement

COLUMN_SPECS = [
    ColumnSpecification("id", "CompanyId", "LongType", True),
    ColumnSpecification("name", "Company", "StringType", True),
]


class CompanyTransform(Transform):
    def transform(self):
        df_name = self.get_df_name()
        df = self.get_inputs().get(df_name)
        select_cols = construct_select_statement(COLUMN_SPECS, df)
        df = df.select(select_cols)
        return {df_name: df}
'''


def test_declared_table_keeps_meta_columns_its_select_helper_appends(tmp_path):
    # JRNI company: construct_select_statement (an imported helper) appends the Meta_ columns.
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "__init__.py").write_text("")
    (tmp_path / "pkg" / "parsing.py").write_text(SELECT_HELPER_PY)
    module = tmp_path / "pkg" / "company.py"
    module.write_text(SELECT_HELPER_CALLER_PY)
    names = [c.bronze_field for c in dd.extract_python(
        SELECT_HELPER_CALLER_PY, ("CompanyTransform",), module_path=str(module),
        repo_roots=(str(tmp_path),))["columns"]]

    assert names[:2] == ["CompanyId", "Company"]
    assert {"Meta_SourceSlotId", "Meta_SourceSubmissionId", "Meta_DataProviderKey"} <= set(names)


def test_produced_type_reaches_every_relation_that_shares_the_pipeline_code(monkeypatch, tmp_path):
    # dim_retail_media_product_catalogue: the nucleus table and its served view share one pipeline's
    # code. The empty-input StructType says string, the data path writes boolean; both relations must
    # take boolean, not only the first one corrected.
    import resolve_start_mode as rsm

    written = types.SimpleNamespace(columns=[dd.CodeColumn("", "IsDeleted", "boolean", "")])
    monkeypatch.setattr(dd._extract_code_cached, "__wrapped__", lambda path, roots: written)
    code = types.SimpleNamespace(columns=[dd.CodeColumn("", "IsDeleted", "string", "")])
    evidence = {"kind": "yml", "path": tmp_path / "x.pipeline.yml", "origins": {"isdeleted": "Spark StructField"}}
    entries = []
    for _ in ("nucleus", "marketing_and_behaviour"):
        derived = [dd.SpecColumn("", "", "IsDeleted", "string", True, "", "", "", False)]
        entries.append({"evidence": evidence, "code": code, "relation": types.SimpleNamespace(columns=derived),
                        "derivation": [{"column": "IsDeleted", "type": "code"}]})

    rsm._prefer_produced_types(entries, {"repo1": tmp_path})

    assert code.columns[0].bronze_type == "boolean"
    assert [entry["relation"].columns[0].bronze_type for entry in entries] == ["boolean", "boolean"]


SELECT_THEN_WITHCOLUMN_PY = '''
import pyspark.sql.functions as f
from pyspark.sql.window import Window


class ShippingMethod(Transform):
    def transform(self):
        df_name = self.get_df_name()
        df = self.get_inputs().get(df_name)
        df = select_overlap(df)
        df = df.select(
            f.col("BannerCode").cast("string"),
            f.col("SuffixNumberRangeStart").cast("int"),
            f.col("Overlap").cast("int"),
            f.col("Meta_SourceSlotId").cast("int"),
        )
        df = df.withColumn("CreatedDate", f.current_timestamp())
        return {df_name: df}


def select_overlap(df):
    window = Window.partitionBy("BannerCode").orderBy(f.col("SuffixNumberRangeStart"))
    df = df.withColumn("PreviousStart", f.lag(f.col("SuffixNumberRangeStart"), 1).over(window))
    df = df.withColumn("Overlap", f.when(f.col("SuffixNumberRangeStart") <= f.col("PreviousStart"), 1).otherwise(0))
    return df.select("BannerCode", "SuffixNumberRangeStart", "Overlap")
'''


def test_projection_keeps_columns_added_after_it_that_the_transform_returns(tmp_path):
    # Shipping_Method: CreatedDate is added after the final select and written; PreviousStart is a
    # window intermediate the helper's select drops.
    module = tmp_path / "shipping_method.py"
    module.write_text(SELECT_THEN_WITHCOLUMN_PY)
    names = [c.bronze_field for c in dd.extract_python(
        SELECT_THEN_WITHCOLUMN_PY, ("ShippingMethod",), module_path=str(module),
        repo_roots=(str(tmp_path),))["columns"]]

    assert {"BannerCode", "SuffixNumberRangeStart", "Overlap", "CreatedDate"} <= set(names)
    assert "PreviousStart" not in names


def test_view_file_survives_a_statement_the_sql_parser_crashes_on():
    # Ingestion 004_DimSiteTelephoneNumbers.sql: sqlglot raises AttributeError (not ParseError) on
    # T-SQL bracket names, which stopped every run that scanned the repositories for views.
    text = ("CREATE TABLE [$PREFIXMaster].[DimSite]\nWITH (DISTRIBUTION = ROUND_ROBIN);\n"
            "CREATE OR REPLACE VIEW sales.v_orders AS SELECT OrderId, Amount FROM nucleus.orders;\n")

    views = dd._parse_view_file(text)

    assert "sales.v_orders" in views
    assert [c.bronze_field for c in views["sales.v_orders"].columns] == ["OrderId", "Amount"]


def test_view_name_skips_banner_columns_marked_false():
    # Sales.fact_takeaway_basket_item_cafr: the per-banner "View Layer Table Name" columns hold FALSE
    # for banners without a view; the view's name is the one banner column that names a table.
    header = ["Presented Field Name", "Presented Database Schema Name", "Presented Table Name",
              "View Layer Database Schema Name", "View Layer Field Name", "View Layer  Data Type",
              "View Layer Table Name B&Q UK only _bquk", "View Layer Table Name Brico Dépôt  France _bdfr",
              "View Layer Table Name Castorama France _cafr", "View Layer Table Name Castorama Poland _capl"]
    rows = [header,
            ["FactKey", "nucleus", "fact_takeaway_basket_item_cafr", "Sales", "FactKey", "Bigint",
             False, "FALSE", "fact_takeaway_basket_item_cafr", False],
            ["Amount", "nucleus", "fact_takeaway_basket_item_cafr", "Sales", "Amount", "Decimal",
             False, "FALSE", "fact_takeaway_basket_item_cafr", False]]
    df = pd.DataFrame(rows)

    schema, table, columns = dd._presented_columns(df, "View")

    assert (schema, table) == ("Sales", "fact_takeaway_basket_item_cafr")
    assert [c.bronze_field for c in columns] == ["FactKey", "Amount"]


def test_layer_workbook_round_trips_more_than_500_columns(tmp_path):
    # SAP_DI EKPO writes 310 columns; with its relation-logic rows the Attributes sheet runs past the
    # 500 rows below the header the reader looked at, and the last columns were lost on read-back.
    columns = [dd.SpecColumn(
        f"source_{index}", "string", f"Field{index}", "string", True, "", "Non Personal", "--", False,
        [dd.SourceContribution("raw.demo.source", f"source_{index}")],
        metadata={"Key Semantics": "target"},
    ) for index in range(520)]
    relation = dd.SpecTable("main", "demo", "very_wide_table", "", "", columns,
                            materialization="table", template_kind="silver")
    output = tmp_path / "very_wide.xlsx"

    cw.write_canonical_workbook(dd.default_layer_template("silver"), str(output), relation,
                                dd._mapping_rows_for_relation(relation))

    parsed = dd.parse_mapping_document(str(output)).layers[0]
    assert [column.bronze_field for column in parsed.columns if not column.is_meta] == [
        f"Field{index}" for index in range(520)]


def test_code_authoritative_fidelity_accepts_declared_uc_tag_placeholder(tmp_path):
    # Bronze - SAP_ECC.TWML: the spec itself declares "--" (no tags) for SystemInstanceId; the
    # workbook writes "--" back, which must match whichever side carries the placeholder.
    column = dd.SpecColumn(
        "MANDT", "string", "SystemInstanceId", "string", False, "", "", "",
        False, [dd.SourceContribution("raw.sap_ecc.twml", "MANDT")],
        metadata={"Column Level UC Tags": "--"})
    relation = dd.SpecTable("bronze_capl", "sap_ecc", "TWML_v1", "", "", [column],
                            layer="Bronze", template_kind="bronze")
    path = tmp_path / "TWML_v1.xlsx"
    cw.write_canonical_workbook(
        dd.default_layer_template("bronze"), str(path), relation,
        dd._mapping_rows_for_relation(relation), context={"code_authoritative": True})
    code = dd.CodeTable("sap_ecc.TWML_v1", [], "", [dd.CodeColumn("MANDT", "SystemInstanceId", "string", "")])
    evidence = {"nullability": {}, "origins": {}}

    assert rcs._verify_fidelity(code, relation, path, evidence)["status"] == "matched"


def test_code_derivation_uses_the_output_of_a_multi_output_pipeline_that_writes_the_spec(tmp_path):
    # SeamlessPayments POSLOG_backfill writes seven tables (df_transaction, df_sale, ...); the
    # pipeline's own table has no columns, so "Transaction" was kept from findings ("code derivation
    # found no columns"). The derivation reads the output whose columns the spec names.
    yml = _multi_output_repo(tmp_path)
    files = [yml.name, "pkg/poslog.py", "pkg/helpers.py"]
    item = {"relation": {"catalog": "", "schema": "", "table": "tender"}, "target_layer": "Cleansed",
            "implementation_files": [{"repo": "repo1", "relative_path": name, "sha256": "x"} for name in files]}
    source = dd.SpecTable("", "", "tender", "", "", [
        dd.SpecColumn("TenderType", "", "TenderCode", "string", None, "", "", "", False),
        dd.SpecColumn("Amount", "", "TenderAmount", "decimal", None, "", "", "", False)])

    code, evidence = rcs._code_candidate(item, {"repo1": tmp_path}, source)

    assert [column.bronze_field for column in code.columns] == ["TenderCode", "TenderAmount"]
    assert evidence["kind"] == "yml"


def test_workbook_names_stay_unique_when_several_specs_declare_one_relation():
    # Wave 0 --inventory: PII-RTBF-Customer, PII-RTNBP-Customer and Derived customer.rtbf all declare
    # customer.rtbf. The de-duplicated name hashed only the relation, so the second and third workbook
    # overwrote each other and the code-resolution integrity check stopped all code derivation.
    used = set()
    names = [dd.unique_workbook_name("customer.rtbf", "customer.rtbf", spec, used) for spec in (
        "Nucleus Derived Mapping - customer.rtbf.xlsx",
        "Nucleus Cleansed Mapping - Manual_Ingestion.PII-RTBF-Customer.xlsx",
        "Nucleus Cleansed Mapping - Manual_Ingestion.PII-RTNBP-Customer.xlsx")]

    assert names[0] == "customer.rtbf.xlsx"
    assert len({name.casefold() for name in names}) == 3
    # The same spec declaring the relation twice still gets distinct names, and names are stable.
    again = dd.unique_workbook_name("customer.rtbf", "customer.rtbf", "Nucleus Derived Mapping - customer.rtbf.xlsx", used)
    assert again.casefold() not in {name.casefold() for name in names}
    assert dd.unique_workbook_name(
        "customer.rtbf", "customer.rtbf", "Nucleus Cleansed Mapping - Manual_Ingestion.PII-RTBF-Customer.xlsx",
        {"customer.rtbf.xlsx"}) == names[1]
