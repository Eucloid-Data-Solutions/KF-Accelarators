from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest


SCRIPT = Path(__file__).parents[1] / "scripts/sql_validation.py"
SPEC = importlib.util.spec_from_file_location("test_sql_validation_module", SCRIPT)
sql_validation = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sql_validation)


def test_inventory_uses_sql_parser_for_ctes_relations_and_outer_columns():
    sql = """
with base as (
  select id, value from {{ ref('raw__events') }}
), enriched as (
  select base.id, lookup.name
  from base
  left join {{ source('raw', 'lookup') }} lookup on base.id = lookup.id
)
select cast(id as bigint) as EventId, name as EventName from enriched
"""

    result = sql_validation.inspect_sql(sql)

    assert result.refs == {"raw__events"}
    assert result.sources == {("raw", "lookup")}
    assert result.physical_relations == set()
    assert result.output_columns == ("EventId", "EventName")
    assert result.output_types == (("EventId", "BIGINT"),)


def test_inventory_rejects_jinja_in_sql_comment_before_physical_relation():
    sql = "-- {{ ref('pretend') }}\nselect id from main.raw.events"

    with pytest.raises(ValueError, match="Jinja inside SQL comments"):
        sql_validation.validate_relations(sql, expected_refs=set(), expected_sources=set())


def test_inventory_rejects_physical_relation():
    with pytest.raises(ValueError, match="physical relation"):
        sql_validation.validate_relations(
            "select id from main.raw.events", expected_refs=set(), expected_sources=set())


def test_inventory_rejects_wrong_source_namespace():
    sql = "select id from {{ source('prod', 'events') }}"

    with pytest.raises(ValueError, match="undeclared source"):
        sql_validation.validate_relations(
            sql, expected_refs=set(), expected_sources={("raw", "events")})


@pytest.mark.parametrize("jinja", [
    "{{ run_query('select 1') }}",
    "{% set relation = 'main.raw.events' %}",
])
def test_inventory_rejects_non_relation_jinja(jinja):
    sql = f"with prepared as (select 1 as id {jinja}) select id from prepared"

    with pytest.raises(ValueError, match="unsupported Jinja"):
        sql_validation.validate_relations(sql, expected_refs=set(), expected_sources=set())


def test_inventory_allows_known_scd2_macro_only_when_requested():
    sql = "{{ scd2(source_ref=ref('eph_orders'), source_columns=[]) }}"

    result = sql_validation.inspect_sql(sql, allow_known_macros=True)

    assert result.physical_relations == set()


def test_inventory_allows_known_macro_as_cte_body():
    sql = ("with dedup as ({{ kingfisher_deduplication('src', ['id']) }}) "
           "select * from dedup")

    result = sql_validation.inspect_sql(sql, allow_known_macros=True)

    assert result.physical_relations == set()


def test_inventory_allows_known_var_expression_when_requested():
    sql = "select cast({{ var('processing_slot_id', 'null') }} as int) as slot"

    result = sql_validation.inspect_sql(sql, allow_known_macros=True)

    assert result.physical_relations == set()


def test_inventory_rejects_unsafe_call_nested_in_allowed_macro():
    sql = "{{ config(materialized=run_query('drop table prod.t')) }} select 1 as id"

    with pytest.raises(ValueError, match="unsafe call"):
        sql_validation.inspect_sql(sql, allow_known_macros=True)


def test_inventory_does_not_leak_cte_names_across_scopes():
    sql = ("select a from (with prod_t as (select 1 a) select * from prod_t) "
           "join prod_t using (a)")

    with pytest.raises(ValueError, match="physical relation"):
        sql_validation.validate_relations(sql, expected_refs=set(), expected_sources=set())


def test_inventory_rejects_multiple_statements():
    with pytest.raises(ValueError, match="exactly one query"):
        sql_validation.inspect_sql("select 1 as id; drop table prod.t")


def test_inventory_does_not_count_jinja_relation_inside_string_literal():
    sql = "select '{{ ref(\"events\") }}' as id"

    with pytest.raises(ValueError, match="missing ref"):
        sql_validation.validate_relations(
            sql, expected_refs={"events"}, expected_sources=set())


@pytest.mark.parametrize("sql", [
    "select 1 as id -- {{ run_query('drop table prod.t') }}",
    "select 1 as id /* {{ ref('hidden') }} */",
])
def test_inventory_rejects_jinja_inside_sql_comments(sql):
    with pytest.raises(ValueError, match="Jinja inside SQL comments"):
        sql_validation.inspect_sql(sql)


def test_inventory_rejects_config_hooks():
    sql = "{{ config(pre_hook='drop table prod.t') }} select 1 as id"

    with pytest.raises(ValueError, match="unsafe call"):
        sql_validation.inspect_sql(sql, allow_known_macros=True)
