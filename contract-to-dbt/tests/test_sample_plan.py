from __future__ import annotations

import importlib.util
from pathlib import Path

import yaml


SCRIPT = Path(__file__).parents[1] / "verify-against-contract/scripts/sample_plan.py"
SPEC = importlib.util.spec_from_file_location("sample_plan_tests", SCRIPT)
sample_plan = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sample_plan)


def _project(tmp_path, tables):
    project = tmp_path / "project"
    models = project / "models"
    models.mkdir(parents=True)
    contract = {"schema": []}
    source_tables = []
    for table, field, unique in tables:
        contract["schema"].append({"name": table, "properties": [{
            "name": field, "physicalType": "STRING", "unique": unique}]})
        source_tables.append({"name": table})
    (project / "contract.yaml").write_text(yaml.safe_dump(contract))
    (models / "sources.yml").write_text(yaml.safe_dump({"sources": [{
        "name": "raw", "schema": "tmp_sample_seed", "tables": source_tables}]}))
    return project


def _field(plan, table, field):
    source = next(item for item in plan["sources"] if item["table"] == table)
    return next(item for item in source["fields"] if item["name"] == field)


def test_unrelated_id_suffixes_do_not_share_domains(tmp_path):
    plan = sample_plan.build_sample_plan(_project(tmp_path, [
        ("orders", "order_id", True), ("customers", "customer_id", True)]))
    assert _field(plan, "orders", "order_id")["domain"] != \
           _field(plan, "customers", "customer_id")["domain"]


def test_unrelated_sources_use_disjoint_sample_offsets(tmp_path):
    plan = sample_plan.build_sample_plan(_project(tmp_path, [
        ("orders", "order_id", True), ("customers", "customer_id", True)]))

    assert _field(plan, "customers", "customer_id")["domain_offset"] == 0
    assert _field(plan, "orders", "order_id")["domain_offset"] == 5


def test_every_external_source_has_exactly_five_rows(tmp_path):
    plan = sample_plan.build_sample_plan(_project(tmp_path, [
        ("orders", "order_id", False), ("customers", "customer_id", False)]))
    assert plan["rows_per_source"] == 5
    assert {source["row_count"] for source in plan["sources"]} == {5}
