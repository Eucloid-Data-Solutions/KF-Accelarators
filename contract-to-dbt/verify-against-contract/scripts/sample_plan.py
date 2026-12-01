"""Build and validate deterministic sample domains from emitted contract metadata."""
from __future__ import annotations

import hashlib
import importlib.util
import json
import re
from functools import lru_cache
from pathlib import Path

import yaml


@lru_cache(maxsize=1)
def _seed_module():
    path = Path(__file__).with_name("seed_sources.py")
    spec = importlib.util.spec_from_file_location("sample_plan_seed_sources", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _domain(key: tuple[str, str]) -> str:
    digest = hashlib.sha256("\0".join(key).encode()).hexdigest()[:12]
    return f"field:{digest}"


def build_sample_plan(project_dir: str | Path, rows: int = 5,
                      raw_sources: list[str] | None = None) -> dict:
    if rows < 0:
        raise ValueError("sample rows must be zero or a positive integer")
    project = Path(project_dir)
    contract = yaml.safe_load((project / "contract.yaml").read_text()) or {}
    seed = _seed_module()
    raw_shapes = seed._raw_source_shapes(raw_sources)
    sources = []
    fields_by_key = {}
    warnings = []
    for source_file in sorted((project / "models").rglob("sources.yml")):
        for source in (yaml.safe_load(source_file.read_text()) or {}).get("sources", []):
            schema = source.get("schema", source["name"])
            for table in source.get("tables", []):
                source_name = table["name"]
                shape = seed._match_raw_source_shape(table, raw_shapes)
                shape_fields = seed._raw_shape_fields(contract, source_name, shape) if shape else []
                candidates = ([(column["name"], column["data_type"],
                                column["unique_required"], column["evidence_kind"],
                                column["sample_type"])
                               for column in shape_fields] if shape else [
                                   (name, seed._resolved_type(name, physical_types), unique,
                                    "direct_mapping", seed._resolved_type(name, physical_types))
                                   for name, physical_types, unique in seed._source_fields(
                                       contract, source_name)])
                fields = []
                for candidate in candidates:
                    name, chosen, unique, evidence_kind, sample_type = candidate
                    key = (source_name.casefold(), name.casefold())
                    fields.append({
                        "name": name, "chosen_type": chosen, "domain": _domain(key),
                        "sample_type": sample_type if chosen.casefold() == "string" else chosen,
                        "unique_required": unique, "relationship_group": "", "row_count": rows,
                        "evidence": [{"kind": evidence_kind,
                                      "model": source_name,
                                      "target_field": name, "source_relation": source_name,
                                      "source_field": name, "physical_type": chosen, "transform": ""}],
                    })
                if not fields:
                    fields = [{"name": "_placeholder", "chosen_type": "STRING",
                               "domain": _domain((source_name.casefold(), "_placeholder")),
                               "unique_required": False, "relationship_group": "", "row_count": rows,
                               "evidence": []}]
                record = {
                    "source_name": source.get("name", "raw"), "relation": source_name,
                    "schema": schema, "table": table.get("identifier") or source_name,
                    "identifier": table.get("identifier") or source_name, "row_count": rows,
                    "fields": sorted(fields, key=lambda item: item["name"].casefold()),
                    "raw_shape": ({"file": shape["path"], "source": shape["source"],
                                   "table": shape["table"],
                                   "predicted": shape["source_meta"].get("predicted")}
                                  if shape else None),
                }
                sources.append(record)
                if shape:
                    warnings.extend(item for item in seed._raw_shape_warnings(shape)
                                    if item not in warnings)
                for field in fields:
                    fields_by_key[(source_name.casefold(), field["name"].casefold())] = field

    model_fields: dict[tuple[str, str], list[tuple[str, str]]] = {}
    for owner in contract.get("schema", []):
        entries = seed._external_source_entries(owner) or seed._external_source_entries(contract)
        dependencies = next((item.get("value") for item in owner.get("customProperties", [])
                             if item.get("property") == "x-dependencies"), []) or []
        for prop in owner.get("properties", []):
            keys = []
            contributors = next((item.get("value") for item in prop.get("customProperties", [])
                                 if item.get("property") == "x-source-contributors"), []) or []
            for entry in entries:
                aliases = seed._source_entry_aliases(owner, entry)
                for contributor in contributors:
                    if isinstance(contributor, dict) and seed._contributor_matches(contributor, aliases):
                        key = (entry["source_name"].casefold(),
                               str(contributor.get("source_field") or prop["name"]).casefold())
                        if key in fields_by_key:
                            keys.append(key)
            if not keys and len(entries) == 1 and not dependencies:
                source_field = next((item.get("value") for item in prop.get("customProperties", [])
                                     if item.get("property") == "x-source-field"), prop["name"])
                key = (entries[0]["source_name"].casefold(), str(source_field).casefold())
                if key in fields_by_key:
                    keys.append(key)
            model_fields[(owner.get("name", "").casefold(), prop["name"].casefold())] = keys

    owners = {str(owner.get("name") or "").casefold(): owner
              for owner in contract.get("schema", [])}
    resolving: set[tuple[str, str]] = set()
    resolved_fields: dict[tuple[str, str], list[tuple[str, str]]] = {}

    def custom(owner: dict, name: str, default=None):
        return next((item.get("value") for item in owner.get("customProperties", [])
                     if item.get("property") == name), default)

    def dependency_node(relation: str) -> str | None:
        wanted = re.sub(r"\W+", "_", "__".join(relation.split(".")[-2:])).strip("_").casefold()
        if wanted in owners:
            return wanted
        compact = re.sub(r"[^a-z0-9]", "", wanted)
        matches = [name for name in owners if re.sub(r"[^a-z0-9]", "", name) == compact]
        return matches[0] if len(matches) == 1 else None

    def resolve_model_field(model_name: str, field_name: str) -> list[tuple[str, str]]:
        key = model_name.casefold(), field_name.casefold()
        if key in resolved_fields:
            return resolved_fields[key]
        if key in resolving:
            return []
        direct = model_fields.get(key, [])
        if direct:
            resolved_fields[key] = direct
            return direct
        owner = owners.get(key[0])
        if owner is None:
            return []
        prop = next((item for item in owner.get("properties", [])
                     if str(item.get("name") or "").casefold() == key[1]), None)
        if prop is None:
            return []
        source_field = next((item.get("value") for item in prop.get("customProperties", [])
                             if item.get("property") == "x-source-field"), prop["name"])
        resolving.add(key)
        values = []
        for dependency in custom(owner, "x-dependencies", []) or []:
            node = dependency_node(str(dependency))
            if node:
                values.extend(resolve_model_field(node, str(source_field)))
        resolving.remove(key)
        resolved_fields[key] = list(dict.fromkeys(values))
        return resolved_fields[key]

    parent = {key: key for key in fields_by_key}

    def find(key):
        while parent[key] != key:
            parent[key] = parent[parent[key]]
            key = parent[key]
        return key

    def union(left, right):
        left_root, right_root = find(left), find(right)
        if left_root != right_root:
            parent[max(left_root, right_root)] = min(left_root, right_root)

    for schema_file in sorted((project / "models").rglob("schema.yml")):
        for model in (yaml.safe_load(schema_file.read_text()) or {}).get("models", []):
            model_name = str(model.get("name", "")).casefold()
            for column in model.get("columns", []):
                keys = resolve_model_field(model_name, str(column.get("name", "")))
                for test in column.get("data_tests", column.get("tests", [])):
                    if test == "unique" or isinstance(test, dict) and "unique" in test:
                        for key in keys:
                            fields_by_key[key]["unique_required"] = True
                    if not isinstance(test, dict) or "relationships" not in test:
                        continue
                    relationship = test["relationships"] or {}
                    arguments = relationship.get("arguments", relationship)
                    match = __import__("re").search(r"ref\(['\"]([^'\"]+)", str(arguments.get("to", "")))
                    target = str(arguments.get("field", "")).casefold()
                    if not match or not target:
                        continue
                    right_keys = resolve_model_field(match.group(1), target)
                    for left in keys:
                        for right in right_keys:
                            union(left, right)

    groups = {}
    for key in parent:
        groups.setdefault(find(key), []).append(key)
    for members in groups.values():
        if len(members) < 2:
            continue
        label = ".".join(sorted(members)[0])
        for key in members:
            fields_by_key[key]["domain"] = f"relationship:{label}"
            fields_by_key[key]["relationship_group"] = label
    ordered_sources = sorted(sources, key=lambda item: (item["schema"], item["table"]))
    domain_offsets = {}
    for source_index, source in enumerate(ordered_sources):
        for field in source["fields"]:
            field["domain_offset"] = domain_offsets.setdefault(
                field["domain"], source_index * rows)
    plan = {"schema_version": 1, "rows_per_source": rows,
            "sources": ordered_sources,
            "omitted_rules": [], "warnings": warnings}
    validate(plan)
    return plan


def validate(plan: dict) -> None:
    rows = plan.get("rows_per_source")
    if not isinstance(rows, int) or rows < 0:
        raise ValueError("rows_per_source must be a non-negative integer")
    domains: dict[str, str] = {}
    for source in plan.get("sources", []):
        if source.get("row_count") != rows:
            raise ValueError("every source must use rows_per_source")
        for field in source.get("fields", []):
            data_type = str(field.get("chosen_type", "string")).casefold()
            if field.get("unique_required") and data_type in {"boolean", "bool"} and rows > 2:
                raise ValueError(f"cannot create {rows} distinct values for unique source field '{field['name']}'")
            previous = domains.setdefault(field["domain"], data_type)
            if previous != data_type:
                raise ValueError(f"domain {field['domain']} has incompatible types")


def write_sample_plan(project_dir: str | Path, output_path: str | Path, rows: int = 5,
                      raw_sources: list[str] | None = None) -> dict:
    plan = build_sample_plan(project_dir, rows, raw_sources)
    Path(output_path).write_text(json.dumps(plan, indent=2) + "\n")
    return plan
