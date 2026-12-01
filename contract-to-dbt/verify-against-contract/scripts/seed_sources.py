"""Generate SQL that seeds source() tables for a dbt verification project.

Matched predicted raw manifests supply names and SQL types. Unmatched tables retain the all-STRING
fallback. A missing real upstream is a data gap (environment_blocked), not a conversion defect. This
produces the CREATE statements; the notebook/CLI executes them. Pure (no warehouse import), so it is
unit-testable.
"""
from __future__ import annotations

import argparse
import base64
import importlib.util
import json
import re
import sys
from datetime import date, datetime, timedelta
from functools import lru_cache
from pathlib import Path

import yaml

_source_name_spec = importlib.util.spec_from_file_location(
    "contract_source_names", Path(__file__).with_name("source_names.py"))
if _source_name_spec and _source_name_spec.origin and Path(_source_name_spec.origin).exists():
    _source_name_module = importlib.util.module_from_spec(_source_name_spec)
    _source_name_spec.loader.exec_module(_source_name_module)
    source_name_for_relation = _source_name_module.source_name_for_relation
else:
    def source_name_for_relation(relation: str) -> str:
        return re.sub(r"[^A-Za-z0-9_]+", "_", relation).strip("_") or "source"


def _merge_source_field(out, positions, col: str, physical_type: str, is_unique: bool) -> None:
    position = col.casefold()
    if position in positions:
        index = positions[position]
        name, types, existing_unique = out[index]
        out[index] = (name, [*types, physical_type], existing_unique or is_unique)
    else:
        positions[position] = len(out)
        out.append((col, [physical_type], is_unique))


def _external_source_entries(owner: dict) -> list[dict[str, str]]:
    entries: list[dict[str, str]] = []
    for cp in owner.get("customProperties", []):
        if cp.get("property") != "x-external-sources":
            continue
        for item in cp.get("value") or []:
            if isinstance(item, str):
                entries.append({"relation": item, "source_name": source_name_for_relation(item)})
            elif isinstance(item, dict) and item.get("relation") and item.get("source_name"):
                entries.append({"relation": item["relation"], "source_name": item["source_name"]})
    return entries


def _custom(owner: dict, name: str, default=None):
    return next((cp.get("value") for cp in owner.get("customProperties", [])
                 if cp.get("property") == name), default)


def _source_entry_matches(entry: dict[str, str], table: str) -> bool:
    requested = table.casefold()
    relation = entry["relation"]
    return requested in {entry["source_name"].casefold(), relation.casefold(),
                         source_name_for_relation(relation).casefold()}


def _relation_logic(owner: dict) -> list[dict]:
    return next((cp.get("value") for cp in owner.get("customProperties", [])
                 if cp.get("property") == "x-relation-logic"
                 and isinstance(cp.get("value"), list)), [])


def _source_entry_aliases(owner: dict, entry: dict[str, str]) -> set[str]:
    relation = entry["relation"]
    actual = {relation.casefold(), source_name_for_relation(relation).casefold(),
              entry["source_name"].casefold()}
    for logic in _relation_logic(owner):
        if not isinstance(logic, dict) or not logic.get("temporary_name"):
            continue
        source_schema = str(logic.get("source_schema") or "").strip()
        source_tables = [token.strip() for token in re.split(r"[,\n]", str(
            logic.get("source_table") or "")) if token.strip()]
        logic_relations = {table if "." in table or not source_schema
                           else f"{source_schema}.{table}" for table in source_tables}
        matching = [logic_relation for logic_relation in logic_relations
                    if logic_relation.casefold() in actual]
        if matching:
            actual.add(logic["temporary_name"].casefold())
            actual.update(f"{source_schema}.{logic_relation}".casefold()
                          for logic_relation in matching
                          if source_schema and not logic_relation.casefold().startswith(
                              f"{source_schema}.".casefold()))
    return actual


def _contributor_matches(contributor: dict, aliases: set[str]) -> bool:
    values = [contributor.get(key) for key in ("source_relation", "relation", "source_name")]
    for value in values:
        if not value:
            continue
        normalised = value.casefold()
        if normalised in aliases:
            return True
        if any(normalised.endswith(alias) for alias in aliases
               if alias and normalised.startswith("temporary table")):
            return True
    return False


def _prefer_direct_fields(fields: list[tuple[str, str, bool, bool]]) -> list[tuple[str, str, bool]]:
    direct = {field.casefold() for field, _, _, transformed in fields if not transformed}
    return [(field, physical_type, is_unique)
            for field, physical_type, is_unique, transformed in fields
            if not transformed or field.casefold() not in direct]


def _preserves_source_type(target_field: str, source_field: str, transform: str) -> bool:
    if not transform:
        return True
    if target_field.casefold() != source_field.casefold():
        return False
    match = re.fullmatch(r"\s*coalesce\s*\(([^()]*)\)\s*", transform, re.IGNORECASE)
    if not match:
        return False
    arguments = [argument.strip() for argument in match.group(1).split(",")]
    return len(arguments) > 1 and all(
        argument.rsplit(".", 1)[-1].strip('`"[] ').casefold() == source_field.casefold()
        for argument in arguments)


def _source_field_candidate(prop: dict, contributor: dict) -> tuple[str, str, bool, bool]:
    source_field = contributor.get("source_field") or prop["name"]
    return (source_field, prop.get("physicalType", "string"),
            bool(prop.get("primaryKey") or prop.get("unique")),
            not _preserves_source_type(
                prop["name"], source_field, contributor.get("transform") or ""))


def _uses_source_field(prop: dict, source_field: str, transform: str) -> bool:
    return bool(source_field) and (
        source_field.casefold() != prop["name"].casefold() or not transform or re.search(
            rf"(?<![A-Za-z0-9_]){re.escape(source_field)}(?![A-Za-z0-9_])",
            transform, re.IGNORECASE))


def _logic_source_field_candidates(owner: dict, entry: dict[str, str]) -> list[tuple[str, str, bool, bool]]:
    fields = []
    for logic in _relation_logic(owner):
        schema = str(logic.get("source_schema") or "").strip()
        table = str(logic.get("source_table") or "").strip()
        relation = table if "." in table or not schema else f"{schema}.{table}"
        if not _source_entry_matches(entry, relation):
            continue
        transform = str(logic.get("source_transform") or "")
        names = re.findall(
            r"\b(?:deduplicate|partition)\s+by\s+([A-Za-z_][A-Za-z0-9_]*)|"
            r"\border(?:ed)?\s+by\s+([A-Za-z_][A-Za-z0-9_]*)",
            transform, re.IGNORECASE)
        fields.extend((left or right, "string", False, False) for left, right in names)
    return fields


def _owner_source_field_candidates(owner: dict, entry: dict[str, str]) -> list[tuple[str, str, bool, bool]]:
    aliases = _source_entry_aliases(owner, entry)
    derived = set()
    for prop in owner.get("properties", []):
        source_field = str(_custom(prop, "x-source-field", "") or "")
        transform = str(_custom(prop, "x-transform", "") or "")
        if transform and not _uses_source_field(prop, source_field, transform):
            derived.update({prop["name"].casefold(), source_field.casefold()})
    matching: list[tuple[str, str, bool, bool]] = []
    for prop in owner.get("properties", []):
        contributors = next((cp.get("value") for cp in prop.get("customProperties", [])
                             if cp.get("property") == "x-source-contributors"), [])
        for contributor in contributors or []:
            if (isinstance(contributor, dict)
                    and (_contributor_matches(contributor, aliases)
                         or not contributor.get("source_relation"))):
                source_field = str(contributor.get("source_field") or "")
                transform = str(contributor.get("transform") or "")
                if (source_field.casefold() in derived
                        or not _uses_source_field(prop, source_field, transform)):
                    continue
                matching.append(_source_field_candidate(prop, contributor))
    logic_fields = _logic_source_field_candidates(owner, entry)
    if matching:
        return [*matching, *logic_fields]
    fallback = []
    for prop in owner.get("properties", []):
        if any(cp.get("property") == "x-needs-derivation"
               for cp in prop.get("customProperties", [])):
            continue
        source_field = next((cp.get("value") for cp in prop.get("customProperties", [])
                             if cp.get("property") == "x-source-field"), None)
        transform = next((str(cp.get("value") or "")
                          for cp in prop.get("customProperties", [])
                          if cp.get("property") == "x-transform"), "")
        source_field = str(source_field or prop["name"])
        if not transform or _uses_source_field(prop, source_field, transform):
            fallback.append((source_field, prop.get("physicalType", "string"),
                             bool(prop.get("primaryKey") or prop.get("unique")), False))
    return [*fallback, *logic_fields]


def _owner_source_fields(owner: dict, entry: dict[str, str]) -> list[tuple[str, str, bool]]:
    return _prefer_direct_fields(_owner_source_field_candidates(owner, entry))


def _source_fields(contract: dict, table: str) -> list[tuple[str, list[str], bool]]:
    """Return source names, target types, and whether each source field must be distinct."""
    schemas = contract.get("schema", [])
    root_entries = _external_source_entries(contract)
    owners = [(owner, [entry for entry in _external_source_entries(owner)
                       if _source_entry_matches(entry, table)])
              for owner in schemas]
    owners = [(owner, entries) for owner, entries in owners if entries]
    requested = [entry for entry in root_entries if _source_entry_matches(entry, table)]
    external_mode = bool(root_entries or owners) or any(
        any(cp.get("property") == "x-source-contributors" for p in t.get("properties", [])
            for cp in p.get("customProperties", [])) for t in schemas)
    if external_mode:
        if owners:
            candidates: list[tuple[str, str, bool, bool]] = []
            out: list[tuple[str, list[str], bool]] = []
            positions: dict[str, int] = {}
            for owner, entries in owners:
                for entry in entries:
                    candidates.extend(_owner_source_field_candidates(owner, entry))
            for col, physical_type, is_unique in _prefer_direct_fields(candidates):
                _merge_source_field(out, positions, col, physical_type, is_unique)
            return out
        if not requested:
            return []
        candidates: list[tuple[str, str, bool, bool]] = []
        out: list[tuple[str, list[str], bool]] = []
        positions: dict[str, int] = {}
        for tbl in schemas:
            for entry in requested:
                for prop in tbl.get("properties", []):
                    contributors = next((c.get("value") for c in prop.get("customProperties", [])
                                         if c.get("property") == "x-source-contributors"), [])
                    aliases = _source_entry_aliases(tbl, entry)
                    for contributor in contributors or []:
                        if isinstance(contributor, dict) and _contributor_matches(contributor, aliases):
                            candidates.append(_source_field_candidate(prop, contributor))
        for col, physical_type, is_unique in _prefer_direct_fields(candidates):
            _merge_source_field(out, positions, col, physical_type, is_unique)
        return out

    tbl = next((t for t in schemas if t.get("name") == table), None)
    if tbl is None:
        return []
    out: list[tuple[str, list[str], bool]] = []
    positions: dict[str, int] = {}
    for p in tbl.get("properties", []):
        sf = next((c["value"] for c in p.get("customProperties", [])
                   if c.get("property") == "x-source-field"), None)
        if not sf and any(c.get("property") == "x-needs-derivation"
                          for c in p.get("customProperties", [])):
            continue
        source_fields = [sf or p["name"]]
        physical_type = p.get("physicalType", "string")
        is_unique = bool(p.get("primaryKey") or p.get("unique"))
        for col in source_fields:
            _merge_source_field(out, positions, col, physical_type, is_unique)
    return out


def _declared_source_fields(contract: dict, table: str) -> list[tuple[str, list[str], bool]]:
    """Return source inputs backed by explicit fields or matching contributors."""
    root_entries = _external_source_entries(contract)
    out: list[tuple[str, list[str], bool]] = []
    positions: dict[str, int] = {}
    for owner in contract.get("schema", []):
        entries = [entry for entry in (_external_source_entries(owner) or root_entries)
                   if _source_entry_matches(entry, table)]
        contributors = any(
            cp.get("property") == "x-source-contributors"
            for prop in owner.get("properties", []) for cp in prop.get("customProperties", []))
        if entries and contributors:
            for entry in entries:
                for field, physical_type, unique in _owner_source_fields(owner, entry):
                    _merge_source_field(out, positions, field, physical_type, unique)
            continue
        if not entries and str(owner.get("name") or "").casefold() != table.casefold():
            continue
        for prop in owner.get("properties", []):
            source_field = str(_custom(prop, "x-source-field", "") or "")
            transform = str(_custom(prop, "x-transform", "") or "")
            if _uses_source_field(prop, source_field, transform):
                _merge_source_field(out, positions, source_field,
                                    prop.get("physicalType", "string"),
                                    bool(prop.get("primaryKey") or prop.get("unique")))
    return out


def _raw_shape_fields(contract: dict, table: str, shape: dict) -> list[dict]:
    """Use predicted raw fields and reject contract inputs absent from that evidence."""
    fields = [{**column, "sample_type": column["data_type"],
               "unique_required": False, "evidence_kind": "predicted_raw_shape"}
              for column in shape["columns"]]
    by_name = {field["name"].casefold(): field for field in fields}
    for name, physical_types, _unique in _declared_source_fields(contract, table):
        sample_type = _resolved_type(name, physical_types)
        if name.casefold() in by_name:
            by_name[name.casefold()]["sample_type"] = sample_type
            continue
        raise ValueError(
            f"contract source field '{name}' is absent from predicted raw shape "
            f"{shape['source']}.{shape['table']}")
    return fields


# emit writes this as the source schema when none is provided. It is a placeholder, NOT a confirmed
# target: proceeding on it is what caused late build failures (sources seeded into the wrong schema,
# or one the caller can't write). check_seed_schema forces it to be confirmed up front.
PLACEHOLDER_SCHEMA = "contract_verify_tmp"
_RAW_SQL_TYPES = {
    "string", "int", "bigint", "smallint", "tinyint", "float", "double",
    "boolean", "date", "timestamp",
}
_RAW_SHAPE_CACHE: dict[tuple[str, ...], list[dict]] = {}


def _raw_source_paths(paths: list[str] | tuple[str, ...] | None) -> tuple[str, ...]:
    if paths is None:
        paths = [str(path) for path in sorted(
            (Path(__file__).parents[2] / "assets" / "raw-sources").glob("*/raw_sources.yml"))]
    return tuple(str(Path(path).resolve()) for path in paths)


def _raw_data_type(value: object) -> str:
    data_type = str(value or "string").strip().lower()
    if data_type == "decimal":
        return "DECIMAL(10,0)"
    if data_type not in _RAW_SQL_TYPES:
        raise ValueError(f"unsupported predicted raw data type: {value!r}")
    return data_type.upper()


def _raw_source_shapes(paths: list[str] | tuple[str, ...] | None) -> list[dict]:
    resolved_paths = _raw_source_paths(paths)
    if resolved_paths in _RAW_SHAPE_CACHE:
        return _RAW_SHAPE_CACHE[resolved_paths]
    shapes = []
    for path_value in resolved_paths:
        path = Path(path_value)
        payload = yaml.safe_load(path.read_text()) or {}
        if payload.get("version") != 2 or not isinstance(payload.get("sources"), list):
            raise ValueError(f"predicted raw source file is not dbt sources version 2: {path}")
        for source in payload["sources"]:
            source_name = str(source.get("name") or "")
            database = str(source.get("database") or "")
            source_meta = source.get("meta") or {}
            if not source_name or not isinstance(source.get("tables"), list):
                raise ValueError(f"predicted raw source is incomplete: {path}")
            for table in source["tables"]:
                table_name = str(table.get("name") or "")
                if not table_name or not isinstance(table.get("columns"), list):
                    raise ValueError(f"predicted raw table is incomplete: {path}")
                relation = ".".join(filter(None, (database, source_name, table_name)))
                short_relation = ".".join((source_name, table_name))
                shapes.append({
                    "path": str(path), "database": database, "source": source_name,
                    "table": table_name, "source_meta": source_meta,
                    "table_meta": table.get("meta") or {},
                    "columns": [{"name": str(column["name"]),
                                 "data_type": _raw_data_type(column.get("data_type"))}
                                for column in table["columns"]],
                    "aliases": {table_name.casefold(), short_relation.casefold(), relation.casefold(),
                                source_name_for_relation(table_name).casefold(),
                                source_name_for_relation(short_relation).casefold(),
                                source_name_for_relation(relation).casefold()},
                })
    _RAW_SHAPE_CACHE[resolved_paths] = shapes
    return shapes


def _match_raw_source_shape(table: dict, shapes: list[dict]) -> dict | None:
    config_meta = (table.get("config") or {}).get("meta") or {}
    declared = [table.get("declared_relation"),
                (table.get("meta") or {}).get("declared_relation"),
                config_meta.get("declared_relation")]
    qualified = {str(value).casefold() for value in declared if value}
    qualified |= {".".join(value.split(".")[-2:]) for value in qualified if "." in value}
    qualified |= {source_name_for_relation(value).casefold() for value in qualified}
    matches = [shape for shape in shapes if qualified & shape["aliases"]]
    if qualified:
        return matches[0] if len(matches) == 1 else None
    values = [table.get("name"), table.get("identifier")]
    requested = {str(value).casefold() for value in values if value}
    requested |= {source_name_for_relation(value).casefold() for value in requested}
    exact = [shape for shape in shapes if requested & shape["aliases"]]
    candidates = exact or [shape for shape in shapes if any(
        value == source_name_for_relation(shape["table"]).casefold()
        or value.endswith("_" + source_name_for_relation(shape["table"]).casefold())
        for value in requested)]
    return candidates[0] if len(candidates) == 1 else None


def _raw_shape_warnings(shape: dict) -> list[str]:
    warnings = []
    if shape["source_meta"].get("predicted") is False:
        warnings.append(
            f"raw source {shape['source']} is not predicted: "
            f"{shape['source_meta'].get('type_basis', 'type basis unavailable')}")
    if shape["table_meta"].get("schema_evidence") == "missing":
        warnings.append(f"raw source table {shape['source']}.{shape['table']} has schema_evidence: missing")
    return warnings


def seed_schemas(project_dir: str) -> list[str]:
    """The distinct 'raw' source schemas the emitted project will seed into, order preserved."""
    proj = Path(project_dir)
    out: list[str] = []
    for f in sorted((proj / "models").rglob("sources.yml")):
        for s in (yaml.safe_load(f.read_text()) or {}).get("sources", []):
            sch = s.get("schema")
            if sch and sch not in out:
                out.append(sch)
    return out


def check_seed_schema(project_dir: str, *, allow_placeholder: bool = False) -> list[str]:
    """Preflight, run BEFORE dbt build: the seed source schema must be confirmed early, or the build
    fails late on sources seeded into the wrong/unwritable schema. Raise a clear, actionable error if
    the schema is missing or still the unconfirmed placeholder. Returns the confirmed schemas.

    The verify sandbox deliberately owns the placeholder (its notebook sets the catalog), so it calls
    with allow_placeholder=True; every other path must provide C2DBT_SOURCE_SCHEMA at emit time."""
    schemas = seed_schemas(project_dir)
    if not schemas:
        raise ValueError(
            "no 'raw' source schema found in models/**/sources.yml - emit the project before seeding.")
    if not allow_placeholder and PLACEHOLDER_SCHEMA in schemas:
        raise ValueError(
            f"seed source schema is the unconfirmed placeholder '{PLACEHOLDER_SCHEMA}'. Confirm the seed "
            f"schema UP FRONT: set C2DBT_SOURCE_SCHEMA to the schema you will seed into before you emit "
            f"(or pass allow_placeholder for the verify sandbox). Doing this early avoids a late dbt "
            f"build failure on unresolved or misplaced sources.")
    return schemas


def build_seed_sql(project_dir: str, catalog: str, raw_sources: list[str] | None = None,
                   warnings: list[str] | None = None) -> list[str]:
    """Read the project's sources.yml + contract.yaml and return CREATE SCHEMA/TABLE statements that
    materialize each declared source table as empty."""
    proj = Path(project_dir)
    contract = yaml.safe_load((proj / "contract.yaml").read_text())
    # Models mirror the source layer into models/<layer>/, so sources.yml can live in any subdir.
    src_files = sorted((proj / "models").rglob("sources.yml"))
    all_sources = [s for f in src_files for s in (yaml.safe_load(f.read_text()) or {}).get("sources", [])]
    raw_shapes = _raw_source_shapes(raw_sources)
    stmts: list[str] = []
    seen_schemas: set[str] = set()
    for src in all_sources:
        schema = src.get("schema", src["name"])
        if schema not in seen_schemas:
            stmts.append(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
            seen_schemas.add(schema)
        for tbl in src.get("tables", []):
            name = _seed_table_name(tbl)
            shape = _match_raw_source_shape(tbl, raw_shapes)
            if shape:
                columns = (_raw_shape_fields(contract, tbl["name"], shape) or
                           [{"name": "_placeholder", "data_type": "STRING"}])
                if warnings is not None:
                    warnings.extend(item for item in _raw_shape_warnings(shape) if item not in warnings)
                coldefs = ", ".join(
                    f"{_quote_identifier(column['name'])} {column['data_type']}" for column in columns)
            else:
                cols = [field for field, _, _ in _source_fields(contract, tbl["name"])] or ["_placeholder"]
                coldefs = ", ".join(f"{col} STRING" for col in cols)
            stmts.append(f"CREATE TABLE IF NOT EXISTS {catalog}.{schema}.{name} ({coldefs})")
    return stmts


def _quote_identifier(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _seed_table_name(table: dict) -> str:
    identifier = table.get("identifier")
    if identifier and not re.search(r"[.\s]", identifier):
        return identifier
    return table["name"]


_INTEGER_TYPES = {"tinyint", "byte", "smallint", "short", "int", "integer", "bigint", "long"}
_DISPOSABLE_SCHEMA_MARKERS = ("_seed", "_test", "_demo", "_tmp")


def _resolved_type(source_field: str, physical_types: list[str]) -> str:
    """Choose a value type shared by duplicate source fields, or report an unsafe mapping."""
    normalised = [physical_type.lower().strip() for physical_type in physical_types]
    unique_types = list(dict.fromkeys(normalised))
    if len(unique_types) == 1:
        return physical_types[0]
    compatible_types = {"string", "boolean"} | _INTEGER_TYPES | {"float", "double"}
    if set(unique_types) <= compatible_types:
        return "int"
    raise ValueError(
        f"incompatible physical types for source field '{source_field}': {', '.join(physical_types)}")


def _type_arguments(data_type: str) -> list[str]:
    """Split a SQL generic type's arguments without splitting nested types."""
    inner = data_type[data_type.find("<") + 1:-1]
    arguments: list[str] = []
    start = angle_depth = parenthesis_depth = 0
    for index, char in enumerate(inner):
        if char == "<":
            angle_depth += 1
        elif char == ">":
            angle_depth -= 1
        elif char == "(":
            parenthesis_depth += 1
        elif char == ")":
            parenthesis_depth -= 1
        elif char == "," and angle_depth == 0 and parenthesis_depth == 0:
            arguments.append(inner[start:index].strip())
            start = index + 1
    arguments.append(inner[start:].strip())
    return arguments


def _decimal_sample_value(data_type: str, row_index: int) -> str:
    match = re.fullmatch(r"decimal\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)", data_type)
    if not match:
        return f"{row_index}.23"
    precision, scale = (int(value) for value in match.groups())
    if scale > precision:
        raise ValueError(f"invalid decimal type '{data_type}'")
    capacity = 10 ** (scale or precision)
    if row_index >= capacity:
        raise ValueError(f"cannot create distinct value {row_index} for '{data_type}'")
    if scale == 0:
        return str(row_index)
    return f"0.{row_index:0{scale}d}"


def _json_sample_value(physical_type: str, row_index: int, string_value: str = "value"):
    raw_type = physical_type.strip()
    data_type = raw_type.lower()
    if "<" in data_type and data_type.endswith(">"):
        base = data_type.split("<", 1)[0]
        arguments = _type_arguments(raw_type)
        if base == "map" and len(arguments) == 2:
            key = _json_sample_value(arguments[0], row_index, "key")
            key_text = str(key).lower() if isinstance(key, bool) else str(key)
            return {key_text: _json_sample_value(arguments[1], row_index)}
        if base == "array" and arguments:
            return [_json_sample_value(arguments[0], row_index)]
        if base == "struct":
            fields = {}
            for argument in arguments:
                field, separator, field_type = argument.partition(":")
                if separator:
                    fields[field.strip()] = _json_sample_value(field_type, row_index)
            return fields
    if data_type.startswith("decimal"):
        return float(_decimal_sample_value(data_type, row_index))
    if data_type in {"float", "double"}:
        return row_index + 0.5
    if data_type in _INTEGER_TYPES:
        return row_index
    if data_type == "date":
        return str(date(2026, 1, 1) + timedelta(days=row_index))
    if data_type in {"timestamp", "datetime"}:
        return (datetime(2026, 1, 2, 3, 4, 4) + timedelta(seconds=row_index)).strftime("%Y-%m-%d %H:%M:%S")
    if data_type in {"boolean", "bool"}:
        return row_index % 2 == 1
    if data_type == "binary":
        return base64.b64encode(bytes((1, 2, row_index + 2))).decode()
    return string_value if row_index == 1 else f"{string_value} {row_index}"


def _sample_value(physical_type: str, row_index: int) -> str:
    raw_type = physical_type.strip()
    data_type = raw_type.lower()
    if "<" in data_type and data_type.endswith(">"):
        return json.dumps(_json_sample_value(raw_type, row_index), separators=(",", ":"))
    if data_type.startswith("decimal"):
        return _decimal_sample_value(data_type, row_index)
    value = _json_sample_value(data_type, row_index, "sample's value")
    return str(value).lower() if isinstance(value, bool) else str(value)


def _validate_rows(rows: int) -> None:
    if rows < 0:
        raise ValueError("sample rows must be zero or a positive integer")


def sample_row_counts(statements: list[str], rows: int) -> tuple[int, int]:
    """Return requested sample rows per table and across every replacement source table."""
    _validate_rows(rows)
    table_count = sum(statement.startswith("CREATE OR REPLACE TABLE") for statement in statements)
    return rows, rows * table_count


def _is_disposable_schema(schema: str) -> bool:
    name = schema.lower()
    return name.startswith("tmp_") or any(marker in name for marker in _DISPOSABLE_SCHEMA_MARKERS)


@lru_cache(maxsize=1)
def _sample_plan_module():
    path = Path(__file__).with_name("sample_plan.py")
    spec = importlib.util.spec_from_file_location("seed_sources_sample_plan", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def build_sample_sql(project_dir: str, catalog: str, rows: int = 5, *, sample_mode: bool,
                     plan: dict | None = None, raw_sources: list[str] | None = None,
                     warnings: list[str] | None = None) -> list[str]:
    """Read a project contract and return SQL for deterministic, typed sample source rows."""
    _validate_rows(rows)
    if not sample_mode:
        raise ValueError("CREATE OR REPLACE requires explicit sample_mode=True")
    planner = _sample_plan_module()
    plan = plan or planner.build_sample_plan(project_dir, rows, raw_sources)
    planner.validate(plan)
    if warnings is not None:
        warnings.extend(item for item in plan.get("warnings", []) if item not in warnings)
    schemas = [source["schema"] for source in plan["sources"]]
    unsafe = [schema for schema in schemas if not _is_disposable_schema(schema)]
    if unsafe:
        raise ValueError(
            f"source schema '{unsafe[0]}' is not disposable; sample mode replaces tables only in "
            "schemas containing _seed, _test, _demo, or _tmp, or starting with tmp_")
    stmts: list[str] = []
    seen_schemas: set[str] = set()
    for source in plan["sources"]:
        schema = source["schema"]
        qualified_schema = ".".join(_quote_identifier(part) for part in (catalog, schema))
        if schema not in seen_schemas:
            stmts.append(f"CREATE SCHEMA IF NOT EXISTS {qualified_schema}")
            seen_schemas.add(schema)
        name = source["identifier"]
        fields = [(field["name"], field["chosen_type"], field["domain"],
                   field.get("sample_type", field["chosen_type"]))
                  for field in source["fields"]]
        for field, data_type, domain, _sample_type_name in fields:
            if not domain:
                raise ValueError(f"source field '{field}' has no sample domain")
        if fields:
            qualified_table = qualified_schema + "." + _quote_identifier(name)
            columns = ", ".join(
                f"{_quote_identifier(field)} {data_type if source.get('raw_shape') else 'STRING'}"
                for field, data_type, _, _ in fields)
            stmts.append(f"CREATE OR REPLACE TABLE {qualified_table} ({columns})")
            if rows > 0:
                field_names = ", ".join(_quote_identifier(field) for field, _, _, _ in fields)
                value_rows = ", ".join(
                    "(" + ", ".join(_quote_literal(_sample_value(
                        sample_type, row_index + int(next(
                            (item.get("domain_offset", 0) for item in source["fields"]
                             if item["name"] == field), 0))))
                                      for field, data_type, domain, sample_type in fields) + ")"
                    for row_index in range(1, rows + 1))
                stmts.append(f"INSERT INTO {qualified_table} ({field_names}) VALUES {value_rows}")
    return stmts


def main(argv: list[str]) -> int:
    # Preflight: confirm the seed source schema is provided before proceeding to build.
    if len(argv) == 3 and argv[1] == "--check":
        try:
            schemas = check_seed_schema(argv[2])
        except ValueError as err:
            print(f"seed-schema check FAILED: {err}", file=sys.stderr)
            return 1
        print("seed-schema check OK, will seed into:", ", ".join(schemas))
        return 0
    parser = argparse.ArgumentParser(prog="seed_sources.py")
    parser.add_argument("project_dir")
    parser.add_argument("catalog")
    parser.add_argument("--sample-mode", action="store_true")
    parser.add_argument("--sample-rows", type=int)
    parser.add_argument("--plan-out")
    parser.add_argument("--raw-sources", action="append")
    try:
        options = parser.parse_args(argv[1:])
    except SystemExit as err:
        return int(err.code)
    replacement_requested = options.sample_rows is not None
    if replacement_requested and not options.sample_mode:
        print("--sample-rows and replacement options require explicit --sample-mode", file=sys.stderr)
        return 2
    if not options.sample_mode:
        warnings = []
        statements = build_seed_sql(
            options.project_dir, options.catalog, options.raw_sources, warnings)
    else:
        rows = options.sample_rows if options.sample_rows is not None else 5
        try:
            warnings = []
            statements = build_sample_sql(
                options.project_dir, options.catalog, rows, sample_mode=True,
                raw_sources=options.raw_sources, warnings=warnings)
            if options.plan_out:
                _sample_plan_module().write_sample_plan(
                    options.project_dir, options.plan_out, rows, options.raw_sources)
        except ValueError as err:
            print(err, file=sys.stderr)
            return 2
    for warning in warnings:
        print(f"WARNING: {warning}", file=sys.stderr)
    for s in statements:
        print(s + ";")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
