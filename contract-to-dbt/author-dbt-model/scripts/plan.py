#!/usr/bin/env python3
"""Render deterministic dbt models and collect only unsupported authoring residue."""
from __future__ import annotations

import argparse
import ast
import hashlib
import importlib.util
import json
import re
import shutil
from pathlib import Path

import yaml


PLANNER_VERSION = "2"
MAX_AGENT_TURNS = 2
MAX_AGENT_INPUT_TOKENS = 120_000
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LITERAL = re.compile(r"^(?:-?\d+(?:\.\d+)?|true|false|null|'(?:[^']|'')*')$", re.IGNORECASE)
_LIT = re.compile(r"^lit\((.+)\)$", re.IGNORECASE)
_COL = re.compile(r"^col\(['\"]([^'\"]+)['\"]\)(?:\.cast\((\w+)\(\)\))?$", re.IGNORECASE)
_DATE_FORMAT = re.compile(
    r"^date_format\(col\(['\"]([^'\"]+)['\"]\),\s*['\"]([^'\"]+)['\"]\)"
    r"(?:\.cast\((\w+)\(\)\))?$",
    re.IGNORECASE,
)
_ASSIGNMENT = re.compile(
    r"^(?:filter\s+for\s*:\s*)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.+)$",
    re.IGNORECASE,
)
_PLUS_HASH = re.compile(
    r"^xxhash64\(\s*([A-Za-z_][A-Za-z0-9_]*(?:\s*\+\s*[A-Za-z_][A-Za-z0-9_]*)+)\s*\)$",
    re.IGNORECASE,
)
_NOT_INCLUDED = re.compile(r"^not\s+included\s+in\s+[A-Za-z_][A-Za-z0-9_.]*$", re.IGNORECASE)
_SQL_NULL_BOOLEAN = re.compile(
    r"^\(*\s*coalesce\(\s*(?:not\s+)?`?([A-Za-z_][A-Za-z0-9_]*)`?\s+"
    r"is\s+(?:not\s+)?null\s*,\s*(?:true|false)\s*\)\s*\)*$",
    re.IGNORECASE,
)
_AGGREGATE = re.compile(
    r"^(MIN|MAX)\(([A-Za-z_][A-Za-z0-9_]*)\)$|"
    r"^SUM\(COALESCE\(([A-Za-z_][A-Za-z0-9_]*),\s*0\)\)$",
    re.IGNORECASE,
)
_TYPE_NAMES = {
    "string": "string", "stringtype": "string",
    "int": "int", "integer": "int", "integertype": "int",
    "bigint": "bigint", "long": "bigint", "longtype": "bigint",
    "boolean": "boolean", "bool": "boolean", "booleantype": "boolean",
    "timestamp": "timestamp", "timestamptype": "timestamp", "date": "date",
    "double": "double", "doubletype": "double", "float": "float", "binary": "binary",
}
_AGENT_CUSTOM_PROPERTIES = {
    "x-dependencies", "x-external-sources", "x-layer", "x-materialization",
    "x-needs-derivation", "x-relation", "x-relation-logic", "x-source-contributors",
    "x-source-field", "x-template-kind", "x-transform", "x-warning",
}

_ASSEMBLE_PATH = Path(__file__).parents[2] / "emit-dbt-project/scripts/assemble_estate.py"
_ASSEMBLE_SPEC = importlib.util.spec_from_file_location("deterministic_author_assemble", _ASSEMBLE_PATH)
assemble = importlib.util.module_from_spec(_ASSEMBLE_SPEC)
_ASSEMBLE_SPEC.loader.exec_module(assemble)
_SQL_VALIDATION_PATH = Path(__file__).parents[2] / "scripts/sql_validation.py"
_SQL_VALIDATION_SPEC = importlib.util.spec_from_file_location(
    "deterministic_author_sql_validation", _SQL_VALIDATION_PATH)
sql_validation = importlib.util.module_from_spec(_SQL_VALIDATION_SPEC)
_SQL_VALIDATION_SPEC.loader.exec_module(sql_validation)
_AUTHOR_LINT_PATH = Path(__file__).parents[2] / "verify-against-contract/scripts/author_lint.py"
_AUTHOR_LINT_SPEC = importlib.util.spec_from_file_location(
    "deterministic_author_lint", _AUTHOR_LINT_PATH)
author_lint = importlib.util.module_from_spec(_AUTHOR_LINT_SPEC)
_AUTHOR_LINT_SPEC.loader.exec_module(author_lint)


class InsufficientEvidence(ValueError):
    """The contract pack lacks a fact needed to author executable SQL safely."""


def _custom(value: dict, name: str, default=None):
    return next((item.get("value") for item in value.get("customProperties", [])
                 if item.get("property") == name), default)


def _origin_mode(entry: dict, contract: dict) -> tuple[str | None, set[str]]:
    origin = entry.get("origin")
    if origin is None:
        return None, set()
    if not isinstance(origin, dict) or origin.get("mode") not in {"design", "migration"}:
        raise ValueError("origin mode must be design or migration")
    mode = origin["mode"]
    if mode == "design":
        if not isinstance(origin.get("approved_by"), str) or not origin["approved_by"].strip():
            raise ValueError("design origin requires approved_by")
        return mode, set()
    implementation_files = _custom(contract, "x-implementation-files", [])
    hashes = {
        item.get("sha256") for item in implementation_files
        if isinstance(item, dict) and isinstance(item.get("sha256"), str)
    }
    if (not isinstance(implementation_files, list) or not hashes
            or any(not re.fullmatch(r"[0-9a-fA-F]{64}", value) for value in hashes)):
        raise ValueError("migration origin requires checksummed implementation provenance")
    return mode, hashes


def _validate_migration_provenance(node_id: str, records: object,
                                   approved_hashes: set[str], label: str) -> None:
    used_hashes = {
        item.get("implementation_sha256") for item in records or []
        if isinstance(item, dict)
    }
    if (not isinstance(records, list) or not records or None in used_hashes
            or not used_hashes <= approved_hashes):
        raise ValueError(f"{node_id}: {label} provenance does not match approved implementation")


def _node_id(relation: str) -> str:
    parts = relation.split(".")
    return re.sub(r"\W+", "_", "__".join(parts[-2:])).strip("_")


def _contract_node(relation: str, contracts: dict[str, dict]) -> str:
    wanted = _node_id(relation)
    matches = [node_id for node_id in contracts if node_id.casefold() == wanted.casefold()]
    if not matches:
        compact = re.sub(r"[^a-z0-9]", "", wanted.casefold())
        matches = [node_id for node_id in contracts
                   if re.sub(r"[^a-z0-9]", "", node_id.casefold()) == compact]
    if len(matches) != 1:
        raise ValueError(f"dependency contract is missing: {wanted}")
    return matches[0]


def _relation_key(value: str) -> tuple[str, ...]:
    return tuple(part.casefold() for part in value.split(".") if part)[-2:]


def _type_name(value: str) -> str:
    compact = re.sub(r"\s+", "", str(value or "string")).casefold()
    return _TYPE_NAMES.get(compact, compact)


def _cast(expression: str, physical_type: str, source_type: str = "") -> str:
    data_type = _type_name(physical_type)
    if data_type.startswith(("map<", "array<", "struct<")):
        if _type_name(source_type) == data_type:
            return expression
        return f"from_json({expression}, '{data_type}')"
    if re.search(rf"\bas\s+{re.escape(data_type)}\)\s*$", expression, re.IGNORECASE):
        return expression
    return f"cast({expression} as {data_type})"


def _property_map(contract: dict) -> dict[str, dict]:
    return {item["name"]: item for item in contract["schema"][0].get("properties", [])}


def _unresolved_physical_types(contract: dict) -> list[str]:
    return [
        item["name"] for item in contract["schema"][0].get("properties", [])
        if _type_name(item.get("physicalType", "")) in {"", "tbd_needs_review"}
    ]


def _contributors(property_: dict) -> list[dict]:
    value = _custom(property_, "x-source-contributors", []) or []
    return [item for item in value if isinstance(item, dict)]


def _agent_custom_properties(owner: dict) -> list[dict]:
    return [item for item in owner.get("customProperties", [])
            if item.get("property") in _AGENT_CUSTOM_PROPERTIES]


def _agent_contract(contract: dict) -> dict:
    compact = {key: contract[key] for key in ("apiVersion", "kind", "version", "status")
               if key in contract}
    compact["schema"] = []
    for owner in contract.get("schema", []):
        item = {key: owner[key] for key in ("name", "logicalType", "physicalType") if key in owner}
        item["properties"] = []
        for prop in owner.get("properties", []):
            column = {key: prop[key] for key in (
                "name", "physicalType", "required", "primaryKey", "unique") if key in prop}
            custom = _agent_custom_properties(prop)
            if custom:
                column["customProperties"] = custom
            item["properties"].append(column)
        custom = _agent_custom_properties(owner)
        if custom:
            item["customProperties"] = custom
        compact["schema"].append(item)
    custom = _agent_custom_properties(contract)
    if custom:
        compact["customProperties"] = custom
    return compact


def _agent_brief(node_id: str, contract: dict) -> str:
    relation = _custom(contract, "x-relation", {}) or {}
    target = ".".join(filter(None, (
        str(relation.get("catalog") or ""), str(relation.get("schema") or ""),
        str(relation.get("table") or node_id))))
    return (
        f"Target node: {node_id}\nTarget relation: {target}\n\n"
        "Compact agent brief. The adjacent contract is the executable source of truth for exact "
        "columns, types, transforms, sources, dependencies, relation logic, and materialisation. "
        "Follow author-dbt-model/SKILL.md and do not infer facts absent from that contract.\n")


def _sql_literal(value) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        escaped = value.replace("\\", "\\\\").replace(chr(39), chr(39) * 2)
        return f"'{escaped}'"
    raise ValueError(f"unsupported literal {value!r}")


def _pyspark_expression(node: ast.AST, properties: dict[str, dict],
                        stack: tuple[str, ...]) -> str:
    if isinstance(node, ast.Constant):
        return _sql_literal(node.value)
    if isinstance(node, ast.Compare) and len(node.ops) == len(node.comparators) == 1:
        operators = {ast.Eq: "=", ast.NotEq: "<>", ast.Is: "is", ast.IsNot: "is not"}
        operator = operators.get(type(node.ops[0]))
        if operator:
            return (f"{_pyspark_expression(node.left, properties, stack)} {operator} "
                    f"{_pyspark_expression(node.comparators[0], properties, stack)}")
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitAnd):
        return (f"({_pyspark_expression(node.left, properties, stack)} and "
                f"{_pyspark_expression(node.right, properties, stack)})")
    if not isinstance(node, ast.Call):
        raise ValueError(f"unsupported expression {ast.unparse(node)!r}")

    if isinstance(node.func, ast.Name):
        name = node.func.id
        if name == "col" and len(node.args) == 1 and isinstance(node.args[0], ast.Constant):
            reference = node.args[0].value
            if not isinstance(reference, str) or not _IDENTIFIER.fullmatch(reference):
                raise ValueError(f"unsafe column reference {reference!r}")
            if reference in properties and reference not in stack:
                property_ = properties[reference]
                return _cast(_raw_expression(reference, properties, stack),
                             property_.get("physicalType", "string"))
            return f"`{reference}`"
        if name == "lit" and len(node.args) == 1 and isinstance(node.args[0], ast.Constant):
            return _sql_literal(node.args[0].value)
        if name == "current_date" and not node.args:
            return "current_date()"
        if name in {"date_format", "to_date", "to_json", "xxhash64"}:
            arguments = [_pyspark_expression(item, properties, stack) for item in node.args]
            if name == "xxhash64":
                for index, item in enumerate(node.args):
                    if (isinstance(item, ast.Call) and isinstance(item.func, ast.Name)
                            and item.func.id == "col" and len(item.args) == 1
                            and isinstance(item.args[0], ast.Constant)):
                        property_ = properties.get(item.args[0].value, {})
                        if _type_name(property_.get("physicalType", "")).startswith("map<"):
                            arguments[index] = f"to_json({arguments[index]})"
            return f"{name}({', '.join(arguments)})"

    if isinstance(node.func, ast.Attribute):
        attribute = node.func.attr
        base = node.func.value
        if attribute == "cast" and len(node.args) == 1:
            cast_type = node.args[0]
            if (isinstance(cast_type, ast.Call) and not cast_type.args
                    and isinstance(cast_type.func, (ast.Name, ast.Attribute))):
                type_name = getattr(cast_type.func, "id", None) or cast_type.func.attr
            elif isinstance(cast_type, ast.Constant) and isinstance(cast_type.value, str):
                type_name = cast_type.value
            else:
                raise ValueError(f"unsupported cast type {ast.unparse(cast_type)!r}")
            return _cast(_pyspark_expression(base, properties, stack), type_name)
        if attribute == "isNotNull" and not node.args:
            return f"{_pyspark_expression(base, properties, stack)} is not null"
        if attribute == "otherwise" and len(node.args) == 1 and isinstance(base, ast.Call):
            if (isinstance(base.func, ast.Name) and base.func.id == "when"
                    and len(base.args) == 2):
                condition = _pyspark_expression(base.args[0], properties, stack)
                truthy = _pyspark_expression(base.args[1], properties, stack)
                falsey = _pyspark_expression(node.args[0], properties, stack)
                return f"case when {condition} then {truthy} else {falsey} end"
    raise ValueError(f"unsupported expression {ast.unparse(node)!r}")


def _raw_expression(name: str, properties: dict[str, dict], stack: tuple[str, ...] = ()) -> str:
    if name in stack:
        raise ValueError(f"cyclic derived expression: {' -> '.join((*stack, name))}")
    property_ = properties[name]
    transform = str(_custom(property_, "x-transform", "") or "").strip()
    source = str(_custom(property_, "x-source-field", "") or "").strip()
    if not transform or transform == "--":
        if not source or not _IDENTIFIER.fullmatch(source):
            raise InsufficientEvidence(f"{name}: direct source field is missing or unsafe")
        return f"`{source}`"
    assignment = _ASSIGNMENT.fullmatch(transform)
    if (assignment and assignment.group(1).casefold() == name.casefold()
            and _LITERAL.fullmatch(assignment.group(2).strip())):
        value = assignment.group(2).strip()
        return value.lower() if value.casefold() in {"true", "false", "null"} else value
    if _NOT_INCLUDED.fullmatch(transform):
        return "null"
    plus_hash = _PLUS_HASH.fullmatch(transform)
    if plus_hash:
        arguments = []
        for reference in re.split(r"\s*\+\s*", plus_hash.group(1)):
            actual = next((item for item in properties if item.casefold() == reference.casefold()), None)
            if actual is None or actual == name:
                raise ValueError(f"{name}: unsupported documented hash input {reference!r}")
            property_ = properties[actual]
            arguments.append(_cast(_raw_expression(actual, properties, (*stack, name)),
                                   property_.get("physicalType", "string")))
        return f"xxhash64({', '.join(arguments)})"
    literal = _LIT.fullmatch(transform)
    if literal:
        value = literal.group(1).strip()
        if _LITERAL.fullmatch(value):
            return value.lower() if value.casefold() in {"true", "false", "null"} else value
        if value == "None":
            return "null"
    column = _COL.fullmatch(transform)
    if column:
        reference = column.group(1)
        if reference in properties and reference != name:
            expression = _raw_expression(reference, properties, (*stack, name))
            return _cast(expression, column.group(2)) if column.group(2) else expression
        if not _IDENTIFIER.fullmatch(reference):
            raise ValueError(f"{name}: unsafe column reference {reference!r}")
        expression = f"`{reference}`"
        return _cast(expression, column.group(2)) if column.group(2) else expression
    date_format = _DATE_FORMAT.fullmatch(transform)
    if date_format:
        reference, pattern = date_format.group(1), date_format.group(2)
        source_sql = (_raw_expression(reference, properties, (*stack, name))
                      if reference in properties else f"`{reference}`")
        expression = f"date_format({source_sql}, '{pattern}')"
        return _cast(expression, date_format.group(3)) if date_format.group(3) else expression
    if _LITERAL.fullmatch(transform):
        return transform.lower() if transform.casefold() in {"true", "false", "null"} else transform
    try:
        parsed = ast.parse(transform, mode="eval").body
        return _pyspark_expression(parsed, properties, (*stack, name))
    except (SyntaxError, ValueError) as error:
        raise ValueError(f"{name}: unsupported transform {transform!r}") from error


def _select(expressions: list[str], source: str) -> str:
    body = ",\n".join(f"    {expression}" for expression in expressions)
    return f"select\n{body}\nfrom {source}"


def _projection_source(contract: dict, contract_by_node: dict[str, dict]) -> tuple[str, dict[str, dict]]:
    external = _custom(contract, "x-external-sources", []) or []
    dependencies = _custom(contract, "x-dependencies", []) or []
    if external and dependencies:
        raise ValueError("model declares both external sources and dependencies")
    if len(external) == 1:
        item = external[0]
        source_name = item if isinstance(item, str) else item.get("source_name")
        if not isinstance(source_name, str) or not _IDENTIFIER.fullmatch(source_name):
            raise ValueError("external source is incomplete")
        return f"{{{{ source('raw', '{source_name}') }}}}", {}
    if len(dependencies) == 1 and isinstance(dependencies[0], str):
        dependency = _contract_node(dependencies[0], contract_by_node)
        return f"{{{{ ref('{dependency}') }}}}", _property_map(contract_by_node[dependency])
    raise InsufficientEvidence("projection needs exactly one external source or dependency")


def _render_projection(contract: dict, contract_by_node: dict[str, dict]) -> str:
    source, dependency_columns = _projection_source(contract, contract_by_node)
    available = {column.casefold(): value for column, value in dependency_columns.items()}
    properties = _property_map(contract)
    expressions = []
    for name, property_ in properties.items():
        if not _IDENTIFIER.fullmatch(name):
            raise ValueError(f"unsupported target identifier: {name!r}")
        raw_expression = _raw_expression(name, properties)
        referenced = set(re.findall(r"`([A-Za-z_][A-Za-z0-9_]*)`", raw_expression))
        if dependency_columns:
            missing = {reference for reference in referenced
                       if reference.casefold() not in available}
            if missing:
                raise InsufficientEvidence(
                    f"{name}: dependency does not output source field {sorted(missing)[0]!r}")
        source_type = ""
        if len(referenced) == 1 and raw_expression == f"`{next(iter(referenced))}`":
            source_type = available.get(next(iter(referenced)).casefold(), {}).get(
                "physicalType", "")
        expression = _cast(
            raw_expression, property_.get("physicalType", "string"), source_type)
        expressions.append(f"{expression} as {name}")
    return _select(expressions, source) + "\n"


def _matching_contributor(property_: dict, relation: str) -> dict:
    matches = [item for item in _contributors(property_)
               if _relation_key(str(item.get("source_relation") or "")) == _relation_key(relation)]
    if len(matches) != 1:
        raise InsufficientEvidence(
            f"{property_['name']}: expected one contributor from {relation}")
    return matches[0]


def _logic_relation(item: dict) -> str:
    table = str(item.get("source_table") or "")
    schema = str(item.get("source_schema") or "")
    return table if "." in table or not schema else f"{schema}.{table}"


def _union_kind(logic: list[dict]) -> str:
    kinds = {str(item.get("join_type") or "").strip().casefold() for item in logic}
    kinds.discard("")
    if kinds and kinds <= {"union", "union distinct"}:
        return "union distinct"
    if kinds == {"union all"}:
        return "union all"
    raise ValueError("union relation logic has inconsistent join types")


def _render_union(contract: dict, contract_by_node: dict[str, dict], logic: list[dict]) -> str:
    properties = contract["schema"][0].get("properties", [])
    branches = []
    for item in logic:
        relation = _logic_relation(item)
        try:
            dependency = _contract_node(relation, contract_by_node)
        except ValueError as error:
            raise ValueError(f"union {error}") from error
        dependency_columns = _property_map(contract_by_node[dependency])
        available = {column.casefold(): value for column, value in dependency_columns.items()}
        expressions = []
        for property_ in properties:
            if not _IDENTIFIER.fullmatch(property_["name"]):
                raise ValueError(f"unsupported target identifier: {property_['name']!r}")
            contributor = _matching_contributor(property_, relation)
            transform = str(contributor.get("transform") or "").strip()
            source_field = str(contributor.get("source_field") or "").strip()
            if transform and transform != "--":
                sql_boolean = _SQL_NULL_BOOLEAN.fullmatch(transform)
                if sql_boolean and sql_boolean.group(1).casefold() in {
                        column.casefold() for column in dependency_columns}:
                    expression = transform
                elif _LITERAL.fullmatch(transform):
                    expression = transform
                else:
                    raise ValueError(f"{property_['name']}: unsupported union transform {transform!r}")
            else:
                if source_field.casefold() not in available or not _IDENTIFIER.fullmatch(source_field):
                    raise InsufficientEvidence(
                        f"{property_['name']}: dependency {dependency} lacks {source_field!r}")
                expression = f"`{source_field}`"
            source_type = (available.get(source_field.casefold(), {}).get("physicalType", "")
                           if expression == f"`{source_field}`" else "")
            expressions.append(
                f"{_cast(expression, property_.get('physicalType', 'string'), source_type)} "
                f"as {property_['name']}")
        branches.append(_select(expressions, f"{{{{ ref('{dependency}') }}}}"))
    return f"\n{_union_kind(logic)}\n".join(branches) + "\n"


def _render_aggregate(contract: dict, contract_by_node: dict[str, dict]) -> str:
    source, dependency_columns = _projection_source(contract, contract_by_node)
    expressions, groups = [], []
    for property_ in contract["schema"][0].get("properties", []):
        name = property_["name"]
        source_field = str(_custom(property_, "x-source-field", "") or "")
        transform = str(_custom(property_, "x-transform", "") or "").strip()
        if not _IDENTIFIER.fullmatch(name) or not _IDENTIFIER.fullmatch(source_field):
            raise ValueError(f"{name}: aggregate field is missing or unsafe")
        if dependency_columns and source_field.casefold() not in {
                column.casefold() for column in dependency_columns}:
            raise InsufficientEvidence(
                f"{name}: dependency does not output source field {source_field!r}")
        if transform:
            match = _AGGREGATE.fullmatch(transform)
            referenced = (match.group(2) or match.group(3)) if match else None
            if not match or referenced.casefold() != source_field.casefold():
                raise ValueError(f"{name}: unsupported aggregate transform {transform!r}")
            expression = transform
        else:
            expression = f"`{source_field}`"
            groups.append(f"`{source_field}`")
        expressions.append(f"{_cast(expression, property_.get('physicalType', 'string'))} as {name}")
    sql = _select(expressions, source)
    return sql + ("\ngroup by " + ", ".join(groups) if groups else "") + "\n"


def _validate_prefix_relations(prefix: str, final_source: str, declared_refs: set[str],
                               declared_sources: set[str]) -> None:
    sql_validation.validate_relations(
        prefix.rstrip() + f"\nselect * from {final_source}\n",
        expected_refs=declared_refs,
        expected_sources={("raw", table) for table in declared_sources},
        allow_known_macros=True,
    )


def _authoring_plan_contract(contract: dict, contract_by_node: dict[str, dict],
                             plan: dict) -> tuple[dict[str, dict], set[str], set[str]]:
    properties = _property_map(contract)
    if plan.get("output_columns") != list(properties):
        raise ValueError("authoring plan output columns do not match the contract")
    logic = _custom(contract, "x-relation-logic", []) or []
    semantic_logic = [item for item in logic if any(
        str(item.get(field) or "").strip()
        for field in ("where_clause", "source_transform", "join_condition"))]
    if semantic_logic:
        expected_logic = hashlib.sha256(json.dumps(
            logic, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        if plan.get("relation_logic_sha256") != expected_logic:
            raise ValueError("authoring plan does not bind declared relation logic")
    declared_refs = {_contract_node(item, contract_by_node)
                     for item in (_custom(contract, "x-dependencies", []) or [])}
    declared_sources = {
        item if isinstance(item, str) else item.get("source_name")
        for item in (_custom(contract, "x-external-sources", []) or [])
    }
    return properties, declared_refs, declared_sources


def _finish_authoring_plan(properties: dict[str, dict], prefix: str, source: str,
                           declared_refs: set[str], declared_sources: set[str]) -> str:
    _validate_prefix_relations(prefix, source, declared_refs, declared_sources)
    prefix_outputs = {name.casefold() for name in re.findall(
        r"\bas\s+`?([A-Za-z_][A-Za-z0-9_]*)`?", prefix, re.IGNORECASE)}
    projection_properties = {}
    for name, property_ in properties.items():
        if name.casefold() not in prefix_outputs:
            projection_properties[name] = property_
            continue
        custom = [item for item in property_.get("customProperties", [])
                  if item.get("property") not in {"x-source-field", "x-transform"}]
        projection_properties[name] = {
            **property_, "customProperties": [
                *custom, {"property": "x-source-field", "value": name}],
        }
    expressions = [
        f"{_cast(_raw_expression(name, projection_properties), property_.get('physicalType', 'string'))} as {name}"
        for name, property_ in projection_properties.items()
    ]
    return prefix.rstrip() + "\n" + _select(expressions, source) + "\n"


def _render_sql_prefix_plan(contract: dict, contract_by_node: dict[str, dict], plan: dict) -> str:
    if plan.get("schema_version") != 1 or plan.get("kind") != "sql_prefix_projection":
        raise ValueError("unsupported SQL prefix plan")
    prefix, source = plan.get("sql_prefix"), plan.get("final_source")
    if (not isinstance(prefix, str) or not prefix.lstrip().casefold().startswith("with ")
            or ";" in prefix or not isinstance(source, str) or not _IDENTIFIER.fullmatch(source)):
        raise ValueError("authoring plan SQL prefix or final source is invalid")
    properties, declared_refs, declared_sources = _authoring_plan_contract(
        contract, contract_by_node, plan)
    return _finish_authoring_plan(
        properties, prefix, source, declared_refs, declared_sources)


def _plan_name(value, label: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"relational plan {label} is invalid")
    return value


def _render_plan_expression(value) -> str:
    if not isinstance(value, dict):
        raise ValueError("relational plan expression must be an object")
    if set(value) == {"column"}:
        parts = str(value["column"]).split(".")
        if not parts or any(not _IDENTIFIER.fullmatch(part) for part in parts):
            raise ValueError("relational plan column is invalid")
        return ".".join(parts)
    if set(value) == {"literal"}:
        return _sql_literal(value["literal"])
    operation = value.get("op")
    args = value.get("args")
    operators = {"eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<=",
                 "and": "and", "or": "or"}
    if operation not in operators or not isinstance(args, list) or len(args) != 2:
        raise ValueError("unsupported relational plan expression")
    return (f"({_render_plan_expression(args[0])} {operators[operation]} "
            f"{_render_plan_expression(args[1])})")


def _render_plan_select(items) -> str:
    if not isinstance(items, list) or not items:
        raise ValueError("relational plan select list is empty")
    rendered = []
    for item in items:
        if not isinstance(item, dict) or set(item) != {"name", "expression"}:
            raise ValueError("relational plan select item is invalid")
        rendered.append(
            f"{_render_plan_expression(item['expression'])} as {_plan_name(item['name'], 'column')}")
    return ",\n        ".join(rendered)


def _render_relational_plan(contract: dict, contract_by_node: dict[str, dict], plan: dict) -> str:
    if plan.get("schema_version") != 1 or plan.get("kind") != "relational_plan":
        raise ValueError("unsupported relational plan")
    properties, declared_refs, declared_sources = _authoring_plan_contract(
        contract, contract_by_node, plan)
    ctes, available = [], set()
    for item in plan.get("inputs") or []:
        if not isinstance(item, dict):
            raise ValueError("relational plan input is invalid")
        name = _plan_name(item.get("id"), "input id")
        if name in available:
            raise ValueError(f"duplicate relational plan id: {name}")
        if item.get("kind") == "source" and item.get("source_name") in declared_sources:
            relation = f"{{{{ source('raw', '{item['source_name']}') }}}}"
        elif item.get("kind") == "ref" and item.get("node_id") in declared_refs:
            relation = f"{{{{ ref('{item['node_id']}') }}}}"
        else:
            raise ValueError(f"relational plan input is undeclared: {name}")
        ctes.append(f"{name} as (\n    select * from {relation}\n)")
        available.add(name)
    join_types = {"inner": "inner join", "left": "left join", "right": "right join",
                  "full": "full outer join", "left_semi": "left semi join",
                  "left_anti": "left anti join"}
    for stage in plan.get("stages") or []:
        if not isinstance(stage, dict):
            raise ValueError("relational plan stage is invalid")
        name = _plan_name(stage.get("id"), "stage id")
        if name in available:
            raise ValueError(f"duplicate relational plan id: {name}")
        operation = stage.get("operation")
        if operation == "join":
            left, right = stage.get("left"), stage.get("right")
            if left not in available or right not in available:
                raise ValueError(f"relational plan join input is missing: {name}")
            join = join_types.get(stage.get("join_type"))
            if not join:
                raise ValueError(f"relational plan join type is invalid: {name}")
            left_alias = _plan_name(stage.get("left_alias", left), "left alias")
            right_alias = _plan_name(stage.get("right_alias", right), "right alias")
            body = (f"select\n        {_render_plan_select(stage.get('select'))}\n"
                    f"    from {left} as {left_alias}\n    {join} {right} as {right_alias}\n"
                    f"        on {_render_plan_expression(stage.get('condition'))}")
        elif operation == "project":
            source = stage.get("input")
            if source not in available:
                raise ValueError(f"relational plan project input is missing: {name}")
            body = f"select\n        {_render_plan_select(stage.get('select'))}\n    from {source}"
        elif operation == "filter":
            source = stage.get("input")
            if source not in available:
                raise ValueError(f"relational plan filter input is missing: {name}")
            body = (f"select * from {source}\n"
                    f"    where {_render_plan_expression(stage.get('condition'))}")
        else:
            raise ValueError(f"unsupported relational plan operation: {operation}")
        ctes.append(f"{name} as (\n    {body}\n)")
        available.add(name)
    final_stage = plan.get("final_stage")
    if final_stage not in available:
        raise ValueError("relational plan final_stage is missing")
    prefix = "with " + ",\n".join(ctes)
    return _finish_authoring_plan(
        properties, prefix, final_stage, declared_refs, declared_sources)


def render_contract(contract: dict, contract_by_node: dict[str, dict],
                    authoring_plan: dict | None = None) -> tuple[str, str]:
    if authoring_plan is not None:
        renderer = (_render_relational_plan if authoring_plan.get("kind") == "relational_plan"
                    else _render_sql_prefix_plan)
        return "code_authoritative_plan", renderer(contract, contract_by_node, authoring_plan)
    materialization = _custom(contract, "x-materialization", {}) or {}
    if materialization.get("mode") == "scd2":
        raise ValueError("SCD2 authoring requires a staging model")
    logic = _custom(contract, "x-relation-logic", []) or []
    for item in logic:
        for field in ("where_clause", "join_condition"):
            value = str(item.get(field) or "").strip()
            if value and value != "--":
                raise ValueError(f"relation logic {field} requires agent authoring")
        transform = str(item.get("source_transform") or "").strip().casefold()
        logic_type = str(item.get("join_type") or "").strip().casefold()
        column_only = (
            "rename map" in transform
            or "rename and cast map" in transform
            or transform.startswith("target ") and "derive" in transform
            or transform == "served view projection"
            or logic_type == "aggregate" and transform.startswith("group by ")
        )
        if transform and not column_only:
            raise ValueError("relation logic source_transform requires agent authoring")
    logic_types = {str(item.get("join_type") or "").strip().casefold() for item in logic}
    if len(logic) == 1 and logic_types == {"aggregate"}:
        return "aggregate_projection", _render_aggregate(contract, contract_by_node)
    if logic and logic_types <= {"", "union", "union all", "union distinct"} and any(
            value.startswith("union") for value in logic_types):
        return "union_projection", _render_union(contract, contract_by_node, logic)
    if logic and any(str(item.get("join_type") or "").casefold() not in {"", "projection"}
                     for item in logic):
        raise ValueError("non-projection relation logic requires agent authoring")
    return "projection", _render_projection(contract, contract_by_node)


def plan_manifest(contract_manifest: str | Path, output_dir: str | Path) -> dict:
    manifest_path = Path(contract_manifest).resolve()
    output = Path(output_dir).resolve()
    output.mkdir(parents=True, exist_ok=True)
    pack_checksum = manifest_path.with_name("contract-pack.sha256")
    if pack_checksum.is_file():
        expected = pack_checksum.read_text().strip()
        actual = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        if expected != actual:
            raise ValueError("contract pack manifest checksum mismatch")
    entries = json.loads(manifest_path.read_text())
    if not isinstance(entries, list):
        raise ValueError("contract manifest must contain a list")
    checksummed_pack = any(isinstance(entry, dict) and (
        "contract_sha256" in entry or "brief_sha256" in entry or "authoring_plan" in entry)
        for entry in entries)
    if checksummed_pack and not pack_checksum.is_file():
        raise ValueError("contract pack manifest checksum is missing")
    contracts, briefs, authoring_plans, forced_blocked = {}, {}, {}, {}
    for entry in entries:
        node_id = entry.get("node_id") if isinstance(entry, dict) else None
        if (not isinstance(node_id, str) or not _IDENTIFIER.fullmatch(node_id)
                or not isinstance(entry.get("contract"), str)):
            raise ValueError("contract manifest entries need node_id and contract")
        if node_id in contracts:
            raise ValueError(f"duplicate contract node_id: {node_id}")
        contract_path = assemble._manifest_path(manifest_path, entry["contract"])
        contract_bytes = contract_path.read_bytes()
        if checksummed_pack and not isinstance(entry.get("contract_sha256"), str):
            raise ValueError(f"{node_id}: contract checksum is missing")
        if (entry.get("contract_sha256") is not None
                and hashlib.sha256(contract_bytes).hexdigest() != entry["contract_sha256"]):
            raise ValueError(f"{node_id}: contract checksum mismatch")
        contracts[node_id] = yaml.safe_load(contract_bytes)
        brief_value = entry.get("brief", "")
        brief_path = assemble._manifest_path(manifest_path, brief_value) if brief_value else None
        brief_bytes = brief_path.read_bytes() if brief_path else b""
        if checksummed_pack and not isinstance(entry.get("brief_sha256"), str):
            raise ValueError(f"{node_id}: brief checksum is missing")
        if (entry.get("brief_sha256") is not None
                and hashlib.sha256(brief_bytes).hexdigest() != entry["brief_sha256"]):
            raise ValueError(f"{node_id}: brief checksum mismatch")
        briefs[node_id] = brief_bytes
        origin_mode, approved_hashes = _origin_mode(entry, contracts[node_id])
        residue_record = entry.get("authoring_residue")
        if residue_record is not None:
            if (not isinstance(residue_record, dict)
                    or not isinstance(residue_record.get("reason"), str)):
                raise ValueError(f"{node_id}: authoring_residue is incomplete")
            forced_blocked[node_id] = residue_record["reason"]
        plan_record = entry.get("authoring_plan")
        if plan_record is not None:
            if (not isinstance(plan_record, dict)
                    or plan_record.get("format") not in {"sql-prefix-v1", "relational-plan-v1"}
                    or not isinstance(plan_record.get("path"), str)
                    or not isinstance(plan_record.get("sha256"), str)):
                raise ValueError(f"{node_id}: authoring_plan is incomplete")
            plan_path = assemble._manifest_path(manifest_path, plan_record["path"])
            plan_bytes = plan_path.read_bytes()
            if hashlib.sha256(plan_bytes).hexdigest() != plan_record["sha256"]:
                raise ValueError(f"{node_id}: authoring plan checksum mismatch")
            payload = json.loads(plan_bytes)
            expected_kind = {"sql-prefix-v1": "sql_prefix_projection",
                             "relational-plan-v1": "relational_plan"}[plan_record["format"]]
            if payload.get("kind") != expected_kind:
                raise ValueError(f"{node_id}: authoring plan format does not match its payload")
            if origin_mode == "migration":
                _validate_migration_provenance(
                    node_id, payload.get("provenance"), approved_hashes, "authoring plan")
            authoring_plans[node_id] = payload
        if entry.get("authoring_evidence") is not None:
            raise ValueError(
                f"{node_id}: implementation authoring evidence is not a compiler input; "
                "provide an authoring plan")

    fingerprint = hashlib.sha256()
    fingerprint.update(PLANNER_VERSION.encode())
    fingerprint.update(Path(__file__).read_bytes())
    fingerprint.update(_SQL_VALIDATION_PATH.read_bytes())
    fingerprint.update(manifest_path.read_bytes())
    for node_id in sorted(contracts):
        fingerprint.update(node_id.encode())
        fingerprint.update(yaml.safe_dump(contracts[node_id], sort_keys=True).encode())
        fingerprint.update(briefs[node_id])
        if node_id in authoring_plans:
            fingerprint.update(json.dumps(authoring_plans[node_id], sort_keys=True).encode())
    run_fingerprint = fingerprint.hexdigest()

    sql_dir = output / "sql"
    sql_dir.mkdir(exist_ok=True)
    authored_sql = {}
    models = []
    residue = []
    blocked = []
    for node_id, contract in contracts.items():
        if node_id in forced_blocked:
            reason = forced_blocked[node_id]
            models.append({"node_id": node_id, "mode": "blocked", "pattern": "insufficient_evidence",
                           "confidence": "blocked", "reasons": [reason]})
            blocked.append({"node_id": node_id, "reasons": [reason]})
            continue
        unresolved_types = _unresolved_physical_types(contract)
        if unresolved_types:
            reason = f"{unresolved_types[0]}: physical type needs review"
            models.append({"node_id": node_id, "mode": "blocked",
                           "pattern": "insufficient_evidence", "confidence": "blocked",
                           "reasons": [reason]})
            blocked.append({"node_id": node_id, "reasons": [reason]})
            continue
        try:
            pattern, sql = render_contract(contract, contracts, authoring_plans.get(node_id))
        except InsufficientEvidence as error:
            if node_id in authoring_plans:
                raise ValueError(f"{node_id}: invalid authoring plan: {error}") from error
            reason = str(error)
            models.append({"node_id": node_id, "mode": "blocked",
                           "pattern": "insufficient_evidence", "confidence": "blocked",
                           "reasons": [reason]})
            blocked.append({"node_id": node_id, "reasons": [reason]})
            continue
        except (KeyError, TypeError, ValueError) as error:
            if node_id in authoring_plans:
                raise ValueError(f"{node_id}: invalid authoring plan: {error}") from error
            reason = str(error)
            models.append({"node_id": node_id, "mode": "agent_required", "pattern": "unsupported",
                           "confidence": "review", "reasons": [reason]})
            residue.append({"node_id": node_id, "reasons": [reason]})
            continue
        path = sql_dir / f"{node_id}.sql"
        path.write_text(sql)
        authored_sql[node_id] = {
            "path": str(path.relative_to(output)),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "mode": "deterministic",
        }
        models.append({"node_id": node_id, "mode": "deterministic", "pattern": pattern,
                       "confidence": "exact", "reasons": [], "sql": str(path)})

    authored_manifest = output / "authored-manifest.json"
    authored_manifest.write_text(json.dumps({
        "schema_version": 2, "fingerprint": run_fingerprint,
        "contract_manifest_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
        "authored_sql": authored_sql, "staging": {},
    }, indent=2) + "\n")
    plan_path = output / "generation-plan.json"
    plan_path.write_text(json.dumps({
        "schema_version": 1, "planner_version": PLANNER_VERSION,
        "fingerprint": run_fingerprint,
        "summary": {"total": len(models), "deterministic": len(authored_sql),
                    "agent_required": len(residue)},
        "models": models,
    }, indent=2) + "\n")
    agent_input = output / "agent-input"
    if agent_input.exists():
        shutil.rmtree(agent_input)
    agent_input.mkdir()
    packet_contracts = agent_input / "contracts"
    packet_contracts.mkdir()
    packet_briefs = agent_input / "briefs"
    packet_briefs.mkdir()
    for item in residue:
        dependencies = _custom(contracts[item["node_id"]], "x-dependencies", []) or []
        item["dependency_nodes"] = [_contract_node(value, contracts) for value in dependencies]
    packet_nodes = {item["node_id"] for item in residue}
    packet_nodes.update(node_id for item in residue for node_id in item["dependency_nodes"])
    packet_files = {}
    for node_id in sorted(packet_nodes):
        contract_copy = packet_contracts / f"{node_id}.yaml"
        contract_copy.write_text(yaml.safe_dump(_agent_contract(contracts[node_id]), sort_keys=False))
        brief_copy = packet_briefs / f"{node_id}.md"
        brief_copy.write_text(_agent_brief(node_id, contracts[node_id]))
        packet_files[node_id] = {
            "contract": str(contract_copy.relative_to(output)),
            "contract_sha256": hashlib.sha256(contract_copy.read_bytes()).hexdigest(),
            "brief": str(brief_copy.relative_to(output)),
            "brief_sha256": hashlib.sha256(brief_copy.read_bytes()).hexdigest(),
        }
    for item in residue:
        item.update(packet_files[item["node_id"]])
        item["dependency_contracts"] = [
            {"node_id": node_id, **packet_files[node_id]}
            for node_id in item["dependency_nodes"]]

    agent_work = output / "agent-work.json"
    agent_work.write_text(json.dumps({
        "schema_version": 1, "fingerprint": run_fingerprint,
        "budget": {"max_turns": MAX_AGENT_TURNS, "max_input_tokens": MAX_AGENT_INPUT_TOKENS},
        "models": residue,
    }, indent=2) + "\n")
    blocked_path = output / "blocked.json"
    blocked_path.write_text(json.dumps({
        "schema_version": 1, "fingerprint": run_fingerprint, "models": blocked,
    }, indent=2) + "\n")
    return {
        "authored_manifest": str(authored_manifest), "generation_plan": str(plan_path),
        "agent_work": str(agent_work), "blocked": str(blocked_path),
        "blocked_count": len(blocked), "all_supported": not residue and not blocked,
        "summary": {"total": len(models), "deterministic": len(authored_sql),
                    "agent_required": len(residue)},
    }


def merge_residue(output_dir: str | Path, residue_manifest: str | Path) -> str:
    output = Path(output_dir).resolve()
    residue_path = Path(residue_manifest).resolve()
    work = json.loads((output / "agent-work.json").read_text())
    deterministic = json.loads((output / "authored-manifest.json").read_text())
    residue = json.loads(residue_path.read_text())
    if deterministic.get("fingerprint") != work.get("fingerprint"):
        raise ValueError("deterministic manifest fingerprint does not match agent work")
    for node_id, record in deterministic.get("authored_sql", {}).items():
        assemble._artifact(output / "authored-manifest.json", record,
                           f"deterministic SQL for node '{node_id}'")
    expected = {item["node_id"] for item in work.get("models", [])}
    usage = residue.get("agent")
    if not isinstance(usage, dict) or usage.get("fingerprint") != work.get("fingerprint"):
        raise ValueError("residue agent metadata must contain the matching fingerprint")
    status = usage.get("status", "success")
    if status == "insufficient_information":
        missing = residue.get("missing_facts")
        if not isinstance(missing, list) or not missing:
            raise ValueError("insufficient_information needs missing_facts")
        blocked = output / "agent-blocked.json"
        blocked.write_text(json.dumps({"fingerprint": work.get("fingerprint"),
                                       "missing_facts": missing}, indent=2) + "\n")
        raise ValueError(f"agent reported insufficient information: {missing[0]}")
    if status != "success":
        raise ValueError(f"unsupported agent result status: {status}")
    authored_sql = residue.get("authored_sql")
    staging = residue.get("staging", {})
    if not isinstance(authored_sql, dict) or set(authored_sql) != expected:
        raise ValueError("residue authored_sql must contain exactly the agent-required node IDs")
    if (not isinstance(staging, dict) or not set(staging) <= expected
            or any(not isinstance(paths, dict) for paths in staging.values())):
        raise ValueError("residue staging contains an unknown node ID")
    overlap = set(deterministic["authored_sql"]) & set(authored_sql)
    if overlap:
        raise ValueError(f"residue attempts to replace deterministic SQL: {', '.join(sorted(overlap))}")

    work_by_node = {item["node_id"]: item for item in work.get("models", [])}
    validated_sources = {}
    validation_findings = []
    for node_id, value in authored_sql.items():
        source = assemble._artifact(residue_path, value, f"agent SQL for node '{node_id}'")
        item = work_by_node[node_id]
        contract_path = assemble._artifact(
            output / "agent-work.json",
            {"path": item["contract"], "sha256": item["contract_sha256"]},
            f"agent contract for node '{node_id}'",
        )
        contract = yaml.safe_load(contract_path.read_text())
        findings = author_lint.lint_model(
            source.read_text(), contract, contract["schema"][0]["name"])
        validation_findings.extend({"node_id": node_id, **finding} for finding in findings)
        validated_sources[node_id] = source
    validation_report = output / "agent-validation.json"
    validation_report.write_text(json.dumps({
        "models_checked": len(authored_sql), "finding_count": len(validation_findings),
        "findings": validation_findings,
    }, indent=2) + "\n")
    if validation_findings:
        first = validation_findings[0]
        raise ValueError(
            f"agent SQL validation failed: {first['node_id']} {first['code']}: {first['detail']}")

    residue_dir = output / "agent-output"
    if residue_dir.exists():
        shutil.rmtree(residue_dir)
    residue_dir.mkdir()

    def copied_record(value, destination: Path, label: str) -> dict:
        source = assemble._artifact(residue_path, value, label)
        destination.write_bytes(source.read_bytes())
        return {"path": str(destination.relative_to(output)),
                "sha256": hashlib.sha256(destination.read_bytes()).hexdigest(),
                "mode": "agent"}

    merged_sql = dict(deterministic["authored_sql"])
    for node_id, value in authored_sql.items():
        destination = residue_dir / f"{node_id}.sql"
        destination.write_bytes(validated_sources[node_id].read_bytes())
        merged_sql[node_id] = {
            "path": str(destination.relative_to(output)),
            "sha256": hashlib.sha256(destination.read_bytes()).hexdigest(),
            "mode": "agent",
        }
    merged_staging = dict(deterministic.get("staging", {}))
    for node_id, paths in staging.items():
        copied = {}
        for name, value in paths.items():
            if not _IDENTIFIER.fullmatch(name):
                raise ValueError(f"unsafe staging model name: {name!r}")
            copied[name] = copied_record(
                value, residue_dir / f"{node_id}__{name}.sql",
                f"agent staging SQL '{name}' for node '{node_id}'")
        merged_staging[node_id] = copied
    merged = output / "authored-manifest.merged.json"
    merged.write_text(json.dumps({
        "schema_version": 2, "fingerprint": work.get("fingerprint"),
        "contract_manifest_sha256": deterministic.get("contract_manifest_sha256"),
        "authored_sql": merged_sql, "staging": merged_staging, "agent": usage,
    }, indent=2) + "\n")
    return str(merged)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("contract_manifest")
    parser.add_argument("output_dir")
    parser.add_argument("--residue-authored")
    args = parser.parse_args(argv)
    result = plan_manifest(args.contract_manifest, args.output_dir)
    if args.residue_authored:
        result["merged_authored_manifest"] = merge_residue(args.output_dir, args.residue_authored)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
