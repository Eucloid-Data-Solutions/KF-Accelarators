"""Regenerate layer-template specifications from live code and original specifications."""
from __future__ import annotations

import argparse
import ast
from collections import Counter
import copy
import hashlib
import json
from pathlib import Path
import re
import subprocess

import campaign_workbook as workbook
import drift_detector as drift
import finalize_code_specs as final


POLICY = "live production code is authoritative; specifications are regenerated to match code"
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_FRAMEWORK_METADATA_TYPES = {
    "slot": "integer",
    "submission": "integer",
    "meta_sourceslotid": "integer",
    "meta_sourcesubmissionid": "integer",
    "meta_dataproviderkey": "integer",
}


def _sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _relation_name(relation: dict | drift.SpecTable) -> str:
    values = drift.relation_identity(relation) if isinstance(relation, drift.SpecTable) else (
        relation.get("catalog", ""), relation.get("schema", ""), relation.get("table", ""))
    return ".".join(filter(None, values))


def _validate_file(path: Path, record: dict, label: str) -> None:
    if not path.is_file():
        raise ValueError(f"{label} is missing: {path}")
    if _sha256(path) != record["sha256"]:
        raise ValueError(f"{label} changed since pairing approval: {path}")


def _repo_bindings(values: list[str]) -> dict[str, Path]:
    bindings = {}
    for value in values:
        if "=" not in value:
            raise ValueError(f"repository binding must be id=/path: {value}")
        name, path = value.split("=", 1)
        if not name or name in bindings:
            raise ValueError(f"repository binding ID must be present and unique: {name!r}")
        bindings[name] = Path(path).resolve()
    return bindings


def _contained_file(root: Path, relative_path: object, label: str) -> Path:
    if not isinstance(relative_path, str) or not relative_path or Path(relative_path).is_absolute():
        raise ValueError(f"{label} path must be relative: {relative_path!r}")
    resolved_root = root.resolve()
    candidate = (resolved_root / relative_path).resolve()
    if not candidate.is_relative_to(resolved_root):
        raise ValueError(f"{label} escapes its approved root: {relative_path}")
    return candidate


def _implementation_path(record: dict, repos: dict[str, Path]) -> Path:
    repo_id = record.get("repo")
    if repo_id not in repos:
        raise ValueError(f"implementation file references an unapproved repository: {repo_id}")
    return _contained_file(repos[repo_id], record.get("relative_path"), "implementation file")


def validate_mapping(manifest: dict, repos: dict[str, Path], source_root: Path) -> None:
    if manifest.get("policy") != POLICY:
        raise ValueError("pairing manifest does not declare the code-authoritative policy")
    repository_records = manifest.get("repositories", [])
    if not isinstance(repository_records, list):
        raise ValueError("pairing manifest repositories must be a list")
    declared_ids = [repo.get("id") for repo in repository_records if isinstance(repo, dict)]
    if len(declared_ids) != len(repository_records) or len(declared_ids) != len(set(declared_ids)):
        raise ValueError("pairing manifest repository IDs must be present and unique")
    if set(repos) != set(declared_ids):
        raise ValueError("repository bindings must match the approved repository IDs exactly")
    for repo in repository_records:
        root = repos.get(repo["id"])
        if root is None:
            raise ValueError(f"missing repository binding: --repo {repo['id']}=/path")
        remote = subprocess.check_output(
            ["git", "remote", "get-url", "origin"], cwd=root, text=True).strip()
        if remote != repo["remote"]:
            raise ValueError(f"repository remote does not match pairing approval: {root}")
        commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
        if commit != repo["commit"]:
            raise ValueError(f"repository commit changed since pairing approval: {root}")
    relations = [_relation_name(item.get("publish_relation") or item["relation"]).casefold()
                 for item in manifest.get("mappings", [])]
    if len(relations) != len(set(relations)):
        raise ValueError("pairing manifest contains duplicate published relation identities")
    for item in manifest.get("mappings", []):
        if item.get("pairing_status") != "approved" or not item.get("implementation_files"):
            raise ValueError(f"relation is not approved: {_relation_name(item['relation'])}")
        published = item.get("publish_relation")
        if published is not None:
            if (not isinstance(published, dict) or not published.get("table")
                    or item.get("source_variant") != "pii"):
                raise ValueError(
                    f"published relation requires source_variant=pii: {_relation_name(item['relation'])}")
            retired = item.get("retired_relations")
            if not isinstance(retired, list) or not retired:
                raise ValueError(
                    f"published relation requires retired_relations: {_relation_name(item['relation'])}")
        for record in item["source_specs"]:
            _validate_file(_contained_file(
                source_root, record.get("relative_path"), "source specification"),
                record, "source specification")
        for record in item["implementation_files"]:
            if record.get("repo") not in declared_ids:
                raise ValueError(
                    f"implementation file references an undeclared repository: {record.get('repo')}")
            _validate_file(_implementation_path(record, repos), record, "implementation file")


def _spark_type(node: ast.AST) -> str:
    if isinstance(node, ast.Call):
        name = getattr(node.func, "id", None) or getattr(node.func, "attr", "")
        if name == "MapType" and len(node.args) >= 2:
            return f"map<{_spark_type(node.args[0])},{_spark_type(node.args[1])}>"
        if name == "ArrayType" and node.args:
            return f"array<{_spark_type(node.args[0])}>"
        if name == "DecimalType" and len(node.args) >= 2:
            values = [arg.value for arg in node.args[:2] if isinstance(arg, ast.Constant)]
            if len(values) == 2:
                return f"decimal({values[0]},{values[1]})"
        return drift.canonical_type(name)
    if isinstance(node, ast.Name):
        return drift.canonical_type(node.id)
    if isinstance(node, ast.Constant):
        return drift.canonical_type(str(node.value))
    return ""


def _schema_dict(path: Path, name: str) -> list[tuple[str, str]]:
    """Read a literal Spark type dictionary such as ``campaign_schema``."""
    try:
        tree = ast.parse(path.read_text())
    except (OSError, SyntaxError):
        return []
    for node in tree.body:
        if not isinstance(node, (ast.Assign, ast.AnnAssign)):
            continue
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        if not any(isinstance(target, ast.Name) and target.id == name for target in targets):
            continue
        value = node.value
        if not isinstance(value, ast.Dict):
            return []
        rows = []
        for key, type_node in zip(value.keys, value.values):
            if isinstance(key, ast.Constant) and isinstance(key.value, str):
                rows.append((key.value, _spark_type(type_node)))
        return rows
    return []


def _struct_fields(path: Path) -> dict[str, tuple[str, bool | None]]:
    """Read literal ``StructField(name, type, nullable)`` declarations."""
    try:
        tree = ast.parse(path.read_text())
    except (OSError, SyntaxError):
        return {}
    fields = {}
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call)
                and (getattr(node.func, "id", None) or getattr(node.func, "attr", "")) == "StructField"
                and len(node.args) >= 2):
            continue
        name = node.args[0].value if isinstance(node.args[0], ast.Constant) else None
        if not isinstance(name, str):
            continue
        nullable = node.args[2].value if len(node.args) >= 3 and isinstance(
            node.args[2], ast.Constant) and isinstance(node.args[2].value, bool) else None
        fields[name.casefold()] = (_spark_type(node.args[1]), nullable)
    return fields


def _string_list(node: ast.AST) -> list[str]:
    if not isinstance(node, (ast.List, ast.Tuple, ast.Set)):
        return []
    values = [item.value for item in node.elts
              if isinstance(item, ast.Constant) and isinstance(item.value, str)]
    return values if len(values) == len(node.elts) else []


def _imported_constants(path: Path, tree: ast.AST,
                        approved_paths: set[Path] | None = None) -> dict[str, object]:
    """Resolve literal class attributes from imported local modules."""
    constants = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.ImportFrom) or not node.module:
            continue
        module = Path(*node.module.split(".")).with_suffix(".py")
        imported = {item.name for item in node.names}
        candidate = next((parent / module for parent in path.parents
                          if drift._is_file(parent / module)), None)
        if candidate is None:
            continue
        try:
            imported_tree = ast.parse(candidate.read_text())
        except (OSError, SyntaxError):
            continue
        for class_node in imported_tree.body:
            if not isinstance(class_node, ast.ClassDef) or class_node.name not in imported:
                continue
            if approved_paths is not None and candidate.resolve() not in approved_paths:
                raise ValueError(f"imported constants file is not approved: {candidate}")
            for item in class_node.body:
                if (isinstance(item, ast.Assign) and len(item.targets) == 1
                        and isinstance(item.targets[0], ast.Name)
                        and isinstance(item.value, ast.Constant)):
                    constants[f"{class_node.name}.{item.targets[0].id}.value"] = item.value.value
    return constants


def _attribute_name(node: ast.AST) -> str:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
    return ".".join(reversed(parts))


def _spark_sql_queries(tree: ast.AST):
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "sql" and node.args):
            sql = drift._str_const(node.args[0])
            if sql:
                yield sql


def _spark_sql_constants(tree: ast.AST) -> dict[str, object]:
    """Return literal aliases from embedded ``spark.sql(SELECT ...)`` projections."""
    import sqlglot
    from sqlglot import expressions as exp

    literal_candidates = {}
    for sql in _spark_sql_queries(tree):
        for value, alias in re.findall(
                r"'([^']*)'\s+AS\s+([A-Za-z_][A-Za-z0-9_]*)", sql, re.IGNORECASE):
            literal_candidates.setdefault(alias, set()).add(value)
        try:
            statement = sqlglot.parse_one(sql, dialect="databricks")
        except Exception:
            continue
        selects = list(statement.find_all(exp.Select))
        if isinstance(statement, exp.Select) and statement not in selects:
            selects.insert(0, statement)
        for select in selects:
            for projection in select.expressions:
                inner = projection.this if isinstance(projection, exp.Alias) else projection
                if projection.alias and isinstance(inner, exp.Literal):
                    value = (inner.this if inner.is_string else
                             int(inner.this) if inner.is_int else float(inner.this))
                    literal_candidates.setdefault(projection.alias, set()).add(value)
                elif projection.alias and isinstance(inner, exp.Boolean):
                    literal_candidates.setdefault(projection.alias, set()).add(bool(inner.this))
                elif projection.alias and isinstance(inner, exp.Null):
                    literal_candidates.setdefault(projection.alias, set()).add(None)
    return {alias: next(iter(values)) for alias, values in literal_candidates.items()
            if len(values) == 1}


def _spark_sql_derivations(tree: ast.AST) -> dict[str, str]:
    """Return the small SQL-expression subset proven safe for deterministic authoring."""
    import sqlglot
    from sqlglot import expressions as exp

    derived = {}
    for sql in _spark_sql_queries(tree):
        try:
            statement = sqlglot.parse_one(sql, dialect="databricks")
        except Exception:
            continue
        for select in statement.find_all(exp.Select):
            for projection in select.expressions:
                inner = projection.this if isinstance(projection, exp.Alias) else projection
                if (projection.alias and isinstance(inner, exp.Anonymous)
                        and inner.name.casefold() == "to_json" and len(inner.expressions) == 1
                        and isinstance(inner.expressions[0], exp.Column)):
                    derived[projection.alias] = f"to_json(col({inner.expressions[0].name!r}))"
                elif (projection.alias and isinstance(inner, exp.JSONFormat)
                      and isinstance(inner.this, exp.Column)):
                    derived[projection.alias] = f"to_json(col({inner.this.name!r}))"
    return derived


def _reachable_functions(tree: ast.AST) -> list[ast.FunctionDef]:
    functions: dict[str, list[ast.FunctionDef]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            functions.setdefault(node.name, []).append(node)
    pending = [name for name in ("transform", "build") if name in functions]
    reachable, seen = [], set()
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        for function in functions.get(name, []):
            reachable.append(function)
            for call in (node for node in ast.walk(function) if isinstance(node, ast.Call)):
                called = getattr(call.func, "id", None)
                if called in functions and called not in seen:
                    pending.append(called)
    return reachable


def _embedded_spark_sql(path: Path) -> str:
    """Return the sole SQL literal used by a Python implementation."""
    tree = ast.parse(path.read_text())
    values = []
    for function in _reachable_functions(tree):
        assignments = {
            target.id: drift._str_const(node.value)
            for node in ast.walk(function) if isinstance(node, (ast.Assign, ast.AnnAssign))
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
            if isinstance(target, ast.Name) and drift._str_const(node.value)
        }
        for node in ast.walk(function):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "sql" and node.args):
                continue
            value = drift._str_const(node.args[0])
            if value is None and isinstance(node.args[0], ast.Name):
                value = assignments.get(node.args[0].id)
            if value:
                values.append(value.strip())
    if not values:
        raise ValueError(f"no literal spark.sql query in {path}")
    if len(values) != 1:
        raise ValueError(f"expected exactly one literal spark.sql query in {path}")
    return values[0]


def _validate_spark_sql_flow(path: Path, allowed_select_receivers: set[str] | None = None) -> None:
    """Reject DataFrame work beside spark.sql that the authoring plan would omit."""
    tree = ast.parse(path.read_text())
    allowed = {"createOrReplaceTempView", "deduplicate_by_slot", "sql"}
    select_receivers = {name.casefold() for name in (allowed_select_receivers or set())}
    for function in _reachable_functions(tree):
        calls = [node for node in ast.walk(function) if isinstance(node, ast.Call)]
        if not any(isinstance(node.func, ast.Attribute) and node.func.attr == "sql"
                   for node in calls):
            continue
        for node in calls:
            name = getattr(node.func, "id", None) or getattr(node.func, "attr", "")
            if name == "select":
                receiver = getattr(node.func.value, "id", "") if isinstance(node.func, ast.Attribute) else ""
                if (receiver.casefold() not in select_receivers or not all(
                        isinstance(arg, ast.Constant) and isinstance(arg.value, str)
                        for arg in node.args)):
                    raise ValueError("unhandled DataFrame operation: select")
                continue
            if name not in allowed:
                raise ValueError(f"unhandled DataFrame operation: {name}")


def _node_id(relation: dict | drift.SpecTable | str) -> str:
    name = relation if isinstance(relation, str) else _relation_name(relation)
    return re.sub(r"[^A-Za-z0-9_]+", "_", "__".join(name.split(".")[-2:])).strip("_")


def _compact(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", value.casefold())


def _dependency_node(dependency: str, prepared: list[dict]) -> str:
    wanted = _compact(_node_id(dependency))
    matches = []
    for entry in prepared:
        names = (_node_id(entry["relation"]), _node_id(entry["item"]["relation"]))
        if wanted in {_compact(name) for name in names}:
            matches.append(_node_id(entry["relation"]))
    if len(set(matches)) != 1:
        raise ValueError(f"dependency contract is missing or ambiguous: {dependency}")
    return matches[0]


def _replace_first_sql_relation(sql: str, keyword: str, relation: str,
                                replacement: str) -> str:
    pattern = re.compile(rf"(\b{keyword}\s+){re.escape(relation)}\b", re.IGNORECASE)
    updated, count = pattern.subn(lambda match: match.group(1) + replacement, sql, count=1)
    if count != 1:
        raise ValueError(f"expected one {keyword} reference to {relation}")
    return updated


def _replace_temp_view_relations(sql: str, names: list[str], dependencies: list[str],
                                 prepared: list[dict], keyword: str,
                                 skip: set[str] | None = None) -> tuple[str, set[str]]:
    used = set()
    skipped = {name.casefold() for name in (skip or set())}
    for name in names:
        if name.casefold() in skipped:
            continue
        node = _dependency_for_temp_view(name, dependencies, prepared)
        sql = _replace_first_sql_relation(sql, keyword, name, f"{{{{ ref('{node}') }}}}")
        used.add(node)
    return sql, used


def _dependency_for_temp_view(name: str, dependencies: list[str],
                              prepared: list[dict]) -> str:
    token = _compact(name)
    candidates = []
    for dependency in dependencies:
        node = _dependency_node(dependency, prepared)
        compact = _compact(node)
        if token == compact or token in compact:
            candidates.append((len(compact) - len(token), node))
    if not candidates:
        raise ValueError(f"no dependency matches temporary view {name}")
    candidates.sort()
    if len(candidates) > 1 and candidates[0][0] == candidates[1][0]:
        raise ValueError(f"ambiguous dependency for temporary view {name}")
    return candidates[0][1]


def _deduplicate_call(path: Path) -> tuple[list[str], list[str]]:
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call)
                and (getattr(node.func, "id", None) or getattr(node.func, "attr", ""))
                == "deduplicate_by_slot" and len(node.args) >= 3):
            continue
        keys = _string_list(node.args[1])
        ordering = _string_list(node.args[2])
        if isinstance(node.args[2], ast.Dict):
            raise ValueError("deduplicate_by_slot ordering must be a list, tuple, or set")
        if keys and ordering:
            return keys, ordering
    raise ValueError(f"deduplicate_by_slot call is incomplete: {path}")


def _selected_string_fields(path: Path, required: str) -> list[str]:
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "select"):
            fields = [arg.value for arg in node.args
                      if isinstance(arg, ast.Constant) and isinstance(arg.value, str)]
            if required.casefold() in {field.casefold() for field in fields}:
                return fields
    raise ValueError(f"lookup projection for {required} is missing: {path}")


def _implementation_python_files(item: dict, repos: dict[str, Path]) -> list[Path]:
    return [_implementation_path(record, repos)
            for record in item["implementation_files"]
            if record["relative_path"].endswith(".py")]


def _plan_provenance(item: dict, paths: list[Path], repos: dict[str, Path]) -> list[dict]:
    wanted = {path.resolve() for path in paths}
    return [{"implementation_sha256": record["sha256"],
             "relative_path": record["relative_path"]}
            for record in item["implementation_files"]
            if _implementation_path(record, repos) in wanted]


def _union_authoring_plan(entry: dict, prepared: list[dict], repos: dict[str, Path],
                          path: Path, sql: str) -> dict:
    relation, item = entry["relation"], entry["item"]
    temp_views = re.findall(
        r"createOrReplaceTempView\(\s*['\"]([^'\"]+)['\"]\s*\)", path.read_text())
    sql, used_refs = _replace_temp_view_relations(
        sql, temp_views, relation.dependencies, prepared, "FROM")
    expected_refs = {_dependency_node(value, prepared) for value in relation.dependencies}
    if used_refs != expected_refs:
        missing = ", ".join(sorted(expected_refs - used_refs))
        raise ValueError(f"union authoring plan is missing dependencies: {missing}")

    keys, ordering = _deduplicate_call(path)
    prefix = ["with unioned_raw as (", sql.rstrip(), "),", "unioned as (", "    select *",
              "    from unioned_raw", "    qualify row_number() over (",
              f"        partition by {', '.join(keys)}",
              f"        order by {', '.join(f'{field} desc' for field in ordering)}",
              "    ) = 1", ")"]
    final_source = "unioned"
    if relation.external_sources:
        if len(relation.external_sources) != 1 or len(relation.relation_logic) != 1:
            raise ValueError("union authoring plan supports one external lookup")
        external = relation.external_sources[0]
        if not isinstance(external, dict):
            external = {"relation": external,
                        "source_name": re.sub(r"[^A-Za-z0-9_]+", "_", external).strip("_")}
        logic = relation.relation_logic[0]
        alias = logic.get("temporary_name") or "lookup"
        join = logic.get("join_condition", "")
        join_fields = re.findall(
            r"([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)", join)
        lookup_matches = [field for owner, field in join_fields
                          if owner.casefold() == alias.casefold()]
        if len(join_fields) != 2 or len(lookup_matches) != 1:
            raise ValueError("external lookup join condition is incomplete")
        lookup_join_field = lookup_matches[0]
        lookup_fields = _selected_string_fields(path, lookup_join_field)
        match = re.search(
            r"deduplicate by ([A-Za-z_][A-Za-z0-9_]*) ordered by "
            r"([A-Za-z_][A-Za-z0-9_]*) descending",
            logic.get("source_transform", ""), re.IGNORECASE)
        if not match:
            raise ValueError("external lookup deduplication is incomplete")
        lookup_input_fields = list(lookup_fields)
        if match.group(2).casefold() not in {field.casefold() for field in lookup_input_fields}:
            lookup_input_fields.append(match.group(2))
        prefix += [",", f"{alias} as (", "    select",
                   "        " + ",\n        ".join(lookup_input_fields),
                   f"    from {{{{ source('raw', '{external['source_name']}') }}}}",
                   "    qualify row_number() over (",
                   f"        partition by {match.group(1)}",
                   f"        order by {match.group(2)} desc", "    ) = 1", ")", ",",
                   "enriched as (", "    select unioned.*, " + ", ".join(
                       f"{alias}.{field}" for field in lookup_fields
                       if field.casefold() != lookup_join_field.casefold()),
                   "    from unioned", f"    left join {alias} on {join}", ")"]
        final_source = "enriched"
    framework_facts = {
        name: fact for name, fact in
        (entry.get("evidence", {}).get("framework_facts") or {}).items()
        if fact.get("inline_in_plan")
    }
    if framework_facts:
        if any(not _IDENTIFIER.fullmatch(name) or not isinstance(fact.get("dbt_sql"), str)
               for name, fact in framework_facts.items()):
            raise ValueError("framework authoring facts are incomplete")
        expressions = ",\n        ".join(
            f"{fact['dbt_sql']} as {name}" for name, fact in framework_facts.items())
        prefix += [",", "with_framework as (", f"    select {final_source}.*,",
                   f"        {expressions}", f"    from {final_source}", ")"]
        final_source = "with_framework"
    return {"schema_version": 1, "kind": "sql_prefix_projection",
            "sql_prefix": "\n".join(prefix), "final_source": final_source,
            "output_columns": [column.bronze_field for column in relation.columns],
            "provenance": _plan_provenance(item, [path], repos)}


def _two_stage_authoring_plan(entry: dict, prepared: list[dict], repos: dict[str, Path],
                               stage_path: Path, final_path: Path) -> dict:
    relation, item = entry["relation"], entry["item"]
    stage = _embedded_spark_sql(stage_path)
    final = _embedded_spark_sql(final_path)
    stage_views = re.findall(
        r"createOrReplaceTempView\(\s*['\"]([^'\"]+)['\"]\s*\)", stage_path.read_text())
    final_views = re.findall(
        r"createOrReplaceTempView\(\s*['\"]([^'\"]+)['\"]\s*\)", final_path.read_text())
    stage, used_refs = _replace_temp_view_relations(
        stage, stage_views, relation.dependencies, prepared, "FROM")
    stage, unwrapped = re.subn(
        r"\n\(\s*SELECT", "\nSELECT", stage, count=1, flags=re.IGNORECASE)
    if unwrapped:
        stage = re.sub(r"\)\s*$", "", stage, count=1)
    stage_name = stage_path.stem.removesuffix("_stg1") + "_stg1"
    final = _replace_first_sql_relation(final, "FROM", stage_name, "stg1")
    final, final_refs = _replace_temp_view_relations(
        final, final_views, relation.dependencies, prepared, "JOIN", {stage_name})
    used_refs.update(final_refs)
    expected_refs = {_dependency_node(value, prepared) for value in relation.dependencies}
    if used_refs != expected_refs:
        missing = ", ".join(sorted(expected_refs - used_refs))
        raise ValueError(f"two-stage authoring plan is missing dependencies: {missing}")
    prefix = f"with stg1 as (\n{stage.rstrip()}\n),\njoined as (\n{final.rstrip()}\n)"
    return {"schema_version": 1, "kind": "sql_prefix_projection", "sql_prefix": prefix,
            "final_source": "joined",
            "output_columns": [column.bronze_field for column in relation.columns],
            "provenance": _plan_provenance(item, [stage_path, final_path], repos)}


def _single_dependency_sql_authoring_plan(
        entry: dict, prepared: list[dict], repos: dict[str, Path], path: Path) -> dict | None:
    relation, item = entry["relation"], entry["item"]
    if len(relation.dependencies) != 1 or relation.external_sources:
        return None
    try:
        _validate_spark_sql_flow(path)
        sql = _embedded_spark_sql(path)
    except (SyntaxError, ValueError):
        return None
    temp_views = re.findall(
        r"createOrReplaceTempView\(\s*['\"]([^'\"]+)['\"]\s*\)", path.read_text())
    sql, used_refs = _replace_temp_view_relations(
        sql, temp_views, relation.dependencies, prepared, "FROM")
    expected_refs = {_dependency_node(relation.dependencies[0], prepared)}
    if used_refs != expected_refs:
        return None
    prefix = ["with code_authoritative_raw as (", sql.rstrip(), ")"]
    final_source = "code_authoritative_raw"
    if "deduplicate_by_slot" in path.read_text():
        keys, ordering = _deduplicate_call(path)
        prefix += [",", "code_authoritative as (", "    select *",
                   "    from code_authoritative_raw", "    qualify row_number() over (",
                   f"        partition by {', '.join(keys)}",
                   f"        order by {', '.join(f'{field} desc' for field in ordering)}",
                   "    ) = 1", ")"]
        final_source = "code_authoritative"
    return {"schema_version": 1, "kind": "sql_prefix_projection",
            "sql_prefix": "\n".join(prefix), "final_source": final_source,
            "output_columns": [column.bronze_field for column in relation.columns],
            "provenance": _plan_provenance(item, [path], repos)}


def _sql_view_authoring_plan(entry: dict, prepared: list[dict], repos: dict[str, Path]) -> dict:
    import sqlglot
    from sqlglot import expressions as exp

    relation, item, evidence = entry["relation"], entry["item"], entry["evidence"]
    path = evidence["path"]
    wanted = str(evidence.get("physical_relation") or "").casefold()
    body = None
    for statement in sqlglot.parse(path.read_text(errors="ignore"), dialect="databricks",
                                   error_level=sqlglot.ErrorLevel.IGNORE):
        parsed = drift._view_from_create(statement) if statement is not None else None
        if parsed and parsed[0] == wanted:
            body = statement.expression.copy()
            break
    if body is None:
        raise ValueError(f"selected SQL view is missing: {wanted}")

    cte_names = {cte.alias_or_name.casefold() for cte in body.find_all(exp.CTE)}
    dependency_nodes = {_dependency_node(value, prepared) for value in relation.dependencies}
    external = {
        (value if isinstance(value, str) else value["relation"]).casefold():
        (re.sub(r"[^A-Za-z0-9_]+", "_", value).strip("_") if isinstance(value, str)
         else value["source_name"])
        for value in relation.external_sources
    }
    replacements = {}
    used_dependencies, used_external = set(), set()
    for index, table in enumerate(body.find_all(exp.Table)):
        if not table.db and table.name.casefold() in cte_names:
            continue
        source_relation = ".".join(
            part for part in (table.catalog, table.db, table.name) if part)
        replacement = None
        dependency = entry.get("dependency_aliases", {}).get(source_relation.casefold())
        try:
            node_id = _dependency_node(dependency or source_relation, prepared)
        except ValueError:
            node_id = None
        if node_id in dependency_nodes:
            replacement = f"{{{{ ref('{node_id}') }}}}"
            used_dependencies.add(node_id)
        elif source_relation.casefold() in external:
            source_name = external[source_relation.casefold()]
            replacement = f"{{{{ source('raw', '{source_name}') }}}}"
            used_external.add(source_relation.casefold())
        if replacement is None:
            raise ValueError(f"SQL view uses undeclared relation: {source_relation}")
        placeholder = f"__c2dbt_relation_{index}__"
        replacements[placeholder] = replacement
        table.set("catalog", None)
        table.set("db", None)
        table.set("this", exp.to_identifier(placeholder))

    if used_dependencies != dependency_nodes:
        missing = ", ".join(sorted(dependency_nodes - used_dependencies))
        raise ValueError(f"SQL view is missing dependencies: {missing}")
    if used_external != set(external):
        missing = ", ".join(sorted(set(external) - used_external))
        raise ValueError(f"SQL view is missing external sources: {missing}")
    sql = body.sql(dialect="databricks", pretty=True)
    for placeholder, replacement in replacements.items():
        sql = sql.replace(placeholder, replacement)
    return {
        "schema_version": 1,
        "kind": "sql_prefix_projection",
        "sql_prefix": f"with code_authoritative as (\n{sql}\n)",
        "final_source": "code_authoritative",
        "output_columns": [column.bronze_field for column in relation.columns],
        "provenance": _plan_provenance(item, [path], repos),
    }


def _projection_authoring_plan(entry: dict, prepared: list[dict], repos: dict[str, Path]) -> dict | None:
    relation, item = entry["relation"], entry["item"]
    if any(str(logic.get("where_clause") or logic.get("join_condition") or "").strip()
           or str(logic.get("join_type") or "").strip().casefold() not in {"", "projection"}
           for logic in relation.relation_logic):
        return None
    if len(relation.external_sources) == 1 and not relation.dependencies:
        external = relation.external_sources[0]
        source_name = (re.sub(r"[^A-Za-z0-9_]+", "_", external).strip("_")
                       if isinstance(external, str) else external.get("source_name"))
        if not source_name or not _IDENTIFIER.fullmatch(source_name):
            return None
        source = f"{{{{ source('raw', '{source_name}') }}}}"
    elif len(relation.dependencies) == 1 and not relation.external_sources:
        source = f"{{{{ ref('{_dependency_node(relation.dependencies[0], prepared)}') }}}}"
    else:
        return None
    path = entry.get("evidence", {}).get("path")
    if not isinstance(path, Path):
        return None
    return {
        "schema_version": 1,
        "kind": "sql_prefix_projection",
        "sql_prefix": f"with code_authoritative as (\n    select * from {source}\n)",
        "final_source": "code_authoritative",
        "output_columns": [column.bronze_field for column in relation.columns],
        "provenance": _plan_provenance(item, [path], repos),
    }


def _plan_expression(node: ast.AST) -> dict | None:
    if isinstance(node, ast.Constant):
        return {"literal": node.value}
    if isinstance(node, ast.Call):
        name = getattr(node.func, "id", None) or getattr(node.func, "attr", "")
        if (name == "col" and len(node.args) == 1
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)):
            return {"column": node.args[0].value}
    if isinstance(node, ast.Compare) and len(node.ops) == len(node.comparators) == 1:
        operations = {ast.Eq: "eq", ast.NotEq: "ne", ast.Gt: "gt", ast.GtE: "gte",
                      ast.Lt: "lt", ast.LtE: "lte"}
        operation = operations.get(type(node.ops[0]))
        left, right = _plan_expression(node.left), _plan_expression(node.comparators[0])
        if operation and left and right:
            return {"op": operation, "args": [left, right]}
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitAnd):
        left, right = _plan_expression(node.left), _plan_expression(node.right)
        if left and right:
            return {"op": "and", "args": [left, right]}
    return None


def _dataframe_alias(node: ast.AST) -> tuple[str, str] | None:
    if isinstance(node, ast.Name):
        return node.id, node.id
    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and node.func.attr == "alias" and len(node.args) == 1
            and isinstance(node.func.value, ast.Name)
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)):
        return node.func.value.id, node.args[0].value
    return None


def _input_variables(tree: ast.AST, source_ids: set[str]) -> dict[str, str]:
    variables = {}
    for node in ast.walk(tree):
        if (not isinstance(node, ast.Assign) or len(node.targets) != 1
                or not isinstance(node.targets[0], ast.Name)
                or not isinstance(node.value, ast.Call)
                or not isinstance(node.value.func, ast.Attribute)
                or node.value.func.attr != "get" or len(node.value.args) != 1
                or not isinstance(node.value.args[0], ast.Constant)):
            continue
        source_id = node.value.args[0].value
        if isinstance(source_id, str) and source_id in source_ids:
            variables[node.targets[0].id] = source_id
    return variables


def _simple_join_authoring_plan(entry: dict, repos: dict[str, Path], pipeline_path: Path,
                                python_path: Path) -> dict | None:
    try:
        tree = ast.parse(python_path.read_text())
    except (OSError, SyntaxError):
        return None
    data = drift._yaml_load(pipeline_path.read_text())
    sources = data.get("sources") or {}
    if not isinstance(sources, dict) or len(sources) < 2:
        return None
    variables = _input_variables(tree, set(sources))
    joins = [node for node in ast.walk(tree)
             if (isinstance(node, ast.Assign) and len(node.targets) == 1
                 and isinstance(node.targets[0], ast.Name)
                 and isinstance(node.value, ast.Call)
                 and isinstance(node.value.func, ast.Attribute)
                 and node.value.func.attr == "join")]
    if len(joins) != 1:
        return None
    join_assignment = joins[0]
    join_call = join_assignment.value
    left = _dataframe_alias(join_call.func.value)
    right_node = next((item.value for item in join_call.keywords if item.arg == "other"),
                      join_call.args[0] if join_call.args else None)
    right = _dataframe_alias(right_node) if right_node is not None else None
    condition_node = next((item.value for item in join_call.keywords if item.arg == "on"),
                          join_call.args[1] if len(join_call.args) > 1 else None)
    how_node = next((item.value for item in join_call.keywords if item.arg == "how"), None)
    condition = _plan_expression(condition_node) if condition_node is not None else None
    join_type = how_node.value if isinstance(how_node, ast.Constant) else "inner"
    if not left or not right or not condition or not isinstance(join_type, str):
        return None
    if left[0] not in variables or right[0] not in variables:
        return None
    selects = [node.value for node in ast.walk(tree)
               if (isinstance(node, ast.Return) and isinstance(node.value, ast.Call)
                   and isinstance(node.value.func, ast.Attribute)
                   and node.value.func.attr == "select"
                   and isinstance(node.value.func.value, ast.Name)
                   and node.value.func.value.id == join_assignment.targets[0].id)]
    if len(selects) != 1:
        return None
    projections = []
    for expression in selects[0].args:
        if (not isinstance(expression, ast.Call) or not isinstance(expression.func, ast.Attribute)
                or expression.func.attr != "alias" or len(expression.args) != 1
                or not isinstance(expression.args[0], ast.Constant)):
            return None
        rendered = _plan_expression(expression.func.value)
        name = expression.args[0].value
        if not rendered or not isinstance(name, str):
            return None
        projections.append({"name": name, "expression": rendered})

    def source_leaf(value: str) -> str:
        leaf = value.rsplit(".", 1)[-1]
        return re.sub(r"_(?:promotions_)?v\d+$", "", leaf, flags=re.IGNORECASE).casefold()

    external = entry["relation"].external_sources
    external_by_leaf = {}
    for value in external:
        relation = value if isinstance(value, str) else value.get("relation", "")
        source_name = (re.sub(r"[^A-Za-z0-9_]+", "_", relation).strip("_")
                       if isinstance(value, str) else value.get("source_name"))
        external_by_leaf.setdefault(source_leaf(relation), []).append(source_name)
    inputs = []
    for source_id, value in sources.items():
        pipeline = str((value or {}).get("pipeline") or "") if isinstance(value, dict) else ""
        relation = Path(pipeline).name.replace(".pipeline.yml", "").replace(".yml", "")
        matches = external_by_leaf.get(source_leaf(relation), [])
        if len(matches) != 1 or not _IDENTIFIER.fullmatch(source_id):
            return None
        inputs.append({"id": source_id, "kind": "source", "source_name": matches[0]})
    used = {variables[left[0]], variables[right[0]]}
    if used != {item["id"] for item in inputs}:
        return None
    stage_id = join_assignment.targets[0].id
    if not _IDENTIFIER.fullmatch(stage_id):
        return None
    return {
        "schema_version": 1,
        "kind": "relational_plan",
        "inputs": inputs,
        "stages": [{
            "id": stage_id, "operation": "join",
            "left": variables[left[0]], "right": variables[right[0]],
            "left_alias": left[1], "right_alias": right[1],
            "join_type": join_type.casefold().replace(" ", "_"),
            "condition": condition, "select": projections,
        }],
        "final_stage": stage_id,
        "output_columns": [column.bronze_field for column in entry["relation"].columns],
        "provenance": _plan_provenance(entry["item"], [pipeline_path, python_path], repos),
    }


def _authoring_plan(entry: dict, prepared: list[dict], repos: dict[str, Path]) -> dict | None:
    if entry.get("evidence", {}).get("kind") == "sql":
        return _sql_view_authoring_plan(entry, prepared, repos)
    if entry.get("evidence", {}).get("kind") == "yml":
        approved = {_implementation_path(record, repos).resolve()
                    for record in entry["item"]["implementation_files"]}
        for path in (Path(value) for value in entry["code"].source_module_paths):
            if path.suffix == ".py" and path.resolve() in approved:
                plan = _simple_join_authoring_plan(
                    entry, repos, entry["evidence"]["path"], path)
                if plan is not None:
                    return plan
    paths = _implementation_python_files(entry["item"], repos)
    stems = [path.stem for path in paths]
    if len(stems) != len(set(stems)):
        raise ValueError("authoring plan implementation stems are ambiguous")
    by_stem = {path.stem: path for path in paths}
    for stem, stage_path in by_stem.items():
        if stem.endswith("_stg1") and stem.removesuffix("_stg1") in by_stem:
            _validate_spark_sql_flow(stage_path)
            _validate_spark_sql_flow(by_stem[stem.removesuffix("_stg1")])
            return _two_stage_authoring_plan(
                entry, prepared, repos, stage_path, by_stem[stem.removesuffix("_stg1")])
    for path in paths:
        plan = _single_dependency_sql_authoring_plan(entry, prepared, repos, path)
        if plan is not None:
            return plan
    for path in paths:
        text = path.read_text()
        if "deduplicate_by_slot" not in text or len(entry["relation"].dependencies) < 2:
            continue
        aliases = {str(item.get("temporary_name") or "")
                   for item in entry["relation"].relation_logic
                   if item.get("temporary_name")}
        _validate_spark_sql_flow(path, aliases)
        sql = _embedded_spark_sql(path)
        if re.search(r"\bUNION\b", sql, re.IGNORECASE):
            return _union_authoring_plan(entry, prepared, repos, path, sql)
    if any(re.search(r"\b(?:spark\.sql|deduplicate_by_slot)\s*\(", path.read_text())
           for path in paths):
        return None
    return _projection_authoring_plan(entry, prepared, repos)


class _ResolveLocalConstants(ast.NodeTransformer):
    def __init__(self, constants: dict[str, object], mappings: dict[str, dict]):
        self.constants = constants
        self.mappings = mappings

    def visit_Name(self, node: ast.Name):
        return ast.copy_location(ast.Constant(self.constants[node.id]), node) \
            if node.id in self.constants else node

    def visit_Attribute(self, node: ast.Attribute):
        name = _attribute_name(node)
        return ast.copy_location(ast.Constant(self.constants[name]), node) \
            if name in self.constants else self.generic_visit(node)

    def visit_Subscript(self, node: ast.Subscript):
        node = self.generic_visit(node)
        if (isinstance(node.value, ast.Name) and node.value.id in self.mappings
                and isinstance(node.slice, ast.Constant)):
            value = self.mappings[node.value.id].get(node.slice.value)
            if value is not None:
                return ast.copy_location(ast.Constant(value), node)
        return node


def _python_derivations(path: Path, tree: ast.AST,
                        approved_paths: set[Path] | None = None) -> dict[str, str]:
    """Extract literal-name intermediate columns that feed the final projection."""
    constants = _imported_constants(path, tree, approved_paths)
    sql_constants = _spark_sql_constants(tree)
    constants.update({"banner": sql_constants.get("Banner") or sql_constants.get("BannerId")})
    constants = {name: value for name, value in constants.items() if value is not None}
    mappings, sequences = {}, {}
    for node in ast.walk(tree):
        if (not isinstance(node, ast.Assign) or len(node.targets) != 1
                or not isinstance(node.targets[0], ast.Name)):
            continue
        sequence = _string_list(node.value)
        if sequence:
            sequences[node.targets[0].id] = sequence
        if not isinstance(node.value, ast.Dict):
            continue
        values = {}
        for key, value in zip(node.value.keys, node.value.values):
            key_value = drift._str_const(key)
            resolved = value.value if isinstance(value, ast.Constant) else constants.get(
                _attribute_name(value))
            if key_value is not None and resolved is not None:
                values[key_value] = resolved
        if values:
            mappings[node.targets[0].id] = values

    resolver = _ResolveLocalConstants(constants, mappings)

    def render(node: ast.AST) -> str:
        return ast.unparse(resolver.visit(copy.deepcopy(node)))

    derived = {name: repr(value) for name, value in sql_constants.items()}
    derived.update(_spark_sql_derivations(tree))
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        call_name = getattr(node.func, "id", None) or getattr(node.func, "attr", "")
        if call_name == "withColumn" and len(node.args) >= 2:
            name = drift._str_const(node.args[0])
            if name:
                derived[name] = render(node.args[1])
            continue
        if call_name not in {"add_primary_key", "add_foreign_key", "add_data_hash"}:
            continue
        if len(node.args) < 3:
            continue
        name = drift._str_const(node.args[1])
        key_arg = node.args[3] if call_name == "add_foreign_key" and len(node.args) >= 4 else node.args[2]
        keys = (_string_list(key_arg) or
                (sequences.get(key_arg.id, []) if isinstance(key_arg, ast.Name) else []))
        if not name or not keys:
            continue
        columns = [f"col({key!r})" for key in keys]
        if call_name == "add_primary_key":
            columns.insert(0, "col('Meta_DataProviderKey')")
            derived[name] = f"xxhash64({', '.join(columns)})"
        elif call_name == "add_data_hash":
            derived[name] = f"xxhash64({', '.join(columns)})"
        else:
            provider = render(node.args[2])
            checks = " & ".join(f"col({key!r}).isNotNull()" for key in keys)
            derived[name] = (
                f"when({checks}, xxhash64(lit({provider}), {', '.join(columns)}, lit(None)))"
                ".otherwise(lit(None))")
    return derived


def _python_projection(path: Path, approved_paths: set[Path] | None = None) -> list[drift.CodeColumn]:
    """Return the final projection with proven intermediate derivations overlaid."""
    try:
        source = path.read_text()
        tree = ast.parse(source)
    except (OSError, SyntaxError):
        return []
    derivations = _python_derivations(path, tree, approved_paths)
    columns = []
    for expression in drift._largest_select_args(tree):
        name, type_name = drift._alias_and_type(expression)
        source_field = drift._first_col_name(expression) or ""
        name = name or source_field
        if not name:
            continue
        rendered = derivations.get(name, ast.get_source_segment(source, expression) or "")
        columns.append(drift.CodeColumn(source_field, name, drift.canonical_type(type_name),
                                        rendered))
    return columns


def _python_null_columns(path: Path) -> set[str]:
    """Columns emitted as literal NULL by any embedded Spark SQL branch."""
    try:
        tree = ast.parse(path.read_text())
    except (OSError, SyntaxError):
        return set()
    return {
        name.casefold()
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
        for name in re.findall(
            r"\bnull\s+AS\s+([A-Za-z_][A-Za-z0-9_]*)", node.value, re.IGNORECASE)
    }


def _primary_keys(paths: list[Path]) -> set[str]:
    keys = set()
    for path in paths:
        try:
            tree = ast.parse(path.read_text())
        except (OSError, SyntaxError):
            continue
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = getattr(node.func, "id", None) or getattr(node.func, "attr", "")
            if name != "add_primary_key" or len(node.args) < 2:
                continue
            if isinstance(node.args[1], ast.Constant) and isinstance(node.args[1].value, str):
                keys.add(node.args[1].value.casefold())
    return keys


def _source_relation(documents: list[drift.DimensionSpec], relation: dict) -> drift.SpecTable:
    expected = _relation_name(relation).casefold()
    relations = [item for document in documents for item in drift.document_relations(document)]
    exact = next((item for item in relations if _relation_name(item).casefold() == expected), None)
    if exact:
        return exact
    table = relation["table"].casefold()
    same_table = next((item for item in relations if item.table.casefold() == table), None)
    if same_table:
        return same_table
    raise ValueError(f"source specifications do not contain relation {_relation_name(relation)}")


def _template_kind(documents: list[drift.DimensionSpec], source: drift.SpecTable) -> str:
    if source.template_kind:
        return source.template_kind
    kinds = {document.kind for document in documents}
    return "gold" if kinds & {"presented", "derived"} else "bronze"


def _identity_score(item: dict, code: drift.CodeTable, kind: str) -> int:
    wanted_schema = item["relation"].get("schema", "").casefold()
    wanted_table = item["relation"]["table"].casefold()
    name = code.name.casefold().replace("`", "")
    schema, _, table = name.rpartition(".")
    physical_tables = [
        str(value) for value in code.target_location
        if value and "=" not in str(value)
    ]
    if physical_tables and drift._collapsed_table_name(
            physical_tables[-1]) == drift._collapsed_table_name(wanted_table):
        return 300
    if table == wanted_table and (not wanted_schema or schema == wanted_schema):
        return 300
    if table == wanted_table:
        return 280
    tokens = table.rsplit("_", 1)
    if len(tokens) == 2 and tokens[0] == wanted_table and tokens[1] in drift._KF_BANNERS:
        return 260
    stem = Path(code.name).stem.casefold()
    if stem == wanted_table:
        return 240
    return 40 if kind in {"yml", "python"} else 0


def _overlap(source: drift.SpecTable, code: drift.CodeTable) -> float:
    left = {column.bronze_field.casefold() for column in source.columns}
    right = {column.bronze_field.casefold() for column in code.columns}
    return len(left & right) / len(left | right) if left | right else 0.0


def _stage_score(item: dict, evidence: dict) -> int:
    target = item.get("target_layer", "").casefold()
    kind = evidence["kind"]
    if target in {"view", "derived"}:
        return 4 if kind == "sql" else 1
    if target == "presented":
        if kind == "yml" and evidence.get("orientation") == "target":
            return 4
        return 3 if kind == "python" else 1
    if target == "cleansed":
        return 4 if kind == "yml" and evidence.get("orientation") == "source" else 1
    return 1


def _framework_facts(data: dict, approved_paths: set[Path]) -> tuple[dict, list[Path]]:
    if str((data.get("target") or {}).get("outputType") or "").casefold() != "fact1":
        return {}, []
    suffixes = (
        "src/databricks/kingfisher/custom_modellers/fact1.py",
        "src/databricks/configs/system.yml",
    )
    paths = [next((path for path in approved_paths
                   if path.as_posix().endswith(suffix)), None) for suffix in suffixes]
    if any(path is None for path in paths):
        raise ValueError("fact1 framework implementation files are not approved")
    business_keys = (data.get("schema") or {}).get("businessKeys") or []
    if not isinstance(business_keys, list) or not business_keys:
        raise ValueError("fact1 pipeline has no businessKeys")
    columns = ", ".join(f"col({name!r})" for name in business_keys)
    quoted = ", ".join(repr(name) for name in business_keys)
    facts = {
        "Meta_ProcessingSlotId": {
            "pyspark_expression": "lit(processing_slot_id)",
            "dbt_sql": ("cast(coalesce({{ var('processing_slot_id', 'null') }}, "
                        "date_format(current_date(), 'yyyyMMdd')) as int)"),
            "provenance": "fact1 runtime processing_slot_id",
            "inline_in_plan": True,
        },
        "Meta_FactKeyHash": {
            "pyspark_expression": f"xxhash64({columns})",
            "dbt_sql": f"{{{{ kingfisher_key([{quoted}]) }}}}",
            "provenance": "fact1 businessKeys with system defaultHashAlgoritm=xxhash64",
            "inline_in_plan": False,
        },
    }
    return facts, paths


def _pipeline_candidate(path: Path, roots: list[str],
                        approved_paths: set[Path]) -> tuple[drift.CodeTable, dict]:
    data = drift._yaml_load(path.read_text())
    parsed = drift.parse_yml(data)
    code = drift.extract_code(str(path), roots)
    framework_facts, framework_paths = _framework_facts(data, approved_paths)
    for framework_path in framework_paths:
        value = str(framework_path)
        if value not in code.source_module_paths:
            code.source_module_paths.append(value)
    origins = {column.bronze_field.casefold(): "pipeline schema/transform" for column in code.columns}
    nullability = {}

    projection = {}
    modules = [Path(module_path) for module_path in code.source_module_paths
               if Path(module_path).resolve() in approved_paths]
    unapproved_modules = [module_path for module_path in code.source_module_paths
                          if Path(module_path).resolve() not in approved_paths]
    if unapproved_modules:
        raise ValueError(f"pipeline source module is not approved: {unapproved_modules[0]}")
    for module_path in modules:
        projection.update({column.bronze_field.casefold(): column
                           for column in _python_projection(module_path, approved_paths)})
    for column in code.columns:
        projected = projection.get(column.bronze_field.casefold())
        if projected:
            column.source_field = projected.source_field
            column.transform_expr = projected.transform_expr
            column.bronze_type = projected.bronze_type or column.bronze_type
            origins[column.bronze_field.casefold()] = "Python projection"
        framework = framework_facts.get(column.bronze_field)
        if framework:
            column.source_field = ""
            column.transform_expr = framework["pyspark_expression"]
            origins[column.bronze_field.casefold()] = "Pipeline framework"

    # Braze's cast transform is the final projection. Its named dictionary is more precise than
    # the input schema in pipeline.yml and preserves parameterised types such as map<string,string>.
    for module_path in modules:
        schema = _schema_dict(module_path, f"{parsed['name']}_schema")
        if schema:
            prior = {column.bronze_field.casefold(): column for column in code.columns}
            columns = []
            for name, type_name in schema:
                old = prior.get(name.casefold())
                columns.append(drift.CodeColumn(old.source_field if old else "", name, type_name,
                                                old.transform_expr if old else ""))
            technical = []
            for candidate in modules:
                try:
                    source = Path(candidate).read_text()
                    tree = ast.parse(source)
                except (OSError, SyntaxError):
                    continue
                for name, type_name, expression in drift._withcolumn_columns(tree, source):
                    if name.casefold() in {"slot", "submission", "meta_sourceslotid",
                                          "meta_sourcesubmissionid"}:
                        technical.append(drift.CodeColumn("", name,
                                                          drift.canonical_type(type_name) or "integer",
                                                          expression))
            seen = {column.bronze_field.casefold() for column in columns}
            for column in technical:
                if column.bronze_field.casefold() not in seen:
                    columns.append(column)
                    seen.add(column.bronze_field.casefold())
            code.columns = columns
            origins = {column.bronze_field.casefold(): "Spark schema dictionary"
                       for column in columns}
            break

    for implementation in [path, *modules]:
        for name, (type_name, nullable) in _struct_fields(implementation).items():
            matching = next((column for column in code.columns
                             if column.bronze_field.casefold() == name), None)
            if matching:
                if type_name:
                    matching.bronze_type = type_name
                if nullable is not None:
                    nullability[name] = nullable
        for name in _python_null_columns(implementation):
            nullability[name] = True
    return code, {"kind": "yml", "orientation": str(data.get("orientation", "")).casefold(),
                  "path": path, "origins": origins,
                  "nullability": nullability,
                  "keys": _primary_keys(modules),
                  "physical_relation": None,
                  "framework_facts": framework_facts}


def _approved_pipeline_schema_types(paths: list[Path]) -> dict[str, str]:
    candidates: dict[str, set[str]] = {}
    for path in paths:
        if not path.name.endswith((".yml", ".yaml")):
            continue
        parsed = drift.parse_yml(drift._yaml_load(path.read_text()))
        for name, type_name in parsed["schema_types"].items():
            canonical = drift.canonical_type(type_name)
            if canonical:
                candidates.setdefault(name.casefold(), set()).add(canonical)
    return {name: next(iter(values)) for name, values in candidates.items() if len(values) == 1}


def _sql_alias_types(path: Path, physical_relation: str,
                     known_types: dict[str, str]) -> dict[str, str]:
    import sqlglot
    from sqlglot import expressions as exp

    body = None
    for statement in sqlglot.parse(path.read_text(errors="ignore"), dialect="databricks",
                                   error_level=sqlglot.ErrorLevel.IGNORE):
        parsed = drift._view_from_create(statement) if statement is not None else None
        if parsed and parsed[0] == physical_relation.casefold():
            body = statement.expression
            break
    if body is None:
        return {}
    resolved = dict(known_types)
    projections = [projection for select in body.find_all(exp.Select)
                   for projection in select.expressions]
    changed = True
    while changed:
        changed = False
        for projection in projections:
            inner = projection.this if isinstance(projection, exp.Alias) else projection
            if not isinstance(inner, exp.Column):
                continue
            source_type = resolved.get(inner.name.casefold())
            target = projection.alias_or_name.casefold()
            if source_type and target not in resolved:
                resolved[target] = source_type
                changed = True
    return {name: type_name for name, type_name in resolved.items()
            if name not in known_types}


def _code_candidate(item: dict, repos: dict[str, Path], source: drift.SpecTable) -> tuple[drift.CodeTable, dict]:
    roots = [str(path) for path in repos.values()]
    candidates = []
    implementation_paths = [(_implementation_path(record, repos), record)
                            for record in item["implementation_files"]]
    approved_paths = {path.resolve() for path, _record in implementation_paths}
    pipeline_types = _approved_pipeline_schema_types(
        [path for path, _record in implementation_paths])
    struct_fields = {}
    for path, _ in implementation_paths:
        struct_fields.update(_struct_fields(path))
    for path, record in implementation_paths:
        if record.get("purpose") == "type_schema":
            continue
        if path.name.endswith(".pipeline.yml"):
            code, evidence = _pipeline_candidate(path, roots, approved_paths)
            if not code.columns and code.outputs:
                # A pipeline that writes several tables (SeamlessPayments POSLOG: df_transaction,
                # df_sale, ...) has no columns of its own; the spec is the output whose columns it names.
                code = drift._best_output(code, drift._pairing_names(
                    column.bronze_field for column in source.columns))
                evidence["origins"] = {column.bronze_field.casefold(): "pipeline output"
                                       for column in code.columns}
            candidates.append((code, evidence))
        elif path.suffix == ".py":
            extracted = drift.extract_python(path.read_text())
            projection = _python_projection(path, approved_paths) or extracted["columns"]
            if projection:
                code = drift.CodeTable(path.stem, [], extracted["action_filter"],
                                       projection, [str(path)])
                candidates.append((code, {
                    "kind": "python", "path": path,
                    "origins": {column.bronze_field.casefold(): "Python projection"
                                for column in code.columns},
                    "nullability": {name: True for name in _python_null_columns(path)},
                    "keys": _primary_keys([path]),
                    "physical_relation": None,
                }))
        elif path.suffix == ".sql":
            for name, code in drift._parse_view_file(path.read_text(errors="ignore")).items():
                evidence = {
                    "kind": "sql", "path": path,
                    "origins": {column.bronze_field.casefold(): "served SQL projection"
                                for column in code.columns},
                    "nullability": {}, "keys": set(), "physical_relation": name,
                }
                if _identity_score(item, code, "sql"):
                    candidates.append((code, evidence))
    if not candidates:
        raise ValueError(f"no executable projection found for {_relation_name(item['relation'])}")
    priorities = {"sql": 3, "yml": 2, "python": 1}
    code, evidence = max(candidates, key=lambda candidate: (
        _stage_score(item, candidate[1]),
        _identity_score(item, candidate[0], candidate[1]["kind"]),
        _overlap(source, candidate[0]), priorities[candidate[1]["kind"]],
        len(candidate[0].columns),
    ))
    if evidence["kind"] == "sql":
        pipeline_types.update(_sql_alias_types(
            evidence["path"], evidence["physical_relation"], pipeline_types))
    for column in code.columns:
        if not drift.canonical_type(column.bronze_type):
            candidates = {
                pipeline_types[name.casefold()]
                for name in (column.bronze_field, column.source_field)
                if name and name.casefold() in pipeline_types
            }
            pipeline_type = next(iter(candidates)) if len(candidates) == 1 else None
            if pipeline_type:
                column.bronze_type = pipeline_type
                evidence["origins"][column.bronze_field.casefold()] = "Approved pipeline schema"
        struct = struct_fields.get(column.bronze_field.casefold())
        if not struct:
            continue
        if struct[0]:
            column.bronze_type = struct[0]
            evidence["origins"][column.bronze_field.casefold()] = "Spark StructField"
        if struct[1] is not None:
            evidence["nullability"][column.bronze_field.casefold()] = struct[1]
    evidence["identity_score"] = _identity_score(item, code, evidence["kind"])
    evidence["column_overlap"] = _overlap(source, code)
    return code, evidence


def _metadata_index(documents: list[drift.DimensionSpec], preferred: drift.SpecTable) -> dict[str, drift.SpecColumn]:
    index = {column.bronze_field.casefold(): column for column in preferred.columns}
    for document in documents:
        for relation in drift.document_relations(document):
            for column in relation.columns:
                index.setdefault(column.bronze_field.casefold(), column)
    return index


def _derived_relation(item: dict, documents: list[drift.DimensionSpec], source: drift.SpecTable,
                      code: drift.CodeTable, evidence: dict) -> tuple[drift.SpecTable, list[dict]]:
    index = _metadata_index(documents, source)
    columns, derivation = [], []
    source_tables = [table for table in code.source_tables if table]
    for order, code_column in enumerate(code.columns, 1):
        key = code_column.bronze_field.casefold()
        original = index.get(key)
        code_type = drift.canonical_type(code_column.bronze_type)
        original_type = drift.canonical_type(original.bronze_type if original else "")
        if original_type == "tbd_needs_review":
            original_type = ""
        framework_type = _FRAMEWORK_METADATA_TYPES.get(key, "")
        final_type = code_type or original_type or framework_type
        type_basis = "code" if code_type else "source_spec" if original_type else (
            "framework" if framework_type else "review")
        nullable = evidence["nullability"].get(key,
                                               original.nullable if original else None)
        contributors = copy.deepcopy(code_column.contributors)
        if not contributors and original:
            contributors = copy.deepcopy(original.contributors)
        if not code_column.contributors and code_column.source_field:
            relation = source_tables[0] if len(source_tables) == 1 else ""
            contributors = [drift.SourceContribution(relation, code_column.source_field,
                                                      code_column.transform_expr)]
        elif not code_column.contributors and code_column.transform_expr:
            for contributor in contributors:
                contributor.transform = code_column.transform_expr
        transform = (code_column.transform_expr
                     if (code_column.contributors or code_column.source_field
                         or code_column.transform_expr) else
                     original.transform_text if original else "")
        dq_rule = original.dq_rule if original else ""
        if nullable is True:
            dq_rule = "\n".join(
                line for line in dq_rule.splitlines()
                if not re.search(r"\bnot\s+null\b", line, re.IGNORECASE))
        metadata = copy.deepcopy(original.metadata) if original else {}
        classification_source = (original if original and not code_column.transform_expr
                                 and len(contributors) <= 1 else None)
        if original and classification_source is None:
            metadata.pop("Column Level UC Tags", None)
            metadata["Classification Review"] = (
                "Derived or multi-source output needs PII classification review")
        metadata["Generation Basis"] = evidence["origins"].get(key, evidence["kind"])
        metadata["Field Order"] = str(order)
        columns.append(drift.SpecColumn(
            code_column.source_field or (original.source_field if original else ""),
            original.source_type if original else "", code_column.bronze_field, final_type,
            nullable, "PK" if key in evidence.get("keys", set()) else (
                original.cdc_role if original else ""),
            classification_source.pii if classification_source else "",
            transform, code_column.bronze_field.startswith("Meta_"), contributors,
            dq_rule=dq_rule, metadata=metadata,
        ))
        derivation.append({
            "column": code_column.bronze_field, "name": "code",
            "type": type_basis,
            "transform": "code" if code_column.transform_expr or code_column.source_field else (
                "source_spec" if transform else "direct"),
            "nullable": "code" if key in evidence["nullability"] else "source_spec" if original and original.nullable is not None else "review",
            "key": "code" if key in evidence.get("keys", set()) else (
                "source_spec" if original and original.cdc_role else "undeclared"),
            "pii": "source_spec" if classification_source and classification_source.pii else "review",
            "classification": {
                "pii": classification_source.pii if classification_source else "",
                "uc_tags": classification_source.metadata.get(
                    "Column Level UC Tags", "") if classification_source else "",
            },
        })
    physical = (evidence.get("physical_relation") or "").split(".")
    relation_dict = item["relation"]
    published = item.get("publish_relation")
    schema = (published.get("schema", "") if published else
              physical[-2] if len(physical) >= 2 else relation_dict.get("schema", ""))
    table = (published["table"] if published else
             physical[-1] if physical and physical[-1] else relation_dict["table"])
    code_graph_authoritative = bool(source_tables) and (
        evidence.get("kind") == "sql"
        or evidence.get("kind") == "yml" and evidence.get("orientation") == "target")
    code_sources = [re.sub(r"_(?:promotions_)?v\d+$", "", value, flags=re.IGNORECASE)
                    for value in source_tables]
    code_source_keys = {drift._norm_table(value) for value in code_sources}
    confirmed_logic = [copy.deepcopy(logic) for logic in item.get("relation_logic", [])
                       if drift._norm_table(".".join(filter(None, (
                           str(logic.get("source_schema", "")),
                           str(logic.get("source_table", "")),
                       )))) in code_source_keys]
    relation = drift.SpecTable(
        (published or relation_dict).get("catalog", ""), schema, table, source.source_system,
        code.action_filter or source.action_filter, columns, source.layer,
        (item.get("materialization") or {}).get("mode", source.materialization),
        data_asset=source.data_asset, update_frequency=source.update_frequency,
        dependencies=[] if code_graph_authoritative else item.get("dependencies", []),
        relation_logic=confirmed_logic if code_graph_authoritative else item.get("relation_logic", []),
        external_sources=(code_sources if code_graph_authoritative else [
            value for value in item.get("external_sources", [])
            if (value if isinstance(value, str) else value.get("relation", ""))
            .strip().casefold() != "calculated"]),
        template_kind=_template_kind(documents, source),
    )
    return relation, derivation


def _rewrite_published_dependencies(prepared: list[dict]) -> None:
    rewrites = {}
    for entry in prepared:
        source = entry["item"]["relation"]
        target = _relation_name(entry["relation"])
        rewrites[_relation_name(source).casefold()] = target
        rewrites[".".join(filter(None, (source.get("schema", ""), source["table"]))).casefold()] = target
    for entry in prepared:
        entry["relation"].dependencies = [
            rewrites.get(dependency.casefold(), dependency)
            for dependency in entry["relation"].dependencies]


def _promote_internal_sources(prepared: list[dict]) -> None:
    """Turn source declarations that name another generated relation into dependencies."""
    candidates: dict[str, set[str]] = {}
    target_layers: dict[str, str] = {}
    for entry in prepared:
        target = _relation_name(entry["relation"])
        source = entry["item"]["relation"]
        target_layers[target.casefold()] = str(entry["item"].get("target_layer", "")).casefold()
        external_names = [
            value if isinstance(value, str) else value.get("relation", "")
            for value in entry["relation"].external_sources]
        for name in (target, _relation_name(source),
                     ".".join(filter(None, (source.get("schema", ""), source["table"]))),
                     entry.get("evidence", {}).get("physical_relation", ""),
                     *external_names):
            if name:
                candidates.setdefault(name.casefold(), set()).add(target)
                leaf = drift._collapsed_table_name(str(name).rsplit(".", 1)[-1])
                candidates.setdefault(f"leaf:{leaf}", set()).add(target)
    for entry in prepared:
        relation = entry["relation"]
        own_name = _relation_name(relation).casefold()
        source_layer = str(entry["item"].get("source_layer", "")).casefold()

        def eligible(target: str) -> bool:
            target_layer = target_layers.get(target.casefold(), "")
            return target.casefold() != own_name and (
                not source_layer or not target_layer or target_layer == source_layer)

        remaining = []
        for source in relation.external_sources:
            source_relation = source if isinstance(source, str) else source.get("relation", "")
            possible = {target for target in candidates.get(str(source_relation).casefold(), set())
                        if eligible(target)}
            if not possible:
                leaf = drift._collapsed_table_name(str(source_relation).rsplit(".", 1)[-1])
                possible = {target for target in candidates.get(f"leaf:{leaf}", set())
                            if eligible(target)}
            dependency = next(iter(possible)) if len(possible) == 1 else None
            if dependency and dependency.casefold() != own_name:
                if dependency not in relation.dependencies:
                    relation.dependencies.append(dependency)
                entry.setdefault("dependency_aliases", {})[
                    str(source_relation).casefold()] = dependency
                for logic in relation.relation_logic:
                    logic_source = ".".join(filter(None, (
                        str(logic.get("source_schema", "")),
                        str(logic.get("source_table", "")),
                    )))
                    if logic_source.casefold() == str(source_relation).casefold():
                        logic["source_schema"] = ""
                        logic["source_table"] = dependency
            else:
                remaining.append(source)
        relation.external_sources = remaining


def _verify_fidelity(code: drift.CodeTable, relation: drift.SpecTable, generated_path: Path,
                     evidence: dict) -> dict:
    generated = drift.parse_mapping_document(str(generated_path)).layers[0]
    actual = {column.bronze_field.casefold(): column for column in generated.columns}
    expected_names = {column.bronze_field.casefold() for column in code.columns}
    unexpected = [column.bronze_field for column in generated.columns
                  if column.bronze_field.casefold() not in expected_names]
    if unexpected:
        raise ValueError(f"generated workbook has non-code column: {unexpected[0]}")
    checks = {"names": 0, "types": 0, "transforms": 0, "nullability": 0,
              "pii": 0, "uc_tags": 0}

    def transform(value: object) -> str:
        return " ".join(str(value or "").split()).casefold().replace("--", "")

    derived = {column.bronze_field.casefold(): column for column in relation.columns}
    for expected in code.columns:
        key = expected.bronze_field.casefold()
        current = actual.get(key)
        if current is None:
            raise ValueError(f"generated workbook lost code column: {expected.bronze_field}")
        checks["names"] += 1
        if expected.bronze_type:
            checks["types"] += 1
            if drift.canonical_type(current.bronze_type) != drift.canonical_type(expected.bronze_type):
                raise ValueError(f"generated workbook changed code type: {expected.bronze_field}")
        if expected.transform_expr:
            checks["transforms"] += 1
            if transform(current.transform_text) != transform(derived[key].transform_text):
                raise ValueError(f"generated workbook changed code transform: {expected.bronze_field}")
        if key in evidence["nullability"]:
            checks["nullability"] += 1
            if current.nullable != evidence["nullability"][key]:
                raise ValueError(f"generated workbook changed code nullability: {expected.bronze_field}")
        source = derived[key]
        expected_pii = workbook._display_pii(source.pii) or "TBD_NEEDS_REVIEW"
        checks["pii"] += 1
        if current.pii != expected_pii:
            raise ValueError(f"generated workbook changed PII classification: {expected.bronze_field}")
        # "--" is the template's "no tags" placeholder, on either side: a spec may declare it and
        # the writer writes it for a blank.
        expected_tags = source.metadata.get("Column Level UC Tags", "")
        checks["uc_tags"] += 1
        current_tags = current.metadata.get("Column Level UC Tags", "")
        if ("" if current_tags.strip() == "--" else current_tags) != (
                "" if expected_tags.strip() == "--" else expected_tags):
            raise ValueError(f"generated workbook changed UC tags: {expected.bronze_field}")
    if tuple(value.casefold() for value in drift.relation_identity(generated)) != tuple(
            value.casefold() for value in drift.relation_identity(relation)):
        raise ValueError(f"generated workbook changed code relation: {_relation_name(relation)}")
    return {
        "status": "matched", "code_columns": len(code.columns), "checks": checks,
        "template_metadata_columns": 0,
    }


def _resolve_dependency_types(prepared: list[dict]) -> None:
    """Fill served passthrough types from code-declared columns in mapped dependencies."""
    relations = {}
    for entry in prepared:
        for relation in (entry["item"]["relation"], {
                "catalog": entry["relation"].catalog, "schema": entry["relation"].schema,
                "table": entry["relation"].table}):
            relations[_relation_name(relation).casefold()] = entry
    inferred = set()
    changed = True
    while changed:
        changed = False
        for entry in prepared:
            dependencies = [relations.get(name.casefold())
                            for name in entry["relation"].dependencies]
            dependencies = [dependency for dependency in dependencies if dependency]
            if not dependencies:
                continue
            derived = {column.bronze_field.casefold(): column for column in entry["relation"].columns}
            derivation = {column["column"].casefold(): column for column in entry["derivation"]}
            for code_column in entry["code"].columns:
                key = code_column.bronze_field.casefold()
                marker = (id(entry), key)
                if code_column.bronze_type and marker not in inferred:
                    continue
                names = {code_column.bronze_field.casefold()}
                if code_column.source_field:
                    names.add(code_column.source_field.casefold())
                types = set()
                type_bases = set()
                for dependency in dependencies:
                    dependency_basis = {item["column"].casefold(): item
                                        for item in dependency["derivation"]}
                    for column in dependency["relation"].columns:
                        if (column.bronze_field.casefold() in names and column.bronze_type):
                            types.add(drift.canonical_type(column.bronze_type))
                            type_bases.add(dependency_basis[column.bronze_field.casefold()]["type"])
                if len(types) != 1:
                    continue
                resolved_type = types.pop()
                basis = "code" if type_bases == {"code"} else "source_spec"
                origin = ("dependent live-code schema" if basis == "code"
                          else "dependent contract schema")
                prior = (code_column.bronze_type, derivation[key]["type"],
                         entry["evidence"]["origins"].get(key))
                code_column.bronze_type = resolved_type
                derived[key].bronze_type = resolved_type
                derived[key].source_type = resolved_type
                derived[key].metadata["Generation Basis"] = origin
                derivation[key]["type"] = basis
                entry["evidence"]["origins"][key] = origin
                inferred.add(marker)
                if prior != (resolved_type, basis, origin):
                    changed = True


def regenerate(mapping_path: Path, output_dir: Path, repos: dict[str, Path],
               source_root: Path) -> dict:
    manifest = json.loads(mapping_path.read_text())
    validate_mapping(manifest, repos, source_root)
    if output_dir.exists() and any(output_dir.iterdir()):
        raise ValueError(f"output directory is not empty: {output_dir}")
    workbooks = output_dir / "workbooks"
    workbooks.mkdir(parents=True, exist_ok=True)
    parsed, used, outputs, prepared = {}, set(), [], []
    for item in manifest["mappings"]:
        documents = []
        source_paths = []
        for source_record in item["source_specs"]:
            source_path = _contained_file(
                source_root, source_record.get("relative_path"), "source specification")
            source_paths.append(source_path)
            if source_path not in parsed:
                parsed[source_path] = drift.parse_mapping_document(str(source_path))
            documents.append(parsed[source_path])
        source = _source_relation(documents, item["relation"])
        code, evidence = _code_candidate(item, repos, source)
        relation, derivation = _derived_relation(item, documents, source, code, evidence)
        prepared.append({"item": item, "documents": documents, "source_paths": source_paths,
                         "code": code, "evidence": evidence, "relation": relation,
                         "derivation": derivation})
    _promote_internal_sources(prepared)
    _rewrite_published_dependencies(prepared)
    _resolve_dependency_types(prepared)
    for entry in prepared:
        item, documents, source_paths = (entry["item"], entry["documents"], entry["source_paths"])
        code, evidence, relation, derivation = (
            entry["code"], entry["evidence"], entry["relation"], entry["derivation"])
        context = drift._render_context(str(source_paths[0]), [entry for document in documents
                                                               for entry in drift.document_relations(document)])
        context["code_authoritative"] = True
        context["version_entries"] = final._original_version_entries(source_paths)
        rows = drift._mapping_rows_for_relation(relation)
        for row in rows:
            row["Key Semantics"] = "cdc" if relation.template_kind == "bronze" else "target"
        stem = ".".join(filter(None, (relation.schema, relation.table))) or relation.table
        filename = drift.unique_workbook_name(stem, _relation_name(relation), source_paths[0], used)
        path = workbooks / filename
        rendered = workbook.write_canonical_workbook(
            drift.default_layer_template(relation.template_kind), str(path), relation, rows,
            context=context)
        fidelity = _verify_fidelity(code, relation, path, evidence)
        basis = {area: dict(Counter(entry[area] for entry in derivation))
                 for area in ("name", "type", "transform", "nullable", "key", "pii")}
        selected = next(record for record in item["implementation_files"]
                        if _implementation_path(record, repos) == evidence["path"])
        actual_node_id = _node_id(relation)
        authoring_residue = None
        try:
            authoring_plan = _authoring_plan(entry, prepared, repos)
        except (OSError, SyntaxError, TypeError, ValueError) as error:
            authoring_plan = None
            authoring_residue = {
                "reason": str(error),
                "source": "implementation_extraction",
            }
        if authoring_plan is None and authoring_residue is None:
            authoring_residue = {
                "reason": "specification lacks an executable authoring plan",
                "source": "implementation_extraction",
            }
        if authoring_plan is not None and relation.relation_logic:
            authoring_plan["relation_logic_sha256"] = hashlib.sha256(json.dumps(
                relation.relation_logic, sort_keys=True,
                separators=(",", ":")).encode()).hexdigest()
        authoring_record = None
        if authoring_plan is not None:
            plans = output_dir / "plans"
            plans.mkdir(exist_ok=True)
            plan_path = plans / f"{actual_node_id}.json"
            plan_path.write_text(json.dumps(authoring_plan, indent=2) + "\n")
            plan_format = ("relational-plan-v1"
                           if authoring_plan.get("kind") == "relational_plan"
                           else "sql-prefix-v1")
            authoring_record = {"format": plan_format,
                                "path": f"plans/{plan_path.name}",
                                "sha256": _sha256(plan_path)}
        output_record = {
            "origin": {"mode": "migration"},
            "relation": {"catalog": relation.catalog, "schema": relation.schema,
                         "table": relation.table},
            "mapped_relation": item["relation"], "mapped_node_id": item["node_id"],
            "retired_relations": item.get("retired_relations", []),
            "node_id": actual_node_id,
            "spec": f"workbooks/{filename}", "sha256": _sha256(path),
            "template_kind": relation.template_kind,
            "header_sheet": "Header", "attributes_sheet": "Attributes",
            "source_layer": item.get("source_layer", ""),
            "target_layer": relation.template_kind.replace("_", " ").title(),
            "materialization": item.get("materialization") or {
                "mode": relation.materialization, "provenance": "live code"},
            "source_specs": item["source_specs"],
            "implementation_files": item["implementation_files"],
            "selected_implementation": {
                "kind": evidence["kind"], "repo": selected["repo"],
                "relative_path": selected["relative_path"],
                "identity_score": evidence["identity_score"],
                "column_overlap": evidence["column_overlap"],
            },
            "dependencies": relation.dependencies, "external_sources": relation.external_sources,
            "relation_logic": relation.relation_logic, "audit": rendered["audit"],
            "code_fidelity": fidelity, "generation": {
                "basis": basis, "columns": derivation,
            },
            "metadata_review_count": rendered["metadata_review_count"],
            "review_summary": {
                "human_review_required": rendered["metadata_review_count"]},
        }
        if authoring_record is not None:
            output_record["authoring_plan"] = authoring_record
        if authoring_residue is not None:
            output_record["authoring_residue"] = authoring_residue
        outputs.append(output_record)
    result = {
        "schema_version": 2, "code_authoritative": True,
        "status": "review_required" if any(item["metadata_review_count"] for item in outputs) else "complete",
        "policy": manifest["policy"], "pairing_manifest": mapping_path.name,
        "pairing_manifest_sha256": _sha256(mapping_path), "outputs": outputs,
        "summary": {
            "relations": len(outputs),
            "audited": sum(item["audit"]["status"] == "passed" for item in outputs),
            "code_fidelity_matched": sum(item["code_fidelity"]["status"] == "matched" for item in outputs),
            "metadata_review_required": sum(item["metadata_review_count"] for item in outputs),
            "generation_basis": {
                area: dict(sum((Counter(item["generation"]["basis"].get(area, {}))
                                for item in outputs), Counter()))
                for area in ("name", "type", "transform", "nullable", "key", "pii")},
        },
    }
    output = output_dir / "code-authoritative-specs.outputs.json"
    output.write_text(json.dumps(result, indent=2) + "\n")
    return {**result, "manifest": str(output)}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pairing_manifest", type=Path)
    parser.add_argument("output_dir", type=Path)
    parser.add_argument("--repo", action="append", default=[], metavar="ID=PATH", required=True)
    parser.add_argument("--source-root", type=Path, required=True)
    args = parser.parse_args(argv)
    result = regenerate(args.pairing_manifest.resolve(), args.output_dir.resolve(),
                        _repo_bindings(args.repo), args.source_root.resolve())
    summary = dict(result["summary"])
    summary.update(status=result["status"], manifest=result["manifest"])
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
