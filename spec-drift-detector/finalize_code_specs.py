"""Emit complete code-matching workbooks in the approved layer template family.

The reviewed workbook is evidence, not the final schema authority. This command combines the
original mapping documents, the final ODCS contracts, and the enforced dbt manifest. It writes one
layer-template workbook per final relation. Every
original field is either translated into a final row or given an agent-authored removal disposition
in the sidecar evidence.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import date
import hashlib
import json
from pathlib import Path
import re
import shutil
import warnings

import yaml

import campaign_workbook as workbook
import drift_detector as drift


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _relation_name(relation: dict | tuple[str, str, str]) -> str:
    values = relation if isinstance(relation, tuple) else (
        relation.get("catalog", ""), relation.get("schema", ""), relation.get("table", ""))
    return ".".join(str(value) for value in values if value)


def _custom(payload: dict, name: str, default=None):
    return next((item.get("value") for item in payload.get("customProperties", [])
                 if item.get("property") == name), default)


def _property_custom(property_: dict, name: str, default=None):
    return next((item.get("value") for item in property_.get("customProperties", [])
                 if item.get("property") == name), default)


def _contract_units(path: Path) -> dict[str, dict]:
    units = json.loads(path.read_text())
    if not isinstance(units, list):
        raise ValueError("contract manifest must contain a list")
    return {_relation_name(unit["relation"]): unit for unit in units}


def _contract_hashes(units: dict[str, dict]) -> dict[str, str]:
    return {name: _sha256(Path(unit["contract"])) for name, unit in units.items()}


def _dbt_nodes(path: Path) -> dict[str, tuple[str, dict]]:
    manifest = json.loads(path.read_text())
    return {node["name"]: (unique_id, node) for unique_id, node in manifest.get("nodes", {}).items()
            if unique_id.startswith("model.")}


def _original_relations(paths: list[Path]) -> list[tuple[Path, drift.SpecTable]]:
    relations = []
    for path in paths:
        document = drift.parse_mapping_document(str(path))
        relations.extend((path, relation) for relation in drift.document_relations(document))
    return relations


def _matching_originals(relations: list[tuple[Path, drift.SpecTable]], relation_name: str):
    exact = [(path, relation) for path, relation in relations
             if _relation_name(drift.relation_identity(relation)).casefold() == relation_name.casefold()]
    if exact:
        return exact
    table = relation_name.rsplit(".", 1)[-1].casefold()
    return [(path, relation) for path, relation in relations if relation.table.casefold() == table]


def _column_index(originals: list[tuple[Path, drift.SpecTable]]):
    by_target, by_source = defaultdict(list), defaultdict(list)
    for path, relation in originals:
        for column in relation.columns:
            item = (path, relation, column)
            by_target[column.bronze_field.casefold()].append(item)
            if column.source_field:
                by_source[column.source_field.casefold()].append(item)
            for contributor in column.contributors:
                if contributor.source_field:
                    by_source[contributor.source_field.casefold()].append(item)
    return by_target, by_source


def _original_id(path: Path, relation: drift.SpecTable, column: drift.SpecColumn) -> str:
    payload = {
        "path": str(path.resolve()),
        "relation": drift.relation_identity(relation),
        "target": column.bronze_field,
        "source": column.source_field,
        "contributors": [(item.relation, item.source_field, item.transform)
                         for item in column.contributors],
        "metadata": column.metadata,
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()[:16]


def _sanitise_sql(sql: str) -> tuple[str, dict[str, str]]:
    sql = re.sub(r"\{\{\s*ref\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}", r"\1", sql)
    sql = re.sub(r"\{\{\s*source\(\s*['\"][^'\"]+['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}",
                 r"\1", sql)
    replacements = {}

    def replace_jinja(match: re.Match) -> str:
        token = f"JINJA_EXPRESSION_{len(replacements)}"
        replacements[token] = match.group(0)
        return token

    return re.sub(r"\{\{[^}]+\}\}", replace_jinja, sql), replacements


def _sql_expressions(sql: str) -> dict[str, str]:
    try:
        import sqlglot
        from sqlglot import exp

        sanitised, replacements = _sanitise_sql(sql)
        tree = sqlglot.parse_one(sanitised, read="databricks")
    except Exception:
        return {}
    candidates: dict[str, list[tuple[int, str]]] = defaultdict(list)
    for alias in tree.find_all(exp.Alias):
        name = alias.alias
        expression = alias.this
        rendered = expression.sql(dialect="databricks")
        for token, jinja in replacements.items():
            rendered = re.sub(token, jinja, rendered, flags=re.IGNORECASE)
        simple = isinstance(expression, exp.Column) and expression.name.casefold() == name.casefold()
        cast_same = (isinstance(expression, exp.Cast) and isinstance(expression.this, exp.Column)
                     and expression.this.name.casefold() == name.casefold())
        candidates[name.casefold()].append((2 if simple else 1 if cast_same else 0, rendered))
    return {name: min(items)[1] for name, items in candidates.items()}


def _dbt_tests(manifest_path: Path) -> dict[str, dict[str, list[str]]]:
    manifest = json.loads(manifest_path.read_text())
    tests: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    for node in manifest.get("nodes", {}).values():
        if node.get("resource_type") != "test" or not node.get("attached_node"):
            continue
        column = node.get("column_name")
        name = (node.get("test_metadata") or {}).get("name")
        if column and name:
            tests[node["attached_node"]][column].append(name)
    return tests


def _dq_from_tests(names: list[str]) -> str:
    labels = {"not_null": "F: Not Null", "unique": "F: Unique"}
    return "\n".join(labels[name] for name in names if name in labels)


def _template_instruction(text: str) -> bool:
    """A cell still holding the template's own instruction, such as `<< Please replace this text >>`."""
    return text.startswith("<<")


def _meaningful(value: object) -> str:
    text = str(value or "").strip()
    return "" if text.casefold() in {"--", "nan", "none"} or _template_instruction(text) else text


def _normal_sql(value: object) -> str:
    return re.sub(r"[`\s]+", "", str(value or "")).casefold()


def _quality_issues(rows: list[dict], node: dict, tests: dict[str, list[str]]) -> list[str]:
    issues = []
    expressions = _sql_expressions(node.get("raw_code", ""))
    raw_sql = _normal_sql(node.get("raw_code", ""))
    seen = set()
    for row in rows:
        target = str(row.get("Column", ""))
        identity = (target.casefold(), str(row.get("Source File/Table Name", "")).casefold(),
                    str(row.get("Source Field", "")).casefold(), _normal_sql(row.get("Transformation Logic")))
        if identity in seen:
            issues.append(f"duplicate contributor row for {target}")
        seen.add(identity)
        description = str(row.get("Field Description", ""))
        if re.search(r"\b(xxhash|coalesce\s*\(|cast\s*\(|select\s|case\s+when)\b", description, re.I):
            issues.append(f"code expression used as description for {target}")
        if str(row.get("Nullable", "")).upper() not in {"TRUE", "FALSE"}:
            issues.append(f"nullable is not explicit for {target}")
        if str(row.get("PII", "")).upper() not in {
                "TRUE", "FALSE", "LIMITED", "NON PERSONAL",
                "LEVEL 1", "LEVEL 2", "LEVEL 3", "LEVEL 4"}:
            issues.append(f"PII is not explicit for {target}")
        if str(row.get("Source File/Table Name", "")) in {"See Attributes", "__COMPUTED__"}:
            issues.append(f"placeholder source relation for {target}")
        if str(row.get("Source File/Table Name", "")).casefold().startswith("temporary table"):
            issues.append(f"legacy temporary-table source relation for {target}")
        if str(row.get("Comments", "")).strip() == "Added by the code-matching dbt implementation.":
            issues.append(f"generic implementation comment for {target}")
        expected = expressions.get(target.casefold())
        actual_sql = _normal_sql(row.get("Transformation Logic"))
        if expected and actual_sql != _normal_sql(expected) and actual_sql not in raw_sql:
            issues.append(f"transformation does not match final SQL for {target}")
        dq = str(row.get("DQ Validation Rule(s)", "")).casefold()
        if "not_null" in tests.get(target, []) and "not null" not in dq:
            issues.append(f"not-null test missing from DQ rules for {target}")
        if "unique" in tests.get(target, []) and "unique" not in dq:
            issues.append(f"unique test missing from DQ rules for {target}")
    return issues


def _contributors(property_: dict | None, original: drift.SpecColumn | None,
                  contract: dict) -> list[dict]:
    declared = _property_custom(property_ or {}, "x-source-contributors", []) or []
    if declared:
        return declared
    if original and original.contributors:
        return [{"source_relation": item.relation, "source_field": item.source_field,
                 "transform": item.transform} for item in original.contributors]
    source_field = _property_custom(property_ or {}, "x-source-field", "")
    dependencies = _custom(contract, "x-dependencies", []) or []
    external = _custom(contract, "x-external-sources", []) or []
    relations = list(dependencies)
    relations.extend(item if isinstance(item, str) else item.get("relation") or item.get("source_name", "")
                     for item in external)
    relations = [item for item in relations if item]
    return [{"source_relation": relations[0] if len(relations) == 1 else "",
             "source_field": source_field, "transform": ""}]


def _choose_original(name: str, property_: dict | None, by_target: dict, by_source: dict):
    candidates = by_target.get(name.casefold(), [])
    if candidates:
        return candidates[0]
    source = _property_custom(property_ or {}, "x-source-field", "")
    candidates = by_source.get(str(source).casefold(), []) if source else []
    return candidates[0] if candidates else None


def _current_rows(node: dict, contract: dict, originals, tests: dict[str, list[str]], sql: str):
    properties = {item["name"].casefold(): item
                  for item in contract["schema"][0].get("properties", [])}
    by_target, by_source = _column_index(originals)
    expressions = _sql_expressions(sql)
    rows = []
    for order, dbt_column in enumerate(node.get("columns", {}).values(), 1):
        name = dbt_column["name"]
        property_ = properties.get(name.casefold())
        selected = _choose_original(name, property_, by_target, by_source)
        original = selected[2] if selected else None
        original_ids = [_original_id(*selected)] if selected else []
        metadata = dict(original.metadata) if original else {}
        contributors = _contributors(property_, original, contract) or [{}]
        transform = (_property_custom(property_ or {}, "x-transform", "")
                     or next((item.get("transform", "") for item in contributors
                              if item.get("transform")), "")
                     or (original.transform_text if original else "")
                     or expressions.get(name.casefold(), ""))
        dq = (_property_custom(property_ or {}, "x-dq", "")
              or (original.dq_rule if original else ""))
        for rule in _dq_from_tests(tests.get(name, [])).splitlines():
            if rule and rule.casefold() not in dq.casefold():
                dq = f"{dq}\n{rule}" if dq else rule
        key = "PK" if property_ and property_.get("primaryKey") else original.cdc_role if original else ""
        nullable = "FALSE" if ((property_ or {}).get("required") or "not_null" in tests.get(name, [])) else "TRUE"
        pii = original.pii if original else ""
        source_type = original.source_type if original else ""
        for contributor in contributors:
            comment = _meaningful(metadata.get("Comments"))
            if original is None:
                comment = "Added by the code-matching dbt implementation."
            rows.append({
                **metadata,
                "Order": order,
                "Source File/Table Name": contributor.get("source_relation", ""),
                "Source Field": contributor.get("source_field", "")
                                or _property_custom(property_ or {}, "x-source-field", ""),
                "Source Data Type": source_type or metadata.get("Source Data Type", ""),
                "Column": name,
                "Data Type": dbt_column.get("data_type", "string"),
                "Nullable": nullable,
                "Key": key,
                "PII": pii,
                "Transformation Logic": transform,
                "DQ Validation Rule(s)": dq,
                "Comments": comment,
                "Review Note": "",
                "Original IDs": original_ids,
                "Decision Status": "requires-agent",
                "Decision Rationale": "",
            })
    return rows


def _target_description(paths: list[Path], relation_name: str) -> str:
    try:
        import openpyxl
        for path in paths:
            book = openpyxl.load_workbook(path, read_only=True, data_only=False)
            if "Source to Cleansed - Header" not in book.sheetnames:
                book.close()
                continue
            sheet = book["Source to Cleansed - Header"]
            for row in sheet.iter_rows():
                for cell in row:
                    if "target table description" in str(cell.value or "").casefold():
                        value = sheet.cell(cell.row, cell.column + 1).value
                        book.close()
                        if _meaningful(value):
                            return _meaningful(value)
                        break
            book.close()
    except Exception:
        pass
    return f"Code-matching specification for {relation_name}."


def _document_description(path: Path) -> str:
    """Read the business description from any supported legacy mapping workbook."""
    from openpyxl import load_workbook

    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message=r"Data Validation extension is not supported.*")
        book = load_workbook(path, read_only=True, data_only=False)
    labels = ("target table description", "target derived view / table description",
              "target derived view/table description", "target derived view table description",
              "target view / table description")
    try:
        for sheet in book.worksheets:
            for row in sheet.iter_rows():
                for cell in row:
                    text = _normal_header(cell.value)
                    if not any(label in text for label in labels):
                        continue
                    value = _workbook_text(sheet.cell(cell.row, cell.column + 1).value)
                    if value:
                        return value
    finally:
        book.close()
    return ""


def _header_values(relation_name: str, contract: dict, originals, source_paths: list[Path]):
    systems = sorted({item.source_system for _, item in originals if item.source_system})
    contributors = sorted({contributor.relation for _, item in originals for column in item.columns
                           for contributor in column.contributors if contributor.relation})
    data_assets = sorted({item.data_asset for _, item in originals if item.data_asset})
    frequencies = sorted({item.update_frequency for _, item in originals if item.update_frequency})
    materialization = _custom(contract, "x-materialization", {}) or {}
    physical = _custom(contract, "x-code-physical-relation", {}) or {}
    comments = [
        "Generated from the final agent-authored dbt model and migrated to the approved layer template.",
        "Original specifications: " + ", ".join(path.name for path in source_paths),
        "Materialization: " + str(materialization.get("mode", "view")),
    ]
    if frequencies:
        comments.append("Original update frequency: " + ", ".join(frequencies))
    if physical and _relation_name(physical).casefold() != relation_name.casefold():
        comments.append("Physical implementation relation: " + _relation_name(physical))
    source_relation = contributors[0] if len(contributors) == 1 else "See Attributes"
    source_parts = source_relation.split(".")
    return {
        "Target Table Description": _target_description(source_paths, relation_name),
        "source system name": systems[0] if len(systems) == 1 else "Multiple sources",
        "source {schema name}": source_parts[-2] if len(source_parts) > 1 else "",
        "source table name": source_parts[-1] if source_relation != "See Attributes" else source_relation,
        "source type": "dbt ref/source",
        "data asset": ", ".join(data_assets),
        "lite table": "FALSE",
        "cleansed lite table filter rules": "",
        "design comments": "\n".join(comments),
    }


def _version_entry() -> dict[str, str]:
    return {
        "Version #": "1.0",
        "By": "Agent-generated",
        "Date": date.today().isoformat(),
        "Description": "Migrated to the approved layer template and matched to implementation code.",
        "Mapping Tab(s) changed": "Header; Attributes",
        "Fields Impacted (List fields affected by change)": "All",
        "Framework": drift.TARGET_SCHEMA_REVIEW_PLACEHOLDER,
    }


def _excel_text(value: object) -> str:
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value or "").strip()


def _original_version_entries(paths: list[Path]) -> list[dict[str, str]]:
    from openpyxl import load_workbook

    entries, seen = [], set()
    for path in paths:
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message=r"Data Validation extension is not supported.*")
            book = load_workbook(path, read_only=True, data_only=False)
        sheet_name = "Version" if "Version" in book.sheetnames else (
            "Version History" if "Version History" in book.sheetnames else "")
        if not sheet_name:
            book.close()
            continue
        sheet = book[sheet_name]
        header_row = next((row for row in range(1, sheet.max_row + 1)
                           if any(_normal_header(cell.value) == "version #" for cell in sheet[row])), 1)
        headers = {_meaningful(cell.value): cell.column for cell in sheet[header_row] if _meaningful(cell.value)}
        for row in range(header_row + 1, sheet.max_row + 1):
            entry = {header: _excel_text(sheet.cell(row, column).value)
                     for header, column in headers.items()
                     if _meaningful(sheet.cell(row, column).value)}
            if not entry:
                continue
            schema_version = entry.pop("Schema Version", "")
            if schema_version:
                suffix = f"Legacy schema version: {schema_version}"
                entry["Description"] = "\n".join(filter(None, [entry.get("Description", ""), suffix]))
            fingerprint = json.dumps(entry, sort_keys=True)
            if fingerprint not in seen:
                seen.add(fingerprint)
                entries.append(entry)
        book.close()
    return entries


def _next_version(entries: list[dict[str, str]]) -> str:
    current = str(entries[-1].get("Version #", "")).strip() if entries else ""
    match = re.fullmatch(r"(\d+)(?:\.(\d+))?", current)
    if not match:
        return str(len(entries) + 1)
    if match.group(2) is None:
        return str(int(match.group(1)) + 1)
    return f"{match.group(1)}.{int(match.group(2)) + 1}"


def _query_values(paths: list[Path], jobs: list[dict]) -> dict[str, list[str]]:
    from openpyxl import load_workbook

    aliases = {
        "datatype": "DataType", "nullable": "Nullable", "pii": "PII",
        "integratedkey": "IntegratedKey", "jointype": "JoinType",
        "bannerdistinction": "BannerDistinction", "updatefrequency": "UpdateFrequency",
        "sourcesystemname": "Source System Name", "iservercode": "iServerCode",
        "dataasset": "DataAsset",
    }
    result = {name: [] for name in aliases.values()}

    def add(name: str, value: object) -> None:
        text = "False" if value is False else "True" if value is True else _meaningful(value)
        if not text:
            return
        if re.search(r"\btbc\b|\*{3,}", text, re.IGNORECASE):
            return
        if name == "PII" and text.casefold() == "indirect":
            text = "LIMITED"
        if text.casefold() not in {item.casefold() for item in result[name]}:
            result[name].append(text)

    for path in paths:
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message=r"Data Validation extension is not supported.*")
            book = load_workbook(path, read_only=False, data_only=False)
        if "Query" in book.sheetnames:
            sheet = book["Query"]
            for column in sheet.iter_cols(min_row=1, max_row=sheet.max_row):
                key = re.sub(r"[^a-z0-9]", "", str(column[0].value or "").casefold())
                name = aliases.get(key)
                if name:
                    for cell in column[1:]:
                        add(name, cell.value)
        book.close()
    for job in jobs:
        for row in job["header_rows"]:
            add("Source System Name", row.get("source system name"))
            add("iServerCode", row.get("source system iserver code"))
        add("DataAsset", job["header_values"].get("data asset"))
    return {name: values for name, values in result.items() if values}


def _workbook_text(value: object) -> str:
    if value is True:
        return "TRUE"
    if value is False:
        return "FALSE"
    text = str(value or "").strip()
    return ("" if text.casefold() in {"--", "nan", "none"} or text.startswith("=") or _template_instruction(text)
            else text)


def _normal_header(value: object) -> str:
    return " ".join(str(value or "").split()).casefold()


def _header_context(path: Path) -> dict:
    from openpyxl import load_workbook

    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message=r"Data Validation extension is not supported.*")
        book = load_workbook(path, read_only=False, data_only=False)
    context = {"banner_labels": [], "sources": [], "targets": [],
               "description": _document_description(path)}

    def labels(sheet, row: int) -> dict[int, str]:
        return {cell.column: str(cell.value or "").strip() for cell in sheet[row]
                if str(cell.value or "").strip()}

    def banner_columns(row_labels: dict[int, str]) -> dict[int, str]:
        return {column: label for column, label in row_labels.items()
                if "true" in label.casefold() and "false" in label.casefold()
                and not any(word in label.casefold()
                            for word in ("materialised", "lite table", "nullable", "pii", "key"))}

    def column(row_labels: dict[int, str], *needles: str) -> int | None:
        return next((number for number, label in row_labels.items()
                     if all(needle in _normal_header(label) for needle in needles)), None)

    if "Source to Cleansed - Header" in book.sheetnames:
        sheet = book["Source to Cleansed - Header"]
        header_row = next(row for row in range(1, sheet.max_row + 1)
                          if any("source system name" in _normal_header(cell.value)
                                 for cell in sheet[row]))
        row_labels = labels(sheet, header_row)
        banners = banner_columns(row_labels)
        context["banner_labels"] = list(banners.values())[:12]
        source_columns = {
            "source system name": column(row_labels, "source system name"),
            "source system iserver code": column(row_labels, "source system iserver code"),
            "source {schema name}": column(row_labels, "source", "schema name"),
            "source table name": column(row_labels, "source table name"),
            "source type": column(row_labels, "source type"),
            "data asset": column(row_labels, "data asset"),
            "lite table": column(row_labels, "lite table"),
            "target schema": column(row_labels, "cleansed database schema"),
            "target table": column(row_labels, "cleansed table name"),
            "filter rules": column(row_labels, "filter rules"),
            "design comments": column(row_labels, "design comments"),
        }
        for row in range(header_row + 1, sheet.max_row + 1):
            item = {name: _workbook_text(sheet.cell(row, number).value)
                    for name, number in source_columns.items() if number}
            if not item.get("source system name") and not item.get("source table name"):
                continue
            item.update({label: _workbook_text(sheet.cell(row, number).value)
                         for number, label in banners.items()})
            context["sources"].append(item)
        explicit_codes = defaultdict(list)
        for item in context["sources"]:
            system, code = item.get("source system name", ""), item.get("source system iserver code", "")
            if system and code and code.casefold() not in {value.casefold() for value in explicit_codes[system]}:
                explicit_codes[system].append(code)
        for item in context["sources"]:
            if not item.get("source system iserver code"):
                codes = explicit_codes.get(item.get("source system name", ""), [])
                if len(codes) == 1:
                    item["source system iserver code"] = codes[0]
    elif "Base Object to Table Mapping" in book.sheetnames:
        sheet = book["Base Object to Table Mapping"]
        source_header = next(row for row in range(1, sheet.max_row + 1)
                             if any("base object schema" in _normal_header(cell.value)
                                    for cell in sheet[row]))
        row_labels = labels(sheet, source_header)
        banners = banner_columns(row_labels)
        context["banner_labels"] = list(banners.values())[:12]
        schema_column = column(row_labels, "base object schema")
        table_column = next((number for number, label in row_labels.items()
                             if "base object" in _normal_header(label)
                             and ("table" in _normal_header(label) or "file" in _normal_header(label))
                             and "schema" not in _normal_header(label)), None)
        for row in range(source_header + 1, sheet.max_row + 1):
            row_text = " ".join(_workbook_text(cell.value) for cell in sheet[row])
            if "delivered by this design" in row_text.casefold():
                break
            table = _workbook_text(sheet.cell(row, table_column).value) if table_column else ""
            if not table:
                continue
            item = {
                "source {schema name}": _workbook_text(sheet.cell(row, schema_column).value)
                if schema_column else "",
                "source table name": table,
            }
            for name, needles in {
                "pre-join source transformation": ("pre-join", "transformation"),
                "join type": ("join type",),
                "join condition": ("join condition",),
                "where clause": ("where clause",),
                "post-join temporary table name": ("post-join", "temporary"),
                "design comments": ("design comments",),
            }.items():
                number = column(row_labels, *needles)
                if number:
                    item[name] = _workbook_text(sheet.cell(row, number).value)
            item.update({label: _workbook_text(sheet.cell(row, number).value)
                         for number, label in banners.items()})
            context["sources"].append(item)

        for header_row in range(source_header + 1, sheet.max_row):
            target_labels = labels(sheet, header_row)
            update_column = column(target_labels, "update frequency")
            name_column = next((number for number, label in target_labels.items()
                                if "table name" in _normal_header(label)
                                or "view name" in _normal_header(label)), None)
            if update_column is None or name_column is None:
                continue
            target_banners = banner_columns(target_labels)
            data_row = header_row + 1
            if not _workbook_text(sheet.cell(data_row, name_column).value):
                continue
            entry = {
                "table": _workbook_text(sheet.cell(data_row, name_column).value),
                "update_frequency": _workbook_text(sheet.cell(data_row, update_column).value),
            }
            schema_column = next((number for number, label in target_labels.items()
                                  if "schema" in _normal_header(label)), None)
            if schema_column:
                entry["schema"] = _workbook_text(sheet.cell(data_row, schema_column).value)
            owner_column = column(target_labels, "business owner")
            permission_column = column(target_labels, "permission group")
            materialised_column = column(target_labels, "materialised")
            data_asset_column = column(target_labels, "data asset")
            comments_column = column(target_labels, "design comments")
            if owner_column:
                entry["business_owner"] = _workbook_text(sheet.cell(data_row, owner_column).value)
            if permission_column:
                entry["permission_groups"] = _workbook_text(sheet.cell(data_row, permission_column).value)
            if materialised_column:
                entry["materialised"] = _workbook_text(sheet.cell(data_row, materialised_column).value)
            if data_asset_column:
                entry["data_asset"] = _workbook_text(sheet.cell(data_row, data_asset_column).value)
            if comments_column:
                entry["design_comments"] = _workbook_text(sheet.cell(data_row, comments_column).value)
            entry["banners"] = [label for number, label in target_banners.items()
                                if _workbook_text(sheet.cell(data_row, number).value).upper() == "TRUE"]
            context["targets"].append(entry)
    book.close()
    return context


def _relation_leaf(value: object) -> str:
    return re.sub(r"[^a-z0-9]", "", str(value or "").rsplit(".", 1)[-1].casefold())


def _logic_summary(logic: list[dict]) -> list[str]:
    lines = []
    for item in logic:
        relation = ".".join(filter(None, [str(item.get("source_schema") or ""),
                                           str(item.get("source_table") or "")]))
        details = [relation or "computed source"]
        if item.get("join_type"):
            details.append(str(item["join_type"]))
        if item.get("join_condition"):
            details.append("on " + str(item["join_condition"]))
        if item.get("where_clause"):
            details.append("where " + str(item["where_clause"]))
        if item.get("temporary_name"):
            details.append("as " + str(item["temporary_name"]))
        if item.get("source_transform"):
            details.append(str(item["source_transform"]))
        lines.append("; ".join(details))
    return lines


def _enrich_header_rows(job: dict, context: dict, index: int) -> None:
    source_metadata = context["sources"] if index == 0 else []
    if index > 0 and index - 1 < len(context["targets"]):
        prior = context["targets"][index - 1]
        source_metadata = [{"source table name": prior.get("table", ""),
                            **{label: "TRUE" if label in prior.get("banners", []) else "FALSE"
                               for label in context["banner_labels"]}}]
    enriched = []
    for authored in job["header_rows"]:
        matches = [item for item in source_metadata
                   if _relation_leaf(item.get("source table name"))
                   == _relation_leaf(authored.get("source table name"))]
        for metadata in matches or [{}]:
            row = dict(authored)
            for name in ("source system name", "source system iserver code", "source type"):
                if metadata.get(name):
                    row[name] = metadata[name]
            for label in context["banner_labels"]:
                if label in metadata:
                    row[label] = metadata[label]
            enriched.append(row)
    target = context["targets"][index] if index < len(context["targets"]) else {}
    notes = []
    if target.get("update_frequency"):
        notes.append("Original design update frequency: " + target["update_frequency"])
    if target.get("business_owner"):
        notes.append("Original business owner: " + target["business_owner"])
    if target.get("permission_groups"):
        notes.append("Original permission groups: " + target["permission_groups"])
    if target.get("materialised"):
        notes.append("Original design materialised: " + target["materialised"])
    if target.get("banners"):
        names = [re.split(r"\s*\(", " ".join(label.split()))[0] for label in target["banners"]]
        notes.append("Original target banner coverage: " + ", ".join(names))
    logic = _logic_summary(_custom(job["contract"], "x-relation-logic", []) or [])
    if logic:
        notes.append("Final relation logic:\n- " + "\n- ".join(logic))
    if enriched and notes:
        current = _meaningful(enriched[0].get("design comments"))
        enriched[0]["design comments"] = "\n".join(filter(None, [current, *notes]))
    for row in enriched[1:]:
        row["design comments"] = ""
    job["header_rows"] = enriched
    job["header_banner_labels"] = context["banner_labels"]


def _transition(document: drift.DimensionSpec, relation: drift.SpecTable) -> tuple[str, str]:
    if document.kind == "presented":
        return ("Presented", "View") if relation.layer == "View" else ("Cleansed", "Presented")
    if document.kind == "derived":
        return "Presented", "Derived"
    if document.kind == "bronze":
        return "Source", "Bronze"
    return "Source", "Cleansed"


def _complete_relation_logic(logic: list[dict]) -> list[dict]:
    keys = ("join_condition", "join_type", "source_schema", "source_table",
            "source_transform", "temporary_name", "where_clause")
    return [{**{key: str(item.get(key) or "") for key in keys},
             "provenance": item.get("provenance") or []} for item in logic]


def _audit_clean_workbook(path: Path, jobs: list[dict], version_count: int,
                          query_values: dict[str, list[str]]) -> dict:
    from openpyxl import load_workbook

    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message=r"Data Validation extension is not supported.*")
        book = load_workbook(path, read_only=False, data_only=False)
    expected_sheets = ["Version"]
    for job in jobs:
        expected_sheets.extend(workbook.transition_sheet_names(job["source_layer"], job["target_layer"]))
    expected_sheets.extend(["Query", "Lists of values"])
    if book.sheetnames != expected_sheets:
        book.close()
        raise ValueError(f"{path.name}: unexpected or missing worksheets: {book.sheetnames}")
    for sheet in book.worksheets:
        expected_state = "hidden" if sheet.title in {"Query", "Lists of values"} else "visible"
        if sheet.sheet_state != expected_state:
            book.close()
            raise ValueError(f"{path.name}: {sheet.title} must be {expected_state}")
    version = book["Version"]
    actual_versions = sum(version.cell(row, 1).value not in (None, "")
                          for row in range(2, version.max_row + 1))
    if actual_versions != version_count:
        book.close()
        raise ValueError(f"{path.name}: version history is incomplete")
    query = book["Query"]
    query_headers = {str(query.cell(1, column).value): column
                     for column in range(1, query.max_column + 1) if query.cell(1, column).value}
    for name, expected in query_values.items():
        column = query_headers.get(name)
        actual = [] if column is None else [str(query.cell(row, column).value)
                                            for row in range(2, query.max_row + 1)
                                            if query.cell(row, column).value not in (None, "")]
        if {item.casefold() for item in actual} != {item.casefold() for item in expected}:
            book.close()
            raise ValueError(f"{path.name}: Query lookup {name} is incomplete")
    forbidden = ("__relation_logic__", "__original_relation_logic__", "see attributes",
                 "temporary table", "added by the code-matching dbt implementation.",
                 "proposal:", "human review required:")
    for sheet in book.worksheets:
        for row in sheet.iter_rows():
            for cell in row:
                text = str(cell.value or "")
                lowered = text.casefold()
                marker = next((token for token in forbidden if token in lowered), None)
                if marker or re.search(r"\btbc\b|\*{3,}", text, re.IGNORECASE):
                    book.close()
                    raise ValueError(
                        f"{path.name}: placeholder or legacy content in {sheet.title}!{cell.coordinate}")
    for job in jobs:
        header_name, attributes_name = workbook.transition_sheet_names(
            job["source_layer"], job["target_layer"])
        header = book[header_name]
        source_rows = sum(header.cell(row, 4).value not in (None, "")
                          for row in range(9, header.max_row + 1))
        if source_rows != len(job["header_rows"]):
            book.close()
            raise ValueError(f"{path.name}: {header_name} lost source rows")
        attributes = book[attributes_name]
        if not any(attributes.cell(row, 14).value not in (None, "")
                   for row in range(4, attributes.max_row + 1)):
            book.close()
            raise ValueError(f"{path.name}: {attributes_name} has no target rows")
    book.close()
    return {"status": "passed", "sheet_count": len(expected_sheets),
            "version_rows": actual_versions, "transition_count": len(jobs)}


def _verify_workbook(path: Path, relation: dict, node: dict) -> dict:
    document = drift.parse_mapping_document(str(path))
    expected_name = _relation_name(relation).casefold()
    parsed = next((item for item in document.layers
                   if _relation_name(drift.relation_identity(item)).casefold() == expected_name), None)
    if parsed is None:
        raise ValueError(f"{path.name}: relation {relation} is absent from the combined workbook")
    actual_relation = {"catalog": parsed.catalog, "schema": parsed.schema, "table": parsed.table}
    if actual_relation != relation:
        raise ValueError(f"{path.name}: relation {actual_relation} does not match {relation}")
    expected = [(column["name"], drift.canonical_type(column.get("data_type", "")))
                for column in node.get("columns", {}).values()]
    expected_names = {name.casefold() for name, _ in expected}
    actual = [(column.bronze_field, drift.canonical_type(column.bronze_type))
              for column in parsed.columns if column.bronze_field.casefold() in expected_names]
    if actual != expected:
        raise ValueError(f"{path.name}: workbook columns do not match the enforced dbt schema")
    for column in parsed.columns:
        if column.nullable is None:
            raise ValueError(f"{path.name}: nullable is not explicit for {column.bronze_field}")
        if str(column.pii).casefold() not in {
                "true", "false", "limited", "non personal", "level 1", "level 2", "level 3",
                "level 4", "tbd_needs_review"}:
            raise ValueError(f"{path.name}: PII is not explicit for {column.bronze_field}")
    return {"relation": actual_relation, "column_count": len(actual), "status": "matched"}


def _source_map(reviewed: dict) -> dict[str, list[Path]]:
    result: dict[str, list[Path]] = defaultdict(list)
    for item in reviewed.get("review_items", []):
        source = Path(item.get("source_spec", ""))
        relation = item.get("relation", "")
        if source and source not in result[relation]:
            result[relation].append(source)
    return result


def _source_context(reviewed: dict):
    sources_by_relation = _source_map(reviewed)
    all_sources = sorted({path for paths in sources_by_relation.values() for path in paths})
    missing = [str(path) for path in all_sources if not path.exists()]
    if missing:
        raise FileNotFoundError(f"original specification is missing: {missing[0]}")
    parsed_sources = {path: drift.parse_mapping_document(str(path)) for path in all_sources}
    return sources_by_relation, all_sources, parsed_sources


def _dedupe_sources(paths: list[Path], parsed_sources: dict[Path, drift.DimensionSpec]):
    canonical: dict[str, Path] = {}
    duplicates: dict[str, list[str]] = defaultdict(list)
    ordered = sorted(paths, key=lambda path: (bool(re.search(r" \(\d+\)\.xlsx$", path.name)), path.name))
    for path in ordered:
        fingerprint = drift._document_graph_fingerprint(parsed_sources[path])
        if fingerprint not in canonical:
            canonical[fingerprint] = path
        else:
            duplicates[str(canonical[fingerprint])].append(str(path))
    return list(canonical.values()), dict(duplicates)


def _output_templates(template: Path | None = None) -> dict[str, Path]:
    if template is not None:
        return {kind: template for kind in ("bronze", "silver", "gold", "lite_gold")}
    return {kind: Path(drift.default_layer_template(kind))
            for kind in ("bronze", "silver", "gold", "lite_gold")}


def _template_hashes(templates: dict[str, Path]) -> dict[str, str]:
    return {kind: _sha256(path) for kind, path in templates.items()}


def prepare_authoring(reviewed_manifest: Path, contract_manifest: Path, dbt_manifest: Path,
                      output_path: Path, template: Path | None = None) -> dict:
    reviewed = json.loads(reviewed_manifest.read_text())
    contracts = _contract_units(contract_manifest)
    nodes = _dbt_nodes(dbt_manifest)
    tests = _dbt_tests(dbt_manifest)
    templates = _output_templates(template)
    sources_by_relation, all_sources, parsed_sources = _source_context(reviewed)
    relations = {}
    for reviewed_output in reviewed.get("outputs", []):
        relation = reviewed_output["relation"]
        relation_name = _relation_name(relation)
        unit = contracts[relation_name]
        contract = yaml.safe_load(Path(unit["contract"]).read_text())
        unique_id, node = nodes[unit["node_id"]]
        physical_source_paths = sources_by_relation[relation_name]
        source_paths, duplicate_sources = _dedupe_sources(physical_source_paths, parsed_sources)
        source_relations = [(path, item) for path in source_paths
                            for item in drift.document_relations(parsed_sources[path])]
        originals = _matching_originals(source_relations, relation_name)
        suggested = _current_rows(node, contract, originals, tests.get(unique_id, {}),
                                  node.get("raw_code", ""))
        original_facts = []
        for path, original_relation in originals:
            for column in original_relation.columns:
                original_facts.append({
                    "id": _original_id(path, original_relation, column),
                    "source_spec": str(path),
                    "relation": _relation_name(drift.relation_identity(original_relation)),
                    "target": column.bronze_field,
                    "type": column.bronze_type,
                    "nullable": drift._nullable_str(column.nullable),
                    "key": column.cdc_role,
                    "pii": column.pii,
                    "source_field": column.source_field,
                    "source_type": column.source_type,
                    "transform": column.transform_text,
                    "dq": column.dq_rule,
                    "contributors": [{"relation": item.relation, "field": item.source_field,
                                      "transform": item.transform} for item in column.contributors],
                    "metadata": column.metadata,
                })
        relations[relation_name] = {
            "relation": relation,
            "node_id": unit["node_id"],
            "source_specs": [str(path) for path in source_paths],
            "duplicate_source_specs": duplicate_sources,
            "code": {"columns": list(node.get("columns", {}).values()),
                     "sql": node.get("raw_code", ""),
                     "expressions": _sql_expressions(node.get("raw_code", "")),
                     "dependencies": _custom(contract, "x-dependencies", []) or [],
                     "external_sources": _custom(contract, "x-external-sources", []) or [],
                     "relation_logic": _custom(contract, "x-relation-logic", []) or []},
            "original_facts": original_facts,
            "suggested_dispositions": [{
                "original_id": fact["id"],
                "disposition": "removed",
                "decision_status": "requires-agent",
                "rationale": "",
            } for fact in original_facts
                if fact["id"] not in {item for row in suggested for item in row.get("Original IDs", [])}],
            "suggested_header_values": _header_values(
                relation_name, contract, originals, source_paths),
            "suggested_version_entry": _version_entry(),
            "suggested_rows": suggested,
        }
    result = {
        "schema_version": 1,
        "status": "requires_agent_authoring",
        "instructions": (
            "A coding assistant must review every relation against its SQL and original facts. "
            "Copy corrected values into an authoring manifest, set every row Decision Status to "
            "agent-authored, provide a Decision Rationale, and set status to authored. The renderer "
            "does not accept this suggestion packet directly."),
        "inputs": {
            "reviewed_manifest": str(reviewed_manifest),
            "reviewed_manifest_sha256": _sha256(reviewed_manifest),
            "contract_manifest": str(contract_manifest),
            "contract_manifest_sha256": _sha256(contract_manifest),
            "dbt_manifest": str(dbt_manifest),
            "dbt_manifest_sha256": _sha256(dbt_manifest),
            "templates": {kind: str(path) for kind, path in templates.items()},
            "templates_sha256": _template_hashes(templates),
            "contracts_sha256": _contract_hashes(contracts),
            "originals_sha256": {str(path): _sha256(path) for path in all_sources},
        },
        "relations": relations,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(result, indent=2) + "\n")
    return result


def _authored_rows(entry: dict, originals, node: dict, relation_name: str,
                   tests: dict[str, list[str]] | None = None) -> list[dict]:
    rows = entry.get("rows")
    if not isinstance(rows, list) or not rows:
        raise ValueError(f"{relation_name}: agent authoring has no rows")
    decision_rows = rows
    if any(not row.get("Column") for row in rows):
        raise ValueError(f"{relation_name}: final workbook rows must all describe output fields")
    incomplete = [row for row in decision_rows
                  if row.get("Decision Status") != "agent-authored"
                  or not _meaningful(row.get("Decision Rationale"))]
    if incomplete:
        raise ValueError(f"{relation_name}: every semantic row needs an agent decision and rationale")
    incomplete_targets = [row.get("Column") for row in decision_rows if row.get("Column") and (
        not _meaningful(row.get("Field Description"))
        or not _meaningful(row.get("Transformation Logic")))]
    if incomplete_targets:
        raise ValueError(f"{relation_name}: incomplete final field specification for {incomplete_targets[0]}")
    expected_originals = {_original_id(path, relation, column)
                          for path, relation in originals for column in relation.columns}
    dispositions = entry.get("original_dispositions", [])
    if not isinstance(dispositions, list) or any(
            item.get("disposition") != "removed"
            or item.get("decision_status") != "agent-authored"
            or not _meaningful(item.get("rationale")) for item in dispositions):
        raise ValueError(f"{relation_name}: removed original fields need agent-authored dispositions")
    covered = ({item for row in decision_rows for item in row.get("Original IDs", [])}
               | {item.get("original_id") for item in dispositions})
    if covered != expected_originals:
        missing = sorted(expected_originals - covered)
        unknown = sorted(covered - expected_originals)
        detail = f"missing original IDs {missing[:1]}" if missing else f"unknown original IDs {unknown[:1]}"
        raise ValueError(f"{relation_name}: original-spec coverage is incomplete: {detail}")
    actual = []
    for row in rows:
        name = row.get("Column", "")
        if name and name not in {item[0] for item in actual}:
            actual.append((name, drift.canonical_type(row.get("Data Type", ""))))
    expected = [(item["name"], drift.canonical_type(item.get("data_type", "")))
                for item in node.get("columns", {}).values()]
    if actual != expected:
        raise ValueError(f"{relation_name}: agent-authored rows do not match the enforced dbt schema")
    issues = _quality_issues(rows, node, tests or {})
    if issues:
        raise ValueError(f"{relation_name}: {issues[0]}")
    return rows


def finalize(reviewed_manifest: Path, contract_manifest: Path, dbt_manifest: Path,
             authoring_manifest: Path, output_dir: Path, template: Path | None = None) -> dict:
    reviewed = json.loads(reviewed_manifest.read_text())
    contracts = _contract_units(contract_manifest)
    nodes = _dbt_nodes(dbt_manifest)
    tests = _dbt_tests(dbt_manifest)
    authoring = json.loads(authoring_manifest.read_text())
    if authoring.get("status") != "authored" or authoring.get("author") != "coding-agent":
        raise ValueError("authoring manifest must be completed by a coding agent")
    templates = _output_templates(template)
    missing_templates = [str(path) for path in templates.values() if not path.exists()]
    if missing_templates:
        raise FileNotFoundError(f"layer template not found: {missing_templates[0]}")
    if output_dir.exists() and any(output_dir.iterdir()):
        raise ValueError(f"output directory is not empty: {output_dir}")
    workbooks_dir = output_dir / "workbooks"
    originals_dir = output_dir / "originals"
    workbooks_dir.mkdir(parents=True, exist_ok=True)
    originals_dir.mkdir(parents=True, exist_ok=True)

    inputs = authoring.get("inputs", {})
    expected_hashes = {
        "reviewed_manifest_sha256": _sha256(reviewed_manifest),
        "contract_manifest_sha256": _sha256(contract_manifest),
        "dbt_manifest_sha256": _sha256(dbt_manifest),
        "templates_sha256": _template_hashes(templates),
        "contracts_sha256": _contract_hashes(contracts),
    }
    if any(inputs.get(name) != value for name, value in expected_hashes.items()):
        raise ValueError("agent authoring is stale for the supplied inputs or latest template")
    sources_by_relation, all_sources, parsed_sources = _source_context(reviewed)
    if inputs.get("originals_sha256") != {str(path): _sha256(path) for path in all_sources}:
        raise ValueError("agent authoring is stale for the original specifications")

    canonical_sources, duplicate_originals = _dedupe_sources(all_sources, parsed_sources)
    original_records = []
    for source in canonical_sources:
        target = originals_dir / source.name
        shutil.copy2(source, target)
        if _sha256(source) != _sha256(target):
            raise ValueError(f"original specification copy changed bytes: {source}")
        original_records.append({
            "source": str(source), "copy": str(target), "sha256": _sha256(source),
            "duplicate_sources": duplicate_originals.get(str(source), []),
        })

    jobs = []
    for reviewed_output in reviewed.get("outputs", []):
        relation = reviewed_output["relation"]
        relation_name = _relation_name(relation)
        unit = contracts.get(relation_name)
        if unit is None:
            raise ValueError(f"no final contract for {relation_name}")
        node_id = unit["node_id"]
        if node_id not in nodes:
            raise ValueError(f"no dbt model in manifest for {node_id}")
        unique_id, node = nodes[node_id]
        source_paths, duplicate_sources = _dedupe_sources(
            sources_by_relation.get(relation_name, []), parsed_sources)
        source_relations = [(path, item) for path in source_paths
                            for item in drift.document_relations(parsed_sources[path])]
        originals = _matching_originals(source_relations, relation_name)
        if not originals:
            raise ValueError(f"no original relation data for {relation_name}")
        authored = (authoring.get("relations") or {}).get(relation_name)
        if not isinstance(authored, dict):
            raise ValueError(f"no agent-authored specification for {relation_name}")
        rows = _authored_rows(authored, originals, node, relation_name, tests.get(unique_id, {}))
        for row in rows:
            row["Apply Fields"] = ["cleansed nullable (true/false)",
                                   "cleansed pii (true/false/ limited)"]
        contract = yaml.safe_load(Path(unit["contract"]).read_text())
        header_values = authored.get("header_values")
        header_rows = authored.get("header_rows")
        version_entry = authored.get("version_entry")
        if not isinstance(header_values, dict) or not _meaningful(
                header_values.get("Target Table Description")) or not _meaningful(
                    header_values.get("design comments")) or not _meaningful(
                        header_values.get("data asset")):
            raise ValueError(f"{relation_name}: agent-authored header is incomplete")
        description = str(header_values["Target Table Description"])
        if "final dbt implementation" in description.casefold():
            raise ValueError(f"{relation_name}: target description is generic implementation boilerplate")
        if header_values.get("source system name") == "Multiple sources" or any(
                header_values.get(name) in {"See Attributes", "Temporary Table"}
                for name in ("source {schema name}", "source table name")):
            raise ValueError(f"{relation_name}: source header contains a placeholder")
        if not isinstance(header_rows, list) or not header_rows or any(
                not _meaningful(row.get("source table name"))
                or row.get("source table name") == "See Attributes" for row in header_rows):
            raise ValueError(f"{relation_name}: source header rows are incomplete")
        expected_schema = relation.get("schema") or drift.TARGET_SCHEMA_REVIEW_PLACEHOLDER
        if any(row.get("cleansed database schema name") != expected_schema for row in header_rows):
            raise ValueError(f"{relation_name}: target schema review state is not explicit")
        if not relation.get("schema") and "does not declare a target schema" not in str(
                header_values.get("design comments", "")):
            raise ValueError(f"{relation_name}: missing target schema needs a review explanation")
        if not isinstance(version_entry, dict) or not _meaningful(version_entry.get("Description")):
            raise ValueError(f"{relation_name}: agent-authored version entry is incomplete")
        source_document = parsed_sources[source_paths[0]]
        original_relation = next((item for item in drift.document_relations(source_document)
                                  if _relation_name(drift.relation_identity(item)).casefold()
                                  == relation_name.casefold()), originals[0][1])
        source_layer, target_layer = _transition(source_document, original_relation)
        jobs.append({
            "reviewed_output": reviewed_output, "relation": relation, "relation_name": relation_name,
            "node_id": node_id, "node": node, "contract": contract, "rows": rows,
            "source_paths": source_paths, "duplicate_sources": duplicate_sources,
            "authored": authored, "header_values": header_values, "header_rows": header_rows,
            "version_entry": version_entry, "source_document": source_document,
            "original_relation": original_relation,
            "source_layer": source_layer, "target_layer": target_layer,
        })

    output_records = []
    document_audits = {}
    used_names = set()
    for job in jobs:
        relation, node, contract = job["relation"], job["node"], job["contract"]
        original = job["original_relation"]
        context = _header_context(job["source_paths"][0])
        _enrich_header_rows(job, context, 0)
        context["sources"] = job["header_rows"]
        context["description"] = job["header_values"]["Target Table Description"]
        context["version_entries"] = _original_version_entries(job["source_paths"])
        context["migration_version_entry"] = job["version_entry"]
        context["review_items"] = [job["header_values"].get("design comments", "")]
        relation_logic = _complete_relation_logic(_custom(contract, "x-relation-logic", []) or [])
        materialization = _custom(contract, "x-materialization", {}) or {}
        render_relation = drift.SpecTable(
            relation.get("catalog", ""), relation.get("schema", ""), relation["table"],
            job["header_values"].get("source system name", ""), "", [], original.layer,
            materialization.get("mode", original.materialization), warnings=list(original.warnings),
            data_asset=job["header_values"].get("data asset", original.data_asset),
            update_frequency=original.update_frequency,
            dependencies=_custom(contract, "x-dependencies", []) or [], relation_logic=relation_logic,
            external_sources=_custom(contract, "x-external-sources", []) or [],
            template_kind=original.template_kind,
        )
        for row in job["rows"]:
            row["Key Semantics"] = "target"
        stem = ".".join(part for part in (relation.get("schema", ""), relation["table"]) if part)
        filename = drift.unique_workbook_name(stem or relation["table"], job["relation_name"],
                                              job["source_paths"][0], used_names)
        output = workbooks_dir / filename
        template_path = templates[render_relation.template_kind]
        rendered = workbook.write_canonical_workbook(
            str(template_path), str(output), render_relation, job["rows"], context=context)
        document_audits[str(output)] = rendered["audit"]
        verification = _verify_workbook(output, relation, node)
        external = _custom(contract, "x-external-sources", []) or []
        output_records.append({
            "relation": relation, "node_id": job["node_id"], "spec": str(output),
            "header_sheet": "Header", "attributes_sheet": "Attributes",
            "source_layer": job["source_layer"],
            "target_layer": render_relation.template_kind.replace("_", " ").title(),
            "template_kind": render_relation.template_kind,
            "sha256": _sha256(output),
            "source_specs": [str(path) for path in job["source_paths"]],
            "duplicate_source_specs": job["duplicate_sources"],
            "final_columns": len(node.get("columns", {})),
            "removed_original_fields": len(job["authored"].get("original_dispositions", [])),
            "dependencies": _custom(contract, "x-dependencies", []) or [],
            "external_sources": external,
            "materialization": materialization,
            "relation_logic": relation_logic,
            "target_schema_status": "resolved" if relation.get("schema") else "needs_review",
            "document_audit": rendered["audit"],
            "metadata_review_count": rendered.get("metadata_review_count", 0),
            "verification": verification,
        })

    schema_reviews = sum(item["target_schema_status"] == "needs_review" for item in output_records)
    metadata_reviews = sum(item.get("metadata_review_count", 0) for item in output_records)
    result = {
        "schema_version": 1,
        "status": "review_required" if schema_reviews or metadata_reviews else "complete",
        "templates": {kind: {"path": str(path), "sha256": _sha256(path)}
                      for kind, path in templates.items()},
        "input": {"reviewed_manifest": str(reviewed_manifest),
                  "contract_manifest": str(contract_manifest), "dbt_manifest": str(dbt_manifest),
                  "authoring_manifest": str(authoring_manifest)},
        "originals": original_records,
        "outputs": output_records,
        "summary": {"physical_input_workbooks": len(all_sources),
                    "original_workbooks": len(original_records), "final_workbooks": len(output_records),
                    "final_relations": len(output_records),
                    "schema_reviews_required": schema_reviews,
                    "metadata_reviews_required": metadata_reviews,
                    "audited_workbooks": sum(item["status"] == "passed"
                                               for item in document_audits.values()),
                    "verified": sum(item["verification"]["status"] == "matched"
                                    for item in output_records)},
    }
    manifest = output_dir / "final-specs.outputs.json"
    manifest.write_text(json.dumps(result, indent=2) + "\n")
    (output_dir / "README.md").write_text(
        "# Final code-matching Excel specifications\n\n"
        "`workbooks/` contains the latest-template specifications reviewed by the coding assistant "
        "and verified against the enforced dbt schema.\n\n"
        "`originals/` contains one byte-identical source workbook per semantic document. Duplicate "
        "source filenames, hashes, relation logic, and field dispositions are recorded in "
        "`final-specs.outputs.json` and the authoring manifest, outside Excel.\n\n"
        "`TBD_NEEDS_REVIEW` in a target schema cell means the implementation does not declare a "
        "Unity Catalog schema. It is a review marker, not a deployable schema name.\n")
    return {**result, "manifest": str(manifest)}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare", help="write the coding-agent authoring packet")
    render = commands.add_parser("render", help="render a completed coding-agent manifest")
    for command in (prepare, render):
        command.add_argument("reviewed_manifest", type=Path)
        command.add_argument("contract_manifest", type=Path)
        command.add_argument("dbt_manifest", type=Path)
        command.add_argument("--template", type=Path)
    prepare.add_argument("authoring_packet", type=Path)
    render.add_argument("authoring_manifest", type=Path)
    render.add_argument("output_dir", type=Path)
    args = parser.parse_args(argv)
    try:
        common = (args.reviewed_manifest.resolve(), args.contract_manifest.resolve(),
                  args.dbt_manifest.resolve())
        template = args.template.resolve() if args.template else None
        if args.command == "prepare":
            result = prepare_authoring(*common, args.authoring_packet.resolve(), template)
            print(json.dumps({"status": result["status"], "relations": len(result["relations"]),
                              "packet": str(args.authoring_packet.resolve())}, indent=2))
            return 0
        result = finalize(*common, args.authoring_manifest.resolve(), args.output_dir.resolve(), template)
    except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError, yaml.YAMLError) as error:
        parser.error(str(error))
    print(json.dumps({"status": result["status"], **result["summary"],
                      "manifest": result["manifest"]}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
