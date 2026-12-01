"""Spec-to-code drift detector for Kingfisher STTM (.ods) bronze specs."""
from __future__ import annotations

import ast
import copy
import datetime
import hashlib
import json
import logging
import math
import os
import re
import shutil
import sys
import warnings
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Optional

from campaign_workbook import (is_campaign_workbook, is_layer_workbook, layer_metadata_review_count,
                               layer_workbook_kind,
                               read_layer_workbook,
                               write_campaign_workbook, write_canonical_workbook,
                               transition_sheet_names)

_TYPE_CANON = {
    "bigint": "bigint", "longtype": "bigint", "long": "bigint",
    "string": "string", "stringtype": "string", "varchar": "string", "char": "string",
    "integer": "integer", "integertype": "integer", "int": "integer",
    "timestamp": "timestamp", "timestamptype": "timestamp",
    "boolean": "boolean", "booleantype": "boolean", "bool": "boolean",
    "double": "double", "doubletype": "double", "float": "double", "floattype": "double",
    "date": "date", "datetype": "date",
    "decimal": "decimal", "decimaltype": "decimal", "numeric": "decimal",
    "map": "map", "maptype": "map",              # spec "Map" == code "MapType"
    "array": "array", "arraytype": "array",
    "struct": "struct", "structtype": "struct",
}


def canonical_type(t: str) -> str:
    """Collapse SQL-ish and Spark type names to one canonical token."""
    key = (t or "").strip().lower()
    return _TYPE_CANON.get(key, key)


# Framework/partition columns the pipeline always adds (Braze load-batch stamping). Matched and
# transform-checked when a spec lists them, but never flagged EXTRA when a spec omits them.
TECHNICAL_COLS = {"slot", "submission"}
TARGET_SCHEMA_REVIEW_PLACEHOLDER = "TBD_NEEDS_REVIEW"


@dataclass(frozen=True)
class CellProvenance:
    sheet: str
    row: int
    column: str


@dataclass
class SourceContribution:
    relation: str = ""
    source_field: str = ""
    transform: str = ""
    filter: str = ""
    provenance: list[CellProvenance] = field(default_factory=list)


@dataclass
class SpecColumn:
    source_field: str
    source_type: str
    bronze_field: str
    bronze_type: str
    nullable: Optional[bool]
    cdc_role: str
    pii: str
    transform_text: str
    is_meta: bool
    contributors: list[SourceContribution] = field(default_factory=list)
    provenance: list[CellProvenance] = field(default_factory=list)
    dq_rule: str = ""
    metadata: dict[str, str] = field(default_factory=dict)


@dataclass
class SpecTable:
    catalog: str
    schema: str
    table: str
    source_system: str
    action_filter: str
    columns: list = field(default_factory=list)  # list[SpecColumn]
    layer: str = ""                              # "" (bronze) / "Presented" / "View" / "Derived"
    materialization: str = ""
    warnings: list[str] = field(default_factory=list)
    provenance: list[CellProvenance] = field(default_factory=list)
    data_asset: str = ""
    update_frequency: str = ""
    dependencies: list[str] = field(default_factory=list)
    relation_logic: list[dict] = field(default_factory=list)
    external_sources: list[str] = field(default_factory=list)
    template_kind: str = ""


@dataclass
class CodeColumn:
    source_field: str
    bronze_field: str
    bronze_type: str
    transform_expr: str
    contributors: list[SourceContribution] = field(default_factory=list)


@dataclass
class CodeTable:
    name: str
    target_location: list          # list[str]
    action_filter: str
    columns: list = field(default_factory=list)  # list[CodeColumn]
    source_module_paths: list = field(default_factory=list)
    source_tables: list = field(default_factory=list)   # list[str], target dims only
    joins: list = field(default_factory=list)           # list[CodeJoin], target dims only
    transform_classes: list = field(default_factory=list)  # list[str], transformation class names from the yml
    schema_conflicts: list = field(default_factory=list)   # list[(column, produced, declared, where)]
    modules_by_name: list = field(default_factory=list)    # list[(module, path)] resolved by file name only
    missing_modules: list = field(default_factory=list)    # list[str], transform modules not found under --repo
    outputs: list = field(default_factory=list)            # list[CodeTable], one per dataframe a multi-output yml writes
    output_key: str = ""                                   # the yml `targets:` key this table is, for one output


@dataclass
class Drift:
    kind: str
    column: str
    spec_value: str
    code_value: str
    severity: str
    note: str = ""


@dataclass
class SpecJoin:
    source_table: str
    join_type: str
    join_condition: str
    where_clause: str
    banner_flags: dict = field(default_factory=dict)   # {banner column name -> True/False}; {} for bronze .ods
    source_schema: str = ""
    source_transform: str = ""
    temporary_name: str = ""
    provenance: list[CellProvenance] = field(default_factory=list)


@dataclass
class CodeJoin:
    join_type: str
    condition: str
    aliases: list


@dataclass
class DimensionSpec:
    layers: list                                        # list[SpecTable]
    joins: list = field(default_factory=list)           # list[SpecJoin]
    integrated: list = field(default_factory=list)      # list[SpecColumn]
    kind: str = ""
    source_path: str = ""


@dataclass
class Proposal:
    """One row of the proposed spec: what the spec SHOULD say for this column to match the code."""
    column: str                    # proposed column name (the code's name)
    proposed_type: str             # proposed data type (the code's type)
    change: str                    # KEEP | ADD | REMOVE | RECASE | RETYPE | RECASE+RETYPE
    current: str                   # how the current spec differs (human-readable)
    transform: str = ""            # the code's PySpark expression (verbatim), when captured
    spec_name: str = ""            # the column's current name in the spec ("" for ADD)
    spec_type: str = ""            # the column's current type in the spec ("" for ADD)
    source_field: str = ""          # the code-observed input field, when captured


@dataclass
class ReviewItem:
    """One triage unit for the review page: a drift finding plus, when it has a mechanical
    column fix, the attached Proposal to apply on accept."""
    id: str
    kind: str
    severity: str
    confidence: str                # deterministic | llm-different | llm-unsure
    pipelines: str
    layer: str
    column: str
    spec_value: str
    code_value: str
    reason: str
    fix: Optional[Proposal] = None
    source_spec: str = ""
    relation: str = ""


# --- spec parsing (.ods Header + Attributes) ---

def _norm(v) -> str:
    if v is None:
        return ""
    if isinstance(v, float) and math.isnan(v):
        return ""
    s = str(v).strip()
    return "" if s in ("nan", "None", "--") else s


def _parse_bool(v):
    s = _norm(v).lower()
    if s in ("true", "1"):
        return True
    if s in ("false", "0"):
        return False
    return None


def _header_row_index(df, marker: str) -> int:
    m = marker.lower()
    for i in range(len(df)):
        for j in range(df.shape[1]):
            if m in _norm(df.iat[i, j]).replace("\n", " ").lower():
                return i
    raise ValueError(f"header marker {marker!r} not found")


def _label_map(df, hdr_i: int, flatten: bool = False) -> dict:
    m = {}
    for j in range(df.shape[1]):
        raw = _norm(df.iat[hdr_i, j])
        lbl = " ".join(raw.replace("\n", " ").split()) if flatten else raw
        if not lbl:
            continue
        if flatten and lbl in m:
            continue  # keep first: Source-block label wins over the Cleansed-block twin
        m[lbl] = j
    return m


def _col_for(label_map: dict, *substrings):
    for lbl, j in label_map.items():
        low = lbl.lower()
        if all(s.lower() in low for s in substrings):
            return j
    return None


def _read_mapping_sheets(xlsx_path: str, sheet_names: list[str]) -> dict:
    """Read worksheets positionally and record each sheet's row-spanning merged ranges.

    Pandas keeps only a merged range's top-left value, so a target cell merged across several branch
    rows reads as blank below its first row. The ranges travel in `DataFrame.attrs` so the parsers
    that model repeated targets as contributors can restore them below their own header row."""
    import pandas as pd
    from openpyxl import load_workbook
    sheets = pd.read_excel(xlsx_path, sheet_name=sheet_names, engine="openpyxl", header=None)
    with warnings.catch_warnings():   # pandas has already reported unsupported extensions once
        warnings.filterwarnings("ignore", message="Data Validation extension is not supported")
        workbook = load_workbook(xlsx_path)
    try:
        for name, frame in sheets.items():
            frame.attrs["row_merges"] = [
                (merged.min_row - 1, merged.max_row - 1, merged.min_col - 1, merged.max_col - 1)
                for merged in workbook[name].merged_cells.ranges if merged.max_row > merged.min_row]
    finally:
        workbook.close()
    return sheets


def _fill_row_merges(df, hdr_i: int):
    """Repeat each row-spanning merged value on every row it covers below the header.

    Header merges are left alone: copying a two-row label down would read as a data row."""
    merges = [merge for merge in df.attrs.get("row_merges", ()) if merge[0] > hdr_i]
    if not merges:
        return df
    filled = df.astype(object)
    for first_row, last_row, first_col, last_col in merges:
        if first_row >= len(filled):   # pandas drops trailing blank rows; a merge there holds nothing
            continue
        for column in range(first_col, min(last_col, filled.shape[1] - 1) + 1):
            value = filled.iat[first_row, column]
            for row in range(first_row + 1, min(last_row, len(filled) - 1) + 1):
                filled.iat[row, column] = value
    return filled


def _is_blank_contribution(contribution: SourceContribution) -> bool:
    return not (contribution.relation or contribution.source_field or contribution.transform)


def _row_metadata(df, row: int, columns: dict[str, int | None]) -> dict[str, str]:
    return {name: value for name, column in columns.items() if column is not None
            and (value := _norm(df.iat[row, column]))}


def _build_spec_columns(df, hdr_i, idx):
    """Build SpecColumns from an attributes sheet given {role: col_index}. Shared by the .ods bronze
    and Cleansed-Mapping parsers: same SpecColumn shape, different header vocabulary. Roles: srcname,
    srctype, bname (target/bronze field), btype, bnull, cdc, bpii, btx."""
    def cell(i, j):
        return _norm(df.iat[i, j]) if j is not None else ""

    bnull = idx.get("bnull")
    out = []
    for i in range(hdr_i + 1, len(df)):
        bname = cell(i, idx.get("bname"))
        if not bname:
            continue
        out.append(SpecColumn(
            source_field=cell(i, idx.get("srcname")),
            source_type=canonical_type(cell(i, idx.get("srctype"))),
            bronze_field=bname,
            bronze_type=canonical_type(cell(i, idx.get("btype"))),
            nullable=_parse_bool(df.iat[i, bnull]) if bnull is not None else None,
            cdc_role=cell(i, idx.get("cdc")),
            pii=cell(i, idx.get("bpii")),
            transform_text=cell(i, idx.get("btx")),
            is_meta=bname.startswith("Meta_"),
            dq_rule=cell(i, idx.get("bdq")),
            metadata={name: cell(i, column) for name, column in idx.get("metadata", {}).items()
                      if column is not None and cell(i, column)},
        ))
    return out


def _attributes_to_columns(df):
    hdr_i = _header_row_index(df, "Bronze Field Name")
    lm = _label_map(df, hdr_i)
    return _build_spec_columns(df, hdr_i, {
        "srcname": _col_for(lm, "source field name"),
        "srctype": _col_for(lm, "source data type"),
        "bname": _col_for(lm, "bronze field name"),
        "btype": _col_for(lm, "bronze data type"),
        "bnull": _col_for(lm, "bronzenullable"),
        "cdc": _col_for(lm, "change data capture"),
        "bpii": _col_for(lm, "bronze pii"),
        "btx": _col_for(lm, "bronzetransformation"),
        "metadata": {
            "Field Description": _col_for(lm, "field description"),
            "Example Values": _col_for(lm, "example values"),
            "Source Length": _col_for(lm, "source length"),
            "Source Precision": _col_for(lm, "source precision"),
            "Source Nullable": _col_for(lm, "source nullable"),
            "Source PII": _col_for(lm, "source pii"),
            "Version": _col_for(lm, "version"),
            "Cleansed Length": _col_for(lm, "bronze length"),
            "Cleansed Precision": _col_for(lm, "bronze precision"),
            "Default Value": _col_for(lm, "default value"),
            "Comments": _col_for(lm, "comments"),
        },
    })


def _value_below(df, label_substring: str) -> str:
    lab = label_substring.lower()
    for i in range(len(df) - 1):
        for j in range(df.shape[1]):
            if lab in _norm(df.iat[i, j]).lower():
                return _norm(df.iat[i + 1, j])
    return ""


def _header_to_meta(df) -> dict:
    return {
        "catalog": _value_below(df, "Bronze Database Catalog Name"),
        "schema": _value_below(df, "Bronze Database Schema Name"),
        "table": _value_below(df, "Bronze Table Name"),
        "source_system": _value_below(df, "Source System Name"),
        "action_filter": _value_below(df, "Source Query definition"),
    }


def parse_ods_spec(ods_path: str) -> SpecTable:
    import pandas as pd
    sheets = pd.read_excel(ods_path, sheet_name=["Header", "Attributes"],
                           engine="odf", header=None)
    meta = _header_to_meta(sheets["Header"])
    cols = _attributes_to_columns(sheets["Attributes"])
    for column in cols:
        column.metadata["Key Semantics"] = "cdc"
    return SpecTable(catalog=meta["catalog"], schema=meta["schema"], table=meta["table"],
                     source_system=meta["source_system"], action_filter=meta["action_filter"],
                     columns=cols, template_kind="bronze")


def parse_cleansed_mapping(xlsx_path: str) -> SpecTable:
    """'Nucleus Cleansed Mapping - <System>.<schema>.<Table>.xlsx': a source->cleansed (bronze) STTM
    in xlsx. Same SpecTable contract as the .ods bronze path, different sheet/column vocabulary:
    sheets 'Source to Cleansed - Header'/'- Attributes', headers not on row 0, multi-line labels, and
    'Cleansed Field/Data Type' / 'Source Key (PK or FK)' in place of the .ods 'Bronze *' / 'Change Data
    Capture'. Schema/table come from the filename (the Header sheet leaves them blank on most files)."""
    return parse_transition_mapping(xlsx_path, "Source", "Cleansed")


def parse_transition_mapping(xlsx_path: str, source_layer: str, target_layer: str,
                             header_sheet: str | None = None,
                             attributes_sheet: str | None = None) -> SpecTable:
    """Parse one canonical Header/Attributes transition from a possibly multi-stage workbook."""
    default_header, default_attributes = transition_sheet_names(source_layer, target_layer)
    header_sheet = header_sheet or default_header
    attributes_sheet = attributes_sheet or default_attributes
    sheets = _read_mapping_sheets(xlsx_path, [header_sheet, attributes_sheet])
    hdr = sheets[header_sheet]
    attr = sheets[attributes_sheet]

    base = os.path.basename(xlsx_path)
    base = base[:-5] if base.lower().endswith(".xlsx") else base
    tail = base.split(" - ", 1)[1] if " - " in base else base
    tail = re.sub(r" \(\d+\)$", "", tail)
    parts = [p.strip() for p in tail.split(".") if p.strip()]
    filename_table = parts[-1] if parts else tail
    filename_schema = parts[-2] if len(parts) >= 3 else ""
    schema, table = filename_schema, filename_table
    warnings = []

    catalog = source_system = data_asset = ""
    template_kind = "lite_gold"
    try:  # Header sheet fills source system even where schema/table are blank
        hi = _header_row_index(hdr, f"{source_layer} System Name")
        hlm = _label_map(hdr, hi, flatten=True)
        source_system = _first_below(hdr, hi, _col_for(hlm, source_layer, "system name"))
        data_asset = _first_below(hdr, hi, _col_for(hlm, "data asset"))
        declared_catalog = _first_below(hdr, hi, _col_for(hlm, target_layer, "database catalog"))
        declared_schema = _first_below(hdr, hi, _col_for(hlm, target_layer, "database schema"))
        if declared_schema.casefold() == TARGET_SCHEMA_REVIEW_PLACEHOLDER.casefold():
            declared_schema = ""
        declared_table = _first_below(hdr, hi, _col_for(hlm, target_layer, "table name"))
        lite = _parse_bool(_first_below(hdr, hi, _col_for(hlm, "lite table")))
        non_lite = lite is False
        template_kind = "bronze" if non_lite else "lite_gold"
        catalog = declared_catalog
        schema = declared_schema if non_lite else declared_schema or filename_schema
        table = declared_table or filename_table
        if non_lite and not schema:
            warnings.append(
                f"HUMAN REVIEW REQUIRED: missing target schema for {target_layer} relation {table}")
        if " - " in base and (filename_schema, filename_table) != (schema, table):
            warnings.append(_identity_mismatch_warning(("", filename_schema, filename_table),
                                                       ("", schema, table)))
    except ValueError:
        pass

    ai = _header_row_index(attr, f"{target_layer} Field Name")
    attr = _fill_row_merges(attr, ai)
    alm = _label_map(attr, ai, flatten=True)
    cols = _build_spec_columns(attr, ai, {
        "srcname": _col_for(alm, source_layer, "field name"),
        "srctype": _col_for(alm, source_layer, "data type"),
        "bname": _col_for(alm, target_layer, "field name"),
        "btype": _col_for(alm, target_layer, "data type"),
        "bnull": _col_for(alm, target_layer, "nullable"),
        "cdc": _col_for(alm, source_layer, "key"),
        "bpii": _col_for(alm, target_layer, "pii"),
        "btx": _col_for(alm, "transformation logic"),
        "bdq": _col_for(alm, "dq", "validation"),
        "metadata": {
            "Field Description": _col_for(alm, "field description"),
            "Source Field Description": _col_for(alm, "field description"),
            "Example Values": _col_for(alm, "example values"),
            "Source Length": _col_for(alm, source_layer, "length"),
            "Source Precision": _col_for(alm, source_layer, "precision"),
            "Source Nullable": _col_for(alm, source_layer, "nullable"),
            "Source PII": _col_for(alm, source_layer, "pii"),
            "Version": _col_for(alm, "version"),
            "Cleansed Length": _col_for(alm, target_layer, "length"),
            "Cleansed Precision": _col_for(alm, target_layer, "precision"),
            "Default Value": _col_for(alm, "default value"),
            "Comments": _col_for(alm, "comments"),
        },
    })
    for column in cols:
        column.metadata["Key Semantics"] = "source"
    relation_col = _col_for(alm, source_layer, "file", "table")
    source_relations = [_norm(attr.iat[i, relation_col]) if relation_col is not None else ""
                        for i in range(ai + 1, len(attr))
                        if _norm(attr.iat[i, _col_for(alm, target_layer, "field name")])]
    merged = {}
    for column, source_relation in zip(cols, source_relations):
        contribution = SourceContribution(source_relation, column.source_field, column.transform_text)
        existing = merged.get(column.bronze_field.casefold())
        if existing is None:
            column.contributors.append(contribution)
            merged[column.bronze_field.casefold()] = column
        elif not _is_blank_contribution(contribution):
            existing.contributors.append(contribution)
    # ponytail: action_filter="" - cleansed specs carry no single source WHERE, and FILTER_MISMATCH
    # needs both sides, so it stays dormant. Add extraction when a filtered source appears.
    return SpecTable(catalog=catalog, schema=schema, table=table,
                     source_system=source_system, action_filter="", columns=list(merged.values()),
                     layer=target_layer, warnings=warnings,
                     data_asset=data_asset, template_kind=template_kind)


def _canonical_transition_sheets(names: list[str]) -> list[tuple[str, str, str, str]]:
    pairs = []
    for index, name in enumerate(names):
        if not name.endswith(" - Header"):
            continue
        prefix = name[:-len(" - Header")]
        attributes = f"{prefix} - Attributes"
        if attributes not in names and prefix == "Source to Cleansed" and prefix in names:
            attributes = prefix
        elif attributes not in names:
            continue
        if prefix == "Source to Cleansed":
            source_layer, target_layer = "Source", "Cleansed"
        elif "-" in prefix:
            source_layer, target_layer = prefix.split("-", 1)
        elif " to " in prefix:
            source_layer, target_layer = prefix.split(" to ", 1)
        else:
            continue
        pairs.append((index, source_layer.strip(), target_layer.strip(), name, attributes))
    return [(source, target, header, attributes)
            for _, source, target, header, attributes in sorted(pairs)]


def workbook_sheet_names(path: str) -> set[str]:
    import pandas as pd
    return set(pd.ExcelFile(path, engine="openpyxl").sheet_names)


def parse_layer_mapping(path: str) -> DimensionSpec:
    """Parse a workbook produced from the supplied Bronze/Silver/Gold template family."""
    payload = read_layer_workbook(path)
    kind = payload["kind"]
    by_name = {}
    for item in payload["mappings"]:
        name = item["target_field"]
        key_semantics, key = next(((meaning, item[field]) for meaning, field in (
            ("cdc", "cdc"), ("target", "target_key"), ("source", "source_key"))
            if item[field] not in {"", "--"}),
            ("target", ""))
        contribution = SourceContribution(item["source_relation"], item["source_field"], item["transform"])
        existing = by_name.get(name.casefold())
        if existing is not None:
            existing.contributors.append(contribution)
            continue
        column = SpecColumn(
            item["source_field"], canonical_type(item["source_type"]), name,
            canonical_type(item["target_type"]), _parse_bool(item["target_nullable"]),
            key, item["target_pii"], item["transform"], name.startswith("Meta_"),
            [contribution], dq_rule=item["dq"],
            metadata={**{key: value for key, value in item["metadata"].items() if value},
                      **({"Source Field Description": item["source_description"]}
                         if item.get("source_description") else {}),
                      "Key Semantics": key_semantics})
        by_name[name.casefold()] = column
    catalog = "" if payload["catalog"].casefold() == TARGET_SCHEMA_REVIEW_PLACEHOLDER.casefold() else payload["catalog"]
    schema = "" if payload["schema"].casefold() == TARGET_SCHEMA_REVIEW_PLACEHOLDER.casefold() else payload["schema"]
    relation = SpecTable(catalog, schema, payload["table"],
                         payload["source_system"], "", list(by_name.values()), payload["target"].title(),
                         payload["materialization"], data_asset=payload["data_asset"],
                         update_frequency=payload["update_frequency"], template_kind=kind)
    document_kind = {"bronze": "bronze", "silver": "derived", "gold": "presented",
                     "lite_gold": "cleansed"}[kind]
    return DimensionSpec([relation], kind=document_kind, source_path=str(path))


def relation_identity(table: SpecTable) -> tuple[str, str, str]:
    return table.catalog, table.schema, table.table


def _identity_mismatch_warning(filename: tuple[str, str, str], declared: tuple[str, str, str]) -> str:
    return "HUMAN REVIEW REQUIRED: filename target " + ".".join(filename) + \
           " conflicts with declared target " + ".".join(declared)


def document_relations(spec: SpecTable | DimensionSpec) -> list[SpecTable]:
    return [spec] if isinstance(spec, SpecTable) else spec.layers


def parse_mapping_document(path: str) -> DimensionSpec:
    """Parse any mapping workbook into the graph shared by drift workflows."""
    path = str(path)
    if not path.lower().endswith(".xlsx"):
        return DimensionSpec([parse_ods_spec(path)], kind="bronze", source_path=path)
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message=r"Data Validation extension is not supported and will be removed\Z",
            category=UserWarning,
        )
        ordered_names = list(__import__("pandas").ExcelFile(path, engine="openpyxl").sheet_names)
        names = set(ordered_names)
        if {"Header", "Attributes"} <= names and is_layer_workbook(path):
            return parse_layer_mapping(path)
        transitions = _canonical_transition_sheets(ordered_names)
        if transitions:
            layers = [parse_transition_mapping(path, source, target, header, attributes)
                      for source, target, header, attributes in transitions]
            kind = "cleansed" if len(layers) == 1 and layers[0].layer == "Cleansed" else "canonical"
            return DimensionSpec(layers, kind=kind, source_path=path)
        if {"Base Object to Table Mapping", "Derived View"} <= names:
            return parse_derived_mapping(path)
        if {"Base Object to Table Mapping", "Presented"} <= names:
            spec = parse_presented_mapping(path)
            spec.kind, spec.source_path = "presented", path
            return spec
        if {"Header", "Attributes"} <= names:
            return DimensionSpec([parse_ods_spec(path)], kind="bronze", source_path=path)
    raise ValueError(f"unrecognised mapping document sheets: {sorted(names)}")


def parse_spec(path: str):
    """Historic parser contract: bronze documents return SpecTable, others DimensionSpec."""
    document = parse_mapping_document(path)
    return document.layers[0] if document.kind in {"bronze", "cleansed"} or (
        len(document.layers) == 1 and is_layer_workbook(path)) else document


def default_mapping_template() -> str:
    """Find the bundled template beside repo scripts or beside installed skill scripts."""
    script_dir = Path(__file__).resolve().parent
    candidates = (script_dir / "resources" / "current_campaign_template.xlsx",
                  script_dir.parent / "resources" / "current_campaign_template.xlsx")
    template = next((path for path in candidates if path.exists()), None)
    if template is None:
        raise FileNotFoundError("current_campaign_template.xlsx is missing from the installed skill")
    return str(template)


def default_layer_template(kind: str) -> str:
    """Find one bundled template from the supplied Nucleus layer-template family."""
    filename = {
        "bronze": "bronze_template.xlsx",
        "silver": "silver_template.xlsx",
        "gold": "gold_template.xlsx",
        "lite_gold": "lite_gold_template.xlsx",
    }.get(kind)
    if filename is None:
        raise ValueError(f"unknown mapping template kind: {kind}")
    script_dir = Path(__file__).resolve().parent
    candidates = (script_dir / "resources" / filename, script_dir.parent / "resources" / filename)
    template = next((path for path in candidates if path.exists()), None)
    if template is None:
        raise FileNotFoundError(f"{filename} is missing from the installed skill")
    return str(template)


@lru_cache(maxsize=1)
def _reference_lookups() -> dict:
    """Load the supplied mapping reference workbook for deterministic enrichment."""
    from openpyxl import load_workbook

    path = Path(default_layer_template("bronze")).with_name("nucleus_mapping_reference_data.xlsx")
    book = load_workbook(path, read_only=True, data_only=True)
    systems, assets = {}, {}
    lov = book["LoV"]
    header_values = next(lov.iter_rows(min_row=1, max_row=1, values_only=True))
    headers = {str(value or "").strip(): index for index, value in enumerate(header_values) if value}
    for row in lov.iter_rows(min_row=2, values_only=True):
        name = _norm(row[headers["Source System Name"]])
        if name:
            systems[name.casefold()] = {
                "name": name,
                "code": _norm(row[headers["Source System iServer Code"]]),
                "description": _norm(row[headers["Source System Description"]]),
            }
    dsa = book["DSA & DA"]
    for row in dsa.iter_rows(min_row=2, values_only=True):
        name = _norm(row[0])
        if name:
            assets[name.casefold()] = {
                "name": name, "description": _norm(row[1]), "schema": _norm(row[2]),
            }
    book.close()
    return {"systems": systems, "assets": assets}


def _render_context(source_spec: str, relations: list[SpecTable]) -> dict:
    """Collect source metadata used to fully populate the selected layer workbook."""
    context = {"sources": [], "targets": [], "banner_labels": [], "description": "",
               "version_entries": [], "review_items": []}
    if not str(source_spec).lower().endswith(".xlsx"):
        return context
    try:
        import finalize_code_specs as final
        source = Path(source_spec)
        context.update(final._header_context(source))
        context["version_entries"] = final._original_version_entries([source])
    except Exception as error:
        context["review_items"].append(f"metadata extraction failed: {error}")
        return context
    reference = _reference_lookups()
    for source in context["sources"]:
        system = str(source.get("source system name", "")).casefold()
        match = reference["systems"].get(system)
        if match and not source.get("source system iserver code"):
            source["source system iserver code"] = match["code"]
        if match:
            source["source system description"] = match["description"]
    if not context.get("description"):
        assets = [reference["assets"].get(str(relation.data_asset).casefold()) for relation in relations
                  if relation.data_asset]
        descriptions = [item["description"] for item in assets if item and item["description"]]
        if descriptions:
            context["description"] = descriptions[0]
    refresh = re.search(r"(?im)^\s*refresh\s*:\s*(.+)$", context.get("description", ""))
    load = re.search(r"(?im)^\s*load type\s*:\s*(.+)$", context.get("description", ""))
    context["description_refresh"] = refresh.group(1).strip() if refresh else ""
    context["description_load_type"] = load.group(1).strip() if load else ""
    return context


def _template_for_relation(relation: SpecTable, explicit_template: str | None = None) -> str:
    if explicit_template and is_layer_workbook(explicit_template) and (
        layer_workbook_kind(explicit_template) != (relation.template_kind or "lite_gold")
    ):
        raise ValueError(
            "--campaign-template layer kind does not match the relation template_kind"
        )
    return explicit_template or default_layer_template(relation.template_kind or "lite_gold")


def _mapping_rows_for_relation(relation: SpecTable) -> list[dict]:
    """Turn one declared relation into canonical-workbook rows without changing its identity."""
    rows = []
    for column in relation.columns:
        contributors = column.contributors or [SourceContribution("", column.source_field,
                                                                   column.transform_text)]
        for contributor in contributors:
            rows.append({
                "Source File/Table Name": contributor.relation,
                "Source Field": contributor.source_field,
                "Source Data Type": column.source_type,
                "Source Field Description": column.metadata.get(
                    "Source Field Description", column.metadata.get("Field Description", "")),
                "Column": column.bronze_field,
                "Data Type": column.bronze_type,
                "Nullable": _nullable_str(column.nullable),
                "Key": column.cdc_role,
                "Key Semantics": column.metadata.get("Key Semantics", "target"),
                "PII": column.pii,
                "Transformation Logic": contributor.transform or column.transform_text,
                "DQ Validation Rule(s)": column.dq_rule,
                "FK Relation": column.metadata.get("FK Relation", ""),
                "FK Table": column.metadata.get("FK Table", ""),
                "FK Key": column.metadata.get("FK Key", ""),
                "Column Level UC Tags": column.metadata.get("Column Level UC Tags", ""),
                "Advanced Business Rules": column.metadata.get("Advanced Business Rules", ""),
                "Review Note": "\n".join(relation.warnings) if not rows else "",
                **column.metadata,
            })
    return rows


def _relation_dependencies(relation: SpecTable) -> list[str]:
    return list(relation.dependencies)


def _document_filename(relation: SpecTable, used: set[str]) -> str:
    stem = ".".join(_filename_component(part) for part in (relation.schema, relation.table) if part)
    stem = stem or "unknown"
    filename = stem + ".xlsx"
    if filename.casefold() in used:
        fingerprint = hashlib.sha256("\0".join(relation_identity(relation)).encode()).hexdigest()[:12]
        filename = f"{stem}-{fingerprint}.xlsx"
    used.add(filename.casefold())
    return filename


def _sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _derivation_changes(declared: SpecTable, derived: SpecTable) -> dict:
    """What the code-derived relation changes beyond the spec, so no correction is silent."""
    spec = {column.bronze_field.casefold(): column for column in declared.columns}
    code = {column.bronze_field.casefold(): column for column in derived.columns}
    shared = [key for key in code if key in spec]
    return {
        "added": [code[key].bronze_field for key in code if key not in spec],
        "removed": [spec[key].bronze_field for key in spec if key not in code],
        "retyped": [code[key].bronze_field for key in shared
                    if _norm(spec[key].bronze_type).casefold() != _norm(code[key].bronze_type).casefold()],
        "branches_changed": [code[key].bronze_field for key in shared
                             if len(spec[key].contributors) != len(code[key].contributors)],
    }


def _code_derived_output(declared: SpecTable, derived: dict, spec_dir: str, used: set[str]) -> dict:
    """Place one code-derived workbook and its authoring plan among the corrected specifications."""
    relation, record, base = derived["relation"], derived["record"], derived["base"]
    target = os.path.join(spec_dir, _document_filename(relation, used))
    shutil.copyfile(os.path.join(base, record["spec"]), target)
    output = {
        "spec": target,
        "relation": dict(record["relation"]),
        "mapped_relation": record["mapped_relation"],
        "mapping_rows": len(_mapping_rows_for_relation(relation)),
        "review_count": 0,
        "metadata_review_count": record["metadata_review_count"],
        "audit": record["audit"],
        "warnings": list(relation.warnings),
        "provenance": [{"sheet": item.sheet, "row": item.row, "column": item.column}
                       for item in relation.provenance],
        "template_kind": record["template_kind"],
        "target_layer": record["target_layer"],
        "materialization": relation.materialization or declared.materialization or "view",
        "data_asset": declared.data_asset,
        "update_frequency": declared.update_frequency,
        "dependencies": record["dependencies"],
        "external_sources": record["external_sources"],
        "relation_logic": record["relation_logic"],
        "correction_source": "code",
        "code_derivation_changes": _derivation_changes(declared, relation),
        "implementation_files": record["implementation_files"],
        "code_fidelity": record["code_fidelity"],
    }
    # A served view's plan is the view's own SQL. A pipeline's plan covers only its source read:
    # keys, hashes and deduplication live in the transform module, which the plan does not carry,
    # so a pipeline relation is authored from its corrected specification instead. Its residue is
    # not forwarded either, because contract-to-dbt blocks a relation that carries one.
    plan = record.get("authoring_plan") if record["selected_implementation"]["kind"] == "sql" else None
    output["authoring"] = "plan" if plan is not None else "agent"
    if plan is not None:
        plans = os.path.join(spec_dir, "plans")
        os.makedirs(plans, exist_ok=True)
        plan_path = os.path.join(plans, os.path.basename(plan["path"]))
        shutil.copyfile(os.path.join(base, plan["path"]), plan_path)
        output["authoring_plan"] = {**plan, "path": plan_path, "sha256": _sha256(plan_path)}
    return output


def _write_mapping_manifest(source_spec: str, document: DimensionSpec, relations: list[SpecTable],
                            template: str | None, out_dir: str, filename: str, review_items=(),
                            classify_sources: bool = True, corrected_specs=(),
                            code_resolution: dict | None = None) -> dict:
    review_items = list(review_items)
    code_resolution = code_resolution or {}
    corrected_by_relation = {
        (os.path.realpath(item["source_path"]), str(item.get("schema", "")).casefold(),
         str(item["table"]).casefold()): item
        for item in corrected_specs
    }
    os.makedirs(out_dir, exist_ok=True)
    spec_dir = os.path.join(out_dir, "corrected" if corrected_by_relation or code_resolution else "proposed")
    os.makedirs(spec_dir, exist_ok=True)
    if classify_sources and not all(getattr(relation, "_source_classified", False)
                                    for relation in relations):
        _classify_sources(relations)
    render_context = _render_context(source_spec, document_relations(document))
    outputs, used = [], set()
    for relation in relations:
        relation_items = [item for item in review_items
                          if os.path.realpath(item.source_spec) == os.path.realpath(source_spec)
                          and item.relation.casefold() == _relation_name(relation).casefold()]
        corrected = corrected_by_relation.get((
            os.path.realpath(source_spec), relation.schema.casefold(), relation.table.casefold()))
        derived = code_resolution.get(_relation_name(relation).casefold())
        if derived is not None:
            record = _code_derived_output(relation, derived, spec_dir, used)
            record.update(review_summary={}, inconsistency_summary=_review_summary(relation_items))
            outputs.append(record)
            continue
        mapping_rows = (_mapping_rows_for_relation(relation) if corrected is None else
                        [row for row in corrected["rows"] if row.get("Change") != "REMOVE"])
        rows = (mapping_rows if corrected is None else
                _campaign_review_rows(mapping_rows, source_spec, corrected.get("drifts", ()),
                                      preserve_existing=False))
        selected_template = _template_for_relation(relation, template)
        record = write_canonical_workbook(selected_template,
                                          os.path.join(spec_dir, _document_filename(relation, used)),
                                          relation, rows, context=render_context)
        findings = _review_summary(relation_items)
        record.update({
            "materialization": relation.materialization or "view",
            "data_asset": relation.data_asset,
            "update_frequency": relation.update_frequency,
            "dependencies": _relation_dependencies(relation),
            "external_sources": list(relation.external_sources),
            "relation_logic": relation.relation_logic,
            "review_summary": {} if corrected is not None else findings,
        })
        if corrected is not None:
            record.update(inconsistency_summary=findings, correction_source="findings")
        outputs.append(record)
    findings = _review_summary(review_items)
    review_summary = {} if corrected_by_relation else findings
    metadata_review_required = sum(output.get("metadata_review_count", 0) for output in outputs)
    payload = {
        "schema_version": 1,
        "code_authoritative": bool(corrected_by_relation),
        "status": ("canonical_specs_ready" if corrected_by_relation else
                   "review_required" if metadata_review_required or any(
                                             review_summary[name]
                                             for name in ("proposal", "human_review_required", "deferred"))
                   else "canonical_specs_ready"),
        "input": {"path": source_spec, "sha256": _sha256(source_spec), "kind": document.kind},
        "outputs": outputs,
        "review_items": [_item_to_dict(item) for item in review_items],
        "review_fingerprint": review_fingerprint(review_items),
        "review_summary": review_summary,
        "inconsistency_summary": findings if corrected_by_relation else {},
        "metadata_review_required": metadata_review_required,
        "mapping_rows_parsed": sum(len(_mapping_rows_for_relation(relation)) for relation in relations),
        "mapping_rows_emitted": sum(output["mapping_rows"] for output in outputs),
    }
    manifest = os.path.join(out_dir, filename)
    with open(manifest, "w") as handle:
        json.dump(payload, handle, indent=2)
    return {**payload, "manifest": manifest}


def run_mapping_document(source_spec: str, template: str | None = None, *, out_dir: str,
                         review_items=(), corrected_specs=(), code_resolution: dict | None = None) -> dict:
    """Canonicalise every declared relation from one mapping document into a stable manifest."""
    document = parse_mapping_document(source_spec)
    return _write_mapping_manifest(source_spec, document, document_relations(document), template, out_dir,
                                   "document.outputs.json", review_items,
                                   corrected_specs=corrected_specs, code_resolution=code_resolution)


def _relation_name(relation: dict | SpecTable) -> str:
    identity = relation_identity(relation) if isinstance(relation, SpecTable) else (
        relation["catalog"], relation["schema"], relation["table"])
    return ".".join(part for part in identity if part)


def _review_item_from_dict(item: dict) -> ReviewItem:
    fix = item.get("fix")
    proposal = None if fix is None else Proposal(
        fix["column"], fix["type"], fix["change"], fix.get("current", ""), fix.get("transform", ""),
        fix.get("spec_name", ""), fix.get("spec_type", ""))
    return ReviewItem(item["id"], item["kind"], item["severity"], item["confidence"],
                      item["pipelines"], item["layer"], item["column"], item["spec"], item["code"],
                      item["reason"], proposal, item.get("source_spec", ""), item.get("relation", ""))


REVIEW_COUNTS = ("proposal", "human_review_required", "deferred", "accepted", "rejected")


def _review_summary(items: list[ReviewItem], decisions: dict | None = None) -> dict[str, int]:
    summary = {name: 0 for name in REVIEW_COUNTS}
    decisions = decisions or {}
    for item in items:
        verdict = (decisions.get(item.id) or {}).get("verdict")
        if verdict == "accept":
            summary["accepted"] += 1
        elif verdict == "reject":
            summary["rejected"] += 1
        elif verdict == "defer":
            summary["deferred"] += 1
        elif item.kind == "HUMAN_REVIEW_REQUIRED" or item.fix is None:
            summary["human_review_required"] += 1
        else:
            summary["proposal"] += 1
    return summary


def apply_document_decisions(manifest_path: str, decisions: dict,
                             output_manifest: str | None = None) -> dict:
    """Write reviewed workbooks and a new manifest without changing the proposed manifest."""
    with open(manifest_path, encoding="utf-8") as handle:
        manifest = json.load(handle)
    choices = decisions.get("decisions", {})
    items = [_review_item_from_dict(item) for item in manifest.get("review_items", [])]
    source_manifest_sha256 = _sha256(manifest_path)
    if choices:
        supplied_source = decisions.get("source_manifest_sha256")
        if not supplied_source or supplied_source != source_manifest_sha256:
            raise ValueError("decision source manifest fingerprint is missing or does not match")
        expected = manifest.get("review_fingerprint")
        supplied = decisions.get("review_fingerprint")
        if not supplied or supplied != expected:
            raise ValueError("decision review fingerprint is missing or does not match the proposed manifest")
        by_id = {item.id: item for item in items}
        unknown = [item_id for item_id in choices if item_id not in by_id]
        if unknown:
            raise ValueError(f"decision references unknown finding ID: {unknown[0]}")
        incomplete = [item_id for item_id in choices if not by_id[item_id].relation]
        if incomplete:
            raise ValueError(f"decision finding ID is not relation-scoped: {incomplete[0]}")

    output_manifest = output_manifest or os.path.join(
        os.path.dirname(manifest_path), "reviewed.outputs.json")
    reviewed_dir = os.path.join(os.path.dirname(output_manifest), "reviewed")
    os.makedirs(reviewed_dir, exist_ok=True)
    decisions_by_relation = {}
    for item in items:
        decisions_by_relation.setdefault(item.relation.casefold(), []).append(item)
    outputs, used = [], set()
    for output in manifest["outputs"]:
        source = Path(output["spec"])
        if not source.is_absolute():
            source = Path(manifest_path).resolve().parent / source
        source = str(source)
        relation = document_relations(parse_mapping_document(source))[0]
        target = os.path.join(reviewed_dir, _document_filename(relation, used))
        relation_items = decisions_by_relation.get(_relation_name(output["relation"]).casefold(), [])
        decision_ids = sorted(item.id for item in relation_items if item.id in choices)
        if decision_ids:
            _apply_campaign_decisions(source, relation_items, choices, target)
        else:
            shutil.copy2(source, target)
        reviewed = {
            **output,
            "spec": target,
            "review_summary": _review_summary(relation_items, choices),
            "decision_ids": decision_ids,
        }
        if decision_ids and reviewed.get("workbook_interface") == "layer-v1":
            reviewed["metadata_review_count"] = layer_metadata_review_count(target)
        outputs.append(reviewed)
    review_summary = _review_summary(items, choices)
    unresolved = any(review_summary[name] for name in ("proposal", "human_review_required", "deferred"))
    result = {
        **manifest,
        "schema_version": 1,
        "status": ("incomplete" if manifest.get("status") == "incomplete" or manifest.get("failures")
                   else "review_required" if unresolved else "canonical_specs_ready"),
        "source_manifest": os.path.abspath(manifest_path),
        "source_manifest_sha256": source_manifest_sha256,
        "decision_ids": sorted(choices),
        "outputs": outputs,
        "review_summary": review_summary,
    }
    with open(output_manifest, "w", encoding="utf-8") as handle:
        json.dump(result, handle, indent=2)
        handle.write("\n")
    return {**result, "manifest": output_manifest}


def _relation_graph_fingerprint(relation: SpecTable) -> str:
    graph = {
        "identity": [part.casefold() for part in relation_identity(relation)],
        "materialization": relation.materialization.casefold(),
        "data_asset": relation.data_asset.casefold(),
        "update_frequency": relation.update_frequency.casefold(),
        "dependencies": sorted(item.casefold() for item in relation.dependencies),
        "relation_logic": relation.relation_logic,
        "columns": [
            {"field": column.bronze_field.casefold(), "type": column.bronze_type.casefold(),
             "source": column.source_field.casefold(), "transform": column.transform_text.strip(),
             "contributors": sorted((item.relation.casefold(), item.source_field.casefold(),
                                      item.transform.strip()) for item in column.contributors)}
            for column in relation.columns
        ],
    }
    return hashlib.sha256(json.dumps(graph, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _document_graph_fingerprint(document: DimensionSpec) -> str:
    graphs = sorted(_relation_graph_fingerprint(relation) for relation in document_relations(document))
    return hashlib.sha256("\0".join(graphs).encode()).hexdigest()


def _relation_key(value: str | SpecTable) -> tuple[str, str, str] | None:
    if isinstance(value, SpecTable):
        parts = relation_identity(value)
    else:
        parts = tuple(part.strip() for part in str(value).split("."))
        if len(parts) == 2:
            parts = ("", *parts)
        elif len(parts) != 3:
            return None
    if not parts[1] or not parts[2]:
        return None
    return tuple(part.casefold() for part in parts)


def _logic_sources(relation: SpecTable) -> list[str]:
    """Return actual base relations from relation logic, preserving workbook spelling."""
    sources = []
    for item in relation.relation_logic:
        source_schema = str(item.get("source_schema") or "").strip()
        source_table = str(item.get("source_table") or "").strip()
        for value in re.split(r"[,\n]+", source_table):
            value = value.strip()
            if not value:
                continue
            # A dotted table is already a qualified relation. The workbook's conceptual layer
            # (for example ``Cleansed`` or ``Nucleus``) is not part of that relation.
            source = value if "." in value or not source_schema else f"{source_schema}.{value}"
            if source.casefold() not in {seen.casefold() for seen in sources}:
                sources.append(source)
    return sources


def _generated_leaf_key(value: str) -> str:
    leaf = re.sub(r"[^a-z0-9]", "", str(value).casefold())
    return re.sub(r"^(?:dim|fact)", "", leaf, count=1)


def _collapsed_table_name(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(value).casefold())


def _temporary_alias(source: str, relation: SpecTable) -> str | None:
    lowered = source.casefold()
    if lowered.startswith("temporary table."):
        return source.rsplit(".", 1)[-1]
    prefixes = {"cleansed", "historical"}
    prefixes.update(str(item.get("temporary_name") or "").strip().casefold()
                    for item in relation.relation_logic)
    if source.split(".", 1)[0].casefold() in prefixes and "." in source:
        return source.rsplit(".", 1)[-1]
    return None


def _resolve_temporary_alias(source: str, relation: SpecTable,
                             generated_by_leaf: dict[str, list[SpecTable]],
                             target_key: tuple[str, str, str] | None) -> tuple[str, str] | None:
    alias = _temporary_alias(source, relation)
    if alias is None:
        return None
    logic_sources = _logic_sources(relation)
    represented = {str(item.get("temporary_name") or "").strip().casefold()
                   for item in relation.relation_logic if item.get("temporary_name")}
    represented.update(item.rsplit(".", 1)[-1].casefold() for item in logic_sources)
    alias_key = _generated_leaf_key(alias)
    if alias.casefold() in represented or alias_key in {_generated_leaf_key(item) for item in represented}:
        return ("ignore", alias)
    matches = generated_by_leaf.get(alias_key, [])
    preferred = [item for item in matches if item.layer.casefold() == "presented"] or matches
    if target_key is not None and any(_relation_key(_relation_name(item)) == target_key for item in preferred):
        return ("ignore", alias)
    if len(preferred) == 1:
        return ("internal", _relation_name(preferred[0]))
    candidates = ", ".join(_relation_name(item) for item in preferred) or "none"
    warning = f"HUMAN REVIEW REQUIRED: temporary source alias '{source}' has generated candidates: {candidates}"
    if warning not in relation.warnings:
        relation.warnings.append(warning)
    return ("review", alias)


def _classify_sources(relations: list[SpecTable]) -> None:
    """Split every output's inputs into generated relations and external leaves."""
    generated: dict[tuple[str, str, str], str] = {}
    generated_by_leaf: dict[str, list[SpecTable]] = {}
    generated_by_collapsed: dict[str, list[SpecTable]] = {}
    for output in relations:
        key = _relation_key(".".join(part for part in relation_identity(output) if part))
        if key is not None:
            generated[key] = _relation_name(output)
            generated_by_leaf.setdefault(_generated_leaf_key(output.table), []).append(output)
            generated_by_collapsed.setdefault(_collapsed_table_name(output.table), []).append(output)

    for output in relations:
        logic_sources = _logic_sources(output)
        contributors = []
        for column in output.columns:
            for contributor in column.contributors:
                source = (contributor.relation or "").strip()
                if not source:
                    continue
                # Relation logic gives the real base relation. Temporary aliases are only an
                # implementation detail of the workbook and must not become raw sources.
                if source.casefold().startswith("temporary table.") and \
                        source.rsplit(".", 1)[-1].casefold() in {
                            str(item.get("temporary_name") or "").strip().casefold()
                            for item in output.relation_logic
                        }:
                    continue
                contributors.append(source)

        # Prefer a non-temporary contributor spelling when relation logic has the same leaf with
        # a stale conceptual schema (the campaign corpus uses this for fact_campaign_event).
        candidates = []
        contributor_by_leaf: dict[str, list[str]] = {}
        for source in contributors:
            contributor_by_leaf.setdefault(source.rsplit(".", 1)[-1].casefold(), []).append(source)
        for source in logic_sources:
            matching = contributor_by_leaf.get(source.rsplit(".", 1)[-1].casefold(), [])
            exact = next((item for item in matching if item.casefold() == source.casefold()), None)
            candidates.append(exact or (matching[0] if len(matching) == 1 else source))
        candidate_names = {source.casefold() for source in candidates}
        candidates.extend(source for source in contributors if source.casefold() not in candidate_names)
        candidates.extend(output.dependencies)

        dependencies, external = [], []
        seen_dependencies, seen_external = set(), set()
        target_key = _relation_key(_relation_name(output))
        for source in candidates:
            if source.strip().casefold() == "calculated":
                continue
            temporary = _resolve_temporary_alias(source, output, generated_by_leaf, target_key)
            if temporary is not None:
                status, value = temporary
                if status == "internal" and value.casefold() not in seen_dependencies:
                    dependencies.append(value)
                    seen_dependencies.add(value.casefold())
                continue
            key = _relation_key(source)
            if key is None:
                if source.casefold() not in seen_external:
                    external.append(source)
                    seen_external.add(source.casefold())
                continue
            if key == target_key:
                if output.layer:
                    continue
                if source.casefold() not in seen_external:
                    external.append(source)
                    seen_external.add(source.casefold())
                continue
            internal = generated.get(key)
            if internal is None:
                leaf_matches = generated_by_collapsed.get(
                    _collapsed_table_name(source.rsplit(".", 1)[-1]), [])
                schema_matches = [item for item in leaf_matches
                                  if not key[1] or item.schema.casefold() == key[1]]
                if len(schema_matches) == 1:
                    internal = _relation_name(schema_matches[0])
            if internal is not None:
                if internal.casefold() not in seen_dependencies:
                    dependencies.append(internal)
                    seen_dependencies.add(internal.casefold())
            elif source.casefold() not in seen_external:
                external.append(source)
                seen_external.add(source.casefold())
        output.dependencies = dependencies
        output.external_sources = external
        output._source_classified = True


def _resolve_directory_dependencies(relations: list[SpecTable]) -> None:
    _classify_sources(relations)


def run_mapping_directory(input_dir: str, template: str | None = None, *, out_dir: str,
                          review_items=(), corrected_specs=(), code_resolution: dict | None = None) -> dict:
    """Compose mapping documents by declared relation, preserving duplicates and isolating failures."""
    all_review_items = list(review_items)
    documents, failures = [], []
    paths = sorted(path for path in Path(input_dir).iterdir() if path.suffix.lower() in {".ods", ".xlsx"})
    for path in paths:
        try:
            document = parse_mapping_document(str(path))
            documents.append((str(path), document))
        except Exception as error:
            failures.append({"path": str(path), "status": "failed", "error": str(error)})
    grouped = {}
    for path, document in documents:
        for relation in document_relations(document):
            identity = tuple(part.casefold() for part in relation_identity(relation))
            grouped.setdefault(identity, {}).setdefault(_relation_graph_fingerprint(relation), []).append(
                (path, document, relation))
    logical_documents = {_document_graph_fingerprint(document) for _, document in documents}
    coalesced, conflicts, outputs, selected = [], [], [], []
    mapping_rows_parsed = mapping_rows_emitted = 0
    manifest_dir = os.path.join(out_dir, "documents")
    for identity, variants in grouped.items():
        for entries in variants.values():
            if len(entries) > 1:
                coalesced.append({"relation": {"catalog": identity[0], "schema": identity[1], "table": identity[2]},
                                  "sources": [path for path, _, _ in entries]})
        if len(variants) > 1:
            conflicts.append({"relation": {"catalog": identity[0], "schema": identity[1], "table": identity[2]},
                              "status": "human_review_required",
                              "sources": [path for entries in variants.values() for path, _, _ in entries]})
            relation_name = ".".join(part for part in identity if part)
            reason = f"conflicting relation graphs across {len(variants)} inputs"
            all_review_items.append(ReviewItem(
                _review_id("", "", "", "HUMAN_REVIEW_REQUIRED", "", relation_name),
                "HUMAN_REVIEW_REQUIRED", "medium", "deterministic", "", "", "", "", "",
                reason, None, "", relation_name))
            continue
        entries = next(iter(variants.values()))
        selected.append((identity, *entries[0]))

    _resolve_directory_dependencies([relation for _, _, _, relation in selected])
    delivered = {}   # source specification -> corrected workbooks, for --deliver; not part of the manifest
    for identity, source, document, relation in selected:
        relation_name = _relation_name(relation).casefold()
        try:
            result = _write_mapping_manifest(
                source, document, [relation], template, manifest_dir,
                hashlib.sha256((source + "\0" + ".".join(identity)).encode()).hexdigest()[:12] + ".outputs.json",
                [item for item in all_review_items
                 if os.path.realpath(item.source_spec) == os.path.realpath(source)
                 and item.relation.casefold() == relation_name],
                corrected_specs=corrected_specs, code_resolution=code_resolution)
        except Exception as error:   # one relation must not cost the outputs of every other
            failures.append({"path": source, "status": "failed", "error": str(error),
                             "relation": {"catalog": identity[0], "schema": identity[1], "table": identity[2]}})
            continue
        outputs.extend(result["outputs"])
        delivered.setdefault(source, []).extend(output["spec"] for output in result["outputs"] if output.get("spec"))
        mapping_rows_parsed += result["mapping_rows_parsed"]
        mapping_rows_emitted += result["mapping_rows_emitted"]
    if not corrected_specs and mapping_rows_parsed != mapping_rows_emitted:
        raise ValueError(
            f"mapping row count mismatch: parsed {mapping_rows_parsed}, emitted {mapping_rows_emitted}")
    findings = _review_summary(all_review_items)
    review_summary = {} if corrected_specs else findings
    metadata_review_required = sum(output.get("metadata_review_count", 0) for output in outputs)
    payload = {
        "schema_version": 1,
        "code_authoritative": bool(corrected_specs),
        "status": "incomplete" if failures else (
            "canonical_specs_ready" if corrected_specs else
            "review_required" if metadata_review_required or any(review_summary[name]
                                     for name in ("proposal", "human_review_required", "deferred"))
            else "canonical_specs_ready"),
        "physical_documents": len(paths),
        "logical_documents": len(logical_documents),
        "duplicates": {"coalesced": coalesced},
        "conflicts": conflicts,
        "failures": failures,
        "outputs": outputs,
        "review_items": [_item_to_dict(item) for item in all_review_items],
        "review_fingerprint": review_fingerprint(all_review_items),
        "review_summary": review_summary,
        "inconsistency_summary": findings if corrected_specs else {},
        "metadata_review_required": metadata_review_required,
        "mapping_rows_parsed": mapping_rows_parsed,
        "mapping_rows_emitted": mapping_rows_emitted,
    }
    os.makedirs(out_dir, exist_ok=True)
    manifest = os.path.join(out_dir, "directory.outputs.json")
    with open(manifest, "w") as handle:
        json.dump(payload, handle, indent=2)
    return {**payload, "manifest": manifest, "sources": delivered}


# --- Presented-Mapping xlsx parsing (dimensions) ---

def _col_in(lm, lo, hi, *subs, exclude=()):
    """Label -> index, restricted to indices in [lo, hi); label must contain all `subs`
    (word-set match, order-independent) and none of `exclude`."""
    for lbl, j in lm.items():
        low = lbl.lower()
        if lo <= j < hi and all(s.lower() in low for s in subs) and not any(e.lower() in low for e in exclude):
            return j
    return None


def _first_below(df, hdr_i, j):
    if j is None:
        return ""
    for i in range(hdr_i + 1, len(df)):
        v = _norm(df.iat[i, j])
        if v:
            return v
    return ""


def _presented_columns(df, layer):
    hdr_i = _header_row_index(df, "Presented Field Name")
    lm = _label_map(df, hdr_i)
    ncol = df.shape[1]
    view_start = min((j for lbl, j in lm.items() if "view layer" in lbl.lower()), default=ncol)
    # Labels carry embedded newlines ("Presented\nKey\n(PK or FK)"), so match word-sets, not phrases.
    if layer == "Presented":
        lo, hi = 0, view_start
        c_name = _col_in(lm, lo, hi, "presented", "field", "name")
        c_type = _col_in(lm, lo, hi, "presented", "data", "type")
        c_null = _col_in(lm, lo, hi, "presented", "nullable")
        c_tx = _col_in(lm, lo, hi, "transformation", "logic")
        c_schema = _col_in(lm, lo, hi, "presented", "database")
        c_table = _col_in(lm, lo, hi, "presented", "table", "name", exclude=("layer", "fk"))
    else:  # View
        lo, hi = view_start, ncol
        c_name = _col_in(lm, lo, hi, "view", "layer", "field", "name")
        c_type = _col_in(lm, lo, hi, "view", "layer", "data", "type")
        c_null = _col_in(lm, lo, hi, "view", "layer", "nullable")
        c_tx = _col_in(lm, lo, hi, "transformation", "logic")
        c_schema = _col_in(lm, lo, hi, "view", "layer", "database")
        c_table = _col_in(lm, lo, hi, "view", "layer", "table", "name")
    c_key = _col_in(lm, 0, view_start, "presented", "key")          # key/FK only on Presented block
    c_fk = _col_in(lm, 0, view_start, "presented", "layer", "table")
    c_pii = _col_in(lm, lo, hi, layer.lower(), "pii")
    c_dq = _col_in(lm, lo, hi, layer.lower(), "dq")
    c_description = (_col_in(lm, lo, hi, layer.lower(), "field", "description")
                     or _col_in(lm, 0, view_start, "presented", "field", "description"))
    c_example = _col_in(lm, 0, ncol, "sample", "data")
    c_length = _col_in(lm, lo, hi, layer.lower(), "length")
    c_precision = _col_in(lm, lo, hi, layer.lower(), "precision")
    c_version = _col_in(lm, 0, view_start, "version")
    c_default = _col_in(lm, 0, ncol, "default", "value")
    c_comments = _col_in(lm, 0, ncol, "design", "comments")
    schema = _first_below(df, hdr_i, c_schema)
    table = _first_below(df, hdr_i, c_table)
    flags = {"false", "true", "--", "n/a", "na", "none"}
    if layer == "View" and table.strip().casefold() in flags:
        # One "View Layer Table Name" column per banner; a banner without a view says FALSE (or
        # TRUE / --), which is not a name. The view's name is then the first banner column that
        # names a table (a blank first column still falls back to the file name, as before).
        names = [_first_below(df, hdr_i, j) for lbl, j in sorted(lm.items(), key=lambda item: item[1])
                 if lo <= j < hi and all(s in lbl.lower() for s in ("view", "layer", "table", "name"))]
        table = next((name for name in names if name.strip() and name.strip().casefold() not in flags), "")

    def cell(i, j):
        return _norm(df.iat[i, j]) if j is not None else ""

    cols = []
    for i in range(hdr_i + 1, len(df)):
        name = cell(i, c_name)
        if not name:
            continue
        cols.append(SpecColumn(
            source_field=cell(i, c_fk),          # FK target dim (blank for non-FK)
            source_type="",
            bronze_field=name,
            bronze_type=canonical_type(cell(i, c_type)),
            nullable=_parse_bool(df.iat[i, c_null]) if c_null is not None else None,
            cdc_role=cell(i, c_key),             # PK / FK
            pii=cell(i, c_pii),
            transform_text=cell(i, c_tx),
            is_meta=name.startswith("Meta_"),
            dq_rule=cell(i, c_dq),
            metadata={
                name: value for name, value in {
                    "Field Description": cell(i, c_description),
                    "FK Relation": cell(i, c_fk),
                    "Example Values": cell(i, c_example),
                    "Version": cell(i, c_version),
                    "Cleansed Length": cell(i, c_length),
                    "Cleansed Precision": cell(i, c_precision),
                    "Default Value": cell(i, c_default),
                    "Comments": cell(i, c_comments),
                }.items() if value
            },
        ))
    return schema, table, cols


# Canonical short tokens both the spec sheet ("LEFT OUTER JOIN") and code ("left") reduce to.
_JOIN_NORM = {
    "left outer join": "left", "left join": "left", "left": "left",
    "left_outer": "left", "leftouter": "left",
    "right outer join": "right", "right join": "right", "right": "right",
    "inner join": "inner", "inner": "inner",
    "full outer join": "full", "full join": "full", "full": "full",
    "full_outer": "full", "fullouter": "full",
    "anti": "anti", "left_anti": "anti", "leftanti": "anti",
    "union": "union", "union all": "union", "unionbyname": "union",
    "cross join": "cross", "cross": "cross",
}


def _norm_join_type(s):
    return _JOIN_NORM.get(_norm(s).lower(), _norm(s).lower())


def _banner_flag_cols(lm) -> dict:
    """Per-banner TRUE/FALSE flag columns keyed by banner name ("B&Q UK", "Castorama France", ...).
    The header cell reads e.g. "B&Q UK\n(TRUE / FALSE)"; the banner name is the part before newline."""
    cols = {}
    for lbl, j in lm.items():
        low = lbl.lower()
        if "true" in low and "false" in low:
            name = lbl.split("\n")[0].strip()
            if name:
                cols[name] = j
    return cols


def _base_object_joins(df):
    try:
        hdr_i = _header_row_index(df, "Base Object File/Table Name")
    except ValueError:
        hdr_i = _header_row_index(df, "Base Object Table")
    lm = _label_map(df, hdr_i)
    c_tbl = next((j for j in (_col_for(lm, "base object file"),
                              _col_for(lm, "base object", "table")) if j is not None), None)
    c_schema = _col_for(lm, "base object schema")
    c_transform = _col_for(lm, "pre", "join", "source", "transformation")
    c_jt = _col_for(lm, "join type")
    c_cond = _col_for(lm, "join condition")
    c_where = _col_for(lm, "where clause")
    c_temp = _col_for(lm, "post", "join", "temporary")
    flag_cols = _banner_flag_cols(lm)

    def cell(i, j):
        return _norm(df.iat[i, j]) if j is not None else ""

    canon = {"left", "right", "inner", "full", "anti", "union", "cross"}
    joins = []
    for i in range(hdr_i + 1, len(df)):
        labels = {_norm(df.iat[i, j]).casefold() for j in range(df.shape[1])}
        if any(any(marker in label for marker in (
                "presented table delivered by this design",
                "views delivered by this design",
                "derived/presented views delivered by this design",
                "derived views delivered by this design")) for label in labels):
            break
        tbl = cell(i, c_tbl)
        if not tbl:
            continue
        jt = _norm_join_type(cell(i, c_jt))
        # Real sheets carry trailing metadata rows (e.g. "Update frequency: daily"). Keep only the
        # driving table (blank join type) and rows with a recognised join type.
        if jt and jt not in canon:
            continue
        flags = {name: _parse_bool(df.iat[i, j]) for name, j in flag_cols.items()}
        provenance = [_cell_provenance("Base Object to Table Mapping", i, j)
                      for j in (c_schema, c_tbl, c_transform, c_jt, c_cond, c_where, c_temp)
                      if j is not None]
        joins.append(SpecJoin(source_table=tbl, join_type=jt, join_condition=cell(i, c_cond),
                              where_clause=cell(i, c_where), banner_flags=flags,
                              source_schema=cell(i, c_schema), source_transform=cell(i, c_transform),
                              temporary_name=cell(i, c_temp), provenance=provenance))
    return joins


def _integrated_columns(df):
    try:
        hdr_i = _header_row_index(df, "Integrated Field Name")
    except ValueError:
        return []
    lm = _label_map(df, hdr_i)
    c_relation_schema = _col_for(lm, "base object schema")
    c_relation_table = _col_for(lm, "base object", "file") or _col_for(lm, "base object", "table")
    c_source = _col_for(lm, "base object field name")
    c_name = _col_for(lm, "integrated field name")
    c_type = _col_for(lm, "integrated", "data type")
    c_key = _col_for(lm, "integrated", "key")
    c_null = _col_for(lm, "integrated", "nullable")
    c_pii = _col_for(lm, "integrated", "pii")
    c_tx = _col_for(lm, "transformation", "logic")
    c_dq = _col_for(lm, "dq", "validation")
    c_description = _col_for(lm, "base object field description")
    c_example = _col_for(lm, "sample data")
    c_source_type = _col_for(lm, "base object", "data type")
    c_source_length = _col_for(lm, "base object", "length")
    c_source_precision = _col_for(lm, "base object", "precision")
    c_version = _col_for(lm, "version")
    c_target_length = _col_for(lm, "integrated length")
    c_target_precision = _col_for(lm, "integrated precision")
    c_default = _col_for(lm, "default value")
    c_comments = _col_for(lm, "comments")
    out, by_name = [], {}
    for i in range(hdr_i + 1, len(df)):
        name = _norm(df.iat[i, c_name]) if c_name is not None else ""
        if not name:
            continue
        schema = _norm(df.iat[i, c_relation_schema]) if c_relation_schema is not None else ""
        table = _norm(df.iat[i, c_relation_table]) if c_relation_table is not None else ""
        source_field = _norm(df.iat[i, c_source]) if c_source is not None else ""
        relation = ".".join(part for part in (schema, table) if part)
        ctype = _norm(df.iat[i, c_type]) if c_type is not None else ""
        tx = _norm(df.iat[i, c_tx]) if c_tx is not None else ""
        key = _norm(df.iat[i, c_key]) if c_key is not None else ""
        nullable = _parse_bool(df.iat[i, c_null]) if c_null is not None else None
        pii = _norm(df.iat[i, c_pii]) if c_pii is not None else ""
        dq = _norm(df.iat[i, c_dq]) if c_dq is not None else ""
        provenance = [_cell_provenance("Integrated", i, j)
                      for j in (c_relation_schema, c_relation_table, c_source, c_name, c_type, c_key,
                                c_null, c_pii, c_tx, c_dq) if j is not None]
        contribution = SourceContribution(relation, source_field, tx, "", provenance)
        existing = by_name.get(name.casefold())
        created = existing is None
        if existing is None:
            metadata = _row_metadata(df, i, {
                "Field Description": c_description,
                "Source Field Description": c_description,
                "Example Values": c_example,
                "Source Data Type": c_source_type,
                "Source Length": c_source_length,
                "Source Precision": c_source_precision,
                "Version": c_version,
                "Cleansed Length": c_target_length,
                "Cleansed Precision": c_target_precision,
                "Default Value": c_default,
                "Comments": c_comments,
            })
            existing = SpecColumn(source_field, "", name, canonical_type(ctype), nullable, key, pii, tx,
                                  name.startswith("Meta_"), [], provenance, dq, metadata)
            by_name[name.casefold()] = existing
            out.append(existing)
        elif not existing.bronze_type and ctype:
            existing.bronze_type = canonical_type(ctype)
        if existing.nullable is None and nullable is not None:
            existing.nullable = nullable
        if not existing.cdc_role and key:
            existing.cdc_role = key
        if not existing.pii and pii:
            existing.pii = pii
        if not existing.transform_text and tx:
            existing.transform_text = tx
        if not existing.dq_rule and dq:
            existing.dq_rule = dq
        if relation or source_field:
            existing.contributors.append(contribution)
        if not created:
            existing.provenance.extend(provenance)
    return out


def unique_workbook_name(stem: str, relation_name: str, spec: str, used: set) -> str:
    """A workbook file name for one generated relation, unique within a run (`used`, casefolded).

    The relation's own name when free; otherwise the name plus a hash of the relation and the spec
    file it came from. Several specifications can declare the same relation (Wave 0's PII-RTBF-Customer,
    PII-RTNBP-Customer and Derived customer.rtbf all declare customer.rtbf), and a hash of the relation
    alone gave them one name, so later workbooks overwrote earlier ones. A counter settles the rest."""
    base = re.sub(r"[^A-Za-z0-9._-]+", "_", stem)
    filename = f"{base}.xlsx"
    salt = 0
    while filename.casefold() in used:
        seed = f"{relation_name}\0{os.path.basename(str(spec))}" + (f"\0{salt}" if salt else "")
        filename = f"{base}-{hashlib.sha256(seed.encode()).hexdigest()[:10]}.xlsx"
        salt += 1
    used.add(filename.casefold())
    return filename


def _target_from_filename(xlsx_path: str):
    """'Nucleus Presented Mapping - <schema>.<Table>.xlsx' -> (schema, table)."""
    base = os.path.basename(xlsx_path)
    base = base[:-5] if base.lower().endswith(".xlsx") else base
    tail = base.split(" - ", 1)[1] if " - " in base else base
    tail = re.sub(r" \(\d+\)$", "", tail)
    if "." in tail:
        schema, table = tail.split(".", 1)
        return schema.strip(), table.strip()
    return "", tail.strip()


def _join_to_logic(join: SpecJoin) -> dict:
    return {
        "join_condition": join.join_condition,
        "join_type": join.join_type,
        "source_schema": join.source_schema,
        "source_table": join.source_table,
        "source_transform": join.source_transform,
        "temporary_name": join.temporary_name,
        "where_clause": join.where_clause,
        "provenance": [{"sheet": item.sheet, "row": item.row, "column": item.column}
                       for item in join.provenance],
    }


def _projection_logic(relation: SpecTable) -> dict:
    return {"join_condition": "", "join_type": "projection", "source_schema": "",
            "source_table": ".".join(part for part in (relation.schema, relation.table) if part),
            "source_transform": "", "temporary_name": "", "where_clause": "", "provenance": []}


def _enrich_presented_layers(layers: list[SpecTable], integrated: list[SpecColumn]) -> None:
    def inherit_blank(target: SpecColumn, source: SpecColumn, names: tuple[str, ...]) -> None:
        for name in names:
            if getattr(target, name) in ("", None):
                setattr(target, name, getattr(source, name))

    def inherit_metadata(target: SpecColumn, source: SpecColumn) -> None:
        target.metadata = {**source.metadata, **target.metadata}

    integrated_by_name = {column.bronze_field.casefold(): column for column in integrated}
    presented = next((layer for layer in layers if layer.layer == "Presented"), None)
    view = next((layer for layer in layers if layer.layer == "View"), None)
    if presented is None:
        return
    for column in presented.columns:
        source = integrated_by_name.get(column.bronze_field.casefold())
        if source is None:
            continue
        inherit_blank(column, source, ("source_field", "transform_text", "bronze_type", "nullable",
                                       "cdc_role", "pii", "dq_rule"))
        inherit_metadata(column, source)
        column.contributors = [SourceContribution(item.relation, item.source_field, item.transform,
                                                   item.filter, list(item.provenance))
                               for item in source.contributors]
    if view is None:
        return
    view_relation = ".".join(part for part in (presented.schema, presented.table) if part)
    view.dependencies = [view_relation] if view_relation else []
    presented_by_name = {column.bronze_field.casefold(): column for column in presented.columns}
    for column in view.columns:
        source = presented_by_name.get(column.bronze_field.casefold())
        if source is None or not view_relation:
            continue
        inherit_blank(column, source, ("bronze_type", "nullable", "cdc_role", "pii", "transform_text", "dq_rule"))
        inherit_metadata(column, source)
        first = source.contributors[0] if source.contributors else SourceContribution(
            "", source.source_field, source.transform_text)
        column.contributors = [SourceContribution(view_relation, source.source_field or first.source_field,
                                                   column.transform_text or source.transform_text,
                                                   first.filter, list(first.provenance))]


def parse_presented_mapping(xlsx_path: str) -> DimensionSpec:
    import pandas as pd
    sheets = pd.read_excel(xlsx_path, sheet_name=None, engine="openpyxl", header=None)
    pres = sheets.get("Presented")
    base = sheets.get("Base Object to Table Mapping")
    integ = sheets.get("Integrated")
    fname_schema, fname_table = _target_from_filename(xlsx_path)
    presented_header = _header_row_index(pres, "Presented Field Name")
    presented_labels = _label_map(pres, presented_header)
    data_asset = _first_below(pres, presented_header, _col_for(presented_labels, "data asset"))
    layers = []
    for layer in ("Presented", "View"):
        schema, table, cols = _presented_columns(pres, layer)
        if layer == "View":
            # The sheet has many repeated "View Layer Table Name" columns; use the filename only
            # when the declared target is blank, and otherwise retain it as validation evidence.
            schema = schema or fname_schema
            table = table or fname_table
        warnings = []
        if layer == "View" and " - " in os.path.basename(xlsx_path):
            filename_identity, declared_identity = ("", fname_schema, fname_table), ("", schema, table)
            if filename_identity != declared_identity:
                warnings.append(_identity_mismatch_warning(filename_identity, declared_identity))
        layers.append(SpecTable(catalog="", schema=schema, table=table, source_system="",
                                action_filter="", columns=cols, layer=layer,
                                warnings=warnings, data_asset=data_asset, template_kind="gold"))
        for column in layers[-1].columns:
            column.metadata["Key Semantics"] = "target"
    joins = _base_object_joins(base) if base is not None else []
    integrated = _integrated_columns(integ) if integ is not None else []
    _enrich_presented_layers(layers, integrated)
    layers[0].relation_logic = [_join_to_logic(join) for join in joins]
    if len(layers) > 1:
        layers[1].relation_logic = [_projection_logic(layers[0])]
    return DimensionSpec(layers=layers, joins=joins, integrated=integrated)


def _cell_provenance(sheet: str, row: int, column: int) -> CellProvenance:
    from openpyxl.utils import get_column_letter
    return CellProvenance(sheet, row + 1, get_column_letter(column + 1))


def _delivered_targets(df) -> list[tuple[str, str, str, str, str, str, list[CellProvenance]]]:
    anchor = next((i for i in range(len(df)) if any(
        "views delivered by this design" in _norm(df.iat[i, j]).casefold()
        for j in range(df.shape[1]))), None)
    if anchor is None:
        return []
    for hdr_i in range(anchor + 1, len(df)):
        lm = _label_map(df, hdr_i, flatten=True)
        table_col = next((j for j in (_col_for(lm, "delivered", "table"),
                                      _col_for(lm, "table", "name"),
                                      _col_for(lm, "view", "name")) if j is not None), None)
        schema_col = next((j for j in (_col_for(lm, "delivered", "schema"),
                                       _col_for(lm, "database", "schema"),
                                       _col_for(lm, "schema", "name")) if j is not None), None)
        catalog_col = next((j for j in (_col_for(lm, "delivered", "catalog"),
                                        _col_for(lm, "database", "catalog")) if j is not None), None)
        data_asset_col = _col_for(lm, "data", "asset")
        update_frequency_col = _col_for(lm, "update", "frequency")
        if table_col is None:
            continue
        materialization_col = next((j for j in (_col_for(lm, "materialization"),
                                                _col_for(lm, "materialisation"),
                                                _col_for(lm, "materialised")) if j is not None), None)
        targets = []
        for i in range(hdr_i + 1, len(df)):
            table = _norm(df.iat[i, table_col])
            if not table:
                continue
            schema = _norm(df.iat[i, schema_col]) if schema_col is not None else ""
            catalog = _norm(df.iat[i, catalog_col]) if catalog_col is not None else ""
            materialization = ("table" if materialization_col is not None
                               and _parse_bool(df.iat[i, materialization_col]) is True else "view")
            data_asset = _norm(df.iat[i, data_asset_col]) if data_asset_col is not None else ""
            update_frequency = (_norm(df.iat[i, update_frequency_col])
                                if update_frequency_col is not None else "")
            targets.append((catalog, schema, table, materialization, data_asset, update_frequency, [
                _cell_provenance("Base Object to Table Mapping", i, table_col),
                *([_cell_provenance("Base Object to Table Mapping", i, schema_col)]
                  if schema_col is not None else []),
                *([_cell_provenance("Base Object to Table Mapping", i, catalog_col)]
                  if catalog_col is not None else []),
                *([_cell_provenance("Base Object to Table Mapping", i, materialization_col)]
                  if materialization_col is not None else []),
                *([_cell_provenance("Base Object to Table Mapping", i, data_asset_col)]
                  if data_asset_col is not None else []),
                *([_cell_provenance("Base Object to Table Mapping", i, update_frequency_col)]
                  if update_frequency_col is not None else []),
            ]))
        return targets
    return []


def _derived_columns(df) -> tuple[list[SpecColumn], list[str]]:
    hdr_i = next((i for i in range(len(df)) if (
        any(_col_for(_label_map(df, i, flatten=True), *labels) is not None for labels in (
            ("source", "field"), ("base", "object", "field")))
        and any(_col_for(_label_map(df, i, flatten=True), *labels) is not None for labels in (
            ("derived", "field", "name"), ("target", "field", "name"), ("view", "field", "name")))
    )), None)
    if hdr_i is None:
        raise ValueError("Derived View field header not found")
    df = _fill_row_merges(df, hdr_i)
    lm = _label_map(df, hdr_i, flatten=True)
    c_name = next(_col_for(lm, *labels) for labels in (
        ("derived", "field", "name"), ("target", "field", "name"), ("view", "field", "name"))
        if _col_for(lm, *labels) is not None)
    c_type = (next((_col_for(lm, *labels) for labels in (
        ("derived", "data", "type"), ("target", "data", "type"), ("view", "data", "type"))
        if _col_for(lm, *labels) is not None), None))
    c_null = (next((_col_for(lm, *labels) for labels in (
        ("derived", "nullable"), ("target", "nullable"), ("view", "nullable"))
        if _col_for(lm, *labels) is not None), None))
    c_relation = next((j for j in (_col_for(lm, "source", "table"), _col_for(lm, "source", "relation"),
                                   _col_for(lm, "base", "object", "table")) if j is not None), None)
    c_relation_schema = _col_for(lm, "base", "object", "schema")
    c_source = next((j for j in (_col_for(lm, "source", "field"),
                                 _col_for(lm, "base", "object", "field")) if j is not None), None)
    c_transform = next((j for j in (_col_for(lm, "transformation", "logic"),
                                    _col_for(lm, "transform")) if j is not None), None)
    c_source_description = _col_for(lm, "base object field description")
    c_source_type = _col_for(lm, "base object", "data type")
    c_source_length = _col_for(lm, "base object", "length")
    c_source_precision = _col_for(lm, "base object", "precision")
    c_version = _col_for(lm, "version")
    c_target_description = _col_for(lm, "derived view field description")
    c_example = _col_for(lm, "derived view sample data")
    c_target_length = _col_for(lm, "derived view", "length")
    c_target_precision = _col_for(lm, "derived view", "precision")
    c_key = _col_for(lm, "derived view", "key")
    c_fk = _col_for(lm, "table or view that fk joins to")
    c_pii = _col_for(lm, "derived view pii")
    c_default = _col_for(lm, "default value")
    c_comments = _col_for(lm, "design comments")
    columns, by_name, warnings = [], {}, []
    for i in range(hdr_i + 1, len(df)):
        name = _norm(df.iat[i, c_name])
        if not name:
            continue
        source_relation = _norm(df.iat[i, c_relation]) if c_relation is not None else ""
        source_schema = _norm(df.iat[i, c_relation_schema]) if c_relation_schema is not None else ""
        source_relation = ".".join(part for part in (source_schema, source_relation) if part)
        source_field = _norm(df.iat[i, c_source]) if c_source is not None else ""
        transform = _norm(df.iat[i, c_transform]) if c_transform is not None else ""
        raw_target_type = _norm(df.iat[i, c_type]) if c_type is not None else ""
        target_type = canonical_type(raw_target_type)
        nullable = _parse_bool(df.iat[i, c_null]) if c_null is not None else None
        key_role = _norm(df.iat[i, c_key]) if c_key is not None else ""
        pii = _norm(df.iat[i, c_pii]) if c_pii is not None else ""
        metadata = _row_metadata(df, i, {
            "Field Description": c_target_description or c_source_description,
            "Source Field Description": c_source_description,
            "Example Values": c_example,
            "Source Data Type": c_source_type,
            "Source Length": c_source_length,
            "Source Precision": c_source_precision,
            "Version": c_version,
            "Cleansed Length": c_target_length,
            "Cleansed Precision": c_target_precision,
            "Default Value": c_default,
            "Comments": c_comments,
            "FK Relation": c_fk,
        })
        target_provenance = [_cell_provenance("Derived View", i, c_name)]
        type_provenance = _cell_provenance("Derived View", i, c_type) if c_type is not None else target_provenance[0]
        nullable_provenance = (_cell_provenance("Derived View", i, c_null)
                               if c_null is not None else target_provenance[0])
        target_provenance.extend([type_provenance, nullable_provenance])
        contribution = SourceContribution(
            source_relation, source_field, transform, "",
            [_cell_provenance("Derived View", i, j) for j in (c_relation, c_source) if j is not None],
        )
        key = name.casefold()
        if target_type == "struct" and raw_target_type.casefold() == "struct":
            warnings.append(
                "HUMAN REVIEW REQUIRED: incomplete STRUCT type for "
                f"{name} at Derived View!{target_provenance[0].column}{target_provenance[0].row}")
        existing = by_name.get(key)
        if existing is None:
            existing = SpecColumn(source_field, "", name, target_type, nullable, key_role, pii, transform,
                                  name.startswith("Meta_"), [contribution], target_provenance,
                                  metadata=metadata)
            by_name[key] = existing
            columns.append(existing)
            continue
        if not (existing.bronze_type and existing.nullable is not None) and target_type and nullable is not None:
            existing.source_field = source_field
            existing.bronze_type = target_type
            existing.nullable = nullable
            existing.transform_text = transform
            existing.provenance[1:3] = [type_provenance, nullable_provenance]
        if target_type and existing.bronze_type and target_type != existing.bronze_type:
            warnings.append(
                "HUMAN REVIEW REQUIRED: conflicting target type for "
                f"{existing.bronze_field} at Derived View!{existing.provenance[1].column}"
                f"{existing.provenance[1].row} and Derived View!{type_provenance.column}"
                f"{type_provenance.row}")
        if nullable is not None and existing.nullable is not None and nullable != existing.nullable:
            warnings.append(
                "HUMAN REVIEW REQUIRED: conflicting target nullability for "
                f"{existing.bronze_field} at Derived View!{existing.provenance[2].column}"
                f"{existing.provenance[2].row} and Derived View!{nullable_provenance.column}"
                f"{nullable_provenance.row}")
        existing.metadata = {**metadata, **existing.metadata}
        if not _is_blank_contribution(contribution):
            existing.contributors.append(contribution)
        existing.provenance.extend(target_provenance)
    return columns, warnings


def parse_derived_mapping(xlsx_path: str) -> DimensionSpec:
    xlsx_path = str(xlsx_path)
    sheets = _read_mapping_sheets(xlsx_path, ["Base Object to Table Mapping", "Derived View"])
    targets = _delivered_targets(sheets["Base Object to Table Mapping"])
    if not targets:
        raise ValueError("Derived mapping has no declared delivered target")
    columns, warnings = _derived_columns(sheets["Derived View"])
    filename_schema, filename_table = _target_from_filename(xlsx_path)
    filename_is_target_hint = " - " in os.path.basename(xlsx_path)
    joins = _base_object_joins(sheets["Base Object to Table Mapping"])
    relation_logic = [_join_to_logic(join) for join in joins]
    layers = []
    for catalog, schema, table, materialization, data_asset, update_frequency, provenance in targets:
        table_warnings = list(warnings)
        filename_identity, declared_identity = ("", filename_schema, filename_table), (catalog, schema, table)
        if filename_is_target_hint and (filename_schema, filename_table) != (schema, table):
            table_warnings.append(_identity_mismatch_warning(filename_identity, declared_identity))
        layers.append(SpecTable(catalog, schema, table, "", "", columns, "Derived", materialization,
                                table_warnings, provenance, data_asset, update_frequency,
                                relation_logic=relation_logic, template_kind="gold"))
        for column in layers[-1].columns:
            column.metadata["Key Semantics"] = "target"
    return DimensionSpec(layers=layers, joins=joins,
                         kind="derived", source_path=xlsx_path)


# --- pipeline.yml parsing ---

# Generic parse transforms a pipeline lists in its yml (kingfisher.transforms.source.generic_transformations)
# and the type each gives the columns it names.
_GENERIC_TYPE_TRANSFORMS = {
    "decimal_parse": ("columns_to_decimal", "decimal"),
    "decimal_parse_with_comma": ("columns_to_decimal", "decimal"),
    "dateparse": ("columns_to_date", "date"),
    "formatDateFieldWithFormat": ("columns_to_format", "date"),
    "timestampparse": ("columns_to_timestamp", "timestamp"),
    "booleanparse": ("columns_to_boolean", "boolean"),
    "integerparse": ("columns_to_integer", "integer"),
}


def _generic_type_casts(function: dict) -> list[tuple[str, str]]:
    """(column, type) for each column a generic parse transform in the yml converts."""
    rule = _GENERIC_TYPE_TRANSFORMS.get(str(function.get("transformation") or ""))
    args = function.get("args") or {}
    if rule is None or not isinstance(args, dict):
        return []
    key, kind = rule
    if kind == "decimal" and args.get("decimal_precision") is not None and args.get("decimal_scale") is not None:
        kind = f"decimal({args['decimal_precision']},{args['decimal_scale']})"
    columns = args.get(key) or []
    columns = [columns] if isinstance(columns, str) else columns
    return [(str(column), canonical_type(kind)) for column in columns if column]


def _yml_targets(data: dict) -> list:
    """The outputs a `targets:` block declares: (key, dfName or None for the default dataframe,
    lakeLocation, {column: type} of its own schema)."""
    out = []
    block = data.get("targets")
    if not isinstance(block, dict):
        return out
    for key, target in block.items():
        if not isinstance(target, dict):
            continue
        columns = ((target.get("schema") or {}).get("columns") or []) if isinstance(target.get("schema"), dict) else []
        out.append((str(key), target.get("dfName"), [str(x) for x in (target.get("lakeLocation") or [])],
                    {str(c["name"]): canonical_type(str(c.get("dataType", ""))) for c in columns
                     if isinstance(c, dict) and c.get("name")}))
    return out


def parse_yml(data: dict) -> dict:
    target_location = [str(x) for x in ((data.get("target") or {}).get("lakeLocation") or [])]
    schema_types = {}
    schema_block = data.get("schema") or {}
    if not schema_block.get("columns"):
        # Some pipelines declare the schema inside their source or target block instead.
        for section in ("target", "source"):
            block = data.get(section)
            if isinstance(block, dict) and isinstance(block.get("schema"), dict) and block["schema"].get("columns"):
                schema_block = block["schema"]
                break
    for c in (schema_block.get("columns") or []):
        if isinstance(c, dict) and c.get("name"):
            schema_types[str(c["name"])] = canonical_type(str(c.get("dataType", "")))
    renames, function_modules, transform_classes, functions, type_casts = [], [], [], [], []
    function_args = {}
    for t in (data.get("transformations") or []):
        if not isinstance(t, dict):
            continue
        if "rename" in t:
            r = t["rename"]
            renames.append((str(r["from"]), str(r["to"])))
        elif "function" in t:
            fn = t["function"] or {}
            if fn.get("module"):
                function_modules.append(str(fn["module"]))
            if fn.get("transformation"):
                transform_classes.append(str(fn["transformation"]))
            if fn.get("module"):
                functions.append((str(fn["module"]), str(fn.get("transformation") or "")))
                arguments = fn.get("args") if isinstance(fn.get("args"), dict) else {}
                function_args.setdefault(str(fn["module"]), {}).update(
                    {str(key): str(value) for key, value in arguments.items() if isinstance(value, (str, int))})
            type_casts.extend(_generic_type_casts(fn))
    return {
        "name": str(data.get("name", "")),
        "target_location": target_location,
        "renames": renames,
        "function_modules": function_modules,
        "transform_classes": transform_classes,
        "functions": functions,
        "function_args": function_args,
        "type_casts": type_casts,
        "schema_types": schema_types,
        "targets": _yml_targets(data),
    }


# --- Python transform extraction (AST) ---

def _str_const(node):
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _type_name(node):
    """cast(StringType()) or cast("string") -> the type token source."""
    if isinstance(node, ast.Call):
        f = node.func
        if isinstance(f, ast.Name):
            return f.id
        if isinstance(f, ast.Attribute):
            return f.attr
    s = _str_const(node)
    return s or ""


def _walk_chain_for(node, attr):
    for n in ast.walk(node):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == attr:
            yield n


def _alias_and_type(expr):
    name, typ = None, ""
    for c in _walk_chain_for(expr, "alias"):
        if c.args:
            s = _str_const(c.args[0])
            if s:
                name = s
    for c in _walk_chain_for(expr, "cast"):
        if c.args:
            typ = _type_name(c.args[0]) or typ
    return name, typ


def _is_col_call(node) -> bool:
    """`col("x")` and `column("x")`, bare or through a module alias (`f.col`, `F.col`, `functions.col`)."""
    function = node.func
    name = function.id if isinstance(function, ast.Name) else function.attr if isinstance(function, ast.Attribute) else ""
    return name in {"col", "column"}


def _first_col_name(expr):
    for n in ast.walk(expr):
        if isinstance(n, ast.Call) and _is_col_call(n) and n.args:
            s = _str_const(n.args[0])
            if s:
                return s
    return None


def _subscript_name(expr):
    """`df["Name"]` (or `df["Name"].cast(...)`) selects the column Name."""
    for n in ast.walk(expr):
        if isinstance(n, ast.Subscript) and _str_const(n.slice):
            return _str_const(n.slice)
    return None


def _json_path_in(expr):
    for n in ast.walk(expr):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "get_json_object":
            for a in n.args:
                s = _str_const(a)
                if s and s.startswith("$"):
                    return s
    return ""


def _extract_action_filter(tree) -> str:
    for n in ast.walk(tree):
        if isinstance(n, ast.Compare):
            has_action = any(
                isinstance(c, ast.Call) and isinstance(c.func, ast.Name)
                and c.func.id == "col" and c.args and _str_const(c.args[0]) == "action"
                for c in ast.walk(n)
            )
            if has_action:
                for cand in [n.left, *n.comparators]:
                    s = _str_const(cand)
                    if s:
                        return s
    return ""


def _extract_json_map(tree) -> dict:
    jm = {}
    for n in ast.walk(tree):
        if isinstance(n, ast.Dict):
            pairs = list(zip(n.keys, n.values))
            ks = [_str_const(k) for k, _ in pairs]
            vs = [_str_const(v) for _, v in pairs]
            if ks and all(ks) and all(vs) and any(k.startswith("$") for k in ks):
                for k, v in zip(ks, vs):
                    jm[v] = k
    for n in ast.walk(tree):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "alias":
            if n.args:
                name = _str_const(n.args[0])
                path = _json_path_in(n)
                if name and path:
                    jm[name] = path
    return jm


def _list_elements(node, names: dict, depth: int = 0):
    """The elements of a list-valued expression, or None when it cannot be told without running it:
    a list or tuple literal, a name bound to one, `a + b`, `list(x)`, and a mapping's
    `.values()` / `.keys()` (`list(COLUMN_MAPPING.values()) + ["Meta_SourceSlotId"]`)."""
    if depth > 8 or node is None:
        return None
    if isinstance(node, (ast.List, ast.Tuple)):
        return list(node.elts)
    if isinstance(node, ast.Name):
        return _list_elements(names.get(node.id), names, depth + 1)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = _list_elements(node.left, names, depth + 1), _list_elements(node.right, names, depth + 1)
        return left + right if left is not None and right is not None else None
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in {"list", "tuple"} and node.args:
        return _list_elements(node.args[0], names, depth + 1)
    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and node.func.attr in {"values", "keys"} and not node.args):
        mapping = node.func.value
        mapping = names.get(mapping.id) if isinstance(mapping, ast.Name) else mapping
        if isinstance(mapping, ast.Dict):
            return list(mapping.values if node.func.attr == "values" else mapping.keys)
    return None


def _string_value(node, names: dict, depth: int = 0):
    """The text of a SQL string as the code builds it: a literal, an f-string (each `{...}` becomes a
    placeholder identifier), `"..." + "..."`, `"...".format(...)`, or a variable holding one of these."""
    if depth > 4 or node is None:
        return None
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(part.value if isinstance(part, ast.Constant) else "kf_placeholder" for part in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = _string_value(node.left, names, depth + 1), _string_value(node.right, names, depth + 1)
        return left + right if left is not None and right is not None else None
    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "format"):
        text = _string_value(node.func.value, names, depth + 1)
        return re.sub(r"\{[^{}]*\}", "kf_placeholder", text) if text is not None else None
    if isinstance(node, ast.Name) and node.id in names:
        return _string_value(names[node.id], names, depth + 1)
    return None


def _sql_projection(text: str) -> list:
    """The output columns of a `spark.sql(...)` query as (name, type): the outermost SELECT of the
    last query in the text (the first branch of a UNION names the columns)."""
    import sqlglot
    from sqlglot import expressions as exp
    logging.getLogger("sqlglot").setLevel(logging.ERROR)
    try:   # a query sqlglot cannot parse cleanly is not read (its projection would be guesswork)
        statements = sqlglot.parse(text, dialect="databricks", error_level=sqlglot.ErrorLevel.RAISE)
    except Exception:
        return []
    for statement in reversed([s for s in statements if s is not None]):
        query = statement.expression if isinstance(statement, exp.Create) else statement
        while isinstance(query, (exp.Union, exp.Subquery)):
            query = query.this
        if not isinstance(query, exp.Select):
            continue
        out = []
        for projection in query.expressions:
            if isinstance(projection, exp.Star) or (isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star)):
                continue
            name = projection.alias_or_name
            if not name or "kf_placeholder" in name or not re.fullmatch(r"[A-Za-z_][\w]*", name):
                continue
            inner = projection.this if isinstance(projection, exp.Alias) else projection
            kind = inner.args["to"].sql(dialect="databricks").lower() if isinstance(inner, exp.Cast) else ""
            out.append((name, kind))
        return out
    return []


def _largest_select_args(tree, env=None):
    """The arguments of the widest `.select(...)`. A list literal (`select(['EAN', ...])`) and a
    starred list variable defined in the transform or at module level (`select(*TARGET_COLUMNS)`)
    are expanded into their elements."""
    lists = dict(env or {})
    for n in ast.walk(tree):
        if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name):
            lists[n.targets[0].id] = n.value
    best, from_sql = [], False
    for n in ast.walk(tree):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "sql" and n.args:
            # spark.sql("SELECT ... AS Name, CAST(x AS T) AS Other FROM view"): the query's projection.
            text = _string_value(n.args[0], lists)
            if text and re.search(r"\bselect\b", text, re.IGNORECASE):
                args = [ast.parse(f"col({name!r}).cast({kind!r})" if kind else f"col({name!r})", mode="eval").body
                        for name, kind in _sql_projection(text)]
                if len(args) > len(best):
                    best, from_sql = args, True
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "selectExpr":
            # SQL expressions: the output is named after `as`, else after the last part of a reference.
            args = []
            for a in n.args:
                for text in ([_str_const(e) for e in _list_elements(a.value if isinstance(a, ast.Starred) else a, lists) or []]
                             if isinstance(a, ast.Starred) or isinstance(a, (ast.List, ast.Tuple)) else [_str_const(a)]):
                    if not text or text.strip() == "*":
                        continue
                    alias = re.search(r"\s+as\s+`?([A-Za-z_][\w]*)`?\s*$", text, re.IGNORECASE)
                    name = alias.group(1) if alias else text.strip().strip("`").rsplit(".", 1)[-1]
                    if re.fullmatch(r"[A-Za-z_][\w]*", name):
                        args.append(ast.Constant(value=name))
            if len(args) > len(best):
                best = args
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "select":
            args = []
            for a in n.args:
                if isinstance(a, ast.Starred):
                    args.extend(_list_elements(a.value, lists) or [])
                elif isinstance(a, (ast.List, ast.Tuple)):
                    args.extend(a.elts)
                elif _str_const(a) != "*":
                    args.append(a)
            # A DataFrame projection as wide as a SQL query's is the later, outer step.
            if len(args) > len(best) or (from_sql and args and len(args) == len(best)):
                best, from_sql = args, False
    return best


def _expr_map(tree, source: str) -> dict:
    em = {}
    for n in ast.walk(tree):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "withColumn":
            if len(n.args) >= 2:
                name = _str_const(n.args[0])
                if name:
                    em[name] = ast.get_source_segment(source, n.args[1]) or ""
    return em


def _withcolumn_columns(tree, source: str) -> list:
    """Literal-name `withColumn('X', expr)` outputs as (name, cast_type, expr_source). Captures columns
    added without a projecting .select() (e.g. Braze slot/submission); loop-variable names are skipped
    (not string constants), which is why the Braze cast loop contributes nothing here."""
    out = []
    for n in ast.walk(tree):
        if (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                and n.func.attr == "withColumn" and len(n.args) >= 2):
            name = _str_const(n.args[0])
            if not name:
                continue
            # The outermost call decides the type: to_date(col("x").cast("string")) is a date. A cast
            # anywhere inside the expression is the fallback when the outer call says nothing.
            typ = _expression_type(n.args[1], {}) or _alias_and_type(n.args[1])[1]
            typ = "" if typ == "null" else typ
            expr = ast.get_source_segment(source, n.args[1]) or ""
            out.append((name, typ, expr))
    return out


_TRIVIAL_HINT = ("/", "*", "+", "-", "when(", "lit(", "regexp", "substr", "to_date", "to_timestamp",
                 "from_unixtime", "concat", "expr(", "get_json_object", "date_format", "from_json")


def _is_nontrivial(expr_text: str) -> bool:
    return any(h in expr_text for h in _TRIVIAL_HINT)


def _is_file(path: Path) -> bool:
    """Whether `path` is a file, treating a path the file system rejects as absent.

    Looking up an imported module walks up every parent folder of the transform. On a Unity Catalog
    Volume, a lookup at the top of the mount (`/Volumes/typing.py`) raises EINVAL instead of
    answering "no such file"."""
    try:
        return path.is_file()
    except OSError:
        return False


def _local_imports(module_path: str) -> list[str]:
    """Local modules a transform imports with `from package.module import Name`.

    The code-authoritative derivation reads class constants from these modules and accepts only
    files the run approved, so each one travels with the transform as an implementation file. A
    module is found where the derivation looks for it: under a parent folder of the transform."""
    try:
        tree = ast.parse(Path(module_path).read_text())
    except (OSError, SyntaxError, ValueError):
        return []
    found = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.ImportFrom) or not node.module:
            continue
        relative = Path(*node.module.split(".")).with_suffix(".py")
        candidate = next((parent / relative for parent in Path(module_path).parents
                          if _is_file(parent / relative)), None)
        if candidate is not None and str(candidate) != str(module_path):
            found.append(str(candidate))
    return list(dict.fromkeys(found))


def _local_imports_closure(module_path: str, limit: int = 40) -> list[str]:
    """Local modules a transform imports, and the local modules those import in turn: a helper the
    transform imports may read its constants from another module, and the derivation accepts
    only files the run approved."""
    found, queue = [], list(_local_imports(module_path))
    while queue and len(found) < limit:
        path = queue.pop(0)
        if path in found or path == module_path:
            continue
        found.append(path)
        queue.extend(_local_imports(path))
    return found


def _class_scope(tree, class_names, args=None) -> ast.AST:
    """The named transform classes of a module, or the whole module when none is named or found.

    One module often holds a class per table (CitrusAd's `DimCampaign`, `DimProduct`, ...). Reading
    the whole module gives every pipeline that uses it the same largest projection, so a pipeline
    is analysed through the class its `transformation:` names."""
    wanted = {name for name in class_names if name}
    classes = [node for node in tree.body
               if isinstance(node, (ast.ClassDef, ast.FunctionDef)) and node.name in wanted]
    if not classes:
        return tree
    # A class often hands its projection to a module-level helper (`clean_df(df)`); keep every
    # function it reaches, directly or through another helper. A transform may also pick its
    # function from a dispatch table keyed by an argument the yml passes
    # (`{'SFUK': dataframe_sfuk, 'BQUK': dataframe_bquk}[banner]`): only the branch the yml's
    # arguments select is followed, or every branch when none matches.
    functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    values = {str(value).casefold() for value in (args or {}).values()}
    scope, pending = list(classes), list(classes)

    def reach(name):
        if name in functions and functions[name] not in scope:
            scope.append(functions[name])
            pending.append(functions[name])

    while pending:
        for node in ast.walk(pending.pop()):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                reach(node.func.id)
            elif isinstance(node, ast.Dict) and node.values and all(
                    isinstance(value, ast.Name) and value.id in functions for value in node.values):
                keys = [str(_str_const(key) or "").casefold() for key in node.keys]
                chosen = [value.id for key, value in zip(keys, node.values) if key and key in values]
                for name in chosen or [value.id for value in node.values]:
                    reach(name)
    return ast.Module(body=scope, type_ignores=[])


def _struct_schema(scope, lines: dict | None = None) -> dict:
    """Output types a transform declares as `StructType([StructField("Name", XType(), ...)])`."""
    types = {}
    for node in ast.walk(scope):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == "StructField" and len(node.args) >= 2):
            name = _str_const(node.args[0])
            kind = node.args[1].func if isinstance(node.args[1], ast.Call) else node.args[1]
            kind = kind.id if isinstance(kind, ast.Name) else kind.attr if isinstance(kind, ast.Attribute) else ""
            if name and name not in types:
                types[name] = canonical_type(kind)   # `DecimalType(38, 9)` -> decimal
                if lines is not None:
                    lines[name] = node.lineno
    return types


_EXPRESSION_TYPES = {
    "to_date": "date", "current_date": "date", "to_timestamp": "timestamp",
    "current_timestamp": "timestamp", "from_unixtime": "string", "date_format": "string",
    "xxhash64": "bigint", "concat": "string", "concat_ws": "string", "upper": "string",
    "lower": "string", "trim": "string", "regexp_replace": "string", "substring": "string",
    "md5": "string", "sha2": "string", "to_json": "string",
}


def _expression_type(node, assignments: dict, depth: int = 0) -> str:
    """The type a column expression produces on the data path, or "" when the code does not show it.

    An explicit cast wins; a literal, a when/otherwise chain whose branches agree, or a function of
    known result type comes next. A name bound earlier in the transform is followed, up to a few
    names deep so a self-referencing assignment cannot loop."""
    if depth > 4 or node is None:
        return ""
    if isinstance(node, ast.Name) and node.id in assignments:
        return _expression_type(assignments[node.id], assignments, depth + 1)
    if not isinstance(node, ast.Call):
        return ""
    func = node.func
    name = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else ""
    if name == "alias" and isinstance(func, ast.Attribute):
        return _expression_type(func.value, assignments, depth)
    if name in ("cast", "astype") and node.args:
        target = node.args[0]
        target = target.func if isinstance(target, ast.Call) else target
        kind = (target.id if isinstance(target, ast.Name) else target.attr if isinstance(target, ast.Attribute)
                else _str_const(target) or "")
        return canonical_type(kind)
    if name == "lit" and node.args and isinstance(node.args[0], ast.Constant):
        value = node.args[0].value
        if value is None:
            return "null"   # fits any type; a when/otherwise chain ignores it
        return ("boolean" if isinstance(value, bool) else "integer" if isinstance(value, int)
                else "double" if isinstance(value, float) else "string" if isinstance(value, str) else "")
    if name in ("when", "otherwise"):
        branches = [node.args[-1]] if node.args else []
        receiver = func.value if isinstance(func, ast.Attribute) else None
        kinds = {_expression_type(branch, assignments, depth) for branch in branches}
        if receiver is not None:
            kinds.add(_expression_type(receiver, assignments, depth))
        kinds.discard("null")
        return kinds.pop() if len(kinds) == 1 else ("null" if not kinds else "")
    return canonical_type(_EXPRESSION_TYPES.get(name, ""))


def _produced_types(scope) -> dict:
    """Types of the columns a transform builds with `withColumn("X", expr)` on its data path."""
    assignments = {target.id: node.value for node in ast.walk(scope) if isinstance(node, ast.Assign)
                   for target in node.targets if isinstance(target, ast.Name)}
    produced = {}
    for node in ast.walk(scope):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "withColumn" and len(node.args) >= 2):
            name, kind = _str_const(node.args[0]), _expression_type(node.args[1], assignments)
            if name and kind and kind != "null":
                produced[name] = kind
    return produced


_MODULE_ENV_IN_PROGRESS = set()


@lru_cache(maxsize=None)
def _module_env(module_path: str, repo_roots: tuple) -> dict:
    """A file's module-level names: assigned values and functions, plus the names it imports from
    local modules (`from pkg.mod import name` and `from pkg.mod import *`)."""
    key = os.path.abspath(module_path)
    if key in _MODULE_ENV_IN_PROGRESS:
        return {}
    _MODULE_ENV_IN_PROGRESS.add(key)
    try:
        try:
            tree = ast.parse(Path(module_path).read_text())
        except (OSError, SyntaxError, ValueError):
            return {}
        env = {}
        for node in tree.body:
            if isinstance(node, ast.ImportFrom) and node.module:
                path, _by_name = _resolve_module(node.module, list(repo_roots))
                if not path or os.path.abspath(path) == key:
                    continue
                imported = _module_env(path, repo_roots)
                for alias in node.names:
                    if alias.name == "*":
                        for name, value in imported.items():
                            env.setdefault(name, value)
                    elif alias.name in imported:
                        env[alias.asname or alias.name] = imported[alias.name]
        for node in tree.body:
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                env[node.targets[0].id] = node.value
            elif isinstance(node, ast.FunctionDef):
                env[node.name] = node
        return env
    finally:
        _MODULE_ENV_IN_PROGRESS.discard(key)


def _declared_type(name: str, length=None, precision=None) -> str:
    if name == "JsonObject":
        return "string"
    if name == "DecimalType" and length is not None:
        return f"decimal({length},{precision or 0})"
    return canonical_type(name)


def _constant(node):
    return node.value if isinstance(node, ast.Constant) else None


def _declared_table(node) -> list[tuple[str, str, str]] | None:
    """Columns a module declares as data, as (name, type, source field).

    Two shapes are recognised: a list of `ColumnSpecification(source, target, type, nullable,
    length, precision)` (CKB, JRNI, MagentoSFFR, Forsta), and a mapping
    `{'source_field': ('OutputName', Type), ...}` (BazaarVoice, OpenWeatherMap)."""
    if isinstance(node, (ast.List, ast.Tuple)) and node.elts and all(isinstance(e, ast.Call) for e in node.elts):
        columns = []
        for call in node.elts:
            function = call.func.id if isinstance(call.func, ast.Name) else (
                call.func.attr if isinstance(call.func, ast.Attribute) else "")
            if not function.endswith("ColumnSpecification") or len(call.args) < 3:
                return None
            keywords = {keyword.arg: _constant(keyword.value) for keyword in call.keywords}
            length = keywords.get("target_data_length", _constant(call.args[4]) if len(call.args) > 4 else None)
            precision = keywords.get("target_data_precision", _constant(call.args[5]) if len(call.args) > 5 else None)
            target = _str_const(call.args[1])
            if target:
                columns.append((target, _declared_type(str(_str_const(call.args[2]) or ""), length, precision),
                                str(_str_const(call.args[0]) or "")))
        return columns or None
    if (isinstance(node, ast.Dict) and node.values and all(
            isinstance(value, ast.Tuple) and value.elts and _str_const(value.elts[0]) for value in node.values)):
        columns = []
        for key, value in zip(node.keys, node.values):
            kind = ""
            if len(value.elts) > 1:
                reference = value.elts[1].func if isinstance(value.elts[1], ast.Call) else value.elts[1]
                kind = canonical_type(reference.id if isinstance(reference, ast.Name) else
                                      reference.attr if isinstance(reference, ast.Attribute) else "")
            columns.append((_str_const(value.elts[0]), kind, str(_str_const(key) or "")))
        return columns
    return None


def _declared_columns(scope, env: dict) -> list[tuple[str, str, str]]:
    """Columns from every declared column table the transform's code path refers to."""
    columns, tables = [], set()
    for node in ast.walk(scope):
        if (isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and node.id in env
                and node.id not in tables and not isinstance(env[node.id], ast.FunctionDef)):
            table = _declared_table(env[node.id])
            if table:
                tables.add(node.id)
                columns += table
    unique = {}
    for name, kind, source in columns:
        unique.setdefault(name, (name, kind, source))
    return list(unique.values())


def _select_helper_meta_columns(scope, env: dict) -> list[str]:
    """Meta_ columns named in a function the code calls with a declared column table, in order."""
    found = []
    for node in ast.walk(scope):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and isinstance(env.get(node.func.id), ast.FunctionDef)):
            continue
        if not any(isinstance(arg, ast.Name) and arg.id in env and _declared_table(env[arg.id])
                   for arg in node.args):
            continue
        for inner in ast.walk(env[node.func.id]):
            name = _str_const(inner) if isinstance(inner, ast.Constant) else None
            if name and re.fullmatch(r"Meta_\w+", name) and name not in found:
                found.append(name)
    return found


def extract_python(source: str, class_names=(), args=None, module_path=None, repo_roots=()) -> dict:
    tree = _class_scope(ast.parse(source), class_names, args)
    env = _module_env(module_path, tuple(repo_roots)) if module_path else {}
    action_filter = _extract_action_filter(tree)
    json_map = _extract_json_map(tree)
    expr_map = _expr_map(tree, source)
    select_args = _largest_select_args(tree, env)
    declared_lines = {}
    declared = _struct_schema(tree, declared_lines)
    produced = _produced_types(tree)
    if len(declared) > len(select_args):
        # A transform that projects through a variable (`.select(*final_columns)`) still declares its
        # output as a StructType; that declared schema is the projection.
        select_args = [ast.Constant(value=name) for name in declared]
    columns, seen = [], set()
    for arg in select_args:
        name, typ = _alias_and_type(arg)
        if name is None:
            name = _first_col_name(arg) or _str_const(arg) or _subscript_name(arg)   # `.select("Name", df["Name"])`
            if name and "." in name and not name.startswith("`"):
                # Spark names an unaliased qualified reference after its last part:
                # col("ADDRC_DELI_SERVT.Meta_SourceSlotId") is the column Meta_SourceSlotId.
                name = name.rsplit(".", 1)[1]
        if not name or name in seen:
            continue
        seen.add(name)
        expr = expr_map.get(name, "")
        columns.append(CodeColumn(
            source_field=json_map.get(name, ""),
            bronze_field=name,
            bronze_type=canonical_type(typ) or produced.get(name) or declared.get(name, ""),
            transform_expr=expr if _is_nontrivial(expr) else "",
        ))
    if columns and all(column.bronze_field.startswith("Meta_") for column in columns):
        # A projection of only the Meta_ columns (`select(*meta_columns)`) is not the table's.
        columns, seen = [], set()
    # What the returned dataframe holds, followed through the transform: a withColumn added after the
    # projection is written when it is still there. When the transform returns several dataframes,
    # only what every one of them holds is the pipeline's.
    try:
        traced_outputs = [{column.bronze_field for column in traced} for traced, _ in extract_outputs(
            source, class_names, module_path=module_path, repo_roots=repo_roots).values()]
    except (SyntaxError, ValueError, RecursionError):
        traced_outputs = []
    returned = set.intersection(*traced_outputs) if traced_outputs else set()
    local_env = dict(env or {})
    for node in ast.walk(tree):
        if (isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
                and isinstance(node.value, (ast.Dict, ast.List, ast.Tuple))):
            local_env[node.targets[0].id] = node.value   # a table defined inside the transform itself
    declared_columns = _declared_columns(tree, local_env)
    projected = sum(1 for column in columns if not column.bronze_field.startswith("Meta_"))
    if declared_columns and projected * 2 < len(declared_columns):
        # Only when the readable projection is missing or covers less than half of the table: a
        # declared table fills that gap and never overrides a projection the code spells out.
        # The transform builds its columns from a declared table (a ColumnSpecification list or a
        # source-to-(name, type) mapping) in a loop the projection cannot show. The table is the
        # projection; constant columns added around it (Banner, SubBanner) and the Meta_ columns of
        # the select stay.
        kept = [column for column in columns if column.bronze_field.startswith("Meta_")]
        # A helper the table is handed to (JRNI's construct_select_statement) may append the Meta_
        # columns to the select it builds; those are the select's too.
        for name in _select_helper_meta_columns(tree, local_env):
            if name not in {column.bronze_field for column in kept}:
                kept.append(CodeColumn(source_field="", bronze_field=name, bronze_type="", transform_expr=""))
        columns = [CodeColumn(source_field=field, bronze_field=name, bronze_type=kind, transform_expr="")
                   for name, kind, field in declared_columns]
        names = {column.bronze_field for column in columns}
        # Columns derived after the table's projection (RecordDate from the slot, Min/Max split out
        # of a range) are written too: keep a withColumn the returned dataframe still holds.
        for name, typ, expr in _withcolumn_columns(tree, source):
            if name not in names and not name.startswith("Meta_") and (
                    name in returned or expr.replace(" ", "").startswith(("lit(", "F.lit(", "f.lit("))):
                names.add(name)
                columns.append(CodeColumn(source_field="", bronze_field=name, bronze_type=canonical_type(typ),
                                          transform_expr=expr))
        columns += [column for column in kept if column.bronze_field not in names]
        seen = {column.bronze_field for column in columns}
    elif seen:
        # A projection the code spells out (Shipping_Method's select) is followed by columns added to
        # its result (CreatedDate); those the returned dataframe holds are written too.
        for name, typ, expr in _withcolumn_columns(tree, source):
            if name in returned and name not in seen and not name.startswith("Meta_"):
                seen.add(name)
                columns.append(CodeColumn(source_field=json_map.get(name, ""), bronze_field=name,
                                          bronze_type=canonical_type(typ),
                                          transform_expr=expr if _is_nontrivial(expr) else ""))
    # Columns added via literal-name withColumn without a projecting select (e.g. Braze
    # slot/submission). Guarded to `not seen` so select-based modules (Synerise) never leak
    # intermediate withColumn columns. Meta_* stay internal.
    if not seen:
        for name, typ, expr in _withcolumn_columns(tree, source):
            if name in seen or name.startswith("Meta_"):
                continue
            seen.add(name)
            columns.append(CodeColumn(
                source_field=json_map.get(name, ""),
                bronze_field=name,
                bronze_type=canonical_type(typ),
                transform_expr=expr if _is_nontrivial(expr) else "",
            ))
    # The empty-input schema should describe what the data path writes; when it does not, the table
    # changes type on a load with no source rows.
    conflicts = [(column.bronze_field, produced[column.bronze_field], declared[column.bronze_field],
                  declared_lines.get(column.bronze_field))
                 for column in columns
                 if column.bronze_field in produced and declared.get(column.bronze_field)
                 and declared[column.bronze_field] != produced[column.bronze_field]]
    return {"action_filter": action_filter, "columns": columns, "json_map": json_map,
            "schema_conflicts": conflicts}


# --- Multi-output pipelines: a yml with `targets:` naming several dataframes (dfName) writes one
# table per dataframe. Each output's columns are read by following that dataframe back through the
# transform: its assignments, the DataFrame steps applied to it and the helper functions it is built
# in, down to the projection that names its columns. ---

_FRAME_PASSTHROUGH = {
    "filter", "where", "distinct", "dropDuplicates", "drop_duplicates", "cache", "persist", "unpersist",
    "repartition", "coalesce", "orderBy", "sort", "sortWithinPartitions", "alias", "limit", "union",
    "unionByName", "unionAll", "join", "crossJoin", "fillna", "dropna", "checkpoint", "localCheckpoint",
    "hint", "transform", "sample", "dropDuplicatesWithinWatermark", "replace", "withWatermark",
}


def _function_index(module_path: str | None, tree) -> dict:
    """Module-level functions of the transform and of the local modules it imports, by name."""
    functions = {}
    for path in reversed(_local_imports(module_path) if module_path else []):
        try:
            functions.update({node.name: node for node in ast.parse(Path(path).read_text()).body
                              if isinstance(node, ast.FunctionDef)})
        except (OSError, SyntaxError, ValueError):
            continue
    functions.update({node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)})
    return functions


def _assignments(scope) -> list:
    """(line, name, value) of every plain `name = value` in a function, in source order."""
    found = []
    for node in ast.walk(scope):
        if not (isinstance(node, ast.Assign) and len(node.targets) == 1):
            continue
        target = node.targets[0]
        if isinstance(target, ast.Name):
            found.append((node.lineno, target.id, node.value))
        elif isinstance(target, ast.Tuple):
            # `a, b = build(df)`: each name is one element of what the call returns.
            for index, element in enumerate(target.elts):
                if isinstance(element, ast.Name):
                    value = (node.value.elts[index] if isinstance(node.value, ast.Tuple) and index < len(node.value.elts)
                             else ast.Subscript(value=node.value, slice=ast.Constant(value=index), ctx=ast.Load()))
                    found.append((node.lineno, element.id, value))
    return sorted(found, key=lambda item: item[0])


def _column_table(node, names: dict):
    """A list of tuples whose first element is a column name (`[('SiteCode', StringType(), 'path'), ...]`)
    as (name, type) pairs, else None."""
    value = names.get(node.id) if isinstance(node, ast.Name) else node
    if not isinstance(value, (ast.List, ast.Tuple)) or not value.elts:
        return None
    out = []
    for element in value.elts:
        if not (isinstance(element, ast.Tuple) and element.elts and _str_const(element.elts[0])):
            return None
        kind = next((_type_name(part) for part in element.elts[1:] if isinstance(part, ast.Call)), "")
        out.append((_str_const(element.elts[0]), canonical_type(kind)))
    return out


def _projection_columns(call, names: dict) -> list:
    """(name, type) of what one select / selectExpr / spark.sql call outputs."""
    args = _largest_select_args(ast.Module(body=[ast.Expr(value=call)], type_ignores=[]), names)
    out = []
    for arg in args:
        name, kind = _alias_and_type(arg)
        if name is None:
            name = _first_col_name(arg) or _str_const(arg) or _subscript_name(arg)
            if name and "." in name and not name.startswith("`"):
                name = name.rsplit(".", 1)[1]
        if name:
            out.append((name, canonical_type(kind)))
    return out


_UNKNOWN_COLUMNS = ("*", "")   # stands for the columns of a dataframe the reader cannot follow


def _frame_columns(node, scope, functions: dict, names: dict, line: int, depth: int = 0, bindings=None,
                   element=None):
    """(name, type) columns of the dataframe an expression evaluates to, or None when they cannot be
    followed. An input dataframe the transform receives counts as no columns."""
    if depth > 300 or node is None:
        return None
    if isinstance(node, ast.Name):
        earlier = [value for at, name, value in _assignments(scope) if name == node.id and at < line]
        if not earlier:
            if bindings and node.id in bindings:
                # A helper's dataframe parameter is the dataframe the caller passed in.
                value, outer_scope, outer_functions, outer_names, outer_line, outer_bindings = bindings[node.id]
                return _frame_columns(value, outer_scope, outer_functions, outer_names, outer_line, depth + 1,
                                      bindings=outer_bindings)
            return [_UNKNOWN_COLUMNS]
        at = max(at for at, name, value in _assignments(scope) if name == node.id and at < line)
        return _frame_columns(earlier[-1], scope, functions, names, at, depth + 1, bindings=bindings)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        method = node.func.attr
        if method in {"select", "selectExpr", "sql"}:
            columns = _projection_columns(node, names)
            return columns or None
        if method == "agg":
            # df.groupBy("A", "B").agg(f.sum("X").alias("Total")): the grouping columns, then the aggregates.
            grouping = next((call for call in _walk_chain_for(node.func.value, "groupBy")), None)
            keys = [(name, "") for name in (_str_const(arg) or _first_col_name(arg) for arg in (grouping.args if grouping else []))
                    if name]
            return keys + [column for column in _projection_columns(
                ast.Call(func=ast.Attribute(value=ast.Name(id="df"), attr="select"), args=node.args, keywords=[]), names)]
        if method in {"drop", "withColumn", "withColumnRenamed", "withColumns"} or method in _FRAME_PASSTHROUGH:
            base = _frame_columns(node.func.value, scope, functions, names, line, depth + 1, bindings=bindings)
            if base is None:
                base = [_UNKNOWN_COLUMNS]   # built where it cannot be followed (a parser, a reader)
            if method == "drop":
                dropped = {_str_const(arg) for arg in node.args}
                return [column for column in base if column[0] not in dropped]
            if method == "withColumn" and node.args and _str_const(node.args[0]):
                name = _str_const(node.args[0])
                kind = next((canonical_type(_type_name(c.args[0])) for c in _walk_chain_for(node.args[1], "cast")
                             if c.args), "") if len(node.args) > 1 else ""
                return [column for column in base if column[0] != name] + [(name, kind)]
            if method == "withColumnRenamed" and len(node.args) >= 2:
                old, new = _str_const(node.args[0]), _str_const(node.args[1])
                return [(new if column[0] == old else column[0], column[1]) for column in base]
            return base
        return None
    if (isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Constant) and isinstance(node.slice.value, int)
            and isinstance(node.value, ast.Call) and isinstance(node.value.func, ast.Name)
            and node.value.func.id in functions):
        return _frame_columns(node.value, scope, functions, names, line, depth + 1, bindings=bindings,
                              element=node.slice.value)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
        arguments = list(node.args) + [keyword.value for keyword in node.keywords]
        tables = [table for table in (_column_table(arg, names) for arg in arguments) if table]
        frames = [arg for arg in arguments if not _column_table(arg, names)]
        if tables:
            # A mapping helper (`map_columns(df, [('Name', Type(), 'source.path'), ...])`) adds the
            # table's columns to the dataframe it is given.
            base = (_frame_columns(frames[0], scope, functions, names, line, depth + 1, bindings=bindings)
                    if frames else []) or [_UNKNOWN_COLUMNS]
            added = [column for table in tables for column in table]
            seen = {name for name, _ in added}
            return [column for column in (base or []) if column[0] not in seen] + list(dict.fromkeys(added))
        function = functions.get(node.func.id)
        if function is not None:
            returns = [n for n in ast.walk(function) if isinstance(n, ast.Return) and n.value is not None]
            if returns:
                local = dict(names)
                # Bind the function's parameters to what the call passes (a mapping table, say).
                params = [a.arg for a in function.args.args]
                bound = dict(zip(params, node.args))
                bound.update({keyword.arg: keyword.value for keyword in node.keywords if keyword.arg})
                for param, value in bound.items():
                    local[param] = names.get(value.id, value) if isinstance(value, ast.Name) else value
                local.update({name: value for _, name, value in _assignments(function)})
                last = max(returns, key=lambda n: n.lineno)
                value = last.value
                if element is not None:
                    if not (isinstance(value, ast.Tuple) and element < len(value.elts)):
                        return None
                    value = value.elts[element]
                frame_bindings = {param: (value, scope, functions, names, line, None)
                                  for param, value in bound.items()}
                if bindings:
                    frame_bindings = {param: (value, scope, functions, names, line, bindings)
                                      for param, value in bound.items()}
                return _frame_columns(value, function, functions, local, last.lineno, depth + 1,
                                      bindings=frame_bindings)
    return None


def extract_outputs(source: str, class_names=(), module_path=None, repo_roots=()) -> dict:
    """{key the transform returns: ([CodeColumn], partial)} for each dataframe it returns in a dict,
    where its columns can be followed; partial means part of it was built where the reader cannot
    follow (an input or a parser), so only the columns added after that are known. The key `None`
    stands for `self.get_df_name()`."""
    module = ast.parse(source)
    env = _module_env(module_path, tuple(repo_roots)) if module_path else {}
    functions = _function_index(module_path, module)
    wanted = {name for name in class_names if name}
    methods = [item for node in module.body if isinstance(node, ast.ClassDef) and (not wanted or node.name in wanted)
               for item in node.body if isinstance(item, ast.FunctionDef) and item.name == "transform"]
    outputs = {}
    for method in methods:
        names = dict(env)
        names.update({name: value for _, name, value in _assignments(method)})
        default_names = {name for _, name, value in _assignments(method)
                         if isinstance(value, ast.Call) and isinstance(value.func, ast.Attribute)
                         and value.func.attr == "get_df_name"}
        for ret in (n for n in ast.walk(method) if isinstance(n, ast.Return) and isinstance(n.value, ast.Dict)):
            for key, value in zip(ret.value.keys, ret.value.values):
                label = _str_const(key)
                if label is None and isinstance(key, ast.Name) and key.id in default_names:
                    label = None
                elif label is None:
                    continue
                columns = _frame_columns(value, method, functions, names, ret.lineno) or []
                partial = _UNKNOWN_COLUMNS in columns
                unique = [(name, kind) for name, kind in dict(columns).items() if name != "*"]
                if unique:
                    outputs[label] = ([CodeColumn(source_field="", bronze_field=name, bronze_type=kind, transform_expr="")
                                       for name, kind in unique], partial)
    return outputs


def _extract_joins(source: str) -> list:
    tree = ast.parse(source)
    joins = []
    for n in ast.walk(tree):
        if not (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)):
            continue
        attr = n.func.attr
        if attr == "join":
            how = "inner"
            for kw in n.keywords:
                if kw.arg == "how":
                    s = _str_const(kw.value)
                    if s:
                        how = s
            if len(n.args) >= 3:
                s = _str_const(n.args[2])
                if s:
                    how = s
            cond = ast.get_source_segment(source, n.args[1]) if len(n.args) >= 2 else ""
            aliases = []
            if n.args:
                for c in _walk_chain_for(n.args[0], "alias"):
                    if c.args:
                        s = _str_const(c.args[0])
                        if s:
                            aliases.append(s)
            joins.append(CodeJoin(join_type=_norm_join_type(how), condition=cond or "", aliases=aliases))
        elif attr in ("unionByName", "union"):
            joins.append(CodeJoin(join_type="union", condition="", aliases=[]))
    return joins


# --- extract_code: merge yml + referenced Python ---

def _as_roots(repo):
    """repo may be a single path (str) or a list of repo roots. Normalise to a list of roots.
    Referenced transform modules can live in a different repo than the pipeline yml (e.g. a Security
    repo separate from the Ingestion repo), so resolution searches every root."""
    return [repo] if isinstance(repo, str) else list(repo)


def _relpath_multi(path, repo) -> str:
    """Repo-relative path against whichever root contains it (falls back to the first root)."""
    ap = os.path.abspath(path)
    roots = _as_roots(repo)
    for root in roots:
        ar = os.path.abspath(root)
        if ap == ar or ap.startswith(ar + os.sep):
            return os.path.relpath(ap, ar)
    return os.path.relpath(path, roots[0]) if roots else str(path)


def _repo_files(root: str) -> tuple[str, ...]:
    """Every file under a repository root, listed once and reused while the root is unchanged.

    Each lookup used to walk the whole tree again; on a Unity Catalog Volume every directory listing
    goes through FUSE, so one run re-listed thousands of folders per spec and took 40+ minutes."""
    try:
        stamp = os.stat(root).st_mtime_ns
    except OSError:
        stamp = 0
    return _repo_files_listed(root, stamp)


@lru_cache(maxsize=None)
def _repo_files_listed(root: str, stamp: int) -> tuple[str, ...]:
    files = []
    for directory, folders, names in os.walk(root):
        folders[:] = sorted(folder for folder in folders if folder not in {".git", "__pycache__", "node_modules"})
        files.extend(os.path.join(directory, name) for name in names)
    return tuple(sorted(files))


def _find_files(root, pattern: str) -> list[Path]:
    """Files under `root` whose name matches `pattern`, from the run's repository index."""
    import fnmatch
    return [Path(path) for path in _repo_files(os.path.abspath(str(root)))
            if fnmatch.fnmatchcase(os.path.basename(path), pattern)]


@lru_cache(maxsize=None)
def _resolve_module_path_cached(module: str, roots: tuple[str, ...]) -> tuple[str | None, bool]:
    """A module's file, and whether only its file name matched.

    Code copied without its package folders still resolves when exactly one file has the name; the
    match is flagged so a report can ask the reviewer to confirm it is the intended module."""
    rel = module.replace(".", "/") + ".py"
    base = module.split(".")[-1] + ".py"
    named = []
    for root in roots:
        for p in _find_files(root, base):
            if str(p).replace(os.sep, "/").endswith(rel):
                return str(p), False
            named.append(str(p))
    return (named[0], True) if len(set(named)) == 1 else (None, False)


def _resolve_module(module: str, repo_root) -> tuple[str | None, bool]:
    return _resolve_module_path_cached(module, tuple(os.path.abspath(root) for root in _as_roots(repo_root)))


def _resolve_module_path(module: str, repo_root):
    return _resolve_module(module, repo_root)[0]


def _resolve_pinned_yml(path, repo):
    """Resolve a pin to one `.pipeline.yml`, exactly as written wherever possible.

    A pin may be the `.pipeline.yml` itself or the `.py` transform. It is tried as given, then
    relative to each `--repo` root, then as the end of a pipeline's path (so
    `src/databricks/configs/...` works wherever the repository starts). Only when none of those
    exists does the file name decide, and then only when exactly one pipeline has it: two
    pipelines can share a name (`target/dimensions/dim_banner` and `source/StaticSource/dim_banner`),
    and taking either silently pins the wrong one. A pin not used exactly as written is reported.
    Returns None (caller warns) when nothing resolves or the name is ambiguous, so a bad pin never
    silently falls back to auto-discovery."""
    p = str(path)
    stem = os.path.basename(p)
    for suf in (".pipeline.yml", ".py"):
        if stem.endswith(suf):
            stem = stem[: -len(suf)]
            break
    target = stem + ".pipeline.yml"
    relative = p if p.endswith(".pipeline.yml") else os.path.join(os.path.dirname(p), target)
    if p.endswith(".pipeline.yml") and os.path.isfile(p):
        return p
    roots = _as_roots(repo)
    for root in roots:
        candidate = os.path.join(root, relative)
        if os.path.isfile(candidate):
            return candidate
    tail = "/" + relative.replace(os.sep, "/").lstrip("./")
    if os.path.dirname(relative):
        by_tail = [str(hit) for root in roots for hit in _find_files(root, target)
                   if str(hit).replace(os.sep, "/").endswith(tail)]
        if len(by_tail) == 1:
            return by_tail[0]
    by_name = list(dict.fromkeys(str(hit) for root in roots for hit in _find_files(root, target)))
    if len(by_name) == 1:
        print(f"pin {p!r} not found as written; using the only pipeline with that file name: {by_name[0]}",
              file=sys.stderr)
        return by_name[0]
    if len(by_name) > 1:
        print(f"pin {p!r} not found as written and {len(by_name)} pipelines share its file name; give the "
              f"path relative to --repo or an absolute path:\n  " + "\n  ".join(by_name), file=sys.stderr)
    return None


def _yaml_load(text: str) -> dict:
    """Parse pipeline yml that may carry unknown tags (e.g. !include) without raising."""
    import yaml

    class _TolerantLoader(yaml.SafeLoader):
        pass

    def _keep(loader, _tag_suffix, node):
        if isinstance(node, yaml.ScalarNode):
            return loader.construct_scalar(node)
        if isinstance(node, yaml.SequenceNode):
            return loader.construct_sequence(node)
        return loader.construct_mapping(node)

    _TolerantLoader.add_multi_constructor("!", _keep)
    return yaml.load(text, Loader=_TolerantLoader) or {}


def _extract_sources(data) -> list:
    out = []
    srcs = data.get("sources") or {}
    if isinstance(srcs, dict):
        for key, val in srcs.items():
            path = str((val or {}).get("pipeline") or "") if isinstance(val, dict) else ""
            base = os.path.basename(path).replace(".pipeline.yml", "").replace(".yml", "") if path else ""
            out.append(base or str(key))
    return out


def _with_outputs(code: CodeTable, p: dict, traced: dict, code_is_target: bool = False) -> CodeTable:
    """Give a pipeline that writes several different dataframes one CodeTable per output. An output
    takes the columns its dataframe is built with, else its own target schema; an output whose
    columns cannot be followed is left out (the pipeline's own reading still covers it)."""
    targets = p.get("targets") or []
    if len({df for _, df, _, _ in targets}) < 2:
        return code
    declared = bool(p.get("schema_types")) and code_is_target
    for key, df_name, location, schema in targets:
        own = [CodeColumn(source_field="", bronze_field=name, bronze_type=kind, transform_expr="")
               for name, kind in schema.items()]
        found, partial = traced.get(df_name) or ([], False)
        if own or declared:
            # A target's declared schema stays authoritative: its own, else the pipeline's.
            columns = own or code.columns
        elif found and partial:
            # Only the columns added after an unreadable step are known; the pipeline's own reading
            # supplies the rest.
            names = {column.bronze_field for column in found}
            columns = [column for column in code.columns if column.bronze_field not in names] + found
        else:
            # An output the transform does not return separately (SAP's current-plus-history `_full`
            # table, written by a later framework step) has the pipeline's own columns.
            columns = found or code.columns
        if not columns:
            continue
        code.outputs.append(CodeTable(
            name=f"{code.name}:{key}", target_location=location or code.target_location,
            action_filter=code.action_filter, columns=[copy.copy(column) for column in columns],
            source_module_paths=list(code.source_module_paths), source_tables=list(code.source_tables),
            joins=list(code.joins), transform_classes=list(code.transform_classes),
            modules_by_name=list(code.modules_by_name), missing_modules=list(code.missing_modules),
            output_key=key))
    return code


def _code_choices(code: CodeTable) -> list:
    """The tables a pipeline can be paired as: each of its outputs, or the pipeline itself."""
    return list(code.outputs) or [code]


def _best_output(code: CodeTable, wanted: set) -> CodeTable:
    """The output of a multi-output pipeline whose columns best match the names a spec wants."""
    choices = _code_choices(code)
    if len(choices) == 1 or not wanted:
        return choices[0]
    return max(choices, key=lambda table: _jaccard(wanted, _pairing_names(c.bronze_field for c in table.columns)))


@lru_cache(maxsize=None)
def _extract_code_cached(yml_path: str, repo_roots: tuple[str, ...]) -> CodeTable:
    with open(yml_path) as fh:
        data = _yaml_load(fh.read())
    p = parse_yml(data)
    orientation = str(data.get("orientation", "")).lower()

    module_paths, py_columns, joins, action_filter, conflicts, by_name = [yml_path], [], [], "", [], []
    output_columns = {}
    missing = []
    for mod in p["function_modules"]:
        mp, matched_by_name = _resolve_module(mod, repo_roots)
        if not mp:
            missing.append(mod)
            continue
        if matched_by_name:
            by_name.append((mod, mp))
        imports = [path for path in _local_imports_closure(mp) if path not in module_paths]
        module_paths.append(mp)
        module_paths.extend(path for path in imports if path not in module_paths)
        with open(mp) as fh:
            src = fh.read()
        ext = extract_python(src, [cls for module, cls in p["functions"] if module == mod],
                             args=p["function_args"].get(mod, {}), module_path=mp, repo_roots=repo_roots)
        action_filter = action_filter or ext["action_filter"]
        py_columns.extend(ext["columns"])
        conflicts += [(name, produced, declared, f"{os.path.basename(mp)}:{line}")
                      for name, produced, declared, line in ext["schema_conflicts"]]
        joins.extend(_extract_joins(src))
        if len({df for _, df, _, _ in p["targets"]}) > 1:
            traced = extract_outputs(src, [cls for module, cls in p["functions"] if module == mod],
                                     module_path=mp, repo_roots=repo_roots)
            for df_name, columns in traced.items():
                output_columns[df_name] = columns

    if orientation == "target" and p["schema_types"]:
        # For dimensions, schema.columns is the authoritative output schema.
        cols = {name: CodeColumn(source_field="", bronze_field=name, bronze_type=ctype, transform_expr="")
                for name, ctype in p["schema_types"].items()}
        expr_by = {c.bronze_field: c.transform_expr for c in py_columns if c.transform_expr}
        for name, c in cols.items():
            if name in expr_by:
                c.transform_expr = expr_by[name]
        return _with_outputs(CodeTable(name=p["name"], target_location=p["target_location"], action_filter=action_filter,
                         columns=list(cols.values()), source_module_paths=module_paths,
                         source_tables=_extract_sources(data), joins=joins,
                         transform_classes=p["transform_classes"], missing_modules=missing), p, output_columns, True)

    # source orientation (bronze) - unchanged behaviour
    cols = {}
    for c in py_columns:
        if c.bronze_field in cols:
            # A later transform step that types the column (a record-field step setting RecordDate
            # to a date, for example) is what the pipeline writes.
            if c.bronze_type:
                cols[c.bronze_field].bronze_type = c.bronze_type
            continue
        cols[c.bronze_field] = c
    rename_from = {to: frm for frm, to in p["renames"]}
    for name, c in cols.items():
        if not c.source_field and name in rename_from:
            c.source_field = rename_from[name]
    for frm, to in p["renames"]:
        # A rename replaces its column: the old name is gone wherever the step sits.
        renamed = cols.pop(frm, None)
        if to not in cols:
            cols[to] = CodeColumn(source_field=(renamed.source_field if renamed else "") or frm, bronze_field=to,
                                  bronze_type=(renamed.bronze_type if renamed else "") or p["schema_types"].get(frm, ""),
                                  transform_expr=renamed.transform_expr if renamed else "")
    if cols and not py_columns and not missing:
        # Only renames (and generic parse steps) touch the schema: a rename keeps every other column,
        # so the schema columns no rename names are written too (CEV CHEQUE_v1 TypeEnregistrement,
        # StaticSource dim_banner, Comerzzia BannerCode).
        renamed_from = {frm for frm, _ in p["renames"]}
        for name, kind in p["schema_types"].items():
            if name not in renamed_from and name not in cols:
                cols[name] = CodeColumn(source_field=name, bronze_field=name, bronze_type=kind, transform_expr="")
    # A landing pipeline's yml schema describes the raw source columns; its generic parse transforms
    # convert them afterwards, so the converted type is what the pipeline writes.
    for name, kind in p.get("type_casts", ()):
        if name in cols:
            cols[name].bronze_type = kind
    if not cols and not missing:
        # Nothing in the transformations creates a column (no transformations at all, or steps that
        # only filter or de-duplicate rows), so the pipeline writes the columns its schema declares.
        cols = {name: CodeColumn(source_field=name, bronze_field=name, bronze_type=kind, transform_expr="")
                for name, kind in p["schema_types"].items()}
    return _with_outputs(CodeTable(name=p["name"], target_location=p["target_location"],
                     action_filter=action_filter, columns=list(cols.values()),
                     source_module_paths=module_paths, joins=joins,
                     transform_classes=p["transform_classes"], schema_conflicts=conflicts,
                     modules_by_name=by_name, missing_modules=missing), p, output_columns)


def extract_code(yml_path: str, repo_root: str) -> CodeTable:
    roots = tuple(os.path.abspath(root) for root in _as_roots(repo_root))
    return _extract_code_cached(os.path.abspath(yml_path), roots)


# --- SQL view definitions: the served layer's code lives in CREATE VIEW ... AS SELECT, often in a
# separate repo (e.g. a Security repo of Derived views) rather than in pipeline PySpark. ---

def _view_column(proj) -> CodeColumn:
    """One SELECT projection -> CodeColumn. A bare `S.Col` (optionally aliased to a new name) is a
    passthrough/rename with no transform; anything else (function, CASE, CAST, arithmetic, literal)
    carries the expression verbatim so the transform check has real code to judge."""
    from sqlglot import expressions as exp
    name = proj.alias_or_name
    inner = proj.this if isinstance(proj, exp.Alias) else proj
    if isinstance(inner, exp.Column):
        src = inner.name
        return CodeColumn(source_field=src, bronze_field=name,
                          bronze_type="", transform_expr="")
    return CodeColumn(source_field="", bronze_field=name, bronze_type="",
                      transform_expr=inner.sql(dialect="databricks"))


def _view_from_create(stmt):
    """A sqlglot CREATE VIEW node -> (fq_name_lower, CodeTable), or None if it is not a CREATE VIEW.
    Handles both a plain SELECT body and a set operation (UNION/EXCEPT/INTERSECT) - many served views
    union per-source branches, whose output columns align, so take the projection from the leftmost
    SELECT and gather source tables / filters / joins across every branch."""
    from sqlglot import expressions as exp
    if not isinstance(stmt, exp.Create) or (stmt.kind or "").upper() != "VIEW":
        return None
    body = stmt.expression
    first = body if isinstance(body, exp.Select) else (body.find(exp.Select) if body else None)
    if first is None:
        return None  # not a projection we can read (e.g. a bare VALUES / TABLE reference)
    fq = stmt.this.this.sql(dialect="databricks") if isinstance(stmt.this, exp.Schema) else stmt.this.sql(dialect="databricks")
    cols = [_view_column(p) for p in first.expressions if not isinstance(p, exp.Star)]
    selects = list(body.find_all(exp.Select))
    if isinstance(body, exp.SetOperation):
        for index, column in enumerate(cols):
            for select in selects:
                projections = [item for item in select.expressions if not isinstance(item, exp.Star)]
                if index >= len(projections):
                    continue
                projection = projections[index]
                parsed = _view_column(projection)
                inner = projection.this if isinstance(projection, exp.Alias) else projection
                referenced = ([inner] if isinstance(inner, exp.Column)
                              else list(inner.find_all(exp.Column)))
                tables = [".".join(part for part in (table.db, table.name) if part)
                          for table in select.find_all(exp.Table)]
                relation = tables[0] if len(tables) == 1 else ""
                for source_field in [item.name for item in referenced] or [""]:
                    column.contributors.append(SourceContribution(
                        relation, source_field, parsed.transform_expr))
    cte_names = {cte.alias_or_name.casefold() for cte in body.find_all(exp.CTE)}
    src_tables, joins, action_filter = [], [], ""
    if isinstance(body, exp.SetOperation):
        joins.append(CodeJoin(join_type=_norm_join_type(body.key), condition="", aliases=[]))
    for sel in selects:          # every branch of a set operation (or just the one)
        for t in sel.find_all(exp.Table):
            n = ".".join(x for x in (t.db, t.name) if x)
            if not t.db and t.name.casefold() in cte_names:
                continue
            if n and n not in src_tables:
                src_tables.append(n)
        where = sel.args.get("where")
        if where and not action_filter:
            action_filter = where.this.sql(dialect="databricks")
        for j in sel.args.get("joins") or []:
            how = (f"{j.side} {j.kind}").strip() or "inner"
            on = j.args.get("on")
            joins.append(CodeJoin(join_type=_norm_join_type(how),
                                  condition=on.sql(dialect="databricks") if on else "", aliases=[]))
    return fq.lower(), CodeTable(name=fq, target_location=fq.split("."), action_filter=action_filter,
                                 columns=cols, source_tables=src_tables, joins=joins)


def _parse_view_file(text: str):
    """Every CREATE VIEW in one .sql file -> dict {fq_name_lower: CodeTable}. Malformed statements are
    skipped (real files carry CREATE DATABASE / comments alongside the views)."""
    import logging
    import sqlglot
    from sqlglot.errors import ParseError
    logging.getLogger("sqlglot").setLevel(logging.ERROR)  # quiet "unsupported syntax" fallbacks
    out = {}
    try:
        stmts = sqlglot.parse(text, dialect="databricks", error_level=sqlglot.ErrorLevel.IGNORE)
    except ParseError:
        return out
    except Exception:
        # The parser itself can fail on another dialect's syntax (T-SQL `[schema].[table]` raises
        # AttributeError): read the file statement by statement and skip the ones it cannot parse.
        stmts = []
        for part in text.split(";"):
            try:
                stmts += sqlglot.parse(part, dialect="databricks", error_level=sqlglot.ErrorLevel.IGNORE)
            except Exception:
                continue
    for stmt in stmts:
        try:
            res = _view_from_create(stmt) if stmt is not None else None
        except Exception:
            res = None
        if res:
            out[res[0]] = res[1]
    return out


# Kingfisher fascia codes: served views are per-banner (dim_customer_account_bqui, _capl, ...) rather
# than one view named exactly after the served table, so resolution must strip these to match the stem.
_KF_BANNERS = frozenset({"bqui", "bquk", "capl", "cafr", "cffr", "bffr", "sffr",
                         "bdib", "bdfr", "bdro", "sfui", "sfuk", "sfx"})


def _debanner(fq: str) -> str:
    """A view's fully-qualified name minus a trailing banner suffix, so per-banner served views
    collapse to the served table stem: `customer_pii.dim_customer_account_bqui` ->
    `customer_pii.dim_customer_account`. Leaves a sibling table (`..._address_bqui`) as its own stem,
    and a different-granularity variant (`..._capl_current`) unmatched, so they are not unioned in."""
    schema, _, tbl = fq.rpartition(".")
    toks = tbl.split("_")
    if len(toks) > 1 and toks[-1] in _KF_BANNERS:
        toks.pop()
    stem = "_".join(toks)
    return f"{schema}.{stem}" if schema else stem


def find_view(repo, schema, table):
    """Resolve a served `schema.table` to its CREATE VIEW CodeTable by scanning *.sql under every root.
    Matches an exactly-named view or the set of per-banner views (`<table>_<banner>`), unioning the
    banner variants (like the per-banner pipelines) so the served columns resolve wherever KF put them.
    Cheap stem prefilter first, then parse only files that mention it."""
    if not table:
        return None
    target = f"{schema}.{table}".lower() if schema else table.lower()
    stem = target.rpartition(".")[2]
    matches, by_table = {}, {}
    for root in _as_roots(repo):
        for f in _find_files(root, "*.sql"):
            try:
                text = f.read_text(errors="ignore")
            except OSError:
                continue
            if stem not in text.lower():
                continue
            for name, ct in _parse_view_file(text).items():
                if name == target or _debanner(name) == target:
                    ct.source_module_paths.append(str(f))
                    matches.setdefault(name, ct)
                elif schema and stem in {name.rpartition(".")[2], _debanner(name).rpartition(".")[2]}:
                    by_table.setdefault(name, (ct, str(f)))
    if not matches and len(by_table) == 1:
        # Code is authoritative for where a view lives: a spec that names the wrong schema still
        # pairs with the one view of that name, and the code's schema is the one reported.
        name, (ct, path) = next(iter(by_table.items()))
        ct.source_module_paths.append(path)
        matches[name] = ct
    if not matches:
        return None
    if len(matches) == 1:
        return next(iter(matches.values()))
    return union_code_tables(list(matches.values()), name=target)


# --- pairing (spec -> code) by output-column Jaccard ---
PAIR_THRESHOLD = 0.4


def _spec_bronze_set(spec):
    return {c.bronze_field for c in spec.columns if not c.is_meta}


def _code_bronze_set(code):
    return {c.bronze_field for c in code.columns}


def _jaccard(a: set, b: set) -> float:
    u = a | b
    return len(a & b) / len(u) if u else 0.0


def _pairing_names(names) -> set:
    """Column names as pairing compares them: case-insensitive, without framework `Meta_` columns."""
    return {name.casefold() for name in names if not name.casefold().startswith("meta_")}


def pair(spec, code_tables):
    # The spec side already leaves out its metadata columns; the code side's framework columns and
    # differences only in case (`Id` / `ID`) kept true implementations under the threshold.
    s = _pairing_names(_spec_bronze_set(spec))
    scored = [(_jaccard(s, _pairing_names(_code_bronze_set(c))), c) for c in code_tables]
    scored.sort(key=lambda x: x[0], reverse=True)
    return scored


# --- deterministic diff engine ---

def _norm_source(s: str) -> str:
    s = (s or "").strip()
    for pre in ("params.", "$.", "$"):
        if s.startswith(pre):
            s = s[len(pre):]
            break
    return s.strip("[]'\"").lower()


def diff(spec, code, layer="", check_key=False) -> list:
    tag = f"[{layer}] " if layer else ""
    if getattr(code, "missing_modules", None):
        # The code side is incomplete; comparing it would only report columns the absent module makes.
        return [Drift("MISSING_MODULE", code.name, "", module, "high",
                      tag + f"{code.name} runs {module}, which was not found under --repo; its output columns, "
                      "transforms and filters are incomplete, so the spec is preserved, not reconciled")
                for module in code.missing_modules]
    drifts = []
    if spec.action_filter and code.action_filter:
        if code.action_filter.strip().lower() not in spec.action_filter.lower():
            drifts.append(Drift("FILTER_MISMATCH", "", spec.action_filter, code.action_filter,
                                "high", tag + "code action filter not found in spec WHERE clause"))
    spec_cols = {c.bronze_field: c for c in spec.columns if not c.is_meta}
    code_cols = {c.bronze_field: c for c in code.columns}
    code_by_lower = {}
    for cname, cc in code_cols.items():
        code_by_lower.setdefault(cname.lower(), (cname, cc))
    matched_code = set()                       # code names consumed by a spec column (exact or case-only)
    for name, sc in spec_cols.items():
        cc = code_cols.get(name)
        if cc is not None:
            matched_code.add(name)
        else:
            lc = code_by_lower.get(name.lower())
            if lc is not None:
                code_name, cc = lc             # same column, different case -> not missing
                matched_code.add(code_name)
                drifts.append(Drift("CASE_MISMATCH", name, name, code_name, "low",
                                    tag + "column names match but differ in case"))
            elif name.lower() in TECHNICAL_COLS:
                # Framework partition/slot column: the pipeline produces it via a lakeLocation path
                # segment / transform arg / reader, not schema.columns, so the extractor can't see it.
                # Present in the data, not missing. (Same set already suppressed on the EXTRA side.)
                continue
            else:
                drifts.append(Drift("MISSING_COLUMN", name, sc.bronze_type, "", "high",
                                    tag + "spec column not produced by code"))
                continue
        if sc.bronze_type and cc.bronze_type and sc.bronze_type != cc.bronze_type:
            drifts.append(Drift("TYPE_MISMATCH", name, sc.bronze_type, cc.bronze_type, "high", tag.strip()))
        s_src, c_src = _norm_source(sc.source_field), _norm_source(cc.source_field)
        if s_src and c_src and s_src != c_src:
            drifts.append(Drift("RENAME_MISMATCH", name, sc.source_field, cc.source_field,
                                "high", tag + "source field differs"))
    for name, cc in code_cols.items():
        if name in matched_code or name in spec_cols:
            continue
        if name.lower() in TECHNICAL_COLS or name.startswith("Meta_"):
            continue
        drifts.append(Drift("EXTRA_COLUMN", name, "", cc.bronze_type, "medium",
                            tag + "code produces a column absent from spec"))
    for module, path in getattr(code, "modules_by_name", ()):
        drifts.append(Drift("MODULE_RESOLVED_BY_NAME", module, module.replace(".", "/") + ".py",
                            os.path.basename(path), "low",
                            tag + f"{module} was found only by file name ({path}); confirm it is the "
                            "intended transform"))
    for name, produced, declared, where in getattr(code, "schema_conflicts", ()):
        drifts.append(Drift("HUMAN_REVIEW_REQUIRED", name, declared, produced, "medium",
                            tag + f"code writes {name} as {produced}, but its empty-input schema declares "
                            f"{declared} ({where}); a load with no source rows changes the column type"))
    if check_key:
        keyish = {c.bronze_field for c in code.columns
                  if c.bronze_field.endswith("Key") or c.bronze_field.endswith("ID")}
        for name, sc in spec_cols.items():
            if sc.cdc_role.upper() in ("PK", "FK") and name in code_cols and name not in keyish:
                drifts.append(Drift("KEY_DRIFT", name, sc.cdc_role, "(code name not key-like)", "low",
                                    tag + "heuristic: spec marks key, code column name not key-like"))
    return drifts


# --- proposed spec (reconcile spec TO code; code is treated as truth) ---
_CHANGE_ORDER = {"REMOVE": 0, "ADD": 1, "RETYPE": 2, "RECASE+RETYPE": 2, "RECASE": 3, "KEEP": 9}


def propose_spec(spec, code) -> list:
    """The column set the spec SHOULD carry to match what the code produces. One Proposal per column,
    each an approve/decline change: RECASE (name case), RETYPE (data type), ADD (code has, spec lacks),
    REMOVE (spec has, code lacks), KEEP (already matches). The transform field carries the code's
    PySpark expression verbatim, per "match the code". slot/submission stay KEEP (framework columns)."""
    spec_cols = {c.bronze_field: c for c in spec.columns if not c.is_meta}
    spec_by_lower = {}
    for n, c in spec_cols.items():
        spec_by_lower.setdefault(n.lower(), (n, c))
    code_cols = {c.bronze_field: c for c in code.columns}
    out, matched_spec = [], set()
    for cname, cc in code_cols.items():
        if cname.startswith("Meta_"):
            continue
        sc = spec_cols.get(cname)
        changes, current, sname_orig = [], "", cname
        if sc is not None:
            matched_spec.add(cname)
        else:
            low = spec_by_lower.get(cname.lower())
            if low:
                sname_orig, sc = low
                matched_spec.add(sname_orig)
                changes.append("RECASE")
                current = f"was `{sname_orig}`"
        if sc is None:
            if cname.lower() in TECHNICAL_COLS:
                continue      # framework partition column; the spec legitimately omits it (see EXTRA)
            out.append(Proposal(cname, cc.bronze_type, "ADD", "not in spec", cc.transform_expr or "",
                                source_field=(cc.source_field or
                                              (cname if not cc.transform_expr else ""))))
            continue
        if sc.bronze_type and cc.bronze_type and sc.bronze_type != cc.bronze_type:
            changes.append("RETYPE")
            current = (current + "; " if current else "") + f"type `{sc.bronze_type}`"
        change = "+".join(changes) if changes else "KEEP"
        out.append(Proposal(cname, cc.bronze_type, change, current or "matches", cc.transform_expr or "",
                            spec_name=sname_orig, spec_type=sc.bronze_type,
                            source_field=(cc.source_field or
                                          (cname if not cc.transform_expr else ""))))
    for sname, sc in spec_cols.items():
        if sname in matched_spec:
            continue
        if sname.lower() in TECHNICAL_COLS:
            out.append(Proposal(sname, sc.bronze_type, "KEEP", "framework partition column (via path)", "",
                                spec_name=sname, spec_type=sc.bronze_type))
            continue
        out.append(Proposal(sname, sc.bronze_type, "REMOVE", "code does not produce it", "",
                            spec_name=sname, spec_type=sc.bronze_type))
    return out


_LLM_KINDS = {"TRANSFORM_DRIFT", "JOIN_CONDITION_DRIFT", "TRANSFORM_UNVERIFIED"}


def _review_id(pipelines, layer, column, kind, source_spec: str = "", relation: str = "") -> str:
    key = "|".join((os.path.realpath(source_spec) if source_spec else "", relation or "", pipelines or "",
                    layer or "", column or "", kind or ""))
    return hashlib.sha1(key.encode()).hexdigest()[:8]


def _confidence_of(d) -> str:
    if d.kind not in _LLM_KINDS:
        return "deterministic"
    note = (d.note or "").lower()
    if "unsure" in note or d.kind == "TRANSFORM_UNVERIFIED":
        return "llm-unsure"
    return "llm-different"


def _layer_of(d) -> str:
    m = re.match(r"\s*\[(Presented|View|Integrated)\]", d.note or "")
    return m.group(1) if m else ""


_FIX_CHANGES_BY_KIND = {
    "TYPE_MISMATCH": {"RETYPE", "RECASE+RETYPE"},
    "CASE_MISMATCH": {"RECASE", "RECASE+RETYPE"},
    "MISSING_COLUMN": {"REMOVE"},
    "EXTRA_COLUMN": {"ADD"},
    "RETYPE": {"RETYPE", "RECASE+RETYPE"},
    "RECASE": {"RECASE", "RECASE+RETYPE"},
    "REMOVE": {"REMOVE"},
    "ADD": {"ADD"},
    "RENAME_MISMATCH": {"RENAME"},
    "RENAME": {"RENAME"},
}


def build_review_items(drift_pairs, proposals, source_spec: str = "", relation: str = "") -> list:
    """One ReviewItem per finding, with a structural fix only for its matching decision kind."""
    fixes_by_col = {}
    for proposal in proposals:
        if proposal.change != "KEEP":
            fixes_by_col.setdefault(proposal.column.lower(), []).append(proposal)
    items = []
    for d, pipelines in drift_pairs:
        layer = _layer_of(d)
        allowed = _FIX_CHANGES_BY_KIND.get(d.kind, set())
        fix = next((proposal for proposal in fixes_by_col.get((d.column or "").lower(), ())
                    if proposal.change in allowed), None)
        if fix is not None and fix.change == "RECASE+RETYPE":
            change = "RECASE" if d.kind in {"CASE_MISMATCH", "RECASE"} else "RETYPE"
            current = (f"was `{fix.spec_name}`" if change == "RECASE"
                       else f"type `{fix.spec_type}`")
            fix = Proposal(fix.column, fix.proposed_type, change, current, "",
                           spec_name=fix.spec_name, spec_type=fix.spec_type)
        items.append(ReviewItem(
            id=_review_id(pipelines, layer, d.column, d.kind, source_spec, relation),
            kind=d.kind, severity=d.severity, confidence=_confidence_of(d),
            pipelines=pipelines, layer=layer, column=d.column,
            spec_value=d.spec_value, code_value=d.code_value, reason=d.note or "",
            fix=fix,
            source_spec=source_spec,
            relation=relation,
        ))
    return items


_KIND_WEIGHT = {
    "MISSING_MODULE": 0,
    "TRANSFORM_DRIFT": 0, "JOIN_CONDITION_DRIFT": 0,
    "TYPE_MISMATCH": 1, "RETYPE": 1,
    "TRANSFORM_UNVERIFIED": 2,
    "MISSING_COLUMN": 3, "EXTRA_COLUMN": 3, "ADD": 3, "REMOVE": 3,
    "SOURCE_MISSING": 3, "SOURCE_EXTRA": 3, "JOIN_TYPE_DRIFT": 3, "KEY_DRIFT": 3,
    "CASE_MISMATCH": 5, "RECASE": 5,
}
_SEV_RANK = {"high": 0, "medium": 1, "low": 2}
_CONF_RANK = {"llm-different": 0, "deterministic": 0, "llm-unsure": 1}


def _shape_signature(it) -> tuple:
    # same story = same kind + same root-cause phrasing (reason minus the specific column/values)
    reason = re.sub(r"`[^`]*`", "", it.reason or "")
    return (it.kind, it.layer, reason.strip())


def rank_review_items(items) -> list:
    """Order best-first by value score, then demote repeated shapes so identical stories do not
    drown the list. Demotion touches order only, never a decision."""
    base = sorted(items, key=lambda it: (
        _KIND_WEIGHT.get(it.kind, 4),
        _SEV_RANK.get(it.severity, 3),
        _CONF_RANK.get(it.confidence, 1),
        it.column,
    ))
    seen, out = {}, []
    for it in base:
        sig = _shape_signature(it)
        n = seen.get(sig, 0)
        seen[sig] = n + 1
        penalty = max(0, n - 2)          # first 3 of a shape unpenalised, then +1 per repeat
        out.append((penalty, it))
    out.sort(key=lambda pi: pi[0])       # stable: preserves base order within equal penalty
    return [it for _, it in out]


def review_fingerprint(items) -> str:
    """Content hash over decision-relevant finding values, independent of display order."""
    payload = json.dumps([_item_to_dict(it) for it in sorted(items, key=lambda item: item.id)],
                         sort_keys=True, separators=(",", ":"))
    return hashlib.sha1(payload.encode()).hexdigest()[:12]


def _item_to_dict(it) -> dict:
    fix = None
    if it.fix is not None:
        fix = {"column": it.fix.column, "type": it.fix.proposed_type, "change": it.fix.change,
               "current": it.fix.current, "transform": it.fix.transform,
               "spec_name": it.fix.spec_name, "spec_type": it.fix.spec_type}
    return {"id": it.id, "kind": it.kind, "severity": it.severity, "confidence": it.confidence,
            "pipelines": it.pipelines, "layer": it.layer, "column": it.column, "source_spec": it.source_spec,
            "relation": it.relation, "spec": it.spec_value, "code": it.code_value, "reason": it.reason,
            "fix": fix}


_REVIEW_CSS = """
:root{--bg:#fff;--fg:#1a1a1a;--muted:#666;--line:#e2e2e2;--hi:#c0362c;--med:#b8860b;--low:#888;
--acc:#1f7a3d;--rej:#b23;--def:#5560d0;--focus:#e8f0ff}
*{box-sizing:border-box}body{font:14px/1.4 system-ui,sans-serif;margin:0;color:var(--fg);background:var(--bg)}
header{position:sticky;top:0;background:var(--bg);border-bottom:1px solid var(--line);padding:10px 16px;z-index:5}
.bar{display:flex;gap:12px;align-items:center;flex-wrap:wrap}
.counts{margin-left:auto;font-variant-numeric:tabular-nums}
select,input{font:inherit;padding:4px 6px;border:1px solid var(--line);border-radius:4px}
main{padding:8px 16px;max-width:1100px}
.row{border-bottom:1px solid var(--line);padding:8px 6px}
.row.focus{background:var(--focus)}
.row .line{display:flex;gap:8px;align-items:center;cursor:pointer}
.chip{font-size:11px;padding:1px 6px;border-radius:10px;border:1px solid var(--line);white-space:nowrap}
.sev-high{color:var(--hi);border-color:var(--hi)}.sev-medium{color:var(--med)}.sev-low{color:var(--low)}
.col{font-weight:600}.meta{color:var(--muted);font-size:12px}
.actions{margin-left:auto;display:flex;gap:4px}
button.act{border:1px solid var(--line);background:#fafafa;border-radius:4px;padding:3px 8px;cursor:pointer}
button.act.on-accept{background:var(--acc);color:#fff;border-color:var(--acc)}
button.act.on-reject{background:var(--rej);color:#fff;border-color:var(--rej)}
button.act.on-defer{background:var(--def);color:#fff;border-color:var(--def)}
.detail{display:none;margin:6px 0 2px;padding:8px;background:#fafafa;border:1px solid var(--line);border-radius:4px}
.row.open .detail{display:block}
.detail code{background:#eee;padding:1px 4px;border-radius:3px}
.stopline{margin:14px 0;border-top:2px dashed var(--muted);color:var(--muted);text-align:center;font-size:12px}
.note{margin-top:4px;width:100%}
@media (prefers-color-scheme:dark){:root{--bg:#161616;--fg:#eee;--line:#333;--focus:#22314d}
button.act{background:#222;color:#eee} .detail,.row.open .detail{background:#1e1e1e}
.detail code{background:#333;color:#eee} .chip{border-color:#444}}
"""


_REVIEW_HTML_TEMPLATE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Drift review</title><style>/*CSS*/</style></head><body>
<header><div class="bar">
  <strong id="spec"></strong>
  <select id="f-kind"><option value="">all kinds</option></select>
  <select id="f-pipe"><option value="">all pipelines</option></select>
  <select id="f-state">
    <option value="">any state</option><option value="undecided">undecided</option>
    <option value="accept">accepted</option><option value="reject">rejected</option><option value="defer">deferred</option>
  </select>
  <input id="f-text" placeholder="filter column..." size="14">
  <span class="counts" id="counts"></span>
  <button id="export">Export decisions</button>
  <button id="copy">Copy decisions JSON</button>
</div></header>
<main id="list"></main>
<script>
const DATA = "__DATA__";
const KEY = "driftreview:" + DATA.fingerprint;
let state = {};
try { state = JSON.parse(localStorage.getItem(KEY) || "{}"); } catch(e){ state = {}; }
let focus = 0;
const $ = s => document.querySelector(s);
document.getElementById("spec").textContent = DATA.spec + "  ·  " + DATA.items.length + " findings";
const kinds = [...new Set(DATA.items.map(i=>i.kind))].sort();
const pipes = [...new Set(DATA.items.map(i=>i.pipelines))].sort();
for (const k of kinds){ const o=document.createElement("option"); o.value=o.textContent=k; $("#f-kind").appendChild(o); }
for (const p of pipes){ const o=document.createElement("option"); o.value=o.textContent=p; $("#f-pipe").appendChild(o); }
function save(){ try{ localStorage.setItem(KEY, JSON.stringify(state)); }catch(e){} }
function visible(){
  const fk=$("#f-kind").value, fp=$("#f-pipe").value, fs=$("#f-state").value, ft=$("#f-text").value.toLowerCase();
  return DATA.items.filter(i=>{
    if(fk && i.kind!==fk) return false;
    if(fp && i.pipelines!==fp) return false;
    if(ft && !i.column.toLowerCase().includes(ft)) return false;
    const v=(state[i.id]||{}).verdict||"undecided";
    if(fs && v!==fs) return false;
    return true;
  });
}
function setVerdict(id, verdict){
  const cur=(state[id]||{}).verdict;
  if(cur===verdict){ delete state[id]; } else { state[id]=Object.assign(state[id]||{},{verdict}); }
  save(); render();
}
function setNote(id, note){ state[id]=Object.assign(state[id]||{},{note}); save(); }
function counts(){
  let a=0,r=0,d=0,dec=0;
  for(const k in state){ const v=state[k].verdict; if(v==="accept")a++; else if(v==="reject")r++; else if(v==="defer")d++; if(v)dec++; }
  $("#counts").textContent = dec+" / "+DATA.items.length+" decided · "+a+" acc · "+r+" rej · "+d+" def";
}
function _demoted(i){ return (i.kind==="CASE_MISMATCH"||i.kind==="RECASE"); }
function btn(v,label,cur){ return '<button class="act'+(cur===v?" on-"+v:"")+'" data-v="'+v+'">'+label+'</button>'; }
function esc(s){ return (s||"").replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c])); }
function render(){
  const list=$("#list"); list.innerHTML=""; const vis=visible();
  vis.forEach((i,idx)=>{
    if(idx>0 && _demoted(i) && !_demoted(vis[idx-1])){
      const s=document.createElement("div"); s.className="stopline";
      s.textContent="Below: cosmetic + repeated shape. Safe to stop."; list.appendChild(s);
    }
    const v=(state[i.id]||{}); const row=document.createElement("div");
    row.className="row"+(idx===focus?" focus":"")+(i._open?" open":"");
    row.innerHTML =
      '<div class="line"><span class="chip">'+i.kind+'</span>'+
      '<span class="chip sev-'+i.severity+'">'+i.severity+'</span>'+
      '<span class="col">'+esc(i.column)+'</span>'+
      '<span class="meta">'+esc(i.pipelines)+(i.layer?" · "+esc(i.layer):"")+
        (i.source_spec?" · "+esc(i.source_spec):"")+' · '+i.confidence+'</span>'+
      '<span class="actions">'+
        btn("accept","Accept",v.verdict)+btn("reject","Reject",v.verdict)+btn("defer","Defer",v.verdict)+
      '</span></div>'+
      '<div class="detail"><div>spec: <code>'+esc(i.spec)+'</code></div>'+
        '<div>code: <code>'+esc(i.code)+'</code></div>'+
        (i.fix?'<div>fix: '+i.fix.change+' → <code>'+esc(i.fix.transform||i.fix.type)+'</code></div>':'<div>(no mechanical spec fix)</div>')+
        (i.reason?'<div class="meta">'+esc(i.reason)+'</div>':'')+
        '<input class="note" placeholder="note (reject/defer)..." value="'+esc(v.note||"")+'">'+
      '</div>';
    row.querySelector(".line").onclick=e=>{ if(e.target.tagName!=="BUTTON"){ i._open=!i._open; render(); } };
    row.querySelectorAll("button.act").forEach(b=>b.onclick=()=>setVerdict(i.id,b.dataset.v));
    row.querySelector(".note").onchange=e=>setNote(i.id,e.target.value);
    list.appendChild(row);
  });
  counts();
}
["f-kind","f-pipe","f-state","f-text"].forEach(id=>$("#"+id).addEventListener("input",()=>{focus=0;render();}));
function decisionDoc(){
  const decisions={};
  for(const k in state){ if(state[k].verdict) decisions[k]={verdict:state[k].verdict, note:state[k].note||undefined}; }
  return {fingerprint:DATA.fingerprint, spec:DATA.spec, generated:DATA.generated, decisions};
}
$("#export").onclick=()=>{
  const out=decisionDoc();
  const blob=new Blob([JSON.stringify(out,null,2)],{type:"application/json"});
  const a=document.createElement("a"); a.href=URL.createObjectURL(blob); a.download="decisions.json"; a.click();
};
$("#copy").onclick=()=>{
  const text=JSON.stringify(decisionDoc(),null,2);
  if(navigator.clipboard && navigator.clipboard.writeText){
    navigator.clipboard.writeText(text).catch(()=>window.prompt("Copy decisions JSON",text));
  } else { window.prompt("Copy decisions JSON",text); }
};
document.addEventListener("keydown",e=>{
  if(/INPUT|SELECT/.test(document.activeElement.tagName)) return;
  const vis=visible(); if(!vis.length) return;
  if(e.key==="j"){ focus=Math.min(focus+1,vis.length-1); render(); }
  else if(e.key==="k"){ focus=Math.max(focus-1,0); render(); }
  else if(e.key==="a"){ setVerdict(vis[focus].id,"accept"); }
  else if(e.key==="r"){ setVerdict(vis[focus].id,"reject"); }
  else if(e.key==="d"){ setVerdict(vis[focus].id,"defer"); }
  else if(e.key==="x"){ vis[focus]._open=!vis[focus]._open; render(); }
  else if(e.key==="/"){ e.preventDefault(); $("#f-text").focus(); }
});
render();
</script></body></html>"""


def write_review_html(path, items, meta) -> None:
    """Emit a single self-contained triage page: proposals embedded as JSON, inline CSS/JS,
    no external references, so it stays emailable."""
    data = {"spec": meta.get("spec", ""), "generated": meta.get("generated", ""),
            "fingerprint": review_fingerprint(items),
            "items": [_item_to_dict(it) for it in items]}
    blob = json.dumps(data).replace("</", "<\\/")   # safe to embed inside a <script> tag
    html = _REVIEW_HTML_TEMPLATE.replace("/*CSS*/", _REVIEW_CSS).replace('"__DATA__"', blob)
    with open(path, "w") as f:
        f.write(html)


def write_or_remove_review_html(report_path, items, meta):
    """Write the current review page, or remove a stale page when no findings remain."""
    review_path = re.sub(r"\.(md|xlsx)$", "", report_path) + ".review.html"
    if not items:
        try:
            os.remove(review_path)
        except FileNotFoundError:
            pass
        return None
    write_review_html(review_path, items, meta)
    return review_path


def render_proposal(fq, proposals) -> str:
    """Markdown proposed-spec section. Columns already matching (KEEP) are omitted to keep it a
    changelist; the regenerated spec file carries the full set."""
    changed = [p for p in proposals if p.change != "KEEP"]
    if not changed:
        return ""
    out = [f"### Proposed spec - {fq} (aligned to code)", "",
           "Approve to make the spec match what the code produces; decline to treat the code as wrong. "
           f"{len(changed)} change(s); columns already matching are omitted.", "",
           "| Proposed column | Proposed type | Change | Current spec | Proposed transform (PySpark) |",
           "|---|---|---|---|---|"]
    for p in sorted(changed, key=lambda p: (_CHANGE_ORDER.get(p.change, 5), p.column)):
        out.append(f"| {p.column} | {p.proposed_type or '-'} | {p.change} | "
                   f"{_md(p.current)} | {_md(p.transform, limit=None)} |")
    return "\n".join(out) + "\n"


# --- dimension join / source-set diff ---
_TABLE_STRIP_PREFIX = ("sapecc.", "sap_ecc.", "sap_ecc_", "atg.", "cleansed.")
_TABLE_STRIP_SUFFIX = ("_promotions_v2", "_promotions_v1", "_promotions", "_v1", "_v2", "_v3", "_tr")


def _norm_table(s: str) -> str:
    t = _norm(s).lower()
    if not t or t.startswith("--") or t.startswith("select") or t.startswith("with"):
        return ""
    for pre in _TABLE_STRIP_PREFIX:
        if t.startswith(pre):
            t = t[len(pre):]
            break
    if "." in t:
        t = t.split(".")[-1]
    for suf in _TABLE_STRIP_SUFFIX:
        if t.endswith(suf):
            t = t[: -len(suf)]
            break
    return t.strip("_ ")


# label -> (source-system token, banner-flag column name or None). Option A: the 4 known dim
# pipelines already encode system+banner in their label. ponytail: if pipelines multiply, derive
# (system, banner) from each yml's extraMergeConditions (t.SourceSystem / t.Banner) instead.
LABEL_SCOPE = {
    "sap":      ("SAP", None),                 # source-system pipeline, no banner clause -> feeds all
    "atg_bquk": ("ATG", "B&Q UK"),
    "atg_cafr": ("ATG", "Castorama France"),
    "atg_capl": ("ATG", "Castorama Poland"),
}


def _norm_system(raw: str) -> str:
    """System token from a Base Object row's raw 'System.Table' prefix. '' for inline SQL / no prefix."""
    t = _norm(raw)
    if not t or t.startswith("--") or t.lower().startswith(("select", "with")) or "." not in t:
        return ""
    pre = t.split(".", 1)[0].strip().lower()
    if pre.startswith("sap"):          # sapecc, sap_ecc
        return "SAP"
    if pre == "atg":
        return "ATG"
    return pre.upper()


def _scoped_spec_joins(spec_joins, label):
    """Narrow the full Base Object list to the sources THIS pipeline should read: keep a row when its
    system matches the label's system AND (label has no banner OR the row's per-banner flag is True).
    Inline rows (unresolvable system) always pass through - they only feed the scope-independent inline
    counter, never SOURCE_MISSING/EXTRA. Unknown label -> no filter (prior union behaviour)."""
    scope = LABEL_SCOPE.get(label)
    if scope is None:
        return list(spec_joins)
    system, banner = scope
    out = []
    for j in spec_joins:
        sysj = _norm_system(j.source_table)
        if sysj == "":                                        # inline: keep for the inline counter
            out.append(j)
        elif sysj == system and (banner is None or j.banner_flags.get(banner) is True):
            out.append(j)
    return out


def diff_joins(spec_joins, code, label=None) -> list:
    drifts = []
    if label is not None:
        spec_joins = _scoped_spec_joins(spec_joins, label)   # narrow to sources this pipeline reads
    spec_srcs = {_norm_table(j.source_table) for j in spec_joins} - {""}
    code_srcs = {_norm_table(s) for s in (code.source_tables or [])} - {""}
    # Base Object rows expressed as inline SQL/CTE cannot be resolved to a table token.
    inline = sum(1 for j in spec_joins if _norm(j.source_table) and _norm_table(j.source_table) == "")
    for s in sorted(spec_srcs - code_srcs):
        drifts.append(Drift("SOURCE_MISSING", s, s, "", "high",
                            "spec joins a source the code does not read"))
    if inline:
        # The spec hides some sources inside inline SQL, so "extra in code" cannot be confirmed.
        drifts.append(Drift("SOURCE_INLINE", "", f"{inline} inline-SQL source row(s)", "", "low",
                            "spec expresses some sources as inline SQL; SOURCE_EXTRA suppressed (cannot confirm)"))
    else:
        for s in sorted(code_srcs - spec_srcs):
            drifts.append(Drift("SOURCE_EXTRA", s, "", s, "medium",
                                "code reads a source the spec does not list"))
    spec_jt = {j.join_type for j in spec_joins} - {""}
    code_jt = {j.join_type for j in (code.joins or [])} - {""}
    for t in sorted(spec_jt - code_jt):
        drifts.append(Drift("JOIN_TYPE_DRIFT", "", t, "", "medium",
                            "join type in spec absent from code (set comparison)"))
    for t in sorted(code_jt - spec_jt):
        drifts.append(Drift("JOIN_TYPE_DRIFT", "", "", t, "medium",
                            "join type in code absent from spec (set comparison)"))
    return drifts


def _integrated_lineage(dimspec) -> list:
    presented = set()
    for lt in dimspec.layers:
        presented |= {c.bronze_field for c in lt.columns}
    out = []
    for ic in dimspec.integrated:
        if ic.is_meta or not ic.bronze_field:
            continue
        if ic.bronze_field not in presented:
            out.append(Drift("INTEGRATED_LINEAGE", ic.bronze_field, ic.bronze_field, "", "low",
                             "integrated field not traced to a presented/view column (spec-internal)"))
    return out


def _join_condition_checks(dimspec, code, client, cache, label=None) -> list:
    """LLM: is each spec join condition equivalent to any of the code's join conditions?"""
    out = []
    blob = "\n".join(j.condition for j in (code.joins or []) if j.condition)
    joins = _scoped_spec_joins(dimspec.joins, label) if label is not None else dimspec.joins
    for j in joins:
        cond = (j.join_condition or "").strip()
        if not cond or cond in ("--", "nan"):
            continue
        if _norm_table(j.source_table) == "":
            continue          # inline-SQL row: condition references CTE aliases, cannot compare to code
        v = judge_equivalence(cond, blob, client, cache)
        if v.get("verdict") == "pending":
            continue                          # agent-mode: recorded to pending.json, judged on re-run
        if v.get("verdict") != "same":
            note = f'{v.get("verdict", "unsure")}: {v.get("reason", "")}'.strip().strip(":").strip()
            out.append(Drift("JOIN_CONDITION_DRIFT", j.source_table, cond, "(see code joins)", "medium", note))
    return out


def diff_dimension(dimspec, code, client=None, cache=None, label=None, view_code=None) -> list:
    drifts = []
    cache = cache if cache is not None else {}
    for layer_tbl in dimspec.layers:
        # A served View or Derived layer uses its CREATE VIEW when one resolves. The banner PySpark
        # code only builds up to Presented.
        lyr_code = view_code if (
            view_code is not None and layer_tbl.layer in {"View", "Derived"}) else code
        if lyr_code is None:
            continue
        drifts += diff(layer_tbl, lyr_code, layer=layer_tbl.layer, check_key=True)
        if client is not None:
            drifts += apply_transform_checks(layer_tbl, lyr_code, client, cache)
    comparison_code = code or view_code
    if comparison_code is None:
        return drifts + _integrated_lineage(dimspec)
    drifts += diff_joins(dimspec.joins, comparison_code, label=label)
    if client is not None:
        drifts += _join_condition_checks(dimspec, comparison_code, client, cache, label=label)
        # Integrated layer holds the real derivation logic; check it against code column expressions.
        integ = SpecTable("", "", "", "", "", dimspec.integrated, layer="Integrated")
        drifts += apply_transform_checks(integ, comparison_code, client, cache, label=label)
    drifts += _integrated_lineage(dimspec)
    return drifts


def diff_dimension_grouped(dimspec, banner_tables, client=None, cache=None, view_code=None):
    """Diff the spec against each banner pipeline separately, then collapse identical drifts
    into one row tagged with the banner labels it appears in.

    banner_tables: dict[label -> CodeTable]. view_code: the served CREATE VIEW CodeTable, used for the
    View layer when it resolves. Returns list of (Drift, sorted[label]).
    """
    cache = cache if cache is not None else {}
    groups, order = {}, []
    implementations = (banner_tables.items() if banner_tables else
                       [(view_code.name, None)] if view_code is not None else [])
    for label, ct in implementations:
        for d in diff_dimension(dimspec, ct, client, cache, label=label, view_code=view_code):
            key = (d.kind, d.column, d.spec_value, d.code_value, d.severity, d.note)
            if key not in groups:
                groups[key] = [d, set()]
                order.append(key)
            groups[key][1].add(label)
    return [(groups[k][0], sorted(groups[k][1])) for k in order]


# --- LLM transform-equivalence check + cache ---

def _cache_key(model_id, spec_text, code_expr) -> str:
    # Key on model + the full prompt (which embeds spec + code), so switching model OR editing the
    # prompt template yields a fresh key instead of replaying another run's verdict.
    h = hashlib.sha1()
    h.update((model_id or "").encode("utf-8"))
    h.update(b"\x00")
    h.update(_verdict_prompt(spec_text, code_expr).encode("utf-8"))
    return h.hexdigest()


def judge_equivalence(spec_text, code_expr, client, cache) -> dict:
    key = _cache_key(getattr(client, "model_id", ""), spec_text, code_expr)
    if key in cache:
        return cache[key]
    verdict = client(spec_text, code_expr)
    # Never cache the "not judged yet" sentinel, nor "unsure": leaving unsure uncached is what lets a
    # later pass (the coding agent in the hybrid) re-judge only the residue the endpoint couldn't nail.
    if verdict.get("verdict") not in ("pending", "unsure"):
        cache[key] = verdict
    return verdict


def _branch_for_system(text, system):
    """Integrated logic often bundles per-banner branches in one cell (`//ATG ... //SAP ...`).
    Return only the branch for this pipeline's source system; if not bundled, return text unchanged."""
    markers = [(m.start(), m.group(1).upper()) for m in re.finditer(r"//\s*(ATG|SAP)\b", text, re.I)]
    if len(markers) < 2:
        return text
    want = "SAP" if (system or "").upper() == "SAP" else "ATG"
    segs = []
    for i, (pos, sysm) in enumerate(markers):
        end = markers[i + 1][0] if i + 1 < len(markers) else len(text)
        if sysm == want:
            segs.append(text[pos:end])
    return "\n".join(segs).strip() or text


def _grep_context(column, paths, cap=16) -> str:
    """Grep the transform source for lines mentioning the column, with 1 line of context each.
    Embedding these into the pending item saves the agent a grep+sed round-trip per column (its own
    top ask). Capped so pending.json stays bounded; deterministic (file:line) for a stable cache key."""
    hits = []
    for mp in dict.fromkeys(paths):
        try:
            lines = open(mp).read().splitlines()
        except OSError:
            continue
        base = os.path.basename(mp)
        for i, ln in enumerate(lines):
            if column.lower() in ln.lower():
                for j in range(max(0, i - 1), min(len(lines), i + 2)):
                    hits.append(f"{base}:{j + 1}: {lines[j].rstrip()}")
                if len(hits) >= cap:
                    return "\n".join(hits[:cap])
    return "\n".join(hits)


def _resolve_context(column, code) -> str:
    """Agent-mode `code_expr` for a column the static parser could not capture. Embeds the grepped
    source lines + the transform class so the agent judges from context it already has, instead of a
    TRANSFORM_UNVERIFIED dead end. Deterministic (paths + grepped lines) so the cache key is stable."""
    paths = ", ".join(dict.fromkeys(code.source_module_paths)) or "(module paths unknown)"
    classes = ", ".join(dict.fromkeys(code.transform_classes)) or "the transform class"
    snippet = _grep_context(column, code.source_module_paths)
    if snippet:
        found = f"Source lines mentioning '{column}':\n{snippet}\n"
    else:
        found = (f"'{column}' is not referenced literally - it is built dynamically (a primary-key / "
                 f"hash / select). ")
    return (f"(no expression captured by the static parser for column '{column}'). {found}"
            f"It is produced by {classes} in: {paths}. Judge how '{column}' is derived against the "
            f"spec; if it calls a helper (add_primary_key / hash / business_key), grep only that "
            f"helper. Do NOT read whole files.")


def apply_transform_checks(spec, code, client, cache, label=None) -> list:
    drifts = []
    code_cols = {c.bronze_field: c for c in code.columns}
    tag = f"[{spec.layer}] " if spec.layer else ""
    system = (LABEL_SCOPE.get(label) or (None, None))[0] if label else None
    for sc in spec.columns:
        if sc.is_meta:
            continue
        raw = (sc.transform_text or "").strip()
        if not raw or raw in ("--", "nan"):
            continue
        cc = code_cols.get(sc.bronze_field)
        if cc is None:
            continue  # already reported as MISSING_COLUMN by diff()
        text = _branch_for_system(raw, system) if system else raw
        if (cc.transform_expr or "").strip():
            code_ref = cc.transform_expr
        elif getattr(client, "resolves_from_source", False):
            # No expression captured (passthrough/unparsed). A client that can read the source (agent,
            # or the endpoint fed embedded context) resolves it instead of giving up - hand it the files.
            code_ref = _resolve_context(sc.bronze_field, code)
        else:
            # Non-agent client (endpoint/Ollama) cannot read the code, so it cannot resolve this.
            drifts.append(Drift("TRANSFORM_UNVERIFIED", sc.bronze_field, raw, "", "low",
                                f"{tag}spec defines logic; code column has no captured expression "
                                "(passthrough or unparsed) - not verified"))
            continue
        v = judge_equivalence(text, code_ref, client, cache)
        if v.get("verdict") == "pending":
            continue                          # agent-mode: recorded to pending.json, judged on re-run
        if v.get("verdict") != "same":
            note = f'{v.get("verdict", "unsure")}: {v.get("reason", "")}'.strip().strip(":").strip()
            if spec.layer:
                note = f"[{spec.layer}] {note}"
            drifts.append(Drift("TRANSFORM_DRIFT", sc.bronze_field, text, code_ref, "medium", note))
    return drifts


def load_cache(path) -> dict:
    try:
        with open(path) as fh:
            return json.load(fh)
    except (FileNotFoundError, ValueError):
        return {}


def save_cache(path, cache) -> None:
    with open(path, "w") as fh:
        json.dump(cache, fh, indent=2)


def _parse_verdict(content: str) -> dict:
    """Model replies with the verdict JSON, often wrapped in a ```json fence. Pull the first {...}
    block and parse it; fall back to 'unsure' with the raw text only when no JSON is present."""
    m = re.search(r"\{.*\}", content or "", re.S)
    try:
        v = json.loads(m.group(0) if m else (content or ""))
        return v if isinstance(v, dict) and "verdict" in v else {"verdict": "unsure", "reason": (content or "")[:200]}
    except ValueError:
        return {"verdict": "unsure", "reason": (content or "")[:200]}


def _verdict_prompt(spec_text, code_expr) -> str:
    return (
        "You check whether CODE implements a data-transformation SPEC for one column.\n"
        "The code is a PySpark column expression (Python / Spark DataFrame API). Judge semantic "
        "equivalence, not surface syntax: different spelling that computes the same result is 'same'.\n"
        "Be strict and conservative. Answer 'same' ONLY when you are confident the code fully "
        "implements the spec, edge cases included (nulls, rounding, truncation, date formats, sign, "
        "ordering). On ANY doubt, partial match, or detail you cannot confirm, answer 'different'. "
        "Use 'unsure' only when the spec or code is too vague to judge at all. A false 'same' that "
        "hides real drift is far worse than a false 'different': when in doubt, flag it.\n"
        f"Spec intent: {spec_text}\n"
        f"PySpark code: {code_expr or '(no expression produced by the code)'}\n"
        "If the PySpark code line names transform source FILES instead of an expression, open those "
        "files, find how the column is derived (a passthrough, a helper function, or a dynamically "
        "built expression), and judge that. A plain passthrough where the spec requires real logic "
        "is 'different'.\n"
        "Reply with strict JSON only, nothing outside it:\n"
        '{"verdict":"same|different|unsure",'
        '"reason":"<one concrete sentence naming what the spec requires vs what the code does; '
        'do not merely say they differ>"}'
    )


# One judge id shared by the hybrid's collect / fan-out / render steps so their cache keys line up.
_JUDGE_MODEL_ID = "agent:genie-code"


def make_sql_ai_query_client(profile: str | None, warehouse_id: str,
                             endpoint: str = "databricks-claude-sonnet-4-5",
                             ambient: bool = False):
    """Judge through Databricks SQL ai_query using local profile or ambient job credentials."""
    if not profile and not ambient:
        raise ValueError("Databricks SQL ai_query requires an explicit profile")
    if not warehouse_id:
        raise ValueError("Databricks SQL ai_query requires an explicit warehouse ID")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", endpoint):
        raise ValueError("Databricks AI endpoint name is invalid")
    import time
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import (
        ExecuteStatementRequestOnWaitTimeout,
        StatementParameterListItem,
        StatementState,
    )
    w = WorkspaceClient() if ambient else WorkspaceClient(profile=profile)
    statement = (
        "SELECT response.result, response.errorMessage FROM ("
        f"SELECT ai_query('{endpoint}', :prompt, failOnError => false, "
        "modelParameters => named_struct('temperature', CAST(0.0 AS DOUBLE), "
        "'max_tokens', 200)) AS response)"
    )

    def _client(spec_text, code_expr):
        response = w.statement_execution.execute_statement(
            statement=statement,
            warehouse_id=warehouse_id,
            parameters=[StatementParameterListItem(
                name="prompt", value=_verdict_prompt(spec_text, code_expr), type="STRING")],
            wait_timeout="50s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
        )
        deadline = time.monotonic() + 600
        while response.status.state in {StatementState.PENDING, StatementState.RUNNING}:
            if time.monotonic() >= deadline:
                w.statement_execution.cancel_execution(response.statement_id)
                raise TimeoutError("Databricks SQL ai_query timed out")
            time.sleep(1)
            response = w.statement_execution.get_statement(response.statement_id)
        if response.status.state != StatementState.SUCCEEDED:
            error = getattr(response.status.error, "message", "") if response.status.error else ""
            raise RuntimeError(error or f"Databricks SQL ai_query ended {response.status.state}")
        rows = response.result.data_array if response.result else None
        if not rows or not rows[0]:
            raise RuntimeError("Databricks SQL ai_query returned no result")
        content, error = rows[0][0], rows[0][1] if len(rows[0]) > 1 else None
        if error:
            raise RuntimeError(f"Databricks SQL ai_query failed: {error}")
        return _parse_verdict(content)

    _client.model_id = f"dbsql-ai-query:{endpoint}"
    _client.resolves_from_source = True   # embedded grep context reaches the model, so it judges resolve items
    return _client


def make_ollama_client(model: str, host: str = "http://localhost:11434"):
    """Build a client backed by a local Ollama model. Free and private, no endpoint round-trip.
    Uses stdlib urllib so there is no extra dependency. Not unit-tested against a live daemon."""
    import urllib.request
    url = host.rstrip("/") + "/api/chat"

    def _client(spec_text, code_expr):
        body = json.dumps({
            "model": model,
            "messages": [{"role": "user", "content": _verdict_prompt(spec_text, code_expr)}],
            "stream": False,
            "format": "json",                 # ask Ollama to constrain output to JSON
            "options": {"temperature": 0},
        }).encode("utf-8")
        req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=120) as resp:
            data = json.loads(resp.read())
        return _parse_verdict((data.get("message") or {}).get("content", ""))

    _client.model_id = f"ollama:{model}"
    _client.resolves_from_source = True
    return _client


def make_agent_client(pending: list):
    """The 'LLM is the coding agent' path (Databricks Genie Code, Claude Code, ...).
    Cannot call a model inline, so it records each needed judgment into `pending`; the agent
    answers them into the verdict cache between runs (see SKILL.md), then a re-run merges them.
    `model_id` is fixed so the cache keys match across both runs of one session."""
    def _client(spec_text, code_expr):
        # Compact item: {key, spec, code}. The rubric lives once in SKILL.md, not repeated 60x here
        # (that repetition was the agent's biggest I/O cost). The key still hashes the full prompt.
        pending.append({
            "key": _cache_key(_JUDGE_MODEL_ID, spec_text, code_expr),
            "spec": spec_text,
            "code": code_expr or "(no expression produced by the code)",
        })
        return {"verdict": "pending", "reason": "awaiting agent judgment"}
    _client.model_id = _JUDGE_MODEL_ID
    _client.resolves_from_source = True
    return _client


def make_cache_only_client():
    """Render-pass client for the hybrid: judge_equivalence checks the cache first, so this is only
    called on a miss - i.e. the endpoint's unsure residue. Returns unsure without any network. Shares
    the collect client's model_id so its cache keys match the seeded verdicts."""
    def _client(spec_text, code_expr):
        return {"verdict": "unsure", "reason": "not resolved by the endpoint; routed to the agent"}
    _client.model_id = _JUDGE_MODEL_ID
    _client.resolves_from_source = True
    return _client


def resolve_pending_via_query(pending, cache, query_fn, concurrency=8) -> tuple:
    """Part 1 of the hybrid: fan the collected judgments out through SQL ai_query in parallel.
    Caches same/different; leaves unsure (and errors) uncached so they fall through to the agent."""
    from concurrent.futures import ThreadPoolExecutor
    todo = [p for p in pending if p["key"] not in cache]

    def work(p):
        try:
            v = query_fn(p["spec"], p["code"])
        except Exception as e:                          # one bad call must not sink the batch
            v = {"verdict": "unsure", "reason": f"AI query error: {e}"[:200]}
        return p["key"], v

    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as ex:
        for key, v in ex.map(work, todo):
            if v.get("verdict") not in ("pending", "unsure"):
                cache[key] = v
    resolved = sum(1 for p in pending if p["key"] in cache)
    return resolved, len(todo)


# Import name -> pip package, for the agent-runtime preflight (Genie Code may lack these).
_RUNTIME_DEPS = {"pandas": "pandas", "yaml": "pyyaml", "openpyxl": "openpyxl", "odf": "odfpy",
                 "sqlglot": "sqlglot"}


def _missing_deps() -> list:
    import importlib
    missing = []
    for mod, pkg in _RUNTIME_DEPS.items():
        try:
            importlib.import_module(mod)
        except ImportError:
            missing.append(pkg)
    return missing


# --- markdown report render ---
_SEV_ORDER = {"high": 0, "medium": 1, "low": 2}


_XLSX_COLUMNS = ["Table", "Kind", "Column", "Spec", "Code", "Pipelines", "Severity", "Note"]


def _format_worksheet(ws, columns, widths) -> None:
    from openpyxl.styles import Alignment
    from openpyxl.utils import get_column_letter
    for index, column in enumerate(columns, start=1):
        ws.column_dimensions[get_column_letter(index)].width = widths.get(column, 20)
    wrap = Alignment(wrap_text=True, vertical="top")
    for row in ws.iter_rows(min_row=2):
        for cell in row:
            cell.alignment = wrap
    ws.freeze_panes = "A2"


def _drift_row(table, d, pipelines) -> dict:
    return {"Table": table, "Kind": d.kind, "Column": d.column or "", "Spec": d.spec_value or "",
            "Code": d.code_value or "", "Pipelines": pipelines, "Severity": d.severity, "Note": d.note or ""}


def _write_cover(ws, rows, meta) -> None:
    """Orientation page: what was analysed, full paths, and the drift tally."""
    from collections import Counter
    from openpyxl.styles import Alignment, Font
    bold, title = Font(bold=True), Font(bold=True, size=14)
    row = [0]                               # mutable line cursor for the nested writer

    def line(*cells, font=None, skip=1):    # cells = (col, value) pairs; advance `skip` rows after
        row[0] += 1
        for c, v in cells:
            cell = ws.cell(row=row[0], column=c, value=v)
            cell.alignment = Alignment(vertical="top", wrap_text=True)
            if font:
                cell.font = font
        row[0] += skip - 1

    line((1, "Spec-to-Code Drift Report"), font=title, skip=2)
    line((1, "Generated"), (2, meta.get("generated", "")), font=bold)
    sev = Counter(x.get("Severity", "") for x in rows)
    kinds = Counter(x.get("Kind", "") for x in rows)
    line()                                  # spacer
    line((1, "Total drifts"), (2, len(rows)), font=bold)
    line((1, "By severity"), (2, ", ".join(f"{k}: {v}" for k, v in sorted(sev.items()) if k)), font=bold)
    line((1, "By kind"),
         (2, ", ".join(f"{k}: {v}" for k, v in sorted(kinds.items(), key=lambda kv: -kv[1]) if k)),
         font=bold, skip=2)
    line((1, "Files analysed"), font=bold)
    line((1, "Spec file"), (2, "Target table"), (3, "Pipeline"), (4, "Yaml path (repo-relative)"), font=bold)
    for s in meta.get("specs", []):
        for i, (label, ppath) in enumerate(s.get("pipelines") or [("", "")]):
            line((1, s.get("spec_file", "") if i == 0 else ""),
                 (2, s.get("table", "") if i == 0 else ""), (3, label), (4, ppath))
    for col, w in (("A", 62), ("B", 42), ("C", 16), ("D", 82)):
        ws.column_dimensions[col].width = w


def write_xlsx(path, rows, meta=None, proposals=None) -> None:
    """Write the drift rows as a single-sheet Excel table (filter + banded rows, frozen header).
    With `meta`, prepend a Cover sheet listing what was analysed (files, full paths, tally).
    With `proposals`, append a Proposed Spec tab (the spec reconciled to the code)."""
    from openpyxl import Workbook
    from openpyxl.styles import Font
    from openpyxl.utils import get_column_letter
    from openpyxl.worksheet.table import Table, TableStyleInfo
    wb = Workbook()
    ws = wb.active
    ws.title = "Drifts"
    ws.append(_XLSX_COLUMNS)
    for c in ws[1]:
        c.font = Font(bold=True)
    for r in rows:
        ws.append([r.get(c, "") for c in _XLSX_COLUMNS])
    last = get_column_letter(len(_XLSX_COLUMNS))
    if rows:
        t = Table(displayName="Drifts", ref=f"A1:{last}{len(rows) + 1}")
        t.tableStyleInfo = TableStyleInfo(name="TableStyleMedium2", showRowStripes=True)
        ws.add_table(t)
    widths = {"Table": 34, "Kind": 20, "Column": 24, "Spec": 46, "Code": 46,
              "Pipelines": 22, "Severity": 10, "Note": 90}
    _format_worksheet(ws, _XLSX_COLUMNS, widths)
    if proposals:
        _write_proposal_sheet(wb.create_sheet("Proposed Spec"), proposals)
    if meta:
        _write_cover(wb.create_sheet("Cover", 0), rows, meta)   # first tab
        wb.active = 0
    wb.save(path)


_PROPOSAL_COLUMNS = ["Table", "Column", "Data Type", "Nullable", "Key", "PII",
                     "Transformation Logic", "Change"]


def _nullable_str(v) -> str:
    return "" if v is None else ("TRUE" if v else "FALSE")


def _spec_transform_map(dimspec) -> dict:
    """Every column derivation a DimensionSpec carries, merged across ALL its layers. The served View
    layer is usually blank and the logic sits in Integrated, but nothing guarantees which layer holds
    it, so merge over all of them rather than hardcode one. Integrated wins per column (it holds the
    real derivation); the other layers fill any column it lacks. Robust to specs we have not seen."""
    tx = {}
    for cols in [dimspec.integrated or []] + [lyr.columns for lyr in (dimspec.layers or [])]:
        for c in cols:
            t = (c.transform_text or "").strip()
            if t and t != "--" and c.bronze_field not in tx:
                tx[c.bronze_field] = c.transform_text
    return tx


def _spec_column_row(table, column, extra_tx, change="") -> dict:
    return {
        "Table": table,
        "Source Field": column.source_field,
        "Column": column.bronze_field,
        "Data Type": column.bronze_type,
        "Nullable": _nullable_str(column.nullable),
        "Key": column.cdc_role,
        "PII": column.pii,
        "Transformation Logic": column.transform_text or extra_tx.get(column.bronze_field, ""),
        "Change": change,
    }


def _resulting_spec_rows(table, spec_cols, proposals, extra_tx=None) -> list:
    """The proposed spec AS A SPEC: every column it should carry after reconciling to the code, in
    spec shape (not a changelist). Applies each proposal to the original spec columns - RECASE/RETYPE
    change name/type, ADD introduces the code's column, REMOVE drops it, KEEP is unchanged - and keeps
    the spec's own nullable/key/PII/transform where the code has nothing to override them. The Change
    column is a light annotation so a reviewer can see what moved; the row itself is the final spec.

    extra_tx {column -> transformation logic} supplies derivations the proposed layer itself lacks:
    for a dimension/fact the served View layer carries no transform text (the logic lives in the
    Integrated layer), so pass that map to keep the real derivations in the proposed spec."""
    by_name = {c.bronze_field: c for c in spec_cols}
    extra_tx = extra_tx or {}
    rows = []
    for p in proposals:
        orig = by_name.get(p.spec_name) if p.spec_name else None
        # Transformation logic, best source first: code's captured expression, then the spec's own
        # derivation (Integrated layer via extra_tx, keyed by proposed or original name), then the
        # layer column's own text.
        tx = (p.transform or extra_tx.get(p.column) or extra_tx.get(p.spec_name or p.column)
              or (orig.transform_text if orig else ""))
        rows.append({
            "Table": table,
            "Source Field": p.source_field or (orig.source_field if orig else ""),
            "Column": p.column,
            "Data Type": p.proposed_type or (orig.bronze_type if orig else ""),
            "Nullable": _nullable_str(orig.nullable) if orig else "",
            "Key": (orig.cdc_role if orig else ""),
            "PII": (orig.pii if orig else ""),
            "Transformation Logic": tx,
            "Change": "" if p.change == "KEEP" else p.change,
        })
    # Meta_* columns are framework-produced (via path, not the transform code), so propose_spec omits
    # them - but the source spec declares them, and a drop-in proposed spec must keep them. Carry them
    # through unchanged so no source column is silently lost.
    proposed_names = {r["Column"] for r in rows}
    for c in spec_cols:
        if c.is_meta and c.bronze_field not in proposed_names:
            rows.append(_spec_column_row(table, c, extra_tx))
    return rows


def _review_marker(prefix: str, kind: str, column: str, current, proposed, note: str = "") -> str:
    payload = {"kind": kind, "column": column, "current": current, "proposed": proposed}
    if note:
        payload["note"] = note
    return f"{prefix}: {json.dumps(payload, ensure_ascii=False, separators=(',', ':'))}"


def _campaign_review_rows(rows, source_path, drifts=(), *, preserve_existing=True) -> list:
    """Keep source mappings runnable and attach pending changes as structured comments."""
    current_columns = {}
    current_transforms = {}
    try:
        source = parse_spec(source_path)
        columns = (source.columns if isinstance(source, SpecTable)
                   else next((layer.columns for layer in source.layers
                              if layer.layer in {"View", "Derived"}),
                             source.layers[0].columns if source.layers else []))
        current_columns = {column.bronze_field.casefold(): column for column in columns}
        current_transforms = ({column.bronze_field: column.transform_text for column in columns}
                              if isinstance(source, SpecTable) else _spec_transform_map(source))
    except (OSError, ValueError):
        pass

    out = []
    for row in rows:
        proposed = dict(row)
        item = dict(row)
        change = str(item.get("Change", ""))
        proposed_column = str(proposed.get("Column", ""))
        current = current_columns.get(proposed_column.casefold())
        if current is not None and preserve_existing:
            item.update({
                "Source Field": current.source_field,
                "Column": current.bronze_field,
                "Data Type": current.bronze_type,
                "Nullable": _nullable_str(current.nullable),
                "Key": current.cdc_role,
                "PII": current.pii,
                "Transformation Logic": current_transforms.get(current.bronze_field, current.transform_text),
                "Preserve Existing": True,
            })

        notes = []
        if change == "RETYPE":
            notes.append(_review_marker(
                "PROPOSAL", change, item.get("Column", proposed_column),
                current.bronze_type if current is not None else "", proposed.get("Data Type", "")))
        elif change == "RECASE":
            notes.append(_review_marker(
                "PROPOSAL", change, item.get("Column", proposed_column),
                current.bronze_field if current is not None else "", proposed_column))
        elif change == "RECASE+RETYPE":
            notes.append(_review_marker(
                "PROPOSAL", change, item.get("Column", proposed_column),
                {"column": item.get("Column", ""), "type": item.get("Data Type", "")},
                {"column": proposed_column, "type": proposed.get("Data Type", "")},
            ))
        elif change == "REMOVE":
            notes.append(_review_marker(
                "HUMAN REVIEW REQUIRED", change, item.get("Column", proposed_column),
                {"type": item.get("Data Type", ""), "transform": item.get("Transformation Logic", "")}, None,
            ))
        elif change == "ADD" and preserve_existing:
            item = {"Source Field": "", "Column": "", "Data Type": "", "Nullable": "", "Key": "",
                    "PII": "", "Transformation Logic": "", "Change": change, "Note Only": True}
            notes.append(_review_marker(
                "HUMAN REVIEW REQUIRED", change, proposed_column, None,
                {"type": proposed.get("Data Type", ""),
                 "transform": proposed.get("Transformation Logic", "")},
            ))
        elif change == "ADD":
            notes.append(_review_marker(
                "HUMAN REVIEW REQUIRED", change, proposed_column, None,
                {"type": proposed.get("Data Type", ""),
                 "transform": proposed.get("Transformation Logic", "")},
            ))
        elif any(reason in change.lower() for reason in ("no implementing", "low-confidence", "no served view")):
            notes.append(_review_marker("HUMAN REVIEW REQUIRED", "UNRESOLVED_PAIRING", "", change, None))
        item["Review Note"] = "\n".join(notes)
        out.append(item)

    by_column = {str(row.get("Column", "")).casefold(): row for row in out if row.get("Column")}
    review_kinds = {"TRANSFORM_DRIFT", "TRANSFORM_UNVERIFIED"}
    for drift in drifts:
        needs_review = (drift.kind in review_kinds or drift.kind in {"JOIN_CONDITION_DRIFT", "FILTER_MISMATCH"}
                        or "unsure" in (drift.note or "").lower())
        if not needs_review:
            continue
        marker = _review_marker("HUMAN REVIEW REQUIRED", drift.kind, drift.column,
                                drift.spec_value, drift.code_value)
        target = by_column.get((drift.column or "").casefold())
        if target is not None and drift.kind not in {"JOIN_CONDITION_DRIFT", "FILTER_MISMATCH"}:
            target["Review Note"] = "\n".join(filter(None, [target.get("Review Note", ""), marker]))
        else:
            out.append({"Source Field": "", "Column": "", "Data Type": "", "Nullable": "", "Key": "",
                        "PII": "", "Transformation Logic": "", "Review Note": marker, "Note Only": True})
    return out


def _write_proposal_sheet(ws, rows) -> None:
    from openpyxl.styles import Font
    ws.title = ws.title or "Proposed Spec"
    ws.append(_PROPOSAL_COLUMNS)
    for c in ws[1]:
        c.font = Font(bold=True)
    for r in rows:
        ws.append([r.get(c, "") for c in _PROPOSAL_COLUMNS])
    widths = {"Table": 34, "Column": 26, "Data Type": 16, "Nullable": 10, "Key": 8,
              "PII": 8, "Transformation Logic": 72, "Change": 14}
    _format_worksheet(ws, _PROPOSAL_COLUMNS, widths)


def write_proposed_spec(path, rows) -> None:
    """Regenerated, drop-in proposed spec (all columns, code as truth) as a standalone one-sheet xlsx."""
    from openpyxl import Workbook
    wb = Workbook()
    wb.active.title = "Proposed Spec"
    _write_proposal_sheet(wb.active, rows)
    wb.save(path)


# The campaign (Cleansed Mapping) attributes header - the newest spec format, and the one format we
# always emit regardless of the input's shape. Substrings here are what parse_cleansed_mapping matches.
_CAMPAIGN_ATTR_HEADER = [
    "Source Field Order", "Source File/Table Name", "Source Field Name", "Field Description",
    "Example Values", "Source Data Type", "Source Length", "Source Precision",
    "Source Key (PK or FK)", "Source Nullable (TRUE/FALSE)", "Source PII (TRUE/FALSE/ LIMITED)",
    "Version", "Field Order", "Cleansed Field Name", "Cleansed Data Type", "Cleansed Length",
    "Cleansed Precision", "Cleansed Nullable (TRUE/FALSE)", "Cleansed PII (TRUE/FALSE/ LIMITED)",
    "Transformation Logic", "Default Value", "DQ Validation Rule(s)", "Comments",
]


def _filename_component(value: object) -> str:
    return re.sub(r"[^A-Za-z0-9_-]+", "_", str(value or "")).strip("_") or "unknown"


def campaign_spec_filename(schema, table, source_system="") -> str:
    """The canonical campaign filename parse_cleansed_mapping reads schema/table back from. No
    '.proposed' suffix - that would be read as the table name; the file goes in a proposed/ subdir."""
    parts = [_filename_component(part) for part in (source_system, schema, table) if part]
    return f"Nucleus Cleansed Mapping - {'.'.join(parts)}.xlsx"


def split_decisions(items, decisions) -> dict:
    """Bucket a decisions map into apply_fixes (accept + has fix), spec_fixes (accept + no fix),
    code_bugs (reject), open_questions (defer). Decision ids that match no current finding are
    returned as orphans so a stale --apply is visible, not silent."""
    by_id = {it.id: it for it in items}
    apply_fixes, spec_fixes, code_bugs, open_questions = [], [], [], []
    decision_by_id = {}
    for iid, d in decisions.items():
        v = d.get("verdict")
        if not v:
            continue
        decision_by_id[iid] = v
        it = by_id.get(iid)
        if it is None:
            continue
        if v == "accept":
            (apply_fixes if it.fix is not None else spec_fixes).append(it)
        elif v == "reject":
            code_bugs.append(it)
        elif v == "defer":
            open_questions.append(it)
    orphans = [iid for iid in decisions if iid not in by_id and decisions[iid].get("verdict")]
    return {"apply_fixes": apply_fixes, "spec_fixes": spec_fixes, "code_bugs": code_bugs,
            "open_questions": open_questions, "decision_by_id": decision_by_id, "orphans": orphans}


_REVIEWED_COLUMNS = ["Pipelines", "Column", "Kind", "Current (spec)", "Proposed (code)",
                     "Change", "Decision", "Proposed Transform"]


def write_reviewed_spec(path, items, decision_by_id) -> None:
    """Per-finding review sheet: current spec value vs proposed code value vs the reviewer's
    decision. Takes the full item list so unreviewed findings still appear (marked "unreviewed"),
    honouring "unreviewed = left alone". A fix-bearing finding shows the structured current/proposed
    types; a transform/join finding shows the spec vs code logic it drifted on."""
    from openpyxl import Workbook
    from openpyxl.styles import Font
    wb = Workbook()
    ws = wb.active
    ws.title = "Reviewed Spec"
    ws.append(_REVIEWED_COLUMNS)
    for c in ws[1]:
        c.font = Font(bold=True)
    for it in items:
        p = it.fix
        current = (p.spec_type if p else it.spec_value)
        proposed = (p.proposed_type if p else it.code_value)
        ws.append([it.pipelines, it.column, it.kind, current, proposed,
                   (p.change if p else ""), decision_by_id.get(it.id, "unreviewed"),
                   (p.transform if p else "")])
    ws.freeze_panes = "A2"
    wb.save(path)


def _write_worklist(path, title, items, note_by_id) -> None:
    lines = [f"# {title}", "", f"{len(items)} item(s).", "",
             "| Source workbook | Column | Pipelines | Code | Spec | Note |", "|---|---|---|---|---|---|"]
    for it in items:
        lines.append(f"| {_md(it.source_spec, limit=None)} | {it.column} | {it.pipelines} | {_md(it.code_value)} | "
                     f"{_md(it.spec_value)} | {_md(note_by_id.get(it.id, ''))} |")
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")


def _campaign_rows(source_spec: str) -> tuple[str, str, list[dict]]:
    """Read the mapping values needed to reproduce a campaign workbook through its writer."""
    import pandas as pd

    if not is_campaign_workbook(source_spec):
        relations = document_relations(parse_mapping_document(source_spec))
        if len(relations) != 1:
            raise ValueError("reviewed workbook must contain exactly one declared relation")
        relation = relations[0]
        return relation.table, relation.source_system, _mapping_rows_for_relation(relation)

    attrs = pd.read_excel(source_spec, engine="openpyxl", header=None,
                          sheet_name="Source to Cleansed - Attributes")
    hdr = _header_row_index(attrs, "Cleansed Field Name")
    labels = _label_map(attrs, hdr, flatten=True)

    def value(row, *names):
        col = _col_for(labels, *names)
        return _norm(attrs.iat[row, col]) if col is not None else ""

    rows = []
    table = ""
    for row in range(hdr + 1, len(attrs)):
        column = value(row, "cleansed field name")
        review_note = value(row, "comments")
        source_table = value(row, "source file/table name")
        if not column and not review_note and source_table != "__RELATION_LOGIC__":
            continue
        if not table and source_table != "__RELATION_LOGIC__":
            table = source_table
        rows.append({
            "Source File/Table Name": source_table,
            "Source Field": value(row, "source field name"),
            "Column": column,
            "Data Type": value(row, "cleansed data type"),
            "Nullable": value(row, "cleansed nullable"),
            "Key": value(row, "source key"),
            "PII": value(row, "cleansed pii"),
            "Transformation Logic": value(row, "transformation logic"),
            "Review Note": "",
            "Note Only": not bool(column),
            "Preserve Existing": bool(column),
        })
    spec = parse_cleansed_mapping(source_spec)
    return table or spec.table, spec.source_system, rows


def _campaign_row(rows: list[dict], item: ReviewItem) -> dict | None:
    names = [item.fix.spec_name if item.fix else "", item.column,
             item.fix.column if item.fix else ""]
    for name in names:
        if name:
            found = next((row for row in rows if row["Column"] == name), None)
            if found is not None:
                return found
    return None


def _note_only_campaign_row(table: str, note: str, original_column: str = "") -> dict:
    return {"Source File/Table Name": table, "Source Field": "", "Column": "", "Original Column": original_column,
            "Data Type": "", "Nullable": "", "Key": "", "PII": "", "Transformation Logic": "",
            "Review Note": note, "Note Only": True}


def _decision_note(item: ReviewItem, verdict: str, note: str) -> str:
    state = {"accept": "ACCEPTED", "reject": "REJECTED", "defer": "DEFERRED"}[verdict]
    fix = item.fix
    if fix is None:
        return _review_marker(state, item.kind, item.column, item.spec_value, item.code_value, note)
    column = fix.spec_name or item.column or fix.column
    if fix.change == "RETYPE":
        current, proposed = fix.spec_type or item.spec_value, fix.proposed_type
    elif fix.change == "RECASE":
        current, proposed = fix.spec_name or item.spec_value, fix.column
    elif fix.change == "RECASE+RETYPE":
        current = {"column": fix.spec_name or item.column, "type": fix.spec_type or item.spec_value}
        proposed = {"column": fix.column, "type": fix.proposed_type}
    elif fix.change == "ADD":
        current, proposed = None, {"type": fix.proposed_type, "transform": fix.transform}
        column = fix.column
    else:
        current, proposed = {"type": fix.spec_type or fix.proposed_type, "transform": ""}, None
    return _review_marker(state, fix.change, column, current, proposed, note)


def _apply_campaign_decisions(source_spec: str, items: list[ReviewItem], decisions: dict, output_path: str,
                              template_path: str | None = None) -> dict:
    table, source_system, rows = _campaign_rows(source_spec)
    next_order = sum(bool(row.get("Column")) and not row.get("Note Only") for row in rows) + 1
    for item in items:
        decision = decisions.get(item.id, {})
        verdict = decision.get("verdict")
        if verdict not in {"accept", "reject", "defer"}:
            continue
        row = (None if item.kind == "JOIN_CONDITION_DRIFT" else _campaign_row(rows, item))
        fix = item.fix
        if verdict == "accept" and fix is not None:
            if fix.change == "REMOVE":
                if row is not None:
                    row.update(_note_only_campaign_row(table, "", fix.spec_name or item.column))
                    row.pop("Preserve Existing", None)
            elif fix.change == "ADD":
                row = {"Source File/Table Name": table, "Source Field": "", "Column": fix.column,
                       "Data Type": fix.proposed_type, "Nullable": "", "Key": "", "PII": "",
                       "Transformation Logic": fix.transform, "Review Note": "", "Order": next_order}
                next_order += 1
                rows.append(row)
            elif row is not None:
                row["Original Column"] = fix.spec_name
                row["Column"] = fix.column
                row["Data Type"] = fix.proposed_type
                row["Change"] = fix.change
                fields = set(row.get("Apply Fields", ()))
                if "RECASE" in fix.change:
                    fields.add("cleansed field name")
                if "RETYPE" in fix.change:
                    fields.add("cleansed data type")
                row["Apply Fields"] = sorted(fields)
        elif verdict == "accept" and row is not None and item.kind in {"TRANSFORM_DRIFT", "TRANSFORM_UNVERIFIED"}:
            row["Transformation Logic"] = item.code_value
            row["Apply Fields"] = ["transformation logic"]
        if row is None and fix is not None and fix.change == "ADD":
            row = _note_only_campaign_row(table, "")
            rows.append(row)
        if row is None:
            row = _note_only_campaign_row(table, "")
            rows.append(row)
        if row is not None:
            row["Review Note"] = "\n".join(filter(None, [row.get("Review Note", ""),
                                                            _decision_note(item, verdict,
                                                                           decision.get("note", ""))]))
    relation = document_relations(parse_mapping_document(source_spec))[0]
    template = (source_spec if is_campaign_workbook(source_spec) or is_layer_workbook(source_spec)
                else _template_for_relation(relation, template_path))
    if is_layer_workbook(template):
        return write_canonical_workbook(template, output_path, relation, rows)
    write_campaign_workbook(template, output_path, table, source_system, rows)
    return {"metadata_review_count": 0}


def run_apply(items, decisions, out_stem, source_spec: str | None = None,
              campaign_template: str | None = None) -> str:
    """Apply triage decisions to a campaign workbook and emit follow-up worklists."""
    r = split_decisions(items, decisions)
    note_by_id = {iid: d.get("note", "") for iid, d in decisions.items()}
    sources = sorted({item.source_spec or source_spec for item in items if item.source_spec or source_spec})
    if sources:
        if len(sources) == 1:
            outputs = {sources[0]: out_stem if out_stem.lower().endswith(".xlsx")
                       else out_stem + ".proposed.xlsx"}
        else:
            output_dir = re.sub(r"\.(md|xlsx)$", "", out_stem, flags=re.I) + ".applied"
            os.makedirs(output_dir, exist_ok=True)
            outputs = {source: os.path.join(output_dir, f"{Path(source).stem}-"
                                              f"{hashlib.sha1(os.path.realpath(source).encode()).hexdigest()[:8]}.xlsx")
                       for source in sources}
        for source in sources:
            _apply_campaign_decisions(source, [item for item in items
                                               if (item.source_spec or source_spec) == source],
                                      decisions, outputs[source], campaign_template)
        reviewed_outputs = list(outputs.values())
    else:
        reviewed_output = out_stem + ".proposed.xlsx"
        write_reviewed_spec(reviewed_output, items, r["decision_by_id"])
        reviewed_outputs = [reviewed_output]
    worklist_stem = re.sub(r"\.xlsx$", "", out_stem, flags=re.I)
    with open(worklist_stem + ".outputs.json", "w") as handle:
        json.dump({"reviewed_specs": reviewed_outputs}, handle, indent=2)
    _write_worklist(worklist_stem + ".spec-fixes.md", "Spec fixes needed (manual)", r["spec_fixes"], note_by_id)
    _write_worklist(worklist_stem + ".code-bugs.md", "Code bugs to raise", r["code_bugs"], note_by_id)
    _write_worklist(worklist_stem + ".open-questions.md", "Open questions", r["open_questions"], note_by_id)
    unreviewed = sum(1 for it in items if it.id not in r["decision_by_id"])
    tally = (f"spec-applied {len(r['apply_fixes'])}, spec-fixes {len(r['spec_fixes'])}, "
             f"code-bugs {len(r['code_bugs'])}, open-questions {len(r['open_questions'])}, "
             f"unreviewed {unreviewed} (left as-is)")
    if r["orphans"]:
        tally += (f"\nwarning: {len(r['orphans'])} decision(s) no longer match any finding "
                  f"(ignored): {', '.join(r['orphans'])}")
    return tally


def _md(s: str, limit: int = 80) -> str:
    s = (s or "").replace("\n", " ").replace("|", "\\|").strip()
    if limit is None or len(s) <= limit:
        return s
    return s[: limit - 3] + "..."


def _severity_summary(drifts) -> str:
    counts = {}
    for d in drifts:
        counts[d.severity] = counts.get(d.severity, 0) + 1
    return ", ".join(f"{counts[s]} {s}" for s in ("high", "medium", "low") if s in counts)


def _drift_table(drifts) -> list:
    """Markdown lines: severity-counts summary + drift table (high-severity first)."""
    lines = [f"**{len(drifts)} drift(s):** {_severity_summary(drifts)}", "",
             "| Kind | Column | Spec | Code | Note |", "|---|---|---|---|---|"]
    for d in sorted(drifts, key=lambda d: _SEV_ORDER.get(d.severity, 9)):
        lines.append(f"| {d.kind} | {d.column or '-'} | {_md(d.spec_value)} | "
                     f"{_md(d.code_value)} | {_md(d.note, limit=None)} |")
    return lines


def render(spec, score, code, drifts, pinned=False) -> str:
    fq = f"{spec.catalog}.{spec.schema}.{spec.table}"
    out = [f"## {fq}", ""]
    if code is None:
        out.append(f"**MISSING_TABLE** - no implementing pipeline found "
                   f"(best match {score:.2f} < {PAIR_THRESHOLD}).")
        return "\n".join(out) + "\n"
    out.append(f"Pinned to `{code.name}`." if pinned
               else f"Paired with `{code.name}` (match {score:.2f}).")
    out.append("")
    if not drifts:
        out.append("No drift detected.")
        return "\n".join(out) + "\n"
    out += _drift_table(drifts)
    return "\n".join(out) + "\n"


def render_dimension(dimspec, labels, grouped, missing=False, label_paths=None, served_view="") -> str:
    """`grouped` is a list of (Drift, [banner labels]) - each drift tagged with the banner
    pipelines it appears in. `labels` is every banner pipeline diffed. `label_paths` optionally
    maps each label to its repo-relative yaml path, listed under the header."""
    view = next((lt for lt in dimspec.layers if lt.layer in {"View", "Derived"}),
                dimspec.layers[0] if dimspec.layers else None)
    fq = f"{view.schema}.{view.table}" if view else "?"
    out = [f"## {fq}", ""]
    if missing:
        out.append("**MISSING_TABLE** - no implementing dimension pipeline found.")
        return "\n".join(out) + "\n"
    if served_view:
        out.append(f"Resolved served view `{served_view}`.")
    if labels:
        out.append(f"Implemented by {len(labels)} per-banner pipeline(s): "
                   f"{', '.join('`' + n + '`' for n in labels)}. "
                   f"Each drift's **Pipelines** column shows which it appears in (`all` = every one).")
    elif served_view:
        out.append("No per-banner pipelines resolved; findings compare the spec with that view.")
    if label_paths:
        out.append("")
        for n in labels:
            p = label_paths.get(n)
            if p:
                out.append(f"- `{n}`: `{p}`")
    out.append("")
    if not grouped:
        out.append("No drift detected.")
        return "\n".join(out) + "\n"
    all_set = set(labels)
    drifts = [d for d, _ in grouped]
    out.append(f"**{len(grouped)} drift(s):** {_severity_summary(drifts)}")
    out += ["", "| Kind | Column | Spec | Code | Pipelines | Note |", "|---|---|---|---|---|---|"]
    for d, banners in sorted(grouped, key=lambda g: _SEV_ORDER.get(g[0].severity, 9)):
        who = "all" if set(banners) == all_set else ", ".join(banners)
        out.append(f"| {d.kind} | {d.column or '-'} | {_md(d.spec_value)} | "
                   f"{_md(d.code_value)} | {who} | {_md(d.note, limit=None)} |")
    out += ["", "_Integrated-layer output columns are verified transitively via the served "
            "(Presented/View) layer, which is diffed against the code schema; INTEGRATED_LINEAGE "
            "confirms each integrated field reaches it. Integrated derivation logic is checked "
            "against code as TRANSFORM_DRIFT [Integrated] when a profile is supplied._"]
    return "\n".join(out) + "\n"


# --- discovery, analysis, CLI ---

def _dim_stem(table: str) -> str:
    return table.strip().lower()


def _discover_dim_ymls(repo, table) -> list:
    """Pipelines implementing a served table. The code often spells the table with the underscores
    collapsed (`fact_stocksite` for `fact_stock_site`), so `<stem>_*` prefix matching alone misses the
    served pipeline and instead grabs same-prefix derived/agg variants (`fact_stock_site_coreiq`, ...)
    of a different granularity. Anchor on the actual served spelling: a file whose base collapses to
    the stem (ignoring underscores) is the served pipeline; match it plus its `<anchor>_<banner/source>`
    siblings. Derived variants that spell the stem out (`fact_stock_site_*`) don't share the collapsed
    anchor's prefix, so they drop out. Falls back to the plain stem rule when no collapsed anchor
    exists, keeping per-banner dim discovery (`dim_x_bqui`, ...) unchanged."""
    stem = _dim_stem(table)
    cands = []
    for p in (p for root in _as_roots(repo) for p in _find_files(root, "*.pipeline.yml")):
        ps = str(p).replace(os.sep, "/")
        if "/configs/adf/" in ps:
            continue
        cands.append((str(p), os.path.basename(ps).replace(".pipeline.yml", "").lower()))
    anchors = {b for _, b in cands if b.replace("_", "") == stem.replace("_", "")} or {stem}
    out = [p for p, b in cands if any(b == a or b.startswith(a + "_") for a in anchors)]
    return sorted(out)


def _discover_by_output(repo, table, columns) -> list:
    """Pipelines that produce a served table whose name the code spells differently.

    Names miss abbreviations and variant spellings (`dim_canvas_stepseq` for `dim_canvas_step_sequence`,
    `conversionbehavior` for `conversion_behaviour`). A candidate must still share at least two name
    words with the table, and among those the pipelines with the best majority coverage of the served
    columns are kept, the bar `_implementers` already applies. Columns alone never pair unrelated code."""
    spec = {column.bronze_field for column in columns if not column.is_meta}
    words = set(_dim_stem(table).split("_")) - {""}
    if not spec or len(words) < 2:
        return []
    scored = []
    for path in (p for root in _as_roots(repo) for p in _find_files(root, "*.pipeline.yml")):
        if "/configs/adf/" in str(path).replace(os.sep, "/"):
            continue
        stem = path.name.replace(".pipeline.yml", "").lower()
        if len(words & set(stem.split("_"))) < 2:
            continue
        try:
            code = _best_output(extract_code(str(path), repo), _pairing_names(spec))
        except Exception:   # a pipeline that cannot be parsed is simply not a candidate
            continue
        produced = {column.bronze_field for column in code.columns}
        coverage = len(spec & produced) / len(spec)
        if coverage >= 0.5:
            scored.append((coverage, str(path)))
    best = max((coverage for coverage, _ in scored), default=0)
    return sorted(path for coverage, path in scored if coverage == best)

def _implementers(view_cols, banner_tables):
    """Drop discovered pipelines that don't actually implement the served table. Name-based discovery
    over-matches sibling tables that share the stem prefix but are different tables (dim_customer_account
    _address / _contact / _type produce their own columns, not the served dim's). Keep only pipelines
    covering a majority of the served spec's columns, so the union reconciles to THIS table instead of a
    126-column pile of siblings. Returns the original set unchanged when nothing clears the bar (better a
    wide union that the confidence check then echoes than an empty one that cannot diff).
    ponytail: majority-coverage heuristic. A legitimately thin per-banner pipeline (<50% of served cols,
    the rest supplied by a sibling banner) would be dropped - revisit if such a case actually appears."""
    spec = {c.bronze_field for c in view_cols}
    if not spec:
        return banner_tables
    kept = {lbl: ct for lbl, ct in banner_tables.items()
            if len(spec & {c.bronze_field for c in ct.columns}) / len(spec) >= 0.5}
    return kept or banner_tables


def _find_pipeline_ymls(repo, *scope_keys):
    """Scope candidates to configs/source/<key>/ for the first key that matches (e.g. source_system,
    then schema - a Fivetran/braze spec misses 'fivetran' but hits 'braze'); else the whole repo."""
    allp = [str(p) for root in _as_roots(repo) for p in _find_files(root, "*.pipeline.yml")]
    lowp = [(p, p.replace(os.sep, "/").lower()) for p in allp]
    needles = []
    for key in scope_keys:
        k = str(key or "").strip().lower()
        if not k:
            continue
        needles.append(k)
        first = re.split(r"[^a-z0-9]+", k)[0]   # "redpoint redshift (b&q)" -> "redpoint"
        if first and first != k:
            needles.append(first)
    for n in needles:
        needle = f"/source/{n}/"
        scoped = [p for p, lp in lowp if needle in lp]
        if scoped:
            return scoped
    return allp


def load_code_tables(repo, *scope_keys):
    tables = []
    for y in _find_pipeline_ymls(repo, *scope_keys):
        try:
            tables.extend(_code_choices(extract_code(y, repo)))   # each output of a multi-output yml
        except Exception:
            continue  # a malformed config should not abort the whole run
    return tables


def _pinned_code(ymls, repo, spec) -> CodeTable:
    """The code a pinned spec is compared with: each pinned pipeline, or for a pipeline that writes
    several tables the output that matches the spec's columns, unioned."""
    wanted = _pairing_names(column.bronze_field for column in getattr(spec, "columns", []) or [])
    return union_code_tables([_best_output(extract_code(y, repo), wanted) for y in ymls])


def union_code_tables(tables, name=None) -> CodeTable:
    """Merge several pipelines implementing one spec into one CodeTable (columns unioned)."""
    cols = {}
    for t in tables:
        for c in t.columns:
            cols.setdefault(c.bronze_field, c)
    source_tables, joins = [], []
    for t in tables:
        for s in (t.source_tables or []):
            if s not in source_tables:
                source_tables.append(s)
        joins.extend(t.joins or [])
    first = tables[0] if tables else None
    return CodeTable(
        name=name or "+".join(t.name for t in tables),
        target_location=first.target_location if first else [],
        action_filter=first.action_filter if len(tables) == 1 else "",
        columns=list(cols.values()),
        source_module_paths=[p for t in tables for p in t.source_module_paths],
        source_tables=source_tables,
        joins=joins,
        transform_classes=[c for t in tables for c in (t.transform_classes or [])],
        schema_conflicts=[c for t in tables for c in (t.schema_conflicts or [])],
        modules_by_name=[m for t in tables for m in (t.modules_by_name or [])],
        missing_modules=[m for t in tables for m in (t.missing_modules or [])],
    )


def _unreadable_candidates(spec, code_tables) -> list:
    """Pipelines that may implement a spec but could not be read, by a distinctive table-name word.

    A pipeline whose transform module is missing has no output columns and so never pairs; without
    this the spec reads as having no implementation at all."""
    system = re.sub(r"[^a-z0-9]", "", str(spec.source_system or "").casefold())
    words = {word for word in re.split(r"[^a-z0-9]+", str(spec.table or "").casefold())
             if len(word) >= 4 and word != system}
    matches = []
    for code in code_tables:
        if not code.missing_modules:
            continue
        names = [code.name] + [Path(path).name.removesuffix(".pipeline.yml")
                               for path in code.source_module_paths if str(path).endswith(".pipeline.yml")]
        if any(word in re.sub(r"[^a-z0-9]", "", name.casefold()) for word in words for name in names):
            matches.append(code)
    return matches


def analyse_spec(spec, code_tables, client=None, cache=None):
    ranked = pair(spec, code_tables)
    score, code = ranked[0] if ranked else (0.0, None)
    if code is None or score < PAIR_THRESHOLD:
        return (score, None, [])
    drifts = diff(spec, code)
    if client is not None:
        drifts += apply_transform_checks(spec, code, client, cache if cache is not None else {})
    return (score, code, drifts)


# Above this column-overlap score (and with no FILTER_MISMATCH) a pairing is trusted enough to
# reconcile the spec TO the code (drop/add columns). Below it, or on a filter mismatch, or when no
# implementing code resolves at all, reconciliation is unreliable, so the proposed spec is a faithful
# echo of the source spec instead (never silently drop real columns or invent them from a wrong pair).
CONFIDENT_PAIR = 0.6


def _view_reconcile_target(served_view, banner_tables, view, fq):
    """The truth to reconcile a View-layer spec against: the resolved CREATE VIEW if there is one
    (authoritative), else the banner pipeline union when it actually matches the spec (a fact served
    directly by its pipelines, no view). The union is only trusted above CONFIDENT_PAIR so a
    mis-paired discovery (derived/agg variants of a different granularity) falls back to echo rather
    than ballooning the spec. None means echo."""
    if served_view is not None:
        if not banner_tables:
            return served_view
        resolved = copy.deepcopy(served_view)
        types = {}
        for table in banner_tables.values():
            for column in table.columns:
                canonical = canonical_type(column.bronze_type)
                if canonical:
                    types.setdefault(column.bronze_field.casefold(), set()).add(canonical)
        for column in resolved.columns:
            candidates = types.get(column.bronze_field.casefold(), set())
            if not canonical_type(column.bronze_type) and len(candidates) == 1:
                column.bronze_type = next(iter(candidates))
        return resolved
    if not banner_tables:
        return None
    union = union_code_tables(list(banner_tables.values()), name=fq)
    if _jaccard(_spec_bronze_set(view), _code_bronze_set(union)) >= CONFIDENT_PAIR:
        return union
    return None


def _echo_spec_rows(table, spec_cols, extra_tx=None, note="") -> list:
    """The proposed spec as a faithful echo of the SOURCE spec: every column kept as-is, no
    reconciliation. Used when the implementing code cannot be confidently identified. `note` lands in
    the Change column so a reviewer sees why it was not reconciled."""
    extra_tx = extra_tx or {}
    return [_spec_column_row(table, column, extra_tx, note) for column in spec_cols]


def _run_specs(specs, repo, pins, client, cache) -> dict:
    """Analyse every spec against the repo, accumulating report pieces. Extracted so the hybrid can
    run it twice: once to collect judgments (agent client), once to render from the seeded cache."""
    sections, roll, all_rows, cover_specs, all_proposals, all_items = [], [], [], [], [], []
    spec_props = []   # per-spec resulting spec (for the campaign-format proposed file): {table, source_system, rows}
    implementations = {}   # spec -> implementation files of a confident pairing, for code derivation
    for sp in specs:
        try:
            spec = parse_spec(sp)
        except Exception as error:
            if len(specs) == 1:
                raise
            # One specification the parser cannot read (an older template, for example) must not
            # cost the analysis of every other; the folder run lists it under failures.
            sections.append(f"## {os.path.basename(sp)}\n\nNot analysed: the specification could not be read "
                            f"({error}).\n")
            roll.append((os.path.basename(sp), "UNREADABLE"))
            continue
        ymls = pins.get(sp, [])
        if isinstance(spec, DimensionSpec):
            view = next((lt for lt in spec.layers if lt.layer in {"View", "Derived"}),
                        spec.layers[0] if spec.layers else None)
            tbl = view.table if view else ""
            fq = f"{view.schema}.{tbl}" if view else tbl
            paths = ymls if ymls else (
                _unpinned(_discover_dim_ymls(repo, tbl), pins)
                or _unpinned(_discover_by_output(repo, tbl, view.columns) if view else [], pins))
            # The served View layer is implemented by a CREATE VIEW, not the banner PySpark; resolve it
            # (across all --repo roots) so a dim with a served view but no banner pipeline still gets a
            # confident, reconciled proposed spec rather than an echo.
            served_view = find_view(repo, view.schema, view.table) if view is not None else None
            if not paths and served_view is None:
                sections.append(render_dimension(spec, [], [], missing=True))
                roll.append((fq, "MISSING_TABLE"))
                if view is not None:   # still emit a proposed spec: the source preserved, annotated
                    rows = _echo_spec_rows(fq, view.columns, _spec_transform_map(spec),
                                           note="no implementing pipeline or view found; spec preserved")
                    all_proposals += rows
                    spec_props.append({"table": tbl, "schema": view.schema, "source_system": "", "rows": rows,
                                       "source_path": sp, "drifts": ()})
                continue
            stem = _dim_stem(tbl)
            banner_tables, label_paths, cover_pipes = {}, {}, []
            for p in paths:
                label = os.path.basename(p).replace(".pipeline.yml", "")
                if label.lower().startswith(stem + "_"):
                    label = label[len(stem) + 1:]        # short banner label, e.g. "sap"
                banner_tables[label] = extract_code(p, repo)
                label_paths[label] = _relpath_multi(p, repo)
                cover_pipes.append((label, label_paths[label]))     # repo-relative
            # Discovery matches by name prefix, which sweeps in sibling tables (dim_x_address, _type)
            # that aren't this served dim. Keep only the pipelines that actually implement it (cover a
            # majority of the served columns) so drift AND the proposed spec reconcile to this table,
            # not a pile of siblings. Skip when pipelines were pinned explicitly - trust the pin.
            if view is not None and not ymls:
                keep = set(_implementers(view.columns, banner_tables))
                banner_tables = {lbl: c for lbl, c in banner_tables.items() if lbl in keep}
                label_paths = {lbl: p for lbl, p in label_paths.items() if lbl in keep}
                cover_pipes = [(lbl, p) for lbl, p in cover_pipes if lbl in keep]
            # A pipeline whose transform module was not found is incomplete: report it, and neither
            # derive nor reconcile the Presented layer from it.
            incomplete = {label: code.missing_modules for label, code in banner_tables.items()
                          if code.missing_modules}
            if not incomplete:
                implementations[sp] = list(dict.fromkeys(
                    [path for code in banner_tables.values() for path in code.source_module_paths]
                    + (served_view.source_module_paths if served_view is not None else [])))
            grouped = diff_dimension_grouped(spec, banner_tables, client, cache, view_code=served_view)
            grouped += [(Drift("MISSING_MODULE", banner_tables[label].name, "", module, "high",
                               f"{banner_tables[label].name} runs {module}, which was not found under --repo; "
                               "the spec is preserved, not reconciled"), [label])
                        for label, modules in incomplete.items() for module in modules]
            sections.append(render_dimension(
                spec, list(banner_tables), grouped, label_paths=label_paths,
                served_view=served_view.name if served_view is not None else ""))
            props = []
            extra_tx = _spec_transform_map(spec)
            pipeline_union = (union_code_tables(list(banner_tables.values()), name=fq)
                              if banner_tables else None)
            for layer in spec.layers:
                layer_fq = f"{layer.schema}.{layer.table}"
                if layer.layer in {"View", "Derived"}:
                    truth = _view_reconcile_target(served_view, banner_tables, layer, layer_fq)
                elif layer.layer == "Presented":
                    truth = None if incomplete else pipeline_union
                else:
                    truth = None
                if truth is not None:
                    layer_props = propose_spec(layer, truth)
                    sections.append(render_proposal(layer_fq, layer_props))
                    rows = _resulting_spec_rows(layer_fq, layer.columns, layer_props, extra_tx=extra_tx)
                else:
                    layer_props = []
                    rows = _echo_spec_rows(layer_fq, layer.columns, extra_tx,
                                           note="no authoritative implementation resolved; spec preserved")
                if layer is view:
                    props = layer_props
                all_proposals += rows
                spec_props.append({"table": layer.table, "schema": layer.schema, "source_system": "",
                                   "rows": rows, "source_path": sp,
                                   "drifts": [d for d, _ in grouped]})
            cover_specs.append({"spec_file": os.path.basename(sp), "table": fq, "pipelines": cover_pipes})
            all_set = set(banner_tables)
            pairs = [(d, "all" if set(b) == all_set else ", ".join(b)) for d, b in grouped]
            all_rows += [_drift_row(fq, d, pipes) for (d, pipes) in pairs]
            all_items += build_review_items(pairs, props, source_spec=sp, relation=fq)
            roll.append((fq, "MODULE_MISSING" if incomplete else f"{len(grouped)} drift(s)"))
            continue
        cands, pinned = [], False
        if ymls:
            code = _pinned_code(ymls, repo, spec)
            score, drifts, pinned = 1.0, diff(spec, code), True
            if client is not None:
                drifts += apply_transform_checks(spec, code, client, cache)
        else:
            cands = _unpinned(load_code_tables(repo, spec.source_system, spec.schema), pins)
            score, code, drifts = analyse_spec(spec, cands, client, cache)
        unreadable = _unreadable_candidates(spec, cands) if code is None else []
        drifts = list(drifts) + [
            Drift("MISSING_MODULE", candidate.name, "", module, "high",
                  f"{candidate.name} may implement this spec but runs {module}, which was not found under "
                  "--repo, so it could not be compared; spec preserved")
            for candidate in unreadable for module in candidate.missing_modules]
        section = render(spec, score, code, drifts, pinned=pinned)
        if code is None and cands:   # show alternatives so a wrong auto-pair is correctable via --yml
            top = pair(spec, cands)[:3]
            section += "\nTop candidates:\n" + "".join(
                f"- `{c.name}` ({sc:.2f})\n" for sc, c in top)
        sections.append(section)
        bronze_fq = f"{spec.catalog}.{spec.schema}.{spec.table}"
        # Trust the pairing enough to reconcile only when the score clears the bar and the code's
        # source filter matches the spec (a FILTER_MISMATCH means the wrong pipeline was paired).
        # Code whose transform module was not found is incomplete, so it never reconciles the spec.
        confident = (code is not None and (pinned or score >= CONFIDENT_PAIR)
                     and not any(d.kind == "FILTER_MISMATCH" for d in drifts)
                     and not code.missing_modules)
        props = []
        if confident:
            implementations[sp] = list(dict.fromkeys(code.source_module_paths))
            props = propose_spec(spec, code)
            sections.append(render_proposal(bronze_fq, props))
            rows = _resulting_spec_rows(bronze_fq, spec.columns, props)
        else:
            note = ("no implementing code found; spec preserved" if code is None else
                    f"transform module not found ({', '.join(code.missing_modules)}); "
                    "spec preserved, not reconciled" if code.missing_modules else
                    f"low-confidence pairing ({code.name} {score:.2f}); spec preserved, not reconciled")
            rows = _echo_spec_rows(bronze_fq, spec.columns, note=note)
        all_proposals += rows
        spec_props.append({"table": spec.table, "schema": spec.schema,
                           "source_system": spec.source_system, "rows": rows, "source_path": sp,
                           "drifts": drifts})
        bronze_pairs = [(d, code.name if code else "") for d in drifts]
        all_rows += [_drift_row(bronze_fq, d, pl) for (d, pl) in bronze_pairs]
        all_items += build_review_items(bronze_pairs, props, source_spec=sp, relation=_relation_name(spec))
        pipes = [(code.name, _relpath_multi(m, repo)) for m in code.source_module_paths] if code else []
        cover_specs.append({"spec_file": os.path.basename(sp), "table": bronze_fq, "pipelines": pipes})
        roll.append((bronze_fq, ("MODULE_MISSING" if unreadable else "MISSING_TABLE") if code is None else
                     "MODULE_MISSING" if code.missing_modules else f"{len(drifts)} drift(s)"))
    return {"sections": sections, "roll": roll, "all_rows": all_rows, "cover_specs": cover_specs,
            "all_proposals": all_proposals, "all_items": all_items, "spec_props": spec_props,
            "implementations": implementations}


def _template_placeholders(source_spec: str) -> list[tuple[str, str]]:
    """Header cells still holding the template's own instruction text (`<< Please replace ... >>`)."""
    if not str(source_spec).lower().endswith(".xlsx"):
        return []
    import zipfile
    from openpyxl import load_workbook
    try:
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message="Data Validation extension is not supported")
            book = load_workbook(source_spec, read_only=True, data_only=True)
    except (OSError, KeyError, ValueError, zipfile.BadZipFile):
        return []   # advisory: a workbook that cannot be opened is reported by the parser, not here
    try:
        return [(sheet.title, cell.coordinate) for sheet in book.worksheets
                if any(word in sheet.title.casefold() for word in ("header", "base object"))
                for row in sheet.iter_rows() for cell in row
                if isinstance(cell.value, str) and cell.value.strip().startswith("<<")]
    finally:
        book.close()


def _mapping_warning_items(source_spec: str, document: DimensionSpec) -> list[ReviewItem]:
    items = []
    relations = document_relations(document)
    for sheet, cell in _template_placeholders(source_spec) if relations else []:
        relation_name = _relation_name(relations[0])
        reason = (f"{sheet}!{cell} still holds the template instruction text; the corrected specification "
                  "leaves it empty. Fill it in the specification.")
        items.append(ReviewItem(
            _review_id(cell, "", sheet, "TEMPLATE_PLACEHOLDER", source_spec, relation_name),
            "TEMPLATE_PLACEHOLDER", "medium", "deterministic", "", "", cell, "", "",
            reason, None, source_spec, relation_name))
    for relation in relations:
        relation_name = _relation_name(relation)
        for warning in relation.warnings:
            items.append(ReviewItem(
                _review_id("", relation.layer, warning, "HUMAN_REVIEW_REQUIRED", source_spec, relation_name),
                "HUMAN_REVIEW_REQUIRED", "medium", "deterministic", "", relation.layer, "", warning, "",
                warning, None, source_spec, relation_name))
    return items


def mapping_review_items(input_path: str, repo: list[str], pins: dict | None = None) -> list[ReviewItem]:
    """Collect parser warnings and deterministic code findings for normal mapping composition."""
    paths = ([str(input_path)] if os.path.isfile(input_path)
             else sorted(str(path) for path in Path(input_path).glob("*")
                         if path.suffix.lower() in {".ods", ".xlsx"}))
    items = []
    for path in paths:
        try:
            document = parse_mapping_document(path)
        except Exception:
            continue
        items.extend(_mapping_warning_items(path, document))
        if repo:
            for relation in document_relations(document):
                relation_name = _relation_name(relation)
                code = (find_view(repo, relation.schema, relation.table)
                        if relation.layer in {"View", "Derived"} else None)
                pinned = (pins or {}).get(path, [])
                if code is not None:
                    drifts = diff(relation, code, layer=relation.layer, check_key=True)
                elif pinned:
                    # A pin holds for every step: compare only with the pinned pipelines.
                    code = _pinned_code(pinned, repo, relation)
                    drifts = diff(relation, code, layer=relation.layer)
                else:
                    candidates = _unpinned(load_code_tables(repo, relation.source_system, relation.schema), pins)
                    _score, code, drifts = analyse_spec(relation, candidates)
                if code is None:
                    items.append(ReviewItem(
                        _review_id("", relation.layer, "", "HUMAN_REVIEW_REQUIRED", path, relation_name),
                        "HUMAN_REVIEW_REQUIRED", "medium", "deterministic", "", relation.layer, "",
                        "no implementing code resolved", "", "No implementing code resolved for declared relation",
                        None, path, relation_name))
                    continue
                items.extend(build_review_items([(drift, code.name) for drift in drifts],
                                                propose_spec(relation, code), source_spec=path,
                                                relation=relation_name))
    return rank_review_items(items)


def _input_specs(spec: str) -> list[str]:
    return ([spec] if os.path.isfile(spec)
            else sorted(str(path) for path in Path(spec).glob("*")
                        if path.suffix.lower() in {".ods", ".xlsx"}))


def _unpinned(candidates: list, pins: dict) -> list:
    """Candidates an unpinned specification may pair with: every pipeline not pinned to another.

    A pinned pipeline belongs to its specification. When pipelines share their input columns (the
    SimilarWeb desktop, mobile and clicks pipelines), an unpinned specification could otherwise pair
    with a pipeline pinned elsewhere."""
    taken = {os.path.realpath(path) for paths in (pins or {}).values() for path in paths}
    if not taken:
        return candidates
    def path_of(candidate):
        return candidate if isinstance(candidate, str) else (candidate.source_module_paths or [""])[0]
    return [candidate for candidate in candidates if os.path.realpath(path_of(candidate)) not in taken]


def _pin_table(specs: list[str], pinned: list[str], pins_file: str | None, repos: list[str]) -> dict:
    """Pipelines pinned per specification path.

    `--pipeline` pins the one specification of a single-file run. A pins file pins specifications
    in a folder run: one line per pin, the specification's file name and a pipeline, separated by a
    comma or a tab; a specification may have several lines and `#` starts a comment."""
    table = {}
    if pinned:
        if len(specs) == 1:
            table[specs[0]] = _resolve_pinned_ymls(pinned, repos)
        else:
            print("--pipeline pins a single-specification run; use --pins <file> to pin specifications "
                  "in a folder run. Ignoring --pipeline.", file=sys.stderr)
    if pins_file:
        by_name = {os.path.basename(spec).casefold(): spec for spec in specs}
        by_name.update({Path(spec).stem.casefold(): spec for spec in specs})
        for number, raw in enumerate(Path(pins_file).read_text().splitlines(), 1):
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            parts = [part.strip().strip('"') for part in re.split(r"\t|,", line, maxsplit=1)]
            spec = by_name.get(parts[0].casefold()) if len(parts) == 2 else None
            if spec is None:
                print(f"--pins line {number}: no specification in this run matches {parts[0]!r}; ignoring",
                      file=sys.stderr)
                continue
            table.setdefault(spec, []).extend(_resolve_pinned_ymls([parts[1]], repos))
    return {spec: list(dict.fromkeys(ymls)) for spec, ymls in table.items() if ymls}


def _inventory_rows(path: str) -> list[tuple[str, str]]:
    """(specification file name, pipeline yml) pairs from a spec and code inventory.

    Reads the sheet of an .xlsx inventory whose header has "Spec file" and "yml file" columns (the
    Neutron inventory's Pipeline-wise sheet, the Wave 0 check's "Wave 0 pipelines"), or a .csv with
    those columns; rows without both are skipped."""
    if path.lower().endswith(".csv"):
        import csv
        with open(path, newline="") as handle:
            records = list(csv.DictReader(handle))
    else:
        from openpyxl import load_workbook
        book = load_workbook(path, read_only=True, data_only=True)
        records = []
        for sheet in book.worksheets:   # the sheet whose header has both columns, wherever it sits
            rows = list(sheet.iter_rows(values_only=True))
            at = next((index for index, row in enumerate(rows[:10])
                       if {"spec file", "yml file"} <= {str(cell or "").strip().casefold() for cell in row}), None)
            if at is not None:
                header = [str(cell or "").strip() for cell in rows[at]]
                records = [dict(zip(header, row)) for row in rows[at + 1:]]
                break
    pairs = []
    for record in records:
        spec, yml = str(record.get("Spec file") or "").strip(), str(record.get("yml file") or "").strip()
        if spec and yml and spec.casefold() not in {"none", "-"}:
            pairs.append((spec, yml))
    return pairs


def _inventory_pins(specs: list[str], inventory: str, repos: list[str], pins: dict) -> dict:
    """Pin each specification to the pipeline the inventory says implements it.

    Pairing by column names fails whenever the code renamed most of a specification's columns. The
    inventory already knows which pipeline implements which specification, so it decides. When it
    lists several pipelines for one specification (versions such as A071 and A071_v1), the one whose
    columns match the specification best is taken. Explicit pins win over the inventory."""
    by_spec = {}
    for spec_name, yml in _inventory_rows(inventory):
        by_spec.setdefault(spec_name.casefold(), []).append(yml)
        by_spec.setdefault(Path(spec_name).stem.casefold(), []).append(yml)
    added = {}
    for spec in specs:
        if spec in pins:
            continue
        listed = by_spec.get(os.path.basename(spec).casefold()) or by_spec.get(Path(spec).stem.casefold())
        if not listed:
            continue
        resolved = list(dict.fromkeys(path for path in (_resolve_pinned_yml(yml, repos) for yml in listed) if path))
        if not resolved:
            print(f"--inventory: none of the pipelines listed for {os.path.basename(spec)} were found under --repo",
                  file=sys.stderr)
            continue
        if len(resolved) > 1:
            try:
                relations = document_relations(parse_mapping_document(spec))
                wanted = set().union(*(_pairing_names(c.bronze_field for c in r.columns) for r in relations))
                resolved = [max(resolved, key=lambda yml: _jaccard(
                    wanted, _pairing_names(c.bronze_field for c in _best_output(extract_code(yml, repos), wanted).columns)))]
            except Exception:
                resolved = resolved[:1]
        added[spec] = resolved
    if added:
        print(f"--inventory: {len(added)} specification(s) paired with their pipeline from the inventory")
    return {**added, **pins}


def _resolve_pinned_ymls(pins: list[str], repos: list[str]) -> list[str]:
    ymls = []
    for raw in pins:
        resolved = _resolve_pinned_yml(raw, repos)
        if resolved is None:
            print(f"--pipeline: could not resolve {raw!r} to a .pipeline.yml under any --repo root; ignoring",
                  file=sys.stderr)
        else:
            ymls.append(resolved)
    return ymls


def _comparison_client(args, specs: list[str], pins: dict):
    pending = []
    parallel = args.concurrency > 1
    cache = {} if args.no_cache else load_cache(args.cache)
    if parallel:
        _run_specs(specs, args.repo, pins, make_agent_client(pending), cache)
        resolved, queried = resolve_pending_via_query(
            pending, cache, make_sql_ai_query_client(
                args.profile, args.warehouse_id, args.endpoint, args.ambient_workspace_auth),
            args.concurrency)
        print(f"SQL ai_query resolved {resolved}/{len(pending)} judgment(s) "
              f"({queried} queried {args.concurrency}-way; unsure residue routes to --agent)")
        client = make_cache_only_client()
    elif args.agent:
        client = make_agent_client(pending)
        args.no_cache = False
    elif args.ollama_model:
        client = make_ollama_client(args.ollama_model, args.ollama_host)
    elif args.profile or args.ambient_workspace_auth:
        client = make_sql_ai_query_client(
            args.profile, args.warehouse_id, args.endpoint, args.ambient_workspace_auth)
    else:
        client = None
    args._comparison_client = client
    return cache, client, pending, parallel


def _persist_judgments(args, pending: list[dict], cache: dict, parallel: bool) -> None:
    if args._comparison_client is not None and not args.no_cache:
        save_cache(args.cache, cache)
    residue = [item for item in pending if item["key"] not in cache]
    args._comparison_residue = residue
    if not (args.agent or parallel):
        return
    if residue:
        seen, unique = set(), []
        for item in residue:
            if item["key"] not in seen:
                seen.add(item["key"])
                unique.append(item)
        with open(args.pending, "w") as handle:
            json.dump(unique, handle, indent=2)
        sample = ", ".join(item["key"] for item in unique[:3])
        print(f"{len(unique)} judgment(s) pending. Key each verdict in {args.cache} by the EXACT "
              f'full "key" string from {args.pending} (not abbreviated) - e.g. {sample} - as '
              '{"<key>": {"verdict": "...", "reason": "..."}}, then re-run '
              "(deterministic drift is already in the report below)")
    else:
        try:
            os.remove(args.pending)
        except FileNotFoundError:
            pass
        print(f"all judgments resolved from {args.cache}; report is complete")


def _mapping_out_dir(spec: str, output: str | None) -> str:
    out_dir = output or str((Path(spec).parent if os.path.isfile(spec) else Path(spec)) / "mapping-output")
    return str(Path(out_dir).parent) if Path(out_dir).suffix.lower() in {".md", ".xlsx"} else out_dir


def _render_compatibility_report(args, comparison: dict, all_items: list[ReviewItem],
                                 *, write_specs=True) -> None:
    specs = _input_specs(args.spec)
    sections, roll, all_rows = comparison["sections"], comparison["roll"], comparison["all_rows"]
    cover_specs = comparison["cover_specs"]
    all_proposals, spec_props = comparison["all_proposals"], comparison["spec_props"]
    client = args._comparison_client
    residue = args._comparison_residue
    report_out = args.out
    if report_out and Path(report_out).suffix.lower() not in {".md", ".xlsx"}:
        Path(report_out).mkdir(parents=True, exist_ok=True)
        report_out = str(Path(report_out) / "drift-report.md")

    if args.apply:
        with open(args.apply) as handle:
            decisions = json.load(handle)
        if decisions.get("fingerprint") and decisions["fingerprint"] != review_fingerprint(all_items):
            print("warning: decisions.json fingerprint does not match current findings; "
                  "applying what still matches")
        print(run_apply(all_items, decisions.get("decisions", {}), report_out or "reviewed",
                        campaign_template=args.campaign_template))

    header = ["# Drift report", "", f"Specs analysed: {len(specs)}", ""]
    header += [f"- {name}: {status}" for name, status in roll] + [""]
    if args.agent or args.concurrency > 1:
        n_pending = len({item["key"] for item in residue})
        header += ([f"_LLM judgments: {n_pending} unsure residue - resolve via --agent and re-run._", ""]
                   if n_pending else ["_LLM judgments: all resolved; report is complete._", ""])
    if client is None:
        header += ["_Transform-equivalence (LLM) checks skipped: pass --profile <databricks> "
                   "with --warehouse-id <id>, or --ollama-model <name>._", ""]
    report = "\n".join(header) + "\n" + "\n".join(sections)

    if report_out and report_out.lower().endswith(".xlsx"):
        meta = {"generated": datetime.datetime.now().strftime("%Y-%m-%d %H:%M"),
                "repo": ", ".join(os.path.abspath(repo) for repo in args.repo),
                "model": getattr(client, "model_id", "") or "deterministic (no LLM checks)",
                "specs": cover_specs}
        write_xlsx(report_out, all_rows, meta, proposals=all_proposals)
        print(f"wrote {report_out} ({len(all_rows)} drift row(s))")
    elif report_out:
        with open(report_out, "w") as handle:
            handle.write(report)
        print(f"wrote {report_out}")
    else:
        print(report)

    if report_out and write_specs:
        prop_dir = os.path.join(os.path.dirname(os.path.abspath(report_out)) or ".", "proposed")
        count = 0
        for spec_proposal in spec_props:
            if not spec_proposal["rows"]:
                continue
            filename = campaign_spec_filename(spec_proposal.get("schema", ""), spec_proposal["table"],
                                              spec_proposal["source_system"])
            if count == 0:
                os.makedirs(prop_dir, exist_ok=True)
            source_path = spec_proposal["source_path"]
            rows = _campaign_review_rows(spec_proposal["rows"], source_path,
                                         spec_proposal.get("drifts", ()))
            relations = document_relations(parse_mapping_document(source_path))
            relation = next((item for item in relations
                             if item.table.casefold() == spec_proposal["table"].casefold()), relations[0])
            template = _template_for_relation(relation, args.campaign_template)
            write_canonical_workbook(template, os.path.join(prop_dir, filename), relation, rows,
                                     context=_render_context(source_path, relations))
            count += 1
        if count:
            print(f"wrote {count} layer-template proposed spec(s) to {prop_dir}")
    if report_out:
        review_path = write_or_remove_review_html(
            report_out, all_items,
            {"spec": ", ".join(name for name, _ in roll),
             "generated": datetime.datetime.now().isoformat(timespec="seconds")})
        if review_path:
            print(f"wrote {review_path} ({len(all_items)} finding(s))")


CODE_RESOLUTION_DIR = "code-resolution"
CODE_RESOLUTION_MANIFEST = "code-resolution.json"


def load_code_resolution(resolution_dir: str) -> dict[str, dict]:
    """The code-derived relations of a drift run, keyed by declared relation name.

    Fails closed when a derived workbook or an implementation file changed after derivation."""
    manifest = Path(resolution_dir) / CODE_RESOLUTION_MANIFEST
    if not manifest.is_file():
        return {}
    payload = json.loads(manifest.read_text())
    roots = {repo["id"]: Path(repo["root"]) for repo in payload.get("repositories", [])}
    resolved = {}
    for record in payload.get("resolved", []):
        spec = manifest.parent / record["spec"]
        if not spec.is_file() or _sha256(str(spec)) != record["sha256"]:
            raise ValueError(f"code-derived workbook changed after derivation: {spec}")
        for implementation in record["implementation_files"]:
            path = roots[implementation["repo"]] / implementation["relative_path"]
            if not path.is_file() or _sha256(str(path)) != implementation["sha256"]:
                raise ValueError(f"implementation changed after derivation: {path}; re-run the drift")
        resolved[_relation_name(record["mapped_relation"]).casefold()] = {
            "relation": document_relations(parse_mapping_document(str(spec)))[0],
            "record": record, "base": str(manifest.parent)}
    return resolved


def _resolve_from_code(args, comparison: dict, out_dir: str) -> dict[str, dict]:
    """Derive every confidently paired relation from live code with the code-authoritative engine.

    A derived relation's workbook and authoring plan become its corrected specification. Derivation
    never costs the drift report: a relation it cannot derive keeps its finding-based correction."""
    resolution_dir = os.path.join(out_dir, CODE_RESOLUTION_DIR)
    shutil.rmtree(resolution_dir, ignore_errors=True)    # never reuse a previous run's derivation
    implementations = comparison.get("implementations") or {}
    if not implementations:
        return {}
    try:
        import resolve_start_mode
        # Earlier runs in the same output folder derived the tables a Derived view reads.
        siblings = [path for path in Path(out_dir).parent.glob(
                        f"*/{CODE_RESOLUTION_DIR}/{CODE_RESOLUTION_MANIFEST}")
                    if path.parent.parent.resolve() != Path(out_dir).resolve()]
        result = resolve_start_mode.resolve(implementations, args.repo, resolution_dir, siblings,
                                            getattr(args, "raw_sources", None) or [],
                                            publish_pii_plain=bool(getattr(args, "publish_pii_plain", False)))
        resolved = load_code_resolution(resolution_dir)
    except Exception as error:   # advisory step; any derivation failure leaves the findings path intact
        shutil.rmtree(resolution_dir, ignore_errors=True)
        print(f"code derivation skipped: {error}", file=sys.stderr)
        return {}
    print(f"code derivation: {len(result['resolved'])} relation(s) derived from code, "
          f"{len(result['unresolved'])} kept from findings ({result['manifest']})")
    args._derivation = {"derived": len(result["resolved"]), "unresolved": result["unresolved"],
                        "pii_defaulted": _pii_defaulted(result["resolved"])}
    for entry in result["unresolved"]:
        relation = entry.get("relation") or {}
        print(f"  not derived: {relation.get('schema', '')}.{relation.get('table', '')}: {entry['reason']}",
              file=sys.stderr)
    return resolved


def _pii_defaulted(resolved: list) -> dict:
    """Columns the specification did not classify, defaulted to Non Personal, by output relation."""
    defaulted = {}
    for record in resolved:
        columns = [column["column"] for column in (record.get("generation") or {}).get("columns", ())
                   if column.get("pii") == "code_only_default"]
        if columns:
            defaulted[_relation_name(record["relation"]).casefold()] = columns
    return defaulted


def _write_run_summary(out_dir: str, result: dict, spec_count: int, derivation: dict) -> str:
    """One page per run: every output relation, how it was corrected, and what still needs attention."""
    from collections import Counter
    findings = {}
    for item in result.get("review_items", ()):
        relation = str(item.get("relation", "")).casefold()
        findings.setdefault(relation, Counter())[item.get("kind", "")] += 1
    rows, unclassified = [], []
    for output in result.get("outputs", ()):
        declared = output.get("mapped_relation") or output["relation"]
        relation = document_relations(parse_mapping_document(output["spec"]))[0]
        unclassified += [f"- `{_relation_name(output['relation'])}.{column.bronze_field}`"
                         for column in relation.columns
                         if str(column.pii or "").upper().startswith("TBD")]
        union = sum(len(column.contributors) > 1 for column in relation.columns)
        meta = sum(column.bronze_field.startswith("Meta_") for column in relation.columns)
        counts = findings.get(_relation_name(declared).casefold(), Counter())
        rows.append("| {} | {} | {} | {} | {} | {} | {} | {} |".format(
            _relation_name(declared), _relation_name(output["relation"]),
            output.get("correction_source", "spec"), output.get("authoring", "-"),
            len(relation.columns), union or "-", meta or "-",
            ", ".join(f"{kind} {count}" for kind, count in sorted(counts.items())) or "none"))
    not_derived = [f"- `{_relation_name(entry['relation'] or {'table': entry['spec']})}`: {entry['reason']}"
                   for entry in derivation.get("unresolved", ())]
    lines = [
        "# Drift run summary", "",
        f"- Generated: {datetime.datetime.now().isoformat(timespec='seconds')}",
        f"- Specifications: {spec_count}; output relations: {len(rows)}; status: `{result.get('status')}`",
        f"- Derived from code: {sum(output.get('correction_source') == 'code' for output in result.get('outputs', ()))}"
        f" of {len(rows)}",
        f"- Manifest: `{result.get('manifest', '')}`", "",
        "| Declared relation | Output relation | Correction | Authoring | Columns | Multi-source columns "
        "| Meta_ columns | Findings |",
        "|---|---|---|---|---|---|---|---|", *rows, ""]
    failed = [f"- `{os.path.basename(failure['path'])}`"
              + (f" ({_relation_name(failure['relation'])})" if failure.get("relation") else "")
              + f": {failure['error']}" for failure in result.get("failures", ())]
    if failed:
        lines += ["## Failed", "", "These were not written; every other relation completed.", "", *failed, ""]
    conflicted = [f"- `{_relation_name(conflict['relation'])}`: declared by "
                  + ", ".join(f"`{os.path.basename(source)}`" for source in conflict.get("sources", ()))
                  for conflict in result.get("conflicts", ())]
    if conflicted:
        lines += ["## Conflicts", "",
                  "Several specifications declare the same target, so none of them is written; correct the "
                  "target in the specification that is wrong.", "", *conflicted, ""]
    if not_derived:
        lines += ["## Not derived from code", "", *not_derived, ""]
    defaulted = [f"- `{relation}`: " + ", ".join(f"`{column}`" for column in columns)
                 for relation, columns in sorted((derivation.get("pii_defaulted") or {}).items())]
    if defaulted:
        lines += ["## PII defaulted: for designer review", "",
                  "These columns are not in the specification, so they are Non Personal by default and carry "
                  "no PII tag. The designers classify them when they review the reconciled specification.",
                  "", *defaulted, ""]
    if unclassified:
        lines += ["## PII classification needed", "",
                  "These columns have no PII classification: the code produces them but the specification does "
                  "not classify them. `contract-to-dbt` does not emit a table until each has one; set it in the "
                  "specification.",
                  "", *unclassified, ""]
    path = os.path.join(out_dir, "run-summary.md")
    with open(path, "w") as handle:
        handle.write("\n".join(lines))
    return path


# Top folders of a SharePoint spec export. Delivered paths start at one of them, so every run lands in
# the same tree whatever folder it was given.
_EXPORT_ROOTS = ("completed", "work in progress", "wip", "archive")


def _delivered_path(original: str, spec_root: str | None) -> Path:
    """Where a specification is delivered: its path from the export's own top folder, else from the
    folder the run was given."""
    parts = Path(original).parts
    for index in range(len(parts) - 2, -1, -1):
        if parts[index].casefold() in _EXPORT_ROOTS:
            return Path(*parts[index:])
    return Path(os.path.relpath(original, spec_root)) if spec_root else Path(os.path.basename(original))


_DELIVERY_COLUMNS = ["Specification", "Delivered workbook(s)", "Run", "Correction", "Findings",
                     "PII defaulted for designer review", "Notes"]


def _deliver_specs(deliver_dir: str, result: dict, spec_root: str, origins: dict, run_name: str,
                   pii_defaulted: dict | None = None) -> str:
    """Copy each specification's corrected workbooks to the delivery folder, mirroring its input path.

    The delivery folder keeps the latest corrected version of every specification run so far: a
    specification is written at the same relative path and file name it has in the input, or, when
    it declares several relations, as a folder of that name holding one workbook per relation. A
    rerun replaces that specification's earlier delivery. `delivery-index.xlsx` keeps one row per
    specification, updated in place."""
    from openpyxl import Workbook, load_workbook
    root = Path(deliver_dir)
    root.mkdir(parents=True, exist_ok=True)
    sources = result.get("sources") or {}
    findings = {}
    for item in result.get("review_items", ()):
        key = os.path.realpath(item.get("source_spec", ""))
        findings[key] = findings.get(key, 0) + 1
    correction = {output["spec"]: output.get("correction_source", "spec") for output in result.get("outputs", ())}
    rows = {}
    for source, workbooks in sources.items():
        if not workbooks:
            continue
        original = origins.get(source, source)
        relative = _delivered_path(original, spec_root)
        target_dir = root / relative.parent
        single = target_dir / (relative.stem + Path(workbooks[0]).suffix) if len(workbooks) == 1 else None
        for earlier in (target_dir / relative.name, target_dir / (relative.stem + ".xlsx"), target_dir / relative.stem):
            if earlier.is_dir():
                shutil.rmtree(earlier)
            elif earlier.exists():
                earlier.unlink()
        if single is not None:
            target_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy2(workbooks[0], single)
            written = [single]
        else:
            (target_dir / relative.stem).mkdir(parents=True, exist_ok=True)
            written = [target_dir / relative.stem / os.path.basename(workbook) for workbook in workbooks]
            for workbook, target in zip(workbooks, written):
                shutil.copy2(workbook, target)
        relation_of = {output["spec"]: _relation_name(output["relation"]).casefold()
                       for output in result.get("outputs", ()) if output.get("spec") and output.get("relation")}
        unclassified = sum(len((pii_defaulted or {}).get(relation_of.get(workbook, ""), ()))
                           for workbook in workbooks)
        rows[relative.as_posix()] = [relative.as_posix(), "\n".join(path.relative_to(root).as_posix() for path in written),
                                     run_name, ", ".join(sorted({correction.get(w, "spec") for w in workbooks})),
                                     findings.get(os.path.realpath(source), 0), unclassified, ""]
    for failure in result.get("failures", ()):
        original = origins.get(failure["path"], failure["path"])
        relative = _delivered_path(original, spec_root).as_posix()
        if relative not in rows:
            rows[relative] = [relative, "", run_name, "not delivered", "", "",
                              f"Latest run could not write it: {failure['error']}"]
    index = root / "delivery-index.xlsx"
    existing = {}
    if index.exists():
        sheet = load_workbook(index).active
        existing = {row[0]: list(row) for row in sheet.iter_rows(min_row=2, values_only=True) if row and row[0]}
    existing.update(rows)
    book = Workbook()
    sheet = book.active
    sheet.title = "Delivered specifications"
    sheet.append(_DELIVERY_COLUMNS)
    for key in sorted(existing):
        sheet.append(existing[key])
    book.save(index)
    return str(index)


def _run_user() -> str:
    """The workspace identity running the tool, for the run log."""
    if os.environ.get("DATABRICKS_USER"):
        return os.environ["DATABRICKS_USER"]
    try:
        from databricks.sdk import WorkspaceClient
        return WorkspaceClient().current_user.me().user_name
    except Exception:   # outside a workspace, or without the SDK
        return os.environ.get("USER") or "unknown"


def _append_run_log(log_path: str, out_dir: str, result: dict, spec_count: int, user: str = "") -> None:
    """Append one line per run to a shared run log, creating it on first use."""
    outputs = result.get("outputs", ())
    derived = sum(output.get("correction_source") == "code" for output in outputs)
    line = " | ".join((datetime.date.today().isoformat(), user or _run_user(), "spec-drift-detector", out_dir,
                       f"{spec_count} specs", str(result.get("status")),
                       f"{derived}/{len(outputs)} derived from code"))
    os.makedirs(os.path.dirname(os.path.abspath(log_path)), exist_ok=True)
    with open(log_path, "a") as handle:
        handle.write(line + "\n")


def _select_specs(root: str, terms: list[str]) -> list[str]:
    """Specifications under `root` whose file name contains one of `terms`, one per file name.

    A spec export holds the same specification under Completed and Work in progress, and older
    copies under Archive. Archive is left out, and a file name found in several folders is taken
    from Completed first, then any other folder, then Work in progress."""
    wanted = [term.casefold() for term in terms if term.strip()]
    found = []
    for directory, folders, names in os.walk(root):
        folders[:] = sorted(folder for folder in folders if folder.casefold() != "archive")
        found += [os.path.join(directory, name) for name in names
                  if Path(name).suffix.lower() in {".ods", ".xlsx"} and not name.startswith("~$")
                  and any(term in name.casefold() for term in wanted)]

    def rank(path: str) -> int:
        parts = [part.casefold() for part in Path(os.path.relpath(path, root)).parts[:-1]]
        return 0 if "completed" in parts else 2 if {"work in progress", "wip"} & set(parts) else 1

    chosen = {}
    for path in sorted(found, key=lambda path: (rank(path), path)):
        chosen.setdefault(os.path.basename(path).casefold(), path)
    return sorted(chosen.values())


def _stage_selected_specs(args) -> None:
    """Copy the selected specifications into the run folder and run on that copy.

    The original paths are kept so outputs can be traced and delivered back to where each
    specification came from."""
    if not getattr(args, "select", None):
        return
    if not args.out:
        raise SystemExit("--select needs --out: the selected specifications are copied into the run folder")
    selected = _select_specs(args.spec, args.select)
    if not selected:
        raise SystemExit(f"--select {args.select}: no specification under {args.spec} matches")
    staged = Path(args.out) / "selected-specs"
    if staged.exists():
        shutil.rmtree(staged)
    staged.mkdir(parents=True)
    args.spec_root, args.spec_origins = args.spec, {}
    for source in selected:
        target = staged / os.path.basename(source)
        shutil.copy2(source, target)
        args.spec_origins[str(target)] = source
    args.spec = str(staged)
    print(f"selected {len(selected)} specification(s) for {', '.join(args.select)} from {args.spec_root}")


def run_default_drift(args) -> dict:
    _stage_selected_specs(args)
    specs = _input_specs(args.spec)
    pins = _pin_table(specs, args.yml or [], getattr(args, "pins", None), args.repo)
    if getattr(args, "inventory", None):
        pins = _inventory_pins(specs, args.inventory, args.repo, pins)
    cache, client, pending, parallel = _comparison_client(args, specs, pins)
    comparison = _run_specs(specs, args.repo, pins, client, cache)
    items_by_id = {item.id: item for item in comparison["all_items"]}
    for item in mapping_review_items(args.spec, args.repo, pins):
        items_by_id.setdefault(item.id, item)
    all_items = rank_review_items(items_by_id.values())
    _persist_judgments(args, pending, cache, parallel)
    _render_compatibility_report(args, comparison, all_items, write_specs=False)

    out_dir = _mapping_out_dir(args.spec, args.out)
    code_resolution = _resolve_from_code(args, comparison, out_dir)
    result = (run_mapping_document(args.spec, args.campaign_template, out_dir=out_dir,
                                   review_items=all_items, corrected_specs=comparison["spec_props"],
                                   code_resolution=code_resolution)
              if os.path.isfile(args.spec)
              else run_mapping_directory(args.spec, args.campaign_template, out_dir=out_dir,
                                         review_items=all_items,
                                         corrected_specs=comparison["spec_props"],
                                         code_resolution=code_resolution))
    summary = _write_run_summary(out_dir, result, len(specs), getattr(args, "_derivation", {}))
    print(f"wrote {summary}")
    if getattr(args, "deliver", None):
        if "sources" not in result:   # a single-specification run
            result = {**result, "sources": {args.spec: [output["spec"] for output in result.get("outputs", ())
                                                         if output.get("spec")]}}
        spec_root = getattr(args, "spec_root", None) or (
            args.spec if os.path.isdir(args.spec) else os.path.dirname(args.spec))
        index = _deliver_specs(args.deliver, result, spec_root, getattr(args, "spec_origins", {}),
                               os.path.basename(os.path.normpath(out_dir)),
                               getattr(args, "_derivation", {}).get("pii_defaulted"))
        print(f"delivered corrected specifications to {args.deliver} ({index})")
    if getattr(args, "run_log", None):
        _append_run_log(args.run_log, out_dir, result, len(specs), getattr(args, "run_user", None) or "")
    return result


def run_normalize_only(args) -> dict:
    out_dir = _mapping_out_dir(args.spec, args.out)
    return (run_mapping_document(args.spec, args.campaign_template, out_dir=out_dir)
            if os.path.isfile(args.spec)
            else run_mapping_directory(args.spec, args.campaign_template, out_dir=out_dir))


def main(argv=None) -> int:
    import argparse
    raw_argv = list(argv) if argv is not None else sys.argv[1:]
    _repo_files_listed.cache_clear()   # each run lists the repository afresh, then reuses the listing
    _resolve_module_path_cached.cache_clear()
    missing = _missing_deps()
    if missing:
        print(f"missing Python deps - run:  pip install {' '.join(missing)}  then re-run")
        return 0
    ap = argparse.ArgumentParser(
        description="Report where a mapping has drifted from its implementing pipeline.yml and PySpark.",
        epilog="examples:\n"
               "  drift_detector.py spec.xlsx --repo /path/to/implementation --out ./run\n"
               "  drift_detector.py specs/ --repo /path/to/ingestion --repo /path/to/security --out ./run\n"
               "  drift_detector.py spec.xlsx --normalize-only --out ./run",
        formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("spec", help="a spec file (.ods Bronze or .xlsx Cleansed, Presented, or Derived Mapping) "
                                 "or a directory of them")
    ap.add_argument("--repo", action="append", default=[],
                    help="path to a code repo (read-only); repeatable - referenced transform modules "
                         "are resolved across every root")
    ap.add_argument("--pipeline", "--pipelines", "--yml", dest="yml", action="append", default=None,
                    help="pin the implementing pipeline(s), by .pipeline.yml, .py transform, or bare stem; "
                         "repeatable (single spec only; use --pins in a folder run). --pipelines / --yml "
                         "are aliases.")
    ap.add_argument("--publish-pii-plain", action="store_true",
                    help="publish code-derived relations from *_pii schemas under the plain schema "
                         "(customer_pii.x -> customer.x), for platforms that mask personal data on one table")
    ap.add_argument("--deliver", default=None,
                    help="delivery folder: each specification's corrected workbook(s) are copied to the same "
                         "relative path and file name as the input, replacing an earlier delivery, and "
                         "delivery-index.xlsx is updated")
    ap.add_argument("--select", action="append", default=None,
                    help="with a spec export folder as the spec path: run only specifications whose file name "
                         "contains this text (repeatable); searches subfolders, skips Archive, and takes "
                         "Completed before Work in progress")
    ap.add_argument("--inventory", default=None,
                    help="spec and code inventory (.xlsx with a Pipeline-wise sheet, or .csv) whose \"Spec file\" "
                         "and \"yml file\" columns pair each specification with its pipeline; explicit pins win")
    ap.add_argument("--pins", default=None,
                    help="file pinning pipelines per specification in a folder run: one line per pin, "
                         "specification file name and pipeline separated by a comma or a tab")
    ap.add_argument("--profile", default=None, help="Databricks profile for the LLM transform check")
    ap.add_argument("--ambient-workspace-auth", action="store_true",
                    help="use Databricks job credentials instead of a local profile")
    ap.add_argument("--warehouse-id", default=os.environ.get("DATABRICKS_WAREHOUSE_ID"),
                    help="Databricks SQL warehouse ID for ai_query (or DATABRICKS_WAREHOUSE_ID)")
    ap.add_argument("--endpoint", default="databricks-claude-sonnet-4-5",
                    help="Databricks AI endpoint passed to SQL ai_query (default: %(default)s)")
    ap.add_argument("--ollama-model", default=None,
                    help="run LLM checks against a local Ollama model instead of Databricks")
    ap.add_argument("--ollama-host", default="http://localhost:11434",
                    help="Ollama base URL (default: %(default)s)")
    ap.add_argument("--agent", action="store_true",
                    help="emit unresolved LLM judgments for Genie Code")
    ap.add_argument("--concurrency", type=int, default=1,
                    help="parallel Databricks transform judgments (default: %(default)s)")
    ap.add_argument("--out", default=None, help="work directory for manifests, reports, and proposed workbooks")
    ap.add_argument("--run-log", default=None, help="shared log file; one line is appended per run")
    ap.add_argument("--run-user", default=None,
                    help="name recorded in the run log; defaults to the workspace identity, which on a "
                         "cluster is the cluster's own")
    ap.add_argument("--raw-sources", action="append", default=[],
                    help="dbt sources manifest or folder naming each landing pipeline's raw table; defaults to "
                         "the manifests bundled with contract-to-dbt beside this accelerator")
    ap.add_argument("--campaign-template", default=None,
                    help="override the bundled layer template for every generated workbook")
    ap.add_argument("--cache", default=".drift_cache.json",
                    help="on-disk LLM verdict cache (default: %(default)s)")
    ap.add_argument("--pending", default="pending.json",
                    help="where to write unresolved agent judgments (default: %(default)s)")
    ap.add_argument("--no-cache", action="store_true", help="ignore cached LLM verdicts")
    ap.add_argument("--apply", default=None,
                    help="apply decisions exported from the compatibility review page")
    ap.add_argument("--normalize-only", action="store_true",
                    help="convert supported mappings to current canonical workbooks without code comparison")
    ap.add_argument("--compatibility-report", action="store_true",
                    help="deprecated alias for the default drift workflow")
    args = ap.parse_args(raw_argv)
    if args.normalize_only:
        provided = {token.split("=", 1)[0] for token in raw_argv if token.startswith("--")}
        incompatible = [name for name, value in {
            "--agent": args.agent,
            "--apply": args.apply,
            "--pipeline": args.yml,
            "--repo": args.repo,
            "--profile": args.profile,
            "--ambient-workspace-auth": args.ambient_workspace_auth,
            "--warehouse-id": "--warehouse-id" in provided,
            "--endpoint": "--endpoint" in provided,
            "--ollama-model": args.ollama_model,
            "--ollama-host": "--ollama-host" in provided,
            "--concurrency": "--concurrency" in provided,
            "--cache": "--cache" in provided,
            "--pending": "--pending" in provided,
            "--no-cache": args.no_cache,
            "--compatibility-report": args.compatibility_report,
        }.items() if value]
        if incompatible:
            ap.error(f"--normalize-only cannot be combined with {', '.join(incompatible)}")
        result = run_normalize_only(args)
    elif not args.repo:
        ap.error("default drift requires at least one --repo; use --normalize-only for format conversion")
    else:
        invalid = [path for path in args.repo
                   if not os.path.isdir(path) or not os.access(path, os.R_OK)]
        if invalid:
            ap.error(f"repository is not a readable directory: {invalid[0]}")
        if args.concurrency > 1 and not (args.profile or args.ambient_workspace_auth):
            ap.error("--concurrency > 1 requires --profile or --ambient-workspace-auth")
        if (args.profile or args.ambient_workspace_auth) and not args.warehouse_id:
            ap.error("Databricks SQL ai_query requires --warehouse-id")
        if args.compatibility_report:
            print("warning: --compatibility-report is deprecated; code comparison is now the default",
                  file=sys.stderr)
        result = run_default_drift(args)
    print(f"wrote {result['manifest']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
