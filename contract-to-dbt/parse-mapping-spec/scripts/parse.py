"""Parse a Kingfisher mapping spreadsheet into an ODCS v3.1.0 data contract dict + a constraint
brief the authoring agent writes against. Two template revisions share one grid parser:

- Bronze (`.ods`): `Header` + `Attributes` sheets, `Bronze *` column labels. SCD2 is the fixed
  pattern (Meta_ValidFromDateTime / Meta_ValidToDateTime / Meta_IsCurrent / Meta_IsDeleted); the
  Change-Data-Capture column tags Key columns (CPK hash) and Compare columns (version hash).
- Current (`.xlsx`): one or more canonical Header/Attributes pairs. `Source to Cleansed` uses the
  original labels; later transitions replace those prefixes with their source and target layers.
  Each pair is a typed, renamed projection with its own declared target relation.

Label-anchored: every column is located by matching its header LABEL (whitespace-normalised, so the
.xlsx wrapped headers match), never a fixed index, so the floating preamble above each grid does not
break parsing. Fails loud on an unrecognised template or an unknown data type (never a silent wrong
schema). Zero repo dependencies: stdlib + pandas + a spreadsheet engine (odf/openpyxl/xlrd).
"""
from __future__ import annotations
import hashlib
import importlib.util
import json
import re
import sys
import warnings
from pathlib import Path
import pandas as pd
import yaml

_pii_spec = importlib.util.spec_from_file_location(
    "pii_classification", Path(__file__).parents[2] / "scripts" / "pii_classification.py")
pii_classification = importlib.util.module_from_spec(_pii_spec)
_pii_spec.loader.exec_module(pii_classification)

_ENGINE = {".ods": "odf", ".xlsx": "openpyxl", ".xls": "xlrd"}
_TARGET_SCHEMA_REVIEW_PLACEHOLDER = "TBD_NEEDS_REVIEW"

_TYPE_MAP = {
    "string": "STRING", "bigint": "BIGINT", "long": "BIGINT", "integer": "INT", "int": "INT",
    "smallint": "SMALLINT", "short": "SMALLINT", "tinyint": "TINYINT",
    "timestamp": "TIMESTAMP", "datetime": "TIMESTAMP", "time": "TIME",
    "date": "DATE", "boolean": "BOOLEAN", "bool": "BOOLEAN", "double": "DOUBLE", "float": "FLOAT",
    "decimal": "DECIMAL", "binary": "BINARY", "map": "MAP<STRING,STRING>",
    "array": "ARRAY<STRING>", "struct": "STRUCT",
}

_LAYER_TEMPLATES = {
    "bronze": {"source": "Source", "target": "Bronze"},
    "silver": {"source": "Bronze", "target": "Silver"},
    "gold": {"source": "Silver", "target": "Gold"},
    "lite_gold": {"source": "Bronze / Silver / Gold*", "target": "Lite Gold"},
}

# Meta_ hash columns are md5 STRINGs as emitted by kingfisher_key / generate_scd2_and_meta_fields;
# the sheet may still declare them BIGINT (an xxhash64-era artifact). Override to STRING so the
# contract matches the macro output the agent is told to emit.
_MD5_HASH_COLS = {"Meta_RecordCPKHash", "Meta_RecordVersionHash"}

_BRONZE_PATTERN = """\
Fixed Kingfisher bronze-layer conventions - author TWO files: an EPHEMERAL eph_<name> staging model
and the final <name> model whose body is a single scd2() call. scd2() emits its own WITH clause, so
source_ref MUST be ref('eph_<name>'), never an in-model CTE. NO dbt snapshot; NO hand-rolled MERGE.

eph_<name>.sql (ephemeral staging):
- Header: `{{ config(materialized='ephemeral', meta={'scd2_record_cpk_hash': [<CDC Key columns>],
  'scd2_record_version_hash': [<CDC Compare columns>], 'banner_catalog': '<catalog>',
  'data_provider_key': '<key>'}) }}`. The meta lives HERE - it is where generate_scd2_and_meta_fields
  runs and reads it. (See the 'SCD2 config meta' values below.)
- DEDUP FIRST, over the RAW source columns, BEFORE typing. kingfisher_deduplication returns a whole
  SELECT (`select ... qualify row_number()=1`), so use it as a CTE BODY:
  `dedup as ( {{ kingfisher_deduplication('src', [<raw source fields for the CPK>],
  {'<raw slot/event ts col>': 'desc'}) }} )`. Use the mapping's real timestamp column - do NOT invent
  Meta_SlotDateTime if the source has none.
- Then a `typed` CTE (cast/rename per the mapping; explode the ORC JSON `param` with explode_param;
  empty-string -> NULL with empty_to_null), then `select *, {{ generate_scd2_and_meta_fields() }}`
  (emits Meta_DataProviderKey, Meta_BannerCatalog, Meta_RecordCPKHash, Meta_RecordVersionHash as md5
  hashes via kingfisher_key). Do NOT hand-roll the hashes.

<name>.sql (final SCD2 model) - body is ONE call, no config() (emit's schema.yml owns materialization
+ the enforced contract, keyed on Meta_ScdId):
  `{{ scd2(source_ref=ref('eph_<name>'),
  source_columns=[{'name':..,'data_type':..}, ...],
  load_type='incremental', date_marker='<typed ts column, e.g. order_ts>') }}`.
- source_columns = the eph_ model's OUTPUT columns ONLY = business columns + the four
  generate_scd2_and_meta_fields columns. Do NOT list the history columns (Meta_ValidFrom/To/IsCurrent/
  IsDeleted/Inserted/Updated/ScdId) - scd2() GENERATES and appends those.
- The final output (source_columns + scd2()'s seven history columns) must equal the contract's full
  column list. In the emit manifest: final model under `sql`, staging under
  `staging: {"eph_<name>": <path>}`."""

_CLEANSED_PATTERN = """\
Fixed Kingfisher cleansed-layer conventions (apply to the whole model):
- Cleansed is a typed, renamed projection of the source: cast each column to its Cleansed data type
  and rename from the source field name. No SCD2, no history tracking, no Meta_ columns.
- Preserve the source row grain (one cleansed row per source row).
- Convert empty strings to NULL where applicable."""


def _s(v: object) -> str:
    if v is None:
        return ""
    s = str(v).strip()
    return "" if s in ("nan", "NaN", "--") else s


def _norm(s: str) -> str:
    """Collapse internal whitespace for header-LABEL matching only (the .xlsx template wraps labels
    across lines, e.g. 'Cleansed\\nNullable\\n(TRUE/FALSE)'). Never applied to value cells."""
    return " ".join(s.split())


def _map_type(data_type: str) -> str:
    key = (data_type or "").strip().lower()
    if not key:
        # A named column with a blank type cell is a hard error, never a silent STRING default that
        # would ship a wrong schema into an enforced dbt contract.
        raise ValueError("missing data type for a mapped column")
    if key not in _TYPE_MAP:
        if re.fullmatch(r"(?:var)?char2?\(\d+\)", key):
            return "STRING"
        if re.fullmatch(r"(?:map|array|struct)<.+>|decimal\(\d+(?:,\d+)?\)", key):
            return key.upper()
        raise ValueError(f"unknown data type {data_type!r}")
    return _TYPE_MAP[key]


def _find_label_row(df: pd.DataFrame, label: str) -> int:
    for i in range(len(df)):
        for v in df.iloc[i]:
            if _norm(_s(v)) == label:
                return i
    raise ValueError(f"not a recognised mapping template: {label!r} header not found")


def _label_columns(df: pd.DataFrame, header_row: int, labels: list[str]) -> dict[str, int]:
    row = df.iloc[header_row]
    out: dict[str, int] = {}
    for j, v in enumerate(row):
        cell = _norm(_s(v))
        for label in labels:
            if label not in out and cell.startswith(label):
                out[label] = j
    missing = [x for x in labels if x not in out]
    if missing:
        raise ValueError(f"mapping template missing columns: {missing}")
    return out


def _find_labeled_value(df: pd.DataFrame, label_prefixes: list[str]) -> str:
    """Best-effort: find a header cell whose (normalised) text starts with any candidate label and
    return the value cell to its right, else directly below it. For header metadata like the banner
    catalog / data provider key that sit in the Header block, not the column grid. '' if not found."""
    for i in range(len(df)):
        for j, v in enumerate(df.iloc[i]):
            cell = _norm(_s(v)).lower()
            if any(cell.startswith(p.lower()) for p in label_prefixes):
                right = _s(df.iloc[i][j + 1]) if j + 1 < df.shape[1] else ""
                below = _s(df.iloc[i + 1][j]) if i + 1 < len(df) else ""
                if right:
                    return right
                if below and _norm(below).lower() not in (p.lower() for p in label_prefixes):
                    return below
    return ""


def _read(path: str) -> dict[str, pd.DataFrame]:
    ext = Path(path).suffix.lower()
    engine = _ENGINE.get(ext)
    if engine is None:
        raise ValueError(f"unsupported spreadsheet type {ext!r} (use .ods/.xlsx/.xls)")
    try:
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore",
                message=r"Data Validation extension is not supported and will be removed\Z",
                category=UserWarning,
            )
            return pd.read_excel(path, sheet_name=None, engine=engine, header=None)
    except ValueError:
        raise
    except Exception as err:
        raise ValueError(f"unreadable spreadsheet: {err}") from err


def _col_custom_props(transform: str, source_field: str, dq_rule: str) -> list[dict]:
    """Embed the mapping's transform/rename/DQ on the ODCS column so they persist and reach code-gen
    even when a saved contract is reopened. Order is stable: transform, source-field, dq."""
    cp = []
    if transform:
        cp.append({"property": "x-transform", "value": transform})
    if source_field:
        cp.append({"property": "x-source-field", "value": source_field})
    if dq_rule:
        cp.append({"property": "x-dq", "value": dq_rule})
    return cp


def _merge_classification(prop: dict, incoming: dict) -> None:
    current = next((cp for cp in prop.get("customProperties", [])
                    if cp.get("property") == "x-classification"), None)
    if current is None:
        prop.setdefault("customProperties", []).append(
            {"property": "x-classification", "value": incoming})
    elif current["value"] != incoming:
        conflicts = current["value"].get("conflicts", [current["value"]])
        if incoming not in conflicts:
            conflicts.append(incoming)
        current["value"] = {
            "state": "needs_review", "spec_value": "",
            "source_uc_tags": sorted({tag for item in conflicts
                                      for tag in item.get("source_uc_tags", [])}),
            "governed_tags": {}, "conflicts": conflicts,
        }


def _extract_grid(attrs: pd.DataFrame, *, field_name: str, data_type: str, source_field: str,
                  transform: str, nullable: str, source_key: str,
                  cdc: str | None, dq: str | None, flag_no_source: bool = False,
                  scd2: bool = False, source_relation: str | None = None,
                  pii: str | None = None, uc_tags: str | None = None) -> dict:
    hdr = _find_label_row(attrs, field_name)
    labels = [field_name, data_type, source_field, transform, nullable, source_key]
    if cdc:
        labels.append(cdc)
    if dq:
        labels.append(dq)
    if source_relation:
        labels.append(source_relation)
    col = _label_columns(attrs, hdr, labels)
    headings = attrs.iloc[hdr]
    pii_col = _column_index(headings, pii) if pii else None
    uc_tags_col = _column_index(headings, uc_tags) if uc_tags else None

    props, invariants, keys, compares, renames, transforms, dq_rules, contributors = [], [], [], [], [], [], [], []
    no_source: list[str] = []
    for i in range(hdr + 1, len(attrs)):
        row = attrs.iloc[i]
        name = _s(row[col[field_name]])
        if not name or name == field_name:
            continue
        spark_type = _map_type(_s(row[col[data_type]]))
        if name in _MD5_HASH_COLS:
            spark_type = "STRING"
        is_nullable = _s(row[col[nullable]]).upper() == "TRUE"
        key = _s(row[col[source_key]]).upper()
        pk = "PK" in key or "CPK" in key
        src = _s(row[col[source_field]])
        tx = _s(row[col[transform]])
        rule = _s(row[col[dq]]) if dq else ""
        relation = _s(row[col[source_relation]]) if source_relation else ""
        prop = {"name": name, "physicalType": spark_type}
        if not is_nullable:
            prop["required"] = True
            invariants.append(f"{name} IS NOT NULL")
        # A natural/primary key is unique in a batch projection, but NOT in an SCD2 history table:
        # the key repeats across versions. Marking it unique there emits a `unique` test that fails
        # the moment history exists. The SCD2 row surrogate (Meta_ScdId) is the unique column instead
        # (set below in _parse_bronze); the CPK is still captured via the CDC Key columns.
        if pk and not scd2:
            prop["primaryKey"] = True
        cp = _col_custom_props(tx, src, rule)
        if pii_col is not None:
            cp.append({"property": "x-classification", "value": pii_classification.classify_pii(
                _s(row[pii_col]), spark_type, _s(row[uc_tags_col]) if uc_tags_col is not None else "")})
        # A projection column with no source field can't be cast/renamed; it needs a derivation rule
        # or customer input. Surface it (cleansed path only; bronze Meta_ columns are macro-owned).
        if flag_no_source and not src:
            no_source.append(name)
            note = tx or "no source field in the mapping"
            cp.append({"property": "x-needs-derivation", "value": note})
        if cp:
            prop["customProperties"] = cp
        props.append(prop)
        if cdc:
            role = _s(row[col[cdc]])
            if role == "Key":
                keys.append(name)
            elif role == "Compare":
                compares.append(name)
        if src:
            renames.append(f"{src} -> {name}")
        # The md5 hash columns' sheet transforms say "xxhash64 of ..."; the KF macro owns them, so
        # drop those lines to avoid instructing the agent to hand-roll a conflicting hash.
        if tx and name not in _MD5_HASH_COLS:
            transforms.append(f"{name}: {tx}")
        if rule:
            dq_rules.append(f"{name}: {rule}")
        if source_relation:
            contributors.append({"target": name, "source_relation": relation,
                                 "source_field": src, "transform": tx})
    if not props:
        raise ValueError("mapping template has no target columns")
    primary_keys = [prop for prop in props if prop.get("primaryKey")]
    if len(primary_keys) == 1:
        primary_keys[0]["unique"] = True
    return {"props": props, "invariants": invariants, "keys": keys, "compares": compares,
            "renames": renames, "transforms": transforms, "dq_rules": dq_rules,
            "no_source": no_source, "contributors": contributors}


_RELATION_LOGIC_KEYS = frozenset({
    "join_condition", "join_type", "source_schema", "source_table",
    "source_transform", "temporary_name", "where_clause", "provenance",
})
_RELATION_LOGIC_STRING_KEYS = tuple(sorted(_RELATION_LOGIC_KEYS - {"provenance"}))
_PROVENANCE_KEYS = frozenset({"sheet", "row", "column"})


def _validate_relation_logic(logic: object, context: str = "relation_logic") -> list[dict]:
    if not isinstance(logic, list):
        raise ValueError(f"{context} must be a list")
    for index, item in enumerate(logic):
        if not isinstance(item, dict):
            raise ValueError(f"{context}[{index}] must be an object")
        missing = sorted(_RELATION_LOGIC_KEYS - item.keys())
        extra = sorted(item.keys() - _RELATION_LOGIC_KEYS)
        if missing or extra:
            details = []
            if missing:
                details.append(f"missing {', '.join(missing)}")
            if extra:
                details.append(f"unexpected {', '.join(extra)}")
            raise ValueError(f"{context}[{index}] must have exactly keys ({'; '.join(details)})")
        for key in _RELATION_LOGIC_STRING_KEYS:
            if not isinstance(item[key], str):
                raise ValueError(f"{context}[{index}].{key} must be a string")
        provenance = item["provenance"]
        if not isinstance(provenance, list):
            raise ValueError(f"{context}[{index}].provenance must be a list")
        for provenance_index, origin in enumerate(provenance):
            if not isinstance(origin, dict):
                raise ValueError(f"{context}[{index}].provenance[{provenance_index}] must be an object")
            missing = sorted(_PROVENANCE_KEYS - origin.keys())
            extra = sorted(origin.keys() - _PROVENANCE_KEYS)
            if missing or extra:
                details = []
                if missing:
                    details.append(f"missing {', '.join(missing)}")
                if extra:
                    details.append(f"unexpected {', '.join(extra)}")
                raise ValueError(f"{context}[{index}].provenance[{provenance_index}] must have exactly keys ({'; '.join(details)})")
            if not isinstance(origin["sheet"], str):
                raise ValueError(f"{context}[{index}].provenance[{provenance_index}].sheet must be a string")
            if not isinstance(origin["column"], str):
                raise ValueError(f"{context}[{index}].provenance[{provenance_index}].column must be a string")
            row = origin["row"]
            if isinstance(row, bool) or not isinstance(row, int) or row <= 0:
                raise ValueError(f"{context}[{index}].provenance[{provenance_index}].row must be a positive integer")
    return logic


def _relation_logic(attrs: pd.DataFrame, source_layer: str = "Source",
                    target_layer: str = "Cleansed") -> list[dict]:
    """Read the structured relation-logic note row emitted by canonical mapping workbooks."""
    hdr = _find_label_row(attrs, f"{target_layer} Field Name")
    source_relation = f"{source_layer} File/Table Name"
    labels = _label_columns(attrs, hdr, [source_relation, "Transformation Logic"])
    marker_rows = [i for i in range(hdr + 1, len(attrs))
                   if _s(attrs.iloc[i][labels[source_relation]]) == "__RELATION_LOGIC__"]
    if len(marker_rows) > 1:
        raise ValueError("canonical workbook must contain exactly one relation logic note row")
    if not marker_rows:
        return []
    value = _s(attrs.iloc[marker_rows[0]][labels["Transformation Logic"]])
    prefix = "RELATION LOGIC: "
    if not value.startswith(prefix):
        raise ValueError("malformed relation logic note row")
    try:
        parsed = json.loads(value[len(prefix):])
    except json.JSONDecodeError as err:
        raise ValueError("malformed relation logic JSON") from err
    return _validate_relation_logic(parsed)


def _quality(invariants: list[str]) -> list[dict]:
    return [{"type": "sql", "description": inv,
             "query": f"SELECT COUNT(*) FROM {{object}} WHERE NOT ({inv})", "mustBe": 0}
            for inv in invariants]


def _contract_dict(target: str, props: list[dict], invariants: list[str],
                   materialization: dict) -> dict:
    """The ODCS v3.1.0 envelope shared by both template revisions; only the target, columns, and the
    x-materialization value differ between bronze and cleansed."""
    return {
        "apiVersion": "v3.1.0", "kind": "DataContract", "version": "1.0.0", "status": "draft",
        "schema": [{"name": target, "logicalType": "object", "physicalType": "table",
                    "properties": props, "quality": _quality(invariants)}],
        "customProperties": [
            {"property": "x-conversion-target", "value": "dbt"},
            {"property": "x-provenance", "value": "authored"},
            {"property": "x-materialization", "value": materialization},
        ],
    }


def _parse_bronze(xl: dict[str, pd.DataFrame]) -> tuple[dict, str]:
    h = xl["Header"]
    hrow = _find_label_row(h, "Bronze Database Catalog Name")
    hc = _label_columns(h, hrow, ["Bronze Database Catalog Name",
                                  "Bronze Database Schema Name", "Bronze Table Name"])
    vals = h.iloc[hrow + 1]
    catalog, schema, table = (_s(vals[hc["Bronze Database Catalog Name"]]),
                              _s(vals[hc["Bronze Database Schema Name"]]),
                              _s(vals[hc["Bronze Table Name"]]))
    if not (catalog and schema and table):
        raise ValueError(f"Header block incomplete: {catalog!r}.{schema!r}.{table!r}")
    target = f"{catalog}.{schema}.{table}"

    g = _extract_grid(xl["Attributes"], field_name="Bronze Field Name",
                      data_type="Bronze Data Type", source_field="Source Field Name",
                      transform="BronzeTransformation Logic", nullable="BronzeNullable",
                      source_key="Source Key", cdc="Change Data Capture", dq=None, scd2=True,
                      pii="Bronze PII", uc_tags="Column Level UC Tags")

    # SCD2 row surrogate (emitted by scd2()): it, not the natural key, is the unique column and the
    # incremental merge key. Mark it unique if the mapping declares it.
    scd_id = next((p["name"] for p in g["props"] if p["name"] == "Meta_ScdId"), None)
    if scd_id:
        for p in g["props"]:
            if p["name"] == scd_id:
                p["unique"] = True

    # Banner catalog + data provider key drive the scd2 meta config; pull them from the Header block
    # if the template carries them (label varies), so the author sets config meta from real values.
    banner = _find_labeled_value(xl["Header"], ["Banner Catalog", "Banner"])
    provider = _find_labeled_value(xl["Header"], ["Data Provider Key", "Data Provider", "Provider Key"])

    mat = {"mode": "scd2", "keys": g["keys"], "compare": g["compares"],
           "valid_from": "Meta_ValidFromDateTime", "valid_to": "Meta_ValidToDateTime",
           "current_flag": "Meta_IsCurrent", "provenance": "authored"}
    if scd_id:
        mat["scd_id"] = scd_id
    if banner:
        mat["banner_catalog"] = banner
    if provider:
        mat["data_provider_key"] = provider
    contract = _contract_dict(target, g["props"], g["invariants"], mat)

    meta_lines = [
        f"  banner_catalog: {banner or 'NEEDS KINGFISHER INPUT (set in config meta)'}",
        f"  data_provider_key: {provider or 'NEEDS KINGFISHER INPUT (set in config meta)'}",
    ]
    brief = "\n".join([f"Target table: {target}", "", _BRONZE_PATTERN, "",
                       "SCD2 config meta (for generate_scd2_and_meta_fields):",
                       *meta_lines, "",
                       "SCD2 CDC Key columns (scd2_record_cpk_hash):",
                       *[f"  {c}" for c in g["keys"]], "",
                       "SCD2 CDC Compare columns (scd2_record_version_hash):",
                       *[f"  {c}" for c in g["compares"]], "",
                       "Column renames (source field -> bronze field):",
                       *[f"  {r}" for r in g["renames"]], "",
                       "Per-column transformation logic (apply verbatim where given):",
                       *[f"  {t}" for t in g["transforms"]]])
    return contract, brief


def _cleansed_target(attrs: pd.DataFrame) -> str:
    hdr = _find_label_row(attrs, "Cleansed Field Name")
    cols = _label_columns(attrs, hdr, ["Source File/Table Name"])
    for i in range(hdr + 1, len(attrs)):
        name = _s(attrs.iloc[i][cols["Source File/Table Name"]])
        if name:
            return name
    raise ValueError("Cleansed mapping: no Source File/Table Name to derive the model name")


def _canonical_relation(header: pd.DataFrame, attrs: pd.DataFrame,
                        target_layer: str = "Cleansed") -> dict[str, str] | None:
    """Read the current-format Header target block without mistaking a source relation for it."""
    label_sets = [
        (f"{target_layer} Database Catalog Name", f"{target_layer} Database Schema Name",
         f"{target_layer} Table Name"),
        ("Target Catalog", "Target Schema", "Target Table"),
    ]
    for labels in label_sets:
        found = [label for label in labels if any(
            _norm(_s(value)).startswith(label) for value in header.to_numpy().flat)]
        if found and len(found) != len(labels):
            missing = [label for label in labels if label not in found]
            raise ValueError("missing canonical Header labels: " + ", ".join(missing))
        if not found:
            continue
        try:
            row = _find_label_row(header, labels[0])
            columns = _label_columns(header, row, list(labels))
        except ValueError as err:
            raise ValueError("canonical Header target labels must share one row") from err
        values = header.iloc[row + 1] if row + 1 < len(header) else []
        relation = {"catalog": _s(values[columns[labels[0]]]),
                    "schema": _s(values[columns[labels[1]]]),
                    "table": _s(values[columns[labels[2]]])}
        if relation["schema"].casefold() == _TARGET_SCHEMA_REVIEW_PLACEHOLDER.casefold():
            relation["schema"] = ""
        if relation["table"]:
            return relation
        raise ValueError("canonical Header target is incomplete")
    return None


def _group_contributor_properties(props: list[dict], contributors: list[dict]) -> list[dict]:
    """Keep one ODCS property per target field and retain every source row that feeds it."""
    by_target: dict[str, dict] = {}
    for prop in props:
        target = prop["name"].casefold()
        existing = by_target.get(target)
        if existing is None:
            by_target[target] = prop
        else:
            incoming = next((cp["value"] for cp in prop.get("customProperties", [])
                             if cp.get("property") == "x-classification"), None)
            if incoming:
                _merge_classification(existing, incoming)
    contributor_groups: dict[str, list[dict]] = {}
    for contributor in contributors:
        target = contributor.pop("target").casefold()
        contributor_groups.setdefault(target, []).append(contributor)
    for target, prop in by_target.items():
        prop.setdefault("customProperties", []).append({
            "property": "x-source-contributors", "value": contributor_groups.get(target, []),
        })
    return list(by_target.values())


def _append_contract_property(contract: dict, name: str, value: object) -> None:
    contract["customProperties"].append({"property": name, "value": value})


def _cleansed_review_metadata(attrs: pd.DataFrame,
                              target_layer: str = "Cleansed") -> tuple[dict[str, dict], list[dict]]:
    """Return each row's effective review marker and the marker set used for the summary."""
    hdr = _find_label_row(attrs, f"{target_layer} Field Name")
    names = {_norm(_s(value)): index for index, value in enumerate(attrs.iloc[hdr])}
    comments = names.get("Comments")
    field = names.get(f"{target_layer} Field Name")
    if comments is None or field is None:
        return {}, []
    markers, effective = {}, []
    pattern = re.compile(r"^\s*(PROPOSAL|HUMAN REVIEW REQUIRED|ACCEPTED|REJECTED|DEFERRED)\s*:\s*(.*)\s*$", re.I)
    statuses = {"PROPOSAL": "proposal", "HUMAN REVIEW REQUIRED": "human_review_required",
                "ACCEPTED": "accepted", "REJECTED": "rejected", "DEFERRED": "deferred"}
    for row in range(hdr + 1, len(attrs)):
        name = _s(attrs.iat[row, field])
        review = None
        for line in _s(attrs.iat[row, comments]).splitlines():
            match = pattern.match(line)
            if not match:
                continue
            note = match.group(2)
            next_review = {"status": statuses[match.group(1).upper()], "note": note}
            if review is not None:
                next_review.update({key: review[key]
                                    for key in ("kind", "column", "current", "proposed")
                                    if key in review})
            try:
                payload = json.loads(note)
            except (json.JSONDecodeError, TypeError):
                payload = None
            if isinstance(payload, dict):
                for key in ("kind", "column", "current", "proposed"):
                    if key in payload:
                        next_review[key] = payload[key]
            review = next_review
        if review is not None:
            effective.append(review)
            if name:
                markers[name.casefold()] = review
    return markers, effective


def _classification_reviews(props: list[dict], relation: dict,
                            existing: list[dict]) -> list[dict]:
    reviewed = {_s(item.get("column")).casefold() for item in existing}
    result = []
    for prop in props:
        classification = next((cp["value"] for cp in prop.get("customProperties", [])
                               if cp.get("property") == "x-classification"), {})
        if classification.get("state") == "needs_review" and prop["name"].casefold() not in reviewed:
            result.append({
                "status": "human_review_required", "kind": "classification",
                "relation": relation, "column": prop["name"], "field": "PII",
                "current": classification.get("spec_value", ""), "proposed": None,
                "note": f"{prop['name']} needs an explicit PII level",
            })
    return result


def _column_index(row: pd.Series, *prefixes: str, after: int = -1) -> int | None:
    for prefix in prefixes:
        for index, value in enumerate(row):
            if index > after and _norm(_s(value)).startswith(prefix):
                return index
    return None


def _cell(row: pd.Series, index: int | None) -> str:
    return _s(row[index]) if index is not None else ""


def _qualified_relation(catalog: str, schema: str, table: str) -> str:
    values = [value for value in (catalog, schema, table)
              if value and value.casefold() != _TARGET_SCHEMA_REVIEW_PLACEHOLDER.casefold()]
    return ".".join(values)


def _layer_relation(header: pd.DataFrame, kind: str,
                    declared: dict | None = None) -> tuple[dict[str, str], dict]:
    target = _LAYER_TEMPLATES[kind]["target"]
    candidates = []
    for row_index in range(len(header) - 1):
        row = header.iloc[row_index]
        catalog = _column_index(row, f"{target} Database Catalog Name")
        schema = _column_index(row, f"{target} Database Schema Name")
        table = _column_index(row, f"{target} Table Name", f"{target} Fact or Dimension Table Name")
        if None in (catalog, schema, table):
            continue
        values = header.iloc[row_index + 1]
        candidate = {
            "catalog": _cell(values, catalog), "schema": _cell(values, schema),
            "table": _cell(values, table),
        }
        if candidate["table"]:
            candidates.append((candidate, {
                _norm(_s(row[index])): _cell(values, index)
                for index in range(len(row)) if _s(row[index])
            }))
    if declared:
        match = next((item for item in candidates
                      if item[0]["table"].casefold() == _s(declared.get("table")).casefold()), None)
        relation = {key: _s(declared.get(key)) for key in ("catalog", "schema", "table")}
        return relation, match[1] if match else {}
    if not candidates:
        raise ValueError(f"{target} Header target is incomplete")
    relation, metadata = candidates[0]
    for key in ("catalog", "schema"):
        if relation[key].casefold() == _TARGET_SCHEMA_REVIEW_PLACEHOLDER.casefold():
            relation[key] = ""
    return relation, metadata


def _sheet_snapshot(frame: pd.DataFrame, stop: int | None = None) -> list[dict]:
    rows = []
    for row_index in range(len(frame) if stop is None else min(len(frame), stop)):
        cells = [{"column": index + 1, "value": _s(value)}
                 for index, value in enumerate(frame.iloc[row_index]) if _s(value)]
        if cells:
            rows.append({"row": row_index + 1, "cells": cells})
    return rows


def _review_cells(xl: dict[str, pd.DataFrame], relation: dict,
                  target_field: str) -> list[dict]:
    items = []
    for sheet in ("Version History", "Header", "Attributes"):
        frame = xl.get(sheet)
        if frame is None:
            continue
        attribute_header = None
        target_index = None
        if sheet == "Attributes":
            try:
                attribute_header = _find_label_row(frame, target_field)
                target_index = _column_index(frame.iloc[attribute_header], target_field)
            except ValueError:
                pass
        for row_index in range(len(frame)):
            row = frame.iloc[row_index]
            for column_index, value in enumerate(row):
                if _s(value).casefold() != _TARGET_SCHEMA_REVIEW_PLACEHOLDER.casefold():
                    continue
                field = ""
                column = _cell(row, target_index)
                if attribute_header is not None and column_index < len(frame.iloc[attribute_header]):
                    field = _norm(_s(frame.iat[attribute_header, column_index]))
                if not field:
                    for previous in range(row_index - 1, max(-1, row_index - 8), -1):
                        if column_index < frame.shape[1] and _s(frame.iat[previous, column_index]):
                            field = _norm(_s(frame.iat[previous, column_index]))
                            break
                items.append({
                    "status": "human_review_required", "kind": "metadata",
                    "relation": relation, "column": column, "sheet": sheet,
                    "cell": f"R{row_index + 1}C{column_index + 1}", "field": field,
                    "current": _TARGET_SCHEMA_REVIEW_PLACEHOLDER, "proposed": None,
                    "note": f"{sheet} {field or 'unlabelled field'} needs review",
                })
    return items


def _parse_layer_workbook(xl: dict[str, pd.DataFrame], kind: str,
                          declared_relation: dict | None = None,
                          materialization: str | dict | None = None,
                          contract_layer: str = "",
                          ignore_inherited_template_meta: bool = False) -> tuple[dict, str]:
    if kind not in _LAYER_TEMPLATES:
        raise ValueError(f"unknown layer template kind: {kind}")
    header, attrs = xl["Header"], xl["Attributes"]
    source, target = (_LAYER_TEMPLATES[kind][name] for name in ("source", "target"))
    target_field = f"{target} Field Name"
    header_row = _find_label_row(attrs, target_field)
    headings = attrs.iloc[header_row]

    target_name = _column_index(headings, target_field)
    target_type = _column_index(headings, f"{target} Data Type")
    target_nullable = _column_index(headings, f"{target} Nullable")
    if None in (target_name, target_type, target_nullable):
        raise ValueError(f"{kind} Attributes target columns are incomplete")
    target_description = _column_index(headings, f"{target} Field Description")
    target_order = _column_index(headings, f"{target} Field Order", "Field Order")
    target_transform = _column_index(
        headings, f"{target} Transformation Logic", "Transformation Logic")
    target_key = _column_index(
        headings, f"{target} Key", "Change Data Capture", after=target_name)
    target_pii = _column_index(headings, f"{target} PII")
    target_length = _column_index(headings, f"{target} Length")
    target_precision = _column_index(headings, f"{target} Precision")
    target_sample = _column_index(headings, f"{target} Sample Data", "Sample Data", after=target_name)
    if target_sample is None:
        target_sample = _column_index(headings, "Sample Data")
    target_tags = _column_index(headings, "Column Level Unity Catalog Tags", "Column Level UC Tags")
    target_dq = _column_index(headings, "DQ Validation Rule(s)", after=target_name)
    advanced = _column_index(headings, "Advanced Business Rules")
    comments = _column_index(headings, "Comments")
    version = _column_index(headings, "Version Number")
    update_type = _column_index(headings, "Row update type in version")
    target_fk_relation = _column_index(headings, f"{target} Layer schema.table that FK joins to")
    target_fk_table = _column_index(headings, f"{target} PK Table for FK", "Gold PK Table for FK")
    target_fk_key = _column_index(headings, f"{target} PK Table Key for FK")

    source_field = _column_index(headings, f"{source} Field Name")
    source_order = _column_index(headings, f"{source} Field Order", "Field Order")
    source_type = _column_index(headings, f"{source} Data Type")
    source_description = _column_index(headings, "Field Description", after=-1)
    source_sample = _column_index(headings, "Sample Data")
    if source_sample is not None and source_sample > target_name:
        source_sample = None
    source_length = _column_index(headings, f"{source} Length")
    source_precision = _column_index(headings, f"{source} Precision")
    source_nullable = _column_index(headings, f"{source} Nullable")
    source_pii = _column_index(headings, f"{source} PII")
    source_key = _column_index(headings, f"{source} Key")
    source_fk_table = _column_index(headings, f"{source} System PK Table for FK")
    source_fk_key = _column_index(headings, f"{source} System PK Table Key for FK")
    source_dq = _column_index(headings, "DQ Validation Rule(s)")
    if source_dq is not None and source_dq > target_name:
        source_dq = None
    source_catalog = _column_index(headings, f"{source} Database Catalog Name")
    source_schema = _column_index(headings, f"{source} Database Schema Name")
    source_table = _column_index(headings, f"{source} File/Table Name", f"{source} Table Name")

    relation, target_header = _layer_relation(header, kind, declared_relation)
    props, by_name, contributors, renames, transforms, dq_rules = [], {}, {}, [], [], []
    for row_index in range(header_row + 1, len(attrs)):
        row = attrs.iloc[row_index]
        name = _cell(row, target_name)
        if not name or name == target_field:
            continue
        if (ignore_inherited_template_meta and name.startswith("Meta_")
                and "Inherited from approved layer template" in _cell(row, comments)):
            continue
        raw_type = _cell(row, target_type)
        physical_type = (raw_type if raw_type.casefold() == _TARGET_SCHEMA_REVIEW_PLACEHOLDER.casefold()
                         else _map_type(raw_type))
        classification = pii_classification.classify_pii(
            _cell(row, target_pii), raw_type, _cell(row, target_tags))
        key = name.casefold()
        prop = by_name.get(key)
        if prop is None:
            prop = {"name": name, "physicalType": physical_type}
            description = _cell(row, target_description)
            if description:
                prop["description"] = description
            nullable = _cell(row, target_nullable).upper()
            if nullable == "FALSE":
                prop["required"] = True
            role = _cell(row, target_key).upper()
            if "PK" in role or "CPK" in role:
                prop["primaryKey"] = True
            metadata = {
                "field_order": _cell(row, target_order),
                "pii": _cell(row, target_pii), "length": _cell(row, target_length),
                "precision": _cell(row, target_precision), "sample_data": _cell(row, target_sample),
                "uc_tags": _cell(row, target_tags), "advanced_business_rules": _cell(row, advanced),
                "fk_relation": _cell(row, target_fk_relation), "fk_table": _cell(row, target_fk_table),
                "fk_key": _cell(row, target_fk_key), "version": _cell(row, version),
                "row_update_type": _cell(row, update_type), "comments": _cell(row, comments),
                "source_type": _cell(row, source_type),
                "source_order": _cell(row, source_order),
                "source_description": _cell(row, source_description),
                "source_sample_data": _cell(row, source_sample),
                "source_length": _cell(row, source_length),
                "source_precision": _cell(row, source_precision),
                "source_nullable": _cell(row, source_nullable), "source_pii": _cell(row, source_pii),
                "source_key": _cell(row, source_key),
                "source_fk_table": _cell(row, source_fk_table),
                "source_fk_key": _cell(row, source_fk_key),
                "source_dq": _cell(row, source_dq),
            }
            cp = _col_custom_props(_cell(row, target_transform), _cell(row, source_field),
                                   _cell(row, target_dq))
            cp.append({"property": "x-mapping-metadata",
                       "value": {name: value for name, value in metadata.items() if value}})
            cp.append({"property": "x-classification", "value": classification})
            if physical_type == _TARGET_SCHEMA_REVIEW_PLACEHOLDER:
                cp.append({"property": "x-needs-type-review", "value": raw_type})
            prop["customProperties"] = cp
            props.append(prop)
            by_name[key] = prop
        else:
            _merge_classification(prop, classification)
        src_table = _cell(row, source_table)
        source_relation = _qualified_relation(
            _cell(row, source_catalog), _cell(row, source_schema), src_table)
        contributor = {"source_relation": source_relation,
                       "source_field": _cell(row, source_field),
                       "transform": _cell(row, target_transform)}
        contributors.setdefault(key, []).append(contributor)
        if contributor["source_field"]:
            renames.append(f"{contributor['source_field']} -> {name}")
        if contributor["transform"]:
            transforms.append(f"{name}: {contributor['transform']}")
        dq = _cell(row, target_dq)
        fk_table = _cell(row, target_fk_table) or _cell(row, target_fk_relation)
        fk_key = _cell(row, target_fk_key)
        if fk_table and fk_key and "maps to" not in dq.casefold():
            dq = f"{dq}\nF: Maps to {fk_table.rsplit('.', 1)[-1]}.{fk_key}" if dq else (
                f"F: Maps to {fk_table.rsplit('.', 1)[-1]}.{fk_key}")
            existing_dq = next((cp for cp in prop["customProperties"]
                                if cp["property"] == "x-dq"), None)
            if existing_dq:
                existing_dq["value"] = dq
            else:
                prop["customProperties"].append({"property": "x-dq", "value": dq})
        if dq:
            dq_rules.append(f"{name}: {dq}")
    if not props:
        raise ValueError(f"{kind} workbook has no target columns")
    primary_keys = [prop for prop in props if prop.get("primaryKey")]
    if len(primary_keys) == 1:
        primary_keys[0]["unique"] = True
    for prop in props:
        prop.setdefault("customProperties", []).append({
            "property": "x-source-contributors", "value": contributors[prop["name"].casefold()]})

    mode = materialization.get("mode") if isinstance(materialization, dict) else materialization
    contract = _contract_dict(relation["table"], props,
                              [f"{prop['name']} IS NOT NULL" for prop in props if prop.get("required")],
                              {"mode": mode or "view", "provenance": "live-code mapping"})
    _append_contract_property(contract, "x-relation", relation)
    _append_contract_property(contract, "x-layer", (_s(contract_layer) or kind).casefold())
    workbook_metadata = {
        "template_kind": kind, "target": target_header,
        "header_rows": _sheet_snapshot(header),
        "attribute_preamble": _sheet_snapshot(attrs, header_row),
        "version_history": _sheet_snapshot(xl["Version History"])
        if "Version History" in xl else [],
    }
    _append_contract_property(contract, "x-workbook-metadata", workbook_metadata)

    comment_markers, comment_reviews = _cleansed_review_metadata(attrs, target)
    reviews = _review_cells(xl, relation, target_field) + comment_reviews
    reviews.extend(_classification_reviews(props, relation, reviews))
    for prop in props:
        related = [item for item in reviews
                   if _s(item.get("column")).casefold() == prop["name"].casefold()]
        marker = comment_markers.get(prop["name"].casefold())
        if marker:
            related.append(marker)
        if related:
            prop.setdefault("customProperties", []).append({"property": "x-review", "value": related[0]})
    if reviews:
        summary = {"proposal": 0, "human_review_required": 0, "accepted": 0,
                   "rejected": 0, "deferred": 0}
        for review in reviews:
            if review.get("status") in summary:
                summary[review["status"]] += 1
        _append_contract_property(contract, "x-review-summary", summary)
        _append_contract_property(contract, "x-review-items", reviews)
        _append_contract_property(contract, "x-metadata-review-count",
                                  len([item for item in reviews if item.get("kind") == "metadata"]))

    brief = "\n".join([
        f"Target table: {_qualified_relation(relation['catalog'], relation['schema'], relation['table'])}",
        "", f"Official {kind} layer template. Emit exactly the contract columns, including Meta_ fields.",
        "Use the declared dependencies, external sources, and relation logic. Do not apply the legacy",
        "cleansed rule that removes metadata columns.", "", "Column renames:",
        *[f"  {item}" for item in renames], "", "Per-column transformations:",
        *[f"  {item}" for item in transforms], "", "Per-column DQ rules:",
        *[f"  {item}" for item in dq_rules],
    ])
    return contract, brief


def _parse_cleansed(xl: dict[str, pd.DataFrame],
                    header_sheet: str = "Source to Cleansed - Header",
                    attributes_sheet: str = "Source to Cleansed - Attributes",
                    source_layer: str = "Source", target_layer: str = "Cleansed") -> tuple[dict, str]:
    attrs = xl[attributes_sheet]
    relation = _canonical_relation(xl[header_sheet], attrs, target_layer)
    target = relation["table"] if relation else _cleansed_target(attrs)
    g = _extract_grid(attrs, field_name=f"{target_layer} Field Name",
                      data_type=f"{target_layer} Data Type",
                      source_field=f"{source_layer} Field Name", transform="Transformation Logic",
                      nullable=f"{target_layer} Nullable", source_key=f"{source_layer} Key", cdc=None,
                      dq="DQ Validation Rule(s)", flag_no_source=True,
                      source_relation=f"{source_layer} File/Table Name",
                      pii=f"{target_layer} PII", uc_tags="Column Level UC Tags")
    relation_logic = _relation_logic(attrs, source_layer, target_layer)
    if relation:
        g["props"] = _group_contributor_properties(g["props"], g["contributors"])
        g["invariants"] = [f"{prop['name']} IS NOT NULL" for prop in g["props"]
                           if prop.get("required")]
        primary_keys = [prop for prop in g["props"] if prop.get("primaryKey")]
        for prop in primary_keys:
            prop.pop("unique", None)
        if len(primary_keys) == 1:
            primary_keys[0]["unique"] = True
    contract = _contract_dict(target, g["props"], g["invariants"],
                              {"mode": "view" if relation else "batch", "provenance": "authored"})
    if relation_logic:
        _append_contract_property(contract, "x-relation-logic", relation_logic)
    if relation:
        _append_contract_property(contract, "x-relation", relation)
        _append_contract_property(contract, "x-layer", target_layer.casefold())
    else:
        _append_contract_property(
            contract, "x-warning",
            "Canonical Header target is absent; using Source File/Table Name for compatibility.")
    review_metadata, effective_reviews = _cleansed_review_metadata(attrs, target_layer)
    classification_reviews = _classification_reviews(
        g["props"], relation or {"catalog": "", "schema": "", "table": target}, effective_reviews)
    effective_reviews.extend(classification_reviews)
    review_metadata.update({review["column"].casefold(): review for review in classification_reviews})
    summary = {"proposal": 0, "human_review_required": 0, "accepted": 0, "rejected": 0, "deferred": 0}
    for review in effective_reviews:
        summary[review["status"]] += 1
    for prop in g["props"]:
        review = review_metadata.get(prop["name"].casefold())
        if review:
            prop.setdefault("customProperties", []).append({"property": "x-review", "value": review})
    if any(summary.values()):
        contract["customProperties"].append({"property": "x-review-summary", "value": summary})
        contract["customProperties"].append({"property": "x-review-items", "value": effective_reviews})
    if g["no_source"]:
        # These columns are declared but have no source field: they need a derivation rule or
        # customer input (e.g. KF's Meta_DataProviderKey "ask Designer"). Surface, never fabricate.
        warn = ("Columns with no source mapping (need a derivation rule or Kingfisher input): "
                + ", ".join(g["no_source"]))
        contract["customProperties"].append({"property": "x-warning", "value": warn})
    brief_parts = [f"Target table: {target}", "", _CLEANSED_PATTERN, "",
                   f"Transition: {source_layer} -> {target_layer}", ""]
    if relation_logic:
        brief_parts += ["Relation logic:", *[f"  {json.dumps(item, sort_keys=True)}" for item in relation_logic], ""]
    if g["no_source"]:
        brief_parts += ["Columns needing a derivation rule or customer input (no source field):",
                        *[f"  {c}" for c in g["no_source"]], ""]
    pending = summary["proposal"] + summary["human_review_required"]
    if pending:
        brief_parts += ["Pending review markers:",
                        f"  {summary['proposal']} PROPOSAL",
                        f"  {summary['human_review_required']} HUMAN REVIEW REQUIRED", ""]
    if summary["deferred"]:
        brief_parts += ["Deferred review markers:", f"  {summary['deferred']} DEFERRED", ""]
    brief_parts += ["Column renames (source field -> cleansed field):",
                    *[f"  {r}" for r in g["renames"]], "",
                    "Per-column transformation logic (apply verbatim where given):",
                    *[f"  {t}" for t in g["transforms"]], "",
                    "Per-column DQ validation rules (enforce as checks where given):",
                    *[f"  {r}" for r in g["dq_rules"]]]
    return contract, "\n".join(brief_parts)


def _name_warning(path: str, derived: str) -> str:
    """Surface a likely mapping data error: the workbook's own entity (last dotted segment of the
    filename, e.g. Fivetran.braze.Segment -> Segment) disagreeing with the table name the sheet
    derives. We can't fix the customer's data, but we must not convert it silently."""
    stem = Path(path).stem
    if "." not in stem:  # only KF-style dotted filenames carry an entity to check against
        return ""
    expected = stem.split(".")[-1].strip()
    derived_last = derived.split(".")[-1]
    if not expected or expected.lower() == derived_last.lower() or expected.lower() in derived_last.lower():
        return ""
    return (f"Possible mapping data error: workbook entity '{expected}' but the sheet derives table "
            f"name '{derived}'. Check the Source File/Table Name column - it may be mislabelled.")


def _layer_template_kind(xl: dict[str, pd.DataFrame]) -> str | None:
    if not {"Header", "Attributes"} <= xl.keys():
        return None
    attrs = xl["Attributes"]
    values = {_norm(_s(value)) for value in attrs.to_numpy().flat if _s(value)}
    # Legacy Header/Attributes workbooks also contain Bronze Field Name. The current official
    # package is identified by the governance columns that arrived with the layer templates.
    if not any(value.startswith("Column Level UC Tags")
               or value.startswith("Column Level Unity Catalog Tags") for value in values):
        return None
    for kind in ("lite_gold", "gold", "silver", "bronze"):
        config = _LAYER_TEMPLATES[kind]
        if f"{config['target']} Field Name" in values:
            return kind
    return None


def parse_mapping(path: str) -> tuple[dict, str]:
    xl = _read(path)
    layer_kind = _layer_template_kind(xl)
    if layer_kind:
        contract, brief = _parse_layer_workbook(xl, layer_kind)
    elif "Source to Cleansed - Attributes" in xl and "Source to Cleansed - Header" in xl:
        contract, brief = _parse_cleansed(xl)
    elif "Attributes" in xl and "Header" in xl:
        contract, brief = _parse_bronze(xl)
    else:
        raise ValueError(
            "not a recognised mapping template: need Header/Attributes (bronze) or "
            "'Source to Cleansed - Header/Attributes' (cleansed) sheets")
    warn = _name_warning(path, contract["schema"][0]["name"])
    if warn:
        contract["customProperties"].append({"property": "x-warning", "value": warn})
        brief = "WARNING: " + warn + "\n\n" + brief
    return contract, brief


def _contract_property(contract: dict, name: str) -> dict | None:
    return next((prop for prop in contract["customProperties"] if prop["property"] == name), None)


def _review_item_key(item: dict) -> tuple[object, str]:
    status, note = item.get("status"), _s(item.get("note"))
    prefix = "human review required:"
    if status == "human_review_required" and note.casefold().startswith(prefix):
        note = note[len(prefix):].strip()
    return status, note


def _safe_node_id(relation: dict[str, str]) -> str:
    parts = [relation.get("schema", ""), relation.get("table", "")]
    node_id = "__".join(part for part in parts if part)
    return re.sub(r"[^A-Za-z0-9_]+", "_", node_id).strip("_") or "relation"


def _external_source_entries(sources: list[str | dict]) -> list[dict[str, str]]:
    entries, seen = [], set()
    for source in sources:
        if isinstance(source, dict):
            relation = _s(source.get("relation"))
            source_name = _s(source.get("source_name"))
            if not relation or not source_name:
                raise ValueError("external source objects require relation and source_name")
        else:
            relation = source
            source_name = re.sub(r"[^A-Za-z0-9_]+", "_", relation).strip("_") or "source"
        if source_name.casefold() in seen:
            raise ValueError(f"external source names collide: {relation}")
        seen.add(source_name.casefold())
        entries.append({"relation": relation, "source_name": source_name})
    return entries


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _approved_implementation_hashes(output: dict) -> set[str]:
    return {
        item["sha256"] for item in output.get("implementation_files", [])
        if isinstance(item, dict) and isinstance(item.get("sha256"), str)
    }


def _validated_origin(output: dict) -> dict | None:
    if output.get("authoring_evidence") is not None:
        raise ValueError("implementation authoring evidence is not a compiler input; provide an authoring plan")
    origin = output.get("origin")
    if origin is None:
        return None
    if not isinstance(origin, dict) or origin.get("mode") not in {"design", "migration"}:
        raise ValueError("manifest origin mode must be design or migration")
    if origin["mode"] == "design":
        if not isinstance(origin.get("approved_by"), str) or not origin["approved_by"].strip():
            raise ValueError("design origin requires approved_by")
    else:
        hashes = _approved_implementation_hashes(output)
        if not hashes or any(not re.fullmatch(r"[0-9a-fA-F]{64}", value) for value in hashes):
            raise ValueError("migration origin requires checksummed implementation_files")
    return origin


def _manifest_member(manifest: Path, value: object, label: str, *, portable: bool) -> Path:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{label} path must be a non-empty string")
    root = manifest.resolve().parent
    path = Path(value)
    if portable and path.is_absolute():
        raise ValueError(f"{label} path must be relative in a portable manifest: {value}")
    candidate = path.resolve() if path.is_absolute() else (root / path).resolve()
    if not candidate.is_relative_to(root):
        raise ValueError(f"{label} path escapes the manifest directory: {value}")
    return candidate


def _verified_member(manifest: Path, record: dict, path_key: str, label: str,
                     *, portable: bool, checksum_required: bool) -> tuple[Path, bytes]:
    path = _manifest_member(manifest, record.get(path_key), label, portable=portable)
    try:
        value = path.read_bytes()
    except OSError as err:
        raise ValueError(f"unreadable {label}: {path}") from err
    checksum = record.get("sha256")
    if checksum_required and not isinstance(checksum, str):
        raise ValueError(f"{label} checksum is missing: {path}")
    if checksum is not None and (not isinstance(checksum, str) or _sha256_bytes(value) != checksum):
        raise ValueError(f"{label} checksum mismatch: {path}")
    return path, value


def parse_document_manifest(manifest_path: str, out_dir: str) -> list[dict]:
    """Parse every current-format workbook in a document manifest into contract artifacts."""
    import yaml

    source = Path(manifest_path)
    try:
        manifest = json.loads(source.read_text())
    except (OSError, json.JSONDecodeError) as err:
        raise ValueError(f"unreadable document manifest: {err}") from err
    if not isinstance(manifest, dict) or manifest.get("schema_version") not in {1, 2}:
        raise ValueError("document manifest schema_version must be 1 or 2")
    schema_version = manifest["schema_version"]
    findings_only = (manifest.get("code_authoritative") is True
                     and isinstance(manifest.get("inconsistency_summary"), dict))
    outputs = manifest.get("outputs")
    if not isinstance(outputs, list):
        raise ValueError("document manifest outputs must be a list")
    relation_rewrites = {}
    if schema_version == 2:
        for output in outputs:
            mapped, actual = output.get("mapped_relation"), output.get("relation")
            if not isinstance(mapped, dict) or not isinstance(actual, dict):
                continue
            before = _qualified_relation(*(_s(mapped.get(key))
                                           for key in ("catalog", "schema", "table")))
            after = _qualified_relation(*(_s(actual.get(key))
                                          for key in ("catalog", "schema", "table")))
            if before and after:
                relation_rewrites[before.casefold()] = after
                short_before = _qualified_relation(
                    "", _s(mapped.get("schema")), _s(mapped.get("table")))
                if short_before:
                    relation_rewrites[short_before.casefold()] = after

    def current_relation(value: str) -> str:
        return relation_rewrites.get(value.casefold(), value)

    destination = Path(out_dir)
    units: list[dict] = []
    node_ids: set[str] = set()
    for output in outputs:
        if not isinstance(output, dict) or not isinstance(output.get("spec"), str):
            raise ValueError("document manifest output needs a spec path")
        origin = _validated_origin(output)
        spec, _spec_bytes = _verified_member(
            source, output, "spec", "canonical workbook", portable=schema_version == 2,
            checksum_required=schema_version == 2)
        declared = output.get("relation")
        if not isinstance(declared, dict) or not _s(declared.get("table")):
            raise ValueError(f"manifest output needs a declared relation: {spec}")
        plan_record = output.get("authoring_plan")
        plan_bytes = None
        plan_format = None
        if plan_record is not None:
            if (not isinstance(plan_record, dict)
                    or plan_record.get("format") not in {"sql-prefix-v1", "relational-plan-v1"}
                    or not isinstance(plan_record.get("path"), str)
                    or not isinstance(plan_record.get("sha256"), str)):
                raise ValueError(f"manifest authoring_plan is incomplete: {spec}")
            plan_format = plan_record["format"]
            plan_path, plan_bytes = _verified_member(
                source, plan_record, "path", "authoring plan", portable=schema_version == 2,
                checksum_required=True)
            if schema_version == 2:
                try:
                    plan_payload = json.loads(plan_bytes)
                except json.JSONDecodeError as err:
                    raise ValueError(f"authoring plan is not valid JSON: {plan_path}") from err
                provenance = plan_payload.get("provenance")
                approved_hashes = _approved_implementation_hashes(output)
                used_hashes = {
                    item.get("implementation_sha256") for item in provenance or []
                    if isinstance(item, dict)
                }
                requires_implementation = origin is None or origin["mode"] == "migration"
                if requires_implementation and (
                        not isinstance(provenance, list) or not provenance
                        or None in used_hashes or not used_hashes <= approved_hashes):
                    raise ValueError(
                        f"authoring plan provenance does not match approved implementation files: {plan_path}")
        transition_fields = (output.get("header_sheet"), output.get("attributes_sheet"),
                             output.get("source_layer"), output.get("target_layer"))
        template_kind = output.get("template_kind")
        if template_kind:
            target_layer = output.get("target_layer", "")
            if not isinstance(target_layer, str):
                raise ValueError(f"manifest target_layer must be a string: {spec}")
            contract, brief = _parse_layer_workbook(
                _read(str(spec)), template_kind, declared, output.get("materialization"),
                target_layer, True)
        elif any(transition_fields):
            if not all(isinstance(value, str) and value for value in transition_fields):
                raise ValueError(f"manifest transition metadata is incomplete: {spec}")
            contract, brief = _parse_cleansed(
                _read(str(spec)), header_sheet=transition_fields[0],
                attributes_sheet=transition_fields[1], source_layer=transition_fields[2],
                target_layer=transition_fields[3])
        else:
            contract, brief = parse_mapping(str(spec))
        relation_property = _contract_property(contract, "x-relation")
        if relation_property is None:
            raise ValueError(f"canonical document output lacks declared Header target: {spec}")
        relation = relation_property["value"]
        if any(
                _s(declared.get(key)).casefold() != _s(relation.get(key)).casefold()
                for key in ("catalog", "schema", "table")):
            raise ValueError(f"manifest relation disagrees with canonical Header target: {spec}")

        dependencies = output.get("dependencies", [])
        if not isinstance(dependencies, list) or not all(isinstance(dep, str) for dep in dependencies):
            raise ValueError(f"manifest dependencies must be strings: {spec}")
        dependencies = [current_relation(dependency) for dependency in dependencies]
        _append_contract_property(contract, "x-dependencies", dependencies)
        external_sources = output.get("external_sources", [])
        if (not isinstance(external_sources, list)
                or not all(isinstance(item, (str, dict)) for item in external_sources)):
            raise ValueError(f"manifest external_sources must be strings or objects: {spec}")
        external_sources = [
            ({**item, "relation": current_relation(_s(item.get("relation")))}
             if isinstance(item, dict) else current_relation(item))
            for item in external_sources]
        external_entries = _external_source_entries(external_sources)
        _append_contract_property(contract, "x-external-sources", external_entries)
        relation_logic = _validate_relation_logic(output.get("relation_logic", []),
                                                  f"manifest relation_logic for {spec}")
        relation_logic = [{**item, "source_table": current_relation(item["source_table"])}
                          for item in relation_logic]
        canonical_logic_property = _contract_property(contract, "x-relation-logic")
        canonical_logic = canonical_logic_property["value"] if canonical_logic_property else []
        canonical_logic = [{**item, "source_table": current_relation(item["source_table"])}
                           for item in canonical_logic]
        authoring_residue = output.get("authoring_residue")
        if authoring_residue is not None:
            if (not isinstance(authoring_residue, dict)
                    or not isinstance(authoring_residue.get("reason"), str)):
                raise ValueError(f"manifest authoring_residue is incomplete: {spec}")
            _append_contract_property(contract, "x-authoring-residue", authoring_residue)
        if canonical_logic and canonical_logic != relation_logic:
            raise ValueError(f"manifest relation_logic disagrees with canonical workbook: {spec}")
        if canonical_logic_property:
            canonical_logic_property["value"] = canonical_logic
        if relation_logic and not canonical_logic_property:
            _append_contract_property(contract, "x-relation-logic", relation_logic)
        evidence_fields = {
            "source_specs": "x-source-specs",
            "implementation_files": "x-implementation-files",
            "selected_implementation": "x-selected-implementation",
            "mapped_relation": "x-mapped-relation",
            "mapped_node_id": "x-mapped-node-id",
            "retired_relations": "x-retired-relations",
            "code_fidelity": "x-code-fidelity",
            "generation": "x-code-generation",
            "template_kind": "x-template-kind",
        }
        for field, property_name in evidence_fields.items():
            if field in output:
                _append_contract_property(contract, property_name, output[field])
        materialization = output.get("materialization")
        if materialization:
            materialization_property = _contract_property(contract, "x-materialization")
            if isinstance(materialization, dict):
                materialization_property["value"].update(materialization)
            else:
                materialization_property["value"]["mode"] = materialization
        provenance = output.get("provenance", [])
        if not isinstance(provenance, list):
            raise ValueError(f"manifest provenance must be a list: {spec}")
        if provenance:
            _append_contract_property(contract, "x-source-provenance", provenance)

        warnings = output.get("warnings", [])
        if not isinstance(warnings, list) or not all(isinstance(warning, str) for warning in warnings):
            raise ValueError(f"manifest warnings must be strings: {spec}")
        review_items_property = _contract_property(contract, "x-review-items")
        review_items = list(review_items_property["value"]) if review_items_property else []
        removed_warning_duplicates = {"human_review_required": 0}
        for warning in warnings:
            item = {"status": "human_review_required", "relation": relation, "note": warning}
            matches = [index for index, review in enumerate(review_items)
                       if _review_item_key(review) == _review_item_key(item)]
            if matches:
                review_items[matches[0]]["relation"] = relation
                removed_warning_duplicates["human_review_required"] += len(matches) - 1
                for index in reversed(matches[1:]):
                    review_items.pop(index)
            else:
                review_items.append(item)
        review_summary_property = _contract_property(contract, "x-review-summary")
        review_summary = {"proposal": 0, "human_review_required": 0, "accepted": 0,
                          "rejected": 0, "deferred": 0}
        for item in review_items:
            status = item.get("status")
            if status in review_summary:
                review_summary[status] += 1
        metadata_review_count = output.get("metadata_review_count")
        if metadata_review_count is not None:
            if type(metadata_review_count) is not int or metadata_review_count < 0:
                raise ValueError(f"metadata_review_count must be a non-negative integer: {spec}")
            parsed_count = (_contract_property(contract, "x-metadata-review-count") or {}).get("value", 0)
            if parsed_count != metadata_review_count:
                raise ValueError(
                    f"metadata review count disagrees with workbook: {spec}; "
                    f"manifest={metadata_review_count}, workbook={parsed_count}")
        supplied_summary = output.get("review_summary", {})
        if not isinstance(supplied_summary, dict):
            raise ValueError(f"manifest review_summary must be an object: {spec}")
        unknown_statuses = sorted(set(supplied_summary) - set(review_summary))
        if unknown_statuses:
            raise ValueError(
                f"manifest review_summary has unknown status: {', '.join(unknown_statuses)}: {spec}")
        if any(type(count) is not int or count < 0 for count in supplied_summary.values()):
            raise ValueError(f"manifest review_summary counts must be non-negative integers: {spec}")
        for status, count in supplied_summary.items():
            adjusted = max(0, count - removed_warning_duplicates.get(status, 0))
            review_summary[status] = max(review_summary[status], adjusted)
        if findings_only:
            inconsistency_summary = output.get("inconsistency_summary", review_summary)
            if not isinstance(inconsistency_summary, dict):
                raise ValueError(f"manifest inconsistency_summary must be an object: {spec}")
            _append_contract_property(contract, "x-inconsistency-summary", inconsistency_summary)
            review_summary = {}
        if review_items_property:
            review_items_property["value"] = review_items
        elif review_items:
            _append_contract_property(contract, "x-review-items", review_items)
        if review_summary_property:
            review_summary_property["value"] = review_summary
        elif review_items or supplied_summary:
            _append_contract_property(contract, "x-review-summary", review_summary)

        mapped_node_id = output.get("node_id")
        node_id = _safe_node_id(relation) if schema_version == 2 else (
            mapped_node_id or _safe_node_id(relation))
        if not isinstance(node_id, str) or not re.fullmatch(r"[A-Za-z0-9_]+", node_id):
            raise ValueError(f"unsafe manifest node_id: {node_id!r}")
        if mapped_node_id and mapped_node_id != node_id:
            _append_contract_property(contract, "x-mapped-node-id", mapped_node_id)
        if node_id.casefold() in node_ids:
            raise ValueError(f"duplicate canonical relation node_id: {node_id}")
        node_ids.add(node_id.casefold())
        relation_dir = destination / node_id
        relation_dir.mkdir(parents=True, exist_ok=True)
        contract_path = relation_dir / "contract.yaml"
        brief_path = relation_dir / "constraint-brief.md"
        copied_plan = relation_dir / "authoring-plan.json" if plan_bytes is not None else None
        contract_path.write_text(yaml.safe_dump(contract, sort_keys=False))
        if copied_plan is not None:
            plan_payload = json.loads(plan_bytes)
            if relation_logic or "relation_logic_sha256" in plan_payload:
                plan_payload["relation_logic_sha256"] = hashlib.sha256(json.dumps(
                    relation_logic, sort_keys=True,
                    separators=(",", ":")).encode()).hexdigest()
                plan_bytes = (json.dumps(plan_payload, indent=2) + "\n").encode()
            copied_plan.write_bytes(plan_bytes)
        brief_sections = []
        if dependencies:
            brief_sections += ["Dependencies:", *[f"  {dependency}" for dependency in dependencies]]
        if external_entries:
            brief_sections += ["External sources:", *[
                f"  {entry['relation']} -> source('raw', '{entry['source_name']}')"
                for entry in external_entries]]
        if relation_logic:
            brief_sections += ["Relation logic:", *[
                f"  {json.dumps(item, sort_keys=True)}" for item in relation_logic]]
        brief_path.write_text(brief + ("\n\n" + "\n".join(brief_sections) if brief_sections else ""))
        unit = {"relation": relation, "node_id": node_id, "contract": str(contract_path),
                "brief": str(brief_path), "dependencies": dependencies,
                "external_sources": external_entries,
                "relation_logic": relation_logic,
                "review_summary": (_contract_property(contract, "x-review-summary") or {}).get("value", {}),
                "inconsistency_summary": (
                    _contract_property(contract, "x-inconsistency-summary") or {}).get("value", {}),
                "pii_columns": [{
                    "column": prop["name"], "data_type": prop.get("physicalType", ""),
                    **next(cp["value"] for cp in prop.get("customProperties", [])
                           if cp.get("property") == "x-classification"),
                } for prop in contract["schema"][0].get("properties", [])
                    if any(cp.get("property") == "x-classification"
                           and cp.get("value", {}).get("state") == "classified"
                           for cp in prop.get("customProperties", []))],
                 }
        if origin is not None:
            unit["origin"] = origin
        if authoring_residue is not None:
            unit["authoring_residue"] = authoring_residue
        if copied_plan is not None:
            unit["authoring_plan"] = {
                "format": plan_format, "path": str(copied_plan),
                "sha256": hashlib.sha256(plan_bytes).hexdigest(),
            }
        units.append(unit)
    _propagate_reviewed_source_types(units)
    destination.mkdir(parents=True, exist_ok=True)
    manifest_units = []
    for unit in units:
        portable = {**unit, "contract": str(Path(unit["contract"]).relative_to(destination)),
                    "brief": str(Path(unit["brief"]).relative_to(destination)),
                    "contract_sha256": hashlib.sha256(Path(unit["contract"]).read_bytes()).hexdigest(),
                    "brief_sha256": hashlib.sha256(Path(unit["brief"]).read_bytes()).hexdigest()}
        if "authoring_plan" in unit:
            portable["authoring_plan"] = {
                **unit["authoring_plan"],
                "path": str(Path(unit["authoring_plan"]["path"]).relative_to(destination)),
            }
        manifest_units.append(portable)
    contract_manifest = destination / "contract-manifest.json"
    contract_manifest.write_text(json.dumps(manifest_units, indent=2) + "\n")
    (destination / "contract-pack.sha256").write_text(
        hashlib.sha256(contract_manifest.read_bytes()).hexdigest() + "\n")
    (destination / "pii-columns.json").write_text(json.dumps([
        {"relation": unit["relation"], **column}
        for unit in units for column in unit["pii_columns"]
    ], indent=2) + "\n")
    return units


def _propagate_reviewed_source_types(units: list[dict]) -> None:
    """Resolve incomplete complex targets from an exact generated contributor's reviewed type."""
    contracts = []
    by_relation = {}
    for unit in units:
        contract = yaml.safe_load(Path(unit["contract"]).read_text())
        contracts.append((unit, contract))
        relation = unit["relation"]
        key = tuple(str(relation.get(name, "")).casefold() for name in ("catalog", "schema", "table"))
        by_relation[key] = contract
    for unit, contract in contracts:
        changed = False
        for prop in contract["schema"][0].get("properties", []):
            if str(prop.get("physicalType", "")).casefold() not in {"map", "array", "struct"}:
                continue
            contributors = next((item.get("value") for item in prop.get("customProperties", [])
                                 if item.get("property") == "x-source-contributors"), []) or []
            for contributor in contributors:
                relation = str(contributor.get("source_relation") or "")
                parts = tuple(part.casefold() for part in relation.split("."))
                matches = [source for key, source in by_relation.items()
                           if parts and key[-len(parts):] == parts]
                if not matches and len(parts) in {2, 3}:
                    schema, table = parts[-2:]
                    collapsed = re.sub(r"[^a-z0-9]", "", table)
                    matches = [source for key, source in by_relation.items()
                               if key[1] == schema
                               and re.sub(r"[^a-z0-9]", "", key[2]) == collapsed]
                if len(matches) != 1:
                    continue
                source_field = contributor.get("source_field")
                source_prop = next((item for item in matches[0]["schema"][0].get("properties", [])
                                    if item.get("name") == source_field), None)
                source_type = str((source_prop or {}).get("physicalType") or "")
                if source_type and source_type.casefold() not in {"map", "array", "struct"}:
                    prop["physicalType"] = source_type
                    prop.setdefault("customProperties", []).append({
                        "property": "x-reviewed-source-type",
                        "value": {"relation": relation, "field": source_field, "type": source_type},
                    })
                    changed = True
                    break
        if changed:
            Path(unit["contract"]).write_text(yaml.safe_dump(contract, sort_keys=False))


def package_design_contract(contract_path: str, out_dir: str, approved_by: str,
                            authoring_plan: str | None = None) -> dict:
    """Package a designer-approved ODCS contract as the canonical compiler input."""
    if not approved_by.strip():
        raise ValueError("design origin requires approved_by")
    source = Path(contract_path)
    try:
        contract_bytes = source.read_bytes()
        contract = yaml.safe_load(contract_bytes)
    except (OSError, yaml.YAMLError) as err:
        raise ValueError(f"unreadable ODCS contract: {err}") from err
    relation_property = _contract_property(contract, "x-relation") if isinstance(contract, dict) else None
    relation = relation_property.get("value") if relation_property else None
    if (not isinstance(relation, dict)
            or not all(isinstance(relation.get(key), str) for key in ("catalog", "schema", "table"))
            or not relation["table"]):
        raise ValueError("ODCS contract requires x-relation with catalog, schema, and table")
    node_id = _safe_node_id(relation)
    destination = Path(out_dir)
    relation_dir = destination / node_id
    relation_dir.mkdir(parents=True, exist_ok=True)
    copied_contract = relation_dir / "contract.yaml"
    copied_contract.write_bytes(contract_bytes)
    brief = relation_dir / "constraint-brief.md"
    brief.write_text("")
    entry = {
        "relation": relation,
        "node_id": node_id,
        "origin": {"mode": "design", "approved_by": approved_by.strip()},
        "contract": f"{node_id}/contract.yaml",
        "contract_sha256": hashlib.sha256(contract_bytes).hexdigest(),
        "brief": f"{node_id}/constraint-brief.md",
        "brief_sha256": hashlib.sha256(brief.read_bytes()).hexdigest(),
    }
    if authoring_plan is not None:
        plan_path = Path(authoring_plan)
        try:
            plan_bytes = plan_path.read_bytes()
            plan = json.loads(plan_bytes)
        except (OSError, json.JSONDecodeError) as err:
            raise ValueError(f"unreadable authoring plan: {err}") from err
        formats = {"sql_prefix_projection": "sql-prefix-v1", "relational_plan": "relational-plan-v1"}
        if plan.get("schema_version") != 1 or plan.get("kind") not in formats:
            raise ValueError("unsupported authoring plan")
        copied_plan = relation_dir / "authoring-plan.json"
        copied_plan.write_bytes(plan_bytes)
        entry["authoring_plan"] = {
            "format": formats[plan["kind"]],
            "path": f"{node_id}/authoring-plan.json",
            "sha256": hashlib.sha256(plan_bytes).hexdigest(),
        }
    manifest = destination / "contract-manifest.json"
    manifest.write_text(json.dumps([entry], indent=2) + "\n")
    (destination / "contract-pack.sha256").write_text(
        hashlib.sha256(manifest.read_bytes()).hexdigest() + "\n")
    return entry


def main(argv: list[str]) -> int:
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", metavar="<spreadsheet-or-document-manifest>")
    parser.add_argument("out_dir")
    parser.add_argument("--approved-by")
    parser.add_argument("--authoring-plan")
    try:
        options = parser.parse_args(argv[1:])
    except SystemExit as error:
        return int(error.code)
    out = Path(options.out_dir)
    if Path(options.input).suffix.lower() in {".yaml", ".yml"}:
        if options.approved_by is None:
            raise ValueError("ODCS design input requires --approved-by")
        package_design_contract(
            options.input, options.out_dir, options.approved_by, options.authoring_plan)
        print("wrote", out / "contract-manifest.json", "with 1 design contract")
        return 0
    if Path(options.input).suffix.lower() == ".json":
        units = parse_document_manifest(options.input, options.out_dir)
        print("wrote", out / "contract-manifest.json", "with", len(units), "contract units")
        return 0
    import yaml
    contract, brief = parse_mapping(options.input)
    out.mkdir(parents=True, exist_ok=True)
    (out / "contract.yaml").write_text(yaml.safe_dump(contract, sort_keys=False))
    (out / "constraint-brief.md").write_text(brief)
    print("wrote", out / "contract.yaml", "and", out / "constraint-brief.md")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
