"""Write campaign mapping proposals without rebuilding the OOXML package."""
from __future__ import annotations

from copy import deepcopy
from pathlib import Path, PurePosixPath
import os
import posixpath
import re
import zipfile
import xml.etree.ElementTree as ET


_MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
_DOC_REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_PKG_REL = "http://schemas.openxmlformats.org/package/2006/relationships"
_CONTENT_TYPES = "http://schemas.openxmlformats.org/package/2006/content-types"
_NS = {"main": _MAIN, "rel": _DOC_REL}
_CURRENT_SOURCE_PII_HEADER = "source pii (true/false/ limited)"
_CURRENT_CLEANSED_PII_HEADER = "cleansed pii (true/false/ limited)"
_LEGACY_SOURCE_PII_HEADER = "source pii (true/false/ indirect)"
_LEGACY_CLEANSED_PII_HEADER = "cleansed pii (true/false/ indirect)"
_CURRENT_PII_HEADERS = {_CURRENT_SOURCE_PII_HEADER, _CURRENT_CLEANSED_PII_HEADER}
_LEGACY_PII_HEADERS = {_LEGACY_SOURCE_PII_HEADER, _LEGACY_CLEANSED_PII_HEADER}
_PII_HEADER_UPGRADES = {
    _LEGACY_SOURCE_PII_HEADER: "Source PII (TRUE/FALSE/ LIMITED)",
    _LEGACY_CLEANSED_PII_HEADER: "Cleansed PII (TRUE/FALSE/ LIMITED)",
}
_CELL_REFERENCE_END = re.compile(r"(?P<column>\$?[A-Z]+)(?P<row>\$?\d+)$", re.IGNORECASE)
_SPREADSHEET_SUFFIXES = (".xlsx", ".xls", ".ods")
_LAYER_TARGETS = {
    "bronze": "bronze",
    "silver": "silver",
    "gold": "gold",
    "lite_gold": "lite gold",
}

ET.register_namespace("", _MAIN)


def _tag(name: str) -> str:
    return f"{{{_MAIN}}}{name}"


def _normal(value) -> str:
    return " ".join(str(value or "").replace("\n", " ").split()).lower()


def _column_number(reference: str) -> int:
    number = 0
    for char in reference:
        if char.isalpha():
            number = number * 26 + ord(char.upper()) - 64
    return number


def _cell_reference(column: int, row: int) -> str:
    letters = ""
    while column:
        column, remainder = divmod(column - 1, 26)
        letters = chr(65 + remainder) + letters
    return f"{letters}{row}"


def _worksheet_path(parts: dict[str, bytes], sheet_name: str) -> str:
    workbook = ET.fromstring(parts["xl/workbook.xml"])
    sheet = next((node for node in workbook.findall("main:sheets/main:sheet", _NS)
                  if node.get("name") == sheet_name), None)
    if sheet is None:
        raise ValueError(f"campaign template is missing worksheet {sheet_name!r}")
    rel_id = sheet.get(f"{{{_DOC_REL}}}id")
    rels = ET.fromstring(parts["xl/_rels/workbook.xml.rels"])
    relationship = next((node for node in rels.findall(f"{{{_PKG_REL}}}Relationship")
                         if node.get("Id") == rel_id), None)
    if relationship is None:
        raise ValueError(f"campaign template cannot resolve worksheet {sheet_name!r}")
    target = relationship.get("Target", "")
    return posixpath.normpath(target.lstrip("/") if target.startswith("/xl/")
                              else str(PurePosixPath("xl") / target))


def _shared_strings(parts: dict[str, bytes]) -> list[str]:
    raw = parts.get("xl/sharedStrings.xml")
    if raw is None:
        return []
    root = ET.fromstring(raw)
    return ["".join(node.itertext()) for node in root.findall("main:si", _NS)]


def _cell_text(cell: ET.Element, shared: list[str]) -> str:
    if cell.get("t") == "inlineStr":
        return "".join(cell.itertext())
    value = cell.find("main:v", _NS)
    if value is None or value.text is None:
        return ""
    if cell.get("t") == "s":
        try:
            return shared[int(value.text)]
        except (IndexError, ValueError):
            return ""
    return value.text


def _header_cells(root: ET.Element, shared: list[str]) -> tuple[ET.Element, dict[str, int]]:
    for row in root.findall("main:sheetData/main:row", _NS):
        cells = {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
                 for cell in row.findall("main:c", _NS)}
        if "source field name" in cells and "cleansed field name" in cells:
            return row, cells
    raise ValueError("campaign template is missing its attributes header")


def _header_value(root: ET.Element, shared: list[str], label: str, value: str) -> None:
    label_cell = next((cell for row in _rows(root) for cell in row.findall("main:c", _NS)
                       if label in _normal(_cell_text(cell, shared))), None)
    if label_cell is None:
        labels = next((row for row in _rows(root)
                       if any("cleansed database schema name" in _normal(_cell_text(cell, shared))
                              for cell in row.findall("main:c", _NS))), None)
        if labels is None:
            labels = next((row for row in _rows(root)
                           if any("source system name" in _normal(_cell_text(cell, shared))
                                  for cell in row.findall("main:c", _NS))), None)
        if labels is None:
            raise ValueError("campaign template is missing its Header metadata labels")
        column = max((_column_number(cell.get("r", "")) for cell in labels.findall("main:c", _NS)), default=0) + 1
        style = next((cell.get("s") for cell in labels.findall("main:c", _NS)
                      if "cleansed database schema name" in _normal(_cell_text(cell, shared))), None)
        styles = {column: style} if style is not None else {}
        _set_cell(labels, column, label.title(), styles)
        label_cell = _find_cell(labels, column)
    column = _column_number(label_cell.get("r", ""))
    label_row = next(row for row in _rows(root) if label_cell in row.findall("main:c", _NS))
    row_number = _row_number(label_row) + 1
    data_row = next((row for row in _rows(root) if _row_number(row) == row_number), None)
    if data_row is None:
        data_row = ET.Element(_tag("row"), {"r": str(row_number)})
        sheet_data = root.find("main:sheetData", _NS)
        if sheet_data is None:
            raise ValueError("campaign template Header is missing worksheet data")
        sheet_data.append(data_row)
    style = label_cell.get("s")
    _set_cell(data_row, column, value, {column: style} if style is not None else {})


def _rows(root: ET.Element) -> list[ET.Element]:
    return root.findall("main:sheetData/main:row", _NS)


def _row_number(row: ET.Element) -> int:
    return int(row.get("r", "0"))


def _find_cell(row: ET.Element, column: int) -> ET.Element | None:
    return next((cell for cell in row.findall("main:c", _NS)
                 if _column_number(cell.get("r", "")) == column), None)


def _set_cell(row: ET.Element, column: int, value: str, styles: dict[int, str]) -> None:
    reference = _cell_reference(column, _row_number(row))
    cell = _find_cell(row, column)
    if cell is None:
        cell = ET.Element(_tag("c"), {"r": reference})
        if column in styles:
            cell.set("s", styles[column])
        cells = list(row.findall("main:c", _NS))
        before = next((index for index, current in enumerate(cells)
                       if _column_number(current.get("r", "")) > column), len(cells))
        row.insert(before, cell)
    cell.set("r", reference)
    cell.set("t", "inlineStr")
    for child in list(cell):
        cell.remove(child)
    inline = ET.SubElement(cell, _tag("is"))
    ET.SubElement(inline, _tag("t")).text = str(value or "")


def _row_values(row: ET.Element, shared: list[str]) -> dict[int, str]:
    return {_column_number(cell.get("r", "")): _cell_text(cell, shared)
            for cell in row.findall("main:c", _NS)}


def _cell_styles(rows: list[ET.Element]) -> dict[int, str]:
    return {column: cell.get("s") for row in rows for cell in row.findall("main:c", _NS)
            if (column := _column_number(cell.get("r", ""))) and cell.get("s") is not None}


# The prefixes Excel writes for the namespaces its parts use.
_EXCEL_PREFIXES = {
    "http://schemas.openxmlformats.org/markup-compatibility/2006": "mc",
    "http://schemas.openxmlformats.org/officeDocument/2006/relationships": "r",
    "http://schemas.microsoft.com/office/spreadsheetml/2009/9/ac": "x14ac",
    "http://schemas.microsoft.com/office/spreadsheetml/2009/9/main": "x14",
    "http://schemas.microsoft.com/office/spreadsheetml/2010/11/main": "x15",
    "http://schemas.microsoft.com/office/excel/2006/main": "xm",
    "http://schemas.microsoft.com/office/spreadsheetml/2014/revision": "xr",
    "http://schemas.microsoft.com/office/spreadsheetml/2015/revision2": "xr2",
    "http://schemas.microsoft.com/office/spreadsheetml/2016/revision3": "xr3",
    "http://schemas.microsoft.com/office/spreadsheetml/2016/revision6": "xr6",
    "http://schemas.microsoft.com/office/spreadsheetml/2016/revision10": "xr10",
    "http://schemas.microsoft.com/office/spreadsheetml/2017/revision16": "xr16",
    "http://schemas.microsoft.com/office/spreadsheetml/2014/11/main": "x16r2",
}


def _restore_namespace_prefixes(parts: dict[str, bytes]) -> dict[str, bytes]:
    """Give rewritten XML parts back the namespace prefixes Excel expects.

    ElementTree renames every prefix it serialises (`mc` becomes `ns1`, `x14ac` becomes `ns3`) and
    drops declarations no element uses, while the part's `mc:Ignorable` list still names the
    original prefixes. Excel then reports the workbook as having content it must repair. Each
    renamed prefix gets its original name back, taken from the parts that kept theirs or from
    Excel's own, and every prefix `mc:Ignorable` names is declared on the root element."""
    known = dict(_EXCEL_PREFIXES)
    texts = {}
    for name, content in parts.items():
        if name.endswith((".xml", ".rels")):
            try:
                texts[name] = content.decode("utf-8")
            except UnicodeDecodeError:
                continue
    for text in texts.values():
        for prefix, uri in re.findall(r'xmlns:([A-Za-z][\w.-]*)="([^"]+)"', text):
            if not re.fullmatch(r"ns\d+", prefix):
                known.setdefault(uri, prefix)
    by_prefix = {prefix: uri for uri, prefix in known.items()}
    repaired = dict(parts)
    for name, text in texts.items():
        renamed = {prefix: known[uri] for prefix, uri in re.findall(r'xmlns:(ns\d+)="([^"]+)"', text)
                   if uri in known}
        if not renamed and "Ignorable=" not in text:
            continue
        original = text
        for old, new in renamed.items():
            text = text.replace(f'xmlns:{old}="', f'xmlns:{new}="')
            text = re.sub(rf"(?<=[<\s/]){old}:", f"{new}:", text)
        root = re.search(r"<[A-Za-z][^?!>]*>", text)
        ignorable = re.search(r'\bmc:Ignorable="([^"]*)"', root.group()) if root else None
        if ignorable:
            missing = [prefix for prefix in ignorable.group(1).split()
                       if f"xmlns:{prefix}=" not in root.group() and prefix in by_prefix]
            if missing:
                declared = root.group()[:-1] + "".join(f' xmlns:{p}="{by_prefix[p]}"' for p in missing) + ">"
                text = text[:root.start()] + declared + text[root.end():]
        if text != original:
            repaired[name] = text.encode("utf-8")
    return repaired


def _write_package(output_path: str, parts: dict[str, bytes],
                   zip_info: dict[str, zipfile.ZipInfo]) -> None:
    parts = _restore_namespace_prefixes(parts)
    with zipfile.ZipFile(output_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in parts.items():
            archive.writestr(zip_info[name], content)


def _is_mapping_row(row: ET.Element, headers: dict[str, int], shared: list[str]) -> bool:
    values = _row_values(row, shared)
    if (values.get(headers["source file/table name"]) == "__RELATION_LOGIC__"
            and values.get(headers["transformation logic"], "").startswith("RELATION LOGIC: ")):
        return True
    if values.get(headers["source field name"]) or values.get(headers["cleansed field name"]):
        return True
    if values.get(headers["comments"], "").startswith(("PROPOSAL: ", "HUMAN REVIEW REQUIRED: ",
                                                       "ACCEPTED: ", "REJECTED: ", "DEFERRED: ")):
        return True
    cells = [cell for cell in row.findall("main:c", _NS)
             if _column_number(cell.get("r", "")) in headers.values()]
    if any(_cell_text(cell, shared) for cell in cells):
        return False
    return len(cells) >= 4 or any(cell.get("s") is not None for cell in cells)


def _template_rows(root: ET.Element, header: ET.Element, headers: dict[str, int],
                   shared: list[str]) -> list[ET.Element]:
    header_number = _row_number(header)
    auto_filter = root.find("main:autoFilter", _NS)
    match = (_CELL_REFERENCE_END.search(auto_filter.get("ref", "").rsplit(":", 1)[-1])
             if auto_filter is not None else None)
    final_row = int(match.group("row").replace("$", "")) if match else None
    return [row for row in _rows(root)
            if _row_number(row) > header_number
            and (final_row is None or final_row <= header_number or _row_number(row) <= final_row)
            and _is_mapping_row(row, headers, shared)]


def _comment(existing: str, review_note: str) -> str:
    additions = [line for line in review_note.splitlines() if line and line not in existing.splitlines()]
    if not additions:
        return existing
    appended = "\n".join(additions)
    return f"{existing}\n{appended}" if existing else appended


def _is_path_like_source_table(value: object) -> bool:
    text = str(value or "").strip()
    lower = text.lower()
    filename = re.split(r"[\\/]", lower)[-1]
    return (text.startswith(("/", "\\\\")) or bool(re.match(r"^[A-Za-z]:[\\/]", text))
            or lower.endswith(_SPREADSHEET_SUFFIXES)
            or (filename != lower and any(suffix in filename for suffix in _SPREADSHEET_SUFFIXES)))


def _is_formula(cell: ET.Element | None) -> bool:
    return cell is not None and cell.find("main:f", _NS) is not None


def _proposal_changes_field(row: dict, name: str) -> bool:
    change = str(row.get("Change", ""))
    return ((name == "cleansed data type" and change in {"RETYPE", "RECASE+RETYPE"})
            or (name == "cleansed field name" and change in {"RECASE", "RECASE+RETYPE"}))


def _attribute_values(row: dict, table: str) -> dict[str, str]:
    source_table = row.get("Source File/Table Name")
    values = {
        "source file/table name": str(table if _is_path_like_source_table(source_table) else source_table or table),
        "source field name": str(row.get("Source Field", "")),
        "source key (pk or fk)": str(row.get("Key", "")),
        "cleansed field name": str(row.get("Column", "")),
        "cleansed data type": str(row.get("Data Type", "")),
        "cleansed nullable (true/false)": str(row.get("Nullable", "")),
        "cleansed pii (true/false/ limited)": str(row.get("PII", "")),
        "transformation logic": str(row.get("Transformation Logic", "")),
        "dq validation rule(s)": str(row.get("DQ Validation Rule(s)", "")),
    }
    if "Source Data Type" in row:
        values["source data type"] = str(row["Source Data Type"] or "")
    passthrough = {
        "Field Description": "field description",
        "Example Values": "example values",
        "Source Length": "source length",
        "Source Precision": "source precision",
        "Source Nullable": "source nullable (true/false)",
        "Source PII": "source pii (true/false/ limited)",
        "Version": "version",
        "Cleansed Length": "cleansed length",
        "Cleansed Precision": "cleansed precision",
        "Default Value": "default value",
        "Comments": "comments",
    }
    values.update({header: str(row[key] or "") for key, header in passthrough.items()
                   if key in row})
    return values


def _write_version_entry(parts: dict[str, bytes], shared: list[str], values: dict[str, str]) -> None:
    _write_version_entries(parts, shared, [values])


def _worksheet_header(parts: dict[str, bytes], shared: list[str], sheet_name: str,
                      header_text: str) -> tuple[str, ET.Element, list[ET.Element], ET.Element]:
    worksheet = _worksheet_path(parts, sheet_name)
    root = ET.fromstring(parts[worksheet])
    rows = _rows(root)
    header = next((row for row in rows if any(
        _normal(_cell_text(cell, shared)) == header_text for cell in row.findall("main:c", _NS))), None)
    if header is None:
        raise ValueError(f"template is missing the {sheet_name} {header_text} header")
    return worksheet, root, rows, header


def _row_at_or_clone(root: ET.Element, number: int, template: ET.Element) -> ET.Element:
    row = next((candidate for candidate in _rows(root) if _row_number(candidate) == number), None)
    if row is not None:
        return row
    row = deepcopy(template)
    row.set("r", str(number))
    for cell in row.findall("main:c", _NS):
        cell.set("r", _cell_reference(_column_number(cell.get("r", "")), number))
    root.find("main:sheetData", _NS).append(row)
    return row


def _write_version_entries(parts: dict[str, bytes], shared: list[str], entries: list[dict[str, str]]) -> None:
    worksheet, root, rows, header = _worksheet_header(parts, shared, "Version", "version #")
    header_values = {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
                     for cell in header.findall("main:c", _NS)}
    first_number = _row_number(header) + 1
    template = next((row for row in rows if _row_number(row) == first_number), None)
    if template is None:
        template = ET.Element(_tag("row"), {"r": str(first_number)})
    styles = _cell_styles([template])
    if root.find("main:sheetData", _NS) is None:
        raise ValueError("campaign template Version sheet is missing worksheet data")
    for row in rows:
        if _row_number(row) <= _row_number(header):
            continue
        for column in header_values.values():
            _set_cell(row, column, "", styles)
    for index, values in enumerate(entries):
        row_number = first_number + index
        target = _row_at_or_clone(root, row_number, template)
        for column in header_values.values():
            _set_cell(target, column, "", styles)
        for label, value in values.items():
            column = header_values.get(_normal(label))
            if column is not None:
                _set_cell(target, column, value, styles)
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _write_layer_version_history(parts: dict[str, bytes], shared: list[str], context: dict,
                                 kind: str) -> None:
    worksheet, root, rows, header = _worksheet_header(
        parts, shared, "Version History", "version #")
    headers = {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
               for cell in header.findall("main:c", _NS) if _cell_text(cell, shared)}
    data_rows = [row for row in rows if _row_number(row) > _row_number(header)]
    template = data_rows[0]
    styles = _cell_styles(data_rows)
    entries = [dict(item) for item in context.get("version_entries", [])]
    if not entries:
        for row in data_rows:
            values = _row_values(row, shared)
            entry = {label: values.get(column, "") for label, column in headers.items()
                     if values.get(column, "")}
            if entry.get("version #"):
                entries.append({label.title() if label != "version #" else "Version #": value
                                for label, value in entry.items()})
    numbers = []
    for item in entries:
        try:
            numbers.append(int(float(str(item.get("Version #", "")))))
        except ValueError:
            pass
    migration = {
        "Version #": str(max(numbers, default=0) + 1),
        "By": "Spec Drift Detector",
        "Date": __import__("datetime").date.today().isoformat(),
        "Description": f"Migrated to the approved {kind.replace('_', ' ').title()} template",
        "Mapping Tab(s) changed": "Header; Attributes",
        "Fields Impacted (List fields affected by change)": "All",
        "Framework": "TBD_NEEDS_REVIEW",
    }
    migration.update({name: value for name, value in context.get("migration_version_entry", {}).items()
                      if value not in (None, "")})
    migration["Version #"] = str(max(numbers, default=0) + 1)
    migration.setdefault("Date", __import__("datetime").date.today().isoformat())
    entries.append(migration)
    for row in data_rows:
        _clear_cells(row, headers.values(), styles)
    for index, entry in enumerate(entries):
        number = _row_number(header) + 1 + index
        row = _row_at_or_clone(root, number, template)
        for label, value in entry.items():
            column = headers.get(_normal(label))
            _set_if(row, column, value, styles)
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _ensure_layer_review_value(parts: dict[str, bytes], shared: list[str]) -> None:
    worksheet = _worksheet_path(parts, "LOV")
    root = ET.fromstring(parts[worksheet])
    rows = _rows(root)
    header = rows[0]
    styles = _cell_styles(rows[1:])
    desired = {"datatype": {"TBD_NEEDS_REVIEW"}, "pii": {"TBD_NEEDS_REVIEW"}}
    attributes = ET.fromstring(parts[_worksheet_path(parts, "Attributes")])
    kind = ""
    attribute_headers = {}
    for candidate, target in _LAYER_TARGETS.items():
        try:
            _header, attribute_headers = _layer_header(attributes, shared, target)
            kind = candidate
            break
        except ValueError:
            continue
    if not kind:
        raise ValueError("layer workbook is missing its Attributes header")
    columns = _layer_attribute_columns(attribute_headers, _LAYER_TARGETS[kind])
    for row in _rows(attributes):
        values = _row_values(row, shared)
        desired["datatype"].update(filter(None, (
            values.get(columns["source_type"] or 0, ""),
            values.get(columns["target_type"] or 0, ""))))
        desired["pii"].update(filter(None, (
            values.get(columns["source_pii"] or 0, ""),
            values.get(columns["target_pii"] or 0, ""))))
    for heading in ("datatype", "pii"):
        column = next((_column_number(cell.get("r", "")) for cell in header.findall("main:c", _NS)
                       if _normal(_cell_text(cell, shared)) == heading), None)
        if column is None:
            continue
        existing = {_row_values(row, shared).get(column, "").casefold() for row in rows[1:]}
        for value in sorted(desired[heading], key=str.casefold):
            if value.casefold() in existing:
                continue
            row = next((row for row in rows[1:] if not _row_values(row, shared).get(column)), None)
            if row is None:
                break
            _set_cell(row, column, value, styles)
            existing.add(value.casefold())
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _write_query_values(parts: dict[str, bytes], shared: list[str], values: dict[str, list[str]]) -> None:
    worksheet = _worksheet_path(parts, "Query")
    root = ET.fromstring(parts[worksheet])
    rows = _rows(root)
    header = next((row for row in rows if _row_number(row) == 1), None)
    if header is None:
        raise ValueError("campaign template Query sheet is missing its header")
    columns = {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
               for cell in header.findall("main:c", _NS) if _cell_text(cell, shared)}
    styles = _cell_styles(rows)
    sheet_data = root.find("main:sheetData", _NS)
    if sheet_data is None:
        raise ValueError("campaign template Query sheet is missing worksheet data")
    for name, items in values.items():
        column = columns.get(_normal(name))
        if column is None:
            continue
        for row in rows[1:]:
            cell = _find_cell(row, column)
            if cell is not None and _cell_text(cell, shared):
                _set_cell(row, column, "", styles)
        for index, value in enumerate(items, start=2):
            row = next((candidate for candidate in _rows(root)
                        if _row_number(candidate) == index), None)
            if row is None:
                row = ET.Element(_tag("row"), {"r": str(index)})
                sheet_data.append(row)
            _set_cell(row, column, str(value), styles)
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _metadata_label_row(root: ET.Element, shared: list[str]) -> ET.Element:
    label_row = next((row for row in _rows(root) if any(
        "source system name" in _normal(_cell_text(cell, shared))
        for cell in row.findall("main:c", _NS))), None)
    if label_row is None:
        raise ValueError("campaign template is missing its Header metadata labels")
    return label_row


def _write_header_banner_labels(parts: dict[str, bytes], shared: list[str], labels: list[str]) -> None:
    worksheet = _worksheet_path(parts, "Source to Cleansed - Header")
    root = ET.fromstring(parts[worksheet])
    label_row = _metadata_label_row(root, shared)
    styles = _cell_styles([label_row])
    for offset, label in enumerate(labels[:12], start=6):
        _set_cell(label_row, offset, label, styles)
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _rename_sheet(parts: dict[str, bytes], old: str, new: str) -> None:
    root = ET.fromstring(parts["xl/workbook.xml"])
    sheet = next((item for item in root.findall("main:sheets/main:sheet", _NS)
                  if item.get("name") == old), None)
    if sheet is None:
        raise ValueError(f"campaign workbook is missing worksheet {old!r}")
    sheet.set("name", new)
    parts["xl/workbook.xml"] = ET.tostring(root, encoding="utf-8", xml_declaration=True)
    before, after = old.encode(), new.encode()
    for name in list(parts):
        if name.startswith("xl/worksheets/") and name.endswith(".xml"):
            parts[name] = parts[name].replace(before, after)


def _remove_sheet(parts: dict[str, bytes], zip_info: dict[str, zipfile.ZipInfo], name: str) -> None:
    worksheet = _worksheet_path(parts, name)
    workbook = ET.fromstring(parts["xl/workbook.xml"])
    sheets = workbook.find("main:sheets", _NS)
    if sheets is None:
        raise ValueError("campaign workbook is missing its sheet collection")
    sheet = next(item for item in sheets if item.get("name") == name)
    rel_id = sheet.get(f"{{{_DOC_REL}}}id")
    sheets.remove(sheet)
    parts["xl/workbook.xml"] = ET.tostring(workbook, encoding="utf-8", xml_declaration=True)

    rels = ET.fromstring(parts["xl/_rels/workbook.xml.rels"])
    relationship = next(item for item in rels if item.get("Id") == rel_id)
    rels.remove(relationship)
    calc_chain = next((item for item in rels
                       if item.get("Type", "").endswith("/calcChain")), None)
    if calc_chain is not None:
        rels.remove(calc_chain)
    parts["xl/_rels/workbook.xml.rels"] = ET.tostring(
        rels, encoding="utf-8", xml_declaration=True)

    content_types = ET.fromstring(parts["[Content_Types].xml"])
    part_name = f"/{worksheet}"
    override = next((item for item in content_types
                     if item.get("PartName") == part_name), None)
    if override is not None:
        content_types.remove(override)
    calc_override = next((item for item in content_types
                          if item.get("PartName") == "/xl/calcChain.xml"), None)
    if calc_override is not None:
        content_types.remove(calc_override)
    parts["[Content_Types].xml"] = ET.tostring(
        content_types, encoding="utf-8", xml_declaration=True)

    relationship_path = str(PurePosixPath(worksheet).parent / "_rels" /
                            f"{PurePosixPath(worksheet).name}.rels")
    for path in (worksheet, relationship_path):
        parts.pop(path, None)
        zip_info.pop(path, None)
    parts.pop("xl/calcChain.xml", None)
    zip_info.pop("xl/calcChain.xml", None)


def _transition_text(value: str, source_layer: str, target_layer: str) -> str:
    if value.startswith("Note: Landed / Sourced Layer design"):
        return f"Note: This sheet maps {source_layer} data to the {target_layer} layer."
    value = re.sub(r"\bSource\b", "__SOURCE_LAYER__", value)
    value = re.sub(r"\bCleansed\b", "__TARGET_LAYER__", value)
    return value.replace("__SOURCE_LAYER__", source_layer).replace("__TARGET_LAYER__", target_layer)


def _relabel_transition(parts: dict[str, bytes], sheet_name: str,
                        source_layer: str, target_layer: str) -> None:
    worksheet = _worksheet_path(parts, sheet_name)
    root = ET.fromstring(parts[worksheet])
    shared = _shared_strings(parts)
    for row in _rows(root):
        for cell in row.findall("main:c", _NS):
            value = _cell_text(cell, shared)
            changed = _transition_text(value, source_layer, target_layer)
            if changed != value:
                _set_cell(row, _column_number(cell.get("r", "")), changed, {})
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _next_part_index(parts: dict[str, bytes], prefix: str, suffix: str) -> int:
    indexes = []
    pattern = re.compile(rf"^{re.escape(prefix)}(\d+){re.escape(suffix)}$")
    for name in parts:
        match = pattern.match(name)
        if match:
            indexes.append(int(match.group(1)))
    return max(indexes, default=0) + 1


def _add_sheet(parts: dict[str, bytes], zip_info: dict[str, zipfile.ZipInfo],
               source_parts: dict[str, bytes], source_info: dict[str, zipfile.ZipInfo],
               source_name: str, target_name: str) -> None:
    source_path = _worksheet_path(source_parts, source_name)
    index = _next_part_index(parts, "xl/worksheets/sheet", ".xml")
    target_path = f"xl/worksheets/sheet{index}.xml"
    parts[target_path] = source_parts[source_path]
    info = deepcopy(source_info[source_path])
    info.filename = target_path
    zip_info[target_path] = info

    source_rel_path = str(PurePosixPath(source_path).parent / "_rels" /
                          f"{PurePosixPath(source_path).name}.rels")
    if source_rel_path in source_parts:
        target_rel_path = f"xl/worksheets/_rels/sheet{index}.xml.rels"
        parts[target_rel_path] = source_parts[source_rel_path]
        info = deepcopy(source_info[source_rel_path])
        info.filename = target_rel_path
        zip_info[target_rel_path] = info

    rels = ET.fromstring(parts["xl/_rels/workbook.xml.rels"])
    relationship_ids = [int(match.group(1)) for item in rels
                        if (match := re.fullmatch(r"rId(\d+)", item.get("Id", "")))]
    rel_id = f"rId{max(relationship_ids, default=0) + 1}"
    ET.SubElement(rels, f"{{{_PKG_REL}}}Relationship", {
        "Id": rel_id,
        "Type": "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet",
        "Target": f"worksheets/sheet{index}.xml",
    })
    parts["xl/_rels/workbook.xml.rels"] = ET.tostring(
        rels, encoding="utf-8", xml_declaration=True)

    workbook = ET.fromstring(parts["xl/workbook.xml"])
    sheets = workbook.find("main:sheets", _NS)
    if sheets is None:
        raise ValueError("campaign workbook is missing its sheet collection")
    sheet_ids = [int(item.get("sheetId", "0")) for item in sheets]
    sheet = ET.Element(_tag("sheet"), {
        "name": target_name,
        "sheetId": str(max(sheet_ids, default=0) + 1),
        f"{{{_DOC_REL}}}id": rel_id,
    })
    query_index = next((offset for offset, item in enumerate(sheets)
                        if item.get("name") == "Query"), len(sheets))
    sheets.insert(query_index, sheet)
    parts["xl/workbook.xml"] = ET.tostring(workbook, encoding="utf-8", xml_declaration=True)

    content_types = ET.fromstring(parts["[Content_Types].xml"])
    ET.SubElement(content_types, f"{{{_CONTENT_TYPES}}}Override", {
        "PartName": f"/{target_path}",
        "ContentType": "application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml",
    })
    parts["[Content_Types].xml"] = ET.tostring(
        content_types, encoding="utf-8", xml_declaration=True)


def transition_sheet_names(source_layer: str, target_layer: str) -> tuple[str, str]:
    if (source_layer, target_layer) == ("Source", "Cleansed"):
        return "Source to Cleansed - Header", "Source to Cleansed - Attributes"
    prefix = f"{source_layer}-{target_layer}"
    return f"{prefix} - Header", f"{prefix} - Attributes"


def combine_transition_workbooks(rendered: list[tuple[str, str, str]], output_path: str,
                                 version_entries: list[dict[str, str]] | None = None,
                                 query_values: dict[str, list[str]] | None = None) -> None:
    """Combine rendered relations into one latest-style workbook with one sheet pair per transition."""
    if not rendered:
        raise ValueError("at least one rendered transition is required")
    with zipfile.ZipFile(rendered[0][0]) as archive:
        parts = {name: archive.read(name) for name in archive.namelist()}
        zip_info = {name: deepcopy(archive.getinfo(name)) for name in archive.namelist()}
    for index, (path, source_layer, target_layer) in enumerate(rendered):
        header_name, attributes_name = transition_sheet_names(source_layer, target_layer)
        if index == 0:
            _rename_sheet(parts, "Source to Cleansed - Header", header_name)
            _rename_sheet(parts, "Source to Cleansed - Attributes", attributes_name)
        else:
            with zipfile.ZipFile(path) as archive:
                source_parts = {name: archive.read(name) for name in archive.namelist()}
                source_info = {name: deepcopy(archive.getinfo(name)) for name in archive.namelist()}
            _add_sheet(parts, zip_info, source_parts, source_info,
                       "Source to Cleansed - Header", header_name)
            _add_sheet(parts, zip_info, source_parts, source_info,
                       "Source to Cleansed - Attributes", attributes_name)
        _relabel_transition(parts, header_name, source_layer, target_layer)
        _relabel_transition(parts, attributes_name, source_layer, target_layer)
    _remove_sheet(parts, zip_info, "Source to Cleansed OLD")
    shared = _shared_strings(parts)
    if version_entries:
        _write_version_entries(parts, shared, version_entries)
    if query_values:
        _write_query_values(parts, shared, query_values)
    _write_package(output_path, parts, zip_info)


def _set_target_description(parts: dict[str, bytes], shared: list[str], value: str) -> None:
    worksheet = _worksheet_path(parts, "Source to Cleansed - Header")
    root = ET.fromstring(parts[worksheet])
    label_cell = next((cell for row in _rows(root) for cell in row.findall("main:c", _NS)
                       if "target table description" in _normal(_cell_text(cell, shared))), None)
    if label_cell is None:
        raise ValueError("campaign template is missing Target Table Description")
    row = next(row for row in _rows(root) if label_cell in row.findall("main:c", _NS))
    column = _column_number(label_cell.get("r", "")) + 1
    style = label_cell.get("s")
    _set_cell(row, column, value, {column: style} if style is not None else {})
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _write_header_rows(parts: dict[str, bytes], shared: list[str], values: list[dict[str, str]]) -> None:
    worksheet = _worksheet_path(parts, "Source to Cleansed - Header")
    root = ET.fromstring(parts[worksheet])
    label_row = _metadata_label_row(root, shared)
    labels = {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
              for cell in label_row.findall("main:c", _NS) if _cell_text(cell, shared)}
    start = _row_number(label_row) + 1
    template = next((row for row in _rows(root) if _row_number(row) == start), None)
    if template is None:
        raise ValueError("campaign template is missing its first Header data row")
    styles = _cell_styles([template])
    sheet_data = root.find("main:sheetData", _NS)
    if sheet_data is None:
        raise ValueError("campaign template Header is missing worksheet data")

    def column_for(label: str) -> int | None:
        normal = _normal(label)
        return next((column for text, column in labels.items() if normal in text), None)

    for index, item in enumerate(values):
        number = start + index
        row = _row_at_or_clone(root, number, template)
        for column in labels.values():
            _set_cell(row, column, "", styles)
        for label, value in item.items():
            column = column_for(label)
            if column is not None:
                _set_cell(row, column, str(value or ""), styles)
    dimension = root.find("main:dimension", _NS)
    if dimension is not None and values:
        final = start + len(values) - 1
        dimension.set("ref", _extend_final_row(dimension.get("ref", ""), start + 7, max(start + 7, final)))
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _matching_row(rows: list[ET.Element], headers: dict[str, int], shared: list[str], source: str, column: str,
                  original_column: str, note_only: bool, assigned: set[int]):
    source_col = headers["source field name"]
    target_col = headers["cleansed field name"]
    if note_only:
        comments_col = headers["comments"]
        for row in rows:
            if id(row) in assigned:
                continue
            values = _row_values(row, shared)
            if source == "__RELATION_LOGIC__" and values.get(headers["source file/table name"]) == source:
                return row
            if not values.get(target_col) and values.get(comments_col):
                return row
    for row in rows:
        if id(row) in assigned:
            continue
        values = _row_values(row, shared)
        if original_column and _normal(values.get(target_col)) == _normal(original_column):
            return row
    for row in rows:
        if id(row) in assigned:
            continue
        values = _row_values(row, shared)
        if column and _normal(values.get(target_col)) == _normal(column):
            return row
    for row in rows:
        if id(row) in assigned:
            continue
        values = _row_values(row, shared)
        if source and _normal(values.get(source_col)) == _normal(source):
            return row
    return next((row for row in rows if id(row) not in assigned
                 and not _row_values(row, shared).get(source_col)
                 and not _row_values(row, shared).get(target_col)), None)


def _clear_cells(row: ET.Element, columns, styles: dict[int, str]) -> None:
    for column in columns:
        _set_cell(row, column, "", styles)
        cell = _find_cell(row, column)
        cell.attrib.pop("t", None)
        for child in list(cell):
            cell.remove(child)


def _clear_mapping_row(row: ET.Element, headers: dict[str, int], shared: list[str], styles: dict[int, str],
                       force: bool = False) -> None:
    if not force:
        values = _row_values(row, shared)
        source = values.get(headers["source field name"], "")
        target = values.get(headers["cleansed field name"], "")
        comments = values.get(headers["comments"], "")
        managed_note = comments.startswith(("PROPOSAL: ", "HUMAN REVIEW REQUIRED: ",
                                            "ACCEPTED: ", "REJECTED: ", "DEFERRED: "))
        if not source and not target and not managed_note:
            return
    _clear_cells(row, headers.values(), styles)


def _extend_final_row(reference: str, old_row: int, new_row: int) -> str:
    def extend(token: str) -> str:
        end = token.rsplit(":", 1)[-1]
        match = _CELL_REFERENCE_END.search(end)
        if match is None or int(match.group("row").replace("$", "")) != old_row:
            return token
        row_marker = "$" if match.group("row").startswith("$") else ""
        new_end = f"{match.group('column')}{row_marker}{new_row}"
        return f"{token}:{new_end}" if ":" not in token else f"{token[:-len(end)]}{new_end}"

    return " ".join(extend(token) for token in reference.split())


def _extend_mapping_ranges(root: ET.Element, old_row: int, new_row: int) -> None:
    for element in root.iter():
        name = element.tag.rsplit("}", 1)[-1]
        attribute = "sqref" if name == "dataValidation" else "ref" if name in {"dimension", "autoFilter"} else None
        if attribute and (reference := element.get(attribute)):
            element.set(attribute, _extend_final_row(reference, old_row, new_row))


def _append_mapping_row(root: ET.Element, rows: list[ET.Element], headers: dict[str, int], shared: list[str],
                        styles: dict[int, str], clear_columns=None) -> ET.Element:
    source = next((row for row in reversed(rows) if row.findall("main:c", _NS)), None)
    if source is None:
        raise ValueError("campaign template has no formatted mapping row to extend")
    old_row = max(_row_number(row) for row in rows)
    new_row = old_row + 1
    clone = deepcopy(source)
    clone.set("r", str(new_row))
    for cell in clone.findall("main:c", _NS):
        cell.set("r", _cell_reference(_column_number(cell.get("r", "")), new_row))
    sheet_data = root.find("main:sheetData", _NS)
    if sheet_data is None:
        raise ValueError("campaign template is missing worksheet data")
    worksheet_rows = sheet_data.findall("main:row", _NS)
    last_row = max((_row_number(row) for row in worksheet_rows), default=old_row)
    collision = any(_row_number(row) == new_row for row in worksheet_rows)
    if collision:
        for trailing in reversed(worksheet_rows):
            number = _row_number(trailing)
            if number < new_row:
                continue
            trailing.set("r", str(number + 1))
            for cell in trailing.findall("main:c", _NS):
                cell.set("r", _cell_reference(_column_number(cell.get("r", "")), number + 1))
    dimension = root.find("main:dimension", _NS)
    if dimension is not None and collision:
        dimension.set("ref", _extend_final_row(dimension.get("ref", ""), last_row, last_row + 1))
    following = next((index for index, row in enumerate(sheet_data.findall("main:row", _NS))
                      if _row_number(row) > old_row), len(sheet_data))
    sheet_data.insert(following, clone)
    _extend_mapping_ranges(root, old_row, new_row)
    if clear_columns is None:
        _clear_mapping_row(clone, headers, shared, styles, force=True)
    else:
        _clear_cells(clone, clear_columns, styles)
    rows.append(clone)
    return clone


def _workbook_headers(path: str) -> dict[str, int] | None:
    try:
        with zipfile.ZipFile(path) as archive:
            parts = {name: archive.read(name) for name in archive.namelist()}
        worksheet = _worksheet_path(parts, "Source to Cleansed - Attributes")
        root = ET.fromstring(parts[worksheet])
        _, headers = _header_cells(root, _shared_strings(parts))
        return headers
    except (ET.ParseError, KeyError, OSError, ValueError, zipfile.BadZipFile):
        return None


def _has_campaign_headers(headers: dict[str, int] | None, pii_headers: set[str]) -> bool:
    return headers is not None and "source file/table name" in headers and pii_headers <= headers.keys()


def is_campaign_workbook(path: str) -> bool:
    return _has_campaign_headers(_workbook_headers(path), _CURRENT_PII_HEADERS)


def is_legacy_campaign_workbook(path: str) -> bool:
    return _has_campaign_headers(_workbook_headers(path), _LEGACY_PII_HEADERS)


def layer_workbook_kind(path: str) -> str | None:
    """Return the supplied Nucleus layer-template kind, if ``path`` uses that shape."""
    try:
        with zipfile.ZipFile(path) as archive:
            parts = {name: archive.read(name) for name in archive.namelist()}
        root = ET.fromstring(parts[_worksheet_path(parts, "Attributes")])
        shared = _shared_strings(parts)
        header_values = next(({
            _normal(_cell_text(cell, shared)) for cell in row.findall("main:c", _NS)
            if _cell_text(cell, shared)} for row in _rows(root)
            if any(_normal(_cell_text(cell, shared)) == "comments"
                   for cell in row.findall("main:c", _NS))), set())
    except (ET.ParseError, KeyError, OSError, ValueError, zipfile.BadZipFile):
        return None
    for kind in ("lite_gold", "gold", "silver", "bronze"):
        target = _LAYER_TARGETS[kind]
        if any(target in value and "field name" in value for value in header_values):
            return kind
    return None


def is_layer_workbook(path: str) -> bool:
    return layer_workbook_kind(path) is not None


def layer_metadata_review_count(path: str) -> int:
    if not is_layer_workbook(path):
        return 0
    with zipfile.ZipFile(path) as archive:
        parts = {name: archive.read(name) for name in archive.namelist()}
    shared = _shared_strings(parts)
    marker = "tbd_needs_review"
    return sum(
        _normal(_cell_text(cell, shared)) == marker
        for sheet_name in ("Version History", "Header", "Attributes")
        for row in _rows(ET.fromstring(parts[_worksheet_path(parts, sheet_name)]))
        for cell in row.findall("main:c", _NS)
    )


def _layer_header(root: ET.Element, shared: list[str], target: str) -> tuple[ET.Element, dict[str, int]]:
    for row in _rows(root):
        headers = {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
                   for cell in row.findall("main:c", _NS) if _cell_text(cell, shared)}
        if any(target in name and "field name" in name for name in headers) and "comments" in headers:
            return row, headers
    raise ValueError(f"{target.title()} template is missing its Attributes header")


def _header_column(headers: dict[str, int], *terms: str, exclude: tuple[str, ...] = ()) -> int | None:
    return next((column for name, column in headers.items()
                 if all(term in name for term in terms) and not any(term in name for term in exclude)), None)


def _display_type(value: object) -> str:
    text = str(value or "").strip()
    return {
        "bigint": "Bigint", "smallint": "Smallint", "integer": "Integer",
        "string": "String", "boolean": "Boolean", "timestamp": "Timestamp", "datetime": "Timestamp",
        "date": "Date", "double": "Double", "decimal": "Decimal", "binary": "Binary",
        "array": "Array", "map": "Map", "struct": "Struct",
    }.get(text.casefold(), text)


# Kingfisher's mapping for specifications written before PII levels (Nucleus PII Classification):
# TRUE is Level 2 and LIMITED (INDIRECT) is Level 1. A spec that states a level keeps it.
_LEGACY_PII_LEVELS = {"true": "Level 2", "limited": "Level 1", "indirect": "Level 1"}


def _display_pii(value: object) -> str:
    text = str(value or "").strip()
    normal = text.casefold()
    if normal in {"false", "non personal", "no"}:
        return "Non Personal"
    if normal in _LEGACY_PII_LEVELS:
        return _LEGACY_PII_LEVELS[normal]
    return {f"level {index}": f"Level {index}" for index in range(1, 5)}.get(normal, text)


def _relation_parts(value: object) -> tuple[str, str, str]:
    parts = [part.strip() for part in str(value or "").split(".") if part.strip() and part.strip() != "--"]
    if len(parts) >= 3:
        return parts[-3], parts[-2], parts[-1]
    if len(parts) == 2:
        return "", parts[0], parts[1]
    return "", "", parts[0] if parts else ""


def _layer_attribute_columns(headers: dict[str, int], target: str) -> dict[str, int | None]:
    target_name = _header_column(headers, target, "field name", exclude=("description",))
    source_name = next((column for name, column in headers.items()
                        if "field name" in name and "description" not in name and column != target_name), None)
    target_order = _header_column(headers, target, "field order")
    orders = [column for name, column in headers.items() if "field order" in name]
    if target_order is None and len(orders) > 1:
        target_order = orders[-1]
    source_order = next((column for column in orders if column != target_order), orders[0] if orders else None)
    source_table = next((column for name, column in headers.items()
                         if "table name" in name and target not in name), None)
    return {
        "source_order": source_order,
        "source_catalog": next((column for name, column in headers.items()
                                 if "database catalog name" in name and target not in name), None),
        "source_schema": next((column for name, column in headers.items()
                                if "database schema name" in name and target not in name), None),
        "source_table": source_table or _header_column(headers, "source file/table name"),
        "source_name": source_name,
        "source_description": next((column for name, column in headers.items()
                                     if "field description" in name and target not in name), None),
        "source_type": next((column for name, column in headers.items()
                              if "data type" in name and target not in name), None),
        "source_length": next((column for name, column in headers.items()
                                if "length" in name and target not in name), None),
        "source_precision": next((column for name, column in headers.items()
                                   if "precision" in name and target not in name), None),
        "source_key": next((column for name, column in headers.items()
                             if "key" in name and target not in name and "table" not in name), None),
        "source_fk_table": next((column for name, column in headers.items()
                                  if "pk table" in name and target not in name and "key" not in name), None),
        "source_fk_key": next((column for name, column in headers.items()
                                if "pk table key" in name and target not in name), None),
        "source_nullable": next((column for name, column in headers.items()
                                  if "nullable" in name and target not in name), None),
        "source_pii": next((column for name, column in headers.items()
                             if "pii" in name and target not in name), None),
        "source_dq": next((column for name, column in headers.items()
                            if "dq validation" in name and column < (target_name or 0)), None),
        "version": _header_column(headers, "version"),
        "row_update": _header_column(headers, "row update type"),
        "target_order": target_order,
        "target_table": _header_column(headers, target, "table name", exclude=("pk",)),
        "target_name": target_name,
        "description": _header_column(headers, target, "field description"),
        "transform": _header_column(headers, "transformation logic"),
        "source_sample": next((column for name, column in headers.items()
                                if "sample" in name and column < (target_name or 0)), None),
        "target_sample": next((column for name, column in headers.items()
                                if "sample" in name and column > (target_name or 0)), None),
        "target_type": _header_column(headers, target, "data type"),
        "target_length": _header_column(headers, target, "length"),
        "target_precision": _header_column(headers, target, "precision"),
        "target_key": next((column for name, column in headers.items()
                             if target in name and "key" in name and "table" not in name), None),
        "target_fk_relation": next((column for name, column in headers.items()
                                     if target in name and "fk joins to" in name), None),
        "target_fk_table": next((column for name, column in headers.items()
                                  if target in name and "pk table for fk" in name), None),
        "target_fk_key": next((column for name, column in headers.items()
                                if target in name and "pk table key" in name), None),
        "cdc": _header_column(headers, "change data capture"),
        "target_nullable": _header_column(headers, target, "nullable"),
        "target_pii": _header_column(headers, target, "pii"),
        "dq": next((column for name, column in headers.items()
                     if "dq validation" in name and (target in name or column > (target_name or 0))), None),
        "tags": next((column for name, column in headers.items()
                       if "column level" in name and "tag" in name), None),
        "advanced": next((column for name, column in headers.items()
                           if "advanced business rules" in name), None),
        "comments": headers.get("comments"),
    }


def _set_if(root_row: ET.Element, column: int | None, value: object, styles: dict[int, str]) -> None:
    if column is not None:
        _set_cell(root_row, column, str(value or ""), styles)


def _clear_layer_row(row: ET.Element, headers: dict[str, int], styles: dict[int, str]) -> None:
    _clear_cells(row, headers.values(), styles)


def _shift_row_references(value: str, start: int, amount: int = 1) -> str:
    return re.sub(r"(\$?[A-Z]+)(\$?)(\d+)", lambda match: (
        f"{match.group(1)}{match.group(2)}{int(match.group(3)) + amount}"
        if int(match.group(3)) >= start else match.group(0)), value)


def _insert_blank_row(root: ET.Element, number: int, template: ET.Element) -> ET.Element:
    sheet_data = root.find("main:sheetData", _NS)
    if sheet_data is None:
        raise ValueError("worksheet is missing sheetData")
    for row in reversed(_rows(root)):
        current = _row_number(row)
        if current < number:
            continue
        row.set("r", str(current + 1))
        for cell in row.findall("main:c", _NS):
            cell.set("r", _cell_reference(_column_number(cell.get("r", "")), current + 1))
    for element in root.iter():
        for attribute in ("ref", "sqref"):
            if reference := element.get(attribute):
                element.set(attribute, _shift_row_references(reference, number))
    clone = deepcopy(template)
    clone.set("r", str(number))
    for cell in clone.findall("main:c", _NS):
        cell.set("r", _cell_reference(_column_number(cell.get("r", "")), number))
        cell.attrib.pop("t", None)
        for child in list(cell):
            cell.remove(child)
    following = next((index for index, row in enumerate(sheet_data.findall("main:row", _NS))
                      if _row_number(row) > number), len(sheet_data))
    sheet_data.insert(following, clone)
    return clone


def _header_data_rows(root: ET.Element, header: ET.Element, count: int, shared: list[str]) -> list[ET.Element]:
    rows = _rows(root)
    start = _row_number(header) + 1
    stop = next((_row_number(row) for row in rows if _row_number(row) >= start
                 and any(_cell_text(cell, shared) for cell in row.findall("main:c", _NS))), start + 3)
    available = [row for row in rows if start <= _row_number(row) < stop]
    template = available[0] if available else header
    while len(available) < count:
        available.append(_insert_blank_row(root, start + len(available), template))
        stop += 1
    return available[:count]


def _banner_value(record: dict, label: str) -> str:
    banner = _normal(re.split(r"\s*\(", label, 1)[0])
    match = next((value for name, value in record.items()
                  if _normal(re.split(r"\s*\(", str(name), 1)[0]) == banner), "")
    if isinstance(match, bool):
        return "TRUE" if match else "FALSE"
    return str(match or "").upper() if str(match or "").casefold() in {"true", "false"} else str(match or "")


def _source_header_value(label: str, record: dict, relation, context: dict, target: str) -> str:
    normal = _normal(label)
    direct = {_normal(name): str(value or "") for name, value in record.items()}
    if "true" in normal and "false" in normal:
        return _banner_value(record, label)
    if "source system name" in normal:
        return direct.get("source system name", relation.source_system)
    if "meta data provder key" in normal:
        return direct.get("meta data provider key", "TBD_NEEDS_REVIEW")
    if "iserver code" in normal:
        return direct.get("source system iserver code", "TBD_NEEDS_REVIEW")
    if "raw database catalog name" in normal:
        return "TBD_NEEDS_REVIEW"
    if "raw database schema name" in normal:
        return "TBD_NEEDS_REVIEW"
    if "raw table name" in normal:
        return "TBD_NEEDS_REVIEW"
    if "database catalog name" in normal:
        return direct.get("source database catalog name") or "TBD_NEEDS_REVIEW"
    if "database schema name" in normal or "source {schema name}" in normal:
        return (direct.get("source {schema name}") or direct.get("source database schema name")
                or "TBD_NEEDS_REVIEW")
    if "temporary table name" in normal or "table name (alias)" in normal:
        return direct.get("post-join temporary table name", "")
    if "table name" in normal or "file name" in normal:
        return direct.get("source table name") or "TBD_NEEDS_REVIEW"
    if "source type" in normal:
        return direct.get("source type", "TBD_NEEDS_REVIEW")
    if "table version" in normal:
        return direct.get("version", "Latest")
    if "update frequency" in normal:
        return direct.get("update frequency", context.get("description_refresh", "TBD_NEEDS_REVIEW"))
    if "full loads" in normal or "incremental records" in normal:
        return context.get("description_load_type", "TBD_NEEDS_REVIEW")
    if "inserted / updated / deleted" in normal or "identify new / updated / deleted" in normal:
        return direct.get(normal) or "TBD_NEEDS_REVIEW"
    if "data retention period" in normal:
        return direct.get("data retention period") or "TBD_NEEDS_REVIEW"
    if "source transformation" in normal:
        return direct.get("pre-join source transformation", direct.get("source transform", ""))
    if "where clause" in normal or "filter rules" in normal:
        return direct.get("where clause", direct.get("filter rules", ""))
    if "join type" in normal:
        return direct.get("join type") or "--"
    if "join condition" in normal:
        return direct.get("join condition") or "--"
    if "design comments" in normal:
        notes = [direct.get("design comments", "")]
        if direct.get("source system iserver code"):
            notes.append("Source system iServer code: " + direct["source system iserver code"])
        if direct.get("source system description"):
            notes.append("Source system reference: " + direct["source system description"])
        return "\n".join(filter(None, notes))
    return ""


def _target_header_value(label: str, record: dict, relation, context: dict, target: str) -> str:
    normal = _normal(label)
    if "true" in normal and "false" in normal:
        if isinstance(record.get("banners"), list):
            banner = _normal(re.split(r"\s*\(", label, 1)[0])
            selected = {_normal(re.split(r"\s*\(", item, 1)[0]) for item in record["banners"]}
            return "TRUE" if banner in selected else "FALSE"
        return _banner_value(record, label)
    if "database catalog name" in normal:
        return relation.catalog or "TBD_NEEDS_REVIEW"
    if "database schema name" in normal:
        return relation.schema or record.get("schema", "") or "TBD_NEEDS_REVIEW"
    if "table name" in normal:
        return relation.table
    if "table version" in normal:
        return "1"
    if "data asset" in normal:
        return relation.data_asset or record.get("data_asset", "") or "TBD_NEEDS_REVIEW"
    if "update frequency" in normal:
        return relation.update_frequency or record.get("update_frequency", "") or "TBD_NEEDS_REVIEW"
    if "where clause" in normal:
        return record.get("where_clause", "")
    if "design comments" in normal:
        notes = [record.get("design_comments", ""), *getattr(relation, "warnings", []),
                 *context.get("review_items", [])]
        return "\n".join(filter(None, notes))
    return ""


def _write_layer_header(parts: dict[str, bytes], shared: list[str], relation, target: str,
                        rows: list[dict], context: dict) -> None:
    worksheet = _worksheet_path(parts, "Header")
    root = ET.fromstring(parts[worksheet])
    all_rows = _rows(root)
    description = context.get("description") or "TBD_NEEDS_REVIEW"
    description_cell = next((cell for row in all_rows for cell in row.findall("main:c", _NS)
                             if "description" in _normal(_cell_text(cell, shared))), None)
    if description_cell is not None:
        row = next(row for row in all_rows if description_cell in row.findall("main:c", _NS))
        column = _column_number(description_cell.get("r", "")) + 1
        _set_cell(row, column, description, _cell_styles([row]))
    materialization = str(getattr(relation, "materialization", "") or (
        "view" if str(getattr(relation, "layer", "")).casefold() == "view" else "table")).casefold()
    candidates = []
    for row in all_rows:
        values = {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
                  for cell in row.findall("main:c", _NS) if _cell_text(cell, shared)}
        if (any(target in name and "database catalog name" in name for name in values)
                and any(target in name and "table name" in name for name in values)):
            candidates.append((row, values))
    target_record = next((item for item in context.get("targets", [])
                          if _normal(item.get("table")) == _normal(relation.table)), {})
    if candidates:
        header, headers = candidates[-1] if materialization == "view" and len(candidates) > 1 else candidates[0]
        number = _row_number(header) + 1
        data = next((row for row in all_rows if _row_number(row) == number), None)
        if data is not None:
            styles = _cell_styles([data, header])
            for label, column in headers.items():
                _set_if(data, column, _target_header_value(label, target_record, relation, context, target), styles)

    source_candidates = []
    for row in all_rows:
        values = {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
                  for cell in row.findall("main:c", _NS) if _cell_text(cell, shared)}
        if ("source system name" in values
                or any("table name" in name and target not in name for name in values)):
            source_candidates.append((row, values))
    if source_candidates:
        header, headers = source_candidates[0]
        sources = [dict(item) for item in context.get("sources", [])]
        if target == "gold" and str(getattr(relation, "layer", "")).casefold() == "view":
            sources = []
        declared = []
        for item in rows:
            value = str(item.get("Source File/Table Name", ""))
            if value and value not in declared:
                declared.append(value)
        if not sources:
            for source in declared:
                catalog, schema, table = _relation_parts(source)
                sources.append({"source database catalog name": catalog,
                                "source {schema name}": schema, "source table name": table})
        available = _header_data_rows(root, header, max(1, len(sources)), shared)
        for record, data in zip(sources or [{}], available):
            styles = _cell_styles([data, header])
            for label, column in headers.items():
                _set_if(data, column, _source_header_value(label, record, relation, context, target), styles)

    join_header = next(((row, {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
                               for cell in row.findall("main:c", _NS) if _cell_text(cell, shared)})
                        for row in _rows(root)
                        if any(_normal(_cell_text(cell, shared)) == "join type"
                               for cell in row.findall("main:c", _NS))
                        and any("join database" in _normal(_cell_text(cell, shared))
                                for cell in row.findall("main:c", _NS))), None)
    if join_header and getattr(relation, "relation_logic", None):
        header, headers = join_header
        logic_rows = _header_data_rows(root, header, len(relation.relation_logic), shared)
        for logic, data in zip(relation.relation_logic, logic_rows):
            record = {
                "source database catalog name": "TBD_NEEDS_REVIEW",
                "source {schema name}": logic.get("source_schema", ""),
                "source table name": logic.get("source_table", ""),
                "pre-join source transformation": logic.get("source_transform", ""),
                "post-join temporary table name": logic.get("temporary_name", ""),
                "join type": logic.get("join_type", ""),
                "join condition": logic.get("join_condition", ""),
                "where clause": logic.get("where_clause", ""),
            }
            styles = _cell_styles([data, header])
            for label, column in headers.items():
                _set_if(data, column, _source_header_value(label, record, relation, context, target), styles)
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def write_layer_workbook(template_path: str, output_path: str, relation, rows: list[dict],
                         context: dict | None = None) -> None:
    """Populate one supplied Bronze, Silver, Gold, or Lite Gold workbook without rebuilding it."""
    kind = layer_workbook_kind(template_path)
    if kind is None:
        raise ValueError("layer template must be a supplied Bronze, Silver, Gold, or Lite Gold workbook")
    target = _LAYER_TARGETS[kind]
    with zipfile.ZipFile(template_path) as archive:
        parts = {name: archive.read(name) for name in archive.namelist()}
        zip_info = {name: deepcopy(archive.getinfo(name)) for name in archive.namelist()}
    shared = _shared_strings(parts)
    worksheet = _worksheet_path(parts, "Attributes")
    root = ET.fromstring(parts[worksheet])
    header, headers = _layer_header(root, shared, target)
    columns = _layer_attribute_columns(headers, target)
    data_rows = [row for row in _rows(root)
                 if _row_number(header) < _row_number(row) <= _row_number(header) + 500]
    styles = _cell_styles(data_rows)
    for row in data_rows:
        existing = _row_values(row, shared).get(columns["target_name"] or 0, "")
        if existing:
            _clear_layer_row(row, headers, styles)
    assigned: set[int] = set()
    next_order = 1
    for item in rows:
        name = str(item.get("Column", ""))
        target_row = next((row for row in data_rows if id(row) not in assigned
                           and _normal(_row_values(row, shared).get(columns["target_name"] or 0))
                           == _normal(name)), None)
        if target_row is None:
            target_row = next((row for row in data_rows if id(row) not in assigned
                               and not _row_values(row, shared).get(columns["target_name"] or 0)), None)
        if target_row is None:
            target_row = _append_mapping_row(
                root, data_rows, headers, shared, styles, clear_columns=headers.values())
        assigned.add(id(target_row))
        catalog, schema, source_table = _relation_parts(item.get("Source File/Table Name", ""))
        order = item.get("Order") or next_order
        next_order += 1
        key_semantics = str(item.get("Key Semantics", "target"))
        key = item.get("Key", "")
        target_pii = _display_pii(item.get("PII", "")) or "TBD_NEEDS_REVIEW"
        review_note = str(item.get("Review Note", ""))
        if target_pii == "TBD_NEEDS_REVIEW":
            review_note = _comment(review_note, f"PII classification needs review; legacy value: {item.get('PII', '')}")
        if name.startswith("Meta_"):
            review_note = _comment(review_note, "Declared metadata field")
        values = {
            "source_order": order,
            "source_catalog": catalog or ("TBD_NEEDS_REVIEW" if source_table else "--"),
            "source_schema": schema or ("TBD_NEEDS_REVIEW" if source_table else "--"),
            "source_table": source_table, "source_name": item.get("Source Field", ""),
            "source_description": item.get("Source Field Description", item.get("Field Description", ""))
                                  or "TBD_NEEDS_REVIEW",
            "source_type": _display_type(item.get("Source Data Type", "")) or "TBD_NEEDS_REVIEW",
            "source_length": item.get("Source Length", "") or "--",
            "source_precision": item.get("Source Precision", "") or "--",
            "source_key": key if key_semantics == "source" else "--",
            "source_fk_table": item.get("Source FK Table", "") or "--",
            "source_fk_key": item.get("Source FK Key", "") or "--",
            "source_nullable": item.get("Source Nullable", ""),
            "source_pii": _display_pii(item.get("Source PII", "")),
            "source_dq": item.get("Source DQ Validation Rule(s)", "") or "--",
            "version": item.get("Version", "1"), "row_update": "Insert",
            "target_order": order, "target_table": relation.table, "target_name": name,
            "description": item.get("Field Description", "") or "TBD_NEEDS_REVIEW",
            "transform": item.get("Transformation Logic", "") or "--",
            "source_sample": item.get("Example Values", "") or "--",
            "target_sample": item.get("Example Values", "") or "--",
            "target_type": _display_type(item.get("Data Type", "")) or "TBD_NEEDS_REVIEW",
            "target_length": item.get("Cleansed Length", "") or "--",
            "target_precision": item.get("Cleansed Precision", "") or "--",
            "target_key": key if key_semantics == "target" or (
                key_semantics == "source" and columns["source_key"] is None) else "--",
            "target_fk_relation": item.get("FK Relation", "") or "--",
            "target_fk_table": item.get("FK Table", "") or item.get("FK Relation", "") or "--",
            "target_fk_key": (item.get("FK Key", "") or (
                "TBD_NEEDS_REVIEW" if key == "FK" and columns["target_fk_key"] is not None else "")),
            "cdc": key if key_semantics == "cdc" else item.get("Change Data Capture", "") or "--",
            "target_nullable": item.get("Nullable", ""),
            "target_pii": target_pii,
            "dq": item.get("DQ Validation Rule(s)", "") or "--",
            "tags": item.get("Column Level UC Tags", "") or "--",
            "advanced": item.get("Advanced Business Rules", "") or "--",
            "comments": _comment(str(item.get("Comments", "")), review_note),
        }
        for semantic, value in values.items():
            _set_if(target_row, columns[semantic], value, styles)
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)
    render_context = context
    if render_context is None:
        try:
            read_layer_workbook(template_path)
        except ValueError:
            render_context = {}
    if render_context is not None:
        _write_layer_header(parts, shared, relation, target, rows, render_context)
    _write_layer_version_history(parts, shared, context or {}, kind)
    _ensure_layer_review_value(parts, shared)
    _write_package(output_path, parts, zip_info)


def read_layer_workbook(path: str) -> dict:
    """Read the populated cells from a supplied layer-template workbook without expanding its dimension."""
    kind = layer_workbook_kind(path)
    if kind is None:
        raise ValueError("not a Nucleus layer-template workbook")
    target = _LAYER_TARGETS[kind]
    with zipfile.ZipFile(path) as archive:
        parts = {name: archive.read(name) for name in archive.namelist()}
    shared = _shared_strings(parts)
    attributes_root = ET.fromstring(parts[_worksheet_path(parts, "Attributes")])
    header, headers = _layer_header(attributes_root, shared, target)
    columns = _layer_attribute_columns(headers, target)
    mappings = []
    for row in _rows(attributes_root):
        # Every row below the header: the writer extends past the template's preformatted rows,
        # so a wide relation (SAP_DI EKPO, 310 columns plus relation logic) runs past any fixed window.
        if not _row_number(header) < _row_number(row):
            continue
        values = _row_values(row, shared)
        name = values.get(columns["target_name"] or 0, "")
        if not name:
            continue
        source = ".".join(value for key in ("source_catalog", "source_schema", "source_table")
                          if (value := values.get(columns[key] or 0, "")) and value != "--")
        mappings.append({
            "source_relation": source,
            "source_field": values.get(columns["source_name"] or 0, ""),
            "source_description": values.get(columns["source_description"] or 0, ""),
            "source_type": values.get(columns["source_type"] or 0, ""),
            "source_key": values.get(columns["source_key"] or 0, ""),
            "target_field": name,
            "target_type": values.get(columns["target_type"] or 0, ""),
            "target_nullable": values.get(columns["target_nullable"] or 0, ""),
            "target_key": values.get(columns["target_key"] or 0, ""),
            "cdc": values.get(columns["cdc"] or 0, ""),
            "target_pii": values.get(columns["target_pii"] or 0, ""),
            "transform": values.get(columns["transform"] or 0, ""),
            "dq": values.get(columns["dq"] or 0, ""),
            "metadata": {
                "Field Description": values.get(columns["description"] or 0, ""),
                "Example Values": (values.get(columns["target_sample"] or 0, "")
                                   or values.get(columns["source_sample"] or 0, "")),
                "Source Data Type": values.get(columns["source_type"] or 0, ""),
                "Cleansed Length": values.get(columns["target_length"] or 0, ""),
                "Cleansed Precision": values.get(columns["target_precision"] or 0, ""),
                "Column Level UC Tags": values.get(columns["tags"] or 0, ""),
                "Comments": values.get(columns["comments"] or 0, ""),
            },
        })

    header_root = ET.fromstring(parts[_worksheet_path(parts, "Header")])
    header_rows = _rows(header_root)
    targets = []
    for candidate in header_rows:
        candidate_headers = {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
                             for cell in candidate.findall("main:c", _NS) if _cell_text(cell, shared)}
        table_column = _header_column(candidate_headers, target, "table name")
        if table_column is None:
            continue
        data = next((row for row in header_rows
                     if _row_number(row) == _row_number(candidate) + 1), None)
        if data is None:
            continue
        values = _row_values(data, shared)
        table = values.get(table_column, "")
        if table:
            targets.append((candidate, candidate_headers, values, table))
    if not targets:
        raise ValueError(f"{target.title()} workbook has no declared target")
    candidate, candidate_headers, values, table = targets[0]
    source_system = ""
    for row in header_rows:
        cells = {_normal(_cell_text(cell, shared)): _column_number(cell.get("r", ""))
                 for cell in row.findall("main:c", _NS) if _cell_text(cell, shared)}
        if "source system name" not in cells:
            continue
        data = next((item for item in header_rows if _row_number(item) == _row_number(row) + 1), None)
        if data is not None:
            source_system = _row_values(data, shared).get(cells["source system name"], "")
        break
    return {
        "kind": kind,
        "target": target,
        "catalog": values.get(_header_column(candidate_headers, target, "database catalog name") or 0, ""),
        "schema": values.get(_header_column(candidate_headers, target, "database schema name") or 0, ""),
        "table": table,
        "materialization": "view" if any(
            "views" in _normal(_cell_text(cell, shared))
            for row in header_rows[max(0, header_rows.index(candidate) - 2):header_rows.index(candidate) + 1]
            for cell in row.findall("main:c", _NS)) else "table",
        "data_asset": values.get(_header_column(candidate_headers, "data asset") or 0, ""),
        "update_frequency": values.get(_header_column(candidate_headers, "update frequency") or 0, ""),
        "source_system": source_system,
        "mappings": mappings,
    }


def audit_layer_workbook(path: str, template_path: str) -> dict:
    """Check that a layer workbook is authored, valid, and not a cosmetic template copy."""
    with zipfile.ZipFile(path) as archive:
        parts = {name: archive.read(name) for name in archive.namelist()}
    with zipfile.ZipFile(template_path) as archive:
        template_parts = {name: archive.read(name) for name in archive.namelist()}
    shared = _shared_strings(parts)
    header_path = _worksheet_path(parts, "Header")
    version_path = _worksheet_path(parts, "Version History")
    issues = []
    header = ET.fromstring(parts[header_path])
    placeholders = [_cell_text(cell, shared) for row in _rows(header)
                    for cell in row.findall("main:c", _NS)
                    if _cell_text(cell, shared).strip().startswith("<<")]
    if placeholders:
        issues.append(f"Header contains {len(placeholders)} template instruction placeholder(s)")
    if parts[version_path] == template_parts[_worksheet_path(template_parts, "Version History")]:
        issues.append("Version History is unchanged from the blank template")

    lov = ET.fromstring(parts[_worksheet_path(parts, "LOV")])
    lov_rows = _rows(lov)
    lov_headers = {_cell_text(cell, shared): _column_number(cell.get("r", ""))
                   for cell in lov_rows[0].findall("main:c", _NS)}
    allowed = {name: {_row_values(row, shared).get(lov_headers[name], "").casefold()
                      for row in lov_rows[1:] if _row_values(row, shared).get(lov_headers[name], "")}
               for name in ("DataType", "PII")}
    payload = read_layer_workbook(path)
    for mapping in payload["mappings"]:
        if mapping["target_type"] and mapping["target_type"].casefold() not in allowed["DataType"]:
            issues.append(f"{mapping['target_field']}: invalid data type {mapping['target_type']}")
        if mapping["target_pii"] and mapping["target_pii"].casefold() not in allowed["PII"]:
            issues.append(f"{mapping['target_field']}: invalid PII value {mapping['target_pii']}")
    technical = [mapping for mapping in payload["mappings"] if mapping["target_field"].startswith("Meta_")]
    metadata_markers = ("Inherited from approved layer template", "Matched to live code",
                        "Additional live-code metadata field", "Declared metadata field")
    if any(not any(marker in mapping["metadata"].get("Comments", "") for marker in metadata_markers)
           for mapping in technical):
        issues.append("mandatory metadata rows do not state their authority")
    return {"status": "passed" if not issues else "failed", "issues": issues,
            "mapping_rows": len(payload["mappings"]), "technical_rows": len(technical)}


def choose_campaign_template(source_path: str, explicit_template: str | None, input_dir: str | None) -> str:
    if is_campaign_workbook(source_path) or is_legacy_campaign_workbook(source_path):
        return source_path
    if explicit_template:
        if not is_campaign_workbook(explicit_template):
            raise ValueError("campaign template must be a current campaign workbook with "
                             "'Cleansed PII (TRUE/FALSE/ LIMITED)'")
        return explicit_template
    if input_dir:
        candidates = sorted(Path(input_dir).glob("*.xlsx"))
        campaigns = [str(path) for path in candidates if is_campaign_workbook(str(path))]
        if len(campaigns) == 1:
            return campaigns[0]
    raise ValueError("legacy input requires --campaign-template <current campaign workbook>")


def write_campaign_workbook(template_path: str, output_path: str, table: str, source_system: str,
                            rows: list[dict], catalog: str | None = None, schema: str | None = None,
                            header_values: dict[str, str] | None = None,
                            version_entry: dict[str, str] | None = None,
                            header_rows: list[dict[str, str]] | None = None,
                            header_banner_labels: list[str] | None = None,
                            version_entries: list[dict[str, str]] | None = None,
                            query_values: dict[str, list[str]] | None = None) -> None:
    """Copy a campaign template, updating its mapping rows and optional declared target metadata."""
    with zipfile.ZipFile(template_path) as archive:
        parts = {name: archive.read(name) for name in archive.namelist()}
        zip_info = {name: deepcopy(archive.getinfo(name)) for name in archive.namelist()}
    worksheet = _worksheet_path(parts, "Source to Cleansed - Attributes")
    shared = _shared_strings(parts)
    root = ET.fromstring(parts[worksheet])
    header, headers = _header_cells(root, shared)
    for old_header, current_header in _PII_HEADER_UPGRADES.items():
        if old_header in headers:
            _set_cell(header, headers[old_header], current_header, {})
    _, headers = _header_cells(root, shared)
    required = {"source field order", "source file/table name", "source field name", "source key (pk or fk)",
                "field order", "cleansed field name", "cleansed data type", "cleansed nullable (true/false)",
                *_CURRENT_PII_HEADERS, "transformation logic", "comments"}
    missing = sorted(required - headers.keys())
    if missing:
        raise ValueError(f"campaign template is missing attributes columns: {', '.join(missing)}")
    data_rows = _template_rows(root, header, headers, shared)
    styles = _cell_styles(data_rows)
    assigned = set()
    for item in rows:
        match_source = (item.get("Source File/Table Name", "")
                        if item.get("Note Only") else item.get("Source Field", ""))
        target = _matching_row(data_rows, headers, shared, str(match_source),
                               str(item.get("Column", "")), str(item.get("Original Column", "")),
                               bool(item.get("Note Only")), assigned)
        if target is None:
            target = _append_mapping_row(root, data_rows, headers, shared, styles)
        assigned.add(id(target))
        target_values = _row_values(target, shared)
        preserve_existing = bool(item.get("Preserve Existing")) and bool(
            target_values.get(headers["source field name"]) or target_values.get(headers["cleansed field name"]))
        apply_fields = set(item.get("Apply Fields", ()))
        values = _attribute_values(item, table)
        if preserve_existing:
            values = {name: value for name, value in values.items() if name in apply_fields}
        if item.get("Order") is not None:
            values["source field order"] = values["field order"] = str(item["Order"])
        source_table = _find_cell(target, headers["source file/table name"])
        requested_source_table = item.get("Source File/Table Name")
        if (not _is_formula(source_table)
                and (not requested_source_table or _is_path_like_source_table(requested_source_table))):
            values["source file/table name"] = table
        for name, value in values.items():
            existing = _find_cell(target, headers[name])
            if _is_formula(existing) and name not in apply_fields and not _proposal_changes_field(item, name):
                continue
            if (existing is not None and name in {"source field name", "cleansed field name"}
                    and _normal(_cell_text(existing, shared)) == _normal(value)
                    and name not in apply_fields
                    and not _proposal_changes_field(item, name)):
                continue
            _set_cell(target, headers[name], value, styles)
        comments = headers["comments"]
        comment_cell = _find_cell(target, comments)
        review_note = str(item.get("Review Note", ""))
        if review_note or "Comments" in item or not _is_formula(comment_cell):
            prior = str(item.get("Comments", _cell_text(comment_cell, shared)
                                 if comment_cell is not None else ""))
            _set_cell(target, comments, _comment(prior, review_note), styles)
    for row in data_rows:
        if id(row) not in assigned:
            _clear_mapping_row(row, headers, shared, styles)
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)
    if catalog is not None or schema is not None:
        header_worksheet = _worksheet_path(parts, "Source to Cleansed - Header")
        header_root = ET.fromstring(parts[header_worksheet])
        _header_value(header_root, shared, "source system name", source_system)
        _header_value(header_root, shared, "cleansed database catalog name", catalog or "")
        _header_value(header_root, shared, "cleansed database schema name", schema or "")
        _header_value(header_root, shared, "cleansed table name", table)
        for label, value in (header_values or {}).items():
            if _normal(label) == "target table description":
                continue
            _header_value(header_root, shared, _normal(label), str(value or ""))
        parts[header_worksheet] = ET.tostring(header_root, encoding="utf-8", xml_declaration=True)
    if header_values and any(_normal(label) == "target table description" for label in header_values):
        description = next(value for label, value in header_values.items()
                           if _normal(label) == "target table description")
        _set_target_description(parts, shared, str(description or ""))
    if header_banner_labels:
        _write_header_banner_labels(parts, shared, header_banner_labels)
    if header_rows:
        _write_header_rows(parts, shared, header_rows)
    if version_entries:
        _write_version_entries(parts, shared, version_entries)
    elif version_entry:
        _write_version_entry(parts, shared, version_entry)
    if query_values:
        _write_query_values(parts, shared, query_values)
    _write_package(output_path, parts, zip_info)


def write_canonical_workbook(template_path: str, output_path: str, relation, rows: list[dict],
                             context: dict | None = None) -> dict:
    """Write one mapping workbook for a declared relation using the selected template family.

    The workbook is written beside its destination and moved into place only once it passes audit,
    so a workbook that fails never appears as an output."""
    layer_kind = layer_workbook_kind(template_path)
    staged = os.path.join(os.path.dirname(os.path.abspath(output_path)),
                          f".{os.path.basename(output_path)}.{os.getpid()}.partial")
    try:
        if layer_kind:
            write_layer_workbook(template_path, staged, relation, rows, context=context)
        else:
            write_campaign_workbook(template_path, staged, relation.table, relation.source_system, rows,
                                    catalog=relation.catalog, schema=relation.schema)
        metadata_reviews = 0
        audit = None
        if is_layer_workbook(staged):
            metadata_reviews = layer_metadata_review_count(staged)
            audit = audit_layer_workbook(staged, template_path)
            if audit["status"] != "passed":
                identity = ".".join(part for part in (relation.catalog, relation.schema, relation.table) if part)
                raise ValueError(f"generated layer workbook for {identity} ({os.path.basename(output_path)}) "
                                 f"failed audit: {audit['issues'][0]}")
        os.replace(staged, output_path)
    finally:
        if os.path.exists(staged):
            os.remove(staged)
    mapping_rows = [row for row in rows if row.get("Source File/Table Name") != "__RELATION_LOGIC__"]
    interface = ({
        "workbook_interface": "layer-v1",
        "template_kind": layer_kind,
        "target_layer": layer_kind.replace("_", " ").title(),
    } if layer_kind else {
        "workbook_interface": "transition-v1",
        "header_sheet": "Source to Cleansed - Header",
        "attributes_sheet": "Source to Cleansed - Attributes",
        "source_layer": "Source",
        "target_layer": "Cleansed",
    })
    return {
        "spec": output_path,
        "relation": {"catalog": relation.catalog, "schema": relation.schema, "table": relation.table},
        "mapping_rows": len(mapping_rows),
        "review_count": sum(bool(row.get("Review Note")) for row in rows),
        "metadata_review_count": metadata_reviews,
        "audit": audit,
        "warnings": list(relation.warnings),
        "provenance": [{"sheet": item.sheet, "row": item.row, "column": item.column}
                       for item in relation.provenance],
        **interface,
    }
