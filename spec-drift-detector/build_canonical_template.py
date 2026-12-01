"""Sanitise an approved campaign workbook into the packaged blank template."""
from __future__ import annotations

import sys
import xml.etree.ElementTree as ET
import re
import zipfile

import campaign_workbook as cw


CUSTOMER_MARKERS = ("anand", "braze", "b&amp;q", "b&q", "brico", "castorama", "fivetran", "kfplc",
                    "kingfisher", "newday", "nucleus", "screwfix", "selvaraj", "tradepoint")


def _clear_cell(cell: ET.Element, keep_formula: bool = False) -> None:
    if keep_formula and cw._is_formula(cell):
        cached_value = cell.find("main:v", cw._NS)
        if cached_value is not None:
            cell.remove(cached_value)
        return
    cell.attrib.pop("t", None)
    for child in list(cell):
        cell.remove(child)


def _clear_rows(root: ET.Element, shared: list[str], header_text: str, keep_formulas: bool = True) -> None:
    header = next((row for row in cw._rows(root)
                   if header_text in {cw._normal(value) for value in cw._row_values(row, shared).values()}), None)
    if header is None:
        return
    for row in cw._rows(root):
        if cw._row_number(row) > cw._row_number(header):
            for cell in row.findall("main:c", cw._NS):
                _clear_cell(cell, keep_formulas)


def _clear_header(root: ET.Element, shared: list[str]) -> None:
    source_header = next((row for row in cw._rows(root)
                          if "source system name" in {
                              cw._normal(value) for value in cw._row_values(row, shared).values()}), None)
    if source_header is not None:
        for row in cw._rows(root):
            if cw._row_number(row) > cw._row_number(source_header):
                for cell in row.findall("main:c", cw._NS):
                    _clear_cell(cell, keep_formula=True)
    for row in cw._rows(root):
        values = cw._row_values(row, shared)
        label = next((column for column, value in values.items()
                      if cw._normal(value) == "target table description"), None)
        if label is not None:
            for cell in row.findall("main:c", cw._NS):
                if cw._column_number(cell.get("r", "")) > label:
                    _clear_cell(cell, keep_formula=True)


def _clear_attributes(root: ET.Element, shared: list[str]) -> None:
    header, headers = cw._header_cells(root, shared)
    rows = cw._template_rows(root, header, headers, shared)
    styles = {column: cell.get("s") for row in rows for cell in row.findall("main:c", cw._NS)
              if (column := cw._column_number(cell.get("r", ""))) and cell.get("s") is not None}
    for row in rows:
        for column in headers.values():
            cell = cw._find_cell(row, column)
            if cell is None:
                cw._set_cell(row, column, "", styles)
                cell = cw._find_cell(row, column)
            _clear_cell(cell, keep_formula=True)
    if len(rows) > 1:
        keeper, final_row = rows[0], max(cw._row_number(row) for row in rows)
        sheet_data = root.find("main:sheetData", cw._NS)
        for row in rows[1:]:
            sheet_data.remove(row)
        cw._extend_mapping_ranges(root, final_row, cw._row_number(keeper))


def _scrub_customer_text(parts: dict[str, bytes]) -> None:
    for name, content in list(parts.items()):
        if not name.endswith(".xml") or name.startswith("customXml/"):
            continue
        root = ET.fromstring(content)
        metadata = name.startswith("docProps/")
        for element in root.iter():
            if element.text and (metadata or any(marker in element.text.casefold() for marker in CUSTOMER_MARKERS)):
                element.text = ""
            for attribute, value in element.attrib.items():
                if not metadata and any(marker in value.casefold() for marker in CUSTOMER_MARKERS):
                    element.set(attribute, "")
        parts[name] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _remove_customer_hyperlinks(parts: dict[str, bytes]) -> None:
    for name, content in list(parts.items()):
        if not name.startswith("xl/worksheets/_rels/") or not name.endswith(".rels"):
            continue
        root = ET.fromstring(content)
        removed = []
        for relationship in root:
            target = relationship.get("Target", "")
            if not any(marker in target.casefold() for marker in CUSTOMER_MARKERS):
                continue
            relationship_type = relationship.get("Type", "")
            if not relationship_type.endswith("/hyperlink"):
                raise ValueError(f"customer-bearing non-hyperlink relationship in {name}")
            removed.append(relationship.get("Id", ""))
        if not removed:
            continue
        pattern = re.compile(rb"<(?:[A-Za-z_][\w.-]*:)?Relationship\b[^>]*?/>")

        def remove(match: re.Match[bytes]) -> bytes:
            identifier = re.search(rb"\bId=([\"'])(.*?)\1", match.group()).group(2).decode()
            return b"" if identifier in removed else match.group()

        parts[name] = pattern.sub(remove, content)
        worksheet = name.replace("xl/worksheets/_rels/", "xl/worksheets/").removesuffix(".rels")
        root = ET.fromstring(parts[worksheet])
        hyperlinks = root.find("main:hyperlinks", cw._NS)
        if hyperlinks is not None:
            for hyperlink in list(hyperlinks):
                if hyperlink.get(f"{{{cw._DOC_REL}}}id") in removed:
                    hyperlinks.remove(hyperlink)
            if not list(hyperlinks):
                root.remove(hyperlinks)
        parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _clear_unused_shared_strings(parts: dict[str, bytes]) -> None:
    if "xl/sharedStrings.xml" not in parts:
        return
    used = set()
    for name, content in parts.items():
        if not name.startswith("xl/worksheets/") or not name.endswith(".xml"):
            continue
        root = ET.fromstring(content)
        for cell in root.findall(".//main:c[@t='s']", cw._NS):
            value = cell.find("main:v", cw._NS)
            if value is not None and value.text and value.text.isdigit():
                used.add(int(value.text))
    root = ET.fromstring(parts["xl/sharedStrings.xml"])
    for index, item in enumerate(root.findall("main:si", cw._NS)):
        if index not in used:
            for child in list(item):
                item.remove(child)
            ET.SubElement(item, cw._tag("t")).text = ""
    parts["xl/sharedStrings.xml"] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _clear_orphan_list_values(parts: dict[str, bytes], shared: list[str]) -> None:
    try:
        worksheet = cw._worksheet_path(parts, "Lists of values")
    except ValueError:
        return
    root = ET.fromstring(parts[worksheet])
    for row in cw._rows(root):
        for cell in row.findall("main:c", cw._NS):
            if cw._column_number(cell.get("r", "")) > 4:
                _clear_cell(cell)
    parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)


def sanitize_campaign_template(source: str, output: str) -> None:
    """Copy ``source`` and remove mapping-specific values without rebuilding its OOXML package."""
    with zipfile.ZipFile(source) as archive:
        parts = {name: archive.read(name) for name in archive.namelist()}
    shared = cw._shared_strings(parts)

    attributes = cw._worksheet_path(parts, "Source to Cleansed - Attributes")
    attributes_root = ET.fromstring(parts[attributes])
    _clear_attributes(attributes_root, shared)
    parts[attributes] = ET.tostring(attributes_root, encoding="utf-8", xml_declaration=True)

    header = cw._worksheet_path(parts, "Source to Cleansed - Header")
    header_root = ET.fromstring(parts[header])
    _clear_header(header_root, shared)
    parts[header] = ET.tostring(header_root, encoding="utf-8", xml_declaration=True)

    for name, header_text in (("Source to Cleansed OLD", "source field name"),
                              ("Query", "datatype"), ("Version", "version #")):
        try:
            worksheet = cw._worksheet_path(parts, name)
        except ValueError:
            continue
        root = ET.fromstring(parts[worksheet])
        _clear_rows(root, shared, header_text)
        parts[worksheet] = ET.tostring(root, encoding="utf-8", xml_declaration=True)

    _clear_orphan_list_values(parts, shared)
    _clear_unused_shared_strings(parts)
    _remove_customer_hyperlinks(parts)
    _scrub_customer_text(parts)

    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in parts.items():
            archive.writestr(name, content)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: python build_canonical_template.py <approved-current-workbook.xlsx> <blank-template.xlsx>")
    sanitize_campaign_template(sys.argv[1], sys.argv[2])
