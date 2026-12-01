#!/usr/bin/env python3
"""Run three cold Genie Code CLI skill checks with durable local evidence."""
from __future__ import annotations

import argparse
import json
import os
import posixpath
import re
import shlex
import subprocess
import tempfile
import time
import zipfile
import xml.etree.ElementTree as ET
from pathlib import Path


MINIMUM_VERSION = "0.1.0-beta.2"
_VERSION = re.compile(r"(?<!\d)(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?")
_BEARER = re.compile(r"(?i)(bearer\s+)[^\s\\\"']+")
_TOKEN_VALUE = re.compile(
    r'(?i)(\"(?:access_token|refresh_token|token|authorization)\"\s*:\s*\")[^\"]*(\")')
_OOXML = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
_DOC_REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_PKG_REL = "http://schemas.openxmlformats.org/package/2006/relationships"
_UNRESOLVED_REVIEW = ("proposal", "human_review_required", "deferred")


def redact(text: str) -> str:
    text = _BEARER.sub(r"\1[REDACTED]", text)
    return _TOKEN_VALUE.sub(r"\1[REDACTED]\2", text)


def _version_key(value: str) -> tuple[int, int, int, int, int]:
    match = _VERSION.fullmatch(value.strip().lstrip("v"))
    if not match:
        raise ValueError(f"invalid Genie Code CLI version: {value!r}")
    major, minor, patch = (int(match.group(index)) for index in range(1, 4))
    prerelease = match.group(4)
    if prerelease is None:
        return major, minor, patch, 3, 0
    for rank, label in enumerate(("alpha", "beta", "rc")):
        match = re.fullmatch(rf"{label}\.(\d+)", prerelease)
        if match:
            return major, minor, patch, rank, int(match.group(1))
    return major, minor, patch, -1, 0


def supported_genie_version(version: str) -> bool:
    return _version_key(version) >= _version_key(MINIMUM_VERSION)


def _json_versions(value, path: tuple[str, ...] = ()) -> list[tuple[int, str]]:
    versions: list[tuple[int, str]] = []
    if isinstance(value, dict):
        for key, item in value.items():
            current = (*path, key.casefold())
            if key.casefold() == "version" and isinstance(item, str) and _VERSION.fullmatch(item):
                priority = 0 if any("genie" in part for part in path) else (1 if not path else 2)
                versions.append((priority, item))
            versions.extend(_json_versions(item, current))
    elif isinstance(value, list):
        for item in value:
            versions.extend(_json_versions(item, path))
    return versions


def _common_exec_options(*, cwd: Path | None, writable: list[Path],
                         final_message: Path | None) -> list[str]:
    command = ["--approve-for-me", "--json"]
    if final_message is not None:
        command += ["--output-last-message", str(final_message)]
    if cwd is not None:
        command += ["-C", str(cwd)]
    for path in writable:
        command += ["--add-dir", str(path)]
    return command


def genie_exec_command(*, cwd: Path, writable: list[Path], prompt: str, ephemeral: bool,
                       jsonl: Path, final_message: Path, genie: str = "genie") -> list[str]:
    """Return argv for a safe non-interactive run; the caller owns stdout redirection."""
    del jsonl
    command = [genie, "exec", *_common_exec_options(
        cwd=cwd, writable=writable, final_message=final_message)]
    if ephemeral:
        command.append("--ephemeral")
    return [*command, prompt]


def genie_resume_command(session_id: str, prompt: str, *, genie: str = "genie",
                         jsonl: Path | None = None, final_message: Path | None = None) -> list[str]:
    del jsonl
    if not session_id.strip():
        raise ValueError("session identifier is empty")
    options = ["--approve-for-me", "--json"]
    if final_message is not None:
        options += ["--output-last-message", str(final_message)]
    return [genie, "exec", *options, "resume", session_id, prompt]


def _session_ids(value) -> set[str]:
    found: set[str] = set()
    if isinstance(value, dict):
        for key, item in value.items():
            if key in {"session_id", "sessionId", "thread_id"} and isinstance(item, str) and item.strip():
                found.add(item.strip())
            else:
                found.update(_session_ids(item))
    elif isinstance(value, list):
        for item in value:
            found.update(_session_ids(item))
    return found


def session_id_from_jsonl(path: Path) -> str:
    identifiers: set[str] = set()
    for line_number, line in enumerate(path.read_text().splitlines(), start=1):
        if not line.strip():
            continue
        try:
            identifiers.update(_session_ids(json.loads(line)))
        except json.JSONDecodeError as error:
            raise ValueError(f"invalid JSONL at line {line_number}: {error.msg}") from error
    if not identifiers:
        raise ValueError("JSONL contains no session identifier")
    if len(identifiers) != 1:
        raise ValueError(f"JSONL contains multiple session identifiers: {sorted(identifiers)}")
    return identifiers.pop()


def _recorded_databricks_commands(path: Path) -> list[list[str]]:
    commands = []

    def visit(value):
        if isinstance(value, dict):
            kind = str(value.get("type", "")).casefold()
            name = str(value.get("name", value.get("tool_name", ""))).casefold()
            if kind == "command_execution":
                cmd = value.get("command")
                if isinstance(cmd, str):
                    outer = shlex.split(cmd)
                    shell = Path(outer[0]).name if outer else ""
                    if shell in {"sh", "bash", "zsh"}:
                        cmd = next((outer[index + 1] for index, token in enumerate(outer[:-1])
                                    if token in {"-c", "-lc"}), cmd)
            elif kind == "custom_tool_call" or name.endswith("exec"):
                raw = value.get("input", value.get("arguments", {}))
                cmd = raw.get("cmd") if isinstance(raw, dict) else None
                if cmd is None and isinstance(raw, str):
                    try:
                        parsed = json.loads(raw)
                    except json.JSONDecodeError:
                        match = re.search(r'"cmd"\s*:\s*("(?:\\.|[^"])*")', raw)
                        cmd = json.loads(match.group(1)) if match else None
                    else:
                        cmd = parsed.get("cmd") if isinstance(parsed, dict) else None
            else:
                cmd = None
            if isinstance(cmd, str):
                cmd = cmd.replace("\n", ";")
                lexer = shlex.shlex(cmd, posix=True, punctuation_chars=";&|")
                lexer.whitespace_split = True
                statement = []
                for token in lexer:
                    if token and set(token) <= set(";&|"):
                        if "databricks" in statement:
                            index = statement.index("databricks")
                            prefix = statement[:index]
                            if all("=" in item or item == "env" for item in prefix):
                                commands.append(statement[index:])
                        statement = []
                    else:
                        statement.append(token)
                if "databricks" in statement:
                    index = statement.index("databricks")
                    prefix = statement[:index]
                    if all("=" in item or item == "env" for item in prefix):
                        commands.append(statement[index:])
            for item in value.values():
                visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)

    for line in path.read_text().splitlines():
        if line.strip():
            visit(json.loads(line))
    return commands


def _verify_recorded_profile(path: Path, selected: str, require_command: bool) -> dict:
    commands = [command for command in _recorded_databricks_commands(path)
                if command[1:] not in (["--version"], ["-v"], ["version"])
                and command[1:3] != ["auth", "profiles"]]
    if require_command and not commands:
        raise ValueError("profile proof has no recorded Databricks command")
    for command in commands:
        matches = [token.removeprefix("--profile=") for token in command
                   if token.startswith("--profile=")]
        for index, token in enumerate(command[:-1]):
            if token == "--profile":
                matches.append(command[index + 1])
        if matches != [selected]:
            raise ValueError(f"Databricks command has missing, inferred, or wrong profile: {' '.join(command)}")
    return {"profile": selected, "command_count": len(commands)}


def _doctor(genie: str, workdir: Path) -> dict:
    env = os.environ.copy()
    if env.get("TERM") in {None, "", "dumb"}:
        env["TERM"] = "xterm-256color"
    result = subprocess.run(
        [genie, "doctor", "--json"], text=True, capture_output=True, env=env)
    report = redact("\n".join(part for part in (result.stdout, result.stderr) if part))
    (workdir / "doctor.json").write_text(report)
    low = report.casefold()
    if result.returncode or "newer release is required" in low or "update required" in low:
        if "newer release is required" in low or "update required" in low:
            raise RuntimeError("Genie doctor requires attention; run `genie update`, then repeat doctor")
        try:
            checks = (json.loads(result.stdout).get("checks") or {})
        except json.JSONDecodeError:
            checks = {}
        failures = [f"{name}: {check.get('summary', 'failed')}" for name, check in checks.items()
                    if isinstance(check, dict) and check.get("status") == "fail"]
        detail = "; ".join(failures) or f"see {workdir / 'doctor.json'}"
        raise RuntimeError(f"Genie doctor failed: {detail}")
    try:
        versions = [version for _, version in sorted(_json_versions(json.loads(result.stdout)))]
    except json.JSONDecodeError:
        versions = []
    versions += [match.group(0) for match in _VERSION.finditer(report) if match.group(0) not in versions]
    if not versions:
        raise RuntimeError("Genie doctor did not report a CLI version")
    version = versions[0]
    if not supported_genie_version(version):
        raise RuntimeError(f"Genie Code CLI {version} is older than required {MINIMUM_VERSION}; run `genie update`")
    return {"returncode": result.returncode, "version": version,
            "report": str(workdir / "doctor.json")}


def _prompt_blocks(path: Path) -> list[str]:
    blocks = re.findall(r"```text\n(.*?)\n```", path.read_text(), re.DOTALL)
    if len(blocks) != 3:
        raise ValueError(f"expected three text prompts in {path}, found {len(blocks)}")
    return blocks


def _execute(name: str, command: list[str], evidence_dir: Path) -> dict:
    jsonl = evidence_dir / f"{name}.jsonl"
    final = evidence_dir / f"{name}.final.txt"
    jsonl.unlink(missing_ok=True)
    final.unlink(missing_ok=True)
    started = time.time_ns()
    with tempfile.TemporaryDirectory(prefix=f"genie-{name}-") as directory:
        capture = Path(directory) / "events.jsonl"
        with capture.open("w") as stdout:
            process = subprocess.Popen(command, stdout=stdout, stderr=subprocess.PIPE, text=True)
            _, stderr = process.communicate()
        fresh_jsonl = capture.is_file() and capture.stat().st_size > 0
        if fresh_jsonl:
            jsonl.write_text(redact(capture.read_text()))
    fresh_final = final.is_file() and final.stat().st_mtime_ns >= started and final.stat().st_size > 0
    if final.is_file():
        final.write_text(redact(final.read_text()))
    record = {
        "name": name,
        "command": command,
        "returncode": process.returncode,
        "started_ns": started,
        "jsonl": str(jsonl),
        "final_message": str(final),
        "stderr": redact(stderr or ""),
        "final_text": final.read_text() if final.is_file() else "",
    }
    if process.returncode:
        raise RuntimeError(f"{name} failed ({process.returncode}): {record['stderr']}")
    if not fresh_jsonl or not fresh_final:
        missing = "JSONL and final-message" if not fresh_jsonl and not fresh_final else (
            "JSONL" if not fresh_jsonl else "final-message")
        raise RuntimeError(f"{name} did not write fresh {missing} evidence")
    return record


def _fresh_file(workdir: Path, value: str, started_ns: int) -> Path:
    if not isinstance(value, str) or not value:
        raise ValueError("evidence path must be a non-empty string")
    root = workdir.resolve()
    path = Path(value)
    path = (root / path).resolve() if not path.is_absolute() else path.resolve()
    try:
        path.relative_to(root)
    except ValueError as error:
        raise ValueError(f"evidence path is outside isolated workdir: {path}") from error
    if not path.is_file() or path.stat().st_mtime_ns < started_ns:
        raise ValueError(f"evidence file is missing or stale: {path}")
    return path


def _load_record(record: dict, workdir: Path, filename: str, fields: set[str]) -> dict:
    path = _fresh_file(workdir, filename, record["started_ns"])
    try:
        payload = json.loads(path.read_text())
    except json.JSONDecodeError as error:
        raise ValueError(f"malformed evidence JSON: {path}") from error
    if not isinstance(payload, dict) or set(payload) != fields:
        raise ValueError(f"evidence record has wrong fields: {path}")
    record["evidence"] = str(path)
    record["evidence_record"] = payload
    return payload


def _relations(value, label: str) -> set[tuple[str, str, str]]:
    if not isinstance(value, list) or not value:
        raise ValueError(f"{label} must contain relations")
    relations = set()
    for item in value:
        if not isinstance(item, dict) or set(item) != {"catalog", "schema", "table"}:
            raise ValueError(f"{label} has an invalid relation")
        relation = tuple(item[key] for key in ("catalog", "schema", "table"))
        if not all(isinstance(part, str) for part in relation) or not relation[1] or not relation[2]:
            raise ValueError(f"{label} has an invalid schema or table")
        relations.add(relation)
    return relations


def _canonical_headers(path: Path) -> None:
    sheets = _xlsx_rows(path)
    current_sheets = {"Source to Cleansed - Header", "Source to Cleansed - Attributes"}
    if current_sheets <= set(sheets):
        values = {" ".join(value.split())
                  for row in sheets["Source to Cleansed - Attributes"] for value in row if value}
        required_headers = {"Source PII (TRUE/FALSE/ LIMITED)",
                            "Cleansed PII (TRUE/FALSE/ LIMITED)", "Cleansed Field Name"}
        if required_headers <= values:
            return
        raise ValueError(f"canonical workbook lacks current-format headers: {path}")

    if {"Header", "Attributes"} <= set(sheets):
        header_values = {" ".join(value.split())
                         for row in sheets["Header"] for value in row if value}
        attribute_values = {" ".join(value.split())
                            for row in sheets["Attributes"] for value in row if value}
        has_relation = any(value.endswith("Database Schema Name") for value in header_values)
        has_field = any(value.endswith("Field Name") for value in attribute_values)
        if has_relation and has_field:
            return
        raise ValueError(f"canonical workbook lacks official-layer headers: {path}")

    raise ValueError(f"canonical workbook lacks a supported canonical sheet pair: {path}")


def _cell_column(reference: str) -> int:
    letters = "".join(char for char in reference if char.isalpha())
    column = 0
    for char in letters.upper():
        column = column * 26 + ord(char) - ord("A") + 1
    return column - 1


def _xlsx_rows(path: Path) -> dict[str, list[list[str]]]:
    with zipfile.ZipFile(path) as archive:
        shared = []
        if "xl/sharedStrings.xml" in archive.namelist():
            root = ET.fromstring(archive.read("xl/sharedStrings.xml"))
            shared = ["".join(node.text or "" for node in item.findall(f".//{{{_OOXML}}}t"))
                      for item in root.findall(f"{{{_OOXML}}}si")]
        workbook = ET.fromstring(archive.read("xl/workbook.xml"))
        relationships = ET.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
        targets = {item.get("Id"): item.get("Target") for item in
                   relationships.findall(f"{{{_PKG_REL}}}Relationship")}
        sheets = {}
        for sheet in workbook.findall(f".//{{{_OOXML}}}sheet"):
            target = targets[sheet.get(f"{{{_DOC_REL}}}id")]
            sheet_path = target.lstrip("/") if target.startswith("/") else posixpath.normpath(
                posixpath.join("xl", target))
            root = ET.fromstring(archive.read(sheet_path))
            rows = []
            for row in root.findall(f".//{{{_OOXML}}}sheetData/{{{_OOXML}}}row"):
                values = {}
                for cell in row.findall(f"{{{_OOXML}}}c"):
                    kind = cell.get("t")
                    raw = cell.findtext(f"{{{_OOXML}}}v", default="")
                    if kind == "s" and raw:
                        value = shared[int(raw)]
                    elif kind == "inlineStr":
                        value = "".join(node.text or "" for node in
                                        cell.findall(f".//{{{_OOXML}}}t"))
                    else:
                        value = raw
                    values[_cell_column(cell.get("r", "A1"))] = value
                width = max(values, default=-1) + 1
                rows.append([values.get(index, "") for index in range(width)])
            sheets[sheet.get("name")] = rows
        return sheets


def _workbook_relation(path: Path) -> tuple[str, str, str]:
    sheets = _xlsx_rows(path)
    layouts = (
        ("Source to Cleansed - Header",
         ("Cleansed Database Catalog Name", "Cleansed Database Schema Name",
          "Cleansed Table Name")),
        ("Header",
         ("Gold Database Catalog Name", "Gold Database Schema Name",
          "Gold Fact or Dimension Table Name")),
    )
    for sheet, labels in layouts:
        rows = sheets.get(sheet, [])
        for index, row in enumerate(rows[:-1]):
            normalized = [" ".join(value.split()) for value in row]
            positions = [next((position for position, value in enumerate(normalized)
                               if value == label or value.startswith(label + " ")), None)
                         for label in labels]
            if all(position is not None for position in positions):
                values = rows[index + 1]
                relation = tuple(values[position].strip() if position < len(values) else ""
                                 for position in positions)
                if relation[0] == "TBD_NEEDS_REVIEW":
                    relation = ("", *relation[1:])
                if relation[1] and relation[2]:
                    return relation
    raise ValueError(f"canonical workbook has no complete declared target: {path}")


def _validate_drift_record(record: dict, workdir: Path) -> set[tuple[str, str, str]]:
    payload = _load_record(record, workdir, "drift-evidence.json", {
        "status", "document_manifest", "canonical_specs", "native_review_notebook",
        "declared_relations", "review_counts",
    })
    if payload["status"] not in {"canonical_specs_ready", "review_required"}:
        raise ValueError("drift evidence has an invalid status")
    relations = _relations(payload["declared_relations"], "drift evidence")
    manifest_path = _fresh_file(workdir, payload["document_manifest"], record["started_ns"])
    notebook = _fresh_file(workdir, payload["native_review_notebook"], record["started_ns"])
    if not notebook.read_text().strip():
        raise ValueError("native review notebook is empty")
    specs = [_fresh_file(workdir, path, record["started_ns"])
             for path in payload["canonical_specs"]]
    if len(specs) < 2:
        raise ValueError("drift evidence needs at least two canonical specs")
    manifest = json.loads(manifest_path.read_text())
    outputs = manifest.get("outputs")
    reviews = manifest.get("review_items")
    if not isinstance(outputs, list) or not isinstance(reviews, list):
        raise ValueError("document manifest needs outputs and review_items")
    manifest_relations = _relations([item.get("relation") for item in outputs], "document manifest")
    relation_names = {".".join(part for part in relation if part) for relation in manifest_relations}
    if not all(isinstance(item, dict) and item.get("relation") in relation_names for item in reviews):
        raise ValueError("every review item must name an output relation")
    manifest_specs = set()
    for item in outputs:
        spec = _fresh_file(workdir, item["spec"], record["started_ns"])
        _canonical_headers(spec)
        relation = tuple(item["relation"][key] for key in ("catalog", "schema", "table"))
        if _workbook_relation(spec) != relation:
            raise ValueError("canonical workbook target disagrees with the document manifest")
        manifest_specs.add(spec)
    if manifest_relations != relations or manifest_specs != set(specs):
        raise ValueError("drift evidence disagrees with the document manifest")
    counts = payload["review_counts"]
    if not isinstance(counts, dict) or set(counts) != set(_UNRESOLVED_REVIEW) \
            or not all(type(value) is int and value >= 0 for value in counts.values()):
        raise ValueError("drift review counts are invalid")
    manifest_counts = {status: 0 for status in _UNRESOLVED_REVIEW}
    for output in outputs:
        summary = output.get("review_summary", {})
        for status in _UNRESOLVED_REVIEW:
            value = summary.get(status, 0)
            if type(value) is not int or value < 0:
                raise ValueError("document manifest review counts are invalid")
            manifest_counts[status] += value
    if counts != manifest_counts:
        raise ValueError("drift review counts disagree with the document manifest")
    unresolved = sum(counts.values())
    if payload["status"] == "review_required" and (not unresolved or not reviews):
        raise ValueError("review_required drift evidence needs unresolved review items")
    if payload["status"] == "canonical_specs_ready" and unresolved:
        raise ValueError("canonical_specs_ready drift evidence cannot have unresolved reviews")
    return relations


def _dbt_models(path: Path) -> dict[str, tuple[str, str, str]]:
    nodes = json.loads(path.read_text()).get("nodes", {})
    if not isinstance(nodes, dict):
        raise ValueError("dbt manifest nodes must be an object")
    models = {}
    for unique_id, node in nodes.items():
        if not isinstance(node, dict) or node.get("resource_type") != "model" \
                or node.get("config", {}).get("materialized") == "ephemeral":
            continue
        relation = (node.get("database") or "", node.get("schema") or "",
                    node.get("alias") or node.get("name") or "")
        if not relation[1] or not relation[2]:
            raise ValueError(f"dbt model has incomplete published identity: {unique_id}")
        models[unique_id] = relation
    return models


def _relation_sets_match(expected: set[tuple[str, str, str]], actual) -> bool:
    actual = list(actual)
    actual_by_schema_table = {(schema, table): catalog for catalog, schema, table in actual}
    return len(actual) == len(expected) and len(actual_by_schema_table) == len(expected) and all(
        (schema, table) in actual_by_schema_table
        and (not catalog or actual_by_schema_table[(schema, table)] == catalog)
        for catalog, schema, table in expected)


def _contains_token(text: str, token: str) -> bool:
    return re.search(rf"(?<![A-Za-z0-9_.-]){re.escape(token)}(?![A-Za-z0-9_.-])", text) is not None


def _dbt_sources(path: Path) -> int:
    sources = json.loads(path.read_text()).get("sources", {})
    if not isinstance(sources, dict):
        raise ValueError("dbt manifest sources must be an object")
    return len(sources)


def _dbt_tests(path: Path) -> set[str]:
    nodes = json.loads(path.read_text()).get("nodes", {})
    if not isinstance(nodes, dict):
        raise ValueError("dbt manifest nodes must be an object")
    return {unique_id for unique_id, node in nodes.items()
            if isinstance(node, dict) and node.get("resource_type") == "test"}


def _sql_insert_counts(path: Path) -> tuple[int, int]:
    inserts = rows = 0
    for statement in path.read_text().split(";"):
        if not statement.strip().upper().startswith("INSERT INTO"):
            continue
        if " VALUES " not in statement.upper():
            raise ValueError("sample INSERT has no VALUES clause")
        values = re.split(r"\s+VALUES\s+", statement, maxsplit=1, flags=re.IGNORECASE)[1]
        inserts += 1
        depth = 0
        quoted = False
        index = 0
        while index < len(values):
            char = values[index]
            if char == "'":
                if quoted and index + 1 < len(values) and values[index + 1] == "'":
                    index += 2
                    continue
                quoted = not quoted
            elif not quoted and char == "(":
                if depth == 0:
                    rows += 1
                depth += 1
            elif not quoted and char == ")":
                depth -= 1
                if depth < 0:
                    raise ValueError("sample INSERT has unbalanced parentheses")
            index += 1
        if quoted or depth:
            raise ValueError("sample INSERT is malformed")
    return inserts, rows


def _review_summary(path: Path) -> dict[str, int]:
    try:
        summary = json.loads(path.read_text()).get("review_summary")
    except json.JSONDecodeError as error:
        raise ValueError("reviewed manifest must be JSON") from error
    required = {"accepted", "rejected", "deferred"}
    statuses = {*_UNRESOLVED_REVIEW, *required}
    if not isinstance(summary, dict) or not required <= set(summary) \
            or not set(summary) <= statuses \
            or not all(type(value) is int and value >= 0 for value in summary.values()):
        raise ValueError("reviewed manifest has invalid review_summary")
    return {"proposal": 0, "human_review_required": 0, **summary}


def _validate_contract_record(record: dict, workdir: Path) -> set[tuple[str, str, str]]:
    payload = _load_record(record, workdir, "contract-evidence.json", {
        "status", "contract_manifest", "dbt_manifest", "runner_state", "runner_result",
        "exact_relations",
    })
    if payload["status"] != "dbt_ready":
        raise ValueError("contract evidence status must be dbt_ready")
    relations = _relations(payload["exact_relations"], "contract evidence")
    contract_path = _fresh_file(workdir, payload["contract_manifest"], record["started_ns"])
    dbt_path = _fresh_file(workdir, payload["dbt_manifest"], record["started_ns"])
    state_path = _fresh_file(workdir, payload["runner_state"], record["started_ns"])
    runner_path = _fresh_file(workdir, payload["runner_result"], record["started_ns"])
    try:
        state = json.loads(state_path.read_text())
    except json.JSONDecodeError as error:
        raise ValueError("runner state must be JSON") from error
    if not isinstance(state, dict) or state.get("stage") != "dbt_ready" \
            or state.get("status") != "dbt_ready":
        raise ValueError("runner state must stop at dbt_ready")
    try:
        runner = json.loads(runner_path.read_text())
    except json.JSONDecodeError as error:
        raise ValueError("runner result must be JSON") from error
    if not isinstance(runner, dict) or set(runner) != {
            "stage", "parse_returncode", "contract_manifest", "dbt_manifest", "sample_sql"}:
        raise ValueError("runner result has wrong fields")
    if runner["stage"] != "dbt_ready" or type(runner["parse_returncode"]) is not int \
            or runner["parse_returncode"] != 0:
        raise ValueError("runner result needs dbt_ready and parse_returncode 0")
    if _fresh_file(workdir, state.get("prebuild_result"), record["started_ns"]) != runner_path \
            or _fresh_file(workdir, state.get("contract_manifest"), record["started_ns"]) != contract_path \
            or state.get("dbt", {}).get("parse_returncode") != 0 \
            or _fresh_file(workdir, state.get("dbt", {}).get("manifest"), record["started_ns"]) != dbt_path:
        raise ValueError("runner state paths disagree with contract evidence")
    if _fresh_file(workdir, runner["contract_manifest"], record["started_ns"]) != contract_path \
            or _fresh_file(workdir, runner["dbt_manifest"], record["started_ns"]) != dbt_path:
        raise ValueError("runner result manifest paths disagree with contract evidence")
    sample_sql = _fresh_file(workdir, runner["sample_sql"], record["started_ns"])
    if _fresh_file(workdir, state.get("samples", {}).get("sql"), record["started_ns"]) != sample_sql:
        raise ValueError("runner state sample SQL disagrees with runner result")
    inserts, requested = _sql_insert_counts(sample_sql)
    external_sources = _dbt_sources(dbt_path)
    if inserts != external_sources or (requested == 0) != (external_sources == 0):
        raise ValueError("sample SQL rows disagree with dbt source manifest")
    record["sample_rows_requested"] = requested
    units = json.loads(contract_path.read_text())
    if not isinstance(units, list) or not units:
        raise ValueError("contract manifest must contain units")
    contract_relations = _relations([unit.get("relation") for unit in units], "contract manifest")
    dbt_relations = list(_dbt_models(dbt_path).values())
    if relations != contract_relations or not _relation_sets_match(relations, dbt_relations):
        raise ValueError("contract, dbt, and evidence relation sets disagree")
    return relations


def _validate_handoff_record(record: dict, workdir: Path, *, session_id: str,
                             exact_relations: set[tuple[str, str, str]]) -> None:
    payload = _load_record(record, workdir, "handoff-evidence.json", {
        "status", "session_id", "run_results", "dbt_manifest", "verdict_json",
        "reviewed_manifest", "review_counts", "verdict", "exact_relations",
    })
    jsonl = _fresh_file(workdir, record["jsonl"], record["started_ns"])
    if payload["session_id"] != session_id or session_id_from_jsonl(jsonl) != session_id:
        raise ValueError("handoff did not resume the recorded session")
    if _relations(payload["exact_relations"], "handoff evidence") != exact_relations:
        raise ValueError("handoff relations disagree with the drift run")
    reviewed_path = _fresh_file(workdir, payload["reviewed_manifest"], record["started_ns"])
    reviews = _review_summary(reviewed_path)
    if payload["review_counts"] != reviews:
        raise ValueError("handoff review counts disagree with reviewed manifest")
    unresolved = sum(reviews[status] for status in _UNRESOLVED_REVIEW)
    verdict_path = _fresh_file(workdir, payload["verdict_json"], record["started_ns"])
    try:
        verdict_report = json.loads(verdict_path.read_text())
    except json.JSONDecodeError as error:
        raise ValueError("verdict.json must contain JSON") from error
    required = {"verdict", "sample_rows_requested", "sample_rows_loaded"}
    if not isinstance(verdict_report, dict) or not required <= set(verdict_report):
        raise ValueError("verdict.json lacks required fields")
    requested = verdict_report["sample_rows_requested"]
    loaded = verdict_report["sample_rows_loaded"]
    if type(requested) is not int or type(loaded) is not int or requested < 0 or loaded != requested:
        raise ValueError("verdict.json sample rows are invalid")
    dbt_path = _fresh_file(workdir, payload["dbt_manifest"], record["started_ns"])
    models = _dbt_models(dbt_path)
    if not _relation_sets_match(exact_relations, models.values()):
        target_mapping = verdict_report.get("target_mapping")
        fields = {"declared_catalog", "declared_schema",
                  "verification_catalog", "verification_schema"}
        if verdict_report.get("target_isolation") != "passed" \
                or not isinstance(target_mapping, list):
            raise ValueError("handoff dbt manifest relations disagree")
        namespaces = {}
        for item in target_mapping:
            if not isinstance(item, dict) or set(item) != fields \
                    or not all(isinstance(item[field], str) for field in fields) \
                    or not item["verification_catalog"] or not item["verification_schema"]:
                raise ValueError("handoff target mapping is invalid")
            declared = item["declared_catalog"], item["declared_schema"]
            verification = item["verification_catalog"], item["verification_schema"]
            if declared in namespaces and namespaces[declared] != verification:
                raise ValueError("handoff target mapping is ambiguous")
            namespaces[declared] = verification
        declared_namespaces = {(catalog, schema) for catalog, schema, _ in exact_relations}
        if set(namespaces) != declared_namespaces:
            raise ValueError("handoff target mapping disagrees with declared relations")
        verification_relations = {
            (*namespaces[(catalog, schema)], table)
            for catalog, schema, table in exact_relations
        }
        if not _relation_sets_match(verification_relations, models.values()):
            raise ValueError("handoff dbt manifest relations disagree")
    external_sources = _dbt_sources(dbt_path)
    if (requested == 0) != (external_sources == 0):
        raise ValueError("verdict.json sample rows disagree with dbt sources")
    results_path = _fresh_file(workdir, payload["run_results"], record["started_ns"])
    results = json.loads(results_path.read_text()).get("results", [])
    if not isinstance(results, list):
        raise ValueError("run_results results must be a list")
    for unique_id in models:
        matches = [result for result in results if isinstance(result, dict)
                   and result.get("unique_id") == unique_id]
        if len(matches) != 1 or matches[0].get("status") not in {"success", "pass"}:
            raise ValueError(f"run_results lacks one successful result for {unique_id}")
    by_id = {result.get("unique_id"): result for result in results if isinstance(result, dict)}
    for test_id in _dbt_tests(dbt_path):
        if test_id not in by_id:
            raise ValueError(f"run_results is missing test result {test_id}")
        if by_id[test_id].get("status") not in {"success", "pass"}:
            raise ValueError(f"run_results contains a failed test {test_id}")
    expected_verdict = "review_required" if unresolved else "equivalent"
    if verdict_report["verdict"] != expected_verdict or payload["status"] != expected_verdict \
            or payload["verdict"] != expected_verdict:
        raise ValueError("handoff verdict disagrees with verifier and reviewed manifest")
    record["sample_rows_requested"] = requested
    record["sample_rows_loaded"] = loaded
    record["review_counts"] = reviews
    final_text = record.get("final_text")
    relation_tokens = [".".join(part for part in relation if part) for relation in exact_relations]
    if not isinstance(final_text, str) or not _contains_token(final_text, payload["verdict"]) \
            or any(not _contains_token(final_text, relation) for relation in relation_tokens):
        raise ValueError("final message does not contain the verdict and every exact relation")


def run(options) -> dict:
    workdir = Path(options.workdir).resolve()
    workdir.mkdir(parents=True, exist_ok=True)
    doctor = _doctor(options.genie, workdir)
    prompt_templates = _prompt_blocks(
        Path(__file__).resolve().parent.parent / "examples/genie-cli-prompts.md")
    implementation_repos = [Path(path).resolve() for path in options.implementation_repo]
    invalid = [path for path in implementation_repos if not path.is_dir()]
    if invalid:
        raise ValueError(f"implementation repository is not a directory: {invalid[0]}")
    values = {"input": str(Path(options.input).resolve()), "workdir": str(workdir),
              "databricks_profile": options.databricks_profile,
              "verification_catalog": options.verification_catalog,
              "source_schema": options.source_schema,
              "implementation_repos": "\n".join(str(path) for path in implementation_repos)}
    prompts = [prompt.format(**values) for prompt in prompt_templates[:2]]

    writable = [Path(options.contract_repo).resolve(), Path(options.input).resolve(), workdir]
    drift_jsonl, drift_final = workdir / "drift-only.jsonl", workdir / "drift-only.final.txt"
    drift = _execute("drift-only", genie_exec_command(
        genie=options.genie, cwd=Path(options.drift_repo).resolve(), writable=writable,
        prompt=prompts[0], ephemeral=False, jsonl=drift_jsonl, final_message=drift_final), workdir)
    drift_relations = _validate_drift_record(drift, workdir)

    contract_jsonl, contract_final = workdir / "contract-only.jsonl", workdir / "contract-only.final.txt"
    contract = _execute("contract-only", genie_exec_command(
        genie=options.genie, cwd=Path(options.contract_repo).resolve(),
        writable=[Path(options.drift_repo).resolve(), Path(options.input).resolve(), workdir],
        prompt=prompts[1], ephemeral=True, jsonl=contract_jsonl, final_message=contract_final), workdir)
    _validate_contract_record(contract, workdir)

    session_id = session_id_from_jsonl(drift_jsonl)
    handoff_prompt = prompt_templates[2].format(**values, session_id=session_id)
    handoff = _execute("resumed-handoff", genie_resume_command(
        session_id, handoff_prompt, genie=options.genie,
        jsonl=workdir / "resumed-handoff.jsonl",
        final_message=workdir / "resumed-handoff.final.txt"), workdir)
    handoff["session_id"] = session_id
    _validate_handoff_record(
        handoff, workdir, session_id=session_id, exact_relations=drift_relations)

    proofs = [_verify_recorded_profile(Path(handoff["jsonl"]), options.databricks_profile,
                                       require_command=True)]

    summary = {"doctor": doctor, "databricks_profile": options.databricks_profile,
               "verification_catalog": options.verification_catalog,
               "source_schema": options.source_schema,
               "recorded_databricks_command_count": sum(item["command_count"] for item in proofs),
               "runs": [drift, contract, handoff]}
    summary_path = workdir / "summary.json"
    summary_path.write_text(redact(json.dumps(summary, indent=2) + "\n"))
    return {**summary, "summary": str(summary_path)}


def _arguments(argv: list[str] | None = None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--genie", default="genie")
    parser.add_argument("--drift-repo", type=Path, required=True)
    parser.add_argument("--contract-repo", type=Path, required=True)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    parser.add_argument("--databricks-profile", required=True)
    parser.add_argument("--verification-catalog", required=True)
    parser.add_argument("--source-schema", required=True)
    parser.add_argument("--implementation-repo", action="append", type=Path, required=True)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    print(json.dumps(run(_arguments(argv)), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
