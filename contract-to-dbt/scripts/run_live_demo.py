#!/usr/bin/env python3
"""Run a disposable Databricks sample-data demo for an emitted dbt project."""
from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import yaml

_SCRIPTS = Path(__file__).resolve().parents[1] / "verify-against-contract" / "scripts"
sys.path.insert(0, str(_SCRIPTS))
from seed_sources import _is_disposable_schema, build_sample_sql, seed_schemas  # noqa: E402
from sample_plan import write_sample_plan  # noqa: E402
from verdict import build_command_verdict, validate_result_coverage, verdict_from_run_results  # noqa: E402

_DDL_SUCCESS = "Query executed successfully (no results)"


class DemoError(Exception):
    """A command or preflight check prevented the demo from continuing."""


class SafetyError(DemoError):
    """An unsafe live-demo request was rejected before any CLI command."""


class Redactor:
    """Keep an acquired credential out of every human-readable result."""

    def __init__(self):
        self.token = ""

    def add(self, token: str) -> None:
        self.token = token

    def text(self, value: str) -> str:
        clean = value.replace(self.token, "[redacted]") if self.token else value
        return re.sub(r"(?i)(authorization\s*:\s*bearer\s+|bearer\s+)[^\s\"',]+", r"\1[redacted]", clean)

    def value(self, value):
        if isinstance(value, str):
            return self.text(value)
        if isinstance(value, list):
            return [self.value(item) for item in value]
        if isinstance(value, dict):
            return {key: self.value(item) for key, item in value.items()}
        return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, type=Path)
    parser.add_argument("--profile", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--source-schema", required=True)
    parser.add_argument("--model-schema", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--artifacts-dir", type=Path)
    parser.add_argument("--sample-rows", type=int, default=5)
    parser.add_argument("--raw-sources", action="append", type=Path)
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--select")
    selection.add_argument("--all", action="store_true")
    return parser


def _run_json(command: list[str]):
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    if result.returncode:
        raise DemoError(f"{' '.join(command[:3])} failed")
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise DemoError(f"{' '.join(command[:3])} did not return JSON") from exc
    return payload


def _json_object(command: list[str]) -> dict:
    payload = _run_json(command)
    if not isinstance(payload, dict):
        raise DemoError(f"{' '.join(command[:3])} returned an invalid JSON object")
    return payload


def _warehouse_connection(profile: str, warehouse: str) -> tuple[str, str]:
    payload = _json_object([
        "databricks", "warehouses", "get", warehouse, "--profile", profile, "-o", "json",
    ])
    params = payload.get("odbc_params") or {}
    host = params.get("hostname") or payload.get("hostname")
    http_path = params.get("path") or payload.get("http_path")
    if not isinstance(host, str) or not isinstance(http_path, str):
        raise DemoError("warehouse response did not contain host and HTTP path")
    return host.removeprefix("https://"), http_path


def _token(profile: str) -> str:
    command = ["databricks", "auth", "token", "--profile", profile, "-o", "json"]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    if result.returncode:
        raise SafetyError("could not acquire a token: the live demo runner requires U2M OAuth")
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise SafetyError("could not read a token: the live demo runner requires U2M OAuth") from exc
    if not isinstance(payload, dict):
        raise SafetyError("could not read a token: the live demo runner requires U2M OAuth")
    token = payload.get("access_token") or payload.get("token")
    if isinstance(token, dict):
        token = token.get("value") or token.get("access_token") or token.get("token")
    if not isinstance(token, str) or not token:
        raise SafetyError("could not read a token: the live demo runner requires U2M OAuth")
    return token


def _execute_sql(statement: str, profile: str, warehouse: str) -> None:
    command = [
        "databricks", "experimental", "aitools", "tools", "query", "--profile", profile,
        "--warehouse", warehouse, "--output", "json", statement,
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    if result.returncode:
        raise DemoError("sample SQL query failed")
    if result.stdout.strip() == _DDL_SUCCESS:
        return
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise DemoError("sample SQL query did not return a JSON list") from exc
    if not isinstance(payload, list):
        raise DemoError("sample SQL query did not return a JSON list")


def _sample_phases(statements: list[str]) -> tuple[list[str], list[str], list[str]]:
    return (
        [statement for statement in statements if statement.startswith("CREATE SCHEMA")],
        [statement for statement in statements if statement.startswith("CREATE OR REPLACE TABLE")],
        [statement for statement in statements if statement.startswith("INSERT INTO")],
    )


def _validate_schemas(project: Path, source_schema: str, model_schema: str) -> None:
    if source_schema.casefold() == model_schema.casefold():
        raise SafetyError("source and model schemas must be different")
    unsafe = [schema for schema in (source_schema, model_schema) if not _is_disposable_schema(schema)]
    if unsafe:
        raise SafetyError("source and model schemas must satisfy the disposable schema policy")
    project_schemas = seed_schemas(str(project))
    if project_schemas != [source_schema]:
        raise SafetyError("project source schema does not match --source-schema")


def _dbt_env(catalog: str, schema: str, host: str, http_path: str, token: str) -> dict[str, str]:
    environment = os.environ.copy()
    environment.pop("DBT_TARGET_PATH", None)
    environment.update({
        "DBT_CATALOG": catalog,
        "DBT_SCHEMA": schema,
        "DBT_HOST": host,
        "DBT_HTTP_PATH": http_path,
        "DBT_DATABRICKS_TOKEN": token,
        "C2DBT_VERIFY_CATALOG": catalog,
        "C2DBT_VERIFY_SCHEMA_PREFIX": schema,
    })
    return environment


def _dbt(command: list[str], project: Path, environment: dict[str, str]):
    return subprocess.run(command, cwd=project, env=environment, capture_output=True, text=True, check=False)


def _project_config(project: Path) -> dict:
    try:
        data = yaml.safe_load((project / "dbt_project.yml").read_text()) or {}
    except (OSError, yaml.YAMLError) as exc:
        raise DemoError("could not read dbt_project.yml") from exc
    if not isinstance(data, dict):
        raise DemoError("dbt_project.yml must contain an object")
    return data


def _profile_name(config: dict) -> str:
    profile = config.get("profile")
    if not isinstance(profile, str) or not profile:
        raise DemoError("dbt_project.yml must declare a profile name")
    return profile


def _has_target_override(value) -> bool:
    if isinstance(value, dict):
        return any(
            str(key).lstrip("+").casefold() in {"database", "schema"} or _has_target_override(item)
            for key, item in value.items()
        )
    if isinstance(value, list):
        return any(_has_target_override(item) for item in value)
    return False


def _validate_project_overrides(project: Path, config: dict) -> None:
    if _has_target_override(config):
        raise SafetyError("dbt_project.yml overrides database or schema")
    for macro in (project / "macros").rglob("*.sql") if (project / "macros").exists() else ():
        text = macro.read_text()
        match = re.search(r"{%[-\s]*macro\s+(generate_(?:database|schema)_name)\b", text, re.IGNORECASE)
        if match:
            expected = Path(__file__).resolve().parents[1] / "author-dbt-model" / "assets" / "macros"
            expected_path = expected / f"{match.group(1)}.sql"
            if macro.name != expected_path.name or not expected_path.is_file() or text != expected_path.read_text():
                raise SafetyError("generate_database_name or generate_schema_name macro is not an approved verification macro")


def _verification_namespace(catalog: str, prefix: str) -> tuple[str, str]:
    if not catalog or not prefix or not _is_disposable_schema(prefix):
        raise SafetyError("verification schema prefix must satisfy the disposable schema policy")
    return catalog, prefix


def _declared_verification_targets(contract_manifest: Path, catalog: str, prefix: str) -> dict:
    catalog, prefix = _verification_namespace(catalog, prefix)
    try:
        entries = json.loads(contract_manifest.read_text())
    except (OSError, ValueError) as exc:
        raise SafetyError("project contract-manifest.json is unreadable") from exc
    if not isinstance(entries, list):
        raise SafetyError("project contract-manifest.json must contain a list")
    targets = {}
    for entry in entries:
        relation = entry.get("relation") if isinstance(entry, dict) else None
        if not isinstance(relation, dict):
            raise SafetyError("contract manifest entry is missing a relation")
        declared_catalog, declared_schema = relation.get("catalog"), relation.get("schema")
        if not isinstance(declared_catalog, str) or not isinstance(declared_schema, str):
            raise SafetyError("contract manifest relation is missing catalog or schema")
        schema = f"{prefix}__{declared_schema}" if declared_schema else prefix
        if not _is_disposable_schema(schema):
            raise SafetyError("mapped verification schema must satisfy the disposable schema policy")
        target = (catalog.casefold(), schema.casefold())
        targets[target] = {"declared_catalog": declared_catalog, "declared_schema": declared_schema,
                           "verification_catalog": catalog, "verification_schema": schema}
    if not targets:
        raise SafetyError("project contract-manifest.json has no declared relations")
    return targets


def _project_models(manifest: dict) -> list[dict]:
    metadata, nodes = manifest.get("metadata") or {}, manifest.get("nodes") or {}
    project_name = metadata.get("project_name") if isinstance(metadata, dict) else None
    if not isinstance(project_name, str) or not isinstance(nodes, dict):
        raise SafetyError("dbt parse produced an invalid manifest.json")
    models = [node for node in nodes.values() if isinstance(node, dict)
              and node.get("resource_type") == "model" and node.get("package_name") == project_name]
    if not models:
        raise SafetyError("dbt parse produced no project models")
    return models


def _validate_manifest_targets(manifest: dict, allowed: dict) -> int:
    for node in _project_models(manifest):
        database, schema = node.get("database"), node.get("schema")
        if not isinstance(database, str) or not isinstance(schema, str):
            raise SafetyError("manifest model is missing database or schema")
        if (database.casefold(), schema.casefold()) not in allowed:
            raise SafetyError("manifest model target is not a declared disposable verification target")
        if not isinstance(node.get("name"), str) or not node["name"]:
            raise SafetyError("manifest model is missing a name")
    return len(_project_models(manifest))


def _validate_manifest_target(artifacts: Path, allowed: dict, validation: dict) -> list[str]:
    validation.update({"target_isolation": "failed", "project_model_count": 0})
    path = artifacts / "manifest.json"
    try:
        manifest = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise SafetyError("dbt parse did not produce a readable manifest.json") from exc
    if not isinstance(manifest, dict):
        raise SafetyError("dbt parse produced an invalid manifest.json")
    validation["project_model_count"] = _validate_manifest_targets(manifest, allowed)
    validation["declared_to_verification"] = list(allowed.values())
    validation["target_isolation"] = "passed"
    return [node["name"] for node in _project_models(manifest)]


def _review_summary(contract_manifest: Path) -> dict[str, int]:
    try:
        entries = json.loads(contract_manifest.read_text())
    except (OSError, ValueError) as exc:
        raise SafetyError("project contract-manifest.json is unreadable") from exc
    summary: dict[str, int] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        reviews = entry.get("unresolved_reviews", [])
        for review in reviews:
            status = review.get("status") if isinstance(review, dict) else None
            if isinstance(status, str):
                summary[status] = summary.get(status, 0) + 1
        if not reviews:
            for status, count in entry.get("review_summary", {}).items():
                if isinstance(status, str) and type(count) is int:
                    summary[status] = summary.get(status, 0) + count
    return summary


def _resolve_selection(selection: str, model_names: list[str]) -> str:
    matches = [name for name in model_names if name.casefold() == selection.casefold()]
    if len(matches) != 1:
        raise SafetyError(f"--select must match exactly one project model: {selection}")
    return matches[0]


def _write_profiles(directory: Path, profile: str, catalog: str, schema: str,
                    host: str, http_path: str) -> None:
    config = {profile: {"target": "live_demo", "outputs": {"live_demo": {
        "type": "databricks", "catalog": catalog, "schema": schema, "host": host,
        "http_path": http_path, "token": "{{ env_var('DBT_DATABRICKS_TOKEN') }}", "threads": 1,
    }}}}
    (directory / "profiles.yml").write_text(yaml.safe_dump(config, sort_keys=False))


def _objects_created(statements: list[str]) -> dict[str, list[str]]:
    schemas = [statement.removeprefix("CREATE SCHEMA IF NOT EXISTS ")
               for statement in statements if statement.startswith("CREATE SCHEMA")]
    tables = [statement.removeprefix("CREATE OR REPLACE TABLE ").split(" (", 1)[0]
              for statement in statements if statement.startswith("CREATE OR REPLACE TABLE")]
    return {"schemas": schemas, "replaced_source_tables": tables}


def _summary(verdict: str, errors: list[str], project: Path, statements: list[str],
             sample_rows: int, review_summary: dict[str, int]) -> dict:
    table_count = sum(statement.startswith("CREATE OR REPLACE TABLE") for statement in statements)
    loaded_table_count = sum(statement.startswith("INSERT INTO") for statement in statements)
    return {
        "verdict": verdict,
        "errors": errors[:20],
        "project": str(project),
        "sample_rows_per_table": sample_rows,
        "sample_rows_requested": sample_rows * table_count,
        "sample_rows_loaded": sample_rows * loaded_table_count,
        "review_summary": review_summary,
        "created": _objects_created(statements),
        "cleanup": "No schemas or tables were deleted. Remove the listed disposable objects when finished.",
    }


def _redact_run_results(path: Path, redactor: Redactor) -> None:
    if path.exists():
        raw = path.read_text()
        clean = redactor.text(raw)
        if clean != raw:
            path.write_text(clean)


def _new_run_directory(root: Path) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    for _ in range(10):
        name = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        candidate = root / f"{name}-{os.getpid()}-{secrets.token_hex(4)}"
        try:
            candidate.mkdir()
        except FileExistsError:
            continue
        return candidate
    raise DemoError("could not create a unique live demo artefact directory")


def _write_json(path: Path, value, redactor: Redactor) -> None:
    path.write_text(json.dumps(redactor.value(value), separators=(",", ":")))


def _persist_evidence(run_dir: Path, temporary_artifacts: Path, redactor: Redactor,
                      validation: dict, summary: dict) -> None:
    validation_path = run_dir / "manifest-validation.json"
    result_path = run_dir / "result.json"
    _write_json(validation_path, validation, redactor)
    artefacts = {"manifest_validation": str(validation_path), "result": str(result_path)}
    for name in ("run_results.json", "manifest.json", "sample-plan.json"):
        temporary = temporary_artifacts / name
        if temporary.exists():
            destination = run_dir / name
            destination.write_text(redactor.text(temporary.read_text()))
            artefacts[name.removesuffix(".json").replace("-", "_")] = str(destination)
            if name == "run_results.json":
                summary["run_results"] = str(destination)
    summary["artifacts"] = artefacts
    _write_json(result_path, summary, redactor)


def run(options: argparse.Namespace, redactor: Redactor, artifacts: Path, validation: dict,
        executed: list[str]) -> tuple[str, list[str], Path, list[str]]:
    project = options.project.resolve()
    manifest = artifacts / "manifest.json"
    run_results = artifacts / "run_results.json"
    if options.sample_rows < 0:
        raise DemoError("sample rows must be zero or a positive integer")
    _validate_schemas(project, options.source_schema, options.model_schema)
    config = _project_config(project)
    _validate_project_overrides(project, config)
    allowed = _declared_verification_targets(
        project / "contract-manifest.json", options.catalog, options.model_schema)
    validation["review_summary"] = _review_summary(project / "contract-manifest.json")
    manifest.unlink(missing_ok=True)
    run_results.unlink(missing_ok=True)
    host, http_path = _warehouse_connection(options.profile, options.warehouse)
    token = _token(options.profile)
    redactor.add(token)
    try:
        environment = _dbt_env(options.catalog, options.model_schema, host, http_path, token)
        with tempfile.TemporaryDirectory(prefix="contract-to-dbt-live-") as profile_dir:
            _write_profiles(Path(profile_dir), _profile_name(config), options.catalog, options.model_schema,
                            host, http_path)
            common = ["--project-dir", str(project), "--profiles-dir", profile_dir]
            target_args = [*common, "--target-path", str(artifacts)]
            if _dbt(["dbt", "deps", *common], project, environment).returncode:
                return "unverified", ["dbt deps failed"], run_results, executed
            manifest.unlink(missing_ok=True)
            run_results.unlink(missing_ok=True)
            if _dbt(["dbt", "--warn-error", "parse", *target_args], project, environment).returncode:
                return "unverified", ["dbt parse failed"], run_results, executed
            model_names = _validate_manifest_target(artifacts, allowed, validation)
            selection = None if options.all else _resolve_selection(options.select, model_names)
            plan = write_sample_plan(
                project, artifacts / "sample-plan.json", options.sample_rows,
                [str(path) for path in options.raw_sources] if options.raw_sources else None)
            validation["seed_warnings"] = plan.get("warnings", [])
            statements = build_sample_sql(
                str(project), options.catalog, options.sample_rows, sample_mode=True, plan=plan)
            for phase in _sample_phases(statements):
                for statement in phase:
                    _execute_sql(statement, options.profile, options.warehouse)
                    executed.append(statement)
            build = ["dbt", "build", *target_args]
            if selection:
                build.extend(["--select", selection])
            run_results.unlink(missing_ok=True)
            result = _dbt(build, project, environment)
            _redact_run_results(run_results, redactor)
            if result.returncode:
                verdict, errors = build_command_verdict(
                    str(run_results), returncode=result.returncode,
                    stdout=redactor.text(result.stdout), stderr=redactor.text(result.stderr),
                )
                return verdict, redactor.value(errors), run_results, executed
            if options.all:
                models, tests, missing = validate_result_coverage(manifest, run_results)
                validation["coverage"] = {"models": models, "tests": tests, "missing": missing}
                if missing:
                    return "unverified", [f"missing dbt result: {item}" for item in missing], run_results, executed
            verdict, errors = verdict_from_run_results(
                str(run_results), dbt_available=True, review_summary=validation["review_summary"])
            if validation["seed_warnings"] and verdict in {"equivalent", "review_required"}:
                return "unverified", validation["seed_warnings"], run_results, executed
            return verdict, redactor.value(errors), run_results, executed
    finally:
        token = ""


def main(argv: list[str] | None = None) -> int:
    options = _parser().parse_args(argv)
    project = options.project.resolve()
    redactor = Redactor()
    root = (options.artifacts_dir or project / "live-demo-artifacts").resolve()
    run_dir = _new_run_directory(root)
    validation = {"target_isolation": "not_run", "project_model_count": 0,
                  "declared_to_verification": [], "review_summary": {}, "seed_warnings": []}
    executed: list[str] = []
    with tempfile.TemporaryDirectory(prefix="contract-to-dbt-live-artifacts-") as directory:
        artifacts = Path(directory).resolve()
        try:
            verdict, errors, _, statements = run(options, redactor, artifacts, validation, executed)
        except (DemoError, OSError, ValueError) as exc:
            print(redactor.text(str(exc)), file=sys.stderr)
            verdict, errors, statements = "unverified", [redactor.text(str(exc))], executed
            code = 2 if isinstance(exc, SafetyError) else 1
        else:
            code = 0 if verdict == "equivalent" else 1
        summary = _summary(verdict, errors, project, statements, options.sample_rows,
                           validation["review_summary"])
        _persist_evidence(run_dir, artifacts, redactor, validation, summary)
        print(json.dumps(redactor.value(summary), separators=(",", ":")))
        return code


if __name__ == "__main__":
    raise SystemExit(main())
