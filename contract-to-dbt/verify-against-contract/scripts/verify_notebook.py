# Databricks notebook source
# MAGIC %md
# MAGIC # contract-to-dbt: verify (dbt build verifier)
# MAGIC Runs `dbt parse` + `dbt build` over an emitted project against a SQL warehouse, then reduces
# MAGIC `run_results.json` to a tri-state honest verdict (equivalent / divergent / environment_blocked
# MAGIC / unverified). Runs as a notebook so it executes with the user's workspace credentials, which
# MAGIC the Genie `executeCode` sandbox does not have. Shared filesystem is /Workspace (no UC Volume).

# COMMAND ----------

# Params. workdir holds the emitted project (under <workdir>/project) and receives verdict.json.
dbutils.widgets.text("workdir", "")
dbutils.widgets.text("http_path", "")  # SQL warehouse HTTP path, e.g. /sql/1.0/warehouses/<id>
dbutils.widgets.text("sample_rows", "5")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("raw_sources", "")  # comma-separated raw_sources.yml workspace file paths

import os
import json
from pathlib import Path
from databricks.sdk import WorkspaceClient

workspace = WorkspaceClient()
host = workspace.config.host
authorization = workspace.config.authenticate().get("Authorization", "")
if not isinstance(host, str) or not host:
    raise RuntimeError("ambient Databricks authentication did not provide a workspace host")
if not authorization.startswith("Bearer "):
    raise RuntimeError("ambient Databricks authentication did not provide a bearer token")
token = authorization.removeprefix("Bearer ")
user_name = workspace.current_user.me().user_name

workdir = dbutils.widgets.get("workdir") or f"/Workspace/Users/{user_name}/kf-verify-run"
project_dir = str(Path(workdir) / "project")
sample_rows = int(dbutils.widgets.get("sample_rows") or "5")
catalog = dbutils.widgets.get("catalog") or os.environ.get("DBT_CATALOG") or "main"
schema = dbutils.widgets.get("schema") or os.environ.get("DBT_SCHEMA") or "tmp_verify"
raw_sources = ([value.strip() for value in dbutils.widgets.get("raw_sources").split(",")
                if value.strip()] or None)
if sample_rows < 0:
    raise ValueError("sample rows must be zero or a positive integer")

os.environ["DBT_HOST"] = host.replace("https://", "")
os.environ["DBT_HTTP_PATH"] = dbutils.widgets.get("http_path")
os.environ["DBT_DATABRICKS_TOKEN"] = token
os.environ["DBT_CATALOG"] = catalog
os.environ["DBT_SCHEMA"] = schema

print("workdir:", workdir)
print("project:", project_dir)
print("sample rows per table:", sample_rows)
print("predicted raw source files:", len(raw_sources or []), "(0 uses bundled defaults)")

# COMMAND ----------

# dbt parse then build, capturing output. --profiles-dir points at the emitted profiles.yml.
import shutil
import subprocess

def _run(cmd):
    r = subprocess.run(cmd, cwd=project_dir, capture_output=True, text=True)
    print(r.stdout[-4000:])
    print(r.stderr[-2000:])
    return r

common = ["--project-dir", project_dir, "--profiles-dir", project_dir]

# Seed source() tables so dbt build can run casts and DQ checks. Predicted raw manifests provide
# typed shapes when supplied; unmatched sources retain the STRING fallback. Reuses the pure SQL generator.
import importlib.util as _il
_sp = next((str(p) for p in [Path(workdir) / "scripts" / "seed_sources.py",
                             Path("seed_sources.py")] if p.exists()), None)
sample_rows_loaded = 0
sample_rows_per_table = sample_rows
sample_rows_requested = 0
deps_returncode = None
parse_returncode = None
build_returncode = None
review_summary = {}
seed_warnings = []
target_mapping = []
target_isolation = "not_run"
project_model_count = 0
sample_plan_path = str(Path(workdir) / "sample-plan.json")

_contract_manifest = Path(project_dir) / "contract-manifest.json"
if _contract_manifest.exists():
    try:
        _contracts = json.loads(_contract_manifest.read_text())
    except (OSError, ValueError) as exc:
        raise RuntimeError(f"could not read contract-manifest.json: {exc}") from exc
    for _contract in _contracts if isinstance(_contracts, list) else []:
        for _review in _contract.get("unresolved_reviews", []) if isinstance(_contract, dict) else []:
            _status = _review.get("status") if isinstance(_review, dict) else None
            if isinstance(_status, str):
                review_summary[_status] = review_summary.get(_status, 0) + 1

def _write_report_and_exit(status, errors):
    report = {"verdict": status, "errors": errors,
              "dbt_available": shutil.which("dbt") is not None,
              "project_dir": project_dir, "sample_rows_per_table": sample_rows_per_table,
              "sample_rows_requested": sample_rows_requested,
              "sample_rows_loaded": sample_rows_loaded,
              "sample_plan": sample_plan_path if Path(sample_plan_path).exists() else None,
              "review_summary": review_summary,
              "seed_warnings": seed_warnings,
              "target_mapping": target_mapping,
              "target_isolation": target_isolation,
              "project_model_count": project_model_count,
              "deps_returncode": deps_returncode,
              "parse_returncode": parse_returncode,
              "build_returncode": build_returncode}
    out = Path(workdir) / "verdict.json"
    out.write_text(json.dumps(report, indent=2))
    print("VERDICT:", status)
    for error in errors:
        print(error)
    print("wrote", out)
    dbutils.notebook.exit(status)
    raise RuntimeError("; ".join(errors))

def _command_error(stage, result):
    output = "\n".join(part.strip() for part in (result.stdout, result.stderr) if part.strip())
    return f"dbt {stage} failed with return code {result.returncode}: {output or 'no output'}"

def _declared_verification_targets():
    if not isinstance(_contracts, list):
        raise RuntimeError("contract-manifest.json must contain a list")
    allowed = set()
    mapping = []
    for contract in _contracts:
        relation = contract.get("relation") if isinstance(contract, dict) else None
        if not isinstance(relation, dict):
            raise RuntimeError("contract manifest entry is missing a relation")
        declared_catalog, declared_schema = relation.get("catalog"), relation.get("schema")
        if not isinstance(declared_catalog, str) or not isinstance(declared_schema, str):
            raise RuntimeError("contract manifest relation is missing catalog or schema")
        verification_schema = f"{schema}__{declared_schema}" if declared_schema else schema
        allowed.add((catalog.casefold(), verification_schema.casefold()))
        mapping.append({"declared_catalog": declared_catalog, "declared_schema": declared_schema,
                        "verification_catalog": catalog, "verification_schema": verification_schema})
    if not allowed:
        raise RuntimeError("contract-manifest.json has no declared relations")
    return allowed, mapping

def _validate_manifest_targets(allowed):
    manifest_path = Path(project_dir) / "target" / "manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text())
    except (OSError, ValueError) as exc:
        raise RuntimeError("dbt parse did not produce a readable manifest.json") from exc
    metadata, nodes = manifest.get("metadata") or {}, manifest.get("nodes") or {}
    project_name = metadata.get("project_name") if isinstance(metadata, dict) else None
    if not isinstance(project_name, str) or not isinstance(nodes, dict):
        raise RuntimeError("dbt parse produced an invalid manifest.json")
    models = [node for node in nodes.values() if isinstance(node, dict)
              and node.get("resource_type") == "model" and node.get("package_name") == project_name]
    if not models:
        raise RuntimeError("dbt parse produced no project models")
    for node in models:
        database, node_schema = node.get("database"), node.get("schema")
        if not isinstance(database, str) or not isinstance(node_schema, str):
            raise RuntimeError("manifest model is missing database or schema")
        if (database.casefold(), node_schema.casefold()) not in allowed:
            raise RuntimeError("manifest model target is not a declared disposable verification target")
    return len(models)

if not _sp:
    _write_report_and_exit("unverified", ["required seed_sources.py was not found"])
else:
    _s = _il.spec_from_file_location("seed_sources", _sp)
    seed_sources = _il.module_from_spec(_s)
    _s.loader.exec_module(seed_sources)
    if not seed_sources._is_disposable_schema(schema):
        _write_report_and_exit("unverified", ["verification schema must satisfy the disposable schema policy"])
    if not _contract_manifest.exists():
        _write_report_and_exit("unverified", ["required contract-manifest.json was not found"])
    try:
        declared_targets, target_mapping = _declared_verification_targets()
    except RuntimeError as exc:
        _write_report_and_exit("unverified", [str(exc)])
    os.environ["C2DBT_VERIFY_CATALOG"] = catalog
    os.environ["C2DBT_VERIFY_SCHEMA_PREFIX"] = schema
    try:
        sample_plan = seed_sources._sample_plan_module().write_sample_plan(
            project_dir, sample_plan_path, sample_rows, raw_sources)
        seed_warnings.extend(sample_plan.get("warnings", []))
        seed_sql = seed_sources.build_sample_sql(
            project_dir, os.environ["DBT_CATALOG"], sample_rows, sample_mode=True,
            plan=sample_plan, warnings=seed_warnings)
    except Exception as exc:
        _write_report_and_exit("environment_blocked", [f"sample SQL generation failed: {exc}"])
    sample_rows_per_table, sample_rows_requested = seed_sources.sample_row_counts(seed_sql, sample_rows)
    for stmt in seed_sql:
        try:
            spark.sql(stmt)
            if stmt.startswith("INSERT INTO"):
                sample_rows_loaded += sample_rows
        except Exception as exc:
            _write_report_and_exit("environment_blocked", [f"sample SQL failed before dbt: {exc}"])
print("sample rows loaded:", sample_rows_loaded)
for warning in seed_warnings:
    print("WARNING:", warning)

# Remove prior evidence before the current commands. A failed run must never reuse an old success.
run_results = Path(project_dir) / "target" / "run_results.json"
run_results.unlink(missing_ok=True)
manifest = Path(project_dir) / "target" / "manifest.json"
manifest.unlink(missing_ok=True)

dbt_available = shutil.which("dbt") is not None
if not dbt_available:
    _write_report_and_exit("unverified", ["dbt executable was not found"])

import importlib.util
_vp = next((str(p) for p in [Path(workdir) / "scripts" / "verdict.py",
                             Path("verdict.py")] if p.exists()), None)
if not _vp:
    _write_report_and_exit("unverified", ["required verdict.py was not found"])
spec = importlib.util.spec_from_file_location("verdict", _vp)
verdict = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verdict)

if (Path(project_dir) / "packages.yml").exists():
    deps_r = _run(["dbt", "deps", *common])
    deps_returncode = deps_r.returncode
    if deps_returncode != 0:
        error = _command_error("deps", deps_r)
        status = ("environment_blocked"
                  if verdict.classify_exec_error(error) == "environment" else "unverified")
        _write_report_and_exit(status, [error])

parse_r = _run(["dbt", "parse", *common])
parse_returncode = parse_r.returncode
if parse_returncode != 0:
    error = _command_error("parse", parse_r)
    status = ("environment_blocked"
              if verdict.classify_exec_error(error) == "environment" else "unverified")
    _write_report_and_exit(status, [error])

try:
    project_model_count = _validate_manifest_targets(declared_targets)
except RuntimeError as exc:
    _write_report_and_exit("unverified", [str(exc)])
target_isolation = "passed"

build_r = _run(["dbt", "build", *common])
build_returncode = build_r.returncode
if build_returncode != 0:
    status, errors = verdict.build_command_verdict(
        str(run_results), returncode=build_returncode,
        stdout=build_r.stdout, stderr=build_r.stderr)
    _write_report_and_exit(status, errors)

models_covered, tests_covered, missing_results = verdict.validate_result_coverage(manifest, run_results)
if missing_results:
    _write_report_and_exit("unverified", [f"missing dbt result: {item}" for item in missing_results])

# COMMAND ----------

status, errors = verdict.verdict_from_run_results(
    str(run_results), dbt_available=True, review_summary=review_summary)
if seed_warnings and status in {"equivalent", "review_required"}:
    status, errors = "unverified", seed_warnings
elif seed_warnings:
    errors = [*errors, *seed_warnings]
_write_report_and_exit(status, errors[:20])
