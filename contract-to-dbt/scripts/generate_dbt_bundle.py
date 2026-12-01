#!/usr/bin/env python3
"""Generate a portable manifest-driven Databricks bundle for a dbt project."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
import re
import shutil
from pathlib import Path

import yaml


TASK_KEY_MAX_LENGTH = 100
SAFE_MODEL_NAME = re.compile(r"[A-Za-z0-9_]+")
SAFE_BUNDLE_NAME = re.compile(r"[A-Za-z0-9_-]+")
SAFE_TASK_KEY = re.compile(r"[a-z0-9_]+")
TOP_LEVEL_FILES = {"dbt_project.yml", "dependencies.yml", "package-lock.yml", "packages.yml", "selectors.yml"}
DIRECTORY_EXTENSIONS = {
    "analyses": {".sql", ".yaml", ".yml"}, "macros": {".sql"},
    "models": {".sql", ".yaml", ".yml"}, "seeds": {".csv", ".yaml", ".yml"},
    "snapshots": {".sql", ".yaml", ".yml"}, "tests": {".sql"},
}
DBT_YAML_KEYS = {
    "analyses", "data_tests", "exposures", "groups", "metrics", "models", "saved_queries",
    "seeds", "semantic_models", "snapshots", "sources", "unit_tests", "version",
}
SENSITIVE_YAML_NAMES = ("auth", "credential", "key", "password", "profile", "secret", "token")


def _reject_symlinks(project: Path) -> None:
    if project.is_symlink():
        raise ValueError(f"symbolic links are not allowed: {project}")
    for path in project.rglob("*"):
        if path.is_symlink():
            raise ValueError(f"symbolic links are not allowed: {path}")


def _project_config(project: Path) -> tuple[str, list[Path]]:
    config = yaml.safe_load((project / "dbt_project.yml").read_text()) or {}
    project_name = config.get("name")
    if not isinstance(project_name, str) or not project_name:
        raise ValueError("dbt_project.yml must define a project name")
    configured = config.get("model-paths", ["models"])
    if not isinstance(configured, list) or not configured:
        raise ValueError("dbt model-paths must be a non-empty list")
    paths = []
    for value in configured:
        relative = Path(value) if isinstance(value, str) else Path()
        if (not value or relative.is_absolute() or ".." in relative.parts
                or any(part.startswith(".") for part in relative.parts) or relative.parts[0] != "models"):
            raise ValueError(f"unsafe dbt model path: {value!r}")
        path = project / relative
        if not path.is_dir():
            raise ValueError(f"dbt model path not found: {path}")
        paths.append(path)
    return project_name, paths


def _model_sql_files(project: Path, paths: list[Path]) -> list[Path]:
    files = sorted({path for root in paths for path in root.rglob("*.sql")
                    if not any(part.startswith(".") for part in path.relative_to(project).parts)})
    if not files:
        raise ValueError("no dbt model SQL files found under configured model paths")
    duplicates = sorted(name for name, count in Counter(path.stem for path in files).items() if count > 1)
    if duplicates:
        raise ValueError(f"duplicate model SQL stems: {', '.join(duplicates)}")
    return files


def _discover_models(project: Path) -> list[tuple[str, list[str]]]:
    project_name, model_paths = _project_config(project)
    sql_models = {path.stem for path in _model_sql_files(project, model_paths)}
    manifest_path = project / "target" / "manifest.json"
    if not manifest_path.is_file():
        raise ValueError("dbt manifest.json is required for manifest-driven bundle generation")
    data = json.loads(manifest_path.read_text())
    nodes = data.get("nodes")
    if not isinstance(nodes, dict):
        raise ValueError("dbt manifest.json must contain nodes")
    model_nodes = {
        unique_id: node for unique_id, node in nodes.items()
        if isinstance(node, dict) and node.get("resource_type") == "model"
        and node.get("package_name") == project_name
    }
    names = [node.get("name") for node in model_nodes.values()]
    if not all(isinstance(name, str) for name in names):
        raise ValueError("manifest model is missing a name")
    duplicates = sorted(name for name, count in Counter(names).items() if count > 1)
    if duplicates:
        raise ValueError(f"duplicate manifest model names: {', '.join(duplicates)}")
    ephemeral = {unique_id for unique_id, node in model_nodes.items()
                 if isinstance(node.get("config"), dict)
                 and node["config"].get("materialized") == "ephemeral"}
    current = {unique_id: node for unique_id, node in model_nodes.items() if unique_id not in ephemeral}
    manifest_models = {node["name"] for node in current.values()}
    missing, extra = (sorted(sql_models - manifest_models - {model_nodes[item]["name"] for item in ephemeral}),
                      sorted(manifest_models - sql_models))
    if missing or extra:
        raise ValueError("manifest model names do not match model SQL files; "
                         f"missing from manifest: {', '.join(missing) or 'none'}; "
                         f"extra in manifest: {', '.join(extra) or 'none'}")
    unsafe = sorted(name for name in manifest_models if not SAFE_MODEL_NAME.fullmatch(name))
    if unsafe:
        raise ValueError(f"unsafe model names: {', '.join(unsafe)}")

    def dependencies(unique_id: str) -> list[str]:
        values = model_nodes[unique_id].get("depends_on", {}).get("nodes", [])
        if not isinstance(values, list):
            raise ValueError(f"manifest dependencies must be a list for model {model_nodes[unique_id]['name']}")
        missing = [value for value in values
                   if isinstance(value, str) and value.startswith(f"model.{project_name}.")
                   and value not in model_nodes]
        if missing:
            raise ValueError(f"manifest dependency is missing for model {model_nodes[unique_id]['name']}")
        return [value for value in values if value in model_nodes]

    visiting, visited = set(), set()
    def validate_graph(unique_id: str) -> None:
        if unique_id in visiting:
            raise ValueError("manifest dependency graph contains a cycle")
        if unique_id in visited:
            return
        visiting.add(unique_id)
        for dependency in dependencies(unique_id):
            validate_graph(dependency)
        visiting.remove(unique_id)
        visited.add(unique_id)

    for unique_id in model_nodes:
        validate_graph(unique_id)

    def task_dependencies(unique_id: str) -> list[str]:
        found, seen = [], set()
        def walk(dependency: str) -> None:
            if dependency in current:
                if dependency not in seen:
                    seen.add(dependency)
                    found.append(dependency)
                return
            for nested in dependencies(dependency):
                walk(nested)
        for dependency in dependencies(unique_id):
            walk(dependency)
        return found

    taskable_ids = set(current)
    models = []
    for unique_id, node in current.items():
        models.append((node["name"], [current[dependency]["name"]
                                       for dependency in task_dependencies(unique_id)
                                       if dependency in taskable_ids]))
    return sorted(models, key=lambda item: (item[0].casefold(), item[0]))


def _task_key(model: str) -> str:
    digest = hashlib.sha256(model.encode()).hexdigest()[:12]
    key = f"model_{model.lower()[:TASK_KEY_MAX_LENGTH - 19]}_{digest}"
    if len(key) > TASK_KEY_MAX_LENGTH or not SAFE_TASK_KEY.fullmatch(key):
        raise ValueError(f"unsafe task key generated for model: {model}")
    return key


def _resource_name(name: str) -> str:
    if not SAFE_BUNDLE_NAME.fullmatch(name):
        raise ValueError("--name may contain only letters, numbers, underscores, and hyphens")
    return name.replace("-", "_").lower()


def _job(models: list[tuple[str, list[str]]], resource: str, name: str) -> dict:
    keys = {model: _task_key(model) for model, _ in models}
    tasks = [{
        "task_key": keys[model], "description": f"dbt model: {model}",
        "dbt_task": {"source": "WORKSPACE", "project_directory": "../src/dbt_project",
                     "warehouse_id": "${var.warehouse}", "catalog": "${var.catalog}",
                     "schema": "${var.schema}", "commands": [
                         "dbt deps", f"dbt build --indirect-selection empty --select {model}",
                     ]},
        "environment_key": "dbt_env",
        **({"depends_on": [{"task_key": keys[dependency]} for dependency in dependencies]}
           if dependencies else {}),
    } for model, dependencies in models]
    return {"resources": {"jobs": {resource: {
        "name": f"{name} dbt verification", "max_concurrent_runs": 1, "tasks": tasks,
        "environments": [{"environment_key": "dbt_env", "spec": {
            "client": "4", "dependencies": ["dbt-databricks==1.12.3"]}}],
    }}}}


def _validate_dbt_yaml(path: Path) -> None:
    if any(word in path.name.lower() for word in SENSITIVE_YAML_NAMES):
        raise ValueError(f"sensitive YAML filename is not allowed: {path.name}")
    try:
        content = yaml.safe_load(path.read_text())
    except yaml.YAMLError as error:
        raise ValueError(f"invalid dbt YAML in {path}: {error}") from error
    if not isinstance(content, dict):
        raise ValueError(f"dbt YAML must contain a top-level mapping: {path}")
    unknown = sorted(str(key) for key in content if key not in DBT_YAML_KEYS)
    if unknown:
        raise ValueError(f"unknown dbt YAML keys: {', '.join(unknown)} in {path}")


def _project_files(project: Path) -> list[Path]:
    files = [project / name for name in sorted(TOP_LEVEL_FILES) if (project / name).is_file()]
    for directory, extensions in sorted(DIRECTORY_EXTENSIONS.items()):
        root = project / directory
        if not root.is_dir():
            continue
        candidates = [path for path in root.rglob("*") if path.is_file()
                      and path.suffix.lower() in extensions
                      and not any(part.startswith(".") for part in path.relative_to(project).parts)]
        for path in candidates:
            if path.suffix.lower() in {".yaml", ".yml"}:
                _validate_dbt_yaml(path)
        files.extend(candidates)
    return sorted(files)


def _copy_project(project: Path, destination: Path, files: list[Path]) -> None:
    for source in files:
        target = destination / source.relative_to(project)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)


def generate(project: Path, out: Path, catalog: str, schema: str, warehouse: str,
             name: str = "mapping-document-dbt") -> None:
    project = project.absolute()
    _reject_symlinks(project)
    project, out = project.resolve(), out.resolve()
    if not (project / "dbt_project.yml").is_file():
        raise ValueError(f"dbt_project.yml not found under: {project}")
    if out == project or project in out.parents:
        raise ValueError("output directory must be outside the dbt project")
    resource = _resource_name(name)
    models = _discover_models(project)
    job = _job(models, resource, name)
    files = _project_files(project)
    if out.exists() and any(out.iterdir()):
        raise ValueError(f"output directory is not empty: {out}")
    out.mkdir(parents=True, exist_ok=True)
    resources = out / "resources"
    resources.mkdir()
    _copy_project(project, out / "src" / "dbt_project", files)
    (out / "databricks.yml").write_text(yaml.safe_dump({
        "bundle": {"name": name},
        "variables": {key: {"default": value} for key, value in
                      {"catalog": catalog, "schema": schema, "warehouse": warehouse}.items()},
        "include": ["resources/*.yml"],
    }, sort_keys=False))
    (resources / f"{resource}.job.yml").write_text(yaml.safe_dump(job, sort_keys=False))
    (out / "deployment-manifest.json").write_text(json.dumps({
        "model_count": len(models),
        "model_to_task": {task["description"].removeprefix("dbt model: "): task["task_key"]
                          for task in job["resources"]["jobs"][resource]["tasks"]},
    }, indent=2, sort_keys=True) + "\n")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--name", default="mapping-document-dbt")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        generate(args.project, args.out, args.catalog, args.schema, args.warehouse, args.name)
    except (OSError, ValueError, json.JSONDecodeError) as error:
        parser.error(str(error))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
