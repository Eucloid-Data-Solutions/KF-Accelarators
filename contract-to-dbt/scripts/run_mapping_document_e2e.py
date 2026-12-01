#!/usr/bin/env python3
"""Run one mapping document, or a directory, through the reviewed dbt workflow."""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path


STAGES = ("canonical_specs_ready", "review_required", "contracts_ready", "dbt_ready", "verified")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _input_fingerprint(path: Path) -> str:
    files = [path] if path.is_file() else sorted(
        item for item in path.iterdir() if item.suffix.lower() in {".ods", ".xlsx"})
    payload = [(item.name, _sha256(item)) for item in files]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode()).hexdigest()


def _fingerprints(paths: dict[str, str]) -> dict[str, str]:
    return {name: _sha256(Path(path)) for name, path in paths.items() if Path(path).is_file()}


def _tree_paths(root: Path, prefix: str, *, exclude: set[str] | None = None) -> dict[str, str]:
    excluded = exclude or set()
    files = [path for path in root.rglob("*") if path.is_file()
             and not set(path.relative_to(root).parts) & excluded]
    return {f"{prefix}_{index}": str(path) for index, path in enumerate(sorted(files), start=1)}


def _validate_latest(state: dict) -> None:
    latest = state["history"][-1]
    actual = _fingerprints(latest["paths"])
    if actual != latest["fingerprints"]:
        raise ValueError(f"{latest['stage']} evidence changed after it was recorded")
    if latest["stage"] == "verified":
        roots = {
            "final_contract": Path(state["workdir"], "contracts"),
            "final_authoring": Path(state["workdir"], "authoring"),
            "final_project": Path(state["project"]),
        }
        for prefix, root in roots.items():
            expected = {name: path for name, path in latest["paths"].items()
                        if name.startswith(prefix + "_")}
            current = _tree_paths(root, prefix, exclude={"target"} if prefix == "final_project" else None)
            if current != expected:
                raise ValueError(f"{latest['stage']} evidence membership changed after it was recorded")


def _write_state(state: dict) -> None:
    Path(state["workdir"], "state.json").write_text(json.dumps(state, indent=2) + "\n")


def _record(state: dict, stage: str, paths: dict[str, str]) -> None:
    if stage not in STAGES:
        raise ValueError(f"unsupported stage: {stage}")
    entry = {"stage": stage, "paths": paths, "fingerprints": _fingerprints(paths)}
    state["stage"] = stage
    state.setdefault("history", []).append(entry)
    _write_state(state)


def _run(command: list[str], *, cwd: Path | None = None, env: dict | None = None) -> subprocess.CompletedProcess:
    result = subprocess.run(command, cwd=cwd, env=env, text=True, capture_output=True)
    if result.returncode:
        detail = result.stderr.strip() or result.stdout.strip() or "no output"
        raise RuntimeError(f"command failed ({result.returncode}): {' '.join(command)}\n{detail}")
    return result


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    script_dir = str(path.parent)
    sys.path.insert(0, script_dir)
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(script_dir)
    return module


def _manifest_outputs(manifest: Path) -> list[dict]:
    payload = json.loads(manifest.read_text())
    outputs = payload.get("outputs")
    if not isinstance(outputs, list):
        raise ValueError(f"manifest has no outputs list: {manifest}")
    resolved = []
    for output in outputs:
        item = dict(output)
        spec = Path(item["spec"])
        if not spec.is_absolute():
            item["spec"] = str((manifest.parent / spec).resolve())
        resolved.append(item)
    return resolved


_LEGACY_AUTHORITY_FLAG = "clean" + "_room"


def _manifest_state(path: Path, payload: dict) -> str:
    if payload.get("code_authoritative") is True or payload.get(_LEGACY_AUTHORITY_FLAG) is True:
        return "code_authoritative"
    if path.name == "reviewed.outputs.json" or payload.get("source_manifest"):
        return "reviewed"
    return "proposed"


def _manifest_review_summary(payload: dict) -> dict[str, int]:
    supplied = payload.get("review_summary")
    if isinstance(supplied, dict):
        return {status: count for status, count in supplied.items() if type(count) is int}
    totals: dict[str, int] = {}
    for output in payload.get("outputs", []):
        summary = output.get("review_summary", {}) if isinstance(output, dict) else {}
        if not summary and isinstance(output, dict) and type(output.get("metadata_review_count")) is int:
            summary = {"human_review_required": output["metadata_review_count"]}
        for status, count in summary.items():
            if type(count) is int:
                totals[status] = totals.get(status, 0) + count
    return totals


def _select_mapping_input(input_path: Path, drift_repo: Path,
                          drift_out: Path) -> tuple[Path, str]:
    if input_path.is_file() and input_path.suffix.casefold() == ".json":
        payload = json.loads(input_path.read_text())
        _manifest_outputs(input_path)
        return input_path.resolve(), _manifest_state(input_path, payload)
    _run([sys.executable, str(drift_repo / "drift_detector.py"), str(input_path),
          "--normalize-only", "--out", str(drift_out)])
    name = "document.outputs.json" if input_path.is_file() else "directory.outputs.json"
    return drift_out / name, "current"


def _apply_decisions(state: dict, drift_repo: Path, decisions_path: Path) -> Path:
    decisions = json.loads(decisions_path.read_text())
    manifest = Path(state["manifest"])
    drift = _load_module("mapping_e2e_drift_detector", drift_repo / "drift_detector.py")
    result = drift.apply_document_decisions(str(manifest), decisions)
    outputs = result["outputs"]
    manifest = Path(result["manifest"])
    state["manifest"] = str(manifest)
    state["canonical_specs"] = [str(Path(output["spec"]).resolve()) for output in outputs]
    state["selected_spec_state"] = "reviewed"
    state["selected_outputs"] = outputs
    state["review_summary"] = result.get("review_summary", {})
    state["manifest_fingerprint"] = _sha256(manifest)
    return manifest


def _reset_generated(path: Path, workdir: Path) -> None:
    resolved, root = path.resolve(), workdir.resolve()
    if resolved.parent != root:
        raise ValueError(f"refusing to replace generated directory outside workdir: {resolved}")
    if resolved.exists():
        shutil.rmtree(resolved)
    resolved.mkdir()


def _review_summary(contract_manifest: Path) -> dict[str, int]:
    totals: dict[str, int] = {}
    for unit in json.loads(contract_manifest.read_text()):
        for status, count in unit.get("review_summary", {}).items():
            if isinstance(count, int):
                totals[status] = totals.get(status, 0) + count
    return totals


def _initial_state(options) -> dict:
    input_path = Path(options.input).resolve()
    workdir = Path(options.workdir).resolve()
    workdir.mkdir(parents=True, exist_ok=True)
    state_path = workdir / "state.json"
    if state_path.exists():
        raise ValueError(f"workdir already contains state.json; use --resume {workdir}")
    drift_dir = workdir / "drift"
    drift_dir.mkdir()
    manifest, selected_spec_state = _select_mapping_input(
        input_path, Path(options.drift_repo).resolve(), drift_dir)
    payload = json.loads(manifest.read_text())
    outputs = _manifest_outputs(manifest)
    state = {
        "workdir": str(workdir),
        "input": str(input_path),
        "input_fingerprint": _input_fingerprint(input_path),
        "manifest": str(manifest),
        "manifest_fingerprint": _sha256(manifest),
        "selected_spec_state": selected_spec_state,
        "selected_outputs": outputs,
        "omitted_failures": payload.get("failures", []),
        "review_summary": _manifest_review_summary(payload),
        "canonical_specs": [str(Path(output["spec"]).resolve()) for output in outputs],
        "decisions": str(Path(options.decisions).resolve()),
        "history": [],
    }
    canonical_paths = {f"canonical_spec_{index}": path
                       for index, path in enumerate(state["canonical_specs"], start=1)}
    _record(state, "canonical_specs_ready", {"manifest": str(manifest), **canonical_paths})
    unresolved = any(state["review_summary"].get(name, 0)
                     for name in ("proposal", "human_review_required", "deferred"))
    if selected_spec_state == "proposed" and unresolved:
        _record(state, "review_required", {"manifest": str(manifest), **canonical_paths})
        state["status"] = "review_required"
    else:
        state["status"] = "canonical_specs_ready"
    _write_state(state)
    return state


def run(options) -> dict:
    """Advance a mapping run to review, or resume it through dbt verification."""
    if options.resume:
        workdir = Path(options.resume).resolve()
        state = json.loads((workdir / "state.json").read_text())
        input_path = Path(state["input"])
        if _input_fingerprint(input_path) != state["input_fingerprint"]:
            raise ValueError("mapping input changed after the run started")
        _validate_latest(state)
    else:
        state = _initial_state(options)
        workdir = Path(state["workdir"])

    if state["stage"] == "verified":
        return state
    if (not options.apply_decisions and not getattr(options, "proceed_as_supplied", False)
            and state["stage"] == "review_required"):
        return state
    if state["stage"] == "review_required":
        if options.apply_decisions:
            decisions_path = Path(options.decisions).resolve()
            if not decisions_path.is_file():
                raise ValueError(f"review decisions do not exist: {decisions_path}")
            manifest = _apply_decisions(state, Path(options.drift_repo).resolve(), decisions_path)
        else:
            decisions_path = None
            manifest = Path(state["manifest"])
    elif state["stage"] == "canonical_specs_ready":
        decisions_path = None
        manifest = Path(state["manifest"])
    else:
        manifest = None
    if manifest is not None:
        contracts_dir = workdir / "contracts"
        _reset_generated(contracts_dir, workdir)
        parser = _load_module("mapping_e2e_contract_parser",
                              Path(options.contract_repo) / "parse-mapping-spec/scripts/parse.py")
        parser.parse_document_manifest(str(manifest), str(contracts_dir))
        contract_manifest = contracts_dir / "contract-manifest.json"
        state["contract_manifest"] = str(contract_manifest)
        evidence = {"manifest": str(manifest), **_tree_paths(contracts_dir, "contract")}
        if decisions_path is not None:
            evidence["decisions"] = str(decisions_path)
        _record(state, "contracts_ready", evidence)
    elif state["stage"] in {"contracts_ready", "dbt_ready"}:
        contract_manifest = Path(state["contract_manifest"])
    else:
        raise ValueError(f"cannot resume unsupported stage: {state['stage']}")

    residue_authored = (Path(options.residue_authored).resolve()
                        if getattr(options, "residue_authored", None) else None)
    authored = None
    if state["stage"] == "contracts_ready":
        authoring_dir = workdir / "authoring"
        if (residue_authored is not None
                and residue_authored.is_relative_to(authoring_dir.resolve())):
            raise ValueError("--residue-authored must be outside the generated authoring directory")
        _reset_generated(authoring_dir, workdir)
        planner = _load_module("mapping_e2e_deterministic_author",
                               Path(options.contract_repo) / "author-dbt-model/scripts/plan.py")
        authoring = planner.plan_manifest(contract_manifest, authoring_dir)
        state["authoring"] = authoring
        if authoring.get("blocked_count"):
            blocked = json.loads(Path(authoring["blocked"]).read_text())
            state["status"] = "insufficient_information"
            state["missing_facts"] = [
                reason for item in blocked["models"] for reason in item["reasons"]]
            _write_state(state)
            return state
        if not authoring["all_supported"]:
            if residue_authored is None:
                state["status"] = "authoring_required"
                _write_state(state)
                return state
            residue_payload = json.loads(residue_authored.read_text())
            agent = residue_payload.get("agent", {})
            if agent.get("status") == "insufficient_information":
                work = json.loads(Path(authoring["agent_work"]).read_text())
                missing = residue_payload.get("missing_facts")
                if agent.get("fingerprint") != work.get("fingerprint"):
                    raise ValueError("residue agent fingerprint does not match agent work")
                if not isinstance(missing, list) or not missing:
                    raise ValueError("insufficient_information needs missing_facts")
                state["status"] = "insufficient_information"
                state["missing_facts"] = missing
                _write_state(state)
                return state
            authored = Path(planner.merge_residue(authoring_dir, residue_authored))
        else:
            if residue_authored is not None:
                raise ValueError("--residue-authored was supplied but no model requires agent authoring")
            authored = Path(authoring["authored_manifest"])
    if state["stage"] == "contracts_ready":
        if not authored.is_file():
            raise ValueError(f"authored manifest does not exist: {authored}")
        lint_report = workdir / "author-lint.json"
        lint_result = subprocess.run([
            sys.executable,
            str(Path(options.contract_repo) / "verify-against-contract/scripts/author_lint.py"),
            str(contract_manifest), str(authored), "--out", str(lint_report),
        ], text=True, capture_output=True)
        if lint_result.returncode:
            detail = lint_result.stderr.strip()
            if not detail and lint_report.is_file():
                detail = lint_report.read_text()
            raise RuntimeError(f"author lint failed ({lint_result.returncode}): {detail}")
        state["author_lint"] = str(lint_report)
        state["authored_manifest"] = str(authored)
        project = Path(getattr(options, "project_dir", None) or workdir / "dbt").resolve()
        forbidden = (workdir / "contracts", workdir / "drift")
        if any(project == path or path in project.parents for path in forbidden):
            raise ValueError(f"project directory cannot be inside generated evidence: {project}")
        project.mkdir(parents=True, exist_ok=True)
        delta_report = workdir / "contract-sql-delta.json"
        env = {**os.environ, "C2DBT_MODE": "update", "C2DBT_SOURCE_SCHEMA": options.source_schema}
        _run([sys.executable, str(Path(options.contract_repo) / "emit-dbt-project/scripts/assemble_estate.py"),
              str(contract_manifest), str(authored), str(project),
              str(Path(options.contract_repo) / "assets/pattern-packs/kingfisher"),
              "--report", str(delta_report)], env=env)
        state["project"] = str(project)
        state["delta_report"] = str(delta_report)
        state["status"] = "dbt_ready"
        _record(state, "dbt_ready", {"contract_manifest": str(contract_manifest),
                                      "authored_manifest": str(authored),
                                      "author_lint": str(lint_report),
                                      "delta_report": str(delta_report),
                                      **_tree_paths(project, "project", exclude={"target"})})
    else:
        project = Path(state["project"])
        authored = Path(state["authored_manifest"])

    sample_plan = workdir / "sample-plan.json"
    sample_command = [
        sys.executable, str(Path(options.contract_repo) / "verify-against-contract/scripts/seed_sources.py"),
        str(project), options.catalog, "--sample-mode", "--sample-rows", str(options.sample_rows),
        "--plan-out", str(sample_plan),
    ]
    for raw_source in getattr(options, "raw_sources", None) or []:
        sample_command.extend(["--raw-sources", str(raw_source)])
    sample = _run(sample_command)
    sample_sql = workdir / "sample.sql"
    sample_sql.write_text(sample.stdout)
    inserts = sample.stdout.count("INSERT INTO")
    state["samples"] = {"sql": str(sample_sql), "plan": str(sample_plan),
                        "plan_sha256": _sha256(sample_plan), "rows_per_table": options.sample_rows,
                        "rows_requested": inserts * options.sample_rows}
    sample_warnings = json.loads(sample_plan.read_text()).get("warnings", [])
    state["samples"]["warnings"] = sample_warnings

    target = project / "target"
    target.mkdir(exist_ok=True)
    for stale in (target / "manifest.json", target / "run_results.json"):
        stale.unlink(missing_ok=True)
    parse_result = subprocess.run([options.dbt, "parse"], cwd=project, text=True, capture_output=True)
    parse_evidence = workdir / "dbt-parse.json"
    parse_evidence.write_text(json.dumps({"returncode": parse_result.returncode,
                                          "stdout": parse_result.stdout,
                                          "stderr": parse_result.stderr}, indent=2) + "\n")
    if parse_result.returncode:
        raise RuntimeError(f"dbt parse failed ({parse_result.returncode}): {parse_result.stderr.strip()}")
    if not (target / "manifest.json").is_file():
        raise RuntimeError("dbt parse did not produce target/manifest.json")
    prebuild_result = workdir / "prebuild-result.json"
    prebuild_result.write_text(json.dumps({
        "stage": "dbt_ready", "parse_returncode": parse_result.returncode,
        "contract_manifest": str(contract_manifest),
        "dbt_manifest": str(target / "manifest.json"), "sample_sql": str(sample_sql),
    }, indent=2) + "\n")
    state["prebuild_result"] = str(prebuild_result)
    state["dbt"] = {"parse_returncode": parse_result.returncode,
                    "parse_evidence": str(parse_evidence),
                    "manifest": str(target / "manifest.json")}
    if getattr(options, "stop_after_parse", False):
        state["status"] = "dbt_ready"
        _write_state(state)
        return state
    _write_state(state)

    (target / "run_results.json").unlink(missing_ok=True)
    build_result = subprocess.run([options.dbt, "build"], cwd=project, text=True, capture_output=True)
    build_evidence = workdir / "dbt-build.json"
    build_evidence.write_text(json.dumps({"returncode": build_result.returncode,
                                          "stdout": build_result.stdout,
                                          "stderr": build_result.stderr}, indent=2) + "\n")
    run_results = target / "run_results.json"
    verdict = _load_module("mapping_e2e_verdict",
                           Path(options.contract_repo) / "verify-against-contract/scripts/verdict.py")
    summary = _review_summary(contract_manifest)
    if build_result.returncode == 0:
        model_count, test_count, missing = verdict.validate_result_coverage(
            str(target / "manifest.json"), str(run_results))
        state["coverage"] = {"model_count": model_count, "test_count": test_count, "missing": missing}
        if missing:
            status, errors = "unverified", [f"missing dbt result: {item}" for item in missing]
        else:
            status, errors = verdict.verdict_from_run_results(
                str(run_results), dbt_available=True, review_summary=summary)
    else:
        status, errors = verdict.build_command_verdict(
            str(run_results), returncode=build_result.returncode,
            stdout=build_result.stdout, stderr=build_result.stderr)
    if sample_warnings and status == "equivalent":
        status = "unverified"
        errors = [*errors, *[f"sample evidence limitation: {item}" for item in sample_warnings]]
    state["status"] = status
    state["errors"] = errors
    state["review_summary"] = summary
    state["dbt"] = {"parse_returncode": parse_result.returncode,
                    "build_returncode": build_result.returncode,
                    "parse_evidence": str(parse_evidence), "build_evidence": str(build_evidence),
                    "manifest": str(target / "manifest.json"), "run_results": str(run_results)}
    _record(state, "verified", {
        "sample_sql": str(sample_sql), "sample_plan": str(sample_plan),
        "parse_evidence": str(parse_evidence), "build_evidence": str(build_evidence),
        "prebuild_result": str(prebuild_result), "dbt_manifest": str(target / "manifest.json"),
        "run_results": str(run_results), "authored_manifest": str(authored),
        **_tree_paths(workdir / "contracts", "final_contract"),
        **_tree_paths(workdir / "authoring", "final_authoring"),
        **_tree_paths(project, "final_project", exclude={"target"}),
    })
    _write_state(state)
    return state


def _arguments(argv: list[str] | None = None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, nargs="?")
    parser.add_argument("--drift-repo", type=Path, required=True)
    parser.add_argument("--contract-repo", type=Path, default=Path(__file__).resolve().parent.parent)
    parser.add_argument("--workdir", type=Path)
    parser.add_argument("--resume", type=Path)
    parser.add_argument("--decisions", type=Path)
    decision_mode = parser.add_mutually_exclusive_group()
    decision_mode.add_argument("--apply-decisions", action="store_true")
    decision_mode.add_argument("--proceed-as-supplied", action="store_true")
    parser.add_argument("--residue-authored", type=Path)
    parser.add_argument("--project-dir", type=Path)
    parser.add_argument("--dbt", default="dbt")
    parser.add_argument("--stop-after-parse", action="store_true")
    parser.add_argument("--sample-rows", type=int, default=5)
    parser.add_argument("--catalog", default="main")
    parser.add_argument("--source-schema", default="contract_verify_tmp")
    parser.add_argument("--raw-sources", action="append", type=Path)
    options = parser.parse_args(argv)
    if options.resume:
        if options.workdir and options.workdir.resolve() != options.resume.resolve():
            parser.error("--workdir must match --resume when both are provided")
        options.workdir = options.resume
    elif options.input is None or options.workdir is None:
        parser.error("input and --workdir are required for a new run")
    if options.decisions is None:
        options.decisions = (options.resume or options.workdir) / "decisions.json"
    return options


def main(argv: list[str] | None = None) -> int:
    sys.stdout.write(json.dumps(run(_arguments(argv)), indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
