#!/usr/bin/env python
"""Assemble many authored units into ONE coherent dbt project, deterministically.

Use this for an estate / multi-model run. The agent authors each model's SQL into a node-ID-keyed
manifest and calls this once.

    usage: python assemble_estate.py <contract-manifest.json> <authored-manifest.json> <out_dir> [pattern_pack_dir]
    authored manifest = {"authored_sql": {"node_id": "<path>"},
                        "staging": {"node_id": {"stage_name": "<path>"}}}
    C2DBT_ESTATE is deprecated and ignored for relationship tests. A name list cannot validate target
    columns. Relationships target only models in this manifest.
    C2DBT_MODE=update (default) adds to an existing project; =new rewrites scaffolding.
    Pass the pattern pack dir (or set C2DBT_PATTERN_PACK) to copy its macros into the project.

This is the entry point for every authored-SQL run, including a one-unit manifest.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

_spec = importlib.util.spec_from_file_location("emit", Path(__file__).with_name("emit.py"))
emit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(emit)
_PLANNER = Path(__file__).parents[2] / "author-dbt-model/scripts/plan.py"


def _manifest_path(manifest: Path, value: str) -> Path:
    if not isinstance(value, str) or not value or Path(value).is_absolute():
        raise ValueError(f"manifest artifact path must be relative: {value!r}")
    root = manifest.resolve().parent
    path = (root / value).resolve()
    if not path.is_relative_to(root):
        raise ValueError(f"manifest artifact path escapes its directory: {value}")
    return path


def _artifact(manifest: Path, value, label: str) -> Path:
    if isinstance(value, str):
        return _manifest_path(manifest, value)
    if (not isinstance(value, dict) or not isinstance(value.get("path"), str)
            or not isinstance(value.get("sha256"), str)):
        raise ValueError(f"{label} must be a path or checksummed artifact record")
    path = _manifest_path(manifest, value["path"])
    if hashlib.sha256(path.read_bytes()).hexdigest() != value["sha256"]:
        raise ValueError(f"{label} checksum mismatch: {path}")
    return path


def _verify_planner_authorship(contract_manifest: Path, authored: dict) -> None:
    with tempfile.TemporaryDirectory(prefix="contract-to-dbt-planner-check-") as directory:
        result = subprocess.run(
            [sys.executable, str(_PLANNER), str(contract_manifest), directory],
            text=True, capture_output=True)
        if result.returncode:
            raise ValueError(f"planner verification failed: {result.stderr.strip() or result.stdout.strip()}")
        root = Path(directory)
        expected = json.loads((root / "authored-manifest.json").read_text())
        plan = json.loads((root / "generation-plan.json").read_text())
    if authored.get("fingerprint") != expected.get("fingerprint"):
        raise ValueError("authored manifest planner fingerprint mismatch")
    deterministic = expected.get("authored_sql", {})
    actual = authored.get("authored_sql", {})
    for node_id, record in deterministic.items():
        supplied = actual.get(node_id)
        if (not isinstance(supplied, dict) or supplied.get("mode") != "deterministic"
                or supplied.get("sha256") != record.get("sha256")):
            raise ValueError(f"deterministic SQL checksum mismatch for node '{node_id}'")
    agent_nodes = {item["node_id"] for item in plan.get("models", [])
                   if item.get("mode") == "agent_required"}
    if set(actual) - set(deterministic) != agent_nodes:
        raise ValueError("agent-authored node set does not match planner residue")
    if any(actual[node_id].get("mode") != "agent" for node_id in agent_nodes):
        raise ValueError("planner residue must be marked agent-authored")


def _units(contract_manifest: Path, authored_manifest: Path) -> list[tuple]:
    contracts = json.loads(contract_manifest.read_text())
    authored = json.loads(authored_manifest.read_text())
    if not isinstance(contracts, list) or not isinstance(authored, dict):
        raise ValueError("contract and authored manifests must contain a list and object")
    portable_pack = contract_manifest.with_name("contract-pack.sha256").is_file()
    checksummed_entries = any(isinstance(entry, dict) and (
        "contract_sha256" in entry or "brief_sha256" in entry or "authoring_plan" in entry)
        for entry in contracts)
    if checksummed_entries and not portable_pack:
        raise ValueError("contract pack manifest checksum is missing")
    if portable_pack:
        expected_pack = contract_manifest.with_name("contract-pack.sha256").read_text().strip()
        if expected_pack != hashlib.sha256(contract_manifest.read_bytes()).hexdigest():
            raise ValueError("contract pack manifest checksum mismatch")
    if portable_pack and authored.get("schema_version") != 2:
        raise ValueError("portable contract packs require a planner-authored manifest")
    if authored.get("schema_version") == 2:
        expected_manifest = authored.get("contract_manifest_sha256")
        actual_manifest = hashlib.sha256(contract_manifest.read_bytes()).hexdigest()
        if expected_manifest != actual_manifest:
            raise ValueError("authored manifest does not match the contract manifest")
        _verify_planner_authorship(contract_manifest, authored)
    authored_sql = authored.get("authored_sql")
    staging = authored.get("staging", {})
    if not isinstance(authored_sql, dict) or not isinstance(staging, dict):
        raise ValueError("authored manifest needs authored_sql and optional staging objects")
    nodes: dict[str, dict] = {}
    for entry in contracts:
        if not isinstance(entry, dict) or not isinstance(entry.get("node_id"), str):
            raise ValueError("contract manifest entries need node_id")
        node_id = entry["node_id"]
        if node_id in nodes or not isinstance(entry.get("contract"), str):
            raise ValueError(f"invalid contract manifest entry for node '{node_id}'")
        contract_path = _manifest_path(contract_manifest, entry["contract"])
        expected_checksum = entry.get("contract_sha256")
        if (expected_checksum is not None
                and hashlib.sha256(contract_path.read_bytes()).hexdigest() != expected_checksum):
            raise ValueError(f"contract checksum mismatch for node '{node_id}'")
        contract = yaml.safe_load(contract_path.read_text())
        if emit._node_id(contract) != node_id:
            raise ValueError(f"contract manifest node_id disagrees with contract: '{node_id}'")
        nodes[node_id] = contract
    expected = set(nodes)
    missing = expected - set(authored_sql)
    extra = set(authored_sql) - expected
    if missing:
        raise ValueError(f"missing authored SQL for node IDs: {', '.join(sorted(missing))}")
    if extra:
        raise ValueError(f"unknown authored SQL node IDs: {', '.join(sorted(extra))}")
    extra_staging = set(staging) - expected
    if extra_staging:
        raise ValueError(f"unknown staging node IDs: {', '.join(sorted(extra_staging))}")
    units = []
    for node_id, contract in nodes.items():
        paths = staging.get(node_id, {})
        if not isinstance(paths, dict) or not all(
                isinstance(name, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name)
                for name in paths):
            raise ValueError(f"invalid staging map for node '{node_id}'")
        sql_path = authored_sql[node_id]
        units.append((contract, _artifact(
            authored_manifest, sql_path, f"authored SQL for node '{node_id}'").read_text(),
                      {name: _artifact(authored_manifest, path,
                                       f"staging SQL '{name}' for node '{node_id}'").read_text()
                       for name, path in paths.items()}))
    return units


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("contract_manifest", type=Path)
    parser.add_argument("authored_manifest", type=Path)
    parser.add_argument("out_dir")
    parser.add_argument("pattern_pack_dir", nargs="?")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args(argv[1:])
    units = _units(args.contract_manifest, args.authored_manifest)
    estate = {n for n in os.environ.get("C2DBT_ESTATE", "").split(",") if n}
    mode = os.environ.get("C2DBT_MODE", "update")
    pack = args.pattern_pack_dir or os.environ.get("C2DBT_PATTERN_PACK") or None
    # C2DBT_SOURCE_SCHEMA bakes the confirmed seed schema into sources.yml at emit time.
    source_schema = os.environ.get("C2DBT_SOURCE_SCHEMA") or "contract_verify_tmp"
    report = emit.assemble_estate(units, args.out_dir, estate=estate, mode=mode, pattern_pack=pack,
                                  source_schema=source_schema)
    if args.report:
        args.report.write_text(json.dumps(report, indent=2) + "\n")
    print(f"assembled {len(units)} units into {args.out_dir} (mode={mode}, pack={pack})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
