"""Offline authoring lint: flag the defects a live dbt build would reject, before the build runs.

Three checks, from the live estate validation:
- complex-cast: `cast(x as map/array/struct...)` fails on Databricks (STRING cannot cast to a complex
  type); the column needs `from_json`/parse instead.
- missing/extra-column: the model's output columns must be exactly the contract's (an enforced
  contract fails the build otherwise).
- source-ref: the model must read `source('raw','<model_name>')`; a drifted name won't resolve/seed.

Heuristic (regex over the projection), so it flags for repair - it is not a SQL parser. Pure.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import re
import sys
from pathlib import Path

# A cast to a complex type: `... as map<...>` / `array<...>` / `struct<...>`. Anchored on the type
# token (not `cast(...`), so it catches casts wrapping nested functions like
# `cast(coalesce(x,y) as array<string>)`. from_json is clean: its type is a quoted arg (`,'map<...>'`),
# never after `as`, so it does not match.
_COMPLEX_CAST = re.compile(r"\bas\s+(map|array|struct)\s*<", re.IGNORECASE)
_SOURCE_REF = re.compile(r"source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)")
_REF = re.compile(r"ref\(\s*['\"]([^'\"]+)['\"]\s*\)")
# The type each output column is produced with: `cast(... as <type>) as <alias>` or
# `from_json(..., '<type>') as <alias>`. Anchored on the type keyword before `) as <alias>` so it
# survives nested function calls inside the cast (e.g. cast(date_format(x) as bigint) as Meta_Slot),
# which is exactly where type drift on computed columns hides.
_NULL_COMPLEX = re.compile(
    r"cast\s*\(\s*null\s+as\s+(map\s*<[^>]*>|array\s*<[^>]*>|struct\s*<[^>]*>)\s*\)\s+"
    r"as\s+([A-Za-z_][A-Za-z0-9_]*)", re.IGNORECASE)
_NATURAL_JOIN = re.compile(
    r"\bnatural\s+(?:(?:left|right|full|inner)\s+)?(?:outer\s+)?join\b", re.IGNORECASE)
_NULL_OUTPUT = re.compile(
    r"cast\s*\(\s*null\s+as\s+[^)]+\)\s+as\s+`?([A-Za-z_][A-Za-z0-9_]*)`?",
    re.IGNORECASE,
)
# Type synonyms that dbt/Databricks treat as the same; anything else that differs is a real mismatch.
_TYPE_SYNONYMS = {"integer": "int", "long": "bigint", "bool": "boolean"}

_SQL_VALIDATION_PATH = Path(__file__).resolve().parents[2] / "scripts/sql_validation.py"
_SQL_VALIDATION_SPEC = importlib.util.spec_from_file_location(
    "author_lint_sql_validation", _SQL_VALIDATION_PATH)
sql_validation = importlib.util.module_from_spec(_SQL_VALIDATION_SPEC)
_SQL_VALIDATION_SPEC.loader.exec_module(sql_validation)


def _norm_type(t: str) -> str:
    n = re.sub(r"\s+", "", (t or "")).lower()
    return _TYPE_SYNONYMS.get(n, n)
def _output_columns(sql: str) -> list[str]:
    """Output names from the parsed outer query."""
    return list(sql_validation.inspect_sql(sql, allow_known_macros=True).output_columns)


def _custom_property(contract: dict, name: str):
    return next((cp.get("value") for cp in contract.get("customProperties", [])
                 if cp.get("property") == name), None)


def _dependency_node_id(dependency: str) -> str:
    """The emitted dbt node for a relation dependency is schema__table."""
    parts = dependency.split(".")
    return re.sub(r"\W+", "_", "__".join(parts[-2:])).strip("_")


def _reviewed_placeholder(property_: dict) -> bool:
    custom = property_.get("customProperties", [])
    if any(item.get("property") == "x-needs-derivation" for item in custom):
        return True
    review = next((item.get("value") for item in custom if item.get("property") == "x-review"), {})
    return isinstance(review, dict) and review.get("status") in {"deferred", "human_review_required"}


def _declared_null(property_: dict) -> bool:
    transform = next((item.get("value") for item in property_.get("customProperties", [])
                      if item.get("property") == "x-transform"), "")
    normalized = " ".join(str(transform or "").split()).casefold()
    return normalized == "lit(none)" or normalized.startswith("not included in ")


def lint_model(model_sql: str, contract: dict, model_name: str, *, check_columns: bool = True) -> list[dict]:
    findings: list[dict] = []
    try:
        inventory = sql_validation.inspect_sql(model_sql, allow_known_macros=True)
    except ValueError as error:
        return [{"code": "sql-parse", "detail": str(error)}]

    if _NATURAL_JOIN.search(model_sql):
        findings.append({
            "code": "natural-join",
            "detail": "NATURAL JOIN is not accepted without an exact contract join condition",
        })

    for match in _NULL_OUTPUT.finditer(model_sql):
        name = match.group(1)
        property_ = next((item for item in contract["schema"][0].get("properties", [])
                          if item.get("name") == name), {})
        if not _reviewed_placeholder(property_) and not _declared_null(property_):
            findings.append({
                "code": "null-placeholder", "column": name,
                "detail": f"contract column '{name}' has executable evidence, not a NULL rule",
            })

    properties = contract["schema"][0]["properties"]
    by_name = {property_["name"]: property_ for property_ in properties}
    allowed_null_spans = [match.span() for match in _NULL_COMPLEX.finditer(model_sql)
                          if _reviewed_placeholder(by_name.get(match.group(2), {}))]
    if _COMPLEX_CAST.search(model_sql):
        for m in _COMPLEX_CAST.finditer(model_sql):
            if any(start <= m.start() < end for start, end in allowed_null_spans):
                continue
            findings.append({"code": "complex-cast", "detail":
                             f"cast to {m.group(1)} fails on Databricks; use from_json(col, '<type>')"})

    contract_cols = [property_["name"] for property_ in properties]
    out = set(inventory.output_columns)
    if check_columns:
        for column in contract_cols:
            if column not in out:
                findings.append({"code": "missing-column", "column": column,
                                 "detail": f"contract column '{column}' not in the model output"})
        for column in sorted(out - set(contract_cols)):
            findings.append({"code": "extra-column", "column": column,
                             "detail": f"model outputs '{column}' which is not in the contract"})

    refs = sorted(inventory.sources)
    external_sources = _custom_property(contract, "x-external-sources")
    declared_external = set()
    if isinstance(external_sources, list):
        for item in external_sources:
            if isinstance(item, str):
                declared_external.add(item)
            elif isinstance(item, dict) and isinstance(item.get("source_name"), str):
                declared_external.add(item["source_name"])
    for _src_name, tbl in refs:
        if _src_name != "raw":
            findings.append({"code": "source-namespace", "detail":
                             f"source '{tbl}' uses namespace '{_src_name}', expected 'raw'"})
        if external_sources is not None:
            if tbl not in declared_external:
                findings.append({"code": "undeclared-source", "detail":
                                 f"source '{tbl}' is not declared in x-external-sources"})
        elif tbl != model_name:
            findings.append({"code": "source-ref", "detail":
                             f"reads source '{tbl}' but the model is '{model_name}'"})
    if external_sources is not None:
        missing_external = declared_external - {tbl for _, tbl in refs}
        for tbl in sorted(missing_external):
            findings.append({"code": "missing-source", "detail":
                             f"declared external source '{tbl}' is not used"})

    dependencies = _custom_property(contract, "x-dependencies") or []
    declared_refs = set(inventory.refs)
    expected_refs = set()
    for dependency in dependencies:
        if not isinstance(dependency, str):
            findings.append({"code": "missing-ref", "detail": "dependency is not a relation string"})
            continue
        expected = _dependency_node_id(dependency)
        expected_refs.add(expected)
        if expected not in declared_refs:
            findings.append({"code": "missing-ref", "detail":
                             f"declared dependency '{dependency}' needs ref('{expected}')"})
    for extra in sorted(declared_refs - expected_refs):
        findings.append({"code": "undeclared-ref", "detail":
                         f"ref('{extra}') is not declared in x-dependencies"})
    if dependencies:
        if refs and external_sources is None:
            findings.append({"code": "undeclared-source", "detail":
                             "a model with declared dependencies must read them with ref(), not source()"})

    for relation in sorted(inventory.physical_relations):
        findings.append({"code": "physical-relation", "detail":
                         f"direct physical relation '{relation}' is not allowed"})

    # Type drift: the column's declared cast/from_json type vs the contract physicalType. The
    # enforced contract checks data_type too, so a name-clean model still fails on int-vs-bigint.
    declared = dict(inventory.output_types)
    ctype = {property_["name"]: property_.get("physicalType", "string") for property_ in properties}
    for name, want in ctype.items():
        got = declared.get(name)
        if got is not None and _norm_type(got) != _norm_type(want):
            findings.append({"code": "type-mismatch", "column": name,
                             "detail": f"cast as '{got.strip()}' but contract wants '{want}'"})
        if (_norm_type(want).startswith(("map<", "array<", "struct<"))
                and not _norm_type(declared.get(name, "")).startswith(
                    ("map<", "array<", "struct<"))
                and not any(match.group(2) == name and _reviewed_placeholder(property_)
                            for match in _NULL_COMPLEX.finditer(model_sql)
                            for property_ in [by_name[name]])):
            findings.append({"code": "untyped-complex", "column": name,
                             "detail": f"complex output '{name}' needs from_json or a reviewed placeholder"})
    return findings


def _load_assemble_estate():
    path = Path(__file__).resolve().parents[2] / "emit-dbt-project/scripts/assemble_estate.py"
    spec = importlib.util.spec_from_file_location("author_lint_assemble_estate", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def lint_manifests(contract_manifest: str, authored_manifest: str) -> dict:
    assemble = _load_assemble_estate()
    units = assemble._units(Path(contract_manifest), Path(authored_manifest))
    findings = []
    for contract, sql, staging in units:
        node_id = assemble.emit._node_id(contract)
        model_name = contract["schema"][0]["name"]
        materialization = _custom_property(contract, "x-materialization") or {}
        if materialization.get("mode") == "scd2":
            refs = set(_REF.findall(sql))
            if len(staging) != 1 or refs != set(staging) or "scd2(" not in sql:
                findings.append({"node_id": node_id, "code": "scd2-staging",
                                 "detail": "SCD2 requires one declared staging model referenced by the final model"})
            unit_findings = lint_model("\n".join(staging.values()), contract, model_name,
                                       check_columns=False)
        else:
            unit_findings = lint_model(sql, contract, model_name)
        findings.extend({"node_id": node_id, **finding} for finding in unit_findings)
    return {"models_checked": len(units), "finding_count": len(findings),
            "findings": findings}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("contract_manifest")
    parser.add_argument("authored_manifest")
    parser.add_argument("--out")
    args = parser.parse_args(argv)
    try:
        report = lint_manifests(args.contract_manifest, args.authored_manifest)
    except (OSError, TypeError, ValueError, KeyError, json.JSONDecodeError) as error:
        print(f"manifest error: {error}", file=sys.stderr)
        return 2
    rendered = json.dumps(report, indent=2) + "\n"
    if args.out:
        Path(args.out).write_text(rendered)
    else:
        print(rendered, end="")
    return 1 if report["finding_count"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
