"""Emit a dbt-native project from an ODCS contract + authored model SQL.

dbt-native by design: model schemas are ENFORCED contracts (dbt fails the build on a schema
mismatch), invariants are dbt tests, and SCD2 history is a dbt snapshot. The Kingfisher pattern
pack's macros are copied in verbatim so the staging model can call kingfisher_key /
generate_scd2_and_meta_fields. Zero repo dependencies: stdlib + pyyaml.
"""
from __future__ import annotations

import importlib.util
import hashlib
import json
import os
import re
import sys
from pathlib import Path

import yaml

_dq_spec = importlib.util.spec_from_file_location("dq_rules", Path(__file__).with_name("dq_rules.py"))
dq_rules = importlib.util.module_from_spec(_dq_spec)
_dq_spec.loader.exec_module(dq_rules)
_source_name_spec = importlib.util.spec_from_file_location(
    "contract_source_names", Path(__file__).parents[2] / "verify-against-contract" / "scripts" / "source_names.py")
_source_name_module = importlib.util.module_from_spec(_source_name_spec)
_source_name_spec.loader.exec_module(_source_name_module)
source_name_for_relation = _source_name_module.source_name_for_relation
_pii_spec = importlib.util.spec_from_file_location(
    "pii_classification", Path(__file__).parents[2] / "scripts" / "pii_classification.py")
pii_classification = importlib.util.module_from_spec(_pii_spec)
_pii_spec.loader.exec_module(pii_classification)
_sql_validation_spec = importlib.util.spec_from_file_location(
    "emit_sql_validation", Path(__file__).parents[2] / "scripts" / "sql_validation.py")
sql_validation = importlib.util.module_from_spec(_sql_validation_spec)
_sql_validation_spec.loader.exec_module(sql_validation)

_DBT_UTILS_VERSION = "1.3.0"  # pinned exactly; never a range

# dbt auto-invokes these to resolve every node's namespace; a portable project must use dbt's own
# defaults, not a pattern pack's deployment-specific overrides.
_NAMESPACE_OVERRIDE_MACROS = ("generate_database_name.sql", "generate_schema_name.sql")

# SCD2 -> bronze, batch -> cleansed. Models are mirrored into models/<layer>/ so a conversion adds
# to an existing project by layer instead of dumping everything flat into models/.
_LAYER_BY_MODE = {"scd2": "bronze", "batch": "cleansed"}

# The generic transform macros (empty_to_null / explode_param / scd2_hash / banner_split) that
# authored models call. They live under author-dbt-model, one level up from this script's pack.
_GENERIC_MACROS = Path(__file__).resolve().parents[2] / "author-dbt-model" / "assets" / "macros"


def _model_name(table: str) -> str:
    """dbt model/file names cannot contain dots (a dotted name breaks `dbt parse`)."""
    return re.sub(r"\W+", "_", table).strip("_")


def _layer(contract: dict) -> str:
    """The medallion layer a model belongs in. Explicit x-layer wins; else inferred from the
    materialization mode. Used as the models/<layer>/ subdirectory."""
    for cp in contract.get("customProperties", []):
        if cp.get("property") == "x-layer" and cp.get("value"):
            return _model_name(str(cp["value"]))
    return _LAYER_BY_MODE.get(_materialization(contract).get("mode"), "staging")


def _materialization(contract: dict) -> dict:
    for cp in contract.get("customProperties", []):
        if cp.get("property") == "x-materialization":
            return cp.get("value", {})
    return {}


def _data_type(physical_type: str) -> str:
    """ODCS physicalType (Spark/Databricks type) -> dbt contract data_type. Lowercased; dbt-databricks
    accepts string/bigint/timestamp/... verbatim."""
    normalized = str(physical_type).strip().casefold()
    if normalized == "tbd_needs_review":
        raise ValueError("unresolved contract data type: TBD_NEEDS_REVIEW")
    if normalized in {"map", "array", "struct"}:
        raise ValueError(f"incomplete complex contract data type: {physical_type}")
    return (physical_type or "string").lower()


def _col_dq(prop: dict) -> str:
    return next((cp["value"] for cp in prop.get("customProperties", [])
                 if cp.get("property") == "x-dq"), "")


def _custom_property(prop: dict, name: str):
    return next((cp.get("value") for cp in prop.get("customProperties", [])
                 if cp.get("property") == name), None)


def _external_sources(contract: dict) -> list[dict[str, str]]:
    """Normalise source entries and retain the original relation spelling."""
    value = _custom_property(contract, "x-external-sources") or []
    if not isinstance(value, list):
        raise ValueError("x-external-sources must be a list")
    entries = []
    for item in value:
        if isinstance(item, str):
            entries.append({"relation": item,
                            "source_name": source_name_for_relation(item)})
        elif (isinstance(item, dict) and isinstance(item.get("relation"), str)
              and isinstance(item.get("source_name"), str)):
            entries.append({"relation": item["relation"], "source_name": item["source_name"]})
        else:
            raise ValueError("x-external-sources entries must contain relation and source_name")
    names = [entry["source_name"] for entry in entries]
    if len({name.casefold() for name in names}) != len(names):
        raise ValueError("x-external-sources contains duplicate source names")
    return entries


def _relation(contract: dict) -> dict:
    """Declared published relation, with legacy-contract defaults."""
    relation = _custom_property(contract, "x-relation")
    if isinstance(relation, dict):
        return {key: str(relation.get(key, "")) for key in ("catalog", "schema", "table")}
    return {"catalog": "", "schema": "", "table": contract["schema"][0]["name"]}


def _node_id(contract: dict) -> str:
    """Stable dbt node ID. dbt can publish it under the exact relation alias."""
    relation = _relation(contract)
    return _model_name("__".join(value for value in (relation["schema"], relation["table"]) if value))


def _relation_identity(contract: dict) -> tuple[str, str, str]:
    relation = _relation(contract)
    return tuple(relation[key].casefold() for key in ("catalog", "schema", "table"))


def _unresolved_reviews(contract: dict) -> list[dict]:
    if _custom_property(contract, "x-inconsistency-summary") is not None:
        return []
    items = _custom_property(contract, "x-review-items") or []
    return [item for item in items if isinstance(item, dict)
            and item.get("status") not in {"accepted", "rejected"}]


def _same_contract(left: dict, right: dict) -> bool:
    """Compare contract content while ignoring ordering in ODCS property arrays."""
    def normalise(value):
        if isinstance(value, dict):
            return {key: normalise(item) for key, item in sorted(value.items())}
        if isinstance(value, list):
            items = [normalise(item) for item in value]
            return sorted(items, key=lambda item: json.dumps(item, sort_keys=True))
        return value

    return normalise(left) == normalise(right)


def _schema_yml(contract: dict, model_name: str,
                estate: set[str] | dict[str, set[str]] | None = None) -> dict:
    table = contract["schema"][0]
    mat = _materialization(contract)
    is_scd2 = mat.get("mode") == "scd2"
    taggable_relation = is_scd2 or mat.get("mode") in {"table", "incremental"}
    contract_columns = {p["name"] for p in table["properties"]}
    primary_keys = [p["name"] for p in table["properties"] if p.get("primaryKey")]
    composite_primary_key = len(primary_keys) > 1
    columns = []
    column_tags = {}
    column_tags_to_unset = {}
    for p in table["properties"]:
        col = {"name": p["name"], "data_type": _data_type(p.get("physicalType", "string"))}
        if p.get("description"):
            col["description"] = p["description"]
        needs_derivation = any(cp.get("property") == "x-needs-derivation"
                               for cp in p.get("customProperties", []))
        tests: list = []
        if p.get("required") and not needs_derivation:
            tests.append("not_null")
        if (p.get("unique") and not needs_derivation
                and not (composite_primary_key and p.get("primaryKey"))):
            tests.append("unique")
        # Deterministic DQ tests from the mapping's DQ column, valid-by-construction. Anything the
        # parser can't map lands in meta.dq_unmapped for the agent to finish (never a broken test).
        dq_tests, unmapped = dq_rules.parse_dq(
            _col_dq(p), p["name"], estate or set(), contract_columns,
            allow_null=not needs_derivation)
        for t in dq_tests:
            if t not in tests:
                tests.append(t)
        meta = {}
        if needs_derivation:
            meta["needs_derivation"] = _custom_property(p, "x-needs-derivation")
        if unmapped:
            meta["dq_unmapped"] = unmapped
        mapping_metadata = _custom_property(p, "x-mapping-metadata")
        if mapping_metadata:
            meta["mapping"] = {key: value for key, value in mapping_metadata.items()
                               if key not in {"sample_data", "source_sample_data"}}
        classification = _custom_property(p, "x-classification")
        if classification:
            if classification.get("state") == "needs_review" and taggable_relation:
                raise ValueError(f"unresolved PII classification: {p['name']}")
            meta["classification"] = classification
            tags = list(classification.get("source_uc_tags") or [])
            tags.extend({key: value} for key, value in
                        (classification.get("governed_tags") or {}).items())
            if tags:
                column_tags[p["name"]] = tags
            if (classification.get("state") in {"non_personal", "indirect"}
                    and str(classification.get("spec_value") or "").strip()):
                column_tags_to_unset[p["name"]] = ["pii_level", "pii_dtype"]
        if meta:
            col["config"] = {"meta": meta}
        if tests:
            col["data_tests"] = tests
        columns.append(col)
    # KF-native SCD2: the model computes its own history (Meta_ValidFrom/To/IsCurrent + the KF hash
    # columns via generate_scd2_and_meta_fields), so history columns STAY in the enforced contract.
    # It materializes as an incremental merge keyed on the CPK. enforced contracts are legal on
    # incremental models (only ephemeral is forbidden). No dbt snapshot.
    relation = _relation(contract)
    config = {
        "contract": {"enforced": True}, "on_schema_change": "fail",
        "alias": relation["table"], "schema": relation["schema"], "database": relation["catalog"],
    }
    if taggable_relation and (column_tags or column_tags_to_unset):
        config["post_hook"] = [
            "{{ apply_databricks_tags({}, " + json.dumps(column_tags, sort_keys=True) + ", "
            + json.dumps(column_tags_to_unset, sort_keys=True) + ") }}"]
    workbook_metadata = _custom_property(contract, "x-workbook-metadata")
    if workbook_metadata:
        config["meta"] = {"mapping_workbook": workbook_metadata}
    if is_scd2:
        config["materialized"] = "incremental"
        config["incremental_strategy"] = "merge"
        # Merge on the SCD row surrogate, not the business key: SCD2 keeps many history rows per
        # business key, so a business-key merge would collapse versions. The KF scd2() macro emits
        # Meta_ScdId; override via x-materialization.scd_id if a mapping names it differently.
        config["unique_key"] = [mat.get("scd_id", "Meta_ScdId")]
    elif mat.get("mode") in {"table", "view"}:
        config["materialized"] = mat["mode"]
    model = {"name": model_name, "config": config, "columns": columns}
    if len(primary_keys) > 1:
        model["data_tests"] = [{
            "dbt_utils.unique_combination_of_columns": {
                "arguments": {"combination_of_columns": primary_keys},
            },
        }]
    return {"version": 2, "models": [model]}


def _one_current_test_sql(contract: dict, model_name: str) -> str:
    # KF-native SCD2 keeps history in the model itself, so "current" is the mapping's current-flag
    # column (Meta_IsCurrent) on the model relation - at most one current row per business key.
    mat = _materialization(contract)
    keys = mat.get("keys") or ["id"]
    key_list = ", ".join(keys)
    current_flag = mat.get("current_flag") or "Meta_IsCurrent"
    return (
        f"-- at most one current record per key in {model_name}\n"
        f"select {key_list}, count(*) as n\n"
        f"from {{{{ ref('{model_name}') }}}}\n"
        f"where {current_flag}\n"
        f"group by {key_list}\n"
        f"having count(*) > 1\n"
    )


def _load_yaml(path: Path, default: dict) -> dict:
    if path.exists():
        return yaml.safe_load(path.read_text()) or default
    return default


def _write_if(path: Path, mode: str, text: str) -> None:
    """Write scaffolding. update mode writes only when the file is absent (never clobbers the
    customer's config); new mode always rewrites."""
    if mode == "new" or not path.exists():
        path.write_text(text)


def _resolve_model_path(models_root: Path, layer: str, base: str) -> tuple[str, Path]:
    """Pick a deterministic model path without inventing a suffixed public identity."""
    layer_dir = models_root / layer
    in_layer = layer_dir / f"{base}.sql"
    if in_layer.exists():
        return base, in_layer
    existing = list(models_root.rglob(f"{base}.sql"))
    if existing:
        raise ValueError(f"model node '{base}' already exists at {existing[0]}")
    return base, in_layer


def _find_source_file(models_root: Path, source_name: str) -> Path | None:
    """Any YAML under models/ that already declares this source. dbt errors on a source defined
    twice, so a conversion merges its table into the existing file rather than adding a rival one."""
    for yml in sorted(models_root.rglob("*.yml")):
        try:
            data = yaml.safe_load(yml.read_text()) or {}
        except yaml.YAMLError:
            continue
        if any(s.get("name") == source_name for s in (data.get("sources") or [])):
            return yml
    return None


_SOURCE_REF = re.compile(r"source\(\s*['\"]raw['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)")
_SOURCE_CALL = re.compile(r"\bsource\s*\(", re.IGNORECASE)
_ANY_SOURCE_REF = re.compile(
    r"source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)")
_REF = re.compile(r"ref\(\s*['\"]([^'\"]+)['\"]\s*\)")


def _executable_sql(sql: str) -> str:
    """Remove SQL and Jinja comments without treating comment markers in literals as comments."""
    output: list[str] = []
    i = 0
    quote = ""
    while i < len(sql):
        char = sql[i]
        if quote:
            output.append(char)
            if char == quote:
                if i + 1 < len(sql) and sql[i + 1] == quote:
                    output.append(sql[i + 1])
                    i += 1
                else:
                    quote = ""
            i += 1
            continue
        if char in "'\"`":
            quote = char
            output.append(char)
            i += 1
            continue
        if sql.startswith("--", i):
            end = sql.find("\n", i)
            if end < 0:
                break
            output.append("\n")
            i = end + 1
            continue
        if sql.startswith("/*", i) or sql.startswith("{#", i):
            close = "*/" if sql.startswith("/*", i) else "#}"
            end = sql.find(close, i + 2)
            commented = sql[i:] if end < 0 else sql[i:end + 2]
            output.extend("\n" for char in commented if char == "\n")
            i = len(sql) if end < 0 else end + 2
            continue
        output.append(char)
        i += 1
    return "".join(output)


def _source_tables(sqls: list[str]) -> list[str]:
    """Distinct raw source table names the SQL reads, order preserved."""
    seen: list[str] = []
    for sql in sqls:
        for namespace, name in sorted(sql_validation.inspect_sql(
                sql or "", allow_known_macros=True).sources):
            if namespace != "raw":
                continue
            if name not in seen:
                seen.append(name)
    return seen


def _copy_macros(src: Path, dst: Path, mode: str, *, skip_namespace: bool = True) -> None:
    """Copy the pattern pack's macros, skipping the dbt namespace overrides. In update mode a macro
    the target project already has is left untouched (its version wins); new mode overwrites."""
    for f in src.rglob("*.sql"):
        if skip_namespace and f.name in _NAMESPACE_OVERRIDE_MACROS:
            continue
        target = dst / f.relative_to(src)
        if mode == "update" and target.exists():
            if not (f.name == "apply_databricks_tags.sql"
                    and "Skipping tag application" in target.read_text()):
                continue
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(f.read_text())


def emit_project(contract: dict, models: dict[str, str], out_dir: str,
                 pattern_pack: str | None = None, project_name: str = "kf_contract",
                 source_schema: str = "contract_verify_tmp", estate: set[str] | None = None,
                 mode: str = "update", staging: dict[str, str] | None = None) -> None:
    """Assemble (or add to) a dbt project. mode='update' (default) adds to whatever is already in
    out_dir and never overwrites the customer's project config; mode='new' rewrites scaffolding.

    staging: extra {name: sql} models written beside the main model with NO enforced contract - the
    KF SCD2 pattern needs an ephemeral eph_<name> staging model feeding the scd2() final model. Their
    source('raw', ...) refs are picked up into sources.yml (the final model only ref()s the staging)."""
    out = Path(out_dir)
    models_root = out / "models"
    models_root.mkdir(parents=True, exist_ok=True)

    table = contract["schema"][0]
    mat = _materialization(contract)
    model_name, model_path = _resolve_model_path(models_root, _layer(contract), _node_id(contract))
    # An existing project keeps its own profile name; a fresh one uses project_name.
    profile_name = _load_yaml(out / "dbt_project.yml", {}).get("profile", project_name)

    # dbt_project.yml / profiles.yml - scaffolding. In update mode, only written if absent so an
    # existing project's config, vars, and target are never clobbered.
    _write_if(out / "dbt_project.yml", mode, yaml.safe_dump({
        "name": project_name, "version": "1.0", "config-version": 2, "profile": project_name,
        "model-paths": ["models"], "snapshot-paths": ["snapshots"], "macro-paths": ["macros"],
        "test-paths": ["tests"], "seed-paths": ["seeds"],
    }, sort_keys=False))

    # profiles.yml - token ALWAYS via env_var, never a literal. Keyed by the project's real profile.
    _write_if(out / "profiles.yml", mode, yaml.safe_dump({
        profile_name: {"target": "dev", "outputs": {"dev": {
            "type": "databricks",
            "catalog": "{{ env_var('DBT_CATALOG', 'main') }}",
            "schema": "{{ env_var('DBT_SCHEMA', 'default') }}",
            "host": "{{ env_var('DBT_HOST') }}",
            "http_path": "{{ env_var('DBT_HTTP_PATH') }}",
            "token": "{{ env_var('DBT_DATABRICKS_TOKEN') }}",
            "threads": 1,
        }}}
    }, sort_keys=False, default_flow_style=False))

    # packages.yml - MERGE: keep the project's existing packages, ensure dbt_utils is pinned exactly.
    base_pkgs = {"packages": []} if mode == "new" else _load_yaml(out / "packages.yml", {"packages": []})
    pkgs = base_pkgs.setdefault("packages", [])
    if not any("dbt_utils" in str(p.get("package", "")) or "dbt-utils" in str(p.get("package", ""))
               for p in pkgs):
        pkgs.append({"package": "dbt-labs/dbt_utils", "version": _DBT_UTILS_VERSION})
    (out / "packages.yml").write_text(yaml.safe_dump(base_pkgs, sort_keys=False))

    # Model SQL is authored input. Fabricating a source-backed stub conceals incomplete work and
    # creates a raw relation that was never declared by the mapping document.
    model_sql = models.get(model_name) or models.get(_model_name(table["name"]))
    if not model_sql:
        raise ValueError(f"authored SQL is required for model '{model_name}'")
    model_path.parent.mkdir(parents=True, exist_ok=True)
    model_path.write_text(model_sql)

    # staging models (ephemeral eph_<name> etc.) - plain files, no enforced contract, no schema entry.
    for sname, ssql in (staging or {}).items():
        (model_path.parent / f"{sname}.sql").write_text(ssql)

    # schema.yml co-located with the model - MERGE (append this model), so a conversion adds to the
    # layer's schema file without touching the customer's other schema files.
    schema_path = model_path.parent / "schema.yml"
    schema = _load_yaml(schema_path, {"version": 2, "models": []})
    schema["models"] = [m for m in schema.get("models", []) if m["name"] != model_name]
    schema["models"].append(_schema_yml(contract, model_name, estate)["models"][0])
    schema_path.write_text(yaml.safe_dump(schema, sort_keys=False))

    # KF-native SCD2: history lives in the incremental model itself (no dbt snapshot). Emit the
    # singular one-current-per-key test against the model's current-flag column.
    if mat.get("mode") == "scd2":
        (out / "tests").mkdir(exist_ok=True)
        (out / "tests" / f"{model_name}_one_current.sql").write_text(
            _one_current_test_sql(contract, model_name))

    # sources.yml - MERGE the source() tables the model reads into any existing 'raw' source (dbt
    # errors on a source defined twice), else a new file beside the model. Points at a DEDICATED seed
    # schema, never a shared 'raw': the verify step seeds empty tables there. Production repoints.
    # Scan the model AND its staging models for source('raw','X'); the KF final model only ref()s the
    # staging, so the real source lives in eph_. No ref means no raw source declaration.
    src_tables = _source_tables([model_sql, *(staging or {}).values()])
    if src_tables:
        src_file = _find_source_file(models_root, "raw") or (model_path.parent / "sources.yml")
        sources = _load_yaml(src_file, {"version": 2, "sources": []})
        raw = next((s for s in sources.setdefault("sources", []) if s.get("name") == "raw"), None)
        if raw is None:
            raw = {"name": "raw", "schema": source_schema, "tables": []}
            sources["sources"].append(raw)
        tables = raw.setdefault("tables", [])
        external_by_name = {item["source_name"]: item for item in _external_sources(contract)}
        for st in src_tables:
            entry = external_by_name.get(st)
            existing_table = next((item for item in tables if item.get("name") == st), None)
            if entry:
                existing_table = existing_table or {"name": entry["source_name"]}
                existing_table["name"] = entry["source_name"]
                existing_table["identifier"] = entry["source_name"]
                config = dict(existing_table.get("config") or {})
                meta = dict(config.get("meta") or {})
                meta.update(existing_table.pop("meta", {}) or {})
                if entry["relation"] != entry["source_name"]:
                    meta["declared_relation"] = entry["relation"]
                if meta:
                    config["meta"] = meta
                    existing_table["config"] = config
                if existing_table not in tables:
                    tables.append(existing_table)
            elif existing_table is None:
                tables.append({"name": st})
        src_file.parent.mkdir(parents=True, exist_ok=True)
        src_file.write_text(yaml.safe_dump(sources, sort_keys=False))

    # contract.yaml at root - ACCUMULATE every unit's table (the seeder reads it for source columns).
    root = _load_yaml(out / "contract.yaml", {"schema": []})
    this_table = dict(table, name=model_name)
    table_properties = list(this_table.get("customProperties", []))
    relation_logic = _custom_property(contract, "x-relation-logic")
    if relation_logic is not None and not any(
            cp.get("property") == "x-relation-logic" for cp in table_properties):
        table_properties.append({"property": "x-relation-logic", "value": relation_logic})
    external_sources = _external_sources(contract)
    if external_sources and not any(
            cp.get("property") == "x-external-sources" for cp in table_properties):
        table_properties.append({"property": "x-external-sources", "value": external_sources})
    dependencies = _custom_property(contract, "x-dependencies")
    if dependencies and not any(
            cp.get("property") == "x-dependencies" for cp in table_properties):
        table_properties.append({"property": "x-dependencies", "value": dependencies})
    if table_properties:
        this_table["customProperties"] = table_properties
    root["schema"] = [t for t in root.get("schema", []) if t.get("name") != model_name] + [this_table]
    (out / "contract.yaml").write_text(yaml.dump(
        root, Dumper=getattr(yaml, "CSafeDumper", yaml.SafeDumper), sort_keys=False))

    # Always copy the generic transform macros (empty_to_null / explode_param / scd2_hash /
    # banner_split ...) the authored models call - proven necessary by a live dbt build, which failed
    # with "'empty_to_null' is undefined" when only the pattern-pack macros were copied.
    if _GENERIC_MACROS.is_dir():
        _copy_macros(_GENERIC_MACROS, out / "macros", mode, skip_namespace=False)

    # Copy the pattern pack's macros, EXCEPT the dbt-builtin namespace overrides: dbt auto-invokes
    # generate_database_name/generate_schema_name, and the KF versions assume KF runtime vars
    # (git-branch sandboxing), resolving to a bogus 'none_dev' catalog in a standalone project. In
    # update mode a macro the target already has wins (never clobbered).
    if pattern_pack:
        src = Path(pattern_pack) / "macros"
        if src.is_dir():
            _copy_macros(src, out / "macros", mode)
    (out / "macros").mkdir(exist_ok=True)


def assemble_estate(units: list[tuple], out_dir: str,
                    estate: set[str] | None = None, pattern_pack: str | None = None,
                    mode: str = "update", source_schema: str = "contract_verify_tmp") -> dict:
    """Deterministically assemble many units into ONE coherent dbt project.

    Each unit is (contract, authored_sql) or (contract, authored_sql, staging), where staging is a
    {name: sql} map of ephemeral helper models. The caller provides authored SQL for every relation;
    files and refs retain the declared relation identity.

    estate is retained for callers that still pass it. It is deprecated and ignored: a name set has
    no target-column evidence, so relationship tests can target only models assembled from units.
    """
    out = Path(out_dir)
    (out / "models").mkdir(parents=True, exist_ok=True)
    manifest_path = out / "contract-manifest.json"
    existing_manifest = []
    if mode != "new" and manifest_path.exists():
        try:
            existing_manifest = json.loads(manifest_path.read_text())
        except json.JSONDecodeError:
            existing_manifest = []
    existing_by_node = {entry.get("node_id"): entry for entry in existing_manifest
                        if isinstance(entry, dict) and entry.get("node_id")}
    planned: list[tuple[dict, str, dict[str, str] | None, str]] = []
    by_identity: dict[tuple[str, str, str], tuple[dict, str, dict[str, str] | None, str]] = {}
    by_node_id: dict[str, tuple[str, str, str]] = {}
    for unit in units:
        contract, sql = unit[0], unit[1]
        staging = unit[2] if len(unit) > 2 else None
        if not sql:
            raise ValueError(f"authored SQL is required for relation {_relation(contract)}")
        identity = _relation_identity(contract)
        existing = by_identity.get(identity)
        if existing:
            if not _same_contract(existing[0], contract):
                raise ValueError(f"conflicting contracts for relation {'.'.join(identity)}")
            continue
        name = _node_id(contract)
        node_identity = by_node_id.get(name.casefold())
        if node_identity and node_identity != identity:
            raise ValueError(f"conflicting relation identities map to node '{name}'")
        record = (contract, sql, staging, name)
        by_identity[identity] = record
        by_node_id[name.casefold()] = identity
        planned.append(record)

    for contract, sql, staging, _ in planned:
        inventories = [sql_validation.inspect_sql(text, allow_known_macros=True)
                       for text in [sql, *(staging or {}).values()]]
        has_external_declaration = any(cp.get("property") == "x-external-sources"
                                       for cp in contract.get("customProperties", []))
        declared_external = _external_sources(contract)
        declared_names = {item["source_name"] for item in declared_external}
        used_names = _source_tables([sql, *(staging or {}).values()])
        source_calls = set().union(*(inventory.sources for inventory in inventories))
        wrong_namespaces = [namespace for namespace, _table in source_calls if namespace != "raw"]
        if wrong_namespaces:
            raise ValueError(
                f"source() calls for {_node_id(contract)} must use the raw namespace")
        if has_external_declaration or _custom_property(contract, "x-dependencies"):
            undeclared = [name for name in used_names if name not in declared_names]
            if undeclared:
                raise ValueError(f"undeclared source() calls for {_node_id(contract)}: {', '.join(undeclared)}")
            missing = [name for name in declared_names if name not in used_names]
            if missing:
                raise ValueError(f"declared external source(s) for {_node_id(contract)} must be used: "
                                 f"{', '.join(missing)}")
        expected_refs = set()
        for dependency in _custom_property(contract, "x-dependencies") or []:
            if not isinstance(dependency, str):
                raise ValueError(f"dependency must be a relation string: {dependency!r}")
            parts = dependency.split(".")
            candidates = [record for identity, record in by_identity.items()
                          if len(parts) <= 3 and tuple(part.casefold() for part in parts)
                          == identity[-len(parts):]]
            if len(candidates) != 1:
                raise ValueError(f"dependency '{dependency}' does not map to one emitted relation")
            expected = candidates[0][3]
            expected_refs.add(expected)
            actual_refs = set().union(*(inventory.refs for inventory in inventories))
            if expected not in actual_refs:
                raise ValueError(f"authored SQL for {_node_id(contract)} must contain ref('{expected}')")
        actual_refs = set().union(*(inventory.refs for inventory in inventories))
        allowed_refs = expected_refs | set((staging or {}).keys())
        extra = sorted(actual_refs - allowed_refs)
        if extra:
            raise ValueError(
                f"authored SQL for {_node_id(contract)} has undeclared ref('{extra[0]}')")
        physical = set().union(*(inventory.physical_relations for inventory in inventories))
        if physical:
            raise ValueError(
                f"authored SQL for {_node_id(contract)} reads physical relation '{physical[0]}'")

    estate_models: dict[str, set[str]] = {}
    for contract, _, _, name in planned:
        estate_models[name] = {p["name"] for p in contract["schema"][0]["properties"]}
    for contract, sql, staging, name in planned:
        emit_project(contract, {name: sql}, str(out), estate=estate_models, pattern_pack=pattern_pack,
                     mode=mode, staging=staging, source_schema=source_schema)

    manifest_by_node = dict(existing_by_node)
    added, contract_changes, sql_changes, unchanged = set(), set(), set(), set()
    for contract, sql, staging, name in planned:
        contract_fingerprint = hashlib.sha256(json.dumps(
            contract, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        sql_payload = {"model": sql, "staging": dict(sorted((staging or {}).items()))}
        sql_fingerprint = hashlib.sha256(json.dumps(
            sql_payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        previous = existing_by_node.get(name)
        if previous is None:
            added.add(name)
        else:
            if previous.get("contract_fingerprint") != contract_fingerprint:
                contract_changes.add(name)
            if previous.get("sql_fingerprint") != sql_fingerprint:
                sql_changes.add(name)
            if name not in contract_changes and name not in sql_changes:
                unchanged.add(name)
        manifest_by_node[name] = {
            "relation": _relation(contract), "node_id": name,
            "dependencies": _custom_property(contract, "x-dependencies") or [],
            "external_sources": _external_sources(contract),
            "unresolved_reviews": _unresolved_reviews(contract),
            "inconsistency_summary": _custom_property(contract, "x-inconsistency-summary") or {},
            "contract_fingerprint": contract_fingerprint,
            "sql_fingerprint": sql_fingerprint,
        }
    manifest_path.write_text(json.dumps(list(manifest_by_node.values()), indent=2) + "\n")
    selected_nodes = {name for _, _, _, name in planned}
    return {
        "schema_version": 1,
        "added_nodes": sorted(added),
        "changed_contracts": sorted(contract_changes),
        "changed_sql": sorted(sql_changes),
        "unchanged_nodes": sorted(unchanged),
        "untouched_existing_nodes": sorted(set(existing_by_node) - selected_nodes),
    }


def main(argv: list[str]) -> int:
    if len(argv) < 3:
        print("usage: python emit.py <contract.yaml> <out_dir> [pattern_pack_dir]", file=sys.stderr)
        return 2
    contract = yaml.safe_load(Path(argv[1]).read_text())
    pack = argv[3] if len(argv) > 3 else None
    # Estate model names (for intra-estate relationships tests) via env, comma-separated.
    estate = {n for n in os.environ.get("C2DBT_ESTATE", "").split(",") if n}
    # C2DBT_MODE=update (default) adds to an existing project; =new rewrites scaffolding.
    mode = os.environ.get("C2DBT_MODE", "update")
    # Confirm the seed source schema EARLY: C2DBT_SOURCE_SCHEMA bakes it into sources.yml at emit,
    # instead of leaving the placeholder for a late repoint (see seed_sources.check_seed_schema).
    source_schema = os.environ.get("C2DBT_SOURCE_SCHEMA") or "contract_verify_tmp"
    emit_project(contract, {}, argv[2], pattern_pack=pack, estate=estate, mode=mode,
                 source_schema=source_schema)
    print(f"wrote dbt project to {argv[2]} (mode={mode})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
