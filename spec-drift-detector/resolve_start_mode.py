"""Resolve Start Mode relations from live code with the code-authoritative derivation."""
from __future__ import annotations

from collections import Counter
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import shutil

import campaign_workbook as workbook
import drift_detector as drift
import finalize_code_specs as final
import regenerate_code_specs as authoritative


# Mirrors the fact1 framework files `regenerate_code_specs._framework_facts` requires.
_FACT1_FRAMEWORK_FILES = (
    "src/databricks/kingfisher/custom_modellers/fact1.py",
    "src/databricks/configs/system.yml",
)
_SOURCE_LAYERS = {"cleansed": "Source", "presented": "Cleansed", "view": "Presented"}
_DERIVATION_ERRORS = (OSError, SyntaxError, TypeError, ValueError)
_LITERAL_TYPES = ((re.compile(r"-?\d+"), "int"), (re.compile(r"true|false", re.IGNORECASE), "boolean"),
                  (re.compile(r"'(?:[^']|'')*'"), "string"))


def _implementation_records(paths: list[str], repos: dict[str, Path]) -> list[dict]:
    """Checksum each implementation file against the first repository root that contains it."""
    records, seen = [], set()
    for value in paths:
        path = Path(value).resolve()
        if path in seen or not path.is_file():
            continue
        seen.add(path)
        repo_id = next((name for name, root in repos.items() if path.is_relative_to(root)), None)
        if repo_id is None:
            continue
        records.append({"repo": repo_id, "relative_path": path.relative_to(repos[repo_id]).as_posix(),
                        "sha256": authoritative._sha256(path)})
    return records


def _framework_paths(repos: dict[str, Path]) -> list[str]:
    """The fact1 framework files, when a repository root carries them."""
    found = []
    for suffix in _FACT1_FRAMEWORK_FILES:
        for root in repos.values():
            match = next((path for path in drift._find_files(root, Path(suffix).name)
                          if path.as_posix().endswith(suffix)), None)
            if match is not None:
                found.append(str(match))
                break
    return found


def _pairing_item(relation: drift.SpecTable, spec_path: Path, source_root: Path,
                  implementation_files: list[dict]) -> dict:
    """One relation's pairing, in the shape an approved spec-to-code mapping entry carries."""
    return {
        "relation": {"catalog": relation.catalog, "schema": relation.schema, "table": relation.table},
        "node_id": authoritative._node_id(relation),
        "source_layer": _SOURCE_LAYERS.get(relation.layer.casefold(), ""),
        "target_layer": relation.layer,
        "source_specs": [{"relative_path": spec_path.relative_to(source_root).as_posix(),
                          "sha256": authoritative._sha256(spec_path)}],
        "implementation_files": implementation_files,
        "dependencies": list(relation.dependencies),
        "relation_logic": copy.deepcopy(relation.relation_logic),
        "external_sources": copy.deepcopy(relation.external_sources),
    }


def _prepare(item: dict, repos: dict[str, Path], source_root: Path,
             parsed: dict[Path, drift.DimensionSpec]) -> dict:
    """Derive one relation from live code and its original specification."""
    documents, source_paths = [], []
    for source_record in item["source_specs"]:
        source_path = authoritative._contained_file(
            source_root, source_record.get("relative_path"), "source specification")
        source_paths.append(source_path)
        if source_path not in parsed:
            parsed[source_path] = drift.parse_mapping_document(str(source_path))
        documents.append(parsed[source_path])
    source = authoritative._source_relation(documents, item["relation"])
    code, evidence = authoritative._code_candidate(item, repos, source)
    relation, derivation = authoritative._derived_relation(item, documents, source, code, evidence)
    return {"item": item, "documents": documents, "source_paths": source_paths,
            "code": code, "evidence": evidence, "relation": relation,
            "derivation": derivation}


def _base_type(type_name: str) -> str:
    return re.split(r"[(<]", drift.canonical_type(type_name or ""), maxsplit=1)[0]


def _prefer_produced_types(prepared: list[dict], repos: dict[str, Path]) -> None:
    """Type a pipeline column by what its transform writes, not by an empty-input fallback schema.

    The derivation applies every `StructField` declared anywhere in the module. A transform's
    `StructType` often only builds the empty DataFrame for a load with no source rows, and can
    disagree with what the data path writes (`when(...).lit('BQUK')` declared `BooleanType`); in a
    module holding several classes it can also belong to another table. The class-scoped extraction
    of the data path is the code's real output, so its type replaces a `StructField` type."""
    roots = tuple(str(root) for root in repos.values())
    for entry in prepared:
        if entry["evidence"]["kind"] != "yml":
            continue
        written = drift._extract_code_cached.__wrapped__(str(entry["evidence"]["path"]), roots)
        produced = {column.bronze_field.casefold(): column.bronze_type for column in written.columns
                    if column.bronze_type}
        derived = {column.bronze_field.casefold(): column for column in entry["relation"].columns}
        derivation = {column["column"].casefold(): column for column in entry["derivation"]}
        for code_column in entry["code"].columns:
            key = code_column.bronze_field.casefold()
            kind = produced.get(key)
            # Precision (`decimal(38,9)`, `array<string>`) stays with the declared type; only a
            # different base type is overridden. Relations that share one pipeline's code (a table and
            # its served view) share its columns too: the first one corrected also corrects the
            # code, so each relation is checked by its own derived type ("pipeline transform").
            if not kind or entry["evidence"]["origins"].get(key) not in ("Spark StructField", "pipeline transform"):
                continue
            stale_code = _base_type(code_column.bronze_type) != _base_type(kind)
            stale_relation = key in derived and _base_type(derived[key].bronze_type) != _base_type(kind)
            if not stale_code and not stale_relation:
                continue
            if stale_code:
                code_column.bronze_type = kind
            if key in derived:
                derived[key].bronze_type = kind
                derived[key].source_type = kind
                derived[key].metadata["Generation Basis"] = "pipeline transform"
            if key in derivation:
                derivation[key]["type"] = "code"
            entry["evidence"]["origins"][key] = "pipeline transform"


def _literal_type(expression: str) -> str | None:
    text = (expression or "").strip()
    if text.casefold() == "null":
        return ""
    return next((name for pattern, name in _LITERAL_TYPES if pattern.fullmatch(text)), None)


def _infer_literal_types(prepared: list[dict]) -> None:
    """Type a served column whose every branch projects a literal, such as a union's `1 AS IsCampaign`.

    Dependency types cover columns read from another relation; a literal has no such source, but
    its own form fixes the type. Branches projecting NULL take the other branches' type, and
    branches that disagree leave the column for review."""
    for entry in prepared:
        derived = {column.bronze_field.casefold(): column for column in entry["relation"].columns}
        derivation = {column["column"].casefold(): column for column in entry["derivation"]}
        for code_column in entry["code"].columns:
            key = code_column.bronze_field.casefold()
            column = derived.get(key)
            if code_column.bronze_type or column is None or not column.contributors:
                continue
            types = {_literal_type(contributor.transform) for contributor in column.contributors}
            types.discard("")
            if len(types) != 1 or None in types:
                continue
            resolved_type = drift.canonical_type(types.pop())
            code_column.bronze_type = resolved_type
            column.bronze_type = resolved_type
            column.source_type = resolved_type
            column.metadata["Generation Basis"] = "code literal"
            derivation[key]["type"] = "code"
            entry["evidence"]["origins"][key] = "code literal"


def _name_pipeline_tables_from_views(prepared: list[dict]) -> None:
    """Name each pipeline-built table after the table its served view reads.

    A pipeline writes a storage path, not a table name, so the name derived for it is the spec's,
    and specs misname some (`Dim_Campaign_Event` is `fact_campaign_event_bqui`). The served view's
    SQL is code: when the spec says a view depends on exactly one relation and the view reads
    exactly one table, that table is the relation's physical name."""
    by_declared = {authoritative._relation_name(entry["item"]["relation"]).casefold(): entry
                   for entry in prepared}
    for view in prepared:
        declared = view["item"].get("dependencies") or []
        read = view["relation"].external_sources
        if view["evidence"]["kind"] != "sql" or len(declared) != 1 or len(read) != 1:
            continue
        table = by_declared.get(declared[0].casefold())
        parts = read[0].split(".")
        if table is None or table["evidence"]["kind"] != "yml" or len(parts) < 2:
            continue
        table["relation"].schema, table["relation"].table = parts[-2], parts[-1]


def _link_by_physical_name(prepared: list[dict]) -> None:
    """Link a source to the relation that is physically named after it.

    The derivation's own linking also indexes every name a relation reads, so a table read by two
    views has two candidates and stays an external source; the Derived views then read the raw table
    instead of this project's model. A relation whose own name equals the source is the table itself."""
    by_name = {}
    for entry in prepared:
        by_name.setdefault(authoritative._relation_name(entry["relation"]).casefold(), []).append(entry)
    for entry in prepared:
        relation = entry["relation"]
        own = authoritative._relation_name(relation)
        remaining = []
        for source in relation.external_sources:
            name = source if isinstance(source, str) else source.get("relation", "")
            targets = [target for target in by_name.get(str(name).casefold(), []) if target is not entry]
            if len(targets) != 1:
                remaining.append(source)
                continue
            dependency = authoritative._relation_name(targets[0]["relation"])
            if dependency.casefold() == own.casefold():
                remaining.append(source)
                continue
            if dependency not in relation.dependencies:
                relation.dependencies.append(dependency)
            entry.setdefault("dependency_aliases", {})[str(name).casefold()] = dependency
            for logic in relation.relation_logic:
                logic_source = ".".join(filter(None, (str(logic.get("source_schema", "")),
                                                      str(logic.get("source_table", "")))))
                if logic_source.casefold() == str(name).casefold():
                    logic["source_schema"], logic["source_table"] = "", dependency
        relation.external_sources = remaining


def _default_raw_source_paths() -> list[Path]:
    """The raw-source manifests contract-to-dbt bundles, beside this accelerator in the stack or skill folder."""
    here = Path(__file__).resolve()
    return [folder for folder in (here.parent.parent / "contract-to-dbt" / "assets" / "raw-sources",
                                  here.parents[2] / "contract-to-dbt" / "assets" / "raw-sources")
            if folder.is_dir()]


def _raw_source_tables(paths) -> dict[str, str]:
    """Raw tables named in dbt `sources:` manifests, as `source.table` by lower-case table name."""
    import yaml
    files = []
    for path in paths:
        path = Path(path)
        files += sorted(path.rglob("*.yml")) if path.is_dir() else [path]
    tables = {}
    for file in files:
        try:
            payload = yaml.safe_load(file.read_text()) or {}
        except (OSError, yaml.YAMLError):
            continue
        for source in payload.get("sources") or []:
            for table in source.get("tables") or []:
                if source.get("name") and table.get("name"):
                    tables.setdefault(_raw_key(str(table["name"])), f"{source['name']}.{table['name']}")
    return tables


def _raw_key(name: str) -> str:
    """A pipeline or raw table name compared without case or separators.

    The migration automation names raw tables with underscores (`redpoint_sfx_account`) while some
    pipeline files use dots (`Redpoint_SFX.account.pipeline.yml`)."""
    return re.sub(r"[^0-9a-z]", "", name.casefold())


def _attach_raw_sources(prepared: list[dict], raw_tables: dict[str, str]) -> None:
    """Give a landing pipeline the raw table it will read on the target platform.

    A pipeline that lands source data reads storage paths (`CitrusAd/dim_campaign/UK`), so its
    derivation names no source and contract-to-dbt cannot build it. The migration automation lands
    each such pipeline as one raw table named after its pipeline file (`citrusad.citrusadcampaign`), and
    contract-to-dbt bundles those manifests; that table is the relation's source."""
    for entry in prepared:
        relation = entry["relation"]
        if entry["evidence"]["kind"] != "yml" or relation.dependencies or relation.external_sources:
            continue
        # The raw table follows the pipeline file, whose stem can differ from the yml `name:`.
        names = [str(entry["code"].name or "")] + [Path(path).name.removesuffix(".pipeline.yml")
                                                  for path in entry["code"].source_module_paths
                                                  if str(path).endswith(".pipeline.yml")]
        source = next((raw_tables[_raw_key(name)] for name in names if _raw_key(name) in raw_tables), None)
        if source:
            relation.external_sources = [source]


def _publish_pii_plain(prepared: list[dict]) -> list[str]:
    """Publish each derived relation from a `*_pii` schema under the plain schema.

    Personal data is not split into separate schemas on the target platform: masking is applied by
    credentials on the one table. `customer_pii.x` becomes `customer.x`, and every relation that
    reads it follows. When the plain name is already a relation of this run, both stay as they are
    and the clash is returned for a person to decide which table is kept."""
    names = {authoritative._relation_name(entry["relation"]).casefold() for entry in prepared}
    renamed, clashes = {}, []
    for entry in prepared:
        relation = entry["relation"]
        if not relation.schema.casefold().endswith("_pii"):
            continue
        old = authoritative._relation_name(relation)
        plain = relation.schema[:-4]
        new = ".".join(part for part in (relation.catalog, plain, relation.table) if part)
        if new.casefold() in names:
            clashes.append(f"{old} not published as {new}: that relation already exists in this run")
            continue
        relation.schema = plain
        renamed[old.casefold()] = new
    for entry in prepared:
        relation = entry["relation"]
        relation.dependencies = [renamed.get(name.casefold(), name) for name in relation.dependencies]
        aliases = entry.get("dependency_aliases") or {}
        for source, target in list(aliases.items()):
            aliases[source] = renamed.get(str(target).casefold(), target)
        for logic in relation.relation_logic:
            if str(logic.get("source_table", "")).casefold() in renamed:
                logic["source_table"] = renamed[str(logic["source_table"]).casefold()]
    return clashes


def _sibling_relations(sibling_manifests: list[Path]) -> dict[str, drift.SpecTable]:
    """Relations derived from code by earlier runs in the same output folder, by physical name."""
    relations = {}
    for manifest in sibling_manifests:
        try:
            payload = json.loads(manifest.read_text())
            for record in payload.get("resolved", []):
                relation = drift.document_relations(
                    drift.parse_mapping_document(str(manifest.parent / record["spec"])))[0]
                relations[authoritative._relation_name(relation).casefold()] = relation
        except (OSError, ValueError, KeyError):
            continue
    return relations


def _infer_sibling_types(prepared: list[dict], siblings: dict[str, drift.SpecTable]) -> None:
    """Type an untyped served column from the code-derived tables it reads.

    A Derived view reads Presented tables declared in other specs. When they are derived in the same
    run, or were in an earlier run in the same output folder, their code types fill the columns the
    view's own code and spec leave untyped; branches that disagree stay unset."""
    for entry in prepared:
        derived = {column.bronze_field.casefold(): column for column in entry["relation"].columns}
        derivation = {column["column"].casefold(): column for column in entry["derivation"]}
        for code_column in entry["code"].columns:
            key = code_column.bronze_field.casefold()
            column = derived.get(key)
            if (code_column.bronze_type or column is None or not column.contributors
                    or (column.bronze_type and not column.bronze_type.upper().startswith("TBD"))):
                continue
            types = set()
            for contributor in column.contributors:
                source = siblings.get(".".join(contributor.relation.split(".")[-2:]).casefold())
                field = (contributor.source_field or "").casefold()
                match = next((item for item in (source.columns if source else ())
                              if item.bronze_field.casefold() == field and item.bronze_type), None)
                types.add(drift.canonical_type(match.bronze_type) if match else None)
            if len(types) != 1 or None in types:
                continue
            resolved_type = types.pop()
            code_column.bronze_type = resolved_type
            column.bronze_type = resolved_type
            column.source_type = resolved_type
            column.metadata["Generation Basis"] = "dependent live-code schema"
            derivation[key]["type"] = "code"
            entry["evidence"]["origins"][key] = "dependent live-code schema"


# Columns a framework modeller writes after the pipeline's own projection, with their output types.
_FRAMEWORK_TYPES = {"Meta_FactKeyHash": "bigint", "Meta_ProcessingSlotId": "int"}


def _add_framework_columns(prepared: list[dict]) -> None:
    """Add the columns a fact1 framework writes but the pipeline's projection never lists.

    The derivation describes a framework column only when the projection already names it, so
    `Meta_FactKeyHash`, which the framework adds after the transform runs, was missing from every
    fact1 table. Each one is appended with the framework's own expression and output type."""
    for entry in prepared:
        facts = entry["evidence"].get("framework_facts") or {}
        present = {column.bronze_field.casefold() for column in entry["relation"].columns}
        for name, fact in facts.items():
            if name.casefold() in present or name not in _FRAMEWORK_TYPES:
                continue
            column_type = drift.canonical_type(_FRAMEWORK_TYPES[name])
            entry["code"].columns.append(drift.CodeColumn("", name, column_type, fact["pyspark_expression"]))
            entry["relation"].columns.append(drift.SpecColumn(
                "", "", name, column_type, False, "", "", fact["pyspark_expression"], True,
                metadata={"Generation Basis": fact["provenance"],
                          "Field Order": str(len(entry["relation"].columns) + 1)}))
            entry["derivation"].append({
                "column": name, "name": "code", "type": "code", "transform": "code", "nullable": "code",
                "key": "undeclared", "pii": "review", "classification": {"pii": "", "uc_tags": ""}})
            entry["evidence"]["origins"][name.casefold()] = "Pipeline framework"
            entry["evidence"]["nullability"][name.casefold()] = False


_FRAMEWORK_COLUMNS = re.compile(r"Meta_\w+|Banner|SourceSystem", re.IGNORECASE)
_NON_PERSONAL = "False"


def _contributor_set(column) -> frozenset:
    return frozenset((".".join(item.relation.split(".")[-2:]).casefold(), (item.source_field or "").casefold())
                     for item in column.contributors)


def _renamed_spec_column(column, renamed_away: list):
    """The spec column the code renamed into `column`, when exactly one fits.

    The drift detector corrects a spec's column names to the code's (`EstimatedVisitCount` becomes
    `EstimatedVisits`, the typo `FRCNumber` becomes `FCRNumber`); the spec's classification belongs
    to the renamed column. A spec column reading the same source field, or else with a name at least
    85% alike, is the same column; ambiguity leaves the column for review."""
    import difflib

    source = str(getattr(column, "source_field", "") or "").casefold()
    if source:
        same_source = [spec for spec in renamed_away
                       if str(getattr(spec, "source_field", "") or "").casefold() == source]
        if len(same_source) == 1:
            return same_source[0]
    name = column.bronze_field.casefold()
    scored = sorted(((difflib.SequenceMatcher(None, name, spec.bronze_field.casefold()).ratio(), spec)
                     for spec in renamed_away), key=lambda pair: pair[0], reverse=True)
    if scored and scored[0][0] >= 0.85 and (len(scored) == 1 or scored[1][0] < scored[0][0]):
        return scored[0][1]
    return None


def _carry_declared_classification(prepared: list[dict]) -> None:
    """Keep the PII classification the specification declares for the same output column.

    The derivation carries classification only through an untransformed single-source mapping, so a
    derived output column the spec already classifies would be left for review. The spec owns that
    metadata for its own output columns, as the finding-based correction keeps it. A column the code
    renamed takes the classification of the spec column built from the same sources. Framework
    columns hold load metadata, not personal data. A column the specification does not mention at all
    is Non Personal by default, recorded as `code_only_default` for the designers to review."""
    for entry in prepared:
        declared = authoritative._source_relation(entry["documents"], entry["item"]["relation"])
        by_name = {column.bronze_field.casefold(): column for column in declared.columns}
        by_sources = {}
        for column in declared.columns:
            by_sources.setdefault(_contributor_set(column), []).append(column)
        derivation = {column["column"].casefold(): column for column in entry["derivation"]}
        # Spec columns the code renamed away: their names no longer appear among the outputs.
        output_names = {column.bronze_field.casefold() for column in entry["relation"].columns}
        renamed_away = [column for column in declared.columns if column.bronze_field.casefold() not in output_names]
        for column in entry["relation"].columns:
            if column.pii and not column.pii.upper().startswith("TBD"):
                continue
            key = column.bronze_field.casefold()
            spec = by_name.get(key)
            if spec is None and column.contributors:
                matches = by_sources.get(_contributor_set(column), [])
                spec = matches[0] if len(matches) == 1 else None
            if spec is None:
                spec = _renamed_spec_column(column, renamed_away)
            if spec is not None and spec.pii and not spec.pii.upper().startswith("TBD"):
                column.pii, basis = spec.pii, "source_spec"
            elif _FRAMEWORK_COLUMNS.fullmatch(column.bronze_field):
                column.pii, basis = _NON_PERSONAL, "framework"
            else:
                # Not in the specification at all. Kingfisher's designers classify these when they
                # review the reconciled specification; until then the column carries no PII tag.
                column.pii, basis = _NON_PERSONAL, "code_only_default"
            column.metadata.pop("Classification Review", None)
            derivation[key]["pii"] = basis
            derivation[key]["classification"]["pii"] = column.pii


def _render(entry: dict, prepared: list[dict], repos: dict[str, Path], output_dir: Path,
            used: set[str]) -> dict:
    """Write one derived relation's workbook and authoring plan and return its output record."""
    item, documents, source_paths = (entry["item"], entry["documents"], entry["source_paths"])
    code, evidence, relation, derivation = (
        entry["code"], entry["evidence"], entry["relation"], entry["derivation"])
    context = drift._render_context(str(source_paths[0]), [declared for document in documents
                                                           for declared in drift.document_relations(document)])
    context["code_authoritative"] = True
    context["version_entries"] = final._original_version_entries(source_paths)
    rows = drift._mapping_rows_for_relation(relation)
    for row in rows:
        row["Key Semantics"] = "cdc" if relation.template_kind == "bronze" else "target"
    stem = ".".join(filter(None, (relation.schema, relation.table))) or relation.table
    filename = drift.unique_workbook_name(stem, authoritative._relation_name(relation), source_paths[0], used)
    path = output_dir / "workbooks" / filename
    rendered = workbook.write_canonical_workbook(
        drift.default_layer_template(relation.template_kind), str(path), relation, rows,
        context=context)
    fidelity = authoritative._verify_fidelity(code, relation, path, evidence)
    basis = {area: dict(Counter(column[area] for column in derivation))
             for area in ("name", "type", "transform", "nullable", "key", "pii")}
    selected = next(record for record in item["implementation_files"]
                    if authoritative._implementation_path(record, repos) == evidence["path"])
    actual_node_id = authoritative._node_id(relation)
    authoring_residue = None
    try:
        authoring_plan = authoritative._authoring_plan(entry, prepared, repos)
    except _DERIVATION_ERRORS as error:
        authoring_plan = None
        authoring_residue = {"reason": str(error), "source": "implementation_extraction"}
    if authoring_plan is None and authoring_residue is None:
        authoring_residue = {"reason": "specification lacks an executable authoring plan",
                             "source": "implementation_extraction"}
    if authoring_plan is not None and relation.relation_logic:
        authoring_plan["relation_logic_sha256"] = hashlib.sha256(json.dumps(
            relation.relation_logic, sort_keys=True,
            separators=(",", ":")).encode()).hexdigest()
    output_record = {
        "origin": {"mode": "migration"},
        "relation": {"catalog": relation.catalog, "schema": relation.schema, "table": relation.table},
        "mapped_relation": item["relation"], "mapped_node_id": item["node_id"],
        "node_id": actual_node_id,
        "spec": f"workbooks/{filename}", "sha256": authoritative._sha256(path),
        "template_kind": relation.template_kind,
        "source_layer": item.get("source_layer", ""),
        "target_layer": relation.template_kind.replace("_", " ").title(),
        "source_specs": item["source_specs"],
        "implementation_files": item["implementation_files"],
        "selected_implementation": {
            "kind": evidence["kind"], "repo": selected["repo"],
            "relative_path": selected["relative_path"],
            "identity_score": evidence["identity_score"],
            "column_overlap": evidence["column_overlap"],
        },
        "dependencies": relation.dependencies, "external_sources": relation.external_sources,
        "relation_logic": relation.relation_logic, "audit": rendered["audit"],
        "code_fidelity": fidelity, "generation": {"basis": basis, "columns": derivation},
        "metadata_review_count": rendered["metadata_review_count"],
    }
    if authoring_plan is not None:
        plans = output_dir / "plans"
        plans.mkdir(exist_ok=True)
        plan_path = plans / f"{actual_node_id}.json"
        plan_path.write_text(json.dumps(authoring_plan, indent=2) + "\n")
        output_record["authoring_plan"] = {
            "format": ("relational-plan-v1" if authoring_plan.get("kind") == "relational_plan"
                       else "sql-prefix-v1"),
            "path": f"plans/{plan_path.name}", "sha256": authoritative._sha256(plan_path)}
    if authoring_residue is not None:
        output_record["authoring_residue"] = authoring_residue
    return output_record


def resolve(implementations: dict[str, list[str]], repo_roots: list[str], output_dir: str | Path,
            sibling_manifests: list[str | Path] = (), raw_sources: list[str | Path] = (),
            publish_pii_plain: bool = False) -> dict:
    """Derive every confidently paired Start Mode relation from live code.

    Start Mode has already paired each specification with its implementation files. This binds that
    pairing in memory, checksums each file now, and derives, links and renders every relation the way
    `regenerate_code_specs.regenerate` does. The reviewer's accept decision is the approval, so there
    is no repository commit check. A relation that cannot be derived is recorded as unresolved, and
    its decisions fall back to the finding's own proposal."""
    output = Path(output_dir).resolve()
    if output.exists():
        shutil.rmtree(output)
    (output / "workbooks").mkdir(parents=True)
    repos = {f"repo{index}": Path(root).resolve() for index, root in enumerate(repo_roots, 1)}
    specs = [Path(spec).resolve() for spec in implementations]
    source_root = Path(os.path.commonpath([str(spec.parent) for spec in specs])) if specs else output
    framework = _framework_paths(repos)
    parsed, prepared, resolved, unresolved, used, clashes = {}, [], [], [], set(), []
    # Derivation narrows cached pipeline columns in place. Start from fresh extractions and leave
    # none behind for a later comparison in the same process.
    drift._extract_code_cached.cache_clear()
    try:
        for spec, paths in implementations.items():
            spec_path = Path(spec).resolve()
            records = _implementation_records([*paths, *framework], repos)
            try:
                if spec_path not in parsed:
                    parsed[spec_path] = drift.parse_mapping_document(str(spec_path))
            except _DERIVATION_ERRORS as error:
                unresolved.append({"spec": str(spec_path), "relation": None, "reason": str(error)})
                continue
            for relation in drift.document_relations(parsed[spec_path]):
                item = _pairing_item(relation, spec_path, source_root, records)
                try:
                    prepared.append(_prepare(item, repos, source_root, parsed))
                except _DERIVATION_ERRORS as error:
                    unresolved.append({"spec": str(spec_path), "relation": item["relation"],
                                       "reason": str(error)})
        _name_pipeline_tables_from_views(prepared)
        _prefer_produced_types(prepared, repos)
        _attach_raw_sources(prepared, _raw_source_tables(list(raw_sources) or _default_raw_source_paths()))
        _add_framework_columns(prepared)
        authoritative._promote_internal_sources(prepared)
        _link_by_physical_name(prepared)
        authoritative._rewrite_published_dependencies(prepared)
        authoritative._resolve_dependency_types(prepared)
        _infer_literal_types(prepared)
        _carry_declared_classification(prepared)
        _infer_sibling_types(prepared, {
            **_sibling_relations([Path(path) for path in sibling_manifests]),
            **{authoritative._relation_name(entry["relation"]).casefold(): entry["relation"]
               for entry in prepared}})
        clashes = _publish_pii_plain(prepared) if publish_pii_plain else []
        for clash in clashes:
            print(f"--publish-pii-plain: {clash}")
        empty = [entry for entry in prepared
                 if not any(not column.is_meta for column in entry["relation"].columns)]
        for entry in empty:
            # A derivation with no data columns read nothing from the code; it must not replace the
            # specification and be reported as derived from code.
            prepared.remove(entry)
            unresolved.append({"spec": str(entry["source_paths"][0]), "relation": entry["item"]["relation"],
                               "reason": "code derivation found no columns in the implementing code"})
        for entry in prepared:
            try:
                resolved.append(_render(entry, prepared, repos, output, used))
            except _DERIVATION_ERRORS as error:
                unresolved.append({"spec": str(entry["source_paths"][0]),
                                   "relation": entry["item"]["relation"], "reason": str(error)})
    finally:
        drift._extract_code_cached.cache_clear()
    result = {
        "schema_version": 1, "mode": "start", "policy": authoritative.POLICY,
        "repositories": [{"id": name, "root": str(root)} for name, root in repos.items()],
        "resolved": resolved, "unresolved": unresolved,
        **({"pii_plain_clashes": clashes} if publish_pii_plain else {}),
    }
    manifest = output / drift.CODE_RESOLUTION_MANIFEST
    manifest.write_text(json.dumps(result, indent=2) + "\n")
    return {**result, "manifest": str(manifest)}
