#!/usr/bin/env python3
"""Explain validation mismatches by tracing them back through spec, generated model and original code.

Offline and read-only: it never queries a warehouse. Inputs:
  --run-dir            validation run folder (issues.json, results.json, config.json)   required
  --contract           contract.yaml from contract-to-dbt                                optional
  --model              generated dbt model: .sql files or the dbt project folder (repeat) optional
  --code               original implementation: .pipeline.yml / .py / .sql, files or dirs optional
  --drift-report       report .md from spec-drift-detector                               optional
  --drilldown-results  drilldown_results.json from drilldown_notebook (second pass)      optional

Writes into the run folder:
  root_cause.md    per-issue evidence from every layer + ranked likely causes (hypotheses, not verdicts)
  root_cause.json  the same, machine-readable
  drilldown.json   follow-up queries for drilldown_notebook (column fingerprints, key diffs, samples)

Convention: SOURCE = reference / expected side, TARGET = candidate under test.
"""
from __future__ import annotations

import argparse
import difflib
import glob
import json
import os
import re
import sys

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None

NULL_SENTINEL = "<NULL>"
META_PREFIXES = ("meta_", "fivetran", "_fivetran", "s3filename", "s3loaddate", "bannerid")
NO_EVIDENCE = {"contract": None, "model": [], "code_yml": [], "code_py": [], "drift": []}


# ------------------------------------------------------------------ loading
def _read(path):
    try:
        with open(path, errors="ignore") as f:
            return f.read()
    except OSError:
        return ""


def _expand(paths, exts):
    out = []
    for p in paths or []:
        if os.path.isdir(p):
            for ext in exts:
                out += glob.glob(os.path.join(p, "**", f"*{ext}"), recursive=True)
        elif os.path.exists(p):
            out.append(p)
    skip = ("/target/", "/dbt_packages/", "/logs/", "__pycache__")
    return sorted({p for p in out if not any(s in p for s in skip)})


def load_contract(path):
    if not path or not os.path.exists(path) or yaml is None:
        return {}
    doc = yaml.safe_load(_read(path)) or {}
    cols = {}
    for obj in doc.get("schema") or []:
        for p in obj.get("properties") or []:
            cp = {c.get("property"): c.get("value") for c in p.get("customProperties") or []}
            cols[str(p.get("name", "")).lower()] = {
                "name": p.get("name"), "type": p.get("physicalType"),
                "required": bool(p.get("required")), "primary_key": bool(p.get("primaryKey")),
                "unique": bool(p.get("unique")), "source_field": cp.get("x-source-field"),
                "transform": cp.get("x-transform"), "table": obj.get("name"),
            }
    return cols


def load_pipeline_yml(text):
    """Kingfisher .pipeline.yml: schema.columns[{name,dataType}] + transformations[rename/function]."""
    empty = {"columns": {}, "renames": {}, "functions": []}
    if yaml is None:
        return empty
    try:
        data = yaml.safe_load(text) or {}
    except Exception:  # noqa: BLE001
        return empty
    if not isinstance(data, dict):
        return empty
    cols = {str(c.get("name", "")).lower(): c.get("dataType")
            for c in ((data.get("schema") or {}).get("columns") or []) if isinstance(c, dict)}
    renames, funcs = {}, []
    for t in data.get("transformations") or []:
        if not isinstance(t, dict):
            continue
        if isinstance(t.get("rename"), dict):
            renames[str(t["rename"].get("to", "")).lower()] = t["rename"].get("from")
        if isinstance(t.get("function"), dict):
            funcs.append(f"{t['function'].get('module')}.{t['function'].get('transformation')}")
    return {"columns": cols, "renames": renames, "functions": funcs}


def find_lines(text, col, limit=3):
    if not text or not col:
        return []
    pat = re.compile(r"(?<![A-Za-z0-9_])" + re.escape(col) + r"(?![A-Za-z0-9_])", re.I)
    return [ln.strip()[:200] for ln in text.splitlines() if pat.search(ln)][:limit]


def features(text, kind):
    """Row-shaping constructs that change counts / keys / nulls."""
    pats = {
        "sql": {"where": r"\bwhere\b", "qualify": r"\bqualify\b", "distinct": r"\bdistinct\b",
                "join": r"\bjoin\b", "left_join": r"\bleft\s+(outer\s+)?join\b",
                "group_by": r"\bgroup\s+by\b", "row_number": r"\brow_number\s*\(", "union": r"\bunion\b",
                "incremental": r"materialized\s*=\s*['\"]incremental", "coalesce": r"\bcoalesce\s*\(",
                "try_cast": r"\btry_cast\s*\(", "from_json": r"\bfrom_json\s*\("},
        "py": {"filter": r"\.(filter|where)\s*\(", "dropDuplicates": r"\.(dropDuplicates|distinct)\s*\(",
               "row_number": r"row_number\s*\(", "join": r"\.join\s*\(", "union": r"\.union(ByName)?\s*\(",
               "coalesce": r"coalesce\s*\(", "fillna": r"\.(fillna|na\.fill)\s*\(",
               "xxhash64": r"xxhash64\s*\(", "from_json": r"from_json\s*\("},
    }[kind]
    return sorted(k for k, p in pats.items() if re.search(p, text or "", re.I))


ROW_SHAPING = {"where", "qualify", "distinct", "join", "left_join", "group_by", "row_number", "union",
               "incremental", "filter", "dropDuplicates"}


def cast_in_sql(text, col):
    """Type the SQL casts this column to, if visible (CAST(x AS T) AS col)."""
    m = re.search(r"(?:try_)?cast\s*\(([^;]{0,200}?)\s+as\s+([a-z_]+(?:\s*\([^)]*\))?)\s*\)\s*(?:as\s+)?`?"
                  + re.escape(col) + r"`?(?![A-Za-z0-9_])", text or "", re.I)
    return m.group(2).upper() if m else None


def _base(t):
    return str(t or "").lower().split("(")[0].split("<")[0].strip()


# ------------------------------------------------------------------ evidence per column
class Layers:
    def __init__(self, contract, models, code, drift):
        self.contract, self.models, self.code, self.drift = contract, models, code, drift
        self.ymls = [(p, load_pipeline_yml(t)) for p, t in code if p.endswith((".yml", ".yaml"))]
        self.seeded = any(re.search(r"verify_src|contract_verify_src", t, re.I)
                          for p, t in models if p.endswith((".yml", ".yaml")))

    def model_sql(self):
        return [(p, t) for p, t in self.models if p.endswith(".sql")]

    def column(self, col):
        c = col.lower()
        return {
            "contract": self.contract.get(c),
            "model": [{"file": os.path.basename(p), "lines": find_lines(t, col), "cast": cast_in_sql(t, col)}
                      for p, t in self.model_sql() if find_lines(t, col)],
            "code_yml": [{"file": os.path.basename(p),
                          "dataType": y["columns"].get(c) or y["columns"].get(str(y["renames"].get(c) or "").lower()),
                          "renamed_from": y["renames"].get(c)}
                         for p, y in self.ymls if c in y["columns"] or c in y["renames"]],
            "code_py": [{"file": os.path.basename(p), "lines": find_lines(t, col)}
                        for p, t in self.code if p.endswith(".py") and find_lines(t, col)],
            "drift": find_lines(self.drift, col, limit=5),
        }


# ------------------------------------------------------------------ rules
def hypotheses(issue, ev, ctx):
    """Ranked likely causes for one issue: [(confidence, cause, why)]."""
    chk, st, col = issue["check"], issue["status"], issue.get("column") or ""
    sv, tv = issue.get("source_value"), issue.get("target_value")
    layers = ctx["layers"]
    H = []
    in_contract, in_model = bool(ev["contract"]), bool(ev["model"])
    in_code = bool(ev["code_yml"] or ev["code_py"])
    is_meta = col.lower().startswith(META_PREFIXES)

    if chk == "table_exists":
        H.append(("high", "Target object not built, or named differently",
                  "Check model name / alias, any suffix (e.g. _test), catalog and schema in the dbt project."))
    elif chk == "column_presence" and st == "MISSING_IN_TARGET":
        close = difflib.get_close_matches(col.lower(), [c.lower() for c in ctx["target_cols"]], n=1, cutoff=0.8)
        if close:
            H.append(("high", f"Renamed: the target has '{close[0]}'",
                      "Spelling / casing differs between spec and production (e.g. behaviour vs behavior)."))
        if in_contract and not in_model:
            H.append(("high", "Generated model drops a column the spec defines", "Re-author the model."))
        if not in_contract and ctx["has_contract"]:
            H.append(("high", "Spec does not define this column (spec drift)",
                      "Production produces it, the spec doesn't; check the drift report and update the spec."))
        if is_meta:
            H.append(("medium", "Framework / pipeline-assigned metadata column",
                      "Added by the ingestion framework, not the spec transform; usually excluded or added by a macro."))
    elif chk == "column_presence" and st == "EXTRA_IN_TARGET":
        if in_contract and not in_code and layers.code:
            H.append(("high", "Spec adds a column the production code does not produce (spec drift)",
                      "Confirm with the spec owner whether production or the spec is right."))
        if is_meta:
            H.append(("medium", "Metadata column added by the dbt pattern / macro",
                      "Usually safe to exclude from the comparison."))
        if not H:
            H.append(("medium", "Column exists only in the target",
                      "Check the spec and the model for an extra derivation."))
    elif chk == "data_type":
        ctype = (ev["contract"] or {}).get("type")
        mcast = next((m["cast"] for m in ev["model"] if m.get("cast")), None)
        ytype = next((y["dataType"] for y in ev["code_yml"] if y.get("dataType")), None)
        where = f"source={sv}, target={tv}, spec={ctype}, model cast={mcast}, original code={ytype}"
        if ctype and _base(ctype) == _base(tv) and _base(sv) != _base(tv):
            H.append(("high", "Target follows the spec; production differs from the spec",
                      f"{where}. Either the spec or production needs correcting."))
        elif mcast and _base(mcast) == _base(tv) and ctype and _base(mcast) != _base(ctype):
            H.append(("high", "Generated model casts to a different type than the spec", where))
        else:
            H.append(("medium", "Type mapping differs between layers", where))
    elif chk in ("row_count", "total_row_count"):
        try:
            s, t = int(sv), int(tv)
        except (TypeError, ValueError):
            s = t = None
        mf = sorted({f for _, txt in layers.model_sql() for f in features(txt, "sql")} & ROW_SHAPING)
        pf = sorted({f for p, txt in layers.code if p.endswith(".py") for f in features(txt, "py")} & ROW_SHAPING)
        if layers.seeded:
            H.append(("high", "Target was built from seeded sample rows, not the real source",
                      "Rebuild the model against the real source table before comparing volumes."))
        if s is not None and t is not None and t < s:
            H.append(("medium", "Target filters or de-duplicates rows production keeps",
                      f"Row-shaping in model: {mf or 'none found'}; in original code: {pf or 'none found'}."))
        elif s is not None and t is not None and t > s:
            H.append(("medium", "Target keeps duplicates / extra rows production removes",
                      f"Original code de-dup/filter: {pf or 'none found'}; model: {mf or 'none found'}."))
        H.append(("medium", "Inputs differ (load window, source table, or scope_filter)",
                  "Confirm both sides read the same input for the same period."))
    elif chk == "row_hash_sum":
        if ctx["count_ok"].get(issue.get("segment") or "", True):
            H.append(("high", "Same rows, different values in at least one column",
                      "See the profile failures; the column_fingerprint drill-down names the columns."))
            H.append(("medium", "Formatting-only difference",
                      "Timestamp precision / timezone, decimal scale, float rendering, trimming, JSON/map key order."))
        else:
            H.append(("medium", "Follows from the row-count mismatch in the same segment", "Fix the volume first."))
    elif chk == "null_count":
        try:
            more = int(tv) > int(sv)
        except (TypeError, ValueError):
            more = None
        tr = (ev["contract"] or {}).get("transform") or ""
        sf = (ev["contract"] or {}).get("source_field")
        model_text = " ".join(" ".join(m["lines"]) for m in ev["model"]).lower()
        if more:
            if "from_json" in model_text or "json" in tr.lower():
                H.append(("high", "JSON parse returns NULL for some rows",
                          "The from_json schema does not match the payload for those rows."))
            if "try_cast" in model_text or any(m.get("cast") for m in ev["model"]):
                H.append(("medium", "A cast yields NULL for values that do not convert",
                          "Compare the raw source values that end up NULL."))
            if sf:
                H.append(("medium", f"Wrong source field mapped (spec says '{sf}')",
                          "Check which source column the model reads for this field."))
            if "null" in tr.lower():
                H.append(("medium", f"Spec transform turns values into NULL: '{tr}'",
                          "Production may not apply it."))
            if not H:
                H.append(("medium", "Target loses values production has", "Run the value_diff drill-down."))
        elif more is False:
            H.append(("medium", "Target fills defaults where production keeps NULL (or vice versa)",
                      "Look for coalesce / default values applied on one side only."))
    elif chk in ("min", "max"):
        H.append(("medium", "Value-level difference at the extremes",
                  "Timestamps: timezone or precision. Numbers: cast / rounding. Can also be a filter difference."))
    elif chk == "sum":
        H.append(("low" if st == "WARN" else "high",
                  "Float rounding only (within tolerance)" if st == "WARN" else "Numeric values differ",
                  "Check casts and decimal scale for this column."))
    elif chk == "distinct_count":
        H.append(("medium", "Key / derived values computed differently",
                  "For hashed keys (xxhash64) check the input columns, their order, casing and null handling."))
    elif chk == "duplicate_keys":
        H.append(("high", "Missing or different de-duplication",
                  "Production de-dups (dropDuplicates / row_number) or the key definition differs."))
    elif chk == "null_keys":
        H.append(("high", "Key derivation yields NULL for some rows", "Check null handling of the key inputs."))
    elif chk == "stage_error":
        H.append(("high", "Query failed", (issue.get("details") or "")[:300]))
    if ev.get("drift"):
        H.insert(0, ("high", "Already flagged by the drift report", " | ".join(ev["drift"][:2])))
    return H


# Causes that rest on direct evidence (a drift finding, a spec/model/code line, the source config or a
# drill-down result) count as CONFIRMED. Everything else stays a hypothesis.
CONFIRMED_PREFIXES = (
    "Already flagged by the drift report",
    "Generated model drops a column the spec defines",
    "Generated model casts to a different type than the spec",
    "Target follows the spec; production differs from the spec",
    "Target was built from seeded sample rows",
    "Value differences located in",
)


def is_confirmed(cause, ev, layers):
    if not cause.startswith(CONFIRMED_PREFIXES):
        if cause.startswith("Spec does not define this column"):
            return bool(ev.get("code_yml") or ev.get("code_py"))      # code produces it, spec lacks it
        if cause.startswith("Spec adds a column the production code does not produce"):
            return bool(layers.code)                                   # code was read and lacks it
        return False
    return True


# ------------------------------------------------------------------ drill-down queries
def q(c):
    return "`" + c.replace("`", "``") + "`"


def hash_expr(col, dtype):
    bt = _base(dtype)
    expr = (f"to_json({q(col)})" if bt in ("array", "map", "struct")
            else f"base64({q(col)})" if bt == "binary" else f"CAST({q(col)} AS STRING)")
    return f"coalesce({expr}, '{NULL_SENTINEL}')"


def drilldowns(pair, cfg, common, mode, issue_cols):
    s, t = pair
    where = f"WHERE {cfg['scope_filter']}" if cfg.get("scope_filter") else ""
    keys = cfg.get("key_cols") or []
    out = []
    if common:
        sel = ", ".join(f"CAST(sum(CAST(xxhash64({hash_expr(c, ty)}) AS DECIMAL(38,0))) AS STRING) AS {q(c)}"
                        for c, ty in common)
        out.append({"id": f"column_fingerprint::{t}", "kind": "per_side_compare",
                    "purpose": "Which columns differ in value (cross-cloud safe: only hashes are compared)",
                    "sql_source": f"SELECT {sel} FROM {s} {where}",
                    "sql_target": f"SELECT {sel} FROM {t} {where}"})
    if keys and mode == "local":
        k = ", ".join(q(c) for c in keys)
        on = " AND ".join(f"s.{q(c)} <=> t.{q(c)}" for c in keys)
        out.append({"id": f"key_diff::{t}", "kind": "single", "purpose": "Keys present on only one side",
                    "sql": f"SELECT 'only_in_source' AS side, count(*) AS n FROM (SELECT {k} FROM {s} {where} "
                           f"EXCEPT SELECT {k} FROM {t} {where}) UNION ALL SELECT 'only_in_target', count(*) "
                           f"FROM (SELECT {k} FROM {t} {where} EXCEPT SELECT {k} FROM {s} {where})"})
        key_set = {x.lower() for x in keys}
        for c, _ in common:
            if c.lower() in key_set or (issue_cols and c.lower() not in issue_cols):
                continue
            out.append({"id": f"value_diff::{t}::{c}", "kind": "single", "column": c,
                        "purpose": f"Sample rows where {c} differs for the same key",
                        "sql": f"SELECT {', '.join('s.' + q(x) for x in keys)}, s.{q(c)} AS source_value, "
                               f"t.{q(c)} AS target_value FROM {s} s JOIN {t} t ON {on} "
                               f"WHERE NOT (s.{q(c)} <=> t.{q(c)}) LIMIT 10"})
    if keys:
        k = ", ".join(q(c) for c in keys)
        out.append({"id": f"dup_keys::{t}", "kind": "single", "purpose": "Duplicate keys in the target",
                    "sql": f"SELECT {k}, count(*) AS n FROM {t} {where} GROUP BY {k} HAVING count(*) > 1 LIMIT 10"})
    return out


# ------------------------------------------------------------------ readable report
CHECK_WORDS = {
    "table_exists": "Table exists", "column_presence": "Column present", "data_type": "Data type",
    "row_count": "Row count", "total_row_count": "Total row count",
    "row_hash_sum": "Content fingerprint (all rows)",
    "row_hash_sum_core": "Content fingerprint (excluding excluded columns)",
    "duplicate_keys": "Duplicate keys", "null_keys": "Empty keys", "null_count": "Empty values",
    "min": "Smallest value", "max": "Largest value", "sum": "Sum of values", "distinct_count": "Distinct values",
    "stage_error": "Check could not run",
}
STATUS_WORDS = {"FAIL": "differs", "MISSING_IN_TARGET": "missing in the rebuilt table",
                "EXTRA_IN_TARGET": "only in the rebuilt table", "ERROR": "could not be checked",
                "WARN": "accepted difference"}


def _v(x):
    return "(no values)" if x in (None, "", "None") else f"`{x}`"


def _short(table):
    return str(table).split(".")[-1].strip("`")


def readable_md(rd, pairs, report, dd, layers, a):
    """Plain-language root-cause report: per table -> per column: what differs, confirmed cause,
    possible causes, evidence. Same facts as root_cause.json, written for people."""
    out = ["# Why the tables differ", "",
           "For each table: what differs between the **reference** (expected) table and the **rebuilt** table, "
           "the **confirmed cause** where the evidence proves it, other **possible causes** not yet confirmed, "
           "and the **evidence** found in the mapping spec, the generated model, the original code, the drift "
           "report and the follow-up queries.", "",
           "**Inputs used:** "
           + "; ".join([
               f"mapping spec {'yes' if layers.contract else 'not given'}",
               f"generated model {len(layers.model_sql())} file(s)"
               + (" (built on generated sample rows)" if layers.seeded else ""),
               f"original code {len(layers.code)} file(s)",
               f"drift report {'yes' if a.drift_report else 'not given'}",
               f"follow-up queries {'run' if dd else 'not run yet'}"]), ""]
    by_pair = {}
    for e in report:
        by_pair.setdefault((e["source_table"], e["target_table"]), []).append(e)
    for pair in pairs:
        entries = by_pair.get(pair, [])
        out += [f"## {_short(pair[1])}", "", f"Reference: `` {pair[0]} ``  ", f"Rebuilt: `` {pair[1]} ``", ""]
        if not entries:
            out += ["Everything matches.", ""]
            continue
        fp = dd.get(f"column_fingerprint::{pair[1]}")
        if isinstance(fp, dict) and "differs" in fp:
            out.append(f"- **Columns whose values differ (follow-up query):** {', '.join(fp['differs']) or 'none'}")
        kd = dd.get(f"key_diff::{pair[1]}")
        if isinstance(kd, list):
            n = {r.get("side"): r.get("n") for r in kd}
            out.append(f"- **Keys on one side only (follow-up query):** {n.get('only_in_source', 0)} only in the "
                       f"reference, {n.get('only_in_target', 0)} only in the rebuilt table")
        if fp or kd:
            out.append("")
        groups = {}
        for e in entries:
            groups.setdefault(e.get("column") or "", []).append(e)
        for col, es in sorted(groups.items(), key=lambda kv: (kv[0] == "", -len(kv[1]), kv[0])):
            title = col if col else "Whole table"
            if any(e.get("excluded") for e in es):
                title += " (excluded column: checked, does not block sign-off)"
            out += [f"### {title}", "", "**What differs**", ""]
            order = list(CHECK_WORDS)
            for e in sorted(es, key=lambda e: order.index(e["check"]) if e["check"] in order else 99):
                what = CHECK_WORDS.get(e["check"], e["check"])
                if e["check"] == "column_presence":
                    out.append(f"- Column {STATUS_WORDS.get(e['status'], e['status'].lower())}")
                else:
                    out.append(f"- {what}: reference {_v(e.get('source_value'))}, "
                               f"rebuilt {_v(e.get('target_value'))}")
            conf, poss = [], []
            for e in es:
                for h in e.get("hypotheses", []):
                    txt = h["cause"] + (f" ({h['why']})" if h.get("why") else "")
                    (conf if h.get("confirmed") else poss).append(txt)
            conf, poss = list(dict.fromkeys(conf)), [p for p in dict.fromkeys(poss) if p not in conf]
            out += ["", "**Confirmed cause**", ""] + ([f"- {c}" for c in conf] or ["- Not confirmed yet"])
            if poss:
                out += ["", "**Possible causes (not confirmed)**", ""] + [f"- {p}" for p in poss]
            ev = es[0].get("evidence") or {}
            evl = []
            c = ev.get("contract")
            if c:
                evl.append(f"Mapping spec: type `{c.get('type')}`, {'required' if c.get('required') else 'optional'}"
                           + (", primary key" if c.get("primary_key") else "")
                           + (f", source field `{c['source_field']}`" if c.get("source_field") else "")
                           + (f", transformation `{c['transform']}`" if c.get("transform") else ""))
            elif col and layers.contract:
                evl.append("Mapping spec: column not defined")
            for m in ev.get("model", []):
                evl.append(f"Generated model ({m['file']}): " + "; ".join(f"`{x}`" for x in m["lines"]))
            if col and layers.model_sql() and not ev.get("model"):
                evl.append("Generated model: column not used")
            for y in ev.get("code_yml", []):
                evl.append(f"Original code ({y['file']}): data type `{y.get('dataType')}`"
                           + (f", renamed from `{y['renamed_from']}`" if y.get("renamed_from") else ""))
            for p in ev.get("code_py", []):
                evl.append(f"Original code ({p['file']}): " + "; ".join(f"`{x}`" for x in p["lines"]))
            if col and layers.code and not (ev.get("code_yml") or ev.get("code_py")):
                evl.append("Original code: column not used")
            for d in ev.get("drift", []):
                evl.append(f"Drift report: {d}")
            if evl:
                out += ["", "**Evidence**", ""] + [f"- {x}" for x in evl]
            sample = next((e.get("drilldown_sample") for e in es if e.get("drilldown_sample")), None)
            if isinstance(sample, list) and sample:
                keys = list(sample[0].keys())
                out += ["", "**Sample rows where it differs**", "",
                        "| " + " | ".join(keys) + " |", "|" + "---|" * len(keys)]
                out += ["| " + " | ".join(str(r.get(k)) for k in keys) + " |" for r in sample[:5]]
            out.append("")
    return out


# ------------------------------------------------------------------ main
def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--contract")
    ap.add_argument("--model", action="append", default=[])
    ap.add_argument("--code", action="append", default=[])
    ap.add_argument("--drift-report")
    ap.add_argument("--drilldown-results")
    a = ap.parse_args(argv)

    rd = a.run_dir.rstrip("/")
    issues = json.load(open(f"{rd}/issues.json"))
    results = json.load(open(f"{rd}/results.json"))
    config = json.load(open(f"{rd}/config.json")) if os.path.exists(f"{rd}/config.json") else {}
    mode = (config.get("mode") or "local").lower()
    tables = []
    for t in config.get("tables") or []:
        t = dict(t)
        t["source_table"] = t.get("source_table") or t.get("azure_table")
        t["target_table"] = t.get("target_table") or t.get("gcp_table")
        tables.append(t)

    layers = Layers(load_contract(a.contract),
                    [(p, _read(p)) for p in _expand(a.model, (".sql", ".yml", ".yaml"))],
                    [(p, _read(p)) for p in _expand(a.code, (".yml", ".yaml", ".py", ".sql"))],
                    _read(a.drift_report) if a.drift_report else "")
    dd = json.load(open(a.drilldown_results)) if a.drilldown_results and os.path.exists(a.drilldown_results) else {}

    report, all_dd, pairs_seen = [], [], []

    for cfg in tables:
        pair = (cfg["source_table"], cfg["target_table"])
        pairs_seen.append(pair)
        rows = [r for r in results if (r["source_table"], r["target_table"]) == pair]
        pair_issues = [i for i in issues if (i["source_table"], i["target_table"]) == pair]
        target_cols = [r["column"] for r in rows if r["check"] == "column_presence" and r["target_value"] == "present"]
        common = [(r["column"], r["source_value"]) for r in rows if r["check"] == "data_type"]
        count_ok = {r["segment"]: r["status"] == "PASS" for r in rows if r["check"] == "row_count"}
        ctx = {"target_cols": target_cols, "has_contract": bool(layers.contract), "layers": layers,
               "count_ok": count_ok}
        if not pair_issues:
            continue
        fp = dd.get(f"column_fingerprint::{pair[1]}")
        fp_diff = fp.get("differs") if isinstance(fp, dict) and "differs" in fp else None
        for i in pair_issues:
            has_col = i.get("column") and i["check"] not in ("duplicate_keys", "null_keys", "stage_error")
            ev = layers.column(i["column"]) if has_col else dict(NO_EVIDENCE)
            hyps = hypotheses(i, ev, ctx)
            if fp_diff is not None and i["check"] == "row_hash_sum":
                hyps.insert(0, ("high", f"Value differences located in: {', '.join(fp_diff) or 'no column'}",
                                "From the column_fingerprint drill-down."))
            entry = {**i, "evidence": ev,
                     "hypotheses": [{"confidence": c, "cause": h, "why": w,
                                     "confirmed": is_confirmed(h, ev, layers)} for c, h, w in hyps]}
            sample = dd.get(f"value_diff::{pair[1]}::{i.get('column')}")
            if sample:
                entry["drilldown_sample"] = sample
            report.append(entry)
        issue_cols = {i["column"].lower() for i in pair_issues if i.get("column")}
        all_dd += drilldowns(pair, cfg, common, mode, issue_cols)

    md = readable_md(rd, pairs_seen, report, dd, layers, a)

    with open(f"{rd}/root_cause.json", "w") as f:
        json.dump({"run_dir": rd, "issues": report}, f, indent=2, default=str)
    with open(f"{rd}/drilldown.json", "w") as f:
        json.dump({"mode": mode, "secret_scope": config.get("secret_scope"), "queries": all_dd}, f, indent=2)
    with open(f"{rd}/root_cause.md", "w") as f:
        f.write("\n".join(md) + "\n")
    print(f"wrote {rd}/root_cause.md ({len(report)} issue(s)), {rd}/drilldown.json ({len(all_dd)} queries)")
    # refresh the Excel report so its "Confirmed cause" column shows what this pass confirmed
    try:
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        import report_excel
        print("refreshed", report_excel.rebuild_from_run_dir(rd, {"run_dir": rd, "issues": report}))
    except Exception as e:  # noqa: BLE001 - the JSON/markdown outputs are the contract
        print(f"Excel report not refreshed: {type(e).__name__}: {e}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
