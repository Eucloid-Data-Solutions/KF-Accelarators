"""Table validation library (source vs target), platform-agnostic.

Ported from the Azure -> GCP validation notebooks (validation_lib / run_validation / demo_validation).
The check logic is unchanged; what changed is packaging:
  * no notebook globals - settings and query runners are passed in,
  * "source"/"target" naming (Azure/GCP become display labels in cross-cloud mode),
  * results are also written as JSON so the root-cause step and Genie can read them.

Runners: callables `run(sql) -> pandas.DataFrame`.
  local mode  -> both sides use spark.sql (same workspace / catalog)
  azure mode  -> source uses databricks-sql-connector against the Azure SQL warehouse,
                 target uses spark.sql in this (GCP) workspace
Only metric results ever cross between the two sides, never raw rows.
"""
from __future__ import annotations

import datetime
import fnmatch
import json
import os
import re
import shutil
import time
import uuid

import pandas as pd

SESSION_TIMEZONE = "UTC"

# Float sums vary slightly with execution order: exact = PASS, within tolerance = WARN, beyond = FAIL.
FLOAT_SUM_REL_TOLERANCE = 1e-9
FLOAT_SUM_ABS_TOLERANCE = 1e-6

SEVERITY = {
    "mapping_completeness": "Critical", "table_exists": "Critical", "column_presence": "Critical",
    "data_type": "Critical", "row_count": "Critical", "total_row_count": "Critical",
    "row_hash_sum": "Critical", "row_hash_sum_core": "Critical", "duplicate_keys": "Critical",
    "null_keys": "Critical",
    "null_count": "Major", "min": "Major", "max": "Major", "sum": "Major",
    "distinct_count": "Major", "stage_error": "Critical",
}
CHECK_GROUP = {
    "mapping_completeness": "inventory", "table_exists": "inventory",
    "column_presence": "schema", "data_type": "schema",
    "row_count": "volume", "total_row_count": "volume",
    "row_hash_sum": "fingerprint", "row_hash_sum_core": "fingerprint",
    "duplicate_keys": "key_integrity", "null_keys": "key_integrity",
    "null_count": "profile", "min": "profile", "max": "profile", "sum": "profile",
    "distinct_count": "profile", "stage_error": "execution",
}
INT_TYPES = {"tinyint", "smallint", "int", "bigint"}
FLOAT_TYPES = {"float", "double"}
MINMAX_TYPES = INT_TYPES | FLOAT_TYPES | {"decimal", "date", "timestamp", "timestamp_ntz"}
NOT_FOUND_MARKERS = ("TABLE_OR_VIEW_NOT_FOUND", "Table or view not found", "NoSuchTableException")
BLOCKING_STATUSES = {"FAIL", "MISSING_IN_TARGET", "EXTRA_IN_TARGET", "ERROR"}

# Verdicts. Columns listed in exclude_columns are still checked; their failures do not block sign-off but
# give the separate verdict below so they stay visible.
VERDICT_READY = "READY"
VERDICT_READY_EXCL = "READY WITH EXCLUDED-COLUMN FAILURES"
VERDICT_NOT_READY = "NOT READY"
OVERALL_READY = "READY FOR SIGN-OFF"
OVERALL_READY_EXCL = "READY FOR SIGN-OFF WITH EXCLUDED-COLUMN FAILURES"
OVERALL_NOT_READY = "NOT READY FOR SIGN-OFF"


# Default exclusion: every Meta_ column is checked but never blocks sign-off. A config can replace this
# list with its own "exclude_columns", or switch it off with an empty list ([]).
DEFAULT_EXCLUDE_COLUMNS = ["Meta_*"]


def resolve_exclusions(config):
    """exclude_columns from a config: absent -> DEFAULT_EXCLUDE_COLUMNS; [] -> no exclusions."""
    value = (config or {}).get("exclude_columns")
    return list(DEFAULT_EXCLUDE_COLUMNS) if value is None else list(value)


def column_excluded(column, patterns):
    """Case-insensitive glob match, e.g. 'Meta_*' or 'Meta_ProcessingSlotId'."""
    c = str(column or "").lower()
    return bool(c) and any(fnmatch.fnmatchcase(c, str(p).lower()) for p in patterns or [])
NULL_SENTINEL = "<NULL>"


# ---------------------------------------------------------------- helpers
def base_type(dtype):
    return dtype.split("(")[0].split("<")[0].strip().lower()


def q(col):
    return "`" + col.replace("`", "``") + "`"


def norm(value):
    if value is None:
        return None
    if isinstance(value, float) and pd.isna(value):
        return None
    return str(value)


def get_schema(runner, table):
    """[(column, type), ...] or None if the table does not exist."""
    try:
        df = runner(f"DESCRIBE TABLE {table}")
    except Exception as e:  # noqa: BLE001
        if any(m in str(e) for m in NOT_FOUND_MARKERS):
            return None
        raise
    cols = []
    for name, dtype in zip(df["col_name"], df["data_type"]):
        if not name or str(name).startswith("#"):
            break  # partition / metadata section
        cols.append((name, dtype))
    return cols


# ---------------------------------------------------------------- SQL generators
def hash_input(col, dtype):
    bt = base_type(dtype)
    if bt in ("array", "map", "struct"):
        expr = f"to_json({q(col)})"
    elif bt == "binary":
        expr = f"base64({q(col)})"
    else:
        expr = f"CAST({q(col)} AS STRING)"
    return f"coalesce({expr}, '{NULL_SENTINEL}')"


def build_volume_sql(table, cols, partition_col, where):
    row_string = ", ".join(hash_input(c, t) for c, t in cols)
    if partition_col:
        segment = f"coalesce(CAST({q(partition_col)} AS STRING), '{NULL_SENTINEL}')"
        group_by = "GROUP BY 1"
    else:
        segment, group_by = "'(table)'", ""
    return (
        f"SELECT {segment} AS segment, CAST(count(*) AS STRING) AS row_count, "
        f"CAST(sum(CAST(xxhash64(concat_ws(char(31), {row_string})) AS DECIMAL(38,0))) AS STRING) "
        f"AS row_hash_sum FROM {table} {where} {group_by}"
    )


def build_profile_sql(table, cols, distinct_cols, where):
    exprs, aliases = [], {}

    def add(check, col, expr, tolerant=False):
        alias = f"m{len(exprs)}"
        aliases[alias] = (check, col, tolerant)
        exprs.append(f"CAST({expr} AS STRING) AS {alias}")

    for col, dtype in cols:
        bt = base_type(dtype)
        add("null_count", col, f"count_if({q(col)} IS NULL)")
        if bt in MINMAX_TYPES:
            add("min", col, f"min({q(col)})")
            add("max", col, f"max({q(col)})")
        if bt in INT_TYPES:
            add("sum", col, f"sum(CAST({q(col)} AS DECIMAL(38,0)))")
        elif bt == "decimal":
            add("sum", col, f"sum({q(col)})")
        elif bt in FLOAT_TYPES:
            add("sum", col, f"sum(CAST({q(col)} AS DOUBLE))", tolerant=True)
        if col.lower() in distinct_cols:
            add("distinct_count", col, f"count(DISTINCT {q(col)})")
    return f"SELECT {', '.join(exprs)} FROM {table} {where}", aliases


def build_key_sql(table, key_cols, where):
    keys = ", ".join(q(c) for c in key_cols)
    any_null = " OR ".join(f"{q(c)} IS NULL" for c in key_cols)
    return (
        f"SELECT CAST((SELECT count(*) FROM (SELECT {keys} FROM {table} {where} "
        f"GROUP BY {keys} HAVING count(*) > 1)) AS STRING) AS duplicate_keys, "
        f"CAST((SELECT count_if({any_null}) FROM {table} {where}) AS STRING) AS null_keys"
    )


# ---------------------------------------------------------------- validator
def normalise_table_cfg(cfg):
    """Accepts source_table/target_table or the original azure_table/gcp_table keys."""
    c = dict(cfg)
    c["source_table"] = c.pop("source_table", None) or c.pop("azure_table", None)
    c["target_table"] = c.pop("target_table", None) or c.pop("gcp_table", None)
    if not c["source_table"] or not c["target_table"]:
        raise ValueError(f"table entry needs source_table and target_table: {cfg}")
    return c


class Validator:
    """Runs every check for a list of table pairs.

    settings: tables (list), allowed_type_changes (list of [src_type, tgt_type]),
              scope_databases (source-side databases for mapping completeness), endpoint_label.
    """

    def __init__(self, run_source, run_target, settings, executed_by=""):
        self.run_source, self.run_target = run_source, run_target
        self.tables = [normalise_table_cfg(t) for t in settings.get("tables") or []]
        self.allowed = {tuple(x) for x in settings.get("allowed_type_changes") or []}
        self.scope_dbs = settings.get("scope_databases") or []
        self.exclude = resolve_exclusions(settings)
        self.endpoint_label = settings.get("endpoint_label") or ""
        self.executed_by = executed_by
        self.run_id = str(uuid.uuid4())
        self.run_ts = datetime.datetime.now(datetime.timezone.utc)
        self.results = []

    def record(self, ctx, check, column="", segment="", source_value=None, target_value=None,
               status="PASS", severity=None, details=""):
        self.results.append({
            "run_id": self.run_id, "run_ts": self.run_ts.isoformat(timespec="seconds"),
            "executed_by": self.executed_by, "endpoint": self.endpoint_label,
            "source_table": ctx["source_table"], "target_table": ctx["target_table"],
            "scope_filter": ctx["scope_filter"], "check_group": CHECK_GROUP.get(check, "other"),
            "check": check, "column": column, "segment": segment,
            "source_value": source_value, "target_value": target_value, "status": status,
            "severity": severity or SEVERITY.get(check, "Major"), "details": details,
            "excluded": self.is_excluded(ctx, check, column),
            "table_duration_s": None,
        })

    @staticmethod
    def is_excluded(ctx, check, column):
        """Excluded-column result: the column matches exclude_columns, or it is the all-column fingerprint
        and a fingerprint without the excluded columns was also compared (that one decides the verdict)."""
        if check == "row_hash_sum":
            return bool(ctx.get("core_fingerprint"))
        if check in ("row_hash_sum_core", "row_count", "total_row_count", "table_exists", "stage_error",
                     "duplicate_keys", "null_keys", "mapping_completeness"):
            return False
        return column_excluded(column, ctx.get("exclude"))

    @staticmethod
    def within_float_tolerance(a, g):
        fa, fg = float(a), float(g)
        diff = abs(fa - fg)
        allowed = max(FLOAT_SUM_ABS_TOLERANCE, FLOAT_SUM_REL_TOLERANCE * max(abs(fa), abs(fg)))
        return diff <= allowed, diff

    def compare(self, ctx, src_map, tgt_map, tolerance_keys=frozenset()):
        for key in sorted(set(src_map) | set(tgt_map), key=lambda k: tuple(str(x) for x in k)):
            check, column, segment = key
            in_s, in_t = key in src_map, key in tgt_map
            a, g = norm(src_map.get(key)), norm(tgt_map.get(key))
            details = ""
            if in_s and in_t:
                if a == g:
                    status = "PASS"
                elif key in tolerance_keys and a is not None and g is not None:
                    ok, diff = self.within_float_tolerance(a, g)
                    status = "WARN" if ok else "FAIL"
                    details = f"float sum diff {diff:.3e} ({'within' if ok else 'beyond'} tolerance)"
                else:
                    status = "FAIL"
            elif in_s:
                status = "MISSING_IN_TARGET"
            else:
                status = "EXTRA_IN_TARGET"
            self.record(ctx, check, column, segment, a, g, status, details=details)

    def run_stage(self, ctx, stage, fn):
        try:
            fn()
        except Exception as e:  # noqa: BLE001
            self.record(ctx, "stage_error", column=stage, status="ERROR",
                        details=f"{type(e).__name__}: {str(e)[:500]}")

    def validate_table(self, cfg, ctx):
        s_tab, t_tab = cfg["source_table"], cfg["target_table"]
        where = f"WHERE {cfg['scope_filter']}" if cfg.get("scope_filter") else ""
        partition_col = cfg.get("partition_col")
        key_cols = cfg.get("key_cols") or []
        distinct_cols = {c.lower() for c in (cfg.get("distinct_cols") or key_cols)}

        s_schema = get_schema(self.run_source, s_tab)
        t_schema = get_schema(self.run_target, t_tab)
        if s_schema is None:
            self.record(ctx, "table_exists", source_value="missing",
                        target_value="present" if t_schema else "missing", status="ERROR",
                        details="Source table not found; check the table mapping")
            return
        if t_schema is None:
            self.record(ctx, "table_exists", source_value="present", target_value="missing",
                        status="MISSING_IN_TARGET")
            return
        self.record(ctx, "table_exists", source_value="present", target_value="present")

        t_types = {c.lower(): t for c, t in t_schema}
        s_names = {c.lower() for c, _ in s_schema}
        for col, s_type in s_schema:
            t_type = t_types.get(col.lower())
            if t_type is None:
                self.record(ctx, "column_presence", col, source_value="present",
                            target_value="missing", status="MISSING_IN_TARGET")
                continue
            self.record(ctx, "column_presence", col, source_value="present", target_value="present")
            a, g = s_type.lower(), t_type.lower()
            status = "PASS" if a == g else ("WARN" if (a, g) in self.allowed else "FAIL")
            self.record(ctx, "data_type", col, source_value=s_type, target_value=t_type, status=status)
        for col, _ in t_schema:
            if col.lower() not in s_names:
                self.record(ctx, "column_presence", col, source_value="missing",
                            target_value="present", status="EXTRA_IN_TARGET")

        common = [(c, t) for c, t in s_schema if c.lower() in t_types]
        if not common:
            self.record(ctx, "stage_error", column="schema", status="ERROR", details="No common columns")
            return

        def volume_stage():
            def to_map(df):
                rows = df.to_dict("records")
                m = {}
                for r in rows:
                    m[("row_count", "", r["segment"])] = r["row_count"]
                    m[("row_hash_sum", "", r["segment"])] = r["row_hash_sum"]
                if partition_col:
                    m[("total_row_count", "", "")] = str(sum(int(r["row_count"]) for r in rows))
                return m
            core = [(c, t) for c, t in common if not column_excluded(c, ctx.get("exclude"))]
            ctx["core_fingerprint"] = 0 < len(core) < len(common)
            self.compare(ctx,
                         to_map(self.run_source(build_volume_sql(s_tab, common, partition_col, where))),
                         to_map(self.run_target(build_volume_sql(t_tab, common, partition_col, where))))
            if ctx["core_fingerprint"]:      # same fingerprint without the excluded columns
                def core_map(df):
                    return {("row_hash_sum_core", "", r["segment"]): r["row_hash_sum"] for r in df.to_dict("records")}
                self.compare(ctx,
                             core_map(self.run_source(build_volume_sql(s_tab, core, partition_col, where))),
                             core_map(self.run_target(build_volume_sql(t_tab, core, partition_col, where))))
        self.run_stage(ctx, "volume_fingerprint", volume_stage)

        def profile_stage():
            sql_s, aliases = build_profile_sql(s_tab, common, distinct_cols, where)
            sql_t, _ = build_profile_sql(t_tab, common, distinct_cols, where)

            def to_map(df):
                row = df.iloc[0].to_dict() if len(df) else {}
                return {(chk, col, ""): row.get(alias) for alias, (chk, col, _) in aliases.items()}
            tol = {(chk, col, "") for chk, col, tolerant in aliases.values() if tolerant}
            self.compare(ctx, to_map(self.run_source(sql_s)), to_map(self.run_target(sql_t)),
                         tolerance_keys=tol)
        self.run_stage(ctx, "profile", profile_stage)

        if key_cols:
            def key_stage():
                def to_map(df):
                    row = df.iloc[0].to_dict()
                    return {("duplicate_keys", ",".join(key_cols), ""): row["duplicate_keys"],
                            ("null_keys", ",".join(key_cols), ""): row["null_keys"]}
                self.compare(ctx, to_map(self.run_source(build_key_sql(s_tab, key_cols, where))),
                             to_map(self.run_target(build_key_sql(t_tab, key_cols, where))))
            self.run_stage(ctx, "key_integrity", key_stage)

    def check_mapping_completeness(self):
        if not self.scope_dbs:
            return
        mapped = {c["source_table"].lower().removeprefix("hive_metastore.") for c in self.tables}
        for db in self.scope_dbs:
            for r in self.run_source(f"SHOW TABLES IN {db}").to_dict("records"):
                if r.get("isTemporary"):
                    continue
                name = f"{db}.{r['tableName']}".lower()
                ok = name in mapped
                self.record({"source_table": name, "target_table": "", "scope_filter": ""},
                            "mapping_completeness", source_value="present",
                            target_value="mapped" if ok else "unmapped",
                            status="PASS" if ok else "FAIL",
                            details="" if ok else "No target counterpart in the table config")

    def run_all(self, log=print):
        self.results.clear()
        self.check_mapping_completeness()
        for cfg in self.tables:
            ctx = {"source_table": cfg["source_table"], "target_table": cfg["target_table"],
                   "scope_filter": cfg.get("scope_filter") or "",
                   "exclude": cfg["exclude_columns"] if cfg.get("exclude_columns") is not None else self.exclude}
            first, started = len(self.results), time.time()
            log(f"Validating {cfg['source_table']} -> {cfg['target_table']} ...")
            try:
                self.validate_table(cfg, ctx)
            except Exception as e:  # noqa: BLE001
                self.record(ctx, "stage_error", column="table", status="ERROR",
                            details=f"{type(e).__name__}: {str(e)[:500]}")
            dur = round(time.time() - started, 1)
            for row in self.results[first:]:
                row["table_duration_s"] = dur
        return pd.DataFrame(self.results)


# ---------------------------------------------------------------- summary / issues
def build_summary(res):
    """Per-table status counts + verdict. Returns (summary_df, overall_verdict)."""
    if res.empty:
        return pd.DataFrame(), "NO CHECKS RUN"
    summary = (res.assign(n=1)
                  .pivot_table(index=["source_table", "target_table"], columns="status", values="n",
                               aggfunc="sum", fill_value=0)
                  .reset_index())
    summary.columns.name = None
    excl = res["excluded"].fillna(False).astype(bool) if "excluded" in res else pd.Series(False, index=res.index)
    failing = res["status"].isin(BLOCKING_STATUSES)
    critical = res[(res["severity"] == "Critical") & failing & ~excl].groupby("source_table").size()
    excluded_fail = res[failing & excl].groupby("source_table").size()
    summary["critical_issues"] = summary["source_table"].map(critical).fillna(0).astype(int)
    summary["excluded_column_failures"] = summary["source_table"].map(excluded_fail).fillna(0).astype(int)
    summary["verdict"] = [VERDICT_NOT_READY if c else (VERDICT_READY_EXCL if e else VERDICT_READY)
                          for c, e in zip(summary["critical_issues"], summary["excluded_column_failures"])]
    if (summary["verdict"] == VERDICT_NOT_READY).any():
        overall = OVERALL_NOT_READY
    elif (summary["verdict"] == VERDICT_READY_EXCL).any():
        overall = OVERALL_READY_EXCL
    else:
        overall = OVERALL_READY
    return summary, overall


def get_issues(res):
    if res.empty:
        return res
    return res[res["status"] != "PASS"][[
        "source_table", "target_table", "check_group", "check", "column", "segment",
        "source_value", "target_value", "status", "severity", "details",
    ] + (["excluded"] if "excluded" in res else [])]


# ---------------------------------------------------------------- outputs
def write_json_outputs(res, out_dir, run_meta, config):
    """results.json, issues.json, summary.json, config.json in out_dir. Returns the summary dict."""
    os.makedirs(out_dir, exist_ok=True)
    summary, overall = build_summary(res)
    issues = get_issues(res)
    summary_doc = {
        **run_meta,
        "overall_verdict": overall,
        "total_checks": int(len(res)),
        "not_pass": int((res["status"] != "PASS").sum()) if len(res) else 0,
        "tables": summary.to_dict("records") if len(summary) else [],
        "paths": {k: f"{out_dir}/{k}.json" for k in ("results", "issues", "summary", "config")},
    }
    for name, payload in (("results", res.to_dict("records")), ("issues", issues.to_dict("records")),
                          ("summary", summary_doc), ("config", config)):
        with open(f"{out_dir}/{name}.json", "w") as f:
            json.dump(payload, f, indent=2, default=str)
    return summary_doc


GROUP_ORDER = {g: i for i, g in enumerate(
    ["inventory", "schema", "volume", "fingerprint", "profile", "key_integrity", "execution", "other"])}
DETAIL_COLS = ["check_group", "check", "column", "segment", "source_value", "target_value",
               "status", "severity", "details"]
_GREEN, _YELLOW, _RED = "C6EFCE", "FFEB9C", "FFC7CE"
STATUS_COLORS = {
    "PASS": _GREEN, "READY": _GREEN, "READY FOR SIGN-OFF": _GREEN, "WARN": _YELLOW, "SKIPPED": _YELLOW,
    "FAIL": _RED, "MISSING_IN_TARGET": _RED, "EXTRA_IN_TARGET": _RED, "ERROR": _RED,
    "NOT READY": _RED, "NOT READY FOR SIGN-OFF": _RED,
}


def export_excel(res, out_path, run_meta, side_names=("Source", "Target")):
    """Formatted workbook: Summary, Issues, Mapping (if any) and one sheet per table pair.
    Values stay text so large hashes / exact decimals are not rounded by Excel.
    Written to /tmp first, then copied: Volumes and workspace files don't support Excel's random writes."""
    from openpyxl.styles import Font, PatternFill
    from openpyxl.utils import get_column_letter

    header_font, header_fill = Font(bold=True, color="FFFFFF"), PatternFill("solid", fgColor="305496")
    src, tgt = side_names
    rename = {"source_table": f"{src} table", "target_table": f"{tgt} table",
              "source_value": f"{src} value", "target_value": f"{tgt} value"}

    def color(cell):
        c = STATUS_COLORS.get(str(cell.value))
        if c:
            cell.fill = PatternFill("solid", fgColor=c)

    def kv(xw, sheet, items, startrow=0):
        pd.DataFrame(items).to_excel(xw, sheet_name=sheet, index=False, header=False, startrow=startrow)
        ws = xw.sheets[sheet]
        for i in range(len(items)):
            ws.cell(startrow + 1 + i, 1).font = Font(bold=True)
            color(ws.cell(startrow + 1 + i, 2))
        return len(items)

    def grid(xw, sheet, df, startrow=0):
        df.to_excel(xw, sheet_name=sheet, index=False, startrow=startrow)
        ws = xw.sheets[sheet]
        hr, n = startrow + 1, len(df.columns)
        for c in range(1, n + 1):
            ws.cell(hr, c).font, ws.cell(hr, c).fill = header_font, header_fill
        for name in ("status", "verdict"):
            if name in df.columns:
                ci = list(df.columns).index(name) + 1
                for r in range(hr + 1, hr + 1 + len(df)):
                    color(ws.cell(r, ci))
        if len(df):
            ws.auto_filter.ref = f"A{hr}:{get_column_letter(n)}{hr + len(df)}"
        ws.freeze_panes = ws.cell(hr + 1, 1)

    def autosize(ws):
        for col in ws.columns:
            w = max((len(str(c.value)) for c in col if c.value is not None), default=8)
            ws.column_dimensions[get_column_letter(col[0].column)].width = min(max(w + 2, 10), 60)

    def sheet_name(table, used):
        base = re.sub(r"[\[\]:*?/\\]", "_", table.split(".")[-1])[:28] or "table"
        name, i = base, 2
        while name.lower() in used:
            name, i = f"{base[:25]}_{i}", i + 1
        used.add(name.lower())
        return name

    summary, overall = build_summary(res)
    table_rows = res[res["check"] != "mapping_completeness"]
    mapping_rows = res[res["check"] == "mapping_completeness"]
    used, sheet_of = {"summary", "issues", "mapping"}, {}
    for key in table_rows[["source_table", "target_table"]].drop_duplicates().itertuples(index=False):
        sheet_of[tuple(key)] = sheet_name(key[1], used)
    if len(summary):
        summary.insert(2, "sheet", [sheet_of.get((a, g), "") for a, g in
                                    zip(summary["source_table"], summary["target_table"])])
    verdict_of = ({(a, g): v for a, g, v in zip(summary["source_table"], summary["target_table"],
                                                 summary["verdict"])} if len(summary) else {})

    tmp = f"/tmp/validation_{run_meta['run_id']}.xlsx"
    with pd.ExcelWriter(tmp, engine="openpyxl") as xw:
        n = kv(xw, "Summary", [("Overall verdict", overall), ("Run ID", run_meta["run_id"]),
                               ("Run time (UTC)", run_meta["run_ts"]),
                               ("Executed by", run_meta.get("executed_by", "")),
                               ("Mode", run_meta.get("mode", "")),
                               (f"{src} endpoint", run_meta.get("endpoint", "")),
                               ("Total checks", str(len(res)))])
        grid(xw, "Summary", summary.rename(columns=rename), startrow=n + 1)
        autosize(xw.sheets["Summary"])
        grid(xw, "Issues", get_issues(res).rename(columns=rename))
        autosize(xw.sheets["Issues"])
        if len(mapping_rows):
            grid(xw, "Mapping", mapping_rows[["source_table", "target_value", "status", "details"]]
                 .rename(columns={"source_table": f"{src} table", "target_value": "mapping"}))
            autosize(xw.sheets["Mapping"])
        for (a, g), df in table_rows.groupby(["source_table", "target_table"], sort=False):
            sheet = sheet_of[(a, g)]
            n = kv(xw, sheet, [(f"{src} table", a), (f"{tgt} table", g),
                               ("Scope filter", df["scope_filter"].iloc[0] or "(full table)"),
                               ("Verdict", verdict_of.get((a, g), "")),
                               ("Checks", f"{len(df)} total, {int((df['status'] != 'PASS').sum())} not PASS"),
                               ("Duration (s)", str(df["table_duration_s"].iloc[0]))])
            detail = (df.assign(_o=df["check_group"].map(GROUP_ORDER).fillna(99))
                        .sort_values("_o", kind="stable")[DETAIL_COLS].rename(columns=rename))
            grid(xw, sheet, detail, startrow=n + 1)
            autosize(xw.sheets[sheet])
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    shutil.copy(tmp, out_path)
    os.remove(tmp)
    return out_path
