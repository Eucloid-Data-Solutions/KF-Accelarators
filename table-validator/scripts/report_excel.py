"""Validation report workbook, business-readable layout.

Sheets
  Overview      run metadata (incl. access identity), plain-language summary, one row per table
                ordered by number of failures
  All failures  every failed check across tables (simplified columns)
  <table>       per table: the same metadata block, the table's issues in words, then checks with
                failures first

Deterministic: the same results always give the same workbook (fixed ordering, fixed wording).
Values that do not apply to the run's mode are left empty (null). Metadata the run did not capture
is written as FALSE so it is visible that it was not supplied.
"""
from __future__ import annotations

import fnmatch
import os
import re
import shutil

import pandas as pd

FONT = "Arial"
PASS_STATUSES = {"PASS"}
FAIL_STATUSES = {"FAIL", "MISSING_IN_TARGET", "EXTRA_IN_TARGET", "ERROR"}
BLOCKING = FAIL_STATUSES

CHECK_LABEL = {
    "mapping_completeness": "Table mapped", "table_exists": "Table exists",
    "column_presence": "Column present", "data_type": "Data type",
    "row_count": "Row count", "total_row_count": "Total row count",
    "row_hash_sum": "Content fingerprint (all rows)",
    "row_hash_sum_core": "Content fingerprint (excluding excluded columns)", "duplicate_keys": "Duplicate keys",
    "null_keys": "Empty keys", "null_count": "Empty values", "min": "Smallest value",
    "max": "Largest value", "sum": "Sum of values", "distinct_count": "Distinct values",
    "stage_error": "Check could not run",
}
CHECK_ORDER = {c: i for i, c in enumerate([
    "table_exists", "column_presence", "data_type", "row_count", "total_row_count", "row_hash_sum_core", "row_hash_sum",
    "duplicate_keys", "null_keys", "null_count", "min", "max", "sum", "distinct_count",
    "mapping_completeness", "stage_error"])}
TEST_INFO = [   # (check, group, what it verifies, applies to)
    ("table_exists", "Inventory", "Both tables exist", "Table"),
    ("column_presence", "Schema", "Each column exists on both sides", "Every column"),
    ("data_type", "Schema", "Each column has the same data type on both sides", "Every column on both sides"),
    ("row_count", "Volume", "Same number of rows (per partition when one is configured)", "Table / partition"),
    ("total_row_count", "Volume", "Same total number of rows across partitions", "Table (partitioned)"),
    ("row_hash_sum", "Content", "Order-independent fingerprint of every row over all compared columns",
     "Table / partition"),
    ("row_hash_sum_core", "Content", "Same fingerprint without the excluded columns (decides the verdict)",
     "Table / partition (with exclusions)"),
    ("duplicate_keys", "Keys", "No key value appears more than once", "Key columns"),
    ("null_keys", "Keys", "No row has an empty key", "Key columns"),
    ("null_count", "Profile", "Same number of empty values", "Every compared column"),
    ("min", "Profile", "Same smallest value", "Numeric, decimal, date, timestamp columns"),
    ("max", "Profile", "Same largest value", "Numeric, decimal, date, timestamp columns"),
    ("sum", "Profile", "Same sum (floats within tolerance)", "Numeric and decimal columns"),
    ("distinct_count", "Profile", "Same number of distinct values", "Key / selected columns"),
    ("stage_error", "Execution", "A group of checks could not run", "Table"),
]

SEVERITY_OF = {"table_exists": "Critical", "column_presence": "Critical", "data_type": "Critical",
               "row_count": "Critical", "total_row_count": "Critical", "row_hash_sum": "Critical",
               "row_hash_sum_core": "Critical", "duplicate_keys": "Critical", "null_keys": "Critical",
               "stage_error": "Critical", "mapping_completeness": "Critical"}

RESULT_LABEL = {
    "PASS": "Pass", "FAIL": "Fail", "WARN": "Accepted difference", "ERROR": "Error",
    "MISSING_IN_TARGET": "Missing in rebuilt table", "EXTRA_IN_TARGET": "Extra in rebuilt table",
}
STATUS_RANK = {"FAIL": 0, "MISSING_IN_TARGET": 0, "EXTRA_IN_TARGET": 0, "ERROR": 0, "WARN": 1, "PASS": 2}
SEV_RANK = {"Critical": 0, "Major": 1}

GREEN, YELLOW, RED, GREY = "C6EFCE", "FFEB9C", "FFC7CE", "F2F2F2"
LIGHT_GREEN = "E2F0D9"
READY, READY_EXCL, NOT_READY = "Ready", "Ready with excluded-column failures", "Not ready"
OVERALL = {READY: "Ready for sign-off", READY_EXCL: "Ready for sign-off with excluded-column failures",
           NOT_READY: "Not ready for sign-off"}
EXCL_NOTE = "Excluded column: checked, does not block sign-off"
CELL_COLOR = {"Pass": GREEN, "Ready": GREEN, "Ready for sign-off": GREEN, "Accepted difference": YELLOW,
              READY_EXCL: LIGHT_GREEN, OVERALL[READY_EXCL]: LIGHT_GREEN,
              "Fail": RED, "Missing in rebuilt table": RED, "Extra in rebuilt table": RED, "Error": RED,
              "Not ready": RED, "Not ready for sign-off": RED, "No": None, "Yes": None}
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)


# ------------------------------------------------------------------ helpers
def is_service_principal(identity):
    """Databricks reports a service principal's identity as its application ID (a UUID)."""
    return bool(identity) and bool(UUID_RE.match(str(identity).strip()))


def schema_of(table):
    """`cat`.schema.table -> `cat`.schema ; cat.schema.table -> cat.schema ; db.table -> db."""
    parts = re.findall(r"`[^`]+`|[^.]+", str(table or ""))
    return ".".join(parts[:-1]) if len(parts) > 1 else ""


def short_name(table, all_tables):
    """Readable sheet name: last part, without a prefix/suffix shared by every table."""
    def last(t):
        return re.findall(r"`[^`]+`|[^.]+", str(t))[-1].strip("`")
    names = [last(t) for t in all_tables]
    name = last(table)
    for suffix in ("_dbt_test", "_test"):
        if all(n.endswith(suffix) for n in names):
            name = name[: -len(suffix)]
            names = [n[: -len(suffix)] for n in names]
            break
    if len(names) > 1:
        pre = os.path.commonprefix(names)
        pre = pre[: pre.rfind("_") + 1] if "_" in pre else ""
        if pre and all(len(n) > len(pre) for n in names):
            name = name[len(pre):]
    return name


def _excl(df):
    """Boolean Series: result belongs to an excluded column (from validation_lib's 'excluded' field)."""
    if "excluded" not in df:
        return pd.Series(False, index=df.index)
    return df["excluded"].fillna(False).astype(bool)


def table_verdict(df):
    f = df[df["status"].isin(FAIL_STATUSES)]
    ex = _excl(f)
    if ((f["severity"] == "Critical") & ~ex).any():
        return NOT_READY
    return READY_EXCL if ex.any() else READY


def _shown(v):
    """A check whose result is NULL (e.g. min of an all-empty column) is shown as '(no values)'."""
    return "(no values)" if v is None or (isinstance(v, float) and pd.isna(v)) else v


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


# ------------------------------------------------------------------ wording
NOT_CONFIRMED = "Not confirmed yet"


def confirmed_causes(root_cause):
    """{(target_table, check, column): [confirmed cause, ...]} from root_cause.json (may be None)."""
    out = {}
    for i in (root_cause or {}).get("issues", []):
        causes = [h["cause"] + (f": {h['why']}" if h.get("why") else "")
                  for h in i.get("hypotheses", []) if h.get("confirmed")]
        if causes:
            out[(i.get("target_table"), i.get("check"), i.get("column") or "")] = causes
    return out


def issue_lines(df, causes=None):
    """[(issue, confirmed cause)] for a table's failures, deterministic order.
    The cause is filled only when confirmed (root-cause evidence or a rule that follows from the checks)."""
    causes = causes or {}
    fails = df[df["status"].isin(FAIL_STATUSES)]
    target = df["target_table"].iloc[0] if len(df) else ""

    def why(*keys):
        found = []
        for chk, col in keys:
            for c in causes.get((target, chk, col or ""), []):
                if c not in found:
                    found.append(c)
        return "; ".join(found) or NOT_CONFIRMED

    lines = []
    ex_all = _excl(df)
    for idx, r in fails[fails["check"].isin(["column_presence"])].sort_values("column").iterrows():
        tag = " [excluded column]" if ex_all.loc[idx] else ""
        lines.append((f"{r['column']}{tag}: {RESULT_LABEL[r['status']].lower()}", why((r["check"], r["column"]))))
    for _, r in fails[fails["check"] == "data_type"].sort_values("column").iterrows():
        lines.append((f"{r['column']}: data type {r['source_value']} in reference, {r['target_value']} rebuilt",
                      why((r["check"], r["column"]))))
    for chk in ("table_exists", "row_count", "total_row_count", "duplicate_keys", "null_keys", "stage_error"):
        for _, r in fails[fails["check"] == chk].iterrows():
            what = CHECK_LABEL[chk]
            col = f" ({r['column']})" if r.get("column") and chk != "stage_error" else ""
            lines.append((f"{what}{col}: {r['source_value']} in reference, {r['target_value']} rebuilt"
                          if chk != "stage_error" else f"{what}: {r['column']}", why((chk, r["column"]))))
    prof = fails[fails["check"].isin(["null_count", "min", "max", "sum", "distinct_count"])]
    for col, g in sorted(prof.groupby("column"), key=lambda kv: (-len(kv[1]), str(kv[0]))):
        checks = sorted(g["check"], key=lambda c: CHECK_ORDER.get(c, 99))
        labels = ", ".join(CHECK_LABEL[c].lower() for c in checks)
        note = ""
        nc = g[g["check"] == "null_count"]
        if len(nc):
            s, t = _num(nc.iloc[0]["source_value"]), _num(nc.iloc[0]["target_value"])
            if s is not None and t is not None:
                note = (" (empty in reference, filled in rebuilt table)" if s > t else
                        " (filled in reference, empty in rebuilt table)" if t > s else "")
        tag = " [excluded column]" if _excl(g).any() else ""
        lines.append((f"{col}{tag}: {labels} differ{note}", why(*[(c, col) for c in checks])))
    core = df[df["check"] == "row_hash_sum_core"]
    if len(core) and core["status"].isin(FAIL_STATUSES).any():
        lines.append(("Content fingerprint excluding the excluded columns differs", why(("row_hash_sum_core", ""))))
    if len(fails[fails["check"] == "row_hash_sum"]):
        rc = df[df["check"].isin(["row_count", "total_row_count"])]
        counts_match = len(rc) and not rc["status"].isin(FAIL_STATUSES).any()
        if len(core) and not core["status"].isin(FAIL_STATUSES).any():
            lines.append(("Content fingerprint differs [excluded columns]",
                          "Caused only by the excluded columns: the fingerprint without them matches"))
        elif lines and counts_match:      # rule: same rows, so the fingerprint can only move with the columns above
            lines.append(("Content fingerprint differs",
                          "Follows from the differences above: row counts match and the fingerprint covers "
                          "every compared column"))
        else:
            lines.append(("Content fingerprint differs", why(("row_hash_sum", ""))))
    return lines


def plain_summary(res, table_rows):
    tables = table_rows[["source_table", "target_table"]].drop_duplicates()
    n = len(tables)
    verdicts = [table_verdict(table_rows[(table_rows["source_table"] == t["source_table"])
                                         & (table_rows["target_table"] == t["target_table"])])
                for _, t in tables.iterrows()]
    ready, ready_x = verdicts.count(READY), verdicts.count(READY_EXCL)
    line = f"{n} table{'s' if n != 1 else ''} compared. {ready} ready for sign-off"
    if ready_x:
        line += f", {ready_x} ready with excluded-column failures"
    out = [line + f", {verdicts.count(NOT_READY)} not ready."]
    ex = table_rows[_excl(table_rows) & table_rows["status"].isin(FAIL_STATUSES) & table_rows["column"].astype(bool)]
    if len(ex):
        out.append("Excluded columns with differences (checked, not blocking): "
                   + ", ".join(sorted(ex["column"].unique())) + ".")

    def all_pass(check):
        sub = table_rows[table_rows["check"] == check]
        return len(sub) and not sub["status"].isin(FAIL_STATUSES).any()
    if all_pass("row_count"):
        out.append("Row counts match in every table.")
    else:
        bad = table_rows[(table_rows["check"] == "row_count") & table_rows["status"].isin(FAIL_STATUSES)]
        out.append(f"Row counts differ in {bad['target_table'].nunique()} table(s).")
    if all_pass("duplicate_keys") and all_pass("null_keys"):
        out.append("No duplicate or empty keys in any rebuilt table.")
    schema_fail = table_rows[table_rows["check"].isin(["column_presence", "data_type"])
                             & table_rows["status"].isin(FAIL_STATUSES)]
    if len(schema_fail):
        cols = ", ".join(sorted(schema_fail["column"].dropna().unique()))
        out.append(f"Column differences: {cols}.")
    else:
        out.append("All columns and data types match.")
    prof = table_rows[table_rows["check"].isin(["null_count", "min", "max", "sum", "distinct_count"])
                      & table_rows["status"].isin(FAIL_STATUSES)]
    if len(prof):
        per_col = prof.groupby("column")["target_table"].nunique().sort_values(ascending=False)
        parts = [f"{c} ({k} table{'s' if k != 1 else ''})" for c, k in
                 sorted(per_col.items(), key=lambda kv: (-kv[1], kv[0]))]
        out.append("Value differences are limited to: " + ", ".join(parts) + ".")
        out.append("The content fingerprint of a table differs whenever any of its compared columns differs.")
    elif not len(schema_fail):
        out.append("All compared values match.")
    return out


# ------------------------------------------------------------------ main
def export_report(res, out_path, run_meta, side_names=("Reference", "Rebuilt"), report_meta=None,
                  root_cause=None):
    """Write the workbook. res: results DataFrame (validation_lib format).

    run_meta: run_ts, executed_by, mode ('local'|'azure'), endpoint.
    report_meta (optional): pipeline, layer, load_type (global or per target table via
      {'tables': {target_table: {...}}}), source_identity, target_identity (azure mode).
    """
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter
    from openpyxl.workbook import Workbook

    report_meta = report_meta or {}
    causes = confirmed_causes(root_cause)
    src, tgt = side_names
    mode = (run_meta.get("mode") or "local").lower()
    online = mode == "azure"
    user = run_meta.get("executed_by") or None
    sp_used = is_service_principal(user)

    def cfg(key, target=None):
        per = (report_meta.get("tables") or {}).get(target or "", {})
        v = per.get(key, report_meta.get(key))
        return v if v not in (None, "") else False          # not captured -> FALSE

    table_rows = res[res["check"] != "mapping_completeness"].copy()
    tables = table_rows[["source_table", "target_table"]].drop_duplicates().values.tolist()
    all_targets = [t for _, t in tables]

    def stats(s, t):
        d = table_rows[(table_rows["source_table"] == s) & (table_rows["target_table"] == t)]
        f = d[d["status"].isin(FAIL_STATUSES)]
        crit = int((f["severity"] == "Critical").sum())
        return d, {"checks": len(d), "passed": int((d["status"] == "PASS").sum()),
                   "failed": len(f), "critical": crit, "major": int((f["severity"] == "Major").sum()),
                   "warn": int((d["status"] == "WARN").sum()),
                   "excluded_failed": int(_excl(f).sum()),
                   "result": table_verdict(d)}

    per_table = []
    for s, t in tables:
        d, st = stats(s, t)
        per_table.append((s, t, d, st))
    per_table.sort(key=lambda x: (-x[3]["failed"], -x[3]["critical"], short_name(x[1], all_targets)))
    n_ready = sum(1 for *_, st in per_table if st["result"] == READY)
    n_ready_x = sum(1 for *_, st in per_table if st["result"] == READY_EXCL)
    n_not = len(per_table) - n_ready - n_ready_x
    overall = OVERALL[NOT_READY if n_not else (READY_EXCL if n_ready_x else READY)]

    # ---- styles
    f_base, f_bold = Font(name=FONT, size=10), Font(name=FONT, size=10, bold=True)
    f_title, f_head = Font(name=FONT, size=14, bold=True), Font(name=FONT, size=10, bold=True, color="FFFFFF")
    f_section = Font(name=FONT, size=11, bold=True, color="305496")
    f_false = Font(name=FONT, size=10, italic=True, color="808080")
    head_fill, label_fill = PatternFill("solid", fgColor="305496"), PatternFill("solid", fgColor=GREY)
    thin = Side(style="thin", color="D9D9D9")
    box = Border(left=thin, right=thin, top=thin, bottom=thin)
    wrap_top = Alignment(wrap_text=True, vertical="top")

    wb = Workbook()
    wb.remove(wb.active)

    def put(ws, r, c, v, font=None, fill=None, color_by_value=False):
        cell = ws.cell(r, c, v)
        cell.font = font or (f_false if v is False else f_base)
        cell.alignment = wrap_top
        if fill:
            cell.fill = fill
        if color_by_value and isinstance(v, str) and CELL_COLOR.get(v):
            cell.fill = PatternFill("solid", fgColor=CELL_COLOR[v])
        return cell

    def kv_block(ws, r, title, items):
        put(ws, r, 1, title, f_section)
        r += 1
        for k, v in items:
            put(ws, r, 1, k, f_bold, label_fill).border = box
            c = put(ws, r, 2, v, color_by_value=True)
            c.border = box
            r += 1
        return r + 1

    def grid(ws, r, headers, rows, status_cols=()):
        for i, h in enumerate(headers, 1):
            c = put(ws, r, i, h, f_head, head_fill)
            c.border = box
        first = r + 1
        for row in rows:
            r += 1
            for i, v in enumerate(row, 1):
                c = put(ws, r, i, v, color_by_value=(i - 1) in status_cols)
                c.border = box
        if rows:
            ws.auto_filter.ref = f"A{first - 1}:{get_column_letter(len(headers))}{r}"
        return r + 2, first

    def metadata_items(target=None, d=None, st=None):
        src_tbls = sorted({s for s, *_ in per_table}) if target is None else None
        items = []
        if target is None:
            items += [("Overall result", overall),
                      ("Run time (UTC)", run_meta.get("run_ts")),
                      ("Validation mode", "Local (same workspace)" if not online else "Online (Azure to GCP)"),
                      ("Pipeline", cfg("pipeline")), ("Layer", cfg("layer")), ("Load type", cfg("load_type")),
                      (f"{src} schema", ", ".join(sorted({schema_of(s) for s in src_tbls}))),
                      (f"{tgt} schema", ", ".join(sorted({schema_of(t) for t in all_targets}))),
                      ("Tables compared", len(per_table)),
                      ("Tables ready", n_ready), ("Tables ready with excluded-column failures", n_ready_x),
                      ("Tables not ready", n_not),
                      ("Excluded columns (checked, not blocking)", ", ".join(report_meta.get("exclude_columns") or []) or None),
                      ("Checks run", int(len(table_rows))),
                      ("Checks passed", int((table_rows["status"] == "PASS").sum())),
                      ("Checks failed", int(table_rows["status"].isin(FAIL_STATUSES).sum())),
                      ("Checks on excluded columns", int(_excl(table_rows).sum())),
                      ("Failed checks on excluded columns",
                       int((_excl(table_rows) & table_rows["status"].isin(FAIL_STATUSES)).sum()))]
        else:
            s = d["source_table"].iloc[0]
            items += [("Result", st["result"]),
                      (f"{src} table", s), (f"{tgt} table", target),
                      ("Run time (UTC)", run_meta.get("run_ts")),
                      ("Validation mode", "Local (same workspace)" if not online else "Online (Azure to GCP)"),
                      ("Pipeline", cfg("pipeline", target)), ("Layer", cfg("layer", target)),
                      ("Load type", cfg("load_type", target)),
                      ("Scope filter", d["scope_filter"].iloc[0] or "Full table"),
                      ("Excluded columns (checked, not blocking)",
                       ", ".join(((report_meta.get("tables") or {}).get(target, {}).get("exclude_columns")
                                  or report_meta.get("exclude_columns") or [])) or None),
                      ("Checks run", st["checks"]), ("Checks passed", st["passed"]),
                      ("Checks failed", st["failed"]),
                      ("Critical failures", st["critical"]), ("Major failures", st["major"]),
                      ("Duration (s)", d["table_duration_s"].iloc[0])]
        items += [("Run by (user ID)", None if sp_used else user),
                  ("Service principal used for validation", "Yes" if sp_used else "No"),
                  ("Service principal ID", user if sp_used else None),
                  (f"{src} access identity (online mode)", report_meta.get("source_identity") if online else None),
                  (f"{tgt} access identity (online mode)", report_meta.get("target_identity") if online else None),
                  (f"{src} endpoint (online mode)", run_meta.get("endpoint") if online else None)]
        return items

    # ---- Overview
    ws = wb.create_sheet("Overview")
    put(ws, 1, 1, "Data validation report", f_title)
    r = kv_block(ws, 3, "Run details", metadata_items())
    put(ws, r, 1, "Summary", f_section)
    r += 1
    lines = plain_summary(res, table_rows)
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=8)
    put(ws, r, 1, "\n".join("• " + x for x in lines), f_bold)
    for col in range(1, 9):                                 # one bordered box across the merged range
        ws.cell(r, col).border = box
    ws.row_dimensions[r].height = 15 * len(lines) + 8
    r += 2
    put(ws, r, 1, "Exclusions (checked, do not block sign-off)", f_section)
    patterns = list(report_meta.get("exclude_columns") or [])
    for tcfg in (report_meta.get("tables") or {}).values():
        for ptn in tcfg.get("exclude_columns") or []:
            if ptn not in patterns:
                patterns.append(ptn)
    ex_rows = table_rows[_excl(table_rows) & table_rows["column"].astype(bool)]
    if patterns:
        erows = []
        for ptn in patterns:
            hit = ex_rows[[fnmatch.fnmatchcase(str(c).lower(), str(ptn).lower()) for c in ex_rows["column"]]]
            erows.append([ptn, ", ".join(sorted(hit["column"].unique())) or "No matching column",
                          int(hit["target_table"].nunique()), len(hit),
                          int(hit["status"].isin(FAIL_STATUSES).sum())])
        fp = table_rows[_excl(table_rows) & (table_rows["check"] == "row_hash_sum")]
        if len(fp):     # full fingerprint is counted with the exclusions when the core fingerprint decides
            erows.append(["(all-column content fingerprint)", "Decided by the fingerprint without excluded columns",
                          int(fp["target_table"].nunique()), len(fp), int(fp["status"].isin(FAIL_STATUSES).sum())])
        if len(erows) > 1:
            erows.append(["Total", None, int(ex_rows["target_table"].nunique()) if len(ex_rows) else 0,
                          sum(x[3] for x in erows), sum(x[4] for x in erows)])
        r, _ = grid(ws, r + 1, ["Excluded pattern", "Matched columns", "Tables", "Checks run", "Checks failed"],
                    erows)
        ws.auto_filter.ref = None
    else:
        put(ws, r + 1, 1, "None configured: every failure counts towards the verdict.")
        r += 3
    put(ws, r, 1, "Results by table (most failures first)", f_section)
    sheet_of, title_of = {}, {}
    used = {"overview", "all failures", "tests carried out"}
    for s, t, d, st in per_table:
        full = re.sub(r"[\[\]:*?/\\]", "_", short_name(t, all_targets)) or "table"
        base = full if len(full) <= 31 else full[:30] + "…"      # Excel limits tab names to 31 characters
        name, i = base, 2
        while name.lower() in used:
            name, i = f"{base[:27]}_{i}", i + 1
        used.add(name.lower())
        sheet_of[(s, t)], title_of[(s, t)] = name, full
    rows = []
    for s, t, d, st in per_table:
        il = issue_lines(d, causes)
        rows.append([title_of[(s, t)], st["result"], st["failed"], st["critical"], st["major"], st["checks"],
                     "\n".join("• " + a for a, _ in il) or "None",
                     "\n".join("• " + b for _, b in il) or None])
    r, first = grid(ws, r + 1, ["Table", "Result", "Failed checks", "Critical", "Major", "Checks run",
                                "Issues", "Confirmed cause"], rows, status_cols=(1,))
    for i, (s, t, d, st) in enumerate(per_table):
        ws.cell(first + i, 1).hyperlink = f"#'{sheet_of[(s, t)]}'!A1"
        ws.cell(first + i, 1).font = Font(name=FONT, size=10, color="0563C1", underline="single")
    put(ws, r, 1, "Notes", f_section)
    put(ws, r + 1, 1, "FALSE = not captured in this run (supplied in the validation config). "
                      "Empty = not applicable to this validation mode. "
                      "Confirmed cause = backed by evidence (drift report, spec/model/code line, drill-down "
                      "result, or follows directly from the checks); otherwise \"Not confirmed yet\". "
                      "Ready with excluded-column failures = every check passes except on columns listed in "
                      "exclude_columns; those are still checked and shown, but do not block sign-off.", f_false)
    ws.merge_cells(start_row=r + 1, start_column=1, end_row=r + 1, end_column=8)
    for col, w in zip("ABCDEFGH", (38, 58, 14, 10, 10, 12, 80, 70)):
        ws.column_dimensions[col].width = w

    # ---- All failures
    ws = wb.create_sheet("All failures")
    rows = []
    for s, t, d, st in per_table:
        f = d[d["status"].isin(FAIL_STATUSES)].copy()
        f["_k"] = list(zip(f["severity"].map(SEV_RANK).fillna(9), f["check"].map(CHECK_ORDER).fillna(99),
                           f["column"].fillna("")))
        for _, x in f.sort_values("_k", kind="stable").iterrows():
            rows.append([title_of[(s, t)], RESULT_LABEL.get(x["status"], x["status"]),
                         CHECK_LABEL.get(x["check"], x["check"]),
                         x["column"] or ("(whole table)" if x["segment"] in ("(table)", None, "") else x["segment"]),
                         _shown(x["source_value"]), _shown(x["target_value"]), x["severity"],
                         "; ".join(v for v in (EXCL_NOTE if x.get("excluded") else "", x["details"] or "") if v) or None])
    grid(ws, 1, ["Table", "Result", "Check", "Column", f"{src} value", f"{tgt} value", "Severity", "Note"],
         rows, status_cols=(1,))
    for col, w in zip("ABCDEFGH", (30, 24, 30, 34, 26, 26, 10, 40)):
        ws.column_dimensions[col].width = w

    # ---- Tests carried out
    ws = wb.create_sheet("Tests carried out")
    put(ws, 1, 1, "Tests carried out", f_title)
    exm = _excl(table_rows)
    trows = []
    for chk, grp, what, applies in TEST_INFO:
        d = table_rows[table_rows["check"] == chk]
        if not len(d):
            continue
        fl = d["status"].isin(FAIL_STATUSES)
        trows.append([CHECK_LABEL.get(chk, chk), grp, what, applies, SEVERITY_OF.get(chk, "Major"),
                      len(d), int((d["status"] == "PASS").sum()), int(fl.sum()),
                      int((d["status"] == "WARN").sum()), int((fl & exm.loc[d.index]).sum())])
    tot = ["Total", None, None, None, None, len(table_rows), int((table_rows["status"] == "PASS").sum()),
           int(table_rows["status"].isin(FAIL_STATUSES).sum()), int((table_rows["status"] == "WARN").sum()),
           int((table_rows["status"].isin(FAIL_STATUSES) & exm).sum())]
    r, first = grid(ws, 3, ["Test", "Group", "What it checks", "Applies to", "Severity", "Run", "Passed",
                            "Failed", "Accepted differences", "Failed on excluded columns"], trows + [tot])
    for c in range(1, 11):
        ws.cell(first + len(trows), c).font = f_bold
    for col, w in zip("ABCDEFGHIJ", (34, 12, 60, 34, 10, 8, 8, 8, 12, 14)):
        ws.column_dimensions[col].width = w

    # ---- per table
    for s, t, d, st in per_table:
        ws = wb.create_sheet(sheet_of[(s, t)])
        put(ws, 1, 1, title_of[(s, t)], f_title)
        r = kv_block(ws, 3, "Table details", metadata_items(t, d, st))
        put(ws, r, 1, "Issues", f_section)
        r, _ = grid(ws, r + 1, ["Issue", "Confirmed cause"],
                    [[a, b] for a, b in issue_lines(d, causes)] or [["None", None]])
        ws.auto_filter.ref = None
        x = d.copy()
        x["_k"] = list(zip(x["status"].map(STATUS_RANK).fillna(9), x["severity"].map(SEV_RANK).fillna(9),
                           x["check"].map(CHECK_ORDER).fillna(99), x["column"].fillna("")))
        x = x.sort_values("_k", kind="stable")
        rows = [[RESULT_LABEL.get(v["status"], v["status"]), CHECK_LABEL.get(v["check"], v["check"]),
                 v["column"] or ("(whole table)" if v["segment"] in ("(table)", None, "") else v["segment"]),
                 _shown(v["source_value"]), _shown(v["target_value"]), v["severity"],
                 "; ".join(z for z in (EXCL_NOTE if v.get("excluded") else "", v["details"] or "") if z) or None]
                for _, v in x.iterrows()]
        put(ws, r, 1, "Checks (failures first)", f_section)
        r2, first = grid(ws, r + 1, ["Result", "Check", "Column", f"{src} value", f"{tgt} value",
                                     "Severity", "Note"], rows, status_cols=(0,))
        for col, w in zip("ABCDEFG", (40, 58, 34, 26, 26, 10, 40)):
            ws.column_dimensions[col].width = w

    for sh in wb.worksheets:                                   # print/PDF: landscape, one page wide
        sh.sheet_view.showGridLines = False                    # only the bordered text cells show lines
        sh.page_setup.orientation = "landscape"
        sh.page_setup.fitToWidth, sh.page_setup.fitToHeight = 1, 0
        sh.sheet_properties.pageSetUpPr.fitToPage = True
    tmp = f"/tmp/validation_report_{os.getpid()}.xlsx"
    wb.save(tmp)
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    shutil.copy(tmp, out_path)
    os.remove(tmp)
    return out_path


# ------------------------------------------------------------------ readable markdown summary
def export_markdown(res, out_path, run_meta, side_names=("Reference", "Rebuilt"), report_meta=None,
                    root_cause=None):
    """run_summary.md: the Overview of the workbook in plain language (same facts, same order)."""
    report_meta = report_meta or {}
    causes = confirmed_causes(root_cause)
    src, tgt = side_names
    table_rows = res[res["check"] != "mapping_completeness"].copy()
    tables = table_rows[["source_table", "target_table"]].drop_duplicates().values.tolist()
    all_targets = [t for _, t in tables]
    per = []
    for s_, t_ in tables:
        d = table_rows[(table_rows["source_table"] == s_) & (table_rows["target_table"] == t_)]
        f = d[d["status"].isin(FAIL_STATUSES)]
        per.append((s_, t_, d, table_verdict(d), len(f)))
    per.sort(key=lambda x: (-x[4], short_name(x[1], all_targets)))
    counts = {v: sum(1 for p in per if p[3] == v) for v in (READY, READY_EXCL, NOT_READY)}
    overall = OVERALL[NOT_READY if counts[NOT_READY] else (READY_EXCL if counts[READY_EXCL] else READY)]
    mode = (run_meta.get("mode") or "local").lower()
    user = run_meta.get("executed_by") or ""
    sp = is_service_principal(user)

    def val(v):
        return "not captured" if v in (None, "", False) else str(v)
    md = [f"# Data validation summary: {overall}", "",
          f"- **Run time (UTC):** {run_meta.get('run_ts') or ''}",
          f"- **Validation mode:** {'Local (same workspace)' if mode != 'azure' else 'Online (Azure to GCP)'}",
          f"- **Pipeline / layer / load type:** {val(report_meta.get('pipeline'))} / "
          f"{val(report_meta.get('layer'))} / {val(report_meta.get('load_type'))}",
          f"- **Run by:** {'service principal ' + user if sp else user} "
          f"(service principal used: {'yes' if sp else 'no'})",
          f"- **Tables:** {len(per)} compared: {counts[READY]} ready, {counts[READY_EXCL]} ready with "
          f"excluded-column failures, {counts[NOT_READY]} not ready",
          f"- **Checks:** {len(table_rows)} run, {int((table_rows['status'] == 'PASS').sum())} passed, "
          f"{int(table_rows['status'].isin(FAIL_STATUSES).sum())} failed"]
    if report_meta.get("exclude_columns"):
        md.append(f"- **Excluded columns (checked, not blocking):** {', '.join(report_meta['exclude_columns'])}")
    md += ["", "## Summary", ""] + [f"- {x}" for x in plain_summary(res, table_rows)]
    md += ["", "## Results by table (most failures first)", ""]
    for s_, t_, d, verdict, nfail in per:
        md += [f"### {short_name(t_, all_targets)}: {verdict}", "",
               f"{nfail} failed check(s). {src}: `` {s_} ``  ", f"{tgt}: `` {t_} ``", ""]
        il = issue_lines(d, causes)
        if il:
            md += ["| Issue | Confirmed cause |", "|---|---|"]
            md += [f"| {a.replace('|', '/')} | {b.replace('|', '/')} |" for a, b in il]
        else:
            md.append("No issues.")
        md.append("")
    md += ["Details per check are in validation_report.xlsx; explanations of each difference are in "
           "root_cause.md when root cause has been run.", ""]
    with open(out_path, "w") as fh:
        fh.write("\n".join(md))
    return out_path


# ------------------------------------------------------------------ helpers used by the notebook / root cause
def report_meta_from_config(config):
    """pipeline / layer / load_type (global or per table entry) and online-mode access identities."""
    config = config or {}
    meta = {k: config.get(k) for k in ("pipeline", "layer", "load_type", "source_identity", "target_identity",
                                       "exclude_columns")}
    per = {}
    for t in config.get("tables") or []:
        tgt = t.get("target_table") or t.get("gcp_table")
        vals = {k: t[k] for k in ("pipeline", "layer", "load_type", "exclude_columns") if t.get(k) not in (None, "")}
        if tgt and vals:
            per[tgt] = vals
    meta["tables"] = per
    if config.get("exclude_columns") is None:          # same default as the validation itself
        from validation_lib import DEFAULT_EXCLUDE_COLUMNS
        meta["exclude_columns"] = list(DEFAULT_EXCLUDE_COLUMNS)
    return meta


def rebuild_from_run_dir(run_dir, root_cause=None, out_name="validation_report.xlsx"):
    """Re-create the workbook from a run folder's JSON (used after root cause, so confirmed causes appear)."""
    import json
    rd = run_dir.rstrip("/")
    res = pd.DataFrame(json.load(open(f"{rd}/results.json")))
    summary = json.load(open(f"{rd}/summary.json"))
    config = json.load(open(f"{rd}/config.json")) if os.path.exists(f"{rd}/config.json") else {}
    if root_cause is None and os.path.exists(f"{rd}/root_cause.json"):
        root_cause = json.load(open(f"{rd}/root_cause.json"))
    mode = summary.get("mode") or config.get("mode") or "local"
    sides = tuple(summary.get("side_names") or config.get("side_names") or
                  (("Azure", "GCP") if mode == "azure" else ("Reference", "Rebuilt")))
    run_meta = {"run_ts": summary.get("run_ts"), "executed_by": summary.get("executed_by"),
                "mode": mode, "endpoint": summary.get("endpoint")}
    meta = report_meta_from_config(config)
    export_markdown(res, f"{rd}/run_summary.md", run_meta, sides, meta, root_cause)
    return export_report(res, f"{rd}/{out_name}", run_meta, sides, meta, root_cause)
