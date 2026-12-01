# Databricks notebook source
# MAGIC %md
# MAGIC # table-validator - run a validation
# MAGIC
# MAGIC Runs every check for the table pairs in a config JSON and writes `results.json`, `issues.json`,
# MAGIC `summary.json` (+ optional Excel) into a new `run_<timestamp>` folder. Runs with **your** workspace
# MAGIC auth, which is why the Genie Code skill triggers this notebook instead of querying from its sandbox.
# MAGIC
# MAGIC **Modes** (`"mode"` in the config):
# MAGIC - `local` - source and target are both in this workspace (same or different catalogs/schemas).
# MAGIC - `azure` - source is the Azure (Hive metastore) SQL warehouse, reached with the secret scope keys
# MAGIC   `azure-host`, `azure-http-path`, `azure-token`; target is this (GCP) workspace.

# COMMAND ----------

# MAGIC %pip install -q databricks-sql-connector openpyxl

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("config_path", "", "Config JSON (workspace path)")
dbutils.widgets.text("output_dir", "", "Output folder (blank = from config)")
dbutils.widgets.dropdown("export_excel", "true", ["true", "false"], "Write Excel report")

import json, os, sys

config_path = dbutils.widgets.get("config_path").strip()
if not config_path:
    raise ValueError("Set the config_path widget to the validation config JSON")
with open(config_path) as f:
    CONFIG = json.load(f)

# validation_lib.py sits next to this notebook
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
SCRIPTS_DIR = os.path.dirname(nb_path if nb_path.startswith("/Workspace") else "/Workspace" + nb_path)
sys.path.insert(0, SCRIPTS_DIR)
import validation_lib as vl

MODE = (CONFIG.get("mode") or "local").lower()
OUT_ROOT = dbutils.widgets.get("output_dir").strip() or CONFIG.get("output_dir")
if not OUT_ROOT:
    raise ValueError("No output folder: set output_dir in the config or the widget")
SIDE_NAMES = tuple(CONFIG.get("side_names") or (("Azure", "GCP") if MODE == "azure" else ("Reference", "Rebuilt")))
print(f"mode={MODE}  tables={len(CONFIG.get('tables') or [])}  out={OUT_ROOT}  lib={SCRIPTS_DIR}")

# COMMAND ----------

spark.sql(f"SET TIME ZONE '{vl.SESSION_TIMEZONE}'")


def run_local(query):
    return spark.sql(query).toPandas()


_az = {"conn": None}


def _azure_conn():
    if _az["conn"] is None:
        from databricks import sql as dbsql
        scope = CONFIG["secret_scope"]
        host = dbutils.secrets.get(scope, "azure-host").replace("https://", "").rstrip("/")
        _az["conn"] = dbsql.connect(server_hostname=host,
                                    http_path=dbutils.secrets.get(scope, "azure-http-path"),
                                    access_token=dbutils.secrets.get(scope, "azure-token"))
        with _az["conn"].cursor() as cur:
            cur.execute(f"SET TIME ZONE '{vl.SESSION_TIMEZONE}'")
    return _az["conn"]


def run_azure(query):
    with _azure_conn().cursor() as cur:
        cur.execute(query)
        return cur.fetchall_arrow().to_pandas()


if MODE == "azure":
    run_source, run_target = run_azure, run_local
    endpoint = CONFIG.get("endpoint_label") or "azure-sql-warehouse"
elif MODE == "local":
    run_source = run_target = run_local
    endpoint = CONFIG.get("endpoint_label") or "local"
else:
    raise ValueError(f"mode must be 'local' or 'azure', got {MODE!r}")

# COMMAND ----------

executed_by = spark.sql("SELECT current_user()").first()[0]
v = vl.Validator(run_source, run_target,
                 {"tables": CONFIG.get("tables"),
                  "allowed_type_changes": CONFIG.get("allowed_type_changes", [["int", "bigint"]]),
                  "scope_databases": CONFIG.get("scope_databases") or [],
                  "exclude_columns": vl.resolve_exclusions(CONFIG),
                  "endpoint_label": endpoint},
                 executed_by=executed_by)
try:
    res = v.run_all()
finally:
    if _az["conn"] is not None:
        _az["conn"].close()

# COMMAND ----------

run_meta = {"run_id": v.run_id, "run_ts": v.run_ts.strftime("%Y-%m-%d %H:%M:%S"),
            "executed_by": executed_by, "mode": MODE, "endpoint": endpoint,
            "side_names": list(SIDE_NAMES), "config_path": config_path}
out_dir = f"{OUT_ROOT.rstrip('/')}/run_{v.run_ts:%Y%m%d_%H%M%S}"
summary_doc = vl.write_json_outputs(res, out_dir, run_meta, CONFIG)

if dbutils.widgets.get("export_excel") == "true" and len(res):
    try:
        import report_excel as rx
        xlsx = rx.export_report(res, f"{out_dir}/validation_report.xlsx", run_meta, SIDE_NAMES,
                                rx.report_meta_from_config(CONFIG))
        summary_doc["paths"]["readable_summary"] = rx.export_markdown(
            res, f"{out_dir}/run_summary.md", run_meta, SIDE_NAMES, rx.report_meta_from_config(CONFIG))
        summary_doc["paths"]["excel"] = xlsx
        with open(f"{out_dir}/summary.json", "w") as f:
            json.dump(summary_doc, f, indent=2, default=str)
    except Exception as e:  # the report is a convenience; the JSON files are the contract
        print(f"Excel export skipped: {type(e).__name__}: {e}")

summary_df, overall = vl.build_summary(res)
print(f"Run {v.run_id} | {len(res)} checks | {overall}")
display(summary_df)
issues = vl.get_issues(res)
if len(issues):
    display(issues)
else:
    print("All checks passed.")
print("OUTPUT_DIR=" + out_dir)

# COMMAND ----------

dbutils.notebook.exit(json.dumps({"overall_verdict": overall, "output_dir": out_dir,
                                  "not_pass": summary_doc["not_pass"],
                                  "total_checks": summary_doc["total_checks"]}))
