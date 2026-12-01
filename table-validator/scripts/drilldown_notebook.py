# Databricks notebook source
# MAGIC %md
# MAGIC # table-validator - drill-down
# MAGIC
# MAGIC Runs the follow-up queries that `root_cause.py` wrote to `<run_dir>/drilldown.json` and saves the
# MAGIC answers to `<run_dir>/drilldown_results.json`. Read-only: every query is a SELECT.
# MAGIC
# MAGIC - `per_side_compare` queries (column fingerprints) run once per side; in `azure` mode the source side
# MAGIC   goes to the Azure warehouse, so only hashes cross clouds.
# MAGIC - `single` queries (key diffs, sample rows) join both tables and therefore run only in `local` mode.

# COMMAND ----------

# MAGIC %pip install -q databricks-sql-connector

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("run_dir", "", "Validation run folder")
import json

RUN_DIR = dbutils.widgets.get("run_dir").strip().rstrip("/")
if not RUN_DIR:
    raise ValueError("Set the run_dir widget to the validation run folder")
with open(f"{RUN_DIR}/drilldown.json") as f:
    DD = json.load(f)
MODE = DD.get("mode", "local")
spark.sql("SET TIME ZONE 'UTC'")


def run_local(query):
    return spark.sql(query).toPandas()


_az = {"conn": None}


def run_azure(query):
    if _az["conn"] is None:
        from databricks import sql as dbsql
        scope = DD["secret_scope"]
        host = dbutils.secrets.get(scope, "azure-host").replace("https://", "").rstrip("/")
        _az["conn"] = dbsql.connect(server_hostname=host,
                                    http_path=dbutils.secrets.get(scope, "azure-http-path"),
                                    access_token=dbutils.secrets.get(scope, "azure-token"))
        with _az["conn"].cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
    with _az["conn"].cursor() as cur:
        cur.execute(query)
        return cur.fetchall_arrow().to_pandas()


run_source = run_azure if MODE == "azure" else run_local

# COMMAND ----------

out = {}
for qd in DD.get("queries", []):
    try:
        if qd["kind"] == "per_side_compare":
            s = run_source(qd["sql_source"]).astype(str).iloc[0].to_dict()
            t = run_local(qd["sql_target"]).astype(str).iloc[0].to_dict()
            out[qd["id"]] = {"source": s, "target": t,
                             "differs": sorted(c for c in s if s[c] != t.get(c))}
        elif qd["kind"] == "single":
            if MODE != "local":
                out[qd["id"]] = {"skipped": "cross-cloud join not possible; use column_fingerprint"}
                continue
            out[qd["id"]] = run_local(qd["sql"]).astype(str).to_dict("records")
        print("ok  ", qd["id"])
    except Exception as e:  # keep going; one failed probe should not hide the others
        out[qd["id"]] = {"error": f"{type(e).__name__}: {str(e)[:300]}"}
        print("FAIL", qd["id"], str(e)[:120])
if _az["conn"] is not None:
    _az["conn"].close()

with open(f"{RUN_DIR}/drilldown_results.json", "w") as f:
    json.dump(out, f, indent=2, default=str)
print(f"wrote {RUN_DIR}/drilldown_results.json ({len(out)} results)")
dbutils.notebook.exit(json.dumps({"drilldown_results": f"{RUN_DIR}/drilldown_results.json"}))
