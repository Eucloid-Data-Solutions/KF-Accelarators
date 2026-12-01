# Databricks notebook source
# MAGIC %md
# MAGIC # Spec-drift detector - hybrid SQL AI pass
# MAGIC Runs the deterministic checks, fans the transform judgments out through SQL ai_query,
# MAGIC writes the report, and leaves the unsure residue in `<workdir>/pending.json` for you (the
# MAGIC agent) to finish - then re-run to merge.
# MAGIC
# MAGIC All inputs and outputs live in the **workspace** (not `/tmp`), so the agent - a separate
# MAGIC context - can read them.

# COMMAND ----------
# MAGIC %pip install pandas odfpy pyyaml openpyxl databricks-sdk sqlglot
# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
dbutils.widgets.text("spec", "", "Spec file (workspace path)")
dbutils.widgets.text("repo", "", "Repo root(s), comma-separated (e.g. Ingestion + Security views)")
dbutils.widgets.text("scripts_dir", "", "Skill scripts/ dir (holds drift_detector.py)")
dbutils.widgets.text("workdir", "", "Workspace working dir (blank = /Workspace/Users/<you>/kf-drift-run)")
dbutils.widgets.text("endpoint", "databricks-claude-sonnet-4-5", "Serving endpoint")
dbutils.widgets.text("warehouse_id", "", "Serverless SQL warehouse ID")
dbutils.widgets.text("concurrency", "8", "Parallel SQL ai_query calls")
dbutils.widgets.text("campaign_template", "", "Output template override (optional)")

# COMMAND ----------
import os
import sys

from databricks.sdk import WorkspaceClient

workspace = WorkspaceClient()
workdir = dbutils.widgets.get("workdir").strip()
if not workdir:
    me = workspace.current_user.me().user_name
    workdir = f"/Workspace/Users/{me}/kf-drift-run"
os.makedirs(workdir, exist_ok=True)

repos = [r.strip() for r in dbutils.widgets.get("repo").split(",") if r.strip()]
scripts_dir = dbutils.widgets.get("scripts_dir").strip()
campaign_template = dbutils.widgets.get("campaign_template").strip()
if scripts_dir:
    sys.path.insert(0, scripts_dir)     # import the skill's drift_detector.py (a workspace FILE)
import drift_detector as dd
import build_review_notebook as review_notebook

# COMMAND ----------
# Part 1: deterministic + parallel SQL ai_query judging with the job's workspace identity.
run_args = [
    dbutils.widgets.get("spec"),
    *[a for r in repos for a in ("--repo", r)],         # one --repo per root
    "--ambient-workspace-auth",
    "--warehouse-id", dbutils.widgets.get("warehouse_id"),
    "--endpoint", dbutils.widgets.get("endpoint"),
    "--concurrency", dbutils.widgets.get("concurrency"),
    "--agent",                                          # emit the unsure residue for the agent
    "--out", os.path.join(workdir, "report.md"),
    "--cache", os.path.join(workdir, ".drift_cache.json"),
    "--pending", os.path.join(workdir, "pending.json"),
]
if campaign_template:
    run_args.extend(("--campaign-template", campaign_template))
rc = dd.main(run_args)
print("exit", rc, "| workdir:", workdir)
review_path = os.path.join(workdir, "report.review.html")
if os.path.exists(review_path):
    notebook_path = review_notebook.install_review_notebook(
        workdir=workdir,
        spec=dbutils.widgets.get("spec"),
        repos=repos,
        scripts_dir=scripts_dir,
        campaign_template=campaign_template,
    )
    print("review notebook:", notebook_path)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Now finish the residue (you, the agent)
# MAGIC SQL ai_query judged the bulk. `<workdir>/pending.json` holds only the residue it was unsure
# MAGIC about (typically primary-key / hash columns built via helper chains). All paths are in the
# MAGIC workspace, so you can read them.
# MAGIC
# MAGIC 1. Front-load the key-builders once:
# MAGIC    `python <scripts_dir>/drift_query.py grep "def add_(primary|foreign)_key" --repo <repo>`
# MAGIC    (repeat `--repo` per root to span e.g. the Ingestion and Security repos)
# MAGIC 2. Read the residue bounded:
# MAGIC    `python <scripts_dir>/drift_query.py --pending <workdir>/pending.json index`
# MAGIC    then `... item <key>`.
# MAGIC 3. Write your verdicts into `<workdir>/.drift_cache.json` (keyed by each item's `key`).
# MAGIC 4. Re-run the Part 1 cell above to merge - success is `pending.json` gone and the report
# MAGIC    header reading `report is complete`. Final outputs: `<workdir>/report.md` and
# MAGIC    the reconciled specs under `<workdir>/proposed/`.
