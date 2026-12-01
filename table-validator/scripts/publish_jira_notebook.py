# Databricks notebook source
# MAGIC %md
# MAGIC # table-validator - publish to Jira for sign-off
# MAGIC
# MAGIC Turns a validation run into a Jira **story** that stakeholders approve. Reads `<run_dir>/summary.json`,
# MAGIC `issues.json` and (if present) `root_cause.md`; attaches the Excel report and evidence files.
# MAGIC
# MAGIC **Gate:** only a run whose verdict is `READY FOR SIGN-OFF` (with or without excluded-column failures) is published, unless `allow_not_ready=true`
# MAGIC (then the story says NOT READY and lists the open issues). WARN rows are listed as accepted differences.
# MAGIC
# MAGIC **Safe by default:** `dry_run=true` only writes `<run_dir>/jira_payload.json` for preview.
# MAGIC Re-running for the same run adds a comment to the existing story instead of creating a duplicate.
# MAGIC
# MAGIC **Secrets** (scope in the `secret_scope` widget): `jira-url` (e.g. https://<site>.atlassian.net),
# MAGIC `jira-user` (email, Cloud only) and `jira-token` (API token for Cloud, personal access token for
# MAGIC Server/Data Center).

# COMMAND ----------

dbutils.widgets.text("run_dir", "", "Validation run folder")
dbutils.widgets.text("secret_scope", "jira", "Secret scope")
dbutils.widgets.dropdown("deployment", "cloud", ["cloud", "server"], "Jira Cloud or Server/DC")
dbutils.widgets.text("project_key", "", "Project key (e.g. NUC)")
dbutils.widgets.text("issue_type", "Story", "Issue type")
dbutils.widgets.text("labels", "data-validation,migration-signoff", "Labels (comma separated)")
dbutils.widgets.text("epic_or_parent", "", "Parent / epic key (optional)")
dbutils.widgets.text("assignee", "", "Assignee accountId (Cloud) or username (Server), optional")
dbutils.widgets.text("approvers", "", "Approvers to name in the story (optional, comma separated)")
dbutils.widgets.text("title_prefix", "Data validation sign-off", "Summary prefix")
dbutils.widgets.dropdown("allow_not_ready", "false", ["true", "false"], "Publish even if NOT READY")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"], "Dry run (preview only)")

import base64, json, os
import requests

W = {k: dbutils.widgets.get(k).strip() for k in
     ["run_dir", "secret_scope", "deployment", "project_key", "issue_type", "labels", "epic_or_parent",
      "assignee", "approvers", "title_prefix", "allow_not_ready", "dry_run"]}
RUN_DIR = W["run_dir"].rstrip("/")
if not RUN_DIR or not W["project_key"]:
    raise ValueError("Set run_dir and project_key")
DRY = W["dry_run"] == "true"

summary = json.load(open(f"{RUN_DIR}/summary.json"))
issues = json.load(open(f"{RUN_DIR}/issues.json"))
config = json.load(open(f"{RUN_DIR}/config.json")) if os.path.exists(f"{RUN_DIR}/config.json") else {}
root_cause_md = open(f"{RUN_DIR}/root_cause.md").read() if os.path.exists(f"{RUN_DIR}/root_cause.md") else ""
verdict = summary.get("overall_verdict", "")
ready = verdict.startswith("READY FOR SIGN-OFF")   # incl. "... WITH EXCLUDED-COLUMN FAILURES"
if not ready and W["allow_not_ready"] != "true":
    dbutils.notebook.exit(json.dumps({"published": False, "reason": f"verdict is {verdict}; set allow_not_ready=true to publish anyway"}))

# COMMAND ----------

side = summary.get("side_names") or ["Source", "Target"]
pairs = summary.get("tables") or []
warns = [i for i in issues if i.get("status") == "WARN"]
blocking = [i for i in issues if i.get("status") != "WARN"]


def cell(v):
    return str(v if v not in (None, "") else "-").replace("|", "/").replace("\n", " ")[:120]


lines = [
    "h2. Validation result",
    f"*Verdict:* {verdict}",
    f"*Run:* {summary.get('run_id')} at {summary.get('run_ts')} UTC by {summary.get('executed_by')} (mode: {summary.get('mode')})",
    f"*Checks:* {summary.get('total_checks')} run, {summary.get('not_pass')} not PASS "
    f"({len(warns)} accepted WARN, {len(blocking)} other)",
    "",
    f"|| {side[0]} table || {side[1]} table || Verdict || Critical issues ||",
]
for p in pairs:
    lines.append(f"| {cell(p.get('source_table'))} | {cell(p.get('target_table'))} | {cell(p.get('verdict'))} "
                 f"| {cell(p.get('critical_issues'))} |")
lines += ["", "h2. What was checked",
          "Existence, columns and data types, row counts (per partition when configured), an order-independent "
          "hash of every row's content, per-column nulls / min / max / sums / distinct counts, and key "
          "duplicates / nulls. Both sides run the same SQL; only metrics are compared."]
if warns:
    lines += ["", "h2. Accepted differences (WARN) - please confirm",
              f"|| Check || Column || {side[0]} || {side[1]} || Note ||"]
    lines += [f"| {cell(i['check'])} | {cell(i.get('column'))} | {cell(i.get('source_value'))} | "
              f"{cell(i.get('target_value'))} | {cell(i.get('details'))} |" for i in warns[:50]]
if blocking:
    lines += ["", "h2. Open issues (not signed off)",
              f"|| Check || Column || {side[0]} || {side[1]} || Status ||"]
    lines += [f"| {cell(i['check'])} | {cell(i.get('column'))} | {cell(i.get('source_value'))} | "
              f"{cell(i.get('target_value'))} | {cell(i.get('status'))} |" for i in blocking[:50]]
if root_cause_md:
    lines += ["", "h2. Root cause / fixes applied", "See attached root_cause.md for evidence per issue."]
approvers = [a.strip() for a in W["approvers"].split(",") if a.strip()]
lines += ["", "h2. Acceptance criteria",
          f"* The target table matches the reference table on every Critical check (verdict {verdict}).",
          "* Each accepted difference (WARN) above is confirmed as intended.",
          "* Evidence (attached report and JSON) has been reviewed.",
          "", "h2. Approval",
          ("Approvers: " + ", ".join(approvers)) if approvers else "Approvers: (assign in Jira)",
          "Approve by moving this story to the approved state of your workflow, or comment with any objection.",
          "", "h2. Evidence",
          f"Run folder: {{{{{RUN_DIR}}}}}",
          "Attached: validation_report.xlsx, summary.json, issues.json" + (", root_cause.md" if root_cause_md else "")]
description = "\n".join(lines)

target_names = ", ".join(p.get("target_table", "") for p in pairs)[:150]
status_word = ("PASS" if verdict == "READY FOR SIGN-OFF" else "PASS WITH EXCLUDED-COLUMN FAILURES") if ready else "NOT READY"
fields = {
    "project": {"key": W["project_key"]},
    "issuetype": {"name": W["issue_type"]},
    "summary": f"{W['title_prefix']}: {status_word} - {target_names}"[:250],
    "description": description,
    "labels": [l.strip().replace(" ", "-") for l in W["labels"].split(",") if l.strip()]
              + (["validation-pass"] if ready else ["validation-not-ready"]),
}
if W["epic_or_parent"]:
    fields["parent"] = {"key": W["epic_or_parent"]}
if W["assignee"]:
    fields["assignee"] = {"accountId": W["assignee"]} if W["deployment"] == "cloud" else {"name": W["assignee"]}

payload = {"fields": fields}
with open(f"{RUN_DIR}/jira_payload.json", "w") as f:
    json.dump(payload, f, indent=2)
print(description)
print(f"\npayload written to {RUN_DIR}/jira_payload.json")

# COMMAND ----------

if DRY:
    dbutils.notebook.exit(json.dumps({"published": False, "dry_run": True, "payload": f"{RUN_DIR}/jira_payload.json"}))

scope = W["secret_scope"]
base = dbutils.secrets.get(scope, "jira-url").rstrip("/")
token = dbutils.secrets.get(scope, "jira-token")
if W["deployment"] == "cloud":
    user = dbutils.secrets.get(scope, "jira-user")
    auth = {"Authorization": "Basic " + base64.b64encode(f"{user}:{token}".encode()).decode()}
else:
    auth = {"Authorization": f"Bearer {token}"}
H = {**auth, "Accept": "application/json", "Content-Type": "application/json"}

state_path = f"{RUN_DIR}/jira.json"
existing = json.load(open(state_path)) if os.path.exists(state_path) else None

if existing:  # same run already published: comment instead of duplicating
    key = existing["key"]
    r = requests.post(f"{base}/rest/api/2/issue/{key}/comment", headers=H, timeout=60,
                      json={"body": f"Re-published validation run {summary.get('run_id')}: {verdict}"})
    r.raise_for_status()
else:
    r = requests.post(f"{base}/rest/api/2/issue", headers=H, json=payload, timeout=60)
    if r.status_code >= 400:
        raise RuntimeError(f"Jira create failed {r.status_code}: {r.text[:800]}")
    key = r.json()["key"]

# attachments
sent = []
for name in ["validation_report.xlsx", "summary.json", "issues.json", "root_cause.md", "drilldown_results.json"]:
    p = f"{RUN_DIR}/{name}"
    if os.path.exists(p):
        with open(p, "rb") as fh:
            ra = requests.post(f"{base}/rest/api/2/issue/{key}/attachments", timeout=120,
                               headers={**auth, "X-Atlassian-Token": "no-check"}, files={"file": (name, fh)})
        if ra.status_code < 300:
            sent.append(name)
        else:
            print(f"attachment {name} failed: {ra.status_code} {ra.text[:200]}")

url = f"{base}/browse/{key}"
with open(state_path, "w") as f:
    json.dump({"key": key, "url": url, "run_id": summary.get("run_id"), "verdict": verdict}, f, indent=2)
print(f"{'Updated' if existing else 'Created'} {key}: {url}  (attached: {', '.join(sent) or 'none'})")
dbutils.notebook.exit(json.dumps({"published": True, "key": key, "url": url, "attached": sent}))
