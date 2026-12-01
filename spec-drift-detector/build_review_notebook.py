# Databricks notebook source
#!/usr/bin/env python3
"""Create a Databricks notebook that reviews drift decisions and applies them."""

import argparse
import base64


_NOTEBOOK = r'''# Databricks notebook source
# MAGIC %md
# MAGIC # Review drift findings and generate the updated specification
# MAGIC Review the findings, choose a decision below, then select **Generate updated spec**.
# MAGIC Applying decisions reuses the drift detector's existing spec writer.

# COMMAND ----------
# MAGIC %pip install pandas odfpy pyyaml openpyxl databricks-sdk sqlglot ipywidgets

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
import json
import html as html_lib
import os
import re
import sys

DEFAULTS = __DEFAULTS__

for name, label in (
    ("workdir", "Drift workdir"),
    ("spec", "Original spec file or directory"),
    ("repo", "Code repos, comma-separated"),
    ("scripts_dir", "Drift skill scripts directory"),
    ("campaign_template", "Output template override, optional"),
    ("decisions_path", "Decisions JSON workspace path"),
    ("apply_existing_decisions", "Apply existing decisions file (true or false)"),
):
    try:
        dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, DEFAULTS[name], label)

workdir = dbutils.widgets.get("workdir").strip()
spec = dbutils.widgets.get("spec").strip()
repos = [value.strip() for value in dbutils.widgets.get("repo").split(",") if value.strip()]
scripts_dir = dbutils.widgets.get("scripts_dir").strip()
campaign_template = dbutils.widgets.get("campaign_template").strip()
decisions_path = dbutils.widgets.get("decisions_path").strip()

if scripts_dir and scripts_dir not in sys.path:
    sys.path.insert(0, scripts_dir)
import drift_detector as dd

# COMMAND ----------
document_manifest = os.path.join(workdir, "document.outputs.json")
directory_manifest = os.path.join(workdir, "directory.outputs.json")
mapping_manifest = document_manifest if os.path.exists(document_manifest) else directory_manifest
if os.path.exists(mapping_manifest):
    with open(mapping_manifest, encoding="utf-8") as handle:
        document_data = json.load(handle)
    relations = "".join(
        "<li>" + html_lib.escape(".".join(filter(None, (
            output["relation"]["catalog"], output["relation"]["schema"], output["relation"]["table"])))) + "</li>"
        for output in document_data["outputs"])
    displayHTML("<h3>Mapping document outputs</h3><ul>" + relations + "</ul>")
    review_data = {"items": document_data.get("review_items", []),
                   "fingerprint": document_data.get("review_fingerprint", ""),
                   "source_manifest_sha256": dd._sha256(mapping_manifest),
                   "spec": document_data.get("input", {}).get("path", workdir), "generated": ""}
else:
    review_html = os.path.join(workdir, "report.review.html")
    if not os.path.exists(review_html):
        raise FileNotFoundError(f"Review page not found: {review_html}")
    with open(review_html, encoding="utf-8") as handle:
        review_html_text = handle.read()
    match = re.search(r"const DATA = (\{.*?\});\nconst KEY", review_html_text, re.S)
    if not match:
        raise ValueError("Could not read review findings from report.review.html")
    review_data = json.loads(match.group(1))
    review_data["source_manifest_sha256"] = ""
    displayHTML("<h3>Review details</h3><p>Use the decision controls below to apply changes.</p>" +
                review_html_text)

# COMMAND ----------
def apply_decisions(payload=None):
    """Persist decisions and generate the reviewed layer-template specification."""
    if payload is None:
        with open(decisions_path, encoding="utf-8") as handle:
            payload = handle.read()
    if isinstance(payload, bytes):
        payload = payload.decode()
    decision_doc = json.loads(payload)
    if not isinstance(decision_doc.get("decisions"), dict):
        raise ValueError("decisions.json must contain a decisions object")

    os.makedirs(workdir, exist_ok=True)
    with open(decisions_path, "w", encoding="utf-8") as handle:
        json.dump(decision_doc, handle, indent=2)

    if os.path.exists(mapping_manifest):
        reviewed_manifest = os.path.join(workdir, "reviewed.outputs.json")
        output_doc = dd.apply_document_decisions(
            mapping_manifest, decision_doc, output_manifest=reviewed_manifest)
        manifest = output_doc["manifest"]
        outputs = [output["spec"] for output in output_doc["outputs"]]
    else:
        if not repos:
            raise ValueError("compatibility review requires at least one repository")
        reviewed_stem = os.path.join(workdir, "reviewed")
        args = [
            spec,
            *[part for repo in repos for part in ("--repo", repo)],
            "--compatibility-report",
            "--agent",
            "--apply", decisions_path,
            "--out", reviewed_stem,
            "--cache", os.path.join(workdir, ".drift_cache.json"),
            "--pending", os.path.join(workdir, "pending.json"),
        ]
        if campaign_template:
            args.extend(("--campaign-template", campaign_template))
        rc = dd.main(args)
        if rc:
            raise RuntimeError(f"drift apply failed with exit code {rc}")

        manifest = os.path.join(workdir, "reviewed.outputs.json")
        with open(manifest, encoding="utf-8") as handle:
            output_doc = json.load(handle)
        outputs = output_doc["reviewed_specs"]
    missing = [path for path in outputs if not os.path.exists(path)]
    if missing:
        raise FileNotFoundError(f"Expected reviewed spec outputs were not written: {missing}")
    print("Updated spec:", *outputs, sep="\n- ")
    return outputs[0] if len(outputs) == 1 else outputs


def _uploaded_bytes(upload):
    value = upload.value
    if not value:
        return b""
    item = next(iter(value.values())) if isinstance(value, dict) else value[0]
    content = item["content"] if isinstance(item, dict) else item.content
    return bytes(content)


try:
    import ipywidgets as widgets
    from IPython.display import clear_output, display

    upload = widgets.FileUpload(accept=".json,application/json", multiple=False,
                                description="Upload decisions")
    pasted = widgets.Textarea(placeholder="Or paste decisions.json here", rows=8,
                              layout=widgets.Layout(width="100%"))
    apply_button = widgets.Button(description="Generate updated spec", button_style="success")
    result = widgets.Output()
    decision_controls = {}
    review_cards = [widgets.HTML("<h3>Use the decision controls below</h3>")]
    findings_by_relation = {}
    for item in review_data["items"]:
        findings_by_relation.setdefault(item.get("relation") or "Unassigned relation", []).append(item)
    for relation, items in findings_by_relation.items():
        review_cards.append(widgets.HTML("<h4>" + html_lib.escape(relation) + "</h4>"))
        for item in items:
            choice = widgets.ToggleButtons(
                options=[("Choose...", ""), ("Accept", "accept"),
                         ("Reject", "reject"), ("Defer", "defer")],
                description=item.get("column") or item["kind"],
                button_style="",
            )
            note = widgets.Text(placeholder="Optional decision note", description="Note")
            details = widgets.HTML(
                "<b>" + html_lib.escape(item["kind"]) + "</b>: " +
                html_lib.escape(str(item.get("spec", ""))) + " &rarr; " +
                html_lib.escape(str(item.get("code", ""))))
            decision_controls[item["id"]] = (choice, note)
            review_cards.append(widgets.VBox([details, choice, note]))

    def _decisions_from_controls():
        decisions = {}
        for item_id, (choice, note) in decision_controls.items():
            if choice.value:
                decisions[item_id] = {"verdict": choice.value}
                if note.value.strip():
                    decisions[item_id]["note"] = note.value.strip()
        if not decisions:
            raise ValueError("Choose Accept, Reject, or Defer before generating the updated spec")
        return {
            "review_fingerprint": review_data["fingerprint"],
            "source_manifest_sha256": review_data["source_manifest_sha256"],
            "spec": review_data["spec"],
            "generated": review_data["generated"],
            "decisions": decisions,
        }

    def _apply_clicked(_):
        with result:
            clear_output()
            payload = (_uploaded_bytes(upload) or pasted.value.strip() or
                       json.dumps(_decisions_from_controls()))
            apply_decisions(payload)

    apply_button.on_click(_apply_clicked)
    advanced = widgets.Accordion(children=[widgets.VBox([upload, pasted])], selected_index=None)
    advanced.set_title(0, "Advanced: import decisions JSON")
    display(widgets.VBox([*review_cards, apply_button, result, advanced]))
except ImportError:
    print(f"Upload decisions.json to {decisions_path}, then run: apply_decisions()")

# COMMAND ----------
# Workspace-upload fallback: upload decisions.json to the widget path, then call the function.
if os.path.exists(decisions_path):
    print("Decisions file found. Run apply_decisions() only after reviewing the uploaded file.")
    if dbutils.widgets.get("apply_existing_decisions").lower() == "true":
        apply_decisions()
else:
    print("Upload decisions.json to", decisions_path, "then run apply_decisions()")
'''


def render_review_notebook(workdir, spec, repos, scripts_dir, campaign_template=""):
    workdir = "" if workdir is None else str(workdir)
    defaults = {
        "workdir": workdir,
        "spec": "" if spec is None else str(spec),
        "repo": ",".join(str(repo) for repo in repos if repo is not None),
        "scripts_dir": "" if scripts_dir is None else str(scripts_dir),
        "campaign_template": "" if campaign_template is None else str(campaign_template),
        "decisions_path": f"{workdir.rstrip('/')}/decisions.json",
        "apply_existing_decisions": "false",
    }
    return _NOTEBOOK.replace("__DEFAULTS__", repr(defaults), 1)


def install_review_notebook(workdir, spec, repos, scripts_dir, campaign_template="", profile=None,
                            client=None):
    if client is None:
        from databricks.sdk import WorkspaceClient
        client = WorkspaceClient(profile=profile) if profile else WorkspaceClient()
    from databricks.sdk.service.workspace import ImportFormat, Language

    api_workdir = workdir.removeprefix("/Workspace")
    path = f"{api_workdir.rstrip('/')}/review_and_apply"
    source = render_review_notebook(workdir, spec, repos, scripts_dir, campaign_template)
    client.workspace.import_(
        path=path,
        content=base64.b64encode(source.encode()).decode(),
        format=ImportFormat.SOURCE,
        language=Language.PYTHON,
        overwrite=True,
    )
    return path


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--spec", required=True)
    parser.add_argument("--repo", action="append", default=[])
    parser.add_argument("--scripts-dir", required=True)
    parser.add_argument("--campaign-template", default="")
    parser.add_argument("--profile", default=None)
    parser.add_argument("--render-only", action="store_true")
    args = parser.parse_args(argv)
    if args.render_only:
        print(render_review_notebook(args.workdir, args.spec, args.repo, args.scripts_dir,
                                     args.campaign_template), end="")
        return 0
    print(install_review_notebook(args.workdir, args.spec, args.repo, args.scripts_dir,
                                  args.campaign_template, args.profile))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
