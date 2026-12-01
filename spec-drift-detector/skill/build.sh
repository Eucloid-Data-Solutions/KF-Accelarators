#!/usr/bin/env bash
# Bundle the current drift_detector.py into the skill folder before deploying to
# Databricks Genie Code. The script is the single source of truth in the repo root;
# this copies it in (the copy is gitignored) so the skill folder is self-contained
# for installation as RAW workspace files.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
cp "$here/../drift_detector.py" "$here/scripts/drift_detector.py"
cp "$here/../campaign_workbook.py" "$here/scripts/campaign_workbook.py"
cp "$here/../drift_query.py" "$here/scripts/drift_query.py"
cp "$here/../drift_detector_notebook.py" "$here/scripts/drift_detector_notebook.py"
cp "$here/../build_review_notebook.py" "$here/scripts/build_review_notebook.py"
cp "$here/../finalize_code_specs.py" "$here/scripts/finalize_code_specs.py"
cp "$here/../regenerate_code_specs.py" "$here/scripts/regenerate_code_specs.py"
cp "$here/../resolve_start_mode.py" "$here/scripts/resolve_start_mode.py"
mkdir -p "$here/resources"
cp "$here/../resources/"*.xlsx "$here/resources/"
echo "bundled detector, workbook templates, final-spec renderer, query, job notebook, and review notebook builder"
echo "package: bash '$here/package.sh'"
echo "deploy: bash '$here/install.sh' --profile <profile> [user@email]"
