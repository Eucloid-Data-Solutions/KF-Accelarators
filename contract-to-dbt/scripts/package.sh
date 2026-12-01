#!/usr/bin/env bash
# Package the pack (code + skills, no test artifacts) into a zip and print the Genie Code
# upload/install commands. Run from the pack root: bash scripts/package.sh [workbook.xlsx]
set -euo pipefail

PACK_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PACK_DIR"
OUT="${PACKAGE_OUT:-/tmp/contract-to-dbt-skills.zip}"
WORKBOOK="${1:-}"
WORKBOOK_UPLOAD="${WORKBOOK:-<mapping-workbook.xlsx>}"
WORKBOOK_SUFFIX=".xlsx"
if [[ -n "$WORKBOOK" && "$WORKBOOK" == *.* ]]; then
  WORKBOOK_SUFFIX=".${WORKBOOK##*.}"
fi

source scripts/runtime-files.sh

rm -f "$OUT"
runtime_files | zip -q "$OUT" -@
echo "packaged -> $OUT ($(du -h "$OUT" | cut -f1))"

cat <<EOF

# --- Genie Code install (workspace UI or CLI) ---
# 1. Install every runtime file as RAW (Python remains a workspace file):
bash scripts/install.sh <databricks-profile>

# 2. (optional) Upload a mapping workbook to the run workdir:
databricks workspace import "$WORKBOOK_UPLOAD" \\
  "/Workspace/Users/<you>/kf-verify-run/mapping$WORKBOOK_SUFFIX" \\
  --format RAW --overwrite --profile <databricks-profile>

# 3. In Genie Code, ask: "convert this KF mapping to dbt with contract-to-dbt".
#    When it reaches verify, run verify-against-contract/scripts/verify_notebook.py as a NOTEBOOK
#    with widgets workdir=/Workspace/Users/<you>/kf-verify-run and http_path=<your SQL warehouse>.
EOF
