#!/usr/bin/env bash
# Install the contract-to-dbt pack as a Genie Code skill in a Databricks workspace.
# Genie loads skills from /Workspace/Users/<you>/.assistant/skills/<name>/. Every file is imported
# with --format RAW so .py stays a FILE object (import-dir would turn each .py into a NOTEBOOK and
# break the scripts). The whole pack installs as ONE skill whose root SKILL.md is the orchestrator,
# so the orchestrator's pack-root-relative references resolve.
#   usage: bash scripts/install.sh <profile> [user@email]
set -euo pipefail

PROFILE="${1:?usage: install.sh <profile> [user@email]}"
USER_EMAIL="${2:-$(databricks current-user me --profile "$PROFILE" -o json \
  | python3 -c "import sys,json;print(json.load(sys.stdin)['emails'][0]['value'])")}"
PACK_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BASE="/Workspace/Users/$USER_EMAIL/.assistant/skills/contract-to-dbt"
cd "$PACK_DIR"

source scripts/runtime-files.sh
files="$(runtime_files)"

databricks workspace mkdirs "$BASE" --profile "$PROFILE"
echo "$files" | xargs -n1 dirname | sort -u | while read -r d; do
  [ "$d" = "." ] && continue
  databricks workspace mkdirs "$BASE/$d" --profile "$PROFILE"
done

echo "$files" | while read -r f; do
  databricks workspace import "$BASE/$f" --file "$f" --format RAW --overwrite --profile "$PROFILE"
done

# Root aliases need their relative references beside them.
databricks workspace import "$BASE/SKILL.md" --file contract-to-dbt/SKILL.md \
  --format RAW --overwrite --profile "$PROFILE"
databricks workspace mkdirs "$BASE/references" --profile "$PROFILE"
databricks workspace import "$BASE/references/pipeline.md" \
  --file contract-to-dbt/references/pipeline.md --format RAW --overwrite --profile "$PROFILE"

echo "installed contract-to-dbt to $BASE"
