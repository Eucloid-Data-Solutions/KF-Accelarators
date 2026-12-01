#!/usr/bin/env bash
# Install every skill file as RAW so Python remains a workspace file.
set -euo pipefail

if [ "${1:-}" != "--profile" ] || [ -z "${2:-}" ]; then
  echo "usage: bash skill/install.sh --profile <profile> [user@email]" >&2
  exit 2
fi

profile="$2"
user_email="${3:-$(databricks current-user me --profile "$profile" -o json |
  python3 -c "import json,sys; print(json.load(sys.stdin)['emails'][0]['value'])")}"
here="$(cd "$(dirname "$0")" && pwd)"
base="/Workspace/Users/$user_email/.assistant/skills/spec-drift-detector"

bash "$here/build.sh" >/dev/null
cd "$here"
files=$(find . -type f \
  \( -name 'SKILL.md' -o -name '*.py' -o -name '*.md' -o -name '*.txt' -o -name '*.xlsx' \) \
  -not -path '*/__pycache__/*' -not -path '*/.pytest_cache/*' \
  -not -path '*/.ruff_cache/*' -not -path '*/.superpowers/*' \
  -not -path '*/docs/plans/*' -not -path '*/docs/specs/*' \
  -not -path '*/reports/*' -not -path '*/slopo-report/*' | sed 's#^./##')

databricks workspace mkdirs "$base" --profile "$profile"
echo "$files" | xargs -n1 dirname | sort -u | while read -r directory; do
  [ "$directory" = "." ] || databricks workspace mkdirs "$base/$directory" --profile "$profile"
done
echo "$files" | while read -r file; do
  databricks workspace import "$base/$file" --file "$file" --format RAW --overwrite --profile "$profile"
done

echo "installed spec-drift-detector to $base"
