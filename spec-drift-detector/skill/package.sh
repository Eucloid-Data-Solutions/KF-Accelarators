#!/usr/bin/env bash
# Build a runtime-only archive for offline inspection or upload.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
output="${1:-/tmp/spec-drift-detector-skill.zip}"
case "$output" in
  /*) ;;
  *) output="$(pwd)/$output" ;;
esac

bash "$here/build.sh" >/dev/null
staging="$(mktemp -d)"
trap 'rm -rf "$staging"' EXIT
mkdir -p "$staging/spec-drift-detector/references" "$staging/spec-drift-detector/scripts" "$staging/spec-drift-detector/resources"
cp "$here/SKILL.md" "$staging/spec-drift-detector/SKILL.md"
cp "$here/references/drift-kinds.md" "$staging/spec-drift-detector/references/drift-kinds.md"
cp "$here/scripts/requirements.txt" "$staging/spec-drift-detector/scripts/requirements.txt"
cp "$here/scripts/"*.py "$staging/spec-drift-detector/scripts/"
cp "$here/resources/"*.xlsx "$staging/spec-drift-detector/resources/"
rm -f "$output"
(cd "$staging" && zip -qr "$output" spec-drift-detector)
echo "packaged $output"
