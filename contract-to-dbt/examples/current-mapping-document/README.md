# Legacy review-workflow example

This synthetic Presented mapping tests the proposal, decision, and reviewed-manifest compatibility
path. It is not the primary code-authoritative workflow. It contains no customer names or data.

`input.xlsx` is the source. `document.outputs.json` points to the generated proposals under
`proposed/`. `reviewed.outputs.json` points to separate workbooks under `reviewed/` and retains one
deferred review item.

These are review-stage artifacts, so each relation has its own workbook. After code authoring, the
final-spec renderer recombines relations from the same logical document into one multi-stage workbook
and keeps one manifest output per relation. Feeding that final manifest back into `contract-to-dbt`
recreates both models and their dependency.

From the repository root, pass one mapping directory to the checked runner:

```bash
python scripts/run_mapping_document_e2e.py <mapping-directory> \
  --drift-repo ../spec-drift-detector-generic-mapping-document-e2e \
  --contract-repo . --workdir /tmp/mapping-directory-run
```

Or start from one generated manifest:

```bash
python scripts/run_mapping_document_e2e.py \
  examples/current-mapping-document/document.outputs.json \
  --drift-repo ../spec-drift-detector-generic-mapping-document-e2e \
  --contract-repo . --workdir /tmp/proposed-run --proceed-as-supplied

python scripts/run_mapping_document_e2e.py \
  examples/current-mapping-document/reviewed.outputs.json \
  --drift-repo ../spec-drift-detector-generic-mapping-document-e2e \
  --contract-repo . --workdir /tmp/reviewed-run
```

Add the authored manifest and source schema arguments described in the root README to continue past
contract parsing.

Regenerate these files with:

```bash
python examples/scripts/build_example.py \
  --drift-repo ../spec-drift-detector-generic-mapping-document-e2e
```
