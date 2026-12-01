# The pipeline

## Two-stage flow

1. `spec-drift-detector` compares a specification with its implementation code, corrects the
   specification to match the code, and reports inconsistencies.
2. `contract-to-dbt` consumes that corrected specification and generates dbt. It updates an existing
   target project or scaffolds a new one when the target is empty.

There is no approval or reviewed-manifest step between them.

## Mapping document runner

Use `scripts/run_mapping_document_e2e.py` with the detector's output manifest. A manifest marked
`code_authoritative: true` proceeds directly through contract generation. Its inconsistency findings
remain in the evidence but do not pause the run for decisions.

The runner always invokes deterministic authoring first. If every model is supported, it continues
through assembly automatically. Otherwise it stops at `contracts_ready` with status
`authoring_required` and writes `generation-plan.json` plus a bounded, self-contained
`agent-work.json` packet. The agent must author every listed model from that packet. Resume with
`--residue-authored`; a complete replacement manifest is not accepted. If the packet lacks a fact
required for faithful SQL, the agent returns `insufficient_information` with the missing facts.

## Contract stages

```text
specification + implementation code
  -> spec-drift-detector    => corrected layer workbooks + inconsistency report
  -> parse-mapping-spec     => contract.yaml + constraint-brief.md
  -> author-dbt-model       => model SQL + referenced macros
  -> emit-dbt-project       => runnable dbt project + contract.yaml
  -> dbt build
  -> verify-against-contract
```

## Runtime matrix

| Stage | Claude Code | Genie Code | dbt Wizard |
|-------|:-:|:-:|:-:|
| parse-mapping-spec | native | native | upstream handoff |
| author-dbt-model | yes | yes | yes |
| emit-dbt-project | yes | yes | yes |
| verify-against-contract | CLI | native | dbt test |

Claude Code and Genie Code run every stage, parser included. dbt Wizard is dbt-scoped and may not
read a binary spreadsheet.

## Handoff for a constrained runtime

Run `parse-mapping-spec` once upstream (Claude Code, Genie Code, or a human running
`parse-mapping-spec/scripts/parse.py`). Commit `contract.yaml` and `constraint-brief.md` into the
dbt project. A constrained dbt Wizard then starts at `author-dbt-model` and never touches the
spreadsheet.
