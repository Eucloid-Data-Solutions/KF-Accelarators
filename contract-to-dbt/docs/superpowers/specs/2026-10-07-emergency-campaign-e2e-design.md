# Emergency Campaign Spec to dbt Design

Date: 2026-10-07
Status: implemented and live verified
Repos: `spec-drift-detector`, `contract-to-dbt-skills`

## Goal

Run the Kingfisher campaign mappings through drift detection, human review, contract conversion,
sample-data creation, dbt generation, and a live `dbt build`. Every proposed and approved workbook
must use the latest campaign mapping format, including when the input uses an older format.

## Demo scope

- Run drift detection across all 29 workbooks in `/Users/eoin/Downloads/kf_campaigns`.
- Use `Campaign_conversion_event.xlsx` for the complete live walkthrough because it has one clear
  `CreatedDateTime` type proposal.
- Generate the batch report and proposed workbooks for all 29 inputs.
- Generate all 29 dbt models and build the full estate live.
- Provide a repeatable one-model live script using `campaign_conversion_event` for the short demo.

## Canonical output format

The output format is always the latest campaign format. It is not the source format.

- A campaign input is its own template. The writer preserves its workbook package and updates only
  mapping values and proposal notes.
- A legacy input requires `--campaign-template <current-campaign.xlsx>`. For a directory run, the
  detector may use a campaign workbook from that directory. A standalone legacy input without a
  template fails with a clear error.
- The writer must preserve the campaign workbook's sheets, formulas, styles, validation rules,
  tables, named ranges, hidden states, relationships, and non-mapping content.
- The writer uses surgical OOXML edits. Loading and saving through OpenPyXL is forbidden because it
  removes the validation extension used by these workbooks.
- The resulting workbook must parse through both the drift detector and `parse-mapping-spec`.

## Proposal and review semantics

The existing review HTML remains the decision interface. It exports accept, reject, or defer for
each finding.

- Confident structural changes such as `TYPE_MISMATCH` and `CASE_MISMATCH` are applied in the
  proposed workbook and append `PROPOSAL: <action>` to the existing Comments cell.
- Ambiguous changes, including adds, removals, unresolved implementations, filter mismatches, low
  pairing confidence, and LLM `unsure`, leave the business mapping unchanged. Their Comments note
  appends `HUMAN REVIEW REQUIRED: <suggestion>`.
- Existing Comments content is preserved. New text is appended on a new line.
- `--apply decisions.json` emits an approved campaign-format workbook. Accept applies the suggested
  change. Reject restores or retains the input value. Defer retains the input value and records the
  deferred decision.
- Proposed and approved workbooks are both accepted directly by `parse-mapping-spec`. Pending review
  metadata never makes the workbook unparsable and never prevents code generation.

## Pending review in contract-to-dbt

`parse-mapping-spec` carries review annotations from the Comments column into the ODCS contract on
the affected property. The metadata records the marker, drift kind, current value, proposed value,
and note where they are available. Free-form customer text that follows the marker is preserved.

The `contract-to-dbt` orchestrator checks the parsed contract before authoring:

- It reports the counts of `PROPOSAL` and `HUMAN REVIEW REQUIRED` fields.
- For human-review fields it states the proposed treatment in plain language and asks the runner
  whether to accept, reject, defer, or proceed with the workbook as supplied.
- The question is advisory, not a technical block. If the runner says to proceed, code generation
  uses the workbook's current mapped values and carries unresolved review metadata into the emitted
  contract and final summary.
- Accepted changes use the proposed value. Rejected or deferred changes use the current value.
- A non-interactive run can use an explicit `proceed-as-supplied` instruction. The skill must not
  silently interpret pending review as accepted.

## Cross-repo handoff

The campaign writer must populate both the cleansed header metadata and every mapped row's
`Source File/Table Name`. The parser derives the contract target from that field, so a blank value is
an invalid handoff.

For the live case the artifact flow is:

1. Campaign workbook plus Kingfisher pipeline code.
2. Drift report, review page, and campaign-format proposed workbook.
3. Optional decisions JSON and campaign-format approved workbook. The proposed workbook may instead
   continue unchanged when the runner chooses `proceed-as-supplied`.
4. ODCS `contract.yaml` plus `constraint-brief.md`, including pending review metadata.
5. Review summary and runner choice, followed by authored cleansed dbt SQL.
6. Emitted contract-enforced dbt project.
7. Sample source SQL generated from the contract.
8. Local `dbt deps` and `dbt parse`.
9. Live sample load, `dbt build`, and verdict on a user-selected Databricks profile.

## Sample data

Extend the existing source seeder instead of adding a second data-loading framework.

- Generate deterministic sample rows from ODCS physical types and `x-source-field` mappings.
- Source tables remain all-string because cleansed models own the casts.
- Use parseable values for dates, timestamps, numbers, booleans, and JSON complex values.
- Keep the current empty-source mode for compatibility.
- Emit SQL that creates the isolated source schema, replaces each source table, and inserts the
  requested row count.
- The live flow runs the sample SQL before `dbt build` so contracts and transformations execute on
  actual rows.

## Verification

Local verification must include:

- Existing test suites in both repos.
- Campaign workbook package comparison proving non-target OOXML parts are byte-identical.
- Formula, validation, sheet, style, and relationship preservation checks on a real campaign file.
- Legacy-to-campaign conversion using a campaign template.
- Proposed and approved workbook round trips through both parsers.
- Notes append without deleting existing Comments.
- Accept, reject, and defer behavior.
- Parser preservation of proposal and human-review metadata.
- Contract-to-dbt reporting, runner prompt, and `proceed-as-supplied` behavior.
- Sample SQL tests across every supported physical type.
- `dbt deps`, author lint, and `dbt parse` for the emitted demo project.

Live verification must use an explicitly selected Databricks profile and report the actual
`dbt build` verdict. No Databricks command runs before profile selection.

Verified on profile `vm` in `serverless_stable_z3gaye_catalog`:

- Full estate: 29 models successful and 286 tests passed.
- Representative run: 1 model successful and 12 tests passed.
- Both verdicts: `equivalent`.
- Workspace Lakeflow Job `596687433069456`: 28 top-level campaign `dbt_task` tasks, all successful
  in run `940740902278238`. The separate Redpoint `event` model is excluded from this campaign job.

## Deployment and demo handoff

After local verification:

- Rebuild the drift skill's packaged scripts.
- Install both skills into the selected Genie Code workspace.
- Upload the demo workbook and required code inputs.
- Provide paste-ready prompts for drift detection, review application, contract-to-dbt generation,
  sample loading, and build verification.

No git tag is created.
