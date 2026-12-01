# Mapping production acceptance

Date: 2026-10-13

Status: accepted with one known limitation.

The mapping workflow passed its local tests, live dbt build, and 59-task Databricks job. The final
clean Genie CLI rehearsal did not complete. The Genie limitation affects the demo harness only.

## Reviewed commits

| Repository | Branch commit |
|---|---|
| `spec-drift-detector` | `38ddc08` |
| `contract-to-dbt-skills` | `f854c72` |

The acceptance run used Databricks profile `vm` explicitly. Every recorded Databricks command used
the literal profile. The SQL warehouse ID was `bc68c2082890aad4`.

## Local verification

| Verification | Result |
|---|---|
| Drift full suite | 289 passed, 9 workbook-reader warnings |
| Contract full suite | 418 passed, 7 workbook-reader warnings |
| Documentation and example suite | 18 passed |
| Documented current-example command | `contracts_ready`, 2 relations |
| `git diff --check` | Passed in both repositories |

The current example uses current PII headers. It declares two exact relation identities. Its
proposed and reviewed workbooks are separate. All manifest paths are relative to the manifest.

The browser prompts name both installed skills. They also name the mapping input and implementation
repositories. The CLI handoff prompt requires a new project with only the drift session relations.

## Drift evidence

The default drift run processed 49 physical workbooks and 47 logical documents. It produced 59
relations and preserved 1,140 mapping rows. It reported no parse failure or relation conflict.

The run produced 429 findings. The review applied 7 accepts, 1 reject, and 1 defer. The reviewed
summary retained 127 proposals and 293 human-review-required items.

The proposed hash manifest contains 166 files. All proposed hashes remained unchanged after review.

Evidence:

- `/tmp/mapping-production-acceptance.LHQbKb/drift2`
- `/tmp/mapping-production-acceptance.LHQbKb/drift2/reviewed.outputs.json`
- `/tmp/mapping-production-acceptance.LHQbKb/proposed2.sha256`

## Contract and live dbt evidence

Author lint reported no finding. Proposed and reviewed runs used the same stable model paths.

The live build loaded five rows per source. It requested and loaded 275 rows. Target isolation
passed. All 59 models succeeded. All 685 dbt tests passed. No expected result was missing.

The final verdict was `review_required`. The live review summary contained 68
human-review-required items and 1 deferred item. This verdict records unresolved review metadata. It
does not report a dbt failure.

Evidence:

- `/tmp/mapping-production-acceptance.LHQbKb/reviewed11-contract`
- `/tmp/mapping-production-acceptance.LHQbKb/reviewed11-authored/authored-manifest.json`
- `/tmp/mapping-production-acceptance.LHQbKb/shared-dbt`
- `/tmp/mapping-production-acceptance.LHQbKb/live-final/20261012T125055Z-80216-9c01c42d`

## Databricks job evidence

The generated bundle contained 59 model tasks. Databricks job `980414498544603` ran as run
`61115562969667`. The parent run ended with `TERMINATED / SUCCESS`. All 59 task records reported
`SUCCESS`.

Evidence: `/tmp/mapping-production-acceptance.LHQbKb/bundle`

We did not remove any deployed workspace resource.

## Installed skill hashes

The final workspace export matched the reviewed local runtime files.

| Skill | Files | Hash-manifest SHA-256 | Difference |
|---|---:|---|---:|
| `contract-to-dbt` | 87 | `3cbd2fbe1e4205b95cef4a6e06a3468473f8138a4f7c42c091efa0622cb07153` | 0 bytes |
| `spec-drift-detector` | 9 | `00e98e083d4d1aa8cf5bcc2a17dabac209fef9d3647ac366419c1e8d8b39c594` | 0 bytes |

Evidence: `/tmp/mapping-production-acceptance.LHQbKb/release-hashes`

## Genie CLI limitation

The `genie2` run completed two fresh sessions and one resumed session. Its resumed session ID was
`01a13048-4411-7c71-a642-a38edfd08657`. The session ran 2 models and 52 tests. It loaded 10 sample
rows. All results passed. The transcript recorded 32 Databricks commands with literal `--profile vm`.

The old redactor removed one JSON escape from the resumed JSONL. The original file remains
preserved. A repaired copy passed the structured validators. Commit `f455495` fixed the redactor,
disposable namespace comparison, and current Genie command events.

The later `genie4` run completed fresh drift-only and contract-only sessions. The resumed session ID
was `01a13470-9498-7e93-b259-bbdcce8c90d1`. The resumed agent selected the existing 59-model project
instead of the two drift-session relations. The run stopped before job submission. Commit `f854c72`
made the relation scope explicit in the prompt.

No final clean three-session `summary.json` exists. This accepted limitation applies to the Genie
demo rehearsal. The separate live build and 59-task job provide the production execution evidence.

Evidence:

- `/tmp/mapping-production-acceptance.LHQbKb/genie2/recovered-summary.json`
- `/tmp/mapping-production-acceptance.LHQbKb/genie4`

## Review and code quality

Independent branch reviewers found no unresolved critical issue. They found important issues in
manifest audit data, disposable namespace comparison, current examples, prompt scope, and transcript
capture. The reviewed commits fixed those issues. The clean Genie rehearsal remains the accepted
limitation described above.

`smell-review` completed in both repositories. The remaining reports are documented false positives:

- Code excerpts repeated in implementation plans and tests.
- Required Databricks `# MAGIC` notebook comments.
- Unused callback arguments in test doubles.
- Deliberately faulty SQL in the detector fixture.
- Packaged runtime mirrors of reviewed source files.

No unhardened spike marker remains.

## Safety incident

A focused raw dbt diagnostic omitted `C2DBT_VERIFY_SCHEMA_PREFIX`. It used declared schemas in the
selected catalog and ran `CREATE OR REPLACE VIEW` for a subset of models. The diagnostic did not
save the previous definitions, so we could not restore them.

All later live validation used `run_live_demo.py`. That runner enforced disposable target isolation.

## Scope

This acceptance covers mapping-driven code generation, deterministic sample validation, and
Databricks job execution. It does not claim real-data equivalence, cutover readiness, or production
deployment approval.
