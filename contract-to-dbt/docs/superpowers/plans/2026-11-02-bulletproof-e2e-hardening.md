# Bulletproof Mapping Factory E2E Hardening Plan

**Goal:** Make the two-repository contract-to-dbt flow produce faithful dbt from the specification pack, use Genie only for deterministic residue, and prove the result on Databricks with repeatable evidence.

**Repositories:**

- `/Users/eoin/git/spec-drift-detector`
- `/Users/eoin/git/contract-to-dbt-skills`

**Live profile:** `vm` (selected by the user for this workflow)

## Phase 1: Pin the current state and reproduce the remaining defect

Capture both dirty diffs, reviewer reports, generated pack fingerprints, and one small regression that exposes generated relations still classified as raw sources.

- [x] Record `git status`, `git diff --stat HEAD`, recent commits, repo standards, and the existing temporary evidence roots.
- [x] Preserve the existing Codex and Claude reviewer terminal handles for a final recheck.
- [x] Add a focused regression for `braze.canvas_step -> Canvas_step -> nucleus.dim_canvas_step`.
- [x] Prove the regression fails because `_promote_internal_sources()` does not recognise the upstream physical relation.
- [ ] Record the old and new contract fragments for the affected node in final evidence.

Acceptance:

- The regression fails on the pre-fix implementation for the missing generated dependency.
- No source workbook, generated SQL, or typed fixture is edited to hide the defect.

## Phase 2: Correct source classification at its origin

Promote physical implementation relations to generated dependencies only when the mapping is unambiguous, remove the raw source, and rewrite its relation logic to the generated relation.

- [x] Extend the existing promotion helper instead of adding a parallel classifier.
- [x] Include code-observed `physical_relation` aliases.
- [x] Retain an external source when one physical relation maps to more than one generated relation.
- [x] Rewrite matching relation logic to the promoted dependency so downstream planners see one canonical source.
- [x] Add exact and ambiguous regressions.
- [ ] Re-run the focused tests after a fresh pack regeneration to prove the real campaign relation is corrected.

Acceptance:

- `nucleus__dim_canvas_step` depends on `Canvas_step` and no longer declares `braze.canvas_step` as raw input.
- Its relation logic names `Canvas_step`.
- Ambiguous physical aliases remain external and visible for review.

## Phase 3: Regenerate and validate the portable contract pack

Regenerate all 59 specifications from checksummed source and implementation records, apply disposable classifications, and require all supported models to use deterministic plans with no blocked models.

- [ ] Create new temporary pack and run roots. Never mutate the previous evidence roots.
- [ ] Regenerate from `spec-code-mapping-complete.json` with:
  - source root `/Users/eoin/Downloads/kf_campaigns`;
  - ingestion repo `/Users/eoin/git/kingfisher/Ingestion`;
  - security repo `/Users/eoin/git/Security`.
- [ ] Verify all 59 workbooks, all manifest checksums, all approved implementation files, and all authoring-plan relation-logic hashes.
- [ ] Parse the disposable corpus classifications as non-personal before contract planning. These classifications apply only to the temporary test pack.
- [ ] Run the contract planner with `--stop-after-parse` and inspect every disposition.
- [x] Require exactly 59 deterministic nodes, 0 agent-required nodes, and 0 insufficient-information nodes.
- [x] Confirm `agent-work.json` and `blocked.json` contain no models.

Acceptance:

- Regeneration exits zero and publishes 59 outputs.
- Contract packs are portable, checksummed, and contain no absolute implementation or source paths.
- A second planner run over the same bytes produces identical dispositions and deterministic SQL hashes.

## Phase 4: Exercise Genie residue authoring and deterministic assembly

Assemble all 59 deterministic models and verify authored and contract fingerprints plus planner replay. No Genie authoring is needed when the residue packet is empty.

- [x] Confirm the planner emits an empty residue packet.
- [x] Run author lint across all 59 nodes and require zero findings.
- [x] Assemble the dbt project from the deterministic manifest.
- [x] Require assembly to rerun planning, compare deterministic SQL hashes, bind the authored manifest to the contract manifest, and reject any added residue file.
- [x] Record actual Genie authoring usage as zero turns and zero tokens.

Acceptance:

- Genie authors zero models.
- Deterministic code authors exactly 59 models.
- The merged manifest contains exactly 59 unique contract node IDs.
- Planner replay and all manifest fingerprints match before assembly completes.

## Phase 5: Prove dbt on typed fixtures and live Databricks compute

Create explicit V1 typed source fixtures, run local preflight, then require all models and contract tests to pass on `vm` without fabricated fields.

- [ ] Build an explicit typed V1 source overlay from predicted raw shapes and observed transforms.
- [ ] Preserve required Braze system fields such as `_fivetran_synced TIMESTAMP`.
- [ ] Represent complex fields with their declared Spark types, including maps used by `to_json`.
- [ ] Keep generated target keys out of raw source fixtures.
- [ ] Run local sample-plan and seed preflight until every requested raw field exists with a compatible type.
- [ ] Use six unique disposable schemas for raw, staging, target, test, audit, and evidence state.
- [ ] Run the full live workflow with `--profile vm` and five source rows.
- [ ] Require 59 successful models, 483 passing tests, zero missing models, zero warnings, and a clean verdict.
- [ ] Verify the original campaign canvas tag model concatenates both source columns in generated SQL and passes live execution.
- [ ] Delete only the six exact disposable schemas after recording evidence, then query their absence.

Acceptance:

- No raw fixture contains a generated target field merely to satisfy a downstream transform.
- No complex source is flattened to string when the generated SQL expects a typed value.
- The live result and final evidence fingerprint agree with the assembled project bytes.

## Phase 6: Run repository verification and independent reviews

Run both full test suites, lint and smell checks, inspect both diffs, and ask fresh Codex and Claude reviewers to return a release verdict across both repositories.

- [ ] Run the complete `spec-drift-detector` suite and record the exact pass count.
- [ ] Run the complete `contract-to-dbt-skills` suite and record the exact pass count.
- [ ] Run targeted Ruff on changed Python files, `git diff --check`, and package-content checks.
- [ ] Run `smell-review` in both repositories. Classify each finding as fixed, accepted with evidence, or unrelated pre-existing code.
- [ ] Inspect both dirty diffs for secrets, absolute paths, temporary evidence references, and unrelated edits.
- [ ] Send the same stable-byte evidence packet to independent Codex and Claude sessions.
- [ ] Ask both reviewers to inspect both repositories, the full plan, tests, generated pack, Genie events, and live result.
- [ ] Resolve every release-blocking finding and rerun affected verification.

Acceptance:

- Both local suites exit zero from fresh runs.
- Codex and Claude each return `SHIP`, or a disputed objection is disproved by a focused reproducible check included in the evidence packet.
- No reviewer is asked to trust another reviewer or a previous run.

## Phase 7: Preserve evidence and prepare the handoff

Record exact commands, counts, costs, evidence paths, remaining risks, and the durable implementation lesson. Do not commit or push without a new explicit request.

- [x] Write a final acceptance summary beside the new run evidence.
- [x] Record the pack fingerprint, contract-manifest fingerprint, authored-manifest fingerprint, deterministic SQL fingerprint, and final evidence fingerprint.
- [x] Record the measured Genie authoring input/output tokens and cost as zero.
- [x] Update the existing basic-memory notes with the final acceptance evidence and fail-closed planning rule.
- [x] Report dirty files separately for each repository and identify unrelated metadata separately.
- [x] Leave both repositories uncommitted and unpushed unless the user explicitly asks to ship.

## Final evidence matrix

| Proof | Required result |
|---|---|
| Promoted-source regression | 3 focused tests pass, including ambiguity handling |
| Drift regeneration | 59 checksummed outputs |
| Planning | 59 deterministic, 0 agent, 0 blocked |
| Agent authoring | empty residue packet, zero turns and tokens |
| Author lint | 0 findings across 59 models |
| Local suites | both exit zero with fresh counts |
| Live dbt | 59 models succeed, 483 tests pass |
| Live verdict | no missing models, failures, or warnings |
| Cleanup | six named disposable schemas absent |
| Independent review | Codex `SHIP`, Claude `SHIP` |
