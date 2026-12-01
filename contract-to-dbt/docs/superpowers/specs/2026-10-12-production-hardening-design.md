# Mapping Factory Production Hardening Design

## Status and ownership

**Status:** Proposed for review on 2026-10-12.

**Repositories:**

- `/Users/eoin/git/spec-drift-detector-generic-mapping-document-e2e`
- `/Users/eoin/git/contract-to-dbt-skills-generic-mapping-document-e2e`

`spec-drift-detector` owns mapping normalization, code comparison, proposals, and review artifacts.
`contract-to-dbt-skills` owns contracts, SQL authoring, dbt assembly, deterministic sample data,
dbt verification, and Lakeflow job generation. This document is the shared authority when the two
repositories' existing documentation disagrees.

## Intent and success criteria

The production workflow takes one mapping document or a directory of documents, compares each
declared relation with explicitly supplied implementation repositories, proposes current-format
mapping updates, records review decisions, generates dbt code, and validates it with deterministic
sample data.

Success means:

- Code comparison is the default drift operation. Canonical format conversion is part of that run.
- Every declared relation has a stable identity and one canonical workbook output.
- Proposed mappings remain unchanged after review; approved mappings live in a separate manifest.
- Contract-to-dbt can run before or after review and reports unresolved decisions without blocking code generation.
- Re-running after review updates the same dbt nodes instead of creating duplicate models.
- Five deterministic rows per external source execute the complete generated dbt graph.
- All applicable generated dbt tests pass; explicitly unresolved rules remain visible in metadata.
- Operators can reproduce local, Databricks, DAB, and Genie flows from checked-in documentation.

## Scope

Included work:

- Default drift CLI semantics and clear mode-specific option validation.
- Bronze, Cleansed, Presented, and Derived mapping formats.
- Single-document and directory composition.
- Explicit, repeatable implementation repository inputs.
- Dependency and external-source classification.
- Native review notebook generation and relation-scoped decisions.
- Separate proposed and reviewed manifests.
- Proposed, reviewed, or current canonical inputs to contract-to-dbt.
- SCD2 and non-SCD2 authoring instructions that match emitter behavior.
- An executable author lint command.
- Idempotent dbt assembly and repeat runs.
- Deterministic five-row source samples and full-graph dbt validation.
- Dynamic model-per-task Lakeflow Jobs generated from the dbt manifest.
- Durable evidence for local runs, live Databricks runs, and Genie CLI acceptance.
- README, skill, CLI help, runbook, and example corrections in both repositories.
- Portable synthetic fixtures and regression tests for every supported mapping shape.

## Out of scope

This hardening does not add:

- Legacy-versus-target real-data reconciliation.
- Business metric comparison.
- Cutover, promotion, or deployment restrictions.
- Production scheduling policy.
- Automatic acceptance of proposals.
- A separate QA service.
- Inferred implementation repository defaults.

The tools generate code and evidence. They do not decide what users may deploy.

## Current-state problems

The October 2026 audit verified these defects:

### Drift repository

- Default CLI mode normalizes documents without comparing code, while the actual drift workflow is hidden behind `--compatibility-report`.
- CLI help examples omit that flag and therefore demonstrate the wrong operation.
- Derived mappings are implemented and tested but omitted from README and CLI format lists.
- Mapping review overwrites the proposed manifest and does not reliably create `reviewed.outputs.json`.
- The documented repo-free mapping path cannot create its review notebook because the builder requires `--repo`.
- Pre-review summaries can report zero proposals while relation-scoped review items exist.
- Dependency and external-source fields are not defined for manifest consumers.
- The 49-document corpus test is machine-local and optional outside Eoin's environment.

### Contract repository

- Root documentation describes a Bronze-first manual flow instead of the generic document runner.
- SCD2 instructions conflict between one in-model CTE and the actual two-file staging pattern.
- `author_lint.py` is documented as a command but has no CLI.
- Directory orchestration has no runner-level regression test.
- The generic live runner retains a campaign-only default selection.
- `C2DBT_ESTATE` is documented as active although assembly ignores it.
- The pipeline reference omits the `review_required` verdict.
- DAB generation is not documented and has no 59-model regression fixture.
- Genie acceptance asks for a profile but does not verify recorded command use.
- Checked-in examples do not include a current canonical multi-relation mapping document.

### Validation evidence already achieved

- Drift tests: 253 passing, including the local 49 physical / 47 logical / 59 relation corpus run.
- Contract tests: 373 passing.
- Live dbt: 59 models and 654 tests passing with one sample row per source.
- Lakeflow: 59 model tasks passing.
- Genie CLI: drift, contract-only, and resumed handoff sessions passing.

Production hardening must retain this evidence and raise full-graph sample cardinality from one row to five.

## Production workflow

The primary flow is:

```text
mapping file or directory
  + explicit implementation repositories
  -> normalize each document into the canonical mapping model
  -> match declared relations to pipeline or view code
  -> compare schema, types, transforms, sources, joins, filters, and keys
  -> write current-format proposed workbooks and immutable proposed manifests
  -> review findings in the native notebook when human decisions are available
  -> write reviewed workbooks and reviewed.outputs.json
  -> run contract-to-dbt on the selected proposed, reviewed, or current manifest
  -> author and assemble stable dbt nodes
  -> generate five deterministic rows per external source
  -> run author lint, dbt parse, dbt build, and verdict reduction
  -> optionally generate and run the model-per-task Lakeflow Job
```

Canonical format conversion is an expected output of drift detection. It is not a competing default
mode. Operators use normalization-only behavior only when they explicitly request a format upgrade
without code comparison.

Each run uses a caller-selected work directory. Persistent JSON manifests carry paths, fingerprints,
relation identities, review summaries, dependencies, and evidence between stages. Downstream stages
consume manifests rather than searching for files by name.

## Drift detector interface

### Default command

```text
python drift_detector.py <spec-or-directory> \
  --repo <implementation-root> [--repo <implementation-root> ...] \
  --out <workdir>
```

Default drift requires at least one explicit `--repo`. Every supplied path must exist and be readable
before document processing starts. No configured or environment-derived repository defaults are allowed.

The default command performs normalization, implementation matching, drift comparison, proposal
generation, manifest creation, and review-page creation. It creates the native review notebook when
running in the supported Databricks job or Python context.

### Normalization-only command

`--normalize-only` converts supported inputs into the current campaign workbook format and writes
the same document and directory manifest shapes without attempting code comparison. Options that
only apply to code comparison must be rejected with a clear message.

### Compatibility alias

`--compatibility-report` becomes a deprecated alias for default drift behavior in the first
production-hardening release. It must print a deprecation warning and exercise the same implementation
path. It must not select a second report engine. It may be removed no earlier than the next breaking release.

### Code matching

- `--repo` remains repeatable.
- `--pipeline` remains an explicit override when name-based matching is ambiguous.
- A confident match permits concrete proposals based on observed code.
- A low-confidence or absent match preserves every mapped value and records `HUMAN REVIEW REQUIRED`.
- Code is observed implementation, not automatically approved truth.
- Default directory processing compares every successfully parsed logical document against the supplied repositories.

### Supported formats

README, CLI help, and skill metadata must list `.ods` Bronze plus `.xlsx` Cleansed, Presented, and
Derived mapping documents. A directory may mix supported formats.

## Review model

The review workflow uses two distinct manifest states:

- `document.outputs.json` or `directory.outputs.json` records immutable proposed outputs.
- `reviewed.outputs.json` records outputs after decisions are applied.

Review must never overwrite the proposed manifest. A reviewed manifest includes:

- Source manifest path and fingerprint.
- Reviewed workbook paths.
- Exact catalog, schema, and table identity per output.
- Proposal, human-review-required, deferred, accepted, and rejected counts.
- Relation-scoped decision identifiers.
- Dependencies, external sources, materialization, and provenance copied from the proposed manifest.

Decision behavior remains:

- `accept` applies only the structured proposed value.
- `reject` retains or restores the structured current value.
- `defer` retains the current value and keeps the item unresolved.
- `proceed-as-supplied` retains current values for every unresolved item.

Decisions must match both the source fingerprint and the complete relation-scoped finding ID.
Importing the same decision record twice is idempotent.

Review completion is not required for contract-to-dbt. The runner can select a proposed, reviewed,
or already-current canonical manifest. Unresolved items remain in downstream manifests and produce
an informational `review_required` verdict after a clean build. They do not prevent code generation,
sample generation, dbt execution, DAB generation, or any user-selected deployment.

The native review notebook must support mapping composition without a dummy implementation repo.
Repository arguments are required only when the notebook needs to rerun code comparison.

## Contract-to-dbt interface

The root skill leads with the deterministic runner:

```text
python scripts/run_mapping_document_e2e.py \
  <mapping-file-or-directory> \
  --drift-repo <spec-drift-detector-root> \
  --workdir <workdir> \
  --source-schema <disposable-source-schema> \
  [--decisions <decisions.json> --apply-decisions] \
  [--authored-manifest <authored-manifest.json>] \
  [--sample-rows 5]
```

The runner accepts a proposed document manifest, a proposed directory manifest, a reviewed manifest,
or a current canonical workbook. It records the selected state and unresolved review counts. It asks
the runner how to handle unresolved items when no decision was supplied. A proceed-as-supplied answer
continues with current mapped values.

### Authoring and lint

- SCD2 authoring uses two files: one ephemeral typed staging model and one final incremental `scd2()` model.
- Non-SCD2 models use the contract's declared layer, relation, materialization, dependencies, and external sources.
- `author_lint.py` exposes a real CLI that accepts a contract manifest and authored manifest, checks every model,
  emits JSON findings, and exits nonzero when findings exist.
- Bare complex types fail before dbt unless review metadata supplies an explicit typed placeholder.
- Authored node IDs must exactly match contract-manifest node IDs.

### Assembly and repeat runs

- `assemble_estate.py` remains the only public assembly entry point.
- Full relation identity controls dbt node IDs and published aliases.
- Equal relations coalesce; conflicting contracts stop assembly.
- Internal dependencies use `ref()`. External leaves use `source()`.
- Re-running the same manifest updates the same files in place.
- Running later with reviewed specs updates the original nodes and reports changed contracts and SQL.
- `C2DBT_ESTATE` remains ignored and is removed from active documentation.

### DAB generation

`generate_dbt_bundle.py` consumes a parsed dbt manifest and emits one task per non-ephemeral model.
Task dependencies follow dbt model dependencies, including traversal through ephemeral nodes. Each
model task uses `dbt build --indirect-selection empty --select <model>`. Full contract and relationship
testing remains the responsibility of the complete graph build.

## Sample validation

Sample validation executes the generated project without claiming equivalence to production data.

### Required behavior

- Default and production acceptance cardinality is five rows per external source.
- Every source table is created in an explicitly disposable schema.
- Every required source field is derived from contract contributors and relation logic.
- Source types prefer direct mappings over transformed target fields.
- A type-preserving mapping is an empty transform or a verified same-field expression such as a flat `COALESCE`.
- Hashes, casts, aggregates, literals, and renamed targets do not supply raw source-type evidence.
- Case-insensitive duplicates merge without changing the first declared spelling.

### Deterministic domains

The sample planner derives value domains from explicit metadata rather than field-name suffixes:

- Fields connected by a generated relationship test share a deterministic domain.
- Contributors identified as the same logical source key share values across physical sources.
- Independent unique keys use relation-specific deterministic domains.
- Union branches that feed a unique output receive disjoint domains unless a declared relationship requires equality.
- Dates, timestamps, booleans, numerics, strings, arrays, maps, and structs use parseable typed values.

The planner writes `sample-plan.json` before SQL execution. It lists each source table, field, chosen
type, domain, uniqueness requirement, relationship group, row count, and the metadata used to make
that decision. Unsafe or contradictory constraints fail before replacing source tables.

### Assertion handling

All dbt assertions generated from the selected spec state execute. The sample planner must not remove,
downgrade, or defer a test to make a run pass. A test is omitted only when the selected specification
or review record already marks that rule unresolved through supported metadata such as
`x-needs-derivation` or a deferred conditional requirement.

Five-row failures are either:

- A sample-planning defect, which must be repaired.
- A generated SQL or contract defect, which yields `divergent`.
- An explicitly unresolved business rule already present in review metadata, which yields `review_required` after other tests pass.

No automatic one-row fallback is allowed in production acceptance.

### Evidence

The validator persists:

- `sample-plan.json`
- Generated sample SQL
- dbt `manifest.json`
- dbt `run_results.json`
- `verdict.json`

The verdict records rows requested and loaded, source table count, model count, test count, review
summary, namespace mapping, and evidence paths.

## Status and failure semantics

Statuses describe evidence. They do not restrict code generation or deployment.

- `canonical_specs_ready`: drift completed with no unresolved review item.
- `review_required`: useful outputs exist, but proposal, human-review-required, or deferred items remain.
- `incomplete`: at least one requested document failed to parse or compose. Successful document outputs remain available, but the directory manifest names every failure.
- `dbt_ready`: contracts, authored SQL, assembly, and local parse completed; live build has not completed.
- `equivalent`: full dbt build passed and no review item remains.
- `divergent`: a current dbt contract, model, or test failed.
- `environment_blocked`: authentication, permission, warehouse, catalog, or source-environment failure prevented execution.
- `unverified`: required evidence is absent, stale, unreadable, or failed for an unknown reason.

An incomplete directory does not silently claim full success. Callers may still select its successful
documents for a later contract-to-dbt run. The selected subset and omitted failures must be recorded.

Verdict reduction reads only fresh artifacts from the current invocation. Warnings, skipped-only
results, and mixed success-plus-skipped results are not equivalent.

## Documentation and examples

Documentation is part of the production interface. README, skill instructions, CLI help, and examples
must describe the same behavior and use commands covered by tests.

### Drift repository

- README begins with the default code-comparison workflow.
- Supported formats list Bronze, Cleansed, Presented, and Derived.
- CLI help distinguishes default drift and `--normalize-only`.
- Every code-comparison example supplies one or more explicit `--repo` values.
- `--apply` documentation states which manifests and decision files it consumes.
- Manifest documentation defines `dependencies` as generated relations and `external_sources` as leaves.
- Review documentation names immutable proposed manifests and separate reviewed manifests.
- Package-content documentation includes the canonical workbook template.

### Contract repository

- README begins with mapping file or directory input and the deterministic runner.
- Root and stage skills use one consistent SCD2 pattern.
- The generic runner, author lint CLI, live validator, DAB generator, and Genie acceptance runner each have a checked example.
- `review_required` appears in the pipeline reference and final reporting examples.
- `C2DBT_ESTATE` is labelled deprecated and ignored or removed from examples.
- The generic live runner requires `--select` or `--all`; campaign defaults remain only in the campaign compatibility wrapper.
- A current-format synthetic multi-relation workbook is checked in beside the legacy Bronze example.
- A directory example demonstrates proposed and reviewed handoffs.
- The DAB example documents the prerequisite dbt manifest and the per-model test-selection behavior.

### Browser and Genie Code

- Browser prompts name both installed skills and avoid internal job IDs and CLI plumbing.
- The browser runbook explains that unresolved reviews may proceed as supplied.
- Genie CLI prompts cover drift, parse-only contract generation, and resumed live verification.
- Acceptance evidence records the Databricks profile and verifies that every recorded Databricks CLI command used it.

Relative Markdown links and all published shell commands are checked in tests.

## Backward compatibility

Backward compatibility is limited to real callers, not stale explanations.

- `--compatibility-report` remains a warning-emitting alias in the first production-hardening release
  and may be removed no earlier than the next breaking release.
- Existing `--pipeline`, `--pipelines`, and `--yml` aliases remain.
- Existing single-workbook parsing and compatibility report outputs remain readable.
- Existing proposed manifests remain accepted by contract-to-dbt.
- Campaign-specific demo scripts remain, clearly labelled as compatibility examples.
- `C2DBT_ESTATE` remains accepted but ignored; documentation directs callers to contract manifests.

The default drift behavior is intentionally changed. Calling default drift without `--repo` becomes
an error that points to `--normalize-only`. Silent normalization is not retained as fallback behavior.

## Testing strategy

### Drift tests

- Default drift requires explicit readable repositories.
- Normalization-only works without repositories.
- Deprecated alias reaches the default engine and warns.
- Mode-incompatible flags fail with useful messages.
- Bronze, Cleansed, Presented, and Derived fixtures emit current-format workbooks.
- Single documents with several relations preserve every relation and contributor.
- Directory composition covers equal duplicates, semantic conflicts, failures, and partial selection.
- Review applies accepted, rejected, and deferred decisions without mutating proposed manifests.
- Review notebook creates `reviewed.outputs.json` in mapping mode without a dummy repo.
- Review summaries reconcile items and counts before and after decisions.
- CLI help examples are executed by tests.
- A checked-in scrubbed fixture or deterministic manifest snapshot provides portable coverage of the 49/47/59 corpus shape without customer workbook content.

### Contract tests

- The root runner covers single-file, directory, proposed-manifest, reviewed-manifest, resume, and proceed-as-supplied paths.
- Author lint CLI covers success, structured findings, malformed manifests, and nonzero exit behavior.
- SCD2 authoring fixtures assert the two-file contract.
- Repeat assembly updates stable nodes and reports changes.
- Sample planning covers types, direct-versus-transformed evidence, shared relationship domains, disjoint union domains, uniqueness, and contradictions.
- Five-row full-graph synthetic acceptance runs 59 models and every applicable test.
- DAB generation uses a 59-model synthetic manifest and asserts all task dependencies.
- DAB task selection excludes indirect relationship tests.
- Genie acceptance verifies profile use from recorded JSONL commands.
- README and example commands execute in temporary work directories.

### Live acceptance

- Local full suites pass in both repositories.
- Drift runs the local campaign corpus when available and matches the portable snapshot.
- Live dbt validation runs against an explicitly selected Databricks profile and disposable schemas.
- The model-per-task Lakeflow Job reaches 59 successful tasks.
- Three cold Genie CLI sessions produce validated durable evidence.
- Workspace-installed runtime file hashes match the reviewed local files.

### Code review

Every implementation task receives scoped functional review. Final review runs full suites,
`git diff --check`, and `smell-review` in both repositories. Existing plan/test copies and notebook
magic comments may be documented as non-production findings; new source duplication and dead code
must be resolved.

## Production acceptance

The repositories are production-ready for mapping-driven code generation when all conditions below hold:

1. Both full local test suites pass.
2. Drift default mode compares code and produces canonical proposals for every supported input format.
3. The 49 physical / 47 logical corpus produces 59 unique relations and preserves all 1,140 field mappings.
4. Proposed manifests remain byte-stable after review.
5. A real accepted, rejected, and deferred decision set produces a separate `reviewed.outputs.json`.
6. Contract-to-dbt completes from both proposed and reviewed manifests.
7. A later reviewed run updates the same model paths generated by an earlier proceed-as-supplied run.
8. Author lint executes through its CLI and reports zero findings for the acceptance project.
9. Five rows per external source load successfully without hidden one-row fallback.
10. All 59 models and every applicable dbt test pass in one live build.
11. The dynamic Lakeflow Job contains and successfully runs 59 model tasks.
12. Drift, contract-only, and resumed-handoff Genie CLI sessions pass from a clean work directory.
13. Browser prompts use the installed skills without internal operator identifiers.
14. Workspace-installed skill hashes match the reviewed commits.
15. README, skill, CLI help, examples, and runbooks pass link and command checks.
16. Both branches receive final independent review with no unresolved critical or important finding.

Production-ready here means the system can generate and sample-validate dbt code from mapping
documents with honest review metadata. It does not claim real-data equivalence, business metric
equivalence, cutover readiness, or production deployment approval.
