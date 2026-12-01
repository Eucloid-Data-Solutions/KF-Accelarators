# Generic Mapping Document End-to-End Pipeline

## Status

Approved in conversation on 9 October 2026. This design covers changes across
`spec-drift-detector` and `contract-to-dbt-skills`.

## Purpose

Build a reusable pipeline that accepts one mapping document, upgrades its mappings into the
approved current workbook format, supports human review, and produces runnable dbt. Campaign
documents are the first acceptance corpus. Production logic must not contain campaign names,
fixed document counts, or fixed model counts.

The canonical workbook is a deliverable. It is not a temporary representation used only to reach
dbt. A downstream consumer must be able to use it without the original workbook.

## Unit of Work

One run starts with one mapping document. The document can declare several publishable relations.
The run produces one canonical workbook per relation plus one manifest for the document.

Example: a Presented mapping can declare an intermediate table and a served view. Both become
canonical workbooks. Their published catalog, schema, and table names remain those declared in the
input document.

Directory mode invokes the same document workflow repeatedly. It does not use a separate campaign
conversion path.

## Supported Input Families

The first implementation supports the mapping families already present in the two tools or in the
campaign acceptance corpus:

- Bronze mappings with `Header` and `Attributes` sheets.
- Cleansed mappings with `Source to Cleansed - Header` and
  `Source to Cleansed - Attributes` sheets.
- Presented mappings with `Base Object to Table Mapping`, `Integrated`, and `Presented` sheets.
- Derived mappings with `Base Object to Table Mapping` and `Derived View` sheets.

Detection uses workbook sheet shape and required labels. It must not depend on a campaign filename.
An unrecognised document fails with the missing shape or labels in the error.

## Canonical Spec Output

Every proposed and approved workbook uses the latest packaged campaign-format template. The caller
can pin a newer approved template explicitly. The input workbook is never used as the output
template unless it already matches the pinned current format.

The writer copies the template package and edits only the approved worksheet cells and XML parts.
It preserves workbook formulas, styles, validation, relationships, and custom XML.

Each output workbook describes one publishable relation. It contains all mappings needed for that
relation:

- source relation and source field;
- target field and type;
- key, nullability, PII, and data-quality rules;
- transformation logic and filters;
- join or union contributors, including multiple contributors to one target field;
- review status and reviewer notes.

Information that has no dedicated current-format column is recorded in `Transformation Logic` or
`Comments`. The document manifest repeats provenance and dependency data for automation, but it
cannot be the only place where a business mapping survives.

The manifest maps each canonical output back to the input workbook, sheet, row, and cell. It also
records dependencies between the relations emitted from the document.

## Target Identity

The target catalog, schema, and table declared inside the current input specification are
authoritative. The pipeline does not add prefixes, change case, or invent collision suffixes.

The filename is validation evidence. A mismatch between the filename and declared target produces
`HUMAN REVIEW REQUIRED`. Code generation can continue with the declared target unless review changes
the canonical workbook.

dbt can require unique node identifiers when two declared relations share a leaf table name. In
that case, the SQL filename and internal node identifier can include the schema. dbt `alias`,
database, and schema configuration must still publish the exact declared relation name. The internal
identifier is recorded in the manifest and never written into the target-name cells of the spec.

## Normalised Mapping Graph

Input-specific parsing ends at one internal graph. The graph contains:

- declared relations and materialization;
- target fields with their declared types and rules;
- source contributors for each target field;
- relation dependencies, joins, unions, filters, and aggregations;
- source-cell provenance;
- format warnings and unresolved conflicts.

Cleansed, Presented, and Derived parsers populate the same graph. Workbook writing, review,
contract generation, sample generation, and dbt generation consume that graph or its canonical
workbook representation. They do not branch on the original input family.

The graph preserves repeated contributors to the same target field. It does not silently choose one
row when union inputs or conflicting mappings supply several rows.

## Drift Review

Deterministic suggested changes add `PROPOSAL` to the canonical workbook's `Comments` column.
Ambiguous mappings, missing type detail, name mismatches, and conflicting contributor rows add
`HUMAN REVIEW REQUIRED`.

The native review notebook provides Accept, Reject, and Defer controls:

- Accept applies the proposal and records the decision.
- Reject retains the declared value and records why.
- Defer retains the declared value and records the unresolved item.

Unresolved items do not prevent code generation. Contract-to-dbt reports their count, explains the
assumption it proposes, and asks the runner what to do. If the runner proceeds without resolving
them, the declared current value is used and the assumption remains visible in the output manifest.
Verification must report `review_required` or `unverified` where an unresolved value prevents an
honest build result.

## Contract and dbt Generation

Contract-to-dbt parses canonical workbooks only. It emits one contract entry and one dbt model for
each declared relation in the document manifest.

The contract retains transformation, dependency, and provenance information through explicit custom
properties. dbt generation supports projection, join, union, and aggregate relations. Materialization
comes from the canonical spec. Internal dependencies use `ref()`. Only external leaf relations use
`source()`.

The emitter must not fabricate a raw source for a model whose inputs are other models in the same
document or directory run. It must not change relation names to resolve a dbt node collision. It uses
an internal qualified node identifier and publishes the declared alias in the declared schema.

Every generated project contains dbt constraints and tests derived from the canonical spec. Review
status and unresolved assumptions are included in the project manifest.

## Sample Data and Execution

Sample generation works from external leaf contracts. It does not create sample tables for relations
produced by upstream dbt models.

Known scalar and fully described complex types receive deterministic values. An incomplete type such
as an unshaped `STRUCT` produces `HUMAN REVIEW REQUIRED`; the generator does not invent its fields.

Each document run executes `dbt parse` and `dbt build` over the full document dependency graph. A
directory run can also assemble the document projects into one project and build the combined graph.
Persisted evidence records the exact project, contract fingerprint, sample counts, parse result, build
result, and dbt run results used for the verdict.

Workspace deployment creates tasks from the manifest. Each dbt model task declares dependencies on
its upstream model tasks. No task count is fixed in source code.

## Single-Document and Directory Modes

Single-document mode is the primary interface. It returns a run directory containing:

- canonical proposed workbooks;
- review and decision artifacts;
- approved canonical workbooks;
- contracts and dbt project;
- sample and verification evidence;
- one document manifest.

Directory mode calls single-document mode for each input and combines the resulting manifests. It
continues after a document failure and writes a summary of passed, review-required, and failed
documents.

Directory mode groups outputs by declared relation identity. Semantically identical copies coalesce
and retain all source paths. Different mappings for the same declared relation become a review-required
conflict. Directory mode does not select one or create a suffixed target name.

## Failure Behaviour

An unreadable workbook, unknown format, or missing declared target stops that document with a precise
error. Other documents in a directory run continue.

No stage silently drops a mapping row. Every parsed source mapping must appear in a canonical output
or in a reported conflict. The manifest includes counts that allow this coverage check.

No stage silently corrects a name mismatch. The declared workbook target remains authoritative until
review changes the canonical spec.

No stage reports equivalence from missing, stale, malformed, or skipped dbt evidence.

## Acceptance Checks

Automated tests use small generated fixtures for each workbook family. They cover:

- workbook-family detection and precise failures;
- canonical target identity and filename mismatch review;
- Presented intermediate and served relations;
- Derived joins, unions, filters, aggregations, and repeated contributors;
- current-format workbook emission and parse-back equality;
- proposal decisions and comment markers;
- contract preservation of the mapping graph;
- exact published relation names with qualified internal dbt identifiers;
- sample generation for external leaves only;
- resolved dbt references and dynamic workspace dependencies;
- `dbt parse` and `dbt build` for a document graph;
- duplicate coalescing and conflicting duplicate review.

The full suites in both repositories run after scoped tests. Local acceptance also runs against the
campaign corpus without adding customer workbooks to git.

Acceptance uses three agent runtimes:

- local supervised subagents for fast task-level implementation and review;
- non-interactive Genie Code CLI sessions for repeatable cold skill invocation and saved-session
  handoff evidence;
- browser Genie Code for the final end-user workflow.

Genie Code CLI tests run with workspace-write sandboxing and automatic approval review. They do not
use the dangerous sandbox bypass. Each run stores the JSONL event stream, the final agent message,
and produced artifact paths. Databricks operations inside the run use the explicitly selected `vm`
profile.

## Campaign Corpus

`/Users/eoin/Downloads/kf_campaigns` is the first real acceptance corpus. On 9 October 2026 it
contains 49 physical workbooks:

- 29 Cleansed mappings, including five legacy PII-header variants;
- 14 Presented mappings;
- six Derived mappings.

The three physical `dim_campaign` downloads are semantically identical and represent one logical
document. Directory mode should therefore report 47 logical documents. The 12 unique Presented
documents each declare two relations, so the corpus should produce about 59 canonical relation
workbooks. The exact count is verified from parsed manifests rather than embedded in production code.

Acceptance requires exact published names including `nucleus.Dim_Campaign`,
`marketing_and_behaviour.dim_campaign`, `nucleus.Dim_Campaign_Tag`, and
`marketing_and_behaviour.dim_campaign_tag`.

Known filename and declared-target mismatches must appear as review items. They are not silently
corrected.

## Out of Scope

- Modifying source mapping documents in place.
- Guessing missing complex-type shapes or missing target identity.
- Adding campaign-specific parsing branches or fixed estate counts.
- Production source-to-target data reconciliation. This design verifies generated samples and dbt
  contract tests. Real-data reconciliation is a later migration-factory stage.
