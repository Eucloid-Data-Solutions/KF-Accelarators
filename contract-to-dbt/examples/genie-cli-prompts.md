# Legacy review-flow Genie Code CLI acceptance prompts

These prompts test proposal, review, and resumed-session compatibility. They are not the primary
current prompts. Use `examples/workspace-genie-prompts.md` for the code-authoritative workflow.

The acceptance runner fills the input, work directory, and selected Databricks profile placeholders.

## Drift-only

```text
Use the installed spec-drift-detector skill to process one Presented workbook from {input}. Write all evidence under {workdir}. Compare only with these explicitly supplied implementation repositories:
{implementation_repos}
Do not infer another repository. Emit every declared relation in the latest canonical spec format and create a native review notebook file inside the work directory. Use status canonical_specs_ready when there are no unresolved reviews, otherwise stop with review_required. Write {workdir}/drift-evidence.json with exactly these fields: status; document_manifest path; canonical_specs as a list of at least two workbook paths; native_review_notebook path; declared_relations as catalog, schema, and table objects; review_counts with proposal, human_review_required, and deferred integers. Every path must name a fresh file inside {workdir}. Every present document-manifest review item must name one output relation.
```

## Contract-only

```text
Use the installed contract-to-dbt skill to process an approved canonical Derived workbook from {input}. Write all evidence under {workdir}. Use the deterministic mapping-document runner with --stop-after-parse to generate fixture sample SQL and runnable dbt, then stop after local dbt parse. Write {workdir}/contract-evidence.json with exactly these fields: status set to dbt_ready; contract_manifest path; dbt_manifest path; runner_state path to state.json; runner_result path to prebuild-result.json; exact_relations as catalog, schema, and table objects. Every path must name a fresh file inside {workdir}. The runner state and result must point to the same manifests and emitted sample SQL. Do not author a separate sample summary.
```

## Resumed handoff

```text
Continue this recorded drift session with the installed contract-to-dbt skill. Use only the canonical specs and relation list in {workdir}/drift-evidence.json. If no matching relation-scoped decisions exist, proceed as supplied and retain every unresolved review item; do not borrow decisions or artifacts from another work directory. Build a new project containing exactly those relations. Do not copy or reuse a broader existing dbt project. Complete fixture sample loading and run dbt build. Every Databricks CLI call must include --profile {databricks_profile}. Use verification catalog `{verification_catalog}` and source schema prefix `{source_schema}` exactly for the disposable run. Do not discover or substitute either value. This acceptance run is explicitly authorised to upload the isolated project and verifier files under the authenticated user's `/Workspace/Users/...` folder, submit one-off verification jobs using that profile, and replace fixture tables only inside that supplied catalog and schema prefix. It does not authorise other workspace changes or deletion. Do not ask for confirmation. Run the installed verifier so it writes the real verdict.json. Write {workdir}/handoff-evidence.json with exactly these fields: status set to equivalent or review_required; session_id set exactly to {session_id}; run_results path; dbt_manifest path; verdict_json path; reviewed_manifest path to reviewed.outputs.json or the reviewed document manifest; review_counts with proposal, human_review_required, deferred, accepted, and rejected integers copied exactly from the reviewed manifest; verdict set to the string value of the top-level `verdict` field in verdict.json, not the whole JSON object; exact_relations as catalog, schema, and table objects. Every evidence path must name a fresh file inside {workdir}. Do not write a separate sample summary. The run results must contain one successful model result for every exact relation and a passing result for every dbt test node. The durable final message must include the derived verdict token and every exact relation in dotted form, omitting an empty catalog, for example `nucleus.Dim_Device`. JSON relation objects do not satisfy this.
```
