# Genie Chat prompts

Open Genie Chat in the Databricks workspace. Chat is the default interaction mode. Attach these
inputs to one conversation:

- The mapping specifications.
- The implementation repositories.

Paste these prompts in order.

## Prompt 1: correct the specifications

```text
Use the installed spec-drift-detector skill. Compare the attached specifications with the attached
implementation repositories. Code is authoritative. Write one corrected Bronze, Silver, Gold, or
Lite Gold specification for every relation and highlight every inconsistency found. Write the output
manifest with code_authoritative set to true. Report the corrected specification paths, relation
count, and inconsistency count. Stop after producing the corrected specifications.
```

## Prompt 2: generate and verify dbt

```text
Use the installed contract-to-dbt skill with the corrected manifest from the previous step. Generate
every declared model. If the target path already contains a dbt project, add or update the generated
models there. Otherwise create a new dbt project at that path. Preserve relation names, dependencies,
contract columns, descriptions, DQ rules, and mapping metadata. Run author lint, dbt parse, and dbt
build with deterministic sample data in the selected disposable source schema. Report the published
relations, model and test results, sample counts, evidence paths, and final verdict.
```
