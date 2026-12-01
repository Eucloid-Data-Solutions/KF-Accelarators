# Specification-to-dbt live demo

Open Genie Chat in the Databricks workspace. Genie Chat is the default interaction mode. Use one
conversation for the full demo. Attach the specifications and implementation repositories.

Use the two prompts in `examples/workspace-genie-prompts.md`.

## Correct the specifications

Paste Prompt 1. Genie compares the specifications with the code and writes corrected layer
workbooks plus an inconsistency report.

Make sure that the response shows:

- The number of workbooks and relations.
- The inconsistency count.
- The corrected specification and manifest paths.

## Generate and verify dbt

Before you paste Prompt 2, select the target path and disposable source schema. Paste Prompt 2. Genie
adds to the dbt project at that path, or creates a new project when the path is empty, then runs the
dbt checks.

Make sure that the response shows:

- Exact published relation names.
- Model and test results.
- Inconsistency counts carried from the detector.
- Sample counts.
- The final verdict.
- Evidence paths.

The expected final verdict reflects the dbt build and any missing executable facts. Detector
findings remain evidence; they do not require another approval step.
