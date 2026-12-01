---
name: verify-against-contract
description: Verify an emitted dbt project by running dbt build (enforced contracts, tests) and reducing run_results to an honest verdict. Use after emit-dbt-project.
---

# verify-against-contract

dbt-native verification: the emitted project already carries enforced contracts (`+contract:
enforced`), `not_null`/`unique` tests, and a one-current-per-key test for each SCD2 table. Running
`dbt build` runs all of them; the verdict is dbt's own result, reduced by `scripts/verdict.py`.

## Steps

1. Make sure the emitted project is in the shared workdir, `/Workspace/Users/<you>/kf-verify-run/project`.
   Copy `scripts/verdict.py` to `/Workspace/Users/<you>/kf-verify-run/scripts/verdict.py`.
2. **Preflight the seed schema first:** `python scripts/seed_sources.py --check <project_dir>`. It
   errors if the seed source schema is missing or still the unconfirmed placeholder
   `contract_verify_tmp`; if so, re-emit with `C2DBT_SOURCE_SCHEMA` set to the real schema before you
   build. (The `verify_notebook.py` sandbox is exempt: it owns the placeholder and sets its own catalog.)
3. Run the build for the runtime:
   - **Genie Code**: the `executeCode` sandbox has no warehouse credentials, so run
     `scripts/verify_notebook.py` as a notebook (it executes with your workspace auth). Pass the
     `workdir` and the SQL-warehouse `http_path` widgets. The emitted source schema must start with
     `tmp_` or contain `_seed`, `_test`, `_demo`, or `_tmp`; use a name such as
     `kf_campaign_demo_seed`. The notebook sets `C2DBT_VERIFY_CATALOG` and
     `C2DBT_VERIFY_SCHEMA_PREFIX` only for this disposable run, so each declared production schema
     maps to `<prefix>__<declared_schema>` without changing production relation configuration.
     `sample_rows` defaults to `5`, creating
     deterministic rows so casts and DQ tests execute. The pack loads its bundled predicted raw dbt
     source manifests automatically. Use comma-separated paths in the `raw_sources` widget to
     override that snapshot. A matching table uses its declared columns
     and SQL types; a missing `data_type` and every unmatched table fall back to STRING. Bare
     `decimal` becomes `decimal(10,0)`. Set `sample_rows` to `0` to replace old sample tables. Negative values fail before
     the build. A missing `seed_sources.py` produces `unverified`. Any sample SQL failure produces
     `environment_blocked` and stops before dbt. ASK which warehouse/profile, never assume.
     For a serverless notebook job, install `dbt-databricks==1.9.0` in the job environment. Do not
     use inline `%pip` followed by `restartPython`; the restart can discard the remaining source
     notebook execution.
   - **dbt Wizard**: run `dbt build` natively against the configured warehouse.
   - **Claude Code**: run `dbt build` through the `databricks`-authenticated environment; ASK the profile.
4. Read the verdict from `verdict.json` (or `dbt_verdict(...)` on the parsed `run_results.json`).

The notebook deletes any prior `target/run_results.json` before the current dbt commands. It records
the parse and build return codes. A failed parse stops before build and reports `unverified` or
`environment_blocked` from current output. A failed build uses current fail, error, or warning results
when present. Without trustworthy results, known platform failures are `environment_blocked` and an
unknown command failure is `unverified`. Empty, skipped-only, and mixed success-plus-skipped results
are `unverified`. A warning result is never `equivalent`.
Likewise, a matched source with `meta.predicted: false` or a matched table with
`meta.schema_evidence: missing` makes an otherwise successful verification `unverified` and appears
in `verdict.json.seed_warnings`.

## Verdicts (tri-state, honest)

- `equivalent` : `dbt build` ran clean (all contracts + tests passed) and no review item remains.
- `review_required` : `dbt build` ran clean, but proposal, human-review-required, or deferred items
  remain in `contract-manifest.json`. SQL execution does not resolve those business decisions.
- `divergent` : a test or contract failed (state which from `run_results.json`).
- `environment_blocked` : a known connection, authentication, permission, warehouse, catalog, or
  source-environment failure prevented verification.
- `unverified` : dbt is missing, result evidence is missing or unreadable, or the failure is unknown.
  Say why. A recognised unavailable warehouse, connection, or authentication failure is
  `environment_blocked`, not `unverified`.

Never launder a pass: a build that did not run is `unverified`, never `equivalent`. See
`references/oracle-sql.md` only if you need a manual probe where `dbt build` cannot run.

For local SQL generation, sample replacement requires the explicit form
`python scripts/seed_sources.py <project_dir> <catalog> --sample-mode --sample-rows 5`.
The bundled raw-source snapshot is the default. Repeat `--raw-sources` for explicit replacement files. The legacy
form without `--sample-mode` creates missing empty tables with `IF NOT EXISTS` and does not replace
data.

State `sample_rows_per_table`, `sample_rows_requested`, `sample_rows_loaded`, and `review_summary`
from `verdict.json` in the final summary. Requested and loaded use total rows across all source
tables. Loaded records only completed INSERT statements.
