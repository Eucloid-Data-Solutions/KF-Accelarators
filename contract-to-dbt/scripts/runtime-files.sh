#!/usr/bin/env bash
# Print the files installed in a user-facing copy of this pack.

runtime_files() {
  find README.md assets author-dbt-model contract-to-dbt emit-dbt-project examples \
    parse-mapping-spec verify-against-contract scripts/package.sh scripts/install.sh \
    scripts/runtime-files.sh scripts/pii_classification.py scripts/run_live_demo.py scripts/generate_dbt_bundle.py \
    scripts/sql_validation.py \
    scripts/generate_campaign_dbt_bundle.py scripts/run_mapping_document_e2e.py \
    scripts/run_genie_cli_acceptance.py -type f \
    -not -path '*/.superpowers/*' -not -path '*/docs/*' -not -path '*/plans/*' \
    -not -path '*/specs/*' -not -path '*/reports/*' -not -path '*/tests/*' \
    -not -path '*/.pytest_cache/*' -not -path '*/__pycache__/*' \
    -not -path '*/slopo-report/*' -not -path '*/smell-review*' \
    -not -name 'slopo*' -not -name '*smell*' -print | sed 's#^./##' | LC_ALL=C sort
}
