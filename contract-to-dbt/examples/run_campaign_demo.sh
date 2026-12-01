#!/usr/bin/env bash
set -euo pipefail

profile="${1:?usage: $0 <databricks-profile> <catalog> [warehouse-id]}"
catalog="${2:?usage: $0 <databricks-profile> <catalog> [warehouse-id]}"
warehouse="${3:-${WAREHOUSE:?set WAREHOUSE or pass a warehouse ID as the third argument}}"
project="${PROJECT:?set PROJECT to the emitted dbt project directory}"
source_schema="${SOURCE_SCHEMA:-campaign_demo_source}"
model_schema="${MODEL_SCHEMA:-campaign_demo_model}"

exec python3 "$(dirname "$0")/../scripts/run_live_demo.py" \
  --project "$project" \
  --profile "$profile" \
  --catalog "$catalog" \
  --source-schema "$source_schema" \
  --model-schema "$model_schema" \
  --warehouse "$warehouse" \
  --select Campaign_conversion_event
