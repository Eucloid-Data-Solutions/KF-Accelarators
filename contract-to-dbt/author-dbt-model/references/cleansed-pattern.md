# Cleansed pattern (batch projection)

For a contract whose `x-materialization.mode` is `batch` (the Kingfisher Cleansed revision, and any
non-SCD2 mapping). No history, no Meta_ columns, no snapshot.

## Shape
- A typed, renamed projection of the source: cast each column to its contract `physicalType` and
  rename from its `x-source-field`.
- Preserve the source row grain (one output row per source row).
- Convert empty strings to NULL where the brief says so.
- Read the upstream via `{{ source('raw', '<table>') }}`, never a raw `catalog.schema.table` string.

## Naming precedence (this is the rule the conventions do not spell out)
The contract's column names are AUTHORITATIVE. They are the customer's declared target schema (the
`Cleansed Field Name` values), so emit them exactly as the contract gives them, even when they are
camelCase (e.g. `CampaignId`, `UpdatedDateTime`). Do NOT re-case a contract-specified name to
snake_case. The snake_case convention applies only to columns YOU introduce that the contract does
not name. A contract-specified name is never a naming-convention violation.

## Example
```sql
{{ config(materialized='view') }}
select
  cast(CampaignId as bigint)      as CampaignId,
  cast(UpdatedDateTime as timestamp) as UpdatedDateTime,
  {{ empty_to_null('Name') }}     as Name
from {{ source('raw', 'braze_campaign') }}
```
