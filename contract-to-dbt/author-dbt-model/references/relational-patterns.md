# Relational model patterns

Use a schema-qualified dbt node ID for each relation dependency. A dependency declared as
`nucleus.Dim_Campaign` is `ref('nucleus__Dim_Campaign')`. Do not read an internal output with
`source()` or a catalog-qualified SQL relation.

```sql
-- join
select s.CampaignKey, d.Channel
from {{ ref('nucleus__Fact_Campaign') }} s
left join {{ ref('nucleus__Dim_Campaign') }} d on s.CampaignKey = d.CampaignKey
```

```sql
-- union
select CampaignKey, 'campaign' as SourceKind from {{ ref('nucleus__Dim_Campaign') }}
union all
select CanvasKey as CampaignKey, 'canvas' as SourceKind from {{ ref('nucleus__Dim_Canvas') }}
```

For an aggregate, group only by declared output columns that are not aggregates. Every selected
non-aggregate expression belongs in `group by`; do not add a helper output that is absent from the
contract.

Canonical contracts may carry `x-relation-logic`. Use each entry to build the relation CTE before
the target projection:

- `source_schema` and `source_table` identify the mapped source.
- `source_transform` is the pre-source SQL and must be preserved in the CTE.
- `temporary_name` is the authored source alias.
- `join_type` and `join_condition` define the join exactly.
- `where_clause` is the authored filter.
- A `projection` entry reads the exact `source_table` relation with `ref()`.

Do not replace present relation logic with a guessed source, join, alias, or filter. If a field is
blank, leave it blank and follow the remaining contract metadata.

```sql
select CampaignKey, count(*) as EventCount
from {{ ref('nucleus__Fact_Campaign') }}
group by CampaignKey
```
