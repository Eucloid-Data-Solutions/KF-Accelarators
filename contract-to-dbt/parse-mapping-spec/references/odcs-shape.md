# ODCS contract shape

`contract.yaml` is an ODCS v3.1.0 `DataContract`. One `schema` object is the target table, its
`properties` are the columns, its `quality` list holds one `sql` NOT NULL check per required column,
and `customProperties` carry the conversion target, provenance, and the materialization.

- `x-conversion-target` : always `dbt` for this pack.
- `x-provenance` : `authored` (the contract is authored from the spec, not derived from source).
- `x-materialization` : `mode: scd2`, the `keys` list, and `valid_from`/`valid_to`/`current_flag`.

Code-authoritative layer contracts also carry:

- `x-relation`: the resolved physical `{catalog, schema, table}` from live code.
- `x-mapped-relation` and `x-mapped-node-id`: the earlier mapping identity.
- `x-layer`: `bronze`, `silver`, `gold`, or `lite_gold`.
- `x-workbook-metadata`: Header, Version History, and template metadata.
- `x-code-generation`, `x-code-fidelity`, and `x-selected-implementation`: code evidence.
- `x-review-summary` and `x-review-items`: one structured item for every visible review cell.

Each code-authoritative property carries `description`, `x-source-contributors`, and
`x-mapping-metadata`. Mapping metadata preserves PII, UC tags, FK details, DQ rules, comments,
samples, lengths, precision, and source metadata.

Legacy canonical document contracts carry:

- `x-relation` : `{catalog, schema, table}` from the current Cleansed Header.
- `x-layer` : `served` for the current Cleansed canonical output.
- `x-dependencies` : declared upstream relation names from `document.outputs.json`.
- `x-external-sources` : entries with `relation` (the original input relation) and `source_name`
  (the deterministic model-safe name used in `source('raw', source_name)`).
- `x-review-summary` and `x-review-items` : unresolved workbook review markers.

Each canonical property has `x-source-contributors`, a list of the source relation, source field,
and transformation logic from every mapping row that contributes to its target. Target fields are
grouped case-insensitively before this property list is emitted.

`parse_document_manifest()` writes `contract-manifest.json` as a list of entries. Each entry has
`relation`, safe qualified `node_id`, `contract`, `brief`, `dependencies`, `external_sources`, and
`review_summary`.
The node identifier is an internal filename key. It does not replace the declared relation stored in
`x-relation`.

A property has `name` and `physicalType`; add `required: true` for a non-nullable column and
`primaryKey: true` for each key column. Add `unique: true` only when the table has exactly one primary
key. Composite keys use one model-level `dbt_utils.unique_combination_of_columns` test. Omit fields
that do not apply. Do not emit `false` or empty values for them.

## Filled example (the synthetic sample)

```yaml
apiVersion: v3.1.0
kind: DataContract
version: 1.0.0
status: draft
schema:
- name: bronze_demo.sales.orders_v1
  logicalType: object
  physicalType: table
  properties:
  - name: order_id
    physicalType: BIGINT
    required: true
    primaryKey: true
    unique: true
  - name: customer_id
    physicalType: BIGINT
    required: true
  - name: order_ts
    physicalType: TIMESTAMP
    required: true
  - name: amount
    physicalType: DOUBLE
  - name: status
    physicalType: STRING
  - name: Meta_ValidFromDateTime
    physicalType: TIMESTAMP
    required: true
  - name: Meta_ValidToDateTime
    physicalType: TIMESTAMP
  - name: Meta_IsCurrent
    physicalType: BOOLEAN
    required: true
  quality:
  - type: sql
    description: order_id IS NOT NULL
    query: SELECT COUNT(*) FROM {object} WHERE NOT (order_id IS NOT NULL)
    mustBe: 0
customProperties:
- property: x-conversion-target
  value: dbt
- property: x-provenance
  value: authored
- property: x-materialization
  value:
    mode: scd2
    keys:
    - order_id
    - order_ts
    valid_from: Meta_ValidFromDateTime
    valid_to: Meta_ValidToDateTime
    current_flag: Meta_IsCurrent
    watermark_column: ''
    provenance: authored
```

The `quality` block above is truncated to one check for brevity, emit one per required column.
