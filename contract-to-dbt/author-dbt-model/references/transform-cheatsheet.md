# Transform cheat-sheet

The constraint brief carries the per-column specifics verbatim. This is the vocabulary for turning
common source phrasings into Databricks SQL.

| Source phrasing | Databricks SQL |
|-----------------|----------------|
| `timestamp_millis(x)` | `timestamp_millis(x)` (already Databricks) |
| epoch seconds to timestamp | `cast(from_unixtime(x) as timestamp)` |
| empty string to NULL | `{{ empty_to_null(col) }}` |
| JSON path extraction | `get_json_object(col, '$.path')` or `{{ explode_param('param', [...]) }}` |
| safe numeric cast | `try_cast(x as <type>)` |
| xxhash over key columns | `{{ scd2_hash([...]) }}` |
| trim and upper | `upper(trim(x))` |

Rules: prefer a macro over an inline expression where one exists. Use `try_cast` when the source
may hold dirty values. Keep the transform faithful to the brief, do not editorialise the logic.

## Complex types (MAP / ARRAY / STRUCT) - never a plain cast

Databricks cannot `cast(<string> as map<...>)` (or array/struct); it fails with
`DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION`. Parse the source instead:

- `map<string,string>` / `struct`: `from_json(<col>, 'map<string,string>') as <col>`
- `array<...>`: `from_json(<col>, 'array<...>')`, or `split(<col>, ',')` when it is a delimited string.

The contract's `physicalType` tells you the target complex type; put it in the `from_json` schema string.
A naive `cast` to a complex type is flagged by `verify-against-contract/scripts/author_lint.py`.
