# Bronze data type to Spark type

The `Bronze Data Type` cell uses a small controlled vocabulary. Map it to the Spark type:

| Bronze Data Type | Spark type |
|------------------|------------|
| string | STRING |
| bigint, long | BIGINT |
| integer, int | INT |
| smallint, short | SMALLINT |
| timestamp | TIMESTAMP |
| date | DATE |
| boolean, bool | BOOLEAN |
| double | DOUBLE |
| float | FLOAT |
| decimal | DECIMAL |
| binary | BINARY |
| map | MAP<STRING,STRING> |
| array | ARRAY<STRING> |
| struct | STRUCT |

The parser also accepts parameterised `map<...>`, `array<...>`, `struct<...>`, and `decimal(p,s)`
types. It preserves their complete shape.

Rule: an unlisted type is an error, not a STRING default. A silent default ships a wrong schema, so
stop and ask instead.
