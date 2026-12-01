# Oracle SQL: verify a built table against its contract

No reference table is involved. The built table is asserted against its own contract. Replace
`<table>` with the built `catalog.schema.table` and the `<...>` placeholders from the contract's
`x-materialization`. Run the templates for the contract's materialization mode.

## Invariants (every mode)

One per `quality` sql check (and per required column):

```sql
SELECT COUNT(*) AS violations FROM <table> WHERE NOT (<invariant>);
-- pass iff violations = 0
```

## Aggregate rules (assert computable, returns rows)

```sql
SELECT <group_by,> <expr> AS agg FROM <table> [GROUP BY <group_by>];
-- pass iff the query runs and, when grouped, returns at least one row
```

## SCD2 (mode = scd2; needs keys + valid_from + valid_to; current_flag optional)

```sql
-- one current row per business key
SELECT <keys>, COUNT(*) AS n FROM <table> WHERE <current_flag>
GROUP BY <keys> HAVING COUNT(*) > 1;
-- pass iff zero rows

-- no overlapping validity intervals per key
SELECT DISTINCT a.<key0> FROM <table> a JOIN <table> b
  ON <a.k = b.k for each key> AND a.<valid_from> <> b.<valid_from>
WHERE a.<valid_from> < b.<valid_to> AND b.<valid_from> < a.<valid_to>;
-- pass iff zero rows
```

## Merge (mode = merge; needs keys)

```sql
SELECT <keys>, COUNT(*) AS n FROM <table> GROUP BY <keys> HAVING COUNT(*) > 1;
-- pass iff zero rows (one row per key)
```

## Append (mode = append)

Run the invariants. Record `SELECT COUNT(*) FROM <table>` as evidence only, never an equality check
against a reference: an append table legitimately grows.

## Streaming (mode = streaming; needs watermark_column)

Run the invariants over the latest window only:

```sql
... FROM <table> WHERE <watermark> >= (SELECT MAX(<watermark>) FROM <table>) - INTERVAL 1 HOUR
```

## Honesty rules

- A mode with no runnable check returns `unverified` (nothing was asserted). Never a fake pass.
- A missing table returns `environment_blocked`.
- A query that fails on infrastructure (permission, connection) is `environment_blocked`; a query
  that runs and finds violations is `divergent`.
- Never report a pass when nothing ran.
