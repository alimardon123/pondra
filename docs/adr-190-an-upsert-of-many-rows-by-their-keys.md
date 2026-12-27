# ADR-190: a write of many rows is worked out from their keys' rows

**Date:** 2026-12-27 · **Status:** accepted, built · **Goes on from:** ADR-036 §6, ADR-067 §7, ADR-184

`INSERT INTO t VALUES (…), (…) ON CONFLICT (id) DO UPDATE SET n = excluded.n` with 500 rows took 19 ms, and Postgres takes 1.6. An
upsert of one row has been worked out from its key's row since ADR-036: read it, change it, append it, no plan. One of two rows went the
long way: a `MERGE` planned as a join of the rows with the table, run at the table's leader under the lake's lock, one after the
other. Yet an ORM writes many rows at once (`bulk_create(update_conflicts=True)`, `insert_all`, `upsert_all`), and so does nearly every
loader.

## The same way for up to 1,000 rows

An upsert whose rows are `VALUES` that read nothing but themselves, on the table's key, into a table whose keys are looked up at once
(`serve::batched`), goes the way of a one-row upsert (`txn::upsert_point`), each step over all its rows:

1. **Its rows are worked out and checked once**, before any lock, as an `INSERT`'s are. A `DO UPDATE` whose rows give a key twice is
   refused (21000); a `DO NOTHING` keeps the first.
2. **Its keys are locked and their rows read**, in one lookup. If one moved since, they are read again.
3. **The rows that are there get their new versions** from the `SET`, worked out over all of them at once, each beside its proposed row
   as `excluded`. A `DO UPDATE … WHERE` is worked out first, and the rows it isn't true for stay as they are. **The others go in** as they
   were proposed.
4. **They are appended by the node itself**, so many writers share a flush, and only those that meet at a key wait for each other.

In a transaction a `DO NOTHING` still locks only the keys it adds, and waits for a writer that holds one it found (ADR-184).

`RETURNING` answers the rows in the order they were given, whichever were there, as Postgres does: a program takes the answer at
a place for the row it sent there.

## Changes whose rows come with them

`UPDATE t SET q = v.q FROM (VALUES (1, 10), (2, 20)) AS v (id, q) WHERE t.id = v.id` is how SQLAlchemy, Rails and hand-written loaders
change many rows, each to a value of its own; psycopg's users write `unnest($1, $2)` and `json_to_recordset($1)` there. It is the same
question: some rows, and a key for each. So an `UPDATE … FROM`, a `DELETE … USING` and a MERGE with one `WHEN MATCHED` go the same way
(`change::Merge::brings`), where:

- the source reads nothing but itself: `VALUES`, `unnest`, `generate_series`, the JSON record functions, and a query over those;
- it is matched on the whole key, each column against one of the source's of a like type. What else the `WHERE` says is asked of each
  pair of rows, once the table's are read;
- no key comes twice. SQL then says what Postgres leaves open: 21000.

The source is worked out once, before any lock. The table's rows are then locked, read and changed as those of `WHERE id IN (…)`, with
the source's row beside each for the `SET` to read.

## What stays planned

More than 1,000 rows, where one join is quicker than the lookups. Rows from a table, or with a function that may read one. A conflict on
a `UNIQUE`, an upsert into a table that has one, and a change that gives it a value: who holds its values is its leader's to say (ADR-187). A `SET` or a `WHERE` that only SQL works out,
such as one with a subquery.

## Measured

One client of psycopg on 4 cores, a table of 20,000 rows, a lake on the local disk (2026-12-27):

| 500 rows, ms a statement | Before | Now | Postgres 16 |
|---|---|---|---|
| `INSERT … VALUES … ON CONFLICT DO UPDATE` | 18.1 | 9.8 | 2.1 |
| the same with 1,500 parameters | 22.9 | 13.5 | 4.3 |
| `UPDATE … FROM (VALUES …)` | 25.7 | 10.7 | 2.9 |
| the same with 1,000 parameters | 42.2 | 16.6 | 4.4 |
| `MERGE … USING (VALUES …) WHEN MATCHED THEN UPDATE` | 14.6 | 6.3 | 0.7 |
