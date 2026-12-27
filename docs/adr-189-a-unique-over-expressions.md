# ADR-189: a UNIQUE over expressions, and over some of a table's rows

**Date:** 2026-12-27 · **Status:** accepted, built · **Goes on from:** ADR-057, ADR-174

`CREATE UNIQUE INDEX ON users (lower(email))` keeps one account an address, however it is typed.
`CREATE UNIQUE INDEX ON users (email) WHERE deleted_at IS NULL` keeps one *live* account an address, and lets deleted ones stay. Rails,
Django (`UniqueConstraint(condition=…)`), Prisma and Alembic write both, and both were refused, so an application's schema stopped there, and
so did the load of its `pg_dump`.

## How

- **A part that isn't a column alone is a computed column of its UNIQUE** (`over.rs`). It stands among the UNIQUE's columns under a name that
  starts with a sign no name in SQL has, and that says how it is shown and worked out. What goes by a UNIQUE's columns finds no column of that
  name and passes it by: a FOREIGN KEY's parent, the planner's keys, the semantic layer's joins. What checks rows asks for the column by
  that name, as for any other, and it is worked out there from the rows at hand.
- **The WHERE is in the parts**: `CASE WHEN deleted_at IS NULL THEN email END`. A row that doesn't meet it has NULL there, and a NULL meets no
  other row's. So a write's rows, a transaction's locks on values, a follower's look at the leader's values and the check of a table that is
  there already all hold for some of the rows as they did for all.
- **A look for who holds a value goes by the columns it can.** Where a part holds a column's value (`email` above), rows are found by that column
  and the expression is asked of those found. A UNIQUE over expressions alone reads the table's columns that it is over, once a statement.
- **Its functions must answer the same each time** (42P17 otherwise), and may read no other rows, as Postgres has it. What is worked out on a
  zone's clock is refused so too (`at::date` of a TIMESTAMPTZ), since a query in another session's zone would look for another value; the clock
  of a zone it names is taken (`(at AT TIME ZONE 'UTC')::date`), and a time it writes with no zone is kept as the instant its maker's session reads.
- `ON CONFLICT (lower(email)) WHERE deleted_at IS NULL DO …` finds its UNIQUE as Postgres does: the same keys in any order, and a WHERE that says
  each condition of the index's. No such UNIQUE is 42P10. A hook of the dialect writes such a target in names, since the parser takes names alone there.
  Where its text isn't the index's own, it is read as a `CREATE UNIQUE INDEX` of the same keys is, its times on the session's clock, and compared by
  plan (`write::target_told`, `over::meant`): `at >= '2024-01-01'`, `n > 0::INTEGER` and `lower((email))` are what the index says in other words.
- A `RENAME COLUMN` rewrites its texts, `DROP COLUMN` takes the UNIQUE along, and `ALTER COLUMN … TYPE` proves it again.
- `pg_index`, `pg_indexes`, `pg_get_indexdef`, `SHOW CREATE INDEX` and `information_schema` say it as Postgres does.

A table with such a UNIQUE needs lake format 41 (`format::COMPUTED_KEYS`): a node from before can't check it, so it doesn't write there.
- **`CREATE TABLE a (LIKE b INCLUDING INDEXES)`** takes them with b's key and its other UNIQUEs, each named for the new table, as in Postgres:
  a CREATE TABLE has no words for them, so they ride on the parse (`rules::create::Carried`), as a table's EXPECT checks do.

## What stays

- `NULLS NOT DISTINCT`, `INCLUDE` and operator classes are refused by name. So is a UNIQUE over a jsonb value that is worked out
  (`data -> 'id'`) or that a WHERE is asked before: it is kept as text, and one value has several. `data ->> 'id'` is taken.
- Where two UNIQUEs for some rows both fit a target, a conflict on the second is refused (23505), where Postgres takes either.
- Postgres also infers an index whose WHERE *follows* from the target's (`n > 5` from `n > 10`); here the target says each condition as the index does.
- A project's table says its UNIQUEs over columns alone.

## Checked

`tests/forms/unique_parts.slt`, with Postgres 16's answers, and invariant 668's tests.
