# ADR-194: a WITH that writes a table may read it

**Date:** 2026-12-27 · **Status:** accepted, built · **Goes on from:** ADR-067, ADR-166

"The row with this name, and make it if there is none" is one statement in Postgres:

```sql
WITH made AS (
  INSERT INTO tags (name) VALUES ('blue') ON CONFLICT (name) DO NOTHING RETURNING id
)
SELECT id FROM made
UNION ALL
SELECT id FROM tags WHERE name = 'blue'
```

Here it was refused (0A000), as was every WITH in which one part wrote a table and another read or wrote it. Every part of a
statement sees the data as it was before the statement, and a part that ran after a write would have seen the write.

## A read puts the writes aside

The parts still run one after the other. While one reads, what the parts before it wrote is out of its transaction's sight
(`txn::reading_as`): the kept rows and keys of each table that changed since the statement began, and the pointers of the transaction's
own tables. They go back when the part has read, has failed, or is dropped midway. So every way to read a table, a plan, a key looked
up, a column of a `UNIQUE`, a view, reads as it did before the statement, with nothing of its own to know about it. It costs a copy of
the lists of kept rows, not of the rows, and only in a statement whose WITH writes before another part reads.

This holds for all that a write changed, and not only for the table it names. A `DELETE` whose `ON DELETE CASCADE` took other rows was
seen by a later part that read those.

What another statement of the same transaction wrote meanwhile would be lost, and a `COMMIT` would leave the statement's rows out, so both
wait until they are back (`txn::all_there`). A client sends one statement at a time, so this meets only a program that shares one session
between two requests.

## A write after a write

- **An `INSERT` that reads a table which was written before it** is run as two: its query, with the writes aside, then the `INSERT` of
  its rows. `VALUES` with a subquery stays refused, since such a row may say `DEFAULT`, and so does a `RETURNING` with one.
- **Rows added to a table written before** go in as they are, so `WITH d AS (DELETE … RETURNING *) INSERT INTO` the same table works.
- **An `UPDATE`, a `DELETE`, a `MERGE` or an upsert of a table written before** changes other rows of it, as the two halves of a transfer
  do. If it meets a row that an earlier part added or changed, the statement is refused and writes nothing (`txn::beside`). Postgres
  leaves such a row as the first part made it, and says nothing.

Refused as before: a write that reads such a table beside its own, and a part that locks rows of one.
