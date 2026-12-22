# ADR-090: An added column has its value in every row

**Date:** 2026-12-22 · **Status:** accepted, built · **Builds on:** ADR-022 (a column added with no file rewritten),
step 10's `ADD PRIMARY KEY` (a table made again with its rows, `src/replace.rs`).

## Context

`ALTER TABLE t ADD COLUMN c INT NOT NULL DEFAULT 0` was refused (0A000), and so was one with a `DEFAULT`, a `SERIAL` or
an identity. Every migration tool writes such statements. A file without a column reads as NULL in it, so the rows there
had no value to show.

Postgres 16 gives those rows the value. It keeps a constant beside the table and reads it in the rows from before, and
writes the table again for a value that is each row's own. Keeping a constant beside the table here would have to be
known to everything that reads a file: the scans, the point reads, the statistics that skip files, the feed, and the
engines that read the table's Delta and Iceberg copies.

## Decision

1. **The value is written into the rows.** Nothing that reads a file changes, and no read pays for it.
2. **A table with no rows takes the column in its entry alone**, in one commit of the leader's (`defaults::fill`), with
   its appends held while it looks (`defaults::unwritten`). In a transaction the entry is the transaction's own until
   COMMIT, as any `ADD COLUMN`'s is (`txn::Alter::Fill`), and COMMIT finds the table empty still, or is refused (40001).
3. **A table with rows is made again with them**, as `ADD PRIMARY KEY` makes it (`replace::add_filled`, one copy and one
   replace for both): streamed a set at a time by the node the statement reached, and put in the table's place in one
   commit. The copy leaves the column out, so each row takes its `DEFAULT` as an `INSERT` that leaves it out does.
   `now()` is one instant for all of them. `random()`, `gen_random_uuid()` and `nextval('s')` are each row's own. A
   `SERIAL` or an identity numbers them in the order they were written, and goes on from there.
4. **`NOT NULL` with no `DEFAULT` is refused while a row is there** (23502, in Postgres's words).
5. **No row shaped before the column lands after it** (invariant 529). The entry keeps the id of its last such `ADD COLUMN`
   (`TableMeta::filled`), one of the ids a write's rows are held to, beside its EXPECTs' and links'. A write on its way
   through the ALTER is shaped again, or refused with 40001.
6. **`ADD COLUMN c type` alone changes the entry and nothing else**, as before.
7. A project's apply adds a column as the project says it, with its `NOT NULL`, `DEFAULT` or identity. It left them out.

## What still differs from Postgres

- A table with rows takes as long as it is big, for a constant too, and its rows have new `_row_id`s and `_created_at`s,
  as after `ADD PRIMARY KEY`. The table as it was stays readable with `AT`, as long as its past is kept.
- It takes no lock: a write to the table meanwhile refuses the ALTER (40001) where Postgres has the write wait.
- In a transaction, one of a table with rows runs at once, with the notice that says so, and so does one with an identity,
  whose sequence is made at once. It is refused where the transaction wrote the table.
- Several actions in one ALTER of a table with rows run one after another, a rewrite each. What is wrong with a column's
  type, its `DEFAULT` or its `NOT NULL` is said before any of them runs. A value only a row's own `DEFAULT` can fail at is not.
- Refused by name (0A000): a `CHECK`, `UNIQUE`, a key or a reference beside the column (add them after it), a generated
  column (after 1.0), and a table with rows that is in a share, or that a materialized view or a task follows. Those
  read its rows by where they are, which a rewrite moves. The refusal says the way round: the column alone, an `UPDATE`,
  then `SET DEFAULT` and `SET NOT NULL`.

## Consequences

- The entry has one new field, written only once a table has such a column, so no other lake changes. While nodes of two
  releases run on one lake: a leader from before refuses the statement; a node from before writes nothing to such a table
  (40001) until it is upgraded; and one that writes the entry again drops the id, so that a row on its way through the ALTER
  just then may land without the value.
- Keeping a constant beside the table, so a big one takes it at once, can come later without changing what a statement says.
