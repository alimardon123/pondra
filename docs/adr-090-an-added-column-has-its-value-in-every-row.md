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
   **In a transaction its client began, the rows are not copied but changed** (amended 12-23, `txn::filled_kept`): the column goes
   into the transaction's own entry and an `UPDATE` of the transaction's gives each row the value, so `ROLLBACK` undoes both, a
   table the transaction wrote takes the column too, and the rows keep their ids. A field added with a default is what Django
   sends most, and a migration that failed halfway left the column there. COMMIT is refused (40001) where a row came, changed or
   went since. A table of more than a million rows, or whose rows take more than a quarter of the node's memory for queries, is
   made again at once as before, with the notice. A DDL that can't be kept (a `CREATE VIEW`) commits the column and the rows
   first, in a commit of that table alone (`txn::filled_at_once`), so each row keeps the value the transaction has read. That is
   refused (0A000) where the transaction wrote the table beside: those rows are its own until COMMIT.
4. **`NOT NULL` with no `DEFAULT` is refused while a row is there** (23502, in Postgres's words).
5. **No row shaped before the column lands after it** (invariant 535). The entry keeps the id of its last such `ADD COLUMN`
   (`TableMeta::filled`), one of the ids a write's rows are held to, beside its EXPECTs' and links'. A write on its way
   through the ALTER is shaped again, or refused with 40001. So is another engine's commit whose files were read before it.
   And no row is lost: a row that came while a table was copied refuses the ALTER (`replace::written_since`), whether the
   log still has it or not, and an ALTER sent again under its job copies every row again (`replace::run_of`). The rows are
   the lake's, never those of a session's temporary table or view of the name (`temp::aside`).
6. **`ADD COLUMN c type` alone changes the entry and nothing else**, as before.
7. A project's apply adds a column as the project says it, with its `NOT NULL`, `DEFAULT` or identity. It left them out.

## What still differs from Postgres

- A table with rows takes as long as it is big, for a constant too, and its rows have new `_row_id`s and `_created_at`s,
  as after `ADD PRIMARY KEY`. The table as it was stays readable with `AT`, as long as its past is kept.
- It takes no lock: a write to the table meanwhile refuses the ALTER (40001) where Postgres has the write wait. One that
  runs longer than the log keeps its segments (a minute) may also be refused, once, for rows written shortly before it.
- What reads a table's changes goes on from the new table: a feed or a Kafka consumer that hadn't read the changes from
  before the ALTER doesn't see them, as after `ADD PRIMARY KEY`.
- In a transaction, one with an identity runs at once, with the notice that says so, as its sequence is made at once. So does one
  of a table with more rows than a transaction keeps (decision 3), and both are refused where the transaction wrote the table.
- In a transaction it takes no lock either: another's write to the table before COMMIT refuses the COMMIT.
- Several actions in one ALTER of a table with rows run one after another, a rewrite each. What is wrong with a column's
  type, its `DEFAULT` or its `NOT NULL` is said before any of them runs. A value only a row's own `DEFAULT` can fail at is not.
- Refused by name (0A000): a `CHECK`, `UNIQUE`, a key or a reference beside the column (add them after it), a generated
  column (after 1.0), and a table with rows that is in a share, or that a materialized view or a task follows. Those
  read its rows by where they are, which a rewrite moves. The refusal says the way round: the column alone, an `UPDATE`,
  then `SET DEFAULT` and `SET NOT NULL`.

## Consequences

- The entry has one new field, written only once a table has such a column, so no other lake changes. While nodes of two
  releases run on one lake: a leader from before refuses the statement for a table with no rows, and takes it for one with
  rows, without the id; a node from before writes nothing to a table that has the id (40001) until it is upgraded; and one
  that writes the entry again drops the id. Where the id is not there, a row on its way through the ALTER may land without
  the value. So: upgrade every node, then add such columns.
- Keeping a constant beside the table, so a big one takes it at once, can come later without changing what a statement says.
