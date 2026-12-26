# ADR-156: an INSERT … SELECT's few rows go into the log, and its many use every core

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-002 (the log), ADR-152 (a stream's file on every core), invariant 64

## Context

`INSERT … VALUES` goes through the log, which gathers small writes into one file a tiering round. Every other INSERT into a table with no key wrote a
Parquet file of its own, however few its rows. A program that loads a small table a thousand rows at a time, a frame's or a staging table's,
made a file for each, and each commit read and wrote the table's catalog entry with every file still listed in it. So each was slower than the one
before: 1,000 rows of a frame took 4.4 ms for the first hundred inserts and 22 ms by the eighth hundred, in memory (7 and 24 ms in a folder), where
`INSERT … VALUES` and an append stayed at 1.0 to 1.6 ms. Each also reserved its commit number first, which is a commit of its own.

A long one had the other fault. A plan's parts were read side by side, but in one task, so the query itself was worked out on one core, and only
the files' encoding used the others. `CREATE TABLE … AS SELECT … WHERE regexp_like(…)` over 12 M rows took 1,883 ms and 1,914 ms of CPU.

## Decision

1. **What decides is the rows, once they have come, not the words.** The query runs as it did, and its first rows are read (`few::came`). If
   it ends within 8,192 rows and 1 MB, over all its parts together, they go through the function a `VALUES`'s rows go through (`Writer::insert`): the
   same casts, defaults, checks, rights and `RETURNING`, the same log.
2. **More rows are written as they were.** Each part hands on what was read of it, then its rest. Nothing is planned, read or cast twice.
3. **The commit number is reserved once files are written, and no sooner** (`write::Stamp`), so few rows cost one commit.
4. **A job leaves one mark, whichever way it went** (`job:{job}`), so a statement sent again is a duplicate even if its query gives more rows by then.
5. **Each part of a load's plan is worked out in a task of its own** (`query::plan_parts`), as a SELECT's are: an INSERT, a `CREATE TABLE … AS`, and a
   node's share of either. A part is a batch or two ahead of its writer, no more, and its rows keep their order.
6. **The same from every way in**: a node's SQL, `/insert`, `pondra sql` on a lake with no node, another database's table.

## What it gives

One program with each change turned off and on, 4 cores, best of 4 runs, both orders. Inserting one row again and again, ms each over the first
and the eighth hundred inserts (`VALUES`: 1.2 in memory, 2.1 in a folder):

| | before | after |
|---|---|---|
| `SELECT 1, 2.0, 'x'`, in memory | 4.7, 28.9 | 2.2, 2.1 |
| a one-row frame, in memory | 5.4, 24.2 | 2.3, 2.4 |
| `SELECT 1, 2.0, 'x'`, in a folder | 7.5, 28.3 | 3.5, 3.5 |
| a frame's 1,000 rows, in memory (the first and the fourth hundred) | 6.6, 17.9 | 3.1, 2.8 |

Loads into a table of three columns from one of 6 M rows, in memory (a folder's are the same within 5%):

| | before | after | CPU |
|---|---|---|---|
| `WHERE regexp_like(…)`, 1 row in 270 kept | 1,032 ms | 270 ms | 1,049 → 1,049 ms |
| two columns cast from text | 1,336 ms | 801 ms | 2,632 → 2,571 ms |
| a `GROUP BY` of 50,000 keys | 113 ms | 75 ms | 283 → 266 ms |
| arithmetic on a column | 535 ms | 493 ms | 1,506 → 1,450 ms |
| all 6 M rows as they are | 431 ms | 448 ms | 1,210 → 1,256 ms |
| 1 M rows as they are | 88 ms | 83 ms | 213 → 229 ms |
| a frame's 3 M rows | 266 ms | 279 ms | 501 → 518 ms |

The last three are level: their runs differ by more from one to the next. The most memory a load held was the same.

## Rejected

- **Guess from the plan** (its statistics, or a `LIMIT`): a filter's rows aren't known, and a wrong guess puts a big load in the log.
- **Seal a table's files at the commit that finds many.** It bounds what a commit rewrites, but leaves a file for each INSERT, which a bucket bills
  and maintenance must gather. It may still be worth having for a load of many big commits.
- **Shape each part in its task too.** Casts and checks go by what a statement carries with it (its zone, its sequences, its `RETURNING`), which a task
  of its own would have to be given.

## Not covered

A transaction's `INSERT … SELECT` already keeps its rows for the log until COMMIT. One node's filling of a view still reads its
parts in one task, beside the node's readers; a filling spread over the nodes is worked out as a load is. `CREATE TABLE … AS`, `COPY INTO`, a view's filling and an INSERT spread
over the nodes write files however few their rows, as they did.
