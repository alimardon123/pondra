# ADR-146: a join that leaves rows out by key is a look at the keys alone

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-123 (a keyed file is in its key's order, one row a key), ADR-109 (a scan looks a join's keys up)

## Context

A read of a table with a primary key is each key's newest row: the log's rows, and the files' rows whose key nothing newer has. The planner writes the second as an anti join
(`query::newest_frame`), and it was run as one: with 1,000 rows replaced in a table of 4 million held in memory, every key was made wide, hashed and looked up, and every batch copied for
the two rows it lost. `SELECT sum(x)` took 12.7 ms and 38 CPU-ms, against 4.0 and 9.8 with nothing replaced. A table whose rows keep coming always has some that are replaced.

## Decision

1. **The few keys are kept in order, and a batch is asked which of them lie in it** (`left_out::Keys`). A batch's least and greatest key are known where its columns are held, so most batches are passed on
   as they are, uncopied. A batch in its key's order is searched for each of the few; in any other order a row's key is looked up in a small table of bits first.
2. **The scan does it, where it holds the columns** (`HotSource::leaving`), before it makes any column wide. Its join then waits for the keys and passes its rows on. Rows that come any other way are cut in the join.
3. **What the join says beside its key is settled once an input.** `__part < __part` has one value on the probe's side for each file, so which build rows count for it is found once.
4. **The plan stays the join it was**: shown so, sized so, and DataFusion's own again when a plan is run anew (`ShownExec`). One rule after the others puts it there (`LeavesOut`).
5. **Two things beside it, of every keyed table's read.** `_deleted IS DISTINCT FROM true`, and any `=` or `<>` of a BOOLEAN with a constant, is worked out 64 rows at once; and that condition is counted as
   one nearly every row meets, where it was counted as one row in five, so a join with a keyed table builds on the smaller side.

## Limits

One key of a whole number or a date. A text key, or two columns, is DataFusion's join as before. The planner still plans the join: about 4 ms a statement over a keyed table with rows in its log, more than the work of a
small one. A scan that is told the replaced rows as it is planned would need neither (the next step).

## Rejected

- **A bitmap of replaced rows a file**, kept beside it. It has to be found again as each row comes, for tables nobody reads; the search here takes 0.1 ms for a thousand keys.

## What it gives

It was measured as part of the scan it became (ADR-147): with 1,000 of the rows replaced since, a sum over them takes 5.8 ms where the join took 19.3 (CPU 14 and 53).
