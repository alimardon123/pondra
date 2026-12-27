# ADR-180: a changed table's old rows are left out by a filter

**Date:** 2026-12-26 · **Status:** accepted, built · **Changes:** ADR-020 §2 (how a read leaves them out)

## Context

An `UPDATE` or a `DELETE` on a table with no key rewrites nothing: the old version of each row stays in its file, and
`{t}$deleted` names it by `_row_id` and `_version`, until a purge has rewritten the file (ADR-020). A read left the old
rows out by an anti join on the two. Its build side was the few old rows; its other side was the whole table, each
column that the query reads, dealt to the cores by the hash of the two numbers and compared row by row.

So after one `UPDATE` of a tenth of a million rows, every query of the table took 50 to 100 ms in place of 8, for the
ten seconds or so until the purge, and each further `UPDATE` or `DELETE`, even of one row, about 80 ms: it reads the
table the same way. A join also hid what is above it from the scan: no dynamic filter went through it.

## Decision

1. **The old rows are a sorted list that a filter asks** (`old_rows.rs`): `$stands(_row_id, _version, …)` is true of every
   row but them. The columns of the query stay where they are, and the filter meets the query's own.
2. **Most rows are answered by one bit.** Beside the list stand 32 bits or more for each old row, and each id sets one. Ids
   that follow one another have bits that do, so a file's rows read them in order; a row whose bit isn't set is no
   old one. Where it is, the list is searched, first at the place after the last one found, as rows changed together
   stand together.
3. **A batch with no old row answers with one value**, and passes on as it came.
4. **An estimate counts the filter as keeping every row** (`optimize::STANDS`): a purge runs before a tenth of a table is
   old. DataFusion's guess for a function is a fifth.
5. **A purge finds the old rows' places in a file with the same list.** It searched the list for each row of the file.
6. **A list is kept, and a read adds what came since** (`old_rows::Kept`). A commit writes its old rows once, so the list of
   the changes after a table's last purge up to one commit stays right for good. A later read takes it and adds the changes past
   that commit, by the `_version` each has, from the log or from the files that a tier has moved them to. They are read from the log
   as they lie, without a plan: for a table of a thousand rows, planning that read took longer than its own rows did. The newest
   list of each table is kept, 64 MB of them in all, and given back when the node needs memory.

## What it gives

A table of a million rows with no key, in process, 4 cores, ms:

| | right after it was made | after 1 change | after 8 changes |
|---|---|---|---|
| a total: main | 3.6 | 26.7 | 93.8 |
| a total: this | 3.6 | 6.6 | 14.2 |
| a GROUP BY of 1,000 names: main | 5.9 | 31.4 | 101.7 |
| a GROUP BY of 1,000 names: this | 6.3 | 10.4 | 19.0 |
| the 10 greatest: main | 4.4 | 29.4 | 96.3 |
| the 10 greatest: this | 4.6 | 8.7 | 18.4 |
| a GROUP BY over a table of 1,000 rows: main | 2.7 | 4.2 | 4.6 |
| a GROUP BY over a table of 1,000 rows: this | 2.8 | 3.3 | 3.6 |

(Each change is an UPDATE of a tenth of the rows. DuckDB, which marks a changed row in place, takes 1.2, 9 and 2.7 ms before and after, and 1.0 for the small table.)

## Rejected

- **The join with the list on the build side of one table for all cores.** It saves the dealing out, not the hash of every
  row, and the join's sides must then be kept from being swapped.
- **A purge right after each change.** It rewrites or marks every file with a changed row; a loop of small changes
  would do so each time.
- **Old rows by their places in each file, as a purge writes them.** A row's place is known from its id only in files that a
  load wrote whole; the log's rows have none yet.
