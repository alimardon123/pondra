# ADR-148: a kept GROUP BY's answers are read by one scan, which combines only the groups that changed

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-146 (a scan leaves rows out by key), ADR-147 (a keyed table is one scan)

## Context

The table of a materialized view that groups keeps partial rows. Each run adds a row for each group its new rows touched, and a SELECT adds up what a group has of them: `SELECT g, sum(s) … GROUP BY g` over
everything, whatever was asked. Folds and merges make fewer rows of them, but a read can't tell, so it grouped them all again each time. With 1 million groups, `SELECT count(*), sum(s) FROM v` took 40 ms and
129 ms of CPU, whether 1,000 groups had changed since the last fold or none; an append table of a million rows answers it in 1.

## Decision

1. **A generation of files holds a group once.** What writes a generation (the view's first fill, a fold of its log, a merge of files) writes the result of one GROUP BY by the key. So where no other generation and no row of the
   log has a group, its row there is its answer. This was so; now it is a rule (invariant 614), as reads stand on it. A generation is what one commit recorded under one place (`ord`, `since`): a view is filled
   while its first rows come, and the first fold of those can take the place the filling has.
2. **A read is three parts** (`combined::Combined`), one table to the planner:
   - files whose range of keys meets no other part's: read as an append table's;
   - the biggest generation of the rest, less the keys that the others or the log have (`left_out::Takes::Apart`): its rows are answers;
   - those keys' rows from every part (`Takes::Theirs` of the biggest), combined by a small GROUP BY, as all rows were.

   The biggest generation is read apart only where that is less work than one GROUP BY of all: it has 32,768 rows or more after a filter on the key, and the other parts at most half as many. A view of few groups, one group asked
   for by its key and a table written again nearly whole are combined as before.
3. **NULL is a group, and no key of a set.** Rows with a NULL key are always of the third part, whatever else has one.
4. **Markers say which rows are gone, and are read once.** A change that a view can't take back from its rows alone (a `min` or `max`, a sum of a column that may be NULL) works its groups out again, and leaves a marker beside each
   one's new row: the commit up to which the group's rows are gone (`_reset`). The query that read them joined all rows with the newest marker of each group and grouped what was left, at every SELECT. Now the markers of the log and of the
   files that may hold one (their recorded ranges say) make one small table of group and commit (`combined::Markers`), and a row of the third part that stands at or before its group's is left out before the GROUP BY. A group with a
   marker in another part is of the third part already, by its key.
5. **A filter on the key goes to every part. One on an answer goes to the first two, and above the third**: a partial row says nothing of the sum.
6. **What isn't in memory is read once.** The two scans of the biggest generation share its columns when it is held. Until it is, it is combined whole, as before; so it is where a query runs again for want of memory, as a GROUP BY goes to disk and the
   keys held here don't.
7. **The rows are combined by the functions a query's GROUP BY would have**: no analyzer sees this plan, so the greatest of a JSON column, which goes by what a value is (`10` over `9`) and not by its text, is asked for by name
   (`sql_order::extreme_of`).
8. **For a view grouped by one whole number or date.** Text and several columns come next; they read as before until then, and so does a table that keeps a sum in a type narrower than SQL
   gives it (`n INT MERGE sum`).

## Rejected

- **Merge a view's files at every run, so that a read finds one row a group**: a run of 1,000 groups would write a million.
- **Keep the combined answers in memory beside the parts**: the same rows twice, and a write would have to mend them.
- **Mark in each file which of its rows other files repeat**: files aren't changed, and the log has no files.

## What it gives

Four cores, views of 4 million rows by a million groups, held in memory, ms (CPU ms), the median of 40; `v` is grouped by a whole number, `w` by a text and a number (ADR-149):

| | right after a fold: before | now | 1,000 groups changed since: before | now | the same by an UPDATE (markers): before | now |
|---|---|---|---|---|---|---|
| `count(*), sum(s)` of `v` | 39.8 (123) | 2.8 (4) | 35.9 (108) | 4.4 (8) | 32.8 (93) | 4.5 (8) |
| `… ORDER BY s DESC LIMIT 10` of `v` | 40.2 (123) | 2.6 (3) | 33.1 (102) | 3.8 (6) | 32.8 (91) | 4.1 (7) |
| `* … WHERE s < 5000` of `v` (many rows) | 105 (198) | 56 (54) | 103 (192) | 57 (59) | 91 (158) | 58 (61) |
| `* … WHERE g = 777` of `v` | 3.3 (4.0) | 2.2 (2.8) | 3.3 (4.5) | 3.0 (3.5) | 6.1 (7.8) | 5.3 (11.8) |
| `count(*), sum(s)` of `w` | 50.3 (158) | 2.8 (4) | 47.8 (156) | 8.3 (19) | 43.3 (124) | 7.5 (17) |
| `… ORDER BY s DESC LIMIT 10` of `w` | 45.9 (148) | 2.5 (4) | 45.6 (145) | 6.2 (13) | 45.4 (133) | 6.4 (14) |
