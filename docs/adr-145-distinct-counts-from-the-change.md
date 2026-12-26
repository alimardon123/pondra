# ADR-145: a view's counts of distinct values are kept from the rows that came and went

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-056 (views kept by key), ADR-076 (which way a run goes)

## Context

`SELECT day, count(*), count(DISTINCT user) … GROUP BY day` can't be added up: whether a user who came is new to the day is in the rows before. So such a view was kept by key: a run worked every group its commits
touched out again from the table's rows of that group. A day's visits are most of the table, and every commit touches today. At 10 million rows of Nexmark's bids, a commit of 1,000 rows cost its Q15 half a second and its Q16
one to two and a half, 1.3 to 5 seconds of CPU, however few rows came.

## Decision

1. **A run asks one thing of the table: of each pair of a group and a value that came or went, how many rows it has now** (`counted::Distinct`). The rows that came and went are known, so that says how many it had before; the pair is
   new, or gone, or neither. The table is read for the pairs' columns alone, cut to the values that moved, as a run by key cuts it to its groups.
2. **The rest is added up** (`Counted::added_up`): a group's answers are what they were and what came, less what went, joined as a view that merges joins its own partial rows, by the same text (`query::latest_sql`) and the same rule of what can be
   taken back (`views::subtracts`: counts, and sums that can't be NULL, beside a `count(*)`). A least or a greatest is kept while rows only come.
3. **Nothing is kept beside the view.** What the counts rest on is in the table.
4. **Every run of such a view reads its table exactly as of its commit** (`query::session_as_of`), by key and whole too, and its commit leaves a mark that says so (`rerun::exact_mark`). A run is kept from the change only on that mark: a row of
   a later commit read early would be counted again, or never. A view from an older build, or one an older build ran, has no mark for its last run: it is worked out once as before.
5. **Several counts share what they can.** Those of one expression, each with its FILTER, are one read of its pairs. Two expressions are two.
6. **When it pays** (`counted::pays`), for each expression counted: the table has 500,000 rows or more, and at most a quarter as many moved; and never more than 2 million rows moved (`rerun::STEP_ROWS`), as their pairs are held, in the
   memory a node gives its statements. Past the second the groups are worked out from the table, one read for all of them. Under the first that read is as cheap as this way's small queries, two for each expression (measured below).

As before by key: an average, a median, a sum of DOUBLEs beside the counts, a HAVING, a value whose equals differ in bytes (a DOUBLE, a jsonb), a view over a join, and rows that went out of files another engine wrote. So too where one row's
coming changes what the view had of another: a subquery that groups, has a window or takes the first few; and a count or FILTER by `_version` or `_updated_at`, as a row that went comes with those of the commit that took it. A branch's
REFRESH takes the marks of the views it brings with their rows, so each is worked out once after it.

## Rejected

- **A table of the pairs beside the view**, with how many rows each has: a commit's run would look its pairs up there. That is a second table with a life of its own in every statement that touches the view, written by every commit, and as
  big as the table where most pairs are new. The read it saves is of columns that are in memory, or in files cut by their ranges.
- **An estimate** (`approx_distinct`): it is there for who wants it, and adds up in the commit itself.

## What it gives

Nexmark's bids, 5 million rows held, 4 cores; `count(*)`, three counts with a FILTER, and distinct counts of two columns, each alone and with three FILTERs. From a commit to its answer in the view, CPU in ms:

| Groups | Rows a commit | Before | Now |
|---|---|---|---|
| the day (Q15) | 1,000 | 700 | 70 |
| | 100,000 | 730 | 110 |
| | 500,000 | 1,050 | 330 |
| the day and channel (Q16; two of 5,000 channels have a quarter of the bids each) | 1,000 | 950 | 90 |
| | 100,000 | 2,290 | 340 |
| | 500,000 | 3,130 | 1,090 |
| 10,000 of 500 rows each | 1,000 | 250 | 70 |
| | 100,000 | 290 | 190 |

What a commit costs before goes with the table, and now with the commit: from its commit to its answer Q16 took 0.3 s for a commit of 1,000 rows and takes 0.07, 1.0 s for one of 100,000 and takes 0.17. Memory at the end of the run was
833 MB and is 676. On a table of 20,000 rows a commit of 1,000 took 40 ms of CPU by key and 80 this way, on 300,000 the two were alike, and at a million, for these two expressions, no shape was cheaper by key: so 500,000 rows for each is where this way
starts. A small group of a table laid out by its groups costs some tens of ms more this way than by key, as its rows are few to read.
