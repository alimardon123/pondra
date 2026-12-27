# ADR-199: rows that follow one of their group aren't looked up

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-099 (DataFusion with our changes), ADR-195 (values numbered once)

## Context

Real tables are written in the order things happened: a log's rows a visitor at a time, a shop's sales a ticket at a time. In ClickBench's table 77
of 100 rows have the user of the row before, 79 its region, 73 its search phrase; in TPC-DS's `store_sales` 84 the customer and 92 the ticket; in
TPC-H's `lineitem` 75 the order. A GROUP BY hashed each such row, found its entry in the table and compared its columns with the group's.

## Decision

A row that has the values of the row before has its group, and no table is asked. `runs.rs`, in our copy of DataFusion, finds the runs of a batch: it
compares each key column with itself a row on, all rows at once. 64 rows at a batch's start tell whether it is worth it: where fewer than one in four
of them follow one of their group, the batch goes on whole, and so do the 2, 4, 8 … 32 batches after it. After a batch in runs the next is asked whole,
whatever its first rows are: of ClickBench's batches one in ten begins with a stretch of many users, and went on without its runs.

1. **The first of a grouping's two steps hands on a row a run** where nearly every run is a group of its own (`few_groups.rs`, whose `Alone` did so
   for rows): the state that the run's rows make, with no table of groups at all. ClickBench's 4 million rows are 912,000 runs of 887,000 users; each
   core held a table of its users only to hand them on nearly whole. A key of one number, which was left to DataFusion, is looked at the same way.
2. **A table of groups is asked for the first row of each run** alone (`Runs`, around any table of several columns; in the loop itself for one column
   of numbers; a column of texts had it already).
3. **`count(DISTINCT number)`**: a group's value right after itself is seen.

## Measured

Each benchmark's queries beside the program without this, in both orders, 4 cores, tables in memory:

| | of the time | the most of it |
|---|---|---|
| ClickBench, 43 queries, 4 million rows | 0.977 | users counted by region (q08) 0.67, q15 0.85, q16 0.87, q04 0.89 |
| TPC-H SF1, 22 | 0.996 | q18, whose orders are grouped by their key: 0.77 |
| TPC-DS SF1, 99 | 0.997 | |

Keys that don't repeat cost what they did: `GROUP BY l_partkey` 258 ms of CPU for 256, two and seven random values the same as before.
