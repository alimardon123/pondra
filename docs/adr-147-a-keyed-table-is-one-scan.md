# ADR-147: a keyed table is read by one scan, which knows the rows replaced since

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-123 (a keyed file holds a key once, in its order), ADR-146 (a scan leaves rows out by key)

## Context

A table with a primary key keeps a row's older versions until a merge drops them. They lie in its log, and in each generation of files a fold of the log left. A SELECT answers each key's newest. It was planned as a
query of its own under the one asked: the log grouped by key, the keys of every generation but the oldest grouped again, a union of it all, and an anti join of the union with those keys. ADR-146 made the join
cheap to run. What was left was the plan. With 1,000 replaced rows in the log of a table of 4 million, planning `SELECT sum(x)` took 13 ms against 2.5 for a table with nothing in its log, more than the 4 ms of
running it. And each query grouped the log anew: 50,000 rows of it cost 30 ms a query until the next fold.

## Decision

1. **A keyed table is a table to the planner** (`newest::Newest`): one scan of the columns asked for, as an append table's. Filters choose its files and batches, and are asked again above it, as they are there.
2. **Which of the log's rows are the newest is kept beside the log's rows** (`newest::Replaced`): for each row, the place of the next one of its key. It grows with the log, by the rows that came. A row is the newest
   as of a commit when the next of its key came later, so one list answers for every commit the node still holds the log of.
3. **A generation of files leaves out by key what is newer** (`left_out::LeftOut`): the log's keys, known as it is planned, and the keys of each newer generation, read once a statement by the first scan that needs
   them. Two generations whose keys don't meet ask nothing of each other: rows that come in their key's order, and hot keys beside old ones, read nothing twice.
4. **What memory holds is one read**, whatever the generation (`hot::together`), so ten small generations are not ten scans of a partition each.
5. **A table it can't be done for is read as before** (`query::newest_frame`): a key of text or of several columns, a merging table (`ORDER BY` a version, sums kept by key), an attached format's.

## Limits

The keys of a newer generation are read from its files for each statement. For a big one that overlaps the older ones (a table rewritten by halves) that is what the anti join read; keeping them beside the held columns comes next.

## Rejected

- **A bitmap of the replaced rows of each file, kept as rows come**: a write would look its keys up in every file, to spare reads that may never come.
- **Merge the log's rows in key order with the files'** (what an LSM tree's reader does): the files are held by column and read by many cores, out of order; a merge is one row at a time in one order.

## What it gives

Four cores, a table of 4 million rows with a whole number as its key, held in memory, ms (CPU ms), the median of 40:

| | nothing replaced: before | now | 1,000 rows replaced since: before | now |
|---|---|---|---|---|
| `sum(x)` | 6.7 (16) | 3.2 (6) | 19.3 (53) | 5.8 (14) |
| `sum(x) … GROUP BY g` (50 groups) | 14.0 (37) | 7.1 (21) | 25.8 (77) | 9.4 (27) |
| `sum(x) WHERE x < 5000` | 5.6 (13) | 3.5 (6) | 8.4 (17) | 4.3 (9) |
| one row by its key | 0.56 | 0.53 | 0.55 | 0.31 |

TPC-H and TPC-DS at scale 1, whose tables have no key, are as they were: 0.99 of the time before.
