# ADR-103: a bulk write keeps the cluster's order

**Date:** 2026-12-23 · **Status:** accepted and built · **Builds on:** ADR-021 (the Hilbert order for two cluster columns),
ADR-091 (memory holds what is read)

## Context

A `CLUSTER BY` table promises that every file's rows are sorted by the cluster column, so each row group covers a narrow
range of it and a filter on that column skips the rest. Folds and merges keep the promise. A bulk write did not: CREATE
TABLE AS, INSERT … SELECT, COPY INTO, a spread write's share on each node, a file rewritten by
an orphan check, a branch's REFRESH and a partitioned table's parts all wrote their rows as they arrived. Such a file is
too big for a later merge to touch, so a filter on the cluster column skipped nothing, for good. A load of shuffled rows
gave files whose every row group spanned the whole range: a week of TPC-H's line items read 27.6 MB of 6 million rows, no
page skipped.

## Decision

Every bulk writer meets one place, `write_streams_as` (`tier.rs`), and the order itself is one function, `hilbert::ordered`:

- **A clustered table's stream is written in sorted runs** (`in_runs`). A run is sorted in memory on a blocking thread: by the
  cluster column and then the key, nulls last; along a Hilbert curve through two or more cluster columns. Only the rows' places are
  sorted: a run is read out 65,536 rows at a time, so what is held is its rows once and one such slice (a file is cut between slices).
- **All the runs of a write take a sixteenth of the query memory together**, 32 to 512 MB each: 150 MB each for the four streams of a
  machine with 16 GB, 300 MB each for eight with 64 GB.
- **A run ends where memory does.** It asks the node's pool for its rows and their places, and takes no more than leaves the query
  the rows come from half of it. It is never refused: a shorter run skips less, a refused load is an error.
- **A partitioned table's rows are sorted part by part** (`write_parts_of`), and a branch's REFRESH sorts what it folds
  (`fold_into`). Folds, which chose between the same orders in three places, call the same function.
- **A bulk file is cut and filtered by what a fold's is**: its key, else its cluster columns (`file_keys`), for small row groups
  and bloom filters.
- A table with no cluster column is written as before: the same calls, the same files.

## What was weighed

- *Sorting the whole load*: files that don't overlap at all, for a spill as big as the load and a pass over it. A load of a few
  hundred GB would need that much disk on one node.
- *Sorting a file's rows at a time*, as a fold does: the least memory, and the promise is kept; but a run several files long
  gives each file, and each row group, a narrower range for the same work.
- *Runs of 512 MB, whatever the machine*: a load of 6 million line items held 2.8 GB on four cores, five times what it takes with no
  cluster column. They skip two and a half times as much where a filter is narrow; the memory is worth more.
- *Merging the files afterwards*: they are too big for a merge to pay, which is why they stay as the load wrote them.

## Measured

TPC-H SF1's 6 million line items, CREATE TABLE AS from a Parquet file, four cores, medians of three, in turns with the program before:

| | before | after |
|---|---|---|
| no cluster column | 1.17 s, 3.8 s of CPU | 1.33 s, 4.1 s (the same code: the runs differ by as much; an earlier pair was 1.40 and 1.24 s) |
| `cluster_by = 'l_shipdate'` | 1.93 s, 5.5 s, 545 MB at most | 3.11 s, 8.5 s, 1,294 MB |
| `cluster_by = 'l_shipdate, l_partkey'` | 1.87 s, 5.2 s, 502 MB | 4.01 s, 11.9 s, 1,298 MB |
| a week of `l_shipdate`, one cluster column | 27.6 MB read, 6 million rows looked at | 1.7 MB, 341 thousand |
| the same, two cluster columns | 27.6 MB, 6 million | 5.9 MB, 1.45 million |

A clustered load takes 1.2 s more for 6 million rows, once; each narrow read after it reads a sixteenth. The repro
(`cluster_by_bulk.sh`, 6 million shuffled rows, a week of a year): 173 thousand rows matched, before all 6 million.
