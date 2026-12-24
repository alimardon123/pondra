# ADR-123: a keyed table's files merge by key, a slice at a time

**Date:** 2026-12-24 · **Status:** accepted, built · **Builds on:** ADR-112 (a fold holds a slice)

## Context

A table with a primary key keeps the newest row of each key. Its fold takes up to four million rows of the log, its merges take eight files of
newer versions, and its compaction takes every file. Each worked out the newest rows with a GROUP BY or a window over all of them, sorted them,
gathered them in memory, and only then wrote one file. So a fold held its rows, decoded, about three times over, and a compaction held the whole
table so. None of it was counted against the memory line. ADR-112 ended this for append tables; keyed ones were left.

A keyed table of eight million wide rows, written in four parts, peaked at 3.4 GB above what the node held before, and took 64 s of CPU, in the
background, while its INSERTs took 1.0 to 1.4 s each. In Nexmark at 100 million events, some 7 GB of a peak of 10 belonged to no query: views
with a key are such tables.

## Decision

1. **The files are merged as they stand.** Each file of such a table is sorted by its key already, one row a key. A merge reads them side by side,
   a few batches of each, and takes the least key first, the oldest file first where two hold it (DataFusion's streaming merge).
2. **The log's rows are sorted**, once, in the queries' memory, which spills. A fold needs no more.
3. **One pass parts the rows** (`by_key::parted`): in the order of key and place, the last row of a key is the table's, unless it is deleted or
   past its time, and the others are let go. A row waits only for the one after it.
4. **Both files are written as the rows come** (`tier::write_both`): the table's, and the history's, where the table keeps its past. Either
   is put in the bucket only once both are whole.
5. **The pass checks the order it counts on.** Keys are compared as SQL compares them (-0.0 is 0.0, a JSONB's `1.0` is `1`), and a key that comes
   after a greater one ends the merge (`OutOfOrder`): the same rows are sorted instead. So a file out of order, whoever wrote it, costs
   time and never a row. Keys whose order in a file is not their values' (an interval, a list, a JSONB) are sorted from the start.

A table with cluster columns or partitions still gathers its rows, as its files are in another order than its key. A table with a merge rule or an
order of versions (`merge`, `order`) works its rows out as before, and writes them as they come.

## What it gives

The program before and after on 4 cores and 16 GB, one at a time, in turns. The table's rows are written, folded, merged and compacted; the CPU
is the node's, all of it, and the peak is what the node holds.

| | before | after |
|---|---|---|
| 8 million wide rows in four INSERTs: CPU | 114 s | 39 s |
| The peak | 5.1 GB | 1.9 GB |
| 3 million rows in twelve INSERTs, every key new: CPU | 21.5 and 22.5 s | 7.5 and 7.6 s |
| The peak | 2.7 GB | 1.2 GB |
| 3 million rows in fifteen, 200,000 keys written again each time: CPU | 15.2 and 15.3 s | 10.3 and 10.9 s |
| The peak | 1.8 GB | 1.2 and 1.3 GB |
| 3 million rows over a million keys, the table clustered by a time: CPU | 26.0 and 27.6 s | 11.9 and 12.6 s |
| The peak | 2.5 GB | 1.8 and 2.0 GB |
| The twelve INSERTs of new keys, while their folds run beside them | 5.2 and 5.3 s | 2.6 and 2.7 s |

## What was considered

- **A GROUP BY over sorted input.** It holds little too, but gives the table's rows alone: the history's would take a second pass.
- **A merge by key and place.** Two columns are merged by their rows' bytes, one by its own type, which is faster. The files' order settles ties.
- **Splitting a big compaction by key ranges**, a core each. It would be faster on an idle machine, and hold more. Later, if a table asks for it.
