# ADR-114: a new file keeps in memory what a kept join reads of it, and a load is held once

**Date:** 2026-12-24 · **Status:** accepted, built · **Builds on:** ADR-091 (the hot columns), ADR-101 (the share of what only the
node's own work reads), ADR-112 (a fold holds a slice)

## Context

A kept view over joined tables looks up, for each change of one table, the rows of the others that meet it. It reads their columns from
memory once they are there (`hot.rs`): a file's columns are loaded from its second read on, one file at a time, in the background. A
file written later keeps its columns as it is written (`Keeping`), if the table has held ones by then.

After a load they are not there. A load sends one table after another, the biggest last, and nothing reads a table's files while it is
the one that grows. Then the first change of another table reads them all from Parquet, and so do the next ones while the columns are
loaded behind them. After 30,000,000 line items on 4 cores, the first five changes of 0.1% took 0.51, 0.56, 0.40, 0.28 and 0.20 s, and
each one after them 0.12 s. At SF100's size on 8 vCPU they took 1.4 falling to 0.3 s, where Feldera takes 0.4 to 0.8 s: one of
two rows of that comparison where Pondra was behind. The other was the peak memory of a load that nothing is kept from, 2,951 MB against
1,110: ADR-112 halved it, and this round goes on from there.

## Decision

1. **A view's first change notes what its changes read** (`rerun::note_reads`, `Hot::note`): of each table its query reads, the columns
   that the query's optimized plan scans, found once for each query and each hour, off the query's shape (`rerun::shape`: no data is read).
2. **A file of such a table keeps those columns from when it is written**, as it does the ones the table already holds: a fold's file and a
   merge's. They count in the share of what only the node's own work reads (ADR-101), and never push out a column a query asked for.
3. **Only for a view that looks the other tables up**: a view of one table never reads its files again, and nothing is noted for it.
4. **A fold reads a big log part in pieces of 8 MB** (`query::tail_stream`, `log::PartReader`), two ahead, where it read whole segments, two
   ahead (45 MB each, of a million line items). So the memory a fold holds doesn't grow with the appends' size.
5. **`/append` reads its rows as they arrive** (`writer::Sent`, `log::SentReader`): each batch of an Arrow stream once its last byte is here,
   and the batches joined a column at a time (`rules::fit::joined`). It had the whole request first, as it had arrived and in one piece, and
   then its rows beside it: 330 of the 633 MB that a load's peak held. A second stream after the first's end mark, which was passed
   over without a word, is refused. The rows are still checked together before the first goes in, which ADR-112 left the request whole for.

A note is of the node that works the view's changes out: another node of a cluster, given the fold as a job, keeps what it reads itself, as
before.

## What was weighed

- *Loading a view's files at their first read.* The first change still reads Parquet, and the loads of a load's files take as long as the five slow
  changes did.
- *Loading several files at once.* It takes the cores from the changes that wait for them, and decodes what the fold had decoded in its hands.
- *Noting the scans as they run.* A table that is empty when the others change is scanned by nobody: the load's last table is that.
- *Fewer arenas, or freed pages given back sooner.* Half to three quarters of a load's peak is pages that the allocator keeps for ten seconds
  after they were freed. An arena for two cores took 0.1 GB off the peak, but TPC-DS's q67 and q70 were 10 and 15% slower by it (the least of
  40 runs each; 12-24). Three seconds in place of ten took less off, for 1.7 million more page faults a load. What a load allocates is
  where the rest is to be had.

## What it gives

