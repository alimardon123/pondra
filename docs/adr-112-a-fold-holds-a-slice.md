# ADR-112: a fold holds a slice of its rows, and a long log is folded on several cores

**Date:** 2026-12-24 · **Status:** accepted, built · **Builds on:** ADR-005 (the log and its files), ADR-108 (a logged batch's
numbers are packed)

## Context

At SF100 a plain load of TPC-H's tables, with no view to keep, held 2,951 MB at its peak where Feldera holds 1,110 MB: the one row of
that comparison where Pondra took more memory. A heap profile of the SF10 load (4 cores) had 1,254 MB live at the peak, and
2,407 MB resident with what the allocator holds on to:

- About 716 MB were one background fold: it takes up to 4,000,000 rows of the log (`FOLD_ROWS`), and read them all, decompressed and
  with their system columns, before it wrote the first to its Parquet file.
- About 300 MB were one append of a million rows: the request's body, and a copy of every column out of it, as Arrow's stream reader
  copies what it reads.

And a fast load stood still. A table's log was folded by one job at a time, one core's work of about a million rows a second, while
eight cores take in more than that; once 10,000,000 rows waited (`--backlog`) every write paused until the folds had caught up.
On 4 cores, 30,000,000 line items and their orders as fast as one client sends them took 26.7 s, 8.3 s of it one append that waited so. At SF100
the first small change after such a load waited 12.4 s, and the next five 1.4 to 0.5 s, as each read the rows still in the log.

## Decision

1. **An append table's fold writes the log as it reads it** (`query::tail_stream`, `tier::logged_file`). The log's segments are read
   ahead as bytes, about 64 MB of them, and each segment's row slices are decoded one at a time (`store::Logged::slices`), while the
   slice before is encoded. The file is the same file: one a fold, its rows in the log's order, with the same system columns.
2. **Only where the files keep the log's order**: a table with no key, no cluster columns and no partition. The others sort their rows
   or split them, and hold them for that, as before.
3. **A fold's rows aren't kept for the queries' tail.** They used to go in the cache of decoded log rows as the fold read them, and the
   fold's commit then dropped them. Rows a query has decoded are still taken from there.
4. **An Arrow body is read where it lies** (`log::decode_sent`): its batches' columns are parts of the body, which goes with the last
   of them. A body that Arrow's decoder of whole messages doesn't take (one with no end mark, or an older form) is read by the stream reader.
5. **A node folds such a table's log on half its cores at once** (`tier::folds_at_once`): a round takes as many times `FOLD_ROWS`, and
   cuts them into a file for about every 4,000,000 rows (`fold_files`). A file of under 64 MB would be merged, and so written, again,
   so 5,000,000 rows are one file and not two. A log of fewer rows, which every steady stream's is, is one job, as before.

## What was weighed

- *Smaller folds.* A fold of 1,000,000 rows would hold a quarter, and make four files where one is made, each merged again later.
- *The merges' stream* (`write_stream`) cuts a file at 128 MB, which would make two of some folds: the cut is an argument now, and a
  fold has none.
- *One file's columns encoded on several cores.* The same time for one file, and a second way to write Parquet beside Arrow's own
  writer; several files at once use what is there, and a fold holds little enough now to have several.
- *The request as a stream.* A body is taken whole before its rows are checked, since a refused row refuses them all.

## What it gives

The program before and after in turns, on 4 cores and 16 GB. TPC-H at SF10 in ten batches of a tenth (7.7 million rows), each figure a
batch's mean:

| | before | after |
|---|---|---|
| Load alone | 3.25 s, 7.4 s of CPU | 2.81 s, 6.8 s |
| Its peak memory | 2,519 MB | 1,369 MB |
| Load and keep TPC-H Q5 | 3.97 s, 10.0 s of CPU | 3.43 s, 8.2 s |
| Its peak memory | 3,679 MB | 2,474 MB |
| Half of SF10 as fast as one client sends it, Q5 kept | 28.2 s, 50.0 s of CPU | 21.0 s, 44.7 s |
| Its slowest append | 8.5 s | 4.0 s |
| 5,600 appends of 40 rows by 8 clients | 2.03 s, 3.49 s of CPU | 1.95 s, 3.20 s |
| The CHECKPOINT after them | 0.34 s | 0.27 s |

The first four rows are of a node that folds one job at a time (decisions 1 to 4); the next two of decision 5 as well.
