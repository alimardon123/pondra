# ADR-112: a fold holds a slice of its rows, not the range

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

## What was weighed

- *Smaller folds.* A fold of 1,000,000 rows would hold a quarter, and make four files where one is made, each merged again later.
- *The merges' stream* (`write_stream`) cuts a file at 128 MB, which would make two of some folds: the cut is an argument now, and a
  fold has none.
- *The request as a stream.* A body is taken whole before its rows are checked, since a refused row refuses them all.

## What it gives

