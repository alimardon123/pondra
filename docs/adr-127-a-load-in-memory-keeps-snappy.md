# ADR-127: A load into memory keeps Snappy, and a small load uses every core

**Date:** 2026-12-25 · **Status:** accepted, built · **Replaces:** ADR-081's rule 3 for a lake in memory · **Builds on:** ADR-078
(ZSTD(1) the default codec), ADR-081 (the page keeps a Snappy chunk)

## Context

`CREATE TABLE t AS FROM 'f.parquet'` copies the file's column chunks undecoded (`keep_parquet`) and reads the copy back to check what
its footer says of its rows and to keep their ranges, NULLs and sketches (`keep_load::entry`). Beside DuckDB on 4 cores (TPC-H SF1, its
Snappy files), a load into a folder was ahead (lineitem 1.2 s against 1.8) and one into memory behind (1.1 s against 0.5). Two things took the
time:

- **Every page was packed again in ZSTD**, more than half of the load's CPU, for files that no bucket is asked for and no other
  engine reads.
- **A file of less than 32 MB a core was one or two cuts**, each a file of ours, each copied and read back on one thread: orders (56 MB)
  kept 1.6 cores busy.

## Decision

1. **A lake in this process's memory keeps a Snappy chunk as the source packed it**, as a page does (`Packing::of`). Only Snappy, for
   ADR-081's reasons: every engine reads it, so a copy of the lake in a bucket (`BACKUP`) is still read by all of them. What the lake
   writes itself stays ZSTD.
2. **A lake in a folder or a bucket packs every chunk in its own codec**, as ADR-078 says.
3. **A load of fewer cuts than cores shares them all**: each chunk of each cut is packed, and each row group read back, on whichever
   core is free (`on_a_core`). The files are the same ones, not more and smaller, which a merge would write again. A load with a cut a
   core runs as before, and holds no more. The chunks packed ahead are held until they are written, and counted: at most the source's
   bytes once more.
4. **The system columns of a kept file aren't read back**: the copy wrote them itself.

## What it takes

4 cores, a node, medians of seven loads each, every table's file Snappy:

| Table | Into memory, before | After | Into a folder, before | After |
|---|---:|---:|---:|---:|
| lineitem (205 MB) | 1,151 ms | 650 ms | 1,225 ms | 1,121 ms |
| orders (56 MB) | 591 ms | 179 ms | 644 ms | 389 ms |
| partsupp (42 MB) | 499 ms | 116 ms | 491 ms | 295 ms |
| customer (12 MB) | 130 ms | 57 ms | 150 ms | 106 ms |
| part (6 MB) | 120 ms | 51 ms | 126 ms | 81 ms |

The CPU of a load into memory is about 0.55 of what it was (lineitem 4.1 to 2.4 s); into a folder it is about the same.

## Consequences

- A lake in memory holds more after such a load: 398 MB for the eight tables of SF1, not 305. TPC-H's 22 queries take the same (0.71 s
  both; their first run 1.36 s, not 1.51).
- A load into a folder of a file under 32 MB a core takes more memory while it runs: 360 MB at its peak for orders, not 252, the
  chunks packed ahead. A bigger file's load takes what it took.
- Such a table has Snappy and ZSTD files side by side, as a page's does. A later merge of its files writes ZSTD.
