# ADR-211: a Parquet file read with less copying, in pieces of whole row groups

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-099 (DataFusion with our changes) · **From:** the review of Quixote (2026-12-27), P1

## Context

TPC-H over Parquet files took 1.3 of DuckDB's time, where the same queries over a table held in memory take 0.86. The difference is the reading. Profiles of
it named what was done twice or for nothing: a decompressor of 100 KB made for each column of each row group, a DECIMAL column written in 64 bits and then
again in 128, a dictionary's places checked one by one, a file's whole footer copied each time a part of it was opened. That last one is also why a
file was cut into few pieces (`morsels.rs`: four a core, 16 MB or more), and so three of four cores waited at the end for the one that had taken the last.

## Decision

In our copy of the parquet crate:

1. **One ZSTD decompressor a thread**, and a reader makes no compressor.
2. **A DECIMAL of up to 18 digits is written once.** The file has it in 32 or 64 bits. A dictionary's values are widened when the dictionary is read, and the
   others a thousand at a time, into the 128 bits a query reads them in.
3. **A dictionary's places are checked many at once**: the whole run read, then one look for a place past its end.
4. **A footer's copies share its row groups.** What a copy may change is what it always could; the row groups are copied when one does.

And in the engine:

5. **A file whose footer has been read is cut where its row groups start** (`morsels::by_groups`), into pieces of 4 MB and more, sixteen a core at most. A piece
   is then whole row groups and none is empty: cut by its bytes, a file of row groups of 30 MB would be mostly pieces with nothing in them, each opened. A
   file of ours whose entry doesn't say where they start is cut by its bytes, as before, and so is one of fewer such pieces than cores.
   So is one whose rows leave the plan as they are read: a table made of it, most of all. Its rows are written in the order the cores hand them
   over, and of ClickBench's `hits`, which is sorted, a table made of finer pieces read 3% more rows for one counter (q37, 14.4 ms to 15.0).

## Measured

TPC-H's 22 queries from Parquet files (ZSTD, DECIMAL money), each query's median of five, added up, on four cores:

| | SF1 | SF5 (money as DOUBLE) |
|---|---|---|
| before 1 to 4, another day's machine (2026-12-27) | 2,796 ms | |
| 1 to 4, that day | 2,505 ms | |
| 1 to 4, in turns with the next line (2027-01-02) | 1,761 ms | 8,323 ms |
| 5 with them | 1,728 ms | 8,204 ms |
| DuckDB 2.0 that day | 1,509 ms | 8,458 ms |

Small statements over the same files (one row, a count, six joined) are as they were, 3 to 10 ms.

## Not taken

- **Pieces that get smaller towards the end** (a share of what is left, as OpenMP's `guided`): 588 ms with equal pieces of 4 MB, 594 to 599 with these, over q1, q6, q12 and q17.
- **Page by page.** Two cores in one row group would each decompress its dictionaries.
