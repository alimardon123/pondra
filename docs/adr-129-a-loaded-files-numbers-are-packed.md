# ADR-129: a loaded file's plain numbers are packed on the way in

**Date:** 2026-12-25 · **Status:** accepted, built · **Builds on:** ADR-097 (numbers are packed), ADR-127 (loads into memory)

## Context

`CREATE TABLE t AS FROM 'f.parquet'`, and an INSERT of a whole file, copy the file's pages and don't write its rows again: only the
pages' codec changes. So the numbers stay as the file's writer held them. Most writers hold a number plain, eight bytes each, once a
dictionary of them is full, and that is what ADR-097 found the slowest to read: ZSTD does its hardest work on them. A table written
row by row got ADR-097's form, and the same table loaded from a file, the most common way a big one is made, did not.

A quarter of all the CPU of TPC-H read from the files of such tables was ZSTD unpacking plain numbers.

## Decision

1. **A page of plain numbers is packed as its chunk is recompressed** (`keep_parquet::packed`): its values are written again as
   distances (`DELTA_BINARY_PACKED`), and its levels, its rows and its statistics stay.
2. **By ADR-097's rule, asked of the first such page of each chunk** (`file_formats::parquet::packs_page`): what a written file
   would hold plain or in a dictionary stays plain here, and so does a page that would not get smaller.
3. **Only where a page is opened anyway.** A chunk that comes in the lake's own codec is copied as it is, and so is a Snappy one in
   a lake in memory and on a page (ADR-127, ADR-081).
4. **A small file of many rows is read by every core** (`morsels::SmallFiles`). DataFusion cuts a scan among the cores from 1 MB
   of files up, and one core reads less. TPC-DS's `customer_demographics`, 1.9 million rows, went from 2.7 MB to 0.7 with its keys
   packed, and the queries over it took up to 1.4 times as long. So a scan of 131,072 rows or more is cut whatever its bytes,
   right before the exchanges are placed, as a bigger one is. Its files' row groups are dealt to the cores by their rows. The
   entry of a file of under 1 MB says where they start (`DataFile::split_offsets`; 32 of them at most, so the entry stays short),
   a written file's too. Cut evenly by bytes, as a bigger file is, the last core would get little but the footer; and a file of
   one row group cut in four would have three cores wait for the fourth. A cluster deals such a file whole to one node, as before
   (`spmd::cut`): only that node's cores share it.

## What it gives

Four cores, SF1, files DuckDB wrote (Snappy), each program in turns with the one before it, the same answers.

| | before | with it |
|---|---:|---:|
| TPC-H's 22 queries from the lake's files, nothing held in memory | 2,323 ms | 1,700 ms |
| the same, the geometric mean of the ratios (from 0.48, q17, to 1.02, q16) | 1 | 0.721 |
| TPC-DS's 99 queries, the same way | 8,901 ms | 8,619 ms |
| the same, the geometric mean | 1 | 0.955 |
| one order by its key, `SELECT *` | 18.9 ms | 14.4 ms |
| 50 rows here and there, one column | 75 ms | 30 ms |
| `lineitem` loaded into a folder | 1,042 ms, 3.70 CPU-s | 909 ms, 3.19 CPU-s |
| `orders`, `partsupp`, `customer`, `part` | 350, 279, 111, 79 ms | 306, 257, 103, 75 ms |
| the most memory `lineitem`'s load takes | 554 MB | 546 MB |
| TPC-H's files | 235 MB | 225 MB |

The load is quicker because ZSTD is handed a third of the bytes. DuckDB and PyArrow read the files and find the source's rows.

## What was weighed

- *Handing the decoded columns to the writer.* A load decodes the numbers once already, for their statistics and filters. But a
  page would no longer be the source's page: its rows, levels and place in the page index would all be made again.
- *Leaving it to the first merge of the files.* A table loaded once and read for months is never merged.
- *Opening the chunks that come in the lake's own codec.* Their load is a copy, and this would make it several times as long. Such
  a table gets its packed numbers when its files are merged.
- *A lower limit in bytes for every scan.* A small file of one row group, or of a few thousand rows, would be opened by four cores
  for the work of one.
