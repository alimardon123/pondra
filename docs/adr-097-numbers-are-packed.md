# ADR-097: a column of numbers is packed when that is its better form

**Date:** 2026-12-23 · **Status:** accepted, built · **Builds on:** ADR-078 (ZSTD, the codec), ADR-091 (memory holds
what is read)

## Context

Parquet's writer begins every column with a dictionary: each value's place in a list of the column's distinct values.
Once the list is over 1 MB it gives up, and writes the rest of the row group plain, eight bytes a number, for the codec
to squeeze. For a fact table's keys, prices and times that is the worst of both: a megabyte of dictionary read first,
then plain bytes ZSTD works hardest on. Reading 10M unordered ids took 45 ms, 10M ids of a thousand values 12 ms.

Parquet has a third form for whole numbers, `DELTA_BINARY_PACKED`: each value as its distance from the one before, in as
few bits as its stretch of 64 values needs. Every file of ours has used it for `_row_id` since ADR-020.

It isn't better for every column (10M values each, written and read by this engine, nothing held in memory):

| The column | Size before | Packed | Read before | Packed |
|---|---|---|---|---|
| in order | 12.8 MB | 0.1 MB | 34 ms | 8 ms |
| times, nearly in order | 35.1 | 26.6 | 30 | 13 |
| prices | 38.3 | 31.4 | 39 | 14 |
| ids of a million values | 38.1 | 26.6 | 45 | 12 |
| random 64-bit ids | 82.6 | 80.6 | 17.4 | 17.2 |
| 20,000 values, evenly drawn | 19.1 | 19.9 | 13.1 | 16.1 |
| skewed (a few values most of the time, a long tail) | 13.7 | 31.2 | 20 | 23 |
| each value ten times in a row | 6.3 | 8.0 | 14 | 15 |

## Decision

1. **A file's columns of whole numbers are judged by its first 4,096 rows** (`file_formats::parquet::packs`): integers of
   32 and 64 bits, dates, times, decimals of up to 18 digits, at the top level of the table. The file begins once those
   rows are there, or at its end.
2. **A column is packed, with no dictionary, when** the distances between its values take fewer bits than places in a
   dictionary of them would (keys in order, times, counters), **or** hardly a value comes twice, so that a row group
   holds more of them than a dictionary should (65,536: the page is read whole, and each value is then a jump into it),
   and the distances are narrower than the values.
3. **Every other column is written as before.** A column that is judged wrongly by its first rows is right all the same,
   and no larger than its numbers plain.
4. **Files already written stay as they are** until a merge rewrites them. Every reader of ours reads both.
5. **No setting.** Who reads the files decides nothing here (below), and a table's own numbers decide the rest.

## Who reads it

It is in Parquet's format since 2013 (its "version 2" encodings). Checked on 2026-12-23: DuckDB, PyArrow, Polars and
delta-rs read our files with it here (`tools/…`); Spark reads it since 3.3 and Iceberg's own reader for Spark since
1.10.0 (September 2025), the versions `tools/formats_check.py` runs; Athena writes it into its own Iceberg tables. An
older Iceberg runtime for Spark refuses such a column and names the way round, its setting
`read.parquet.vectorization.enabled=false`. BigQuery's and Snowflake's pages don't say.

## What it gives

