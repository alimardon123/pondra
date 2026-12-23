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
3. **Every other column is written as before.** A column judged wrongly by its first rows reads the same,
   and is hardly larger than its numbers plain.
4. **Files already written stay as they are** until a merge rewrites them. Every reader of ours reads both.
5. **No setting.** Who reads the files decides nothing here (below), and a table's own numbers decide the rest.

## Who reads it

It has been in Parquet's format since 2013 (one of its "version 2" encodings). Checked on 2026-12-23 on a table of every
kind of number, published as Delta and Iceberg: DuckDB 2.0, PyArrow 26, Polars 2.2, delta-rs 1.6, PyIceberg 0.12 and
Spark 4.0.1 (the files, Delta 4.0.0, and Iceberg 1.10.0 through our REST catalog) read the counts, sums, least and
greatest values we do. By their own notes, Spark reads it since 3.3 and Iceberg's reader for Spark since 1.10.0
(September 2025); an older one refuses such a column and names the way round, `read.parquet.vectorization.enabled=false`.
Athena writes it into its own Iceberg tables. Trino is read by the release checks (`tools/upgrade_check.py lakes`), not
yet with these files. BigQuery's and Snowflake's pages don't say.

## What it gives

Four cores, this engine beside itself with the old form, the same answers throughout:

| | Before | Now |
|---|---|---|
| TPC-H SF1 read from its files (nothing held), 22 queries | 2.06 s | 1.50 s, each query faster (0.46 to 0.95 of its time) |
| its load, its files | 2.9 s, 250 MB | 2.4 s, 225 MB |
| TPC-DS SF1 read from its files, 99 queries | 8.66 s | 7.91 s |
| its load, its files | 5.2 s, 320 MB | 3.7 s, 264 MB |
| a row by its key, one column and two | 0.45, 0.35 ms | 0.39, 0.33 ms |
| TPC-H SF1 from the columns held in memory | 0.76 s | 0.76 s |

Of 18 kinds of number column, none came out larger, none read slower than two runs of one file differ (10%), and 7 were
read in a quarter to two thirds of the time.

## What was weighed

- *Packing every column of numbers*, with a small dictionary (16 KB): as fast on TPC-H, but the skewed and the
  20,000-value columns above came out slower, one of them twice the size.
- *No codec on packed columns* (not measured): pages that don't shrink already go through ZSTD as they are, at the speed of a copy, and
  those that do are the ordered ones, whose bytes a bucket is waited on for.
- *Judging each row group, or a whole file, instead of its first rows*: Parquet's writer takes its settings a file, and
  a second pass over the rows costs more than a column judged wrongly.
- *The system columns by the same rule*: they are known beforehand (ADR-020), so they need no judging.
