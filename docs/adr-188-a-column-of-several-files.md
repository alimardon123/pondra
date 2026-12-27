# ADR-188: a column of several files has one type, and it is guessed in one pass

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-026 (files by name), ADR-158 and ADR-160 (a CSV's and a JSON file's rows)

## Context

`SELECT … FROM 'sales/*.csv'` was refused as soon as two files gave a column two types: `Fail to merge schema field 'amount' because the from data_type =
Float64 does not equal Int64`. January's amounts are whole and February's aren't; one export writes `10:00:00` and the next `10:00:00.25`. It was so for CSV,
JSON, Parquet and Arrow files, with `types` that said what the column is, too. DuckDB reads all of these. Where the first file alone had the 1,000 rows
that a guess looks at, the second one was never looked at, and its first `2.5` was refused as no whole number.

And the guess of a small file's types was most of a query over it. A CSV's cells each went through nine regular expressions, which are compiled
anew for every file; a JSON object was made in full, and a set of types for each of its values. Of the 21 ms of a sum over a CSV of 1,000 rows and
12 columns, 16 were the guess.

## Decision

1. **A guess gives way** (`file_types::guessed`). A CSV and a JSON file say no types, so their column is what one file with all the rows would have
   been given: whole numbers and others are DOUBLE, times take the finer part of a second, a date beside a time is a time, and everything else
   that differs is text, which any value there can be read as. A list's items and a struct's fields are looked at the same way, each by itself.
2. **A type that a file says is kept unless one holds it whole** (`file_types::stored`). Parquet and Arrow files say their types, so two of them are made one only
   where each value stays what it is: whole numbers, decimals that fit 38 digits, times of one zone, texts. Where one is REAL or DOUBLE, a whole number and a DECIMAL
   are DOUBLE too, as a UNION ALL of the files is: past 15 digits that is the DOUBLE nearest to them. Anything else is refused,
   by the names of the two files and of the two types, with what to write: `columns => {'a': 'VARCHAR', …}`. DuckDB takes the first file's type there, so
   the answer depends on the files' names.
3. **What the caller says goes first.** A column named in `types` or `columns` is read as that, whatever the files hold. `types` takes what a CSV's text
   can be cast to as well: a list, a UUID, a BYTEA, an INTERVAL, and the key of a folder (`n=01`).
4. **A file's own figures count only where its type is the table's.** A Parquet file's smallest and largest values of such a column are of the
   file's type, so they are left out of the plan, and its rows are read.
5. **Each file is looked at, all over** (`file_shape::look`): all of up to 32, else the first sixteen and as many evenly among the rest, the last too. A file of up to
   128 KB is looked at whole. Of a larger one it is the first 1,000 records and the lines at eight places of 16 KB, evenly over the file, the last at its
   end; of several files each has fewer places. A file most often changes where it was appended to, so its first rows are the ones that say least of
   its last. The places are read beside the first bytes, all files at the same time: a folder of 32 in a bucket takes one round trip. A
   compressed file has its first 1,000 records alone, and so has a JSON list of objects past 128 KB, a CSV whose quoted values hold line ends
   (at any place that is looked at: it is then read as one that has them), and a file on a web server that sends no part of one by itself.
   Arrow files say their types, so every one is asked, as every Parquet file is.
   What was guessed is kept until the file changes, so the next query over it reads nothing for its columns.
6. **The types are guessed in one pass** (`csv_guess.rs`, `json_guess.rs`): a cell or a value adds what it can be to its column's few bits, and nothing is made of
   it. They are Arrow's types by test: every pair of some fifty texts is compared with Arrow's own inference, and what the pass can't read
   (a broken quote, a line that is no object) goes to Arrow's, which words the refusal.

Not done: a value that no place shows and that isn't of the type is still refused, with the column, the file, and what to write.

## What it gives

| `SELECT sum(c5)` of 12 columns, ms | before | now | DuckDB |
|---|---|---|---|
| a CSV of 1,000 rows, the first query | 24 | 4.8 | 87 |
| and the next one | 20 | 3.6 | |
| a JSON file of 1,000 rows, the first query | 8.1 | 5.4 | 14 |
| and the next one | 7.2 | 3.7 | |
| sixteen CSVs of 1,200 rows, the first query | 28 | 20 | 348 |
| and the next one | 23 | 5.7 | |
