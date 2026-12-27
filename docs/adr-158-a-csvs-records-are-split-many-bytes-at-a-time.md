# ADR-158: a CSV's records are split many bytes at a time

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-099 (crates taken with our changes), invariant 308 (how a file on this machine is read)

## Context

A query on a CSV spends its time in Arrow's reader. `csv_core` goes over a record a byte at a time, and that alone was a quarter of the CPU of a
query on a 116 MB file. A date went through a parser of every spelling and through a calendar, a tenth to a fifth more; a time, a whole number and a
float each went through one that takes every form of them. Nearly every value of nearly every file is spelled in the one plain way.

## Decision

1. **Whole records are split by their marks, found 64 bytes at once** (`arrow-csv`, `reader/plain.rs`): the delimiter, the quote and the line ends. Only
   the marks are looked at one by one. A quote doubled inside a quoted field is one of them, and is taken out where the field lies.
2. **What isn't that goes to `csv_core`, from where the record starts**: a record with another number of fields, one that the piece read so far cuts, one
   with bytes after a closing quote, and the first of a file, which may have a byte order mark. So do all records of a format with an escape, a comment
   or a line end of its own, or whose delimiter or quote isn't one ASCII byte.
3. **A plain value is read in few steps** (`reader/values.rs`): `YYYY-MM-DD`, that with `HH:MM:SS` and a fraction, up to 18 digits, up to 15 with a point.
   Any other spelling goes to the parser that read it before, which also words every refusal.
4. **The same answers, by test.** The crate reads 20,000 made-up files with the short way and without it, whole and in pieces, and every day of ten
   thousand years, and compares.
5. **It is a change to the crate**, beside our others (ADR-099): DataFusion's CSV source calls that reader, and what is around the two short ways (the texts
   that are NULL, headers, short records, each type's builder, a refusal's words) stays as published.

6. **A text file on this machine is cut into pieces of 2 MB at least, not 16** (`morsels`), as many as sixteen for four cores. With the reader twice
   as quick, a load ran its last quarter on one or two cores: 116 MB were seven pieces, and a core that ended its second had no third to take. A
   bucket's stay 16 MB, as each is a request, and so do Parquet's.
7. **The last streams of a write are encoded on several cores** (`tier::write_until`, `running`): once fewer of them still run than there are cores, as
   a write of fewer streams than cores was from its start. A query whose rows all come out of two of its four parts has only those two to write.
8. **What a value is written as is told by hand** (`reader/mod.rs`, `written_as`), where a file's types are inferred. The eight regexes that said it took
   3 ms to make, in each process that reads a CSV, and ten times as long a value. A test holds the one against the others.
9. **A file whose records' ends are known only from its start is cut there by one core and read on the others** (`CsvRanges::pieces`): a compressed one,
   and one whose values hold line ends. The core that inflates it looks for the quotes (`file_shape::Records`) and gives pieces of 1 MB that each end a
   record. Each is read as a file of its own, the first alone with the header, and they come in their order, so a refusal still counts its line from the
   file's start. A query with a LIMIT of its own over such a file reads its first rows as before.

## What it gives

One program (4 cores, no server, the reader as published against this one behind a switch, both orders), best of five, in ms
(CPU in brackets). A CSV of 3,000,000 records and 116 MB (an integer, a date, a text, an amount, a small integer), and one of
1,500,000 records and 91 MB (an integer, two times, an amount). DuckDB 2.0 beside it:

| | As published | Now | DuckDB |
|---|---|---|---|
| `count(*)` | 76 (211) | 37 (97) | 150 |
| An aggregate of each column | 169 (492) | 108 (308) | 227 |
| One column's sum | 88 (247) | 43 (117) | 142 |
| Into a table | 369 (1,083) | 324 (904) | 225 |
| Two times: the most of each column | 152 (399) | 88 (220) | 265 |
| Two times: into a table | 216 (613) | 156 (434) | 153 |

Then points 6 and 7, of the same program with and without them (another hour of the same machine):

| | Without | With |
|---|---|---|
| The first file into a table | 336 (950) | 287 (900) |
| An aggregate of each column | 114 (319) | 90 (313) |
| The second file into a table | 157 (436) | 138 (434) |
| A table AS a window over two groups of the first | 380 | 290 |

And point 9, the first file compressed (gzip, zstd) and with a line end in a value (the middle of two rounds, on the machine alone):

| | Before | Now | DuckDB 2.0 |
|---|---|---|---|
| gzip: `count(*)` | 495 ms | 411 | 879 |
| gzip: an aggregate of each column | 750 | 442 | 968 |
| zstd: `count(*)` | 318 | 199 | 450 |
| zstd: an aggregate of each column | 590 | 240 | 532 |
| A line end in a value: `count(*)` | 215 | 75 | 153 |
| A line end in a value: an aggregate of each column | 468 | 130 | 244 |

The reader alone, on one core: the first file's typed records 440 → 250 ms, the second's 365 → 185, long texts 93 → 52, every
field quoted 130 → 95, a doubled quote in each record 64 → 52.

## Rejected

- **A CSV reader of our own.** The two short ways would be the same code there, so it would be no quicker, and everything point 5 names would be there twice.
- **AVX2 or AVX-512, asked for as the program starts.** SSE2, which every x86-64 has, already takes the splitting to a few percent of a query. Another processor
  finds the marks eight bytes at a time.

## Not covered

A decimal column is read from its text by `file_numbers`, exactly. A JSON file is ADR-160's; both readers refuse a number that isn't whole where whole
numbers are read (the JSON reader cut it: `7.5` was 7). A load's rows are packed as Parquet, which is most of its CPU now.
