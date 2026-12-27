# ADR-143: a top N reads a file's best pages first

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** the files of a top N read best first (`hot::TopFirst`), 256 KB pages (12-25)

## Context

`SELECT * FROM logs ORDER BY ts DESC LIMIT 10` over a file of a million rows that isn't in memory yet read all of it: 160 to 250 ms, where DuckDB 2.0.1 takes 4. It is the first
question anyone asks of a table, and a console asks it of every table it opens.

The parts were there. A lake's files are read best first by the bounds the catalog keeps, and DataFusion's top N puts its bound, the worst row it still keeps, into the scan as a filter.
But which pages of a file to read is settled as the file is opened. By then there is no bound, and one file written in bulk is one row group of up to a million rows: the bound comes when all of it
is on its way.

## Decision

1. **The sort runs twice** (`best_pages::BestPages`). First over the pages with the best values of the first ORDER BY column alone, 32,768 rows of the file with the best of all, or 16 MB where rows are wide. The N rows
   it finds give the bound. Then the sort runs as planned over all the rest, by that bound: the files, row groups and pages past it go unread, which is all of them where the files lie in
   the order asked for, or near it. The first run's rows and the second's are sorted once more.
2. **Through what lies between the sort and the scan**: filters, projections, and the join that hides what newer rows in the log have changed. Each says of a row by itself whether it stays, so
   the rows may come in two parts. `WHERE level = 'error' ORDER BY ts DESC LIMIT 10` is as quick as the query without it, as long as 10 of the 32,768 rows pass; where fewer do, the second run
   has no bound and reads the rest, or, where the file has several row groups, all of it: a file read by its pages can't leave out a row group once a bound comes.
3. **The file says its pages** (`TableFileFormat::pages`: rows, least, greatest, NULLs), and is read for some of its rows (`TableFileFormat::only`). A format that says none is read as it was.
   A big file that several cores read in pieces is one file here: the first run takes the best pages of all its pieces, and each piece goes on with its own others.
4. **A file whose pages overlap is read as it was**, in one run: where more than half its rows lie in pages that may hold a row better than the worst of the first run. The page index is read
   for nothing then, which a scan reads as it opens a file anyway.
5. **Not** for a REAL or DOUBLE key (a page's greatest value says nothing of a NaN), a key a file holds as another type, a LIMIT over 32,768 rows, or files that are small: less than
   4 MB together and fewer than 262,144 rows.

The rows of the first run don't go through the second's sort: it lets go of a row that ties with its bound, as one of those it has met holds that place, and the first run's last row is
that tie. So a sort of its own takes both.

## What it gives

A million rows of eight columns in one file, nearly in the order of `ts`, read from files on 4 cores (`l1-wip/scripts/top/bp.py`), ms and CPU-ms:

| | before | now |
|---|---:|---:|
| `ORDER BY ts DESC LIMIT 10` | 167, 170 | 14, 10 |
| the oldest ten | 32, 30 | 8, 0 |
| `LIMIT 1000` | 234, 240 | 17, 20 |
| `WHERE level = 'error'` (1 row of 50) | 38, 40 | 9, 10 |
| `WHERE v < 1000` (1 row of 1,000) | 34, 30 | 8, 10 |
| three of the columns | 92, 90 | 7, 10 |
| `ORDER BY ts DESC, id` | 169, 170 | 15, 10 |
| by a column in no order (read as before) | 34, 40 | 34, 40 |
| `LIMIT 100000` (read as before) | 287, 290 | 290, 290 |

The same in eight files of 125,000 rows. A table of 2 million rows with a primary key and changes in its log: 9 to 13 ms, with a WHERE too, 42,000 to 49,000 rows read.

TPC-H at scale 1: 1.009 of the time before from files, 0.981 in memory; its query 19, which has no top N, read 1.075 in nine rounds and 0.992 in sixty of its own. TPC-DS's 99 queries from
files: 0.989, the CPU 0.983. The same answers.

## Rejected

- **Files cut into row groups of 100,000 rows.** Every scan would pay for it: more, smaller dictionaries and more requests. The pages were there.
- **A sorted scan** (the file's order told to the planner, so that a LIMIT stops it). A file is seldom sorted all through: a log's rows come nearly in order.
- **Two goes inside the scan**, the sort run once: built first. What lies between holds rows back (a filter hands them on 8,192 at a time, an exchange reads ahead), so the second go
  could begin before the sort had seen a row of the first.
- **Reading page after page, best first, until none is left that may hold a better row.** The fewest pages, and as many requests, one waiting for the other: over a bucket that is slower than two runs.
