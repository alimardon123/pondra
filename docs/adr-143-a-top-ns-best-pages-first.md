# ADR-143: a top N reads a file's best pages first

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** the files of a top N read best first (`hot::TopFirst`), 256 KB pages (12-25)

## Context

`SELECT * FROM logs ORDER BY ts DESC LIMIT 10` over a file of a million rows that isn't in memory yet read all of it: 160 to 250 ms, where DuckDB 2.0.1 takes 4. It is the first
question anyone asks of a table, and a console asks it of every table it opens.

The parts were there. A lake's files are read best first by the bounds the catalog keeps, and DataFusion's top N puts its bound, the worst row it still keeps, into the scan as a filter.
But which pages of a file to read is settled as the file is opened. By then there is no bound, and one file written in bulk is one row group of up to a million rows: the bound comes when all of it
is on its way.

## Decision

1. **Each partition reads its first file in two goes** (`best_pages::BestPages`): first the pages with the best values of the first ORDER BY column, 32,768 rows of them or what the top N keeps; then,
   by the bound the sort has by that time, those of the others that may still hold a row it keeps. That is none of them where the file lies in the order asked for, or near it.
2. **The file says its pages** (`TableFileFormat::pages`: rows, least, greatest, NULLs), and is read for some of its rows (`TableFileFormat::only`). A format that says none is read as it was.
3. **A file whose pages overlap is read whole, as it was**: where more than half its rows lie in pages that may hold a row better than the worst of the first go. The page index is read for nothing then, which is
   what a scan reads as it opens a file anyway.
4. **Only the first file of each partition.** The others are opened when there is a bound, from the queue the partitions share, as before.
5. **Not** for a REAL or DOUBLE key (a page's greatest value says nothing of a NaN), a key a file holds as another type, or a scan under a filter of its own above it: that hands its rows on 8,192 at a
   time, so a first go that few of pass leaves the sort with no bound.

## Rejected

- **Files cut into row groups of 100,000 rows.** Every scan would pay for it: more, smaller dictionaries and more requests. The pages were there.
- **A sorted scan** (the file's order told to the planner, so that a LIMIT stops it). A file is seldom sorted all through: a log's rows come nearly in order.
- **Reading page after page, best first, until none is left that may hold a better row.** The fewest pages, and as many requests, one waiting for the other: over a bucket that is slower than two goes.

