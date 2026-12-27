# ADR-168: a file's values are encoded many at a time

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-099 (crates taken with our changes)

## Context

`CREATE TABLE … AS`, an INSERT of a query, a loaded file, a flush and a compaction all end in Parquet's writer, and most of what they cost is there: a
million rows of six columns took 363 ms of processor time, about 300 of them encoding. The writer (`parquet`, the crate of Arrow) looks at one value at a
time: it takes a number's distance from the one before, looks for the least and the greatest one by one, writes each distance bit run by bit run, and finds a
value in the column's dictionary by a table of places, so it goes to the table and then to the value, each a miss of the cache. A decimal of more than 18
digits was made a small piece of memory of its own, with a count of its holders, before it was looked at.

## Decision

We take `parquet` into the changed crates (`docs/agents/raise-datafusion.md`) and its encoders go over many values at a time. A file is what it was, byte for
byte, but for point 5.

1. **Packed numbers** (DELTA_BINARY_PACKED): the distances of a block, their least and greatest, and what is left over the least are plain loops over 128
   values, which the compiler makes vectors of. Neighbours are joined two by two while two fit in a word, and whole words are written.
2. **The least and the greatest** of a column of numbers is such a loop too. A text's first 16 bytes as a number tell nearly always that it is neither, and
   where the column has a dictionary only the values that a page uses are looked at, each once.
3. **A dictionary's value lies in its slot whole** (`util/seen.rs`): a number, a decimal, or a text of up to 12 bytes in the form Arrow's views have, so a
   view is looked up as it is. One look finds it. Of a longer text the slot holds the length, the first bytes and a hash.
4. **A dictionary's places are packed eight at a time**, and a run is counted at once.
5. **Decimals of more than 18 digits go from Arrow's numbers to the page**, with no memory of their own on the way, and they get a dictionary as every
   other type does. The writer gave them none under version 1 of its settings. Every reader of Parquet takes one. So long decimals are the one kind whose
   files differ: 6% smaller over the random files below, and up to 4% bigger where nearly every value is another.

## What it gives

A million values of one column, encoded and compressed on one core, in ms:

| column | published | ours |
|---|---|---|
| ids one after another, packed | 8.3 to 8.6 | 3.4 |
| prices as whole numbers, packed | 9.3 to 10.4 | 5.7 to 6.0 |
| whole numbers of few kinds, dictionary | 12.4 to 12.6 | 6.0 to 6.7 |
| decimals of 12 digits, packed | 10.7 to 11.5 | 6.2 to 6.8 |
| decimals of 38 digits | 74 to 76 | 45 |
| texts of 100 kinds | 27.0 to 28.6 | 18.5 to 19.4 |
| texts of 50,000 kinds | 30.7 to 31.4 | 28.7 to 29.4 |
| texts all different | 40 to 45 | 45 |
| numbers with NULLs, packed | 12.8 | 10.2 |
| floating point, booleans | 22.7, 4.5 | 22.0, 4.4 |

`CREATE TABLE … AS SELECT * FROM` a table of a million rows (an id, a number of 1,000 kinds, a price, a text of 50,000 kinds, a time), 4 cores, medians, orders
swapped: 123 to 96 ms, and 337 to 258 ms of processor time. Its file is 1.5% bigger (8.04 to 8.16 MB): the price has 100,000 values, too many for a dictionary to pay.

## Tried, gives nothing

Reading the dictionary's slots for 32 values before comparing the first, so that their cache misses are waited for together: the same time for many
values, a fifth more for few.

## How it is checked

The crate's own tests, and random files (types, NULLs, runs, settings of pages and dictionaries, rows given in batches of any size) written by both writers:
24,000 and more are the same byte for byte, but long decimals. Files of all types are read back by this crate, by pyarrow and by DuckDB, with the same rows,
and each column's least and greatest value is the one that those rows have.

## Rejected

- **The newer release of the crate** (60.3.0). It is quicker by a third at packed numbers and by nothing at texts and decimals, and it needs Arrow 60,
  which the DataFusion we have doesn't take.
- **An encoder of our own beside the crate.** It would write pages, their headers, statistics and indexes a second time.
- **A quicker level or codec.** That is a choice of size against time, and another matter: a table's files are read many times.
