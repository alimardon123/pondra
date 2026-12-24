# ADR-109: a file's rows are looked up by a join's keys before the rest of them is decoded

**Date:** 2026-12-24 · **Status:** PARKED, not in main (measured, see the end) · **Builds on:** ADR-091 (memory holds what is read), ADR-101 (a change's keys
are looked up by the block)

## Context

A scan of columns held in memory looks up the keys of a join above it before it reads anything else of a row (`kept_keys`). A scan
of files did not. It decoded every column of every row, and the join dropped most of them: DataFusion's own filter from the join
rules out whole row groups by their least and greatest key, and nothing more.

That is what keeping an answer over a table too big for memory pays. TPC-H Q5 kept over 30 million line items asks, for a tenth of
new suppliers, for the line items of a year's orders from one region. Held in memory the scan hands the join 0.46 million rows and
the change takes 104 ms. From files it handed on all 30 million: 375 to 455 ms, and 1,254 ms of CPU. At scale 100 no machine we
measured holds the line items, and every batch reads them again.

## Decision

1. **A scan of files is asked as a held one is.** `KeysInScan` finds the scan under the join as before; for a scan of files it takes
   the rows and the key's least and greatest value from the files' statistics. The same bounds say whether it pays: a long scan, a
   key whose values are near each other, a join expected to keep few rows. A key past those bounds goes up, so statistics that are
   only near do no harm.
2. **The format does the reading** (`TableFileFormat::keeping`): it is given the condition and the scan's column, and reads its rows
   so. Parquet's entry gives the condition to DataFusion's reader, which decodes the key's column of a row group, asks, and then
   decodes the other columns only for the rows kept. A format without a way to do it says nothing, and its rows go up as they did.
3. **The scan's filter stays what it was.** With filters pushed into the reader, DataFusion works out every one of them for each row,
   and that made TPC-H a third slower from files. So the filter the scan had goes on ruling out files, row groups and pages by
   their statistics, and is asked of no row (`parquet::Skips`); the filter above the scan works on what is left.
4. **A filter that may fail on a row keeps the lookup out from under it.** A division by zero fails the query whether or not a join
   has the row's key (as ADR-107's second point for a held scan).
5. **It lets go as the held one does**: after 32,768 rows, if more than half were kept, no more is looked up.

## What was weighed

- *Turn on DataFusion's pushed-down filters for such a scan.* The join's filter is then asked of each row, by a hash and a look into
  the join's table: the work the lookup is there to save.
- *Drop the rows after they are decoded, before the join.* It saves the join's probe, a quarter of the CPU, and decodes everything.
- *Hold the keys' columns of a big table in memory, and only those.* It is worth trying after this one; the rows would still have
  to be read from files by their places.

## What it gives

Suppliers' change over 30 million line items from files (SF10, 4 cores): 430 to 340 ms, 1,302 to 1,022 ms of CPU. Customers': 350 to
300 ms, 990 to 878.

A join over 6 million line items from files (SF1, the two programs in turns, 7 rounds; time and CPU against the one without):

| Rows kept | Orders' keys | Suppliers' keys |
|---|---|---|
| 0.2% / 1% | 0.99 / 0.95 | 0.90 / 0.85 |
| 2% | 0.96 / 0.87 | |
| 10% | 1.06 / 1.02 | **1.21 / 1.26** |
| 30% | 0.99 / 0.96 | **1.35 / 1.41** |
| 45% | 1.08 / 1.05 | **1.41 / 1.37** |
| 100% | 1.01 / 1.11 | **1.15 / 1.17** |

So it pays only where a row in fifty or fewer is kept and those lie apart; elsewhere the reader's two passes cost more than the
decoding they save. That breaks "no query slower", so it is parked. To try next: the lookup on a decoded batch, before the join
(`Sift` over the scan's stream, as a held scan's): it saves the join's probe and the copy, and can let go at no cost.
