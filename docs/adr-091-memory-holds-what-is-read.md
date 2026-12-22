# ADR-091: Memory holds what is read, in the bytes it needs

**Date:** 2026-12-22 · **Status:** accepted and built · **Builds on:** invariants 212 and 435 (the hot columns), ADR-089 (a written
file is in memory at once). **Replaces:** nothing.

## Context

A node keeps the columns its queries read in memory, decoded, up to half the machine's RAM. They were held as a query reads them: a
line item's four columns of TPC-H's Q5 are 32 bytes a row with prices in doubles, 48 in decimals. At scale 100 that is 19 GB of line
items, or 29, for a cache of 16: a materialized view kept from each change read some of them from Parquet again for every ten thousand
new suppliers, and the node still took 21 GB.

The rows still in the log were worse. Past 128 MB a node keeps none of them, and each read unpacked every column. Three million line
items in the log cost each of the view's small changes 0.9 s and 650 MB, for four columns of sixteen.

## Decision

1. **A held batch of numbers takes the bytes its values need** (`narrow.rs`). Integers, dates, times and decimals are kept as their
   distance from the batch's least value, in one, two or four bytes. So are doubles that are decimals of up to three places, as prices
   from CSV, JSON and pandas are: as counts of a part of their last place, each batch checked bit for bit. A batch whose distances
   need more, or whose doubles are no such decimals, stays as it is, and so do strings.
2. **A query reads a wide batch, made as the scan gives it out.** This is not paid for with speed. Memory is slower than the
   widening: fewer bytes come from it, and the wide batch lives in the core's own cache.
3. **The planner is told the wide size.** What a side of a join takes in memory is what it takes once read, so plans don't change.
4. **A log too big to keep whole is read in the columns the scan asks for** (`query::tail_bounded`), and those are what is kept of it.
   The other columns' bytes are passed over, not unpacked. A log that fits is kept whole, as it was: one copy for every query.

## Consequences

- The same memory holds two to sixteen times the numbers. The budget stays half of RAM (invariant 435), and gives way as before.
- A batch a query holds is its own when it was narrow: the cache can let go of the column at once.
- A page of a filter is still a whole batch: a query for one row widens the 8,192 around it.

## Measured

MEASURED

## Considered

- **Bit packing** (17 bits for a supplier's key, not 32). It holds up to half as much again, and unpacks at a fraction of the speed of
  bytes without vector instructions we would have to write by hand.
- **A double as its count and a division** (0.29 as 29 / 100). Right for every decimal, and the division alone takes as long as
  reading the double from memory. 29 × 0.01 is quick and wrong (0.29000000000000004). A count of parts whose own size a double says
  almost exactly, 203 × 1/700, is quick and right (`narrow::PARTS`).
- **Exceptions beside a batch that is nearly all decimals** (ALP, as DuckDB and Parquet have it). One odd value leaves its 8,192 rows
  wide here; no table we measured has them.
- **Narrow only when the cache is full.** Two forms of each column, and the first is slower to read as well as bigger.
- **Handing the narrow numbers to the query** (Arrow's Decimal32 and Decimal64, dictionaries). Every operator and function would have to take them.
- **A keyed state for each join of a view**, as Feldera keeps (dbsp's indexed batches). It is one more copy of the rows a view, in memory or on
  disk. The columns in memory answer the same question from the copy every query shares.
