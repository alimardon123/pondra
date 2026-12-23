# ADR-091: Memory holds what is read, in the bytes it needs

**Date:** 2026-12-22 · **Status:** accepted and built · **Builds on:** invariants 212 and 435 (the hot columns), ADR-089 (a written
file is in memory at once). **Replaces:** nothing.

## Context

A node keeps the columns its queries read in memory, decoded, up to half the machine's RAM. They were held as a query reads them: a
line item's four columns of TPC-H's Q5 are 32 bytes a row with prices in doubles, 48 in decimals. At scale 100 that is 19 GB of line
items, or 29, for a cache of 16: a materialized view kept from each change read some of them from Parquet again for every ten thousand
new suppliers, and the node still took 21 GB.

The rows still in the log were worse. Past 256 MB a node keeps few of them, and each read unpacked every column. Three million line
items in the log cost each of the view's small changes 0.9 s and 650 MB, for four columns of sixteen.

## Decision

1. **A held batch of numbers takes the bytes its values need** (`narrow.rs`). Integers, dates, times and decimals are kept as their
   distance from the batch's least value, in one, two or four bytes. So are doubles that are decimals of up to three places, as prices
   from CSV, JSON and pandas are: as counts of a part of their last place, each batch checked bit for bit. A batch whose distances
   need more, or whose doubles are no such decimals, stays as it is, and so do strings.
2. **A query reads wide numbers, made as the scan gives them out.** This is not paid for with speed. Memory is slower than the
   widening: fewer bytes come from it, and the wide batch lives in the core's own cache.
3. **Rows are dropped before their numbers are made wide** (`unread.rs`). A filter right above a scan runs as one step with it: its
   conditions read their own columns first, one after another, and the other columns are made wide for the rows left alone. The plan
   says what it said.
4. **A scan looks a join's keys up itself, on the numbers as they are held** (`kept_keys.rs`). A join reads its small side whole
   before a row of the big one. As it does, it sets a bit for each key that side has, among the values the big side's key may hold
   (known from the held column's ranges), and the scan looks each row's key up there before anything else of the row is read. Only
   where that pays: a long scan's key of whole numbers, four values a row or fewer, and a join expected to keep a quarter of the rows
   or fewer, or whose small side has an eighth of the values or fewer. A lookup that keeps more than half is let go, and a scan's
   batch that loses no row is handed up as it is, never copied.
5. **The planner is told the wide size.** What a side of a join takes in memory is what it takes once read, so plans don't change.
6. **A log too big to keep whole is read in the columns the scan asks for** (`query::tail_bounded`), and those are what is kept of it.
   The other columns' bytes are passed over, not unpacked. A log that fits is kept whole, as it was: one copy for every query.

## Consequences

- The same memory holds two to sixteen times the numbers. The budget stays half of RAM (invariant 435), and gives way as before.
- A batch a query holds is its own when it was narrow: the cache can let go of the column at once.
- A query for one row still widens the 8,192 numbers around it in the columns its conditions read, and no others.
- A join's small side tells more than it did, so a view that joins a big table takes less for each small change of a table it joins.

## Measured

On four cores (12-23, the program before this and after it):

- **Memory:** the ten loads of ADR-089's measure, Q5 kept: the cache held 0.9 GB at the peak where it held 2.0 GB, the process 3.6 GB
  where it took 4.1 GB.
- **TPC-H at scale 1 from memory**, all 22 queries, nine rounds, both orders: 1.04 s to 0.89 s with decimals, 1.06 s to 0.94 s with
  doubles. Q7 0.59, Q3 0.66, Q21 0.73, Q5 0.76, Q19 0.77 of what they took. None is slower: the seven that read 2 to 7% over were run
  again, both programs up and 120 runs of each in turns, and are within 3% on the clock and on the CPU.
- **Small changes** (0.1% of scale 2 at a time, Q5 kept): 0.23 s to 0.16 s each, the first load of all the rest 16 s to 10 s.

## Considered

- **Bit packing** (17 bits for a supplier's key, not 32). It holds up to half as much again, and unpacks at a fraction of the speed of
  bytes without vector instructions we would have to write by hand.
- **A double as its count and a division** (0.29 as 29 / 100). Right for every decimal, and the division alone takes as long as
  reading the double from memory. 29 × 0.01 is quick and wrong (0.29000000000000004). A count of parts whose own size a double says
  almost exactly, 203 × 1/700, is quick and right (`narrow::PARTS`).
- **Exceptions beside a batch that is nearly all decimals** (ALP, as DuckDB and Parquet have it). One odd value leaves its 8,192 rows
  wide here; no table we measured has them.
- **Narrow only when the cache is full.** Two forms of each column, and the first is slower to read as well as bigger.
- **Asking the join's own filter for each value, or by each row's key** (DataFusion's dynamic filter; what this did first). For each
  value, it pays only where a key has many rows a value; by each row's key it hashes and looks up as the join does, and cost TPC-H q5
  what it saved.
- **Handing the narrow numbers to the query** (Arrow's Decimal32 and Decimal64, dictionaries). Every operator and function would have
  to take them. A filter and a join's keys, which drop most rows of the longest scans, read them held; the rest reads them wide.
- **A keyed state for each join of a view**, as Feldera keeps (dbsp's indexed batches). It is one more copy of the rows a view, in memory or on
  disk. The columns in memory answer the same question from the copy every query shares.
