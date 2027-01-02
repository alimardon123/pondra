# ADR-212: what a batch gives a group is added up once

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-099 (DataFusion with our changes), ADR-199 (`few_groups.rs`)

## Context

Each aggregate goes over a batch's rows for itself. TPC-H's query 1 has four sums, three averages and a count: eleven additions a row, of five columns and
one count, since each average adds up the sum that stands beside it a second time, and the rows a third, fourth and fifth. And most of its rows fall in two
groups, so each addition waits for the one before it to be stored.

## Decision

Where a GROUP BY is known to have few groups (`few_groups.rs`) and a batch's rows fall in at most 256 of them, 32 rows and more a group, `batch_sums.rs`
adds up the batch first: its rows once, and each column of a DECIMAL sum or average once. Each group's are added up in four places by turns, so that none
waits for the last. An aggregate is then given a partial state for the groups met, which its own accumulator merges, as the last step of a GROUP BY over
several cores always did. Nothing is kept from one batch to the next, and an answer is the same: DECIMALs and counts are exact in any order.

It is done only where it is fewer additions than the aggregates' own (from 2,048 rows a group where it is one fewer, as for `sum(x), count(*)`; never for a
lone `avg`, whose own loop does both), and only for what is exact: a sum of floats depends on its order and stays as it was,
as does a column with a NULL in the batch and a sum that could pass 38 digits.

Three things beside it:

- **Keys of one letter** (`places.rs`), such as its flags: a table of the letters gives a row's place, and no hash is made.
- **DECIMAL plus or minus a constant** (`checked.rs`), as `1 - l_discount`: a batch's sums are written in one loop, checked at its end.

- **Sums of one DECIMAL column and constants** (`checked.rs`, and `linear_aggregates.rs` in our copy of DataFusion's optimizer): `sum(x + 5)` beside `sum(x)`
  is `sum(x) + 5 * count(x)`, and `sum(x * 1.2)` is `sum(x) * 1.2`. DataFusion does so for two and more sums with constants, of any type, and for a
  DECIMAL counted the rows in the constant's own type, so that `sum(x + 0.5), sum(x + 1.5)` was refused. Only where the column's own sum can't pass 38
  digits however many its rows (its digits and the places the constant adds, 20 at most); each sum keeps the type it had.
  A plain `sum(x)` counts beside them for a DECIMAL alone: a DOUBLE's last digit, or a BIGINT past its range on the way, would depend on the sums beside it.

## Measured

On four cores, beside the program without it, in turns, medians:

| | before | now |
|---|---|---|
| TPC-H's query 1, SF1, in memory | 1 | 0.85 |
| TPC-H's 22 queries, in memory | 1 | 0.99 |
| ClickBench's 43, TPC-DS's 99 (SF1), in memory | 1 | 0.99, 1.00 |
| `sum(x), sum(x + 1), avg(x)` by supplier, 6 million rows of a file | 36.4 ms | 32.1 ms |
| two sums for each of 1.5 million orders | 65.8 ms | 62.6 ms |
