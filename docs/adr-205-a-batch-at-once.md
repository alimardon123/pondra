# ADR-205: a batch at once where a row at a time was dear, and a NOT IN on its subquery

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-099 (DataFusion with our changes)

## Context

109 statements of one shape each (a sum, a CASE, a date plus a month, a NOT IN …) were timed over TPC-H SF1 beside DuckDB 2.0. Ours took 0.76 of its
time in the mean, and the benchmarks hide the ones that lose: no query of theirs is mostly a date's arithmetic. Of the ten that lost most, five were
one loop in Arrow or DataFusion that did for each row what a batch needs once.

## Decision

In our copy of the crates:

1. **A date plus or minus an interval** is worked out in whole numbers, as a timestamp's was already (`moved_day`, for both). chrono made a calendar's
   date of the number and a number of it again. Days past the year 200,000 are still chrono's.
2. **A CASE whose conditions compare columns and values, and whose results are columns and values** (`case/picked.rs`): each condition for the whole
   batch, then each row's result picked. DataFusion works a condition out for the rows no condition before it took, so that `CASE WHEN b <> 0 THEN a / b
   END` divides by no zero; that copies the rows left of each column at each condition, and merges the results from pieces of a row or two. A comparison
   can't fail, so nothing is lost. Where few rows are left for several conditions more, those few are copied after all. A CASE with a function, a cast
   or arithmetic in it goes as before.
3. **A text column's `is_ascii`**, which `length`, `substr` and others ask first, reads short texts in their views, and the longer ones in stretches: those that
   lie one behind the other in a buffer, up to 64 bytes apart, as one text. Where a stretch has another letter, each text is asked, as before.
4. **A DECIMAL column made DOUBLEs** goes by 64 bits where its values fit.

In the engine:

5. **`round` of a DECIMAL to so many places**, and a DECIMAL cast to an integer (`rounds.rs`), divide once, by 64 bits where a value fits. DataFusion's
   `round` works out the power of ten anew for each row, and divides 128 bits by it twice.

And in both:

6. **A NOT IN builds on its subquery where that has fewer rows** (`lists_its_subquery`). DataFusion never turns a NOT IN's join: it learned of a NULL among
   the subquery's rows only as it probed with them, so the table was the side kept in memory, whatever its size. Now a join that builds on the
   subquery knows of its NULLs before the first row of the table comes: with one, no row passes; without, none whose own key is NULL (unless the subquery
   has no row at all). A table that a HAVING keeps few rows of stays the side built on. Over nodes the subquery goes to each of them whole, as any side that is built on does, and each reads its own part of the table.

## Measured

The engine's part (5 and 6), beside main of 2027-01-01, which has the crates' part already (#2300). TPC-H SF1 in memory, 4 cores, milliseconds:

| | before | now | DuckDB 2.0 |
|---|---|---|---|
| `l_partkey NOT IN (SELECT p_partkey FROM part WHERE p_size < 25)` | 156 | 24 | 44 |
| `p_partkey NOT IN (SELECT l_partkey FROM lineitem WHERE l_quantity < 2)` | 8.1 | 6.6 | 12 |
| a grouped table a HAVING keeps 57 rows of, `NOT IN` the orders of one priority | 40 | 40 | 48 |
| `sum(round(l_extendedprice, 1))` | 27 | 9 | 8 |
| `GROUP BY round(l_extendedprice / 1000)` | 44 | 26 | 16 |
| `sum(l_extendedprice::BIGINT)` | 31 | 24 | 6 |

No query is slower: TPC-H 0.998 of the time over 22 queries (q16, which has a NOT IN, 0.75), TPC-DS SF1 1.000 over 99, ClickBench 0.997 over 43. The eight that
looked slower there (TPC-H q10, q14; TPC-DS q48, q59, q99; ClickBench q29, q30, q40) are even when asked alone, 15 to 25 rounds in both orders.
