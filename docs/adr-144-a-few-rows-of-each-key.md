# ADR-144: one comparison beside the keys, and a few rows of each key are enough

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-130 (a semi join is handed each key once)

## Context

`EXISTS (SELECT 1 FROM a b WHERE b.g = a.g AND b.id <> a.id)`, is there another row like this one, met every row with every row of its key: over a minute for 3 million rows
whose key has 100 values, where DuckDB 2.0.1 takes 0.1 s. So did "an earlier one" (`b.id < a.id`) and "nothing greater" (`NOT EXISTS (… b.v > a.v)`, the greatest row of each key).
ADR-130 hands the join each key once, but took the comparison's column for a key too, and an `id` never repeats.

## Decision

1. **The set keeps the values the comparison needs, not all.** For `x <> y`, two values of `x` that differ: if any value of the key differs from `y`, one of two different ones does. For `x < y` and
   `x <= y` the least, for `>` and `>=` the greatest. A NULL passes none of them, and is never handed on.
2. **It stays a filter.** A row goes on where its value is one that is needed so far, so nothing waits: values that come in the worst order give one row a key and batch. And the set may be let go of at any time, as before.
3. **Only one comparison, of a bare column of the asked side with anything of the asking side's.** Of numbers, dates, times, texts and booleans. A DOUBLE's two zeros are made one first, as the comparison takes them. Two
   comparisons (`b.t > a.t AND b.t < a.t + 5`) ask for a range, which no few values answer.

## Rejected

- **Rewriting to a GROUP BY** (`a.id <> min(b.id) OR a.id <> max(b.id)`), as a planner's rule. It is right for `<>`, but holds every key before the first row goes on, and says in the plan what nobody wrote.

## What it gives

Four cores, a table of 200,000 rows held in memory, 100 values of `g` (before; now), and 1 M rows beside DuckDB 2.0.1:

| query | 200,000 rows before | now | 1 M rows now | DuckDB |
|---|---|---|---|---|
| `EXISTS (… b.g = a.g AND b.id <> a.id)` | 957 ms, 3.5 CPU-s | 5 ms | 8 ms | 23 ms |
| `EXISTS (… b.id < a.id)` | 939 ms, 3.5 CPU-s | 5 ms | 12 ms | out of memory |
| `EXISTS (… b.v > a.v)` | 1,149 ms, 4.2 CPU-s | 8 ms | 18 ms | out of memory |
| `NOT EXISTS (… b.v > a.v)` | 1,132 ms, 4.2 CPU-s | 6 ms | 19 ms | out of memory |
| a key on every row, `b.id <> a.id` | 13 ms | 12 ms | 61 ms | 70 ms |

(Before, the time grew with the square of the rows. DuckDB had 1 GB of disk to spill to.) TPC-H at scale 1 from memory: 1.005 of the time before, TPC-DS 0.998, the same answers; queries
without such a comparison are as they were.
