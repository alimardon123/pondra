# ADR-161: the first thousands of rows are picked out, not kept in a heap

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-099 (crates taken with our changes)

## Context

`ORDER BY amount LIMIT 100` keeps a heap of the best hundred rows and looks at each row that comes in once. That is quick for a hundred rows. A report's
`LIMIT 10000`, an export's `LIMIT 100000` and a page far down a list (`OFFSET 50000`) kept a heap as large: each row that came in went up or down it, one
miss of the cache a step, and had memory of its own for its key, let go when a better one took its place. The heap was sorted whole each time the rows it
held on to had doubled. So the first 100,000 of a million rows took 195 ms where all million in order took 85.

## Decision

`TopK` (`datafusion-physical-plan`, `topk/kept.rs`) lets the rows that may be among the best gather, and now and then picks the best `k` of them out.

1. **A pick is one pass** (`select_nth_unstable`), not a sort. It also tells the worst of the best `k`, which is what a later row has to beat and what the
   scan below skips files, row groups and rows by. Up to 4,096 rows there is a pick after each batch that brought one, and within a batch once twice
   `k` have gathered, so the worst is known as exactly as before; past that, once a quarter more than `k` have gathered.
2. **A row is 32 bytes**: the first 16 of its key as one number, and where it lies. The rest of a longer key (a text, two numbers) is looked at only where
   those are the same.
3. **Rows are copied out of their batches as they come**, where they are fewer than half of one, and their texts with them, so a batch isn't held for
   the few rows of it. The kept rows are copied together once twice as many are held, or once 8 MB, and half of all, is of rows that went.
4. **Rows that tie by every key stay in the order they came.** They came in any order before.
5. **The answer is copied out a batch at a time**, as it is read, and its memory is counted until its end.

The groups' own first rows (`row_number() … <= 3`) keep their small heaps: a group's few rows are what a heap is good at.

## What it gives

4 cores, no server, a million rows of five columns in a table, all columns asked for, in ms, before → now (DuckDB 2.0):

| ORDER BY | LIMIT 100 | LIMIT 1,000 | LIMIT 10,000 | LIMIT 100,000 | LIMIT 300,000 |
|---|---|---|---|---|---|
| `amount` | 8.8 → 7.0 (10) | 19 → 7.8 (14) | 76 → 14 (65) | 254 → 49 (68) | 398 → 72 (86) |
| `name, id` | 8.7 → 8.3 (14) | 12 → 9.4 (16) | 44 → 15 (56) | 150 → 56 (60) | 267 → 104 (67) |
| `id DESC`, the order it lies in, backwards | 6.8 → 3.9 (6.7) | 8.6 → 4.0 (7.3) | 20 → 6.8 (28) | 70 → 31 (29) | 167 → 68 (43) |

## Rejected

- **All rows sorted by `packed_sort` where `k` is large.** Quicker than the heap, but it holds every row: the first 100,000 of a billion would spill.
- **A larger step between two picks.** Fewer picks, but the scan is told what to skip later.
