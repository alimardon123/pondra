# ADR-195: a column's values are numbered once

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-099 (DataFusion with our changes), ADR-192 (lists of texts)

## Context

Three places of our copy of DataFusion found a column's texts by hand, each with a table of its own:

- `GROUP BY phrase` held 32 bytes a text beside the text, and looked up one row at a time. Past a core's cache a row waits for memory four
  times, each wait told by the one before: the table's place, its entry, the text's place, the text.
- `GROUP BY user_id, phrase` numbered the texts in a table of its own (`packed.rs`).
- `count(DISTINCT phrase)` beside other aggregates held a hash table for each group: 25 KB a group before the fifth text came, and a value that
  every group has was held by every group.

## Decision

1. **`texts.rs` is the one table of a column's texts**: 8 bytes an entry (half a hash and the text's number), the texts one after another in blocks
   of 2 MB. All groupings by a text use it. A row whose text is the row before's is told by its view alone. Past 8,192 texts, 64 rows are looked
   up at once, a step at a time, so that their waits for memory overlap; fewer texts are in the cache, where the steps would only cost.
2. **A value that groups count once is numbered once** (`distinct_counts.rs`), by the table that `GROUP BY value` would use. A group then has met
   numbers, not values: a bit for each, or, where the bits would take over 1 MB and more than 16 bytes for each one set, a table of (group, number)
   pairs of 8 bytes. The bits are one look at one place of memory; the pairs hold a hundred thousand groups of a few values each.

3. **A count of few values is one grouping** (`few_values.rs`). DataFusion makes `count(DISTINCT product) … GROUP BY store`, where it is the only
   DISTINCT, a GROUP BY of (store, product) and a second one by store: two groupings, two exchanges. That shares out the work of many values. Where
   the catalog's counts say that they are few, the numbers and bits above do it in one. The rule keeps to what gained: at most 32,768 values; pairs
   of a store and a product fewer than the rows, so that a step hands on less than it reads, and more than fit in a core's cache; and one store's
   products from all cores fewer than the rows one core reads, as they meet on one core.

What a step hands on is as before (a text column; a list of values a group), so a node of the version before reads it.

## Not taken

- One grouping for every count of few values, whatever the pairs: TPC-H q16, whose join gives its rows on one core and where nearly every row
  is a pair of its own, took 1.06 of the time.
- Whole numbers counted the same way: DataFusion's own table of (group, number) stays for them. ClickBench's q09, half a million users
  in 5,000 regions, took 1.28 times as long through a table of numbers and one of who met them.
- A table of our own in place of hashbrown's: 0.77 to 1.15 of the time by the number of texts, never better at all of them.
- A table of (group, value), which this pull request had first: 6 to 17 times quicker than a table a group for 100,000 groups, but 1.55 times
  slower for ten, where each group's own table stayed in the cache.
- A GROUP BY of millions of groups cut into 4 to 16 times as many parts as there are cores, each part's table in a core's cache: 0.97 to 1.07 of the
  time for ClickBench's q18, q32 and q33. The parts' own cost, 64 small copies a batch, is what the cache saves.

## Measured

Four cores, 4 million rows of ClickBench's table, 2 million rows for the counts; medians.

| ms, 2 million rows, 4 cores | before | now | DuckDB 2.0 | memory before | now |
|---|---|---|---|---|---|
| texts of 5,003 values and dates, 10 groups | 49 | 46 | 37 | 65 MB | 54 MB |
| the same, 1,000 groups | 178 | 60 | 56 | 130 MB | 41 MB |
| the same, 100,000 groups | 3,815 | 122 | 202 | 2.3 GB | 7 MB |
| longer texts of 20,011 values and decimals, 10 groups | 123 | 56 | 101 | 95 MB | 76 MB |
| the same, 1,000 groups | 256 | 127 | 127 | 126 MB | 39 MB |
| the same, 100,000 groups | 4,356 | 141 | 277 | 2.3 GB | 1 MB |
| floats of 3,001 values and dates, 10 groups | 24 | 19 | 26 | 14 MB | 18 MB |
| the same, 1,000 groups | 91 | 30 | 40 | | |
| the same, 100,000 groups | 1,205 | 103 | 180 | | |

(Memory: the most a node took over what it held.)

One count, DISTINCT, beside a sum, in one grouping (decision 3): 5,003 texts by 10 groups 24 ms for 41, 20,011 longer ones 46 for 60, 5,003 whole
numbers 16 for 27, 97 of them by 1,000 groups 16 for 27.
