# ADR-130: a semi join is handed each key once

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** the spread queries' sets grouped before they are sent (12-06, TPC-DS q14)

## Context

`WHERE x IN (SELECT x FROM big)`, EXISTS, NOT IN, NOT EXISTS, INTERSECT, EXCEPT and "rows above their group's average" ask whether a key is there.
DataFusion's hash join answers by meeting each row with every row of its key, and drops the repeats after. With keys of few values that is a
product: a million rows asked of a million others that hold a hundred values are ten billion meetings. Beside DuckDB 2.0.1, 300,000 rows on four cores:
`IN` 1.4 s where it takes 0.02, by a text of 17 values 24.5 s where it takes 0.05. At a million rows, those above their group's average took 17.8 s, and
0.02 there.

A sweep of 51 everyday query shapes over a table of a million rows found it. No benchmark had: their semi joins ask by keys with few repeats. A spread
query had half of the answer already: it grouped such a side by its keys before it was sent to the other nodes, where the tables told of eight rows or more a key.

## Decision

1. **The side that only says which keys are there hands on a row of each** (`keys_once::KeysOnce`): the right of a LEFT SEMI, ANTI or MARK join, the left of a RIGHT one.
   A set of the keys met so far drops the rows whose key was handed on. What the join's own filter reads of that side counts as key too.
2. **It is a filter, not a GROUP BY.** Rows go on as they come, so nothing waits, and the join doesn't mind a key that comes twice. So the set may be let go of at any time: past a
   million keys or 256 MB of them, where the query's memory has no room for it, or once 32,768 rows show that few keys repeat (under eight rows a key), whatever the catalog told. A wrong
   guess costs that look, never an answer.
3. **What the tables know decides first.** Where the catalog's counts of values tell of fewer than eight rows a key, or fewer than four rows asked a key, the join is left as it was: a few rows
   asked of many meet few repeats. A GROUP BY's groups are left too.
4. **It comes before the joins' sides are picked, and says how few rows it hands on.** So the few keys become the join's table, and the big side stays where it lies, with no exchange. A
   filter the join makes of its other side's keys goes on down through it.
5. **Again above the exchange**, over the few rows left: each partition hands on its own row of a key.
6. **The spread queries' version goes** (`SetsGrouped`, its `set_grouped` and `grouped_set`): the same rule runs in their plans, before their exchange, whatever the
   other side's rows, for fewer rows to send are always better. A spread query's sides are picked as they were.

## Rejected

- **A GROUP BY below the join.** It holds every key before the first goes on, spills where keys are many, and is slower than the join where few repeat, so it needs a sure guess. Ours
  needs none.
- **One set shared by all partitions.** It would save the second one, and be wrong for a plan that runs twice (a held copy, a recursive query's rounds): the second run would find every key handed on.
- **Teaching the join to stop at a key's first match.** That is DataFusion's `HashJoinExec`; ours to propose there one day, not to copy.

## What it gives

One node on 4 cores, 3 million rows held in memory, keys of 100 values, a text of 17, milliseconds:

| | before (300,000 rows) | now (3 million rows) | DuckDB 2.0.1 (3 million rows) |
|---|---|---|---|
| `g IN (SELECT g …)` | 1,387 | 30 | 44 |
| by a text | 24,500 | 49 | 84 |
| by two columns | 327 | 44 | 96 |
| EXISTS | 1,410 | 19 | 40 |
| NOT EXISTS | 1,604 | 17 | 35 |
| NOT IN | 2,124 | 142 | 33 |
| INTERSECT | | 20 | 41 |
| above the group's average | 1,506 (17,800 at a million rows) | 44 | 44 |
| `g IN (…)` as a column | 1,743 | 24 | 32 |

TPC-H at scale 1: 1.01 of the time before in memory, 0.995 from files; TPC-DS's 99 queries 0.997, and the two whose plans change (q14 and q23) 0.98. No query slower, the same
answers. Planning takes as long as it did.

## Left

- `EXISTS (… b.g = a.g AND b.id <> a.id)` still meets every pair: `id` counts as key, and no two are alike. Two values a key would answer `<>`, and the greatest alone `<`.
- NOT IN with a subquery that may hold a NULL keeps its sides: DataFusion's null-aware join can't turn them.
