# ADR-157: a query is planned in fewer rounds, and what was worked out is not worked out again

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-099 (DataFusion with changes of our own)

## Context

At a scale of 1 GB, held in memory, planning is about 40% of what TPC-DS takes: 16 ms a query, up to 108. The time is spread over
some hundred rules, no one of them over a tenth. Three things in it were work done again:

- **Rounds.** DataFusion runs all its logical rules, one after another, until a round changes nothing, three rounds at most. 87 of
  the 99 queries took all three, and 43 of those only because the rule that gives a sort its LIMIT took the LIMIT itself away one
  round later. In the second round most rules look through a plan that they left as it is.
- **Statistics.** The rules that pick a join's sides and place the exchanges ask, at each step of the plan, how many rows its inputs
  give, and each asking went down to the scans. A plan twice as deep took four times as long.
- **What a projection's columns equal, and the order they are in**, was worked out through six maps for plain columns that equal
  nothing and are in no order: most projections.

## Decision

`datafusion-optimizer` and `datafusion-physical-expr` become the tenth and eleventh crates taken with changes of our own.

1. **A rule that changed nothing is passed over until another changes the plan** (`Optimizer::optimize`). The last round is then the
   few rules that ran before the last change, and there is none when nothing changed. Whoever watches the rules (`EXPLAIN VERBOSE`)
   still hears of each.
2. **A LIMIT over a sort goes in the round that gives the sort its number of rows** (`push_down_limit.rs`), when it has no OFFSET.
3. **A step's statistics are kept while one rule runs** (`statistics::kept`), each with its step, so that a new step is never taken
   for one that is gone. `optimize::KeptCounts` runs the three rules that ask most in it. After the rule nothing is kept.
4. **A projection of plain columns that equal nothing and are in no order** asks nothing of them.

The first rests on each rule saying rightly whether it changed the plan. Four of DataFusion's didn't: two filters or two limits made
one, a limit written anew, `NOT IN` of a few values spelled out, and an equality's sides swapped. They do now, and a debug build stops
at a rule that doesn't, so every unit test that plans a query checks all of them, ours too (invariant 628).

## What it gives

Four cores, SF1 held in memory, each program in turns with the one before it:

| | ratio |
|---|---:|
| Planning and starting TPC-DS's 99 queries, over tables of one row, 9 rounds | 0.92 (q64 117 to 93 ms) |
| TPC-DS, 9 rounds | 0.962 (q61 0.86, q88 and q25 0.88) |
| TPC-H, 21 rounds | 0.984 |

45 of the 99 queries take three rounds, not 87. The plans of all 120 queries are the same, letter for letter.

What is left is spread thin: over the 99 queries the whole of the logical rules take 24% of the time, the physical ones about 20%, the
SQL's text to a plan 13%, and no one rule over 5%.
