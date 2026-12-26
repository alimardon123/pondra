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
5. **What a step gives is not worked out again where nothing changed.** Seven places did so, two of them once for every pair of
   expressions in a SELECT, so that a wide one took the most:
   - each expression of a SELECT was looked up among those the step below works out, in a map made anew for each: it is made once;
   - a SELECT without `unnest()` was searched for one by writing every expression's name and comparing it with those before it: whether
     there is one is asked first;
   - an aggregate's schema, for which every aggregate's name is written and its types are matched with all its signatures, was made again
     by the rules that take out unused columns and a group written twice: over inputs that give what they gave, it stays (a debug build
     checks that it is the one made again. Not so after a cross join is taken out: some rules leave a step's schema behind its
     input's, and that is where it is made right: a history's `__delete` stayed NOT NULL with NULLs in it);
   - type coercion and simplification made a schema for each scan, which has no expressions before filters come down to it, and the pass
     that rewrites functions walked every plan with no rewrite to make;
   - a schema merged into an empty one hashed each of its fields: it is copied; and names are checked for doubles by hash, not by sorting.

The first rests on each rule saying rightly whether it changed the plan. Five of DataFusion's didn't: two filters or two limits made
one, a limit written anew, `NOT IN` of a few values spelled out, an equality's sides swapped, and a filter that stays where it is with
its cheap conditions moved first. They do now, and a debug build stops
at a rule that doesn't, so every unit test that plans a query checks all of them, ours too (invariant 628).

Two more changes to those crates, found in what the plans run:

- **A GROUP BY key that a WHERE fixes to one value is no order to group by** (`InputOrderMode`). No group ends early by it, and groups
  of ordered input are found a row at a time.
- **A column of counts says how big it is without asking each count** (`heap_size.rs`). `count(*)` was asked at every batch, so a GROUP BY
  of 1.5 million groups spent a sixth of its time adding up zeros.

## What it gives

Four cores, SF1 held in memory, each program in turns with the one before it:

| | ratio |
|---|---:|
| Planning and starting TPC-DS's 99 queries, over tables of one row, 7 rounds | 0.87 (q64 110 to 82 ms, q66 73 to 52) |
| TPC-DS, 9 rounds | 0.923 (q66 0.75, q79 0.79, q80 0.80, q77 0.82) |
| TPC-H, 21 and 15 rounds, points 1 to 4 and then 5 | 0.984 and 0.996 |

45 of the 99 queries take three rounds, not 87. The plans of all 120 queries are the same, letter for letter.

What is left is spread thin: before point 5 the whole of the logical rules took 24% of the time over the 99 queries, the physical ones
about 20%, the SQL's text to a plan 13%, and no one rule over 5%.
