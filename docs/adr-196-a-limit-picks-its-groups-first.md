# ADR-196: a LIMIT picks its groups first

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-149 (rows told apart by any key)

## Context

`SELECT user_id, phrase, count(*) FROM hits GROUP BY user_id, phrase LIMIT 10` has no ORDER BY, so any ten groups answer it. It is what
someone types to see what a grouping looks like, and what a tool sends that puts a LIMIT behind every query. DataFusion made all the
groups, 1.2 million of them out of 4 million rows, and gave the first ten: 108 ms.

A grouping can't stop early: a group's last row may be the table's last. But it needn't hold any group but the ten.

## Decision

Where a LIMIT (with its OFFSET, 1,024 groups at most) stands right above a GROUP BY, `any_groups::AnyGroups` puts a step below the grouping's
first one, `AnyGroupsExec`:

1. **The groups are picked from the first batch any partition reads**, and are the same for every partition: the `n` whose last row there is the
   longest ago. A group with many rows still to come was mostly just met (the empty phrase; a tenant that has just come), and its rows are what
   the grouping would have to read.
2. **Every row of a picked group goes up, and no other row.** So each aggregate is whole, whatever it is, and the grouping holds `n` groups. A
   row is told to be none of them by a glance at one column mostly (`RowKeys`, ADR-149), and a key is compared, not only its hash.
3. **Where the groups are few, all rows go up as before.** The first batch tells: its second half brings hardly a group that its first hadn't
   (where they are very few, its first 1,024 rows say so), it has fewer than `n` groups, or theirs are more than an eighth of its rows. That look
   at one batch is all it costs then.

It is left alone where the planner expects fewer than 131,072 rows or eight groups for each one picked; for a key that isn't told apart by its
bytes (a float's -0.0, jsonb) or that is another when asked again (`random()`); with a HAVING, a ROLLUP, or rows that come in the groups' order, which stop by themselves.

One node's plan alone. Over a spread query's slices each node would pick its own groups, and the counts would be of some rows: the rule leaves
those plans, and `spmd::spread` refuses the step by name.

## What it gives

| 4 million rows, 4 cores, ms | before | now |
|---|---:|---:|
| ClickBench q17: `user_id, phrase` of 1.2 million, `LIMIT 10` | 108 | 15 |
| one key of a million values, `sum(v)`, `LIMIT 10` | 81 | 11 |
| two keys, `LIMIT 1000` | 154 | 10 |
| 20 groups, `LIMIT 10` (few: grouped as before) | 17 | 17 |
| 100 groups, `LIMIT 10` (the same) | 14 | 14 |

The 43 queries of ClickBench otherwise, the 99 of TPC-DS and TPC-H's 22 take what they took.

## What it costs

Every row is asked whether it is of a picked group. Where the groups left behind come back and are most of the rows after all, each row is looked
up and then grouped: 42 ms where all but the first 8,192 of 4 million rows are of the one group picked, 18 without the step.
