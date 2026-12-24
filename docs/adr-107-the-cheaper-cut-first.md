# ADR-107: the cheaper cut goes first, and numbers are compared as they are held

**Date:** 2026-12-23 · **Status:** accepted, built · **Builds on:** ADR-091 (memory holds what is read), ADR-097 (numbers
are packed), ADR-101 (a change's keys are looked up by the block)

## Context

A scan of held columns cuts its rows twice before it hands any up: by the filter right above it, and by the keys a join above has
(`kept_keys`). The filter always went first. That is right for most queries: a year's orders are a seventh of them all, and the
join's keys are asked of those alone. It is wrong for a small change to a kept view. A change of a hundred suppliers has 60,000
line items, whose orders are one in 250 of 15 million, and the year was asked of all 15 million first.

The filter was dearer than it had to be, too. A held date is two bytes, its distance from its batch's first day. To ask whether it
is before 1995 it was made a four-byte date again, and those were compared, a row at a time: 0.7 to 0.9 ns a row and condition,
where reading the two bytes takes a tenth of that.

## Decision

1. **The filter and the lookup take turns, and the faster goes first** (`unread::First`). Each goes first for three of a scan's
   batches; then the one that took less time a row does, for the rest of that partition. What a filter costs, what a lookup does,
   and how many rows each leaves the other are known by doing them, and by nothing before.
2. **A filter that may fail on a row goes first always** (`undecided::may_fail`): a row whose division by zero fails the query
   must fail it whether or not a join has its key, and not by which was faster.
3. **A held number is compared with a constant as it is held** (`narrow::compared`). The constant's place among the batch's
   distances is worked out once, for whole numbers by a subtraction and for doubles held as counts by halving, and every
   comparison is then whether a distance lies within a range: one, two or four bytes, 16 rows a step, 0.07 to 0.2 ns a row. Nothing
   is made wide for it.
4. **It is told from the condition alone** (`in_turn::than`): a column, one of `= <> < <= > >=`, and a constant of its type. Any
   other condition, a column held as it is, and an unsigned number run as before.

## What was weighed

- *Order the two by what the planner expects of them.* It knows neither what a row costs nor, for a change, how many rows are left; and
  a wrong guess holds for the whole scan. DuckDB orders its filters by the clock too.
- *Try them again as the scan goes on.* A table's parts differ little in this, and a partition is judged by itself already.
- *Compare in the processor's widest steps, chosen as the program starts.* That needs code Rust calls unsafe for a call each way.
  Plain loops the compiler widens give most of it.

## What it gives

On four cores with 16 GB, against main with ADR-101, both programs in turns:

| | before | after |
|---|---|---|
| Q5 kept over TPC-H SF10, a change of 0.1% (60,000 line items, 15,000 orders and their share of the rest) | 0.177 s, 0.40 s of CPU | 0.172 s, 0.37 s |
| TPC-H SF1 held in memory, the 22 queries' ratios together | 1 | 0.96 with decimals, 0.95 with doubles |
| q6, a filter over one scan | 14 ms | 10 ms |
| q10, joins over filtered scans | 35 ms | 27 ms |

Feldera 0.392 on the same machine that hour: 0.304 s and 0.41 s of CPU a change, 3.8 GB of memory at most, against 0.172 s, 0.37 s
(0.40 s over six changes, one of which paid for a merge of small files) and 1.5 GB after a restart, 3.2 GB with the load.

The filters' share of a small change's CPU fell from 11% to 1%. No query is slower: q1 came out at 1.18 times in one pair of starts,
and level over eight more (54 and 53 ms).
