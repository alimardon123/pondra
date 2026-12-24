# ADR-121: distinct counts of one column under several filters share a set

**Date:** 2026-12-24 · **Status:** accepted, built · **Builds on:** ADR-101 (what a view's run keeps in memory)

## Context

`SELECT day, count(DISTINCT bidder), count(DISTINCT bidder) FILTER (WHERE price < 10000), … GROUP BY day` asks one thing under several
conditions, as dashboards do and as Nexmark's Q15 and Q16 do with four counts of bidders and four of auctions each. DataFusion keeps a hash set of
(group, value) for each count: a value three conditions keep is held four times, found four times, and sent four times from a partial
aggregate to the final one. In Nexmark at 100 million events on four cores, Q16's runs held up to 3.35 GB and Q15's 0.93 GB, and the two ended last.

## Decision

`one_set.rs` has an optimizer rule and the aggregate it writes. Two or more `count(DISTINCT x)` of one column in one GROUP BY, each under a FILTER or none, become
`count_distinct_by(x, f1, …, fn)`: one set of (group, value) with a bit a filter, 16 bytes a slot, answering a struct of the counts, which
a projection above gives back under their old names. A count is the number of the group's values that have its bit.

What stays as it was, and why:

- **No GROUP BY:** a set for each count takes 5 to 9 bytes a slot there, so two counts, one of them selective, are smaller apart.
- **An `x` that isn't a plain column:** without the rule it is worked out only where the FILTER keeps the row, so `count(DISTINCT 100 / x) FILTER (WHERE x > 0)`
  must not become an argument of every row. (Where several counts have one such `x`, an earlier rule has made it a column, worked out where one of their
  FILTERs holds, and they share.) For the same reason a FILTER that can fail stays a FILTER (`undecided::may_fail`).
- **Text, floats, decimals, 8 and 16-bit integers:** the set holds 64-bit values.

Two things that are easy to get wrong:

- **Each table hashes with a seed of its own.** A final aggregate adds a partial one's values in the order of that table's slots, which is the order of their hashes: with one seed
  for both they crowd the first slots of the smaller, growing table, and a merge takes 890 steps a value at 16,000 values, more with more.
- **The aggregate tells its whole text.** `reuse.rs` runs two subplans of one text once, and DataFusion's short text of an expression leaves out casts' types and
  brackets, so two branches of a UNION ALL under different filters would have been one.

## Measured

MEASURED

## Considered

- **A set of rows of a Roaring bitmap a group and filter.** Smaller for dense ids, larger for sparse ones, and a new dependency.
- **Keeping the pairs of (group, value) as a hidden view** and counting from its changes, so that a run costs what came and not the whole. It is the larger gain for a
  view that runs often, and may come on top: a run that starts over, a query, and the first run of a view all need this one.
