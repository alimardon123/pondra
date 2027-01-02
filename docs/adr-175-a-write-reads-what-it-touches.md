# ADR-175: a view's change reads its tables where the change touches them

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-120 and ADR-164 (first rows kept from the change), invariant 540 (a join's keys looked up in the scan)

## Context

Every kind of view was measured beside 5 million rows, a commit of 1,000 at a time. Two cost what their whole query does:

- `SELECT c.cust, count(o.id) FROM c LEFT JOIN o ON o.cust = c.cust GROUP BY 1`, 190 ms of CPU a commit. The write's own commit works such a view's groups out (`rerun::after_writes`): it made the view's whole join and
  kept the touched groups' rows above it.
- `SELECT DISTINCT ON (cust) cust, id, price, ts FROM o ORDER BY cust, ts DESC`, each customer's newest row as Postgres's users write it, 170 ms: the whole query again at every commit. The same rows asked for as
  `row_number() OVER (PARTITION BY cust ORDER BY ts DESC) = 1` were kept from the change.

## Decision

1. **The write's commit cuts each table at the touched groups before it joins them**, as a view's own run does (`restrict` with the shape's `cuts`): a table on a side that a join pads with NULLs is not cut, the join's own keys
   do that in its scan. Only where the touched groups are at most a quarter of the view's: past that the whole join costs less than looking each row up.
2. **A join is looked up in the scan** (invariant 540) also where NULLs meet (`IS NOT DISTINCT FROM`, how a run reads its keys), where it is on several columns, and where its build side is itself a semi join, whose rows nobody
   can count before it runs. The lookup is let go of as before where it keeps more than half.
3. **A view's DISTINCT ON is said as the window it means** as the view is made (`top::placed`): `… QUALIFY row_number() OVER (PARTITION BY k ORDER BY o) = 1`. So everything a window view has, it has: kept from the rows that came, by
   key after a delete or an update, through joins, at the end of a CTE. The view shows its query as it was written.
4. **The planner says whether both are the same** (`top::same_first`): the two plans have one input, the same columns, keys and order, or the view stays a DISTINCT ON. A position, a new name or a column of a USING are the planner's to read, not a second
   reader's.

A DISTINCT ON under a LIMIT, a GROUP BY or a join stays as it is: a view over a view of it is kept from the change at each step.

## Rejected

- **A rule for DISTINCT ON in the view's runs** (`rerun.rs`, `top.rs`, `rules_of_change.rs` each knowing one more node): the same rule twice.
- **The same rewrite for every query**: `ReplaceDistinctWithAggregate` plans it well already, and a query is worked out once.

## What it gives

3 million rows, 100,000 customers, 4 cores; CPU of a commit of 1,000 rows beyond its own 10 ms, in ms:

| View | before | now |
|---|---|---|
| a count over a LEFT JOIN, each customer | 100 | 50 |
| each customer's newest row (`DISTINCT ON`) | 170 | 30 |

Queries, this build beside the one without it, in both orders at scale 1: TPC-H 1.00 of the time, TPC-DS 0.98 to 0.99 of the time and the CPU; q58, q85, q50 and q93,
which join on several columns, a third less or more. None slower.
