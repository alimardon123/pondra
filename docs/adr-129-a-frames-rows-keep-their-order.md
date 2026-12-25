# ADR-129: a frame's rows come back in the frame's order

**Date:** 2026-12-25 · **Status:** accepted, built · **Builds on:** ADR-128 (rows cross to a host as they lie)

## Context

`df["z"] = db.sql("SELECT x, y * 2 AS z FROM df").to_pandas()["z"]` is how people compute a column in SQL. It is right in DuckDB, which keeps a
table's order. Here it gave rows other rows' values, with no word: from 8,192 rows on, the engine deals a table's batches over the cores and hands up what
comes first. A table of several batches came back shuffled from a plain `SELECT *` too. SQL promises no order without ORDER BY, and a stored
table has none worth keeping. A table sent with its statement has one: its caller sees both sides.

## Decision

1. **A query that only filters and computes over one table sent with it gives its rows in the table's order.** Projections, filters, LIMIT and OFFSET, `unnest`,
   and derived tables and views of those. `LIMIT 5` gives the first five.
2. **It is planned with one partition.** The engine then adds no exchange, so the order, the LIMIT and the OFFSET are right by themselves, rather than each
   shuffle being found and undone (`slices::keep_order`). It is asked of the optimized plan and only where the request carries tables: no other query pays for it.
3. **Its steps run over slices of the table, about 16 a core, whose rows are handed on in their order** (`SlicesExec`). The next free core takes the next
   slice, so no core waits where the work lies in one part of the table; two slices a core run ahead, their rows counted as the query's
   memory. A small table is one slice, and stays in one partition.

## Rejected

- **The table registered as one partition a core.** Writes, windows and `array_agg` over a frame go in its order today because it is one partition,
  and would have lost it. Four parts also leave three cores idle where one part has the work.
- **A hidden row number, and a sort or an ordered merge by it.** It costs every query, to put back what need not be lost.

## Measured

MEASURED

## Not covered

Joins, UNION, GROUP BY, windows over a table of several batches, and stored tables: any order, as before; say ORDER BY. A LIMIT inside a derived
table ends the slices only where a filter stands over it, which then runs on one core. A read with a lock clause (`FOR UPDATE`) is planned elsewhere.
