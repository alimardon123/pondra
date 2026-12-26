# ADR-132: a frame's rows come back in the frame's order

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
   shuffle being found and undone (`slices::keep_order`). It is asked of the optimized plan, and only where the request carries tables: no other query
   pays for it.
3. **Its steps run over slices of the table, about 16 a core, whose rows are handed on in their order** (`SlicesExec`). The next free core takes the next
   slice, so none waits where the work lies in one part of the table. As many run at once as the query has cores; the rows of up to four slices a core
   may wait behind one that takes longer, counted as the query's memory. A small table is one slice, and stays in one partition.

4. **A step over a LIMIT or an OFFSET runs on the rows kept alone.** A cast above `WHERE a > 1 LIMIT 5` could fail on a row that isn't one of the five,
   and a call to a model is paid by the row. So above such a cut only a projection that can't fail runs in the slices; any other runs after it, on
   one core. An OFFSET or a LIMIT straight over the table (a header row skipped) is cut from the table itself, so nothing waits for it.

## Rejected

- **The table registered as one partition a core.** Writes, windows and `array_agg` over a frame go in its order today because it is one partition,
  and would have lost it. Four parts also leave three cores idle where one part has the work.
- **A hidden row number, and a sort or an ordered merge by it.** It costs every query, to put back what need not be lost.

## Measured

A table of 1.5 million rows (a number, a double, a text) asked in Python in process, on four cores, medians of 16, milliseconds:

| | dealt out, in any order | in order |
|---|---|---|
| `SELECT x, y * 2`, one batch | 14.2 | 13.0 |
| `SELECT x, y WHERE y > 0.5`, one batch | 11.8 | 10.8 |
| a regular expression, one batch | 140 to 161 | 120 |
| the same, 20 batches | 120 to 131 | 119 to 126 |
| the same over the last tenth of the rows, 20 batches | 44 | 21 |
| the same in every fifth slice, one batch | 51 | 44 |

With eight slices running at once on the four cores the regular expression took 134 to 140 ms, and where every fifth slice had the work 65 ms, as finished
slices held the places of those not begun: hence the two bounds, on what runs and on what waits.

## Not covered

Joins, UNION, GROUP BY, windows over a table of several batches, and stored tables: any order, as before; say ORDER BY. A read with a lock clause
(`FOR UPDATE`) is planned elsewhere.
