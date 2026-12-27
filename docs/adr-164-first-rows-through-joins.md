# ADR-164: first rows over joined tables are kept from the rows one of them gained

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-120 (first rows kept from the change), ADR-145 (a run that adds to the last one's rows)

## Context

`SELECT … FROM (SELECT o.id, p.category, o.price, row_number() OVER (PARTITION BY p.category ORDER BY o.price DESC) AS n FROM orders o JOIN products p ON …) WHERE n <= 3`, the three dearest orders of
each category, was run whole at every commit: 5 million orders joined and ranked, 220 ms of CPU for a commit of 1,000. ADR-120 keeps such rows from the change where one table is read row by row, and said nothing of joins.

## Decision

1. **What holds of one table holds of a join.** Rows added to `orders`, while `products` stays as it was, only add rows to the joined ones: those of the new orders. So a key's first n are the first n of its kept rows and of the joined
   rows of the change, and a run reads the rows that came, the products they name, and the view's rows of the categories they touch.
2. **Which tables' rows only add** is read from the plan (`top::grows`): a table on a side of a join that keeps every row it is given. Either side of an inner join, the left of a LEFT JOIN, the right of a RIGHT JOIN; not the padded side,
   where a match takes the place of a row of NULLs, nor either side of a FULL JOIN, nor of an as-of join, where a later quote takes an earlier one's place. The other sides may be anything, a GROUP BY too: they stay as they were.
3. **A table that the view reads twice** is none of them: a new row meets the table's others.
4. **One table at a time** (`rerun::added`). When two changed since the last run, or a row was changed or deleted, the view is worked out as before.
5. **The other tables are read exactly as of the run's commit** (`query::session_as_of`), and the view's rows are its last run's exactly (`exact_mark`): a row of a later commit met early would be met again.
6. **A view run whole may keep each key's first rows too**: its rows of a key are read and replaced by that key (`Work::by`), though no key of its own was found that its tables' changes could be cut to.

`pondra.flows` says it: *the whole query is run again after a delete or an update; while rows are only added to orders or products, and to no other table it reads, each key's first 3 rows are kept from the change*.

## Rejected

- **The joined rows kept beside the view**, as Flink and Feldera keep them: a second copy of both tables for a view of a few hundred rows.
- **Both tables' changes in one run** (the new orders with all products, then the old orders with the new products): right for inner joins, and rare: products and orders change in one commit seldom, and the run after is the short one again.

## What it gives

5 million orders, 10,000 products in 100 categories, on 4 cores; CPU of a commit of 1,000 orders beyond its own 10 ms, in ms:

| View | before | now |
|---|---|---|
| the three dearest orders of each category | 220 | 20 |

`tools/random_views.py` has two such views among its shapes, each beside its query after random writes.
