# ADR-216: a write beside a view over a join finds the joined rows by their keys

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-210 (views over joined keyed tables), invariant 200 (a view's plan kept from one write to the next)

## Context

A view over joined tables is worked out in each write's own commit. The view's query runs over the write's rows and the tables they are joined to:

    CREATE MATERIALIZED VIEW paid AS SELECT p.id, o.region, p.paid FROM payments p JOIN orders o ON p.order_id = o.id;
    INSERT INTO payments VALUES (7, 1, 250);   -- one row, and the one row of orders it meets

`orders` was read there as any statement reads it: its entry, files and log put in a plan, the plan improved and made physical, each time anew, since its
files and log are part of it. That took 2.5 ms and running it a third as long, all of it under the lake's lock for changes. A view of one table alone has kept
its plan since invariant 200, and pays 0.1 ms.

A `SELECT … WHERE id = 1` doesn't plan either: its row is looked up by the key.

## Decision

1. **The joined tables' rows are found before the query runs.** Where every joined table is met by its whole primary key, the keys are read out of the write's rows, and
   the rows that have them looked up as a point read's are (`serve::found_many`). A table met through another (`payments` to `orders` to
   `regions`) is found from the rows of the one before it.
2. **The query runs over those rows alone,** each table a leaf that holds what was found, through one plan kept from write to write. It is kept as invariant 200 keeps one: its
   leaves say nothing of how many rows they hold, and each run resets every operator's state.
3. **A row left out meets nothing.** The equalities used are ones that every row of the answer holds (an inner join's), or that an outer join's `ON` asks of the side it pads. A key
   with a NULL in it finds nothing, as it equals nothing. Where the write's own rows are on a padded side, a row of another table that meets none of them gives a row by itself, so
   those are read as before.
4. **Told once, from the query's own plan** (`looked_up::met`), and told again when a joined table has another shape: another column, key or type.
5. **Read as before** otherwise: a joined table with no key, one met by part of its key, by an expression or by a column of another type; a table the query reads twice; a write
   of more than 8,192 rows, beside which a plan costs little; a query that calls `now()` or `random()`, that names a joined table's system column (`o._updated_at`), or
   that asks a subquery, which reads its table whole; a key of jsonb, where `1.0` is equal to `1` and isn't its bytes.

6. **A view of the join's rows reads its own rows by their ids,** those it holds of an UPDATE's or a DELETE's rows: its files that can hold them and its log, asked in one
   plan (`query::rows_by_id`), where a statement's read of the view was a join, and the view's scan planned inside it. More than 256 ids are joined as before.

## Consequences

- One new module, `src/looked_up.rs`; `fresh::run_in` stays the one place where a view's, a streaming task's and a served query's new rows are run, so all of them have it.
- Measured on 4 cores, two tables of a million rows, a view of the payments with their orders' region, writes a second and the program's CPU for each, before and now:

  | Writes, of a row each | before | now |
  |---|---|---|
  | `INSERT`, one writer | 196, 5.5 ms | 295, 3.2 ms |
  | `INSERT`, eight | 205, 5.8 ms | 329, 3.4 ms |
  | `UPDATE` by key, one | 114, 10.5 ms | 183, 6.0 ms |
  | `UPDATE` by key, eight | 128, 9.7 ms | 214, 5.4 ms |

  Beside a `GROUP BY` view of one table, writes cost what they did.
- A kept plan holds no rows; the kept plans have their bound in the lake's ledger, as before.
- Set aside: keeping a plan over the tables themselves and putting each write's files and log in it. What the planner made of the files (their ranges, order and counts) would be the last write's.
- `docs/agents/invariants/views.md` 687; `a_joined_tables_rows_are_looked_up_by_a_kept_plan`, `views_of_joined_tables_are_their_queries`, `tools/random_views.py`.
