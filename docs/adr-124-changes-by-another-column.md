# ADR-124: changes by another column than the key, and tables named by commas

**Date:** 2026-12-24 · **Status:** built · **Builds on:** ADR-036 (a key's row changed with no planning), ADR-118 (rows by another column), ADR-122 (a row with its parents' columns)

## Context

A shop's transactions (a kind of TPC-C) were timed statement by statement beside Postgres 16. A row by its key, a bill's lines and a row with its parent were quick by then; what was left of the time was four statements an application sends as often:

- an UPDATE or a DELETE of a parent's rows, `UPDATE lines SET sent = now() WHERE bill = 7`, by a column that isn't the key or by the first part of one;
- a read of a parent's rows in a transaction that had written the table;
- the join of an older application, `FROM customers c, warehouses w WHERE w.id = 1 AND c.warehouse = w.id AND c.id = 5`;
- the row of a key of several columns, whose files were asked by the key's first column alone (its own change).

Each was planned: 10 to 18 ms where the lookup beside it took 0.4.

## Decision

1. **A change by another column finds its rows as a read does, and changes them as a change by key does.** `txn::point_change` takes the WHERE that `serve::point_asked` reads for a SELECT; where it names no whole key, `by_column::keys` looks for the
   rows' keys in the held columns as of the statement's read point, 1,000 at most, and from there it is the change of those keys (ADR-036 §6): their rows locked, read again as they are by then, held against the WHERE, and their new versions worked out.
   So as in Postgres, a row that comes to meet the WHERE while the statement waits for a lock isn't its to change.
2. **A transaction reads its own rows with the lake's** (`txn::met_here`): what the look finds as of its snapshot, less every key it changed, and its own rows that meet the WHERE. READ COMMITTED alone, in a table it hasn't altered, with 64 batches of rows of its own at most.
3. **Tables named by commas are joined by key** (`serve::joined`): an equality of two tables' columns in the WHERE is the ON of the later one, and the tables are read in the order in which each one's key is known (`reading_order`), whatever order they are written in.
   A value said of a key column, `w.id = 1` beside `c.warehouse = w.id`, is said of the column it is equal to, where a row must match and both columns have one type (`of_first`).
4. **A look that gives up rests** as a read's does (ADR-118 §4), by the form of the WHERE, so a change of many rows is planned as before and pays for a look now and then.

## What is a plan's

What ADR-118 and ADR-122 leave to one; a SET of a key column; a writer who may not read the whole table; REPEATABLE READ's reads in a table the transaction wrote.

## Consequences

- One client on a 4-core machine, pgbench's prepared mode, ms a statement (two programs up at once, asked in turns):

  | | Before | After |
  |---|---|---|
  | `UPDATE lines SET sent = 5 WHERE w = 1 AND d = 3 AND bill = 7`, ten rows by the first part of a key, 300,000 rows | 19.9 | 5.5 |
  | the same by another column, thirty rows | 19.3 | 6.2 |
  | `DELETE … WHERE item = 5000`, none found | 12.8 | 0.3 |
  | an UPDATE of 300 rows, of 900, of 6,000 (the plan's still) | 23.9, 29.1, 45.8 | 23.1, 30.8, 44.6 |
  | in a transaction: a DELETE by key, then `SELECT o FROM bills WHERE w = 1 AND d = 3 ORDER BY o LIMIT 1` | 2.4 | 1.1 |
  | `FROM customers c, warehouses w WHERE w.id = 1 AND c.warehouse = w.id AND c.id = 5` | 4.0 | 0.43 |
  | the same with JOIN, an UPDATE by key | 0.44, 2.0 | 0.45, 2.1 |

- Tests: `a_change_by_another_column_changes_what_the_planned_one_does` (each change's old and new rows against the planned one's, through the log, one file, several and files alone), `a_join_by_key_answers_what_the_plan_answers`,
  `tests/forms/change_by_column.slt`, `tests/forms/comma_joins.slt` (Postgres 16's answers), and 170 seconds a seed of random changes and reads, a third of them in transactions, beside Postgres 16.
