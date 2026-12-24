# ADR-118: rows asked for by another column than the key

**Date:** 2026-12-24 · **Status:** built · **Builds on:** ADR-036 (a key lookup with no planning), ADR-091 (memory holds what is read)

## Context

An application asks two things of a table: a row by its key, and the rows of a parent: `SELECT * FROM orders WHERE customer = 77 ORDER BY id DESC LIMIT 10`, or their `count(*)`. The first is a lookup since ADR-036, at 0.1 ms.
The second was planned and run as any query: 2.4 ms over 50,000 rows, of which the scan is a tenth. Postgres answers it from an index the application made for it.

## Decision

1. **The rows are looked for in the columns the node holds already** (`serve::by_column`). No index is made, kept or written: a table's held columns are whole in memory with each batch's least and most value, so the batches that
   can't hold the value are passed over and the rest compared, 8,192 values at a time.
2. **A row found counts only when no newer part of the table holds its key.** The parts are the files by their order, then the log's tail in memory. The found rows' keys alone are looked for in the newer parts, so
   a row that moved to another customer, or was deleted, is gone from the old one's (invariant 567).
3. **The statements it takes** are one table's: stored columns or `count(*)`; `=`, `IN`, `= ANY` and `IS [NOT] NULL` joined by AND, with literals or parameters; ORDER BY of stored columns; LIMIT and OFFSET. A key lookup's own reader of
   statements does it (`serve::point_of`), so its plan is kept by the statement's form in the same place.
4. **It has a budget, and a plan has the rest.** A look compares 4 million values at most, gives 2,000 rows at most, and never waits for a file: a column not held is a plan's, which loads it as before. A statement whose look gave
   up isn't tried the next time, then the next two, four, up to 64 (`Rest`), so what a plan is right for pays nothing for the look.
5. **A remembered answer comes first.** The look stands where a statement would be planned (`statement::run_once`), after the answers a node remembers, so the same statement again costs what it did, and what the look finds is
   remembered as a plan's answer is.
6. **Many small writes leave many small batches in the log's tail**, which each look would go through one at a time: the tail is put together in one batch at every 64 of them as well (`query::TAIL_SMALL`).

## What is a plan's

A row filter or a mask, a cap on rows, a table that keeps rows for a time, merges them, is encrypted with its own key or tagged deprecated, a transaction that wrote the table or reads a snapshot of its own, a session that says where NULLs sort, a column
whose stored order isn't its values', a log longer than the node keeps whole.

## What was weighed

- *Secondary indexes*: the usual answer, and the one with a cost for each write and a thing to make, name and keep. The held columns answer up to a few million rows as fast; an index can come later behind the same place.
- *Before everything, as a key lookup is*: 0.1 ms less, but the same statement again would be looked up and not remembered. Small looks can move there later.
- *A cheaper plan for these*: what a plan costs here is its many small steps, not one of them.

## Consequences

- One client on a 4-core machine, pgbench's simple mode, a table of orders with ten to a customer, ms a statement (two programs up at once, asked in turns):

  | | Before | After |
  |---|---|---|
  | `… WHERE cu = 77 ORDER BY id DESC LIMIT 10`, 50,000 rows | 2.36 | 0.26 |
  | `count(*) … WHERE cu = 77` | 1.87 | 0.12 |
  | `… WHERE code = 'c77' ORDER BY id` (a text) | 2.04 | 0.15 |
  | the first, with 200 one-row INSERTs a second beside it | 20.5 | 0.90 |
  | the first, 1,000,000 rows | 4.05 | 1.44 |
  | the first, 4,000,000 rows | 6.48 | 4.10 |
  | the very same statement again | 0.20 | 0.21 |
  | one that finds a third of the table, a sum over it | 5.21, 2.39 | 5.17, 2.35 |
  | that sum, with the 200 INSERTs a second | 21.1 | 9.1 |

- The time grows with the table where a Postgres index's doesn't: past some millions of rows a plan's many cores do as well, and the look leaves them to it.

- Tests: `a_point_by_another_column_answers_what_the_plan_answers` (each statement's look against its plan, through writes, deletes and files), `a_point_by_another_column_takes_the_orders_and_counts_it_can_answer`,
  `a_point_by_another_column_is_the_plans_for_a_capped_filtered_or_changing_reader`, `tests/forms/by_column.slt` (Postgres 16's answers).
