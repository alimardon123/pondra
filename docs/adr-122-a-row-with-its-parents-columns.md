# ADR-122: a row with its parents' columns

**Date:** 2026-12-24 · **Status:** built · **Builds on:** ADR-036 (a key lookup with no planning), ADR-118 (rows by another column)

## Context

After a row by its key and a parent's rows, the third thing an application asks a table is a row beside its parents': an order with its customer's name, `SELECT o.*, c.name FROM orders o JOIN customers c ON c.id = o.customer WHERE o.id = 77`.
An object mapper writes one for each page it draws. It was planned as any join is: 4.4 ms, nearly all of it planning, where Postgres takes 0.09 and our own two lookups 0.1 each.

## Decision

1. **It is made of lookups that exist** (`serve::joined`). The first table's rows are found as a point's are, by key or by another column (ADR-118), and then each other table's row by its key, one batched lookup a table for all the rows
   (`found_many`). A row a LEFT JOIN finds nothing for has NULLs, one an INNER JOIN finds nothing for goes.
2. **What it takes** is what these answer exactly: `JOIN`, `INNER JOIN` and `LEFT JOIN`, one after another, each `ON` naming every column of the joined table's key once, equal to a column of a table before it, both whole numbers or
   both texts; a condition, an order and a page of the first table; columns and stars of any of them. The page is cut before the joins where no row can go, after them where one can.
3. **All its tables are as of one commit** (invariant 584). They are looked up one after another, each as it is by then, so the answer counts only where the catalog says none of them changed since before the first (`Catalog::still`).
   Where one did, it looks once more, and then plans.
4. **One kept plan for both kinds** (`serve::Plan`): a statement's lookups are kept by its form (its text without its values), so the next order's costs no parse, and the Postgres door describes it from there.

## What is a plan's

A condition or an order of a joined table, any other `ON`, `USING`, RIGHT, FULL and CROSS joins, a sum or a count, an expression, a repeated table name, more than 1,000 rows to look up, and all that ADR-118 leaves to it: a row filter,
a transaction that wrote one of the tables or repeats its snapshot.

## What was weighed

- *A cheaper plan*: the planner's many small steps are the cost, and each statement kind that skips them is one the plan needn't be fast for. A plan kept by its form for every statement is roadmap item F.
- *Reading every table at one version*: a lookup reads the newest files and log. Asking afterwards whether anything moved costs a comparison of two numbers a table, and is nearly always no.
- *The parent's children* (`JOIN` by a column that isn't the key: a customer with the orders): the same shape by `serve::by_column`, later, if it is asked for as often.

## Consequences

- One client on a 4-core machine, pgbench, 50,000 orders and 5,000 customers in files, ms a statement (two programs up at once, asked in turns; the second
  measures up to 5% slower for the same work):

  | Statement, prepared | Before | After |
  |---|---|---|
  | `o JOIN cu … WHERE o.id = :k` | 4.42 | 0.47 |
  | `SELECT o.*, cu.name … LEFT JOIN … WHERE o.id = :k` | 4.60 | 0.61 |
  | the customer and its region, two joins | 5.44 | 0.53 |
  | a customer's last ten orders with its name | 5.39 | 0.56 |
  | twenty orders by key, each with its customer | 5.14 | 0.64 |
  | a condition on the customer (planned) | 4.65 | 4.47 |
  | a sum by the customer's region (planned) | 5.58 | 5.60 |
  | a third of the orders, sorted, five of them (given up, then planned) | 4.98 | 5.09 |
  | one customer by key | 0.10 | 0.10 |

- What is left over a key lookup's 0.1 ms is the statement's way through the front, which a key lookup skips (phase 0): it can move there later.

- Tests: `a_join_by_key_answers_what_the_plan_answers`, `a_join_by_key_takes_what_it_can_answer`, `a_join_by_key_reads_its_tables_as_of_one_commit`, `tests/forms/join_by_key.slt` (Postgres 16's answers).
