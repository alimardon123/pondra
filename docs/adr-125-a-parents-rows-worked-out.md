# ADR-125: what a statement makes of a parent's few rows

**Date:** 2026-12-24 · **Status:** built · **Builds on:** ADR-118 (rows by another column), invariant 200 (a view's plan over a flush's rows, kept)

## Context

A bill's total, `SELECT sum(amount) FROM lines WHERE bill = 7`, was planned from its text each time: 14 ms in a shop's transactions where Postgres 16 takes 0.12, though its ten rows are found in 0.3 (ADR-118). A sum, a count by status and the
dearest three lines of an order are what an application asks beside the rows themselves.

## Decision

1. **The rows are found, and the rest of the statement is run over them** (`serve::worked`). The rest is the statement without its WHERE. It is planned once, over rows of the columns it reads, and its plan is kept and run again over each statement's own
   rows, as a view's is over a flush's (`fresh::run_in`), in a cache of its own on the lake's line: 512 texts and 32 MB at most.
2. **It takes what its rows alone decide**: sums, counts, averages, least and greatest, DISTINCT, GROUP BY, HAVING, FILTER, CASE, casts, arithmetic and 24 functions named in the code. A function that isn't among them, a window, a subquery, a
   `*` beside a sum, a parameter outside the WHERE, and a session with settings or a time zone of its own are a plan's.
3. **It looks only where few rows are to be expected** (`by_column::pays`): a table of up to 1 million rows in files, of which the columns' sketches and the files' least and greatest values say that 1,000 or fewer hold the values asked for. A big table's sum is a plan's from the start, which shares it among the cores.
4. **A look passes over more.** Each batch of newer rows is asked by every column of the key, not its first alone, whether it may hold a key found; and where the WHERE names the key's own columns alone (a bill's lines by the first part of their key), what hides a row is among the rows
   found, so no other is looked through. A shop's deliveries, which read the oldest bill of each district while bills come in, were looking through every line written since the last file.
5. **A transaction's lookup by key takes the values sent with it as they are**, as one outside a transaction does: it was read from a text with the values written in.
6. **The rows may be of several tables joined by key** (`serve::joined`): an order's total by its products' prices, or how many products of the last twenty orders are low in stock. The ON of an inner join is asked as the WHERE is, so the tables are read in the order in which each one's key is known,
   a table whose key the WHERE begins to name first. A joined table's key may be told by a value as well as by a column (`s.shop = 1 AND s.item = l.item`), and its rows checked by values. What else is asked of the rows joined (`l.sent > s.since`, an OR) stays the WHERE of the rest, which runs over
   the joined rows as one table's; the columns two tables both have are called after theirs there.
7. **Between two values, few rows are expected by the share of a file's range that they take** (`by_column::between`), a column's two ends together.
8. **What goes wrong is the plan's to say.** An error in the rest gives up the answer, and the whole statement is planned, so a refusal reads as it always did.

## Consequences

- Measured on 4 cores (prepared statements at the Postgres port, a table of 300,000 rows in one file, two optimised builds in turns, 2026-12-25):

  | Statement | before | now |
  |---|---|---|
  | a parent's `sum(amount)`, 10 rows | 2.8 ms | 0.47 ms |
  | `GROUP BY` of a parent's rows, the three greatest sums | 4.1 ms | 0.67 ms |
  | an expression over a parent's rows, sorted | 2.8 ms | 0.51 ms |
  | an `UPDATE` of a parent's 10 rows | 4.3 ms | 2.0 ms |
  | an order's total by its products' prices (a join by key) | 7.9 ms | 0.68 ms |
  | the low-stock count of the last 20 orders | 7.2 ms | 1.1 ms |
  | lines with their stock, more asked of the joined row | 4.9 ms | 0.55 ms |
  | a lookup by key; a parent's rows; a row with its parent's columns | 0.102; 0.471; 0.473 ms | 0.105; 0.480; 0.494 ms (the second program measured is 3 to 5% slower, either way round) |
  | a sum over 300 or 30,000 rows, or over all, asked again (CPU) | 0.259; 0.233; 0.219 ms | 0.268; 0.229; 0.226 ms |

  A shop's mixed transactions (orders, payments, deliveries, stock counts; one client) go from 25 to 35 a second, and a delivery from 169 to 79 ms.
- That a look doesn't pay is weighed once and kept for the statement's form (`by_column::pays`): weighing it each time made a sum over many rows, answered from memory, 5 to 8% slower.
- Tests: `a_point_by_another_column_answers_what_the_plan_answers` (each against the planned one's, columns and types too, through the log, one file, several and files alone), `tests/forms/worked_out.slt` (Postgres 16's answers), and 150
  seconds a seed of random reads and changes, half of the reads worked out, a third of them in transactions, beside Postgres 16.
