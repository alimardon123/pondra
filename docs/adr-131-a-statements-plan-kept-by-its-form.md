# ADR-131: a statement's plan is kept by its form

**Date:** 2026-12-26 · **Status:** built (the logical plan; the physical one is a later step) · **Builds on:** ADR-036, 118, 122 and 125 (the lookups that need no plan)

## Context

An application sends the same few statements over and over, with other values. Each was planned from its text every time. Of a list page's 5 ms, the text and the optimizer took 1 to 2, and of one row's 2.7 ms, 0.9. Postgres keeps such a plan.
The lookups that skip the plan altogether take one shape of statement each. This is for every other shape.

## Decision

1. **What is kept is the optimised logical plan**, with a typed placeholder where each value stands, by the statement's form: its text with the values apart, their names and types, the session's time zone, and whether its tables are read as anyone reads them. It holds no table's rows, files or grants: each table's
   place is a hollow source.
2. **A later statement is given that plan with its own values and its own tables put in**, and is planned to run as any other. Which files, row groups and rows are read, by which keys, in how many parts and in how much memory are worked out anew each time.
3. **A plan is taken only where what it was made from still stands.** Each table is told as it was then (columns, key, constraints, the plan a keyed table is read by), each function is the one the plan calls, no value is NULL, each value is whole in the type its placeholder has, and where the plan has a join its tables are
   about as big (half to twice). A plan that rests on its tables' counts (invariant 650) is taken only by a try that is run again where it fails, and says that it rests on them. Else the statement is planned as any other.
4. **A plan is kept only where it is, but for its values, the plan its own statement's values gave.** The statement is optimised both ways, and the two are compared as text. A plan that a value decided differs, and its form is planned each time.
5. **What that comparison can't tell is what another value would have decided.** So a value may change under a kept plan only where it stands beside a column, in a comparison that takes it by its type alone. Any other value is written in the plan, which is then taken for that value alone: a LIMIT's and an OFFSET's, one in the
   select list, one worked out (`$1 + 1`), a text beside bytes, a DECIMAL or a moment, which is read by what it says, and one over the groups of a subquery that reads the row outside it (`HAVING count(*) >= $1`): such a subquery becomes a join by what its condition says of no rows at all, which each value may
   tell otherwise. An application sends the same LIMIT each time, so its pages have a plan.
6. **Values written in the text count too** (psycopg2, Django's own quoting, most tools that write SQL). Where a statement has no parameters, each literal it compares with (after `=`, `<`, `LIKE`, in an `IN`'s list, a `BETWEEN`'s two, in a `lower(…)` or `upper(…)` there) is taken out of the text by its tokens and becomes a parameter. A list a driver sends as an array (`= ANY ('{1,2}'::int[])`, `<> ALL (ARRAY[…])`) is written as the `IN` it is before that, for every reader of the text (`friendly::over_a_list`). All other text is the form's: a LIMIT, `DATE '…'`, a place in GROUP BY.
7. **An `IN` list stays a list.** The optimizer turns a list of parameters into `OR`s, where a list of values stays one, so the kept plan has it a list again. A list of floats is left, since `-0.0` and `0.0` meet in an `=` and not in a list, and its form is planned each time.
8. **Not kept** are the forms where two bounds stand on one column (which of them counts is the values' to say), and those that call a function that isn't immutable, which is folded as the statement is planned.
9. **When.** At a form's second run, and after each try that kept nothing, once it has run twice as often again. A form may have eight plans (a table read from its log, its files or both; the first pages of a list); the least taken makes room for another.
10. **Bounded:** 512 forms and 32 MB a lake, on the ledger with the other caches, and given back when memory is short.

## Consequences

- Measured on 4 cores, the pages of a shop's application over 100,000 orders, two optimised builds in turns, ms (2026-12-26):

  | Page | before | now |
  |---|---|---|
  | one row through a function | 2.73 | 2.19 |
  | the next page after a key | 5.92 | 4.52 |
  | the same, with its joined names | 5.62 | 4.03 |
  | rows whose key is in a subquery | 2.83 | 2.17 |
  | a count beside each row | 3.66 | 2.82 |
  | a WITH | 3.20 | 2.17 |
  | a UNION | 2.91 | 2.14 |

  The other sixteen pages are as before (0.97 to 1.03 on repeats): they are answered by a lookup, or their form is not kept.
- Of 3,359 reads of tables in our own records, 92% would keep a plan.
- A statement with a plan of its form costs nothing to look up but a hash; one without costs a count. The first run of a form is as it was, and the second takes one more optimizer pass.
- A list of another length is another form. Not kept yet: the physical plan above its leaves (0.65 ms more), a next step.

## What was weighed

- *Keeping the physical plan first*, as DuckDB and Postgres do: more is saved, and more can be stale. Tried by hand, it froze how rows were read once files were cold.
- *Trusting the placeholders to plan as the values do*, without the comparison: a wider plan would run where a value removed a branch.
- *Fewer optimizer passes for a small statement*: only running a pass says whether it was needed.

## Checks

Invariant 633 (`docs/agents/invariants/sql-and-optimizer.md`): a kept plan answers as the values' own would. Its test, `a_statement_sent_again_takes_the_plan_kept_for_its_form`, asks some thirty forms with other values, over tables in the log, in files, in both and changed, each beside the same statement with its values written in.
