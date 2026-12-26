# ADR-165: a lookup written in steps is the lookup it is

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-118 (rows by another column), ADR-125 (what is worked out over them)

## Context

`SELECT v FROM kv WHERE id = 5` is answered with no plan, in 0.1 to 0.2 ms. Few programs write it so:

- a frame of ours, from Python or JavaScript, is one statement of steps: `WITH _1 AS (SELECT * FROM kv WHERE (id = 5)) SELECT "v" FROM _1`,
- a BI tool or a data grid puts what it was given into another query: `SELECT * FROM (SELECT id, v FROM kv WHERE id = 5) q LIMIT 1000`,
- a person writes a WITH for its name.

Each took a parse, a plan and a run of it, 4 to 5 ms, for the same row.

## Decision

`serve::steps` writes such a statement as the one SELECT it is, before `serve::plan_of` looks at it. So every lookup (by key, by another column, what is
worked out over the rows) answers it, in every door, format and transaction, and none of them knows of steps.

1. **A step goes away only where it is no more than columns of rows that meet a condition**: `SELECT columns FROM table WHERE …`, read once. A DISTINCT, a
   GROUP BY, an ORDER BY, a LIMIT, a window, a column worked out, a RECURSIVE or MATERIALIZED step, one with a list of its columns' names, two steps of
   one name, a step nobody reads: planned, as before. What a step is, is told by its whole text, so what a SELECT may come to have later is planned too.
2. **The names outside are the step's**: each is put back to the column it is, once. `SELECT id AS v, v AS id` in a step swaps them for what is outside.
   A name that the step doesn't give, or that stands for the whole row, is the plan's to refuse or answer.
3. **The answer's columns keep their names.** A column by its own name; one renamed in the step by an alias; anything else is headed by its text, so where
   that text would change, the statement is planned.
4. **It is looked at once a form.** A text that differs only in its values takes the lookup worked out for the first.
5. **It asks rights for the whole table.** Which of the columns that a step names need them is the plan's to say. The one SELECT
   has lost those columns, so a reader of only some of the table's columns or rows gets the plan, which refuses or answers.

## What it gives

4 cores, no server, a table of 100,000 rows with a key, in ms (medians), answers as Arrow, each text asked with another value:

| | before | after |
|---|---:|---:|
| `WITH _1 AS (SELECT * FROM k WHERE id = 5) SELECT * FROM _1` | 3.6 to 3.8 | 0.13 to 0.16 |
| the same, then a step of two columns | 3.8 to 4.2 | 0.12 |
| a step of the whole table, then the key's condition | 3.8 to 3.9 | 0.11 to 0.15 |
| `SELECT * FROM (SELECT * FROM k WHERE id = 5) q LIMIT 1000` | 4.0 | 0.12 to 0.14 |
| the row asked for with no steps, beside them | 3.5 to 3.7 | 0.11 to 0.16 |

## Rejected

- **The rewrite before every statement's plan.** The planner already merges such steps (`optimize`): for a query that scans it saves nothing.
- **Teaching each lookup to look into steps.** Three places to keep the same, for names above all.
