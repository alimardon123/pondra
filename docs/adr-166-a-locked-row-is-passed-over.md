# ADR-166: a locked row is passed over, and a join and a part of a statement lock their rows

**Date:** 2026-12-26 · **Status:** accepted, built · **Goes on from:** ADR-067 (row locks), whose "Not now" had it

A job queue on Postgres is a table and two forms of SQL. Oban, River, Graphile Worker, pg-boss, Solid Queue, Delayed Job, and
Django's, Rails' and Laravel's own workers take their next jobs with one of them:

```sql
SELECT * FROM jobs WHERE state = 'new' ORDER BY id LIMIT 5 FOR UPDATE SKIP LOCKED;

WITH next AS (SELECT id FROM jobs WHERE state = 'new' ORDER BY id LIMIT 5 FOR UPDATE SKIP LOCKED)
UPDATE jobs SET state = 'running' FROM next WHERE jobs.id = next.id RETURNING jobs.*;
```

Pondra refused both: `SKIP LOCKED` by name, and any lock clause in a part of a statement. And in a transaction it refused a lock over a
join, which Django's `select_for_update()` with `select_related()`, SQLAlchemy's `with_for_update(of=…)` and Rails' `joins(…).lock` send.

## Passing over what others hold

- **The leader chooses, in one look.** A locking read works its rows out with their keys, as before, but as many as it wants and
  32 more. The leader takes the first of those keys that no one else holds, as many as were wanted (`locks::take_free`,
  `Table::first_free`), and says which. Workers that ask at the same time each get rows of their own; none waits, and none is
  asked to try again. A follower asks its leader once a read, as for any lock.
- **Then the rows are looked at as they are.** A row that a commit changed between the read and its lock is read again as of the
  commit the lock was granted at. It is in the answer only if the read finds it still, which is how a job another worker took and
  finished in that moment is left out. REPEATABLE READ refuses it (40001), as Postgres does.
- **Further, only where it must.** When fewer than it wanted were free, the leader also says how many of the table's rows others
  hold, and the read goes that much further, until it has its rows or has seen every one (`locks::passes_over`).
- **What holds no lock isn't passed over.** Some changes take none (ADR-067 §3 and §6): in a transaction, one of a table with a UNIQUE
  beside its key and one under REPEATABLE READ; outside one, one of a table without a key. A row such a change is at work on is handed out as
  it was before it, and whichever of the two commits last is refused (40001). Workers that take their jobs with the forms above hold
  their locks whatever the table is, so they never meet this; an UPDATE that marks a job without having locked it does.
- A join that shows a row of the table twice may lock a few rows more than the page shows: it asks for as many keys as it wants rows.
- An OFFSET's rows are locked and left out, as in Postgres. A LIMIT is a number (`5`, `5::integer`).
- SKIP LOCKED over the rows of two tables of a join is refused, and says to name one with `OF`; so is one over a GROUP BY. Outside a
  transaction too: answered as a plain read, as FOR UPDATE is there, it would hold rows others are at work on.

## A join's rows

A locking read runs with its table's key after its columns. Over a join it runs with the keys of each table it locks (`txn::Locking`):
every one, or those its `OF`s name (`FOR UPDATE OF a, b`, `FOR UPDATE OF a FOR SHARE OF b`). All of them are asked for in one request, and
where one of those rows changed since the read, the join is read again as of the commit the locks were granted at (`locks::passes_of`,
which `passes` is for one table).

- What has no rows of its own is passed over, as in Postgres: a function's rows, VALUES', a WITH query's. A subquery in FROM is refused
  (0A000) unless `OF` names the tables beside it; Postgres locks the rows inside it.
- A table without a key is told by `_row_id`. A `*` beside that name would show every table's system columns, so it is written as the
  columns it stands for (`stars_in_full`). Before this `SELECT * FROM t FOR UPDATE` over such a table answered four columns more. A `*`
  whose columns nothing here can say (beside USING, or a function's rows) and a NATURAL JOIN are refused by name over such a table.
- The side of an outer join that may be missing is locked where it is there. Postgres refuses to lock it at all; MySQL and Oracle do this.

## A part of a statement that locks its rows

`with_writes` already runs a WITH that writes a step at a time, in one transaction. A part that locks rows is a step too: a CTE, or a
query in a subquery, taken out of it under a name of its own (`UPDATE … WHERE id IN (SELECT id … FOR UPDATE)`). Its rows are locked,
read as they are then, and bound by its name for the parts after it. The statement keeps its locks to its transaction's end, and is
a transaction of its own outside one. A CTE that nothing reads doesn't run, and a CTE's own rows are none's to lock, both as in
Postgres. A part runs to its end, so it locks rows that Postgres may never come to: under a LIMIT outside it, in an EXISTS, in a CASE's
branch that isn't taken.

**The keys it took are written into the UPDATE or DELETE after it** (`with_writes::as_values`): `UPDATE jobs … FROM next WHERE jobs.id =
next.id` runs as `UPDATE jobs … WHERE jobs.id IN (7, 9)`, and `WHERE id = (SELECT …)` as `WHERE id = 7`. A change of a few keys needs no plan
(ADR-036), where a join with the step's rows took ten times as long to plan as to run. It is done only where the statement asks one
column of up to 100 rows, a whole number, a text or a UUID, and names nothing else of theirs; any other runs as it is written.

A lock clause may stand before the LIMIT (`FOR UPDATE SKIP LOCKED LIMIT 1`), as Postgres reads it and much copied SQL has it
(`friendly::lock_words`).

## What it costs

Jobs taken a second, each once, from a table of 50,000 waiting ones (4 cores, `pgbench -M extended`, five seconds each):

| | 1 worker | 8 workers |
|---|---|---|
| Pondra, `WITH next AS (… LIMIT 1 FOR UPDATE SKIP LOCKED) UPDATE …` | 75 | 149 |
| Pondra, that SELECT and an UPDATE by the key, in a transaction | 72 | 158 |
| Postgres 16 with an index on the queue, the WITH | 4,035 | 19,198 |
| Postgres 16 with an index on the queue, the transaction | 3,143 | 9,858 |

Before the keys were written into the UPDATE, the WITH took 48 and 109. Most of what is left, 8 of a job's 11 ms, is finding the next row: a
plan made each time, over a table with no index and 50,000 rows to sort. That is enough for a queue of background jobs, and not for one of
thousands a second.

Nothing for a statement that locks nothing. A statement that says `FOR UPDATE` or `FOR SHARE` in a part of it is parsed once more; the
words in a bulk INSERT's data are none (`txn::in_strings`).

## Not now

- The rows inside a subquery in FROM, and inside a view, under a lock clause outside it.
- A subquery that locks rows and reads the outer statement's columns: it runs before that statement, so the column is unknown
  (42703), and the message says so.
- One in a `WITH RECURSIVE`, a view, a cursor or a COPY, and one that reads the WITH of a subquery around it: refused by name (0A000).
- `FOR SHARE` as a shared lock: it takes the lock `FOR UPDATE` does, as before.
