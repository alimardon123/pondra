# ADR-166: a locked row is passed over, and a part of a statement locks its rows

**Date:** 2026-12-26 · **Status:** accepted, built · **Goes on from:** ADR-067 (row locks), whose "Not now" had it

A job queue on Postgres is a table and two forms of SQL. Oban, River, Graphile Worker, pg-boss, Solid Queue, Delayed Job, and
Django's, Rails' and Laravel's own workers take their next jobs with one of them:

```sql
SELECT * FROM jobs WHERE state = 'new' ORDER BY id LIMIT 5 FOR UPDATE SKIP LOCKED;

WITH next AS (SELECT id FROM jobs WHERE state = 'new' ORDER BY id LIMIT 5 FOR UPDATE SKIP LOCKED)
UPDATE jobs SET state = 'running' FROM next WHERE jobs.id = next.id RETURNING jobs.*;
```

Pondra refused both: `SKIP LOCKED` by name, and any lock clause in a part of a statement.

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
- An OFFSET's rows are locked and left out, as in Postgres. A LIMIT is a number (`5`, `5::integer`).
- A join or a GROUP BY with SKIP LOCKED is refused, outside a transaction too: answered as a plain read, as FOR UPDATE is there,
  it would hold rows others are at work on.

## A part of a statement that locks its rows

`with_writes` already runs a WITH that writes a step at a time, in one transaction. A part that locks rows is a step too: a CTE, or a
query in a subquery, taken out of it under a name of its own (`UPDATE … WHERE id IN (SELECT id … FOR UPDATE)`). Its rows are locked,
read as they are then, and bound by its name for the parts after it. The statement keeps its locks to its transaction's end, and is
a transaction of its own outside one. A CTE that nothing reads doesn't run, and a CTE's own rows are none's to lock, both as in
Postgres.

A lock clause may stand before the LIMIT (`FOR UPDATE SKIP LOCKED LIMIT 1`), as Postgres reads it and much copied SQL has it
(`friendly::lock_words`).

## What it costs

GIVES

Nothing for a statement that locks nothing. A statement that says `FOR UPDATE` or `FOR SHARE` in a part of it is parsed once more.

## Not now

- A locking read over a join, with `OF t` or not (Django's `select_for_update(of=("self",))` over `select_related`).
- A subquery that locks rows and reads the outer statement's columns: it runs before that statement, so the column is unknown
  (42703), and the message says so.
- One in a `WITH RECURSIVE`, a view, a cursor or a COPY: refused by name (0A000).
- `FOR SHARE` as a shared lock: it takes the lock `FOR UPDATE` does, as before.
