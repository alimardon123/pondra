# ADR-222: writes that wait for the lake's lock land in one commit

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-210 (views over joined keyed tables), ADR-216 (joined rows looked up by key), invariant 692

## Context

Most writes share a flush: the rows of whoever writes meanwhile go in with it, so 32 clients that insert into a plain table on a bucket that answers in 20 ms
land 447 rows a second, where one lands 32.

Some writes look at the lake first, and nothing may change between that look and their rows: a value into an enforced `UNIQUE`, an `UPDATE` or a `DELETE` of a table that live views
are kept from, a transaction that does either. Each took the lake's whole lock, looked, and waited for a commit of its own:

    CREATE TABLE seats (id INT PRIMARY KEY, code TEXT UNIQUE);
    INSERT INTO seats VALUES (7, 'A7');   -- 29 a second from one client, 43 from thirty-two

Thirty-two clients got what one got, as each waited for the others' round trips to the bucket one after another.

## Decision

1. **The writes that come while the lock is another's make a group** (`src/together.rs`). Once the lock is theirs they look at the lake as it is then, all at once, each as if it had
   the lock by itself, and what each would commit goes to the group, which commits it all as one flush.
2. **They land as if one came after the other, in any order,** as no two of them write the same row (by its key, or its `_row_id` in a table without one), give a `UNIQUE` the same
   value, or are the same job sent twice (`Written`). One that meets another writes nothing there and runs again under the lock by itself. Each reads the lake as it was when the group began,
   which is what `READ COMMITTED` and `REPEATABLE READ` say of two statements that run side by side; `SERIALIZABLE` is refused, as before.
3. **Whole or not at all, for each.** One whose rows the log or a view's check refuses hears so, as it would by itself, and the others are packed again without it. Where the refusal names nobody's rows,
   each runs by itself. An answer that was lost is told as lost to every write of that flush.
4. **Which writes share a group:** those of the same tables where a live view follows one of them, as a view takes the change of one table by its difference and works its groups out again where two it reads
   change at once; and all the others together.
5. **By itself, as before:** a write of more than 1,000 rows; one that may take or change a row of a table that foreign keys name, as it looks for the rows that name it; one of a merge table; one that commits something else than rows under
   the lock (a table made, a rule changed); a write in a page, which has one thread. One that takes three times as long as the first of its group was to look is left behind, and runs by itself.
6. **Nothing waits for company.** A write that finds the lock free takes it and goes by itself, as it did (`LakeLock::free`).

## Consequences

- One new module and one task-local (`SEAT`), asked for in one place on each way that takes the lock: a statement (`write::at_its_leader`), a change sent by another node (`peers::change`), rows
  sent by a door (`constraints::leader_with`) and a transaction's COMMIT (`txn::commit_here`).
- Measured on 4 cores, the bucket answering after 20 ms, writes a second from 1, 8 and 32 clients, before and now:

  | Write | before | now |
  |---|---|---|
  | `INSERT` with a `UNIQUE` | 34 / 38 / 48 | 32 / 122 / 461 |
  | `INSERT` beside a `GROUP BY` view | 36 / 39 / 49 | 34 / 135 / 474 |
  | `UPDATE` beside it | 24 / 32 / 41 | 22 / 106 / 398 |
  | `INSERT` beside a view of a join | 33 / 36 / 44 | 33 / 132 / 425 |
  | `UPDATE` beside it | 22 / 33 / 44 | 22 / 119 / 423 |

  On a local disk, beside a view of a join of two tables of a million rows, eight clients: `INSERT` 325 a second to 940, `UPDATE` 190 to 655; one client as before.
- Totals with no `GROUP BY` still run whole beside the writes. Kept from each change they cost one client a third of its writes on a local disk, with this or without, so they stay out.
- The rows that a loading door sends to a table with a `UNIQUE` still go one batch at a time from each node (`constraints::TURN`), so a group is one batch there.
- `docs/agents/invariants/writes-and-ddl.md` 692; `writes_that_wait_together_land_together`, `a_write_that_is_refused_takes_none_beside_it_along`,
  `a_write_that_goes_away_leaves_the_ones_beside_it`, `a_named_row_isnt_taken_beside_the_row_that_names_it`, `writes_beside_each_other_meet_as_the_tables_values_do`.
