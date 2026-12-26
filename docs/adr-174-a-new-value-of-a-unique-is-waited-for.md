# ADR-174: a new value of a UNIQUE is waited for

**Date:** 2026-12-26 · **Status:** accepted, built · **Goes on from:** ADR-067 §3 (N7), ADR-173

Two transactions that insert one new `email` didn't wait for each other. Both statements were taken, and the second to `COMMIT` was
refused with 23505. Postgres's second waits at its `INSERT`, and is refused there once the first commits, or goes in if that rolls back.

Programs lean on that. Django's `get_or_create` and Rails' `create_or_find_by` insert under a savepoint, take a 23505 back and read the
row that is there. In a request that is one transaction (`ATOMIC_REQUESTS`) the 23505 came at the `COMMIT`, where nothing takes it back.

## The values are locked

A statement under READ COMMITTED locks the values it gives a table's UNIQUEs, beside its rows' keys: `ON`, then each column with its
value (`txn::value_keys`), the keys an `INSERT … ON CONFLICT` into a table without a key has taken since ADR-067. An `INSERT` locks each of
them, and an `UPDATE` or `MERGE` those it sets. A value a row had already takes none, nor does a NULL.

- **A value that is there is refused at once.** Where another transaction holds the value, the table is asked before the wait: a
  committed row with it is 23505, whoever else asked for it. So two requests that each find a tag taken, in either order, never wait for
  each other (`txn::hold_values`).
- **After a wait the value is looked for again**, at the statement, so a savepoint can take the refusal back.
- **`ON CONFLICT` on a UNIQUE beside a key** waits the same way, and then reads the row that came: `DO NOTHING` leaves it, `DO UPDATE`
  changes it. Until now such an upsert was refused at `COMMIT` (23505).
- **Outside a transaction** the table's leader checks the values under the lake's lock, as before, and holds them as it holds the rows
  (ADR-173). Where a transaction holds one, the statement runs again as a transaction of its own, and waits there.

`COMMIT` still checks every value (invariant 236), so a lock that lapsed can't let a value in twice. A statement that gives more than
10,000 rows and values locks its rows alone, and its values are checked at `COMMIT`, as before.

## What stays apart from Postgres

- A value that a transaction frees (a `DELETE`, or an `UPDATE` that sets another) and hasn't committed is refused to others at once,
  where Postgres waits to see whether it is freed.
- What a FOREIGN KEY's action writes, and a `COPY` in a transaction, lock no value: `COMMIT` checks them.
- An `INSERT` locks its rows' keys and then their values, an `INSERT … ON CONFLICT` both at once. Two that give one new key and one new
  value, one in each form, may each hold what the other waits for: 40P01, and the transaction runs again.
- `ROLLBACK TO` a savepoint keeps the locks taken since (ADR-067 §3): a value given and taken back is waited for until the transaction ends.

## Measured

INSERTs a second into a table of 20,000 rows with a key and a `UNIQUE` (before and after, 4 cores, the mean of two runs in turns): one client alone
140 and 139, in a transaction 62 and 62; 8 clients alone 128 and 126, in a transaction 109 and 113. Between two runs of one program they
differ by more.

## Checked

`cargo test --lib two_that_give_a_unique_one_new_value_wait_for_each_other` (three kinds of table, seven pairs of statements, the first
committed and rolled back, the second in a transaction and outside one; and the two requests above), `an_on_key_is_never_a_row_ids`;
`harness.py waits`, `constraints`; random statements beside Postgres 16 while another session holds rows.
