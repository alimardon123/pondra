# ADR-184: a transaction keeps no lock it has no use for

**Date:** 2026-12-26 · **Status:** accepted, built · **Goes on from:** ADR-067 §3 and §9, ADR-166

Random statements beside Postgres 16, while another session holds rows, showed two locks that Postgres doesn't keep:

- **`INSERT … ON CONFLICT DO NOTHING` of a row that is there** kept that row's lock until the transaction ended. "Make sure customer 7
  is there, then add the order" is how many applications write, so all orders of one customer went one after another, each waiting for
  the `COMMIT` before it.
- **`ROLLBACK TO` a savepoint** kept every lock taken since (ADR-067 §9). An `INSERT` refused with 23505 and taken back, as Django's and
  Rails' nested blocks do it, kept the lock of the row that was there, and an update of that row waited for the whole request.

## How

- **A lock is of the part of its transaction that first took it.** A transaction counts its savepoints (`Txn::part`) and says the count
  with each request for locks (`locks::Req::part`). The leader's book keeps it beside each key. `ROLLBACK TO` asks the leader to let go of
  the parts it undoes (`Table::back_to`): who waits for one of them has it then. A lock from before the savepoint stays, though a statement since
  asked for it again, for the rows changed under it are still kept.
- **A row that a `DO NOTHING` finds is waited for and not locked** (`locks::pass_by`). Another transaction that holds its lock may be
  deleting it. A program that puts a job back only where it isn't there would lose it, so the statement waits, as Postgres's does, and looks
  again. With no one holding it, it goes on at once.

Both are one request to the leader at most, as taking the lock was. A leader from before 0.91 lets go of nothing at `ROLLBACK TO`, as it did.

## What stays

- A `DO NOTHING` that is planned (several rows, or a table with a `UNIQUE` beside its key) keeps no lock on a row that is there, as before, and
  doesn't wait for one that is being deleted: it leaves the row out.
- `DO UPDATE … WHERE` a condition that fails locks its row in Postgres, and not here.
- An advisory lock taken since the savepoint (`pg_advisory_xact_lock`) lasts until the transaction ends.

## Checked

`cargo test --lib a_transaction_keeps_no_lock_it_has_no_use_for`, and `what_was_taken_since_a_savepoint_is_let_go_of` in `locks.rs`. Random
statements beside Postgres 16 while another session holds rows (`l3-wip/scripts/t36.py`).
