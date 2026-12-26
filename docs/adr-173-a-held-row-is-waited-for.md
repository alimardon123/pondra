# ADR-173: a held row is waited for, whatever its table is

**Date:** 2026-12-26 · **Status:** accepted, built · **Amends:** ADR-067 §3, §6 and §7 (which writes take row locks)

ADR-067 gave rows their locks, with two exceptions:

- A write to a table with an enforced `UNIQUE` took none, in a transaction or not. Two transactions that changed one row of `users`
  (its `email` is unique, as in most applications) didn't wait for each other: the second's `COMMIT` was refused with 40001. Postgres's
  second waits for the first and goes on.
- A change outside a transaction that the table's leader works out (every one of a table without a key or with a `UNIQUE`, and every
  `MERGE` but one row's upsert) looked at no lock. So it changed rows a transaction had locked. A transaction that then wrote such a row
  was refused with 40001. One that had read it `FOR UPDATE` and set a value worked out from what it read wrote over the change:

  ```sql
  -- a table without a key                       -- another session, meanwhile
  BEGIN;
  SELECT balance FROM t WHERE id = 1 FOR UPDATE;  -- 100
                                                  UPDATE t SET balance = balance - 50 WHERE id = 1;
  UPDATE t SET balance = 90 WHERE id = 1;         -- it saw 100, and takes 10
  COMMIT;                                         -- 90: the 50 are lost
  ```

Now every write waits for a held row.

## In a transaction

A statement under READ COMMITTED locks the rows it changes, a table's with a `UNIQUE` too. Nothing else of such a table changes: its
values are still checked by its leader at `COMMIT` (23505, invariant 236), and `COMMIT` still checks every row it wrote (invariant
322). REPEATABLE READ takes no locks, as before: the first to commit a row wins, and the second is refused with 40001.

## Outside a transaction

A change its leader works out runs under the lake's lock, so it must not wait there: every writer of the lake would wait with it.

1. The leader works the change out, and takes its rows' locks at once, all or none (`locks::writing`). It holds them until its commit is
   in, so who locks one of those rows meanwhile waits for it and reads it.
2. Where another holds one of them, the leader refuses the change with 55P03 and has written nothing. The node it came from then runs
   it as a transaction of its own (`txn::alone`), which waits for the row in line and works its change out again on what was
   committed, as an `UPDATE` of a table with a key does. `lock_timeout` bounds that wait, and a loop of waits is 40P01.

A row held by a write that waits for the table's gate (the change closed it before it read a row) is no reason to refuse: that write
reads its row once the change is in.

So a change that meets no held row runs as it did, with no request more. One that meets one is worked out once more. A job's name is one
name on both ways: each asks for the other's mark, and one that waited for its own first send and is refused for what that wrote (its
key, say) is the duplicate it is.

- A change of more than 10,000 rows takes no locks and waits for none, as before (ADR-067 §3): a transaction that held one of
  its rows is refused at its `COMMIT`.
- A change that a transaction can't hold (its new rows pass a quarter of the node's memory for queries) waits for none either.
- The node says in its request that it waits (`change::Asked::waits`). A leader from before this doesn't know the word and changes
  the rows as it did. A leader asked by a node from before, or by a task's own work, does so too.
- A guest whose leader doesn't answer from here has no transactions, so its changes wait for none.

An `ALTER TABLE … ADD COLUMN` with a `DEFAULT` that a transaction keeps until `COMMIT` changes every row, so it holds them all: others' changes
wait for it, as they wait for Postgres's.

What still takes no lock: the loading doors (Kafka, Flight, `COPY`, a bulk `INSERT`), and a plain `INSERT`, whose rows are new. Two
`INSERT`s of one new `UNIQUE` value don't wait for each other: the second to commit is refused with 23505.

## Measured

One row of 20,000 updated a time, updates a second, before and after (two runs each, in both orders, on 4 cores):

| | 1 client | 8 clients |
|---|---|---|
| a table with a key and a `UNIQUE` | 97 to 98 | 102 to 108 |
| the same, in a transaction | 96 to 97 | 108 to 105 |
| a table without a key | 148 to 156 | 155 to 157 |
| a table with a key alone (its path is as it was) | 652 to 623 | 2,661 to 2,701 |

The runs of one program differ by up to a fifth, so none of these is a change.

## Checked

`cargo test --lib a_held_row_is_waited_for_whatever_its_table_is` (four kinds of table; what holds the row, how it ends, and seven
changes that wait, inside a transaction and outside one; six writers of one counter), `a_change_takes_all_its_rows_or_none`;
`harness.py waits` through a leader and a follower; a random run of statements beside Postgres 16.
