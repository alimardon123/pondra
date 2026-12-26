# ADR-177: a change that leaves a UNIQUE as it is

**Date:** 2026-12-26 · **Status:** accepted, built · **Goes on from:** ADR-057, ADR-067 §5, ADR-173

`UPDATE users SET last_seen = now() WHERE id = 7` ran 100 times a second where `users` has a `UNIQUE` email, and 2,900 times a second
where it has a key alone. Two things made it so:

- **Each change of a table with a `UNIQUE` asked the table whether a value is there twice**, a query planned for it and about 8 of the
  statement's 10 ms, though the change gave the `UNIQUE` no value.
- **All of them went one after the other**, through the table's leader and the lake's lock.

Nearly every table of an application has a `UNIQUE`, and nearly every `UPDATE` leaves it alone.

## A row that keeps its value asks nothing

A changed row that has the value its own old version had takes no one else's: it was that row's alone. The check (`constraints::check`)
looks for the others only where a row's value is new (`keeps`). So an `UPDATE` that sets every column to what it was, as Django's
`save()` does, a `MERGE`, and a `COMMIT` of such rows ask nothing either. Nor does such a `COMMIT` wait for the ones before it to land
(`constraints::gives`), as one that looks for a value must, so they share a flush.

## A statement that gives no value goes by its rows' locks

An `UPDATE` that sets neither the key nor a column of a `UNIQUE`, and a `DELETE`, of a table with a key, go the way of a table with a
key alone (`txn::autocommit`): the node locks the rows, works them out and appends them, and many share a flush. What can go wrong
between two such writers is a row's, and the row's lock orders it. What may give a `UNIQUE` a value stays with the leader.

**The leader still refuses rows nobody checked.** The rows say which `UNIQUE`s the table had as they were worked out
(`Looked::uniques`, a number made from their columns). The log takes them while the table has the same ones, and refuses them once an
`ALTER TABLE … ADD UNIQUE` came between, or where they say nothing, as an older node's: then the leader carries the change out.

**A row that is written whole brings its old value back.** An `UPDATE` in flight has read its row, `email` and all. If the leader takes
that value from the row meanwhile and gives it to another, the append brings it back and two rows have it. So every writer under the
lake's lock closes the table's gate first and waits for the appends in flight (ADR-067 §7, ADR-178). A loading door's rows, which replace
a keyed table's by their key, did not, and now do for a table with a `UNIQUE`.

## A few new values are looked for with no plan

What may give a value asks whether the table has it. For up to 32 new values the node now looks in the columns it holds in memory
(`constraints::kept_at_hand`, over the look of ADR-118), where it planned a join before: 8 of the 10 ms of
an `INSERT`. A transaction's statement asks the same way (`held_at_hand`); one of many statements reads the table's values once, from its
64th on. Many values, a renamed column, a table whose rows run out, and columns not in memory yet are still a query's.

## Measured

One row a time of a table of 20,000 rows with a key and a `UNIQUE`, statements a second, two runs each in both orders on 4 cores. The
program beside has neither ADR-174 nor this; the one with it has ADR-183 too:

| | 1 client | 8 clients |
|---|---|---|
| an `UPDATE` that leaves the `UNIQUE` alone | 114, 123 → 666, 673 | 121, 126 → 2,888, 2,982 |
| the same, in a transaction | 113, 119 → 524, 543 | 112, 120 → 2,251, 2,303 |
| an `INSERT` | 125, 152 → 479, 547 | 119, 131 → 502, 574 |
| the same, in a transaction | 57, 65 → 83, 89 | 112, 128 → 257, 260 |
| a table with a key alone (as it was) | 641, 709 → 649, 666 | 2,923, 3,183 → 3,002, 3,103 |
| a table without a key (as it was) | 175, 193 → 181, 186 | 172, 188 → 189, 191 |

## What stays

An `INSERT` into a table with a `UNIQUE`, and an `UPDATE` that sets one to a new value, go through the table's leader, as before. So does
any change of a table whose rows run out (`ttl`): a row that ran out frees its value with no write, and an `UPDATE` in flight that had
read it would bring the value back.

## Checked

`cargo test --lib` `a_change_that_gives_no_unique_a_value_goes_by_its_rows_locks`, `a_change_that_gives_no_unique_a_value_goes_in_from_its_node`
and `a_unique_value_that_each_row_keeps_is_looked_for_in_no_other`; `harness.py constraints`. Eight writers at once of a table with two
`UNIQUE`s, updates, deletes, inserts, upserts, loads and key changes, in a transaction and outside one: no value twice, no increment lost.
