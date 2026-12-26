# ADR-183: a COMMIT that holds its rows' locks closes no table

**Date:** 2026-12-26 · **Status:** accepted, built · **Goes on from:** ADR-067 §7, ADR-178

A `COMMIT` closed the gate of every table it writes: updates outside a transaction waited until it had landed, and it for theirs. ADR-178
made the two take turns, where one side starved. Turns are still waiting: 4 clients of each kind on one table do 1,200 updates a second
together, and either kind alone 2,000.

## Why a gate at all

An `UPDATE` outside a transaction works its row out first and appends it after. A writer that changed the row between the two would be
overwritten. The gate keeps every such append out while a writer under the lake's lock reads and writes.

A row's lock does the same for one row, and both sides take it: the `UPDATE` holds its rows' locks until its append is answered, and a
transaction holds its own from the statement that wrote them until its `COMMIT` has landed. So where the transaction holds the lock of
**each** row it writes, no append on its way has one of them, and the rest of the table is none of its business.

## How

- **The leader looks in its own book** (`txn::holds_its_rows`): the keys of the rows the `COMMIT` brings, up to 1,000 of them, each held by
  that transaction now. Its locks are renewed and kept until the commit is in, however long the store takes (`locks::kept`). Then the
  `COMMIT` takes its turn of the lake's lock and closes nothing.
- **Any other closes the gate as before**: a `REPEATABLE READ` transaction, which takes no locks; a `COPY`'s rows; more than 1,000 rows; a
  transaction whose lease ran out, or whose locks an earlier leader gave; a `COMMIT` with DDL, or of a table that a view follows, which
  takes the whole lock.
- **Rows changed under locks say whose** (`Part::locked`). The log sends a `COMMIT` back when rows that no lock ordered came into its
  tables since its checks read them, as a loading door's do. These are ordered, so they don't count, while the leader has their owner as
  appending to the table (`locks::appends`). A node from before says nothing and its rows count, as they did.
- **A `UNIQUE` is safe the same way**: rows go in outside the leader's lock only where they give a `UNIQUE` no value (invariant 654). So a
  `COMMIT`'s look for a value finds it at the row that has it, whatever is on its way.

## Measured

One table of 20,000 rows with a key, updates of one row a second, on 4 cores; the mean of four runs or more, the order turned:

| clients outside a transaction + in one | before: outside, in | after: outside, in |
|---|---|---|
| 4 + 4 | 735, 364 | 1,131, 1,019 |
| 1 + 1 | 447, 445 | 536, 429 |
| 8 + 0 | 3,011 | 2,794 (one program's runs go from 2,300 to 3,300) |
| 0 + 8 | 2,056 | 2,123 |

## Checked

`cargo test --lib a_commit_that_holds_its_rows_locks_waits_for_no_append`: a `COMMIT` beside an append that never ends, for each kind of
write, and three clients of each kind over six rows, each change counted. Eight writers at once of a table with two `UNIQUE`s, in a
transaction and outside one (`l3-wip/scripts/uqrace.py`).
