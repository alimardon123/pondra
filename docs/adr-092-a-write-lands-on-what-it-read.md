# ADR-092: A write lands on what it was worked out from

**Date:** 2026-12-22 · **Status:** accepted and built · **Builds on:** ADR-005 (every node writes), ADR-067 (transactions
that wait: row locks, the gate, COMMIT's check), invariants 322 to 324. **Replaces:** ADR-067 rule 7's
"A change over 10,000 rows locks none, as in a transaction", for a write outside a transaction.

## Context

Any node works a write's rows out: from a read point, for a table's entry as it has it, against that entry's checks. The leader's
sequencer then puts them in the log. Between the two, another writer may change a row, the table, its name or its checks. The
fourth hunt (12-22) followed every such pair and found six ways an answered write was lost, seen on a running program:

| What met | What was seen |
|---|---|
| an UPDATE of 12,000 rows, and one-row UPDATEs of the same table | 208 of the one-row updates gone in 5 s |
| two UPDATEs of one row of another database's table | 15 answered, the row counted 10 |
| an UPDATE, and `ALTER TABLE a SWAP WITH b` | 12 of `a`'s rows in `b` |
| `ADD CHECK`, and an INSERT … SELECT that breaks it | 10 of 12 tries: the check said to hold, and a row that breaks it |
| a transaction open for longer than the log is kept | its COMMIT took the other write's change away |
| a change its sequencer refused, on the leader | answered as written (traced, not seen) |

## Decision

What a write was worked out from is said with its rows, and what can't be said is worked out where it is written.

1. **A change is written whole, or not at all, and its answer says which** (`log::Flush::checked`, `change::landed`, invariant
   550). The sequencer took a flush's good parts and refused the others. For one change that left the rows it takes out without
   the ones it puts in their place. An append's flush, of rows that have nothing to do with each other, keeps doing so.
2. **A change that can't be locked is its leader's** (`write::by_leader`, `change::run`, invariant 551): an UPDATE, DELETE or
   MERGE outside a transaction of more than 10,000 rows (`locks::Wide`), and every one of another database's table. The leader
   works its rows out under the lake's lock, as it does an append table's. The node stops reading at the 10,001st row, so what it
   had read is all that is done twice. With the statement go its session's settings (its time zone, its language) and the order an
   INSERT's values were put in the columns by (`change::Asked`): an append table's change from another node was worked out in the
   leader's own time zone, and answered.
3. **Rows name the table they were made for** (`Src::for_table`, as a task's do since 12-09, invariant 552): the sequencer puts
   them into no other that took its name. An autocommitted write runs again, three times at most, then says 40001.
4. **Rows name every check they passed** (`log::Against`, `Part::held`, `write::Checked`, invariant 553). They named EXPECT's and
   links' by id. A CHECK and a NOT NULL have none, so they are one number over their conditions and columns. The rows are refused as
   stale when the table has other ones now, and made again. ADD CHECK is kept first and the rows counted after, as SET NOT
   NULL and UNIQUE were (`constraints::held_from_now`).
5. **Where the log has forgotten, the rows are asked** (`txn::log_since`, `txn::forgotten`, invariant 554). COMMIT finds what
   changed since its read point in the log, which is kept a minute past the rows' move into files. When it no longer reaches back,
   the rows themselves say: each carries the commit that wrote it (`_version`), and one that was read and is gone was deleted. How
   far the log's rows moved is `TableMeta::rows_at`, in the log's own numbers, which a branch and a restored lake carry on. The
   log isn't held for an open transaction: one left open would keep the whole lake's.
6. **What was read under the lake's lock holds until its rows are in** (`log::Flush::read`, invariant 558). A loading door (Kafka,
   Flight, HTTP, COPY) waits for no row lock and no gate, so its row could be sequenced after a COMMIT's checks, or after an UPDATE or
   MERGE the leader carries out had read the table, and before the flush, which went over it. The flush says which commit each keyed
   table was read at, and the sequencer sends it back where a door's rows came in since. The doors' rows for those tables then
   wait at the sequencer, in the order they came (`Sequencer::pause`), while a COMMIT checks its rows once more, or a change looks
   whether a row it wrote is one of theirs. Most often none is, and what was worked out goes in as it is; else the change is worked
   out once more. So one more try is enough however fast a door writes, and a door that loads other keys costs a big UPDATE no
   second run. A pause holds up the doors alone: whatever is made under the lake's lock goes through.
   This amends ADR-067's departure for the changes a leader carries out; an autocommitted write of up to 10,000 rows, worked out on any
   node and ordered by row locks no door takes, may still go over a row loaded as it ran.

## What it costs

A write that meets no other pays a comparison of two numbers a part, and COMMIT one look at whether the log's first commit is older
than its read point, both in memory. An UPDATE of over 10,000 rows of a keyed table takes the lake's lock for as long as it takes,
where it took none: it is slower beside other writers of the lake, and right. Inside a transaction it takes none, as before, and
COMMIT checks its rows. A COMMIT or a change that a door's rows overtook waits for two more commits of the log, and a change whose
rows they wrote is worked out twice; the door's next rows for that table wait meanwhile, and so do those of other tables that came
in one flush with them. Neither pays anything where no door writes its table.

Measured (a million rows, a release program before and after, 12-23): point UPDATEs, one-row INSERTs and transactions a second are
as they were. UPDATEs of 200,000 rows one after another: 24 in 20 s before, 27 after (its rows are worked out once, not twice). One
that meets the pass that moves rows into files waits for it, 2 to 3 s, where it ran beside it in 1 to 1.5 s: as an append table's did.

## What an older node does

Every new field is one an older leader reads past (`Part::held`, `Checked::held`, `change::Asked`'s, `log::WorkedBy::placed`): it
checks what it did, and plans a change sent to it in its own time zone. Rows from an older node
say nothing of them and are taken as they were.

## What is left

- Another engine's Iceberg commit without `assert-ref-snapshot-id` is held to the NOT NULLs its node read, not to one added since.
- `TRUNCATE … RESTART IDENTITY` is two commits: an INSERT between them keeps an id that is given again.
- Two INSERTs of one new key into another database's keyed table can both pass the key check, and the later row stands, as a
  door's does: their rows carry no `Src::keys` (`write::prepare`, `flush_there`), so the leader doesn't look them up again. In this
  database they are refused (23505), whatever the size of the INSERTs (invariant 561).
- A change its leader carries out waits for the lake's lock and for no row's: beside a transaction that holds `SELECT … FOR UPDATE`
  on a row, it goes first and that COMMIT is refused (40001), where Postgres has the change wait. It doesn't hear `lock_timeout`.
- `UPDATE … RETURNING` of over 10,000 rows is worked out as in a transaction, with no locks: beside a steady writer of the same rows
  it is refused (40001) after three tries.
- A leader that dies between keeping a new CHECK and counting the rows leaves the check in place, though its ALTER was never answered.
  An ALTER whose asker goes away, or that is stopped, takes it off again, a moment later: sent again within it, it is told that
  the name is taken.
