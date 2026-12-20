# ADR-080: Who made a commit's rows

**Date:** 2026-12-20 · **Status:** accepted, built in W1 (pieces 1 to 4: the record, the doors' writes, the leader's and the
followers' naming, the change feed's `_changed_by`) · **Builds on:** ADR-005 (every node writes), ADR-028 (one vocabulary, open writes), ADR-029 (other engines' file commits)

## Context

A lake's history said what changed and when, but not who changed it. The change feed, the audit questions and the Iceberg
and Delta readers all need that answer, and each commit has to carry it from the door that took the statement to the
segment that holds the rows.

## Decision

**The record.** A segment's `log::By` holds a user, a door and a statement id (`statement`, when there was one). A segment
holds its `authors` once each, in the order they were first named, and each part's author as its index in `by`. A file
commit holds `Filed::by`, its index in the same list. A segment that no part named has no authors, and its bytes are as
they were before.

**How it reaches the leader.**
- A leader names its own work directly.
- A follower's transaction COMMIT (`Commit::by`) and its change (the request's fourth part) carry the author only once the
  lake is at `format::AUTHORS` (34): an older leader refuses them otherwise (`write::to_leader`).
- An INSERT's files (`Files::by`) always carry it. An older leader drops it unread.
- A file commit goes `FileCommit::by`, then `Filing::by`, then `Filed::by`.
- A lake moves to 34 by itself once every node knows it, and a new lake starts there. From then on, a release from before 34
  can't open the lake.

**Who.**
- A transaction's author is its first write that went through (`Txn::by`). COPY FROM STDIN, in one, is named too.
  A SET ROLE between its writes doesn't change it: the whole commit names its first write's role. Postgres keeps no
  author per row, so this is a choice, not a lost answer.
- A caller below admin at `/cluster/files` and `/cluster/commit` is its own author (`peers::writers_own`). It can't name another.
- A write outside a transaction names its caller through its door's writer (`Writer::queue`, when its `Src` names no
  one): `INSERT … VALUES`, a keyed table's autocommits, COPY FROM STDIN, `/append`, Flight DoPut and Kafka.
- A statement's rows carry its id (`By::statement`, `history::statement_id`), which is its row's in `pondra.history`. A
  COPY FROM STDIN's is its `audit::Held`'s. In a transaction every row names the first write's statement. A row door's
  write outside a statement (`/append`, DoPut, Kafka) has none.
- The node's own work is `pondra`.

**The read.** The change feed has one more column, `_changed_by`, after `_change_type`: the user of the statement that
made that change. On an `update_preimage` or a `delete`, that is the user who changed or deleted the row. It is Utf8 and
nullable, and it is read from the segment's authors (`query::tail_by`, `change::taken_out_by`), so `changes(t)`, `/watch`
with changes, MCP's `changes` tool and Flight SQL all give it. A user's own column of that name shadows it, as it shadows
`_change_type`. A materialized view written `SELECT * FROM changes(t)` gets one more column than its table has; made
again, it takes the column.

## Consequences

- Who made a change is now kept with the change, in the lake, not in the door's log.
- It is shown to whoever may read the table's feed, which gives user names to them.
- A segment with names carries a few more bytes: each author once, and an index per part.
- Writes that name no one yet read NULL in the feed. A user who reads a NULL knows the writer said none, not that nobody
  made the change.

## Not yet

- What still reads NULL: an Iceberg REST commit (Iceberg is frozen), a materialized view's run's own rows, and the
  node's internal tables that append to the log directly.
- Rows committed before format 34 read NULL for good: what was not recorded can't be learned later.
- Delta's commitInfo `userName` (L2).
- Iceberg's snapshot summary, which waits for the freeze to end.
- Undo by statement and by lineage, which read `By::statement` later.
- What a write pays was measured on 12-20: no cost per INSERT transaction that can be told from noise. Instructions per
  pgbench `-N` transaction under valgrind, piece 2's program against piece 3's, both orders: 2.828 M against 2.816 M
  (+0.4%), inside a run-to-run spread of 2.3% (`l3-wip/bench/step10/ir-w1-1220.txt`). A feed read's one more column,
  and a segment's bytes at 1k appends a second, are still to be measured.
