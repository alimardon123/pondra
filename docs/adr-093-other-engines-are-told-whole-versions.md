# ADR-093: Other engines are only ever told whole versions of a table

**Date:** 2026-12-23 · **Status:** accepted and built ·
**Builds on:** ADR-029 (the Iceberg REST door), ADR-046 (sharing), the record's stamps (lake format 17, `stamps.rs`), the
purge (`tier::purge`). **Replaces:** nothing.

## Context

An UPDATE, DELETE or MERGE on a table without a key writes the changed rows' new versions into the table's log, and which old
rows they replace (tombstones) into `{t}$deleted`. Pondra's own reads leave the old rows out by that table. The files hold the
old rows until a purge writes position deletes for them: every round for a table that publishes a format, else only once
100,000 of them or a tenth of the table wait, or at `CHECKPOINT`, since a purge reads files and no read of ours needs it sooner.

The Iceberg REST door and the sharing door derive a version from the table's live record, and passed over the changes that
wait. A table of 1,000 rows with 5 updated and 1 deleted read as 1,005 rows in PyIceberg, in DuckDB and in a share, until a
`CHECKPOINT`. A published table showed the same between a round's fold and its purge, and the history listed such states as
snapshots.

*Torn*, below: a table's files hold both a changed row's old version and its new one, or a row deleted before them.

## Decision

1. **The record says it.** `TableMeta::torn` is the first commit since whose files are torn. The write that folds a table's log
   sets it where changes wait for a purge (`tier::unpurged`), the purge clears it, and `stamps::stamp` numbers it.
2. **Tombstones go first.** Whoever folds a table's log folds its `{t}$deleted` to the same commit before it
   (`tier::all_to_files`, `App::tier_one`), so the files never hold a change that no file tells of.
3. **Torn versions are told to nobody.** When a purge makes a table whole again, what its torn versions changed counts as
   changed by the purge's commit, and their moments go (until then `table_metrics` shows them, as the table's own writes). The
   history other engines list is the whole versions, and a snapshot among them reads as it always did. The purge's version is
   of the time its changes came to files (`stamps::dated`), not of the purge: DuckDB refuses a table changed since its
   transaction began, and would refuse every load that waits for a purge.
4. **A door asks for a whole version** (`App::whole`): the entry in this node's catalog where nothing waits, which costs one look
   at a second key; else the leader purges the table under the lake's lock and answers its entry (`Request::Whole`,
   `tier::whole`). A table asked for in the last 10 minutes is purged every round, as a published one is, so the next loads find
   it whole. A table whose files are whole without the changes that wait, while a merge of it runs, is given as it is, only older.
5. **What is published is whole**: `outside::publish_named` purges a torn table before it writes its next version, and leaves it
   for the next round where it can't.

A backup's tables never change, so one that was copied torn is refused to other engines by name. Pondra reads it.

**Not covered:** the order of writes. An `INSERT … SELECT`'s rows are in files at once and a small write's at the next tiering
round, so another engine may see the later of two such writes a round before the earlier, as before.

## What was weighed

- *A purge every round for every table*: the simplest, and it makes every UPDATE on every table pay for readers it may never
  have (a purge reads the files its old rows are in).
- *The door leaves the rows out itself*, by handing out the tombstones as Iceberg equality deletes: Delta has none, `_row_id` is
  no column other engines are told of, and every engine would pay at every read.
- *The door serves the last whole version and never purges*: right, and stale for as long as nothing else purges, which on a
  small table is until a `CHECKPOINT`.

## Consequences

- The first load after a change waits for the purge. Measured on a table of 20 million rows, 4 cores, a local disk, the load of a
  whole table being 0.6 ms: 74 ms after an UPDATE of 1 row, 4 to 5 ms where a round had purged it already, and 629 ms after one of
  50,000 rows spread over every file. The next load took 1 to 4 ms. An INSERT run beside it took 16 ms at the longest: it goes to
  the log and waits for no purge. Statements, commits and tables no door serves cost what they did.
- A node of a release before drops `torn` when it writes the entry, and is as wrong as it was; no lake format of its own.
- A leader of a release before refuses the ask by name. The door then gives the entry where its files are whole, else the error.
