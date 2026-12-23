# ADR-089: A load never waits for its files

**Date:** 2026-12-22 · **Status:** accepted and built · **Builds on:** ADR-067 (what takes the lake's lock), ADR-076 (joins kept
from each change), invariant 489 (merges run outside the lock). **Replaces:** nothing.

## Context

Rows arrive in the log and a tiering round moves them into Parquet files. The round held the lake's lock from its first read to
its last commit, 1.5 to 2.5 s for a million rows, and everything that takes that lock waited: a transaction's COMMIT, an UPDATE, an append
to a table with a UNIQUE, and an append to a table that a view joins.

The last is what a benchmark met. TPC-H's Q5, kept from each change while a tenth of the data loads at a time: every second append of
a million rows took 1.6 to 3.4 s where the others took 0.6, and each slow one ended as a round did. The view's own join cost 0.05 s
an append. We first took the whole loss for the join's, since the only runs without it were the ones without the view, whose
appends take no lock.

## Decision

1. **A fold writes its files outside the lock and takes it to land them** (`tier::tier_table`), as merges have since invariant 489. It
   reads the table's entry, writes the files of the log's rows after the table's mark, takes the lock, and commits the entry as it is
   by then with the files in it and the mark moved.
2. **It lands only on the entry it read.** Everything in the entry counts but a short list of what others write there beside a fold: a
   merge's swapped files, a purge's marks, a bulk write's files, a commit's stamps (`tier::folds_as`). A new field counts until somebody
   adds it to that list. Where anything else changed (an ALTER, a table dropped and made again, another's fold), the files are deleted
   and the table is folded again at once, under the lock, so a table that changes all the time is still tiered.
3. **What other engines read stays one step.** Between a table's fold and its purge its files hold an UPDATE's new row beside the old
   one. That entry is torn (ADR-093), so no door hands it out and nothing publishes it: the purge and the publish follow in one hold.
4. **A loader can still not run away from tiering.** Past `--backlog` rows in the log the round takes the lock for its folds, as it did.
   The sequencer's pause can't hold back a write that has the lock, and before this the round's own hold did it by accident.
5. **A fold's file is in memory as soon as it is written, whatever its size** (`hot::Keeping`), when the table's columns are. A written
   file kept its hot columns only up to 64 MB, and counted each slice of a batch as the whole batch, so the file of a big load's batch
   never kept any. The next reads of the table decoded it again: a view's small changes, a thousand suppliers joined to every line
   item, took 1 to 2 s where 0.1 s is enough. What the files being written keep counts as the cache's now, on the memory line too,
   up to a quarter of its budget for all of them together.

## Consequences

- A write waits for a fold's landing, a commit of the catalog, and not for its files.
- A fold runs beside the writes it used to stop, so both share the cores.
- `rows_at`, by which a REPEATABLE READ snapshot tells that a table's files hold rows newer than it, now only moves forward: a fold may
  land older rows after a bulk write's newer ones.
- A purge and the publish still hold the lock while they run.

## Measured

TPC-H at scale 10 on four cores: 60 million line items and their orders loaded in ten batches, Q5 kept as a materialized view and read
after each, every answer checked against DuckDB's (`tools/bench/ivm_batches.py`, 12-23, the program before this change and after it, with
ADR-091's part in it):

| | before | after |
|---|---|---|
| ten loads, the view current after each | 106 s | 60 s |
| the loads alone, no view | 49 s | 45 s |
| so keeping the view adds | 57 s | 15 s |

## Considered

- **No lock for an append whose rows only add to the views that follow it.** It needs the views' other tables to stand still between the
  join and the commit, which is what the lock is for.
- **Owing the view during a load** (work the query out once, when it is read). It keeps no answer behind, but time travel into the owed
  span, streams of the view's changes and views of views need its rows in each commit. It waits for numbers that ask for it.
- **Joining once for many appends**, as Feldera's transactions do (dbsp: inputs gather, the join runs at the commit). A client that wants
  it has it: `BEGIN … COMMIT` around the load.
