# ADR-111: a snapshot under load, and a new lake read from its log

**Date:** 2026-12-24 · **Status:** built · **Builds on:** ADR-094 (a one-off writer by the log), ADR-098 (a log file
per flush), ADR-106 (a reader follows the log), the snapshot object (`catalog/snapshot/`, `kv::snapshot`)

## Context

A `pondra sql` read opens the lake from the catalog's snapshot and the log after it. The snapshot was written only with nothing in
flight, so under a steady load it was never written, and a read opened the store whole. Measured with 197 ms a write and 100 ms a
read, after the server was killed, `SELECT count(*)` took:

- with a snapshot there: 0.46 s;
- a new lake killed after 8 s, with no snapshot (the log whole from file 1): 1.5 s;
- with one writer and no pause: 2.9 s;
- with 8 writers: 5.1 s.

A steady load writes 5 to 25 log files a second, and a reader lays at most 64 of them over a snapshot. A snapshot a minute is too few.

## Decision

1. The snapshot is taken under the commit turn, as before, but not only with nothing in flight. Its flush writes the log, so that every
   commit the store's snapshot holds is in the log. The log's files after the turn's mark are read and laid over the store's
   snapshot, in order, to the last file that landed. The object is named with that file as its mark. A log file holds whole values
   and deletes only, so the laying gives the state at the mark. A put whose answer was an error may have landed: the mark stops before
   it until a later file lands.
2. A snapshot is due 3 s after the last try at the soonest, at once once 32 log files came since, and a minute after the last at most.
   The wait after a snapshot is five times its own time, at least 3 s; after an error it is a minute. The snapshot has its own loop,
   beside the checkpoint's.
3. A reader with no snapshot starts from an empty state at mark 0, when the log holds file 1 and at most 256 files, and lays the whole
   log over it. File 1 is the first writer's fence, which the collector never takes, so a hole shows, and then the store is opened as before.
4. The log may hold 256 files past a snapshot (was 64), so that a reader does eight round trips at most.
5. The snapshot is encoded off the runtime's threads.
6. The commits' flushes don't queue. Every commit asked SlateDB for a flush of its log (`Kv::hurry`), which takes flushes in turn and
   writes a file for each while commits come. So they queued for as long as a load lasted, and a snapshot's own flush waited behind all
   of them: seven seconds, seven seconds after eight writers began. Now one flush is on its way and one waits, which takes all that is
   written until it begins (`slate::Hurry`).

## What was weighed

- **Stop the writes while the snapshot is taken.** Under a steady load there is no quiet moment, which is what the first version
  waited for. Laying the log over the store's own snapshot needs no pause.
- **Take the mark from the store's own manifest.** The manifest's replay point is not the log's last file that landed, and it
  moves only at a checkpoint. The put count is exact, and a refused put is counted as possibly landed.
- **Keep one snapshot a minute, with no files rule.** A minute is too late for a load of 5 to 25 files a second; a reader would lay
  up to 64 files over it, and past that opens the store.
- **Read a new lake from its store's files only.** The store's own open is about 25 requests. A log from file 1 is cheaper, and a
  lost file shows as a hole, which sends the reader to the store as before.

## Consequences

- `SELECT count(*)` by `pondra sql` after the server was killed (197 ms a write, 100 ms a read; the program before is an optimised
  build, the one after isn't):

  | The server before it was killed | Before | After |
  |---|---|---|
  | a new lake, 8 s old | 1.45-1.66 s, 42 requests | 0.56 s, 29 requests |
  | a row every 2 s | 0.46 s | 0.34 s |
  | one writer, no pause | 2.9 s | 0.35 s, 21 requests |
  | eight writers, no pause | 5.1 s | 0.35 s, 14 requests |

- The writers of those runs wrote as many rows as before (one: 392 and 391; eight: 1,793 and 1,771 in 100 s).
- Under eight writers a snapshot is written every 7 s: one PUT, about three GETs, and the listing that lets the older ones go.
- With a big catalog (10,000 tables of 20 columns, a folder lake, eight writers for 20 s, twice each) a leader's peak memory was 310 and
  325 MB before and 361 and 377 MB after, its CPU 21.0 and 21.7 s before and 21.8 and 22.2 s after, its rows 14,744 and 15,710 before
  and 14,069 and 16,369 after: six snapshots of 2.5 MB, where none was written. The 50 MB is the catalog read whole and packed, let go after.
- Tests: `a_snapshot_taken_under_load_is_the_catalog_at_its_mark`, `a_log_put_that_lands_but_answers_with_an_error_is_no_snapshot_before_it`,
  `a_snapshot_is_due_by_its_files_after_its_wait_or_a_minute_after_its_try`, `a_lake_with_no_snapshot_is_read_from_its_whole_log`,
  `a_lake_with_no_snapshot_begins_from_the_stores_files`, `a_snapshot_and_the_log_after_it_are_the_whole_catalog`.
