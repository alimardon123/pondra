# ADR-112: the log's fold, seldom, and a quick write after it

**Date:** 2026-12-24 · **Status:** built, numbers TODO · **Builds on:** ADR-094 (a one-off writer by the log), ADR-096 (a node starts on
the log), ADR-111 (a snapshot under load)

## Context

A one-off writer (`pondra sql "INSERT …"`) commits by the log alone (ADR-094). Every 32 files of the log it opened the whole store as it
stopped (`Catalog::checkpoint_last`), which replays the log four files at a time, writes manifests, compacts and collects. Measured on a
simulated bucket (170 ms a write, 110 ms a read), seventy `INSERT`s in a row took 0.46 to 0.51 s each, except the 26th (6.3 s, 121 requests),
the 56th (7.7 s), and the one after each of those (3.8 s, 52 requests).

The next INSERT opened the whole store again. The log's last file was then the store's own fence, which is empty, so the view found no
seed (the bytes of the log's last commit) and answered None. A clean stop left the same log: the snapshot was not written, since nothing
had changed since the last one.

A server on its log has no other bound on it (`checkpoint` does nothing there), so a load of big commits grows its log without a fold.

## Decision

1. **The fold is at 256 files, or at 4 MB of this writer's own log files.** `FOLD` is 256, one number for a short program and for a server
   that leads on its log (`tend`). A one-off writer counts the bytes of the log files it put (`Staged::bytes`), and folds at `FOLD_BYTES`,
   4 MB, too (`LogWriter::crowded`). Otherwise as before (`due` follows `FOLD`).
2. **The log that a clean stop leaves ends with a commit.** `Writer::snapshot`, under the commit turn, writes the commit's own record again
   when the log's last file is still the writer's fence (`fence`, its last file after SlateDB's open); the flush the snapshot makes puts it in
   the log as the next file. `Catalog::snapshot_taken` writes a snapshot also when the log has a file since the last one, so a writer that
   wrote its snapshot and then opened the store (for a node that follows it) gets one. Neither is done in `checkpoint` or `close`, which
   don't hold the commit turn. So whatever stops cleanly leaves a log whose last file holds a commit, and the next writer's view needs no
   whole open, however long after the stop. A lake an older release left may pay one whole open, once.
3. **The log is read ahead of SlateDB's replay.** For a whole open (a leader's `Writer::open_telling`, and a `Reader` that replays the log),
   `WholeWal::opening` reads the log files from the first one SlateDB asks the size of (its replay point + 1, `asked`) on, whole and kept,
   while their sizes sum to at most 16 MB (`AHEAD`), beside the open, biased to the read-ahead. The replay then finds the files kept: its
   sizes answered from `kept` while the open runs, and the files kept are not let go before their use (`keep`'s bound grows by `AHEAD`).
   Once the open returns, `kept` is emptied, and sizes are the bucket's again.

## What was weighed

- A fold in a program of its own, left running after the statement. A container or a cron job ends with its first process.
- Keeping the log's last non-empty file from the collector, and looking for the seed there: a rule in the collector for one reader's sake,
  and older lakes have lost theirs.
- Never folding: every read lists the log, and a list of more than 1,000 files is two requests, one after the other.
- 32 for servers and 256 for short programs: two numbers for one thing, and a Python script that lives two seconds is both.
- Writing `c` again in `grow_held` as the store opens: 0.3 s quicker once in 256 writes, but a second place that knows the rule.
- A read-ahead with no bound on its bytes: a bucket's log of big commits would be held in memory at each open. `AHEAD` and `FOLD_BYTES` bound it.

## Consequences

- A whole open of a log of 256 files is at most one such open per 256 writes, and most one-off writes after a stop read no manifest.
- The log holds one more file at each clean stop that followed a whole open (the commit again). The collector keeps it as it keeps any
  file of the replay point on.
- A server on a log of big commits folds at 4 MB of them, however few files there are.

## Numbers

Measured on the simulated bucket, the same 70 `INSERT`s, one at a time: the slowest TODO s (TODO requests), the mean TODO s. The
manifests a fold writes: TODO. A takeover that reads its log ahead: TODO s, against TODO s before. The new tests:
`a_whole_open_reads_its_log_ahead` (TODO log GETs in flight at most, TODO in all), `a_log_writer_folds_by_its_bytes_too`,
`a_snapshot_after_an_open_alone_ends_the_log_with_a_commit`, `one_off_writers_fold_the_log_now_and_then` (TODO manifests before, TODO
after). The `Catalog`-level skip (`Catalog::snapshot_taken`) is not yet tested: a memory lake is local, and a local lake writes no snapshot
where it stops (`unsnapshotted` is 0), so it needs a bucket-like store in a test.
