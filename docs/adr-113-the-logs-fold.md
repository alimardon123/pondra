# ADR-113: the log's fold, seldom, quick, and a quick write after it

**Date:** 2026-12-24 · **Status:** accepted, built and measured · **Builds on:** ADR-094 (a one-off writer adds to the log), ADR-096 (every leader starts on the
log alone), ADR-111 (a snapshot under load)

## Context

A `pondra sql "INSERT …"` with no node running adds one file to the catalog's log. Every 32 files, the program that passed the multiple opened SlateDB's whole store as it ended, to fold
the log into it. With 170 ms a write and 110 ms a read, an INSERT took 0.5 s, the one that folded 6.3 to 7.7 s (121 to 142 requests), and the one after it 3.8 s (52): it opened the whole store too, only because the
log's last file was then the store's fence, which is empty, and a writer goes on from the log's last commit (its sequence number).

## Decision

1. **The log folds at 256 files, or once one writer put 4 MB of it** (`log_writer::FOLD`, `FOLD_BYTES`), in short programs and in servers that lead on the log. A read is as quick with a long log: it
   reads the newest snapshot and the few files after it. The bytes are for a server under big commits, whose log is held in memory until the fold and replayed after a crash.
   They count one writer's own files: 256 short programs that each commit the most a commit holds inside (1 MB of rows) leave 256 MB for the next fold to replay, once.
2. **The log is read ahead of SlateDB's replay** (`WholeWal::read_ahead`), 32 files at once, where the replay asks for four: from the first file whose size the open asks for, which is where the replay
   begins, 16 MB at most. While the open runs, a file read so says its own size; after it, the bucket says every size again. It holds for every whole open: a fold, a new leader's after a crash, a reader's.
3. **A clean stop leaves a log that ends with a commit.** A store that takes a snapshot while its log ends with its own fence first writes the last commit's record again, as it is (`Writer::snapshot`): no
   commit number is taken, and a reader sees no change. A leader whose log has a file since its last snapshot takes another, though no commit came (`Catalog::snapshot_taken`).
4. **The fold waits for nothing it doesn't need.** It starts no compactor while level 0 is short (`Writer::compact`), its close flushes the log alone, as what the store took since its checkpoint is in the log's last file
   (`Writer::close`), and the collector's deletes, which SlateDB asks for one by one, go out as one request once it is through (`WholeWal::hold_deletes`).

## What was weighed

- *A fold in a program of its own*, left running after the statement: a container or a cron job ends with its first process.
- *The collector keeps the log's last commit*: a rule for one reader's sake, and the lakes of today have lost theirs. Such a lake pays one more whole open, once.
- *Never fold*: every read lists the log, and a list of more than 1,000 files is two requests, one after the other.
- *32 files for servers, 256 for short programs*: two numbers for one thing, and a Python script that lives two seconds is both.
- *Write the record again as the store opens*: 0.3 s less, once in 256 writes, and a second place that knows the rule.

## Consequences

- One-row INSERTs by `pondra sql`, one after another, no server running (197 ms a write, 100 ms a read, simulated):

  | | Before | After |
  |---|---|---|
  | an INSERT | 0.50 s, 9-10 requests | 0.50 s, 9-10 requests |
  | the one that folds | 6.3-7.7 s, once in 32 files | 7.1 s, 325 requests, once in 256 |
  | the one after it | 3.8 s | 0.50 s |
  | 256 of them, about | 210 s | 135 s |

- Of the fold's 7.1 s, the store's open is 2.3 s (256 files read in 0.6 s of it), its fence and its flush 1.4 s, the collector 1.8 s (18 requests one after another; the 200 files it takes go in one), the snapshot 0.8 s, the close 0.4 s.
  The first shape of it, with none of the cuts of point 4, took 8.2 s. What is left to cut is on the list for later: the collector's four kinds of file side by side, and beside the snapshot.
- Tests: `one_off_writers_fold_the_log_now_and_then`, `a_short_program_folds_a_long_log_as_it_stops`, `a_store_opened_since_the_last_snapshot_leaves_a_log_that_ends_with_a_commit`,
  `a_leader_that_opened_its_store_for_a_follower_leaves_a_commit_at_the_logs_end`.
