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

NUMBERS
