# ADR-115: `pondra sql` beside a running server

**Date:** 2026-12-24 · **Status:** built · **Builds on:** ADR-094 and ADR-098 (one statement by the log), ADR-106 (a reader follows the log), ADR-111 (a snapshot under load)

## Context

With no server running, `pondra sql` reads the catalog's snapshot and its log, about half a second at 197 ms a write and 100 ms a read. Beside a server it still opened the store's own files, about 25
requests, mostly one after another, to follow the server's stream from there. Then it waited, before it ended, for the server to commit its line of the history. Measured the same way:

- a read: 1.60 s, 53 requests; under four writers 2.14 s;
- an INSERT of one row: 1.75 s, 32 requests; under four writers 2.73 s.

## Decision

1. **A guest beside a server opens the lake as every other short program does**: from the newest snapshot and the log after it (`snapshot::opened`). That view can now move on (`log_reader::over`): by a look when asked
   (`Kv::ahead`), or by itself (`Kv::poll`). A guest follows the log from there (`Catalog::follow`) and takes the server's stream as before. Where there is no snapshot and no whole log, SlateDB's reader opens the
   store as before.
2. **What was opened beside the look for a server is kept** (`Beside::keep`): it was thrown away once a server was found.
3. **Nobody waits for a guest's own lines.** A guest that stops sends its history and audit lines to its server as `later` (`Flush::later`, `Kept::leaving`): the server answers once they are queued. They were
   never waited for by a statement's answer, only by the program's end. A user's rows are never sent so: a flush with one row for another table waits for its commit (`later_ok`).
4. **The block of row ids those lines need is asked for beside the statement** (`log::ids` for no rows), not after it, and rows that come before its answer wait for that one, where they asked
   for a block of their own.

## What was weighed

- *Send the lines and hang up*: the server may not have read them yet, and a proxy between may drop them.
- *Let the server write the guest's history line*: it hears the statement only where it runs it, and a read runs in the guest.
- *A server from before this ignores `later`* and answers after its commit, as it did: nothing breaks in a rolling upgrade.

## What can be lost

A server killed in the moment between queueing a line and its commit loses that line: the same moment in which it loses its own statements' lines, which it writes in batches a moment later.

## Consequences

- `pondra sql` beside a running server (197 ms a write, 100 ms a read, simulated; the median of five, the requests of the server and the statement together):

  | | Before | After |
  |---|---|---|
  | a read, idle server | 1.60 s, 53 requests | 0.49 s, 24 requests |
  | an INSERT of one row, idle server | 1.75 s, 32 requests | 0.93 s, 33 requests |
  | a read, server under four writers | 2.14 s | 0.58 s |
  | an INSERT of one row, server under four writers | 2.73 s | 1.36 s |

- What is left of the INSERT: 0.2 s to look for a server, 0.2 s to read the catalog after it (read once beside the look too, and dropped: on the list for later), a commit for its block of row ids and its own.
- Tests: `a_guest_beside_a_leader_reads_its_snapshot_and_log_not_the_stores_files`, `a_guests_own_lines_go_to_its_leader_and_it_ends_without_waiting_for_them`,
  `the_snapshots_reader_moves_on_by_ahead_and_by_its_task_once_polled`, `a_leaving_nodes_own_lines_are_let_go_once_queued_and_a_users_rows_wait_for_their_commit`,
  `rows_wait_for_the_block_of_ids_already_asked_for`.
