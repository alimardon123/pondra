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
4. **The block of row ids those lines need is asked for beside the statement** (`log::ids` for no rows), not after it, and rows that come before its answer wait for that one (`Ids::first`)
   where they asked for a block of their own.

## What was weighed

- *Send the lines and hang up*: the server may not have read them yet, and a proxy between may drop them.
- *Let the server write the guest's history line*: it hears the statement only where it runs it, and a read runs in the guest.
- *A server from before this ignores `later`* and answers after its commit, as it did: nothing breaks in a rolling upgrade.

## What can be lost

A server killed in the moment between queueing a line and its commit loses that line: the same moment in which it loses its own statements' lines, which it writes in batches a moment later.

## Consequences

NUMBERS
