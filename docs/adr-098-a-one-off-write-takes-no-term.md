# ADR-098: A one-off write takes no term

**Date:** 2026-12-23 · **Status:** accepted, written and measured ·
**Builds on:** ADR-094 (a one-off writer adds its file to the log), ADR-096 (every leader starts on the log), invariant 17 (terms and marks), invariant 562.

## Context

After ADR-094 and ADR-096, a one-row INSERT with no node running takes 18 to 19 requests and 1.28 s on a far bucket (197 ms a write, 100 ms a read). 0.2 s of that writes the row. The rest claims a term, marks it, looks at the inbox, writes the history's line after the row, and gives the term back.

The log's own create condition already decides who writes next: a log file is created only if its number is free. So a term adds nothing to a write that is one file and gone. Below, `e` is the last log file the writer's view saw.

## Decision

1. **One look, two round trips** (`cluster::alone`). First, all at once: the leadership records (`cluster/`, one listing: the newest term `n`, and whether `cluster/left/{n}` is there), the snapshots, the log's files, the inbox and a torn move's mark. Then the newest snapshot, the log's files after it, where `left/{n}` says the log ends, and whether term `n + 1` is still nobody's. That last question goes out only once the snapshots and the log are both listed: a leader claims before it writes any, so one whose file or snapshot is in the view is always seen.
2. **No claim where the lake was left whole**: `left/{n}` holds its log's end, the view ends at or after it, `n` is still the newest term, the inbox is empty, and the store's upkeep is not due (the next file does not take the log past a multiple of 32). The lake is in a bucket: a folder on disk gains nothing by it. Anything else claims as before: a killed leader, an older release's empty `left`, a script, a DDL statement, a CHECKPOINT, and a third try after two lost races, so a writer among many always gets its turn.
3. **All that a program of one statement commits goes out in one log file** (`Catalog::answer_staged`). Its commits are answered as the staged database takes them, and its log is written when somebody waits for the bucket (`wait_durable`) and not before. So the row, its ids and its line in `pondra.history` are one create: all in, or none. `Node::finish` waits for it before anything prints, as it always did. A program of one statement that claims does the same, and waits for each commit again before it answers the inbox. A script is not such a program: something may leave the lake between two of its statements.
4. **A lost race starts over.** The file is `e + 1`, created only if absent. When it is another writer's, nothing of this statement is in, and it runs again with the same job id, by the way a fenced writer always has (`write::start_over`). A create sent again after a lost answer meets itself, as ADR-094 says.
5. **A leader that lives answers nobody until a file of its own is in the log** (`Catalog::begin`): an empty commit sent beside the rest of its start, and waited for before its doors open. A one-off writer may have looked just before the claim and still be on its way with `e + 1`. One of the two is refused: the writer, which starts over and goes through the leader, or the leader, which starts again and reads the row. A leader that opens the store whole has SlateDB's own fence there.
6. **A file goes out only while the look is young** (`unled.rs`, asked by the staged store at each log file). The collector deletes a log file once it is a minute old and folded, so a writer that slept could create a number that was already another's, and its row would be hidden. The time is counted from before the look's first request, on two clocks of the machine, one that stops while the machine sleeps and one that may be set back; the later one counts. Past 40 s the writer claims term `n + 1` before it sends its file. A claim that succeeds proves that nobody led since, so nothing was folded or deleted, and it goes on as a writer that leads. When the answer to its file comes after 50 s, the statement runs again with the same job id, which finds whether its row is in. On a bucket no setting takes a log file's age under a minute. A writer that holds a term asks the same of its first file, whose number may be a one-off writer's that looked just before the claim: once its look is 40 s old it sends the file, and believes its answer, only while its term is the newest. Later numbers of its log are taken by a leader's fence alone, which stays.
7. **A statement that runs longer than 5 s claims the next term after all**, and puts an empty commit in the log as point 5 does. Otherwise short writes beside it would refuse a long one's file at its end, and cost it all its work.
8. **`kv::proven` takes a view that ends at or after `left`**, by the order of point 1: what follows `left` is whole files of writers with no term.
9. **A writer that finds 8 files or more after the newest snapshot writes one of its view**, marked `e`, beside its own work. It is true whatever becomes of the write. So a read lays about ten small files over a snapshot at most, on a lake that only programs use. They cost it no round trip: every reader lists the log beside the snapshots (`kv::slate::log_files`), and then reads the snapshot and the files after it at once. A log of more than 1,000 files is listed again, past the snapshot's mark.
10. **The bucket's clock is read from an answer's date** (`net::BucketTime`, `terms::log_left_at_by`). A claim reads it from its record's stamp, and this writer claims nothing. The catalog's store refuses a clock behind its last writer's, so a machine whose clock is a minute off must know. A bucket whose answers carry no date claims.

## What was weighed

- *Files sent side by side, one a commit*: `e + 1` refused and `e + 2` in would lay a commit over a state that never was. One file has no such case.
- *Looking at the terms after the write, instead of point 5*: 0.1 s on every one-off write, to spare a leader's start one write beside others.
- *A snapshot marked with the writer's own file*: a lost race would leave a snapshot that hides the other writer's row.
- *A stamp written to read the bucket's clock*: one write and one read more on every INSERT. The date is in every answer already.

## Measured

On the simulated bucket (197 ms a write, 100 ms a read), medians of three, main with ADR-096 against this change:

| | before | after |
|---|---|---|
| `pondra sql`, a one-row INSERT | 1.28 s, 18 requests (6 writes) | 0.48 s, 10 to 13 requests (1 write) |
| `pondra sql`, count(*) of 1,000,000 rows | 0.28 s, 7 | 0.27 s, 5 |
| `pondra sql`, a read after a few one-row INSERTs | 0.39 s, 8 | 0.39 s, 9 to 11 (one a log file since the snapshot, at once) |
| a server's first answer | 0.90 s, 20 | 0.88 to 0.98 s, 19 to 22 |
| a second server started with a lake's first one | 5.35 s | 1.32 s |
| `pondra sql`, a read beside a server that started a moment ago | 5.11 s | 1.73 s |

## Consequences

A one-row INSERT over a lake that was left whole makes one write and about ten reads and lists. Writers beside each other race for a number: a loser runs again, and claims at its third try. The history's line of a statement whose race was lost is the one of the run that won.

Not covered: a virtual machine that is paused with both of its clocks stopped, for longer than the collector's minute, between its look and its file. An old fence (an empty log file) is never collected; each leader that opens the store whole leaves one, as before.
