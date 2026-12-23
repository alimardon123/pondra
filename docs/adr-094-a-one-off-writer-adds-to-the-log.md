# ADR-094: A one-off writer adds its file to the catalog's log, and opens no store

**Date:** 2026-12-23 · **Status:** accepted and built ·
**Builds on:** invariant 17 (terms and marks), invariant 210 (a leader's stop), invariant 485 (the catalog's snapshot and the log after it).

## Context

`pondra sql` with an INSERT, and no node running, waited 29 times in a row on a far bucket: 4.4 to 4.7 s and 43 to 49 requests (100 ms a read, 197 ms a
write). 16 waits open the catalog's store (SlateDB): its manifests, 8 probes for its log's end, an epoch manifest, a fence file, the
manifest again twice, its compacted files; 10 close it. The statement itself is 3. All of that is for a writer that lives; one that writes once
needs the state, and one conditional write.

## Decision

A one-off writer (a guest that leads: `Guest::Writes`) keeps its catalog so (`kv::slate::log_writer`):

1. **It reads the state as a reader does** (`view`): the newest snapshot and the log after its mark, beside its claim of the lake (never where another holds it). It then has the records, the number of the log's
   last file, `last`, and the bytes of the last one that holds a commit, `seed`.
2. **It takes the lake over cleanly or not at all.** A leader that stops and whose catalog closed whole writes into its `cluster/left/{n}` the number its log ends at (`terms::step_down`): nothing of its term, or of one before,
   can come after that file. A one-off writer goes on from its view only when it ends at that number (`proven`; asked beside the listing its claim makes; a view read a moment too early is read again).
   Otherwise (the leader was killed, didn't close in its time, or is of an older release, whose `left` is empty; no snapshot, a gap, a long log) it opens the store whole, as before. So a leader that may still
   write (cut off, asleep) meets a store's own fence on its next number: an empty file, which our collector never takes (`slate::collector`). A commit of ours there would be collected a minute after a fold, and a leader that came back would then write that number again,
   be told it is durable, and lose it.
3. **It commits by the log alone**: the log's file `last + 1`, written if absent, and so on. No epoch manifest and no fence. Whoever writes next finds our term: with our `left`, we write no more; without it,
   it opens whole, and its fence takes our next number (we are refused: `write::start_over` runs the statement again under its job, as for any fenced writer) or the one after ours (it replays ours).
4. **SlateDB writes the file**, so its form, its sequence numbers and its clock are SlateDB's: a `Db` over a store in memory (`Staged`), made after the claim from the view that was proven, whose log holds `seed`
   as its first file. It replays that one, so its numbers follow the lake's. Its fence, manifests and flushes stay in memory. A log file it writes from then on goes to the lake as its number and a fixed
   offset, with the same condition and attributes, and its GETs and HEADs go there too (so a write whose answer was lost is recognised by its put id).
5. **At the end** it writes the snapshot (its records, marked with its last file; the old ones go beside it), then `left`. No flush: the log holds everything.
6. **Now and then it opens the store whole**: a one-off writer whose files pass a multiple of 32, or that runs `CHECKPOINT`, changes to the whole store for good when its last steps ask for it (`Kv::compact`), which
   replays, flushes, compacts and collects. So a whole open replays a few dozen files at most.

## What was weighed
- *Answering SlateDB's open from one look at the bucket*: 16 waits become about 9, for a page of rules on what memory may answer; the epoch, the fence, the flush and the close stay.
- *Writing the log file ourselves*: SlateDB's encoder isn't public, and its form would then live twice.
- *`left` as it was (empty) and a listing that finds nothing after `last`*: older releases write `left` even when their catalog didn't close in time.
- *A proof by time* (list again when the last look is old): unsound where the collector's age is set low, or a machine slept.
- *No term claim*: two writers at once would both run their statements and one again; waiting is cheaper, and nodes know the claim.

## Consequences (expected)
About 20 requests and 1.2 to 1.4 s where it was 43 to 49 and 4.4 to 4.7 s. After a crash the first writer opens whole, as before. Older releases read and replay the files as any other.
