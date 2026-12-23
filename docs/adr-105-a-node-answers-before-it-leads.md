# ADR-105: A node answers before it leads

**Date:** 2026-12-23 · **Status:** accepted, built and measured ·
**Builds on:** ADR-096 (every leader starts on the log), ADR-098 (a one-off write takes no term), invariant 17 (terms and marks).

## Context

After ADR-096 a server or a library that opens a lake nobody leads answers its first read in 0.9 to 1.0 s, with 20 to 23 requests on a far bucket (197 ms a write, 100 ms a read). A program that ends after it pays 0.8 s and 6 requests more to give its term back. `pondra sql` answers the same read in 0.38 s with 8 requests, because it never leads. A program that opens a lake, asks one question and ends does the same work in every form, so it should cost the same in every form.

## Decision

1. **A node that finds nobody leading, and the lake left whole, answers from ADR-098's look and claims its term later** (`cluster::join`, `node/late.rs`). Until then it carries no number of its own: `Cluster::leader()` is the term that was left, with this node's address. The claim alone sets the term it leads. (Two nodes in the gap that both called themselves `n + 1` would mark, end and answer for each other's term.)
2. **It claims** (`Unled::lead`) at 5 s of life, at the second file it writes, once its reads have waited 0.2 s in all for nothing but their look (point 4), as soon as it has a door for others, and for whatever needs a leader: a transaction, DDL, a script, a CHECKPOINT, an export, any request that writes other than one statement of rows. A server has a door for others from the start, so it claims right after its look, beside its first answers. A library has none until `serve()`. (A connection that closes says so, `DELETE /sessions/{id}`: that needs no leader, since what the session made did.) One rule for every form (`host_only`, `statement::leads_first`, `late::before`).
3. **Two gates, so that no part has to remember.** The log writer sends one file with no term, and claims before the next (`Unled::before_a_file`): a path nobody thought of claims instead of writing without a term. What a leader starts (its marks, its loops, the inbox, its own first file) is begun by the claim, as one block (`late::lead`). Until then the bucket sees GET, HEAD and LIST only.
4. **A read asks one HEAD beside its work: is the log's next file there?** Absent, and the look is under 40 s old by both of the machine's clocks: nobody has answered a write since the look, so the read is current. There: the lake was written since, and the node starts again in place. No byte of an answer goes out before that HEAD has answered. (Past the collector's minute, a file written, folded and deleted is absent too, so an older look claims first.)
5. **The first write goes out as ADR-098's one file**, through the log writer's one queue. A claim waits until that file has landed, then asks whether the number after it is free. So the claim's own first file and that write are never two creates of one number.
6. **Everything under `/cluster/` waits for the claim to be won**: a follower must not be told a term that this node then loses. The Postgres, Kafka and Flight doors take connections from then on.
7. **A claim that is lost starts the node again in place**, as a leader that was passed does, and that start claims as before this ADR, so two programs that take turns can't start each other again for ever. A statement caught by it is answered 57P03, on which every client asks again: one that wrote says its job id, as at any restart.
8. **A close before the claim gives nothing back.** The history's line of a read waits for the first write or the claim, and is let go when neither comes, as `pondra sql`'s is.

Anything else claims as it starts: a killed leader, an older release's `left`, a list of members that isn't empty, something in the inbox, the store's upkeep due, a local folder, a node that follows or takes over, and every start in place after the first.

## What was weighed

- *A library that never leads*: a program that writes in a loop would send each write through a look of its own, and nobody would fold its log or run its tasks.
- *Claiming beside the first answer in every form*: 3 writes and 0.8 s of a program that reads once and ends, for a term nobody used.
- *Reading again on a new look instead of starting again* (point 4): the catalog in memory, its caches and a statement's plan would each need to move to the new view at once. A start does that already, and it happens once in a node's life at most.

## Consequences

A program that opens a lake, reads and ends writes nothing to the bucket. One that writes one row writes one file. A server claims beside its first answers, not before them. In its first five seconds a health check waits for point 4's HEAD as any request does: about one round trip to the bucket.

Not covered: a lake in a folder on disk, where a claim costs no round trip, and what ADR-098 doesn't cover.

## Numbers

12-23, one machine, a simulated bucket (197 ms a write, 100 ms a read), medians of three; before is ADR-098 without this.

| First answer, nobody leading | before | after |
|---|---|---|
| The library, a read | 1.05 s, 21 requests | 0.51 s, 13 requests |
| The library, a one-row INSERT | 1.06 s, 22 requests | 0.53 s, 13 requests |
| A server, a read | 1.02 s, 24 requests | 0.51 s, 15 requests |
| A server, a one-row INSERT | 1.10 s, 26 requests | 0.61 s, 17 requests |
