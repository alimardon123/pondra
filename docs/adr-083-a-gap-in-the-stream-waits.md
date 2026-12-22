# ADR-083: A gap in the commit stream waits

**Date:** 2026-12-22 · **Status:** accepted, built · **Builds on:** ADR-005 (every node reads and writes), ADR-007 (the
catalog in memory). **Replaces:** ADR-007's "After a gap in the stream, the copy is dropped", and ADR-005's rule for a gap.

## Context

A follower holds the whole catalog in memory and lays the leader's commits over it as they are streamed. Commits can miss
it: its stream was cut for longer than the leader keeps them to send again (30 s, 64 MB), or a leader died and a new one
at the same address goes on after commits this node was never told of. The rule was to drop the copy at once and read the
node's own view of the bucket, which has only what the leader last flushed: up to five seconds old, more on a busy bucket.

So a node that had answered with a commit answered without it a moment later. CI's `resilience restart` saw it on 12-21: a
writer's rows up to batch 714, then up to 707, from the same node 0.3 s apart. Nothing was lost, and three seconds later
all of it was there. But a dashboard's count went down, and a client that had read a row then didn't find it. While the
stream is down, the same node's reads rightly stay where the stream left them.

## Decision

1. **At a gap a node's reads stay where they are.** The commit past the gap isn't laid. It waits with those after it, in
   order (`Overlay::past`), and reads go on from what the node holds, as while its stream is down.
2. **The change-over is one step.** Once the node's own view has every missing commit, the view takes the place of the
   copy, and what waited is laid over it, all under the lock that every read takes (`Catalog::pass_gap`). A view that has
   the missing commits has everything the stream brought before them, so no read sees less than one before it.
3. **A read asks what the node holds and reads it under one hold of that lock** (`Catalog::from_memory`). Before, it asked
   first, and a change-over between the two made a table look missing.
4. **What waits is bounded:** 64 MB, as the leader's own store of recent commits. Past that it is let go, and the gap grows
   to the commit let go. A second gap does the same: the view has to pass both.
5. **The copy isn't loaded again while a gap is open**, nor from a view older than one a read has already seen.
6. **A leader has no gaps.** Its commits are its own, and their numbers may jump: a branch's go on after its base's.

## Consequences

- A follower that missed commits is behind for up to one flush of the leader, about five seconds, where before it was
  behind by the same time and went back first. No door promises a bound on how far behind a follower's reads are.
- A statement that must read a commit waits for it by name (`write::holds`, a client's own write), and asks the view at
  once rather than at the next refresh, so it goes on as soon as the view has it.
- It holds as long as a commit's number means one commit in every term. A new leader that starts without commits its
  followers have ("recovering without {peer}" in its log) breaks that, as it always has: there the lake itself went back.
- `a_gap_in_the_stream_takes_no_read_back` steps through one gap, a second one, one the view has passed already, and one
  past the bound. `reads_go_forward_through_every_gap` reads beside 120 commits with 24 gaps in them. Invariant 499.
