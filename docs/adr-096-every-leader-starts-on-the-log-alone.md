# ADR-096: Every leader starts on the log alone

**Date:** 2026-12-23 · **Status:** accepted; written, not yet built and run ·
**Builds on:** ADR-094 (a one-off writer adds its file to the log), invariant 17 (terms and marks), invariant 210 (a leader's stop), invariant 485 (the catalog's snapshot and the log after it), invariant 562.

## Context

On main, on a far bucket (197 ms a write, 100 ms a read, the draft's measurements), a library's first read of a lake left cleanly waits 2.3 to 3.8 s and asks 39 to 55 requests. A server's start waits 2.8 to 6.6 s and asks 71 to 138. About 25 of those requests, 2 s, open SlateDB: its manifests, the probes for the log's end, an epoch manifest, a fence, the compacted files. A node opens the whole store before its first answer; a `pondra sql` writer no longer does (ADR-094).

ADR-094 gave a one-off writer a catalog it reads as a reader does, and a log it commits to by itself. A leader that lives can start the same way: it needs the store for its upkeep and its followers, not for its first answer.

## Decision

1. **Every leader that may go on from a proven view starts on it.** `Cluster::join` (a node that may lead) and `Cluster::guest` (a program that writes) read the view (`kv::log_writer::view`) beside each look at the holder (`cluster::look`), and only the one that claims the term waits for it: a node that will follow drops it. Both claim the next term through one helper, `cluster::claimed`: the claim with `terms::log_left_at` beside it, then `log_writer::proven`. A node takes the view only when it claimed the term itself. A term taken back after its own restart, a term it follows, a reader's start, and a lake that is new or unproven, open the store whole, as before.
2. **Every leader's open takes the view**: `Lake::open_as` for each leader, from `start_body`, `write::lead` (a program that leads another lake for one write) and `backup.rs`. A leader's last steps are `Lake::leave` (the snapshot, then the close), and `terms::step_down` writes where its log ends, so the next writer starts light too. `backup.rs` and `write::lead` leave the same way.
3. **The store opens whole in three cases, and only those**:
   - the log's files passed a multiple of 32 (`crowded`, as before), so the log is folded into the store;
   - a node follows the leader's commit stream (`Catalog::followed`, when a node of the lake opens `/cluster/log`, not a page), since followers read the store's manifests and need its flushes;
   - a `CHECKPOINT` runs on a node, which folds the catalog first (`tidy`, which waits for no compaction) and then checkpoints it.
   `Catalog::tend` runs each second beside the leader's checkpoint and snapshot ticks. Once the store is open, the log writer lets its own state go, and until then a checkpoint writes nothing: the log holds every commit, and it is short. Writes wait while the store opens (about 2 s on a far bucket, once, where every start waited for it before); reads don't. An open that fails is tried again by the next write or the next second.
4. **A node that is followed publishes the store's manifests to its followers**: `published()` is a receiver of the log writer's sender, which starts at 0 (a follower polls the bucket until the store says otherwise), and is handed to the whole store when it opens.
5. **A start's first orphan sweep comes 30 s later** (`tier::sweep_later`): it lists the lake's folders, which each short program paid for beside its first statements.
6. **A killed leader leaves no `left`**, so the next writer opens the store whole, as ADR-094 says. Nothing else changes for it.

## What was weighed

- *Opening the store in the background a few seconds after every start*: a quiet lake would then pay the store's upkeep for nothing, and a start would still race the store's open. Opening the store is now asked only where a follower or a long log needs it.
- *Serving reads from the snapshot while SlateDB opens*: two stores would be open at once, one for the reads and one for the writes, each with its own manifests and fence. The store is opened once, when it is needed.

## Consequences (expected, not yet measured)

A node's start on a lake left cleanly asks about the calls of a one-off write (ADR-094: about 20 requests and 1.2 to 1.4 s on a far bucket) rather than 39 to 138 requests and 2.3 to 6.6 s. A node that a second one follows opens the store then, a few seconds after its start. A node that will follow asks up to three requests for a view it drops, and waits for none of them. The sim tests for this are `a_node_starts_on_the_log_of_a_lake_left_cleanly`, `a_node_that_is_followed_opens_the_store_and_its_followers_read_every_commit`, `a_node_that_started_light_and_was_killed_loses_nothing` and `a_leader_frozen_after_its_light_start_is_passed_and_its_later_write_lands_once`.
