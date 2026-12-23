# ADR-096: Every leader starts on the log alone

**Date:** 2026-12-23 · **Status:** accepted, built and measured ·
**Builds on:** ADR-094 (a one-off writer adds its file to the log), invariant 17 (terms and marks), invariant 210 (a leader's stop), invariant 485 (the catalog's snapshot and the log after it), invariant 562.

## Context

On main, on a far bucket (197 ms a write, 100 ms a read, the draft's measurements), a library's first read of a lake left cleanly waits 2.3 to 3.8 s and asks 39 to 55 requests. A server's start waits 2.8 to 6.6 s and asks 71 to 138. About 25 of those requests, 2 s, open SlateDB: its manifests, the probes for the log's end, an epoch manifest, a fence, the compacted files. A node opens the whole store before its first answer; a `pondra sql` writer no longer does (ADR-094).

ADR-094 gave a one-off writer a catalog it reads as a reader does, and a log it commits to by itself. A leader that lives can start the same way: it needs the store for its upkeep and its followers, not for its first answer.

## Decision

1. **Every leader that may go on from a proven view starts on it.** A node that may lead (`Cluster::join`), a program that writes (`Cluster::guest`) and one that leads another lake for one write (`write::deliver_body`) claim the next term through one helper, `kv::claimed`: the claim, with the view (`kv::view`) and `terms::log_left_at` read beside it, then `kv::proven`. One that follows, or writes through a leader, reads no view. A node takes the view only when it claimed the term itself. A term taken back after its own restart, a term it follows, a reader's start, and a lake that is new or unproven, open the store whole, as before.
2. **Every leader's open takes the view**: `Lake::open_as` for each leader, from `start_body`, `write::lead` and `backup.rs`. Its last steps are one function, `Lake::leave`: the snapshot, the close, and the term given back with where the log ends (`terms::step_down`), so the next writer starts light too. A leader that never opened the store holds all its snapshot writes, so the snapshot goes in beside the term's end, one round trip less. Killed between the two, it leaves the snapshot before and a longer log, which is what a reader of any lake reads.
3. **The store opens whole in three cases, and only those**:
   - the log's files passed a multiple of 32 (`crowded`, as before), so the log is folded into the store: by the upkeep of a node that lives, or by a short program as it stops, after its last commit (`Catalog::checkpoint_last`), so a lake that only programs use keeps a short log too;
   - a node follows the leader's commit stream (`Catalog::followed`, when a node of the lake opens `/cluster/log`, not a page), since followers read the store's manifests and need its flushes;
   - a `CHECKPOINT` runs on a node, which folds the catalog first (`tidy`, which waits for no compaction) and then checkpoints it.
   `Catalog::tend` runs each second beside the leader's checkpoint and snapshot ticks. Once the store is open, the log writer lets its own state go, and until then a checkpoint writes nothing: the log holds every commit, and it is short. Writes wait while the store opens (about 2 s on a far bucket, once, where every start waited for it before); reads don't. An open that fails is tried again by the next write or the next second.
4. **A node that is followed publishes the store's manifests to its followers**: `published()` is a receiver of the log writer's sender, which starts at 0 (a follower polls the bucket until the store says otherwise), and is handed to the whole store when it opens.
   What a node needs before it can follow is the nodes' key, which signs its calls. Its view reads the store alone, and a leader on the log has not written the key there. So a node that doesn't find it there moves its view ahead of the store, to the snapshot and the log after it (`Kv::ahead`), and every read is answered from that until the store's manifest has as much. A leader that changes the key opens its store for it (`users::seal_keys`), as the view would go on showing the old one.
   The leader's stream begins at its start, so what the log held before that and the store doesn't is in neither the stream nor a follower's view. A node that still lacks its leader's last commit 150 ms after it learned of it moves ahead the same way (`cluster::catch_up`), and doesn't wait for the store to open.
5. **A start's first orphan sweep comes 30 s later** (`tier::sweep_later`): it lists the lake's folders, which each short program paid for beside its first statements.
6. **What a short program waited for in turn goes side by side, or goes away.** Its row in `pondra.history` goes in beside the last look at the inbox (`history::hurry_writers`), not after it. A leader's block of row ids for rows of its own makes no commit: the counter moves in memory and goes in with the catalog's next write, whoever's (`Flush::own`, `Catalog::along`), so before or with every row that has one of its ids. A block another node asks for is still committed before it is answered, as that node may write files with it that a later leader records.
7. **A killed leader leaves no `left`**, so the next writer opens the store whole, as ADR-094 says. Nothing else changes for it.

## What was weighed

- *Opening the store in the background a few seconds after every start*: a quiet lake would then pay the store's upkeep for nothing, and a start would still race the store's open. Opening the store is now asked only where a follower or a long log needs it.
- *Serving reads from the snapshot while SlateDB opens*: two stores would be open at once, one for the reads and one for the writes, each with its own manifests and fence. The store is opened once, when it is needed.

## Consequences

Measured against a simulated bucket with 197 ms a write and 100 ms a read, each program a new process, the lake left cleanly (`Before` is the program before ADR-094 and this one):

| | Before | Now |
|---|---|---|
| A server's start and its first read | 2.8 to 2.9 s, 71 to 75 requests | 0.9 to 1.0 s, 20 requests |
| A server's start and its first INSERT | 3.1 to 3.3 s, 82 to 85 | 1.0 to 1.2 s, 21 to 24 |
| A server's start, one read and its stop | 6.6 s, 134 to 138 | 1.8 s, 26 to 27 |
| The library in a program, first read | 2.3 to 2.5 s, 39 to 41 | 1.0 s, 21 to 23 |
| The library in a program, one INSERT | 3.0 s, 62 to 65 | 1.1 s, 20 to 21 |
| The library in a program, one INSERT and its end | 6.2 to 6.4 s, 121 to 123 | 1.8 s, 27 to 28 |
| `pondra sql`, one INSERT | 4.6 to 4.7 s, 44 to 49 (ADR-094: 1.9 s, 25) | 1.3 s, 18 to 19 |

A lake whose leader was killed starts as before. A node that a second one follows opens the store then, a few seconds after its start. The sim tests for this are `a_node_starts_on_the_log_of_a_lake_left_cleanly`, `a_node_that_is_followed_opens_the_store_and_its_followers_read_every_commit`, `a_node_that_started_light_and_was_killed_loses_nothing` and `a_leader_frozen_after_its_light_start_is_passed_and_its_later_write_lands_once`.
