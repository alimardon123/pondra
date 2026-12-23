# ADR-095: The catalog's log is written when something waits for it, else once a second

**Date:** 2026-12-23 · **Status:** accepted (Alimardon, 2026-12-23) and built · **Builds on:** ADR-009 (native first), ADR-005 (every node writes); invariants 11
and 15.

## Context

Every commit goes into the catalog's log, a file in the bucket. The store wrote the next file as soon as the last was there,
whether or not anything waited for it. On a bucket 200 ms away that is five files a second at any load above five commits a second.

In a lake of three nodes or more nothing waits for it, as a rule: a commit is acknowledged once two nodes hold it
(`Catalog::need`), 2 ms after it was made. Measured on simulated storage at 500 rows a second on three nodes
for five minutes, with the other cuts of the same change in both: 4.46 log files a second of 6.33 writes in all, about $90 a month at R2's
prices. With the decision below: 1.41 log files, 3.26 writes, $54.

## Decision

1. **The log's next file is written at once when something waits for it in the bucket** (`Kv::hurry`): a commit that no
   follower's copy acknowledges (one or two nodes, `--ack durable`), a commit its followers are more than 20 ms late for, a session
   that asked for durable acks, a table told to other engines, a member joining or leaving (`Catalog::wait_durable`).
2. **Else a second after the last** (`slate::LOG_EVERY`).
3. **A busy lake writes as before:** more than 64 commits ahead of the bucket, the log goes at once, long before the 256 at which
   acknowledgements wait for it.

## What it costs

Rows acknowledged by two nodes and not yet in the bucket are up to about 1.2 s old, where they were up to 0.4 s. They are lost only if
the leader and every follower that holds them die within that time. One node's death, the leader's included, loses nothing, as before:
the next leader collects them from the others (`replica::recover`). Whoever reads the bucket and
not a node sees a write up to a second later: `pondra sql` with no node, a lake attached from another cluster, a read-only node that no
leader streams to.
`--ack durable`, and a session's `SET ack = 'durable'`, wait for the bucket as they did.

## What was not done

- A setting for the pace: `--ack` already says what an acknowledgement promises.
- A longer pace. At one file a second the log is about a tenth of what a steady small load costs; ten seconds would save little more and
  lose ten times as much in the worst case.

## Evidence

- `sim::tests::a_write_that_waits_for_the_bucket_has_its_log_written_at_once`: a write whose followers died a moment ago is acknowledged
  within three trips to a bucket 200 ms away, not at the log's next second.
- `sim::tests::a_steady_load_of_small_writes_costs_the_bucket_few_writes`: 40 seconds of small commits make 20 to 60 log files.
- `tools/soak.py --steady` on three nodes and `sim_r2.py --trace`: the counts above, every row accounted for.
