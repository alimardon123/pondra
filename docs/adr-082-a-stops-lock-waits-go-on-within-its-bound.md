# ADR-082: A stop's lock waits go on within its bound

**Date:** 2026-12-21 · **Status:** accepted, built · **Builds on:** ADR-079 (a stop finishes the transactions at work),
ADR-067 (transactions that wait). **Replaces:** ADR-079's rule 8, and how its sweep ends a transaction.

## Context

ADR-079 has a stop wait for the transactions at work, within `PONDRA_DRAIN_SECS` (30 s). A statement waiting for a row
lock counts as at work (`Txn.busy`). But rule 8 still ended that wait at once with 57P01, at the lock wait's first tick
after the drain began (`locks.rs`, 50 ms), or 100 ms into a follower's ask of the leader. So the stop waited for a
transaction whose statement had already failed.

The 12-21 audit's M5 traced the common case. B updates a row that A holds, and A's transaction sits idle. SIGTERM
arrives. B's wait answers 57P01 within about 100 ms, and B's transaction fails. The stop's sweep (`txn::finishing`)
then rolls A back on its first look, but too late for B. An ORM updating a hot row during a rolling upgrade loses the
very transactions ADR-079 means to keep. ADR-079's own sweep says "an idle transaction's locks never hold up one at
work", yet rule 8 undid that for the transaction that waited.

## Decision

1. **A stop lets a lock wait go on while it waits for the transactions at work.** `locks::ends_waits` ends a wait only
   when the node drains, unless a stop began (`Drain::stopping`) and its wait is still on (`Drain::waits`). The wait is
   still on within `PONDRA_DRAIN_SECS` and before a second signal. The same rule covers all three waits: a row lock on
   the leader (`wait_for`), an appender at a closed table (`enter`), and a follower's ask of the leader (`post_within`).
2. **So the waiter is granted, and its transaction finishes.** An idle holder on the stopping node is rolled back by the
   stop's sweep, and its locks are let go. A holder at work ends by itself, and a holder on another node commits or
   rolls back there. Each way, the waiter takes the row, and its COMMIT is taken as ADR-079 rule 2 says.
3. **Past the bound, the wait ends as before.** After `PONDRA_DRAIN_SECS`, or a second signal, it answers 57P01 and the
   client asks another node. Its `lock_timeout` still ends it first, with 55P03, if that comes sooner.
4. **A restart's waits still end at once.** A restart to rejoin or to follow a newer leader drains with no stop begun,
   so ADR-079 rule 5 holds: its transactions' locks are at a leader that is gone, and waiting would only hold up the
   follow.
5. **A transaction the stop rolls back is kept as ended, not forgotten.** The sweep, and a refused statement of one not
   at work (`txn::taken_in_stop`), end it where it stands, as the idle timeout does (`txn::ended_now`), and mark it
   ended by the stop. Its session's next statement, its COMMIT and its suspended portal's next Execute are told so:
   57P01, "its transaction was rolled back". Before, it was removed, so its client heard only the door's generic 57P01,
   and a portal half read went on reading from a transaction that would never commit (the 12-21 audit's L8).

## Consequences

- A stop can wait up to its bound for a waiter whose holder never ends: one idle on another node, or a deadlock with a
  node that doesn't stop. That is the bound ADR-079 already accepted for any transaction at work.
- The harness `waits` section checks the new rule: a follower told to stop lets its lock wait go on, and the waiter
  takes the row once the holder commits. That replaces ADR-079's "ends its lock waits at once" check.
- The unit test `locks::tests::a_stop_lets_a_lock_wait_go_on_within_its_bound` checks all three outcomes: a wait that
  goes on under a stop, one a restart ends, and one a second signal ends.
- The unit test `txn::tests::a_stop_rolls_back_the_open_transactions_not_at_work` checks rule 5: the one rolled back is
  kept, ended, and both its next statement's and its COMMIT's answers are 57P01, while one the idle timeout ended keeps
  its 25P03.
