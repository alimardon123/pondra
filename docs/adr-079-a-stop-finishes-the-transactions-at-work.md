# ADR-079: A stop finishes the transactions at work

**Date:** 2026-12-20 · **Status:** accepted, built for the Postgres and HTTP doors (pieces A and B); Flight SQL's calls stay
refused · **Builds on:** ADR-039 §6 (a node drains before it stops), ADR-067 (transactions)

## Context

ADR-039 promises that a stop drops nothing. Its drain waits for the requests in flight, and a Postgres statement counts
as one. But a transaction is more than its statement: a client sends `BEGIN`, a write, then `COMMIT` as three messages.
A node told to stop answered every new statement 57P01, including one inside a transaction that was open before the stop.
So `BEGIN; INSERT ...; <SIGTERM>; COMMIT` lost the transaction: its COMMIT got 57P01. Postgres's fast shutdown does the
same. A rolling upgrade under an ORM (every save is BEGIN, a write, COMMIT) lost the few transactions open at the signal
(audit 12-20, L8).

## Decision

1. **A stop's drain also waits for the transactions at work**, within the same `PONDRA_DRAIN_SECS` (30) bound
   (`drain.rs`, rule 3, and `drain::drain`). A transaction is at work when it is open, and one of these holds:
   - a statement of its own is running (`Txn.busy`, a wait for a row lock included);
   - its session is answering its client (the door's message in progress, `book.talking`);
   - its last statement ended less than `WORKING` ago (`Txn.used`).
2. **A statement of a transaction at work is taken** through the Postgres and HTTP doors while the stop waits
   (`txn::taken_in_stop`, asked by `pg.rs` and `server.rs`'s `guard`). The transaction ends there: committed, or rolled
   back by its client. The statement is counted by the drain until it ends, so the stop waits for it.
3. **`WORKING` is 1 s.** An application's next statement in its transaction comes within milliseconds. A longer quiet
   is an idle transaction, which the stop does not wait for.
4. **An idle transaction is rolled back at the stop.** Its next statement gets 57P01, and the transaction is rolled back
   then, its row locks let go, as Postgres's fast shutdown does it. BEGIN, and any statement outside a transaction, stay
   refused with 57P01.
5. **Only a stop waits.** A restart to rejoin the cluster (`drain::rejoin`) or to follow a newer leader
   (`cluster.rs`) does not. Its transactions' locks are at a leader that is gone, so their COMMIT can't land anyway, and
   waiting would only hold up the follow.
6. **The bound is the same.** Past `PONDRA_DRAIN_SECS`, or after a second signal, nothing more is taken (`Drain::waits`): the row locks are let go,
   and the leader checkpoints and gives up its term, as before.
7. **A lake move waits too.** `Node::drain` also runs before a lake moves (`node/kept.rs`), so a move waits for the
   transactions at work as a stop does.
8. **A taken statement that waits for a row lock still gets 57P01** (`locks.rs`), as before: the lock's holder has to
   end first, and the stop cannot wait for it past the bound.

## Consequences

- A rolling upgrade keeps the transactions its clients were in when the signal came, when they finish within the bound
  (`upgrade_check.py`'s drain part shows it: a transaction at work ends with its COMMIT committed, and one left idle is
  answered 57P01 and rolled back).
- A stop can last up to 1 s longer than before when a client is between two statements of a transaction, and no longer
  than the bound.
- A transaction left idle when the stop came is rolled back at the stop. Its client finds out at its next statement, as
  with Postgres's fast shutdown.
- The idle limit (`PONDRA_TXN_IDLE_SECS`, a session's `idle_in_transaction_session_timeout`) counts from the end of
  the answer, not the end of the statement: the talking mark's drop sets `Txn.used` under the lock that clears it. That
  is Postgres's meaning, which counts from ReadyForQuery.

## Piece B: HTTP, and the doors that refuse

- The HTTP door takes a `/sql` request naming an `x-pondra-session` whose transaction is at work, while the stop waits.
  It is decided after the sign-in (`server.rs`'s `guard`), the session's talking mark taken first, and its count is held
  until the body is written. Every other request is refused as before.
- Flight SQL's calls stay refused: the transaction they name is in the body, read after the gate. A stop rolls such a
  transaction back by the sweep below, within `WORKING` of its last call.
- The sweep: while the stop waits, every open transaction not at work is rolled back at each look, its row locks let go
  (`txn::finishing`), so an idle transaction's locks never hold up one at work.
- A taken Postgres statement's count is held until its message's answer is written (`on_query`, `on_sync`). After a
  simple query's error, pgwire writes the answer just after `on_query` returns, in microseconds: nothing needs to cover it.

## Not yet

- The node's new-connection refusal is unchanged: a new connection has no transaction.
