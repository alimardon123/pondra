# ADR-119: a small write goes past the line a load waits at

**Date:** 2026-12-24 · **Status:** accepted, built · **Builds on:** ADR-089 (a load never waits for its files), invariant 283
(backpressure pauses commits only while tiering can run)

## Context

Rows wait in the log until a tiering round writes them to files. Past `--backlog` of them (10 million) every write waited, so that a load
slows to what tiering sustains and memory stays bounded. There was one line for all writes. A load that sends faster than tiering folds
runs along that line, and ends with the log nearly full.

The 100 GB comparison with Feldera met it (`tools/bench/ivm_batches.py`, 8 cores, 12-24): 76 million rows loaded, then ten changes of
77,000 rows, a join view kept beside them. Nine of the changes took 0.27 to 1.45 s and the tenth 3.05 s, with four more seconds of CPU than
the others. The line explains it: a change that crosses it finds tiering taking the lake's lock for its folds, and an append that needs the
lock for its view waits for the files of the load's last rows. An app that writes a row a moment after a load waits the same.

## Decision

1. **A small write's line is a quarter further** (`log::line`). Small is a hundredth of `--backlog` or fewer rows: 100,000 by default, which
   covers every statement of an app and most batches of a stream. A bigger write waits at the line, as before, and so do the small ones
   queued beside it: the queue keeps its order.
2. **A big append waits before it takes the lake's lock** (`Sequencer::paced`), where it must take it (its table has a UNIQUE, or a view looks
   its rows up). The sequencer's own pause can't stop a write that holds the lock, so until now only tiering's hold of the lock stopped such a load,
   and every other writer with it.
3. **Tiering takes the lock for its folds only past the small writes' line** (`Sequencer::behind`). Before that they run outside it.

So a load alone holds in the log what it did. A quarter more waits there where small writes outrun tiering, or where big writes run beside
others that take the lock (an UPDATE, a COMMIT, a view run again): while one holds it the pause lets every write by, as it must, and
tiering's own hold used to stand in the way of that.

## The count itself

The line is held against a count of the rows waiting in the log (`Lake::backlog`), which went up with each commit and down with each fold.
A table dropped with PURGE, and a view dropped or made again, left the rows no fold had taken counted for good: a lake that makes and drops
staging tables all day came nearer the line with each, until every write waited for a fold that never came, and only a restart counted
again. Each tiering round reads what every table there is has waiting, so it now sets the count right (`log::Backlog::passed`, invariant
577): once a second while writes wait.

## What stays

- Small writes that outrun tiering for long wait at their own line, as all writes did.
- Small writes beside a running load may still wait for a fold, as they share the load's queue (the sequencer's, and a node's turn for the
  appends that take the lock).

## Considered

- **A lower line for loads** instead of a higher one for small writes: the memory bound stays the same, but the load is 10 to 15%
  slower at 8 million than at 10 (SF10 on four cores, one run each: 53.8 against 47.7 s).
- **Small writes overtake the big ones in the queue.** A DDL's hold and a REPEATABLE READ snapshot rely on the queue's order
  (`Sequencer::barrier`), so it needs more care than this.
