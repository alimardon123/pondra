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
   covers every statement of an app and most batches of a stream. A bigger write waits at the line, as before.
2. **A big append waits before it takes the lake's lock** (`Sequencer::paced`), where it must take it (its table has a UNIQUE, or a view joins
   it). The sequencer's own pause can't stop a write that holds the lock, so until now only tiering's hold of the lock stopped such a load,
   and every other writer with it.
3. **Tiering takes the lock for its folds only past the small writes' line** (`Sequencer::behind`). Before that they run outside it.

So the log holds a quarter more rows at the most, and only while small writes alone outrun tiering. A load's own peak is what it was.

## What stays

- Small writes that outrun tiering for long wait at their own line, as all writes did.
- A small append queued behind a big one that waits goes on when that one does: the sequencer keeps one queue, and a node one turn for
  the appends that take the lock. Small writes beside a running load may still wait for a fold.

## Considered

- **A lower line for loads** instead of a higher one for small writes: the memory bound stays the same, but the load is 10 to 15%
  slower at 8 million than at 10 (SF10 on four cores, one run each: 53.8 against 47.7 s).
- **Small writes overtake the big ones in the queue.** A DDL's hold and a REPEATABLE READ snapshot rely on the queue's order
  (`Sequencer::barrier`), so it needs more care than this.
