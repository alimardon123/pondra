# ADR-120: a view far behind catches up in steps

**Date:** 2026-12-24 · **Status:** accepted, built · **Builds on:** ADR-073 (a match view's steps), ADR-101 (what a view's run keeps in
memory), ADR-112 (folds a slice at a time)

## Context

A view that runs again takes in what came since its last run, and holds it. While a load goes on beside many views, a run waits its turn,
and more comes meanwhile: Nexmark's 20 queries at once on four cores held 8.2 GB at 60 million events, 3.3 to 4.7 GB of it most of the time.
Two runs made the rest. A session view (Q11) held every column of every event it cut into sessions; and a view of each key's first row (Q18,
each bidder's latest bid on an auction) held the new rows whole, then the first of each key, then what it wrote.

A `MATCH_RECOGNIZE` view never did: it goes in steps of about so many rows, each decided up to a time (`time_steps.rs`).

## Decision

A run far behind goes in steps, and each step is a commit with the view's own mark, as a run of its own would be. What a view shows between
two steps is its answer as of an earlier commit, as it always is between two runs.

1. **Session views** go in steps of about 4 million new rows, each decided up to a time (#2088), and read only the columns their query does.
2. **Views of each key's first row** go in steps of about 2 million rows of their source (`rerun::step`), each up to a commit. Only where
   rows were only added since the last run: those are worked out from the change alone, so a step costs what its own rows do. With a row deleted
   or replaced since, the keys touched are worked out from the table, in one go as before.
3. **A run ends no earlier than the commit that was the newest as it began**, so a REFRESH still waits for all it asked, and only the last
   step marks the tick a scheduled view moves for (invariant 578).

Between two steps a run gives up its turn (`views::slot`), so the other views' runs wait for a step, not for the whole.

Views whose groups are worked out again from the table (`count(DISTINCT …)`, medians, windows) keep running in one go: a step would read
most of the table again each time.

## Measured

Nexmark's 20 queries kept as views at once, the events sent as fast as they are taken, on 4 cores and 16 GB, every answer compared with DuckDB's. Before
is main with #2086 and #2088, after is the same with this.

| | before | after |
|---|---|---|
| 60 million events: seconds until every answer is there | 288 | 291 |
| CPU seconds | 1,063 | 1,077 |
| Peak memory | 6,406 MB | 6,358 MB |
| 100 million events: seconds | 690 | 644 |
| CPU seconds | 2,301 | 2,294 |
| Peak memory | 10,545 MB | 10,078 MB |

At 100 million, Q18's runs held up to 18 million rows before and made the peak, 86 s for one run, with 836 MB of the queries' memory reserved besides; 257 MB now. What makes the peak after it is Q16's distinct counts
and memory no query has reserved, which other changes take on. At 60 million its runs were never that far behind, and nothing changes. One run each: a few percent are not told apart.

## Considered

- **A step for each so many bytes** rather than rows. A commit's record says how many bytes its rows are as the log keeps them, packed, which
  is not what they take decoded. Rows are what the other steps count.
- **Holding a run's rows on disk** (spilling). The rows come from the log's files already: reading them a part at a time is cheaper than
  writing them out again.
