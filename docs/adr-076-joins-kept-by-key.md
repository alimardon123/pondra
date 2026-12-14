# ADR-076: A GROUP BY over joins kept by key at its ticks

**Date:** 2026-12-12 · **Status:** accepted, built (J8 piece 2, L1's design decisions of 2026-12-10) ·
**Builds on:** ADR-056 (views kept by key), ADR-059 (views run whole), M17 (when a view moves)

## Context

ADR-056 keeps a view by key when its aggregates need every row of a group (a median, `count(DISTINCT …)`, a
`GROUP BY` over a `GROUP BY`), but over one table only. The same view over a join ran whole: at each commit, or at
each tick of its `SCHEDULE` or `AFTER` (M17). A whole run costs the whole query, however few groups the change
touched: a daily view of medians by customer tier read every order each day to move a few groups.

## Decision

1. **The shape.** A stack of `GROUP BY`s with no window, over plain joins (inner, left, right; filters, projections
   and aliases between them), with no subquery and no table read twice. A plain view among its tables is written in
   (`views::written_in`), so its tables are the query's own; a stored view it would read through is refused. At
   least one group key comes from a table on no outer join's NULL side; such keys are the cuts, and a key equal to a
   cut through an inner join's `ON a = b` cuts that table too (`rerun::joins`, `cuts`). Anything else runs whole.
2. **Only at ticks, from format 28.** Such a view is kept by key when it moves at ticks (`SCHEDULE`, `AFTER`, a lag:
   `rules_of_change::Source::ticks`), once every node knows format 28 (`format::JOINED_KEYS`; until then its `CREATE`
   is refused, 0A000, as formats 13 and 18's were). One that moves with every commit stays whole until a measure shows
   Nexmark q4 within 15% and a small commit's p50 within 1.10x of whole.
3. **A tick's work.** Every table is read as of the last tick (`done`, `session_at`) and as of now. The changes since
   `done` of each joined table give the touched keys, traced through the joins in one step order (`rerun::by_steps`);
   each other table is read only where its join columns fall within the changed rows'; the touched groups are worked
   out again and written as ADR-056's run writes them.
4. **Never slower.** At each tick `pick` weighs the rows each way would read (the files a cut meets, the change's
   rows) and runs whole when that reads fewer (P6), or when the change's reads pass three quarters of a whole run's:
   the touched keys' old rows, which the records can't count, would likely take it past (the never-slower bench). The weighing itself is bounded, as its read is lost when it then
   runs whole (P8): the change is read to weigh only when that read is at most a fifth of a whole run's rows
   (`weighable`) and, at the last weighing's measured cost a row, takes at most half the last whole run's time (a
   fifth after a weighing that ran whole; never held under 10 ms: `Timings::costly`); a pick of whole holds the next
   1, 2, 4 … 8 ticks' weighing off (`Timings::skips`). A measured guard runs whole for 8 ticks after a run by key took
   a tenth longer than the last whole run (at least 50 ms longer). A tick whose tables can't be read as of `done` (no
   kept past, another engine's commit took rows out, a rename since) runs whole.
5. **Said.** `pondra.flows` says `by key` and its `why` how the newest tick ran; EXPLAIN says when it runs.

## Consequences

- Measured (P8, SF1, 5 rounds, L2; median of a tick's run ms against the same tick run whole). Where a change touches few
  groups: keys small 0.024 (45 of 50 ticks by key, 55 thousand rows read against 7.5 million), keys of 10 keys 0.02,
  keys large 0.73 (17 of 45 by key: a by-key read of the unfiled log tail inflates a weighing; the tail's bounds, #1649,
  take it to 0.47), q5 large 0.85. Where it touches most of them, run whole at no cost: dims small 1.00, dims large
  0.96, q5 small 0.99, order small 1.01, order large 0.98 (the first weighing a view sees, 0.4 s once, is how it learns
  its cost a row: 0.94 without it). Views kept by key: q5 0.76 of main's time, keys of 10 keys 0.85; nexmark q4 0.92.
- A keyed source stays whole (`Step::Keyed`); the cut from an outer join's preserved side to its NULL side, and the
  every-commit switch, are later pieces. Spreading a tick's steps over nodes (P9) only if a measure on three nodes
  shows the steps dominate a tick.
- `harness.py refreshed`: "a GROUP BY over tables joined on equal columns that moves at ticks is kept by key (J8
  piece 2) …"; `random_views.py`: three scheduled join shapes under random writes.
