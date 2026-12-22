# ADR-085: A lost member's scans are shared by the live members

**Date:** 2026-12-22 · **Status:** accepted and built (step 11a), measured on three local nodes; the 12 s bar on GCP not yet run again ·
**Builds on:** ADR-005 (every node writes), the stand-in of step 11.5 (`Hosts::stand_in`, `Coordinator::rerun`), the
dealing of a table's parts by ranges and by size (`ranges.rs`, `deal`, step 11.9). **Replaces:** nothing; it changes only
what a member gone's part costs after its loss.

## Context

TPC-H q9 with a member killed at 0.3 of the way through its shuffle: about 1.66 to 1.82 times the time with none killed on
three local nodes, warm, and 2.1 to 2.9 times on GCP (12-20: 14.7 to 19.7 s against 6.4 to 7.2 s; the bar is 12 s, 1.75
times). After the kill the survivors finish their own parts, about the time of no kill, and then one of them plays the lost
third alone, its files read cold there, while the other sits idle. q9 has two steps. Its first (scan, join, group by key
ranges) is nearly all of the time, its second 10 ms. The loss of the leader adds little of its own.

## Decision

Only the steps that read tables and no other exchange (`Job::shareable`) are split. Such a step's
rows are the union of its scans' rows run through row-by-row work, joins with whole tables and groupings, for any dealing of
the files. So the lost member's slice is dealt again, in `k` shares, one for each live member. Every other step of the lost
member is played whole by its one stand-in, as before, and none of the rules of an exchange changes.

Three parts:

1. **The dealing** (`ranges::within`, `spmd::dealt_again`): a slice's parts cut in `k`. Tables sliced by a key's ranges are cut
   at the same `k - 1` keys inside the lost member's range, where its biggest table's bytes split evenly. A table dealt by size
   has its files dealt again (`redealt`). The coordinator keeps the cut (`Hosts::shared`, `Shared::parts`); a share is sent its
   own, in its slice, and the wire carries no parts.
2. **Which steps** (`Job::shareable`, `spmd::same_everywhere`): every exchange's operators are on the list `by_rows` keeps (scans,
   filters, projections, joins, groupings whose aggregates don't depend on the order of their rows, `count`, `min`, `max`, and
   DOUBLE sums and variances, which `fsum.rs` and `fvar.rs` make order-free), with no top K or limit. The step's own plan is
   checked too: a step that reads no exchange, whose rows split (`Split` or `Ranged`, never `Whole`: an `own` step is never one),
   and whose subquery answers it reads are none. Anything else (a window, `first_value`, `array_agg`, a limit) keeps one stand-in,
   because a live member may hold pieces of the first dealing and another those of the second, and a tie broken by the order of
   the rows would count a row twice or not at all.
3. **Who plays what** (`Shared`, `Coordinator::stand_in`, `once`, `joined`, `Shuffle::sources`): a member's step is played in
   shares, one job per share (key `id~d.j`), each on its live member at once. Their answers are joined into the member's one
   answer (the sent bytes added up cell by cell, the build side's keys merged, the shape the first that differs from the
   job's), so the skew, filter and finish code sees one answer a member, as before. A stand-in takes each share's pieces, a
   share its own from its own buckets (`from.key == sh.key()`).

**What stays with one stand-in:** pieces in the store (only the failed step runs again there), the job's last step (its rows
come sorted, or in one partition), a write (the last step), any step `Job::shareable` leaves out, and a shuffle of two members (`k = 1`:
one left to stand in).

**A filter in a share** (a join's build keys, `join_filters`) is from its own step's joins and its own rows. Across steps only
keys merged from every member are passed on, and else none: a share never filters by keys of another share alone.

**Volatile queries** (`random()`, `uuid()`, a sequence's `nextval`) are run again whole (`gone_whole`), as before: a share
would draw their values anew.

**A second loss.** A member that holds shares and is lost too gives the run up, and the query runs again whole. With three
members that is what happens today (one left); with four or more it is new: today the second member is stood in for. The
shares would have to be dealt a third time, and that is not built.

**The trace.** `history::rerun` names each share's host for a step played in shares; a stand-in's and a share's parts are
marked in EXPLAIN ANALYZE with the member they play for (and the share's number among its step's).

**Cost when nobody dies: none.** The steps are worked out when a member is lost (`shareable`), so a run that loses none
walks no plan for it, and `shared` is left out of the wire when empty. Members of a query run one release, so no older node
meets the new fields.

## Consequences

- Measured on 12-22: TPC-H q9 over 6 GB (SF1, its orders and lineitem six times), three nodes pinned to a core each on a simulated
  bucket, a member killed at 0.3 of the query. Ten kills each way, five of the leader and five of a follower, on fresh nodes warmed by
  five runs, the old and the new program in turn; every answer the same as with none killed. Means:

  | | none killed | one killed | the lost part, played again |
  |---|---|---|---|
  | one stand-in | 1.69 s | 3.83 s (×2.27) | 2.69 s |
  | shared by the live members | 1.76 s | 2.96 s (×1.74) | 1.79 s |

  Not half: the simulated bucket is one process, so two members reading cold files from it at once wait for each other. On GCP
  (three machines, SF10) one stand-in took 14.7 to 19.7 s against 6.4 to 7.2 s; the shares have not run there.
- A plan with more steps gains less: only the scans are shared (`PONDRA_DEBUG_SPREAD=1` prints a run's steps).
- If the bar is still missed, the next step (not built) starts the shares when the death is seen (0.25 s after it), beside the
  survivors' own work, instead of when every other step has ended. That helps where the time goes to waiting on the bucket, as
  on GCP, not where every core is busy.
- Tests: `spmd::tests::a_steps_shares_answer_as_one`, `where_a_lost_members_pieces_lie`, `which_steps_are_dealt_again`; the sim's
  `a_lost_members_scans_are_shared_and_every_row_counts_once` (five queries, two kill points, both orders, and two virtual minutes
  on with no job left), `a_ranking_below_a_shuffle_keeps_one_stand_in`, `one_of_four_lost_and_every_row_counts_once`, and the
  kill test with its step 0 on both live members. Invariant 501 (`docs/agents/invariants/queries-and-spmd.md`).
