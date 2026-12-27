# ADR-208: a GROUP BY view takes an UPDATE or a DELETE by its difference, where it shows what stays

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-020 (a change's old rows), M18a (a change's groups worked out again)

## Context

A view of counts and of sums that are never NULL takes a change back by itself: the old rows' part negated, the new rows' added. Any
other GROUP BY view worked the groups the change touches out again from the table, in the change's own commit and under the lake's lock:

    CREATE MATERIALIZED VIEW by_flag AS SELECT l_returnflag, count(*) AS n, sum(l_quantity) AS s FROM lineitem GROUP BY 1;
    -- l_quantity may be NULL, as every column may that nobody declared NOT NULL

An `UPDATE` of 400 rows of TPC-H's 6 million lines took 217 ms and 930 ms of processor time beside that view, and 13 ms and 20 ms beside the
same one with `avg`, whose parts hold a count of their own. It was so for every `sum` of a plain column, for each view with no
`count(*)`, and for every `min` and `max`: the views people write first.

The table was read because a row taken back may have been the group's last, the last one with a value (a sum of none is NULL, and not 0),
or the one that held the least. Mostly it was none of these.

## Decision

1. **The change says so first.** A group it also gives a row is not empty. Its sum has a value if such a row gives it one. Its least
   value is where it was, or lower, if such a row's is at most what the old rows had. So an `UPDATE` that leaves the group, or the column, as it
   was, or lowers a `min`, reads nothing.
2. **Then the view does.** Its own rows of the groups still open are read, by key, and they show it: how many rows are left, a sum that
   isn't the old rows' own, a least value less than theirs. A `DELETE` of any row but the one that holds an end is settled so. A group with no
   row left is a marker, and the table isn't read for it.
3. **Else the table, as before.** One group that neither settles, and the whole change is worked out from it: the least value deleted, the
   only value set to NULL.
4. **Never for a sum of DOUBLEs.** What is left of one after a subtraction isn't what adding up the rows left gives (0.1 + 0.2 - 0.2). Nor for
   an unsigned sum, a sketch, or a least interval, whose order isn't its numbers'.
5. **Not where another view follows this one**, which takes its groups as they were and as they are now; nor in a view that keeps each group once
   or checks its rows (`EXPECT`); nor in the commit of a transaction beyond step 1.

Nothing new is kept: a view made before takes its changes so from the first one on, and the lake's format is what it was. The other way was to keep a
count of values beside each sum, as `avg` does. Every read of the view would have paid for it, and a view over that view could no longer
follow it.

## Consequences

- Measured on 4 cores beside TPC-H SF1's `lineitem` with its primary key, 6 million rows, a view of its three flags' `count(*)` and `sum`, 400 rows
  changed: an `UPDATE` takes 12 to 14 ms where it took 101 to 173, and 10 to 30 ms of processor time where it took 340 to 890; with no view at all
  it takes 12 to 20. A `DELETE` 18 to 25 ms, where it took 115 to 165.
- Beside a table of 1,000 rows one client makes 420 to 490 such updates a second, where it made 108 to 120 (550 with no view). Where each update takes
  its group's greatest value away, the groups are read as before and the view's own rows in vain before them: 104 to 114 a second, where it was 107
  to 126.
- A `min` or a `max` still costs a read of its groups when the row that holds it goes. An index of the values, as Feldera keeps, would answer that in
  a lookup, and cost memory and a write for every row: not built.
- `docs/agents/invariants/views.md` 682; `a_change_is_taken_by_its_difference_where_it_shows_what_stays`, `views_taken_by_their_difference_are_their_queries`, and
  `tools/random_views.py`, whose views of sums and of ends take random updates and deletes beside their queries.
