# ADR-210: a view that joins tables with primary keys is kept from each change

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-076 (joins kept by key), ADR-208 (a change taken by its difference) · **Replaces:** ADR-076's "a keyed source stays whole"

## Context

A view over a join was kept in the write's own commit when its first table had no primary key. With one, the same query ran whole after
every change:

    CREATE TABLE orders (id BIGINT PRIMARY KEY, region TEXT);
    CREATE TABLE payments (id BIGINT PRIMARY KEY, order_id BIGINT, paid BIGINT);
    CREATE MATERIALIZED VIEW paid AS SELECT p.id, o.region, p.paid FROM orders o JOIN payments p ON p.order_id = o.id;

Over two tables of a million rows an `UPDATE` of one payment was seen in the view 3 to 26 seconds later, for 2.7 to 8 seconds of processor time.
A primary key is what people are told to declare, so the common case was the slow one.

The reason was old: a keyed table's write is its upserts, and an upsert didn't say which row it replaced. Since then its change hands its
views those rows, for views of that table alone (`log::Append::followed`). A view of a join takes them the same way.

A write to a table that the view joins to its first had a second cost. An `INSERT` into a table with no key was added by its own rows. An `UPDATE`,
a `DELETE` and any write to a keyed table had the groups they touch worked out again from the tables.

## Decision

1. **One rule for both kinds of table.** A view whose query is a plain join (`rules_of_change::plain_joins`: inner and LEFT joins, no subquery, no
   table on both sides of a join) of tables this lake holds is kept from each change, whatever keys they have: row by row, or as one `GROUP BY`
   whose aggregates add up. The rest runs whole over a keyed first table, as it did: a window, a `RIGHT` or `FULL` join, a subquery, a table
   whose rows a TTL ends (they go by the clock, with no commit to take them from).
2. **A change of the first table alone is worked out from its rows.** The new rows go through the query, and the old ones are taken back by
   their ids. The rows it touches are no longer read again.
3. **A joined table's change is taken by its difference** where its rows say by themselves what the query gains and loses
   (`appends_alone`: no side of a join that comes out NULL). The query over its old rows is taken from the view and the one over its new rows
   added, by ADR-208's rules: a sum, a count, an end that stays. A keyed table's old rows are the ones its written keys had, looked up by key
   as a load's are (`txn::replaced_by`), and its new ones those the table keeps: of a key given twice the last, and none for a row with an
   older `order_by` than the one there (`change::kept_and_replaced`). A view counted both rows of such a key before.
4. **Else as before:** the groups or rows it touches are worked out from the tables, in the same commit.

`EXPLAIN CREATE MATERIALIZED VIEW` says for each table which of the two its writes take.

A view made before stays as it was made, run whole, until it is made again (`CREATE OR REPLACE MATERIALIZED VIEW`). `pondra.flows` says which
those are.

## Consequences

- Measured, two tables of a million rows, 4 cores: a row's change is seen in the view 34 to 52 ms after it was sent, where it took 0.9 to 8.4 s, and
  costs 0.06 to 0.12 s of processor time, where it cost 1.1 to 1.6.
- A write to a table that such a view reads now does the view's work in its own commit, under the lake's lock for changes, as it does for a table
  with no key. One client's writes a second, then eight's, beside a million rows on each side: an `UPDATE` of the first table 533 and 1,763 with no view,
  85 and 115 beside a view of the join's rows, 105 and 130 beside its totals; of the joined table 558 and 1,705, then 44 and 48, and 91 and 90; a row
  inserted into the first 481 and 1,596, then 184 and 223, and 156 and 166. Most of it is planning: two plans a write, of about 2.5 ms each, and a read of
  each side by key. A table that takes more than that is better served by a view made with a `SCHEDULE`.
- As beside any view that takes a table's rows back: loads into such a first table go through the leader, one commit after another, and another
  engine's write to it through the Iceberg catalog is refused (0A000).
- A view of rows over a view of rows over a view of a join (three deep) shows a changed row once: the second kept no `$deleted` rows for the
  third.
- Set aside: running such a view by key soon after each commit, as ADR-076 does at a tick. The view would lag its tables, and one view would be kept
  two ways by whether a key was declared.
- `docs/agents/invariants/views.md` 683; `views_that_join_keyed_tables_take_each_change`, `views_of_joined_tables_are_their_queries`, and
  `tools/random_views.py`, some of whose tables now have a key.
