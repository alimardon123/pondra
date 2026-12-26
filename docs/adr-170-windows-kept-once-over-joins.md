# ADR-170: a window kept once takes the writes to the tables it joins

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-052 (`EMIT FINAL`), M18b (a GROUP BY view follows the tables it joins)

## Context

`EMIT FINAL` keeps each group of a time bucket once, when it is over. Over a join, such a view read the joined tables as each row of the
first one came, and never again (`CREATE` said so, in a notice). A payment that came a moment before its order counted in no window, with
nothing in `late_rows`:

    CREATE MATERIALIZED VIEW paid WITH (lateness = '10 minutes') AS
      SELECT date_bin(INTERVAL '1 minute', p.ts) AS minute, sum(p.paid) AS paid
      FROM payments p JOIN orders o ON o.id = p.order_id GROUP BY 1 EMIT FINAL;
    -- a payment, then its order: the view stayed empty, the query answered 70

A GROUP BY view without `EMIT FINAL` has taken those writes since M18b. Two faults beside it: a bucket of the joined table's time
(`date_bin(…, o.ts)`) was judged by the first table's column of the same name; and an `EMIT FINAL` view over a view that joins made every
later INSERT into the joined table fail.

## Decision

1. **The view follows the tables it joins, as a live GROUP BY view does** (`View::looks_up` on its `{v}$open`). A write to one of them adds its
   part to the groups it touches, or works them out again, in its own commit. Groups that are still open are kept with it when they are over.
2. **A group kept already stays.** The write counts one late row for each such group it changes (`once::late_groups`), as its rows are of no
   time the view goes by. The first table's own late rows count one each, as before; a commit with both counts those.
3. **The first table in the FROM says when a group is over.** A bucket, a `HOP` or a `SESSION` of another table's time is refused by name
   (`42P17`), with the two ways to write it; and so is a time that a subquery renames or works out, which the watermark isn't of
   (`by_its_time` follows the bucket's column through the plan to the table).
4. **An UPDATE or DELETE of a joined table is taken; one of the first table is still refused** (`2BP01`): it could take back what is kept.
5. **A window is cut, then kept.** One small commit says up to which time the groups are over (`cut:` its mark), and they are read as of that
   commit and kept in the next. A write sequenced before the cut is in them; one packed before it and sequenced after goes back to be packed
   again, as one packed before a joined table changed does, and is counted late. Read and kept in one step, a write that came between the two
   was in neither the window nor the late rows: 3 to 6 of a thousand writes beside a busy joined table.
6. **An `EMIT FINAL` window over a view that joins is refused** (`0A000`), with the form that works: the join in its own query. Sessions and
   patterns have no such form, so they are taken, and `CREATE` says that writes to the joined table are refused from then on.

## Not taken

- **The slower of the two tables' clocks**, as Flink's watermark of a join: a joined table mostly has no time, or an old one (a customer, a
  price), which would hold every window open. `lateness` says how long to wait, in one place.
- **Refusing every join under `EMIT FINAL`**: a stream beside a small table is the most common window there is.

## What it costs

A write to a joined table does what it does for a live view: work on the groups it touches, in its commit. A window that is over takes two
commits, not one: it is kept one commit later, and nothing waits for it. A view that joins nothing does
nothing more. A view made before this keeps looking the joined table up as rows arrive, until it is made again.
