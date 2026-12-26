# ADR-176: rows of one day share one answer of the calendar and of their zone

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-086 (a session's time zone), ADR-099 (crates taken with our changes)

## Context

`date_trunc('month', day)` over a million rows took 26 ms beside 4 in DuckDB, a TIMESTAMP's `::date` 7, `+ INTERVAL '1 month'` 34: each row's day was
made a year, a month and a day by the calendar, by code that builds and checks a whole date and time. In a session with a zone each row also
searched the zone's rules, some hundred changes of its clock, twice where a local time is made an instant again. Yet a million moments lie in a few
hundred days, and a clock changes twice a year.

A filter on a moment's day, `WHERE created_at::date = '2026-04-09'`, did all of that for every row of the table, and passed over no file.

## Decision

1. **What the calendar says of a day is kept for the rows after it** (`zone_clock::Kept`): 1,024 days, each in the slot that its number names, one table
   for a batch of rows. A month's first day, or the day a month later, is worked out once a batch for each day there is in it.
2. **So is what a zone's rules say, for 18 hours at a time** (`zone_clock::Clock`): a stretch whose offset is the same at both ends has it all along,
   since no zone has left an offset and come back within 167 hours (each of the 597 was asked for every quarter of an hour from 1850 to 2100). The rows of
   a stretch in which the clock changes ask the rules one by one, as before. From local time to an instant the stretches beside it count too, and
   where any of the three has a change the rules say whether the clock read that time once, twice or never.
3. **They are the only way** `date_trunc`, `date_diff`, `AT TIME ZONE`, a session's casts, `extract` and a sum with an interval read a zone
   (`zones::Rows`), so all of them give one answer.
4. **A moment's DATE is asked of the moment** (`date_trunc::day_asked_of`, by `narrowed.rs` as for a decimal's rounding): `ts::date = d` is
   `ts >= d AND ts < d + 1`, by the clock of its zone, and `<`, `<=`, `>`, `>=`, `BETWEEN` and `IN` likewise. Files, pages and batches are passed over by it. A day that its zone
   begins twice, or never, is left as written.
5. **`+ INTERVAL` on a time with no zone is whole numbers in the changed `arrow-array`**, where the sum is; far from any year in use, and in a zone with
   rules, chrono says it as before.

## What it gives

A million rows in one query, 4 cores, no server, best of nine, in ms, the session in New York for a TIMESTAMPTZ, DuckDB 2.0 beside it. The query with
no function in it takes @@BASE@@ (DuckDB: @@BASEDUCK@@).

@@TABLE@@

## Rejected

- **A table of a zone's changes, searched by each row.** It is what chrono does, 20 to 30 ns a row; made smaller it is still a search for each row, beside one look
  into a slot.
- **The rows' least and greatest moment first, and one offset for a batch where it has no change.** Rows in no order span years, and those would have
  gained nothing.
- **`ts::date = d` rewritten in the statement's text.** The cast is also written by views, tools and the coercion of types, and its zone is known only in the plan.
