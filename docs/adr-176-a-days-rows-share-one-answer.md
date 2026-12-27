# ADR-176: rows of one day share one answer of the calendar and of their zone

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-086 (a session's time zone), ADR-099 (crates taken with our changes)

## Context

`date_trunc('month', day)` over a million rows took 26 ms beside 4 in DuckDB, `+ INTERVAL '1 month'` 34: each row's day was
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
4. **A moment's DATE is asked of the moment** (`date_trunc::days_asked_of`, by `narrowed.rs` as for a decimal's rounding): `ts::date = d` is
   `ts >= d AND ts < d + 1`, by the clock of its zone, and `<`, `<=`, `>`, `>=`, `BETWEEN` and `IN` likewise. Files, pages and batches are passed over by it. A day that its zone
   begins twice, or never, is left as written. A day that no constant is beside, a join's or a top N's, stays a plain cast (`narrowed::DaysCast`):
   DataFusion passes over files by a cast as the query runs, and by no function.
5. **`+ INTERVAL` on a time with no zone is whole numbers in the changed `arrow-array`**, where the sum is; far from any year in use, and in a zone with
   rules, chrono says it as before.
6. **A column's own label never says whose clock is read.** A frame's or a Parquet file's column can be labelled `Europe/Paris`, and a table made from it
   keeps that. Arrow reads such a column on Paris's clock, so in a session in UTC its `::date`, its hour and its text were Paris's while its `::timestamp`
   and `to_char` were UTC's. Where a plan reads one (`zones::of_another`), the one place that reads clocks (ADR-086) works in a session in UTC too.

## What it gives

A million rows in one query, 4 cores, no server, best of nine, in ms, the session in New York for a TIMESTAMPTZ, DuckDB 2.0 beside it. The query with
no function in it takes 4.2 (DuckDB: 1.7).

| | before | now | DuckDB 2.0 |
|---|---|---|---|
| `date_trunc('month', d)`, a DATE | 12 | 6.1 | 5.3 |
| `date_trunc('month', t)` | 12 | 5.3 | 5.1 |
| `date_trunc('day', t)`, a TIMESTAMPTZ | 35 | 8.6 | 46 |
| `date_trunc('month', t)`, a TIMESTAMPTZ | 43 | 7.8 | 46 |
| `extract(hour FROM t)`, a TIMESTAMPTZ | 15 | 8.2 | 20 |
| `t::timestamp`, a TIMESTAMPTZ | 16 | 6.0 | 27 |
| `t AT TIME ZONE 'Asia/Tokyo'` | 15 | 6.3 | 23 |
| `to_char(t, …)`, a TIMESTAMPTZ | 32 | 22 | 47 |
| `t + INTERVAL '1 day'`, a TIMESTAMPTZ | 40 | 8.8 | 43 |
| `t + INTERVAL '1 month'` | 39 | 19 | 7.4 |
| `sqrt(amount / 7.0)`, a decimal of 38 digits made a DOUBLE | 98 | 36 | 3.3 |

Five million moments in order, a year of them, in a session with a zone: the rows of seven days (`t::date BETWEEN …`) take 4.0 ms, 10.6 before
(DuckDB: 11.1), and one day's 6.2, 6.9 before (4.7).

## Rejected

- **A table of a zone's changes, searched by each row.** It is what chrono does, 20 to 30 ns a row; made smaller it is still a search for each row, beside one look
  into a slot.
- **The rows' least and greatest moment first, and one offset for a batch where it has no change.** Rows in no order span years, and those would have
  gained nothing.
- **`ts::date = d` rewritten in the statement's text.** The cast is also written by views, tools and the coercion of types, and its zone is known only in the plan.
