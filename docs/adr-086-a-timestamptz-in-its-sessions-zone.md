# ADR-086: A TIMESTAMPTZ is read and written in its session's zone

**Date:** 2026-12-22 · **Status:** accepted, built · **Builds on:** ADR-080 (a slice and a change carry the session's zone).
**Replaces:** ADR-032 §2 for a session whose time zone isn't UTC.

## Context

`SET TimeZone = 'Asia/Karachi'` changed what `TIMESTAMPTZ '…'`, `tz::timestamp` and `AT TIME ZONE` said, and little else. A
text written into a `TIMESTAMPTZ` column was read in UTC, so a row said five hours later than its writer meant; `WHERE
tz >= '2024-03-01 00:00'`, `tz::date`, `date_trunc('day', tz)`, `extract` and `to_char` read UTC's clock; and a day added
over a clock change was 24 hours. pgjdbc sends the JVM's zone on every connection, so a Java client outside UTC met all
of it unasked. Postgres 16 is the measure.

A column is typed and kept in UTC (`Timestamp(µs, "+00:00")`), and Arrow's casts read the zone in a type. So the zone is
missing exactly where a `TIMESTAMPTZ` meets what has none: a text, a `TIMESTAMP`, a `DATE`, a function's clock.

## Decision

1. **One rule over a plan decides** (`zones::InZone`). It runs after type coercion, so it sees the casts a query writes and
   those coercion adds. A text, a `TIMESTAMP` or a `DATE` cast to a `TIMESTAMPTZ` is the instant the session's clock reads
   it at; a `TIMESTAMPTZ` cast to one of them is the session's wall clock; a function is given it labelled with the
   session's zone; a day or a month is added on the wall clock. Each expression keeps its type. `zones::Paired` goes before
   coercion for the two pairs coercion would match in UTC: a `DATE` beside a `TIMESTAMPTZ`, and a difference. The arguments of
   a `FROM`'s function are worked out before any rule runs, so a zoned session reads them by the same two as it plans the
   `FROM` (`zones::Arguments`). What makes JSON writes each instant in a value, at any depth, on the session's clock with its
   offset (`zones::on_clock`): `"2024-01-01T05:30:00+05:30"`, as Postgres does. It said `+00:00` in every session until 2026-12-27.
2. **A statement's rows carry the zone.** They are cast to the columns' types outside any plan, so their fields are marked
   (`zones::given`) and `fit::strict_from` reads them by the same functions. A batch with no mark is in UTC: an append's, a
   log's.
3. **A constant becomes an instant before the query runs**, so files are pruned and a key is looked up as in UTC. A
   `TIMESTAMP` column beside an instant is turned round to the bare column, but within two days of a clock change.
4. **What is kept doesn't say who made it.** A table's types are `+00:00`. A `CHECK`, a `DEFAULT`, a generated column, a
   grant's filter and a materialized view's rows are worked out in the node's zone. The time a `DEFAULT` writes is its maker's
   instant, as Postgres keeps it, and so is a time that a view's query, a `CHECK`, a grant's filter or a partial index's
   condition compares or casts to a `TIMESTAMPTZ`: made in a zoned session, it is written `'2024-02-29T19:00:00Z'` in the
   text that is kept, and in the author's own text of a view beside it. Which constants those are only a plan knows, so the
   text is planned with a stand-in for each (`zones::Constants`); a `DATE`'s and a text's stay as written. A view made in a
   session in UTC keeps its text as it is, so its reader's zone reads a time in it that names none; `…Z` says it there. A
   function's, a task's and a verified question's text is a program, read in the zone of whoever runs it, as Postgres reads
   a function's body. A rollup answers no query of a zoned session that reads a clock.
5. **`to_timestamp` answers a `TIMESTAMPTZ` in every session**, as Postgres's and DuckDB's does, and its kind
   (`to_timestamp_millis`, `from_unixtime`: DataFusion's own names) in a zoned one. A `TIMESTAMP` on UTC's clock would be
   another instant as soon as it met a `TIMESTAMPTZ` there. In a session in UTC the kind answer a `TIMESTAMP`, as they did.
   (Until 2026-12-27 `to_timestamp` did too, for DataFusion's own tests: `to_timestamp(n) AT TIME ZONE 'America/New_York'`,
   Postgres's way to a local time, then went the other way round, ten hours off, without a word. Its unit was DataFusion's
   too, a nanosecond, so the year 3000 was refused; it is Postgres's now, a microsecond.)
6. **A session in UTC pays nothing:** neither rule looks at its plans, and its rows carry no mark.
7. **A file's type is the file's, whoever reads it.** Arrow's CSV reader typed `2024-03-01T00:00:00Z` a `TIMESTAMP` and moved
   it to UTC's clock, which a session elsewhere then read as its own. A column whose sampled texts name their zone is a
   `TIMESTAMPTZ` (`ext_names::csv_schema`), in a UTC session too, as DuckDB has it. Where some do and some don't it is text,
   and what takes it reads each value on its own; DuckDB makes that a `TIMESTAMPTZ`, but a file's type can't be one session's
   clock. COPY INTO reads such columns as text for the same reason (`copy::read_as`). A Parquet `INT96` says nothing of a
   zone, and stays the `TIMESTAMP` in UTC it was: only Spark's custom makes it an instant.

8. **The zone and the settings have a lake format of their own** (`format::ZONES`, 36). Builds of main read who made a row
   (`format::AUTHORS`, 34) before a slice said its zone: such a node ignores it and groups its share by UTC's days. So until
   every node knows 36, to which the lake then moves by itself, a zoned session's queries stay on their node, and a change
   from a follower that its zone or another setting may read otherwise is refused by name.

## Turned down

- *The zone in each column's type at the scan.* It changes every view's, answer's and cache's types by who asks.
- *`fit::strict` asking the session.* It also casts rows no session wrote, and rows read back from the log.
- *A mark on `to_timestamp`'s `TIMESTAMP` that says UTC.* `max`, `CASE` and `+ INTERVAL` lose it, and the instant with it.
- *Turning a compared constant into a wall clock.* A clock that repeats an hour has no order to compare by.

## Consequences

- `CREATE TABLE … AS SELECT to_timestamp(n)` makes a `TIMESTAMPTZ` column in every session. What reads a text as a clock
  with no zone says so (`dialect_fns::clock_of`: DuckDB's `strptime` by a column of formats, MySQL's `str_to_date`,
  BigQuery's `parse_datetime`, the frames' `to_datetime`).
- A client's text of a `TIMESTAMPTZ` is still written with `+00`: the same instant, which every driver reads. `to_char`'s
  `OF`, `TZH`, `TZM` and `TZ` are the session's, as the clock beside them is.
- Invariants 140 and 507. `tests/forms/zones.slt` holds the answers, each asked of Postgres 16.15.
