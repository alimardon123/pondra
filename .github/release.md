## What's new in 0.91.1 (since 0.90.6)

The first 0.91 to come out: 0.91.0 was tagged and never published.

- **A statement an application sends again isn't planned again.** Its plan is kept by its form, whatever its values, whichever door or driver it came through: a page of an application's list takes about three quarters of the time it took. A lookup by key that a frame or a BI tool writes in steps (`WITH _1 AS (SELECT * FROM t WHERE id = 5) SELECT …`) is answered with no plan, in 0.15 ms where it took 3.8.
- **A table with a primary key reads about as fast as a plain one, right after it is written.** Rows with newer versions are left out in the same scan. A sum over 4 million rows of which 1,000 were just replaced: 19 ms before, 6 now. The total of a kept view of a million groups: 36 ms before, 4 now. A table with no key is read 3 to 7 times faster after an `UPDATE` or a `DELETE`.
- **Writes of an application.** An `UPDATE` in a table with a `UNIQUE` runs about 670 times a second from one client and 2,900 from eight, where it ran 120 times. Upserts, `UPDATE … FROM`, `DELETE … USING` and `MERGE` of up to a thousand rows are worked out by their keys, in about half the time. `INSERT … SELECT` of a few rows costs what `VALUES` does, and a big one's query uses every core.
- **Job queues made for Postgres run.** `FOR UPDATE SKIP LOCKED`, locks over a join, and a locking subquery or `WITH` step inside an `UPDATE`: what Oban, River, Graphile Worker, pg-boss, Solid Queue, Delayed Job and Laravel's and Django's workers send.
- **Indexes that build something.** `CREATE INDEX ON logs (trace_id)` writes a Bloom filter into each new file, so a value that isn't there is found out in 36 ms, not 129. `CREATE INDEX ON logs USING gin (message gin_trgm_ops)` writes the column's words, so `LIKE '%rare%'`, `ILIKE` and a plain `regexp_like` read only the pages that can match: 121 ms, not 648. Nothing runs beside the nodes for either.
- **Loads.** `COPY INTO` of a folder of 200 small CSVs takes 0.16 s where it took 2.1. A table sent from Python (pandas, Polars, Arrow, DuckDB) is read where it lies, and frames come back in order.
- **Views keep up from what came.** Distinct counts, the first rows of a join, running totals and windows that go on are worked out from the rows a write brought, not from the whole table, and an `EMIT FINAL` window over a join is kept too. Views that read a view being made again stay readable.
- **Views over joins of tables with primary keys keep up too.** `… FROM orders JOIN payments ON …`, where both have a `PRIMARY KEY`, moves in the write's own commit: a changed row of tables of a million is in the view after 34 to 52 ms, where it took 0.9 to 8 s. A view made before is kept so once it is made again (`CREATE OR REPLACE MATERIALIZED VIEW`).
- **Views of totals follow an `UPDATE` or a `DELETE` by its rows**, where they read their table again.
- **SQL that other tools write.** `CREATE TABLE (LIKE …)`, `WITH NO DATA`, `RETURNING` of the tables beside the one written, a `WITH` that reads the table it writes, `NOT VALID` checks, `TABLE t`, `FETCH FIRST … WITH TIES`, frames' `RENAME`, and job after job that Rails, Django, Prisma and dbt send. The Postgres port shows a `TIMESTAMPTZ` on its session's clock, as Postgres does.
- **Python, JavaScript, PySpark and web pages say all that SQL says.** A method for each statement that manages a lake, every option of merge, update and delete, live tables, and `connect()` in a page with rows in, lookups and changes out.
- **Teams.** `pondra ci init` gives each project users of its own, which reach only its schemas; production takes only what test passed; a clone keeps its base's protections; and what a project keeps can't be read at another door.
- **Extensions** can require others, run jobs on a schedule and add clauses of their own to SQL.
- **The docs are new**: a page for each job, and every answer shown in them is checked against the program.
- **A cluster shares more.** A join or a `GROUP BY` by a text key runs where the rows lie, as one by a number does.
- **A new cluster is ready at once.** Three nodes started together on a new lake choose their leader in 0.2 s. It took about a second, and two could lead in turn, so that the first client heard an error.

### Answers that were wrong

These were wrong in 0.90.6 and are right in 0.91.1:

- **An `END` too many ended a statement where it stood.** `DELETE FROM t END WHERE id = 1` deleted every row of `t`. It is refused now, as in Postgres.
- **A materialized view could hold a row too many** where it joined a table with a primary key and one load gave a key of that table twice, or where it read a view of rows over a view of rows over a join. Make such a view again (`CREATE OR REPLACE MATERIALIZED VIEW`) if it was made by 0.90.
- **A view kept over groups worked out whole** (a `median`, a window) by a `JSONB` column could miss a write.
- **A query of two tables could see one of them a write ahead of the other.** All it reads is of one commit now.
- **Two `UPDATE`s of one row could both be told they were done** where the bucket took longer than a minute to answer one commit.
- **`COPY INTO` left out files** older than 64 days, and those a table made again by `CREATE OR REPLACE TABLE` had loaded before.
- **A materialized view of a table with a `TTL` went on counting rows that had expired.** It drops them within about a minute now. Make such a view again, and one that joins such a table.
- **`format('%2$s %1$s %s', 'a', 'b', 'c')`** gave `b a a`; it gives `b a b` now, as in Postgres.
- **`regexp_extract` and its like**: a `.` stops at the end of a line, as in DuckDB.
- **`generate_series` by days** goes on past the day the clocks change, in every time zone.
- **`SELECT … FOR UPDATE SKIP LOCKED`** over a `BYTEA` key gave one job to two workers.
- **A condition could fail on a row that was deleted** or changed since: `WHERE a::INT = 5` on a text that is gone.
- **A statement nested thousands of levels deep** is refused, where it could stop the node.
- **`pondra sql --dir lake "…"` beside a server** now and then waited for ever before it sent its statement.
- **PySpark's `df.write.mode("overwrite").insertInto("t")`** added to the table's rows. It replaces them now. An overwrite by partition (`partitionOverwriteMode` set to `dynamic`) took every partition away, and is refused.
- **What `pondra apply` keeps of a project** can no longer be read by any signed-in user.

### Faults we know of

Mended next, in 0.92.0. Each is rare, and nothing stored is lost by any of them.

- A `NaN` that a query works out (`0.0 / 0.0`) is another group and another value than `'NaN'`.
- A subquery that reads `b.i` of the outer query's table `b`, where its own table has a `JSONB` or `STRUCT` column named `b`, reads that column's field.
- A `UNION` of two STRUCTs with different fields keeps the fields of one of them. Give both the same fields.
- A length inside a list's type isn't kept: `ARRAY['abc']::VARCHAR(2)[]` holds `abc`.
- JSON inside a list, a struct or a map is written as a text by `to_json`.
- `WHERE NOT json_contains(b.doc, 'k')` over `a LEFT JOIN b` leaves out the rows of `a` with no match in `b`. `NOT coalesce(json_contains(b.doc, 'k'), false)` keeps them.
- After an HTTP client goes away in the middle of an `UPDATE`, other writes of those rows can answer 40001 (try again) for up to a minute.
- Totals over a join that meets a row several times count it once for each, as in every SQL database. A warning says so where a foreign key tells it.

### What you may have to change

[The releases page](https://alimardon123.github.io/pondra/reference/releases/) lists it.

## Coming from 0.33.0 or before

Read [0.90.6's notes](https://github.com/alimardon123/pondra/releases/tag/v0.90.6) first: what is new since 0.33.0, and how to upgrade from it.

## Install

| You have | Run | Then |
|---|---|---|
| Windows | `irm https://github.com/alimardon123/pondra/releases/latest/download/install.ps1 \| iex` | `pondra` |
| Linux, macOS | `curl -fsSL https://github.com/alimardon123/pondra/releases/latest/download/install.sh \| sh` | `pondra` |
| Python | `pip install pondra` (add `pyarrow` for pandas, Polars and Arrow) | `pondra`, `python -m pondra`, or `import pondra` |
| Node | `npm install -g pondra` | `pondra`, or `npx pondra` with no install |
| A web page | `pondra-web.tar.gz` below: `pondra_web.js` and its `.wasm`, served from your site | `new Page()` ([Pondra in a browser](https://alimardon123.github.io/pondra/guides/browser/)) |

The files below: the binary alone for each platform (`pondra-<platform>.tar.gz` / `.zip`, what the
installers download), the Python wheels, the npm packages and the page's module (`pondra-web.tar.gz`). What changed is in the commits
below and in [`docs/prototype-status.md`](https://github.com/alimardon123/pondra/blob/main/docs/prototype-status.md).
