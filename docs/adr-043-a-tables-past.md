# ADR-043: A table's past (UNDROP, retention, time travel, RESTORE, CLONE)

Status: accepted, being built (round 33, the second part of ADR-039's data half).

## Context

Snowflake, Databricks and Delta let a user get back a table dropped by mistake and read a table as it
was. Pondra had neither. A dropped table left the catalog at once and its files were swept a day
later. Nothing could read the table as of an earlier commit. The data was mostly still there:

- files are immutable (invariant 6);
- every row carries its commit (`_version`, ADR-020);
- an `UPDATE` or `DELETE` keeps the old versions in `{t}$deleted` (invariant 55).

## Decision

**1. Retention per table.** `WITH (retention = '7 days')` sets how long a table's past is kept, and
`ALTER TABLE … SET (retention = …)` changes it (`TableMeta::retention_secs`). The default is 7 days,
as Delta keeps a table's old files (a day, Snowflake's, until 2026-11-08). `'0 seconds'` keeps nothing.

**2. `DROP TABLE` keeps the table; `UNDROP TABLE` brings it back.**

- `DROP TABLE` first sends the table's rows still in the log to files, as a rename does (invariant
  129). Its entries, and its `{t}$deleted`'s, then move to `dt/{name}/{ms}` in one commit (`ddl::Dropped`).
  The log moves on and expires, so nothing of the table may be left in it.
- `UNDROP TABLE t` puts the newest entry for the name back. The table reads the log from the end,
  as a new table does (invariant 50): the log since the drop may hold another table's rows under
  the same name.
- `UNDROP` is refused while the name is taken. Rename that table first (Snowflake's rule).
- While a dropped table is kept, its folder is taken (`ddl::free_folder`), and its files are in
  use for the orphan sweep (`tier::collect_orphans`).
- `tier::expire` lets the entry go after its retention. Its files then become orphans, swept a day on.
- `DROP … PURGE`, or a retention of 0, works as before. The table's Delta or Iceberg copy is taken
  away when it is dropped, and published again when it comes back.
- `pondra.dropped` lists what can still come back.

**2b. Every definition is kept too (2026-11-08, reviews/undrop-every-kind-2026-11-08.md).**

- A drop of a view, an external table, a function, macro or procedure, a task, a type, a secret or
  a connection moves its records, as they were, to one `dk/{family}/{name}/{ms}` record in the
  drop's own commit (`undrop.rs`), with the comments on it. A task keeps its last tick; a secret
  stays sealed.
- `UNDROP VIEW v`, `UNDROP FUNCTION f`, `UNDROP TASK t`, and so on for each kind whose verbs list
  UNDROP, put the newest back under the table's rules: refused while the name is taken (rename or
  drop that, then undrop again to reach an older copy), with the right the kind's DROP needs.
- A definition holds no rows, so it is kept for the default 7 days. `tier::expire` lets it go.
- `pondra.dropped` lists it with its `kind`, `dropped_by`, and the `undrop` statement that brings
  it back.
- `DROP SCHEMA s CASCADE` keeps the schema in one record that names what went with it: its tables,
  views and routines, each kept in its own. It is kept as long as the longest kept of them, and
  never less than 7 days. `UNDROP SCHEMA s` brings the schema back, then each of them still kept,
  tables first; its answer names any that couldn't come back. Until then `UNDROP TABLE s.t` waits
  for its schema.
- A materialized view is kept as the statement that makes it again, with its comment. `UNDROP
  MATERIALIZED VIEW v` runs it, so its rows are worked out again from its sources as they are then
  (rows written while it was dropped are counted), and it follows new writes from there. The UNDROP
  answers once the view is filled, as its CREATE does. Keeping its old rows and its place in its
  sources instead would leave it behind them by what it missed. Only a DROP keeps one: a view
  replaced by CREATE OR REPLACE isn't kept, nor is a view a topic feeds.
- A dropped database keeps its folder as it was, for the default 7 days, under a mark at its root
  (`dropped.json`: when, until when, by whom). It is no database meanwhile: it isn't listed, and
  opening or attaching it is refused, saying how to bring it back. `UNDROP DATABASE d` takes the
  mark off, and `pondra.dropped` lists it with that statement. A bucket can't rename a folder, so
  a new database under its name doesn't wait or copy: it lets the kept one go, and its CREATE says
  so. Then `pondra serve`'s sweep deletes the folder, as does a branch's base's hourly one, whose
  pin keeps the files the branch reads until then. An older release reads no mark and serves the
  database again; nothing of it is lost. `DROP DATABASE d PURGE` deletes it at once, as a drop
  did before. Files come next.

**3. `t AT (VERSION => n | TIMESTAMP => t | OFFSET => -s)` reads an append table as it was**
(`past.rs`). It needs no history in the catalog, because the rows carry it. The table as of `n` is:

- the current rows whose `_version ≤ n`;
- plus `{t}$deleted`'s old rows that were alive then: `_old_version ≤ n < _version`.

As of a time, `_updated_at` (the commit's time) takes `_version`'s place: of a row's old versions,
the one its first change after that time took out. `AT (…)` is rewritten where SQL comes in, on
the tokens (sqlparser takes no `AT` after a table), to a name `"at:<spec>"` the session registers,
so a join, a view, a CTAS or an `INSERT … SELECT` reads it as any table. Such a query runs on its node.

A purge drops `{t}$deleted` files only once they are older than the table's retention, not after
`--retain-secs` alone (`tier::settle`, on every purge call, so the past goes even when no change
follows), and records from where the table is still whole (`TableMeta::past_from`). An earlier
moment is refused by name. Keyed tables are refused, since compaction keeps only each key's newest
version.

A table CREATE OR REPLACE makes goes on with the past of the one it replaced (I2, 2026-11-28). The old
one is set aside for its retention, as a drop sets one aside for UNDROP, and the new entry names it
(`TableMeta::in_place_of`). `t AT (…)` before the replace reads it, its own columns and its changed
rows' old versions, back through earlier replaces, and `RESTORE` to then works when the columns are
the same. Once it is gone (its retention ended, or UNDROP took it back), that moment is refused,
saying so. A clone's past starts at the clone.

A view is read at a moment too (`v AT (…)`, 2026-12-02, V4 of the views design): its query as it
is now, with every table, materialized view and view in it read at the one moment, worked out once
(a version as given; a time or an offset to the microsecond). Each table in it gets a name of its
own within the view, registered for the view's plan alone and guarded as a plain read of the view
guards it, so a user granted the view alone is refused at its base table, as a plain read is. A
table's own `AT` inside the view keeps its moment. A view of files or a topic, which keep no past, a
temporary or system table in it, and another database's table by this database's version are
refused by name: read it `AT (TIMESTAMP => …)`, which that database's tables take. A subquery in a
FROM (`(SELECT …) AT (…) AS q`) and a CTE (`c AT (…)`) are read the same way: a CTE as its query with
each CTE it reads, as the query has them where it reads it, and either named by its query as the
front's every pass left it, so each table in it is guarded as a plain read of it is.

A whole database is read at a moment under a name of its own: `ATTACH shop AS nov1 AT (…)`, for this
database or one attached here (`attach_at.rs`). The moment is worked out once, when it is attached, and
kept in the attachment. Nothing is opened for it: `nov1.t` is `shop.t AT (…)` at that moment, and
`nov1.v` is `shop.v AT (…)`, read by the grants that read shop's. A table made after the moment isn't
there, and nothing is written into it (25006). No session switches to it: it is read by name, beside
the tables as they are.

**4. `RESTORE TABLE t TO VERSION AS OF n` (or `TIMESTAMP AS OF`, Delta's words) is one MERGE**
from `t AT (…)` (`past::restore`, where SQL comes in, so every door has it): matched by `_row_id`, a
row whose values differ gets the old ones (and keeps its id), a row made since goes (`WHEN NOT
MATCHED BY SOURCE THEN DELETE`), a row deleted since comes back as a new row. It is a change like
any other, so its own past is kept and another `RESTORE` undoes it.

**5. `CREATE TABLE c [SHALLOW] CLONE t` copies no file.** The source's log rows go to files first
(as a rename's do); then `c`'s entry (and its `{c}$deleted`'s) is `t`'s, in a folder of its own,
reading the log from its end, with `t`'s folder in `TableMeta::shares`. A file in a folder some
table shares is never deleted as one table's garbage (`tier::expire`): only the orphan sweep deletes
it, and it counts every table that lists files in a folder (a table, those kept to be undropped, and
every clone sharing it). So `t`'s merges, `c`'s merges and `DROP TABLE t` delete nothing the other
reads; the cost is that a shared folder's replaced files stay until the sweep (a day). A clone isn't
published (Delta and Iceberg name a table's files under its folder) and its past starts when it was
made (`past_from`). An `AT` clone is `CREATE TABLE c AS SELECT * FROM t AT (…)`, a copy.

## Consequences

- A `DROP TABLE` costs a tiering of the table's log rows (usually none: tiering runs every 10 s).
- A dropped table's files stay 7 days longer than before (its retention), unless the table says otherwise.
- A table made under the name of one still kept gets a folder of its own (`name__2`), as a table
  made under a renamed one's old name already did.
- Old lakes need nothing new. A dropped table's entry is a new catalog prefix, `dt/`, which older
  releases never read (ADR-039: no format change). An older release leading the lake does not know
  the kept tables either: its orphan sweep may take their files once they are a day old.
- Tests: `tools/history_check.py` (every part; the orphan sweep's counting of clones can't be shown
  in a test, as it deletes only what is a day old).
