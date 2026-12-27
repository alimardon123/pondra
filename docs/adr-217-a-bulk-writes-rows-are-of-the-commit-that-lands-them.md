# ADR-217: a bulk write's rows are of the commit that lands them

**Date:** 2026-12-27 · **Status:** accepted, built · **Replaces:** the stamped files of ADR-020 and ADR-029 §7 · **Builds on:** ADR-029 §1 (a file's lineage), ADR-156

## Context

A write of more than a few rows into a table with no key (`INSERT … SELECT`, `COPY INTO`, `CREATE TABLE … AS`) writes Parquet files, and one commit
records them. Its files held their rows' system columns, so the writer needed the rows' `_version` before it wrote the first of them: it reserved a
commit number as it began. Other writes took the numbers after that one while it ran, and landed first.

So a row's `_version` could be older than what a reader had already read. On one node, six million rows inserted beside single ones: the last single
row a reader saw was of commit 84, the six million landed after it, and said they were of commit 3.

- Whoever reads up to a commit and asks for what came later (`SELECT … FROM changes(t) WHERE _version > 84`) never got the six million rows.
- `t AT (VERSION => 84)` held six million rows that nobody saw at 84.
- A table that a view or a task follows was known to need the right number, so its files went without system columns. A view made while the files were
  written sent the whole write back to begin again.

The reservation is also a commit of its own, a round trip to the bucket, and four columns were made, encoded and stored for each row.

## Decision

1. **A bulk write's files hold no system columns, whatever follows their table.** The commit that lands them gives them a lineage, as it gives
   another engine's files one: a first row id, the commit's number, its time (`adopt::with_ids`, `log::stamp_file`). Nothing is reserved before.
2. **The lineage says the file is ours** (`Lineage::ours`): it holds the table's columns under their stored names, so whatever asks for no system column
   reads it as any other file (`DataFile::plain`): planned from its catalog entry, held in memory by column, cut into byte ranges over the
   nodes. A read that names a system column works it out from the lineage and each row's place in the file, over ranges too.
3. **A merge writes the columns into its file**, as it did for another engine's.
4. **A node from before 0.91 still sends stamped files** while a cluster is upgraded. The leader records them with a lineage and passes over what they hold.

Files written before keep the numbers they have.

A row's id then goes by its place in its file, which a file format may not give (`TableFileFormat::numbers`): Parquet's reader does, Vortex's
doesn't. A bulk write's file in such a format holds each row's place as a column of its own (`file_formats::PLACE`).
A stamped file of such a format from an older node has none, so its rows' ids can't be read while a cluster is upgraded: no build we ship has one.

A row view's files keep the ids they have: its filling writes its source rows' own, by which each later change of the source finds its row.

`CREATE OR REPLACE TABLE … AS` fills a table aside and puts it in place by a second commit: its rows are of the first, as they were.
Who read up to a commit between the two finds none of them by `_version`: the table is another one, to be read whole (`made` says since when).

## What it gives

@@TABLE@@

## Not chosen

- **Reserving later.** The rows are written before the commit is made, so any number in the files is older than the commit's.
- **A lineage only where another commit came between.** A reservation moves the number a reader has read up to, even on a lake where nothing else is
  written, so nearly every write would need one.
- **`_version` left as it was, and readers told to go by files.** The rows are what a reader of SQL has. A merge of files loses which commit each came by.
