# ADR-139: REINDEX, an index for the files a table already has

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-137 (Bloom filters), ADR-138 (word lists), R1b (merges outside the lake's lock)

## Context

An index is a part of each data file written while it exists. A table that was full before its `CREATE INDEX` got nothing from it: its
files are read as before until a merge happens to write them again, and a full-size file is never merged.

## Decision

1. **`REINDEX TABLE t` and `REINDEX INDEX i`**, Postgres's words. The first builds what all the table's indexes build, the second what one does. It
   answers once it is done, with how many files it wrote again. `CONCURRENTLY` and `VERBOSE` are read and change nothing: no reader and no
   writer waits for it. `REINDEX SCHEMA`, `DATABASE`, `SYSTEM` and `TABLESPACE` are refused by name. `CREATE INDEX`'s notice names the statement
   where the table has files already; `CREATE INDEX` itself stays a commit of its record, and never starts hours of work unasked.
2. **A file's footer says whether it lacks something** (`parquet::lacks`): a Bloom filter in each row group, and the word lists' key, which now also
   names the columns asked for that got no lists (`none`: ids or hashes). So a second REINDEX writes nothing, and one that was stopped goes
   on from where it was (invariant 604). Nothing is added to a table's record.
3. **One file for one.** Each file that lacks something is copied, its rows as they lie, with no sort, cut or merge, and the copy takes its place in the
   table: the same order number, partition and completeness, so nothing that reads the table, its past or its changes can tell (invariant 603). A
   keyed table that other engines read is compacted whole instead, since its files name each other's rows by position.
4. **In rounds, on every node, outside the lake's lock.** A round copies up to 128 files or 512 MB a node, on half of each node's cores and within the
   memory a merge may take, and commits. Each copy lands by itself: one whose file changed meanwhile is let go and made again. Between two rounds
   the table's own upkeep has its turn: compaction, a changed table's folds and purges, publishing, and the old files' retention.
5. **Two looks.** The second finds files committed since the first by a write that began before the index, or by a node of an older release, and copies
   those on the leader.

## What it costs and gives

@@NUMBERS@@

## Not done

- **Small sealed files stay as many as they were**: a copy is not a merge.
- **REINDEX of a schema or a database**: a table at a time.
- **Through the bucket's inbox** (a program that can't reach the leader): refused by name.
