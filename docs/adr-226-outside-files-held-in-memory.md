# ADR-226: files outside the lake are held in memory by their version

**Date:** 2027-01-01 · **Status:** accepted, built · **Builds on:** ADR-211 (a Parquet file read with less copying), ADR-221 (a query over files is planned as one over tables is)

## Context

A table's columns that queries come back to are held in memory, decoded (`hot.rs`). A Parquet file that a query names by its path was decoded anew each time, so the
second look at a folder cost what the first did. The reason was a good one: a lake's file never changes, and a file outside it may be written anew under the same name.

But every statement lists the files it names, and a listing says which version of each one it is: ADR-221 already trusts it with what the files were found to be.

## Decision

1. **The hot columns hold a file outside the lake under its path, its version and the store it is read through** (`DataFile::version`, `hot::key`). The version is the
   listing's e-tag. A file with none or a weak one, or changed less than two seconds before it was listed, has no version and is read each time.
2. **By the rules a table's files have:** the second scan of a file starts the load of the columns it asked for, once its query is over, one file at a time, and only
   where there is room. (In a lake held in memory too, where a table's file is loaded after its first.) Outside files have a turn of their own to fetch in: a table's load never waits
   for a download.
3. **Of that version and no other.** The answer to each request of a load has to name the e-tag, else what was read is thrown away.
4. **Held for who may read it.** What the store was opened with (a secret, a connection, a cloud role) is part of the key, and a load reads through that store or not at all
   (`ext::opened_as`): each caller's statement puts its own in the one place a bucket has. One that may list a bucket, and not read a file, never gets from memory what another one
   loaded. What files were found to be (ADR-221) is kept by it too.
5. **Only columns that are in the file as the table has them.** A text may be kept another way; any other difference (a time of 96 bits, a column declared as another type, a struct) is its
   reader's to settle: that column stays read from the file, and is noted so (`Column::unread`). So is a file with more to it than its rows: a folder's values, deleted rows, columns by their ids.
6. **First the footer, then the bytes of the asked columns alone** (`Columns::footer`, `OpenFile::lacks`), once it has said that there is room for what they decode to: a file outside the
   lake may have five gigabytes and a thousand columns. They are held while they are decoded (`Parts`).
7. **A file that can't be decoded ends its own load.** Anyone may have written it, so a panic over it is that load's error and not the node's, and that version isn't loaded again.
8. **The lake's own tables come first** in the one budget (`State::room`). An outside file's columns take the room that is free, and that of other outside files unread for a minute. A
   table's take an outside file's whenever that was read, and when the node gives memory back, outside files' go first.

## Measured

@@TABLE@@

## Not taken

- **Loading at the first read.** Most files outside the lake are read once: a backfill, a look.
- **Asking the store for the version again once a load has its bytes.** A file can change and change back between; each answer names its own version.
- **Holding a Delta or an Iceberg table's files so.** They never change under their names, so they could be held without a version; their columns go by ids and have rows deleted, which a
  later step may take.
