# ADR-221: a query over files is planned as one over tables is

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-099 (DataFusion with our changes), ADR-211 (a Parquet file read with less copying)

## Context

With ADR-211 the four cores are busy while a query reads its files, and what is left is the time before the first row: 304 ms of the 2,561 that TPC-H's
22 queries take over Parquet files at SF1, on one core. A statement that reads nothing of one file took 5.1 ms, one that joins two took 7.5. A profile
of it named three things done for each statement, whatever it asks:

- **Each table of files was planned as a query of its own**, with every optimizer rule, and that plan put into the statement's.
- **Each file was found out again.** The listing is needed, since anyone may write to the folder. But then the file's footer was turned into columns, rows and
  ranges once more, and its columns' names and types written as text and read back, for files that were the same as a second ago.
- **The session's functions were copied**, four maps of some 900 names in all, each time DataFusion clones a session: a dozen times a statement.

## Decision

1. **Files with no deleted rows are scanned in the statement's own plan** (`scan::plain`, `query::Pruned::outside`), as a table's own files are. A table with rows
   deleted by position or by value is still a query of its own, since its rows take more than a scan, and so is one whose columns go by their ids (Iceberg's).
2. **What a table of files was found to be is kept while its files are the same** (`seen_files.rs`): by the table's name (its paths, format and options) with the
   listing it was found from. The next statement lists the files as before, and takes what is kept only where each file's name, size, time and e-tag are
   as they were. A file with no e-tag or a weak one, or one changed less than two seconds before it was listed, isn't kept: a file system's clock goes by steps, so another
   write could leave the same time. It is kept by the secret, connection or cloud role the files are read with too: one that may list them may not be one that may read them. Nor is a table whose statement writes types out (`columns`, `hive_types`, `types`) in a session with settings of its own: a
   TIMESTAMPTZ is in its time zone. 32 MB at most, charged to the lake's memory and given back when the node needs it.
3. **A session's clones share its functions** (our copy of the `datafusion` crate, `session_state.rs`): a map is copied when a clone adds or drops a function.

## Measured

@@TABLE@@

## Not taken

- **Skipping the listing too** for a second or so: a file written just before a statement must be in its answer.
- **Keeping an extension's formats:** its next version may read the same bytes another way.
- **Keeping it on the bucket.** It is made again from the footers in milliseconds, and a node that starts has none to trust.
