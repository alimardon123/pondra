# ADR-137: CREATE INDEX writes a Bloom filter into each file

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-022 (stored column names), ADR-097 (what a file holds)

## Context

`CREATE INDEX` kept an index as an object and built nothing (round 34). A file's ranges answer a filter on a column its rows are ordered
by. On a column in no order, such as a `trace_id` in a table ordered by time, every file's range holds every value, and `trace_id = '…'`
read the whole column. Only a table's keys and its `CLUSTER BY` columns had a filter that could say no.

## Decision

1. **An index is a part of each data file, written with it.** For a plain column of text, whole numbers of 32 and 64 bits, decimals or
   binary, `CREATE INDEX` (with no method, `btree` or `hash`) puts Parquet's own Bloom filter in each row group, at 1% false
   positives. So it goes where its file goes: merges, clones, past versions, backups and shares need nothing new, there are no more
   objects in the bucket, no job keeps it, and other engines that read such filters use it too.
2. **Which columns is read from the index objects as a file is begun** (`index::built`), once a file or a statement, never a batch. The
   table's record holds no copy, so a rename, a dropped column, UNDROP, a clone or a transaction have nothing to keep in step.
   In a lake that a guest leads (`pondra sql`) no record says which indexes are on a table, so it reads every index.
3. **Files from before are read as they were.** An index speeds up what is written, or merged, after it is made. The notice says so, and
   what each key builds.
4. **Nothing for a column a filter wouldn't help**: dates and times (their ranges do), floats, booleans, 8 and 16 bit numbers, an
   expression, JSON, and the other methods. The notice names the reason.

An older node writes files with no filter, and one that reads a new file needs to know nothing: no new lake format.

## What it costs and gives

11.2 million real log lines (HDFS from Loghub) as three columns: the row's number, its block's id and its level. Four cores, local disk,
each query a new `pondra sql` process, the median of 8 in turns; main 5d78cb95 and this built the same way.

| | main | no index | an index on each column |
|---|---|---|---|
| `block = '…'`, a value not there | 129 ms | 128 ms | **36 ms** |
| `block = '…'`, 19 rows in 3 of the 11 row groups | 147 ms | 148 ms | **106 ms** |
| `level = 'INFO'`, nearly every row | 53 ms | 53 ms | 49 ms |
| `id = 5000000`, in the rows' order | 35 ms | 35 ms | 35 ms |
| `level = 'INFO' AND block LIKE 'blk_29%'` | 218 ms | 221 ms | 220 ms |
| INSERT of all rows (two runs) | 1.23, 1.14 s | 1.21, 1.18 s | 1.52, 1.47 s |
| The files | 49.8 MB | 49.8 MB | 74.0 MB |

Three filters cost a load a quarter more time. Of the 24 MB they add, the row number's is 22 MB, `block`'s 2.2 MB beside its 45.6, and
`level`'s 517 bytes: a filter is sized by its row group's distinct values, about two bytes each at a million, and numbers in order pack to
nearly nothing. So an index is worth having on ids and names that lie anywhere, and not on a column the rows are ordered by, which its
ranges serve. A table with no index writes the same bytes as before.

## Not done

- **Files written before the index.** A statement that writes them again is a proposal of its own.
- **A list of a column's words**, for `LIKE '%…%'`: `USING gin (c gin_trgm_ops)`, the next ADR. Until then its notice says nothing is built.
