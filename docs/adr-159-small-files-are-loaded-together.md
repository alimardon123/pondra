# ADR-159: COPY INTO loads small files that read alike together

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-029 (a file commit), ADR-156 (few rows into the log), invariant 337 (a file once a version)

## Context

`COPY INTO t FROM 's3://b/in/*.csv'` loads each file once a version, and did it with an INSERT a file: two plans, a Parquet file, a commit number reserved
and a commit, one file after the other. So a folder of many small files, which is what a program that drops one every few seconds leaves, cost by its files and not by its
bytes: 200 CSVs of 100 rows took 2,121 ms in memory, where one `INSERT … SELECT` over the same files takes 152. On a bucket each file waited for several
answers in turn. And the table was left with 200 files, which its upkeep then gathered.

## Decision

1. **The next files that are small and read alike are one INSERT** (`copy::Loading::together`): up to 1,000 files of up to 8 MB, 64 MB in all. Alike is: they fill the
   same columns of the table, each column is read as the same type, and their bytes show the same shape (a JSON's form, a comment mark), by each file's own
   sample, which is looked at as before, 16 files side by side. A CSV's columns are all told their type, which is the table's or text, so CSVs with one header
   are alike, also where a column is blank in some. A time is then read as text, as Postgres's COPY reads it: the same as the reader's own way, but for a time
   past a file's first 1,000 rows that is the first to name a zone, which a file read alone moves to UTC. A file that isn't alike starts the next one. The listing of them all is each one's, joined, so their bucket is asked nothing twice.
2. **One plan, with a part for each file** (`file_parts.rs`). The session is told to make as many parts as files and to share none, and the plan is looked at: each
   part must be one whole file with nothing over it but columns worked out row by row. So how many rows came of each file is counted as its part ends, and no
   reader has to say which file a row is of. The parts are read 16 ahead, and written in the files' order as one stream.
3. **One commit, with each file's own job mark and record** (`Files::loads`, `FileCommit::loads`). One of them loaded meanwhile, by another statement or this one sent
   again, refuses the commit whole, as any file commit with a mark that is there.
4. **Whatever is refused, they and the files after them are loaded one by one**, as they were: a value refused, a file loaded meanwhile, a plan of another
   shape, a leader from before (the route is a new one, `/cluster/files/together`, so it takes none of it). Nothing was recorded, so that way starts afresh. It
   loads the files before the bad one and names it, its line and its value, in the same words. So the fast way needs to be right only where it says yes, and a
   statement writes files in vain once at most. A leader's answer that was lost (40003, 08006) is the statement's error, as it was: the files may be in, and
   looked for again they would pass for ones an earlier statement loaded.
5. **Only into a table a bulk INSERT writes files for and does no more.** One with an enforced UNIQUE, checks that keep or leave out a row (their record names the load
   it came with; so do those of a view over the table), a FOREIGN KEY to itself (a file's row may name one of a file before it, never of one after), rows a view
   takes back, a filter on what its writer may insert, or another engine's format, is loaded a file at a time. So is `COPY INTO t FROM (SELECT …)`,
   whose query may say something of each file.

## What it gives

COPY INTO on 4 cores, one library with the change and one without (2026-12-26):

| Files | Lake | One by one | Together |
|---|---|---|---|
| 200 of 100 rows | in memory | 1,768 ms (2,174 CPU) | 258 ms (424 CPU) |
| 200 of 100 rows | a folder | 2,117 ms (2,150 CPU) | 155 ms (199 CPU) |
| 50 of 5,000 rows | in memory | 543 ms (718 CPU) | 186 ms (406 CPU) |
| 50 of 5,000 rows | a folder | 585 ms (555 CPU) | 100 ms (164 CPU) |

(The folder was measured second in a program that was warm by then.) On a bucket the waits go too, which these don't show: a file's Parquet file and commit
are two answers waited for, one file after the other, and are now two for them all.

## Rejected

- **Load several files at once, each as it was.** A commit a file stays, and they wait for one another at the lake's lock; and once one fails, files after it are in already.
- **Their rows into the log** (ADR-156), each with its record. It would be as quick for the smallest files and no help for those of a megabyte, and the log's commit
  would have to know of loads.
- **One read of them all with a column for the file's name.** Each reader would have to give it, and it would be built, sorted out and dropped for every row.
- **Take the first file's columns for them all**, with no look at the others. A JSON file says by its keys which columns take their DEFAULT, and a Parquet file's
  columns are its own, so rows would differ with the files they came beside.
