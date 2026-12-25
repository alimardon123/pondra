# ADR-126: a join's few keys are looked up in the files first

**Date:** 2026-12-25 · **Status:** accepted, built · **Builds on:** ADR-109's parked draft (keys looked up in decoded batches), ADR-116 (a kept
view reads what changed)

## Context

A hundred rows joined to a table of ten million took 0.30 to 0.40 s and 0.9 to 1.4 CPU-seconds. So did a MERGE of them, an UPDATE … FROM them, and
each small change of a table that a kept view joins to a big one. The same hundred rows written by key (INSERT … ON CONFLICT, UPDATE or DELETE by a list of
keys) took 3 to 60 ms.

The join reads the hundred rows first and tells the big table's scan their keys. The scan skips the files and row groups whose span of keys holds
none of them. Keys from all over a table are in every span, so every column of all ten million rows was unpacked and handed to the join, which
kept a hundred.

DataFusion's Parquet reader can filter as it unpacks (`pushdown_filters`): the filter's columns first, and of the other columns only the pages with a row
it keeps. It is off, and must be: where many rows are kept, a page unpacked in bits costs more than one unpacked whole, up to 1.4 times the
query's time. ADR-109 tried the keys on every such scan, and was parked for the same reason.

## Decision

1. **A scan gets both ways to be read, and picks as it begins** (`keys_first::KeysFirst`, the last of the planner's rules). By then the join has read its
   build side, so how many rows that has is known, not guessed. Over the key's distinct values, which the catalog keeps, that is the share of the scan's
   rows that stay.
2. **The files say what it saves.** The page index of the scan's largest file says how many pages each column is in. The share of the rows that stay says how many of
   those pages hold one (`TableFileFormat::worth`). The key is unpacked whole, and so are the columns of the scan's other conditions that are smaller, for
   the reader takes those first. Where what is left is at most 0.45 of the work, the scan is read by its keys first; else as before. A scan that
   reads the key alone, or whose rows are narrow, is read as before.
3. **A few keys may have many rows** (one product with a third of the sales), and once a scan has begun there is no way back. So the filter is tried on
   32,768 rows in the middle of that file first, which reads a page or a few of the key, about a millisecond. The larger of the two shares counts. Keys that
   are many in other files alone are missed; those lie together, and rows that lie together cost no more to unpack than whole pages.
4. **It is the join's own filter.** No row the join would keep is left out, and the join still looks up each row it gets. So any type of key does, and two
   keys do. A condition or a key that may fail on some row (a division, a cast of a text) keeps the scan as it was: a condition below the join may be what
   keeps that row from it.
5. **Waiting is only for a build side that is read at once.** Most scans begin when the build side is in. One that a join reads ahead (its other side groups, sorts,
   or is a table with a primary key) waits only where the build side reads less than 1/64 of the scan's rows, and holds no join of each row with each and no
   call that is waited for (`ai_complete`): with those its rows don't tell its time.
6. **A key a table holds once says so.** The files of one round of a table with a primary key hold each key once, so its scan tells as many
   distinct values as rows. Their files keep no sketch of it.

DataFusion's own wait for a join's keys (`wait_complete`) looks, and then listens. Keys that come between the two are never heard of: 451 of 20,000 tries with
two threads. `join_filters::complete` listens first. The joins between nodes waited the same way, up to ten seconds; they use it now too.

## What it gives

One node on 4 cores, a table of 10 million rows with a text of 96 bytes, keys from all over it, read from files. Milliseconds, and CPU-milliseconds:

| | before | now |
|---|---|---|
| 1 key joined, the wide text read | 219, 620 | 20, 40 |
| 100 keys | 252, 660 | 92, 180 |
| 1,000 keys | 255, 650 | 227, 620 |
| 5,000 to 200,000 keys (read as before) | 238 to 304, 640 to 850 | 228 to 307, 570 to 790 |
| 1 product of 100,000 (100 rows) | 151, 380 | 31, 80 |
| 100 keys of a table with a primary key | 210, 730 | 42, 130 |
| MERGE of 100 rows from a table | 510, 1,900 | 98, 330 |
| UPDATE … FROM 100 rows, a table with a primary key | 530, 1,900 | 104, 340 |

TPC-H at scale 1 read from files: 1.001 of the time before (0.986 to 1.021), no query slower; TPC-DS's 99 queries: 0.986. The same answers.

A MERGE whose source tells no number of rows (`generate_series`) is as slow as it was, 1 to 1.8 s: the planner makes the big table its build side.

## What was considered

- **A MERGE's source read first, and its keys written into the statement** (`t.k IN (…)`). It would help MERGE alone, and it changes answers: a row filter or a
  column grant that the source's rows go through, a `now()` read twice, an empty source whose mistakes are no longer refused.
- **Keys looked up in decoded batches** (ADR-109). It saves the join's own work on the rows it drops, and not the unpacking, which is most of it.
- **The filter always on.** Slower where a tenth of the rows or more are kept.
- **A bet on the planner's estimate of the build side.** It is often ten times off; the count is there a moment later for nothing.
