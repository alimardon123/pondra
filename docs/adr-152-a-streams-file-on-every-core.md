# ADR-152: a stream's file is encoded on every core

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-116 (a load's memory), ADR-132 (a frame is one stream)

## Context

`CREATE TABLE k AS SELECT * FROM df` took 500 ms for three million rows, on one core of four. A write has a file under way for each stream of its
query, and a frame is one stream, as an ORDER BY's rows are, a LIMIT's and a window's over a whole table. So one core sorted out each column's values,
packed them and compressed them: 80% of the statement's work.

## Decision

1. **A row group's columns are encoded side by side.** A Parquet file is its columns one after another, each encoded with nothing of the others', so
   threads can take a column each and the file is the same, byte for byte. `File` (`file_formats/parquet.rs`) holds what `ArrowWriter` holds, in the parts
   Arrow's own crate offers for this, and cuts the row groups where `ArrowWriter` cuts them. The last row group is ended the same way.
2. **Only where cores would stand idle:** a write of fewer streams than cores, and at least 1 MB of rows in hand. A stream's first batch is encoded on its own
   thread, so a small INSERT, a flush and a small MERGE do what they did. After it the rows come in handfuls of 4 MB, so a thread has more to do than its start costs.
3. **A process has one thread fewer than its cores for this, for all its loads together** (`spawns::helpers`). A load takes the ones that are free and never
   waits for one: ten loads at once run as they did, each on its own.
4. **The threads live for one step** (`std::thread::scope`, as the log's encoding has them): they are over before the step returns, so a stop, a
   failed CHECK or a full disk leaves nothing running and no file.

The rows' order, the row groups' rows and the file's cut by rows are the same. A cut by bytes (a row group at 64 MB, a file at 128 MB) is looked at after each handful,
where it was after each batch, so it may fall up to 4 MB of rows later.

**The commit a row was written by, `_version`, is packed by its number.** It is one number in a whole file, and the encoding it had took 27 ms and 340 KB a
million rows where that number has one byte that isn't zero (commit 5, commit 256), against 5 ms and 4 KB elsewhere: ZSTD's fastest level finds such
runs badly. `DELTA_BINARY_PACKED`, which Parquet has for runs, takes 9 ms and 4 KB for any number, and is used for these.

## Rejected

- **A task a column on the runtime, behind a semaphore.** Its columns have to be taken out of the file and put back, each task needs the file's rows shared with it, and one that waits for
  its turn can stall a load that holds another's.
- **The query's rows dealt over several files.** It would lose the frame's order, and leave small files.

- **Fewer helpers, for the sake of small reads beside a load.** A frame's load that uses every core does to them what the load of a stored table, an ORDER BY or a
  GROUP BY does already. Rows read by key over four connections while a `CREATE TABLE … AS` repeats, on four cores (alone their p99 is 0.5 ms):

  | the load | p99 of the reads, ms | the load, ms |
  |---|---|---|
  | one stream of 1.4 million rows, no helper | 1.6 | 197 |
  | one helper | 1.6 | 179 |
  | two | 3.2 | 141 |
  | three (cores less one) | 3.3 | 125 |
  | three, at nice 10 | 2.9 | 135 |
  | three, run only when a core is idle | 2.4 | 171 |
  | a stored table's 1.5 million rows, four streams, as before | 3.2 | 134 |

  Two helpers give up a third of the gain and leave the reads where three do. A helper ranked lower with the system may get no time on a busy machine, and the load
  waits for it. The queries' own threads, ranked lower, are what helps the reads (3.9 to 2.0 ms beside a GROUP BY at nice 10): a piece of its own.

## Measured

Three million rows from Python (two whole numbers, a double, a text of 1,000 values), in process on four cores, in one program with the helpers off and on in turn, medians of five, milliseconds:

| | one core | every core |
|---|---|---|
| `CREATE TABLE … AS`, in memory | 531 | 369 |
| `CREATE TABLE … AS`, a folder | 519 | 336 |
| `INSERT` of them, in memory | 534 | 354 |
| `INSERT` of them, a folder | 522 | 332 |
| `INSERT` of 1,000 rows, in memory and a folder | 6.6 and 8.9 | 6.7 and 8.1 |
| `INSERT` of one row, in memory and a folder | 1.0 and 1.4 | 0.9 and 1.5 |
| `CREATE TABLE … AS` of 200 columns, 300,000 rows | 2,770 | 2,270 |

About 130 of each of the first four is the frame's way into the node, on one core (ADR-128 takes most of it away). The CPU time is the same (550 to 610),
and so is the memory at its peak for the 200 columns (2.8 GB, nearly all of it the frame's own way in). What a stream holds for this is bounded: the 4 MB of rows
being encoded and the 4 MB fetched meanwhile.
One thread more than cores for the columns gave nothing (359, 344, 330, 324), so the thread that notes the rows counts as one of them.
