# ADR-149: a table's key may be of any kind for its one scan

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-146 (a scan leaves rows out by key), ADR-147 (a keyed table is one scan), ADR-148 (a kept GROUP BY's answers are one scan)

## Context

ADR-146 to 148 read a table with a primary key, and a materialized view that groups, as one scan that leaves out the rows replaced since. They did so for a key that is one whole number or one date: such a key is
looked up by its value, in a sorted list and a table of bits. Most keys in use are not: a user's id is a text, a view is grouped by day and channel, a table is keyed by tenant and order. Those were read as before,
by a query of their own that groups every row. A sum over a view of a million groups by a number and a text took 56 ms and 181 ms of CPU, where the same view grouped by the number alone takes 3 and 4.

## Decision

1. **A key that is no whole number is found by a hash, and then compared itself** (`row_keys::RowKeys`). Each key's 64-bit hash and its place among the rows it came with are put side by side by the hash's high bits, with
   the table of bits before them that tells most rows that are no key's. A row that has a key's hash is compared with that key, column by column. So two keys of one hash are two keys, and nothing rests on luck.
2. **The keys stay where they are.** They are the columns the scan of the keys gave, or the log's rows: a key takes 24 bytes beside its columns, 48 as they are put in order, and a statement's keys are counted against its memory, as are
   the log's rows it copies.
3. **What goes by a key's number goes by the number that stands for it** (`row_keys::Numbered`): which of a log's rows a later one replaced, and the commit up to which a group's rows are gone. A whole number stands for itself; any
   other key has the place it was first met at, told by DataFusion's own table of groups. One way for both, with one place that says which it is (`row_keys::is_number`).
4. **A set of keys is of numbers or of rows** (`left_out::KeySet`), and a scan leaves rows out by either. Files whose keys are numbers are still told apart by their least and greatest; for others every generation is asked.
5. **Few rows are hashed.** Hashing a batch's texts takes longer than all else a scan does. So a glance goes first where it tells most rows (`row_keys::Glance`): bits by a number that costs nothing to read, a text's length and first four
   bytes or a number itself, of the key's column that tells most keys apart; it is dropped for a set once it has told fewer than three rows in four. And the query's own filter may go before the keys, over rows still in the scan's
   narrow form (`unread::Unread::later`): whichever of the two drops rows faster is found on the first batches, as for a join's keys. A filter that could fail on a row (`60 / x = 60`) is asked only of rows that stand.
6. **NULL is as it was**: a key as any other in a GROUP BY's answers, which meets nothing in a table's.

Taken are texts, binaries, whole numbers of every width, decimals, booleans, dates and times. Not a float (SQL takes -0.0 for 0.0, whose bytes differ), a jsonb (`1.0` is `1`), an interval (a month may be thirty days), or anything nested: a table with
such a column in its key is read as before.

## Rejected

- **Rows in Arrow's row format, sorted** (each key one string of bytes that compares as the key does): files in the key's order could be asked by their first and last row. But a view's first filling is in no order, turning a million
  keys into bytes costs more than hashing them, and it holds them all a second time.
- **DataFusion's hash join as it is**: it was the way before; it reads all of the older rows' columns made wide, and is planned as a query of its own.

## What it gives

TABLE
