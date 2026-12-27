# ADR-192: a join's keys, in one table of bits

**Date:** 2026-12-27 · **Status:** accepted, built · **Builds on:** ADR-099 (DataFusion with changes of our own), ADR-150 (entries of half the size)

## Context

A hash join tells its other side which keys it has, once it has built, so that rows without one are dropped before they are grouped, sorted or
dealt out (DataFusion's dynamic filter; `KeysExec` is where our plans check it). A join of a million rows or more builds in parts, a hash table each,
and its filter then was a `CASE`: hash each row's keys as the rows are dealt out by, to know its part; pick each part's rows out of the batch;
compare them with that part's least and greatest key; hash them once more, and look in that part's table. For two texts and a date that is about
70 ns of a core a row, more than grouping them takes: TPC-DS q38 at 5 GB spent a sixth of its time so. And what holds ranges (a file's row
groups, a hot column's batches) can't read a range inside a `CASE`, so it skipped nothing.

## Decision

`KeyBits` (`datafusion-physical-plan`, `joins/hash_join/key_bits.rs`) holds the keys of all the parts as one table of bits.

1. **Each part puts its keys' hashes in as it builds**, the ones it makes for its own table. All parts write one table, without a lock.
2. **A key is three bits of one word of 64**, the word picked by the hash's upper bits, the three by its lower ones: one hash and one read of
   memory a row, whatever its part. A key that is in is always found. Of others 1 to 4 in 100 pass, and the join drops them, as it does
   those that come before the filter is there.
3. **The filter is a range and that look**: between the least and the greatest key of all the parts, for keys that are whole numbers, dates,
   times and DECIMALs, then the bits. The range stands outside, where a scan reads it.
4. **The bits' room is 1 to 2 bytes a key**, counted against the query's memory, asked for only once the part's own table has what it needs.
   The first part done makes them, for as many keys as it has in each part that hasn't said it is empty.
5. **The `CASE` stays where the bits don't hold**: no memory for them, a part that was given up before it built, or many more keys than the
   first part led to expect (over half the bits set). A join whose rows are all in one part asks that part's table, as before.
6. **A NULL key** is dropped where it equals nothing, and looked up where it equals a NULL (`IS NOT DISTINCT FROM`, `INTERSECT`).

## Measured

In a node of 4 cores, the program with this beside the one without, each first in half of the rounds:

| | all queries | moved the most |
|---|---|---|
| TPC-DS, 5 GB | 0.993 | q38 0.77 (160 to 119 ms); of those with big joins q64 0.94, q14 0.95 |
| TPC-DS, 1 GB | 0.995 | few joins there build in parts |
| TPC-H, 1 GB | 0.991 | q20 0.94, q5 0.94 |

The 22 queries that came out slower than 1.03 in that were run again, 11 rounds at 5 GB and 21 at 1 GB, each program first in half: 1.008 and 0.999
over them, the slowest q70 at 1.04 at 5 GB, which has no join built in parts, and 1.01 at 1 GB.

## What else was weighed

- **Look in the parts' own tables, one after another.** One hash serves all, but each row that no part has is looked up in every one.
- **Two, four or five bits a key** in one word: 1.7 to 5.4, 0.6 to 3.4 and 0.4 to 3.3 of other keys in 100 pass, beside 0.8 to 3.8 with three.
- **Bits for a join that builds in one table too.** Its table is asked once a row already, and answers exactly.
