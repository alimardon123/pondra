# ADR-150: the hash tables of joins and groups keep entries of half the size

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-099 (DataFusion with changes of our own)

## Context

A query in memory leaves cores idle where one of them builds a join's table alone: 13 of the 72 ms of TPC-H's q9, 12 of q21's
46, 14 of q7's 31. The side built is gathered into one table that every core then looks in, and DataFusion filled it row by row
through a boxed iterator, each entry 16 bytes: the key's hash, whole, and the row in 64 bits' worth of space. A table of a million
rows was 32 MB, which no core's cache holds, so most of what filling it and looking in it took was waiting for memory. A GROUP BY
kept 16 bytes an entry the same way: the group's number and the hash.

## Decision

`datafusion-physical-plan` becomes the ninth crate taken with changes of our own (ADR-099), and its three tables that most queries
use keep 8 bytes an entry, or 12.

1. **A join's entry is one number** (`joins/join_hash_map.rs`, `PackedRows`): the row in as many low bits as the rows need, and as
   many of the hash's low bits as fit above it, 44 for a million rows and never fewer than 33. A side of more than 2^31 rows keeps
   the hash and the row whole, as before.
2. **Two keys whose hashes look the same in the table share one chain of rows**, as two keys of one hash always did, and the
   comparison of the keys, which every match goes through, tells them apart. This is right only while an entry keeps every bit of
   the hash that says where the table starts to look (its lowest ones). The first form kept the hash's two halves folded into one:
   three keys could then lie so that a row was put in one chain and looked for in another, and a join lost it. It was found by
   reading, not by the crate's 1,696 tests, and has its own now. It is right also only while
   nothing leaves the table and it never grows (`grown` refuses that): a key goes into the first empty place of its walk, so what a
   look passes before it finds an entry stays as it was. In a page that matters: hashbrown compares its marks there in plain
   integers, where a neighbour of a true match may look like one too, and the answer is the same for every look all the same.
3. **The chain is made when a key is met a second time.** Most sides built are unique by their key, and their table then has no
   chain at all, 4 bytes a row less; the quick way to look in such a table, which DataFusion had, no longer has to count first.
4. **The rows go in by a straight loop**, from the last to the first as before, so a key's rows come out in their order.
5. **A GROUP BY of one number column keeps half of the value and the group's number, 4 bytes each**
   (`group_values/single_group_by/primitive.rs`). While the values met so far differ only in that half, which is nearly always
   (keys, dates, codes), an equal half is an equal value and the values aren't read. The first value that differs elsewhere turns
   the entries into halves of their hashes, once, and from then on an equal half has its value compared, as before.
6. **A table of groups grows from its own entries.** The place of an entry comes from its half alone, or from the value that the
   half makes whole. The first form filled a larger table from the values, in the order of the groups: at a random place each time,
   and a GROUP BY of 6 million keys took 15 to 30% longer than before.
7. **A GROUP BY of several columns keeps the whole hash and the group's number in 12 bytes** (`multi_group_by/mod.rs`), and looks
   once for a new group, not twice. With half a hash its entries were 8, and from some 65,000 groups on two rows were taken for the same until
   their columns were compared, when the rest of the batch had its numbers. Groups must be numbered in the order they are met: a
   `WITH RECURSIVE … UNION` knows its new rows by that, and 653,082 of a million came back. A reader found it, not the crate's
   tests; it has its own now.

No answer changes, nor the order of a join's rows.

## What it gives

Two programs built alike from the same commit, with the published tables and with these, 4 cores, a server each, every query on
each in turn; medians in ms.

| In memory, keys at random places | Before | Now |
|---|---:|---:|
| 6 M rows joined to 4 M, keys unique | 105 | 96 |
| The same, one key there twice | 107 | 97 |
| 6 M rows, those whose key is among 4 M | 85 | 77 |
| GROUP BY one column, 6 M groups | 93 | 88 |
| GROUP BY one column, 1 M groups | 45 | 43 |
| GROUP BY two columns, 6 M groups | 136 | 125 |
| GROUP BY two columns, 1 M groups | 61 | 58 |

TPC-H at scale 1: in memory 0.984 of the time (51 rounds; q9 0.87), from files 0.976 (21 rounds; q9 0.93). TPC-DS at scale 1 in
memory: 0.993 (9 rounds). No query is slower beyond what two runs of one program differ by: q1 read 1.05 in one run and 1.01 in the
next, and the profile shows that it uses none of these tables.

## What was weighed

- *A table in 16 parts, filled by every core at once.* It fills in a third of the time, and each look costs 1 to 2 ns more, for
  every row of the other side: those are many times more rows.
- *A table of our own* (places tried one after another, or buckets of a cache line, 8 bytes an entry): quick to fill, and a look
  took 1.5 to 3 times as long as in hashbrown's, whose 16 marks are compared at once.
- *Output with no branch* (each match written, kept or not): slower, as each write waits for the look before it.
- *The side built made one batch on a second core while the first fills the table*: even (1.003 over the six queries with the
  largest sides).
- *Looking the table's rows up by their place where keys are dense enough* (DataFusion does from a density of 0.15): with a lower
  limit q9 took 1.57 and q21 1.31 times as long, as the wide table is colder than the hash table.
