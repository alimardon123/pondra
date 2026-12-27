# ADR-167: a group of several columns is one number

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-099 (DataFusion with changes of our own), ADR-150 (entries of half the size)

## Context

A GROUP BY of several columns with many groups (sales by item and store, 1.5 million of them at 5 GB) took 1.2 to 1.8 times what DuckDB takes. A
third of that time went into one thing: DataFusion's table of several columns hashes each of a row's keys, and where it finds an entry with that hash
it compares the row's keys with the group's, column by column, each in an array of its own. With a million groups each of those reads is a wait for
memory.

Yet the keys themselves are small. An item's number, a store's and a month's take 25 bits together, and a brand's name is one of a thousand.

## Decision

`GroupValuesPacked` (`datafusion-physical-plan`, `aggregates/group_values/packed.rs`) groups by several columns of whole numbers (integers of any width,
dates, times, timestamps, DECIMALs of 18 digits or fewer) and texts.

1. **A row's keys are put together in one number of 64 bits**: each value less its column's least, plus one, in as many bits as the column's
   values take; NULL is 0. Two rows have one number exactly where every key is the same, so no key is compared again.
2. **A text is a number too: its place among its column's texts**, in the order they are met. Those are few and stay in a core's cache,
   where the groups don't, so a text is hashed and compared there once a row, and never beside the groups.
3. **That number's group is found as one column's is** (ADR-150, point 5): one hash, one look at an entry of 8 bytes. While the numbers take 32
   bits or fewer, the entry holds all of it, and nothing else is read.
4. **The ranges come from the rows.** The first batch gives each column its least value and its bits. A value outside has the columns' ranges
   taken wider, by more each time, and the groups' numbers written again, in their order, so each group keeps its index.
5. **The groups go on in DataFusion's table of several columns** where one number can't hold them or doesn't pay: past 64 bits; where the
   groups were written again more than twice for each row (a column that grows, beside others that leave it no room); and where a column's
   texts are many. Many is more than 65,536 texts or 16 MB of them, which no core's cache holds, and twice as many beside another column of
   texts, since the columns' own table compares each of them (TPC-DS q67 at 5 GB, its 54,000 products beside four columns of texts, takes
   0.84 of the time so; q23, whose 54,000 items stand beside numbers, would take 1.11). The first rows tell: among n rows with T texts to
   choose from a text is met again some n²/2T times, so where it hardly is (a customer's name is each row's own) the rows go to that table
   before any was grouped.
6. **Each group keeps its index in that change too.** DataFusion's table numbers the rows of one batch out of their order where two have one hash and different
   keys, and that is no rare accident: a NULL leaves a row's hash as it was, so `(1, NULL, 5)` and `(1, 5, NULL)` always have the same. So the
   groups are put into it as they stand (`take_groups`), not looked up.

The same out-of-order numbers were a wrong answer elsewhere: `WITH RECURSIVE … UNION` took a row for a duplicate when its group's number was below
one before it, and so lost every row that came between such a pair, silently. It now keeps the first row of each new group, whatever order
their numbers come in (`new_groups_mask`).

It stands where DataFusion chooses a table for a grouping's keys (`new_group_values`), so every aggregate has it: the partial one, the final one, the
single one, and our own (`sets_once`, `keys_once`, `first_rows`). Input that comes in the groups' order keeps DataFusion's streaming table.
