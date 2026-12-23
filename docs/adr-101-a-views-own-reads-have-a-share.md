# ADR-101: what only the node's own work reads is held within a share of memory

**Date:** 2026-12-23 · **Status:** accepted, built · **Builds on:** ADR-091 (memory holds what is read), ADR-089 (a load
never waits for its files), ADR-097 (numbers are packed)

## Context

A node holds the columns its queries read, decoded, up to half of its machine's memory. A view kept current reads too: each
change to one of its tables is joined with the others' files. Those reads counted as any query's, so after two changes the
columns were held, and every new file kept them as it was written. For TPC-H's Q5 kept over ten batches that was 1 GB of
memory at scale 10, and at scale 100 most of a node's peak: 22.7 GB, where Feldera held 8.3.

It bought little: at scale 10, 42.3 s for the ten batches with everything held against 45.7 with nothing held, and nobody
waits for those reads as they wait for a query. But it isn't nothing either. A small change to a view over small tables is
read from memory in a fraction of the time, and that is the common case.

## Decision

1. **What only the node's own work reads is held within an eighth of the held columns' budget** (`hot::OWN`; a sixteenth of
   the machine's memory: 1 GB of 16). A view whose tables' read columns fit in it is kept as fast as before. A bigger one
   reads the rest from its files.
2. **A column belongs to the queries from the first one that reads it** (`Col::asked`), and leaves the share. What people's
   queries read is held as it always was, within the whole budget.
3. **Past the share nothing of a query's makes room for it:** a new column of the node's own work takes the place only of
   one of its like that nothing read for a minute.
4. **A file being written keeps the columns its table is held with, those queries asked for first:** where the share is
   full it goes on with these alone (`Keeping`).
5. **Who asks is known where the session is made** (`hot::Seen::waited`): the node's own principal is a view's upkeep, a
   merge, a task's look. A query spread over nodes runs its parts as that principal too, so each part says whether the
   query was the node's own (`Slice::own`).

## What was weighed

- *Hold nothing for the node's own work.* The least memory, and simplest. Small changes to a kept view would read their files
  each time.
- *Hold a file once it was read three times, seconds apart* (what memory costs against a decode: about six seconds). Tried:
  as fast as holding everything at scale 10, with the same memory there. It leaves the peak to how often changes come,
  and a view changed twice a minute would read cold with memory to spare.
- *A smaller budget for everything.* Queries people wait for would pay for it.
- *A setting.* The share follows the machine, as the budget does; `PONDRA_HOT_GB` moves both.

## What it gives

NUMBERS
