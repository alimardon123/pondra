# ADR-101: a kept view's own reads have a share of memory, and its joins start from the change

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

There was a second cost, which the first hid. A kept Q5 joined each change in the order the view is written: customers to their
orders, those to the lines. Nothing had told the planner how many rows a change has, and it orders joins only when it knows
every input's size (`optimize::JoinOrder`). So each append of 250,000 lines built a hash table of all customers to meet a few
thousand orders: 1.5 million at scale 10, 15 million at scale 100, on one thread, 60 times a batch.

## Decision

1. **What only the node's own work reads is held within an eighth of the held columns' budget** (`hot::OWN`; a sixteenth of
   the machine's memory: 1 GB of 16). A view whose tables' read columns fit in it is kept as fast as before. A bigger one
   reads the rest from its files.
2. **A column belongs to the queries from the first one that reads it** (`Col::asked`), and leaves the share. What people's
   queries read is held as it always was, within the whole budget. A new file takes that over from the table's held ones for an
   hour after the last such query (`hot::LATELY`): one look at a table must not hold its columns outside the share for good.
3. **Past the share nothing of a query's makes room for it:** a new column of the node's own work takes the place only of
   one of its like that nothing read for a minute.
4. **A file being written keeps the columns its table is held with, those queries asked for first:** where the share is
   full it goes on with these alone (`Keeping`).
5. **Who asks is known where the session is made** (`hot::Seen::waited`): the node's own principal is a view's upkeep, a
   merge, a task's look, and a session with no statement of its own is the node's too, unless a statement's plan made it. A query
   spread over nodes runs its parts as that principal, so each part says whether the query was the node's own (`Slice::own`).
   What a statement hands over whole counts as the node's own as well: an UPDATE forwarded to the leader, a constraint's look
   at its table, a task's SQL. Those read as before and hold less.
6. **A change says what it is before it is joined** (`sketch::statistics`, `fresh::New`): how many rows it has, and about how many
   values each column holds that can be a join key. That is told from at most 2,048 looks at its rows, spread over all of them,
   each with the row after it: how many values come again tells how many there are, and how often a value follows itself tells a
   sorted column (`sketch::Looks`). `JoinOrder` then starts from the change, by its own rule and margin: nothing here knows of
   views.
7. **A column whose rows mostly hold a value of their own is told as one fewer than its rows.** "As many values as rows" is a
   table's key to the planner, which these rows needn't be: a key's change holds some of its values, not all. Left untold, it
   counted a value for each row of a join it had been through, and customers already joined to 800 suppliers each looked like 800
   times as many customers.
8. **A table mostly in its log has an unknown size** (`query::mostly_logged`), where it told its files' rows alone: customers just
   loaded were told as none, and every join began with them. Unknown, the order is as written. Told by what the node noted of the
   log where that is enough, with no read (`Catalog::named_in_log`); a table with 100,000 rows in files is told by them.
9. **A union has its inputs' values**, each column's added up by place, where it told its rows alone: a table with a few changed
   rows beside its files is read as one.
10. **A change's keys are looked up by the block** (`kept_keys::among`). A changed supplier or customer asks a few keys of every
   line item held, and that look was a third of the change's CPU. Rows beside each other mostly have keys beside each other, so
   64 rows with none of the keys are told by a word or two of the join's bits. Where keys are scattered, a row's look takes half
   the time it took (0.65 ns against 1.2): the mask is filled by shifts of one.

## What was weighed

- *Hold nothing for the node's own work.* The least memory, and simplest. Small changes to a kept view would read their files
  each time.
- *Hold a file once it was read three times, seconds apart* (what memory costs against a decode: about six seconds). Tried:
  as fast as holding everything at scale 10, with the same memory there. It leaves the peak to how often changes come,
  and a view changed twice a minute would read cold with memory to spare.
- *A smaller budget for everything.* Queries people wait for would pay for it.
- *Tell the count alone.* Tried first: new customers then met every supplier of their nation before their orders, as nothing said
  that 150,000 customers live in 25 nations. The node ran out of memory. A count without its columns' values is worse than none.
- *Tell its values from the first rows, or from a few runs of them.* Tried too: a column of 300 to a few thousand values came out
  as many times too few or too many, by the order the rows came in.
- *Read every row for its columns' values.* Exact, and a cost on every change for what 2,048 looks show within a third.
- *Keep the joins' state in memory between changes*, as Feldera does. Left for later: it buys time with the
  memory this record is about.
- *A setting.* The share follows the machine, as the budget does; `PONDRA_HOT_GB` moves both.

## What it gives

Measured 12-23 on a machine of 4 cores and 16 GB, TPC-H Q5 kept, each answer compared with the query's own.

| | Before | Now |
|---|---|---|
| Scale 10, a batch of 0.1% of every table | 0.84 s, 3.3 s of CPU (12-19, 8 cores and 64 GB) | 0.25 s, 0.54 s of CPU |
| Scale 2, the same | 0.19 s, 0.50 s of CPU | 0.15 s, 0.36 s of CPU |
| Scale 10, five batches of a tenth, both programs up and taking turns | 21.5 s, 48.7 s of CPU | 20.5 s, 46.4 s of CPU |
| Scale 10, ten batches of a tenth: memory at its peak | 3.4 GB | 3.5 GB, 3.0 with half the share |
| One row written into a table that kept joins follow | 1.2 to 4.5 ms | 1.2 to 4.6 ms |

Right after a load, while its files are still being merged, the scale-10 batches of 0.1% took 0.51 s and 1.26 s of CPU: the
prices, read from files, had no room in the share beside the keys. Feldera 0.392 took 0.49 s and 0.95 s for those batches on
the 8-core machine, holding 6.5 GB.

At scale 10 the peak is the load's own. What the share is for shows where the tables' columns outgrow it: scale 100.

No query is slower: TPC-H from memory 0.99 of the time before, in doubles 0.98, from files 1.0; TPC-DS 0.99; a lookup by key
0.87.
