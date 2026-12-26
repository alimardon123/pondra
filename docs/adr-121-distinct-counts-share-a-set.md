# ADR-121: distinct counts of one column under several filters share a set

**Date:** 2026-12-24 · **Status:** accepted, built · **Builds on:** ADR-101 (what a view's run keeps in memory)

## Context

`SELECT day, count(DISTINCT bidder), count(DISTINCT bidder) FILTER (WHERE price < 10000), … GROUP BY day` asks one thing under several
conditions, as dashboards do and as Nexmark's Q15 and Q16 do with four counts of bidders and four of auctions each. DataFusion keeps a hash set of
(group, value) for each count: a value three conditions keep is held four times, found four times, and sent four times from a partial
aggregate to the final one. In Nexmark at 100 million events on four cores, Q16's runs held up to 3.35 GB and Q15's 0.93 GB, and the two ended last.

## Decision

`one_set.rs` has an optimizer rule and the aggregate it writes. Four or more `count(DISTINCT x)` of one column in one GROUP BY, each under a FILTER or none, become
`count_distinct_by(x, f1, …, fn)`: one set of (group, value) with a bit a filter, 12 bytes a slot, answering a struct of the counts, which
a projection above gives back under their old names. A count is the number of the group's values that have its bit.

What stays as it was, and why:

- **Two or three counts of a column.** What sharing saves is the sets of the counts under a FILTER, and a FILTER that keeps a row in a hundred makes a set
  that costs next to nothing. How many rows one keeps isn't known when the query is planned, and the shared set costs more than a plain one (a bit a FILTER to
  find, keep and send): over 100,000 groups two counts, one under such a FILTER, took 4 to 7% more CPU than apart. Four are level or gain with FILTERs as narrow as that too.
- **No GROUP BY:** a set for each count takes 5 to 9 bytes a slot there, so two counts, one of them selective, are smaller apart.
- **An `x` that isn't a plain column:** without the rule it is worked out only where the FILTER keeps the row, so `count(DISTINCT 100 / x) FILTER (WHERE x > 0)`
  must not become an argument of every row. (Where several counts have one such `x`, an earlier rule has made it a column, worked out where one of their
  FILTERs holds, and they share.) For the same reason a FILTER that can fail stays a FILTER (`undecided::may_fail`).
- **Text, floats, decimals, 8 and 16-bit integers:** the set holds 64-bit values.

Three things that are easy to get wrong:

- **One order for all sets, and room made first.** A final aggregate gets a partial one's values a group at a time, in the order of that set's slots, which is
  the order of their hashes. All sets have one seed, and a group's number is only added to its value's hash, so that is the order of its own slots too, from
  another place round the table: it fills them front to back. (The two steps number a group each in its own way. With the number mixed into the hash, as
  DataFusion's set does, the order is lost with it, each value is a wait for memory, and four counts of 20 groups took a tenth longer than apart.) But
  then room for all of a run that is new must be there before it: else the front of the set is full while its back is empty, and each value that finds no
  place there looks for one through all of it. A run's first 1,024 values say how much of it is new, and the set grows once by that. (DataFusion's own set
  had one group's order and not the room: a count of 10 million different values in one group, beside one of them under a FILTER, took it 44 CPU seconds. Our copy
  of its crate `datafusion-functions-aggregate-common` (ADR-099) makes the room the same way now, for the counts that don't share a set.)
- **A state is bytes.** With many groups a state is moved between the steps a group at a time, and Arrow moves a run of bytes with the least work: a group's
  state is one LargeBinary, 12 bytes a value. Two lists, or one of structs, took a tenth to a fifth more of the whole query.
- **The aggregate tells its whole text.** `reuse.rs` runs two subplans of one text once, and DataFusion's short text of an expression leaves out casts' types and
  brackets, so two branches of a UNION ALL under different filters would have been one.

A slot is the value's 8 bytes and a tag of 4: the group above the filters' bits. Where 32 bits can't tell the groups apart (268 million
groups of four filters, five of thirty) the tag takes 8. The set is a hashbrown table, as DataFusion's is, whose slots take 16 bytes for a
value and its group alone: that is what lets two counts share even where one's filter keeps a row in a hundred, and its own set
would have been small.

`hashbrown` is named in `Cargo.toml` for it, in the version DataFusion's own crates build already: the standard library's set
can't add a filter's bit to an entry it holds, and its map would keep the bits apart from the group, 16 bytes a slot.

## Measured

The shipped kind of build (Linux x64) of main (62bd4baef) and of this change (db202760f), in turns on one lake of 10 million rows, on 4 cores. The counts are of a column of 1.5 million
different values (one of 300,000 where it says int). A wide FILTER is one of three that share the rows out; a narrow one keeps a row in a hundred.
Medians of three starts; the memory is what the query adds to a fresh node's peak.

| | time, main | with this | CPU, main | with this | memory, main | with this |
|---|---:|---:|---:|---:|---:|---:|
| 20 groups, 4 counts | 917 ms | 383 ms | 2,830 ms | 1,370 ms | 791 MB | 461 MB |
| 20 groups, 4 of each of two columns | 1,816 ms | 848 ms | 5,820 ms | 2,720 ms | 1,374 MB | 733 MB |
| 140 groups by two keys, 4 of each of two columns | 1,975 ms | 1,015 ms | 6,290 ms | 3,310 ms | 1,413 MB | 705 MB |
| 100,000 groups, 4 counts, int | 688 ms | 354 ms | 2,590 ms | 1,330 ms | 499 MB | 230 MB |
| 5 million groups, 4 counts | 1,009 ms | 635 ms | 3,870 ms | 2,450 ms | 1,404 MB | 890 MB |
| 20 groups, 4 counts, narrow | 485 ms | 397 ms | 1,440 ms | 1,420 ms | 592 MB | 515 MB |
| 140 groups by two keys, 4 counts, narrow | 481 ms | 471 ms | 1,500 ms | 1,480 ms | | |
| 100,000 groups, 4 counts, narrow | 547 ms | 421 ms | 2,050 ms | 1,570 ms | | |
| 5 million groups, 4 counts, narrow | 731 ms | 649 ms | 2,730 ms | 2,430 ms | 1,003 MB | 891 MB |
| one group, 4 counts, narrow | 367 ms | 258 ms | 760 ms | 620 ms | | |

The narrow ones again with the same query sharing and not sharing, in turns in one process of this build: 1 to 24% less CPU.

## Considered

- **A table of our own**, open addressing with a slot looked at at a time: a new value took over twice as long as in hashbrown's, since each look waits for
  the memory the one before it asked for.
- **Sharing two or three counts too, and going back to a set each where a FILTER turns out narrow.** Two ways to hold the same thing. Better to make the shared
  set's merge as quick as a plain one's for 100,000 groups: two counts of 20 groups took 11 to 33% less CPU shared, so there is something to win.
- **A lone `count(DISTINCT x)` through the set too.** DataFusion makes two GROUP BYs of it, one of (group, value) and one that counts, and the set takes 13 to 94%
  more CPU than those.
- **Asking for the memory of a value's slot 16 values before its turn.** In a set larger than the processor's cache each value is a wait for memory, and this takes
  another 5 to 17% off a query of few groups (measured before the sets had one order). It is `unsafe` code for each kind of processor, which only the modules of the floors' list hold; the standard
  library's own, `std::hint::prefetch_read`, needs none and isn't stable yet (Rust 1.101). It goes in with that.
- **Counting at the end**, by a walk over the set, and not as each value comes: with 5 million groups that walk was an eighth of the query, each value's
  group being one more wait for memory.
- **A set of rows of a Roaring bitmap a group and filter.** Smaller for dense ids, larger for sparse ones, and a new dependency.
- **Keeping the pairs of (group, value) as a hidden view** and counting from its changes, so that a run costs what came and not the whole. It is the larger gain for a
  view that runs often, and may come on top: a run that starts over, a query, and the first run of a view all need this one.
