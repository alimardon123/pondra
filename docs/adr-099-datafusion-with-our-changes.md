# ADR 099: DataFusion and Arrow, taken with changes of our own

12-23. The owner's picks of the day: a smaller program and download, by taking out what is in them twice or never used, in
our code and in our copies of DataFusion and the parser; every cut measured, no query slower.

## What was found

The shipped program (Linux x64, main at 285249e3b) was 193.3 MB, 70.9 MB to download, 152.6 MB of it code. 33.6 MB of that
code was there more than once. Rust builds a crate's inline functions (every derived `Clone`, `Hash`, `Debug`), the code that
drops a value, and its generics again in each crate that uses them, and the linker keeps every copy.

- **14.3 MB: the SQL parser's syntax tree.** DataFusion's `Expr` has a wildcard, whose `EXCLUDE` and `REPLACE` held the
  parser's own types, and those hold any expression, query or statement. So each of 15 crates that copies an `Expr` had the
  copying, dropping, hashing and printing of the whole tree.
- **2 MB: DataFusion's SQL planner, four times.** `SqlToRel` was generic over the session it asks: once for DataFusion's own,
  once more in each of our crates that plans a statement, once for our own sessions.
- **2 MB: a tree's walk, once for each closure** (`transform_up` 90 times, with all it calls).
- **3 MB: Arrow's and DataFusion's generic functions** (an array printed, sliced, made from its data, hashed), in up to 57 crates.
- **0.6 MB: checksum tables** for 47 algorithms, of which three are asked for. They don't compress.

None of it can be changed from our side of these crates, and their upkeep is not ours to ask of others now (the owner, 11-09:
nothing goes upstream yet; our fixes stay in our copies).

## Decision

1. **Five crates are taken with changes of our own**, by Cargo's `[patch.crates-io]`, in the program's manifest and the page's:
   `arrow-array`, `crc-fast`, `datafusion-common`, `datafusion-expr`, `datafusion-sql`. The changes answer every call as before,
   and are small: a type, a signature or an attribute, no new behaviour.
2. **They live on a branch of this repository that shares no history with main**: its first commit is the crates as published,
   the second our changes. The manifests name that commit in full. Cargo takes a commit for fixed source, as it does a
   published version: CI's cache of the dependencies holds, and no build compiles DataFusion again. In a folder of main, Cargo
   would go by file times and build them and the 40 crates above them on every fresh checkout.
3. **A lost patch is an error.** Cargo drops a patch with a warning when a version moves past it. `tools/crates.py`, which
   every run of CI starts with, fails unless both lock files take each crate from the commit named.
4. A Rust program that takes the `pondra` crate as a dependency needs the same `[patch.crates-io]`: Cargo reads it from the
   top manifest alone.

`docs/agents/raise-datafusion.md` says how to raise a version with them.

| Crate | Change |
|---|---|
| `datafusion-expr` | a wildcard's `EXCLUDE` and `REPLACE` hold DataFusion's own small types (names, and an expression's text; its planned expression is beside it, as before), which it had already for builds without the parser |
| `datafusion-sql` | `SqlToRel` asks its session through one type, so the planner is built once, in this crate |
| `datafusion-common` | a rewrite's walk calls its closure through one type, and is built once a kind of tree; the hashing of an array and the making of one from values are shared |
| `arrow-array` | an array's printing, slicing, making from data and its builders' `finish` are shared |
| `crc-fast` | a table nobody has asked for is made when it is first asked for, as the crate does for a custom algorithm |

"Shared" is `#[inline(never)]`: at the optimisation level we ship, it is the one mark that makes the compiler use a generic
function that a crate below has built already.

## Also

A partition's values (`partition.rs`) are worked out from expressions, not from SQL text run in a session of its own: the
catalog's crate no longer holds the planner, and a write to a partitioned table no longer makes a session for each batch.

## Measured

The shipped kind of build (Linux x64) of main at 285249e3b, and of the same commit with all of this, on 4 cores.

| | main | with this | |
|---|---:|---:|---:|
| The program | 193.3 MB | 167.3 MB | -13.5% |
| The download (gzip) | 70.9 MB | 62.0 MB | -12.7% |
| Its code | 152.6 MB | 131.7 MB | -13.7% |
| of it the parser's syntax tree | 17.5 MB | 7.1 MB | |
| Arrow's arrays | 24.0 MB | 18.6 MB | |
| DataFusion's planner | 3.8 MB | 1.5 MB | |
| walks of a tree | 3.5 MB | 1.7 MB | |
| checksum tables (data) | 0.7 MB | 0.1 MB | |
| Code there more than once | 33.6 MB | 15.9 MB | |

The rest of the 26 MB is what goes with a function: its unwinding tables, relocations and constants.

Speed, the two programs in turns on one machine:

- **TPC-H at scale 1** (`tools/bench/ab_compare.py`, both load orders): 0.986 of main's time in all, 95% interval 0.972 to 1.004,
  processor time 0.985; the same answers, and no query slower beyond the noise. Loads take the same time, and the peak of
  memory in them is the same within its spread (1.3 to 1.8 GB for both).
- **Short statements over HTTP** (medians of four rounds, ms): a count 0.43 and 0.39, a small GROUP BY 0.64 and 0.57, a range
  of keys 0.48 and 0.41, an INSERT of ten rows 2.48 and 2.44 (main, then this).
- **Small changes to a kept view** (`tools/bench/ivm_batches.py`: TPC-H Q5 at scale 1, 40 batches of 0.1%, four runs each):
  10.1 s and 9.2 s a run, 20.6 and 18.6 s of processor time; a batch once settled 0.14 s in both.

## Not taken

- **Sharing every generic function** (`-Zshare-generics`): 9% off the program, but TPC-H 2% slower, and it isn't in stable Rust.
- **The linker folding equal functions:** 2%, and the linker we ship with doesn't do it.
- **The crates in a folder of main:** 40 crates more to compile in each CI job, or a cache of our own for them.
- **A repository of its own:** one more thing to own; a branch does the same.
