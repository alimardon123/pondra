# ADR-151: a column in memory is read as fast as memory gives it

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-091 (memory holds what is read), ADR-107 (the cheaper cut first)

## Context

A scan of columns held in memory first tells which rows go on: by a range (`narrow::within`: a day, a price) and by the keys of the
joins above it (`kept_keys::among`: a bit for each value a key may hold). Each is one short loop over a column. Looked at one
function at a time, each of TPC-H's 22 queries weighing the same, the second was the largest cost of all: 7.4% of the CPU, 46% of
q17's; the first was 2.6%.

Two things held them back:

- **They waited for memory.** A processor reads ahead of a loop by itself, but only to the end of a page (4 KB), and starts anew at
  the next. A column larger than its caches was read at half the speed memory could give it.
- **A key was looked up alone**, a load, a shift and a bit for each, on processors that have looked up eight at once for ten years.

## Decision

1. **A loop over a column asks for the memory a page ahead** (`lanes::ahead`), 64 rows at a time. It is one instruction a cache
   line, which reads nothing, so it may name memory past the column's end.
2. **Eight keys are looked up at once where the processor can** (`lanes::Eights`, AVX2, asked of the processor as the program
   runs). The program still runs on any x86-64 processor, and what it does there is what it did. A key that has no bit, below the
   first or past the last, reads nothing and is kept, as before. A key of eight bytes, which a column holds only where its batch's
   values lie more than 2^32 apart, is still looked up alone.
3. **A range's answers become bits by the instruction made for it** (`lanes::mask`: SSE2, which every x86-64 processor has), not by
   a multiplication for each eight.

The three are one module, `lanes`, the only one of the scans that names a processor's own instructions and so may use `unsafe`.

None is written for ARM: it has no load of eight places at once, and its own reading ahead isn't known to stop at a page here.
The page (WebAssembly) keeps the plain loops too.

## What it gives

Four cores, each loop alone over a column of 24 million rows a core, nanoseconds a row:

| | before | with it |
|---|---:|---:|
| a range, over one byte a value | 0.23 | 0.05 |
| over two | 0.32 | 0.15 |
| over four | 0.65 | 0.31 |
| a join's keys, over one byte a value | 0.83 | 0.28 |
| over two | 0.86 | 0.28 |
| over four | 1.12 | 0.34 |

TPC-H at SF1 held in memory, each program in turns with the one before it, 31 rounds, the same answers: the geometric mean of the
22 ratios is 0.962 (q17 0.86, q19 0.91, q7 0.92, q3 and q8 0.93; the slowest q1 and q22, 1.02, which look no keys up: noise).
TPC-DS: 0.984 over 9 rounds.

## Tried, not kept

- The same reading ahead where a narrow column is made wide (`narrow::wide`): in steps of 64 rows it lost over a column in the
  processor's caches what it won over one in memory.
- The eight keys' code with closures given to `map` and `fold`: a closure made in a function that has AVX2 has it too, so the
  library's function, which has not, can't take it in, and each key was a call. TPC-H was 1.03, q17 1.15. It is plain loops.
- AVX-512, sixteen keys at once: no quicker than eight here, for the load of many places is the same.
- The rows kept copied eight at a time, by a table of how to move eight values together, in place of writing each kept row's place
  down and fetching from there: five times as quick a loop alone (0.5 to 0.1 ns a row, half of the rows kept), and TPC-H 0.996 over
  25 rounds, which the 130 lines more aren't worth. The time goes to bringing the column from memory, which both do.
