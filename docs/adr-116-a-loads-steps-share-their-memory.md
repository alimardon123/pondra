# ADR-116: a load's steps take their memory from pools of their own

**Date:** 2026-12-24 · **Status:** accepted, built · **Builds on:** ADR-112 (a fold holds a slice), ADR-114 (a load is held once)

## Context

ADR-112 and ADR-114 took a load's peak memory from 2.5 GB to about 1 GB, by holding less. What is left is mostly memory that nothing holds:
the pages the allocator keeps for ten seconds after they were freed, for the next ask. With them given back at once, the same load peaks at
0.6 GB, for four times the page faults of any other way and twice the CPU.

It keeps them once for each of its arenas, and it has an arena for each core. A load's steps (a request read, the log's rows packed and
compressed, a fold's rows read and encoded) ask for buffers of half a megabyte to eight, one step after another, each on whatever thread is
free. So each arena comes to keep what the biggest steps needed, and a machine with more cores keeps more.

ADR-114 weighed one arena for every big buffer: a quarter off the peak, but eight clients' queries at once took 5% more CPU, waiting for each
other. Queries aren't what fills the pages here.

## Decision

1. **The steps of a load take their memory from arenas of their own** (`machine::own_work`): a thread moves there for the step, and back after
   it. A step finds the buffers that the last one gave back, whatever thread that ran on. A query's operators never go there.
2. **One such arena for each eight cores**, made at the first such step: a lock is held for each big buffer an arena gives or takes back, and
   so at most about eight threads share one, on any machine.
3. **Only for a step on a megabyte or more** (`OWN_FROM`): small requests stay where they are, and pay nothing.
4. **Every writer of a file goes there too**, a bulk write's as a fold's: the same rule for both, in the one place that writes files
   (`tier::Encoding`). A bulk write gains nothing by it and loses nothing.

Where jemalloc isn't the allocator (macOS, Windows, a page), or has no threads of its own (it then empties an arena each time its last thread
leaves), a step stays on its thread's memory, as before.

## What it gives

The program before and after, both up at once on 4 cores and 16 GB and fed in turns, each first in one of two runs:

| | before | after |
|---|---|---|
| 39 million of TPC-H's rows in requests of a million, with eight arenas (an 8-core machine's), the peak | 1,021 and 998 MB | 746 and 721 MB |
| The same with four arenas | 984 and 928 MB | 740 and 782 MB |
| Their page faults, eight arenas, then four | 1.8 and 1.4 million | 1.1 and 1.1 million |
| Their CPU, the four runs together | 231 s | 231 s |
| The same rows with Q5 kept, eight arenas | 1,874 MB, 73 s of CPU | 1,732 MB, 63 s |
| CREATE TABLE AS of 6 million line items | 1.64 s | 1.65 s |
| 12,000 requests of 40 rows by eight clients | 4.15 s, 208 MB | 3.81 s, 221 MB |
| TPC-H's queries at SF1 by eight clients at once | 8.8 s, 34.6 s of CPU | 8.4 s, 33.1 s |

The small requests' 13 MB more are the folds' behind them, which work in an arena of their own beside the requests'.
