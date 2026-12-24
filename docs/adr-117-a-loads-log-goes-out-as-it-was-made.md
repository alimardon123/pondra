# ADR-117: a load's log goes out as it was made, and its merges join its memory

**Date:** 2026-12-24 · **Status:** accepted, built · **Builds on:** ADR-114 (a load is held once), ADR-116 (its steps share their memory)

## Context

ADR-116 measured half of TPC-H's rows at SF10. All of them peaked at 1.0 GB still, of which 0.6 GB was in use at the most; the rest was freed
memory that the allocator keeps for ten seconds. A heap profile at the peak, and the files opened over the load's time, showed why:

- **The log's object was put together before it was sent.** A request's rows are compressed in slices, side by side. Each slice's message was
  copied into a buffer of its own, and those into one that doubled as it grew: 45 MB of log took 96 MB, beside the slices.
- **Two merges of files ran at once.** A round deals a table's merges out all together. Each reads a row group and holds one half written, beside
  the load they compete with, and nobody waits for them.
- **A merge read its files in the queries' arenas**, and only wrote the new one in the load's own (ADR-116).
- **Two arenas kept big buffers.** jemalloc has one of its own for any thread's buffers of 8 MB and more. The load's was another, and each kept
  its ten seconds' worth.

## Decision

1. **A log object is put in the pieces it was compressed in** (`log::Pieces`). A message's body of a megabyte or more stays as the encoder left
   it, and what is smaller goes together, so a flush of many small appends is still one run of bytes. An object store takes a body in pieces
   (`PutPayload`), and so does `Lake::put` now; the disk tier's copy is written piece by piece. The bytes are the same as before.
2. **A round's merges of an append table run one after another on each node**, unless someone waits for them (CHECKPOINT) or the table fell
   behind its writes (sixteen small files): then all at once, as before.
3. **A merge reads in the load's arena too** (`tier::own_rows`): it is the node's own work, as what writes its file is.
4. **The load's first arena is the one jemalloc has for big buffers** (`jemalloc::pool`). A machine of more than eight cores makes the others, as
   before. Queries ask it for what they asked it for before, their few buffers of 8 MB and more.

## What it gives

The program before and after on 4 cores and 16 GB, with the eight arenas of an 8-core machine. The first three rows: both up at once and fed in
turns, each first in one of two runs. The others: one at a time, in turns.

| | before | after |
|---|---|---|
| 39 million of TPC-H's rows in requests of a million, the peak | 910 and 869 MB | 708 and 660 MB |
| Their CPU | 68.6 and 66.7 s | 61.0 and 58.4 s |
| Their page faults | 1.1 and 1.1 million | 0.8 and 0.8 million |
| All 87 million rows, the peak | 1,022 MB | 869 and 897 MB |
| TPC-H's queries at SF1 by eight clients at once, twelve runs each | 11.0 s, 43.1 s of CPU | 10.9 s, 42.9 s |
