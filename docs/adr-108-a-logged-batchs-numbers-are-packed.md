# ADR-108: a logged batch's numbers are packed

**Date:** 2026-12-23 · **Status:** accepted, built · **Builds on:** ADR-097 (numbers are packed),
ADR-107 (the cheaper cut goes first), ADR-039 (the lake's format)

## Context

A write's rows are kept in the log as one Arrow IPC stream, ZSTD-compressed (`log::encoded`). A bulk load spends 32% of its CPU
packing those streams and 13% unpacking them, and the numbers are the bulk of it: a DECIMAL(15,2) is 16 bytes a value in the stream,
a BIGINT key 8, where 1 to 4 bytes hold them. Packed as distances from the batch's least, measured with pyarrow on 500,000 line
items' numbers, the batch takes 17 ms and 7.9 MB where it took 119 ms and 8.7 MB.

ADR-097 already keeps a file's and a held column's numbers that way (`narrow`): each batch's distances in the fewest bytes they take,
made wide again to be read. The log's rows had no such form: their bytes were written as the rows were, whatever their numbers.

## Decision

1. **A log's batch is packed by the same `narrow` the held columns use** (`packed_rows::pack`). Each column that holds in fewer bytes
   than its type takes is replaced by its distances, and its field is marked (`pondra.held`) with its own type and its base: a whole
   number's least as text, a double's least and step as their bits, so the doubles come back the very doubles. `packed_rows::unpack`
   puts the batch back as it was, with its field and schema metadata, and a column whose type doesn't read back as it was is left as it was.
2. **Only batches of 1,024 rows or more are packed** (`log::logged`, `PACKED_ROWS`): each mark is about 60 bytes in the stream's schema
   message, which isn't compressed, so a smaller batch would grow. Not on a page (`usize::BITS`): a page's program holds no `pack`, and
   reads the packed rows that a node wrote.
3. **A log is packed only once the lake is at `format::PACKED`** (38, `at_packed`). A node from before would read the distances as the
   numbers, so a lake moves to it by itself, as to `ZONES`, once every node knows it, and a new lake starts there. A node cut off while the
   others raised the format could read distances as numbers for up to about a second, until `format::watch` stops it, as for every format.
4. **`decode_part` unpacks each batch before its row ids run on** (`row_stamps::expand`), and its `only` still reads the asked columns
   alone. `decode`, and the encodings of a request's body (`encode_as`, `encode_ipc`, `encode_piece`, `encode_sliced`), are unchanged.

## What was weighed

- *A second packing for the log.* `narrow` already does it for memory, and a second one would be two ways to be wrong; the log reuses
  it and writes its marks beside the fields it packs.
- *Pack every batch.* A one-row batch would grow by its marks, and a page's wasm would pay the packing for nothing; 1,024 rows is where
  the bytes saved pass the marks' cost.
- *Pack without a format.* A node from before reads a part as its schema says, so a distance would be read as a number. The format is
  the line below which no node reads the marks.

## What it gives

TPC-H Q5 kept at SF10 as its six tables come in tenths (about 6 million line items each), three batches, programs in turns on 4 cores and 16 GB:

| | logged as they were | packed |
|---|---|---|
| Three tenths, until the view answers | 16.9 s, 31.0 s of CPU | 15.3 s, 27.0 s |
| Peak memory | 1,559 MB | 1,466 MB |
| A change of 0.1% (about 75,000 rows) | 0.172 s, 0.37 s of CPU | 0.178 s, 0.38 s (level) |
| The log's bytes for one append of 600,000 line items | 24.5 MB | 23.6 MB |

The read side is the same as a held column's: a row is made wide where it is read, and a log that is read whole pays the unpacking once.
