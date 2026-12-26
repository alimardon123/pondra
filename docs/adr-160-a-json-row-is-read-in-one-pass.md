# ADR-160: a JSON row is read in one pass

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-158 (a CSV's records, the same way), ADR-099 (crates taken with our changes)

## Context

Arrow's JSON reader goes over its text with a stack of states, so that a row may end in the next buffer: each comma, colon and quote is a turn of one
loop, and each key is written out, checked and looked up again in every row, also the keys of columns that no query asked for. Of the 836 ms that one core
took for 216 MB, 636 were left when no column at all was read. Everything that takes JSON rows goes through it: a file in a query, COPY INTO, `/append`.

## Decision

1. **A row that lies whole in the buffer is read by one function that calls itself for what is nested** (`arrow-json`, `reader/tape/plain.rs`), and
   the bytes of a string or a number are looked at sixteen at a time.
2. **A key is looked for where the row before had it**, by one comparison of its first sixteen bytes, and is on the tape once a batch. So the
   columns are looked up by the key's number there, and not by its text in every row.
3. **The value of a key that no column has is passed over**, where such keys are left out anyway: a query that reads one column of seven.
4. **What isn't that goes to the states, from the row's first byte**: a row that the buffer cuts, one that isn't JSON, one of more than 64 objects
   inside each other. They word every refusal, as before.
5. **The same answers, by test.** The crate reads 3,000 made-up files (keys in and out of order, missing, twice, escaped, longer than sixteen bytes; bytes
   broken at random) in one pass and a byte at a time, which only the states can read, and compares.
6. **A text that can only be gone through from its start is decoded beside whoever goes through it** (`file_numbers::decoded_beside`): a file that is
   one list, one whose objects lie over several lines, a compressed one. It can't be cut into pieces for every core before it is read. So one task
   cuts it into megabytes that end where an object does (`json_lines::whole_rows`), and each is decoded on a core of its own, the rows in the file's order.
   Several such files share the cores: twice as many pieces are under way in all as there are. Under a LIMIT the pieces are 64 KB, one after the other,
   so that a row past the last one asked for isn't read, nor refused.
   The cut looks at 64 bytes at a time: which of them lie in strings, and which of the rest are brackets or line ends.
7. **An object or a list in a column of text is its JSON text**, spaced as Postgres's `jsonb` is (`Tape::json`): in a `JSON` column too, by `append`, a
   file or Kafka, where it was refused. It is what Postgres's `json_populate_record` does. **And a field that is of several kinds is guessed to be text**
   (`InferredType::merge`), where such a file was refused. DuckDB guesses `JSON`; with text, a string stays as it is and `->>` reads the others all the same.

## What it gives

One core, a file of 3,000,000 rows and 216 MB (an integer, a date, a text, an amount, a small integer), the reader alone, in ms:

| | As published | Now |
|---|---|---|
| Every column | 835 | 438 |
| One column | 655 | 208 |
| None (a count) | 636 | 173 |

The same file in queries (4 cores, no server), best of four, in ms (CPU in brackets), DuckDB 2.0 beside it:

| | As published | Now | DuckDB |
|---|---|---|---|
| `count(*)` | 212 (756) | 77 (269) | 110 (310) |
| An aggregate of each column | 285 (1,022) | 161 (606) | 312 (1,003) |
| One column's sum | 222 (802) | 87 (319) | 204 (633) |
| Into a table | 561 (1,845) | 403 (1,328) | 344 (1,109) |

The same rows as one list (219 MB), and a row a line compressed (gzip, 42 MB), which are gone through from their start (point 6):

| | As published | Now | DuckDB |
|---|---|---|---|
| A list: `count(*)` | 1,314 | 206 (402) | 683 |
| A list: an aggregate of each column | 1,747 | 233 (722) | 1,425 |
| A list: one column's sum | 1,438 | 207 (444) | 883 |
| A list: into a table | 2,246 | 444 (1,278) | 1,411 |
| Compressed: `count(*)` | 1,216 | 454 (694) | 747 |
| Compressed: an aggregate of each column | 1,406 | 516 (1,034) | 911 |
| Compressed: one column's sum | 1,186 | 450 (701) | 718 |
| Compressed: into a table | 1,590 | 654 (1,628) | 909 |

## Rejected

- **Marks found over the whole file first, then the rows** (simdjson's two passes). A row's structure is a tenth of what is left; most of it is the values
  themselves, and the second pass would need the states' answers for every broken row again.
- **A JSON reader of our own**, for ADR-158's reason: all that is around the one function would be there twice.

## Not covered

A number is still read twice, once for its end and once for its value.
