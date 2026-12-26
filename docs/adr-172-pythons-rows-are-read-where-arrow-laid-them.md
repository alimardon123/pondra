# ADR-172: Python's rows are read where Arrow laid them, with no pyarrow

**Date:** 2026-12-26 · **Status:** accepted, built. Takes the place of ADR-024's "Rows without pyarrow".

## Context

A program that asks one question, a shell script's `python3 -c`, a cron job, a function in the cloud, waited longest for an import: the node in the
process answers in a millisecond or two, and `rows()` then loaded pyarrow, and NumPy with it, for some 150 ms. Without pyarrow installed the same
call read the node's JSON: dates, times and decimals came as text, and the DB-API had a second reader of its own for the typed JSON, a hundred lines that
parsed Arrow's names of types. Two installs of one client gave two answers.

And pyarrow makes Python's values one at a time: a million dates took a second. A maker of dates by NumPy mended two types.

## Decision

1. **`columns.py` reads Arrow's columns itself**: a stream's bytes (`GET`, `POST /sql?format=arrow`), or the batches the node in this process hands over
   (`memory.py`, Arrow's C interface). Both lay a column out alike, so the types are read once. A column is made at a time by what Python runs in C:
   `memoryview.cast().tolist()` for numbers, slices of one decoded text for texts, `map` over a method for times and decimals.
2. **One reader for every way in**: `rows()`, `item()`, `show()`, a cursor's fetches (made some thousands at a time as they are fetched), pondra.spark's
   `collect()`, a Python function's arguments and a procedure's. The typed JSON's reader and the maker by NumPy are gone
   (it still makes a long column of times, where the program has loaded it).
3. **One answer with pyarrow and without it.** Every value is Python's own: `Decimal`, `date`, `datetime`, `time`, `timedelta` (an interval with months is
   a `Span` of months, days and nanoseconds, since a month has no length), `UUID`, a dict for a struct and for a map, an address as its text.
4. **pyarrow makes tables, and reads what is rare.** `collect()`, `to_pandas()` and `to_polars()` need it as before. A type this file doesn't know (a union,
   a half float, a run-end encoded column, a compressed stream) is read by pyarrow where it is installed, and the error names the type where it isn't.
5. **A module of Python's own that few programs need is imported where it is used**: `import pondra` took 31 ms and takes 20, most of it `json` and `re`.

## What it gives

4 cores, busy with builds; medians of 9, best of 5.

| | before | now | DuckDB 2.0 |
|---|---|---|---|
| `python3 -c`: import, connect, one row, exit | 255 ms | 101 ms | 152 ms |
| 200,000 rows of seven types as dicts | 345 ms | 218 ms | |
| the same through a cursor's `fetchall()` | 274 ms | 263 ms | 363 ms |
| 20,000 rows, a `fetchone()` for each | 881 ms | 27 ms | 42 ms |
| `import pondra` | 31 ms | 20 ms | |

By column, 200,000 values as tuples, ours and DuckDB's: whole numbers 11 and 24 ms, floats 10 and 24, texts 32 and 40, dates 19 and 33, timestamps 26 and 35,
decimals 73 and 196.

## Not taken

- **The node's typed JSON for a small answer**: a second maker of values, and a second set of types to keep the same.
- **A compiled module**: a wheel for each Python and each machine, for what `memoryview` and `map` do already.
- **Turning the garbage collector off while rows are made**: a fifth quicker, but it is the program's, not ours.
