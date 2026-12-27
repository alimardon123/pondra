# ADR-128: rows cross between a host and its node as they lie in memory

**Date:** 2026-12-25 · **Status:** accepted, built · **Builds on:** ADR-061 (Pondra in your process)

## Context

A pandas, Polars or Arrow table is what a Python user asks first. A request goes to the node in the same process through the same API as over a
network, so the client wrote the table as an Arrow stream, joined it to the request, the library copied that, and the node read it back; an answer
took the same way home. For 1.5 million rows (159 MB) `SELECT count(*), sum(x) FROM arrow` took 266 ms and DuckDB 3 ms, all of it copying.

## Decision

1. **Rows cross by Arrow's C data interface, the request's words as before.** `pondra_request_rows` is `pondra_request` with the addresses of
   `ArrowArrayStream`s, one for each table the JSON names. The router, its checks, sessions, retries and errors stay the only way in: the
   tables ride beside the request (`answer::Handed`), and only the library can put them there, so no client on a network can name an address.
2. **An answer's batches come back through the same body.** An Arrow answer that goes in pieces (over 1 MB) gives each batch as a piece of two
   addresses, an `ArrowArray`'s and an `ArrowSchema`'s (`handed::piece`), under a content type of its own. `pondra_read`, its waits in slices (Ctrl-C),
   the marks of an answer in flight and its errors are those of any body. A smaller answer stays a stream's bytes, which the results cache keeps anyway.
   A piece the host never took releases its batch when it is dropped.
3. **Nothing of the host's outlives its request.** A host may change an array once the call returns, and freeing one may need its interpreter. A plain
   read reads the rows where they lie; any other statement may keep some (a temporary table, a cursor, a transaction, a typed answer's later pages), so it
   reads a copy, made at one place (`statement::ran_body`, `answer::owned`), not where each keeper is. An answer to a request that brought rows is copied on its
   way out, since `SELECT *` gives the very columns it read. An answer let go half read lets go of them within a moment, on the node's own
   thread; a program that ends closes its node first (`atexit`), so that is always while the interpreter runs.
4. **What is the same.** Types, values and column names are those of HTTP's Arrow answer: both go through `answer::arrow_schema` and `arrow_batch`.
   Clients over HTTP, a node beside the process, an install without pyarrow, and Node.js, whose Arrow has no C interface, send and read bytes as before.

## Measured

1.5 million rows in one batch on four cores, medians of seven, milliseconds; "9 columns" are TPC-H's orders (159 MB), "13 numbers" doubles (156 MB):

| | 0.90.0 | now | DuckDB 2.0.0 |
|---|---|---|---|
| 9 columns: count and sum | 266 | 7 | 3 |
| 9 columns: grouped by a text column | 274 | 19 | 16 |
| 9 columns: `CREATE TABLE AS` | 541 | 324 to 386 | 82 |
| 9 columns: `SELECT *` of a table | 182 | 100 to 114 | 93 |
| 9 columns: `SELECT *` of the frame itself | 1,007 | 82 to 104 | 109 |
| 13 numbers: `SELECT *` | 4,320 | 101 | |
| 13 numbers: two of them | 607 | 13 | |
| 13 numbers: `c0 + c1` | 286 | 11 | |
| 13 numbers: one, where another is over 0.5 | 275 | 10 | |
| 13 numbers over HTTP: `SELECT *` | 3,207 | 595 | |

A piece costs about 50 µs, whatever its size, so batches under half a megabyte are joined into bigger ones (`answer::pieces_to`), and bigger ones go as they
are. The last line is a mend on the way: a batch cut from a bigger one was weighed by the whole of the buffers it shares, so an answer of
1.5 million rows went in 94,560 pieces, through every door (`answer::pieces`).

## Not covered

A pandas table is made Arrow whole before it is asked, columns the statement doesn't name included. `db.append` wrote its rows as a
stream; since 0.91.0 they come beside its request too, and the lake takes its copy as it reads them (`writer::Sent::handed`).
The order of a table's rows is ADR-132's.
