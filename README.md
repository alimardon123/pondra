# Fifteen crates, with Pondra's changes

What [Pondra](https://github.com/alimardon123/pondra) builds with in place of the crates.io packages of the same names and versions:
`arrow-array`, `arrow-csv`, `arrow-json` and `arrow-schema` 59.3.0, `crc-fast` 1.10.0, `datafusion-common`, `datafusion-datasource`, `datafusion-expr`, `datafusion-functions-aggregate-common`,
`datafusion-optimizer`, `datafusion-physical-expr`, `datafusion-physical-plan` and `datafusion-sql` 55.1.0, `parquet` 59.3.0, `sqlparser` 0.62.0;
and `built-once`, a small macro of ours that four of them use. This branch shares no history with `main`, whose `Cargo.toml` names
its last commit under `[patch.crates-io]`.

- The first commit holds the crates as published on crates.io, each under its own licence (its `LICENSE` and `NOTICE` files); `parquet` and
  `datafusion-datasource` came later, each in a commit of its own.
- The commits after it hold our changes: the same code once in a program, not once for each crate that uses it, a parsed
  statement whose text reads back as the same statement, two loops that take less time, hash tables of half the size, a join in parts whose filter looks a row up once for all of them, a planner that does not work out again what it
  has, lists of texts that share their memory's blocks or have few of their own, so that a grouping by many keys doesn't take the square of their time, a CSV reader that splits records many bytes at a time, a JSON reader that takes a whole row in one pass, both of which put a time into a column of times in no zone as it is written (the CSV reader names the time it refuses), a Parquet writer that encodes many values at a time, a timestamp moved by an interval in whole numbers, and a file's write that fails with its store's own reason. Five queries' answers change: such a
  time that names its zone; a JSON number that is not whole where whole numbers are read is refused, and not cut; `WITH RECURSIVE … UNION` over three
  or more columns keeps each new row, where it lost some whose NULLs stood in other columns; `GROUP BY k, k` groups by one key, where a query around it
  was refused; and partitions merged by one order are in no other, where a sort asked for above them was left out. Each file changed says so in its header.
- Four more answers are SQL's now: `b.i` in a subquery is column `i` of an outer query's table `b` before it is field `i` of a column `b`
  there; every NaN is one value, greater than every number, whatever its sign bit: a group's, a join key's, an operation's answer, a Parquet or CSV file's; a scalar subquery may be NULL
  whatever its column says; and `* EXCLUDE (id)` leaves out the `id` of every table. A WITH inside a WITH is walked once.

Why, and how a new version is made: `docs/adr-099-datafusion-with-our-changes.md`, `docs/adr-102-the-parser-with-our-changes.md` and
`docs/agents/raise-datafusion.md` on `main`.
