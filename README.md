# Twenty-one crates, with Pondra's changes

What [Pondra](https://github.com/alimardon123/pondra) builds with in place of the crates.io packages of the same names and versions:
`arrow-arith`, `arrow-array`, `arrow-cast`, `arrow-csv`, `arrow-json`, `arrow-schema` and `arrow-string` 59.3.0, `crc-fast` 1.10.0, `csv-core` 0.1.13, `datafusion`, `datafusion-common`, `datafusion-datasource`, `datafusion-expr`, `datafusion-expr-common`, `datafusion-functions-aggregate-common`,
`datafusion-optimizer`, `datafusion-physical-expr`, `datafusion-physical-plan` and `datafusion-sql` 55.1.0, `parquet` 59.3.0, `sqlparser` 0.62.0;
and `built-once`, a small macro of ours that four of them use. This branch shares no history with `main`, whose `Cargo.toml` names
its last commit under `[patch.crates-io]`.

- The first commit holds the crates as published on crates.io, each under its own licence (its `LICENSE` and `NOTICE` files); `parquet`,
  `datafusion-datasource`, `arrow-string`, `arrow-cast`, `arrow-arith`, `csv-core` and `datafusion` came later, each in a commit of its own.
- The commits after it hold our changes: the same code once in a program, not once for each crate that uses it, a parsed
  statement whose text reads back as the same statement, two loops that take less time, hash tables of half the size, one table of the values that many groups' `count(DISTINCT x)` met, one table of a text column's texts for every grouping by them, which waits for the memory of many rows at once, rows that follow one of the same group, whose group is not looked up again, a CASE of comparisons worked out for all of a batch at once, a NOT IN that builds on its subquery, a join in parts whose filter looks a row up once for all of them, a planner that does not work out again what it
  has, lists of texts that share their memory's blocks or have few of their own, so that a grouping by many keys doesn't take the square of their time, a CSV reader that splits records many bytes at a time, a Parquet reader that keeps one ZSTD
  decompressor a thread, widens a file's decimals as it reads them and copies no footer to open a file again, a JSON reader that takes a whole row in one pass, both of which put a time into a column of times in no zone as it is written (the CSV reader names the time it refuses), a Parquet writer that encodes many values at a time, a timestamp or a date moved by an interval in whole numbers, a column of them by one interval in one sum, and a date by a number of days as a sum of the two, a LIKE whose texts are found many bytes at a time, a decimal read from its text in one pass, and a file's write that fails with its store's own reason. Some queries' answers change: such a
  time that names its zone; a JSON number that is not whole where whole numbers or moments are read is refused, and not cut; a time of digits alone is a time, as in Postgres, and no count; `WITH RECURSIVE … UNION` over three
  or more columns keeps each new row, where it lost some whose NULLs stood in other columns; `GROUP BY k, k` groups by one key, where a query around it
  was refused; two STRUCTs of other fields are one with the fields of both; partitions merged by one order are in no other, where a sort asked for
  above them was left out; a date moves by any number of days, where 292 years were the most (its casts are named `days`; a cast's name alone says nothing of its value), and a date and a time of day are a moment of
  microseconds, not of nanoseconds, which end in 2262; the numbers of an EXCEPT or INTERSECT are of the type that a UNION's are; a NULL beside
  the pattern `.*` is NULL, and not false; a window's bound may be a text cast to an INTERVAL,
  and one below nothing is refused; an aggregate in a GROUP BY is refused as one; a UNION's STRUCT has the fields of every branch while it is planned;
  a CSV's comment ends as its lines do, or with the file; and a type, an INTERVAL or an EXPLAIN is nested in others of its kind no deeper than
  an expression may be, where each level took more of the stack. A call by another name inside others such, and a subquery inside others, no longer
  double the time to plan at each level, nor does a mistake in a CAST or an ARRAY inside others double the time to parse. A number, a text or a name
  is not read as a type first; and the type of a sum of numbers is told without adding two empty arrays, and that of a comparison or an AND without
  its parts' types, where each level of a long one asked for them again; and a function's signatures that can't take a call's arguments are left out before a
  message of why is written; a session's functions are shared with the copies of it that a query makes, not copied; and whether an expression is in a class of equal ones is told without hashing it where the classes hold columns alone.
  Each file changed says so in its header.

Why, and how a new version is made: `docs/adr-099-datafusion-with-our-changes.md`, `docs/adr-102-the-parser-with-our-changes.md` and
`docs/agents/raise-datafusion.md` on `main`.
