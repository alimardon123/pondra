# Nine crates, with Pondra's changes

What [Pondra](https://github.com/alimardon123/pondra) builds with in place of the crates.io packages of the same names and versions:
`arrow-array` and `arrow-schema` 59.3.0, `crc-fast` 1.10.0, `datafusion-common`, `datafusion-expr`, `datafusion-functions-aggregate-common`, `datafusion-physical-plan` and `datafusion-sql` 55.1.0, `sqlparser` 0.62.0;
and `built-once`, a small macro of ours that four of them use. This branch shares no history with `main`, whose `Cargo.toml` names
its last commit under `[patch.crates-io]`.

- The first commit holds the crates as published on crates.io, each under its own licence (its `LICENSE` and `NOTICE` files).
- The commits after it hold our changes: the same code once in a program, not once for each crate that uses it, a parsed
  statement whose text reads back as the same statement, and two loops that take less time. Three queries' answers change: `WITH RECURSIVE … UNION`
  over three or more columns keeps each new row, where it lost some whose NULLs stood in other columns, `GROUP BY k, k`
  groups by one key, where a query around it was refused, and partitions merged by one order are in no other, where
  a sort asked for above them was left out. Each file changed says so in its header.

Why, and how a new version is made: `docs/adr-099-datafusion-with-our-changes.md`, `docs/adr-102-the-parser-with-our-changes.md` and
`docs/agents/raise-datafusion.md` on `main`.
