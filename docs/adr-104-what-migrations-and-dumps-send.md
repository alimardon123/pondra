# ADR-104: What migrations and dumps send is taken as they mean it

**Date:** 2026-12-23 · **Status:** accepted and built (a `FLOAT` of 8 bytes is the owner's pick, 2026-12-23: "8 bytes, as Postgres")
· **Builds on:** ADR-100 (foreign keys), ADR-057 (constraints), ADR-068 (what 1.0 keeps).

## Context

With foreign keys enforced, the migrations of Django, Rails, Alembic, Prisma, drizzle and knex were run unchanged, here and on
Postgres 16, and what each tool then read back was compared. What still stopped them, or drifted:

| Sent by | Statement | Before |
|---|---|---|
| Rails, `pg_dump`, Prisma | `CREATE EXTENSION IF NOT EXISTS plpgsql`, `pgcrypto`, `uuid-ossp`, `vector` | refused |
| `pg_dump` | `ALTER TABLE … OWNER TO role`, and of views, schemas, sequences, types | refused |
| Alembic's downgrades, Django | `ALTER COLUMN … TYPE VARCHAR(m)` with an `m` below the column's | refused |
| Prisma, Rails | `TIMESTAMP(3)`, `TIMESTAMP(6)`, `TIME(2)` columns | the digits forgotten, so each tool saw a drift for ever |
| Rails' `t.float`, SQLAlchemy's `Float` | `FLOAT` | 4 bytes, as in DuckDB: 1234.5678 came back as 1234.5677 |
| Prisma's `push` on a list | `SET tags = tags \|\| $1` | `$1` described as a text, and left out of the plan |

## Decision

1. **A statement whose work is already done is a notice** (`built_in_already.rs`). `CREATE`, `DROP`, `ALTER` and `COMMENT ON EXTENSION`
   of the four extensions whose functions are built in, and `OWNER TO` of every kind that has an owner. Any other extension's name is
   refused as Postgres refuses one it hasn't (42704), so nothing is said to be there that isn't.
2. **A type that holds less is taken once the rows fit it.** `ddl::narrowed` says what they must fit: a length. The rows are looked
   at as SET NOT NULL's are (`constraints::held_from_now`), with no lock over the read. A row that doesn't fit refuses the ALTER, with
   how many there are; nothing is cut unasked. A moment's fewer digits are rounded as Postgres rounds them, by the ALTER writing the
   rows again (`replace::retyped`, no USING needed); a `USING` that cuts the rows is the way to cut them.
3. **A column keeps the digits it was declared with** (`Col::held`: `timestamp(p)`, `timestamptz(p)`, `time(p)`, p from 0 to 6), and each
   value is rounded to them as it is written, at every door, as Postgres does. Storage stays microseconds, so no file is another shape.
4. **`FLOAT` is 8 bytes** and `FLOAT(1)` to `FLOAT(24)` are 4, as in Postgres; `REAL` and `FLOAT4` stay 4. Where Postgres and DuckDB both
   answer and differ, Postgres's answer is taken (as elsewhere). A column made before keeps the type it has. Four things follow:
   - An embedding is written `REAL[]`: `FLOAT[]` takes twice the bytes.
   - `typeof` of a 4-byte number says `REAL`, where DuckDB says `FLOAT`: the name must read back as the type.
   - A view's, a function's or a `CHECK`'s text that says `FLOAT` means 8 bytes from now on, and a `CREATE OR ALTER TABLE` written with it
     widens the column it made with 4: write `REAL` where 4 are meant (the release notes say so).
   - Spark's own `FLOAT` stays 4 bytes at the Spark door, as Spark's is.
5. **A quoted list or a parameter beside a list is a list** under `||`. `tags || '{b,c}'` adds two items (it added one, the text itself).
6. **An advisory lock is an owner's, in the leader's table.** `pg_advisory_lock` and its kin (`advisory.rs`) take a lock on a number
   over every node, as the row locks are taken (`locks.rs`): each lock an owner of its own, a session's or its transaction's, let go
   of when the session drops it or its transaction ends. Its owner is a party's, so a loop through it is seen as a row's is, except
   a session-level lock and a transaction's rows, whose parties differ (`lock_timeout` ends such a wait). The leader keeps the locks
   in memory, renewed by the sessions that hold them, so a leader that restarts, or a node that can't reach it for a lease, loses them
   without a word to the session. Migration tools need nothing more than the functions. An `UPDATE`, `DELETE` or `MERGE` that has its lake to
   itself as it runs (of a table with no key, or with a `UNIQUE`, outside a transaction) refuses them (0A000): the lock's holder could
   not commit while it waited, and one sent to the leader has no session there to hold it.
7. **A rule added in a transaction is the transaction's until COMMIT**, after writes of the same table too. A migration adds a column,
   fills it and says `SET NOT NULL`; that was refused (0A000), or ran at once and stayed after a ROLLBACK. SET NOT NULL, a CHECK, a
   UNIQUE and `CREATE UNIQUE INDEX` are kept as a FOREIGN KEY is (ADR-100): in the transaction's own entry of the table, which
   nobody else reads (`txn::Alter`). The rows are looked at twice: by the statement, as the transaction has them, so a row it
   mended or deleted breaks nothing, and by COMMIT, only where a row came into the table since (`txn::rules_proved`, invariant 566).
   `DROP CONSTRAINT` is kept the same way. Every action of one `ALTER TABLE` is kept or none, in a transaction and in none.
   - `ADD COLUMN` with a `DEFAULT` is kept with its value in each row, up to a million rows (ADR-090, decision 3).
   - Still at once, or refused after a write of the table: `ADD` and `DROP PRIMARY KEY`, `RENAME TO` of a table that was there, an `EXPECT` rule, another format's table.
   - `RENAME TO` of a table the transaction made is kept, with the rows, keys and indexes it gave it (`Txn::moved`), so `CREATE TABLE
     t_new`, `INSERT … SELECT`, `DROP TABLE t`, `ALTER TABLE t_new RENAME TO t` is one change to everybody else.
   - Every other `ALTER` of a table the transaction made is kept too, with a key, an identity or rows in it, so a migration that
     fails halfway leaves no table (it ran at once, and a ROLLBACK left the table without a word but a notice).
   - DDL that can't be kept runs at once, and what the transaction kept before it. Where the rows there break a rule until the
     COMMIT that mends them, that is refused before any of it runs (`txn::rules_held_by_lake`).
8. **A `COPY` into a table with a `UNIQUE` is the transaction's**, as one into any other table (ADR-067). It ran at once with a notice,
   so a driver that opens a transaction by itself (psycopg) could not roll it back. Each chunk's values are checked as it comes, as an
   INSERT's are at its statement, so a duplicate is refused (23505) by the `COPY` and a savepoint takes it back. Into a keyed table a
   row replaces its key's, as outside a transaction, and the replaced row's value is free. COMMIT checks them again on the leader.
   A merge table's rows add up by key as they are read, so a `COPY` into one still runs at once.

## What it costs

Nothing for a table with no such column: a write asks for a column's digits once a batch, and a batch with none keeps its arrays.
An `ALTER` to less reads the column once; one to more changes the catalog alone, as before. A COMMIT that adds no rule asks nothing more; one
that does reads the columns of its rules again only where another commit wrote the table since the `ALTER`.

## Left

- A lock's function in a column nobody reads isn't called (`SELECT count(*) FROM (SELECT pg_advisory_lock(7)) l`), as `nextval`'s isn't:
  the optimizer drops the column. Postgres keeps a volatile one.
- A parameter the driver itself declares a text (pgjdbc's `setString`) is read as a list beside one where it starts with `{`.
- `ALTER COLUMN … TYPE` with `USING`, and to a type whose values must be written again (an INT from a BIGINT): a change of its own.
- A `TIMESTAMP(p)`'s digits aren't in a RowDescription's type modifier, though they are in `pg_attribute`.
- `CREATE TABLE … AS SELECT` of such a column drops its digits, as it drops a `VARCHAR`'s length.
