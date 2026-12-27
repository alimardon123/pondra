# ADR-155: a database that finds names in any letters

**Date:** 2026-12-26 · **Status:** built · **Builds on:** ADR-039 (a lake's format moves only for what needs it)

## Context

Postgres reads a name without double quotes in lower case and one in them as it is written, so a tool that writes `"CustomerID"` in one place
and `CustomerID` in another names two columns. Those who come from SQL Server or Azure SQL have such names in every table, load them with tools
that quote some and not others, and are used to `customerid` finding `CustomerID`. Postgres's users count on the opposite. Neither can be the
only way.

## Decision

1. **A setting of the database, named as Azure SQL names it.** `catalog_collation` is for names: `'postgres'`, the way there was, or
   `'case_insensitive'`. `collation` is for text, which stays another matter: `'case_sensitive'` alone, any other value refused by name. It is
   given when a database is made (`CREATE DATABASE d WITH (…)`) or later (`ALTER DATABASE CURRENT SET (…)`), and kept with the database's
   other defaults. A database with no value is read Postgres's way.
2. **One step writes names as they are stored, before anything else reads the statement** (`as_stored`, a front pass). It walks the statement's
   scopes (`scopes.rs`, the walk `read_csv`'s named arguments share), finds each name's relation or column whatever its letters, the exact
   spelling first, and writes the stored spelling in double quotes. A name it makes (`CREATE TABLE`, `AS`) is written as it was spelt. So every
   later step, the engine and the files see exact names, as they do in any database, and a database that doesn't ask for it pays for one look at
   a kept value.
3. **Statements that are read by words** (Pondra's own ALTERs, COPY's options, GRANT, COMMENT) have the same done over their tokens, by the same
   rule (`as_stored::words`); `ddl::resolve` finds a table's stored name for the doors that take a name and no SQL.
4. **The database a session is in decides**, `USE` included, for every name of its statements, another database's too: one statement has one way
   to read a name.
5. **Two names that differ by case alone are one.** A second is refused as a second of the same spelling is (42P07, 42701). The setting is
   refused (55000) while a database has such a pair, naming it. Taking it off is allowed, with a notice of the names that need their quotes.
   Nothing is rewritten by either. The leader asks it where it writes the name (`ddl::unclaimed`), so two sessions at once make one.
6. **A view's query is read Postgres's way whatever the setting says.** One made under the setting has its names in quotes already, and one
   made before it was read so when it was made. So the setting changes no view, on or off. A function's, a procedure's and a task's text is
   kept as its author wrote it and read as the database reads names when it runs: exact names go on either way, and one that writes `TM` for
   `Tm` is refused (42P01) once the setting is off.
7. **A name that can't be told is asked of the planner, and refused where it can't tell either.** The columns of a file, a table function or a
   PIVOT are the planner's to say; it is asked only where a name needs them. One that a query around has, beside a relation whose columns
   nobody knows, is refused (42702) and wants its table's name before it: read as the outer one, it could be another column without a word.
8. **It moves the lake to a format of its own** (`format::ANY_CASE`), by that statement alone: a node from before would find no `customerid`,
   and would make `orders` beside `Orders`.

## What was weighed

- *Fold every name and keep the one to show beside it*: each provider, file, statistic and catalog row would hold two names.
- *Compare without case wherever two names meet*: some 520 places read a name. One of them missed is a column not found, or worse, NULLs.
- *A dictionary of the stored names over the statement's tokens*: it can't tell a new name from a type or a function, nor `a."ID"` from `b."Id"`.
- *`true` and `false`, or one setting for names and text*: Azure SQL splits the two, and a value with a name can have a third one day.

## Consequences

- With the setting on, 8,868 of the 8,876 records of `tests/forms` answer the same; the other eight state what differs by design (`"Id"` beside
  `id`). With every name's letters changed at random, those that differ show the letters or compare a name as text.
- A function's, a type's, a user's, a connection's and a database's name, a setting's and a struct's field are read as before.
- The keys of a row that is sent as JSON (`/append`, a Kafka message) are data, matched as they are written: `customerid` is refused beside
  `CustomerID`, as a key no column has. An unknown name in a batch is refused by name, so nothing goes missing.
- Tests: `as_stored::tests`, `name_case::tests`, `tests/forms/name_case.slt`, `tools/upgrade_check.py` (the format).
