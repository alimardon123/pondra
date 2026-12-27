# ADR-198: a role set up as for Postgres

**Date:** 2026-12-27 · **Status:** accepted, built · **Goes on from:** ADR-036, ADR-067

The page of a framework that says how to set its database up, a company's own script and `pg_dumpall` all begin with the same dozen
statements: `CREATE ROLE app WITH LOGIN NOCREATEDB PASSWORD '…'`, `GRANT CONNECT ON DATABASE shop TO app`, `GRANT USAGE ON SCHEMA public
TO app`, `GRANT SELECT ON ALL TABLES …`, `GRANT USAGE ON ALL SEQUENCES …`, `ALTER DEFAULT PRIVILEGES …`. Of them Pondra took the fourth.
The others were syntax errors, though what most of them ask for is so here with nothing done.

## Rights here are on tables

A user here signs in, sees a schema's tables by its rights on them, takes a sequence's numbers where it may write a table that uses them,
calls any function, which reads and writes what its caller may, and makes temporary tables. It never makes a table, a schema, a database or a role: a superuser does. A grant on a schema is for the
tables made there later too. That stays, since it is simpler than Postgres's four layers (the database, the schema, the table, the
sequence), and nothing in it is less safe. So no new right is kept.

## What a statement of Postgres's comes to

- **It is so here:** it answers as Postgres does, with a `NOTICE` that says what it comes to. `GRANT USAGE ON SCHEMA`, `GRANT CONNECT`
  and `TEMPORARY ON DATABASE`, a `GRANT` on a sequence, a function, a type or a language, and the words `INHERIT`, `NOCREATEDB`, `NOCREATEROLE`, `NOREPLICATION`,
  `NOBYPASSRLS`, `ENCRYPTED`, `CONNECTION LIMIT -1`, `VALID UNTIL 'infinity'` of a role. What it names is looked up first: a schema, a
  sequence, a function or a role that isn't there is the error it is in Postgres.
- **It isn't:** it is refused (`0A000`) with the statement that does it. `CREATE` on a schema and `ALL` on a database are a superuser's;
  `CREATEDB` and `CREATEROLE` too; `CONNECTION LIMIT 5` is `MAX_QUERIES`; a password's end is a token's.
- **`ALTER DEFAULT PRIVILEGES … ON TABLES`** is so when the role has the same privileges on the schema, which a script's
  `GRANT … ON ALL TABLES IN SCHEMA` before it gave. Where it hasn't, it is refused with that grant: the tables there now would come with it,
  and the script didn't say so.
- **A table's other privileges:** `TRUNCATE` is `DELETE`'s here, and `REFERENCES` and `TRIGGER` are a superuser's. All seven of Postgres's
  together are `ALL`; otherwise the refusal says what to leave out.
- **A `REVOKE`** of `USAGE` on a schema, or of a sequence, is so while the role has no right on a table there. Where it has one, the user would
  still see the schema or read the sequence, so it is refused with what to take back. `REVOKE EXECUTE ON FUNCTION` is refused: every user may
  still call it.

- **A sequence that is no table's** gives its numbers to nobody but a superuser, so a grant on it is refused, with the `ALTER SEQUENCE …
  OWNED BY` that makes it a table's.
- **`REVOKE ALL ON DATABASE`** also takes back `CLONE`, `APPLY` and `APPROVE`, the rights on a database that are kept. A `REVOKE` on a table
  or a schema takes back a grant on what it was given on, as before, and a `NOTICE` now says which others still give the role a right there.
- **`GRANT ALL ON SCHEMA`** gives the rows of every table there, as before; in Postgres it is `USAGE` and `CREATE`. A `NOTICE` says so.

It is never answered as if it had done what it didn't (invariant 676). A script that gives too little stops with a refusal, and one that
means to take a right away never leaves it standing in silence.

## Several at once

`GRANT SELECT ON a, b TO r`, `ON SCHEMA a, b`, `IN SCHEMA a, b` and `DROP ROLE a, b` are one statement each: every name is looked up before
the first change is made, so one that isn't there leaves nothing half done. `CREATE ROLE a IN ROLE b` makes the role and grants it the
other. `TO GROUP r`, `GRANTED BY` and a `REVOKE`'s `CASCADE` are read past: nobody here grants what they were granted, so there is no
one to take along. `WITH GRANT OPTION` and `WITH ADMIN OPTION` are refused.

## A password comes as it is kept

`pg_dumpall` writes a role's password as its SCRAM verifier, `SCRAM-SHA-256$4096:salt$stored:server`. Pondra keeps the same four parts, so the
verifier is kept as given, and the user signs in with the password it has. (It was taken for a password before: the user could sign in
only with the verifier's text.) An `md5…` hash can't check a SCRAM sign-in, and is refused.

## What stays

Schema and database rights of their own, column rights on `INSERT` and `UPDATE`, `NOINHERIT` with `SET ROLE`, and owners: `OWNER TO` is read past
as before. `ALTER ROLE … SET name TO value` comes next.
