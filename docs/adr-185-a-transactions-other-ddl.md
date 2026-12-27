# ADR-185: a transaction's views, types, functions, comments and schemas are its own until COMMIT

**Date:** 2026-12-26 · **Status:** accepted, built · **Goes on from:** ADR-067 §8

A transaction kept its tables' DDL until `COMMIT` and ran the rest at once: `CREATE VIEW`, `CREATE TYPE`, `CREATE FUNCTION`, `COMMENT ON`,
`CREATE SCHEMA`, `DROP INDEX`. What runs at once first lands what the transaction had kept. So a migration of Alembic's or Django's that made
an enum type, a table and a view, and then failed, left the first half of it in the lake, and running it again was refused with "already
exists". Postgres leaves nothing.

## How

- **A draft of the catalog** (`store::Draft`). A statement of these kinds is carried out in the transaction by its own kind's code
  (`ddl::apply`), checks and all. The catalog lays what it writes in a draft, and every read of the catalog that the transaction's statements
  make goes through that draft first (`Catalog::draft`), whichever task of the query makes it. So a view made there is read, listed and
  described there, and no kind has code of its own for a transaction. Nobody else has the draft. `ROLLBACK` drops it, and a savepoint
  keeps the one it had. `EXPLAIN CREATE MATERIALIZED VIEW` writes in a draft too, as it did by itself before.
- **`COMMIT` sends the statements, not the records**, and the leader carries them out again under the lake's lock, in one commit with the
  transaction's tables and rows. What another session did meanwhile is met by the same checks as any statement's: a view of that name
  is there by now, the table it reads is gone, a column has the type that is dropped. Then nothing is written. Each record a statement
  writes is sent with the hash of what the lake had there, so one that another session replaced meanwhile (the view it drops, or one it makes
  `IF NOT EXISTS` or `OR REPLACE`) is 40001 before anything is carried out, as Postgres's "tuple concurrently updated" is. A statement that runs at once (below) has
  what was kept before it asked the same first.
- **Before the tables or after them.** The leader makes, drops and changes the transaction's tables in one step. A drafted statement that
  read or wrote nothing that step leaves goes before it (`DROP VIEW v`, so that `DROP TABLE t` finds no reader), any other after it (a
  view of a table made in the transaction). The draft knows, as each read goes through it. The tables that the transaction made aside,
  under hidden names, are no one's to find there: a type's new label isn't written in them. The indexes and comments that follow a
  renamed table are moved in that step, and what comes after it finds them so.
- **A renamed view's readers follow it**, as outside a transaction, but where another view or table takes the name in the same transaction: they stay on
  it then (ADR-030), as a model built aside and swapped in needs. What the transaction drafted is worked out again at that moment.

A read of the catalog outside such a transaction costs one look at a counter more. In one, answers and plans that are kept by the catalog's version
are neither used nor kept.

## What stays

- A statement that writes more than these records runs at once, with the notice, as before: a materialized view, a sequence, a task, grants, a
  label added to a type that a table uses, `DROP SCHEMA … CASCADE`, `CREATE OR REPLACE TABLE`.
- So does a `DROP`, a rename or a dropped column of a table that a drafted statement of the "after" kind named: `CREATE TABLE a`, `CREATE VIEW v`
  on it, `ALTER TABLE a RENAME TO b`. A `DROP TYPE` or a type's change names every table, made or not yet, and a `DROP SCHEMA` those of its schema. What
  was kept before it then runs first, in its order.
- So does any of these statements once the transaction renamed a table that views read, and no table of its own has the old name: the views follow
  the table as the `COMMIT` is carried out, and name none until then.
- A node from before this version refuses a `COMMIT` with such statements whole, so while a cluster is updated a migration may have to be run again.
- `REPEATABLE READ` refuses all DDL, as it did.

## Checked

`cargo test --lib`: `a_transactions_other_ddl_is_its_own_until_commit` (each kind: read by its own statements and by nobody else's, the catalog as
it was to the byte after `ROLLBACK` and `ROLLBACK TO`, and the same records as outside a transaction after `COMMIT`),
`a_migration_that_fails_halfway_can_be_run_again`, `what_a_transaction_drafts_keeps_its_place_among_its_tables`,
`drafted_ddl_meets_what_others_did_meanwhile`, `drafted_ddl_leaves_what_others_made_meanwhile`,
`a_renamed_tables_indexes_and_comments_stay_beside_drafted_ddl` and `ddl_that_isnt_drafted_lands_what_was`.
