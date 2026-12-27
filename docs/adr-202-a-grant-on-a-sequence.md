# ADR-202: A grant on a sequence itself gives its numbers

**Status:** built, 2026-12-27. Adds a kept right to ADR-198.

## The gap

A sequence's numbers were for whoever may write a table that takes them: by its identity column, or by a `DEFAULT nextval('s')`. That is
enough for a table numbered by the database, and says nothing to grant. But Hibernate, EclipseLink and older applications ask for a row's
number first, `SELECT nextval('orders_seq')`, and then insert the row with it. No table's record says that `orders` has to do with
`orders_seq`, so only a superuser could take a number of it, and an application signed in as a user of its own could insert nothing. ADR-198
refused the grant with the way out (`ALTER SEQUENCE … OWNED BY`), which a script written for Postgres hasn't.

## What is kept

`GRANT USAGE | SELECT | UPDATE | ALL ON SEQUENCE a, b` and `ON ALL SEQUENCES IN SCHEMA s` are grants of the kind there is for an extension's
objects (`users::On::Object`), of kind `sequence`: `USAGE` gives `nextval`, `UPDATE` gives `nextval` and `setval`, `SELECT` reads the
sequence. What gave the numbers before still does: a right on a table that takes them (`seq::moved_by`, `seq::read_by`), so nobody has to
add a grant.

- **All of a schema's** is kept as `s.*`, for those made later too, as a grant on a schema is for the tables made later. An `ALTER DEFAULT
  PRIVILEGES … GRANT USAGE ON SEQUENCES` changes nothing that is kept and says which grant does.
- **It follows the sequence:** renamed with it, gone with it, so a new sequence of an old one's name is no one's.
- **It writes no table:** its holder isn't a writer by it (`Access::writes`), at no door.
- **A `REVOKE`** takes the grant back, and is refused while a right on a table that takes the numbers still gives them (invariant 676).
- **A project** grants on the sequences of its own schemas, as on its tables, and a branch of some schemas keeps the grants on theirs.
- `has_sequence_privilege` and `pondra.grants` show it. A sequence of an attached database is asked by the grants on its tables, as before.

An older node that reads such a grant takes it for one on a kind it doesn't know, which gives nothing.

## Checked

- `pg_roles::tests::a_grant_on_a_sequence_is_kept_and_follows_it`, `node::tests::a_grant_on_a_sequence_gives_its_numbers`.
- `tests/forms/role_scripts.slt`, and the page's own example (`sql/grant.mdx`).
