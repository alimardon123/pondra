# ADR-202: A grant on a sequence itself gives its numbers

**Status:** built, 2026-12-27, with ADR-198.

## The gap

A sequence's numbers were for whoever may write a table that takes them: by its identity column, or by a `DEFAULT nextval('s')`. That is
enough for a table numbered by the database, and leaves nothing to grant. But Hibernate, EclipseLink and older applications ask for a row's
number first, `SELECT nextval('orders_seq')`, and then insert the row with it. No table's record says that `orders` has to do with
`orders_seq` (an `OWNED BY` is only told what a `DROP TABLE` does here), so only a superuser could take a number of it, and an application
signed in as a user of its own could insert nothing.

## What is kept

`GRANT USAGE | SELECT | UPDATE | ALL ON SEQUENCE a, b` and `ON ALL SEQUENCES IN SCHEMA s` are grants of the kind there is for an extension's
objects (`users::On::Object`), of kind `sequence`: `USAGE` gives `nextval`, `UPDATE` gives `nextval` and `setval`, `SELECT` reads the
sequence. What gave the numbers before still does: a right on a table that takes them (`seq::moved_by`, `seq::read_by`), so nobody has to
add a grant.

- **All of a schema's** is kept as `s.*`, for those made later too, as a grant on a schema is for the tables made later. An `ALTER DEFAULT
  PRIVILEGES … GRANT USAGE ON SEQUENCES` changes nothing that is kept and says which grant does.
- **It follows the sequence:** renamed with it, in one commit, also where a dropped table's sequence makes way for one of its name; and gone
  with it, before it, so a new sequence of an old one's name is no one's whatever fails between. A table that is replaced keeps the grants
  on its identity's sequence, as it keeps its own.
- **It writes no table:** its holder isn't a writer by it (`Access::writes`), at no door.
- **A `REVOKE`** takes the grant back as it was given, and a `NOTICE` says what still gives the same: the grant on all of the schema's, the
  one by name, or a right on a table that takes the numbers (invariant 676).
- **A project** grants on the sequences of its own schemas, as on its tables, and a branch of some schemas keeps the grants on theirs.
- `has_sequence_privilege` and `pondra.grants` show it. A sequence of an attached database is asked by the grants on its tables, as before.

The grant waits for lake format 11, whose nodes all read a grant on an object of a kind (invariant 377). One of them that is older than this
takes it for a grant on a kind it doesn't know, which gives nothing.

## Checked

- `pg_roles::tests::a_grant_on_a_sequence_is_kept_and_what_a_revoke_leaves_is_told`, `node::tests::a_grant_on_a_sequence_gives_its_numbers`.
- `tests/forms/role_scripts.slt`, and the page's own example (`sql/grant.mdx`).
