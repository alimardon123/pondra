# ADR-215: a protected database is refreshed by whoever may apply to it

**Date:** 2026-12-27 · **Status:** accepted · **Builds on:** ADR-047 (branches and REFRESH), ADR-058 (protected databases and APPLY),
ADR-163 (a project's fence)

## Context

`ALTER DATABASE test REFRESH` brings a branch's tables up to its base's. On a protected database it was refused to everyone, so a
shared test database could only be kept current by lifting its protection, which an admin does and which is then written down.
Keeping a test database current is an apply's job too, and the people who may apply to it are the ones who should be able to refresh it.

## Decision

1. **Who.** On a protected database, a REFRESH is let through to whoever may apply to it (`protected_right` in `protect.rs`, the one rule
   APPLY, APPROVE and REFRESH share): a user granted APPLY on that database, whoever runs the nodes (their tokens, their key), or an open
   lake. A superuser without APPLY is refused, as an apply is. The refusal names what is missing: `GRANT APPLY ON DATABASE test TO …`, or an
   admin lifting the protection.
2. **Rows, not definitions.** A REFRESH of a protected database brings rows and no definition. Before anything is written, each table the
   REFRESH would bring is compared with the table here (its CREATE TABLE and properties, and each enum column's labels). Any that differ
   are refused in one message, by name, and no row moves. The way out is the same project applied to both sides, then the REFRESH; or a
   REFRESH of the other tables by name, which works.
3. **A branch keeps its own publishing.** A REFRESH used to clear a branch's `publish`, since its copy of the base's is the base's. Each
   table keeps its own publishing on every REFRESH, protected or not. A published keyed table keeps no past, as `SET (publish = …)` makes it.
4. **Views.** A materialized view made by an apply on each side is no longer refused for its ids: views are compared by their SQL
   (`materialized_sql`), and the base's record comes with its rows. A view an apply changes while the REFRESH runs is refused (40001): REFRESH again.
5. **A developer's branch.** A full clone copies grants, so prod's CI user holds APPLY on a developer's branch too. There, a REFRESH by
   that user is refused: a REFRESH names only the database it runs on, and only a protected one is refreshed by whoever may apply. The
   developer's rows are not thrown away by a CI job that was never meant to reach them.

Still refused as before: a REFRESH of a protected database through `check_ddl` (the raw door, and CASCADE's steps), DROP DATABASE and SET
LOCATION of it, a REFRESH asked from the base's node, and a REFRESH of an unprotected branch by anyone but its owner or an admin.

## Consequences

- A test database can stay current with its CI user's APPLY and no protection lifted. The protection itself is unchanged, its audit
  line unchanged, and the database's definitions are unchanged by the REFRESH (invariant 686).
- A REFRESH can now be refused for a definition that differs: the project's apply, not the REFRESH, fixes it.
- A refusal here leaves the files the folds wrote to the sweep of orphans, as any refusal after them does.
- While test is ahead of its base (a column added there first), the tables that differ wait for the base's apply; the others are refreshed by name.
- Not done: a REFRESH that brings a table which isn't here yet is refused too (a new table is a definition), so a new table comes by an apply.

## Checks

`cargo test --lib` (`protect`, `branch`, `rights`, `node`: `redefined_is_a_definition_that_differs`,
`apply_lets_a_user_refresh_and_nothing_more`, `a_refresh_of_a_protected_database_is_let_to_whoever_may_apply`) and
`tools/environments_check.py --refresh` (refused by APPLY, a READ ONLY user refused, rows brought with ci unable to read them, the
definitions, grants and protection as they were, a plan with nothing to change, a column and an enum label refused by name, a branch that
isn't protected refused).
