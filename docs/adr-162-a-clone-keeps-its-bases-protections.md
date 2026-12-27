# ADR-162: a clone keeps its base's protections

**Date:** 2026-12-26 · **Status:** built · **Builds on:** ADR-047 (environments and branches), ADR-058 (an environment is a server), ADR-060 §5 (a branch is its maker's)

## Context

Whoever holds CLONE makes a branch and is its superuser. A branch took every table with its rows, so its maker read all of the base there, past the column grants, the filters on rows and the missing grants that hold for them in the base. ADR-047 said a table its maker may not read whole is left out; that was never built.

## Decision

In a branch, its maker reads through SQL no row of the base that they may not read in the base.

1. **A table its maker may not read whole comes with no rows.** Whole is SELECT on every column with no filter on rows (`Scope::reads_all`). Its definition comes, so views and an apply still plan, and the maker stays the branch's owner. A filtered copy would write files again; it can come later.
2. **A list of what may come, not of what may not.** `branch::door`, where the statement comes in, stamps on `CloneOf.reads` the tables the asker reads whole. A stamp that is missing, a base from before that answers none, or a table made since the list withholds the rows.
3. **Nothing of the rows is in what is copied.** A hidden table goes as the table it belongs to (`withheld::Rows`): `t$deleted`, a view's `_final` and open windows, a rule's totals. The log is not copied, since it holds every table's rows, dropped ones' too: the rows not yet in files of the tables that come are folded into the branch's own files. An apply's record comes without its steps, tests and errors.
4. **A materialized view goes by its own grant**, whatever it reads. One without rows keeps its marks, so it doesn't fill by itself; `CREATE OR REPLACE` fills it from the branch's tables.
5. **A FOREIGN KEY whose parent has no rows is NOT ENFORCED** in the branch, after a REFRESH too, or every insert would be refused.
6. **The clone says so:** "without rows, as ann may not read them whole in prod: hr.pay (GRANT SELECT ON … TO ann)". `pondra apply` and `pondra branch` print it.
7. **REFRESH asks again.** The base's pin keeps whose branch it is (`Pin.maker`) and answers with what they read now. A table named that they may not read whole is refused (42501); a plain REFRESH skips such tables and names them; one granted since comes whole.
8. **A base on another server goes by the rights of the user its pin is asked with** (the link user), an admin's clone too: that server knows no other. So the link user needs SELECT besides CLONE. `pondra ci init` grants its users both, and prints the GRANT for a link user made before.

Unchanged: a superuser, a token, whoever runs the nodes, an open lake, and an agent's own branch, which the node makes and its user reads by their grants in the base.

## What reaches outside waits

A clone copies its base's connections (`cn/`), attached lakes (`a/`), databases attached from other engines' catalogs
(`o/`) and remote function addresses (`f/`) live at once. Left as they are, a branch could write to production's attached
lake or through production's connection, and an attachment with no secret would open with the machine's own identity.

**Decision.** `branch::make` marks each copy of these four kinds as *waiting*. The mark is a field of the entry
(`waiting`, default false, not written when false), not a drop: the refusal then names the fix. Only a copy of the base's
own entry is marked: an attachment at a moment (`at`) has no lake of its own and is not marked, and an attachment over a
connection waits with its connection (it is read as waiting while the connection is, `ext::read_attached`). The clone's
own link to its base is made after the copy and never waits.

**While it waits** (55000, `branch::waits`, one sentence that ends in what binds that kind): a connection's files are not read (`ext::connected`),
an ATTACH over it is refused (`ext::attach_connection`), an attached name is not read or written (`ext_names::attached_table`),
an Iceberg catalog is not signed for (`catalogs`), a function is not called (`udf`, the Flight call), and a lake attachment is
not opened (`ddl::attached`; `ddl::sync` leaves it out). The mark is cleared by what binds it here: CREATE OR REPLACE and
ALTER CONNECTION, a plain ATTACH over the entry (ATTACH has no OR REPLACE, so it replaces a waiting entry), POST
`/functions/{name}`, or an apply of this database that runs such a statement. An apply's skip of an attachment (`apply.rs`)
needs the entry present and not waiting; a clone limited to schemas, which leaves attachments out, attaches them again on
its next apply.

**Read-only attachments wait too**: one rule for all of them. `pondra.databases` says `waiting` (its column, with a row for each waiting attachment), and the
clone's notice lists them.

**An agent's own branch** (made by the node for its user, `CloneOf.agent`) keeps today's behaviour: its copies are not
marked. Its base is the user's own database, not another company's.

**Older nodes ignore the mark.** A node from before this part reads the entries without the field, so a clone made by a new
node and served by an old one is live: the mark protects only where the new node serves the branch. Until every node that
serves a branch is at this part, a branch of production should be served by nodes at this part.

**Tests.** `tools/environments_check.py`, function `waiting_check`: each of the four is refused in a branch with its words,
still works in production, and works once bound; an apply with `[branch] attach` binds it; a stand-in server counts requests
(none from the branch before binding); a limited clone's apply attaches again.

## Consequences

- A branch on another bucket has a table's folded rows beside its base's files, so a scan reads a table's files a bucket at a time (`scan::by_store`). It read them all in the first file's bucket before, and failed (a REFRESH's too).
- CLONE alone makes a branch of definitions. A team whose developers held only CLONE grants them SELECT too.
- A user of one database who clones another attached beside it gets the tables that grants naming it (`GRANT SELECT ON prod.sales.orders`) give, and none of a database that signs in on its own. A REFRESH of that branch brings no rows: its base doesn't know the user.
- A branch from before keeps its rows. If a user made it, its REFRESH is refused until it is made again; a token's goes on.
- A view the maker reads whose own tables are all withheld comes whole with the clone, and no REFRESH brings it up to date: make the branch again.
- What is not held back: definitions (a view's query, a CHECK, an enum's labels), the workspace's files, and a view's marks (how far it has read, which can be a time).
- During a rolling upgrade, a leader of the release before makes branches as it did.
