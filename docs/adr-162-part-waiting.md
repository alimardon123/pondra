# ADR-162 (part): what reaches outside waits in a clone

*This is the section of ADR-162 on waiting entries. It is merged into ADR-162 later.*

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
