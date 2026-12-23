# ADR-100: Foreign keys are enforced

**Date:** 2026-12-23 · **Status:** accepted (the owner's pick, 2026-12-22: "Enforce them as Postgres does") and built, but for what
"Left" names · **Builds on:** ADR-057 (constraints; its refusal of a `FOREIGN KEY` that doesn't say `NOT ENFORCED` ends here),
ADR-067 (transactions), ADR-087 (statements sent as one), ADR-092 (a write lands on what it read).

## Context

`REFERENCES` was refused (0A000) unless it said `NOT ENFORCED`. With `ON VIOLATION FAIL | DROP ROW | KEEP` beside it a child's new
rows were checked against the parent, but nothing looked at the children when a parent's row went. So a migration written for
Postgres stopped at its first foreign key, and Django, Rails and Alembic write one for every relation.

What it costs Postgres, on the machine this was built on: 1M child rows take 1.75 s without a foreign key and 16.9 s with one (a
lookup and a lock a row), and deleting 10 parents of 4M child rows with no index on their column 4.1 s (a scan a parent). A
lakehouse can do both better: one join for a statement's rows, whatever their number, on either side.

## Decision

### The rule, and where it is held

1. **No commit leaves a child row whose key no parent row holds** (invariant 537). Each side reads the other before it writes, and
   says up to which commit it read. The sequencer, which puts every write in order, sends a write back if the other side moved since.
   No lock is needed for the answer to be right. A `UNIQUE`, a check added meanwhile and a transaction's own rows are held so already.
2. **A child's new rows are looked up in the parent on the node that got them.** The part, or the file commit, that carries them says
   the parents and the commit each was read at (`Part::parents`). Beside each table's last commit the sequencer keeps the last one
   that took a key away from it (`Written::let_go`); a part read before that goes back, and the node looks again itself.
   - Cost: one look in a map for a part that has a key. No message more, and group commit as it is.
   - Inserts into a parent, and updates that leave its key alone, never send a child back.
   - A key a follower doesn't find may be one it hasn't seen yet: it catches up and asks once more before it says 23503.
   - An `UPDATE` of a child that leaves the foreign key's columns alone looks nothing up, as in Postgres.
3. **What takes a key away from a parent is a transaction of its own** (`links::takes`): a `DELETE`, an `UPDATE` that changes a
   referenced column, a `MERGE` or an upsert that does. One commit holds the parent's change and all its children's. An `UPDATE` that
   sets no referenced column stays on the path it had, and so does an `INSERT`.
   - The keys taken away are the old rows' keys that no new row has (`links::let_go`). None: nothing more is asked.
   - The child is read before the commit, with no lock, by the node that runs the statement (`links::looked`). In the commit's turn
     only the child rows that came since are read. The turn waits for the commits in flight that write the child, and for no others.
   - Child rows that reach the log between that look and the flush: the flush says up to when it read the child
     (`Flush::children`), and the sequencer sends it back.
4. **What a COMMIT checks is what the transaction kept**, not a queue of checks: its rows' keys must be in the parents, and the keys
   it takes away in no child.

### Statements, transactions and deferral

5. **A check is made at the statement's end, on the rows as they are then**: `INSERT … VALUES (1,2),(2,1)` into a table that names
   itself passes, and so does deleting both rows of a cycle at once. `RESTRICT` is looked at before the statement's actions, `NO
   ACTION` once all have run.
6. **`DEFERRABLE`, `INITIALLY DEFERRED` and `SET CONSTRAINTS`** say which keys wait for COMMIT (`txn::Waits`, invariant 564; a
   savepoint copies it, and `ROLLBACK TO` puts it back). COMMIT looks at the kept rows of every DEFERRABLE key, whatever was said.
   `SET CONSTRAINTS … IMMEDIATE` looks at what waits at once. Outside a transaction it warns (25P01), and a deferred key is checked at
   its statement. A RESTRICT never waits, and an action runs at its statement, deferred or not. Django defers every key, so its COMMIT
   asks once for each, where an immediate one asks at each statement.
   **`ALTER TABLE t DISABLE TRIGGER ALL` and `SET session_replication_role = replica`** switch keys off for a transaction (Rails'
   fixtures, `pg_restore --disable-triggers --single-transaction`): its statements ask them nothing and run none of their actions
   (`txn::switched_off`: a table's own keys, and those that name it, each as its table was switched). Its COMMIT says so
   (`Commit::unasked`), and the leader asks every enforced key of its rows, as it does a DEFERRABLE one's: no key is left broken.
   Postgres never looks, and keeps the orphan.
7. **Isolation.** A check reads the transaction's own rows over the newest commit in `READ COMMITTED`, over its snapshot in
   `REPEATABLE READ`. The COMMIT looks past the snapshot in both, so 23503 can come there.

### Actions

8. **One loop runs them** (`links::follow`, invariant 538), a level at a time, in the statement's transaction. For each key that names
   the table, one query joins the child to the keys that go, and one change of the child is made of it: a `DELETE` for `CASCADE`, an
   `UPDATE` for `SET NULL`, `SET DEFAULT` and `ON UPDATE CASCADE` (each row with its own new key). What that change takes away is the
   next level. A loop, not a call of itself, so a chain of any depth takes no stack.
   - A cycle ends by itself: a step leaves no child row with the old key.
   - Changed rows meet the child's own rules: 23502 for a `NULL` in a `NOT NULL` column, 23503 for a `DEFAULT` no parent holds.
   - The command tag and `RETURNING` are the statement's own rows, as Postgres's are.
   - No right on the child is asked, and its row filters hide nothing from an action: its owner said it (Postgres too).
9. **Finding the children is one read of the child's column a level**, however many parents go. Few keys are named in the read, so
   files whose range can't hold them are skipped: a big child laid out by the key (`CLUSTER BY`, `PARTITION BY`) is read where they
   may be. `CREATE INDEX` on that column is taken and builds nothing.
10. **`TRUNCATE` runs no action.** A table that an enforced key names is refused without its children (0A000, an empty child too).
    `CASCADE` empties them. `DROP TABLE | COLUMN | SCHEMA … CASCADE` drops the keys and keeps the child tables; without it, 2BP01.

### Loading

11. **A bulk write is checked once, with one join**: `INSERT … SELECT` and `COPY` write their files, then their distinct keys are
    asked of the parent (`links::files_met`). In a cluster each node asks for the files it wrote.
12. **Kafka, Flight, HTTP and `COPY FROM STDIN` check each batch**, wait for no lock, and say what they read. A batch with a key no
    parent holds is refused whole (23503), so a child that comes before its parent is. For change streams, whose tables come in any
    order, `NOT ENFORCED ON VIOLATION KEEP` is the right key.
13. **A delete marker into a table an enforced key names is refused** (0A000), whichever door it comes by: a Kafka tombstone, a
    Debezium delete, `_deleted`. The words name the key, SQL's `DELETE` and `NOT ENFORCED`.

### Definitions

14. **A key said in `CREATE TABLE`, `ADD CONSTRAINT` or `ADD COLUMN … REFERENCES`** names the parent's `PRIMARY KEY` or an enforced
    `UNIQUE`, in any column order (42830 otherwise). `MATCH SIMPLE` passes a key with any `NULL`; `MATCH FULL` refuses one half `NULL`.
15. **`ADD … FOREIGN KEY` is `NOT VALID`, then `VALIDATE`.** The entry is committed first, marked unproven, so rows that break the key
    can only grow fewer; one anti-join of the child then proves it, holding nobody. An orphan takes the key off again, and says 23503
    with its values. `VALIDATE CONSTRAINT` is the same look.
16. **In a transaction** a key is one of its kept `ALTER`s: proved at once over the transaction's rows, in nobody else's sight, and
    proved again at COMMIT, which writes the key and its parent's mark in one flush. A migration that fails leaves no key.
17. **The maker of a key needs `SELECT` on the whole parent, as before, and `DELETE` on it**: an enforced key can stop its deletes.
    Postgres has a right for this, `REFERENCES`. An owner has both.
18. **`DROP CONSTRAINT`, `ALTER CONSTRAINT … [NOT] DEFERRABLE | [NOT] ENFORCED`** and renames change the entry alone. A key that stops
    being DEFERRABLE takes a new id, so a transaction that kept an orphan while it could wait is sent back (40001).

### How it is kept

19. **One grammar, one record.** The words after `REFERENCES …` say who holds the key:

    | Said | New child rows | A parent's row goes |
    |---|---|---|
    | nothing, or `ENFORCED` | refused, 23503 | `ON DELETE` / `ON UPDATE`, `NO ACTION` unless said |
    | `NOT ENFORCED ON VIOLATION FAIL` | refused, 23503 | nobody asks |
    | `NOT ENFORCED ON VIOLATION DROP ROW`, `KEEP` | left out and counted; kept and counted | nobody asks |
    | `NOT ENFORCED` | kept and counted, as `KEEP` | nobody asks |

    `NOT ENFORCED` keys keep their meaning, so nothing changes for a lake that has them.
20. **`Constraint` has one new field, `held`** (the two actions, the deferral, whether it is proved), left out where it says nothing.
    The parent's entry gets `kept_for`, the id of the last enforced key made to name it: a parent with none is asked nothing.
21. **An enforced key waits for lake format 37** (`format::ENFORCED`): a node that doesn't know it would delete a parent without
    asking. New lakes start at 36, and the leader moves the lake as it keeps the first such key. Any node takes the statement: a
    follower's catalog is read-only, so it only finds out that every node knows the format, which its leader's answers to its
    heartbeats say now (`format::require_ahead`).
22. **Shown** as Postgres shows it: `pg_constraint`'s columns, `pg_get_constraintdef`, `information_schema`, `SHOW CREATE TABLE`
    (which runs again), `pondra.checks` (where it is `fail`). The errors have Postgres's words and its schema, table and constraint
    fields; who may not read the child is not told its name.

## What still differs from Postgres

- **A key switched off is looked at when the transaction commits** (23503), and `DISABLE TRIGGER ALL` ends with its transaction. By
  itself, outside one, it switches nothing off and warns. No superuser is needed, as it lets nothing in. Rails' block that proves each
  key again after its fixtures (`check_all_foreign_keys_valid!`, PL/pgSQL) is known by its text and asks what the transaction kept.
  What a transaction runs at once (a `COPY` into a table with an enforced `UNIQUE`, with a notice) is asked as ever.
- **Nobody waits.** Where Postgres has a parent's `DELETE` wait for an open transaction that inserted a child, here the `DELETE`
  commits and the other's COMMIT says 23503. The data is as right; the loser is another.
- **`NO ACTION` is looked at after every action of its statement.** Postgres checks in the order its triggers were made, and refuses a
  parent whose child is both cascaded away through another table and referenced directly. Here that `DELETE` passes: at its end no row
  breaks the key, which is the standard's reading.
- **One statement's cascade fits in a transaction's memory** (a quarter of the node's memory for queries), or is 53200 and leaves
  nothing. `TRUNCATE … CASCADE` has no such bound.
- **An index on the child's column doesn't speed a parent's delete**; its layout does.
- A `UNIQUE` or a `PRIMARY KEY` is never DEFERRABLE.
- An `ALTER TABLE` or a `TRUNCATE` with checks still waiting is taken (55006 in Postgres); the COMMIT checks what is there then.
- A `date` and a `timestamp`, two time zones' kinds, or two `NUMERIC`s of other sizes don't make a key together (42804), and a `JSONB`
  column makes none yet (0A000: equal values have many spellings).
- Rows a transaction puts in before it adds a `NOT VALID` key to their table are looked at in its COMMIT, and refuse it.
- A child's key that is also what its own children name, both `ON UPDATE CASCADE` round a circle, is refused where it is made.
- Pondra's `40001` can come from a race that Postgres would have waited out: run the transaction again.
  A child's `INSERT` that keeps losing to deletes of its parent's other rows is looked up again a few times, then gets one too.

## Left

- **Refused by name**, as the rule can't be held there yet: `SWAP`, `CREATE OR REPLACE` and a clone's `REFRESH` of either side; a parent
  whose rows expire (`ttl`); a table another format or another database keeps, either side; a column list after `SET NULL` or `SET
  DEFAULT`; a statement that takes many rows at once through another database's node and would need an action.
- `UNDROP` brings a child back with its keys `NOT ENFORCED`, and says so: `ALTER CONSTRAINT … ENFORCED` proves them again.
- `EXPLAIN DELETE` doesn't name the children it will read.
- Waiting for another transaction's key, as Postgres does.

## Consequences

- **A table with no foreign key pays nothing**: its writes look at an empty list and a `None` in the entry they have in hand.
- **One with a key** pays a key lookup for a child's `INSERT`; one join for a bulk write; nothing for a parent's `INSERT` or an
  `UPDATE` of its other columns; one read of the child's column a key for a parent's `DELETE`; one anti-join for `ADD`.
- A parent that loses keys all the time sends back the child writes in flight at that moment, each for one more lookup: what let a key
  go is kept a table, not a key. By key is the next step if a real load meets it.
- **What holds the lake's lock while it reads a child**: a plain `ADD` for its anti-join (on a big child, `NOT VALID` and then
  `VALIDATE`, which looks outside the lock), and a delete of over 10,000 parent rows or from a parent without a primary key, for its
  scan of the child.
- A node of an older version that joins just as a lake's first key is made may write for about a second as if there were none.
- No plan may take a foreign key as a fact (leave a join out, say): `NOT VALID` can leave orphans.
- No node is asked more, nothing depends on one more, and only the sequencer orders writes, as before (principle 6).

## How it is proved

- **Against Postgres 16**: `tools/fk_check.py` makes random schemas (2 to 5 tables; every action, deferral, two-column keys, tables that
  name themselves), runs the same random statements, transactions and savepoints on both, and compares every answer and every row. What
  may differ is a named rule there. It runs in the harness (`fkeys`).
- **The races**: `src/sim/tests.rs` has a child's write and its parent's delete meet in every order on three members, autocommitted, in
  transactions, from doors, with a key being made between them, and with the leader lost. After each: no orphan, and what was
  acknowledged is there.
- **Every way in and out**: `every_way_rows_enter_a_child_or_leave_a_parent` (invariant 539) lists the doors, SQL's writes, `ttl`,
  swaps, replaces, clones, `UNDROP`, a branch's `REFRESH` and other engines.
- **Every form**: `tests/forms/foreign_keys.slt`.
