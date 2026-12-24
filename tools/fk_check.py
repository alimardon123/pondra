#!/usr/bin/env python3
"""Foreign keys the same as Postgres 16's: random schemas and random statements, run on two servers and compared.

  fk_check.py [--secs 60] [--rounds N] [--seed 1] [--only N] [--program target/release/pondra]
              [--left DSN] [--right DSN] [--out file.json]

Each round (its own random.Random("seed/round"), so `--seed 7 --only 12` runs round 12 alone) starts from no tables.
It makes 2 to 5 tables t0 ... with id, u, a and b (UNIQUE, DEFAULT and NOT NULL as drawn), then 1 to 6 foreign keys
k0 ... (a child, a parent's id or its UNIQUE u, or one schema in five a two-column key on the parent's UNIQUE (a, b);
the actions and the deferrability drawn; half written in CREATE TABLE where the parent is there already, the rest by
ALTER TABLE), then up to 8 rows a table in one transaction with SET CONSTRAINTS ALL DEFERRED, then 30 to 60 statements:
INSERT (one in three with ON CONFLICT), DELETE, UPDATE, rarely TRUNCATE, DROP TABLE and CREATE it again, ADD, DROP,
VALIDATE and ALTER CONSTRAINT, SET NOT NULL, a CHECK, a UNIQUE or a unique index added and dropped again (more of them in
transactions, where writes of the same table come before and after), and in transactions of 1 to 6 statements (one in five
ending in ROLLBACK) SAVEPOINT, ROLLBACK TO, RELEASE, SET CONSTRAINTS, and a table's keys or all of them switched off and on
(DISABLE and ENABLE TRIGGER ALL, session_replication_role; on again before the COMMIT, as Postgres keeps the first). A refusal inside a transaction is followed by ROLLBACK, or ROLLBACK TO a
savepoint that is there; that statement is in the script too.

Both servers get each statement over the Postgres protocol (psycopg 3), one at a time, in autocommit mode with the
transactions written as statements. After each statement the tool compares whether it was refused, the command tag's
count and the SQLSTATE. After each end of a transaction, and after each autocommitted statement, it compares every
table's rows (sorted by id) and checks the left side for orphans under its valid keys (a plain anti-join). Inside a
transaction, every third statement, the rows are read there too. A round stops at its first difference. The run stops
at the first difference too: that script is made small (statements, a table with its keys, one key, one row of an INSERT
left out while the same kind of difference stays; 60 s at most) and printed as SQL, with each side's answer beside the
statement it failed on. The report: seed, rounds, statements, how many of each kind ran, how many were refused by
SQLSTATE on both, and the allowed cases below.

Allowed, each named in the report and counted; anything else is a difference:
  codes            both refuse, with different SQLSTATEs of class 23 (23502, 23503, 23505, 23514) or 21000 (one row met twice
                   by an ON CONFLICT DO UPDATE), or the right with 55006 (below): a statement that breaks two rules is
                   refused by whichever is looked at first.
  no-action-late   the right side (Postgres) refuses a DELETE or UPDATE with 23503, the left side takes it, leaves no
                   orphan under its valid keys, and the table has a CASCADE, SET NULL or SET DEFAULT key to it: the
                   left looks at NO ACTION only once all of the statement's actions have run. The round ends there
                   (inside a transaction once the left's COMMIT is answered, taken or 23503).
  pending          the right side refuses a statement on a table's definition (or a TRUNCATE) with 55006, as checks of
                   its rows still wait for COMMIT, and the left side takes it: COMMIT checks what is there then. The
                   round ends there, as above.
  ddl-after-writes the left refuses a change of a table's definition with 0A000, as its transaction has written rows
                   of the table that wait for COMMIT, or mended rows for a constraint it adds; the right takes it, or refuses the rows
                   it looks at. Not a matter of keys. The round ends there.
  at-once          the left ran a change of a table's definition in a transaction at once (its notice says so), and the
                   transaction then ended without a COMMIT, or went back to a savepoint: the left keeps the change. The
                   round ends there.
  switched-off     the left refuses a COMMIT, or a SET CONSTRAINTS ... IMMEDIATE, with 23503 in a transaction that switched keys
                   off, the right takes it, and holds an orphan then. (The left holding one is the difference it always is,
                   and a refusal where the right holds none is one too.) The round ends there.
  written-before   the same in a transaction that added a NOT VALID key: the left asks at COMMIT for the keys of every row the
                   transaction wrote, the right only of those written after the key was added. The round ends there.
  one-name         the left refuses a CHECK the name of a unique index of its table, or the index the CHECK's (42710): its
                   index is a constraint, and the right's is none. The round ends there.
  memory, 40001    none: an out-of-memory (53200) or a serialization failure (40001) on either side is a difference,
                   a 40001 with one session being a bug.

Not drawn, on purpose: an UPDATE, or an INSERT ... ON CONFLICT DO UPDATE, that gives several rows new id or u values,
new values of a or b in a table with a UNIQUE on them, or a `u` upsert of several rows. UNIQUE is checked row by row in the
order the rows are met, so such an answer depends on that order, which is each server's own. An UPDATE that sets a
and b to one constant over several rows is order-free, so it is drawn.

Exit 1 on a difference, 0 otherwise. Without --left or --right it starts the server itself: a Pondra node with
harness.py (--program, the release build, never built here) and a Postgres 16 with initdb and pg_ctl from
PONDRA_PG_BIN (else /usr/lib/postgresql/16/bin), as clients_check.py does. With both DSNs it starts nothing.
"""
import argparse
import collections
import contextlib
import copy
import itertools
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)  # (harness.py is imported only to start a node)

import psycopg  # noqa: E402  (psycopg 3: the one client both servers are tried with)

NAMES = 5  # (t0 ... t4 at most: a round starts and ends by dropping these)
ACTIONS = ["NO ACTION", "RESTRICT", "CASCADE", "SET NULL", "SET DEFAULT", None]  # (None: left out)
DEFERS = [None, "DEFERRABLE INITIALLY DEFERRED", "DEFERRABLE"]
CLASS23 = {"23502", "23503", "23505", "23514"}
NEVER = {"40001", "53200"}
NOTES = []  # the left side's notices since the last statement (`main`)
LATE = {"CASCADE", "SET NULL", "SET DEFAULT"}
COLS = ("id", "u", "a", "b")
SELECT = "SELECT id, u, a, b FROM {} ORDER BY id"
SHRINK_SECS = 60
PG_BIN = os.environ.get("PONDRA_PG_BIN", "/usr/lib/postgresql/16/bin")
PROGRAM = os.path.join(HERE, "..", "target", "release", "pondra")


# ---------------------------------------------------------------- statements

def lit(v):
    return "NULL" if v is None else str(v)


def fk_clause(k):
    """The FOREIGN KEY text of key k, as CREATE TABLE and ALTER TABLE both write it."""
    text = f"FOREIGN KEY ({', '.join(k['cols'])}) REFERENCES {k['parent']} ({', '.join(k['pcols'])})"
    if k["match"]:
        text += " MATCH FULL"
    text += "".join(f" ON {ev} {k[field]}" for ev, field in (("DELETE", "on_delete"), ("UPDATE", "on_update")) if k[field])
    return text + (f" {k['defer']}" if k["defer"] else "")


def r_create(a):
    s = a["spec"]
    cols = ["id INT PRIMARY KEY", "u INT" + (" UNIQUE" if s["u_unique"] else "")]
    for c in ("a", "b"):
        d = s["defaults"][c]
        cols.append(f"{c} INT" + (f" DEFAULT {d}" if d is not None else "") + (" NOT NULL" if s["not_null"][c] else ""))
    if s["pair_unique"]:
        cols.append("UNIQUE (a, b)")
    cols += [f"CONSTRAINT {k['name']} {fk_clause(k)}" for k in a["keys"]]
    return f"CREATE TABLE {a['table']} ({', '.join(cols)})"


def r_alter(a):
    k = a["key"]
    return f"ALTER TABLE {k['child']} ADD CONSTRAINT {k['name']} {fk_clause(k)}" + (" NOT VALID" if k.get("not_valid") else "")


def r_insert(a):
    vals = ", ".join("(" + ", ".join(lit(v) for v in row) + ")" for row in a["rows"])
    on = {None: "", "ab": " ON CONFLICT (id) DO UPDATE SET a = excluded.a, b = excluded.b",
          "u": " ON CONFLICT (id) DO UPDATE SET u = excluded.u"}[a["upsert"]]
    return f"INSERT INTO {a['table']} (id, u, a, b) VALUES {vals}{on}"


def r_delete(a):
    w = a["where"]
    return f"DELETE FROM {a['table']}" + (f" WHERE {w[0]} {w[1]} {w[2]}" if w else "")


def r_update(a):
    sets = ", ".join(f"{c} = {lit(v)}" for c, v in a["sets"])
    w = a["where"]
    return f"UPDATE {a['table']} SET {sets} WHERE {w[0]} {w[1]} {w[2]}"


def r_truncate(a):
    return f"TRUNCATE {', '.join(a['tables'])}" + (" CASCADE" if a["cascade"] else "")


def r_set(a):
    names = "ALL" if a["names"] is None else ", ".join(a["names"])
    return f"SET CONSTRAINTS {names} {a['mode']}"


def r_switch(a):
    if a["table"] is None:
        return f"SET LOCAL session_replication_role = {'replica' if a['off'] else 'origin'}"
    return f"ALTER TABLE {a['table']} {'DISABLE' if a['off'] else 'ENABLE'} TRIGGER ALL"


def r_add_rule(a):
    t, kind, what = a["table"], a["kind"], a["what"]
    return {"not_null": f"ALTER TABLE {t} ALTER COLUMN {what} SET NOT NULL",
            "check": f"ALTER TABLE {t} ADD CONSTRAINT {a['name']} CHECK ({what})",
            "unique": f"ALTER TABLE {t} ADD CONSTRAINT {a['name']} UNIQUE ({what})",
            "index": f"CREATE UNIQUE INDEX {a['name']} ON {t} ({what})"}[kind]


def r_drop_rule(a):
    if a["kind"] == "not_null":
        return f"ALTER TABLE {a['table']} ALTER COLUMN {a['name']} DROP NOT NULL"
    return f"DROP INDEX {a['name']}" if a["kind"] == "index" else f"ALTER TABLE {a['table']} DROP CONSTRAINT {a['name']}"


RENDER = {
    "create": r_create, "alter": r_alter, "insert": r_insert, "delete": r_delete, "update": r_update,
    "truncate": r_truncate, "set": r_set, "switch": r_switch,
    "begin": lambda a: "BEGIN", "commit": lambda a: "COMMIT", "rollback": lambda a: "ROLLBACK",
    "savepoint": lambda a: "SAVEPOINT s", "rollback_to": lambda a: "ROLLBACK TO s", "release": lambda a: "RELEASE s",
    "drop_constraint": lambda a: f"ALTER TABLE {a['child']} DROP CONSTRAINT {a['name']}",
    "validate": lambda a: f"ALTER TABLE {a['child']} VALIDATE CONSTRAINT {a['name']}",
    "alter_constraint": lambda a: f"ALTER TABLE {a['child']} ALTER CONSTRAINT {a['name']} "
                                  + ("DEFERRABLE" if a["deferrable"] else "NOT DEFERRABLE"),
    "drop_table": lambda a: f"DROP TABLE {a['table']} CASCADE", "add_rule": r_add_rule, "drop_rule": r_drop_rule,
}


class Item:
    """One statement: its op and parts. A shrunk script is a list of these, so each part can be left out."""

    def __init__(self, op, **a):
        self.op, self.a = op, a

    def with_(self, **parts):
        return Item(self.op, **{**self.a, **parts})

    def sql(self):
        return RENDER[self.op](self.a)

    def tables(self):
        a = self.a
        if self.op == "create":
            return {a["table"]} | {k["parent"] for k in a["keys"]}
        if self.op == "alter":
            return {a["key"]["child"], a["key"]["parent"]}
        if self.op == "truncate":
            return set(a["tables"])
        if a.get("table"):
            return {a["table"]}
        if "child" in a:
            return {a["child"]}
        return set()


def orphan_sql(k):
    """The orphans under key k on the left: a plain anti-join. A MATCH FULL key also counts a row with some key columns
    NULL and some not."""
    cc, pc = k["cols"], k["pcols"]
    on = " AND ".join(f"p.{p} = c.{c}" for c, p in zip(cc, pc))
    whole = " AND ".join(f"c.{c} IS NOT NULL" for c in cc)
    nulls = [f"c.{c} IS NULL" for c in cc]
    some = f"({' OR '.join(nulls)}) AND NOT ({' AND '.join(nulls)})"
    if k["match"] and len(cc) > 1:
        cond = f"({some}) OR (({whole}) AND p.{pc[0]} IS NULL)"
    else:
        cond = f"({whole}) AND p.{pc[0]} IS NULL"
    return f"SELECT count(*) FROM {k['child']} c LEFT JOIN {k['parent']} p ON {on} WHERE {cond}"


# ---------------------------------------------------------------- the model: what both servers agreed to hold

class Model:
    """What the tool knows the servers hold, as far as both agreed: the tables' specs (each with the rules added to it since,
    a kind by its name, a NOT NULL's its column), the keys by (child, name), the tables whose keys are off (None: all of them) and
    whether a transaction is open with its savepoints. Changes made in a transaction or after a savepoint are undone
    here as the servers undo them."""

    def __init__(self):
        self.tables, self.keys, self.off = {}, {}, set()
        self.in_tx, self.start, self.savepoints = False, None, []

    def snap(self):
        return copy.deepcopy((self.tables, self.keys, self.off))

    def restore(self, snap):
        self.tables, self.keys, self.off = copy.deepcopy(snap)

    def apply(self, it, ok):
        """The effect of `it` once both servers agreed: ok (both succeeded) or refused (both refused)."""
        op, a = it.op, it.a
        if op == "begin" and ok:
            self.in_tx, self.start, self.savepoints = True, self.snap(), []
        elif op in ("commit", "rollback"):
            if self.start is not None and (op == "rollback" or not ok):
                self.restore(self.start)
            self.in_tx, self.start, self.savepoints, self.off = False, None, [], set()
        elif op == "savepoint" and ok:
            self.savepoints.append(self.snap())
        elif op == "rollback_to" and ok:
            self.restore(self.savepoints[-1])
        elif op == "release" and ok:
            self.savepoints.pop()
        elif op == "create" and ok:
            self.tables[a["table"]] = a["spec"]
            for k in a["keys"]:
                self.keys[(k["child"], k["name"])] = dict(k, valid=True)
        elif op == "alter" and ok:
            k = a["key"]
            self.keys[(k["child"], k["name"])] = dict(k, valid=not k.get("not_valid"))
        elif op == "validate" and ok and (a["child"], a["name"]) in self.keys:
            self.keys[(a["child"], a["name"])]["valid"] = True
        elif op == "drop_constraint" and ok:
            self.keys.pop((a["child"], a["name"]), None)
        elif op == "switch" and ok:
            (self.off.add if a["off"] else self.off.discard)(a["table"])
        elif op == "add_rule" and ok:
            self.tables[a["table"]].setdefault("rules", {})[a["name"]] = a["kind"]
        elif op == "drop_rule" and ok:
            spec = self.tables[a["table"]]
            if spec.get("rules", {}).pop(a["name"], None) is None:
                spec["u_unique"] = False  # (the UNIQUE its CREATE TABLE wrote)
        elif op == "drop_table" and ok:
            self.tables.pop(a["table"], None)
            self.off.discard(a["table"])
            self.keys = {n: k for n, k in self.keys.items() if a["table"] not in (k["child"], k["parent"])}


# ---------------------------------------------------------------- one statement on both servers

def execute(conn, sql):
    """One statement's answer: ok with its command tag's count and any rows, or refused with its SQLSTATE. (psycopg
    raises some SQLSTATEs, class 55 among them, as OperationalError too: only a closed connection is the run's failure.)"""
    try:
        cur = conn.execute(sql)
        rows = cur.fetchall() if cur.description else None
        return {"ok": True, "count": cur.rowcount, "rows": rows, "tag": cur.statusmessage}
    except psycopg.Error as e:
        if conn.closed:
            raise
        text = str(e).strip()
        return {"ok": False, "state": e.sqlstate or "none", "msg": text.splitlines()[0][:200] if text else ""}


def judge(it, L, R):
    """The verdict on one statement's two answers: ok, refused (both, the same SQLSTATE), codes, late? and pending? (the
    left took what the right refused with 23503 or 55006), switched-off? and one-name? (the left refused what the right took: the
    caller decides these), ddl-after-writes, or the name of a difference."""
    states = {L.get("state"), R.get("state")} - {None}
    if states & NEVER:
        return "40001/memory"
    if L["ok"] and R["ok"]:
        return "ok" if L["count"] == R["count"] else "rowcount"
    if L.get("state") == "0A000" and ("has writes pending in this transaction" in L["msg"] or "this DDL runs at once, and before it" in L["msg"]):
        return "ddl-after-writes"  # (whatever the right says of the rows it looked at)
    if not L["ok"] and not R["ok"]:
        if L["state"] == R["state"]:
            return "refused"
        if {L["state"], R["state"]} <= CLASS23 | {"21000"} or R["state"] == "55006":
            return "codes"
        return "sqlstate"
    if L["ok"] and R.get("state") == "23503" and it.op in ("delete", "update"):
        return "late?"
    if R["ok"] and L.get("state") == "23503" and it.op in ("commit", "set"):
        return "switched-off?"
    if R["ok"] and L.get("state") == "42710" and it.op == "add_rule":
        return "one-name?"
    if L["ok"] and R.get("state") == "55006":
        return "pending?"
    return "outcome"


def diff(kind, sql, L, R):
    return {"kind": kind, "sql": sql, "left": L, "right": R}


def same_read(L, R):
    if L["ok"] and R["ok"]:
        return L["rows"] == R["rows"]
    return not L["ok"] and not R["ok"] and L["state"] == R["state"]


class Round:
    """One run of statements on both servers from no tables. `auto` writes the recovery after a refusal inside a
    transaction into the script, so a replay runs exactly the script it was given."""

    def __init__(self, conns, names, rnd, auto):
        self.conns, self.names, self.rnd, self.auto = conns, names, rnd, auto
        self.m, self.script = Model(), []
        self.counts, self.refused, self.rules = collections.Counter(), collections.Counter(), collections.Counter()
        self.tx_n, self.last_refused, self.at_once, self.switched, self.unproven = 0, False, False, False, False

    def do(self, it):
        """Runs `it` on both servers, judges the answers and applies the agreed effect. Returns None, "ends" (the round
        ends: `allowed`) or a difference."""
        self.script.append(it)
        self.counts[it.op] += 1
        sql, was_tx = it.sql(), self.m.in_tx
        NOTES.clear()
        L, R = [execute(c, sql) for c in self.conns]
        self.at_once = was_tx and (self.at_once or any("ran at once" in n for n in NOTES))
        self.switched = (was_tx and self.switched) or it.op == "switch"
        self.unproven = was_tx and (self.unproven or it.op == "alter" and bool(it.a["key"].get("not_valid")))
        verdict = judge(it, L, R)
        if verdict == "switched-off?":
            if (self.switched or self.unproven) and self.orphans(right=True):
                self.rules["switched-off" if self.switched else "written-before"] += 1
                return "ends"
            verdict = "outcome"
        if verdict == "one-name?":
            if {it.a["kind"], self.m.tables[it.a["table"]].get("rules", {}).get(it.a["name"])} == {"check", "index"}:
                self.rules["one-name"] += 1
                return "ends"
            verdict = "outcome"
        if verdict in ("late?", "pending?"):
            if self.allowed(it, verdict, was_tx):
                self.rules["pending" if verdict == "pending?" else "no-action-late"] += 1
                return "ends"
            verdict = "outcome"
        if verdict == "ddl-after-writes":
            self.rules[verdict] += 1
            return "ends"
        if verdict not in ("ok", "refused", "codes"):
            return diff(verdict, sql, L, R)
        if self.at_once and (it.op in ("rollback", "rollback_to") or it.op == "commit" and L.get("tag") != "COMMIT"):
            self.rules["at-once"] += 1
            return "ends"
        self.last_refused = verdict != "ok"
        if verdict == "codes":
            self.rules["codes"] += 1
        if verdict != "ok":
            self.refused[L["state"]] += 1
        if it.op == "begin":
            self.tx_n = 0
        self.m.apply(it, verdict == "ok")
        return None

    def step(self, it):
        """One statement and what follows it: a refusal inside a transaction is recovered (auto); the rows are compared
        when the statement ends a transaction or is autocommitted, and every third statement inside one."""
        was_tx = self.m.in_tx
        v = self.do(it)
        if v:
            return v
        if was_tx and it.op not in ("commit", "rollback"):
            self.tx_n += 1
        prev = False
        while self.auto and self.m.in_tx and self.last_refused:
            v = self.do(self.recovery(prev))
            if v:
                return v
            prev = self.last_refused
        if not self.m.in_tx:
            return self.check_all()
        if self.last_refused:
            return None  # (an error inside a transaction: nothing is read until it ends)
        return self.check_rows() if self.tx_n % 3 == 0 else None

    def recovery(self, prev_refused):
        if self.m.savepoints and not prev_refused and self.rnd.random() < 0.5:
            return Item("rollback_to")
        return Item("rollback")

    def allowed(self, it, verdict, was_tx):
        """May the left take what the right refused? Where the docstring says so, and it leaves no orphan once it is in."""
        if verdict == "late?" and not self.cascade_to(it.a["table"]):
            return False
        if verdict == "pending?":
            self.m.apply(it, True)  # (the left took it: a key it dropped has no orphans)
        end = execute(self.conns[0], "COMMIT") if was_tx else {"ok": True}
        return (end["ok"] or end["state"] == "23503") and self.orphans() is None

    def cascade_to(self, table):
        return any(k["parent"] == table and bool(LATE & {k["on_delete"], k["on_update"]}) for k in self.m.keys.values())

    def check_rows(self):
        for name in self.names:
            sql = SELECT.format(name)
            L, R = [execute(c, sql) for c in self.conns]
            if not same_read(L, R):
                return diff("rows", sql, L, R)
        return None

    def orphans(self, right=False):
        """The left side's orphans under its valid keys; None when there are none. `right`: the right side's, under any key, as
        a NOT VALID one is asked of new rows too."""
        for k in sorted(self.m.keys.values(), key=lambda k: (k["child"], k["name"])):
            if k["valid"] or right:
                sql = orphan_sql(k)
                ans = execute(self.conns[1 if right else 0], sql)
                if not ans["ok"] or ans["rows"][0][0]:
                    return diff("orphan", sql, ans, {"ok": None})
        return None

    def check_all(self):
        return self.check_rows() or self.orphans()


# ---------------------------------------------------------------- generating a round

def new_spec(rnd):
    return {"u_unique": rnd.random() < 2 / 3,
            "defaults": {c: (rnd.randint(0, 9) if rnd.random() < 1 / 3 else None) for c in "ab"},
            "not_null": {c: rnd.random() < 1 / 8 for c in "ab"},
            "pair_unique": False}


def new_key(rnd, names, specs, name, two=False, child=None):
    """A random foreign key (or, with `two`, one on a parent's UNIQUE (a, b)); None when there is no such parent."""
    child = child or rnd.choice(names)
    if two:
        parents = [t for t in names if specs[t]["pair_unique"]]
        if not parents:
            return None
        parent, cols, pcols = rnd.choice(parents), ["a", "b"], ["a", "b"]
    else:
        parent = rnd.choice(names)
        cols = ["u"] if rnd.random() < 0.2 else [rnd.choice(["a", "b"])]
        pcols = ["u"] if specs[parent]["u_unique"] and rnd.random() < 0.5 else ["id"]
    return {"name": name, "child": child, "parent": parent, "cols": cols, "pcols": pcols,
            "match": bool(two and rnd.random() < 0.5), "on_delete": rnd.choice(ACTIONS),
            "on_update": rnd.choice(ACTIONS), "defer": rnd.choice(DEFERS), "inline": False}


def plan(rnd):
    """The round's tables (their names and specs) and its keys, in the order they are made."""
    names = [f"t{i}" for i in range(rnd.randint(2, NAMES))]
    specs = {t: new_spec(rnd) for t in names}
    two = rnd.random() < 0.2
    if two:
        specs[rnd.choice(names)]["pair_unique"] = True
    keys = [new_key(rnd, names, specs, f"k{i}", two=two and i == 0) for i in range(rnd.randint(1, 6))]
    keys = [k for k in keys if k]
    for k in keys:  # (written in CREATE TABLE when the parent is made before the child, half the time)
        k["inline"] = names.index(k["parent"]) < names.index(k["child"]) and rnd.random() < 0.5
    return names, specs, keys


def val(rnd):
    return None if rnd.random() < 1 / 6 else rnd.randint(0, 9)


def row(rnd):
    return [val(rnd) for _ in COLS]


def pick_key(rnd, m):
    return rnd.choice(sorted(m.keys)) if m.keys else None


def mk_insert(rnd, m, names):
    n = rnd.randint(1, 3)
    return [Item("insert", table=rnd.choice(names), rows=[row(rnd) for _ in range(n)], upsert=None)]


def mk_upsert(rnd, m, names):
    t, mode = rnd.choice(names), rnd.choice(["ab", "u"])
    spec = m.tables.get(t)
    single = mode == "u" or bool(spec and (spec["pair_unique"] or {"unique", "index"} & set(spec.get("rules", {}).values())))
    n = 1 if single else rnd.randint(1, 3)
    return [Item("insert", table=t, rows=[row(rnd) for _ in range(n)], upsert=mode)]


def mk_delete(rnd, m, names):
    where = None
    if rnd.random() >= 0.1:  # (one in ten deletes every row: rare)
        col = rnd.choice(["id", "a"])
        where = (col, rnd.choice(["=", "<"]) if col == "id" else "=", rnd.randint(0, 9))
    return [Item("delete", table=rnd.choice(names), where=where)]


def mk_update_rows(rnd, m, names):
    cols = rnd.choice([["a"], ["b"], ["a", "b"]])
    sets = [(c, val(rnd)) for c in cols]
    return [Item("update", table=rnd.choice(names), sets=sets, where=(rnd.choice(["id", "a"]), "=", rnd.randint(0, 9)))]


def mk_update_key(rnd, m, names):
    col = rnd.choice(["u", "id"])  # (one row only: see the docstring)
    return [Item("update", table=rnd.choice(names), sets=[(col, val(rnd))], where=("id", "=", rnd.randint(0, 9)))]


def mk_truncate(rnd, m, names):
    return [Item("truncate", tables=rnd.sample(names, rnd.choice([1, 2])), cascade=rnd.random() < 0.5)]


def mk_drop_create(rnd, m, names):
    t = rnd.choice(names)
    return [Item("drop_table", table=t), Item("create", table=t, spec=new_spec(rnd), keys=[])]


def mk_add_key(rnd, m, names):
    if not m.tables:
        return None
    two = rnd.random() < 0.2
    k = new_key(rnd, sorted(m.tables), m.tables, f"k{rnd.randint(10, 99)}", two=two)
    return [Item("alter", key=dict(k, not_valid=rnd.random() < 0.25))] if k else None


def mk_drop_key(rnd, m, names):
    k = pick_key(rnd, m)
    return [Item("drop_constraint", child=k[0], name=k[1])] if k else None


def mk_validate(rnd, m, names):
    bad = [k for k in sorted(m.keys) if not m.keys[k]["valid"]]
    if not bad:
        return None
    k = rnd.choice(bad)
    return [Item("validate", child=k[0], name=k[1])]


def mk_alter_constraint(rnd, m, names):
    k = pick_key(rnd, m)
    return [Item("alter_constraint", child=k[0], name=k[1], deferrable=rnd.random() < 0.5)] if k else None


def mk_add_rule(rnd, m, names):
    """A rule of one table: at most two at once, so that most writes still go in."""
    t = rnd.choice(names)
    if t not in m.tables or len(m.tables[t].get("rules", {})) >= 2:
        return None
    kind = rnd.choice(["not_null", "not_null", "check", "check", "unique", "index"])
    if kind == "not_null":
        c = rnd.choice(["u", "a", "b"])
        return [Item("add_rule", table=t, kind=kind, name=c, what=c)]
    what = rnd.choice(["a < 9", "a <> b", "b > 0", "coalesce(a, 0) + coalesce(b, 0) < 17"] if kind == "check" else ["a, b", "a, b", "u, a", "b"])
    return [Item("add_rule", table=t, kind=kind, name=f"{t}_r{rnd.randint(0, 9)}", what=what)]


def mk_drop_rule(rnd, m, names):
    has = [(t, n, k) for t in sorted(m.tables) for n, k in sorted(m.tables[t].get("rules", {}).items())]
    has += [(t, f"{t}_u_key", "unique") for t in sorted(m.tables) if m.tables[t]["u_unique"] and rnd.random() < 0.1]
    if not has:
        return None
    t, name, kind = rnd.choice(has)
    return [Item("drop_rule", table=t, name=name, kind=kind)]


def mk_savepoint(rnd, m, names):
    if not m.savepoints:
        return [Item("savepoint")]
    op = rnd.choice(["rollback_to", "release"] if len(m.savepoints) >= 3 else ["savepoint", "rollback_to", "release"])
    return [Item(op)]


def mk_set(rnd, m, names):
    pool = sorted({k[1] for k in m.keys} | {"k99"})
    chosen = None if rnd.random() < 0.5 else rnd.sample(pool, min(len(pool), rnd.randint(1, 2)))
    return [Item("set", names=chosen, mode=rnd.choice(["DEFERRED", "IMMEDIATE"]))]


def mk_switch(rnd, m, names):
    here = [None] + [t for t in names if t in m.tables]
    on = [t for t in here if t not in m.off]
    off = rnd.random() < 0.7 or not m.off
    return [Item("switch", table=rnd.choice(on if off else sorted(m.off, key=str)), off=off)] if on or not off else None


MAKERS = {"insert": mk_insert, "upsert": mk_upsert, "delete": mk_delete, "update_rows": mk_update_rows,
          "update_key": mk_update_key, "truncate": mk_truncate, "drop_create": mk_drop_create,
          "add_key": mk_add_key, "drop_key": mk_drop_key, "validate": mk_validate,
          "alter_constraint": mk_alter_constraint, "add_rule": mk_add_rule, "drop_rule": mk_drop_rule,
          "savepoint": mk_savepoint, "set": mk_set, "switch": mk_switch}
WEIGHTS = {"insert": 16, "upsert": 8, "delete": 8, "update_rows": 16, "update_key": 8, "truncate": 1,
           "drop_create": 1, "add_key": 1, "drop_key": 1, "validate": 1, "alter_constraint": 1, "add_rule": 1, "drop_rule": 1}
IN_TX = {"savepoint": 5, "set": 4, "switch": 4, "add_rule": 6, "drop_rule": 3}


def draw(rnd, m, names, in_tx):
    """The next statement (a table dropped and made again is two), drawn by weight; a kind with nothing to act on is
    drawn again."""
    kinds = dict(WEIGHTS, **(IN_TX if in_tx else {}))
    while True:
        kind = rnd.choices(list(kinds), list(kinds.values()))[0]
        items = MAKERS[kind](rnd, m, names)
        if items:
            return items


def build_schema(R, specs, keys):
    """The tables, the inline keys in CREATE TABLE, then the others by ALTER TABLE. A CREATE refused by both is made
    again without its keys, which are then added one at a time: a key refused by both is left out."""
    later = []
    for t in R.names:
        inline = [k for k in keys if k["child"] == t and k["inline"]]
        v = R.step(Item("create", table=t, spec=specs[t], keys=inline))
        if v:
            return v
        if inline and R.last_refused:
            later += inline
            v = R.step(Item("create", table=t, spec=specs[t], keys=[]))
            if v:
                return v
    for k in [k for k in keys if not k["inline"]] + later:
        v = R.step(Item("alter", key=k))
        if v:
            return v
    return None


def build_rows(R, rnd):
    """Up to 8 rows a table, one INSERT a table inside one transaction with SET CONSTRAINTS ALL DEFERRED."""
    for t in R.names:
        n = rnd.randint(0, 8)
        if not n:
            continue
        seq = [Item("begin"), Item("set", names=None, mode="DEFERRED"),
               Item("insert", table=t, rows=[row(rnd) for _ in range(n)], upsert=None), Item("commit")]
        for it in seq:
            if it.op != "begin" and not R.m.in_tx:
                continue  # (the INSERT was refused and recovered: no COMMIT of a transaction that is gone)
            v = R.step(it)
            if v:
                return v
    return None


def build_statements(R, rnd):
    """30 to 60 statements: autocommitted, or in transactions of 1 to 6, each ended by COMMIT (or ROLLBACK, one in five)."""
    budget, drawn = rnd.randint(30, 60), 0
    while drawn < budget:
        if rnd.random() < 0.5:
            for it in draw(rnd, R.m, R.names, False):
                drawn += 1
                v = R.step(it)
                if v:
                    return v
            continue
        v = R.step(Item("begin"))
        if v:
            return v
        for _ in range(rnd.randint(1, 6)):
            for it in draw(rnd, R.m, R.names, True):
                drawn += 1
                v = R.step(it)
                if v:
                    return v
                if not R.m.in_tx:
                    break
            if not R.m.in_tx:
                break
        end = Item("rollback" if rnd.random() < 0.2 else "commit")
        for it in [Item("switch", table=t, off=False) for t in sorted(R.m.off, key=str) if end.op == "commit"] + [end]:
            v = R.step(it) if R.m.in_tx else None
            if v:
                return v
    return None


def play(conns, seed, n):
    """One round, generated and run as it goes. Returns the round and its first difference, "ends", or None."""
    rnd = random.Random(f"{seed}/{n}")
    names, specs, keys = plan(rnd)
    R = Round(conns, names, rnd, auto=True)
    v = build_schema(R, specs, keys) or build_rows(R, rnd) or build_statements(R, rnd)
    return R, v


# ---------------------------------------------------------------- replaying and making small

def reset(conns):
    """Both servers without a transaction and without t0 ... t4: a round starts from none."""
    for c in conns:
        for sql in ("ROLLBACK", "DROP TABLE IF EXISTS " + ", ".join(f"t{i}" for i in range(NAMES)) + " CASCADE"):
            execute(c, sql)


def replay(conns, script, names):
    """The script run again on fresh tables: None, "ends", or its first difference."""
    reset(conns)
    R = Round(conns, names, None, auto=False)
    for it in script:
        if it.op == "commit" and R.m.off:
            return None  # (an ENABLE left out: Postgres keeps a table's switch after the COMMIT, the left doesn't)
        v = R.step(it)
        if v:
            return v
    return None


def total(script):
    return sum(len(it.sql()) for it in script)


def candidates(script):
    """Smaller scripts, the coarsest first: a table with all that names it, one statement, one key, one row of an INSERT."""
    for t in sorted({t for it in script for t in it.tables()}):
        yield [it for it in script if t not in it.tables()]
    for i in range(len(script)):
        yield script[:i] + script[i + 1:]
    for i, it in enumerate(script):
        if it.op == "create":
            for j in range(len(it.a["keys"])):
                yield script[:i] + [it.with_(keys=it.a["keys"][:j] + it.a["keys"][j + 1:])] + script[i + 1:]
        if it.op == "insert" and len(it.a["rows"]) > 1:
            for j in range(len(it.a["rows"])):
                yield script[:i] + [it.with_(rows=it.a["rows"][:j] + it.a["rows"][j + 1:])] + script[i + 1:]


def shrink(conns, names, script, found):
    """Leaves out whatever the same kind of difference survives without. Returns the script, its difference, the
    replays run, and whether the whole script reproduced at all."""
    first = replay(conns, script, names)
    if not (isinstance(first, dict) and first["kind"] == found["kind"]):
        return script, found, 1, False
    deadline, best, best_found, replays, again = time.time() + SHRINK_SECS, script, first, 1, True
    while again and time.time() < deadline:
        again = False
        for cand in candidates(best):
            if time.time() >= deadline:
                break
            if total(cand) >= total(best):
                continue
            replays += 1
            d = replay(conns, cand, names)
            if isinstance(d, dict) and d["kind"] == found["kind"]:
                best, best_found, again = cand, d, True
                break
    return best, best_found, replays, True


# ---------------------------------------------------------------- output

def answer(x):
    if not x or x.get("ok") is None:
        return "not asked"
    if x["ok"]:
        return f"ok, count {x['count']}" + (f", rows {x['rows']}" if x.get("rows") is not None else "")
    return f"refused {x['state']} ({x['msg']})"


def show(found, script, seed, n, replays, reproduced):
    head = f"-- fk_check: seed {seed}, round {n}: {found['kind']} after {len(script)} statements"
    head += f", made small in {replays} replays" if reproduced else ", did NOT reproduce on replay: the whole script"
    lines = [head] + [it.sql() + ";" for it in script]
    tail = f"-- left: {answer(found['left'])} | right: {answer(found['right'])}"
    if script and found["sql"] == script[-1].sql():
        lines[-1] += "  " + tail
    else:
        lines += [f"-- check: {found['sql']}", tail]
    return "\n".join(lines)


def fmt(counter):
    return ", ".join(f"{k} {v}" for k, v in sorted(counter.items(), key=lambda kv: (-kv[1], str(kv[0])))) or "none"


def run_rounds(A, conns, tot, t0):
    """Rounds until --rounds, --secs, or the first difference. Returns the difference's record, or None."""
    numbers = [A.only] if A.only else itertools.count(1)
    for n in numbers:
        if not A.only and ((A.rounds and tot["rounds"] >= A.rounds) or (A.secs and time.time() - t0 >= A.secs)):
            return None
        R, v = play(conns, A.seed, n)
        reset(conns)
        tot["rounds"] += 1
        tot["counts"].update(R.counts)
        tot["refused"].update(R.refused)
        tot["rules"].update(R.rules)
        if isinstance(v, dict):
            script, final, replays, reproduced = shrink(conns, R.names, R.script, v)
            reset(conns)
            return {"round": n, "kind": v["kind"], "statements": len(R.script), "made_small": len(script),
                    "replays": replays, "reproduced": reproduced, "sql": [it.sql() for it in script],
                    "text": show(final, script, A.seed, n, replays, reproduced), "left": final["left"], "right": final["right"],
                    "at": final["sql"]}
    return None


def parse(argv):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--secs", type=float, default=60, help="stop starting rounds after this long (0: no limit)")
    p.add_argument("--rounds", type=int, default=0, help="stop after this many rounds (0: no limit)")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--only", type=int, default=0, help="run this one round alone")
    p.add_argument("--program", default=PROGRAM, help="the Pondra binary a node is started from (never built here)")
    p.add_argument("--left", help="a psycopg DSN for the left side (default: a Pondra node this tool starts)")
    p.add_argument("--right", help="a psycopg DSN for the right side (default: a Postgres 16 this tool starts)")
    p.add_argument("--out", help="write the report and the difference as JSON to this file")
    return p.parse_args(argv)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextlib.contextmanager
def pondra_node(program):
    """A Pondra node on a new lake, started as the other checks start one (harness.Node), with its Postgres port open;
    stopped at the end."""
    if not os.path.exists(program):
        raise SystemExit(f"no program at {program}: build it first (not done by this tool); or pass --left")
    import harness  # (the nodes of every check start the same way: harness.Node)
    harness.A = argparse.Namespace(s3=False, keep=False, port=0)
    port, pg = free_port(), free_port()
    node = harness.Node(harness.new_lake(), port, bin=program, pg=f"127.0.0.1:{pg}").start()
    try:
        yield f"host=127.0.0.1 port={pg} user=u password=x dbname=lake"
    finally:
        node.stop()
        node.kill()


def as_owner(args):
    """Postgres refuses to run as root, so when we are root its tools run as the 'claude' user (as clients_check.py)."""
    if os.geteuid() != 0:
        return args
    import pwd
    u = pwd.getpwnam("claude")
    return ["setpriv", f"--reuid={u.pw_uid}", f"--regid={u.pw_gid}", "--clear-groups", *args]


def pg_tool(name, *args, check=True):
    return subprocess.run(as_owner([os.path.join(PG_BIN, name), *args]), check=check, capture_output=True)


@contextlib.contextmanager
def postgres16(port):
    """A Postgres 16 of its own on `port` (UTF8, trust auth), its data in a temporary folder: stopped and removed at the end."""
    work = tempfile.mkdtemp(prefix="fk-pg16-")
    if os.geteuid() == 0:
        shutil.chown(work, "claude")
    data = os.path.join(work, "data")
    pg_tool("initdb", "-D", data, "-E", "UTF8", "-A", "trust", "-U", "postgres")
    pg_tool("pg_ctl", "-D", data, "-o", f"-p {port} -k {work} -c listen_addresses=127.0.0.1",
            "-l", os.path.join(work, "log"), "-w", "start")
    try:
        yield f"host=127.0.0.1 port={port} user=postgres dbname=postgres"
    finally:
        pg_tool("pg_ctl", "-D", data, "-m", "immediate", "stop", check=False)
        shutil.rmtree(work, ignore_errors=True)


def main(argv=None):
    A = parse(argv)
    t0 = time.time()
    tot = {"rounds": 0, "counts": collections.Counter(), "refused": collections.Counter(),
           "rules": collections.Counter()}
    with contextlib.ExitStack() as stack:
        left = A.left or stack.enter_context(pondra_node(A.program))
        right = A.right or stack.enter_context(postgres16(free_port()))
        conns = [psycopg.connect(d, autocommit=True) for d in (left, right)]
        conns[0].add_notice_handler(lambda n: NOTES.append(n.message_primary or ""))
        try:
            bad = run_rounds(A, conns, tot, t0)
        finally:
            for c in conns:
                c.close()
    secs = time.time() - t0
    report = {"seed": A.seed, "rounds": tot["rounds"],
              "statements": sum(tot["counts"].values()), "secs": round(secs, 1), "ran": dict(tot["counts"]),
              "refused_on_both": dict(tot["refused"]), "allowed": dict(tot["rules"]),
              "differences": [bad] if bad else []}
    print(f"seed {A.seed}: {tot['rounds']} rounds, {report['statements']} statements, {secs:.1f} s")
    print(f"  ran: {fmt(tot['counts'])}")
    print(f"  refused on both, by SQLSTATE: {fmt(tot['refused'])}")
    print(f"  allowed: {fmt(tot['rules'])}")
    print(f"  differences: {1 if bad else 0}")
    if bad:
        print(bad["text"])
        print(f"-- re-run: fk_check.py --seed {A.seed} --only {bad['round']}")
    if A.out:
        with open(A.out, "w") as f:
            json.dump(report, f, indent=1, default=str)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
