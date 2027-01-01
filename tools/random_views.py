#!/usr/bin/env python3
"""Random writes under kept views (li1113/F3, DBSP's definition as an oracle): after any writes, a materialized view
equals its query run whole over the same rows. Each lake gets random views of every way Pondra keeps one (from each
write's rows, by key, whole: `pondra.flows.refresh`), then rounds of random writes: inserts (late rows among them),
updates that move rows between keys, deletes, and writes to the other side of a join. After each round every view must
come to its query's answer; a view kept after the commit gets `--wait` seconds to. Views of windows kept once (`EMIT FINAL`,
ADR-170) are compared at a lake's end, when a row of a far time closes every window.

  random_views.py [--rounds 200] [--secs 0] [--seed 1] [--out random-views.json]

No write runs while views are compared, so the query's answer then is its answer at the round's last commit. Exits 1
on a view that stays different from its query, a view whose run fails, a node that stopped, a known difference (`KNOWN`)
past its date, or a write refused: no table here has a rule that a write could break.
"""
import argparse, datetime, json, random, sys, time

import harness
from random_sql import bag, pondra

# Known differences from the oracle, each with its evidence and a date: a hit is counted under its id, never skipped
# silently, and once an entry is past `expires` the run fails (by then it is fixed and gone from here, or dated again).
KNOWN = {}  # (none: outer joins follow writes to either side since F2)

GROUPS, CODES = ["east", "west", "north", "south"], ["a", "b", "c", "d", "e"]
KEYS = {"o": "id", "m": "g", "w": "who"}  # (each table's PRIMARY KEY, in the lakes whose tables have one: views follow both kinds alike, ADR-210)
TABLES = ("CREATE TABLE o (id BIGINT, g VARCHAR, c VARCHAR, amount DECIMAL(10,2), ts TIMESTAMP, d JSONB)",
          "CREATE TABLE m (g VARCHAR, who VARCHAR, d JSONB)",
          "CREATE TABLE w (who VARCHAR, n INT)",
          "CREATE TABLE e (id BIGINT, g VARCHAR, c VARCHAR, amount DECIMAL(10,2), ts TIMESTAMP, d JSONB)")  # (only added to: windows kept once are over it)

# Each shape: (the way it is meant to be kept, its query; `{x}` a random amount, `{c}` a random code), and what goes
# before AS: a SCHEDULE, or a key (M10a) with the query the view then equals.
SHAPES = [
    ("incremental", "SELECT id, g, amount FROM o WHERE amount > {x}"),
    ("incremental", "SELECT o.id, o.c, o.amount, m.who FROM o JOIN m ON o.g = m.g WHERE o.c <> '{c}'"),  # (M18c: a write to m or a change of o works the o rows it touches out again)
    ("incremental", "SELECT o.id, o.amount, m.who FROM o LEFT JOIN m ON o.g = m.g WHERE o.amount > {x}"),  # (M18d: a LEFT JOIN to the source)
    ("incremental", "SELECT o.c, count(*) AS n, count(m.who) AS nw, sum(o.amount) AS s FROM o LEFT JOIN m ON o.g = m.g GROUP BY o.c"),  # (F2: outer joins' NULL-padded rows come and go)
    ("incremental", "SELECT m.who, count(*) AS n, sum(o.amount) AS s FROM o LEFT JOIN m ON o.g = m.g GROUP BY m.who"),
    ("full", "SELECT m.g, m.who, count(o.id) AS n, max(o.amount) AS hi FROM o RIGHT JOIN m ON o.g = m.g GROUP BY m.g, m.who"),  # (groups without an o row: run whole)
    ("full", "SELECT coalesce(o.g, m.g) AS g, count(o.id) AS n, count(m.who) AS nw, sum(o.amount) AS s FROM o FULL JOIN m ON o.g = m.g GROUP BY coalesce(o.g, m.g)"),
    ("full", "SELECT o.id, o.amount, m.who FROM o RIGHT JOIN m ON o.g = m.g"),  # (rows without an o row: run whole)
    ("full", "SELECT o.id, o.c, m.g AS mg, m.who FROM o FULL JOIN m ON o.g = m.g WHERE o.amount > {x} OR o.id IS NULL"),
    ("incremental", "SELECT DISTINCT g, c FROM o WHERE amount > {x}"),  # (M18c2: a GROUP BY of what it selects, with a count)
    ("incremental", "SELECT DISTINCT m.who, o.c FROM o JOIN m ON o.g = m.g"),
    ("incremental", "SELECT g, count(*) AS n, sum(amount) AS s FROM o WHERE c <> '{c}' GROUP BY g"),
    ("incremental", "SELECT g, c, count(*) AS n, count(amount) AS na, sum(amount) AS s FROM o GROUP BY g, c"),
    ("incremental", "SELECT g, max(amount) AS hi, min(amount) AS lo, sum(amount) AS s FROM o GROUP BY g"),  # (M18a: a change works its groups out again)
    ("incremental", "SELECT g, c, sum(amount) AS s, max(ts) AS last FROM o WHERE amount > {x} GROUP BY g, c"),
    ("by key", "SELECT g, max(amount) AS hi, min(amount) AS lo, count(DISTINCT c) AS cs FROM o GROUP BY g"),
    ("by key", "SELECT g, median(amount) AS med, count(*) AS n FROM o WHERE amount IS NOT NULL GROUP BY g"),
    ("by key", "SELECT g, c, amount, ts FROM (SELECT *, row_number() OVER (PARTITION BY g, c ORDER BY ts DESC, id DESC) AS rn FROM o) WHERE rn <= 1"),
    ("by key", "SELECT g, amount, who FROM (SELECT o.g, o.amount, m.who, row_number() OVER (PARTITION BY o.g ORDER BY o.amount DESC NULLS LAST, o.id, m.who) AS place "
               "FROM o JOIN m ON o.g = m.g) WHERE place <= 2"),
    ("by key", "SELECT id, g, ts, amount, sum(amount) OVER (PARTITION BY g ORDER BY ts RANGE BETWEEN INTERVAL '30 minutes' PRECEDING AND CURRENT ROW) AS s FROM o"),  # (G1e: its span alone read)
    ("by key", "SELECT id, g, c, ts, max(amount) OVER (PARTITION BY g, c ORDER BY ts DESC RANGE BETWEEN INTERVAL '10 minutes' PRECEDING AND INTERVAL '5 minutes' FOLLOWING) AS hi FROM o"),
    # (ADR-169: windows whose new rows go on from each key's last one while they come in order, and are worked out by key or whole after a late row or a change)
    ("by key", "SELECT id, g, ts, sum(amount) OVER w AS s, count(amount) OVER w AS n, max(amount) OVER w AS hi FROM o WINDOW w AS (PARTITION BY g ORDER BY ts, id)"),
    ("by key", "SELECT g, ts, id, sum(amount) OVER (PARTITION BY g ORDER BY ts) AS s FROM o WHERE amount > {x}"),
    ("by key", "SELECT id, g, c, ts, amount, row_number() OVER w AS r, lag(amount) OVER w AS was, lag(amount, 3) OVER w AS then FROM o WINDOW w AS (PARTITION BY g, c ORDER BY ts, id)"),
    ("by key", "SELECT id, c, ts, amount, avg(amount) OVER w AS a, min(amount) OVER w AS lo FROM o WINDOW w AS (PARTITION BY c ORDER BY ts, id ROWS 4 PRECEDING)"),
    ("full", "SELECT id, ts, amount, sum(amount) OVER (ORDER BY ts, id) AS s, row_number() OVER (ORDER BY ts, id) AS r FROM o"),
    ("full", "SELECT o.id, m.who, o.ts, count(*) OVER (PARTITION BY m.who ORDER BY o.ts, o.id) AS n FROM o JOIN m ON o.g = m.g"),
    # (ADR-164: first rows through a join, kept from the rows one table gained)
    ("by key", "SELECT g, id, amount, who FROM (SELECT o.g, o.id, o.amount, m.who, row_number() OVER (PARTITION BY o.g ORDER BY o.amount DESC NULLS LAST, o.id, m.who) AS place "
               "FROM o JOIN m ON o.g = m.g) WHERE place <= 3"),
    ("full", "SELECT who, id, amount FROM (SELECT m.who, o.id, o.amount, row_number() OVER (PARTITION BY m.who ORDER BY o.amount NULLS FIRST, o.id) AS place FROM o LEFT JOIN m ON o.g = m.g) WHERE place <= 2"),
    ("incremental", "SELECT o.c, count(*) AS n, sum(o.amount) AS s FROM o JOIN m ON o.g = m.g GROUP BY o.c"),
    # (fields worked out of a JSONB column, alone, through a join and through two: a view of them refused each write to its tables, 12-26)
    ("incremental", "SELECT id, d->>'u' AS u, (d->>'n')::INT * 2 AS n FROM o WHERE d->>'u' <> '{c}'"),
    ("incremental", "SELECT d->>'u' AS u, count(*) AS n, sum((d->>'n')::INT) AS s FROM o GROUP BY d->>'u'"),
    ("incremental", "SELECT o.id, (o.d->>'n')::INT + 1 AS n, m.who FROM o LEFT JOIN m ON o.g = m.g WHERE o.amount > {x}"),
    ("incremental", "SELECT coalesce(o.amount, 0) + 1 AS a, m.d->>'u' AS u, o.d->>'u' AS ou, w.n FROM o LEFT JOIN m ON o.g = m.g JOIN w ON m.who = w.who"),
    ("incremental", "SELECT o.id, coalesce(o.amount, 0) + 1 AS a, m.d->>'u' AS u, w.n FROM o LEFT JOIN m ON o.g = m.g LEFT JOIN w ON m.who = w.who"),
    # (J8 piece 2: a GROUP BY over joins that moves at ticks, kept by key: a tick works out the groups the writes since the last touched)
    ("by key", "SELECT o.g, count(DISTINCT o.c) AS cs, count(m.who) AS nw FROM o JOIN m ON o.g = m.g GROUP BY o.g", " SCHEDULE '1 second'"),
    ("by key", "SELECT m.who, o.c, median(o.amount) AS med, count(*) AS n FROM o JOIN m ON o.g = m.g WHERE o.amount > {x} GROUP BY m.who, o.c", " SCHEDULE '1 second'"),
    ("by key", "SELECT o.c, count(DISTINCT m.who) AS ws, max(o.amount) AS hi FROM o LEFT JOIN m ON o.g = m.g GROUP BY o.c", " SCHEDULE '1 second'"),
    # (M10a: each key's newest row, by sequence_by: kept from the change while rows are only added, by key after a change)
    ("by key", "SELECT g, c, id, amount FROM o WHERE amount > {x}", " (PRIMARY KEY (g, c)) WITH (sequence_by = id)",
     "SELECT g, c, id, amount FROM (SELECT g, c, id, amount, row_number() OVER (PARTITION BY g, c ORDER BY id DESC) AS r FROM o WHERE amount > {x}) WHERE r = 1"),
]

# Windows kept once over a join: (what they show, the query, and the query they equal where it is another): `EMIT FINAL` with a lateness nothing here passes, so that each group's answer when
# time moves past it is its query's.
ONCE = [
    ("w, who, n, s", "SELECT date_bin(INTERVAL '1 hour', e.ts) AS w, m.who, count(*) AS n, sum(e.amount) AS s FROM e JOIN m ON e.g = m.g GROUP BY 1, 2"),
    ("w, n, nw, hi", "SELECT date_bin(INTERVAL '2 hours', e.ts) AS w, count(*) AS n, count(m.who) AS nw, max(e.amount) AS hi FROM e LEFT JOIN m ON e.g = m.g GROUP BY 1"),
    ("w, g, n", "SELECT date_bin(INTERVAL '1 hour', e.ts) AS w, e.g, count(*) AS n FROM e WHERE e.g IN (SELECT g FROM m WHERE who <> '{c}') GROUP BY 1, 2"),
    ("w, who, n, lo", "SELECT window_start AS w, m.who, count(*) AS n, min(e.amount) AS lo FROM e JOIN m ON e.g = m.g WHERE e.amount > {x} GROUP BY HOP(e.ts, INTERVAL '1 hour', INTERVAL '3 hours'), m.who",
     "SELECT date_bin(INTERVAL '1 hour', e.ts) - k.n * INTERVAL '1 hour' AS w, m.who, count(*) AS n, min(e.amount) AS lo FROM e JOIN m ON e.g = m.g CROSS JOIN (VALUES (0), (1), (2)) k(n) WHERE e.amount > {x} GROUP BY 1, 2"),
]


class Gen:
    def __init__(self, rnd):
        self.rnd, self.id, self.minute = rnd, 0, 0
        self.keyed = {t for t in KEYS if rnd.random() < 0.4}
        self.calm = rnd.random() < 0.5  # (most writes only add rows, in time's order: what is kept from the rows that came is, for more than a round)

    def tables(self):
        """The CREATEs, each keyed table's with its PRIMARY KEY."""
        for t, create in zip("omwe", TABLES):
            yield create[:-1] + f", PRIMARY KEY ({KEYS[t]}))" if t in self.keyed else create

    def put(self, table, **row):
        """One row put into `m` or `w`: another of its key in a table without one, and its row replaced in a keyed one."""
        new = "" if table not in self.keyed else f" ON CONFLICT ({KEYS[table]}) DO UPDATE SET " + ", ".join(f"{c} = excluded.{c}" for c in row if c != KEYS[table])
        return f"INSERT INTO {table} VALUES ({', '.join(row.values())}){new}"

    def rows(self, n, late=0.0, to="o"):
        out = []
        for _ in range(n):
            self.id += 1
            self.minute += self.rnd.randint(0, 3)
            at = self.minute - self.rnd.randint(30, 600) if self.rnd.random() < late else self.minute  # (a late row: before the newest)
            amount = "NULL" if self.rnd.random() < 0.08 else f"{self.rnd.randint(0, 10000) / 100:.2f}"
            out.append(f"({self.id}, '{self.rnd.choice(GROUPS)}', '{self.rnd.choice(CODES)}', {amount}, TIMESTAMP '2026-01-01 00:00:00' + INTERVAL '{max(at, 0)} minutes', {self.doc()})")
        return f"INSERT INTO {to} VALUES " + ", ".join(out)

    def doc(self):
        """A document: its `n` or its `u` left out now and then, and none at all."""
        held = {k: v for k, v in (("n", self.rnd.randint(0, 9)), ("u", self.rnd.choice("pqrst"))) if self.rnd.random() < 0.9}
        return "NULL" if self.rnd.random() < 0.05 else f"'{json.dumps(held)}'"

    def view(self):
        way, shape, *more = self.rnd.choice(SHAPES)
        x, c = self.rnd.randint(10, 80), self.rnd.choice(CODES)
        sql = shape.format(x=x, c=c)
        # (what goes before AS, and the query the view equals: a key's own (M10a), else its query)
        return way, sql, (more[0] if more else ""), (more[1].format(x=x, c=c) if len(more) > 1 else sql)

    def once(self):
        """One of `ONCE`: what goes in CREATE, what reads it, and its query for the windows that are over."""
        shows, *of = self.rnd.choice(ONCE)
        x, c = self.rnd.randint(10, 80), self.rnd.choice("pqrst")
        of = [q.format(x=x, c=c) for q in of]
        return of[0], shows, f"SELECT {shows} FROM ({of[-1]}) WHERE w < TIMESTAMP '2090-01-01'"

    def write(self):
        r = self.rnd
        if self.calm and r.random() < 0.75:
            return self.rows(r.randint(1, 5), to=r.choice("ooe"))
        return r.choice([
            lambda: "CHECKPOINT",  # (the rows so far in files)
            lambda: self.rows(r.randint(1, 10), late=0.3, to="e"),
            lambda: self.rows(r.randint(1, 20), late=0.2),
            lambda: self.rows(r.randint(1, 5)),
            lambda: f"UPDATE o SET amount = amount + {r.randint(-500, 500) / 100:.2f} WHERE c = '{r.choice(CODES)}'",
            lambda: f"UPDATE o SET g = '{r.choice(GROUPS)}' WHERE id % 7 = {r.randint(0, 6)}",  # (rows move between keys)
            lambda: f"UPDATE o SET d = {self.doc()} WHERE id % 11 = {r.randint(0, 10)}",
            lambda: f"DELETE FROM o WHERE c = '{r.choice(CODES)}' AND amount < {r.randint(5, 60)}",
            lambda: self.put("m", g=f"'{r.choice(GROUPS)}'", who=f"'{r.choice('pqrst')}'", d=self.doc()),
            lambda: self.put("w", who=f"'{r.choice('pqrst')}'", n=str(r.randint(0, 9))),
            lambda: f"UPDATE w SET n = {r.randint(0, 9)} WHERE who = '{r.choice('pqrst')}'",
            lambda: f"DELETE FROM w WHERE n > {r.randint(3, 9)}",
            lambda: f"DELETE FROM m WHERE who = '{r.choice('pqrst')}'",
            lambda: f"UPDATE m SET who = '{r.choice('pqrst')}' WHERE g = '{r.choice(GROUPS)}'",
        ])()


def same(name, query, wait, shows="*"):
    """The view == its query, once its run has caught up; else the last two answers."""
    deadline = time.time() + wait
    while True:
        mine, whole = bag(pondra(A.port, f"SELECT {shows} FROM {name}")), bag(pondra(A.port, query))
        if mine == whole or time.time() > deadline:
            return mine == whole, mine, whole
        time.sleep(0.3)


def main():
    rnd = random.Random(f"views {A.seed}")
    harness.A = argparse.Namespace(s3=False, keep=False, port=A.port)
    stats = {"rounds": 0, "writes": 0, "refused_writes": 0, "views": 0, "checked": 0, "ways": {}}
    known = {k: 0 for k in KNOWN}
    found, t0 = [], time.time()
    over = lambda: stats["rounds"] >= A.rounds or (A.secs and time.time() - t0 >= A.secs)
    while not over():
        g, lake = Gen(rnd), harness.new_lake()
        node = harness.Node(lake, A.port).start()
        q = lambda s: harness.call(A.port, "POST", "/sql", s.encode())
        made = []
        try:
            for s in (*g.tables(), g.rows(200, late=0.1), g.rows(40, late=0.1, to="e"), "INSERT INTO m VALUES ('east', 'p', NULL), ('west', 'q', '{\"u\": \"p\"}'), ('north', 'r', '{\"n\": 1}')", "INSERT INTO w VALUES ('p', 1), ('q', 2)"):
                q(s)
            views = {}
            for i in range(rnd.randint(4, 8)):
                way, sql, opts, query = g.view()
                q(f"CREATE MATERIALIZED VIEW v{i}{opts} AS {sql}")
                views[f"v{i}"] = query
            once = [g.once() for _ in range(2)]
            for i, (sql, _, _) in enumerate(once):
                q(f"CREATE MATERIALIZED VIEW once{i} WITH (lateness = '3000 days') AS {sql} EMIT FINAL")
            kept = {r[0]: r[1] for r in pondra(A.port, "SELECT name, refresh FROM pondra.flows")}
            for w in kept.values():
                stats["ways"][w] = stats["ways"].get(w, 0) + 1
            stats["views"] += len(views)
            for _ in range(A.per_lake):
                if over():
                    break
                stats["rounds"] += 1
                for _ in range(rnd.randint(1, 3)):
                    s = g.write()
                    made.append(s)
                    try:
                        q(s)
                        stats["writes"] += 1
                    except Exception as e:
                        if not node.alive():
                            raise
                        stats["refused_writes"] += 1
                        found.append({"kind": "refused", "write": s, "pondra": str(e)[:300], "views": {n: kept.get(n) for n in views}})
                for name, sql in views.items():
                    ok, mine, whole = same(name, sql, A.wait)
                    stats["checked"] += 1
                    if not ok:
                        found.append({"kind": "wrong", "view": name, "way": kept.get(name), "sql": sql, "view_rows": str(mine[:5])[:400], "query_rows": str(whole[:5])[:400], "keyed": sorted(g.keyed), "writes": made[-30:]})
                failing = pondra(A.port, "SELECT name, error FROM pondra.flows WHERE error IS NOT NULL")
                found += [{"kind": "failing", "view": n, "way": kept.get(n), "error": str(e)[:300]} for n, e in failing]
                if any(f["kind"] in ("wrong", "failing") for f in found):
                    break  # (this lake's views have told what they had to: a new lake)
            q("INSERT INTO e VALUES (0, 'east', 'a', 1, TIMESTAMP '2099-01-01', NULL)")
            for i, (sql, shows, whole) in enumerate(once):
                ok, mine, want = same(f"once{i}", whole, A.wait, shows)
                stats["checked"] += 1
                if not ok:
                    found.append({"kind": "wrong", "view": f"once{i}", "way": "once", "sql": sql, "view_rows": str(mine[:5])[:400], "query_rows": str(want[:5])[:400], "writes": made})
        except Exception as e:
            found.append({"kind": "stopped" if not node.alive() else "error", "error": str(e)[:300], "writes": made[-30:],
                          "said": open(node.log, errors="replace").read()[-2000:] if not node.alive() else None})
        finally:
            node.kill()
            harness.clean_up()
        print(f"{stats['rounds']} rounds, {len(found)} found, {round(time.time() - t0)} s", flush=True)
    expired = [k for k, e in KNOWN.items() if datetime.date.fromisoformat(e["expires"]) < datetime.date.today()]
    out = {**stats, "known": known, "expired": expired, "seed": A.seed, "secs": round(time.time() - t0), "wrong": sum(f["kind"] == "wrong" for f in found), "found": found[:200]}
    print(json.dumps({k: v for k, v in out.items() if k != "found"}))
    for f in out["found"][:20]:
        print(json.dumps({k: v for k, v in f.items() if k != "writes"})[:600])
    if A.out:
        json.dump(out, open(A.out, "w"), indent=1)
    sys.exit(1 if found or expired else 0)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=200)
    ap.add_argument("--secs", type=float, default=0, help="stop once this long has passed (0: run every round)")
    ap.add_argument("--per-lake", type=int, default=25, help="rounds on one lake's views before a new lake")
    ap.add_argument("--wait", type=float, default=30, help="seconds a view kept after the commit gets to catch up")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--port", type=int, default=9450)
    ap.add_argument("--out")
    A = ap.parse_args()
    main()
