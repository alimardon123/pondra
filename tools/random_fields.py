#!/usr/bin/env python3
"""Random queries and views over JSON paths and STRUCT fields, held against DuckDB (jx.py and jv.py as one tool): select lists
over joins, subqueries, UNION ALLs, GROUP BYs, windows and WHERE, beside `->`, `->>` and `.field`. Queries: each answer must be
DuckDB's, as a bag of rows. Views: rounds of 12 materialized views of such queries, then 4 steps of 1-2 random writes to both
databases; after each step every view must come to its query's answer within `--wait` seconds. No REFRESH: the write path itself
has to bring a view up to date.

  random_fields.py [--secs 60] [--queries 100000] [--rounds 100000] [--only queries|views] [--seed 1] [--port 9470] [--wait 30] [--out f.json]

Half of --secs goes to the queries and half to the views (--only gives one part all); --secs 0 runs exactly --queries queries and
--rounds rounds. A query or view DuckDB refuses, or answers with more than 20,000 rows, is skipped. Pondra refusing where DuckDB
answers is counted under `refused`; one whose message says "is ambiguous" is also counted under `ambiguous` and allowed, any
other is a find (`refused`). A write Pondra refuses where DuckDB took it is a find (`refused_write`) that ends its round, and the
tables are made again. Exits 1 on any find, or a known difference (`KNOWN`) past its date.
"""
import argparse, datetime, decimal, io, json, random, sys, time, urllib.error, urllib.request

import duckdb
import pyarrow as pa

import harness

KNOWN = {}  # (none)
ROW_CAP, PER_LAKE = 20000, 10  # (a longer DuckDB answer is skipped; PER_LAKE rounds on one set of tables: the writes grow them)
KIND = {"INT": "i", "TEXT": "t", "JSON": "j"}  # (a column's type as an expression's kind; a STRUCT is s)
END = {"i": "3", "t": "'z'", "j": "NULL::JSON"}  # (what an expression of a kind ends as when nothing else fits)
S = "STRUCT(x INT, y TEXT)"
# The data, described once: table -> its columns (name, SQL type). JSON is JSONB in Pondra.
A_COLS = {"id": "INT", "k": "INT", "n": "INT", "j": "JSON", "s": S, "t": "TEXT"}
TABLES = {"a": A_COLS, "b": A_COLS, "c": A_COLS, "d": {"id": "INT", "k": "INT", "j": "JSON"}, "e": {"id": "INT", "k": "INT", "j": "JSON"},
          "f": {"id": "INT", "j": "JSON"}, "g": {"id": "INT", "j": "JSON"}, "h": {"id": "INT", "k": "INT", "s": S}, "m": {"k": "INT", "s": S}}
BIG, SMALL = "abc", "defghm"


def kind(ty):
    """A column's type as an expression's kind."""
    return "s" if ty.startswith("STRUCT") else KIND[ty]


POOL = {n: kind(ty) for n, ty in A_COLS.items()}  # (name -> kind, for the select lists)


class Gen:
    """Every random draw of a run, from one seeded generator: the rows, the queries and the writes."""

    def __init__(self, seed):
        self.r, self.n = random.Random(seed), 0  # (n counts the names and values made, so none repeats)

    def fresh(self, prefix):
        """A name no other in the run has: an alias, a view."""
        self.n += 1
        return f"{prefix}{self.n}"

    def create(self, table, engine):
        """The CREATE TABLE of a table; its JSON is JSONB in Pondra."""
        cols = ", ".join(f"{c} {ty}" for c, ty in TABLES[table].items())
        return f"CREATE TABLE {table} ({cols})".replace("JSON", "JSONB" if engine == "pondra" else "JSON")

    def literal(self, table, name, ty):
        """One value of a column as SQL: NULL now and then, else a small number, a text, a JSON document or a STRUCT."""
        r, self.n, k = self.r, self.n + 1, kind(ty)
        if name == "id":
            return str(r.randint(1, 8))
        if k != "t" and r.random() < 0.12:
            return "NULL"
        if k == "t":
            return f"'{table}t{self.n}'"
        if k == "i":
            return str(r.randint(1, 5))
        if k == "j":
            doc = {"k": f"{table}{self.n}", "n": r.randint(1, 5), **({"o": {"p": r.randint(1, 5)}} if r.random() < 0.7 else {})}
            return "'" + json.dumps(doc) + "'"
        return f"{{'x': {'NULL' if r.random() < 0.15 else r.randint(1, 5)}, 'y': '{table}y{self.n}'}}"

    def insert(self, table, n):
        """An INSERT of n random rows into a table."""
        rows = ["(" + ", ".join(self.literal(table, c, ty) for c, ty in TABLES[table].items()) + ")" for _ in range(n)]
        return f"INSERT INTO {table} VALUES " + ", ".join(rows)

    def write(self):
        """A random write: inserts, an update of one column, or a delete, keyed by `id` (or `k` where a table has none)."""
        r, t = self.r, self.r.choice(list(TABLES))
        key, x = ("id" if "id" in TABLES[t] else "k"), r.random()
        if x < 0.5:
            return self.insert(t, r.randint(1, 3))
        if x < 0.8:
            c = r.choice(list(TABLES[t]))
            return f"UPDATE {t} SET {c} = {self.literal(t, c, TABLES[t][c])} WHERE {key} = {r.randint(1, 6)}"
        return f"DELETE FROM {t} WHERE {key} = {r.randint(1, 6)}"

    def ref(self, cols, k):
        """A column of a kind in scope, mostly qualified by its alias."""
        q, n, _ = self.r.choice([c for c in cols if c[2] == k])
        return f"{q}.{n}" if self.r.random() < 0.9 or sum(c[1] == n for c in cols) > 1 else n

    def options(self, k, cols, d):
        """The ways to build an expression of a kind over the columns in scope; each draws its parts only when chosen."""
        has = lambda x: any(c[2] == x for c in cols)
        g = lambda x: self.expr(x, cols, d + 1)
        o = []
        if k == "i":
            o += [lambda: f"({g('i')} * 2)", lambda: f"({g('i')} + 1)", lambda: f"coalesce({g('i')}, 7)"] if has("i") else []
            o += [lambda: f"(({g('j')} ->> 'n')::INT)", lambda: f"(({g('j')} -> 'o' ->> 'p')::INT)"] if has("j") else []
            o += [lambda: f"({g('s')}).x"] if has("s") else []
        elif k == "t":
            o += [lambda: f"({g('j')} ->> 'k')"] * 2 if has("j") else []
            o += [lambda: f"({g('s')}).y"] if has("s") else []
            o += [lambda: f"upper({g('t')})", lambda: f"coalesce({g('t')}, 'none')"] if has("t") else []
        elif has(k):
            o += [lambda: f"coalesce({g(k)}, {g(k)})", lambda: f"(CASE WHEN {self.cond(cols, d + 1)} THEN {g(k)} END)"]
        return o

    def expr(self, k, cols, d=0):
        """An expression of a kind: a column mostly, else a function, a cast, a path or a CASE of them."""
        have = any(c[2] == k for c in cols)
        if have and (self.r.random() < 0.55 or d > 1):
            return self.ref(cols, k)
        opts = self.options(k, cols, d) if d < 3 else []
        if opts:
            return self.r.choice(opts)()
        return self.ref(cols, k) if have else END.get(k)

    def cond(self, cols, d=0):
        """A condition: a comparison of a number or a text, or a NULL test."""
        r, k = self.r, self.r.choice("iit")
        e = self.expr(k, cols, d + 1) or "1"
        if r.random() < 0.2:
            return f"{e} IS NOT NULL"
        if k == "i":
            return f"{e} {r.choice(['<', '>', '=', '<>'])} {r.randint(1, 5)}"
        return f"{e} {r.choice(['<>', '>'])} '{r.choice('abc')}{r.randint(1, 5)}'"

    def from_item(self, d):
        """A FROM item and its columns [(alias, name, kind)]: a table most times, a subquery, a UNION ALL or a join."""
        r, a = self.r.random(), self.fresh("t")
        if d <= 0 or r < 0.25:
            t = self.r.choice(SMALL if self.r.random() < 0.75 else BIG)
            return f"{t} {a}", [(a, c, kind(ty)) for c, ty in TABLES[t].items()]
        if r < 0.6:
            q, cols = self.select(d - 1)
            return f"({q}) {a}", [(a, n, y) for n, y in cols]
        if r < 0.68:
            q, cols = self.select(d - 1)
            q2, _ = self.select(d - 1, cols)
            return f"({q} UNION ALL {q2}) {a}", [(a, n, y) for n, y in cols]
        left, lc = self.from_item(d - 1)
        if self.r.random() < 0.5:
            right, rc = self.from_item(-1)
        else:
            q, cols = self.select(d - 1)  # (a parenthesised select: a join of joins would need the brackets)
            b = self.fresh("q")
            right, rc = f"({q}) {b}", [(b, n, y) for n, y in cols]
        how = self.r.choice(["JOIN", "LEFT JOIN", "LEFT JOIN", "FULL JOIN", "RIGHT JOIN"])
        li, ri = [c for c in lc if c[2] == "i"], [c for c in rc if c[2] == "i"]
        if not li or not ri:
            return f"{left} CROSS JOIN {right}", lc + rc
        x, y = self.r.choice(li), self.r.choice(ri)
        return f"{left} {how} {right} ON {x[0]}.{x[1]} = {y[0]}.{y[1]}", lc + rc

    def group(self, items, source, cols):
        """A GROUP BY of some texts and numbers, the rest aggregates of the others: (SQL, its), or None without a key."""
        r, out, by = self.r, [], []
        for n, ty, e in items:
            e0 = e.removesuffix(f" AS {n}")
            if ty in "it" and r.random() < 0.6:
                out.append(f"{e0} AS {n}")
                by.append(str(len(out)))
            elif ty == "i":
                out.append(f"{r.choice(['sum', 'max', 'count', 'min'])}({e0})::INT AS {n}")
            elif ty == "t":
                out.append(f"{r.choice(['min', 'max'])}({e0}) AS {n}")
            elif ty == "j":
                out.append(f"max(({e0}) ->> 'k') AS t_{n}")
            else:
                out.append(f"max(({e0}).x) AS i_{n}")
        if not by:
            return None
        its = [(o.split(" AS ")[-1], {"j": "t", "s": "i"}.get(ty, ty)) for o, (_, ty, _) in zip(out, items)]
        where = f" WHERE {self.cond(cols)}" if r.random() < 0.3 else ""
        return f"SELECT {', '.join(out)} FROM {source}{where} GROUP BY {', '.join(by)}", its

    def select(self, d, want=None):
        """A select of some columns of a FROM item, maybe DISTINCT, grouped or windowed, filtered: (SQL, [(name, kind)])."""
        r = self.r
        s, cols = self.from_item(d)
        seen = list({n: y for _, n, y in cols}.items())
        names = want or (r.sample(seen, max(1, len(seen) - r.choice([0, 0, 0, 1]))) if r.random() < 0.7 else r.sample(list(POOL.items()), r.randint(2, 5)))
        items = []
        for n, ty in names:
            e = self.expr(ty, cols, r.choice([0, 0, 1])) or "NULL::STRUCT(x INT, y TEXT)"
            items.append((n, ty, e if e.split(".")[-1] == n and "(" not in e and r.random() < 0.8 else f"{e} AS {n}"))
        star = want is None and len(cols) == len({c[1] for c in cols}) and r.random() < 0.1
        q, k = "SELECT " + ("*" if star else ", ".join(e for _, _, e in items)) + f" FROM {s}", r.random()
        if not star and k < 0.1 and all(t in "it" for _, t, _ in items):
            q = "SELECT DISTINCT" + q[len("SELECT"):]
        elif not star and want is None and k < 0.3:
            grouped = self.group(items, s, cols)
            if grouped:
                return grouped
        elif not star and want is None and k < 0.4 and any(c[2] == "i" for c in cols):
            fn = r.choice(["count(*)", f"sum({self.expr('i', cols, 1)})", f"max({self.expr('i', cols, 1)})"])
            q = q.replace(f" FROM {s}", f", {fn} OVER (PARTITION BY {self.expr(r.choice('it'), cols, 1)})::INT AS w FROM {s}")
            items.append(("w", "i", ""))
        if r.random() < 0.3:
            q += f" WHERE {self.cond(cols)}"
        if r.random() < 0.1 and any(c[2] == "i" for c in cols):
            joiner = " AND " if " WHERE " in q.rsplit(")", 1)[-1] else " WHERE "
            q += joiner + f"{self.expr('i', cols, 1)} {r.choice(['IN', 'IN', 'NOT IN'])} (SELECT id FROM {r.choice('defgh')} z WHERE z.id IS NOT NULL)"
        if star:
            return q, [(c[1], c[2]) for c in cols]
        return q, [(n, t) for n, t, _ in items]

    def top(self):
        """The query of one check: a select joined to itself under a WITH, or expressions over a FROM item, maybe grouped."""
        r = self.r
        if r.random() < 0.15:
            q, cols = self.select(2)
            a, b = self.fresh("x"), self.fresh("y")
            both = [(a, n, y) for n, y in cols] + [(b, n, y) for n, y in cols]
            ints = [n for n, y in cols if y == "i"]
            if ints:
                cells = ", ".join(f"{self.expr(r.choice('it'), both) or '1'} AS c{i}" for i in range(3))
                how, x, y = r.choice(["JOIN", "LEFT JOIN"]), r.choice(ints), r.choice(ints)
                return f"WITH c AS ({q}) SELECT {cells} FROM c {a} {how} c {b} ON {a}.{x} = {b}.{y}"
        s, cols = self.from_item(r.randint(1, 3))
        outs = [self.expr(r.choice("iitt"), cols, r.choice([0, 0, 1])) or "1" for _ in range(r.randint(2, 4))]
        cells = ", ".join(f"{e} AS c{i}" for i, e in enumerate(outs))
        if r.random() < 0.15:
            return f"SELECT {cells}, count(*) AS n FROM {s} GROUP BY {', '.join(str(i + 1) for i in range(len(outs)))}"
        return f"SELECT {cells} FROM {s}" + (f" WHERE {self.cond(cols)}" if r.random() < 0.4 else "")


def cell(v):
    """A value as a comparable pair: its kind, and its text (a number to six places; JSON and STRUCTs as sorted JSON)."""
    if v is None:
        return ("0", "")
    if isinstance(v, (dict, list)) or (isinstance(v, str) and v[:1] in "{["):
        try:
            return ("2", json.dumps(json.loads(v) if isinstance(v, str) else v, sort_keys=True))
        except ValueError:
            pass
    if isinstance(v, (int, float, decimal.Decimal)):
        return ("1", repr(round(float(v), 6)))
    return ("2", str(v))


def bag(rows):
    """The rows as a sorted bag: two answers are the same when their bags are."""
    return sorted(tuple(cell(v) for v in r) for r in rows)


def post(port, sql, fmt=""):
    """A statement to Pondra over HTTP; a refusal raises RuntimeError with its message. Arrow (`fmt`) keeps the NULLs a JSON answer drops."""
    req = urllib.request.Request(f"http://127.0.0.1:{port}/sql{fmt}", sql.encode(), method="POST")
    try:
        return urllib.request.urlopen(req, timeout=120).read()
    except urllib.error.HTTPError as e:
        raise RuntimeError(e.read().decode()[:400])


def rows_of(port, sql):
    """A select's rows as lists of values, in its order."""
    return [list(r.values()) for r in pa.ipc.open_stream(io.BytesIO(post(port, sql, "?format=arrow"))).read_all().to_pylist()]


def answer(D, sql):
    """DuckDB's rows for a statement, or None when it refuses it or answers with more than ROW_CAP rows."""
    try:
        rows = D.execute(sql).fetchall()
    except Exception:
        return None
    return rows if len(rows) <= ROW_CAP else None


def refused(st, found, part, sql, e):
    """Pondra refused a statement DuckDB answers: counted, and allowed when ambiguous, else a find."""
    st["refused"] += 1
    if "is ambiguous" in str(e):
        st["ambiguous"] += 1
    else:
        found.append({"kind": "refused", "part": part, "sql": sql, "pondra": str(e)[:300]})


def make_tables(port, D, gen):
    """The tables in both databases, the same rows: 12 of each big table, 6 of each small one."""
    for t in TABLES:
        D.execute(gen.create(t, "duckdb"))
        post(port, gen.create(t, "pondra"))
    for t in TABLES:
        sql = gen.insert(t, 12 if t in BIG else 6)
        D.execute(sql)
        post(port, sql)


def compare_query(port, D, sql, st, found):
    """One query: once Pondra answers it, its bag must be DuckDB's answer's."""
    want = answer(D, sql)
    if want is None:
        st["skipped"] += 1
        return
    try:
        got = rows_of(port, sql)
    except RuntimeError as e:
        return refused(st, found, "queries", sql, e)
    st["checked"] += 1
    if bag(got) != bag(want):
        found.append({"kind": "wrong", "part": "queries", "sql": sql, "pondra_rows": got[:5], "duckdb_rows": [list(r) for r in want[:5]]})


def view_wait(port, name, want, wait):
    """A view's rows, polled quickly at first until they are DuckDB's answer or `wait` seconds pass: (came to it, rows)."""
    deadline, delay = time.time() + wait, 0.02
    while True:
        rows = rows_of(port, f"SELECT * FROM {name}")
        if bag(rows) == bag(want) or time.time() > deadline:
            return bag(rows) == bag(want), rows
        time.sleep(delay)
        delay = min(delay * 2, 0.5)


def drop(port, names):
    """Drops materialized views by name."""
    for name in names:
        try:
            post(port, f"DROP MATERIALIZED VIEW {name}")
        except RuntimeError:
            pass


def check_views(port, D, live, st, found, log, wait):
    """After a step, every view of the round must come to its query's answer; a view DuckDB can't answer is dropped, not checked."""
    for name, sql in list(live.items()):
        want = answer(D, sql)
        ok = False  # (a view DuckDB can't answer is dropped, like one that is wrong)
        if want is None:
            st["skipped"] += 1
        else:
            ok, rows = view_wait(port, name, want, wait)
            st["view_checks"] += 1
            if not ok:
                found.append({"kind": "wrong", "part": "views", "view": name, "sql": sql, "view_rows": rows[:5],
                              "duckdb_rows": [list(r) for r in want[:5]], "writes": log[-6:]})
        if not ok:
            drop(port, [name])
            del live[name]
    for name, error in rows_of(port, "SELECT name, error FROM pondra.flows WHERE error IS NOT NULL"):
        found.append({"kind": "failing", "part": "views", "view": name, "error": str(error)[:300]})


def view_round(port, D, gen, st, found, wait):
    """One round: 12 views, then 4 steps of 1-2 writes, a check after each. False when a write Pondra refuses ended it."""
    live, tries = {}, 0
    while len(live) < 12 and tries < 200:
        tries += 1
        sql = gen.top()
        if answer(D, sql) is None:
            st["skipped"] += 1
            continue
        name = gen.fresh("mv")
        try:
            post(port, f"CREATE MATERIALIZED VIEW {name} AS {sql}")
        except RuntimeError as e:
            refused(st, found, "views", sql, e)
            continue
        live[name] = sql
    kept = {r[0]: r[1] for r in rows_of(port, "SELECT name, refresh FROM pondra.flows")}
    for name in live:
        st["ways"][str(kept.get(name))] = st["ways"].get(str(kept.get(name)), 0) + 1
    st["views"] += len(live)
    log, st["rounds"] = [], st["rounds"] + 1  # (a round counts even when a refused write ends it)
    for _ in range(4):
        for _ in range(gen.r.randint(1, 2)):
            w = gen.write()
            try:
                D.execute(w)
            except Exception:
                continue
            try:
                post(port, w)
            except RuntimeError as e:
                st["refused_writes"] += 1
                found.append({"kind": "refused_write", "part": "views", "write": w, "pondra": str(e)[:300], "views": dict(live)})
                drop(port, list(live))
                return False
            st["writes"] += 1
            log.append(w)
        check_views(port, D, live, st, found, log, wait)
    drop(port, list(live))
    return True


def over(n, cap, end):
    """Whether a part is done: its count reached, or its time up (no time: never)."""
    return n >= cap or (end is not None and time.time() >= end)


def run_on_lake(port, gen, found, part, body):
    """Calls body(D) on a fresh lake, its tables made in Pondra and in DuckDB; the node and the lake are cleaned up after."""
    node = harness.Node(harness.new_lake(), port).start()
    D = duckdb.connect()
    try:
        make_tables(port, D, gen)
        body(D)
    except Exception as e:
        found.append({"kind": "stopped" if not node.alive() else "error", "part": part, "error": str(e)[:300]})
    finally:
        node.kill()
        harness.clean_up()
        D.close()


def queries_on(D, port, gen, st, found, cap, end):
    """Random queries on one lake's tables, until `cap` queries or the time `end`."""
    while not over(st["queries"], cap, end):
        st["queries"] += 1
        compare_query(port, D, gen.top(), st, found)


def views_on(D, port, gen, st, found, cap, end, wait):
    """Rounds on one lake's tables, PER_LAKE at most; a refused write ends the lake."""
    for _ in range(PER_LAKE):
        if over(st["rounds"], cap, end) or not view_round(port, D, gen, st, found, wait):
            break


def run(port, seed, queries, rounds, secs, wait, only=None):
    """The queries and the views, as main() runs them and the harness section does: returns the summary, with `found`."""
    harness.A = argparse.Namespace(s3=False, keep=False, port=port)
    gen, t0 = Gen(seed), time.time()
    st = {"queries": 0, "ambiguous": 0, "skipped": 0, "refused": 0, "checked": 0, "views": 0, "rounds": 0, "writes": 0,
          "refused_writes": 0, "view_checks": 0, "ways": {}}
    found, share = [], (secs / 2 if only is None else secs)  # (secs 0: the counts alone)
    if only in (None, "queries"):
        end = time.time() + share if secs else None
        run_on_lake(port, gen, found, "queries", lambda D: queries_on(D, port, gen, st, found, queries, end))
    if only in (None, "views"):
        end = time.time() + share if secs else None
        while not over(st["rounds"], rounds, end):
            before = len(found)
            run_on_lake(port, gen, found, "views", lambda D: views_on(D, port, gen, st, found, rounds, end, wait))
            if any(f["kind"] in ("stopped", "error") for f in found[before:]):
                break  # (a node that stopped, or a crash: no more lakes)
    expired = [k for k, e in KNOWN.items() if datetime.date.fromisoformat(e["expires"]) < datetime.date.today()]
    return {**st, "known": {k: 0 for k in KNOWN}, "expired": expired, "seed": seed, "secs": round(time.time() - t0),
            "wrong": sum(f["kind"] == "wrong" for f in found), "found": found[:200]}


def main():
    out = run(A.port, A.seed, A.queries, A.rounds, A.secs, A.wait, A.only)
    print(json.dumps({k: v for k, v in out.items() if k != "found"}, default=str))
    for f in out["found"][:20]:
        print(json.dumps({k: v for k, v in f.items() if k != "write"}, default=str)[:600])
    if A.out:
        json.dump(out, open(A.out, "w"), indent=1, default=str)
    sys.exit(1 if out["found"] or out["expired"] else 0)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--secs", type=float, default=60, help="time to run, half for the queries and half for the views (0: the counts alone)")
    ap.add_argument("--queries", type=int, default=100000)
    ap.add_argument("--rounds", type=int, default=100000)
    ap.add_argument("--only", choices=["queries", "views"])
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--port", type=int, default=9470)
    ap.add_argument("--wait", type=float, default=30, help="seconds a view gets to come to its query's answer after a step")
    ap.add_argument("--out")
    A = ap.parse_args()
    main()
