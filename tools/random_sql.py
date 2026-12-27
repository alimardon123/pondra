#!/usr/bin/env python3
"""Random queries, three ways (roadmap D2, round 31; SQLancer's oracles): each query's answer from
one Pondra node, the same query spread over three nodes, and DuckDB's on the same rows, must
agree; and each query split by a random condition `p` into `WHERE p`, `WHERE NOT p` and
`WHERE p IS NULL` must give back its rows exactly (ternary logic partitioning), on Pondra alone.

  random_sql.py [--queries 100000] [--secs 600] [--seed 1] [--nodes 3] [--out logs/round31/random.json]
  random_sql.py --texts 3000 [--seed 1]   (the texts alone, for the print check in `parsed.rs`)

Exits 1 on a wrong answer (DuckDB's, the three nodes' or the partitions' differ), a node that stopped, or a
known difference (`KNOWN`) past its date, and 0 otherwise: a query only Pondra refuses is listed (`kind:
refused`), for that list or a fix, but doesn't fail the run; a refusal an entry of `KNOWN` matches is
counted under the entry's id instead. The nightly job (fuzz.yml) runs it with seed = the date.

The tables are made afresh each `--every` queries (a few hundred rows of integers, decimals,
doubles, text, booleans and dates, NULLs and repeats among them). The queries keep to SQL both
engines mean the same by: no functions whose names or edges differ. Two places where Postgres and DuckDB
differ are held to Pondra's (Postgres's) answer, and `render` writes DuckDB's text for them: `a / b` of two whole
numbers (INT, BIGINT) truncates toward zero (DuckDB's `/` gives 3.5, so its text says `//`; `%` is the same in both),
and ORDER BY without NULLS FIRST/LAST puts NULLs last for ASC and first for DESC (DuckDB's text writes out
NULLS LAST after an ASC key, NULLS FIRST after a DESC key). An `abs` of a bare NULL is written with the NULL's type:
Postgres takes `abs(NULL)` as a DOUBLE (its numeric kind's preferred type, as Pondra does) and DuckDB as a BIGINT, so a
whole division over one meant 0.40 to one and 0 to the other (12-20's closing run). Some queries order by all their output columns by
position with a LIMIT, so their first rows are one bag whatever the ties. One query in six is a set operation of two
(UNION, INTERSECT or EXCEPT, ALL or not), drawn apart from the rest so a seed's other queries stay as they were, and
it has no ORDER BY. Now and then a boolean or a date is one a bare text gives (`untyped`). One in ten reads a table of its
own (`Nested`: lists, structs, doubles with both zeros) by a join on those, a `min` beside a `max`, or a struct's field over a
UNION ALL; one in twelve of the rest joins tables of its own by their columns' names (`Named`: USING, NATURAL); one in twenty of those left reads a child and its parent held by a FOREIGN KEY (`Linked`); one in twelve of those left is steps over
steps with conditions that are never true (`Steps`). One in four, none of
`Nested`'s, is written to Pondra in random letters (`lettered`). A disagreement is kept with its query and both answers.
One in twelve of what the generators above leave has a clause of an installed extension's (`Claused`).
"""
import argparse, datetime, decimal, io, json, os, random, re, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import harness

# Known differences from DuckDB (the pgx review's B3): a query Pondra refuses where DuckDB answers, matched by Pondra's
# message (`match`, a regex). Each hit is counted in the report under its id, never skipped silently, and once an entry
# is past `expires` the run fails: by then it is fixed and gone from here, or looked at again with a new date.
KNOWN = [
    # {"id": "...", "match": r"a regex on Pondra's refusal", "evidence": "what it is, and the query", "expires": "YYYY-MM-DD"}
    # (none now: `zero-times-decimal`, DataFusion's `x * 0` of a DECIMAL, is optimize.rs's DecimalIdentities)
]

TYPES = {"i": "INT", "b": "BIGINT", "d": "DECIMAL(10,2)", "f": "DOUBLE", "s": "VARCHAR", "t": "BOOLEAN", "dt": "DATE"}
WORDS = ["a", "b", "ab", "ba", "", "abc", "Z", "zz"]
SESSIONS = "⁄SESSIONS⁄"  # (a table read as its sessions, `⁄SESSIONS⁄(table, column, minutes)`: an extension's clause to Pondra, `sessions`)
DIV, NULLS, ONLY, ROW = "⁄DIV⁄", "⁄NULLS⁄", "⁄ONLY⁄", "⁄ROW⁄"  # (markers the generator writes: a whole-number `/`, a sort key's NULLS placement, an `ONLY` before a table, its row's id)


def sessions(m, engine):
    """A table read as its sessions (`Claused`): Pondra's by the clause of the extension `sessions`, DuckDB's by the SQL it means."""
    table, by, gap = m.groups()
    if engine == "pondra":
        return f"{table} SESSIONIZE BY {by} GAP '{gap} minutes'"
    before = f"lag(ts) OVER (PARTITION BY {by} ORDER BY ts)"
    marked = f"SELECT *, CASE WHEN {before} IS NULL OR ts - {before} > INTERVAL '{gap} minutes' THEN 1 ELSE 0 END AS new_session FROM {table}"
    return f"(SELECT *, sum(new_session) OVER (PARTITION BY {by} ORDER BY ts) AS session_id FROM ({marked}) AS marked) AS {table}"


def render(sql, engine):
    """A query's text for an engine: Pondra's (`/` between whole numbers, its NULLS defaults, `_row_id`, an extension's clause) or DuckDB's (`//`, NULLS written out, no ONLY, `rowid`, the SQL the clause means)."""
    if SESSIONS in sql:
        sql = re.sub(rf"{SESSIONS}\((\w+), (\w+), (\d+)\)", lambda m: sessions(m, engine), sql)
    if engine == "duckdb":
        sql = sql.replace(f" {DIV} ", " // ").replace(f"{ONLY} ", "").replace(ROW, "rowid")
        return re.sub(rf"(ASC|DESC) {NULLS}", lambda m: f"{m[1]} NULLS {'LAST' if m[1] == 'ASC' else 'FIRST'}", sql)
    return sql.replace(f" {DIV} ", " / ").replace(f" {NULLS}", "").replace(ONLY, "ONLY").replace(ROW, "_row_id")


def lettered(sql, rnd):
    """The query with each word out of quotes in letters drawn anew (`SeLeCt`): the same query, as Postgres and DuckDB read one."""
    drawn = lambda w: w if w[0] in "'\"" else "".join(c.upper() if rnd.random() < 0.5 else c.lower() for c in w)
    return re.sub(r"'(?:[^']|'')*'|\"[^\"]*\"|\w+", lambda m: drawn(m[0]), sql)


class Gen:
    def __init__(self, rnd, extra, wide=None):
        self.r = rnd
        self.x = extra  # (its own draws, for the division and ORDER BY choices: the main stream's draws stay as they were)
        self.o = extra and random.Random(repr(extra.getstate()))  # (likewise, for ONLY; a generator with tables of its own has neither)
        self.w = wide  # (its own draws too, for grouping sets, RIGHT and FULL joins, and tables cut by a key)

    def literal(self, kind, r=None):
        r = r or self.r
        if r.random() < 0.15:
            return "NULL"
        return {"i": lambda: str(r.randint(-5, 5)), "b": lambda: str(r.choice([r.randint(-5, 5), r.randint(-10**12, 10**12)])),
                "d": lambda: f"{r.randint(-500, 500) / 100:.2f}", "f": lambda: repr(r.choice([0.5, -1.25, 2.0, 3.75, 0.0, -0.5])),
                "s": lambda: "'" + r.choice(WORDS) + "'", "t": lambda: r.choice(["TRUE", "FALSE"]),
                "dt": lambda: f"DATE '2026-0{r.randint(1, 9)}-{r.randint(10, 28)}'"}[kind]()

    def tables(self):
        """Two or three tables: their columns, and the SQL that makes them. One in three gets its last column by an ALTER with a
        DEFAULT, which the rows there take (ADR-090)."""
        out, sql = {}, []
        for n in range(self.r.randint(2, 3)):
            cols = [(f"c{i}", self.r.choice(list(TYPES))) for i in range(self.r.randint(3, 6))]
            name = f"t{n}"
            out[name] = cols
            rows = [[self.literal(k) for _, k in cols] for _ in range(self.r.randint(0, 60))]
            x = random.Random(repr(rows))  # (its own draws: a seed's queries stay as they were)
            before = x.randint(0, len(rows)) if x.random() < 1 / 3 else None  # (the rows there when the ALTER comes)
            first = cols if before is None else cols[:-1]
            sql.append(f"CREATE TABLE {name} ({', '.join(f'{c} {TYPES[k]}' for c, k in first)})")
            def insert(rows):
                for i in range(0, len(rows), 30):
                    sql.append(f"INSERT INTO {name} VALUES {', '.join('(' + ', '.join(row) + ')' for row in rows[i:i + 30])}")
            insert([row[:len(first)] for row in rows[:before]])
            if before is not None:
                c, k = cols[-1]
                sql.append(f"ALTER TABLE {name} ADD COLUMN {c} {TYPES[k]} DEFAULT {self.literal(k, x)}")
                insert(rows[before:])
        return out, sql

    def expr(self, cols, kind, depth=0):
        """An expression of `kind` over `cols` [(qualified name, kind)]."""
        r = self.r
        here = [c for c, k in cols if k == kind]
        if depth > 2 or r.random() < 0.4:
            return r.choice(here) if here and r.random() < 0.7 else self.literal(kind)
        if kind in ("i", "b", "d", "f"):
            a, b = self.expr(cols, kind, depth + 1), self.expr(cols, kind, depth + 1)
            typed = f"CAST(NULL AS {TYPES[kind]})" if a == "NULL" else a  # (abs(NULL) is a DOUBLE in Postgres, a BIGINT in DuckDB)
            pick = r.choice([f"({a} + {b})", f"({a} - {b})", f"({a} * {b})" if kind in ("d", "f") else f"({a} + {b})", f"abs({typed})", f"COALESCE({a}, {b})",
                             f"CASE WHEN {self.pred(cols, depth + 1)} THEN {a} ELSE {b} END", f"(- {a})"])
            if kind in ("i", "b") and self.x.random() < 0.15:  # (a whole division or a modulo, the divisor NULL when 0: refused by both at 0)
                pick = f"({a} {self.x.choice([DIV, '%'])} NULLIF({b}, 0))"
            return pick
        if kind == "s":
            a, b = self.expr(cols, "s", depth + 1), self.expr(cols, "s", depth + 1)
            return r.choice([f"({a} || {b})", f"upper({a})", f"lower({a})", f"COALESCE({a}, {b})", f"CASE WHEN {self.pred(cols, depth + 1)} THEN {a} ELSE {b} END"])
        pick = self.pred(cols, depth + 1) if kind == "t" else f"COALESCE({self.expr(cols, kind, depth + 1)}, {self.literal(kind)})"
        return self.untyped(kind) if self.x.random() < 0.08 else pick

    def untyped(self, kind):
        """A boolean or a date that a text of no type yet gives, which its place gives its own (`untyped.rs`): a VALUES' column, a
        CASE, a FROM's function. (Not a UNION's branch, which DuckDB keeps a text.)"""
        x, day = self.x, f"2026-0{self.x.randint(1, 9)}-{self.x.randint(10, 28)}"
        if kind == "t":
            return x.choice(["(SELECT max(v) FROM (VALUES (FALSE), ('t')) AS u(v))", f"(CASE WHEN DATE '{day}' > DATE '2026-05-15' THEN TRUE ELSE 'f' END)"])
        return x.choice([f"(SELECT max(v) FROM (VALUES (DATE '2026-05-15'), ('{day}')) AS u(v))",
                         f"(SELECT CAST(max(g) AS DATE) FROM generate_series('2026-01-01 00:00'::TIMESTAMP, '{day}', '1 day') AS u(g))"])

    def pred(self, cols, depth=0):
        r = self.r
        kind = r.choice([k for _, k in cols] or ["i"])
        a, b = self.expr(cols, kind, depth + 1), self.expr(cols, kind, depth + 1)
        if depth > 2:
            return f"({a} {r.choice(['=', '<>', '<', '>=', '<=', '>'])} {b})"
        return r.choice([f"({a} {r.choice(['=', '<>', '<', '>=', '<=', '>'])} {b})", f"({a} IS NULL)", f"({a} IS NOT NULL)",
                         f"({self.pred(cols, depth + 1)} AND {self.pred(cols, depth + 1)})", f"({self.pred(cols, depth + 1)} OR {self.pred(cols, depth + 1)})",
                         f"(NOT {self.pred(cols, depth + 1)})", f"({a} IN ({b}, {self.literal(kind)}))", f"({a} IS DISTINCT FROM {b})"])

    def sets(self, keys):
        """GROUP BY's `keys`, or for a query in three the sets over them that ROLLUP, CUBE or GROUPING SETS make."""
        both = ", ".join(keys)
        if self.w.random() > 1 / 3:
            return both
        return self.w.choice([f"ROLLUP ({both})", f"CUBE ({both})", f"GROUPING SETS (({both}), ())", "GROUPING SETS (" + ", ".join(f"({k})" for k in keys) + ")"])

    def by_key(self, tables, made):
        """The tables' SQL for Pondra, each table (one set in two) cut into partitions by its first column, whose values repeat:
        a query shared out then goes by ranges of that key (`ranges.rs`), which one small file never does. VALUES wait in the
        log, so they go by way of a table `raw`; INSERT … SELECT writes a file a partition at once."""
        cut = {t for t, cols in tables.items() if cols[0][1] in ("i", "b", "s", "dt")} if self.w.random() < 0.5 else set()
        for s in made:
            t = s.split()[2]
            if t not in cut:
                yield s
            elif s.startswith("CREATE"):
                yield f"{s} PARTITIONED BY (c0)"
            else:
                yield from (f"CREATE TABLE raw AS SELECT * FROM {t} LIMIT 0", s.replace(f"INTO {t}", "INTO raw", 1), f"INSERT INTO {t} SELECT * FROM raw", "DROP TABLE raw")

    def order(self, n):
        """ORDER BY every one of `n` output columns by position, each ASC or DESC, then LIMIT 1..5 (the first rows one bag)."""
        keys = [f"{i} {self.x.choice(['ASC', 'DESC'])} {NULLS}" for i in range(1, n + 1)]
        return f" ORDER BY {', '.join(keys)} LIMIT {self.x.randint(1, 5)}"

    def query(self, tables, ordered=True):
        """A query, and the FROM … WHERE it splits on (for the partitioning oracle). `ordered`: may end in ORDER BY … LIMIT."""
        r = self.r
        names = r.sample(list(tables), r.randint(1, min(2, len(tables))))
        cols = [(f"{n}.{c}", k) for n in names for c, k in tables[n]]
        only = lambda name: f"{ONLY} {name}" if self.o.random() < 0.1 else name  # (Postgres's: the table itself)
        src = only(names[0])
        if len(names) == 2:
            a, b = names
            ka = {k for _, k in tables[a]} & {k for _, k in tables[b]}
            if ka:
                k = r.choice(sorted(ka))
                ca, cb = r.choice([c for c, x in tables[a] if x == k]), r.choice([c for c, x in tables[b] if x == k])
                how = r.choice(["JOIN", "LEFT JOIN"])
                src = f"{src} {self.w.choice([how, how, 'RIGHT JOIN', 'FULL JOIN'])} {only(b)} ON {a}.{ca} = {b}.{cb}"
            else:
                src = f"{src} CROSS JOIN {only(b)}"
        if r.random() < 0.4:
            # grouped
            keys = r.sample(cols, r.randint(1, min(2, len(cols))))
            aggs = []
            for i in range(r.randint(1, 3)):
                c, k = r.choice(cols)
                fn = r.choice(["count", "min", "max"] + (["sum"] if k in ("i", "b", "d") else []))
                aggs.append(f"{fn}({c}) AS a{i}")
            if self.x.random() < 0.2:  # (one column's distinct values under several conditions: they share a set, `one_set.rs`)
                (c, _), (d, _), (e, _) = (self.x.choice(cols) for _ in range(3))
                kept = ["", *(f" FILTER (WHERE {f})" for f in (f"{d} IS NULL", f"{d} IS NOT NULL", f"{e} IS NOT NULL", f"{d} IS NULL OR {e} IS NULL"))]
                aggs += [f"count(DISTINCT {c}){f} AS u{i}" for i, f in enumerate(kept)][self.x.randint(0, 1):]
            aggs.append("count(*) AS n")
            sel = ", ".join([f"{c} AS k{i}" for i, (c, _) in enumerate(keys)] + aggs)
            group = " GROUP BY " + self.sets([c for c, _ in keys])
            having = f" HAVING count(*) > {r.randint(0, 2)}" if r.random() < 0.3 else ""
            tail = group + having
            if ordered and self.x.random() < 0.25:  # (a quarter of the ungrouped and grouped: ordered by all their columns)
                tail += self.order(len(keys) + len(aggs))
            return f"SELECT {sel} FROM {src}", tail, cols
        exprs = [f"{self.expr(cols, k)} AS e{i}" for i, k in enumerate(r.choice([[k for _, k in cols]] + [[r.choice(list(TYPES))] * r.randint(1, 3)]))][:4]
        distinct = "DISTINCT " if r.random() < 0.2 else ""
        tail = self.order(len(exprs)) if ordered and self.x.random() < 0.25 else ""  # (as above)
        return f"SELECT {distinct}{', '.join(exprs)} FROM {src}", tail, cols


class Sets(Gen):
    """One query in six a set operation of two (UNION, INTERSECT or EXCEPT, with ALL or not): ALL counts each row's
    copies, which DataFusion's own INTERSECT ALL and EXCEPT ALL didn't (`set_all.rs`)."""

    def op(self):
        r = self.r
        return r.choice(["UNION", "INTERSECT", "EXCEPT"]) + r.choice(["", " ALL"]) if r.random() < 1 / 6 else None


class Nested(Gen):
    """One query in ten over a table `n` of its own, in the shapes that answered wrong until 12-22 and that the others never
    make: a join whose key's order isn't its equality (a DOUBLE's zeros, a list's or a struct's NULLs), or whose keys are
    `=` beside IS NOT DISTINCT FROM; a `min` beside a `max` where a part has NULLs alone; a struct's field over a UNION ALL."""

    KEYS = {"x": "i", "f": "f", "l": None, "s": None}

    def table(self):
        r = self.r
        few = lambda kind: "NULL" if r.random() < 0.2 else {"i": str(r.randint(0, 6)), "f": r.choice(["'-0.0'::DOUBLE", "0.0", "0.5", "-1.25"]), "s": "'" + r.choice(WORDS) + "'"}[kind]
        row = lambda: f"({few('i')}, {few('f')}, [{few('i')}, {few('i')}], {{'a': {few('i')}, 'b': {few('s')}}})"
        return ["CREATE TABLE n (x INT, f DOUBLE, l INT[], s STRUCT(a INT, b VARCHAR))",
                f"INSERT INTO n VALUES {', '.join(row() for _ in range(r.randint(20, 60)))}"]

    def where(self):
        """A WHERE of none to six conditions (from five on, a scan's rows are filtered by themselves: `keys_below.rs`)."""
        r = self.r
        some = ["x >= {}", "x <= {}", "x <> {}", "f > -{}", "x + {} > 1", "x IS NOT NULL", "f IS NOT NULL", "s['a'] >= {}"]
        return " AND ".join(c.format(r.randint(0, 3)) for c in r.sample(some, r.choice([0, 0, 1, 2, 5, 6]))) or "TRUE"

    def one(self):
        """A query, or None: another generator's turn."""
        r = self.r
        if r.random() >= 0.1:
            return None
        return r.choice([self.joined, self.bounds, self.field])()

    def joined(self):
        r = self.r
        k = r.choice(list(self.KEYS))
        more = r.choice(["", f" {r.choice(['AND', 'WHERE'])} q.m {r.choice(['=', 'IS NOT DISTINCT FROM'])} y.x", f" AND q.n > {r.randint(0, 2)}"])
        side = f"(SELECT {k} AS k, max(x) AS m, count(*) AS n FROM n WHERE {self.where()} GROUP BY {k})" if r.random() < 0.7 else f"(SELECT {k} AS k, x AS m, 1 AS n FROM n WHERE {self.where()})"
        return f"SELECT q.m, q.n, y.x FROM {side} q {r.choice(['JOIN', 'JOIN', 'LEFT JOIN'])} n y ON q.k {r.choice(['=', 'IS NOT DISTINCT FROM'])} y.{k}{more}"

    def bounds(self):
        c = self.r.choice(["x", "f", "s['a']"])
        return f"SELECT min(v) AS lo, max(v) AS hi, count(*) AS n FROM (SELECT {c} AS v FROM n WHERE {self.where()} UNION ALL SELECT {c} FROM n WHERE {c} IS NULL) q"

    def field(self):
        r = self.r
        outside = r.choice(["", f" WHERE q.s['a'] >= {r.randint(0, 3)}", f" WHERE q.x >= {r.randint(0, 3)}"])
        return f"SELECT q.s['a'] AS a, q.x, q.s['b'] AS b FROM (SELECT * FROM n WHERE {self.where()} UNION ALL SELECT * FROM n) q{outside}"


class Named(Gen):
    """One query in twelve a join of two to four tables by their columns' names (`using.rs`): USING or NATURAL, INNER, LEFT, RIGHT
    or FULL, the key an INT, a BIGINT or a DECIMAL, two of the tables of one name in two schemas. The one column of the name is read
    in each clause, in a `*`, a subquery or a CTE around the join, beside a function with no alias, and beside each side's own `t.k`
    and row id. (A `*` is read by its columns' names: DuckDB puts the one column elsewhere in it. So is every answer's column.)"""

    TABLES = {"ja": ("k INT", "a INT"), "jb": ("k DECIMAL(10,2)", "b INT"), "jc": ("k BIGINT", "m INT", "c INT"), "s1.jt": ("k INT", "m INT", "d INT"), "s2.jt": ("k INT", "e INT")}

    def table(self):
        few = lambda col: self.r.choice(["NULL", "0", "1", "2", "3", "4", "5"] + ["1.50", "2.50"] * ("DECIMAL" in col))
        made = ["CREATE SCHEMA s1", "CREATE SCHEMA s2"]
        for t, cols in self.TABLES.items():
            rows = ", ".join(f"({', '.join(map(few, cols))})" for _ in range(self.r.randint(3, 9)))
            made += [f"CREATE TABLE {t} ({', '.join(cols)})", f"INSERT INTO {t} VALUES {rows}"]
        return made

    def source(self):
        """A FROM, its tables, and the names it has once, the first of them one a join shares."""
        r = self.r
        tables = r.sample(list(self.TABLES), r.choice([2, 2, 3, 4]))
        have = {t: [c.split()[0] for c in self.TABLES[t]] for t in tables}
        src, names = tables[0], have[tables[0]]
        for t in tables[1:]:
            both, how = [c for c in names if c in have[t]], r.choice(["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"])
            keys = r.choice([both, ["k"]])
            src = f"{src} NATURAL {how} {t}" if keys == both and r.random() < 0.6 else f"{src} {how} {t} USING ({', '.join(keys)})"
            names = keys + [c for c in names if c not in keys] + [c for c in have[t] if c not in keys]
        return src, tables, [c for c in names if names.count(c) == 1]

    def one(self):
        """A query, or None: another generator's turn."""
        r = self.r
        if r.random() >= 1 / 12:
            return None
        src, tables, names = self.source()
        src += r.choice(["", "", " CROSS JOIN generate_series(1, 2)", " CROSS JOIN unnest(ARRAY[7])", " CROSS JOIN LATERAL (SELECT k + 1 AS v) w"])
        other, n = r.choice(names[1:]), r.randint(0, 4)
        where = r.choice(["", f" WHERE k > {n}", " WHERE k IS NOT NULL", f" WHERE k IS NULL OR {other} < {n}", f" WHERE k IN ({n}, 2.5)", " WHERE EXISTS (SELECT 1 FROM (SELECT b AS o FROM jb) i WHERE o = k)"])
        listed, whole = ", ".join(names), next((f"{t}.*" for t in tables if "." not in t), f"{tables[0]}.k")  # (DuckDB reads no `s1.jt.*`)
        return r.choice([
            f"SELECT {listed}, k + 1 AS p, COALESCE(k, -1) AS q FROM {src}{where}",
            f"SELECT k, {', '.join(f'{t}.k AS k{i}, {t}.{ROW} IS NULL AS r{i}' for i, t in enumerate(tables))} FROM {src}{where}",
            f"SELECT {listed} FROM (SELECT * FROM {src}{where}) q",
            f"WITH q AS (SELECT * FROM {src}{where}), z AS (SELECT * FROM (SELECT * FROM q) y) SELECT z.k, count(z.{other}) AS n FROM z LEFT JOIN jb ON z.k = jb.k GROUP BY z.k",
            f"SELECT k, count(*) AS n, max({other}) AS h FROM {src}{where} GROUP BY k HAVING count(*) > {r.randint(0, 1)}",
            f"SELECT k + 1 AS p, row_number() OVER (PARTITION BY k ORDER BY {other}) AS n FROM {src}{where}",
            f"SELECT k * 2 AS p FROM {src}{where} ORDER BY k {r.choice(['ASC', 'DESC'])} NULLS LAST LIMIT {r.randint(1, 4)}",
            f"SELECT DISTINCT ON (k) k, {other} FROM {src}{where} ORDER BY k NULLS LAST, {other} NULLS LAST",
            f"SELECT {whole}, k AS key FROM {src}{where}"])


class Linked(Gen):
    """One query in twenty over a child and its parent held by an enforced FOREIGN KEY (`links.rs`), once children and then the parents
    that none names were deleted: joins, semi-joins and anti-joins on the key, in a CTE, a subquery and beside an aggregate."""

    KEY = " REFERENCES lp (id)"  # (DuckDB answers over the same rows, with no key of its own: it holds a key a deleted row had a while)

    def table(self):
        r = self.r
        ids = range(1, r.randint(8, 20))
        rows = ", ".join(f"({i}, {r.choice(['NULL'] + [str(r.choice(ids)) for _ in range(6)])}, {r.randint(0, 5)})" for i in range(r.randint(10, 40)))
        return ["CREATE TABLE lp (id INT PRIMARY KEY, v INT)", "INSERT INTO lp VALUES " + ", ".join(f"({i}, {r.randint(0, 5)})" for i in ids),
                f"CREATE TABLE lc (id INT PRIMARY KEY, p INT{self.KEY}, v INT)", f"INSERT INTO lc VALUES {rows}",
                f"DELETE FROM lc WHERE v = {r.randint(0, 5)}", "DELETE FROM lp WHERE id NOT IN (SELECT p FROM lc WHERE p IS NOT NULL)"]

    def one(self):
        """A query, or None: another generator's turn."""
        r = self.r
        if r.random() >= 1 / 20:
            return None
        n, how = r.randint(0, 5), r.choice(["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"])
        return r.choice([
            f"SELECT lc.id, lc.p, lp.id AS q, lp.v FROM lc {how} lp ON lp.id = lc.p WHERE lc.v <> {n} OR lc.v IS NULL",
            "SELECT count(*) AS n FROM lc LEFT JOIN lp ON lp.id = lc.p WHERE lc.p IS NOT NULL AND lp.id IS NULL",  # (0, whatever went)
            f"SELECT id, p FROM lc WHERE p IN (SELECT id FROM lp WHERE v >= {n})",
            f"SELECT id FROM lp WHERE NOT EXISTS (SELECT 1 FROM lc WHERE lc.p = lp.id AND lc.v > {n})",
            f"WITH a AS (SELECT p, count(*) AS n, max(v) AS h FROM lc GROUP BY p), b AS (SELECT * FROM (SELECT * FROM a) x) SELECT lp.id, b.n, b.h FROM lp {how} b ON b.p = lp.id",
            f"SELECT lp.v, count(lc.id) AS n, sum(lc.v) AS s FROM lp LEFT JOIN lc ON lc.p = lp.id GROUP BY lp.v HAVING count(lc.id) > {r.randint(0, 2)}"])


class Steps(Gen):
    """One query in twelve of steps over steps (a count of no GROUP BY, a ROLLUP, a window, a join, a UNION ALL) with conditions among them
    that are never true, name no column or read a subquery alone (`stays.rs`, `apart.rs`'s `Sides`), and moments beside a text no
    nanosecond reaches (`'9999-12-31'`). A `random()` among them decides nothing: a group's count is whole, whatever is drawn."""

    FAR = "TIMESTAMP '9999-12-31 00:00:00'"

    def table(self):
        few = lambda: "NULL" if self.r.random() < 0.15 else str(self.r.randint(-1, 5))
        when = lambda: self.r.choice(["NULL", self.FAR, self.FAR, "TIMESTAMP '2026-01-02 03:04:05'", "TIMESTAMP '1500-01-01 00:00:00'"])
        rows = lambda n: ", ".join(f"({few()}, {few()}, {few()}, {when()})" for _ in range(n))
        return [f"CREATE TABLE {t} (a INT, b INT, c INT, u TIMESTAMP)" for t in ("sa", "sb", "sn")] + [f"INSERT INTO sa VALUES {rows(25)}", f"INSERT INTO sb VALUES {rows(12)}"]

    def alone(self):
        """A condition that names no column of its step."""
        r, t = self.r, self.r.choice(["sa", "sb", "sn"])
        return r.choice([f"(SELECT count(*) FROM {t}) {r.choice(['=', '>'])} {r.choice([0, 12])}", f"EXISTS (SELECT 1 FROM {t} WHERE a = {r.randint(0, 6)})", "1 = 2", "NULL::BOOLEAN"])

    def cond(self, cols):
        r, c = self.r, self.r.choice(cols)
        x, y = r.randint(-1, 5), r.randint(-1, 5)
        return r.choice([f"{c} = {x} AND {c} = {y}", f"{c} > {x} AND {c} < {y}", f"{c} = {x}", f"{c} >= {x} AND {self.alone()}", self.alone()])

    def step(self, deep):
        """A query of the columns a, b, c."""
        r = self.r
        if deep == 0:
            return f"SELECT a, b, c FROM {r.choice(['sa', 'sa', 'sb', 'sn'])}" + (f" WHERE {self.cond('abc')}" if r.random() < 0.4 else "")
        q, p = f"q{deep}", f"p{deep}"
        src, of = f"({self.step(deep - 1)}) {q}", [f"{q}.{c}" for c in "abc"]
        where = f" WHERE {self.cond(of)}" if r.random() < 0.5 else ""
        having = f" HAVING {self.cond(['count(*)', f'max({q}.c)'])}" if r.random() < 0.6 else ""
        by = r.choice([f"{q}.a, {q}.b", f"ROLLUP ({q}.a, {q}.b)", f"GROUPING SETS (({q}.a, {q}.b), ())"])
        return r.choice([
            f"SELECT count(*)::INT AS a, max({q}.a) AS b, min({q}.b) AS c FROM {src}{where}{having}",
            f"SELECT {q}.a, {q}.b, count(*)::INT AS c FROM {src}{where} GROUP BY {by}{having}",
            f"SELECT {q}.a, {q}.b, (count(*) OVER (PARTITION BY {q}.a))::INT AS c FROM {src}{where}",
            f"SELECT {q}.a, {p}.b, {q}.c FROM {src} {r.choice(['JOIN', 'LEFT JOIN'])} {r.choice(['sa', 'sb', 'sn'])} {p} ON {q}.a = {p}.a{where}",
            f"SELECT * FROM (SELECT {q}.a, {q}.b, {q}.c FROM {src}{where} UNION ALL {self.step(deep - 1)}) {p}"])

    def one(self):
        """A query, or None: another generator's turn."""
        r = self.r
        if r.random() >= 1 / 12:
            return None
        if r.random() < 0.6:
            return f"SELECT * FROM ({self.step(r.randint(1, 3))}) q WHERE {self.cond(['q.a', 'q.b', 'q.c'])}"
        n, far = r.randint(0, 5), r.choice(["'9999-12-31'", "'9999-12-31 00:00:00'"])
        return r.choice([
            f"SELECT a, b FROM sa WHERE u {r.choice(['=', '<', '<>', '>='])} {far}",
            f"SELECT a, CASE WHEN b > {n} THEN u ELSE {far} END AS e FROM sa",
            f"SELECT coalesce(u, {far}) AS e, count(*) AS n FROM sa GROUP BY 1",
            f"SELECT a, u FROM sa WHERE u IN ({far}, '2026-01-02 03:04:05') OR a = {n}",
            f"SELECT * FROM (SELECT a, b, c FROM sa WHERE {self.cond('abc')} UNION ALL SELECT x.a, y.b, x.c FROM sa x JOIN sb y ON x.a = y.a) q WHERE {self.cond(['q.b', 'q.c'])}",
            f"SELECT count(*) AS n FROM (SELECT a, count(*) AS k FROM sa GROUP BY a) q JOIN (SELECT a, count(*) AS k FROM sa GROUP BY a) w ON q.a = w.a WHERE q.k <> w.k AND random() < 0.5"])


class Orders(Gen):
    """One query in eight of steps over steps, each a union (with a label or a NULL of a branch's own), a join, a window, a group, a
    DISTINCT ON or the first rows of an order, by every column or by some; the whole ordered by all that it shows, so its answer is one
    list of rows, held as such: a sort left out, or one that kept the wrong rows, shows (`true_orders.rs`, `cut_first.rs`)."""

    COLS = "kvi"

    def table(self):
        cell = lambda low, high: "NULL" if self.r.random() < 0.05 else str(self.r.randint(low, high))
        made = []
        for t, most, n in (("oa", 50, 900), ("ob", 7, 900), ("oc", 400, 150), ("od", 5, 12)):  # (more rows than a first batch holds, and in a few of them)
            rows = [f"({cell(0, most)}, {cell(-20, most * 3)}, {i})" for i in range(n)]
            made += [f"CREATE TABLE {t} (k INT, v INT, i INT)"] + [f"INSERT INTO {t} VALUES {', '.join(rows[a:a + 150])}" for a in range(0, n, 150)]
        return made

    def order(self, cols):
        return ", ".join(f"{c}{self.r.choice([' ASC', ' DESC'])}{self.r.choice([' NULLS FIRST', ' NULLS LAST'])}" for c in cols)

    def every(self):
        return self.order(self.r.sample(self.COLS, 3))

    def step(self, deep):
        """A query of the columns k, v, i."""
        r = self.r
        if deep == 0 or r.random() < 0.1:
            return f"SELECT k, v, i FROM {r.choice(['oa', 'ob', 'oc', 'od'])}" + r.choice(["", "", f" WHERE k = {r.randint(0, 7)}", f" WHERE v > {r.randint(-5, 60)}", f" WHERE i % {r.randint(2, 5)} = 0", " WHERE k IS NULL"])
        q, p = f"q{deep}", f"p{deep}"
        src = f"({self.step(deep - 1)}) {q}"
        way = r.choice(["union", "union", "join", "group", "window", "window", "first", "first", "sorted", "distinct"])
        if way == "union":
            cells = lambda: ", ".join(f"{r.choice([c, c, c, str(r.randint(1, 4)), 'NULL::INT'])} AS {c}" for c in self.COLS)
            return " UNION ALL ".join(f"SELECT {cells()} FROM ({self.step(deep - 1)}) {q}" for _ in range(r.randint(2, 3)))
        if way == "join":
            cells = ", ".join(f"{r.choice([f'{q}.{c}', f'{p}.{c}', f'coalesce({q}.{c}, {p}.{c})'])} AS {c}" for c in self.COLS)
            return f"SELECT {cells} FROM {src} {r.choice(['JOIN', 'LEFT JOIN', 'RIGHT JOIN', 'FULL JOIN'])} {r.choice(['oc', 'od'])} {p} ON {q}.{r.choice('ki')} = {p}.{r.choice('kii')}"
        if way == "group":
            return r.choice([f"SELECT k, max(v) AS v, count(*)::INT AS i FROM {src} GROUP BY k", f"SELECT min(k) AS k, v, count(*)::INT AS i FROM {src} GROUP BY v"])
        if way == "window":
            # (rows that are the same in all they are ordered by take one another's place, so only one of a list's windows may tell them apart)
            fn = r.choice(["row_number()", "rank()", "dense_rank()", "sum(v)", "count(*)", "max(i)", "lag(v)"])
            other = f"{r.choice(['rank()', 'sum(i)'])} OVER (ORDER BY {self.every()})::INT AS v" if r.random() < 0.4 else "v"
            over = f"SELECT k, {other}, ({fn} OVER ({r.choice(['', 'PARTITION BY k ', 'PARTITION BY v '])}ORDER BY {self.every()}))::INT AS i FROM {src}"
            return f"SELECT k, v, i FROM ({over}) {p} WHERE i <= {r.randint(1, 4)}" if r.random() < 0.3 else over
        if way == "first":
            return f"SELECT k, v, i FROM (SELECT * FROM {src} ORDER BY {self.every()} LIMIT {r.choice([1, 5, 40, 700])}{r.choice(['', '', ' OFFSET 7'])}) {p}"
        if way == "sorted":  # (by some of its columns, with a LIMIT that keeps every row: which rows of a tie come first is nobody's)
            return f"SELECT k, v, i FROM (SELECT * FROM {src} ORDER BY {self.order(r.sample(self.COLS, r.randint(1, 2)))}{r.choice(['', ' LIMIT 1000000'])}) {p}"
        first = r.choice("kv")
        return f"SELECT k, v, i FROM (SELECT DISTINCT ON ({first}) k, v, i FROM {src} ORDER BY {self.order([first] + [c for c in self.COLS if c != first])}) {p}"

    def one(self):
        """A query, or None: another generator's turn."""
        r = self.r
        if r.random() >= 1 / 8:
            return None
        return f"SELECT {', '.join(r.sample(self.COLS, 3))} FROM ({self.step(r.randint(1, 4))}) q ORDER BY {self.every()} LIMIT {r.choice([1, 10, 300, 1000000])}{r.choice(['', '', ' OFFSET 5'])}"


def value(v):
    if isinstance(v, (decimal.Decimal, float, int)) and not isinstance(v, bool):
        return round(float(v), 6)
    if isinstance(v, (datetime.date, datetime.datetime)):
        return v.isoformat()
    return v


def in_order(rows):
    """The rows as they came, for a query whose order says where each goes (`bag`: in any order)."""
    return [tuple(value(v) for v in r) for r in rows]


def bag(rows):
    return sorted((tuple(value(v) for v in r) for r in rows), key=lambda r: [(v is None, str(type(v)), v if v is not None else 0) for v in r])


def pondra(port, sql, spread=False):
    import pyarrow as pa
    data = harness.call(port, "POST", "/sql?format=arrow" + ("&spread=1" if spread else ""), render(sql, "pondra").encode(), timeout=120)
    return [tuple(r.values()) for r in pa.ipc.open_stream(io.BytesIO(data)).read_all().to_pylist()]


class Claused(Gen):
    """One query in twelve reads a table with a clause of an installed extension's own (`clauses.rs`: tests/extensions/sessions, `FROM ev
    SESSIONIZE BY u GAP '20 minutes'`), against the SQL the clause means: in a CTE, a subquery, a join and a UNION, twice in one
    query, beside a column and a string of the word's own name."""

    INSTALL = f"INSTALL sessions FROM '{os.path.abspath(os.path.join(HERE, '../tests/fixtures/extensions/sessions-0.1.wasm'))}'"

    def table(self):
        r = self.r
        # (each row its own minute, so the rows of one `u` have one order)
        rows = ", ".join(f"({r.randint(1, 4)}, TIMESTAMP '2026-01-01 {m // 60:02}:{m % 60:02}:00', {r.randint(0, 5)}, {r.randint(0, 9)})" for m in r.sample(range(24 * 60), r.randint(5, 60)))
        return ["CREATE TABLE ev (u INT, ts TIMESTAMP, v INT, sessionize INT)", f"INSERT INTO ev VALUES {rows}"]

    def one(self):
        """A query, or None: another generator's turn."""
        r = self.r
        if r.random() >= 1 / 12:
            return None
        src = lambda: f"{SESSIONS}(ev, {r.choice(['u', 'v'])}, {r.choice([5, 30, 120, 600])})"
        n, a, b = r.randint(0, 5), src(), src()
        return r.choice([
            f"SELECT u, v, session_id FROM {a} WHERE v > {n}",
            f"SELECT u, session_id, count(*) AS n, max(v) AS h FROM {a} GROUP BY u, session_id HAVING count(*) > {r.randint(0, 2)}",
            f"SELECT ev.sessionize, 'a SESSIONIZE BY u' AS s, ev.session_id FROM {a} WHERE ev.sessionize < {n + 3}",
            f"WITH s AS (SELECT * FROM {a}) SELECT s.u, max(s.session_id) AS n FROM s GROUP BY s.u",
            f"WITH s AS (SELECT u, session_id FROM {a}), z AS (SELECT * FROM (SELECT v, session_id FROM {b}) q) SELECT s.u, z.v FROM s JOIN z ON s.session_id = z.session_id AND s.u = z.v",
            f"SELECT q.u, q.s FROM (SELECT u, max(session_id) AS s FROM {a} GROUP BY u) q WHERE q.s > (SELECT min(session_id) FROM {b})",
            f"SELECT u, session_id FROM {a} UNION ALL SELECT v, session_id FROM {b} WHERE v = {n}",
            f"SELECT e.u, e.v FROM ev e WHERE EXISTS (SELECT 1 FROM {a} WHERE ev.u = e.u AND ev.session_id > {n})"])


def main():
    rnd = random.Random(A.seed)
    g = Gen(rnd, random.Random(f"extra {A.seed}"), random.Random(f"wide {A.seed}"))
    apart = {"nested": Nested(random.Random(f"nested {A.seed}"), None), "named": Named(random.Random(f"named {A.seed}"), None), "linked": Linked(random.Random(f"linked {A.seed}"), None),
             "steps": Steps(random.Random(f"steps {A.seed}"), None), "orders": Orders(random.Random(f"orders {A.seed}"), None)}  # (each its own draws, as `Sets`' below)
    def own():
        """A query of a generator that has tables of its own, and that generator's name; or none, when it's another's turn."""
        return next(((sql, kind) for kind, gen in apart.items() if (sql := gen.one()) is not None), (None, None))
    apart["claused"] = Claused(random.Random(f"claused {A.seed}"), None)
    if A.texts:  # (the queries' texts alone, a JSON string a line: `parsed::tests::random_queries_print_as_they_mean`)
        made = 0
        while made < A.texts:
            tables, _ = g.tables()
            for _ in range(min(A.every, A.texts - made)):
                head, tail, cols = g.query(tables)
                sql = head + (f" WHERE {g.pred(cols)}" if rnd.random() < 0.5 else "") + tail
                apart_sql = own()[0]
                print(json.dumps(render(sql if apart_sql is None or SESSIONS in apart_sql else apart_sql, "pondra")))  # (a clause is no text the parser reads)
                made += 1
        return 0
    import duckdb
    harness.A = argparse.Namespace(s3=False, keep=False, port=A.port)
    sets = Sets(random.Random(f"sets {A.seed}"), random.Random(f"extra sets {A.seed}"))  # (its own draws: each seed's other queries are as they were)
    letters = random.Random(f"letters {A.seed}")
    stats = {"queries": 0, "sets": 0, "nested": 0, "named": 0, "linked": 0, "steps": 0, "orders": 0, "lettered": 0, "agree": 0, "both_refused": 0, "pondra_refused": 0, "duckdb_refused": 0, "partitions_checked": 0, "spread_checked": 0}
    for k in KNOWN:  # (each entry whole: an id, a matcher that compiles, its evidence, a real date)
        assert {"id", "match", "evidence", "expires"} <= k.keys() and k["evidence"], k
        re.compile(k["match"]), datetime.date.fromisoformat(k["expires"])
    known = {k["id"]: 0 for k in KNOWN}
    def known_as(e):  # (the entry a refusal is, if it is a known one)
        return next((k["id"] for k in KNOWN if re.search(k["match"], str(e))), None)
    found, t0 = [], time.time()
    over = lambda: stats["queries"] >= A.queries or (A.secs and time.time() - t0 >= A.secs)
    while not over():
        lake = harness.new_lake()
        # (by a node of its own on the lake's folder: one that is served reads no path of its disk for a client)
        unsigned = {"PONDRA_ALLOW_UNSIGNED_EXTENSIONS": "true"}
        subprocess.run([harness.BIN, "sql", "--dir", lake, Claused.INSTALL], env={**os.environ, **unsigned}, check=True, capture_output=True, timeout=120)
        nodes = [harness.Node(lake, A.port + i, env=unsigned).start() for i in range(A.nodes)]
        duck = duckdb.connect()
        try:
            if A.nodes > 1:
                while len(harness.call(A.port, "GET", "/stats").get("nodes", ())) < A.nodes:
                    time.sleep(0.1)
            tables, made = g.tables()
            made += [s for gen in apart.values() for s in gen.table()]
            for s in made:
                duck.execute(s.replace(Linked.KEY, ""))
            made = list(g.by_key(tables, made))
            for s in made:
                harness.call(A.port, "POST", "/sql", s.encode())
            for _ in range(min(A.every, A.queries - stats["queries"])):
                if over():
                    break
                op = sets.op()  # (a set operation takes no ORDER BY: its parts keep only their GROUP BY and HAVING)
                head, tail, cols = g.query(tables, ordered=op is None)
                where = f" WHERE {g.pred(cols)}" if rnd.random() < 0.5 else ""
                sql = head + where + tail
                if op is not None:  # (a set operation: the query, then the same one with another WHERE)
                    sql = f"({sql}) {op} ({head} WHERE {sets.pred(cols)}{tail})"
                    stats["sets"] += 1
                apart_sql, kind = own()
                if kind:
                    sql = apart_sql
                    stats[kind] = stats.get(kind, 0) + 1
                held = in_order if kind == "orders" else bag
                stats["queries"] += 1
                try:
                    theirs = duck.execute(render(sql, "duckdb")).fetchall()
                except Exception as e:
                    theirs = e
                if kind != "nested" and letters.random() < 0.25:  # (not a struct's field, which is read as it was made)
                    sql = lettered(render(sql, "pondra"), letters)
                    stats["lettered"] += 1
                try:
                    mine = pondra(A.port, sql)
                except Exception as e:
                    mine = e
                if isinstance(mine, Exception) and not all(n.alive() for n in nodes):  # (a refusal from a node that stopped is a stop)
                    found.append({"kind": "stopped", "tables": made, "sql": render(sql, "pondra"), "pondra": str(mine)[:300],
                                  "said": [open(n.log, errors="replace").read()[-2000:] for n in nodes if not n.alive()]})
                    break
                if isinstance(mine, Exception) or isinstance(theirs, Exception):
                    key = "both_refused" if isinstance(mine, Exception) and isinstance(theirs, Exception) else "pondra_refused" if isinstance(mine, Exception) else "duckdb_refused"
                    stats[key] += 1
                    if key == "pondra_refused":
                        if (k := known_as(mine)) is not None:
                            known[k] += 1
                        else:
                            found.append({"kind": "refused", "oracle": "duckdb", "sql": render(sql, "pondra"), "pondra": str(mine)[:300]})
                    continue
                if held(mine) != held(theirs):
                    found.append({"kind": "wrong", "tables": made, "oracle": "duckdb", "sql": render(sql, "pondra"), "pondra": str(held(mine)[:5])[:400], "duckdb": str(held(theirs)[:5])[:400]})
                    continue
                stats["agree"] += 1
                if A.nodes > 1 and stats["queries"] % A.spread_every == 0:
                    stats["spread_checked"] += 1
                    try:
                        spread = pondra(A.port, sql, True)
                    except Exception as e:  # (spread, refused where one node answered: listed, as any refusal)
                        stopped = not all(n.alive() for n in nodes)
                        found.append({"kind": "stopped" if stopped else "refused", "tables": made if stopped else None, "oracle": "three nodes", "sql": render(sql, "pondra"), "pondra": str(e)[:300]})
                        if stopped:
                            break
                        continue
                    if held(spread) != held(mine):
                        found.append({"kind": "wrong", "tables": made, "oracle": "three nodes", "sql": render(sql, "pondra"), "one": str(held(mine)[:5])[:400], "three": str(held(spread)[:5])[:400]})
                if not tail and "DISTINCT" not in head and not sql.startswith("(") and kind is None:  # (ternary logic partitioning: a plain query's rows, split three ways)
                    p = g.pred(cols)
                    glue = " AND " if where else " WHERE "
                    try:
                        parts = [pondra(A.port, head + where + glue + c) for c in (f"({p})", f"(NOT ({p}))", f"(({p}) IS NULL)")]
                    except Exception as e:  # (a part refused that the whole query took is a finding too)
                        stopped = not all(n.alive() for n in nodes)
                        if not stopped and (k := known_as(e)) is not None:
                            known[k] += 1
                            continue
                        found.append({"kind": "stopped" if stopped else "refused", "tables": made if stopped else None, "oracle": "partitions", "sql": render(head + where + glue + f"({p})", "pondra"), "pondra": str(e)[:300]})
                        if stopped:
                            break
                        continue
                    stats["partitions_checked"] += 1
                    if bag([r for part in parts for r in part]) != bag(mine):
                        found.append({"kind": "wrong", "tables": made, "oracle": "partitions", "sql": render(sql, "pondra"), "split_on": render(p, "pondra")})
        finally:
            [n.kill() for n in nodes]
            harness.clean_up()
        print(f"{stats['queries']} queries, {len(found)} found, {round(time.time() - t0)} s", flush=True)
    expired = [k["id"] for k in KNOWN if datetime.date.fromisoformat(k["expires"]) < datetime.date.today()]
    bad = [f for f in found if f["kind"] != "refused"]  # (wrong answers and stops first: they're what fails the run)
    found = bad + [f for f in found if f["kind"] == "refused"]
    out = {**stats, "seed": A.seed, "nodes": A.nodes, "secs": round(time.time() - t0), "wrong": sum(f["kind"] == "wrong" for f in found),
           "stopped": sum(f["kind"] == "stopped" for f in found), "known": known, "expired": expired, "found": found[:200]}
    print(json.dumps({k: v for k, v in out.items() if k != "found"}))
    for f in found[:20]:
        print(json.dumps({k: v for k, v in f.items() if k != "tables"})[:600])  # (the tables are in --out)
    if A.out:
        json.dump(out, open(A.out, "w"), indent=1)
    sys.exit(1 if bad or expired else 0)  # (a known difference past its date fails too: fixed and gone from KNOWN, or a new date)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--queries", type=int, default=1000)
    ap.add_argument("--secs", type=float, default=0, help="stop once this long has passed (0: run every query)")
    ap.add_argument("--every", type=int, default=500, help="queries a set of tables")
    ap.add_argument("--spread-every", type=int, default=10, help="every n-th query also spread over the nodes")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--nodes", type=int, default=3)
    ap.add_argument("--port", type=int, default=9400)
    ap.add_argument("--out")
    ap.add_argument("--texts", type=int, default=0, help="print this many queries' texts, one a line as JSON, and run none")
    A = ap.parse_args()
    main()
