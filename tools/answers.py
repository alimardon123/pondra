#!/usr/bin/env python3
"""An answer held against DuckDB's on the same data: the same, another right answer, or wrong.

  verdict(con, sql, mine, ask, postgres) -> (word, why)

`con` is a DuckDB connection that has the query's tables, `mine` the answer's rows in their order,
`ask(sql)` runs another query where `mine` came from, and `postgres` is the query as DuckDB must be
told it to read it as Postgres does, where the two read it differently. The word is one of

  same      DuckDB's rows, in an order the query allows
  tie       other rows, each proven a right choice: the query leaves open which it gives
  rounding  a value half way between two roundings, taken to the other one than DuckDB's
  postgres  DuckDB's answer to `postgres`, by the first two words: Postgres's answer, not DuckDB's
  wrong     anything else, with `why`

**A tie is proven, not guessed.** DuckDB runs the query once more with its ORDER BY keys as columns,
and once without its LIMIT. Put DuckDB's key at each place beside the row the answer has there: the
answer is right exactly when each of those longer rows is a row of the whole answer, none of them
used twice. That holds for a key the query doesn't return (`SELECT a … ORDER BY b`), an OFFSET, and
no ORDER BY at all.

**A rounding is proven** by both answers without their `round()`: they are the same, and what was
rounded lies half way between the two.

Whole numbers, texts, dates and times are compared exactly; a number with a fraction within a
relative 1e-6 or 1e-4 (an average kept as a DECIMAL against DuckDB's DOUBLE).

`python3 tools/answers.py` tries the proofs on small made-up answers, right ones and wrong ones.
"""
import collections, copy, datetime, decimal, json, math, re

RIGHT = ("same", "tie", "rounding", "postgres")


def cell(v):
    """A value as answers are compared, and as JSON can carry it."""
    if hasattr(v, "item"):  # (numpy's)
        v = v.item()
    if isinstance(v, decimal.Decimal):
        return int(v) if v.is_finite() and v.as_tuple().exponent >= 0 else float(v)
    if isinstance(v, datetime.datetime):  # (midnight is its date: some engines read a DATE as a time)
        v = v.astimezone(datetime.timezone.utc).replace(tzinfo=None) if v.tzinfo else v
        return str(v).removesuffix(" 00:00:00")
    return v if v is None or isinstance(v, (bool, int, float, str)) else str(v)


def cells(rows):
    return [tuple(map(cell, r)) for r in rows]


def close(a, b):
    if a == b or a != a and b != b:
        return True
    number = lambda v: isinstance(v, (int, float))
    return number(a) and number(b) and float in (type(a), type(b)) and math.isclose(a, b, rel_tol=1e-6, abs_tol=1e-4)


def row_close(r, s):
    return len(r) == len(s) and all(map(close, r, s))


def left_over(rows, pool):
    """The first of `rows` that has no row of its own in `pool`; None when each has."""
    parts = {i for r in (*rows, *pool) for i, v in enumerate(r) if isinstance(v, float)}
    whole = lambda r: tuple(v for i, v in enumerate(r) if i not in parts)
    free = collections.defaultdict(list)
    for r in pool:
        free[whole(r)].append(r)
    for r in rows:
        some = free[whole(r)]
        at = next((i for i, s in enumerate(some) if row_close(r, s)), None)
        if at is None:
            return r
        some.pop(at)


def same(a, b):
    """The same rows, in any order."""
    return len(a) == len(b) and left_over(cells(a), cells(b)) is None


def keyed(con, sql):
    """The query with each ORDER BY key as one more column, that without its LIMIT, and how many
    keys; or why they can't be had."""
    tree = json.loads(con.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0])
    node = tree["statements"][0]["node"] if tree.get("statements") else {}
    kinds = [m["type"] for m in node.get("modifiers", ())]
    if node.get("type") != "SELECT_NODE" or set(kinds) - {"ORDER_MODIFIER", "LIMIT_MODIFIER"}:
        return "a tie is proven for a plain SELECT only"
    items, keys = node["select_list"], []
    named = {i["alias"].lower(): i for i in items if i["alias"]}
    for order in (o for m in node["modifiers"] if m["type"] == "ORDER_MODIFIER" for o in m["orders"]):
        key = order["expression"]
        if key["class"] == "CONSTANT":
            key = items[int(key["literal"]["text"]) - 1]
        elif key["class"] == "COLUMN_REF" and len(key["column_names"]) == 1:
            key = named.get(key["column_names"][0].lower(), key)
        elif key["class"] == "STAR":
            return "a tie under ORDER BY ALL isn't proven"
        keys.append({**copy.deepcopy(key), "alias": f"key {len(keys)}"})
    items += keys
    text = lambda: con.execute("SELECT json_deserialize_sql(?::JSON)", [json.dumps(tree)]).fetchone()[0]
    cut = text()
    node["modifiers"] = [m for m in node["modifiers"] if m["type"] != "LIMIT_MODIFIER"]
    return cut, text(), len(keys)


def not_a_choice(con, sql, mine):
    """Why `mine` isn't one of the answers the query allows; None when it is one."""
    import pyarrow as pa
    found = keyed(con, sql)
    if isinstance(found, str):
        return found
    cut, whole, keys = found
    wanted = cells(con.execute(cut).fetchall())  # (which rows of a tie these are doesn't matter: only their keys are read)
    if len(mine) != len(wanted):
        return f"{len(mine)} rows, DuckDB {len(wanted)}"
    if not mine:
        return None
    if len(mine[0]) + keys != len(wanted[0]):
        return f"{len(mine[0])} columns, DuckDB {len(wanted[0]) - keys}"
    rows = [m + w[len(m):] for m, w in zip(mine, wanted)]
    names = [f"c{i}" for i in range(len(rows[0]))]
    con.execute(f"CREATE OR REPLACE TEMP TABLE every AS SELECT * FROM ({whole}) every({', '.join(names)})")
    # Only the whole answer's rows that could be one of ours are looked at: it may have ten million.
    kinds = [r[1] for r in con.execute("DESCRIBE every").fetchall()]
    exact = [(n, k) for n, k in zip(names, kinds) if re.fullmatch(r"U?(TINY|SMALL|BIG|HUGE)?INT(EGER)?|VARCHAR|BOOLEAN|DATE|TIMESTAMP", k)]
    con.register("ours", pa.table({n: pa.array([None if r[int(n[1:])] is None else str(r[int(n[1:])]) for r in rows], pa.string()) for n in names}))
    on = " AND ".join(f"every.{n} IS NOT DISTINCT FROM CAST(ours.{n} AS {k})" for n, k in exact) or "true"
    try:
        pool = cells(con.execute(f"SELECT every.* FROM every SEMI JOIN ours ON {on}").fetchall())
    finally:
        con.unregister("ours")
        con.execute("DROP TABLE every")
    row = left_over(rows, pool)
    return None if row is None else f"row {rows.index(row)}, with DuckDB's keys at its place, is no row of the whole answer: {row}"[:400]


def unrounded(sql):
    """The query without its `round(x, digits)`, and the digits each had."""
    digits = set()
    while m := re.search(r"\bround\s*\(", sql, re.I):
        depth, comma, end = 1, None, m.end()
        while depth:
            c = sql[end]
            depth += (c == "(") - (c == ")")
            comma = end if c == "," and depth == 1 else comma
            end += 1
        digits.add(int(sql[comma + 1 : end - 1]) if comma else 0)
        sql = f"{sql[: m.start()]}({sql[m.end() : comma or end - 1]}){sql[end:]}"
    return sql, digits


def not_a_rounding(con, sql, mine, theirs, ask):
    """Why more than a rounding sets `mine` apart from DuckDB's answer; None when nothing does."""
    text, digits = unrounded(sql)
    if not digits or len(mine) != len(theirs):
        return "no round() to set them apart"
    before, theirs_before = cells(ask(text)), cells(con.execute(text).fetchall())
    if not len(mine) == len(before) == len(theirs_before):
        return "another number of rows without round()"
    # (both a half step from the exact value, so a step apart: a coarser round() elsewhere in the query proves nothing here)
    halves = lambda v, w, exact, d: math.isclose(abs(v - w), 10**-d, rel_tol=1e-6) and all(abs(x - exact) <= 0.5 * 10**-d + 1e-9 for x in (v, w))
    for m, t, b, tb in zip(mine, theirs, before, theirs_before):
        if not row_close(b, tb):
            return f"they differ before round() too: {b} and {tb}"[:400]
        for v, w, exact, exact_ in zip(m, t, b, tb):
            if not close(v, w) and not (isinstance(exact, (int, float)) and math.isclose(exact, exact_, rel_tol=1e-12) and any(halves(v, w, exact, d) for d in digits)):
                return f"{v} and {w} aren't both roundings of {exact}"


def verdict(con, sql, mine, ask=None, postgres=None):
    sql = sql.strip().rstrip(";")
    mine, theirs = cells(mine), cells(con.execute(sql).fetchall())
    if len(mine) == len(theirs) and all(map(row_close, mine, theirs)):
        return "same", ""
    def proven(proof, *args):
        try:
            return proof(con, sql, mine, *args)
        except Exception as e:  # (a text where DuckDB has a number, say: what can't be proven is wrong)
            return f"no proof: {e}"[:400]
    why = proven(not_a_choice)
    if why is None:
        return ("same" if same(mine, theirs) else "tie"), ""
    if ask and proven(not_a_rounding, theirs, ask) is None:
        return "rounding", ""
    if postgres and verdict(con, postgres, mine)[0] in ("same", "tie"):
        return "postgres", ""
    return "wrong", why


def tried():
    """Each proof on answers made up to be right, and to be wrong in one way each."""
    import duckdb
    con = duckdb.connect()
    con.execute("CREATE TABLE t AS SELECT i, i % 3 AS k, 'n' || i % 7 AS s, i / 4 AS f, TIMESTAMP '2024-01-01' + INTERVAL 1 MINUTE * (i % 5) AS made FROM range(40) r(i)")
    top = "SELECT s, count(*) AS c FROM t GROUP BY s ORDER BY c DESC LIMIT 3"  # (n0 to n4 six times each, n5 and n6 five times)
    page = "SELECT i, k FROM t ORDER BY k DESC LIMIT 3 OFFSET 12"  # (the last of k = 2, the first two of k = 1)
    hidden = "SELECT s FROM t WHERE i < 9 ORDER BY k, 1 LIMIT 4"  # (k = 0: 0, 3 and 6; then k = 1: 1, 4 and 7, n0 the least)
    half = "SELECT i, round(i / 40, 2) AS r FROM t WHERE i IN (22, 23) ORDER BY i"
    two = "SELECT i, round(i / 40, 0) AS a, round(i / 3, 2) AS b FROM t WHERE i IN (1, 2) ORDER BY i"
    ask = lambda sql: con.execute(sql).fetchall()
    cases = [
        ("same", top.replace("DESC", "DESC, s"), [("n0", 6), ("n1", 6), ("n2", 6)]), ("tie", top, [("n4", 6), ("n1", 6), ("n2", 6)]), ("wrong", top, [("n4", 6), ("n1", 6), ("n5", 5)]),
        ("wrong", top, [("n4", 6), ("n1", 6), ("n5", 6)]), ("wrong", top, [("n4", 6), ("n4", 6), ("n2", 6)]), ("wrong", top, [("n4", 6), ("n1", 6)]),
        ("wrong", top, [("n4", "six"), ("n1", 6), ("n2", 6)]), ("wrong", top, [("n4",), ("n1",), ("n2",)]),
        ("tie", page, [(2, 2), (4, 1), (1, 1)]), ("wrong", page, [(4, 1), (2, 2), (1, 1)]), ("wrong", page, [(2, 2), (5, 2), (1, 1)]),
        ("same", hidden, [("n0",), ("n3",), ("n6",), ("n0",)]), ("wrong", hidden, [("n0",), ("n0",), ("n3",), ("n6",)]),
        ("tie", "SELECT i FROM t LIMIT 2", [(39,), (17,)]), ("wrong", "SELECT i FROM t LIMIT 2", [(39,), (40,)]),
        ("same", "SELECT k, i FROM t WHERE i < 6 ORDER BY k", [(0, 3), (0, 0), (1, 4), (1, 1), (2, 2), (2, 5)]),
        ("wrong", "SELECT k, i FROM t WHERE i < 6 ORDER BY k", [(0, 3), (1, 4), (0, 0), (1, 1), (2, 2), (2, 5)]),
        ("wrong", "SELECT max(made) FROM t", [(datetime.datetime(2024, 1, 1, 0, 3),)]), ("wrong", "SELECT 1000000000000000000 AS n", [(1000000000000000001,)]),
        ("wrong", "SELECT 'inf'::DOUBLE", [(1.0,)]), ("same", "SELECT 'nan'::DOUBLE", [(math.nan,)]),
        ("rounding", half, [(22, 0.55), (23, 0.58 if ask(half)[1][1] < 0.575 else 0.57)]), ("wrong", half, [(22, 0.56), (23, ask(half)[1][1])]),
        ("same", two, [(1, 0, 0.33), (2, 0, 0.67)]), ("wrong", two, [(1, 0, 0.33), (2, 0, 0.9)]),
    ]
    line = "SELECT regexp_replace(E'a\\nb', '{}a.b', 'x') AS v"  # (Postgres's `.` takes a line's end, DuckDB's stops there)
    cases += [("postgres", line.format(""), [("x",)]), ("same", line.format(""), [("a\nb",)]), ("wrong", line.format(""), [("y",)])]
    bad = [(want, got, sql, rows) for want, sql, rows in cases if (got := verdict(con, sql, rows, ask, line.format("(?s)") if "regexp" in sql else None))[0] != want]
    print(*(f"{want} wanted, {got}: {sql} <- {rows}" for want, got, sql, rows in bad), f"{len(cases) - len(bad)} of {len(cases)} made-up answers told right", sep="\n")
    return bad


if __name__ == "__main__":
    raise SystemExit(1 if tried() else 0)
