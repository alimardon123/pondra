#!/usr/bin/env python3
"""Every function the program lists, and the plain work of SQL on every type, each over 200,000 rows (ADR-110).

  every.py [--bin target/release/pondra] [--clients 3] [--each 10] [--port 20900] [--out TIMES.json] [--verbose]

A program tuned by a profile is built small where the profile saw nothing run, so a function no bench calls would come
out slower. This calls each: the names and arguments are the program's own (`information_schema.routines` and
`parameters`), so a new function joins by itself. The rest is each comparison, cast, group, order, join, set, window and
piece of arithmetic for each type, statements that write, and files read and written. A function's statements are guessed
from its types, so a refusal is no failure there, and what never ran is named at the end; one of those written below that
doesn't run fails this. One is given `--each` seconds. `--out` keeps each statement's seconds, to compare two programs by.
"""
import argparse, collections, http.client, itertools, json, os, sys, tempfile, threading, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import harness

# A column of each type: numbers of every width, texts of many and of few values, times, lists, JSON, NULLs (`z`).
WIDE = """CREATE TABLE w AS SELECT value::BIGINT AS i, (value % 97)::INT AS k, (value % 11)::SMALLINT AS h,
  value * 0.37 AS d, (value * 0.37)::REAL AS r, (value * 0.37)::DECIMAL(12,2) AS m,
  'Item ' || (value % 1000) || '-' || md5(value::TEXT) AS s, 'n' || (value % 40) AS u,
  TIMESTAMP '2024-01-01 00:00:00' + value * INTERVAL '61 seconds' AS t, (DATE '2020-01-01' + (value % 2000)::INT) AS dt,
  value % 3 = 0 AS b, [value, value + 1, value % 7] AS l, '{"a":' || value || ',"b":[1,2,{"c":"x' || (value % 50) || '"}]}' AS j,
  CASE WHEN value % 5 > 0 THEN value % 1000 END AS z FROM range(200000)"""
QUARTER = "CREATE TABLE v AS SELECT i, k, h, d, r, m, s, u, t, dt, b, z FROM w WHERE i % 4 = 0"

COLUMN = {"bigint": "i", "integer": "k", "smallint": "h", "double precision": "d", "real": "r", "numeric": "m", "boolean": "b", "date": "dt",
          "timestamp without time zone": "t", "timestamp with time zone": "t::TIMESTAMPTZ", "time without time zone": "t::TIME",
          "interval": "k * INTERVAL '1 day'", "bytea": "s::BYTEA", "ARRAY": "l"}
# What a function's text arguments may be: a pattern, a separator, texts, a path into JSON, a part of a date.
TEXTS = [["s", "'[0-9]+'", "'x'", "'g'"], ["s", "'-'", "2", "'g'"], ["u", "u", "u", "u"], ["j", "'$.a'", "'b'", "'c'"], ["'day'", "'UTC'", "'a'", "'b'"]]
# The arguments tried on a function that lists none: each is refused at once where it doesn't fit.
SHAPES = ["", "i", "d", "s", "t", "dt", "l", "j", "b", "z", "s, u", "s, 'a'", "s, 3", "s, 2, 5", "s, 'a', 'b'", "d, 2", "i, k + 1", "l, 5", "l, l", "l, 1, 2", "l, ','",
          "j, '$.a'", "j::JSON, 'a'", "j::JSONB", "'day', t", "'day', t, t", "t, 3", "dt, 3", "t, 'YYYY-MM-DD'", "u, k", "k, u", "z, k", "d, k, i", "'%s-%s', u, k",
          "s, '[0-9]+', 'x', 'g'", "2024, 5, k % 28 + 1"]
# Not asked 200,000 times: what waits, ends a session, locks, makes rows without end, or calls out.
NOT = ("sleep", "terminate", "cancel", "nextval", "setval", "lock", "stop", "notify", "range", "generate_series", "secret", "crypt", "backend", "ai_",
       "file_", "space", "repeat", "pondra_asof", "currval")

SCALARS = ["bit_get(i, 3)", "chr(k + 40)", "date_bin(INTERVAL '15 minutes', t)", "digest(s, 'sha256')", "factorial(h)", "from_utc_timestamp(t, 'Europe/Paris')",
           "to_utc_timestamp(t, 'Asia/Tokyo')", "overlay(s, 'xy', 3)", "split_part(s, '-', 2)", "time_trunc('hour', t::TIME)", "md5(s)::UUID", "encode(s::BYTEA, 'base64')",
           "decode(encode(s::BYTEA, 'base64'), 'base64')", "to_char(t, 'YYYY-MM-DD HH24:MI')", "strftime(t, '%Y-%m-%d')", "extract(epoch FROM t)",
           "extract(dow FROM dt)", "age(t)", "regexp_replace(s, '[a-f]+', '-', 'g')", "lpad(s, 60)", "rpad(s, 60, '-')", "lpad(u, 8, '0')", "levenshtein(s, u)",
           "array_prepend(i, l)", "map_keys(map([u], [k]))", "map([u], [k])['n5']", "struct_extract({'a': i, 'b': s}, 'a')", "jsonb_set(j::JSONB, '{a}', '7')",
           "from_json(j, '{\"a\": \"BIGINT\"}')", "unbase64(encode(s::BYTEA, 'base64'))", "arrow_cast(i, 'Int32')", "uuid_extract_version(md5(s)::UUID)", "if(b, k, h)"]
AGGREGATES = ["approx_percentile_cont(d, 0.9)", "percentile_cont(0.5) WITHIN GROUP (ORDER BY d)", "quantile_cont(d, 0.25)", "mode() WITHIN GROUP (ORDER BY h)",
              "array_agg(i ORDER BY i DESC)", "arg_max(s, d)", "corr(d, i)", "regr_slope(d, i)", "sum(d) FILTER (WHERE b)", "count(DISTINCT u)",
              "percentile_disc(0.5) WITHIN GROUP (ORDER BY d)", "histogram(h)", "approx_top_k(k, 3)", "json_agg(h)"]
WINDOWS = ["ntile(7) OVER (ORDER BY i)", "first_value(s) OVER (PARTITION BY u ORDER BY t)", "percent_rank() OVER (PARTITION BY u ORDER BY d)",
           "sum(d) OVER (PARTITION BY u ORDER BY t RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND CURRENT ROW)"]
FILTERS = ["s LIKE '%a7%'", "s ILIKE 'ITEM 1%'", "s LIKE 'Item 1_-%'", "s ~ '^Item [1-5]'", "s SIMILAR TO '%(aa|bb)%'", "s NOT LIKE '%0'", "b AND NOT (k > 5 OR h < 3)",
           "z IS NULL", "z IS DISTINCT FROM 7", "j::JSON->>'a' > '5'", "(j::JSONB->'b'->2->>'c') = 'x7'", "l[1] = 7", "cardinality(l) = 3", "list_contains(l, 5)"]
VALUE = {"i": 777, "k": 5, "h": 3, "d": 99.9, "r": 99.9, "m": 1234.56, "s": "'Item 5'", "u": "'n5'", "t": "TIMESTAMP '2024-03-01'", "dt": "DATE '2021-01-01'", "z": 5}
TYPES = ["TEXT", "BIGINT", "DOUBLE", "DECIMAL(20,4)", "INT", "TIMESTAMP", "DATE", "REAL"]
# (`{c}` a column, `{x}` a value of its type)
EACH_COLUMN = {
    "group": ["SELECT {c}, count(*), sum(d), avg(m), min(s), max(t), min(z) FROM w GROUP BY {c} ORDER BY 2 DESC, 1 LIMIT 5"],
    "order": ["SELECT {c}, i FROM w ORDER BY {c} DESC NULLS LAST, i LIMIT 7", "SELECT count(*) FROM (SELECT {c}, row_number() OVER (ORDER BY {c}, i) AS n FROM w) WHERE n % 2 = 0"],
    "join": ["SELECT count(*), sum(v.d) FROM w JOIN (SELECT DISTINCT {c} AS q, max(d) AS d FROM v GROUP BY {c}) v ON w.{c} = v.q",
             "SELECT count(*) FROM w LEFT JOIN (SELECT DISTINCT {c} AS q FROM v WHERE k < 50) v ON w.{c} = v.q WHERE v.q IS NULL"],
    "in": ["SELECT count(*) FROM w WHERE {c} IN (SELECT {c} FROM v WHERE k = 7)", "SELECT count(*) FROM w WHERE {c} NOT IN ({x}, {x}) OR {c} IS NULL"],
    "between": ["SELECT count(*) FROM w WHERE {c} BETWEEN {x} AND {x}"],
    "window": ["SELECT count(a), sum(r) FROM (SELECT lag({c}) OVER (PARTITION BY u ORDER BY i) AS a, rank() OVER (PARTITION BY u ORDER BY {c}) AS r FROM w)"],
    "set": ["SELECT count(*) FROM (SELECT {c} FROM w UNION SELECT {c} FROM v)", "SELECT count(*) FROM (SELECT {c} FROM w INTERSECT SELECT {c} FROM v)",
            "SELECT count(*) FROM (SELECT {c} FROM v EXCEPT SELECT {c} FROM w WHERE k > 3)"],
    "case": ["SELECT count(CASE WHEN {c} > {x} THEN {c} ELSE NULL END), count(coalesce({c}, {c})), count(DISTINCT {c}), count(nullif({c}, {x})), max(greatest({c}, {c})) FROM w"],
}
# In this order, by one client: later ones read what earlier ones wrote (`{files}`: a folder of this run's).
IN_TURN = """SELECT k, h, count(*), sum(d) FROM w GROUP BY ROLLUP (k, h) ORDER BY 1, 2 LIMIT 9
SELECT u, k, sum(m) FROM w GROUP BY CUBE (u, k) ORDER BY 3 DESC LIMIT 9
SELECT count(*) FROM (SELECT unnest(l) FROM w)
WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 3000) SELECT sum(x) FROM n
PIVOT w ON h USING sum(d) GROUP BY u
SELECT count(*) FROM w ASOF JOIN v ON w.k = v.k AND w.t >= v.t
SELECT u, count(DISTINCT s), string_agg(k::TEXT, ',') FROM w WHERE i < 9000 GROUP BY u
SELECT DISTINCT ON (u) u, i, s FROM w ORDER BY u, i DESC
SELECT count(*) FROM w a WHERE EXISTS (SELECT 1 FROM v WHERE v.i = a.i AND v.k > 9)
SELECT max((SELECT max(d) FROM v WHERE v.k = w.k)) FROM w WHERE i < 5000
SELECT date_trunc('hour', t) AS a, count(*), approx_distinct(s), median(d), stddev(m), quantile_cont(d, 0.9) FROM w GROUP BY 1 ORDER BY 1 LIMIT 5
CREATE OR REPLACE TABLE x1 AS SELECT * FROM w ORDER BY s
CREATE OR REPLACE TABLE x2 WITH (cluster_by = 'dt, k') AS SELECT * FROM w
CREATE OR REPLACE TABLE x3 WITH (partition_by = 'h') AS SELECT * FROM w
SELECT count(*), sum(d) FROM x2 WHERE dt BETWEEN DATE '2021-01-01' AND DATE '2021-01-07'
COPY v TO '{files}/v.csv'
COPY w TO '{files}/w.json'
COPY w TO '{files}/w.parquet'
SELECT count(*), sum(d), max(s) FROM '{files}/v.csv'
SELECT count(*), sum(d), max(s) FROM '{files}/w.json'
SELECT count(*), sum(d), max(s) FROM '{files}/w.parquet'
CREATE OR REPLACE TABLE kt (i BIGINT PRIMARY KEY, a TEXT, d DOUBLE)
INSERT INTO kt SELECT i, s, d FROM w
UPDATE kt SET d = d + 1 WHERE i % 10 = 0
DELETE FROM kt WHERE i % 9 = 0
MERGE INTO kt USING v ON kt.i = v.i WHEN MATCHED THEN UPDATE SET a = v.u WHEN NOT MATCHED THEN INSERT VALUES (v.i, v.u, v.d)
SELECT count(*), sum(d) FROM kt
SELECT * FROM w
SELECT i, s, t, m, l FROM w ORDER BY i""".splitlines()


# (the program that started a node may write and read files on its disk)
OWNER = "every-function-every-type"
AS_OWNER = {"x-pondra-owner": OWNER}


def called(kind, call):
    """A statement around a function's call, by the function's kind."""
    return {"SCALAR": f"SELECT count({call}) FROM w", "AGGREGATE": f"SELECT k, {call} AS x FROM w GROUP BY k ORDER BY k LIMIT 3",
            "WINDOW": f"SELECT count(x) FROM (SELECT {call} OVER (PARTITION BY k ORDER BY i) AS x FROM w)"}[kind]


def functions(ask):
    """(name, statement) for every function the program lists: the arguments it lists, or each of SHAPES."""
    kinds = {r["specific_name"]: (r["routine_name"], r["function_type"]) for r in ask("SELECT routine_name, specific_name, function_type FROM information_schema.routines")
             if r["function_type"] != "TABLE" and not any(w in r["routine_name"] for w in NOT)}
    listed = collections.defaultdict(lambda: collections.defaultdict(dict))
    for r in ask("SELECT specific_name, rid, ordinal_position AS n, data_type FROM information_schema.parameters WHERE parameter_mode = 'IN'"):
        listed[r["specific_name"]][r["rid"]][r["n"]] = r["data_type"]
    for specific, (name, kind) in kinds.items():
        calls = [", ".join(COLUMN[t] if t in COLUMN else next(texts) for _, t in sorted(types.items()))
                 for types in listed[specific].values() for given in TEXTS for texts in [itertools.chain(given, itertools.repeat(given[-1]))]]
        for args in list(dict.fromkeys(calls))[:12] or SHAPES[:None if kind == "SCALAR" else 12]:
            call = f"{name if name.isidentifier() else json.dumps(name)}({args})"
            yield name, called(kind, call)
            if kind == "AGGREGATE" and calls:
                yield name, f"SELECT {call} AS x FROM w"
                yield name, f"SELECT count(x) FROM (SELECT {call} OVER (PARTITION BY k ORDER BY i ROWS 5 PRECEDING) AS x FROM v WHERE i < 40000)"


def plain():
    """(kind, statement) for the work of SQL itself, on every type."""
    yield from ((e, called("SCALAR", e)) for e in SCALARS)
    yield from ((e, called("AGGREGATE", e)) for e in AGGREGATES)
    yield from ((e, f"SELECT count(x) FROM (SELECT {e} AS x FROM w)") for e in WINDOWS)
    yield from ((e, f"SELECT count(*) FROM w WHERE {e}") for e in FILTERS)
    for c, x in VALUE.items():
        yield from (("compare", f"SELECT count(*) FROM w WHERE {c} {o} {x}") for o in ("=", "<>", "<", ">="))
        yield from (("cast", f"SELECT count(try_cast({e} AS {t})) FROM w") for t in TYPES for e in (c, f"{c}::TEXT"))
        yield from ((kind, q.format(c=c, x=x)) for kind, qs in EACH_COLUMN.items() for q in qs)
    yield from (("arithmetic", f"SELECT sum({a} {o} (CASE WHEN {b} = 0 THEN 1 ELSE {b} END)) FROM w") for o in "+-*/%" for a in "ikhdrmz" for b in "ikdm")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bin", default=harness.BIN)
    ap.add_argument("--clients", type=int, default=3)
    ap.add_argument("--each", type=float, default=10, help="the most seconds a function's statement gets; one written here gets 120")
    ap.add_argument("--port", type=int, default=20900)
    ap.add_argument("--out", help="each statement's seconds, as JSON")
    ap.add_argument("--verbose", action="store_true", help="the refusal of each kind that never ran, and the longest statements")
    a = ap.parse_args()
    harness.BIN, harness.A = a.bin, argparse.Namespace(s3=False, keep=False, port=a.port)
    node = harness.Node(harness.new_lake(), a.port, env={"PONDRA_OWNER_KEY": OWNER}).start()
    ask = lambda q: harness.call(a.port, "POST", "/sql", q.encode(), timeout=120, headers=AS_OWNER)
    secs, refused, lock, files = {}, {}, threading.Lock(), tempfile.TemporaryDirectory(prefix="pondra-every-")
    in_turn = [q.replace("{files}", files.name) for q in IN_TURN]
    written = dict.fromkeys([k for k, _ in plain()] + in_turn)  # (each must run: with time, on a program that counts beside other work)

    def client(statements):
        conn = None
        while job := next(statements, None):
            kind, q = job
            conn = conn or http.client.HTTPConnection("127.0.0.1", a.port)
            conn.timeout = 120 if kind in written else a.each
            if conn.sock:
                conn.sock.settimeout(conn.timeout)
            began = time.time()
            try:
                conn.request("POST", "/sql", q.encode(), AS_OWNER)
                answer = conn.getresponse()
                body, ok = answer.read(), answer.status == 200
            except OSError as e:  # (over its time: the node ends it with its connection)
                body, ok, conn = str(e).encode(), False, conn.close()
            with lock:
                if ok:
                    secs[q] = (kind, time.time() - began)
                else:
                    refused.setdefault(kind, (q, body[:200].decode(errors="replace")))

    class Shared:
        """One list dealt out to every client."""
        def __init__(self, jobs):
            self.jobs = iter(jobs)

        def __next__(self):
            with lock:
                return next(self.jobs)

    try:
        for q in (WIDE, QUARTER):
            ask(q)
        jobs, began = list(dict.fromkeys([*functions(ask), *plain()])), time.time()
        shared = Shared(jobs)
        threads = [threading.Thread(target=client, args=(shared,)) for _ in range(a.clients)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        client(iter([(q, q) for q in in_turn]))
        assert ask("SELECT 1 AS x") == [{"x": 1}], "the node answers no more"
    finally:
        node.kill()
        harness.clean_up()
    ran = {kind for kind, _ in secs.values()}
    never = sorted(set(refused) - ran)
    print(f"{len(jobs) + len(in_turn)} statements in {time.time() - began:.0f} s, {len(secs)} answered; {len(ran)} functions and kinds ran, {len(never)} never did: {' '.join(never)}")
    missed = [k for k in written if k not in ran]
    for kind in never if a.verbose else missed:
        print(f"  {kind}: {refused[kind][0]}: {refused[kind][1]}")
    if a.verbose:
        for q, (_, s) in sorted(secs.items(), key=lambda x: -x[1][1])[:12]:
            print(f"  {s:.2f} s {q[:150]}")
    if a.out:
        json.dump({q: s for q, (_, s) in secs.items()}, open(a.out, "w"))
    sys.exit(1 if missed or len(ran) < 600 else 0)


if __name__ == "__main__":
    main()
