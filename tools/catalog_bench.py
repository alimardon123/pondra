#!/usr/bin/env python3
"""The catalog's measure (his 12-02 pick: measure, fix in place, then decide): the bucket requests a lake's work makes,
and its time, Pondra beside DuckLake with a Postgres catalog and with a SQLite one, and Delta, Iceberg, Paimon and
Lance through their own Python libraries (`bench_formats.py`), on one machine and one simulated bucket (`sim_r2.py`,
which counts requests as a bucket bills them: reads with HEADs, lists, writes, deletes).

Rows, each with its requests by kind and its time:

- **open, cold**: a new process opens the lake and answers `SELECT count(*) FROM t`.
- **query, cold / warm**: three queries over `t` (`--rows` rows in files), each first in a new process with nothing in
  its caches (a Pondra node's SSD tier emptied; DuckDB's cache is in memory), then again.
- **commit**: `--commits` single-row INSERTs one after another: requests a commit, and its latency p50 and p99.
- **commit, N writers**: `--writers` sessions at once, each `BEGIN; INSERT one row; COMMIT` `--per-writer` times on
  its own ids: requests a commit, commits a second, and a commit's latency p50 and p99 (Pondra's group commit shares
  the flushes of the commits that queue together; DuckLake retries a commit that conflicts, counted).
- **idle**: what the lake asks of the bucket a second when nothing is sent (Pondra's terms, marks and history; DuckLake
  none), so the rows above can be read without it.

Pondra runs on one node and on three (a leader and two followers, the commits and queries sent to a follower). Its
statements' own requests (`pondra.history`'s `object_*`, EXPLAIN ANALYZE's `Bucket requests`: `requests.rs`) are beside
the bucket's count, which has the node's own work too: a commit's log write is the node's, one for many commits.

  catalog_bench.py [--bin target/release/pondra] [--rows 1000000] [--commits 200] [--writers 16] [--per-writer 25]
                   [--latency zero|r2] [--port 9681] [--only pondra|ducklake|delta|iceberg|paimon|lance] [--out result.json]

`--latency r2` gives each request R2's published latency (`sim_r2.py`'s defaults: a PUT's p50 197 ms, a GET's 100 ms),
so times read as on a far bucket; `zero` (the default) gives the requests alone, and times as on a near one.
Needs `pip install duckdb moto[server] psycopg`, DuckDB's `ducklake` and `httpfs` extensions (`INSTALL ducklake; INSTALL
httpfs` once), and a Postgres 16 server (`initdb`, `pg_ctl`) for DuckLake's Postgres catalog; for the other formats,
`pip install deltalake "pyiceberg[sql-sqlite,pyarrow]" pypaimon pylance` (one that isn't installed is skipped, and said so).
"""
import argparse, glob, json, os, pwd, shutil, statistics, subprocess, sys, tempfile, time, types, urllib.request
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bench_formats  # (its rows call back into this file's row, per and pctl: they are handed over in main)

HERE = os.path.dirname(os.path.abspath(__file__))
ADMIN_TOKEN = "catalog-bench-admin-token-0123456789"  # (a Pondra node's admin token: its Postgres password is it, its /sql needs it)
AUTH = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
ap = argparse.ArgumentParser()
ap.add_argument("--bin", default=os.path.join(HERE, "..", "target", "release", "pondra"))
ap.add_argument("--rows", type=int, default=1_000_000)
ap.add_argument("--commits", type=int, default=200)
ap.add_argument("--writers", type=int, default=16, help="sessions committing at once (0 skips the rows)")
ap.add_argument("--per-writer", type=int, default=25, help="transactions each writer commits")
ap.add_argument("--latency", choices=["zero", "r2"], default="zero")
ap.add_argument("--port", type=int, default=9681)
ap.add_argument("--only", choices=["pondra", "ducklake", "delta", "iceberg", "paimon", "lance"])
ap.add_argument("--out")
A = ap.parse_args()
SP, NP, PG = A.port, A.port + 10, A.port + 20
ENV = {**os.environ, "AWS_ENDPOINT": f"http://127.0.0.1:{SP}", "AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s", "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true"}
WORK = tempfile.mkdtemp(prefix="pondra-catalog-bench-")
QUERIES = {
    "count": "SELECT count(*) AS n FROM t",
    "group": "SELECT k, count(*) AS n, sum(v) AS s FROM t GROUP BY k ORDER BY k LIMIT 5",
    "range": "SELECT sum(v) AS s FROM t WHERE id BETWEEN 1000 AND 2000",
}
procs, rows = [], []


def http(port, path, body=None, timeout=600, headers=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=body.encode() if isinstance(body, str) else body, method="POST" if body is not None else "GET", headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def sim():
    """The bucket's requests so far, by kind."""
    ops = json.loads(http(SP, "/__sim/stats"))["ops"]
    return {k: ops.get(k, 0) for k in ("read", "list", "write", "delete")}


def asked(f):
    """`f()`'s answer, the bucket's requests while it ran, and its seconds."""
    before, t0 = sim(), time.perf_counter()
    out = f()
    took, after = time.perf_counter() - t0, sim()
    return out, {k: after[k] - before[k] for k in after}, took


def row(system, what, requests, secs, **more):
    r = {"system": system, "what": what, "requests": requests, "total": round(sum(requests.values()), 2), "ms": round(secs * 1e3, 1), **more}
    rows.append(r)
    extra = "".join(f", {k} {v}" for k, v in more.items())
    print(f"{system:22} {what:24} {r['total']:7} requests ({', '.join(f'{k} {v}' for k, v in requests.items())}) {r['ms']:9.1f} ms{extra}", flush=True)


def per(requests, n):
    return {k: round(v / n, 2) for k, v in requests.items()}


def idle(system, secs=10):
    _, req, took = asked(lambda: time.sleep(secs))
    row(system, "idle, a second", per(req, took), 1.0)


# --- Pondra -----------------------------------------------------------------------------------------------------------

class Node:
    def __init__(self, lake, port):
        self.lake, self.port, self.p = lake, port, None

    def start(self):
        log = open(os.path.join(WORK, f"node-{self.port}-{len(procs)}.log"), "w")
        # (an SSD tier of its own, so a cold start is cold: `cold` empties it)
        self.cache = os.path.join(WORK, f"cache-{self.port}")
        self.p = subprocess.Popen([A.bin, "serve", "--lake", self.lake, "--addr", f"127.0.0.1:{self.port}", "--cache-dir", self.cache,
                                   "--pg", f"127.0.0.1:{self.port + 100}", "--admin-token", ADMIN_TOKEN], env=ENV, stdout=subprocess.DEVNULL, stderr=log)
        procs.append(self.p)
        for _ in range(6000):
            try:
                http(self.port, "/stats", timeout=2, headers=AUTH)
                return self
            except Exception:
                if self.p.poll() is not None:
                    raise RuntimeError("the node stopped: " + open(log.name).read()[-800:])
                time.sleep(0.02)
        raise RuntimeError("the node didn't start: " + open(log.name).read()[-800:])

    def sql(self, q):
        return json.loads(http(self.port, "/sql", q, headers=AUTH) or b"[]")

    def stop(self):
        if self.p and self.p.poll() is None:
            self.p.terminate()
            try:
                self.p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()

    def cold(self):
        """Stopped, and started again with nothing on its SSD tier: what it reads, it reads from the bucket."""
        self.stop()
        shutil.rmtree(self.cache, ignore_errors=True)
        return self.start()


def explained(node, q):
    """A query run through EXPLAIN ANALYZE: its own bucket requests, as the node counted them."""
    for r in node.sql("EXPLAIN ANALYZE " + q):
        if r.get("plan_type") == "Bucket requests":
            return r["plan"]
    return None


def pctl(xs, p):
    """The p-th percentile of `xs` (seconds), in milliseconds."""
    return round(statistics.quantiles(xs, n=100)[p - 1] * 1e3, 2)


def pondra_writers(port, writers, per):
    """`writers` sessions at once, each its own Postgres connection doing `per` one-row transactions; each commit's seconds,
    from its INSERT to the commit's return."""
    import psycopg

    def run(w):
        times = []
        with psycopg.connect(f"host=127.0.0.1 port={port} user=admin password={ADMIN_TOKEN} dbname=lake", autocommit=False) as conn:
            for i in range(per):
                t0 = time.perf_counter()
                conn.execute("INSERT INTO w VALUES (%s, %s)", (w * 1_000_000 + i, f"writer {w} row {i}"))
                conn.commit()
                times.append(time.perf_counter() - t0)
        return times

    with ThreadPoolExecutor(max_workers=writers) as ex:
        return [t for ts in ex.map(run, range(writers)) for t in ts]


def pondra(nodes):
    system = f"pondra, {nodes} node{'s' if nodes > 1 else ''}"
    lake = f"s3://lake/pondra-{nodes}"
    ports = [NP + i for i in range(nodes)]
    leader = Node(lake, ports[0])
    _, req, took = asked(leader.start)
    row(system, "make the lake", req, took)
    followers = [Node(lake, p).start() for p in ports[1:]]
    for f in followers:  # (each knows the leader before anything is sent)
        while len(json.loads(http(f.port, "/stats", headers=AUTH)).get("nodes", ())) < nodes:
            time.sleep(0.2)
    leader.sql("CREATE TABLE t (id BIGINT, k BIGINT, v DOUBLE)")
    _, req, took = asked(lambda: (leader.sql(f"INSERT INTO t SELECT value, value % 1000, random() FROM range(0, {A.rows})"), http(leader.port, "/tier", "", headers=AUTH)))
    row(system, f"load {A.rows:,} rows, tiered", req, took)
    time.sleep(2)
    idle(system)
    at = followers[0] if followers else leader
    # commits, one after another (to a follower on three nodes: it hands them to the leader)
    leader.sql("CREATE TABLE c (id BIGINT, v TEXT)")
    times = []
    def commits():
        for i in range(A.commits):
            t0 = time.perf_counter()
            at.sql(f"INSERT INTO c VALUES ({i}, 'row {i}')")
            times.append(time.perf_counter() - t0)
    _, req, took = asked(commits)
    row(system, "commit, one row", per(req, A.commits), took / A.commits, p50_ms=pctl(times, 50), p99_ms=pctl(times, 99))
    if A.writers:
        leader.sql("CREATE TABLE w (id BIGINT, v TEXT)")
        n = A.writers * A.per_writer
        wt, req, took = asked(lambda: pondra_writers(at.port + 100, A.writers, A.per_writer))
        count = at.sql("SELECT count(*) AS n FROM w")[0]["n"]
        if count != n:
            raise RuntimeError(f"{system}: {count} rows in w, {n} committed")
        row(system, f"commit, {A.writers} writers", per(req, n), took / n, per_sec=round(n / took, 1), p50_ms=pctl(wt, 50), p99_ms=pctl(wt, 99))
    # a new process (the leader on one node, a follower on three): its start, its first query, each query cold and warm
    _, req, took = asked(at.cold)
    row(system, "start a node", req, took)
    for name, q in QUERIES.items():
        if name != "count":
            at.cold()
        own, req, took = asked(lambda: explained(at, q))
        row(system, "open, cold: count(*)" if name == "count" else f"query, cold: {name}", req, took, own=own)
        own, req, took = asked(lambda: explained(at, q))
        row(system, f"query, warm: {name}", req, took, own=own)
    # (a new process after the commits: the count over `c`, which the commits made; a commit from a new process is
    # counted by another tool, since no node runs for it: a node's start is its own row)
    at.cold()
    own, req, took = asked(lambda: explained(at, "SELECT count(*) AS n FROM c"))
    row(system, "open, cold: count(*) after the commits", req, took, own=own)
    for n in [leader, *followers]:
        n.stop()


# --- DuckLake ---------------------------------------------------------------------------------------------------------

DUCK = r'''
import duckdb, json, sys, time
catalog, data, port, steps = sys.argv[1], sys.argv[2], sys.argv[3], json.loads(sys.argv[4])
c = duckdb.connect()
out = []
def stats():
    import urllib.request
    return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{port}/__sim/stats").read())["ops"]
c.execute("LOAD ducklake; LOAD httpfs")
c.execute(f"CREATE SECRET s (TYPE s3, KEY_ID 'k', SECRET 's', REGION 'us-east-1', ENDPOINT '127.0.0.1:{port}', URL_STYLE 'path', USE_SSL false)")
for what, sql, times in steps:
    before, t0, each = stats(), time.perf_counter(), []
    for i in range(times):
        t1 = time.perf_counter()
        c.execute(sql.replace("{i}", str(i)).replace("{catalog}", catalog).replace("{data}", data)).fetchall()
        each.append(time.perf_counter() - t1)
    after = stats()
    out.append({"what": what, "secs": time.perf_counter() - t0, "each": each, "requests": {k: after.get(k, 0) - before.get(k, 0) for k in ("read", "list", "write", "delete")}})
print(json.dumps(out))
'''


def duck(catalog, data, steps):
    """`steps` ([what, sql, times]) in a new DuckDB process: each one's bucket requests and times."""
    r = subprocess.run([sys.executable, "-c", DUCK, catalog, data, str(SP), json.dumps(steps)], capture_output=True, text=True, timeout=3600)
    if r.returncode:
        raise RuntimeError(r.stderr[-2000:])
    return json.loads(r.stdout)


WRITERS = r'''
import duckdb, json, sys, time, urllib.request
from concurrent.futures import ThreadPoolExecutor
catalog, data, port, writers, per = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
c = duckdb.connect()
def stats():
    return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{port}/__sim/stats").read())["ops"]
c.execute("LOAD ducklake; LOAD httpfs")
c.execute(f"CREATE SECRET s (TYPE s3, KEY_ID 'k', SECRET 's', REGION 'us-east-1', ENDPOINT '127.0.0.1:{port}', URL_STYLE 'path', USE_SSL false)")
c.execute(f"ATTACH 'ducklake:{catalog}' AS dl (DATA_PATH '{data}')")
c.execute("CREATE TABLE dl.w (id BIGINT, v VARCHAR)")
retries = [0]
def writer(w):
    """One session (a cursor of the same database): `per` transactions, each retried on a conflict (up to 50 times)."""
    cur, times = c.cursor(), []
    for i in range(per):
        t0 = time.perf_counter()
        for attempt in range(51):
            try:
                cur.execute("BEGIN")
                cur.execute(f"INSERT INTO dl.w VALUES ({w * 1_000_000 + i}, 'writer {w} row {i}')")
                cur.execute("COMMIT")
                break
            except duckdb.Error as e:
                try:
                    cur.execute("ROLLBACK")
                except duckdb.Error:
                    pass
                if "onflict" not in str(e) or attempt == 50:
                    raise
                retries[0] += 1
        times.append(time.perf_counter() - t0)
    cur.close()
    return times
before, t0 = stats(), time.perf_counter()
with ThreadPoolExecutor(max_workers=writers) as ex:
    each = [t for ts in ex.map(writer, range(writers)) for t in ts]
secs, after = time.perf_counter() - t0, stats()
print(json.dumps({"secs": secs, "each": each, "retries": retries[0], "requests": {k: after.get(k, 0) - before.get(k, 0) for k in ("read", "list", "write", "delete")}}))
'''


def duck_writers(catalog, data, writers, per):
    """`writers` sessions in one new DuckDB process (WRITERS): the commits' seconds, retries and the bucket's requests."""
    r = subprocess.run([sys.executable, "-c", WRITERS, catalog, data, str(SP), str(writers), str(per)], capture_output=True, text=True, timeout=3600)
    if r.returncode:
        raise RuntimeError(r.stderr.strip())
    return json.loads(r.stdout)


def postgres():
    """A Postgres server for DuckLake's catalog, as a user of its own (it won't run as root): its connection string."""
    bins = sorted(glob.glob("/usr/lib/postgresql/*/bin"))
    if not bins:
        raise RuntimeError("no Postgres server (initdb, pg_ctl) for DuckLake's Postgres catalog")
    user = "pondra_bench"
    try:
        pwd.getpwnam(user)
    except KeyError:
        subprocess.run(["useradd", "-M", user], check=True)
    data = os.path.join(WORK, "pg")
    os.makedirs(data)
    shutil.chown(WORK, user)
    shutil.chown(data, user)
    as_user = ["runuser", "-u", user, "--"]
    subprocess.run([*as_user, f"{bins[-1]}/initdb", "-D", data, "-A", "trust", "-U", user], check=True, capture_output=True)
    subprocess.run([*as_user, f"{bins[-1]}/pg_ctl", "-D", data, "-o", f"-p {PG} -k {data} -c fsync=on", "-l", os.path.join(data, "log"), "-w", "start"], check=True, capture_output=True)
    procs.append(subprocess.Popen(["sleep", "infinity"]))  # (a marker: the server is stopped below)
    subprocess.run(["psql", "-h", data, "-p", str(PG), "-U", user, "-d", "postgres", "-c", "CREATE DATABASE dl"], check=True, capture_output=True)
    return f"postgres:dbname=dl host={data} port={PG} user={user}", lambda: subprocess.run([*as_user, f"{bins[-1]}/pg_ctl", "-D", data, "-m", "fast", "stop"], capture_output=True)


FOOTNOTE = """DuckLake's catalog (Postgres or SQLite) and Iceberg's (a SQLite file) are outside the bucket: what they are asked isn't
counted. DuckLake keeps commits of a few rows in that catalog, so they write no file. Pondra, Delta, Paimon and Lance commit in the bucket.
Every library runs at its defaults, and the bench compacts nothing. pyiceberg and pypaimon write each file, however small, as a multipart
upload: three requests, where another client's one PUT is one. Hudi isn't run: its Python package only reads."""


def ducklake(kind):
    system = f"ducklake, {kind} catalog"
    stop = None
    if kind == "postgres":
        catalog, stop = postgres()
    else:
        catalog = f"sqlite:{os.path.join(WORK, 'dl.sqlite')}"
    data = f"s3://lake/ducklake-{kind}/"
    attach = "ATTACH 'ducklake:{catalog}' AS dl (DATA_PATH '{data}')"
    try:
        made = duck(catalog, data, [["make the lake", attach, 1], ["create", "CREATE TABLE dl.t (id BIGINT, k BIGINT, v DOUBLE)", 1],
                                    ["load", f"INSERT INTO dl.t SELECT range, range % 1000, random() FROM range({A.rows})", 1],
                                    ["create c", "CREATE TABLE dl.c (id BIGINT, v VARCHAR)", 1],
                                    ["commit, one row", "INSERT INTO dl.c VALUES ({i}, 'row {i}')", A.commits]])
        row(system, "make the lake", made[0]["requests"], made[0]["secs"])
        row(system, f"load {A.rows:,} rows", made[2]["requests"], made[2]["secs"])
        each = made[4]["each"]
        row(system, "commit, one row", per(made[4]["requests"], A.commits), made[4]["secs"] / A.commits, p50_ms=pctl(each, 50), p99_ms=pctl(each, 99))
        if A.writers:
            n, what = A.writers * A.per_writer, f"commit, {A.writers} writers"
            try:
                w = duck_writers(catalog, data, A.writers, A.per_writer)
                row(system, what, per(w["requests"], n), w["secs"] / n, per_sec=round(n / w["secs"], 1), p50_ms=pctl(w["each"], 50), p99_ms=pctl(w["each"], 99), retries=w["retries"])
            except RuntimeError as e:
                row(system, what, {}, 0, error=str(e).splitlines()[-1][:300])
        steps = [["open, cold: count(*)", attach, 1]]
        ran = duck(catalog, data, steps + [["open, cold: count(*)", "SELECT count(*) FROM dl.t", 1]])
        row(system, "open, cold: count(*)", {k: ran[0]["requests"][k] + ran[1]["requests"][k] for k in ran[0]["requests"]}, ran[0]["secs"] + ran[1]["secs"])
        after = duck(catalog, data, [["attach", attach, 1], ["after the commits", "SELECT count(*) FROM dl.c", 1]])
        row(system, "open, cold: count(*) after the commits", {k: after[0]["requests"][k] + after[1]["requests"][k] for k in after[0]["requests"]},
            after[0]["secs"] + after[1]["secs"])
        new = [duck(catalog, data, [["attach", attach, 1], ["commit", f"INSERT INTO dl.c VALUES ({1_000_000 + j}, 'new {j}')", 1]]) for j in range(bench_formats.NEW_PROCESSES)]
        secs = [r[0]["secs"] + r[1]["secs"] for r in new]
        total = {k: sum(r[0]["requests"][k] + r[1]["requests"][k] for r in new) for k in new[0][0]["requests"]}
        row(system, "commit, one row, a new process each", per(total, len(new)), sum(secs) / len(new), p50_ms=pctl(secs, 50), p99_ms=pctl(secs, 99))
        for name, sql in QUERIES.items():
            sql = sql.replace("FROM t", "FROM dl.t")
            ran = duck(catalog, data, [["attach", attach, 1], ["cold", sql, 1], ["warm", sql, 1]])
            if name != "count":  # (the cold query counts its ATTACH, as the open row does)
                row(system, f"query, cold: {name}", {k: ran[0]["requests"][k] + ran[1]["requests"][k] for k in ran[0]["requests"]},
                    ran[0]["secs"] + ran[1]["secs"])
            row(system, f"query, warm: {name}", ran[2]["requests"], ran[2]["secs"])
    finally:
        if stop:
            stop()


def main():
    sim_args = [sys.executable, os.path.join(HERE, "sim_r2.py"), "--port", str(SP)] + (["--zero"] if A.latency == "zero" else [])
    procs.append(subprocess.Popen(sim_args, stdout=subprocess.DEVNULL, stderr=open(os.path.join(WORK, "sim.log"), "w")))
    for _ in range(600):
        try:
            sim()
            break
        except Exception:
            time.sleep(0.1)
    req = urllib.request.Request(f"http://127.0.0.1:{SP}/lake", method="PUT")
    urllib.request.urlopen(req).read()
    print(f"bucket at 127.0.0.1:{SP}, latency {A.latency}; {A.rows:,} rows, {A.commits} commits; work in {WORK}", flush=True)
    if A.only in (None, "pondra"):
        for nodes in (1, 3):
            pondra(nodes)
    if A.only in (None, "ducklake"):
        for kind in ("postgres", "sqlite"):
            ducklake(kind)
    bench = types.SimpleNamespace(port=SP, rows=A.rows, commits=A.commits, queries=QUERIES, row=row, per=per, pctl=pctl)
    for name in bench_formats.FORMATS:
        if A.only not in (None, name):
            continue
        skipped = bench_formats.missing(name)
        if skipped:
            print(skipped, flush=True)
        else:
            bench_formats.formats(name, bench)
    print(FOOTNOTE, flush=True)
    if A.out:
        json.dump({"latency": A.latency, "rows_in_t": A.rows, "commits": A.commits, "rows": rows}, open(A.out, "w"), indent=1)


try:
    main()
finally:
    for p in procs:
        if p.poll() is None:
            p.kill()
