#!/usr/bin/env python3
"""The catalog's measure (his 12-02 pick: measure, fix in place, then decide): the bucket requests a lake's work makes,
and its time, Pondra beside DuckLake with a Postgres catalog and with a SQLite one, on one machine and one simulated
bucket (`sim_r2.py`, which counts requests as a bucket bills them: reads with HEADs, lists, writes, deletes).

Rows, each with its requests by kind and its time:

- **open, cold**: a new process opens the lake and answers `SELECT count(*) FROM t`.
- **query, cold / warm**: three queries over `t` (`--rows` rows in files), each first in a new process with nothing in
  its caches (a Pondra node's SSD tier emptied; DuckDB's cache is in memory), then again.
- **commit**: `--commits` single-row INSERTs one after another: requests a commit, and its latency p50 and p99.
- **idle**: what the lake asks of the bucket a second when nothing is sent (Pondra's terms, marks and history; DuckLake
  none), so the rows above can be read without it.

Pondra runs on one node and on three (a leader and two followers, the commits and queries sent to a follower). Its
statements' own requests (`pondra.history`'s `object_*`, EXPLAIN ANALYZE's `Bucket requests`: `requests.rs`) are beside
the bucket's count, which has the node's own work too: a commit's log write is the node's, one for many commits.

  catalog_bench.py [--bin target/release/pondra] [--rows 1000000] [--commits 200] [--latency zero|r2] [--port 9681]
                   [--only pondra|ducklake] [--out result.json]

`--latency r2` gives each request R2's published latency (`sim_r2.py`'s defaults: a PUT's p50 197 ms, a GET's 100 ms),
so times read as on a far bucket; `zero` (the default) gives the requests alone, and times as on a near one.
Needs `pip install duckdb moto[server]` and a Postgres 16 server (`initdb`, `pg_ctl`) for DuckLake's Postgres catalog.
"""
import argparse, glob, json, os, pwd, shutil, statistics, subprocess, sys, tempfile, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ap = argparse.ArgumentParser()
ap.add_argument("--bin", default=os.path.join(HERE, "..", "target", "release", "pondra"))
ap.add_argument("--rows", type=int, default=1_000_000)
ap.add_argument("--commits", type=int, default=200)
ap.add_argument("--latency", choices=["zero", "r2"], default="zero")
ap.add_argument("--port", type=int, default=9681)
ap.add_argument("--only", choices=["pondra", "ducklake"])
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


def http(port, path, body=None, timeout=600):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=body.encode() if isinstance(body, str) else body, method="POST" if body is not None else "GET")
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
    r = {"system": system, "what": what, "requests": requests, "total": sum(requests.values()), "ms": round(secs * 1e3, 1), **more}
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
        self.p = subprocess.Popen([A.bin, "serve", "--lake", self.lake, "--addr", f"127.0.0.1:{self.port}", "--cache-dir", self.cache], env=ENV, stdout=subprocess.DEVNULL, stderr=log)
        procs.append(self.p)
        for _ in range(6000):
            try:
                http(self.port, "/stats", timeout=2)
                return self
            except Exception:
                if self.p.poll() is not None:
                    raise RuntimeError("the node stopped: " + open(log.name).read()[-800:])
                time.sleep(0.02)
        raise RuntimeError("the node didn't start: " + open(log.name).read()[-800:])

    def sql(self, q):
        return json.loads(http(self.port, "/sql", q) or b"[]")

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


def pondra(nodes):
    system = f"pondra, {nodes} node{'s' if nodes > 1 else ''}"
    lake = f"s3://lake/pondra-{nodes}"
    ports = [NP + i for i in range(nodes)]
    leader = Node(lake, ports[0])
    _, req, took = asked(leader.start)
    row(system, "make the lake", req, took)
    followers = [Node(lake, p).start() for p in ports[1:]]
    for f in followers:  # (each knows the leader before anything is sent)
        while len(json.loads(http(f.port, "/stats")).get("nodes", ())) < nodes:
            time.sleep(0.2)
    leader.sql("CREATE TABLE t (id BIGINT, k BIGINT, v DOUBLE)")
    _, req, took = asked(lambda: (leader.sql(f"INSERT INTO t SELECT value, value % 1000, random() FROM range(0, {A.rows})"), http(leader.port, "/tier", "")))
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
    q = lambda p: round(statistics.quantiles(times, n=100)[p - 1] * 1e3, 2)
    row(system, "commit, one row", per(req, A.commits), took / A.commits, p50_ms=q(50), p99_ms=q(99))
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
        q = lambda p: round(statistics.quantiles(each, n=100)[p - 1] * 1e3, 2)
        row(system, "commit, one row", per(made[4]["requests"], A.commits), made[4]["secs"] / A.commits, p50_ms=q(50), p99_ms=q(99))
        steps = [["open, cold: count(*)", attach, 1]]
        ran = duck(catalog, data, steps + [["open, cold: count(*)", "SELECT count(*) FROM dl.t", 1]])
        row(system, "open, cold: count(*)", {k: ran[0]["requests"][k] + ran[1]["requests"][k] for k in ran[0]["requests"]}, ran[0]["secs"] + ran[1]["secs"])
        for name, sql in QUERIES.items():
            sql = sql.replace("FROM t", "FROM dl.t")
            ran = duck(catalog, data, [["attach", attach, 1], ["cold", sql, 1], ["warm", sql, 1]])
            if name != "count":
                row(system, f"query, cold: {name}", ran[1]["requests"], ran[1]["secs"])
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
    if A.only != "ducklake":
        for nodes in (1, 3):
            pondra(nodes)
    if A.only != "pondra":
        for kind in ("postgres", "sqlite"):
            ducklake(kind)
    if A.out:
        json.dump({"latency": A.latency, "rows_in_t": A.rows, "commits": A.commits, "rows": rows}, open(A.out, "w"), indent=1)


try:
    main()
finally:
    for p in procs:
        if p.poll() is None:
            p.kill()
