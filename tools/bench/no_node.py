#!/usr/bin/env python3
"""A lake with no node running: how long until the first answer, from each form, a new process each time.

  no_node.py --program NAME=PONDRA[,PYTHON] [--program …] [--runs 5] [--out no-node.json]

PONDRA is a program, PYTHON an interpreter that has its wheel installed (left out: no library rows). The bucket is
PONDRA_BUCKET, with AWS_ENDPOINT and the AWS_* keys (a real one, or `sim_r2.py`), everything under nonode/<id>/ (the workflow
deletes it). Each program makes its own lake with a server that is then stopped: 20,000 rows to read, a small table to write
to. Then, `--runs` times, the programs one after another so that both see the same network: a read (`count(*)`, `sum`) and a
one-row INSERT by `pondra sql`, by the library and by a server's first statement, and a read by a read-only server. Each
starts with empty caches, after one round that isn't counted (the programs' own files are read from the disk in it). A time is from the process's start until the answer is there; the numbers are medians, with the
fastest and the slowest beside them. The bucket's own round trips are timed too, and DuckDB reading the same rows from one
Parquet file in the bucket, which needs no catalog.
"""
import argparse, json, os, re, shutil, statistics, subprocess, sys, tempfile, time, urllib.error, urllib.request, uuid

READ = "SELECT count(*) AS n, sum(x) AS s FROM t"
WRITE = "INSERT INTO u VALUES (100, 'x')"
ROWS = "SELECT i AS id, i % 97 AS x, 'name ' || i AS s FROM generate_series(1, 20000) g(i)"
SUM = str(sum(i % 97 for i in range(1, 20001)))
LIBRARY = """import sys, time, pondra
db = pondra.connect(sys.argv[1])
r = db.sql(sys.argv[2])
print(r.rows() if hasattr(r, "rows") else r, "ANSWERED", time.time(), flush=True)
db.close()
"""
DUCKDB = """import os, sys, time, duckdb
con = duckdb.connect()
e = os.environ
con.execute(f"CREATE SECRET (TYPE s3, KEY_ID '{e['AWS_ACCESS_KEY_ID']}', SECRET '{e['AWS_SECRET_ACCESS_KEY']}', ENDPOINT '{e['AWS_ENDPOINT'].split('//')[1]}', "
            f"URL_STYLE 'path', USE_SSL {str(e['AWS_ENDPOINT'].startswith('https')).lower()}, REGION 'auto')")
print(con.execute(sys.argv[1]).fetchall(), "ANSWERED", time.time(), flush=True)
"""


class Program:
    def __init__(self, given, folder):
        self.name, _, paths = given.partition("=")
        self.bin, _, self.python = paths.partition(",")
        self.lake = f"{folder}/{self.name}"


def empty():
    """The caches a process leaves in the temporary folder, gone: the next one starts as on a new machine."""
    shutil.rmtree(ENV["TMPDIR"], ignore_errors=True)
    os.makedirs(ENV["TMPDIR"])


def process(*args):
    """Runs it to its end: when it answered (as it says, or as it ended), and what it printed."""
    r = subprocess.run(args, env=ENV, capture_output=True, text=True)
    if r.returncode:
        sys.exit(f"{args[1:]}: {(r.stdout + r.stderr)[-1500:]}")
    said = re.search(r"ANSWERED ([\d.]+)", r.stdout)
    return (float(said[1]) if said else time.time()), r.stdout


class Server:
    def __init__(self, p, *more):
        PORT[0] += 1
        self.port, self.log = PORT[0], open(f"{WORK}/{PORT[0]}.log", "w+")
        self.p = subprocess.Popen([p.bin, "serve", "--lake", p.lake, "--addr", f"127.0.0.1:{self.port}", *more], env=ENV, stdout=self.log, stderr=subprocess.STDOUT)

    def sql(self, q):
        """The statement's answer, asked again every 5 ms while the server isn't there or says it isn't ready."""
        until = time.time() + 120
        while time.time() < until and self.p.poll() is None:
            try:
                return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{self.port}/sql?format=csv", data=q.encode()), timeout=120).read().decode()
            except urllib.error.HTTPError as e:
                if e.code != 503:
                    sys.exit(e.read().decode())
            except (ConnectionError, urllib.error.URLError):
                pass
            time.sleep(0.005)
        self.log.seek(0)
        sys.exit(f"no answer from {self.port}: {self.log.read()[-1500:]}")

    def stop(self):
        self.p.terminate()
        self.p.wait()


def first(p, q, *more):
    """A new server's first statement."""
    s = Server(p, *more)
    said = s.sql(q)
    at = time.time()
    s.stop()
    return at, said


FORMS = {
    "pondra sql, read": lambda p: process(p.bin, "sql", "--lake", p.lake, "--format", "csv", READ),
    "pondra sql, one-row INSERT": lambda p: process(p.bin, "sql", "--lake", p.lake, WRITE),
    "library, read": lambda p: p.python and process(p.python, "-c", LIBRARY, p.lake, READ),
    "library, one-row INSERT": lambda p: p.python and process(p.python, "-c", LIBRARY, p.lake, WRITE),
    "server, first read": lambda p: first(p, READ),
    "server, first one-row INSERT": lambda p: first(p, WRITE),
    "read-only server, first read": lambda p: first(p, READ, "--reader"),
}


def bucket(s3, name, folder, runs):
    """The bucket's own round trips, in ms, on one connection that is open already."""
    out, key = {}, f"{folder}/ping"
    for op, call in {"write": lambda i: s3.put_object(Bucket=name, Key=f"{key}/{i}", Body=b"x" * 1000), "read": lambda i: s3.get_object(Bucket=name, Key=f"{key}/{i}")["Body"].read(),
                     "list": lambda i: s3.list_objects_v2(Bucket=name, Prefix=key)}.items():
        times = []
        for i in range(runs + 1):
            t = time.time()
            call(i)
            times.append((time.time() - t) * 1000)
        out[op] = round(statistics.median(times[1:]))  # (the first one also opened the connection)
    return out


ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
ap.add_argument("--program", action="append", required=True)
ap.add_argument("--runs", type=int, default=5)
ap.add_argument("--out", default="no-node.json")
A = ap.parse_args()
WORK = tempfile.mkdtemp(prefix="pondra-nonode-")
ENV, PORT = dict(os.environ, TMPDIR=f"{WORK}/tmp"), [21000]
os.makedirs(ENV["TMPDIR"])

import boto3

s3 = boto3.client("s3", endpoint_url=os.environ["AWS_ENDPOINT"])
name, folder = os.environ["PONDRA_BUCKET"], f"nonode/{uuid.uuid4().hex[:8]}"
out = {"runs": A.runs, "bucket_ms": bucket(s3, name, folder, 15), "first_answer_s": {}}
print("the bucket's round trips, ms:", out["bucket_ms"], flush=True)
programs = [Program(g, f"s3://{name}/{folder}") for g in A.program]
for p in programs:
    s = Server(p)
    s.sql(f"CREATE TABLE t AS {ROWS}")
    s.sql("CREATE TABLE u (a INT, b TEXT)")
    s.sql("INSERT INTO u VALUES (0, 'v')")
    time.sleep(6)
    s.stop()
file = f"s3://{name}/{folder}/t.parquet"
process(programs[-1].bin, "sql", "--lake", ":memory:", f"COPY ({ROWS}) TO '{file}'")
rows = {f"{form}, {p.name}": (lambda run=run, p=p: run(p)) for form, run in FORMS.items() for p in programs}
rows["DuckDB, the same rows in one Parquet file"] = lambda: process(sys.executable, "-c", DUCKDB, READ.replace("FROM t", f"FROM '{file}'"))
times, inserts = {row: [] for row in rows}, {p.name: 1 for p in programs}
for i in range(A.runs + 1):
    for row, run in rows.items():
        empty()
        t = time.time()
        got = run()
        if got:
            at, said = got
            if "INSERT" not in row and SUM not in said:
                sys.exit(f"{row}: a wrong answer: {said[-300:]}")
            if "INSERT" in row:
                inserts[row.rsplit(", ")[-1]] += 1
            if i:
                times[row].append(at - t)
for row, ts in times.items():
    if ts:
        out["first_answer_s"][row] = {"median": round(statistics.median(ts), 3), "fastest": round(min(ts), 3), "slowest": round(max(ts), 3)}
        print(f"{row:48} {statistics.median(ts):6.2f} s   ({min(ts):.2f} to {max(ts):.2f})", flush=True)
# (nothing was lost on the way: every INSERT's row is there)
for p in programs:
    _, said = process(p.bin, "sql", "--lake", p.lake, "--format", "csv", "SELECT count(*) AS n FROM u")
    if said.split()[1] != str(inserts[p.name]):
        sys.exit(f"{p.name}: {said.split()[1]} rows in u, not {inserts[p.name]}")
with open(A.out, "w") as f:
    json.dump(out, f, indent=1)
shutil.rmtree(WORK, ignore_errors=True)
