#!/usr/bin/env python3
"""What one dbt model costs on Pondra, Postgres 16 and DuckDB, and what 30 days of incremental runs write.

  dbt_models.py [--models 150,480] [--engines pondra,postgres,duckdb] [--days 30] [--quick]
                [--big-rows 1000000] [--out DIR] [--work DIR] [--keep] [--port 19000]

Part 1 generates a dbt project of N tiny models (40% views, 30% tables, 15% incremental delete+insert,
15% incremental merge; the views and tables form a DAG a few levels deep, rooted at a 200-row source) and
one table of --big-rows rows, and runs `dbt run` once per engine and N against a fresh lake or database.
Reported: the build's wall time, each model's execution_time from run_results.json (median, p90), models per
second, every statement dbt sent with its time (Pondra: `pondra.history`; Postgres: its log at
log_min_duration_statement=0), and the top 15 statement shapes by Pondra's total time with both medians.

Part 2 (upkeep) runs the incremental models of the smallest N over --days simulated days: each day inserts
that day's orders into the source, then runs only the incremental models, once incrementally (`dbt run`) and
once as a full rebuild (`dbt run --full-refresh`), each from the same starting data. Reported: bytes each
day: the lake directory's growth on Pondra, pg_database_size on Postgres, the file's size on DuckDB.

Needs: a Python with dbt-core, dbt-postgres, dbt-duckdb, dbt-pondra and psycopg (run the script with that
Python). dbt is `PONDRA_DBT`, else `dbt` next to that Python, else on PATH. Pondra is `PONDRA_BIN`
(default target/release/pondra). Postgres 16's binaries are `PONDRA_PG_BIN` (default
/usr/lib/postgresql/16/bin); initdb runs as user `claude` when this is root. Ports: base .. base+20.
"""
import argparse, collections, contextlib, datetime as dt, json, math, os, pwd, random, re, shutil, statistics, subprocess, sys, tempfile, time, urllib.request

import duckdb
import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))
PONDRA_BIN = os.environ.get("PONDRA_BIN", os.path.join(HERE, "..", "..", "target", "release", "pondra"))
PG_BIN = os.environ.get("PONDRA_PG_BIN", "/usr/lib/postgresql/16/bin")
DBT = os.environ.get("PONDRA_DBT") or (os.path.join(os.path.dirname(sys.executable), "dbt")
                                       if os.path.exists(os.path.join(os.path.dirname(sys.executable), "dbt")) else shutil.which("dbt") or "dbt")
PASSWORD = "x"  # (a node without tokens takes any; Postgres here is trust)
KINDS = ["view"] * 8 + ["table"] * 6 + ["delete+insert"] * 3 + ["merge"] * 3  # 40% views, 30% tables, 15% + 15% incremental
CUSTOMERS, NUMS, ORDERS_START, ORDERS_PER_DAY = 200, 1000, 20000, 2000
SRC_DDL = ["CREATE SCHEMA src", "CREATE TABLE src.customers (id BIGINT, tier BIGINT)",
           "CREATE TABLE src.orders (id BIGINT, customer_id BIGINT, amount BIGINT, day BIGINT)", "CREATE TABLE src.nums (i BIGINT)"]
SOURCES_YML = """version: 2
sources:
  - name: src
    schema: src
    tables:
      - name: customers
      - name: orders
      - name: nums
"""
INCREMENTAL = ["--select", "config.materialized:incremental"]


# ---------------------------------------------------------------- the project

def model_files(n, big_rows):
    """{file name: (kind, SQL)} for n tiny models and the big table. Every model returns 12 rows (bucket 0..11),
    the views and tables read the source or an earlier view/table; the incremental ones read the orders by day."""
    files, flat = {}, []
    for i in range(n):
        kind, name, k = KINDS[i % len(KINDS)], f"m{i:03d}", i % 7 + 1
        if kind in ("view", "table"):
            if len(flat) < 8:
                body = ("select cast(id %% 12 as bigint) as bucket, cast(sum(id) + %d as bigint) as total, cast(count(*) as bigint) as n\n"
                        "from {{ source('src', 'customers') }}\nwhere tier >= %d\ngroup by id %% 12") % (k, k % 3)
            else:
                body = "select bucket, total + %d as total, n from {{ ref('%s') }}" % (k, flat[(len(flat) - 8) // 3])
            flat.append(name)
            sql = "{{ config(materialized='%s') }}\n%s\n" % (kind, body)
        else:
            sql = ("{{ config(materialized='incremental', incremental_strategy='%s', unique_key='key') }}\n"
                   "select cast(day * 100 + bucket as bigint) as key, day, bucket, total, n from (\n"
                   "  select day, bucket, cast(sum(amount) + %d as bigint) as total, cast(count(*) as bigint) as n from (\n"
                   "    select day, amount, cast(id %% 12 as bigint) as bucket from {{ source('src', 'orders') }}\n"
                   "    {%% if is_incremental() %%} where day >= (select max(day) from {{ this }}) {%% endif %%}\n"
                   "  ) x group by day, bucket\n) y\n") % (kind, k)
        files[f"{name}.sql"] = (kind, sql)
    files["big_table.sql"] = ("table", "{{ config(materialized='table') }}\n"
                              "select cast(a.i * 1000 + b.i as bigint) as id, cast((a.i * 1000 + b.i) %% 12 as bigint) as bucket, cast((a.i + b.i) %% 97 as bigint) as v\n"
                              "from {{ source('src', 'nums') }} a cross join {{ source('src', 'nums') }} b\nwhere a.i * 1000 + b.i < %d\n" % big_rows)
    return files


def project_dir(work, n, big_rows):
    """The dbt project for n models, written under work/proj-n (the same each time, so dbt's parse is kept)."""
    root = os.path.join(work, f"proj-{n}")
    os.makedirs(os.path.join(root, "models"), exist_ok=True)
    with open(os.path.join(root, "dbt_project.yml"), "w") as f:
        f.write("name: 'bench'\nversion: '1.0'\nconfig-version: 2\nprofile: 'bench'\nmodel-paths: ['models']\n")
    with open(os.path.join(root, "models", "sources.yml"), "w") as f:
        f.write(SOURCES_YML)
    files = model_files(n, big_rows)
    for name, (_, sql) in files.items():
        with open(os.path.join(root, "models", name), "w") as f:
            f.write(sql)
    return root, {name[:-4]: kind for name, (kind, _) in files.items()}


def write_profile(proj, eng):
    lines = ["bench:", f"  target: {eng.name}", "  outputs:", f"    {eng.name}:"]
    for k, v in {**eng.profile(), "schema": "analytics", "threads": 1}.items():
        lines.append(f"      {k}: {v}")
    with open(os.path.join(proj, "profiles.yml"), "w") as f:
        f.write("\n".join(lines) + "\n")


def dbt_run(work, proj, eng, tag, *extra):
    """One `dbt run` (its own process, one thread); the per-node results from its run_results.json."""
    target = os.path.join(work, "target", tag)
    results_path = os.path.join(target, "run_results.json")
    if os.path.exists(results_path):
        os.remove(results_path)  # (a run that dies before writing must not report the last one's)
    cmd = [DBT, "run", "--project-dir", proj, "--profiles-dir", proj, "--target", eng.name, "--target-path", target,
           "--log-path", os.path.join(work, "logs", tag), "--threads", "1", *extra]
    t0 = time.time()
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=7200)
    wall = time.time() - t0
    results = []
    if os.path.exists(results_path):
        for x in json.load(open(results_path))["results"]:
            results.append({"id": x["unique_id"], "status": x["status"], "secs": x.get("execution_time") or 0.0, "message": x.get("message") or ""})
    return {"ok": r.returncode == 0, "wall": wall, "results": results, "tail": "" if r.returncode == 0 else (r.stdout + r.stderr)[-1500:]}


# ---------------------------------------------------------------- the three engines

def dir_size(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass  # (a file a background job just removed)
    return total


class Pondra:
    """A node on a fresh lake, its Postgres port the dbt connection's; its history is the statements."""
    name, captures = "pondra", True

    def __init__(self, work, tag, base):
        self.lake = os.path.join(tempfile.mkdtemp(dir=work, prefix=f"{tag}-"), "lake")  # (the profile's dbname: the lake's folder name)
        self.http, self.pg = base + 10, base + 11
        self.log = os.path.join(work, f"{tag}.pondra.log")
        self.proc = None

    def start(self):
        self.proc = subprocess.Popen([PONDRA_BIN, "serve", "--dir", self.lake, "--addr", f"127.0.0.1:{self.http}", "--pg", f"127.0.0.1:{self.pg}"],
                                     stdout=subprocess.DEVNULL, stderr=open(self.log, "w"))
        deadline = time.time() + 120
        while time.time() < deadline:
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{self.http}/stats", timeout=2).read()
                return self
            except Exception:  # noqa: BLE001 (not up yet)
                time.sleep(0.2)
        raise RuntimeError(f"pondra did not start (see {self.log})")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                self.proc.kill()

    def profile(self):
        return {"type": "pondra", "host": "127.0.0.1", "port": self.pg, "user": "u", "password": PASSWORD, "dbname": "lake"}

    def connect(self):
        return psycopg.connect(f"host=127.0.0.1 port={self.pg} user=u password={PASSWORD} dbname=lake", autocommit=True)

    def run(self, stmts):
        with contextlib.closing(self.connect()) as c:
            for s in stmts:
                c.execute(s)

    def size(self, settle=False):
        if settle:
            time.sleep(1)  # (tiering writes files after the commit that asked for them)
        return dir_size(self.lake)

    def mark(self):
        return dt.datetime.now(dt.timezone.utc)

    def statements(self, since):
        """(ms, error, statement) of every statement a door was sent since `since`: pondra.history, written a
        second at a time, so this waits for the writer first."""
        time.sleep(2.5)
        with contextlib.closing(self.connect()) as c:
            rows = c.execute(f"SELECT ms, error, statement, outcome FROM pondra.history WHERE at >= TIMESTAMPTZ '{since.isoformat()}' ORDER BY at").fetchall()
        return [{"ms": float(ms or 0), "error": err or None, "sql": sql, "outcome": outcome} for ms, err, sql, outcome in rows]

    def stats(self):
        return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{self.http}/stats", timeout=10).read())


PG_LOG_LINE = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+ \S+ \[\d+\] LOG:  duration: ([\d.]+) ms  (?:statement|execute [^:]*): (.*)$")


def parse_pg_log(text):
    """(ms, statement) of each logged duration line; a statement's continuation lines start with a tab."""
    out, cur = [], None
    for line in text.split("\n"):
        m = PG_LOG_LINE.match(line)
        if m:
            if cur:
                out.append(cur)
            cur = {"ms": float(m.group(1)), "error": None, "sql": m.group(2), "outcome": "ok"}
        elif line.startswith("\t") and cur is not None:
            cur["sql"] += "\n" + line[1:]
        elif cur is not None:
            out.append(cur)
            cur = None
    if cur:
        out.append(cur)
    return out


class Postgres:
    """Postgres 16 on a cluster of its own, logging every statement's duration (log_min_duration_statement=0)."""
    name, captures = "postgres", True

    def __init__(self, work, tag, base):
        # (initdb runs as `claude` here, which can't reach a root-only scratch folder: the cluster is in the system temp dir)
        self.dir = tempfile.mkdtemp(prefix=f"dbt-models-pg-{tag}-")
        self.port = base + 20
        self.data, self.log = os.path.join(self.dir, "data"), os.path.join(self.dir, "log")

    def _owner(self, args):
        if os.geteuid() != 0:
            return args
        user = pwd.getpwnam("claude")  # (Postgres refuses to run as root)
        return ["setpriv", f"--reuid={user.pw_uid}", f"--regid={user.pw_gid}", "--clear-groups", *args]

    def start(self):
        if os.geteuid() == 0:
            shutil.chown(self.dir, "claude")
        r = subprocess.run(self._owner([f"{PG_BIN}/initdb", "-D", self.data, "-E", "UTF8", "-A", "trust", "-U", "postgres"]), capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError(f"initdb failed: {r.stderr[-600:]}")
        opts = f"-p {self.port} -k {self.dir} -c listen_addresses=127.0.0.1 -c log_min_duration_statement=0"
        r = subprocess.run(self._owner([f"{PG_BIN}/pg_ctl", "-D", self.data, "-o", opts, "-l", self.log, "-w", "start"]), capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError(f"pg_ctl start failed: {r.stdout[-300:]} {open(self.log).read()[-600:] if os.path.exists(self.log) else ''}")
        return self

    def stop(self):
        subprocess.run(self._owner([f"{PG_BIN}/pg_ctl", "-D", self.data, "-m", "immediate", "stop"]), capture_output=True)
        shutil.rmtree(self.dir, ignore_errors=True)

    def profile(self):
        return {"type": "postgres", "host": "127.0.0.1", "port": self.port, "user": "postgres", "password": PASSWORD, "dbname": "postgres"}

    def connect(self):
        return psycopg.connect(f"host=127.0.0.1 port={self.port} user=postgres password={PASSWORD} dbname=postgres", autocommit=True)

    def run(self, stmts):
        with contextlib.closing(self.connect()) as c:
            for s in stmts:
                c.execute(s)

    def size(self, settle=False):
        with contextlib.closing(self.connect()) as c:
            return c.execute("SELECT pg_database_size('postgres')").fetchone()[0]

    def mark(self):
        return os.path.getsize(self.log)

    def statements(self, since):
        with open(self.log, "rb") as f:
            f.seek(since)
            return parse_pg_log(f.read().decode("utf-8", "replace"))


class DuckDB:
    """A DuckDB file; its size is the file plus its write-ahead log after a checkpoint."""
    name, captures = "duckdb", False

    def __init__(self, work, tag, base):
        self.path = os.path.join(work, f"duck-{tag}.duckdb")

    def start(self):
        for p in (self.path, self.path + ".wal"):
            if os.path.exists(p):
                os.remove(p)
        return self

    def stop(self):
        pass

    def profile(self):
        return {"type": "duckdb", "path": self.path}

    def run(self, stmts):
        c = duckdb.connect(self.path)
        try:
            for s in stmts:
                c.execute(s)
        finally:
            c.close()

    def size(self, settle=False):
        """Bytes in use: the blocks DuckDB's header counts as used after a checkpoint. The file itself keeps free
        blocks it does not give back (a run's 11 MB came and went in it: file_size() alone reads that as no growth)."""
        c = duckdb.connect(self.path)
        try:
            c.execute("CHECKPOINT")
            _, block, _, used, _, *_ = c.execute("PRAGMA database_size").fetchone()[1:]
        finally:
            c.close()
        return used * block

    def file_size(self):
        return os.path.getsize(self.path) + (os.path.getsize(self.path + ".wal") if os.path.exists(self.path + ".wal") else 0)

    def mark(self):
        return None

    def statements(self, since):
        return None


ENGINES = {"pondra": Pondra, "postgres": Postgres, "duckdb": DuckDB}


@contextlib.contextmanager
def engine(kind, work, tag, base):
    eng = ENGINES[kind](work, tag, base).start()
    try:
        yield eng
    finally:
        eng.stop()


def load_sources(eng, orders_day0=True):
    """The source tables: 200 customers, 1000 numbers (the big table's cross join) and the first orders."""
    stmts = list(SRC_DDL)
    stmts += insert_stmts("src.customers", [(i, i % 4) for i in range(CUSTOMERS)])
    stmts += insert_stmts("src.nums", [(i,) for i in range(NUMS)])
    eng.run(stmts)
    if orders_day0:
        add_orders(eng, 0)


def orders_rows(day):
    """The orders of one simulated day, the same whichever engine or scenario makes them."""
    first = 0 if day == 0 else ORDERS_START + (day - 1) * ORDERS_PER_DAY
    count = ORDERS_START if day == 0 else ORDERS_PER_DAY
    rnd = random.Random(1000 + day)
    return [(first + j, rnd.randrange(CUSTOMERS), rnd.randrange(1, 1000), day) for j in range(count)]


def insert_stmts(table, rows, chunk=2000):
    out = []
    for i in range(0, len(rows), chunk):
        values = ",".join("(" + ",".join(str(int(v)) for v in r) + ")" for r in rows[i:i + chunk])
        out.append(f"INSERT INTO {table} VALUES {values}")
    return out


def add_orders(eng, day):
    eng.run(insert_stmts("src.orders", orders_rows(day)))


# ---------------------------------------------------------------- summaries

def shape(sql):
    """A statement with its literals and quoted identifiers taken out: the same statement shape for every model."""
    s = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)  # (dbt's query comment: the node's and the run's JSON)
    s = re.sub(r"'(?:[^']|'')*'", "'?'", s)
    s = re.sub(r'"(?:[^"]|"")*"', '"?"', s)
    s = re.sub(r'"\?"(?:\."\?")+', '"?"', s)  # (Pondra names a table lake.schema.table, Postgres schema.table)
    s = re.sub(r"\$\d+", "?", s)
    s = re.sub(r"\b\d+(?:\.\d+)?\b", "?", s)
    return " ".join(s.split()).rstrip(";").rstrip()


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, max(0, math.ceil(p * len(xs)) - 1))] if xs else None


def summarize_build(res, kinds, n, eng):
    nodes = [r for r in res["results"] if r["id"].startswith("model.")]
    ok = [r for r in nodes if r["status"] == "success"]
    secs = [r["secs"] for r in ok]
    by_kind = {}
    for kind in ("view", "table", "delete+insert", "merge"):
        xs = [r["secs"] for r in ok if kinds.get(r["id"].split(".")[-1]) == kind]
        by_kind[kind] = {"median_s": statistics.median(xs) if xs else None, "p90_s": pct(xs, 0.9)}
    big = [r["secs"] for r in ok if r["id"].endswith(".big_table")]
    return {"engine": eng, "models": n, "built": len(ok), "failed": [r["id"] for r in nodes if r["status"] != "success"],
            "build_wall_s": round(res["wall"], 2), "models_per_s": round(len(nodes) / res["wall"], 2) if res["wall"] else None,
            "median_model_s": statistics.median(secs) if secs else None, "p90_model_s": pct(secs, 0.9),
            "big_table_s": big[0] if big else None, "by_kind": by_kind}


def summarize_statements(rows, n_models):
    by = collections.defaultdict(list)
    for r in rows:
        by[shape(r["sql"])].append(r["ms"])
    shapes = {sh: {"count": len(v), "median_ms": statistics.median(v), "total_ms": sum(v)} for sh, v in by.items()}
    return {"count": len(rows), "per_model": round(len(rows) / n_models, 2), "shapes": shapes}


def fmt_bytes(b):
    if b is None:
        return "-"
    return f"{b / 2**20:,.2f} MiB" if abs(b) >= 2**20 else f"{b / 1024:,.1f} KiB"


def fmt(x, digits=3):
    return "-" if x is None else (f"{x:.{digits}f}" if isinstance(x, float) else str(x))


def render_markdown(out):
    L = ["# dbt models on Pondra, Postgres 16 and DuckDB", ""]
    L += ["## Build time (`dbt run`, one thread)", "",
          "| engine | models | build wall s | models/s | median model s | p90 model s | big table s | failed |", "|---|---|---|---|---|---|---|---|"]
    for b in out["build"]:
        if "error" in b:
            L.append(f"| {b['engine']} | {b['models']} | error: {b['error'][:120]} | | | | | |")
            continue
        L.append(f"| {b['engine']} | {b['models']} | {b['build_wall_s']} | {fmt(b['models_per_s'], 2)} | {fmt(b['median_model_s'], 4)} | "
                 f"{fmt(b['p90_model_s'], 4)} | {fmt(b['big_table_s'], 2)} | {len(b['failed'])} |")
    L += ["", "Median model time by kind (s):", "", "| engine | models | view | table | delete+insert | merge |", "|---|---|---|---|---|---|"]
    for b in out["build"]:
        if "by_kind" in b:
            k = b["by_kind"]
            L.append(f"| {b['engine']} | {b['models']} | " + " | ".join(fmt(k[x]["median_s"], 4) for x in ("view", "table", "delete+insert", "merge")) + " |")
    L += ["", "## Statements dbt sent, per model", "", "| engine | models | statements | per model |", "|---|---|---|---|"]
    for key, s in out["statements"].items():
        if s is None:
            L.append(f"| {key} | | not captured | |")
        else:
            eng, n = key.rsplit("-", 1)
            L.append(f"| {eng} | {n} | {s['count']} | {s['per_model']} |")
    for n in sorted({int(k.rsplit('-', 1)[1]) for k in out["statements"]}):
        p, pg = out["statements"].get(f"pondra-{n}"), out["statements"].get(f"postgres-{n}")
        if not p or not pg:
            continue
        L += ["", f"## Top 15 statement shapes by Pondra's total time, N={n}", "",
              "Pondra's times are whole milliseconds (its history's `ms`); Postgres's are its log's, to 0.001 ms.", "",
              "| # | shape | P count | P median ms | PG median ms | P total ms | P/PG median |", "|---|---|---|---|---|---|---|"]
        top = sorted(p["shapes"].items(), key=lambda kv: -kv[1]["total_ms"])[:15]
        for i, (sh, v) in enumerate(top, 1):
            g = pg["shapes"].get(sh)
            ratio = f"{v['median_ms'] / g['median_ms']:.1f}" if g and g["median_ms"] else "-"
            L.append(f"| {i} | `{sh[:110].replace('|', '/')}` | {v['count']} | {v['median_ms']:.0f} | {fmt(g['median_ms'] if g else None, 3)} | "
                     f"{v['total_ms']:.0f} | {ratio} |")
    L += ["", "## Upkeep: incremental models over days", ""]
    L += ["| engine | rebuild | N | days | initial | final | total growth | median insert/day | median model run/day | median run s | failed runs |",
          "|---|---|---|---|---|---|---|---|---|---|---|"]
    for u in out["upkeep"]:
        if "error" in u:
            L.append(f"| {u['engine']} | {u['scenario']} | {u['models']} | | error: {u['error'][:100]} | | | | | | |")
            continue
        L.append(f"| {u['engine']} | {u['scenario']} | {u['models']} | {u['days']} | {fmt_bytes(u['initial_bytes'])} | {fmt_bytes(u['final_bytes'])} | "
                 f"{fmt_bytes(u['total_growth_bytes'])} | {fmt_bytes(u['median_insert_bytes'])} | {fmt_bytes(u['median_run_bytes'])} | "
                 f"{fmt(u['median_run_s'], 2)} | {u['failed_runs']} |")
    L += ["", "## Refused", ""]
    if not out["refused"]:
        L.append("Nothing refused.")
    for r in out["refused"][:60]:
        L.append(f"- {r['where']}: `{(r.get('statement') or r.get('model') or '')[:160]}`: {r['error'][:300]}")
    return "\n".join(L) + "\n"


# ---------------------------------------------------------------- the two parts

def build(work, kind, n, base, big_rows, refused):
    proj, kinds = project_dir(work, n, big_rows)
    tag = f"build-{kind}-{n}"
    with engine(kind, work, tag, base) as eng:
        write_profile(proj, eng)
        load_sources(eng)
        since = eng.mark()
        res = dbt_run(work, proj, eng, tag)
        stmts = eng.statements(since) if eng.captures else None
    summary = summarize_build(res, kinds, n + 1, kind)
    for node in res["results"]:
        if node["status"] != "success" and node["id"].startswith("model."):
            refused.append({"where": f"{kind} build N={n}", "model": node["id"], "error": node["message"]})
    if not res["ok"] and not any(r["status"] != "success" for r in res["results"]):
        refused.append({"where": f"{kind} build N={n}", "model": "(dbt run)", "error": res["tail"][-600:]})
    if stmts is not None:
        for s in stmts:
            if s["error"] or s["outcome"] not in ("ok", None):
                refused.append({"where": f"{kind} build N={n}", "statement": shape(s["sql"]), "error": s["error"] or s["outcome"]})
    return summary, (summarize_statements(stmts, n + 1) if stmts is not None else None)


def upkeep(work, kind, n, days, base, full, big_rows, refused):
    proj, _ = project_dir(work, n, big_rows)
    scenario = "full rebuild" if full else "incremental"
    tag = f"upkeep-{kind}-{'full' if full else 'inc'}-{n}"
    extra = INCREMENTAL + (["--full-refresh"] if full else [])
    with engine(kind, work, tag, base) as eng:
        write_profile(proj, eng)
        load_sources(eng)
        first = dbt_run(work, proj, eng, tag, *INCREMENTAL)  # (the incremental models' first build: not part of the upkeep)
        if not first["ok"]:
            refused.append({"where": f"{kind} {scenario} first build", "model": "(dbt run)", "error": first["tail"][-600:]})
        initial = eng.size()
        rows, failed = [], 0
        for day in range(1, days + 1):
            before = eng.size()
            add_orders(eng, day)
            after_insert = eng.size()
            res = dbt_run(work, proj, eng, tag, *extra)
            after = eng.size(settle=True)
            bad = [r for r in res["results"] if r["status"] != "success"]
            failed += 0 if res["ok"] else 1
            for r in bad:
                refused.append({"where": f"{kind} {scenario} day {day}", "model": r["id"], "error": r["message"]})
            if not res["ok"] and not bad:
                refused.append({"where": f"{kind} {scenario} day {day}", "model": "(dbt run)", "error": res["tail"][-600:]})
            rows.append({"day": day, "insert_bytes": after_insert - before, "run_bytes": after - after_insert,
                         "total_bytes": after - before, "run_s": round(res["wall"], 3), "ok": res["ok"]})
        final = eng.size()
        extra_info = {}
        if kind == "pondra":
            st = eng.stats()
            extra_info = {"untiered_rows": st.get("untiered_rows"), "background_failures": st.get("background_failures")}
        if kind == "duckdb":
            extra_info = {"file_bytes_final": eng.file_size()}
    return {"engine": kind, "scenario": scenario, "models": n, "days": days, "initial_bytes": initial, "final_bytes": final,
            "total_growth_bytes": final - initial, "median_insert_bytes": statistics.median(r["insert_bytes"] for r in rows) if rows else None,
            "median_run_bytes": statistics.median(r["run_bytes"] for r in rows) if rows else None,
            "median_total_bytes": statistics.median(r["total_bytes"] for r in rows) if rows else None,
            "median_run_s": statistics.median(r["run_s"] for r in rows) if rows else None,
            "failed_runs": failed, "per_day": rows, "pondra_stats": extra_info or None}


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--models", default="150,480", help="tiny models per run, comma-separated (the big table is one more)")
    ap.add_argument("--engines", default="pondra,postgres,duckdb")
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--quick", action="store_true", help="150 models, 5 days")
    ap.add_argument("--big-rows", type=int, default=1000000)
    ap.add_argument("--out", help="write the JSON and the Markdown here")
    ap.add_argument("--work", help="scratch folder (default: a temp folder, removed at the end)")
    ap.add_argument("--keep", action="store_true", help="keep the scratch folder")
    ap.add_argument("--port", type=int, default=19000, help="ports base..base+20 (Pondra HTTP base+10, its Postgres port base+11, Postgres 16 base+20)")
    A = ap.parse_args()
    if A.quick:
        A.models, A.days = "150", 5
    models = [int(x) for x in A.models.split(",")]
    engines = [e for e in A.engines.split(",") if e]
    started = time.time()
    own_work = A.work is None
    work = os.path.abspath(A.work or tempfile.mkdtemp(prefix="dbt-models-"))
    os.makedirs(os.path.join(work, "logs"), exist_ok=True)
    out = {"config": {"models": models, "engines": engines, "days": A.days, "big_rows": A.big_rows, "dbt": DBT,
                      "pondra_bin": PONDRA_BIN, "upkeep_models": min(models), "threads": 1, "command": "dbt run"},
           "build": [], "statements": {}, "upkeep": [], "refused": []}
    try:
        for n in models:
            for kind in engines:
                try:
                    summary, stmts = build(work, kind, n, A.port, A.big_rows, out["refused"])
                except Exception as e:  # noqa: BLE001 (reported; the rest goes on)
                    summary, stmts = {"engine": kind, "models": n + 1, "error": repr(e)[:400]}, None
                out["build"].append(summary)
                out["statements"][f"{kind}-{n}"] = stmts
                print(f"[build] {kind} N={n}: {summary.get('build_wall_s', summary.get('error'))}", file=sys.stderr, flush=True)
        upkeep_n = min(models)
        for kind in engines:
            for full in (False, True):
                try:
                    u = upkeep(work, kind, upkeep_n, A.days, A.port, full, A.big_rows, out["refused"])
                except Exception as e:  # noqa: BLE001 (reported; the rest goes on)
                    u = {"engine": kind, "scenario": "full rebuild" if full else "incremental", "models": upkeep_n, "days": A.days, "error": repr(e)[:400]}
                out["upkeep"].append(u)
                print(f"[upkeep] {kind} {'full' if full else 'inc'}: {u.get('total_growth_bytes', u.get('error'))}", file=sys.stderr, flush=True)
    finally:
        if own_work and not A.keep:
            shutil.rmtree(work, ignore_errors=True)
    out["elapsed_s"] = round(time.time() - started, 1)
    md = render_markdown(out)
    text = json.dumps(out, indent=1, default=str)
    print(text)
    print(md)
    if A.out:
        os.makedirs(A.out, exist_ok=True)
        with open(os.path.join(A.out, "dbt_models.json"), "w") as f:
            f.write(text + "\n")
        with open(os.path.join(A.out, "dbt_models.md"), "w") as f:
            f.write(md)


if __name__ == "__main__":
    main()
