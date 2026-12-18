#!/usr/bin/env python3
"""A new user's first hour with Pondra, scripted and timed (redesign step 12, M1).

  python3 tools/first_hour.py --form server (--wheel PATH | --bin PATH) [--rows 100000] [--port 20900] [--json OUT] [--keep]
  python3 tools/first_hour.py --form inprocess (--wheel PATH | --lib PATH) [--rows 100000] [--json OUT] [--keep]
  python3 tools/first_hour.py --form memory (--wheel PATH | --lib PATH) [--rows 100000] [--json OUT] [--keep]
  python3 tools/first_hour.py --form cluster (--wheel PATH | --bin PATH) [--rows 100000] [--port 20900] [--json OUT] [--keep]
  python3 tools/first_hour.py --form page --pkg DIR [--rows 100000] [--port 20900] [--json OUT] [--keep]

  --form    server: one `pondra serve` over HTTP and the Kafka door; inprocess: a program's `pondra.connect(<folder>)`;
            memory: a program's `pondra.connect()`, a lake in memory; cluster: three `pondra serve` nodes on one lake,
            each query spread over them; page: web/pkg's module (a page) in Node behind a port, its lake in memory
  --wheel   install into a fresh venv (python -m venv, then pip install the wheel); the step is timed
  --bin     (server, cluster) a binary already built: no install (the install step reports ms null)
  --lib     (inprocess, memory) the library (libpondra.so) already built: no install; the program runs with this
            checkout's python/ first on its path and PONDRA_LIBRARY=PATH (the install step reports ms null)
  --pkg     (page) the folder holding pondra_web.js and pondra_web_bg.wasm (web/pkg): no install, the step reports
            ms null and the two files' size
  --rows    rows of orders.csv (at least 30; the same every run: seeded)
  --port    (server) the node's HTTP port; its Kafka door is port + 1. (cluster) the nodes' HTTP ports are port,
            port + 2 and port + 4, each one's Kafka door the port above it (20900-20905 by default)
  --json    write the steps, the measures and the lab's stated setup as one JSON object
  --keep    keep the temp folders (the venv, the lake) instead of removing them

The server form runs one `pondra serve` and does these steps, each timed from this script's start:
  install            the venv and the wheel (or the given binary)
  start              GET /stats answers 200 (no tokens)
  load a file        PUT /files/orders.csv, CREATE TABLE orders AS SELECT * FROM read_csv(...): every row counted
  query              GROUP BY customer_id % 10: counts and sums checked against the script's own sums, to the cent
  a live view        CREATE MATERIALIZED VIEW daily; one INSERT on a new day; the view row seen (lag in the note)
  a dashboard        (1.1; until then, as CREATE DASHBOARD's refusal says) a SQL file saved to the workspace,
                     read back and run as the console's Chart tab runs it: 31 rows
  follow a Postgres  CREATE TABLE customers; a Debezium-shaped snapshot (1,000 rows, op r) on topic customers through
    table            the Kafka door (plain, no SASL): the first row the table shows is the headline; then 200 changes
                     (c, u, d with a tombstone), and the table equals what the events say. (Real Postgres and Debezium
                     Server in place of the script's events, as tools/cdc_check.py runs them, come with a later piece.)
  keep its history   CREATE MATERIALIZED VIEW ... WITH (scd = 2, track = (city)); two moves of id 1; three versions, last current
  stop               SIGTERM; SIGKILL after 10 s

The Python forms run the same steps in a child process (this file, `--child`) that calls `pondra.connect()`; the
install is the parent's, as the server's is. What differs from the server's steps:
  install            (inprocess, memory) the venv and the wheel, or --lib: no install
  start              connect(<work>/lake) (inprocess) or connect() (memory), then SELECT 1 answers 1
  load a file        the file is written to <work>/orders.csv; read_csv by its absolute path
  a dashboard        the SQL file is written to <work>/first-hour.sql, read back and run: 31 rows
  follow a Postgres  not this form's: Debezium's events come through a server's Kafka door (its step is recorded
    table            with ms null and the reason; it does not fail the run)
  keep its history   1,000 rows by one INSERT ... SELECT over VALUES; the same scd = 2 view; two UPDATEs of id 1 (rome,
                     then oslo), each waiting for its version before the next
  stop               inprocess: the lake folder's bytes are left on disk; memory: the work folder holds no lake folder

The page form runs web/pkg's module (`pondra_web.js` + `pondra_web_bg.wasm`, from --pkg) as a page: tools/page_serve.mjs
puts it behind --port in Node, and the server form's HTTP helpers (`sql`, `http`, `put_file`) drive it unchanged. The
steps are the server form's, named the same, with these differences:
  install            --pkg: the two files are checked and their size noted; no install (ms null)
  start              node (on PATH) runs page_serve.mjs; the JSON line with its url is read (60 s); then SELECT 1 answers 1.
                     A page has no GET /stats, so readiness is that line and that answer
  follow a Postgres  not this form's: a page opens no Kafka door (ms null and the reason; it does not fail the run)
    table
  keep its history   the Python forms' steps (1,000 rows by one INSERT ... VALUES; the scd = 2 view; two UPDATEs of id 1),
                     through the same `sql_history` helper
  stop               SIGTERM; SIGKILL after 10 s. The page's lake is in memory: it ends with the process
The page's sampler line counts the `node` process (processes 1, pondra 0); its lake is in memory, so disk is 0.

The cluster form runs three `pondra serve` nodes on ONE lake folder (ports port, port + 2, port + 4; each Kafka door
one above) and does the server form's steps, each step asking or writing on a node it chooses:
  start              every node answers GET /stats 200, exactly one leads and the others follow it (the note names the leader's port)
  load a file        PUT and CREATE TABLE on the leader; the count read on a follower
  query              read on a follower (the other follower than the load's, which is said in the note)
  a live view        CREATE MATERIALIZED VIEW and the INSERT on a follower (passed to the leader); the view row read on the other follower
  a dashboard        the SQL file PUT on the leader, read back from a follower and run there (from the leader if a follower does not serve /files: the note says so)
  follow a Postgres  CREATE TABLE on the leader; the events through a producer bootstrapped with the three Kafka doors;
    table            the first row and the final table read on a follower (the same events and checks as the server's)
  keep its history   the view made on the leader; the versions read on a follower, through the same producer
  stop               the two followers, then the leader: SIGTERM, each waited 30 s, else SIGKILL (the note says how each exited)
The sampler counts all three nodes as this script's descendants (processes 3, pondra 3 in the summary).

From the start step on (the install's own processes left out), a sampler thread (every 100 ms) watches the script's
descendant processes: the most at once, how many are pondra, the most their VmRSS sums to. At the end the lake's bytes (and the venv's) are counted.
"""
import argparse
import datetime
import json
import os
import random
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

# The data-engineering lab's stated setup, printed beside this run's numbers.
LAB = {"services": 15, "memory_gb": 8, "disk_gb": 25, "first_build_min": (15, 30),
       "source": "reviews/lakebase-cdf-2026-11-09.md (the lab's README)"}
MB = 1024 * 1024
CITIES = ["paris", "lyon", "nice", "lille"]
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY_FORMS = ("inprocess", "memory")
HERE_FILES = {"orders.csv", "first-hour.sql", "program.err", "venv"}  # what the memory form's work folder may hold (no lake folder)


class StepFailed(Exception):
    """A step failed; its FAIL line is already printed."""


class Step:
    """Times one step from the script's start and prints its line. `timed=False` prints no time (--bin's install)."""

    def __init__(self, name, a, steps, timed=True):
        self.name, self.a, self.steps, self.timed = name, a, steps, timed
        self.note = ""

    def __enter__(self):
        return self

    def __exit__(self, kind, exc, tb):
        ms = round((time.monotonic() - self.a.t0) * 1000) if self.timed else None
        if exc is None:
            shown = "-" if ms is None else f"{ms} ms"
            print(f"ok   {self.name:<26}{shown:>10}  {self.note}", flush=True)
            self.steps.append({"step": self.name, "ms": ms, "ok": True, "note": self.note})
            return False
        why = str(exc) or type(exc).__name__
        print(f"FAIL {self.name}: {why}", flush=True)
        self.steps.append({"step": self.name, "ms": ms, "ok": False, "note": why})
        raise StepFailed(self.name) from exc


class Sampler(threading.Thread):
    """Every 100 ms: the script's descendants (by /proc/*/stat's parent pid), how many are pondra, their VmRSS sum."""

    def __init__(self):
        super().__init__(daemon=True)
        self.quit = threading.Event()
        self.procs_max = self.pondra_max = self.rss_max_kb = 0
        self.measuring = False  # (set once installed: pip's processes are the install's, not the running setup's)

    def run(self):
        while not self.quit.is_set():
            self.sample()
            self.quit.wait(0.1)

    def sample(self):
        if not self.measuring:
            return
        kids, comm = descendants(os.getpid())
        rss = 0
        for pid in kids:
            try:
                with open(f"/proc/{pid}/status") as f:
                    for line in f:
                        if line.startswith("VmRSS:"):
                            rss += int(line.split()[1])
                            break
            except (OSError, ValueError):
                pass
        self.procs_max = max(self.procs_max, len(kids))
        self.pondra_max = max(self.pondra_max, sum(1 for pid in kids if comm.get(pid) == "pondra"))
        self.rss_max_kb = max(self.rss_max_kb, rss)


def descendants(root):
    """Every descendant pid of `root`, and each process's command name (from /proc/<pid>/stat)."""
    children, comm = {}, {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/stat") as f:
                text = f.read()
        except OSError:
            continue
        open_, close = text.find("("), text.rfind(")")
        fields = text[close + 2:].split()  # state, then field 4: the parent pid
        pid = int(entry)
        comm[pid] = text[open_ + 1:close]
        children.setdefault(int(fields[1]), []).append(pid)
    found, todo = [], [root]
    while todo:
        for child in children.get(todo.pop(), []):
            found.append(child)
            todo.append(child)
    return found, comm


def tree_bytes(path):
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def http(port, method, path, body=None, timeout=60):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=body, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def sql(port, text):
    """POST /sql: the JSON rows back (or the body's text when it is not JSON); a non-200 answer raises with its body."""
    status, body = http(port, "POST", "/sql", text.encode())
    if status != 200:
        raise RuntimeError(f"{text[:70]!r} answered {status}: {body[:300]}")
    try:
        return json.loads(body)
    except ValueError:
        return body


def put_file(port, name, data):
    status, body = http(port, "PUT", f"/files/{name}", data)
    if not 200 <= status < 300:
        raise RuntimeError(f"PUT /files/{name} answered {status}: {body[:300]}")


def wait_for(fn, secs, what, poll=0.02):
    """Calls fn until it returns something true; a connection error means not yet. Anything else raises at once."""
    deadline = time.monotonic() + secs
    while True:
        try:
            got = fn()
        except OSError:
            got = None
        if got:
            return got
        if time.monotonic() > deadline:
            raise TimeoutError(f"{what} not seen in {secs} s")
        time.sleep(poll)


def port_free(port):
    try:
        socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
    except OSError:
        return True
    return False


def run(cmd, secs=900):
    done = subprocess.run(cmd, capture_output=True, text=True, timeout=secs)
    if done.returncode:
        raise RuntimeError(f"{os.path.basename(cmd[0])} {' '.join(cmd[1:3])} exited {done.returncode}: "
                           f"{(done.stderr or done.stdout)[-300:]}")
    return done.stdout


def tail(path, n=400):
    try:
        with open(path) as f:
            return f.read()[-n:]
    except OSError:
        return ""


def make_orders(rows):
    """orders.csv's bytes, seeded, and the script's own sums per customer_id % 10: (count, cents)."""
    rng = random.Random(1)
    lines, sums = ["id,customer_id,amount,placed"], {}
    start = datetime.date(2026, 11, 1)
    for i in range(rows):
        cents = rng.randint(100, 50000)
        customer = rng.randint(1, 5000)
        day = start + datetime.timedelta(days=i % 30)
        lines.append(f"{i + 1},{customer},{cents // 100}.{cents % 100:02d},{day.isoformat()}")
        n, total = sums.get(customer % 10, (0, 0))
        sums[customer % 10] = (n + 1, total + cents)
    return ("\n".join(lines) + "\n").encode(), sums


# ------------------------------------------------------------ the steps both forms share (`ask` returns rows,
# `do` runs a statement; the server form's are its HTTP /sql, the Python forms' are `db.sql`)

def check_loaded(ask, rows):
    """orders has `rows` rows (raises otherwise); returns the count."""
    n = int(ask("SELECT count(*) AS n FROM orders")[0]["n"])
    if n != rows:
        raise RuntimeError(f"orders has {n} rows, not {rows}")
    return n


def check_query(ask, sums, rows):
    """The GROUP BY, checked against the script's own sums; returns (groups, total)."""
    got = ask("SELECT customer_id % 10 AS g, count(*) AS n, sum(amount) AS s "
              "FROM orders GROUP BY 1 ORDER BY 1")
    if sorted(int(r["g"]) for r in got) != sorted(sums):
        raise RuntimeError("the groups differ from the script's")
    total = 0
    for r in got:
        g = int(r["g"])
        n, cents = sums[g]
        if int(r["n"]) != n:
            raise RuntimeError(f"group {g}: {r['n']} rows, the script counted {n}")
        if round(float(r["s"]), 2) != round(cents / 100, 2):
            raise RuntimeError(f"group {g}: sum {r['s']}, the script has {cents / 100:.2f}")
        total += n
    if total != rows:
        raise RuntimeError(f"the counts sum to {total}, not {rows}")
    return len(got), total


def check_live_view(do, ask, rows):
    """A materialized view, one INSERT on a new day, the view row seen; returns the lag in ms after the INSERT's answer."""
    do("CREATE MATERIALIZED VIEW daily AS SELECT CAST(placed AS DATE) AS day, count(*) AS n, "
       "sum(amount) AS s FROM orders GROUP BY 1")
    do(f"INSERT INTO orders VALUES ({rows + 1}, 1, 9.5, DATE '2026-12-01')")
    answered = time.monotonic()
    wait_for(lambda: [r["n"] for r in ask("SELECT n FROM daily WHERE day = DATE '2026-12-01'")] == [1],
             30, "the view row for 2026-12-01")
    return round((time.monotonic() - answered) * 1000)


def check_dashboard(ask, text):
    """The SQL file's text run: 31 rows, one a day (raises otherwise); returns the rows."""
    rows = ask(text)
    if not isinstance(rows, list) or len(rows) != 31:
        raise RuntimeError(f"the SQL file gave {len(rows) if isinstance(rows, list) else rows!r} rows, not 31")
    return rows


def history_rows(ask):
    return ask("SELECT city, __end_at IS NULL AS current FROM customer_history WHERE id = 1 ORDER BY __start_at")


def wait_versions(ask, versions):
    wait_for(lambda: len(history_rows(ask)) >= versions, 30, f"{versions} versions of id 1")


def check_history(ask, initial):
    """id 1's three versions, only the last current; returns them as (city, current) pairs."""
    seen = [(r["city"], r["current"]) for r in history_rows(ask)]
    want_h = [(initial, False), ("rome", False), ("oslo", True)]
    if seen != want_h:
        raise RuntimeError(f"id 1's versions are {seen}, expected {want_h}")
    return seen


def dbz(op, before, after):
    """A Debezium-shaped change event's value (plain JSON, no SASL: the Kafka door's)."""
    return json.dumps({"schema": {}, "payload": {"op": op, "before": before, "after": after, "source": {}}})


def follow_table(a, producer, do, ask):
    """The follow-a-Postgres-table step, shared by the server and cluster forms: CREATE TABLE customers through `do`;
    a snapshot of 1,000 rows (op r) on topic customers through `producer`; the first row `ask` sees is the headline;
    then 100 new ids, 80 city changes and 20 deletes with their tombstones; the table equals the events.
    Returns (first_ms from a.t0, model: the events' end state by id, expect: its row count)."""
    do("CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR, city VARCHAR)")
    model = {}
    for i in range(1, 1001):  # the snapshot
        model[i] = {"id": i, "name": f"n{i}", "city": CITIES[i % 4]}
        producer.produce("customers", key=json.dumps({"id": i}), value=dbz("r", None, model[i]))
    if producer.flush(60):
        raise RuntimeError("the Kafka door did not take the snapshot within 60 s")
    count = lambda: int(ask("SELECT count(*) AS n FROM customers")[0]["n"])
    wait_for(lambda: count() > 0, 60, "the first followed row")  # (the headline: before the changes are sent)
    first_ms = round((time.monotonic() - a.t0) * 1000)
    for i in range(1001, 1101):  # 100 new ids
        model[i] = {"id": i, "name": f"n{i}", "city": CITIES[i % 4]}
        producer.produce("customers", key=json.dumps({"id": i}), value=dbz("c", None, model[i]))
    for i in range(1, 81):  # 80 city changes
        before = model[i]
        model[i] = {"id": i, "name": before["name"], "city": CITIES[(i + 1) % 4]}
        producer.produce("customers", key=json.dumps({"id": i}), value=dbz("u", before, model[i]))
    for i in range(901, 921):  # 20 deletes, each with its tombstone
        before = model.pop(i)
        producer.produce("customers", key=json.dumps({"id": i}), value=dbz("d", before, None))
        producer.produce("customers", key=json.dumps({"id": i}), value=None)
    if producer.flush(60):
        raise RuntimeError("the Kafka door did not take every event within 60 s")
    expect = len(model)
    wait_for(lambda: count() == expect, 60, f"{expect} rows")
    got = ask("SELECT id, name, city FROM customers ORDER BY id")
    want = [model[i] for i in sorted(model)]
    if got != want:
        bad = next((g, w) for g, w in zip(got, want) if g != w) if len(got) == len(want) else None
        raise RuntimeError(f"the table ({len(got)} rows) differs from the events ({len(want)}): {bad}")
    return first_ms, model, expect


def key_history(producer, do, ask, model):
    """The keep-its-per-key-history step, shared by the server and cluster forms: a view (SCD 2, tracking city) made
    through `do`; id 1 moved twice through `producer`, each move seen as a version (read through `ask`) before the
    next is sent. Returns the versions as (city, current) pairs, the last one current."""
    do("CREATE MATERIALIZED VIEW customer_history (PRIMARY KEY (id)) WITH (scd = 2, track = (city)) "
       "AS SELECT id, name, city FROM customers")
    initial = model[1]["city"]
    prev = model[1]
    for versions, city in ((2, "rome"), (3, "oslo")):
        after = {"id": 1, "name": prev["name"], "city": city}
        producer.produce("customers", key=json.dumps({"id": 1}), value=dbz("u", prev, after))
        if producer.flush(30):
            raise RuntimeError("the Kafka door did not take a move within 30 s")
        # (each move seen as a version before the next is sent: two in one commit would be one version)
        wait_versions(ask, versions)
        prev = after
    return check_history(ask, initial)


def sql_history(do, ask):
    """The keep-its-per-key-history step of the SQL-only forms (the Python forms, the page): 1,000 customers by one
    INSERT ... VALUES, the scd = 2 view tracking city, id 1 moved twice, each move seen (through `ask`) before the next.
    Returns the versions as (city, current) pairs, the last one current."""
    do("CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR, city VARCHAR)")
    model = {i: {"id": i, "name": f"n{i}", "city": CITIES[i % 4]} for i in range(1, 1001)}
    values = ", ".join(f"({r['id']}, '{r['name']}', '{r['city']}')" for r in model.values())
    do(f"INSERT INTO customers SELECT * FROM (VALUES {values}) AS v(id, name, city)")
    count = int(ask("SELECT count(*) AS n FROM customers")[0]["n"])
    if count != 1000:
        raise RuntimeError(f"customers has {count} rows, not 1000")
    do("CREATE MATERIALIZED VIEW customer_history (PRIMARY KEY (id)) WITH (scd = 2, track = (city)) "
       "AS SELECT id, name, city FROM customers")
    initial = model[1]["city"]
    for versions, city in ((2, "rome"), (3, "oslo")):
        do(f"UPDATE customers SET city = '{city}' WHERE id = 1")
        wait_versions(ask, versions)
    return check_history(ask, initial)


def leader_port(ports):
    """The port of the one node leading, when every node answers GET /stats 200, exactly one says role leader, and
    every node names the same leader (resilience_check's one_leader rule); else None."""
    stats = []
    for port in ports:
        status, body = http(port, "GET", "/stats", timeout=2)
        if status != 200:
            return None
        try:
            stats.append((port, json.loads(body)))
        except ValueError:
            return None
    leads = [port for port, x in stats if x.get("role") == "leader"]
    if len(leads) != 1:
        return None
    named = {x.get("leader") for _, x in stats}
    return leads[0] if len(named) == 1 else None


def make_venv(a):
    """A fresh venv with the wheel pip-installed into it (timed by the caller's install step)."""
    venv = os.path.join(a.work, "venv")
    run([sys.executable, "-m", "venv", venv])
    run([os.path.join(venv, "bin", "python"), "-m", "pip", "install", "--quiet",
         "--disable-pip-version-check", a.wheel])
    return venv


def server(a):
    """The server form: one `pondra serve`, driven over HTTP and the Kafka door. Returns the steps and the headline."""
    import confluent_kafka as ck

    steps, node, errf = [], None, None
    binary = venv = None
    first_ms = first_answer_ms = None
    lake = os.path.join(a.work, "lake")
    ask = do = (lambda text: sql(a.port, text))
    try:
        with Step("install", a, steps, timed=bool(a.wheel)) as s:
            if a.wheel:
                venv = make_venv(a)
                binary = os.path.join(venv, "bin", "pondra")
                if not os.path.isfile(binary):
                    raise RuntimeError("the wheel put no bin/pondra in the venv")
                s.note = f"venv and pip install {os.path.basename(a.wheel)}"
            else:
                if not os.path.isfile(a.bin):
                    raise RuntimeError(f"no file at {a.bin}")
                binary = a.bin
                s.note = "given --bin: no install"

        a.sampler.measuring = True
        with Step("start", a, steps) as s:
            for port in (a.port, a.port + 1):
                if not port_free(port):
                    raise RuntimeError(f"port {port} is already in use")
            os.makedirs(lake)
            errf = open(os.path.join(a.work, "node.err"), "w")
            node = subprocess.Popen([binary, "serve", "--dir", lake, "--addr", f"127.0.0.1:{a.port}",
                                     f"--kafka=127.0.0.1:{a.port + 1}"],
                                    stdout=subprocess.DEVNULL, stderr=errf)
            errf.close()

            def ready():
                if node.poll() is not None:
                    raise RuntimeError(f"the node exited ({node.returncode}): {tail(errf.name)}")
                return http(a.port, "GET", "/stats", timeout=2)[0] == 200

            wait_for(ready, 60, "GET /stats")
            s.note = f"GET /stats 200 on 127.0.0.1:{a.port}; Kafka door on {a.port + 1}"
        first_answer_ms = steps[-1]["ms"]  # (the end of the start step)

        with Step("load a file", a, steps) as s:
            data, sums = make_orders(a.rows)
            put_file(a.port, "orders.csv", data)
            do("CREATE TABLE orders AS SELECT * FROM read_csv('orders.csv', header => true)")
            n = check_loaded(ask, a.rows)
            s.note = f"{n} rows from orders.csv ({len(data) // 1024} KB)"

        with Step("query", a, steps) as s:
            groups, total = check_query(ask, sums, a.rows)
            s.note = f"{groups} groups; counts sum to {total}; sums equal the script's to the cent"

        with Step("a live view", a, steps) as s:
            lag = check_live_view(do, ask, a.rows)
            s.note = f"the INSERT's row in the view {lag} ms after its answer"

        with Step("a dashboard", a, steps) as s:
            # (dashboards come in 1.1: until then, as CREATE DASHBOARD's refusal says, a SQL file's Chart tab in the
            # console draws an answer. The file is saved to the workspace, read back, and run as the tab runs it.)
            put_file(a.port, "first-hour.sql", b"SELECT day, s FROM daily ORDER BY day\n")
            status, body = http(a.port, "GET", "/files/first-hour.sql")
            if status != 200:
                raise RuntimeError(f"GET /files/first-hour.sql answered {status}")
            rows = check_dashboard(ask, body)
            s.note = f"a SQL file saved, read back and run as its Chart tab runs it: {len(rows)} rows, one a day"

        with Step("follow a Postgres table", a, steps) as s:
            producer = ck.Producer({"bootstrap.servers": f"127.0.0.1:{a.port + 1}", "log_level": 0})  # no client log lines
            first_ms, model, expect = follow_table(a, producer, do, ask)
            s.note = (f"first followed row at {first_ms} ms; {expect} rows equal the events "
                      f"(1000 snapshot, 100 new, 80 moved, 20 deleted)")

        with Step("keep its per-key history", a, steps) as s:
            seen = key_history(producer, do, ask, model)
            s.note = f"id 1: {', '.join(c for c, _ in seen)}; only the last current"

        with Step("stop", a, steps) as s:
            node.terminate()
            try:
                s.note = f"exited {node.wait(10)} on SIGTERM"
            except subprocess.TimeoutExpired:
                node.kill()
                node.wait()
                s.note = "no exit 10 s after SIGTERM: SIGKILL"
    finally:
        if node is not None and node.poll() is None:
            node.kill()
            node.wait()
        if errf is not None and not errf.closed:
            errf.close()
    return {"steps": steps, "first_answer_ms": first_answer_ms, "first_followed_row_ms": first_ms, "binary": binary,
            "lake": lake, "venv": venv, "given": "--bin"}


def patient(port, secs=10):
    """`ask` on a follower: a statement it refuses because it hasn't caught up yet (a table or view the leader made
    a moment ago) is asked again for up to `secs`; then the refusal stands."""
    def ask(text):
        deadline = time.monotonic() + secs
        while True:
            try:
                return sql(port, text)
            except RuntimeError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.05)
    return ask


def caught_up(ask, rows, port):
    """Waits until `ask` (a follower's) counts `rows` rows of orders: what the leader committed has reached it. Returns
    the ms it waited."""
    t = time.monotonic()
    wait_for(lambda: int(ask("SELECT count(*) AS n FROM orders")[0]["n"]) == rows, 30, f"{rows} rows of orders on {port}")
    return round((time.monotonic() - t) * 1000)


def cluster(a):
    """The cluster form: three `pondra serve` nodes on one lake folder, each query spread over them. The leader is
    found first; writes go to the leader (a follower passes its own on), reads go to followers. Returns the steps and
    the headline, as the server's does."""
    import confluent_kafka as ck

    steps, nodes, errs = [], [], []
    binary = venv = None
    first_ms = first_answer_ms = None
    lake = os.path.join(a.work, "lake")
    ports = [a.port + 2 * i for i in range(3)]
    doors = [port + 1 for port in ports]
    try:
        with Step("install", a, steps, timed=bool(a.wheel)) as s:
            if a.wheel:
                venv = make_venv(a)
                binary = os.path.join(venv, "bin", "pondra")
                if not os.path.isfile(binary):
                    raise RuntimeError("the wheel put no bin/pondra in the venv")
                s.note = f"venv and pip install {os.path.basename(a.wheel)}"
            else:
                if not os.path.isfile(a.bin):
                    raise RuntimeError(f"no file at {a.bin}")
                binary = a.bin
                s.note = "given --bin: no install"

        a.sampler.measuring = True
        with Step("start", a, steps) as s:
            for port in ports + doors:
                if not port_free(port):
                    raise RuntimeError(f"port {port} is already in use")
            os.makedirs(lake)
            for i, port in enumerate(ports):
                errs.append(os.path.join(a.work, f"node-{i}.err"))
                with open(errs[-1], "w") as err:
                    nodes.append(subprocess.Popen([binary, "serve", "--dir", lake, "--addr", f"127.0.0.1:{port}",
                                                   f"--kafka=127.0.0.1:{port + 1}"],
                                                  stdout=subprocess.DEVNULL, stderr=err))

            def ready():
                for i, nd in enumerate(nodes):
                    if nd.poll() is not None:
                        raise RuntimeError(f"node {i} (port {ports[i]}) exited ({nd.returncode}): {tail(errs[i])}")
                return leader_port(ports)

            leader = wait_for(ready, 60, "one leader that every node follows")
            s.note = f"3 nodes on one lake; {leader} leads"
        first_answer_ms = steps[-1]["ms"]  # (the end of the start step)
        procs = dict(zip(ports, nodes))
        followers = [port for port in ports if port != leader]
        f1, f2 = followers
        to_leader = lambda text: sql(leader, text)
        on_f1, on_f2 = patient(f1), patient(f2)

        with Step("load a file", a, steps) as s:
            data, sums = make_orders(a.rows)
            put_file(leader, "orders.csv", data)
            to_leader("CREATE TABLE orders AS SELECT * FROM read_csv('orders.csv', header => true)")
            waited = caught_up(on_f1, a.rows, f1)
            n = check_loaded(on_f1, a.rows)
            s.note = (f"{n} rows from orders.csv ({len(data) // 1024} KB): PUT and CREATE on {leader}, counted on {f1} "
                      f"({waited} ms after the CREATE's answer)")

        with Step("query", a, steps) as s:
            caught_up(on_f2, a.rows, f2)
            groups, total = check_query(on_f2, sums, a.rows)
            s.note = f"{groups} groups on {f2}; counts sum to {total}; sums equal the script's to the cent"

        with Step("a live view", a, steps) as s:
            lag = check_live_view(on_f1, on_f2, a.rows)
            s.note = f"view and INSERT sent to {f1} (passed to {leader}); its row read on {f2} {lag} ms after the INSERT's answer"

        with Step("a dashboard", a, steps) as s:
            put_file(leader, "first-hour.sql", b"SELECT day, s FROM daily ORDER BY day\n")
            status, body = http(f2, "GET", "/files/first-hour.sql")
            served = f2
            if status != 200:  # (a follower that does not serve /files: the leader's copy is read)
                served = leader
                status, body = http(leader, "GET", "/files/first-hour.sql")
            if status != 200:
                raise RuntimeError(f"GET /files/first-hour.sql answered {status}")
            rows = check_dashboard(on_f2, body)
            s.note = (f"the SQL file put on {leader}, read back from {served} and run on {f2}: {len(rows)} rows, one a day"
                      + ("" if served == f2 else f" ({f2} does not serve /files)"))

        with Step("follow a Postgres table", a, steps) as s:
            producer = ck.Producer({"bootstrap.servers": ",".join(f"127.0.0.1:{d}" for d in doors),
                                    "log_level": 0})  # no client log lines
            first_ms, model, expect = follow_table(a, producer, to_leader, on_f1)
            s.note = (f"CREATE on {leader}; first followed row on {f1} at {first_ms} ms; {expect} rows equal the events "
                      f"(1000 snapshot, 100 new, 80 moved, 20 deleted)")

        with Step("keep its per-key history", a, steps) as s:
            seen = key_history(producer, to_leader, on_f2, model)
            s.note = f"view on {leader}, versions read on {f2}; id 1: {', '.join(c for c, _ in seen)}; only the last current"

        with Step("stop", a, steps) as s:
            notes = []
            for port in followers + [leader]:  # the two followers, then the leader
                nd = procs[port]
                nd.terminate()
                try:
                    how = f"exited {nd.wait(30)} on SIGTERM"
                except subprocess.TimeoutExpired:
                    nd.kill()
                    nd.wait()
                    how = "no exit 30 s after SIGTERM: SIGKILL"
                notes.append(f"{port}{' (leader)' if port == leader else ''} {how}")
            s.note = "; ".join(notes)
    finally:
        for nd in nodes:
            if nd.poll() is None:
                nd.kill()
                nd.wait()
    return {"steps": steps, "first_answer_ms": first_answer_ms, "first_followed_row_ms": first_ms, "binary": binary,
            "lake": lake, "venv": venv, "given": "--bin"}


def page_url(proc, errf, secs=60):
    """The one JSON line tools/page_serve.mjs prints once it listens: its url. Raises if the process exits first (with
    its page.err's tail) or the line does not come in `secs`."""
    deadline = time.monotonic() + secs
    while True:
        if select.select([proc.stdout], [], [], 0.1)[0]:
            line = proc.stdout.readline()
            if not line:  # (end of the pipe: the process ended before its line)
                proc.wait()
                raise RuntimeError(f"page_serve.mjs exited ({proc.returncode}) before its url: {tail(errf)}")
            return json.loads(line)["url"]
        if proc.poll() is not None:
            raise RuntimeError(f"page_serve.mjs exited ({proc.returncode}) before its url: {tail(errf)}")
        if time.monotonic() > deadline:
            raise TimeoutError(f"no url line from page_serve.mjs in {secs} s")


def page(a):
    """The page form: web/pkg's module, a page on its own lake in memory, behind a port in Node (tools/page_serve.mjs)
    and driven over HTTP as the server form drives a node. Returns the steps and the headline, as the server's does."""
    steps, proc, errf = [], None, None
    first_answer_ms = None
    lake_note = "the page's lake is in memory: it ends with the process"
    ask = do = (lambda text: sql(a.port, text))
    try:
        with Step("install", a, steps, timed=False) as s:
            files = [os.path.join(a.pkg, name) for name in ("pondra_web.js", "pondra_web_bg.wasm")]
            for path in files:
                if not os.path.isfile(path):
                    raise RuntimeError(f"no file at {path}")
            size = round(sum(os.path.getsize(path) for path in files) / MB, 1)
            s.note = f"given --pkg: the module's files ({size} MB), no install"

        a.sampler.measuring = True
        with Step("start", a, steps) as s:
            if not port_free(a.port):
                raise RuntimeError(f"port {a.port} is already in use")
            if shutil.which("node") is None:
                raise RuntimeError("node is not on PATH: the page form runs tools/page_serve.mjs in Node")
            errf = open(os.path.join(a.work, "page.err"), "w")
            proc = subprocess.Popen(["node", os.path.join(REPO, "tools", "page_serve.mjs"), "--pkg", a.pkg,
                                     "--port", str(a.port)],
                                    stdout=subprocess.PIPE, stderr=errf, text=True)
            errf.close()
            url = page_url(proc, errf.name)
            if url != f"http://127.0.0.1:{a.port}":
                raise RuntimeError(f"page_serve.mjs listens at {url}, not on port {a.port}")
            one = ask("SELECT 1 AS one")
            if int(one[0]["one"]) != 1:
                raise RuntimeError(f"SELECT 1 answered {one!r}")
            s.note = f"a page in Node on 127.0.0.1:{a.port}"
        first_answer_ms = steps[-1]["ms"]  # (the end of the start step)

        with Step("load a file", a, steps) as s:
            data, sums = make_orders(a.rows)
            put_file(a.port, "orders.csv", data)
            do("CREATE TABLE orders AS SELECT * FROM read_csv('orders.csv', header => true)")
            n = check_loaded(ask, a.rows)
            s.note = f"{n} rows from orders.csv ({len(data) // 1024} KB)"

        with Step("query", a, steps) as s:
            groups, total = check_query(ask, sums, a.rows)
            s.note = f"{groups} groups; counts sum to {total}; sums equal the script's to the cent"

        with Step("a live view", a, steps) as s:
            lag = check_live_view(do, ask, a.rows)
            s.note = f"the INSERT's row in the view {lag} ms after its answer"

        with Step("a dashboard", a, steps) as s:
            put_file(a.port, "first-hour.sql", b"SELECT day, s FROM daily ORDER BY day\n")
            status, body = http(a.port, "GET", "/files/first-hour.sql")
            if status != 200:
                raise RuntimeError(f"GET /files/first-hour.sql answered {status}")
            rows = check_dashboard(ask, body)
            s.note = f"a SQL file saved, read back and run as its Chart tab runs it: {len(rows)} rows, one a day"

        why = "Debezium's events come through a server's Kafka door; a page opens no doors (its one request API is all it answers)"
        print(f"--   {'follow a Postgres table':<26}{'-':>10}  not this form's: {why}", flush=True)
        steps.append({"step": "follow a Postgres table", "ms": None, "ok": None, "note": why})

        with Step("keep its per-key history", a, steps) as s:
            seen = sql_history(do, ask)
            s.note = f"id 1: {', '.join(c for c, _ in seen)}; only the last current"

        with Step("stop", a, steps) as s:
            proc.terminate()
            try:
                s.note = f"exited {proc.wait(10)} on SIGTERM; {lake_note}"
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                s.note = f"no exit 10 s after SIGTERM: SIGKILL; {lake_note}"
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        if errf is not None and not errf.closed:
            errf.close()
    return {"steps": steps, "first_answer_ms": first_answer_ms, "first_followed_row_ms": None, "binary": None,
            "lake": None, "venv": None, "given": "--pkg"}


def python_steps(a, steps):
    """The Python forms' steps, in this process (the child): `pondra.connect()` and what it answers. Returns the
    result the parent reads: the steps, first_answer_ms and the lake's folder (inprocess) or None (memory)."""
    import pondra

    lake = os.path.join(a.work, "lake") if a.form == "inprocess" else None
    db = None
    try:
        with Step("start", a, steps) as s:
            db = pondra.connect(lake) if lake else pondra.connect()
            db.echo = False  # (a view's "how it is kept" notice stays in db.notices, off the step lines)
            one = db.sql("SELECT 1 AS one").rows()[0]["one"]
            if int(one) != 1:
                raise RuntimeError(f"SELECT 1 answered {one!r}")
            s.note = (f"connect({lake}), a lake in a folder" if lake else "connect(), a lake in memory") + "; SELECT 1 answers 1"
        first_answer_ms = steps[-1]["ms"]

        def ask(text):
            return db.sql(text).rows()

        def do(text):
            db.sql(text)

        with Step("load a file", a, steps) as s:
            data, sums = make_orders(a.rows)
            path = os.path.join(a.work, "orders.csv")
            with open(path, "wb") as f:
                f.write(data)
            do(f"CREATE TABLE orders AS SELECT * FROM read_csv('{path}', header => true)")
            n = check_loaded(ask, a.rows)
            s.note = f"{n} rows from orders.csv ({len(data) // 1024} KB)"

        with Step("query", a, steps) as s:
            groups, total = check_query(ask, sums, a.rows)
            s.note = f"{groups} groups; counts sum to {total}; sums equal the script's to the cent"

        with Step("a live view", a, steps) as s:
            lag = check_live_view(do, ask, a.rows)
            s.note = f"the INSERT's row in the view {lag} ms after its answer"

        with Step("a dashboard", a, steps) as s:
            path = os.path.join(a.work, "first-hour.sql")
            with open(path, "w") as f:
                f.write("SELECT day, s FROM daily ORDER BY day\n")
            with open(path) as f:
                rows = check_dashboard(ask, f.read())
            s.note = f"a SQL file beside the program, read back and run: {len(rows)} rows, one a day"

        why = "Debezium's events come through a server's Kafka door (`pondra serve --kafka`); a program's own node opens no doors"
        print(f"--   {'follow a Postgres table':<26}{'-':>10}  not this form's: {why}", flush=True)
        steps.append({"step": "follow a Postgres table", "ms": None, "ok": None, "note": why})

        with Step("keep its per-key history", a, steps) as s:
            seen = sql_history(do, ask)
            s.note = f"id 1: {', '.join(c for c, _ in seen)}; only the last current"

        with Step("stop", a, steps) as s:
            db.close()
            db = None
            if lake:
                s.note = f"closed; the lake folder keeps {round(tree_bytes(lake) / MB, 1)} MB on disk"
            else:
                held = sorted(os.listdir(a.work))
                extra = [name for name in held if name not in HERE_FILES]
                if extra:
                    raise RuntimeError(f"a memory lake left {extra} in the work folder")
                s.note = f"closed; the work folder holds {', '.join(held)}: no lake folder"
    finally:
        if db is not None:
            try:
                db.close()
            except Exception:
                pass
    return {"steps": steps, "first_answer_ms": first_answer_ms, "first_followed_row_ms": None, "lake": lake}


def child_main(a):
    """`--child FORM`: the Python forms' steps, run by the parent with its t0; prints the steps, then RESULT <json>."""
    steps = []
    try:
        res = python_steps(a, steps)
    except StepFailed:
        return 1
    except Exception as e:
        print(f"FAIL {a.form}: {e}", flush=True)
        return 1
    print("RESULT " + json.dumps(res), flush=True)
    return 0


def python_form(a):
    """The Python forms' parent: the install (as the server's), then the child that runs the steps."""
    steps, venv = [], None
    with Step("install", a, steps, timed=bool(a.wheel)) as s:
        if a.wheel:
            venv = make_venv(a)
            python = os.path.join(venv, "bin", "python")
            s.note = f"venv and pip install {os.path.basename(a.wheel)}"
        else:
            if not os.path.isfile(a.lib):
                raise RuntimeError(f"no file at {a.lib}")
            python = sys.executable
            s.note = "given --lib: no install"

    a.sampler.measuring = True
    env = dict(os.environ)
    if a.lib:
        env["PONDRA_LIBRARY"] = a.lib
        env["PYTHONPATH"] = os.pathsep.join(p for p in (os.path.join(REPO, "python"), env.get("PYTHONPATH")) if p)
    else:
        env.pop("PONDRA_LIBRARY", None)
        env.pop("PYTHONPATH", None)
    errf = os.path.join(a.work, "program.err")
    with open(errf, "w") as err:
        child = subprocess.Popen([python, os.path.abspath(__file__), "--child", a.form, "--t0", repr(a.t0),
                                  "--work", a.work, "--rows", str(a.rows)],
                                 stdout=subprocess.PIPE, stderr=err, text=True, env=env)
        result = None
        try:
            for line in child.stdout:  # (its step lines as they come; its RESULT line read, not printed)
                if line.startswith("RESULT "):
                    result = json.loads(line[len("RESULT "):])
                else:
                    print(line, end="", flush=True)
            code = child.wait(900)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    if result is None or code:
        raise RuntimeError(f"the {a.form} program ended with exit {code} before its result "
                           f"(its FAIL line is above): {tail(errf)[-300:]}")
    steps += result["steps"]
    binary = os.path.join(venv, "bin", "pondra") if venv and os.path.isfile(os.path.join(venv, "bin", "pondra")) else None
    return {"steps": steps, "first_answer_ms": result["first_answer_ms"], "first_followed_row_ms": None,
            "binary": binary, "lake": result["lake"], "venv": venv, "given": "--lib"}


FORMS = {"server": server, "cluster": cluster, "inprocess": python_form, "memory": python_form, "page": page}


def summary(res, m):
    first, answer = res["first_followed_row_ms"], res["first_answer_ms"]
    install = next(s for s in res["steps"] if s["step"] == "install")
    mine_install = f"{install['ms'] / 1000:.1f} s" if install["ms"] is not None else f"given {res['given']}"
    lab_build = f"{LAB['first_build_min'][0]}-{LAB['first_build_min'][1]} min"
    from_ = "install" if install["ms"] is not None else "the script's start"
    rows = [
        ("first answer", f"{answer / 1000:.2f} s from " + from_, "-"),
        ("first followed row", "not this form's: no Kafka door" if first is None
         else f"{first / 1000:.2f} s from " + from_, "-"),
        ("install", mine_install, f"first build {lab_build}"),
        ("peak memory", f"{m['peak_rss_mb']} MB", f"{LAB['memory_gb']} GB"),
        ("processes", f"{m['processes']} (pondra: {m['pondra_processes']})", f"{LAB['services']} services"),
        ("disk", f"{m['disk_mb']} MB", f"{LAB['disk_gb']} GB"),
    ]
    print()
    print(f"{'summary':<20}{'this run':<36}the lab's stated setup")
    for name, mine, theirs in rows:
        print(f"{name:<20}{mine:<36}{theirs}")
    print(f"lab: {LAB['source']}")


def main(argv=None):
    ap = argparse.ArgumentParser(description="A new user's first hour with Pondra, scripted and timed.")
    ap.add_argument("--form", choices=sorted(FORMS), help="server, cluster, inprocess, memory or page (required)")
    src = ap.add_mutually_exclusive_group()
    src.add_argument("--wheel", help="install this wheel into a fresh venv (timed)")
    src.add_argument("--bin", help="run this pondra binary (no install; the server and cluster forms only)")
    src.add_argument("--lib", help="run with this built libpondra.so (no install; the inprocess and memory forms only)")
    ap.add_argument("--pkg", metavar="DIR", help="the page form's module folder (pondra_web.js, pondra_web_bg.wasm: web/pkg)")
    ap.add_argument("--rows", type=int, default=100000, help="rows of orders.csv (default 100000, at least 30)")
    ap.add_argument("--port", type=int, default=20900,
                    help="the node's HTTP port; the Kafka door is port + 1 (cluster: nodes at port, port + 2, port + 4)")
    ap.add_argument("--json", metavar="OUT", help="write the result as one JSON object")
    ap.add_argument("--keep", action="store_true", help="keep the temp folders")
    ap.add_argument("--child", choices=PY_FORMS, help=argparse.SUPPRESS)  # (the Python forms' child: internal)
    ap.add_argument("--t0", type=float, help=argparse.SUPPRESS)
    ap.add_argument("--work", help=argparse.SUPPRESS)
    a = ap.parse_args(argv)
    if a.child:
        a.form = a.child
        return child_main(a)
    if not a.form:
        ap.error("--form is required (server, cluster, inprocess, memory or page)")
    if a.form == "page":
        if not a.pkg:
            ap.error("--form page needs --pkg DIR (the folder holding pondra_web.js and pondra_web_bg.wasm)")
        if a.wheel or a.bin or a.lib:
            ap.error("--form page takes only --pkg: the module is a file, with no install, binary or library")
    else:
        if a.pkg:
            ap.error(f"--pkg is the page form's; --form {a.form} takes --wheel, or --bin (server, cluster) or --lib (inprocess, memory)")
        if not (a.wheel or a.bin or a.lib):
            ap.error("give --wheel, or --bin (server, cluster) or --lib (inprocess, memory)")
        if a.form in ("server", "cluster") and a.lib:
            ap.error(f"--lib is for the Python forms (inprocess, memory); --form {a.form} takes --wheel or --bin")
        if a.form not in ("server", "cluster") and a.bin:
            ap.error(f"--bin is the server and cluster forms'; --form {a.form} takes --wheel or --lib")
    if a.rows < 30:
        ap.error("--rows must be at least 30 (the view's days)")
    a.bin = os.path.abspath(a.bin) if a.bin else None
    a.lib = os.path.abspath(a.lib) if a.lib else None
    a.wheel = os.path.abspath(a.wheel) if a.wheel else None
    a.pkg = os.path.abspath(a.pkg) if a.pkg else None
    a.t0 = time.monotonic()
    a.work = tempfile.mkdtemp(prefix="first-hour-")
    sampler = a.sampler = Sampler()
    sampler.start()
    res, code = None, 0
    try:
        res = FORMS[a.form](a)
    except StepFailed:
        code = 1
    except Exception as e:
        print(f"FAIL {a.form}: {e}", flush=True)
        code = 1
    finally:
        sampler.quit.set()
        sampler.join()
    if code == 0:
        lake_mb = round(tree_bytes(res["lake"]) / MB, 1) if res["lake"] else 0.0
        venv_mb = round(tree_bytes(res["venv"]) / MB, 1) if res["venv"] else 0.0
        measures = {"peak_rss_mb": round(sampler.rss_max_kb / 1024, 1), "processes": sampler.procs_max,
                    "pondra_processes": sampler.pondra_max, "disk_mb": round(lake_mb + venv_mb, 1)}
        bin_version = None
        if res["binary"]:
            try:
                bin_version = run([res["binary"], "--version"], secs=20).strip()
            except (RuntimeError, OSError, subprocess.TimeoutExpired):
                bin_version = None
        summary(res, measures)
        parts = ([f"lake {lake_mb} MB"] if res["lake"] else []) + ([f"venv {venv_mb} MB"] if res["venv"] else [])
        print(f"(disk: {', '.join(parts) or 'nothing kept'})")
        if a.json:
            out = {"form": a.form, "steps": res["steps"], "first_answer_ms": res["first_answer_ms"],
                   "first_followed_row_ms": res["first_followed_row_ms"],
                   "peak_rss_mb": measures["peak_rss_mb"], "processes": measures["processes"],
                   "pondra_processes": measures["pondra_processes"], "disk_mb": measures["disk_mb"],
                   "lab": LAB, "bin_version": bin_version}
            with open(a.json, "w") as f:
                json.dump(out, f, indent=2)
                f.write("\n")
    if a.keep:
        print(f"kept: {a.work}")
    else:
        shutil.rmtree(a.work, ignore_errors=True)
    return code


if __name__ == "__main__":
    sys.exit(main())
