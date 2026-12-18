#!/usr/bin/env python3
"""A new user's first hour with Pondra, scripted and timed (redesign step 12, M1).

  python3 tools/first_hour.py --form server (--wheel PATH | --bin PATH) [--rows 100000] [--port 20900] [--json OUT] [--keep]

  --wheel   install into a fresh venv (python -m venv, then pip install the wheel); the step is timed
  --bin     a binary already built: no install (the install step reports ms null)
  --rows    rows of orders.csv (at least 30; the same every run: seeded)
  --port    the node's HTTP port; its Kafka door is port + 1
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

From the start step on (the install's own processes left out), a sampler thread (every 100 ms) watches the script's
descendant processes: the most at once, how many are pondra, the most their VmRSS sums to. At the end the lake's bytes (and the venv's) are counted.
"""
import argparse
import datetime
import json
import os
import random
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
            print(f"ok   {self.name:<22}{shown:>10}  {self.note}", flush=True)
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


def server(a):
    """The server form: one `pondra serve`, driven over HTTP and the Kafka door. Returns the steps and the headline."""
    import confluent_kafka as ck

    steps, node, errf = [], None, None
    binary = venv = None
    first_ms = None
    lake = os.path.join(a.work, "lake")
    try:
        with Step("install", a, steps, timed=bool(a.wheel)) as s:
            if a.wheel:
                venv = os.path.join(a.work, "venv")
                run([sys.executable, "-m", "venv", venv])
                run([os.path.join(venv, "bin", "python"), "-m", "pip", "install", "--quiet",
                     "--disable-pip-version-check", a.wheel])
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

        with Step("load a file", a, steps) as s:
            data, sums = make_orders(a.rows)
            put_file(a.port, "orders.csv", data)
            sql(a.port, "CREATE TABLE orders AS SELECT * FROM read_csv('orders.csv', header => true)")
            n = int(sql(a.port, "SELECT count(*) AS n FROM orders")[0]["n"])
            if n != a.rows:
                raise RuntimeError(f"orders has {n} rows, not {a.rows}")
            s.note = f"{n} rows from orders.csv ({len(data) // 1024} KB)"

        with Step("query", a, steps) as s:
            got = sql(a.port, "SELECT customer_id % 10 AS g, count(*) AS n, sum(amount) AS s "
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
            if total != a.rows:
                raise RuntimeError(f"the counts sum to {total}, not {a.rows}")
            s.note = f"{len(got)} groups; counts sum to {total}; sums equal the script's to the cent"

        with Step("a live view", a, steps) as s:
            sql(a.port, "CREATE MATERIALIZED VIEW daily AS SELECT CAST(placed AS DATE) AS day, count(*) AS n, "
                        "sum(amount) AS s FROM orders GROUP BY 1")
            sql(a.port, f"INSERT INTO orders VALUES ({a.rows + 1}, 1, 9.5, DATE '2026-12-01')")
            answered = time.monotonic()
            wait_for(lambda: [r["n"] for r in sql(a.port, "SELECT n FROM daily WHERE day = DATE '2026-12-01'")] == [1],
                     30, "the view row for 2026-12-01")
            lag = round((time.monotonic() - answered) * 1000)
            s.note = f"the INSERT's row in the view {lag} ms after its answer"

        with Step("a dashboard", a, steps) as s:
            # (dashboards come in 1.1: until then, as CREATE DASHBOARD's refusal says, a SQL file's Chart tab in the
            # console draws an answer. The file is saved to the workspace, read back, and run as the tab runs it.)
            put_file(a.port, "first-hour.sql", b"SELECT day, s FROM daily ORDER BY day\n")
            status, body = http(a.port, "GET", "/files/first-hour.sql")
            if status != 200:
                raise RuntimeError(f"GET /files/first-hour.sql answered {status}")
            rows = sql(a.port, body)
            if not isinstance(rows, list) or len(rows) != 31:
                raise RuntimeError(f"the SQL file gave {len(rows) if isinstance(rows, list) else rows!r} rows, not 31")
            s.note = f"a SQL file saved, read back and run as its Chart tab runs it: {len(rows)} rows, one a day"

        with Step("follow a Postgres table", a, steps) as s:
            sql(a.port, "CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR, city VARCHAR)")
            producer = ck.Producer({"bootstrap.servers": f"127.0.0.1:{a.port + 1}", "log_level": 0})  # no client log lines

            def dbz(op, before, after):
                return json.dumps({"schema": {}, "payload": {"op": op, "before": before, "after": after, "source": {}}})

            model = {}
            for i in range(1, 1001):  # the snapshot
                model[i] = {"id": i, "name": f"n{i}", "city": CITIES[i % 4]}
                producer.produce("customers", key=json.dumps({"id": i}), value=dbz("r", None, model[i]))
            if producer.flush(60):
                raise RuntimeError("the Kafka door did not take the snapshot within 60 s")
            count = lambda: int(sql(a.port, "SELECT count(*) AS n FROM customers")[0]["n"])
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
            got = sql(a.port, "SELECT id, name, city FROM customers ORDER BY id")
            want = [model[i] for i in sorted(model)]
            if got != want:
                bad = next((g, w) for g, w in zip(got, want) if g != w) if len(got) == len(want) else None
                raise RuntimeError(f"the table ({len(got)} rows) differs from the events ({len(want)}): {bad}")
            s.note = (f"first followed row at {first_ms} ms; {expect} rows equal the events "
                      f"(1000 snapshot, 100 new, 80 moved, 20 deleted)")

        with Step("keep its per-key history", a, steps) as s:
            sql(a.port, "CREATE MATERIALIZED VIEW customer_history (PRIMARY KEY (id)) WITH (scd = 2, track = (city)) "
                        "AS SELECT id, name, city FROM customers")
            history = lambda: sql(a.port, "SELECT city, __end_at IS NULL AS current FROM customer_history "
                                          "WHERE id = 1 ORDER BY __start_at")
            initial = model[1]["city"]
            prev = model[1]
            for versions, city in ((2, "rome"), (3, "oslo")):
                after = {"id": 1, "name": prev["name"], "city": city}
                producer.produce("customers", key=json.dumps({"id": 1}), value=dbz("u", prev, after))
                if producer.flush(30):
                    raise RuntimeError("the Kafka door did not take a move within 30 s")
                # (each move seen as a version before the next is sent: two in one commit would be one version)
                wait_for(lambda: len(history()) >= versions, 30, f"{versions} versions of id 1")
                prev = after
            rows = history()
            seen = [(r["city"], r["current"]) for r in rows]
            want_h = [(initial, False), ("rome", False), ("oslo", True)]
            if seen != want_h:
                raise RuntimeError(f"id 1's versions are {seen}, expected {want_h}")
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
    return {"steps": steps, "first_followed_row_ms": first_ms, "binary": binary, "lake": lake, "venv": venv}


FORMS = {"server": server}


def summary(res, m):
    first = res["first_followed_row_ms"]
    install = next(s for s in res["steps"] if s["step"] == "install")
    mine_install = f"{install['ms'] / 1000:.1f} s" if install["ms"] is not None else "given --bin"
    lab_build = f"{LAB['first_build_min'][0]}-{LAB['first_build_min'][1]} min"
    rows = [
        ("first followed row", f"{first / 1000:.2f} s from " + ("install" if install["ms"] is not None else "the script's start"), "-"),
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
    ap.add_argument("--form", choices=sorted(FORMS), required=True)
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--wheel", help="install this wheel into a fresh venv (timed)")
    src.add_argument("--bin", help="run this pondra binary (no install)")
    ap.add_argument("--rows", type=int, default=100000, help="rows of orders.csv (default 100000, at least 30)")
    ap.add_argument("--port", type=int, default=20900, help="the node's HTTP port; the Kafka door is port + 1")
    ap.add_argument("--json", metavar="OUT", help="write the result as one JSON object")
    ap.add_argument("--keep", action="store_true", help="keep the temp folders")
    a = ap.parse_args(argv)
    if a.rows < 30:
        ap.error("--rows must be at least 30 (the view's days)")
    a.bin = os.path.abspath(a.bin) if a.bin else None
    a.wheel = os.path.abspath(a.wheel) if a.wheel else None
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
        lake_mb = round(tree_bytes(res["lake"]) / MB, 1)
        venv_mb = round(tree_bytes(res["venv"]) / MB, 1) if res["venv"] else 0.0
        measures = {"peak_rss_mb": round(sampler.rss_max_kb / 1024, 1), "processes": sampler.procs_max,
                    "pondra_processes": sampler.pondra_max, "disk_mb": round(lake_mb + venv_mb, 1)}
        try:
            bin_version = run([res["binary"], "--version"], secs=20).strip()
        except (RuntimeError, OSError, subprocess.TimeoutExpired):
            bin_version = None
        summary(res, measures)
        print(f"(disk: lake {lake_mb} MB" + (f", venv {venv_mb} MB" if res["venv"] else "") + ")")
        if a.json:
            out = {"form": a.form, "steps": res["steps"], "first_followed_row_ms": res["first_followed_row_ms"],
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
