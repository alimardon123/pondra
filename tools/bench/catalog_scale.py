#!/usr/bin/env python3
"""The catalog at 100,000 tables (redesign step 5, piece 9: designs/redesign/redesign.md §4, "measured at
100,000 tables before it is changed"). It grows one lake's catalog in steps (1,000, 10,000, 50,000 and
100,000 tables, each made by CREATE TABLE … AS SELECT: one file each) and at each step measures:

- what one statement reads and writes: `pondra_catalog_records_total` around one INSERT into one table, one SELECT
  of one table (`select`) and one CREATE TABLE, the least of five tries, less what reading /metrics reads itself
  (`metrics_scrape_reads`), each try in a quiet moment; a node's own rounds read and write records too, shown as
  the idle rates, taken again after the follower's part (`leader_idle_later_*`: a grow's commits are let go after
  the grace, so the leader's rounds drain them for a couple of minutes after it);
- the leader's resident memory;
- a follower's start (to its first answer), its resident memory once settled, and its first query's latency;
- the leader's start again on the grown lake (to its first answer), and its resident memory once settled after it;
- the point lookup's p50 and p99 (GET /lookup on a keyed table of 100,000 rows), on the leader and the follower.

The write-set rule (§4) says a commit's records may not grow with the tables it doesn't touch: the commit rows
should read the same at every step. It changes nothing; it is the measure the other pieces are held to.

With `--monitors`, each step also measures the monitors' sweep (the job that keeps each table's statistics and counts
its key facts: hourly on the leader, a full look at every table when it first runs, daily, or after a failure). The
restarted leader runs with PONDRA_TEST_EVERY_SECS=10, so the sweep runs every ten seconds, and each run's time is its
job's own, from /metrics (`pondra_background_run_seconds_total{job="monitors"}`). `monitors_full` is the first run
from that start: a full look at every table. Then ten tables that hold key facts (`UNIQUE (k) NOT ENFORCED`, two
duplicate rows each, made at the first step) get one row each, right after a run ends, and the next run is measured
(`monitors_after_commits`: ten tables looked at, ten facts counted). `monitors_idle` is the run after that, with no
commit between. Then the leader starts once more without the test pace, so the rows after these, and the next step's,
measure a leader at its own paces, as a run without `--monitors` does. The bar: `monitors_after_commits` and
`monitors_idle` the same at every step (upkeep follows commits, not tables); `monitors_full` grows with the tables (it
is daily). (The catalog records read in a run's window are not given: right after a grow the leader's other rounds still
read the grow's leftovers in that window, until they are let go after the grace, see `leader_idle_later_*`.)

With `--links` (step 9's gate: "a declared link's check costs no scan of the referenced table per commit (a key lookup
on its index), measured at 100,000 tables; ... a whole-table rule costs no scan per commit"), three more tables are made
at the start: `linked` (k BIGINT REFERENCES kv (k) NOT ENFORCED, the default warn), `unlinked` (k BIGINT, nothing
declared) and `ruled` (k BIGINT with a whole-table rule, EXPECT (sum(k) >= 0), and kv's 100,000 keys as its rows). Each
step times one-row INSERTs (`commit_insert_linked` and `commit_insert_unlinked`: a key kv holds, so the warn counts
nothing; `commit_insert_orphan`: a key it doesn't hold, which the warn counts; `commit_insert_ruled`), with the object
store's reads beside the records (`object_reads`: a scan reads the table's files, a key lookup or a running total reads
none or a few). After the last step kv and ruled grow to `--parent` rows (one million by default) and the four are timed
again (`links_after_parent_grew`). The bar: the linked and ruled rows read and take the same at every step and after
the tables grew, a few records and requests above the unlinked row.

A CREATE TABLE reads its own records since piece 10c, so the four steps take about half an hour on 4 cores
(`logs/catalog-scale/`: each run's numbers, and docs/roadmap.md's row "Many tables in one lake").

  catalog_scale.py [--bin target/release/pondra] [--lake DIR | s3://bucket/prefix] [--steps 1000,10000,50000,100000]
                   [--workers 8] [--out results.json] [--monitors] [--links [--parent 1000000]]

For a bucket, the node takes AWS_ENDPOINT, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_REGION from the
environment (MinIO: AWS_ALLOW_HTTP=true)."""
import argparse, http.client, json, os, random, re, shutil, signal, statistics, subprocess, sys, tempfile, time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
ap = argparse.ArgumentParser()
ap.add_argument("--bin", default=os.path.join(HERE, "..", "..", "target", "release", "pondra"))
ap.add_argument("--lake", default="", help="a folder (made fresh when not given) or s3://bucket/prefix")
ap.add_argument("--steps", default="1000,10000,50000,100000")
ap.add_argument("--workers", type=int, default=8, help="requests making tables at once")
ap.add_argument("--port", type=int, default=9740)
ap.add_argument("--lookups", type=int, default=2000)
ap.add_argument("--out", default="")
ap.add_argument("--links", action="store_true", help="also measure a declared link's check and a whole-table rule at each step (commit_insert_linked, _unlinked, _orphan, _ruled, links_after_parent_grew)")
ap.add_argument("--parent", type=int, default=1_000_000, help="with --links: the rows kv and ruled grow to after the last step")
ap.add_argument("--monitors", action="store_true", help="also measure the monitors' sweep at each step (monitors_full, monitors_after_commits, monitors_idle)")
A = ap.parse_args()
STEPS = [int(s) for s in A.steps.split(",")]
OWNER = "catalog-scale-owner-key-0123456789"
ENV = {**os.environ, "PONDRA_OWNER_KEY": OWNER}
LOG = tempfile.mkdtemp(prefix="catalog-scale-logs-")
NODES = []


def call(port, method, path, body=None, timeout=600):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    c.request(method, path, body, {"x-pondra-owner": OWNER})
    r = c.getresponse()
    data = r.read()
    if r.status != 200:
        raise RuntimeError(f"{method} {path}: {r.status}: {data[:500]!r}")
    return data


def sql(port, q):
    return call(port, "POST", "/sql", q.encode())


def start(port, reader=False, extra=None):
    """A node on the lake, and the seconds to its first answer. `extra`: more of its environment."""
    args = [A.bin, "serve", "--dir", LAKE, "--addr", f"127.0.0.1:{port}"] + (["--reader"] if reader else [])
    t0 = time.perf_counter()
    p = subprocess.Popen(args, env={**ENV, **(extra or {})}, stdout=subprocess.DEVNULL, stderr=open(os.path.join(LOG, f"{port}.stderr"), "a"))
    NODES.append(p)
    while True:
        if p.poll() is not None:
            raise SystemExit(f"the node on {port} stopped: {open(os.path.join(LOG, f'{port}.stderr')).read()[-800:]}")
        try:
            sql(port, "SELECT 1")
            return p, time.perf_counter() - t0
        except (OSError, RuntimeError):
            time.sleep(0.02)


def stop(p):
    if p.poll() is None:
        p.send_signal(signal.SIGTERM)
        try:
            p.wait(60)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def rss_mb(pid):
    return round(next(int(l.split()[1]) for l in open(f"/proc/{pid}/status") if l.startswith("VmRSS")) / 1024, 1)


def rss_settled(pid, cap=60):
    """Resident memory once it stops moving (within 2% for three seconds): the allocator gives memory back over seconds."""
    last, still, end = None, 0, time.time() + cap
    while time.time() < end:
        now = rss_mb(pid)
        still = still + 1 if last is not None and abs(now - last) * 50 <= last else 0
        if still >= 3:
            break
        last = now
        time.sleep(1)
    return rss_mb(pid)


def records(port):
    m = call(port, "GET", "/metrics").decode()
    got = dict(re.findall(r'pondra_catalog_records_total\{op="(\w+)"\} (\S+)', m))
    return float(got.get("read", 0)), float(got.get("write", 0))


def object_reads(port):
    m = call(port, "GET", "/metrics").decode()
    got = re.search(r'pondra_object_requests_total\{op="read"\} (\S+)', m)
    return float(got.group(1)) if got else 0.0


def scrape(port):
    """What one read of /metrics reads itself (its per-table rows scan every table's record), with what the node
    read idle meanwhile: the least of five back-to-back reads. The rows below subtract it."""
    tries = []
    for _ in range(5):
        r0, w0 = records(port)
        r1, w1 = records(port)
        tries.append((r1 - r0, w1 - w0))
        time.sleep(0.2)
    return min(tries)


def quiet(port, base, secs=0.3, most=20):
    """Wait until the node reads and writes nothing of its own for `secs` (its rounds tiering new tables read records
    while a SELECT, which takes no lock they take, is timed; a pass that writes, a sweep's or retention's, would count
    inside a commit's), or `most` looks."""
    r0, w0 = records(port)
    for _ in range(most):
        time.sleep(secs)
        r1, w1 = records(port)
        if r1 - r0 - base[0] <= 0 and w1 - w0 - base[1] <= 0:
            return
        r0, w0 = r1, w1


def per_commit(port, statement, base, objects=False):
    """The records one commit reads and writes: the least of five, each in a quiet moment, less what reading /metrics
    read (`scrape`). With `objects`, also the object store's reads in that try (/metrics itself reads none)."""
    tries = []
    for i in range(5):
        quiet(port, base)
        o0 = object_reads(port) if objects else 0.0
        r0, w0 = records(port)
        t0 = time.perf_counter()
        sql(port, statement(i))
        took = time.perf_counter() - t0
        r1, w1 = records(port)
        o1 = object_reads(port) if objects else 0.0
        tries.append((r1 - r0 - base[0], w1 - w0 - base[1], took, o1 - o0))
        time.sleep(0.2)
    # (the try with the fewest records: the least a background pass added. A commit also carries the sequencer's
    # expiry of producers' marks that fell due, up to 10,000 a commit (`log.rs` `settle`): after a grow, each try has some)
    best = min(tries, key=lambda t: (t[0] + t[1], t[2]))
    row = {"reads": max(0, int(best[0])), "writes": max(0, int(best[1])), "p50_ms": round(statistics.median(t[2] for t in tries) * 1000, 2)}
    if objects:
        row["object_reads"] = int(min(t[3] for t in tries))
    return row


def links(port, base, parent_rows):
    """A one-row INSERT into a table with a declared link to kv, into one with none, one whose key kv doesn't hold
    (counted by the link's default warn), and one into a table with a whole-table rule: `per_commit` each, with the
    object store's reads."""
    held = lambda i: (i * 7919) % parent_rows + 1
    return {
        "commit_insert_linked": per_commit(port, lambda i: f"INSERT INTO linked VALUES ({held(i)})", base, objects=True),
        "commit_insert_unlinked": per_commit(port, lambda i: f"INSERT INTO unlinked VALUES ({held(i)})", base, objects=True),
        "commit_insert_orphan": per_commit(port, lambda i: f"INSERT INTO linked VALUES ({-1 - i})", base, objects=True),
        "commit_insert_ruled": per_commit(port, lambda i: f"INSERT INTO ruled VALUES ({held(i)})", base, objects=True),
    }


def idle_rate(port, base, secs=5):
    """The records an idle node reads and writes a second, its background passes'."""
    r0, w0 = records(port)
    time.sleep(secs)
    r1, w1 = records(port)
    return round(max(0.0, r1 - r0 - base[0]) / secs, 1), round(max(0.0, w1 - w0 - base[1]) / secs, 1)


def lookups(port):
    random.seed(1)
    keys = [random.randint(1, 100_000) for _ in range(A.lookups)]
    h = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    ts = []
    for k in keys:
        t0 = time.perf_counter()
        h.request("GET", f"/lookup/kv/{k}", headers={"x-pondra-owner": OWNER})
        r = h.getresponse()
        r.read()
        ts.append((time.perf_counter() - t0) * 1000)
        if r.status != 200:
            return {"error": f"{r.status}"}
    ts.sort()
    return {"p50_ms": round(statistics.median(ts), 3), "p99_ms": round(ts[int(len(ts) * 0.99)], 3)}


def monitors_mark(port):
    """The monitors' runs and their seconds, as /metrics has them now (one scrape)."""
    m = call(port, "GET", "/metrics").decode()
    runs = dict(re.findall(r'pondra_background_runs_total\{job="(\w+)"\} (\S+)', m)).get("monitors", 0)
    secs = dict(re.findall(r'pondra_background_run_seconds_total\{job="(\w+)"\} (\S+)', m)).get("monitors", 0)
    return float(runs), float(secs)


def monitors_next(port, mark, cap=3600):
    """The monitors' next run after `mark` (runs, seconds): its seconds, and how many runs were counted. Polls /metrics
    every 0.2 s until its runs rise."""
    runs0, secs0 = mark
    end = time.time() + cap
    while True:
        time.sleep(0.2)
        runs, secs = monitors_mark(port)
        if runs > runs0:
            return {"seconds": round(secs - secs0, 3), "runs": int(runs - runs0)}
        if time.time() > end:
            raise RuntimeError(f"the monitors did not run within {cap} s")


def monitors(port, first):
    """The three monitors' numbers for one start of the leader (see the docstring). `first`: make the key-fact tables.
    The node's counters begin at 0 at its start, and its first sweep begins before its first answer: `monitors_full` is
    that run's seconds, counted from 0. The commits go in right after a run ends, so the next run, its period later, sees
    all ten (a run's period counts from its last one's end)."""
    out = {"monitors_full": monitors_next(port, (0.0, 0.0))}
    keyed = [f"mk{i:02d}" for i in range(10)]
    if first:
        for t in keyed:
            sql(port, f"CREATE TABLE {t} (k BIGINT, v BIGINT, UNIQUE (k) NOT ENFORCED)")
            sql(port, f"INSERT INTO {t} VALUES (1, 1), (1, 2)")
    monitors_next(port, monitors_mark(port))  # (a run's end: the commits go in at the start of its period)
    mark = monitors_mark(port)
    for i, t in enumerate(keyed):
        sql(port, f"INSERT INTO {t} VALUES ({i + 2}, 0)")
    out["monitors_after_commits"] = monitors_next(port, mark)
    out["monitors_idle"] = monitors_next(port, monitors_mark(port))
    return out


def grow(port, have, want):
    def one(i):
        for attempt in range(5):
            try:
                return sql(port, f"CREATE TABLE IF NOT EXISTS t{i:06d} AS SELECT {i} AS x")
            except (OSError, RuntimeError):
                if attempt == 4:
                    raise
                time.sleep(0.5)
    t0 = time.perf_counter()
    with ThreadPoolExecutor(A.workers) as pool:
        list(pool.map(one, range(have, want)))
    return round((want - have) / (time.perf_counter() - t0), 1)


LAKE = A.lake or tempfile.mkdtemp(prefix="catalog-scale-")
out = {"bin": A.bin, "lake": "bucket" if LAKE.startswith("s3://") else "folder", "steps": []}
try:
    out["version"] = subprocess.run([A.bin, "--version"], capture_output=True, text=True).stdout.strip()
    leader, _ = start(A.port)
    sql(A.port, "CREATE TABLE kv (k BIGINT PRIMARY KEY, v VARCHAR)")
    sql(A.port, "INSERT INTO kv SELECT value, 'value ' || value FROM generate_series(1, 100000)")
    if A.links:
        sql(A.port, "CREATE TABLE linked (k BIGINT REFERENCES kv (k) NOT ENFORCED)")
        sql(A.port, "CREATE TABLE unlinked (k BIGINT)")
        sql(A.port, "CREATE TABLE ruled (k BIGINT, CONSTRAINT nonneg EXPECT (sum(k) >= 0))")
        sql(A.port, "INSERT INTO ruled SELECT k FROM kv")
    sql(A.port, "CHECKPOINT")
    have = 0
    for n in STEPS:
        rate = grow(A.port, have, n)
        have = n
        sql(A.port, "CHECKPOINT")
        row = {"tables": n, "tables_made_per_s": rate}
        base = scrape(A.port)
        row["metrics_scrape_reads"] = int(base[0])
        row["leader_idle_reads_per_s"], row["leader_idle_writes_per_s"] = idle_rate(A.port, base)
        row["commit_insert"] = per_commit(A.port, lambda i: f"INSERT INTO t{(i * 7919) % n:06d} VALUES (-1)", base)
        row["select"] = per_commit(A.port, lambda i: f"SELECT count(*) FROM t{(i * 104729) % n:06d}", base)  # (a statement's reads: the tables it names)
        row["commit_create"] = per_commit(A.port, lambda i: f"CREATE TABLE probe_{n}_{i} (x BIGINT)", base)
        if A.links:
            row.update(links(A.port, base, 100_000))
        row["leader_rss_mb"] = rss_settled(leader.pid)
        row["leader_lookup"] = lookups(A.port)
        follower, row["follower_start_s"] = start(A.port + 1, reader=True)
        t0 = time.perf_counter()
        sql(A.port + 1, f"SELECT x FROM t{n // 2:06d}")
        row["follower_first_query_ms"] = round((time.perf_counter() - t0) * 1000, 1)
        row["follower_rss_mb"] = rss_settled(follower.pid)
        row["follower_lookup"] = lookups(A.port + 1)
        stop(follower)
        # (the leader idle again, minutes after the grow: what its rounds keep doing once the grow's garbage went)
        row["leader_idle_later_reads_per_s"], row["leader_idle_later_writes_per_s"] = idle_rate(A.port, base)
        # (the leader again on the lake as grown: what a restart or a failover costs at this many tables)
        stop(leader)
        leader, row["leader_start_s"] = start(A.port, extra={"PONDRA_TEST_EVERY_SECS": "10"} if A.monitors else None)
        if A.monitors:  # (at once: the first sweep runs from the start, and rss_settled's seconds would pass it)
            row.update(monitors(A.port, first=n == STEPS[0]))
            # (and once more without the test pace: the rows after this one, and the next step's, measure a leader whose
            # jobs keep their own periods, as an unflagged run's does)
            stop(leader)
            leader, row["leader_start_s"] = start(A.port)
        row["leader_restarted_rss_mb"] = rss_settled(leader.pid)
        out["steps"].append(row)
        print(json.dumps(row), flush=True)
    if A.links:
        # (the parent and the ruled table ten times bigger: a scan per commit would read ten times more, a key lookup and a
        # running total read the same)
        t0 = time.perf_counter()
        sql(A.port, f"INSERT INTO kv SELECT value, 'value ' || value FROM generate_series(100001, {A.parent})")
        sql(A.port, f"INSERT INTO ruled SELECT value FROM generate_series(100001, {A.parent})")
        sql(A.port, "CHECKPOINT")
        grew = {"parent_rows": A.parent, "parent_grew_s": round(time.perf_counter() - t0, 1)}
        base = scrape(A.port)
        grew.update(links(A.port, base, A.parent))
        out["links_after_parent_grew"] = grew
        print(json.dumps(grew), flush=True)
finally:
    for p in NODES:
        stop(p)
    if not A.lake:
        shutil.rmtree(LAKE, ignore_errors=True)
    if A.out:
        json.dump(out, open(A.out, "w"), indent=1)
    print(json.dumps(out, indent=1))
