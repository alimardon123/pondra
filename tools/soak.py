#!/usr/bin/env python3
"""A soak (C4, ADR-039): a cluster under steady load for hours, its nodes stopped and killed now
and then, and what drifts over time measured.

  soak.py [--hours 24 | --minutes 10] [--nodes 3] [--rate 500] [--s3] [--out soak.json]
          [--resume STATE] [--save STATE]

  Steady ingest: producers append to `ev` at --rate rows a second in all, each batch once (a
  producer's sequence, retried on any live node until acknowledged); an upserting producer keeps
  `kv`, 1,000 keys, against a model; two views follow `ev` (a GROUP BY and a filter); readers ask
  every node that each producer's batches are a prefix with no gaps. Tiering, merging and
  compaction run as they do by default. Every --failover-mins one node goes, in turn: the leader
  stopped (SIGTERM: drained, stepping down), the leader killed (kill -9), a follower stopped, a
  follower killed; it starts again a moment later (by default 8 times a run, at most hourly).

  Each minute it writes a line to --timeline: every node's resident memory (and its anonymous memory by
  kind of mapping: glibc's heaps, thread stacks, the rest, and the rest's huge and lazily freed pages and
  largest mappings; with jemalloc's statistics built in, its count), its threads, its queries (running, waiting, finished, failed, the seconds they took, how many spread over the nodes) and the query memory they hold, the
  leader's rows not yet tiered and its commit times, the longest a batch waited for its
  acknowledgement, the lake's objects (a folder's; a bucket's every 30 minutes).

  At the end the load stops and it checks: every acknowledged batch once and `kv` as the model,
  on every node; no read torn (each producer's batches a prefix); writes going on through every stop
  (no batch waited a minute for its acknowledgement, counting one still waiting); the views equal
  their rows; the log drained (no rows left untiered within two minutes); memory flat (each node
  process that lived ten samples: its own memory, less its caches (the hot columns, and what
  `pondra_cache_bytes` counts), the lower quartile of the last tenth of its life within 1.5x of its
  second tenth's, after the warm-up, plus 64 MB). It reports the
  lake's objects (data files, log segments, the catalog's) and every stop's longest wait, with when
  the node exited and, for a leader, when another led.
  Prints the checks as JSON (and writes them to --out) and exits 1 if one fails. It prices what the
  bucket was asked and holds at S3's and R2's list prices (tools/prices.py): dollars a month at this load.

--s3: the lake is s3://$PONDRA_BUCKET/soak-<id> (AWS_* point at R2, MinIO or tools/sim_r2.py),
deleted at the end unless --keep. The nodes' logs stay in the run's folder (/tmp/pondra-soak-*) either way.

Legs (a day where a machine lasts six hours: GitHub's runners, soak.yml): --save ends a leg with
its checks, stops the nodes (followers, then the leader: drained, stepping down) and writes what
the next leg needs (the lake, every producer's acknowledged batches, the model, the time so far) to
STATE, keeping the lake; --resume STATE starts the next on that lake, the load going on where it
stopped. The lake lives the whole day; each node process lives a leg at most. A leg whose memory
drifted, whose reads were torn or whose writes stalled still saves when its lake holds every batch,
so the day goes on and is checked whole (on 10-25 a torn read stopped a day after 3 legs of 5).
--steady stops and kills no node: each node process lives the whole leg, which is what memory over
hours is measured on (the day's last leg: soak.yml).
"""
import argparse, collections, json, os, random, re, shutil, sys, tempfile, threading, time, uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from upgrade_check import Load, Node, stop_all, until  # noqa: E402  (the same nodes and load)
from prices import LABEL, OPS, PRICES, dollars_a_month  # noqa: E402  (what the bucket's requests cost)

HERE = os.path.dirname(os.path.abspath(__file__))


def status_of(n, key):
    """A field of a node's /proc status (Linux) as a number (kB for a size), or None."""
    try:
        with open(f"/proc/{n.p.pid}/status") as f:
            return next(int(l.split()[1]) for l in f if l.startswith(key + ":"))
    except (OSError, StopIteration, AttributeError):
        return None


def cpu():
    """The machine's CPU time so far (Linux /proc/stat, in ticks): (busy, stolen, all), or None. Stolen is
    what the hypervisor gave another machine: a runner slow for its neighbours, not for Pondra."""
    try:
        with open("/proc/stat") as f:
            t = [int(v) for v in f.readline().split()[1:9]]  # (user nice system idle iowait irq softirq steal)
        return sum(t) - t[3] - t[4] - t[7], t[7], sum(t)
    except (OSError, ValueError, IndexError):
        return None


def machine():
    """What the soak ran on (Linux): its CPU's model, cores and memory, so legs on different runners can be told apart."""
    def first(path, key):
        try:
            with open(path) as f:
                return next((l.split(":", 1)[1].strip() for l in f if l.startswith(key)), None)
        except OSError:
            return None
    mem = first("/proc/meminfo", "MemTotal")
    return {"cpu": first("/proc/cpuinfo", "model name"), "cores": os.cpu_count(), "memory_gb": mem and round(int(mem.split()[0]) / 2**20, 1)}


def rss_mb(n, kind="VmRSS"):
    """A node's resident memory (Linux), or None; `RssAnon`: its own, without the pages of the
    binary's code, which the kernel maps from the file (about 130 MB once the paths have run)."""
    kb = status_of(n, kind)
    return None if kb is None else kb // 1024


def maps_mb(n):
    """A node's anonymous memory by kind of mapping (Linux), or None: glibc's (its main heap, and the arenas it
    reserves 64 MB at a time, aligned to 64 MB: what C libraries such as aws-lc and zstd allocate), thread
    stacks (8 MB each) and the rest (jemalloc's, mostly). jemalloc's heap profile sees only the rest: on R2 a
    node's resident memory grew ~170 MB past what its live allocations held (reviews/soak-heap-0fa48fb.md), and
    120–245 MB past what jemalloc holds (reviews/soak-heap-3a9250e.md). So the rest also says what kind of pages it
    holds: `huge` (joined into huge pages by the kernel), `lazy` (freed lazily, MADV_FREE, not yet taken back),
    how many mappings it is (`maps`) and its five largest by resident size (`top`, [size, resident] in MB)."""
    try:
        with open(f"/proc/{n.p.pid}/smaps") as f:
            lines = f.read().splitlines()
    except (OSError, AttributeError):
        return None
    maps = []  # [start, end, permissions, name, resident kB, huge-page kB, lazily freed kB]
    fields = {"Rss:": 4, "AnonHugePages:": 5, "LazyFree:": 6}
    for line in lines:
        m = re.match(r"^([0-9a-f]+)-([0-9a-f]+) (\S+) \S+ \S+ \S+\s*(.*)$", line)
        if m:
            maps.append([int(m[1], 16), int(m[2], 16), m[3], m[4].strip(), 0, 0, 0])
        elif maps and line.split(" ", 1)[0] in fields:
            maps[-1][fields[line.split(" ", 1)[0]]] = int(line.split()[1])
    kb = {"glibc": 0, "stacks": 0, "rest": 0, "huge": 0, "lazy": 0}
    rest = []  # [size kB, resident kB] of each mapping of the rest
    arena = 64 << 20
    for i, (lo, hi, _, name, rss, huge, lazy) in enumerate(maps):
        if name not in ("", "[heap]", "[stack]"):
            continue  # (a file's pages, or the kernel's: not the node's own)
        after = maps[i + 1] if i + 1 < len(maps) else None
        # An arena is used from its start, the rest of its 64 MB held back with no access (---p).
        reserved = lo % arena == 0 and (hi - lo == arena or (after and after[0] == hi and after[2].startswith("---") and after[1] - lo == arena))
        kind = "glibc" if name == "[heap]" or reserved else "stacks" if name == "[stack]" or 8188 << 10 <= hi - lo <= 8200 << 10 else "rest"
        kb[kind] += rss
        if kind == "rest":
            kb["huge"] += huge
            kb["lazy"] += lazy
            rest.append([(hi - lo) >> 10, rss])
    top = [[size // 1024, rss // 1024] for size, rss in sorted(rest, key=lambda m: -m[1])[:5]]
    return {**{k: v // 1024 for k, v in kb.items()}, "maps": len(rest), "top": top}


def gauges(x):
    """A node's `/metrics`, {name with its labels: value}, or {}."""
    try:
        text = x.get("/metrics", timeout=10).decode()
        return {l.rsplit(" ", 1)[0]: float(l.rsplit(" ", 1)[1]) for l in text.splitlines() if l.startswith("pondra_")}
    except Exception:
        return {}


def caches_mb(got):
    """What each cache of a node is charged, MB, by name, largest first: those of 1 MB and more (`cache_mb` is their sum with
    the rest). Beside the heap, it says which one holds more than its charge."""
    each = {k.split('"')[1]: round(v / 2**20) for k, v in got.items() if k.startswith("pondra_cache_bytes{")}
    return dict(sorted(((k, v) for k, v in each.items() if v), key=lambda x: -x[1]))


def allocator_mb(g):
    """jemalloc's own count from a node's `gauges` (allocated, active, resident), in MB: only a build with jemalloc's
    statistics reports it (`binary: heap`). Beside `anon_mb` it says whether the heap grew or pages were held."""
    key = lambda k: f'pondra_allocator_bytes{{kind="{k}"}}'
    return {k: round(g[key(k)] / 2**20) for k in ("allocated", "active", "resident", "metadata", "retained") if key(k) in g} or None


def requests_of(g):
    """A node's object requests so far, {op: count}, from its `gauges`: the ops it reports."""
    key = lambda op: f'pondra_object_requests_total{{op="{op}"}}'
    return {op: int(g[key(op)]) for op in OPS if key(op) in g}


def objects(lake):
    """The lake's objects: {"all": n, "data": n, "log": n, "catalog": n, "mb": size} (a bucket listed once)."""
    if lake.startswith("s3://"):
        import boto3
        bucket, prefix = lake[5:].split("/", 1)
        s3 = boto3.client("s3", endpoint_url=os.environ.get("AWS_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT"))
        keys = [(o["Key"][len(prefix) + 1:], o["Size"]) for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix + "/") for o in page.get("Contents", [])]
    else:
        keys = []
        for d, _, fs in os.walk(lake):
            for f in fs:
                path = os.path.join(d, f)
                try:
                    keys.append((os.path.relpath(path, lake), os.path.getsize(path)))
                except OSError:  # (tiering deletes files: one gone since the walk)
                    pass
    count = collections.Counter(k.split("/")[0] for k, _ in keys)
    return {"all": len(keys), "data": count["data"], "log": count["log"], "catalog": count["catalog"], "mb": round(sum(size for _, size in keys) / 2**20, 1)}


class Upserts(threading.Thread):
    """One producer upserting `kv` (1,000 keys), each batch once; the model is what was acknowledged."""

    def __init__(self, nodes, rate, model=None, seq=0):
        super().__init__(daemon=True)
        self.nodes, self.rate, self.model, self.stop_, self.seq = nodes, rate, model or {}, threading.Event(), seq

    def run(self):
        while not self.stop_.is_set():
            self.seq += 1
            rows = {random.randrange(1000): self.seq * 10 + i for i in range(10)}
            body = "".join(json.dumps({"k": k, "v": v}) + "\n" for k, v in rows.items())
            t0 = time.time()
            while True:  # (until acknowledged, as `Load`'s: a batch given up on may still have committed)
                try:
                    random.choice(self.nodes).call("POST", f"/append/kv?producer=upserts&seq={self.seq}", body, timeout=20)
                    self.model.update(rows)
                    break
                except Exception:
                    time.sleep(0.1)
            time.sleep(max(0.0, t0 + 1 / self.rate - time.time()))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--hours", type=float, default=0)
    ap.add_argument("--minutes", type=float, default=10)
    ap.add_argument("--nodes", type=int, default=3)
    ap.add_argument("--rate", type=int, default=500, help="rows a second into `ev`, in all")
    ap.add_argument("--batch", type=int, default=20, help="rows a batch (each batch is a commit: on a bucket, about an object write)")
    ap.add_argument("--failover-mins", type=float, default=0, help="a node stopped or killed this often (default: 8 times a run, at most hourly)")
    ap.add_argument("--steady", action="store_true", help="no node stopped or killed: each node process lives the whole run")
    ap.add_argument("--bin", default=os.environ.get("PONDRA_BIN", os.path.join(HERE, "..", "target", "release", "pondra")))
    ap.add_argument("--s3", action="store_true")
    ap.add_argument("--keep", action="store_true", help="keep the lake and logs")
    ap.add_argument("--port", type=int, default=9760)
    ap.add_argument("--out", default="soak.json")
    ap.add_argument("--timeline", default="soak-timeline.jsonl")
    ap.add_argument("--resume", help="a leg's STATE: go on with its lake")
    ap.add_argument("--save", help="end this leg: keep the lake, and write what the next needs here")
    A = ap.parse_args()
    was = json.load(open(A.resume)) if A.resume else {"elapsed": 0, "moves": 0, "legs": []}
    secs = A.hours * 3600 if A.hours else A.minutes * 60
    every = A.failover_mins * 60 or min(3600, secs / 8)
    work = tempfile.mkdtemp(prefix="pondra-soak-")
    lake = was.get("lake") or (f"s3://{os.environ['PONDRA_BUCKET']}/soak-{uuid.uuid4().hex[:8]}" if A.s3 else os.path.join(work, "lake"))
    binary = os.path.abspath(A.bin)
    nodes = [Node(binary, lake, A.port + i, work, tier_secs=10).start() for i in range(A.nodes)]
    first = nodes[0]
    if not A.resume:
        first.post("/tables/ev", json.dumps([["producer", "Utf8"], ["seq", "Int64"], ["i", "Int64"]]))
        first.q("CREATE TABLE kv (k BIGINT PRIMARY KEY, v BIGINT)")
        first.q("CREATE MATERIALIZED VIEW per_producer AS SELECT producer, count(*) AS n, max(seq) AS mx FROM ev GROUP BY producer")
        first.q("CREATE MATERIALIZED VIEW tens AS SELECT producer, seq, i FROM ev WHERE i = 0 AND seq % 10 = 0")
    until(lambda: all(x.q("SELECT count(*) AS n FROM ev") for x in nodes), 120)
    live = list(nodes)
    producers, size = 4, A.batch
    load = Load(live, "ev", producers=producers, readers=2, size=size, rate=max(0.1, A.rate / producers / size), acked=was.get("acked")).start()
    ups = Upserts(live, rate=2, model={int(k): v for k, v in was.get("kv", {}).items()}, seq=was.get("kv_seq", 0))
    ups.start()
    role = lambda x: x.get("/stats", timeout=5)["role"]
    # (a node that restarts to rejoin the cluster execs itself: a new process under the same pid, so each
    # one is told apart by how many such restarts its log holds)
    images = lambda x: sum("restarting to rejoin" in line for line in open(x.log, errors="replace")) if os.path.exists(x.log) else 0
    timeline, moves, start = open(A.timeline, "w"), [], time.time()
    kinds = [("leader", "term"), ("leader", "kill"), ("follower", "term"), ("follower", "kill")]
    next_move, last_list, samples, last, mark = start + (secs + 1 if A.steady else every), 0, [], {}, start
    ticks = cpu()
    while time.time() - start < secs:
        time.sleep(max(0, mark + (60 if secs > 600 else 10) - time.time()))
        leader = next((x for x in live if role_or(x, role) == "leader"), None)
        stats = leader.get("/stats", timeout=10) if leader else {}
        got = {x.port: gauges(x) for x in live}
        for x in live:  # (a mark in each node's log, so its lines can be put beside the timeline's)
            with open(x.log, "a") as f:
                f.write(f"--- soak at {round(was['elapsed'] + time.time() - start)} s\n")
        listed, counts = None, {p: requests_of(g) for p, g in got.items()}
        # (a node started again counts from 0: its requests since are its count)
        deltas = collections.Counter()
        for p, ops in counts.items():
            for op, n in ops.items():
                before = last.get((p, op), 0)
                deltas[op] += (n - before if n >= before else n)
        span = time.time() - (samples[-1]["at"] if samples else start)
        last.update({(p, op): n for p, ops in counts.items() for op, n in ops.items()})
        reported = {op for ops in counts.values() for op in ops}
        rates = {op: round(deltas[op] / max(span, 1), 1) for op in OPS if op in reported}
        made = deltas["write"]
        now_ticks = cpu()
        used = ticks and now_ticks and [b - a for a, b in zip(ticks, now_ticks)]
        ticks = now_ticks
        if not A.s3 or time.time() - last_list > 1800:
            listed, last_list = objects(lake), time.time()
        line = {"t": round(was["elapsed"] + time.time() - start), "at": time.time(), "object_writes_per_s": round(made / max(span, 1), 1), "requests_per_s": rates, "rss_mb": {x.port: rss_mb(x) for x in live}, "anon_mb": {x.port: rss_mb(x, "RssAnon") for x in live}, "maps_mb": {x.port: maps_mb(x) for x in live}, "threads": {x.port: status_of(x, "Threads") for x in live}, "jemalloc_mb": {p: allocator_mb(g) for p, g in got.items()}, "hot_mb": {p: round(g.get("pondra_hot_bytes", 0) / 2**20) for p, g in got.items()}, "cache_mb": {p: round(sum(v for k, v in g.items() if k.startswith("pondra_cache_bytes")) / 2**20) for p, g in got.items()}, "caches_mb": {p: caches_mb(g) for p, g in got.items()}, "queries": {p: [int(g.get(f"pondra_queries_{k}", 0)) for k in ("running", "waiting", "total")] + [int(g.get("pondra_query_errors_total", 0))] for p, g in got.items()}, "query_s": {p: round(g.get("pondra_query_seconds_total", 0), 1) for p, g in got.items()}, "spread": {p: int(g.get("pondra_spread_queries_total", 0)) for p, g in got.items()}, "query_mb": {p: round(g.get("pondra_memory_reserved_bytes", 0) / 2**20) for p, g in got.items()}, "reads": load.reads[0], "hwm": {x.port: hwm_of(x) for x in live}, "pids": {x.port: x.p.pid for x in live}, "images": {x.port: images(x) for x in live},
                "untiered_rows": stats.get("untiered_rows"), "commit_ms_p95": stats.get("commit_ms_p95"),
                "longest_ack_s": load.longest(mark), "acked": sum(load.acked.values()),
                "torn": len(load.torn), **({"objects": listed} if listed else {}),
                **({"cpu_pct": {"busy": round(100 * used[0] / used[2], 1), "stolen": round(100 * used[1] / used[2], 1)}} if used and used[2] else {})}
        for m in moves:  # (a stop's longest wait, once its batches have all been answered)
            if "window" in m and m["window"][1] < mark and not load.waiting(*m["window"]):
                m["longest_ack_s"] = load.longest(*m.pop("window"))
        mark = time.time()  # (the next line's waits start here: a stop below counts in it)
        samples.append(line)
        timeline.write(json.dumps(line) + "\n")
        timeline.flush()
        if time.time() >= next_move and len(live) == A.nodes:
            who, how = kinds[(was["moves"] + len(moves)) % len(kinds)]
            x = next((y for y in live if (role_or(y, role) == "leader") == (who == "leader")), None)
            if x:
                t0 = time.time()
                live.remove(x)
                x.stop(how)
                # (a leader's stop splits its followers' wait in two: its own steps until it exits, then a follower
                # taking the term and opening the lake as its leader)
                times = {"exited_s": round(time.time() - t0, 2)}
                if who == "leader" and until(lambda: any(y.get("/stats", timeout=2)["role"] == "leader" for y in live), 60, 0.1):
                    times["led_s"] = round(time.time() - t0, 2)
                time.sleep(2)
                y = Node(binary, lake, x.port, work, tier_secs=10).start()
                until(lambda: y.plain("GET", "/ready")[0] == 200, 60)
                live.append(y)
                moves.append({"at_s": round(was["elapsed"] + t0 - start), "node": f"{who} {x.port}", "how": "stopped" if how == "term" else "killed", **times, "window": (t0 - 0.5, time.time())})
            next_move += every
    ups.stop_.set()
    for m in moves:
        if "window" in m:
            m["longest_ack_s"] = load.longest(*m.pop("window"))
    # (asked of the leader: it holds every commit it acknowledged, a follower a moment later)
    leader = next(x for x in live if role_or(x, role) == "leader")
    result = load.finish(leader)
    ups.join(30)
    checks, info = {}, {"machine": machine(), "moves": moves, **{k: v for k, v in result.items() if k != "reads"}, "reads": result["reads"]}
    drained = until(lambda: leader.get("/stats")["untiered_rows"] == 0, 120, step=2)
    same = lambda sql: all(x.q(sql) == live[0].q(sql) for x in live)
    kv = {r["k"]: r["v"] for r in live[0].q("SELECT k, v FROM kv")}
    # (…and on every node once the log drained: a batch lost from the tail would leave no gap)
    held = lambda x: sorted((r["producer"], r["n"]) for r in x.q("SELECT producer, count(*) AS n FROM ev GROUP BY producer"))
    everywhere = all(held(x) == sorted((p, seq * size) for p, seq in load.acked.items()) for x in live)
    checks["every acknowledged batch once, on every node"] = not result["lost or twice"] and everywhere
    checks["no torn read: every read saw each producer's batches as a prefix"] = not result["torn reads"]
    checks["the keyed table equals its model, on every node"] = kv == ups.model and same("SELECT k, v FROM kv ORDER BY k")
    checks["the views equal their rows, on every node"] = (live[0].q("SELECT * FROM per_producer ORDER BY producer") == live[0].q("SELECT producer, count(*) AS n, max(seq) AS mx FROM ev GROUP BY producer ORDER BY producer")
                                                         and live[0].q("SELECT count(*) AS n FROM tens") == live[0].q("SELECT count(*) AS n FROM ev WHERE i = 0 AND seq % 10 = 0")
                                                         and same("SELECT count(*) AS n FROM ev") and same("SELECT * FROM per_producer ORDER BY producer"))
    checks["the log drains: no rows left untiered two minutes after the load"] = bool(drained)
    # Memory: each process's own (a node started again, or restarted in place, is another) over its life, if it lived ten
    # samples: the lower quartile of its last tenth against that of its second (the first is warm-up),
    # less its hot columns: a cache of the columns read lately, which grows with the tables up to
    # its own limit (hot.rs) and gives memory back past three fifths of the machine; and less the
    # node's other bounded caches (`pondra_cache_bytes`: objects' byte ranges, log rows, answers,
    # the catalog's blocks, files' footers and statistics), which fill up to their limits.
    # The lower quartile, not the median: a sample a minute sometimes lands in a burst of work (a
    # merge, a query) in the ten seconds before jemalloc gives it back, and on R2's leg 1 (#102's
    # build) such bursts were 200-400 MB a minute apart. A burst raises a sample; memory kept
    # raises them all, the lowest too.
    lives = collections.defaultdict(list)
    for s in samples:
        for port, pid in s["pids"].items():
            own = s.get("anon_mb", s["rss_mb"]).get(port)
            if own:
                lives[(port, pid, s.get("images", {}).get(port, 0))].append(own - s.get("hot_mb", {}).get(port, 0) - s.get("cache_mb", {}).get(port, 0))
    low = lambda xs: sorted(xs)[len(xs) // 4]
    drift = {f"{port} (pid {pid}{f', after {n} restarts in place' if n else ''})": {"early_mb": low(xs[len(xs) // 10:max(2, 2 * len(xs) // 10)]), "late_mb": low(xs[-max(1, len(xs) // 10):]), "samples": len(xs)}
             for (port, pid, n), xs in lives.items() if len(xs) >= 10}
    info["memory"] = drift
    info["hot columns at the end, MB"] = samples[-1].get("hot_mb") if samples else None
    info["caches at the end, MB"] = samples[-1].get("cache_mb") if samples else None
    info["anonymous memory by kind at the end, MB (glibc's heaps, thread stacks, the rest: jemalloc's)"] = samples[-1].get("maps_mb") if samples else None
    checks["memory flat (its own, less its caches): each node's last tenth within 1.5x (+64 MB) of its second (lower quartiles)"] = bool(drift) and all(d["late_mb"] <= d["early_mb"] * 1.5 + 64 for d in drift.values())
    end = objects(lake)
    info["objects at the end"] = end
    info["object writes a second (every node)"] = round(sum(s["object_writes_per_s"] for s in samples[1:]) / max(1, len(samples) - 1), 1)
    rates = {op: round(sum(s["requests_per_s"].get(op, 0) for s in samples[1:]) / max(1, len(samples) - 1), 1) for op in sorted({op for s in samples for op in s.get("requests_per_s", {})})}
    info["bucket requests a second (every node)"] = rates
    gb = end.get("mb", 0) / 1024
    cost = lambda w: {"requests": round(dollars_a_month(rates, 0, w), 2), "storage": round(dollars_a_month({}, gb, w), 2), "total": round(dollars_a_month(rates, gb, w), 2)}
    # (a build before reads were counted reports none: its requests' price leaves them out, and says so)
    info["dollars a month (list prices)"] = {"prices": LABEL, "stored_gb": round(gb, 3), **{w: cost(w) for w in PRICES}, **({} if "read" in rates else {"note": "this build doesn't count reads (GET, HEAD): requests leave them out"})}
    # (a move's wait counts once its batches were answered: a sample's, only the batches sent since the one before)
    info["longest wait for an acknowledgement, s"] = max([s["longest_ack_s"] for s in samples] + [m.get("longest_ack_s", 0) for m in moves], default=0)
    checks["writes go on through every stop: no batch waited a minute for its acknowledgement"] = info["longest wait for an acknowledgement, s"] < 60
    info["minutes"] = round((time.time() - start) / 60, 1)
    # (followers first: the leader then drains, steps down, and the next leg's nodes lead at once)
    [x.stop() for x in sorted(live, key=lambda x: role_or(x, role) == "leader")]
    ok = all(checks.values())
    # (what the lake holds: memory drifting, a torn read or a stall leaves it whole, so the day goes on)
    correct = all(v for k, v in checks.items() if not k.startswith(("memory", "no torn read", "writes go on")))
    legs = was["legs"] + [{"ok": ok, "checks": checks, "minutes": info["minutes"]}]
    out = {"ok": ok and all(leg["ok"] for leg in legs), "checks": checks, "info": info, "lake": lake, **({"legs": legs} if len(legs) > 1 or A.save else {})}
    json.dump(out, open(A.out, "w"), indent=1)
    print(json.dumps(out, indent=1))
    if A.save and correct:
        json.dump({"lake": lake, "acked": dict(load.acked), "kv": ups.model, "kv_seq": ups.seq, "elapsed": was["elapsed"] + time.time() - start,
                   "moves": was["moves"] + len(moves), "legs": legs}, open(A.save, "w"))
    elif not A.keep:
        remove(lake)
        if ok:  # (the nodes' logs stay, a passed day's last leg's too: soak-leg.yml keeps them beside its results)
            for p in os.listdir(work):
                if not p.endswith(".log"):
                    (shutil.rmtree if os.path.isdir(os.path.join(work, p)) else os.remove)(os.path.join(work, p))
    if not ok:
        print(f"(node logs kept in {work})", file=sys.stderr)
    sys.exit(0 if ok else 1)


def remove(lake):
    """The lake, gone (a bucket's prefix: every object under it)."""
    if not lake.startswith("s3://"):
        return shutil.rmtree(lake, ignore_errors=True)
    import boto3
    bucket, prefix = lake[5:].split("/", 1)
    s3 = boto3.client("s3", endpoint_url=os.environ.get("AWS_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT"))
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix + "/"):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": keys})


def hwm_of(x):
    """The newest commit a node has heard of (`/stats`), or None: a follower whose stream stopped stays put."""
    try:
        return x.get("/stats", timeout=5)["hwm"]
    except Exception:
        return None


def role_or(x, role):
    try:
        return role(x)
    except Exception:
        return None


if __name__ == "__main__":
    try:
        main()
    finally:
        stop_all()
