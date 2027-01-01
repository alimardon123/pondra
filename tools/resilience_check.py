#!/usr/bin/env python3
"""Pondra under failure, each way it runs, with writers and readers going the whole time. Every
part checks the same three things through its faults: every acknowledged batch is there exactly
once on every node, no read was torn or went back in time, and the cluster takes writes again
once the fault is gone (how long it took is in `info`).

- **storage**: three nodes on a bucket, each through its own `faulty_s3.py`: requests answered
  500 and 503, PUTs applied and their replies lost, requests slowed and held, the bucket down for
  longer than a leader's lease. Before the faults, a glob of files outside the lake spread over the
  nodes: each reads only its share of the files, and the answer is one node's.
- **cutoff**: the leader alone cut off from the bucket while the others reach it: another leads.
- **catalog**: the leader's catalog compactor answered one 409 by the bucket, as R2 answered it
  on 10-25 (the compactor stopped for good, the leader went on, and its catalog went 26 minutes
  unflushed): the catalog is compacted and flushed again within a minute, by whichever node leads.
- **restart**: on a bucket as slow as R2, the leader killed and started again 2 s later, as its
  service starts it (and as a container does, with a new temp folder): the next term is led, and
  no node opens the lake as leader only to be fenced by another.
- **clients**: the Python and JavaScript clients given every node's address, through a leader
  killed, a follower killed, a leader killed and back: no call fails; a transaction keeps to its
  node.
- **doors**: psycopg (a DSN of every host) and an idempotent librdkafka producer through a leader
  and a follower killed: every committed INSERT and every delivered record there once.
- **flight**: pyarrow's Flight client through a leader and a follower killed: DoPut batches
  acknowledged once, DoGet reads never torn, and the table's log followed as a stream, resumed on
  another node, seeing every batch once.
- **disk**: three nodes on a lake on local disk, and the disk full: reads go on, writes wait, and
  every one lands once when there is room.
- **cache**: three nodes on a bucket (replicated acks), their cache disk full: nothing stops.
- **acks**: three nodes on a slow bucket with the default acks (replicated from 3 nodes): a write is acknowledged
  before the bucket has it, and a session's `SET ack = 'durable'` is answered once the bucket has each write.
- **server**: `pondra serve --lakes` killed twice under the Python client and psycopg (its databases'
  nodes are in its process).
- **cli**: `pondra sql` killed mid-INSERT, on local disk and a bucket, with a node and without.

  resilience_check.py [storage] [cutoff] [catalog] [restart] [clients] [doors] [flight] [disk] [cache] [acks] [server] [cli] [--secs 20]
  resilience_check.py --real [storage cutoff]   # the same faults in front of a real bucket (R2, S3)

Needs moto's server, psycopg, confluent-kafka and pyarrow (tools/requirements.txt), Node.js for the
JavaScript client, and root or sudo for the small disks (tmpfs); prints ok/FAIL for each check
and a JSON summary at the end; exit 1 on a failure.
"""
import argparse, json, os, random, shutil, subprocess, sys, tempfile, threading, time
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cover  # (tools/cover.py)
import harness
from harness import Node, call
from faulty_s3 import Faulty

checks = {}
A, PART = None, ""


def check(name, ok, detail=None):
    checks[f"{PART}: {name}"] = bool(ok)
    print(f"{'ok  ' if ok else 'FAIL'} {name}" + (f": {detail}" if detail is not None and not ok else ""), flush=True)
    return ok


class Info(dict):
    """`info`, each key under its part's name."""

    def __setitem__(self, k, v):
        super().__setitem__(f"{PART}: {k}", v)


info = Info()


def until(what, secs, every=0.25):
    """`what()` once it is truthy, or None after `secs`."""
    deadline = time.time() + secs
    while time.time() < deadline:
        try:
            if got := what():
                return got
        except Exception:
            pass
        time.sleep(every)
    return None


def stats(nd):
    try:
        return call(nd.port, "GET", "/stats", timeout=3)
    except Exception:
        return None


def steps(nd, since):
    """A node's start since `since` (its log's length then), step by step: the `start:` lines `PONDRA_TRACE_START`
    writes, and why it restarted."""
    text = open(nd.log, errors="replace").read()[since:]
    return [line[:200] for line in text.splitlines() if line.startswith(("start: ", "stop: ", "restarting", "stopping"))][-40:]


def one_leader(nodes):
    """The leading node, when every node is up and follows it."""
    s = [stats(nd) for nd in nodes]
    leads = [nd for nd, x in zip(nodes, s) if x and x["role"] == "leader"]
    return leads[0] if len(leads) == 1 and all(x and x["leader"] == s[nodes.index(leads[0])]["leader"] for x in s) else None


class Load:
    """Writers sending numbered batches to any node, each retried until acknowledged (the same
    producer and seq: applied once), and readers checking every answer is a whole prefix of each
    writer's batches that never shrinks on a node."""

    Q = "SELECT producer, count(*) AS n, count(DISTINCT seq) AS d, max(seq) AS mx FROM events GROUP BY producer"

    def __init__(self, nodes, writers=8, readers=4, size=50):
        self.nodes, self.size, self.stop, self.phase, self.t0 = nodes, size, threading.Event(), "no faults", time.time()
        self.acked, self.acks, self.bad, self.errors = defaultdict(int), [], [], defaultdict(int)
        self.reads = []  # (node, started, finished, {producer: batches}): checked for going back at the end
        self.threads = [threading.Thread(target=self.writer, args=(f"w{w}",), daemon=True) for w in range(writers)]
        self.threads += [threading.Thread(target=self.reader, daemon=True) for _ in range(readers)]

    def start(self):
        [t.start() for t in self.threads]
        return self

    def writer(self, name):
        seq = 1
        while not self.stop.is_set():
            body = "".join(f'{{"producer":"{name}","seq":{seq},"i":{i}}}\n' for i in range(self.size)).encode()
            nd = random.choice(self.nodes)
            try:
                call(nd.port, "POST", f"/append/events?producer={name}&seq={seq}", body, timeout=20)
                self.acked[name] = seq
                self.acks.append(time.time())
                seq += 1
            except Exception as e:
                self.errors[type(e).__name__] += 1
                time.sleep(0.2)

    def reader(self):
        while not self.stop.is_set():
            nd, started = random.choice(self.nodes), time.time()
            try:
                res = self.ask(nd)
            except Exception:
                time.sleep(0.2)
                continue
            when = (self.phase, round(time.time() - self.t0, 1))
            for r in res:
                if r["n"] != r["mx"] * self.size or r["d"] != r["mx"]:
                    self.bad.append(("torn", nd.port, when, r))
            self.reads.append((nd.port, started, time.time(), {r["producer"]: r["mx"] for r in res}, when))

    def ask(self, nd):
        return call(nd.port, "POST", "/sql", self.Q.encode(), timeout=20)

    def went_back(self):
        """Reads on a node that showed fewer batches than a read there that had finished before
        they started (reads at once may finish in either order)."""
        back = []
        for port in {r[0] for r in self.reads}:
            done = sorted((r for r in self.reads if r[0] == port), key=lambda r: r[2])
            best, i = defaultdict(int), 0  # the most batches shown by reads finished so far
            for r in sorted((r for r in self.reads if r[0] == port), key=lambda r: r[1]):
                while i < len(done) and done[i][2] < r[1]:
                    for p, mx in done[i][3].items():
                        best[p] = max(best[p], mx)
                    i += 1
                back += [("went back", port, r[4], p, mx, best[p]) for p, mx in r[3].items() if mx < best[p]]
        return back

    def since(self, t):
        return sum(1 for a in list(self.acks) if a >= t)

    def stall(self, t0, t1):
        """The longest time between acknowledgements within [t0, t1]."""
        marks = [t0] + [a for a in list(self.acks) if t0 <= a <= t1] + [t1]
        return round(max(b - a for a, b in zip(marks, marks[1:])), 1)

    def finish(self):
        self.stop.set()
        [t.join(30) for t in self.threads]

    def exactly_once(self, where):
        """Every acknowledged batch once, nothing else, read on every node. A follower has the last batches a moment
        after the node that took them (guides/clusters.mdx), so a node that only lacks the newest is read again until it
        has them, 30 s at most: 12-15, a follower read 0.1 s after the last ack lacked each writer's last 40-92 batches
        (run 49612419638). A batch twice, or one missing below the newest, fails at once: waiting never mends that."""
        def wrong():
            out = {}
            for nd in self.nodes:
                got = {r["producer"]: r for r in call(nd.port, "POST", "/sql", self.Q.encode(), timeout=60)}
                for p, seq in self.acked.items():
                    r = got.get(p, {"n": 0, "d": 0, "mx": 0})
                    if r["d"] != r["mx"] or r["n"] != r["mx"] * self.size or r["mx"] < seq:
                        out[f"{nd.port}/{p}"] = {**r, "acked": seq}
            return out
        behind = lambda bad: all(r["d"] == r["mx"] and r["n"] == r["mx"] * self.size for r in bad.values())  # (each a whole prefix, short of the newest)
        deadline = time.time() + 30
        while (bad := wrong()) and behind(bad) and time.time() < deadline:
            time.sleep(0.25)
        return check(f"{where}: every acknowledged batch is there once, on every node", not bad, dict(list(bad.items())[:6]))


def bucket():
    """moto's S3 (tools/sim_r2.py, no added latency) and a bucket in it, for harness.new_lake; or,
    with `--real`, the bucket the environment names (nothing started)."""
    if A.real:
        return None, os.environ["AWS_ENDPOINT"], {"AWS_ALLOW_HTTP": "true"}
    port = 9300 + os.getpid() % 500
    p = subprocess.Popen([sys.executable, os.path.join(HERE, "sim_r2.py"), "--port", str(port), "--zero"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    import boto3
    s3 = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{port}", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    until(lambda: s3.list_buckets() is not None, 30)
    s3.create_bucket(Bucket="resilience")
    env = {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true", "PONDRA_BUCKET": "resilience"}
    os.environ.update({**env, "AWS_ENDPOINT": f"http://127.0.0.1:{port}"})
    return p, f"http://127.0.0.1:{port}", env


class Timeline:
    """Each node's role and term as they change, from /stats twice a second: when a fault's
    takeover happened, step by step (`info`)."""

    def __init__(self, nodes):
        self.nodes, self.t0, self.seen, self.events, self.stop = nodes, time.time(), {}, [], threading.Event()
        threading.Thread(target=self.watch, daemon=True).start()

    def watch(self):
        while not self.stop.is_set():
            for nd in self.nodes:
                st = stats(nd)
                now = (st["role"], st["term"]) if st else ("down", None)
                if self.seen.get(nd.port) != now:
                    self.seen[nd.port] = now
                    self.events.append((round(time.time() - self.t0, 1), nd.port, *now))
            time.sleep(0.5)

    def since(self, t):
        """The changes since `t`, timed from it."""
        return [f"{round(e[0] - (t - self.t0), 1)} s: {e[1]} {e[2]}" + (f" (term {e[3]})" if e[3] else "") for e in self.events if e[0] >= t - self.t0]


class Bucketed:
    """Three nodes on a bucket, each through a proxy of its own that fails as it's told to, with
    writers and readers going (`Load`) and their roles watched (`Timeline`)."""

    def __init__(self, a, port=None, env=None, **flags):
        self.sim, upstream, base = bucket()
        harness.A = argparse.Namespace(s3=True, keep=a.keep)
        self.lake = lake = harness.new_lake()
        keys = (os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"], os.environ.get("AWS_REGION", "auto")) if A.real else None
        self.proxies = [Faulty(upstream, sign=keys) for _ in range(3)]  # (a real bucket: each request signed again for it)
        base = {**base, "PONDRA_TRACE_START": "1", **(env or {})}  # (a new leader's steps, in its log)
        each = lambda i: {k: v.format(i=i) if isinstance(v, str) else v for k, v in flags.items()}  # ("{i}": the node's number)
        # (AWS_ENDPOINT_URL too: object_store reads either, and CI sets it to the bucket for the AWS CLI)
        self.nodes = [Node(lake, (port or a.port) + i, env={**base, "AWS_ENDPOINT": self.proxies[i].url, "AWS_ENDPOINT_URL": self.proxies[i].url}, **each(i)).start() for i in range(3)]
        first = until(lambda: one_leader(self.nodes), 60)
        check("three nodes on the bucket, one leader", first)
        # (a node that went round its proxy would pass every check below untouched by any fault)
        check("every node reaches the bucket through its own proxy", all(p.counts for p in self.proxies), [p.counts for p in self.proxies])
        until(lambda: call(first.port, "POST", "/tables/events", json.dumps([["producer", "Utf8"], ["seq", "Int64"], ["i", "Int64"]]).encode()), 30)
        until(lambda: all(call(nd.port, "POST", "/sql", b"SELECT count(*) FROM events") is not None for nd in self.nodes), 30)
        self.timeline = Timeline(self.nodes)
        self.load = Load(self.nodes).start()

    def phase(self, name, secs, **faults):
        """Every node's bucket failing as `faults` say for `secs`, then well again."""
        self.load.phase = name
        for p in self.proxies:
            p.set(**faults)
        t0 = time.time()
        time.sleep(secs)
        for p in self.proxies:
            p.set()
        self.load.phase = f"after {name}"
        info[f"{name}: acks a second"] = round(self.load.since(t0) / secs, 1)
        info[f"{name}: the longest wait for an ack (s)"] = self.load.stall(t0, time.time())
        return t0

    def end(self, settle):
        """The faults gone: every node in one cluster again, then the three checks."""
        nodes, load = self.nodes, self.load
        load.phase = "settling"
        settled = until(lambda: one_leader(nodes), 90)
        check("the bucket whole again: every node back in one cluster", settled, {nd.port: stats(nd) for nd in nodes})
        time.sleep(settle)
        load.finish()
        self.timeline.stop.set()
        info["errors the writers saw"] = dict(load.errors)
        info["faults drawn"] = [p.counts for p in self.proxies]
        bad = load.bad + load.went_back()
        info["reads checked"] = len(load.reads)
        check("no read was torn or went back in time, through every fault", not bad, bad[:6])
        load.exactly_once("after every fault")
        check("every node is still running (or restarted itself)", all(nd.alive() for nd in nodes), [nd.log for nd in nodes if not nd.alive()])
        t0, left = time.time(), []  # (how the log drained: seconds, rows still in it)

        def drained():
            st = stats(one_leader(nodes))
            n = st and st.get("untiered_rows")
            if n is not None and (not left or left[-1][1] != n):
                left.append((round(time.time() - t0, 1), n))
            return n == 0
        # A tiering job that began while the bucket failed may still be retrying a request: the
        # store retries one for up to 180 s (object_store's retry_timeout), and a PUT whose reply
        # was lost then fails as "already exists", so the round runs again. 90 s failed now and
        # then (the leader's log: a job's PUT failing after 120-170 s); a log that stops draining
        # stays undrained however long we wait.
        ok = until(drained, 240)
        info["the log after the faults (s, rows still in it)"] = left[:3] + ["…"] + left[-6:] if len(left) > 10 else left
        if not ok:  # (a round that sees nothing to tier, or a count gone wrong? CHECKPOINT tiers every table's log)
            lead = one_leader(nodes) or nodes[0]
            try:
                info["undrained: CHECKPOINT on the leader"] = call(lead.port, "POST", "/sql", b"CHECKPOINT", timeout=300)
            except Exception as e:
                info["undrained: CHECKPOINT on the leader"] = repr(e)[:300]
            info["undrained: then"] = {k: (stats(lead) or {}).get(k) for k in ("hwm", "commits", "untiered_rows")}
        check("the log drains into files once the bucket is well", ok, stats(one_leader(nodes) or nodes[0]))

    def close(self):
        self.timeline.stop.set()
        self.load.stop.set()
        for nd in self.nodes:
            nd.kill()
        [p.close() for p in self.proxies]
        if self.sim:
            self.sim.kill()
            harness.LAKES.remove(self.lake)  # (moto's bucket was in its memory: gone with it)


def spread_outside(c):
    """Parquet files outside the lake, read through a secret that lends each node its own
    credentials (so each node reads through its own proxy), and asked with ?spread=1: the files are
    dealt out, each node reads the data of its share alone, and the answer is one node's. A read
    that starts in a file's first half is its data; the footer is read from its last 512 KiB."""
    import io, uuid, pyarrow as pa, pyarrow.parquet as pq
    s3, bkt, prefix = harness.S3[0], os.environ["PONDRA_BUCKET"], f"outside-{uuid.uuid4().hex[:8]}"
    rng, sizes, want = random.Random(7), {}, {"n": 0, "s": 0}
    try:
        for i in range(6):  # (twice as many files as nodes, each 4 MB: well past a footer's read)
            v = [rng.randrange(10**12) for _ in range(500_000)]
            buf = io.BytesIO()
            pq.write_table(pa.table({"v": pa.array(v, pa.int64())}), buf, compression="none", use_dictionary=False)
            sizes[f"{prefix}/part-{i}.parquet"] = len(buf.getvalue())
            s3.put_object(Bucket=bkt, Key=f"{prefix}/part-{i}.parquet", Body=buf.getvalue())
            want = {"n": want["n"] + len(v), "s": want["s"] + sum(v)}
        url, at = f"s3://{bkt}/{prefix}", c.nodes[0]
        call(at.port, "POST", "/sql", f"CREATE SECRET outside (TYPE s3, PROVIDER credential_chain, SCOPE '{url}')".encode())
        sql = f"SELECT count(*) AS n, sum(v) AS s FROM read_parquet('{url}/*.parquet')".encode()
        until(lambda: len((stats(at) or {}).get("nodes", ())) == 3, 30)
        before = harness.metrics_of(at.port)["pondra_spread_queries_total"]
        for p in c.proxies:
            p.log, p.record = [], True
        try:
            spread = call(at.port, "POST", "/sql?spread=1", sql, timeout=120)
        finally:
            for p in c.proxies:
                p.record = False
        settled = all(p.settled() for p in c.proxies)  # (each read the query made is in its proxy's log)
        spreads = harness.metrics_of(at.port)["pondra_spread_queries_total"] - before
        one = call(at.port, "POST", "/sql?spread=0", sql, timeout=120)

        def data(p):  # (the files this node read the data of)
            got = set()
            for r in p.log:
                key = next((k for k in sizes if r["path"].endswith("/" + k)), None)
                start = (r.get("range") or "bytes=0-").removeprefix("bytes=").split("-")[0]
                if key and r["method"] == "GET" and r["status"] in (200, 206) and start != "" and int(start) < sizes[key] // 2:
                    got.add(key)
            return got
        reads = [data(p) for p in c.proxies]
        info["outside glob: files each node read the data of"] = shares = [sorted(k.rsplit("/", 1)[1] for k in r) for r in reads]
        check("an outside glob spread over three nodes (?spread=1) == one node's answer == pyarrow's", spread == one == [want] and spreads == 1, (spread, one, want, spreads))
        check("…each node read the data of its own share of the files alone: every file by one node, every node some",
              settled and all(reads) and sum(map(len, reads)) == len(sizes) and set().union(*reads) == set(sizes), shares)
    finally:
        for k in sizes:
            s3.delete_object(Bucket=bkt, Key=k)


def storage(a):
    """Every node's bucket failing alike: errors, lost replies, slowness, then gone for longer than
    a leader's lease; and, before the faults, an outside glob spread over the nodes (`spread_outside`)."""
    c = Bucketed(a)
    try:
        spread_outside(c)
        s, load = a.secs, c.load
        time.sleep(s / 2)
        info["acks a second, no faults"] = round(load.since(time.time() - s / 2) / (s / 2))
        t0 = c.phase("errors", s, error=0.1, lost=0.05)
        check("10% of requests answered 500 or 503 and 5% applied with their replies lost: writes go on", load.since(t0) and load.stall(t0, time.time()) < 15)
        t0 = c.phase("slow", s, slow_ms=250, hang=0.02, hang_secs=20)
        # (a request held at the phase's start holds the commits behind it for as long as the phase
        # lasts: the next ack may come just after it, so wait a moment for one before judging)
        until(lambda: load.since(t0), 15)
        check("every request 250 ms slower, 2% held for 20 s: writes go on", load.since(t0) and load.stall(t0, time.time()) < 30)
        before = until(lambda: one_leader(c.nodes), 60)
        before = before and (before.port, stats(before)["term"])
        t0 = c.phase("down", 40, down=True)
        back = time.time()
        again = until(lambda: load.since(back), 90)
        info["the bucket back after 40 s down: the first ack (s)"] = round(time.time() - back, 1) if again else None
        check("the bucket down 40 s (past every lease): writes again within 30 s of its return", again and time.time() - back < 30)
        c.end(s / 2)
        after = one_leader(c.nodes)
        info["the bucket down and back: roles"] = roles = c.timeline.since(t0)
        check("…the same leader leads after it (down for everyone: nobody had to take over)", after and (after.port, stats(after)["term"]) == before, roles)
    finally:
        c.close()


def cutoff(a):
    """The leader alone cut off from the bucket, the others not: one of them leads."""
    c = Bucketed(a)
    try:
        nodes, load = c.nodes, c.load
        time.sleep(a.secs / 2)
        lead = until(lambda: one_leader(nodes), 60)
        alone = nodes.index(lead)
        c.proxies[alone].set(down=True)
        t0, load.phase = time.time(), "the leader cut off"
        others = [n for n in nodes if n is not lead]
        moved = until(lambda: load.since(t0 + 1) and one_leader(others), 90)
        took = round(time.time() - t0, 1)
        info["the leader cut off from the bucket: writes again through another leader (s)"] = took if moved else None
        info["the leader cut off: roles"] = c.timeline.since(t0)
        check("the leader alone cut off from the bucket: another leads and takes writes within 40 s", moved and took < 40,
              {nd.port: (st or {}).get("role") for nd, st in ((nd, stats(nd)) for nd in nodes)})
        # (its followers beat to the new leader now: a lease on, it looked alone to itself, and held
        # every write sent to it until the client gave up: no ack anywhere for 17 s on a slow takeover)
        time.sleep(6)
        t1, rows = time.time(), "".join(f'{{"producer":"probe","seq":1,"i":{i}}}\n' for i in range(load.size)).encode()
        try:
            answer = call(lead.port, "POST", "/append/events?producer=probe&seq=1", rows, timeout=20) and "taken"
        except Exception as e:
            answer = f"{type(e).__name__}: {str(e)[:60]}"
        check("…and the cut-off leader turns writes away once its followers follow another, never holds them",
              answer.startswith("RuntimeError: 503") and time.time() - t1 < 5, (answer, round(time.time() - t1, 1)))
        time.sleep(a.secs / 2)
        c.proxies[alone].set()
        t1 = time.time()
        c.end(a.secs / 2)
        info["the cut-off leader back: roles"] = c.timeline.since(t1)
    finally:
        c.close()


def catalog(a):
    """The leader's catalog compactor answered 409 by the bucket once (`faulty_s3.py`'s `conflict`),
    on the file it reads each round. object_store reads a 409 as AlreadyExists and doesn't retry
    it; on R2 on 10-25 the compactor stopped for good, the leader went on serving, its catalog's
    L0 filled, its checkpoint waited on a flush that never came, and the next leader replayed 26
    minutes of the catalog's WAL (11.5 minutes without writes: reviews/soak-day-4205277.md). The
    catalog's upkeep failing stops the leader (invariant 303), so another leads at once."""
    c = Bucketed(a)
    try:
        nodes, load = c.nodes, c.load
        time.sleep(a.secs / 2)
        lead = until(lambda: one_leader(nodes), 60)
        i, t0, load.phase = nodes.index(lead), time.time(), "a 409 to the catalog compactor"
        said, term = os.path.getsize(lead.log), stats(lead)["term"]
        logged = {nd.port: os.path.getsize(nd.log) for nd in nodes}
        # (as on R2: a compaction's read of its input failed it, then the compactor's next read of its boundary)
        c.proxies[i].set(conflict=["GET /catalog/compacted/", "GET /catalog/gc/compactions.boundary"])
        until(lambda: c.proxies[i].counts.get("conflict") == 2, 60)
        check("the leader's catalog compaction read an input and then its boundary, and both were answered 409", c.proxies[i].counts.get("conflict") == 2, c.proxies[i].counts)
        # (a memtable's flush writes to catalog/compacted/ too, so a file there says nothing of the compactor:
        # its failure stopping the leader does, invariant 303; the leader of the nodes still up, as it stopped)
        again = until(lambda: (n := one_leader([nd for nd in nodes if nd.alive()])) and stats(n)["term"] > term, 60)
        info["the 409: roles"] = c.timeline.since(t0)
        info["the 409: the leader's log"] = [line[:300] for line in open(lead.log, errors="replace").read()[said:].splitlines() if "slatedb" in line or "catalog" in line][:8]
        if again and (now := one_leader([nd for nd in nodes if nd.alive()])):
            # (where the next leader's start went: its steps, `PONDRA_TRACE_START`; on 11-07 one took 24 s to lead)
            info["the 409: the next leader's start"] = steps(now, logged[now.port])
        check("…the compactor's failure stops the leader: the next term is led within a minute", bool(again), c.timeline.since(t0))
        # (stopped as on SIGTERM, without the drain: its catalog checkpointed and its term given back, so the next node
        # leads at once and replays no WAL, invariant 210. Ended at once instead, the next one waited out the lease and
        # replayed up to 5 s of the catalog's WAL: 24 s to lead on 11-07)
        stopped = [line for line in steps(lead, said) if line.startswith(("stop: ", "stopping"))]
        check("…and the stopped leader checkpointed its catalog and gave up its term", any(line.startswith("stop: checkpoint") for line in stopped)
              and any(line.startswith("stop: term") for line in stopped), stopped)
        took = load.stall(t0, time.time())
        info["the 409: the longest wait for an ack (s)"] = took
        check("…and writes went on: no ack waited 30 s", took < 30, took)
        for nd in nodes:  # (a node that stopped is started again, as its service starts it)
            if not nd.alive():
                info.setdefault("started again, as a service would", []).append(nd.port)
                nd.start()
        time.sleep(a.secs / 2)
        lead = until(lambda: one_leader(nodes), 60)
        unflushed = lead and harness.metrics_of(lead.port).get("pondra_catalog_unflushed_seconds")
        info["the leader's catalog unflushed for (s)"] = unflushed
        check("…and the leader's catalog was flushed within the last 30 s", unflushed is not None and unflushed < 30, unflushed)
        c.end(a.secs / 2)
    finally:
        c.close()


def restart(a):
    """The leader killed and started again on its address 2 s later, as `pondra server` starts it
    (Restart=always, RestartSec=2), on a bucket as slow as R2; then again with a temp folder of its
    own, as a container starts again. The process that ended can't still be leading, so the node
    takes the next term as it starts (`cluster::coming_back`). Taking its old term back, it opened
    the lake while its followers' lease ran out, one of them took the next term, and both opened the
    lake as leader in turn, the first fenced by the second: writes waited for both (12–15 s on
    simulated R2, 21 s on R2). That one is caught by name (no node opened the lake only to be fenced).
    The wait's own bar is 15 s: its recovery waits for its followers' replicas, and each follows it on a
    node beside its old one (`cluster::before_following`), whose start the slow bucket is in."""
    c, fresh = Bucketed(a), tempfile.mkdtemp(prefix="pondra-tmp-")
    try:
        nodes, load = c.nodes, c.load
        for p in c.proxies:
            p.set(slow_ms=150)  # (about R2's: GETs 100 ms, PUTs 200)
        time.sleep(a.secs / 2)
        fenced = ("a catalog commit failed", "opening the lake as leader failed", "detected newer DB client")
        for kill in (1, 2):
            lead = until(lambda: one_leader(nodes), 60)
            term, said = stats(lead)["term"], {nd.port: os.path.getsize(nd.log) for nd in nodes}
            t0, load.phase = time.time(), f"the leader killed and back ({kill})"
            lead.kill()
            time.sleep(2)
            if kill == 2:  # (a container started again: a new temp folder, with no lock file from before)
                lead.env["TMPDIR"] = fresh
            lead.start()
            again = until(lambda: load.since(time.time() - 0.5) and one_leader(nodes), 60)
            took = load.stall(t0, time.time())
            now = again and (again.port, stats(again)["term"])
            logs = {nd.port: open(nd.log, errors="replace").read()[said[nd.port]:] for nd in nodes}
            lines = [f"{p}: {line}" for p, text in logs.items() for line in text.splitlines() if any(f in line for f in fenced)]
            info[f"kill {kill}: roles"] = c.timeline.since(t0)
            info[f"kill {kill}: the longest wait for an ack (s)"] = took
            # (the node started again claims it as it starts, before its followers' lease runs out; a follower
            # that got there first is as good)
            check(f"kill {kill}: the next term is led", bool(now) and now[1] == term + 1, (now, lead.port, term))
            check(f"kill {kill}: …and no node opened the lake as leader only to be fenced", not lines, lines[:4])
            check(f"kill {kill}: …and writes went on within 15 s", took < 15, took)
            time.sleep(a.secs / 2)
        c.end(a.secs / 2)
    finally:
        c.close()
        shutil.rmtree(fresh, ignore_errors=True)


def small_disk(mb):
    """A disk of `mb` MB (tmpfs) on a new folder, or None where this machine can't mount one
    (neither root nor sudo without a password)."""
    path = tempfile.mkdtemp(prefix="pondra-disk-")
    cmd = ["mount", "-t", "tmpfs", "-o", f"size={mb}m,mode=1777", "tmpfs", path]
    if subprocess.run(cmd if os.geteuid() == 0 else ["sudo", "-n", *cmd], capture_output=True).returncode == 0:
        return path
    os.rmdir(path)
    return None


def unmount(path):
    cmd = ["umount", "-l", path]
    subprocess.run(cmd if os.geteuid() == 0 else ["sudo", "-n", *cmd], capture_output=True)
    shutil.rmtree(path, ignore_errors=True)


def fill(path):
    """The disk at `path` full, by a file `filler` (removed to make room again): to its last page, which
    is what tmpfs counts. (Not a byte at a time: the nodes free pages as they go, and a byte a write takes
    4,096 writes to fill each one. On one CI run the fill took 12 minutes where it takes 0.1 s here.)"""
    fd = os.open(os.path.join(path, "filler"), os.O_WRONLY | os.O_CREAT | os.O_APPEND)
    for size in (1 << 20, 4096):
        try:
            while os.write(fd, b"\0" * size):
                pass
        except OSError:
            pass
    os.close(fd)


def roomy(path):
    """A quarter of the disk at `path` free: the room a lake there keeps before its writes wait
    (`store::short_of_room`)."""
    s = os.statvfs(path)
    return s.f_bavail >= s.f_blocks // 4


EVENTS = json.dumps([["producer", "Utf8"], ["seq", "Int64"], ["i", "Int64"]]).encode()


def disk(a):
    """Three nodes on a lake on local disk, and the disk full: reads go on, writes wait (nothing
    is acknowledged that isn't kept), and once there is room again every write lands once and
    the log drains into files."""
    # (64 MB: a lake on local disk clears its catalog's WAL every 5 s and the files its compactor
    # replaced a minute on, and its writes wait while less than a quarter of the disk is free, so
    # the catalog can flush and tiering write its files. It kept two minutes of WAL and those files
    # 15 minutes, and wrote until the disk was full: it filled this disk again on its own once the
    # filler went (one CI run in five), and with no room to flush the catalog or write a file,
    # nothing could clear it. On 32 MB it recovers too, its writes waiting a minute or two.)
    mnt, nodes = small_disk(64), []
    if not check("a 64 MB disk for the lake", mnt, "can't mount one: needs root, or sudo without a password"):
        return
    try:
        nodes = [Node(os.path.join(mnt, "lake"), a.port + 50 + i).start() for i in range(3)]
        first = until(lambda: one_leader(nodes), 60)
        check("three nodes on it, one leader", first)
        until(lambda: call(first.port, "POST", "/tables/events", EVENTS), 30)
        load = Load(nodes).start()
        time.sleep(a.secs / 2)
        load.phase, reads = "the disk full", len(load.reads)
        t0 = time.time()
        fill(mnt)
        info["the disk full: filling it (s)"] = round(time.time() - t0, 1)
        t0 = time.time()
        time.sleep(a.secs)
        info["the disk full: acks a second"] = round(load.since(t0) / (time.time() - t0), 1)
        info["the disk full: reads answered"] = len(load.reads) - reads
        check("the disk full: reads go on", len(load.reads) > reads)
        s = os.statvfs(mnt)
        info["the disk full: the lake's own files (MB)"] = ((s.f_blocks - s.f_bavail) * s.f_frsize - os.path.getsize(os.path.join(mnt, "filler"))) >> 20
        os.remove(os.path.join(mnt, "filler"))
        gone, load.phase = time.time(), "room again"
        # (Room is what the writes wait for: a quarter of the disk free. On a fast machine these writers
        # bring the lake's own files near three quarters of the disk before the filler goes: its WAL,
        # kept 5 s, and everything its compactor wrote in the last minute, kept that long. Then its
        # compactor takes the filler's room and the writes wait out that minute: CI acked 267 batches
        # a second "full", then none for 60 s after the filler went.)
        room = until(lambda: load.since(gone) or roomy(mnt), 120)
        at = time.time()
        until(lambda: load.since(gone), 60)
        first = min((t for t in list(load.acks) if t >= gone), default=None)
        info["room again: a quarter of the disk free (s)"] = round(at - gone, 1) if room else None
        info["room again: the first ack (s)"] = round(first - gone, 1) if first else None
        check("room again: a quarter of the disk free within two minutes (the lake lets its old files go)", room)
        check("room again: writes go on within 10 s of it", first is not None and first - at < 10)
        time.sleep(a.secs / 2)
        load.finish()
        info["errors the writers saw"] = dict(load.errors)
        bad = load.bad + load.went_back()
        check("no read was torn or went back in time", not bad, bad[:6])
        load.exactly_once("after the disk filled up")
        check("every node is still running", all(nd.alive() for nd in nodes), [nd.log for nd in nodes if not nd.alive()])
        drained = until(lambda: (st := stats(one_leader(nodes))) and st.get("untiered_rows") == 0, 90)
        if not check("the log drains into files once there is room", drained, stats(one_leader(nodes) or nodes[0])):
            # (CI keeps the nodes' stderr as an artifact, which a session can't read: their last lines here)
            info["undrained: each node's last lines"] = {nd.port: open(nd.log, errors="replace").read()[-1500:] for nd in nodes}
    finally:
        for nd in nodes:
            nd.kill()
        unmount(mnt)


def cache(a):
    """Three nodes on a bucket with replicated acks, their caches (the SSD tier, replicas, a
    shuffle's scratch: `--cache-dir`) on one small disk, and that disk full: writes and reads go
    on (a replica a follower can't keep is made durable instead), a query spread over the nodes
    is answered as on one node, a node restarted meanwhile comes up; once there is room,
    everything acknowledged is there once."""
    mnt = small_disk(48)
    if not check("a 48 MB disk for the nodes' caches", mnt, "can't mount one: needs root, or sudo without a password"):
        return
    c = None
    try:
        c = Bucketed(a, port=a.port + 60, env={"PONDRA_SHUFFLE_MEMORY_MB": "1"}, cache_dir=os.path.join(mnt, "n{i}"), ack="replicated", replicas=2)
        nodes, load = c.nodes, c.load
        lead = one_leader(nodes)
        call(lead.port, "POST", "/sql", b"CREATE TABLE fixed AS SELECT value AS k, value * 2 AS v FROM generate_series(1, 3000000)", timeout=120)
        Q = b"SELECT count(*) AS n, sum(x.v) AS s FROM fixed x JOIN fixed y ON x.k = y.k"
        alone = call(lead.port, "POST", "/sql", Q, timeout=120)
        time.sleep(a.secs / 2)
        load.phase, reads = "the cache disk full", len(load.reads)
        fill(mnt)
        t0 = time.time()
        time.sleep(a.secs)
        info["the cache disk full: acks a second"] = round(load.since(t0) / (time.time() - t0), 1)
        info["the cache disk full: the longest wait for an ack (s)"] = load.stall(t0, time.time())
        check("the nodes' cache disk full: writes and reads go on", load.since(t0) and load.stall(t0, time.time()) < 5 and len(load.reads) > reads)
        try:
            spread = call(nodes[1].port, "POST", "/sql?spread=1", Q, timeout=180)
        except Exception as e:
            spread = repr(e)[:300]
        info["…a query spread over the nodes, spilling to the full disk"] = spread if spread != alone else "answered as on one node"
        check("…a query spread over the nodes is answered as on one node, every node up", spread == alone and all(nd.alive() for nd in nodes), spread)
        follower = next(nd for nd in nodes if nd is not one_leader(nodes))
        follower.kill()
        follower.start()
        rejoined = until(lambda: one_leader(nodes) and call(follower.port, "POST", "/sql", b"SELECT count(*) AS n FROM fixed")[0]["n"] == 3000000, 60)
        check("…a node restarted while its cache disk is full comes up and answers", rejoined)
        os.remove(os.path.join(mnt, "filler"))
        c.end(a.secs / 2)
    finally:
        if c:
            c.close()
        unmount(mnt)


def acks(a):
    """Three nodes on a bucket that takes 0.4 s a request, started with the default `--ack auto`: replicated, so a write is
    acknowledged once two nodes hold it, well before the bucket has it; a session that asks for durable acks
    (`SET ack = 'durable'`) is answered once the bucket has each of its writes, through the leader and through a follower
    (and a transaction at its COMMIT, and a prepared write at its EXECUTE), at HTTP and at the Postgres door (its writes,
    COMMIT and COPY: 12-02 audit H4); a session may not ask for another mode; `SHOW ack` says each promise."""
    import psycopg
    sim, upstream, base = bucket()
    harness.A = argparse.Namespace(s3=True, keep=a.keep)
    lake = harness.new_lake()
    proxies = [Faulty(upstream) for _ in range(3)]
    pgs = [a.port + 80 + i for i in range(3)]
    nodes = [Node(lake, a.port + 70 + i, pg=f"127.0.0.1:{pgs[i]}", env={**base, "AWS_ENDPOINT": proxies[i].url, "AWS_ENDPOINT_URL": proxies[i].url}).start() for i in range(3)]
    slow = 0.4

    def told(nd, q, session):  # (seconds, status, SQLSTATE, body): the answer, or the refusal as the node sends it
        c = harness.http_client.HTTPConnection("127.0.0.1", nd.port, timeout=120)
        t = time.time()
        c.request("POST", "/sql", q.encode(), {"x-pondra-session": session})
        r = c.getresponse()
        body = r.read().decode(errors="replace")
        return time.time() - t, r.status, r.getheader("x-pondra-sqlstate"), body

    try:
        lead = until(lambda: (ld := one_leader(nodes)) and len(stats(ld)["nodes"]) == 3 and ld, 90)
        if not check("three nodes on the bucket, one leader", lead, [stats(nd) for nd in nodes]):
            return
        follower = next(nd for nd in nodes if nd is not lead)
        call(lead.port, "POST", "/sql", b"CREATE TABLE acked (node BIGINT, session VARCHAR, i BIGINT)")
        call(lead.port, "POST", "/sql", b"CREATE TABLE warm (i BIGINT)")
        # (a leader says the copies its acks count as it commits: written to until two followers count, `Catalog::need`; a
        # follower, as its beats tell it the lake's live nodes, `log::heard`: one beat after the third node joins)
        counted = until(lambda: call(lead.port, "POST", "/sql", b"INSERT INTO warm VALUES (1)") and all(stats(nd)["ack"]["copies"] == 2 for nd in nodes), 30)
        if not check("the leader's acks count 2 copies (--ack auto, 3 nodes), and every node says so", counted, [stats(nd) for nd in nodes]):
            return
        until(lambda: all(call(nd.port, "POST", "/sql", b"SELECT count(*) AS n FROM acked") for nd in nodes), 30)
        for p in proxies:
            p.set(slow_ms=int(slow * 1000))
        times, sent = {}, 0
        # (every default session first: a follower's COMMIT just after a durable session's flush waited for its view to
        # load the flush, 0.8 s on this bucket, in 2 of 3 runs on 12-02; that is its read of its own write, not its ack)
        for kind in ("default", "durable"):
            for nd, role in ((lead, "leader"), (follower, "follower")):
                session = f"acks-{role}-{kind}"
                if kind == "durable":
                    told(nd, "SET ack = 'durable'", session)
                took = []
                for i in range(5):
                    t, status, state, body = told(nd, f"INSERT INTO acked VALUES ({nd.port}, '{kind}', {i})", session)
                    took.append(round(t, 3) if status == 200 else body[:300])
                    sent += status == 200
                t, status, state, body = told(nd, f"BEGIN; INSERT INTO acked VALUES ({nd.port}, '{kind}', 5); COMMIT", session)
                took.append(round(t, 3) if status == 200 else body[:300])
                sent += status == 200
                told(nd, f"PREPARE put AS INSERT INTO acked VALUES ({nd.port}, '{kind}', $1)", session)
                t, status, state, body = told(nd, "EXECUTE put(6)", session)
                took.append(round(t, 3) if status == 200 else body[:300])
                sent += status == 200
                # (one that asks for itself alone: a COMMIT or a ROLLBACK where no transaction is open ends that, not the wait)
                for i, (ask, end) in enumerate((("SET", "ROLLBACK"), ("SET LOCAL", "COMMIT")) if kind == "durable" else ()):
                    t, status, state, body = told(nd, f"{ask} ack = 'durable'; INSERT INTO acked VALUES ({nd.port}, '{kind}', {7 + i}); {end}; SELECT 1", f"acks-{role}-script")
                    took.append(round(t, 3) if status == 200 else body[:300])
                    sent += status == 200
                times[f"{role}, {kind}"] = took
                # The same through the Postgres door: a write, a transaction's COMMIT, a COPY.
                pg = nodes.index(nd)
                try:
                    with psycopg.connect(f"host=127.0.0.1 port={pgs[pg]} user=u dbname=lake connect_timeout=5", autocommit=True) as con:
                        if kind == "durable":
                            con.execute("SET ack = 'durable'")
                        took = []

                        def timed(f):
                            t = time.time()
                            f()
                            took.append(round(time.time() - t, 3))
                        for i in range(3):
                            timed(lambda: con.execute(f"INSERT INTO acked VALUES ({nd.port}, 'pg {kind}', {i})"))
                        con.execute("BEGIN")
                        con.execute(f"INSERT INTO acked VALUES ({nd.port}, 'pg {kind}', 3)")
                        timed(lambda: con.execute("COMMIT"))

                        def copied():
                            with con.cursor().copy("COPY acked FROM STDIN") as cp:
                                cp.write_row((nd.port, f"pg {kind}", 4))
                                cp.write_row((nd.port, f"pg {kind}", 5))
                        timed(copied)
                        sent += 6
                except psycopg.Error as e:
                    took.append(str(e)[:300])
                times[f"{role}, {kind}, Postgres"] = took
                shown = told(nd, "SHOW ack", session)[3]
                info[f"SHOW ack on the {role}, {kind} session"] = shown
                want = "durable: a write is acknowledged once it is in the bucket (this session" if kind == "durable" else "replicated: a write is acknowledged once 2 nodes hold it"
                check(f"SHOW ack on the {role} says the {kind} session's promise", want in shown, shown)
        info["each write's ack (s), the bucket taking 0.4 s a request"] = times
        fast = [t for k, v in times.items() if "default" in k for t in v]
        durable = [t for k, v in times.items() if "durable" in k for t in v]
        check("a write is acknowledged before the bucket has it (replicated: every ack under 0.2 s)", all(isinstance(t, float) and t < 0.2 for t in fast), times)
        check("a session that asked for durable acks is answered once the bucket has each write, on the leader and a follower, a COMMIT, an EXECUTE, a script that asked for itself alone and the Postgres door's writes, COMMIT and COPY too", all(isinstance(t, float) and t >= slow * 0.9 for t in durable), times)
        _, status, state, body = told(follower, "SET ack = 'replicated'", "acks-refused")
        check("a session may not ask for another mode (22023, saying what it may ask)", status != 200 and state == "22023" and "a session may ask for durable acks alone" in body, (status, state, body[:300]))
        for p in proxies:
            p.set()
        counts = {nd.port: until(lambda: (n := call(nd.port, "POST", "/sql", b"SELECT count(*) AS n FROM acked")[0]["n"]) == sent and n, 30) for nd in nodes}
        check("every acknowledged write is there once, on every node", all(n == sent for n in counts.values()), (sent, counts))
    finally:
        for nd in nodes:
            nd.kill()
        [p.close() for p in proxies]
        if sim:
            sim.kill()
            harness.LAKES.remove(lake)


JS = """
import { connect } from %s;
const [urls, size] = [process.argv[1].split(","), Number(process.argv[2])];
const db = connect(urls, { onNotice: null });
let [seq, failed, open] = [0, null, true];
process.stdin.on("data", () => {}).on("end", () => (open = false));
while (open) {
  try {
    await db.append("events", Array.from({ length: size }, (_, i) => ({ producer: "js", seq: seq + 1, i })));
    seq++;
  } catch (e) { failed = String(e); break; }
}
console.log(JSON.stringify({ acked: seq, failed }));
process.exit(0);
"""


def clients(a):
    """The Python and JavaScript clients given every node's address, writing and reading while the
    leader is killed (and stays down past its lease), a follower is killed, and the new leader is
    killed and comes straight back: no call fails, nothing is lost or doubled. A transaction keeps
    to its node, and when that node goes the next statement says so (08006) and nothing of it is
    applied."""
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "python"))
    import pondra
    harness.A = argparse.Namespace(s3=False, keep=a.keep)
    lake = harness.new_lake()
    nodes = [Node(lake, a.port + 10 + i).start() for i in range(3)]
    urls = [f"http://127.0.0.1:{nd.port}" for nd in nodes]
    size, stop, acked, failed, reads, torn = 20, threading.Event(), {}, [], [0], []
    js = None
    try:
        check("three nodes, one leader", until(lambda: one_leader(nodes), 60))
        pondra.connect(urls, echo=False).sql("CREATE TABLE events (producer VARCHAR, seq BIGINT, i BIGINT)")

        def writer(name, insert):
            con = pondra.connect(urls[hash(name) % 3:] + urls[:hash(name) % 3], echo=False)
            seq = 0
            while not stop.is_set():
                try:
                    if insert:  # (one INSERT: the client sends it with a job, so a second sending is applied once)
                        con.sql(f"INSERT INTO events VALUES " + ", ".join(f"('{name}', {seq + 1}, {i})" for i in range(size)))
                    else:
                        con.append("events", [{"producer": name, "seq": seq + 1, "i": i} for i in range(size)])
                    seq += 1
                    acked[name] = seq
                except Exception as e:
                    failed.append((name, repr(e)[:400]))
                    return

        def reader():
            con = pondra.connect(urls, echo=False)
            while not stop.is_set():
                try:
                    for r in con.sql(Load.Q).rows():
                        if r["n"] != r["mx"] * size or r["d"] != r["mx"]:
                            torn.append(r)
                    reads[0] += 1
                except Exception as e:
                    failed.append(("reader", repr(e)[:400]))
                    return

        threads = [threading.Thread(target=writer, args=(f"py{w}", w % 2 == 1), daemon=True) for w in range(6)] + [threading.Thread(target=reader, daemon=True) for _ in range(2)]
        [t.start() for t in threads]
        if shutil.which("node"):
            here = json.dumps("file://" + os.path.join(os.path.dirname(HERE), "js", "index.js"))
            js = subprocess.Popen(["node", "--input-type=module", "-e", JS % here, ",".join(urls), str(size)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

        def going(what, secs=30):
            before, t0 = sum(acked.values()), time.time()
            ok = until(lambda: sum(acked.values()) > before + 6, secs)
            info[f"{what}: writes again after (s)"] = round(time.time() - t0, 1) if ok else None
            return check(f"{what}: every writer's calls go on", ok and not failed, failed[:3])

        time.sleep(a.secs / 2)
        lead = one_leader(nodes)
        lead.kill()
        going("the leader killed, down past its lease")
        time.sleep(6)
        lead.start()
        check("the killed leader back, as a follower", until(lambda: one_leader(nodes), 60))
        follower = next(nd for nd in nodes if nd is not one_leader(nodes))
        follower.kill()
        going("a follower killed")
        follower.start()
        until(lambda: one_leader(nodes), 60)
        lead = one_leader(nodes)
        lead.kill()
        lead.start()
        going("the new leader killed and straight back")
        until(lambda: one_leader(nodes), 60)
        time.sleep(a.secs / 2)
        stop.set()
        [t.join(90) for t in threads]
        if js:
            out = json.loads(js.communicate(timeout=90)[0].strip().splitlines()[-1])  # (its input closed: it stops)
            acked["js"] = out["acked"]
            check("the JavaScript client's appends went on through it all", not out["failed"] and out["acked"] > 0, out)
        info["calls acknowledged"] = dict(acked)
        info["reads"] = reads[0]
        check("no call failed, no read was torn", not failed and not torn, (failed + torn)[:4])
        # (a write is on every node a few milliseconds after its acknowledgement, guides/clusters.mdx, so a node read as the
        # writers stop may be short of the last ones: each node is read until it has them all, and how long that took is
        # kept; a hole or a double is wrong at once)
        wrong, caught = {}, {}

        def read(nd):
            """What node `nd` lacks of the acknowledged writes, and what it holds wrong: a hole or a double."""
            got = {r["producer"]: r for r in call(nd.port, "POST", "/sql", Load.Q.encode(), timeout=60)}
            lacks, bad = {}, {}
            for p, seq in acked.items():
                r = got.get(p, {"n": 0, "d": 0, "mx": 0})
                if r["d"] != r["mx"] or r["n"] != r["mx"] * size:
                    bad[f"{nd.port}/{p}"] = {**r, "acked": seq}
                elif r["mx"] < seq:
                    lacks[f"{nd.port}/{p}"] = {**r, "acked": seq}
            return lacks, bad

        for nd in nodes:
            t0, last, reads_ = time.time(), [({f"{nd.port}": "never answered"}, {})], [0]  # (a read that fails keeps the one before)

            def done(nd=nd, last=last, reads_=reads_):
                reads_[0] += 1
                last[0] = read(nd)
                return bool(last[0][1]) or not last[0][0]

            until(done, 10, every=0.05)
            caught[nd.port] = {"s": round(time.time() - t0, 2), "reads": reads_[0]}
            wrong.update(last[0][0] | last[0][1])
        info["every acknowledged write on each node, after the writers stopped"] = caught
        check("every acknowledged append and INSERT is there once, on every node", not wrong, wrong)

        con = pondra.connect(urls, echo=False)
        con.sql("BEGIN")
        con.sql("INSERT INTO events VALUES ('txn', 1, 0)")
        held = con._held
        check("a transaction keeps to its node", held in urls, held)
        holder = nodes[urls.index(held)] if held in urls else nodes[0]
        holder.kill()
        try:
            con.sql("INSERT INTO events VALUES ('txn', 2, 0)")
            said = None
        except pondra.PondraError as e:
            said = e.sqlstate
        check("its node killed, the next statement says the transaction is gone (08006)", said == "08006", said)
        n = con.sql("SELECT count(*) AS n FROM events WHERE producer = 'txn'").rows()[0]["n"]
        check("…nothing of it applied, and the connection goes on with another node", n == 0, n)
        holder.start()
        # the case that was silent: a node killed and started again holds nothing of the session; its next statement is refused
        # 08006 and the transaction isn't run on without its first half (a new connection finds no row of it)
        lost = pondra.connect(urls, echo=False)
        lost.sql("BEGIN")
        lost.sql("INSERT INTO events VALUES ('restarted', 1, 0)")
        holder = nodes[urls.index(lost._held)] if lost._held in urls else nodes[0]
        holder.kill()
        holder.start()
        said = None
        try:
            lost.sql("INSERT INTO events VALUES ('restarted', 2, 0)")
        except pondra.PondraError as e:
            said = e.sqlstate
        other = pondra.connect(urls, echo=False)
        n = other.sql("SELECT count(*) AS n FROM events WHERE producer = 'restarted'").rows()[0]["n"]
        other.close()
        check("a session its node lost (killed and started again): the next INSERT says 08006, and the table has nothing of the transaction", said == "08006" and n == 0, (said, n))
        # and one that set search_path the same way: its next statement is 08006, not run without its schema
        sp = pondra.connect(urls, echo=False)
        sp.sql("SET search_path = public")
        holder = nodes[urls.index(sp._held)] if sp._held in urls else nodes[0]
        holder.kill()
        holder.start()
        said = None
        try:
            sp.sql("INSERT INTO events VALUES ('path', 1, 0)")
        except pondra.PondraError as e:
            said = e.sqlstate
        check("a connection that set search_path, its node killed and started again: its next statement is 08006, not run without it", said == "08006", said)
    finally:
        stop.set()
        if js and js.poll() is None:
            js.kill()
        for nd in nodes:
            nd.kill()


def doors(a):
    """Postgres and Kafka clients given every node, through the leader killed (down past its
    lease) and a follower killed: psycopg with a DSN of every host reconnects to a live node, every
    INSERT it was told committed is there once (one whose answer was lost, at most once: Postgres's
    rule too); an idempotent librdkafka producer bootstrapped with every node delivers every record
    exactly once, and a consumer group reads them all back."""
    import psycopg, confluent_kafka as ck
    harness.A = argparse.Namespace(s3=False, keep=a.keep)
    lake, base = harness.new_lake(), a.port + 20
    pgs, kafkas = [base + 10 + i for i in range(3)], [base + 20 + i for i in range(3)]
    nodes = [Node(lake, base + i, pg=f"127.0.0.1:{pgs[i]}", kafka=f"127.0.0.1:{kafkas[i]}").start() for i in range(3)]
    dsn = f"host={','.join(['127.0.0.1'] * 3)} port={','.join(map(str, pgs))} user=u dbname=lake connect_timeout=3"
    stop, acked, unknown, failed, reconnects, said = threading.Event(), defaultdict(list), defaultdict(list), [], [], defaultdict(int)
    try:
        check("three nodes, one leader", until(lambda: one_leader(nodes), 60))
        call(base, "POST", "/sql", b"CREATE TABLE pgt (w VARCHAR, seq BIGINT)")
        call(base, "POST", "/sql", b"CREATE TABLE kev (k BIGINT)")
        call(base, "POST", "/sql", b"CREATE TABLE kev2 (k BIGINT)")

        def pg_writer(name):
            con, seq = None, 0
            while not stop.is_set():
                seq += 1
                try:
                    if con is None:
                        t0 = time.time()
                        con = until(lambda: psycopg.connect(dsn, autocommit=True), 60, every=0.2)
                        if con is None:
                            failed.append((name, "no node took a connection for 60 s"))
                            return
                        reconnects.append(round(time.time() - t0, 1))
                    con.execute("INSERT INTO pgt VALUES (%s, %s)", (name, seq))
                    acked[name].append(seq)
                except psycopg.Error as e:
                    unknown[name].append(seq)  # (refused, or its answer lost: applied or not, a client can't tell)
                    said[getattr(e, "sqlstate", None) or type(e).__name__] += 1
                    try:
                        con.close()
                    except Exception:
                        pass
                    con = None

        writers = [threading.Thread(target=pg_writer, args=(f"pg{w}",), daemon=True) for w in range(3)]
        [t.start() for t in writers]
        delivered, errors = [], []
        producer = ck.Producer({"bootstrap.servers": ",".join(f"127.0.0.1:{k}" for k in kafkas), "enable.idempotence": True, "linger.ms": 5, "message.timeout.ms": 120000})
        report = lambda err, msg: errors.append(str(err)) if err else delivered.append(int(json.loads(msg.value())["k"]))
        sent = [0]

        def produce():
            while not stop.is_set():
                for _ in range(50):
                    producer.produce("kev", value=json.dumps({"k": sent[0]}), callback=report)
                    sent[0] += 1
                producer.poll(0)
                time.sleep(0.02)

        # (one whose records time out while the leader is gone: librdkafka gives up on them and
        # numbers the rest again from 0 under a new epoch of the same producer id)
        hasty = ck.Producer({"bootstrap.servers": ",".join(f"127.0.0.1:{k}" for k in kafkas), "enable.idempotence": True, "linger.ms": 5, "message.timeout.ms": 2500})
        h_ok, h_failed, h_sent = [], [], [0]
        h_report = lambda err, msg: (h_failed if err else h_ok).append(int(json.loads(msg.value())["k"]))

        def produce_hasty():
            while not stop.is_set():
                for _ in range(20):
                    hasty.produce("kev2", value=json.dumps({"k": h_sent[0]}), callback=h_report)
                    h_sent[0] += 1
                hasty.poll(0)
                time.sleep(0.02)

        kt = threading.Thread(target=produce, daemon=True)
        kt.start()
        writers.append(threading.Thread(target=produce_hasty, daemon=True))
        writers[-1].start()
        time.sleep(a.secs / 2)
        lead = one_leader(nodes)
        lead.kill()
        time.sleep(8)
        lead.start()
        until(lambda: one_leader(nodes), 60)
        follower = next(nd for nd in nodes if nd is not one_leader(nodes))
        follower.kill()
        time.sleep(3)
        follower.start()
        until(lambda: one_leader(nodes), 60)
        time.sleep(a.secs / 2)
        stop.set()
        [t.join(60) for t in writers + [kt]]
        left = producer.flush(120)
        hasty.flush(60)
        info["Postgres reconnects (s)"] = sorted(reconnects)[-6:]
        info["INSERTs acknowledged, refused or answers lost"] = {w: (len(acked[w]), len(unknown[w])) for w in acked}
        info["what psycopg said (SQLSTATE or error)"] = dict(said)
        check("psycopg reconnected to a live node every time", not failed, failed)
        got = defaultdict(lambda: defaultdict(int))
        for r in call(base, "POST", "/sql", b"SELECT w, seq, count(*) AS n FROM pgt GROUP BY w, seq", timeout=60):
            got[r["w"]][r["seq"]] = r["n"]
        wrong = [(w, s_, got[w][s_]) for w in acked for s_ in acked[w] if got[w][s_] != 1] + [(w, s_, got[w][s_]) for w in unknown for s_ in unknown[w] if got[w][s_] > 1]
        extra = [(w, s_) for w in got for s_ in got[w] if s_ not in acked[w] and s_ not in unknown[w]]
        check("every INSERT psycopg was told committed is there once; one whose answer was lost at most once", not wrong and not extra, (wrong + extra)[:6])
        info["Kafka records sent, delivered, failed"] = (sent[0], len(delivered), len(errors))
        check("the idempotent Kafka producer delivered every record through it all", left == 0 and not errors and len(delivered) == sent[0], (left, errors[:3]))
        rows = call(base, "POST", "/sql", b"SELECT count(*) AS n, count(DISTINCT k) AS d, min(k) AS lo, max(k) AS hi FROM kev", timeout=60)[0]
        check("…each of them in the table exactly once", rows == {"n": sent[0], "d": sent[0], "lo": 0, "hi": sent[0] - 1}, rows)
        info["Kafka records of a producer that gave up on some: sent, delivered, given up"] = (h_sent[0], len(h_ok), len(h_failed))
        rows = {r["k"]: r["n"] for r in call(base, "POST", "/sql", b"SELECT k, count(*) AS n FROM kev2 GROUP BY k", timeout=60)}
        # (but the rest of a batch whose answer was lost and whose first records then timed out: librdkafka takes those out of its queue
        # and sends the others again under the new epoch, so they can be there twice, whatever the broker: rd_kafka_broker_toppar_msgq_scan.
        # Such a run of records starts right after one it gave up on)
        gave_up, twice = set(h_failed), {k for k, n in rows.items() if n == 2}

        def sent_again(k):
            while k in twice:
                k -= 1
            return k in gave_up

        wrong = [(k, rows.get(k)) for k in h_ok if rows.get(k) != 1 and not sent_again(k)] + [(k, rows[k]) for k in h_failed if rows.get(k, 0) > 1 and not (k in twice and sent_again(k))]
        info["…of those, there twice: sent again under the new epoch, behind one given up"] = len(twice)
        check("a producer that gave up on records and began a new epoch: each delivered one there, none twice but what it sent again behind one it gave up on", h_failed and not wrong and len(rows) <= h_sent[0], (len(h_failed), wrong[:5]))
        consumer = ck.Consumer({"bootstrap.servers": ",".join(f"127.0.0.1:{k}" for k in kafkas), "group.id": "resilience", "auto.offset.reset": "earliest", "enable.auto.commit": False})
        consumer.subscribe(["kev"])
        seen, deadline = set(), time.time() + 60
        while len(seen) < sent[0] and time.time() < deadline:
            for m in consumer.consume(1000, 1.0):
                if not m.error():
                    seen.add(int(json.loads(m.value())["k"]))
        consumer.close()
        check("a consumer group reads every record back", len(seen) == sent[0], (len(seen), sent[0]))
    finally:
        stop.set()
        for nd in nodes:
            nd.kill()


class Flown(Load):
    """`Load` over Arrow Flight: a writer DoPuts a stream of ten numbered batches to any node
    (`[table, producer, first seq]`: applied once) and, when the stream breaks, sends what wasn't
    acknowledged to another; readers ask with DoGet SQL."""

    def __init__(self, nodes, fports, **kw):
        import pyarrow as pa, pyarrow.flight as fl
        super().__init__(nodes, **kw)
        self.pa, self.fl, self.fports = pa, fl, dict(zip((nd.port for nd in nodes), fports))
        self.schema = pa.schema([("producer", pa.string()), ("seq", pa.int64()), ("i", pa.int64())])

    def client(self, nd):
        return self.fl.FlightClient(f"grpc://127.0.0.1:{self.fports[nd.port]}")

    def writer(self, name):
        pa, fl, seq = self.pa, self.fl, 1
        batch = lambda s: pa.record_batch([pa.array([name] * self.size), pa.array([s] * self.size, pa.int64()), pa.array(range(self.size), pa.int64())], schema=self.schema)
        while not self.stop.is_set():
            c = self.client(random.choice(self.nodes))
            try:
                w, r = c.do_put(fl.FlightDescriptor.for_path("events", name, str(seq)), self.schema, options=fl.FlightCallOptions(timeout=20))
                for s in range(seq, seq + 10):
                    w.write_batch(batch(s))
                w.done_writing()
                while (buf := r.read()) is not None:
                    if json.loads(buf.to_pybytes()).get("conflict"):
                        raise RuntimeError("an ack of a conflict")
                    self.acked[name] = seq
                    self.acks.append(time.time())
                    seq += 1
                w.close()
            except Exception as e:
                self.errors[type(e).__name__] += 1
                time.sleep(0.2)
            finally:
                c.close()

    def ask(self, nd):
        c = self.client(nd)
        try:
            q = self.fl.Ticket(json.dumps({"sql": self.Q}))
            return c.do_get(q, options=self.fl.FlightCallOptions(timeout=20)).read_all().to_pylist()
        finally:
            c.close()


def flight(a):
    """pyarrow's Flight client through the leader killed (down past its lease) and a follower
    killed: writers DoPut numbered batches to any node and send what wasn't acknowledged again
    elsewhere, readers count them with DoGet SQL, and a reader follows the table's log as a stream,
    resuming on another node from the last commit it saw whole. Every acknowledged batch is there
    once on every node, no read was torn or went back, and the stream saw every batch once."""
    import pyarrow.flight as fl
    harness.A = argparse.Namespace(s3=False, keep=a.keep)
    lake, base = harness.new_lake(), a.port + 60
    fports = [base + 10 + i for i in range(3)]
    nodes = [Node(lake, base + i, flight=f"127.0.0.1:{fports[i]}").start() for i in range(3)]
    load, stop, seen, resumes = None, threading.Event(), defaultdict(int), [0]
    streams = []

    def follow():
        """The log from its start: a commit's rows count once its `{"after": N}` comes; rows of a
        commit cut short come again from the next node."""
        after = 0
        while not stop.is_set():
            c = fl.FlightClient(f"grpc://127.0.0.1:{random.choice(fports)}")
            try:
                rd = c.do_get(fl.Ticket(json.dumps({"table": "events", "after": after, "columns": ["producer", "seq"]})))
                streams.append(rd)
                pending = []
                while not stop.is_set():
                    chunk = rd.read_chunk()
                    if chunk.data is not None and chunk.data.num_rows:
                        pending.append(chunk.data)
                    if chunk.app_metadata is not None:
                        after = json.loads(chunk.app_metadata.to_pybytes())["after"]
                        for b in pending:
                            for p, s in zip(b.column(0).to_pylist(), b.column(1).to_pylist()):
                                seen[(p, s)] += 1
                        pending = []
            except Exception:
                if not stop.is_set():
                    resumes[0] += 1
                    time.sleep(0.2)
            finally:
                c.close()

    try:
        check("three nodes, one leader", until(lambda: one_leader(nodes), 60))
        call(base, "POST", "/sql", b"CREATE TABLE events (producer VARCHAR, seq BIGINT, i BIGINT)")
        load = Flown(nodes, fports, writers=6, readers=3).start()
        follower = threading.Thread(target=follow, daemon=True)
        follower.start()
        time.sleep(a.secs / 2)
        lead = one_leader(nodes)
        t_kill = time.time()
        load.phase = "leader killed"
        lead.kill()
        time.sleep(8)
        lead.start()
        check("…the cluster leads again", until(lambda: one_leader(nodes), 60))
        info["acks while the leader was down (8 s)"] = load.since(t_kill) - load.since(t_kill + 8)
        load.phase = "follower killed"
        other = next(nd for nd in nodes if nd is not one_leader(nodes))
        other.kill()
        time.sleep(3)
        other.start()
        until(lambda: one_leader(nodes), 60)
        load.phase = "back"
        t_back = time.time()
        time.sleep(a.secs / 2)
        check("writes go on once the nodes are back", load.since(t_back) > 0)
        load.finish()
        info["batches acknowledged"] = sum(load.acked.values())
        info["DoPut streams broken (by error)"] = dict(load.errors)
        load.exactly_once("Flight DoPut")
        bad = load.bad + load.went_back()
        check("no DoGet read was torn or went back", not bad, bad[:5])
        # The stream follows every committed batch, acknowledged or not: once the table's own
        # count is reached, it has seen each of them once.
        rows = {(r["producer"], r["seq"]): r["n"] for r in call(base, "POST", "/sql", b"SELECT producer, seq, count(*) AS n FROM events GROUP BY producer, seq", timeout=60)}
        until(lambda: sum(seen.values()) >= sum(rows.values()), 30)
        info["log stream resumed on another node"] = resumes[0]
        wrong = [(k, seen.get(k), n) for k, n in rows.items() if seen.get(k) != n] + [k for k in seen if k not in rows]
        check("the log as a stream, resumed through the kills: every batch once", rows and not wrong, wrong[:6])
    finally:
        stop.set()
        if load:
            load.stop.set()
        for rd in streams:
            try:
                rd.cancel()
            except Exception:
                pass
        for nd in nodes:
            nd.kill()


def pids(*words):
    """The pondra processes whose command line has every one of `words`."""
    found = []
    for pid in subprocess.run(["pgrep", "-x", "pondra"], capture_output=True, text=True).stdout.split():
        try:
            line = open(f"/proc/{pid}/cmdline").read()
        except OSError:
            continue
        if all(w in line for w in words):
            found.append(int(pid))
    return found


def server(a):
    """`pondra serve --lakes`: the Python client writing and reading a database through the
    server, and psycopg through its Postgres port, while the server is killed twice and started
    again (its databases' nodes are in its own process, so they go with it: no child is left to
    kill on its own): no Python call fails, psycopg reconnects, and everything acknowledged is
    there once."""
    import psycopg
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "python"))
    import pondra
    harness.A = argparse.Namespace(s3=False, keep=a.keep)
    folder, port, pg = harness.new_lake(), a.port + 70, a.port + 71
    log = os.path.join(tempfile.gettempdir(), f"pondra-{port}-server.stderr")

    def start():
        with open(log, "a") as err:
            p = subprocess.Popen([harness.BIN, "serve", "--lakes", folder, "--addr", f"127.0.0.1:{port}", "--pg", f"127.0.0.1:{pg}"], stdout=subprocess.DEVNULL, stderr=err)
        until(lambda: call(port, "GET", "/databases", timeout=2) is not None, 30)
        return p

    srv, size, stop, acked, failed, torn = start(), 20, threading.Event(), {}, [], []
    pg_acked, pg_unknown, pg_said = [], [], defaultdict(int)
    url = f"http://127.0.0.1:{port}/db/shop"
    try:
        call(port, "POST", "/databases", b'{"name": "shop"}', timeout=60)
        pondra.connect(url, echo=False).sql("CREATE TABLE events (producer VARCHAR, seq BIGINT, i BIGINT)")
        pondra.connect(url, echo=False).sql("CREATE TABLE pgt (seq BIGINT)")
        node = lambda: pids("--advertise", f"127.0.0.1:{port}/db/shop")  # (a child serving it: there is none)
        children = lambda: subprocess.run(["pgrep", "-P", str(srv.pid)], capture_output=True, text=True).stdout.split()
        up = until(lambda: any(d.get("name") == "shop" and d.get("running") for d in call(port, "GET", "/databases", timeout=5) or []), 30)
        check("a database's node, started by the server in its own process: no child", up and not children() and not node())

        def writer(name, insert):
            con, seq = pondra.connect(url, echo=False), 0
            while not stop.is_set():
                try:
                    if insert:
                        con.sql("INSERT INTO events VALUES " + ", ".join(f"('{name}', {seq + 1}, {i})" for i in range(size)))
                    else:
                        con.append("events", [{"producer": name, "seq": seq + 1, "i": i} for i in range(size)])
                    seq += 1
                    acked[name] = seq
                except Exception as e:
                    failed.append((name, repr(e)[:400]))
                    return

        def reader():
            con = pondra.connect(url, echo=False)
            while not stop.is_set():
                try:
                    torn.extend(r for r in con.sql(Load.Q).rows() if r["n"] != r["mx"] * size or r["d"] != r["mx"])
                except Exception as e:
                    failed.append(("reader", repr(e)[:400]))
                    return

        def pg_writer():
            con, seq = None, 0
            while not stop.is_set():
                seq += 1
                try:
                    con = con or psycopg.connect(f"host=127.0.0.1 port={pg} dbname=shop user=u connect_timeout=3", autocommit=True)
                    con.execute("INSERT INTO pgt VALUES (%s)", (seq,))
                    pg_acked.append(seq)
                except psycopg.Error as e:
                    pg_unknown.append(seq)
                    pg_said[getattr(e, "sqlstate", None) or type(e).__name__] += 1
                    con = None
                    time.sleep(0.1)

        threads = [threading.Thread(target=writer, args=(f"py{w}", w % 2 == 1), daemon=True) for w in range(4)]
        threads += [threading.Thread(target=reader, daemon=True), threading.Thread(target=pg_writer, daemon=True)]
        [t.start() for t in threads]

        def going(what, secs=30):
            before, t0 = sum(acked.values()), time.time()
            ok = until(lambda: sum(acked.values()) > before + 4, secs)
            info[f"{what}: writes again after (s)"] = round(time.time() - t0, 1) if ok else None
            return check(f"{what}: every Python call goes on", ok and not failed, failed[:3])

        for n in (1, 2):
            time.sleep(a.secs / 3)
            srv.kill()
            srv.wait()
            check(f"the server killed ({n}): nothing of its database's is left running", not node())
            srv = start()
            going(f"the server started again ({n})")
        time.sleep(a.secs / 3)
        stop.set()
        [t.join(90) for t in threads]
        info["calls acknowledged"] = dict(acked)
        info["Postgres INSERTs acknowledged, refused or answers lost; what psycopg said"] = (len(pg_acked), len(pg_unknown), dict(pg_said))
        check("no Python call failed, no read was torn", not failed and not torn, (failed + torn)[:4])
        got = {r["producer"]: r for r in call(port, "POST", "/db/shop/sql", Load.Q.encode(), timeout=60)}
        wrong = {p: (got.get(p), n) for p, n in acked.items() if not (got.get(p) and got[p]["d"] == got[p]["mx"] == n and got[p]["n"] == n * size)}
        check("every acknowledged append and INSERT is there once", not wrong, wrong)
        rows = {r["seq"]: r["n"] for r in call(port, "POST", "/db/shop/sql", b"SELECT seq, count(*) AS n FROM pgt GROUP BY seq", timeout=60)}
        wrong = [s_ for s_ in pg_acked if rows.get(s_) != 1] + [s_ for s_ in pg_unknown if rows.get(s_, 0) > 1]
        check("every INSERT psycopg was told committed is there once; one whose answer was lost at most once", pg_acked and not wrong, wrong[:6])
    finally:
        stop.set()
        srv.kill()
        for pid in node():
            os.kill(pid, 9)


def cli(a):
    """`pondra sql` killed in the middle of a bulk INSERT, on local disk and on a bucket, with no
    node running and with one taking writes: the INSERT is applied whole or not at all, the node's
    writers go on, and the next `pondra sql` goes in (on a bucket, once the killed writer's mark
    is stale: invariant 17)."""
    for where, s3 in (("local disk", False), ("a bucket", True)):
        sim = bucket()[0] if s3 else None
        harness.A = argparse.Namespace(s3=s3, keep=a.keep)
        lake, nd = harness.new_lake(), None
        sql = lambda q: subprocess.run([harness.BIN, "sql", "--dir", lake, q], capture_output=True, text=True, timeout=180)
        try:
            sql("CREATE TABLE t (i BIGINT, j BIGINT)")
            n = 60_000_000 if not s3 else 10_000_000  # (a few seconds' writing: killed halfway through)
            big = [harness.BIN, "sql", "--dir", lake, f"INSERT INTO t SELECT value, value * 2 FROM generate_series(1, {n})"]
            t0 = time.time()
            subprocess.run(big, capture_output=True, timeout=300, check=True)
            whole = time.time() - t0
            info[f"{where}: a pondra sql INSERT of {n:,} rows (s)"] = round(whole, 1)
            rows = lambda port: call(port, "POST", "/sql", b"SELECT count(*) AS n FROM t", timeout=60)[0]["n"]

            def killed():
                """The INSERT killed halfway through: when."""
                p = subprocess.Popen(big, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                time.sleep(whole / 2)
                p.kill()
                p.wait()
                return time.time()

            killed()
            t0 = time.time()
            r = sql("INSERT INTO t VALUES (-1, -1)")
            info[f"{where}, no node: the next pondra sql INSERT after the kill (s)"] = round(time.time() - t0, 1)
            nd = Node(lake, a.port + 80 + s3).start()
            until(lambda: one_leader([nd]), 60)
            got = rows(nd.port)
            info[f"{where}, no node: of the killed INSERT"] = {n + 1: "nothing applied", 2 * n + 1: "everything applied"}.get(got, got)
            check(f"{where}, no node: pondra sql killed mid-INSERT; none of it or all of it, and the next one goes in", r.returncode == 0 and got in (n + 1, 2 * n + 1), (r.stderr[-300:], got))
            call(nd.port, "POST", "/tables/events", EVENTS)
            load = Load([nd], writers=4, readers=2).start()
            time.sleep(1)
            t0 = time.time()
            k = killed()
            time.sleep(4)
            t1 = time.time()
            load.finish()
            after = rows(nd.port)
            info[f"{where}, a node taking writes: of the killed INSERT"] = {got: "nothing applied", got + n: "everything applied"}.get(after, after)
            # (judged from the kill on: while the INSERT runs, its writes and the node's acks share one disk, and on a CI
            # runner's an ack waited 3.5 s behind a 60M-row INSERT's (12-11, #1627), where a faster disk shows none)
            waits = {"while the INSERT ran": load.stall(t0, k), "after its kill": load.stall(k, t1)}
            info[f"{where}, a node taking writes: the longest wait for an ack (s)"] = waits
            check(f"{where}, a node taking writes: pondra sql killed mid-INSERT; none of it or all of it, the node's writers go on",
                  after in (got, got + n) and load.since(k) and waits["after its kill"] < 3 and nd.alive(), (after, waits))
            load.exactly_once(f"{where}, a node taking writes")
            if s3:  # (SlateDB tries again for as long as a bucket says no)
                t0 = time.time()
                r = subprocess.run([harness.BIN, "sql", "--dir", "s3://no-such-bucket/lake", "SELECT 1"], capture_output=True, text=True, timeout=120)
                check("pondra sql on a bucket that isn't there says so, at once", r.returncode != 0 and "NoSuchBucket" in r.stderr and time.time() - t0 < 30, r.stderr[-300:])
        finally:
            if nd:
                nd.kill()
            if sim:
                sim.kill()
                harness.LAKES.remove(lake)


PARTS = {"storage": storage, "cutoff": cutoff, "catalog": catalog, "restart": restart, "clients": clients, "doors": doors, "flight": flight, "disk": disk, "cache": cache, "acks": acks, "server": server, "cli": cli}

if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("parts", nargs="*", help=f"any of {', '.join(PARTS)} (default: all)")
    ap.add_argument("--secs", type=float, default=20, help="how long each fault lasts (an outage: 40 s)")
    ap.add_argument("--port", type=int, default=8700, help="the first node's port")
    ap.add_argument("--keep", action="store_true", help="keep the lakes (and the node logs)")
    ap.add_argument("--real", action="store_true", help="a real bucket (R2, S3) for the parts on one, named by AWS_ENDPOINT, AWS_ACCESS_KEY_ID, "
                    "AWS_SECRET_ACCESS_KEY, AWS_REGION and PONDRA_BUCKET (default parts: storage cutoff)")
    A = ap.parse_args()
    if A.real and not A.parts:
        A.parts = ["storage", "cutoff"]
    if unknown := set(A.parts) - set(PARTS):
        ap.error(f"no such part: {', '.join(unknown)}")
    for PART in A.parts or list(PARTS):
        print(f"-- {PART}", flush=True)
        failed = sum(not v for v in checks.values())
        with cover.unit(f"resilience.{PART}") as said:  # (what it ran, for the impact map: nothing unless PONDRA_COVER_DIR)
            try:
                PARTS[PART](A)
            except Exception as e:
                check("ran to its end", False, repr(e)[-2000:])
            said["ok"] = sum(not v for v in checks.values()) == failed
    ok = bool(checks) and all(checks.values())
    print(json.dumps({"resilience": checks, "ok": ok, "info": info}, indent=1, default=str))
    sys.exit(0 if ok else 1)
