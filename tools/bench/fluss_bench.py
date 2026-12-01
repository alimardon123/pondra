#!/usr/bin/env python3
"""Fluss and Pondra side by side, each through its own Python client, on one machine.

Apache Fluss (1.0) is a streaming store for Flink: each table a log of Arrow batches in buckets,
primary-key tables kept in RocksDB for lookups, and tiering to a lake. Pondra keeps a log too, and
the same binary answers SQL over it. Each runs as its quick start runs it: Fluss's
`local-cluster.sh` (ZooKeeper, a coordinator and a tablet server: three JVMs), one `pondra serve`.
Both are measured on what both do:

- start_s: from launching the servers to a row written and read back;
- processes, idle_mb: the servers' processes and memory once started, idle;
- append: N bids (Nexmark's seven columns, from nexmark.py) sent as Arrow batches of 10,000 until
  every one is acknowledged (Fluss: one writer over four buckets, acks=all; Pondra: four
  producers at once, each exactly once);
- ack_ms: one row at a time, written and acknowledged (p50, p99; Fluss's writer told not to wait
  for more rows, its batch timeout 0, as Kafka's linger.ms=0);
- fresh_ms: a row every 20 ms, from its write to a reader following the table (Fluss's log
  scanner, its fetches waiting 5 ms at most: at its default of 500 ms a fetch answered only when
  its wait ended, about 340 ms late; Pondra's watch);
- scan: two of the seven columns of every bid, read back as Arrow;
- group: bids per channel and the highest price (Pondra: SQL on the server; Fluss: its client
  reads the two columns and pyarrow groups them, since SQL over Fluss needs Flink);
- upsert: M people written, then each again with another city (Fluss: a primary-key table, its
  Python client's upsert a row at a time; Pondra: a keyed table, Arrow batches);
- lookup_ms: random keys one at a time, each answer checked (p50, p99). Fluss's client waits 100 ms
  for a batch of lookups to fill, which Java's client can lower and Python's can't (fluss-rust's
  lookup_batch_timeout_ms), and one lookuper does one lookup at a time;
- lookups_per_s: the same keys with 64 lookups in flight (Fluss: 64 lookupers, whose lookups the
  client batches together; Pondra: 64 connections), each answer checked.
- memory_mb: the servers' memory at the end, and memory_settled_mb 15 s later, once each has given
  back what it had freed (Pondra's allocator keeps freed pages 10 s for the next query).

  fluss_bench.py --fluss <fluss-1.0.0 folder> [--rows 10000000] [--people 1000000] [--engines pondra,fluss]
  (pip install pyfluss==1.0.0 duckdb pyarrow; Fluss needs Java 11 or newer)

On a cluster, the same measures against machines that already run both (tools/cloud/fluss.sh up, and
tools/cloud/cluster.sh start with PONDRA_ADMIN_TOKEN in env.sh, sourced first):

  fluss_bench.py --fluss-bootstrap 10.0.0.1:7161 --pondra-nodes 10.0.0.1:8080,10.0.0.2:8080,10.0.0.3:8080

--pondra-nodes: appends and upserts are dealt round-robin over the nodes (each node its own producers);
DDL, the ticks, the freshness reader, scan and group go to the leader (the whole table, as the leader
has every commit); lookups are spread over all the nodes. A follower takes /append and forwards its
flush to the leader (src/server.rs `append`, `commit`), so a node taking a share is no different to
the cluster. The tables get a name of this run's (a lake is shared) and are dropped at the end.
--fluss-bootstrap: the Fluss cluster is not started or stopped here; its buckets are 4 a tablet server.
On a cluster start_s, processes, idle_mb and memory_mb, memory_settled_mb are "n/a": the servers are
not this machine's processes (their memory is on their own machines, not measured here).
"""
import argparse, asyncio, itertools, json, os, random, shutil, subprocess, sys, tempfile, threading, time, uuid
from concurrent.futures import ThreadPoolExecutor
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, ".."), os.path.join(HERE, "..", "..", "python")]
import pyarrow as pa, pyarrow.compute as pc
from nexmark import duck_rows

BATCH = 10_000
CITIES = ["Phoenix", "Boise", "Portland", "Seattle", "Kent"]


def pct(xs, p):
    return round(sorted(xs)[min(len(xs) - 1, int(len(xs) * p))] * 1000, 2) if xs else None


def spread(xs):
    return {"p50": pct(xs, 0.5), "p99": pct(xs, 0.99), "n": len(xs)}


def rss_mb(pids):
    """Resident memory of these processes and their children, in MB."""
    out = subprocess.run(["ps", "-e", "-o", "pid=,ppid=,rss="], capture_output=True, text=True).stdout.split()
    rows = [tuple(map(int, out[i:i + 3])) for i in range(0, len(out), 3)]
    keep, grew = set(pids), True
    while grew:
        more = {p for p, pp, _ in rows if pp in keep} - keep
        keep |= more
        grew = bool(more)
    return round(sum(r for p, _, r in rows if p in keep) / 1024)


def data(rows, people):
    """The bids and the people (twice: the second time each in another city), made before any clock."""
    bids = [b.cast(pa.schema([(f.name, pa.string() if pa.types.is_string(f.type) or pa.types.is_large_string(f.type) else f.type) for f in b.schema]))
            for b in duck_rows("bid", 0, rows).to_batches(BATCH)]
    first = pa.table({"id": pa.array(range(people), pa.int64()), "city": pa.array([CITIES[i % 5] for i in range(people)])})
    again = first.set_column(1, "city", pa.array([CITIES[(i + 1) % 5] for i in range(people)]))
    return bids, first, again


class Pondra:
    """One `pondra serve` here, or (--pondra-nodes) a running cluster, its token from PONDRA_ADMIN_TOKEN.
    The leader does what must be ordered: DDL, the ticks and the freshness reader, scan and group (a
    whole table, from the leader's view of every commit). Appends and upserts are dealt over every node;
    lookups too (a follower answers from its replica, which may lag a commit: `wrong` counts that)."""
    name = "pondra"

    def __init__(self, a):
        import pondra
        self.pondra = pondra
        self.cluster = bool(a.pondra_nodes)
        self.pre = f"pb{uuid.uuid4().hex[:8]}_" if self.cluster else ""  # (a shared lake: this run's own tables)
        self._rr = itertools.count()
        if self.cluster:
            self.urls = [f"http://{x.strip()}" for x in a.pondra_nodes.split(",") if x.strip()]
            self.token, self.node, self.lake = os.environ["PONDRA_ADMIN_TOKEN"], None, None
        else:
            import harness
            harness.A = argparse.Namespace(s3=False, port=a.port)
            self.lake = tempfile.mkdtemp(prefix="pondra-fluss-")
            self.node = harness.Node(self.lake, a.port)
            self.urls, self.token = [f"http://127.0.0.1:{a.port}"], None
        self.leader, self.nodes = self.urls[0], len(self.urls)

    def connect(self, url=None):
        return self.pondra.connect(url or self.leader, token=self.token, echo=False)

    def leader_of(self):
        """The node whose /stats says it leads (the one whose commits order the rest)."""
        for u in self.urls:
            if json.loads(self.connect(u)._call("GET", "/stats")).get("role") == "leader":
                return u
        raise RuntimeError("no node of the cluster leads: is it formed?")

    def start(self):
        if self.node:
            self.node.start()
        else:
            self.leader = self.leader_of()
        self.db = self.connect()
        self.readers = [self.connect(u) for u in self.urls] if self.cluster else [self.db]
        self.db.sql(f"CREATE TABLE {self.pre}warm (x BIGINT)")
        self.db.append(f"{self.pre}warm", [{"x": 1}])
        assert self.db.sql(f"SELECT count(*) AS n FROM {self.pre}warm").collect()["n"][0].as_py() == 1
        if self.cluster:
            print(f"pondra: {self.nodes} nodes, leader {self.leader}", file=sys.stderr, flush=True)
            return None
        return [self.node.p.pid]

    def stop(self):
        if self.node:
            self.node.kill()
            shutil.rmtree(self.lake, ignore_errors=True)
        elif getattr(self, "db", None):  # (a shared lake: this run's tables go)
            for t in ("warm", "bid", "people", "ticks"):
                self.db.sql(f"DROP TABLE IF EXISTS {self.pre}{t}")

    def make(self, schema):
        cols = ", ".join(f"{f.name} {'BIGINT' if pa.types.is_integer(f.type) else 'TIMESTAMP' if pa.types.is_timestamp(f.type) else 'VARCHAR'}" for f in schema)
        self.db.sql(f"CREATE TABLE {self.pre}bid ({cols})")
        self.db.sql(f"CREATE TABLE {self.pre}people (id BIGINT PRIMARY KEY, city VARCHAR)")
        self.db.sql(f"CREATE TABLE {self.pre}ticks (i BIGINT, sent DOUBLE)")

    def deal(self, items, writers, send):
        """Items dealt round-robin over the nodes; each node's share sent by `writers` threads, each with a
        connection of its own (its own producer name and seq). One node: one share, as before."""
        threads = []
        for n, url in enumerate(self.urls):
            share = items[n::len(self.urls)]
            threads += [threading.Thread(target=send, args=(url, share[i::writers])) for i in range(writers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    def append(self, bids, writers=4):
        def send(url, part):
            db = self.connect(url)
            for b in part:
                db.append(f"{self.pre}bid", pa.Table.from_batches([b]))
        self.deal(bids, writers, send)

    def ack(self, i):
        self.db.append(f"{self.pre}ticks", [{"i": i, "sent": time.time()}])

    def follow(self, n, seen, ready):
        """Each of the next `n` rows of `ticks` as it arrives: its delay since it was sent."""
        db = self.connect()
        rows = db.watch(f"{self.pre}ticks", after=None)
        ready.set()
        for row in rows:
            seen.append(time.time() - row["sent"])
            if len(seen) >= n:
                return

    def tick(self, i):
        self.ack(i)

    def scan(self):
        return self.db.sql(f"SELECT auction, price FROM {self.pre}bid").collect()

    def group(self):
        return self.db.sql(f"SELECT channel, count(*) AS n, max(price) AS top FROM {self.pre}bid GROUP BY channel ORDER BY channel").collect()

    def upsert(self, people):
        def send(url, part):
            db = self.connect(url)
            for b in part:
                db.append(f"{self.pre}people", pa.Table.from_batches([b]))
        self.deal(list(people.to_batches(100_000)), 1, send)

    def lookup(self, key):
        row = self.readers[next(self._rr) % len(self.readers)].lookup(f"{self.pre}people", key)
        return row and row["city"]

    def lookups(self, keys, inflight):
        def some(i, part):
            db = self.connect(self.urls[i % len(self.urls)])
            return [(k, (db.lookup(f"{self.pre}people", k) or {}).get("city")) for k in part]
        with ThreadPoolExecutor(inflight) as pool:
            return dict(x for part in pool.map(lambda i: some(i, keys[i::inflight]), range(inflight)) for x in part)


class Fluss:
    """Fluss's own quick start: `bin/local-cluster.sh start`, its data in a folder of this run's. Its client
    is asyncio's (each call made inside a running loop), so each step is a coroutine run to its end."""
    name = "fluss"

    def __init__(self, a):
        import fluss
        self.fl, self.home, self.dir = fluss, a.fluss, tempfile.mkdtemp(prefix="fluss-bench-")
        self.loop = asyncio.new_event_loop()
        self.cluster = bool(a.fluss_bootstrap)  # (a running cluster, its coordinator's address: tools/cloud/fluss.sh up)
        self.bootstrap = a.fluss_bootstrap or "127.0.0.1:9123"
        self.pre = f"fb{uuid.uuid4().hex[:8]}_" if self.cluster else ""  # (a cluster lives on: this run's own tables)
        self.buckets, self.nodes = 4, 1

    def go(self, step):
        return self.loop.run_until_complete(step)

    async def tablet_servers(self):
        return sum(n.server_type == "TabletServer" for n in await self.admin.get_server_nodes())

    def start(self):
        if self.cluster:  # (already running: nothing is started here; its tablet servers set the buckets)
            self.go(self.connect())
            self.nodes = self.go(self.tablet_servers())
            self.buckets = 4 * self.nodes  # (4 a tablet server, the default's: every server holds buckets)
            return None
        conf = os.path.join(self.dir, "conf")
        shutil.copytree(os.path.join(self.home, "conf"), conf)
        # (A tablet server refuses writes once its disk is 85% used, as `df` counts it. A machine whose writable
        # space is an allowance smaller than its disk, as a cloud sandbox's, looks full; the limit is lifted.)
        with open(os.path.join(conf, "server.yaml"), "a") as f:
            f.write(f"\ndata.dir: {self.dir}/data\nremote.data.dir: {self.dir}/remote\nserver.data-disk.write-limit-ratio: 1.0\n")
        with open(os.path.join(conf, "zookeeper.properties"), "a") as f:
            f.write(f"\ndataDir={self.dir}/zookeeper\n")
        os.makedirs(os.path.join(self.dir, "log"))
        self.env = {**os.environ, "FLUSS_CONF_DIR": conf, "FLUSS_LOG_DIR": os.path.join(self.dir, "log"), "FLUSS_PID_DIR": self.dir}
        subprocess.run([os.path.join(self.home, "bin", "local-cluster.sh"), "start"], env=self.env, check=True, capture_output=True)
        self.go(self.connect())
        return [int(p) for p in subprocess.run(["pgrep", "-f", self.dir], capture_output=True, text=True).stdout.split()]

    async def connect(self):
        fl, deadline = self.fl, time.time() + 120
        fast = fl.Config({"bootstrap.servers": self.bootstrap})
        fast.writer_batch_timeout_ms = 0
        fast.scanner_log_fetch_wait_max_time_ms = 5
        kv = fl.Config({"bootstrap.servers": self.bootstrap})
        # (Fluss 1.0's tablet server fails an upsert batch whose changelog passes 131,072 records, an
        # IndexOutOfBoundsException in ChangeTypeVectorWriter: an update is two, before and after, and
        # the client's 2 MB batches of rows this small hold more. 512 KB batches stay under it.)
        kv.writer_batch_size = 512 * 1024
        kv.writer_dynamic_batch_size_min = 128 * 1024
        while True:
            try:
                self.conn = await fl.FlussConnection.create(fl.Config({"bootstrap.servers": self.bootstrap}))
                self.fast = await fl.FlussConnection.create(fast)
                self.kv = await fl.FlussConnection.create(kv)
                self.admin = self.conn.get_admin()
                await self.admin.create_database("bench", ignore_if_exists=True)
                warm = await self.table(self.pre + "warm", pa.schema([("x", pa.int64())]), buckets=1)
                await warm.new_append().create_writer().write_arrow_batch(pa.record_batch({"x": pa.array([1], pa.int64())})).wait()
                if (await self.read(warm)).num_rows == 1:
                    return
            except Exception:
                if time.time() > deadline:
                    raise
            await asyncio.sleep(0.1)

    def stop(self):
        if self.cluster:  # (the cluster is fluss.sh's to stop)
            shutil.rmtree(self.dir, ignore_errors=True)
            return
        subprocess.run([os.path.join(self.home, "bin", "local-cluster.sh"), "stop"], env=self.env, capture_output=True)
        for p in subprocess.run(["pgrep", "-f", self.dir], capture_output=True, text=True).stdout.split():
            subprocess.run(["kill", "-9", p])
        shutil.rmtree(self.dir, ignore_errors=True)

    async def table(self, name, schema, keys=None, buckets=None, conn=None):
        fl = self.fl
        path = fl.TablePath("bench", name)
        await self.admin.create_table(path, fl.TableDescriptor(fl.Schema(schema, primary_keys=keys), bucket_count=buckets or self.buckets), True)
        return await (conn or self.conn).get_table(path)

    async def read(self, table, columns=None):
        scan = table.new_scan()
        s = await (scan.project_by_name(columns) if columns else scan).create_record_batch_log_scanner()
        s.subscribe_buckets({b: self.fl.EARLIEST_OFFSET for b in range(table.get_table_info().num_buckets)})
        return await s.to_arrow()  # (up to the latest offsets)

    def make(self, schema):
        async def make():
            self.bid = await self.table(self.pre + "bid", schema)
            self.people = await self.table(self.pre + "people", pa.schema([("id", pa.int64()), ("city", pa.string())]), keys=["id"], conn=self.kv)
            self.ticks = await self.table(self.pre + "ticks", pa.schema([("i", pa.int64()), ("sent", pa.float64())]), buckets=1, conn=self.fast)
            self.ticker = self.ticks.new_append().create_writer()
            self.lookuper = self.people.new_lookup().create_lookuper()
        self.go(make())

    def append(self, bids):
        async def append():
            w = self.bid.new_append().create_writer()
            for b in bids:
                w.write_arrow_batch(b)
            await w.flush()
        self.go(append())

    def ack(self, i):
        async def ack():
            await self.ticker.append({"i": i, "sent": time.time()}).wait()
        self.go(ack())

    def follow(self, n, seen, ready):
        async def follow():
            s = await self.ticks.new_scan().create_record_batch_log_scanner()
            end = await self.admin.list_offsets(self.fl.TablePath("bench", self.pre + "ticks"), [0], self.fl.OffsetSpec.latest())
            s.subscribe(0, end[0])
            ready.set()
            while len(seen) < n:
                t = await s.poll_arrow(100)
                now = time.time()
                seen.extend(now - x for x in t.column("sent").to_pylist())
        asyncio.new_event_loop().run_until_complete(follow())

    def tick(self, i):
        self.ack(i)

    def scan(self):
        return self.go(self.read(self.bid, ["auction", "price"]))

    def group(self):
        t = self.go(self.read(self.bid, ["channel", "price"])).group_by("channel").aggregate([("price", "count"), ("price", "max")])
        return pa.table({"channel": t["channel"], "n": t["price_count"], "top": t["price_max"]}).sort_by("channel")

    def upsert(self, people):
        # (A batch the server refuses fails every row's handle in it, and a batch holds thousands of rows:
        # a handle every 1,000 rows, awaited after the flush, sees any. Awaiting each costs Python 0.17 ms.)
        async def upsert():
            w, kept = self.people.new_upsert().create_writer(), []
            for i, row in enumerate(people.to_pylist()):
                h = w.upsert(row)
                if i % 1000 == 999 or i == people.num_rows - 1:
                    kept.append(h)
            await w.flush()
            for h in kept:
                await h.wait()
        self.go(upsert())

    def lookup(self, key):
        async def lookup():
            return await self.lookuper.lookup({"id": key})
        row = self.go(lookup())
        return row and row["city"]

    def lookups(self, keys, inflight):
        async def some(part):
            lookuper = self.people.new_lookup().create_lookuper()
            return [(k, ((await lookuper.lookup({"id": k})) or {}).get("city")) for k in part]
        async def every():
            return await asyncio.gather(*[some(keys[i::inflight]) for i in range(inflight)])
        return dict(x for part in self.go(every()) for x in part)


def bench(engine, a, bids, first, again):
    out = {"engine": engine.name}
    say = lambda what: print(f"{engine.name}: {what}", file=sys.stderr, flush=True)
    t0 = time.time()
    pids = engine.start()  # (None: a running cluster, whose processes are not this machine's)
    local = pids is not None
    out["start_s"] = round(time.time() - t0, 2) if local else "n/a"
    out["nodes"] = engine.nodes
    if local:
        time.sleep(5)
        out["processes"], out["idle_mb"] = len(pids), rss_mb(pids)
    else:
        out["processes"] = out["idle_mb"] = "n/a"
    mem = (lambda: rss_mb(pids)) if local else (lambda: "n/a")
    say("started" if local else f"a cluster of {engine.nodes} nodes")
    engine.make(bids[0].schema)
    rows = sum(b.num_rows for b in bids)
    t = time.time()
    engine.append(bids)
    s = time.time() - t
    out["append"] = {"rows": rows, "secs": round(s, 2), "rows_per_s": round(rows / s)}
    say("appended")
    took = []
    for i in range(a.acks):
        t = time.time()
        engine.ack(i)
        took.append(time.time() - t)
    out["ack_ms"] = spread(took)
    say("acked")
    seen, ready = [], threading.Event()
    reader = threading.Thread(target=engine.follow, args=(a.ticks, seen, ready), daemon=True)
    reader.start()
    ready.wait(30)
    time.sleep(1)
    for i in range(a.ticks):
        engine.tick(a.acks + i)
        time.sleep(0.02)
    reader.join(30)
    out["fresh_ms"] = spread(seen)
    say("followed")
    t = time.time()
    got = engine.scan()
    s = time.time() - t
    out["scan"] = {"rows": got.num_rows, "secs": round(s, 2), "rows_per_s": round(got.num_rows / s), "right": got.num_rows == rows}
    t = time.time()
    got = engine.group()
    out["group"] = {"secs": round(time.time() - t, 2), "answer": [list(r.values()) for r in got.to_pylist()]}
    say("scanned and grouped")
    t = time.time()
    engine.upsert(first)
    engine.upsert(again)
    s = time.time() - t
    out["upsert"] = {"rows": 2 * first.num_rows, "secs": round(s, 2), "rows_per_s": round(2 * first.num_rows / s)}
    say("upserted")
    keys, took, wrong = random.Random(1).sample(range(first.num_rows), a.lookups), [], 0
    for k in keys:
        t = time.time()
        city = engine.lookup(k)
        took.append(time.time() - t)
        wrong += city != CITIES[(k + 1) % 5]
    out["lookup_ms"] = {**spread(took), "wrong": wrong}
    t = time.time()
    got = engine.lookups(keys, 64)
    s = time.time() - t
    out["lookups_per_s"] = {"in_flight": 64, "n": len(keys), "per_s": round(len(keys) / s), "wrong": sum(got.get(k) != CITIES[(k + 1) % 5] for k in keys)}
    out["memory_mb"] = mem()
    time.sleep(15 if local else 0)
    out["memory_settled_mb"] = mem()
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--fluss", default=os.path.expanduser("~/engines/fluss-1.0.0"))
    ap.add_argument("--rows", type=int, default=10_000_000)
    ap.add_argument("--people", type=int, default=1_000_000)
    ap.add_argument("--acks", type=int, default=1000)
    ap.add_argument("--ticks", type=int, default=500)
    ap.add_argument("--lookups", type=int, default=2000)
    ap.add_argument("--engines", default="pondra,fluss")
    ap.add_argument("--port", type=int, default=8295)
    ap.add_argument("--fluss-bootstrap", help="host:port of a running Fluss cluster's coordinator (tools/cloud/fluss.sh up)")
    ap.add_argument("--pondra-nodes", help="host:port,host:port,... of a running Pondra cluster (PONDRA_ADMIN_TOKEN in env)")
    a = ap.parse_args()
    if a.pondra_nodes and not os.environ.get("PONDRA_ADMIN_TOKEN"):
        sys.exit("--pondra-nodes needs PONDRA_ADMIN_TOKEN in the environment (. ./env.sh)")
    bids, first, again = data(a.rows, a.people)
    for name in a.engines.split(","):
        engine = {"pondra": Pondra, "fluss": Fluss}[name](a)
        try:
            print(json.dumps(bench(engine, a, bids, first, again)), flush=True)
        finally:
            engine.stop()
