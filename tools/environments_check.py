#!/usr/bin/env python3
"""Branches (ADR-047): `CREATE DATABASE dev CLONE prod` is prod as it was, copying none of its files;
its writes are its own; prod keeps the files it reads while it lives, through merges, purges and
retention; `pondra.diff` tells their rows apart; `ALTER DATABASE dev REFRESH [t]` brings a table
(a view: the tables it reads; none named: all) and what follows it up to prod's present; a branch of
a branch; `DROP DATABASE … PURGE` lets go (a plain DROP keeps it to be undropped, pins and all). A base that signs in on its own (a user, no token shared with the
branch): its branch's REFRESH and unpin go by the branch's own key, and a clone's REFRESH stays within
the schemas it took (`signed_in_check`). Who makes a branch and who may drop it: `owners_check` (a user
with CLONE branches a database and owns the branch; only its owner, or an admin, drops it). What a branch
holds back of what its maker may not read in the base: `withheld_check` (ADR-162).

  environments_check.py [--new target/release/pondra] [--work DIR] [--port 9780] [--s3]
  environments_check.py --across [--new target/release/pondra] [--work DIR] [--port 9780]

With --s3 the lakes are on s3://$PONDRA_BUCKET (AWS_* point at R2, MinIO or tools/sim_r2.py), where a
branch reads its base's files through the bucket's own store.

prod's node tiers only when asked (`POST /tier`), keeps its past one second (`--retain-secs 1`) and
purges changed rows every round (`PONDRA_PURGE_ROWS=1`), so what a branch reads would be deleted at
once if nothing kept it. Prints the checks as JSON and exits 1 if one fails (the lakes and the nodes'
logs are then kept in --work).

--across (ADR-058) runs alone, on moto (tools/sim_r2.py, no latency) with buckets acme-prod and
acme-dev: prod is a server of its own, and dev, another server, attaches it READ_ONLY with a read-only
key of prod's bucket and prod's URL, clones a schema of it into its own bucket and writes only there.
Two gates in front of moto (`Gate`) refuse what dev's own key may not reach and what the read-only key
may not write, and count it: the check asserts the counts.
"""
import argparse, base64, concurrent.futures, glob, http.client, http.server, json, os, re, shutil, signal, socket, subprocess, sys, tempfile, threading, time, urllib.error, urllib.parse, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from upgrade_check import Node, Failed, NODES, OWNER, TOKEN, stop_all, gone  # (a node started and stopped as a scheduler would)


def bucket_of(lake):
    """The S3 client of the environment's endpoint, with a lake's bucket and its prefix there."""
    import boto3
    return boto3.client("s3", endpoint_url=os.environ.get("AWS_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT")), *lake[len("s3://"):].split("/", 1)


def keys(lake):
    """Every object of a lake: a folder's files, or a bucket's keys under its prefix."""
    if not lake.startswith("s3://"):
        return sorted(glob.glob(os.path.join(lake, "**", "*"), recursive=True))
    s3, bucket, prefix = bucket_of(lake)
    return sorted(o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix + "/") for o in page.get("Contents", []))


def bodies(lake):
    """Every object of a lake with its bytes, as they are stored. One that a running node deletes between the list and its read is left out."""
    if not lake.startswith("s3://"):
        def read(k):
            try:
                return open(k, "rb").read()
            except (FileNotFoundError, IsADirectoryError):
                return None
    else:
        s3, bucket, _ = bucket_of(lake)

        def read(k):
            try:
                return s3.get_object(Bucket=bucket, Key=k)["Body"].read()
            except s3.exceptions.NoSuchKey:
                return None
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        names = keys(lake)
        yield from ((k, data) for k, data in zip(names, pool.map(read, names)) if data is not None)


def parquet(lake):
    return [k for k in keys(lake) if "/data/" in k and k.endswith(".parquet")]


def marked(folder, mark):
    """The files under `folder` that hold `mark`: as bytes, and inside each zstd frame of them (the catalog's segments and the
    parquet files are zstd-compressed, so a plain search finds none of them)."""
    import zstandard
    magic, found = b"\x28\xb5\x2f\xfd", []
    for k, data in bodies(folder):
        texts, i = [data], data.find(magic)
        while i >= 0:
            try:
                texts.append(zstandard.ZstdDecompressor().stream_reader(data[i:]).read(64 << 20))
            except zstandard.ZstdError:
                pass
            i = data.find(magic, i + 1)
        if any(mark.encode() in t for t in texts):
            found.append(k)
    return found


def raw(port, method, path, body, headers):
    """A request to the node on `port` with exactly these headers (no token of the test's own): (status, text)."""
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=body.encode() if body else None, method=method, headers=headers)
    try:
        r = urllib.request.urlopen(req, timeout=30)
        return r.status, r.read().decode(errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")
    except OSError as e:
        return 0, str(e)


def s3_env(endpoint, key):
    """A node's bucket settings: the endpoint its buckets are reached by (moto, or a gate), its own master key."""
    return {"AWS_ENDPOINT": endpoint, "AWS_ENDPOINT_URL": endpoint, "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
            "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true", "PONDRA_SECRET_KEY": key, "PONDRA_PURGE_ROWS": "1"}


def moto(port, work):
    """moto's S3 (tools/sim_r2.py without its latency) on `port`, with the buckets across_check uses, once it answers."""
    import boto3
    log = os.path.join(work, f"moto-{port}.log")
    p = subprocess.Popen([sys.executable, os.path.join(HERE, "sim_r2.py"), "--port", str(port), "--zero"], stdout=open(log, "w"), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    s3 = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{port}", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    deadline = time.time() + 60
    while True:
        try:
            s3.list_buckets()
            break
        except Exception:  # (not up yet)
            if p.poll() is not None or time.time() > deadline:
                raise Failed(f"moto didn't start on {port} (pip install -r tools/requirements.txt): {open(log).read()[-1500:]}")
            time.sleep(0.5)
    for bucket in ("acme-prod", "acme-dev", "acme-backups"):
        s3.create_bucket(Bucket=bucket)
    return p


class Gate:
    """A proxy on 127.0.0.1:`port` in front of moto, for across_check. The environment's endpoint (`env`)
    reaches acme-dev and no other bucket: a request for acme-prod is answered 403 AccessDenied and counted
    (`prod_by_env`). prod's read-only key (`prod_ro`) reads acme-prod, GET and HEAD and lists included: a
    write to it is answered 403 and counted (`prod_writes`), a read forwarded and counted (`prod_reads`)."""

    def __init__(self, upstream, port, counts, env):
        self.upstream, self.counts, self.env, self.lock = urllib.parse.urlsplit(upstream).netloc, counts, env, threading.Lock()
        gate = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"  # (keep-alive, as the store's clients use it)

            def log_message(self, *_):
                pass

            def any(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                bucket = urllib.parse.urlsplit(self.path).path.lstrip("/").split("/", 1)[0]
                if not gate.admit(self.command, bucket):
                    return self.answer(403, "Forbidden", [("Content-Type", "application/xml")],
                                       b"<?xml version='1.0' encoding='UTF-8'?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>")
                c = http.client.HTTPConnection(gate.upstream, timeout=300)
                try:
                    c.request(self.command, self.path, body, {k: v for k, v in self.headers.items() if k.lower() != "connection"})
                    r = c.getresponse()
                    data = r.read()
                finally:
                    c.close()
                headers = [(k, v) for k, v in r.getheaders() if k.lower() not in ("transfer-encoding", "connection", "content-length")]
                self.answer(r.status, r.reason, headers, data, r.getheader("Content-Length") if self.command == "HEAD" else None)

            def answer(self, status, reason, headers, data, length=None):
                self.send_response_only(status, reason)
                for k, v in headers:
                    self.send_header(k, v)
                self.send_header("Content-Length", length or str(len(data)))  # (a HEAD's is the object's)
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(data)

            do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = any

        class Quiet(http.server.ThreadingHTTPServer):
            def handle_error(self, *_):
                pass  # (a node that drops a kept-alive connection: not the test's business)

        self.server = Quiet(("127.0.0.1", port), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def admit(self, method, bucket):
        """Whether a request goes on to moto; what the gate refuses or reads of prod's bucket is counted."""
        with self.lock:
            if self.env:
                if bucket == "acme-prod":
                    self.counts["prod_by_env"] += 1
                return bucket == "acme-dev"
            if bucket != "acme-prod":
                return False
            if method not in ("GET", "HEAD"):
                self.counts["prod_writes"] += 1
                return False
            self.counts["prod_reads"] += 1
            return True

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class Anon(Node):
    """A node the test calls with no token of its own: it has none (token=False), so the test's admin token
    never reaches it, and what it sends on to another server carries only the TYPE pondra secret's token
    (`across_check`). The test is the program that started it (`x-pondra-owner`), so it stays an admin here
    once a user signs in, as the shell is."""

    def call(self, method, path, body=None, headers=None, timeout=120):
        data = body if isinstance(body, (bytes, type(None))) else (body if isinstance(body, str) else json.dumps(body)).encode()
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", data=data, method=method, headers={"x-pondra-owner": OWNER, **(headers or {})})
        try:
            out = urllib.request.urlopen(req, timeout=timeout).read()
        except urllib.error.HTTPError as e:
            raise Failed(f"{method} {path} {body if isinstance(body, str) else ''}: {e.code} {e.read().decode(errors='replace')[:800]}") from None
        return json.loads(out) if out[:1] in (b"{", b"[") else out


def environments_check(bin, work, port, root):
    prod_dir, dev_dir = root + "/prod", root + "/dev"
    env = {"PONDRA_PURGE_ROWS": "1"}
    prod = Node(bin, prod_dir, port, work, "--retain-secs", "1", env=env).start()
    q = prod.q

    def rows(n, sql):
        return [tuple(r.values()) for r in n.q(sql)]

    def refused(n, sql):
        try:
            n.q(sql)
            return ""
        except Failed as e:
            return str(e)

    def until(f, secs=30):
        deadline = time.time() + secs
        while True:
            v = f()
            if v or time.time() > deadline:
                return v
            time.sleep(0.5)

    def same(what, got, want):
        """`got == want`; when not, the run's log says what differs first (these checks compare whole answers)."""
        if got != want:
            first = [(i, g, w) for i, (g, w) in enumerate(zip(got, want)) if g != w][:3]
            print(f"{what}: {len(got)} rows, {len(want)} wanted; the first that differ (index, got, wanted): {first}", file=sys.stderr)
        return got == want

    checks = {}
    # prod: files merged and purged, rows still in the log, changed rows, a keyed table, a view, a task,
    # a secret and a workspace file.
    q("CREATE SCHEMA sales")
    q("CREATE TABLE sales.orders (id BIGINT, amount DOUBLE)")
    for i in range(4):  # (small files, for maintenance to merge later)
        q(f"INSERT INTO sales.orders SELECT x, x * 1.5 FROM generate_series({i * 250 + 1}, {(i + 1) * 250}) AS s(x)")
        prod.post("/tier")
    q("CREATE TABLE k (id BIGINT PRIMARY KEY, v VARCHAR)")
    q("INSERT INTO k VALUES (1, 'one'), (2, 'two'), (3, 'three')")
    q("CREATE TABLE kv (id BIGINT PRIMARY KEY, v VARCHAR)")
    q("INSERT INTO kv VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    q("CREATE TABLE ledger (id BIGINT, amount BIGINT, CONSTRAINT balanced EXPECT (sum(amount) >= 0))")  # (a whole-table rule)
    q("INSERT INTO ledger VALUES (1, 10), (2, -4)")
    q("CREATE TABLE never (id BIGINT, amount DOUBLE)")  # (no key, and prod never changes a row of it)
    q("INSERT INTO never VALUES (1, 10), (2, 20), (3, 30)")
    q("CREATE MATERIALIZED VIEW outgo (CONSTRAINT bounded EXPECT (sum(amount) >= -50)) AS SELECT id, amount FROM ledger WHERE amount < 0")  # (a view's)
    q("CREATE MATERIALIZED VIEW sales.totals AS SELECT id % 2 AS odd, count(*) AS n, sum(amount) AS s FROM sales.orders GROUP BY id % 2")
    prod.post("/tier")
    q("UPDATE sales.orders SET amount = -1 WHERE id <= 10")
    q("DELETE FROM sales.orders WHERE id BETWEEN 11 AND 20")
    q("INSERT INTO sales.orders VALUES (2001, 7.0), (2002, 8.0)")  # (in the log when branched)
    q("UPDATE k SET v = 'TWO' WHERE id = 2")
    q("INSERT INTO ledger VALUES (3, 1)")  # (in the log when branched)
    q("CREATE TASK nightly SCHEDULE '1 hour' AS INSERT INTO k VALUES (99, 'task')")
    q("CREATE SECRET s3_prod (TYPE s3, KEY_ID 'id', SECRET 'secret', SCOPE 's3://prod-bucket/')")
    q("CREATE SHARE acme")
    q("ALTER SHARE acme ADD TABLE sales.orders")
    q("CREATE RECIPIENT acme_corp")
    q("GRANT SELECT ON SHARE acme TO RECIPIENT acme_corp")
    prod.call("PUT", "/files/etl/orders.sql", "SELECT count(*) FROM sales.orders")
    prod.call("PUT", "/files/etl/old.sql", "SELECT 1")
    prod.call("DELETE", "/files/etl/old.sql")  # (deleted: its versions stay prod's, and a branch takes neither them nor its note)
    every = "SELECT _row_id, _version, id, amount FROM sales.orders ORDER BY id"
    keyed = "SELECT _row_id, id, v FROM k ORDER BY id"
    before, before_k, totals = rows(prod, every), rows(prod, keyed), rows(prod, "SELECT odd, n, s FROM sales.totals ORDER BY odd")
    files_before = len(parquet(prod_dir))

    t0 = time.time()
    made = q("CREATE DATABASE dev CLONE prod")
    took = time.time() - t0
    copied = parquet(dev_dir)
    checks["CREATE DATABASE dev CLONE prod leads dev once: one term (`pondra lead`), not a second for a statement"] = \
        len([k for k in keys(dev_dir) if "/cluster/term/" in k]) == 1
    checks["CREATE DATABASE dev CLONE prod copies no file (the log tail and the workspace only)"] = \
        len(copied) == 0 and len(keys(dev_dir)) > 0 and len(parquet(prod_dir)) == files_before
    at_once = until(lambda: rows(prod, every.replace("sales.orders", "dev.sales.orders")) == before) is True
    if not at_once:
        same("prod's read of dev.sales.orders", rows(prod, every.replace("sales.orders", "dev.sales.orders")), before)
    checks["prod reads dev at once: every row as prod had it, ids and versions too (the log tail too)"] = at_once \
        and same("prod's read of dev.k", rows(prod, keyed.replace(" k ", " dev.k ")), before_k) \
        and same("prod's read of dev.sales.totals", rows(prod, "SELECT odd, n, s FROM dev.sales.totals ORDER BY odd"), totals)
    listed = [(r["name"], r.get("base"), r["branches"]) for r in q("SELECT name, base, branches FROM pondra.databases ORDER BY name")]  # (a NULL is left out)
    checks["pondra.databases names dev's base, and prod's branch"] = listed == [("dev", "prod", 0), ("prod", None, 1)]

    # dev's own node: its writes are its own; what reaches the outside starts suspended.
    dev = Node(bin, dev_dir, port + 1, work, "--retain-secs", "1", env=env).start()
    checks["dev answers as prod did, from its own node"] = same("dev's sales.orders", rows(dev, every), before) and same("dev's k", rows(dev, keyed), before_k)
    shared = "SELECT (SELECT count(*) FROM pondra.shares) AS shares, (SELECT count(*) FROM pondra.recipients) AS recipients"
    checks["dev's task starts suspended, and no secret, share or recipient came with it"] = rows(dev, "SELECT name, state FROM pondra.tasks") == [("nightly", "suspended")] \
        and rows(dev, "SELECT count(*) FROM secrets()") == [(0,)] and rows(prod, "SELECT count(*) FROM secrets()") == [(1,)] \
        and rows(dev, shared) == [(0, 0)] and rows(prod, shared) == [(1, 1)]
    # A database keeps the environment its first apply names: dev's, a clone of prod's, never prod's or test's.
    dev.call("PUT", "/files/envs/pondra.toml", '[project]\nname = "envs"\n\n[env.prod]\n\n[branch]\n\n[env.test]\n')
    as_prod = refused(dev, "CALL apply('envs', env => 'prod')")
    checks["a clone never takes its base's env: dev's apply naming prod is refused (403, permission denied)"] = "403" in as_prod and "permission denied" in as_prod
    dev.q("CALL apply('envs', env => 'branch')")
    as_test = refused(dev, "CALL apply('envs', env => 'test')")
    checks["dev's first apply named branch, so test is refused the same way"] = "403" in as_test and "permission denied" in as_test
    deleted = "SELECT name FROM pondra.dropped WHERE kind = 'file'"
    checks["dev has prod's workspace files, and none prod deleted: pondra.dropped lists those in prod alone"] = \
        dev.get("/files/etl/orders.sql") == b"SELECT count(*) FROM sales.orders" and rows(dev, deleted) == [] and rows(prod, deleted) == [("etl/old.sql",)]
    # A task dev makes waits for RESUME too (an apply's, say); one it resumed stays started when made again.
    dev.q("CREATE TASK hourly SCHEDULE '1 hour' AS INSERT INTO k VALUES (98, 'dev')")
    made_suspended = rows(dev, "SELECT name, state FROM pondra.tasks ORDER BY name")
    dev.q("ALTER TASK hourly RESUME")
    dev.q("CREATE OR REPLACE TASK hourly SCHEDULE '2 hours' AS INSERT INTO k VALUES (98, 'dev')")
    checks["a task dev makes starts suspended too, one it resumed stays started when made again, and prod's runs"] = \
        made_suspended == [("hourly", "suspended"), ("nightly", "suspended")] \
        and rows(dev, "SELECT state FROM pondra.tasks WHERE name = 'hourly'") == [("started",)] \
        and rows(prod, "SELECT state FROM pondra.tasks WHERE name = 'nightly'") == [("started",)]
    dev.q("DROP TASK hourly")
    dev.q("INSERT INTO sales.orders VALUES (5001, 1.0)")
    dev.q("UPDATE sales.orders SET amount = 0 WHERE id BETWEEN 21 AND 25")
    dev.q("DELETE FROM sales.orders WHERE id BETWEEN 26 AND 30")
    dev.q("INSERT INTO k VALUES (4, 'dev')")
    dev.q("INSERT OR REPLACE INTO kv VALUES (1, 'dev')")  # (an upsert: a plain INSERT of key 1 is refused, 23505)
    for _ in range(2):
        dev.post("/tier")
    model = {r[2]: r for r in before}
    for i in range(26, 31):
        model.pop(i)
    dev_rows = rows(dev, every)
    changed = {r[2]: r for r in dev_rows}
    checks["dev's writes are its own: dev has them, prod and its files don't"] = \
        sorted(changed) == sorted(list(model) + [5001]) and all(changed[i][3] == 0 for i in range(21, 26)) \
        and rows(prod, every) == before and rows(dev, "SELECT sum(n) FROM sales.totals") == [(len(changed),)] \
        and len(parquet(prod_dir)) == files_before and len(parquet(dev_dir)) > 0
    balanced = lambda n: rows(n, "SELECT object, rule, holds FROM pondra.checks WHERE object IN ('ledger', 'outgo') ORDER BY 1, 2")
    held = lambda ledger, outgo: [("ledger", "balanced", ledger), ("outgo", "bounded", outgo)]
    took_rules = balanced(dev)
    dev.q("INSERT INTO ledger VALUES (4, -100)")
    checks["a table's whole-table rule comes with it, and its view's, their running totals as prod's: dev's writes move dev's alone"] = \
        took_rules == held(True, True) and balanced(dev) == held(False, False) and balanced(prod) == held(True, True)
    diff = until(lambda: (lambda d: d if d == [("delete", 5), ("insert", 1), ("update_postimage", 5), ("update_preimage", 5)] else None)(
        rows(prod, "SELECT _change_type, count(*) FROM pondra.diff('sales.orders', 'dev.sales.orders') GROUP BY 1 ORDER BY 1")))
    checks["pondra.diff('sales.orders', 'dev.sales.orders'): one inserted, five changed, five deleted"] = diff is not None \
        and rows(prod, "SELECT id, amount FROM pondra.diff('sales.orders', 'dev.sales.orders') WHERE _change_type = 'update_postimage' ORDER BY id") == [(i, 0.0) for i in range(21, 26)]
    checks["pondra.diff names the columns an update changed (_changed), and none on an insert or a delete"] = \
        rows(prod, "SELECT _change_type, coalesce(array_to_string(_changed, ','), 'NULL') AS changed, count(*) AS n FROM pondra.diff('sales.orders', 'dev.sales.orders') GROUP BY 1, 2 ORDER BY 1") \
        == [("delete", "NULL", 5), ("insert", "NULL", 1), ("update_postimage", "amount", 5), ("update_preimage", "amount", 5)]  # (a JSON row leaves out a NULL)
    # (two queries match whole, as multisets: a changed row is its old one gone and its new one come)
    of = lambda db: f"(SELECT id, amount FROM {db}sales.orders WHERE id BETWEEN 21 AND 30)"
    checks["pondra.diff of two queries: the rows of each the other lacks, as inserts and deletes"] = \
        rows(prod, f"SELECT _change_type, count(*) FROM pondra.diff({of('')}, {of('dev.')}) GROUP BY 1 ORDER BY 1") == [("delete", 10), ("insert", 5)]
    said = refused(prod, "SELECT * FROM pondra.diff('sales.orders', (SELECT id FROM dev.sales.orders))")
    checks["pondra.diff of two sides with other columns is refused naming the first (42804, a 400)"] = ": 400 " in said and "amount is a column of sales.orders" in said

    # prod moves on: every row changed (purged into position deletes, files a tenth deleted rewritten),
    # small files merged, a table dropped, retention of a second. dev still reads what it listed.
    q("UPDATE sales.orders SET amount = amount + 1")
    q("DELETE FROM sales.orders WHERE id > 900")
    q("DROP TABLE k")
    q("UPDATE kv SET v = 'B' WHERE id = 2")
    q("DELETE FROM kv WHERE id = 3")
    q("INSERT INTO kv VALUES (5, 'e')")
    for _ in range(4):
        prod.post("/tier")
        time.sleep(3)
    time.sleep(12)  # (retention runs every 10 s at most)
    prod.post("/tier")
    dev.stop()
    dev = Node(bin, dev_dir, port + 1, work, "--retain-secs", "1", env=env).start()  # (nothing of prod's files in its memory)
    checks["while prod merges, purges, drops and lets its past go, dev's files stay: dev answers as before after a restart"] = \
        same("dev's sales.orders after a restart", rows(dev, every), dev_rows) \
        and same("dev's k after a restart", rows(dev, keyed), sorted(before_k + [(rows(dev, "SELECT _row_id FROM k WHERE id = 4")[0][0], 4, "dev")], key=lambda r: r[1]))  # (by id, as `keyed` orders: prod's task may have run before the branch, its row 99 after dev's 4)

    # REFRESH: a table and what follows it, as prod has it now (its log tail too); dev's own rows of
    # it go; what dev writes after is newer (an upsert wins, row ids stay unique).
    q("INSERT INTO sales.orders VALUES (3001, 3.0)")
    q("INSERT INTO kv VALUES (6, 'f')")
    kv = "SELECT _row_id, _version, id, v FROM kv ORDER BY id"
    totals_sql = "SELECT odd, n, s FROM sales.totals ORDER BY odd"
    dev.q("CREATE MATERIALIZED VIEW sales.mine AS SELECT id, amount FROM sales.orders WHERE amount > 100")
    # (a table prod never changed a row of: what dev updated and deleted in it comes back as prod has it, and dev changes it again)
    never, never_rows = "SELECT id, amount FROM never ORDER BY id", [(1, 10.0), (2, 20.0), (3, 30.0)]
    dev.q("UPDATE never SET amount = 25 WHERE id = 2")
    dev.q("DELETE FROM never WHERE id = 3")
    dev.post("/tier")
    changed = rows(dev, never)
    dev.q("ALTER DATABASE dev REFRESH never")
    back = rows(dev, never)
    dev.q("UPDATE never SET amount = 26 WHERE id = 2")
    again = rows(dev, never)
    # (and with dev's old rows still in the log under that name, which the one made anew must not read)
    dev.q("DELETE FROM never WHERE id = 3")
    dev.q("ALTER DATABASE dev REFRESH never")
    dev.q("DELETE FROM never WHERE id = 1")
    checks["REFRESH of a table prod never changed a row of: every row as prod has it, and dev may change them again"] = \
        changed == [(1, 10.0), (2, 25.0)] and back == never_rows and again == [(1, 10.0), (2, 26.0), (3, 30.0)] and rows(dev, never) == never_rows[1:] and rows(prod, never) == never_rows
    checks["REFRESH refused while dev has a view of the table prod doesn't, saying what to do"] = \
        "sales.mine" in refused(prod, "ALTER DATABASE dev REFRESH sales.orders")
    dev.q("DROP MATERIALIZED VIEW sales.mine")
    now_rows, now_totals, now_kv, own_k = rows(prod, every), rows(prod, totals_sql), rows(prod, kv), rows(dev, keyed)
    q("ALTER DATABASE dev REFRESH sales.orders")  # (from prod: dev's leader does it)
    checks["prod's next statement reads dev.sales.orders as the REFRESH it asked for left it"] = \
        same("dev.sales.orders right after its REFRESH", rows(prod, every.replace("sales.orders", "dev.sales.orders")), now_rows)
    dev.q("ALTER DATABASE dev REFRESH kv")        # (from dev itself)
    dev.q("ALTER TABLE ledger ADD CONSTRAINT few EXPECT (count(*) < 100)")  # (a rule of dev's own: REFRESH takes it away)
    q("INSERT INTO ledger VALUES (5, 2)")
    dev.q("ALTER DATABASE dev REFRESH ledger")
    checks["REFRESH of a table with a whole-table rule: its rules and its view's, their totals as prod has them now, dev's own taken away"] = \
        balanced(dev) == held(True, True) == balanced(prod) and rows(dev, "SELECT sum(amount) FROM ledger") == [(9,)]
    checks["ALTER DATABASE dev REFRESH t: t and its view as prod has them now (ids, versions, the log tail); other tables as they were"] = \
        rows(dev, every) == now_rows and rows(dev, totals_sql) == now_totals and rows(dev, kv) == now_kv and rows(dev, keyed) == own_k
    dev.q("INSERT OR REPLACE INTO kv VALUES (1, 'after')")  # (an upsert: what dev writes after is newer)
    dev.q("INSERT INTO sales.orders VALUES (6001, 6.0)")
    dev.q("UPDATE sales.orders SET amount = 9 WHERE id = 3001")
    for _ in range(2):
        dev.post("/tier")
    checks["…what dev writes after it is newer: an upsert wins through tiering, row ids stay unique, prod unchanged"] = \
        rows(dev, "SELECT v FROM kv WHERE id = 1") == [("after",)] and rows(dev, "SELECT count(*) = count(DISTINCT _row_id) FROM sales.orders") == [(True,)] \
        and rows(dev, "SELECT amount FROM sales.orders WHERE id IN (3001, 6001) ORDER BY id") == [(9.0,), (6.0,)] \
        and rows(dev, "SELECT sum(n) FROM sales.totals") == rows(dev, "SELECT count(*) FROM sales.orders") and rows(prod, every) == now_rows
    after_kv = rows(dev, kv)
    q("ALTER DATABASE dev REFRESH sales.totals")  # (a view: the tables it reads)
    checks["…naming a view brings the tables it reads, and only those"] = \
        rows(dev, every) == now_rows and rows(dev, totals_sql) == now_totals and rows(dev, kv) == after_kv
    dev.q("ALTER DATABASE dev REFRESH")  # (none named: every table dev took from prod that prod still has)
    checks["…none named, every table dev took from prod that prod still has (prod dropped k: dev keeps its own)"] = \
        rows(dev, kv) == now_kv and rows(dev, every) == now_rows and rows(dev, keyed) == own_k
    checks["…and no REFRESH brings prod's shares or recipients, though prod shares the table it brought"] = \
        rows(dev, shared) == [(0, 0)] and rows(prod, shared) == [(1, 1)]
    checks["REFRESH refused by name: a database that isn't a branch, a table its base doesn't have"] = \
        "isn't a branch" in refused(prod, "ALTER DATABASE prod REFRESH sales.orders") and "isn't a table" in refused(prod, "ALTER DATABASE dev REFRESH k")
    dev_rows = rows(dev, every)

    # A branch of a branch reads both; its base can't go first; WITH (schemas = …) and WITH NO DATA.
    dev.stop()
    q("CREATE DATABASE dev2 CLONE dev")
    checks["a branch of a branch answers as its base"] = until(lambda: rows(prod, every.replace("sales.orders", "dev2.sales.orders")) == dev_rows) is True
    checks["a database with branches can't be dropped first"] = "branches" in refused(prod, "DROP DATABASE dev")
    for s in ("CREATE INDEX kv_v ON kv (v)", "CREATE INDEX orders_amount ON sales.orders (amount)", "CREATE TYPE mood AS ENUM ('ok', 'not')", "CREATE TYPE sales.stage AS ENUM ('new', 'won')"):
        q(s)
    q("CREATE DATABASE sales_only CLONE prod WITH (schemas = (sales))")
    q("CREATE DATABASE fixtures CLONE prod WITH NO DATA")
    taken = sorted(rows(prod, "SELECT kind, coalesce(schema, 'public') AS s, name FROM pondra.objects WHERE lake = 'sales_only' AND kind IN ('index', 'type')"))
    print(f"  (sales_only's indexes and types: {taken})", flush=True)
    checks["WITH (schemas = (sales)) takes that schema alone, its indexes and enum types too"] = rows(prod, "SELECT count(*) FROM sales_only.sales.orders") == rows(prod, "SELECT count(*) FROM sales.orders") \
        and "not found" in refused(prod, "SELECT * FROM sales_only.k").lower() + refused(prod, "SELECT * FROM sales_only.public.k").lower() \
        and taken == [("index", "sales", "orders_amount"), ("type", "sales", "stage")]
    checks["WITH NO DATA: the tables, empty"] = rows(prod, "SELECT count(*) FROM fixtures.sales.orders") == [(0,)]
    elsewhere = os.path.join(work, "y") if root.startswith("s3://") else "s3://b/y"
    checks["refused by name: a clone of a database not here, a branch where its base isn't (a bucket, a disk)"] = \
        "no database" in refused(prod, "CREATE DATABASE x CLONE nowhere") and "lives where its base does" in refused(prod, f"CREATE DATABASE y LOCATION '{elsewhere}' CLONE prod")

    # A plain DROP DATABASE of a branch keeps its folder (marked dropped) and prod's pin for it, so the files it reads
    # stay; UNDROP DATABASE brings it back, readable. PURGE, below, is what lets it go at once.
    pins = lambda: rows(prod, "SELECT branches FROM pondra.databases WHERE name = 'prod'")
    pinned = pins()
    q("DROP DATABASE sales_only")
    kept = any(k.endswith("dropped.json") for k in keys(os.path.join(root, "sales_only")))
    kept_pins = pins() == pinned
    out_of_reach = refused(prod, "SELECT count(*) FROM sales_only.sales.orders") != ""
    q("UNDROP DATABASE sales_only")
    checks["DROP DATABASE of a branch keeps its folder (dropped.json) and prod's pin for it; out of reach until UNDROP DATABASE brings it back, readable"] = \
        kept and kept_pins and out_of_reach and rows(prod, "SELECT count(*) FROM sales_only.sales.orders") == rows(prod, "SELECT count(*) FROM sales.orders")

    # DROP DATABASE … PURGE lets go: prod's replaced files go once nothing pins them.
    q("DROP SHARE acme")  # (nor a share: a link given to its recipient reads a replaced file for its fifteen minutes)
    for name in ["dev2", "dev", "sales_only", "fixtures"]:
        q(f"DROP DATABASE {name} PURGE")
    held = set(parquet(prod_dir))

    def let_go():  # (files the branches held are gone: a count would take the new files tiering writes for them)
        return not keys(dev_dir) and rows(prod, "SELECT name, branches FROM pondra.databases") == [("prod", 0)] and not held <= set(parquet(prod_dir))
    # (a tiering round after each retention period, until they go: three were too few on a busy
    # runner now and then, PR #77's CI)
    for _ in range(8):
        time.sleep(11)
        prod.post("/tier")
        if let_go():
            break
    checks["DROP DATABASE … PURGE: the branches' folders go, prod's pins with them, and prod lets the files they held go"] = let_go()
    checks["prod answers as it should after it all"] = rows(prod, "SELECT count(*) FROM sales.orders") == [(len([r for r in before if r[2] <= 900]) + 1,)]
    checks["(cloned in {:.1f} s)".format(took)] = True
    return checks


def signed_in_check(bin, work, port, root):
    """A branch of a database that signs in on its own (a user, and no admin token shared with the
    branch): its REFRESH and unpin go by the branch's own key (`branch::keyed`), which opens nothing
    else; a clone's REFRESH stays within the schemas it took; a database next door that signs in on
    its own is cloned only by a caller who may read it (`branch::may`)."""
    prod_dir, dev_dir = root + "/sprod", root + "/sdev"  # (the folder names are the databases' names: prod is `sprod`)
    env = {"PONDRA_PURGE_ROWS": "1"}
    prod = Node(bin, prod_dir, port + 10, work, "--retain-secs", "1", env=env, token=False).start()

    def rows(n, sql):
        return [tuple(r.values()) for r in n.q(sql)]

    def refused(n, sql):
        try:
            n.q(sql)
            return ""
        except Failed as e:
            return str(e)

    basic = "Basic " + base64.b64encode(b"ann:ann-password-1").decode()

    def as_ann(sql):
        status, text = raw(port + 10, "POST", "/sql", sql, {"Authorization": basic})
        if status != 200:
            raise Failed(f"as ann, {sql}: {status} {text[:800]}")
        return [tuple(r.values()) for r in json.loads(text)]

    checks = {}
    prod.q("CREATE SCHEMA sales")
    prod.q("CREATE TABLE sales.orders (id BIGINT, amount DOUBLE)")
    prod.q("INSERT INTO sales.orders VALUES (1, 1.5), (2, 3.0), (3, 4.5)")
    prod.q("CREATE SCHEMA hr")
    prod.q("CREATE TABLE hr.pay (id BIGINT, amount DOUBLE)")
    prod.q("INSERT INTO hr.pay VALUES (1, 100.0)")
    # (made before prod has a user, so sdev has none and is open; prod signs in on its own after)
    prod.q("CREATE DATABASE sdev CLONE sprod WITH (schemas = (sales))")
    prod.q("CREATE USER ann PASSWORD 'ann-password-1' SUPERUSER")
    dev = Node(bin, dev_dir, port + 11, work, "--retain-secs", "1", env=env, token=False).start()
    prod.q("INSERT INTO sales.orders VALUES (4, 6.0), (5, 7.5)")

    dev.q("ALTER DATABASE sdev REFRESH sales.orders")  # (sdev's own node asks prod with its key)
    checks["REFRESH of a base that signs in on its own, with no token shared: by the branch's key"] = rows(dev, "SELECT count(*) FROM sales.orders") == [(5,)]

    took_hr = refused(dev, "ALTER DATABASE sdev REFRESH hr.pay")
    dev.q("CREATE SCHEMA hr")
    dev.q("CREATE TABLE hr.pay (id BIGINT, amount DOUBLE)")
    dev.q("INSERT INTO hr.pay VALUES (7, 7.0)")
    dev.q("ALTER DATABASE sdev REFRESH")
    checks["…only the schemas the clone took: one named outside them refused; none named, the branch's own table of another schema stays its own"] = \
        "took only" in took_hr and rows(dev, "SELECT id FROM hr.pay") == [(7,)]

    loc = prod.q("SELECT location FROM pondra.databases WHERE name = 'sdev'")[0]["location"]
    status, text = raw(port + 10, "POST", "/cluster/ddl", json.dumps({"op": "pin", "lake": loc, "ms": None}), {"Authorization": basic, "Content-Type": "application/json"})
    if status != 200:
        raise Failed(f"prod's pin of sdev, as ann: {status} {text[:800]}")
    key = json.loads(text)["key"]
    checks["prod's pin of sdev gives it a key of its own (pb_…)"] = key.startswith("pb_")
    bearer = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}

    def ddl(body, headers=bearer):
        return raw(port + 10, "POST", "/cluster/ddl", json.dumps(body), headers)[0]

    checks["a branch's key renews and lets go of its own pin, and opens nothing else"] = \
        ddl({"op": "pin", "lake": loc, "ms": None}) == 200 \
        and ddl({"op": "pin", "lake": loc, "ms": 0}) != 200 \
        and ddl({"op": "pin", "lake": "/elsewhere", "ms": None}) != 200 \
        and ddl({"op": "drop_table", "name": "sales.orders", "if_exists": True}) != 200 \
        and as_ann("SELECT count(*) AS n FROM sales.orders") == [(5,)] \
        and raw(port + 10, "POST", "/sql", "SELECT 1", {"Authorization": f"Bearer {key}"})[0] == 401 \
        and ddl({"op": "pin", "lake": loc, "ms": None}, {"Authorization": "Bearer pb_nope", "Content-Type": "application/json"}) != 200

    dev.q(f"ATTACH '{prod_dir}' AS prod2")  # (a database next door that signs in on its own)
    # (a superuser of dev's, signed in, is not whoever runs the nodes: dev answers only its program unsigned)
    dev.q("CREATE USER dan PASSWORD 'dan-password-1' SUPERUSER")
    status, text = raw(port + 11, "POST", "/sql", "CREATE DATABASE x CLONE prod2", {"Authorization": "Basic " + base64.b64encode(b"dan:dan-password-1").decode()})
    cloning = refused(dev, "CREATE DATABASE x2 CLONE prod2")  # (the owner passes; prod refuses dev's own key)
    checks["CLONE of a database next door that signs in on its own: refused without its own rights, and saying where it is cloned"] = \
        status != 200 and "read and written through it" in text and "cloned on its own node" in cloning and "read and written through it" not in cloning and not keys(root + "/x") and not keys(root + "/x2")

    checks["…its unpin lets go, and then the key makes no new pin"] = ddl({"op": "unpin", "lake": loc}) == 200 \
        and as_ann("SELECT branches FROM pondra.databases WHERE name = 'sprod'") == [(0,)] \
        and "never makes one" in refused(dev, "ALTER DATABASE sdev REFRESH sales.orders")
    dev.stop()
    prod.stop()
    return checks


def across_check(bin, work, port):
    """Branches across servers (ADR-058): prod is a server of its own (its bucket, users and master key),
    dev another that writes only its own bucket. dev attaches prod READ_ONLY with a read-only key of prod's
    bucket and prod's URL, clones a schema of it (the branch in dev's bucket, no file copied) and writes that
    branch alone. Proves: nothing dev does writes prod's bucket, and prod's bucket is reached only with that
    key; a pin asked with a token holding CLONE takes the schemas granted and nothing more; a branch on a
    node that never saw the attachment reads prod with the key it kept, and keeps what prod pinned while
    prod merges, purges and lets its past go; REFRESH brings prod's rows; DROP lets go."""
    prod_url, env_url, ro_url, moto_url = f"http://127.0.0.1:{port}", f"http://127.0.0.1:{port + 3}", f"http://127.0.0.1:{port + 4}", f"http://127.0.0.1:{port + 5}"
    key_prod, key_dev = "across-check-prod-master-key-0123456789abcdef", "across-check-dev-master-key-0123456789abcdef"
    prod_lake, dev_lake, ali_lake = "s3://acme-prod/prod", "s3://acme-dev/dev", "s3://acme-dev/ali"
    counts = {"prod_by_env": 0, "prod_writes": 0, "prod_reads": 0}  # (what the gates refused or read of prod's bucket)
    os.environ.update(AWS_ENDPOINT=moto_url, AWS_ENDPOINT_URL=moto_url, AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test", AWS_REGION="us-east-1")  # (this process lists buckets itself)
    checks, gates, moto_proc = {}, [], None

    def rows(n, sql):
        return [tuple(r.values()) for r in n.q(sql)]

    def refused(n, sql):
        try:
            n.q(sql)
            return ""
        except Failed as e:
            return str(e)

    def until(f, secs=30):
        deadline = time.time() + secs
        while True:
            v = f()
            if v or time.time() > deadline:
                return v
            time.sleep(0.5)

    def objects(lake):
        """Every object of a lake's bucket, read as it is stored."""
        import boto3
        s3 = boto3.client("s3", endpoint_url=moto_url, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
        return [s3.get_object(Bucket=lake[len("s3://"):].split("/", 1)[0], Key=k)["Body"].read() for k in keys(lake)]

    def bases(lake):
        """A lake's bases (`bs`) as `pondra catalog` prints them, read with dev's master key."""
        return subprocess.run([bin, "catalog", "--dir", lake, "bs"], capture_output=True, text=True, env={**os.environ, **s3_env(moto_url, key_dev)}).stdout

    try:
        moto_proc = moto(port + 5, work)
        gates.append(Gate(moto_url, port + 3, counts, env=True))  # (dev's environment's endpoint)
        gates.append(Gate(moto_url, port + 4, counts, env=False))  # (prod_ro's endpoint)
        prod = Node(bin, prod_lake, port, work, "--retain-secs", "1", env={**s3_env(moto_url, key_prod), "PONDRA_PIN_LEASE_SECS": "20"}).start()  # (a branch's pin not renewed for 20 s goes)
        prod.q("CREATE SCHEMA sales")
        prod.q("CREATE SCHEMA hr")
        prod.q("CREATE TABLE sales.orders (id BIGINT, amount DOUBLE)")
        prod.q("INSERT INTO sales.orders VALUES (1, 1.5), (2, 3.0), (3, 4.5)")
        prod.post("/tier")
        prod.q("INSERT INTO sales.orders VALUES (4, 6.0), (5, 7.5)")  # (in the log: a branch reads it too)
        prod.q("CREATE TABLE sales.k (id BIGINT PRIMARY KEY, v VARCHAR)")
        prod.q("INSERT INTO sales.k VALUES (1, 'one'), (2, 'two')")
        prod.q("CREATE MATERIALIZED VIEW sales.totals AS SELECT id % 2 AS odd, count(*) AS n FROM sales.orders GROUP BY id % 2")
        prod.q("CREATE TABLE hr.pay (id BIGINT, amount DOUBLE)")
        prod.q("INSERT INTO hr.pay VALUES (1, 100.0)")
        prod.q("CREATE USER dev_server LOGIN")
        prod.q("CREATE USER nobody LOGIN")
        prod.q("GRANT CLONE ON SCHEMA sales TO dev_server")
        dev_token = prod.q("CREATE TOKEN clone FOR USER dev_server")["token"]
        nobody_token = prod.q("CREATE TOKEN plain FOR USER nobody")["token"]
        elsewhere = refused(prod, "GRANT CLONE ON DATABASE elsewhere TO nobody")
        prod.q("GRANT CLONE ON DATABASE prod TO nobody")
        shown = rows(prod, "SELECT on_kind, on_name FROM pondra.grants WHERE grantee = 'nobody'")
        prod.q("REVOKE CLONE ON DATABASE prod FROM nobody")
        checks["GRANT CLONE ON DATABASE names the database it runs on (another's refused), and pondra.grants shows it so"] = \
            "elsewhere" in elsewhere and shown == [("database", "prod")] and rows(prod, "SELECT count(*) FROM pondra.grants WHERE grantee = 'nobody'") == [(0,)]
        before = rows(prod, "SELECT id, amount FROM sales.orders ORDER BY id")
        files_before = parquet(prod_lake)

        # dev has no token of its own (Anon): nothing of the test's admin token can reach prod through it.
        dev = Anon(bin, dev_lake, port + 1, work, env={**s3_env(env_url, key_dev), "PONDRA_PIN_RENEW_SECS": "3"}, token=False).start()  # (renews its pins in prod every 3 s)
        dev.q(f"CREATE SECRET prod_ro (TYPE s3, KEY_ID 'test', SECRET 'test', REGION 'us-east-1', ENDPOINT '{ro_url}', URL_STYLE 'path', SCOPE 's3://acme-prod/prod')")
        dev.q(f"CREATE SECRET prod_clone (TYPE pondra, TOKEN '{dev_token}', SCOPE '{prod_url}')")
        dev.q(f"ATTACH 's3://acme-prod/prod' AS prod (READ_ONLY, ENDPOINT '{prod_url}')")
        checks["dev reads prod's tables through the attachment: prod's rows, as prod has them"] = rows(dev, "SELECT id, amount FROM prod.sales.orders ORDER BY id") == before
        writes = [refused(dev, "INSERT INTO prod.sales.orders VALUES (9, 9.0)"), refused(dev, "DELETE FROM prod.sales.orders WHERE id = 1")]
        checks["a write to the attachment is refused by name: attached here read-only"] = all("attached here read-only" in w for w in writes)

        # A user of dev granted CLONE on prod (attached here) branches it on dev and owns it. dev has no
        # token, but a user who signs in is limited by its own grants all the same: the grant alone lets dana.
        dev.q("CREATE USER dana PASSWORD 'dana-password-1'")
        dev.q("GRANT CLONE ON DATABASE prod TO dana")
        dana = {"Authorization": "Basic " + base64.b64encode(b"dana:dana-password-1").decode()}
        made_dana, told = raw(port + 1, "POST", "/sql", "CREATE DATABASE dana CLONE prod", dana)
        owner_dana = rows(dev, "SELECT owner FROM pondra.databases WHERE name = 'dana'")
        # (prod decides: dev_server, whose token pins it there, holds CLONE and no SELECT yet)
        bare = rows(dev, "SELECT count(*) FROM dana.sales.orders") + rows(dev, "SELECT count(*) FROM dana.sales.k") + rows(dev, "SELECT count(*) FROM dana.sales.totals")
        kept_back = refused(dev, "ALTER DATABASE dana REFRESH sales.orders")
        checks["a base on another server goes by the rights of the user its pin is asked with: with CLONE and no SELECT the tables come without rows, the notice and REFRESH naming dev_server"] = \
            bare == [(0,), (0,), (0,)] and "dev_server may not read" in told and "sales.orders" in told and "dev_server may not read sales.orders whole" in kept_back or [bare, told[:500], kept_back[:300]]
        prod.q("GRANT SELECT ON SCHEMA sales TO dev_server")
        dev.q("ALTER DATABASE dana REFRESH")
        checks["…granted SELECT since, a REFRESH brings them whole"] = rows(dev, "SELECT id, amount FROM dana.sales.orders ORDER BY id") == before
        dropped_dana = raw(port + 1, "POST", "/sql", "DROP DATABASE dana PURGE", dana)[0]  # (PURGE: its pin on prod goes too, as the counts below expect)
        checks["a user of dev granted CLONE ON DATABASE prod (attached) branches it on dev, and owns it"] = \
            made_dana == 200 and owner_dana == [("dana",)] and dropped_dana == 200
        dev.q("CREATE DATABASE ali CLONE prod")
        cloned_at = time.time()
        # (dev_server may clone one schema, so ali takes no log of prod's, which has every schema's rows: the rows not yet in files, if prod's
        # node hasn't folded them by now, come as one file of ali's own for each table)
        of_prod, own = ({k.split("/data/")[1] for k in parquet(l)} for l in (prod_lake, ali_lake))
        checks["CREATE DATABASE ali CLONE prod on dev keeps its folder in acme-dev and copies no file of prod's"] = \
            len(keys(ali_lake)) > 0 and not keys("s3://acme-prod/ali") and not own & of_prod \
            and sorted(k.split("/")[0] for k in own) in ([], ["sales.k"], ["sales.orders"], ["sales.k", "sales.orders"])
        ali_bases = bases(ali_lake)
        checks["ali's key to its pin in prod is kept sealed by dev's master key: no pb_ in its objects, and its catalog shows it sealed"] = \
            not any(re.search(rb"pb_[\w-]{43}", o) for o in objects(ali_lake)) and '"sealed"' in ali_bases and "pb_" not in ali_bases  # (a key, not three bytes a packed object has by chance)
        checks["ali reads sales as prod has it (tables, keyed table and view), and has no hr schema (CLONE ON SCHEMA sales only)"] = \
            rows(dev, "SELECT id, amount FROM ali.sales.orders ORDER BY id") == before \
            and rows(dev, "SELECT id, v FROM ali.sales.k ORDER BY id") == rows(prod, "SELECT id, v FROM sales.k ORDER BY id") \
            and rows(dev, "SELECT odd, n FROM ali.sales.totals ORDER BY odd") == rows(prod, "SELECT odd, n FROM sales.totals ORDER BY odd") \
            and "not found" in refused(dev, "SELECT * FROM ali.hr.pay").lower()
        taken = refused(dev, "CREATE DATABASE ali2 CLONE prod WITH (schemas = (hr))")
        checks["a clone of a schema dev_server has no CLONE on is refused, naming the one it may clone"] = "sales" in taken

        dev.q("INSERT INTO ali.sales.orders VALUES (9, 9.0)")
        dev.q("UPDATE ali.sales.orders SET amount = 0 WHERE id = 1")
        ali_before = rows(dev, "SELECT id, amount FROM ali.sales.orders ORDER BY id")
        checks["ali's writes are its own: dev has them, prod's rows and files don't change"] = \
            (9, 9.0) in ali_before and (1, 0.0) in ali_before and rows(prod, "SELECT id, amount FROM sales.orders ORDER BY id") == before and parquet(prod_lake) == files_before

        # (its own SSD tier folder, as another machine's: this machine's tier of prod's files, which dev and prod read
        # through, would answer every read of them, and ali would use none of its turns at prod's bucket)
        ali_env = {**s3_env(env_url, key_dev), "PONDRA_PIN_RENEW_SECS": "3", "PONDRA_CACHE_DIR": os.path.join(work, "ali-cache")}
        ali = Anon(bin, ali_lake, port + 2, work, env=ali_env, token=False).start()
        checks["a node on ali's folder that never saw the attachment answers as dev did: it reads prod with the key it kept"] = \
            rows(ali, "SELECT id, amount FROM sales.orders ORDER BY id") == ali_before
        metrics = ali.get("/metrics").decode()
        turns = {l.split(" ")[0]: float(l.split(" ")[1]) for l in metrics.splitlines() if l.startswith("pondra_bucket_turns") and 'lake="prod"' in l}
        quarter = max(1, int(os.environ.get("PONDRA_BUCKET_REQUESTS", "256")) // 4)
        checks["ali reads prod's files with a quarter of a node's turns at prod's bucket, and used them (/metrics)"] = \
            turns.get('pondra_bucket_turns{bucket="s3://acme-prod",lake="prod"}') == quarter \
            and 1 <= turns.get('pondra_bucket_turns_most{bucket="s3://acme-prod",lake="prod"}', 0) <= quarter

        prod.q("UPDATE sales.orders SET amount = amount + 100")  # (prod moves on: every row changed, one deleted)
        prod.q("DELETE FROM sales.orders WHERE id = 2")
        for _ in range(3):
            prod.post("/tier")
            time.sleep(3)
        time.sleep(12)  # (retention runs every 10 s at most)
        prod.post("/tier")
        checks["prod moves on (rows changed, merged, purged, its past let go): ali still answers as before, from what prod pinned"] = \
            rows(ali, "SELECT id, amount FROM sales.orders ORDER BY id") == ali_before and rows(prod, "SELECT count(*) FROM sales.orders WHERE amount > 100") == [(4,)]
        # The key ali keeps reads its base and nothing else: a statement on ali's own node, by a superuser
        # there who is not the program that started it, naming one of prod's files by URL, hr's, which ali
        # never took, finds no secret to read it with.
        hr = next((k for k in parquet(prod_lake) if "hr.pay" in k), "")
        ali.q("CREATE USER al PASSWORD 'al-password-1' SUPERUSER")
        status, text = raw(port + 2, "POST", "/sql", f"SELECT count(*) AS n FROM 's3://acme-prod/{hr}'", {"Authorization": "Basic " + base64.b64encode(b"al:al-password-1").decode()})
        checks["the key ali was lent reads its base for ali's tables alone: a statement on ali's node naming prod's hr file by URL is refused"] = \
            hr != "" and status != 200 and "secret" in text.lower()
        if not checks["the key ali was lent reads its base for ali's tables alone: a statement on ali's node naming prod's hr file by URL is refused"]:
            checks["(lent key)"] = [hr, status, text[:300]]
        time.sleep(max(0.0, 25 - (time.time() - cloned_at)))  # (past prod's 20 s lease since the clone)
        prod.post("/tier")  # (a retention round: where a lease not renewed goes)
        checks["…and ali's pin is a lease that dev renews: prod still holds it after more than its lease"] = \
            rows(prod, "SELECT branches FROM pondra.databases WHERE name = 'prod'") == [(1,)]

        ali.q("ALTER DATABASE ali REFRESH sales.orders")  # (from ali's own node)
        checks["ALTER DATABASE ali REFRESH sales.orders, from ali's own node, brings prod's rows now"] = \
            rows(ali, "SELECT id, amount FROM sales.orders ORDER BY id") == rows(prod, "SELECT id, amount FROM sales.orders ORDER BY id")

        pin = json.dumps({"op": "pin", "lake": "s3://acme-dev/zzz", "ms": None})
        status, text = raw(port, "POST", "/cluster/ddl", pin, {"Authorization": f"Bearer {nobody_token}", "Content-Type": "application/json"})
        checks["a pin asked with the token of a user without CLONE is refused, naming CLONE"] = status == 403 and "CLONE" in text
        drop = json.dumps({"op": "drop_table", "name": "sales.orders", "if_exists": True})
        status, _ = raw(port, "POST", "/cluster/ddl", drop, {"Authorization": f"Bearer {dev_token}", "Content-Type": "application/json"})
        checks["dev_server's token, which made ali's pin, can't drop prod's table over /cluster/ddl"] = status != 200 and refused(prod, "SELECT count(*) FROM sales.orders") == ""
        # A second user granted CLONE takes ali's pin, which dev_server made: refused, with no key of ali's given (a CLONE
        # grant renews only the pins its own user made: `branch::pin`).
        prod.q("CREATE USER eve LOGIN")
        prod.q("GRANT CLONE ON DATABASE prod TO eve")
        eve_token = prod.q("CREATE TOKEN second FOR USER eve")["token"]
        status, text = raw(port, "POST", "/cluster/ddl", json.dumps({"op": "pin", "lake": ali_lake, "ms": None}), {"Authorization": f"Bearer {eve_token}", "Content-Type": "application/json"})
        checks["a CLONE user can't take another's pin: its key isn't given and the pin isn't made a lease"] = status != 200 and "pb_" not in text
        # A branch of a CLONE user takes no LOCATION: dana names a folder on dev's disk, refused before anything is made there.
        outside = f"{work}/outside"
        status, text = raw(port + 1, "POST", "/sql", f"CREATE DATABASE beside LOCATION '{outside}' CLONE prod", dana)
        checks["a CLONE user's branch takes no LOCATION: it lives beside its base"] = status != 200 and "LOCATION" in text and not keys(outside)

        ali.stop()
        dev.q("DROP DATABASE ali PURGE")
        checks["DROP DATABASE ali PURGE on dev: its folder goes from acme-dev, and prod shows no branch left"] = \
            not keys(ali_lake) and until(lambda: rows(prod, "SELECT branches FROM pondra.databases WHERE name = 'prod'") == [(0,)]) is True
        dev.q("CREATE DATABASE bob CLONE prod")
        held = rows(prod, "SELECT branches FROM pondra.databases WHERE name = 'prod'") == [(1,)]
        dev.stop()  # (nothing renews bob's pin now)
        released = until(lambda: (prod.post("/tier"), rows(prod, "SELECT branches FROM pondra.databases WHERE name = 'prod'"))[1] == [(0,)], 90)
        checks["a branch on another server nobody renews (dev stopped) has its pin let go after its lease, its folder still in acme-dev"] = \
            held and released is True and len(keys("s3://acme-dev/bob")) > 0
        checks["the gates: nothing reached prod's bucket with a write, nothing through dev's own key, and prod_ro read it"] = \
            counts["prod_writes"] == 0 and counts["prod_by_env"] == 0 and counts["prod_reads"] > 0
        return checks
    finally:
        for n in NODES:
            n.stop()
        for g in gates:
            g.close()
        if moto_proc:
            moto_proc.terminate()
            moto_proc.wait()


def protect_check(bin, work, port, root):
    """Protected databases (ADR-058 step 3): a project's apply protects `pprod` ([env.prod] protected = true),
    after which its objects change only by an apply (an APPLY holder's, or an admin's); rows and a person's
    own objects stay free; lifting is an admin's and audited; a branch isn't protected; APPLY is a database's."""
    prod = Node(bin, root + "/pprod", port + 20, work, token=False).start()  # (the database is named by its folder)
    basic = {u: "Basic " + base64.b64encode(f"{u}:{u}-password-1".encode()).decode() for u in ["root", "ci"]}

    def rows(n, sql):
        return [tuple(r.values()) for r in n.q(sql)]

    def refused(n, sql):
        try:
            n.q(sql)
            return ""
        except Failed as e:
            return str(e)

    def until(f, secs=30):
        deadline = time.time() + secs
        while True:
            v = f()
            if v or time.time() > deadline:
                return v
            time.sleep(0.5)

    def as_(user, sql):
        """A statement as a user signs in (Basic): (status, text)."""
        return raw(port + 20, "POST", "/sql", sql, {"Authorization": basic[user]})

    def denied(user, sql):
        """What a user's statement is refused with ('' when it runs)."""
        status, text = as_(user, sql)
        return "" if status == 200 else text

    def rows_as(user, sql):
        status, text = as_(user, sql)
        if status != 200:
            raise Failed(f"as {user}, {sql}: {status} {text[:800]}")
        return [tuple(r.values()) for r in json.loads(text)]

    def post(user, path, body):
        """A JSON request (an apply, the cluster's own door) as a user signs in: (status, text)."""
        return raw(port + 20, "POST", path, json.dumps(body), {"Authorization": basic[user], "Content-Type": "application/json"})

    def state():
        """pprod's protection as pondra.databases shows it: (protected, lifted?, lifted_by)."""
        return [(r.get("protected"), r.get("lifted_at") is not None, r.get("lifted_by")) for r in prod.q("SELECT protected, lifted_at, lifted_by FROM pondra.databases WHERE name = 'pprod'")]  # (a row's JSON leaves NULLs out)

    project = {"pondra.toml": '[project]\nname = "sales"\n\n[env.prod]\nprotected = true\n',
               "objects/schemas.sql": "CREATE SCHEMA sales;\n",
               "objects/sales/orders.sql": "CREATE TABLE sales.orders (id BIGINT, amount DOUBLE);\n",
               "objects/sales/big.sql": "CREATE VIEW sales.big AS SELECT id, amount FROM sales.orders WHERE amount >= 0;\n",
               "objects/access.sql": "CREATE ROLE analyst;\nGRANT SELECT ON TABLE sales.orders TO analyst;\n"}
    with_note = {**project, "objects/sales/orders.sql": "CREATE TABLE sales.orders (id BIGINT, amount DOUBLE, note VARCHAR);\n"}
    checks = {}
    try:
        prod.q("CREATE USER root PASSWORD 'root-password-1' SUPERUSER")
        prod.q("CREATE USER ci PASSWORD 'ci-password-1'")
        prod.q("GRANT APPLY ON DATABASE pprod TO ci")
        status, text = post("ci", "/apply", {"files": project, "env": "prod"})
        if status != 200:
            raise Failed(f"ci's apply of the project: {status} {text[:800]}")
        checks["an APPLY holder who isn't an admin applies, and `[env.prod] protected = true` protects the database"] = state() == [(True, False, None)]

        frozen = ["DROP TABLE sales.orders", "CREATE OR REPLACE VIEW sales.big AS SELECT 1 AS x", "ALTER TABLE sales.orders ADD COLUMN x INT",
                  "ALTER TABLE sales.orders RENAME COLUMN amount TO a", "DROP ROLE analyst", "REVOKE SELECT ON sales.orders FROM analyst"]
        checks["an admin's DROP, CREATE OR REPLACE and ALTER of a project's table or view, and of its role's grants, are refused by name"] = \
            all("protected" in t and "project sales" in t for t in (denied("root", s) for s in frozen))

        writes = [as_("root", s)[0] for s in ["INSERT INTO sales.orders VALUES (1, 10.0), (2, 20.0)", "UPDATE sales.orders SET amount = 11.0 WHERE id = 1", "DELETE FROM sales.orders WHERE id = 2"]]
        own = ["CREATE TABLE sales.scratch (a INT)", "DROP TABLE sales.scratch", "CREATE USER ann PASSWORD 'ann-password-2'", "GRANT analyst TO ann", "GRANT SELECT ON sales.orders TO ann"]
        checks["rows still change, and a person's own objects are theirs, in the project's schema too"] = \
            writes == [200, 200, 200] and rows(prod, "SELECT id, amount FROM sales.orders ORDER BY id") == [(1, 11.0)] and all(as_("root", s)[0] == 200 for s in own)

        drop = {"op": "drop_table", "name": "sales.orders", "if_exists": False}  # (Ddl::DropTable's JSON: `op` names the variant)
        checks["the cluster's own door refuses it too: an admin's drop over /cluster/ddl is refused, and the table stays"] = \
            post("root", "/cluster/ddl", drop)[0] != 200 and refused(prod, "SELECT count(*) FROM sales.orders") == ""

        root_apply = post("root", "/apply", {"files": with_note, "env": "prod"})
        ci_apply = post("ci", "/apply", {"files": with_note, "env": "prod"})
        checks["a superuser without APPLY can't apply a protected database; ci's apply changes it"] = \
            root_apply[0] != 200 and "APPLY" in root_apply[1] and ci_apply[0] == 200 and refused(prod, "SELECT note FROM sales.orders") == ""

        ci_lift = denied("ci", "ALTER DATABASE pprod SET (protected = false)")
        root_lift = as_("root", "ALTER DATABASE pprod SET (protected = false)")[0] == 200
        lifted = state()
        audit_sql = 'SELECT "user", class FROM pondra.audit WHERE statement LIKE \'%protected = false%\''  # (audit.rs writes it a moment later)
        logged = until(lambda: ("root", "role") in rows_as("root", audit_sql))
        view = as_("root", "CREATE OR REPLACE VIEW sales.big AS SELECT * FROM sales.orders")[0] == 200
        again = as_("root", "ALTER DATABASE pprod SET (protected = true)")[0] == 200
        checks["lifting is an admin's, written in pondra.audit, and shown in pondra.databases until protected again"] = \
            ci_lift != "" and root_lift and lifted == [(False, True, "root")] and logged and view and again and state() == [(True, False, None)]

        prod.q("CREATE DATABASE pdev CLONE pprod")
        branched = rows(prod, "SELECT protected FROM pondra.databases WHERE name = 'pdev'")
        pdev = Node(bin, root + "/pdev", port + 21, work, token=False).start()  # (the branch's own node: a view's DROP is its own lake's)
        try:
            dropped = refused(pdev, "DROP VIEW sales.big")
        finally:
            pdev.stop()
        checks["a branch of a protected database isn't protected"] = branched == [(False,)] and dropped == "" and "project sales" in denied("root", "DROP VIEW sales.big")

        grants = [refused(prod, s) for s in ["GRANT APPLY ON SCHEMA sales TO ci", "GRANT APPLY ON TABLE sales.orders TO ci", "GRANT APPLY ON DATABASE other TO ci"]]
        checks["APPLY is a database's, and names the one it runs on"] = "APPLY is a database's" in grants[0] and "APPLY is a database's" in grants[1] and "pprod" in grants[2]
        return checks
    finally:
        prod.stop()


def refresh_check(bin, work, port, root):
    """A REFRESH of a protected database (E5): whoever may apply to it may refresh it, and a REFRESH brings rows and no definition.
    `rbase` (a keyed table, a plain table with an enum, a ledger, a materialized view) and `rtest`, a CLONE of it made before the
    project: one project applied to both (each side's apply makes the view; `sales.keyed` is published as delta), `rtest` protected."""
    base = Node(bin, root + "/rbase", port + 30, work, token=False).start()
    basic = {u: "Basic " + base64.b64encode(f"{u}:{u}-password-1".encode()).decode() for u in ["root", "ci", "viewer", "ro"]}

    def as_(node_port, user, sql):
        return raw(node_port, "POST", "/sql", sql, {"Authorization": basic[user]})

    def denied(node_port, user, sql):
        """What a statement is refused with, as `user` ('' when it runs)."""
        status, text = as_(node_port, user, sql)
        return "" if status == 200 else text

    def rows_as(node_port, user, sql):
        status, text = as_(node_port, user, sql)
        if status != 200:
            raise Failed(f"as {user}, {sql}: {status} {text[:800]}")
        return [tuple(r.values()) for r in json.loads(text)]

    def post(node_port, user, path, body):
        return raw(node_port, "POST", path, json.dumps(body), {"Authorization": basic[user], "Content-Type": "application/json"})

    project = {"pondra.toml": '[project]\nname = "refresh"\n\n[env.base]\n\n[env.test]\nprotected = true\n',
               "objects/schemas.sql": "CREATE SCHEMA sales;\n",
               "objects/sales/keyed.sql": "CREATE TABLE sales.keyed (id BIGINT PRIMARY KEY, amount DOUBLE) WITH (publish = 'delta');\n",
               "objects/sales/ledger.sql": "CREATE TABLE sales.ledger (id BIGINT, amount DOUBLE);\n",
               "objects/sales/mood.sql": "CREATE TYPE sales.mood AS ENUM ('sad', 'ok');\n",
               "objects/sales/plain.sql": "CREATE TABLE sales.plain (id BIGINT, note VARCHAR, mood sales.mood);\n",
               "objects/sales/big.sql": "CREATE MATERIALIZED VIEW sales.big AS SELECT id, amount FROM sales.keyed WHERE amount >= 0;\n",
               "objects/access.sql": "CREATE ROLE analyst;\nGRANT SELECT ON TABLE sales.keyed TO analyst;\n"}
    checks = {}
    test = None
    try:
        base.q("CREATE USER root PASSWORD 'root-password-1' SUPERUSER")
        base.q("CREATE USER ci PASSWORD 'ci-password-1'")
        base.q("CREATE USER viewer PASSWORD 'viewer-password-1'")
        base.q("CREATE USER ro PASSWORD 'ro-password-1'")
        base.q("GRANT APPLY ON DATABASE rbase TO ci")
        base.q("CREATE DATABASE rtest CLONE rbase")  # (made before the project: each side's apply makes the view)
        test = Node(bin, root + "/rtest", port + 31, work, token=False).start()
        test_port = port + 31
        status, text = post(port + 30, "ci", "/apply", {"files": project, "env": "base"})
        if status != 200:
            raise Failed(f"ci's apply of the project to rbase: {status} {text[:800]}")
        status, text = post(test_port, "ci", "/apply", {"files": project, "env": "test"})
        if status != 200:
            raise Failed(f"ci's apply of the project to rtest: {status} {text[:800]}")
        test.q("GRANT analyst TO viewer")
        test.q("GRANT APPLY ON DATABASE rtest TO ro")
        test.q("ALTER ROLE ro READ ONLY")
        base.q("INSERT INTO sales.keyed VALUES (1, 10.0), (2, 20.0), (3, 30.0)")
        base.q("INSERT INTO sales.plain VALUES (1, 'a', 'ok')")
        base.q("INSERT INTO sales.ledger VALUES (1, 5.0)")
        protected = lambda: rows_as(test_port, "root", "SELECT protected FROM pondra.databases WHERE name = 'rtest'")
        checks["the project's apply protects rtest, as its env says, and rbase stays unprotected"] = protected() == [(True,)] and rows_as(port + 30, "root", "SELECT protected FROM pondra.databases WHERE name = 'rbase'") == [(False,)]

        refused = {u: denied(test_port, u, "ALTER DATABASE rtest REFRESH") for u in ["root", "viewer", "ro"]}
        worded = "APPLY" in refused["root"] and "APPLY" in refused["viewer"] and "READ ONLY" in refused["ro"]
        checks["a REFRESH of a protected database is refused to a superuser, a SELECT-only user and a READ ONLY user with APPLY, by words that name what they lack"] = \
            True if worded else f"refused: {refused}"

        shown = lambda node_port: [as_(node_port, "root", s)[1] for s in ["SHOW CREATE TABLE sales.keyed", "SHOW CREATE TABLE sales.plain", "SHOW CREATE TABLE sales.ledger", "SHOW CREATE MATERIALIZED VIEW sales.big"]]
        grants = lambda: sorted(rows_as(test_port, "root", "SELECT * FROM pondra.grants"), key=str)
        before_shown, before_grants = shown(test_port), grants()

        status, text = as_(test_port, "ci", "ALTER DATABASE rtest REFRESH")
        if status != 200:
            raise Failed(f"ci's REFRESH of rtest: {status} {text[:800]}")
        base_rows = rows_as(port + 30, "root", "SELECT id, amount FROM sales.keyed ORDER BY id")
        numbered = "SELECT id, _row_id, _version FROM sales.plain ORDER BY id"
        checks["…each row with the id and the version it has in the base"] = rows_as(test_port, "root", numbered) == rows_as(port + 30, "root", numbered) != []
        checks["ci's REFRESH brings the base's rows, some still in its log, and ci still can't read them"] = \
            rows_as(test_port, "root", "SELECT id, amount FROM sales.keyed ORDER BY id") == base_rows == [(1, 10.0), (2, 20.0), (3, 30.0)] and \
            denied(test_port, "ci", "SELECT count(*) FROM sales.keyed") != ""
        checks["a REFRESH changes no definition: SHOW CREATE of every table and view, the grants and the protection are as they were"] = \
            shown(test_port) == before_shown and grants() == before_grants and protected() == [(True,)]
        checks["a branch keeps its own publishing: sales.keyed is still published as delta after the REFRESH"] = "delta" in shown(test_port)[0]
        plan = post(test_port, "ci", "/plan", {"files": project, "env": "test"})
        steps = json.loads(plan[1]).get("steps", []) if plan[0] == 200 else None
        checks["a plan of the project then shows nothing to change"] = steps is not None and all(st.get("change") == "keep" for st in steps)

        # The base takes a column and an enum label: a REFRESH of all names those tables alone, and brings no row; another table comes.
        base.q("ALTER TABLE sales.keyed ADD COLUMN extra INT")
        base.q("ALTER TYPE sales.mood ADD VALUE 'glad'")
        status, text = as_(test_port, "ci", "ALTER DATABASE rtest REFRESH")
        counted = rows_as(test_port, "root", "SELECT count(*) AS n FROM sales.keyed")
        checks["a REFRESH of all that differs in a definition is refused by name, and no row moves"] = \
            status != 200 and "sales.keyed, sales.plain are defined here otherwise than in rbase" in text and counted == [(3,)]
        checks["a REFRESH of another table works while those differ"] = as_(test_port, "ci", "ALTER DATABASE rtest REFRESH sales.ledger")[0] == 200

        checks["DROP DATABASE and SET LOCATION of rtest are refused to ci, and a REFRESH asked from the base's node is refused"] = \
            denied(test_port, "ci", "DROP DATABASE rtest") != "" and denied(test_port, "ci", "ALTER DATABASE rtest SET LOCATION '" + root + "/elsewhere'") != "" and \
            denied(port + 30, "ci", "ALTER DATABASE rtest REFRESH") != ""

        base.q("CREATE DATABASE rdev CLONE rbase")  # (not protected: its owner or an admin refreshes it, whoever has APPLY)
        dev = Node(bin, root + "/rdev", port + 32, work, token=False).start()
        try:
            checks["ci on a branch that isn't protected is refused a REFRESH: its owner or an admin refreshes it"] = "isn't protected" in denied(port + 32, "ci", "ALTER DATABASE rdev REFRESH")
        finally:
            dev.stop()
        return checks
    finally:
        base.stop()
        if test:
            test.stop()


class Folder:
    """A `pondra serve --lakes` server on `port`: a folder of lakes, each a database, answering to its own admin
    token and reaching its bucket with its own settings (`env`). Stopped with the other nodes when the check ends."""

    def __init__(self, bin, folder, port, work, token, env):
        self.bin, self.folder, self.port, self.token, self.env = bin, folder, port, token, env
        self.log = os.path.join(work, f"folder-{port}.log")
        self.p = None

    def start(self):
        inherited = {k: v for k, v in os.environ.items() if k not in ("PONDRA_ADMIN_TOKEN", "PONDRA_TOKEN", "PONDRA_NODE_KEY")}
        with open(self.log, "a") as err:
            self.p = subprocess.Popen([self.bin, "serve", "--lakes", self.folder, "--addr", f"127.0.0.1:{self.port}", "--admin-token", self.token],
                                      env={**inherited, **self.env}, stdout=subprocess.DEVNULL, stderr=err, stdin=subprocess.DEVNULL)
        NODES.append(self)
        deadline = time.time() + 120
        while True:
            try:
                self.call("GET", "/databases", timeout=2)
                return self
            except Exception:  # (not up yet)
                if self.p.poll() is not None or time.time() > deadline:
                    raise Failed(f"serve --lakes {self.folder} didn't answer on {self.port}: {open(self.log).read()[-1500:]}")
                time.sleep(0.2)

    def call(self, method, path, body=None, timeout=120):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", data=data, method=method,
                                     headers={"Authorization": f"Bearer {self.token}", "content-type": "application/json"})
        try:
            out = urllib.request.urlopen(req, timeout=timeout).read()
        except urllib.error.HTTPError as e:
            raise Failed(f"{method} {path}: {e.code} {e.read().decode(errors='replace')[:800]}") from None
        return json.loads(out) if out[:1] in (b"{", b"[") else out

    def q(self, sql, db=None):
        """A statement at the server's root (its default database) or at database `db`."""
        return self.call("POST", f"/db/{db}/sql" if db else "/sql", {"sql": sql})

    def stop(self, how="term"):
        if self.p and self.p.poll() is None:
            self.p.send_signal(signal.SIGKILL if how == "kill" else signal.SIGTERM)
            try:
                self.p.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()


def gh_calls(log):
    """Every call the fake gh logged (`project_check.FAKE_GH`): its arguments and its standard input."""
    return [json.loads(line) for line in open(log)] if os.path.exists(log) else []


def gh_given(log, *args):
    """What gh was given on standard input for the last call with these arguments (None: no such call)."""
    got = [c["stdin"] for c in gh_calls(log) if c["args"] == list(args)]
    return got[-1] if got else None


def layout_b_check(bin, work, port):
    """Branches on another server (Layout B, ADR-058, what `pondra ci init` sets up): prod and dev are two servers,
    folders of lakes with their own admin tokens and buckets. `pondra ci init` finds prod not attached on dev's
    server and prints what to run there; run as printed (with a read-only key of prod's bucket), dev attaches prod
    READ_ONLY, and the next `pondra ci init` makes dev's CI user. Then the branches are made on dev from prod with
    that user's token. Proves: dev reads prod's bucket through the read-only key only (the gates count what reached
    them); a branch made on dev is prod's rows and no file of prod's; ci_prod_sales applies to prod; the dev token is
    refused on prod."""
    from project_check import FAKE_GH, put  # (the stand-in for gh that project_check uses, and its file writer)
    prod_url, dev_url = f"http://127.0.0.1:{port + 40}", f"http://127.0.0.1:{port + 41}"
    env_url, ro_url, moto_url = f"http://127.0.0.1:{port + 43}", f"http://127.0.0.1:{port + 44}", f"http://127.0.0.1:{port + 45}"
    key_prod, key_dev = "layout-b-prod-master-key-0123456789abcdef", "layout-b-dev-master-key-0123456789abcdef"
    counts = {"prod_by_env": 0, "prod_writes": 0, "prod_reads": 0}  # (what the gates refused or read of prod's bucket)
    os.environ.update(AWS_ENDPOINT=moto_url, AWS_ENDPOINT_URL=moto_url, AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test", AWS_REGION="us-east-1")
    proj, gh_log = os.path.join(work, "sales-b"), os.path.join(work, "gh-b.jsonl")
    fake = os.path.join(work, "fake-gh-b")
    put(fake, "gh", FAKE_GH.replace("@PYTHON@", sys.executable))
    os.chmod(os.path.join(fake, "gh"), 0o755)
    env = {**os.environ, "PONDRA_HOME": os.path.join(work, "home-b"), "GIT_CONFIG_GLOBAL": os.devnull,
           "PATH": fake + os.pathsep + os.environ["PATH"], "FAKE_GH_LOG": gh_log}
    for k in ("PONDRA_TOKEN", "PONDRA_ENV", "PONDRA_ADMIN_TOKEN"):
        env.pop(k, None)
    checks, gates, moto_proc, prod, dev = {}, [], None, None, None

    def cli(*args, token=None, ok=True):
        """`pondra` in the project folder, as a developer runs it: (exit code, what it printed). `ok` None: either."""
        e = {**env, "PONDRA_TOKEN": token} if token else env
        r = subprocess.run([bin, *args], cwd=proj, env=e, capture_output=True, text=True, timeout=900)
        if ok is not None and (r.returncode == 0) != ok:
            raise Failed(f"pondra {' '.join(args)}: exit {r.returncode}\n{r.stdout}{r.stderr}")
        return r.returncode, r.stdout + r.stderr

    def rows(n, sql, db=None):
        """The rows, or what refused them: a check reads False then, and the next ones still run."""
        try:
            return [tuple(r.values()) for r in n.q(sql, db)]
        except Failed as e:
            return str(e)[:400]

    try:
        moto_proc = moto(port + 45, work)
        gates.append(Gate(moto_url, port + 43, counts, env=True))  # (dev's own endpoint: its key reaches acme-dev only)
        gates.append(Gate(moto_url, port + 44, counts, env=False))  # (prod's read-only key: reads acme-prod, writes nothing)
        prod = Folder(bin, "s3://acme-prod", port + 40, work, "prod-admin", s3_env(moto_url, key_prod)).start()
        dev = Folder(bin, "s3://acme-dev", port + 41, work, "dev-admin", s3_env(env_url, key_dev)).start()
        put(proj, "pondra.toml", f'[project]\nname = "sales"\n\n[env.prod]\nserver = "{prod_url}"\nbackup = "s3://acme-backups/prod"\n\n[branch]\nserver = "{dev_url}"\n')
        put(proj, "objects/schemas.sql", "CREATE SCHEMA sales;\n")
        put(proj, "objects/sales/orders.sql", "CREATE TABLE sales.orders (id BIGINT, amount DOUBLE);\n")
        put(proj, "seeds/001-first-orders.sql", "INSERT INTO sales.orders VALUES (1, 10.0), (2, 20.0);\n")
        cli("login", prod_url, "--token", "prod-admin")
        cli("login", dev_url, "--token", "dev-admin")

        _, planned = cli("plan", "prod")
        checks["pondra plan prod shows the backup task pondra.toml's [env.prod] backup declares"] = bool(re.search(r"\+\s+task\s+backup\b", planned))
        _, out = cli("apply", "prod")
        # (the plan above makes a database that isn't there, as an apply does, so the line that says it was new is in the plan's output)
        checks["pondra apply prod: a new database on prod's server, applied, two rows"] = \
            "a new database" in planned + out and rows(prod, "SELECT id, amount FROM sales.orders ORDER BY id", "prod") == [(1, 10.0), (2, 20.0)] or f"{out[-700:]}\n{rows(prod, 'SELECT id, amount FROM sales.orders ORDER BY id', 'prod')}"

        # The first ci init: dev's server doesn't attach prod, so ci init says what to run there and makes no ci user on it.
        _, first = cli("ci", "init")
        printed = [s.strip().rstrip(";") for s in first.splitlines() if s.strip().startswith(("CREATE SECRET prod_", "ATTACH "))]
        attach = next((s for s in printed if s.startswith("ATTACH ")), "")
        link = next((s for s in printed if s.startswith("CREATE SECRET prod_link")), "")
        location = re.search(r"ATTACH '([^']+)'", attach)
        checks["pondra ci init on a dev server that doesn't attach prod: the statements to run there are printed, and no ci user is made there"] = \
            len(printed) == 3 and f"• {dev_url} doesn't attach prod yet" in first and "ci_pr_sales on " not in first

        # Run as printed, with prod's read-only key and the read-only gate's endpoint in prod_read (across_check's prod_ro).
        read = f"CREATE SECRET prod_read (TYPE s3, KEY_ID 'test', SECRET 'test', REGION 'us-east-1', ENDPOINT '{ro_url}', URL_STYLE 'path', SCOPE '{location.group(1)}')" if location else ""
        ran = True
        for stmt in [read, link, attach]:
            try:
                dev.q(stmt)
            except Failed as e:
                ran = False
                checks[f"(the notice's statement) {stmt[:40]}"] = str(e)[:400]
        checks["the statements printed for dev's server run there as printed (prod_read with the read-only key and endpoint filled in)"] = ran and bool(location)

        _, again = cli("ci", "init")
        dev_tok = gh_given(gh_log, "secret", "set", "PONDRA_DEV_TOKEN_SALES")
        checks["pondra ci init again: dev's server attaches prod, so ci_pr_sales is made there, and its token is PONDRA_DEV_TOKEN_SALES in gh"] = \
            f"ci_pr_sales on {dev_url}" in again and bool(dev_tok) and dev_tok.startswith("pt_")
        granted = [(g, p.upper(), k, n) for g, p, k, n in rows(dev, "SELECT grantee, privilege, on_kind, coalesce(on_name, '') AS on_name FROM pondra.grants")]
        checks["ci_pr_sales holds CLONE on prod on dev's server, where prod is attached (pondra.grants)"] = ("ci_pr_sales", "CLONE", "database", "prod") in granted

        # The backup (ADR-220): the apply made prod's task, its runs are in pondra.runs, status names them, and a task left
        # suspended, or a run that fails, is named there with its remedy. A failed run is made by pointing the task at a bucket
        # that isn't there; the apply after it puts the declared statement back.
        def by_hand(stmt):
            """A task's statement that a protected prod refuses (its objects change by an apply only): the admin lifts the
            protection, the statement runs, and the protection goes back on, as protect_check does."""
            prod.q("ALTER DATABASE prod SET (protected = false)", "prod")
            try:
                prod.q(stmt, "prod")
            finally:
                prod.q("ALTER DATABASE prod SET (protected = true)", "prod")

        def finished_backups():
            got = rows(prod, "SELECT count(*) FROM pondra.runs WHERE kind = 'task' AND routine = 'backup' AND status <> 'running'", "prod")
            return got[0][0] if isinstance(got, list) and got else 0

        def run_backup():
            """EXECUTE TASK backup, and the status of the run it makes, once it has finished (up to two minutes)."""
            before = finished_backups()
            prod.q("EXECUTE TASK backup", "prod")
            for _ in range(240):
                if finished_backups() > before:
                    got = rows(prod, "SELECT status FROM pondra.runs WHERE kind = 'task' AND routine = 'backup' AND status <> 'running' ORDER BY started DESC LIMIT 1", "prod")
                    return got[0][0] if isinstance(got, list) and got else None
                time.sleep(0.5)
            return "timed out"

        _, again = cli("apply", "prod")
        checks["a second pondra apply prod changes no backup task"] = not re.search(r"^\s*[+~!?-]\s+task\s+backup\b", again, re.M)
        ran = run_backup()
        checks["EXECUTE TASK backup: its run is ok, and its objects are in acme-backups/prod"] = ran == "ok" and len(keys("s3://acme-backups/prod")) > 0 or f"run: {ran}"
        _, st = cli("status", "--all", ok=None)
        checks["pondra status --all says prod was backed up"] = "backed up" in st or st[-600:]
        by_hand("ALTER TASK backup SUSPEND")
        _, st = cli("status", "--all", ok=None)
        checks["a suspended backup task is named in status, with its RESUME"] = "prod's backups are suspended: ALTER TASK backup RESUME" in st or st[-600:]
        by_hand("ALTER TASK backup RESUME")
        by_hand("CREATE OR REPLACE TASK backup SCHEDULE 'cron 0 3 * * * UTC' AS BACKUP DATABASE TO 's3://acme-nowhere/prod'")
        failed = run_backup()
        _, st = cli("status", "--all", ok=None)
        checks["a backup to a bucket that isn't there fails, and status names it with the error's first line"] = failed == "failed" and "prod's last backup failed" in st or f"run: {failed}\n{st[-600:]}"
        cli("apply", "prod")
        back = rows(prod, "SELECT statement, state FROM pondra.tasks WHERE name = 'backup'", "prod")
        checks["the apply after a failed backup puts the declared statement back: its bucket is acme-backups, and the task runs"] = \
            isinstance(back, list) and len(back) == 1 and "s3://acme-backups/prod" in str(back[0][0]) and back[0][1] == "started" or f"{back}"

        # A pull request adds a view. Its branch is made on dev from prod with ci's token: prod's rows, and no file of
        # prod's bucket copied. (prod's rows go into its files first: a branch takes the log rows not yet in a file
        # and tiers them into its own.)
        put(proj, "objects/sales/big.sql", "CREATE VIEW sales.big AS SELECT * FROM sales.orders WHERE amount >= 15;\n")
        prod.q("CHECKPOINT", "prod")
        made_code, made = cli("apply", "pr-1", "--fresh", token=dev_tok, ok=None)
        _, planned_pr = cli("plan", "pr-1", token=dev_tok, ok=None)
        _, status_pr = cli("status", "pr-1", token=dev_tok, ok=None)
        checks["pr-1, a copy of prod, names no backup task in its apply, its plan or its status: prod's backup is prod's"] = \
            "task backup" not in made and not re.search(r"task\s+backup\b", planned_pr) and "backup" not in status_pr
        branch = rows(dev, "SELECT id, amount FROM sales.orders ORDER BY id", "sales_pr_1")
        checks["pr-1 is made on dev's server from prod with ci's token: prod's rows, its folder in acme-dev with no data file, and nothing written to prod's bucket"] = \
            branch == [(1, 10.0), (2, 20.0)] and parquet("s3://acme-dev/sales_pr_1") == [] and counts["prod_writes"] == 0 \
            or f"{branch}, files {parquet('s3://acme-dev/sales_pr_1')}, writes {counts['prod_writes']}\n{made[-600:]}"
        checks["pondra apply pr-1 --fresh with ci's token on dev: the view added (exit 0)"] = \
            made_code == 0 and rows(dev, "SELECT id FROM sales.big ORDER BY id", "sales_pr_1") == [(2,)] or made[-600:]
        diff_code, diffed = cli("diff", "pr-1", token=dev_tok, ok=None)
        checks["…and it says nothing of prod's backup task, which the copy has as prod's own (ADR-220)"] = "backup" not in diffed or diffed[-800:]
        checks["pondra diff pr-1 with ci's token on dev: the new view, against prod's objects read through its attachment there (exit 0)"] = \
            diff_code == 0 and "- `+` `objects/sales/big.sql`" in diffed and "Objects: prod can't" not in diffed or diffed[-800:]
        checks["…and its rows compared, with those it was made with: dev's server holds no right on the copy's own"] = \
            "Rows: the same in every table both have." in diffed and "- Not compared: `sales.orders`" not in diffed or diffed[-800:]
        dev.q("INSERT INTO sales.orders VALUES (9, 90.0)", "sales_pr_1")
        _, diffed = cli("diff", "pr-1", token=dev_tok, ok=None)
        checks["…a row added in the copy is counted, against prod as it was then"] = \
            "| `sales.orders` | 1 | 0 | 0 |" in diffed and "as it was when the copy was made" in diffed or diffed[-800:]

        # prod: ci_prod applies the merged files; the dev token is refused there.
        prod_tok = gh_given(gh_log, "secret", "set", "PONDRA_PROD_TOKEN", "--env", "sales-prod")
        applied, _ = cli("apply", "prod", token=prod_tok, ok=None)
        big = rows(prod, "SELECT id FROM sales.big ORDER BY id", "prod")
        checks["with PONDRA_PROD_TOKEN (ci_prod_sales), pondra apply prod adds the view, which reads prod's rows"] = applied == 0 and big == [(2,)]
        refused, _ = cli("apply", "prod", token=dev_tok, ok=None)
        checks["with the dev token, pondra apply prod is refused"] = refused != 0

        checks["the gates: dev's own key never reached prod's bucket, nothing wrote it, and the read-only key read it"] = \
            counts["prod_by_env"] == 0 and counts["prod_writes"] == 0 and counts["prod_reads"] > 0
        return checks
    finally:
        for n in (dev, prod):
            if n:
                n.stop()
        for g in gates:
            g.close()
        if moto_proc:
            moto_proc.terminate()
            moto_proc.wait()


def owners_check(bin, work, port, root):
    """Who makes a branch and who may drop it (ADR-058): CLONE is enough for a user to branch a database,
    and the branch's owner is a superuser in it; CLONE ON SCHEMA takes those schemas only; a branch is
    dropped by its owner (or an admin), by nobody else; and on a server with another
    database attached, GRANT CLONE ON DATABASE names that one, and its grant lets a user branch it."""
    oprod = Node(bin, root + "/oprod", port + 30, work).start()  # (an admin token: a node of its own, as a server's)
    basic = {u: "Basic " + base64.b64encode(f"{u}:{u}-password-1".encode()).decode() for u in ["ali", "bob", "sam", "cleo"]}

    def rows(n, sql):
        return [tuple(r.values()) for r in n.q(sql)]

    def refused(n, sql):
        try:
            n.q(sql)
            return ""
        except Failed as e:
            return str(e)

    def as_(n, user, sql):
        """A statement as a user signs in to node `n` (Basic): (status, text)."""
        return raw(n.port, "POST", "/sql", sql, {"Authorization": basic[user]})

    def denied(n, user, sql):
        """What a user's statement is refused with on `n` ('' when it runs)."""
        status, text = as_(n, user, sql)
        return "" if status == 200 else text

    checks = {}
    try:
        oprod.q("CREATE SCHEMA sales")
        oprod.q("CREATE SCHEMA hr")
        oprod.q("CREATE TABLE sales.orders (id BIGINT, amount DOUBLE)")
        oprod.q("INSERT INTO sales.orders VALUES (1, 1.5)")
        oprod.q("CREATE TABLE hr.pay (id BIGINT, amount DOUBLE)")
        oprod.q("INSERT INTO hr.pay VALUES (1, 100.0)")
        for u in basic:
            oprod.q(f"CREATE USER {u} PASSWORD '{u}-password-1'")
        oprod.q("GRANT CLONE ON DATABASE oprod TO ali")
        oprod.q("GRANT CLONE ON DATABASE oprod TO bob")
        oprod.q("GRANT CLONE ON SCHEMA sales TO cleo")
        oprod.q("GRANT SELECT ON SCHEMA sales TO cleo")
        oprod.q("GRANT SELECT ON ALL TABLES TO sam")

        made = as_(oprod, "ali", "CREATE DATABASE ali_b CLONE oprod")[0]
        checks["a user with only CLONE makes a branch of prod, and pondra.databases names it its owner"] = \
            made == 200 and rows(oprod, "SELECT owner FROM pondra.databases WHERE name = 'ali_b'") == [("ali",)]

        loc = rows(oprod, "SELECT location FROM pondra.databases WHERE name = 'ali_b'")[0][0]
        branch = Node(bin, loc, port + 31, work).start()  # (the branch's own node, with the same admin token as oprod's)
        try:
            made_table = [as_(branch, "ali", s)[0] for s in ["CREATE TABLE mine (x INT)", "INSERT INTO mine VALUES (1)"]]
            superuser = rows(branch, "SELECT superuser FROM pondra.users WHERE name = 'ali'")
        finally:
            branch.stop()
        checks["the owner is a superuser in its branch: it makes a table there"] = made_table == [200, 200] and superuser == [(True,)]

        checks["a user without CLONE is refused, naming CLONE"] = "CLONE" in denied(oprod, "sam", "CREATE DATABASE sam_b CLONE oprod")

        cleo_b = as_(oprod, "cleo", "CREATE DATABASE cleo_b CLONE oprod")[0]
        took_sales = cleo_b == 200 and rows(oprod, "SELECT id FROM cleo_b.sales.orders") == [(1,)] and refused(oprod, "SELECT * FROM cleo_b.hr.pay") != ""
        checks["CLONE ON SCHEMA sales: the branch takes sales only, and naming hr is refused"] = \
            took_sales and "sales" in denied(oprod, "cleo", "CREATE DATABASE cleo_c CLONE oprod WITH (schemas = (hr))")

        by_sam, by_bob = denied(oprod, "sam", "DROP DATABASE ali_b"), denied(oprod, "bob", "DROP DATABASE ali_b")
        checks["another user can't drop a branch, even one who may clone its base (bob) and one who may not (sam), and the refusal names its owner"] = \
            "ali's branch" in by_sam and "ali's branch" in by_bob and "ali_b" in [r[0] for r in rows(oprod, "SELECT name FROM pondra.databases")]
        checks["the owner drops its own branch"] = as_(oprod, "cleo", "DROP DATABASE cleo_b")[0] == 200 and as_(oprod, "ali", "DROP DATABASE ali_b")[0] == 200
        checks["DROP DATABASE IF EXISTS of one that isn't there: nothing, for a user too; without IF EXISTS, refused"] = \
            as_(oprod, "bob", "DROP DATABASE IF EXISTS never_made")[0] == 200 and "no database" in denied(oprod, "bob", "DROP DATABASE never_made")

        other = Node(bin, root + "/other", port + 32, work).start()  # (another lake, made by a node, then attached here)
        other.stop()
        oprod.q(f"ATTACH '{root}/other' AS other")
        granted = refused(oprod, "GRANT CLONE ON DATABASE other TO sam") == ""
        shown = rows(oprod, "SELECT on_kind, on_name FROM pondra.grants WHERE grantee = 'sam' AND privilege = 'CLONE'")
        checks["GRANT CLONE ON DATABASE names this database or one attached here, and pondra.grants shows it"] = \
            granted and shown == [("database", "other")] and refused(oprod, "GRANT APPLY ON DATABASE other TO sam") != "" \
            and refused(oprod, "GRANT CLONE ON DATABASE nowhere TO sam") != ""
        return checks
    finally:
        oprod.stop()


def sealed_later_check(bin, work, port, root):
    """A branch made where no master key is shared keeps its key in the clear; when its own leader starts
    with one, the key is sealed (`branch::seal_keys`), and REFRESH and DROP still go by it (ADR-058)."""
    prod = Node(bin, root + "/kprod", port + 33, work, env={"PONDRA_SECRET_KEY": ""}, token=False)  # (no master key every node shares)
    dev = Node(bin, root + "/kdev", port + 34, work, token=False)  # (the default env: a master key every node shares)

    def rows(n, sql):
        return [tuple(r.values()) for r in n.q(sql)]

    def until(f, secs=30):
        deadline = time.time() + secs
        while True:
            v = f()
            if v or time.time() > deadline:
                return v
            time.sleep(0.5)

    checks = {}
    try:
        prod.start()
        prod.q("CREATE TABLE t (x BIGINT)")
        prod.q("INSERT INTO t VALUES (1)")
        prod.q("CREATE DATABASE kdev CLONE kprod")
        cat = lambda: subprocess.run([bin, "catalog", "--dir", root + "/kdev", "bs"], capture_output=True, text=True).stdout
        clear = '"pb_' in cat()
        prod.q("INSERT INTO t VALUES (2)")
        dev.start()
        sealed = until(lambda: '"sealed"' in cat() and "pb_" not in cat(), 30)
        dev.q("ALTER DATABASE kdev REFRESH t")
        refreshed = rows(dev, "SELECT x FROM t ORDER BY x") == [(1,), (2,)]
        dev.stop()
        prod.q("DROP DATABASE kdev PURGE")
        released = until(lambda: rows(prod, "SELECT branches FROM pondra.databases WHERE name = 'kprod'") == [(0,)], 30)
        checks["a branch whose key was kept in the clear (no shared master key) has it sealed when its own leader starts with one, and REFRESH and DROP still go by it"] = \
            clear and sealed is True and refreshed and released is True
        return checks
    finally:
        dev.stop()
        prod.stop()


def limited_clone_check(bin, work, port, root):
    """A clone limited to the schemas its maker may clone (`branch::limited`, `Share`): a user granted CLONE on one schema makes a
    database that takes that schema and public, and none of another's: no row, file or code of hr is in the branch's folder or
    readable there. Its untiered rows of the taken table come along (`fold_into`); the rows of the other schema not yet in files
    (a small one and a big one, in the log) don't. Roles come with their grants on what came; a user who signs in doesn't."""
    prod_dir, dev_dir = root + "/lprod", root + "/ldev"  # (the folder names are the databases' names)
    env = {"PONDRA_PURGE_ROWS": "1"}
    prod = Node(bin, prod_dir, port + 20, work, "--retain-secs", "1", env=env, token=False).start()

    def rows(n, sql):
        return [tuple(r.values()) for r in n.q(sql)]

    def refused(n, sql):
        try:
            n.q(sql)
            return ""
        except Failed as e:
            return str(e)

    basic = "Basic " + base64.b64encode(b"ann:ann-password-1").decode()
    checks = {}
    prod.q("CREATE SCHEMA sales")
    prod.q("CREATE TABLE sales.orders (id BIGINT, amount DOUBLE, note VARCHAR)")
    prod.q("INSERT INTO sales.orders VALUES (1, 1.5, 'SALESMARK-1')")
    prod.q("CREATE MATERIALIZED VIEW sales.by_note AS SELECT note, count(*) AS n FROM sales.orders GROUP BY note")
    prod.q("CREATE SCHEMA hr")
    prod.q("CREATE TABLE hr.pay (id BIGINT, note VARCHAR)")
    prod.q("INSERT INTO hr.pay VALUES (1, 'HRMARK-small')")
    prod.q("CREATE TABLE hr.big (id BIGINT, note VARCHAR)")
    prod.q("INSERT INTO hr.big SELECT x, 'HRMARK-big-' || CAST(x AS VARCHAR) FROM generate_series(1, 200000) AS s(x)")
    prod.q("CREATE USER ann PASSWORD 'ann-password-1'")
    prod.q("GRANT CLONE ON SCHEMA sales TO ann")
    prod.q("GRANT SELECT ON SCHEMA sales TO ann")
    prod.q("CREATE USER bob PASSWORD 'bob-password-1'")
    prod.q("GRANT SELECT ON hr.pay TO bob")
    prod.q("CREATE ROLE analyst")
    prod.q("GRANT SELECT ON sales.orders TO analyst")
    prod.q("GRANT SELECT ON hr.pay TO analyst")
    prod.q("INSERT INTO sales.orders VALUES (2, 3.0, 'SALESMARK-2')")  # (untiered: in the log, not in files)

    checks["control: prod's folder holds the small and the big hr markers (the search reads through the compression)"] = \
        bool(marked(prod_dir, "HRMARK-big-777")) and bool(marked(prod_dir, "HRMARK-small"))
    status, text = raw(port + 20, "POST", "/sql", "CREATE DATABASE ldev CLONE lprod", {"Authorization": basic})
    checks["a user granted CLONE on one schema makes a branch of it (status %s)" % status] = status == 200
    dev = Node(bin, dev_dir, port + 21, work, "--retain-secs", "1", env=env, token=False).start()
    schemas = [r["name"] for r in dev.q("SHOW SCHEMAS")]
    checks["…which takes that schema and public, and not hr: %s" % schemas] = "sales" in schemas and "hr" not in schemas
    checks["control: the branch's folder holds sales' marker (the same search finds what is there)"] = bool(marked(dev_dir, "SALESMARK-1"))
    checks["…its untiered rows of the taken table come along: %s" % rows(dev, "SELECT id, note FROM sales.orders ORDER BY id")] = \
        rows(dev, "SELECT id FROM sales.orders ORDER BY id") == [(1,), (2,)]
    dropped = refused(dev, "DROP TABLE sales.orders")
    dev.q("INSERT INTO sales.orders VALUES (3, 1.0, 'SALESMARK-3')")
    end = time.time() + 30
    while (seen := rows(dev, "SELECT count(*) FROM sales.by_note") == [(3,)]) is False and time.time() < end:
        time.sleep(0.3)
    checks["…a materialized view of it goes on in the branch, and the table it reads can't be dropped from under it: %s" % dropped[:120]] = seen and "by_note" in dropped
    refusal = refused(dev, "SELECT * FROM hr.pay")
    checks["…and a read of a schema it didn't take fails"] = bool(refusal) and "hr" in refusal
    leaked = marked(dev_dir, "HRMARK")
    checks["no row of hr is in the branch's folder, in its log or its files, read as bytes: %s" % leaked] = leaked == []
    checks["…and the taken table's rows are, as bytes too"] = bool(marked(dev_dir, "SALESMARK-2"))
    roles = rows(dev, "SELECT on_name FROM pondra.grants WHERE grantee = 'analyst'")
    checks["a role comes with its grants on what came only: %s" % roles] = roles == [("sales.orders",)]
    users = [r[0] for r in rows(dev, "SELECT name FROM pondra.users")]
    checks["a user who signs in isn't in the branch (bob), the maker is: %s" % users] = "bob" not in users and "ann" in users
    dev.stop()
    prod.stop()
    return checks


def accept_counter(port):
    """A stand-in server: it counts the connections it takes and closes each at once. A call a branch makes to it shows here."""
    count, srv = [0], socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", port))
    srv.listen(16)

    def run():
        while True:
            try:
                c, _ = srv.accept()
            except OSError:
                return
            count[0] += 1
            c.close()

    threading.Thread(target=run, daemon=True).start()
    return count, srv


def waiting_check(bin, work, port, root):
    """What a branch copies from its base and waits for (ADR-162, `branch::copied`): a connection, an attached lake and a
    function's address are refused in the branch with the words that name the fix (55000), the base still works, and nothing
    reaches the outside from the branch until it is bound there (the stand-in counts the connections it takes). Bound here,
    each works: CREATE OR REPLACE CONNECTION, a plain ATTACH, POST /functions/{name}. An apply's `[branch] attach` binds one
    too, and a clone limited to a schema, which leaves its base's attachments out, attaches them again on its apply."""
    drop, env = root + "/wdrop", {"PONDRA_PURGE_ROWS": "1"}
    if drop.startswith("s3://"):  # (a lake in a bucket takes no folder: its nodes may run on other machines)
        s3, bucket, prefix = bucket_of(drop)
        s3.put_object(Bucket=bucket, Key=prefix + "/data.csv", Body=b"id\n1\n2\n")
    else:
        os.makedirs(drop, exist_ok=True)
        open(os.path.join(drop, "data.csv"), "w").write("id\n1\n2\n")
    crm = f"CONNECTION crm TYPE s3 WITH (url = '{drop}', secret = 'crm_keys')" if drop.startswith("s3://") else f"CONNECTION crm TYPE folder WITH (url = '{drop}')"

    def crm_keys(n):
        """The connection's own keys, which a bucket takes: a lake lends it none of its node's address."""
        if drop.startswith("s3://"):
            e = os.environ
            n.q(f"CREATE OR REPLACE SECRET crm_keys (TYPE s3, KEY_ID '{e['AWS_ACCESS_KEY_ID']}', SECRET '{e['AWS_SECRET_ACCESS_KEY']}', "
                f"REGION '{e.get('AWS_REGION', 'us-east-1')}', ENDPOINT '{e.get('AWS_ENDPOINT_URL') or e['AWS_ENDPOINT']}', URL_STYLE 'path', SCOPE '{drop}')")
    ext, ext2 = root + "/wext", root + "/wext2"  # (lakes attached by name)
    for d in (ext, ext2):
        n = Node(bin, d, port + 60, work, "--retain-secs", "1", env=env, token=False).start()
        n.q("CREATE TABLE t (id BIGINT)")
        n.q("INSERT INTO t VALUES (7)")
        n.stop()
    count, srv = accept_counter(port + 66)
    stand = f"http://127.0.0.1:{port + 66}"
    checks, fn = {}, {"flight": stand, "args": ["Int64"], "returns": "Int64"}

    def rows(n, sql):
        return [tuple(r.values()) for r in n.q(sql)]

    def refused(n, sql):
        try:
            n.q(sql)
            return ""
        except Failed as e:
            return str(e)

    prod = Node(bin, root + "/bprod", port + 61, work, "--retain-secs", "1", env=env).start()
    try:
        prod.q("CREATE SCHEMA sales")
        prod.q("CREATE TABLE sales.orders (id BIGINT)")
        crm_keys(prod)
        prod.q(f"CREATE {crm}")
        prod.q(f"ATTACH '{ext}' AS ext")
        prod.q(f"ATTACH '{ext2}' AS ext2")
        prod.call("POST", "/functions/fx", fn)
        checks["control: the base reads its connection's file, its attached lake, and calls its function (the stand-in counts the call)"] = \
            rows(prod, "SELECT count(*) AS n FROM '@crm/data.csv'") == [(2,)] and rows(prod, "SELECT id FROM ext.t") == [(7,)] \
            and bool(refused(prod, "SELECT fx(1)")) and count[0] > 0
        prod.q("CREATE DATABASE bdev CLONE bprod")
        dev = Node(bin, root + "/bdev", port + 62, work, "--retain-secs", "1", env=env, token=False).start()
        seen = count[0]
        m_conn = refused(dev, "SELECT count(*) FROM '@crm/data.csv'")
        m_att = refused(dev, "SELECT id FROM ext.t")
        m_fn = refused(dev, "SELECT fx(1)")
        checks["a branch refuses a connection and a function with the words that name the fix: %s" % " | ".join(m[-120:] for m in (m_conn, m_fn))] = \
            "crm waits in this branch" in m_conn and ": 409 " in m_conn and "fx waits in this branch" in m_fn  # (a function's refusal comes as the query's own error, not as a status)
        checks["…and a read of an attached lake, with the words that name its own: %s" % m_att[-120:]] = "ext waits in this branch" in m_att and "ATTACH … AS ext" in m_att
        checks["…and none of them reaches the stand-in before it is bound"] = count[0] == seen
        checks["…while the base still reads them"] = rows(prod, "SELECT count(*) AS n FROM '@crm/data.csv'") == [(2,)] and rows(prod, "SELECT id FROM ext.t") == [(7,)]
        crm_keys(dev)
        dev.q(f"CREATE OR REPLACE {crm}")
        checks["…a connection works once the branch binds it (CREATE OR REPLACE CONNECTION)"] = rows(dev, "SELECT count(*) AS n FROM '@crm/data.csv'") == [(2,)]
        dev.q(f"ATTACH '{ext}' AS ext")
        checks["…an attached lake works once it is attached again (a plain ATTACH)"] = rows(dev, "SELECT id FROM ext.t") == [(7,)]
        seen = count[0]
        dev.call("POST", "/functions/fx", fn)
        refused(dev, "SELECT fx(1)")
        checks["…and a function works once defined here, reaching its server (the stand-in counts the call)"] = count[0] > seen
        wproj = '[project]\nname = "wproj"\n\n[env.prod]\n\n[branch]\nattach.ext2 = { url = "%s" }\n\n[env.test]\n' % ext2
        dev.call("PUT", "/files/wproj/pondra.toml", wproj)
        dev.q("CALL apply('wproj', env => 'branch')")
        checks["an apply with [branch] attach binds the attachment it names: it is waiting before, read after"] = \
            rows(dev, "SELECT id FROM ext2.t") == [(7,)]
        prod.q("CREATE DATABASE blim CLONE bprod WITH (schemas = (sales))")
        lim = Node(bin, root + "/blim", port + 63, work, "--retain-secs", "1", env=env, token=False).start()
        checks["a clone limited to a schema leaves its base's attachments out: %s" % [r["name"] for r in lim.q("SELECT name FROM pondra.databases")]] = \
            "ext2" not in [r["name"] for r in lim.q("SELECT name FROM pondra.databases")]
        lim.call("PUT", "/files/wproj/pondra.toml", wproj)
        lim.q("CALL apply('wproj', env => 'branch')")
        checks["…and its apply attaches the one the project names again"] = rows(lim, "SELECT id FROM ext2.t") == [(7,)]
        lim.stop()
        dev.stop()
    finally:
        prod.stop()
        srv.close()
    return checks


def withheld_check(bin, work, port, root):
    """A clone keeps its base's protections (ADR-162, invariant 640): whoever holds CLONE owns the branch, and a table they may
    not read whole in the base (a column grant, a filter on rows, no grant) is there with no rows, nor are its rows in the
    branch's folder: not those in files, those still in the log, the old versions of a changed one, a view's worked out from
    them, nor a dropped table's. REFRESH goes by the maker's rights as they are then."""
    prod_dir = root + "/wprod"
    prod = Node(bin, prod_dir, port + 50, work, env={"PONDRA_PURGE_ROWS": "100000"}).start()
    users = ["ann", "bob", "cat", "dan", "eve"]
    basic = {u: {"Authorization": "Basic " + base64.b64encode(f"{u}:{u}-password-1".encode()).decode()} for u in users}
    checks = {}

    def rows(n, sql):
        return [tuple(r.values()) for r in n.q(sql)]

    def as_(n, user, sql):
        """What a user's statement answers: (status, text)."""
        return raw(n.port, "POST", "/sql", sql, basic[user])

    def counts(db):
        """How many rows each table and view of a branch has."""
        return {t: rows(prod, f"SELECT count(*) FROM {db}.{t}")[0][0] for t in ["sales.orders", "sales.lines", "hr.pay", "hr.people", "hr.by_note", "hr.totals"]}

    try:
        for sql in ["CREATE SCHEMA sales", "CREATE SCHEMA hr",
                    "CREATE TABLE sales.orders (id BIGINT, note VARCHAR)", "INSERT INTO sales.orders VALUES (1, 'SALESMARK-1'), (2, 'SALESMARK-2')",
                    "CREATE TABLE hr.people (id BIGINT PRIMARY KEY, note VARCHAR)", "INSERT INTO hr.people VALUES (1, 'PAYMARK-person')",
                    "CREATE TABLE sales.lines (id BIGINT, who BIGINT CONSTRAINT by_whom REFERENCES hr.people)", "INSERT INTO sales.lines VALUES (1, 1)",
                    "CREATE TABLE hr.pay (id BIGINT, dept VARCHAR, note VARCHAR)", "INSERT INTO hr.pay VALUES (1, 'eng', 'PAYMARK-filed'), (2, 'ops', 'PAYMARK-old')",
                    "CREATE MATERIALIZED VIEW hr.by_note AS SELECT note, count(*) AS n FROM hr.pay GROUP BY note",
                    "CREATE MATERIALIZED VIEW hr.totals AS SELECT dept, count(*) AS n FROM hr.pay GROUP BY dept",
                    "CREATE TABLE hr.gone (id BIGINT, note VARCHAR)"]:
            prod.q(sql)
        prod.post("/tier")
        for sql in ["UPDATE hr.pay SET note = 'PAYMARK-new' WHERE id = 2", "INSERT INTO hr.pay VALUES (3, 'eng', 'PAYMARK-logged')",
                    "INSERT INTO hr.pay SELECT x, 'ops', 'PAYMARK-big-' || CAST(x AS VARCHAR) FROM generate_series(4, 20000) AS s(x)",
                    "INSERT INTO hr.gone VALUES (1, 'PAYMARK-dropped')", "DROP TABLE hr.gone", "INSERT INTO sales.orders VALUES (3, 'SALESMARK-logged')", "CREATE ROLE analyst"]:
            prod.q(sql)
        for u in users:
            prod.q(f"CREATE USER {u} PASSWORD '{u}-password-1'")
            prod.q(f"GRANT CLONE ON DATABASE wprod TO {u}")
        for sql in ["GRANT SELECT ON sales.orders TO ann", "GRANT SELECT ON sales.lines TO ann", "GRANT SELECT (id) ON hr.pay TO ann", "GRANT SELECT ON hr.totals TO ann",
                    "GRANT SELECT ON sales.orders TO bob", "GRANT SELECT ON hr.pay TO bob WHERE dept = 'eng'", "GRANT SELECT ON ALL TABLES TO cat",
                    "GRANT SELECT ON SCHEMA sales TO analyst", "GRANT analyst TO eve"]:
            prod.q(sql)
        end = time.time() + 60  # (the views have taken in every row)
        while rows(prod, "SELECT sum(n) FROM hr.by_note") != [(20000,)] or rows(prod, "SELECT sum(n) FROM hr.totals") != [(20000,)]:
            if time.time() > end:
                raise Failed("hr's views didn't take in every row")
            time.sleep(0.3)
        all_of = counts("wprod")
        checks["control: prod's folder holds every kind of hidden row (in files, in the log, an old version, a view's, a dropped table's)"] = \
            all(marked(prod_dir, "PAYMARK-" + m) for m in ["person", "filed", "old", "new", "logged", "big-777", "dropped"])

        made = {u: as_(prod, u, f"CREATE DATABASE {u}_b CLONE wprod") for u in users}
        checks["each user with CLONE makes a branch: %s" % {u: m[0] for u, m in made.items()}] = all(m[0] == 200 for m in made.values())
        none = {t: 0 for t in all_of}
        want = {"ann": {**none, "sales.orders": 3, "sales.lines": 1, "hr.totals": 2},  # (a column grant is not whole; a view by its own grant)
                "bob": {**none, "sales.orders": 3},  # (nor is one with a filter on its rows)
                "cat": all_of, "dan": none,
                "eve": {**none, "sales.orders": 3, "sales.lines": 1}}  # (through a role)
        for u in users:
            got = counts(u + "_b")
            checks[f"{u}'s branch has the rows of what {u} reads whole in prod, and no other: {got}"] = got == want[u]
        named = {r["name"]: r.get("without_rows") for r in prod.q("SELECT name, without_rows FROM pondra.databases")}  # (a null is left out of its row)
        checks["pondra.databases names the tables a branch has no rows of (`pondra diff` leaves them out): %s" % named] = \
            named["ann_b"] == "hr.by_note, hr.pay, hr.people" and named["cat_b"] is None and named["wprod"] is None
        folder = lambda u: rows(prod, f"SELECT location FROM pondra.databases WHERE name = '{u}_b'")[0][0]
        for u in ["ann", "bob", "dan", "eve"]:
            leaked = marked(folder(u), "PAYMARK")
            checks[f"no hidden row is in {u}'s branch's folder, in its catalog, its log or its files: {leaked}"] = leaked == []
        checks["control: the same search finds ann's logged order in her branch's folder, and hr's rows in cat's (its own are copied or listed)"] = \
            bool(marked(folder("ann"), "SALESMARK-logged")) and bool(marked(folder("cat"), "PAYMARK-logged"))
        told = made["ann"][1]
        checks["the notice names the tables without rows, whose rights they lack and the grant; cat's has none: %s" % told[:700]] = \
            "without rows, as ann may not read them whole in wprod: hr.by_note, hr.pay, hr.people (GRANT SELECT ON" in told and "TO ann)" in told and "CREATE OR REPLACE fills hr.by_note" in told and "by_whom is NOT ENFORCED" in told \
            and "without rows" not in made["cat"][1]

        prod.q("INSERT INTO sales.orders VALUES (4, 'SALESMARK-4')")
        prod.q("INSERT INTO hr.pay VALUES (30001, 'eng', 'PAYMARK-later')")
        ann = Node(bin, folder("ann"), port + 51, work).start()  # (the branch's own node: its REFRESH goes by its key)
        try:
            wrote = [as_(ann, "ann", s) for s in ["INSERT INTO sales.lines VALUES (2, 77)", "INSERT INTO hr.pay VALUES (7, 'eng', 'mine')"]]
            checks["ann owns the branch: she writes its tables, one whose key names a table without rows too"] = [w[0] for w in wrote] == [200, 200] or wrote
            time.sleep(2)
            checks["…and a view that came without rows doesn't fill itself with the base's: %s" % rows(ann, "SELECT note, n FROM hr.by_note")] = rows(ann, "SELECT count(*) FROM hr.by_note WHERE note LIKE 'PAY%'") == [(0,)]
            status, text = as_(ann, "ann", "ALTER DATABASE ann_b REFRESH hr.pay")
            checks["REFRESH of a table ann may not read whole is refused by name: %s" % text[:200]] = status != 200 and "ann may not read hr.pay whole in wprod" in text
            by_view = as_(ann, "ann", "ALTER DATABASE ann_b REFRESH hr.by_note")
            checks["…and so is one of a view she may not read"] = by_view[0] != 200 and "ann may not read hr.by_note whole" in by_view[1] or by_view
        finally:
            ann.stop()
        by_admin = raw(port + 50, "POST", "/sql", "ALTER DATABASE ann_b REFRESH hr.pay", {"Authorization": f"Bearer {TOKEN}"})
        checks["…asked from the base by an admin too: the branch is ann's, and goes by her rights"] = by_admin[0] != 200 and "may not read hr.pay whole" in by_admin[1] or by_admin
        prod.q("INSERT INTO ann_b.sales.orders VALUES (99, 'mine')")
        status, text = raw(port + 50, "POST", "/sql", "ALTER DATABASE ann_b REFRESH", {"Authorization": f"Bearer {TOKEN}"})
        checks["a plain REFRESH brings what she may read, leaves the rest as it is and names it: %s" % text[:400]] = \
            status == 200 and "not refreshed, as ann may not read them whole" in text and "hr.pay" in text \
            and rows(prod, "SELECT id FROM ann_b.sales.orders ORDER BY id") == [(1,), (2,), (3,), (4,)] and rows(prod, "SELECT note FROM ann_b.hr.pay") == [("mine",)]
        checks["…and no hidden row came with it"] = marked(folder("ann"), "PAYMARK") == []

        prod.q("GRANT SELECT ON hr.pay TO ann")
        status, text = raw(port + 50, "POST", "/sql", "ALTER DATABASE ann_b REFRESH hr.pay", {"Authorization": f"Bearer {TOKEN}"})
        got = counts("ann_b")
        checks["granted SELECT on hr.pay since, REFRESH brings it whole; the view of it she still may not read comes without rows: %s %s" % (got, text[:300])] = \
            status == 200 and got["hr.pay"] == 20001 and got["hr.by_note"] == 0 and got["hr.totals"] == 2 and "hr.by_note" in text
        prod.q("CREATE DATABASE whole_b CLONE wprod")
        checks["an admin's branch has every row, as before"] = counts("whole_b") == counts("wprod")
        return checks
    finally:
        prod.stop()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--new", default=os.path.join(HERE, "..", "target", "release", "pondra"), help="this build's binary")
    ap.add_argument("--work", default="", help="where the lakes and logs go (default: a new temporary folder, removed if every check passes)")
    ap.add_argument("--port", type=int, default=9780)
    ap.add_argument("--s3", action="store_true", help="the lakes on s3://$PONDRA_BUCKET")
    ap.add_argument("--across", action="store_true", help="branches across servers (ADR-058), alone: moto and two gates, no other check")
    ap.add_argument("--refresh", action="store_true", help="a protected database's REFRESH (E5), alone: no other check")
    a = ap.parse_args()
    work = a.work or tempfile.mkdtemp(prefix="pondra-environments-")
    os.makedirs(work, exist_ok=True)
    root = f"s3://{os.environ['PONDRA_BUCKET']}/environments-{os.getpid()}-{int(time.time())}" if a.s3 else work
    new = os.path.abspath(a.new)
    parts = [lambda: across_check(new, work, a.port)] if a.across else [lambda: refresh_check(new, work, a.port, root)] if a.refresh else [
        lambda: environments_check(new, work, a.port, root), lambda: signed_in_check(new, work, a.port, root),
        lambda: protect_check(new, work, a.port, root), lambda: refresh_check(new, work, a.port, root), lambda: layout_b_check(new, work, a.port), lambda: owners_check(new, work, a.port, root),
        lambda: sealed_later_check(new, work, a.port, root), lambda: limited_clone_check(new, work, a.port, root), lambda: withheld_check(new, work, a.port, root),
        lambda: waiting_check(new, work, a.port, root)]
    checks = {}
    try:
        for i, part in enumerate(parts):
            saved = dict(os.environ)  # (a part on moto of its own points S3 there: the next one starts from the run's own)
            try:
                checks.update(part())
            except Failed as e:  # (one part stopped: the others still run, and say what they found)
                checks[f"part {i + 1} ran to the end"] = str(e)[:1000]
                stop_all()
            finally:
                os.environ.clear()
                os.environ.update(saved)
    finally:
        stop_all()
        if a.s3:
            gone(root)
    ok = all(v is True for v in checks.values())
    print(json.dumps({**checks, "ok": ok}, indent=1))
    if ok and not a.work:
        shutil.rmtree(work, ignore_errors=True)
    elif not ok:
        print(f"(the lakes and node logs kept in {work})", file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
