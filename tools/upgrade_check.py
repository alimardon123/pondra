#!/usr/bin/env python3
"""Upgrades (ADR-039): every release's lake opens in this build, and nothing in it changes.

  upgrade_check.py lakes [--from 0.22.0] [--only 0.27.0,0.30.0] [--new target/release/pondra]
      For each release on GitHub since --from (downloaded once into --cache), a lake made by that
      release: every kind of table, view, routine and object it knows, rows tiered and rows left
      in the log, written through each of its doors (SQL, appends with a producer's sequence, bulk
      INSERTs, `pondra sql` with no node running), the node killed at the end. Its answers are
      asked before the kill; then this build opens the lake, first only reading (`pondra sql`),
      then as its node, and every answer must be the same — the rows' ids and versions too. Then
      this build writes on: a producer's last batch sent again is a duplicate, old rows are
      changed, tiered and merged, and the lake is killed and opened again. What it then answers
      must equal a lake this build made the same way from the start; other engines read the
      published tables' new versions; every row id is still unique. Other engines read the published
      table's last versions by id (Delta versions, Iceberg snapshot ids) before the upgrade and after
      it: the same rows, and new versions continue the ids. They are delta-rs, PyIceberg and DuckDB, and
      Spark 4 with --spark PYTHON and Trino with --trino IMAGE (step 14's gate; Trino reads Iceberg
      through the REST door, in Docker, and only a lake whose files it can open: ZSTD, the default, not lz4).

  upgrade_check.py drain [--s3]
      A node told to stop drains (`drain.rs`); a leader stopped under load hands over sooner than
      one killed, and exits at once though its followers keep sending. With --s3 the cluster's
      lake is on s3://$PONDRA_BUCKET (AWS_* point at R2, MinIO or tools/sim_r2.py), where a
      follower's flush is always in flight.

  upgrade_check.py guests [--s3]
      `pondra sql` writing alone never moves a lake made before to this build's format, in a folder or (with --s3) in a
      bucket, so a node of the release before still serves it; a folder lake it makes starts at this build's format.

  upgrade_check.py lakes,format (any of lakes, format, drain, rolling, guests, comma-separated; all of them by default)

Prints the checks as JSON and exits 1 if one fails (a failing release's lakes and node logs are
kept in --work). Needs the Python packages in tools/requirements.txt for other engines' reads
(deltalake, pyiceberg); without them those checks are skipped, and say so.
"""
import argparse, atexit, base64, collections, hashlib, hmac, http.client, io, json, os, platform, random, re, shutil, signal, socket, struct, subprocess, sys, tarfile, tempfile, threading, time, urllib.error, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = "alimardon123/pondra"
TOKEN = "upgrade-check-admin"  # every node's admin token: a lake with users refuses anyone else
SECRET_KEY = "upgrade-check-master-key-0123456789abcdef"  # the same on every node, old and new
OWNER = "upgrade-check-owner-key-0123456789"  # whoever started the node: files on this machine
A = None


def version(v):
    return tuple(int(x) for x in v.split("-")[0].split("."))


def since(v, first):
    return version(v) >= version(first)


_RELEASES = {}


def release_of(bin):
    """The release a binary says it is (`pondra --version`): what `build` may write with it."""
    if bin not in _RELEASES:
        _RELEASES[bin] = subprocess.run([bin, "--version"], capture_output=True, text=True, timeout=60).stdout.split()[-1]
    return _RELEASES[bin]


# ---------------------------------------------------------------- releases

def releases(first):
    """Every release on GitHub since `first`, oldest first: [(version, the API's URL of this platform's binary)]."""
    os_name = {"linux": "linux", "darwin": "macos", "win32": "windows"}.get(sys.platform, sys.platform)
    arch = "arm64" if platform.machine().lower() in ("arm64", "aarch64") else "x64"
    plain = {"Accept": "application/vnd.github+json"}
    headers = dict(plain)
    if os.environ.get("GITHUB_TOKEN"):  # (CI: the API's limit for a runner's shared address is low)
        headers["Authorization"] = f"Bearer {os.environ['GITHUB_TOKEN']}"
    for attempt in range(6):
        # (a 403 or 429 is the API's limit, and the token's is shared by every run in the repository
        # at once: try again a little later, every other time without it, on the runner's own limit)
        req = urllib.request.Request(f"https://api.github.com/repos/{REPO}/releases?per_page=100",
                                     headers=headers if attempt % 2 == 0 else plain)
        try:
            listed = json.load(urllib.request.urlopen(req, timeout=60))
            break
        except urllib.error.HTTPError as e:
            if e.code not in (403, 429, 500, 502, 503) or attempt == 5:
                raise
            time.sleep(min(int(e.headers.get("Retry-After") or 0) or 15 * (attempt + 1), 120))
    found = []
    for r in listed:
        v = r["tag_name"].lstrip("v")
        if r["draft"] or r["prerelease"] or not since(v, first):
            continue
        # (the npm package of this platform: every release has one, 0.22.0's first among them)
        asset = next((a for a in r["assets"] if a["name"] == f"pondra-{os_name}-{arch}-{v}.tgz"), None)
        if asset:
            found.append((v, asset["url"]))  # (the API's route to it: `fetched`)
    return sorted(found, key=lambda r: version(r[0]))


def binary(v, url, cache):
    """Release `v`'s binary, downloaded once into the cache, with the library that one from 0.90.6 on runs, beside it (ADR-061)."""
    exe = "pondra.exe" if sys.platform == "win32" else "pondra"
    path = os.path.join(cache, v, exe)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    library = any("pondra_lib" in n and not n.endswith(".part") for n in os.listdir(os.path.dirname(path)))
    if not os.path.exists(path) or since(v, "0.90.6") and not library:
        with tarfile.open(fileobj=io.BytesIO(fetched(url))) as t:
            files = {os.path.basename(m.name): m for m in t.getmembers() if m.isfile()}
            for name in [n for n in files if "pondra_lib" in n] + [exe]:  # (the binary last: where it is, all of it is)
                part = os.path.join(cache, v, f"{name}.{os.getpid()}.part")  # (this process's: checks side by side may fetch one release at once)
                with open(part, "wb") as f:
                    f.write(t.extractfile(files[name]).read())
                os.chmod(part, 0o755)
                os.replace(part, os.path.join(cache, v, name))
    return path


def fetched(url):
    """A release's package, through the API's route to the asset (`url`, which redirects to the asset's own host),
    asked again when GitHub answers a server error or the connection fails (a 500 once failed the upgrade job half way,
    its lakes all fine). Not github.com's download link: on 11-08 that answered 502 and 504 for hours while this route
    answered. The token goes to the API alone, not to the host it redirects to."""
    req = urllib.request.Request(url, headers={"Accept": "application/octet-stream"})
    if os.environ.get("GITHUB_TOKEN"):
        req.add_unredirected_header("Authorization", f"Bearer {os.environ['GITHUB_TOKEN']}")
    for wait in (2, 4, 8, 16, None):
        try:
            return urllib.request.urlopen(req, timeout=600).read()
        except (urllib.error.HTTPError, urllib.error.URLError, OSError) as e:
            if wait is None or (isinstance(e, urllib.error.HTTPError) and e.code < 500):
                raise
            time.sleep(wait)


# ---------------------------------------------------------------- a node

class Failed(Exception):
    pass


NODES = []  # every node started: stopped when this ends, whatever happened


@atexit.register
def stop_all():
    for n in NODES:
        n.stop("kill")


class Node:
    """A node of `bin` serving `lake`, started and stopped as a scheduler would."""

    def __init__(self, bin, lake, port, work, *flags, env=None, tier_secs=0, token=True):
        self.bin, self.lake, self.port, self.flags, self.env, self.tier, self.token = bin, lake, port, list(flags), env or {}, tier_secs, token
        self.log = os.path.join(work, f"node-{port}-{os.path.basename(lake)}.log")
        self.p = None

    def start(self):
        with socket.socket() as s:  # (a node left from a run that died would answer for this one)
            if s.connect_ex(("127.0.0.1", self.port)) == 0:
                raise Failed(f"port {self.port} is in use: stop what serves it")
        env = {**os.environ, "PONDRA_SECRET_KEY": SECRET_KEY, "PONDRA_OWNER_KEY": OWNER, "PONDRA_ADMIN_TOKEN": TOKEN, **self.env}
        admin = ["--admin-token", TOKEN] if self.token else []
        if not self.token:  # (no admin token of its own: the tokens the caller's shell has are not this node's)
            for k in ("PONDRA_ADMIN_TOKEN", "PONDRA_TOKEN", "PONDRA_NODE_KEY"):
                env.pop(k, None)
        with open(self.log, "a") as err:
            err.write(f"\n=== {self.bin} serve {self.lake} {' '.join(self.flags)}\n")
            err.flush()
            self.mark = err.tell()
            self.p = subprocess.Popen([self.bin, "serve", "--dir", self.lake, "--addr", f"127.0.0.1:{self.port}", *admin, "--tier-secs", str(self.tier), *self.flags],
                                      env=env, stdout=subprocess.DEVNULL, stderr=err, stdin=subprocess.DEVNULL)
        NODES.append(self)
        deadline = time.time() + 120
        while time.time() < deadline:
            try:
                self.get("/stats", timeout=2)
                return self
            except Exception:
                if self.p.poll() is not None:
                    raise Failed(f"{self.bin} didn't start on {self.lake}: {open(self.log).read()[-1500:]}")
                time.sleep(0.05)
        raise Failed(f"{self.bin} didn't answer on {self.lake}: {open(self.log).read()[-1500:]}")

    def stop(self, how="term", wait=True):
        if self.p and self.p.poll() is None:
            self.p.send_signal(signal.SIGKILL if how == "kill" else signal.SIGTERM)
            try:
                self.p.wait(timeout=60 if wait else 0.001)
            except subprocess.TimeoutExpired:
                if wait:
                    self.p.kill()
                    self.p.wait()

    def said(self):
        """What this node wrote to its standard error since it started."""
        with open(self.log) as f:
            f.seek(self.mark)
            return f.read()

    def plain(self, method, path, body=None):
        """A request without a token, as a load balancer's probe makes it: (status, headers, text)."""
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", data=body.encode() if body else None, method=method)
        try:
            r = urllib.request.urlopen(req, timeout=30)
            return r.status, dict(r.headers), r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers), e.read().decode(errors="replace")
        except OSError as e:
            return 0, {}, str(e)

    def call(self, method, path, body=None, headers=None, timeout=120):
        data = body if isinstance(body, (bytes, type(None))) else (body if isinstance(body, str) else json.dumps(body)).encode()
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", data=data, method=method,
                                     headers={"Authorization": f"Bearer {TOKEN}", "x-pondra-owner": OWNER, **(headers or {})})
        try:
            out = urllib.request.urlopen(req, timeout=timeout).read()
        except urllib.error.HTTPError as e:
            raise Failed(f"{method} {path} {body if isinstance(body, str) else ''}: {e.code} {e.read().decode(errors='replace')[:800]}") from None
        return json.loads(out) if out[:1] in (b"{", b"[") else out

    def get(self, path, timeout=120):
        return self.call("GET", path, timeout=timeout)

    def post(self, path, body=b""):
        return self.call("POST", path, body)

    def q(self, sql):
        return self.call("POST", "/sql", sql)

    def read_after(self, sql, seg):
        """`sql` once this node has seen segment `seg` (an ack's): read-your-writes, on any node."""
        return self.call("POST", f"/sql?after={seg}", sql)

    def append(self, table, producer, seq, rows):
        return self.post(f"/append/{table}?producer={producer}&seq={seq}", "".join(json.dumps(r) + "\n" for r in rows))


def cli(bin, lake, sql, ok=True):
    """`pondra sql` on the lake, as a user's machine runs it (no node needed): what it printed (with
    `ok=False`, (exit code, what it printed) whatever happened)."""
    env = {**os.environ, "PONDRA_SECRET_KEY": SECRET_KEY, "PONDRA_ADMIN_TOKEN": TOKEN}
    r = subprocess.run([bin, "sql", "--dir", lake, sql], capture_output=True, text=True, timeout=300, env=env)
    if not ok:
        return r.returncode, r.stdout + r.stderr
    if r.returncode != 0:
        raise Failed(f"pondra sql {sql!r}: {(r.stdout + r.stderr)[-1500:]}")
    return r.stdout


# ---------------------------------------------------------------- what a lake holds

def iso(second):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(1_767_225_600 + second))  # 2026-01-01 + seconds


def build(n, v, work):
    """Everything a lake of release `v` can hold, through the doors that release had."""
    q = n.q
    # Tables of every kind: append, keyed (latest row, or by event time), partitioned, clustered,
    # published for other engines, a merge table, one in a schema; and what streams into views.
    q("CREATE TABLE ev (id BIGINT, who VARCHAR, amount DOUBLE, ts TIMESTAMP, n INT)")
    q("CREATE TABLE kv (id BIGINT PRIMARY KEY, v VARCHAR, n BIGINT)")
    q("CREATE TABLE dd (id BIGINT PRIMARY KEY, v VARCHAR, at BIGINT) WITH (order_by = 'at')")
    q("CREATE TABLE pt (id BIGINT, day DATE, v DOUBLE) WITH (partition_by = 'day')")
    q("CREATE TABLE ct (a BIGINT, b BIGINT, v DOUBLE) WITH (cluster_by = 'a,b')")
    q("CREATE TABLE pub (id BIGINT, v VARCHAR) WITH (publish = 'delta,iceberg')")
    n.post("/tables/totals", {"columns": [["k", "Utf8"], ["n", "Int64"], ["lo", "Int64"]], "key": ["k"], "merge": {"n": "sum", "lo": "min"}})
    q("CREATE SCHEMA s1")
    q("CREATE TABLE s1.t (x INT, y VARCHAR)")
    q("CREATE TABLE clicks (user_id BIGINT, page VARCHAR, ts TIMESTAMP)")
    q("CREATE TABLE trades (sym VARCHAR, px DOUBLE)")
    q("CREATE TABLE quotes (sym VARCHAR, bid DOUBLE)")
    # Views of every kind, a macro and a streaming task.
    q("CREATE VIEW sv AS SELECT who, sum(amount) AS total FROM ev GROUP BY who")
    q("CREATE MATERIALIZED VIEW by_who AS SELECT who, count(*) AS n, sum(amount) AS total FROM ev GROUP BY who")
    q("CREATE MATERIALIZED VIEW big AS SELECT id, who, amount FROM ev WHERE amount > 50")
    minute = "SELECT date_bin(INTERVAL '60 seconds', ts) AS w, page, count(*) AS n FROM clicks GROUP BY 1, 2"
    if since(release_of(n.bin), "0.34.0"):  # (the older options are retired, M16: the forms that took their place, the same rows)
        q(f"CREATE MATERIALIZED VIEW per_min AS {minute}")
        q(f"CREATE MATERIALIZED VIEW per_min_final WITH (lateness = '0 seconds') AS {minute} EMIT FINAL")
        q("CREATE MATERIALIZED VIEW visits WITH (lateness = '0 seconds') AS SELECT user_id, count(*) AS n FROM clicks GROUP BY user_id, SESSION(ts, INTERVAL '30 seconds') EMIT FINAL")
    else:  # (a window view keeps per_min_final beside it)
        q(f"CREATE MATERIALIZED VIEW per_min WITH (window = 'w', size_secs = 60, lateness_secs = 0) AS {minute}")
        n.post("/views/visits?session=ts&gap_secs=30&lateness_secs=0", "SELECT user_id, count(*) AS n FROM clicks GROUP BY user_id")
    q("CREATE MATERIALIZED VIEW tq WITH (join = 'streams') AS SELECT t.sym, t.px, q.bid FROM trades t JOIN quotes q ON t.sym = q.sym")
    n.post("/tasks/copier", {"source": "clicks", "target": "clicks_copy", "sql": "SELECT user_id, page FROM clicks"})
    q("CREATE MACRO plus1(x) AS x + 1")
    # Rows: small writes (inside a catalog commit), a big one (its own object in log/), a bulk
    # INSERT (Parquet straight away), a producer's batches (exactly-once), a merge table's parts.
    q("INSERT INTO ev VALUES (1, 'ann', 10.5, TIMESTAMP '2026-01-01 00:00:00', 1), (2, 'bob', 60.0, TIMESTAMP '2026-01-01 00:00:01', 2)")
    n.append("ev", "app", 1, [{"id": 1000 + i, "who": f"w{i % 7}", "amount": float(i % 100), "ts": iso(i), "n": i} for i in range(3000)])
    q("INSERT INTO ev SELECT value + 10000 AS id, 'bulk' AS who, CAST(value AS DOUBLE) AS amount, TIMESTAMP '2026-01-02 00:00:00' AS ts, CAST(value AS INT) AS n FROM range(0, 500)")
    q("INSERT INTO kv VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3), (4, 'd', 4)")
    # (a key written again goes through /append, which upserts in every release, as SQL's plain INSERT
    # did before it refused a key the table holds, 23505; dd keeps each key's newest `at`)
    n.append("dd", "dd", 1, [{"id": 1, "v": "new", "at": 20}, {"id": 1, "v": "old", "at": 10}, {"id": 2, "v": "two", "at": 5}])
    q("INSERT INTO pt VALUES (1, DATE '2026-01-01', 1.0), (2, DATE '2026-01-02', 2.0), (3, DATE '2026-01-03', 3.0), (4, DATE '2026-01-01', 4.0)")
    q("INSERT INTO ct SELECT value % 10 AS a, value % 7 AS b, CAST(value AS DOUBLE) AS v FROM range(0, 200)")
    q("INSERT INTO pub VALUES (1, 'one'), (2, 'two'), (3, 'three')")
    n.append("totals", "parts", 1, [{"k": "a", "n": 1, "lo": 5}, {"k": "b", "n": 10, "lo": 7}])
    n.append("totals", "parts", 2, [{"k": "a", "n": 2, "lo": 3}])
    q("INSERT INTO s1.t VALUES (1, 'x'), (2, 'y')")
    clicks = [(1, "home", 0), (1, "docs", 10), (2, "home", 20), (3, "blog", 70), (1, "home", 125), (2, "docs", 130)]
    n.append("clicks", "web", 1, [{"user_id": u, "page": p, "ts": iso(s)} for u, p, s in clicks])
    q("INSERT INTO trades VALUES ('abc', 10.0), ('xyz', 20.0)")
    q("INSERT INTO quotes VALUES ('abc', 9.5), ('abc', 9.6)")
    n.post("/tier")  # log -> Parquet (and the published tables' first Delta and Iceberg versions)
    # Rows left in the log, changes of tiered rows, columns changed.
    q("INSERT INTO ev VALUES (3, 'cat', 70.0, TIMESTAMP '2026-01-01 00:00:02', 3)")
    q("UPDATE ev SET amount = amount + 1 WHERE id IN (1, 1000, 10001)")
    q("DELETE FROM ev WHERE id IN (2, 1001)")
    q("UPDATE kv SET v = 'B', n = 20 WHERE id = 2")
    q("DELETE FROM kv WHERE id = 3")
    q("UPDATE kv SET n = n + 100 WHERE id = 1")
    n.append("dd", "dd", 2, [{"id": 1, "v": "older", "at": 5}, {"id": 2, "v": "newer", "at": 6}])
    q("MERGE INTO pub USING (SELECT 2 AS id, 'TWO' AS v UNION ALL SELECT 4 AS id, 'four' AS v) s ON pub.id = s.id "
      "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)")
    q("INSERT INTO quotes VALUES ('xyz', 19.0)")
    q("ALTER TABLE ev ADD COLUMN note VARCHAR")
    q("INSERT INTO ev VALUES (4, 'dan', 5.0, TIMESTAMP '2026-01-01 00:00:03', 4, 'with a note')")
    q("ALTER TABLE s1.t RENAME COLUMN y TO why")
    q("ALTER TABLE s1.t ALTER COLUMN x TYPE BIGINT")
    q("ALTER TABLE s1.t ADD COLUMN z BIGINT")
    q("INSERT INTO s1.t VALUES (3, 'z', 30)")
    q("ALTER TABLE s1.t DROP COLUMN why")
    q("CREATE TABLE ctas AS SELECT id, who FROM ev WHERE id < 10")
    other = os.path.join(work, f"other-{os.path.basename(n.lake)}")
    cli(n.bin, other, "CREATE TABLE o (a BIGINT, b VARCHAR)")
    cli(n.bin, other, "INSERT INTO o VALUES (1, 'other lake')")
    q(f"ATTACH '{other}' AS other")
    if since(v, "0.24.0"):  # functions, procedures, schedules, secrets, the lake's own files
        q("CREATE FUNCTION twice(x BIGINT) RETURNS BIGINT RETURN x * 2")
        q("CREATE PROCEDURE note_it() LANGUAGE sql AS $$ INSERT INTO s1.t (x) VALUES (42) $$")
        q("CALL note_it()")
        # (a schedule no run crosses: an hourly task ticked in one lake and not the other when a run crossed the hour)
        q("CREATE TASK yearly SCHEDULE 'cron 0 0 1 1 * UTC' AS INSERT INTO s1.t (x) VALUES (-1)")
        q("CREATE SECRET bucket_key (TYPE s3, KEY_ID 'k', SECRET 'v', SCOPE 's3://somewhere/')")
        n.call("PUT", "/files/notes/readme.md", b"# notes\n")
    if since(v, "0.26.0"):  # NOT NULL and DEFAULT, a table renamed (its folder kept), files read by name
        q("CREATE TABLE nn (id BIGINT NOT NULL, v VARCHAR DEFAULT 'none')")
        q("INSERT INTO nn (id) VALUES (1)")
        q("CREATE TABLE before_rename (a BIGINT)")
        q("INSERT INTO before_rename VALUES (1), (2)")
        n.post("/tier")
        q("ALTER TABLE before_rename RENAME TO renamed")
        q("INSERT INTO renamed VALUES (3)")
        csv = os.path.join(work, f"outside-{os.path.basename(n.lake)}.csv")
        open(csv, "w").write("a,b\n1,one\n2,two\n")
        q(f"CREATE EXTERNAL TABLE ext1 (a INT, b VARCHAR) STORED AS CSV LOCATION '{csv}' OPTIONS ('format.has_header' 'true')")
    if since(v, "0.30.0"):  # users and grants, CHECK, flows with expectations, history, files' versions
        q("CREATE USER ann PASSWORD 'correct-horse-battery'")
        q("CREATE ROLE staff")
        q("GRANT SELECT ON ev TO staff")
        q("GRANT staff TO ann")
        q("CREATE TABLE ck (id BIGINT, v BIGINT, CONSTRAINT nonneg CHECK (v >= 0))")
        q("INSERT INTO ck VALUES (1, 5)")
        q("CREATE MATERIALIZED VIEW silver (CONSTRAINT positive CHECK (amount > 60) ON VIOLATION DROP ROW) AS SELECT id, who, amount FROM big")
        q("CREATE MATERIALIZED VIEW gold AS SELECT who, count(*) AS n FROM silver GROUP BY who")
        q("CREATE TABLE changes_in (id BIGINT, name VARCHAR, op VARCHAR, at BIGINT)")
        if since(release_of(n.bin), "0.34.0"):  # (history = … is retired, M10: the key and scd = 2 in its place, the same rows)
            q("CREATE MATERIALIZED VIEW people (PRIMARY KEY (id)) WITH (scd = 2, sequence_by = at, delete_when = 'op = ''D''') AS SELECT id, name, op, at FROM changes_in")
        else:
            q("CREATE MATERIALIZED VIEW people WITH (history = 'id', sequence_by = 'at', delete_when = 'op = ''D''') AS SELECT id, name, op, at FROM changes_in")
        q("INSERT INTO changes_in VALUES (1, 'Ann', 'U', 1), (1, 'Anna', 'U', 2), (2, 'Bob', 'U', 1), (2, 'Bob', 'D', 3)")
        n.call("PUT", "/files/notes/readme.md", b"# notes, saved again\n", headers={"if-match": etag(n, "/files/notes/readme.md")})


def etag(n, path):
    req = urllib.request.Request(f"http://127.0.0.1:{n.port}{path}", method="GET", headers={"Authorization": f"Bearer {TOKEN}"})
    return urllib.request.urlopen(req, timeout=30).headers["etag"]


def cli_writes(bin, lake, v):
    """Writes from a machine with no node running: `pondra sql` leads for a moment itself (before
    0.24, its INSERTs took no column list)."""
    if since(v, "0.24.0"):
        cli(bin, lake, "INSERT INTO s1.t (x, z) VALUES (7, 70)")
        cli(bin, lake, "INSERT INTO ev (id, who, amount) SELECT value + 30000 AS id, 'cli' AS who, 1.0 AS amount FROM range(0, 50)")
    else:
        cli(bin, lake, "INSERT INTO s1.t VALUES (7, 70)")
        cli(bin, lake, "INSERT INTO ev SELECT value + 30000 AS id, 'cli' AS who, 1.0 AS amount, CAST(NULL AS TIMESTAMP) AS ts, "
                       "CAST(NULL AS INT) AS n, CAST(NULL AS VARCHAR) AS note FROM range(0, 50)")


def carry_on(n, v):
    """What this build does to a lake it opened: the same, whoever made the lake (`reference`)."""
    q = n.q
    # (a producer's batch sent again after the upgrade is the duplicate it was before it)
    again = n.append("ev", "app", 1, [{"id": 1000 + i, "who": f"w{i % 7}", "amount": float(i % 100), "ts": iso(i), "n": i} for i in range(3000)])
    n.append("ev", "app", 2, [{"id": 5000 + i, "who": "late", "amount": 1.0 + i, "ts": iso(400 + i), "n": i} for i in range(10)])
    q("INSERT INTO ev (id, who, amount, ts, n, note) VALUES (5, 'eve', 55.0, TIMESTAMP '2026-01-01 00:00:04', 5, 'after the upgrade')")
    q("INSERT INTO ev (id, who, amount, ts, n) SELECT value + 20000 AS id, 'bulk2' AS who, CAST(value AS DOUBLE) AS amount, TIMESTAMP '2026-01-03 00:00:00' AS ts, CAST(value AS INT) AS n FROM range(0, 100)")
    q("UPDATE ev SET amount = amount * 2 WHERE id IN (3, 1002, 10002, 30001)")  # a row in the log, in tiered files, in a bulk file, from pondra sql
    q("DELETE FROM ev WHERE id IN (4, 1003, 30002)")
    q("INSERT OR REPLACE INTO kv VALUES (4, 'D', 40), (5, 'e', 5)")  # (key 4 is there: a plain INSERT is refused, 23505)
    q("DELETE FROM kv WHERE id = 2")
    n.append("dd", "dd", 3, [{"id": 2, "v": "newest", "at": 7}, {"id": 1, "v": "oldest", "at": 1}])
    q("MERGE INTO pub USING (SELECT 1 AS id, 'ONE' AS v UNION ALL SELECT 5 AS id, 'five' AS v) s ON pub.id = s.id "
      "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)")
    n.append("totals", "parts", 3, [{"k": "a", "n": 4, "lo": 1}, {"k": "c", "n": 1, "lo": 9}])
    # (each view that appends through the log, renamed away and back: one made by the release takes its old name as its id and
    # keeps its marks, J5; a rename refused while its run goes on, 55006, is asked again)
    for view in ["visits", "tq"] + (["per_min_final"] if since(v, "0.34.0") else []):
        for a, b in ((view, f"{view}_r"), (f"{view}_r", view)):
            until(lambda: n.q(f"ALTER MATERIALIZED VIEW {a} RENAME TO {b}") is not None, 10)
    n.append("clicks", "web", 2, [{"user_id": 4, "page": "home", "ts": iso(300)}, {"user_id": 1, "page": "blog", "ts": iso(310)}])
    q("INSERT INTO trades VALUES ('abc', 11.0)")
    q("INSERT INTO pt VALUES (5, DATE '2026-01-02', 5.0)")
    q("INSERT INTO s1.t (x, z) VALUES (8, 80)")
    q("ALTER TABLE ev ADD COLUMN extra BIGINT")
    q("INSERT INTO ev (id, who, amount, extra) VALUES (6, 'fay', 1.0, 7)")
    if since(v, "0.24.0"):
        q("CALL note_it()")
    if since(v, "0.26.0"):
        q("INSERT INTO renamed VALUES (4)")
        q("INSERT INTO nn (id, v) VALUES (2, 'given')")
    if since(v, "0.30.0"):
        q("INSERT INTO changes_in VALUES (1, 'Annie', 'U', 3), (3, 'Cy', 'U', 1)")
        q("INSERT INTO ck VALUES (2, 6)")
    n.post("/tier")  # old files and new rows tiered together; the published tables' next versions
    q("CHECKPOINT")
    return again


# ---------------------------------------------------------------- what it answers

SYSTEM = ["_row_id", "_version", "_created_at", "_updated_at"]


def relations(v):
    """Every table and view of a release-`v` lake (and of the lake it attached)."""
    r = ["ev", "kv", "dd", "pt", "ct", "pub", "totals", "s1.t", "clicks", "trades", "quotes", "sv", "by_who", "big",
         "per_min", "per_min_final", "visits", "tq", "clicks_copy", "ctas", "other.o"]
    if since(v, "0.24.0"):
        r += ["pondra.runs"]
    if since(v, "0.26.0"):
        r += ["nn", "renamed", "ext1"]
    if since(v, "0.30.0"):
        r += ["ck", "silver", "gold", "changes_in", "people"]
    return r


def questions(v):
    """What a lake of release `v` is asked, as {name: SQL}."""
    qs = {f"rows of {r}": f"SELECT * FROM {r}" for r in relations(v)}
    kind = ", table_type" if since(v, "0.26.0") else ""  # (before 0.26 a table was a VIEW there: invariant 132)
    # (`__versions` left out: a release before 12-01 left that name, which a history view's versions were read under, in
    # the catalog once one was read; this build takes it away once the view is planned, `views::history_view`)
    # (and an attached lake once, by its own name: an older build listed its tables again as a schema of this lake, which
    # this build's, Postgres's, doesn't, step 8 D2b)
    shown = ("table_schema NOT IN ('information_schema', 'pg_catalog') AND table_name <> '__versions'"
             " AND table_schema NOT IN (SELECT catalog_name FROM information_schema.schemata)")
    qs["tables"] = f"SELECT table_schema, table_name{kind} FROM information_schema.tables WHERE {shown}"
    # (no is_nullable: an older build's, DataFusion's, said YES of a NOT NULL column; this build's says NO, as Postgres does)
    qs["columns"] = f"SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns WHERE {shown}"
    qs["a macro"] = "SELECT plus1(41) AS a"
    if since(v, "0.24.0"):
        qs["a function"] = "SELECT twice(21) AS a"
        qs["secrets"] = "SELECT * FROM secrets()"
        qs["tasks"] = "SELECT name, schedule, statement FROM pondra.tasks"
    if since(v, "0.30.0"):
        qs["users"] = "SELECT * FROM pondra.users"
        qs["grants"] = "SELECT * FROM pondra.grants"
        qs["flows"] = "SELECT * FROM pondra.flows"
        qs["expectations"] = "SELECT * FROM pondra.expectations"
    return qs


ARROW_SQL = {"Int8": "TINYINT", "Int16": "SMALLINT", "Int32": "INT", "Int64": "BIGINT", "UInt8": "TINYINT UNSIGNED", "UInt16": "SMALLINT UNSIGNED",
             "UInt32": "INT UNSIGNED", "UInt64": "BIGINT UNSIGNED", "Float16": "REAL", "Float32": "REAL", "Float64": "DOUBLE", "Utf8": "VARCHAR",
             "LargeUtf8": "VARCHAR", "Utf8View": "VARCHAR", "Boolean": "BOOLEAN", "Date32": "DATE", "Date64": "DATE", "Binary": "BYTEA",
             "LargeBinary": "BYTEA", "BinaryView": "BYTEA", "Time32": "TIME", "Time64": "TIME", "Interval": "INTERVAL", "Duration": "INTERVAL"}


# An older build's SQL names (`answer::sql_name` from #1161 to step 8's type names) by this build's one name
# (`type_names::name`, Postgres's words).
ONE_NAME = {"TINYINT": "tinyint", "SMALLINT": "smallint", "INT": "integer", "BIGINT": "bigint", "TINYINT UNSIGNED": "utinyint",
            "SMALLINT UNSIGNED": "usmallint", "INT UNSIGNED": "uinteger", "BIGINT UNSIGNED": "ubigint", "REAL": "real",
            "DOUBLE": "double precision", "VARCHAR": "text", "BOOLEAN": "boolean", "DATE": "date", "BYTEA": "bytea",
            "TIME": "time without time zone", "INTERVAL": "interval"}


def one_name(t):
    """An older build's SQL name (`BIGINT`, `DECIMAL(10, 2)`, `TIMESTAMP(3) WITH TIME ZONE`, `VECTOR(3)`, `INT[]`) as this
    build's one name (`bigint`, `numeric(10,2)`, `timestamp(3) with time zone`, `vector(3)`, `integer[]`); one of this
    build's, or a name it doesn't know, as it is."""
    if t.endswith("]"):
        base, _, n = t[:-1].rpartition("[")
        return f"{one_name(base)}[{n}]"
    m = re.fullmatch(r"DECIMAL\((\d+),\s*(-?\d+)\)", t)
    if m:
        return f"numeric({m[1]},{m[2]})"
    m = re.fullmatch(r"TIMESTAMP(\(\d\))?( WITH TIME ZONE)?", t)
    if m:
        return f"timestamp{m[1] or ''} {'with' if m[2] else 'without'} time zone"
    m = re.fullmatch(r"VECTOR\((\d+)\)", t)
    return f"vector({m[1]})" if m else ONE_NAME.get(t, t)


def sql_named(t):
    """A column's type by its one name (`one_name`), whichever its node said: a release before #1161 (12-02) said Arrow's in
    information_schema (`Int64`, `Timestamp(Microsecond, None)`), one before step 8's type names `BIGINT`, `TIMESTAMP`,
    this build `bigint`, `timestamp without time zone`. All are read so here, so a type that changed tells, and its new
    name doesn't. A name it doesn't know stays as it is."""
    return one_name(_old_sql(t))


def postgres_word(t):
    """A one name as Postgres's information_schema.columns says it (this build's, step 8 D2b): an array is `ARRAY`, and a
    numeric's precision, a varchar's length and a time's precision are columns of their own."""
    if re.search(r"\[\d*\]$", t) or t.startswith("vector("):
        return "ARRAY"
    return re.sub(r"^(numeric|character varying|character|timestamp|time)\(\d+(,\d+)?\)", r"\1", t)


def _old_sql(t):
    t = t.strip()
    if t in ARROW_SQL.values() or not t:
        return t
    head = re.match(r"\w+", t)
    head = head.group(0) if head else t
    if head == "Timestamp":
        unit = re.match(r"Timestamp\(([^,)]+)", t)
        unit = {"Second": "(0)", "s": "(0)", "Millisecond": "(3)", "ms": "(3)", "Nanosecond": "(9)", "ns": "(9)"}.get(unit.group(1).strip() if unit else "", "")
        return f"TIMESTAMP{unit}" + (" WITH TIME ZONE" if "," in t and "None)" not in t else "")
    if head.startswith("Decimal"):
        ps = re.search(r"\((\d+),\s*(-?\d+)\)", t)
        return f"DECIMAL({ps.group(1)}, {ps.group(2)})" if ps else t
    fixed = re.match(r"FixedSizeList\((\d+) x (?:nullable |non-null )?(.+)\)$", t)
    if fixed:
        return f"VECTOR({fixed.group(1)})" if fixed.group(2) == "Float32" else f"{sql_named(fixed.group(2))}[{fixed.group(1)}]"
    if head in ("List", "LargeList", "ListView", "LargeListView"):
        inner = re.search(r"data_type: (\w+(?:\([^)]*\))?)", t) or re.match(r"\w+\((?:nullable |non-null )?(.+)\)$", t)
        return f"{sql_named(inner.group(1))}[]" if inner else t
    if head == "Dictionary":
        value = re.match(r"Dictionary\([^,]+,\s*(.+)\)$", t)
        return sql_named(value.group(1)) if value else t
    return ARROW_SQL.get(head, t)


def canonical(rows):
    # (a system column named in a select beside `*` comes back as `_row_id_1`: invariant 175)
    plain = lambda c: c.rsplit("_", 1)[0] if c.rsplit("_", 1)[0] in SYSTEM and c.rsplit("_", 1)[-1].isdigit() else c
    return sorted(json.dumps({plain(c): x for c, x in r.items()} if isinstance(r, dict) else r, sort_keys=True) for r in rows)


def ask(n, v, ids=None):
    """Every question's answer, rows in a canonical order. A table's or view's rows come with their
    system columns where it has them (`ids`: which, as the old release answered first)."""
    out, ids = {}, ids if ids is not None else {}
    for name, sql in questions(v).items():
        if name.startswith("rows of "):
            r = name[len("rows of "):]
            if ids.get(r, True):
                try:
                    out[name] = canonical(n.q(f"SELECT {', '.join(SYSTEM)}, * FROM {r}"))
                    ids[r] = True
                    continue
                except Failed:
                    ids[r] = False
        # (pondra.checks since 12-02, M19, and pondra.flows' count of them `checks`: asked under the old names an older node
        # answers to; a table's checks too since step 9's Q1a-3, which the old name never listed: only its views')
        now = {"expectations": "SELECT object AS view, rule AS expectation, condition, on_violation, failed_rows FROM pondra.checks"
                               " WHERE object IN (SELECT name FROM pondra.flows)",
               "flows": "SELECT * EXCLUDE (checks), checks AS expectations FROM pondra.flows"}.get(name)
        if now:
            try:
                out[name] = canonical(n.q(now))
                continue
            except Failed:
                pass
        got = n.q(sql)
        if name == "columns":  # (each type in Postgres's information_schema words, whichever its node said: `sql_named`)
            got = [dict(r, data_type=postgres_word(sql_named(r["data_type"]))) if isinstance(r, dict) and "data_type" in r else r for r in got]
        out[name] = canonical(got)
    mcp = n.post("/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "changes", "arguments": {"table": "ev", "after": 0}}})
    feed = json.loads(mcp["result"]["content"][0]["text"])
    names = [c["name"] for c in feed.get("columns", [])]  # (a row as an object, as older nodes answer it; arrays by the columns)
    out["the change feed"] = canonical([r if isinstance(r, dict) else dict(zip(names, r)) for r in feed["rows"]])
    if since(v, "0.24.0"):
        out["a lake's file"] = [n.get("/files/notes/readme.md").decode()]
    if since(v, "0.30.0"):  # a user signs in as before, and may do what was granted, no more
        basic = {"Authorization": "Basic " + __import__("base64").b64encode(b"ann:correct-horse-battery").decode()}
        req = lambda sql: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{n.port}/sql", data=sql.encode(), method="POST", headers=basic), timeout=60)
        try:
            refused = req("SELECT * FROM kv").status
        except urllib.error.HTTPError as e:
            refused = e.code
        # ann lacks SELECT on kv: the refusal is the point, not its exact HTTP status, which 0.34
        # corrected from a blanket 500 to the one its SQLSTATE asks for (42501 -> 403). Any 4xx/5xx
        # is "refused"; a 200 (ann could suddenly read kv) still differs from it and fails, as it must.
        kv = "refused" if refused >= 400 else str(refused)
        out["a user signs in"] = [json.dumps(json.loads(req("SELECT count(*) AS n FROM ev").read())), f"kv: {kv}"]
    return out, ids


def lookups(n):
    """Keys of `kv` looked up (`GET /lookup`, a point query, both unplanned) where they answer
    otherwise than SQL's plan: {key: answers}."""
    out = {}
    for k in range(1, 7):
        planned = canonical(n.q(f"SELECT * FROM kv WHERE id + 0 = {k}"))
        point = canonical(n.q(f"SELECT * FROM kv WHERE id = {k}"))
        found = n.get(f"/lookup/kv/{k}")
        found = canonical(found if isinstance(found, list) else [found])
        if not planned == point == found:
            out[k] = {"sql": planned, "point query": point, "lookup": found}
    return out


def settle(n, v, secs=30):
    """Wait until what runs in the background (windows, sessions, tasks, stream joins) is done."""
    probe = lambda: [n.q(f"SELECT count(*) AS n FROM {r}") for r in ("per_min_final", "visits", "clicks_copy", "tq", "by_who", "big")]
    last, deadline = None, time.time() + secs
    while time.time() < deadline:
        now = probe()
        if now == last:
            return
        last = now
        time.sleep(1.5)


def differences(old, new, columns_of_old=True):
    """Questions answered differently: {question: (old, new)} (rows as the old release named its columns)."""
    out = {}
    for k, rows in old.items():
        got = new.get(k)
        if got is not None and columns_of_old and rows and all(r.startswith("{") for r in rows):  # (a system table gains columns between releases; text answers are not rows)
            keep = set().union(*(json.loads(r) for r in rows))  # (a row leaves out its nulls)
            got = sorted(json.dumps({c: x for c, x in json.loads(r).items() if c in keep}, sort_keys=True) for r in got)
        if got != rows:
            gone, came = collections.Counter(rows), collections.Counter(got or [])
            out[k] = {"only before": list((gone - came).elements())[:5], "only after": list((came - gone).elements())[:5],
                      "rows": [len(rows), len(got or [])]}
    return out


def without_system(answers):
    """Answers without the system columns, and without what tells a lake's history apart (runs,
    the change feed, when a user was made): what a lake made from the start by this build must
    answer the same."""
    out = {}
    for k, rows in answers.items():
        if k in ("rows of pondra.runs", "the change feed"):
            continue
        # (`how` alone of pondra.flows: a view's plan nodes with their rules, said as the view is made (G1f). A view an older
        # release made reads NULL until CREATE OR REPLACE makes it again, so its upgraded row differs from a fresh one's)
        drop = SYSTEM + (["created"] if k == "users" else []) + (["how"] if k == "flows" else [])
        if k == "flows" and rows and rows[0].startswith("{"):
            # (a window view made with the retired options is one flow, per_min_final its table; this build makes two
            # views, M16: their rows are asked, `rows of per_min` and `rows of per_min_final`, not how they're kept)
            rows = [r for r in rows if json.loads(r).get("name") not in ("per_min", "per_min_final")]
        out[k] = sorted(json.dumps({c: x for c, x in json.loads(r).items() if c not in drop}, sort_keys=True) for r in rows) if rows and rows[0].startswith("{") else rows
    return out


def outside_reads(lake):
    """The published table as other engines read it: (delta-rs's rows, PyIceberg's rows), or None
    for an engine whose package isn't installed."""
    got = {}
    try:
        import deltalake, pyarrow as pa
        t = deltalake.DeltaTable(os.path.join(lake, "data", "pub"))  # (its QueryBuilder applies deletion vectors)
        got["delta"] = canonical(pa.table(deltalake.QueryBuilder().register("t", t).execute("SELECT id, v FROM t").read_all()).to_pylist())
    except ImportError:
        got["delta"] = None
    try:
        from pyiceberg.table import StaticTable
        meta = os.path.join(lake, "data", "pub", "metadata")
        newest = open(os.path.join(meta, "version-hint.text")).read().strip()
        got["iceberg"] = canonical(StaticTable.from_metadata(os.path.join(meta, f"v{newest}.metadata.json")).scan(selected_fields=("id", "v")).to_arrow().to_pylist())
    except ImportError:
        got["iceberg"] = None
    return got


# Engines that read a published table's versions by id besides delta-rs and PyIceberg (step 14's gate: Spark, Trino and
# DuckDB read the same versions before and after the upgrade). Each reads the ids delta-rs and PyIceberg found.
ENGINES = ("duckdb", "spark", "trino")


def versions_read(lake, last=3, engines=True):
    """The published table's newest `last` versions as other engines read them by id: {"delta": {version: rows},
    "iceberg": {snapshot_id: rows}, "<engine> delta": …, "<engine> iceberg": …}, each rows `canonical` of (id, v); an
    engine whose package isn't installed, or that wasn't asked for (--spark, --trino), is None; `engines` False: delta-rs
    and PyIceberg alone. Iceberg's reads go through this lake's REST door for Trino (its node is up), and from the files
    for the rest."""
    uri, meta = os.path.join(lake, "data", "pub"), os.path.join(lake, "data", "pub", "metadata")
    got = {"delta": None, "iceberg": None, "iceberg_current": None, **{f"{e} {f}": None for e in ENGINES for f in ("delta", "iceberg")}}
    try:
        import deltalake, pyarrow as pa
        logs = os.path.join(uri, "_delta_log")
        numbers = sorted(int(f[:20]) for f in os.listdir(logs) if re.match(r"^\d{20}\.json$", f))
        got["delta"] = {}
        for k in numbers[-last:]:
            t = deltalake.DeltaTable(uri, version=k)
            got["delta"][k] = canonical(pa.table(deltalake.QueryBuilder().register("t", t).execute("SELECT id, v FROM t").read_all()).to_pylist())
    except ImportError:
        pass
    except Exception as e:
        got["delta"] = f"error: {e}"[:300]
    try:
        from pyiceberg.table import StaticTable
        newest = open(os.path.join(meta, "version-hint.text")).read().strip()
        t = StaticTable.from_metadata(os.path.join(meta, f"v{newest}.metadata.json"))
        got["iceberg_current"] = t.metadata.current_snapshot_id
        got["iceberg"] = {}
        for s in t.metadata.snapshots[-last:]:  # (oldest first)
            got["iceberg"][s.snapshot_id] = canonical(t.scan(snapshot_id=s.snapshot_id, selected_fields=("id", "v")).to_arrow().to_pylist())
    except ImportError:
        pass
    except Exception as e:
        got["iceberg"] = f"error: {e}"[:300]
    ids = {f: sorted(x) if isinstance(x, dict) else [] for f, x in (("delta", got["delta"]), ("iceberg", got["iceberg"]))}
    newest = open(os.path.join(meta, "version-hint.text")).read().strip() if os.path.exists(os.path.join(meta, "version-hint.text")) else None
    for engine, read in (("duckdb", duckdb_reads), ("spark", spark_reads), ("trino", trino_reads)) if engines else ():
        try:
            answer = read(lake, uri, newest and os.path.join(meta, f"v{newest}.metadata.json"), ids)
        except ImportError:
            continue
        except Exception as e:
            answer = {f: f"error: {e}"[:300] for f in ids}
        for f, x in (answer or {}).items():
            got[f"{engine} {f}"] = {int(k): canonical(rows) for k, rows in x.items()} if isinstance(x, dict) else x
    return got


def duckdb_reads(lake, uri, metadata, ids):
    """DuckDB's reads of `ids` ({"delta": versions, "iceberg": snapshot ids}): delta_scan(…, version => k) and
    iceberg_scan(metadata, snapshot_from_id => id). Its extensions come from DuckDB's repository (no pip packages)."""
    import duckdb
    c = duckdb.connect()
    for extension in ("delta", "iceberg"):
        c.install_extension(extension)
        c.load_extension(extension)
    rows = lambda sql, *args: [{"id": i, "v": v} for i, v in c.execute(sql, list(args)).fetchall()]
    return {"delta": caught(lambda: {k: rows("SELECT id, v FROM delta_scan(?, version => ?)", uri, k) for k in ids["delta"]}),
            "iceberg": caught(lambda: {k: rows("SELECT id, v FROM iceberg_scan(?, snapshot_from_id => ?)", metadata, k) for k in ids["iceberg"]}) if metadata else None}


def caught(read):
    """`read()`, or what went wrong as "error: …": each format's reads fail alone, so one engine's refusal of a Delta
    version still shows what it read of Iceberg's."""
    try:
        return read()
    except Exception as e:
        return f"error: {e}"[:300]


SPARK_READS = r"""
import json, sys
from pyspark.sql import SparkSession
uri, ids = sys.argv[1], json.loads(sys.argv[2])
spark = (SparkSession.builder.master("local[2]").appName("upgrade_check").config("spark.ui.enabled", "false")
         .config("spark.jars.packages", "io.delta:delta-spark_2.13:4.0.0,org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
read = lambda f, option, k: [r.asDict() for r in spark.read.format(f).option(option, k).load(uri).select("id", "v").collect()]
def caught(f, option, keys):
    try:
        return {k: read(f, option, k) for k in keys}
    except Exception as e:
        return f"error: {str(e).strip().splitlines()[0]}"[:300]
print(json.dumps({"delta": caught("delta", "versionAsOf", ids["delta"]), "iceberg": caught("iceberg", "snapshot-id", ids["iceberg"])}))
"""


def spark_reads(lake, uri, metadata, ids):
    """Spark 4's reads of `ids` (Delta 4.0's versionAsOf, Iceberg 1.10's snapshot-id, the table by its folder), run
    by --spark's Python (PySpark and delta-spark; the Iceberg runtime comes from Maven the first time). None without it."""
    if not A or not A.spark:
        return None
    r = subprocess.run([A.spark, "-c", SPARK_READS, uri, json.dumps(ids)], capture_output=True, text=True, timeout=900)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip().splitlines()[-1] if r.stderr.strip() else f"exit {r.returncode}")
    return json.loads(r.stdout.strip().splitlines()[-1])


def trino_reads(lake, uri, metadata, ids):
    """Trino's reads of `ids` (--trino: its Docker image), started for this read with an Iceberg catalog on this lake's
    REST door (`FOR VERSION AS OF` a snapshot id), the way Trino reads Pondra's tables. The lake's folder is mounted at
    its own path, as the door names its files. Not Delta: Trino's Delta connector refuses deletion vectors kept inline
    in the log, as ours are (12-19). None without --trino."""
    if not A or not A.trino:
        return None
    catalogs = os.path.join(os.path.dirname(os.path.abspath(lake)), "trino", f"catalog-{os.getpid()}")
    os.makedirs(catalogs, exist_ok=True)
    with open(os.path.join(catalogs, "ice.properties"), "w") as f:
        f.write(f"connector.name=iceberg\niceberg.catalog.type=rest\niceberg.rest-catalog.uri=http://127.0.0.1:{A.port}\n"
                f"iceberg.rest-catalog.security=OAUTH2\niceberg.rest-catalog.oauth2.token={TOKEN}\nfs.hadoop.enabled=true\n")
    name = f"upgrade-check-trino-{os.getpid()}"
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    folder = os.path.dirname(os.path.abspath(lake))
    subprocess.run(["docker", "run", "-d", "--name", name, "--user", "0:0", "--network", "host", "-v", f"{catalogs}:/etc/trino/catalog",
                    "-v", f"{folder}:{folder}", A.trino], check=True, capture_output=True, text=True)
    try:
        logs = lambda: subprocess.run(["docker", "logs", name], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout
        if not until(lambda: "SERVER STARTED" in logs(), 180, 2):
            raise RuntimeError("Trino didn't start in 3 minutes")

        def sql(text):
            r = subprocess.run(["docker", "exec", name, "trino", "--output-format", "JSON", "--execute", text], capture_output=True, text=True, timeout=300)
            if r.returncode != 0:
                raise RuntimeError((r.stderr.strip() or r.stdout.strip()).splitlines()[-1])
            return [json.loads(line) for line in r.stdout.splitlines() if line.startswith("{")]
        return {"iceberg": caught(lambda: {k: sql(f"SELECT id, v FROM ice.\"default\".pub FOR VERSION AS OF BIGINT '{int(k)}'") for k in ids["iceberg"]})}
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def stable_keys(versions):
    """`versions_read`'s answer with its version and snapshot keys as strings, for the JSON."""
    return {k: ({str(i): rows for i, rows in x.items()} if isinstance(x, dict) else x) for k, x in versions.items()}


# ---------------------------------------------------------------- one release's lake

def lake_check(v, old_bin, new_bin, work, port):
    """A lake made by release `v`, opened by this build: {check: ok}, and what differed."""
    checks, info = {}, {}
    lake, ref = os.path.join(work, f"lake-{v}"), os.path.join(work, f"reference-{v}")
    # Made by the release: built, stopped as a scheduler stops it, written by `pondra sql` with no
    # node, opened again, asked, killed.
    n = Node(old_bin, lake, port, work).start()
    build(n, v, work)
    settle(n, v)
    n.stop()
    cli_writes(old_bin, lake, v)
    n = Node(old_bin, lake, port, work).start()
    settle(n, v)
    old, ids = ask(n, v)
    before = versions_read(lake)
    n.stop("kill")
    shutil.copytree(lake, lake + "-as-released")  # (to look at when a check fails)
    # This build, only reading it (no node: `pondra sql`), then serving it.
    read = {}
    for name in ("rows of ev", "rows of kv", "rows of pub", "rows of other.o"):
        r = name[len("rows of "):]
        cols = (", ".join(SYSTEM) + ", *") if ids.get(r) else "*"
        out = cli(new_bin, lake, f"SELECT count(*) AS n FROM (SELECT {cols} FROM {r})")
        read[name] = out.split("\n")[3].strip(" |") if out.count("\n") > 3 else out
    info["pondra sql read it"] = read
    checks["this build reads the lake with no node (pondra sql): every row"] = all(read[k] == str(len(old[k])) for k in read)
    n = Node(new_bin, lake, port, work).start()
    settle(n, v)
    opened, _ = ask(n, v, dict(ids))
    diff = differences(old, opened)
    info["answered differently once opened"] = diff
    looked = {"opened": lookups(n)}
    checks["opened by this build: every answer as the release gave it (rows, their ids and versions, the catalog, users, files)"] = not diff
    opened_versions = versions_read(lake, last=10)
    kept = lambda e: before[e] is None or (isinstance(before[e], dict) and isinstance(opened_versions[e], dict)
                                          and all(k in opened_versions[e] and opened_versions[e][k] == rows for k, rows in before[e].items()))
    read_by = [e for e in before if e != "iceberg_current"]
    checks["other engines read the release's versions by id after the upgrade (Delta version, Iceberg snapshot id): the same rows"] = all(kept(e) for e in read_by)
    if not checks["other engines read the release's versions by id after the upgrade (Delta version, Iceberg snapshot id): the same rows"]:
        info["versions by id"] = {"before": stable_keys(before), "opened": stable_keys(opened_versions)}
    else:
        info["versions by id"] = {k: (len(x) if isinstance(x, dict) else x) for k, x in before.items()}
    # This build writes on: everything it does to its own lakes.
    again = carry_on(n, v)
    checks["a producer's last batch sent again after the upgrade is a duplicate"] = again.get("duplicate") is True
    settle(n, v)
    after, _ = ask(n, v, dict(ids))
    looked["after this build's writes"] = lookups(n)
    unique = {r: n.q(f"SELECT count(*) AS n, count(DISTINCT _row_id) AS d FROM {r}")[0] for r, has in ids.items() if has and "." not in r}
    checks["every row id still unique, old rows' and new ones'"] = all(u["n"] == u["d"] for u in unique.values())
    if not checks["every row id still unique, old rows' and new ones'"]:
        info["row ids"] = {r: u for r, u in unique.items() if u["n"] != u["d"]}
    n.stop("kill")
    n = Node(new_bin, lake, port, work).start()
    settle(n, v)
    again_opened, _ = ask(n, v, dict(ids))
    diff = differences(after, again_opened, columns_of_old=False)
    # (the run log is history: a run's line reaches it at its log's next flush, so one that ended before the kill may show only
    # after it, as a later read would have shown it anyway. After a kill it may hold more lines, never fewer)
    runs = diff.get("rows of pondra.runs")
    if isinstance(runs, dict) and not runs["only before"] and runs["rows"][0] <= runs["rows"][1]:
        info["run log lines that came after the read before the kill"] = runs["rows"][1] - runs["rows"][0]
        del diff["rows of pondra.runs"]
    info["answered differently after a kill"] = diff
    checks["killed and opened again: the same answers"] = not diff
    outside = outside_reads(lake)
    mine = canonical([{"id": r["id"], "v": r["v"]} for r in n.q("SELECT id, v FROM pub")])
    info["other engines"] = {k: ("not installed" if got is None else got == mine) for k, got in outside.items()}
    checks["other engines read the published table's new versions (delta-rs, PyIceberg)"] = all(got is None or got == mine for got in outside.values())
    later = versions_read(lake, last=1, engines=False)
    went_on = {
        "delta": before["delta"] is None or (isinstance(before["delta"], dict) and isinstance(later["delta"], dict)
                                             and max(later["delta"], default=-1) > max(before["delta"], default=-1)),
        "iceberg": before["iceberg"] is None or (isinstance(before["iceberg"], dict) and isinstance(later["iceberg"], dict)
                                                 and later["iceberg_current"] not in before["iceberg"] and later["iceberg_current"] != before["iceberg_current"]),
    }
    checks["…and its new versions continue the ids: Delta's numbers after the release's, an Iceberg snapshot id the release didn't use"] = all(went_on.values())
    if not checks["…and its new versions continue the ids: Delta's numbers after the release's, an Iceberg snapshot id the release didn't use"]:
        info["versions by id after the writes"] = {"before": stable_keys(before), "later": stable_keys(later)}
    n.stop()
    # The same, made by this build from the start.
    r = Node(new_bin, ref, port + 1, work).start()
    build(r, v, work)
    settle(r, v)
    r.stop()
    cli_writes(new_bin, ref, v)
    r = Node(new_bin, ref, port + 1, work).start()
    carry_on(r, v)
    settle(r, v)
    reference, _ = ask(r, v, dict(ids))
    looked["a lake this build made"] = lookups(r)
    r.stop()
    looked = {k: x for k, x in looked.items() if x}
    info["keys looked up otherwise than SQL reads them"] = looked
    checks["a key looked up (GET /lookup, a point query) as SQL reads it"] = not looked
    diff = differences(without_system(reference), without_system(after), columns_of_old=False)
    info["differs from a lake this build made"] = diff
    checks["after this build's writes, every answer as a lake this build made from the start"] = not diff
    return checks, info


def until(what, secs, step=0.5):
    """`what()` once it is true (errors count as not yet), or false after `secs`."""
    deadline = time.time() + secs
    while True:
        try:
            got = what()
        except Exception:
            got = False
        if got or time.time() > deadline:
            return got
        time.sleep(step)


# ---------------------------------------------------------------- the lake's format

LISTS = 6  # every table's columns kept as one list (`format::LISTS`): an older lake moves there by itself
BOUNDS = 8  # files' ranges kept typed (`format::BOUNDS`): an older lake moves there by itself while a node knows no more than 16
TOLD = 20  # how each version changed its table and whose it is, in its record (`format::TOLD`, with each file's commits, `format::STAMPS`, 17): an older lake moves there by itself once every node knows it
ZONES = 36  # a session's time zone on its slices and its settings on its changes (`format::ZONES`): a new lake starts there, an older one moves there by itself once every node knows it
JOB_IDS = 27  # a view's positions keyed by its id (`format::JOB_IDS`): a view made moves a lake there
ENFORCED = 37  # a FOREIGN KEY Pondra enforces (`format::ENFORCED`): one made moves a lake there
PACKED = 38  # a logged batch's numbers packed as distances (`format::PACKED`): a new lake starts there, an older one moves there by itself once every node knows it
APPROVAL = 39  # a database's approval, a plan that waits for an APPROVE holder (`format::APPROVAL`): moves only by `require`, when one is first set
FENCED = 40  # a task's fence, what a project with [project] schemas may change (`format::FENCED`): moves only by `require`, when such a task is first made
HELD_FEEDS = 41  # a topic's view held still (`format::HELD_FEEDS`): moves only by `require`, when one is first suspended, or a database with one is cloned
COMPUTED_KEYS = 42  # a UNIQUE over expressions, or for some of its rows (`format::COMPUTED_KEYS`): moves only by `require`, when one is first made
FORMAT = COMPUTED_KEYS  # this build's format (`format::FORMAT`; 7: a view of averages keeps its query's own state, `fvar::PARTS_FORMAT`; 9: a file's partition spec, which a lake moves to only when a table's spec changes; 10: a table's files in another format than Parquet, only when a table names one; 11: a keyed table's history files, only when one keeps its past; 12: what a table, a view or a schema means, only when one is said, `format::MEANING`; 13: a view that moves on a schedule or after tasks, only when one is made, `format::MOVES`; 14: an EMIT FINAL view's sliding window, only when one is made, `format::WINDOWS`; 15: a suspended view, only when one is, `format::SUSPENDED`; 16: a GROUP BY view's markers, only when a change reworks a view, `format::RESETS`; 17: each file's commits, `format::STAMPS`, by itself; 18: a materialized view kept by key, only when one is made, `format::KEYED`; 19: a table's EXPECT or ON VIOLATION DROP ROW check, only when one is made, `format::RULES`; 20: how each version changed its table, `format::TOLD`, by itself; 21: a table's whole-table rule, only when one is made, `format::WHOLE_RULES`; 22: a table's FOREIGN KEY checked on writes, only when one is made, `format::LINKS`; 23: a view kept by key that a rename carries with changes still to run, only when one is, `format::RENAMED`; 24: a table that takes a name after it was made, only when one does, `format::NAMED`; 25: a keyed table that views kept from each change follow, only when one is made, `format::TAKEN_BACK`; 26: what a table's columns were filled from, only when a write first feeds one, `format::FED`; 27: a view's positions keyed by its id, only when one is made or a view made before is renamed, `format::JOB_IDS`; 28: a GROUP BY over joins kept by key, only when one is made, `format::JOINED_KEYS`; 29: a table another format keeps, or a default naming one, only when one is made or stored, `format::OWN_TABLES`; 30: an own table's INSERT in a transaction, only when one is, `format::OWN_TXNS`; 31: a registered table's folder its DROP handed back, only when one is, `format::RELEASED`; 32: each entry's lasting id, minted only from it, `format::OBJECT_IDS`, by itself; 33: a view keeping a distinct count's sketch, only when one is made, `format::SKETCHES`; 34: who made a commit's rows, on a follower's requests, `format::AUTHORS`, by itself; 35: a view keeping a percentile's sketch, only when one is made, `format::QUANTILES`; 36: a session's time zone on its slices, its settings on its changes, `format::ZONES`, by itself; 37: a FOREIGN KEY Pondra enforces, only when one is made, `format::ENFORCED`)


def format_check(new_bin, work, port, old=None):
    """The lake's format (ADR-039), this build posing as a later one for a node (PONDRA_TEST_FORMAT=FORMAT + 1:
    this build's format plus one); and the writes that need formats 2 to 5 (ADR-055, ADR-058, ADR-074)
    against `old`, the last release that knows none of them (version, binary), this build posing as one that knows only format 5
    (so the lake doesn't move on to its column lists by itself)."""
    checks, info = {}, {}
    unsealed = {"PONDRA_SECRET_KEY": ""}  # (no shared master key: the lake's keys stay in the clear, so the format moves only for what this check asks)
    lake, later = os.path.join(work, "format-lake"), {"PONDRA_TEST_FORMAT": str(FORMAT + 1), **unsealed}
    fmt = lambda n: n.get("/stats", timeout=5)["format"]
    first = Node(new_bin, lake, port, work, env=unsealed, token=False).start()  # makes the lake
    checks[f"a lake this build makes starts where every node reads a logged batch's packed numbers (format {PACKED}, with the formats before it)"] = until(lambda: fmt(first) == PACKED, 3, step=0.1)
    first.q("CREATE TABLE t (x INT)")
    first.q("INSERT INTO t VALUES (1), (2)")
    first.q("CREATE TABLE s (k VARCHAR, x INT)")
    first.q("INSERT INTO s VALUES ('a', 1), ('a', 2)")
    first.q("CREATE MATERIALIZED VIEW means AS SELECT k, avg(x) AS m FROM s GROUP BY k")  # (grouped: a view of one row keeps its query otherwise)
    checks["…and a view of averages keeps its query's own state there (format 7's), its positions by its id (format 27's)"] = \
        until(lambda: fmt(first) == PACKED, 3, step=0.1) and until(lambda: first.q("SELECT m FROM means") == [{"m": 1.5}], 10)
    first.stop()
    a = Node(new_bin, lake, port, work, env=later, token=False).start()  # leads, and knows format 23 (this build's, plus one)
    b = Node(new_bin, lake, port + 1, work, env=unsealed, token=False).start()  # follows, and knows format 22 (this build's)
    time.sleep(22)  # (the leader's first two looks: it must not go past what the follower knows)
    info["with a node of each"] = {"leader's": fmt(a), "follower's": fmt(b), "releases": a.get("/stats")["releases"]}
    # (at `PACKED`, where it started and every node knows; the leader's FORMAT + 1 waits for the follower to go)
    checks["a lake moves on only to the newest format every node knows"] = fmt(a) == PACKED and fmt(b) == PACKED
    checks["…and reads as it did"] = all(z.q("SELECT count(*) AS n FROM t") == [{"n": 2}] and z.q("SELECT m FROM means") == [{"m": 1.5}] for z in (a, b))
    b.stop()
    checks["…and on again once the node that didn't know the next one has gone"] = until(lambda: fmt(a) == FORMAT + 1, 40)
    refused = lambda x, n=FORMAT + 1: x.p.poll() not in (None, 0) and f"format {n}" in x.said() and "run Pondra" in x.said()
    b = Node(new_bin, lake, port + 1, work, env=unsealed, token=False)
    try:  # a node that doesn't know the lake's format: at once, or as soon as its view holds the format
        b.start()
        b.p.wait(20)
    except (Failed, subprocess.TimeoutExpired):
        pass
    info[f"a follower that knows format {FORMAT} said"] = b.said()[-300:]
    checks["a node that doesn't know the lake's format refuses it, saying which release it needs"] = refused(b)
    b.stop("kill")
    code, said = cli(new_bin, lake, "SELECT count(*) AS n FROM t", ok=False)
    checks["…and so does pondra sql"] = code != 0 and f"format {FORMAT + 1}" in said
    a.stop()
    t0 = time.time()
    b = Node(new_bin, lake, port + 1, work, env=unsealed, token=False)
    try:  # (nobody leads: it would, and must give the term back)
        b.start()
    except Failed:
        pass
    b.stop("kill")
    t1 = time.time()
    a = Node(new_bin, lake, port, work, env=later, token=False).start()
    info["seconds"] = {f"a node of format {FORMAT} refused to lead it": round(t1 - t0, 1), f"then one of format {FORMAT + 1} led it": round(time.time() - t1, 1)}
    checks["…without holding on to the leader's term: the next node leads at once"] = refused(b) and time.time() - t1 < 10
    checks["the lake reads as it did"] = a.q("SELECT count(*) AS n FROM t") == [{"n": 2}]
    a.stop()
    if old:  # format 2's first need, a view that works its answers out as it is read (ADR-055); format 3's, the lake's own keys sealed; 4's, a grant on another database (ADR-058); 5's, an identity provider (ADR-074)
        v, old_bin = old
        lake, five = os.path.join(work, "format-views-lake"), {"PONDRA_TEST_FORMAT": "5"}  # (posing as a build of format 5: no column lists by themselves)
        n = Node(new_bin, lake, port, work, env={**unsealed, **five}, token=False).start()
        n.q("CREATE TABLE s (k VARCHAR, x DOUBLE)")
        n.q("CREATE MATERIALIZED VIEW totals AS SELECT k, sum(x) AS t FROM s GROUP BY k")
        plain = fmt(n)
        n.q("CREATE MATERIALIZED VIEW means AS SELECT k, avg(x) AS m FROM s GROUP BY k")
        means = fmt(n)
        n.stop()
        n = Node(new_bin, lake, port, work, env=five).start()  # (now with a master key every node shares: its leader seals the lake's own keys)
        sealed = until(lambda: fmt(n) == 3 and n.get("/stats", timeout=5)["keys"] == "sealed", 40)
        keys = fmt(n)
        n.q(f"ATTACH '{os.path.join(work, 'format-other-lake')}' AS other")
        n.q("CREATE USER brancher")
        n.q("GRANT CLONE ON DATABASE other TO brancher")
        info["formats"] = {"a view of sums": plain, "a view of averages": means, "the lake's own keys sealed": keys, "a grant on another database": fmt(n)}
        import fake_idp  # (the provider's stand-in: its keys and tokens are real, as the node checks them)
        idp = fake_idp.start(0)
        try:
            n.q(f"CREATE IDENTITY PROVIDER idp (ISSUER '{idp.issuer}', CLIENT_ID 'pondra')")
        finally:
            fake_idp.stop(idp)
        info["formats"]["an identity provider"] = fmt(n)
        n.stop()
        o = Node(old_bin, lake, port, work, env=unsealed, token=False)
        try:
            o.start()
            o.p.wait(20)
        except (Failed, subprocess.TimeoutExpired):
            pass
        info[f"Pondra {v} said"] = o.said()[-300:]
        checks[f"a view of averages moves the lake to format 2 (one of sums doesn't); its own keys sealed by a master key every node shares, to 3; a grant on another database, to 4; an identity provider, to 5; and Pondra {v} then refuses it by name"] = (
            plain == 1 and means == 2 and bool(sealed) and keys == 3 and info["formats"]["a grant on another database"] == 4
            and info["formats"]["an identity provider"] == 5 and refused(o, 5))
        o.stop("kill")
    return checks, info


def guests_check(new_bin, work, port):
    """`pondra sql` writing on a lake no node serves, which it leads alone (ADR-039): a lake made before never moves to this
    build's column lists (format 6) by it, in a local folder or in a bucket (with --s3), since a node of the release before
    may serve it again (11-07 audit L2: one `pondra sql` raised a folder for good, and a 0.80 server was refused it). Such a
    lake moves on only by its server's leader. Each lake is made at format 5 (a build posing as one before the column
    lists); a node of format 5 then serves it again. A folder lake `pondra sql` makes starts at format 8, as a node's does,
    and a node of format 5 is refused it by name."""
    checks, info = {}, {}
    five = {"PONDRA_TEST_FORMAT": "5", "PONDRA_SECRET_KEY": ""}
    fmt = lambda n: n.get("/stats", timeout=5)["format"]
    lakes = {"folder": os.path.join(work, "guests-lake")}
    if A.s3:
        lakes["bucket"] = f"s3://{os.environ['PONDRA_BUCKET']}/guests-{os.getpid()}-{int(time.time())}"
    for where, lake in lakes.items():
        n = Node(new_bin, lake, port, work, env=five, token=False).start()
        n.q("CREATE TABLE t (x INT NOT NULL, y VARCHAR DEFAULT 'a')")
        n.q("INSERT INTO t (x) VALUES (1)")
        made = fmt(n)
        n.stop()
        cli(new_bin, lake, "INSERT INTO t (x) VALUES (2)")
        o = Node(new_bin, lake, port, work, env=five, token=False)
        try:  # (a node of format 5: it serves a lake still at 5, and refuses one at 6 by name)
            o.start()
            got = {"format": fmt(o), "rows": o.q("SELECT x, y FROM t ORDER BY x")}
        except Failed:
            got = {"refused": o.said()[-300:]}
        o.stop("kill")
        info[where] = {"made at": made, "then": got}
        kept = made < LISTS and got.get("format") == made and got.get("rows") == [{"x": 1, "y": "a"}, {"x": 2, "y": "a"}]
        if where == "folder":
            checks["pondra sql writing alone never moves a folder's lake made before to its tables' column lists (format 6): it stays at format 5, and a node of format 5 still serves it"] = kept
        else:
            checks["…nor a lake in a bucket, whose cluster's followers it can't hear"] = kept
            gone(lake)
    # A folder lake `pondra sql` makes: no release before has read it, so it starts at this build's format, as a node's does.
    fresh = os.path.join(work, "guests-fresh")
    same_keys = {**os.environ, **{k: v for k, v in five.items() if k != "PONDRA_TEST_FORMAT"}}  # (this build's format, the keys the node below has)
    made_fresh = subprocess.run([new_bin, "sql", "--dir", fresh, "CREATE TABLE t (x INT)"], capture_output=True, text=True, timeout=300, env=same_keys)
    o = Node(new_bin, fresh, port, work, env=five, token=False)
    try:
        o.start()
        got = {"format": fmt(o)}
    except Failed:
        got = {"refused": o.said()[-300:]}
    o.stop("kill")
    info["made by pondra sql"] = {"exit": made_fresh.returncode, **got}
    checks[f"…and a folder lake pondra sql makes starts at format {PACKED}: a node of format 5 is refused it by name"] = \
        made_fresh.returncode == 0 and f"format {PACKED}" in got.get("refused", "") and "run Pondra" in got.get("refused", "")
    # A RESTORE by this build into a new folder, of a backup a node of format 5 took: the new place is led for the moment by
    # `pondra lead`, which doesn't raise it, so its entries are written in format 5's shape under the backup's own mark (below
    # 6), and a node of format 5 serves it with the same rows (going back to 0.80 after a restore by main).
    src, bk, back = (os.path.join(work, f"guests-{w}") for w in ("backed", "backup", "restored"))
    n = Node(new_bin, src, port, work, env=five, token=False).start()
    n.q("CREATE TABLE t (x INT NOT NULL, y VARCHAR DEFAULT 'a')")
    n.q("INSERT INTO t (x) VALUES (1)")
    n.q(f"BACKUP DATABASE TO '{bk}'")
    n.stop()
    env = {**os.environ, **{k: v for k, v in five.items() if k != "PONDRA_TEST_FORMAT"}}  # (this build's format, the same keys)
    r = subprocess.run([new_bin, "restore", bk, back], capture_output=True, text=True, timeout=300, env=env)
    o = Node(new_bin, back, port, work, env=five, token=False)
    try:
        o.start()
        got = {"format": fmt(o), "rows": o.q("SELECT x, y FROM t ORDER BY x")}
    except Failed:
        got = {"refused": o.said()[-300:]}
    o.stop("kill")
    info["restored"] = {"restore": [r.returncode, (r.stdout + r.stderr)[-300:]], "then": got}
    checks["a RESTORE by this build of a backup at format 5 is written in format 5's shape under the backup's mark: a node of format 5 serves it, the same rows"] = \
        r.returncode == 0 and got.get("format", LISTS) < LISTS and got.get("rows") == [{"x": 1, "y": "a"}]
    return checks, info


# ---------------------------------------------------------------- stopping

class Load:
    """Producers writing without a pause, each batch once (a producer's sequence, retried on any
    live node until acknowledged), and readers asking the nodes whether each producer's batches are
    a prefix with no gaps. `nodes`: the live nodes, a list changed in place as they come and go."""

    def __init__(self, nodes, table, producers=4, readers=2, size=20, rate=None, acked=None):
        self.nodes, self.table, self.size, self.rate = nodes, table, size, rate  # (rate: a producer's batches a second; None: flat out)
        # (acked: each producer's last acknowledged batch so far, to go on from: a soak's next leg)
        self.stop_, self.acked, self.torn, self.reads = threading.Event(), collections.defaultdict(int, acked or {}), [], [0]
        self.seg = 0  # (the newest acknowledged batch's segment: `finish` reads after it)
        self.waits = collections.deque(maxlen=500_000)  # (wait, sent at): the recent ones
        self.sending = {}  # producer -> when its batch still waiting was first sent
        # (each batch that waited over a second: when, and each try's node, start, length and answer, so a failed bound
        # says where the wait went: `stalls`; `trying`: each producer's batch still waiting, its seq and tries so far)
        self.slow, self.trying = collections.deque(maxlen=50), {}
        self.threads = [threading.Thread(target=self.write, args=(f"p{i}",), daemon=True) for i in range(producers)]
        self.threads += [threading.Thread(target=self.read, daemon=True) for _ in range(readers)]

    def start(self):
        [t.start() for t in self.threads]
        return self

    def write(self, producer):
        seq = self.acked[producer]
        while not self.stop_.is_set():
            seq += 1
            body = "".join(json.dumps({"producer": producer, "seq": seq, "i": i}) + "\n" for i in range(self.size))
            t0 = self.sending[producer] = time.time()
            tries, sent = [], f"POST /append/{self.table}?producer={producer}&seq={seq} {body}: "  # (`Failed` names what was sent first)
            self.trying[producer] = (seq, tries)
            while True:
                n, a0 = random.choice(self.nodes), time.time()
                try:
                    ack = n.call("POST", f"/append/{self.table}?producer={producer}&seq={seq}", body, timeout=20)
                    self.seg = max(self.seg, ack.get("seg", 0) if isinstance(ack, dict) else 0)
                    tries.append((n.port, a0, time.time() - a0, "ok"))
                    break
                except Exception as e:
                    tries.append((n.port, a0, time.time() - a0, str(e).removeprefix(sent)[:160]))
                    time.sleep(0.1)
            self.waits.append((time.time() - t0, t0))
            if self.waits[-1][0] > 1:
                self.slow.append((self.waits[-1][0], t0, producer, seq, tries))
            del self.sending[producer]
            self.acked[producer] = seq
            if self.rate:
                time.sleep(max(0.0, t0 + 1 / self.rate - time.time()))

    def read(self):
        q = f"SELECT producer, count(*) AS n, count(DISTINCT seq) AS d, max(seq) AS mx FROM {self.table} GROUP BY producer"
        while not self.stop_.is_set():
            try:
                for r in random.choice(self.nodes).q(q):
                    if (r["n"] != r["mx"] * self.size or r["d"] != r["mx"]) and len(self.torn) < 100:
                        self.torn.append(r)
                self.reads[0] += 1
            except Exception:
                pass  # (a node stopping, or starting)
            time.sleep(0.05)

    def finish(self, node):
        """Stop; then what `node` holds against what was acknowledged, read once it has seen the newest acknowledged batch
        (`?after=`, read-your-writes: ADR-004). A plain read on a follower may not have the last few batches yet: on
        12-05 one read 5 of 21,058 short, each producer's whole run there, no gap, and failed as "lost"."""
        self.stop_.set()
        [t.join(30) for t in self.threads]
        held = {r["producer"]: r for r in node.read_after(f"SELECT producer, count(*) AS n, count(DISTINCT seq) AS d, max(seq) AS mx FROM {self.table} GROUP BY producer", self.seg)}
        wrong = {p: held.get(p) for p, seq in self.acked.items() if not held.get(p) or held[p]["d"] != held[p]["mx"] or held[p]["n"] != held[p]["mx"] * self.size or held[p]["mx"] < seq}
        return {"batches acknowledged": sum(self.acked.values()), "lost or twice": wrong, "torn reads": self.torn[:5], "reads": self.reads[0]}

    def longest(self, since, until_=None):
        """The longest a batch waited for its acknowledgement from `since` on (s): each batch sent by `until_` and
        answered after `since`, its wait counted from `since` at the earliest. A batch still waiting counts with its
        wait so far: a stall that outlasts the question is still a stall. (A batch sent before `since` counts too: a
        producer sends its next batch only once its last is answered, so when each one's batch in flight was sent
        before `since`, leaving those out read a stall of seconds as none, #923's 0.56 s.)"""
        now, sent = time.time(), list(self.sending.values())
        w = [t0 + d - max(t0, since) for d, t0 in list(self.waits) if t0 + d >= since and (until_ is None or t0 <= until_)]
        w += [now - max(t0, since) for t0 in sent if until_ is None or t0 <= until_]
        return round(max(w, default=0), 2)

    def stalls(self, since, most=3):
        """The longest of the batches that waited over a second and were answered after `since`, times in seconds from
        `since`: when each was sent, how long it waited, and its tries, those in a row to one node with one answer as
        one: [the node's port, when the first began, when the last ended, how many, the answer]. A batch still waiting
        counts with its wait so far, as in `longest`."""
        def runs(tries):
            out = []
            for port, a0, took, said in tries:
                if out and out[-1][0] == port and out[-1][4] == said:
                    out[-1][2], out[-1][3] = round(a0 + took - since, 2), out[-1][3] + 1
                else:
                    out.append([port, round(a0 - since, 2), round(a0 + took - since, 2), 1, said])
            return out
        now, waiting = time.time(), [(p, *self.trying.get(p, (None, []))) for p in list(self.sending)]
        waiting = [(now - t0, t0, p, q, list(tries)) for p, q, tries in waiting if (t0 := self.sending.get(p)) and now - t0 > 1]
        slow = sorted([s for s in list(self.slow) if s[1] + s[0] >= since] + waiting, key=lambda s: -s[0])[:most]
        return [{"producer": p, "seq": q, "sent": round(t0 - since, 2), "waited": round(w, 2), "tries": runs(tries)} for w, t0, p, q, tries in slow]

    def waiting(self, since, until_=None):
        """Whether a batch sent from `since` on (to `until_`) still waits for its acknowledgement."""
        return any(t0 >= since and (until_ is None or t0 <= until_) for t0 in list(self.sending.values()))


def drain_check(new_bin, work, port):
    """A node told to stop drains first (ADR-039, `drain.rs`); a leader then steps down."""
    checks, info = {}, {}
    pg_port, flight_port = port + 50, port + 51
    n = Node(new_bin, os.path.join(work, "drain-lake"), port, work, "--pg", f"127.0.0.1:{pg_port}", "--flight", f"127.0.0.1:{flight_port}").start()
    checks["/healthz and /ready answer 200, without a token"] = n.plain("GET", "/healthz")[0] == 200 and n.plain("GET", "/ready")[0] == 200
    # A query that takes a few seconds here (each size its own: no remembered answer).
    long = lambda rows: f"SELECT sum(value % 7) AS s FROM range(0, {rows})"
    def timed(rows):
        t0 = time.time()
        n.q(long(rows))
        return time.time() - t0

    rows = 20_000_000
    for _ in range(8):
        # (the faster of two runs: one that stalled alone sized the query too small to be running still when the
        # node was told to stop, and the node, with nothing in flight, stopped before it was asked anything)
        secs = min(timed(rows), timed(rows + 1))
        if secs > 2:
            break
        rows = int(rows * min(10, 3 / max(secs, 0.05)))
    rows += 2
    info["a query of"] = {"rows": rows, "seconds": round(secs, 1)}
    got = {}

    def ask(rows):
        try:
            got["rows"] = n.q(long(rows))
        except Exception as e:
            got["error"] = str(e)[:300]
        got["at"] = time.time()

    # Each door's connection is open, and has been answered, before the node is told to stop: a node that drains takes no
    # new statement on any of them (ADR-077 part 2: the old node beside a claimer, whose catalog no longer moves, must
    # never answer one stale), while the statement it runs goes on to its end.
    n.q("CREATE TABLE copied (v BIGINT)")
    def http_said(name, sql):  # (the status a statement in the HTTP session `name` gets: 200 answered, else its code: ADR-079)
        req = urllib.request.Request(f"http://127.0.0.1:{port}/sql", data=sql.encode(), method="POST",
                                     headers={"Authorization": f"Bearer {TOKEN}", "x-pondra-owner": OWNER, "x-pondra-session": name})
        try:
            urllib.request.urlopen(req, timeout=120).read()
            return 200
        except urllib.error.HTTPError as e:
            return e.code
    http_work, http_idle = "drain-http-work", "drain-http-idle"
    try:
        import psycopg
        pg = psycopg.connect(host="127.0.0.1", port=pg_port, user="admin", password=TOKEN, dbname="pondra", autocommit=True)
        pg.execute("SELECT 1").fetchall()
        pg.execute("SELECT %s::bigint AS v", (1,), prepare=True).fetchall()  # (extended, and prepared on the node: run again below)
        # Two transactions of their own (ADR-079): one at work when the stop came, one left idle, its last statement a second
        # or more before it. Two more over HTTP, in sessions named by `x-pondra-session` (piece B), made the same way below.
        pg_work, pg_idle = (psycopg.connect(host="127.0.0.1", port=pg_port, user="admin", password=TOKEN, dbname="pondra", autocommit=False) for _ in range(2))
        pg_idle.execute("INSERT INTO copied VALUES (20)")
        http_before = {"idle": [http_said(http_idle, "BEGIN"), http_said(http_idle, "INSERT INTO copied VALUES (40)")]}  # (the HTTP one left idle)
        t_idle = time.time()
    except ImportError:
        pg = None
    try:
        import pyarrow as pa, pyarrow.flight as fl
        flight = fl.FlightClient(f"grpc://127.0.0.1:{flight_port}")
        signed = fl.FlightCallOptions(headers=[(b"authorization", f"Bearer {TOKEN}".encode())])
        flight.do_get(fl.Ticket(json.dumps({"sql": "SELECT 1 AS one"})), options=signed).read_all()
    except ImportError:
        flight = None
    kept = http.client.HTTPConnection("127.0.0.1", port, timeout=30)  # (kept alive: its second request comes on it)
    kept.request("POST", "/sql", body="SELECT 1 AS one", headers={"authorization": f"Bearer {TOKEN}"})
    kept_first = kept.getresponse()
    kept_first.read()
    def pg_said(call):  # (the statement's answer, or its SQLSTATE)
        try:
            call()
            return "answered"
        except psycopg.Error as e:
            return e.sqlstate
    time.sleep(max(0, 1.2 - (time.time() - t_idle)) if pg else 0)  # (the idle one's last statement is a second or more old when the stop comes)
    th = threading.Thread(target=ask, args=(rows,))
    th.start()
    time.sleep(0.5)
    if pg:
        pg_work.execute("INSERT INTO copied VALUES (10)")  # (at work when the stop comes: its last statement is under a second old)
        http_before["work"] = [http_said(http_work, "BEGIN"), http_said(http_work, "INSERT INTO copied VALUES (30)")]  # (the HTTP one at work)
    n.p.send_signal(signal.SIGTERM)
    time.sleep(0.2)
    work_said, idle_said, tw = [], None, None
    http_work_said, http_idle_said, thh = [], None, None
    if pg:
        def at_work(query=th):  # (its statements taken while the query still runs, then its COMMIT: the stop waits for it)
            work_said.append(pg_said(lambda: pg_work.execute("INSERT INTO copied VALUES (11)")))
            while query.is_alive():
                work_said.append(pg_said(lambda: pg_work.execute("SELECT 1").fetchall()))
                time.sleep(0.3)
            time.sleep(0.3)
            work_said.append(pg_said(lambda: pg_work.commit()))
        tw = threading.Thread(target=at_work)
        tw.start()
        def at_work_http(query=th):  # (the HTTP session's, in a thread of its own: as the Postgres one's, its COMMIT after its last statement)
            http_work_said.append(http_said(http_work, "INSERT INTO copied VALUES (31)"))
            while query.is_alive():
                http_work_said.append(http_said(http_work, "SELECT 1"))
                time.sleep(0.3)
            time.sleep(0.3)
            http_work_said.append(http_said(http_work, "COMMIT"))
        thh = threading.Thread(target=at_work_http)
        thh.start()
        idle_said = pg_said(lambda: pg_idle.execute("INSERT INTO copied VALUES (21)"))  # (left idle: refused, and rolled back)
        http_idle_said = http_said(http_idle, "INSERT INTO copied VALUES (41)")  # (the HTTP one left idle: 503, rolled back)
    ready, health, new = n.plain("GET", "/ready"), n.plain("GET", "/healthz"), n.plain("POST", "/sql", "SELECT 1")
    kept.request("POST", "/sql", body="SELECT 2 AS two", headers={"authorization": f"Bearer {TOKEN}"})
    kept_then = kept.getresponse()
    kept_then = (kept_then.status, kept_then.read().decode(errors="replace"))
    kept.close()
    info["HTTP while stopping, on a connection kept alive"] = {"before": kept_first.status, "then": [kept_then[0], kept_then[1][:80]]}
    if flight:
        def flown(call):  # (the node's own refusal names it; a node already gone would be refused by the socket)
            try:
                call()
                return "answered"
            except Exception as e:
                return "stopping" if "this node is stopping" in str(e) else str(e)[:120]
        def put():
            w, r = flight.do_put(fl.FlightDescriptor.for_path("copied"), pa.schema([("v", pa.int64())]), options=signed)
            w.write_table(pa.table({"v": [1]}))
            w.close()
        url = b"type.googleapis.com/arrow.flight.protocol.sql.ActionBeginTransactionRequest"
        begin = bytes([0x0A, len(url)]) + url + b"\x12\x00"  # (an Any: its type, and an empty ActionBeginTransactionRequest)
        calls = {
            "DoGet": flown(lambda: flight.do_get(fl.Ticket(json.dumps({"sql": "SELECT 2 AS two"})), options=signed).read_all()),
            "GetFlightInfo": flown(lambda: flight.get_flight_info(fl.FlightDescriptor.for_command(json.dumps({"sql": "SELECT 3 AS three"})), options=signed)),
            "DoAction": flown(lambda: list(flight.do_action(fl.Action("BeginTransaction", begin), options=signed))),
            "DoPut": flown(put),
        }
        flight.close()
        info["Flight while stopping, on a connection open before"] = calls
        checks["…each Flight call on a connection open before (DoGet, GetFlightInfo, DoAction, DoPut) is answered 57P01, \"this node is stopping\""] = \
            all(v == "stopping" for v in calls.values())
    else:
        info["Flight while stopping"] = "not checked: pip install pyarrow"
    if pg:
        def copy_in():
            with pg.cursor().copy("COPY copied FROM STDIN") as c:
                c.write_row((1,))
        said = pg_said(lambda: pg.execute("SELECT 1").fetchall())
        ways = {"extended, prepared before": pg_said(lambda: pg.execute("SELECT %s::bigint AS v", (2,), prepare=True).fetchall()),
                "extended, new": pg_said(lambda: pg.execute("SELECT %s::bigint + 1 AS v", (2,)).fetchall()),
                "COPY FROM STDIN": pg_said(copy_in)}
        info["Postgres while stopping, on a connection open before"] = ways
        checks["…and so is a statement sent by the extended protocol (prepared before, or new) and a COPY FROM STDIN (57P01)"] = all(v == "57P01" for v in ways.values())
        try:
            psycopg.connect(host="127.0.0.1", port=pg_port, user="admin", password=TOKEN, dbname="pondra", connect_timeout=5).close()
            again = "connected"
        except psycopg.Error:
            again = "refused"
        info["Postgres while stopping"] = {"a statement on a connection open before": said, "a new connection": again}
        checks["…a statement on a Postgres connection open before is answered 57P01, a new connection refused"] = said == "57P01" and again == "refused"
    else:
        info["Postgres while stopping"] = "not checked: pip install psycopg"
    info["the query still running once every door was asked"] = th.is_alive()  # (if not, a door's refusal may be its socket's: see above)
    th.join()
    if tw:
        tw.join()
        thh.join()
        for c in (pg_work, pg_idle):
            c.close()
        http_work_all = http_before["work"] + http_work_said
        checks["…a transaction at work when it was told to stop ends (its statements answered, its COMMIT committed); one left idle is answered 57P01 and rolled back"] = (
            len(work_said) > 2 and all(v == "answered" for v in work_said) and idle_said == "57P01")
        info["a transaction at work, told to stop"] = {"its statements and COMMIT": work_said, "one left idle": idle_said}
        checks["…over HTTP too (x-pondra-session): a transaction at work ends (every statement 200, its COMMIT too), one left idle is answered 503 and rolled back"] = (
            len(http_work_said) > 2 and all(v == 200 for v in http_work_all) and http_before["idle"] == [200, 200] and http_idle_said == 503)
        info["a transaction at work over HTTP, told to stop"] = {"its statements and COMMIT": http_work_all, "one left idle": http_idle_said}
    n.p.wait(60)
    said = {k.lower(): v for k, v in new[1].items()}
    info["while stopping"] = {"/ready": ready[0], "/healthz": health[0], "a new query": [new[0], new[2][:80], said.get("retry-after"), said.get("x-pondra-sqlstate")]}
    checks["told to stop, a node isn't ready, and turns new requests away to be retried (503, Retry-After, 57P01)"] = ready[0] == 503 and health[0] == 200 and new[0] == 503 and "retry-after" in said and said.get("x-pondra-sqlstate") == "57P01"
    checks["…a request on an HTTP connection kept alive from before too (503), never answered"] = (
        kept_first.status == 200 and kept_then[0] == 503 and "this node is stopping" in kept_then[1])
    want = (rows // 7) * 21 + sum(range(rows % 7))
    checks["…finishes the requests it has first"] = got.get("rows") == [{"s": want}]
    info["the query running"] = {k: v for k, v in got.items() if k != "at"}
    checks["…and then stops (exit 0)"] = n.p.returncode == 0 and time.time() - got["at"] < 5
    n = Node(new_bin, os.path.join(work, "drain-lake"), port, work, env={"PONDRA_DRAIN_SECS": "1"}).start()
    if pg:
        kept_rows = n.q("SELECT v FROM copied WHERE v >= 10 ORDER BY v")
        info["rows of copied from 10 on, after the stop"] = kept_rows
        checks["…its COMMIT's rows are in the table (10, 11, and over HTTP 30 and 31), the idle transactions' are not (20, 21, 40 and 41)"] = kept_rows == [{"v": 10}, {"v": 11}, {"v": 30}, {"v": 31}]
    th = threading.Thread(target=ask, args=(rows * 4,))
    th.start()
    time.sleep(0.5)
    t0 = time.time()
    n.p.send_signal(signal.SIGTERM)
    n.p.wait(60)
    took = time.time() - t0
    th.join()
    info["seconds to stop with PONDRA_DRAIN_SECS=1 and a longer query"] = round(took, 1)
    checks["…but for PONDRA_DRAIN_SECS at most"] = took < 4
    # An answer sent in pieces when its node is told to stop is sent whole, then the node stops. Two shapes: a plan's
    # pieces (`statement::sql`'s handed answer), and an answer collected whole before it is sent (`?catalog=postgres` with
    # a `pg_` name: `statement::answer`, `query::hand_out`).
    N = 1_250_000  # (about 40 MB of JSON)
    piecewise = {
        "/sql": ("value", f"SELECT value, 'x' || value AS s FROM range(0, {N})"),
        "/sql?catalog=postgres": ("pg_value", f"SELECT value AS pg_value, 'x' || value AS s FROM range(0, {N})"),
    }
    for path, (col, sql) in piecewise.items():
        got_pieces = piecewise_stop(new_bin, work, port, path, sql, col, N)
        info[f"an answer in pieces, told to stop ({path})"] = got_pieces
        if path == "/sql":
            checks["…an answer being sent in pieces when it is told to stop is sent whole, then it stops (exit 0)"] = got_pieces["whole"] and got_pieces["exit"] == 0
        else:
            checks["…and one collected whole, then sent in pieces (?catalog=postgres), likewise"] = got_pieces["whole"] and got_pieces["exit"] == 0
    pg_checks, pg_info = pg_piecewise_stop(new_bin, work, port)
    checks.update(pg_checks)
    info.update(pg_info)
    # A leader stopped under load hands over at once; killed, its followers wait out the lease. They
    # are on other machines: each node has a temporary folder of its own, where its terms' lock files
    # are (invariant 370), so none sees another's lock let go. On one machine a killed leader's lock is
    # let go at once, and its follower leads at once (recorded below).
    lake = f"s3://{os.environ['PONDRA_BUCKET']}/drain-{os.getpid()}-{int(time.time())}" if A.s3 else os.path.join(work, "drain-cluster")
    info["the cluster's lake"] = lake
    machine = lambda name: os.makedirs(os.path.join(work, name), exist_ok=True) or {"TMPDIR": os.path.join(work, name)}
    nodes = [Node(new_bin, lake, port + i, work, env=machine(f"tmp-{i}")).start() for i in range(3)]
    nodes[0].post("/tables/ev2", json.dumps([["producer", "Utf8"], ["seq", "Int64"], ["i", "Int64"]]))
    until(lambda: all(x.q("SELECT count(*) AS n FROM ev2") for x in nodes), 20)
    live = list(nodes)
    load = Load(live, "ev2").start()
    stalls, exited = {}, None
    for how in ("term", "kill"):
        time.sleep(4)
        leader = next(x for x in live if x.get("/stats")["role"] == "leader")
        t0 = time.time()
        live.remove(leader)
        leader.stop(how)
        exited = exited or round(time.time() - t0, 2)
        until(lambda: any(x.get("/stats", timeout=2)["role"] == "leader" for x in live), 60)
        time.sleep(3)
        stalls["stopped (SIGTERM)" if how == "term" else "killed (kill -9)"] = load.longest(t0 - 0.5)
        live.append(leader.start())  # (it rejoins as a follower)
    time.sleep(3)
    result = load.finish(live[0])
    info["a leader stopped under load"] = {"longest wait for an ack, s": stalls, "stopped, it exited after, s": exited, **result}
    checks["a leader stopped under load: every acknowledged batch once, no torn read, on every node"] = not result["lost or twice"] and not result["torn reads"] and all(
        x.read_after("SELECT count(*) AS n FROM ev2", load.seg) == live[0].read_after("SELECT count(*) AS n FROM ev2", load.seg) for x in live)
    checks["…its followers take over sooner than when it is killed"] = stalls["stopped (SIGTERM)"] < stalls["killed (kill -9)"]
    # (its followers keep sending it flushes until it steps down; on a bucket one is always in
    # flight, and a leader that waited for none waited out PONDRA_DRAIN_SECS: run with --s3)
    checks["…and it exits within 10 s, though its followers keep sending (not after PONDRA_DRAIN_SECS)"] = exited < 10
    [x.stop() for x in live]
    if A.s3:
        gone(lake)
    info["killed, its follower on the same machine leads after, s"] = killed_here(new_bin, work, port, machine("tmp-here"))
    return checks, info


def piecewise_stop(new_bin, work, port, path, sql, col, rows):
    """An answer sent in pieces when its node is told to stop (PONDRA_STREAM_MB=1): the client reads its first 64 KB,
    the node is told to stop, the client waits a second and reads the rest slowly. `whole`: all `rows` came back in
    order, and the node exited 0 within 10 s of the read's end (ADR-039: a stopping node finishes what it sends)."""
    n = Node(new_bin, os.path.join(work, "drain-lake"), port, work, env={"PONDRA_STREAM_MB": "1"}).start()
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=120)
    conn.request("POST", path, body=sql.encode(), headers={"Authorization": f"Bearer {TOKEN}", "x-pondra-owner": OWNER})
    resp = conn.getresponse()
    parts, error = [resp.read(64 << 10)], None
    n.p.send_signal(signal.SIGTERM)
    time.sleep(1)
    try:
        while chunk := resp.read(64 << 10):
            parts.append(chunk)
            time.sleep(0.005)
    except Exception as e:  # (a body cut short says so here: http.client's IncompleteRead)
        error = str(e)[:200]
    read_ended = time.time()
    try:
        exit_code = n.p.wait(10)
    except subprocess.TimeoutExpired:
        exit_code = None
    conn.close()
    n.stop("kill")
    body, got = b"".join(parts), None
    try:
        got = json.loads(body)
    except ValueError as e:
        error = error or f"not a whole answer: {str(e)[:120]}"
    # (every row once, whatever order its partitions came in: a range's rows are not sent in order across partitions)
    whole = got is not None and len(got) == rows and sorted(g[col] for g in got) == list(range(rows)) and all(g["s"] == f"x{g[col]}" for g in got)
    return {"answer MB": round(len(body) / 2**20, 1), "rows": len(got) if got is not None else None, "whole": whole,
            "exit": exit_code, "seconds to exit after the read": round(time.time() - read_ended, 2), "error": error}


PG_ROWS = 300_000  # (a table of about 60 MB of text, read slowly over seconds)


class SlowPg:
    """A Postgres client's raw socket that reads slowly: each read takes what is there, then pauses, so a big answer
    arrives over seconds. `ended` says how the connection ended, when `message` returns None."""

    def __init__(self, sock, pause):
        self.sock, self.pause, self.buf, self.ended = sock, pause, b"", None

    def take(self, n):
        while len(self.buf) < n:
            try:
                chunk = self.sock.recv(8192)
            except OSError as e:
                self.ended = f"{type(e).__name__}: {e}"[:200]
                return None
            if not chunk:
                self.ended = "the connection closed"
                return None
            self.buf += chunk
            time.sleep(self.pause)
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def message(self):
        """The next (kind, body) the server sends, or None."""
        head = self.take(5)
        if head is None:
            return None
        size = struct.unpack("!I", head[1:])[0]
        body = self.take(size - 4) if size > 4 else b""
        return None if body is None else (head[:1], body)


def pg_sign_in(sock, slow, user, password):
    """Postgres's SCRAM-SHA-256 sign-in over a raw socket, as libpq makes it (`pg.rs`'s `Startup`): the client's first
    message, the server's challenge, the client's proof, then the server's AuthenticationOk. The server's signature is
    not checked: this is a test client, and a wrong proof is refused by the server before it gets there."""
    def send(kind, body):
        sock.sendall(kind + struct.pack("!I", len(body) + 4) + body)

    def auth(want):
        m = slow.message()
        if m is None or m[0] != b"R":
            raise Failed(f"no sign-in: {slow.ended or m}")
        code, rest = struct.unpack("!I", m[1][:4])[0], m[1][4:]
        if code != want:
            raise Failed(f"sign-in: asked for {want}, got {code}")
        return rest

    auth(10)  # (AuthenticationSASL: the mechanisms, SCRAM-SHA-256 among them)
    nonce = base64.b64encode(os.urandom(18)).decode()
    bare = f"n=,r={nonce}"  # (Postgres takes the user from the startup message, so libpq sends no name here)
    first = f"n,,{bare}".encode()
    send(b"p", b"SCRAM-SHA-256\0" + struct.pack("!i", len(first)) + first)
    challenge = auth(11).decode()
    fields = dict(f.split("=", 1) for f in challenge.split(","))
    if not fields["r"].startswith(nonce):
        raise Failed("sign-in: the server's nonce is not this client's")
    final_bare = f"c=biws,r={fields['r']}"
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), base64.b64decode(fields["s"]), int(fields["i"]))
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    signature = hmac.new(hashlib.sha256(client_key).digest(), f"{bare},{challenge},{final_bare}".encode(), hashlib.sha256).digest()
    proof = bytes(a ^ b for a, b in zip(client_key, signature))
    send(b"p", f"{final_bare},p={base64.b64encode(proof).decode()}".encode())
    auth(12)  # (SASLFinal)
    auth(0)  # (AuthenticationOk: the server's parameters and key come next, then ReadyForQuery)


def pg_piecewise_stop(new_bin, work, port):
    """A Postgres answer sent in pieces when its node is told to stop (`drain.rs`, step 3): the rows are written to the
    client after their statement has returned, so the drain waits for the last of them. A simple query's answer is waited
    for: a client that reads slowly (a small receive buffer, a pause between reads) gets every row and CommandComplete, and
    the node exits by itself. A portal left open by a row limit is not waited for, so it can't hold the drain (its node
    exits at once). An Execute with no row limit is waited for too: pgwire takes its rows into memory before it writes them,
    and the call that writes them is counted (`pg.rs`). The client is a raw socket, since psycopg reads every row at once, and
    it signs in as `drain_check`'s psycopg does (admin, the admin token). Also checked: a Flight answer read slowly
    (`flight_stop_answer`). Uses `port`, `port + 1` (Postgres) and `port + 2` (Flight)."""
    checks, info = {}, {}
    simple = pg_stop_answer(new_bin, work, port, "simple")
    extended = pg_stop_answer(new_bin, work, port, "extended")
    limited = pg_stop_answer(new_bin, work, port, "limited")
    checks["a slow client gets every row and CommandComplete, though its node is told to stop mid-answer (a simple query)"] = (
        simple["rows"] == PG_ROWS and simple["CommandComplete"] == f"SELECT {PG_ROWS}" and simple["ended"] == "ReadyForQuery")
    checks["…and the node exits by itself, within PONDRA_DRAIN_SECS (30 s), with exit 0"] = (
        simple["exit"] == 0 and simple["exited after the stop, s"] is not None and simple["exited after the stop, s"] < 30)
    checks["a slow client gets every row and CommandComplete, though its node is told to stop mid-answer (an Execute with no row limit)"] = (
        extended["rows"] == PG_ROWS and extended["CommandComplete"] == f"SELECT {PG_ROWS}" and extended["ended"] == "ReadyForQuery")
    checks["…and that node exits by itself, within PONDRA_DRAIN_SECS (30 s), with exit 0"] = (
        extended["exit"] == 0 and extended["exited after the stop, s"] is not None and extended["exited after the stop, s"] < 30)
    checks["a portal left open by a row limit (10 rows, suspended) doesn't hold the drain: its node exits within 10 s"] = (
        limited["rows"] == 10 and limited["exit"] == 0 and limited["exited after the stop, s"] is not None and limited["exited after the stop, s"] < 10)
    info["a Postgres answer in pieces, told to stop"] = {"simple query": simple, "Execute, no row limit": extended, "Execute, 10-row limit": limited}
    flight = flight_stop_answer(new_bin, work, port)
    if flight is None:
        info["a Flight answer, told to stop"] = "not checked: pyarrow is not installed"
    else:
        checks["a slow Flight reader (small windows) gets every row of a whole answer, though its node is told to stop after the first chunk"] = (
            flight["rows"] == PG_ROWS and flight["ended"] == "the stream ended")
        checks["…and that node exits by itself, within PONDRA_DRAIN_SECS (30 s), with exit 0"] = (
            flight["exit"] == 0 and flight["exited after the stop, s"] is not None and flight["exited after the stop, s"] < 30)
        info["a Flight answer, told to stop"] = flight
    return checks, info


def flight_stop_answer(new_bin, work, port):
    """One Flight answer (a whole one, `SELECT` of every row) read slowly by a client whose HTTP/2 windows stay small
    (`grpc.http2.bdp_probe` 0: with gRPC's default the client buffers the whole answer, and nothing waits on it), its node
    told to stop after the first chunk. None when pyarrow isn't installed."""
    try:
        import pyarrow.flight as fl
    except ImportError:
        return None
    flight_port = port + 2
    n = Node(new_bin, os.path.join(work, f"flight-drain-{int(time.time() * 1000)}"), port, work, "--flight", f"127.0.0.1:{flight_port}").start()
    n.q(f"CREATE TABLE big AS SELECT i, repeat('x', 200) AS s FROM generate_series(1, {PG_ROWS}) t(i)")
    client = fl.FlightClient(f"grpc://127.0.0.1:{flight_port}", generic_options=[("grpc.http2.bdp_probe", 0)])
    opts = fl.FlightCallOptions(headers=[(b"authorization", f"Bearer {TOKEN}".encode())])
    reader = client.do_get(fl.Ticket(json.dumps({"sql": "SELECT i, s FROM big"})), options=opts)
    got, ended, term, exit_at = 0, None, None, {}
    try:
        while True:
            chunk = reader.read_chunk()
            got += 0 if chunk.data is None else chunk.data.num_rows
            if term is None:  # (the first chunk is in: the node is told to stop, with most of the answer still to come)
                term = time.time()
                n.p.send_signal(signal.SIGTERM)
                threading.Thread(target=lambda: (n.p.wait(), exit_at.update(t=time.time())), daemon=True).start()
            time.sleep(0.5)
    except StopIteration:
        ended = "the stream ended"
    except Exception as e:  # (a cut answer says so here: the error the client got)
        ended = f"{type(e).__name__}: {str(e)[:200]}"
    read_s = round(time.time() - term, 2) if term else None
    if term and not exit_at:
        for _ in range(800):  # (up to 40 s: the node's exit, if it has not come by now)
            if n.p.poll() is not None:
                break
            time.sleep(0.05)
    if n.p.poll() is None:
        n.stop("kill")
    return {"rows": got, "ended": ended, "read after the stop, s": read_s,
            "exited after the stop, s": round(exit_at["t"] - term, 2) if "t" in exit_at else None, "exit": n.p.returncode,
            "said": n.said()[-300:]}


def pg_stop_answer(new_bin, work, port, how):
    """One Postgres answer told to stop mid-way. `how` is "simple" (a simple query), "extended" (an Execute with no row
    limit) or "limited" (an Execute with a 10-row limit, which leaves its portal suspended). The node is told to stop once
    the first row is in, or, for "limited", once the portal is suspended."""
    pg_port = port + 1
    n = Node(new_bin, os.path.join(work, f"pg-drain-{how}-{int(time.time() * 1000)}"), port, work, "--pg", f"127.0.0.1:{pg_port}").start()
    n.q(f"CREATE TABLE big AS SELECT i, repeat('x', 200) AS s FROM generate_series(1, {PG_ROWS}) t(i)")  # (about 60 MB of text)
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)  # (a small window: the answer can't be taken in at once)
    sock.connect(("127.0.0.1", pg_port))
    slow = SlowPg(sock, pause=0.001)
    startup = struct.pack("!I", 196608) + b"user\0admin\0database\0lake\0\0"
    sock.sendall(struct.pack("!I", len(startup) + 4) + startup)
    pg_sign_in(sock, slow, "admin", TOKEN)
    m = slow.message()
    while m is not None and m[0] != b"Z":  # (the server's parameters and key, then ReadyForQuery)
        m = slow.message()
    if m is None:
        raise Failed(f"no ReadyForQuery after the sign-in: {slow.ended}")

    def send(kind, body):
        sock.sendall(kind + struct.pack("!I", len(body) + 4) + body)

    sql = b"SELECT i, s FROM big"
    if how == "simple":
        send(b"Q", sql + b"\0")
    else:  # (Parse, Bind, Execute with its row limit (0: none), Sync)
        send(b"P", b"\0" + sql + b"\0" + struct.pack("!h", 0))
        send(b"B", b"\0\0" + struct.pack("!hhh", 0, 0, 0))
        send(b"E", b"\0" + struct.pack("!i", 10 if how == "limited" else 0))
        send(b"S", b"")
    rows, tag, last, term, exit_at, ended = 0, None, None, None, {}, None
    while (m := slow.message()) is not None:
        if m[0] == b"D":
            rows += 1
            if rows == 1 and how != "limited":  # (the first row is in: the node is told to stop, with most of the answer still to come)
                term = time.time()
                n.p.send_signal(signal.SIGTERM)
                threading.Thread(target=lambda: (n.p.wait(), exit_at.update(t=time.time())), daemon=True).start()
        elif m[0] in (b"C", b"s"):  # (CommandComplete, or PortalSuspended)
            last = m[0].decode()
            tag = m[1].rstrip(b"\0").decode() if m[0] == b"C" else None
            if how == "limited":
                term = time.time()
                n.p.send_signal(signal.SIGTERM)
                threading.Thread(target=lambda: (n.p.wait(), exit_at.update(t=time.time())), daemon=True).start()
        elif m[0] == b"Z":
            ended = "ReadyForQuery"
            break
    ended = ended or slow.ended
    read_s = round(time.time() - term, 2) if term else None
    if term and not exit_at:
        for _ in range(800):  # (up to 40 s: the node's exit, if it has not come by now)
            if n.p.poll() is not None:
                break
            time.sleep(0.05)
    if n.p.poll() is None:
        n.stop("kill")
    sock.close()
    exit_s = round(exit_at["t"] - term, 2) if "t" in exit_at else None
    return {"rows": rows, "CommandComplete": tag, "last message": last, "ended": ended, "read after the stop, s": read_s,
            "exited after the stop, s": exit_s, "exit": n.p.returncode, "said": n.said()[-300:]}


def killed_here(new_bin, work, port, env):
    """How soon a follower sharing its leader's temporary folder leads once the leader is killed."""
    nodes = [Node(new_bin, os.path.join(work, "drain-here"), port + i, work, env=env).start() for i in range(2)]
    until(lambda: all(x.get("/stats")["role"] in ("leader", "follower") for x in nodes), 20)
    leader = next(x for x in nodes if x.get("/stats")["role"] == "leader")
    other = next(x for x in nodes if x is not leader)
    t0 = time.time()
    leader.stop("kill")
    until(lambda: other.get("/stats", timeout=2)["role"] == "leader", 60)
    took = round(time.time() - t0, 2)
    other.stop()
    return took


def gone(lake):
    """A lake in a bucket deleted (the tests' own: `drain --s3`)."""
    import boto3
    bucket, prefix = lake[len("s3://"):].split("/", 1)
    s3 = boto3.client("s3", endpoint_url=os.environ.get("AWS_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT"))
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix + "/"):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": keys})


# ---------------------------------------------------------------- a rolling upgrade

def tried(f, *args):
    """`f(*args)`, or False when the node refused it (a check that a node answers at all)."""
    try:
        return f(*args)
    except Failed:
        return False


def settled(live, secs=60):
    """Every node of `live` ready (`/ready` 200: none draining, restarting or starting) and one of them leading. A follower
    whose leader stepped down restarts to rejoin (`drain::rejoin`, its requests answering first), and may still be on its way
    when the step that stopped the leader ends: a node it queried then refused the connection (12-11, 0.33.0 leader first)."""
    role = lambda x: x.get("/stats", timeout=5)["role"]
    return until(lambda: all(y.plain("GET", "/ready")[0] == 200 for y in live) and [role(y) for y in live].count("leader") == 1, secs)


def rolling_check(old_v, old_bin, new_bin, work, port, leader_first=False):
    """A cluster of release `old_v` upgraded to this build a node at a time, under load: the
    followers first (or the leader first), each stopped and started again on the new binary; then
    restarted a node at a time again, as the next upgrade from this build will be. With a node of
    each release, what one writes or hands the other is read: a table's entry, a dropped table's
    record, a tier job."""
    checks, info = {}, {}
    lake = os.path.join(work, f"rolling-{old_v}-{'leader' if leader_first else 'followers'}-first")
    nodes = [Node(old_bin, lake, port + i, work).start() for i in range(3)]
    knows = since(old_v, "0.90.0")  # (it makes a transaction's tables at its COMMIT and keeps who made each change, as this build does)
    began = nodes[0].get("/stats", timeout=5).get("format") or 0  # (none: from before formats)
    nodes[0].post("/tables/ev2", json.dumps([["producer", "Utf8"], ["seq", "Int64"], ["i", "Int64"]]))
    nodes[0].q("CREATE TABLE kv2 (k BIGINT PRIMARY KEY, v BIGINT)")
    nodes[0].q("CREATE MATERIALIZED VIEW per_producer AS SELECT producer, count(*) AS n, max(seq) AS mx FROM ev2 GROUP BY producer")
    until(lambda: all(x.q("SELECT count(*) AS n FROM ev2") for x in nodes), 20)
    live = list(nodes)
    load = Load(live, "ev2").start()
    role = lambda x: x.get("/stats", timeout=5)["role"]
    order = sorted(nodes, key=lambda x: (role(x) == "leader") != leader_first)  # (followers first, or the leader)
    steps, k, rounds = {}, 0, []
    for x in order:
        time.sleep(4)
        settled(live)
        was = role(x)
        k += 1
        x.q(f"INSERT INTO kv2 VALUES ({k}, {k}) ")
        t0 = time.time()
        live.remove(x)
        x.stop()
        if was == "leader":
            until(lambda: any(role(y) == "leader" for y in live), 60)
        y = Node(new_bin, lake, x.port, work).start()
        until(lambda: y.plain("GET", "/ready")[0] == 200, 30)
        live.append(y)
        time.sleep(2)
        if k == 1:  # (a table made, and a column of it renamed, while nodes of the release before still run: below format 6, they read it)
            y.q("CREATE TABLE mid (a INT, b VARCHAR)")
            y.q("INSERT INTO mid VALUES (1, 'x')")
            y.q("ALTER TABLE mid RENAME COLUMN b TO c")
            olds = [z for z in live if z.bin == old_bin]
            info["a table made with a node of each: format, then"] = y.get("/stats", timeout=5)["format"]
            checks[f"a table this build made (a column renamed) while Pondra {old_v} still runs: that release's nodes read it"] = all(
                until(lambda: z.q("SELECT a, c FROM mid") == [{"a": 1, "c": "x"}], 20) for z in olds) and y.get("/stats", timeout=5)["format"] <= max(LISTS - 1, began)
            # (a transaction's CREATE TABLE waits for its COMMIT, which goes to the leader by a route a leader of the release
            # before doesn't know (`txn::Commit::kept`, 12-04 audit H1): with that release leading, the COMMIT is refused whole,
            # never answered with the table left unmade; with this build leading, or a release that knows the route, the table is made)
            h = {"x-pondra-session": "upgrade_txn_ddl"}
            y.call("POST", "/sql", "BEGIN", headers=h)
            y.call("POST", "/sql", "CREATE TABLE txn_made (a INT)", headers=h)
            try:
                y.call("POST", "/sql", "COMMIT", headers=h)
                said = "COMMIT"
            except Failed as e:
                said = str(e)[:300]
            boss = until(lambda: next((z for z in live if role(z) == "leader"), None), 30)
            made = bool(tried(lambda: y.q("SELECT count(*) AS n FROM txn_made")))
            info["a transaction's CREATE TABLE through this build, the leader on"] = {"leader": "this build" if boss.bin == new_bin else old_v, "said": said, "made": made}
            checks[f"a transaction's CREATE TABLE through this build: COMMIT answered only if the table is made, refused (an older release) while Pondra {old_v} leads"] = \
                (said == "COMMIT") == made and (made if boss.bin == new_bin or knows else "older release" in said)
            if since(old_v, "0.30.0"):  # (a dropped table's record, `dt/`, holds its entry: `pondra.dropped` reads it)
                y.q("CREATE TABLE gone (a INT, b VARCHAR)")
                y.q("ALTER TABLE gone RENAME COLUMN b TO c")
                y.q("DROP TABLE gone")
                listed = lambda z: any(r.get("name") == "gone" for r in z.q("SELECT name FROM pondra.dropped"))
                checks[f"…and one it dropped: Pondra {old_v}'s nodes list it among the dropped tables"] = all(until(lambda: tried(listed, z), 20) for z in olds)
        if any(z.bin == old_bin for z in live):
            # (a tier round deals its jobs to every node in turn, each job holding its table's entry: ev2, kv2, mid and
            # the view's table have rows in the log, more tables than nodes, so one release's entries reach the other's)
            boss = until(lambda: next((z for z in live if role(z) == "leader"), None), 30)
            rounds.append({"leader": "this build" if boss.bin == new_bin else old_v, "every job done": tried(lambda z: z.post("/tier") is not None, boss)})
        steps[f"{was} {x.port} on the new binary"] = {"longest wait for an ack, s": load.longest(t0 - 0.5), "seconds": round(time.time() - t0, 1)}
    info["tier rounds with nodes of both releases"] = rounds
    checks[f"a tier round with nodes of both releases: every job done, Pondra {old_v}'s and this build's entries each read by the other"] = bool(rounds) and all(r["every job done"] for r in rounds)
    raised = until(lambda: all(y.get("/stats", timeout=5)["format"] == PACKED for y in live), 60)
    # who made each change (W1 P4, `_changed_by`): once the lake is past `format::AUTHORS`, an UPDATE on a follower names its user in the
    # feed, and the rows from before it read NULL, unless the release before kept their user too (`mid` is an append table, so the
    # UPDATE names its user: see ADR-080)
    follower = next(y for y in live if role(y) != "leader")
    me = follower.q("SELECT current_user AS u")[0]["u"]
    mark = follower.q("SELECT coalesce(max(_version), 0) AS v FROM changes(mid)")[0]["v"]
    follower.q("UPDATE mid SET a = 2")
    after = [r.get("_changed_by") for r in follower.q(f"SELECT DISTINCT _changed_by FROM changes(mid) WHERE _version > {mark}")]
    before = [r.get("_changed_by") for r in follower.q(f"SELECT DISTINCT _changed_by FROM changes(mid) WHERE _version <= {mark}")]
    checks[f"at format {ZONES}, an UPDATE on a follower names its user in the change feed (_changed_by); the rows from before read {'theirs' if knows else 'NULL'}"] = after == [me] and before == [me if knows else None]
    follower.q("UPDATE mid SET a = 1")  # (put back: the checks below read `mid` as it was)
    # The next upgrade, from this build: each node drained and its leader stepping down. Done once more where a batch waited 2 s:
    # the runner may have stood still meanwhile (beside six busy processes the same build took 3.3 s, then 1.2), and a wait that
    # is the build's comes again.
    def restart_each():
        restarting, timeline = time.time(), []  # (timeline: each step's moments, in seconds from `restarting`)
        at = lambda what: timeline.append([round(time.time() - restarting, 2), what])
        for x in sorted(list(live), key=lambda x: role(x) == "leader"):
            time.sleep(3)
            settled(live)
            live.remove(x)
            was = role(x)
            at(f"{was} {x.port} stops")
            x.stop()
            at(f"{x.port} stopped")
            if was == "leader":
                until(lambda: any(role(y) == "leader" for y in live), 60)
                at(f"{next((y.port for y in live if role(y) == 'leader'), None)} leads")
            y = Node(new_bin, lake, x.port, work).start()
            until(lambda: y.plain("GET", "/ready")[0] == 200, 30)
            at(f"{y.port} ready")
            live.append(y)
        time.sleep(2)
        settled(live)
        waited = load.longest(restarting)
        if waited >= 2:  # (where the wait went, to read a failure by: each try's node and answer against the steps)
            info.setdefault("then restarted from this build, rounds with a wait of 2 s: the steps, and the batches that waited longest, s", []).append([timeline, load.stalls(restarting)])
        return waited
    restarted = restart_each()
    if restarted >= 2:
        restarted = min(restarted, restart_each())
    result = load.finish(live[0])
    leader = next(y for y in live if role(y) == "leader")
    # (the leader lists a node's release from its beats within the lease, `cluster::releases`: the node restarted last, or one
    # whose beat the load held up, is listed at its next beat, so wait for it rather than read the list once)
    until(lambda: len(leader.get("/stats")["releases"]) == len(live), 30)
    info.update({"steps": steps, "then restarted from this build, longest wait for an ack, s": restarted, "releases": leader.get("/stats")["releases"], **result})
    same = lambda sql: all(y.q(sql) == live[0].q(sql) for y in live)
    checks["every acknowledged batch once, no torn read, through every step"] = not result["lost or twice"] and not result["torn reads"]
    checks["every node answers the same: rows, a keyed table, a view"] = same("SELECT count(*) AS n FROM ev2") and same("SELECT * FROM kv2 ORDER BY k") and same("SELECT * FROM per_producer ORDER BY producer")
    checks["the view equals its rows"] = live[0].q("SELECT * FROM per_producer ORDER BY producer") == live[0].q("SELECT producer, count(*) AS n, max(seq) AS mx FROM ev2 GROUP BY producer ORDER BY producer")
    checks[f"the lake moves to this build's format ({PACKED}: a logged batch's numbers packed, with the formats before it) once every node runs it, under load"] = bool(raised)
    checks["…and the table made before it answers as it did"] = same("SELECT * FROM mid") and live[0].q("SELECT a, c FROM mid") == [{"a": 1, "c": "x"}]
    checks["the leader hears every node say its release (none from before formats)"] = len(info["releases"]) == 3 and "older" not in info["releases"].values()
    checks["restarted a node at a time from this build, no batch waits more than 2 s (drained, the leader stepping down)"] = restarted < 2
    [y.stop() for y in live]
    return checks, info


def run(name, results, f, *args):
    """One check of this run, its nodes stopped whatever happened: True if it passed."""
    t0 = time.time()
    try:
        checks, info = f(*args)
    except Exception as e:  # (a refusal, or a connection a node refused: this check fails, the others still run)
        checks, info = {"ran without an error": False}, {"error": f"{type(e).__name__}: {e}"[:3000]}
    finally:
        stop_all()
        NODES.clear()
    good = all(checks.values())
    results[name] = {"ok": good, "secs": round(time.time() - t0, 1), "checks": checks, **({"info": info} if not good or A.verbose else {})}
    print(f"{name}: {'ok' if good else 'FAILED'} ({results[name]['secs']} s)", file=sys.stderr, flush=True)
    return good


def main():
    global A
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("what", nargs="?", default="all", help="any of lakes, format, drain, rolling, guests (comma-separated), or all")
    ap.add_argument("--new", default=os.path.join(HERE, "..", "target", "release", "pondra"), help="this build's binary")
    ap.add_argument("--from", dest="first", default="0.22.0", help="the oldest release whose lake must open")
    ap.add_argument("--only", default="", help="these releases only (comma-separated); `rolling` upgrades the newest of them")
    ap.add_argument("--cache", default=os.path.join(os.path.expanduser("~"), ".cache", "pondra-releases"))
    ap.add_argument("--work", default="", help="where lakes and logs go (default: a new temporary folder, removed if every check passes)")
    ap.add_argument("--port", type=int, default=9720)
    ap.add_argument("--verbose", action="store_true", help="what each check measured, passed or not")
    ap.add_argument("--spark", default="", help="`lakes`: a Python with PySpark 4.0 and delta-spark 4.0, for Spark's reads by version (step 14's gate)")
    ap.add_argument("--trino", default="", help="`lakes`: a Trino Docker image (trinodb/trino:484), for Trino's reads by version (step 14's gate)")
    ap.add_argument("--s3", action="store_true", help="`drain`'s cluster, and `guests`' second lake, on s3://$PONDRA_BUCKET (AWS_* point at R2, MinIO or tools/sim_r2.py)")
    A = ap.parse_args()
    parts = {"lakes", "format", "drain", "rolling", "guests"} if A.what == "all" else set(A.what.split(","))
    if unknown := parts - {"lakes", "format", "drain", "rolling", "guests"}:
        ap.error(f"no such check: {', '.join(sorted(unknown))}")
    new_bin = os.path.abspath(A.new)
    work = A.work or tempfile.mkdtemp(prefix="pondra-upgrade-")
    os.makedirs(work, exist_ok=True)
    wanted = [v for v in A.only.split(",") if v]
    found = [(v, url) for v, url in releases(A.first) if not wanted or v in wanted] if parts & {"lakes", "format", "rolling"} else []
    out, ok = {}, True
    if "lakes" in parts:
        out["lakes"] = {}
        for v, url in found:
            ok &= run(v, out["lakes"], lake_check, v, binary(v, url, A.cache), new_bin, work, A.port)
        ok &= bool(found)
    if "format" in parts:
        before = [r for r in found if not since(r[0], "0.90.0")]  # (0.90 knows every format the check moves a lake to)
        ok &= run("format", out, format_check, new_bin, work, A.port, (before[-1][0], binary(*before[-1], A.cache)) if before else None)
    if "drain" in parts:
        ok &= run("drain", out, drain_check, new_bin, work, A.port)
    if "guests" in parts:
        ok &= run("guests", out, guests_check, new_bin, work, A.port)
    if "rolling" in parts:
        v, url = found[-1]
        out["rolling"] = {}
        for first in ("followers", "leader"):
            ok &= run(f"{v}, {first} first", out["rolling"], rolling_check, v, binary(v, url, A.cache), new_bin, work, A.port, first == "leader")
    print(json.dumps({**out, "releases": [v for v, _ in found], "ok": ok}, indent=1, default=str))
    if ok and not A.work:
        shutil.rmtree(work, ignore_errors=True)
    elif not ok:
        print(f"(lakes and node logs kept in {work})", file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
