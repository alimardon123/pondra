#!/usr/bin/env python3
"""What a follow costs the node: idle memory and CPU with N followers open, and CPU and wall time per commit while they follow.

  PONDRA_BIN=/path/to/pondra python3 tools/follow_bench.py [--port 28611] [--followers 0,1,100,1000] [--door watch|live|live-own] [--json out.json]

For each N a fresh node (a fresh lake, so the RSS is not left over from the last N) serves one table. N followers open
GET /watch/followed (the door `harness.py`'s follows use: NDJSON, one line per row as it commits, from the commit after the
request). Each follower is a thread that counts its lines. Measured: idle RSS and CPU over 5 s with nothing written; then
20 one-row INSERTs (/sql), the node's CPU and wall time over them and until every follower has all 20 rows.

`--door live` opens live screens instead (review pick fapp1207/L1): N `GET /live` of one aggregate over the table, every
screen the same text under the same sign-in, so they share one run a commit. A screen is done once its last line counts
every row; a busy table is asked at most every `every_ms` (10 here), so a screen may skip a commit's line for the next.
`--door live-own` adds `now()` to that text, so it can't be remembered and every screen runs it itself (the way before).
"""
import argparse, http.client, json, os, resource, shutil, signal, socket, subprocess, sys, tempfile, threading, time, urllib.parse

BIN = os.environ.get("PONDRA_BIN", os.path.join(os.path.dirname(os.path.abspath(__file__)), "../target/release/pondra"))
TICK = os.sysconf("SC_CLK_TCK")
TABLE, COMMITS, IDLE_SECS = "followed", 20, 5
SEEDED = 3  # (rows the table has before the commits)
LIVE = f"SELECT count(*) AS n, sum(id) AS s FROM {TABLE}"
LIVE_OWN = f"SELECT count(*) AS n, sum(id) AS s, now() AS at FROM {TABLE}"  # (moves with the clock: a run per screen)


def call(port, method, path, body=b"", timeout=30):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        c.request(method, path, body)
        r = c.getresponse()
        data = r.read()
        if r.status != 200:
            raise RuntimeError(f"{method} {path}: {r.status} {data[:300]!r}")
        return data
    finally:
        c.close()


def cpu_s(pid):
    with open(f"/proc/{pid}/stat") as f:
        rest = f.read().rsplit(")", 1)[1].split()  # (the name in parentheses may hold spaces)
    return (int(rest[11]) + int(rest[12])) / TICK  # utime + stime


def rss_mb(pid):
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024
    return None


class Follower(threading.Thread):
    """One GET /watch/followed: `ready` once the answer's headers are in (the follow has started), `rows` the NDJSON lines since.
    A live screen (`live`, its text): one GET /live of it, `rows` the commits its last answer counts."""

    def __init__(self, port, live=None):
        super().__init__(daemon=True)
        self.port, self.conn, self.rows, self.error, self.live = port, None, 0, None, live
        self.ready = threading.Event()

    def run(self):
        path = "/live?every_ms=10&sql=" + urllib.parse.quote(self.live) if self.live else f"/watch/{TABLE}"
        try:
            self.conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=None)  # (a follow idles as long as it likes)
            self.conn.request("GET", path)
            r = self.conn.getresponse()
            if r.status != 200:
                raise RuntimeError(f"{path}: {r.status} {r.read()[:200]!r}")
            self.ready.set()
            while line := r.readline():
                if not self.live:
                    self.rows += 1
                elif line.strip():  # (a bare line now and then says the screen is still there)
                    self.rows = json.loads(line)["rows"][0]["n"] - SEEDED
        except Exception as e:  # (a closed follow ends here: its error is only a report when it was not closed by us)
            self.error = self.error or repr(e)
        finally:
            self.ready.set()

    def close(self):
        try:
            if self.conn and self.conn.sock:
                self.conn.sock.shutdown(socket.SHUT_RDWR)  # (wakes a read blocked in readline)
        except OSError:
            pass
        if self.conn:
            self.conn.close()


def start_node(port, lake):
    err = open(lake + ".stderr", "w")
    p = subprocess.Popen([BIN, "serve", "--dir", lake, "--addr", f"127.0.0.1:{port}"], stdout=subprocess.DEVNULL, stderr=err)
    deadline = time.time() + 120
    while time.time() < deadline:
        if p.poll() is not None:
            break
        try:
            call(port, "GET", "/stats", timeout=2)
            return p
        except OSError:
            time.sleep(0.05)
    stop_node(p)
    raise RuntimeError(f"node did not start on {port}: " + open(err.name).read()[-500:])


def stop_node(p, secs=120):
    if p and p.poll() is None:
        p.send_signal(signal.SIGTERM)
        try:
            p.wait(timeout=secs)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def measure(port, pid, followers, live=None):
    """One N: the node (`pid`) is up with `followers` open. Returns the figures for it."""
    fs = [Follower(port, live) for _ in range(followers)]
    for f in fs:
        f.start()
    for f in fs:
        f.ready.wait(120)
    bad = [f.error for f in fs if f.error]
    if bad or any(not f.ready.is_set() for f in fs):
        raise RuntimeError(f"{len(bad)} followers did not open: {bad[:3]}")
    time.sleep(0.5)  # (the node settles after the opens)
    c0, t0 = cpu_s(pid), time.time()
    time.sleep(IDLE_SECS)
    c1, t1 = cpu_s(pid), time.time()
    idle_rss, idle_cpu = rss_mb(pid), (c1 - c0) / (t1 - t0)
    print(f"  N={followers}: idle {idle_rss:.1f} MB, {idle_cpu:.3f} CPU-s/s over {t1 - t0:.1f} s", file=sys.stderr)

    cpu_a, wall_a = cpu_s(pid), time.time()
    for i in range(COMMITS):
        call(port, "POST", "/sql", f"INSERT INTO {TABLE} VALUES ({i + 10}, 'c{i}')".encode(), timeout=60)
    ack = time.time()
    deadline = ack + 120
    while time.time() < deadline and any(f.rows < COMMITS for f in fs):
        time.sleep(0.01)
    done, cpu_b = time.time(), cpu_s(pid)
    complete = sum(1 for f in fs if f.rows == COMMITS)
    missed = followers - complete
    cpu_ms = (cpu_b - cpu_a) * 1000 / COMMITS
    res = {"followers": followers, "idle_rss_mb": round(idle_rss, 1), "idle_cpu_s_per_s": round(idle_cpu, 4),
           "cpu_ms_per_commit": round(cpu_ms, 2), "wall_ms_per_commit": round((done - wall_a) * 1000 / COMMITS, 2),
           "ack_ms_per_commit": round((ack - wall_a) * 1000 / COMMITS, 2),
           "followers_complete": complete, "followers_missed_any": missed}
    for f in fs:
        f.close()
    for f in fs:
        f.join(5)
    return res


NODE = []


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--port", type=int, default=28611)
    ap.add_argument("--followers", default="0,1,100,1000", help="comma-separated follower counts")
    ap.add_argument("--door", choices=["watch", "live", "live-own"], default="watch", help="followers of the table (/watch), live screens of one aggregate over it (/live), or live screens that each run it (live-own)")
    ap.add_argument("--json", help="also write the results to this file")
    a = ap.parse_args()
    if a.port >= 32768:
        sys.exit("--port must be below 32768")
    counts = [int(x) for x in a.followers.split(",")]

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)  # (1,000 follows = 1,000 sockets here and 1,000 in the node)
    if soft < 4096 and hard > soft:
        resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, 65536), hard))  # (set before the node starts: it inherits this)
    threading.stack_size(256 * 1024)

    results, root = [], tempfile.mkdtemp(prefix="pondra-follow-")
    try:
        for n in counts:
            lake = os.path.join(root, f"lake-{n}")
            os.makedirs(lake)
            print(f"followers={n}: starting a node", file=sys.stderr)
            NODE[:] = [start_node(a.port, lake)]
            call(a.port, "POST", f"/tables/{TABLE}", json.dumps([["id", "Int64"], ["s", "Utf8"]]).encode())
            for i in range(SEEDED):
                call(a.port, "POST", "/sql", f"INSERT INTO {TABLE} VALUES ({i}, 'seed')".encode())
            results.append(measure(a.port, NODE[0].pid, n, {"live": LIVE, "live-own": LIVE_OWN}.get(a.door)))
            stop_node(NODE[0])
            NODE.clear()
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        raise
    finally:
        for p in NODE:
            stop_node(p)
        shutil.rmtree(root, ignore_errors=True)
    base = next((r["cpu_ms_per_commit"] for r in results if r["followers"] == 0), None)
    for r in results:  # (the CPU one follower adds to a commit, over the commit with none: the per-follower cost of a commit)
        if base is not None and r["followers"]:
            r["marginal_cpu_us_per_commit_per_follower"] = round((r["cpu_ms_per_commit"] - base) * 1000 / r["followers"], 1)
    out = {"binary": BIN, "door": a.door, "commits": COMMITS, "idle_secs": IDLE_SECS, "cpu_resolution_ms": 1000 / TICK, "results": results}
    text = json.dumps(out, indent=2)
    print(text)
    if a.json:
        with open(a.json, "w") as f:
            f.write(text + "\n")


if __name__ == "__main__":
    main()
