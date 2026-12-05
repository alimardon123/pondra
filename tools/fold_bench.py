#!/usr/bin/env python3
"""What an installed WebAssembly aggregate costs against the built-in equivalent: geo_mean(DOUBLE) from folds-0.1.wasm vs exp(avg(ln(x))).

  PONDRA_BIN=/path/to/pondra python3 tools/fold_bench.py [--port 28621] [--rows 10000000] [--runs 5] [--json out.json]

One fresh node on a fresh temporary lake. INSTALL folds from tests/fixtures/extensions/folds-0.1.wasm, then table xs
(g BIGINT, x DOUBLE) of --rows rows, flushed to files with POST /tier. For each case: one warm-up run, then --runs timed
runs of each query, giving the median wall ms (around the HTTP call) and the median node CPU ms. The two answers must agree.
"""
import argparse, http.client, json, math, os, shutil, signal, statistics, subprocess, sys, tempfile, time, uuid

HERE = os.path.dirname(os.path.abspath(__file__))
BIN = os.environ.get("PONDRA_BIN", os.path.join(HERE, "../target/release/pondra"))
EXT = os.path.abspath(os.path.join(HERE, "../tests/fixtures/extensions/folds-0.1.wasm"))
TICK = os.sysconf("SC_CLK_TCK")
OWNER = uuid.uuid4().hex  # (every /sql names it in x-pondra-owner)
ENV = dict(os.environ, PONDRA_ALLOW_UNSIGNED_EXTENSIONS="true", PONDRA_OWNER_KEY=OWNER)
CHUNK = 1_000_000
# (each run's query has a literal of its own, `{n}`, a filter every row passes: a repeated statement's answer is the
# node's cached one, which reads no row)
CASES = {  # case: (extension query, built-in query)
    "1 group": ("SELECT geo_mean(x) AS m FROM xs WHERE x > -{n}",
                "SELECT exp(avg(ln(x))) AS m FROM xs WHERE x > -{n}"),
    "100,000 groups": ("SELECT count(*) AS n, sum(m) AS s FROM (SELECT g, geo_mean(x) AS m FROM xs WHERE x > -{n} GROUP BY g)",
                       "SELECT count(*) AS n, sum(m) AS s FROM (SELECT g, exp(avg(ln(x))) AS m FROM xs WHERE x > -{n} GROUP BY g)"),
}
RUN = iter(range(1, 1 << 30))


def call(port, method, path, body=b"", timeout=30, headers=None):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        c.request(method, path, body, headers or {})
        r = c.getresponse()
        data = r.read()
        if r.status != 200:
            raise RuntimeError(f"{method} {path}: {r.status} {data[:300]!r}")
        return data
    finally:
        c.close()


def sql(port, text, timeout=600):
    """Runs one statement; the answer is a list of row objects (empty for DDL and INSERT)."""
    data = call(port, "POST", "/sql", text.encode(), timeout=timeout, headers={"x-pondra-owner": OWNER})
    return json.loads(data) if data.strip() else []


def cpu_s(pid):
    with open(f"/proc/{pid}/stat") as f:
        rest = f.read().rsplit(")", 1)[1].split()  # (the name in parentheses may hold spaces)
    return (int(rest[11]) + int(rest[12])) / TICK  # utime + stime


def start_node(port, lake):
    err = open(lake + ".stderr", "w")
    p = subprocess.Popen([BIN, "serve", "--dir", lake, "--addr", f"127.0.0.1:{port}"],
                         stdout=subprocess.DEVNULL, stderr=err, env=ENV)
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


def timed(port, pid, text, runs):
    """(answer, median wall ms, median node CPU ms) over `runs` runs after one warm-up."""
    sql(port, text.format(n=next(RUN)))
    walls, cpus, rows = [], [], []
    for _ in range(runs):
        q = text.format(n=next(RUN))
        c0, t0 = cpu_s(pid), time.perf_counter()
        rows = sql(port, q)
        walls.append((time.perf_counter() - t0) * 1000)
        cpus.append((cpu_s(pid) - c0) * 1000)
    return rows, statistics.median(walls), statistics.median(cpus)


def agrees(a, b):
    """Same rows and keys; floats within relative 1e-9, other values equal."""
    if len(a) != len(b):
        return False
    for ra, rb in zip(a, b):
        if ra.keys() != rb.keys():
            return False
        for k in ra:
            x, y = ra[k], rb[k]
            if x == y:
                continue
            if not (isinstance(x, (int, float)) and isinstance(y, (int, float))) or not math.isclose(x, y, rel_tol=1e-9):
                return False
    return True


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--port", type=int, default=28621)
    ap.add_argument("--rows", type=int, default=10_000_000)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--json", help="also write the results to this file")
    a = ap.parse_args()
    if a.port >= 32768:
        sys.exit("--port must be below 32768")

    root = tempfile.mkdtemp(prefix="pondra-fold-")
    node, out = None, {"rows": a.rows, "cases": {}}
    try:
        lake = os.path.join(root, "lake")
        os.makedirs(lake)
        print("starting a node", file=sys.stderr)
        node = start_node(a.port, lake)
        sql(a.port, f"INSTALL folds FROM '{EXT}'")
        sql(a.port, "CREATE TABLE xs (g BIGINT, x DOUBLE)")
        for lo in range(0, a.rows, CHUNK):  # (generate_series is inclusive)
            hi = min(lo + CHUNK, a.rows) - 1
            print(f"  rows {lo}..{hi}", file=sys.stderr)
            sql(a.port, f"INSERT INTO xs SELECT k % 100000 AS g, 1 + (k * 7919 % 1000) / 10.0 AS x "
                        f"FROM generate_series({lo}, {hi}) AS t(k)")
        call(a.port, "POST", "/tier", timeout=600, headers={"x-pondra-owner": OWNER})  # (the rows go to files)

        print(f"{'case':<16} {'ext wall':>10} {'ext cpu':>10} {'built wall':>11} {'built cpu':>10} {'ratio':>7}  agree")
        for case, (ext_sql, built_sql) in CASES.items():
            ext_rows, ew, ec = timed(a.port, node.pid, ext_sql, a.runs)
            built_rows, bw, bc = timed(a.port, node.pid, built_sql, a.runs)
            agree = agrees(ext_rows, built_rows)
            ratio = ew / bw
            print(f"{case:<16} {ew:>8.1f}ms {ec:>8.1f}ms {bw:>9.1f}ms {bc:>8.1f}ms {ratio:>7.2f}  {agree}")
            if not agree:
                print(f"  answers differ: extension {ext_rows[:2]} built-in {built_rows[:2]}", file=sys.stderr)
            out["cases"][case] = {"extension": {"wall_ms": round(ew, 2), "cpu_ms": round(ec, 2)},
                                  "builtin": {"wall_ms": round(bw, 2), "cpu_ms": round(bc, 2)},
                                  "ratio": round(ratio, 3), "agree": agree}
    finally:
        stop_node(node)
        shutil.rmtree(root, ignore_errors=True)

    if a.json:
        with open(a.json, "w") as f:
            json.dump(out, f, indent=2)
            f.write("\n")


if __name__ == "__main__":
    main()
