#!/usr/bin/env python3
"""What the csvw extension's CSV reader costs against the built-in read_csv on the same file.

  PONDRA_BIN=/path/to/pondra python3 tools/format_bench.py [--port 28631] [--mb 1024] [--runs 3] [--json out.json]

One fresh node on a fresh temporary lake. A CSV file of --mb MiB (header id,name,amount,day,ok) is written once into the
temporary folder, streamed in blocks so it is never held in memory. INSTALL csvw from tests/fixtures/extensions/csvw-0.1.wasm.
For each case: one warm-up run, then --runs timed runs of each query, giving the median wall ms (around the HTTP call)
and the median node CPU ms. The two answers must agree.
"""
import argparse, http.client, json, math, os, shutil, signal, statistics, subprocess, sys, tempfile, time, uuid

HERE = os.path.dirname(os.path.abspath(__file__))
BIN = os.environ.get("PONDRA_BIN", os.path.join(HERE, "../target/release/pondra"))
EXT = os.path.abspath(os.path.join(HERE, "../tests/fixtures/extensions/csvw-0.1.wasm"))
TICK = os.sysconf("SC_CLK_TCK")
OWNER = uuid.uuid4().hex  # (every /sql names it in x-pondra-owner)
ENV = dict(os.environ, PONDRA_ALLOW_UNSIGNED_EXTENSIONS="true", PONDRA_OWNER_KEY=OWNER)
BLOCK = 10_000  # rows per write when generating the file
# (each run's query has a literal of its own, `{n}`, a filter every row passes: a repeated statement's answer is the
# node's cached one, which reads no row). `{reader}` is read_csv for the built-in and read_csvw for the extension.
CASES = {
    "count": "SELECT count(*) AS n FROM {reader}('{path}') WHERE id > -{n}",
    "sum and group": "SELECT ok, count(*) AS n, sum(amount) AS s FROM {reader}('{path}') WHERE id > -{n} "
                     "GROUP BY ok ORDER BY ok",
    "all columns": "SELECT max(name) AS a, max(day) AS b, sum(amount) AS s, count(ok) AS c "
                   "FROM {reader}('{path}') WHERE id > -{n}",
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


def write_csv(path, mb):
    """Writes header and rows until the file holds at least `mb` MiB; returns the number of data rows written."""
    target = int(mb * 1024 * 1024)
    i = 0
    with open(path, "w") as f:
        f.write("id,name,amount,day,ok\n")
        while f.tell() < target:
            f.write("".join(
                f"{k},name {k % 1000},{k % 997}.25,2024-01-{1 + k % 28:02d},{'true' if k % 2 else 'false'}\n"
                for k in range(i, i + BLOCK)))
            i += BLOCK
    return i


def timed(port, pid, template, runs, reader, path):
    """(answer, median wall ms, median node CPU ms) over `runs` runs after one warm-up."""
    sql(port, template.format(reader=reader, path=path, n=next(RUN)))
    walls, cpus, rows = [], [], []
    for _ in range(runs):
        q = template.format(reader=reader, path=path, n=next(RUN))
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
    ap.add_argument("--port", type=int, default=28631)
    ap.add_argument("--mb", type=float, default=1024, help="size of the CSV file in MiB")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--json", help="also write the results to this file")
    a = ap.parse_args()
    if a.port >= 32768:
        sys.exit("--port must be below 32768")

    root = tempfile.mkdtemp(prefix="pondra-format-")
    node, out = None, {"mb": a.mb, "cases": {}}
    try:
        lake = os.path.join(root, "lake")
        os.makedirs(lake)
        path = os.path.join(root, "data.csv")
        print(f"writing {a.mb} MiB of CSV", file=sys.stderr)
        out["rows"] = write_csv(path, a.mb)
        print("starting a node", file=sys.stderr)
        node = start_node(a.port, lake)
        sql(a.port, f"INSTALL csvw FROM '{EXT}'")

        print(f"{'case':<16} {'built wall':>11} {'built cpu':>10} {'ext wall':>10} {'ext cpu':>9} {'ratio':>7}  agree")
        for case, template in CASES.items():
            b_rows, bw, bc = timed(a.port, node.pid, template, a.runs, "read_csv", path)
            e_rows, ew, ec = timed(a.port, node.pid, template, a.runs, "read_csvw", path)
            agree = agrees(e_rows, b_rows)
            ratio = ew / bw
            print(f"{case:<16} {bw:>9.1f}ms {bc:>8.1f}ms {ew:>8.1f}ms {ec:>7.1f}ms {ratio:>7.2f}  {agree}")
            if not agree:
                print(f"  answers differ: extension {e_rows[:2]} built-in {b_rows[:2]}", file=sys.stderr)
            out["cases"][case] = {"builtin": {"wall_ms": round(bw, 2), "cpu_ms": round(bc, 2)},
                                  "extension": {"wall_ms": round(ew, 2), "cpu_ms": round(ec, 2)},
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
