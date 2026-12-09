#!/usr/bin/env python3
"""A GROUP BY view whose source a RIGHT JOIN pads, kept current by the engine, against running its query again.

The view is `SELECT m.g, count(o.id) AS n, sum(o.v) AS s FROM o RIGHT JOIN m ON o.g = m.g GROUP BY m.g`: `o` is the
written table, `m` one row per key, and `o` leaves out every 10th key of `m`, so some groups are NULL-padded (their
rows come from `m` alone). Each mode is one Pondra node on a fresh lake:
  kept   the view as written (its source's writes go through the leader's lock and work their groups out again)
  full   the same view with WITH (refresh = 'full') (the whole answer worked out again per write)
  none   no view: only the inserts, the cost every mode pays
Each mode loads `o` (--rows rows over --groups keys, one INSERT … SELECT) and `m`, creates the view (not in `none`),
then makes --appends INSERTs of --batch rows into `o`, each timed. At the end, the view is polled until it equals the
query (`seconds_until_current`; `same` says whether it ever did). Appended keys cover every key, the NULL-padded ones
too, so writes move groups from padded to matched. One JSON line per mode: rows, appends, batch, load and create
seconds, the INSERTs' total and mean/p50/p99 (ms), seconds until current, and the node's peak resident memory (MB).

  outer_kept.py [--rows 1000000] [--groups 10000] [--appends 200] [--batch 10] [--modes kept,full,none] [--port 20871]
                (PONDRA_BIN: the Pondra binary)

Written by a Haiku worker, reviewed by the thread
"""
import argparse, json, os, shutil, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, HERE)
import harness, procstat  # noqa: E402

VIEW = "SELECT m.g, count(o.id) AS n, sum(o.v) AS s FROM o RIGHT JOIN m ON o.g = m.g GROUP BY m.g"
ANSWER = "SELECT g, n, s FROM outer_v"
QUERY = VIEW  # (the answer the view must equal)
UNTIL_CURRENT_CAP = 600  # seconds the view may take to catch up


def create_tables(port):
    harness.sql(port, "CREATE TABLE o (id BIGINT, g VARCHAR, v BIGINT)")
    harness.sql(port, "CREATE TABLE m (g VARCHAR, who VARCHAR)")


def load(port, rows, groups):
    """`m` has every key; `o` skips every 10th key (its 0 mod 10 keys go to the next key), so those groups are padded."""
    harness.sql(port, f"INSERT INTO m SELECT 'g' || (value - 1), 'w' || (value - 1) FROM generate_series(1, {groups})")
    harness.sql(port, (
        "INSERT INTO o SELECT id, 'g' || (CASE WHEN c % 10 = 0 THEN c + 1 ELSE c END), id % 1000 "
        f"FROM (SELECT value AS id, value % {groups} AS c FROM generate_series(1, {rows})) AS t"))


def append_sql(first, batch, groups):
    """One INSERT of `batch` rows from id `first` on, keys spread over every key (the padded ones too)."""
    vals = ", ".join(f"({i}, 'g{(i * 7919) % groups}', {i % 1000})" for i in range(first, first + batch))
    return f"INSERT INTO o VALUES {vals}"


def same_answer(port):
    """Whether the view's answer equals the query's, row for row (both sorted by their JSON text)."""
    got = sorted(json.dumps(r) for r in harness.sql(port, ANSWER)["rows"])
    want = sorted(json.dumps(r) for r in harness.sql(port, QUERY)["rows"])
    return got == want


def until_current(port):
    """Seconds until the view equals the query, and whether it ever did (polled every 0.05 s, up to the cap)."""
    t0 = time.time()
    while True:
        try:
            ok = same_answer(port)
        except Exception:
            ok = False  # (an answer that errors counts as not yet equal)
        if ok or time.time() - t0 > UNTIL_CURRENT_CAP:
            return round(time.time() - t0, 3), ok
        time.sleep(0.05)


def run(mode, a):
    lake = tempfile.mkdtemp(prefix="pondra-outer-kept-")
    node = harness.Node(lake, a.port).start()
    try:
        create_tables(a.port)
        t0 = time.time()
        load(a.port, a.rows, a.groups)
        load_s = round(time.time() - t0, 3)
        create_s = None
        if mode != "none":
            opts = " WITH (refresh = 'full')" if mode == "full" else ""
            t0 = time.time()
            harness.sql(a.port, f"CREATE MATERIALIZED VIEW outer_v{opts} AS {VIEW}")
            create_s = round(time.time() - t0, 3)
        times = []
        for k in range(a.appends):
            stmt = append_sql(a.rows + 1 + k * a.batch, a.batch, a.groups)
            t0 = time.time()
            harness.sql(a.port, stmt)
            times.append(time.time() - t0)
        rec = {"mode": mode, "rows": a.rows, "groups": a.groups, "appends": a.appends, "batch": a.batch,
               "load_s": load_s, "create_s": create_s, "total_s": round(sum(times), 3),
               "insert_mean_ms": round(sum(times) / len(times) * 1000, 1) if times else None,
               "insert_p50_ms": harness.pct(times, 0.5), "insert_p99_ms": harness.pct(times, 0.99)}
        if mode != "none":
            rec["seconds_until_current"], rec["same"] = until_current(a.port)
        else:
            rec["seconds_until_current"], rec["same"] = None, None
        rec["peak_rss_mb"] = round(procstat.peak_mb(node.p.pid), 1)
        return rec
    finally:
        node.kill()
        shutil.rmtree(lake, True)
        if os.path.exists(node.log):
            os.remove(node.log)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--rows", type=int, default=1_000_000)
    ap.add_argument("--groups", type=int, default=10_000)
    ap.add_argument("--appends", type=int, default=200)
    ap.add_argument("--batch", type=int, default=10)
    ap.add_argument("--modes", default="kept,full,none")
    ap.add_argument("--port", type=int, default=20871)
    a = ap.parse_args()
    harness.A = argparse.Namespace(s3=False, keep=False, port=a.port)
    for mode in a.modes.split(","):
        print(json.dumps(run(mode, a)), flush=True)


if __name__ == "__main__":
    main()
