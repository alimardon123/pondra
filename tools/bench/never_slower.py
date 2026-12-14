#!/usr/bin/env python3
"""Never slower (step 11's exit): a view kept from the change is never slower than its query run whole.

Six shapes (agg, seg, bykey, lj, top, win) are each made as a view and beside a twin that always runs whole
(`{name}_w`: its query wrapped as SELECT * FROM (...) AS w LIMIT 1000000000). Both are SCHEDULE '1 day', so only
REFRESH moves them. Five changes (ticks) go to the lake, and after each one every shape is refreshed, view first and
then its twin. Per refresh: the bytes and GETs the node read of the tables' files (`data/`, a local sim's counters, exact),
and apart from them the catalog's own reads (its kv store reads a new manifest on its own time, whichever refresh that lands
in) and the files' footers (a node reads a new file's footer once and keeps it: the first refresh to read the file after a
tick pays it, and the view goes first), and the run's time (pondra.runs' started..ended on the node's clock).

  PONDRA_BIN=/path/to/pondra python3 tools/bench/never_slower.py [--orders 200000] [--customers 20000]
                                                                [--port 7700] [--out ns.json] [--clustered] [--settle]

`--clustered`: o is CLUSTER BY (c_id), and each of its four loads holds a quarter of the customers, so its files' c_id
ranges don't meet and a run from the change can skip the files of keys it doesn't touch. `--settle`: after each tick's
refreshes, a CHECKPOINT (a tier round over every table, the views' own too) and a quiet bucket, so each view's table is
merged as a node's rounds would keep it before the next tick is measured.

Verdict per (tick, shape): `ok` when view bytes (footers apart, both shown) <= twin bytes × 1.1 + 64 KiB and view ms <= twin ms × 1.2 + 50, else
`SLOWER`. A run with no row is `NO ROW`. A count (or, for top, row) mismatch against the twin is a `FAIL` line.
Times on a shared container are indicative; bytes and GETs are exact. The thresholds are not to be tuned to a result.
The node runs no tier rounds of its own (`--tier-secs=0`: CHECKPOINT files the rows), and each REFRESH waits for a quiet bucket
first: a round's merge landing in a refresh's window read 2.7 MB more for a 1-row change once (12-13). So a view's own table is
never merged here either, unless `--settle`: a view kept by key carries its runs' small files, which a node's rounds would merge.

Exit: 2 when a `_w` twin is not kept whole, 1 on any FAIL, else 0.
"""
import argparse, http.client, json, os, subprocess, sys, time, uuid

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, HERE)
import harness

SHAPES = [
    ("agg", "SELECT c_id, count(*) AS n, sum(amt) AS s FROM o GROUP BY c_id"),
    ("seg", "SELECT c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg"),
    ("bykey", "SELECT o.c_id, c.seg, count(*) AS n FROM o JOIN c ON o.c_id = c.c_id GROUP BY o.c_id, c.seg"),
    ("lj", "SELECT o.c_id, max(c.seg) AS seg, count(*) AS n FROM o LEFT JOIN c ON o.c_id = c.c_id GROUP BY o.c_id"),
    ("top", "SELECT o_id, amt FROM o ORDER BY amt DESC, o_id LIMIT 10"),
    ("win", "SELECT o_id, c_id, ts, sum(amt) OVER (PARTITION BY c_id ORDER BY ts RANGE BETWEEN INTERVAL '1 day' PRECEDING AND CURRENT ROW) AS s FROM o"),
]
EXPECTED_VIEW_REFRESH = {name: ("full" if name == "top" else "by key") for name, _ in SHAPES}  # (top is kept from the change, whole by design)

A = None  # parsed args


def stats(sim_port):
    c = http.client.HTTPConnection("127.0.0.1", sim_port, timeout=10)
    c.request("GET", "/__sim/stats")
    return json.loads(c.getresponse().read())


def rows(port, q):
    """A SELECT's rows as a list of dicts (keyed by column name)."""
    a = harness.mcp_dicts(harness.sql(port, q))
    return a["rows"] if isinstance(a, dict) and "rows" in a else a


def quiet(sim_port, secs=30):
    """Waits until the node reads next to nothing from the bucket on its own (under 16 KiB over half a second: a tier round, a
    merge or a compaction after a write is done), so what a REFRESH reads is its run's. At most `secs`."""
    end, last = time.time() + secs, stats(sim_port)
    while time.time() < end:
        time.sleep(0.5)
        now = stats(sim_port)
        if now.get("bytes", 0) - last.get("bytes", 0) < 16 * 1024:
            return
        last = now


def refresh(port, sim_port, name):
    """REFRESH the view, and say what it read from the bucket and how long its run took (the node's own line in pondra.runs)."""
    quiet(sim_port)
    s0 = stats(sim_port)
    t0 = int(time.time() * 1000)
    harness.sql(port, f"REFRESH MATERIALIZED VIEW {name}")
    s1 = stats(sim_port)
    box = {}

    def fresh():
        r = rows(port, f"SELECT epoch_ms(started) AS s, epoch_ms(ended) AS e, why FROM pondra.runs "
                       f"WHERE routine = '{name}' AND started_by = 'asked' ORDER BY started DESC LIMIT 1")
        if r and r[0]["s"] is not None and r[0]["s"] >= t0 and r[0]["e"] is not None:
            box["r"] = r[0]
            return True
        return False

    harness.until(fresh, True, 10)  # (rows are written in batches: wait for this run's row)
    r = box.get("r")
    # (the tables' files it read, `data/`, but their footers: the catalog's own objects, which its kv store reads on its own
    # time (a new manifest after a write, 0.5 MB here, landed in whichever refresh came first after a tick), and a new file's
    # footer (a 512 KiB read to its end, once, then kept: the first refresh after a tick, a view's, paid it), are apart, 12-14)
    d = lambda k: s1.get(k, 0) - s0.get(k, 0)
    return {"ms": r["e"] - r["s"] if r else None, "why": r["why"] if r else None,
            "bytes": d("bytes_data") - d("bytes_data_tail"), "gets": d("GET_data"), "footer_bytes": d("bytes_data_tail"),
            "catalog_bytes": d("bytes_catalog"), "all_bytes": d("bytes")}


def check(port, name):
    """The view's answer against its twin's: the count, and for top the rows in order. A list of mismatches."""
    bad = []
    n1 = rows(port, f"SELECT count(*) AS n FROM {name}")[0]["n"]
    n2 = rows(port, f"SELECT count(*) AS n FROM {name}_w")[0]["n"]
    if n1 != n2:
        bad.append(f"count {n1} vs twin {n2}")
    if name == "top":
        q = "SELECT * FROM {} ORDER BY amt DESC, o_id"
        if rows(port, q.format(name)) != rows(port, q.format(name + "_w")):
            bad.append("rows differ from the twin")
    return bad


def verdict(v, t):
    if v["ms"] is None or t["ms"] is None:
        return "NO ROW"
    ok = v["bytes"] <= t["bytes"] * 1.1 + 64 * 1024 and v["ms"] <= t["ms"] * 1.2 + 50
    return "ok" if ok else "SLOWER"


def ticks(orders, customers):
    """The five changes, in order: (label, statements). A CHECKPOINT after a bulk insert puts its rows in files."""
    n5 = int(orders * 1.5)
    return [
        ("1 insert 1 row", ["INSERT INTO o VALUES (900000001, 7, 5, TIMESTAMP '2026-01-03 00:00:00')"]),
        ("2 insert 200 rows", ["INSERT INTO o SELECT 900001000 + value, value % 50, value % 97, TIMESTAMP '2026-02-01' + value * INTERVAL '1 minute' FROM range(0, 200)",
                               "CHECKPOINT"]),
        ("3 update c", ["UPDATE c SET seg = 'z' WHERE c_id < 5"]),
        ("4 delete c_id 100-119", ["DELETE FROM o WHERE c_id BETWEEN 100 AND 119"]),
        (f"5 insert {n5} rows", [f"INSERT INTO o SELECT 1000000000 + value, value % {customers}, value % 97, "
                                 f"TIMESTAMP '2026-03-01' + value * INTERVAL '1 minute' FROM range(0, {n5})", "CHECKPOINT"]),
    ]


def load(port, orders, customers, clustered=False):
    harness.sql(port, "CREATE TABLE o (o_id BIGINT, c_id BIGINT, amt BIGINT, ts TIMESTAMP)" + (" CLUSTER BY (c_id)" if clustered else ""))
    harness.sql(port, "CREATE TABLE c (c_id BIGINT PRIMARY KEY, seg VARCHAR)")
    # (clustered: the i-th load's customers are the i-th quarter, so each file holds one band of c_id)
    c_id = f"value * {customers} // {orders}" if clustered else f"value % {customers}"
    for i in range(4):  # four equal inserts, a checkpoint after each
        lo, hi = orders * i // 4, orders * (i + 1) // 4
        harness.sql(port, f"INSERT INTO o SELECT value, {c_id}, value % 97, "
                          f"TIMESTAMP '2026-01-01' + value * INTERVAL '1 minute' FROM range({lo}, {hi})")
        harness.sql(port, "CHECKPOINT")
    harness.sql(port, f"INSERT INTO c SELECT value, CASE value % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END "
                      f"FROM range(0, {customers})")
    harness.sql(port, "CHECKPOINT")


def main():
    global A
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default=harness.BIN, help="the pondra binary (default: PONDRA_BIN)")
    ap.add_argument("--port", type=int, default=7700)
    ap.add_argument("--orders", type=int, default=200000)
    ap.add_argument("--customers", type=int, default=20000)
    ap.add_argument("--out", default=None, help="also write the rows as JSON to this path")
    ap.add_argument("--clustered", action="store_true", help="o CLUSTER BY (c_id), each load a band of customers")
    ap.add_argument("--settle", action="store_true", help="a CHECKPOINT and a quiet bucket after each tick's refreshes")
    A = ap.parse_args()
    sim_port = A.port + 50

    import boto3
    sim = subprocess.Popen([sys.executable, os.path.join(os.path.dirname(HERE), "sim_r2.py"), "--port", str(sim_port), "--zero",
                            "--mbps", "100000"],  # (--mbps: sim_r2 counts a GET's bytes only on its paced path; this rate never waits)
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    node = None
    try:
        s3 = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{sim_port}", region_name="us-east-1", aws_access_key_id="k", aws_secret_access_key="s")
        for _ in range(100):
            try:
                s3.create_bucket(Bucket="lakes")
                break
            except Exception:
                time.sleep(0.1)
        # (PONDRA_CACHE_GB=0: its default is the disk's room, up to 80%, so it is turned off by giving it 0)
        env = {"AWS_ENDPOINT": f"http://127.0.0.1:{sim_port}", "AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s",
               "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true", "PONDRA_HOT_GB": "0", "PONDRA_MEMORY_CACHE_MB": "0",
               "PONDRA_CACHE_GB": "0"}
        lake = f"s3://lakes/ns-{uuid.uuid4().hex[:8]}"
        node = harness.Node(lake, A.port, env=env, bin=A.bin, tier_secs=0).start()  # (no tier rounds of its own: CHECKPOINT files the rows, and no round's merge lands in a refresh's measure)
        port = A.port

        load(port, A.orders, A.customers, A.clustered)
        for name, query in SHAPES:
            harness.sql(port, f"CREATE MATERIALIZED VIEW {name} SCHEDULE '1 day' AS {query}")
            harness.sql(port, f"CREATE MATERIALIZED VIEW {name}_w SCHEDULE '1 day' AS SELECT * FROM ({query}) AS w LIMIT 1000000000")

        flows = rows(port, "SELECT name, refresh, reason FROM pondra.flows")
        print("pondra.flows:")
        for f in flows:
            print(f"  {f['name']} | {f['refresh']} | {f['reason']}")
        flow_of = {f["name"]: f for f in flows}
        not_whole = [n for n in flow_of if n.endswith("_w") and flow_of[n]["refresh"] != "full"]
        for n in not_whole:
            print(f"FAIL twin {n} says {flow_of[n]['refresh']}, not full")
        for name, _ in SHAPES:
            got = flow_of.get(name, {}).get("refresh")
            if got != EXPECTED_VIEW_REFRESH[name]:
                print(f"NOTE {name} says {got}; expected {EXPECTED_VIEW_REFRESH[name]} (reported, still measured)")
        if not_whole:
            sys.exit(2)

        # Noise: what the node does on its own, idle, per second.
        a0 = stats(sim_port)
        time.sleep(3)
        a1 = stats(sim_port)
        idle_bytes = (a1.get("bytes", 0) - a0.get("bytes", 0)) / 3
        idle_gets = (a1.get("GET", 0) - a0.get("GET", 0)) / 3
        idle = f"idle on its own: {idle_bytes:.0f} bytes/s, {idle_gets:.2f} GETs/s (3 s)"

        out_rows, fails = [], []
        for label, statements in ticks(A.orders, A.customers):
            for stmt in statements:
                harness.sql(port, stmt)
            time.sleep(1)
            for name, _ in SHAPES:
                v = refresh(port, sim_port, name)
                t = refresh(port, sim_port, name + "_w")
                bad = check(port, name)
                if bad:
                    fails.append(f"FAIL tick {label}, shape {name}: " + "; ".join(bad))
                why = v["why"] or flow_of.get(name, {}).get("reason") or ""
                out_rows.append({"tick": label, "shape": name, "why": why, "view_ms": v["ms"], "twin_ms": t["ms"],
                                 "view_bytes": v["bytes"], "twin_bytes": t["bytes"], "view_gets": v["gets"], "twin_gets": t["gets"],
                                 "view_footer_bytes": v["footer_bytes"], "twin_footer_bytes": t["footer_bytes"],
                                 "view_catalog_bytes": v["catalog_bytes"], "twin_catalog_bytes": t["catalog_bytes"],
                                 "verdict": verdict(v, t), "count_check": "FAIL" if bad else "ok"})
            if A.settle:  # (the views' own tables merged as a node's rounds would, before the next tick)
                harness.sql(port, "CHECKPOINT")
                quiet(sim_port)

        def ms(x):
            return "-" if x is None else str(x)

        lines = ["| tick | shape | why | view ms | twin ms | view MB | twin MB | view GETs | twin GETs | footer MB (view, twin) | catalog MB (view, twin) | verdict |",
                 "|---|---|---|---|---|---|---|---|---|---|---|---|"]
        for r in out_rows:
            lines.append(f"| {r['tick']} | {r['shape']} | {r['why'][:60].replace('|', '/')} | {ms(r['view_ms'])} | {ms(r['twin_ms'])} | "
                         f"{r['view_bytes'] / 1e6:.3f} | {r['twin_bytes'] / 1e6:.3f} | {r['view_gets']} | {r['twin_gets']} | "
                         f"{r['view_footer_bytes'] / 1e6:.3f}, {r['twin_footer_bytes'] / 1e6:.3f} | "
                         f"{r['view_catalog_bytes'] / 1e6:.3f}, {r['twin_catalog_bytes'] / 1e6:.3f} | {r['verdict']} |")
        ok = sum(r["verdict"] == "ok" for r in out_rows)
        slower = sum(r["verdict"] == "SLOWER" for r in out_rows)
        norow = sum(r["verdict"] == "NO ROW" for r in out_rows)
        print(idle + (" (o clustered by c_id)" if A.clustered else "") + (" (settled after each tick)" if A.settle else ""))
        print("\n".join(lines))
        for f in fails:
            print(f)
        print(f"\nSummary: {ok} ok, {slower} SLOWER, {norow} NO ROW, {len(fails)} FAIL (of {len(out_rows)} rows)")
        if A.out:
            with open(A.out, "w") as fh:
                json.dump({"idle": {"bytes_per_s": idle_bytes, "gets_per_s": idle_gets}, "clustered": A.clustered, "settle": A.settle, "flows": flows, "rows": out_rows,
                           "fails": fails}, fh, indent=1)
        sys.exit(1 if fails else 0)
    finally:
        if node is not None:
            node.kill()
        sim.kill()


if __name__ == "__main__":
    main()
