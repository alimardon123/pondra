#!/usr/bin/env python3
"""Step 11's speed gate on machines of its own (step 11's plan, "Gates"; L7's real-machine plan, R4): every query of
TPC-H or TPC-DS spread over the nodes from node 0, whose shuffles run their steps at once, and from the node
--stepped-at, whose shuffles run them one after another (PONDRA_DEBUG_STEPPED=1 in that node's environment alone),
and on one node alone (`?spread=0`), the answer both are checked against. Best of --runs each, taken in turns (one node
first, then at once and one after another, then those two the other way round), so a slow minute of the machines falls
on all three. One node's time is a best of runs too: one cold run made the speedups look larger than they are (12-05,
TPC-DS SF10: q28 took 7.6 s on one node at its first run, 1.4 s once warm).

  steps_gate.py --nodes 10.0.0.1:8080,10.0.0.2:8080,10.0.0.3:8080 --stepped-at 1 --suite tpch \\
                --queries tools/bench/tpch-queries [--runs 2] [--only 9,18] [--out gate-tpch.json]
  steps_gate.py ... --suite tpcds --queries ~/tpcds/queries --load ~/tpcds --lake gs://b/ds --bin ./pondra

--load first makes each table from DIR/<table>.parquet (`pondra sql` CREATE TABLE … AS, as cluster-bench does), then
waits until the lake is settled. TPC-DS's files and queries are DuckDB's: `tools/tpcds_check.py prepare --data DIR --sf
10` writes both. The verdict: no query slower at once than one after another, beyond --slack (10% and 0.2 s: a
query's time moves that much from run to run on these machines), and every answer the same as one node's.

How it scales (DuckDB Scales review, S1): each query's speedup over one node (one node's time over at once's) and its
efficiency (the speedup over the nodes), and the suite's, from the sums. The bar after step 11.4: the suite at least
--bar-suite (2x) on 3 nodes and no query under --bar-query (1.2x) among those big enough to spread: --bar-from (1 s) or
more on one node. A smaller one is the guard's to keep on one node, so it is held only to not being slower spread than
on one node beyond --slack (`small_slower`). `steps_gate.py --report gate-tpch.json` prints them for a run already made.

As served (`served_s`): after those runs, the query asked --served more times as a client asks it, with no `?spread=`, from
node 0, whose guard has by then seen it run both ways and keeps it where it ran faster (`guard.rs`). Its sum is what the
suite takes as Pondra runs it; `at_once_s`'s, every query spread whether it pays or not, is what spreading costs.
"""
import argparse, json, os, re, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "actions"))
import driver  # (its HTTP call, /metrics reader, answer comparison and settle: the token is PONDRA_ADMIN_TOKEN)

TABLES = {
    "tpch": driver.TABLES,
    "tpcds": ["call_center", "catalog_page", "catalog_returns", "catalog_sales", "customer", "customer_address", "customer_demographics", "date_dim",
              "household_demographics", "income_band", "inventory", "item", "promotion", "reason", "ship_mode", "store", "store_returns", "store_sales",
              "time_dim", "warehouse", "web_page", "web_returns", "web_sales", "web_site"],
}
TURN = iter(range(10**9))


def queries(suite, folder):
    """{name: one statement}: TPC-H's 22 as the cluster bench reads them (q15's view a CTE), TPC-DS's 99 as
    tpcds_check.py wrote them (q01.sql …)."""
    if suite == "tpch":
        return {f"q{i}": q for i, q in driver.queries(folder).items()}
    names = sorted(f for f in os.listdir(folder) if re.fullmatch(r"q\d+\.sql", f))
    return {f"q{int(n[1:-4])}": open(os.path.join(folder, n)).read().strip().rstrip(";") for n in names}


def looked(node):
    """The node's counters and what the nodes sent each other, waited for while a node starts again (a failover mid-gate
    ends that query's runs, said in its row, not the gate)."""
    for _ in range(90):
        try:
            return driver.metrics(node), driver.moved(NODES)
        except (OSError, RuntimeError):  # (refused, or a 503 while it starts)
            time.sleep(2)
    return driver.metrics(node), driver.moved(NODES)


def timed(node, sql, spread):
    """One run: (seconds, rows, how it ran, MB the nodes sent each other, s their steps waited), or the error."""
    before, (wire0, wait0) = looked(node)
    t0 = time.time()
    try:
        path = "/sql" if spread is None else f"/sql?spread={spread}"  # (None: as a client asks it, the guard's to place)
        rows = driver.call(node, "POST", path, f"{sql} -- {next(TURN)}".encode(), timeout=A.timeout)
    except Exception as e:  # (a refusal or the timeout: said, and the next query goes on)
        return {"error": str(e)[:300], "s": round(time.time() - t0, 3)}
    took = round(time.time() - t0, 3)
    after, (wire1, wait1) = looked(node)
    ran = lambda m: after.get(f"pondra_{m}_queries_total", 0) > before.get(f"pondra_{m}_queries_total", 0)
    how = "shuffled" if ran("shuffled") else "gathered" if ran("spread") else "one node"
    return {"s": took, "rows": rows, "how": how, "wire_mb": round((wire1 - wire0) / 1e6, 1), "wait_s": round(wait1 - wait0, 3)}


def best(runs):
    ok = [r for r in runs if "error" not in r]
    return min(ok, key=lambda r: r["s"]) if ok else runs[-1]


def flagged(one_s, at_once_s):
    """Whether a query misses the bar: from --bar-from on, a speedup under --bar-query; below it, a spread slower past --slack.
    (A small query spread slower than on one node, past run-to-run noise: the guard spread what it should have kept.)"""
    if one_s >= A.bar_from:
        return at_once_s > 0 and one_s / at_once_s < A.bar_query
    return at_once_s > one_s * (1 + A.slack) + A.slack_s


def scaling(results, nodes):
    """Speedup and efficiency over one node, each query's (into its row) and the suite's, against the bar."""
    ok = {k: r for k, r in results.items() if "error" not in r and r["at_once_s"] > 0}
    for r in ok.values():
        r["speedup"] = round(r["one_node_s"] / r["at_once_s"], 2)
        r["efficiency"] = round(r["speedup"] / nodes, 2)
    one, spread = sum(r["one_node_s"] for r in ok.values()), sum(r["at_once_s"] for r in ok.values())
    speedup = round(one / spread, 2) if spread else None
    big = {k: r for k, r in ok.items() if r["one_node_s"] >= A.bar_from}
    under = sorted((k for k, r in big.items() if flagged(r["one_node_s"], r["at_once_s"])), key=lambda k: ok[k]["speedup"])
    small = sorted((k for k, r in ok.items() if k not in big and flagged(r["one_node_s"], r["at_once_s"])), key=lambda k: ok[k]["speedup"])
    return {"speedup": speedup, "efficiency": speedup and round(speedup / nodes, 2), "under_bar": {k: ok[k]["speedup"] for k in under},
            "small_slower": {k: ok[k]["speedup"] for k in small}, "held": len(big),
            "scales": bool(speedup and speedup >= A.bar_suite and not under and not small),
            "bar": {"suite": A.bar_suite, "query": A.bar_query, "from_s": A.bar_from}}


def report(path):
    out = json.load(open(path))
    s = scaling(out["queries"], out["nodes"])
    for k, r in out["queries"].items():
        if "speedup" in r:
            print(f"{k:<5} one node {r['one_node_s']:>8.2f}s  {out['nodes']} nodes {r['at_once_s']:>8.2f}s  x{r['speedup']:<5} efficiency {r['efficiency']:.2f}"
                  f"{'  UNDER ' + str(A.bar_query) + 'x' if k in s['under_bar'] else '  SMALL, SLOWER SPREAD' if k in s['small_slower'] else ''}")
    print(json.dumps({"suite": out["suite"], "nodes": out["nodes"]} | s))


def one_round(sql, r, head, stepped, ones, at_once, steps):
    """One round of runs: a run on one node, then the spread ones in turn (swapped by round index: one node first, then the other)."""
    ones.append(timed(head, sql, 0))
    for which in ((at_once, head), (steps, stepped))[:: 1 if r % 2 == 0 else -1]:
        which[0].append(timed(which[1], sql, 1))


def main():
    global NODES
    if A.report:
        return report(A.report)
    if not A.nodes:
        sys.exit("--nodes, or --report")
    NODES = A.nodes.split(",")
    head, stepped = NODES[0], NODES[A.stepped_at]
    deadline = time.time() + 600
    while len(driver.joined(NODES)) < len(NODES):
        if time.time() > deadline:
            sys.exit(f"only {driver.joined(NODES)} of {NODES} joined")
        time.sleep(2)
    out = {"suite": A.suite, "nodes": len(NODES), "stepped_at": A.stepped_at, "runs": A.runs}
    if A.load:
        t0 = time.time()
        for t in TABLES[A.suite]:
            subprocess.run([A.bin, "sql", "--dir", A.lake, f"CREATE TABLE {t} AS SELECT * FROM '{os.path.join(A.load, t)}.parquet'"], check=True)
            print(f"loaded {t} ({time.time() - t0:.0f} s)", flush=True)
        out["load_s"] = round(time.time() - t0, 1)
        out["settle_s"] = driver.settle(NODES)
    qs = queries(A.suite, A.queries)
    if A.only:
        qs = {k: v for k, v in qs.items() if k.lstrip("q") in A.only.split(",")}
    results = {}
    for name, sql in qs.items():
        ones, at_once, steps = [], [], []
        for r in range(A.runs):
            one_round(sql, r, head, stepped, ones, at_once, steps)
        one, a = best(ones), best(at_once)
        again = 0
        # (a query the bar flags runs again: its first spread runs read cold slices, so they looked slower than they are)
        if "error" not in one and "error" not in a and flagged(one["s"], a["s"]):
            for r in range(A.runs, A.runs + A.again):
                one_round(sql, r, head, stepped, ones, at_once, steps)
            again = A.again
            one, a = best(ones), best(at_once)
        s = best(steps)
        served = [timed(head, sql, None) for _ in range(A.served)]  # (after both ways ran: the guard has learned them)
        v = best(served) if served else None
        err = next((x["error"] for x in (one, a, s, v) if x and "error" in x), None)
        same = err is None and driver.same(one["rows"], a["rows"]) and driver.same(one["rows"], s["rows"]) and (v is None or driver.same(one["rows"], v["rows"]))
        slower = err is None and a["s"] > s["s"] * (1 + A.slack) + A.slack_s
        r = results[name] = {"one_node_s": one["s"], "at_once_s": a["s"], "stepped_s": s["s"], "how": a.get("how"), "stepped_how": s.get("how"),
                             "same": same, "slower": slower, "at_once_over_stepped": round(a["s"] / max(s["s"], 0.001), 2),
                             "wire_mb": a.get("wire_mb"), "wait_s": a.get("wait_s"), "stepped_wire_mb": s.get("wire_mb"), "stepped_wait_s": s.get("wait_s"),
                             "one_node_runs": [x["s"] for x in ones], "at_once_runs": [x["s"] for x in at_once], "stepped_runs": [x["s"] for x in steps]}
        if v:
            r |= {"served_s": v["s"], "served_how": v.get("how"), "served_runs": [x["s"] for x in served]}
        if again:
            r["again"] = again
        if err:
            r["error"] = err
        over = f"  x{one['s'] / a['s']:.2f} over one node" if err is None and a["s"] else ""
        more = f" (+{again} runs)" if again else ""
        as_served = f"  served {v['s']:.2f}s {v.get('how', '-')}" if v else ""
        print(f"{name:<4} one node {one['s']:>8.2f}s  at once {a['s']:>8.2f}s {a.get('how', '-'):<9} one after another {s['s']:>8.2f}s {s.get('how', '-'):<9} "
              f"x{r['at_once_over_stepped']:<5} same={same}{over}{as_served}{more}{'  SLOWER' if slower else ''}{'  ' + err[:120] if err else ''}", flush=True)
        json.dump(out | {"queries": results}, open(A.out, "w"), indent=1)  # (as it goes: a run cut short keeps what it had)
    ok = {k: r for k, r in results.items() if "error" not in r}
    total = lambda key: round(sum(r.get(key, 0) for r in ok.values()), 2)
    out |= {"queries": results, "one_node_s": total("one_node_s"), "at_once_s": total("at_once_s"), "stepped_s": total("stepped_s"), "served_s": total("served_s"),
            "shuffled": sum(r["how"] == "shuffled" for r in ok.values()), "slower": [k for k, r in ok.items() if r["slower"]],
            "not_same": [k for k, r in ok.items() if not r["same"]], "errors": {k: r["error"] for k, r in results.items() if "error" in r},
            "metrics": {n: driver.metrics(n) for n in NODES}}
    out["scaling"] = scaling(results, len(NODES))
    json.dump(out, open(A.out, "w"), indent=1)
    print(json.dumps({k: v for k, v in out.items() if k not in ("queries", "metrics")}))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--nodes", help="host:port of every node, comma-separated; node 0 runs its shuffles' steps at once")
    ap.add_argument("--report", help="print how a run already made scales (its gate.json), and run nothing")
    ap.add_argument("--bar-suite", type=float, default=2.0, help="the suite's speedup over one node to reach")
    ap.add_argument("--bar-query", type=float, default=1.2, help="the speedup over one node no query may be under")
    ap.add_argument("--bar-from", type=float, default=1.0, help="seconds on one node from which a query is held to --bar-query")
    ap.add_argument("--stepped-at", type=int, default=1, help="the node (its index in --nodes) started with PONDRA_DEBUG_STEPPED=1")
    ap.add_argument("--suite", choices=sorted(TABLES), default="tpch")
    ap.add_argument("--queries", default=os.path.join(HERE, "..", "bench", "tpch-queries"))
    ap.add_argument("--load", help="make the suite's tables from DIR/<table>.parquet first")
    ap.add_argument("--lake", help="the nodes' lake (for --load)")
    ap.add_argument("--bin", default="./pondra", help="a pondra binary (for --load)")
    ap.add_argument("--runs", type=int, default=2)
    ap.add_argument("--served", type=int, default=2, help="runs as a client asks it (no ?spread=), after the others: the guard's choice")
    ap.add_argument("--again", type=int, default=2, help="more runs of a query the bar flags (under it, or small and slower spread) before it counts")
    ap.add_argument("--only", default="", help="query numbers, comma-separated")
    ap.add_argument("--timeout", type=int, default=900, help="s a query may take")
    ap.add_argument("--slack", type=float, default=0.10)
    ap.add_argument("--slack-s", type=float, default=0.2)
    ap.add_argument("--out", default="gate.json")
    A = ap.parse_args()
    main()
