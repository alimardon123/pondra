#!/usr/bin/env python3
"""J8's measure: one big by-key run of a GROUP BY over a join, split over the members or not (step 11, J7's split).

  split_run.py --nodes 100.64.0.1:8080,100.64.0.2:8080,100.64.0.3:8080 [--sellers 4000000] [--per 4] [--chunks 40]
               [--touched 250000] [--name sr]

A view kept by key (`count(DISTINCT …)` needs every row of a group) over `bids JOIN sellers`, grouped by seller. Bids are
loaded in `--chunks` INSERTs of contiguous sellers, so each file spans a narrow range of them and the run weighs its
change from those spans (J8 P9) rather than running whole. Then one INSERT gives the first `--touched` sellers a bid each,
the lake is settled, and REFRESH MATERIALIZED VIEW makes the one run that works those groups out again. The view moves on
a daily SCHEDULE, so no tick runs meanwhile.

Whether the run splits is the nodes' own setting, read from their environment: PONDRA_SPLIT_KEYS=1 on every node splits
any by-key run over the members that work runs, one a machine (`rerun::split`; nodes sharing a machine split only with
PONDRA_SPLIT_ON_ONE_MACHINE=1 too); unset, it is worked out whole on the member that took it.
The A/B (nodes restarted with and without it, ABBA) is the caller's. Each node's PONDRA_TRACE_RERUN lines (its stderr) say
where the time went: the touched keys, then their rows worked out.

Prints one JSON line: the REFRESH's wall time, the run's (its row in pondra.runs), its `why` (a split one names its parts),
the touched keys, whether the view equals its query afterwards, and each node's counters that moved over the REFRESH
(/metrics: object reads, files scanned, wire and shuffle bytes, runs taken). /metrics has no bytes-read-by-source counter
(base/src/requests.rs counts those per statement), so bytes read are the object reads' and files' counts here.

Export the nodes' PONDRA_ADMIN_TOKEN first: `driver.call` sends it. Run it against a fresh lake: it makes its tables
under `--name`.
"""
import argparse, json, os, sys, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "actions"))
import driver  # (call, metrics, settle, answers, joined: nothing runs on import)

KEPT = ("pondra_object_requests_total", "pondra_files_scanned_total", "pondra_files_skipped_total", "pondra_wire_bytes_total",
        "pondra_shuffle_received_bytes_total", "pondra_view_runs_away_total", "pondra_queries_total")


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--nodes", required=True, help="every node, ip:port, comma-separated")
    p.add_argument("--sellers", type=int, default=4_000_000)
    p.add_argument("--per", type=int, default=4, help="bids a seller has before the run")
    p.add_argument("--chunks", type=int, default=40, help="INSERTs the bids are loaded in, each a contiguous range of sellers")
    p.add_argument("--touched", type=int, default=250_000, help="sellers the measured write gives a bid each: the run's keys")
    p.add_argument("--name", default="sr", help="prefix of its tables and view")
    a = p.parse_args()
    nodes = a.nodes.split(",")
    assert a.sellers % a.chunks == 0 and a.touched <= a.sellers, "--sellers is a multiple of --chunks, --touched at most it"
    t0 = time.time()
    while driver.joined(nodes) != set(nodes):
        if time.time() - t0 > 300:
            sys.exit(f"not every node joined: {sorted(driver.joined(nodes))}")
        time.sleep(1)
    lead = next((n for n in nodes if (driver.answers(n) or {}).get("role") == "leader"), nodes[0])
    q = lambda sql: driver.call(lead, "POST", "/sql", sql.encode(), timeout=4 * 3600)
    sellers, bids, view = f"{a.name}_sellers", f"{a.name}_bids", f"{a.name}_by_seller"
    query = (f"SELECT s.id AS seller, s.region, count(DISTINCT b.price) AS prices, sum(b.price) AS total "
             f"FROM {bids} b JOIN {sellers} s ON b.seller = s.id GROUP BY s.id, s.region")
    load = time.time()
    q(f"CREATE TABLE {sellers} (id BIGINT, region BIGINT)")
    q(f"CREATE TABLE {bids} (auction BIGINT, seller BIGINT, price BIGINT)")
    q(f"INSERT INTO {sellers} SELECT value, value % 97 FROM generate_series(0, {a.sellers - 1})")
    step = a.sellers // a.chunks * a.per  # (bids a chunk: its sellers', in seller order)
    for i in range(a.chunks):
        q(f"INSERT INTO {bids} SELECT value, value / {a.per}, (value * 7919) % 1009 FROM generate_series({i * step}, {(i + 1) * step - 1})")
    settled = driver.settle(nodes)
    q(f"CREATE MATERIALIZED VIEW {view} SCHEDULE '1 day' AS {query}")
    ran = lambda: q(f"SELECT count(*) AS n FROM pondra.runs WHERE routine = '{view}' AND status <> 'running'")[0]["n"]
    while ran() == 0:  # (its first run: every group worked out)
        if time.time() - load > 4 * 3600:
            sys.exit(f"{view}'s first run didn't end")
        time.sleep(2)
    base = a.sellers * a.per
    q(f"INSERT INTO {bids} SELECT {base} + value, value, (value * 7919) % 1013 FROM generate_series(0, {a.touched - 1})")
    settled += driver.settle(nodes)
    loaded = round(time.time() - load, 1)
    before = {n: driver.metrics(n) for n in nodes}
    runs = ran()
    t = time.time()
    q(f"REFRESH MATERIALIZED VIEW {view}")  # (it waits for the view's run: `rerun::refresh_here`)
    wall = round(time.time() - t, 3)
    after = {n: driver.metrics(n) for n in nodes}
    while ran() == runs:  # (its row is written as the run ends; a minute's commit-started runs fold, a REFRESH's don't)
        time.sleep(1)
    row = q(f"SELECT started, ended, why, node, status, error FROM pondra.runs WHERE routine = '{view}' ORDER BY started DESC LIMIT 1")[0]
    ms = lambda s: time.mktime(time.strptime(s[:19], "%Y-%m-%dT%H:%M:%S")) + float("0" + s[19:].rstrip("Z"))
    print_check = "SELECT count(*) AS n, sum(prices) AS p, sum(total) AS t, sum(seller * prices + total) AS mix FROM ({}) x"
    same = q(print_check.format(f"SELECT * FROM {view}")) == q(print_check.format(query))
    moved = {n: {k: round(after[n].get(k, 0) - before[n].get(k, 0)) for k in after[n]
                 if k.split("{")[0] in KEPT and after[n].get(k, 0) != before[n].get(k, 0)} for n in nodes}
    print(json.dumps({"nodes": len(nodes), "leader": lead, "sellers": a.sellers,
                      "bids": base + a.touched, "touched_keys": a.touched, "refresh_s": wall,
                      "run_s": round(ms(row["ended"]) - ms(row["started"]), 3) if row.get("ended") else None,
                      "status": row["status"], "error": row.get("error"), "why": row.get("why"), "split": "split over" in (row.get("why") or ""),
                      "logged_on": row.get("node"), "same": same, "loaded_s": loaded, "settled_s": settled, "moved": moved}))
    return 0 if same and row["status"] == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())
