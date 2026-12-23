#!/usr/bin/env python3
"""Hot keys in a shuffled join: the answers don't change, and the work is shared out.

  skew_check.py [--rows 2000000] [--nodes 3] [--late-mb 1] [--s3]
  PONDRA_DEBUG_STEPPED=1 skew_check.py ...   # the shuffles' steps one after another, not at once

Three nodes; a fact table whose key is 0 in half its rows (the rest spread over 100,000 keys), and
a dimension table with every key (0 three times). Both are sliced (`PONDRA_BROADCAST_MB=0`) and
DataFusion is told never to collect a side, so the joins are shuffled by key and one node gets
key 0. The same queries run twice: with hot partitions shared out (`PONDRA_SKEW_MB=1`) and
without (a threshold nothing reaches). What this proves:

- every answer equals one node's, both ways: an inner join, a LEFT JOIN keeping the fact rows, a
  semi join (IN), an aggregation by the join key and an EXCEPT ALL over it (whose partitions must not be shared out), and a
  join whose hot key is on its build side (table h: key 0 in 99% of its rows, against f's few rows of key 0 outside the hot half);
- with sharing, hot partitions were shared out (`pondra_skew_splits_total`), and the busiest node
  read much less than without (`pondra_shuffle_received_bytes_total`: busiest over average, over the queries above).
  Each query's time both ways is in the report (`spread_secs`; `hot_keys` puts the hot ones side by side): at the
  default rows they are tenths of a second, so they are shown, not checked (redesign step 11d: no slower than the split).

A join whose build side is a few keys the planner can't see reports the bytes it shuffled: its probe side's rows are
filtered by every member's build keys before they move (step 11.8). One after another, its probe step starts with them;
at once (11.8b), they reach it while it runs, and a probe step the plan expects four times its build side or more waits
for them first (up to 10 s), so the rows that match none stay home either way. Past an in-list (20,000 keys), the keys
go as a Bloom filter, which keeps those rows home too.

Then once more with `PONDRA_BROADCAST_MB=1` (`--late-mb`; redesign step 11, piece 11.7): a join the plan shuffles
both sides of (the options never collect a side), but whose filtered side comes out a few
thousand rows, goes broadcast after all (`pondra_shuffle_joins_broadcast_total`), its answer
unchanged; both runs' times for it are in the report. Its side is about 0.25 MB a million rows of f, so past 4M
rows give the cap with it: `--rows 20000000 --late-mb 8`.
"""
import argparse, itertools, json, os, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness
from harness import Node, call
from shuffle_spill import metrics

RUNS = itertools.count()
PLANTED = "a small side planned big"
FILTERED = "a few build keys"
HOT_BUILD = "a hot key on the build side"
MANY = "20,000 build keys"
QUERIES = {
    "inner join": "SELECT count(*) AS n, sum(f.v * d.w) AS s FROM f JOIN d ON f.k = d.k",
    "LEFT JOIN": "SELECT count(*) AS n, count(d.w) AS m FROM f LEFT JOIN d ON f.k = d.k AND d.w < 50",
    "IN": "SELECT count(*) AS n FROM f WHERE k IN (SELECT k FROM d WHERE w % 2 = 0)",
    "grouped by the key": "SELECT f.k, count(*) AS n FROM f JOIN d ON f.k = d.k GROUP BY f.k ORDER BY n DESC, f.k LIMIT 5",
    # (h, a twentieth of f's rows, is the smaller side and so the build; its key 0 is hot, and f brings only the few
    # rows of key 0 among ids under 10: the hot partition is the build side's)
    HOT_BUILD: "SELECT count(*) AS n, sum(h.w) AS s FROM f JOIN h ON f.k = h.k WHERE f.k <> 0 OR f.id < 10",
    # (one side planned big, a slice of f, that comes out small: what step 11.7 sends whole after all; the last one)
    # (by k, which no slicing by ranges serves, and not the hot key 0, so the shuffled run isn't slow for that; 1,500 keys
    # over all of k's range, too many for a join filter's in-list; since 12-03 they filter f's rows as a Bloom filter)
    PLANTED: "SELECT count(*) AS n, sum(f.v) AS s FROM f JOIN (SELECT k FROM f WHERE (id * 7919) % 1000 < 30) g ON f.k = g.k WHERE f.k <> 0",
    # (a build side of 40 keys the planner can't see, spread over all of them and not the hot key 0: its merged keys
    # filter f's rows before they are shuffled, step 11.8)
    FILTERED: "SELECT count(*) AS n, sum(f.v) AS s FROM f JOIN (SELECT k FROM d WHERE (k * 7919) % 100000 BETWEEN 1 AND 40) g ON f.k = g.k",
    # (20,000 of them: past an in-list's 128 KB, so they go as a Bloom filter, and a fifth of f's rows away from the hot
    # key match one, a tenth of all; TPC-H q22's 63 K customers against 15 M orders, 12-03)
    MANY: "SELECT count(*) AS n, sum(f.v) AS s FROM f JOIN (SELECT k FROM d WHERE (k * 7919) % 100000 BETWEEN 1 AND 20000) g ON f.k = g.k",
    # (a row's copies counted over a join: they have to be on one node, so neither its hot partition is shared out nor its
    # small side sent whole; after the others, whose hot partitions are. The other side has each key as often, or nearly, as the join: more often than one node's share of it)
    "copies over a hot key": "SELECT count(*) AS n FROM (SELECT f.k FROM f JOIN d ON f.k = d.k EXCEPT ALL (SELECT k FROM f UNION ALL SELECT k FROM f)) e",
    "copies over a small side": "SELECT count(*) AS n FROM (SELECT f.k FROM f JOIN (SELECT k FROM f WHERE (id * 7919) % 1000 < 30 AND id < 100000) g ON f.k = g.k WHERE f.k <> 0 EXCEPT ALL SELECT k FROM f WHERE k <> 0) e",
}


def caught_up(port, wait=90):
    """A node's metrics once it answers them: a follower just started answers 503 until it has caught up with its leader."""
    deadline = time.time() + wait
    while True:
        try:
            return metrics(port)
        except RuntimeError as e:
            if not str(e).startswith("503") or time.time() > deadline:
                raise
            time.sleep(0.5)


def run(lake, skew_mb, first, broadcast_mb=0):
    scratch = os.path.join(harness.tempfile.gettempdir(), f"pondra-skew-{os.getpid()}")
    env = lambda i: {"PONDRA_SKEW_MB": str(skew_mb), "PONDRA_BROADCAST_MB": str(broadcast_mb), "PONDRA_CACHE_DIR": f"{scratch}/{i}",
                     "PONDRA_SQL_OPTIONS": "datafusion.optimizer.hash_join_single_partition_threshold=0,datafusion.optimizer.hash_join_single_partition_threshold_rows=0"}
    nodes = [Node(lake, A.port + i, env=env(i), memory_gb=1.5, tier_secs=0).start() for i in range(A.nodes)]
    port = A.port
    deadline = time.time() + 90
    while len(call(port, "GET", "/stats").get("nodes", [])) < A.nodes and time.time() < deadline:
        time.sleep(0.5)
    if first:
        call(port, "POST", "/sql", b"CREATE TABLE f (id BIGINT, k BIGINT, v DOUBLE)")
        call(port, "POST", "/sql", b"CREATE TABLE d (k BIGINT, w BIGINT)")
        for i in range(0, A.rows, 500_000):
            call(port, "POST", "/sql", f"INSERT INTO f SELECT value + {i}, CASE WHEN value % 2 = 0 THEN 0 ELSE (value * 7919) % 100000 + 1 END, (value % 13) * 1.0 FROM generate_series(1, 500000)".encode(), timeout=3600)
        call(port, "POST", "/sql", b"INSERT INTO d SELECT value, value % 97 FROM generate_series(0, 100000)")
        call(port, "POST", "/sql", b"INSERT INTO d VALUES (0, 1), (0, 2)")
        call(port, "POST", "/sql", b"CREATE TABLE h (k BIGINT, w BIGINT)")
        call(port, "POST", "/sql", f"INSERT INTO h SELECT CASE WHEN value % 100 = 0 THEN (value * 7919) % 100000 + 1 ELSE 0 END, value % 97 FROM generate_series(1, {A.rows // 20})".encode())
        call(port, "POST", "/tier", timeout=3600)
    before = [caught_up(A.port + i) for i in range(A.nodes)]
    out, secs, moved = {}, {}, {}
    received = lambda: sum(metrics(A.port + i).get("pondra_shuffle_received_bytes_total", 0) for i in range(A.nodes))
    for name, sql in QUERIES.items():
        if name == PLANTED:  # (it and the ones after it, their bytes apart: no hot partition of theirs is shared out)
            hot = [metrics(A.port + i) for i in range(A.nodes)]
        once = lambda: (sql + f" -- {next(RUNS)}").encode()
        one = call(port, "POST", "/sql?spread=0", once(), timeout=3600)
        began, was = time.time(), received()
        many = call(port, "POST", "/sql?spread=1", once(), timeout=3600)
        secs[name] = round(time.time() - began, 2)
        moved[name] = round((received() - was) / 1e6, 2)
        out[name] = one == many if "ORDER BY" in sql else sorted(map(json.dumps, one)) == sorted(map(json.dumps, many))
    after = [metrics(A.port + i) for i in range(A.nodes)]
    got = lambda m: [a.get(f"pondra_{m}", 0) - b.get(f"pondra_{m}", 0) for a, b in zip(after, before)]
    read = [h.get("pondra_shuffle_received_bytes_total", 0) - b.get("pondra_shuffle_received_bytes_total", 0) for h, b in zip(hot, before)]
    # (a shuffle whose steps ran at once and was given up whole, run again one step after another: `spmd::at_once`)
    reruns = sum(v - before[0].get(k, 0) for k, v in after[0].items() if k.startswith("pondra_shuffle_reruns_total"))
    for n in nodes:
        n.kill()
    harness.subprocess.run(["rm", "-rf", scratch])
    return {"same": out, "splits": sum(got("skew_splits_total")), "broadcast": sum(got("shuffle_joins_broadcast_total")), "filters": sum(got("shuffle_join_filters_total")), "moved_mb": moved, "read_mb": [round(r / 1e6, 1) for r in read],
            "busiest_over_average": round(max(read) * len(read) / max(sum(read), 1), 2), "reruns": reruns, "spread_secs": secs}


def main():
    lake = harness.new_lake()
    without = run(lake, 1 << 20, True)
    shared = run(lake, 1, False)
    late = run(lake, 1 << 20, False, broadcast_mb=A.late_mb)
    checks = {
        "every answer equals one node's, without sharing": all(without["same"].values()),
        "every answer equals one node's, with hot partitions shared out": all(shared["same"].values()),
        "hot partitions were shared out": shared["splits"] > 0 and without["splits"] == 0,
        # (0.2: since the join filters (step 11.8, 12-03) the run without sharing moves less, its busiest share 1.56 at 2M
        # rows with h's join among the hot ones, against ADR-016's 1.95; shared out 1.24, where it was. The cap of 1.4 fails
        # a loss in sharing itself, whatever the run without it does: L2's review)
        "the busiest node read much less": shared["busiest_over_average"] < min(without["busiest_over_average"] - 0.2, 1.4),
        "no shuffle was given up and run again": without["reruns"] == 0 and shared["reruns"] == 0 and late["reruns"] == 0,
        "every answer equals one node's, with joins gone broadcast after all": all(late["same"].values()),
        "a join went broadcast after all only where a side under the cap may": late["broadcast"] > 0 and without["broadcast"] == 0 and shared["broadcast"] == 0,
    }
    # (steps all at once unless PONDRA_DEBUG_STEPPED=1 steps them: run both ways, the answers and shares are the same)
    stepped = os.environ.get("PONDRA_DEBUG_STEPPED") == "1"
    checks["a join's probe side took every member's build keys as one filter"] = without["filters"] > 0
    # (its probe step starts with them; at once, it waits for them: `spmd::waits`)
    checks["a few build keys: the probe rows that match none stayed home"] = without["moved_mb"][FILTERED] < without["moved_mb"]["inner join"] / 10
    checks["20,000 build keys, as a Bloom filter: the probe rows that match none stayed home"] = without["moved_mb"][MANY] < without["moved_mb"]["inner join"] / 4
    result = {"rows": A.rows, "steps": "one after another" if stepped else "at once", "without": without, "shared_out": shared, "broadcast_after_all": late,
              "planted_secs": {"shuffled": without["spread_secs"][PLANTED], "broadcast after all": late["spread_secs"][PLANTED]},
              "hot_keys": {q: {"without": without["spread_secs"][q], "shared out": shared["spread_secs"][q]} for q in ("inner join", "LEFT JOIN", "IN", HOT_BUILD)},
              "few_build_keys": {"moved_mb": without["moved_mb"][FILTERED], "secs": without["spread_secs"][FILTERED], "filters": without["filters"]},
              "many_build_keys": {"moved_mb": without["moved_mb"][MANY], "secs": without["spread_secs"][MANY]}, "checks": checks, "ok": all(checks.values())}
    print(json.dumps(result, indent=1))
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=2_000_000)
    ap.add_argument("--nodes", type=int, default=3)
    ap.add_argument("--port", type=int, default=8170)
    ap.add_argument("--late-mb", type=int, default=1, help="the last run's PONDRA_BROADCAST_MB: over the planted side, under f's (8 for 20M rows)")
    ap.add_argument("--s3", action="store_true")
    ap.add_argument("--keep", action="store_true")
    A = ap.parse_args()
    harness.A = A
    main()
