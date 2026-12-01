#!/usr/bin/env python3
"""B1d: a view's first fill, bigger than any node's memory, on one node and spread over the cluster
(li1130 B1), into one fills.json.

  fills.py --hosts hosts.internal.txt --env env.sh [--tb 1] [--ks 3,1] [--views per_id,halves]
  fills.py --local [--nodes 3] [--gb 2]          the kit's plumbing on this machine: nodes on 127.0.0.1
  fills.py … --dry-run                           print the plan and every command; run nothing

Run it on the client VM (gcp.sh sync), as scale.py is: the same hosts, env.sh and cluster.sh. First
the source, `big (id BIGINT, k BIGINT, body VARCHAR)`, 208 bytes a row as rows (192 of them md5
text, which no codec squeezes much), made in chunks of `--chunk` rows by every node at once, each
chunk an INSERT of its own job (`/insert/big?job=fills-<i>`), so a run started again skips what
is already in. Then, for each k in --ks, the first k hosts are started, and each view's first
fill is timed, from CREATE MATERIALIZED VIEW to its run's end in pondra.runs:

  per_id   a GROUP BY of --groups groups (a spread fill: every node writes its share, B1c)
  halves   every other row, as it is (a row-by-row view: streamed from the leader, B1a)

For each: the seconds, whether it was spread, every node's peak resident memory over the fill
(VmHWM, reset before each view; the check queries come after it is read), and whether the view
holds exactly what its query gives (its sums, against the query's own, worked out once). The
views are dropped before the next k.

A pass: every fill ends `ok`, every view == its query, no node over its memory line (none
stopped or killed), per_id spread at k > 1, and each node's peak flat in the data's size (run a
smaller --tb to compare).

Export the same `PONDRA_ADMIN_TOKEN` as env.sh's before running it: `driver.call` sends it.
"""
import argparse, json, os, shlex, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(HERE, "actions"))
sys.path.insert(0, HERE)
import driver  # (call, metrics, settle: nothing runs on import)
import scale  # (Cloud, Local, form, wait: they read scale.A, set below)

ROW_BYTES = 8 + 8 + 192
BODY = " || ".join(f"md5(CAST(value * {m} + {a} AS VARCHAR))" for m, a in ((1, 0), (7, 1), (13, 2), (31, 3), (97, 4), (101, 5)))
VIEWS = {
    "per_id": ("SELECT id % {groups} AS g, count(*) AS c, max(body) AS m FROM big GROUP BY id % {groups}",
               "SELECT count(*) AS c, sum(c) AS n, sum(length(m)) AS b, max(m) AS top FROM {view}"),
    "halves": ("SELECT id, k, body FROM big WHERE id % 2 = 0",
               "SELECT count(*) AS c, sum(id % 1000003) AS s, sum(length(body)) AS b FROM {view}"),
}


def sh(*cmd, capture=False):
    return scale.sh(*cmd, capture=capture)


def q(node, sql, timeout=4 * 3600):
    return driver.call(node, "POST", "/sql", sql.encode(), timeout=timeout)


class Memory:
    """Every node's peak resident memory: /proc/<pid>/status's VmHWM, which `clear_refs` 5 sets back to
    what it holds now. Over ssh on the cloud's hosts; a local node's process directly."""
    def __init__(self, cluster):
        self.cluster = cluster

    def _local(self, k, what):
        out = []
        for p in self.cluster.procs[:k]:
            if what == "reset":
                try:
                    open(f"/proc/{p.pid}/clear_refs", "w").write("5")
                except OSError:
                    pass
                out.append(0)
            else:
                out.append(next((int(l.split()[1]) << 10 for l in open(f"/proc/{p.pid}/status") if l.startswith(what + ":")), 0))
        return out

    def _cloud(self, k, what):
        cmd = {"reset": "echo 5 > /proc/$(pgrep -x pondra)/clear_refs; echo 0",
               "VmHWM": "grep VmHWM /proc/$(pgrep -x pondra)/status", "VmRSS": "grep VmRSS /proc/$(pgrep -x pondra)/status"}[what]
        out = []
        for login, _ in self.cluster.hosts[:k]:
            got = sh("ssh", "-n", login, cmd, capture=True) or "0 0"
            nums = [w for w in got.split() if w.isdigit()]
            out.append(int(nums[0]) << 10 if nums and what != "reset" else 0)
        return out

    def read(self, k, what):
        return (self._local if A.local else self._cloud)(k, what)


def generate(nodes, rows):
    """`big` made in chunks by every node at once, chunk i on node i % len(nodes); a chunk already in (its job a
    duplicate) is skipped. Returns the seconds and what each chunk took."""
    if A.dry_run:
        scale.note(f"CREATE TABLE IF NOT EXISTS big (id BIGINT, k BIGINT, body VARCHAR), then {rows:,} rows in chunks of {A.chunk:,} over {len(nodes)} nodes at once:")
        scale.note(f"  POST /insert/big?job=fills-<i>  SELECT value AS id, value % 1000 AS k, {BODY} AS body FROM range(lo, hi)")
        return {}
    q(nodes[0], "CREATE TABLE IF NOT EXISTS big (id BIGINT, k BIGINT, body VARCHAR)")
    chunks = [(i, lo, min(lo + A.chunk, rows)) for i, lo in enumerate(range(0, rows, A.chunk))]
    took, failed = {}, []
    def node_part(j, node):
        for i, lo, hi in chunks[j::len(nodes)]:
            t0 = time.time()
            sql = f"SELECT value AS id, value % 1000 AS k, {BODY} AS body FROM range({lo}, {hi})"
            for attempt in range(3):  # (a retry of a job that went in is a duplicate: nothing is written twice)
                try:
                    r = driver.call(node, "POST", f"/insert/big?job=fills-{i}", sql.encode(), timeout=4 * 3600)
                    took[i] = {"node": node, "s": round(time.time() - t0, 1), "duplicate": bool(r.get("duplicate"))}
                    break
                except Exception as e:
                    if attempt == 2:
                        failed.append((i, str(e)[:300]))
                    time.sleep(10)
            print(f"  chunk {i + 1}/{len(chunks)} on {node}: {took.get(i, {}).get('s')} s", flush=True)
    t0 = time.time()
    threads = [threading.Thread(target=node_part, args=(j, n)) for j, n in enumerate(nodes)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if failed:
        sys.exit(f"chunks failed: {failed}")
    secs = round(time.time() - t0, 1)
    driver.settle(nodes)
    count = q(nodes[0], "SELECT count(*) AS n FROM big")[0]["n"]
    if count != rows:
        sys.exit(f"big holds {count:,} rows, not {rows:,}")
    new = [c for c in took.values() if not c["duplicate"]]
    return {"s": secs, "chunks": len(chunks), "made": len(new), "rows_per_s": round(sum(A.chunk for _ in new) / secs) if new and secs else None,
            "table": tables_row(nodes[0])}


def tables_row(node):
    """What pondra.tables says of `big` (its files and bytes), as it says it."""
    try:
        return next((r for r in q(node, "SELECT * FROM pondra.tables") if r.get("name") == "big"), None)
    except Exception as e:
        return str(e)[:300]


def fill(nodes, k, name, text, check, want, mem):
    """One view's first fill on `nodes`: its seconds, how it ran, every node's peak, and whether it == its query."""
    head = nodes[0]
    if A.dry_run:
        scale.note(f"reset each node's VmHWM; CREATE MATERIALIZED VIEW {name} AS {text}; wait for its run in pondra.runs; read each node's VmHWM")
        scale.note(f"compare {check.format(view=name)} with the query's own; DROP MATERIALIZED VIEW {name}")
        return {}
    ended = lambda: q(head, f"SELECT count(*) AS n FROM pondra.runs WHERE routine = '{name}' AND status <> 'running'")[0]["n"]
    before, shuffled0 = ended(), driver.metrics(head).get("pondra_shuffled_queries_total", 0)
    stopped0 = sum(driver.metrics(n).get("pondra_queries_stopped_for_memory_total", 0) for n in nodes)
    mem.read(k, "reset")
    start = mem.read(k, "VmRSS")
    t0 = time.time()
    q(head, f"CREATE MATERIALIZED VIEW {name} AS {text}")
    scale.wait(lambda: ended() > before, A.max_fill_hours * 3600, f"{name}'s fill to end")
    secs = round(time.time() - t0, 1)
    peak = mem.read(k, "VmHWM")  # (before the checks' own queries)
    run = q(head, f"SELECT status, notices, error, node, started, ended FROM pondra.runs WHERE routine = '{name}' AND status <> 'running' ORDER BY started DESC LIMIT 1")[0]
    got = q(head, check.format(view=name))
    stopped = sum(driver.metrics(n).get("pondra_queries_stopped_for_memory_total", 0) for n in nodes) - stopped0
    out = {"s": secs, "run": run, "spread": driver.metrics(head).get("pondra_shuffled_queries_total", 0) > shuffled0, "peak_mb": [p >> 20 for p in peak],
           "rss_at_start_mb": [r >> 20 for r in start], "stopped_for_memory": stopped, "same": driver.same(got, want), "got": got}
    q(head, f"DROP MATERIALIZED VIEW IF EXISTS {name}")
    print(f"{name:<7} k={k} {secs:>9.1f} s  {run['status']:<6} spread={out['spread']!s:<5} peak MB {out['peak_mb']}  same={out['same']}", flush=True)
    return out


def main():
    local = A.local
    work = tempfile.mkdtemp(prefix="fills-local-", dir=A.work) if local else None
    cluster = scale.Local(work) if local else scale.Cloud()
    mem = Memory(cluster)
    rows = int((A.gb * 1e9 if local else A.tb * 1e12) / ROW_BYTES)
    ks = [k for k in A.ks if k <= len(cluster.all)]
    views = {v: VIEWS[v] for v in A.views}
    out = {"mode": "local" if local else "cloud", "rows": rows, "raw_gb": round(rows * ROW_BYTES / 1e9, 1), "ks": ks, "groups": A.groups,
           "serve_flags": None if local else A.serve_flags, "when": time.strftime("%Y-%m-%d %H:%M:%S"), "fills": {}}
    save = lambda: None if A.dry_run else json.dump(out, open(A.out, "w"), indent=1)
    print(f"plan: {'local, ' if local else ''}{rows:,} rows ({out['raw_gb']} GB as rows), views {list(views)}, k = {ks} of {len(cluster.all)} hosts -> {A.out}", flush=True)
    want = {}
    try:
        for k in ks:
            cluster.stop()  # (so that exactly k nodes run)
            if not A.dry_run:
                scale.wait(lambda: not any(scale.alive(n) for n in cluster.all), 120, "the old nodes to stop")
            print(f"== {k} node{'s' * (k > 1)}", flush=True)
            nodes = cluster.start(k if "gen" in out else len(cluster.all))  # (the source is made by every host)
            if not A.dry_run:
                scale.form(nodes)
                driver.settle(nodes)
            if "gen" not in out:
                print("== the source, every node at once", flush=True)
                out["gen"] = generate(nodes, rows)
                save()
                if len(nodes) != k:  # (made on every host; the run itself on k)
                    cluster.stop()
                    if not A.dry_run:
                        scale.wait(lambda: not any(scale.alive(n) for n in cluster.all), 120, "the old nodes to stop")
                    nodes = cluster.start(k)
                    if not A.dry_run:
                        scale.form(nodes)
                        driver.settle(nodes)
            got = out["fills"][str(k)] = {"nodes": nodes}
            for name, (text, check) in views.items():
                text = text.format(groups=A.groups)
                if name not in want and not A.dry_run:  # (the query's own sums, once, spread as the cluster decides)
                    t0 = time.time()
                    want[name] = q(nodes[0], check.format(view=f"({text}) AS v"))
                    got[f"{name}_query_s"] = round(time.time() - t0, 1)
                got[name] = fill(nodes, k, name, text, check, want.get(name), mem)
                save()
        if not A.dry_run:
            fills = [f for r in out["fills"].values() for n, f in r.items() if n in views]
            out["pass"] = {"all_ok": all(f["run"]["status"] == "ok" for f in fills), "all_same": all(f["same"] for f in fills),
                           "none_stopped": all(f["stopped_for_memory"] == 0 for f in fills),
                           "per_id_spread": all(r["per_id"]["spread"] for k, r in out["fills"].items() if int(k) > 1 and "per_id" in r)}
            save()
            print(json.dumps(out["pass"]))
    finally:
        cluster.stop()
        if not local:
            cluster.remove()
            print("the source stays in the bucket until the lake's prefix is deleted (gcp.sh down --bucket)")
        elif not A.keep:
            import shutil
            shutil.rmtree(work, ignore_errors=True)
        else:
            print("kept", work)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--hosts", help="hosts.txt: `user@host private_ip` per line (hosts.internal.txt, on the client VM)")
    ap.add_argument("--env", default="env.sh", help="LAKE, as gcp.sh writes it; cluster.sh sources it on the nodes")
    ap.add_argument("--tb", type=float, default=1.0, help="the source's size as rows, in TB (208 bytes a row)")
    ap.add_argument("--chunk", type=int, default=20_000_000, help="rows an INSERT (about 4 GB as rows)")
    ap.add_argument("--groups", type=int, default=4_000_000, help="per_id's groups")
    ap.add_argument("--ks", default="3,1", help="cluster sizes, in order (those no larger than the hosts given)")
    ap.add_argument("--views", default="per_id,halves", help=f"of {', '.join(VIEWS)}")
    ap.add_argument("--max-fill-hours", type=float, default=6, help="give up on a fill after this long")
    ap.add_argument("--serve-flags", default=os.environ.get("PONDRA_SERVE_FLAGS", "--memory-gb 8"), help="for each node")
    ap.add_argument("--out", default="fills.json")
    ap.add_argument("--dry-run", action="store_true", help="print the plan and the commands; run nothing")
    ap.add_argument("--local", action="store_true", help="nodes on 127.0.0.1, one lake folder (no cloud)")
    ap.add_argument("--nodes", type=int, default=3, help="--local: how many nodes")
    ap.add_argument("--gb", type=float, default=2.0, help="--local: the source's size as rows, in GB")
    ap.add_argument("--bin", default=os.path.join(ROOT, "target", "release", "pondra"), help="--local: the binary")
    ap.add_argument("--port", type=int, default=18700, help="--local: the first node's port")
    ap.add_argument("--work", default=tempfile.gettempdir(), help="--local: where the lake goes")
    ap.add_argument("--keep", action="store_true", help="--local: keep it")
    A = ap.parse_args()
    A.ks = [int(k) for k in A.ks.split(",")]
    A.views = [v for v in A.views.split(",") if v]
    if unknown := [v for v in A.views if v not in VIEWS]:
        ap.error(f"no view {unknown}: {', '.join(VIEWS)}")
    if not A.local and not A.hosts:
        ap.error("--hosts (or --local)")
    if not A.local and not os.path.exists(A.hosts):
        ap.error(f"{A.hosts} not found (gcp.sh up writes it)")
    scale.A = A
    main()
