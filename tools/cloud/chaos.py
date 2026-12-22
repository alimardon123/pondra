#!/usr/bin/env python3
"""Failures on real machines: TPC-H queries on a cluster of three while one member is
killed, frozen, or its leader is killed, and every answer checked against the one-node answer.
Writes chaos.json: the baseline per query, then per case what was done, whether it landed while
the query ran, whether the answer was the same, how long it took, and what the nodes' counters
did (reruns, spread and shuffle).

  chaos.py --hosts hosts.internal.txt --env env.sh --sf 10 --nodes 3   the machines (data already loaded)
  chaos.py --local [--nodes 3] [--rows 2000000] [--bin …/pondra]       the same steps on 127.0.0.1
  chaos.py … --dry-run                                                 print the plan and every command

Each query runs on one node (?spread=0) and spread (?spread=1), best of --runs: the baseline.
Then, for each fault and each --at fraction, the spread query starts on nodes[0] in a thread;
after that fraction of its baseline time the fault lands. kill and stop hit nodes[1] (SIGKILL, or
SIGSTOP for --stop-secs); leader kills the leader (when that is nodes[0], the query starts on nodes[1]: a member
coordinates; 12-20's gate skipped 5 of 6 such runs); coordinator kills nodes[0],
so the query fails, and the same query is retried on nodes[1] once the rest have re-formed. The
answer must equal the one-node answer. Then the member is put back (a killed node is started
again) and the cluster must form again before the next case. Clock shifts are not a fault here:
`cluster.sh clock` moves a host's clock by hand.
"""
import argparse, json, os, shlex, shutil, signal, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(HERE, "actions"))
sys.path.insert(0, HERE)
import driver, scale  # (driver: call, metrics, best, same, queries; scale: the nodes, form, alive, standin)

sh, note = scale.sh, scale.note  # (they read scale.A, which main() sets from this file's arguments)
COUNTERS = ["pondra_shuffle_reruns_total", "pondra_shuffle_steps_rerun_total", "pondra_spread_fewer_total",
            "pondra_shuffled_queries_total", "pondra_spread_queries_total", "pondra_shuffle_kept_written_bytes_total"]
FAULTS = ("kill", "stop", "coordinator", "leader")  # (in this order the coordinator's kill moves the lead off nodes[0], so the leader case has one to kill)
TARGET = {"kill": 1, "stop": 1, "coordinator": 0}  # (leader: found when it is due)


def snap(nodes):
    """Every node's /metrics, from the nodes that answer."""
    out = {}
    for n in nodes:
        try:
            out[n] = driver.metrics(n)
        except Exception:  # (a killed node refuses; a frozen one is not asked)
            pass
    return out


def counted(ms, name):
    """A metric summed over its labels: the lines that start with the name."""
    return sum(v for k, v in ms.items() if k == name or k.startswith(name + "{"))


def deltas(before, after):
    """How much each counter grew, summed over the nodes that answered both times. One that is less than it was began again
    at 0 (a node that follows a new term starts beside the old one, in its process: ADR-077), so what it is now is what it grew."""
    both = [n for n in before if n in after]
    grew = lambda b, a: a - b if a >= b else a
    return {c: round(sum(grew(counted(before[n], c), counted(after[n], c)) for n in both), 3) for c in COUNTERS}


def leader_of(nodes):
    """Index of the node whose /stats say it leads, or None."""
    for i, n in enumerate(nodes):
        if (scale.alive(n) or {}).get("role") == "leader":
            return i
    return None


def send(cluster, i, sig):
    """SIGKILL, SIGSTOP or SIGCONT to node i's pondra: sent here (Local) or by pkill over ssh (Cloud)."""
    if isinstance(cluster, scale.Local):
        if A.dry_run:
            return note(f"signal {signal.Signals(sig).name} to the node on {cluster.all[i]}")
        if sig == signal.SIGKILL:
            cluster.procs[i].kill()
            cluster.procs[i].wait()
        else:
            os.kill(cluster.procs[i].pid, sig)
    else:
        flag = {signal.SIGKILL: "-9", signal.SIGSTOP: "-STOP", signal.SIGCONT: "-CONT"}[sig]
        sh("ssh", "-n", cluster.hosts[i][0], f"pkill {flag} -x pondra || true")


def restart(cluster, i):
    """Start node i again as it was started: Local, the same command; Cloud, cluster.sh on its host."""
    if isinstance(cluster, scale.Local):
        cmd = [A.bin, "serve", "--lake", cluster.lake, "--addr", cluster.all[i]]
        if A.dry_run:
            return print("+", shlex.join(cmd), flush=True)
        log = open(os.path.join(cluster.work, f"node-{i}.log"), "a")
        cluster.procs[i] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=log)
        scale.wait(lambda: scale.alive(cluster.all[i]), 120, f"node {i} to answer again")
    else:
        part = os.path.join(cluster.dir, f"hosts-node{i}.txt")  # (one line: cluster.sh starts only what it lists)
        if not A.dry_run:
            open(part, "w").write(f"{cluster.hosts[i][0]} {cluster.hosts[i][1]}\n")
        sh("bash", os.path.join(HERE, "cluster.sh"), "start", part, A.env, *shlex.split(A.serve_flags))


def case(cluster, nodes, q, sql, base, one, fault, frac):
    """One fault on one query: the spread query runs in a thread, the fault lands, the answer is checked."""
    rec = {"q": q, "fault": fault, "at": frac, "target": None, "landed": None, "same": None, "s": None,
           "error": None, "retry_s": None, "counters": {}}
    by = 0  # (the node the query is sent to)
    if fault == "leader":
        li = leader_of(nodes)
        if li is None:
            rec["error"] = "skipped: no leader answers"
            return rec
        target, by = li, (1 if li == 0 else 0)  # (a member coordinates: when the first node leads, the second)
    else:
        target = TARGET[fault]
    rec["target"], rec["by"] = nodes[target], nodes[by]  # (by: the node that ran the query, which a leader case moves)
    before = snap(nodes)
    box = {}

    def run():
        t0 = time.time()
        try:
            box["s"], box["rows"] = driver.best(nodes[by], sql, 1, 1)
        except Exception as e:  # (the coordinator's death ends its query with a broken connection)
            box["s"], box["error"] = round(time.time() - t0, 3), f"{type(e).__name__}: {e}"[:300]

    th = threading.Thread(target=run, daemon=True)
    th.start()
    time.sleep(frac * base["spread_s"])
    rec["landed"] = th.is_alive()
    if fault == "stop":
        send(cluster, target, signal.SIGSTOP)
        try:
            time.sleep(A.stop_secs)
        finally:
            send(cluster, target, signal.SIGCONT)
    else:
        send(cluster, target, signal.SIGKILL)
    th.join(900)
    rec["s"] = box.get("s")
    if "rows" in box:
        rec["same"] = driver.same(one, box["rows"])
    if th.is_alive():
        rec["error"] = "no answer in 900 s"
    elif "error" in box:
        rec["error"] = box["error"]
    if fault == "coordinator":  # (the query was expected to fail: the same query goes to nodes[1] instead)
        scale.form(nodes[1:])  # (the cluster without nodes[0], one leader among the rest)
        t, rows = driver.best(nodes[1], sql, 1, 1)
        rec["retry_s"], rec["same"] = t, driver.same(one, rows)
    rec["counters"] = deltas(before, snap(nodes))  # (before the member is put back: a restarted node counts from 0)
    if fault != "stop":
        restart(cluster, target)
    scale.form(nodes)
    return rec


def plan_case(cluster, nodes, q, fault, frac):
    """A dry run: the commands of one case, in order."""
    note(f"q{q} {fault}@{frac}: {nodes[0]} runs the spread query; after {frac} x its baseline spread time:")
    target = TARGET.get(fault)
    if fault == "stop":
        send(cluster, 1, signal.SIGSTOP)
        note(f"sleep {A.stop_secs} s")
        send(cluster, 1, signal.SIGCONT)
    elif fault == "leader":
        note(f"SIGKILL the leader (when it is {nodes[0]}, {nodes[1]} runs the query), and start it again")
    else:
        send(cluster, target, signal.SIGKILL)
        if fault == "coordinator":
            note(f"retry q{q} on {nodes[1]} once {nodes[1:]} re-form")
    if fault != "stop" and fault != "leader":
        restart(cluster, target)
    note(f"form {', '.join(nodes)} (one cluster, one leader)")


def show(rec, base_s):
    head = f"q{rec['q']}  {rec['fault']}@{rec['at']}"
    if rec["target"] is None:
        return print(f"{head}  {rec['error']}", flush=True)
    fmt = lambda x: f"{x:.2f}s" if x is not None else "-"
    line = f"{head}  landed={rec['landed']}  same={rec['same']}  {fmt(rec['s'])} (baseline {base_s:.2f}s)"
    if rec["retry_s"] is not None:
        line += f"  retry {fmt(rec['retry_s'])}"
    c = rec["counters"]  # (steps rerun: a member gone's part on its stand-in, or a failed one again; reruns: a shuffle run again whole, one step after another)
    line += f"  steps rerun +{c.get('pondra_shuffle_steps_rerun_total', 0):g}, shuffles rerun +{c.get('pondra_shuffle_reruns_total', 0):g}"
    if rec["error"]:
        line += f"  error={rec['error'][:120]}"
    print(line, flush=True)


def main():
    local = A.local
    work = tempfile.mkdtemp(prefix="chaos-local-", dir=A.work) if local and not A.dry_run else A.work
    cluster = scale.Local(work) if local else scale.Cloud()
    nodes = cluster.all[:A.nodes]
    if len(nodes) < A.nodes:
        sys.exit(f"--nodes {A.nodes}, but the hosts file has {len(cluster.all)}")
    if local and A.data:
        tables = [t for t in driver.TABLES if os.path.isdir(f"{A.data}/{t}") or os.path.exists(f"{A.data}/{t}.parquet")]
        qs = driver.queries(A.queries)
    elif local:
        tables, qs = ["orders", "lineitem"], dict(scale.STANDIN)  # (scale.standin's tables and queries)
    else:
        qs = driver.queries(A.queries)
    missing = sorted(A.only - set(qs))
    qs = {i: q for i, q in qs.items() if i in A.only}
    if not qs:
        sys.exit(f"none of the queries asked for is here: {sorted(A.only)}")
    if missing:
        print(f"not run here (no such query): {', '.join(f'q{i}' for i in missing)}", flush=True)
    out = {"mode": "local" if local else "cloud", "sf": None if local else A.sf, "when": time.strftime("%Y-%m-%d %H:%M:%S"),
           "nodes": nodes, "baseline": {}, "cases": []}
    save = lambda: None if A.dry_run else json.dump(out, open(A.out, "w"), indent=1)
    print(f"plan: {'local, ' if local else ''}{len(nodes)} nodes, {', '.join(f'q{i}' for i in qs)}, faults {','.join(A.faults)} "
          f"at {A.at}, stop {A.stop_secs} s, best of {A.runs} -> {A.out}", flush=True)
    try:
        if local and not A.dry_run:
            if not A.data:
                scale.standin(work)  # (the stand-in's Parquet, written by Pondra itself)
            d = A.data or os.path.join(work, "data")
            for t in tables:  # (before any node runs: this process leads the lake for a moment)
                src = f"{d}/{t}/*.parquet" if os.path.isdir(f"{d}/{t}") else f"{d}/{t}.parquet"
                scale.pondra(cluster.lake, f"CREATE TABLE {t} AS SELECT * FROM read_parquet('{src}')")
        cluster.start(A.nodes)
        if A.dry_run:
            note(f"wait until {', '.join(nodes)} are one cluster with one leader, and the lake is settled")
            for q, sql in qs.items():
                note(f"baseline q{q}: one node on {nodes[0]} (?spread=0), then spread (?spread=1), best of {A.runs}")
            for q in qs:
                for fault in A.faults:
                    for frac in A.at:
                        plan_case(cluster, nodes, q, fault, frac)
            return
        scale.form(nodes)
        driver.settle(nodes)
        one_rows = {}
        for q, sql in qs.items():
            one_s, one = driver.best(nodes[0], sql, 0, A.runs)
            spread_s, spread = driver.best(nodes[0], sql, 1, A.runs)
            one_rows[q] = one
            out["baseline"][f"q{q}"] = {"one_s": one_s, "spread_s": spread_s, "same": driver.same(one, spread)}
            print(f"q{q}  one node {one_s:>8.2f}s  spread {spread_s:>8.2f}s  same={out['baseline'][f'q{q}']['same']}", flush=True)
        save()
        for q, sql in qs.items():
            for fault in A.faults:
                for frac in A.at:
                    rec = case(cluster, nodes, q, sql, out["baseline"][f"q{q}"], one_rows[q], fault, frac)
                    out["cases"].append(rec)
                    save()
                    show(rec, out["baseline"][f"q{q}"]["spread_s"])
    finally:
        if local and not A.dry_run:
            for p in cluster.procs:  # (a frozen node stops on SIGTERM only once it runs again)
                try:
                    os.kill(p.pid, signal.SIGCONT)
                except OSError:
                    pass
        cluster.stop()
        if not local:
            cluster.remove()
        elif not A.keep and not A.dry_run:
            shutil.rmtree(work, ignore_errors=True)
        elif A.keep:
            print("kept", work)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--hosts", help="hosts.txt: `user@host private_ip` per line (hosts.internal.txt, on the client VM)")
    ap.add_argument("--env", default="env.sh", help="LAKE and BUCKET, as gcp.sh writes them; cluster.sh sources it on the nodes")
    ap.add_argument("--sf", default="10", help="the scale factor tpch_parts.sh was given")
    ap.add_argument("--nodes", type=int, default=3, help="cluster size: the first nodes of the hosts file")
    ap.add_argument("--runs", type=int, default=1, help="baseline: best of")
    ap.add_argument("--only", default="3,9,18,21", help="queries to run, e.g. 3,9,18,21")
    ap.add_argument("--queries", default=os.path.join(ROOT, "tools", "bench", "tpch-queries"))
    ap.add_argument("--serve-flags", default=os.environ.get("PONDRA_SERVE_FLAGS", "--memory-gb 22 --cache-dir /mnt/ssd/pondra-cache"), help="for each node")
    ap.add_argument("--faults", default=",".join(FAULTS), help=f"any of {','.join(FAULTS)}")
    ap.add_argument("--at", default="0.3,0.7", help="fractions of the query's baseline spread time when the fault lands")
    ap.add_argument("--stop-secs", type=float, default=20, help="how long a stop freezes the member")
    ap.add_argument("--out", default="chaos.json")
    ap.add_argument("--dry-run", action="store_true", help="print the plan and the commands; run nothing")
    ap.add_argument("--local", action="store_true", help="nodes on 127.0.0.1, one lake folder (no cloud)")
    ap.add_argument("--data", help="--local: a folder of TPC-H Parquet (<table>/*.parquet or <table>.parquet); default: a small stand-in")
    ap.add_argument("--rows", type=int, default=1_000_000, help="--local stand-in: lineitem rows")
    ap.add_argument("--bin", default=os.path.join(ROOT, "target", "release", "pondra"), help="--local: the binary")
    ap.add_argument("--port", type=int, default=18800, help="--local: the first node's port")
    ap.add_argument("--work", default=tempfile.gettempdir(), help="--local: where the lake and the stand-in go")
    ap.add_argument("--keep", action="store_true", help="--local: keep them")
    A = ap.parse_args()
    A.faults = A.faults.split(",")
    if any(f not in FAULTS for f in A.faults):
        ap.error(f"--faults: any of {','.join(FAULTS)}")
    A.at = [float(x) for x in A.at.split(",")]
    A.only = {int(q) for q in A.only.split(",")}
    A.data = os.path.abspath(A.data) if A.data else None
    if not A.local and not A.hosts:
        ap.error("--hosts (or --local)")
    if not A.local and not os.path.exists(A.hosts):
        ap.error(f"{A.hosts} not found (gcp.sh up writes it)")
    scale.A = A
    main()
