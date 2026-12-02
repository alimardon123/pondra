#!/usr/bin/env python3
"""Group commit's measure (L3, 12-02): pgbench at a scale of one branch a client and more, many clients, on a lake on disk,
on /dev/shm and in a bucket (tools/sim_r2.py with a bucket's latency), and what each transaction costs in bucket writes.

  group_commit.py BIN [--where disk,shm,s3] [--scripts simple,one,tpcb] [--clients 1,4,8,16] [--scale 16] [--secs 15]
              [--put-p50 40 --get-p50 20] [--postgres] [--tag NAME]

Scripts: `simple` is pgbench's builtin simple-update (BEGIN; UPDATE an account; SELECT it; INSERT history; END: no branch or
teller row, so clients don't queue on one row's lock); `one` is one account's UPDATE in a transaction; `tpcb` is the builtin
tpcb-like (every transaction also updates one of `scale` branch rows, so at 16 clients over 16 branches some wait on a row).
Per run: tps, average latency, and per transaction the bucket's writes (`pondra_object_requests_total{op="write"}`, and the
simulator's own count) and catalog records written (`pondra_catalog_records_total{op="write"}`).
"""
import argparse, json, os, re, shutil, subprocess, sys, tempfile, time, urllib.request

ap = argparse.ArgumentParser()
ap.add_argument("bin")
ap.add_argument("--where", default="disk,s3")
ap.add_argument("--scripts", default="simple,one,tpcb")
ap.add_argument("--clients", default="1,4,8,16")
ap.add_argument("--scale", type=int, default=16)
ap.add_argument("--secs", type=int, default=15)
ap.add_argument("--put-p50", type=float, default=40)
ap.add_argument("--get-p50", type=float, default=20)
ap.add_argument("--port", type=int, default=19400)
ap.add_argument("--postgres", action="store_true")
ap.add_argument("--tag", default="")
ap.add_argument("--tools", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))  # (sim_r2.py's folder)
ap.add_argument("--python", default=sys.executable)  # (one with moto and boto3, for the bucket)
A = ap.parse_args()
TOKEN = "gc-admin-token-0123456789"
HTTP, PG, SIM = A.port, A.port + 1, A.port + 2
S = A.scale
ONE = f"\\set aid random(1, {100000 * S})\n\\set delta random(-5000, 5000)\nBEGIN;\nUPDATE pgbench_accounts SET abalance = abalance + :delta WHERE aid = :aid;\nEND;\n"


def get(port, path, auth=True):
    h = {"Authorization": f"Bearer {TOKEN}"} if auth else {}
    return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}{path}", headers=h), timeout=60).read().decode()


def sql(q):
    r = urllib.request.Request(f"http://127.0.0.1:{HTTP}/sql", data=q.encode(), method="POST", headers={"Authorization": f"Bearer {TOKEN}"})
    return json.loads(urllib.request.urlopen(r, timeout=1800).read())


def counters():
    """The node's bucket writes and catalog records written, and the simulator's writes (if any)."""
    m = get(HTTP, "/metrics")
    def total(name, op):
        return sum(float(l.rsplit(" ", 1)[1]) for l in m.splitlines() if l.startswith(name + "{") and f'op="{op}"' in l)
    out = {"obj_w": total("pondra_object_requests_total", "write"), "cat_w": total("pondra_catalog_records_total", "write")}
    if "s3" in CUR:
        out["sim_w"] = json.loads(get(SIM, "/__sim/stats", auth=False)).get("ops", {}).get("write", 0)
    return out


def pgbench(port, user, db, script, c):
    args = ["pgbench", "-n", "-h", "127.0.0.1", "-p", str(port), "-U", user, "-c", str(c), "-j", str(min(c, 4)), "-T", str(A.secs), "--max-tries=100"]
    f = None
    if script == "one":
        f = tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False)
        f.write(ONE)
        f.close()
        args += ["-f", f.name]
    else:
        args += ["-b", {"simple": "simple-update", "tpcb": "tpcb-like"}[script], "-s", str(S)]
    env = {**os.environ, "PGPASSWORD": TOKEN}
    r = subprocess.run(args + [db], capture_output=True, text=True, timeout=A.secs + 600, env=env)
    if f:
        os.unlink(f.name)
    g = lambda pat: (m := re.search(pat, r.stdout)) and float(m.group(1))
    return {"tps": g(r"tps = ([\d.]+)"), "lat_ms": g(r"latency average = ([\d.]+) ms"), "n": g(r"actually processed: (\d+)"), "retried": g(r"transactions retried: (\d+)"),
            "failed": g(r"failed transactions: (\d+)"), "error": (r.stderr[-400:] if r.returncode else None)}


def tables():
    for t in ["CREATE TABLE pgbench_branches (bid INT PRIMARY KEY, bbalance INT, filler VARCHAR)",
              "CREATE TABLE pgbench_tellers (tid INT PRIMARY KEY, bid INT, tbalance INT, filler VARCHAR)",
              "CREATE TABLE pgbench_accounts (aid INT PRIMARY KEY, bid INT, abalance INT, filler VARCHAR)",
              "CREATE TABLE pgbench_history (tid INT, bid INT, aid INT, delta INT, mtime TIMESTAMP, filler VARCHAR)",
              f"INSERT INTO pgbench_branches SELECT value AS bid, 0, '' FROM range(1, {S + 1})",
              f"INSERT INTO pgbench_tellers SELECT value AS tid, (value - 1) / 10 + 1, 0, '' FROM range(1, {10 * S + 1})",
              f"INSERT INTO pgbench_accounts SELECT value AS aid, (value - 1) / 100000 + 1, 0, '' FROM range(1, {100000 * S + 1})"]:
        sql(t)


out = {"bin": A.bin, "tag": A.tag, "scale": S, "secs": A.secs, "runs": []}
for CUR in A.where.split(","):
    sim, env, node = None, dict(os.environ), None
    base = os.path.join(tempfile.gettempdir() if CUR != "shm" else "/dev/shm", f"gc-{CUR}-{os.getpid()}")
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    lake = os.path.join(base, "lake")
    try:
        if CUR == "s3":
            env.update({"AWS_ENDPOINT": f"http://127.0.0.1:{SIM}", "AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s", "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true"})
            sim = subprocess.Popen([A.python, os.path.join(A.tools, "sim_r2.py"), "--port", str(SIM), "--put-p50", str(A.put_p50), "--get-p50", str(A.get_p50)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            for _ in range(200):
                try:
                    get(SIM, "/__sim/stats", auth=False)
                    break
                except Exception:
                    time.sleep(0.1)
            import boto3
            boto3.client("s3", endpoint_url=env["AWS_ENDPOINT"], region_name="us-east-1", aws_access_key_id="k", aws_secret_access_key="s").create_bucket(Bucket="gcbench")
            lake = "s3://gcbench/lake"
        log = open(os.path.join(base, "node.stderr"), "w")
        node = subprocess.Popen([A.bin, "serve", "--dir", lake, "--addr", f"127.0.0.1:{HTTP}", "--pg", f"127.0.0.1:{PG}", "--admin-token", TOKEN], stdout=subprocess.DEVNULL, stderr=log, env=env, cwd=base)
        for _ in range(1200):
            try:
                get(HTTP, "/stats")
                break
            except Exception:
                time.sleep(0.1)
        tables()
        for script in A.scripts.split(","):
            for c in [int(x) for x in A.clients.split(",")]:
                before = counters()
                r = pgbench(PG, "admin", "lake", script, c)
                after = counters()
                n = max(r["n"] or 0, 1)
                per = {k + "_per_txn": round((after[k] - before[k]) / n, 3) for k in after}
                row = {"where": CUR, "script": script, "clients": c, **r, **per}
                out["runs"].append(row)
                print(json.dumps(row), flush=True)
        b = sql("SELECT (SELECT sum(abalance) FROM pgbench_accounts) AS a, (SELECT sum(tbalance) FROM pgbench_tellers) AS t, (SELECT sum(bbalance) FROM pgbench_branches) AS b, (SELECT sum(delta) FROM pgbench_history) AS h")[0]
        print(json.dumps({"where": CUR, "balances": b}), flush=True)
    finally:
        if node:
            node.terminate()
            node.wait(60)
        if sim:
            sim.terminate()
            sim.wait(30)
        shutil.rmtree(base, ignore_errors=True)
if A.postgres:
    bins = sorted(d for d in [f"/usr/lib/postgresql/{v}/bin" for v in range(20, 12, -1)] if os.path.exists(os.path.join(d, "initdb")))
    pg, data = bins[-1], tempfile.mkdtemp(prefix="gc-pg-")
    user = [] if os.geteuid() else ["runuser", "-u", "postgres", "--"]
    if user:
        shutil.chown(data, "postgres")
    subprocess.run([*user, os.path.join(pg, "initdb"), "-D", data, "-U", "postgres", "--auth=trust"], check=True, stdout=subprocess.DEVNULL)
    subprocess.run([*user, os.path.join(pg, "pg_ctl"), "-D", data, "-o", "-p 5497 -k /tmp", "-l", os.path.join(data, "log"), "-w", "start"], check=True, stdout=subprocess.DEVNULL)
    try:
        subprocess.run(["pgbench", "-i", "-q", "-s", str(S), "-h", "127.0.0.1", "-p", "5497", "-U", "postgres", "postgres"], check=True, capture_output=True)
        CUR = "postgres"
        for script in A.scripts.split(","):
            for c in [int(x) for x in A.clients.split(",")]:
                row = {"where": "postgres", "script": script, "clients": c, **pgbench(5497, "postgres", "postgres", script, c)}
                out["runs"].append(row)
                print(json.dumps(row), flush=True)
    finally:
        subprocess.run([*user, os.path.join(pg, "pg_ctl"), "-D", data, "-m", "fast", "stop"], capture_output=True)
        shutil.rmtree(data, ignore_errors=True)
print(json.dumps(out))
