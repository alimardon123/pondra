"""beside.py ROUNDS TPCH_DIR [TPCDS_DIR] A B [C…]: programs on one machine, a server each with the tables loaded in memory; each query on each in turn, the
order turned each round; for each program the geometric mean of the medians against A's, and the worst queries. (No /proc: it runs on a Mac.)"""
import http.client, json, math, os, re, statistics, subprocess, sys, tempfile, time
rounds, dirs, progs = int(sys.argv[1]), [a for a in sys.argv[2:] if os.path.isdir(a)], [a for a in sys.argv[2:] if os.path.isfile(a)]
here = os.path.dirname(os.path.abspath(__file__))
KEY = "beside-beside-beside"
def ask(port, q, t=300):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=t)
    c.request("POST", "/sql", q.encode(), {"x-pondra-owner": KEY}); r = c.getresponse(); b = r.read(); c.close()
    if r.status != 200: raise SystemExit(f"{port}: {q[:80]}: {b[:300]}")
    return b
for d in dirs:
    at = os.path.abspath(d).replace(os.sep, '/')
    tables = sorted(f[:-8] for f in os.listdir(d) if f.endswith(".parquet"))
    folder = d + "/queries" if os.path.isdir(d + "/queries") else os.path.join(here, "tpch-queries")
    queries = {f.split(".")[0]: open(f"{folder}/{f}").read().strip().rstrip(";") for f in sorted(os.listdir(folder)) if f.endswith(".sql") and f.split(".")[0] in (os.environ.get("ONLY") or f.split(".")[0]).split()}
    up, times, answers = [], {}, {}
    for i, p in enumerate(progs):
        tmp = tempfile.mkdtemp(); port = 21400 + 100 * i
        up.append((subprocess.Popen([p, "serve", "--dir", tmp + "/lake", "--addr", f"127.0.0.1:{port}", "--cache-dir", tmp + "/c"], env={**os.environ, "PONDRA_OWNER_KEY": KEY, "PONDRA_HOT_GB": "3"}, stdout=subprocess.DEVNULL, stderr=open(tmp + "/err", "w")), port))
        for _ in range(600):
            try: ask(port, "SELECT 1"); break
            except OSError: time.sleep(.1)
        t = time.time()
        for x in tables: ask(port, f"CREATE TABLE {x} AS SELECT * FROM '{at}/{x}.parquet'")
        print(f"{p}: {d} loaded in {time.time() - t:.1f} s", flush=True)
    skip = set()
    for r in range(rounds + 2): # (two that don't count: the columns load)
        for q, s in queries.items():
            if q in skip: continue
            for k in (range(len(up)) if r % 2 else reversed(range(len(up)))):
                t = time.perf_counter()
                try: a = ask(up[k][1], f"{s} -- {r}")
                except SystemExit as e: print(q, "skipped", str(e)[:150]); skip.add(q); break
                if r > 1: times.setdefault((q, k), []).append((time.perf_counter() - t) * 1e3)
                if r == 0: # (the values: a column's name may differ between versions, and a sum of doubles in its last digits)
                    rows = json.loads(a) # (q15 ends with a DROP VIEW: one object)
                    v = [[round(x, 4) if isinstance(x, float) else x for x in row.values()] for row in (rows if isinstance(rows, list) else [rows])]
                    if answers.setdefault(q, v) != v: print(q, "answers differ", [z for z in zip(answers[q], v) if z[0] != z[1]][:1])
    for k in range(1, len(progs)):
        R = {q: statistics.median(y / x for x, y in zip(times[q, 0], times[q, k])) for q in queries if q not in skip and (q, k) in times}
        m = lambda q, k: round(statistics.median(times[q, k]), 1)
        print(f"{d}: {progs[k]} against {progs[0]}: {len(R)} queries, geometric mean {math.exp(sum(map(math.log, R.values())) / len(R)):.3f}, sum {sum(m(q, k) for q in R):.0f} for {sum(m(q, 0) for q in R):.0f} ms")
        w = sorted(R.items(), key=lambda x: -x[1]); print("  slowest", [(q, round(x, 2), m(q, 0), m(q, k)) for q, x in w[:8]]); print("  quickest", [(q, round(x, 2), m(q, 0), m(q, k)) for q, x in w[-6:]], flush=True)
    for p, _ in up: p.terminate(); p.wait()
