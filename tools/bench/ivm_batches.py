#!/usr/bin/env python3
"""TPC-H Q5 as its six tables arrive in insert batches: a materialized view kept current by the engine,
against the query run whole after each batch, in Pondra, Feldera and DuckDB.

The tables (region, nation, supplier, customer, orders, lineitem) come in B parts each; batch 1 carries
nation and region too, which tpchgen writes in one part. After each batch, per engine and mode: `kept`
has Q5 as a materialized view from before batch 1, and the batch's cost runs from its first insert until
the view's answer equals DuckDB's for batches 1..i; `rerun` has no view, the batch is inserted and then Q5
runs once; `load` only inserts, the cost every mode pays, so `kept` less `load` is the work of keeping the
answer and `rerun` less `load` that of finding it again. Each batch records its rows, wall seconds, the engine
process's CPU seconds (and of them `insert_s`, `insert_cpu_s`, until the last insert is taken; Feldera takes
it once its views have it) and whether the answer was DuckDB's; each mode its peak resident memory and totals.
With `--first K`, batch 1 takes parts 1..K at once and each later batch one part: small changes to a big table
(`--batches 1000 --first 990`: 99% at once, then ten batches of 0.1%), where keeping an answer should cost
far less than finding it again.

Pondra: one node per mode on port 8291, the parts appended over HTTP as Arrow IPC. Feldera: pipelines
ivm-q5-kept and ivm-q5-rerun on the pipeline manager at --feldera-api, the parts pushed as Parquet, the
answers read with its ad-hoc query. DuckDB runs first, in this process, as the reference; it is reported
only when asked for. Fairness: each engine's own process is metered; Feldera's compile is excluded
(`compile_s`); every part is read, cast and serialised before its batch's clock starts, in the same row
order for every engine. Pondra gets Arrow IPC, Feldera Parquet, DuckDB Arrow in memory.

  ivm_batches.py [--sf 10] [--batches 10] [--engines pondra,feldera,duckdb] [--modes kept,rerun,load] [--data DIR]
                 [--first K] [--feldera-api URL] [--feldera-workers N]    (PONDRA_BIN: the Pondra binary)

Written by a Haiku worker, reviewed by the thread
"""
import argparse, io, json, math, os, re, shutil, subprocess, sys, tempfile, time
import pyarrow as pa
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, HERE)
import harness, procstat, feldera_api, tpc_lanes  # noqa: E402

TABLES = ["region", "nation", "supplier", "customer", "orders", "lineitem"]  # (the insert order)
ONCE = ("region", "nation")  # (in part 1 only, so batch 1 carries them)
ROWS = {"region": 5, "nation": 25}
PORT = 8291
ARROW = {"content-type": "application/vnd.apache.arrow.stream"}
TEXT = open(os.path.join(HERE, "tpch-queries", "q5.sql")).read().strip().rstrip(";")
VIEW = re.sub(r"\s+order\s+by\s[\s\S]*$", "", TEXT, flags=re.I)  # (the view keeps no ORDER BY)
ANSWER = "SELECT n_name, revenue FROM q5"
FIRST = 1  # (the parts batch 1 takes: --first)


def part_path(data, t, i):
    return os.path.join(data, t, f"{t}.{i}.parquet")


def generate(sf, b, data):
    """tpchgen-cli's parts, made once: skipped where batch b's lineitem part is already there."""
    if os.path.exists(part_path(data, "lineitem", b)):
        return
    exe = os.path.join(os.path.dirname(sys.executable), "tpchgen-cli")
    if not os.path.exists(exe):
        exe = shutil.which("tpchgen-cli") or "tpchgen-cli"
    subprocess.run([exe, "parquet", "-s", str(sf), "--tables", ",".join(TABLES), "--parts", str(b), "--output-dir", data], check=True)


def cast_schema(s):
    """Decimals as float64 and strings as large_string (singlenode.py's prepare casts decimals; Feldera wants large_string)."""
    def to(t):
        if pa.types.is_decimal(t):
            return pa.float64()
        if pa.types.is_string(t) or pa.types.is_string_view(t):
            return pa.large_string()
        return t
    return pa.schema([pa.field(f.name, to(f.type)) for f in s])


def ddl(t, data, materialized=False):
    """CREATE TABLE for `t`, its columns from part 1's schema as tpc_lanes.sql_type spells them."""
    cols = ", ".join(f"{f.name} {tpc_lanes.sql_type(f.type)}" for f in cast_schema(pq.read_schema(part_path(data, t, 1))))
    return f"CREATE TABLE {t} ({cols})" + (" WITH ('materialized' = 'true')" if materialized else "")


def batch(data, i):
    """Batch i's tables in insert order, read and cast: [(table, rows, Arrow table)]. Batch 1 is parts 1..FIRST,
    batch i after it part FIRST + i - 1."""
    out = []
    parts = range(1, FIRST + 1) if i == 1 else [FIRST + i - 1]
    for t in TABLES:
        if i > 1 and t in ONCE:
            continue
        tab = pa.concat_tables([pq.read_table(part_path(data, t, j)) for j in parts if j == 1 or t not in ONCE])
        tab = tab.cast(cast_schema(tab.schema))
        if i == 1 and t in ONCE:
            assert tab.num_rows == ROWS[t], f"{t}: {tab.num_rows} rows, not {ROWS[t]}"
        out.append((t, tab.num_rows, tab))
    return out


def prep(data, i, encode):
    """Batch i's parts, each serialised by `encode` (before its clock starts): [(table, rows, payload)]."""
    return [(t, n, encode(tab)) for t, n, tab in batch(data, i)]


def chunked(encode):
    """`encode` over a table's pieces of at most a million rows, one request each: Pondra takes a body of at most 1 GiB,
    and Feldera's manager gives up on an ingress request after 30 s (an SF10 lineitem part is 6 M rows)."""
    return lambda tab: [encode(tab.slice(i, 1_000_000)) for i in range(0, max(tab.num_rows, 1), 1_000_000)]


def ipc(tab):
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, tab.schema) as w:
        w.write_table(tab)
    return sink.getvalue().to_pybytes()


def parquet(tab):
    buf = io.BytesIO()
    pq.write_table(tab, buf, compression="none")
    return buf.getvalue()


def canon(rows):
    """An answer as its (n_name, revenue) pairs sorted by name; a row is a JSON object or a sequence."""
    return sorted((str(n), float(v)) for n, v in (list(r.values()) if isinstance(r, dict) else r for r in rows))


def answer_equal(got, want):
    """Same names, revenues equal to a relative 1e-9. An answer that isn't a list of rows is not equal."""
    try:
        g, w = canon(got), canon(want)
    except (TypeError, ValueError, AttributeError):
        return False
    return len(g) == len(w) and all(a[0] == b[0] and math.isclose(a[1], b[1], rel_tol=1e-9) for a, b in zip(g, w))


def once(read, want):
    """`read()`'s answer and whether it equals `want`; a read that errors counts as not equal."""
    try:
        got = read()
    except Exception as e:
        return f"{type(e).__name__}: {str(e)[:300]}", False
    return got, answer_equal(got, want)


def poll(read, want, deadline):
    """`once`, again every 0.05 s until the answer equals `want` or the deadline passes."""
    got, ok = once(read, want)
    while not ok and time.time() < deadline:
        time.sleep(0.05)
        got, ok = once(read, want)
    return got, ok


def answer_fn(mode, want, kept_read, rerun_read):
    """A batch's answer: `kept` polls the view for up to 600 s, `rerun` runs the query once, `load` reads none."""
    if mode == "load":
        return lambda i: (None, None)
    if mode == "kept":
        return lambda i: poll(kept_read, want[i - 1], time.time() + 600)
    return lambda i: once(rerun_read, want[i - 1])


def drive(label, B, prep_i, insert, answer, cpu):
    """Batch by batch: `prep_i(i)` reads and serialises the batch before the clock; from its first insert,
    `insert(parts)` and then `answer(i)` run on the clock, and the batch's wall time and the engine's CPU
    (`cpu()`) are taken until the answer. A wrong answer ends the mode."""
    out = []
    for i in range(1, B + 1):
        parts = prep_i(i)
        c0, t0 = cpu(), time.time()
        insert(parts)
        c1, t1 = cpu(), time.time()
        got, ok = answer(i)
        rec = {"batch": i, "rows": sum(n for _, n, _ in parts), "wall_s": round(time.time() - t0, 3), "cpu_s": round(cpu() - c0, 3),
               "insert_s": round(t1 - t0, 3), "insert_cpu_s": round(c1 - c0, 3), "same": ok}
        if ok is False:
            rec["got"] = got
        out.append(rec)
        print(f"{label} batch {i}: {rec['wall_s']} s, same={ok}", file=sys.stderr, flush=True)
        if ok is False:
            break
    return out


def totals(batches):
    return {"batches": batches, "cpu_s": round(sum(b["cpu_s"] for b in batches), 3), "wall_s": round(sum(b["wall_s"] for b in batches), 3)}


def run_duckdb(data, B):
    import duckdb
    con = duckdb.connect()
    for t in TABLES:
        con.execute(ddl(t, data))
    want = []

    def insert(parts):
        for t, _, tab in parts:
            con.register(f"arrow_{t}", tab)
            con.execute(f"INSERT INTO {t} SELECT * FROM arrow_{t}")

    def answer(i):
        want.append(con.execute(TEXT).fetchall())
        return want[-1], True

    res = drive("duckdb", B, lambda i: prep(data, i, lambda tab: tab), insert, answer, time.process_time)
    return {"version": duckdb.__version__, **totals(res)}, want


def run_pondra(mode, data, want):
    harness.A = argparse.Namespace(s3=False, port=PORT)
    lake = tempfile.mkdtemp(prefix="pondra-ivm-")
    node = harness.Node(lake, PORT).start()
    try:
        for t in TABLES:
            harness.sql(PORT, ddl(t, data))
        if mode == "kept":
            harness.sql(PORT, f"CREATE MATERIALIZED VIEW q5 AS {VIEW}")
        seq = {t: 0 for t in TABLES}

        def insert(parts):
            for t, _, chunks in parts:
                for c in chunks:
                    seq[t] += 1
                    harness.call(PORT, "POST", f"/append/{t}?producer=ivm-{t}&seq={seq[t]}", c, timeout=600, headers=ARROW)

        answer = answer_fn(mode, want, lambda: harness.sql(PORT, ANSWER), lambda: harness.sql(PORT, TEXT))
        res = drive(f"pondra {mode}", len(want), lambda i: prep(data, i, chunked(ipc)), insert, answer, lambda: procstat.cpu_s(node.p.pid))
        return {**totals(res), "peak_rss_mb": round(procstat.peak_mb(node.p.pid), 1)}
    finally:
        node.kill()
        shutil.rmtree(lake, True)


def run_feldera(mode, data, want, api, workers, meta):
    sql = [ddl(t, data, materialized=mode == "rerun") + ";" for t in TABLES]  # (rerun queries the tables ad hoc)
    if mode == "kept":
        sql.append(f"CREATE MATERIALIZED VIEW q5 AS {VIEW};")
    p = feldera_api.Pipeline(api, f"ivm-q5-{mode}", "\n".join(sql), workers)  # (compiles here: compile_s)
    meta["version"] = p.version
    try:
        p.start()
        peak = procstat.Peak(read=lambda: p.stats()[1])  # (resident MB of the pipeline, every 0.25 s)

        def insert(parts):
            p.wait([p.push(t, c) for t, _, chunks in parts for c in chunks])

        answer = answer_fn(mode, want, lambda: p.query(ANSWER), lambda: p.query(TEXT))
        try:
            res = drive(f"feldera {mode}", len(want), lambda i: prep(data, i, chunked(parquet)), insert, answer, lambda: p.stats()[0])
        finally:
            mb = peak.stop()
    finally:
        p.drop()
    return {**totals(res), "peak_rss_mb": mb, "compile_s": p.compile_s}


def err(e):
    return {"error": f"{type(e).__name__}: {str(e)[:2000]}"}


def guarded(fn, *args):
    """An engine's run, or the error it failed with (the other engines still run)."""
    try:
        return fn(*args)
    except Exception as e:
        return err(e)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--sf", type=float, default=10)
    ap.add_argument("--batches", type=int, default=10)
    ap.add_argument("--engines", default="pondra,feldera,duckdb")
    ap.add_argument("--modes", default="kept,rerun,load")
    ap.add_argument("--first", type=int, default=1, help="parts batch 1 takes at once (default 1)")
    ap.add_argument("--data", help="tpchgen's parts (default /tmp/ivm-tpch-sf{SF}-b{B}; made if missing)")
    ap.add_argument("--feldera-api", default="http://127.0.0.1:8080")
    ap.add_argument("--feldera-workers", type=int, default=os.cpu_count())
    a = ap.parse_args()
    global FIRST
    FIRST, n = a.first, a.batches - a.first + 1  # (n batches)
    engines, modes = a.engines.split(","), a.modes.split(",")
    data = a.data or f"/tmp/ivm-tpch-sf{a.sf:g}-b{a.batches}"
    generate(a.sf, a.batches, data)
    out = {"suite": "tpch-q5-batches", "sf": a.sf, "batches": n, "parts": a.batches, "first": a.first, "cores": os.cpu_count()}
    try:
        dk, want = run_duckdb(data, n)  # (the reference, always)
    except Exception as e:
        dk, want = err(e), [None] * n
    if "duckdb" in engines:
        out["duckdb"] = dk
    if "pondra" in engines:
        out["pondra"] = {m: guarded(run_pondra, m, data, want) for m in modes}
    if "feldera" in engines:
        meta, feld = {}, {}
        for m in modes:
            feld[m] = guarded(run_feldera, m, data, want, a.feldera_api, a.feldera_workers, meta)
        out["feldera"] = {"version": meta.get("version"), "workers": a.feldera_workers, **feld}
    print(json.dumps(out))


if __name__ == "__main__":
    main()
