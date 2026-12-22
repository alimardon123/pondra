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

`tick` (J8 piece 2's measure, P8: "never slower", l1-wip/j8-piece2-design.md section 4) is Pondra's alone. One node holds
the view twice, both moving at a daily SCHEDULE and run by a REFRESH after each batch: as it is (`tick`, kept by key where
its pick says so) and with `LIMIT 1000000000` (`tick-whole`, which always runs whole). The two refresh in turn, the
other first every other batch (ABBA), over the same rows, files and hot columns. Each refresh records its wall seconds,
its run's milliseconds, `why` and `peak_memory` (`pondra.runs`), the rows its scans read (the node's PONDRA_TRACE_RERUN
lines, `rerun::scans_read`) and the files it read, skipped and the objects it fetched (/metrics); its answer is checked
against DuckDB's. `--rounds N` runs it N times, each on a fresh node; the summary gives each view's median seconds over
the batches after the first (whose run is a first run, whole), their ratio, and whether every batch's by-key run read
at most the rows of the whole one. `--view` picks the query (`VIEWS`): q5 (TPC-H Q5, six tables), keys (lineitem and
orders by order key, with a median), dims (orders by a keyed customer's segment, customers changed in every batch),
order (lineitem, orders and a keyed customer with a long past, after a CHECKPOINT), or fraud (a payment's card's
spending over the last 1, 7 and 30 days, joined to the card). `--keys K` cuts each batch after the first to K order
keys' orders and lines (a small commit; with `kept`, its time from commit to answer): `--keys 250` is about 1,000
lines. fraud's payments come by their dates: all but the newest in batch 1, then K a batch (1,000 by default).

  ivm_batches.py [--sf 10] [--batches 10] [--engines pondra,feldera,duckdb] [--modes kept,rerun,load,tick] [--data DIR]
                 [--first K] [--view q5|keys|dims|order|fraud] [--rounds N] [--keys K] [--history N]
                 [--feldera-api URL] [--feldera-workers N] [--feldera-rows N]    (PONDRA_BIN: the Pondra binary)

Written by a Haiku worker, reviewed by the thread
"""
import argparse, io, json, math, os, re, shutil, statistics, subprocess, sys, tempfile, time
import pyarrow as pa
import pyarrow.compute  # noqa: F401 (pa.compute)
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
Q5 = open(os.path.join(HERE, "tpch-queries", "q5.sql")).read().strip().rstrip(";")
# Each view: its tables in insert order, its query (no ORDER BY), its keyed tables, and what its answer is checked by: the
# rows of `SELECT … FROM {src}` (src: the view, or the query in DuckDB), all of them where few, sums weighted by the keys
# where many. q5 is TPC-H Q5 (V1); the rest are P8's V2-V4.
VIEWS = {
    "q5": (TABLES, re.sub(r"\s+order\s+by\s[\s\S]*$", "", Q5, flags=re.I), (), "SELECT n_name, revenue FROM {src}"),
    "keys": (["orders", "lineitem"], "SELECT l_orderkey, o_custkey, median(l_extendedprice) AS med_price, count(*) AS lines, sum(l_quantity) AS qty "
             "FROM lineitem JOIN orders ON l_orderkey = o_orderkey GROUP BY l_orderkey, o_custkey", (),
             "SELECT count(*), sum(lines), sum(qty), sum(med_price), sum(CAST(l_orderkey AS DOUBLE) * qty), sum(CAST(o_custkey AS DOUBLE) * med_price) FROM {src}"),
    "dims": (["customer", "orders"], "SELECT c_mktsegment, count(*) AS orders, sum(o_totalprice) AS total FROM orders JOIN customer ON o_custkey = c_custkey GROUP BY c_mktsegment",
             ("customer",), "SELECT c_mktsegment, orders, total FROM {src}"),
    "order": (["customer", "orders", "lineitem"], "SELECT c_custkey, o_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, count(*) AS lines "
              "FROM lineitem, orders, customer WHERE l_orderkey = o_orderkey AND o_custkey = c_custkey GROUP BY c_custkey, o_orderkey", ("customer",),
              "SELECT count(*), sum(lines), sum(revenue), sum(CAST(o_orderkey AS DOUBLE) * lines), sum(CAST(c_custkey AS DOUBLE) * revenue) FROM {src}"),
    # Features a fraud model reads: each payment with its card's spending over the last 1, 7 and 30 days, the amounts
    # DECIMAL. The cards are TPC-H's suppliers (600 payments each over seven years, so a run that reads a touched card's
    # whole past shows it) and the payments its lines, in the order they were made (`payments`).
    "fraud": (["supplier", "lineitem"], "SELECT l_orderkey, l_linenumber, l_suppkey, s_nationkey, l_shipdate, l_extendedprice, "
              + ", ".join(f"{f} OVER (PARTITION BY l_suppkey ORDER BY l_shipdate RANGE BETWEEN INTERVAL '{d} days' PRECEDING AND CURRENT ROW) AS {n}_{d}d"
                          for d in (1, 7, 30) for f, n in (("sum(l_extendedprice)", "spent"), ("count(*)", "payments"), ("avg(l_extendedprice)", "mean")))
              + " FROM lineitem JOIN supplier ON l_suppkey = s_suppkey", (),
              "SELECT count(*), sum(spent_1d), sum(payments_7d), sum(mean_30d), sum(CAST(l_orderkey AS DOUBLE) * payments_30d), sum(CAST(l_suppkey AS DOUBLE) * spent_7d) FROM {src}"),
}
NAME, KEYED = "q5", ()  # (the view: --view)
TEXT = VIEW = Q5
ANSWER = "SELECT n_name, revenue FROM q5"
ANSWER_OF = VIEWS["q5"][3]
FIRST = 1  # (the parts batch 1 takes: --first)
BATCHES = 0  # (the batches, batch 1 among them)
KEYS = 0  # (order keys a later batch keeps: --keys; 0 keeps the part whole)
CHANGED = 1000  # (customers a later batch changes, a keyed customer's)
FELDERA_ROWS = 1_000_000  # (rows a request to Feldera holds: --feldera-rows)
HISTORY = 0  # (rounds of changes to a tenth of the customers after batch 1, its past before the ticks: --history)


def part_path(data, t, i):
    return os.path.join(data, t, f"{t}.{i}.parquet")


def generate(sf, b, data):
    """tpchgen-cli's parts, made once: skipped where batch b's lineitem part is already there."""
    if os.path.exists(part_path(data, "lineitem", b)):
        return
    exe = os.path.join(os.path.dirname(sys.executable), "tpchgen-cli")
    if not os.path.exists(exe):
        exe = shutil.which("tpchgen-cli") or "tpchgen-cli"
    subprocess.run([exe, "parquet", "-s", str(sf), "--tables", ",".join(VIEWS["q5"][0]), "--parts", str(b), "--output-dir", data], check=True)


def cast_schema(s):
    """Decimals as float64 (but `fraud`'s, whose windows sum money) and strings as large_string (singlenode.py's prepare
    casts decimals; Feldera wants large_string)."""
    def to(t):
        if pa.types.is_decimal(t) and NAME != "fraud":
            return pa.float64()
        if pa.types.is_string(t) or pa.types.is_string_view(t):
            return pa.large_string()
        return t
    return pa.schema([pa.field(f.name, to(f.type)) for f in s])


def ddl(t, data, materialized=False, named=None):
    """CREATE TABLE for `t`, its columns from part 1's schema as tpc_lanes.sql_type spells them (`named`: these alone); a
    keyed one (`KEYED`) with its first column for its key, as each engine's upsert takes it."""
    cols = [f"{f.name} {tpc_lanes.sql_type(f.type)}" for f in cast_schema(pq.read_schema(part_path(data, t, 1))) if named is None or f.name in named]
    if t in KEYED:
        cols[0] += " PRIMARY KEY"
    return f"CREATE TABLE {t} ({', '.join(cols)})" + (" WITH ('materialized' = 'true')" if materialized else "")


def batch(data, i):
    """Batch i's tables in insert order, read and cast: [(table, rows, Arrow table)]. Batch 1 is parts 1..FIRST,
    batch i after it part FIRST + i - 1."""
    if NAME == "fraud":
        return payments(data, i)
    out = []
    parts = range(1, FIRST + 1) if i == 1 else [FIRST + i - 1]
    for t in TABLES:
        if i > 1 and (t in ONCE or KEYS and t not in ("orders", "lineitem")):
            continue
        tab = pa.concat_tables([pq.read_table(part_path(data, t, j)) for j in parts if j == 1 or t not in ONCE])
        tab = tab.cast(cast_schema(tab.schema))
        if i == 1 and t in ONCE:
            assert tab.num_rows == ROWS[t], f"{t}: {tab.num_rows} rows, not {ROWS[t]}"
        if i > 1 and KEYS:
            keys = pq.read_table(part_path(data, "orders", parts[0]), columns=["o_orderkey"]).column(0).slice(0, KEYS)
            tab = tab.filter(pa.compute.is_in(tab.column(0), value_set=keys))  # (o_orderkey and l_orderkey come first)
        if i > 1 and t in KEYED:
            tab = pa.concat_tables([tab, changed(data, i, CHANGED)])
        out.append((t, tab.num_rows, tab))
        if i == 1 and t in KEYED:
            out += [(t, len(c), c) for c in (changed(data, 1, tab.num_rows // 10, at) for at in range(1, HISTORY + 1))]  # (one commit each)
    return out


FIRSTS = {}  # (batch 1's customers, by data folder; `fraud`'s payments)


def payments(data, i):
    """`fraud`'s batch i: its payments (TPC-H's lines) in the order they were made, as a card's arrive. Batch 1 is the cards
    and every payment but the newest; each later batch the next `KEYS` of those (1,000 by default)."""
    whole = lambda t: pa.concat_tables([pq.read_table(part_path(data, t, j)) for j in range(1, FIRST + BATCHES)])
    if data not in FIRSTS:
        lines = whole("lineitem")
        FIRSTS[data] = lines.cast(cast_schema(lines.schema)).sort_by("l_shipdate")
    lines, k = FIRSTS[data], KEYS or 1000
    first = lines.num_rows - (BATCHES - 1) * k
    if i > 1:
        return [("lineitem", k, lines.slice(first + (i - 2) * k, k))]
    cards = whole("supplier")
    return [("supplier", cards.num_rows, cards.cast(cast_schema(cards.schema))), ("lineitem", first, lines.slice(0, first))]


def changed(data, i, n, at=0):
    """`n` customers of batch 1's, changed for batch i (round `at` of a past made before the ticks: `--history`): each a
    whole row again, its segment moved on by one and its balance by i, the same rows for every engine."""
    if data not in FIRSTS:
        first = pa.concat_tables([pq.read_table(part_path(data, "customer", j)) for j in range(1, FIRST + 1)])
        FIRSTS[data] = first.cast(cast_schema(first.schema))
    first = FIRSTS[data]
    rows = first.take(pa.array([(k * 7919 + i * 104729 + at * 15485863) % first.num_rows for k in range(min(n, first.num_rows))])).to_pylist()
    rows = list({r["c_custkey"]: r for r in rows}.values())  # (one change a key)
    segments = sorted(set(first.column("c_mktsegment").to_pylist()))
    for r in rows:
        r["c_mktsegment"] = segments[(segments.index(r["c_mktsegment"]) + 1) % len(segments)]
        r["c_acctbal"] += i + at
    return pa.Table.from_pylist(rows, schema=first.schema)


def prep(data, i, encode):
    """Batch i's parts, each serialised by `encode` (before its clock starts): [(table, rows, payload)]."""
    return [(t, n, encode(tab)) for t, n, tab in batch(data, i)]


def chunked(encode, rows=1_000_000):
    """`encode` over a table's pieces of at most `rows` rows, one request each: Pondra takes a body of at most 1 GiB,
    and Feldera's manager gives up on an ingress request after 30 s (an SF10 lineitem part is 6 M rows)."""
    return lambda tab: [encode(tab.slice(i, rows)) for i in range(0, max(tab.num_rows, 1), rows)]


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
    """An answer as its rows sorted, each value a number where it reads as one (a JSON object or a sequence a row)."""
    def value(v):
        try:
            return (0, float(v))
        except (TypeError, ValueError):
            return (1, str(v))
    return sorted(tuple(value(v) for v in (list(r.values()) if isinstance(r, dict) else r)) for r in rows)


def answer_equal(got, want):
    """The same rows, numbers equal to a relative 1e-9. An answer that isn't a list of rows is not equal."""
    try:
        g, w = canon(got), canon(want)
    except (TypeError, ValueError, AttributeError):
        return False
    same = lambda x, y: x[0] == y[0] and (math.isclose(x[1], y[1], rel_tol=1e-9, abs_tol=1e-6) if x[0] == 0 else x[1] == y[1])
    return len(g) == len(w) and all(len(a) == len(b) and all(map(same, a, b)) for a, b in zip(g, w))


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


def run_duckdb(data, B, whole):
    """The reference. Not `whole` (DuckDB isn't measured): its tables, held in memory, have only the columns the view reads,
    so SF100's fit beside nothing else."""
    import duckdb
    con = duckdb.connect()
    reads = {t: [c for c in pq.read_schema(part_path(data, t, 1)).names if whole or t in KEYED or re.search(rf"\b{c}\b", VIEW)] for t in TABLES}
    for t in TABLES:
        con.execute(ddl(t, data, named=reads[t]))
    want = []

    def insert(parts):
        for t, _, tab in parts:
            con.register(f"arrow_{t}", tab)
            con.execute(f"INSERT {'OR REPLACE ' if t in KEYED else ''}INTO {t} SELECT {', '.join(reads[t])} FROM arrow_{t}")

    def answer(i):
        want.append(con.execute(ANSWER_OF.format(src=f"({VIEW})")).fetchall())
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
            harness.sql(PORT, f"CREATE MATERIALIZED VIEW {NAME} AS {VIEW}")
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
        sql.append(f"CREATE MATERIALIZED VIEW {NAME} AS {VIEW};")
    p = feldera_api.Pipeline(api, f"ivm-{NAME}-{mode}", "\n".join(sql), workers)  # (compiles here: compile_s)
    meta["version"] = p.version
    try:
        p.start()
        peak = procstat.Peak(read=lambda: p.stats()[1])  # (resident MB of the pipeline, every 0.25 s)

        def insert(parts):
            p.wait([p.push(t, c) for t, _, chunks in parts for c in chunks])

        answer = answer_fn(mode, want, lambda: p.query(ANSWER), lambda: p.query(TEXT))
        try:
            res = drive(f"feldera {mode}", len(want), lambda i: prep(data, i, chunked(parquet, FELDERA_ROWS)), insert, answer, lambda: p.stats()[0])
        finally:
            mb = peak.stop()
    finally:
        p.drop()
    return {**totals(res), "peak_rss_mb": mb, "compile_s": p.compile_s}


def traced(log, at, name):
    """What view `name`'s run did since byte `at` of its node's log (PONDRA_TRACE_RERUN): the rows its statements' scans
    read (`rerun::scans_read`'s lines), each counted for the step `rerun::here` names next: the work's (working rows out,
    the change's keys, …) apart from the read of the view's own rows (`old rows`), whose count follows the view table's
    layout (rows deleted and not yet merged away), not the work; and its work (`rerun::here`'s: "every group", "touched 12
    keys", …)."""
    with open(log, "rb") as f:
        f.seek(at)
        text = f.read().decode(errors="replace")
    work = re.search(rf"^rerun {re.escape(name)}: (every group|touched \d+ keys|first rows of the change \d+) \(", text, re.M)
    read, own, held = 0, 0, 0
    for m in re.finditer(rf"^rerun: its scans read (\d+) rows$|^rerun {re.escape(name)}: (\w+ \w+)", text, re.M):
        if m.group(1) is not None:
            held += int(m.group(1))
        elif held:
            if m.group(2) == "old rows":
                own += held
            else:
                read += held
            held = 0
    return read + held, own, work and work.group(1)


def counters(port):
    """The node's files read and skipped and objects fetched so far (/metrics)."""
    m = harness.metrics_of(port)
    get = lambda pat: sum(v for k, v in m.items() if re.fullmatch(pat, k))
    return {"files_scanned": get(r"\w*files_scanned_total"), "files_skipped": get(r"\w*files_skipped_total"), "object_reads": get(r'\w*object_requests_total\{op="read"\}')}


def refresh(node, name, want):
    """REFRESH view `name` and what its run did: wall seconds, the run's ms, `why` and `peak_memory`, rows its scans read,
    the files and objects /metrics counted meanwhile, and whether its answer is `want`."""
    last = f"SELECT id, why, peak_memory, CAST(ended AS BIGINT) - CAST(started AS BIGINT) AS us FROM pondra.runs WHERE routine = '{name}' ORDER BY started DESC LIMIT 1"
    before = (harness.sql(PORT, last) or [{}])[0].get("id")
    at, c0, t0 = os.path.getsize(node.log), counters(PORT), time.time()
    harness.call(PORT, "POST", "/sql", f"REFRESH MATERIALIZED VIEW {name}".encode(), timeout=600)  # (a whole run over millions of rows)
    wall, c1 = time.time() - t0, counters(PORT)
    rows, own, work = traced(node.log, at, name)
    deadline, run = time.time() + 10, {}
    while time.time() < deadline:  # (the run's row is logged as it ends, maybe after the REFRESH is told: its own, not the last one's)
        run = (harness.sql(PORT, last) or [{}])[0]
        if run.get("id") != before and run.get("us") is not None:
            break
        time.sleep(0.02)
    else:
        run = {}
    got, ok = once(lambda: harness.sql(PORT, ANSWER_OF.format(src=name)), want)
    rec = {"wall_s": round(wall, 3), "run_ms": round((run.get("us") or 0) / 1000, 1), "work": work, "why": run.get("why"), "peak_memory": run.get("peak_memory"),
           "rows_read": rows, "own_rows_read": own, **{k: c1[k] - c0[k] for k in c0}, "same": ok}
    return rec if ok else {**rec, "got": got}


def run_tick(data, want, r=0):
    """Round `r` of `tick`: one node, the view kept by key (`NAME`) and whole (`NAME_whole`), both SCHEDULE '1 day', each
    REFRESHed after every batch, in turn (ABBA: the first after a batch's appends pays for its new rows' first read; the
    order flips every batch, and every round, so an odd number of batches is fair over two rounds)."""
    harness.A = argparse.Namespace(s3=False, port=PORT)
    lake = tempfile.mkdtemp(prefix="pondra-ivm-")
    node = harness.Node(lake, PORT, env={"PONDRA_TRACE_RERUN": "1"}).start()
    whole = f"{NAME}_whole"
    try:
        for t in TABLES:
            harness.sql(PORT, ddl(t, data))
        harness.sql(PORT, f"CREATE MATERIALIZED VIEW {NAME} SCHEDULE '1 day' AS {VIEW}")
        harness.sql(PORT, f"CREATE MATERIALIZED VIEW {whole} SCHEDULE '1 day' AS {VIEW} LIMIT 1000000000")  # (a LIMIT: whole)
        seq, out = {t: 0 for t in TABLES}, []
        for i in range(1, len(want) + 1):
            parts = prep(data, i, chunked(ipc))
            t0 = time.time()
            for t, _, chunks in parts:
                for c in chunks:
                    seq[t] += 1
                    harness.call(PORT, "POST", f"/append/{t}?producer=ivm-{t}&seq={seq[t]}", c, timeout=600, headers=ARROW)
            rec = {"batch": i, "rows": sum(n for _, n, _ in parts), "insert_s": round(time.time() - t0, 3)}
            if i == 1 and HISTORY:
                harness.sql(PORT, "CHECKPOINT")  # (the ticks run after a tier round, over the keyed table's past)
            for mode, name in ([("tick", NAME), ("tick-whole", whole)] if (i + r) % 2 else [("tick-whole", whole), ("tick", NAME)]):
                rec[mode] = refresh(node, name, want[i - 1])
            out.append(rec)
            print(f"pondra tick batch {i}: by key {rec['tick']['run_ms']} ms ({rec['tick']['work']}), whole {rec['tick-whole']['run_ms']} ms; "
                  f"rows {rec['tick']['rows_read']} / {rec['tick-whole']['rows_read']}; REFRESH {rec['tick']['wall_s']} / {rec['tick-whole']['wall_s']} s", file=sys.stderr, flush=True)
            if not (rec["tick"]["same"] and rec["tick-whole"]["same"]):
                break
        return {"batches": out, "peak_rss_mb": round(procstat.peak_mb(node.p.pid), 1)}
    finally:
        node.kill()
        shutil.rmtree(lake, True)


def ticks(rounds):
    """The rounds' summary: each mode's median seconds (REFRESH wall and the run's own) over the batches after the first,
    their ratio, and whether every batch's by-key run read at most the rows of the whole one and every answer was DuckDB's."""
    late = [b for r in rounds if "batches" in r for b in r["batches"][1:]]
    med = lambda mode, k: statistics.median([b[mode][k] for b in late]) if late else None
    out = {m: {"wall_s": med(m, "wall_s"), "run_ms": med(m, "run_ms")} for m in ("tick", "tick-whole")}
    every = [b for r in rounds if "batches" in r for b in r["batches"]]
    return {**out, "wall_ratio": out["tick"]["wall_s"] / out["tick-whole"]["wall_s"] if late and out["tick-whole"]["wall_s"] else None,
            "run_ratio": out["tick"]["run_ms"] / out["tick-whole"]["run_ms"] if late and out["tick-whole"]["run_ms"] else None,
            "paired_run_ratio": statistics.median([b["tick"]["run_ms"] / b["tick-whole"]["run_ms"] for b in late if b["tick-whole"]["run_ms"]] or [math.nan]),
            "rows_at_most_whole": all(b["tick"]["rows_read"] <= b["tick-whole"]["rows_read"] for b in every),
            # (where both run whole, a table merged between the two runs moves their counts apart a little: the most by-key
            # read over whole on any batch, as a share of whole's, shows how much)
            "rows_over_whole_max": max([(b["tick"]["rows_read"] - b["tick-whole"]["rows_read"]) / max(b["tick-whole"]["rows_read"], 1) for b in every] or [0]),
            "by_key": sum(1 for b in late if b["tick"]["work"] != "every group"), "late_batches": len(late),
            "same": all(b[m]["same"] for b in every for m in ("tick", "tick-whole"))}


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
    ap.add_argument("--view", default="q5", choices=sorted(VIEWS))
    ap.add_argument("--rounds", type=int, default=1, help="tick: fresh nodes, one after another")
    ap.add_argument("--keys", type=int, default=0, help="order keys each batch after the first keeps (default: its whole part)")
    ap.add_argument("--history", type=int, default=0, help="rounds of changes to a tenth of a keyed table's rows after batch 1, then a CHECKPOINT")
    ap.add_argument("--data", help="tpchgen's parts (default /tmp/ivm-tpch-sf{SF}-b{B}; made if missing)")
    ap.add_argument("--feldera-api", default="http://127.0.0.1:8080")
    ap.add_argument("--feldera-workers", type=int, default=os.cpu_count())
    ap.add_argument("--feldera-rows", type=int, default=1_000_000, help="rows a request to Feldera holds (fewer where a big state makes one take 30 s)")
    a = ap.parse_args()
    global FIRST, BATCHES, KEYS, HISTORY, NAME, TABLES, VIEW, KEYED, ANSWER_OF, TEXT, ANSWER, FELDERA_ROWS
    FIRST, n = a.first, a.batches - a.first + 1  # (n batches)
    BATCHES = n
    KEYS, HISTORY, NAME, FELDERA_ROWS = a.keys, a.history, a.view, a.feldera_rows
    TABLES, VIEW, KEYED, ANSWER_OF = VIEWS[a.view]
    if a.view != "q5":
        TEXT, ANSWER = ANSWER_OF.format(src=f"({VIEW})"), ANSWER_OF.format(src=NAME)
    engines, modes = a.engines.split(","), a.modes.split(",")
    data = a.data or f"/tmp/ivm-tpch-sf{a.sf:g}-b{a.batches}"
    generate(a.sf, a.batches, data)
    out = {"suite": f"tpch-{a.view}-batches", "sf": a.sf, "batches": n, "parts": a.batches, "first": a.first, "keys": a.keys, "history": a.history, "cores": os.cpu_count()}
    try:
        dk, want = run_duckdb(data, n, "duckdb" in engines)  # (the reference, always)
    except Exception as e:
        dk, want = err(e), [None] * n
    if "duckdb" in engines:
        out["duckdb"] = dk
    if "pondra" in engines:
        out["pondra"] = {m: guarded(run_pondra, m, data, want) for m in modes if m != "tick"}
        if "tick" in modes:
            rounds = [guarded(run_tick, data, want, r) for r in range(a.rounds)]
            out["pondra"]["tick"] = {"rounds": rounds, "summary": ticks(rounds)}
            print(json.dumps(out["pondra"]["tick"]["summary"]), file=sys.stderr, flush=True)
    if "feldera" in engines:
        meta, feld = {}, {}
        for m in modes:
            if m != "tick":
                feld[m] = guarded(run_feldera, m, data, want, a.feldera_api, a.feldera_workers, meta)
        out["feldera"] = {"version": meta.get("version"), "workers": a.feldera_workers, **feld}
    print(json.dumps(out))


if __name__ == "__main__":
    main()
