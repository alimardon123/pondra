#!/usr/bin/env python3
"""Single-node TPC-H (and ClickBench): Pondra against DuckDB, ClickHouse, Quixote, Polars, Daft and Bodo, on
one machine and one copy of the data.

  singlenode.py prepare --data ~/tpch/sf1                  # tpchgen output -> <data>-bench/ (below)
  singlenode.py run --data ~/tpch/sf1-bench --sf 1 [--engines pondra,duckdb,polars,daft,bodo]
                [--runs 3] [--out results.json] [--daft-python …] [--bodo-python …] [--repos DIR]
  singlenode.py prepare --suite clickbench --data ~/clickbench   # hits_*.parquet -> <data>-bench/hits.parquet
  singlenode.py run --suite clickbench --data ~/clickbench-bench --engines pondra,pondra-cold,duckdb,duckdb-native

ClickBench (`--suite clickbench`): ClickHouse's 43 queries over its `hits` table, as DuckDB's own
entry writes them (`clickbench-queries.sql`, `strlen` as `length`), over the partitioned files'
first N (`hits_0.parquet` … from datasets.clickhouse.com/hits_compatible/athena_partitioned):
`prepare` gives them SQL's types (strings, `EventTime` a TIMESTAMP, `EventDate` a DATE) and
lower-case names, as DuckDB's `create.sql` declares them. DuckDB's version is in the output: run
the script with another Python for another DuckDB (`pip install --pre duckdb` for its 2.0).

The data: tpchgen-cli's Parquet with money columns as DOUBLE (not every engine computes on
DECIMAL alike), Snappy in 122,880-row row groups. `prepare --layout zstd-65536` writes it in another codec and
row group size, to `<data>-bench-zstd-65536`. An engine that wins on one layout may lose on another (Quixote takes 7.3 s
for TPC-H SF5 in ZSTD groups of 65,536 rows and 20.1 s in Snappy ones of 1.9 million, DuckDB 12.5 and 9.2): compare
engines on files in two of them. Two ways to run, compared like with like:

- from files, every query: `duckdb`, `clickhouse`, `quixote` (`pip install quixote-engine`), `polars`, `polars-streaming`,
  `daft` and `bodo` read the Parquet files, and `pondra-files` through a view on each; `pondra-cold` reads its lake's
  (loaded with one CREATE TABLE … AS per table). Both of Pondra's with its in-memory columns off (PONDRA_HOT_GB=0);
- from memory: `duckdb-native` loads the tables into DuckDB first, `clickhouse-native` into
  MergeTree tables (merged; `hits` sorted by ClickBench's own key for ClickHouse, TPC-H's tables
  by their first key column); `pondra` runs every query twice
  first, so the columns they read are in memory (hot.rs takes a file on its second read, within the
  node's own budget, half of RAM: ClickBench's 10 million rows take 7.3 GB decoded, which a third of RAM,
  the budget before 11-01, didn't hold on a 15 GB machine; `--hot-gb` sets another). Neither load is in the times.

Each query runs `--runs` times: the best time is "hot", the first "first". Each answer is held
against DuckDB's (`tools/answers.py`): the same, a tie at a LIMIT proven to be another right choice,
Postgres's where the two databases read a query differently (`AS_POSTGRES`), or wrong. A wrong or
failed query of Pondra's ends the run with exit code 1, once the results are written. Without `duckdb`
among the engines no answer is checked.

ClickHouse is `clickhouse local` (`--clickhouse`, the one binary), a process per query running
it `--runs` times; its times are its own (`--time`), so starting the process isn't in them. It
gets the same SQL text, the files' lower-case names given ClickBench's spellings (ClickHouse's
names are case-sensitive), inferred columns not nullable (none holds a NULL) and, for TPC-H,
`join_use_nulls` (SQL's outer joins). Its answers that differ are its own: `0.06 - 0.01` is a
float, not a decimal (TPC-H q6), a sum of doubles depends on its order (q15's `= max(…)` finds
no row now and then), `length` counts bytes (ClickBench q28, q29) and `avg` of a BIGINT wraps
(q4); the rest are ties at a LIMIT, as DuckDB's tables' are.

The queries are each project's own: SQL (DataFusion's q1-q22, the same text) for Pondra,
DuckDB and ClickHouse (ClickBench's 43 are ClickHouse's own `clickhouse-parquet` text too); pola-rs/tpch for Polars (its in-memory and streaming engines, whichever is faster); Daft's
benchmarking/tpch (SQL, q21 in DataFrames); Bodo's benchmarks/tpch (bodo.pandas DataFrames).
`--repos` holds those three repositories (git clone; see ensure_repos).
"""
import argparse, collections, json, os, shutil, subprocess, sys, tempfile, threading, time, uuid

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import answers

# ClickBench's q29 for DuckDB to read as Postgres (and so Pondra) does: `.` takes a line's end too. In the first 10
# million rows 266 have one in their Referer.
LAYOUT = "snappy-122880"
AS_POSTGRES = {("clickbench", 29): ("'^https", "'(?s)^https")}
TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]
A = None
OWNER = {"x-pondra-owner": uuid.uuid4().hex}  # (a node reads the files on this disk, `pondra-files`, for the program that started it alone)
tables = lambda: ["hits"] if A.suite == "clickbench" else TABLES


# ---------------------------------------------------------------- data

def layout(data):
    """Where `--layout`'s files go, their codec, and how many rows a row group has."""
    codec, rows = A.layout.split("-")
    return data.rstrip("/") + "-bench" + ("" if A.layout == LAYOUT else f"-{A.layout}"), codec, int(rows)


def prepare_hits(data):
    """ClickBench's partitioned files -> one `hits.parquet`, with SQL's types and lower-case names."""
    import glob, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq
    out, codec, rows = layout(data)
    os.makedirs(out, exist_ok=True)
    def typed(t):
        cols = {}
        for f, c in zip(t.schema, t.columns):
            if f.name == "EventTime":
                c = c.cast(pa.int64()).cast(pa.timestamp("s"))
            elif f.name == "EventDate":
                c = c.cast(pa.int32()).cast(pa.date32())
            elif pa.types.is_binary(f.type):
                c = c.cast(pa.string())
            cols[f.name.lower()] = c
        return pa.table(cols)
    files = sorted(glob.glob(os.path.join(data, "hits_*.parquet")), key=lambda f: int(f.rsplit("_", 1)[1].split(".")[0]))
    with pq.ParquetWriter(os.path.join(out, "hits.parquet"), typed(pq.ParquetFile(files[0]).schema_arrow.empty_table()).schema, compression=codec) as w:
        for f in files:
            for b in pq.ParquetFile(f).iter_batches(batch_size=rows):
                w.write_table(typed(pa.Table.from_batches([b])), row_group_size=rows)
            print("prepared", f, flush=True)
    return out


def prepare(data):
    """tpchgen Parquet -> money as DOUBLE, strings as plain strings (not string_view, which Bodo can't read), in `--layout`'s codec and row groups.
    Also a copy with upper-case column names, which Bodo's TPC-H code expects (renaming on read
    breaks its filter pushdown)."""
    import pyarrow as pa, pyarrow.parquet as pq
    out, codec, rows = layout(data)
    for folder, name in [(out, str), (out + "-upper", str.upper)]:
        os.makedirs(folder, exist_ok=True)
        for t in TABLES:
            f = pq.ParquetFile(os.path.join(data, f"{t}.parquet"))
            schema = pa.schema([pa.field(name(x.name), pa.float64() if pa.types.is_decimal(x.type) else pa.string() if pa.types.is_string_view(x.type) else x.type) for x in f.schema_arrow])
            with pq.ParquetWriter(os.path.join(folder, f"{t}.parquet"), schema, compression=codec) as w:
                for b in f.iter_batches(batch_size=rows):
                    w.write_table(pa.Table.from_batches([b.rename_columns(schema.names)]).cast(schema), row_group_size=rows)
            print("prepared", folder, t, flush=True)
    return out


def ensure_repos(repos, engines=("polars", "daft", "bodo")):
    os.makedirs(repos, exist_ok=True)
    for name, url in [("pola-tpch", "https://github.com/pola-rs/tpch.git"), ("daft-repo", "https://github.com/Eventual-Inc/Daft.git"), ("bodo-repo", "https://github.com/bodo-ai/Bodo.git")]:
        path = os.path.join(repos, name)
        if os.path.exists(path) or not any(e.startswith(name.split("-")[0]) for e in engines):
            continue  # (there, or no engine here needs it)
        sub = {"daft-repo": "benchmarking/tpch", "bodo-repo": "benchmarks/tpch"}.get(name)
        subprocess.run(["git", "clone", "--depth", "1", *(["--filter=blob:none", "--sparse"] if sub else []), url, path], check=True)
        if sub:
            subprocess.run(["git", "-C", path, "sparse-checkout", "set", sub], check=True)


# ---------------------------------------------------------------- one engine, in its own process

RUNNER = r'''
import json, os, sys, time
engine, data, sf, runs, repos, queries, T = sys.argv[1], sys.argv[2], float(sys.argv[3]), int(sys.argv[4]), sys.argv[5], json.loads(sys.argv[6]), json.loads(sys.argv[7])
path = lambda t: os.path.join(data, t + ".parquet")
sys.path.insert(0, sys.argv[8])
from answers import cell

def rows_of(table):  # a pyarrow Table -> rows of plain values
    return [[cell(v) for v in r.values()] for r in table.to_pylist()]

def report(q, f):
    times = []
    for _ in range(runs):
        t = time.time(); result = f(); times.append(time.time() - t)
    print(json.dumps({"q": q, "times": times, "rows": rows_of(result)}, default=str), flush=True)

if engine.startswith("duckdb"):
    import duckdb
    con = duckdb.connect()
    t0 = time.time()
    for t in T:
        kind = "TABLE" if engine == "duckdb-native" else "VIEW"
        con.execute(f"CREATE {kind} {t} AS SELECT * FROM read_parquet('{path(t)}')")
    print(json.dumps({"load": time.time() - t0, "version": duckdb.__version__}), flush=True)
    qs = json.load(open(os.path.join(repos, "sql.json")))
    for q in queries:
        report(q, lambda: con.sql(qs[str(q)]).to_arrow_table())

elif engine == "quixote":
    import importlib.metadata, quixote
    for t in T:
        quixote.register(t, quixote.scan_parquet(path(t)))
    print(json.dumps({"load": 0, "version": importlib.metadata.version("quixote-engine")}), flush=True)
    qs = json.load(open(os.path.join(repos, "sql.json")))
    for q in queries:
        report(q, lambda: quixote.sql(qs[str(q)]).to_arrow())

elif engine.startswith("clickhouse"):
    import re, shutil, subprocess, tempfile, pyarrow as pa, pyarrow.parquet as pq
    qs = json.load(open(os.path.join(repos, "sql.json")))
    db = tempfile.mkdtemp(prefix="pondra-ch-")
    flags = ["--schema_inference_make_columns_nullable=0"] + (["--join_use_nulls=1"] if T != ["hits"] else [])  # (SQL's outer joins pad with NULLs)
    def local(sql):  # -> (stdout, each statement's time as ClickHouse measured it)
        r = subprocess.run([os.environ["CLICKHOUSE"], "local", "--path", db, "--time", "--multiquery", *flags, "--query", sql], capture_output=True)
        err = r.stderr.decode(errors="replace")
        if r.returncode:
            raise RuntimeError(err.strip().splitlines()[-1] if err.strip() else f"exit {r.returncode}")
        return r.stdout, [float(x) for x in err.split() if re.fullmatch(r"\d+\.\d+", x)]
    # ClickHouse's names are case-sensitive and the queries' are ClickBench's (WatchID); the files' are lower case
    said = {w.lower(): w for w in sorted(set(re.findall(r"[A-Za-z_]\w*", " ".join(qs.values()))), key=lambda w: w == w.lower())[::-1]}
    try:
        t0 = time.time()
        for t in T:
            names = pq.ParquetFile(path(t)).schema_arrow.names
            src = "SELECT " + ", ".join(f"`{c}` AS `{said.get(c, c)}`" for c in names) + f" FROM file('{path(t)}', Parquet)"
            if engine == "clickhouse-native":  # (ClickBench's own sort key for hits; TPC-H's tables by their first key)
                key = "CounterID, EventDate, UserID, EventTime, WatchID" if t == "hits" else names[0]
                local(f"CREATE TABLE {t} ENGINE = MergeTree ORDER BY ({key}) AS {src}; OPTIMIZE TABLE {t} FINAL")
            else:
                local(f"CREATE VIEW {t} AS {src}")
        version = local("SELECT version()")[0].decode().strip()
        print(json.dumps({"load": time.time() - t0, "version": version}), flush=True)
        for q in queries:
            try:  # every run in one process, the last one's rows kept
                out, times = local(";\n".join([qs[str(q)] + "\nFORMAT Null"] * (runs - 1) + [qs[str(q)] + "\nFORMAT ArrowStream"]))
                print(json.dumps({"q": q, "times": times[-runs:], "rows": rows_of(pa.ipc.open_stream(out).read_all())}, default=str), flush=True)
            except Exception as e:
                print(json.dumps({"q": q, "error": str(e)[:300]}), flush=True)
    finally:
        shutil.rmtree(db, ignore_errors=True)

elif engine.startswith("pondra"):
    import http.client, pyarrow as pa
    port = int(os.environ["PONDRA_PORT"])
    qs = json.load(open(os.path.join(repos, "sql.json")))
    def run(sql):
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=3600)
        c.request("POST", "/sql?format=arrow", sql.encode(), json.loads(os.environ["PONDRA_OWNER"]))
        r = c.getresponse(); body = r.read()
        assert r.status == 200, body[:300]
        return pa.ipc.open_stream(body).read_all()
    n = [0]
    def fresh(q):  # (a new comment each run: the result cache never answers)
        n[0] += 1
        return run(qs[str(q)] + f" -- run {n[0]}")
    for q in queries:
        report(q, lambda: fresh(q))

elif engine.startswith("polars"):
    import types, polars as pl
    sys.path.insert(0, os.path.join(repos, "pola-tpch"))
    utils = types.ModuleType("queries.polars.utils")
    names = {"line_item": "lineitem", "orders": "orders", "customer": "customer", "region": "region", "nation": "nation", "supplier": "supplier", "part": "part", "part_supp": "partsupp"}
    for k, t in names.items():
        setattr(utils, f"get_{k}_ds", (lambda t: lambda: pl.scan_parquet(path(t)))(t))
    import queries.polars as qp
    sys.modules["queries.polars.utils"] = utils; qp.utils = utils
    import importlib
    how = "streaming" if engine == "polars-streaming" else "in-memory"
    for q in queries:
        m = importlib.import_module(f"queries.polars.q{q}")
        report(q, lambda: m.q().collect(engine=how).to_arrow())

elif engine == "daft":
    import daft
    sys.path.insert(0, os.path.join(repos, "daft-repo", "benchmarking", "tpch"))
    import answers_sql
    from daft import col
    def get_df(t):
        df = daft.read_parquet(path(t))
        return df.select(*[col(c).alias(c.upper()) for c in df.column_names])  # (their data is upper case; their SQL lowercases it back)
    for q in queries:
        report(q, lambda: answers_sql.get_answer(q, get_df).to_arrow())

elif engine == "bodo":
    import warnings; warnings.filterwarnings("ignore")
    import bodo.pandas as bpd, pandas, pyarrow as pa
    sys.path.insert(0, os.path.join(repos, "bodo-repo", "benchmarks", "tpch", "bodo"))
    import dataframe_queries as dq
    dq.show_output = False
    load = lambda t: bpd.read_parquet(os.path.join(data + "-upper", t + ".parquet"), dtype_backend="pyarrow")
    for q in queries:
        f = getattr(dq, f"tpch_q{q:02}")
        args = [a for a in __import__("inspect").signature(f).parameters if a not in ("pd", "scale_factor")]
        def go():
            kw = {a: load(a) for a in args}
            if q == 11: kw["scale_factor"] = sf
            res = f(**kw, pd=bpd)
            if hasattr(res, "to_pandas"): res = res.to_pandas()
            if isinstance(res, pandas.Series): res = res.to_frame()
            if not isinstance(res, pandas.DataFrame): res = pandas.DataFrame({"v": [res]})
            return pa.Table.from_pandas(res.reset_index(drop=True), preserve_index=False)
        report(q, go)
'''


def run_engine(engine, python, qs_left, env):
    """Run the queries in one process; a query that kills it (out of memory, a crash) is recorded
    and the rest go on in a new process."""
    out, left = {}, list(qs_left)
    while left:
        cmd = [python, "-c", RUNNER, engine, A.data, str(A.sf), str(A.runs), A.repos, json.dumps(left), json.dumps(tables()), os.path.dirname(HERE)]
        if engine == "bodo":  # (Bodo spawns its MPI workers; here that needs a process manager to start from)
            cmd = [os.path.join(os.path.dirname(python), "mpiexec"), "-n", "1"] + cmd
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
        last = [time.time()]  # a query that prints nothing for --timeout is killed (it hung)
        stop = threading.Event()
        def watchdog():
            while not stop.wait(5):
                if time.time() - last[0] > A.timeout:
                    p.kill()
                    return
        threading.Thread(target=watchdog, daemon=True).start()
        for line in p.stdout:
            last[0] = time.time()
            if line.startswith('{"load"'):
                out["load_s"] = round(json.loads(line)["load"], 1)
                out["version"] = json.loads(line).get("version")
            elif line.startswith("{"):
                r = json.loads(line)
                out[r["q"]] = r
                left.remove(r["q"])
                print(f"  {engine:17} q{r['q']:<2} " + (f"{min(r['times']):7.3f} s" if "times" in r else f"FAILED: {r['error'][:120]}"), flush=True)
        stop.set()
        p.wait()
        if left:  # the next query failed or took too long
            err = p.stderr.read()[-400:]
            out[left[0]] = {"q": left[0], "error": f"exit {p.returncode}" + (f": {err.strip().splitlines()[-1]}" if err.strip() else "")}
            print(f"  {engine:17} q{left[0]:<2} FAILED: {out[left[0]]['error'][:120]}", flush=True)
            left = left[1:]
    return out


def duckdb_views():
    """DuckDB over the files, to hold the answers against."""
    import duckdb
    con = duckdb.connect()
    for t in tables():
        con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{os.path.join(A.data, t)}.parquet')")
    return con


def pondra_lake(kind="TABLE"):
    """The data in a new Pondra lake: one CREATE TABLE … AS per table, as a user would, or a VIEW on each file."""
    sys.path.insert(0, os.path.join(HERE, ".."))
    import harness
    lake = tempfile.mkdtemp(prefix="pondra-tpch-")
    t0 = time.time()
    for t in tables():
        subprocess.run([harness.BIN, "sql", "--dir", lake, f"CREATE {kind} {t} AS SELECT * FROM '{os.path.join(A.data, t)}.parquet'"], check=True, capture_output=True)
    return lake, time.time() - t0


def pondra_up(lake, hot, qs, files=False):
    """Start a node on the lake, one of views on `files` as this program's own. With `hot`, run every query once and wait for the columns they
    read to be in memory; returns how long that took."""
    import harness, re
    harness.A = argparse.Namespace(s3=False, keep=False)
    env = {} if hot and A.hot_gb is None else {"PONDRA_HOT_GB": str(A.hot_gb) if hot else "0"}  # (none: the node's own, half of RAM)
    if files:
        env["PONDRA_OWNER_KEY"] = OWNER["x-pondra-owner"]
    node = harness.Node(lake, A.port, env=env, **dict(f.split("=", 1) for f in A.flag)).start()
    harness.call(A.port, "POST", "/tier", timeout=3600, headers=OWNER)  # (merges and sealing done before timing)
    t0 = time.time()
    if hot:
        for run in range(2):  # (the cache takes a file the second time a scan wants it)
            for q, sql in qs.items():
                harness.call(A.port, "POST", "/sql", (sql + f" -- warm {run}").encode(), timeout=3600)
        harness.hot_settled(A.port)  # (loading runs in the background, a file at a time)
    return node, time.time() - t0


def run():
    import re
    sys.path.insert(0, HERE)
    from tpch import queries
    sql_queries = lambda _: {i + 1: q.strip().rstrip(";") for i, q in enumerate(open(os.path.join(HERE, "clickbench-queries.sql")).read().strip().splitlines())} if A.suite == "clickbench" else queries(A.queries)
    ensure_repos(A.repos, A.engines.split(","))
    json.dump({str(k): v for k, v in sql_queries(A.queries).items()}, open(os.path.join(A.repos, "sql.json"), "w"))
    qs = list(sql_queries(A.queries))
    results, info = {}, {}
    engines = A.engines.split(",")
    lake = views = None
    if {"pondra", "pondra-cold"} & {*engines}:
        lake, load = pondra_lake()
        info["pondra_load_s"] = round(load, 1)
    if "pondra-files" in engines:
        views, _ = pondra_lake("VIEW")
    for engine in engines:
        env = dict(os.environ)
        python = {"daft": A.daft_python, "bodo": A.bodo_python}.get(engine, sys.executable)
        env["CLICKHOUSE"] = A.clickhouse
        if engine.startswith("pondra"):
            files = engine == "pondra-files"
            node, warm = pondra_up(views if files else lake, engine == "pondra", sql_queries(A.queries), files)
            if engine == "pondra":
                info["pondra_warm_s"] = round(warm, 1)
            env.update(PONDRA_PORT=str(A.port), PONDRA_OWNER=json.dumps(OWNER))
        print(f"== {engine}", flush=True)
        t = time.time()
        results[engine] = run_engine(engine, python, qs, env)
        if "load_s" in results[engine]:
            info[f"{engine}_load_s"] = results[engine].pop("load_s")
        if results[engine].get("version"):
            info[f"{engine}_version"] = results[engine].pop("version")
        info[f"{engine}_wall_s"] = round(time.time() - t, 1)
        if engine.startswith("pondra"):
            node.kill()
    for made in filter(None, (lake, views)):
        subprocess.run(["rm", "-rf", made])
    table, told = {}, sql_queries(A.queries)
    con = duckdb_views() if "duckdb" in engines else None
    for engine, rs in results.items():
        row = {}
        for q in qs:
            r = rs.get(q, {})
            if "times" not in r:
                row[q] = {"error": r.get("error", "not run")}
                continue
            word, why = ("same", "") if engine == "duckdb" else ("unchecked", "")
            if con and engine != "duckdb":
                word, why = answers.verdict(con, told[q], r["rows"], postgres=told[q].replace(*AS_POSTGRES[A.suite, q]) if (A.suite, q) in AS_POSTGRES else None)
            row[q] = {"hot": round(min(r["times"]), 3), "first": round(r["times"][0], 3), "times": [round(t, 3) for t in r["times"]], "answer": word, "same_as_duckdb": word in answers.RIGHT, **({"why": why} if why else {})}
        good = [v for v in row.values() if "hot" in v]
        row["total_hot"] = round(sum(v["hot"] for v in good), 2) if len(good) == len(qs) else None
        row["answers_match"] = sum(1 for v in good if v["same_as_duckdb"])  # (a proven tie is right too)
        table[engine] = row
    out = {"suite": A.suite, "data": A.data, "sf": A.sf, "cores": os.cpu_count(), "runs": A.runs, "info": info, "results": table}
    json.dump(out, open(A.out, "w"), indent=1)
    wide = {e: max(12, len(e) + 2) for e in table}
    print(f"\n{'':6}" + "".join(f"{e:>{wide[e]}}" for e in table))
    for q in qs:
        cells = []
        for e in table:
            v = table[e][q]
            cells.append(f"{v['hot']:>{wide[e] - 1}.3f}{ {'same': ' ', 'unchecked': ' ', 'wrong': '!'}.get(v['answer'], '~')}" if "hot" in v else f"{'FAIL':>{wide[e]}}")
        print(f"q{q:<5}" + "".join(cells))
    print(f"{'total':6}" + "".join(f"{(table[e]['total_hot'] or float('nan')):>{wide[e]}.2f}" for e in table))
    print(json.dumps(info))
    bad = False
    for e in table if con else ():
        by = collections.defaultdict(list)
        [by[table[e][q].get("answer", "failed")].append(q) for q in qs]
        print(f"{e}: {len(by['same'])} of {len(qs)} answers are DuckDB's" + "".join(f", {len(some)} {word} ({', '.join(f'q{q}' for q in some)})" for word, some in by.items() if word != "same" and some))
        [print(f"  q{q}: {table[e][q].get('why') or table[e][q].get('error')}") for q in (*by["wrong"], *by["failed"])]
        bad |= e.startswith("pondra") and bool(by["wrong"] or by["failed"])
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["prepare", "run"])
    ap.add_argument("--suite", choices=["tpch", "clickbench"], default="tpch")
    ap.add_argument("--data", required=True)
    ap.add_argument("--sf", type=float, default=1)
    ap.add_argument("--layout", default=LAYOUT, help="prepare: the files' codec and rows a row group, e.g. zstd-65536")
    ap.add_argument("--engines", default="duckdb,duckdb-native,clickhouse,clickhouse-native,quixote,pondra,pondra-cold,pondra-files,polars,polars-streaming,daft,bodo")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--timeout", type=int, default=600, help="seconds per query at most")
    ap.add_argument("--queries", default=os.path.expanduser("~/tpch/queries"))
    ap.add_argument("--repos", default=os.path.expanduser("~/bench-repos"))
    ap.add_argument("--daft-python", default=os.path.expanduser("~/venv-daft/bin/python"))
    ap.add_argument("--bodo-python", default=os.path.expanduser("~/venv-bodo/bin/python"))
    ap.add_argument("--clickhouse", default=shutil.which("clickhouse") or os.path.expanduser("~/engines/clickhouse"), help="the clickhouse binary (clickhouse.com/docs/install)")
    ap.add_argument("--port", type=int, default=8150)
    ap.add_argument("--flag", action="append", default=[], help="a pondra serve flag for the node, e.g. memory-gb=4")
    ap.add_argument("--hot-gb", type=float, help="memory for Pondra's hot columns (PONDRA_HOT_GB; the node's own by default, half of RAM)")
    ap.add_argument("--out", default="singlenode.json")
    A = ap.parse_args()
    (prepare_hits if A.suite == "clickbench" else prepare)(A.data) if A.what == "prepare" else run()
