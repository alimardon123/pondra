#!/usr/bin/env python3
"""The other table formats' rows for `catalog_bench.py`: the same writes and reads as Pondra's and DuckLake's, each through
the format's own usual Python library, on the same simulated bucket (`sim_r2.py`), counted the same way.

Each format's program runs in a process of its own (as DUCK does in `catalog_bench.py`), behind one shared prelude
(PRELUDE): it reads the bucket's requests and the clock around each step, after the library's imports, so Python's
start isn't in a step's ms. A format is its library's calls only: `make`, `load`, `writer`, `commit`, `opener`, `count`,
`scan` (see each program). Hudi is not here: its Python package only reads, its writers are Spark's and Flink's.

`formats(name, bench)` runs the rows of one format; `bench` has `port, rows, commits, queries` and `row, per, pctl`
(`catalog_bench.py`'s, handed over: importing that file would run it).
"""
import json, os, subprocess, sys, tempfile, importlib.util

MARK = "#--prelude--"
WORK = tempfile.mkdtemp(prefix="pondra-formats-")
NEW_PROCESSES = 10  # commits, each from a process of its own, that the `new process` row averages
COUNTED = ("read", "list", "write", "delete")
PRELUDE = r'''
import json, math, random, sys, time, urllib.request
PORT, ARGS = int(sys.argv[1]), json.loads(sys.argv[2])
OUT = {"steps": []}


def uri(name):
    return f"{ARGS['base']}/{name}"


def stats():
    """The bucket's requests so far, by kind (sim_r2.py's /__sim/stats)."""
    return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{PORT}/__sim/stats").read())["ops"]


def step(what, fn, times=1):
    """fn(i) for i in range(times): each call's seconds, the bucket's requests of the whole step, and the last answer."""
    before, each, answer = stats(), [], None
    t0 = time.perf_counter()
    for i in range(times):
        t1 = time.perf_counter()
        answer = fn(i)
        each.append(time.perf_counter() - t1)
    secs, after = time.perf_counter() - t0, stats()
    OUT["steps"].append({"what": what, "secs": secs, "each": each, "requests": {k: after.get(k, 0) - before.get(k, 0) for k in ("read", "list", "write", "delete")}})
    return answer


def one_row(i):
    return pa.table({"id": pa.array([i], pa.int64()), "v": pa.array([f"row {i}"], pa.string())})


def make_rows(n):
    """The load's Arrow table, made before anything is counted: id = 0..n, k = id % 1000, v random (seed 7)."""
    rng = random.Random(7)
    return pa.table({"id": pa.array(list(range(n)), pa.int64()), "k": pa.array([i % 1000 for i in range(n)], pa.int64()),
                     "v": pa.array([rng.random() for _ in range(n)], pa.float64())})


def empty(name):
    return make_rows(0) if name == "t" else one_row(0).slice(0, 0)


def reference(tbl):
    """Each query's answer by plain DuckDB over the Arrow table itself: what every format must answer."""
    import duckdb
    con = duckdb.connect()
    con.register("t", tbl)
    return {q: [list(r) for r in con.execute(sql).fetchall()] for q, sql in ARGS["queries"].items()}


def query_sql(q, source):
    """The query's SQL, run by DuckDB over the library's own scan (`source`, registered as `t`)."""
    import duckdb
    con = duckdb.connect()
    con.register("t", source)
    return [list(r) for r in con.execute(ARGS["queries"][q]).fetchall()]


def same(got, want):
    def cell(x, y):
        return math.isclose(x, y, rel_tol=1e-9) if isinstance(x, float) else x == y
    return len(got) == len(want) and all(len(g) == len(w) and all(cell(x, y) for x, y in zip(g, w)) for g, w in zip(got, want))


def do_load():
    step("make the table", lambda i: make("t"))
    tbl = make_rows(ARGS["rows"])
    step(f"load {ARGS['rows']:,} rows", lambda i: load(tbl))
    json.dump(reference(tbl), open(ARGS["ref"], "w"))


def do_stream():
    step("make the table c", lambda i: make("c"))
    h = [writer("c")]  # (one process keeps its table object open, as a writer that stays up does)

    def commit_one(i):
        h[0] = commit(h[0], i)
    step("commit, one row", commit_one, ARGS["commits"])


def do_read():
    name, q = ARGS["table"], ARGS["query"]

    def go(i):
        h = opener(name)
        return [[count(h)]] if q == "count" else query_sql(q, scan(h, q))
    got = step(ARGS["what"], go)
    want = [[ARGS["commits"]]] if name == "c" else json.load(open(ARGS["ref"]))[q]
    if not same(got, want):
        raise RuntimeError(f"{ARGS['what']}: {got} is not {want}")


def do_new():
    step("commit, one row, a new process", lambda i: commit(writer("c"), ARGS["i"]))


DO = {"load": do_load, "stream": do_stream, "read": do_read, "new": do_new}
'''


FORMATS = {}
FORMATS["delta"] = r'''
import sys
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
#--prelude--
# Delta's own Python library (deltalake, delta-rs). Its log commits in the bucket, with conditional puts (ETag) as the
# bucket has them; path-style addressing, as the simulator takes it. `count` is DeltaTable.count(), which the log's
# file statistics answer; `scan` is DeltaTable.to_pyarrow_dataset(), which DuckDB then filters and projects, pushing
# the filter and the columns into the files it reads (the files' statistics skip the rest).
STORE = {"AWS_ENDPOINT_URL": f"http://127.0.0.1:{PORT}", "AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s", "AWS_REGION": "us-east-1",
         "AWS_ALLOW_HTTP": "true", "aws_virtual_hosted_style_request": "false", "aws_conditional_put": "etag"}


def make(name):
    write_deltalake(uri(name), empty(name), mode="error", storage_options=STORE)


def load(tbl):
    write_deltalake(uri("t"), tbl, mode="append", storage_options=STORE)


def writer(name):
    return DeltaTable(uri(name), storage_options=STORE)


def commit(dt, i):
    write_deltalake(dt, one_row(i), mode="append")
    return dt


def opener(name):
    return DeltaTable(uri(name), storage_options=STORE)


def count(dt):
    return dt.count()


def scan(dt, q):
    return dt.to_pyarrow_dataset()
'''

FORMATS["iceberg"] = r'''
import sys
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError
#--prelude--
# pyiceberg's SqlCatalog: its catalog is a SQLite file outside the bucket (ARGS["catalog"]), so its requests are the
# format's own: the table's metadata and manifests, data files, and the commits' metadata files, in the bucket. Its
# FileIO is pyarrow's (pyiceberg's default), path-style, to the simulator. `count` is DataScan.count(), which the
# manifests' record counts answer. `scan` is DataScan.to_arrow() with the query's columns and row_filter (pyiceberg's
# expression syntax), so the library drops the files and the columns the query doesn't need; DuckDB then runs the SQL.
CAT = SqlCatalog("bench", uri=f"sqlite:///{ARGS['catalog']}", warehouse="s3://lake/iceberg", **{
    "s3.endpoint": f"http://127.0.0.1:{PORT}", "s3.access-key-id": "k", "s3.secret-access-key": "s", "s3.region": "us-east-1",
    "s3.force-virtual-addressing": "false"})
COLUMNS = {"group": ("k", "v"), "range": ("id", "v")}
FILTERS = {"group": None, "range": "id >= 1000 AND id <= 2000"}


def make(name):
    try:
        CAT.create_namespace("bench")
    except NamespaceAlreadyExistsError:
        pass
    CAT.create_table(f"bench.{name}", schema=empty(name).schema)


def load(tbl):
    CAT.load_table("bench.t").append(tbl)


def writer(name):
    return CAT.load_table(f"bench.{name}")


def commit(tb, i):
    tb.append(one_row(i))
    return tb


def opener(name):
    return CAT.load_table(f"bench.{name}")


def count(tb):
    return tb.scan().count()


def scan(tb, q):
    kw = {"row_filter": FILTERS[q]} if FILTERS[q] else {}
    return tb.scan(selected_fields=COLUMNS[q], **kw).to_arrow()
'''

FORMATS["lance"] = r'''
import sys
import lance
import pyarrow as pa
#--prelude--
# Lance's own library (pylance). It has no catalog: a dataset is its directory in the bucket, its versions are its
# manifests, and each commit is an append. Its object store is at the library's defaults (commits use the store's
# own conditional write), path-style to the simulator. `count` is LanceDataset.count_rows(); `scan` is
# LanceDataset.to_table() with the query's columns and filter (Lance's SQL filter), so the library reads only those.
STORE = {"aws_endpoint": f"http://127.0.0.1:{PORT}", "aws_access_key_id": "k", "aws_secret_access_key": "s", "aws_region": "us-east-1",
         "allow_http": "true", "aws_virtual_hosted_style_request": "false"}
COLUMNS = {"group": ["k", "v"], "range": ["id", "v"]}
FILTERS = {"group": None, "range": "id >= 1000 AND id <= 2000"}


def make(name):
    lance.write_dataset(empty(name), uri(name), mode="create", storage_options=STORE)


def load(tbl):
    lance.write_dataset(tbl, uri("t"), mode="append", storage_options=STORE)


def writer(name):
    return lance.dataset(uri(name), storage_options=STORE)


def commit(ds, i):
    return lance.write_dataset(one_row(i), ds, mode="append")


def opener(name):
    return lance.dataset(uri(name), storage_options=STORE)


def count(ds):
    return ds.count_rows()


def scan(ds, q):
    return ds.to_table(columns=COLUMNS[q], filter=FILTERS[q])
'''

FORMATS["paimon"] = r'''
import sys
import pyarrow as pa
from pypaimon import CatalogFactory, Schema
#--prelude--
# Paimon's own library (pypaimon), its filesystem catalog: the warehouse is a directory in the bucket, no catalog
# service. Its FileIO is pyarrow's S3 file system, path-style to the simulator. `count` is the table scan's rows
# from its manifests (the library plans the splits, DuckDB's count is not run); `scan` is the read builder with the
# query's projection and, for the range, the predicate (Paimon's own predicate builder), so the library reads only
# the files and columns the query needs; DuckDB then runs the SQL over that.
CAT = CatalogFactory.create({"warehouse": "s3://lake/paimon", "fs.s3.endpoint": f"http://127.0.0.1:{PORT}", "fs.s3.accessKeyId": "k",
                             "fs.s3.accessKeySecret": "s", "fs.s3.region": "us-east-1", "fs.s3.path.style.access": "true"})
PROJECTION = {"group": ["k", "v"], "range": ["id", "v"]}


def make(name):
    CAT.create_database("bench", True, {})
    CAT.create_table(f"bench.{name}", Schema.from_pyarrow_schema(empty(name).schema), True)


def load(tbl):
    write(CAT.get_table("bench.t"), tbl)


def write(table, tbl):
    builder = table.new_batch_write_builder()
    w, c = builder.new_write(), builder.new_commit()
    w.write_arrow(tbl)
    c.commit(w.prepare_commit())
    w.close()
    c.close()


def writer(name):
    return CAT.get_table(f"bench.{name}")


def commit(table, i):
    write(table, one_row(i))
    return table


def opener(name):
    return CAT.get_table(f"bench.{name}")


def count(table):
    rb = table.new_read_builder()
    return sum(s.row_count for s in rb.new_scan().plan().splits())


def scan(table, q):
    rb = table.new_read_builder().with_projection(PROJECTION[q])
    if q == "range":
        rb = rb.with_filter(rb.new_predicate_builder().between("id", 1000, 2000))
    splits = rb.new_scan().plan().splits()
    return rb.new_read().to_arrow(splits)
'''

SYSTEM = {"delta": "delta", "iceberg": "iceberg, sqlite catalog", "paimon": "paimon, filesystem catalog", "lance": "lance"}
MODULE = {"delta": "deltalake", "iceberg": "pyiceberg", "paimon": "pypaimon", "lance": "lance"}


def missing(name):
    """The line to print instead of a format's rows when its library isn't installed, or None."""
    if importlib.util.find_spec(MODULE[name]) is None:
        return f"{name}: skipped, pip install {MODULE[name]}"
    return None


def program(name, args):
    """The format's program text, its prelude in place, with its dispatch on the end."""
    return FORMATS[name].replace(MARK, PRELUDE) + "\nDO[ARGS['do']]()\nprint(json.dumps(OUT))\n"


def run(name, bench, do, **more):
    """One process of the format, doing `do` (ARGS: the bucket's base, the table and the rest): its steps, as the program reports them."""
    args = {"do": do, "base": f"s3://lake/{name}", "rows": bench.rows, "commits": bench.commits, "queries": bench.queries,
            "ref": os.path.join(WORK, f"{name}-ref.json"), "catalog": os.path.join(WORK, f"{name}.sqlite"), **more}
    r = subprocess.run([sys.executable, "-I", "-c", program(name, args), str(bench.port), json.dumps(args)], capture_output=True, text=True, timeout=3600)
    if r.returncode:
        raise RuntimeError(f"{name} {do}: " + r.stderr.strip()[-1500:])
    return json.loads(r.stdout.strip().splitlines()[-1])["steps"]


def formats(name, bench):
    """The rows of one format: its load, its commits, its cold reads (each a new process), its commits from new processes."""
    system = SYSTEM[name]
    for s in run(name, bench, "load"):
        bench.row(system, s["what"], s["requests"], s["secs"])
    for s in run(name, bench, "stream"):
        if s["what"] == "commit, one row":
            bench.row(system, "commit, one row", bench.per(s["requests"], bench.commits), s["secs"] / bench.commits,
                      p50_ms=bench.pctl(s["each"], 50), p99_ms=bench.pctl(s["each"], 99))
        else:
            bench.row(system, s["what"], s["requests"], s["secs"])
    for q in bench.queries:
        for s in run(name, bench, "read", table="t", query=q, what="open, cold: count(*)" if q == "count" else f"query, cold: {q}"):
            bench.row(system, s["what"], s["requests"], s["secs"])
    for s in run(name, bench, "read", table="c", query="count", what="open, cold: count(*) after the commits"):
        bench.row(system, s["what"], s["requests"], s["secs"])
    total, secs = {k: 0 for k in COUNTED}, []
    for i in range(NEW_PROCESSES):
        s = run(name, bench, "new", i=i)[0]
        total = {k: total[k] + s["requests"][k] for k in COUNTED}
        secs.append(s["secs"])
    bench.row(system, "commit, one row, a new process each", bench.per(total, NEW_PROCESSES), sum(secs) / NEW_PROCESSES,
              p50_ms=bench.pctl(secs, 50), p99_ms=bench.pctl(secs, 99))
