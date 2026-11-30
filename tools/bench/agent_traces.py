#!/usr/bin/env python3
"""Agent traces, shaped like an agent framework's traces: the T1 workload and its P1 part (smithdb-2026-11-30 review, picks T1 and P1).

A seeded generator makes traces. Each trace is a tree of 50 to 500 runs (spans): `parent_id` is another run of the same trace,
NULL at the root, and children start and end inside their parent. Tenants (20, a few big ones) and projects (5 each), a thread
for 1 trace in 4, tags, JSON metadata, and text payloads (mostly 100 B to 4 KB, 1 in 1,000 up to 1 MB). The same rows go into
`runs_parquet` and `runs_vortex` (WITH (file_format = 'vortex')) on one lake. A type the lake refuses is recorded with its error and
replaced by the nearest type that every format takes (tags as text, metadata as text), and the replacement is in the output.

What it measures, in plain words:
- load: seconds per table, in batches of 1,000 rows over POST /append, then CHECKPOINT and the hot tier settling;
- six queries (trace tree, single run, runs filtering, full text, threads, aggregations), each run --calls times with random
  parameters drawn from the data, on one node and on three nodes on the same lake. P50 and P99 per query per format, and whether
  every answer is the same in both formats (rows sorted, compared by hash);
- ingest: 4 writers appending 1,000-row batches for 60 s: rows per second, the ack time, and the time from ack until another
  connection sees the newest batch's last row (older batches acked meanwhile skipped), with the poll query's own time;
- P1: spans that arrive in parts. 200k start events first, then the end events in random order, through a keyed table
  (INSERT ... ON CONFLICT (id) DO UPDATE) and through two appends and a view (span_starts LEFT JOIN span_ends). End events per
  second, ack P50/P99 and the node's CPU seconds per 1,000 end events, with 1 and with 4 clients. Then single-run and runs
  filtering against both, checked for the same rows.

The article's numbers are a reference only (it gives no hardware or data size), so nothing here is a claim against them.

  agent_traces.py [--bin PATH] [--traces 2000] [--calls 200] [--part load|queries|three|ingest|p1|all] [--formats parquet,vortex]
                  [--port 9800] [--lake DIR] [--out FILE] [--seed 1] [--ingest-secs 60] [--p1-rows 200000] [--clean]

Ports used: --port (node 1, and nodes 2 and 3 at +1 and +2 in the three-node run), +10 for ingest, +20 for P1.
Results are merged into --out (default /tmp/pondra-traces/results.json), one key per part. Vortex needs a build with
`--features vortex`; with another build, pass --formats parquet.
"""
import argparse, datetime, hashlib, http.client, itertools, json, math, os, queue, random, shutil, statistics, sys, tempfile, threading, time, traceback, uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import harness
from harness import Node

WORK = os.path.join(tempfile.gettempdir(), "pondra-traces")
EPOCH = datetime.datetime(1970, 1, 1)
BASE = datetime.datetime(2026, 11, 1)  # the traces spread over the 30 days from here
BASE_US = (BASE - EPOCH) // datetime.timedelta(microseconds=1)
DAY_US = 86_400 * 10**6
RUNS_KEPT = 2000  # run ids kept (a reservoir sample) for the single-run parameters
WARM = 20  # untimed calls per format before each query's timed calls
SUMMARY = ["id", "trace_id", "parent_id", "name", "run_type", "model", "start_time", "latency_ms", "status",
           "prompt_tokens", "completion_tokens", "cost", "tags"]  # a runs page: no inputs, outputs or metadata
SUMMARY_SQL = ", ".join(SUMMARY)
RUN = uuid.uuid4().hex[:6]  # the lake keeps each producer's last seq: every run names its own producers
FORMATS = {"parquet": "", "vortex": " WITH (file_format = 'vortex')"}
TYPE_CANDIDATES = [("tags", ["VARCHAR[]", "VARCHAR"]), ("metadata", ["JSON", "JSONB", "VARCHAR"])]
END = {"end_time", "latency_ms", "status", "error", "outputs", "prompt_tokens", "completion_tokens", "cost"}
# (name, type): TAGS and META stand for the types the probe chose (sch)
COLS = [("id", "VARCHAR"), ("trace_id", "VARCHAR"), ("parent_id", "VARCHAR"), ("tenant", "VARCHAR"), ("project", "VARCHAR"),
        ("thread_id", "VARCHAR"), ("name", "VARCHAR"), ("run_type", "VARCHAR"), ("model", "VARCHAR"), ("start_time", "TIMESTAMP"),
        ("end_time", "TIMESTAMP"), ("latency_ms", "DOUBLE"), ("status", "VARCHAR"), ("error", "VARCHAR"),
        ("prompt_tokens", "BIGINT"), ("completion_tokens", "BIGINT"), ("cost", "DOUBLE"), ("tags", "TAGS"), ("metadata", "META"),
        ("inputs", "VARCHAR"), ("outputs", "VARCHAR")]
START_COLS = [c for c in COLS if c[0] not in END]  # what a start event carries
END_COLS = [("id", "VARCHAR")] + [c for c in COLS if c[0] in END]  # what an end event carries (with the id)
END_NAMES = {c for c, _ in END_COLS}
SIX = [("trace_tree", "Trace tree load"), ("single_run", "Single run load"), ("runs_filter", "Runs filtering"),
       ("full_text", "Full-text search"), ("threads", "Threads filtering"), ("aggregate", "Aggregations")]

TENANTS = [f"tenant-{k:02d}" for k in range(20)]
TENANT_W = [1 / (k + 1) for k in range(20)]  # Zipf-ish: a few big tenants
ENVS, ENV_W = ["prod", "staging", "dev"], [0.7, 0.2, 0.1]
MODELS = ["model-a-large", "model-a-small", "model-b-large", "model-b-small", "model-c", "model-d-mini"]
PRICES = [(3.0, 15.0), (0.25, 1.25), (2.5, 10.0), (0.15, 0.6), (1.0, 4.0), (0.1, 0.4)]  # USD per 1M tokens, in and out
NAMES = ["retrieve", "generate", "route", "rerank", "embed", "parse", "summarize", "classify", "call_api", "agent_step", "format", "validate"]
RUN_TYPES, RUN_W = ["llm", "tool", "chain", "retriever"], [0.4, 0.3, 0.2, 0.1]
TAGS = ["eval", "prod", "beta", "canary", "regression", "dev", "batch", "nightly", "user-facing", "internal", "slow", "cached"]
ERRORS = ["timeout after 30 s", "rate limit exceeded", "invalid tool arguments", "upstream returned 503",
          "context length exceeded", "empty response"]
WORDS = ("the model agent tool search query answer document user context error retry plan step result summary code file table "
         "order customer invoice price route weather city date email index vector chunk prompt response token stream trace span run "
         "thread tenant project metadata latency cost budget review test deploy merge branch commit report sales region forecast alert "
         "ticket support refund account profile session cache memory graph node edge filter join sort limit done ok yes no").split()

_POOL = None


def get_pool():
    """The text every payload is cut from: 700k seeded words (about 4 MB). Built once, read-only after."""
    global _POOL
    if _POOL is None:
        rng = random.Random(3)
        _POOL = " ".join(rng.choice(WORDS) for _ in range(700_000))
    return _POOL


def new_id(rng):
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def size(rng):
    if rng.random() < 0.001:
        return rng.randint(100_000, 1_000_000)
    return int(math.exp(rng.uniform(math.log(100), math.log(4096))))


def text(rng, n):
    pool = get_pool()
    s = rng.randrange(len(pool) - n)
    return pool[s:s + n]


def keep(info, srng, sid):
    """Reservoir sample of run ids (for the single-run parameters): RUNS_KEPT of them, the same for the same seed."""
    info["seen"] += 1
    if len(info["runs"]) < RUNS_KEPT:
        info["runs"].append(sid)
    else:
        j = srng.randrange(info["seen"])
        if j < RUNS_KEPT:
            info["runs"][j] = sid


def gen_rows(seed, traces, info=None):
    """The runs of `traces` traces, trace by trace, as dicts of COLS. With `info`, each trace is added to info["traces"]
    as (trace_id, tenant, project, thread, start_us) and run ids are sampled into info["runs"]."""
    rng, srng = random.Random(seed), random.Random(seed + 7)
    if info is not None:
        info.setdefault("seen", 0)
    for _ in range(traces):
        tenant = TENANTS[rng.choices(range(len(TENANTS)), weights=TENANT_W)[0]]
        project = f"{tenant}-p{rng.randrange(5)}"
        trace_id = new_id(rng)
        thread = f"thread-{rng.randrange(2000):04d}" if rng.random() < 0.25 else None
        env, user = rng.choices(ENVS, ENV_W)[0], f"user-{rng.randrange(5000)}"
        n = rng.randint(50, 500)
        start0 = BASE_US + rng.randrange(30 * DAY_US)
        spans = [[new_id(rng), start0, start0 + rng.randrange(10**5, 3 * 10**8), None]]  # the root: [id, start, end, parent index]
        for i in range(1, n):
            p = rng.randrange(i)
            _, ps, pe, _ = spans[p]
            start = ps + rng.randrange((pe - ps) // 3 + 1)
            end = start + rng.randrange((pe - start) // 2 + 1)  # inside the parent: start >= ps, end <= pe
            spans.append([new_id(rng), start, end, p])
        if info is not None:
            info["traces"].append((trace_id, tenant, project, thread, start0))
        for sid, s, e, p in spans:
            rtype = rng.choices(RUN_TYPES, RUN_W)[0]
            if rtype == "llm":
                m = rng.randrange(len(MODELS))
                model, pt, ct = MODELS[m], rng.randint(20, 4000), rng.randint(5, 2000)
                cin, cout = PRICES[m]
                cost = (pt * cin + ct * cout) / 1e6
            else:
                model, pt, ct, cost = None, None, None, 0.0
            failed = rng.random() < 0.03
            row = {"id": sid, "trace_id": trace_id, "parent_id": spans[p][0] if p is not None else None,
                   "tenant": tenant, "project": project, "thread_id": thread, "name": rng.choice(NAMES), "run_type": rtype,
                   "model": model, "start_time": s, "end_time": e, "latency_ms": (e - s) / 1000.0,
                   "status": "error" if failed else "ok", "error": rng.choice(ERRORS) if failed else None,
                   "prompt_tokens": pt, "completion_tokens": ct, "cost": cost,
                   "tags": rng.sample(TAGS, rng.randint(0, 4)),
                   "metadata": json.dumps({"env": env, "user": user, "version": f"{rng.randrange(1, 5)}.{rng.randrange(10)}"}),
                   "inputs": None, "outputs": None}
            row["inputs"] = text(rng, size(rng))
            row["outputs"] = text(rng, size(rng))
            if info is not None:
                keep(info, srng, sid)
            yield row


def batches(rows, size_=1000):
    buf = []
    for r in rows:
        buf.append(r)
        if len(buf) == size_:
            yield buf
            buf = []
    if buf:
        yield buf


def to_ipc(rows, cols, sch):
    """An Arrow IPC stream of `rows` with the columns `cols` (typed by sch)."""
    import pyarrow as pa
    arrays = []
    for name, typ in cols:
        vals = [r[name] for r in rows]
        if name in ("start_time", "end_time"):
            arr = pa.array(vals, pa.int64()).cast(pa.timestamp("us"))
        elif name == "tags":
            arr = pa.array(vals, pa.list_(pa.string())) if sch["tags"] == "VARCHAR[]" else pa.array([json.dumps(v) for v in vals], pa.string())
        elif typ == "DOUBLE":
            arr = pa.array(vals, pa.float64())
        elif typ == "BIGINT":
            arr = pa.array(vals, pa.int64())
        else:
            arr = pa.array(vals, pa.string())
        arrays.append(arr)
    batch = pa.RecordBatch.from_arrays(arrays, names=[n for n, _ in cols])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as w:
        w.write_batch(batch)
    return sink.getvalue().to_pybytes()


def sql_type(typ, sch):
    if typ == "TAGS":
        return sch["tags"]
    if typ == "META":
        return sch["metadata"]
    return typ


def create_sql(name, sch, clause, cols=COLS, pk=False):
    body = ", ".join(f"{n} {sql_type(t, sch)}" + (" PRIMARY KEY" if pk and n == "id" else "") for n, t in cols)
    return f"CREATE TABLE {name} ({body}){clause}"


def lit_str(s):
    return "'" + s.replace("'", "''") + "'"


def lit(name, v, sch):
    """A SQL literal of a value of column `name`."""
    if v is None:
        return "NULL"
    if name in ("start_time", "end_time"):
        return f"TIMESTAMP '{(EPOCH + datetime.timedelta(microseconds=v)).strftime('%Y-%m-%d %H:%M:%S.%f')}'"
    if name == "tags":
        if sch["tags"] != "VARCHAR[]":
            return lit_str(json.dumps(v))
        return "ARRAY[" + ", ".join(lit_str(t) for t in v) + "]" if v else "ARRAY[]::VARCHAR[]"
    if isinstance(v, str):
        return lit_str(v)
    if isinstance(v, float):
        return repr(v)
    return str(v)


def pct(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, max(0, math.ceil(p * len(xs)) - 1))], 3)


def save(path, res):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(res, f, indent=1)
    os.replace(tmp, path)


class Failed(RuntimeError):
    """A request the node answered with a status other than 200: the error the node gave, by name."""


class Conn:
    """One keep-alive connection to a node. A broken connection is re-opened on the next call."""

    def __init__(self, port):
        self.port, self.c = port, None
        self.reset()

    def reset(self):
        if self.c is not None:
            self.c.close()
        self.c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=900)

    def request(self, method, path, body=b"", headers=None):
        try:
            self.c.request(method, path, body, headers or {})
            r = self.c.getresponse()
            return r.status, r.getheader("x-pondra-sqlstate"), r.read()
        except Exception:
            self.reset()
            raise

    def sql(self, text_):
        status, code, data = self.request("POST", "/sql", text_.encode())
        if status != 200:
            raise Failed(f"{status} {code or ''}: {data[:300].decode(errors='replace')}")
        return json.loads(data) if data[:1] in (b"[", b"{") else data

    def append(self, table, producer, seq, body):
        return self.request("POST", f"/append/{table}?producer={producer}&seq={seq}", body,
                            {"content-type": "application/vnd.apache.arrow.stream"})


def choose_types(conn, formats):
    """Probe each format and each type candidate with a scratch table. Returns (sch, probe, usable formats): sch is the first
    candidate for each column that every usable format takes; probe holds every try and every refusal, with its error."""
    probe = {"refused": {}, "tried": []}
    usable = []
    for f in formats:
        try:
            conn.sql(f"CREATE TABLE tp_fmt (id VARCHAR){FORMATS[f]}")
            conn.sql("DROP TABLE tp_fmt")
            usable.append(f)
        except Failed as e:
            probe["refused"][f] = {"stage": "probe", "error": str(e)}
    sch = {}
    for col, cands in TYPE_CANDIDATES:
        for typ in cands:
            ok = True
            for f in usable:
                try:
                    conn.sql(f"CREATE TABLE tp_col (x {typ}){FORMATS[f]}")
                    conn.sql("DROP TABLE tp_col")
                    probe["tried"].append({"column": col, "type": typ, "format": f, "ok": True})
                except Failed as e:
                    probe["tried"].append({"column": col, "type": typ, "format": f, "ok": False, "error": str(e)})
                    ok = False
                    break
            if ok:
                sch[col] = typ
                break
        else:
            raise RuntimeError(f"no type for {col} that every format takes")
    return sch, probe, usable


def env_pred(sch, env):
    if sch["metadata"] == "VARCHAR":
        return "metadata LIKE '%\"env\": \"" + env + "\"%'"
    return "metadata->>'env' = '" + env + "'"


def tag_pred(sch, tag):
    if sch["tags"] == "VARCHAR":
        return "tags LIKE '%\"" + tag + "\"%'"
    return "array_has(tags, '" + tag + "')"


def q_sql(q, t, p, sch):
    def scope():
        return f"tenant = '{p['tenant']}' AND project = '{p['project']}'"
    if q == "trace_tree":
        return f"SELECT * FROM {t} WHERE trace_id = '{p['trace']}' ORDER BY start_time"
    if q == "single_run":
        return f"SELECT * FROM {t} WHERE id = '{p['run']}'"
    if q == "runs_filter":
        return (f"SELECT {SUMMARY_SQL} FROM {t} WHERE {scope()} AND {env_pred(sch, 'prod')} AND {tag_pred(sch, p['tag'])}"
                f" AND latency_ms > 1000 AND status = 'error' AND start_time >= TIMESTAMP '{p['day']}'"
                " ORDER BY start_time DESC, id LIMIT 50")
    if q == "full_text":
        return (f"SELECT {SUMMARY_SQL} FROM {t} WHERE {scope()} AND (inputs ILIKE '%{p['word']}%' OR outputs ILIKE '%{p['word']}%')"
                " ORDER BY start_time DESC, id LIMIT 50")
    if q == "threads":
        return f"SELECT {SUMMARY_SQL} FROM {t} WHERE {scope()} AND thread_id = '{p['thread']}' ORDER BY start_time DESC, id LIMIT 50"
    if q == "aggregate":
        return (f"SELECT date_trunc('day', start_time) AS day, model, sum(cost) AS cost, avg(latency_ms) AS avg_latency_ms,"
                " approx_percentile_cont(latency_ms, 0.99) AS p99_latency_ms, sum(prompt_tokens) AS prompt_tokens,"
                f" sum(completion_tokens) AS completion_tokens FROM {t} WHERE tenant = '{p['tenant']}'"
                " AND start_time >= TIMESTAMP '2026-11-01 00:00:00' AND start_time < TIMESTAMP '2026-12-01 00:00:00'"
                " GROUP BY 1, 2 ORDER BY 1, 2")
    raise KeyError(q)


def params_for(q, info, n, seed, tag=""):
    """n parameter sets for query q, drawn from the data (the same for every format: seeded by q)."""
    rng = random.Random(f"{seed}/{q}/{tag}")
    traces = info["traces"]
    thr = [t for t in traces if t[3]]
    out = []
    for _ in range(n):
        p = {}
        if q == "trace_tree":
            p["trace"] = rng.choice(traces)[0]
        elif q == "single_run":
            p["run"] = rng.choice(info["runs"])
        elif q == "threads":
            if thr:
                _, tenant, project, thread, _ = rng.choice(thr)
            else:
                _, tenant, project, _, _ = rng.choice(traces)
                thread = f"thread-{rng.randrange(2000):04d}"
            p.update(tenant=tenant, project=project, thread=thread)
        else:
            _, tenant, project, _, _ = rng.choice(traces)
            if q == "aggregate":
                p["tenant"] = tenant
            else:
                p.update(tenant=tenant, project=project)
            if q == "runs_filter":
                day = BASE + datetime.timedelta(days=rng.randrange(30))
                p.update(tag=rng.choice(TAGS), day=day.strftime("%Y-%m-%d 00:00:00"))
            if q == "full_text":
                p["word"] = rng.choice(WORDS)
        out.append(p)
    return out


def pctl_row(xs):
    return {"p50_ms": pct(xs, 0.5), "p99_ms": pct(xs, 0.99)}


def canon_row(q, x):
    """A row as the formats are compared: floats to 9 significant digits (a sum's or an average's last bits follow the order
    rows reach it), and the aggregate query's approximate percentile left out (compared apart, `approx_p99_gap_max`)."""
    out = {}
    for k, v in x.items():
        if q == "aggregate" and k == "p99_latency_ms":
            continue
        out[k] = float(f"{v:.9g}") if isinstance(v, float) else v
    return json.dumps(out, sort_keys=True)


def interleave(conn, q, params, formats, sch, warm):
    """Warm-up first (untimed: each format runs the `warm` parameter sets once), then len(params) timed calls for each
    (label, table) in formats, in rounds of 20 calls: the formats in turn, the order reversed in odd rounds. Compares the
    answers of the first two formats call by call (rows sorted, hashed, as `canon_row` reads them)."""
    labels = [label for label, _ in formats]
    warm_err = {label: 0 for label in labels}
    for label, table in formats:
        for i, p in enumerate(warm):
            try:
                conn.sql(q_sql(q, table, p, sch) + f" -- t1 {label} warm {i}")
            except Exception:
                warm_err[label] += 1
    lat = {label: {} for label in labels}
    dig = {label: {} for label in labels}
    nrows = {label: {} for label in labels}
    errors = {label: [] for label in labels}
    approx = {label: {} for label in labels}
    canons = {label: {} for label in labels}
    for r0 in range(0, len(params), 20):
        order = formats if (r0 // 20) % 2 == 0 else formats[::-1]
        for label, table in order:
            for i in range(r0, min(r0 + 20, len(params))):
                sql = q_sql(q, table, params[i], sch)
                try:
                    s = time.perf_counter()
                    rows = conn.sql(sql + f" -- t1 {label} {i}")
                    lat[label][i] = (time.perf_counter() - s) * 1000
                except Exception as e:
                    errors[label].append({"i": i, "error": f"{type(e).__name__}: {str(e)[:300]}"})
                    continue
                canon = sorted(canon_row(q, x) for x in rows)
                canons[label][i] = canon
                dig[label][i] = hashlib.sha1("\n".join(canon).encode()).hexdigest()
                nrows[label][i] = len(rows)
                if q == "aggregate":
                    approx[label][i] = {(x.get("day"), x.get("model")): x.get("p99_latency_ms") for x in rows}
    summary = {}
    for label in labels:
        xs = list(lat[label].values())
        counts = list(nrows[label].values())
        summary[label] = {"calls": len(xs), "errors": len(errors[label]), **pctl_row(xs), "first_errors": errors[label][:3],
                          "rows_min": min(counts) if counts else None,
                          "rows_median": statistics.median(counts) if counts else None,
                          "rows_max": max(counts) if counts else None,
                          "rows_mean": round(sum(counts) / max(1, len(counts)), 1)}
    diffs = []
    if len(labels) >= 2:
        a, b = labels[0], labels[1]
        for i in range(len(params)):
            if dig[a].get(i) != dig[b].get(i):
                d = {"i": i, "params": params[i], a: nrows[a].get(i), b: nrows[b].get(i)}
                if len(diffs) < 3:  # (the first rows that differ, each side's, cut short)
                    only_a = sorted(set(canons[a].get(i, [])) - set(canons[b].get(i, [])))
                    only_b = sorted(set(canons[b].get(i, [])) - set(canons[a].get(i, [])))
                    d["only_" + a] = [r[:600] for r in only_a[:2]]
                    d["only_" + b] = [r[:600] for r in only_b[:2]]
                diffs.append(d)
    out = {"warmup": {"calls_per_format": len(warm), "errors": warm_err}, "formats": summary,
           "differences": len(diffs), "first_differences": diffs[:5]}
    if q == "aggregate" and len(labels) >= 2:
        # (approx_percentile_cont's digest depends on the order rows reach it, so it is compared apart: the largest relative gap)
        gaps = [abs(x - y) / max(abs(x), abs(y)) for i in approx[a] if i in approx[b] for k, x in approx[a][i].items()
                for y in [approx[b][i].get(k)] if isinstance(x, (int, float)) and isinstance(y, (int, float)) and max(abs(x), abs(y)) > 0]
        out["approx_p99_gap_max"] = round(max(gaps), 6) if gaps else 0.0
    return out


def run_six(port, formats, info, sch, calls, seed):
    conn = Conn(port)
    out = {}
    for q, title in SIX:
        out[q] = interleave(conn, q, params_for(q, info, calls, seed), formats, sch, params_for(q, info, WARM, seed, "warm"))
        print(f"  {title}: " + ", ".join(f"{k} P50 {v['p50_ms']} ms P99 {v['p99_ms']} ms ({v['errors']} errors, rows min {v['rows_min']} "
                                        f"median {v['rows_median']} max {v['rows_max']})" for k, v in out[q]["formats"].items())
              + f"; differences {out[q]['differences']}", flush=True)
    return out


def cpu_s(pid):
    """utime + stime of a process, in seconds (/proc/<pid>/stat: the fields after the command name)."""
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def load_info(a):
    path = a.lake.rstrip("/") + ".meta.json"
    if not os.path.exists(path):
        raise RuntimeError(f"{path} is missing: run --part load first")
    with open(path) as f:
        return json.load(f)


def usable_formats(a, res):
    if "types" not in res:
        raise RuntimeError("no types in the results: run --part load first")
    sch = res["types"]["chosen"]
    fmts = [(f, f"runs_{f}") for f in res["types"]["usable"] if res["load"].get(f, {}).get("rows_counted")]
    return sch, fmts


def part_load(a, res):
    if os.path.exists(a.lake):
        shutil.rmtree(a.lake)
    os.makedirs(a.lake)
    info = {"traces": [], "runs": [], "seen": 0}
    for _ in gen_rows(a.seed, a.traces, info):  # one pass for the query parameters (the rows are generated again per table)
        pass
    with open(a.lake.rstrip("/") + ".meta.json", "w") as f:
        json.dump({"traces": info["traces"], "runs": info["runs"], "rows": info["seen"]}, f)
    res["meta"] = {"traces": a.traces, "runs": info["seen"], "threads": sum(1 for t in info["traces"] if t[3])}
    node = Node(a.lake, a.port, bin=a.bin).start()
    try:
        conn = Conn(a.port)
        sch, probe, usable = choose_types(conn, a.formats)
        res["types"] = {"chosen": sch, "usable": usable, "probe": probe}
        res["load"] = {}
        for f in a.formats:
            if f not in usable:
                res["load"][f] = {"table": f"runs_{f}", "refused": probe["refused"][f]}
                print(f"{f}: refused at the probe: {probe['refused'][f]['error']}", flush=True)
                save(a.out, res)
                continue
            table = f"runs_{f}"
            entry = {"table": table}
            res["load"][f] = entry
            try:
                conn.sql(create_sql(table, sch, FORMATS[f]))
                s = time.perf_counter()
                acks, n, seq = [], 0, 0
                for chunk in batches(gen_rows(a.seed, a.traces)):
                    seq += 1
                    body = to_ipc(chunk, COLS, sch)
                    t = time.perf_counter()
                    status, code, data = conn.append(table, f"load-{table}-{RUN}", seq, body)
                    acks.append((time.perf_counter() - t) * 1000)
                    if status != 200:
                        raise Failed(f"append {seq}: {status} {code}: {data[:300]!r}")
                    n += len(chunk)
                entry.update(load_s=round(time.perf_counter() - s, 2), batches=seq, rows=n,
                             ack_ms_p50=pct(acks, 0.5), ack_ms_p99=pct(acks, 0.99))
                s = time.perf_counter()
                entry["checkpoint"] = conn.sql("CHECKPOINT")
                entry["checkpoint_s"] = round(time.perf_counter() - s, 2)
                s = time.perf_counter()
                harness.hot_settled(a.port)
                entry["settle_s"] = round(time.perf_counter() - s, 2)
                entry["rows_counted"] = conn.sql(f"SELECT count(*) AS n FROM {table}")[0]["n"]
            except Exception as e:
                entry["error"] = f"{type(e).__name__}: {str(e)[:400]}"
                print(f"{table}: {entry['error']}", flush=True)
            print(f"{table}: {json.dumps({k: v for k, v in entry.items() if k != 'checkpoint'})}", flush=True)
            save(a.out, res)
    finally:
        node.kill()


def part_queries(a, res):
    sch, formats = usable_formats(a, res)
    info = load_info(a)
    node = Node(a.lake, a.port, bin=a.bin).start()
    try:
        res.setdefault("queries", {})["1 node"] = run_six(a.port, formats, info, sch, a.calls, a.seed)
    finally:
        node.kill()


def part_three(a, res):
    sch, formats = usable_formats(a, res)
    info = load_info(a)
    nodes = []
    try:
        for k in range(3):  # the first node is the one the queries go to
            nodes.append(Node(a.lake, a.port + k, bin=a.bin).start())
        deadline = time.time() + 120
        while len(harness.call(a.port, "GET", "/stats").get("nodes", ())) < 3:
            if time.time() > deadline:
                raise RuntimeError("three nodes never listed in /stats")
            time.sleep(0.2)
        res.setdefault("queries", {})["3 nodes"] = run_six(a.port, formats, info, sch, a.calls, a.seed)
    finally:
        for n in nodes:
            n.kill()


def ingest_run(port, table, sch, secs, writers):
    """`writers` clients append 1,000-row batches for `secs` seconds. A poller per writer checks, over a second connection,
    until the newest batch acked is visible (its last row counted, every 10 ms), skipping the batches acked meanwhile; the
    poll query's own time is reported beside it."""
    t_start = time.perf_counter()
    acks = [[] for _ in range(writers)]
    rows_acked = [0] * writers
    last_ack = [t_start] * writers
    errs = [[] for _ in range(writers)]
    vis_q = [queue.Queue() for _ in range(writers)]
    vis = [[] for _ in range(writers)]
    vis_fail = [0] * writers
    skipped = [0] * writers
    polls = [[] for _ in range(writers)]
    run = f"ingest-{table}-{RUN}"

    def writer(w):
        conn = Conn(port)
        gen = batches(gen_rows(1000 + w, 10**9))
        seq = 0
        try:
            while time.perf_counter() - t_start < secs:
                chunk = next(gen)
                seq += 1
                body = to_ipc(chunk, COLS, sch)
                s = time.perf_counter()
                status, code, data = conn.append(table, f"{run}-{w}", seq, body)
                t = time.perf_counter()
                if status != 200:
                    errs[w].append(f"append {seq}: {status} {code}: {data[:200]!r}")
                    break
                acks[w].append((t - s) * 1000)
                rows_acked[w] += len(chunk)
                last_ack[w] = t
                vis_q[w].put((chunk[-1]["id"], t))
        finally:
            vis_q[w].put(None)

    def poller(w):
        # (each turn takes the newest batch acked and skips the older ones still queued: a poller that checked every batch
        # in turn fell behind the writer, and its wait was the queue's, not the node's)
        conn = Conn(port)
        ended = False
        while not ended:
            item = vis_q[w].get()
            while True:
                try:
                    newer = vis_q[w].get_nowait()
                except queue.Empty:
                    break
                skipped[w] += 1
                if newer is None:
                    ended = True
                    break
                item = newer
            if item is None:
                break
            last, t_ack = item
            while True:
                try:
                    s = time.perf_counter()
                    n = conn.sql(f"SELECT count(*) AS n FROM {table} WHERE id = '{last}'")[0]["n"]
                    polls[w].append((time.perf_counter() - s) * 1000)
                except Exception as e:
                    errs[w].append(f"poll: {type(e).__name__}: {str(e)[:200]}")
                    break
                if n == 1:
                    vis[w].append((time.perf_counter() - t_ack) * 1000)
                    break
                if time.perf_counter() - t_ack > 60:
                    vis_fail[w] += 1
                    break
                time.sleep(0.01)

    threads = [threading.Thread(target=writer, args=(w,)) for w in range(writers)]
    threads += [threading.Thread(target=poller, args=(w,)) for w in range(writers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    all_acks = [x for w in acks for x in w]
    all_vis = [x for w in vis for x in w]
    elapsed = max(last_ack) - t_start
    total = sum(rows_acked)
    return {"writers": writers, "secs_asked": secs, "elapsed_s": round(elapsed, 2), "rows": total,
            "rows_per_s": round(total / elapsed) if elapsed > 0 else None, "batches": len(all_acks),
            "ack_ms_p50": pct(all_acks, 0.5), "ack_ms_p99": pct(all_acks, 0.99),
            "visible_ms_p50": pct(all_vis, 0.5), "visible_ms_p99": pct(all_vis, 0.99), "visible_samples": len(all_vis),
            "visible_skipped": sum(skipped), "poll_ms_p50": pct([x for w in polls for x in w], 0.5),
            "poll_ms_p99": pct([x for w in polls for x in w], 0.99),
            "visible_timeouts": sum(vis_fail), "errors": [e for w in errs for e in w][:5]}


def part_ingest(a, res):
    sch, _ = usable_formats(a, res)
    usable = res["types"]["usable"]
    node = Node(a.lake, a.port + 10, bin=a.bin).start()
    res["ingest"] = {}
    try:
        conn = Conn(a.port + 10)
        for f in a.formats:
            table = f"ingest_{f}"
            if f not in usable:
                res["ingest"][f] = {"refused": res["types"]["probe"]["refused"][f]}
            else:
                try:
                    conn.sql(create_sql(table, sch, FORMATS[f]))
                    res["ingest"][f] = ingest_run(a.port + 10, table, sch, a.ingest_secs, 4)
                except Exception as e:
                    res["ingest"][f] = {"error": f"{type(e).__name__}: {str(e)[:400]}"}
            print(f"ingest {f}: {json.dumps(res['ingest'][f])}", flush=True)
            save(a.out, res)
    finally:
        node.kill()


def lit_row(cols, r, sch):
    return "(" + ", ".join(lit(n, r[n], sch) for n, _ in cols) + ")"


def p1_reset_kind(conn, kind, sch):
    """Fresh objects for one round: the keyed table (kv), or the two appends and their view (append)."""
    if kind == "kv":
        conn.sql("DROP TABLE IF EXISTS spans_kv")
        conn.sql(create_sql("spans_kv", sch, "", pk=True))
        return
    conn.sql("DROP VIEW IF EXISTS spans_merged")
    conn.sql("DROP TABLE IF EXISTS span_starts")
    conn.sql("DROP TABLE IF EXISTS span_ends")
    conn.sql(create_sql("span_starts", sch, "", cols=START_COLS))
    conn.sql(create_sql("span_ends", sch, "", cols=END_COLS))
    sel = ", ".join(f"{'span_ends' if n in END_NAMES and n != 'id' else 'span_starts'}.{n}" for n, _ in COLS)  # (the id is the start's: a run not ended yet has none in span_ends)
    conn.sql(f"CREATE VIEW spans_merged AS SELECT {sel} FROM span_starts LEFT JOIN span_ends USING (id)")


def p1_load_starts(port, kind, rows, sch, tag):
    """The start events, untimed, 1,000 rows a POST /append batch. For spans_kv, if the keyed table refuses an append,
    the rest go in by INSERT of 1,000 rows a statement. Returns the mode used and the refusal, if any."""
    conn = Conn(port)
    table = "spans_kv" if kind == "kv" else "span_starts"
    mode, refusal = "append", None
    for seq, chunk in enumerate(batches(rows), 1):
        if mode == "append":
            status, code, data = conn.append(table, f"p1-starts-{kind}-{tag}", seq, to_ipc(chunk, START_COLS, sch))
            if status == 200:
                continue
            if kind != "kv":
                raise Failed(f"span_starts append {seq}: {status} {code}: {data[:200]!r}")
            refusal = f"{status} {code}: {data[:300].decode(errors='replace')}"
            mode = "insert"
        cols_sql = ", ".join(n_ for n_, _ in START_COLS)
        conn.sql(f"INSERT INTO spans_kv ({cols_sql}) VALUES " + ", ".join(lit_row(START_COLS, r, sch) for r in chunk))
    return {"mode": mode, "append_refusal": refusal}


def p1_ends(port, kind, clients, rows, order, sch, run):
    """The end events (in `order`) through `clients` connections: 100 per statement (SQL upsert) or per batch (append)."""
    n = len(order)
    bounds = [(c * n // clients, (c + 1) * n // clients) for c in range(clients)]
    acks, errs, cpu0 = [], [], None
    pid = run["pid"]
    lock = threading.Lock()

    def client(c, lo, hi):
        conn = Conn(port)
        seq = 0
        for k in range(lo, hi, 100):
            group = [rows[i] for i in order[k:min(k + 100, hi)]]
            seq += 1
            try:
                if kind == "kv":
                    cols_sql = ", ".join(n_ for n_, _ in END_COLS)
                    upd = ", ".join(f"{n_} = EXCLUDED.{n_}" for n_, _ in END_COLS if n_ != "id")
                    stmt = (f"INSERT INTO spans_kv ({cols_sql}) VALUES " + ", ".join(lit_row(END_COLS, r, sch) for r in group)
                            + f" ON CONFLICT (id) DO UPDATE SET {upd}")
                    s = time.perf_counter()
                    conn.sql(stmt)
                else:
                    body = to_ipc(group, END_COLS, sch)
                    s = time.perf_counter()
                    status, code, data = conn.append("span_ends", f"p1-{kind}-{clients}-{c}-{RUN}", seq, body)
                    if status != 200:
                        raise Failed(f"{status} {code}: {data[:200]!r}")
                t = time.perf_counter()
                with lock:
                    acks.append((t - s) * 1000)
            except Exception as e:
                with lock:
                    errs.append(f"{type(e).__name__}: {str(e)[:200]}")
                conn.reset()

    threads = [threading.Thread(target=client, args=(c, lo, hi)) for c, (lo, hi) in enumerate(bounds)]
    cpu0 = cpu_s(pid)
    t0 = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall = time.perf_counter() - t0
    used = cpu_s(pid) - cpu0
    return {"events": n, "wall_s": round(wall, 2), "events_per_s": round(n / wall), "requests": len(acks),
            "ack_ms_p50": pct(acks, 0.5), "ack_ms_p99": pct(acks, 0.99), "node_cpu_s": round(used, 2),
            "cpu_s_per_1000_events": round(used / (n / 1000), 4), "errors": len(errs), "first_errors": errs[:3]}


def p1_round(port, kind, clients, rows, order, sch, pid, tag):
    """One round: fresh objects, the start events (untimed), the end events through `clients` connections (timed, and the
    node's CPU across those sends only), then CHECKPOINT and the hot tier settling (timed, not in the CPU figure)."""
    conn = Conn(port)
    p1_reset_kind(conn, kind, sch)
    s = time.perf_counter()
    starts = p1_load_starts(port, kind, rows, sch, tag)
    starts_s = round(time.perf_counter() - s, 2)
    ends = p1_ends(port, kind, clients, rows, order, sch, {"pid": pid})
    s = time.perf_counter()
    checkpoint = conn.sql("CHECKPOINT")
    checkpoint_s = round(time.perf_counter() - s, 2)
    s = time.perf_counter()
    harness.hot_settled(port)
    settle_s = round(time.perf_counter() - s, 2)
    return {"starts": starts, "starts_load_s": starts_s, "ends": ends, "checkpoint": checkpoint,
            "checkpoint_s": checkpoint_s, "settle_s": settle_s}


def part_p1(a, res):
    sch, _ = usable_formats(a, res)
    if "parquet" not in res["types"]["usable"]:
        raise RuntimeError("P1 needs the parquet format")
    rows = list(itertools.islice(gen_rows(a.seed, 10**9), a.p1_rows))
    order = list(range(len(rows)))
    random.Random(a.seed).shuffle(order)  # the end events arrive in random order
    info = {"traces": [(r["trace_id"], r["tenant"], r["project"], r["thread_id"], r["start_time"]) for r in rows],
            "runs": [r["id"] for r in rows]}
    node = Node(a.lake, a.port + 20, bin=a.bin).start()
    out = {"start_events": a.p1_rows, "starts_batch_rows": 1000, "rounds": {}}
    res["p1"] = out
    try:
        conn = Conn(a.port + 20)
        for clients in (1, 4):
            kinds = ["kv", "append"] if clients == 1 else ["append", "kv"]  # the order alternates: kv first at 1 client
            rnd = {"order": kinds}
            out["rounds"][f"{clients} client(s)"] = rnd
            for kind in kinds:
                rnd[kind] = p1_round(a.port + 20, kind, clients, rows, order, sch, node.p.pid, f"{clients}-{RUN}")
                save(a.out, res)
                print(f"P1 {clients} client(s), {kind} round: {json.dumps(rnd[kind]['ends'])} checkpoint {rnd[kind]['checkpoint_s']} s, "
                      f"settle {rnd[kind]['settle_s']} s, starts {rnd[kind]['starts']['mode']}", flush=True)
        out["read"] = {}
        for q in ("single_run", "runs_filter"):
            out["read"][q] = interleave(conn, q, params_for(q, info, a.calls, a.seed),
                                        [("spans_kv", "spans_kv"), ("spans_merged", "spans_merged")], sch,
                                        params_for(q, info, WARM, a.seed, "warm"))
            print(f"  P1 read {q}: {json.dumps(out['read'][q]['formats'])} differences {out['read'][q]['differences']}", flush=True)
    finally:
        node.kill()


PARTS = {"load": part_load, "queries": part_queries, "three": part_three, "ingest": part_ingest, "p1": part_p1}


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--bin", default=os.environ.get("PONDRA_BIN", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "target", "release", "pondra")))
    ap.add_argument("--traces", type=int, default=2000)
    ap.add_argument("--calls", type=int, default=200)
    ap.add_argument("--part", default="all", choices=["load", "queries", "three", "ingest", "p1", "all"])
    ap.add_argument("--formats", default="parquet,vortex", help="comma-separated: parquet, vortex")
    ap.add_argument("--port", type=int, default=9800, help="the first node's port; 9800-9830 are used")
    ap.add_argument("--lake", default=f"{WORK}/lake")
    ap.add_argument("--out", default=f"{WORK}/results.json")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--ingest-secs", type=int, default=60)
    ap.add_argument("--p1-rows", type=int, default=200_000)
    ap.add_argument("--clean", action="store_true", help="delete the lake and its meta file at the end")
    a = ap.parse_args()
    a.formats = [f for f in a.formats.split(",") if f]
    for f in a.formats:
        if f not in FORMATS:
            ap.error(f"unknown format {f}")
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    res = json.load(open(a.out)) if os.path.exists(a.out) else {}
    res["config"] = {k: v for k, v in vars(a).items()}
    get_pool()
    parts = ["load", "queries", "three", "ingest", "p1"] if a.part == "all" else [a.part]
    for p in parts:
        print(f"== {p}", flush=True)
        free = shutil.disk_usage(os.path.dirname(os.path.abspath(a.lake))).free / 2**30
        res.setdefault("disk_free_gib", {})[p] = round(free, 1)  # (a full disk stalls writes: a part's numbers then say nothing)
        if free < 3:
            print(f"   only {free:.1f} GiB free where the lake is: this part's write numbers may be the disk's, not the node's", flush=True)
        try:
            PARTS[p](a, res)
        except Exception as e:
            traceback.print_exc()
            res.setdefault("errors", []).append({"part": p, "error": f"{type(e).__name__}: {str(e)[:400]}"})
        save(a.out, res)
    if a.clean:
        shutil.rmtree(a.lake, ignore_errors=True)
        if os.path.exists(a.lake.rstrip("/") + ".meta.json"):
            os.remove(a.lake.rstrip("/") + ".meta.json")
    print(f"results: {a.out}", flush=True)


if __name__ == "__main__":
    main()
