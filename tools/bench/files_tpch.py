#!/usr/bin/env python3
"""TPC-H from files outside the lake, against the lake's own tables (ADR-026: within 10%).

  files_tpch.py --data ~/tpch/sf1-bench [--queries tools/bench/tpch-queries] [--runs 3]
                [--stores local,s3,r2,paced] [--files pondra|given] [--latency-ms 60 --mbps 40]

The 22 queries, each run `--runs` times (the best time counts), over two copies of one data set:

- `lake`: a lake's tables, loaded with one CREATE TABLE … AS per table from `--data`, its in-memory columns
  off (PONDRA_HOT_GB=0) so that every query reads Parquet, as it does from the files;
- `files`: Parquet files outside the lake, as stored views (`CREATE VIEW lineitem AS SELECT * FROM
  '<folder>/*.parquet'`), listed again by every query (a file may change under its name).

Which files: `pondra` (the default) writes each table out with `COPY … TO` as ZSTD(1) Parquet, as the
lake keeps its own, so the two differ in how they are read, not in their bytes' encoding; `given`
reads `--data`'s files as they are (tpchgen's Snappy, 122,880-row row groups), which says what
the encoding costs as well.

Each on this machine's disk (`local`: the files read by the program that started the node) and on
a local S3 (`s3`: `sim_r2.py --zero`, moto without R2's latency; the files read with a secret).
On S3 the lake's own files go through its caches, as they do in use, and the files through the
cache of files outside the lake (kept by version). Every answer is compared with the first run's.

`r2` is a real bucket (limits-r2.yml's cold job): PONDRA_BUCKET, with AWS_ENDPOINT and the AWS_* keys, everything
under cold/<id>/ (the workflow deletes it). Beside the lake and the files it times DuckDB over httpfs on the same files,
each engine from a fresh start: `cold_s` is each query's first run there, `per_query` its best, as everywhere. `paced`
runs the same on a local bucket paced like R2 (`sim_r2.py --mbps`: a first-byte wait, then each connection's own
`--mbps`), to measure a change to the first reads before the nightly does.
"""
import argparse, glob, json, os, shutil, subprocess, sys, tempfile, time, uuid

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, HERE)
import harness
from join_order import same
from tpch import queries

TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]


def run_all(port, qs, owner):
    """Every query `--runs` times: (best seconds, rows, first seconds) each."""
    out = {}
    for i, sql in qs.items():
        times, rows = [], None
        for run in range(A.runs):
            t = time.time()
            rows = harness.call(port, "POST", "/sql", f"{sql}\n-- run {run}".encode(), timeout=3600, headers={"x-pondra-owner": owner})  # (a new text each run: the result cache never answers)
            times.append(time.time() - t)
        out[i] = (min(times), rows, times[0])
    return out


def duckdb_runs(qs, setup):
    """DuckDB on a fresh connection, each query `--runs` times as run_all runs them: (best seconds, rows, first seconds)."""
    import duckdb
    con = duckdb.connect()
    for s in setup:
        con.execute(s)
    out = {}
    for i, sql in qs.items():
        times = []
        for _ in range(A.runs):
            t = time.time()
            rows = con.execute(sql).fetchall()
            times.append(time.time() - t)
        out[i] = (min(times), rows, times[0])
    return out


def one(name, lake, env, owner, setup, qs, before=None):
    print(f"== {name}", flush=True)
    node = harness.Node(lake, A.port, env={**env, "PONDRA_HOT_GB": "0", "PONDRA_OWNER_KEY": owner}).start()
    try:
        for s in setup:
            harness.call(A.port, "POST", "/sql", s.encode(), timeout=3600, headers={"x-pondra-owner": owner})
        harness.call(A.port, "POST", "/tier", timeout=3600, headers={"x-pondra-owner": owner})  # (merges and sealing done before timing)
        if before:
            before()
        return run_all(A.port, qs, owner)
    finally:
        node.kill()


def on_bucket(store, files, load, owner, qs, results, rivals):
    """The lake, the files as views and DuckDB on the files, each from a fresh start on the bucket PONDRA_BUCKET at
    AWS_ENDPOINT (the AWS_* keys), everything under cold/<id>/."""
    import boto3
    bucket, prefix, endpoint = os.environ["PONDRA_BUCKET"], f"cold/{uuid.uuid4().hex[:8]}", os.environ["AWS_ENDPOINT"]
    key, secret = os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"]
    s3 = boto3.client("s3", endpoint_url=endpoint, region_name=os.environ.get("AWS_REGION", "auto"))
    for t in TABLES:
        for f in glob.glob(f"{files}/{t}/*.parquet"):
            s3.upload_file(f, bucket, f"{prefix}/files/{t}/{os.path.basename(f)}")
    cold = lambda: {"PONDRA_CACHE_DIR": harness.new_lake()}  # (each node's disk cache empty: its first runs read the bucket)
    lake = f"s3://{bucket}/{prefix}/lake"
    load(lake, cold())
    results[f"lake, {store}"] = one(f"lake, {store}", lake, cold(), owner, [], qs)
    at = lambda t: f"s3://{bucket}/{prefix}/files/{t}/*.parquet"
    views = [f"CREATE SECRET r2 (TYPE s3, KEY_ID '{key}', SECRET '{secret}', ENDPOINT '{endpoint}', REGION 'auto', SCOPE 's3://{bucket}/{prefix}/files')"]
    results[f"files, {store}"] = one(f"files, {store}", f"s3://{bucket}/{prefix}/views", cold(), owner, views + [f"CREATE VIEW {t} AS SELECT * FROM '{at(t)}'" for t in TABLES], qs)
    print(f"== duckdb, {store}", flush=True)
    rivals[f"duckdb, {store}"] = duckdb_runs(qs, ["INSTALL httpfs", "LOAD httpfs",
                                                  f"CREATE SECRET (TYPE s3, KEY_ID '{key}', SECRET '{secret}', ENDPOINT '{endpoint.split('://')[1]}', REGION 'auto', URL_STYLE 'path', USE_SSL {endpoint.startswith('https')})"]
                                       + [f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{at(t)}')" for t in TABLES])


def main():
    qs = queries(A.queries)
    harness.A = argparse.Namespace(s3=False, keep=False, port=A.port)
    owner, results = uuid.uuid4().hex, {}
    stores = A.stores.split(",")
    load = lambda lake, env: [subprocess.run([harness.BIN, "sql", "--dir", lake, f"CREATE TABLE {t} AS SELECT * FROM '{os.path.join(A.data, t)}.parquet'"],
                                             check=True, capture_output=True, env={**os.environ, **env}) for t in TABLES]
    files = tempfile.mkdtemp(prefix="pondra-files-")
    harness.LAKES.append(files)
    if A.files == "given":
        for t in TABLES:
            os.makedirs(f"{files}/{t}")
            shutil.copy(os.path.join(A.data, f"{t}.parquet"), f"{files}/{t}/")
    write_out = lambda: [harness.call(A.port, "POST", "/sql", f"COPY {t} TO '{files}/{t}/' (FORMAT parquet, COMPRESSION 'zstd(1)')".encode(), timeout=3600,
                                      headers={"x-pondra-owner": owner}) for t in TABLES] if A.files == "pondra" else None
    lake = harness.new_lake()
    load(lake, {})
    results["lake, local"] = one("lake, local", lake, {}, owner, [], qs, before=write_out)
    if "local" in stores:
        views = [f"CREATE VIEW {t} AS SELECT * FROM '{files}/{t}/*.parquet'" for t in TABLES]
        results["files, local"] = one("files, local", harness.new_lake(), {}, owner, views, qs)
    if "s3" in stores:
        import boto3
        port = A.port + 50
        sim = subprocess.Popen([sys.executable, os.path.join(os.path.dirname(HERE), "sim_r2.py"), "--port", str(port), "--zero"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            s3 = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{port}", region_name="us-east-1", aws_access_key_id="k", aws_secret_access_key="s")
            for _ in range(100):
                try:
                    s3.create_bucket(Bucket="lakes")
                    break
                except Exception:
                    time.sleep(0.1)
            s3.create_bucket(Bucket="tpch")
            for t in TABLES:
                for f in glob.glob(f"{files}/{t}/*.parquet"):
                    s3.upload_file(f, "tpch", f"{t}/{os.path.basename(f)}")
            env = {"AWS_ENDPOINT": f"http://127.0.0.1:{port}", "AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s", "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true"}
            lake = f"s3://lakes/tpch-{uuid.uuid4().hex[:8]}"
            load(lake, env)
            results["lake, s3"] = one("lake, s3", lake, env, owner, [], qs)
            secret = f"CREATE SECRET tpch (TYPE s3, KEY_ID 'k', SECRET 's', ENDPOINT 'http://127.0.0.1:{port}', SCOPE 's3://tpch')"
            views = [secret] + [f"CREATE VIEW {t} AS SELECT * FROM 's3://tpch/{t}/*.parquet'" for t in TABLES]
            results["files, s3"] = one("files, s3", f"s3://lakes/views-{uuid.uuid4().hex[:8]}", env, owner, views, qs)
        finally:
            sim.kill()
    rivals = {}
    if "r2" in stores:
        on_bucket("r2", files, load, owner, qs, results, rivals)
    if "paced" in stores:  # (r2's runs on a local bucket paced like R2's: `sim_r2.py --mbps`, no account needed)
        import boto3
        port = A.port + 60
        sim = subprocess.Popen([sys.executable, os.path.join(os.path.dirname(HERE), "sim_r2.py"), "--port", str(port), "--put-p50", "1", "--get-p50",
                                str(A.latency_ms), "--sigma", "0", "--mbps", str(A.mbps)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            os.environ.update(PONDRA_BUCKET="paced", AWS_ENDPOINT=f"http://127.0.0.1:{port}", AWS_ACCESS_KEY_ID="k", AWS_SECRET_ACCESS_KEY="s",
                              AWS_REGION="us-east-1", AWS_ALLOW_HTTP="true")
            s3 = boto3.client("s3", endpoint_url=os.environ["AWS_ENDPOINT"], region_name="us-east-1")
            for _ in range(100):
                try:
                    s3.create_bucket(Bucket="paced")
                    break
                except Exception:
                    time.sleep(0.1)
            on_bucket("paced", files, load, owner, qs, results, rivals)
        finally:
            sim.kill()
    ref = next(iter(results.values()))
    table = {name: {"total_s": round(sum(r[i][0] for i in qs), 2), "cold_s": round(sum(r[i][2] for i in qs), 2),
                    "answers_match": sum(same(r[i][1], ref[i][1]) for i in qs) if name in results else None,  # (DuckDB's rows are tuples: its answers are checked elsewhere)
                    "per_query": {i: round(r[i][0], 3) for i in qs}, "cold_per_query": {i: round(r[i][2], 3) for i in qs}}
             for name, r in {**results, **rivals}.items()}
    print(f"\n{'':4}" + "".join(f"{n:>14}" for n in table))
    for i in qs:
        print(f"q{i:<3}" + "".join(f"{table[n]['per_query'][i]:>14.3f}" for n in table))
    print("all " + "".join(f"{table[n]['total_s']:>14.2f}" for n in table))
    print("cold" + "".join(f"{table[n]['cold_s']:>14.2f}" for n in table))
    print("same" + "".join(f"{'-' if table[n]['answers_match'] is None else str(table[n]['answers_match']) + '/22':>14}" for n in table))
    for store in stores:
        lake, files_ = table.get(f"lake, {store}"), table.get(f"files, {store}")
        if lake and files_:
            print(f"{store}: files {files_['total_s']} s against the lake's {lake['total_s']} s ({100 * (files_['total_s'] / lake['total_s'] - 1):+.1f}%)")
    if A.out:
        json.dump({"data": A.data, "files": A.files, "runs": A.runs, "cores": os.cpu_count(), "results": table}, open(A.out, "w"), indent=1)
    harness.clean_up()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--queries", default=os.path.join(HERE, "tpch-queries"))
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--stores", default="local,s3")
    ap.add_argument("--latency-ms", type=float, default=60, help="`paced`: each request's first-byte wait")
    ap.add_argument("--mbps", type=float, default=40, help="`paced`: MB a second on one connection")
    ap.add_argument("--files", choices=["pondra", "given"], default="pondra")
    ap.add_argument("--port", type=int, default=8870)
    ap.add_argument("--out")
    A = ap.parse_args()
    main()
