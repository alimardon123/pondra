#!/usr/bin/env python3
"""The 22 TPC-H queries on Spark, over the Parquet in the bucket (run by `spark.sh submit`).

  spark.sh submit hosts.txt spark_tpch.py --data gs://bucket/tpch-sf100 --queries /tmp/tpch-queries.json --runs 3

Reads each table's folder (`<data>/<table>/*.parquet`, as tpch_parts.sh copied them) afresh for every
query, as tools/bench/tpch.py does, best of --runs; the last line printed is one JSON object, the
time and the row count of each query. `--queries` is scale.py's JSON of {number: SQL}, q15's view
already a CTE (driver.queries). With `--cache`, each table is cached and counted once before any query
is timed, so the times see the data in memory (as Pondra's hot columns), and the JSON gains `cached`
and `cache_s` (the seconds that took).
"""
import argparse, json, time

TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]

ap = argparse.ArgumentParser()
ap.add_argument("--data", required=True)
ap.add_argument("--queries", required=True)
ap.add_argument("--runs", type=int, default=3)
ap.add_argument("--cache", action="store_true", help="cache each table and count it before the timed runs")
A = ap.parse_args()

from pyspark.sql import SparkSession  # (spark-submit brings pyspark; nothing is pip-installed)

spark = SparkSession.builder.appName("tpch").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
cache_s = 0.0
for t in TABLES:
    df = spark.read.parquet(f"{A.data}/{t}")
    if A.cache:  # (cached and counted before any query is timed: the timings see it in memory)
        t0 = time.time()
        df.cache().count()
        cache_s += time.time() - t0
    df.createOrReplaceTempView(t)
cache_s = round(cache_s, 3)
times, rows = {}, {}
for i, q in json.load(open(A.queries)).items():
    best = None
    for _ in range(A.runs):
        t = time.time()
        res = spark.sql(q).collect()
        best = min(best or 1e9, time.time() - t)
    times[i], rows[i] = round(best, 3), len(res)
    print(f"q{i} {times[i]}s {rows[i]} rows", flush=True)
summary = {"times": times, "rows": rows, "version": spark.version, "cores": spark.sparkContext.defaultParallelism}
if A.cache:
    summary.update(cached=True, cache_s=cache_s)
print(json.dumps(summary))
spark.stop()
