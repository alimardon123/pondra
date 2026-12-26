#!/usr/bin/env python3
"""A differential test: `pondra.spark` against real PySpark 4.0.1, local mode (round 22).

  /home/claude/venv-spark/bin/python tools/spark_check.py [--only name1,name2] [--port 8781]

Builds ~2,000 orders and ~50 users (seeded, some nulls), loads the same rows into a fresh Pondra
lake wrapped as `pondra.spark.SparkSession` and into real PySpark (local[2]), then runs about 40
pipelines written ONCE as `f(spark, F, Window)` — the same code runs against both, which is the
point: a PySpark job migrates by changing its imports. Prints one JSON line per pipeline
`{"name", "equal", "names_equal", "detail"?}` and a summary line, and cleans up its lake, Spark
session and node.

PySpark lives only in /home/claude/venv-spark; run this with its Python. Java 21 is required.
"""
import argparse
import contextlib
import datetime
import io
import json
import math
import os
import random
import shutil
import sys
import tempfile
import time

# The sandbox's own TZ (Asia/Tashkent, +05) leaks into the JVM's default zone, which some Spark
# functions (date_trunc on a TIMESTAMP result) consult instead of spark.sql.session.timeZone; pin
# it to UTC before the JVM is ever spawned so results depend only on the data, not the host clock.
os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):
    time.tzset()
# PySpark's Python workers (pandas UDFs) need pyarrow: use this interpreter, which has it.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "python"))  # the pondra client
os.environ.setdefault("PONDRA_BIN", os.path.join(HERE, "..", "target", "release", "pondra"))

import pyarrow as pa

import pondra
from pondra.spark import SparkSession as PondraSession
from pondra.spark import functions as PF
from pondra.spark import Window as PWindow

from pyspark.sql import SparkSession as RealSession
from pyspark.sql import functions as RF
from pyspark.sql import Window as RWindow


# ================================================================== data

def build_data(seed=20260927, n_orders=2000, n_users=50):
    """~2,000 orders (some null qty/price/region) and ~50 users, as pyarrow tables."""
    rng = random.Random(seed)
    users = [f"u{idx:03d}" for idx in range(n_users)]
    tiers = ["gold", "silver", "bronze"]
    join_start = datetime.date(2022, 1, 1)
    users_t = pa.table({
        "user": pa.array(users, pa.string()),
        "tier": pa.array([tiers[idx % 3] for idx in range(n_users)], pa.string()),
        "joined": pa.array([join_start + datetime.timedelta(days=rng.randint(0, 900)) for _ in range(n_users)], pa.date32()),
    })

    items = ["tea", "coffee", "widget", "gadget", "bolt", "screw", "cable", "mug"]
    regions = ["US", "EU", "APAC"]
    ts_start = datetime.datetime(2024, 1, 1)
    ids, us, its, qtys, prices, tss, days, regs = [], [], [], [], [], [], [], []
    for i in range(1, n_orders + 1):
        ids.append(i)
        us.append(rng.choice(users))
        its.append(rng.choice(items))
        qtys.append(None if rng.random() < 0.05 else rng.randint(1, 20))
        prices.append(None if rng.random() < 0.05 else round(rng.uniform(1.5, 499.5), 2))
        ts = ts_start + datetime.timedelta(seconds=rng.randint(0, 180 * 86400))
        tss.append(ts)
        days.append(ts.date())
        regs.append(None if rng.random() < 0.1 else rng.choice(regions))
    orders_t = pa.table({
        "id": pa.array(ids, pa.int64()),
        "user": pa.array(us, pa.string()),
        "item": pa.array(its, pa.string()),
        "qty": pa.array(qtys, pa.int64()),
        "price": pa.array(prices, pa.float64()),
        "ts": pa.array(tss, pa.timestamp("us")),
        "day": pa.array(days, pa.date32()),
        "region": pa.array(regs, pa.string()),
    })
    return orders_t, users_t


def load_pondra(con, orders_t, users_t):
    con.sql("CREATE TABLE orders (id BIGINT, \"user\" VARCHAR, item VARCHAR, qty BIGINT, price DOUBLE, ts TIMESTAMP, day DATE, region VARCHAR)")
    con.append("orders", orders_t)
    con.sql("CREATE TABLE users (\"user\" VARCHAR, tier VARCHAR, joined DATE)")
    con.append("users", users_t)


def load_spark(spark, orders_t, users_t):
    # An explicit schema over a list of dicts (not to_pandas()): pandas promotes a nullable int
    # column to float64 and turns its nulls into NaN, which is NOT SQL NULL (it poisons sums and
    # sorts as a value), so it would corrupt qty's nulls before Spark ever sees them.
    # ts is TIMESTAMP_NTZ, not TIMESTAMP: the sandbox's TZ is Asia/Tashkent (+05), and plain
    # TIMESTAMP would have Spark reinterpret each naive Python datetime as wall-clock time in the
    # JVM's default zone and convert it to a UTC instant, shifting every hour/day-boundary value
    # by 5h relative to Pondra's (which reads the naive timestamp literally, no zone involved).
    orders_schema = "id long, user string, item string, qty long, price double, ts timestamp_ntz, day date, region string"
    users_schema = "user string, tier string, joined date"
    spark.createDataFrame(orders_t.to_pylist(), schema=orders_schema).createOrReplaceTempView("orders")
    spark.createDataFrame(users_t.to_pylist(), schema=users_schema).createOrReplaceTempView("users")


# ================================================================== comparing answers

def _iso(v):
    return v.isoformat() if isinstance(v, (datetime.datetime, datetime.date)) else v


def _cell_equal(a, b, rel=1e-9):
    """None == None, NaN == NaN, floats within a relative tolerance, dates/timestamps as ISO text."""
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, float) or isinstance(b, float):
        try:
            fa, fb = float(a), float(b)
        except (TypeError, ValueError):
            return a == b
        if math.isnan(fa) and math.isnan(fb):
            return True
        return fa == fb or abs(fa - fb) <= rel * max(abs(fa), abs(fb), 1e-12)
    if isinstance(a, (datetime.datetime, datetime.date)) or isinstance(b, (datetime.datetime, datetime.date)):
        return _iso(a) == _iso(b)
    return a == b


def _cell_key(v):
    """A sort key for one cell: None first, then (kind, value) so mixed-type columns never compare
    across rows (only same-typed values are ever compared past the first element)."""
    if v is None:
        return (0,)
    if isinstance(v, (datetime.datetime, datetime.date)):
        return (1, v.isoformat())
    if isinstance(v, bool):
        return (1, int(v))
    if isinstance(v, (int, float)):
        return (1, v)
    return (1, str(v))


def _row_key(row):
    return tuple(_cell_key(v) for v in row)


def _deep_equal(a, b):
    """A structural equality for plain Python values (counts, Rows, lists of them)."""
    if isinstance(a, dict) and isinstance(b, dict):
        return set(a) == set(b) and all(_deep_equal(a[k], b[k]) for k in a)
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return len(a) == len(b) and all(_deep_equal(x, y) for x, y in zip(a, b))
    return _cell_equal(a, b)


def compare_frames(ordered, real_names, real_rows, pon_names, pon_rows):
    names_equal = real_names == pon_names
    if not ordered:
        real_rows = sorted(real_rows, key=_row_key)
        pon_rows = sorted(pon_rows, key=_row_key)
    if len(real_rows) != len(pon_rows):
        return False, names_equal, f"{len(real_rows)} rows vs {len(pon_rows)}"
    for i, (a, b) in enumerate(zip(real_rows, pon_rows)):
        if len(a) != len(b) or not all(_cell_equal(x, y) for x, y in zip(a, b)):
            return False, names_equal, f"row {i}: {a} vs {b}"
    return True, names_equal, None


# ================================================================== pipelines
#
# Each pipeline is (name, ordered, kind, fn). `fn(spark, F, Window)` is the SAME code run against
# real PySpark's (spark, functions, Window) and pondra.spark's — that identity is the whole point.
# `ordered`: the pipeline has its own ORDER BY, so rows are compared position by position (else
# both sides are sorted first, since row order is otherwise not guaranteed to match).
# `kind`: "frame" (fn returns a DataFrame) or "value" (fn already collects to a plain Python value).

def p_select(spark, F, Window):
    return spark.table("orders").select("id", "user", "item")


def p_select_expr(spark, F, Window):
    return spark.table("orders").selectExpr("id", "qty * price AS total", "upper(item) AS item_upper")


def p_with_column(spark, F, Window):
    return spark.table("orders").withColumn("total", F.col("qty") * F.col("price")).select("id", "total")


def p_with_columns(spark, F, Window):
    return (spark.table("orders")
            .withColumns({"total": F.col("qty") * F.col("price"), "is_big": F.when(F.col("qty") > 10, True).otherwise(False)})
            .select("id", "total", "is_big"))


def p_with_column_renamed(spark, F, Window):
    return spark.table("orders").withColumnRenamed("qty", "quantity").select("id", "quantity")


def p_drop_unknown(spark, F, Window):
    return spark.table("orders").drop("region", "does_not_exist")


def p_filter_column(spark, F, Window):
    return spark.table("orders").filter(F.col("price") > 100).select("id", "price")


def p_where_sql_string(spark, F, Window):
    return spark.table("orders").where("price > 100 AND item = 'tea'").select("id", "item", "price")


def p_group_agg(spark, F, Window):
    return (spark.table("orders").groupBy("item")
            .agg(F.sum("price"), F.count("*"), F.avg("qty").alias("avg_qty"),
                 F.countDistinct("user").alias("distinct_users"),
                 F.min("price").alias("min_price"), F.max("price").alias("max_price")))


def p_group_count(spark, F, Window):
    return spark.table("orders").groupBy("region").count()


def p_order_nulls_limit(spark, F, Window):
    return (spark.table("orders")
            .orderBy(F.asc("region"), F.desc("price"), F.asc("id"))
            .limit(30).select("id", "region", "price"))


def p_distinct(spark, F, Window):
    return spark.table("orders").select("item", "region").distinct()


def p_drop_duplicates(spark, F, Window):
    # only the subset column is safe to compare: which OTHER columns survive per group is
    # unspecified (each engine may keep a different row of the group).
    return spark.table("orders").dropDuplicates(["region"]).select("region")


def p_union(spark, F, Window):
    orders = spark.table("orders")
    a = orders.filter(F.col("region") == "US").select("id", "region")
    b = orders.filter(F.col("region") == "EU").select("id", "region")
    return a.union(b)


def p_union_by_name(spark, F, Window):
    orders = spark.table("orders")
    a = orders.filter(F.col("region") == "US").select("id", "region")
    b = orders.filter(F.col("region") == "EU").select("region", "id")  # reversed order
    return a.unionByName(b)


def p_join_on_name(spark, F, Window):
    return spark.table("orders").join(spark.table("users"), "user").select("id", "user", "tier")


def p_join_on_names_list(spark, F, Window):
    orders = spark.table("orders")
    stats = orders.groupBy("user", "item").agg(F.sum("qty").alias("item_qty"))
    return orders.join(stats, ["user", "item"]).select("id", "user", "item", "item_qty")


def p_join_left(spark, F, Window):
    return spark.table("orders").join(spark.table("users"), "user", "left").select("id", "user", "tier")


def p_join_right(spark, F, Window):
    return spark.table("orders").join(spark.table("users"), "user", "right").select("user", "tier", "id")


def p_join_full(spark, F, Window):
    return spark.table("orders").join(spark.table("users"), "user", "full").select("user", "tier", "id")


def p_join_condition_alias(spark, F, Window):
    o, u = spark.table("orders").alias("o"), spark.table("users").alias("u")
    return o.join(u, o["user"] == u["user"], "inner").select(F.col("o.id"), F.col("u.tier"))


def p_join_semi(spark, F, Window):
    gold = spark.table("users").filter(F.col("tier") == "gold")
    return spark.table("orders").join(gold, "user", "left_semi").select("id", "user")


def p_join_anti(spark, F, Window):
    gold = spark.table("users").filter(F.col("tier") == "gold")
    return spark.table("orders").join(gold, "user", "left_anti").select("id", "user")


def p_cross_join(spark, F, Window):
    tiers = spark.createDataFrame([("gold",), ("silver",), ("bronze",)], "tier string")
    regions = spark.createDataFrame([("US",), ("EU",), ("APAC",)], "region string")
    return tiers.crossJoin(regions)


def p_na_fill(spark, F, Window):
    return spark.table("orders").na.fill({"qty": 0, "price": 0.0, "region": "UNKNOWN"}).select("id", "qty", "price", "region")


def p_na_drop(spark, F, Window):
    return spark.table("orders").na.drop(subset=["qty", "price"]).select("id", "qty", "price")


def p_when_otherwise(spark, F, Window):
    size = F.when(F.col("qty") > 10, "big").when(F.col("qty") > 0, "small").otherwise("none").alias("size")
    return spark.table("orders").select("id", size)


def p_coalesce(spark, F, Window):
    return spark.table("orders").select("id", F.coalesce(F.col("region"), F.lit("NONE")).alias("region2"))


def p_predicates(spark, F, Window):
    orders = spark.table("orders")
    return orders.select("id",
                          F.col("region").isNull().alias("region_null"),
                          F.col("item").isin("tea", "coffee").alias("is_hot_drink"),
                          F.col("qty").between(5, 10).alias("mid_qty"),
                          F.col("item").like("t%").alias("like_t"),
                          F.col("item").rlike("^c.*").alias("rlike_c"))


def p_concat(spark, F, Window):
    # null if any part is null (PySpark's concat, unlike SQL's plain concat())
    return spark.table("orders").select("id", F.concat(F.col("item"), F.lit("-"), F.col("region")).alias("tag"))


def p_concat_ws(spark, F, Window):
    return spark.table("orders").select("id", F.concat_ws("-", F.col("item"), F.col("region")).alias("tag"))


def p_string_funcs(spark, F, Window):
    return spark.table("orders").select("id",
                                         F.upper(F.col("item")).alias("u"),
                                         F.lower(F.col("item")).alias("l"),
                                         F.length(F.col("item")).alias("len"),
                                         F.trim(F.col("item")).alias("t"))


def p_regexp_replace(spark, F, Window):
    return spark.table("orders").select("id", F.regexp_replace(F.col("item"), "e", "3").alias("r"))


def p_substring(spark, F, Window):
    return spark.table("orders").select("id", F.substring(F.col("item"), 1, 3).alias("sub"))


def p_date_parts(spark, F, Window):
    return spark.table("orders").select("id",
                                         F.year("ts").alias("y"), F.month("ts").alias("m"),
                                         F.dayofmonth("ts").alias("d"), F.dayofweek("ts").alias("dow"),
                                         F.hour("ts").alias("h"))


def p_date_trunc(spark, F, Window):
    return spark.table("orders").select("id", F.date_trunc("month", F.col("ts")).alias("m0"))


def p_date_math(spark, F, Window):
    orders = spark.table("orders")
    return orders.select("id",
                          F.datediff(F.col("day"), F.to_date(F.lit("2024-01-01"))).alias("dd"),
                          F.date_add(F.col("day"), 7).alias("plus7"),
                          F.to_date(F.col("ts")).alias("d2"))


def p_window_ranks(spark, F, Window):
    w = Window.partitionBy("user").orderBy(F.desc("price"), F.asc("id"))
    lag_w = Window.partitionBy("user").orderBy(F.asc("id"))
    return (spark.table("orders").select("id", "user", "price",
                                          F.row_number().over(w).alias("rn"),
                                          F.rank().over(w).alias("rk"),
                                          F.dense_rank().over(w).alias("drk"),
                                          F.lag("price", 1).over(lag_w).alias("lag1"),
                                          F.lead("price", 1).over(lag_w).alias("lead1")))


def p_window_rows_between(spark, F, Window):
    w = Window.partitionBy("user").orderBy("id").rowsBetween(-1, 1)
    return spark.table("orders").select("id", "user", "price", F.sum("price").over(w).alias("roll"))


def p_int_division_round(spark, F, Window):
    return spark.table("orders").select("id", (F.col("qty") / F.lit(3)).alias("div"), F.round(F.col("price"), 1).alias("rp"))


def p_spark_sql(spark, F, Window):
    spark.table("orders").createOrReplaceTempView("orders_tv")
    return spark.sql("SELECT region, count(*) AS n FROM orders_tv GROUP BY region")


def p_create_dataframe_tuples(spark, F, Window):
    return spark.createDataFrame([(1, "a"), (2, "b"), (3, None)], "num int, tag string")


def p_write_then_read(spark, F, Window):
    sub = spark.table("orders").filter(F.col("region") == "US").select("id", "user")
    sub.write.mode("overwrite").saveAsTable("us_orders_check")
    return spark.table("us_orders_check")


def p_append_any_case(spark, F, Window):  # (the table's columns in another order and case)
    spark.table("orders").select("id", "user").limit(0).write.mode("overwrite").saveAsTable("cased_check")
    spark.table("orders").selectExpr("user AS USER", "id AS Id").write.mode("append").saveAsTable("cased_check")
    return spark.table("cased_check")


def p_pivot(spark, F, Window):
    return spark.table("orders").groupBy("user").pivot("region").agg(F.count("id").alias("n"), F.max("id"))


def p_pivot_values(spark, F, Window):
    return spark.table("orders").groupBy("user").pivot("region", ["US", "nowhere"]).max("id")


def p_catalog(spark, F, Window):
    cat = spark.catalog
    return [cat.tableExists("ORDERS"), cat.tableExists("nope"), cat.databaseExists("nope"), [c.name for c in cat.listColumns("orders")], cat.dropTempView("nope")]


def p_count_first_collect(spark, F, Window):
    orders = spark.table("orders").orderBy("id")
    n = orders.count()
    first_row = orders.first()
    top3 = [(r["id"], r.item) for r in orders.limit(3).collect()]  # dict- and attribute-style access
    return {"count": n, "first_id": first_row["id"], "top3": top3}


# ---- files anywhere (ADR-026): spark.read and df.write, the same code against both

FILES = {}  # (made in main: the same input files for both sides; each side writes its own folder)


def _files(orders_t):
    import pyarrow.csv as pcsv, pyarrow.parquet as pq
    root = tempfile.mkdtemp(prefix="pondra-sparkfiles-")
    flat = orders_t.select(["id", "user", "item", "qty", "price", "region"])
    pcsv.write_csv(flat, os.path.join(root, "orders.csv"), pcsv.WriteOptions(delimiter=";"))
    pq.write_to_dataset(orders_t.select(["id", "user", "qty", "price", "region"]), os.path.join(root, "by_region"), partition_cols=["region"])
    with open(os.path.join(root, "orders.json"), "w") as f:
        f.writelines(json.dumps(r) + "\n" for r in flat.select(["id", "user", "qty"]).to_pylist())
    FILES.update(root=root, csv=os.path.join(root, "orders.csv"), parquet=os.path.join(root, "by_region"), json=os.path.join(root, "orders.json"))


def _out(spark, name):
    return os.path.join(FILES["root"], ("pondra-" if type(spark).__module__.startswith("pondra") else "spark-") + name)


def p_read_csv_header(spark, F, Window):
    return spark.read.csv(FILES["csv"], header=True, inferSchema=True, sep=";").groupBy("user").agg(F.sum("qty").alias("q"), F.count("*").alias("n"))


def p_read_csv_strings(spark, F, Window):
    return spark.read.option("sep", ";").csv(FILES["csv"]).where(F.col("_c1") == "u007").select("_c0", "_c3", "_c5")


def p_read_parquet_partitions(spark, F, Window):
    return spark.read.parquet(FILES["parquet"]).groupBy("region").agg(F.count("*").alias("n"), F.sum("qty").alias("q"))


def p_read_json(spark, F, Window):
    return spark.read.json(FILES["json"]).where(F.col("qty") > 10).select("id", "user", "qty")


def p_write_parquet_read_back(spark, F, Window):
    out = _out(spark, "parquet")
    df = spark.table("orders").select("id", "user", "qty", "region")
    df.write.mode("overwrite").partitionBy("region").parquet(out)
    df.where(F.col("id") <= 10).write.mode("append").partitionBy("region").parquet(out)
    return spark.read.parquet(out).groupBy("region").agg(F.count("*").alias("n"), F.sum("qty").alias("q"))


def p_write_csv_read_back(spark, F, Window):
    out = _out(spark, "csv")
    spark.table("orders").select("id", "user", "qty").write.mode("overwrite").option("header", True).csv(out)
    return spark.read.csv(out, header=True, inferSchema=True).groupBy("user").agg(F.sum("qty").alias("q"))


def p_write_modes(spark, F, Window):
    out, df, said = _out(spark, "modes"), spark.table("users"), []
    df.write.parquet(out)  # (a new folder)
    try:
        df.write.parquet(out)  # (the default mode: a folder holding files is refused)
        said.append("written again")
    except Exception:  # noqa: BLE001
        said.append("refused")
    df.write.mode("ignore").parquet(out)
    df.write.mode("append").json(out + "-json")
    df.write.mode("append").json(out + "-json")
    return said + [spark.read.parquet(out).count(), spark.read.json(out + "-json").count()]


def _slug(s):
    import re
    return re.sub(r"[^a-z]+", "-", (s or "").lower()).strip("-") + "!"


def p_udf(spark, F, Window):
    slug = F.udf(_slug, "string")
    return spark.table("orders").where(F.col("id") <= 50).select("id", slug("item").alias("slug"))


def p_udf_register_sql(spark, F, Window):
    spark.udf.register("twice_qty", lambda q: None if q is None else q * 2, "long")
    return spark.sql("SELECT id, twice_qty(qty) AS q2 FROM orders WHERE id <= 50")


def p_pandas_udf(spark, F, Window):
    import pandas as pd

    @F.pandas_udf("double")
    def with_tax(p: pd.Series) -> pd.Series:
        return p * 1.25
    return spark.table("orders").where(F.col("id") <= 50).select("id", with_tax("price").alias("gross"))


def p_udf_group_by(spark, F, Window):
    size = F.udf(lambda item: "long" if len(item) > 4 else "short", "string")
    return spark.table("orders").groupBy(size("item").alias("size")).agg(F.count("*").alias("n"))


def p_sha2_number_literal(spark, F, Window):  # a number where PySpark takes a literal (F.sha2(c, 256))
    return spark.table("orders").where(F.col("id") <= 20).select("id", F.sha2(F.col("item"), 256).alias("h"))


def p_column_name_call(spark, F, Window):  # Column.name("x") is alias("x") (PySpark's name)
    return spark.table("orders").where(F.col("id") <= 20).select(F.col("id").name("order_id"), F.col("qty").alias("q"))


def p_sort_kept_through_steps(spark, F, Window):  # a sort survives withColumn and select that keep its columns
    return (spark.table("orders").orderBy(F.desc("price"), F.asc("id"))
            .withColumn("total", F.col("qty") * F.col("price"))
            .select("id", "price", "total").limit(40))


def p_sort_kept_through_rename(spark, F, Window):  # …and a rename: the sort follows the column's new name
    # (descending: the rows come in ascending id order, so a sort that was lost would show)
    return (spark.table("orders").orderBy(F.desc("id")).withColumnRenamed("id", "order_id")
            .select("order_id", "user", "item").limit(25))


def p_orderBy_after_select_dropped(spark, F, Window):  # PySpark sorts by a column a select dropped; Pondra refuses by name
    return spark.table("orders").select("user", "item").orderBy("id").collect()


def p_sort_replaced_refused(spark, F, Window):  # PySpark sorts by a column's old values after replacing it; Pondra refuses
    return spark.table("orders").orderBy("id").withColumn("id", -F.col("id")).collect()


def p_alias_qualified_columns(spark, F, Window):  # df.alias("o"): F.col("o.id") and df["x"] resolve in select and where
    o = spark.table("orders").alias("o")
    return (o.where(F.col("o.qty") > 15)
            .select(F.col("o.id"), o["user"], o.item, F.col("o.price").alias("p")))


def p_column_by_attribute(spark, F, Window):  # df.x and df["x"] in select, next to a plain name
    orders = spark.table("orders")
    return orders.where(F.col("id") <= 40).select(orders.id, orders["item"], orders.qty.alias("q"))


def p_sample_seed(spark, F, Window):  # the same seed, in each of PySpark's forms, gives the same rows; another seed others.
    # Each engine draws its own rows, so only these shapes are compared, not the rows themselves.
    orders = spark.table("orders")
    a = [r["id"] for r in orders.sample(fraction=0.3, seed=7).collect()]
    b = [r["id"] for r in orders.sample(0.3, 7).collect()]
    c = [r["id"] for r in orders.sample(False, 0.3, 7).collect()]
    d = [r["id"] for r in orders.sample(fraction=0.3, seed=8).collect()]
    return {"same_seed_same_rows": a == b == c, "other_seed_other_rows": a != d, "about_a_third": 0.2 < len(a) / 2000 < 0.4}


def p_sample_fraction_one(spark, F, Window):
    return spark.table("orders").sample(fraction=1.0, seed=5).count()


def p_sample_with_replacement_refused(spark, F, Window):  # PySpark draws with replacement; Pondra refuses by name
    return spark.table("orders").sample(True, 0.5, 3).collect()


def p_sample_int_argument_raises(spark, F, Window):  # PySpark takes a float fraction: sample(1) is a TypeError
    return spark.table("orders").sample(1).collect()


def p_first_last_ignorenulls(spark, F, Window):  # first and last skip NULLs with ignorenulls=True, and keep them without it
    rows = [(1, 1, None), (1, 2, "b"), (1, 3, None), (1, 4, "d"), (1, 5, None), (2, 1, None), (2, 2, None)]
    df = spark.createDataFrame(rows, "k int, i int, s string")
    w = Window.partitionBy("k").orderBy("i").rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    return df.select("k", "i", F.first("s", ignorenulls=True).over(w).alias("first_kept"), F.first("s").over(w).alias("first_any"),
                     F.last("s", ignorenulls=True).over(w).alias("last_kept"), F.last("s").over(w).alias("last_any"))


def p_log_base_and_nonpositive(spark, F, Window):  # log(c) is ln, log(2.0, c) is base 2; 0, below 0 and NULL give NULL
    df = spark.createDataFrame([(8.0,), (0.0,), (-1.0,), (None,), (2.5,)], "x double")
    return df.select(F.log(F.col("x")), F.log(2.0, F.col("x")))


def p_log_int_base_raises(spark, F, Window):  # PySpark takes the base as a float: log(2, c) is a TypeError
    return spark.createDataFrame([(8.0,)], "x double").select(F.log(2, F.col("x"))).collect()


def p_regexp_extract_groups(spark, F, Window):  # group 0 is the whole match; an unmatched group is ''; NULL stays NULL
    df = spark.createDataFrame([("a-1",), ("xyz",), ("",), (None,), ("#",)], "s string")
    pat = "([a-z])(-[0-9]+)?"
    return df.select(F.regexp_extract("s", pat, 0), F.regexp_extract("s", pat, 1).alias("g1"), F.regexp_extract("s", pat, 2).alias("g2"))


def p_split_regex_and_limit(spark, F, Window):  # split takes a regular expression; a limit keeps that many parts, the last the rest
    rows = [("a1b22c",), ("xyz",), ("",), (None,), ("1a",), ("a1",), ("a,;b1c;d",), ("a1b22c333",), ("q1q",)]
    df = spark.createDataFrame(rows, "s string")
    return df.select(F.split("s", "[0-9]+"), F.split("s", "[0-9]+", 1).alias("one"), F.split("s", "[0-9]+", 2).alias("two"),
                     F.split("s", "[0-9]+", 3).alias("three"), F.split("s", "[,;]+", 2).alias("sep2"))


def p_drop_every_column(spark, F, Window):  # dropping every column leaves no columns, and the rows are still there
    empty = spark.table("orders").where(F.col("id") <= 30).select("id", "item").drop("id", "item")
    return {"columns": list(empty.columns), "count": empty.count(), "rows": len(empty.collect())}


def p_show_vertical_no_columns_raises(spark, F, Window):  # PySpark can't show a record of no columns: both refuse
    spark.table("orders").where(F.col("id") <= 3).select("id").drop("id").show(vertical=True)


def p_show_vertical(spark, F, Window):  # show(vertical=True): -RECORD blocks, PySpark's widths, cuts, NULLs and the footer
    rows = [(1, "tea", None, 2.5, True), (22, "a much longer string value here", "x", 3.0, False), (333, "", "yz", None, None)]
    df = spark.createDataFrame(rows, "id int, item string, z string, f double, b boolean")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.show(vertical=True)
        df.show(truncate=5, vertical=True)
        df.show(n=1, vertical=True)
        df.show(truncate=False, vertical=True)
        df.where(F.col("id") < 0).show(vertical=True)
    return buf.getvalue()


def p_union_by_name_missing(spark, F, Window):  # allowMissingColumns: a column one side lacks is NULL there; the left's come first
    left = spark.table("orders").where(F.col("id") <= 5).select("id", "item")
    right = spark.table("orders").where(F.col("id") <= 3).select("id", "qty", F.col("price").alias("p"))
    return left.unionByName(right, allowMissingColumns=True)


def p_union_by_name_differing_raises(spark, F, Window):  # without allowMissingColumns, PySpark refuses differing columns; so does Pondra
    left = spark.table("orders").select("id", "item")
    right = spark.table("orders").select("id", "qty")
    return left.unionByName(right).collect()


def p_alias_quotes_and_literals(spark, F, Window):  # "a." in a string or a quoted name is data; only the alias's qualifier goes
    df = spark.createDataFrame([(1, "x@a.com", "o.k"), (2, "y@b.com", "q"), (3, "z@a.com", None)], "id int, email string, note string")
    by_alias = df.alias("a").where(F.col("a.email").like("%a.com")).select(F.col("a.email"), F.lit("a.b").alias("lit"))
    # a column named a.b (PySpark's `a.b` in backticks), read through the alias
    dotted = (df.alias("a").toDF("id", "a.b", "note").where(F.col("`a.b`").like("%a.com"))
              .select(F.col("`a.b`").alias("email"), F.lit("a.b").alias("lit")))
    return by_alias.union(dotted)


def _row_class(spark):
    """PySpark's Row, or Pondra's, by the session that is asked."""
    if type(spark).__module__.startswith("pondra"):
        from pondra.spark import Row
    else:
        from pyspark.sql import Row
    return Row


def p_row_repr(spark, F, Window):  # positional rows print as <Row(…)>, named ones as Row(k=v)
    R = _row_class(spark)
    return [repr(R(1, "x")), repr(R(id=1, name="x")), repr(R())]


def self_stop_keeps_active(_spark, F, Window):
    """stop() of a session that isn't the active one leaves the active one be, and stop() of the
    active one clears it. Pondra's contract alone: PySpark has one default session, nothing to compare."""
    from pondra.spark import SparkSession as Session

    class _Con:
        def close(self):
            pass

    active, other = Session(_Con()), Session(_Con())
    Session._active = active
    try:
        other.stop()
        kept = Session.getActiveSession() is active
        active.stop()
        return kept and Session.getActiveSession() is None
    finally:
        Session._active = None


PIPELINES = [
    ("select", False, "frame", p_select),
    ("selectExpr", False, "frame", p_select_expr),
    ("withColumn", False, "frame", p_with_column),
    ("withColumns", False, "frame", p_with_columns),
    ("withColumnRenamed", False, "frame", p_with_column_renamed),
    ("drop_unknown", False, "frame", p_drop_unknown),
    ("filter_column", False, "frame", p_filter_column),
    ("where_sql_string", False, "frame", p_where_sql_string),
    ("groupBy_agg", False, "frame", p_group_agg),
    ("groupBy_count", False, "frame", p_group_count),
    ("orderBy_nulls_limit", True, "frame", p_order_nulls_limit),
    ("distinct", False, "frame", p_distinct),
    ("dropDuplicates_subset", False, "frame", p_drop_duplicates),
    ("union", False, "frame", p_union),
    ("unionByName", False, "frame", p_union_by_name),
    ("join_on_name", False, "frame", p_join_on_name),
    ("join_on_names_list", False, "frame", p_join_on_names_list),
    ("join_left", False, "frame", p_join_left),
    ("join_right", False, "frame", p_join_right),
    ("join_full_outer", False, "frame", p_join_full),
    ("join_condition_alias", False, "frame", p_join_condition_alias),
    ("join_left_semi", False, "frame", p_join_semi),
    ("join_left_anti", False, "frame", p_join_anti),
    ("cross_join", False, "frame", p_cross_join),
    ("na_fill", False, "frame", p_na_fill),
    ("na_drop", False, "frame", p_na_drop),
    ("when_otherwise", False, "frame", p_when_otherwise),
    ("coalesce", False, "frame", p_coalesce),
    ("predicates_isnull_isin_between_like_rlike", False, "frame", p_predicates),
    ("concat_null_propagates", False, "frame", p_concat),
    ("concat_ws", False, "frame", p_concat_ws),
    ("string_funcs", False, "frame", p_string_funcs),
    ("regexp_replace", False, "frame", p_regexp_replace),
    ("substring", False, "frame", p_substring),
    ("date_parts", False, "frame", p_date_parts),
    ("date_trunc", False, "frame", p_date_trunc),
    ("date_math", False, "frame", p_date_math),
    ("window_ranks_lag_lead", False, "frame", p_window_ranks),
    ("window_rows_between", False, "frame", p_window_rows_between),
    ("int_division_round", False, "frame", p_int_division_round),
    ("spark_sql_tempview", False, "frame", p_spark_sql),
    ("createDataFrame_tuples_schema", False, "frame", p_create_dataframe_tuples),
    ("write_saveAsTable_then_table", False, "frame", p_write_then_read),
    ("write_append_any_case", False, "frame", p_append_any_case),
    ("groupby_pivot_two_aggregates", False, "frame", p_pivot),
    ("groupby_pivot_values", False, "frame", p_pivot_values),
    ("catalog_exists_and_columns", None, "value", p_catalog),
    ("count_first_collect_row_access", None, "value", p_count_first_collect),
    ("read_csv_header_inferSchema", False, "frame", p_read_csv_header),
    ("read_csv_strings_no_header", False, "frame", p_read_csv_strings),
    ("read_parquet_partition_folders", False, "frame", p_read_parquet_partitions),
    ("read_json", False, "frame", p_read_json),
    ("write_parquet_partitionBy_modes", False, "frame", p_write_parquet_read_back),
    ("write_csv_header", False, "frame", p_write_csv_read_back),
    ("write_modes_error_ignore_append", None, "value", p_write_modes),
    ("udf", False, "frame", p_udf),
    ("udf_register_then_sql", False, "frame", p_udf_register_sql),
    ("pandas_udf", False, "frame", p_pandas_udf),
    ("udf_in_groupBy", False, "frame", p_udf_group_by),
    ("sha2_number_literal", False, "frame", p_sha2_number_literal),
    ("column_name_call", False, "frame", p_column_name_call),
    ("row_repr_positional_and_named", None, "value", p_row_repr),
    ("stop_keeps_the_active_session", None, "self", self_stop_keeps_active),
    ("sort_kept_through_steps", True, "frame", p_sort_kept_through_steps),
    ("sort_kept_through_rename", True, "frame", p_sort_kept_through_rename),
    ("orderBy_after_select_dropped_refused", None, "refused", p_orderBy_after_select_dropped),
    ("sort_replaced_refused", None, "refused", p_sort_replaced_refused),
    ("alias_qualified_columns", False, "frame", p_alias_qualified_columns),
    ("column_by_attribute", False, "frame", p_column_by_attribute),
    ("sample_seed_forms", None, "value", p_sample_seed),
    ("sample_fraction_one_count", None, "value", p_sample_fraction_one),
    ("sample_with_replacement_refused", None, "refused", p_sample_with_replacement_refused),
    ("sample_int_argument_raises", None, "raises", p_sample_int_argument_raises),
    ("first_last_ignorenulls", False, "frame", p_first_last_ignorenulls),
    ("log_base_and_nonpositive_null", False, "frame", p_log_base_and_nonpositive),
    ("log_int_base_raises", None, "raises", p_log_int_base_raises),
    ("regexp_extract_groups", False, "frame", p_regexp_extract_groups),
    ("split_regex_and_limit", False, "frame", p_split_regex_and_limit),
    ("drop_every_column", None, "value", p_drop_every_column),
    ("union_by_name_allow_missing", False, "frame", p_union_by_name_missing),
    ("union_by_name_differing_raises", None, "raises", p_union_by_name_differing_raises),
    ("show_vertical_records", None, "value", p_show_vertical),
    ("show_vertical_no_columns_raises", None, "raises", p_show_vertical_no_columns_raises),
    ("alias_quotes_and_literals", False, "frame", p_alias_quotes_and_literals),
]


# ================================================================== driver

def _run_side(fn, spark, F, Window, kind):
    val = fn(spark, F, Window)
    if kind == "frame":
        return list(val.columns), [list(r) for r in val.collect()]
    return None, val


def _force(val):
    """A DataFrame runs (both engines answer lazily); anything else is already a value."""
    if hasattr(val, "collect"):
        val.collect()


def _raised(fn, spark, F, Window):
    """How `fn` failed on one side (`Type: message`), or None if it didn't."""
    try:
        _force(fn(spark, F, Window))
    except Exception as e:  # noqa: BLE001 (what it raised is the answer)
        return f"{type(e).__name__}: {e}"
    return None


def run_pipeline(name, ordered, kind, fn, real_spark, pon_spark):
    """Kinds: `frame` and `value` (the same answer from both engines), `refused` (PySpark answers,
    Pondra refuses by name with NotImplementedError), `raises` (both refuse the same call), `self`
    (Pondra's own contract, no PySpark side: its answer is True)."""
    out = {"name": name}
    if kind == "self":
        try:
            out["equal"] = bool(fn(None, PF, PWindow))
        except Exception as e:  # noqa: BLE001
            out["equal"], out["detail"] = False, f"pondra error: {type(e).__name__}: {e}"
        out["names_equal"] = True
        return out
    if kind == "refused":
        real = _raised(fn, real_spark, RF, RWindow)
        if real is not None:
            out["equal"], out["names_equal"], out["detail"] = False, False, f"pyspark error: {real}"
            return out
        pon = _raised(fn, pon_spark, PF, PWindow)
        ok = pon is not None and pon.startswith("NotImplementedError:")
        out["equal"], out["names_equal"] = ok, ok
        out["refused"] = ok
        out["detail"] = pon if ok else f"pondra did not refuse by name: {pon or 'it answered'}"
        return out
    if kind == "raises":
        real, pon = _raised(fn, real_spark, RF, RWindow), _raised(fn, pon_spark, PF, PWindow)
        out["equal"], out["names_equal"] = real is not None and pon is not None, True
        if not out["equal"]:
            out["detail"] = f"pyspark: {real or 'no error'}; pondra: {pon or 'no error'}"
        return out
    try:
        real_names, real_data = _run_side(fn, real_spark, RF, RWindow, kind)
    except Exception as e:  # noqa: BLE001 (the failure itself is the report)
        out["equal"], out["names_equal"], out["detail"] = False, False, f"pyspark error: {type(e).__name__}: {e}"
        return out
    try:
        pon_names, pon_data = _run_side(fn, pon_spark, PF, PWindow, kind)
    except Exception as e:  # noqa: BLE001
        out["equal"], out["names_equal"], out["detail"] = False, False, f"pondra error: {type(e).__name__}: {e}"
        return out
    if kind == "frame":
        ok, names_equal, detail = compare_frames(ordered, real_names, real_data, pon_names, pon_data)
    else:
        ok, names_equal, detail = _deep_equal(real_data, pon_data), True, (None if _deep_equal(real_data, pon_data) else f"{real_data!r} vs {pon_data!r}")
    out["equal"], out["names_equal"] = ok, names_equal
    if detail:
        out["detail"] = detail
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", help="comma-separated pipeline names to run (default: all)")
    ap.add_argument("--port", type=int, default=8781)
    args = ap.parse_args()
    wanted = set(args.only.split(",")) if args.only else None
    pipelines = [p for p in PIPELINES if wanted is None or p[0] in wanted]
    if wanted:
        missing = wanted - {p[0] for p in pipelines}
        if missing:
            print(f"unknown pipeline names: {sorted(missing)}", file=sys.stderr)

    lake = tempfile.mkdtemp(prefix="pondra-sparkcheck-")
    warehouse = tempfile.mkdtemp(prefix="spark-warehouse-")
    con = real_spark = None
    try:
        orders_t, users_t = build_data()
        _files(orders_t)

        con = pondra.local(lake, port=args.port)
        load_pondra(con, orders_t, users_t)
        pon_spark = PondraSession(con)

        real_spark = (RealSession.builder.master("local[2]").appName("spark_check")
                      .config("spark.sql.shuffle.partitions", "4")
                      .config("spark.sql.session.timeZone", "UTC")
                      .config("spark.sql.warehouse.dir", warehouse)
                      .config("spark.ui.enabled", "false")
                      .config("spark.ui.showConsoleProgress", "false")
                      .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
                      .getOrCreate())
        real_spark.sparkContext.setLogLevel("WARN")
        load_spark(real_spark, orders_t, users_t)

        results = [run_pipeline(name, ordered, kind, fn, real_spark, pon_spark) for name, ordered, kind, fn in pipelines]
        for r in results:
            print(json.dumps(r), flush=True)
        summary = {"equal": sum(r["equal"] for r in results), "names_equal": sum(r["names_equal"] for r in results),
                   "refused": sum(bool(r.get("refused")) for r in results), "total": len(results)}
        print(json.dumps(summary), flush=True)
    finally:
        if real_spark is not None:
            real_spark.stop()
        if con is not None:
            con.close()
        shutil.rmtree(lake, ignore_errors=True)
        shutil.rmtree(warehouse, ignore_errors=True)
        shutil.rmtree(FILES.get("root", "/nonexistent"), ignore_errors=True)
        shutil.rmtree("spark-warehouse", ignore_errors=True)  # (created in cwd if the config were ever ignored)


if __name__ == "__main__":
    main()
