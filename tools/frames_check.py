#!/usr/bin/env python3
"""pondra.frame == Polars, and SQL and Python used interchangeably (ADR-023).

1. The same pipelines in pondra.frame and in Polars (lazy), over the same rows: equal values and
   column names (rows sorted unless the pipeline sorts; floats to a relative 1e-9).
2. One question asked every way — SQL alone, frames alone, SQL then frames, frames named in SQL,
   pandas data named in SQL, a `.sql` file then Python, a view made from a frame read by SQL, a
   `%%sql` cell, a Python procedure CALLed from SQL — gives one answer.
3. A frame's sort survives the steps after it (SQL drops a CTE's ORDER BY: a sort then a limit
   gave the wrong rows before the frame put it in each step again).
4. Frames write: CREATE TABLE … AS, INSERT, UPDATE, DELETE and MERGE with Delta's builder names.
5. One name, one meaning: `db.view` and a frame's `to_view` make a stored query unless
   `materialized=True`; `db.write_table` is a frame's `write_table` (ADR-025).
6. Files as frames (ADR-026): `scan_parquet/csv/ndjson` == Polars' own, and `sink_*` written
   files Polars reads back, a folder by `partition_by` too.
7. What writing the docs found (round 26): `//`'s types, `sample(seed=)`, the set operations,
   `explain()` and `show()`, `read_csv`'s SQL option names.
8. Polars' `unique(keep=…)` and `maintain_order`: taken where the frame is sorted, refused by name where
   it isn't; `group_by(maintain_order=True)` refused by name.
9. A cast of a fraction to an integer is cut toward zero, as Polars casts it (SQL's CAST rounds it: invariant 293).
10. A full run ends with PySpark's own docstring examples against pondra.spark, no JVM (spark_golden/check.py),
    and Spark SQL's own function examples through spark.sql (spark_golden/check_sql.py), then the methods for SQL's
    statements, Python's and JavaScript's (statements_check.py).

11. The usual ways to open a Spark session answer as PySpark's own, and where its lake is (spark_openings.py, ADR-225).

  frames_check.py [--only name,…] [--port 8830]      (pondra.spark vs PySpark: spark_check.py)
"""
import argparse, contextlib, datetime as dt, decimal, io, ipaddress, json, math, os, random, shutil, subprocess, sys, tempfile, time, uuid

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "python"))
os.environ.setdefault("PONDRA_BIN", os.path.join(HERE, "..", "target", "release", "pondra"))

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa

import pondra
import spark_openings
from pondra import col, lit, when


# Times with fractions, before and after 1970: `epoch` floors them as Polars does (a fraction is never rounded up, and
# 1969-12-31 23:59:59.3 is -1 second, not 0). Before the frames were integers this was a float, and 0.7 s rounded to 1 s.
TIMES = pa.table({"id": list(range(6)), "ts": pa.array([
    dt.datetime(2024, 1, 1, 0, 0, 0, 700000), dt.datetime(2024, 1, 1, 0, 0, 0, 500),
    dt.datetime(1969, 12, 31, 23, 59, 59, 300000), dt.datetime(1969, 12, 31, 23, 59, 59, 999500),
    dt.datetime(1969, 12, 31, 12, 0, 0, 1), dt.datetime(1970, 1, 1)], pa.timestamp("us"))})


def data(n=3000, seed=11):
    """Orders and users, with nulls in places, as Arrow."""
    r = random.Random(seed)
    t0 = dt.datetime(2026, 9, 1)
    orders = pa.table({
        "id": list(range(n)),
        "user": [f"u{r.randrange(40)}" for _ in range(n)],
        "item": [r.choice(["tea", "cake", "coffee", "bun", "Tea Pot", "juice"]) for _ in range(n)],
        "qty": [None if r.random() < 0.05 else r.randrange(10) for _ in range(n)],
        "price": [None if r.random() < 0.05 else round(r.uniform(0.5, 40), 2) for _ in range(n)],
        "ts": [t0 + dt.timedelta(seconds=r.randrange(30 * 86400)) for _ in range(n)],
        "region": [r.choice(["north", "south", None]) for _ in range(n)],
    })
    users = pa.table({"user": [f"u{i}" for i in range(45)], "tier": [["gold", "plain", "new"][i % 3] for i in range(45)],
                      "joined": [dt.date(2026, 1, 1) + dt.timedelta(days=5 * i) for i in range(45)]})
    quotes = pa.table({"item": [r.choice(["tea", "cake", "coffee"]) for _ in range(400)],
                       "at": sorted(t0 + dt.timedelta(seconds=r.randrange(30 * 86400)) for _ in range(400)),
                       "px": [round(r.uniform(1, 9), 2) for _ in range(400)]})
    return {"orders": orders, "users": users, "quotes": quotes, "times": TIMES}


# ---------------------------------------------------------------- 1. frames == Polars

def pipelines():
    """name -> (pondra (con, o, u, q) -> frame, polars (o, u, q) -> LazyFrame, ordered)."""
    P = {}

    def add(name, ours, theirs, ordered=False):
        P[name] = (ours, theirs, ordered)

    add("filter + select", lambda c, o, u, q: o.filter(col("qty") > 3).select("id", "user", "qty"),
        lambda o, u, q: o.filter(pl.col("qty") > 3).select("id", "user", "qty"))
    add("with_columns: new and replaced", lambda c, o, u, q: o.with_columns((col("qty") * col("price")).alias("total"), (col("price") * 2).alias("price")),
        lambda o, u, q: o.with_columns((pl.col("qty") * pl.col("price")).alias("total"), (pl.col("price") * 2).alias("price")))
    add("group_by: sum mean min max count n_unique len",
        lambda c, o, u, q: o.group_by("user").agg(col("qty").sum().alias("s"), col("price").mean().alias("m"), col("price").min().alias("lo"), col("price").max().alias("hi"),
                                                   col("qty").count().alias("c"), col("item").n_unique().alias("items"), pondra.len()),
        lambda o, u, q: o.group_by("user").agg(pl.col("qty").sum().alias("s"), pl.col("price").mean().alias("m"), pl.col("price").min().alias("lo"), pl.col("price").max().alias("hi"),
                                                pl.col("qty").count().alias("c"), pl.col("item").n_unique().alias("items"), pl.len()))
    add("select: count n_unique len, of no rows",
        lambda c, o, u, q: o.filter(col("qty") > 1000).select(col("qty").count().alias("c"), col("item").n_unique().alias("items"), pondra.len()),
        lambda o, u, q: o.filter(pl.col("qty") > 1000).select(pl.col("qty").count().alias("c"), pl.col("item").n_unique().alias("items"), pl.len()))
    add("group_by two keys, std and var", lambda c, o, u, q: o.group_by("user", "item").agg(col("price").std().alias("sd"), col("price").var().alias("v")),
        lambda o, u, q: o.group_by("user", "item").agg(pl.col("price").std().alias("sd"), pl.col("price").var().alias("v")))
    add("sort desc (nulls first) + limit", lambda c, o, u, q: o.sort("price", "id", descending=[True, False]).limit(15),
        lambda o, u, q: o.sort("price", "id", descending=[True, False]).limit(15), True)
    add("sort nulls_last, then filter and select (the sort kept)", lambda c, o, u, q: o.sort("qty", "id", nulls_last=True).filter(col("price") > 20).select("id", "qty").head(20),
        lambda o, u, q: o.sort("qty", "id", nulls_last=True).filter(pl.col("price") > 20).select("id", "qty").head(20), True)
    add("sort, then first and last of each group", lambda c, o, u, q: o.sort("price", "id").group_by("user").agg(col("id").first().alias("a"), col("id").last().alias("b")),
        lambda o, u, q: o.sort("price", "id").group_by("user").agg(pl.col("id").first().alias("a"), pl.col("id").last().alias("b")))
    add("sort, then select(first, last), of a name with a bracket in it",
        lambda c, o, u, q: o.rename({"id": "a) (b"}).sort("price", col("a) (b"), descending=True).select(col("a) (b").first().alias("a"), col("a) (b").last().alias("b")),
        lambda o, u, q: o.rename({"id": "a) (b"}).sort("price", "a) (b", descending=True).select(pl.col("a) (b").first().alias("a"), pl.col("a) (b").last().alias("b")))
    add("sort + tail", lambda c, o, u, q: o.sort("price", "id").select("id", "price").tail(7), lambda o, u, q: o.sort("price", "id").select("id", "price").tail(7), True)
    add("pivot, one value and two", lambda c, o, u, q: o.pivot("item", index="user", values=["qty", "price"], aggregate_function="max"),
        lambda o, u, q: o.collect().pivot("item", index="user", values=["qty", "price"], aggregate_function="max", sort_columns=True).lazy())
    add("pivot: the index is every other column", lambda c, o, u, q: o.select("user", "item", "price").pivot("item", values="price", aggregate_function="mean", on_columns=["tea", "cake"]),
        lambda o, u, q: o.select("user", "item", "price").collect().pivot("item", on_columns=["tea", "cake"], values="price", aggregate_function="mean").lazy())
    add("unpivot", lambda c, o, u, q: o.select("id", "qty", "price").with_columns(col("qty").cast(float).alias("qty")).unpivot(index="id", variable_name="what"),
        lambda o, u, q: o.select("id", "qty", "price").with_columns(pl.col("qty").cast(pl.Float64)).unpivot(index="id", variable_name="what"))
    add("explode: a null list kept, an empty one gone", lambda c, o, u, q: c.sql("SELECT * FROM (VALUES (1, [1, 2]), (2, []), (3, NULL), (4, [3])) AS v(id, l)").explode("l"),
        lambda o, u, q: pl.LazyFrame({"id": [1, 2, 3, 4], "l": [[1, 2], [], None, [3]]}).explode("l"))
    add("rollup", lambda c, o, u, q: o.rollup("user").agg(pondra.len()),
        lambda o, u, q: pl.concat([o.group_by("user").agg(pl.len()), o.select(pl.lit(None, pl.String).alias("user"), pl.len())]))
    add("join inner", lambda c, o, u, q: o.join(u, on="user"), lambda o, u, q: o.join(u, on="user"))
    add("join left", lambda c, o, u, q: o.join(u, on="user", how="left"), lambda o, u, q: o.join(u, on="user", how="left"))
    add("join full", lambda c, o, u, q: u.join(o.select("user", "id"), on="user", how="full"), lambda o, u, q: u.join(o.select("user", "id"), on="user", how="full"))
    add("join outer", lambda c, o, u, q: u.join(o.select("user", "id"), on="user", how="outer"), lambda o, u, q: u.join(o.select("user", "id"), on="user", how="full"))
    add("join semi / anti", lambda c, o, u, q: pondra.concat([u.join(o.filter(col("qty") == 9), on="user", how="semi"), u.join(o, on="user", how="anti")]),
        lambda o, u, q: pl.concat([u.join(o.filter(pl.col("qty") == 9), on="user", how="semi"), u.join(o, on="user", how="anti")]))
    add("join left_on/right_on, a clashing name", lambda c, o, u, q: o.select("id", "user", "item").join(u.with_columns(col("tier").alias("item")), left_on="user", right_on="user"),
        lambda o, u, q: o.select("id", "user", "item").join(u.with_columns(pl.col("tier").alias("item")), left_on="user", right_on="user"))
    add("join cross (small)", lambda c, o, u, q: u.filter(col("tier") == "gold").select("user").join(u.filter(col("tier") == "new").select("user"), how="cross"),
        lambda o, u, q: u.filter(pl.col("tier") == "gold").select("user").join(u.filter(pl.col("tier") == "new").select("user"), how="cross"))
    add("join_asof backward by", lambda c, o, u, q: o.filter(col("item").is_in(["tea", "cake"])).sort("ts").join_asof(q.sort("at"), left_on="ts", right_on="at", by="item").select("id", "px"),
        lambda o, u, q: o.filter(pl.col("item").is_in(["tea", "cake"])).sort("ts").join_asof(q.sort("at"), left_on="ts", right_on="at", by="item").select("id", "px"))
    add("unique", lambda c, o, u, q: o.select("user", "item").unique(), lambda o, u, q: o.select("user", "item").unique())
    add("unique(keep='none') on a subset: the values that occur once", lambda c, o, u, q: o.filter(col("id") < 300).select("id", "user", "item").unique(["user", "item"], keep="none"),
        lambda o, u, q: o.filter(pl.col("id") < 300).select("id", "user", "item").unique(["user", "item"], keep="none"))
    add("unique(keep='none') of every column", lambda c, o, u, q: o.filter(col("id") < 300).select("user", "item", "qty").unique(keep="none"),
        lambda o, u, q: o.filter(pl.col("id") < 300).select("user", "item", "qty").unique(keep="none"))
    add("sort, then unique(keep='first') on a subset, the sort kept", lambda c, o, u, q: o.sort(["user", "id"]).select("id", "user", "item").unique("user", keep="first", maintain_order=True),
        lambda o, u, q: o.sort(["user", "id"]).select("id", "user", "item").unique("user", keep="first", maintain_order=True), True)
    add("sort, then unique(keep='last'), descending with nulls last", lambda c, o, u, q: o.sort(["user", "qty", "id"], descending=[False, True, False], nulls_last=[False, True, False])
        .select("id", "user", "qty").unique("user", keep="last", maintain_order=True),
        lambda o, u, q: o.sort(["user", "qty", "id"], descending=[False, True, False], nulls_last=[False, True, False]).select("id", "user", "qty").unique("user", keep="last", maintain_order=True), True)
    add("sort, then unique(keep='last') of every column", lambda c, o, u, q: o.sort(["user", "item"]).select("user", "item").unique(keep="last", maintain_order=True),
        lambda o, u, q: o.sort(["user", "item"]).select("user", "item").unique(keep="last", maintain_order=True), True)
    add("drop, rename, cast", lambda c, o, u, q: o.drop("ts", "region").rename({"qty": "n"}).cast({"n": pl.Float64}),
        lambda o, u, q: o.drop("ts", "region").rename({"qty": "n"}).cast({"n": pl.Float64}))
    # A fraction cast to an integer is cut toward zero, as Polars casts it (SQL's CAST rounds: invariant 293).
    add("casts to integers cut a fraction toward zero, as Polars does (2.5 is 2, -2.5 is -2)",
        lambda c, o, u, q: o.filter(col("qty").is_not_null()).select("id", ((col("qty") - 5) / 2).alias("h"), (col("price") - 20).alias("p")).select(
            "id", col("h").cast(pl.Int64).alias("h64"), col("h").cast(pl.Int32).alias("h32"), col("p").cast(pl.Int64).alias("p64"), col("p").cast(pl.Int32).alias("p32")),
        lambda o, u, q: o.filter(pl.col("qty").is_not_null()).select("id", ((pl.col("qty") - 5) / 2).alias("h"), (pl.col("price") - 20).alias("p")).select(
            "id", pl.col("h").cast(pl.Int64).alias("h64"), pl.col("h").cast(pl.Int32).alias("h32"), pl.col("p").cast(pl.Int64).alias("p64"), pl.col("p").cast(pl.Int32).alias("p32")))
    add("when / then / otherwise", lambda c, o, u, q: o.select("id", when(col("qty") > 6).then(lit("big")).when(col("qty") > 2).then(lit("mid")).otherwise(lit("small")).alias("size")),
        lambda o, u, q: o.select("id", pl.when(pl.col("qty") > 6).then(pl.lit("big")).when(pl.col("qty") > 2).then(pl.lit("mid")).otherwise(pl.lit("small")).alias("size")))
    add("is_in, is_between, is_null, fill_null", lambda c, o, u, q: o.select("id", col("item").is_in(["tea", "bun"]).alias("a"), col("price").is_between(5, 10).alias("b"), col("qty").is_null().alias("c"), col("qty").fill_null(-1).alias("d")),
        lambda o, u, q: o.select("id", pl.col("item").is_in(["tea", "bun"]).alias("a"), pl.col("price").is_between(5, 10).alias("b"), pl.col("qty").is_null().alias("c"), pl.col("qty").fill_null(-1).alias("d")))
    add("is_in a frame: IN (its query)", lambda c, o, u, q: o.filter(col("user").is_in(u.filter(col("tier") == "gold").select("user"))).select("id", "user"),
        lambda o, u, q: o.filter(pl.col("user").is_in(u.filter(pl.col("tier") == "gold").select("user").collect().to_series())).select("id", "user"))
    # A negated is_in keeps the rows not found, also over a NULL on the right (SQL's NOT IN would keep none).
    add("negated is_in over a list with a NULL: the rows not found are kept", lambda c, o, u, q: o.filter(~col("qty").is_in([1, None])).select("id", "qty"),
        lambda o, u, q: o.filter(~pl.col("qty").is_in([1, None])).select("id", "qty"))
    # (the frame holds 5..9 and NULLs: qty 0..4 are not found, and a NULL in the frame must not make them NULL)
    add("negated is_in over a frame whose column holds a NULL: the rows not found are kept",
        lambda c, o, u, q: o.filter(~col("qty").is_in(o.filter(col("id") < 300).select(when(col("qty") > 4).then(col("qty")).otherwise(lit(None)).alias("qty")))).select("id", "qty"),
        lambda o, u, q: o.filter(~pl.col("qty").is_in(o.filter(pl.col("id") < 300).select(pl.when(pl.col("qty") > 4).then(pl.col("qty")).otherwise(pl.lit(None)).alias("qty")).collect().to_series())).select("id", "qty"))
    add("fill_null over the frame, drop_nulls", lambda c, o, u, q: o.fill_null(0).drop_nulls("region"),
        lambda o, u, q: o.fill_null(0).drop_nulls("region"))
    add("str: case, contains, starts_with, len, slice, replace_all", lambda c, o, u, q: o.select("id", col("item").str.to_uppercase().alias("up"), col("item").str.contains("ea").alias("ea"),
        col("item").str.starts_with("co").alias("co"), col("item").str.len_chars().alias("n"), col("item").str.slice(1, 2).alias("s"), col("item").str.replace_all("e", "E").alias("r")),
        lambda o, u, q: o.select("id", pl.col("item").str.to_uppercase().alias("up"), pl.col("item").str.contains("ea").alias("ea"),
        pl.col("item").str.starts_with("co").alias("co"), pl.col("item").str.len_chars().cast(pl.Int64).alias("n"), pl.col("item").str.slice(1, 2).alias("s"), pl.col("item").str.replace_all("e", "E").alias("r")))
    add("str: a replacement's groups, a dollar sign, and one that is text", lambda c, o, u, q: o.select("id", col("item").str.replace(r"(\w)(\w+)", "$2${1}x$$").alias("a"),
        col("item").str.replace_all("[ea]", r"<$0\1>").alias("b"), col("item").str.replace_all("e", r"$1\&", literal=True).alias("c")),
        lambda o, u, q: o.select("id", pl.col("item").str.replace(r"(\w)(\w+)", "$2${1}x$$").alias("a"),
        pl.col("item").str.replace_all("[ea]", r"<$0\1>").alias("b"), pl.col("item").str.replace_all("e", r"$1\&", literal=True).alias("c")))
    add("dt: year month day weekday hour, truncate, date", lambda c, o, u, q: o.select("id", col("ts").dt.year().alias("y"), col("ts").dt.month().alias("m"), col("ts").dt.day().alias("d"), col("ts").dt.weekday().alias("wd"),
        col("ts").dt.hour().alias("h"), col("ts").dt.truncate("1d").alias("day"), col("ts").dt.truncate("6h").alias("q"), col("ts").dt.date().alias("date")),
        lambda o, u, q: o.select("id", pl.col("ts").dt.year().cast(pl.Int64).alias("y"), pl.col("ts").dt.month().cast(pl.Int64).alias("m"), pl.col("ts").dt.day().cast(pl.Int64).alias("d"),
        pl.col("ts").dt.weekday().cast(pl.Int64).alias("wd"), pl.col("ts").dt.hour().cast(pl.Int64).alias("h"), pl.col("ts").dt.truncate("1d").alias("day"), pl.col("ts").dt.truncate("6h").alias("q"), pl.col("ts").dt.date().alias("date")))
    add("over: sum, rank dense, shift, cum_sum", lambda c, o, u, q: o.filter(col("qty").is_not_null()).select("id", col("qty").sum().over("user").alias("s"), col("qty").rank("dense").over("user").alias("r"),
        col("qty").shift(1).over("user", order_by="id").alias("prev"), col("qty").cum_sum().over("user", order_by="id").alias("run")),
        lambda o, u, q: o.filter(pl.col("qty").is_not_null()).select("id", pl.col("qty").sum().over("user").alias("s"), pl.col("qty").rank("dense").over("user").cast(pl.Int64).alias("r"),
        pl.col("qty").shift(1).over("user", order_by="id").alias("prev"), pl.col("qty").cum_sum().over("user", order_by="id").alias("run")))
    add("rank average", lambda c, o, u, q: o.filter(col("user") == "u3").select("id", col("qty").rank().alias("r")),
        lambda o, u, q: o.filter(pl.col("user") == "u3").select("id", pl.col("qty").rank().alias("r")))
    add("concat vertical and diagonal", lambda c, o, u, q: pondra.concat([o.select("id", "user").limit(0), pondra.concat([u.select("user"), o.select("user", "id").filter(col("id") < 5)], how="diagonal")], how="diagonal"),
        lambda o, u, q: pl.concat([o.select("id", "user").limit(0), pl.concat([u.select("user"), o.select("user", "id").filter(pl.col("id") < 5)], how="diagonal")], how="diagonal"))
    add("division, floor division, modulo", lambda c, o, u, q: o.filter(col("qty") > 0).select("id", (col("id") / col("qty")).alias("d"), (col("id") % col("qty")).alias("m"), (col("price") // 3).alias("f")),
        lambda o, u, q: o.filter(pl.col("qty") > 0).select("id", (pl.col("id") / pl.col("qty")).alias("d"), (pl.col("id") % pl.col("qty")).alias("m"), (pl.col("price") // 3).alias("f")))
    add("floor division, negatives too (rounded down; integers stay integers)", lambda c, o, u, q: o.filter(col("qty") > 0).select("id", (col("id") // col("qty")).alias("a"), ((-col("id")) // col("qty")).alias("b"), (col("price") // -3).alias("c"), (100 // col("qty")).alias("d")),
        lambda o, u, q: o.filter(pl.col("qty") > 0).select("id", (pl.col("id") // pl.col("qty")).alias("a"), ((-pl.col("id")) // pl.col("qty")).alias("b"), (pl.col("price") // -3).alias("c"), (100 // pl.col("qty")).alias("d")))
    add("round, abs, sqrt, clip", lambda c, o, u, q: o.select("id", col("price").round(1).alias("r"), (-col("price")).abs().alias("a"), col("price").sqrt().alias("s"), col("price").clip(5, 30).alias("c")),
        lambda o, u, q: o.select("id", pl.col("price").round(1).alias("r"), (-pl.col("price")).abs().alias("a"), pl.col("price").sqrt().alias("s"), pl.col("price").clip(5, 30).alias("c")))
    add("SQL snippets inside frame methods", lambda c, o, u, q: o.filter("qty > 2 AND item LIKE 't%'").with_columns("qty * price AS total").group_by("item").agg("sum(total) AS revenue", "count(*) AS n"),
        lambda o, u, q: o.filter((pl.col("qty") > 2) & pl.col("item").str.starts_with("t")).with_columns((pl.col("qty") * pl.col("price")).alias("total")).group_by("item").agg(pl.col("total").sum().alias("revenue"), pl.len().cast(pl.Int64).alias("n")))
    add("dt.epoch in s, ms and us: fractions, and before 1970 (floored)",
        lambda c, o, u, q: c.table("times").select("id", col("ts").dt.epoch("s").alias("s"), col("ts").dt.epoch("ms").alias("ms"), col("ts").dt.epoch("us").alias("us")),
        lambda o, u, q: pl.from_arrow(TIMES).lazy().select("id", pl.col("ts").dt.epoch("s").alias("s"), pl.col("ts").dt.epoch("ms").alias("ms"), pl.col("ts").dt.epoch("us").alias("us")))
    return P


def compare(ours, theirs, ordered):
    """Column names, then values: rows in order if `ordered`, else sorted."""
    a, b = ours.to_pylist(), theirs.to_pylist()
    if ours.column_names != theirs.column_names:
        return False, f"columns {ours.column_names} vs {theirs.column_names}"
    key = lambda r: tuple((v is None, str(v)) for v in r.values())
    if not ordered:
        a, b = sorted(a, key=key), sorted(b, key=key)
    if len(a) != len(b):
        return False, f"{len(a)} rows vs {len(b)}"
    for i, (x, y) in enumerate(zip(a, b)):
        if not all(same(x[k], y[k]) for k in x):
            return False, f"row {i}: {x} vs {y}"
    return True, None


def same(x, y):
    if isinstance(x, float) or isinstance(y, float):
        if x is None or y is None:
            return x is None and y is None
        return (math.isnan(x) and math.isnan(y)) or math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-12)
    if isinstance(x, dt.datetime) and isinstance(y, dt.datetime):
        return x.replace(tzinfo=None) == y.replace(tzinfo=None)
    return x == y


# ---------------------------------------------------------------- 2. one question, every way

def every_way(con, tmp):
    """Revenue of tea-like items per user tier, over orders with qty > 0, asked nine ways."""
    want = con.sql("""SELECT u.tier, round(sum(o.qty * o.price), 4) AS revenue FROM orders o JOIN users u USING (user)
                      WHERE o.qty > 0 AND o.item LIKE 't%' GROUP BY u.tier ORDER BY u.tier""").rows()
    rev = lambda f: f.group_by("tier").agg((col("qty") * col("price")).sum().round(4).alias("revenue")).sort("tier")
    o, u = con.table("orders"), con.table("users")
    ways = {}
    ways["frames alone"] = rev(o.filter((col("qty") > 0) & col("item").str.starts_with("t")).join(u, on="user")).rows()
    ways["SQL, then frames"] = rev(con.sql("SELECT * FROM orders WHERE qty > 0 AND item LIKE 't%'").join(u, on="user")).rows()
    teaish = o.filter("qty > 0 AND item LIKE 't%'")  # (a frame, named in the SQL below by its Python name)
    ways["a frame named in SQL"] = con.sql("SELECT u.tier, round(sum(t.qty * t.price), 4) AS revenue FROM teaish t JOIN users u USING (user) GROUP BY u.tier ORDER BY u.tier").rows()
    tiers = con.table("users").to_pandas()  # (pandas data here, joined in SQL there)
    ways["pandas named in SQL"] = con.sql("SELECT t.tier, round(sum(o.qty * o.price), 4) AS revenue FROM orders o JOIN tiers t USING (user) WHERE o.qty > 0 AND o.item LIKE 't%' GROUP BY t.tier ORDER BY t.tier").rows()
    ways["keywords: {frame}, $param"] = con.sql("SELECT u.tier, round(sum(t.qty * t.price), 4) AS revenue FROM {t} t JOIN users u USING (user) WHERE t.qty > $min GROUP BY u.tier ORDER BY u.tier", t=teaish, min=0).rows()
    path = os.path.join(tmp, "teaish.sql")
    open(path, "w").write("-- a model, as a .sql file\nCREATE OR REPLACE VIEW teaish_v AS\nSELECT * FROM orders WHERE qty > $min AND item LIKE $pattern;\n")
    con.run(path, min=0, pattern="t%")
    ways["a .sql file, then Python"] = rev(con.table("teaish_v").join(u, on="user")).rows()
    teaish.join(u, on="user").to_view("teaish_tiers")
    ways["a view made from a frame, read by SQL"] = con.sql("SELECT tier, round(sum(qty * price), 4) AS revenue FROM teaish_tiers GROUP BY tier ORDER BY tier").rows()
    ways["a %%sql cell"] = cell(con, "SELECT tier, round(sum(qty * price), 4) AS revenue FROM teaish_tiers GROUP BY tier ORDER BY tier")

    @con.procedure
    def revenue_by_tier(con, pattern: str = "t%"):
        from pondra import col
        o = con.table("orders").filter((col("qty") > 0) & col("item").str.contains("^" + pattern.rstrip("%")))
        return o.join(con.table("users"), on="user").group_by("tier").agg((col("qty") * col("price")).sum().round(4).alias("revenue")).sort("tier")

    ways["a Python procedure CALLed from SQL"] = con.sql("CALL revenue_by_tier('t%')").rows()
    ways["…and from Python"] = con.call("revenue_by_tier").rows()
    job = os.path.join(tmp, "revenue_job.py")  # (a Python file kept in the lake as a procedure)
    open(job, "w").write("from pondra import col\nt = con.table('teaish_tiers')\n"
                         "t.group_by('tier').agg((col('qty') * col('price')).sum().round(4).alias('revenue')).sort('tier')\n")
    con.create_procedure("revenue_job", file=job)
    ways["…and a Python file kept as one"] = con.call("revenue_job").rows()
    return {k: v == want or v for k, v in ways.items()}, want


def cell(con, text):
    """A `%%sql` cell, run the way IPython runs it (the notebook's names are the cell's)."""
    from IPython.core.interactiveshell import InteractiveShell
    shell = InteractiveShell.instance()
    shell.run_line_magic("load_ext", "pondra")
    shell.user_ns["con"] = con
    shell.run_cell_magic("sql", "answer <<", text)
    return shell.user_ns["answer"].rows()


# ---------------------------------------------------------------- 3. a sort kept

def sorts(con):
    """Sort, then limit: the top rows, not any rows. SQL drops a CTE's ORDER BY; a frame puts its
    sort in every step that keeps it (without, this returns the first rows the scan meets)."""
    o = con.table("big")
    top = o.sort("v", descending=True).limit(5).rows()
    after = o.sort("v", descending=True).filter(col("v") % 2 == 0).select("v").limit(3).rows()
    return {"sort, then limit: the top rows": [r["v"] for r in top] == [99999, 99998, 99997, 99996, 99995],
            "sort, filter, select, limit": [r["v"] for r in after] == [99998, 99996, 99994], **query_sorts(con)}


def query_sorts(con):
    """A query's own ORDER BY, by whatever it sorts (tools/order_forms.json): the steps after it, `show`'s limit too, take its
    first rows. A sort said again by a column the query doesn't give failed, and by another column of its name gave wrong rows."""
    from pondra.frame import trailing_order
    from pondra.spark import SparkSession
    with open(os.path.join(HERE, "order_forms.json"), encoding="utf-8") as f:
        cases = json.load(f)
    con.sql(cases["table"])
    steps = {"limit": lambda f: f.limit(3), "limit, filter": lambda f: f.limit(3).filter("1 = 1"),
             "filter, limit": lambda f: f.filter("1 = 1").limit(3), "limit, limit": lambda f: f.limit(3).limit(2)}
    doors = {"Python": lambda q: con.sql(q), "PySpark": lambda q: SparkSession(con).sql(q.replace('"', "`"))}
    wrong = []
    for query, carried in cases["forms"]:
        order = trailing_order(query)
        if (order and [name for _, name in order]) != carried:
            wrong.append(f"{query}: carries {order}")
        for door, ask in doors.items():
            if door == "PySpark" and query.startswith("FROM"):
                continue  # (Pondra's own spelling: Spark SQL has no query without a SELECT)
            rows = lambda f: [tuple(r.values() if isinstance(r, dict) else r) for r in (f.rows() if door == "Python" else f.collect())]
            try:
                full = rows(ask(query))
                wrong += [f"{door}, {name}: {query}: {got}" for name, step in steps.items()
                          if (got := rows(step(ask(query)))) != full[:2 if name == "limit, limit" else 3]]
            except Exception as e:  # noqa: BLE001 (reported, not fatal)
                wrong.append(f"{door}: {query}: {str(e)[:200]}")
    for query, n in cases["measures"]:
        try:
            if (got := con.sql(query)._first(3).rows()) != con.sql(query).rows()[:n]:
                wrong.append(f"{query}: {got}")
        except Exception as e:  # noqa: BLE001 (reported, not fatal)
            wrong.append(f"{query}: {str(e)[:200]}")
    for w in wrong:
        print(json.dumps({"query_sorts": w}), flush=True)
    return {"a query's own ORDER BY is kept by the steps after it": not wrong}


# ---------------------------------------------------------------- 4. writes from frames

def spark_tables(spark):
    """PySpark's ways to make and list tables: writeTo, saveAsTable in any letter case, spark.catalog and Delta's builder."""
    from pondra.spark import DeltaTable, SparkSession, functions as F
    cat, rows = spark.catalog, lambda t: [tuple(r) for r in spark.table(t).orderBy("id").collect()]
    two = spark.createDataFrame([(1, "a"), (2, "b")], "id bigint, s string")
    turned = spark.createDataFrame([("c", 3)], "S string, ID bigint")  # (its columns in another order and case)

    def refused(f):
        try:
            f()
        except (RuntimeError, ValueError, NotImplementedError) as e:
            return type(e).__name__
    checks = {}
    two.writeTo("sp_a").partitionedBy("s").tableProperty("retention", "7 days").create()
    made = cat.getCreateTableString("sp_a")
    checks["writeTo(…).create() with its partition and property"] = "PARTITION BY s" in made and "retention = '7 days'" in made
    turned.write.mode("append").saveAsTable("sp_a")
    turned.writeTo("sp_a").append()
    checks["an append finds the table's columns whatever their case"] = rows("sp_a") == [(1, "a"), (2, "b"), (3, "c"), (3, "c")]
    turned.writeTo("sp_a").overwrite(F.col("id") >= 2)
    checks["writeTo(…).overwrite(condition) replaces the rows it holds for"] = rows("sp_a") == [(1, "a"), (3, "c")]
    checks["writeTo's create of a table that is there, append and replace of one that isn't, are refused"] = \
        [refused(two.writeTo("sp_a").create), refused(two.writeTo("sp_no").append), refused(two.writeTo("sp_no").replace)] == ["AnalysisException"] * 3
    two.write.partitionBy("s").mode("overwrite").saveAsTable("sp_a")
    checks["saveAsTable with partitionBy"] = "PARTITION BY s" in cat.getCreateTableString("sp_a") and rows("sp_a") == [(1, "a"), (2, "b")]
    made = DeltaTable.create(spark).tableName("sp_b").addColumn("id", "BIGINT", nullable=False).addColumns("d date, x int").clusterBy("id").comment("made here").execute()
    checks["DeltaTable.create(…)"] = made.toDF().dtypes == [("id", "bigint"), ("d", "date"), ("x", "int")] and "CLUSTER BY (id)" in cat.getCreateTableString("sp_b") \
        and refused(DeltaTable.create(spark).tableName("sp_b").addColumn("id", "BIGINT").execute) == "AnalysisException"
    checks["DeltaTable.clone"] = DeltaTable.forName(spark, "sp_a").clone("sp_c").toDF().count() == 2
    # what is refused, where it was dropped or did something else (the review of 12-26)
    two.createOrReplaceTempView("sp_hidden")
    two.write.mode("ignore").saveAsTable("sp_hidden")
    checks["saveAsTable's ignore isn't stopped by a temporary view of the name"] = cat._found("sp_hidden") is not None
    cat.dropTempView("sp_hidden")
    cat.dropTable("sp_hidden")
    checks["a row outside overwrite's condition, a second pivot, and partitionBy that isn't the table's are refused"] = \
        [refused(lambda: two.writeTo("sp_a").overwrite("id = 1")), refused(lambda: two.groupBy("id").pivot("s").pivot("id")),
         refused(lambda: two.write.partitionBy("id").mode("append").saveAsTable("sp_a"))] == ["AnalysisException"] * 3 and rows("sp_a") == [(1, "a"), (2, "b")]
    for said in ("first", "second"):
        DeltaTable.createIfNotExists(spark).tableName("sp_said").addColumn("id", "INT").comment(said).execute()
    checks["createIfNotExists leaves the comment of the table that is there"] = "'first'" in cat.getCreateTableString("sp_said")
    cat.dropTable("sp_said")
    with spark.con.transaction():
        turned.write.mode("append").saveAsTable("sp_a")
    checks["an append in another letter case, in a transaction"] = rows("sp_a") == [(1, "a"), (2, "b"), (3, "c")]
    dated = spark.createDataFrame([(1, dt.date(2026, 1, 1))], "id int, d date").writeTo("sp_d").partitionedBy(F.years("d"), F.bucket(4, "id"))
    dated.create()
    checks["writeTo partitioned by years and bucket"] = "PARTITION BY (year(d), bucket(4, id))" in cat.getCreateTableString("sp_d")
    cat.dropTable("sp_d")
    # a time with no offset is the session's zone's
    spark.sql("CREATE TABLE sp_t (id INT)")
    spark.sql("INSERT INTO sp_t VALUES (1)")
    time.sleep(0.05)
    then = dt.datetime.now(dt.timezone.utc)
    time.sleep(0.05)
    spark.sql("INSERT INTO sp_t VALUES (2)")
    active, SparkSession._active = SparkSession._active, spark
    spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
    try:
        tokyo = str((then + dt.timedelta(hours=9)).replace(tzinfo=None))
        past = spark.read.option("timestampAsOf", tokyo).table("sp_t").count()
        DeltaTable.forName(spark, "sp_t").restoreToTimestamp(tokyo)
        checks["timestampAsOf and restoreToTimestamp read a time in the session's zone"] = [past, spark.table("sp_t").count()] == [1, 1]
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        SparkSession._active = active
    cat.dropTable("sp_t")
    here = cat.currentDatabase()
    cat.createDatabase("sp_db")
    two.writeTo("sp_db.only_there").create()
    checks["a table is found in its own schema only"] = [cat.tableExists("only_there"), cat.tableExists("sp_db.only_there"), cat.tableExists("only_there", "sp_db")] == [False, True, True]
    cat.setCurrentDatabase("sp_db")
    there = (cat.currentDatabase(), [t.name for t in cat.listTables() if not t.isTemporary])
    cat.setCurrentDatabase(here)
    checks["setCurrentDatabase and listTables"] = there == ("sp_db", ["only_there"])
    cat.dropDatabase("sp_db", cascade=True)
    checks["dropDatabase and databaseExists"] = [cat.databaseExists("sp_db"), cat.databaseExists(here)] == [False, True]
    checks["listColumns, listTables by a pattern"] = [(c.name, c.dataType) for c in cat.listColumns("sp_a")] == [("id", "bigint"), ("s", "string")] \
        and [c.isPartition for c in cat.listColumns("sp_a")] == [False, True] and refused(lambda: cat.listTables("sp_none")) == "AnalysisException" \
        and sorted(t.name for t in cat.listTables(pattern="SP_*|zz")) == ["sp_a", "sp_b", "sp_c"]
    cat.dropTable("sp_b")
    checks["dropTable, getTable of none"] = not cat.tableExists("sp_b") and refused(lambda: cat.getTable("sp_b")) == "AnalysisException"
    return checks


def writes(con):
    """Frames and PySpark's names write as SQL does: CREATE TABLE … AS, INSERT, UPDATE, DELETE, and
    MERGE built with Delta Lake's names (delta-rs's and Delta on Spark's), against a model."""
    from pondra.spark import DataFrame as SparkDataFrame, DeltaTable, SparkSession, functions as F
    o = con.table("orders").filter(col("id") < 100).select("id", "user", "qty")
    model = {r["id"]: dict(r) for r in o.rows()}
    o.write_table("w")
    o.filter(col("id") < 10).write_table("w", mode="append")  # (ids 0-9 twice now)
    w = con.table("w")
    checks = {"write_table: create, then append": w.select(pondra.len()).item() == 110}
    # An append goes by name, as db.append does: by place, a frame with its columns in another order swapped their values
    con.sql("CREATE TABLE w_named (id INT, qty INT DEFAULT 9, note VARCHAR)")
    con.sql("SELECT $q AS qty, 1 AS id", q=100).write_table("w_named", mode="append")
    con.write_table("w_named", [{"note": "n", "id": 2}], mode="append")
    SparkSession(con).sql("SELECT 300 AS qty, 3 AS id").write.mode("append").saveAsTable("w_named")
    SparkSession(con).sql("SELECT 4 AS qty, 400 AS id, 'p' AS x").write.insertInto("w_named")  # (PySpark's insertInto: by place)
    checks["an append puts each column in the table's of its name"] = [tuple(r.values()) for r in con.table("w_named").sort("id").rows()] == \
        [(1, 100, None), (2, 9, "n"), (3, 300, None), (4, 400, "p")]
    checks.update(spark_tables(SparkSession(con)))
    # spark.read's options for a table: the moment it is read at (they were dropped with no word), any other refused by name
    then = str(con.sql("SELECT now() AS t").item())
    time.sleep(0.05)
    con.sql("INSERT INTO w_named VALUES (5, 5, 'late')")
    past = SparkSession(con).read.option("timestampAsOf", then).table("w_named")
    try:
        refused = SparkSession(con).read.option("header", True).table("w_named") is None
    except ValueError as e:
        refused = "'header'" in str(e)
    checks["spark.read.option('timestampAsOf').table reads the past, and an option a table doesn't take is refused"] = \
        past.count() == 4 and SparkSession(con).read.table("w_named").count() == 5 and refused
    w.delete(where=col("id") >= 90)
    w.update({"qty": coalesce_(col("qty"), 0) + 100}, where="id < 5")
    got = {r["id"]: r for r in w.filter(col("id") < 5).rows()}
    checks["update, delete"] = w.select(pondra.len()).item() == 100 and all(got[i]["qty"] == (model[i]["qty"] or 0) + 100 for i in got)
    con.sql("DELETE FROM w WHERE id < 10")  # (both copies of ids 0-9: 80 rows left)
    src = con.from_rows([{"id": 20, "user": "zz", "qty": -1}, {"id": 5000, "user": "new", "qty": 7}])
    w.merge(src, on="id").when_matched_update({"user": col("s.user"), "qty": col("s.qty")}).when_not_matched_insert().run()
    after = {r["id"]: r for r in w.rows()}
    checks["merge (delta-rs's names): matched updated, new inserted"] = after[20]["user"] == "zz" and after[5000]["qty"] == 7 and len(after) == 81
    spark = SparkSession(con)
    upd = spark.createDataFrame([(30, "yy", 3), (6000, "brand", 1)], "id bigint, user string, qty bigint")
    DeltaTable.forName(spark, "w").alias("t").merge(upd.alias("s"), "t.id = s.id") \
        .whenMatchedUpdate(set={"user": "s.user"}).whenNotMatchedInsertAll().execute()
    after = {r["id"]: r for r in w.rows()}
    checks["merge (Delta on Spark's names)"] = after[30]["user"] == "yy" and after[6000]["user"] == "brand" and len(after) == 82
    spark.table("w").where(F.col("id") > 5000).write.mode("append").saveAsTable("w")
    checks["saveAsTable append"] = w.filter(col("id") > 5000).select(pondra.len()).item() == 2
    shown, none = spark.sql("SHOW TABLES"), spark.sql("SHOW TABLES").where("name = 'no such'")
    con.sql("CREATE PROCEDURE keep_id(n INT) LANGUAGE sql AS $$ INSERT INTO w_kept VALUES ($n) $$")
    con.sql("CREATE TABLE w_kept (n INT)")
    said = io.StringIO()
    with contextlib.redirect_stdout(said):
        con.sql("PIVOT (SELECT 'a' AS k, 1 AS y, 2 AS v) ON y USING sum(v) GROUP BY k").show()
        con.sql("SELECT pondra.start('keep_id', 7)").show()
    until = time.time() + 20
    while not (kept := con.table("w_kept").rows()) and time.time() < until:
        time.sleep(0.1)
    checks["show() of an answer that isn't a frame's: a PIVOT, and a pondra.start, which starts its run once"] = \
        said.getvalue().startswith("+---+---+\n| k | 1 |\n+---+---+\n| a | 2 |\n+---+---+\n") and kept == [{"n": 7}]
    # A frame whose SQL reads a Python name, written: only a read looked such a name up.
    here_rows, here_frame = pa.table({"id": [1, 2], "qty": [5, 6]}), con.sql("SELECT 3 AS id, 7 AS qty")
    both = con.sql("SELECT * FROM here_rows UNION ALL SELECT * FROM here_frame")
    both.write_table("w_named_py")
    with con.transaction():
        both.write_table("w_named_py", "append")
    con.sql("CREATE TABLE w_merged (id INT PRIMARY KEY, qty INT)")
    con.table("w_merged").merge(both, on="id").when_not_matched_insert().run()
    SparkSession(con).createDataFrame(here_rows).createOrReplaceTempView("spark_rows")
    SparkSession(con).sql("SELECT * FROM spark_rows").write.mode("overwrite").saveAsTable("w_spark_py")
    con.sql("SELECT id FROM here_frame").to_view("w_view_py")
    checks["a frame whose SQL names Python's data, a frame or a temporary view: write_table (in a transaction too), merge, PySpark's saveAsTable, to_view"] = [
        sorted(r["qty"] for r in con.table(t).rows()) for t in ("w_named_py", "w_merged", "w_spark_py")] == [[5, 5, 6, 6, 7, 7], [5, 6, 7], [5, 6]] \
        and con.table("w_view_py").rows() == [{"id": 3}]
    checks["spark.sql of a SHOW and a DESCRIBE: its rows, and further steps on them"] = \
        shown.where("name = 'w'").count() == 1 and shown.columns == none.columns == ["name"] and none.collect() == [] \
        and [r["column_name"] for r in spark.sql("DESCRIBE w").select("column_name").collect()] == ["id", "user", "qty"]
    # An overwrite is one commit (11-30 audit H3): one that fails leaves the rows, or the table, as they were
    w.write_table("w_over")
    n = con.table("w_over").select(pondra.len()).item()
    def fails(write):
        try:
            write()
            return False
        except Exception:
            return True
    breaks = "SELECT CAST(user AS BIGINT) AS id, user, qty FROM w"  # (fails as it runs: a user's name isn't a number)
    into = fails(lambda: SparkDataFrame(spark, con.sql(breaks)).write.insertInto("w_over", overwrite=True))
    kept = con.table("w_over").select(pondra.len()).item() == n
    made = fails(lambda: con.sql(breaks).write_table("w_over", mode="overwrite"))
    kept = kept and con.table("w_over").select(pondra.len()).item() == n
    spark.createDataFrame([(7, "seven", 7)], "id bigint, user string, qty bigint").write.insertInto("W_Over", overwrite=True)
    checks["an overwrite is one commit: insertInto's and write_table's refused leave the rows; done, only the new ones"] = \
        n > 0 and into and made and kept and con.table("w_over").rows() == [{"id": 7, "user": "seven", "qty": 7}]
    # A frame that reads the table it overwrites gives the rows it read (12-01 audit H1: the table was emptied), and in a
    # transaction the overwrite is a part of it: rolled back with it, the caller's COMMIT not spent early
    ids, inside = lambda: sorted(r["id"] for r in con.table("w_over").rows()), None
    spark.createDataFrame([(1, "a", 1), (2, "b", 2), (3, "c", 3)], "id bigint, user string, qty bigint").write.insertInto("w_over", overwrite=True)
    spark.table("w_over").filter("id > 1").write.insertInto("w_over", overwrite=True)
    self_read = ids()
    try:
        with con.transaction():
            spark.table("w_over").filter("id > 2").write.insertInto("w_over", overwrite=True)
            inside = ids()
            raise LookupError("rolled back")
    except LookupError:
        pass
    checks["insertInto(overwrite=True) of a frame that reads the table keeps the rows it read, and in a transaction rolls back with it"] = \
        self_read == [2, 3] and inside == [3] and ids() == [2, 3]
    checks.update(overwrites(con))
    return checks


def overwrites(con):
    """What an overwrite from PySpark leaves of a table of two days: PySpark 4.0.1's rows, or a refusal that leaves every row, never
    other rows in silence (the 2027-01-01 audit's H1: `mode("overwrite").insertInto` added, and `dynamic` emptied the other days)."""
    from pondra.spark import SparkSession, functions as F
    spark, by = SparkSession(con), "spark.sql.sources.partitionOverwriteMode"
    days = spark.createDataFrame([(1, "a"), (2, "a"), (3, "b")], "id int, day string")
    new = spark.createDataFrame([(9, "b")], "id int, day string")
    added, replaced, kept = [1, 2, 3, 9], [9], [1, 2, 9]

    def left(write, parts=("day",), setting=None):
        """The ids after a write over the three rows; with "refused" before them where it was."""
        days.write.mode("overwrite").partitionBy(*parts).saveAsTable("w_days")
        if setting:
            spark.conf.set(by, setting)
        try:
            write(new.write)
            said = []
        except NotImplementedError:
            said = ["refused"]
        finally:
            spark.conf.unset(by)
        return said + sorted(r.id for r in spark.table("w_days").collect())

    refused = ["refused", 1, 2, 3]
    into = lambda w: w.mode("overwrite").insertInto("w_days")
    folder = tempfile.mkdtemp(prefix="pondra-overwrites-")

    def files(**setting):
        """The ids in a folder of two days after one day is written over it."""
        days.write.mode("overwrite").partitionBy("day").parquet(folder + "/f")
        for value in setting.values():
            spark.conf.set(by, value)
        try:
            new.write.mode("overwrite").partitionBy("day").parquet(folder + "/f")
            said = []
        except NotImplementedError:
            said = ["refused"]
        finally:
            spark.conf.unset(by)
        return said + sorted(r.id for r in spark.read.parquet(folder + "/f").collect())

    try:
        return {
            'insertInto goes by the mode: overwrite replaces, the others add, and its own overwrite= wins': [
                left(into), left(lambda w: w.insertInto("w_days")), left(lambda w: w.mode("ignore").insertInto("w_days")),
                left(lambda w: w.insertInto("w_days", True)), left(lambda w: w.mode("overwrite").insertInto("w_days", overwrite=False))]
                == [replaced, added, added, replaced, added],
            "an overwrite by partition is refused with every row left, as a setting and as an option; static, an append and a table of no partitions go on": [
                left(into, setting="dynamic"), left(lambda w: into(w.option("partitionOverwriteMode", "dynamic"))),
                left(lambda w: w.format("delta").mode("overwrite").saveAsTable("w_days"), setting="dynamic"),
                left(lambda w: into(w.option("partitionOverwriteMode", "static")), setting="dynamic"),
                left(lambda w: w.insertInto("w_days"), setting="dynamic"), left(into, parts=(), setting="dynamic"),
                left(lambda w: w.mode("overwrite").saveAsTable("w_days"), setting="dynamic")]
                == [refused, refused, refused, replaced, added, replaced, replaced],
            "files by partition too": [files(), files(setting="dynamic")] == [replaced, refused],
            "replaceWhere replaces the rows it holds for; an insertInto with it, and Delta's txnAppId, are refused": [
                left(lambda w: w.mode("overwrite").option("replaceWhere", "day = 'b'").saveAsTable("w_days")),
                left(lambda w: into(w.option("replaceWhere", "day = 'b'"))),
                left(lambda w: w.mode("append").option("txnAppId", "nightly").option("txnVersion", 1).saveAsTable("w_days"))]
                == [kept, refused, refused],
            "writeTo(…).overwrite(condition) is the way round it names": left(lambda w: new.writeTo("w_days").overwrite(F.col("day") == "b"), setting="dynamic") == kept,
        }
    finally:
        shutil.rmtree(folder, ignore_errors=True)
        con.sql("DROP TABLE IF EXISTS w_days")


# ---------------------------------------------------------------- 5. one name, one meaning

def names(con):
    """A connection and a frame make things by the same names, as SQL does (ADR-025): `db.view`
    and `to_view` a stored query unless `materialized=True`; `db.write_table` and a frame's
    `write_table` a table. (0.22's `db.view` made every view a materialized one.)"""
    import warnings
    per_user = "SELECT user, count(*) AS n FROM orders GROUP BY user"
    kind = lambda v: "materialized" if _made_again(con, v) else "stored"
    con.view("n_plain", per_user)
    con.view("n_live", con.sql(per_user), materialized=True)
    con.table("orders").group_by("user").agg(pondra.len().alias("n")).to_view("n_frame")
    want = con.sql(per_user).sort("user").rows()
    checks = {"db.view is a stored query, as CREATE VIEW and to_view make": (kind("n_plain"), kind("n_frame")) == ("stored", "stored"),
              "…materialized=True keeps it up to date, from SQL or a frame": kind("n_live") == "materialized",
              "…all three answer alike": all(con.table(v).sort("user").rows() == want for v in ("n_plain", "n_live", "n_frame"))}
    try:
        con.table("orders").to_view("n_bad", schedule="1 hour")
        checks["options without materialized=True are refused"] = False
    except ValueError:
        checks["options without materialized=True are refused"] = True
    with warnings.catch_warnings(record=True) as said:
        warnings.simplefilter("always")
        con.view("n_old", per_user, schedule="1 hour")
    checks["0.22's db.view(…, options): still materialized, with a warning"] = kind("n_old") == "materialized" and any(issubclass(w.category, DeprecationWarning) for w in said)
    checks["a frame of a statement (SHOW, DESC) says its columns"] = (con.sql("SHOW TABLES").columns, con.sql("DESC orders").columns[:2]) == (["name"], ["column_name", "column_type"])
    # A frame's steps are named in the order they stand, so it is one text each time it is made (`frame._numbered`), and another frame's
    # SQL written into it keeps its own names. A name of the lake's that looks like a step's (`_1`) is passed over.
    con.sql("CREATE TABLE _1 (id INT, user VARCHAR)")
    con.sql("INSERT INTO _1 VALUES (1, 'u1')")
    made = lambda: con.table("orders").filter(col("price") > 3).select("user", "price")
    inner = made()
    joined = lambda: made().join(con.table("_1").filter("id = 1"), on="user").filter(col("user").is_in(con.sql(f"SELECT user FROM ({inner.sql}) q").select("user"))).sort("price")
    checks["the same frame made again is the same statement"] = made().sql == made().sql == inner.sql and joined().sql == joined().sql
    checks["its steps are counted from 1, but for the numbers its text has"] = made().sql.startswith("WITH _1 AS (SELECT * FROM orders") and joined().sql.startswith("WITH _3 AS (SELECT * FROM orders")
    prices = lambda f: sorted(r["price"] for r in f.rows())
    checks["frames in frames, and a table named as a step"] = prices(joined()) == prices(made().filter("user = 'u1'")) != []
    checks["a frame's SQL as a statement, and steps on it"] = con.sql(inner.sql).filter("price > 5").sort("price").rows() == made().filter("price > 5").sort("price").rows()
    con.write_table("w_rows", pd.DataFrame({"id": [1, 2, 3]}))
    con.write_table("w_rows", con.table("w_rows").filter(col("id") > 2), mode="append")
    checks["db.write_table: pandas data, then a frame, as a frame's write_table"] = con.table("w_rows").sort("id").rows() == [{"id": 1}, {"id": 2}, {"id": 3}, {"id": 3}]
    return checks


def files(con, tmp):
    """Files as frames, with Polars' names (ADR-026): `scan_parquet`, `scan_csv`, `scan_ndjson`
    read what Polars reads the same way, and `sink_parquet`, `sink_csv`, `sink_ndjson` write what
    Polars reads back — a folder by `partition_by` too. (A `local()` connection: this machine's
    files; a URL takes a secret, `harness.py outside`.)"""
    orders = con.table("orders").sort("id").collect()
    src = os.path.join(tmp, "in")
    os.makedirs(src)
    df = pl.from_arrow(orders)
    for i, part in enumerate(df.iter_slices(1000)):
        part.write_parquet(os.path.join(src, f"orders-{i}.parquet"))
    df.write_csv(os.path.join(src, "orders.csv"), separator=";")
    df.select("id", "user", "qty").write_ndjson(os.path.join(src, "orders.ndjson"))
    per_user = lambda f, n: f.group_by("user").agg(n.col("qty").sum().alias("q"), n.len().alias("n"))
    glob = os.path.join(src, "*.parquet")
    checks = {"scan_parquet (a glob) == pl.scan_parquet": compare(per_user(con.scan_parquet(glob), pondra).collect(), per_user(pl.scan_parquet(glob), pl).collect().to_arrow(), False)[0],
              "scan_csv(separator=';') == pl.scan_csv": compare(per_user(con.scan_csv(os.path.join(src, "orders.csv"), separator=";"), pondra).collect(),
                                                                per_user(pl.scan_csv(os.path.join(src, "orders.csv"), separator=";"), pl).collect().to_arrow(), False)[0],
              "scan_ndjson == pl.scan_ndjson": compare(per_user(con.scan_ndjson(os.path.join(src, "orders.ndjson")), pondra).collect(),
                                                       per_user(pl.scan_ndjson(os.path.join(src, "orders.ndjson")), pl).collect().to_arrow(), False)[0]}
    out = os.path.join(tmp, "out")
    big = con.table("orders").filter(col("qty") > 4).select("id", "user", "qty", "price", "region")
    want = big.sort("id").collect()
    big.sink_parquet(os.path.join(out, "big.parquet"))
    big.sink_csv(os.path.join(out, "big.csv"), separator="|")
    big.sink_ndjson(os.path.join(out, "big.ndjson"))
    big.sink_parquet(os.path.join(out, "by_region") + "/", partition_by="region")
    sort = lambda d: d.sort("id").to_arrow()
    checks["sink_parquet: pl.read_parquet reads the frame's rows"] = compare(want, sort(pl.read_parquet(os.path.join(out, "big.parquet"))), True)[0]
    checks["sink_csv(separator='|'), sink_ndjson: Polars reads them back"] = (
        compare(want, sort(pl.read_csv(os.path.join(out, "big.csv"), separator="|", schema=pl.from_arrow(want).schema)), True)[0]
        and compare(want, sort(pl.read_ndjson(os.path.join(out, "big.ndjson"), schema=pl.from_arrow(want).schema)), True)[0])
    few, marks = want.slice(0, 3).select(["id"]), {}  # (a name with a mark, as a path and as an address: the file of that very name, and no other touched)
    ids = con.table("orders").filter(col("qty") > 4).sort("id").select("id").limit(3)
    for at in (out, "file://" + out):
        for name in ("m#1.csv", "m?2.csv", "m[3].csv", "m*4.csv"):
            for near in ("m", "m1.csv", "m3.csv"):
                with open(os.path.join(out, near), "w") as f:
                    f.write("kept")
            ids.sink_csv(f"{at}/{name}")
            made = pl.read_csv(io.BytesIO(open(os.path.join(out, name), "rb").read())).to_arrow().equals(few)
            read = con.sql(f"SELECT * FROM read_csv('{at}/{name}')").rows() if made and "#" in name else few.to_pylist()  # (the others are globs too, and take m1.csv or m3.csv in)
            near = [open(os.path.join(out, n)).read() for n in ("m", "m1.csv", "m3.csv")]
            marks[f"{at[:5]} {name}"] = made and read == few.to_pylist() and near == ["kept"] * 3
            os.remove(os.path.join(out, name))
    checks["a file named with #, ?, [ or *: written under that very name, by its path and by its address"] = all(marks.values())
    if not all(marks.values()):
        print("marks:", marks, file=sys.stderr)
    con.sql(f"COPY (SELECT 1 AS id) TO 'file://{out}/kept#1/' (FORMAT csv)")
    os.makedirs(os.path.join(out, "kept"), exist_ok=True)
    open(os.path.join(out, "kept", "mine.csv"), "w").close()
    con.sql(f"COPY (SELECT 2 AS id) TO 'file://{out}/kept#1/' (FORMAT csv, OVERWRITE)")
    checks["COPY … OVERWRITE of the folder kept#1 leaves the folder kept as it was"] = (
        os.listdir(os.path.join(out, "kept")) == ["mine.csv"] and con.sql(f"SELECT id FROM 'file://{out}/kept#1/*.csv'").rows() == [{"id": 2}])
    back = pl.scan_parquet(os.path.join(out, "by_region", "**", "*.parquet"), hive_partitioning=True).select(want.column_names).collect()
    checks["sink_parquet(partition_by=…): a folder a value, read back by Polars"] = (
        sorted(os.listdir(os.path.join(out, "by_region"))) == sorted({f"region={v}" for v in want.column("region").to_pylist() if v is not None} | {"region=__HIVE_DEFAULT_PARTITION__"} & set(os.listdir(os.path.join(out, "by_region"))))
        and compare(want, sort(back.with_columns(pl.col("region").replace("__HIVE_DEFAULT_PARTITION__", None))), True)[0])
    return checks


def found(con, tmp):
    """What writing the docs found (round 26): `//` on integers gives integers; `sample(seed=)`
    picks the same rows again; `union`, `intersect`, `except_`; `explain()` of a frame of several
    steps and `show()` of an EXPLAIN; `read_csv` with SQL's option names (`delim`, `header`)."""
    o = con.table("orders")
    checks = {}
    t = o.filter(col("qty") > 0).select((col("id") // col("qty")).alias("q"), (col("price") // 2).alias("f")).collect()
    checks["// of integers is an integer, of floats a float (Polars' types)"] = str(t.schema.field("q").type) == "int64" and str(t.schema.field("f").type) == "double"
    pick = lambda **k: o.sample(**k).sort("id").rows()
    many = o.sample(fraction=0.1, seed=7).select(pondra.len()).item()
    checks["sample(seed=): the same rows every time, others for another seed; about the fraction"] = \
        pick(n=10, seed=7) == pick(n=10, seed=7) and len(pick(n=10, seed=7)) == 10 and pick(n=10, seed=7) != pick(n=10, seed=8) \
        and pick(fraction=0.1, seed=7) == pick(fraction=0.1, seed=7) and 200 < many < 400
    a, b = o.filter(col("qty") > 5).select("user", "item"), o.filter(col("item") == "tea").select("user", "item")
    rows = lambda f: {tuple(r.values()) for r in f.rows()}
    checks["union, union(distinct=False), intersect, except_ (SQL's sets)"] = rows(a.union(b)) == rows(a) | rows(b) and rows(a.intersect(b)) == rows(a) & rows(b) \
        and rows(a.except_(b)) == rows(a) - rows(b) and len(a.union(b, distinct=False).rows()) == len(a.rows()) + len(b.rows())
    m = o.filter(col("qty") > 3).group_by("user").agg(col("qty").sum().alias("s")).sort("s")
    import contextlib, io
    shown = io.StringIO()
    with contextlib.redirect_stdout(shown):
        con.sql("EXPLAIN SELECT 1").show()
    checks["explain() of a frame of several steps; show() and explain() of an EXPLAIN"] = "Aggregate" in m.explain() and "plan_type" in shown.getvalue() \
        and "EmptyRelation" in con.sql("EXPLAIN SELECT 1").explain()
    path = os.path.join(tmp, "semi.csv")
    with open(path, "w") as f:
        f.write("1;x\n2;y\n")
    checks["read_csv(delim=, header=): SQL's option names kept"] = con.read_csv(path, delim=";", header=False).select(pondra.len()).item() == 2 \
        and con.read_csv(path, separator=";", has_header=False).columns == con.read_csv(path, delim=";", header=False).columns
    return checks


# ---------------------------------------------------------------- 8. keep and maintain_order: taken or refused

def keeps(con):
    """Polars' `unique(keep=…)`, `maintain_order` and `group_by(maintain_order=…)`: taken where a frame
    has a row order (it is sorted), refused by name where it has none, and never ignored."""
    o = con.table("orders")

    def refused(f):
        try:
            f()
        except ValueError as e:
            return str(e)
        return None

    unsorted = "a frame has no row order until it is sorted"
    checks = {
        "unique(keep='first') on an unsorted frame: refused, saying why": refused(lambda: o.unique("user", keep="first")) == f"unique(keep='first'): {unsorted} (sort it first, or keep='any')",
        "unique(keep='last') on an unsorted frame: refused, saying why": refused(lambda: o.unique("user", keep="last")) == f"unique(keep='last'): {unsorted} (sort it first, or keep='any')",
        "unique(keep='x'): refused by name": refused(lambda: o.unique("user", keep="x")) == "unique(keep='x'): any, first, last or none",
        "unique(maintain_order=True) on an unsorted frame: refused": refused(lambda: o.unique("user", maintain_order=True)) == f"unique(maintain_order=True): {unsorted} (sort it first)",
        "group_by(maintain_order=True): refused by name": refused(lambda: o.group_by("user", maintain_order=True))
            == "group_by(maintain_order=True): groups come in no particular order here; sort the result by its keys (.sort(...))",
        "group_by(maintain_order=False): as it always was": o.group_by("user", maintain_order=False).len().select(pondra.len()).item() == 40,
        # (is_in's frame goes inside an expression, which binds no $name: one with parameters is refused, as JavaScript's isIn)
        "is_in(a frame with parameters): refused by name": refused(lambda: pondra.col("user").is_in(con.sql("SELECT $n AS v", n=2)))
            == "is_in takes a frame without parameters: its SQL goes inside an expression, which carries none",
    }
    # (keep='any' with maintain_order on a sorted frame has no Polars answer to compare with: one row per user,
    # the first of each in the sort, in the sort's order)
    first_id = {}
    for r in o.select("id", "user").sort("id").rows():
        first_id.setdefault(r["user"], r["id"])
    got = o.sort(["user", "id"]).select("id", "user").unique("user", maintain_order=True).rows()
    checks["unique(maintain_order=True) on a sorted frame: one row per value, the first in the sort"] = [r["id"] for r in got] == [first_id[u] for u in sorted(first_id)]
    return checks


def literals(con):
    """A Python value as SQL, as a frame's `lit` and as a `$name` parameter (ADR-023): an aware datetime keeps its offset,
    bytes, numpy scalars and arrays, enums, UUIDs, paths, times and NULL-like pandas values are what they stand for, and
    a value with no SQL form is refused by name."""
    import enum, pathlib

    class E(str, enum.Enum):
        A = "x"

    con.sql("CREATE TABLE lit_at (id INT, at TIMESTAMPTZ)")
    con.sql("INSERT INTO lit_at VALUES (1, TIMESTAMPTZ '2024-01-01 07:00:00+00'), (2, TIMESTAMPTZ '2024-01-01 10:00:00+00'), "
            "(3, TIMESTAMPTZ '2024-01-01 12:00:00+00')")
    at = dt.datetime(2024, 1, 1, 12, tzinfo=dt.timezone(dt.timedelta(hours=5)))  # the same instant as id 3
    t = con.table("lit_at")
    checks = {
        "an aware datetime, as a literal, is the instant it names (its offset kept): equal": [r["id"] for r in t.filter(col("at") == at).sort("id").rows()] == [1],
        "an aware datetime, as a literal: later than": [r["id"] for r in t.filter(col("at") > at).sort("id").rows()] == [2, 3],
        "is_in a list with pandas' NA or NaT, which are NULL: the rows found": [[r["id"] for r in t.filter(col("id").is_in([1, v])).rows()] for v in (pd.NA, pd.NaT)] == [[1], [1]],
        "negated is_in such a list: the rows not found": [[r["id"] for r in t.filter(~col("id").is_in([1, v])).sort("id").rows()] for v in (pd.NA, pd.NaT)] == [[2, 3], [2, 3]],
    }
    cases = [
        (bytearray(b"\0\xff"), b"\0\xff"), (memoryview(b"\0\xff"), b"\0\xff"),
        (np.array([1.5, 2.5]), [1.5, 2.5]), (np.float64(1.5), 1.5),
        (E.A, "x"), (uuid.UUID(int=1), str(uuid.UUID(int=1))), (pathlib.PurePosixPath("a/b"), "a/b"),
        (dt.time(3, 4, 5), dt.time(3, 4, 5)), (pd.NaT, None), (pd.NA, None),
        ([dt.date(2024, 1, 1), None], [dt.date(2024, 1, 1), None]),
    ]
    for v, want in cases:
        name = type(v).__name__
        checks[f"{name} as a literal: {want!r}"] = con.sql("SELECT 1 AS one").select(lit(v).alias("v")).item() == want
        checks[f"{name} as a parameter: {want!r}"] = con.sql("SELECT $v AS v", v=v).item() == want
    from pondra.client import _cell_condition
    checks["rows_behind's cell: pandas' NA and NaT are IS NULL"] = [_cell_condition("d", v) for v in (pd.NaT, pd.NA, 1)] == [_cell_condition("d", None)] * 2 + [_cell_condition("d", 1)]
    for v in ({"a": 1}, {1}, object()):
        name = type(v).__name__
        msg = f"{name} isn't a SQL value here"
        checks[f"{name} as a literal: refused by name"] = _refused(lambda: con.sql("SELECT 1 AS one").select(lit(v).alias("v")).item(), TypeError, msg)
        checks[f"{name} as a parameter: refused by name"] = _refused(lambda: con.sql("SELECT $v AS v", v=v).item(), TypeError, msg)
    con.sql("DROP TABLE lit_at")
    return checks


def _refused(f, kind, text):
    """Does `f` raise `kind` with a message starting with `text`?"""
    try:
        f()
    except kind as e:
        return str(e).startswith(text)
    return False


def _made_again(con, name):
    """Is `name` a materialized view? Making another under its name says it exists already; a
    stored view of that name is refused as one ("is a (stored) view")."""
    try:
        con.sql(f"CREATE MATERIALIZED VIEW {name} AS SELECT id FROM orders")
    except RuntimeError as e:
        return "already exists" in str(e)
    raise AssertionError(f"there was no view {name}")


def coalesce_(*xs):
    return pondra.coalesce(*xs)


def addresses(con):
    """An address (INET) read into Python is its text, as every other answer gives it, not the 17 bytes Arrow carries it in; a
    table asked for as Arrow keeps the type, so it goes back into the lake as an INET."""
    from pondra import dbapi
    con.sql("CREATE TABLE hosts (id INT, ip INET)")
    con.sql("INSERT INTO hosts VALUES (1, '10.0.0.1'), (2, '::ffff:1.2.3.4'), (3, NULL), (4, '2001:db8::1')")
    want, hosts = ["10.0.0.1", "::ffff:1.2.3.4", None, "2001:db8::1"], con.table("hosts").sort("id")
    sent = hosts.to_arrow()
    con.sql("CREATE TABLE hosts_back AS SELECT * FROM sent")
    cursor = dbapi.connect(con.url, con.owner).cursor()
    cursor.execute("SELECT ip FROM hosts ORDER BY id")
    checks = {
        "an address is its text in rows()": [r["ip"] for r in hosts.rows()] == want,
        "an address is its text in item()": con.sql("SELECT ip FROM hosts WHERE id = 1").item() == want[0],
        "an address is its text in to_pandas()": [None if pd.isna(v) else v for v in hosts.to_pandas()["ip"]] == want,
        "an address is its text in to_polars()": hosts.to_polars()["ip"].to_list() == want,
        "an address is its text in a cursor's rows": [ip for ip, in cursor.fetchall()] == want,
        "addresses in a list, a struct and a map are their text too": con.sql(
            "SELECT array_agg(ip ORDER BY id) AS all_of, {'a': min(ip), 'n': 1} AS one, MAP {'x': min(ip)} AS named FROM hosts").rows()
            == [{"all_of": want, "one": {"a": want[0], "n": 1}, "named": {"x": want[0]}}],
        "an address's column, sent back as Arrow, is an INET": [r["column_type"] for r in con.sql("DESCRIBE hosts_back").rows()] == ["integer", "inet"],
        "fill_null of a text leaves an address's column": hosts.fill_null("none").rows()[2] == {"id": 3, "ip": None},
    }
    con.sql("DROP TABLE hosts_back")
    con.sql("DROP TABLE hosts")
    return checks


def appends(con):
    """Rows as Python has them go in by `append` and come back the same: what JSON has no spelling for too (a date, a decimal,
    bytes, NaN), in a list and a struct as well."""
    hour = dt.timezone(dt.timedelta(hours=2))
    types = "d DATE, t TIMESTAMP, z TIMESTAMPTZ, h TIME, n DECIMAL(9, 2), u UUID, b BYTEA, i INTERVAL, a INET, f DOUBLE, l DATE[], s STRUCT(x DECIMAL(9, 2), y DOUBLE)"
    row = {"d": dt.date(2024, 1, 2), "t": dt.datetime(2024, 1, 2, 3, 4, 5, 6), "z": dt.datetime(2024, 1, 2, 3, 4, tzinfo=hour), "h": dt.time(3, 4, 5, 6),
           "n": decimal.Decimal("1.50"), "u": uuid.UUID(int=7), "b": b"\x01\xff", "i": dt.timedelta(days=1, microseconds=5), "a": ipaddress.ip_address("::1"),
           "f": math.inf, "l": [dt.date(2024, 1, 2), None], "s": {"x": decimal.Decimal("2.50"), "y": -math.inf}}
    want = {**row, "u": str(row["u"]), "a": "::1"}
    con.sql(f"CREATE TABLE appended ({types})")
    con.append("appended", [row, {"f": math.nan}, {"d": None, "f": np.float64(0.5)}, {"f": np.float32("nan")}])
    del want["i"]
    rows = con.sql("SELECT * EXCLUDE (i), i = INTERVAL '1 day 5 microseconds' AS i FROM appended").rows()
    first = next(r for r in rows if r["d"])
    checks = {f"appended and read back: {k}": first[k] == v for k, v in {**want, "i": True}.items()}
    checks["NaN and a NumPy number too"] = sorted(str(r["f"]) for r in rows if not r["d"]) == ["0.5", "nan", "nan"]
    con.append("appended", con.sql("SELECT * EXCLUDE (i) FROM appended").rows())
    checks["a table's rows() go in as they came"] = con.sql("SELECT count(*) AS n, count(DISTINCT z) AS z, count(DISTINCT f) AS f FROM appended").rows() == [{"n": 8, "z": 1, "f": 3}]
    try:
        con.append("appended", [{"d": object()}])
        checks["a value no row can hold is refused by its type"] = False
    except TypeError as e:
        checks["a value no row can hold is refused by its type"] = "(object)" in str(e)
    return checks


def values():
    """An answer's values made by the client itself (`pondra.columns`) are pyarrow's own: tables of random types, nested ones too, with NULLs, read from a
    stream's bytes, from memory (as the node in this process hands them) and from a pyarrow Table; what it doesn't know is read by pyarrow."""
    from pondra.columns import Answer, Span
    from pondra.memory import exported
    r, epoch, day = random.Random(3), dt.datetime(1970, 1, 1), 86400
    texts = ["", "a", "a text longer than twelve", "žluťoučký kůň", "日本語のテキスト長い長い", "🙂"]
    whole = lambda bits, signed=True: lambda: r.randint(-2 ** (bits - 1), 2 ** (bits - 1) - 1) if signed else r.randint(0, 2 ** bits - 1)
    some = lambda: epoch + dt.timedelta(r.randint(-700_000, 2_900_000), r.randint(0, day - 1), r.randint(0, 999_999))
    exact = decimal.Context(prec=80)
    zone = lambda name: (pa.timestamp("us", name), lambda: some().replace(year=r.randint(1950, 2100), day=9, tzinfo=dt.timezone.utc))
    leaves = [(pa.int8(), whole(8)), (pa.uint16(), whole(16, False)), (pa.int32(), whole(32)), (pa.int64(), whole(64)), (pa.uint64(), whole(64, False)),
              (pa.float32(), lambda: r.choice([0.0, 1.5, -2.25])), (pa.float64(), r.random), (pa.bool_(), lambda: r.random() < 0.5), (pa.null(), lambda: None),
              (pa.string(), lambda: r.choice(texts)), (pa.large_string(), lambda: r.choice(texts)), (pa.string_view(), lambda: r.choice(texts)),
              (pa.binary(), lambda: r.randbytes(r.randint(0, 20))), (pa.binary_view(), lambda: r.randbytes(r.randint(0, 20))), (pa.binary(7), lambda: r.randbytes(7)),
              (pa.dictionary(pa.int32(), pa.string()), lambda: r.choice(texts)), (pa.date32(), lambda: some().date()), (pa.timestamp("us"), some),
              (pa.timestamp("ms"), lambda: some().replace(microsecond=1000)), *map(zone, ("UTC", "+05:30", "America/New_York", "Australia/Lord_Howe")),
              (pa.time64("us"), lambda: some().time()), (pa.duration("us"), lambda: some() - epoch), (pa.month_day_nano_interval(), lambda: pa.MonthDayNano([r.randint(0, 1), 3, 5000])),
              (pa.decimal128(38, 5), lambda: decimal.Decimal(whole(100)()).scaleb(-5, exact)), (pa.decimal256(70, 9), lambda: decimal.Decimal(whole(200)()).scaleb(-9, exact))]

    def kind(depth=0):
        if depth == 3 or r.random() < 0.65:
            return r.choice(leaves)
        (t, make), (t2, make2) = kind(depth + 1), kind(depth + 1)
        return r.choice([(pa.list_(t), lambda: [there(make) for _ in range(r.randint(0, 4))]), (pa.list_(t, 3), lambda: [there(make) for _ in range(3)]),
                         (pa.struct([("a", t), ("b", t2)]), lambda: {"a": there(make), "b": there(make2)}),
                         (pa.map_(pa.string(), t), lambda: {r.choice(texts): there(make) for _ in range(3)})])

    def there(make):
        return None if r.random() < 0.2 else make()

    def ours(v, t):  # (pyarrow's value where the client's own is of another kind)
        if v is None:
            return None
        if pa.types.is_map(t):
            return {k: ours(x, t.item_type) for k, x in v}
        if pa.types.is_struct(t):
            return {f.name: ours(v[f.name], f.type) for f in t}
        if isinstance(v, list):
            return [ours(x, t.value_type) for x in v]
        return (Span(*v) if v.months else dt.timedelta(v.days, 0, v.nanoseconds // 1000)) if isinstance(v, pa.MonthDayNano) else v

    def said(v):  # (its type and digits too, which `==` passes over; a time's zone as its hours, whoever names it)
        return [said(x) for x in v] if isinstance(v, list) else {k: said(x) for k, x in v.items()} if isinstance(v, dict) else str(v) if isinstance(v, dt.datetime) else repr(v)

    def stream(t, **options):
        out = pa.BufferOutputStream()
        with pa.ipc.new_stream(out, t.schema, options=pa.ipc.IpcWriteOptions(**options)) as w:
            w.write_table(t)
        return out.getvalue().to_pybytes()
    wrong, checks = [], {}
    for i in range(120):
        n, kinds = 1200 if i % 20 == 0 else r.choice([0, 1, 8, 9, 100]), [kind() for _ in range(r.randint(1, 4))]
        fields = pa.schema([(f"c{k}", t) for k, (t, _) in enumerate(kinds)])
        whole_ = pa.RecordBatch.from_arrays([pa.array([there(make) for _ in range(n)], t) for t, make in kinds], schema=fields)
        t = pa.Table.from_batches([whole_, whole_.slice(n // 3), whole_.slice(n // 2, n // 5)])
        want = [{f.name: ours(row[f.name], f.type) for f in fields} for row in t.to_pylist()]
        for how, a in (("stream", Answer(stream(t))), ("memory", Answer(batches=exported(t))), ("table", Answer(table=t))):
            got = a.dicts()
            if got != want or len(a) != len(want) or said(got) != said(want):
                wrong.append(f"{how}: {fields}")
    checks["120 tables of random types are read as pyarrow reads them: a stream, memory, a table"] = wrong[:2] or True
    union = pa.UnionArray.from_dense(pa.array([0, 1], pa.int8()), pa.array([0, 0], pa.int32()), [pa.array([1]), pa.array(["x"])])
    checks["a type the client doesn't know is pyarrow's to read"] = Answer(stream(pa.table({"u": union, "n": [1, 2]}))).dicts() == [{"u": 1, "n": 1}, {"u": "x", "n": 2}]
    checks["and so is a compressed stream"] = Answer(stream(pa.table({"n": [1, 2]}), compression="zstd")).dicts() == [{"n": 1}, {"n": 2}]
    from pondra.client import _param
    months = [Span(14, 3, 5_500), pa.scalar((14, 3, 5_500), pa.month_day_nano_interval()).as_py()]
    checks["an interval with months that an answer gave is a value to send, pyarrow's too"] = _param(months) == [{"sql": "INTERVAL '14 months 3 days 5.5 microseconds'"}] * 2
    both = Answer(batches=exported(pa.table({"n": [1, 2]})))
    checks["an answer read as rows, then as a table, then as rows again"] = [both.dicts(), both.table().to_pylist(), both.dicts()] == [[{"n": 1}, {"n": 2}]] * 3
    two = Answer(table=pa.Table.from_arrays([pa.array([1]), pa.array([2])], ["x", "x"]))
    checks["two columns of one name: the last in a dict, both in a tuple"] = (two.dicts(), list(two.tuples())) == ([{"x": 2}], [(1, 2)])
    try:
        Answer(table=pa.table({"d": pa.array([2**31 - 1], pa.int32()).cast(pa.date32())})).dicts()
        checks["a year Python has no date for is refused"] = False
    except (OverflowError, ValueError):
        checks["a year Python has no date for is refused"] = True
    return checks


def streams(con):
    """Arrow's PyCapsule interface, both ways: another library takes a frame (or a script's last answer) as Arrow data, and rows come
    from whatever gives such a stream."""
    class Theirs:  # (another library's relation)
        def __arrow_c_stream__(self, requested_schema=None):
            return pa.table({"id": [4, 5]}).__arrow_c_stream__(requested_schema)
    con.sql("CREATE TABLE streamed (id BIGINT)")
    mine, theirs, taken = con.table("streamed").sort("id"), Theirs(), lambda: [r["id"] for r in con.table("streamed").sort("id").rows()]
    con.append("streamed", pa.RecordBatchReader.from_batches(pa.schema([("id", pa.int64())]), [pa.record_batch({"id": [i]}) for i in (1, 2, 3)]))
    checks = {
        "append takes a reader of batches": taken() == [1, 2, 3],
        "pyarrow and Polars take a frame": pa.table(mine).equals(mine.to_arrow()) and pl.DataFrame(mine)["id"].to_list() == [1, 2, 3],
        "a script's last answer too": pa.table(con.sql("SELECT 1 AS a; SELECT 2 AS b")).to_pylist() == [{"b": 2}],
        "from_arrow takes another library's stream": con.from_arrow(theirs).sort("id").rows() == [{"id": 4}, {"id": 5}],
        "SQL names it, each time it runs": [con.sql("SELECT sum(id) AS n FROM theirs").item() for _ in range(2)] == [9, 9],
    }
    con.append("streamed", theirs)
    checks["append takes it"] = taken() == [1, 2, 3, 4, 5]
    con.sql("DROP TABLE streamed")
    many = con.sql("SELECT i FROM generate_series(1, 300000) g(i)")
    with many.to_arrow_reader() as batches:
        first = next(batches)
        checks["a frame is read a batch at a time"] = 0 < first.num_rows < 300_000 and first.num_rows + sum(b.num_rows for b in batches) == 300_000
    late = con.sql("SELECT 10 / (990000 - i) AS q FROM generate_series(1, 1000000) g(i)")  # (its first rows are sent before the row that can't be)

    def why(read):
        try:
            return read() and None
        except pondra.PondraError as e:
            return e.sqlstate, "Divide by zero" in str(e)
    for name, read in {"rows": late.rows, "a table": late.to_arrow}.items():
        checks[f"a query that fails after its first rows says why: {name}"] = why(read) == ("22012", True)
    try:
        said = late.to_arrow_reader().read_all() and ""
    except OSError as e:  # (a stream of Arrow data tells an error by its text alone)
        said = str(e)
    checks["a query that fails after its first rows says why: a reader"] = "Divide by zero" in said
    here = pondra.connect(":memory:")
    fails = "SELECT 10 / (990000 - i) AS q FROM generate_series(1, 1000000) g(i)"
    for form in ("json", "csv", "arrow"):
        checks[f"in this process too: {form}"] = why(lambda: here._post(fails, format=form)) == ("22012", True)
    left = here.sql("SELECT i FROM generate_series(1, 10000000) g(i)").to_arrow_reader()
    with here.sql("SELECT i FROM generate_series(1, 10000000) g(i)").to_arrow_reader() as batches:
        next(batches)
    at = time.time()
    here.close()
    checks["a reader left open holds up no close()"] = time.time() - at < 10

    def rest():
        try:
            return sum(b.num_rows for b in left)
        except Exception as e:
            return str(e)
    checks["and never ends as if it were whole"] = "closed before its end" in str(rest())
    from pondra.spark import SparkSession
    each = SparkSession(con).sql("SELECT i AS id, 'n' || i AS s FROM generate_series(1, 300000) g(i)")
    checks["PySpark's toLocalIterator gives collect()'s rows"] = sorted(each.toLocalIterator(prefetchPartitions=True)) == sorted(each.collect())
    named = type("Named", (pd.DataFrame,), {})({"id": [6]}, index=["x"])
    checks["a subclass of a pandas DataFrame gives no index"] = con.from_arrow(named).rows() == [{"id": 6}]
    return checks


def main():
    import frame_verbs  # (tools/frame_verbs.py: both frame files' generated verbs match the spec, or this stops here)
    frame_verbs.check_or_exit()
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="")
    ap.add_argument("--port", type=int, default=8830)
    A = ap.parse_args()
    tmp = tempfile.mkdtemp(prefix="pondra-frames-")
    con = pondra.local(os.path.join(tmp, "lake"), port=A.port)
    try:
        d = data()
        for name, t in d.items():
            cols = ", ".join(f'"{f.name}" {({"int64": "BIGINT", "string": "VARCHAR", "double": "DOUBLE", "timestamp[us]": "TIMESTAMP", "date32[day]": "DATE"})[str(f.type)]}' for f in t.schema)
            con.sql(f"CREATE TABLE {name} ({cols})")
            con.append(name, t)
        con.sql("CREATE TABLE big AS SELECT value AS v FROM generate_series(0, 99999) ORDER BY random()")
        ours = {k: con.table(k) for k in d}
        theirs = {k: pl.from_arrow(v).lazy() for k, v in d.items()}
        results, only = {}, set(filter(None, A.only.split(",")))
        for name, (f, g, ordered) in pipelines().items():
            if only and name not in only:
                continue
            try:
                ok, why = compare(f(con, ours["orders"], ours["users"], ours["quotes"]).collect(), g(theirs["orders"], theirs["users"], theirs["quotes"]).collect().to_arrow(), ordered)
            except Exception as e:  # noqa: BLE001 (reported, not fatal)
                ok, why = False, f"{type(e).__name__}: {str(e)[:400]}"
            results[name] = ok
            print(json.dumps({"pipeline": name, "equal": ok, **({"why": why} if why else {})}), flush=True)
        ways, want = every_way(con, tmp)
        print(json.dumps({"one question, every way": ways, "answer": want}, default=str), flush=True)
        kept = sorts(con)
        print(json.dumps({"sorts": kept}), flush=True)
        wrote = writes(con)
        print(json.dumps({"writes": wrote}), flush=True)
        named = names(con)
        print(json.dumps({"names": named}, ensure_ascii=False), flush=True)
        filed = files(con, tmp)
        print(json.dumps({"files": filed}, ensure_ascii=False), flush=True)
        fixed = found(con, tmp)
        print(json.dumps({"found": fixed}, ensure_ascii=False), flush=True)
        held = keeps(con)
        print(json.dumps({"keeps": held}, ensure_ascii=False), flush=True)
        kept.update(fixed)
        kept.update(wrote)
        kept.update(named)
        kept.update(filed)
        kept.update(held)
        valued = literals(con)
        print(json.dumps({"literals": valued}), flush=True)
        kept.update(valued)
        shown = addresses(con)
        print(json.dumps({"addresses": shown}), flush=True)
        kept.update(shown)
        added = appends(con)
        print(json.dumps({"appends": added}), flush=True)
        kept.update(added)
        made = values()
        print(json.dumps({"values": made}), flush=True)
        kept.update(made)
        from pondra.spark import SparkSession
        os.makedirs(os.path.join(tmp, "openings"))
        opens = spark_openings.openings(SparkSession, os.path.join(tmp, "opened"))
        opened = {name: opens.get(name) == want or [opens.get(name), want] for name, want in spark_openings.WANT.items()}
        opened.update(spark_openings.places(SparkSession, os.path.join(tmp, "openings")))
        print(json.dumps({"openings": opened}, ensure_ascii=False), flush=True)
        kept.update((name, right is True) for name, right in opened.items())
        given = streams(con)
        print(json.dumps({"streams": given}), flush=True)
        kept.update(given)
        if not only:  # (PySpark's own examples, on a node of their own; its ratchet is in spark_golden/baseline.json)
            golden = subprocess.run([sys.executable, os.path.join(HERE, "spark_golden", "check.py"), "--port", str(A.port + 10)])
            kept["pyspark's docstring examples (spark_golden/check.py)"] = golden.returncode == 0
            golden = subprocess.run([sys.executable, os.path.join(HERE, "spark_golden", "check_sql.py"), "--port", str(A.port + 20)])
            kept["Spark SQL's function examples through spark.sql (spark_golden/check_sql.py)"] = golden.returncode == 0
            stated = subprocess.run([sys.executable, os.path.join(HERE, "statements_check.py"), "--bin", os.environ["PONDRA_BIN"], "--port", str(A.port + 30)])
            kept["a method for each statement (statements_check.py)"] = stated.returncode == 0
        ok = all(results.values()) and all(v is True for v in ways.values()) and all(kept.values())
        print(json.dumps({"pipelines_equal": sum(results.values()), "pipelines": len(results), "ways_equal": sum(v is True for v in ways.values()), "ways": len(ways), "ok": ok}))
        sys.exit(0 if ok else 1)
    finally:
        con.close()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
