# ADR-225: A Spark session opens the usual way

**Status:** built, 2026-12-27, for 0.92.

## The gap

A job moves to `pondra.spark` by its imports, and then the first statement it runs opens a session. Tried with the ways jobs open one,
five of them broke (`enableHiveSupport()`, `builder.create()`, `spark.sparkContext.setLogLevel(…)`, `newSession()`, `with … as spark`) and
two went wrong in silence: `config(map=…)` was dropped, and no setting of the builder reached `spark.conf`, so a session's time zone given
there wasn't used. With no place named the lake was `./lake`, where `pondra.connect()` with nothing is in memory.

## What it does

- **Spark's own way, unchanged.** The builder's names are PySpark 4's, its settings are the session's, and an open session takes those a
  later `getOrCreate()` gives. A setting the node's answers don't follow is refused there as by `spark.conf.set`, before a node starts.
- **No place is a lake in memory**, one rule with `connect()`. A place is `remote(…)`, else `spark.pondra.lake`, else Spark's own
  `spark.sql.warehouse.dir`, which names a folder or a bucket (`file:` and `s3a:` as Hadoop writes them). A warehouse at `hdfs:` or `dbfs:`
  is refused: in memory instead, its tables would be lost in silence.
- **What would be lost is said, once:** the first table made in a session that is in memory by default prints one line on stderr with how
  to keep it. `:memory:` asked for by name prints nothing. A `getOrCreate()` that names another place than the open session's warns.
- **`newSession()` is another connection to the same node**, so its settings and temporary views are its own; global views are shared, as an
  application's are. Stopping a
  session stops those made from it, as in Spark; stopping one of those ends it alone, which in Spark ends the application.
- **`spark.sparkContext`** answers what jobs ask beside RDDs. `parallelize`, `textFile`, `broadcast` and the like raise
  `NotImplementedError` with what to write instead.
- **`SparkSession("lake")`** is a shortcut of ours for who wants it, after the usual way in the docs. `SparkSession(db)` stays.

## What changes for a job

One that relied on `./lake` names it now: `.config("spark.sql.warehouse.dir", "lake")`. The folder and its tables are as they were.

## Checked

- `tools/spark_openings.py`: the openings written once, with PySpark 4.0.1's answers and ours alike; ours in `frames_check.py`, with where
  the lake is and what is said. `inprocess_check.py`: two sessions on one node in this process (invariant 694).
