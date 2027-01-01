#!/usr/bin/env python3
"""The usual ways a job opens a Spark session (ADR-225): `openings(SparkSession)` is written once and answers WANT with
PySpark's own session and with pondra.spark's. `frames_check.py` runs it with ours, and `places()`, what is Pondra's own:
where the lake is, what is said of it, and the shortcuts.

  /path/with/pyspark/bin/python tools/spark_openings.py      (PySpark's own answers against WANT; needs Java)
"""
import contextlib, io, json, os, shutil, sys, tempfile, threading, warnings

HERE = os.path.dirname(os.path.abspath(__file__))

WANT = {
    "the builder's chain": ["nightly", "4", "yes", "true", 3],
    "the context's names": ["nightly", "local[1]", True, True, True],
    "a log level that isn't one": "refused",
    "getOrCreate() gives the open session, with the new settings": [True, "later"],
    "a new session: the same tables, its own views and settings": [3, "refused", "UTC", "Asia/Tokyo"],
    "a global view, from another session": 4,
    "stop() ends the sessions made from it": "refused",
    "with … as spark, then stopped": [2, None],
}


def refused(call):
    """What a call gives, or "refused"."""
    try:
        return call()
    except Exception:  # noqa: BLE001 (PySpark's, py4j's or ours: that it is refused is the answer)
        return "refused"


def openings(Session, place):
    """Each opening's answer. `place` is a new folder's path, for Spark's warehouse."""
    out = {}
    spark = (Session.builder.appName("nightly").master("local[1]").config("spark.sql.shuffle.partitions", 4)
             .config("spark.sql.warehouse.dir", place).config("spark.sql.session.timeZone", "UTC")
             .config(map={"spark.job.first": "yes", "spark.job.second": True, "spark.ui.enabled": "false"}).enableHiveSupport().getOrCreate())
    spark.range(3).write.mode("overwrite").saveAsTable("opened")
    out["the builder's chain"] = [spark.conf.get("spark.app.name"), spark.conf.get("spark.sql.shuffle.partitions"),
                                  spark.conf.get("spark.job.first"), spark.conf.get("spark.job.second"), spark.table("opened").count()]
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    out["the context's names"] = [sc.appName, sc.master, isinstance(sc.applicationId, str), sc.defaultParallelism >= 1, sc.version == spark.version]
    out["a log level that isn't one"] = refused(lambda: sc.setLogLevel("LOUD"))
    again = Session.builder.config("spark.job.first", "later").getOrCreate()
    out["getOrCreate() gives the open session, with the new settings"] = [again is spark, spark.conf.get("spark.job.first")]
    spark.range(2).createOrReplaceTempView("mine")
    spark.range(4).createOrReplaceGlobalTempView("everyones")
    other = spark.newSession()
    other.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
    out["a new session: the same tables, its own views and settings"] = [
        other.table("opened").count(), refused(lambda: other.table("mine").count()),
        spark.conf.get("spark.sql.session.timeZone"), other.conf.get("spark.sql.session.timeZone")]
    out["a global view, from another session"] = other.sql("SELECT * FROM global_temp.everyones").count()
    spark.sql("DROP TABLE opened")
    spark.stop()
    out["stop() ends the sessions made from it"] = refused(lambda: other.range(1).count())
    with Session.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate() as spark:
        rows = spark.range(2).count()
    out["with … as spark, then stopped"] = [rows, Session.getActiveSession()]
    return out


def places(Session, tmp):
    """What is ours: where a session's lake is, what is said of one in memory, and `SparkSession("lake")`."""
    out, here = {}, os.getcwd()
    os.chdir(tmp)

    def said(call):
        """What a call prints beside its answer, and warns."""
        err = io.StringIO()
        with contextlib.redirect_stderr(err), warnings.catch_warnings(record=True) as warned:
            warnings.simplefilter("always")
            call()
        return err.getvalue().count("in memory only"), [str(w.message) for w in warned if "Spark session is open" in str(w.message)]

    def said_of(call):
        """What a call warns."""
        with warnings.catch_warnings(record=True) as warned:
            warnings.simplefilter("always")
            call()
        return [str(w.message) for w in warned if "Spark session is open" in str(w.message)]

    def tables(spark):
        spark.range(3).write.saveAsTable("a")
        spark.sql("CREATE TABLE b (n INT)")

    try:
        spark = Session.builder.master("local[*]").getOrCreate()
        said_first = said(lambda: tables(spark))
        out["no place given: in memory, no folder made, and its first table says so once"] = said_first == (1, []) and os.listdir(".") == []
        same = said(lambda: Session.builder.config("spark.x", "1").getOrCreate())
        another = said(lambda: Session.builder.config("spark.sql.warehouse.dir", "lake").getOrCreate())
        out["another place while a session is open is said; none given isn't"] = same == (0, []) and len(another[1]) == 1 and spark.conf.get("spark.x") == "1"
        spark.stop()
        for at in ("lake", "file:" + os.path.join(tmp, "filed")):
            with Session.builder.config("spark.sql.warehouse.dir", at).getOrCreate() as spark:
                kept = said(lambda: tables(spark))
            with Session.builder.config("spark.sql.warehouse.dir", at).getOrCreate() as spark:
                out[f"spark.sql.warehouse.dir={at.split(':')[0]}: kept, and nothing said"] = kept == (0, []) and spark.table("a").count() == 3
        with Session("lake") as spark:
            out['SparkSession("lake") is a session on it, and the one in use'] = spark.table("a").count() == 3 and Session.getActiveSession() is spark
        with Session(":memory:") as spark:
            out['":memory:" asked for by name: nothing said'] = said(lambda: tables(spark)) == (0, [])
        out["a warehouse that can't be one, and a setting not followed, are refused before a node starts"] = \
            all(refused(lambda: Session.builder.config(k, v).getOrCreate()) == "refused" for k, v in
                [("spark.sql.warehouse.dir", "hdfs://nn/warehouse"), ("spark.sql.warehouse.dir", "dbfs:/warehouse"), ("spark.sql.ansi.enabled", "false")]) \
            and Session.getActiveSession() is None
        both = []
        asking = [threading.Thread(target=lambda: both.append(Session.builder.getOrCreate())) for _ in range(4)]
        for t in asking:
            t.start()
        for t in asking:
            t.join()
        out["four threads that ask at once get one session"] = len(both) == 4 and len(set(map(id, both))) == 1
        as_another = said_of(lambda: Session.builder.config("spark.pondra.token", "another's").getOrCreate())
        out["another token while a session is open is said"] = len(as_another) == 1 and "another token" in as_another[0]
        both[0].stop()
        hive = said(lambda: Session.builder.enableHiveSupport().getOrCreate())
        out["enableHiveSupport() with no place says at once that the lake is in memory"] = hive == (1, [])
        Session.getActiveSession().stop()
        with Session.builder.create() as one, Session.builder.create() as two:
            tables(one)
            out["create() makes a session of its own"] = not two.catalog.tableExists("a")
            why = ""
            try:
                one.sparkContext.parallelize([1, 2])
            except NotImplementedError as e:
                why = str(e)
            out["an RDD is refused by name"] = "sparkContext.parallelize" in why and "createDataFrame" in why
        out["the folders made are the ones named"] = sorted(os.listdir(".")) == ["filed", "lake"]
    finally:
        os.chdir(here)
    return out


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    tmp = tempfile.mkdtemp(prefix="spark-openings-")
    os.chdir(tmp)
    try:
        got = openings(SparkSession, os.path.join(tmp, "warehouse"))
    finally:
        os.chdir(HERE)
        shutil.rmtree(tmp, ignore_errors=True)
    wrong = {k: [got.get(k), v] for k, v in WANT.items() if got.get(k) != v}
    print(json.dumps({"answers": got, "not as WANT": wrong}, ensure_ascii=False))
    sys.exit(1 if wrong else 0)
