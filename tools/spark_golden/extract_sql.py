#!/usr/bin/env python3
"""Writes sql_examples.json: Spark SQL's own function examples and Spark's answers, for check_sql.py to run through
pondra.spark's `spark.sql`.

  python3 tools/spark_golden/extract_sql.py [--out tools/spark_golden/sql_examples.json]

Runs in a Python that has PySpark 4.0.1 and a Java (pip install pyspark==4.0.1); CI never runs it. Each of Spark's
built-in functions (SHOW SYSTEM FUNCTIONS) is one unit, its examples the `> SELECT …;` lines of its DESCRIBE FUNCTION
EXTENDED text. Each example runs in PySpark here (session zone UTC, the process in UTC), and its answer is kept as
check_sql.py's `plain` writes a value: Spark's rows, its columns' types, or the error it raises. An example is
`skip`ped, with a reason, when its answer isn't a value to compare (a random one, the clock, the machine). Apache-2.0
(see NOTICE next to this file).
"""
import argparse, json, os, re, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from check_sql import plain  # noqa: E402  (one way to write a value, both sides)

VERSION = "4.0.1"
# Functions whose answer is not a value to compare: random, the clock, the machine or session, Java's methods.
SKIP_FUNCTIONS = {
    "rand": "random", "randn": "random", "random": "random", "uuid": "random", "shuffle": "random", "uniform": "random",
    "randstr": "random", "current_date": "the clock", "current_timestamp": "the clock", "now": "the clock",
    "curdate": "the clock", "localtimestamp": "the clock", "current_time": "the clock",
    "current_timezone": "the session", "current_user": "the session", "user": "the session", "session_user": "the session",
    "current_database": "the session", "current_schema": "the session", "current_catalog": "the session",
    "version": "the build", "input_file_name": "the file read", "input_file_block_start": "the file read",
    "input_file_block_length": "the file read", "monotonically_increasing_id": "Spark's partitions",
    "spark_partition_id": "Spark's partitions", "reflect": "Java's methods", "java_method": "Java's methods",
    "try_reflect": "Java's methods",
}
CLOCK = re.compile(r"\b(current_date|current_timestamp|now|curdate|localtimestamp|current_time|rand|randn|random|uuid)\s*\(|"
                   r"\bunix_timestamp\s*\(\s*\)|\bCURRENT_(DATE|TIMESTAMP)\b(?!\s*\()", re.I)


def examples(text):
    """The `> …;` statements of a function's extended usage, each joined into one line."""
    out, cur = [], None
    section = text.split("Examples:", 1)[1] if "Examples:" in text else ""
    for line in section.splitlines():
        s = line.strip()
        if cur is not None:
            cur += " " + s  # (a statement on more than one line)
        elif s.startswith("> "):
            cur = s[2:]
        else:
            continue  # (an answer, as the docs print it: the answer kept is the one Spark gives here)
        if cur.endswith(";"):
            out.append(cur[:-1].strip())
            cur = None
    return out


def tick(name):
    """A column's name in backticks, as Spark SQL quotes one."""
    return "`" + name.replace("`", "``") + "`"


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default=os.path.join(HERE, "sql_examples.json"))
    A = ap.parse_args()
    os.environ["TZ"] = "UTC"
    time.tzset()
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    units = []
    for name in sorted(r[0] for r in spark.sql("SHOW SYSTEM FUNCTIONS").collect()):
        text = "\n".join(r[0] for r in spark.sql(f"DESCRIBE FUNCTION EXTENDED `{name}`").collect())
        found = []
        for i, sql in enumerate(examples(text)):
            ex = {"n": i, "sql": sql}
            why = SKIP_FUNCTIONS.get(name)
            if why is None and CLOCK.search(sql):
                why = "the clock or a random value"
            if why is None and not re.match(r"(?is)\s*(SELECT|WITH|VALUES|FROM)\b", sql):
                why = "not a query (a SET or a statement)"
            if why:
                ex["skip"] = why
            else:
                try:
                    df = spark.sql(sql)
                    types = [f.dataType.simpleString() for f in df.schema.fields]
                    if any(re.search(r"interval|\btime\b", t) for t in types):  # (PySpark collects no interval: its text, as Spark casts it)
                        ex["text_sql"] = "SELECT " + ", ".join(f"CAST({tick(c)} AS STRING) AS {tick(c)}" for c in df.columns) + f" FROM ({sql}) AS t"
                        df = spark.sql(ex["text_sql"])
                    ex["rows"] = [[plain(v) for v in r] for r in df.collect()]
                    ex["types"] = types
                    again = spark.sql(ex.get("text_sql", sql)).collect()  # (run again, parsed anew: a random answer, such as AES's IV)
                    if [[plain(v) for v in r] for r in again] != ex["rows"]:
                        ex = {"n": i, "sql": sql, "skip": "its answer changes from run to run"}
                except Exception as e:  # (Spark's answer is an error: its class, as Spark names it)
                    m = re.match(r"\[([A-Z_.]+)\]", str(e))
                    ex["error"] = m.group(1) if m else type(e).__name__
                    if re.match(r"AVRO|PROTOBUF", ex["error"]) or "protobuf" in sql:
                        ex = {"n": i, "sql": sql, "skip": "needs Spark's Avro or Protobuf module and its files"}
            found.append(ex)
        if found:
            units.append({"function": name, "examples": found})
    spark.stop()
    with open(A.out, "w", encoding="utf-8") as f:
        json.dump({"about": "Spark SQL's function examples (DESCRIBE FUNCTION EXTENDED) and Spark's answers, for tools/spark_golden/check_sql.py",
                   "from": f"Apache Spark {VERSION}, run in PySpark {VERSION} (session zone UTC)", "license": "Apache-2.0 (see NOTICE)",
                   "units": units}, f, indent=1, ensure_ascii=False)
        f.write("\n")
    n = sum(len(u["examples"]) for u in units)
    print(json.dumps({"functions": len(units), "examples": n, "skipped": sum(1 for u in units for e in u["examples"] if "skip" in e)}))


if __name__ == "__main__":
    main()
