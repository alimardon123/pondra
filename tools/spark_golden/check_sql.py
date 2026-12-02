#!/usr/bin/env python3
"""Spark SQL's own function examples, run through pondra.spark's `spark.sql` on a node (no JVM): equal, refused or wrong.

  PONDRA_BIN=target/release/pondra python3 tools/spark_golden/check_sql.py [--update] [--only fn,…] [--port 8850] [-v]

sql_examples.json holds each built-in function's examples and Spark's answers (extract_sql.py runs them in PySpark).
Each example runs on its own (one whose answer is an interval, as its text: `text_sql`), and its rows are compared
as `plain` writes a value: a number's type kept (1 is not 1.0), a DECIMAL's digits and scale, a time as its ISO text,
bytes as hex; a float to a relative 1e-9; a map's entries in any order; the rows in order where the query sorts, else
as a multiset. An example is:
  equal    the rows are Spark's, or both raise;
  refused  the node raises where Spark answers (a function it lacks, or one it refuses by name);
  wrong    any other answer: other rows, or rows where Spark raises;
  skipped  extract_sql.py said why it isn't compared (in sql_examples.json).
A wrong one is known when sql_wrong.json lists it (`fn:n` -> why): it still runs, and is counted as known. A run fails
on a wrong one that isn't listed, on equal falling below sql_baseline.json's, and on more listed than its `known`: the
list only shrinks. `--update` raises equal and drops from sql_wrong.json the listed ones no longer wrong.
"""
import argparse, datetime, decimal, json, math, os, re, shutil, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURE = os.path.join(HERE, "sql_examples.json")
BASELINE = os.path.join(HERE, "sql_baseline.json")
WRONG = os.path.join(HERE, "sql_wrong.json")


def plain(v):
    """A value as JSON both sides write the same way: None, a bool, an int and text as they are; a float {"f": …} (NaN
    and infinities as text); a DECIMAL {"d": its digits and scale}; a date, a time or a timestamp {"date"/"time"/"ts":
    ISO text} (an aware one in UTC); an interval {"us": microseconds}; bytes {"b": hex}; a list as a list; a map {"map":
    [[k, v], …]}; a struct (a Row) {"struct": [[name, v], …]}."""
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return {"f": v if math.isfinite(v) else str(v)}
    if isinstance(v, decimal.Decimal):
        return {"d": str(v)}
    if isinstance(v, datetime.datetime):
        if v.tzinfo is not None:
            v = v.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        return {"ts": datetime.datetime(v.year, v.month, v.day, v.hour, v.minute, v.second, v.microsecond).isoformat()}
    if isinstance(v, datetime.date):
        return {"date": v.isoformat()}
    if isinstance(v, datetime.time):
        return {"time": v.isoformat()}
    if isinstance(v, datetime.timedelta):
        return {"us": (v.days * 86_400 + v.seconds) * 1_000_000 + v.microseconds}
    if isinstance(v, (bytes, bytearray, memoryview)):
        return {"b": bytes(v).hex()}
    if isinstance(v, dict):
        return {"map": [[plain(k), plain(x)] for k, x in v.items()]}
    if hasattr(v, "asDict") and isinstance(v, tuple):
        names = getattr(v, "__fields__", None) or [f"_{i + 1}" for i in range(len(v))]
        return {"struct": [[n, plain(x)] for n, x in zip(names, v)]}
    if isinstance(v, (list, tuple)):
        return [plain(x) for x in v]
    if type(v).__module__.startswith("numpy") and hasattr(v, "item"):
        return plain(v.item())
    return {"repr": repr(v)}


def same(a, b):
    """Two plain values alike: floats to a relative 1e-9, a map's entries in any order (as Python's dicts, which PySpark
    collects a map as), everything else exactly."""
    if isinstance(a, dict) and isinstance(b, dict) and set(a) == set(b) == {"map"}:
        x, y = (sorted(m["map"], key=json.dumps) for m in (a, b))
        return same(x, y)
    if isinstance(a, dict) and isinstance(b, dict) and set(a) == set(b) == {"f"}:
        x, y = a["f"], b["f"]
        if isinstance(x, str) or isinstance(y, str):
            return x == y
        return x == y or math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-300)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(same(a[k], b[k]) for k in a)
    return type(a) is type(b) and a == b


def sorted_rows(sql):
    """Whether a query sorts its rows: an ORDER BY outside every parenthesis and quote (else its rows are a multiset)."""
    depth, quote, i = 0, None, 0
    while i < len(sql):
        c = sql[i]
        if quote:
            quote = None if c == quote else quote
        elif c in "'\"`":
            quote = c
        elif c in "()":
            depth += 1 if c == "(" else -1
        elif depth == 0 and sql[i:i + 5].upper() == "ORDER" and re.match(r"(?i)ORDER\s+BY\b", sql[i:]) and (i == 0 or not sql[i - 1].isalnum()):
            return True
        i += 1
    return False


def judge(ex, spark):
    """(outcome, why) for one example."""
    try:
        rows = [[plain(v) for v in r] for r in spark.sql(ex.get("text_sql", ex["sql"])).collect()]  # (an interval as its text)
    except Exception as e:  # (the node raised)
        if "error" in ex:
            return "equal", None
        return "refused", f"{type(e).__name__}: {str(e).splitlines()[0][:200] if str(e) else ''}"
    if "error" in ex:
        return "wrong", f"rows {json.dumps(rows)[:160]} where Spark raises {ex['error']}"
    want = ex["rows"]
    if not sorted_rows(ex["sql"]):  # (no ORDER BY: Spark's rows in any order)
        rows, want = sorted(rows, key=json.dumps), sorted(want, key=json.dumps)
    if same(rows, want):
        return "equal", None
    return "wrong", f"rows {json.dumps(rows)[:160]} against {json.dumps(ex['rows'])[:160]}"


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--only", default="", help="comma-separated functions to run (the ratchet is not applied)")
    ap.add_argument("--update", action="store_true", help="raise sql_baseline.json's equal, and drop from sql_wrong.json what is no longer wrong")
    ap.add_argument("--port", type=int, default=8850)
    ap.add_argument("--fixture", default=FIXTURE)
    ap.add_argument("--write-known", action="store_true", help="list every wrong one in sql_wrong.json (a first fixture only)")
    ap.add_argument("-v", "--verbose", action="store_true", help="print every example's outcome")
    A = ap.parse_args()
    sys.path.insert(0, os.path.join(HERE, "..", "..", "python"))
    os.environ.setdefault("PONDRA_BIN", os.path.join(HERE, "..", "..", "target", "release", "pondra"))
    import pondra
    from pondra.spark import SparkSession
    with open(A.fixture, encoding="utf-8") as f:
        units = json.load(f)["units"]
    only = set(filter(None, A.only.split(",")))
    tmp = tempfile.mkdtemp(prefix="pondra-spark-sql-golden-")
    con = pondra.local(os.path.join(tmp, "lake"), port=A.port)
    try:
        spark = SparkSession(con)
        SparkSession._active = spark
        counts = {"equal": 0, "refused": 0, "wrong": 0, "known": 0, "skipped": 0}
        known = json.load(open(WRONG, encoding="utf-8")) if os.path.exists(WRONG) else {}
        right, new = [], {}  # (listed and no longer wrong; wrong and not listed)
        for unit in units:
            if only and unit["function"] not in only:
                continue
            for ex in unit["examples"]:
                key = f"{unit['function']}:{ex['n']}"
                outcome, why = ("skipped", ex["skip"]) if "skip" in ex else judge(ex, spark)
                if key in known and outcome == "wrong":
                    outcome = "known"
                elif key in known and outcome in ("equal", "refused"):
                    right.append(key)
                elif outcome == "wrong":
                    new[key] = why
                counts[outcome] += 1
                if A.verbose or outcome == "wrong":
                    print(json.dumps({"function": unit["function"], "n": ex["n"], "sql": ex["sql"][:160], "outcome": outcome, "why": why}, ensure_ascii=False), flush=True)
        equal = counts["equal"]
        base = json.load(open(BASELINE)) if os.path.exists(BASELINE) else {}
        baseline, listed = base.get("equal", 0), base.get("known", 0)
        if A.write_known and not only:
            known.update(new)
            counts["known"] += counts["wrong"]
            counts["wrong"] = 0
        ok = counts["wrong"] == 0 and (bool(only) or equal >= baseline and (A.write_known or len(known) <= listed))
        if right:
            print(json.dumps({"no_longer_wrong": right, "do": "check_sql.py --update drops them from sql_wrong.json"}), flush=True)
        if (A.update or A.write_known) and not only:
            for key in right:
                known.pop(key, None)
            with open(WRONG, "w", encoding="utf-8") as f:
                json.dump(dict(sorted(known.items())), f, indent=1, ensure_ascii=False)
                f.write("\n")
            baseline, listed = max(baseline, equal), len(known)
            with open(BASELINE, "w") as f:
                json.dump({"equal": baseline, "known": listed}, f)
                f.write("\n")
        print(json.dumps({**counts, "baseline": baseline, "listed": len(known), "ok": ok}), flush=True)
        sys.exit(0 if ok else 1)
    finally:
        con.close()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
