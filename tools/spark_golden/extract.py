#!/usr/bin/env python3
"""Writes examples.json: PySpark's own docstring examples, for check.py to run against pondra.spark.

  python3 -I tools/spark_golden/extract.py SRC_DIR [--out tools/spark_golden/examples.json]

SRC_DIR is a download of Apache Spark's python/ tree (the files below, from the v4.0.1 tag):
  curl -o SRC_DIR/python/pyspark/sql/dataframe.py https://raw.githubusercontent.com/apache/spark/v4.0.1/python/pyspark/sql/dataframe.py
  curl -o SRC_DIR/python/pyspark/sql/functions/builtin.py https://raw.githubusercontent.com/apache/spark/v4.0.1/python/pyspark/sql/functions/builtin.py
The files are parsed with `ast` and read with `doctest`'s parser; nothing in them is imported or run.
Each docstring is one unit: its examples run in order, sharing one namespace, as doctest runs them.
An example is `skip`ped here, with a reason, when it can't run or its output isn't a value we compare.
Apache-2.0 (see NOTICE next to this file).
"""
import argparse, ast, doctest, json, os, re

FILES = ["python/pyspark/sql/dataframe.py", "python/pyspark/sql/functions/builtin.py"]
VERSION = "4.0.1"

# The examples that can't run here, by what they need, checked in this order.
SKIPS = [
    (lambda e, w: e.options.get(doctest.SKIP), "PySpark's own +SKIP (it needs a cluster, a file or a timing)"),
    (lambda e, w: re.search(r"\bsc\b|SparkContext|\.rdd\b|\bRDD|parallelize|toRDD", e.source),
     "needs a SparkContext or RDDs (no JVM)"),
    (lambda e, w: re.search(r"SPARK_HOME|examples/src|os\.path\.join\(os\.environ|__file__", e.source),
     "reads a file of the Spark repository (SPARK_HOME, __file__)"),
    (lambda e, w: re.search(r"urllib|requests\.|urlopen|socket\.", e.source), "needs the network"),
    (lambda e, w: re.search(r"\._joinAsOf\(|\._ipython_key_completions_\(", e.source),
     "a private Spark method (_joinAsOf, _ipython_key_completions_), not part of the API"),
    (lambda e, w: re.search(r"== (Parsed |Analyzed |Optimized |Physical |)(Logical )?Plan|Statistics|InMemoryTableScan|Scan ExistingRDD",
                            w), "its output is a query plan, not a value"),
    (lambda e, w: w.lstrip().startswith("root"), "its output is printSchema's tree, not a value"),
    (lambda e, w: "vertical=True" in e.source or "-RECORD" in w, "its output is show(vertical=True)'s layout"),
    (lambda e, w: re.match(r"\s*(DataFrame\[|StructType\(|StorageLevel\(|<class |<pyspark|Column<|DataFrameWriter)", w),
     "its output is a Spark object's repr (its type names), not a value"),
    (lambda e, w: e.options.get(doctest.ELLIPSIS) and not TABLE.search(w), "its output is elided with ..."),
]
TABLE = re.compile(r"^\+[-+]+\+$", re.M)


def units(tree, file):
    """(name, docstring node) for each class and each function (module level or a method) that has examples."""
    def add(name, node):
        doc = ast.get_docstring(node, clean=False)
        if doc and ">>>" in doc:
            yield name, node, doc

    for node in tree.body:
        if isinstance(node, ast.ClassDef):
            yield from add(node.name, node)
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    yield from add(f"{node.name}.{item.name}", item)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            yield from add(node.name, node)


def expected_error(want):
    """The exception a traceback's last line names (`AnalysisException`), or None."""
    lines = [ln for ln in want.strip().splitlines() if ln.strip()]
    last = lines[-1] if lines else ""
    m = re.match(r"\s*([A-Za-z_][\w.]*?)(:|$)", last)
    return m.group(1).rsplit(".", 1)[-1] if m else None


def classify(e):
    """(kind, skip reason or None, expected) for one example: kind is none (setup), table, error or value."""
    w = e.want
    if not w.strip():
        kind, expect = "none", None
    elif TABLE.search(w):
        kind, expect = "table", None
    elif w.lstrip().startswith("Traceback"):
        kind, expect = "error", expected_error(w)
    else:
        kind, expect = "value", None
    for test, reason in SKIPS:
        if test(e, w):
            return kind, reason, expect
    return kind, None, expect


def extract(src):
    p = doctest.DocTestParser()
    out, stats = [], {"examples": 0}
    for file in FILES:
        tree = ast.parse(open(os.path.join(src, file), encoding="utf-8").read(), filename=file)
        for name, node, doc in units(tree, file):
            api = name if file.endswith("dataframe.py") else f"functions.{name}"
            examples = []
            for e in p.get_examples(doc):
                kind, reason, expect = classify(e)
                stats["examples"] += 1
                # A table is compared as rows; in order only when the example sorts them.
                rec = {"source": e.source, "kind": kind, "line": node.lineno + e.lineno + 1}
                if kind == "table":
                    rec["ordered"] = bool(re.search(r"orderBy\(|\.sort\(|sortWithinPartitions\(", e.source))
                if expect:
                    rec["expect"] = expect
                if kind != "none":
                    rec["want"] = e.want
                if reason:
                    rec["skip"] = reason
                examples.append(rec)
            if examples:
                out.append({"api": api, "file": file, "line": node.lineno, "examples": examples})
    return out, stats


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("src", help="the download: its python/ tree")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "examples.json"))
    A = ap.parse_args()
    units_, stats = extract(A.src)
    doc = {"about": "PySpark's docstring examples (doctest examples and the output they print), for tools/spark_golden/check.py",
           "from": f"Apache Spark v{VERSION}: python/pyspark/sql/dataframe.py and python/pyspark/sql/functions/builtin.py",
           "license": "Apache-2.0, Copyright The Apache Software Foundation; see NOTICE in this folder", "units": units_}
    with open(A.out, "w", encoding="utf-8") as f:
        json.dump(doc, f, indent=1, ensure_ascii=False)
        f.write("\n")
    kinds = {}
    skips = {}
    for u in units_:
        for ex in u["examples"]:
            kinds[ex["kind"]] = kinds.get(ex["kind"], 0) + 1
            if "skip" in ex and ex["kind"] != "none":
                skips[ex["skip"]] = skips.get(ex["skip"], 0) + 1
    print(json.dumps({"examples": stats["examples"], "units": len(units_), "kinds": kinds, "skipped": sum(skips.values()), "skip_reasons": skips}, indent=1))


if __name__ == "__main__":
    main()
