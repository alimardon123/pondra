#!/usr/bin/env python3
"""PySpark's own docstring examples, run against pondra.spark on a node (no JVM): equal, refused or wrong.

  PONDRA_BIN=target/release/pondra python3 tools/spark_golden/check.py [--update] [--only api,…] [--port 8840]
      [--fixture examples.json]

Each unit (one docstring) runs its examples in order in one namespace, as doctest does. A table
(the +---+ grid of show()) is compared as rows of text: our rows rendered as show() writes them, the
names too, in order when the example sorts, else as a multiset; floats to a relative 1e-9. A plain
value is compared as its repr; a traceback by the exception's name. An example is:
  equal    the answer is PySpark's;
  refused  our shim raised NotImplementedError (refused by name), or a step it needed was refused;
  wrong    any other answer or exception;
  skipped  extract.py said why it can't run here (in examples.json).
A wrong one is known when wrong.json lists it (`api:line` -> why): it still runs, and is counted as known. A run fails
on a wrong one that isn't listed, on equal falling below baseline.json's, and on more listed than baseline.json's
`known`: the list only shrinks. `--update` raises equal and drops from wrong.json the listed ones no longer wrong.
"""
import argparse, ast, builtins, contextlib, datetime, io, json, math, os, re, shutil, sys, tempfile, unicodedata

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "python"))
os.environ.setdefault("PONDRA_BIN", os.path.join(HERE, "..", "..", "target", "release", "pondra"))

import pondra
from pondra.spark import Row, SparkSession
from pondra.spark import functions as F

FIXTURE = os.path.join(HERE, "examples.json")
BASELINE = os.path.join(HERE, "baseline.json")
WRONG = os.path.join(HERE, "wrong.json")
TABLE_LINE = re.compile(r"^\+[-+]+\+$")


# ---------------------------------------------------------------- rendering: a table's cells and a value's repr

def cell(v, width):
    """One value as show() writes it: NULL, true or false, its text; cut to `width` (20 for show()'s default)."""
    s = ("NULL" if v is None else "true" if v is True else "false" if v is False else
         "NaN" if isinstance(v, float) and math.isnan(v) else "Infinity" if v == math.inf else "-Infinity" if v == -math.inf else
         v.isoformat(sep=" ") if isinstance(v, datetime.datetime) else v.isoformat() if isinstance(v, datetime.date) else
         "[" + ", ".join(cell(x, 0) for x in v) + "]" if isinstance(v, list) else str(v))
    if width and len(s) > width:
        s = s[:width - 3] + "..." if width >= 4 else s[:width]
    return s


def pyrepr(v):
    """A value as Python writes it, Rows as PySpark writes them (`Row(age=14, name='Tom')`)."""
    if isinstance(v, Row):
        return repr(v)
    if isinstance(v, list):
        return "[" + ", ".join(pyrepr(x) for x in v) + "]"
    if isinstance(v, dict):
        return "{" + ", ".join(f"{pyrepr(k)}: {pyrepr(x)}" for k, x in v.items()) + "}"
    if isinstance(v, tuple):
        return "(" + ", ".join(pyrepr(x) for x in v) + ")"
    return repr(v)


def parse_table(text):
    """(names, rows) of a show() grid: the cells of each line between the borders, stripped. A name may hold a
    `|` (`regexp_instr(str, \\d+(a|b|m), 0)`), so the cuts are the border's `+`, at their display column (a
    wide character, as CJK text is, takes two)."""
    lines = [ln for ln in text.splitlines() if ln.startswith(("+", "|"))]
    borders = [i for i, ln in enumerate(lines) if TABLE_LINE.match(ln)]
    head, last = borders[1] - 1, borders[-1]  # (border, header, border, rows, border)
    cuts = [i for i, ch in enumerate(lines[borders[0]]) if ch == "+"]  # (a border is ASCII: its index is its column)

    def cells(ln):
        at, col = {}, 0
        for i, ch in enumerate(ln):
            at[col] = i
            col += 2 if unicodedata.east_asian_width(ch) in "WF" else 1
        idx = [at[c] for c in cuts if c in at]
        return [ln[a + 1:b].strip() for a, b in zip(idx, idx[1:])]
    return cells(lines[head]), [cells(ln) for ln in lines[head + 2:last] if ln.startswith("|")]


def same_text(a, b):
    """Equal texts, or two numbers equal to a relative 1e-9 (show() writes a double as Java does)."""
    if a == b or (b.endswith("...") and a.startswith(b[:-3])) or (a.endswith("...") and b.startswith(a[:-3])):  # (a cut cell: "...")
        return True
    try:
        x, y = float(a), float(b)
    except ValueError:
        return False
    return math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-12) or (math.isnan(x) and math.isnan(y))


def same_row(a, b):
    return len(a) == len(b) and all(same_text(x, y) for x, y in zip(a, b))


def same_rows(got, want, ordered):
    if ordered:
        return len(got) == len(want) and all(same_row(g, w) for g, w in zip(got, want))
    rest = list(want)
    for g in got:
        hit = next((i for i, w in enumerate(rest) if same_row(g, w)), None)
        if hit is None:
            return False
        del rest[hit]
    return not rest


def same_value(got, want):
    g, w = " ".join(got.split()), " ".join(want.split())
    if g == w:
        return True
    try:
        return math.isclose(float(g), float(w), rel_tol=1e-9, abs_tol=1e-12)
    except ValueError:
        return False


# ---------------------------------------------------------------- running one example

class ToPondra(ast.NodeTransformer):
    """`import pyspark.sql.functions` is `import pondra.spark.functions`: a PySpark job moves by its imports."""

    def _moved(self, name):
        return re.sub(r"^pyspark\.sql", "pondra.spark", name) if name and name.startswith("pyspark.sql") else name

    def visit_Import(self, node):
        for alias in node.names:
            alias.name = self._moved(alias.name)
        return node

    def visit_ImportFrom(self, node):
        node.module = self._moved(node.module)
        return node


def run(ex, ns):
    """Run an example's statements in `ns`. Returns ("table", names, rows) for show() or ("value", text) otherwise."""
    tree = ast.fix_missing_locations(ToPondra().visit(ast.parse(ex["source"])))
    for node in ast.walk(tree):  # (a called name the namespace lacks is PySpark's function of that name, as in its module)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id not in ns and not hasattr(builtins, node.func.id):
            ns[node.func.id] = getattr(F, node.func.id)
    last = tree.body[-1] if tree.body else None
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        if ex["kind"] == "table":
            call = last.value
            if not (isinstance(last, ast.Expr) and isinstance(call, ast.Call) and getattr(call.func, "attr", "") == "show"):
                raise AssertionError("a table example that doesn't end in show()")
            exec(compile(ast.Module(tree.body[:-1], []), "<example>", "exec"), ns)
            df = eval(compile(ast.Expression(call.func.value), "<example>", "eval"), ns)
            given = dict(zip(("n", "truncate", "vertical"), map(ast.literal_eval, call.args)))
            given.update({k.arg: ast.literal_eval(k.value) for k in call.keywords})
            n, truncate = given.get("n", 20), given.get("truncate", True)
            rows = df.limit(n).collect()
            width = 20 if truncate is True else int(truncate or 0)
            return ("table", [str(c) for c in df.columns], [[cell(v, width) for v in r] for r in rows])  # (names are never cut)
        value = None
        if isinstance(last, ast.Expr):
            exec(compile(ast.Module(tree.body[:-1], []), "<example>", "exec"), ns)
            value = eval(compile(ast.Expression(last.value), "<example>", "eval"), ns)
        else:
            exec(compile(tree, "<example>", "exec"), ns)
    if value is None:
        return ("value", out.getvalue())
    return ("value", pyrepr(value))


def judge(ex, got):
    """'equal', or the reason it differs from PySpark's answer."""
    if got[0] == "table":
        _, names, rows = got
        want_names, want_rows = parse_table(ex["want"])
        if not same_row(names, want_names):
            return f"column names {names} against {want_names}"
        return None if same_rows(rows, want_rows, ex.get("ordered", False)) else f"rows {rows[:3]} against {want_rows[:3]}"
    return None if same_value(got[1], ex["want"]) else f"value {got[1][:120]!r} against {ex['want'][:120]!r}"


def check_unit(unit, base):
    """Outcomes for one docstring: a list of (example, outcome, detail). Setup steps run first, unscored."""
    ns = dict(base)
    setup_problem = None  # (the first setup step that failed: what the examples after it need)
    results = []
    for ex in unit["examples"]:
        if ex["kind"] == "none":
            if not ex.get("skip"):
                try:
                    run(ex, ns)
                except Exception as e:  # noqa: BLE001 (reported with the examples that need it)
                    setup_problem = setup_problem or f"{type(e).__name__}: {e}"[:200]
            continue
        if ex.get("skip"):
            results.append((ex, "skipped", ex["skip"]))
            continue
        try:
            got = run(ex, ns)
        except NotImplementedError as e:
            results.append((ex, "refused", str(e)[:200]))
            continue
        except Exception as e:  # noqa: BLE001 (reported as wrong, with what was raised)
            if ex["kind"] == "error" and type(e).__name__ == ex.get("expect"):
                results.append((ex, "equal", None))
            elif setup_problem and isinstance(e, NameError):
                refused = setup_problem.startswith("NotImplementedError")
                results.append((ex, "refused" if refused else "wrong", f"needs a setup step that failed: {setup_problem}"))
            else:
                results.append((ex, "wrong", f"raised {type(e).__name__}: {str(e)[:200]}"))
            continue
        if ex["kind"] == "error":
            results.append((ex, "wrong", f"ran, expected {ex.get('expect')}"))
            continue
        why = judge(ex, got)
        results.append((ex, "equal" if why is None else "wrong", why))
    return results


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--only", default="", help="comma-separated apis to run (the ratchet is not applied)")
    ap.add_argument("--update", action="store_true", help="raise baseline.json's equal, and drop from wrong.json what is no longer wrong")
    ap.add_argument("--port", type=int, default=8840)
    ap.add_argument("--fixture", default=FIXTURE, help="examples.json, as extract.py writes it")
    ap.add_argument("-v", "--verbose", action="store_true", help="print every example's outcome")
    A = ap.parse_args()
    with open(A.fixture, encoding="utf-8") as f:
        units = json.load(f)["units"]
    only = set(filter(None, A.only.split(",")))
    tmp = tempfile.mkdtemp(prefix="pondra-spark-golden-")
    con = pondra.local(os.path.join(tmp, "lake"), port=A.port)
    try:
        session = SparkSession(con)
        SparkSession._active = session
        counts = {"equal": 0, "refused": 0, "wrong": 0, "known": 0, "skipped": 0}
        known = json.load(open(WRONG, encoding="utf-8")) if os.path.exists(WRONG) else {}
        right = []  # (listed as wrong, and no longer: equal or refused by name)
        for unit in units:
            if only and unit["api"] not in only:
                continue
            base = {"spark": session, "Row": Row}
            for ex, outcome, detail in check_unit(unit, base):
                key = f"{unit['api']}:{ex['line']}"
                if key in known and outcome == "wrong":
                    outcome = "known"
                elif key in known and outcome in ("equal", "refused"):
                    right.append(key)
                counts[outcome] += 1
                if A.verbose or outcome == "wrong":
                    print(json.dumps({"api": unit["api"], "line": ex["line"], "outcome": outcome, "why": detail}, ensure_ascii=False), flush=True)
        equal = counts["equal"]
        base = json.load(open(BASELINE)) if os.path.exists(BASELINE) else {}
        baseline, listed = base.get("equal", 0), base.get("known", 0)
        ok = counts["wrong"] == 0 and (bool(only) or equal >= baseline and len(known) <= listed)
        if right:
            print(json.dumps({"no_longer_wrong": right, "do": "check.py --update drops them from wrong.json"}), flush=True)
        if A.update and not only:
            for key in right:
                known.pop(key, None)
            with open(WRONG, "w", encoding="utf-8") as f:
                json.dump(known, f, indent=1, ensure_ascii=False)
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
