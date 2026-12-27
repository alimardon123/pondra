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
import argparse, ast, builtins, contextlib, datetime, io, json, linecache, math, os, re, shutil, sys, tempfile, unicodedata

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "python"))
os.environ.setdefault("PONDRA_BIN", os.path.join(HERE, "..", "..", "target", "release", "pondra"))

import pondra
from pondra.columns import Span
from pondra.spark import Row, SparkSession
from pondra.spark import functions as F, types

FIXTURE = os.path.join(HERE, "examples.json")
BASELINE = os.path.join(HERE, "baseline.json")
WRONG = os.path.join(HERE, "wrong.json")
TABLE_LINE = re.compile(r"^\+[-+]+\+$")
# (the names PySpark's functions module imports from typing: its doctests see them, as the module's globals)
TYPING = {name: getattr(__import__("typing"), name) for name in ("Any", "Callable", "Dict", "List", "Optional", "Tuple", "Union", "cast")}


# ---------------------------------------------------------------- rendering: a table's cells and a value's repr

def day_time(td):
    """A day-time interval as show() writes it: INTERVAL '1 12:30:01.001001' DAY TO SECOND."""
    h, rem = divmod(td.seconds, 3600)
    m, s = divmod(rem, 60)
    frac = f".{td.microseconds:06d}".rstrip("0") if td.microseconds else ""
    return f"INTERVAL '{td.days} {h:02d}:{m:02d}:{s:02d}{frac}' DAY TO SECOND"


def calendar(v):
    """A calendar interval (months, days, nanoseconds) as show() writes it: `100 years 11 months 1.5 seconds`, `0 seconds`."""
    years = int(v.months / 12)
    parts = [f"{years} years"] if years else []
    if v.months - 12 * years:
        parts.append(f"{v.months - 12 * years} months")
    if v.days:
        parts.append(f"{v.days} days")
    us = int(v.nanoseconds / 1000)
    hours = int(us / 3_600_000_000)
    us -= hours * 3_600_000_000
    mins = int(us / 60_000_000)
    us -= mins * 60_000_000
    secs = int(us / 1_000_000)
    us -= secs * 1_000_000
    if hours:
        parts.append(f"{hours} hours")
    if mins:
        parts.append(f"{mins} minutes")
    if secs or us:
        parts.append(f"{secs}{'.' + f'{abs(us):06d}'.rstrip('0') if us else ''} seconds")
    return " ".join(parts) or "0 seconds"


def shown(v):
    """A value as show() writes it: NULL, true or false, a number or a date as its text, a struct as {a, b}, a map as
    {k -> v}, an array as [a, b], binary as hex bytes [53 70], an interval as INTERVAL … or 1 days 2 hours … seconds."""
    if v is None:
        return "NULL"
    if v is True or v is False:
        return "true" if v else "false"
    if isinstance(v, float) and math.isnan(v):
        return "NaN"
    if isinstance(v, float) and math.isinf(v):
        return "Infinity" if v > 0 else "-Infinity"
    if isinstance(v, datetime.datetime):  # (a fraction of a second without its trailing zeros, as Spark writes it: 45.887)
        text = v.isoformat(sep=" ")
        return text.rstrip("0") if v.microsecond and v.tzinfo is None else text
    if isinstance(v, datetime.date):
        return v.isoformat()
    if isinstance(v, Row):
        return "{" + ", ".join(shown(x) for x in v) + "}"
    if isinstance(v, dict):
        return "{" + ", ".join(f"{shown(k)} -> {shown(x)}" for k, x in v.items()) + "}"
    if isinstance(v, list):
        return "[" + ", ".join(shown(x) for x in v) + "]"
    if isinstance(v, (bytes, bytearray)):
        return "[" + " ".join(f"{b:02X}" for b in v) + "]"
    if isinstance(v, datetime.timedelta):
        return day_time(v)
    if hasattr(v, "months") and hasattr(v, "nanoseconds"):
        return calendar(v)
    return str(v)


def cell(v, width, span=False):
    """One value as show() writes it, cut to `width` (20 for show()'s default). `span`: of a column of calendar intervals, one of
    which with no months is a timedelta, as a day-time interval is."""
    if span and isinstance(v, datetime.timedelta):
        v = Span(0, v.days, (v.seconds * 1_000_000 + v.microseconds) * 1000)
    s = shown(v)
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
    """(names, rows) of a show() grid: the cells of each line between the borders, as they are (show() pads a cell
    to its column: on the left when truncating, on the right when not). A name may hold a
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
        return [ln[a + 1:b] for a, b in zip(idx, idx[1:])]
    return cells(lines[head]), [cells(ln) for ln in lines[head + 2:last] if ln.startswith("|")]


def width(s):
    """A text's display width (a wide character takes two columns, as show()'s borders count them)."""
    return sum(2 if unicodedata.east_asian_width(ch) in "WF" else 1 for ch in s)


def pad(s, cell_text, left):
    """`s` padded to the display width of `cell_text` (a show() cell, which is its column's width): on the left when
    show() truncates, on the right when it doesn't. A cut cell's text is compared without its padding."""
    gap = width(cell_text) - width(s)
    return s if gap < 0 else (" " * gap + s if left else s + " " * gap)


def same_text(a, b):
    """Equal texts, or two numbers equal to a relative 1e-9 (show() writes a double as Java does). A cut cell ("...")
    matches a text that starts as it does, whatever its padding."""
    if a == b:
        return True
    sa, sb = a.strip(), b.strip()
    if (sb.endswith("...") and sa.startswith(sb[:-3])) or (sa.endswith("...") and sb.startswith(sa[:-3])):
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


def loads(source):
    """The names an example's source reads."""
    return {node.id for node in ast.walk(ast.parse(source)) if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)}


def bound(source):
    """The names an example's source binds: assigned, or defined as a function or a class."""
    out = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            out.add(node.id)
        elif isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            out.add(node.name)
    return out


def run(ex, ns, assigned=frozenset(), api=""):
    """Run an example's statements in `ns`. Returns ("table", names, rows, truncate) for show() or ("value", text) otherwise.
    A called name the namespace lacks is PySpark's function of that name (F's), unless the unit binds it itself (then
    its failed setup is what the example gets, not a function). PySpark's doctests run in its functions module's
    globals, where its own functions shadow the builtins (`filter`, `sum`): so does F's explicit definition of a name,
    for a functions example (`api` functions.…)."""
    tree = ast.fix_missing_locations(ToPondra().visit(ast.parse(ex["source"])))
    # (doctest keeps each example's source where `inspect` finds it, so a function an example defines has its source: a udf's)
    where = f"<doctest {api}[{ex['line']}]>"
    linecache.cache[where] = (len(ex["source"]), None, ex["source"].splitlines(True), where)
    shadows = api.startswith("functions.")  # (DataFrame's doctests run in its own module, where the builtins are themselves)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            name = node.func.id
            if name in ns or name in assigned or (hasattr(builtins, name) and not (shadows and name in vars(F))):
                continue
            ns[name] = getattr(F, name)
    last = tree.body[-1] if tree.body else None
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        if ex["kind"] == "table":
            if isinstance(last, ast.Try):  # (a show() as the last statement of a try, its finally after it)
                inner = last.body[-1] if last.body else None
                call = inner.value if isinstance(inner, ast.Expr) else None
            else:
                call = last.value if isinstance(last, ast.Expr) else None
            if not (isinstance(call, ast.Call) and getattr(call.func, "attr", "") == "show"):
                raise AssertionError("a table example that doesn't end in show()")
            if isinstance(last, ast.Try):  # (the frame is taken out of the try's body, and the try runs as it is)
                last.body[-1] = ast.Assign(targets=[ast.Name("__frame__", ast.Store())], value=call.func.value)
                exec(compile(ast.fix_missing_locations(ast.Module([last], [])), where, "exec"), ns)
                df = ns.pop("__frame__")
            else:
                exec(compile(ast.Module(tree.body[:-1], []), where, "exec"), ns)
                df = eval(compile(ast.Expression(call.func.value), where, "eval"), ns)
            given = dict(zip(("n", "truncate", "vertical"), map(ast.literal_eval, call.args)))
            given.update({k.arg: ast.literal_eval(k.value) for k in call.keywords})
            n, truncate = given.get("n", 20), given.get("truncate", True)
            rows = df.limit(n).collect()
            width = 20 if truncate is True else int(truncate or 0)
            spans = [t == "month_day_nano_interval" for _, t in df.dtypes]
            return ("table", [str(c) for c in df.columns], [[cell(v, width, span) for v, span in zip(r, spans)] for r in rows], truncate)  # (names are never cut)
        value = None
        if isinstance(last, ast.Expr):
            exec(compile(ast.Module(tree.body[:-1], []), where, "exec"), ns)
            value = eval(compile(ast.Expression(last.value), where, "eval"), ns)
        elif isinstance(last, (ast.With, ast.For, ast.If, ast.Try)):  # (doctest's "single" mode: a value inside it is printed too)
            exec(compile(ast.Module(tree.body[:-1], []), where, "exec"), ns)
            exec(compile(ast.Interactive([last]), where, "single"), ns)
        else:
            exec(compile(tree, where, "exec"), ns)
    if value is None:
        return ("value", out.getvalue())
    return ("value", pyrepr(value))


def judge(ex, got):
    """'equal', or the reason it differs from PySpark's answer. A table's cells are padded as show() pads them, to the
    width of the column in PySpark's table: on the left when it truncates (the default), else on the right."""
    if got[0] == "table":
        _, names, rows, truncate = got
        want_names, want_rows = parse_table(ex["want"])
        left = truncate is True or (isinstance(truncate, int) and not isinstance(truncate, bool) and truncate > 0)
        fit = lambda row, want: [pad(s, w, left) for s, w in zip(row, want)]
        if not same_row(fit(names, want_names), want_names):
            return f"column names {names} against {want_names}"
        rows = [fit(r, w) for r, w in zip(rows, want_rows)] if len(rows) == len(want_rows) else [fit(r, want_names) for r in rows]
        return None if same_rows(rows, want_rows, ex.get("ordered", False)) else f"rows {rows[:3]} against {want_rows[:3]}"
    return None if same_value(got[1], ex["want"]) else f"value {got[1][:120]!r} against {ex['want'][:120]!r}"


def check_unit(unit, base):
    """Outcomes for one docstring: a list of (example, outcome, detail). Setup steps run first, unscored."""
    ns = dict(base)
    setup_problem = None  # (the first setup step that failed: what the examples after it need)
    results = []
    assigned = set().union(*(bound(ex["source"]) for ex in unit["examples"] if not ex.get("skip")))
    failed = {}  # (a name a failed setup step was to bind: its problem)
    effect = None  # (the first failed setup step run for its effect alone, binding no name but `_`: `spark.udf.register(…)`)
    for ex in unit["examples"]:
        if ex["kind"] == "none":
            if not ex.get("skip"):
                try:
                    run(ex, ns, assigned, unit["api"])
                    for name in bound(ex["source"]):
                        failed.pop(name, None)
                except Exception as e:  # noqa: BLE001 (reported with the examples that need it)
                    setup_problem = setup_problem or f"{type(e).__name__}: {e}"[:200]
                    failed.update({name: setup_problem for name in bound(ex["source"])})  # (the unit's first failure: the root)
                    if not bound(ex["source"]) - {"_"}:
                        effect = effect or f"{type(e).__name__}: {e}"[:200]
            continue
        if ex.get("skip"):
            results.append((ex, "skipped", ex["skip"]))
            continue
        stale = {problem for name, problem in failed.items() if name in loads(ex["source"])}
        if stale:  # (the example reads a name its setup failed to make: it runs on nothing else, so it is not run)
            problem = sorted(stale)[0]
            results.append((ex, "refused" if problem.startswith("NotImplementedError") else "wrong", f"needs a setup step that failed: {problem}"))
            continue
        try:
            got = run(ex, ns, assigned, unit["api"])
        except NotImplementedError as e:
            results.append((ex, "refused", str(e)[:200]))
            continue
        except Exception as e:  # noqa: BLE001 (reported as wrong, with what was raised)
            if ex["kind"] == "error" and type(e).__name__ == ex.get("expect"):
                results.append((ex, "equal", None))
            # (a name a setup step failed to make, or an effect it failed to have: a function `call_udf` then can't find)
            elif problem := (setup_problem if isinstance(e, NameError) else effect):
                results.append((ex, "refused" if problem.startswith("NotImplementedError") else "wrong", f"needs a setup step that failed: {problem}"))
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
            base = {"spark": session, "Row": Row, "sys": sys, **TYPING}  # (the module imports sys too: try_add's sys.maxsize)
            if unit["api"].startswith("DataFrame."):  # (DataFrame's module imports StructType: its doctests see it)
                base["StructType"] = types.StructType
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
