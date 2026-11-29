"""PySpark's `functions`, for `pondra.spark`: `from pondra.spark import functions as F`.

Each builds a `Column` — its SQL, and the name PySpark would give its column (`sum(amount)`,
`(a + 1)`) — where PySpark's meaning differs from SQL's, the SQL says PySpark's (a string
concatenation with a null is null, `dayofweek` counts from Sunday = 1, …).
"""
import re

from . import Column, UserDefinedFunction, _col, _lit
from .errors import FALLBACK


def col(name):
    return _col(name)


column = col


def lit(value):
    return _lit(value)


def expr(sql):
    """A SQL expression, as it is (PySpark's `expr`): `F.expr("amount * 0.9 AS net")`."""
    from ..frame import sql_expr
    e = sql_expr(sql)
    return Column(e.sql, e.name or _spark_text(sql.strip()))


def _spark_text(sql):
    """Spark names a binary operation in parentheses, as it writes the expression: `age * 2` is `(age * 2)`.
    Only one operation at the top level is wrapped; anything longer keeps its text."""
    masked, depth = [], 0
    for ch in re.sub(r"'(?:[^']|'')*'", "''", sql):
        depth += (ch == "(") - (ch == ")")
        masked.append(ch if depth == 0 and ch not in "()" else "_")
    ops = re.findall(r" (?:\+|-|\*|/|%|=|<>|!=|<=|>=|<|>|AND|OR) ", "".join(masked))
    return f"({sql})" if len(ops) == 1 else sql


def _name_of(v):
    """A function's argument as its name: a column's, or the text of a value (a split's pattern)."""
    return v._name if isinstance(v, Column) else str(v)


def _f(name, *cols, sql=None, label=None, fill=(), shown=None):
    """A call of `name` on `cols`. `fill` is what PySpark writes for the arguments a call leaves out
    (`make_interval(…, 0)`), `shown` how many arguments its name has (shuffle's seed is not in it)."""
    cs = [c if isinstance(c, Column) else _col(c) for c in cols]
    inner = ", ".join(c.sql for c in cs)
    names = [c._name for c in cs] + [str(v) for v in fill[len(cs):]]
    return Column(f"{sql or name}({inner})", label or f"{name}({', '.join(names[:shown])})")


def array_remove(col, element):
    """Every element equal to `element` goes (SQL's array_remove drops the first one only)."""
    x, e = _col(col), (element if isinstance(element, Column) else _lit(element))
    return Column(f"array_remove_all({x.sql}, {e.sql})", f"array_remove({x._name}, {e._name})")


def udf(f=None, returnType="string", *, useArrow=None):
    """PySpark's `udf`: a Python function run on the nodes, row by row (`@udf("int")`, `udf(f,
    IntegerType())`, `@udf(returnType=…)`)."""
    if f is None or isinstance(f, str) or hasattr(f, "simpleString"):
        rt = returnType if f is None else f
        return lambda g: UserDefinedFunction(g, rt)
    return UserDefinedFunction(f, returnType)


def pandas_udf(f=None, returnType=None, functionType=None):
    """PySpark's `pandas_udf`: called once a batch with pandas Series, answering one (`@pandas_udf("double")`)."""
    if f is None or isinstance(f, str) or hasattr(f, "simpleString"):
        rt = returnType if f is None else f
        return lambda g: UserDefinedFunction(g, rt, pandas=True)
    return UserDefinedFunction(f, returnType, pandas=True)


def when(condition, value):
    return Column._case([(condition, value)])


def coalesce(*cols):
    return _f("coalesce", *cols)


def isnull(c):
    return _col(c).isNull()


def isnan(c):
    return _f("isnan", c)


def sum(c):  # noqa: A001 (PySpark's names)
    return _f("sum", c)


def avg(c):
    return _f("avg", c)


mean = avg


def count(c):
    if (isinstance(c, str) and c == "*") or (isinstance(c, Column) and c.sql.strip("()") == "*"):
        return Column("count(*)", "count(1)")
    return _f("count", c)


def countDistinct(c, *more):
    cs = [x if isinstance(x, Column) else _col(x) for x in (c, *more)]
    return Column(f"count(DISTINCT {', '.join(x.sql for x in cs)})", f"count(DISTINCT {', '.join(x._name for x in cs)})")


count_distinct = countDistinct


def approx_count_distinct(c, rsd=None):
    return _f("approx_count_distinct", c, sql="approx_distinct")


def min(c):  # noqa: A001
    return _f("min", c)


def max(c):  # noqa: A001
    return _f("max", c)


def first(c, ignorenulls=False):
    return _first_last("first", "first_value", c, ignorenulls)


def last(c, ignorenulls=False):
    return _first_last("last", "last_value", c, ignorenulls)


def _first_last(name, sql, c, ignorenulls):
    """PySpark's first and last: `ignorenulls` skips NULLs (`IGNORE NULLS`). Its name has no flag,
    as PySpark's has none either."""
    x = c if isinstance(c, Column) else _col(c)
    skip = " IGNORE NULLS" if ignorenulls else ""
    return Column(f"{sql}({x.sql}){skip}", f"{name}({x._name})")


def stddev(c):
    return _f("stddev", c, sql="stddev_samp")


def variance(c):
    return _f("variance", c, sql="var_samp")


def collect_list(c):
    return _f("collect_list", c, sql="array_agg")


def abs(c):  # noqa: A001
    return _f("abs", c)


def round(c, scale=0):  # noqa: A001
    x = c if isinstance(c, Column) else _col(c)
    return Column(f"round({x.sql}, {int(scale)})", f"round({x._name}, {int(scale)})")


def sqrt(c):
    return _f("SQRT", c, sql="sqrt")


def exp(c):
    return _f("EXP", c, sql="exp")


def log(arg1, arg2=None):
    """PySpark's log: `log(c)` is the natural log, `log(base, c)` the log in `base`, a float (`2.0`,
    as PySpark takes it). A value of 0 or less is NULL, as Spark answers it, not -inf or NaN."""
    if arg2 is None:
        x = _col(arg1)
        return Column(f"CASE WHEN {x.sql} > 0 THEN ln({x.sql}) END", f"ln({x._name})")
    if not isinstance(arg1, float):
        raise TypeError("log(base, c): the base is a float, as PySpark takes it (2.0, not 2)")
    x = _col(arg2)
    return Column(f"CASE WHEN {x.sql} > 0 THEN log({_lit(arg1).sql}, {x.sql}) END", f"LOG({arg1}, {x._name})")


def ln(c):
    return log(c)


def position(substr, s, pos=1):
    """PySpark's position: the 1-based place of `substr` in `s`, searched from `pos` on; 0 when it isn't there."""
    a, b = _col(substr), _col(s)
    p = pos if isinstance(pos, Column) else _lit(pos)
    found = f"strpos(substr({b.sql}, {p.sql}), {a.sql})"
    return Column(f"CASE WHEN {found} > 0 THEN {found} + {p.sql} - 1 ELSE 0 END", f"position({a._name}, {b._name}, {_name_of(pos)})")


def log2(c):
    """Null for a value of 0 or less, as Spark's log2 (not -inf)."""
    x = _col(c)
    return Column(f"CASE WHEN {x.sql} > 0 THEN log2({x.sql}) END", f"LOG2({x._name})")


def log10(c):
    """Null for a value of 0 or less, as Spark's log10 (not -inf)."""
    x = _col(c)
    return Column(f"CASE WHEN {x.sql} > 0 THEN log10({x.sql}) END", f"LOG10({x._name})")


def array_sort(c, comparator=None):
    """PySpark's array_sort: ascending, the nulls last. A comparator is a function of two elements: SQL's."""
    if comparator is not None:
        raise NotImplementedError("array_sort(col, comparator): write the comparator in SQL (F.expr or spark.sql)")
    x = _col(c)
    return Column(f"array_sort({x.sql}, 'ASC', 'NULLS LAST')", f"array_sort({x._name})")


def pow(c, p):  # noqa: A001
    x, y = (v if isinstance(v, Column) else _lit(v) if not isinstance(v, str) else _col(v) for v in (c, p))
    return Column(f"power({x.sql}, {y.sql})", f"POWER({x._name}, {y._name})")


def floor(c):
    return _f("FLOOR", c, sql="floor")


def ceil(c):
    return _f("CEIL", c, sql="ceil")


def greatest(*cols):
    return _f("greatest", *cols)


def least(*cols):
    return _f("least", *cols)


def upper(c):
    return _f("upper", c)


def lower(c):
    return _f("lower", c)


def length(c):
    return _f("length", c)


def trim(c):
    return _f("trim", c)


def ltrim(c):
    return _f("ltrim", c)


def rtrim(c):
    return _f("rtrim", c)


def substring(c, pos, length):
    x = _col(c)
    return Column(f"substr({x.sql}, {int(pos)}, {int(length)})", f"substring({x._name}, {pos}, {length})")


def concat(*cols):
    """Null if any part is (PySpark's), unlike SQL's concat()."""
    cs = [c if isinstance(c, Column) else _col(c) for c in cols]
    return Column("(" + " || ".join(c.sql for c in cs) + ")", f"concat({', '.join(c._name for c in cs)})")


def concat_ws(sep, *cols):
    cs = [c if isinstance(c, Column) else _col(c) for c in cols]
    return Column(f"concat_ws({_lit(sep).sql}, {', '.join(c.sql for c in cs)})", f"concat_ws({sep}, {', '.join(c._name for c in cs)})")


def regexp_replace(c, pattern, replacement):
    x = _col(c)
    return Column(f"regexp_replace({x.sql}, {_lit(pattern).sql}, {_lit(replacement).sql}, 'g')",
                  f"regexp_replace({x._name}, {_name_of(pattern)}, {_name_of(replacement)}, 1)")


def regexp_extract(c, pattern, idx):
    """PySpark's regexp_extract: group `idx` of the first match, '' when there is no match or the
    group took no part, and NULL for a NULL. Group 0 is the whole match: the pattern goes in one more
    group, which regexp_match then gives first."""
    x = _col(c)
    group, pat = int(idx), pattern
    if group == 0:
        group, pat = 1, f"({pattern})"
    got = f"coalesce((regexp_match({x.sql}, {_lit(pat).sql}))[{group}], '')"
    return Column(f"CASE WHEN {x.sql} IS NULL THEN NULL ELSE {got} END", f"regexp_extract({x._name}, {pattern}, {idx})")


def split(c, pattern, limit=-1):
    """PySpark's split: `pattern` is a regular expression, and a `limit` above 0 keeps that many parts,
    the last one holding the rest of the text. DataFusion has no regex split, so each match is marked
    with U+0001 and the text cut there. A text that already holds U+0001 is an error (the CAST below
    fails with its message), never a cut in the wrong place."""
    x = _col(c)
    pat = _lit(pattern).sql
    checked = (f"CASE WHEN CAST(CASE WHEN strpos({x.sql}, chr(1)) > 0 THEN 'split: text holds U+0001' ELSE '0' END AS INT) = 0 "
               f"THEN {x.sql} END")
    cut = f"string_to_array(regexp_replace({checked}, {pat}, chr(1), 'g'), chr(1))"
    n = int(limit)
    if n <= 0:
        sql = f"CASE WHEN {x.sql} = '' THEN make_array('') ELSE {cut} END"
    else:
        # (each match marked on both sides, so the parts after the (n-1)th match, joined back with
        # their marks gone, are the rest of the text, separators and all)
        marked = f"string_to_array(regexp_replace({checked}, {_lit('(' + pattern + ')').sql}, chr(1) || '$1' || chr(1), 'g'), chr(1))"
        rest = f"array_to_string(array_slice({marked}, {2 * n - 1}, CAST(array_length({marked}) AS BIGINT)), '')"
        sql = (f"CASE WHEN {x.sql} = '' THEN make_array('') WHEN array_length({cut}) > {n} "
               f"THEN array_append(array_slice({cut}, 1, {n - 1}), {rest}) ELSE {cut} END")
    return Column(sql, f"split({x._name}, {_name_of(pattern)}, {n})")


def date_trunc(fmt, c):
    x = _col(c)
    return Column(f"date_trunc({_lit(fmt.lower()).sql}, {x.sql})", f"date_trunc({fmt}, {x._name})")


def to_date(c, fmt=None):
    x = _col(c)
    return Column(f"to_date({x.sql})" if fmt is None else f"to_date({x.sql}, {_lit(_chrono(fmt)).sql})",
                  f"to_date({x._name})" if fmt is None else f"to_date({x._name}, {fmt})")


def to_timestamp(c, fmt=None):
    x = _col(c)
    return Column(f"to_timestamp({x.sql})" if fmt is None else f"to_timestamp({x.sql}, {_lit(_chrono(fmt)).sql})",
                  f"to_timestamp({x._name})" if fmt is None else f"to_timestamp({x._name}, {fmt})")


def _chrono(fmt):
    """A Java date pattern (`yyyy-MM-dd HH:mm:ss`) as chrono's (`%Y-%m-%d %H:%M:%S`)."""
    for java, c in (("yyyy", "%Y"), ("MM", "%m"), ("dd", "%d"), ("HH", "%H"), ("mm", "%M"), ("ss", "%S"), ("SSS", "%3f")):
        fmt = fmt.replace(java, c)
    return fmt


def _part(name, part, plus=""):
    return lambda c: Column(f"CAST(date_part('{part}', {(_col(c)).sql}){plus} AS INT)", f"{name}({(_col(c))._name})")


year, month, dayofmonth, hour, minute, second = (_part(n, p) for n, p in (("year", "year"), ("month", "month"), ("dayofmonth", "day"), ("hour", "hour"), ("minute", "minute"), ("second", "second")))
dayofweek = _part("dayofweek", "dow", " + 1")  # (Sunday = 1)


def datediff(end, start):
    e, s = (_col(x) for x in (end, start))
    return Column(f"CAST(CAST({e.sql} AS DATE) - CAST({s.sql} AS DATE) AS INT)", f"datediff({e._name}, {s._name})")


def date_add(c, days):
    x = _col(c)
    return Column(f"CAST(CAST({x.sql} AS DATE) + INTERVAL '{int(days)} days' AS DATE)", f"date_add({x._name}, {days})")


def date_sub(c, days):
    return date_add(c, -int(days))


def current_date():
    return Column("current_date()", "current_date()")


def current_timestamp():
    return Column("now()", "current_timestamp()")


def desc(c):
    return _col(c).desc()


def asc(c):
    return _col(c).asc()


def row_number():
    return Column("row_number()", "row_number()")


def rank():
    return Column("rank()", "RANK()")


def dense_rank():
    return Column("dense_rank()", "DENSE_RANK()")


def lag(c, offset=1, default=None):
    x = _col(c)
    d = "" if default is None else f", {_lit(default).sql}"
    return Column(f"lag({x.sql}, {int(offset)}{d})", f"lag({x._name}, {offset}, {default})")


def lead(c, offset=1, default=None):
    x = _col(c)
    d = "" if default is None else f", {_lit(default).sql}"
    return Column(f"lead({x.sql}, {int(offset)}{d})", f"lead({x._name}, {offset}, {default})")


def array(*cols):
    """PySpark's array: its columns, or one list of them (`array(["a", "b"])` is `array(a, b)`)."""
    if len(cols) == 1 and isinstance(cols[0], (list, tuple)):
        cols = cols[0]
    return _f("array", *cols)


def bitwise_not(c):
    x = _col(c)
    return Column(f"bitwise_not({x.sql})", f"~{x._name}")


def broadcast(df):
    return df  # (the planner decides)


# PySpark's names for functions it names unlike their SQL: the math ones in upper case, the arguments a call
# leaves out (`make_interval(…, 0)`, `overlay(…, -1)`), the one it hides (shuffle's seed), and an alias.
_UPPER = {"acos", "acosh", "asin", "asinh", "atan", "atan2", "atanh", "cbrt", "cos", "cosh", "cot", "csc", "degrees", "hypot",
          "pi", "radians", "regexp_like", "sec", "signum", "sin", "sinh", "tan", "tanh"}
_ALIAS = {"current_database": "current_schema"}
_FILL = {"make_dt_interval": ("0",) * 4, "make_interval": ("0",) * 7, "overlay": (None, None, None, "-1"),
         "regexp_instr": (None, None, "0"), "str_to_map": (None, ",", ":"),
         "substr": (None, None, "2147483647"), "from_unixtime": (None, "yyyy-MM-dd HH:mm:ss"),
         "unix_timestamp": (None, "yyyy-MM-dd HH:mm:ss")}
_SHOWN = {"shuffle": 1}


def __getattr__(name):
    """Any other of PySpark's functions: the SQL function of that name (`F.sha2("s", F.lit(256))`
    is `sha2(s, 256)`). Pondra's SQL has DataFusion's functions and Spark's own where DataFusion
    has none (`format_string`, `pmod`, `parse_url`, …); a name both have is DataFusion's meaning."""
    if name.startswith("_"):
        raise AttributeError(name)
    FALLBACK.add(name)  # (a node without it refuses it by name: errors.for_node_error)
    label = name.upper() if name in _UPPER else _ALIAS.get(name, name)
    return lambda *cols: _f(label, *cols, sql=name, fill=_FILL.get(name, ()), shown=_SHOWN.get(name))
