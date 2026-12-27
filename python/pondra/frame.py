"""Frames: queries written in Python, run as SQL (ADR-023, docs/dataframe-api.md).

A frame is a query that hasn't run yet, with Polars' names: `con.table("orders").filter(col("amount")
> 100).group_by("user").agg(col("amount").sum())`. Every method returns a new frame, each step a
CTE of one SQL statement (`frame.sql`), and `collect()` runs that statement on the node: the same
plan, speed and answer as the SQL, spread over the nodes when it pays.

SQL and Python are one language here: `con.sql(…)` gives a frame; SQL names Python frames and
pandas, Polars and Arrow data by their variable names; any expression may be a SQL snippet
(`filter("amount > 100")`, `with_columns("qty * price AS total")`); `to_view` makes a frame a view
that `.sql` files and every other client read.
"""
import builtins
import datetime as _dt
import decimal
import enum
import importlib
import itertools
import math
import os
import re
import uuid

from .columns import Answer

_ids = itertools.count(1)
_MARK = "\ua78f"  # (a letter no name has: it marks the numbers `_ids` gave, `_ꞏ17`, for `_numbered`)


def _numbered(sql):
    """`sql` with the names the frames' steps were given (`_ꞏ17`, and a join's sides, `_lꞏ18`) as `_1`, `_l2`, … in the order they stand: a
    frame made again is the same statement again, so the node finds the plan or the answer it kept for it. A number that a name in the
    text has already (another frame's `sql`, written into this one's) is passed over."""
    if _MARK not in sql:
        return sql
    taken = set(re.findall(r"\b_[a-z]?(\d+)\b", sql))
    free = (n for n in map(str, itertools.count(1)) if n not in taken)
    given = {}

    def number(m):
        if m[2] not in given:
            given[m[2]] = next(free)
        return f"_{m[1]}{given[m[2]]}"

    return re.sub(rf"\b_([a-z]?){_MARK}(\d+)\b", number, sql)
_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*$")


def _quote(name):
    return '"' + str(name).replace('"', '""') + '"'


def _ident(name):
    """A column name as SQL: `a`, or `t.a` for a qualified one (each part quoted)."""
    return ".".join(_quote(p) for p in str(name).split(".")) if name != "*" else "*"


def _table_name(name):
    """A table's name as SQL, each dotted part quoted: a plain word in lower case, as the node reads one unquoted (so `order`
    is a name, not a word of SQL's); a part already quoted ("…", or Spark's `…`) as written; any other part as it is."""
    def one(p):
        if p.startswith('"'):
            return p
        if p.startswith("`"):
            return _quote(p[1:-1].replace("``", "`"))
        return _quote(p.lower() if _WORD.match(p) else p)
    return ".".join(one(p) for p in re.findall(r'"(?:[^"]|"")*"|`(?:[^`]|``)*`|[^.]+', str(name)))


_AS_IS = {type(None), bool, int, str}


def _plain(v):
    """The Python value `v` stands for: a numpy scalar's (known by its type's module, so numpy is never imported; a datetime64 or
    timedelta64 in microseconds first: in nanoseconds `item()` is an int), a numpy array's list, an Enum's value, None for pandas' NA and NaT."""
    t = type(v)
    if t in _AS_IS:
        return v
    if t.__module__ == "numpy" and hasattr(v, "item"):
        if getattr(v, "ndim", 0):
            return list(v)  # (its items each through here again)
        kind = v.dtype.kind
        return (v.astype("datetime64[us]" if kind == "M" else "timedelta64[us]") if kind in "Mm" else v).item()
    if t.__name__ in ("NAType", "NaTType") and t.__module__.startswith("pandas."):
        return None  # (NaT is a datetime too: asked before one)
    return _plain(v.value) if isinstance(v, enum.Enum) else v


def _is_span(v):
    """Whether `v` is an interval with months as an answer's rows give it: a tuple, ours (`columns.Span`) or pyarrow's `MonthDayNano`."""
    return isinstance(v, tuple) and hasattr(v, "months") and hasattr(v, "nanoseconds")


def _literal(v):
    """A Python value as a SQL literal."""
    v = _plain(v)
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):  # (a float, not a decimal: Pondra reads 0.9 in SQL as DECIMAL, for TPC-H's sake)
        return f"CAST('{v!r}' AS DOUBLE)"
    if isinstance(v, decimal.Decimal):
        return f"CAST('{v}' AS DECIMAL(38, {builtins.max(0, -v.as_tuple().exponent)}))"
    if isinstance(v, _dt.datetime):
        return f"{'TIMESTAMP' if v.tzinfo is None else 'TIMESTAMPTZ'} '{v.isoformat(sep=' ')}'"
    if isinstance(v, _dt.date):
        return f"DATE '{v.isoformat()}'"
    if isinstance(v, _dt.time):
        return f"TIME '{v.isoformat()}'"
    if isinstance(v, _dt.timedelta):
        return f"INTERVAL '{int(v / _dt.timedelta(microseconds=1))} microseconds'"
    if _is_span(v):
        return f"INTERVAL '{v.months} months {v.days} days {decimal.Decimal(v.nanoseconds) / 1000:f} microseconds'"
    if isinstance(v, (list, tuple)):
        return "[" + ", ".join(_literal(x) for x in v) + "]"
    if isinstance(v, (bytes, bytearray, memoryview)):
        return "X'" + bytes(v).hex() + "'"
    if isinstance(v, (str, uuid.UUID, os.PathLike)):
        return "'" + str(v).replace("'", "''") + "'"
    raise TypeError(f"{type(v).__name__} isn't a SQL value here: use numbers, text, True or False, None, bytes, dates, times, Decimals, UUIDs or lists")


# ---------------------------------------------------------------- expressions

class Expr:
    """A column expression: its SQL, and the name its column gets (Polars': the first column in it)."""

    __hash__ = None

    def __init__(self, sql, name=None, over=None):
        self.sql, self.name = sql, name
        self._over = over  # how `.over(…)` places it in a window (None: `sql OVER (…)`)

    def __repr__(self):
        return f"<pondra Expr {self.sql}>"

    def __bool__(self):
        raise TypeError("a pondra expression has no truth value: combine them with & | ~, not and / or / not")

    _text = False  # text for certain (a string value, or text joined to one): `+` joins it, as Polars' does

    def _op(self, op, other, right=False):
        o = expr(other)
        a, b = (o, self) if right else (self, o)
        if op == "+" and (a._text or b._text):
            out = Expr(f"({a.sql} || {b.sql})", a.name or b.name)
            out._text = True
            return out
        return Expr(f"({a.sql} {op} {b.sql})", a.name or b.name)

    def _fn(self, f, *args, name=None):
        return Expr(f"{f}({', '.join([self.sql, *map(_sql, args)])})", name or self.name)

    __add__ = lambda s, o: s._op("+", o)
    __radd__ = lambda s, o: s._op("+", o, True)
    __sub__ = lambda s, o: s._op("-", o)
    __rsub__ = lambda s, o: s._op("-", o, True)
    __mul__ = lambda s, o: s._op("*", o)
    __rmul__ = lambda s, o: s._op("*", o, True)
    __mod__ = lambda s, o: s._op("%", o)
    __rmod__ = lambda s, o: s._op("%", o, True)
    __eq__ = lambda s, o: s._op("=", o)
    __ne__ = lambda s, o: s._op("<>", o)
    __lt__ = lambda s, o: s._op("<", o)
    __le__ = lambda s, o: s._op("<=", o)
    __gt__ = lambda s, o: s._op(">", o)
    __ge__ = lambda s, o: s._op(">=", o)
    __and__ = lambda s, o: s._op("AND", o)
    __rand__ = lambda s, o: s._op("AND", o, True)
    __or__ = lambda s, o: s._op("OR", o)
    __ror__ = lambda s, o: s._op("OR", o, True)
    __invert__ = lambda s: Expr(f"(NOT {s.sql})", s.name)
    __neg__ = lambda s: Expr(f"(- {s.sql})", s.name)
    __abs__ = lambda s: s.abs()
    __pow__ = lambda s, o: Expr(f"power({s.sql}, {expr(o).sql})", s.name)

    def __truediv__(self, o):  # (Polars: always a true division, as a float)
        return Expr(f"(CAST({self.sql} AS DOUBLE) / {expr(o).sql})", self.name)

    def __rtruediv__(self, o):
        return Expr(f"(CAST({expr(o).sql} AS DOUBLE) / {self.sql})", expr(o).name or self.name)

    def __floordiv__(self, o):  # (Polars: toward minus infinity, an integer for integers)
        return _floordiv(self, expr(o), self.name)

    def __rfloordiv__(self, o):
        return _floordiv(expr(o), self, expr(o).name or self.name)

    def alias(self, name):
        out = Expr(self.sql, name, self._over)
        out._text = self._text
        return out

    def cast(self, dtype):
        return Expr(_cast_sql(self.sql, sql_type(dtype)), self.name)

    def is_in(self, values):
        """NULLs on the right are left out (Polars keeps the rows not found; SQL's IN would make a negated one NULL)."""
        if isinstance(values, Frame):
            if values._params or values._sent:  # (as JavaScript's isIn: nothing would bind its $names in the outer query)
                raise ValueError("is_in takes a frame without parameters: its SQL goes inside an expression, which carries none")
            return Expr(f"({self.sql} IN (SELECT v FROM ({values.sql}) AS t(v) WHERE v IS NOT NULL))", self.name)
        vals = [v for v in map(_plain, values) if v is not None]  # (pandas' NA and NaT are None too)
        return Expr(f"({self.sql} IN ({', '.join(_literal(v) for v in vals)}))", self.name) if vals else lit(False).alias(self.name)

    def is_between(self, lower, upper, closed="both"):
        lo, hi = (">=" if closed in ("both", "left") else ">"), ("<=" if closed in ("both", "right") else "<")
        return Expr(f"({self.sql} {lo} {expr(lower).sql} AND {self.sql} {hi} {expr(upper).sql})", self.name)

    def round(self, decimals=0, mode="half_to_even"):
        """Polars' rounding: a half to the even neighbour (SQL's round() goes away from zero)."""
        if mode != "half_to_even":
            return self._fn("round", lit(decimals))
        x, k = f"({self.sql} * {10 ** decimals})", 10 ** decimals
        return Expr(f"(CASE WHEN abs({x} - trunc({x})) = 0.5 THEN 2 * round({x} / 2) ELSE round({x}) END / {k})", self.name)

    def log(self, base=math.e):
        return self._fn("ln") if base == math.e else Expr(f"log({_literal(base)}, {self.sql})", self.name)

    def clip(self, lower=None, upper=None):  # (null stays null: SQL's greatest() skips nulls)
        e = self if lower is None else Expr(f"greatest({self.sql}, {expr(lower).sql})", self.name)
        e = e if upper is None else Expr(f"least({e.sql}, {expr(upper).sql})", self.name)
        return Expr(f"CASE WHEN {self.sql} IS NULL THEN NULL ELSE {e.sql} END", self.name)

    # aggregations (Polars names; `std` and `var` with ddof=1)
    def std(self, ddof=1):
        return self._fn("stddev_samp" if ddof == 1 else "stddev_pop")

    def var(self, ddof=1):
        return self._fn("var_samp" if ddof == 1 else "var_pop")

    # windows
    def over(self, partition_by=None, order_by=None, descending=False):
        """This expression per group of rows (SQL's `OVER (PARTITION BY … ORDER BY …)`)."""
        parts = [c.sql for c in _exprs(partition_by)]
        order = [f"{c.sql} {'DESC' if descending else 'ASC'}" for c in _exprs(order_by)]
        clause = " ".join(x for x in (parts and "PARTITION BY " + ", ".join(parts), order and "ORDER BY " + ", ".join(order)) if x)
        return Expr(self._over(clause, parts) if self._over else f"{self.sql} OVER ({clause})", self.name)

    def shift(self, n=1):
        f = "lag" if n >= 0 else "lead"
        return Expr(f"{f}({self.sql}, {abs(n)})", self.name, lambda w, _: f"{f}({self.sql}, {abs(n)}) OVER ({w})")

    def cum_sum(self):
        return Expr(f"sum({self.sql})", self.name, lambda w, _: f"sum({self.sql}) OVER ({w} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)")

    def rank(self, method="average", descending=False):
        """Rank by this column's values (Polars' methods: average, min, max, dense, ordinal)."""
        way = f"ORDER BY {self.sql} {'DESC' if descending else 'ASC'}"

        def place(_, parts):
            p = f"PARTITION BY {', '.join(parts)} " if parts else ""
            ties = f"count(*) OVER (PARTITION BY {', '.join([*parts, self.sql])})"
            r = {"min": f"rank() OVER ({p}{way})", "dense": f"dense_rank() OVER ({p}{way})", "ordinal": f"row_number() OVER ({p}{way})",
                 "max": f"(rank() OVER ({p}{way}) + {ties} - 1)", "average": f"(rank() OVER ({p}{way}) + ({ties} - 1) / 2.0)"}[method]
            return f"CASE WHEN {self.sql} IS NULL THEN NULL ELSE {r} END"
        return Expr(place("", []), self.name, place)

    # --- verbs from tools/frame_verbs.json (tools/frame_verbs.py --write): don't edit by hand ---
    def not_(self):
        return Expr(f"(NOT {self.sql})", self.name)

    def is_null(self):
        return Expr(f"({self.sql} IS NULL)", self.name)

    def is_not_null(self):
        return Expr(f"({self.sql} IS NOT NULL)", self.name)

    def is_nan(self):
        return Expr(f"isnan({self.sql})", self.name)

    def fill_null(self, value):
        return Expr(f"coalesce({self.sql}, {expr(value).sql})", self.name)

    def fill_nan(self, value):
        return Expr(f"CASE WHEN isnan({self.sql}) THEN {expr(value).sql} ELSE {self.sql} END", self.name)

    def abs(self):
        return Expr(f"abs({self.sql})", self.name)

    def sqrt(self):
        return Expr(f"sqrt({self.sql})", self.name)

    def exp(self):
        return Expr(f"exp({self.sql})", self.name)

    def floor(self):
        return Expr(f"floor({self.sql})", self.name)

    def ceil(self):
        return Expr(f"ceil({self.sql})", self.name)

    def sum(self):
        return Expr(f"sum({self.sql})", self.name)

    def mean(self):
        return Expr(f"avg({self.sql})", self.name)

    def min(self):
        return Expr(f"min({self.sql})", self.name)

    def max(self):
        return Expr(f"max({self.sql})", self.name)

    def count(self):
        return Expr(f"count({self.sql})", self.name)

    def n_unique(self):
        return Expr(f"count(DISTINCT {self.sql}) + coalesce(max(CASE WHEN {self.sql} IS NULL THEN 1 ELSE 0 END), 0)", self.name)

    def first(self):
        return Expr(f"first_value({self.sql})", self.name)

    def last(self):
        return Expr(f"last_value({self.sql})", self.name)

    def median(self):
        return Expr(f"median({self.sql})", self.name)

    def quantile(self, q):
        return Expr(f"approx_percentile_cont({_literal(q)}) WITHIN GROUP (ORDER BY {self.sql})", self.name)

    def any(self):
        return Expr(f"bool_or({self.sql})", self.name)

    def all(self):
        return Expr(f"bool_and({self.sql})", self.name)
    # --- end of the verbs from tools/frame_verbs.json ---

    @property
    def str(self):
        return _Str(self)

    @property
    def dt(self):
        return _Dt(self)


def _replacement(value, literal):
    """A replacement text as Polars writes it (`$1` or `${1}` is a group, `$0` the whole match, `$$` a `$`; all of it text
    where `literal`), as `regexp_replace` reads one: `\\1`, `\\&`, and a backslash doubled. An expression stays as it is."""
    if isinstance(value, Expr):
        return value

    def one(m):
        if m[0] in ("\\", "$$"):
            return "\\\\" if m[0] == "\\" else "$"
        n = m[1] or m[2]
        if not re.fullmatch("[0-9]", n):
            raise ValueError(f"replace: {m[0]} in {value!r} names a group by a word; write its number in braces, as ${{1}}")
        return "\\&" if n == "0" else "\\" + n
    return re.sub(r"\\" if literal else r"\\|\$\$|\$\{(\w+)\}|\$(\w+)", one, value)


class _Str:
    """`.str`: text functions, with Polars' names. A pattern's `.` stops at a newline, as Polars' does (the flag `p`)."""

    def __init__(self, e):
        self.e = e

    def _f(self, f, *args):
        return self.e._fn(f, *[lit(a) if not isinstance(a, Expr) else a for a in args])

    def contains(self, pattern, literal=False):
        return Expr(f"(strpos({self.e.sql}, {_literal(pattern)}) > 0)", self.e.name) if literal else self._f("regexp_like", pattern, "p")

    def replace(self, pattern, value, literal=False):
        return self._f("regexp_replace", re.escape(pattern) if literal else pattern, _replacement(value, literal), "p")

    def replace_all(self, pattern, value, literal=False):
        return self._f("regexp_replace", re.escape(pattern) if literal else pattern, _replacement(value, literal), "gp")

    def slice(self, offset, length=None):
        return self._f("substr", offset + 1) if length is None else self._f("substr", offset + 1, length)

    def strip_chars(self, characters=None):
        return self._f("trim") if characters is None else Expr(f"btrim({self.e.sql}, {_literal(characters)})", self.e.name)

    def to_date(self, format=None):
        return self._f("to_date") if format is None else self._f("to_date", format)

    def to_datetime(self, format=None):
        at = self._f("to_timestamp") if format is None else self._f("to_timestamp", format)
        return Expr(f"CAST({at.sql} AS TIMESTAMP)", self.e.name)  # (a clock with no zone, as Polars' is)

    # --- verbs from tools/frame_verbs.json (tools/frame_verbs.py --write): don't edit by hand ---
    def to_lowercase(self):
        return Expr(f"lower({self.e.sql})", self.e.name)

    def to_uppercase(self):
        return Expr(f"upper({self.e.sql})", self.e.name)

    def len_chars(self):
        return Expr(f"character_length({self.e.sql})", self.e.name)

    def len_bytes(self):
        return Expr(f"octet_length({self.e.sql})", self.e.name)

    def starts_with(self, prefix):
        return Expr(f"starts_with({self.e.sql}, {expr(prefix).sql})", self.e.name)

    def ends_with(self, suffix):
        return Expr(f"ends_with({self.e.sql}, {expr(suffix).sql})", self.e.name)

    def split(self, by):
        return Expr(f"string_to_array({self.e.sql}, {expr(by).sql})", self.e.name)
    # --- end of the verbs from tools/frame_verbs.json ---


class _Dt:
    """`.dt`: date and time functions, with Polars' names."""

    UNITS = {"us": "microsecond", "ms": "millisecond", "s": "second", "m": "minute", "h": "hour", "d": "day", "w": "week", "mo": "month", "q": "quarter", "y": "year"}

    def __init__(self, e):
        self.e = e

    def truncate(self, every):
        """Down to the start of its `every`: "1h", "15m", "1d", "1mo"…"""
        n, unit = re.fullmatch(r"(\d+)([a-z]+)", every).groups()
        unit = self.UNITS[unit]
        if n == "1":
            return Expr(f"date_trunc('{unit}', {self.e.sql})", self.e.name)
        return Expr(f"date_bin(INTERVAL '{n} {unit}s', {self.e.sql}, TIMESTAMP '1970-01-01')", self.e.name)

    def epoch(self, time_unit="us"):
        # The microseconds since 1970 in integers, then whole units floored as Polars floors them (a float would round
        # a fraction now, `casts::Rounds`; a time before 1970 floors, not cut toward 0). A zoned time keeps its instant.
        u = f"arrow_cast(arrow_cast({self.e.sql}, 'Timestamp(Microsecond, None)'), 'Int64')"
        if time_unit == "us":
            return Expr(u, self.e.name)
        if time_unit == "ns":
            return Expr(f"{u} * 1000", self.e.name)
        d = {"s": 1_000_000, "ms": 1_000}[time_unit]
        return Expr(f"({u} - (({u} % {d}) + {d}) % {d}) / {d}", self.e.name)

    # --- verbs from tools/frame_verbs.json (tools/frame_verbs.py --write): don't edit by hand ---
    def year(self):
        return Expr(f"CAST(pondra_truncate(date_part('year', {self.e.sql})) AS BIGINT)", self.e.name)

    def month(self):
        return Expr(f"CAST(pondra_truncate(date_part('month', {self.e.sql})) AS BIGINT)", self.e.name)

    def day(self):
        return Expr(f"CAST(pondra_truncate(date_part('day', {self.e.sql})) AS BIGINT)", self.e.name)

    def hour(self):
        return Expr(f"CAST(pondra_truncate(date_part('hour', {self.e.sql})) AS BIGINT)", self.e.name)

    def minute(self):
        return Expr(f"CAST(pondra_truncate(date_part('minute', {self.e.sql})) AS BIGINT)", self.e.name)

    def second(self):
        return Expr(f"CAST(pondra_truncate(date_part('second', {self.e.sql})) AS BIGINT)", self.e.name)

    def quarter(self):
        return Expr(f"CAST(pondra_truncate(date_part('quarter', {self.e.sql})) AS BIGINT)", self.e.name)

    def ordinal_day(self):
        return Expr(f"CAST(pondra_truncate(date_part('doy', {self.e.sql})) AS BIGINT)", self.e.name)

    def weekday(self):
        return Expr(f"CAST(pondra_truncate((date_part('dow', {self.e.sql}) + 6) % 7 + 1) AS BIGINT)", self.e.name)

    def date(self):
        return Expr(f"CAST({self.e.sql} AS DATE)", self.e.name)

    def strftime(self, format):
        return Expr(f"to_char({self.e.sql}, {_literal(format)})", self.e.name)
    # --- end of the verbs from tools/frame_verbs.json ---


def col(name):
    """A column: `col("amount")`, `col("s.amount")` (of the table called s), `col("*")`."""
    return Expr(_ident(name), None if name == "*" else str(name).split(".")[-1])


def measure(name):
    """A view's measure, worked out at the step's own grain: `db.table("sales").group_by("region").agg(measure("revenue"))`
    is `SELECT region, MEASURE(revenue) AS revenue FROM sales GROUP BY region` (ADR-065)."""
    return Expr(f"MEASURE({_ident(name)})", str(name).split(".")[-1])


def lit(value):
    if isinstance(value, Expr):
        return value
    out = Expr(_literal(value), "literal")
    out._text = isinstance(value, str)
    return out


def sql_expr(sql):
    """A SQL expression as it is, `AS name` included: `sql_expr("CASE WHEN qty > 10 THEN 'big' END AS size")`."""
    m = re.fullmatch(r"(?is)\s*(.+?)\s+AS\s+(\"(?:[^\"]|\"\")+\"|[A-Za-z_][A-Za-z0-9_]*)\s*", sql)
    if m and _balanced(m.group(1)):
        name = m.group(2)
        return Expr(f"({m.group(1)})", name[1:-1].replace('""', '"') if name.startswith('"') else name.lower())
    return Expr(f"({sql.strip()})", sql.strip().lower() if _WORD.match(sql.strip()) else None)


def _balanced(s):
    """No `AS` inside parentheses or a CASE: the last `AS` is the alias's."""
    depth = 0
    for ch in re.sub(r"'(?:[^']|'')*'", "''", s):
        depth += {"(": 1, ")": -1}.get(ch, 0)
        if depth < 0:
            return False
    return depth == 0 and not re.search(r"(?i)\bCASE\b(?!.*\bEND\b)", s)


def len():  # noqa: A001 (Polars' name)
    """The number of rows (in each group): `count(*)`."""
    return Expr("count(*)", "len")


def when(condition):
    return _When([], expr(condition, sql=True))


class _When:
    def __init__(self, done, cond):
        self.done, self.cond = done, cond

    def then(self, value):
        return _Then(self.done + [(self.cond, expr(value))])


class _Then(Expr):
    def __init__(self, cases, otherwise=None):
        self.cases = cases
        body = " ".join(f"WHEN {c.sql} THEN {v.sql}" for c, v in cases)
        super().__init__(f"CASE {body}{' ELSE ' + otherwise.sql if otherwise is not None else ''} END", cases[0][1].name)

    def when(self, condition):
        return _When(self.cases, expr(condition, sql=True))

    def otherwise(self, value):
        return _Then(self.cases, expr(value))


class _Functions:
    """`pondra.fn.slug(col("title"))`: a call of one of the lake's functions (`CREATE FUNCTION`,
    `@db.function`) — or any SQL function — in a frame's expression; `pondra.fn("ops.slug", x)`
    for one in a schema. Arguments are expressions or values."""

    def __call__(self, name, *args):
        es = [a if isinstance(a, Expr) else None for a in args]
        return Expr(f"{name}({', '.join(_sql(a) for a in args)})", next((e.name for e in es if e is not None), name.split(".")[-1]))

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return lambda *args: self(name, *args)


fn = _Functions()


def coalesce(*exprs):
    es = [expr(e) for e in exprs]
    return Expr(f"coalesce({', '.join(e.sql for e in es)})", es[0].name)


def _floordiv(a, b, name):
    """a // b as Python and Polars have it: rounded toward minus infinity, and of a's and b's type
    (a - a mod b, the modulo taking b's sign, is an exact multiple of b)."""
    return Expr(f"(({a.sql}) - ((({a.sql}) % ({b.sql})) + ({b.sql})) % ({b.sql})) / ({b.sql})", name)


def concat_str(exprs, separator=""):
    es = [expr(e) for e in exprs]
    return Expr(f"concat_ws({_literal(separator)}, {', '.join(e.sql for e in es)})", es[0].name)


for _f in ("sum", "mean", "min", "max", "count", "n_unique", "median", "first", "last"):
    globals()[_f] = (lambda f: lambda name: getattr(col(name), f)())(_f)


def all():  # noqa: A001 (Polars' name)
    return col("*")


def expr(x, sql=False):
    """An expression from what a method was given: itself, a SQL snippet (a string, `sql`), a value."""
    if isinstance(x, Expr):
        return x
    if sql and isinstance(x, str):
        return sql_expr(x)
    return lit(x)


def _column(x):
    """A string names a column where Polars' would (`select("a")`); one that isn't a plain name is SQL."""
    if isinstance(x, str):
        return col(x) if _WORD.match(x) or x == "*" else sql_expr(x)
    return expr(x)


def _exprs(xs):
    if xs is None:
        return []
    return [_column(x) for x in (xs if isinstance(xs, (list, tuple)) else [xs])]


def _sql(x):
    return x.sql if isinstance(x, Expr) else _literal(x)


def _named(e):
    return f"{e.sql} AS {_quote(e.name)}" if e.name and e.sql != _ident(e.name) else e.sql


SQL_TYPES = {"int8": "TINYINT", "int16": "SMALLINT", "int32": "INT", "int64": "BIGINT", "uint8": "TINYINT UNSIGNED", "uint16": "SMALLINT UNSIGNED",
             "uint32": "INT UNSIGNED", "uint64": "BIGINT UNSIGNED", "float32": "REAL", "float64": "DOUBLE", "utf8": "VARCHAR", "string": "VARCHAR",
             "str": "VARCHAR", "boolean": "BOOLEAN", "bool": "BOOLEAN", "date": "DATE", "datetime": "TIMESTAMP", "int": "BIGINT", "float": "DOUBLE"}


def sql_type(t):
    """A SQL type from a Polars dtype, a Python type, or SQL itself: `pl.Int64`, `int`, "BIGINT"."""
    name = getattr(t, "__name__", None) or str(t)
    return SQL_TYPES.get(name.split("(")[0].lower(), name)


# A cast to one of these drops a fraction toward zero, as Polars and PySpark cast (`pondra_truncate`); SQL's
# own CAST rounds it (invariant 293). JavaScript's frames write the same text (`castSql`).
INTEGER_SQL = ("TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT")


def _cast_sql(x, sql_t):
    """`x` cast to the SQL type `sql_t` (from `sql_type`): an integer type truncates, any other is a plain CAST."""
    words = sql_t.replace("(", " ").split()  # (TINYINT UNSIGNED is an integer too; DECIMAL(10, 2) is not)
    if words and words[0].upper() in INTEGER_SQL:
        return f"CAST(pondra_truncate({x}) AS {sql_t})"
    return f"CAST({x} AS {sql_t})"


# ---------------------------------------------------------------- frames

_INET = b"pondra.inet"


def _marked(field):
    return (field.metadata or {}).get(b"ARROW:extension:name") == _INET


def _shown_type(field):
    """The type `field` has once its addresses are text, at any depth (inside a list, a struct or a map too); None when
    no address is marked in it, so a table's schema alone says whether it needs any work."""
    import pyarrow as pa
    if _marked(field):
        return pa.string()
    t = field.type
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        inner = _shown_type(t.value_field)
        if inner is None:
            return None
        vf = pa.field(t.value_field.name, inner, t.value_field.nullable)
        if pa.types.is_fixed_size_list(t):
            return pa.list_(vf, t.list_size)
        return pa.large_list(vf) if pa.types.is_large_list(t) else pa.list_(vf)
    if pa.types.is_struct(t):
        kids = [t.field(i) for i in range(t.num_fields)]
        shown = [_shown_type(k) for k in kids]
        if builtins.all(s is None for s in shown):
            return None
        return pa.struct([k if s is None else pa.field(k.name, s, k.nullable) for k, s in zip(kids, shown)])
    if pa.types.is_map(t):
        k, i = t.key_field, t.item_field
        ks, its = _shown_type(k), _shown_type(i)
        if ks is None and its is None:
            return None
        kf = k if ks is None else pa.field(k.name, ks, k.nullable)
        itf = i if its is None else pa.field(i.name, its, i.nullable)
        return pa.map_(kf, itf, keys_sorted=t.keys_sorted)
    return None


def _installed(package, what):
    """A package the client hands rows to and doesn't need itself, or what to install for `what`."""
    try:
        return importlib.import_module(package)
    except ImportError:
        raise ImportError(f"{what} needs {package}: pip install {package} (rows() works without it)") from None


def _shown(table):
    """A table as its values are read (`rows()`, `to_pandas()`, a cursor's rows): an address (INET), at any depth (in a
    list, a struct or a map too), is its text, as every other answer gives it. A table asked for as Arrow keeps its type,
    so it goes back into the lake as it was. A table with no address in its schema comes back as it is, untouched."""
    import pyarrow as pa
    types = [_shown_type(f) for f in table.schema]
    if builtins.all(t is None for t in types):
        return table
    fields, columns = [], []
    for f, t, col in zip(table.schema, types, table.columns):
        if t is None:
            fields.append(f)
            columns.append(col)
        else:
            fields.append(pa.field(f.name, t, f.nullable))
            columns.append(pa.array(Answer(table=pa.table([col], schema=pa.schema([f]))).columns()[0], t))
    return pa.Table.from_arrays(columns, schema=pa.schema(fields, metadata=table.schema.metadata))


class Frame:
    """A query that hasn't run yet: Polars' LazyFrame, over a lake. `frame.sql` is the statement."""

    def __init__(self, con, query, ctes=None, rel=None, params=None, sent=None, scopes=(), table=None, order=None):
        self._con, self._query, self._ctes, self._rel = con, query, dict(ctes or {}), rel
        self._params, self._sent, self._scopes, self._table = dict(params or {}), dict(sent or {}), scopes, table
        self._order = order  # (the sort in effect: [(SQL, the column it names)]; SQL drops a CTE's ORDER BY)
        self._schema = None

    # what it is
    @property
    def sql(self):
        """The one SQL statement this frame is: each step a CTE."""
        if not self._ctes:
            return _numbered(self._query)
        ours = ",\n     ".join(f"{n} AS ({q})" for n, q in self._ctes.items())
        m = re.match(r"(?is)\s*(?:(?:--[^\n]*\n|/\*.*?\*/)\s*)*WITH\s+(RECURSIVE\s+)?", self._query)
        if m:  # (SQL with a WITH of its own: ours go first in it)
            return _numbered(f"WITH {m.group(1) or ''}{ours},\n     {self._query[m.end():]}")
        return _numbered(f"WITH {ours}\n{self._query}")

    def __repr__(self):
        return f"<pondra Frame\n{self.sql}\n>"

    def _repr_html_(self):  # (a notebook shows the first rows, as DuckDB's relations do)
        import importlib.util
        first = self._first(20)
        if not builtins.all(importlib.util.find_spec(m) for m in ("pyarrow", "pandas")):  # (`all` here is Polars' all())
            import html
            return "<pre>" + html.escape(self._con._frame_rows(first, format="table")) + "</pre>"
        return first.to_pandas()._repr_html_()

    def _statement(self):
        """Is this a statement rather than a query (`EXPLAIN …`, `SHOW …`)? It runs as it is:
        nothing can be built on it."""
        return re.match(r"(?is)\s*(?:(?:--[^\n]*\n|/\*.*?\*/)\s*)*(EXPLAIN|SHOW|DESCRIBE|DESC|SUMMARIZE)\b", self._query) is not None and not self._ctes

    def _first(self, n):
        return self if self._statement() or self._measures() == "cut" else self.limit(n)

    def _measures(self):
        """Is this one SELECT with measures and an ORDER BY of its own (`… AS MEASURE m … ORDER BY m`)? The node takes its LIMIT
        in it alone, not around it (a view with measures has neither). "sorted", or "cut" where it has a LIMIT already."""
        return None if self._ctes else _sorted_measures(self._query)

    @property
    def schema(self):
        """Its columns and their types (a pyarrow schema): the query planned, not run (a statement, `SHOW …`, is run)."""
        if self._schema is None:
            self._schema = (self if self._statement() else self._step(lambda r: f"SELECT * FROM {r} LIMIT 0")).collect().schema
        return self._schema

    @property
    def columns(self):
        return self.schema.names

    # building
    def _with(self, query, ctes=None, **kw):
        k = dict(params=self._params, sent=self._sent, scopes=self._scopes)
        k.update(kw)
        return Frame(self._con, query, self._ctes if ctes is None else ctes, **k)

    def _kept(self, names=None):
        """The sort, if every column it names is still there (`names`: the step's columns; None: all)."""
        return self._order if self._order and (names is None or all_(n in names for _, n in self._order)) else None

    def _as_rel(self, ctes):
        """A name that stands for this frame in the next step (a new CTE unless it is one already)."""
        if self._rel:
            return self._rel
        name = f"_{_MARK}{next(_ids)}"
        ctes[name] = self._query
        return name

    def _step(self, build, order=None, tail=""):
        """The next step: `build(rel)`, then the sort it keeps (`order`: SQL puts it in each step
        again), then `tail` (a LIMIT)."""
        ctes = dict(self._ctes)
        rel = self._as_rel(ctes)
        by = f" ORDER BY {', '.join(o for o, _ in order)}" if order else ""
        q = build(rel)
        # (a sort alone is its input read in order: the next step reads that input, in that order)
        return self._with(q + by + tail, ctes, order=order, rel=rel if q == f"SELECT * FROM {rel}" and not tail else None)

    def _joined(self, other):
        """Both frames' steps, parameters and data, for a step that reads both."""
        for k, v in other._params.items():
            if self._params.get(k, v) != v:
                raise ValueError(f"${k} has two values")
        ctes = {**self._ctes, **other._ctes}
        return ctes, dict(params={**self._params, **other._params}, sent={**self._sent, **other._sent}, scopes=self._scopes + other._scopes)

    # rows and columns
    def select(self, *exprs, **named):
        es = _exprs(_flat(exprs)) + [expr(v, sql=True).alias(k) for k, v in named.items()]
        keep = self._kept(None if any(e.sql == "*" for e in es) else {e.name for e in es})
        return self._step(lambda r: _firsts(f"SELECT {', '.join(map(_named, es))} FROM {r}", self._order), keep)

    def with_columns(self, *exprs, **named):
        """New columns, or new values of old ones where they are (Polars': SQL snippets need `AS name`)."""
        es = [expr(e, sql=True) for e in _flat(exprs)] + [expr(v, sql=True).alias(k) for k, v in named.items()]
        if any(not e.name for e in es):
            raise ValueError("with_columns: each expression needs a name (.alias(…), or AS name in SQL)")
        have = {c.lower(): c for c in self.columns}
        replace = [f"{e.sql} AS {_quote(have[e.name.lower()])}" for e in es if e.name.lower() in have]
        new = [f"{e.sql} AS {_quote(e.name)}" for e in es if e.name.lower() not in have]
        star = f"* REPLACE ({', '.join(replace)})" if replace else "*"
        return self._step(lambda r: f"SELECT {', '.join([star, *new])} FROM {r}", self._kept())

    with_column = with_columns

    def filter(self, *predicates):
        conds = [expr(p, sql=True).sql for p in _flat(predicates)]
        return self._step(lambda r: f"SELECT * FROM {r} WHERE {' AND '.join(conds)}", self._kept())

    where = filter

    def drop(self, *columns):
        gone = _flat(columns)
        keep = self._order if self._order and not any_(n in gone for _, n in self._order) else None
        return self._step(lambda r: f"SELECT * EXCLUDE ({', '.join(map(_quote, gone))}) FROM {r}", keep)

    def rename(self, mapping):
        have = self.columns
        cols = [f"{_quote(c)} AS {_quote(mapping[c])}" if c in mapping else _quote(c) for c in have]
        return self._step(lambda r: f"SELECT {', '.join(cols)} FROM {r}", self._kept(set(have) - set(mapping)))

    def cast(self, dtypes):
        casts = ", ".join(f"{_cast_sql(_quote(c), sql_type(t))} AS {_quote(c)}" for c, t in dtypes.items())
        return self._step(lambda r: f"SELECT * REPLACE ({casts}) FROM {r}", self._kept())

    def sort(self, by, *more, descending=False, nulls_last=False):
        keys = _exprs(_flat([by, *more]))
        desc = descending if isinstance(descending, (list, tuple)) else [descending] * builtins.len(keys)
        last = nulls_last if isinstance(nulls_last, (list, tuple)) else [nulls_last] * builtins.len(keys)
        order = [(f"{k.sql} {'DESC' if d else 'ASC'} NULLS {'LAST' if n else 'FIRST'}", k.name) for k, d, n in zip(keys, desc, last)]
        return self._step(lambda r: f"SELECT * FROM {r}", order)

    def limit(self, n=5):
        if self._measures() == "sorted":
            return self._with(f"{self._query.rstrip()}\nLIMIT {int(n)}", {}, order=self._order)
        return self._step(lambda r: f"SELECT * FROM {r}", self._kept(), f" LIMIT {int(n)}")

    head = limit

    def tail(self, n=5):
        """The last rows of a sorted frame, in its order."""
        if not self._order:
            raise ValueError("tail: a frame has no last row until it is sorted (sort it first)")
        last = self._step(lambda r: f"SELECT * FROM {r}", _reversed(self._order), f" LIMIT {int(n)}")
        return last._step(lambda r: f"SELECT * FROM {r}", self._order)

    def unique(self, subset=None, keep="any", maintain_order=False):
        """The distinct rows, or, with `subset`, one row per distinct value of those columns. `keep`:
        "any" (the engine's pick), "first" or "last" (the row of each value first or last in the sort),
        or "none" (only the values that occur once). `first`, `last` and `maintain_order` need a sorted
        frame: a frame has no first or last row until it is sorted."""
        if keep not in ("any", "first", "last", "none"):
            raise ValueError(f"unique(keep={keep!r}): any, first, last or none")
        if keep == "any" and not maintain_order:  # (the engine's pick, as it always was)
            if subset is None:
                return self._step(lambda r: f"SELECT DISTINCT * FROM {r}")
            keys = ", ".join(e.sql for e in _exprs(subset))
            return self._step(lambda r: f"SELECT DISTINCT ON ({keys}) * FROM {r}")
        if keep in ("first", "last") and not self._order:
            raise ValueError(f"unique(keep={keep!r}): a frame has no row order until it is sorted (sort it first, or keep='any')")
        if maintain_order and not self._order:
            raise ValueError("unique(maintain_order=True): a frame has no row order until it is sorted (sort it first)")
        keys = ", ".join(e.sql for e in _exprs(subset)) if subset is not None else ", ".join(_quote(c) for c in self.columns)
        # (a window keeps one row of each value: DISTINCT ON wants its ORDER BY to begin with its keys,
        # which a sort by other columns doesn't, so a sorted frame takes each value's row in its sort)
        if keep == "none":
            pick = f"count(*) OVER (PARTITION BY {keys})"
        else:
            order = _reversed(self._order) if keep == "last" else self._order
            pick = f"row_number() OVER (PARTITION BY {keys} ORDER BY {', '.join(o for o, _ in order)})"
        return self._step(lambda r: f"SELECT * EXCLUDE (__pondra_n) FROM (SELECT *, {pick} AS __pondra_n FROM {r}) WHERE __pondra_n = 1", self._kept())

    def sample(self, n=None, fraction=None, seed=None):
        """`n` rows, or about `fraction` of them, at random; with a `seed`, the same ones every time
        (chosen by a hash of the seed and each row's values)."""
        if seed is None:
            pick = "random()"
        else:
            values = ", ".join(f"CAST({_quote(c)} AS VARCHAR)" for c in self.columns)
            pick = f"md5(concat_ws('|', {_literal(str(seed))}, {values}))"
        if n is not None:
            return self._step(lambda r: f"SELECT * FROM {r} ORDER BY {pick} LIMIT {int(n)}")
        if seed is None:
            return self._step(lambda r: f"SELECT * FROM {r} WHERE random() < {float(fraction)}", self._kept())
        cut = format(builtins.min(int(float(fraction) * 16 ** 8), 16 ** 8 - 1), "08x")  # (the hash's first 8 hex digits, as a number below the fraction's)
        return self._step(lambda r: f"SELECT * FROM {r} WHERE substr({pick}, 1, 8) < {_literal(cut)}", self._kept())

    def fill_null(self, value):
        """Nulls in every column of the value's kind (numbers, text, true/false, dates) become it."""
        import pyarrow.types as t
        kind = {bool: t.is_boolean, int: lambda x: t.is_integer(x) or t.is_floating(x) or t.is_decimal(x), float: lambda x: t.is_floating(x) or t.is_decimal(x),
                str: lambda x: t.is_string(x) or t.is_large_string(x) or t.is_string_view(x)}.get(type(value), t.is_temporal)
        cols = [f.name for f in self.schema if kind(f.type)]
        if not cols:
            return self
        fills = ", ".join(f"coalesce({_quote(c)}, {_literal(value)}) AS {_quote(c)}" for c in cols)
        return self._step(lambda r: f"SELECT * REPLACE ({fills}) FROM {r}", self._kept())

    def drop_nulls(self, subset=None):
        cols = _flat([subset]) if subset is not None else self.columns
        return self._step(lambda r: f"SELECT * FROM {r} WHERE {' AND '.join(f'{_quote(c)} IS NOT NULL' for c in cols)}", self._kept())

    def group_by(self, *keys, maintain_order=False):
        if maintain_order:  # (a GROUP BY promises no order: refused by name, not ignored)
            raise ValueError("group_by(maintain_order=True): groups come in no particular order here; sort the result by its keys (.sort(...))")
        return GroupBy(self, _exprs(_flat(keys)))

    def rollup(self, *keys):
        """Groups by the keys and by each shorter list of them, down to one row for everything (`GROUP BY ROLLUP`):
        `rollup("country", "city").agg(…)` has a row a city, a row a country (its city null) and the total."""
        return GroupBy(self, _exprs(_flat(keys)), "ROLLUP")

    def cube(self, *keys):
        """Groups by every choice of the keys (`GROUP BY CUBE`)."""
        return GroupBy(self, _exprs(_flat(keys)), "CUBE")

    def pivot(self, on, index=None, values=None, aggregate_function=None, on_columns=None):
        """A column for each value of `on`, a row for each of `index`, and in the cells `aggregate_function` of `values`
        ("sum", "mean", "min", "max", "median" or "count"): `pivot("item", index="city", values="qty",
        aggregate_function="sum")`. `index` is every other column unless given. The columns are `on`'s values now, which
        this asks for, or the ones you name in `on_columns`. A cell with no rows is null, a sum too, and 0 for a count. (Polars' `pivot`.)"""
        if aggregate_function not in _PIVOTS:
            raise ValueError(f"pivot(aggregate_function={aggregate_function!r}): one of {', '.join(_PIVOTS)}, for the rows that share a cell")
        given = _flat([values]) if values is not None else None
        keys = _flat([index]) if index is not None else [c for c in self.columns if c != on and c not in (given or [])]
        cells = given if given is not None else [c for c in self.columns if c != on and c not in keys]
        if on_columns is None:
            # (each value and the name of its column: the text SQL makes of it, so JavaScript's columns have the same names)
            asked = self.select(f"{_quote(on)} AS v", f"CAST({_quote(on)} AS VARCHAR) AS n").filter("v IS NOT NULL").unique().sort("v")
            across = [(r["v"], r["n"]) for r in asked.rows()]
        else:
            across = [(x, str(x).lower() if isinstance(x, bool) else str(x)) for x in on_columns]
        picked = [f"{_PIVOTS[aggregate_function]}({_quote(v)}) FILTER (WHERE {_quote(on)} = {_literal(x)}) AS {_quote(n if builtins.len(cells) == 1 else f'{v}_{n}')}"
                  for v in cells for x, n in across]
        group = f" GROUP BY {', '.join(map(_quote, keys))}" if keys else ""
        return self._step(lambda r: f"SELECT {', '.join([*map(_quote, keys), *picked])} FROM {r}{group}")

    def unpivot(self, on=None, index=None, variable_name="variable", value_name="value"):
        """The columns `on` as rows, one a column: its name in `variable_name` and its value in `value_name`, beside the
        `index` columns. `on` is every column that isn't in `index` unless given. (Polars' `unpivot`.)"""
        keys = _flat([index]) if index is not None else []
        cols = _flat([on]) if on is not None else [c for c in self.columns if c not in keys]
        row = lambda c, r: f"SELECT {', '.join([*map(_quote, keys), f'{_literal(c)} AS {_quote(variable_name)}', f'{_quote(c)} AS {_quote(value_name)}'])} FROM {r}"
        return self._step(lambda r: " UNION ALL ".join(row(c, r) for c in cols))

    def explode(self, *columns):
        """A row for each item of a list column (SQL's `unnest`), several of them side by side. A row whose list is null
        stays, with a null; one whose list is empty goes. (Polars' `explode`.)"""
        items = [f"unnest(CASE WHEN {c} IS NULL THEN [NULL] ELSE {c} END) AS {c}" for c in map(_quote, _flat(columns))]
        return self._step(lambda r: f"SELECT * REPLACE ({', '.join(items)}) FROM {r}")

    def join(self, other, on=None, how="inner", left_on=None, right_on=None, suffix="_right"):
        """Polars' join: the key once (inner, left, right), both kept (full), the right side's other
        columns with `suffix` where names clash."""
        how = "full" if how == "outer" else how  # (its other name)
        ctes, kw = self._joined(other)
        lr, rr = self._as_rel(ctes), other._as_rel(ctes)
        lk, rk = _flat([left_on or on or []]), _flat([right_on or on or []])
        n = next(_ids)
        l, r = f"_l{_MARK}{n}", f"_r{_MARK}{n}"
        cond = " AND ".join(f"{l}.{_quote(a)} = {r}.{_quote(b)}" for a, b in zip(lk, rk)) or "TRUE"
        if how in ("semi", "anti"):
            return self._with(f"SELECT {l}.* FROM {lr} AS {l} LEFT {how.upper()} JOIN {rr} AS {r} ON {cond}", ctes, **kw)
        lcols, rcols = self.columns, other.columns
        if how == "right":  # (the right side's keys, the left's other columns first)
            left = [f"{l}.{_quote(c)}" for c in lcols if c not in lk]
            right = [f"{r}.{_quote(c)} AS {_quote(c + suffix if c in lcols and c not in rk else c)}" for c in rcols]
        else:
            left = [f"{l}.*"]
            keep = [c for c in rcols if how in ("full", "cross") or c not in rk]
            right = [f"{r}.{_quote(c)} AS {_quote(c + suffix if c in lcols else c)}" for c in keep]
        kind = {"inner": "JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL JOIN", "cross": "CROSS JOIN"}[how]
        on_ = "" if how == "cross" else f" ON {cond}"
        return self._with(f"SELECT {', '.join(left + right)} FROM {lr} AS {l} {kind} {rr} AS {r}{on_}", ctes, **kw)

    def union(self, other, distinct=True):
        """The rows of both, each once (SQL's `UNION`); `distinct=False` keeps repeats (`UNION ALL`,
        as `pondra.concat` does)."""
        return self._set(other, "UNION" if distinct else "UNION ALL")

    def intersect(self, other):
        """The rows in both (SQL's `INTERSECT`)."""
        return self._set(other, "INTERSECT")

    def except_(self, other):
        """The rows not in `other` (SQL's `EXCEPT`)."""
        return self._set(other, "EXCEPT")

    def _set(self, other, op):
        ctes, kw = self._joined(other)
        lr, rr = self._as_rel(ctes), other._as_rel(ctes)
        return self._with(f"SELECT * FROM {lr} {op} SELECT * FROM {rr}", ctes, **kw)

    def join_asof(self, other, on=None, left_on=None, right_on=None, by=None, by_left=None, by_right=None, strategy="backward", suffix="_right"):
        """Each row with the right side's nearest earlier (backward) or later (forward) row by `on`,
        within `by` (SQL's ASOF JOIN)."""
        ctes, kw = self._joined(other)
        lr, rr = self._as_rel(ctes), other._as_rel(ctes)
        lo, ro = left_on or on, right_on or on
        bl, br = _flat([by_left or by or []]), _flat([by_right or by or []])
        n = next(_ids)
        l, r = f"_l{_MARK}{n}", f"_r{_MARK}{n}"
        op = {"backward": ">=", "forward": "<="}[strategy]
        lcols = self.columns
        right = [f"{r}.{_quote(c)} AS {_quote(c + suffix if c in lcols else c)}" for c in other.columns if c not in br and c != ro]
        on_ = (" ON " + " AND ".join(f"{l}.{_quote(a)} = {r}.{_quote(b)}" for a, b in zip(bl, br))) if bl else ""
        return self._with(f"SELECT {', '.join([f'{l}.*'] + right)} FROM {lr} AS {l} ASOF JOIN {rr} AS {r} MATCH_CONDITION ({l}.{_quote(lo)} {op} {r}.{_quote(ro)}){on_}", ctes, **kw)

    # results
    def collect(self):
        """Run it: a pyarrow Table."""
        _installed("pyarrow", "collect()")
        return self._con._frame_rows(self).table()

    to_arrow = collect

    def to_arrow_reader(self):
        """Run it: a pyarrow RecordBatchReader, each batch read from the node as it is taken, so an answer larger than memory goes
        through a program a batch at a time. The query ends when the reader is closed or let go."""
        _installed("pyarrow", "to_arrow_reader()")
        return self._con._frame_reader(self)

    def __arrow_c_stream__(self, requested_schema=None):
        """Arrow's own way to hand rows from one library to another (its PyCapsule interface), so that whatever takes Arrow data takes a
        frame: `pyarrow.table(frame)`, `polars.DataFrame(frame)`, `duckdb.sql("FROM frame")`, `pandas.DataFrame.from_arrow(frame)`."""
        return self.to_arrow_reader().__arrow_c_stream__(requested_schema)

    def to_pandas(self):
        _installed("pandas", "to_pandas()")
        return _shown(self.collect()).to_pandas()

    def to_polars(self):
        return _installed("polars", "to_polars()").from_arrow(_shown(self.collect()))

    def rows(self):
        """Its rows, as dicts of Python's values."""
        return self._con._frame_rows(self).dicts()

    def rows_behind(self, where=None, limit=None, **cell):
        """The rows behind this frame's numbers: `WITH q AS (<this query>) SELECT * FROM pondra.rows_behind(q.*)`, the cell's keywords
        and `where` as its WHERE, `limit` as its LIMIT. Each aggregate column of the frame is a measure of its own rows."""
        from .client import _cell_condition
        conditions = [_cell_condition(k, v) for k, v in cell.items()]
        if where is not None:
            conditions.append(f"({where})")
        f = self._con._settled(self)
        sql = f"WITH q AS ({f.sql})\nSELECT * FROM pondra.rows_behind(q.*)"
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        if limit is not None:
            sql += f" LIMIT {int(limit)}"
        return self._con._run(sql, f._params, f._sent).rows()

    def item(self):
        """The one value of a one-row, one-column answer."""
        return list(itertools.islice(self._con._frame_rows(self).tuples(), 1))[0][0]

    def show(self, n=20):
        """Its first `n` rows, as a text table."""
        print(self._con._frame_rows(self._first(n), format="table"))

    def explain(self):
        """Pondra's plan for it, and whether it would spread over the nodes."""
        plan = self if self._statement() else Frame(self._con, "EXPLAIN " + self.sql, params=self._params, sent=self._sent)
        return "\n".join(str(r["plan"]) for r in plan.rows())

    def summarize(self):
        """What each column holds, a row a column: its type, least and greatest value, nulls and more (SQL's `SUMMARIZE`)."""
        return Frame(self._con, "SUMMARIZE " + self.sql, params=self._params, sent=self._sent)

    def watch(self):
        """A table's (or materialized view's) new rows as they commit."""
        if not self._table:
            raise ValueError("watch() follows a table or a materialized view: con.table(name).watch()")
        return self._con.watch(self._table)

    # back to SQL, and writes
    def to_view(self, name, temporary=False, materialized=False, replace=None, if_not_exists=False, **options):
        """A view of this frame others read by name: `.sql` files, SQL clients, BI (`db.view(name,
        frame)` is the same). `temporary`: this connection's only; `materialized`: kept up to date
        as rows arrive (`options` as `CREATE MATERIALIZED VIEW … WITH (…)` takes them: lateness,
        idle, …; `primary_key="id"` or a list, its key: `(PRIMARY KEY (id))`). A view that isn't materialized takes the
        place of one of its name unless `replace=False`, a materialized one with `replace=True`; `if_not_exists`: one
        that is there stays as it is."""
        if if_not_exists and (replace or temporary):
            raise ValueError(f"if_not_exists and {'replace' if replace else 'temporary'}: one or the other")
        if options and not materialized:
            raise ValueError(f"{', '.join(options)}: options of a materialized view (materialized=True)")
        if temporary:
            self._con._temp[name.lower()] = self
            return self._con.table(name)
        f = self._con._settled(self)
        if f._sent:
            raise ValueError("a view can't keep data sent from Python: write_table it first")
        unless = "IF NOT EXISTS " if if_not_exists else ""
        if materialized:
            key = options.pop("primary_key", None)
            key = f" (PRIMARY KEY ({key if isinstance(key, str) else ', '.join(key)}))" if key else ""
            opts = " WITH (" + ", ".join(f"{k} = {_literal(v)}" for k, v in options.items()) + ")" if options else ""
            self._con._run(f"CREATE {'OR REPLACE ' if replace else ''}MATERIALIZED VIEW {unless}{name}{key}{opts} AS {f.sql}", f._params)
        else:
            self._con._run(f"CREATE {'OR REPLACE ' if replace is not False and not if_not_exists else ''}VIEW {unless}{name} AS {f.sql}", f._params)
        return self._con.table(name)

    def write_table(self, name, mode="create"):
        """Its rows into a table: `create` (CREATE TABLE … AS), `append` (INSERT: each column into the table's of its
        name, whatever order the frame has them in, a column left out taking its default), `overwrite` (a new table in
        its place, in one commit: CREATE OR REPLACE TABLE … AS, so a query that fails leaves the old table as it was),
        `upsert` (INSERT OR REPLACE, into a keyed table: a row whose key is there changes it, in the columns the frame has;
        any other is a new row)."""
        if mode not in ("create", "append", "overwrite", "upsert"):
            raise ValueError(f"mode {mode!r}: create, append, overwrite or upsert")
        t, f = _table_name(name), self._con._settled(self)
        into = f"{t} ({', '.join(map(_quote, f.columns))})" if mode in ("append", "upsert") else t
        body = {"create": f"CREATE TABLE {t} AS {f.sql}", "append": f"INSERT INTO {into} {f.sql}", "upsert": f"INSERT OR REPLACE INTO {into} {f.sql}",
                "overwrite": f"CREATE OR REPLACE TABLE {t} AS {f.sql}"}[mode]
        return self._con._run(body, f._params, f._sent)

    def write_parquet(self, path, partition_by=None, mode=None):
        """Its rows into Parquet outside the lake (SQL's `COPY … TO`): a file, or a folder of files
        when `path` ends in `/` or `partition_by` names columns (Hive-style folders). A folder
        holding files takes `mode="append"` or `"overwrite"`. A URL needs a secret covering it and
        an admin's token; with a lake `connect()` opened here, this machine's paths too. (Polars' `sink_parquet`.)"""
        return self._sink(path, "parquet", partition_by, mode)

    def write_csv(self, path, separator=None, include_header=True, partition_by=None, mode=None):
        """Its rows into CSV outside the lake (`COPY … TO`; Polars' `sink_csv`)."""
        return self._sink(path, "csv", partition_by, mode, header=include_header, delimiter=separator)

    def write_json(self, path, partition_by=None, mode=None):
        """Its rows into JSON lines outside the lake (`COPY … TO`; Polars' `sink_ndjson`, `write_ndjson`)."""
        return self._sink(path, "json", partition_by, mode)

    def write_delta(self, target, mode="error"):
        """Its rows as a Delta table in a folder (`COPY … TO … (FORMAT delta)`): made if the folder
        holds none; one there takes `mode` "append" or "overwrite" ("error": refused; "ignore":
        left as it is), as Polars' `write_delta`."""
        return self._table_to(target, "delta", mode)

    def write_iceberg(self, target, mode="error"):
        """Its rows as an Iceberg table in a folder (`COPY … TO … (FORMAT iceberg)`), as `write_delta`."""
        return self._table_to(target, "iceberg", mode)

    # Polars' names for the same (ADR-028).
    sink_parquet, sink_csv = write_parquet, write_csv
    sink_ndjson = write_ndjson = write_json

    def _table_to(self, target, format, mode):
        if mode not in ("error", "append", "overwrite", "ignore"):
            raise ValueError(f"mode {mode!r}: error, append, overwrite or ignore")
        try:
            return self._sink(str(target), format, None, None if mode in ("error", "ignore") else mode)
        except RuntimeError as e:
            if mode == "ignore" and "is there already" in str(e):
                return None
            raise

    def _sink(self, path, format, partition_by, mode=None, **options):
        if mode not in (None, "append", "overwrite"):
            raise ValueError(f"mode {mode!r}: append or overwrite (none: a folder must be empty)")
        cols = [partition_by] if isinstance(partition_by, str) else list(partition_by or [])
        given = [f"FORMAT {format}"] + [f"PARTITION_BY ({', '.join(_quote(c) for c in cols)})"] * builtins.bool(cols) + ([mode.upper()] if mode else [])
        given += [f"{k.upper()} {_literal(v)}" for k, v in options.items() if v is not None]
        f = self._con._settled(self)
        return self._con._run(f"COPY ({f.sql}) TO {_literal(str(path))} ({', '.join(given)})", f._params, f._sent)

    def _target(self, what):
        if not self._table:
            raise ValueError(f"{what} changes a table: con.table(name).{what}(…)")
        return self._table

    def update(self, set, where=None, returning=None):
        """`UPDATE` the table: `update({"qty": 0, "note": "DEFAULT"}, "qty IS NULL")`. A value is SQL, an expression or a
        Python value; "DEFAULT" is the column's own. `returning`: the changed rows' columns to answer with ("*", a name or
        an expression, or a list)."""
        return self._con._run(f"UPDATE {self._target('update')} SET {_assigned(set)}{_where(where)}{_returning(returning)}")

    def delete(self, where=None, returning=None):
        """`DELETE` the table's rows where `where` holds; `returning` as `update`'s: the rows that went."""
        return self._con._run(f"DELETE FROM {self._target('delete')}{_where(where)}{_returning(returning)}")

    def merge(self, source, on, source_alias="s", target_alias="t"):
        """MERGE, with Delta Lake's builder names: `.when_matched_update({…})`,
        `.when_not_matched_insert()`, `.when_not_matched_by_source_delete()`, then `.run()`. The first clause that fits a
        row is the one it takes, so a `…_do_nothing(predicate)` leaves some rows alone."""
        return Merge(self, source, on, source_alias, target_alias)


all_, any_ = builtins.all, builtins.any


_QUOTED = r'"(?:[^"]|"")*"'  # (a name in quotes, whatever stands in it)


def _masked(sql, text=" "):
    """A statement with each of its strings and comments blank, every other character where it was."""
    blank = lambda m: m.group(0) if m.group(0)[0] == '"' else (text if m.group(0)[0] in "'$" else " ") * builtins.len(m.group(0))
    return re.sub(_QUOTED + r"|'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/|\$(\w*)\$.*?\$\1\$", blank, sql, flags=re.S)


def inner(sql):
    """A query as it goes inside another: no `;` at its end, and a comment there closed by a line's end."""
    code = _masked(sql, "x")
    end = builtins.len(re.sub(r"[\s;]+$", "", code))
    return sql[:end] if ";" in code[end:] else sql + "\n" if sql[end:].strip() else sql


_NAME = r'"(?:[^"]|"")+"|\w+'


# An item of a SELECT with a name of its own, `AS` or not (`a + b`, `x AND y` and `NOT a` have none).
_NAMED = rf"(?is)(?:\bAS\s+|(?<=[\w)\]\"])(?<!\bAND)(?<!\bOR)(?<!\bNOT)(?<!\bIS)(?<!\bIN)(?<!\bLIKE)(?<!\bFROM)(?<!\bDIV)\s+)({_NAME})$"


def _name_of(word):
    return word[1:-1].replace('""', '"') if word.startswith('"') else word.lower()


def trailing_order(sql):
    """The sort a query ends with (`ORDER BY tier DESC`), for the steps after it to say again, or None: where it sorts by
    anything but its own output columns, which is all a step after it can name. (The node keeps an inner query's order as
    far as it can; said again, it is sure.)"""
    masked, depth, top = _outermost(_masked(sql)), 0, []
    for m in re.finditer(_QUOTED + r"|[()]|\b(?:SELECT|FROM|JOIN|UNION|INTERSECT|EXCEPT|ORDER\s+BY)\b", masked, flags=re.I):
        depth += {"(": 1, ")": -1}.get(m.group(0), 0)
        if depth == 0 and m.group(0)[0] not in '()"':
            top.append((m.group(0).upper().split()[0], m.start(), m.end()))
    if not top or "ORDER" not in (words := [w for w, _, _ in top]):
        return None
    last = builtins.len(words) - 1 - words[::-1].index("ORDER")
    known = _output(masked, top[:last], top[last][1])
    out = []
    for item in _items(re.split(r"(?i)\b(?:LIMIT|OFFSET)\b|;", masked[top[last][2]:])[0]):
        m = re.fullmatch(rf'(?is)\s*((?:\w+\.)?({_NAME}))\s*(ASC|DESC)?\s*(NULLS\s+(?:FIRST|LAST))?\s*', item)
        if not m or m.group(2).isdigit() or m.group(1).upper() == "ALL" or not known(m.group(1), _name_of(m.group(2))):
            return None  # (a position, an expression, or a column the query doesn't give)
        way = (m.group(3) or "ASC").upper()
        nulls = re.sub(r"\s+", " ", m.group(4).upper()) if m.group(4) else ("NULLS LAST" if way == "ASC" else "NULLS FIRST")
        out.append((f"{_quote(_name_of(m.group(2)))} {way} {nulls}", _name_of(m.group(2))))
    return out


def _sorted_measures(sql):
    """"cut" for a SELECT with measures and a LIMIT, OFFSET or FETCH, "sorted" for one with an ORDER BY alone, else None."""
    if "measure" not in sql.lower():
        return None
    code = _outermost(_masked(sql))
    if not re.search(r"(?i)\bAS\s+MEASURE\s+[\w\"]", code):
        return None
    return "cut" if re.search(r"(?i)\b(?:LIMIT|OFFSET|FETCH)\b", code) else "sorted" if re.search(r"(?i)\bORDER\s+BY\b", code) else None


def _items(listed):
    """A list's items, as they are written."""
    return re.findall(rf"(?:{_QUOTED}|[^,])+", listed)


def _firsts(sql, order):
    """A step over a sorted frame, with each first_value and last_value of a group taken in that sort (Polars' first and last):
    SQL's aggregate reads its rows in no order unless it is told one. One with an ORDER BY or a window of its own keeps it."""
    masked, out, at = re.sub(_QUOTED, lambda m: '"' * builtins.len(m.group(0)), _masked(sql)), [], 0  # (a bracket in a name closes nothing)
    for m in re.finditer(r"(?i)\b(?:first|last)_value\(", masked) if order else ():
        depth, end = 1, m.end()
        while depth and end < builtins.len(masked):
            depth += {"(": 1, ")": -1}.get(masked[end], 0)
            end += 1
        if re.search(r"(?i)\bORDER\s+BY\b", masked[m.end():end]) or re.match(r"(?i)\s*(?:(?:IGNORE|RESPECT)\s+NULLS\s+)?OVER\b", masked[end:]):
            continue
        out.append(f"{sql[at:end - 1]} ORDER BY {', '.join(o for o, _ in order)}")
        at = end - 1
    return "".join(out) + sql[at:]


def _outermost(masked):
    """`_masked`'s text with what stands inside brackets blank too: its outermost level."""
    depth, out = 0, []
    for part in re.split(rf"({_QUOTED}|[()\[\]{{}}])", masked):
        depth -= part in (")", "]", "}")
        out.append(" " * builtins.len(part) if depth and part not in "()[]{}" else part)
        depth += part in ("(", "[", "{")
    return "".join(out)


def _output(masked, top, end):
    """Whether what a query sorts by, as written and as a name, is surely the output column of that name: the words of its
    outermost level (`top`: SELECT, FROM …, each with its place) say what it selects."""
    words = [w for w, _, _ in top]
    if any_(w in ("UNION", "INTERSECT") or w == "EXCEPT" and masked[to:].lstrip()[:1] != "(" for w, _, to in top):
        return lambda written, name: "." not in written  # (a set operation is sorted by its output columns alone)
    if "SELECT" in words:
        at = builtins.len(words) - 1 - words[::-1].index("SELECT")
        listed = masked[top[at][2]:next((start for w, start, _ in top[at:] if w == "FROM"), end)]
        listed = re.sub(r"(?i)^\s*DISTINCT\b(?!\s+ON\b)", "", listed)
    elif words[:1] == ["FROM"]:  # (FROM t ORDER BY a: every column)
        listed = "*"
    else:
        return lambda written, name: False
    items = [i.strip() for i in _items(listed)]
    tables = masked[next((to for w, _, to in top if w == "FROM"), end):end]
    whole = any_(re.fullmatch(r"(?:\w+\.)?\*", i) for i in items) and "JOIN" not in words and "," not in re.split(r"(?i)\b(?:WHERE|GROUP)\b", tables)[0]
    plain = {re.sub(rf"({_QUOTED})|\s", r"\1", i) for i in items if re.fullmatch(rf"(?:\w+\.)*(?:{_NAME})", i)}
    alias = {_name_of(m.group(1)) for i in items if (m := re.search(_NAMED, i))}
    names = {_name_of(re.search(rf"(?:{_NAME})$", p).group(0)) for p in plain}

    def known(written, name):
        if "." in written:  # (the table's column, which an alias of its name hides in the output)
            return name not in alias and (whole or written in plain)
        return whole or name in names or name in alias
    return known


def _reversed(order):
    """A sort turned around, for `unique(keep="last")`: each key's direction and nulls side flipped."""
    def flip(m):
        return f"{'DESC' if m.group(1) == 'ASC' else 'ASC'} NULLS {'LAST' if m.group(2) == 'FIRST' else 'FIRST'}"
    return [(re.sub(r"(ASC|DESC) NULLS (FIRST|LAST)$", flip, sql), name) for sql, name in order]


def _flat(xs):
    out = []
    for x in xs:
        out.extend(_flat(x) if isinstance(x, (list, tuple)) else [x])
    return out


_PIVOTS = {"sum": "sum", "mean": "avg", "min": "min", "max": "max", "median": "median", "count": "count"}


class GroupBy:
    def __init__(self, frame, keys, sets=""):
        self.frame, self.keys, self.sets = frame, keys, sets  # (sets: ROLLUP or CUBE of the keys)

    def agg(self, *aggs, **named):
        es = [expr(a, sql=True) for a in _flat(aggs)] + [expr(v, sql=True).alias(k) for k, v in named.items()]
        cols = [_named(k) for k in self.keys] + [_named(e) for e in es]
        group = ", ".join(str(i + 1) for i in range(builtins.len(self.keys)))
        group = f"{self.sets} ({group})" if self.sets and group else group
        return self.frame._step(lambda r: _firsts(f"SELECT {', '.join(cols)} FROM {r}" + (f" GROUP BY {group}" if group else ""), self.frame._order))

    def len(self, name="len"):
        return self.agg(len().alias(name))


class Merge:
    """`MERGE INTO t USING (source) s ON …` built as delta-rs and Delta on Spark build it."""

    def __init__(self, target, source, on, s, t):
        self.target, self.source, self.s, self.t, self.whens = target, source, s, t, []
        if isinstance(on, Expr) or (isinstance(on, str) and not _WORD.match(on)):
            self.on = expr(on, sql=True).sql  # (a condition)
        else:
            self.on = " AND ".join(f"{t}.{_quote(k)} = {s}.{_quote(k)}" for k in _flat([on]))  # (key columns)

    def _add(self, clause):
        self.whens.append(clause)
        return self

    def when_matched_update(self, set, predicate=None):
        return self._add(f"WHEN MATCHED{_and(predicate)} THEN UPDATE SET {_assigned(set)}")

    def when_matched_update_all(self, predicate=None):
        cols = [c for c in self.target.columns if c in self._source().columns]
        return self.when_matched_update({c: col(f"{self.s}.{c}") for c in cols}, predicate)

    def when_matched_delete(self, predicate=None):
        return self._add(f"WHEN MATCHED{_and(predicate)} THEN DELETE")

    def when_matched_do_nothing(self, predicate=None):
        return self._add(f"WHEN MATCHED{_and(predicate)} THEN DO NOTHING")

    def when_not_matched_insert(self, values=None, predicate=None):
        if values is None:  # (every column the source has)
            values = {c: col(f"{self.s}.{c}") for c in self.target.columns if c in self._source().columns}
        return self._add(f"WHEN NOT MATCHED{_and(predicate)} THEN INSERT ({', '.join(map(_quote, values))}) VALUES ({', '.join(map(_value, values.values()))})")

    when_not_matched_insert_all = lambda self, predicate=None: self.when_not_matched_insert(None, predicate)

    def when_not_matched_do_nothing(self, predicate=None):
        return self._add(f"WHEN NOT MATCHED{_and(predicate)} THEN DO NOTHING")

    def when_not_matched_by_source_update(self, set, predicate=None):
        return self._add(f"WHEN NOT MATCHED BY SOURCE{_and(predicate)} THEN UPDATE SET {_assigned(set)}")

    def when_not_matched_by_source_delete(self, predicate=None):
        return self._add(f"WHEN NOT MATCHED BY SOURCE{_and(predicate)} THEN DELETE")

    def when_not_matched_by_source_do_nothing(self, predicate=None):
        return self._add(f"WHEN NOT MATCHED BY SOURCE{_and(predicate)} THEN DO NOTHING")

    def _source(self):
        return self.source if isinstance(self.source, Frame) else self.target._con.from_arrow(self.source)

    def run(self):
        src = self.target._con._settled(self._source())
        sql = f"MERGE INTO {self.target._table} AS {self.t} USING ({src.sql}) AS {self.s} ON {self.on} " + " ".join(self.whens)
        return self.target._con._run(sql, src._params, src._sent)

    execute = run


def _value(v):
    """A value a write gives a column: an expression, or `DEFAULT`, which is a word of SQL's and no expression."""
    return "DEFAULT" if isinstance(v, str) and v.strip().upper() == "DEFAULT" else expr(v, sql=True).sql


def _assigned(values):
    return ", ".join(f"{_quote(c)} = {_value(v)}" for c, v in values.items())


def _where(predicate):
    return f" WHERE {expr(predicate, sql=True).sql}" if predicate is not None else ""


def _returning(columns):
    return f" RETURNING {', '.join(_named(_column(c)) for c in _flat([columns]))}" if columns is not None else ""


def _and(predicate):
    return f" AND {expr(predicate, sql=True).sql}" if predicate is not None else ""


def concat(frames, how="vertical"):
    """Frames one after another: by position (`vertical`), or by name, missing columns null (`diagonal`)."""
    out, rels = frames[0], []
    ctes = dict(out._ctes)
    rels.append(out._as_rel(ctes))
    for f in frames[1:]:
        more, kw = out._joined(f)
        ctes.update(more)
        rels.append(f._as_rel(ctes))
        out = out._with(out._query, ctes, **kw)
    glue = " UNION ALL BY NAME " if how == "diagonal" else " UNION ALL "
    return out._with(glue.join(f"SELECT * FROM {r}" for r in rels), ctes)
