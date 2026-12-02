"""PySpark's `functions`, for `pondra.spark`: `from pondra.spark import functions as F`.

Each builds a `Column` — its SQL, and the name PySpark would give its column (`sum(amount)`,
`(a + 1)`) — where PySpark's meaning differs from SQL's, the SQL says PySpark's (a string
concatenation with a null is null, `dayofweek` counts from Sunday = 1, …).
"""
import csv as _csv_mod
import inspect
import itertools
import json as _json_mod
import re

from . import Column, UserDefinedFunction, _col, _lit, _value_name
from .errors import FALLBACK


def col(name):
    return _col(name)


column = col


def lit(value):
    return _lit(value)


_ALIAS = re.compile(r"(?is)\s*(.+?)\s+AS\s+(`(?:[^`]|``)+`|\"(?:[^\"]|\"\")+\"|[A-Za-z_][A-Za-z0-9_]*)\s*")


def expr(sql):
    """An expression in Spark SQL (PySpark's `expr`): `F.expr("amount * 0.9 AS net")`. The node reads it with Spark's own
    front (`spark_expr`), as it reads `spark.sql`'s queries: Spark's `/`, its strings in double quotes, its functions."""
    from ..frame import _balanced, _literal, sql_expr
    text, name = sql.strip(), None
    if text == "*":  # (every column, no expression: `count(expr("*"))`)
        e = sql_expr(text)
        return Column(e.sql, e.name or text)
    _zone_unread("expr")
    m = _ALIAS.fullmatch(sql)
    if m and _balanced(m.group(1)):
        text, name = m.group(1).strip(), m.group(2)
        if name[0] in "`\"":  # (a quoted name, as written: Spark's backticks, or double quotes)
            name = name[1:-1].replace(name[0] * 2, name[0])
    return Column(f"spark_expr({_literal(text)})", name or _spark_text(text))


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
    """A function's argument as its name: a column's, or the text of a value as PySpark writes it (a split's pattern, X'42')."""
    return v._name if isinstance(v, Column) else _value_name(v)


def _arg(v):
    """An argument that is a number, a column's name (`"p"`) or a Column, as PySpark takes it."""
    if isinstance(v, Column):
        return v
    return _col(v) if isinstance(v, str) else _lit(v)


def _f(name, *cols, sql=None, label=None, fill=(), shown=None, lits=()):
    """A call of `name` on `cols`. `fill` is what PySpark writes for the arguments a call leaves out
    (`make_interval(…, 0)`), `shown` how many arguments its name has (shuffle's seed is not in it), `lits` the
    positions PySpark takes as a literal: a string there is its text (`'%d'`), not a column's name."""
    cs = [_lit(c) if i in lits else _col(c) for i, c in enumerate(cols)]
    inner = ", ".join(c.sql for c in cs)
    names = [c._name for c in cs] + [str(v) for v in fill[len(cs):]]
    return Column(f"{sql or name}({inner})", label or f"{name}({', '.join(names[:shown])})")


def array_contains(col, value):
    """Whether the array holds `value`. NULL where the array or the value is NULL, and where the array doesn't hold it but has
    a NULL in it (Spark's three-valued answer; the node's is false)."""
    x, v = _col(col), _lit(value)
    holds_null = f"(array_length(array_intersect({x.sql}, make_array(NULL))) > 0)"
    return Column(f"(CASE WHEN {x.sql} IS NULL OR {v.sql} IS NULL THEN NULL WHEN array_contains({x.sql}, {v.sql}) THEN true "
                  f"WHEN {holds_null} THEN NULL ELSE false END)", f"array_contains({x._name}, {v._name})")


def array_position(col, value):
    """The 1-based place of `value` in the array (a BIGINT, as Spark's), 0 where it isn't; NULL where the array or the value
    is NULL (the node's answer where it isn't found is NULL)."""
    x, v = _col(col), _lit(value)
    return Column(f"(CASE WHEN {x.sql} IS NULL OR {v.sql} IS NULL THEN NULL "
                  f"ELSE CAST(coalesce(array_position({x.sql}, {v.sql}), 0) AS BIGINT) END)",
                  f"array_position({x._name}, {v._name})")


def _generated(sql, name, of, src=None, kind=None):
    """A generator's column (explode and its kin): `of` is the source column's name. `src` (the source's SQL) and `kind` (the
    generator, as Spark names it) are for select, which plans `spark_generate(src, kind)` (`sparksql/generate.rs`, Spark's
    rule) to learn the columns it makes: an array's element, a map's `key` and `value`, an array of structs' fields."""
    c = Column(sql, name)
    c._explode_of = of
    c._gen = (src, kind) if src is not None else None
    return c


def _gen_field(x, kind, name):
    """One column of `spark_generate(x, kind)`'s rows, as its `unnest` gives them (one unnest, however many columns)."""
    return f"get_field(unnest(spark_generate({x.sql}, {_lit(kind).sql})), {_lit(name).sql})"


def explode(col):
    """One row per element of the array, the element in `col`; a NULL or empty array drops its row (`unnest`, as Spark's).
    A map's entries are two columns, `key` and `value`."""
    x = _col(col)
    return _generated(f"unnest({x.sql})", "col", x._name, x.sql, "explode")


def explode_outer(col):
    """As explode, but a NULL or empty array (or map) keeps its row, with a NULL element."""
    x = _col(col)
    return _generated(_gen_field(x, "explode_outer", "col"), "col", x._name, x.sql, "explode_outer")


class _Columns(list):
    """A generator's columns (posexplode's `pos` and `col`), as select takes them: `df.select("*", F.posexplode("a"))`, and
    `.alias("p", "v")` names them, as PySpark's does (`.alias("p", "k", "v")` a map's). Anything else a Column does is
    refused: they are several columns."""

    def alias(self, *names):
        last = self[-1] if self else None
        if len(names) > len(self) and getattr(last, "_gen", None):  # (the generator's own columns: a map's key and value)
            return _Columns([c.alias(n) for c, n in zip(self[:-1], names)] + [last.alias(*names[len(self) - 1:])])
        if len(names) != len(self):
            raise ValueError(f"alias: {len(self)} names for {len(self)} columns, not {len(names)}")
        return _Columns(c.alias(n) for c, n in zip(self, names))

    def __getattr__(self, name):
        raise NotImplementedError(f"{name}: a generator's columns ({', '.join(c._name for c in self)}) are for select, and alias")


def posexplode(col):
    """The position (from 0) and element of each element of the array, as two columns (`pos`, `col`), which select takes as
    its columns (`df.select("*", F.posexplode("a"))`); a map's entry is two, `key` and `value`. A NULL or empty array drops
    its row."""
    x = _col(col)
    return _Columns([_generated(_gen_field(x, "posexplode", "pos"), "pos", x._name),
                     _generated(_gen_field(x, "posexplode", "col"), "col", x._name, x.sql, "posexplode")])


def posexplode_outer(col):
    """As posexplode, but a NULL or empty array keeps its row, with NULL position and element."""
    x = _col(col)
    return _Columns([_generated(_gen_field(x, "posexplode_outer", "pos"), "pos", x._name),
                     _generated(_gen_field(x, "posexplode_outer", "col"), "col", x._name, x.sql, "posexplode_outer")])


def _int_arg(name, v):
    """A number argument PySpark takes as a column or a literal (`F.lit(2)`, or 2): the node needs its value now."""
    if isinstance(v, Column) and re.fullmatch(r"\d+", v.sql) and v._name == v.sql:
        return int(v.sql)
    if isinstance(v, int) and not isinstance(v, bool):
        return v
    raise NotImplementedError(f"{name}: its count is a number here (2, or F.lit(2)), not a column's value")


def stack(n, *cols):
    """The values spread over `n` rows: each row holds the next ceil(len/n) of them, as col0, col1, … (NULL past the last).
    It is generator columns, so it goes in a select (`select("*", F.stack(2, "a", "b", "c"))`), and `.alias(…)` names them."""
    n = _int_arg("stack(n, …)", n)
    if n < 1:
        raise NotImplementedError("stack(n, …): n is at least 1")
    vals = [_col(c) for c in cols]
    width = -(-len(vals) // n)  # (ceil: the columns, each of n values)
    out = []
    for j in range(width):
        slots = [vals[i * width + j].sql if i * width + j < len(vals) else "NULL" for i in range(n)]
        out.append(_generated(f"unnest(make_array({', '.join(slots)}))", f"col{j}", None))
    return _Columns(out)


def inline(col):
    """A row for each struct of an array of structs, a column for each of its fields, named as the struct names them (select
    reads the names from the array's type); a NULL or empty array drops its row. It goes in a select, and `.alias(…)` names
    its columns."""
    x = _col(col)
    return _generated(f"unnest({x.sql})", "col", x._name, x.sql, "inline")


def inline_outer(col):
    """As inline, but a NULL or empty array keeps its row, with NULL in each field's column."""
    x = _col(col)
    return _generated(f"unnest({x.sql})", "col", x._name, x.sql, "inline_outer")


def sequence(start, stop, step=None):
    """Spark's (`spark_sequence`, which Spark SQL's `sequence` is too): the whole numbers from `start` to `stop`, both included,
    by `step`; by 1 when start is at most stop, else by -1. NULL where an argument is. A step away from stop, or 0 between two
    different numbers, raises as Spark's does; a sequence of dates or timestamps is refused (Spark's interval steps)."""
    s, e = _col(start), _col(stop)
    if step is None:
        return Column(f"spark_sequence({s.sql}, {e.sql})", f"sequence({s._name}, {e._name})")
    t = _col(step)
    return Column(f"spark_sequence({s.sql}, {e.sql}, {t.sql})", f"sequence({s._name}, {e._name}, {t._name})")


def array_insert(arr, pos, value):
    """Spark's (`spark_array_insert`, which Spark SQL's `array_insert` is too): the array with `value` at the 1-based `pos`; a
    negative pos counts from the end (-1 is after the last element), and past either end the array is padded with NULLs.
    NULL where the array or the pos is NULL; a pos of 0 is refused."""
    if isinstance(pos, int) and not isinstance(pos, bool) and pos == 0:  # (Spark's INVALID_INDEX_OF_ZERO, before the query)
        raise ValueError("array_insert: the position counts from 1 (or from -1 at the end); 0 isn't one")
    x, p = _col(arr), _arg(pos)
    v = value if isinstance(value, Column) else _lit(value)
    return Column(f"spark_array_insert({x.sql}, {p.sql}, {v.sql})", f"array_insert({x._name}, {p._name}, {v._name})")


def regexp_extract_all(str, regexp, idx=1):  # noqa: A002 (PySpark's names)
    """Group `idx` of each match of `regexp` (a column's name, or a Column such as `F.lit(r"(\\d+)")`) in the text, as an
    array; a group that took no part is an empty text there, as Spark's. Group 0 is the whole match. `spark_regexp_extract_all` on the node."""
    return _f("regexp_extract_all", str, regexp, idx, sql="spark_regexp_extract_all", lits=(2,))


def to_unix_timestamp(timestamp, format=None):  # noqa: A002 (PySpark's names)
    """Seconds since 1970 of a timestamp, or of text in Spark's pattern (`yyyy-MM-dd HH:mm:ss` unless one is given: a column,
    or a column's name, as PySpark's) read in the session's zone: `spark_timestamp`."""
    return _unix_timestamp("to_unix_timestamp", timestamp, "yyyy-MM-dd HH:mm:ss" if format is None else _col(format))


def unix_timestamp(timestamp=None, format="yyyy-MM-dd HH:mm:ss"):  # noqa: A002
    """As to_unix_timestamp; with no timestamp, now's seconds since 1970."""
    if timestamp is None:
        return Column("unix_timestamp()", f"unix_timestamp(current_timestamp(), {format})")
    return _unix_timestamp("unix_timestamp", timestamp, format)


def _unix_timestamp(name, timestamp, format):  # noqa: A002
    x = _col(timestamp)
    return Column(f"unix_seconds({_timestamp(x.sql, format)})", f"{name}({x._name}, {format._name if isinstance(format, Column) else format})")


def from_unixtime(timestamp, format="yyyy-MM-dd HH:mm:ss"):  # noqa: A002
    """Seconds since 1970 as text in Spark's pattern, the instant's wall-clock time in the session's zone."""
    x = _col(timestamp)
    at = f"to_timestamp_seconds(CAST({x.sql} AS BIGINT))"
    return Column(f"date_format({_wall(at)}, {_lit(format).sql})", f"from_unixtime({x._name}, {format})")


def _unix(name):
    """unix_seconds, unix_millis or unix_micros: an instant's count since 1970 (text read in the session's zone)."""
    def f(col):
        x = _col(col)
        return Column(f"{name}({_timestamp(x.sql)})", f"{name}({x._name})")
    f.__name__ = name
    return f


unix_seconds, unix_millis, unix_micros = (_unix(n) for n in ("unix_seconds", "unix_millis", "unix_micros"))


def json_tuple(json, *fields):
    """PySpark's json_tuple: each field's text of a JSON object, as columns c0, c1, … (a generator: select takes them, and
    `.alias` names them). A string is its text unquoted, a number or true or false is its text, and NULL where the field is
    missing or null; a text that isn't an object gives NULLs. The fields are text literals ('f1', 'f2')."""
    x = _col(json)
    if not fields or not all(isinstance(f, str) for f in fields):
        raise NotImplementedError("json_tuple(col, *fields): the fields are text literals, as 'f1', 'f2'")
    gate = _json_object_gate(x.sql)
    cols = []
    for j, f in enumerate(fields):
        k = _lit(f).sql
        cols.append(_generated(f"unnest(make_array(CAST((CASE WHEN {gate} THEN {_json_value('string', x.sql, k)} END) AS VARCHAR)))",
                               f"c{j}", x._name))
    return _Columns(cols)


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


def sentences(string, language=None, country=None):
    """Spark's: the text's sentences, each an array of its words (`spark_sentences`). The language and country (columns)
    choose Spark's locale, whose rules are the same for the languages written with spaces."""
    s = _col(string)
    lang, land = (_lit("") if x is None else _col(x) for x in (language, country))
    return Column(f"spark_sentences({s.sql}, {lang.sql}, {land.sql})", f"sentences({s._name}, {lang._name}, {land._name})")


def raise_error(errMsg):
    """PySpark's `raise_error`: the query fails with `errMsg` (a text, or a column's)."""
    m = errMsg if isinstance(errMsg, Column) else _lit(errMsg)
    return Column(f"spark_raise_error(CAST({m.sql} AS VARCHAR))", f"raise_error({m._name})")


def assert_true(col, errMsg=None):
    """PySpark's `assert_true`: NULL where `col` is true, and the query fails where it is false or NULL, with `errMsg`
    (a text or a column), else Spark's `'<condition>' is not true!`."""
    c = _col(col)
    m = _lit(f"'{c._name}' is not true!") if errMsg is None else errMsg if isinstance(errMsg, Column) else _lit(errMsg)
    return Column(f"spark_assert_true({c.sql}, CAST({m.sql} AS VARCHAR))", f"assert_true({c._name}, {m._name})")


def call_udf(udfName, *cols):
    """PySpark's `call_udf`: the function `spark.udf.register` made as `udfName` (the lake's function of that name), on
    `cols`, named `udfName(col)`."""
    return __getattr__(udfName)(*cols)


def call_function(funcName, *cols):
    """PySpark's `call_function`: the function named `funcName` on `cols`, one of PySpark's (as `F.<name>` is: `avg(id)`)
    or one `spark.udf.register` made."""
    own = globals().get(funcName)
    if callable(own) and not funcName.startswith("_") and getattr(own, "__module__", None) == __name__:
        return own(*cols)
    return __getattr__(funcName)(*cols)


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
    """The distinct values of a column; with more columns, the distinct combinations of their values in the rows where none
    of them is NULL (PySpark's count_distinct(value1, value2))."""
    xs = [_col(v) for v in (c, *more)]
    if not more:
        x = xs[0]
        return Column(f"count(DISTINCT {x.sql})", f"count(DISTINCT {x._name})")
    fields = ", ".join(f"'c{i}', {x.sql}" for i, x in enumerate(xs))
    present = " AND ".join(f"{x.sql} IS NOT NULL" for x in xs)
    return Column(f"count(DISTINCT CASE WHEN {present} THEN named_struct({fields}) END)",
                  f"count(DISTINCT {', '.join(x._name for x in xs)})")


count_distinct = countDistinct


def mode(col, deterministic=False):
    """The most frequent value of the group, NULLs passed over (NULL where there is none). A tie goes to the smallest of the
    tied values: PySpark's answer with `deterministic=True`, and one of the answers it may give without (it may pick any).
    `spark_mode` on the node."""
    x = _col(col)
    label = f"mode() WITHIN GROUP (ORDER BY {x._name} DESC)" if deterministic else f"mode({x._name})"
    return Column(f"spark_mode({x.sql})", label)


def approx_count_distinct(c, rsd=None):
    """The node's estimate. PySpark aims its estimate at an rsd, which the node's doesn't take: so an rsd is refused."""
    if rsd is not None:
        raise NotImplementedError("approx_count_distinct(c, rsd): the node's estimate takes no error to aim at, so an rsd is refused; "
                                  "approx_count_distinct(c) is the node's estimate, and countDistinct(c) the exact count")
    return _f("approx_count_distinct", c, sql="approx_distinct")


def min(c):  # noqa: A001
    return _f("min", c)


def max(c):  # noqa: A001
    return _f("max", c)


def first(c, ignorenulls=False):
    return _first_last("first", "first_value", c, ignorenulls)


def last(c, ignorenulls=False):
    return _first_last("last", "last_value", c, ignorenulls)


def first_value(c, ignorenulls=False):
    return _first_last("first_value", "first_value", c, ignorenulls)


def last_value(c, ignorenulls=False):
    return _first_last("last_value", "last_value", c, ignorenulls)


def any_value(c, ignoreNulls=False):
    """Any value of the group, as PySpark's: the first one, NULL included (the node's any_value skips NULLs, which PySpark's
    doesn't); with `ignoreNulls` the first one that isn't NULL."""
    return _first_last("any_value", "first_value", c, ignoreNulls)


def _first_last(name, sql, c, ignorenulls):
    """PySpark's first and last: `ignorenulls` skips NULLs (`IGNORE NULLS`). Its name has no flag,
    as PySpark's has none either. After a sort the group's first (last) row is the first (last) in that order:
    GroupedData.agg puts the frame's sort in `_ordered`'s SQL."""
    x = c if isinstance(c, Column) else _col(c)
    skip = " IGNORE NULLS" if ignorenulls else ""
    out = Column(f"{sql}({x.sql}){skip}", f"{name}({x._name})")
    out._ordered = lambda order: f"{sql}({x.sql} ORDER BY {order}){skip}"
    return out


def stddev(c):
    return _f("stddev", c, sql="stddev_samp")


def variance(c):
    return _f("variance", c, sql="var_samp")


def collect_list(c):
    return _array_agg("collect_list", c)


def array_agg(c):
    return _array_agg("array_agg", c)


def _array_agg(name, c):
    """The group's values as a list, the NULLs left out (as PySpark's collect_list and array_agg leave them out)."""
    x = _col(c)
    return Column(f"array_agg({x.sql}) FILTER (WHERE {x.sql} IS NOT NULL)", f"{name}({x._name})")


def _dedup_asked():
    """Whether the session asked for a duplicate-key policy the node doesn't follow (LAST_WIN, refused by spark.conf.set): the node
    raises on a duplicate key, where the policy keeps the last value, so the maps aren't answered here."""
    from . import SparkSession
    session = SparkSession._active
    return session is not None and "spark.sql.mapKeyDedupPolicy" in getattr(session, "_refused_conf", ())


def _dedup_refused(name):
    if _dedup_asked():
        raise NotImplementedError(f"{name}: the session asked for the LAST_WIN duplicate-key policy, which the node doesn't follow "
                                  "(its duplicate keys are an error); leave spark.sql.mapKeyDedupPolicy as it is")


def map_keys(col):
    """The map's keys as an array; NULL for a NULL map."""
    _dedup_refused("map_keys")
    m = _col(col)
    return Column(f"map_keys({m.sql})", f"map_keys({m._name})")


def map_entries(col):
    """The map as an array of {key, value} structs (the node's own names for the fields, as PySpark's); NULL for a NULL map."""
    _dedup_refused("map_entries")
    m = _col(col)
    return Column(f"map_entries({m.sql})", f"map_entries({m._name})")


def bround(c, scale=None):
    """Rounds half even (2.5 is 2, 3.5 is 4, -2.5 is -2) to `scale` places (0 without one; a negative one to tens,
    hundreds, …), as Spark's: a whole number and a float keep their type, a float rounds on its shortest decimal (2.675 is
    2.68 to 2 places). `spark_bround` on the node; the scale is a number, or `F.lit` of one."""
    x = _col(c)
    scale = 0 if scale is None else scale
    s = _lit(int(scale)) if isinstance(scale, (int, float)) and not isinstance(scale, bool) else _arg(scale)
    return Column(f"spark_bround({x.sql}, {s.sql})", f"bround({x._name}, {_name_of(scale)})")


def abs(c):  # noqa: A001
    return _f("abs", c)


def round(c, scale=0):  # noqa: A001
    x = _col(c)
    scale = int(scale) if isinstance(scale, float) else scale
    s = _lit(scale) if isinstance(scale, int) else _arg(scale)
    return Column(f"round({x.sql}, {s.sql})", f"round({x._name}, {_name_of(scale)})")


def sqrt(c):
    """NaN for a value below 0, as Spark's (the node raises there)."""
    x = _col(c)
    return Column(f"(CASE WHEN {x.sql} < 0 THEN CAST('NaN' AS DOUBLE) ELSE sqrt({x.sql}) END)", f"SQRT({x._name})")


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
    return _locate("position", substr, s, pos)


def locate(substr, str, pos=1):  # (PySpark's names for the arguments)
    """PySpark's locate, as position, but its substring is a text, not a column's name; a `pos` below 1 finds nothing (0)."""
    return _locate("locate", _lit(substr) if not isinstance(substr, Column) else substr, str, pos)


def _locate(name, substr, s, pos):
    a, b = _col(substr), _col(s)
    p = _arg(pos)
    found = f"strpos(substr({b.sql}, {p.sql}), {a.sql})"
    return Column(f"(CASE WHEN {a.sql} IS NULL OR {b.sql} IS NULL OR {p.sql} IS NULL THEN NULL WHEN {p.sql} < 1 THEN 0 "
                  f"WHEN {found} > 0 THEN {found} + {p.sql} - 1 ELSE 0 END)",
                  f"{name}({a._name}, {b._name}, {_name_of(pos)})")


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


def sort_array(col, asc=True):
    """PySpark's sort_array: ascending with the nulls first, or descending with them last."""
    x = _col(col)
    if asc:
        return Column(f"array_sort({x.sql}, 'ASC', 'NULLS FIRST')", f"sort_array({x._name}, true)")
    return Column(f"array_sort({x.sql}, 'DESC', 'NULLS LAST')", f"sort_array({x._name}, false)")


def pow(c, p):  # noqa: A001
    x, y = (v if isinstance(v, Column) else _lit(v) if not isinstance(v, str) else _col(v) for v in (c, p))
    return Column(f"power({x.sql}, {y.sql})", f"POWER({x._name}, {y._name})")


def floor(c, scale=None):
    """floor(c), or with `scale` the floor at that many decimal places (floor(2.1267, 2) is 2.12)."""
    if scale is None:
        return _f("FLOOR", c, sql="spark_floor")  # (Spark's: a BIGINT)
    return _at_scale("floor", c, scale)


def ceil(c, scale=None):
    """ceil(c), or with `scale` the ceiling at that many decimal places."""
    if scale is None:
        return _f("CEIL", c, sql="spark_ceil")
    return _at_scale("ceil", c, scale)


def _at_scale(fn, c, scale):
    """A rounding to `scale` places: the whole part at that scale, moved back and rounded to it."""
    x, s = _col(c), _arg(scale)
    p = f"power(10, {s.sql})"
    # x * 10^scale carries a double's noise (0.29 * 100 is 28.999999999999996): within a few units in the last
    # place of a whole number it is that number, as Spark, which rounds the decimal 0.29, makes it.
    v = f"({x.sql} * {p})"
    whole = f"(CASE WHEN abs({v} - round({v})) <= 4e-16 * abs(round({v})) THEN round({v}) ELSE {fn}({v}) END)"
    return Column(f"round({whole} / {p}, {s.sql})", f"{fn}({x._name}, {_name_of(scale)})")


def greatest(*cols):
    return _f("greatest", *cols)


def least(*cols):
    return _f("least", *cols)


def upper(c):
    """A string: a number is its digits first, as Spark casts it."""
    x = _col(c)
    return Column(f"upper(CAST({x.sql} AS VARCHAR))", f"upper({x._name})")


def lower(c):
    x = _col(c)
    return Column(f"lower(CAST({x.sql} AS VARCHAR))", f"lower({x._name})")


def length(c):
    return _f("length", c)


def trim(c, trim_string=None):
    return _trim("BOTH", c, trim_string)


def ltrim(c, trim_string=None):
    return _trim("LEADING", c, trim_string)


def rtrim(c, trim_string=None):
    return _trim("TRAILING", c, trim_string)


_TRIM = {"BOTH": ("trim", "btrim"), "LEADING": ("ltrim", "ltrim"), "TRAILING": ("rtrim", "rtrim")}  # (its name, the node's function)


def _trim(where, c, chars):
    """Spaces off the ends, or the characters `chars` (a column's name, or a Column such as `F.lit("*")`),
    named as PySpark names them: `TRIM(BOTH * FROM value)`."""
    x = _col(c)
    name, fn = _TRIM[where]
    if chars is None:
        return Column(f"{fn}({x.sql})", f"{name}({x._name})")
    t = chars if isinstance(chars, Column) else _col(chars)
    return Column(f"{fn}({x.sql}, {t.sql})", f"TRIM({where} {t._name} FROM {x._name})")


def substring(c, pos, length):
    x, p, n = _col(c), _arg(pos), _arg(length)
    return Column(f"spark_substring({x.sql}, {p.sql}, {n.sql})", f"substring({x._name}, {_name_of(pos)}, {_name_of(length)})")  # (Spark's: a start below 0 counts from the end)


def concat(*cols):
    """Texts (a number as its text), bytes or arrays joined, NULL where any part is: the node's `spark_concat`, which Spark
    SQL's concat is too (SQL's concat skips a NULL)."""
    cs = [c if isinstance(c, Column) else _col(c) for c in cols]
    return Column(f"spark_concat({', '.join(c.sql for c in cs)})", f"concat({', '.join(c._name for c in cs)})")


def reverse(col):
    """A text's characters in reverse order, or an array's elements: the node's `spark_reverse`, Spark SQL's reverse."""
    x = _col(col)
    return Column(f"spark_reverse({x.sql})", f"reverse({x._name})")


def concat_ws(sep, *cols):
    cs = [c if isinstance(c, Column) else _col(c) for c in cols]
    return Column(f"concat_ws({_lit(sep).sql}, {', '.join(c.sql for c in cs)})", f"concat_ws({sep}, {', '.join(c._name for c in cs)})")


def regexp_replace(c, pattern, replacement):
    x = _col(c)
    return Column(f"regexp_replace({x.sql}, {_lit(pattern).sql}, {_lit(replacement).sql}, 'g')",
                  f"regexp_replace({x._name}, {_name_of(pattern)}, {_name_of(replacement)}, 1)")


def regexp_extract(c, pattern, idx):
    """PySpark's regexp_extract: group `idx` of the first match, '' when there is no match or the
    group took no part, and NULL for a NULL. The match is the whole text with the pattern in its middle,
    and the group is replaced in: a group that took no part is '' there, where regexp_match drops it and
    shifts the ones after it. Group 0 is the whole match: the pattern goes in one more group."""
    x = _col(c)
    group, pat = int(idx), pattern
    if group == 0:
        group, pat = 1, f"({pattern})"
    whole = "^[\\s\\S]*?(?:" + pat + ")[\\s\\S]*$"  # (any text before and after; the flags of the pattern are its own)
    got = f"regexp_replace({x.sql}, {_lit(whole).sql}, {_lit('${' + str(group) + '}').sql})"
    return Column(f"CASE WHEN {x.sql} IS NULL THEN NULL WHEN NOT regexp_like({x.sql}, {_lit(pat).sql}) THEN '' ELSE {got} END",
                  f"regexp_extract({x._name}, {pattern}, {idx})")


def split(c, pattern, limit=-1):
    """PySpark's split: `pattern` is a regular expression, and a `limit` above 0 keeps that many parts,
    the last one holding the rest of the text. DataFusion has no regex split, so each match is marked
    with U+0001 and the text cut there. A text that already holds U+0001 is an error (the CAST below
    fails with its message), never a cut in the wrong place."""
    if not isinstance(limit, int) or isinstance(limit, bool):
        raise NotImplementedError("split(s, pattern, limit): the limit is a number here, not a column")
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


_TRUNC = {"yyyy": "year", "yy": "year", "mm": "month", "mon": "month", "dd": "day"}  # (Spark's granularity names for SQL's)


def date_trunc(fmt, c):
    x = _col(c)
    unit = _TRUNC.get(fmt.lower(), fmt.lower())
    return Column(_instant(f"date_trunc({_lit(unit).sql}, {_wall(x.sql)})"), f"date_trunc({fmt}, {x._name})")


_TRUNC_UNIT = {"year": "year", "yyyy": "year", "yy": "year", "month": "month", "mon": "month", "mm": "month",
               "week": "week", "quarter": "quarter"}  # (trunc's formats, as the node's date_trunc units)


def trunc(date, format):  # noqa: A001 (PySpark's name)
    """The date at the start of its year, month, quarter or week (a Monday), by `format` (`'year'`, `'mm'`…)."""
    unit = _TRUNC_UNIT.get(format.lower()) if isinstance(format, str) else None
    if unit is None:
        raise NotImplementedError(f"trunc(date, {format!r}): the formats are year (yyyy, yy), month (mon, mm), quarter and week")
    x = _col(date)
    return Column(f"CAST(date_trunc('{unit}', CAST({_wall(x.sql)} AS DATE)) AS DATE)", f"trunc({x._name}, {format})")


_DAY = {"sun": 0, "sunday": 0, "mon": 1, "monday": 1, "tue": 2, "tuesday": 2, "wed": 3, "wednesday": 3,
        "thu": 4, "thursday": 4, "fri": 5, "friday": 5, "sat": 6, "saturday": 6}


def next_day(date, dayOfWeek):  # (PySpark's name for the argument)
    """The first date after `date` that is `dayOfWeek` (`'Sun'`, `'sunday'`…, case-insensitive): never `date` itself."""
    day = _DAY.get(dayOfWeek.lower()) if isinstance(dayOfWeek, str) else None
    if day is None:
        raise NotImplementedError(f"next_day(date, {dayOfWeek!r}): the days are Mon to Sun, by their names or their first three letters")
    x = _col(date)
    d = f"CAST({_wall(x.sql)} AS DATE)"  # (dow counts from Sunday = 0; the steps are 1 to 7)
    return Column(f"date_add({d}, CAST((({day} - CAST(date_part('dow', {d}) AS INT) - 1 + 14) % 7) + 1 AS INT))",
                  f"next_day({x._name}, {dayOfWeek})")


def _utf8(name, charset):
    if not isinstance(charset, str) or charset.upper().replace("-", "") != "UTF8":
        raise NotImplementedError(f"{name}(col, {charset!r}): only UTF-8 is here (the node's encode and decode take no charset names)")


def encode(col, charset):
    """A string's UTF-8 bytes: the node's cast of text to bytes (a string is valid UTF-8, so every value is exact)."""
    _utf8("encode", charset)
    x = _col(col)
    return Column(f"CAST({x.sql} AS BYTEA)", f"encode({x._name}, {charset})")


def decode(col, charset):
    """Bytes as text in `charset` (UTF-8, US-ASCII, ISO-8859-1, UTF-16BE, UTF-16LE, UTF-16 or UTF-32): the node's
    `spark_decode`, which refuses bytes that aren't the charset's, as Spark 4's decode does."""
    x = _col(col)
    return Column(f"spark_decode({x.sql}, {_lit(charset).sql})", f"decode({x._name}, {charset})")


def _utf8_valid(name):
    """`validate_utf8` and `try_validate_utf8`: the text where it is UTF-8 (an error, or NULL, where it isn't), the
    node's `spark_<name>`."""
    def go(str):  # noqa: A002 (PySpark's name)
        x = _col(str)
        return Column(f"spark_{name}({x.sql})", f"{name}({x._name})")
    go.__name__ = name
    return go


validate_utf8, try_validate_utf8 = _utf8_valid("validate_utf8"), _utf8_valid("try_validate_utf8")


def _xpath(name):
    """`xpath` and its kin: an XPath 1.0 path, a literal (`F.lit('a/b/text()')`), evaluated on the XML text of each row, as
    Spark's; the node's `spark_<name>`, which refuses text that isn't XML."""
    def go(xml, path):
        x, p = _col(xml), _col(path)
        return Column(f"spark_{name}({x.sql}, {p.sql})", f"{name}({x._name}, {p._name})")
    go.__name__ = name
    return go


xpath, xpath_boolean, xpath_double, xpath_number, xpath_float, xpath_int, xpath_long, xpath_short, xpath_string = (
    _xpath(n) for n in ("xpath", "xpath_boolean", "xpath_double", "xpath_number", "xpath_float", "xpath_int", "xpath_long",
                        "xpath_short", "xpath_string"))


def _xml_options(options):
    """An XML function's options as the node's literal map, `map(make_array(k, …), make_array(v, …))`: Spark's text (a bool
    as `true` or `false`). The node reads the options Spark's XML functions have, and refuses the others by name."""
    if not options:
        return ""
    keys = ", ".join(_lit(str(k)).sql for k in options)
    values = ", ".join(_lit(str(v).lower() if isinstance(v, bool) else str(v)).sql for v in options.values())
    return f", map(make_array({keys}), make_array({values}))"


def schema_of_xml(xml, options=None):
    """PySpark's schema_of_xml: the DDL Spark infers from a literal XML text (`STRUCT<a: BIGINT>`), the node's
    `spark_schema_of_xml`. from_xml reads it as its schema."""
    x = _lit(xml) if isinstance(xml, str) else xml
    return Column(f"spark_schema_of_xml({x.sql}{_xml_options(options)})", f"schema_of_xml({x._name})")


def from_xml(col, schema, options=None):
    """PySpark's from_xml: each row's XML text read as the schema, the node's `spark_from_xml`. The schema is a DDL string
    (`STRUCT<a: BIGINT>`, `a BIGINT`), a StructType, or schema_of_xml of a literal: a literal, as Spark's."""
    if isinstance(schema, Column):
        s = schema
    elif isinstance(schema, str) or hasattr(schema, "fields"):
        s = _lit(_json_ddl(schema))
    else:
        raise TypeError(f"from_xml(col, schema): the schema is a DDL string, a StructType or schema_of_xml(…), not {type(schema).__name__}")
    x = _col(col)
    return Column(f"spark_from_xml({x.sql}, {s.sql}{_xml_options(options)})", f"from_xml({x._name})")


def to_xml(col, options=None):
    """PySpark's to_xml: a struct as XML text, its fields a line each (`rowTag` names its element), the node's
    `spark_to_xml`."""
    x = _col(col)
    return Column(f"spark_to_xml({x.sql}{_xml_options(options)})", f"to_xml({x._name})")


# A zone id as the node reads it: a region (America/Los_Angeles, Etc/GMT+5), UTC, GMT, or an offset (+01:00).
_ZONE = re.compile(r"(?:[A-Za-z][A-Za-z_]*(?:/[A-Za-z0-9_+-]+)+|UTC|GMT|[+-]\d\d:?\d\d)$")
# The short names Spark reads as Java does (`ZoneId.SHORT_IDS`): each one's zone id.
_SHORT_ZONES = {"ACT": "Australia/Darwin", "AET": "Australia/Sydney", "AGT": "America/Argentina/Buenos_Aires", "ART": "Africa/Cairo",
                "AST": "America/Anchorage", "BET": "America/Sao_Paulo", "BST": "Asia/Dhaka", "CAT": "Africa/Harare",
                "CNT": "America/St_Johns", "CST": "America/Chicago", "CTT": "Asia/Shanghai", "EAT": "Africa/Addis_Ababa",
                "ECT": "Europe/Paris", "EST": "-05:00", "HST": "-10:00", "IET": "America/Indiana/Indianapolis", "IST": "Asia/Kolkata",
                "JST": "Asia/Tokyo", "MIT": "Pacific/Apia", "MST": "-07:00", "NET": "Asia/Yerevan", "NST": "Pacific/Auckland",
                "PLT": "Asia/Karachi", "PNT": "America/Phoenix", "PRT": "America/Puerto_Rico", "PST": "America/Los_Angeles",
                "SST": "Pacific/Guadalcanal", "VST": "Asia/Ho_Chi_Minh"}


def _zone(name, tz):
    """A time zone argument: a Column, a zone id, or a short name Java reads (PST is America/Los_Angeles, as in Spark)."""
    if isinstance(tz, Column):
        return tz
    zone = _SHORT_ZONES.get(tz, tz) if isinstance(tz, str) else tz
    if not isinstance(zone, str) or not _ZONE.match(zone):
        raise NotImplementedError(f"{name}(ts, {tz!r}): the node reads zone ids such as America/Los_Angeles, Java's short names "
                                  "such as PST, and offsets such as +09:00; write one of those")
    out = _lit(zone)
    out._name = _lit(tz)._name  # (named as it was written: from_utc_timestamp(ts, PST))
    return out


# The names of UTC: a session zone that is one of them is UTC's, in which an instant is its own wall-clock time.
_UTC = {"UTC", "Etc/UTC", "Etc/UCT", "UCT", "GMT", "Etc/GMT", "GMT0", "Etc/GMT0", "Z", "Zulu", "Etc/Zulu", "Universal",
        "Etc/Universal", "Greenwich", "Etc/Greenwich", "+00:00", "-00:00", "+0000", "+00"}


def _session_zone():
    """The session's time zone (`spark.sql.session.timeZone`, a short name such as PST as its region), or None where it is
    UTC or unset. Pondra's TIMESTAMP is an instant, UTC's microseconds, as Spark's is: the zone matters only where text or
    parts become an instant (`spark_timestamp`, `spark_instant`) or an instant becomes wall-clock time (`spark_wall`, what a
    field, a format, a date and a shown row read), the node's functions in src/sparksql/zones.rs, which Spark SQL's are too."""
    from . import SparkSession
    session = SparkSession._active
    zone = session._conf.get("spark.sql.session.timeZone") if session is not None else None
    zone = _SHORT_ZONES.get(zone, zone) if zone else None
    return None if zone is None or zone in _UTC else zone


def _zone_unread(what):
    """Spark SQL text (`spark.sql`, `expr`, `selectExpr`, a filter's text) is read by the node's Spark front, which doesn't
    apply the session's zone yet: in one that isn't UTC, its text and parts would be read as UTC's and its fields be UTC's,
    and then be shown in the zone (the 12-02 audit's H2). So it is refused there, until the node's front reads the zone."""
    z = _session_zone()
    if z is not None:
        raise NotImplementedError(f"{what} with spark.sql.session.timeZone {z}: Spark SQL text doesn't read the session's time zone "
                                  "yet, so its timestamps would be UTC's; write it with F's functions, which read the zone, or set "
                                  "the zone to UTC")


def _wall(sql):
    """`sql` as its wall-clock time in the session's zone where it is a TIMESTAMP; a date or text is wall-clock time already."""
    z = _session_zone()
    return sql if z is None else f"spark_wall({sql}, {_lit(z).sql})"


def _instant(sql):
    """Wall-clock time in the session's zone (a TIMESTAMP made of fields, as date_trunc makes one) as its instant."""
    z = _session_zone()
    return sql if z is None else f"spark_instant({sql}, {_lit(z).sql})"


def _timestamp(sql, fmt=None):
    """Spark's `to_timestamp(x[, fmt])`, and its `CAST(x AS TIMESTAMP)`: text (in Spark's pattern `fmt`, Java's letters, a
    text or a Column of them) or a date read in the session's zone, a timestamp as the instant it is, a number its seconds
    since 1970."""
    pattern = "" if fmt is None else ", " + (fmt.sql if isinstance(fmt, Column) else _lit(fmt).sql)
    return f"spark_timestamp({sql}, {_lit(_session_zone() or 'UTC').sql}{pattern})"


def _walled(c):
    """A column read as its wall-clock time (`_wall`), under its own name."""
    x = _col(c)
    return Column(_wall(x.sql), x._name)


def from_utc_timestamp(timestamp, tz):
    """Spark's: the instant whose UTC wall-clock time is the timestamp's wall-clock time in `tz` (text read in the session's
    zone first), so it shows as `tz`'s time where the session's zone is UTC."""
    x, z = _col(timestamp), _zone("from_utc_timestamp", tz)
    return Column(f"spark_wall({_timestamp(x.sql)}, {z.sql})", f"from_utc_timestamp({x._name}, {z._name})")


def to_utc_timestamp(timestamp, tz):
    """Spark's: the timestamp's UTC wall-clock time read as `tz`'s, as an instant (text read in the session's zone first)."""
    x, z = _col(timestamp), _zone("to_utc_timestamp", tz)
    return Column(f"spark_instant({_timestamp(x.sql)}, {z.sql})", f"to_utc_timestamp({x._name}, {z._name})")


def convert_timezone(sourceTz, targetTz, sourceTs):  # noqa: N803 (PySpark's names)
    """Spark's: wall-clock time (a TIMESTAMP_NTZ: text, or a timestamp's wall-clock time in the session's zone) in `sourceTz`
    (the session's zone where it is None) as wall-clock time in `targetTz`. The zones are Columns, as PySpark's
    (`F.lit('Asia/Hong_Kong')`)."""
    src = _col(sourceTz) if sourceTz is not None else Column(_lit(_session_zone() or "UTC").sql, "current_timezone()")
    tgt, x = _col(targetTz), _col(sourceTs)
    return Column(_instant(f"spark_wall(spark_instant({_wall(x.sql)}, {src.sql}), {tgt.sql})"),
                  f"convert_timezone({src._name}, {tgt._name}, {x._name})")


def to_date(c, fmt=None):
    x = _col(c)
    w = _wall(x.sql)
    return Column(f"to_date({w})" if fmt is None else f"to_date({w}, {_lit(_chrono(fmt)).sql})",
                  f"to_date({x._name})" if fmt is None else f"to_date({x._name}, {fmt})")


def to_timestamp(c, fmt=None):
    """Text (in Spark's pattern `fmt`, `yyyy-MM-dd HH:mm:ss`, where one is given) or a date as its instant in the session's
    zone, as Spark's: `spark_timestamp`. Text that names its own zone or offset (`…Z`, `…+02:00`) is that instant."""
    x = _col(c)
    return Column(_timestamp(x.sql, fmt), f"to_timestamp({x._name})" if fmt is None else f"to_timestamp({x._name}, {fmt})")


def _chrono(fmt):
    """A Java date pattern (`yyyy-MM-dd HH:mm:ss`) as chrono's (`%Y-%m-%d %H:%M:%S`)."""
    for java, c in (("yyyy", "%Y"), ("MM", "%m"), ("dd", "%d"), ("HH", "%H"), ("mm", "%M"), ("ss", "%S"), ("SSS", "%3f")):
        fmt = fmt.replace(java, c)
    return fmt


def _part(name, part, plus=""):
    return lambda c: Column(f"CAST(date_part('{part}', {_wall(_col(c).sql)}){plus} AS INT)", f"{name}({(_col(c))._name})")


hour, minute, second = (_part(n, p) for n, p in (("hour", "hour"), ("minute", "minute"), ("second", "second")))


def _field(name):
    """Spark's `name` of a date, a timestamp or text of one (`year`, `quarter`, `dayofweek`, `dayname`…): the node's
    `spark_<name>`, which Spark SQL's `name` is too."""
    return lambda c: Column(f"spark_{name}({_wall(_col(c).sql)})", f"{name}({_col(c)._name})")


year, quarter, month, day, dayofmonth, dayofyear, weekofyear, dayofweek, dayname = (
    _field(n) for n in ("year", "quarter", "month", "day", "dayofmonth", "dayofyear", "weekofyear", "dayofweek", "dayname"))


def _on_date(name):
    """The node's `name` of a date, of a date, a timestamp or text of one (Spark reads the text as a date; the node's
    function takes a DATE alone)."""
    return lambda c: Column(f"{name}(CAST(CAST({_wall(_col(c).sql)} AS TIMESTAMP) AS DATE))", f"{name}({_col(c)._name})")


weekday, monthname = _on_date("weekday"), _on_date("monthname")


def datediff(end, start):
    e, s = (_col(x) for x in (end, start))
    return Column(f"CAST(CAST({_wall(e.sql)} AS DATE) - CAST({_wall(s.sql)} AS DATE) AS INT)", f"datediff({e._name}, {s._name})")


def date_add(c, days):
    """The date `days` after `c` (a number, a column's name or a Column); a string is read as a date."""
    x, n = _col(c), _arg(days)
    return Column(f"date_add(CAST({_wall(x.sql)} AS DATE), CAST({n.sql} AS INT))", f"date_add({x._name}, {_name_of(days)})")


def date_sub(c, days):
    x, n = _col(c), _arg(days)
    return Column(f"date_add(CAST({_wall(x.sql)} AS DATE), -CAST({n.sql} AS INT))", f"date_sub({x._name}, {_name_of(days)})")


def dateadd(start, days):
    """PySpark's dateadd: date_add's, under its name in Spark 3.5 and later (its column is `date_add(…)`)."""
    return date_add(start, days)


def last_day(date):
    x = _col(date)
    return Column(f"last_day(CAST({_wall(x.sql)} AS DATE))", f"last_day({x._name})")


def add_months(start, months):
    x, n = _col(start), _arg(months)
    return Column(f"add_months(CAST({_wall(x.sql)} AS DATE), CAST({n.sql} AS INT))", f"add_months({x._name}, {_name_of(months)})")


def current_date():
    """Today in the session's zone."""
    return Column("current_date()" if _session_zone() is None else f"CAST({_wall('now()')} AS DATE)", "current_date()")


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


def array_prepend(col, value):
    """The array with `value` first (PySpark's order: the array, then the value; the node's is the reverse)."""
    x = _col(col)
    v = value if isinstance(value, Column) else _lit(value)
    return Column(f"(CASE WHEN {x.sql} IS NULL THEN NULL ELSE array_prepend({v.sql}, {x.sql}) END)", f"array_prepend({x._name}, {v._name})")


def bitwise_not(c):
    x = _col(c)
    return Column(f"bitwise_not({x.sql})", f"~{x._name}")


def broadcast(df):
    return df  # (the planner decides)


def rand(seed=None):
    """A random number in [0, 1). With a seed it is PySpark's own generator's, which pondra doesn't have."""
    if seed is not None:
        raise NotImplementedError("rand(seed): PySpark's seeded numbers aren't pondra's; rand() without a seed")
    return Column("rand()", "rand()")


def randn(seed=None):
    if seed is not None:
        raise NotImplementedError("randn(seed): PySpark's seeded numbers aren't pondra's; randn() without a seed")
    return Column("randn()", "randn()")


def _hashed(name, sql, cols):
    """A hash of the columns: `'*'` is every column of the frame, as the frame names them when the column is bound."""
    from . import _EVERY
    cs = [Column(_EVERY, _EVERY) if isinstance(c, str) and c == "*" else _col(c) for c in cols]
    if not cs:
        raise NotImplementedError(f"{name}(): Spark's {name} takes at least one column")
    return Column(f"{sql}({', '.join(c.sql for c in cs)})", f"{name}({', '.join(c._name for c in cs)})")


def xxhash64(*cols):
    """Spark's xxHash64 of the columns (seed 42), a BIGINT; `'*'` is every column of the frame."""
    return _hashed("xxhash64", "xxhash64", cols)


def hash(*cols):  # noqa: A001 (PySpark's name)
    """Spark's Murmur3 hash of the columns (seed 42), an INT, as Spark's `hash` gives it: a NULL is passed over, so a row of
    NULLs is 42. `'*'` is every column of the frame. `spark_hash` on the node."""
    return _hashed("hash", "spark_hash", cols)


def percentile_approx(col, percentage, accuracy=10000):
    raise NotImplementedError("percentile_approx: Spark's approximation isn't the node's (approx_percentile_cont interpolates, so its answers differ); "
                              "write approx_percentile_cont(x, p) for an approximate percentile, or a sort in spark.sql")


def months_between(date1, date2, roundOff=True):
    """Spark's (`spark_months_between`, which Spark SQL's `months_between` is too): the months from date2 to date1, whole
    where both fall on the same day of their months or both on the last day of them; otherwise the whole months plus the
    days and whole seconds past, over a 31-day month, rounded to 8 digits unless roundOff is False. Dates are read at
    midnight, text as a timestamp."""
    a, b = _col(date1), _col(date2)
    flag = "true" if roundOff else "false"
    return Column(f"spark_months_between({_wall(a.sql)}, {_wall(b.sql)}, {flag})", f"months_between({a._name}, {b._name}, {flag})")


def _csv_options(options, name, keys):
    """The separator (`sep` or `delimiter`, a comma by default) and the flags of CSV's options that `name` takes (`keys`, by their
    names in Spark's casing). Another option is refused by name."""
    sep, flags = ",", {}
    for k, v in (options or {}).items():
        key = k.lower()
        if key in ("sep", "delimiter"):
            sep = v
        elif key in {x.lower() for x in keys}:
            flags[key] = v in (True, "true", "True")
        else:
            raise NotImplementedError(f"{name}(…, options): the option {k!r} isn't here; the options are "
                                      f"{', '.join(['sep', *keys]) or 'sep'}, and other CSV options are written in spark.sql")
    if not isinstance(sep, str) or len(sep) != 1:
        raise NotImplementedError(f"{name}(…, options): the separator is one character")
    return sep, flags


def to_csv(col, options=None):
    """PySpark's to_csv: a struct's fields as one CSV line, joined by the separator. NULL is nothing, an empty text is `""`, and a
    text with the separator, a quote or a line break is quoted (its quotes doubled). The struct is built in the call with
    F.struct, since a column's fields aren't known until its frame is; a field's text is its CAST to text (a date or a
    timestamp isn't Spark's CSV form)."""
    sep, _ = _csv_options(options, "to_csv", ())
    fields = getattr(col, "_fields", None)
    if fields is None:
        raise NotImplementedError("to_csv(col): the struct's fields aren't known to a call on a column; build the struct in the call "
                                  "(to_csv(struct('a', 'b'))), or write the line from its fields in spark.sql")
    s, empty, q, qq = _lit(sep).sql, _lit("").sql, _lit('"').sql, _lit('""').sql
    quote_me = _lit('["\r\n]').sql
    parts = []
    for c in fields:
        t = f"CAST({c.sql} AS VARCHAR)"
        parts.append(f"(CASE WHEN {c.sql} IS NULL THEN {empty} WHEN {t} = {empty} THEN {qq} "
                     f"WHEN strpos({t}, {s}) > 0 OR regexp_like({t}, {quote_me}) THEN {q} || replace({t}, {q}, {qq}) || {q} "
                     f"ELSE {t} END)")
    line = ", ".join(p if i == 0 else f"{s}, {p}" for i, p in enumerate(parts))
    return Column(f"concat({line})", f"to_csv({col._name})")


# The types of a from_csv schema, as the node casts them (Spark's names, and the aliases it also takes).
_CSV_TYPES = {"INT": "INT", "INTEGER": "INT", "BIGINT": "BIGINT", "LONG": "BIGINT", "DOUBLE": "DOUBLE", "BOOLEAN": "BOOLEAN",
              "STRING": "STRING"}


def _csv_schema(schema, name):
    """The fields of a schema, as [(name, type)]: a DDL string (`a INT, b STRING`), or schema_of_csv's answer of a literal."""
    text = getattr(schema, "_csv_schema", None) if isinstance(schema, Column) else schema
    if not isinstance(text, str):
        raise NotImplementedError(f"{name}(col, schema): the schema is a DDL string (\"a INT, b STRING\") or schema_of_csv of a "
                                  "literal line; a column's values don't give a schema")
    body = text.strip()
    if body.upper().startswith("STRUCT<") and body.endswith(">"):
        body = body[len("STRUCT<"):-1]
    fields = []
    for part in body.split(","):
        bits = part.split(":", 1) if ":" in part else part.split(None, 1)
        if len(bits) != 2 or not bits[0].strip():
            raise NotImplementedError(f"{name}(col, {text!r}): a field is a name and a type, as 'a INT'")
        field, kind = bits[0].strip().strip("`"), bits[1].strip().upper()
        if kind not in _CSV_TYPES:
            raise NotImplementedError(f"{name}(col, {text!r}): the types are {', '.join(_CSV_TYPES)}; {kind} is written in spark.sql")
        fields.append((field, _CSV_TYPES[kind]))
    return fields


def _csv_cells(line, sep):
    """The fields of a CSV line, quotes read as Spark's reader reads them: a quoted field keeps its separators, and "" in it is a
    quote. The line is cut at its quotes: the odd pieces are inside quotes and kept as they are; in the others the separators
    become \x01 (where the line is cut afterwards), and an empty one between two quoted pieces is an escaped quote."""
    pieces = f"string_to_array(CAST({line} AS VARCHAR), '\"')"  # (typed: the node's lambda takes its variable's type from the plan)
    z = f"z_{next(_LAMBDA_IDS)}"
    piece, at = f"{z}['1']", f"{z}['2']"
    each = (f"CASE WHEN {at} % 2 = 1 THEN {piece} "
            f"WHEN {piece} = '' AND {at} > 0 AND {at} < cardinality({pieces}) - 1 THEN '\"' "
            f"ELSE replace({piece}, {_lit(sep).sql}, chr(1)) END")
    read = f"string_to_array(array_to_string(array_transform(arrays_zip({pieces}, range(0, cardinality({pieces}))), {z} -> {each}), ''), chr(1))"
    return f"(CASE WHEN strpos({line}, '\"') = 0 THEN string_to_array({line}, {_lit(sep).sql}) ELSE {read} END)"


def from_csv(col, schema, options=None):
    """PySpark's from_csv: a line of text as a struct of the schema's fields, each cut at the separator and read as its type; a
    field that doesn't read as its type, or is empty, is NULL. A quoted field keeps its separators, and "" in it is a quote."""
    sep, flags = _csv_options(options, "from_csv", ("ignoreLeadingWhiteSpace",))
    fields = _csv_schema(schema, "from_csv")
    x = _col(col)
    cells = _csv_cells(x.sql, sep)
    pairs = []
    for i, (field, kind) in enumerate(fields):
        raw = f"array_element({cells}, {i + 1})"
        if flags.get("ignoreleadingwhitespace"):
            raw = f"ltrim({raw})"
        t = f"NULLIF({raw}, {_lit('').sql})"
        if kind in ("INT", "BIGINT"):
            value = f"(CASE WHEN regexp_like({t}, {_lit('^[+-]?[0-9]+$').sql}) THEN TRY_CAST({t} AS {kind}) END)"
        elif kind == "BOOLEAN":
            value = f"(CASE WHEN regexp_like({t}, {_lit('^(?i)(true|false)$').sql}) THEN TRY_CAST({t} AS BOOLEAN) END)"
        elif kind == "DOUBLE":
            value = f"TRY_CAST({t} AS DOUBLE)"
        else:
            value = t
        pairs.append(f"{_lit(field).sql}, {value}")
    return Column(f"(CASE WHEN {x.sql} IS NULL THEN NULL ELSE named_struct({', '.join(pairs)}) END)", f"from_csv({x._name})")


_CSV_INT = re.compile(r"[+-]?\d+")
_CSV_DOUBLE = re.compile(r"[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?")


def _csv_kind(text):
    """The type schema_of_csv infers for one field's text (quotes already off): Spark's INT, BIGINT, DOUBLE, BOOLEAN or STRING."""
    if re.match(r"\d{4}-\d{2}-\d{2}", text) or text.lstrip("+-") in ("NaN", "Infinity"):
        raise NotImplementedError(f"schema_of_csv({text!r}): a date, timestamp or NaN is inferred as Spark does, not here; "
                                  "write the schema as a DDL string")
    if text == "":
        return "STRING"
    if text.lower() in ("true", "false"):
        return "BOOLEAN"
    if _CSV_INT.fullmatch(text):
        n = int(text)
        if -2**31 <= n < 2**31:
            return "INT"
        if -2**63 <= n < 2**63:
            return "BIGINT"
        raise NotImplementedError(f"schema_of_csv({text!r}): a number beyond a BIGINT is a DECIMAL in Spark, not here")
    if _CSV_DOUBLE.fullmatch(text):
        return "DOUBLE"
    return "STRING"


def schema_of_csv(csv, options=None):
    """PySpark's schema_of_csv: the DDL of a literal CSV line's fields, as `STRUCT<_c0: INT, _c1: STRING>`, each typed from its text
    (quotes off). It takes a literal (F.lit or a str), since the schema is set when the call is made; from_csv reads it."""
    sep, _ = _csv_options(options, "schema_of_csv", ())
    c = _lit(csv) if isinstance(csv, str) else csv
    if not (isinstance(c, Column) and isinstance(c._name, str) and c.sql == _lit(c._name).sql):
        raise NotImplementedError("schema_of_csv(csv): the line is a literal (F.lit(…), or a str), as the schema is set when the call "
                                  "is made; a column's values don't give one, so write the schema as a DDL string")
    fields = next(_csv_mod.reader([c._name], delimiter=sep), [])
    if not fields:
        raise NotImplementedError("schema_of_csv: the line has no fields")
    ddl = "STRUCT<" + ", ".join(f"_c{i}: {_csv_kind(v)}" for i, v in enumerate(fields)) + ">"
    out = Column(_lit(ddl).sql, f"schema_of_csv({c._name})")
    out._csv_schema = ddl
    return out


# JSON is text here: a value is read from its parent's text by json_get_json (its raw text), and typed as Spark's JSON reader
# types it. A schema is ("int" | "bigint" | "double" | "boolean" | "string") or ("struct", [(name, type)]) or ("array", type).
# The node reads a text it can't parse without failing (json_get_* give what is there), so a text is read only where
# json_length (NULL for a text that isn't JSON) says it parses as the object or array the schema asks for.
_JSON_TYPES = {"INT": "int", "INTEGER": "int", "BIGINT": "bigint", "LONG": "bigint", "DOUBLE": "double", "BOOLEAN": "boolean",
               "STRING": "string"}
_JSON_CASTS = {"int": "INT", "bigint": "BIGINT", "double": "DOUBLE", "boolean": "BOOLEAN"}
# A number's text as the type reads it (a quoted number, or a float for an int, is NULL, as Spark's reader gives).
_JSON_TEXT = {"int": r"^-?[0-9]+$", "bigint": r"^-?[0-9]+$", "double": r"^-?(0|[1-9][0-9]*)([.][0-9]+)?([eE][+-]?[0-9]+)?$",
              "boolean": r"^(true|false)$"}


def _json_fields(body, name, whole):
    """The fields of a DDL body (`a INT, b STRUCT<c: STRING>`), as [(name, type)]; a comma inside <…> is no separator."""
    parts, depth, cur = [], 0, ""
    for ch in body:
        depth += (ch == "<") - (ch == ">")
        if ch == "," and depth == 0:
            parts.append(cur)
            cur = ""
        else:
            cur += ch
    parts.append(cur)
    fields = []
    for part in parts:
        m = re.fullmatch(r"\s*`?([^`:\s<>]+)`?\s*:?\s*(\S.*?)\s*", part, re.S)
        if m is None:
            raise NotImplementedError(f"{name}(…, {whole!r}): a field is a name and a type, as 'a INT'")
        fields.append((m.group(1), _json_type(m.group(2), name, whole)))
    return fields


def _json_type(text, name, whole):
    """One type of a DDL: a primitive, STRUCT<…> or ARRAY<…>. A MAP is refused by name."""
    t = text.strip()
    up = t.upper()
    if up.startswith("STRUCT<") and t.endswith(">"):
        return ("struct", _json_fields(t[len("STRUCT<"):-1], name, whole))
    if up.startswith("ARRAY<") and t.endswith(">"):
        return ("array", _json_type(t[len("ARRAY<"):-1], name, whole))
    if up.startswith("MAP<"):
        raise NotImplementedError(f"{name}(…, {whole!r}): a MAP schema isn't here; read the object's keys with json_object_keys "
                                  "and each value in spark.sql")
    if up in _JSON_TYPES:
        return _JSON_TYPES[up]
    raise NotImplementedError(f"{name}(…, {whole!r}): the types are INT, BIGINT, DOUBLE, BOOLEAN, STRING, STRUCT<…> and ARRAY<…>; "
                              f"{t} is written in spark.sql")


def _json_ddl(t):
    """A pondra StructType, ArrayType or a type's simpleString, as its DDL text."""
    if isinstance(t, str):
        return t
    if isinstance(t, type):
        raise NotImplementedError(f"from_json(…, schema): give the type an instance, as {t.__name__}()")
    if hasattr(t, "fields"):
        return "STRUCT<" + ", ".join(f"`{f.name}`: {_json_ddl(f.dataType)}" for f in t.fields) + ">"
    if hasattr(t, "elementType"):
        return f"ARRAY<{_json_ddl(t.elementType)}>"
    if hasattr(t, "keyType"):
        return f"MAP<{_json_ddl(t.keyType)},{_json_ddl(t.valueType)}>"
    return t.simpleString()


def _json_schema(schema, name):
    """The type of a from_json schema: a DDL string (`a INT`, or STRUCT<…>/ARRAY<…>), schema_of_json's answer of a literal, or
    pondra's StructType or ArrayType. A column's values don't give a schema."""
    if isinstance(schema, Column):
        text = getattr(schema, "_json_schema", None)
    elif isinstance(schema, str):
        text = schema
    elif hasattr(schema, "fields") or hasattr(schema, "elementType") or hasattr(schema, "keyType"):
        text = _json_ddl(schema)
    else:
        text = None
    if not isinstance(text, str):
        raise NotImplementedError(f"{name}(col, schema): the schema is a DDL string (\"a INT\"), a StructType or ArrayType, or "
                                  "schema_of_json of a literal; a column's values don't give a schema")
    t = text.strip()
    if t.upper().startswith(("STRUCT<", "ARRAY<", "MAP<")) and t.endswith(">"):
        kind = _json_type(t, name, text)
    else:
        kind = ("struct", _json_fields(t, name, text))
    if kind[0] == "struct" and not kind[1]:
        raise NotImplementedError(f"{name}(col, schema): the schema has no fields")
    return kind


def _json_object_gate(x):
    """True where the text is a JSON object (json_length is NULL for a text that doesn't parse, and a scalar's is NULL too)."""
    return f"(json_length({x}) IS NOT NULL AND left(ltrim({x}), 1) = {_lit('{').sql})"


def _json_value(kind, parent, key):
    """The SQL of a value of `kind` at `key` (a field's name, or an array index's SQL) in the JSON text `parent` (SQL), where
    the parent is an object or an array. A struct or an array is NULL where the value isn't one (not NULL fields)."""
    raw = f"json_get_json({parent}, {key})"
    if kind == "string":  # (a string is its text unquoted; a number, true or false is its raw text, an object or an array its
        # text without the spaces outside its strings, as Spark's reader writes it back)
        quote = _lit('"').sql  # (Python before 3.12 takes no backslash in an f-string's braces)
        return (f"(CASE WHEN {raw} IS NULL OR {raw} = 'null' THEN NULL WHEN left({raw}, 1) = {quote} "
                f"THEN json_get_str({parent}, {key}) WHEN left({raw}, 1) IN ('{{', '[') "
                f"THEN regexp_replace({raw}, {_lit(_JSON_SPACES).sql}, '${{1}}', 'g') ELSE {raw} END)")
    if isinstance(kind, tuple) and kind[0] == "struct":
        fields = ", ".join(f"{_lit(n).sql}, {_json_value(t, raw, _lit(n).sql)}" for n, t in kind[1])
        return f"(CASE WHEN left({raw}, 1) = {_lit('{').sql} THEN named_struct({fields}) END)"
    if isinstance(kind, tuple):
        i = f"i_{next(_LAMBDA_IDS)}"
        return (f"(CASE WHEN left({raw}, 1) = {_lit('[').sql} THEN "
                f"array_transform(range(0, json_length({raw})), {i} -> {_json_value(kind[1], raw, i)}) END)")
    return f"(CASE WHEN regexp_like({raw}, {_lit(_JSON_TEXT[kind]).sql}) THEN TRY_CAST({raw} AS {_JSON_CASTS[kind]}) END)"


def _json_top(kind, x):
    """A whole JSON text as the top-level kind (a struct or an array): NULL where the text is NULL or blank; a struct of NULL
    fields where the text isn't an object, as Spark's reader gives a malformed record; an array's NULL where it isn't an array."""
    blank = f"({x} IS NULL OR trim({x}) = '')"
    if kind[0] == "struct":
        gate = _json_object_gate(x)
        fields = ", ".join(f"{_lit(n).sql}, (CASE WHEN {gate} THEN {_json_value(t, x, _lit(n).sql)} END)" for n, t in kind[1])
        return f"(CASE WHEN {blank} THEN NULL ELSE named_struct({fields}) END)"
    gate = f"(json_length({x}) IS NOT NULL AND left(ltrim({x}), 1) = {_lit('[').sql})"
    i = f"i_{next(_LAMBDA_IDS)}"
    return (f"(CASE WHEN {blank} THEN NULL WHEN {gate} THEN "
            f"array_transform(range(0, json_length({x})), {i} -> {_json_value(kind[1], x, i)}) END)")


def from_json(col, schema, options=None):
    """PySpark's from_json: a JSON text read as the schema, a DDL string (`"a INT, b STRUCT<c: STRING>"`), a StructType or
    ArrayType of pondra's types, or schema_of_json's answer. Each field is read as its type: INT, BIGINT, DOUBLE, BOOLEAN, STRING
    (a number, true or false as its text), a nested STRUCT or ARRAY. A field that is missing or doesn't read as its type is NULL,
    and a text that isn't an object gives NULL fields. A NULL or blank text is NULL. Options and MAP are refused by name."""
    if options:
        raise NotImplementedError("from_json(col, schema, options): the options aren't here (allowUnquotedFieldNames and the rest); "
                                  "write the JSON in spark.sql")
    kind = _json_schema(schema, "from_json")
    x = _col(col)
    return Column(_json_top(kind, x.sql), f"from_json({x._name})")


_JSON_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_JSON_SPACES = r'("(?:[^"\\]|\\.)*")|\s+'  # (a string, kept by the replacement's ${1}, or spaces outside one, dropped)
_JSON_BARE = re.compile(r'("(?:[^"\\]|\\.)*")|([{,]\s*)([A-Za-z_][A-Za-z0-9_]*)(\s*:)')


def _json_no_constant(name):
    raise NotImplementedError(f"schema_of_json: {name} isn't JSON that Spark infers here; write the schema as a DDL string")


def _json_pairs(pairs):
    keys = [k for k, _ in pairs]
    if len(set(keys)) != len(keys):
        raise NotImplementedError("schema_of_json: an object with a key twice isn't checked here; write the schema as a DDL string")
    return dict(pairs)


def _json_infer(v):
    """The DDL type Spark infers for a JSON value: BIGINT and DOUBLE numbers, STRING, BOOLEAN, ARRAY<…> and STRUCT<…> (its fields
    sorted by name). The cases whose inference isn't checked here (a null, an empty array or object, a number beyond a BIGINT,
    arrays that mix types) are refused by name."""
    if v is None:
        raise NotImplementedError("schema_of_json: a null's type is Spark's inference rule, not checked here; write the schema as a DDL string")
    if isinstance(v, bool):
        return "BOOLEAN"
    if isinstance(v, int):
        if -2**63 <= v < 2**63:
            return "BIGINT"
        raise NotImplementedError(f"schema_of_json: the number {v} is beyond a BIGINT, a DECIMAL in Spark, not here")
    if isinstance(v, float):
        if v in (float("inf"), float("-inf")):
            raise NotImplementedError("schema_of_json: a number beyond a DOUBLE isn't here")
        return "DOUBLE"
    if isinstance(v, str):  # (a date's or timestamp's text too: Spark infers them only with inferTimestamp, off by default)
        return "STRING"
    if isinstance(v, dict):
        if not v:
            raise NotImplementedError("schema_of_json: an empty object's schema is Spark's inference rule, not checked here")
        for k in v:
            if not _JSON_KEY.fullmatch(k):
                raise NotImplementedError(f"schema_of_json: the key {k!r} needs quoting in the DDL, not here")
        return f"STRUCT<{', '.join(f'{k}: {_json_infer(v[k])}' for k in sorted(v))}>"  # (Spark's inference sorts the fields by name)
    if not v:
        raise NotImplementedError("schema_of_json: an empty array's element type is Spark's inference rule, not checked here")
    ts = {_json_infer(e) for e in v}
    if len(ts) == 1:
        return f"ARRAY<{ts.pop()}>"
    if ts == {"BIGINT", "DOUBLE"}:
        return "ARRAY<DOUBLE>"
    raise NotImplementedError(f"schema_of_json: an array of mixed types ({', '.join(sorted(ts))}) isn't inferred here")


def schema_of_json(json, options=None):
    """PySpark's schema_of_json: the DDL Spark infers from a literal JSON text, as `STRUCT<a: BIGINT>` (integers BIGINT, decimals
    DOUBLE, text STRING, true and false BOOLEAN, an array ARRAY<…>). It takes a literal (F.lit or a str), since the schema is set
    when the call is made; from_json reads it. Options and the inference's refused cases are refused by name."""
    lenient = False  # (allowUnquotedFieldNames: a key that is a bare name is quoted before it is read; other options are refused)
    for k, v in (options or {}).items():
        if k == "allowUnquotedFieldNames" and v in (True, "true", "True"):
            lenient = True
        else:
            raise NotImplementedError(f"schema_of_json(json, options): the option {k!r} isn't here; allowUnquotedFieldNames is, "
                                      "and the others are written as a DDL string")
    c = _lit(json) if isinstance(json, str) else json
    if not (isinstance(c, Column) and isinstance(c._name, str) and c.sql == _lit(c._name).sql):
        raise NotImplementedError("schema_of_json(json): the text is a literal (F.lit(…), or a str), as the schema is set when the call "
                                  "is made; a column's values don't give one")
    text = c._name
    if lenient:  # (a bare name after { or , and before a colon, outside a string, is quoted)
        text = _JSON_BARE.sub(lambda m: m.group(0) if m.group(1) else f'{m.group(2)}"{m.group(3)}"{m.group(4)}', text)
    try:
        v = _json_mod.loads(text, object_pairs_hook=_json_pairs, parse_constant=_json_no_constant)
    except ValueError:
        raise NotImplementedError(f"schema_of_json({c._name!r}): the text isn't JSON, and Spark's answer for it isn't checked here")
    if not isinstance(v, (dict, list)):
        raise NotImplementedError("schema_of_json: a JSON object or array has a schema; a scalar's isn't checked here")
    ddl = _json_infer(v)
    out = Column(_lit(ddl).sql, f"schema_of_json({c._name})")
    out._json_schema = ddl
    return out


# A unit of timestamp_add: its slot in make_interval(years, months, weeks, days, hours, mins, secs), and its factor.
_INTERVAL = {"year": (0, 1), "quarter": (1, 3), "month": (1, 1), "week": (2, 1), "day": (3, 1), "hour": (4, 1), "minute": (5, 1)}


def timestamp_add(unit, quantity, ts):
    """`ts` moved by `quantity` of `unit` (year to minute), as PySpark's timestamp_add: an interval of that many."""
    key = unit.lower()
    if key not in _INTERVAL:
        raise NotImplementedError(f"timestamp_add('{unit}'): the units year to minute are here; seconds and finer, write ts + INTERVAL")
    slot, factor = _INTERVAL[key]
    q, t = _arg(quantity), _col(ts)
    amount = f"CAST({q.sql} AS INT)" if factor == 1 else f"CAST({q.sql} AS INT) * {factor}"
    parts = ["0"] * 7
    parts[slot] = amount
    # (a day or longer moves the wall-clock time in the session's zone, an hour or a minute the instant, as Spark's)
    at, interval = _timestamp(t.sql), f"make_interval({', '.join(parts)})"
    return Column(_instant(f"({_wall(at)} + {interval})") if slot <= 3 else f"({at} + {interval})",
                  f"timestampadd({unit}, {_name_of(quantity)}, {t._name})")


# JSON is text here (there is no VARIANT type): the functions read the text with the node's JSON functions.
_VARIANT_TYPES = {"int": "INT", "integer": "INT", "bigint": "BIGINT", "long": "BIGINT", "double": "DOUBLE", "float": "REAL",
                  "string": "VARCHAR", "boolean": "BOOLEAN"}


def parse_json(json):
    """PySpark's parse_json: the JSON text as it is (read with variant_get). Nothing checks that it parses."""
    x = _col(json)
    return Column(x.sql, f"parse_json({x._name})")


def is_variant_null(v):
    """True for JSON's null (the text `null`), not for a missing value."""
    x = _col(v)
    return Column(f"coalesce({x.sql} = 'null', false)", f"is_variant_null({x._name})")


def _variant_get(name, v, path, target, safe):
    x = _col(v)
    if isinstance(path, Column):  # (the node reads a path written out, as '$.a.b', not a column's value)
        raise NotImplementedError(f"{name}(…, path): the path is written out here, as '$.a.b', not a column")
    t = _VARIANT_TYPES.get(target.lower()) if isinstance(target, str) else None
    if t is None:
        raise NotImplementedError(f"{name}(…, '{target}'): the types int, bigint, double, float, string and boolean are here")
    cast = "TRY_CAST" if safe else "CAST"  # (json_extract_string: a text value without its quotes, as Spark gives it)
    return Column(f"{cast}(json_extract_string({x.sql}, {_lit(path).sql}) AS {t})", f"{name}({x._name}, {path}, {target})")


def variant_get(v, path, targetType):
    """The value at `path` (`$.a.b`) as `targetType`; NULL where the path isn't there."""
    return _variant_get("variant_get", v, path, targetType, safe=False)


def try_variant_get(v, path, targetType):
    """variant_get, NULL where the value doesn't have the type."""
    return _variant_get("try_variant_get", v, path, targetType, safe=True)


def schema_of_variant(v):
    raise NotImplementedError("schema_of_variant: JSON is text here, with no VARIANT type to give a schema of")


def schema_of_variant_agg(v):
    raise NotImplementedError("schema_of_variant_agg: JSON is text here, with no VARIANT type to give a schema of")


def try_parse_json(json):
    raise NotImplementedError("try_parse_json: JSON is text here and isn't checked, so invalid JSON can't be NULL; read the text with variant_get")


def get_json_object(json, path):
    """The text at `path` (`$.a.b`), NULL where it isn't there."""
    x = _col(json)
    return Column(f"json_extract_string({x.sql}, {_lit(path).sql})", f"get_json_object({x._name}, {path})")


def try_to_timestamp(c, fmt=None):
    """The timestamp of a text, NULL when it isn't one (the ISO form; a format is not here)."""
    if fmt is not None:
        raise NotImplementedError("try_to_timestamp(s, format): a format isn't a try on the node; try_to_timestamp(s) reads ISO text, to_timestamp(s, format) raises")
    x = _col(c)
    tried = f"TRY_CAST({x.sql} AS TIMESTAMP)"
    sql = tried if _session_zone() is None else f"(CASE WHEN {tried} IS NULL THEN NULL ELSE {_timestamp(x.sql)} END)"
    return Column(sql, f"try_to_timestamp({x._name})")


def try_to_number(c, fmt):
    raise NotImplementedError("try_to_number(s, format): the number formats ($, commas, decimals) aren't here; "
                              "write TRY_CAST(s AS DECIMAL(38, 0)) for plain digits")


def mask(col, upperChar=None, lowerChar=None, digitChar=None, otherChar=None):
    """The string with each upper-case letter replaced by `upperChar` ('X'), each lower-case one by `lowerChar` ('x'), each
    digit by `digitChar` ('n'), and each other character by `otherChar` (NULL, which keeps it), as the node's `spark_mask`.
    PySpark passes all five (`mask(data, X, x, n, NULL)`); a string there is a column's name, as PySpark reads it."""
    cs = [_col(col)] + [_lit(d) if v is None else _arg(v) for v, d in zip((upperChar, lowerChar, digitChar, otherChar), ("X", "x", "n", None))]
    return Column(f"spark_mask({', '.join(c.sql for c in cs)})", f"mask({', '.join(c._name for c in cs)})")


def _binary(name, col, fmt):
    """`to_binary` and `try_to_binary`: the bytes of text read as `fmt` (hex where there is none), as the node's
    `spark_<name>`. A string there is a column's name, as PySpark reads it."""
    cs = [_col(col)] + ([] if fmt is None else [_arg(fmt)])
    return Column(f"spark_{name}({', '.join(c.sql for c in cs)})", f"{name}({', '.join(c._name for c in cs)})")


def to_binary(col, format=None):  # noqa: A002 (PySpark's name)
    """The bytes of text read as `format` ('hex' by default, 'utf-8' or 'base64'); an error where the text isn't that format."""
    return _binary("to_binary", col, format)


def try_to_binary(col, format=None):  # noqa: A002 (PySpark's name)
    """As to_binary, but NULL where the text isn't that format."""
    return _binary("try_to_binary", col, format)


def _aes(name, input, key, rest, defaults):  # noqa: A002 (PySpark's names)
    """Spark's AES functions as the node's `spark_<name>`: the arguments PySpark leaves out are its defaults (`GCM`,
    `DEFAULT`, an empty IV and AAD), named as PySpark names them. A string there is a column's name."""
    cs = [_col(input), _col(key)] + [_lit(d) if v is None else _col(v) for v, d in zip(rest, defaults)]
    return Column(f"spark_{name}({', '.join(c.sql for c in cs)})", f"{name}({', '.join(c._name for c in cs)})")


def aes_encrypt(input, key, mode=None, padding=None, iv=None, aad=None):  # noqa: A002 (PySpark's names)
    """`input` encrypted with AES under `key` (16, 24 or 32 bytes), as Spark writes it: GCM by default (a 12-byte IV, the
    cipher text, a 16-byte tag), or CBC (a 16-byte IV first) or ECB, with PKCS padding. An empty IV is a random one; the
    AAD is GCM's. A node's: a page has no AES."""
    return _aes("aes_encrypt", input, key, (mode, padding, iv, aad), ("GCM", "DEFAULT", "", ""))


def aes_decrypt(input, key, mode=None, padding=None, aad=None):  # noqa: A002 (PySpark's names)
    """`input` (as aes_encrypt writes it) decrypted under `key`; an error where it doesn't decrypt."""
    return _aes("aes_decrypt", input, key, (mode, padding, aad), ("GCM", "DEFAULT", ""))


def try_aes_decrypt(input, key, mode=None, padding=None, aad=None):  # noqa: A002 (PySpark's names)
    """As aes_decrypt, NULL where the text doesn't decrypt (a wrong key, another AAD, a changed text)."""
    return _aes("try_aes_decrypt", input, key, (mode, padding, aad), ("GCM", "DEFAULT", ""))


def try_element_at(col, extraction):
    """The element of an array at a 1-based index (a negative one counts from the end), or the value of a map at a key; NULL
    where there is none. A string there is a column's name, as PySpark reads it (`try_element_at(data, 'b')`)."""
    x, e = _col(col), _arg(extraction)
    return Column(f"spark_try_element_at({x.sql}, {e.sql})", f"try_element_at({x._name}, {e._name})")


def element_at(col, extraction):
    """As try_element_at, but a string is a value (a map's key), not a column's name, as PySpark takes it, and an index past
    an array's end, or 0, raises, as PySpark's in ANSI mode, its default."""
    x, e = _col(col), (extraction if isinstance(extraction, Column) else _lit(extraction))
    return Column(f"spark_element_at({x.sql}, {e.sql})", f"element_at({x._name}, {e._name})")


def _try_arith(name, left, right):
    """`try_add` and the other arithmetic of two values, as the node's `spark_<name>`. A string there is a column's name."""
    cs = [_arg(left), _arg(right)]
    return Column(f"spark_{name}({', '.join(c.sql for c in cs)})", f"{name}({', '.join(c._name for c in cs)})")


def try_add(left, right):
    """Spark's `left + right`, NULL where it overflows (or a date and days, a date and an interval). `try_add('birth', 'age')`."""
    return _try_arith("try_add", left, right)


def try_subtract(left, right):
    """Spark's `left - right`, NULL where it overflows (or a date less days, a date less an interval)."""
    return _try_arith("try_subtract", left, right)


def try_multiply(left, right):
    """Spark's `left * right`, NULL where it overflows (or an interval times a number)."""
    return _try_arith("try_multiply", left, right)


def try_divide(left, right):
    """Spark's `left / right` (a DOUBLE for numbers), NULL where `right` is 0."""
    return _try_arith("try_divide", left, right)


def try_avg(col):
    """The average of a column's values: a DOUBLE of numbers, and of a DECIMAL(p, s) a DECIMAL(p + 4, s + 4), NULL where it
    overflows (the node's `spark_try_avg`)."""
    c = _col(col)
    return Column(f"spark_try_avg({c.sql})", f"try_avg({c._name})")


def current_catalog():
    raise NotImplementedError("current_catalog(): the lake has no catalog named as Spark's spark_catalog; current_database() is the lake's schema")


def string_agg(col, delimiter=None):
    """The values joined by `delimiter`; with none, joined by nothing (as PySpark's NULL delimiter)."""
    x = _col(col)
    d = _lit("") if delimiter is None else delimiter if isinstance(delimiter, Column) else _lit(delimiter)
    return Column(f"string_agg({x.sql}, {d.sql})", f"string_agg({x._name}, {'NULL' if delimiter is None else _name_of(delimiter)})")


def string_agg_distinct(col, delimiter=None):
    """As string_agg, of the distinct values, in their order (PySpark's examples give `abc`)."""
    return _distinct_agg("string_agg", col, delimiter)


def _distinct_agg(label, col, delimiter):
    """`string_agg_distinct` and `listagg_distinct`: the distinct values joined by `delimiter`, in their order. Bytes are
    refused, as listagg refuses them: the node joins text."""
    if isinstance(delimiter, (bytes, bytearray)) or (isinstance(delimiter, Column) and delimiter._name.startswith("X'")):
        raise NotImplementedError(f"{label}_distinct(col, bytes): the node joins text, not bytes; write the bytes in spark.sql")
    x = _col(col)
    d = _lit("") if delimiter is None else delimiter if isinstance(delimiter, Column) else _lit(delimiter)
    return Column(f"string_agg(DISTINCT {x.sql}, {d.sql} ORDER BY {x.sql})",
                  f"{label}(DISTINCT {x._name}, {'NULL' if delimiter is None else _name_of(delimiter)})")


def levenshtein(left, right, threshold=None):
    """The edits from `left` to `right`; with a threshold, -1 when there are more than it."""
    a, b = _col(left), _col(right)
    d = f"levenshtein({a.sql}, {b.sql})"
    if threshold is None:
        return Column(d, f"levenshtein({a._name}, {b._name})")
    t = _arg(threshold)
    return Column(f"(CASE WHEN {d} > {t.sql} THEN -1 ELSE {d} END)", f"levenshtein({a._name}, {b._name}, {_name_of(threshold)})")


def _like(op, name, src, pattern, escape):
    if escape is not None:  # (the node takes an ESCAPE only with the pattern written out, not a column)
        raise NotImplementedError(f"{name}(s, pattern, escape): the node takes an escape only with the pattern written out; write the LIKE in spark.sql")
    s, p = _col(src), _col(pattern)
    return Column(f"({s.sql} {op} {p.sql})", f"{name}({s._name}, {p._name})")


def like(src, pattern, escapeChar=None):
    return _like("LIKE", "like", src, pattern, escapeChar)


def ilike(src, pattern, escapeChar=None):
    return _like("ILIKE", "ilike", src, pattern, escapeChar)


def replace(src, search, replace=None):
    """`search` taken out of `src`, or replaced by `replace` (a column or text, as PySpark takes them)."""
    s, f = _col(src), _col(search)
    r = _lit("") if replace is None else _col(replace)
    shown = "" if replace is None else f", {r._name}"
    return Column(f"replace({s.sql}, {f.sql}, {r.sql})", f"replace({s._name}, {f._name}{shown})")


def udtf(cls=None, returnType=None, *, useArrow=None):
    raise NotImplementedError("udtf: Python table functions aren't on the node; write a SQL table function, or a udf (F.udf) for each row")


# The node's lambdas take one parameter (array_transform, array_filter, array_any_match), so a Python function of two is
# walked over a zip: arrays_zip's fields '1' and '2' are the elements, and a map's entries are its {key, value} structs.
_LAMBDA_IDS = itertools.count()


def _lambda_names(f, *arities):
    """f's parameters as PySpark names its lambda variables: the parameter's name and a number (x_0, i_1, …)."""
    names = [f"{p}_{next(_LAMBDA_IDS)}" for p in inspect.signature(f).parameters]
    if len(names) not in arities:
        raise NotImplementedError(f"a function of {len(names)} parameters here: this one takes {' or '.join(str(a) for a in arities)}")
    return names


def _apply(f, args):
    """f's answer for the Columns `args`: a Column, or the literal of a value it returns."""
    out = f(*args)
    return out if isinstance(out, Column) else _lit(out)


def _unless_null(x, sql):
    return f"(CASE WHEN {x.sql} IS NULL THEN NULL ELSE {sql} END)"


def _lambda_label(name, x, body, names):
    """The name PySpark gives a lambda call: `transform(values, lambdafunction((x_0 * 2), x_0))`."""
    return f"{name}({x._name}, lambdafunction({body._name}, {', '.join(names)}))"


def _over_elements(x, f):
    """The elements of the array `x` for f, as the node's lambda: (what the lambda walks, `variable -> body`, the body, the
    names). f takes an element, or an element and its 0-based index: then the array is x zipped with the indexes, and the
    lambda reads the element and the index from the zip's fields '1' and '2'."""
    names = _lambda_names(f, 1, 2)
    if len(names) == 1:
        body = _apply(f, [Column(names[0], names[0])])
        return x.sql, f"{names[0]} -> {body.sql}", body, names
    z = f"z_{next(_LAMBDA_IDS)}"
    body = _apply(f, [Column(f"{z}['1']", names[0]), Column(f"{z}['2']", names[1])])
    return f"arrays_zip({x.sql}, range(0, cardinality({x.sql})))", f"{z} -> {body.sql}", body, names


def transform(col, f):
    """PySpark's transform: each element through f, or through f of the element and its 0-based index. NULL for a NULL array."""
    x = _col(col)
    source, lam, body, names = _over_elements(x, f)
    return Column(_unless_null(x, f"array_transform({source}, {lam})"), _lambda_label("transform", x, body, names))


def filter(col, f):  # noqa: A001 (PySpark's name)
    """PySpark's filter: the elements f is true for (a NULL answer drops the element), f of an element, or of an element and its
    0-based index. NULL for a NULL array."""
    x = _col(col)
    source, lam, body, names = _over_elements(x, f)
    if len(names) == 1:
        kept = f"array_filter({source}, {lam})"
    else:  # (the zip's elements, to take back their element field)
        w = f"w_{next(_LAMBDA_IDS)}"
        kept = f"array_transform(array_filter({source}, {lam}), {w} -> {w}['1'])"
    return Column(_unless_null(x, kept), _lambda_label("filter", x, body, names))


def exists(col, f):
    """PySpark's exists: whether f is true for an element. Three-valued as PySpark's: NULL where no element is true and one's answer
    is NULL, and NULL for a NULL array."""
    x = _col(col)
    names = _lambda_names(f, 1)
    body = _apply(f, [Column(names[0], names[0])])
    return Column(_unless_null(x, f"array_any_match({x.sql}, {names[0]} -> {body.sql})"), _lambda_label("exists", x, body, names))


def forall(col, f):
    """PySpark's forall: whether f is true for every element: false where one's answer is false, NULL where none is false and one's
    is NULL, and NULL for a NULL array."""
    x = _col(col)
    names = _lambda_names(f, 1)
    body = _apply(f, [Column(names[0], names[0])])
    failing = f"array_any_match({x.sql}, {names[0]} -> (NOT {body.sql}))"
    return Column(_unless_null(x, f"(NOT {failing})"), _lambda_label("forall", x, body, names))


def zip_with(left, right, f):
    """PySpark's zip_with: f of the elements at each position, as an array; the shorter array's missing elements are NULL.
    NULL where either array is."""
    a, b = _col(left), _col(right)
    names = _lambda_names(f, 2)
    z = f"z_{next(_LAMBDA_IDS)}"
    body = _apply(f, [Column(f"{z}['1']", names[0]), Column(f"{z}['2']", names[1])])
    sql = (f"(CASE WHEN {a.sql} IS NULL OR {b.sql} IS NULL THEN NULL "
           f"ELSE array_transform(arrays_zip({a.sql}, {b.sql}), {z} -> {body.sql}) END)")
    return Column(sql, f"zip_with({a._name}, {b._name}, lambdafunction({body._name}, {', '.join(names)}))")


def arrays_zip(*cols):
    """PySpark's arrays_zip: the elements at each position, as structs whose fields are named by their columns (a column's name, else
    its place). The shorter array is padded with NULLs; NULL where any array is."""
    xs = [_col(c) for c in cols]
    names = [x._name if x._named else str(i) for i, x in enumerate(xs)]
    z = f"z_{next(_LAMBDA_IDS)}"
    fields = ", ".join(f"{_lit(n).sql}, {z}['{i + 1}']" for i, n in enumerate(names))
    nulls = " OR ".join(f"{x.sql} IS NULL" for x in xs)
    zipped = f"arrays_zip({', '.join(x.sql for x in xs)})"
    return Column(f"(CASE WHEN {nulls} THEN NULL ELSE array_transform({zipped}, {z} -> named_struct({fields})) END)",
                  f"arrays_zip({', '.join(x._name for x in xs)})")


def transform_keys(col, f):
    """PySpark's transform_keys: each key through f(key, value), the values kept. NULL for a NULL map."""
    m = _col(col)
    names = _lambda_names(f, 2)
    e = f"e_{next(_LAMBDA_IDS)}"
    body = _apply(f, [Column(f"{e}['key']", names[0]), Column(f"{e}['value']", names[1])])
    entries = f"array_transform(map_entries({m.sql}), {e} -> named_struct('key', {body.sql}, 'value', {e}['value']))"
    return Column(_unless_null(m, f"map_from_entries({entries})"),
                  f"transform_keys({m._name}, lambdafunction({body._name}, {', '.join(names)}))")


def transform_values(col, f):
    """PySpark's transform_values: each value through f(key, value), the keys kept. NULL for a NULL map."""
    m = _col(col)
    names = _lambda_names(f, 2)
    e = f"e_{next(_LAMBDA_IDS)}"
    body = _apply(f, [Column(f"{e}['key']", names[0]), Column(f"{e}['value']", names[1])])
    entries = f"array_transform(map_entries({m.sql}), {e} -> named_struct('key', {e}['key'], 'value', {body.sql}))"
    return Column(_unless_null(m, f"map_from_entries({entries})"),
                  f"transform_values({m._name}, lambdafunction({body._name}, {', '.join(names)}))")


def map_filter(col, f):
    """PySpark's map_filter: the entries f(key, value) is true for (a NULL answer drops the entry). NULL for a NULL map."""
    m = _col(col)
    names = _lambda_names(f, 2)
    e = f"e_{next(_LAMBDA_IDS)}"
    body = _apply(f, [Column(f"{e}['key']", names[0]), Column(f"{e}['value']", names[1])])
    kept = f"array_filter(map_entries({m.sql}), {e} -> {body.sql})"
    return Column(_unless_null(m, f"map_from_entries({kept})"), f"map_filter({m._name}, lambdafunction({body._name}, {', '.join(names)}))")


def map_zip_with(map1, map2, f):
    """PySpark's map_zip_with: f(key, value1, value2) for each key of either map, the first map's keys in its order and then the
    second's new ones; a value a map lacks is NULL. NULL where either map is."""
    a, b = _col(map1), _col(map2)
    names = _lambda_names(f, 3)
    k = names[0]
    v1 = Column(f"array_element(map_extract({a.sql}, {k}), 1)", names[1])
    v2 = Column(f"array_element(map_extract({b.sql}, {k}), 1)", names[2])
    body = _apply(f, [Column(k, k), v1, v2])
    keys = f"array_distinct(array_concat(map_keys({a.sql}), map_keys({b.sql})))"
    entries = f"array_transform({keys}, {k} -> named_struct('key', {k}, 'value', {body.sql}))"
    return Column(f"(CASE WHEN {a.sql} IS NULL OR {b.sql} IS NULL THEN NULL ELSE map_from_entries({entries}) END)",
                  f"map_zip_with({a._name}, {b._name}, lambdafunction({body._name}, {', '.join(names)}))")


def map_concat(*cols):
    """PySpark's map_concat: the entries of the maps in one map. A key in two of them is a duplicate, which the node raises on as
    Spark's default does (the LAST_WIN setting isn't the node's). NULL where any map is."""
    _dedup_refused("map_concat")
    if len(cols) == 1 and isinstance(cols[0], (list, tuple)):
        cols = tuple(cols[0])
    ms = [_col(c) for c in cols]
    if not ms:
        raise NotImplementedError("map_concat(): at least one map")
    nulls = " OR ".join(f"{m.sql} IS NULL" for m in ms)
    # (the keys and the values each in one list: an empty map's, map(), are of no type, which a list of its entries can't be cast from)
    keys, values = (", ".join(f"{part}({m.sql})" for m in ms) for part in ("map_keys", "map_values"))
    return Column(f"(CASE WHEN {nulls} THEN NULL ELSE map(array_concat({keys}), array_concat({values})) END)",
                  f"map_concat({', '.join(m._name for m in ms)})")


def aggregate(col, initialValue, merge, finish=None):
    raise NotImplementedError("aggregate(col, zero, merge): the node has no fold, so no accumulator runs over the elements; "
                              "write the fold in spark.sql, or explode the array and group it")


def reduce(col, initialValue, merge, finish=None):
    raise NotImplementedError("reduce(col, zero, merge): the node has no fold, so no accumulator runs over the elements; "
                              "write the fold in spark.sql, or explode the array and group it")


def struct(*cols):
    """PySpark's struct: its fields are named as PySpark names them: a column by its name (`age`), any other value
    `col1`, `col2`, … by its place."""
    cs = [c if isinstance(c, Column) else _col(c) for c in cols]
    names = [c._name if c._named else f"col{i + 1}" for i, c in enumerate(cs)]
    fields = ", ".join(f"{_lit(n).sql}, {c.sql}" for n, c in zip(names, cs))
    out = Column(f"named_struct({fields})", f"struct({', '.join(c._name for c in cs)})")
    out._fields = cs  # (to_csv writes a struct built here field by field)
    return out


def shuffle(col, seed=None):
    """A random order of the elements, as PySpark's; with a seed, PySpark's own order, which the node doesn't have."""
    if seed is not None:
        raise NotImplementedError("shuffle(array, seed): PySpark's seeded order isn't the node's; shuffle(array) without a seed is a random order here too")
    x = _col(col)
    return Column(f"shuffle({x.sql})", f"shuffle({x._name})")


def array_size(col):
    """The number of elements, NULL for a NULL array (the node's cardinality counts the elements of nested arrays too)."""
    x = _col(col)
    return Column(f"CAST(array_length({x.sql}) AS INT)", f"array_size({x._name})")


def array_append(col, value):
    """The array with `value` last; NULL for a NULL array (the node makes [value] of it)."""
    x = _col(col)
    v = value if isinstance(value, Column) else _lit(value)
    return Column(f"(CASE WHEN {x.sql} IS NULL THEN NULL ELSE array_append({x.sql}, {v.sql}) END)", f"array_append({x._name}, {v._name})")


def arrays_overlap(a1, a2):
    """Whether the arrays share an element that isn't NULL. Otherwise NULL when both are non-empty and one holds a NULL,
    and false. The node counts two NULLs as the same element, so those are told apart here."""
    x, y = _col(a1), _col(a2)
    both = f"array_intersect({x.sql}, {y.sql})"  # (distinct, a NULL in it once)
    shared = (f"(CASE WHEN array_length({both}) = 0 THEN false WHEN array_length({both}) > 1 THEN true "
              f"ELSE ({both})[1] IS NOT NULL END)")

    def holds_null(s):
        return f"(array_length(array_intersect({s}, make_array(NULL))) > 0)"

    return Column(f"(CASE WHEN {x.sql} IS NULL OR {y.sql} IS NULL THEN NULL WHEN {shared} THEN true "
                  f"WHEN ({holds_null(x.sql)} OR {holds_null(y.sql)}) AND array_length({x.sql}) > 0 AND array_length({y.sql}) > 0 "
                  f"THEN NULL ELSE false END)", f"arrays_overlap({x._name}, {y._name})")


def flatten(col):
    """The elements of the arrays in an array. NULL where the array is NULL or holds a NULL array (the node drops the NULL)."""
    x = _col(col)
    return Column(f"(CASE WHEN {x.sql} IS NULL OR array_length(array_intersect({x.sql}, make_array(NULL))) > 0 "
                  f"THEN NULL ELSE flatten({x.sql}) END)", f"flatten({x._name})")


def json_object_keys(json):
    """The keys of a JSON object, in its order, as an array; NULL where the text isn't an object."""
    x = _col(json)
    return Column(f"json_keys({x.sql})", f"json_object_keys({x._name})")


def to_json(col, options=None):
    if options is not None:
        raise NotImplementedError("to_json(col, options): the options aren't here; write the JSON in spark.sql")
    x = _col(col)
    if x._name.startswith("parse_json("):  # (the node keeps the JSON text as written, where PySpark's variant is written compact)
        raise NotImplementedError("to_json(parse_json(…)): JSON is text here, and is kept as it is written (its spaces too); "
                                  "write the text itself, or spark.sql")
    return Column(f"to_json({x.sql})", f"to_json({x._name})")


def current_schema():
    """The current schema's name: the lake's default schema, public, is PySpark's default database, `default`."""
    return Column("(CASE WHEN current_schema() = 'public' THEN 'default' ELSE current_schema() END)", "current_schema()")


def typeof(col):
    """The name Spark gives the column's type (`int`, `string`, `array<bigint>`): the node's `spark_typeof`, Spark's own."""
    x = _col(col)
    return Column(f"spark_typeof({x.sql})", f"typeof({x._name})")


def current_database():
    """PySpark's name for the current schema (`current_schema`): `default`, as Spark's default database."""
    return current_schema()


def count_if(c):
    x = _col(c)
    return Column(f"count(*) FILTER (WHERE {x.sql})", f"count_if({x._name})")


def sum_distinct(c):
    x = _col(c)
    return Column(f"sum(DISTINCT {x.sql})", f"sum(DISTINCT {x._name})")


def every(c):
    x = _col(c)
    return Column(f"bool_and({x.sql})", f"every({x._name})")


def some(c):
    x = _col(c)
    return Column(f"bool_or({x.sql})", f"some({x._name})")


def std(c):
    x = _col(c)
    return Column(f"stddev_samp({x.sql})", f"std({x._name})")


def e():
    return Column("exp(1.0)", "E()")


def positive(c):
    x = _col(c)
    return Column(x.sql, f"(+ {x._name})")


def sign(c):
    x = _col(c)
    return Column(f"signum(CAST({x.sql} AS DOUBLE))", f"sign({x._name})")  # (a DOUBLE whatever it takes, as Spark's)


def nullifzero(c):
    x = _col(c)
    return Column(f"nullif({x.sql}, 0)", f"nullifzero({x._name})")


def equal_null(col1, col2):
    a, b = _col(col1), _col(col2)
    return Column(f"({a.sql} IS NOT DISTINCT FROM {b.sql})", f"({a._name} <=> {b._name})")


def isnotnull(c):
    return _col(c).isNotNull()


def lcase(s):
    x = _col(s)
    return Column(f"lower(CAST({x.sql} AS VARCHAR))", f"lcase({x._name})")


def ucase(s):
    x = _col(s)
    return Column(f"upper(CAST({x.sql} AS VARCHAR))", f"ucase({x._name})")


def asc_nulls_first(c):
    return _col(c).asc_nulls_first()


def asc_nulls_last(c):
    return _col(c).asc_nulls_last()


def desc_nulls_first(c):
    return _col(c).desc_nulls_first()


def desc_nulls_last(c):
    return _col(c).desc_nulls_last()


def log1p(c):
    """ln(1 + x), NULL at -1 and below. The node has no log1p: ln of (1 + x) alone loses the digits of a small x, so
    the log is scaled by x over the part of 1 + x that was kept."""
    d = f"CAST({_col(c).sql} AS DOUBLE)"
    u = f"(1 + {d})"
    return Column(f"(CASE WHEN {d} > -1 THEN (CASE WHEN {u} = 1 THEN {d} ELSE ln({u}) * {d} / ({u} - 1) END) END)",
                  f"LOG1P({_col(c)._name})")


def ceiling(c, scale=None):
    """A whole number (BIGINT) at no scale, as Spark's; with a scale, the ceiling at that many decimal places."""
    if scale is None:
        x = _col(c)
        return Column(f"CAST(ceil({x.sql}) AS BIGINT)", f"ceiling({x._name})")
    out = _at_scale("ceil", c, scale)
    out._name = f"ceiling({_col(c)._name}, {_name_of(scale)})"
    return out


def startswith(str, prefix):  # (PySpark's names for the arguments)
    """Whether the text starts with `prefix`, or the bytes with its bytes (the node's `spark_startswith`)."""
    s, p = _col(str), _col(prefix)
    return Column(f"spark_startswith({s.sql}, {p.sql})", f"startswith({s._name}, {p._name})")


def endswith(str, suffix):
    """Whether the text ends with `suffix`, or the bytes with its bytes (the node's `spark_endswith`)."""
    s, p = _col(str), _col(suffix)
    return Column(f"spark_endswith({s.sql}, {p.sql})", f"endswith({s._name}, {p._name})")


def contains(left, right):
    """Whether the text holds `right`, or the bytes its bytes (the node's `spark_contains`)."""
    a, b = _col(left), _col(right)
    return Column(f"spark_contains({a.sql}, {b.sql})", f"contains({a._name}, {b._name})")


def rlike(str, regexp):  # (PySpark's names for the arguments)
    s, p = _col(str), _col(regexp)
    return Column(f"regexp_like({s.sql}, {p.sql})", f"RLIKE({s._name}, {p._name})")


def regexp(str, regexp):  # noqa: F811 (PySpark's names for the arguments)
    s, p = _col(str), _col(regexp)
    return Column(f"regexp_like({s.sql}, {p.sql})", f"REGEXP({s._name}, {p._name})")


def regexp_substr(str, regexp):  # noqa: F811
    """The first match of the pattern, whole, or NULL where there is none: the node's first group, with the pattern in one more."""
    s, p = _col(str), _col(regexp)
    return Column(f"(CASE WHEN {s.sql} IS NULL OR {p.sql} IS NULL THEN NULL "
                  f"ELSE regexp_match({s.sql}, '(' || {p.sql} || ')')[1] END)", f"regexp_substr({s._name}, {p._name})")


def try_mod(dividend, divisor):
    """The remainder, NULL where the divisor is 0 (as Spark's try_mod)."""
    a, b = _col(dividend), _col(divisor)
    return Column(f"(CASE WHEN {b.sql} = 0 THEN NULL ELSE {a.sql} % {b.sql} END)", f"try_mod({a._name}, {b._name})")


def get(array, index):
    """The element at a 0-based index, NULL past the end or below 0 (the node's element counts from 1, and takes a negative
    index from the end)."""
    x, i = _col(array), _arg(index)
    return Column(f"(CASE WHEN {i.sql} < 0 THEN NULL ELSE array_element({x.sql}, CAST({i.sql} AS BIGINT) + 1) END)",
                  f"get({x._name}, {_name_of(index)})")


def create_map(*cols):
    """PySpark's create_map: keys and values alternate (`create_map(k1, v1, k2, v2)`), or one list of them."""
    if len(cols) == 1 and isinstance(cols[0], (list, tuple)):
        cols = tuple(cols[0])
    cs = [_arg(c) for c in cols]
    if not cs:  # (no entries: an empty map, as Spark's)
        return Column("map(make_array(), make_array())", "map()")
    if len(cs) % 2:
        raise NotImplementedError("create_map: its arguments are keys and values in pairs")
    keys = ", ".join(c.sql for c in cs[0::2])
    values = ", ".join(c.sql for c in cs[1::2])
    return Column(f"map(make_array({keys}), make_array({values}))", f"map({', '.join(c._name for c in cs)})")


def map_contains_key(map, key):  # (PySpark's name for the argument)
    m, k = _col(map), _arg(key)
    return Column(f"(CASE WHEN {m.sql} IS NULL OR {k.sql} IS NULL THEN NULL ELSE array_has(map_keys({m.sql}), {k.sql}) END)",
                  f"map_contains_key({m._name}, {_name_of(key)})")


# timestamp_diff's units: seconds in one, or months in one (a month's length differs, so those count months).
_DIFF_UNITS = {"microsecond": (1e-6, None), "millisecond": (1e-3, None), "second": (1, None), "minute": (60, None), "hour": (3600, None),
               "day": (86400, None), "week": (604800, None), "month": (None, 1), "quarter": (None, 3), "year": (None, 12)}


def timestamp_diff(unit, start, end):
    """Whole units from `start` to `end` (negative when `end` is first), as Spark's timestampdiff counts them (Java's
    `ChronoUnit.between`): a unit only once it has all passed. The node's date_diff counts the boundaries crossed instead
    (2024-01-31 to 2024-02-01 is a month there, none in Spark), so it isn't used."""
    u = _DIFF_UNITS.get(unit.lower()) if isinstance(unit, str) else None
    if u is None:
        raise NotImplementedError(f"timestamp_diff('{unit}'): the units are {', '.join(_DIFF_UNITS)}")
    a, b = _col(start), _col(end)
    ta, tb = _timestamp(a.sql), _timestamp(b.sql)
    seconds, months = u
    if seconds is None:  # (months count on the wall-clock times in the session's zone)
        ta, tb = _wall(ta), _wall(tb)
    if seconds is not None:
        n = f"CAST(trunc((date_part('epoch', {tb}) - date_part('epoch', {ta})) / {seconds}) AS BIGINT)"
    else:
        # (the months between their months, less one where the later one's day and time in its month is still before
        # the earlier one's: Jan 31 to Feb 29 is no month yet)
        rest = lambda t: f"(date_part('epoch', {t}) - date_part('epoch', date_trunc('month', {t})))"
        m = f"((date_part('year', {tb}) - date_part('year', {ta})) * 12 + date_part('month', {tb}) - date_part('month', {ta}))"
        whole = (f"CAST({m} - CASE WHEN {m} > 0 AND {rest(tb)} < {rest(ta)} THEN 1 WHEN {m} < 0 AND {rest(tb)} > {rest(ta)} THEN -1 "
                 f"ELSE 0 END AS BIGINT)")
        n = whole if months == 1 else f"({whole} / {months})"  # (toward zero, as Java's division)
    return Column(n, f"timestampdiff({unit}, {a._name}, {b._name})")


def _as_timestamp(name, c, fmt):
    """A timestamp of text, as to_timestamp; the pattern is a column or a column's name, as PySpark's. Pondra has one
    TIMESTAMP, an instant: `_ntz`'s is the instant whose wall-clock time in the session's zone is the text's, so it shows
    and reads as the text does."""
    x, f = _col(c), None if fmt is None else _col(fmt)
    return Column(_timestamp(x.sql, f), f"{name}({x._name})" if f is None else f"{name}({x._name}, {f._name})")


def to_timestamp_ntz(col, format=None):  # noqa: A002
    return _as_timestamp("to_timestamp_ntz", col, format)


def to_timestamp_ltz(col, format=None):  # noqa: A002
    return _as_timestamp("to_timestamp_ltz", col, format)


def try_make_interval(years=None, months=None, weeks=None, days=None, hours=None, mins=None, secs=None):
    """The interval of the parts, as make_interval; NULL where it overflows. The parts left out are 0, as PySpark writes them."""
    parts = [years, months, weeks, days, hours, mins, secs]
    given = [p for p in parts if p is not None]
    if any(p is None for p in parts[:len(given)]):
        raise NotImplementedError("try_make_interval(…): the parts left out come last (years, months, weeks, days, hours, mins, secs)")
    cs = [_col(p) for p in given]
    zeros = ["0"] * (7 - len(cs))
    return Column(f"make_interval({', '.join([c.sql for c in cs] + zeros)})",
                  f"try_make_interval({', '.join([c._name for c in cs] + zeros)})")


def _make_timestamp(name, years, months, days, hours, mins, secs, timezone=None, zoned=True):
    """Spark's (`spark_<name>`, which Spark SQL's `<name>` is too): a timestamp of date and time parts, seconds to the
    microsecond, 60 being the next minute. It raises where the parts make none, and the `try_` forms give NULL. A time zone column reads the
    parts as its local time; without one, as the session's (`_ntz`: the instant whose wall-clock time in the session's zone is
    the parts, so it shows them in any)."""
    cs = [_col(v) for v in (years, months, days, hours, mins, secs)]
    if timezone is not None:
        cs.append(_col(timezone))
    args = [c.sql for c in cs]
    if timezone is None and zoned and _session_zone() is not None:
        args.append(_lit(_session_zone()).sql)
    sql = f"spark_{name}({', '.join(args)})"
    shown = cs[:6] if name == "try_make_timestamp" else cs  # (Spark names try_make_timestamp's column without its zone)
    return Column(sql if zoned else _instant(sql), f"{name}({', '.join(c._name for c in shown)})")


def make_timestamp(years, months, days, hours, mins, secs, timezone=None):
    """A timestamp of the parts (seconds to microseconds, a DECIMAL(8, 6)); raises where they make none."""
    return _make_timestamp("make_timestamp", years, months, days, hours, mins, secs, timezone)


def try_make_timestamp(years, months, days, hours, mins, secs, timezone=None):
    """As make_timestamp, NULL where the parts don't make a timestamp (a month 13, a second 60.5)."""
    return _make_timestamp("try_make_timestamp", years, months, days, hours, mins, secs, timezone)


def make_timestamp_ltz(years, months, days, hours, mins, secs, timezone=None):
    """As make_timestamp: Pondra's one TIMESTAMP is Spark's TIMESTAMP_LTZ."""
    return _make_timestamp("make_timestamp_ltz", years, months, days, hours, mins, secs, timezone)


def try_make_timestamp_ltz(years, months, days, hours, mins, secs, timezone=None):
    """As try_make_timestamp."""
    return _make_timestamp("try_make_timestamp_ltz", years, months, days, hours, mins, secs, timezone)


def make_timestamp_ntz(years, months, days, hours, mins, secs):
    """As make_timestamp, a timestamp without a zone: the same in any session zone."""
    return _make_timestamp("make_timestamp_ntz", years, months, days, hours, mins, secs, zoned=False)


def try_make_timestamp_ntz(years, months, days, hours, mins, secs):
    """As try_make_timestamp, a timestamp without a zone: the same in any session zone."""
    return _make_timestamp("try_make_timestamp_ntz", years, months, days, hours, mins, secs, zoned=False)


def current_timezone():
    """The session's zone, set with spark.sql.session.timeZone: UTC where it isn't set, as every function reads it (Spark's
    is the machine's, which pondra doesn't read)."""
    from . import SparkSession
    session = SparkSession._active
    zone = session._conf.get("spark.sql.session.timeZone") if session is not None else None
    return Column(_lit(zone or "UTC").sql, "current_timezone()")


def date_from_unix_date(days):
    x = _col(days)
    return Column(f"date_add(CAST('1970-01-01' AS DATE), CAST({x.sql} AS INT))", f"date_from_unix_date({x._name})")


def timestamp_millis(col):
    x = _col(col)
    return Column(f"to_timestamp_millis({x.sql})", f"timestamp_millis({x._name})")


def timestamp_micros(col):
    raise NotImplementedError("timestamp_micros: the node shows a timestamp's sub-second digits as six, where Spark trims them; "
                              "write to_timestamp_micros in spark.sql")


def listagg(col, delimiter=None):
    """The values joined by `delimiter` (none: joined by nothing), NULLs left out, as string_agg. Bytes are refused: the
    node joins text only."""
    if isinstance(delimiter, (bytes, bytearray)) or (isinstance(delimiter, Column) and delimiter._name.startswith("X'")):
        raise NotImplementedError("listagg(col, bytes): the node joins text, not bytes; write the bytes in spark.sql")
    x = _col(col)
    d = _lit("") if delimiter is None else delimiter if isinstance(delimiter, Column) else _lit(delimiter)
    return Column(f"string_agg({x.sql}, {d.sql})", f"listagg({x._name}, {'NULL' if delimiter is None else _name_of(delimiter)})")


def listagg_distinct(col, delimiter=None):
    """As listagg, of the distinct values, in their order. Bytes are refused, as listagg refuses them."""
    return _distinct_agg("listagg", col, delimiter)


FALLBACK.update({"shuffle", "to_json", "flatten"})


# PySpark's names for functions it names unlike their SQL: the math ones in upper case, the arguments a call
# leaves out (`make_interval(…, 0)`, `overlay(…, -1)`), the one it hides (shuffle's seed), and an alias.
_UPPER = {"acos", "acosh", "asin", "asinh", "atan", "atan2", "atanh", "cbrt", "cos", "cosh", "cot", "csc", "degrees", "expm1", "hypot",
          "pi", "radians", "regexp_like", "sec", "signum", "sin", "sinh", "tan", "tanh"}
_FILL = {"make_dt_interval": ("0",) * 4, "make_interval": ("0",) * 7, "overlay": (None, None, None, "-1"),
         "regexp_instr": (None, None, "0"), "str_to_map": (None, ",", ":"),
         "substr": (None, None, "2147483647")}
_SHOWN = {"shuffle": 1}
# The arguments PySpark's signature takes as a literal (`str`, or `Any`), by their place in the call: a string there is
# its text (`trunc(d, 'year')`, `lpad(s, 6, '#')`), where a column's name is the default.
_LITS = {"array_join": (1, 2), "collate": (1,), "date_format": (1,), "format_string": (0,),
         "instr": (1,), "lpad": (2,), "rpad": (2,), "substring_index": (1,), "translate": (1, 2)}
# The arguments of the node's functions of a timestamp that read its wall-clock time (`_wall`), by their place.
_WALLS = {"date_format": (0,), "date_part": (1,), "datepart": (1,), "extract": (1,), "unix_date": (0,)}


def skewness(col):
    """The population's skewness, as Spark's: the node's `spark_skewness` (NULL where every value is the same)."""
    x = _col(col)
    return Column(f"spark_skewness({x.sql})", f"skewness({x._name})")


def kurtosis(col):
    """The population's excess kurtosis, as Spark's: the node's `spark_kurtosis` (NULL where every value is the same)."""
    x = _col(col)
    return Column(f"spark_kurtosis({x.sql})", f"kurtosis({x._name})")


def product(col):
    """The values multiplied, as a DOUBLE (NULLs passed over), as Spark's: the node's `spark_product`."""
    x = _col(col)
    return Column(f"spark_product({x.sql})", f"product({x._name})")


def conv(col, fromBase, toBase):
    """A number's digits in base `fromBase` as digits in base `toBase` (a negative one writes it signed), as Spark's:
    the node's `spark_conv`."""
    x = _col(col)
    return Column(f"spark_conv({x.sql}, {int(fromBase)}, {int(toBase)})", f"conv({x._name}, {int(fromBase)}, {int(toBase)})")


def grouping_id(*cols):
    """The grouping bits of `cols`, the first the highest, as a BIGINT; with none, of every column the group (a cube, a
    rollup, grouping sets) is by, which `agg` puts in for `grouping_id()`."""
    cs = [_col(c) for c in cols]
    if not cs:
        return Column("grouping_id()", "grouping_id()")
    return Column(f"CAST(grouping({', '.join(c.sql for c in cs)}) AS BIGINT)", f"grouping_id({', '.join(c._name for c in cs)})")


def __getattr__(name):
    """Any other of PySpark's functions: the SQL function of that name (`F.sha2("s", F.lit(256))`
    is `sha2(s, 256)`). Pondra's SQL has DataFusion's functions and Spark's own where DataFusion
    has none (`format_string`, `pmod`, `parse_url`, …); a name both have is DataFusion's meaning."""
    if name.startswith("_"):
        raise AttributeError(name)
    FALLBACK.add(name)  # (a node without it refuses it by name: errors.for_node_error)
    label = name.upper() if name in _UPPER else name
    walls = _WALLS.get(name, ())
    return lambda *cols: _f(label, *(_walled(c) if i in walls else c for i, c in enumerate(cols)), sql=name, fill=_FILL.get(name, ()),
                            shown=_SHOWN.get(name), lits=_LITS.get(name, ()))
