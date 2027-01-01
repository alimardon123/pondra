"""PySpark's names over Pondra's frames: a PySpark job moves by changing its imports (ADR-023).

    from pondra.spark import SparkSession, functions as F, Window   # was: from pyspark.sql import …
    spark = SparkSession.builder.remote("pondra://node:8080").getOrCreate()   # with no remote: a lake in memory
    df = spark.table("orders").where(F.col("amount") > 100).groupBy("user").agg(F.sum("amount"))
    df.show(); df.toPandas(); df.write.mode("overwrite").saveAsTable("top")

A DataFrame is a `pondra.Frame`: one SQL statement, run by the node. Where PySpark's meaning
differs from SQL's, the SQL says PySpark's: ascending sorts put nulls first, `/` divides as
doubles, columns are named as PySpark names them (`sum(amount)`, `count(1)`). What isn't here
raises `NotImplementedError` with the way round it (usually `spark.sql`), never a different answer:
RDDs, and Structured Streaming (a materialized view does that). Python udfs and udtfs run on the nodes.
"""
import collections.abc
import datetime
import copy
import inspect
import itertools
import math
import os
import re
import sys
import threading
import warnings
import weakref

from .. import client as _client
from ..frame import Frame, _MARK, _ids, _literal, _quote, _cast_sql, _table_name, sql_expr, trailing_order
from ..columns import Answer
from . import errors, types
from .udtf import AnalyzeArgument

_SIMPLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*$")
_NOVALUE = object()  # (na.replace's value, when it isn't given: None is a value)
TYPES = {"int": "INT", "integer": "INT", "bigint": "BIGINT", "long": "BIGINT", "short": "SMALLINT", "smallint": "SMALLINT", "byte": "TINYINT",
         "tinyint": "TINYINT", "double": "DOUBLE", "float": "REAL", "string": "VARCHAR", "boolean": "BOOLEAN", "bool": "BOOLEAN",
         "date": "DATE", "timestamp": "TIMESTAMP", "binary": "BYTEA", "decimal": "DECIMAL(10, 0)"}  # (Spark's `decimal` alone: (10, 0))


def _type(t):
    """A PySpark type (`"int"`, `IntegerType()`, `"decimal(10,2)"`) as SQL's."""
    t = t.simpleString() if hasattr(t, "simpleString") else str(t)
    return TYPES.get(t.lower(), re.sub(r"\bFLOAT\b(?!\s*:)", "REAL", t.upper()))  # (Spark's FLOAT is 4 bytes: a REAL, inside a nested type too)


_HEADER_TYPES = {"integer": "INT", "long": "BIGINT", "short": "SMALLINT", "byte": "TINYINT", "bool": "BOOLEAN", "decimal": "DECIMAL(10,0)"}


def _header_type(t):
    """A PySpark type as Spark writes it in a header (`CAST(x AS STRING)`): its SQL name, a decimal's with no space."""
    t = (t.simpleString() if hasattr(t, "simpleString") else str(t)).lower()
    return _HEADER_TYPES.get(t, t.upper().replace(" ", ""))


_LIST_ITEMS = {"int": "Int32", "integer": "Int32", "bigint": "Int64", "long": "Int64", "double": "Float64", "string": "Utf8",
               "boolean": "Boolean", "bool": "Boolean"}  # (an element type's Arrow name, for a list's cast)


def _typed(x, t):
    """`x` as the schema's type `t`: a list of a simple element type as the node's list (arrow_cast), else a CAST."""
    try:
        s = (t.simpleString() if hasattr(t, "simpleString") else str(t)).lower()
    except AttributeError:  # (a struct, or a list of one: its type is not written here)
        raise NotImplementedError("a struct in a schema isn't pondra.spark's yet: a schema takes simple types and lists of them; "
                                  "build the struct with F.struct(…) or named_struct in spark.sql") from None
    if "struct" in s or "map" in s:
        raise NotImplementedError("a struct or a map in a schema isn't pondra.spark's yet: a schema takes simple types and lists of them; "
                                  "build it with F.struct(…) or F.create_map in spark.sql")
    if m := re.fullmatch(r"array<(\w+)>", s):
        if m.group(1) not in _LIST_ITEMS:
            raise NotImplementedError(f"a list of {m.group(1)} in a schema: pondra.spark types lists of int, bigint, double, string and boolean")
        return f"arrow_cast({x}, {_literal('List(' + _LIST_ITEMS[m.group(1)] + ')')})"
    return _cast_sql(x, _type(t))


def _nests(t):
    """Whether a schema's type needs the Arrow path: a struct or a map, or a list of one or of an element `_typed` doesn't cast.
    Text types (`"int"`, `"array<int>"`) keep the cast path."""
    if isinstance(t, (types.StructType, types.MapType)):
        return True
    if isinstance(t, types.ArrayType):
        e = t.elementType
        return _nests(e) or isinstance(e, str) or e.simpleString().lower() not in _LIST_ITEMS
    return False


def _arrow_type(t):
    """A PySpark type as pyarrow's: a struct of its fields (nullable as given), a list, a map, or a simple type by its name."""
    import pyarrow as pa
    if isinstance(t, types.StructType):
        return pa.struct([pa.field(f.name, _arrow_type(f.dataType), f.nullable) for f in t.fields])
    if isinstance(t, types.ArrayType):
        return pa.list_(_arrow_type(t.elementType))
    if isinstance(t, types.MapType):
        return pa.map_(_arrow_type(t.keyType), _arrow_type(t.valueType))
    key = t.lower() if isinstance(t, str) else t.simpleString().lower()  # (a text type's name, or the one a PySpark type writes)
    if m := re.fullmatch(r"decimal(?:\((\d+),\s*(\d+)\))?", key):  # (Spark's bare decimal is (10, 0))
        return pa.decimal128(int(m.group(1) or 10), int(m.group(2) or 0))
    simple = {"int": pa.int32(), "integer": pa.int32(), "bigint": pa.int64(), "long": pa.int64(), "smallint": pa.int16(),
              "short": pa.int16(), "tinyint": pa.int8(), "byte": pa.int8(), "double": pa.float64(), "float": pa.float32(),
              "boolean": pa.bool_(), "bool": pa.bool_(), "string": pa.string(), "binary": pa.binary(), "date": pa.date32(),
              "timestamp": pa.timestamp("us")}  # (no zone: the node's TIMESTAMP, as the cast path reads it back)
    if key not in simple:
        raise NotImplementedError(f"a {key} inside a nested schema isn't pondra.spark's yet: give it as a PySpark type")
    return simple[key]


def _arrow_value(v, t):
    """A value of PySpark type `t` as pyarrow builds it: a struct from a Row or tuple (by position) or a dict (by name),
    a map from a dict (or pairs), a list from a list, nested at any depth; a simple value as it is."""
    if v is None:
        return None
    if isinstance(t, types.StructType):
        if isinstance(v, dict):
            return {f.name: _arrow_value(v.get(f.name), f.dataType) for f in t.fields}
        return {f.name: _arrow_value(x, f.dataType) for f, x in zip(t.fields, v)}
    if isinstance(t, types.ArrayType):
        return [_arrow_value(x, t.elementType) for x in v]
    if isinstance(t, types.MapType):
        items = v.items() if isinstance(v, dict) else v
        return [(_arrow_value(k, t.keyType), _arrow_value(x, t.valueType)) for k, x in items]
    return v


def _nested_frame(con, rows, names, kinds):
    """Rows whose schema holds structs, maps or lists of them, as an Arrow table of the schema's types (a row is a
    tuple, a Row or a dict; a value alone is a row of one column)."""
    import pyarrow as pa
    schema = pa.schema([pa.field(n, _arrow_type(t)) for n, t in zip(names, kinds)])
    cells = []
    for r in rows:
        if isinstance(r, dict):
            vals = [r.get(n) for n in names]
        elif isinstance(r, (list, tuple)):
            vals = list(r)
        else:
            vals = [r]
        cells.append({n: _arrow_value(x, t) for n, t, x in zip(names, kinds, vals)})
    if not cells:  # (a zero-row Arrow table loses its columns on the node: one row of NULLs, filtered out, keeps them and their types)
        return con.from_arrow(pa.Table.from_pylist([{}], schema=schema)).filter("FALSE")
    try:
        table = pa.Table.from_pylist(cells, schema=schema)
    except (pa.ArrowInvalid, pa.ArrowTypeError) as e:  # (PySpark converts some values to their field's type, e.g. an int under a string: not here yet)
        raise NotImplementedError(f"a value in a nested schema isn't its field's type ({e}): pondra.spark doesn't convert it yet; "
                                  "cast it in Python first") from e
    return con.from_arrow(table)


def _ticked(name):
    """A name in backticks, as PySpark writes a column whose name has dots: `a.b` is one column."""
    return len(name) > 2 and name[0] == name[-1] == "`"


_SPARK_TYPES = {"int64": "bigint", "int32": "int", "int16": "smallint", "int8": "tinyint", "bool": "boolean",
                "float": "float", "double": "double", "string": "string", "string_view": "string", "large_string": "string",
                "binary": "binary", "binary_view": "binary", "large_binary": "binary", "date32[day]": "date"}  # (a dtype's name, as PySpark writes it)


def _spark_type(t):
    """An Arrow type's name as PySpark's dtypes writes it (`bigint`, `timestamp`, `decimal(10,2)`), else Arrow's."""
    name = str(t)
    if name in _SPARK_TYPES:
        return _SPARK_TYPES[name]
    if m := re.fullmatch(r"decimal128\((\d+), (\d+)\)", name):
        return f"decimal({m.group(1)},{m.group(2)})"
    if m := re.fullmatch(r"timestamp\[\w+(, tz=.+)?\]", name):
        return "timestamp"  # (with a zone or without: Pondra's one TIMESTAMP is Spark's, read in the session's zone)
    return name


def _name_sql(name):
    """A column name as SQL: plain names unquoted (so they match any case, as PySpark does),
    `t.c` qualified, others quoted whole."""
    if _ticked(name):
        return _quote(name[1:-1])
    parts = name.split(".")
    if all(_SIMPLE.match(p) for p in parts):
        return name
    return _quote(name)


def _is_copy(name, of):
    """Is `name` the node's name for a second `of` (`name:1`, which a join's duplicate column gets)?"""
    return re.fullmatch(re.escape(of) + r":\d+", name) is not None


def _is_column(sql, name):
    """Is `sql` the column `name` itself (`id`, `"id"`), and not something made from it?"""
    return sql.lower() in (_name_sql(name).lower(), _quote(name).lower())


def _rekey(sql, name, new):
    """A sort's text with its column renamed (`id DESC NULLS LAST` becomes `k DESC NULLS LAST`);
    None when the text doesn't start with that column."""
    for ref in (_name_sql(name), _quote(name)):
        if sql.lower().startswith(ref.lower()):
            return _name_sql(new) + sql[len(ref):]
    return None


# ---------------------------------------------------------------- columns

_ARITHMETIC = {"+": "spark_add", "-": "spark_subtract", "*": "spark_multiply"}  # (the node's forms of Spark's `+`, `-` and `*`)


class Column:
    """A PySpark column: its SQL, and the name PySpark gives it."""

    __hash__ = None
    _named = False  # (a column or an alias: PySpark names a struct's field after it; any other value is `colN`)
    _subs = ()  # (the subqueries' rows its SQL names, `_subquery`: held while it is)

    def __init__(self, sql, name, sort=None):
        self.sql, self._name, self._sort = sql, name, sort
        if "/*pondra_sub_" in sql:  # (made of a column that holds a subquery's rows: hold them too, while that one still does)
            self._subs = tuple(r for r in (_SUBS.get(int(n)) for n in dict.fromkeys(_SUB.findall(sql))) if r is not None)

    def __repr__(self):
        return f"Column<'{_bind_text(self._name, None, label=True)}'>"

    def __bool__(self):
        raise ValueError("Cannot convert column into bool: please use '&' for 'and', '|' for 'or', '~' for 'not'")

    def _op(self, op, other, right=False, label=None):
        o = other if isinstance(other, Column) else _lit(other)
        a, b = (o, self) if right else (self, o)
        if op in _ARITHMETIC:  # (Spark's, which raise where whole numbers overflow, as ANSI's do; the node's wrap)
            return Column(f"{_ARITHMETIC[op]}({a.sql}, {b.sql})", f"({a._name} {op} {b._name})")
        sa, sb = (_compared(a, b), _compared(b, a)) if op in _COMPARES else (a.sql, b.sql)
        return Column(f"({sa} {op} {sb})", f"({a._name} {label or op} {b._name})")

    __add__ = lambda s, o: s._op("+", o)
    __radd__ = lambda s, o: s._op("+", o, True)
    __sub__ = lambda s, o: s._op("-", o)
    __rsub__ = lambda s, o: s._op("-", o, True)
    __mul__ = lambda s, o: s._op("*", o)
    __rmul__ = lambda s, o: s._op("*", o, True)
    __mod__ = lambda s, o: s._op("%", o)
    __eq__ = lambda s, o: s._op("=", o)
    __ne__ = lambda s, o: s._op("<>", o, label="!=")
    __lt__ = lambda s, o: s._op("<", o)
    __le__ = lambda s, o: s._op("<=", o)
    __gt__ = lambda s, o: s._op(">", o)
    __ge__ = lambda s, o: s._op(">=", o)
    __and__ = lambda s, o: s._op("AND", o)
    __or__ = lambda s, o: s._op("OR", o)
    __invert__ = lambda s: Column(f"(NOT {s.sql})", f"(NOT {s._name})")
    __neg__ = lambda s: Column(f"negative({s.sql})", f"negative({s._name})")  # (Spark's, which raises where it overflows)

    def __truediv__(self, o):  # (Spark's `/`, the node's own: a double of whole numbers, a DECIMAL of decimals)
        o = o if isinstance(o, Column) else _lit(o)
        return Column(f"spark_divide({self.sql}, {o.sql})", f"({self._name} / {o._name})")

    def __pow__(self, o):  # (PySpark's `**`: the node's power, as F.pow)
        o = o if isinstance(o, Column) else _lit(o)
        return Column(f"power({self.sql}, {o.sql})", f"POWER({self._name}, {o._name})")

    def __rtruediv__(self, o):
        o = o if isinstance(o, Column) else _lit(o)
        return Column(f"spark_divide({o.sql}, {self.sql})", f"({o._name} / {self._name})")

    def alias(self, *names, **options):
        gen = getattr(self, "_gen", None)
        if len(names) != 1 and not gen:  # (several names are a generator's: inline, explode of a map, stack, with a column each)
            raise NotImplementedError("alias(a, b): several names are for a generator (inline, stack); name one column, or write the SQL (F.expr or spark.sql)")
        if options:
            raise NotImplementedError(f"alias({', '.join(options)}=…): pondra keeps no column metadata; an alias keeps only the name")
        out = Column(self.sql, names[0] if names else self._name)
        out._named, out._ordered = True, getattr(self, "_ordered", None)
        _same_sql(self, out)
        _generator(self, out)
        if gen:  # (a generator's columns, named in order once select knows how many it has)
            out._gen_names = names
        return out

    def outer(self):
        """PySpark 4's outer reference: this column of the query around a subquery (`scalar()`, `exists()`), which each of
        the subquery's rows is matched against, a correlated subquery. `F.col("e1.k").outer()` names the outer DataFrame's
        alias; a bare `F.col("k").outer()` is the column of the query just around it."""
        n = next(_ids)
        qualifier, dot, column = self.sql.partition(".") if not _marked(self.sql) else (None, "", self.sql)
        _OUTER[n] = (qualifier, column) if dot else (None, self.sql)
        return Column(f"__pondra_outer_{n}__", self._name)

    def name(self, alias):  # (PySpark: `col.name("x")` is `col.alias("x")`)
        return self.alias(alias)

    name_ = alias

    def cast(self, t):
        # (Spark names a cast of a column or an alias after it, and any other's `CAST(x AS STRING)`)
        # (in a struct it is `colN` either way: a cast isn't a named value there)
        # (text or a date cast to a timestamp is read in the session's zone, UTC's where it is unset, an offset it names kept
        # (12-09 audit H2); in a zone that isn't UTC a timestamp cast to a date or text is its wall-clock time there:
        # `functions._timestamp`, `_wall`)
        from . import functions as F
        sql_t, x = _type(t), self.sql
        plain = F._session_zone() is None and hasattr(self, "_literal_of") and isinstance(self._literal_of, str) and F._plain(self._literal_of)
        if sql_t == "TIMESTAMP" and not plain:
            return Column(F._timestamp(x), self._name if self._named else f"CAST({self._name} AS {_header_type(t)})")
        if F._session_zone() is not None and sql_t.split("(")[0] in ("DATE", "VARCHAR", "STRING", "TEXT"):
            x = F._wall(x)
        if sql_t.split("(")[0] in ("VARCHAR", "STRING", "TEXT"):
            x = f"spark_cast_text({x})"  # (Spark's text of bytes, a struct, an array or a map; any other passes through it)
        return Column(_cast_sql(x, sql_t), self._name if self._named else f"CAST({self._name} AS {_header_type(t)})")

    astype = cast

    def isNull(self):
        return Column(f"({self.sql} IS NULL)", f"({self._name} IS NULL)")

    def isNotNull(self):
        return Column(f"({self.sql} IS NOT NULL)", f"({self._name} IS NOT NULL)")

    def isin(self, *values):
        vs = values[0] if len(values) == 1 and isinstance(values[0], (list, tuple, set)) else values
        return Column(f"({self.sql} IN ({', '.join(_compared(_lit(v), self) for v in vs)}))", f"({self._name} IN ({', '.join(map(str, vs))}))")

    def between(self, lo, hi):
        return Column(f"({self.sql} BETWEEN {_compared(_lit(lo), self)} AND {_compared(_lit(hi), self)})", f"(({self._name} >= {lo}) AND ({self._name} <= {hi}))")

    def like(self, pattern):
        return Column(f"({self.sql} LIKE {_literal(pattern)})", f"{self._name} LIKE {pattern}")

    def rlike(self, pattern):
        return Column(f"spark_rlike({self.sql}, {_literal(pattern)})", f"RLIKE({self._name}, {pattern})")

    def contains(self, s):
        return Column(f"(strpos({self.sql}, {_literal(s)}) > 0)", f"contains({self._name}, {s})")

    def startswith(self, s):
        return Column(f"starts_with({self.sql}, {_literal(s)})", f"startswith({self._name}, {s})")

    def endswith(self, s):
        return Column(f"ends_with({self.sql}, {_literal(s)})", f"endswith({self._name}, {s})")

    def substr(self, pos, length):
        return Column(f"substr({self.sql}, {int(pos)}, {int(length)})", f"substr({self._name}, {pos}, {length})")

    # sorts: PySpark's nulls (first ascending, last descending) unless asked
    def asc(self):
        return Column(self.sql, self._name, f"{self.sql} ASC NULLS FIRST")

    def desc(self):
        return Column(self.sql, self._name, f"{self.sql} DESC NULLS LAST")

    def asc_nulls_last(self):
        return Column(self.sql, self._name, f"{self.sql} ASC NULLS LAST")

    def desc_nulls_first(self):
        return Column(self.sql, self._name, f"{self.sql} DESC NULLS FIRST")

    asc_nulls_first, desc_nulls_last = asc, desc

    def over(self, window):
        return Column(f"{self.sql} OVER ({window._clause()})", f"{self._name} OVER ({window._clause()})")

    # CASE WHEN, built as F.when(…).when(…).otherwise(…)
    @staticmethod
    def _case(cases, otherwise=None):
        body = " ".join(f"WHEN {_as_col(c).sql} THEN {_as_val(v).sql}" for c, v in cases)
        names = " ".join(f"WHEN {_as_col(c)._name} THEN {_as_val(v)._name}" for c, v in cases)
        e = "" if otherwise is None else f" ELSE {_as_val(otherwise).sql}"
        col = Column(f"CASE {body}{e} END", f"CASE {names}{'' if otherwise is None else ' ELSE ' + _as_val(otherwise)._name} END")
        col._cases = cases
        return col

    def when(self, condition, value):
        return Column._case(self._cases + [(condition, value)])

    def otherwise(self, value):
        return Column._case(self._cases, value)

    def getItem(self, key):
        # (an array's item from 0, an error past its end as in ANSI mode: the node's spark_subscript, as spark.sql's a[i])
        if isinstance(key, int):
            return Column(f"spark_subscript({self.sql}, {key})", f"{self._name}[{key}]")
        return Column(f"{self.sql}[{_literal(key)}]", f"{self._name}[{key}]")

    def getField(self, name):
        # (a struct's field, as PySpark names it: `s.a`)
        return Column(f"{self.sql}[{_literal(name)}]", f"{self._name}.{name}")

    def __getattr__(self, name):
        # (PySpark's `c.field`, a struct's field; a name with `_` before it is Python's or this class's own, never a field)
        if name.startswith("_"):
            raise AttributeError(name)
        return self.getField(name)


# A plain name a column reference names is marked until a step takes it (`_bound`): the frame's column is then the one
# that name means, whatever its case (PySpark's names don't mind case; the node's do, for a name it finds unquoted).
_MO, _MC = "\x1e", "\x1f"
_EVERY = f"{_MO}*{_MC}"  # (every column of the frame, as `hash("*")` names them: `_bind_text`)
_MARKED = re.compile(r'''("(?:[^"]|"")*")|('(?:[^']|'')*')|\x1e([A-Za-z_][A-Za-z0-9_]*)\x1f''')


def _mark(name):
    return f"{_MO}{name}{_MC}"


def _marked(text):
    return text is not None and _MO in text


def _match(name, names):
    """The column of `names` that `name` means, whatever its case, as PySpark reads a name; None when there is none. Two
    columns that only case tells apart (`id`, `Id`) are both what `id` means: PySpark refuses it, AMBIGUOUS_REFERENCE."""
    hits = [n for n in dict.fromkeys(names) if n.lower() == name.lower()]
    if len(hits) > 1:
        raise errors.AnalysisException(f"[AMBIGUOUS_REFERENCE] Reference `{name}` is ambiguous, could be: {', '.join(f'`{h}`' for h in hits)}.", "42702")
    return hits[0] if hits else None


def _ident(name):
    """A column's name, as the frame has it, as SQL: quoted, so a name that is a keyword (`order`, `group`) reads as the
    column."""
    return _quote(name)


def _bind_text(text, names, label=False):
    """`text` with its marked names resolved to the frame's `names` (`None`: no frame, the marks just go). A label takes
    the column's name as it is; SQL takes the column as SQL names it. A string literal's text is data: its marks just go."""
    if not _marked(text):
        return text
    if _EVERY in text:  # (every column: `hash("*")`; with no frame, `*` as it was)
        text = text.replace(_EVERY, ", ".join(names if label else map(_ident, names)) if names else "*")

    def resolve(m):
        if m.group(1) is not None:  # (a quoted name is as it is)
            return m.group(1)
        if m.group(2) is not None:  # (a string literal's text is data: its marks just go)
            return m.group(2).replace(_MO, "").replace(_MC, "")
        name = m.group(3)
        found = _match(name, names) if names is not None else None
        if found is None:
            return name
        return found if label else _ident(found)

    return _MARKED.sub(resolve, text)


def _bind_col(c, names):
    out = Column(_bind_text(c.sql, names), _bind_text(c._name, names, label=True), _bind_text(c._sort, names))
    out._named = c._named
    _same_sql(c, out)
    ordered = getattr(c, "_ordered", None)
    if ordered is not None:
        out._ordered = lambda order: _bind_text(ordered(order), names)
    _generator(c, out)
    if out._explode_of is not None:  # (a generator's source, whose type select reads: `_generated`)
        out._explode_of = _bind_text(out._explode_of, names, label=True)
    if out._gen:
        src, kind = out._gen
        out._gen = (_bind_text(src, names), kind)
    return out


def _same_sql(c, out):
    """`out`, whose SQL is `c`'s, compared as `c` is (`_compared`): a literal of the same value."""
    if hasattr(c, "_literal_of"):
        out._literal_of = c._literal_of


def _generator(c, out):
    """`out` a generator as `c` is (explode and its kin, `functions._generated`): its source and the names `.alias` gave it."""
    out._explode_of = getattr(c, "_explode_of", None)
    out._gen, out._gen_names = getattr(c, "_gen", None), getattr(c, "_gen_names", None)


def _col(name):
    if isinstance(name, Column):
        return name
    if not isinstance(name, str):  # (a number where PySpark takes a literal: F.sha2(c, 256))
        return _lit(name)
    if name == "*":
        return Column("*", "*")
    if _SIMPLE.match(name):  # (its case is the frame's: see _bind_text)
        c = Column(_mark(name), _mark(name))
        c._named = True
        return c
    c = Column(_name_sql(name), _label(name))
    c._named = True
    return c


def _label(name):
    """The name a column made from `name` has: `a.b` in backticks, else the part after the last dot."""
    return name[1:-1] if _ticked(name) else name.split(".")[-1]


def _lit(v):
    if isinstance(v, Column):
        return v
    sql = _literal(v)
    if isinstance(v, datetime.datetime) and v.tzinfo is not None:
        # (an instant: its text with its offset, read as Spark reads it in any session zone; Pondra's TIMESTAMP literal is the
        # wall-clock time it writes, its zone dropped: 12-09 audit H2)
        from . import functions as F
        sql = F._timestamp(_literal(v.isoformat(sep=" ")))
    c = Column(sql, _value_name(v))
    c._literal_of = v  # (what it is a literal of: `_compared` reads whether it may be text or a date)
    return c


# A comparison's operators, whose sides `_compared` reads as Spark compares them.
_COMPARES = {"=", "<>", "<", "<=", ">", ">="}
_NO_VALUE = object()  # (a Column that is no literal's)


def _compared(x, other):
    """`x`'s SQL as Spark compares it with `other` in the session's time zone: the node's spark_compared, which reads text
    or a date compared with a TIMESTAMP as its instant in the zone, as Spark SQL's comparisons and `spark.sql` read it
    (src/sparksql/zones.rs). As it is where no zone is set, where `x` can't be text or a date (a number, a boolean, None,
    a datetime), or where `other` is a literal (no TIMESTAMP column to compare with); two columns each read against the
    other, a join's keys too (simplified to the columns, or a date's instant, before the join's keys are taken: 12-06
    audit H2): the rule the node's Spark front applies to SQL text (zones.rs `compared`), on the SQL each side is."""
    from . import functions as F
    import datetime
    z = F._session_zone()
    value = getattr(x, "_literal_of", _NO_VALUE)
    maybe = value is _NO_VALUE or isinstance(value, (str, datetime.date)) and not isinstance(value, datetime.datetime)
    if not maybe or hasattr(other, "_literal_of") or z is None and value is not _NO_VALUE and F._plain(value):
        return x.sql  # (in UTC, where it is unset, a literal Pondra reads as Spark does too: `functions._plain`)
    return f"spark_compared({x.sql}, {other.sql}, {_literal(F._text_zone())})"


def _value_name(v):
    """A literal's name, as PySpark writes it: NULL, true, NaN, X'42' for bytes, array(1, 2) for a list."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return str(v).lower()
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return "NaN" if math.isnan(v) else "Infinity" if v > 0 else "-Infinity"
    if isinstance(v, bytes):
        return "X'" + v.hex().upper() + "'"
    if isinstance(v, (list, tuple)):
        return "array(" + ", ".join(_value_name(x) for x in v) + ")"
    return str(v)


def _as_col(c):
    return c if isinstance(c, Column) else _col(c)


def _as_val(v):
    return v if isinstance(v, Column) else _lit(v)


def _struct_star(c):
    """`select("s.*")`, as the column is written: a struct's fields, or a table's columns (`t.*`), which the node expands."""
    return c.sql.startswith('"') and c.sql.endswith('.*"')


def _named(c):
    """A column in a SELECT, named as PySpark names it (a generator's, by the node: `DataFrame._generated`)."""
    if c.sql == "*" or c.sql.endswith(".*") or c.sql.startswith("spark_generator("):
        return c.sql
    return c.sql if c.sql == _name_sql(c._name) else f"{c.sql} AS {_quote(c._name)}"


def _cols(xs):
    out = []
    for x in xs:
        out.extend(_cols(x) if isinstance(x, (list, tuple)) else [_as_col(x)])
    return out


class Window:
    unboundedPreceding, unboundedFollowing, currentRow = -sys.maxsize, sys.maxsize, 0

    @staticmethod
    def partitionBy(*cols):
        return WindowSpec().partitionBy(*cols)

    @staticmethod
    def orderBy(*cols):
        return WindowSpec().orderBy(*cols)


class WindowSpec:
    def __init__(self, parts=(), order=(), frame=""):
        self.parts, self.order, self.frame = parts, order, frame

    def partitionBy(self, *cols):
        return WindowSpec(tuple(c.sql for c in _cols(cols)), self.order, self.frame)

    def orderBy(self, *cols):
        return WindowSpec(self.parts, tuple(c._sort or f"{c.sql} ASC NULLS FIRST" for c in _cols(cols)), self.frame)

    def rowsBetween(self, start, end):
        return WindowSpec(self.parts, self.order, f"ROWS BETWEEN {_bound(start)} AND {_bound(end)}")

    def rangeBetween(self, start, end):
        return WindowSpec(self.parts, self.order, f"RANGE BETWEEN {_bound(start)} AND {_bound(end)}")

    def _clause(self):
        p = f"PARTITION BY {', '.join(self.parts)}" if self.parts else ""
        o = f"ORDER BY {', '.join(self.order)}" if self.order else ""
        return " ".join(x for x in (p, o, self.frame) if x)


def _bound(n):
    if n <= -sys.maxsize:
        return "UNBOUNDED PRECEDING"
    if n >= sys.maxsize:
        return "UNBOUNDED FOLLOWING"
    return "CURRENT ROW" if n == 0 else f"{abs(n)} {'PRECEDING' if n < 0 else 'FOLLOWING'}"


class Row(tuple):
    """A row of an answer: by position, by name (`row.amount`, `row["amount"]`), or `asDict()`."""

    def __new__(cls, *values, **named):
        row = tuple.__new__(cls, values or tuple(named.values()))
        row.__fields__ = list(named) if named else []
        return row

    def __getattr__(self, name):
        try:
            return self[self.__fields__.index(name)]
        except ValueError:
            raise AttributeError(name) from None

    def __getitem__(self, k):
        return tuple.__getitem__(self, self.__fields__.index(k) if isinstance(k, str) else k)

    def asDict(self):
        return dict(zip(self.__fields__, self))

    def __repr__(self):
        if self.__fields__:
            return "Row(" + ", ".join(f"{k}={v!r}" for k, v in zip(self.__fields__, self)) + ")"
        return "<Row(" + ", ".join(repr(v) for v in self) + ")>"  # (PySpark's form for positional rows)


# ---------------------------------------------------------------- the session

_SCHEMES = {"s3": "s3", "s3a": "s3", "s3n": "s3", "gs": "gs", "az": "az", "abfs": "abfs", "abfss": "abfss"}  # (a bucket's, as Hadoop and as we write it)


def _warehouse(at):
    """The lake `spark.sql.warehouse.dir` names: a folder (`file:/…` too), or a bucket's URL."""
    at = os.fspath(at)
    scheme, sep, rest = at.partition(":/")
    if not sep or len(scheme) < 2:  # (`C:/lake` is a folder)
        return at
    if scheme.lower() == "file":
        return "/" + rest.lstrip("/")
    if scheme.lower() not in _SCHEMES:
        raise ValueError(f"spark.sql.warehouse.dir={at}: tables aren't kept at {scheme}: here. Give a folder or a bucket (s3://, gs://, az://), "
                         "or leave it out to keep them in memory")
    return f"{_SCHEMES[scheme.lower()]}:/{rest}"


def _where(options):
    """The place a builder's options name: a node's address, a folder or a bucket. None: none of them."""
    for key in ("spark.remote", "spark.pondra.lake"):
        if options.get(key):
            at = os.fspath(options[key])
            if key == "spark.remote" and re.fullmatch(r"local(\[.*\])?", at):  # (Spark Connect's word for a session on this machine)
                continue
            return re.sub(r"^(pondra|sc)://", "http://", at)
    return _warehouse(options["spark.sql.warehouse.dir"]) if options.get("spark.sql.warehouse.dir") else None


def _same_place(a, b):
    folder = lambda p: p if p is None or "://" in p or p == ":memory:" else os.path.abspath(p)
    return folder(a) == folder(b)


def _made(con):
    """A table was made: on a lake in memory nobody asked for, that is said once, with how to keep it."""
    if con._unkept:
        con._unkept = False
        print('pondra: this Spark session is in memory only, so its tables are gone when it ends. spark.con.save("lake") keeps them in a folder, '
              'and so does a session opened with .config("spark.sql.warehouse.dir", "lake").', file=sys.stderr)


_OPENING = threading.RLock()


class _Builder:
    """`SparkSession.builder`. With no place given the session's lake is in memory, as `pondra.connect()`'s is. `remote(url)`,
    `spark.pondra.lake` or Spark's own `spark.sql.warehouse.dir` names one that lasts."""

    def __init__(self):
        self.options = {}

    def remote(self, url):
        return self.config("spark.remote", url)

    def master(self, m):
        return self.config("spark.master", m)  # (kept for whoever asks: the node here uses this machine's cores)

    def appName(self, name):
        return self.config("spark.app.name", name)

    def enableHiveSupport(self):
        return self.config("spark.sql.catalogImplementation", "hive")  # (the lake is its own metastore; one in memory says so, `create`)

    def config(self, key=None, value=None, conf=None, *, map=None):
        """One setting, or those of a dict (`map=`) or of a `SparkConf` (`conf=`)."""
        given = dict(map or {})
        if conf is not None:
            given.update(conf.getAll())
        if key is not None:
            given[key] = value
        self.options.update(given)
        return self

    def getOrCreate(self):
        """The session in use, given these settings too, or a new one."""
        with _OPENING:  # (two threads that ask at once get one session, not a lake in memory each)
            active = SparkSession._active
            if active is None:
                return self.create()
        settings, place, token = self._settings(), _where(self.options), self.options.get("spark.pondra.token")
        if place is not None and not _same_place(place, active._place):
            warnings.warn(f"a Spark session is open already, on {active._place or 'a lake in memory'}: getOrCreate() gives that one, not {place}. "
                          "Stop it first (spark.stop()) to open another", stacklevel=2)
        if token is not None and token != active.con.token:
            warnings.warn("a Spark session is open already, signed in with another token: getOrCreate() gives that one, with its rights. "
                          "Stop it first (spark.stop()), or open another beside it (builder.create())", stacklevel=2)
        active._conf.update(settings)
        return active

    def create(self):
        """A new session, which becomes the one in use."""
        settings = self._settings()  # (one that is refused is refused before a node starts)
        SparkSession._active = SparkSession._opened(_where(self.options), self.options.get("spark.pondra.token"), settings)
        if settings.get("spark.sql.catalogImplementation") == "hive":  # (a job that asks for Hive's tables expects them to last)
            _made(SparkSession._active.con)
        return SparkSession._active

    def _settings(self):
        return {k: _conf_value(k, v) for k, v in self.options.items() if k != "spark.pondra.token"}


class _BuilderProperty:
    def __get__(self, *_):
        return _Builder()


_ANSI_INTERVAL = re.compile(r"(?i)\bINTERVAL\s+'?[-+]?\d")  # (Spark SQL's typed interval literal: INTERVAL 1 YEAR, INTERVAL '1-2' YEAR TO MONTH)


_MAKES_TABLE = re.compile(r"(?i)\s*CREATE\s+(OR\s+REPLACE\s+)?TABLE\b")


class SparkSession:
    builder = _BuilderProperty()
    _active = None

    def __init__(self, con):
        """A session on a Pondra connection. A shortcut of ours, which Spark hasn't: `SparkSession("lake")` takes a folder, a bucket's
        URL or a node's address, as `builder.remote(…)` does, and is the session in use when there is none."""
        self._place, self._given = None, {}
        self._made, self._of = [], None  # (the sessions `newSession()` made from this one; the one it was made from)
        if isinstance(con, _SparkContext):  # (`SparkSession(sc)`)
            con = con._spark.con
        elif isinstance(con, (str, os.PathLike)):
            self._place = _where({"spark.remote": con})
            con = _client.connect(self._place)
            SparkSession._active = SparkSession._active or self
        self.con = con
        self.catalog = _Catalog(self)
        self.version = "4.0.0 (pondra)"
        self._conf = {}

    @classmethod
    def _opened(cls, place, token, settings):
        con = _client.connect(place, token)
        con._unkept = place is None
        spark = cls(con)
        spark._place, spark._given, spark._conf = place, settings, dict(settings)
        return spark

    def newSession(self):
        """Another session on the same lake: the settings this one was opened with, and temporary views of its own."""
        con = self.con._another()
        con.__dict__["_global_temp"] = _global_views(self.con)  # (every session's, as an application's)
        spark = type(self)(con)
        spark._place, spark._given, spark._conf = self._place, self._given, dict(self._given)
        spark._of = self._of or self
        spark._of._made.append(spark)
        return spark

    @property
    def sparkContext(self):
        """What a job asks a SparkContext for beside RDDs, which aren't here (`_SparkContext`)."""
        return _SparkContext(self)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()

    @property
    def conf(self):
        """PySpark's runtime conf: the keys set here (a session time zone is read by the functions that need it)."""
        return _Conf(self)

    @classmethod
    def getActiveSession(cls):
        return cls._active

    def sql(self, query, args=None, **kwargs):
        """A DataFrame for a query, read as Spark SQL: `"text"` a string, `LATERAL VIEW explode`,
        `DIV`, `<=>`, and Spark's answers where Spark and Pondra share a function's name (`floor`,
        `substring`…), through the node's `spark_sql('…')`; DataFrames by keyword as `{name}`,
        `args` as `:name` or `$name` parameters. Other statements run now, as PySpark's do, read
        as a Spark session reads them (`spark_sql_text`: Pondra's own statements as written)."""
        names = {k: (v._f if isinstance(v, DataFrame) else v) for k, v in kwargs.items()}
        params = dict(args or {})
        query = re.sub(r":(\w+)\b", lambda m: f"${m.group(1)}" if m.group(1) in params else m.group(0), query)
        order = None
        from . import functions as F
        shows = re.match(r"(?i)(show|describe|desc|explain)\b", _client._code(query)) is not None
        if _client._is_query(query) and not shows:
            query = _global_temp(self.con, query, names)
            # (Spark's names stand in backticks, and what is in double quotes is a string)
            order = trailing_order(re.sub(r"""(?s)`([^`]*)`|"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'""", lambda m: _quote(m.group(1)) if m.group(0)[0] == "`" else "''", query))
            query = f"SELECT * FROM spark_sql({F._zoned(query)})"  # (the node runs it as the query itself, its sort included; in the session's zone)
        else:
            # (a write, DDL, a SHOW or several statements: read as a Spark session reads them, in the session's zone, so an INSERT
            # reads TIMESTAMP '…' as its queries do; Pondra's own statements as written)
            frames = {k for k, v in names.items() if _client._data(v) or isinstance(v, Frame)}
            text = re.sub(r"\{(\w+)\}", lambda m: m.group(1) if m.group(1) in frames else m.group(0), query)  # (as `con.sql` reads them)
            query = self.con.sql(f"SELECT spark_sql_text({F._zoned(text)}) AS t").rows()[0]["t"]
        caller = sys._getframe(1)
        while caller.f_globals.get("__name__") == errors.__name__:  # (past the wrapper that surfaces errors)
            caller = caller.f_back
        out = _sql_from(self.con, query, caller, names, params)
        if _MAKES_TABLE.match(_client._code(query)):
            _made(self.con)
        if shows and isinstance(out, Frame):  # (a command: run now, its rows a DataFrame's to go on from, as PySpark's are)
            rows = out.collect()
            return self.createDataFrame(rows if len(rows) else [], rows.column_names)
        if isinstance(out, Frame) and _ANSI_INTERVAL.search(query) and any(str(f.type).startswith("month_day_nano_interval") for f in out.schema):
            raise NotImplementedError("INTERVAL 1 YEAR as a column: Spark's literal is a year-month or day-time interval, shown as "
                                      "INTERVAL '1' YEAR, where the node's is a calendar interval (shown as 1 years); "
                                      "compute with it in the query, or make the column with F.make_interval")
        if isinstance(out, Frame) and order:  # (the steps after it sort again, as SQL drops a CTE's sort: by columns it keeps)
            columns = out.columns
            out._order = order if all(n in columns for _, n in order) else None
        return DataFrame(self, out if isinstance(out, Frame) else self.con.sql("SELECT 1 AS done WHERE FALSE"))  # (DDL and writes: done, as PySpark's)

    def table(self, name):
        if m := _GLOBAL_NAME.fullmatch(name.strip()):
            return DataFrame(self, _global_view(self.con, m.group(1)))
        frame = self.con.table(name)
        frame.schema  # (planned now: a missing table is an AnalysisException here, as PySpark raises it)
        return DataFrame(self, frame)

    def range(self, start, end=None, step=1, numPartitions=None):
        start, end = (0, start) if end is None else (start, end)
        return DataFrame(self, self.con.sql(f"SELECT value AS id FROM generate_series({int(start)}, {int(end) - 1}, {int(step)})"))

    def createDataFrame(self, data, schema=None):
        """From pandas, Polars or Arrow data, or rows (tuples, dicts, `Row`s) with a schema: column
        names, `"a int, b string"`, or a `StructType`."""
        names, types = _schema(schema)
        if isinstance(data, collections.abc.Iterator) and not hasattr(data, "__arrow_c_stream__"):  # (zip(…), a generator: its rows, as PySpark reads them)
            data = list(data)
        if types and any(_nests(t) for t in types) and isinstance(data, (list, tuple)):  # (structs, maps, lists of them: typed in Arrow)
            return DataFrame(self, _nested_frame(self.con, data, names, types))
        empty = False
        if isinstance(data, (list, tuple)):
            rows = [r.asDict() if isinstance(r, Row) and r.__fields__ else r for r in data]
            if rows and not isinstance(rows[0], dict):
                if not isinstance(rows[0], (list, tuple)):  # (a value alone is a row of one column, `value`: "Spark" is not five)
                    rows, names = [(r,) for r in rows], names or ["value"]
                cols = names or [f"_{i + 1}" for i in range(len(rows[0]))]
                rows = [dict(zip(cols, r)) for r in rows]
            maps = _map_columns(rows)
            rows = [{k: v if k in maps else _plain(v) for k, v in r.items()} for r in rows]
            rows = _as_text(rows)
            empty = not rows
            import pyarrow as pa
            data = _client._of_rows(rows) if rows else pa.table({n: [] for n in names})
            if maps:  # (a dict is Spark's map, where Arrow would make a struct of it)
                data = pa.table({n: _map_array(maps[n], [r.get(n) for r in rows]) if n in maps else data.column(n) for n in data.column_names})
        if empty and names:  # (a zero-row Arrow table loses its columns on the node: the named columns are made in SQL)
            frame = self.con.sql(f"SELECT {', '.join(f'NULL AS {_quote(n)}' for n in names)} WHERE FALSE")
        else:
            frame = self.con.from_arrow(data)
        df = DataFrame(self, frame)
        if types:
            df = df.select(*[Column(_typed(_quote(n), t), n) for n, t in zip(names, types)])
        elif names and not isinstance(schema, str):
            df = df.toDF(*names)
        return df

    def stop(self):
        """Ends the session, and those `newSession()` made from it."""
        if SparkSession._active is self:  # (stopping another session leaves the active one be)
            SparkSession._active = None
        for made in list(self._made):
            made.stop()
            made.con.retry_secs = 0  # (said at once, not waited for)
        if self._of is not None and self in self._of._made:
            self._of._made.remove(self)
        self.con.close()

    @property
    def udf(self):
        """`spark.udf.register(name, f, returnType)`: a Python function for SQL and frames."""
        return _UDFs(self)

    @property
    def udtf(self):
        """`spark.udtf.register(name, f)`: a Python table function for SQL (`SELECT * FROM name(…)`)."""
        return _UDTFs(self)

    @property
    def read(self):
        """A reader of files (each time a new one, as PySpark's: options don't carry over)."""
        return _Reader(self)

    @property
    def readStream(self):
        raise NotImplementedError("Structured Streaming: a materialized view keeps a query up to date as rows arrive (df.to_view(…, materialized=True))")


_LOG_LEVELS = ("ALL", "DEBUG", "ERROR", "FATAL", "INFO", "OFF", "TRACE", "WARN")


class _SparkContext:
    """`spark.sparkContext`: the names jobs use to set up and to ask about the session. There is no JVM to log, so a log level
    is checked and nothing more; a job's group and description are taken and not used."""

    def __init__(self, spark):
        self._spark = spark

    appName = property(lambda self: self._spark._conf.get("spark.app.name", "pondra"))
    master = property(lambda self: self._spark._conf.get("spark.master", "local[*]"))
    version = property(lambda self: self._spark.version)
    applicationId = property(lambda self: f"pondra-{self._spark.con.session}")
    defaultParallelism = property(lambda self: os.cpu_count() or 1)
    uiWebUrl = None

    def setLogLevel(self, logLevel):
        if str(logLevel).upper() not in _LOG_LEVELS:
            raise ValueError(f"setLogLevel({logLevel!r}): {', '.join(_LOG_LEVELS)}")

    def setJobGroup(self, groupId, description, interruptOnCancel=False):
        pass

    def setJobDescription(self, value):
        pass

    def getConf(self):
        return self._spark.conf

    def stop(self):
        self._spark.stop()


def _no_rdd(name, instead):
    def refused(self, *_, **__):
        raise NotImplementedError(f"sparkContext.{name}: RDDs and what they share aren't here; {instead}")
    refused.__name__ = name
    return refused


for _name, _instead in {"parallelize": "spark.createDataFrame(rows) makes a DataFrame of them", "range": "spark.range(…) is a DataFrame of them",
                        "emptyRDD": "spark.createDataFrame([], schema) is an empty DataFrame", "textFile": "spark.read.csv(path, schema) reads a file's lines as rows",
                        "wholeTextFiles": "spark.read.csv, json and parquet read files as DataFrames",
                        "broadcast": "a Python function reads its own module's names, and F.broadcast(df) is a join's hint",
                        "accumulator": "count or sum in the query"}.items():
    setattr(_SparkContext, _name, _no_rdd(_name, _instead))


class _UDFs:
    def __init__(self, spark):
        self.spark = spark

    def register(self, name, f, returnType=None):
        """PySpark's `spark.udf.register`: `f` (a function, or a `udf`) as the lake's function
        `name`, for `spark.sql` and every client; the UDF, for frames."""
        u = f if isinstance(f, UserDefinedFunction) else UserDefinedFunction(f, returnType or "string")
        u = UserDefinedFunction(u.func, returnType or u.returnType, name=name, pandas=u.pandas)
        u._make(self.spark.con)
        return u


class _UDTFs:
    def __init__(self, spark):
        self.spark = spark

    def register(self, name, f):
        """PySpark's `spark.udtf.register`: a table function (a `udtf`, or its class) as the lake's function `name`, for
        `spark.sql`. It needs its schema, a returnType, since SQL's RETURNS TABLE has one; its `eval` takes positional
        parameters, by their own names (no `*args`, keyword-only or `**kwargs`). The function, for frames."""
        u = f if isinstance(f, UserDefinedTableFunction) else UserDefinedTableFunction(f)
        if u.returnType is None:
            raise NotImplementedError(f"spark.udtf.register({name!r}, …): a table function registered for SQL needs a returnType: "
                                      "its columns are the lake function's RETURNS TABLE, and an analyze's depend on each call's arguments")
        params = list(inspect.signature(u.cls.eval).parameters.values())[1:]  # (without self)
        if any(p.kind in (p.VAR_POSITIONAL, p.KEYWORD_ONLY, p.VAR_KEYWORD) for p in params):
            raise NotImplementedError(f"spark.udtf.register({name!r}, …): eval's *args, keyword-only and **kwargs parameters can't be "
                                      "the SQL function's; give eval its positional parameters, or call the table function from frames")
        names, types_ = _schema(u.returnType)
        body = _client._module_of(u.cls) + "\n" + _udtf_entry(u.cls.__name__, [p.name for p in params], {})
        self.spark.con.create_function(name, body, params={p.name: "ANY" for p in params}, returns={n: _type(t) for n, t in zip(names, types_)},
                                       entry="udtf_entry")
        return u


class UserDefinedTableFunction:
    """PySpark's UDTF (`F.udtf`): a class whose `eval` yields the rows of each call. A call (values as arguments) is a
    DataFrame of those rows, answered by the node as a table function (`CREATE FUNCTION … RETURNS TABLE … LANGUAGE python`),
    made the first time a call of that shape is made. Its columns are `returnType`'s, or those of its static `analyze`."""

    def __init__(self, cls, returnType=None):
        if returnType is None and not hasattr(cls, "analyze"):
            raise TypeError(f"{cls.__name__}: a table function needs a returnType, or a static analyze that answers its schema")
        self.cls, self.returnType, self.deterministic = cls, returnType, False
        self.__name__ = cls.__name__

    def asDeterministic(self):
        """PySpark's flag, kept on the function (the node's table function doesn't use it)."""
        self.deterministic = True
        return self

    def __call__(self, *args, **named):
        import hashlib
        spark = SparkSession._active
        con = spark.con if spark else _client.current()
        if any(isinstance(v, DataFrame) for v in [*args, *named.values()]):
            raise NotImplementedError(f"{self.__name__}(…) with a DataFrame: a table argument (df.asTable()) isn't here; "
                                      "a table function's arguments are values")
        cols = [_as_val(a) for a in args]
        kws = {k: _as_val(v) for k, v in named.items()}
        planned = {id(c): _udtf_value(c, con) for c in [*cols, *kws.values()]}  # (each planned as a value, its frame and Spark type)
        # the eval's parameters: a named argument that names a positional one goes in its place, the rest go to eval as keywords
        sig = inspect.signature(self.cls.eval)
        params = list(sig.parameters.values())[1:]  # (without self)
        positional = [p.name for p in params if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
        pos = list(cols)
        for k in sorted((k for k in kws if k in positional), key=positional.index):
            i = positional.index(k)
            if i < len(pos):
                raise TypeError(f"{self.__name__}() got multiple values for argument '{k}'")
            if i > len(pos):
                raise TypeError(f"{self.__name__}() is missing the argument '{positional[len(pos)]}'")
            pos.append(kws[k])
        extra = {k: v for k, v in kws.items() if k not in positional}  # (the keywords eval takes)
        sig.bind(None, *pos, **extra)  # (Python's own check of the call's shape: a missing or unknown argument is its TypeError)
        if self.returnType is None:  # (the columns are analyze's, given the call's arguments as the analyze sees them)
            def arg(c):
                frame, dtype = planned[id(c)]
                return AnalyzeArgument(dataType=dtype, value=frame.rows()[0]["v"], isTable=False, isConstantExpression=True)
            schema = self.cls.analyze(*[arg(c) for c in cols], **{k: arg(c) for k, c in kws.items()}).schema
        else:
            schema = self.returnType
        names, types_ = _schema(schema)
        keys = list(extra)
        body = _client._module_of(self.cls) + "\n" + _udtf_entry(self.cls.__name__, [f"p{i + 1}" for i in range(len(pos))],
                                                        {k: f"k{i + 1}" for i, k in enumerate(keys)})
        name = "udtf_" + hashlib.sha1(f"{body}{list(zip(names, types_))!r}".encode()).hexdigest()[:10]  # (the class, the call's shape and its columns)
        made = con.__dict__.setdefault("_udtfs", set())  # (made once per connection and shape)
        if name not in made:
            con.create_function(name, body, params={f"p{i + 1}": "ANY" for i in range(len(pos))} | {f"k{i + 1}": "ANY" for i in range(len(keys))},
                                returns={n: _type(t) for n, t in zip(names, types_)}, entry="udtf_entry")
            made.add(name)
        argsql = ", ".join([c.sql for c in pos] + [kws[k].sql for k in keys])
        frame = con.sql(f"SELECT * FROM {name}({argsql})")
        return DataFrame(spark or SparkSession(con), frame)


def _udtf_value(c, con):
    """A table function's argument, planned as a value: `SELECT <its SQL>` on the connection, its frame and its Spark
    type. A column (of a table) doesn't plan without its table, so it is refused: the arguments are values."""
    try:
        frame = con.sql(f"SELECT {c.sql} AS v")
        return frame, _spark_type(frame.schema.field(0).type)
    except Exception as e:  # (the planner's words say which part isn't a value)
        raise NotImplementedError(f"a table function's arguments are values (literals, or expressions of them), and {c._name} isn't one "
                                  f"({e}): a table's column in a call (Spark's lateral call, or TABLE(…)) isn't here; write the query in SQL") from e


def _udtf_entry(cls_name, positional, keywords):
    """The node's entry generator of a table function: a new instance's `eval` on the call's arguments (`positional`, then
    `keywords`, a dict of keyword to parameter), then the rows of its `terminate`, if it has one."""
    args = ", ".join(positional + [f"{k}={v}" for k, v in keywords.items()])
    params = ", ".join(positional + list(keywords.values()))
    return (f"def udtf_entry({params}):\n"
            f"    obj = {cls_name}()\n"
            f"    yield from obj.eval({args})\n"
            f"    if hasattr(obj, 'terminate'):\n"
            f"        yield from (obj.terminate() or ())\n")


class UserDefinedFunction:
    """PySpark's UDF (`F.udf`, `F.pandas_udf`, `spark.udf.register`): a Python function run on the
    nodes, as the lake's own (`CREATE FUNCTION … LANGUAGE python`, ADR-027), made the first time
    it is used. Its imports, helpers and constants go along (`@db.function`'s rules). A pandas UDF
    is called once a batch with pandas Series."""

    def __init__(self, func, returnType="string", name=None, pandas=False):
        import hashlib
        self.func, self.returnType, self.pandas = func, returnType, pandas
        own = func.__name__ if func.__name__ != "<lambda>" else "udf_" + hashlib.sha1(func.__code__.co_code).hexdigest()[:10]
        self.__name__ = name or own
        self._made = None

    def _make(self, con):
        if self._made is con:
            return
        from ..client import _module_of
        try:
            body = _module_of(self.func, lambda_name=self.__name__)
        except OSError as e:  # (a function written in exec, or a shell, has no source to ship)
            raise NotImplementedError(f"udf {self.__name__}: its source isn't in a file, so the nodes can't run it; define it in a module") from e
        entry = self.func.__name__ if self.func.__name__ != "<lambda>" else self.__name__
        if self.pandas:
            body += f"\n\ndef __pandas_entry(*cols):\n    import pyarrow as pa\n    return pa.Array.from_pandas({entry}(*[c.to_pandas() for c in cols]))\n"
            entry = "__pandas_entry"
        n = self.func.__code__.co_argcount
        params = {f"a{i + 1}": "ANY" for i in range(n)}
        con.create_function(self.__name__, body, params=params, returns=_type(self.returnType), entry=entry, vectorized=self.pandas)
        self._made = con

    def __call__(self, *cols, **named):
        self._make(SparkSession._active.con if SparkSession._active else _client.current())
        cs = [c if isinstance(c, Column) else _col(c) for c in cols]
        if not named:
            return Column(f"{self.__name__}({', '.join(c.sql for c in cs)})", f"{self.__name__}({', '.join(c._name for c in cs)})")
        # a call with names: each argument goes to its parameter's place, and is shown as PySpark shows it (`b => …`)
        params = list(inspect.signature(self.func).parameters)
        slots, shown = dict(zip(params, cs)), [c._name for c in cs]
        for k, v in named.items():
            if k not in params:
                raise TypeError(f"{self.__name__}() got an unexpected keyword argument '{k}'")
            slots[k] = v if isinstance(v, Column) else _col(v)
            shown.append(f"{k} => {slots[k]._name}")
        for p in params:
            if p not in slots:
                raise TypeError(f"{self.__name__}() is missing the argument '{p}'")
        return Column(f"{self.__name__}({', '.join(slots[p].sql for p in params)})", f"{self.__name__}({', '.join(shown)})")


def _sql_from(con, query, caller, names, params):
    """`con.sql` as if called where `spark.sql` was (its Python names are the caller's)."""
    return eval("__con.sql(__q, **__kw)", caller.f_globals, {**_client._locals(caller), "__con": con, "__q": query, "__kw": {**names, **params}})


# A global temporary view's name, `global_temp.people` (the schema in any case, either part in backticks)
_GLOBAL_NAME = re.compile(r"(?i:global_temp|`global_temp`)\s*\.\s*(\w+|`[^`]+`)")
# One in a query, past its quoted text ('…' and "…" are Spark's strings)
_GLOBAL_REF = re.compile(r"""('(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*")|(?<![\w.`])""" + _GLOBAL_NAME.pattern)


def _global_views(con):
    """The connection's global temporary views (name → frame): every session on it reads them, as an application's."""
    return con.__dict__.setdefault("_global_temp", {})


def _global_view(con, name):
    """The global view `name` (in backticks or not), or Spark's error for one that isn't there."""
    name = name[1:-1] if _ticked(name) else name
    frame = _global_views(con).get(name.lower())
    if frame is None:
        raise errors.AnalysisException(f"[TABLE_OR_VIEW_NOT_FOUND] The table or view `global_temp`.`{name}` cannot be found. "
                                       "Verify the spelling and correctness of the schema and catalog.", "42P01")
    return frame


def _global_temp(con, query, names):
    """A query with each `global_temp.name` it reads a `{global_temp_<n>}` the global view is given as (into `names`): one
    for each view, numbered, so two names alike but for their marks (`a-b`, `a_b`) are two views (12-07 audit L3)."""
    keys = {}
    def put(m):
        if m.group(1):
            return m.group(1)
        name = m.group(2)
        view = (name[1:-1] if _ticked(name) else name).lower()
        if view not in keys:
            key = next(k for k in (f"global_temp_{i}" for i in itertools.count()) if k not in names)
            keys[view] = key
            names[key] = _global_view(con, name)
        return "{" + keys[view] + "}"
    return _GLOBAL_REF.sub(put, query)


def _map_columns(rows):
    """The columns of rows (dicts) whose values are dicts, PySpark's maps, each with its key and value types as Arrow infers
    them from every key and every value: {name: (key type, value type)}. A dict inside a list or a Row stays a struct."""
    import pyarrow as pa
    out = {}
    for n in (rows[0] if rows else {}):
        vals = [r.get(n) for r in rows if r.get(n) is not None]
        if vals and all(isinstance(v, dict) for v in vals):
            keys = [k for v in vals for k in v]
            items = [_plain(x) for v in vals for x in v.values()]
            try:
                out[n] = (pa.array(keys).type, pa.array(items).type)
            except (pa.ArrowInvalid, pa.ArrowTypeError):  # (keys or values of more than one type: a struct, as before)
                continue
    return out


def _map_array(types, values):
    """A column's dicts as an Arrow map of `types` (key, value), None a NULL map."""
    import pyarrow as pa
    k, v = types
    return pa.array([None if d is None else [(a, _plain(b)) for a, b in d.items()] for d in values], type=pa.map_(k, v))


def _plain(v):
    """A Row inside a value (a struct, in a list or a map) as the dict Arrow makes a struct of: its fields, or _1, _2, …
    for a Row made without names (PySpark infers the struct of it, where Arrow would take it for a list)."""
    if isinstance(v, Row):
        names = v.__fields__ or [f"_{i + 1}" for i in range(len(v))]
        return {n: _plain(x) for n, x in zip(names, v)}
    if isinstance(v, list):
        return [_plain(x) for x in v]
    if isinstance(v, dict):
        return {k: _plain(x) for k, x in v.items()}
    return v


def _as_text(rows):
    """Rows (dicts) whose column holds more than one Python type (1 and "apple") with that column as text:
    PySpark infers a string for such a column, where Arrow would refuse the mix. The same holds for the
    elements of a list (at any depth) when one of them is a string: the list's elements are text."""
    kinds, nested = {}, {}
    for r in rows:
        for k, v in r.items():
            if v is not None:
                kinds.setdefault(k, set()).add(type(v))
            if isinstance(v, list):
                _scalar_types(v, nested.setdefault(k, set()))
    mixed = {k for k, t in kinds.items() if len(t) > 1}
    listed = {k for k, t in nested.items() if str in t and len(t) > 1}
    if not mixed and not listed:
        return rows
    return [{k: _as_text_value(v, k in mixed, k in listed) for k, v in r.items()} for r in rows]


def _scalar_types(v, out):
    for x in v:
        if isinstance(x, list):
            _scalar_types(x, out)
        elif x is not None:
            out.add(type(x))


def _as_text_value(v, mixed, listed):
    if mixed:
        return str(v) if v is not None else None
    if listed and isinstance(v, list):
        return [_as_text_value(x, False, True) for x in v]
    if listed and v is not None:
        return str(v)
    return v


def _schema(schema):
    """Column names and types from what createDataFrame was given."""
    if schema is None:
        return [], []
    if isinstance(schema, str):
        text = re.sub(r"(?is)^\s*struct\s*<(.*)>\s*$", r"\1", schema)  # (`struct<a:int,b:string>` as `a int, b string`)
        if not re.search(r"[\s:,]", text.strip()):  # (one type alone: a column named value, as PySpark names it)
            return ["value"], [text.strip()]
        pairs = [re.split(r"\s*:\s*|\s+", p.strip(), maxsplit=1) for p in re.split(r",(?![^(<]*[)>])", text)]
        return [p[0] for p in pairs], [p[1] if len(p) > 1 else "string" for p in pairs]
    if hasattr(schema, "fields"):
        return [f.name for f in schema.fields], [f.dataType for f in schema.fields]
    return list(schema), []


_CONF_DEFAULTS = {"spark.sql.ansi.enabled": "true", "spark.sql.mapKeyDedupPolicy": "EXCEPTION", "spark.sql.session.timeZone": "UTC"}  # (pondra's timestamps are UTC)
_CONF_ANSWERS = {"spark.sql.ansi.enabled": {"true"}, "spark.sql.mapKeyDedupPolicy": {"exception", "last_win"}}  # (the values the node's answers keep)


def _conf_value(key, value):
    """A setting's value as text, or its refusal: one the node's answers don't follow."""
    value = ("true" if value else "false") if isinstance(value, bool) else str(value)
    if key in _CONF_ANSWERS and value.lower() not in _CONF_ANSWERS[key]:
        raise NotImplementedError(f"{key}={value}: the node's answers don't follow this setting, so it is refused; "
                                  "write the answer in spark.sql, or leave the setting as it is")
    return value


class _Conf:
    """PySpark's RuntimeConfig. A key the node's answers don't follow (ANSI mode off) is refused with a value that would
    change them; the others are kept, for the functions that read them (the time zone, the map key policy)."""

    def __init__(self, spark):
        self._spark = spark

    def set(self, key, value):
        self._spark._conf[key] = _conf_value(key, value)

    def get(self, key, default=None):
        if key in self._spark._conf:
            return self._spark._conf[key]
        if key in _CONF_DEFAULTS:
            return _CONF_DEFAULTS[key]
        if default is not None:
            return default
        raise KeyError(f"spark.conf: {key} is not set")

    def unset(self, key):
        self._spark._conf.pop(key, None)

    @property
    def getAll(self):
        return dict(self._spark._conf)


def _unticked(name):
    return name[1:-1].replace("``", "`") if name[:1] == "`" else name.strip('"')


def _like(name, pattern):
    """Whether Spark's `pattern` for a list of names (`*` for anything, `|` between choices, any case) takes this one."""
    return pattern is None or any(re.fullmatch(".*".join(map(re.escape, p.strip().split("*"))), name, re.I) for p in pattern.split("|"))


class _Catalog:
    """`spark.catalog`: what the lake holds, and the statements that change it, under PySpark's names. A database is a schema."""

    def __init__(self, spark):
        self.spark = spark

    def _tables(self, dbName=None):
        """A schema's tables and views (the current one's): `sales`, or `other.sales` of an attached lake."""
        *catalog, db = [_unticked(p) for p in (dbName or self.currentDatabase()).split(".")]
        where = f"lower(table_catalog) = lower({_literal(catalog[0])})" if catalog else "table_catalog = current_database()"
        rows = self.spark.con.sql(f"SELECT table_catalog AS catalog, table_schema AS db, table_name AS name, table_type AS kind FROM information_schema.tables WHERE {where} AND lower(table_schema) = lower({_literal(db)})").rows()
        return [Row(name=r["name"], catalog=r["catalog"], namespace=[r["db"]], description=None, tableType=r["kind"], isTemporary=False, database=r["db"]) for r in rows]

    def _temporary(self):
        return [Row(name=n, catalog=None, namespace=[], description=None, tableType="TEMPORARY", isTemporary=True, database=None) for n in self.spark.con._temp]

    def _found(self, name, dbName=None):
        """The lake's own table or view of this name (no temporary view), or None."""
        db, _, name = name.rpartition(".")
        return next((t for t in self._tables(db or dbName) if t.name.lower() == _unticked(name).lower()), None)

    def _laid_out(self, name):
        """What a table is partitioned and clustered by, as its CREATE TABLE says it: `day, bucket(4, id)`, or ""."""
        made = self.spark.con.show_create_table(name).item()
        return [m.group(1).removeprefix("(").removesuffix(")") if (m := re.search(rf"^{word} BY (\(.*\)|.*?);?$", made, re.M)) else "" for word in ("PARTITION", "CLUSTER")]

    def _one(self, found, kind, name):
        if not found:
            raise errors.AnalysisException(f"[{kind}_NOT_FOUND] The {kind.lower().replace('_or_', ' or ')} `{name}` cannot be found.", "3F000" if kind == "SCHEMA" else "42P01")
        return found[0]

    def currentCatalog(self):
        return self.spark.con.sql("SELECT current_database() AS d").item()

    def currentDatabase(self):
        return self.spark.con.sql("SELECT current_schema() AS s").item()

    def setCurrentDatabase(self, dbName):
        self.spark.con._run(f"USE {_table_name(dbName)}")

    def listDatabases(self, pattern=None):
        rows = self.spark.con.sql("SELECT catalog_name AS catalog, schema_name AS name FROM information_schema.schemata WHERE catalog_name = current_database()").rows()
        return [Row(name=r["name"], catalog=r["catalog"], description=None, locationUri=None) for r in rows
                if r["name"] not in ("information_schema", "pg_catalog") and not r["name"].startswith("pg_temp_") and _like(r["name"], pattern)]

    def databaseExists(self, dbName):
        return any(d.name.lower() == dbName.lower() for d in self.listDatabases())

    def getDatabase(self, dbName):
        return self._one([d for d in self.listDatabases() if d.name.lower() == dbName.lower()], "SCHEMA", dbName)

    def createDatabase(self, dbName, ifNotExists=False, properties=None):
        if properties:
            raise ValueError("createDatabase(properties=…) isn't taken: a schema has none here")
        self.spark.con.create_schema(dbName, if_not_exists=ifNotExists)

    def dropDatabase(self, dbName, ifExists=False, cascade=False):
        self.spark.con.drop_schema(dbName, if_exists=ifExists, cascade=cascade)

    def listTables(self, dbName=None, pattern=None):
        """The tables and views of a schema (the current one), and the session's temporary views."""
        found = self._tables(dbName)
        if dbName is not None and not found and "." not in dbName:
            self.getDatabase(_unticked(dbName))  # (one that isn't there is refused, as PySpark refuses it)
        return [t for t in found + self._temporary() if _like(t.name, pattern)]

    def getTable(self, tableName):
        hidden = [t for t in self._temporary() if t.name.lower() == _unticked(tableName).lower()]  # (a temporary view hides a table)
        return self._one(hidden or [t for t in [self._found(tableName)] if t], "TABLE_OR_VIEW", tableName)

    def tableExists(self, tableName, dbName=None):
        return dbName is None and any(t.name.lower() == _unticked(tableName).lower() for t in self._temporary()) or self._found(tableName, dbName) is not None

    def listColumns(self, tableName, dbName=None):
        name = tableName if dbName is None else f"{dbName}.{tableName}"
        table, of = self.spark.table(name), self.getTable(name)
        parts, clusters = self._laid_out(name) if of.tableType == "BASE TABLE" else ("", "")
        within = lambda c, by: any(c == _unticked(p.strip()) for p in by.split(","))
        return [Row(name=n, description=None, dataType=t, nullable=table.schema.field(n).nullable, isPartition=within(n, parts), isBucket=False,
                    isCluster=within(n, clusters)) for n, t in table.dtypes]

    def createTable(self, tableName, path=None, source=None, schema=None, description=None, **options):
        if path or source or options or schema is None:
            raise ValueError("spark.catalog.createTable takes a name, a schema and a description: files elsewhere are read with spark.read, or CREATE EXTERNAL TABLE in SQL")
        new = DeltaTable.create(self.spark).tableName(tableName).addColumns(schema)
        (new.comment(description) if description else new).execute()
        return self.spark.table(tableName)

    def dropTable(self, tableName, ifExists=False, purge=False):
        if purge:
            raise ValueError("dropTable(purge=True) isn't taken: a dropped table can come back (UNDROP TABLE) until the lake cleans up")
        self.spark.con.drop_table(tableName, if_exists=ifExists)

    def dropView(self, viewName, ifExists=False):
        self.spark.con.drop_view(viewName, if_exists=ifExists)

    def truncateTable(self, tableName):
        self.spark.con.truncate_table(tableName)

    def analyzeTable(self, tableName, noScan=False):
        self.spark.con.analyze(tableName)

    def getCreateTableString(self, tableName, asSerde=False):
        return self.spark.con.show_create_table(tableName).item()

    def listFunctions(self, dbName=None, pattern=None):
        rows = self.spark.con.sql("SELECT name, about FROM pondra.functions").rows()
        return [Row(name=r["name"], catalog=None, namespace=None, description=r["about"], isTemporary=False) for r in rows if _like(r["name"], pattern)]

    def functionExists(self, functionName, dbName=None):
        return any(f.name.lower() == functionName.lower() for f in self.listFunctions())

    # The lake and its nodes keep what is read by themselves, and every read sees the newest commit (as `DataFrame.cache` says).
    def cacheTable(self, tableName, storageLevel=None):
        self.getTable(tableName)

    def uncacheTable(self, tableName):
        self.getTable(tableName)

    def refreshTable(self, tableName):
        self.getTable(tableName)

    def clearCache(self):
        pass

    def dropTempView(self, name):
        return self.spark.con._temp.pop(name.lower(), None) is not None

    def dropGlobalTempView(self, name):
        return _global_views(self.spark.con).pop(name.lower(), None) is not None


class _Reader:
    """`spark.read`: files anywhere (ADR-026: `s3://`, `gs://`, `az://`, `https://`, and a
    own machine, for a lake opened here), as SQL's `read_parquet`, `read_csv` and `read_json`
    read them, with Spark's options and defaults: a folder's `k=v` folders are columns; CSV has no
    header and every column a string unless `header` and `inferSchema` say otherwise. An option
    Pondra doesn't take is refused by name, never ignored."""

    # Spark's options (case-insensitive) → the reader's arguments; None: taken here, not passed on.
    OPTIONS = {"parquet": {"mergeschema": "union_by_name", "recursivefilelookup": None, "pathglobfilter": None},
               "csv": {"header": "header", "sep": "delim", "delimiter": "delim", "quote": "quote", "escape": "escape", "inferschema": None,
                       "encoding": None, "charset": None, "recursivefilelookup": None, "pathglobfilter": None},
               "json": {"multiline": None, "encoding": None, "recursivefilelookup": None, "pathglobfilter": None}}

    def __init__(self, spark):
        self.spark, self.fmt, self.opts, self._schema = spark, "parquet", {}, None

    def format(self, f):
        self.fmt = f.lower()
        return self

    def option(self, k, v):
        self.opts[k.lower()] = v
        return self

    def options(self, **kw):
        for k, v in kw.items():
            self.option(k, v)
        return self

    def schema(self, schema):
        self._schema = schema
        return self

    def load(self, path=None, format=None, schema=None, **options):
        if format:
            self.format(format)
        if schema is not None:
            self.schema(schema)
        if path is None:
            raise ValueError("spark.read.load(path): which files?")
        return self.options(**options)._read([path] if isinstance(path, str) else list(path))

    def parquet(self, *paths, **options):
        return self.format("parquet").options(**options)._read(list(paths))

    def csv(self, path, schema=None, **options):
        return self.format("csv").load(path, schema=schema, **{k: v for k, v in options.items() if v is not None})

    def json(self, path, schema=None, **options):
        return self.format("json").load(path, schema=schema, **{k: v for k, v in options.items() if v is not None})

    # A lake table's options, Delta's names: the moment it is read at.
    MOMENTS = {"versionasof": "version", "timestampasof": "timestamp"}

    def table(self, name):
        for k in self.opts:
            if k not in self.MOMENTS:
                raise ValueError(f"spark.read.option('{k}') isn't taken for a table: versionAsOf or timestampAsOf")
        if not self.opts:
            return self.spark.table(name)
        frame = self.spark.con.at(**{self.MOMENTS[k]: v if k == "versionasof" else _moment(self.spark.con, v) for k, v in self.opts.items()}).table(name)
        frame.schema  # (planned now, as spark.table's)
        return DataFrame(self.spark, frame)

    def text(self, paths, lineSep=None, pathGlobFilter=None, recursiveFileLookup=None, wholetext=False):
        """Refused: the node reads a file's lines as CSV rows, and its CSV reader drops the empty lines (Spark keeps them as rows)."""
        raise NotImplementedError("spark.read.text: the node's CSV reader drops a file's empty lines, which Spark's text reader keeps as rows; "
                                  "read the file with spark.read.csv(path, schema) when it has none, or write read_csv in spark.sql")

    def _read(self, paths):
        if self.fmt in ("delta", "iceberg"):
            return self._table(paths)
        known = self.OPTIONS.get(self.fmt)
        if known is None:
            raise ValueError(f"spark.read.format('{self.fmt}'): parquet, csv or json")
        o = {k: str(v).lower() == "true" if str(v).lower() in ("true", "false") else v for k, v in self.opts.items()}  # (Spark takes "true" and True)
        for k, v in o.items():
            if k not in known:
                raise ValueError(f"spark.read.option('{k}') isn't taken for {self.fmt}: {', '.join(sorted(known))}")
            if k in ("encoding", "charset") and str(v).lower().replace("-", "") != "utf8" or k == "multiline" and v is True:
                raise ValueError(f"spark.read.option('{k}', {v!r}): files are read as UTF-8, JSON as one record a line")
        glob = o.get("pathglobfilter")
        paths = [p.rstrip("/") + "/**/" + glob if glob else p for p in paths]
        args = {"hive_partitioning": False} if o.get("recursivefilelookup") is True else {}  # (else k=v folders are found)
        args.update({known[k]: v for k, v in o.items() if known[k]})
        if self.fmt == "csv":
            args.setdefault("header", False)  # (Spark's: a CSV file's first line is a row)
            args.setdefault("delim", ",")  # (Spark's comma: no file's delimiter is found behind its back)
        if self.fmt == "json" and self._schema is not None:
            args["union_by_name"] = True  # (a key the schema doesn't name is left out, as Spark does, wherever it first comes)
        fn = {"parquet": "read_parquet", "csv": "read_csv", "json": "read_json"}[self.fmt]
        where = _literal(paths[0]) if len(paths) == 1 else "[" + ", ".join(_literal(p) for p in paths) + "]"
        given = "".join(f", {k} => {_literal(v)}" for k, v in args.items())
        frame = self.spark.con.sql(f"SELECT * FROM {fn}({where}{given})")
        header = args.get("header") is True
        names, types_ = _schema(self._schema)
        if self.fmt == "csv" and (names or not header or o.get("inferschema") is not True):
            cols = frame.columns  # (a CSV file's columns by position: Spark's _c0, _c1 … without a header)
            names = names or [c if header else f"_c{i}" for i, c in enumerate(cols)]
            types_ = types_ or ["string"] * len(cols)
            if len(names) != len(cols):
                raise ValueError(f"the schema has {len(names)} columns, the files {len(cols)}")
            frame = frame.select(*[sql_expr(f"{_cast_sql(_quote(c), _type(t))} AS {_quote(n)}") for c, n, t in zip(cols, names, types_)])
        elif names:  # (Parquet's and JSON's columns by name)
            frame = frame.select(*[sql_expr(f"{_cast_sql(_quote(n), _type(t))} AS {_quote(n)}") for n, t in zip(names, types_ or ["string"] * len(names))])
        return DataFrame(self.spark, frame)

    # Delta's and Iceberg's options for reading an older version, as SQL's arguments.
    TABLE_OPTIONS = {"delta": {"versionasof": "version"}, "iceberg": {"snapshot-id": "snapshot_from_id", "as-of-timestamp": None}}

    def _table(self, paths):
        if len(paths) != 1:
            raise ValueError(f"spark.read.format('{self.fmt}').load(path): one table")
        known, args = self.TABLE_OPTIONS[self.fmt], {}
        for k, v in self.opts.items():
            if k not in known:
                raise ValueError(f"spark.read.option('{k}') isn't taken for {self.fmt}: {', '.join(sorted(known))}")
            if k == "as-of-timestamp":  # (Iceberg's: milliseconds since 1970)
                import datetime
                args["snapshot_from_timestamp"] = datetime.datetime.fromtimestamp(int(v) / 1000, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
            else:
                args[known[k]] = int(v)
        given = "".join(f", {k} => {_literal(v)}" for k, v in args.items())
        return DataFrame(self.spark, self.spark.con.sql(f"SELECT * FROM read_{self.fmt}({_literal(str(paths[0]))}{given})"))


# ---------------------------------------------------------------- data frames

def _converts(t):
    """Whether a value of Arrow type `t` is changed by `_py`: a struct, a map or binary, in it or in a list."""
    import pyarrow as pa
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return _converts(t.value_type)
    return pa.types.is_struct(t) or pa.types.is_map(t) or pa.types.is_binary(t) or pa.types.is_large_binary(t)


def _holds_timestamp(t):
    """Whether a value of Arrow type `t` is a timestamp, or holds one (in a struct, a list or a map), at any depth."""
    import pyarrow as pa
    if pa.types.is_timestamp(t):
        return True
    if pa.types.is_struct(t):
        return any(_holds_timestamp(f.type) for f in t)
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        return _holds_timestamp(t.value_type)
    if pa.types.is_map(t):
        return _holds_timestamp(t.key_type) or _holds_timestamp(t.item_type)
    return False


def _py(v, t):
    """A value of Arrow type `t` as PySpark's Python value: a struct a Row (its fields by name), a map a dict,
    binary a bytearray."""
    import pyarrow as pa
    if v is None:
        return None
    if pa.types.is_struct(t):
        row = Row(*[_py(v[f.name], f.type) for f in t])
        row.__fields__ = [f.name for f in t]
        return row
    if pa.types.is_map(t):
        return {_py(k, t.key_type): _py(x, t.item_type) for k, x in (v.items() if isinstance(v, dict) else v)}
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return [_py(x, t.value_type) for x in v]
    if pa.types.is_binary(t) or pa.types.is_large_binary(t):
        return bytearray(v)
    return v


def _show_cell(v, truncate):
    """One value as PySpark's show writes it: NULL, true or false, or its text, cut as `truncate`
    says (True: 20 characters, a number: that many, the last three as "..."; False or 0: whole)."""
    s = "NULL" if v is None else "true" if v is True else "false" if v is False else str(v)
    width = 20 if truncate is True else int(truncate or 0)
    if width <= 0 or len(s) <= width:
        return s
    return s[:width] if width < 4 else s[:width - 3] + "..."


def _vertical(t, n, truncate):
    """PySpark's `show(vertical=True)`: a `-RECORD i` block for each row, a line for each column, and
    a footer when rows were left out. `t` holds one row more than `n`, which says whether any were."""
    if not t.column_names:  # (PySpark fails here too: its widths are the maximum over no columns)
        raise ValueError("show(vertical=True): the frame has no columns, so there is no record to show")
    if t.num_rows == 0:
        return "(0 rows)"
    names = t.column_names
    rows = list(zip(*[[_show_cell(v, truncate) for v in c.to_pylist()[:n]] for c in t.columns]))
    name_w = max(3, *map(len, names))  # (PySpark's minimum width is 3)
    value_w = max(3, *(len(v) for r in rows for v in r))
    lines = []
    for i, r in enumerate(rows):
        lines.append(f"-RECORD {i}".ljust(name_w + value_w + 5, "-"))  # (the header fills the width of a field line)
        lines += [f" {name.ljust(name_w)} | {v.ljust(value_w)} " for name, v in zip(names, r)]
    text = "".join(line + "\n" for line in lines)
    if t.num_rows > n:
        text += f"only showing top {n} row{'s' if n != 1 else ''}"
    return text


# The methods of PySpark's DataFrame (pyspark/sql/dataframe.py, 4.0): see DataFrame.__getattr__.
_METHODS = frozenset(
    """
    agg alias approxQuantile asTable cache checkpoint coalesce colRegex collect columns corr count cov
    createGlobalTempView createOrReplaceGlobalTempView createOrReplaceTempView createTempView crossJoin
    crosstab cube describe distinct drop dropDuplicates dropDuplicatesWithinWatermark drop_duplicates dropna
    dtypes exceptAll executionInfo exists explain fillna filter first foreach foreachPartition freqItems
    groupBy groupby groupingSets head hint inputFiles intersect intersectAll isEmpty isLocal isStreaming
    join lateralJoin limit localCheckpoint mapInArrow mapInPandas melt mergeInto metadataColumn na observe
    offset pandas_api persist plot printSchema randomSplit registerTempTable repartition repartitionByRange
    replace rollup sameSemantics sample sampleBy scalar schema select selectExpr semanticHash show sort
    sortWithinPartitions sparkSession stat storageLevel subtract summary tail take to toArrow toDF
    toLocalIterator toPandas transform transpose union unionAll unionByName unpersist unpivot where
    withColumn withColumnRenamed withColumns withColumnsRenamed withMetadata withWatermark write writeStream
    writeTo
    """.split())


class Observation:
    """PySpark's Observation: the metrics of `df.observe(observation, *exprs)`. They are a query of their own, over the
    DataFrame `observe` was called on, and the first action on that DataFrame (or one made from it) runs it."""

    def __init__(self, name=None):
        if name is not None and (not isinstance(name, str) or not name.strip()):
            raise ValueError("Observation: name should be a non-empty string")
        self._name = name if name is not None else f"observation_{next(_ids)}"
        self._observed = False  # (a DataFrame took it: an Observation is observed once)
        self._metrics = None  # (the metrics, once an action has gathered them)

    @property
    def get(self):
        """The metrics, by the aggregates' column names (`count`, `max(age)`): after an action on the observed DataFrame."""
        if self._metrics is None:
            raise RuntimeError(f"Observation {self._name!r} has no metrics yet: run an action on the observed DataFrame first")
        return dict(self._metrics)


class DataFrame:
    """A PySpark DataFrame: a `pondra.Frame` underneath (`df._f`), run when asked."""

    def __init__(self, spark, frame, alias=None, join=None, lineage=()):
        self.spark, self._f, self._alias = spark, frame, alias or f"_d{_MARK}{next(_ids)}"
        self._named = alias is not None  # (a name `alias()` gave: the steps after it keep the name)
        self._join = join  # (just joined: FROM clause, WHERE, SELECT — the aliases still in scope)
        self._lineage = {self._alias, *lineage}  # (the DataFrames joined into this one: `orders.o_orderkey` still means its column)
        self._names_shown = None  # (two columns of one name, as PySpark keeps them: the names they show, where the node's differ)
        self._qualified = {}  # (a join's select: each column it kept by its table's name, `df_as1.name`, and the name it has now)
        self._observing = ()  # (the observations this DataFrame's rows owe: (Observation, its aggregates, the DataFrame it observes))

    def __repr__(self):
        return f"DataFrame[{self._f.sql}]"

    def __getitem__(self, name):
        if isinstance(name, Column):
            return self.filter(name)
        if isinstance(name, (list, tuple)):  # (df[["a", "b"]] selects them)
            return self.select(*name)
        if isinstance(name, int):  # (df[1] is the column at that position)
            name = self.columns[name]
        inner = name[1:-1] if _ticked(name) else name
        found = _match(inner, self._names()) if _ticked(name) or _SIMPLE.match(name) else None  # (the frame's own case)
        if found is not None:
            c = Column(f"{self._alias}.{_ident(found)}", found)
        else:
            c = Column(f"{self._alias}.{_name_sql(name)}", inner)
        c._named = True
        return c

    def __dir__(self):
        try:
            columns = self.columns
        except Exception:  # (a frame that doesn't plan still has its methods to list)
            columns = []
        return sorted({*super().__dir__(), *_METHODS, *columns})

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        if name in _METHODS:  # (PySpark's method, which this DataFrame lacks: not a column of that name)
            raise NotImplementedError(f"DataFrame.{name}(): pondra.spark has no such method; use the frame's other methods, or spark.sql")
        return self[name]

    def _new(self, frame):
        """The next DataFrame over `frame`; a name `alias()` gave it goes on with it, and the names of the DataFrames
        this one came from (`people.deptId` after `people.filter(…)`) still mean their columns in a join."""
        return self._carry(DataFrame(self.spark, frame, alias=self._alias if self._named else None, lineage=self._lineage))

    def _carry(self, out):
        """`out`, with the observations this DataFrame still owes: every step passes them on, to the action that gathers them."""
        out._observing = self._observing
        return out

    def _step(self, select, where="", tail="", order=None, gone=False):
        """The next step (`_stepped`); a step that keeps every column (`*`: a filter, a sort, a limit) keeps the names they show."""
        out = self._stepped(select, where, tail, order, gone)
        if select.strip() == "*":
            out._names_shown, out._qualified = self._names_shown, self._qualified
        return out

    def _stepped(self, select, where="", tail="", order=None, gone=False):
        """The next step: over the join's FROM if one was just made (its aliases in scope). Otherwise
        the columns are this frame's own, so the alias in their names goes (`_strip`). `gone`: the step leaves out a
        column the frame is sorted by, and its rows stay in that sort (`_sorted_by_gone`)."""
        select, where, tail = _bind_text(select, None), _bind_text(where, None), _bind_text(tail, None)  # (a step takes bound columns)
        if self._join and not select.startswith(("*", "DISTINCT")):
            src, conds, _ = self._join
            w = " AND ".join([*conds, *([where] if where else [])])
            sort = order or (self._f._order if gone and not tail else None)  # (the join's own sort, by a column the step leaves out)
            query = f"SELECT {select} FROM {src}" + (f" WHERE {w}" if w else "") + (f" ORDER BY {', '.join(o for o, _ in sort)}" if sort else "")
            out = self._new(self._f._with(query + tail, self._f._ctes, order=order))
            if sort and not order:
                out._cut = (query, None, 0)  # (as `_sorted_by_gone` keeps it: a LIMIT after it goes on this sorted query)
            return out
        select, where = self._own(select), self._own(where)
        rel, (select, where) = self._correlated(select, where)
        build = lambda r: f"SELECT {select} FROM {r}" + (f" AS {rel}" if rel else "") + (f" WHERE {where}" if where else "")
        kept = self._sorted_by_gone(build) if gone and not tail else None
        out = kept if kept is not None else self._new(self._f._step(build, order, tail))
        return out._new(_carrying(out._f, select + where)) if "/*pondra_sub_" in select + where else out

    def _sorted_by_gone(self, build):
        """A step (`build(rel)`, its SELECT) that leaves out a column the frame is sorted by. PySpark keeps its rows in that
        sort. SQL drops a CTE's ORDER BY, and the step's own columns can't name the one it left out, so the sort goes on the
        step's own query, over the columns it reads. A LIMIT or OFFSET after it goes on that query too (`_cut`), so
        `collect`, `show`, `first`, `take` and `tail` have the rows in order; a step of another kind after it reads them in
        no order. None when the step can't be sorted by a column it doesn't keep (an aggregate's one row: no order to keep)."""
        order = self._f._order
        if not order:
            return None
        ctes = dict(self._f._ctes)
        query = build(self._f._as_rel(ctes)) + f" ORDER BY {', '.join(o for o, _ in order)}"
        out = self._new(self._f._with(query, ctes))
        try:
            out.columns  # (planned: a step the sort doesn't fit is refused here, and goes unsorted, as before)
        except Exception:
            return None
        out._cut = (query, None, 0)
        return out

    def _cut_by(self, n, skip):
        """`offset(skip)`, then `limit(n)` (None: no limit), of a frame sorted by a column it left out (`_cut`: its sorted
        query, and the LIMIT and OFFSET already on it). PySpark takes each from the rows the one before left, so they make
        one LIMIT and OFFSET on the sorted query."""
        query, limit, offset = self._cut
        offset, limit = offset + skip, None if limit is None else max(limit - skip, 0)
        limit = n if limit is None else limit if n is None else min(limit, n)
        out = self._new(self._f._with(query + (f" LIMIT {limit}" if limit is not None else "") + (f" OFFSET {offset}" if offset else ""), self._f._ctes))
        out._cut = (query, limit, offset)
        return out

    def _own(self, sql):
        """A step's text over this frame's own columns: the frame's alias goes (`_strip`), and a column a join's select kept
        answers to its table's name (`df_as1.name`, as PySpark resolves it) by the name it has now."""
        sql = _strip(sql, self._alias)
        if not self._qualified or not sql:
            return sql
        refs = "|".join(re.escape(r) for r in sorted(self._qualified, key=len, reverse=True))
        return re.sub(rf"""('(?:[^']|'')*')|(?<![\w."])({refs})(?![\w"])""",
                      lambda m: m.group(0) if m.group(1) is not None else _quote(self._qualified[m.group(2).lower()]), sql, flags=re.I)

    def _names(self):
        """The frame's column names, or none when the frame doesn't plan: its error comes when it runs, as it did before."""
        try:
            return self.columns
        except Exception:
            return []

    def _bound(self, cs, names=None):
        """`cs` with the names they mark resolved to this frame's columns (`names`: the columns to resolve against)."""
        if not any(_marked(c.sql) or _marked(c._name) or _marked(c._sort) or getattr(c, "_ordered", None) is not None for c in cs):
            return list(cs)
        names = self._names() if names is None else names
        return [_bind_col(c, names) for c in cs]

    def _group_sql(self, c):
        """A grouping column as GROUP BY names it (a join keeps its alias)."""
        return c.sql if self._join else self._own(c.sql)

    def _sort_after(self, outs):
        """The sort a step keeps. `outs` are the step's columns (`*`: every column as it is). A sorted
        column the step keeps, or renames, keeps the sort (under its new name). One it drops: None, and
        the step's own query sorts its rows (`_sorted_by_gone`). One it replaces is refused,
        since PySpark sorts by the old values and the step no longer has them."""
        order = self._f._order
        if not order:
            return None
        explicit = [c for c in outs if c.sql != "*"]
        kept = []
        for sql, name in order:
            own = [c for c in explicit if c._name.lower() == name.lower()]
            if own and _is_column(self._own(own[0].sql), name):
                kept.append((sql, name))
            elif own and sql.lower().startswith(own[0].sql.lower() + " "):  # (the sorted column itself, as a join names it: `a.name`)
                kept.append((_name_sql(name) + sql[len(own[0].sql):], name))
            elif own:
                raise NotImplementedError(f"orderBy({name}), then a step that replaces {name}: sort after the replacement. "
                                          "PySpark sorts by the old values, which this step no longer has")
            elif any(c.sql == "*" for c in outs):
                kept.append((sql, name))
            else:
                moved = [c for c in explicit if _is_column(self._own(c.sql), name)]
                if not moved:
                    return None
                new_sql = _rekey(sql, name, moved[0]._name)
                if new_sql is None:
                    return None
                kept.append((new_sql, moved[0]._name))
        return kept

    # what it is
    @property
    def columns(self):
        return self._names_shown or self._f.columns

    @property
    def dtypes(self):
        return [(f.name, _spark_type(f.type)) for f in self._f.schema]

    @property
    def schema(self):
        return self._f.schema

    def printSchema(self):
        print("root\n" + "\n".join(f" |-- {f.name}: {f.type} (nullable = {str(f.nullable).lower()})" for f in self._f.schema))

    def _expand(self, cs):
        """A select's columns as PySpark gives them, named by the types of this frame: a generator over a map (explode,
        posexplode and their _outer) its entries' `key` and `value`, inline of an array of structs a column for each field,
        and `s.*` a struct's fields (`_generated`). The rest are as they are."""
        if not any(getattr(c, "_gen", None) or _struct_star(c) for c in cs):
            return cs
        out = []
        for c in cs:
            if getattr(c, "_gen", None):
                out.extend(self._generated(c))
            elif _struct_star(c):
                out.extend(self._fields(c))
            else:
                out.append(c)
        return out

    def _typed(self, sql):
        """The type of `sql` over this frame's columns: the expression planned, not run."""
        return self._step(f"{sql} AS x")._f.schema.field(0).type  # (a step of this frame's: its joins' and aliases' names)

    def _generated(self, c):
        """A generator's columns: the node's marker, `spark_generator(kind, names, src)`, which it writes out as the columns
        the generator makes, named by the source's type (`sparksql/generate.rs`, the rule Spark SQL's select calls too): an
        array's element, a map's `key` and `value`, an array of structs' fields (inline), posexplode's `pos` first, stack's
        `col0`…; the names `.alias` gave them, in order."""
        src, kind = c._gen
        names = ", ".join(_literal(n) for n in getattr(c, "_gen_names", None) or ())
        sql = f"spark_generator({_literal(kind)}, make_array({names}), {src})"
        return [Column(sql, sql)]

    def _fields(self, c):
        """`s.*`: the struct's fields, each a column named as the struct names it."""
        import pyarrow as pa
        name = c.sql[1:-3]
        try:
            t = self._typed(_ident(name))
        except Exception:  # (not a column: a table's `t.*`, which the node expands)
            return [c]
        if not pa.types.is_struct(t):
            return [c]
        return [Column(f"get_field({_ident(name)}, {_literal(t.field(i).name)})", t.field(i).name) for i in range(t.num_fields)]

    # columns
    def select(self, *cols):
        cs = self._expand(self._bound(_cols(cols)))
        generated = lambda c: [f.name for f in self._step(c.sql)._f.schema]
        want = _names_of(cs, self._names(), generated)
        order = self._sort_after(cs)
        two = bool(want) and len(set(want)) < len(want)
        if two and self._join and len(want) == len(cs):  # (just joined: the later of two names is named apart here, `name_1`)
            cs = _apart(cs, want)
        out = self._step(", ".join(_named(c) for c in cs), order=order, gone=order is None and bool(self._f._order))
        if self._join:  # (a later step may still name a kept column by its table, `df_as1.name`, as PySpark resolves it)
            out._qualified = {c.sql.lower(): c._name for c in cs if _QUALIFIED.fullmatch(c.sql)}
        if two:  # (two of one name, as PySpark keeps them: the node names the later `a_1`, shown as `a`)
            try:
                got = out._f.columns
            except Exception:  # (a list the node can't name apart: refused by name below)
                got = []
            if len(got) != len(want) or any(g != w and not re.fullmatch(re.escape(w) + r"_\d+", g) for g, w in zip(got, want)):
                _distinct(cs, self._names(), generated)
            out._names_shown = want
        return out

    def selectExpr(self, *exprs):
        from .functions import expr
        return self.select(*[expr(e) for e in exprs])

    def withColumn(self, name, col):
        return self.withColumns({name: col})

    def withColumns(self, cols):
        have = {c.lower(): c for c in self.columns}
        for n in cols:
            two = [c for c in self.columns if c.lower() == n.lower()]
            if len(two) > 1:  # (PySpark sets both, under one name: the node keeps one column of a name)
                raise NotImplementedError(f"withColumn({n!r}) over the {len(two)} columns named {', '.join(two)}: PySpark sets "
                                          "each, and the node keeps one column of a name; rename one of them first")
        made = [(have.get(n.lower(), n), v) for n, v in zip(cols, self._bound([_as_val(c) for c in cols.values()]))]  # (the column's name, its value)
        replace = [f"{v.sql} AS {_quote(n)}" for n, v in made if n.lower() in have]
        new = [f"{v.sql} AS {_quote(n)}" for n, v in made if n.lower() not in have]
        outs = [Column("*", "*"), *(Column(v.sql, n) for n, v in made)]
        return self._step(", ".join([f"* REPLACE ({', '.join(replace)})" if replace else "*", *new]), order=self._sort_after(outs))

    def withColumnRenamed(self, old, new):
        return self.select(*[Column(_quote(c), new) if c.lower() == old.lower() else Column(_quote(c), c) for c in self.columns])

    def withColumnsRenamed(self, mapping):
        low = {k.lower(): v for k, v in mapping.items()}
        return self.select(*[Column(_quote(c), low.get(c.lower(), c)) for c in self.columns])

    def toDF(self, *names):
        return self.select(*[Column(_quote(c), n) for c, n in zip(self.columns, names)])

    def drop(self, *cols):
        have = {c.lower(): c for c in self.columns}
        names = []
        for x in cols:
            if isinstance(x, Column):
                x = self._bound([x])[0]
                self._ambiguous(x)
                names.append(x._name)
            else:
                names.append(x)
        gone = [have[c.lower()] for c in names if c.lower() in have]  # (PySpark: unknown names are no error)
        gone += [c for c in self.columns if c not in gone and any(_is_copy(c, g) for g in gone)]  # (a join's second `name` is `name:1` here: drop takes both)
        if not gone:
            return self
        if len(set(gone)) == len(self.columns):  # every column: no columns left, and the rows stay (PySpark's count)
            return self._new(self._f._step(lambda r: f"SELECT FROM {r}"))
        if self._f._order and any(n in gone for _, n in self._f._order) and not self._join:  # (a sorted column: its rows stay in the sort)
            kept = self._sorted_by_gone(lambda r: f"SELECT * EXCLUDE ({', '.join(map(_quote, gone))}) FROM {r}")
            if kept is not None:
                return kept
        return self._new(self._f.drop(*gone))

    def _ambiguous(self, c):
        """A column of a join's two copies of one name (`name` and `name:1`): PySpark refuses a bare reference to it,
        and takes a reference by its DataFrame; the node has no such reference here."""
        if not (c._name in self.columns and any(_is_copy(n, c._name) for n in self.columns)):
            return
        if re.fullmatch(r'"?' + re.escape(c._name) + r'"?', c.sql, re.IGNORECASE):
            raise errors.AnalysisException(f"[AMBIGUOUS_REFERENCE] Reference `{c._name}` is ambiguous: it is the name of two columns here", "42702")
        raise NotImplementedError(f"drop({c._name}) by the DataFrame of one of a join's two `{c._name}` columns: pondra.spark can't tell them apart "
                                  "here; select the columns you keep, or drop the name (both go)")

    # rows
    def filter(self, condition):
        from . import functions as F
        c = condition if isinstance(condition, Column) else Column(f"spark_expr({F._zoned(condition)})", condition)  # (text: Spark SQL, in the session's zone)
        c = self._bound([c])[0]
        if self._join:
            src, conds, sel = self._join
            conds = [*conds, c.sql]
            return self._carry(DataFrame(self.spark, self._f._with(f"SELECT {sel} FROM {src} WHERE {' AND '.join(conds)}", self._f._ctes), join=(src, conds, sel)))
        cond = self._own(c.sql)
        rel, (cond,) = self._correlated(cond)
        frame = self._f._step(lambda r: f"SELECT * FROM {r} AS {rel} WHERE {cond}", self._f._kept()) if rel else self._f.filter(cond)
        out = self._new(_carrying(frame, cond))
        out._names_shown, out._qualified = self._names_shown, self._qualified  # (every column kept, as it was named)
        return out

    where = filter

    def _correlated(self, *texts):
        """`texts` with the outer references (`Column.outer`) of their subqueries that are this frame's own as columns of
        `rel`, the name this frame's step reads its rows as; `rel` None when they have none. A reference that names another
        DataFrame's alias stays for the query around this one."""
        if not any(_BIND.search(t) for t in texts):
            return None, texts
        rel, names, mine = f"_o{_MARK}{next(_ids)}", None, {a.lower() for a in self._lineage}

        def bind(m):
            nonlocal names
            qualifier, column = _OUTER[int(m.group(1))]
            if qualifier is not None and qualifier.lower() not in mine:
                return m.group(0)
            if _marked(column):
                names = self._names() if names is None else names
                column = _bind_text(column, names)
            return f"{rel}.{column}"

        out = tuple(_BIND.sub(bind, t) for t in texts)
        return (rel, out) if out != texts else (None, texts)

    def _ordinal(self, n):
        """A sort by position, as PySpark takes an int: 1 is the first column, -1 the first one descending."""
        return _col(self.columns[n - 1]) if n > 0 else _col(self.columns[-n - 1]).desc()

    def _position(self, n):
        """The column at a position from 1, as PySpark's groupBy takes an int."""
        if n < 1:
            raise IndexError(f"[INDEX_NOT_POSITIVE] Index must be positive, got '{n}'.")
        return _col(self.columns[n - 1])

    def orderBy(self, *cols, ascending=True):
        cs = self._bound(_cols([self._ordinal(c) if isinstance(c, int) and not isinstance(c, bool) else c for c in cols]))
        asc = ascending if isinstance(ascending, (list, tuple)) else [ascending] * len(cs)
        order = [(c._sort or (c.asc() if a else c.desc())._sort, c._name) for c, a in zip(cs, asc)]
        have = {c.lower() for c in self.columns}
        for _, name in order:  # (a column a select before this dropped: PySpark still sorts by it; Pondra can't)
            if _SIMPLE.match(name) and name.lower() not in have:
                raise NotImplementedError(f"orderBy({name}): no column {name} here, a select before this dropped it. "
                                          "Sort before the select, or keep the column in it")
        if self._join:  # (just joined: the sort is the join's own, and the next step may still name `a.x`, as after a filter)
            src, conds, sel = self._join
            query = f"SELECT {sel} FROM {src}" + (f" WHERE {' AND '.join(conds)}" if conds else "") + f" ORDER BY {', '.join(o for o, _ in order)}"
            return DataFrame(self.spark, self._f._with(query, self._f._ctes, order=order), join=self._join, lineage=self._lineage)
        return self._step("*", order=[(self._own(o), n) for o, n in order])

    sort = orderBy

    def limit(self, n):
        if getattr(self, "_cut", None):  # (sorted by a column it left out: the LIMIT goes on its sorted query)
            return self._cut_by(int(n), 0)
        return self._step("*", tail=f" LIMIT {int(n)}", order=self._f._kept())

    def offset(self, n):
        if getattr(self, "_cut", None):
            return self._cut_by(None, int(n))
        return self._step("*", tail=f" OFFSET {int(n)}", order=self._f._kept())

    def isEmpty(self):
        return self.limit(1).count() == 0

    def tail(self, num):  # (the last rows, in order: the rows past the count less num)
        if num <= 0:
            return []
        return self.offset(max(self.count() - num, 0)).collect()

    def isLocal(self):  # (PySpark's answer for the frames it collects locally, as these all are here)
        return True

    def transform(self, func, *args, **kwargs):
        return func(self, *args, **kwargs)

    def sortWithinPartitions(self, *cols, ascending=True):  # (one partition here: the sort of the whole frame)
        return self.orderBy(*cols, ascending=ascending)

    def colRegex(self, colName):
        """The columns whose names match the regex (PySpark's, in backticks). A list of columns, which select takes."""
        pattern = colName[1:-1] if len(colName) > 1 and colName[0] == colName[-1] == "`" else colName
        return [_col(c) for c in self.columns if re.fullmatch(pattern, c)]

    def scalar(self):  # (this frame as a value: a subquery)
        sql, rows = _subquery(self._f)
        c = Column(f"({sql})", "scalarsubquery()")
        c._subs = (rows,)
        return c

    def exists(self):  # (PySpark 4: true where this frame has a row, a condition; with `outer()`, a correlated one)
        sql, rows = _subquery(self._f)
        c = Column(f"(EXISTS ({sql}))", "exists()")
        c._subs = (rows,)
        return c

    def distinct(self):
        return self._step("DISTINCT *")

    def dropDuplicates(self, subset=None):
        if not subset:
            return self.distinct()
        return self._step(f"DISTINCT ON ({', '.join(_key_sql(c, self._names()) for c in subset)}) *")

    drop_duplicates = dropDuplicates

    def union(self, other):
        from ..frame import concat
        return self._new(concat([self._f, other._f]))

    unionAll = union

    def unionByName(self, other, allowMissingColumns=False):
        from ..frame import concat
        if not allowMissingColumns:  # (PySpark refuses a column one side lacks; the NULL fill is for allowMissingColumns only)
            here, there = {c.lower() for c in self.columns}, {c.lower() for c in other.columns}
            if here != there:
                one_side = [c for c in self.columns if c.lower() not in there] + [c for c in other.columns if c.lower() not in here]
                raise ValueError(f"unionByName: {', '.join(one_side)} on one side only; "
                                 "allowMissingColumns=True fills the missing ones with NULLs")
        return self._new(concat([self._f, other._f], how="diagonal"))

    def _setop(self, other, op):
        ctes, kw = self._f._joined(other._f)
        left, right = self._f._as_rel(ctes), other._f._as_rel(ctes)
        return self._new(self._f._with(f"SELECT * FROM {left} {op} SELECT * FROM {right}", ctes, **kw))

    def intersect(self, other):  # (the distinct rows both have)
        return self._setop(other, "INTERSECT")

    def intersectAll(self, other):  # (each row as many times as both have it)
        return self._setop(other, "INTERSECT ALL")

    def subtract(self, other):  # (PySpark's EXCEPT: the distinct rows of this one that other lacks)
        return self._setop(other, "EXCEPT")

    def exceptAll(self, other):
        return self._setop(other, "EXCEPT ALL")

    def sample(self, withReplacement=None, fraction=None, seed=None):
        """PySpark's forms: `sample(fraction, seed)`, `sample(withReplacement, fraction, seed)` and the
        keywords; a fraction is a float, as PySpark reads it. Without replacement only."""
        is_set = type(withReplacement) == bool and isinstance(fraction, float)
        is_omitted_kw = withReplacement is None and isinstance(fraction, float)
        is_omitted_args = isinstance(withReplacement, float)
        if not (is_set or is_omitted_kw or is_omitted_args):
            raise TypeError("sample: withReplacement (optional), fraction (a float, required) and seed (optional)")
        if is_omitted_args:  # (sample(0.5, seed): the first argument is the fraction)
            if fraction is not None:
                seed = fraction
            fraction, withReplacement = withReplacement, None
        if withReplacement:
            raise NotImplementedError("sample(withReplacement=True): Pondra samples without replacement; "
                                      "use sample(fraction, seed) or sample(False, fraction, seed)")
        return self._new(self._f.sample(fraction=fraction, seed=int(seed) if seed is not None else None))

    @property
    def na(self):
        return _Na(self)

    def fillna(self, value, subset=None):
        return _Na(self).fill(value, subset)

    def dropna(self, how="any", thresh=None, subset=None):
        return _Na(self).drop(how, thresh, subset)

    # statistics
    def _one(self, sql):  # (the one value of an aggregate over the frame)
        return self.agg(Column(sql, "value")).collect()[0][0]

    def corr(self, col1, col2, method=None):
        if method not in (None, "pearson"):
            raise ValueError("corr: method is 'pearson'")
        return self._one(f"corr({_col(col1).sql}, {_col(col2).sql})")

    def cov(self, col1, col2):
        return self._one(f"covar_samp({_col(col1).sql}, {_col(col2).sql})")

    def approxQuantile(self, col, probabilities, relativeError):
        """The quantiles PySpark gives for a relative error of 0 (exact, the element at each rank): a list for a column, a
        list of lists for several. The error is not used: the answer is always the exact one."""
        one = isinstance(col, str)
        cols = [col] if one else list(col)
        probs = [probabilities] if isinstance(probabilities, (int, float)) else list(probabilities)
        pairs = [(_quote(_match(c, self._names()) or c), p) for c in cols for p in probs]
        if not pairs:
            return []
        frame = self._f._step(lambda r: "SELECT " + ", ".join(f"CAST({_disc(q, p, r)} AS DOUBLE) AS {_quote(f'q{i}')}"
                                                             for i, (q, p) in enumerate(pairs)) + " FROM (SELECT 1) AS one")
        row = self._new(frame).collect()[0]
        out = [[row[i * len(probs) + j] for j in range(len(probs))] for i in range(len(cols))]
        return out[0] if one else out

    def crosstab(self, col1, col2):
        """Counts of col1's values (rows, named `col1_col2`) by col2's (columns, named by value, `null` for NULL), sorted as PySpark's."""
        c1, c2 = _match(col1, self._names()) or col1, _match(col2, self._names()) or col2
        vals = [r[0] for r in self.select(c2).distinct().collect()]
        vals.sort(key=lambda v: "null" if v is None else str(v))  # (PySpark's order: the names as text)
        counts = []
        for v in vals:
            test = f"{_col(c2).sql} IS NULL" if v is None else f"{_col(c2).sql} = {_literal(v)}"
            counts.append(Column(f"count(CASE WHEN {test} THEN 1 END)", "null" if v is None else str(v)))
        key = Column(f"CAST({_col(c1).sql} AS VARCHAR)", f"{c1}_{c2}")
        return GroupedData(self, self._bound([key])).agg(*counts)

    @property
    def stat(self):
        """PySpark's `df.stat`: the frame's statistics (`corr`, `cov`, `crosstab`, `approxQuantile`, …)."""
        return DataFrameStatFunctions(self)

    def to(self, schema):
        """The columns `schema` names, in its order and as its types, as PySpark's `to`: each found by its name in any case
        (and named as the schema writes it), one the frame hasn't NULL. A column is stored as Spark's ANSI assignment stores
        it (a number as any number, any value as text, a date as a timestamp), and another type is refused, as a column
        that may hold NULL is where the schema says it may not."""
        have = {f.name: f for f in self._f.schema}
        cols = []
        for field in schema.fields:
            want = field.dataType.simpleString() if hasattr(field.dataType, "simpleString") else str(field.dataType).lower()
            found = _match(field.name, list(have))
            if found is None:
                if not field.nullable:
                    raise errors.AnalysisException(f"[UNRESOLVED_COLUMN] A column with name `{field.name}` cannot be resolved, and the schema's "
                                                   "is not nullable.", "42703")
                cols.append(f"{_typed('NULL', field.dataType)} AS {_quote(field.name)}")
                continue
            f, x = have[found], _quote(found)
            t = _spark_type(f.type)
            if not _stores(t, want):
                raise errors.AnalysisException(f'[INVALID_COLUMN_OR_FIELD_DATA_TYPE] Column or field `{found}` is of type "{t.upper()}" '
                                               f'while it\'s required to be "{want.upper()}".', "42000")
            if f.nullable and not field.nullable:
                raise errors.AnalysisException(f"[NULLABLE_COLUMN_OR_FIELD] Column or field `{found}` is nullable while it's required to be non-nullable.", "42000")
            cols.append(f"{x if t == want else _typed(x, field.dataType)} AS {_quote(field.name)}")
        frame = self._settled()
        return self._new(frame._step(lambda r: f"SELECT {', '.join(cols)} FROM {r}", frame._kept([f.name for f in schema.fields])))

    def transpose(self, indexColumn=None):
        """PySpark's `transpose`: a row for each other column (`key` its name) and a column for each value of the index column
        (the first, without one), named by its text and sorted by it; a NULL one's row is left out. The other columns share
        their least common type, as Spark's, and the index has at most 500 values."""
        names = self.columns
        if indexColumn is None:
            index = names[0] if names else None
        elif isinstance(indexColumn, Column):
            m = re.fullmatch(_MO + r'(\w+)' + _MC + r'|(?:\w+\.)?"?(\w+)"?', indexColumn.sql)  # (a column's name alone: an attribute)
            index = m and _match(m.group(1) or m.group(2), names)
            if index is None:
                raise errors.AnalysisException("[TRANSPOSE_INVALID_INDEX_COLUMN] Invalid index column for TRANSPOSE because: Index column must be an atomic attribute", "42804")
        else:
            index = _match(indexColumn, names) or indexColumn
        kinds = {f.name: f.type for f in self._f.schema}
        if index not in kinds:
            raise errors.AnalysisException(f"[UNRESOLVED_COLUMN] A column with name `{indexColumn}` cannot be resolved.", "42703")
        if not _atomic(kinds[index]):
            raise errors.AnalysisException(f"[TRANSPOSE_INVALID_INDEX_COLUMN] Invalid index column for TRANSPOSE because: Index column must be of "
                                           f"atomic type, but got: {_spark_type(kinds[index]).upper()}", "42804")
        others = [n for n in names if n != index]
        common = _common_type([_spark_type(kinds[n]) for n in others])
        from . import functions as F
        rows = self.where(F.col(index).isNotNull()).orderBy(index).limit(501)
        rows = rows.select(F.col(index).cast("string").alias("key"), *[F.col(n).cast(common).alias(n) for n in others]).toArrow()
        if rows.num_rows > 500:
            raise errors.AnalysisException("[TRANSPOSE_EXCEED_ROW_LIMIT] Number of rows exceeds the allowed limit of 500 for TRANSPOSE. "
                                           "If this was intended, set spark.sql.transposeMaxValues to at least the current row count.", "54006")
        heads = rows.column("key").to_pylist()
        if len(set(heads)) != len(heads):
            twice = next(h for h in heads if heads.count(h) > 1)
            raise NotImplementedError(f"transpose: the index has {twice} twice, so two columns would be named {twice}; the node keeps one "
                                      "column of each name, and PySpark keeps both: make the index's values distinct first")
        import pyarrow as pa
        kind = rows.schema.field(others[0]).type if others else pa.string()
        table = pa.table({"key": pa.array(others, pa.string()),
                          **{h: pa.array([rows.column(n)[i].as_py() for n in others], kind) for i, h in enumerate(heads)}})
        return self.spark.createDataFrame(table)

    def sameSemantics(self, other):
        """Whether the two frames compute the same rows from the same sources: the same query, the names given to its columns
        aside, as PySpark compares its plans (two frames of data each made on its own are not the same)."""
        if not isinstance(other, DataFrame):
            raise TypeError(f"[NOT_DATAFRAME] Argument `other` should be a DataFrame, got {type(other).__name__}.")
        return _canonical(self._f.sql) == _canonical(other._f.sql)

    def semanticHash(self):
        """A number for the frame's query, the same for two that `sameSemantics` calls the same."""
        import zlib
        h = zlib.crc32(_canonical(self._f.sql).encode())
        return h - (1 << 32) if h >= 1 << 31 else h

    def _stats(self, cols, stats):
        """describe and summary: one row per statistic (`summary` names it), one string column per column. A statistic a
        column can't have (a mean or percentile of text) is NULL."""
        kinds = {f.name: f.type for f in self._f.schema}
        if cols:
            names = [_match(c, self._names()) or c for c in _flat(cols)]
        else:
            names = [n for n, ty in kinds.items() if _numeric(ty) or _text(ty)]

        def cell(stat, c, r):
            q, num = _quote(c), _numeric(kinds[c])
            e = {"count": f"count({q})", "min": f"min({q})", "max": f"max({q})"}.get(stat)
            if e is None and num:
                e = (f"avg({q})" if stat == "mean" else f"stddev_samp({q})" if stat == "stddev"
                     else _disc(q, float(stat[:-1]) / 100, r))
            return f"CAST({e} AS VARCHAR)" if e else "CAST(NULL AS VARCHAR)"

        def row(stat, r):  # (an aggregate is one row over the frame; a percentile's subqueries are one row over a single row)
            src = "(SELECT 1) AS one" if stat.endswith("%") else r
            return f"SELECT {_literal(stat)} AS {_quote('summary')}, " + ", ".join(f"{cell(stat, c, r)} AS {_quote(c)}" for c in names) + f" FROM {src}"
        return self._new(self._f._step(lambda r: " UNION ALL ".join(row(s, r) for s in stats)))

    def describe(self, *cols):
        return self._stats(cols, ["count", "mean", "stddev", "min", "max"])

    def summary(self, *statistics):
        stats = _flat(statistics) or ["count", "mean", "stddev", "min", "25%", "50%", "75%", "max"]
        for s in stats:
            if s not in ("count", "mean", "stddev", "min", "max") and not (s.endswith("%") and s[:-1].replace(".", "", 1).isdigit()):
                raise ValueError(f"summary: {s} isn't a statistic: count, mean, stddev, min, max or a percentage such as 75%")
        return self._stats((), stats)

    # reshaping
    def unpivot(self, ids, values, variableColumnName, valueColumnName):
        """Each value column as rows: the ids, then the column's name and its value (PySpark's `unpivot`, as UNION ALL)."""
        names = self._names()
        ids = [_match(c, names) or c for c in _flat([ids])]
        values = [c for c in names if c not in ids] if values is None else [_match(c, names) or c for c in _flat([values])]
        keep = [_quote(c) for c in ids]

        def row(v, r):
            return (f"SELECT {', '.join([*keep, f'{_literal(v)} AS {_quote(variableColumnName)}', f'{_quote(v)} AS {_quote(valueColumnName)}'])} "
                    f"FROM {r}")
        return self._new(self._f._step(lambda r: " UNION ALL ".join(row(v, r) for v in values)))

    def melt(self, ids, values, variableColumnName="variable", valueColumnName="value"):
        return self.unpivot(ids, values, variableColumnName, valueColumnName)

    def replace(self, to_replace, value=_NOVALUE, subset=None):
        return _Na(self).replace(to_replace, value, subset)

    # joins
    def alias(self, name):
        return self._carry(DataFrame(self.spark, self._f, alias=name, lineage=self._lineage))

    def join(self, other, on=None, how="inner"):
        """PySpark's join: by column names (the keys once, first), or by a condition (every column of both)."""
        how = {"outer": "full", "full_outer": "full", "fullouter": "full", "left_outer": "left", "leftouter": "left", "right_outer": "right",
               "rightouter": "right", "semi": "leftsemi", "left_semi": "leftsemi", "anti": "leftanti", "left_anti": "leftanti"}.get(how, how)
        ctes, kw = self._f._joined(other._f)
        lr, rr = self._f._as_rel(ctes), other._f._as_rel(ctes)
        l, r = self._alias, other._alias
        both = self._names() + other._names()  # (the names a join's condition may use, from either side)
        kind = {"inner": "JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL JOIN", "cross": "CROSS JOIN", "leftsemi": "LEFT SEMI JOIN", "leftanti": "LEFT ANTI JOIN"}[how]
        if on is None or isinstance(on, Column) or (isinstance(on, list) and on and isinstance(on[0], Column)):
            cond = " AND ".join(c.sql for c in self._bound(_cols([on]), both)) if on is not None else "TRUE"
            # (a column of a DataFrame joined in earlier is the column of the side that holds it now)
            for names, to in ((self._lineage, l), (other._lineage, r)):
                for n in names - {to}:
                    cond = re.sub(rf"\b{re.escape(n)}\.", f"{to}.", cond)
            src = f"{lr} AS {l} {kind} {rr} AS {r}" + ("" if how == "cross" else f" ON {cond}")
            sel = f"{l}.*" if how in ("leftsemi", "leftanti") else f"{l}.*, {r}.*"
        else:
            keys = [on] if isinstance(on, str) else list(on)
            src = f"{lr} AS {l} {kind} {rr} AS {r} ON " + " AND ".join(f"{l}.{_key_sql(k, self._names())} = {r}.{_key_sql(k, other._names())}" for k in keys)
            if how in ("leftsemi", "leftanti"):
                sel = f"{l}.*"
            else:
                side = {"right": r, "full": None}.get(how, l)
                key_cols = [f"{side}.{_key_sql(k, self._names() if side == l else other._names())}" if side
                            else f"coalesce({l}.{_key_sql(k, self._names())}, {r}.{_key_sql(k, other._names())}) AS {_quote(k)}" for k in keys]
                low = {k.lower() for k in keys}
                rest = [f"{l}.{_quote(c)}" for c in self.columns if c.lower() not in low] + [f"{r}.{_quote(c)}" for c in other.columns if c.lower() not in low]
                sel = ", ".join(key_cols + rest)
        frame = self._f._with(f"SELECT {sel} FROM {src}", ctes, **kw)
        # (joined by a condition, the next step may still name `a.x`; joined by names, the keys are
        # one column each: the next step reads the join's answer)
        pending = (src, [], sel) if on is None or isinstance(on, Column) or (isinstance(on, list) and on and isinstance(on[0], Column)) else None
        out = DataFrame(self.spark, frame, join=pending, lineage=self._lineage | other._lineage)
        out._observing = self._observing + other._observing  # (the observations of both sides: each gathers from its own frame)
        return out

    def crossJoin(self, other):
        return self.join(other, how="cross")

    # aggregations
    def groupBy(self, *cols):
        """Grouped by columns, names, or positions as PySpark takes an int: 1 is the first column."""
        keys = self._bound(_cols([self._position(c) if isinstance(c, int) and not isinstance(c, bool) else c for c in _flat(cols)]))
        windows = [k for k in keys if k.sql.startswith(_TIME_WINDOWS)]
        if len(windows) > 1:
            raise errors.AnalysisException("Multiple time/session window expressions would result in a cartesian product of rows, "
                                           "therefore they are currently not supported.", "0A000")
        return self._windowed(keys, windows[0]) if windows else GroupedData(self, keys)

    def _windowed(self, keys, w):
        """groupBy over a time window (F.window, F.session_window), as Spark plans it and Spark SQL's turn writes it: the frame
        with the window as a column of its own, then grouped by that column. F.window's is a row for each window a time falls
        in (`spark_windows`); F.session_window's each row's session once the sessions of its group by the other keys are
        merged (`spark_sessions`), and the rows without one left out."""
        others = [k for k in keys if k is not w]
        if w.sql.startswith(_TIME_WINDOWS[1]):
            part = ", ".join(self._group_sql(k) for k in others)
            made = Column(f"spark_sessions({w.sql[len(_TIME_WINDOWS[1]):-2]}) OVER ({'PARTITION BY ' + part if part else ''})", w._name)
            framed = self.select("*", made).where(Column(f"{_name_sql(w._name)} IS NOT NULL", "kept"))
        else:
            framed = self.select("*", w)
        return GroupedData(framed, [Column(_name_sql(w._name), w._name) if k is w else Column(self._group_sql(k), k._name) for k in keys])

    groupby = groupBy

    def rollup(self, *cols):
        keys = self._bound(_cols([self._ordinal(c) if isinstance(c, int) else c for c in cols]))  # (an int is a column's position)
        return GroupedData(self, keys, f"ROLLUP ({', '.join(self._group_sql(k) for k in keys)})")

    def cube(self, *cols):
        keys = self._bound(_cols([self._ordinal(c) if isinstance(c, int) else c for c in cols]))
        return GroupedData(self, keys, f"CUBE ({', '.join(self._group_sql(k) for k in keys)})")

    def groupingSets(self, sets, *cols):
        """PySpark's grouping sets: each a tuple of the columns grouped by (`()` the grand total); `cols` are the columns."""
        keys = self._bound(_cols(cols))
        listed = [f"({', '.join(self._group_sql(k) for k in self._bound(_cols(s)))})" for s in sets]
        return GroupedData(self, keys, f"GROUPING SETS ({', '.join(listed)})")

    def agg(self, *exprs):
        return GroupedData(self, []).agg(*exprs)

    def observe(self, observation, *exprs):
        """PySpark's observe: the same rows, and `observation` gets the metrics `exprs` aggregate, when an action runs on
        this DataFrame or one made from it. The metrics are a query of their own, over this DataFrame."""
        if isinstance(observation, str):
            raise NotImplementedError("observe(name, ...): the streaming listener's form is not here; use observe(Observation(...), ...)")
        if not isinstance(observation, Observation):
            raise TypeError("observe: the first argument is an Observation")
        if not exprs or not all(isinstance(e, Column) for e in exprs):
            raise ValueError("observe: exprs should be one or more aggregate Columns")
        if observation._observed:
            raise ValueError(f"Observation {observation._name!r} was already used with a DataFrame: an Observation is observed once")
        observation._observed = True
        out = self._new(self._f)
        out._observing, out._names_shown = (*self._observing, (observation, exprs, self)), self._names_shown
        return out

    # results
    def _gather(self):
        """The metrics of each observation this DataFrame owes, gathered once: a query of its own over the frame `observe` was called on."""
        for observation, exprs, source in self._observing:
            if observation._metrics is None:
                row = source.agg(*exprs).collect()[0]
                observation._metrics = dict(zip(row.__fields__, row))

    def toArrow(self):
        self._gather()
        return _client._shown(self._shown().collect())  # (Spark has no type for an address: its text)

    def __arrow_c_stream__(self, requested_schema=None):  # (another library takes it as Arrow data: `polars.DataFrame(df)`)
        return self.toArrow().__arrow_c_stream__(requested_schema)

    def _shown(self):
        """The frame as its rows leave it: in a session zone that isn't UTC, each TIMESTAMP column as its wall-clock time
        there (`spark_wall`), as Spark shows and collects them; a timestamp inside a struct, an array or a map is walled in
        that zone too. The step names the zone (`WHERE spark_zoned(TRUE, zone)`), so every cast the node's types make of a
        date or text to a TIMESTAMP in the frame's queries reads in it, as Spark's do (`coalesce`, `CASE`, a UNION's
        column, `IS NOT DISTINCT FROM`: src/sparksql/zones.rs, `Zoned`; 12-07 audit H4)."""
        from . import functions as F
        frame, zone = self._settled(), F._session_zone()
        if zone is None:
            return frame
        fields = list(frame.schema)
        names = [f.name for f in fields]
        if len(set(names)) != len(names):
            return frame  # (a step can't read two columns of one name: the queries' own marks name the zone)
        z = _literal(zone)
        cols = ", ".join(f"spark_wall({_quote(f.name)}, {z}) AS {_quote(f.name)}" if _holds_timestamp(f.type) else _quote(f.name)
                         for f in fields) if any(_holds_timestamp(f.type) for f in fields) else "*"
        return frame._step(lambda r: f"SELECT {cols} FROM {r} WHERE spark_zoned(TRUE, {z})", frame._kept())

    def toPandas(self):
        t = self.toArrow().to_pandas()
        if self._names_shown:  # (two columns of one name, as PySpark's pandas frame keeps them; show() prints these)
            t.columns = list(self._names_shown)
        return t

    def _rows(self, t):
        """An Arrow table's rows as PySpark's."""
        names = self._names_shown or t.column_names
        convert = [_converts(f.type) for f in t.schema]
        columns = [[_py(v, f.type) for v in c] if converts else c for c, f, converts in zip(Answer(table=t).columns(), t.schema, convert)]
        for vals in zip(*columns) if columns else [()] * t.num_rows:
            row = Row(*vals)
            row.__fields__ = list(names)  # (two of one name kept, as PySpark's Row keeps them)
            yield row

    def collect(self):
        return list(self._rows(self.toArrow()))

    def count(self):
        return self._new(self._settled()).select(Column("count(*)", "count")).collect()[0][0]

    def first(self):
        rows = self.limit(1).collect()
        return rows[0] if rows else None

    def head(self, n=None):
        return self.first() if n is None else self.limit(n).collect()

    def take(self, n):
        return self.limit(n).collect()

    def show(self, n=20, truncate=True, vertical=False):
        if vertical:
            print(_vertical(self.limit(n + 1).toArrow(), n, truncate))  # (one row more: it tells whether a footer is due)
            return
        t = self.limit(n).toPandas()
        if truncate:
            t = t.map(lambda v: (str(v)[:17] + "...") if isinstance(v, str) and len(v) > 20 else v)
        print(t.to_string(index=False))

    def explain(self, extended=False):
        print(self._settled().explain())

    def inputFiles(self):
        """The files this DataFrame's rows are read from, sorted: the node's `input_file_name()` over the rows. A frame no file
        feeds (createDataFrame, range) has none: []. Where the node can't say which file a row came from (after an aggregate),
        this refuses, as the node does; a frame read from files does not get a quiet wrong list."""
        frame = self._settled()
        try:
            names = frame._step(lambda r: f"SELECT DISTINCT input_file_name() AS _file FROM {r}").to_arrow().column("_file").to_pylist()
        except _client.PondraError as e:
            if "source dependent" not in str(e):
                raise
            if "file_type=" in frame.explain():  # (the plan reads files: the node refuses the step after them)
                raise NotImplementedError("inputFiles() is answered only for a DataFrame whose rows come straight from files") from None
            return []  # (no file in the plan: createDataFrame, range)
        return sorted(n for n in names if n is not None)

    def _settled(self):
        """The frame, a join made a step of its own (so its answer has every column)."""
        return self._f

    # names others read
    def createOrReplaceTempView(self, name):
        self.spark.con._temp[name.lower()] = self._f

    def createTempView(self, name):
        if name.lower() in self.spark.con._temp:  # (PySpark refuses a view of that name that exists)
            raise errors.AnalysisException(f"Temporary view '{name}' already exists", "42P07")
        self.createOrReplaceTempView(name)

    registerTempTable = createOrReplaceTempView

    def createOrReplaceGlobalTempView(self, name):
        """A view every session on this connection reads as `global_temp.name`, as PySpark's global views are its application's."""
        _global_views(self.spark.con)[name.lower()] = self._f

    def createGlobalTempView(self, name):
        if name.lower() in _global_views(self.spark.con):
            raise errors.AnalysisException(f"[TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view `{name}` because it already exists.", "42P07")
        self.createOrReplaceGlobalTempView(name)

    def cache(self):
        return self  # (the lake and its nodes' SSD tier already keep what is read)

    persist = cache

    def unpersist(self, blocking=False):
        return self

    def repartition(self, *_, **__):
        return self  # (the nodes decide how work is shared)

    coalesce = repartition

    @property
    def write(self):
        return _Writer(self)

    def writeTo(self, table):
        return _WriterV2(self, table)

    @property
    def rdd(self):
        raise NotImplementedError("RDDs: use DataFrame methods, or spark.sql")

    def toLocalIterator(self, prefetchPartitions=False):
        """The rows one at a time, read a batch at a time as they are taken, so an answer larger than memory goes through a program."""
        import pyarrow as pa
        self._gather()
        with self._shown().to_arrow_reader() as batches:
            for batch in batches:
                yield from self._rows(_client._shown(pa.Table.from_batches([batch])))

    def to_view(self, name, **kw):
        """Pondra's own: this DataFrame as a view (materialized=True: kept up to date as rows arrive)."""
        return self._f.to_view(name, **kw)


class _Rows:
    """A subquery frame's rows and parameters (`_subquery`): held by each Column whose SQL names it, so they go with the last one."""

    __slots__ = ("sent", "params", "__weakref__")

    def __init__(self, sent, params):
        self.sent, self.params = sent, params


# A correlated subquery (`Column.outer`, `DataFrame.scalar`, `DataFrame.exists`): an outer reference is a token in the
# subquery's own steps (`__pondra_outer_<n>__`, what `_strip` leaves alone), which `_subquery` marks as ready to bind once the
# frame is a subquery (`__pondra_bind_<n>__`), and the frame around it binds to its own rows (`DataFrame._correlated`).
# `_OUTER[n]` is the reference's alias (None: the query just around it) and its column. A subquery's SQL names its frame in
# a comment, `/*pondra_sub_<n>*/`, so the frame around it sends that frame's rows and parameters with its own (`_carrying`).
# The rows are held by the Columns whose SQL names the subquery (`Column._subs`), and `_SUBS[n]` finds them by number while one does.
_OUTER = {}
_SUBS = weakref.WeakValueDictionary()
_BIND = re.compile(r"__pondra_bind_(\d+)__")
_SUB = re.compile(r"/\*pondra_sub_(\d+)\*/")


def _subquery(frame):
    """`frame` as a subquery's SQL, and its `_Rows`: its outer references ready for the frame around it to bind, its rows named (`_SUBS`)."""
    n = next(_ids)
    rows = _SUBS[n] = _Rows(frame._sent, frame._params)
    return f"/*pondra_sub_{n}*/ " + re.sub(r"__pondra_outer_(\d+)__", r"__pondra_bind_\1__", frame.sql), rows


def _carrying(frame, sql):
    """`frame`, sending the rows and parameters of the subqueries `sql` holds (`_subquery`) with its own."""
    subs = [r for r in (_SUBS.get(int(n)) for n in dict.fromkeys(_SUB.findall(sql))) if r is not None]
    if not subs:
        return frame
    sent = {k: v for r in subs for k, v in r.sent.items()}
    params = {k: v for r in subs for k, v in r.params.items()}
    return frame._with(frame._query, frame._ctes, rel=frame._rel, table=frame._table, order=frame._order,
                       sent={**sent, **frame._sent}, params={**params, **frame._params})


def _strip(sql, alias=None):
    """A column made from `df["x"]`, or from `F.col("o.x")` on `df.alias("o")`, names its DataFrame's
    alias. Outside a join a step's columns are the frame's own, so the alias goes. Only outside
    quotes: text in quotes is data, so 'o.k' and "a.b" keep their dots."""
    names = "|".join([rf"_d{_MARK}\d+", *([re.escape(alias)] if alias else [])])

    def cut(m):
        if m.group(1) is not None:  # a string literal
            return m.group(0)
        if m.group(2) is not None:  # a quoted name: a qualifier only when a dot follows it
            return "" if m.group(3) and re.fullmatch(names, m.group(2)) else m.group(0)
        return ""  # a bare qualifier (the alias or _d<n>) and its dot

    return re.sub(rf"""('(?:[^']|'')*')|"((?:[^"]|"")*)"(\.)?|\b(?:{names})\.""", cut, sql)


_QUALIFIED = re.compile(r'(?:\w+|"(?:[^"]|"")+")\.(?:\w+|"(?:[^"]|"")+")')  # (a table's column: `df_as1.name`, `_d3."a b"`)


def _apart(cs, want):
    """`cs`, the later of two columns of one name each named the next free `name_1`, `name_2`…, as the node names them."""
    taken, seen, out = {n.lower() for n in want}, set(), []
    for c, n in zip(cs, want):
        if n.lower() in seen:
            n = next(f for f in (f"{n}_{k}" for k in itertools.count(1)) if f.lower() not in taken)
            taken.add(n.lower())
            c = Column(c.sql, n)
        seen.add(n.lower())
        out.append(c)
    return out


def _names_of(cs, columns, generated=None):
    """A select's columns' names, as PySpark names them (`columns`: the frame's, for `*`; a generator's from the node,
    `generated`, beside other columns); None where the node gives them (a `t.*`)."""
    out = []
    for c in cs:
        if c.sql == "*":
            out += columns
        elif c.sql.startswith("spark_generator(") and generated and len(cs) > 1:
            out += generated(c)
        elif c.sql.endswith(".*") or c.sql.startswith("spark_generator("):  # (names the node gives)
            return None
        else:
            out.append(c._name)
    return out


def _distinct(cs, columns, generated=None):
    """Columns that must have distinct names (an aggregate's, or a select the node can't name apart): two of one name, which
    PySpark keeps, are refused. Whether two names are the same is found in the text (`_names_of`)."""
    out = _names_of(cs, columns, generated) or []
    dup = sorted({n for n in out if out.count(n) > 1})
    if dup:
        raise NotImplementedError(f"two columns named {', '.join(dup)}: the node keeps one column of each name, and PySpark keeps both; "
                                  "alias one of them so the names differ")


def _key_sql(name, names):
    """A join or drop key given as a name, as SQL: the frame's column it means (whatever its case)."""
    found = _match(name, names) if _SIMPLE.match(name) else None
    return _ident(found) if found is not None else _name_sql(name)


def _flat(xs):
    return [y for x in xs for y in (x if isinstance(x, (list, tuple)) else [x])]


class DataFrameStatFunctions:
    """`df.stat`: the frame's statistics, PySpark's names for its methods."""

    def __init__(self, df):
        self.df = df

    def approxQuantile(self, col, probabilities, relativeError):
        return self.df.approxQuantile(col, probabilities, relativeError)

    def corr(self, col1, col2, method=None):
        return self.df.corr(col1, col2, method)

    def cov(self, col1, col2):
        return self.df.cov(col1, col2)

    def crosstab(self, col1, col2):
        return self.df.crosstab(col1, col2)

    def freqItems(self, cols, support=None):
        return self.df.freqItems(cols, support)

    def sampleBy(self, col, fractions, seed=None):
        return self.df.sampleBy(col, fractions, seed)


_NUMBER = re.compile(r"tinyint|smallint|int|bigint|float|double|decimal\(\d+,\d+\)")


def _stores(have, want):
    """Whether a column of Spark's type `have` is stored as `want` as Spark's ANSI assignment stores it (what `to` follows):
    the same type, a number as any number, a value that isn't an array, a struct or a map as text, a date or a timestamp
    as either."""
    if have in (want, "null") or _NUMBER.fullmatch(have) and _NUMBER.fullmatch(want):
        return True
    if want == "string":
        return not re.match(r"array|struct|map", have)
    return {have, want} <= {"date", "timestamp", "timestamp_ntz"}


def _atomic(ty):
    """Whether an Arrow type is one value (not a list, a struct or a map)."""
    import pyarrow.types as t
    return not (t.is_list(ty) or t.is_large_list(ty) or t.is_struct(ty) or t.is_map(ty))


def _common_type(kinds):
    """The least common type of Spark's types, as transpose needs one: the type they share, the widest number (any
    float a double, a decimal with an integer the decimal's), a timestamp of dates and timestamps; else Spark's error."""
    kinds = [k for k in kinds if k != "null"] or ["string"]
    if len(set(kinds)) == 1:
        return kinds[0]
    if all(_NUMBER.fullmatch(k) for k in kinds):
        if any(k in ("float", "double") for k in kinds):
            return "double"
        if all(not k.startswith("decimal") for k in kinds):
            return max(kinds, key=["tinyint", "smallint", "int", "bigint"].index)
        whole = {"tinyint": (3, 0), "smallint": (5, 0), "int": (10, 0), "bigint": (20, 0)}
        ps = [whole[k] if k in whole else tuple(map(int, re.findall(r"\d+", k))) for k in kinds]
        scale = max(s for _, s in ps)
        return f"decimal({min(38, max(p - s for p, s in ps) + scale)},{scale})"
    if set(kinds) <= {"date", "timestamp"}:
        return "timestamp"
    a, b = kinds[0], next(k for k in kinds if k != kinds[0])
    raise errors.AnalysisException(f'[TRANSPOSE_NO_LEAST_COMMON_TYPE] Transpose requires non-index columns to share a least common type, '
                                   f'but "{a.upper()}" and "{b.upper()}" do not.', "42K09")


def _canonical(sql):
    """A frame's query with the names it gives its columns left out and its steps' names numbered as they come, so two
    frames that compute the same rows the same way read the same (the names of data sent along are kept: each is its own)."""
    sql = re.sub(r'\s+AS\s+"(?:[^"]|"")*"', "", sql)
    steps = {}
    return re.sub(r"\b_\d+\b", lambda m: steps.setdefault(m.group(0), f"_s{len(steps)}"), sql)


def _numeric(ty):
    import pyarrow.types as t
    return t.is_integer(ty) or t.is_floating(ty) or t.is_decimal(ty)


def _disc(sql, p, rel):
    """The value at rank max(1, ceil(p * n)) of a column's n non-NULL values, as PySpark's approximate quantile gives it at
    error 0 (the engine has no discrete percentile). Keeps the column's type."""
    return (f"(SELECT x FROM (SELECT {sql} AS x, row_number() OVER (ORDER BY {sql}) AS rn, count(*) OVER () AS n FROM {rel} "
            f"WHERE {sql} IS NOT NULL) ranked WHERE rn = GREATEST(CEIL({_literal(float(p))} * n), 1))")


def _text(ty):
    import pyarrow.types as t
    return t.is_string(ty) or t.is_large_string(ty) or t.is_string_view(ty)


class _Na:
    def __init__(self, df):
        self.df = df

    def fill(self, value, subset=None):
        cols = [subset] if isinstance(subset, str) else [c for c in (subset or self.df.columns)]
        cols = [_match(c, self.df._names()) or c for c in cols]  # (a name is the frame's column, whatever its case)
        if isinstance(value, dict):
            fills = value
        else:
            import pyarrow.types as t
            kinds = {f.name: f.type for f in self.df._f.schema}
            ok = (lambda ty: t.is_string(ty) or t.is_large_string(ty) or t.is_string_view(ty)) if isinstance(value, str) else \
                 (lambda ty: t.is_boolean(ty)) if isinstance(value, bool) else (lambda ty: t.is_integer(ty) or t.is_floating(ty) or t.is_decimal(ty))
            fills = {c: value for c in cols if c in kinds and ok(kinds[c])}
        if not fills:
            return self.df
        return self.df.withColumns({c: Column(f"coalesce({_quote(c)}, {_literal(v)})", c) for c, v in fills.items()})

    def replace(self, to_replace, value=_NOVALUE, subset=None):
        """PySpark's replace: each value becomes its replacement, in the columns of its type (a number's in the numeric
        ones, a string's in the string ones). A dict maps values to replacements; lists pair up, or one value serves all."""
        df = self.df
        if isinstance(to_replace, dict):
            pairs = list(to_replace.items())
        elif isinstance(to_replace, (list, tuple)):
            if isinstance(value, (list, tuple)):
                if len(value) != len(to_replace):
                    raise ValueError("replace: to_replace and value lists should be of the same length")
                pairs = list(zip(to_replace, value))
            else:
                pairs = [(old, value) for old in to_replace]
        else:
            pairs = [(to_replace, value)]
        if any(new is _NOVALUE for _, new in pairs):
            raise TypeError("replace: value is needed, unless to_replace is a dict")
        cols = [subset] if isinstance(subset, str) else list(subset) if subset else df.columns
        names = [_match(c, df._names()) or c for c in cols]
        kinds = {f.name: f.type for f in df._f.schema}

        def fits(old, ty):
            if isinstance(old, bool):
                import pyarrow.types as t
                return t.is_boolean(ty)
            if isinstance(old, str):
                return _text(ty)
            return _numeric(ty) if old is not None else True

        updates = {}
        for c in names:
            ps = [(old, new) for old, new in pairs if fits(old, kinds[c])]
            if ps:
                whens = " ".join(f"WHEN {_quote(c)} = {_literal(old)} THEN {_literal(new)}" for old, new in ps)
                updates[c] = Column(f"CASE {whens} ELSE {_quote(c)} END", c)
        return df.withColumns(updates) if updates else df

    def drop(self, how="any", thresh=None, subset=None):
        import pyarrow.types as t
        cols = [subset] if isinstance(subset, str) else subset or self.df.columns
        cols = [_match(c, self.df._names()) or c for c in cols]  # (a name is the frame's column, whatever its case)
        kinds = {f.name: f.type for f in self.df._f.schema}
        # (a NaN in a float column is a missing value too, as PySpark counts it)
        nn = [f"{_quote(c)} IS NOT NULL AND NOT isnan({_quote(c)})" if c in kinds and t.is_floating(kinds[c]) else f"{_quote(c)} IS NOT NULL"
              for c in cols]
        cond = " AND ".join(nn) if how == "any" else " OR ".join(nn)
        if thresh is not None:
            cond = " + ".join(f"CASE WHEN {x} THEN 1 ELSE 0 END" for x in nn) + f" >= {int(thresh)}"
        return self.df.filter(Column(f"({cond})", cond))  # (the node's SQL, not Spark's: its names are in double quotes)


def _resql(c, sql):
    """`c` with its SQL written anew, as it is otherwise (its name, an alias's mark)."""
    out = copy.copy(c)
    out.sql = sql
    return out


# The SQL of F.window's and F.session_window's columns (`functions.window`), which groupBy groups by as Spark does.
_TIME_WINDOWS = ("unnest(spark_windows(", "unnest(spark_session_window(")


class GroupedData:
    def __init__(self, df, keys, by=None):
        self.df, self.keys, self.by = df, keys, by  # (by: the GROUP BY's text, for rollup, cube and grouping sets)

    def agg(self, *exprs):
        if len(exprs) == 1 and isinstance(exprs[0], dict):  # ({"amount": "sum"})
            from . import functions as F
            exprs = [getattr(F, {"mean": "avg"}.get(fn, fn))(c) for c, fn in exprs[0].items()]
        cols = [*self.keys, *self.df._bound(_cols(exprs))]
        if any("grouping_id()" in c.sql for c in cols):  # (F.grouping_id(): the bits of every column grouped by)
            bits = f"grouping_id({', '.join(self.df._group_sql(k) for k in self.keys)})"
            cols = [_resql(c, c.sql.replace("grouping_id()", bits)) for c in cols]
        _distinct(cols, self.df._names())
        order = None if self.df._join else self.df._f._kept()  # (after a sort, first and last are in its order)
        if order:
            by = ", ".join(sql for sql, _ in order)
            cols = [Column(c._ordered(by), c._name) if getattr(c, "_ordered", None) else c for c in cols]
        group = f" GROUP BY {self.by}" if self.by else f" GROUP BY {', '.join(self.df._group_sql(k) for k in self.keys)}" if self.keys else ""
        sel = ", ".join((_named(c) if self.df._join else _strip(_named(c), self.df._alias)) for c in cols)
        return self.df._step(sel, tail=group)

    def count(self):
        return self.agg(Column("count(*)", "count"))

    def _each(fn):
        def go(self, *cols):
            from . import functions as F
            names = cols or [f.name for f in self.df._f.schema if str(f.type).startswith(("int", "uint", "float", "double", "decimal"))]
            return self.agg(*[getattr(F, fn)(c) for c in names])
        return go

    sum, avg, min, max = _each("sum"), _each("avg"), _each("min"), _each("max")
    mean = avg

    def pivot(self, pivot_col, values=None):
        """A column for each value of `pivot_col` (those it has now, or the `values` given): `groupBy(…).pivot("c").sum("n")`."""
        if self.by:
            raise NotImplementedError("pivot after rollup, cube or grouping sets: PySpark has it after a groupBy only")
        name = _match(pivot_col, self.df._names()) or pivot_col if isinstance(pivot_col, str) else pivot_col._name
        if values is None:
            values = sorted((r[0] for r in self.df.select(pivot_col).distinct().collect()), key=lambda v: (v is not None, v))
        return _Pivoted(self.df, self.keys, name, pivot_col, list(values))


class _Pivoted(GroupedData):
    """A `groupBy(…).pivot(…)`: the aggregates for each group and value first, then each value's row moved to columns."""

    def __init__(self, df, keys, name, on, values):
        super().__init__(df, keys)
        self.name, self.on, self.values = name, on, values

    def pivot(self, pivot_col, values=None):
        raise errors.AnalysisException("[UNSUPPORTED_FEATURE.REPEATED_PIVOT] pivot after a pivot: one a groupBy")

    def agg(self, *exprs):
        rows = GroupedData(self.df, [*self.keys, *self.df._bound(_cols([self.on]))]).agg(*exprs)
        names = rows.columns
        keys, cells = names[:len(self.keys)], names[len(self.keys) + 1:]
        on = _quote(names[len(self.keys)])

        def shown(v):
            return "null" if v is None else str(v).lower() if isinstance(v, bool) else str(v)
        picked = [f"any_value({_quote(c)}) FILTER (WHERE {on} IS NOT DISTINCT FROM {_literal(v)}) AS {_quote(shown(v) if len(cells) == 1 else f'{shown(v)}_{c}')}"
                  for v in self.values for c in cells]
        group = f" GROUP BY {', '.join(map(_quote, keys))}" if keys else ""
        return rows._new(rows._f._step(lambda r: f"SELECT {', '.join([*map(_quote, keys), *picked])} FROM {r}{group}"))


class _Writer:
    """`df.write`: into the lake's tables (`saveAsTable`, `insertInto`), or into files anywhere
    (`parquet`, `csv`, `json`, `save`: SQL's `COPY … TO`, a folder of files as Spark writes, by
    `partitionBy` in `k=v` folders; `format("delta")` and `format("iceberg")` a table in the folder).
    Modes are Spark's: `error` (the default: a folder holding files is refused), `overwrite`,
    `append`, `ignore`. What Spark would keep and we can't is refused, never replaced (`_replaces`)."""

    OPTIONS = {"parquet": {"compression": "compression"}, "json": {}, "csv": {"header": "header", "sep": "delimiter", "delimiter": "delimiter"}}

    def __init__(self, df):
        self.df, self.how, self.fmt, self.opts, self.parts = df, "error", "parquet", {}, []

    def mode(self, m):
        m = m.lower()
        if m not in ("error", "errorifexists", "overwrite", "append", "ignore"):
            raise ValueError(f"mode {m!r}: error, overwrite, append or ignore")
        self.how = "error" if m == "errorifexists" else m
        return self

    def format(self, f):
        self.fmt = f.lower()
        return self

    def option(self, k, v):
        self.opts[k.lower()] = v
        return self

    def options(self, **kw):
        for k, v in kw.items():
            self.option(k, v)
        return self

    def partitionBy(self, *cols):
        self.parts = [c for cs in cols for c in ([cs] if isinstance(cs, str) else cs)]
        return self

    def _replaces(self, to, parts, instead="say which rows do, with df.writeTo(table).overwrite(F.col('day') == '2026-01-01')"):
        """Whether the write takes the place of what `to` holds. Refused where Spark would keep a part of it: the partitions that get
        no row, when it overwrites by partition (`parts()`: whether `to` has any), and a batch Delta knows it has written."""
        if given := [k for k in ("txnappid", "txnversion") if k in self.opts]:
            raise NotImplementedError(f"df.write.option({given[0]!r}): a batch written again would be added again here. Merge it by a key instead "
                                      "(DeltaTable.forName(spark, name).merge(…))")
        if self.how != "overwrite":
            return False
        key = "spark.sql.sources.partitionOverwriteMode"
        by = str(self.opts.get("partitionoverwritemode", self.df.spark._conf.get(key, "static"))).lower()
        if by not in ("static", "dynamic"):
            raise ValueError(f"{key}={by}: static or dynamic")
        if by == "dynamic" and parts():
            raise NotImplementedError(f"overwrite of {to} by partition ({key}=dynamic) isn't here, and every partition would go: {instead}, "
                                      "or set it to static to replace them all")
        return True

    def saveAsTable(self, name):
        self.df._gather()
        # (by partition only where Delta would: Spark's own tables are made anew by saveAsTable, whatever the setting)
        there = lambda: bool(self.df.spark.catalog._found(name))
        replaces = self._replaces(name, lambda: (self.fmt == "delta" or "partitionoverwritemode" in self.opts) and there() and self._partitioned(name))
        if replaces and self.opts.get("replacewhere") and there():  # (Delta's: the rows it holds for make way, and the rest stay)
            from . import functions as F
            return self.df.writeTo(name).overwrite(F.expr(self.opts["replacewhere"]))
        f, con, parts = _written(self.df._f), self.df.spark.con, list(map(_plainly, self.parts))
        if self.how == "append":
            try:
                return _append(con, f, name, parts)
            except RuntimeError as e:
                if getattr(e, "sqlstate", None) != "42P01":
                    raise
        if self.how == "ignore" and self.df.spark.catalog._found(name):  # (a temporary view of the name is no table)
            return None
        return _create_as(con, self.df._f, name, self.how == "overwrite", parts)  # (a new table: the frame's own types)

    def _partitioned(self, name):
        return bool(self.df.spark.catalog._laid_out(name)[0])

    def insertInto(self, name, overwrite=None):
        """Its rows by place, added, or in place of the table's: as `overwrite` says, and with none given as the mode does."""
        self.df._gather()
        if overwrite is not None:
            self.mode("overwrite" if overwrite else "append")
        replaces = self._replaces(name, lambda: self._partitioned(name))
        if "replacewhere" in self.opts:
            raise NotImplementedError("insertInto with replaceWhere: df.writeTo(table).overwrite(condition) replaces the rows a condition holds for")
        f = self.df.spark.con._settled(_written(self.df._f))
        if not replaces:  # (by place, as PySpark's: saveAsTable's append goes by name)
            return self.df.spark.con._run(f"INSERT INTO {_table_name(name)} {f.sql}", f._params, f._sent)
        # The table kept, its rows replaced by the frame's in one statement, as PySpark's overwrite is: a MERGE that inserts
        # every row of the frame and deletes every row it had. One statement reads the frame as of its start, so a frame
        # that reads the table itself (`spark.table("t").filter(…)`) gives the rows it had (BEGIN; DELETE; INSERT read the
        # emptied table and committed none: 12-01 audit H1), and it is one commit of its own, or a part of the caller's
        # transaction (`with con.transaction():`), whose COMMIT stays the caller's. One that fails leaves the rows.
        # (its columns by place, as insertInto takes them, each named: a MERGE's `*` from its own target names the target's
        # row ids too)
        return _replace_rows(self.df.spark.con, f, name)

    def save(self, path=None, format=None, mode=None, partitionBy=None, **options):
        self.df._gather()
        if format:
            self.format(format)
        if mode:
            self.mode(mode)
        if partitionBy:
            self.partitionBy(partitionBy)
        if path is None:
            raise ValueError("df.write.save(path): where to? (saveAsTable(name) for a table)")
        self.options(**{k: v for k, v in options.items() if v is not None})
        # (a Delta or Iceberg table in a folder may have partitions: it isn't read to ask)
        self._replaces(path, lambda: bool(self.parts) or self.fmt in ("delta", "iceberg"), "write into the partition's own folder (path/day=2026-01-01)")
        self.opts.pop("partitionoverwritemode", None)
        if self.fmt in ("delta", "iceberg"):
            if self.parts or self.opts:
                raise ValueError(f"df.write.format('{self.fmt}').save(path): a table as it is (partitionBy and options: not yet)")
            return self.df._f._table_to(path, self.fmt, self.how)  # (COPY … TO … (FORMAT delta): made, appended to, or replaced)
        known = self.OPTIONS.get(self.fmt)
        if known is None:
            raise ValueError(f"df.write.format('{self.fmt}'): parquet, csv, json, delta or iceberg")
        for k in self.opts:
            if k not in known:
                raise ValueError(f"df.write.option('{k}') isn't taken for {self.fmt}: {', '.join(sorted(known)) or 'none'}")
        given = {known[k]: v for k, v in self.opts.items()}
        if self.fmt == "csv":
            given.setdefault("header", False)  # (Spark's: no header line unless asked)
        given.update({"overwrite": True} if self.how == "overwrite" else {"append": True} if self.how == "append" else {})
        folder = path if path.endswith("/") else path + "/"  # (Spark writes a folder of files)
        cols = ", ".join(_quote(c) for c in self.parts)
        opts = [f"FORMAT {self.fmt}"] + [f"PARTITION_BY ({cols})"] * bool(self.parts) + [f"{k.upper()} {_literal(v)}" for k, v in given.items()]
        f = self.df.spark.con._settled(self.df._f)
        try:
            self.df.spark.con._run(f"COPY ({f.sql}) TO {_literal(folder)} ({', '.join(opts)})", f._params, f._sent)
            return None  # (PySpark's writer answers nothing)
        except RuntimeError as e:
            if self.how == "ignore" and "holds files already" in str(e):
                return None
            raise

    def parquet(self, path, mode=None, partitionBy=None, compression=None):
        return self.format("parquet").save(path, mode=mode, partitionBy=partitionBy, compression=compression)

    def csv(self, path, mode=None, partitionBy=None, sep=None, header=None, **options):
        return self.format("csv").save(path, mode=mode, partitionBy=partitionBy, sep=sep, header=header, **options)

    def json(self, path, mode=None, partitionBy=None, **options):
        return self.format("json").save(path, mode=mode, partitionBy=partitionBy, **options)

    def delta(self, path, mode=None):  # (Delta's own `df.write.delta(path)`, from delta-spark)
        return self.format("delta").save(path, mode=mode)


def _moment(con, t):
    """A time to read or restore a table at, as text: one that names no offset is in the session's time zone."""
    from . import functions as F
    zone = F._session_zone()
    return str(t) if zone is None else con.sql("SELECT CAST(spark_timestamp($t, $z) AS VARCHAR) AS t", t=str(t), z=zone).item()


def _plainly(name):
    """A name as it is, quoted where SQL needs it."""
    return name if re.fullmatch(r"[a-z_][a-z0-9_]*", name) else _quote(name)


def _with(parts, options=None):
    """The `WITH (…)` of a table being made: its options, and what it is partitioned by (as SQL)."""
    given = {**(options or {}), **({"partition_by": ", ".join(parts)} if parts else {})}
    return f" WITH ({', '.join(f'{_plainly(k)} = {_literal(v)}' for k, v in given.items())})" if given else ""


def _create_as(con, f, name, replace=False, parts=(), options=None):
    """A frame's rows as a new table."""
    f = con._settled(f)
    out = con._run(f"CREATE {'OR REPLACE ' * bool(replace)}TABLE {_table_name(name)}{_with(parts, options)} AS {f.sql}", f._params, f._sent)
    _made(con)
    return out


def _as_theirs(con, f, name):
    """A frame with its columns named as the table's are, whatever their case, as PySpark matches them."""
    theirs = con.sql(f"SELECT * FROM {_table_name(name)}").columns  # (the table itself, not a temporary view of its name)
    cased = {c: _match(c, theirs) or c for c in f.columns}
    return f if all(c == t for c, t in cased.items()) else f.rename(cased)


def _append(con, f, name, parts=()):
    """A frame's rows into a table, each column into the table's of its name. (The names are matched first: an INSERT tried
    and refused would end the caller's transaction.)"""
    f = _as_theirs(con, f, name)
    if parts and (has := SparkSession(con).catalog._laid_out(name)[0]) != ", ".join(parts):
        raise errors.AnalysisException(f"append to {name} with partitionBy({', '.join(parts)}): the table is partitioned by {has or 'nothing'}")
    return f.write_table(name, "append")


def _replace_rows(con, f, name, condition=None):
    """A frame's rows in place of the table's, or of those `condition` holds for, in one MERGE: by place, and with a
    condition into the columns of their names."""
    f = con._settled(f)
    cols = list(map(_quote, f.columns))
    into = f" ({', '.join(cols)})" if condition is not None else ""
    return con._run(
        f"MERGE INTO {_table_name(name)} USING (SELECT {', '.join(cols)} FROM ({f.sql}) AS _f) AS _s ON false "
        f"WHEN NOT MATCHED THEN INSERT{into} VALUES ({', '.join('_s.' + c for c in cols)}) WHEN NOT MATCHED BY SOURCE{_when(condition)} THEN DELETE", f._params, f._sent)


class _WriterV2:
    """`df.writeTo(name)`: a table made (`create`), made anew (`replace`, `createOrReplace`), added to by column name
    (`append`), or with the rows a condition holds for replaced (`overwrite`)."""

    def __init__(self, df, name):
        df._gather()
        self.df, self.name, self.parts, self.opts = df, name, [], {}

    def using(self, provider):
        if provider.lower() not in ("delta", "iceberg", "parquet", "pondra"):
            raise ValueError(f"writeTo(…).using({provider!r}): a table of the lake is Pondra's own, which Delta's and Iceberg's readers read too")
        return self

    def tableProperty(self, property, value):
        self.opts[property] = value
        return self

    def option(self, key, value):
        raise ValueError(f"writeTo(…).option({key!r}) isn't taken: a table's options go in tableProperty")

    def options(self, **options):
        for k, v in options.items():
            self.option(k, v)
        return self

    def partitionedBy(self, col, *cols):
        self.parts = [_plainly(_unticked(c)) if isinstance(c, str) else re.sub(r"^(year|month|day|hour)s\(", r"\1(", _as_sql(c)) for c in (col, *cols)]
        return self

    def clusterBy(self, col, *cols):
        self.opts["cluster_by"] = ", ".join(map(_plainly, (col, *cols)))
        return self

    def create(self):
        _create_as(self.df.spark.con, self.df._f, self.name, False, self.parts, self.opts)

    def createOrReplace(self):
        _create_as(self.df.spark.con, self.df._f, self.name, True, self.parts, self.opts)

    def replace(self):
        self.df.spark.catalog._one([t for t in [self.df.spark.catalog._found(self.name)] if t], "TABLE_OR_VIEW", self.name)
        self.createOrReplace()

    def append(self):
        self._rows_only("append")
        _append(self.df.spark.con, _written(self.df._f), self.name)

    def overwrite(self, condition):
        self._rows_only("overwrite")
        con, f = self.df.spark.con, _written(self.df._f)
        f = _as_theirs(con, f, self.name)
        outside = f.filter(f"NOT coalesce({_as_sql(condition)}, false)").limit(1).rows()
        if outside:  # (as Delta refuses them: they would land beside the rows they were meant to replace)
            raise errors.AnalysisException(f"writeTo(…).overwrite({_as_sql(condition)}): a row to write is outside the condition: {outside[0]}")
        _replace_rows(con, f, self.name, condition)

    def overwritePartitions(self):
        raise NotImplementedError("writeTo(…).overwritePartitions(): say which rows go: overwrite(F.col('day') == '2026-01-01')")

    def _rows_only(self, how):
        if self.parts or self.opts:
            raise ValueError(f"writeTo(…).{how}(): partitionedBy, clusterBy and tableProperty are for a table being made")


class DeltaTable:
    """`delta.tables.DeltaTable`: updates, deletes and MERGE of a table, as Delta on Spark writes them."""

    def __init__(self, spark, name, alias=None):
        self.spark, self.name, self._alias = spark, name, alias

    @classmethod
    def forName(cls, spark, name):
        return cls(spark, name)

    @classmethod
    def forPath(cls, spark, path):
        raise NotImplementedError("DeltaTable.forPath: a Pondra table goes by its name (DeltaTable.forName)")

    @classmethod
    def create(cls, spark=None):
        """A table made column by column: `DeltaTable.create(spark).tableName("t").addColumn("id", "BIGINT").execute()`."""
        return DeltaTableBuilder(spark, "CREATE TABLE")

    @classmethod
    def createIfNotExists(cls, spark=None):
        return DeltaTableBuilder(spark, "CREATE TABLE IF NOT EXISTS")

    @classmethod
    def createOrReplace(cls, spark=None):
        return DeltaTableBuilder(spark, "CREATE OR REPLACE TABLE")

    @classmethod
    def replace(cls, spark=None):
        return DeltaTableBuilder(spark, "CREATE OR REPLACE TABLE", there=True)

    def restoreToVersion(self, version):
        return self._restored(version=version)

    def restoreToTimestamp(self, timestamp):
        return self._restored(timestamp=_moment(self.spark.con, timestamp))

    def _restored(self, **to):
        answer = self.spark.con.restore_table(self.name, **to)  # (its counts, as the one-row DataFrame Delta gives)
        return self.spark.createDataFrame([{k: v for k, v in answer.items() if isinstance(v, (int, float, str))}])

    def clone(self, target, isShallow=False, replace=False, properties=None):
        """A new table that starts as a copy of this one (`CREATE TABLE … CLONE`), by name."""
        if properties or replace:
            raise ValueError("DeltaTable.clone(replace=…, properties=…) isn't taken: drop the target first, and set the new table's options with ALTER TABLE … SET")
        self.spark.con.clone_table(target, self.name, shallow=isShallow)
        return DeltaTable(self.spark, target)

    def vacuum(self, retentionHours=None):
        """Nothing to do: the lake removes files that nothing reads by itself, and `VACUUM` says so."""
        if retentionHours is not None:
            raise ValueError("DeltaTable.vacuum(retentionHours) isn't taken: a table's `retention` option says how long its past is kept")
        self.spark.con._run(f"VACUUM {_table_name(self.name)}")
        return self.spark.createDataFrame([], "path string")

    def optimize(self):
        raise NotImplementedError("DeltaTable.optimize: the lake joins small files by itself, in a table's cluster_by order")

    def history(self, limit=None):
        raise NotImplementedError("DeltaTable.history: read the changes themselves, each with its _version: spark.sql('SELECT * FROM changes(t)')")

    def detail(self):
        raise NotImplementedError("DeltaTable.detail: a table's rows and bytes are in spark.sql('SELECT * FROM pondra.tables')")

    def alias(self, name):
        return DeltaTable(self.spark, self.name, name)

    def toDF(self):
        return self.spark.table(self.name)

    def update(self, condition=None, set=None):
        from . import functions as F
        cond = f" WHERE {_as_sql(condition)}" if condition is not None else ""
        return self.spark.con._run(f"UPDATE {self.name} SET {', '.join(f'{_name_sql(k)} = {F._set(_as_sql(v), _name_sql(k))}' for k, v in (set or {}).items())}{cond}")

    def delete(self, condition=None):
        return self.spark.con._run(f"DELETE FROM {self.name}" + (f" WHERE {_as_sql(condition)}" if condition is not None else ""))

    def merge(self, source, condition):
        return _MergeBuilder(self, source, condition)


class DeltaTableBuilder:
    """`DeltaTable.create(spark)`: a new table's name, columns and options, one call each, then `execute()`."""

    def __init__(self, spark, verb, there=False):
        self.spark, self.verb, self.there = spark or SparkSession.getActiveSession(), verb, there
        self.name, self.cols, self.opts, self.parts, self.says = None, [], {}, [], None

    def tableName(self, identifier):
        self.name = identifier
        return self

    def location(self, location):
        raise NotImplementedError("DeltaTable.create(…).location: a lake's table is in the lake; df.write.format('delta').save(path) writes one elsewhere")

    def comment(self, comment):
        self.says = comment
        return self

    def addColumn(self, colName, dataType=None, nullable=True, generatedAlwaysAs=None, generatedByDefaultAs=None, comment=None):
        if generatedAlwaysAs is not None or generatedByDefaultAs is not None:
            raise NotImplementedError("DeltaTable.create(…).addColumn(generatedAlwaysAs=…): make the table in SQL (GENERATED … AS IDENTITY)")
        if not isinstance(colName, str):  # (a StructField)
            colName, dataType, nullable = colName.name, colName.dataType, colName.nullable
        said = f" COMMENT {_literal(comment)}" if comment else ""
        self.cols.append(f"{_quote(colName)} {_type(dataType)}{'' if nullable else ' NOT NULL'}{said}")
        return self

    def addColumns(self, cols):
        if isinstance(cols, str):
            for name, t in zip(*_schema(cols)):
                self.addColumn(name, t)
            return self
        for c in getattr(cols, "fields", cols):
            self.addColumn(c)
        return self

    def partitionedBy(self, *cols):
        self.parts = list(map(_plainly, _flat(cols)))
        return self

    def clusterBy(self, *cols):
        self.opts["cluster_by"] = ", ".join(map(_plainly, _flat(cols)))
        return self

    def property(self, key, value):
        self.opts[key] = value
        return self

    def execute(self):
        if self.name is None or not self.cols:
            raise ValueError("DeltaTable.create(…): give it tableName(…) and addColumn(…) first")
        if self.there:
            self.spark.catalog._one([t for t in [self.spark.catalog._found(self.name)] if t], "TABLE_OR_VIEW", self.name)
        made = self.spark.con._run(f"{self.verb} {_table_name(self.name)} ({', '.join(self.cols)}){_with(self.parts, self.opts)}")
        _made(self.spark.con)
        if self.says and not made.get("exists"):  # (IF NOT EXISTS leaves the one that is there as it is)
            self.spark.con.comment_on("TABLE", self.name, self.says)
        return DeltaTable.forName(self.spark, self.name)


def _written(f):
    """A frame's rows as a write into a table gives them, in the session's zone (UTC's where it is unset): each column marked
    with it (`spark_stored`), so text or a date written into a TIMESTAMP column is wall-clock time there, an offset it names
    kept, as the node reads Spark SQL's INSERT (12-05 audit H3, 12-09 H2)."""
    from . import functions as F
    return f._step(lambda r: f"SELECT {F._stored('COLUMNS(*)')} FROM {r}")


def _as_sql(v):
    return _strip(_bind_text(v.sql, None)) if isinstance(v, Column) else str(v)


class _MergeBuilder:
    def __init__(self, target, source, condition):
        self.t, self.s, self.cond, self.whens = target, source, _as_sql(condition), []

    def _add(self, c):
        self.whens.append(c)
        return self

    def _set(self, d):
        from . import functions as F
        t = self.t._alias or self.t.name.split(".")[-1]  # (the target's column: the source may have one of that name)
        column = lambda k: _name_sql(k) if "." in _name_sql(k) else f"{t}.{_name_sql(k)}"
        return ", ".join(f"{_name_sql(k)} = {F._set(_as_sql(v), column(k))}" for k, v in d.items())

    def whenMatchedUpdate(self, condition=None, set=None):
        return self._add(f"WHEN MATCHED{_when(condition)} THEN UPDATE SET {self._set(set)}")

    def whenMatchedUpdateAll(self, condition=None):
        cols = [c for c in self.t.toDF().columns if c in self.s.columns]
        return self.whenMatchedUpdate(condition, {c: f"{self._sa()}.{_quote(c)}" for c in cols})

    def whenMatchedDelete(self, condition=None):
        return self._add(f"WHEN MATCHED{_when(condition)} THEN DELETE")

    def whenNotMatchedInsert(self, condition=None, values=None):
        from . import functions as F
        return self._add(f"WHEN NOT MATCHED{_when(condition)} THEN INSERT ({', '.join(map(_name_sql, values))}) VALUES ({', '.join(F._stored(_as_sql(v)) for v in values.values())})")

    def whenNotMatchedInsertAll(self, condition=None):
        cols = [c for c in self.t.toDF().columns if c in self.s.columns]
        return self.whenNotMatchedInsert(condition, {c: f"{self._sa()}.{_quote(c)}" for c in cols})

    def whenNotMatchedBySourceUpdate(self, condition=None, set=None):
        return self._add(f"WHEN NOT MATCHED BY SOURCE{_when(condition)} THEN UPDATE SET {self._set(set)}")

    def whenNotMatchedBySourceDelete(self, condition=None):
        return self._add(f"WHEN NOT MATCHED BY SOURCE{_when(condition)} THEN DELETE")

    def _sa(self):
        return self.s._alias if not self.s._alias.startswith("_d") else "source"

    def execute(self):
        src = self.t.spark.con._settled(self.s._f)
        t = self.t._alias or self.t.name.split(".")[-1]
        sql = f"MERGE INTO {self.t.name} AS {t} USING ({src.sql}) AS {self._sa()} ON {self.cond} " + " ".join(self.whens)
        return self.t.spark.con._run(sql, src._params, src._sent)


def _when(c):
    return f" AND {_as_sql(c)}" if c is not None else ""


# Every method of these raises a node's errors as pondra.spark.errors names them (AnalysisException, …).
for _cls in (SparkSession, DataFrame, GroupedData, _Pivoted, _Writer, _WriterV2, _Reader, _Catalog, _Na, DeltaTable, DeltaTableBuilder, _MergeBuilder, UserDefinedFunction):
    errors.surfacing_class(_cls)
