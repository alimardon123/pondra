"""PySpark's exception names: `except AnalysisException:` catches what a node says is wrong (a missing table,
a column, a function). Each is a PondraError, chosen by the SQLSTATE's class (client._ERROR_KINDS), with
`getSqlState()` (the code) and `getErrorClass()` (Pondra's name for the kind, not Spark's catalogue).

    from pondra.spark.errors import AnalysisException
    try: spark.table("missing")
    except AnalysisException as e: print(e.getSqlState())   # 42P01
"""
import functools
import inspect
import re

from ..client import PondraError, _error_kind


class _Named(PondraError):
    """A node's error with PySpark's accessors: its SQLSTATE and the kind's name (`ERROR_CLASS`)."""
    ERROR_CLASS = "PONDRA"

    def getSqlState(self):
        return self.sqlstate

    def getErrorClass(self):
        return self.ERROR_CLASS


class AnalysisException(_Named):
    """A name or a statement the node can't resolve: SQLSTATE class 42, but not a syntax error."""
    ERROR_CLASS = "ANALYSIS"


class ParseException(_Named):
    """A statement that doesn't parse (42601)."""
    ERROR_CLASS = "PARSE"


class IllegalArgumentException(_Named):
    """A value out of its range (SQLSTATE class 22: a bad date, a division by zero)."""
    ERROR_CLASS = "ILLEGAL_ARGUMENT"


class PySparkValueError(_Named):
    """A value PySpark's API refuses (no SQLSTATE class maps to it: a node's error never becomes one)."""
    ERROR_CLASS = "PYSPARK_VALUE"


_BY_KIND = {"ProgrammingError": AnalysisException, "DataError": IllegalArgumentException}


# The names `functions` gave SQL for (F.name(…) with no function of that name here): a node that doesn't have one
# of them refuses it by name, since PySpark has it and this shim doesn't (see `functions.__getattr__`).
FALLBACK = set()
_INVALID = re.compile(r"Invalid function '([^']+)'")


def for_node_error(e):
    """The exception for a node's PondraError `e`: a function the shim gave SQL for, refused by name
    (NotImplementedError); else the pondra.spark exception of its SQLSTATE class; `e` itself when there is none."""
    m = _INVALID.search(str(e))
    if e.sqlstate == "42883" and m and m.group(1) in FALLBACK:
        name = m.group(1)
        return NotImplementedError(f"{name}(): pondra.spark has no function {name} here, and the node has none either; "
                                   "write it in SQL (F.expr(…) or spark.sql(…))")
    if e.sqlstate == "42601":
        cls = ParseException
    else:
        cls = _BY_KIND.get(_error_kind(e.sqlstate))
    if cls is None or type(e) is not PondraError:
        return e
    return cls(str(e), e.sqlstate, e.status, e.position)


def surfacing(fn):
    """`fn`, which raises a node's error as the exception of this module that names it."""
    @functools.wraps(fn)
    def inner(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except PondraError as e:
            new = for_node_error(e)
            if new is e:
                raise
            raise new from e
    return inner


def surfacing_class(cls):
    """Each public method of `cls` surfaces its node errors (see `surfacing`)."""
    for name, attr in list(vars(cls).items()):
        if name.startswith("_"):
            continue
        if inspect.isfunction(attr):
            setattr(cls, name, surfacing(attr))
        elif isinstance(attr, property) and attr.fget:
            setattr(cls, name, property(surfacing(attr.fget), attr.fset, attr.fdel, attr.__doc__))
    return cls
