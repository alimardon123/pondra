"""PEP 249 (the Python Database API, version 2.0) over `pondra.connect()`: a connection is a session
of its own on a node, and a cursor runs statements on it. SQLAlchemy (`dialect.py`) and other DB-API
tools use this. It imports only the standard library and `pondra`; rows come from pyarrow when it is
installed, as `Result` gets them, and as the node's typed JSON when it isn't (every column named and typed,
an empty answer's too, and values made Python's by their types).

    from pondra import dbapi
    con = dbapi.connect("http://127.0.0.1:8080", token="…")   # or a folder, or no target: a lake in memory
    cur = con.cursor()
    cur.execute("INSERT INTO t VALUES ($1, $2)", (1, "a"))
    con.commit()
    cur.execute("SELECT * FROM t WHERE id > $1", (0,))
    cur.fetchall()
"""
import datetime
import decimal
import json
import re
import time

from .client import PondraError, _GONE, _code, _has_arrow, _shown, connect as _connect, _error_kind
from .values import pylist

apilevel = "2.0"
threadsafety = 1  # threads may share this module, not a connection
paramstyle = "numeric_dollar"  # $1, $2, …: Postgres's own; POST /sql binds them from {"1": …} (routines::bind)


# ---------------------------------------------------------------- errors (PEP 249's classes)

class Warning(Exception):  # noqa: A001 (PEP 249's name)
    pass


class Error(Exception):
    def __init__(self, message="", sqlstate=None, position=None):
        super().__init__(message)
        self.sqlstate = self.pgcode = sqlstate  # (psycopg's .sqlstate; psycopg2's .pgcode: both kept)
        self.position = position  # (where in the statement it stood, from 1: psycopg's .diag.statement_position)


class InterfaceError(Error):
    pass


class DatabaseError(Error):
    pass


class DataError(DatabaseError):
    pass


class OperationalError(DatabaseError):
    pass


class IntegrityError(DatabaseError):
    pass


class InternalError(DatabaseError):
    pass


class ProgrammingError(DatabaseError):
    pass


class NotSupportedError(DatabaseError):
    pass


# The kinds client._ERROR_KINDS names, as this module's classes; a SQLSTATE class not in it is a plain DatabaseError.
_KIND_CLASS = {"IntegrityError": IntegrityError, "DataError": DataError, "ProgrammingError": ProgrammingError, "NotSupportedError": NotSupportedError,
               "OperationalError": OperationalError}


def _error(e):
    """A client's error as the PEP 249 error of its SQLSTATE class (a network error is an OperationalError)."""
    if isinstance(e, PondraError):
        code = e.sqlstate or ""
        return _KIND_CLASS.get(_error_kind(code), DatabaseError)(str(e), code, e.position)
    return OperationalError(str(e))


# ---------------------------------------------------------------- type objects and constructors

class DBAPIType:
    """PEP 249's type objects: a column's type code equals the one it names (`code == NUMBER`)."""

    def __init__(self, name):
        self.name = name

    def __eq__(self, other):
        return isinstance(other, DBAPIType) and other.name == self.name

    def __hash__(self):
        return hash(self.name)

    def __repr__(self):
        return f"<dbapi type {self.name}>"


STRING, BINARY, NUMBER, DATETIME, ROWID = (DBAPIType(n) for n in ("STRING", "BINARY", "NUMBER", "DATETIME", "ROWID"))


def Date(year, month, day):  # noqa: N802 (PEP 249's names)
    return datetime.date(year, month, day)


def Time(hour, minute, second):  # noqa: N802
    return datetime.time(hour, minute, second)


def Timestamp(*parts):  # noqa: N802
    return datetime.datetime(*parts)


def DateFromTicks(ticks):  # noqa: N802
    t = time.localtime(ticks)
    return Date(t.tm_year, t.tm_mon, t.tm_mday)


def TimeFromTicks(ticks):  # noqa: N802
    t = time.localtime(ticks)
    return Time(t.tm_hour, t.tm_min, t.tm_sec)


def TimestampFromTicks(ticks):  # noqa: N802
    return Timestamp(*time.localtime(ticks)[:6])


def Binary(value):  # noqa: N802
    return bytes(value)


# ---------------------------------------------------------------- values and statements

_BEGIN = {"READ COMMITTED": "BEGIN", "REPEATABLE READ": "BEGIN ISOLATION LEVEL REPEATABLE READ"}  # what Pondra runs
_STARTS, _ENDS = {"begin", "start"}, {"commit", "end", "rollback", "abort"}
_LOST = "lost"  # (`Connection._begun`: the node that held the transaction went with it; see `Connection`)


def _first_word(sql):
    m = re.match(r"\s*([a-z]+)", _code(sql), re.I)
    return m.group(1).lower() if m else ""


def _tidy(table):
    """An Arrow answer as Python reads it: nanoseconds to microseconds (a datetime holds nothing finer, and
    pyarrow would give pandas' Timestamp for them), an address as its text."""
    import pyarrow as pa
    table = _shown(table)
    for i, field in enumerate(table.schema):
        t = field.type
        if pa.types.is_timestamp(t) and t.unit == "ns":
            target = pa.timestamp("us", t.tz)
        elif pa.types.is_time(t) and t.unit == "ns":
            target = pa.time64("us")
        else:
            continue
        table = table.set_column(i, field.with_type(target), table.column(i).cast(target, safe=False))
    return table


def _interval(v):
    """A month-day-nano interval as a timedelta. A month has no fixed length, so an interval with months
    stays as pyarrow gives it (months, days, nanoseconds)."""
    if v is None or v.months:
        return v
    return datetime.timedelta(days=v.days, microseconds=v.nanoseconds // 1000)


def _python_values(column):
    import pyarrow as pa
    if pa.types.is_interval(column.type):
        return [_interval(v) for v in column.to_pylist()]
    return pylist(column)


def _type_code(t):
    """PEP 249's type code for an Arrow type: one of the type objects, or the Arrow type's name for a type
    none of them covers (a list, a struct)."""
    import pyarrow as pa
    kinds = ((STRING, "is_string", "is_large_string", "is_string_view"), (BINARY, "is_binary", "is_large_binary", "is_binary_view"),
             (NUMBER, "is_boolean", "is_integer", "is_floating", "is_decimal"),
             (DATETIME, "is_date", "is_time", "is_timestamp", "is_duration", "is_interval"))
    for code, *names in kinds:
        if any(getattr(pa.types, n, lambda _t: False)(t) for n in names):
            return code
    return str(t)


# Without pyarrow: the node's typed JSON names each column's Arrow type (`Int64`, `Decimal128(10, 2)`,
# `Timestamp(µs, "UTC")`), and gives decimals, integers past 2^53 and an address (INET, 17 bytes in Arrow) as text.
_KINDS = ((STRING, ("Utf8", "LargeUtf8", "FixedSizeBinary(17)")), (BINARY, ("Binary", "LargeBinary", "FixedSizeBinary")),
          (NUMBER, ("Boolean", "Int", "UInt", "Float", "Decimal")), (DATETIME, ("Date", "Time", "Duration", "Interval")))
_FRACTION = re.compile(r"(\.\d{6})\d+")  # (a datetime holds microseconds; Python before 3.11 reads no more digits)


def _code_of(name):
    return next((code for code, starts in _KINDS if name.startswith(starts)), name)


_LIST = re.compile(r"List\((?:non-null )?(.*?)(?:, field: '[^']*')?\)")
_NAMED = re.compile(r'("(?:[^"\\]|\\.)*")(: (?:non-null )?)?')


def _fields(name):
    """A struct's fields and their types, from Arrow's name of it: `Struct("a": Int64, "b": List(Utf8))`."""
    fields, at = {}, name.index("(") + 1
    while field := _NAMED.match(name, at):
        at = end = field.end()
        inside = 0
        while inside or name[end] not in ",)":
            inside += {"(": 1, ")": -1}.get(name[end], 0)
            end = _NAMED.match(name, end).end() if name[end] == '"' else end + 1
        fields[json.loads(field[1])] = name[at:end]
        at = end + 2
    return fields


def _from_text(name):
    """How a typed JSON value of an Arrow type becomes Python's, or None to keep it as it came."""
    if name.endswith("[]") or (inner := _LIST.fullmatch(name)):  # (`Int64[]`, and inside a struct `List(Int64)`)
        item = _from_text(name[:-2] if name.endswith("[]") else inner[1])
        return item and (lambda v: [None if x is None else item(x) for x in v])
    if name.startswith("Struct("):
        of = {k: made for k, t in _fields(name).items() if (made := _from_text(t))}
        return (lambda v: {k: of[k](x) if k in of and x is not None else x for k, x in v.items()}) if of else None
    if name.startswith("Map("):  # (its entries: a struct of a key, which JSON has as text, and a value)
        value = _from_text(list(_fields(_fields(name)["entries"]).values())[1])
        return value and (lambda v: {k: None if x is None else value(x) for k, x in v.items()})
    iso = lambda v: _FRACTION.sub(r"\1", v[:-1] + "+00:00" if v.endswith("Z") else v)
    if name.startswith("Decimal"):
        return decimal.Decimal
    if name in ("Int64", "UInt64"):
        return int  # (text past 2^53, a number otherwise)
    if name.startswith("Date"):
        return lambda v: datetime.date.fromisoformat(v[:10])
    if name.startswith("Timestamp"):
        return lambda v: datetime.datetime.fromisoformat(iso(v))
    if name.startswith("Time"):
        return lambda v: datetime.time.fromisoformat(iso(v))
    return None


def _typed(client, answer):
    """A typed JSON answer as (description, rows): every column, in order, with its type; the rows past the
    first page read from the answer the node keeps (`GET /sql/pages/{id}`)."""
    rows = answer["rows"]
    while len(rows) < answer["total"]:
        if not answer.get("pages"):
            raise OperationalError(f"an answer of {answer['total']} rows is too big for the node to keep in pages: install pyarrow to read it")
        more = json.loads(client._call("GET", f"/sql/pages/{answer['pages']}?from={len(rows)}&rows=100000"))
        if not more["rows"]:
            break
        rows += more["rows"]
    names = [c["type"] for c in answer["columns"]]
    made = [_from_text(n) for n in names]
    rows = [tuple(v if v is None or f is None else f(v) for v, f in zip(r, made)) for r in rows]
    description = [(c["name"], _code_of(c["type"]), None, None, None, None, True) for c in answer["columns"]]
    return description, rows


def _description(schema):
    import pyarrow as pa
    out = []
    for f in schema:
        decimal = pa.types.is_decimal(f.type)
        out.append((f.name, _type_code(f.type), None, None, f.type.precision if decimal else None, f.type.scale if decimal else None, f.nullable))
    return out


_QUOTED = re.compile(r"'(?:[^']|'')*'|\$(\d+)")


def _renumber(text, offset):
    """`text` with each $n moved on by `offset`; a $ inside a string literal is left alone."""
    return _QUOTED.sub(lambda m: m.group(0) if m.group(1) is None else f"${int(m.group(1)) + offset}", text)


def _one_insert(sql):
    """(head, row, tail) of one `INSERT … VALUES (…)` with nothing after it but a RETURNING (and no
    placeholder in the head or the tail), or None. The row is the VALUES' parenthesized group, so a
    batch of rows is the head, the rows' groups side by side, and the tail."""
    text = sql.strip().rstrip(";").strip()
    masked = re.sub(r"'(?:[^']|'')*'", lambda m: "'" + " " * (len(m.group(0)) - 2) + "'", text)  # (same length: positions agree)
    if not re.match(r"(?i)insert\b", masked):
        return None
    found = re.search(r"(?i)\bvalues\s*\(", masked)
    if not found:
        return None
    start, depth, end = found.end() - 1, 0, None
    for i in range(start, len(masked)):
        if masked[i] == "(":
            depth += 1
        elif masked[i] == ")":
            depth -= 1
            if depth == 0:
                end = i
                break
    if end is None:
        return None
    tail = masked[end + 1:].strip()
    tail_ok = not tail or (re.match(r"(?i)returning\b", tail) is not None and "$" not in tail)
    if not tail_ok or "$" in masked[:found.start()]:
        return None
    return text[:found.start()], text[start:end + 1], text[end + 1:]


# ---------------------------------------------------------------- connection and cursor

class Connection:
    """A session on a node. With `autocommit` off (the default), the first statement after a commit or
    rollback is preceded by BEGIN; `commit()` and `rollback()` end the transaction, and send nothing
    when none was begun. With `autocommit` on, each statement goes alone. `isolation_level` is what
    BEGIN starts: READ COMMITTED (the default) or REPEATABLE READ (the dialect sets it). When the node
    that held the transaction goes, it is lost: every statement and commit() raise 25P02 until
    rollback(), which sends nothing and ends it."""

    def __init__(self, client):
        self._client = client
        self.autocommit = False
        self.isolation_level = "READ COMMITTED"
        self._open = True
        self._begun = False

    def cursor(self):
        self._alive()
        return Cursor(self)

    def commit(self):
        self._alive()
        if self._begun:
            self._execute("COMMIT")

    def rollback(self):
        self._alive()
        if self._begun:
            self._execute("ROLLBACK")

    def close(self):
        """Roll back an open transaction, then end the session (and the node `connect()` started, if it
        started one). Closing never raises for the rollback: the connection is gone either way."""
        if not self._open:
            return
        try:
            self.rollback()
        except Error:
            pass
        self._open = False
        self._client.close()

    def __enter__(self):
        return self

    def __exit__(self, kind, *_):
        """As psycopg's: the transaction committed (rolled back after an error), then the connection closed."""
        try:
            if kind is None:
                self.commit()
        finally:
            self.close()

    def _alive(self):
        if not self._open:
            raise InterfaceError("connection is closed")

    def _execute(self, sql, params=None):
        """One statement on this session, with its parameters. A BEGIN goes first when a transaction should
        start (autocommit off, none begun). A BEGIN, COMMIT or ROLLBACK typed by hand counts as the
        transaction's, so the commit() and rollback() that follow it agree with the node."""
        self._alive()
        word = _first_word(sql)
        if self._begun == _LOST:
            if word not in ("rollback", "abort"):
                raise _error(PondraError("the transaction went with the node that held it; rollback() first", "25P02"))
            self._begun = False  # (the node has it no more: nothing to send)
            return {"rows": 0}  # (an outcome, as a write's: what a cursor takes)
        try:
            if word in _ENDS:
                self._begun = False  # (a COMMIT that fails ended the transaction too)
            elif not self.autocommit and not self._begun and word not in _STARTS:
                if self.isolation_level not in _BEGIN:
                    raise NotSupportedError(f"Pondra runs READ COMMITTED and REPEATABLE READ, not {self.isolation_level}")
                self._execute(_BEGIN[self.isolation_level])
            # (catalog=postgres: pg_catalog and information_schema answered as the Postgres port answers them,
            # since a DB-API caller speaks Postgres: SQLAlchemy's inspector, has_table, pandas' to_sql)
            answer = self._client._run(sql, {str(i + 1): v for i, v in enumerate(params or ())}, catalog="postgres",
                                       format=None if _has_arrow() else "typed")
            if isinstance(answer, dict) and {"columns", "rows", "total"} <= answer.keys():  # (rows, not a write's outcome)
                answer = _typed(self._client, answer)
        except (PondraError, OSError) as e:
            if self._begun and getattr(e, "sqlstate", None) == _GONE and self._client._held is None:
                self._begun = _LOST  # (its node went, and the session with it, so the transaction too)
            raise _error(e) from e
        if word in _STARTS:
            self._begun = True
        return answer


class Cursor:
    arraysize = 1

    def __init__(self, con):
        self.connection = con
        self.description = None
        self.rowcount = -1
        self._answer = None  # what the last statement answered: an Arrow table, or JSON rows as a list; None: no result set
        self._pos = 0
        self._open = True

    def execute(self, sql, params=None):
        """Run one statement; the cursor itself comes back, so `cur.execute(…).fetchall()` reads its rows."""
        self._alive()
        self._take(self.connection._execute(sql, _values(params)))
        return self

    def executemany(self, sql, seq):
        """A single `INSERT … VALUES (…)` with parameters goes as one statement carrying every row, so it is
        one commit; any other statement is run once per row."""
        self._alive()
        batch = [_values(p) for p in seq]
        if not batch:
            self._take({"rows": 0})
            return
        width = len(batch[0])
        one = _one_insert(sql)
        if one and all(len(p) == width for p in batch):
            head, row, tail = one
            text = head + "VALUES " + ", ".join(_renumber(row, i * width) for i in range(len(batch))) + tail
            self.execute(text, [v for p in batch for v in p])
            return
        total = 0
        for p in batch:
            self.execute(sql, p)
            total += max(self.rowcount, 0)
        self.rowcount = total

    def fetchone(self):
        rows = self._next(1)
        return rows[0] if rows else None

    def fetchmany(self, size=None):
        return self._next(self.arraysize if size is None else size)

    def fetchall(self):
        return self._next(self._size())

    def setinputsizes(self, sizes):
        pass

    def setoutputsize(self, size, column=None):
        pass

    def close(self):
        self._open = False
        self._answer, self.description = None, None

    def __iter__(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __next__(self):
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def _alive(self):
        if not self._open:
            raise InterfaceError("cursor is closed")
        self.connection._alive()

    def _take(self, answer):
        """Keep an answer: its rows to fetch, or for an outcome (a write's, DDL's) its row count."""
        self._pos, self._answer = 0, None
        if isinstance(answer, dict):
            self.description, self.rowcount = None, answer.get("rows", -1)
            return
        if isinstance(answer, tuple):  # (no pyarrow: the typed JSON's columns and rows, as tuples)
            self.description, self._answer = answer
        else:  # (Arrow came back, so pyarrow is here)
            table = _tidy(answer.to_arrow())
            self._answer = table
            self.description = _description(table.schema)
        self.rowcount = len(self._answer)

    def _size(self):
        if self._answer is None:
            raise ProgrammingError("the last statement returned no rows: there is nothing to fetch")
        return len(self._answer)

    def _next(self, n):
        """Up to `n` more rows of the answer, as tuples, from where the last fetch stopped."""
        self._alive()
        size = self._size()
        if isinstance(self._answer, list):
            rows = self._answer[self._pos:self._pos + n]
        else:
            part = self._answer.slice(self._pos, min(n, size - self._pos))
            columns = [_python_values(c) for c in part.columns]
            rows = list(zip(*columns)) if columns else [()] * part.num_rows
        self._pos += len(rows)
        return rows


def _values(params):
    """A statement's parameters as a list: a sequence, positional ($1 is the first). A dict is refused."""
    if params is None:
        return []
    if isinstance(params, dict):
        raise ProgrammingError("Pondra's parameters are a sequence: $1 is the first value (not a dict)")
    return list(params)


def connect(target=None, token=None, **options):
    """PEP 249's connect: `pondra.connect(target, token, **options)` as a connection. `target` is a folder,
    a bucket's URL, a node's `http://` or `https://` URL (with `token=`, or `user=` and `password=`), or
    none for a lake in this process's memory. `options` are `pondra.connect`'s."""
    # A DB-API user gets no printed notices: a procedure's notices come back on the cursor's side, not on stdout.
    # (Set on the client, not passed: for a lake in this process `options` are the node's settings.)
    echo = options.pop("echo", False)
    client = _connect(target, token, **options)
    client.echo = echo
    return Connection(client)
