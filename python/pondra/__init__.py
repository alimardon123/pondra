"""Pondra from Python: SQL and frames over a lake, into pandas / Polars / Arrow; exactly-once
appends, change feeds and key lookups; functions and procedures in SQL or Python. Pure Python over
a node's HTTP API; pyarrow for results. `pip install pondra` also installs the `pondra` binary.

    import pondra
    from pondra import col

    con = pondra.connect()                                      # a lake in memory, in this process; or
    con = pondra.connect("lake")                                # ./lake (or s3://bucket/prefix), its node in this process; or
    con = pondra.connect("http://127.0.0.1:8080", token=None)   # a node running somewhere
    con.sql("CREATE TABLE events (user VARCHAR, amount BIGINT)")
    con.append("events", [{"user": "ann", "amount": 5}])      # or a pandas / Polars / Arrow table
    top = con.table("events").group_by("user").agg(col("amount").sum()).sort("amount", descending=True)
    top.to_pandas()                                             # one SQL statement runs (top.sql)
    con.sql("SELECT * FROM top WHERE amount > $min", min=3).to_polars()   # SQL reads Python names
    for row in con.watch("events"): ...                         # new rows as they commit
    for rows in con.live("SELECT user, sum(amount) FROM events GROUP BY user"): ...   # an answer, kept current
    con.read_parquet("s3://bucket/2026/*.parquet").write_delta("out/events")      # read_* / write_* (scan_*, sink_* too)

    @con.function                                               # a Python function for SQL and frames
    def slug(title: str) -> str: ...
    @con.procedure                                              # a procedure, run on the node as its caller
    def nightly(day: date): pondra.sql("INSERT INTO daily SELECT … WHERE ts::DATE = $day", day=day)
    pondra.sql("SELECT slug(title) FROM posts")                 # the newest connection (in a procedure: its caller's)

`pondra.spark` has PySpark's names for the same frames; `%load_ext pondra` gives notebooks `%%sql`.
Also over the Postgres protocol (`pondra serve --pg 0.0.0.0:5432`) with psycopg, SQLAlchemy, etc.
"""
from .client import Pondra, PondraError, Result, Run, binary, connect, current, local
from .inprocess import open  # noqa: A004 (connect() before 0.34, until 1.0; out of __all__, with the builtins' names)
from .frame import Expr, Frame, GroupBy, coalesce, col, concat, concat_str, fn, lit, measure, sql_expr, when
from .frame import all, count, first, last, len, max, mean, median, min, n_unique, sum  # noqa: A004 (Polars' names)

__version__ = "0.34.0"
# all, len, max, min, open and sum stay out of __all__: a star import would shadow Python's own (pondra.sum and pondra.open still work).
__all__ = ["connect", "current", "sql", "table", "read_parquet", "read_csv", "read_json", "read_delta", "read_iceberg", "call", "run", "plan", "apply", "secret", "parameters", "fn", "Pondra", "PondraError", "Result", "Run", "Frame", "Expr", "GroupBy", "col", "lit", "measure", "when",
           "sql_expr", "coalesce", "concat", "concat_str",
           "count", "first", "last", "mean", "median", "n_unique"]


def sql(query, job=None, **names):
    """SQL on the current connection (`current()`: in a procedure, its caller's; elsewhere the newest
    made), as `duckdb.sql` runs on DuckDB's: code moves between a notebook and a procedure as it is."""
    import sys
    return current()._sql(query, job, names, sys._getframe(1))


def table(name):
    """A table of the current connection's lake, as a frame."""
    return current().table(name)


def read_parquet(source, **options):
    """Parquet files as a frame, on the current connection (`Pondra.read_parquet`)."""
    return current().read_parquet(source, **options)


def read_csv(source, **options):
    """CSV files as a frame, on the current connection (`Pondra.read_csv`)."""
    return current().read_csv(source, **options)


def read_json(source, **options):
    """JSON lines as a frame, on the current connection (`Pondra.read_json`)."""
    return current().read_json(source, **options)


def read_delta(source, **options):
    """A Delta table as a frame, on the current connection (`Pondra.read_delta`)."""
    return current().read_delta(source, **options)


def read_iceberg(source, **options):
    """An Iceberg table as a frame, on the current connection (`Pondra.read_iceberg`)."""
    return current().read_iceberg(source, **options)


scan_parquet, scan_csv, scan_delta, scan_iceberg = read_parquet, read_csv, read_delta, read_iceberg  # (Polars' names)
scan_ndjson = read_ndjson = read_json


def call(name, *args, **kwargs):
    """A procedure, called on the current connection (`Pondra.call`)."""
    return current().call(name, *args, **kwargs)


def run(file, **params):
    """A file run on the current connection (`Pondra.run`): in a file the lake runs, another of
    its files, with these parameters."""
    return current().run(file, **params)


def plan(folder, **options):
    """A project folder's plan, on the current connection (`Pondra.plan`)."""
    return current().plan(folder, **options)


def apply(folder, **options):
    """A project folder applied, on the current connection (`Pondra.apply`)."""
    return current().apply(folder, **options)


def secret(name):
    """A secret's values, in a procedure (`Pondra.secret`)."""
    return current().secret(name)


def parameters(file):
    """A SQL file's parameters, on the current connection (`Pondra.parameters`)."""
    return current().parameters(file)


def __getattr__(name):
    if name == "vars":  # (`pondra.vars.day`: the current connection's SQL variables, `$day`; in a file run, the run's)
        return current().vars
    raise AttributeError(f"module 'pondra' has no attribute {name!r}")


def load_ipython_extension(ipython):
    """`%load_ext pondra`: `%%sql` cells and `%sql` lines (see `magic.py`)."""
    from .magic import register
    register(ipython)
