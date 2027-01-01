# The Python and JavaScript clients

The invariants to read before changing frames, names, installs and retries in the clients (`python/pondra/`, `js/`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

81. **A frame puts its sort in every step that keeps order** (`Frame._order`, `_step`, and
   `trailing_order` for SQL given to `con.sql`): DataFusion drops the `ORDER BY` of a CTE or a
   subquery, so `sort().limit(5)` as two CTEs returned rows in scan order (`frames_check.py`'s
   "sort, then limit: the top rows" fails without it). A step that drops a sort column, groups or
   joins ends the sort, as in Polars.
89. **`pip install pondra` alone answers queries** (ADR-024): without pyarrow, rows come as the
   node's JSON with nulls put back as `None`; only tables (`collect()`, pandas, Polars) need it,
   and say so. `try_packages.sh` runs `package_check.py` before installing pyarrow (0.22.0's
   client fails it).
90. **After any install, pondra runs with nothing set up** (ADR-024): `python -m pondra` finds the
   binary wherever pip put it; the installers leave their folder on the user's PATH (and on
   Windows on this terminal's). `try_packages.sh` checks `command -v pondra` in a clean shell,
   and `Get-Command pondra` plus the user's `Path` on CI's Windows (both fail without the PATH step).
94. **A client's names mean what SQL's do, from the connection and from a frame** (ADR-025):
   `view` is a stored query (`CREATE VIEW`) unless `materialized=True` (`CREATE MATERIALIZED
   VIEW`), in Python's `db.view` and `to_view` and JavaScript's `view`; a connection's verb takes
   what the frame's is called on (`db.view(name, frame)` is `frame.to_view(name)`, `db.write_table`
   is `frame.write_table`); a materialized view's options without `materialized` are refused.
   `frames_check.py` section 5 fails with 0.22's client.
126. **Each fallback name is its standard name** (ADR-028): DuckDB's, Polars' and PySpark's names
   map to the same code, never a second one. `harness.py names` compares their answers and runs
   every name in `dataframe-api.md`'s table.
128. **A frame shows itself in a notebook** (`_repr_html_`). In `frame.py`, `all`, `len` and friends
   are Polars' expressions, so Python's own must be reached as `builtins.all`, `builtins.len` and
   so on. `package_check.py` calls the display. `anywhere_check.py` fails on any error a notebook
   shows, because IPython turns a failed display into text and the cell still passes.
215. **A client goes to another node only with what can't apply twice** (`client.py`, `index.js`):
   a call no node ran, a query, an append, or one INSERT/UPDATE/DELETE/MERGE sent with a job. A
   session a node holds (`x-pondra-session: held`) stays there; its loss is 08006.
   `resilience_check.py` clients.
648. **Python's values are made in one place, with no pyarrow** (`columns.py`, `memory.py`; ADR-172): `rows()`, `item()`, `show()`, a cursor's fetches,
   pondra.spark's `collect()` and a function's arguments read an answer's Arrow where it lies, so an install with pyarrow and one without answer alike and a
   first answer waits for no import. A type it doesn't know is pyarrow's to read, never text. `frames_check.py` `values`; `inprocess_check.py` `sql`.
694. **A Spark session opens as PySpark's does, and never keeps or loses a table in silence** (`pondra.spark`'s builder; ADR-225): the builder's
   settings are the session's, no place is a lake in memory and its first table says so, and a warehouse that can't be one is refused.
   `spark_openings.py` holds PySpark's answers; `frames_check.py` runs it with ours.
