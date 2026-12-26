# python/: the Python client

```
python/   the Python client (pure Python, HTTP + Arrow; `local()` starts a node): `client.py`, frames
          (`frame.py`, Polars' names), `statements.py` (a method a statement, from `tools/statement_verbs.json`), `spark/` (PySpark's names), `worker.py` (a node's warm
          Python worker: functions' batches and procedures' calls, ADR-027), `plpy.py` (PL/Python's
          `plpy`), `magic.py` (`%%sql`), `__main__.py` (`python -m pondra`, and `--add-to-path`),
          `inprocess.py` (`pondra.open()` over the library), `dbapi.py` (PEP 249 over `connect()`),
          `dialect.py` (SQLAlchemy's dialects and Alembic's), `dbt-pondra/` (dbt's adapter), `columns.py` and `memory.py` (Arrow's columns as Python's values, with no pyarrow: ADR-172)
```

## Invariants

- `docs/agents/invariants/python-and-js.md` (8): frames, names, installs and retries in the clients (`python/pondra/`, `js/`)
