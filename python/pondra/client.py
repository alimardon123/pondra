"""The client: `connect()` to a node over HTTP, or to a lake, its node in this process (`inprocess.py`) or
beside it (`_child`). Queries become frames (`frame.py`); writes, scripts and procedures run at once."""
import atexit
import collections
import contextlib
import datetime
import decimal
import io
import itertools
import json
import math
import os
import re
import struct
import sys
import threading
import time
import uuid
import warnings
import weakref

from .columns import Answer
from .frame import _AS_IS, Frame, _installed, _is_span, _literal, _plain, _quote, _shown, inner, sql_type, trailing_order
from .statements import Statements

_names = itertools.count(1)
_last = None  # the newest connection (what `%%sql` cells and `pondra.sql` use)
_current = None  # inside a routine: the connection lent its caller (the worker sets it for each call)
_inside = None  # "function" while a worker runs a function: it has no connection


def current():
    """The connection `pondra.sql`, `pondra.table`, `pondra.call` and `pondra.secret` use: inside a
    procedure, the one lent its caller (their rights, for as long as it runs); elsewhere, the
    newest one made (`connect`, `local`), as `duckdb.sql` uses DuckDB's default connection."""
    if _inside == "function":
        raise RuntimeError("a function has no connection to the lake (a query may run it over millions of rows on every node): read the rows as its arguments, or do it in a procedure")
    if (_current or _last) is None:
        raise RuntimeError("no connection yet: pondra.connect(…) first")
    return _current or _last


def _saved_login(url):
    """The token `pondra login` kept for the server `url` is on: the longest saved server that `url` equals
    or starts with and then `/` (as the command line's `project::saved` picks it). None: no file, or none for it."""
    try:
        home = os.environ.get("PONDRA_HOME") or os.path.join(os.path.expanduser("~"), ".pondra")
        with open(os.path.join(home, "login.json")) as f:
            saved = json.load(f)
    except (OSError, ValueError):
        return None
    hits = [(server, token) for server, token in saved.items() if url == server or url.startswith(server + "/")] if isinstance(saved, dict) else []
    return max(hits, key=lambda hit: len(hit[0]))[1] if hits else None


def _json_rows(out):
    """The node's JSON rows (it leaves out nulls: they come back as None)."""
    rows = json.loads(out)
    if not isinstance(rows, list):
        return []  # (an outcome, not rows)
    keys = list(dict.fromkeys(k for r in rows for k in r))
    return [{k: r.get(k) for k in keys} for r in rows]



def _cell_condition(column, value):
    """One cell's condition as SQL: `"region" = 'north'`, `"day" IS NULL`; a column's name always quoted, so a word SQL
    keeps (`order`) is a column too, as the node's MCP door writes it (12-02 audit L8)."""
    name = '"' + column.replace('"', '""') + '"'
    value = _plain(value)  # (pandas' NA and NaT are None too)
    return f"{name} IS NULL" if value is None else f"{name} = {_literal(value)}"


class PondraError(RuntimeError):
    """An error from a node: its words, and `sqlstate`, Postgres's code for it (`23514` a CHECK,
    `42P01` no such table, `40001` a conflict worth trying again…; `XX000` anything else).
    `position` is where in the statement it stood, in characters from 1 as Postgres counts
    them (`x-pondra-position`), or None where the node doesn't say."""

    def __init__(self, message, sqlstate=None, status=None, position=None):
        super().__init__(message)
        self.sqlstate, self.status, self.position = sqlstate or "XX000", status, position


# A node's SQLSTATE class names the kind of error a client raises: dbapi.py's PEP 249 classes and
# pondra.spark's exceptions (spark/errors.py) both read this one map. A class not in it stays a PondraError.
_ERROR_KINDS = {"23": "IntegrityError", "22": "DataError", "42": "ProgrammingError", "3F": "ProgrammingError", "0A": "NotSupportedError",
               "40": "OperationalError", "53": "OperationalError", "55": "OperationalError", "57": "OperationalError", "08": "OperationalError",
               "HV": "OperationalError"}


def _error_kind(sqlstate):
    """The kind of error a SQLSTATE is (`ProgrammingError` for `42P01`), or None for one the map doesn't have."""
    return _ERROR_KINDS.get((sqlstate or "")[:2])


def _answer(out):
    """An answer's rows (`columns.Answer`): a stream's bytes, or as the node in this process gave them."""
    return Answer(out) if isinstance(out, bytes) else out


class _Rows:
    """A request's body with tables of its own, as the node in this process takes it (`inprocess.opener`): its JSON, and the
    tables as they lie in memory."""

    def __init__(self, head, tables):
        self.head, self.tables = head, tables


class Result:
    """Rows a statement returned at once (a script's last query, a procedure's answer)."""

    def __init__(self, answer):
        self._answer = answer  # (a `columns.Answer`)

    def to_arrow(self):
        _installed("pyarrow", "to_arrow()")
        return self._answer.table()

    collect = to_arrow

    def __arrow_c_stream__(self, requested_schema=None):
        return self.to_arrow().__arrow_c_stream__(requested_schema)

    def to_pandas(self):
        _installed("pandas", "to_pandas()")
        return _shown(self.to_arrow()).to_pandas()

    def to_polars(self):
        return _installed("polars", "to_polars()").from_arrow(_shown(self.to_arrow()))

    def rows(self):
        """Its rows, as dicts."""
        return self._answer.dicts()

    def show(self, n=20):
        """Its first `n` rows, as a text table (as a frame's `show`)."""
        names = self._answer.names
        lines = [names] + [["" if v is None else str(v) for v in row] for row in itertools.islice(self._answer.tuples(), n)]
        widths = [max(len(line[i]) for line in lines) for i in range(len(names))]
        rule = "+" + "".join("-" * (w + 2) + "+" for w in widths)
        drawn = ["|" + "".join(f" {v.ljust(w)} |" for v, w in zip(line, widths)) for line in lines]
        print("\n".join([rule, drawn[0], rule, *drawn[1:], *([rule] if drawn[1:] else [])]) if names else "(no rows)")

    def __repr__(self):
        import importlib.util
        return repr(self.to_arrow() if importlib.util.find_spec("pyarrow") else self.rows())


# A node answered that it ran nothing, or that it couldn't reach the bucket or another node: a
# request that may be sent again goes to the next node. (57P01 admin_shutdown, 57P03
# cannot_connect_now, 58030 io_error, 08xxx connection_exception)
_TRY_AGAIN = {"57P01", "57P03", "58030", "08000", "08001", "08003", "08006"}
_GONE = "08006"  # (connection_failure: the node holding the session went)


def _says_held(headers):
    """Whether an answer says its node holds the connection's session (`x-pondra-session: held`)."""
    return headers is not None and headers.get("x-pondra-session") == "held"


class _Refused(Exception):
    """A node's answer of 400 or more, as `_call` reads it: its status, headers and body. `_Kept` and the node in
    this process (`inprocess.opener`) raise it; urllib's own HTTPError becomes one in `_send`."""

    def __init__(self, code, headers, body):
        super().__init__(code)
        self.code, self.headers, self.body = code, headers, body


_LAST_WORDS = b"\nx-pondra-error: "


def _late(end, headers):
    """A node sent an answer's first rows, and then its query failed: the last line of the body says why (`last_words` in src/server.rs, where
    the answer's `x-pondra-late-error` says that it may). It as the refusal it would have been before them, or None where `end`, the body's
    last bytes, isn't such a line."""
    at = end.rfind(_LAST_WORDS, max(0, len(end) - 65536)) if end[-2:] == b"}\n" and headers.get("x-pondra-late-error") else -1
    if at < 0:
        return None
    said = json.loads(end[at + len(_LAST_WORDS):])
    return _Refused(said["status"], {**{k.lower(): v for k, v in headers.items()}, "x-pondra-sqlstate": said["sqlstate"]}, said["error"].encode())


class _Request:
    """A request as `_call` makes it: what `_Kept` and the node in this process read of urllib's Request (urllib's
    opener gets its own copy, `_send`), so a connection to the node in this process imports no HTTP client."""

    def __init__(self, full_url, data=None, headers=None, method="GET"):
        self.full_url, self.data, self.method = full_url, data, method
        self.headers = {name.capitalize(): value for name, value in (headers or {}).items()}  # (as urllib's Request names them)

    def get_method(self):
        return self.method

    def header_items(self):
        return list(self.headers.items())

    def has_header(self, name):
        return name.capitalize() in self.headers


def _error_of(refused):
    """The error a refusal is to the caller: its words, code, status and place in the statement."""
    said = refused.headers.get if refused.headers else lambda _: None
    at = said("x-pondra-position")
    return PondraError(f"{refused.code}: {refused.body.decode(errors='replace')}", said("x-pondra-sqlstate"), refused.code, int(at) if at and at.isdigit() else None)


class _Kept:
    """Requests over one connection per node and thread, kept open for the next: urllib opens and
    closes one for every request, which cost a quarter of a millisecond each and left a socket
    waiting to close. Used where no proxy is in the way; an answer read as it streams still gets a
    connection of its own (`_call`)."""

    def __init__(self, context=None):
        self.context, self.local = context, threading.local()

    def __call__(self, req, timeout=None):
        import http.client, select, urllib.error, urllib.parse  # (only a request over HTTP gets here)
        u = urllib.parse.urlsplit(req.full_url)
        if getattr(self.local, "pid", None) != os.getpid():  # (a forked process opens its own)
            self.local.pid, self.local.kept = os.getpid(), {}
        kept = self.local.kept
        c = kept.pop((u.scheme, u.netloc), None)
        if c is not None and c.sock is not None and select.select([c.sock], [], [], 0)[0]:
            c.close()  # (the node closed it while it waited: nothing was sent on it)
            c = None
        if c is None:
            c = (http.client.HTTPSConnection(u.hostname, u.port, context=self.context) if u.scheme == "https"
                 else http.client.HTTPConnection(u.hostname, u.port))
        c.timeout = timeout
        if c.sock is not None:
            c.sock.settimeout(timeout)
        headers = dict(req.header_items())
        if req.data is not None and not req.has_header("Content-type"):
            headers["Content-Type"] = "application/x-www-form-urlencoded"  # (what urllib sends)
        try:
            c.request(req.get_method(), u.path + (f"?{u.query}" if u.query else ""), body=req.data, headers=headers)
            r = c.getresponse()
            body = r.read()
        except (OSError, http.client.HTTPException) as e:
            c.close()
            raise urllib.error.URLError(e) from e
        if r.will_close:
            c.close()
        else:
            kept[(u.scheme, u.netloc)] = c
        if r.status >= 400:
            raise _Refused(r.status, r.headers, body)
        return _Read(body, r.headers)


def _whole(r):
    """An answer's body, all of it; the refusal its last line says where it failed late."""
    body = r.read()
    if isinstance(body, bytes) and (why := _late(body, r.headers)):
        raise why
    return body


class _Taken(io.RawIOBase):
    """An Arrow answer's body, read as it comes, or the error its last line says."""

    def __init__(self, r):
        self._r, self._ends, self._held = r, collections.deque(), 0  # (its last pieces, 64 KB of them at least)

    def readable(self):
        return True

    def read(self, n=-1):
        if self._r.cut:  # (by the connection's `close`)
            raise ValueError("the answer was closed before its end")
        got = self._r.read() if n is None or n < 0 else self._r.read(n)
        self._ends.append(got)
        self._held += len(got)
        while self._held - len(self._ends[0]) >= 65536:
            self._held -= len(self._ends.popleft())
        if len(got) != n and (why := _late(b"".join(self._ends), self._r.headers)):  # (less than was asked: the body's end)
            raise _error_of(why)
        return got

    def close(self):
        self._r.close()
        super().close()


def _cut(r):
    """End an answer over HTTP that is still read as it comes, and its work on the node. Its socket is shut and no more: another thread may
    be waiting for its next piece, and closes it itself once that says its end. A fork's child leaves its parent's answers be."""
    if r.pid != os.getpid():
        return
    import socket  # (loaded already, by the connection)
    r.cut = True
    try:
        s = socket.socket(fileno=r.fileno())
        try:
            s.shutdown(socket.SHUT_RDWR)
        finally:
            s.detach()
    except (OSError, ValueError, AttributeError):
        pass  # (it has ended)


class _Read:
    """An answer read whole: what `_call` asks of urllib's."""

    def __init__(self, body, headers):
        self.body, self.headers = body, headers

    def read(self):
        return self.body


def _project_files(folder):
    """A project folder's files, as the command line reads them (`files` in src/project.rs): pondra.toml, the `.sql`
    files under objects/ at any depth, and those at the top of migrations/, seeds/ and tests/. Dot names are skipped."""
    toml = os.path.join(folder, "pondra.toml")
    if not os.path.exists(toml):
        raise ValueError(f"{folder} holds no pondra.toml: pondra init starts a project, pondra export writes one from a database")

    def read(path):
        with open(path, encoding="utf-8") as f:
            return f.read()

    out = {"pondra.toml": read(toml)}

    def walk(at, rel, deep):
        try:
            names = sorted(os.listdir(at))
        except OSError:
            return  # (no such folder: nothing in it)
        for name in names:
            if name.startswith("."):
                continue
            path = os.path.join(at, name)
            if os.path.isdir(path):
                if deep:
                    walk(path, f"{rel}/{name}", deep)
            elif name.endswith(".sql"):
                out[f"{rel}/{name}"] = read(path)

    for sub, deep in (("objects", True), ("migrations", False), ("seeds", False), ("tests", False)):
        walk(os.path.join(folder, sub), sub, deep)
    return out


def _secrets_read(toml, env):
    """`_secrets`'s table where Python has no tomllib (before 3.11): under its own header, or in its section as
    `secrets = { a = "…" }` or `secrets.a = "…"`, as TOML writes one."""
    lines = [line.split("#", 1)[0].strip() for line in toml.splitlines()]
    header = lambda line: re.sub(r"""[\s"'\[\]]""", "", line)
    declared = {header(line).split(".")[1] for line in lines if line.startswith("[") and header(line).startswith("env.")}
    own = f"env.{env}" if env in declared else ("branch" if env != "prod" else None)
    table, section = {}, ""
    for line in lines:
        if line.startswith("["):
            section = header(line)
        inline = re.fullmatch(r"secrets\s*(?:=\s*\{(.*)\}|\.\s*(.*))", line) if section == own else None
        pairs = line if section == f"{own}.secrets" else (inline and (inline.group(1) or inline.group(2))) or ""
        table.update(re.findall(r'([\w-]+)"?\s*=\s*"([^"]*)"', pairs))
    return table


def _secrets(toml, env):
    """The `secrets` of the environment `env` is sent as: its own `[env.NAME.secrets]`, or `[branch.secrets]` for a branch
    (a name pondra.toml declares no environment for; prod is never one). Each name's value is read from the environment
    variable its `"env:VARIABLE"` names; sent with the files, never kept. A value that isn't `env:…`, or a variable that
    isn't set, is an error. No environment, no secrets."""
    if not env:
        return {}
    if sys.version_info >= (3, 11):
        import tomllib
        doc = tomllib.loads(toml)
        envs = doc.get("env", {})
        section = envs[env] if env in envs else (doc.get("branch", {}) if env != "prod" else {})
        table = section.get("secrets", {})
    else:
        table = _secrets_read(toml, env)
    out = {}
    for name, source in table.items():
        if not str(source).startswith("env:"):
            raise ValueError(f'secrets: {name} = "env:VARIABLE": its value comes from this machine\'s environment')
        var = str(source)[len("env:"):]
        if var not in os.environ:
            raise ValueError(f"secret {name}: set {var}")
        out[name] = os.environ[var]
    return out


def _commit(folder):
    """The commit an apply is of, as git's full id (the record keeps it whole): `-dirty` when files changed since. None
    where the folder isn't in git (or git isn't installed)."""
    import subprocess

    def git(*args):
        try:
            r = subprocess.run(["git", "-C", folder, *args], capture_output=True, text=True)
        except OSError:
            return None
        return r.stdout.strip() if r.returncode == 0 and r.stdout.strip() else None

    head = git("rev-parse", "HEAD")
    return head and (f"{head}-dirty" if git("status", "--porcelain") else head)


class Pondra(Statements):
    _inproc = None  # (what sends its requests to a node in this process, `inprocess.opener`; none: they go over HTTP)
    _in_transaction = False  # (inside `with con.transaction():`)
    position = None  # where a subscription resumes (None: no mark yet)
    _unkept = False  # (a Spark session on a lake in memory nobody asked for: its first table says so, `spark._made`)

    def __init__(self, url="http://127.0.0.1:8080", token=None, producer=None, timeout=300, headers=None, job=None, echo=True, user=None, password=None, ca=None, retry_secs=60):
        """`url`: a node, or several (a list, or separated by commas): any of a cluster's nodes
        answers, and a node that goes away or turns work away (stopping, or a leader cut off from
        its bucket) hands the work to the next, for up to `retry_secs` (a request it may have run
        goes again only if that can't apply it twice: a query, an `append`, a single INSERT,
        UPDATE, DELETE or MERGE, sent with a job). While a node holds this connection's session —
        a transaction, temporary tables, settings, variables — every request goes to it alone, and
        says so (`x-pondra-held`): a node that no longer holds it refuses with 08006, and the session
        is lost there, so the next statement opens a new one (its transaction may have gone)."""
        global _last
        urls = [u.strip().rstrip("/") for u in (url.split(",") if isinstance(url, str) else url) if u.strip()]
        if not (token or user or password):  # (signed in with `pondra login`: its token for this server, if it kept one)
            token = next((t for t in map(_saved_login, urls) if t), None)
        self.urls, self.url, self.token, self.timeout, self.retry_secs = urls, urls[0], token, timeout, retry_secs
        self._held = None  # the node holding this connection's session, while one does (`x-pondra-session: held`)
        self._reached = False  # (a node has answered: one that is gone now is waited for, not before)
        # (a user signs in with its name and password, or its token as the password: HTTP Basic)
        self._basic = None
        if user:
            import base64
            self._basic = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()
        self.notices, self.echo = [], echo  # what the last statement's procedures printed; printed here too, unless echo=False
        self.producer = producer or f"py-{uuid.uuid4().hex[:12]}"  # exactly-once: one name, increasing seq, one append at a time (`_own`)
        self.seq, self._auto = 0, itertools.count(1)
        self._names = (os.getpid(), self.producer, itertools.count(1), [])
        self.session = uuid.uuid4().hex  # (this connection's temporary tables and views: the node's, until close())
        self._headers, self._job, self._jobs, self._temp = dict(headers or {}), job, itertools.count(1), {}
        self._ca, self._http_ways = ca, None  # (`_http_ways`: made by the first request over HTTP, see `_http`)
        self._bodies = weakref.WeakSet()  # (the answers still read as they come: `close` ends them)
        _last = self

    def _http(self):
        """How a request goes over HTTP: urllib's opener, and `_Kept` where no proxy is in the way. Made by the first
        request that goes over HTTP: a connection to the node in this process never makes it."""
        if self._http_ways is None:
            import urllib.parse, urllib.request
            # nodes on this machine are reached directly, whatever proxy the environment names
            local = all(urllib.parse.urlsplit(u).hostname in ("127.0.0.1", "localhost", "::1") for u in self.urls)
            handlers = [urllib.request.ProxyHandler({})] if local else []
            context = None
            if self._ca:  # (a node's own certificate, or its authority's: a PEM file to trust besides the system's)
                import ssl
                context = ssl.create_default_context(cafile=self._ca)
                handlers.append(urllib.request.HTTPSHandler(context=context))
            open_ = urllib.request.build_opener(*handlers).open if handlers else urllib.request.urlopen
            proxies = {} if local else urllib.request.getproxies()
            proxied = any(p.scheme in proxies and not urllib.request.proxy_bypass(p.hostname) for p in map(urllib.parse.urlsplit, self.urls))
            self._http_ways = (open_, None if proxied else _Kept(context))  # (one connection a node and thread, kept open)
        return self._http_ways

    def _send(self, req, stream, timeout=None):
        """One request, sent once: to the node in this process, or over HTTP. A node's answer of 400 or more is a
        `_Refused`. `timeout`: how long it may take (`self.timeout` if None)."""
        if self._inproc:  # (a node in this process answers through its router, with no socket, answers that stream too)
            return self._inproc(req, stream=stream)
        import urllib.error, urllib.request
        timeout = self.timeout if timeout is None else timeout
        open_, kept = self._http()
        if kept and not stream:
            return kept(req, timeout=timeout)
        try:
            r = open_(urllib.request.Request(req.full_url, data=req.data, headers=req.headers, method=req.method),
                      timeout=None if stream else timeout)
            if stream:
                r.pid, r.cut = os.getpid(), False
                self._bodies.add(r)
            return r
        except urllib.error.HTTPError as e:
            raise _Refused(e.code, e.headers, e.read()) from None

    def _call(self, method, path, body=b"", headers=None, stream=False, again=None):
        """One request. A node that is gone, or turns it away unrun, hands it to the next of
        `urls`; one that may have run it does so only if `again` (it can't be applied twice: GETs
        unless said otherwise), until `retry_secs` have passed (see `__init__`). The node holding
        the session gets `x-pondra-held: 1`; a refusal that says it still holds it is raised as it is,
        and anything else that may be sent again means the session is lost (`_new_session`)."""
        h = {"x-pondra-session": self.session, "x-pondra-late-error": "in-body", **self._headers, **(headers or {})}
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        elif self._basic:
            h["Authorization"] = self._basic
        if getattr(self, "owner", None):
            h["x-pondra-owner"] = self.owner  # (a node `connect()` started: its SQL may read files here)
        again = method == "GET" if again is None else again
        deadline, wait, tried = time.monotonic() + self.retry_secs, 0.1, 0
        session = self.session  # (the session this request is for: a late answer changes nothing once the connection has another)
        while True:
            held = self._held  # (the node holding the session as this attempt starts)
            url = held or self.url
            req = _Request(url + path, data=body if method == "POST" else None, headers={**h, "x-pondra-held": "1"} if held else h, method=method)
            try:
                r = self._send(req, stream)
                out = r if stream else _whole(r)
            except _Refused as e:
                self._reached = True
                self._heard(e.headers)
                error = _error_of(e)
                code = error.sqlstate
                self._holds(session, url, path, e.headers, error)
                unrun = e.code == 503 and e.headers.get("retry-after") or code == "57P03"  # (stopping, or a leader cut off: it ran nothing)
                if not (unrun or again and (e.code in (502, 504) or code in _TRY_AGAIN)):
                    if held and self._held is None:  # (`_holds` took the pin off: the session is lost, and a node may still have its transaction)
                        self._new_session(session)
                    raise error from None
                if held and _says_held(e.headers):  # (the node holding it answered: what it ran or didn't is its own error)
                    raise error from None
                cut = False  # (it answered, so it isn't cut off)
            except OSError as e:  # (a URLError is one: a connection that failed, or a read that did)
                why = getattr(e, "reason", e)
                unrun = isinstance(why, ConnectionRefusedError)  # (nobody there: it ran nothing)
                if isinstance(why, OSError) and why.errno and why.filename is None:
                    why.filename = url  # (so it names the address: "[Errno 111] Connection refused: 'http://…'")
                if not (unrun or again) or not self._reached and len(self.urls) == 1:
                    raise  # (a node never reached is a wrong address or one not started: said at once)
                error, cut = e, not unrun
            else:
                self._reached = True
                self._holds(session, url, path, r.headers)
                if not stream or path.startswith("/sql"):  # (a watch's answer has none)
                    self._heard(r.headers)
                return out
            if held:  # (the session's node: its transaction, temporary tables, settings and variables may have gone with it)
                self._new_session(session)
                if cut:  # (cut off, not refused: it may still hold the session, and its transaction, so it is told to end it)
                    self._end_old(url, h, session)
                raise PondraError(f"the node holding this connection's session ({url}) is gone, and its transaction, temporary tables, settings and "
                                  f"variables with it; what was sent to it last may or may not have been applied ({error})", _GONE) from None
            if time.monotonic() > deadline or getattr(self, "process", None) and self.process.poll() is not None:
                raise error  # (out of time, or the node `connect()` started beside this process has stopped)
            tried += 1
            self.url = self.urls[(self.urls.index(url) + 1) % len(self.urls)] if url in self.urls else self.urls[0]
            if tried % len(self.urls) == 0:  # (each node tried once: a moment before the next round)
                time.sleep(max(0.0, min(wait, deadline - time.monotonic())))
                wait = min(wait * 2, 2.0)

    def _holds(self, session, url, path, headers, error=None):
        """Keep to the node that holds the session. A `/sql` answer says so (`x-pondra-session: held`); a refusal
        that doesn't say so, 08006, means it no longer holds it, so the pin goes; any other refusal leaves it. Only
        while the connection still has `session`: a late answer doesn't undo what the app began since."""
        if path.partition("?")[0] != "/sql" or headers is None or self.session != session:
            return
        if _says_held(headers):
            self._held = url
        elif error is None or error.sqlstate == _GONE:
            self._held = None

    def _new_session(self, session):
        """The session is lost (its node lost it, or the lake moved): no pin, and the next statement opens a new one,
        so an old transaction still open on a node that only couldn't be reached is not joined. Only while the
        connection still has `session`."""
        if self.session == session:
            self._held = None
            self.session = uuid.uuid4().hex

    def _end_old(self, url, headers, session):
        """Tells the node `url` to end `session`, within 2 seconds: its outcome is not waited for."""
        try:
            self._send(_Request(f"{url}/sessions/{session}", headers=headers, method="DELETE"), False, timeout=2)
        except Exception:
            pass  # (it can't be reached either: its session ends when it does, or idles)

    def _heard(self, headers):
        """What the statement's procedures printed (the node's `x-pondra-notices`): kept in
        `notices`, and printed, as psql shows NOTICEs (inside a procedure: to its own caller)."""
        said = headers.get("x-pondra-notices") if headers else None
        self.notices = json.loads(said) if said else []
        if self.echo:
            for n in self.notices:
                print(n)

    def _post(self, sql, params=None, sent=None, job=None, views=None, format=None, catalog=None, stream=False):
        """Send statements: as they are; with `$name` parameters and frames by name (`views`: JSON);
        or with tables of our own too (`application/vnd.pondra.request`: the JSON's length, the
        JSON, then each table's length and Arrow IPC). `catalog="postgres"`: pg_catalog and
        information_schema answered as the Postgres port answers them (the DB-API's, since its callers
        speak Postgres)."""
        changes = _changes(sql)
        if changes and not job:
            # (sent again after a node went, it is applied once. `auto-until<S>-`: S is the last moment this request may be sent again, its first send
            # plus `retry_secs`, so the node keeps its mark until then, and then the retry window: store::kept_ms)
            job = f"auto-until{int(time.time() + self.retry_secs)}-{self._mine()[1]}-{next(self._auto)}"
        again = bool(changes) or _is_query(sql) and not re.search(r"(?i)\bstart\s*\(", _code(sql))  # (pondra.start runs something)
        path = f"/sql?format={format or 'arrow'}" + (f"&job={_in_url(job)}" if job else "") + (f"&catalog={catalog}" if catalog else "")
        if not params and not sent and not views:
            return self._call("POST", path, sql.encode(), again=again, stream=stream)
        head = {"sql": sql, "params": {k: _param(v) for k, v in (params or {}).items()}, "views": views or {}, "tables": list(sent or {})}
        if not sent:
            return self._call("POST", path, json.dumps(head).encode(), {"content-type": "application/json"}, again=again, stream=stream)
        h = json.dumps(head).encode()
        if self._inproc:  # (the node is in this process: it reads them where they lie)
            return self._call("POST", path, _Rows(h, [_arrow(t) for t in sent.values()]), {"content-type": "application/json"}, again=again, stream=stream)
        body = [struct.pack("<I", len(h)), h]
        for t in sent.values():
            b = _encode(t)[0]
            body += [struct.pack("<Q", len(b)), b]
        return self._call("POST", path, b"".join(body), {"content-type": "application/vnd.pondra.request"}, again=again, stream=stream)

    def _run(self, sql, params=None, sent=None, job=None, views=None, catalog=None):
        """Run statements now: the last one's rows (`Result`) or outcome (a dict)."""
        if job is None and self._job:
            job = f"{self._job}:{next(self._jobs)}"  # (a procedure's writes: its caller's job, each its own)
        out = self._post(sql, params, sent, job, views, catalog=catalog)
        return json.loads(out) if isinstance(out, bytes) and out[:1] == b"{" else Result(_answer(out))

    # ------------------------------------------------------------ SQL and frames

    def sql(self, query, job=None, **names):
        """A query as a frame, run when asked (`collect()`, `to_pandas()`…); other statements
        (writes, DDL, `CALL`, several at once) run now. Python names in the SQL — frames, pandas,
        Polars and Arrow data — are found where `sql` was called, or given by keyword as `{name}`;
        other keywords are `$name` parameters: `con.sql("SELECT * FROM {r} WHERE amount > $min",
        r=recent, min=100)`. `job`: a write retried with the same job is applied once."""
        return self._sql(query, job, names, sys._getframe(1))

    def _sql(self, query, job, names, caller):
        frames = {k: v for k, v in names.items() if _data(v) or isinstance(v, Frame)}
        params = {k: v for k, v in names.items() if k not in frames}
        text = re.sub(r"\{(\w+)\}", lambda m: m.group(1) if m.group(1) in frames else m.group(0), query)
        scopes = ((frames, _locals(caller), caller.f_globals),)
        if _is_query(text):
            text = inner(text)
            f = Frame(self, text, params=params, scopes=scopes, order=trailing_order(text))
            for name, v in frames.items():
                f = _bound(f, name.lower(), v)
            return f
        views, sent = {}, {}
        for name, v in frames.items():
            _attach(name.lower(), v, views, sent, params)
        for _ in range(32):  # (a name looked up as `_frame_rows` does; one statement only: it failed before doing anything)
            try:
                return self._run(text, params, sent, job, views)
            except RuntimeError as e:
                name = _missing(e)
                value = name and ";" not in _code(text) and self._lookup(name, scopes)
                if value is None:
                    raise
                _attach(name, value, views, sent, params)
        raise RuntimeError("too many names to look up")

    def table(self, name):
        """A table (or view) as a frame."""
        return Frame(self, f"SELECT * FROM {name}", rel=name, table=name)

    def at(self, version=None, timestamp=None, offset=None):
        """The database as it was at one moment: `db.at(version=5).sql("SELECT …")`, `.table("t")`. Give one of version, timestamp or offset (seconds back)."""
        _at_clause(version, timestamp, offset)  # (checked now: a bad moment fails here, not at the first query)
        return At(self, version=version, timestamp=timestamp, offset=offset)

    def from_arrow(self, data, name=None):
        """Rows of this machine as a frame: a pyarrow, pandas or Polars table, a list of dicts, or what gives an
        Arrow stream (a DuckDB relation, a reader of batches), sent with each query that reads it (and only
        there: it runs on the node it reached)."""
        name = name or f"_t{next(_names)}"
        return Frame(self, f"SELECT * FROM {name}", rel=name, sent={name: _arrow(data)})

    from_pandas = from_polars = from_rows = from_arrow

    # ------------------------------------------------------------ files anywhere (ADR-026)

    def read_parquet(self, source, hive_partitioning=None, **options):
        """Parquet files as a frame, read where the node runs each time it's asked for rows: a
        URL (`s3://`, `gs://`, `az://`, `https://`), a folder, a glob or a list of them; with
        a lake `connect()` opened here, this machine's paths too. SQL's `read_parquet`: a URL needs a secret covering it
        (`CREATE SECRET`), unless the node is yours. (Polars' `scan_parquet` is the same.)"""
        return self._scan("read_parquet", source, dict(options, hive_partitioning=hive_partitioning))

    def read_csv(self, source, separator=None, has_header=None, hive_partitioning=None, **options):
        """CSV files as a frame (SQL's `read_csv`; Polars' `scan_csv` is the same). SQL's option
        names work too (`delim=`, `header=`); Polars' (`separator=`, `has_header=`) win if both."""
        polars = {"delim": separator, "header": has_header, "hive_partitioning": hive_partitioning}
        return self._scan("read_csv", source, {**options, **{k: v for k, v in polars.items() if v is not None}})

    def read_json(self, source, hive_partitioning=None, **options):
        """JSON lines as a frame (SQL's `read_json`; Polars' `scan_ndjson` and `read_ndjson` are the same)."""
        return self._scan("read_json", source, dict(options, hive_partitioning=hive_partitioning))

    def read_delta(self, source, version=None):
        """A Delta table as a frame (SQL's `read_delta`): its latest version, or `version`; deletion
        vectors, column mapping and partitions as Delta's own readers read them."""
        return self._scan("read_delta", source, {"version": version})

    def read_iceberg(self, source, snapshot_id=None, version=None, allow_moved_paths=None):
        """An Iceberg table as a frame (SQL's `read_iceberg`): its folder or a metadata file; its
        current snapshot, or `snapshot_id`, or its metadata `version`."""
        return self._scan("read_iceberg", source, {"snapshot_from_id": snapshot_id, "version": version, "allow_moved_paths": allow_moved_paths})

    # Polars' names for the same (ADR-028: Pondra's names first, the tools' as fallbacks).
    scan_parquet, scan_csv, scan_delta, scan_iceberg = read_parquet, read_csv, read_delta, read_iceberg
    scan_ndjson = read_ndjson = read_json

    def _scan(self, fn, source, options):
        paths = [str(source)] if isinstance(source, (str, os.PathLike)) else [str(s) for s in source]
        where = _literal(paths[0]) if len(paths) == 1 else "[" + ", ".join(_literal(p) for p in paths) + "]"
        args = "".join(f", {k} => {_literal(v)}" for k, v in options.items() if v is not None)
        return Frame(self, f"SELECT * FROM {fn}({where}{args})")

    def run(self, file, job=None, wait=True, **params):
        """A file's statements, in order, `$name` taking `name`'s value: the last one's rows or
        outcome. A `.sql` file here (or SQL itself) runs from here; otherwise a file of the lake's
        (`etl/orders.sql`, `.py`, `.ipynb`, or `notebooks/<name>`: ADR-033) runs on the node, as `CALL run(…)`, logged in
        `pondra.runs`; `wait=False` starts it there (a `Run`, as `call`'s)."""
        where = str(file)
        if where.endswith(".sql") and os.path.exists(file):
            return self._run(open(file, encoding="utf-8").read(), params, None, job)
        if not where.endswith((".sql", ".py", ".ipynb")) and not re.fullmatch(r"(files/)?notebooks/[\w.-]+", where):  # (a saved notebook, by name)
            return self._run(where, params, None, job)
        given = "".join(f", {_quote(k)} => {_literal(v)}" for k, v in params.items())  # (quoted: `$myDay` is `myDay`)
        if wait:
            return self._run(f"CALL run({_literal(where)}{given})", job=job)
        return Run(self, self._run(f"SELECT pondra.start('run', {_literal(where)}{given})", job=job).rows()[0]["run"])

    def plan(self, folder, env=None, prune=False):
        """A project folder's plan in an environment (`pondra plan`): `["plan"]["steps"]` is what an apply would do,
        `["plan"]["refused"]` what it won't, and `["plan"]["id"]` names the plan an apply is made from. The folder's
        files are read here: pondra.toml, and the `.sql` files under objects/, migrations/, seeds/ and tests/."""
        return self._json_post("/plan", self._ask(folder, env, prune), again=True)

    def apply(self, folder=None, env=None, test=False, prune=False, plan=None):
        """A project folder applied to an environment (`pondra apply`): its plan first, then the apply of that plan, so
        what runs is what was shown. A plan that refuses anything raises, and nothing is applied. `test` runs tests/
        after. On a database that waits for an approval (ADR-135) the answer is `{"waiting": id, "ok": False, "steps": …}`,
        handed back as it is: someone with APPROVE calls `approve(id)`, then this again. `plan=id` with no folder applies a
        plan that was approved (`CALL apply(plan => …)`), as it was made. Returns the node's answer: `ok`, `steps`, and
        `tests` when asked."""
        if plan is not None:
            return self._json_post("/apply", {"test": test, "plan": plan})
        ask = self._ask(folder, env, prune)
        plan = self._json_post("/plan", ask, again=True)["plan"]
        if plan["refused"]:
            raise RuntimeError("the plan refuses: " + "; ".join(plan["refused"]))
        return self._json_post("/apply", {**ask, "test": test, "plan": plan["id"]})

    def approve(self, id, note=None):
        """Approves a plan that waits (`pondra approve`, `CALL approve`): needs APPROVE on the database, or runs the nodes
        (ADR-135). Returns the node's answer; a refusal raises."""
        return self._json_post("/approve", {"plan": id, "note": note})

    def _ask(self, folder, env, prune):
        """The body a plan or an apply takes (`apply::Ask`): the folder's files, its environment, git's commit and secrets."""
        files = _project_files(folder)
        return {"files": files, "env": env, "commit": _commit(folder), "secrets": _secrets(files["pondra.toml"], env), "prune": prune, "test": False, "plan": None}

    def _json_post(self, path, body, again=False):
        """A JSON body posted to the node, its answer as a dict."""
        return json.loads(self._call("POST", path, json.dumps(body).encode(), {"content-type": "application/json"}, again=again))

    @property
    def console_url(self):
        """The console, in a browser, as this connection. A node `connect()` started answers
        only its program, so the link carries its key (`#key=…`); the page keeps it for its tab, and it
        works while the node runs. Keep it to yourself, as a token."""
        return f"{self.url}/#key={self.owner}" if getattr(self, "owner", None) else f"{self.url}/"

    @property
    def vars(self):
        """SQL's variables (`DECLARE $day …`, `$day = …`): this connection's, or, in a procedure or a
        file run, the run's. `db.vars.day` (or `db.vars["day"]`) is `$day`; `db.vars.day = date(2026,
        9, 30)` sets it, as `$day = DATE '2026-09-30'` does; `del db.vars.day` forgets it;
        `dict(db.vars)` has them all."""
        return Vars(self)

    def parameters(self, file):
        """A file's parameters (`etl/orders.sql`): each `DECLARE PARAMETER $name [type] [= default]`,
        and each `$name` it uses without setting (required), with the comment above it as its
        description; a `.py` file's `# %% tags=["parameters"]` cell's names; a notebook's."""
        return self._run(f"SELECT * FROM pondra.parameters({_literal(str(file))})").rows()

    def find(self, text, kind=None):
        """Every table, view, column, key, link, routine and other object or part whose name, comment
        or definition has each of the words, best first, and the concepts Pondra has under other
        products' names (`db.find("foreign key")` finds `link`): `db.find("revenue", kind="column")`."""
        only = f", kind => {_literal(kind)}" if kind else ""
        return self._run(f"SELECT * FROM pondra.find({_literal(str(text))}{only})").rows()

    def measures(self, view, measures, by=None, where=None, order=None, limit=None):
        """A view's measures by name, broken down by its columns: `db.measures("sales", "revenue", by="region")`. The node writes the query, `SELECT region, MEASURE(revenue) AS revenue FROM sales GROUP BY region`, as SQL's `pondra.measures(…)` does."""
        def names(v):  # (a name, or a list of them)
            return "[" + ", ".join(_literal(str(x)) for x in ([v] if isinstance(v, str) else v)) + "]"
        args = [_literal(str(view)), names(measures)]
        if by is not None:
            args.append(f"by => {names(by)}")
        if where is not None:
            args.append(f"where => {_literal(str(where))}")
        if order is not None:
            args.append(f"order => {names(order)}")
        if limit is not None:
            args.append(f"limit => {int(limit)}")
        return self._run(f"SELECT * FROM pondra.measures({', '.join(args)})").rows()

    def rows_behind(self, measure, where=None, limit=None, **cell):
        """The rows one number of a measure is made of, each with its table, `_row_id` and `_version`: `db.rows_behind("sales.revenue", region="north")`, the cell's keywords as the WHERE (`None` is IS NULL), `where` a condition added to it and `limit` the rows, as SQL's `pondra.rows_behind(sales.revenue) WHERE … LIMIT …` gives them. `measure` is `"view.measure"` (the measure last, after the view's name as FROM writes it: `"crm.sales.revenue"`), or `"view.*"` for every measure of the view."""
        conditions = [_cell_condition(k, v) for k, v in cell.items()]
        if where is not None:
            conditions.append(f"({where})")
        sql = f"SELECT * FROM pondra.rows_behind({_literal(str(measure))})"
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        if limit is not None:
            sql += f" LIMIT {int(limit)}"
        return self._run(sql).rows()

    def _frame_rows(self, frame, format=None):
        """A frame's rows (`columns.Answer`), or the text table `format="table"` asks for. A name the lake doesn't have is looked for among this
        connection's temporary views and the Python names where the frame's SQL was written
        (DuckDB's rule)."""
        out, _ = self._finding(frame, lambda f: self._post(f.sql, f._params, f._sent, format=format))
        if format == "table":
            return out.decode()
        return _answer(b"" if isinstance(out, bytes) and out[:1] == b"{" else out)  # (an outcome has no rows)

    def _frame_reader(self, frame):
        """A frame's rows as a pyarrow reader, its batches read from the node as they are taken (names found as `_frame_rows` does)."""
        import pyarrow as pa
        out, _ = self._finding(frame, lambda f: self._post(f.sql, f._params, f._sent, format="arrow", stream=True))
        return _closing(out.reader() if hasattr(out, "reader") else pa.ipc.open_stream(_Taken(out)))

    def _settled(self, frame):
        """`frame` for a statement that writes its rows, each Python name its SQL reads bound to what it is. Planned first
        only where it may read one: a write tried and refused would end the caller's transaction."""
        if not _names_python(frame, self._temp):
            return frame
        return self._finding(frame, lambda f: self._post(f._step(lambda r: f"SELECT * FROM {r} LIMIT 0").sql, f._params, f._sent))[1]

    def _finding(self, frame, run):
        """`run(frame)`, and the frame it ran as: each name the lake doesn't have bound to the Python one, then run again.
        In a `transaction()` a savepoint takes the failed try back, which would end the transaction."""
        kept = self._in_transaction and _names_python(frame, self._temp)
        for _ in range(32):
            if kept:
                self._run("SAVEPOINT pondra_names")
            try:
                out = run(frame), frame
                if kept:
                    self._run("RELEASE SAVEPOINT pondra_names")
                return out
            except RuntimeError as e:
                name = _missing(e)
                value = name and self._lookup(name, frame._scopes)
                if value is None:
                    raise
                if kept:
                    self._run("ROLLBACK TO SAVEPOINT pondra_names")
                frame = _bound(frame, name, value)
        raise RuntimeError("too many names to look up")

    def _lookup(self, name, scopes):
        if name.lower() in self._temp:
            return self._temp[name.lower()]
        for where in scopes:
            for d in where:
                for k in (name, *[k for k in d if k.lower() == name.lower()]):
                    v = d.get(k)
                    if isinstance(v, Frame) or _data(v):
                        return v
        return None

    # ------------------------------------------------------------ functions and procedures (ADR-027)

    def call(self, name, *args, wait=True, **kwargs):
        """`CALL name(…)`: its rows (`Result`) or outcome. What it prints comes back as notices
        (printed here, and in `notices`). `wait=False`: started on the node, not waited for (SQL's
        `pondra.start`): a `Run`, whose row of `pondra.runs` says how it went."""
        given = ", ".join([_literal(a) for a in args] + [f"{k} => {_literal(v)}" for k, v in kwargs.items()])
        if wait:
            return self._run(f"CALL {name}({given})")
        out = self._run(f"SELECT pondra.start({_literal(name)}{', ' + given if given else ''})")
        return Run(self, out.rows()[0]["run"])

    def secret(self, name):
        """A secret's values (`CREATE SECRET name (TYPE generic, …)`), as a dict: only a procedure's
        code reads them (its lent connection), and they are kept out of what it prints."""
        return json.loads(self._call("GET", f"/secrets/{_in_url(name)}"))

    def create_function(self, name, body=None, file=None, params=None, returns=None, language="python", entry=None, vectorized=False, strict=False,
                        volatility=None, packages=None, timeout=None, cache=None, replace=True):
        """A stored function from code (or a file of it), as `CREATE FUNCTION … LANGUAGE python`:
        `params` maps each parameter to its SQL type (or a Python one), or to (type, default);
        `returns` is a SQL type, or `TABLE (…)`, or a dict of columns and types (a table function).
        The body is a function's body (Postgres's PL/Python form), or, with `entry`, a module whose
        function of that name runs. `cache="10 minutes"`: an answer is reused that long for the
        same arguments (an API or a model called again costs nothing)."""
        body = open(file, encoding="utf-8").read() if file else body
        if isinstance(returns, dict):
            returns = "TABLE (" + ", ".join(f"{_quote(k)} {_sql_type_of(v) or 'VARIANT'}" for k, v in returns.items()) + ")"
        with_ = {"entry": entry, "vectorized": vectorized or None, "packages": packages, "timeout": timeout, "cache": cache}
        words = " ".join(w for w in ["STRICT" if strict else "", (volatility or "").upper()] if w)
        return self._run(f"CREATE {'OR REPLACE ' if replace else ''}FUNCTION {name}({_params(params)}) RETURNS {_sql_type_of(returns) or returns} "
                         f"LANGUAGE {language} {words}{_with(with_)} AS {_dollar(body)}")

    def create_procedure(self, name, body=None, file=None, params=None, language="python", entry=None, packages=None, timeout=None, replace=True):
        """A stored procedure from code (or a file of it): `params` maps each parameter to its SQL
        type, or to (type, default)."""
        body = open(file, encoding="utf-8").read() if file else body
        return self._run(f"CREATE {'OR REPLACE ' if replace else ''}PROCEDURE {name}({_params(params)}) LANGUAGE {language}"
                         f"{_with({'entry': entry, 'packages': packages, 'timeout': timeout})} AS {_dollar(body)}")

    def function(self, fn=None, *, name=None, returns=None, vectorized=False, strict=False, volatility=None, packages=None, timeout=None, cache=None, replace=True):
        """A decorator: this Python function becomes one of the lake's functions, for SQL
        (`SELECT slug(title) …`) and frames (`pondra.fn.slug(col("title"))`), on every node. Its
        types come from its annotations (`returns=` says what it returns otherwise: a SQL type, or a
        dict of columns for a table function); the imports, helper functions and constants it uses
        from where it is defined go with it. It is handed back as it was: it still runs here."""
        def make(f):
            import inspect
            sig = inspect.signature(f)
            params = {p.name: (_sql_type_of(p.annotation) or "ANY", p.default) for p in sig.parameters.values()}
            ret = returns or _sql_type_of(sig.return_annotation)
            if ret is None:
                raise TypeError(f"{f.__name__}: say what it returns — an annotation (-> str) or @db.function(returns='DOUBLE'), or returns={{'col': int, …}} for a table")
            self.create_function(name or f.__name__, _module_of(f), params=params, returns=ret, entry=f.__name__, vectorized=vectorized, strict=strict,
                                 volatility=volatility, packages=packages, timeout=timeout, cache=cache, replace=replace)
            return f
        return make(fn) if fn else make

    def procedure(self, fn=None, *, name=None, packages=None, timeout=None, replace=True):
        """A decorator: this Python function becomes a stored procedure, callable from SQL (`CALL`),
        from any client, and here (`db.call`), running on the node with its caller's rights:
        `pondra.sql(…)` in it is the caller's connection. Its parameters' types come from the
        annotations or the defaults (a parameter without either takes any value, as it comes); the
        imports, helper functions and constants it uses from where it is defined go with it. (A
        first parameter named `con` gets the connection, as in 0.22.) It is handed back as it was."""
        def make(f):
            import inspect
            ps = list(inspect.signature(f).parameters.values())
            ps = ps[1:] if ps and ps[0].name == "con" else ps
            params = {}
            for p in ps:
                t = _sql_type_of(p.annotation) or (_sql_type_of(type(p.default)) if p.default not in (inspect.Parameter.empty, None) else None)
                params[p.name] = (t or "ANY", p.default)
            self.create_procedure(name or f.__name__, _module_of(f), params=params, entry=f.__name__, packages=packages, timeout=timeout, replace=replace)
            return f
        return make(fn) if fn else make

    def task(self, name=None, sql=None, *, schedule=None, after=None, when=None, retries=None, retry_delay=None, timeout=None, on_failure=None, replace=True):
        """`CREATE TASK`: `sql` (a statement, a script, `CALL p(…)`) run on a `schedule` (`"5 minutes"`,
        `"cron 0 2 * * * UTC"`), or `after` other tasks (a name or a list) once they ended well in the
        same run of their graph, if `when` (a SQL condition) holds. `retries`, `retry_delay`, `timeout`
        and `on_failure` (a procedure called with the task's name and its error) are its options. As a
        decorator (`@db.task(schedule="1 hour")`) the function becomes a procedure, which the task
        calls; it is handed back as it was."""
        if callable(name):
            raise TypeError("a task runs on a schedule or after others: @db.task(schedule='1 hour') or @db.task(after='load')")
        if sql is None:
            def make(f):
                called = name or f.__name__
                self.procedure(f, name=called, replace=replace)
                self.task(called, f"CALL {called}()", schedule=schedule, after=after, when=when, retries=retries, retry_delay=retry_delay,
                          timeout=timeout, on_failure=on_failure, replace=replace)
                return f
            return make
        if (schedule is None) == (after is None):
            raise TypeError("a task takes schedule= or after=, one of them")
        follows = [after] if isinstance(after, str) else list(after or [])
        how = f"SCHEDULE {_literal(schedule)}" if schedule is not None else "AFTER " + ", ".join(follows)
        options = _with({"retries": retries, "retry_delay": retry_delay, "timeout": timeout, "on_failure": on_failure})
        return self._run(f"CREATE {'OR REPLACE ' if replace else ''}TASK {name} {how}{f' WHEN {when}' if when else ''}{options} AS {sql}")

    def execute_task(self, name, **values):
        """`EXECUTE TASK name (k => v, …)`: its graph runs now, on the leader, each task with these
        values for its `$k`s. A `Run` of the task itself (`.wait()`); each task after it is a row of
        `pondra.runs` too, named `task-<name>-<tick>`."""
        given = ", ".join(f"{_quote(k)} => {_literal(v)}" for k, v in values.items())
        return Run(self, self._run(f"EXECUTE TASK {name}{f' ({given})' if given else ''}")["run"])

    def routines(self):
        """This lake's functions and procedures (SQL has them as `pondra.routines`)."""
        return json.loads(self._call("GET", "/routines"))

    # ------------------------------------------------------------ rows in, rows out

    def append(self, table, data, ignore_unknown=False):
        """Append rows — a list of dicts, or a pandas / Polars / Arrow table — exactly once: sent
        again after a lost answer, on any node, it is recognised and not applied twice (for up to
        the connection's `retry_secs`). A name the table has no column for is refused, so a misspelt one
        never loses its values; `ignore_unknown=True` leaves it out, for data with more in it than the table keeps."""
        body, ctype = _encode(data, self._inproc)
        _, name, made, free = self._mine()
        # (a producer's batch numbered below its last one is taken for one sent again, so appends at once (from several
        # threads), which may reach the lake in any order, each have a producer of their own: its name, and its last number)
        try:
            own = free.pop()
        except IndexError:
            n = next(made)
            own = [name if n == 1 else f"{name}~{n}", 0]
        own[1] += 1
        self.seq = own[1]
        try:
            return json.loads(self._call("POST", f"/append/{table}?producer={own[0]}&seq={own[1]}{'&ignore_unknown=true' if ignore_unknown else ''}", body, {"content-type": ctype}, again=True))
        finally:
            free.append(own)

    def _mine(self):
        """This process's producers: its id, the name they share (the first has it, then `~2`, `~3`, …), how many it
        made, and those no append is using now. A process forked from the one that connected gets a name of its own: under its
        parent's, its numbers would be its parent's too, and the lake would take its writes for ones it has."""
        mine = self._names
        if mine[0] != os.getpid():
            name = f"{mine[1]}-{uuid.uuid4().hex[:8]}"
            mine = self._names = (os.getpid(), name, itertools.count(1), [])
            self.producer = name
        return mine

    def view(self, name, query, materialized=None, temporary=False, replace=None, if_not_exists=False, **options):
        """A view others read by name, as SQL's `CREATE VIEW` and a frame's `to_view` make one:
        `query` (SQL or a frame) runs over the tables as they are when the view is read.
        `materialized=True`: kept up to date instead (`CREATE MATERIALIZED VIEW`), filled from the
        rows already there, then with each batch of new rows, committed with them (with GROUP BY,
        kept per key; a query ending EMIT FINAL keeps each window or session once, when it's over);
        `options` as `CREATE MATERIALIZED VIEW … WITH (…)` takes them: `lateness="10 seconds"`,
        `idle="1 minute"`, `primary_key="id", scd=2, sequence_by="at"`,
        or `join="streams", time="ts", within_secs=600`. `temporary`: this connection's only.
        `replace` and `if_not_exists` as `to_view` takes them. The view, as a frame."""
        if materialized is None and options:  # (up to 0.22, db.view made every view a materialized one)
            warnings.warn("db.view(…) with a materialized view's options: pass materialized=True (a view is a stored query unless asked)", DeprecationWarning, stacklevel=2)
            materialized = True
        frame = query if isinstance(query, Frame) else Frame(self, query)
        return frame.to_view(name, temporary=temporary, materialized=bool(materialized), replace=replace, if_not_exists=if_not_exists, **options)

    def write_table(self, name, data, mode="create"):
        """Rows into a table, as a frame's `write_table`: `data` is a frame, SQL, or pandas / Polars
        / Arrow data (a list of dicts too); `mode` create, append, overwrite or upsert."""
        frame = data if isinstance(data, Frame) else Frame(self, data) if isinstance(data, str) else self.from_arrow(data)
        return frame.write_table(name, mode)

    def lookup(self, table, key):
        """The current row of one key of a keyed table (None if absent). The key is one URL segment,
        escaped as JavaScript's `encodeURIComponent` escapes it: a space, `/`, `#` or `?` in it is fine."""
        rows = json.loads(self._call("GET", f"/lookup/{table}/{_in_url(str(key), safe='')}"))
        return rows[0] if rows else None

    def watch(self, table, after=None, changes=False):
        """New rows of a table as they commit (for keyed tables, every upsert and delete). With
        `after`, a replay from that point first (as far back as the node keeps its change feed).
        With `changes`, every change: UPDATE's and DELETE's too, each row with its `_change_type`
        (insert, update_preimage, update_postimage, delete), `_changed_by` (who made it: left out of a row where
        none is said), `_row_id` and `_version`.
        Each yielded row is a dict; `self.position` is where to resume."""
        path = f"/watch/{table}?marks=true" + (f"&after={after}" if after is not None else "") + ("&changes=true" if changes else "")
        r = self._call("GET", path, stream=True)
        try:
            for line in r:
                row = json.loads(line)
                if "_after" in row and len(row) == 1:
                    self.position = row["_after"]
                    continue
                yield row
        finally:
            r.close()  # (stopping the loop ends the watch on the node)

    def live(self, query, every_ms=None, **params):
        """A query's answer now, and again each time a commit changes a table it reads (ADR-028):
        each is its rows, a list of dicts; `self.position` is the commit it is as of. An answer
        that comes out the same isn't sent again, and a busy table is queried at most every
        `every_ms` (100). The query runs on the node; stopping the loop ends it there.

            for rows in db.live("SELECT region, sum(amount) AS total FROM orders GROUP BY region"):
                redraw(rows)"""
        if isinstance(query, Frame):
            if query._sent:
                raise ValueError("a live query reads the lake: a frame of rows from Python never changes (write_table them first)")
            query, params = query.sql, {**query._params, **params}
        body = json.dumps({"sql": query, "params": {k: _param(v) for k, v in params.items()}}).encode()
        r = self._call("POST", "/live" + (f"?every_ms={int(every_ms)}" if every_ms else ""), body, {"content-type": "application/json"}, stream=True, again=True)
        try:
            for line in r:
                if not line.strip():
                    continue  # (the node's keep-alive)
                answer = json.loads(line)
                if "error" in answer:
                    raise RuntimeError(answer["error"])
                self.position = answer["at"]
                yield _json_rows(json.dumps(answer["rows"]))
        finally:
            r.close()

    @contextlib.contextmanager
    def transaction(self):
        """`with con.transaction():` the block's statements as one commit (`BEGIN` … `COMMIT`),
        reading its own writes, rolled back if the block raises. Another commit that changed one of
        its rows first refuses it: `PondraError` with `sqlstate == "40001"`; run the block again."""
        self._run("BEGIN")
        self._in_transaction = True
        try:
            yield self
        except BaseException as e:
            if getattr(e, "sqlstate", None) != _GONE or self._held:  # (a node that went took the transaction with it; one that still holds it rolls it back)
                try:
                    self._run("ROLLBACK")
                except Exception:
                    pass  # (a ROLLBACK that fails doesn't hide the block's error)
            raise
        finally:
            self._in_transaction = False
        self._run("COMMIT")

    def save(self, target):
        """Moves a lake held in memory to `target` (a folder, or a bucket's URL) and goes on over it there:
        its tables, views, tasks and history as they are, the same connection. Statements wait while it
        moves, and a lake that isn't in memory is refused (`ALTER DATABASE … SET LOCATION`). The connection's
        settings, temporary tables and open transaction don't move with the lake: they stay on the node that
        held them, and the connection's session is a new one from the move on."""
        name = self._run("SELECT current_database() AS d").rows()[0]["d"].replace('"', '""')  # (SQL's quoting)
        target = os.fspath(target).replace("'", "''")
        self._run(f"ALTER DATABASE \"{name}\" SET LOCATION '{target}'")
        self._run("SELECT 1")  # (its retries wait out the move: the node starts again on the target)
        failed = json.loads(self._call("GET", "/stats")).get("move_failed")  # (a move that failed: the lake stays in memory)
        if failed:
            raise RuntimeError(f"the lake stays in memory: {failed}")
        self._unkept = False
        self._new_session(self.session)  # (the node that held the session is gone with the move)

    def _another(self):
        """Another connection to the same node, signed in as this one is, with a session of its own (`SparkSession.newSession`)."""
        if self._inproc:
            from . import inprocess
            db = inprocess._connection(self.token)
        else:  # (a node started beside this process stops with the connection that started it)
            db = Pondra(self.urls, self.token, timeout=self.timeout, headers=self._headers, ca=self._ca, retry_secs=self.retry_secs)
            db.token, db._basic = self.token, self._basic  # (never a token `pondra login` kept)
            db.owner = getattr(self, "owner", None)
        db.echo, db._unkept = self.echo, self._unkept
        return db

    def close(self):
        """End this connection's session (its temporary tables and views), and close the node
        `connect()` started for it: in this process when no other connection is open to it (and a lake
        in memory with it), or beside it, by closing its input (it hands the lake on at once), on every
        OS; it would stop the same way if Python were killed."""
        retry_secs, self.retry_secs = self.retry_secs, 0  # (a node that's gone isn't waited for here)
        if not self._inproc:  # (a reader or a watch left open: the node beside this process would wait for its request to end)
            for r in list(self._bodies):
                _cut(r)
        try:
            self._call("DELETE", f"/sessions/{self.session}")
        except Exception:
            pass  # (the node is gone, or never had one: an idle session ends by itself)
        p = getattr(self, "process", None)
        self.retry_secs = 0 if p else retry_secs  # (the node this connection started is gone with it: nothing to wait for)
        if p and p.poll() is None:
            import subprocess
            p.stdin.close()
            try:
                p.wait(15)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        if getattr(self, "_handle", None) is not None:  # (a node `open()` made here)
            from . import inprocess
            inprocess.close(self)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class Vars:
    """A connection's SQL variables (`db.vars`): `$day` is `db.vars.day` and `db.vars["day"]`."""

    def __init__(self, db):
        object.__setattr__(self, "_db", db)

    def keys(self):
        return [r["name"] for r in self._db._run("SELECT name FROM pondra.variables ORDER BY name").rows()]

    def __iter__(self):
        return iter(self.keys())

    def __len__(self):
        return len(self.keys())

    def __contains__(self, name):
        return name in self.keys()

    def __getitem__(self, name):
        _name(name)
        rows = self._db._run(f"SELECT getvariable({_literal(name)}) AS value, (SELECT count(*) FROM pondra.variables WHERE name = {_literal(name)}) AS n").rows()
        if not rows or not rows[0]["n"]:
            raise KeyError(f"no variable ${name} (DECLARE ${name} … = …, or db.vars.{name} = …)")
        return rows[0].get("value")

    def __setitem__(self, name, value):
        self._db._run(f"${_name(name)} = {_literal(value)}")

    def __delitem__(self, name):
        self._db._run(f"RESET VARIABLE {_name(name)}")

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        try:
            return self[name]
        except KeyError as e:
            raise AttributeError(e.args[0]) from None

    def __setattr__(self, name, value):
        self[name] = value

    def __delattr__(self, name):
        del self[name]

    def items(self):
        names = self.keys()
        if not names:
            return []
        row = self._db._run("SELECT " + ", ".join(f"getvariable({_literal(n)}) AS {_quote(n)}" for n in names)).rows()[0]
        return [(n, row.get(n)) for n in names]

    def __repr__(self):
        return repr(dict(self.items()))


def _name(name):
    """A variable's name, as `$name` writes it."""
    if not re.fullmatch(r"[A-Za-z_]\w*", str(name)):
        raise ValueError(f"a variable's name is a letter or _ then letters, digits or _: not {name!r}")
    return name


class Run:
    """A procedure started without waiting (`db.call(…, wait=False)`, SQL's `pondra.start`): its
    `id`, and its row of `pondra.runs` — running, ok or failed; its notices and error."""

    def __init__(self, db, id):
        self.db, self.id = db, id

    def status(self):
        rows = self.db._run("SELECT * FROM pondra.runs WHERE id = $id", {"id": self.id}).rows()
        return rows[0] if rows else {"id": self.id, "status": "starting"}

    def wait(self, timeout=None, every=0.2):
        """Its row once it has ended; a failed run raises its error."""
        deadline = None if timeout is None else time.time() + timeout
        while True:
            row = self.status()
            if row["status"] in ("ok", "failed"):
                if row["status"] == "failed":
                    raise RuntimeError(row.get("error"))
                return row
            if deadline is not None and time.time() > deadline:
                raise TimeoutError(f"run {self.id} is still {row['status']}")
            time.sleep(every)

    def __repr__(self):
        return f"<pondra Run {self.id}>"


def _params(params):
    """`name TYPE [DEFAULT value], …` from {name: type} or {name: (type, default)}."""
    import inspect
    out = []
    for k, t in (params or {}).items():
        t, default = t if isinstance(t, tuple) else (t, inspect.Parameter.empty)
        out.append(f"{k} {_sql_type_of(t) or t}" + ("" if default is inspect.Parameter.empty else f" DEFAULT {_literal(default)}"))
    return ", ".join(out)


def _with(options):
    # (0 is a value: `0 in (None, False, "")` is true, since 0 == False, so it is tested one way at a time)
    given = {k: v for k, v in options.items() if not (v is None or v is False or v == "")}
    return (" WITH (" + ", ".join(f"{k} = {_literal(v if not isinstance(v, (list, tuple)) else ', '.join(v))}" for k, v in given.items()) + ")") if given else ""


def _dollar(body):
    tag = "$pondra$" if "$pondra$" not in body else f"$p{uuid.uuid4().hex[:8]}$"
    return f"{tag}{body}{tag}"


def _sql_type_of(t):
    """A Python annotation's SQL type: str VARCHAR, int BIGINT, float DOUBLE, bool BOOLEAN, date
    DATE, datetime TIMESTAMP, bytes BYTEA, Decimal DECIMAL, list[T] T[], dict VARIANT; a SQL type
    as it is. None: no annotation, or one SQL has no type for (a pyarrow array: any value)."""
    import inspect
    import typing
    if t is None or t is inspect.Parameter.empty or t is inspect.Signature.empty:
        return None
    if isinstance(t, str):
        return t
    origin, args = typing.get_origin(t), typing.get_args(t)
    if origin in (list, tuple, set) or t in (list, tuple, set):
        inner = _sql_type_of(args[0]) if args else None
        return f"{inner}[]" if inner else "VARIANT"
    if origin is dict or t is dict:
        return "VARIANT"
    if args and type(None) in args:  # Optional[T]
        rest = [a for a in args if a is not type(None)]
        return _sql_type_of(rest[0]) if len(rest) == 1 else None
    known = {str: "VARCHAR", int: "BIGINT", float: "DOUBLE", bool: "BOOLEAN", bytes: "BYTEA"}
    if t in known:
        return known[t]
    import datetime
    import decimal
    return {datetime.datetime: "TIMESTAMP", datetime.date: "DATE", datetime.time: "TIME", decimal.Decimal: "DECIMAL(38, 10)"}.get(t)


def _parses(src):
    try:
        import ast
        ast.parse(src)
        return True
    except SyntaxError:
        return False


def _module_of(f, lambda_name="udf"):
    """A function written in a notebook (or a file) as a module the node can run: the imports,
    helper functions and constants it uses from where it is defined, then its own source (a lambda
    as a def called `lambda_name`). A class (a table function's) goes the same way, its methods' imports,
    helpers and constants with its own source, but not `analyze`, which runs here. Anything else it uses
    from there — a DataFrame, an open file, a connection — is refused, with the fix."""
    import ast
    import builtins
    import inspect
    import linecache
    import textwrap
    import types
    imports, consts, sources, done = [], [], [], set()

    def const(v, depth=0):
        if isinstance(v, (bool, int, str, bytes, type(None))) or isinstance(v, float) and v == v and abs(v) != float("inf"):
            return True
        if isinstance(v, (list, tuple, set, frozenset)) and depth < 8:
            return all(const(x, depth + 1) for x in v)
        return isinstance(v, dict) and depth < 8 and all(const(k, depth + 1) and const(x, depth + 1) for k, x in v.items())

    def used(code):
        names = set(code.co_names)
        for c in code.co_consts:
            if isinstance(c, types.CodeType):
                names |= used(c)
        return names

    def visit(fn, own=True):
        if inspect.isclass(fn):
            return visit_class(fn)
        if fn.__closure__:
            free = ", ".join(fn.__code__.co_freevars)
            raise TypeError(f"{fn.__name__} uses {free} from the function it is defined in, which can't go with it to the node: define it at the top level, and pass {free} as an argument")
        src = textwrap.dedent(inspect.getsource(fn))
        if fn.__name__ == "<lambda>":  # (PySpark's `F.udf(lambda s: …)`: a def of the same)
            text = src if _parses(src) else src.strip().rstrip(",").rstrip(")")
            args = list(fn.__code__.co_varnames[:fn.__code__.co_argcount])
            try:
                node = next(n for n in ast.walk(ast.parse(text)) if isinstance(n, ast.Lambda) and [a.arg for a in n.args.args] == args)
            except (StopIteration, SyntaxError):
                raise TypeError("this lambda's source can't be read: write it as a def") from None
            src = f"def {lambda_name}({ast.unparse(node.args)}):\n    return {ast.get_source_segment(text, node.body) or ast.unparse(node.body)}\n"
        node = next(n for n in ast.parse(src).body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)))
        signature = [node.args, node.returns] if node.returns else [node.args]  # (its annotations and defaults: read where it is defined)
        names = used(fn.__code__) | {n.id for part in signature for n in ast.walk(part) if isinstance(n, ast.Name)}
        for name in sorted(names):
            if name in done or name not in fn.__globals__ or name in ("pondra", "plpy", "con", fn.__name__):
                continue
            done.add(name)
            v = fn.__globals__[name]
            mod = getattr(v, "__module__", None)
            if isinstance(v, types.ModuleType):
                imports.append(f"import {v.__name__}" + (f" as {name}" if v.__name__ != name else ""))
            elif (inspect.isroutine(v) or inspect.isclass(v)) and mod and mod != fn.__module__ and getattr(sys.modules.get(mod), getattr(v, "__name__", ""), None) is v:
                imports.append(f"from {mod} import {v.__name__}" + (f" as {name}" if v.__name__ != name else ""))
            elif inspect.isfunction(v) and mod == fn.__module__:
                visit(v)  # (a helper of the notebook's: its source, and what it uses)
            elif inspect.isclass(v) and mod == fn.__module__:
                sources.append(textwrap.dedent(inspect.getsource(v)))
            elif const(v) and len(repr(v)) < 1 << 20:
                consts.append(f"{name} = {v!r}")
            elif name not in vars(builtins):
                raise TypeError(f"{fn.__name__} uses {name}, a {type(v).__name__} from where it is defined, which can't go with it to the node: "
                                f"pass it as an argument, or keep it in a table and read it there")
        if own:
            sources.append("\n".join(src.splitlines()[node.lineno - 1:]))  # (without its decorators)

    def visit_class(cls):
        done.add(cls.__name__)  # (a method that names its class doesn't add it again)
        fns = [getattr(m, "__func__", m) for m in vars(cls).values()]  # (a staticmethod's or classmethod's function)
        fns = [m for m in fns if inspect.isfunction(m)]
        for m in fns:
            if m.__name__ != "analyze":
                visit(m, own=False)
        # (inspect finds a class in a file only, not one a notebook's cell or a doctest made: its ClassDef is read from the
        # file of one of its methods, the one that holds that method's first line, without its decorators)
        code = fns[0].__code__
        lines = linecache.getlines(code.co_filename)
        node = next(n for n in ast.walk(ast.parse("".join(lines))) if isinstance(n, ast.ClassDef) and n.name == cls.__name__
                    and n.lineno <= code.co_firstlineno <= n.end_lineno)
        sources.append(textwrap.dedent("".join(lines[node.lineno - 1:node.end_lineno])))

    visit(f)
    head = "from __future__ import annotations  # (its annotations stay text: what they name needn't come along)\n"
    return head + "\n".join(dict.fromkeys(imports)) + "\n" + "\n".join(consts) + "\n\n" + "\n\n".join(sources) + "\n"


def connect(target=None, token=None, *, settings=None, **options):
    """The one way in to Pondra. `target` is:
    - none, or `":memory:"` as DuckDB spells it: a new lake in this process's memory, gone at close();
    - a folder, or a bucket's URL (s3://, gs://, az://): that lake;
    - `http://` or `https://` (or a list of them: any of a cluster's nodes): a node running somewhere,
      with a token (`token=`) or as a user (`user=`, `password=`; `options` are `Pondra`'s).
    A lake's node runs in this process (`inprocess.py`): no server, no second process. Its SQL may read
    files on this machine, its Python procedures run with this Python (`python=False`: none), it
    listens on 127.0.0.1 at `port=` (any free one if none: the console's, and other programs'), and
    `options` are its settings by name (`memory_gb=2` is PONDRA_MEMORY_GB), and `attach=` other lakes to
    read as `sales.orders` (`"sales=/data/sales"`, or a list of them). A process holds one such
    node, and the same lake connected again is another connection to it. Another lake connected while
    it is open gets a node of its own beside this process, which stops with it; so does every lake
    where this install has no library. The node closes with `close()`, or when Python exits.
    `settings` are the connection's session's, set by name as it opens, as `SET name = 'value'` sets
    them (`settings={"default_file_format": "parquet"}`): a value SET refuses closes it and says why."""
    if target is not None and not isinstance(target, (list, tuple)):
        target = os.fspath(target)
    if isinstance(target, (list, tuple)) or (target or "").startswith(("http://", "https://")):
        db = Pondra(target, token, **options)
    else:
        from . import inprocess
        db = inprocess.connect(target, token, **options)
    return _session_settings(db, settings)


_SETTING = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*")


def _session_settings(db, settings):
    """`connect(…, settings={…})`: each SET for the connection's session, in order. A name that isn't one, or a value
    SET refuses, closes the connection and is raised."""
    try:
        for name, value in (settings or {}).items():
            if not isinstance(name, str) or not _SETTING.fullmatch(name):
                raise ValueError(f"settings: {name!r} isn't a setting's name (letters, digits and _, dotted: default_file_format, datafusion.execution.batch_size)")
            text = "true" if value is True else "false" if value is False else str(value)
            db.sql(f"SET {name} = '{text.replace(chr(39), chr(39) * 2)}'")
    except BaseException:
        db.close()
        raise
    return db


def local(dir="lake", port=None, token=None, flags=(), timeout=120, python=True):
    """`connect(dir)` before 0.34: a node on a lake here, in a process of its own. It goes at 1.0."""
    warnings.warn("pondra.local() goes at 1.0: pondra.connect(dir) opens the lake, its node in this process", DeprecationWarning, stacklevel=2)
    return _child(dir, port, token, flags, timeout, python)


def _child(dir="lake", port=None, token=None, flags=(), timeout=120, python=True, env=None):
    """Start a node on a lake here — a folder, s3://bucket/prefix, or `:memory:` — in a process of its own,
    and connect to it. It stops when Python exits, or with `close()`; a folder's or a bucket's lake stays.
    Its SQL may read files on this machine (`SELECT * FROM 'jan.csv'`), as DuckDB's may, and its Python
    procedures run with this Python (`python=False`: none). `flags`: more `pondra serve` options, such as
    `["--memory-gb", "2"]`; `env`: settings by their variables' names."""
    import subprocess, tempfile
    port, owner = port or _free_port(), uuid.uuid4().hex
    log = os.path.join(tempfile.gettempdir(), f"pondra-{port}.log")
    with open(log, "ab") as err:
        args = [binary(), "serve", "--dir", dir, "--addr", f"127.0.0.1:{port}", "--stop-with-stdin", *(["--python", sys.executable] if python else []), *flags]
        here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # (so its procedures import this very package)
        env = {**os.environ, **(env or {}), "PONDRA_OWNER_KEY": owner, "PYTHONPATH": os.pathsep.join(p for p in (here, os.environ.get("PYTHONPATH")) if p)}
        proc = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=err, env=env)
    db = Pondra(f"http://127.0.0.1:{port}", token, retry_secs=0)
    db.process, db.owner, db.token, deadline = proc, owner, token, time.time() + timeout  # (its key, never a token `pondra login` kept)
    while True:
        try:
            stats = db._call("GET", "/stats")
            db.retry_secs = 60
            break
        except (OSError, RuntimeError):
            if proc.poll() is not None or time.time() > deadline:
                db.close()
                raise RuntimeError(f"the node didn't start{_last_said(log)}; its log: {log}") from None
            time.sleep(0.05)
    try:
        ours = json.loads(stats).get("owner")  # (asked with our key; a node from before this check doesn't say: accepted)
    except (ValueError, AttributeError):
        ours = None
    if ours is False:
        # Another node answers on this port: ours failed to bind it. Stop ours (it may still be starting) and
        # don't use the other one, whose lake isn't the one asked for. (Not db.close(): that would reach it.)
        if proc.poll() is None:
            proc.stdin.close()  # (closing its input stops it, as close() does)
            try:
                proc.wait(15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        raise RuntimeError(f"127.0.0.1:{port} is another node's, not the one this started (it failed to listen there); its log: {log}")
    atexit.register(db.close)
    return db


def _last_said(log):
    """": " and the last error in a node's log, else its last line that says something, or nothing."""
    try:
        with open(log, encoding="utf-8", errors="replace") as f:
            said = [line.strip() for line in f if line.strip()]
    except OSError:
        said = []
    said = [line for line in said if line.lower().startswith("error: ")] or said  # (a wrong flag's error has its help after it)
    return f": {re.sub('(?i)^error: ', '', said[-1])}" if said else ""


def binary():
    """The `pondra` executable: $PONDRA_BIN, the one pip installed with this package, or on PATH."""
    import sysconfig
    name = "pondra.exe" if os.name == "nt" else "pondra"
    places = [os.environ.get("PONDRA_BIN")]
    for scheme in (None, f"{os.name}_user", "osx_framework_user"):
        try:
            places.append(os.path.join(sysconfig.get_path("scripts", scheme) if scheme else sysconfig.get_path("scripts"), name))
        except KeyError:
            pass
    found = next((p for p in places if p and os.path.isfile(p)), None)
    if not found:
        import shutil  # (the last resort: a pondra on PATH)
        found = shutil.which(name)
    if not found:
        raise RuntimeError("no pondra binary: pip install pondra (it ships one), or set PONDRA_BIN")
    return found


def _in_url(text, safe="/"):
    """`text` as a part of a URL."""
    if re.fullmatch("[A-Za-z0-9_.~-]+", text):  # (as most are: nothing to import for them)
        return text
    import urllib.parse
    return urllib.parse.quote(text, safe=safe)


def _free_port():
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _code(sql):
    """SQL without its strings and comments, and its last `;`."""
    return re.sub(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|\$(\w*)\$.*?\$\1\$|--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S).strip().rstrip(";")


def _is_query(sql):
    """One statement that returns rows (so it can wait): SELECT, WITH, VALUES, SHOW, DESCRIBE… A `pondra.start('p')` runs
    now: it starts something, once, and the node reads it only as a statement of its own."""
    text = _code(sql)
    return ";" not in text and not re.search(r"(?i)\bpondra\s*\.\s*start\s*\(", text) and re.match(r"(?i)\(*\s*(select|with|values|from|table|show|describe|desc|explain)\b", text) is not None


class At:
    """A database read as of one moment (`Pondra.at`): every table a query reads is read at that commit."""

    def __init__(self, db, **moment):
        self._db, self._moment = db, moment

    def sql(self, query, **names):
        """A query as it was at the moment, as a frame (names as `Pondra.sql` takes them)."""
        return self._db._sql(_at_query(query, **self._moment), None, names, sys._getframe(1))

    def table(self, name):
        """A table (or view) as it was at the moment."""
        return Frame(self._db, f"SELECT * FROM {name} AT ({_at_clause(**self._moment)})")


def _at_clause(version=None, timestamp=None, offset=None):
    """`VERSION => n`, `TIMESTAMP => '…'` or `OFFSET => -seconds`: exactly one moment. An offset is seconds back, as
    `pondra sql --at -30` reads them, so it is written negative, SQL's way (12-05 audit M10); a version is a whole number.
    Each is written in digits, however big: a version given as an int or a string of digits as it is (12-06 audit L3)."""
    given = [(k, v) for k, v in (("VERSION", version), ("TIMESTAMP", timestamp), ("OFFSET", offset)) if v is not None]
    if len(given) != 1:
        raise ValueError("at() takes one of version, timestamp or offset")
    kind, value = given[0]
    if kind == "TIMESTAMP":
        return f"TIMESTAMP => '{str(value).replace(chr(39), chr(39) * 2)}'"
    try:
        n = float(value) if not isinstance(value, bool) else math.nan
    except (TypeError, ValueError):
        n = math.nan
    if not math.isfinite(n) or n < 0 or (kind == "VERSION" and not n.is_integer()):
        raise ValueError(f"at(): {'version is a whole number' if kind == 'VERSION' else 'offset is seconds back'}, 0 or more, not {value!r}")
    if kind == "OFFSET":
        return f"OFFSET => -{f'{n:.6f}'.rstrip('0').rstrip('.')}"
    return f"VERSION => {value if isinstance(value, int) else int(str(value).strip()) if str(value).strip().isdigit() else int(n)}"


def _at_query(sql, version=None, timestamp=None, offset=None):
    """The query read as of one moment: `SELECT * FROM (sql) AT (VERSION => n) AS q`. Only a query: a statement, or
    several, is refused (0A000)."""
    text = re.sub(r"[\s;]+$", "", sql)
    code = _code(text)
    if ";" in code or re.match(r"(?i)\(*\s*(select|with|values|from|table)\b", code) is None:
        raise PondraError("AT reads a query (SELECT, WITH, VALUES, FROM or TABLE) as of a moment, not this statement", sqlstate="0A000")
    return f"SELECT * FROM ({text}\n) AT ({_at_clause(version, timestamp, offset)}) AS q"  # (on its own line: a query ending in a -- comment)


def _changes(sql):
    """One INSERT, UPDATE, DELETE or MERGE (a job makes sending it again harmless)."""
    text = _code(sql)
    return ";" not in text and re.match(r"(?i)\s*(insert|update|delete|merge)\b", text) is not None


def _missing(error):
    """The table a planning error says isn't there (its last part), if that's what it says."""
    m = re.search(r"table '([^']+)' not found", str(error))
    return m and "transaction is aborted" not in str(error) and m.group(1).split(".")[-1]


def _attach(name, value, views, sent, params):
    """A Python name for a statement that runs now: a frame is its query (the node puts it in
    place), data is sent along."""
    if isinstance(value, Frame):
        views[name] = value.sql
        sent.update(value._sent)
        params.update(value._params)
    else:
        sent[name] = _arrow(value)


def _pandas(v):
    """pandas' own data, or a subclass of it (a GeoDataFrame)."""
    return any(c.__module__.split(".")[0] == "pandas" for c in type(v).__mro__)


def _locals(frame):
    """The local names a call in `frame` sees. (Before Python 3.12 a comprehension runs in a frame of its own, inside its function's.)"""
    seen = frame.f_locals
    while frame.f_code.co_name in ("<listcomp>", "<setcomp>", "<dictcomp>"):
        frame = frame.f_back
        seen = {**frame.f_locals, **seen}
    return seen


def _data(v):
    """pandas, Polars or Arrow data, or another library's that gives an Arrow stream: what SQL may name by its Python name. Not what is
    read only once (pyarrow's reader of batches, an iterator): a frame may run again."""
    if _pandas(v) or type(v).__module__.split(".")[0] in ("polars", "pyarrow"):
        return hasattr(v, "__len__") or type(v).__name__ == "LazyFrame"
    return hasattr(type(v), "__arrow_c_stream__") and not hasattr(type(v), "__next__")


def _of_rows(rows):
    """Dicts as an Arrow table of every key any of them has (pyarrow reads the names off the first alone, and drops the rest)."""
    import pyarrow as pa
    names = dict.fromkeys(k for r in rows for k in r)
    return pa.Table.from_pylist([{**names, **rows[0]}, *rows[1:]] if rows else [])


def _arrow(data):
    import pyarrow as pa
    if isinstance(data, (list, tuple)):
        return _of_rows(list(data))
    if type(data).__name__ == "LazyFrame":
        data = data.collect()
    if hasattr(data, "to_arrow"):  # Polars
        return data.to_arrow()
    if isinstance(data, (pa.Table, pa.RecordBatch)):
        return data
    if hasattr(data, "__arrow_c_stream__") and not _pandas(data):  # (pandas' own stream has its index too)
        return pa.RecordBatchReader.from_stream(data).read_all()
    return pa.Table.from_pandas(data, preserve_index=False)


def _closing(reader):
    """A pyarrow reader whose `close()` (and `with`) lets go of what it reads from. One over a Python source only marks nothing: read
    through Arrow's C stream, closing it releases the stream, and the source with it."""
    import pyarrow as pa
    return pa.RecordBatchReader.from_stream(reader)


def _names_python(frame, temporary=()):
    """Whether a frame's SQL may name data or a frame of the Python it was written in, or one of the connection's
    `temporary` views: found only when it runs (`_finding`)."""
    text = frame.sql if "spark_sql(" in frame.sql else _code(frame.sql)  # (PySpark's own SQL is a string in ours)
    words = set(re.findall(r"\w+", text.lower()))
    return not words.isdisjoint(temporary) or any(k.lower() in words and (isinstance(v, Frame) or _data(v)) for where in frame._scopes for d in where for k, v in list(d.items()))


def _bound(frame, name, value):
    """`frame`, with `name` standing for a frame (a CTE before its steps) or for data (sent with it)."""
    keep = dict(rel=frame._rel, table=frame._table, order=frame._order)
    if not isinstance(value, Frame):
        return frame._with(frame._query, frame._ctes, sent={**frame._sent, name: _arrow(value)}, **keep)
    ctes = {**value._ctes, **({name: value._query} if value._query != f"SELECT * FROM {name}" else {}), **frame._ctes}  # (before the steps that read it)
    kw = dict(params={**value._params, **frame._params}, sent={**value._sent, **frame._sent}, scopes=frame._scopes + value._scopes)
    return frame._with(frame._query, ctes, **keep, **kw)


def _param(v):
    """A parameter for the node: JSON's own values as they are, a list by its items, anything else as the SQL `_literal`
    writes (a float that isn't finite too: JSON has no NaN)."""
    t = type(v)
    if t in _AS_IS or t is float and math.isfinite(v): return v
    if isinstance(v, (list, tuple)) and not _is_span(v): return [_param(x) for x in v]
    plain = _plain(v)
    return {"sql": _literal(v)} if type(plain) is t else _param(plain)  # (the type, not `is`: a longdouble's item() is a new longdouble)


def _json_value(v):
    """What JSON has no spelling for, as `/append` reads it: a date, a time, a decimal, a UUID or an address as its text, bytes in
    hexadecimal, an interval in microseconds, a set as a list, and a numpy scalar, an Enum or pandas' NA as `_plain` has them."""
    plain = _plain(v)
    if type(plain) is not type(v):
        return _json_numbers(plain)
    if isinstance(v, (datetime.date, datetime.time)):
        return v.isoformat()
    if isinstance(v, (bytes, bytearray, memoryview)):
        return bytes(v).hex()
    if isinstance(v, datetime.timedelta):
        return f"{v // datetime.timedelta(microseconds=1)} microseconds"
    if isinstance(v, (decimal.Decimal, uuid.UUID)) or type(v).__module__ == "ipaddress":
        return str(v)
    if isinstance(v, (set, frozenset)):
        return list(v)
    raise TypeError(f"append: {v!r} ({type(v).__name__}) is no value of a row")


def _json_numbers(v):
    """`v` with the floats JSON has no spelling for (NaN, the infinities) as their text."""
    if isinstance(v, float) and not math.isfinite(v):
        return str(v)
    if isinstance(v, dict):
        return {k: _json_numbers(x) for k, x in v.items()}
    return [_json_numbers(x) for x in v] if isinstance(v, (list, tuple)) else v


def _encode(data, inproc=False):
    """Rows as `/append` reads them, with their content type: a list of dicts as JSON, tables as an Arrow stream, or (`inproc`: the
    node is in this process) as they lie in memory."""
    if isinstance(data, (list, tuple)):
        text = json.JSONEncoder(default=_json_value, allow_nan=False, check_circular=False).encode
        # (one list is half the work of a text a row; a node of another version, over HTTP, may take no list: before 0.91.0)
        written = text if inproc else lambda rows: "\n".join(map(text, rows))
        try:
            body = written(data)
        except ValueError:  # (NaN or an infinity among them: looked for only then)
            body = written(_json_numbers(data))
        return body.encode(), "application/json" if inproc else "application/x-ndjson"
    import pyarrow as pa
    data = _arrow(data)
    if inproc:
        return _Rows(b"", [data]), "application/vnd.apache.arrow.stream"
    buf = io.BytesIO()
    with pa.ipc.new_stream(buf, data.schema) as w:
        w.write(data) if isinstance(data, pa.RecordBatch) else w.write_table(data)
    return buf.getvalue(), "application/vnd.apache.arrow.stream"
