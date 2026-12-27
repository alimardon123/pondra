"""A method for each of SQL's statements that manage a lake: `db.create_table(…)`, `db.grant(…)`, `db.show_tables()`.
A method has the statement's own words for its name, and its options are the statement's. It writes the statement and
runs it, so everything the node checks or refuses is the same by both ways. The methods are made from
tools/statement_verbs.json, JavaScript's (js/statements.js) from the same lines; above them is what they are made of."""
import re

from .frame import _WORD, _literal, _quote, _table_name, _value, sql_type


def _statement(template, **values):
    """The statement: each `{name}` filled, and a `[…]` group left out unless each value in it is given."""
    def fill(text):
        return re.sub(r"\{(\w+)\}", lambda m: needed(m.group(1)), text)

    def needed(name):
        if values[name] is None:
            raise ValueError(f"{name.rstrip('_')}: it needs a value here")
        return values[name]

    def group(m):
        given = all(values[n] is not None for n in re.findall(r"\{(\w+)\}", m.group(1)))
        return fill(m.group(1)) if given else ""
    # (split at the groups first, so a "[" in a value is never read as one)
    return "".join(group(m) if (m := re.fullmatch(r"\[(.*)\]", part)) else fill(part) for part in re.split(r"(\[[^]]*\])", template))


def _one(*groups):
    """Of these groups of arguments, one is given: a statement holds one change."""
    given = [g for g in groups if any(v is not None and v is not False for v in g.values())]
    if len(given) != 1:
        raise ValueError(f"give {'one' if given else 'at least one'} of " + ", or ".join(" and ".join(g) for g in groups))


def _several(v):
    return [v] if isinstance(v, str) else list(v)


def _given(kind):
    """A kind of argument: None stays None, for a group that is left out."""
    return lambda v: None if v is None else kind(v)


def _type(t):
    return t if isinstance(t, str) else sql_type(t)  # (SQL's own word as it is: "INT" is 32 bits, where Python's `int` is a BIGINT)


# ---- the kinds of arguments: each a value as the text of SQL, or a list of texts for an ALTER that says its words with each
# (None when it isn't given)

_table = _given(_table_name)  # (`orders`, `sales.orders`)
_tables = _given(lambda v: ", ".join(map(_table_name, _several(v))))
_name = _given(_quote)  # (one name, as it is: a user, a role, a tag)
_names = _given(lambda v: ", ".join(_quote(n) for n in _several(v)))
_drops = _given(lambda v: [_quote(n) for n in _several(v)])
_adds = _given(lambda v: [f"{_quote(n)} {_type(t)}" for n, t in v.items()])
_columns = _given(lambda v: ", ".join(_adds(v)))
_types = _given(lambda v: [f"{_quote(n)} TYPE {_type(t)}" for n, t in v.items()])
_defaults = _given(lambda v: [f"{_quote(n)} SET DEFAULT {d if isinstance(d, str) else _value(d)}" for n, d in v.items()])
_renames = _given(lambda v: [f"{_quote(old)} TO {_quote(new)}" for old, new in v.items()])
_text = _given(lambda v: _literal(str(v)))
_nullable = _literal
_sql = _given(str)
_superuser = _given(lambda v: "SUPERUSER" if v else "NOSUPERUSER")
_access = _given(lambda v: "READ ONLY" if v else "READ WRITE")
_branch = _given(lambda v: f"WRITES TO BRANCH EXPIRING {_literal(v)}" if isinstance(v, str) else "WRITES TO BRANCH" if v else "NO WRITES TO BRANCH")
_equals = _given(lambda v: ", ".join(f"{_quote(c)} = {_literal(x)}" for c, x in v.items()))
_tags = _given(lambda v: ", ".join(_literal(k) if t is None else f"{_literal(k)} = {_literal(t)}" for k, t in v.items()))


@_given
def _number(v):
    if not re.fullmatch(r"\d+", str(v)):
        raise ValueError(f"{v}: a whole number is meant here")
    return str(v)


@_given
def _moves(v):
    """Where a column goes: `{"city": "first"}`, `{"city": "after id"}`. A statement moves one."""
    if len(v) != 1:
        raise ValueError("move_column: one column a call")
    (name, place), = v.items()
    after = re.match(r"(?i)after\s+(\S.*)$", place)
    if not after and place.strip().lower() != "first":
        raise ValueError(f"{place!r}: `first`, or `after` and a column's name")
    return f"{_quote(name)} AFTER {_quote(after.group(1))}" if after else f"{_quote(name)} FIRST"


def _about(v, kind):
    """What a comment is on: a table and the like by name; a column of one, `orders.Amount`, its own name as it is."""
    table, dot, column = v.rpartition(".")
    return f"{_table_name(table)}.{column if column.startswith(chr(34)) else _quote(column)}" if dot and kind.strip().lower() == "column" else _table_name(v)


def _flag(v):
    return "" if v else None


@_given
def _words(v):
    """Words of SQL's own (`select`, `all privileges`, `s3`), never quoted, so nothing else is let through."""
    for w in (words := [w.strip() for part in _several(v) for w in part.split(",")]):
        if not re.fullmatch(r"\w+( \w+)*", w):
            raise ValueError(f"{w!r}: a word of SQL's is meant here, or several")
    return ", ".join(words)


@_given
def _object(v):
    """What a grant is on: a table, or `schema sales`, `all tables in schema sales`, `share acme`."""
    kind = re.match(r"(?i)(all \w+ in schema|table|schema|sequence|database|share|secret|connection)\s+(?=\S)", v)
    return f"{kind.group(1).upper()} {_table_name(v[kind.end():])}" if kind else _table_name(v)


@_given
def _grantee(v):
    """Users and roles; `public`, which is everyone; `recipient acme`, whom a share is for."""
    def one(n):
        if n.lower() == "public":
            return "PUBLIC"
        return f"RECIPIENT {_quote(n.split(None, 1)[1])}" if re.match(r"(?i)recipient\s+\S", n) else _quote(n)
    return ", ".join(one(n) for n in _several(v))


def _pairs(options, between):
    out = []
    for k, v in options.items():
        if not _WORD.match(k):
            raise ValueError(f"{k!r}: not the name of an option")
        if v is None:
            continue
        # (these are lists of columns, expressions or formats, which SQL reads from one text)
        v = ", ".join(v) if k in ("partition_by", "cluster_by", "order_by", "publish") and not isinstance(v, str) else v
        out.append(f"{k}{between}{_literal(v)}")
    return ", ".join(out) or None


def _settings(v):
    return _pairs(v or {}, " = ")


def _options(v):
    return _pairs(v or {}, " ")


def _actions(*actions):
    """An ALTER's changes, a comma between them."""
    return ", ".join(words.replace("{}", one) for words, v in actions if v is not None for one in ([v] if isinstance(v, str) else v))


class Statements:
    """The methods `Pondra` has for SQL's statements."""

    # --- methods from tools/statement_verbs.json (tools/statement_verbs.py --write): don't edit by hand ---
    def create_table(self, name, columns, *, primary_key=None, if_not_exists=False, replace=False, **options):
        """A new, empty table: `columns` maps each name to its SQL type and what follows it. Every other option is one of `WITH`'s:
        partition_by, order_by, retention, ttl, file_format …
        `db.create_table("orders", {"id": "BIGINT", "amount": "DECIMAL(10, 2) NOT NULL"}, primary_key="id")`"""
        return self._run(_statement("CREATE[ OR REPLACE{replace}] TABLE[ IF NOT EXISTS{if_not_exists}] {name} ({columns}[, PRIMARY KEY ({primary_key})])[ WITH ({options})]", name=_table(name), columns=_columns(columns), primary_key=_names(primary_key), if_not_exists=_flag(if_not_exists), replace=_flag(replace), options=_settings(options)))

    def clone_table(self, name, source, *, shallow=False, if_not_exists=False):
        """A new table `name` that starts as a copy of `source`, with none of its files copied until one of them changes."""
        return self._run(_statement("CREATE TABLE[ IF NOT EXISTS{if_not_exists}] {name}[ SHALLOW{shallow}] CLONE {source}", name=_table(name), source=_table(source), shallow=_flag(shallow), if_not_exists=_flag(if_not_exists)))

    def alter_table(self, name, *, if_exists=False, add_column=None, drop_column=None, rename_column=None, alter_type=None, set_default=None, drop_default=None, set_not_null=None, drop_not_null=None, add_constraint=None, drop_constraint=None, move_column=None, rename_constraint=None, validate_constraint=None, rename_to=None, set_schema=None, set=None, reset=None, set_tags=None, unset_tag=None):
        """Changes a table. In one call, any of `add_column`, `drop_column`, `rename_column`, `alter_type`, `set_default` (a value is SQL,
        or `lit(…)`), `drop_default`, `set_not_null`, `drop_not_null`, `add_constraint` (each name with its SQL), `drop_constraint`, `set`
        and `reset`; or one of `move_column` (`first`, or `after id`), `rename_constraint`, `validate_constraint`, `rename_to`,
        `set_schema`, `set_tags` and `unset_tag`. A tag with no value is null.
        `db.alter_table("orders", add_column={"note": "TEXT"}, rename_column={"qty": "quantity"}, set={"retention": "7 days"})`"""
        _one(dict(add_column=add_column, drop_column=drop_column, rename_column=rename_column, alter_type=alter_type, set_default=set_default, drop_default=drop_default, set_not_null=set_not_null, drop_not_null=drop_not_null, add_constraint=add_constraint, drop_constraint=drop_constraint, set=set, reset=reset), dict(move_column=move_column), dict(rename_constraint=rename_constraint), dict(validate_constraint=validate_constraint), dict(rename_to=rename_to), dict(set_schema=set_schema), dict(set_tags=set_tags), dict(unset_tag=unset_tag))
        return self._run(_statement("ALTER TABLE[ IF EXISTS{if_exists}] {name} {actions}", name=_table(name), if_exists=_flag(if_exists), actions=_actions(("ADD COLUMN {}", _adds(add_column)), ("DROP COLUMN {}", _drops(drop_column)), ("RENAME COLUMN {}", _renames(rename_column)), ("ALTER COLUMN {}", _types(alter_type)), ("ALTER COLUMN {}", _defaults(set_default)), ("ALTER COLUMN {} DROP DEFAULT", _drops(drop_default)), ("ALTER COLUMN {} SET NOT NULL", _drops(set_not_null)), ("ALTER COLUMN {} DROP NOT NULL", _drops(drop_not_null)), ("ADD CONSTRAINT {}", _adds(add_constraint)), ("DROP CONSTRAINT {}", _drops(drop_constraint)), ("ALTER COLUMN {}", _moves(move_column)), ("RENAME CONSTRAINT {}", _renames(rename_constraint)), ("VALIDATE CONSTRAINT {}", _name(validate_constraint)), ("RENAME TO {}", _table(rename_to)), ("SET SCHEMA {}", _name(set_schema)), ("SET ({})", _settings(set)), ("RESET ({})", _words(reset)), ("SET TAGS ({})", _tags(set_tags)), ("UNSET TAG {}", _names(unset_tag)))))

    def drop_table(self, name, *, if_exists=False, cascade=False, purge=False):
        """Drops a table, or a list of them in one commit; `undrop_table` brings it back. `cascade`: the views that read it too. `purge`:
        its files now, so nothing brings it back."""
        return self._run(_statement("DROP TABLE[ IF EXISTS{if_exists}] {name}[ CASCADE{cascade}][ PURGE{purge}]", name=_tables(name), if_exists=_flag(if_exists), cascade=_flag(cascade), purge=_flag(purge)))

    def undrop_table(self, name):
        """Brings a dropped table back, with its rows."""
        return self._run(_statement("UNDROP TABLE {name}", name=_table(name)))

    def truncate_table(self, name):
        """Empties a table."""
        return self._run(_statement("TRUNCATE TABLE {name}", name=_table(name)))

    def restore_table(self, name, *, version=None, timestamp=None):
        """Puts a table's rows back as they were at a `version` or at a `timestamp`, in one change that can itself be undone.
        `db.restore_table("orders", version=12)`"""
        _one(dict(version=version), dict(timestamp=timestamp))
        return self._run(_statement("RESTORE TABLE {name} TO [VERSION AS OF {version}][TIMESTAMP AS OF {timestamp}]", name=_table(name), version=_number(version), timestamp=_text(timestamp)))

    def copy_into(self, table, source, **options):
        """Loads files into a table, each file once however often it is called: a path, a folder or a pattern, in a bucket too. The
        options are the reader's (`format`, `header` …); `force` loads files again.
        `db.copy_into("orders", "s3://shop/in/*.csv", format="csv", header=True)`"""
        return self._run(_statement("COPY INTO {table} FROM {source}[ ({options})]", table=_table(table), source=_text(source), options=_options(options)))

    def comment_on(self, kind, name, comment):
        """Says in words what something is; with no comment, takes the words away.
        `db.comment_on("column", "orders.amount", "In euros, with tax")`"""
        return self._run(_statement("COMMENT ON {kind} {name} IS {comment}", kind=_words(kind), name=_about(name, kind), comment=_nullable(comment)))

    def drop_view(self, name, *, if_exists=False, cascade=False):
        """Drops a view (`drop_materialized_view` a materialized one)."""
        return self._run(_statement("DROP VIEW[ IF EXISTS{if_exists}] {name}[ CASCADE{cascade}]", name=_table(name), if_exists=_flag(if_exists), cascade=_flag(cascade)))

    def alter_view(self, name, *, if_exists=False, rename_to=None, set_schema=None, set=None, reset=None, set_tags=None, unset_tag=None):
        """Changes a view: one of `rename_to`, `set_schema`, `set`, `reset`, `set_tags` and `unset_tag`.
        `db.alter_view("sales", set={"label": "Sales by day"})`"""
        _one(dict(rename_to=rename_to), dict(set_schema=set_schema), dict(set=set), dict(reset=reset), dict(set_tags=set_tags), dict(unset_tag=unset_tag))
        return self._run(_statement("ALTER VIEW[ IF EXISTS{if_exists}] {name} {actions}", name=_table(name), if_exists=_flag(if_exists), actions=_actions(("RENAME TO {}", _table(rename_to)), ("SET SCHEMA {}", _name(set_schema)), ("SET ({})", _settings(set)), ("RESET ({})", _words(reset)), ("SET TAGS ({})", _tags(set_tags)), ("UNSET TAG {}", _names(unset_tag)))))

    def drop_materialized_view(self, name, *, if_exists=False, cascade=False):
        """Drops a materialized view and the rows it keeps."""
        return self._run(_statement("DROP MATERIALIZED VIEW[ IF EXISTS{if_exists}] {name}[ CASCADE{cascade}]", name=_table(name), if_exists=_flag(if_exists), cascade=_flag(cascade)))

    def alter_materialized_view(self, name, *, if_exists=False, suspend=False, resume=False, detach=False, rename_to=None, set_schema=None, set=None, reset=None, set_tags=None, unset_tag=None):
        """Changes a materialized view: one of `suspend`, `resume`, `detach` (a table of its own from now on), `rename_to`, `set_schema`,
        `set`, `reset`, `set_tags` and `unset_tag`.
        `db.alter_materialized_view("by_day", set={"lateness": "1 minute"})`"""
        _one(dict(suspend=suspend), dict(resume=resume), dict(detach=detach), dict(rename_to=rename_to), dict(set_schema=set_schema), dict(set=set), dict(reset=reset), dict(set_tags=set_tags), dict(unset_tag=unset_tag))
        return self._run(_statement("ALTER MATERIALIZED VIEW[ IF EXISTS{if_exists}] {name} {actions}", name=_table(name), if_exists=_flag(if_exists), actions=_actions(("SUSPEND", _flag(suspend)), ("RESUME", _flag(resume)), ("DETACH", _flag(detach)), ("RENAME TO {}", _table(rename_to)), ("SET SCHEMA {}", _name(set_schema)), ("SET ({})", _settings(set)), ("RESET ({})", _words(reset)), ("SET TAGS ({})", _tags(set_tags)), ("UNSET TAG {}", _names(unset_tag)))))

    def refresh_materialized_view(self, name):
        """Works a materialized view out now, one with a schedule too."""
        return self._run(_statement("REFRESH MATERIALIZED VIEW {name}", name=_table(name)))

    def create_schema(self, name, *, if_not_exists=False):
        """A new schema."""
        return self._run(_statement("CREATE SCHEMA[ IF NOT EXISTS{if_not_exists}] {name}", name=_table(name), if_not_exists=_flag(if_not_exists)))

    def drop_schema(self, name, *, if_exists=False, cascade=False):
        """Drops a schema; `cascade`: everything in it too."""
        return self._run(_statement("DROP SCHEMA[ IF EXISTS{if_exists}] {name}[ CASCADE{cascade}]", name=_table(name), if_exists=_flag(if_exists), cascade=_flag(cascade)))

    def undrop_schema(self, name):
        """Brings a dropped schema back, with what was in it."""
        return self._run(_statement("UNDROP SCHEMA {name}", name=_table(name)))

    def alter_schema(self, name, *, set=None, reset=None, set_tags=None, unset_tag=None):
        """Changes what is said of a schema: one of `set`, `reset`, `set_tags` and `unset_tag`.
        `db.alter_schema("sales", set={"instructions": "Amounts are in euros"})`"""
        _one(dict(set=set), dict(reset=reset), dict(set_tags=set_tags), dict(unset_tag=unset_tag))
        return self._run(_statement("ALTER SCHEMA {name} {actions}", name=_table(name), actions=_actions(("SET ({})", _settings(set)), ("RESET ({})", _words(reset)), ("SET TAGS ({})", _tags(set_tags)), ("UNSET TAG {}", _names(unset_tag)))))

    def create_database(self, name, *, clone=None, location=None, if_not_exists=False):
        """A new database; with `clone` it starts as a copy of another (a branch), and no file is copied.
        `db.create_database("dev", clone="prod")`"""
        return self._run(_statement("CREATE DATABASE[ IF NOT EXISTS{if_not_exists}] {name}[ LOCATION {location}][ CLONE {clone}]", name=_table(name), clone=_table(clone), location=_text(location), if_not_exists=_flag(if_not_exists)))

    def drop_database(self, name, *, if_exists=False, purge=False):
        """Drops a database. `purge`: its files now too, so nothing brings it back."""
        return self._run(_statement("DROP DATABASE[ IF EXISTS{if_exists}] {name}[ PURGE{purge}]", name=_table(name), if_exists=_flag(if_exists), purge=_flag(purge)))

    def undrop_database(self, name):
        """Brings a dropped database back."""
        return self._run(_statement("UNDROP DATABASE {name}", name=_table(name)))

    def attach(self, source, name, **options):
        """Another lake, or a Delta, Iceberg or Kafka source, read here as the database `name`."""
        return self._run(_statement("ATTACH {source} AS {name}[ ({options})]", source=_text(source), name=_table(name), options=_options(options)))

    def detach(self, name, *, if_exists=False):
        """Lets go of an attached database; its data stays where it is."""
        return self._run(_statement("DETACH[ IF EXISTS{if_exists}] {name}", name=_table(name), if_exists=_flag(if_exists)))

    def backup_database(self, place, *, name=None, **options):
        """A backup of this database (or of `name`) at a folder or a bucket's address; the next one there copies only what is new."""
        return self._run(_statement("BACKUP DATABASE[ {name}] TO {place}[ WITH ({options})]", place=_text(place), name=_table(name), options=_settings(options)))

    def create_user(self, name, *, password=None, superuser=False, if_not_exists=False, max_queries=None, statement_timeout=None, max_rows=None, max_memory=None, measure_checks=None, read_only=None, writes_to_branch=None):
        """A user who signs in with a name and a password. Its limits: `max_queries`, `statement_timeout` (`5 minutes`), `max_rows` and
        `max_memory` (`2 GB`), 0 for none; `measure_checks` is `error`, `notice` or `off`; `read_only`; `writes_to_branch`, true or how
        long a branch is kept (`1 day`)."""
        return self._run(_statement("CREATE USER[ IF NOT EXISTS{if_not_exists}] {name}[ PASSWORD {password}][ SUPERUSER{superuser}][ MAX_QUERIES {max_queries}][ STATEMENT_TIMEOUT {statement_timeout}][ MAX_ROWS {max_rows}][ MAX_MEMORY {max_memory}][ MEASURE_CHECKS {measure_checks}][ {read_only}][ {writes_to_branch}]", name=_name(name), password=_text(password), superuser=_flag(superuser), if_not_exists=_flag(if_not_exists), max_queries=_number(max_queries), statement_timeout=_text(statement_timeout), max_rows=_number(max_rows), max_memory=_text(max_memory), measure_checks=_words(measure_checks), read_only=_access(read_only), writes_to_branch=_branch(writes_to_branch)))

    def alter_user(self, name, *, password=None, superuser=None, max_queries=None, statement_timeout=None, max_rows=None, max_memory=None, measure_checks=None, read_only=None, writes_to_branch=None):
        """A new password for a user, whether they are a superuser, or the limits `create_user` takes."""
        return self._run(_statement("ALTER USER {name}[ PASSWORD {password}][ {superuser}][ MAX_QUERIES {max_queries}][ STATEMENT_TIMEOUT {statement_timeout}][ MAX_ROWS {max_rows}][ MAX_MEMORY {max_memory}][ MEASURE_CHECKS {measure_checks}][ {read_only}][ {writes_to_branch}]", name=_name(name), password=_text(password), superuser=_superuser(superuser), max_queries=_number(max_queries), statement_timeout=_text(statement_timeout), max_rows=_number(max_rows), max_memory=_text(max_memory), measure_checks=_words(measure_checks), read_only=_access(read_only), writes_to_branch=_branch(writes_to_branch)))

    def drop_user(self, name, *, if_exists=False):
        """Drops a user, with their tokens and grants."""
        return self._run(_statement("DROP USER[ IF EXISTS{if_exists}] {name}", name=_name(name), if_exists=_flag(if_exists)))

    def create_role(self, name, *, if_not_exists=False, max_queries=None, statement_timeout=None, max_rows=None, max_memory=None, measure_checks=None, read_only=None, writes_to_branch=None):
        """A role: its members have what it is granted (`grant_role`), and its limits, which are those `create_user` takes.
        `db.create_role("analyst", max_rows=100000, statement_timeout="5 minutes")`"""
        return self._run(_statement("CREATE ROLE[ IF NOT EXISTS{if_not_exists}] {name}[ MAX_QUERIES {max_queries}][ STATEMENT_TIMEOUT {statement_timeout}][ MAX_ROWS {max_rows}][ MAX_MEMORY {max_memory}][ MEASURE_CHECKS {measure_checks}][ {read_only}][ {writes_to_branch}]", name=_name(name), if_not_exists=_flag(if_not_exists), max_queries=_number(max_queries), statement_timeout=_text(statement_timeout), max_rows=_number(max_rows), max_memory=_text(max_memory), measure_checks=_words(measure_checks), read_only=_access(read_only), writes_to_branch=_branch(writes_to_branch)))

    def alter_role(self, name, *, superuser=None, max_queries=None, statement_timeout=None, max_rows=None, max_memory=None, measure_checks=None, read_only=None, writes_to_branch=None):
        """Whether a role's members are superusers, or the limits `create_user` takes."""
        return self._run(_statement("ALTER ROLE {name}[ {superuser}][ MAX_QUERIES {max_queries}][ STATEMENT_TIMEOUT {statement_timeout}][ MAX_ROWS {max_rows}][ MAX_MEMORY {max_memory}][ MEASURE_CHECKS {measure_checks}][ {read_only}][ {writes_to_branch}]", name=_name(name), superuser=_superuser(superuser), max_queries=_number(max_queries), statement_timeout=_text(statement_timeout), max_rows=_number(max_rows), max_memory=_text(max_memory), measure_checks=_words(measure_checks), read_only=_access(read_only), writes_to_branch=_branch(writes_to_branch)))

    def drop_role(self, name, *, if_exists=False):
        """Drops a role and what was granted to it."""
        return self._run(_statement("DROP ROLE[ IF EXISTS{if_exists}] {name}", name=_name(name), if_exists=_flag(if_exists)))

    def grant(self, privileges, *, on, to, columns=None, where=None):
        """Lets a user or a role do something, on some `columns` only or on the rows where `where` holds. `on` is a table, or says its
        kind: `schema sales`, `all tables in schema sales`, `sequence s`, `share acme`, `secret shop`, `connection incoming`. `to` is a
        name or a list of them, `public`, or for a share `recipient acme`.
        `db.grant("select", on="orders", to="ana", where="region = 'EU'")`"""
        return self._run(_statement("GRANT {privileges}[ ({columns})] ON {on} TO {to}[ WHERE {where}]", privileges=_words(privileges), on=_object(on), to=_grantee(to), columns=_names(columns), where=_sql(where)))

    def revoke(self, privileges, *, on, from_, columns=None):
        """Takes a grant back.
        `db.revoke("select", on="orders", from_="ana")`"""
        return self._run(_statement("REVOKE {privileges}[ ({columns})] ON {on} FROM {from_}", privileges=_words(privileges), on=_object(on), from_=_grantee(from_), columns=_names(columns)))

    def grant_role(self, role, *, to):
        """Makes a user (or a role) a member of a role.
        `db.grant_role("analyst", to="ana")`"""
        return self._run(_statement("GRANT {role} TO {to}", role=_name(role), to=_grantee(to)))

    def revoke_role(self, role, *, from_):
        """Takes a user (or a role) out of a role.
        `db.revoke_role("analyst", from_="ana")`"""
        return self._run(_statement("REVOKE {role} FROM {from_}", role=_name(role), from_=_grantee(from_)))

    def create_token(self, name, user, *, expires_in=None):
        """A token a program signs in with as `user`; the answer's `token` is shown this once."""
        return self._run(_statement("CREATE TOKEN {name} FOR {user}[ EXPIRES IN {expires_in}]", name=_name(name), user=_name(user), expires_in=_text(expires_in)))

    def drop_token(self, name, user):
        """Ends a user's token."""
        return self._run(_statement("DROP TOKEN {name} FOR {user}", name=_name(name), user=_name(user)))

    def create_secret(self, name, type, *, replace=False, persistent=False, if_not_exists=False, **options):
        """The keys to a bucket or a service, kept sealed.
        `db.create_secret("shop", "s3", key_id="…", secret="…", region="eu-west-1", scope="s3://shop")`"""
        return self._run(_statement("CREATE[ OR REPLACE{replace}][ PERSISTENT{persistent}] SECRET[ IF NOT EXISTS{if_not_exists}] {name} (TYPE {type}[, {options}])", name=_table(name), type=_words(type), replace=_flag(replace), persistent=_flag(persistent), if_not_exists=_flag(if_not_exists), options=_options(options)))

    def drop_secret(self, name, *, if_exists=False):
        """Drops a secret."""
        return self._run(_statement("DROP SECRET[ IF EXISTS{if_exists}] {name}", name=_table(name), if_exists=_flag(if_exists)))

    def undrop_secret(self, name):
        """Brings a dropped secret back, for 7 days after it went."""
        return self._run(_statement("UNDROP SECRET {name}", name=_table(name)))

    def create_connection(self, name, type, *, replace=False, if_not_exists=False, **options):
        """A place outside the lake, by a name.
        `db.create_connection("incoming", "s3", url="s3://shop/in")`"""
        return self._run(_statement("CREATE[ OR REPLACE{replace}] CONNECTION[ IF NOT EXISTS{if_not_exists}] {name} TYPE {type}[ WITH ({options})]", name=_table(name), type=_words(type), replace=_flag(replace), if_not_exists=_flag(if_not_exists), options=_settings(options)))

    def alter_connection(self, name, *, if_exists=False, set=None, reset=None, rename_to=None):
        """Changes a connection: one of `set`, `reset` and `rename_to`.
        `db.alter_connection("incoming", set={"url": "s3://shop/in2"})`"""
        _one(dict(set=set), dict(reset=reset), dict(rename_to=rename_to))
        return self._run(_statement("ALTER CONNECTION[ IF EXISTS{if_exists}] {name} {actions}", name=_table(name), if_exists=_flag(if_exists), actions=_actions(("SET ({})", _settings(set)), ("RESET ({})", _words(reset)), ("RENAME TO {}", _table(rename_to)))))

    def drop_connection(self, name, *, if_exists=False):
        """Drops a connection."""
        return self._run(_statement("DROP CONNECTION[ IF EXISTS{if_exists}] {name}", name=_table(name), if_exists=_flag(if_exists)))

    def create_share(self, name, *, comment=None, if_not_exists=False):
        """A share: tables that people outside the lake may read, over Delta Sharing."""
        return self._run(_statement("CREATE SHARE[ IF NOT EXISTS{if_not_exists}] {name}[ COMMENT {comment}]", name=_table(name), comment=_text(comment), if_not_exists=_flag(if_not_exists)))

    def alter_share(self, name, *, add_table=None, remove_table=None, partition=None, shared_as=None, with_history=False):
        """Puts a table in a share, or takes one out. Of the table added: only its rows of one `partition`, under another name
        (`shared_as`), and with its history.
        `db.alter_share("acme", add_table="orders", partition={"region": "EU"}, shared_as="sales.orders_eu")`"""
        _one(dict(add_table=add_table), dict(remove_table=remove_table))
        return self._run(_statement("ALTER SHARE {name}[ ADD TABLE {add_table}][ PARTITION ({partition})][ AS {shared_as}][ WITH HISTORY{with_history}][ REMOVE TABLE {remove_table}]", name=_table(name), add_table=_table(add_table), remove_table=_table(remove_table), partition=_equals(partition), shared_as=_table(shared_as), with_history=_flag(with_history)))

    def drop_share(self, name, *, if_exists=False):
        """Drops a share; its tables stay."""
        return self._run(_statement("DROP SHARE[ IF EXISTS{if_exists}] {name}", name=_table(name), if_exists=_flag(if_exists)))

    def create_recipient(self, name, *, comment=None, expires_in=None, if_not_exists=False):
        """Someone outside who may read shares; the answer's `profile` is what they connect with, shown this once. `grant` gives them a
        share."""
        return self._run(_statement("CREATE RECIPIENT[ IF NOT EXISTS{if_not_exists}] {name}[ COMMENT {comment}][ EXPIRES IN {expires_in}]", name=_table(name), comment=_text(comment), expires_in=_text(expires_in), if_not_exists=_flag(if_not_exists)))

    def alter_recipient(self, name, *, expires_in=None, rotate_token=False):
        """A new token for a recipient (`rotate_token`): the answer's `profile` is shown this once, and the old token ends.
        `db.alter_recipient("them", rotate_token=True, expires_in="90 days")`"""
        _one(dict(rotate_token=rotate_token))
        return self._run(_statement("ALTER RECIPIENT {name} {actions}[ EXPIRES IN {expires_in}]", name=_table(name), expires_in=_text(expires_in), actions=_actions(("ROTATE TOKEN", _flag(rotate_token)))))

    def drop_recipient(self, name, *, if_exists=False):
        """Drops a recipient, whose token ends."""
        return self._run(_statement("DROP RECIPIENT[ IF EXISTS{if_exists}] {name}", name=_table(name), if_exists=_flag(if_exists)))

    def drop_function(self, name, *, if_exists=False, cascade=False):
        """Drops a function."""
        return self._run(_statement("DROP FUNCTION[ IF EXISTS{if_exists}] {name}[ CASCADE{cascade}]", name=_table(name), if_exists=_flag(if_exists), cascade=_flag(cascade)))

    def drop_procedure(self, name, *, if_exists=False):
        """Drops a procedure."""
        return self._run(_statement("DROP PROCEDURE[ IF EXISTS{if_exists}] {name}", name=_table(name), if_exists=_flag(if_exists)))

    def alter_task(self, name, *, suspend=False, resume=False, set=None):
        """Changes a task: one of `suspend`, `resume` and `set`.
        `db.alter_task("nightly", suspend=True)`"""
        _one(dict(suspend=suspend), dict(resume=resume), dict(set=set))
        return self._run(_statement("ALTER TASK {name} {actions}", name=_table(name), actions=_actions(("SUSPEND", _flag(suspend)), ("RESUME", _flag(resume)), ("SET ({})", _settings(set)))))

    def drop_task(self, name, *, if_exists=False):
        """Drops a task."""
        return self._run(_statement("DROP TASK[ IF EXISTS{if_exists}] {name}", name=_table(name), if_exists=_flag(if_exists)))

    def checkpoint(self):
        """Writes every table's newest rows into Parquet now, as the lake does by itself in time."""
        return self._run(_statement("CHECKPOINT"))

    def analyze(self, name=None):
        """Counts what a table (or every table) holds, for the planner."""
        return self._run(_statement("ANALYZE[ {name}]", name=_table(name)))

    def show_tables(self):
        """A frame of the current schema's tables."""
        return self.sql(_statement("SHOW TABLES"))

    def show_views(self):
        """A frame of the views."""
        return self.sql(_statement("SHOW VIEWS"))

    def show_materialized_views(self):
        """A frame of the materialized views."""
        return self.sql(_statement("SHOW MATERIALIZED VIEWS"))

    def show_schemas(self):
        """A frame of the schemas."""
        return self.sql(_statement("SHOW SCHEMAS"))

    def show_databases(self):
        """A frame of the databases: this one and those attached."""
        return self.sql(_statement("SHOW DATABASES"))

    def show_functions(self):
        """A frame of the functions, the built-in ones too."""
        return self.sql(_statement("SHOW FUNCTIONS"))

    def show_procedures(self):
        """A frame of the procedures."""
        return self.sql(_statement("SHOW PROCEDURES"))

    def show_tasks(self):
        """A frame of the tasks."""
        return self.sql(_statement("SHOW TASKS"))

    def show_users(self):
        """A frame of the users."""
        return self.sql(_statement("SHOW USERS"))

    def show_roles(self):
        """A frame of the roles."""
        return self.sql(_statement("SHOW ROLES"))

    def show_grants(self):
        """A frame of the grants."""
        return self.sql(_statement("SHOW GRANTS"))

    def show_secrets(self):
        """A frame of the secrets, never their keys."""
        return self.sql(_statement("SHOW SECRETS"))

    def show_connections(self):
        """A frame of the connections."""
        return self.sql(_statement("SHOW CONNECTIONS"))

    def show_shares(self):
        """A frame of the shares."""
        return self.sql(_statement("SHOW SHARES"))

    def describe_table(self, name):
        """A frame of a table's columns: their names, types, keys and defaults."""
        return self.sql(_statement("DESCRIBE {name}", name=_table(name)))

    def show_create_table(self, name):
        """A frame of the SQL that makes a table again, with its comments and options."""
        return self.sql(_statement("SHOW CREATE TABLE {name}", name=_table(name)))
