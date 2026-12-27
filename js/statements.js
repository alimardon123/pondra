/** A method for each of SQL's statements that manage a lake: `db.createTable(…)`, `db.grant(…)`, `db.showTables()`.
 * A method has the statement's own words for its name, and its options are the statement's (`if_not_exists`; `ifNotExists`
 * is read too). It writes the statement and runs it, so everything the node checks or refuses is the same by both ways. The
 * methods are made from tools/statement_verbs.json, Python's (python/pondra/statements.py) from the same lines; above
 * them is what they are made of. */
import { literal, quote, tableName, valued } from "./frame.js";

const absent = (v) => v === null || v === undefined;

/** The statement: each `{name}` filled, and a `[…]` group left out unless each value in it is given. */
function statement(template, values = {}) {
  const fill = (text) => text.replace(/\{(\w+)\}/g, (_, name) => {
    if (absent(values[name])) throw new TypeError(`${name}: it needs a value here`);
    return values[name];
  });
  const group = (text) => ([...text.matchAll(/\{(\w+)\}/g)].every(([, n]) => !absent(values[n])) ? fill(text) : "");
  // (split at the groups first, so a "[" in a value is never read as one)
  return template.split(/(\[[^\]]*\])/).map((part) => (part.startsWith("[") ? group(part.slice(1, -1)) : fill(part))).join("");
}

/** The options as SQL spells them; with `known`, no others. */
function keywords(given, known = null) {
  const out = {};
  for (const [k, v] of Object.entries(given)) {
    const name = k.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`);
    if (known && !known.includes(name)) throw new TypeError(`${k}: ${known.length ? `not an option here (${known.join(", ")})` : "this takes no options"}`);
    out[name] = v;
  }
  return out;
}

/** Of these groups of arguments, one is given: a statement holds one change. */
function one(...groups) {
  const given = groups.filter((g) => Object.values(g).some((v) => !absent(v) && v !== false));
  if (given.length !== 1) throw new TypeError(`give ${given.length ? "one" : "at least one"} of ${groups.map((g) => Object.keys(g).join(" and ")).join(", or ")}`);
}

const several = (v) => (Array.isArray(v) ? v : [v]);
/** A kind of argument: null stays null, for a group that is left out. */
const given = (kind) => (v) => (absent(v) ? null : kind(v));

function pairs(options, between) {
  const out = [];
  for (const [k, v] of Object.entries(options ?? {})) {
    if (!/^[A-Za-z_]\w*$/.test(k)) throw new TypeError(`${JSON.stringify(k)}: not the name of an option`);
    if (absent(v)) continue;
    // (these are lists of columns, expressions or formats, which SQL reads from one text)
    out.push(`${k}${between}${literal(["partition_by", "cluster_by", "order_by", "publish"].includes(k) && Array.isArray(v) ? v.join(", ") : v)}`);
  }
  return out.join(", ") || null;
}

/** The kinds of arguments: each a value as the text of SQL, or a list of texts for an ALTER that says its
 * words with each; null when it isn't given. */
const as = {
  table: given(tableName), // (`orders`, `sales.orders`)
  name: given(quote), // (one name, as it is: a user, a role, a tag)
  tables: given((v) => several(v).map(tableName).join(", ")),
  names: given((v) => several(v).map(quote).join(", ")),
  drops: given((v) => several(v).map(quote)),
  adds: given((v) => Object.entries(v).map(([n, t]) => `${quote(n)} ${t}`)),
  columns: given((v) => as.adds(v).join(", ")),
  types: given((v) => Object.entries(v).map(([n, t]) => `${quote(n)} TYPE ${t}`)),
  defaults: given((v) => Object.entries(v).map(([n, d]) => `${quote(n)} SET DEFAULT ${typeof d === "string" ? d : valued(d)}`)),
  /** Where a column goes: `{ city: "first" }`, `{ city: "after id" }`. A statement moves one. */
  moves: given((v) => {
    if (Object.keys(v).length !== 1) throw new TypeError("move_column: one column a call");
    const [[name, place]] = Object.entries(v);
    const after = /^after\s+(\S.*)$/i.exec(place);
    if (!after && place.trim().toLowerCase() !== "first") throw new TypeError(`${JSON.stringify(place)}: \`first\`, or \`after\` and a column's name`);
    return after ? `${quote(name)} AFTER ${quote(after[1])}` : `${quote(name)} FIRST`;
  }),
  renames: given((v) => Object.entries(v).map(([from, to]) => `${quote(from)} TO ${quote(to)}`)),
  text: given((v) => literal(v instanceof Date ? v.toISOString() : String(v))),
  nullable: literal,
  number: given((v) => {
    if (!/^\d+$/.test(String(v))) throw new TypeError(`${v}: a whole number is meant here`);
    return String(v);
  }),
  /** What a comment is on: a table and the like by name; a column of one, `orders.Amount`, its own name as it is. */
  about: (v, kind) => {
    const [, table, column] = /^(.+)\.([^.]+)$/.exec(v) ?? [];
    return column && kind.trim().toLowerCase() === "column" ? `${tableName(table)}.${column.startsWith('"') ? column : quote(column)}` : tableName(v);
  },
  sql: given(String),
  superuser: given((v) => (v ? "SUPERUSER" : "NOSUPERUSER")),
  access: given((v) => (v ? "READ ONLY" : "READ WRITE")),
  branch: given((v) => (typeof v === "string" ? `WRITES TO BRANCH EXPIRING ${literal(v)}` : v ? "WRITES TO BRANCH" : "NO WRITES TO BRANCH")),
  equals: given((v) => Object.entries(v).map(([c, x]) => `${quote(c)} = ${literal(x)}`).join(", ")),
  tags: given((v) => Object.entries(v).map(([k, t]) => (absent(t) ? literal(k) : `${literal(k)} = ${literal(t)}`)).join(", ")),
  flag: (v) => (v ? "" : null),

  /** Words of SQL's own (`select`, `all privileges`, `s3`), never quoted, so nothing else is let through. */
  words: given((v) => several(v).flatMap((part) => part.split(",")).map((w) => {
    if (!/^\w+( \w+)*$/.test(w.trim())) throw new TypeError(`${JSON.stringify(w)}: a word of SQL's is meant here, or several`);
    return w.trim();
  }).join(", ")),

  /** What a grant is on: a table, or `schema sales`, `all tables in schema sales`, `share acme`. */
  object: given((v) => {
    const kind = /^(all \w+ in schema|table|schema|sequence|database|share|secret|connection)\s+(?=\S)/i.exec(v);
    return kind ? `${kind[1].toUpperCase()} ${tableName(v.slice(kind[0].length))}` : tableName(v);
  }),

  /** Users and roles; `public`, which is everyone; `recipient acme`, whom a share is for. */
  grantee: given((v) => several(v).map((n) => {
    if (n.toLowerCase() === "public") return "PUBLIC";
    const to = /^recipient\s+(\S.*)$/i.exec(n);
    return to ? `RECIPIENT ${quote(to[1])}` : quote(n);
  }).join(", ")),

  settings: (v) => pairs(v, " = "),
  options: (v) => pairs(v, " "),
};

/** An ALTER's changes, a comma between them. */
const actions = (...all) => all.filter(([, v]) => v !== null).flatMap(([words, v]) => several(v).map((one) => words.replace("{}", () => one))).join(", ");

/** The methods `Pondra` has for SQL's statements. */
export class Statements {
  // --- methods from tools/statement_verbs.json (tools/statement_verbs.py --write): don't edit by hand ---
  /** A new, empty table: `columns` maps each name to its SQL type and what follows it. Every other option is one of `WITH`'s:
   * partition_by, order_by, retention, ttl, file_format …
   * `db.createTable("orders", { id: "BIGINT", amount: "DECIMAL(10, 2) NOT NULL" }, { primary_key: "id" })` */
  async createTable(name, columns, given = {}) {
    const { primary_key, if_not_exists, replace, ...options } = keywords(given);
    return this.sql(statement("CREATE[ OR REPLACE{replace}] TABLE[ IF NOT EXISTS{if_not_exists}] {name} ({columns}[, PRIMARY KEY ({primary_key})])[ WITH ({options})]", { name: as.table(name), columns: as.columns(columns), primary_key: as.names(primary_key), if_not_exists: as.flag(if_not_exists), replace: as.flag(replace), options: as.settings(options) }));
  }

  /** A new table `name` that starts as a copy of `source`, with none of its files copied until one of them changes. */
  async cloneTable(name, source, given = {}) {
    const { shallow, if_not_exists } = keywords(given, ["shallow", "if_not_exists"]);
    return this.sql(statement("CREATE TABLE[ IF NOT EXISTS{if_not_exists}] {name}[ SHALLOW{shallow}] CLONE {source}", { name: as.table(name), source: as.table(source), shallow: as.flag(shallow), if_not_exists: as.flag(if_not_exists) }));
  }

  /** Changes a table. In one call, any of `add_column`, `drop_column`, `rename_column`, `alter_type`, `set_default` (a value is
   * SQL, or `lit(…)`), `drop_default`, `set_not_null`, `drop_not_null`, `add_constraint` (each name with its SQL), `drop_constraint`,
   * `set` and `reset`; or one of `move_column` (`first`, or `after id`), `rename_constraint`, `validate_constraint`, `rename_to`,
   * `set_schema`, `set_tags` and `unset_tag`. A tag with no value is null.
   * `db.alterTable("orders", { add_column: { note: "TEXT" }, rename_column: { qty: "quantity" }, set: { retention: "7 days" } })` */
  async alterTable(name, given = {}) {
    const { if_exists, add_column, drop_column, rename_column, alter_type, set_default, drop_default, set_not_null, drop_not_null, add_constraint, drop_constraint, move_column, rename_constraint, validate_constraint, rename_to, set_schema, set, reset, set_tags, unset_tag } = keywords(given, ["if_exists", "add_column", "drop_column", "rename_column", "alter_type", "set_default", "drop_default", "set_not_null", "drop_not_null", "add_constraint", "drop_constraint", "move_column", "rename_constraint", "validate_constraint", "rename_to", "set_schema", "set", "reset", "set_tags", "unset_tag"]);
    one({ add_column, drop_column, rename_column, alter_type, set_default, drop_default, set_not_null, drop_not_null, add_constraint, drop_constraint, set, reset }, { move_column }, { rename_constraint }, { validate_constraint }, { rename_to }, { set_schema }, { set_tags }, { unset_tag });
    return this.sql(statement("ALTER TABLE[ IF EXISTS{if_exists}] {name} {actions}", { name: as.table(name), if_exists: as.flag(if_exists), actions: actions(["ADD COLUMN {}", as.adds(add_column)], ["DROP COLUMN {}", as.drops(drop_column)], ["RENAME COLUMN {}", as.renames(rename_column)], ["ALTER COLUMN {}", as.types(alter_type)], ["ALTER COLUMN {}", as.defaults(set_default)], ["ALTER COLUMN {} DROP DEFAULT", as.drops(drop_default)], ["ALTER COLUMN {} SET NOT NULL", as.drops(set_not_null)], ["ALTER COLUMN {} DROP NOT NULL", as.drops(drop_not_null)], ["ADD CONSTRAINT {}", as.adds(add_constraint)], ["DROP CONSTRAINT {}", as.drops(drop_constraint)], ["ALTER COLUMN {}", as.moves(move_column)], ["RENAME CONSTRAINT {}", as.renames(rename_constraint)], ["VALIDATE CONSTRAINT {}", as.name(validate_constraint)], ["RENAME TO {}", as.table(rename_to)], ["SET SCHEMA {}", as.name(set_schema)], ["SET ({})", as.settings(set)], ["RESET ({})", as.words(reset)], ["SET TAGS ({})", as.tags(set_tags)], ["UNSET TAG {}", as.names(unset_tag)]) }));
  }

  /** Drops a table, or a list of them in one commit; `undropTable` brings it back. `cascade`: the views that read it too. `purge`:
   * its files now, so nothing brings it back. */
  async dropTable(name, given = {}) {
    const { if_exists, cascade, purge } = keywords(given, ["if_exists", "cascade", "purge"]);
    return this.sql(statement("DROP TABLE[ IF EXISTS{if_exists}] {name}[ CASCADE{cascade}][ PURGE{purge}]", { name: as.tables(name), if_exists: as.flag(if_exists), cascade: as.flag(cascade), purge: as.flag(purge) }));
  }

  /** Brings a dropped table back, with its rows. */
  async undropTable(name, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("UNDROP TABLE {name}", { name: as.table(name) }));
  }

  /** Empties a table. */
  async truncateTable(name, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("TRUNCATE TABLE {name}", { name: as.table(name) }));
  }

  /** Puts a table's rows back as they were at a `version` or at a `timestamp`, in one change that can itself be undone.
   * `db.restoreTable("orders", { version: 12 })` */
  async restoreTable(name, given = {}) {
    const { version, timestamp } = keywords(given, ["version", "timestamp"]);
    one({ version }, { timestamp });
    return this.sql(statement("RESTORE TABLE {name} TO [VERSION AS OF {version}][TIMESTAMP AS OF {timestamp}]", { name: as.table(name), version: as.number(version), timestamp: as.text(timestamp) }));
  }

  /** Loads files into a table, each file once however often it is called: a path, a folder or a pattern, in a bucket too. The
   * options are the reader's (`format`, `header` …); `force` loads files again.
   * `db.copyInto("orders", "s3://shop/in/*.csv", { format: "csv", header: true })` */
  async copyInto(table, source, given = {}) {
    const { ...options } = keywords(given);
    return this.sql(statement("COPY INTO {table} FROM {source}[ ({options})]", { table: as.table(table), source: as.text(source), options: as.options(options) }));
  }

  /** Says in words what something is; with no comment, takes the words away.
   * `db.commentOn("column", "orders.amount", "In euros, with tax")` */
  async commentOn(kind, name, comment, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("COMMENT ON {kind} {name} IS {comment}", { kind: as.words(kind), name: as.about(name, kind), comment: as.nullable(comment) }));
  }

  /** Drops a view (`dropMaterializedView` a materialized one). */
  async dropView(name, given = {}) {
    const { if_exists, cascade } = keywords(given, ["if_exists", "cascade"]);
    return this.sql(statement("DROP VIEW[ IF EXISTS{if_exists}] {name}[ CASCADE{cascade}]", { name: as.table(name), if_exists: as.flag(if_exists), cascade: as.flag(cascade) }));
  }

  /** Changes a view: one of `rename_to`, `set_schema`, `set`, `reset`, `set_tags` and `unset_tag`.
   * `db.alterView("sales", { set: { label: "Sales by day" } })` */
  async alterView(name, given = {}) {
    const { if_exists, rename_to, set_schema, set, reset, set_tags, unset_tag } = keywords(given, ["if_exists", "rename_to", "set_schema", "set", "reset", "set_tags", "unset_tag"]);
    one({ rename_to }, { set_schema }, { set }, { reset }, { set_tags }, { unset_tag });
    return this.sql(statement("ALTER VIEW[ IF EXISTS{if_exists}] {name} {actions}", { name: as.table(name), if_exists: as.flag(if_exists), actions: actions(["RENAME TO {}", as.table(rename_to)], ["SET SCHEMA {}", as.name(set_schema)], ["SET ({})", as.settings(set)], ["RESET ({})", as.words(reset)], ["SET TAGS ({})", as.tags(set_tags)], ["UNSET TAG {}", as.names(unset_tag)]) }));
  }

  /** Drops a materialized view and the rows it keeps. */
  async dropMaterializedView(name, given = {}) {
    const { if_exists, cascade } = keywords(given, ["if_exists", "cascade"]);
    return this.sql(statement("DROP MATERIALIZED VIEW[ IF EXISTS{if_exists}] {name}[ CASCADE{cascade}]", { name: as.table(name), if_exists: as.flag(if_exists), cascade: as.flag(cascade) }));
  }

  /** Changes a materialized view: one of `suspend`, `resume`, `detach` (a table of its own from now on), `rename_to`, `set_schema`,
   * `set`, `reset`, `set_tags` and `unset_tag`.
   * `db.alterMaterializedView("by_day", { set: { lateness: "1 minute" } })` */
  async alterMaterializedView(name, given = {}) {
    const { if_exists, suspend, resume, detach, rename_to, set_schema, set, reset, set_tags, unset_tag } = keywords(given, ["if_exists", "suspend", "resume", "detach", "rename_to", "set_schema", "set", "reset", "set_tags", "unset_tag"]);
    one({ suspend }, { resume }, { detach }, { rename_to }, { set_schema }, { set }, { reset }, { set_tags }, { unset_tag });
    return this.sql(statement("ALTER MATERIALIZED VIEW[ IF EXISTS{if_exists}] {name} {actions}", { name: as.table(name), if_exists: as.flag(if_exists), actions: actions(["SUSPEND", as.flag(suspend)], ["RESUME", as.flag(resume)], ["DETACH", as.flag(detach)], ["RENAME TO {}", as.table(rename_to)], ["SET SCHEMA {}", as.name(set_schema)], ["SET ({})", as.settings(set)], ["RESET ({})", as.words(reset)], ["SET TAGS ({})", as.tags(set_tags)], ["UNSET TAG {}", as.names(unset_tag)]) }));
  }

  /** Works a materialized view out now, one with a schedule too. */
  async refreshMaterializedView(name, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("REFRESH MATERIALIZED VIEW {name}", { name: as.table(name) }));
  }

  /** A new schema. */
  async createSchema(name, given = {}) {
    const { if_not_exists } = keywords(given, ["if_not_exists"]);
    return this.sql(statement("CREATE SCHEMA[ IF NOT EXISTS{if_not_exists}] {name}", { name: as.table(name), if_not_exists: as.flag(if_not_exists) }));
  }

  /** Drops a schema; `cascade`: everything in it too. */
  async dropSchema(name, given = {}) {
    const { if_exists, cascade } = keywords(given, ["if_exists", "cascade"]);
    return this.sql(statement("DROP SCHEMA[ IF EXISTS{if_exists}] {name}[ CASCADE{cascade}]", { name: as.table(name), if_exists: as.flag(if_exists), cascade: as.flag(cascade) }));
  }

  /** Brings a dropped schema back, with what was in it. */
  async undropSchema(name, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("UNDROP SCHEMA {name}", { name: as.table(name) }));
  }

  /** Changes what is said of a schema: one of `set`, `reset`, `set_tags` and `unset_tag`.
   * `db.alterSchema("sales", { set: { instructions: "Amounts are in euros" } })` */
  async alterSchema(name, given = {}) {
    const { set, reset, set_tags, unset_tag } = keywords(given, ["set", "reset", "set_tags", "unset_tag"]);
    one({ set }, { reset }, { set_tags }, { unset_tag });
    return this.sql(statement("ALTER SCHEMA {name} {actions}", { name: as.table(name), actions: actions(["SET ({})", as.settings(set)], ["RESET ({})", as.words(reset)], ["SET TAGS ({})", as.tags(set_tags)], ["UNSET TAG {}", as.names(unset_tag)]) }));
  }

  /** A new database; with `clone` it starts as a copy of another (a branch), and no file is copied.
   * `db.createDatabase("dev", { clone: "prod" })` */
  async createDatabase(name, given = {}) {
    const { clone, location, if_not_exists } = keywords(given, ["clone", "location", "if_not_exists"]);
    return this.sql(statement("CREATE DATABASE[ IF NOT EXISTS{if_not_exists}] {name}[ LOCATION {location}][ CLONE {clone}]", { name: as.table(name), clone: as.table(clone), location: as.text(location), if_not_exists: as.flag(if_not_exists) }));
  }

  /** Drops a database. `purge`: its files now too, so nothing brings it back. */
  async dropDatabase(name, given = {}) {
    const { if_exists, purge } = keywords(given, ["if_exists", "purge"]);
    return this.sql(statement("DROP DATABASE[ IF EXISTS{if_exists}] {name}[ PURGE{purge}]", { name: as.table(name), if_exists: as.flag(if_exists), purge: as.flag(purge) }));
  }

  /** Brings a dropped database back. */
  async undropDatabase(name, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("UNDROP DATABASE {name}", { name: as.table(name) }));
  }

  /** Another lake, or a Delta, Iceberg or Kafka source, read here as the database `name`. */
  async attach(source, name, given = {}) {
    const { ...options } = keywords(given);
    return this.sql(statement("ATTACH {source} AS {name}[ ({options})]", { source: as.text(source), name: as.table(name), options: as.options(options) }));
  }

  /** Lets go of an attached database; its data stays where it is. */
  async detach(name, given = {}) {
    const { if_exists } = keywords(given, ["if_exists"]);
    return this.sql(statement("DETACH[ IF EXISTS{if_exists}] {name}", { name: as.table(name), if_exists: as.flag(if_exists) }));
  }

  /** A backup of this database (or of `name`) at a folder or a bucket's address; the next one there copies only what is new. */
  async backupDatabase(place, given = {}) {
    const { name, ...options } = keywords(given);
    return this.sql(statement("BACKUP DATABASE[ {name}] TO {place}[ WITH ({options})]", { place: as.text(place), name: as.table(name), options: as.settings(options) }));
  }

  /** A user who signs in with a name and a password. Its limits: `max_queries`, `statement_timeout` (`5 minutes`), `max_rows` and
   * `max_memory` (`2 GB`), 0 for none; `measure_checks` is `error`, `notice` or `off`; `read_only`; `writes_to_branch`, true or how
   * long a branch is kept (`1 day`). */
  async createUser(name, given = {}) {
    const { password, superuser, if_not_exists, max_queries, statement_timeout, max_rows, max_memory, measure_checks, read_only, writes_to_branch } = keywords(given, ["password", "superuser", "if_not_exists", "max_queries", "statement_timeout", "max_rows", "max_memory", "measure_checks", "read_only", "writes_to_branch"]);
    return this.sql(statement("CREATE USER[ IF NOT EXISTS{if_not_exists}] {name}[ PASSWORD {password}][ SUPERUSER{superuser}][ MAX_QUERIES {max_queries}][ STATEMENT_TIMEOUT {statement_timeout}][ MAX_ROWS {max_rows}][ MAX_MEMORY {max_memory}][ MEASURE_CHECKS {measure_checks}][ {read_only}][ {writes_to_branch}]", { name: as.name(name), password: as.text(password), superuser: as.flag(superuser), if_not_exists: as.flag(if_not_exists), max_queries: as.number(max_queries), statement_timeout: as.text(statement_timeout), max_rows: as.number(max_rows), max_memory: as.text(max_memory), measure_checks: as.words(measure_checks), read_only: as.access(read_only), writes_to_branch: as.branch(writes_to_branch) }));
  }

  /** A new password for a user, whether they are a superuser, or the limits `createUser` takes. */
  async alterUser(name, given = {}) {
    const { password, superuser, max_queries, statement_timeout, max_rows, max_memory, measure_checks, read_only, writes_to_branch } = keywords(given, ["password", "superuser", "max_queries", "statement_timeout", "max_rows", "max_memory", "measure_checks", "read_only", "writes_to_branch"]);
    return this.sql(statement("ALTER USER {name}[ PASSWORD {password}][ {superuser}][ MAX_QUERIES {max_queries}][ STATEMENT_TIMEOUT {statement_timeout}][ MAX_ROWS {max_rows}][ MAX_MEMORY {max_memory}][ MEASURE_CHECKS {measure_checks}][ {read_only}][ {writes_to_branch}]", { name: as.name(name), password: as.text(password), superuser: as.superuser(superuser), max_queries: as.number(max_queries), statement_timeout: as.text(statement_timeout), max_rows: as.number(max_rows), max_memory: as.text(max_memory), measure_checks: as.words(measure_checks), read_only: as.access(read_only), writes_to_branch: as.branch(writes_to_branch) }));
  }

  /** Drops a user, with their tokens and grants. */
  async dropUser(name, given = {}) {
    const { if_exists } = keywords(given, ["if_exists"]);
    return this.sql(statement("DROP USER[ IF EXISTS{if_exists}] {name}", { name: as.name(name), if_exists: as.flag(if_exists) }));
  }

  /** A role: its members have what it is granted (`grantRole`), and its limits, which are those `createUser` takes.
   * `db.createRole("analyst", { max_rows: 100000, statement_timeout: "5 minutes" })` */
  async createRole(name, given = {}) {
    const { if_not_exists, max_queries, statement_timeout, max_rows, max_memory, measure_checks, read_only, writes_to_branch } = keywords(given, ["if_not_exists", "max_queries", "statement_timeout", "max_rows", "max_memory", "measure_checks", "read_only", "writes_to_branch"]);
    return this.sql(statement("CREATE ROLE[ IF NOT EXISTS{if_not_exists}] {name}[ MAX_QUERIES {max_queries}][ STATEMENT_TIMEOUT {statement_timeout}][ MAX_ROWS {max_rows}][ MAX_MEMORY {max_memory}][ MEASURE_CHECKS {measure_checks}][ {read_only}][ {writes_to_branch}]", { name: as.name(name), if_not_exists: as.flag(if_not_exists), max_queries: as.number(max_queries), statement_timeout: as.text(statement_timeout), max_rows: as.number(max_rows), max_memory: as.text(max_memory), measure_checks: as.words(measure_checks), read_only: as.access(read_only), writes_to_branch: as.branch(writes_to_branch) }));
  }

  /** Whether a role's members are superusers, or the limits `createUser` takes. */
  async alterRole(name, given = {}) {
    const { superuser, max_queries, statement_timeout, max_rows, max_memory, measure_checks, read_only, writes_to_branch } = keywords(given, ["superuser", "max_queries", "statement_timeout", "max_rows", "max_memory", "measure_checks", "read_only", "writes_to_branch"]);
    return this.sql(statement("ALTER ROLE {name}[ {superuser}][ MAX_QUERIES {max_queries}][ STATEMENT_TIMEOUT {statement_timeout}][ MAX_ROWS {max_rows}][ MAX_MEMORY {max_memory}][ MEASURE_CHECKS {measure_checks}][ {read_only}][ {writes_to_branch}]", { name: as.name(name), superuser: as.superuser(superuser), max_queries: as.number(max_queries), statement_timeout: as.text(statement_timeout), max_rows: as.number(max_rows), max_memory: as.text(max_memory), measure_checks: as.words(measure_checks), read_only: as.access(read_only), writes_to_branch: as.branch(writes_to_branch) }));
  }

  /** Drops a role and what was granted to it. */
  async dropRole(name, given = {}) {
    const { if_exists } = keywords(given, ["if_exists"]);
    return this.sql(statement("DROP ROLE[ IF EXISTS{if_exists}] {name}", { name: as.name(name), if_exists: as.flag(if_exists) }));
  }

  /** Lets a user or a role do something, on some `columns` only or on the rows where `where` holds. `on` is a table, or says its
   * kind: `schema sales`, `all tables in schema sales`, `sequence s`, `share acme`, `secret shop`, `connection incoming`. `to` is a
   * name or a list of them, `public`, or for a share `recipient acme`.
   * `db.grant("select", { on: "orders", to: "ana", where: "region = 'EU'" })` */
  async grant(privileges, given = {}) {
    const { on, to, columns, where } = keywords(given, ["on", "to", "columns", "where"]);
    return this.sql(statement("GRANT {privileges}[ ({columns})] ON {on} TO {to}[ WHERE {where}]", { privileges: as.words(privileges), on: as.object(on), to: as.grantee(to), columns: as.names(columns), where: as.sql(where) }));
  }

  /** Takes a grant back.
   * `db.revoke("select", { on: "orders", from: "ana" })` */
  async revoke(privileges, given = {}) {
    const { on, from, columns } = keywords(given, ["on", "from", "columns"]);
    return this.sql(statement("REVOKE {privileges}[ ({columns})] ON {on} FROM {from}", { privileges: as.words(privileges), on: as.object(on), from: as.grantee(from), columns: as.names(columns) }));
  }

  /** Makes a user (or a role) a member of a role.
   * `db.grantRole("analyst", { to: "ana" })` */
  async grantRole(role, given = {}) {
    const { to } = keywords(given, ["to"]);
    return this.sql(statement("GRANT {role} TO {to}", { role: as.name(role), to: as.grantee(to) }));
  }

  /** Takes a user (or a role) out of a role.
   * `db.revokeRole("analyst", { from: "ana" })` */
  async revokeRole(role, given = {}) {
    const { from } = keywords(given, ["from"]);
    return this.sql(statement("REVOKE {role} FROM {from}", { role: as.name(role), from: as.grantee(from) }));
  }

  /** A token a program signs in with as `user`; the answer's `token` is shown this once. */
  async createToken(name, user, given = {}) {
    const { expires_in } = keywords(given, ["expires_in"]);
    return this.sql(statement("CREATE TOKEN {name} FOR {user}[ EXPIRES IN {expires_in}]", { name: as.name(name), user: as.name(user), expires_in: as.text(expires_in) }));
  }

  /** Ends a user's token. */
  async dropToken(name, user, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("DROP TOKEN {name} FOR {user}", { name: as.name(name), user: as.name(user) }));
  }

  /** The keys to a bucket or a service, kept sealed.
   * `db.createSecret("shop", "s3", { key_id: "…", secret: "…", region: "eu-west-1", scope: "s3://shop" })` */
  async createSecret(name, type, given = {}) {
    const { replace, persistent, if_not_exists, ...options } = keywords(given);
    return this.sql(statement("CREATE[ OR REPLACE{replace}][ PERSISTENT{persistent}] SECRET[ IF NOT EXISTS{if_not_exists}] {name} (TYPE {type}[, {options}])", { name: as.table(name), type: as.words(type), replace: as.flag(replace), persistent: as.flag(persistent), if_not_exists: as.flag(if_not_exists), options: as.options(options) }));
  }

  /** Drops a secret. */
  async dropSecret(name, given = {}) {
    const { if_exists } = keywords(given, ["if_exists"]);
    return this.sql(statement("DROP SECRET[ IF EXISTS{if_exists}] {name}", { name: as.table(name), if_exists: as.flag(if_exists) }));
  }

  /** Brings a dropped secret back, for 7 days after it went. */
  async undropSecret(name, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("UNDROP SECRET {name}", { name: as.table(name) }));
  }

  /** A place outside the lake, by a name.
   * `db.createConnection("incoming", "s3", { url: "s3://shop/in" })` */
  async createConnection(name, type, given = {}) {
    const { replace, if_not_exists, ...options } = keywords(given);
    return this.sql(statement("CREATE[ OR REPLACE{replace}] CONNECTION[ IF NOT EXISTS{if_not_exists}] {name} TYPE {type}[ WITH ({options})]", { name: as.table(name), type: as.words(type), replace: as.flag(replace), if_not_exists: as.flag(if_not_exists), options: as.settings(options) }));
  }

  /** Changes a connection: one of `set`, `reset` and `rename_to`.
   * `db.alterConnection("incoming", { set: { url: "s3://shop/in2" } })` */
  async alterConnection(name, given = {}) {
    const { if_exists, set, reset, rename_to } = keywords(given, ["if_exists", "set", "reset", "rename_to"]);
    one({ set }, { reset }, { rename_to });
    return this.sql(statement("ALTER CONNECTION[ IF EXISTS{if_exists}] {name} {actions}", { name: as.table(name), if_exists: as.flag(if_exists), actions: actions(["SET ({})", as.settings(set)], ["RESET ({})", as.words(reset)], ["RENAME TO {}", as.table(rename_to)]) }));
  }

  /** Drops a connection. */
  async dropConnection(name, given = {}) {
    const { if_exists } = keywords(given, ["if_exists"]);
    return this.sql(statement("DROP CONNECTION[ IF EXISTS{if_exists}] {name}", { name: as.table(name), if_exists: as.flag(if_exists) }));
  }

  /** A share: tables that people outside the lake may read, over Delta Sharing. */
  async createShare(name, given = {}) {
    const { comment, if_not_exists } = keywords(given, ["comment", "if_not_exists"]);
    return this.sql(statement("CREATE SHARE[ IF NOT EXISTS{if_not_exists}] {name}[ COMMENT {comment}]", { name: as.table(name), comment: as.text(comment), if_not_exists: as.flag(if_not_exists) }));
  }

  /** Puts a table in a share, or takes one out. Of the table added: only its rows of one `partition`, under another name
   * (`shared_as`), and with its history.
   * `db.alterShare("acme", { add_table: "orders", partition: { region: "EU" }, shared_as: "sales.orders_eu" })` */
  async alterShare(name, given = {}) {
    const { add_table, remove_table, partition, shared_as, with_history } = keywords(given, ["add_table", "remove_table", "partition", "shared_as", "with_history"]);
    one({ add_table }, { remove_table });
    return this.sql(statement("ALTER SHARE {name}[ ADD TABLE {add_table}][ PARTITION ({partition})][ AS {shared_as}][ WITH HISTORY{with_history}][ REMOVE TABLE {remove_table}]", { name: as.table(name), add_table: as.table(add_table), remove_table: as.table(remove_table), partition: as.equals(partition), shared_as: as.table(shared_as), with_history: as.flag(with_history) }));
  }

  /** Drops a share; its tables stay. */
  async dropShare(name, given = {}) {
    const { if_exists } = keywords(given, ["if_exists"]);
    return this.sql(statement("DROP SHARE[ IF EXISTS{if_exists}] {name}", { name: as.table(name), if_exists: as.flag(if_exists) }));
  }

  /** Someone outside who may read shares; the answer's `profile` is what they connect with, shown this once. `grant` gives them a
   * share. */
  async createRecipient(name, given = {}) {
    const { comment, expires_in, if_not_exists } = keywords(given, ["comment", "expires_in", "if_not_exists"]);
    return this.sql(statement("CREATE RECIPIENT[ IF NOT EXISTS{if_not_exists}] {name}[ COMMENT {comment}][ EXPIRES IN {expires_in}]", { name: as.table(name), comment: as.text(comment), expires_in: as.text(expires_in), if_not_exists: as.flag(if_not_exists) }));
  }

  /** A new token for a recipient (`rotate_token`): the answer's `profile` is shown this once, and the old token ends.
   * `db.alterRecipient("them", { rotate_token: true, expires_in: "90 days" })` */
  async alterRecipient(name, given = {}) {
    const { expires_in, rotate_token } = keywords(given, ["expires_in", "rotate_token"]);
    one({ rotate_token });
    return this.sql(statement("ALTER RECIPIENT {name} {actions}[ EXPIRES IN {expires_in}]", { name: as.table(name), expires_in: as.text(expires_in), actions: actions(["ROTATE TOKEN", as.flag(rotate_token)]) }));
  }

  /** Drops a recipient, whose token ends. */
  async dropRecipient(name, given = {}) {
    const { if_exists } = keywords(given, ["if_exists"]);
    return this.sql(statement("DROP RECIPIENT[ IF EXISTS{if_exists}] {name}", { name: as.table(name), if_exists: as.flag(if_exists) }));
  }

  /** Drops a function. */
  async dropFunction(name, given = {}) {
    const { if_exists, cascade } = keywords(given, ["if_exists", "cascade"]);
    return this.sql(statement("DROP FUNCTION[ IF EXISTS{if_exists}] {name}[ CASCADE{cascade}]", { name: as.table(name), if_exists: as.flag(if_exists), cascade: as.flag(cascade) }));
  }

  /** Drops a procedure. */
  async dropProcedure(name, given = {}) {
    const { if_exists } = keywords(given, ["if_exists"]);
    return this.sql(statement("DROP PROCEDURE[ IF EXISTS{if_exists}] {name}", { name: as.table(name), if_exists: as.flag(if_exists) }));
  }

  /** Changes a task: one of `suspend`, `resume` and `set`.
   * `db.alterTask("nightly", { suspend: true })` */
  async alterTask(name, given = {}) {
    const { suspend, resume, set } = keywords(given, ["suspend", "resume", "set"]);
    one({ suspend }, { resume }, { set });
    return this.sql(statement("ALTER TASK {name} {actions}", { name: as.table(name), actions: actions(["SUSPEND", as.flag(suspend)], ["RESUME", as.flag(resume)], ["SET ({})", as.settings(set)]) }));
  }

  /** Drops a task. */
  async dropTask(name, given = {}) {
    const { if_exists } = keywords(given, ["if_exists"]);
    return this.sql(statement("DROP TASK[ IF EXISTS{if_exists}] {name}", { name: as.table(name), if_exists: as.flag(if_exists) }));
  }

  /** Writes every table's newest rows into Parquet now, as the lake does by itself in time. */
  async checkpoint(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("CHECKPOINT"));
  }

  /** Counts what a table (or every table) holds, for the planner. */
  async analyze(name = null, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("ANALYZE[ {name}]", { name: as.table(name) }));
  }

  /** A frame of the current schema's tables. */
  showTables(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW TABLES"));
  }

  /** A frame of the views. */
  showViews(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW VIEWS"));
  }

  /** A frame of the materialized views. */
  showMaterializedViews(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW MATERIALIZED VIEWS"));
  }

  /** A frame of the schemas. */
  showSchemas(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW SCHEMAS"));
  }

  /** A frame of the databases: this one and those attached. */
  showDatabases(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW DATABASES"));
  }

  /** A frame of the functions, the built-in ones too. */
  showFunctions(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW FUNCTIONS"));
  }

  /** A frame of the procedures. */
  showProcedures(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW PROCEDURES"));
  }

  /** A frame of the tasks. */
  showTasks(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW TASKS"));
  }

  /** A frame of the users. */
  showUsers(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW USERS"));
  }

  /** A frame of the roles. */
  showRoles(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW ROLES"));
  }

  /** A frame of the grants. */
  showGrants(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW GRANTS"));
  }

  /** A frame of the secrets, never their keys. */
  showSecrets(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW SECRETS"));
  }

  /** A frame of the connections. */
  showConnections(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW CONNECTIONS"));
  }

  /** A frame of the shares. */
  showShares(given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW SHARES"));
  }

  /** A frame of a table's columns: their names, types, keys and defaults. */
  describeTable(name, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("DESCRIBE {name}", { name: as.table(name) }));
  }

  /** A frame of the SQL that makes a table again, with its comments and options. */
  showCreateTable(name, given = {}) {
    keywords(given, []); // (it has none: one that is given is refused, not dropped)
    return this.sql(statement("SHOW CREATE TABLE {name}", { name: as.table(name) }));
  }
}
