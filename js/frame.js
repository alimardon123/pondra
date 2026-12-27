// Frames: queries written in JavaScript, run as SQL (ADR-023): a port of python/pondra/frame.py with
// nodejs-polars' names (`withColumns`, `groupBy`, `isNull`, `nUnique`, `joinAsof`…).
//
//   const top = db.table("orders").filter(col("amount").gt(100)).groupBy("user").agg(col("amount").sum());
//   for (const row of await top) …             // (awaiting a frame runs it: its rows)
//   await top.writeTable("big_spenders");     // (a table, as the rows of the frame)
//
// A frame is a query that hasn't run yet. Each method returns a new frame, each step a CTE of one SQL
// statement (`await frame.sql()`), and running it sends that statement to the node: the same plan,
// speed and answer as the SQL.
//
// Python asks the node for a step's columns while the step is built. Here that answer comes later, so
// a step that needs the columns keeps its SQL (or its sort) as a promise. The CTE names are still made
// when each step is built, in frame.py's order, so the SQL text is the one frame.py writes.

const isPromise = (x) => x instanceof Promise;
export const isPlain = (x) => x !== null && typeof x === "object" && Object.getPrototypeOf(x) === Object.prototype;
const handled = (p) => { p.catch(() => {}); return p; }; // (a promise nobody waits for is no unhandled error)
const then = (p, fn) => handled(p.then(fn));
const WORD = /^[A-Za-z_][A-Za-z0-9_]*$/;
const WITH_START = /^\s*(?:(?:--[^\n]*\n|\/\*[\s\S]*?\*\/)\s*)*WITH\s+(RECURSIVE\s+)?/i;
const STATEMENT = /^\s*(?:(?:--[^\n]*\n|\/\*[\s\S]*?\*\/)\s*)*(EXPLAIN|SHOW|DESCRIBE|DESC|SUMMARIZE)\b/i;

let ids = 0; // (frame.py's `_ids`: the names of the steps, _1, _2…, and of the joins' sides)
const MARK = "\ua78f"; // (a letter no name has: it marks the numbers `nextId` gave, `_ꞏ17`, for `numbered`)
const nextId = () => `${MARK}${++ids}`;

/** `sql` with the names the frames' steps were given (`_ꞏ17`, and a join's sides, `_lꞏ18`) as `_1`, `_l2`, … in the order they stand: a
 * frame made again is the same statement again, so the node finds the plan or the answer it kept for it (frame.py's `_numbered`). A number
 * that a name in the text has already (another frame's `sql()`, written into this one's) is passed over. */
function numbered(sql) {
  if (!sql.includes(MARK)) return sql;
  const taken = new Set([...sql.matchAll(/(?<![\p{L}\p{N}_])_[a-z]?(\d+)(?![\p{L}\p{N}_])/gu)].map((m) => m[1]));
  const given = new Map();
  let last = 0;
  return sql.replace(NUMBERED, (_, side, n) => {
    if (!given.has(n)) {
      do last++; while (taken.has(String(last)));
      given.set(n, last);
    }
    return `_${side}${given.get(n)}`;
  });
}
const NUMBERED = new RegExp(`(?<![\\p{L}\\p{N}_])_([a-z]?)${MARK}(\\d+)`, "gu");

/** `fn` of `values` at once, or, when one is a promise, once they all are. */
function later(values, fn) {
  return values.some(isPromise) ? then(Promise.all(values), fn) : fn(values);
}

// ---------------------------------------------------------------- SQL text of values

export const quote = (name) => `"${String(name).replaceAll('"', '""')}"`;
/** A table's name as SQL, each dotted part quoted: a plain word in lower case, as the node reads one unquoted; a part
 * already quoted as written; any other part as it is (frame.py's `_table_name`). */
export const tableName = (name) => (String(name).match(/"(?:[^"]|"")*"|[^.]+/g) ?? []).map((p) => (p.startsWith('"') ? p : quote(/^[A-Za-z_]\w*$/.test(p) ? p.toLowerCase() : p))).join(".");
const ident = (name) => (name === "*" ? "*" : String(name).split(".").map(quote).join("."));

/** A float as Python writes it (frame.py's `repr`): the shortest digits, an exponent past 1e16 or below 1e-4. */
function floatText(x) {
  if (Number.isNaN(x)) return "nan";
  if (!Number.isFinite(x)) return x > 0 ? "inf" : "-inf";
  const [mantissa, exponent] = x.toExponential().split("e");
  const e = Number(exponent);
  if (e >= -4 && e < 16) return String(x);
  return `${mantissa}e${e < 0 ? "-" : "+"}${String(Math.abs(e)).padStart(2, "0")}`;
}

/** A float that is whole, as Python's `str` has it ("1.0"): frame.py's `float(fraction)`. */
const pyFloat = (x) => (Number.isInteger(x) ? `${x}.0` : floatText(x));

/** A Date as a naive timestamp in UTC (frame.py's `isoformat(sep=" ")`: microseconds only if any). */
function timestampText(d) {
  const iso = d.toISOString();
  const ms = iso.slice(20, 23);
  return `${iso.slice(0, 10)} ${iso.slice(11, 19)}${ms === "000" ? "" : `.${ms}000`}`;
}

export const isBytes = (v) => v instanceof Uint8Array || v instanceof ArrayBuffer;
export const hex = (bytes) => Array.from(new Uint8Array(bytes), (b) => b.toString(16).padStart(2, "0")).join("");

/** A JavaScript value as a SQL literal. A whole number is an integer (write `.cast("DOUBLE")` for a
 * double); a fraction is a double, as frame.py writes Python floats. */
export function literal(v) {
  if (v === null || v === undefined) return "NULL";
  if (typeof v === "boolean") return v ? "TRUE" : "FALSE";
  if (typeof v === "bigint") return String(v);
  if (typeof v === "number") return Number.isInteger(v) ? BigInt(v).toString() : `CAST('${floatText(v)}' AS DOUBLE)`;
  if (typeof v === "string") return `'${v.replaceAll("'", "''")}'`;
  if (v instanceof Date) return `TIMESTAMP '${timestampText(v)}'`;
  if (Array.isArray(v)) return `[${v.map((x) => literal(x)).join(", ")}]`;
  if (isBytes(v)) return `X'${hex(v)}'`;
  throw new TypeError(`${typeof v} isn't a SQL value here: use numbers, text, true or false, Dates, bytes, arrays or null`);
}

/** A statement and its `$name`s' values as JSON: what JSON has no form for (a BigInt, NaN and the infinities, bytes) as the SQL `literal` writes. */
export const requestJson = (sql, params) => JSON.stringify({ sql, params }, function (k, v) {
  const given = this[k]; // (as it was given: a Buffer has a JSON form of its own)
  return typeof given === "bigint" || (typeof given === "number" && !Number.isFinite(given)) || isBytes(given) ? { sql: literal(given) } : v;
});

const BIG = /[:,[-]\d{16}/; // (a number of 16 digits or more before any point: a double's fraction, 0.3333333333333333, isn't one)
const TOKENS = /\\.|"|-?\d[\d.eE+-]{15,400}/g;
/** An answer's JSON, an integer past 2^53 as its digits' text (a Number would be another integer). An answer with no such number is parsed as it is. */
export function fromJson(text) {
  if (!BIG.test(text)) return JSON.parse(text);
  let inside = false; // (in a string: its digits are left alone)
  return JSON.parse(text.replace(TOKENS, (t) => {
    if (t === '"') inside = !inside;
    return !inside && /^-?\d+$/.test(t) && !Number.isSafeInteger(Number(t)) ? `"${t}"` : t;
  }));
}

/** One cell's condition as SQL (`"region" = 'north'`, `"day" IS NULL`); a column's name always quoted, so a word SQL keeps
 * (`order`) is a column too, as the node's MCP door writes it (12-02 audit L8). */
export function cellCondition(column, value) {
  const name = `"${String(column).replaceAll('"', '""')}"`;
  return value === null || value === undefined ? `${name} IS NULL` : `${name} = ${literal(value)}`;
}

const SQL_TYPES = new Map(Object.entries({
  int8: "TINYINT", int16: "SMALLINT", int32: "INT", int64: "BIGINT", uint8: "TINYINT UNSIGNED", uint16: "SMALLINT UNSIGNED",
  uint32: "INT UNSIGNED", uint64: "BIGINT UNSIGNED", float32: "REAL", float64: "DOUBLE", utf8: "VARCHAR", string: "VARCHAR",
  str: "VARCHAR", boolean: "BOOLEAN", bool: "BOOLEAN", date: "DATE", datetime: "TIMESTAMP", int: "BIGINT", float: "DOUBLE",
}));

/** A SQL type from a Polars-style name, a JavaScript one (`"int"`, `"str"`), or SQL itself: `"BIGINT"`. */
export function sqlType(t) {
  const name = String(t);
  return SQL_TYPES.get(name.split("(")[0].toLowerCase()) ?? name;
}

// A cast to one of these drops a fraction toward zero, as Polars and PySpark cast (`pondra_truncate`); SQL's
// own CAST rounds it (invariant 293). The same text as Python's `_cast_sql`.
const INTEGER_SQL = new Set(["TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT"]);

/** `x` cast to the SQL type `t` (from `sqlType`): an integer type truncates, any other is a plain CAST. */
function castSql(x, t) {
  const word = t.replace(/\(/g, " ").trim().split(/\s+/)[0].toUpperCase(); // (TINYINT UNSIGNED is an integer; DECIMAL(10, 2) is not)
  return INTEGER_SQL.has(word) ? `CAST(pondra_truncate(${x}) AS ${t})` : `CAST(${x} AS ${t})`;
}

const sqlOf = (x) => (x instanceof Expr ? x.sql : literal(x));

/** Python's `re.escape`, for `replace(…, {literal: true})`. */
const RE_SPECIAL = new Set("()[]{}?*+-|^$\\.&~# \t\n\r\v\f");
const pyEscape = (s) => [...s].map((c) => (RE_SPECIAL.has(c) ? `\\${c}` : c)).join("");

// ---------------------------------------------------------------- expressions

/** A column expression: its SQL, and the name its column gets (Polars': the first column in it). */
export class Expr {
  constructor(sql, name = null, over = null) {
    this.sql = sql;
    this.name = name;
    this._over = over; // (how `.over(…)` places it in a window; null: `sql OVER (…)`)
    this._text = false; // text for certain (a string, or text joined to one): `+` joins it, as Polars' does
  }

  _op(op, other, right = false) {
    const o = expr(other);
    const [a, b] = right ? [o, this] : [this, o];
    if (op === "+" && (a._text || b._text)) {
      const out = new Expr(`(${a.sql} || ${b.sql})`, a.name || b.name);
      out._text = true;
      return out;
    }
    return new Expr(`(${a.sql} ${op} ${b.sql})`, a.name || b.name);
  }

  _fn(f, args = [], name = null) {
    return new Expr(`${f}(${[this.sql, ...args.map(sqlOf)].join(", ")})`, name || this.name);
  }

  // (Python's operators: `2 - col("x")` is `lit(2).sub(col("x"))`)
  add(o) { return this._op("+", o); }
  sub(o) { return this._op("-", o); }
  mul(o) { return this._op("*", o); }
  mod(o) { return this._op("%", o); }
  eq(o) { return this._op("=", o); }
  neq(o) { return this._op("<>", o); }
  lt(o) { return this._op("<", o); }
  ltEq(o) { return this._op("<=", o); }
  gt(o) { return this._op(">", o); }
  gtEq(o) { return this._op(">=", o); }
  and(o) { return this._op("AND", o); }
  or(o) { return this._op("OR", o); }
  neg() { return new Expr(`(- ${this.sql})`, this.name); }
  pow(o) { return new Expr(`power(${this.sql}, ${expr(o).sql})`, this.name); }
  div(o) { return new Expr(`(CAST(${this.sql} AS DOUBLE) / ${expr(o).sql})`, this.name); } // (Polars: always a true division, as a float)
  floorDiv(o) { return floordiv(this, expr(o), this.name); }

  alias(name) {
    const out = new Expr(this.sql, name, this._over);
    out._text = this._text;
    return out;
  }

  cast(dtype) { return new Expr(castSql(this.sql, sqlType(dtype)), this.name); }

  /** In a list of values (none: false), or in a frame's rows: `IN (its query)`, as Python's `is_in`. NULLs on the right are left out (Polars keeps the rows not found). */
  isIn(values) {
    if (values instanceof Frame) return new Expr(`(${this.sql} IN (SELECT v FROM (${values._sqlNow("isIn")}) AS t(v) WHERE v IS NOT NULL))`, this.name);
    const vals = values.filter((v) => v != null);
    return vals.length ? new Expr(`(${this.sql} IN (${vals.map((v) => literal(v)).join(", ")}))`, this.name) : lit(false).alias(this.name);
  }

  isBetween(lower, upper, { closed = "both" } = {}) {
    const lo = closed === "both" || closed === "left" ? ">=" : ">";
    const hi = closed === "both" || closed === "right" ? "<=" : "<";
    return new Expr(`(${this.sql} ${lo} ${expr(lower).sql} AND ${this.sql} ${hi} ${expr(upper).sql})`, this.name);
  }

  /** Polars' rounding: a half to the even neighbour (SQL's round() goes away from zero). */
  round(decimals = 0, { mode = "half_to_even" } = {}) {
    if (mode !== "half_to_even") return this._fn("round", [lit(decimals)]);
    const k = 10 ** decimals;
    const x = `(${this.sql} * ${k})`;
    return new Expr(`(CASE WHEN abs(${x} - trunc(${x})) = 0.5 THEN 2 * round(${x} / 2) ELSE round(${x}) END / ${k})`, this.name);
  }

  log(base = Math.E) { return base === Math.E ? this._fn("ln") : new Expr(`log(${literal(base)}, ${this.sql})`, this.name); }

  clip(lower = null, upper = null) { // (null stays null: SQL's greatest() skips nulls)
    let e = lower == null ? this : new Expr(`greatest(${this.sql}, ${expr(lower).sql})`, this.name);
    e = upper == null ? e : new Expr(`least(${e.sql}, ${expr(upper).sql})`, this.name);
    return new Expr(`CASE WHEN ${this.sql} IS NULL THEN NULL ELSE ${e.sql} END`, this.name);
  }

  // aggregations (Polars' names; std and var with ddof 1)
  std(ddof = 1) { return this._fn(ddof === 1 ? "stddev_samp" : "stddev_pop"); }
  var(ddof = 1) { return this._fn(ddof === 1 ? "var_samp" : "var_pop"); }

  // windows
  /** This expression per group of rows (SQL's `OVER (PARTITION BY … ORDER BY …)`). */
  over(partitionBy = null, { orderBy = null, descending = false } = {}) {
    const parts = exprs(partitionBy).map((c) => c.sql);
    const order = exprs(orderBy).map((c) => `${c.sql} ${descending ? "DESC" : "ASC"}`);
    const clause = [parts.length ? `PARTITION BY ${parts.join(", ")}` : "", order.length ? `ORDER BY ${order.join(", ")}` : ""].filter(Boolean).join(" ");
    return new Expr(this._over ? this._over(clause, parts) : `${this.sql} OVER (${clause})`, this.name);
  }

  shift(n = 1) {
    const f = n >= 0 ? "lag" : "lead";
    return new Expr(`${f}(${this.sql}, ${Math.abs(n)})`, this.name, (w) => `${f}(${this.sql}, ${Math.abs(n)}) OVER (${w})`);
  }

  cumSum() { return new Expr(`sum(${this.sql})`, this.name, (w) => `sum(${this.sql}) OVER (${w} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`); }

  /** Rank by this column's values (Polars' methods: average, min, max, dense, ordinal). */
  rank(method = "average", { descending = false } = {}) {
    const forms = new Map(["min", "dense", "ordinal", "max", "average"].map((m) => [m, m]));
    if (!forms.has(method)) throw new Error(`rank("${method}"): average, min, max, dense or ordinal`);
    const way = `ORDER BY ${this.sql} ${descending ? "DESC" : "ASC"}`;
    const place = (_, parts) => {
      const p = parts.length ? `PARTITION BY ${parts.join(", ")} ` : "";
      const ties = `count(*) OVER (PARTITION BY ${[...parts, this.sql].join(", ")})`;
      const r = {
        min: `rank() OVER (${p}${way})`, dense: `dense_rank() OVER (${p}${way})`, ordinal: `row_number() OVER (${p}${way})`,
        max: `(rank() OVER (${p}${way}) + ${ties} - 1)`, average: `(rank() OVER (${p}${way}) + (${ties} - 1) / 2.0)`,
      }[method];
      return `CASE WHEN ${this.sql} IS NULL THEN NULL ELSE ${r} END`;
    };
    return new Expr(place("", []), this.name, place);
  }

  // --- verbs from tools/frame_verbs.json (tools/frame_verbs.py --write): don't edit by hand ---
  not() { return new Expr(`(NOT ${this.sql})`, this.name); }
  isNull() { return new Expr(`(${this.sql} IS NULL)`, this.name); }
  isNotNull() { return new Expr(`(${this.sql} IS NOT NULL)`, this.name); }
  isNan() { return new Expr(`isnan(${this.sql})`, this.name); }
  fillNull(value) { return new Expr(`coalesce(${this.sql}, ${expr(value).sql})`, this.name); }
  fillNan(value) { return new Expr(`CASE WHEN isnan(${this.sql}) THEN ${expr(value).sql} ELSE ${this.sql} END`, this.name); }
  abs() { return new Expr(`abs(${this.sql})`, this.name); }
  sqrt() { return new Expr(`sqrt(${this.sql})`, this.name); }
  exp() { return new Expr(`exp(${this.sql})`, this.name); }
  floor() { return new Expr(`floor(${this.sql})`, this.name); }
  ceil() { return new Expr(`ceil(${this.sql})`, this.name); }
  sum() { return new Expr(`sum(${this.sql})`, this.name); }
  mean() { return new Expr(`avg(${this.sql})`, this.name); }
  min() { return new Expr(`min(${this.sql})`, this.name); }
  max() { return new Expr(`max(${this.sql})`, this.name); }
  count() { return new Expr(`count(${this.sql})`, this.name); }
  nUnique() { return new Expr(`count(DISTINCT ${this.sql}) + coalesce(max(CASE WHEN ${this.sql} IS NULL THEN 1 ELSE 0 END), 0)`, this.name); }
  first() { return new Expr(`first_value(${this.sql})`, this.name); }
  last() { return new Expr(`last_value(${this.sql})`, this.name); }
  median() { return new Expr(`median(${this.sql})`, this.name); }
  quantile(q) { return new Expr(`approx_percentile_cont(${literal(q)}) WITHIN GROUP (ORDER BY ${this.sql})`, this.name); }
  any() { return new Expr(`bool_or(${this.sql})`, this.name); }
  all() { return new Expr(`bool_and(${this.sql})`, this.name); }
  // --- end of the verbs from tools/frame_verbs.json ---

  get str() { return new StrNs(this); }
  get dt() { return new DtNs(this); }
}

// A replacement text as Polars writes it (`$1` or `${1}` is a group, `$0` the whole match, `$$` a `$`; all of it text where
// `asText`), as `regexp_replace` reads one: `\\1`, `\\&`, and a backslash doubled. An expression stays as it is.
const replacement = (value, asText) => (value instanceof Expr ? value : value.replace(asText ? /\\/g : /\\|\$\$|\$\{(\w+)\}|\$(\w+)/g, (m, braced, bare) => {
  if (m === "\\" || m === "$$") return m === "$$" ? "$" : "\\\\";
  const n = braced ?? bare;
  if (!/^\d$/.test(n)) throw new Error(`replace: ${m} in ${JSON.stringify(value)} names a group by a word; write its number in braces, as \${1}`);
  return n === "0" ? "\\&" : `\\${n}`;
}));

/** `.str`: text functions, with Polars' names. A pattern's `.` stops at a newline, as Polars' does (the flag `p`). */
class StrNs {
  constructor(e) { this.e = e; }
  _f(f, ...args) { return this.e._fn(f, args.map((a) => (a instanceof Expr ? a : lit(a)))); }

  contains(pattern, { literal: asText = false } = {}) {
    return asText ? new Expr(`(strpos(${this.e.sql}, ${literal(pattern)}) > 0)`, this.e.name) : this._f("regexp_like", pattern, "p");
  }

  replace(pattern, value, { literal: asText = false } = {}) { return this._f("regexp_replace", asText ? pyEscape(pattern) : pattern, replacement(value, asText), "p"); }
  replaceAll(pattern, value, { literal: asText = false } = {}) { return this._f("regexp_replace", asText ? pyEscape(pattern) : pattern, replacement(value, asText), "gp"); }

  slice(offset, length = null) { return length == null ? this._f("substr", offset + 1) : this._f("substr", offset + 1, length); }
  stripChars(characters = null) { return characters == null ? this._f("trim") : new Expr(`btrim(${this.e.sql}, ${literal(characters)})`, this.e.name); }
  toDate(format = null) { return format == null ? this._f("to_date") : this._f("to_date", format); }
  toDatetime(format = null) { // (a clock with no zone, as Polars' is)
    const at = format == null ? this._f("to_timestamp") : this._f("to_timestamp", format);
    return new Expr(`CAST(${at.sql} AS TIMESTAMP)`, this.e.name);
  }

  // --- verbs from tools/frame_verbs.json (tools/frame_verbs.py --write): don't edit by hand ---
  toLowerCase() { return new Expr(`lower(${this.e.sql})`, this.e.name); }
  toUpperCase() { return new Expr(`upper(${this.e.sql})`, this.e.name); }
  lenChars() { return new Expr(`character_length(${this.e.sql})`, this.e.name); }
  lenBytes() { return new Expr(`octet_length(${this.e.sql})`, this.e.name); }
  startsWith(prefix) { return new Expr(`starts_with(${this.e.sql}, ${expr(prefix).sql})`, this.e.name); }
  endsWith(suffix) { return new Expr(`ends_with(${this.e.sql}, ${expr(suffix).sql})`, this.e.name); }
  split(by) { return new Expr(`string_to_array(${this.e.sql}, ${expr(by).sql})`, this.e.name); }
  // --- end of the verbs from tools/frame_verbs.json ---
}

const UNITS = new Map(Object.entries({ us: "microsecond", ms: "millisecond", s: "second", m: "minute", h: "hour", d: "day", w: "week", mo: "month", q: "quarter", y: "year" }));
// The microseconds in one whole unit of `epoch` (`s` and `ms` are floored; `us` is itself, `ns` is 1,000 of them).
const EPOCH_DIVISORS = new Map([["s", 1_000_000], ["ms", 1_000]]);

/** `.dt`: date and time functions, with Polars' names. */
class DtNs {
  constructor(e) { this.e = e; }

  /** Down to the start of its `every`: "1h", "15m", "1d", "1mo"… */
  truncate(every) {
    const m = /^(\d+)([a-z]+)$/.exec(every);
    if (!m || !UNITS.has(m[2])) throw new Error(`truncate("${every}"): a count and a unit, as "1h" or "15m"`);
    const [, n, u] = m;
    const unit = UNITS.get(u);
    return n === "1"
      ? new Expr(`date_trunc('${unit}', ${this.e.sql})`, this.e.name)
      : new Expr(`date_bin(INTERVAL '${n} ${unit}s', ${this.e.sql}, TIMESTAMP '1970-01-01')`, this.e.name);
  }

  epoch(timeUnit = "us") {
    if (!["s", "ms", "us", "ns"].includes(timeUnit)) throw new Error(`epoch("${timeUnit}"): s, ms, us or ns`);
    // The same SQL as frame.py's: the microseconds since 1970 in integers, then whole units floored as Polars floors them
    // (a float would round a fraction now, `casts::Rounds`; a time before 1970 floors, not cut toward 0). A zoned time keeps its instant.
    const u = `arrow_cast(arrow_cast(${this.e.sql}, 'Timestamp(Microsecond, None)'), 'Int64')`;
    if (timeUnit === "us") return new Expr(u, this.e.name);
    if (timeUnit === "ns") return new Expr(`${u} * 1000`, this.e.name);
    const d = EPOCH_DIVISORS.get(timeUnit);
    return new Expr(`(${u} - ((${u} % ${d}) + ${d}) % ${d}) / ${d}`, this.e.name);
  }

  // --- verbs from tools/frame_verbs.json (tools/frame_verbs.py --write): don't edit by hand ---
  year() { return new Expr(`CAST(pondra_truncate(date_part('year', ${this.e.sql})) AS BIGINT)`, this.e.name); }
  month() { return new Expr(`CAST(pondra_truncate(date_part('month', ${this.e.sql})) AS BIGINT)`, this.e.name); }
  day() { return new Expr(`CAST(pondra_truncate(date_part('day', ${this.e.sql})) AS BIGINT)`, this.e.name); }
  hour() { return new Expr(`CAST(pondra_truncate(date_part('hour', ${this.e.sql})) AS BIGINT)`, this.e.name); }
  minute() { return new Expr(`CAST(pondra_truncate(date_part('minute', ${this.e.sql})) AS BIGINT)`, this.e.name); }
  second() { return new Expr(`CAST(pondra_truncate(date_part('second', ${this.e.sql})) AS BIGINT)`, this.e.name); }
  quarter() { return new Expr(`CAST(pondra_truncate(date_part('quarter', ${this.e.sql})) AS BIGINT)`, this.e.name); }
  ordinalDay() { return new Expr(`CAST(pondra_truncate(date_part('doy', ${this.e.sql})) AS BIGINT)`, this.e.name); }
  weekday() { return new Expr(`CAST(pondra_truncate((date_part('dow', ${this.e.sql}) + 6) % 7 + 1) AS BIGINT)`, this.e.name); }
  date() { return new Expr(`CAST(${this.e.sql} AS DATE)`, this.e.name); }
  strftime(format) { return new Expr(`to_char(${this.e.sql}, ${literal(format)})`, this.e.name); }
  // --- end of the verbs from tools/frame_verbs.json ---
}

/** A column: `col("amount")`, `col("s.amount")` (of the table called s), `col("*")`. */
export function col(name) {
  return new Expr(ident(name), name === "*" ? null : String(name).split(".").at(-1));
}

/** A value as an expression; a string is text, not SQL. */
export function lit(value) {
  if (value instanceof Expr) return value;
  const out = new Expr(literal(value), "literal");
  out._text = typeof value === "string";
  return out;
}

/** A SQL expression as it is, `AS name` included: `sqlExpr("CASE WHEN qty > 10 THEN 'big' END AS size")`. */
export function sqlExpr(sql) {
  const m = /^\s*([\s\S]+?)\s+AS\s+("(?:[^"]|"")+"|[A-Za-z_][A-Za-z0-9_]*)\s*$/i.exec(sql);
  if (m && balanced(m[1])) {
    const name = m[2];
    return new Expr(`(${m[1]})`, name.startsWith('"') ? name.slice(1, -1).replaceAll('""', '"') : name.toLowerCase());
  }
  const text = sql.trim();
  return new Expr(`(${text})`, WORD.test(text) ? text.toLowerCase() : null);
}

/** No AS inside parentheses or a CASE: the last AS is the alias's. */
function balanced(s) {
  let depth = 0;
  for (const ch of s.replace(/'(?:[^']|'')*'/g, "''")) {
    depth += ch === "(" ? 1 : ch === ")" ? -1 : 0;
    if (depth < 0) return false;
  }
  return depth === 0 && !/\bCASE\b(?!.*\bEND\b)/i.test(s);
}

/** The number of rows (in each group): `count(*)`. */
export const len = () => new Expr("count(*)", "len");

/** Every column: `*`. */
export const all = () => col("*");

/** `when(cond).then(value).when(cond).then(value).otherwise(value)`. */
export function when(condition) {
  return new When([], expr(condition, true));
}

class When {
  constructor(done, cond) {
    this.done = done;
    this.cond = cond;
  }

  then(value, reject) {
    // (`await when(…)` calls `then` as a promise does: a condition is not a value, so refuse it by name)
    if (typeof reject === "function") throw new TypeError("when(…) isn't a value yet: add .then(value) and .otherwise(value)");
    return new Then([...this.done, [this.cond, expr(value)]]);
  }
}

class Then extends Expr {
  constructor(cases, otherwise = null) {
    const body = cases.map(([c, v]) => `WHEN ${c.sql} THEN ${v.sql}`).join(" ");
    super(`CASE ${body}${otherwise !== null ? ` ELSE ${otherwise.sql}` : ""} END`, cases[0][1].name);
    this.cases = cases;
  }

  when(condition) { return new When(this.cases, expr(condition, true)); }
  otherwise(value) { return new Then(this.cases, expr(value)); }
}

/** A call of one of the lake's functions (`CREATE FUNCTION`, `db.function`), or any SQL function, in
 * an expression: `fn.slug(col("title"))`, or `fn("ops.slug", col("title"))` for one in a schema. */
function callFn(name, ...args) {
  const first = args.find((a) => a instanceof Expr);
  return new Expr(`${name}(${args.map(sqlOf).join(", ")})`, first ? first.name : name.split(".").at(-1));
}

export const fn = new Proxy(callFn, {
  get: (target, name) => (typeof name === "symbol" || name === "then" ? Reflect.get(target, name) : (...args) => callFn(name, ...args)),
});

/** The first of the values that isn't null, per row. */
export function coalesce(...xs) {
  const es = xs.map((e) => expr(e));
  return new Expr(`coalesce(${es.map((e) => e.sql).join(", ")})`, es[0].name);
}

/** Text joined: `concatStr([col("a"), "-", col("b")], "")`, nulls skipped (SQL's concat_ws). */
export function concatStr(xs, separator = "") {
  const es = xs.map((e) => expr(e));
  return new Expr(`concat_ws(${literal(separator)}, ${es.map((e) => e.sql).join(", ")})`, es[0].name);
}

export const sum = (name) => col(name).sum();
export const mean = (name) => col(name).mean();
export const min = (name) => col(name).min();
export const max = (name) => col(name).max();
export const count = (name) => col(name).count();
export const nUnique = (name) => col(name).nUnique();
export const median = (name) => col(name).median();
export const first = (name) => col(name).first();
export const last = (name) => col(name).last();

function floordiv(a, b, name) { // (a // b as Python and Polars have it: rounded toward minus infinity, of a's and b's type)
  return new Expr(`((${a.sql}) - (((${a.sql}) % (${b.sql})) + (${b.sql})) % (${b.sql})) / (${b.sql})`, name);
}

/** An expression from what a method was given: itself, a SQL snippet (`sql`), or a value. */
function expr(x, sql = false) {
  if (x instanceof Expr) return x;
  if (sql && typeof x === "string") return sqlExpr(x);
  return lit(x);
}

/** A string names a column where Polars' would (`select("a")`); one that isn't a plain name is SQL. */
function column(x) {
  if (typeof x === "string") return x === "*" || WORD.test(x) ? col(x) : sqlExpr(x);
  return expr(x);
}

function exprs(xs) {
  if (xs === null || xs === undefined) return [];
  return (Array.isArray(xs) ? xs : [xs]).map(column);
}

const flat = (xs) => xs.flatMap((x) => (Array.isArray(x) ? flat(x) : [x]));

/** `expr AS name`, unless the expression is the column itself. */
const named = (e) => (e.name && e.sql !== ident(e.name) ? `${e.sql} AS ${quote(e.name)}` : e.sql);

/** The keyword arguments of a call taking expressions: a trailing plain object is `name: expr` pairs. */
function takeNamed(args) {
  const last = args[args.length - 1];
  return isPlain(last) ? [args.slice(0, -1), Object.entries(last)] : [args, []];
}

// Arrow's type names, as the node reports them (`format=typed`), for `fillNull`'s kinds.
const INTEGER = /^U?Int(8|16|32|64)$/;
const FLOAT = /^Float(16|32|64)$/;
const DECIMAL = /^Decimal/;
const STRING = /^(Utf8|LargeUtf8|Utf8View)$/;
const TEMPORAL = /^(Date(32|64)|Time(32|64)|Timestamp|Duration|Interval)/;

/** Does a column of this type take a fill of this kind (frame.py's pyarrow checks)? */
function kindOf(type, kind) {
  switch (kind) {
    case "boolean": return type === "Boolean";
    case "integer": return INTEGER.test(type) || FLOAT.test(type) || DECIMAL.test(type);
    case "float": return FLOAT.test(type) || DECIMAL.test(type);
    case "string": return STRING.test(type);
    default: return TEMPORAL.test(type);
  }
}

/** The kind a fill value gives: an integer fills whole numbers too; a fraction, doubles only. */
function fillKind(v) {
  if (typeof v === "boolean") return "boolean";
  if (typeof v === "string") return "string";
  if (typeof v === "number") return Number.isInteger(v) ? "integer" : "float";
  return "temporal";
}

// ---------------------------------------------------------------- frames

/** `query` with `steps` (`name AS (…)`) as its CTEs: first in its own WITH where it has one. */
function stepped(query, steps) {
  if (!steps.length) return numbered(query);
  const ours = steps.join(",\n     ");
  const m = WITH_START.exec(query);
  if (m) return numbered(`WITH ${m[1] || ""}${ours},\n     ${query.slice(m[0].length)}`); // (SQL with a WITH of its own: ours go first in it)
  return numbered(`WITH ${ours}\n${query}`);
}

/** A query that hasn't run yet, over a lake. `await frame.sql()` is its statement. */
export class Frame {
  /**
   * `query`: the SQL, or a promise of it. `ctes`: name → SQL (text or a promise), in order. `rel`: the
   * name this frame is, if it is one (a table, or a step that keeps its input). `order`: the sort in
   * effect, `[SQL, column name]` pairs (or a promise of them). `table`: the table a write changes.
   */
  constructor(con, query, { ctes = new Map(), rel = null, params = {}, order = null, table = null } = {}) {
    this._con = con;
    this._query = query;
    this._ctes = new Map(ctes);
    this._rel = rel;
    this._params = { ...params };
    this._order = order;
    this._table = table;
    this._types = null; // (the columns: asked of the node once, as frame.py's `schema`)
    for (const p of [query, order, ...ctes.values()]) if (isPromise(p)) handled(p);
  }

  static fromSql(con, query, params = {}) {
    return new Frame(con, inner(query), { params, order: trailingOrder(query) });
  }

  // what it is

  /** What `console.log` shows of it in Node and Bun: its statement, as Python's repr. */
  [Symbol.for("nodejs.util.inspect.custom")]() {
    const known = ![this._query, ...this._ctes.values()].some(isPromise);
    return `<pondra Frame\n${known ? this._known() : "(a step of it waits on the node for its columns: await frame.sql() gives its SQL)"}\n>`;
  }

  /** The one SQL statement this frame is: each step a CTE. */
  async sql() {
    const query = await this._query;
    return stepped(query, await Promise.all([...this._ctes].map(async ([name, q]) => `${name} AS (${await q})`)));
  }

  /** The statement this frame is, as text now, for an expression that holds it (`isIn`: an expression's SQL is text).
   * Refused by name where a part of it is still to come from the node (a step that asked for the columns) or it has
   * parameters (an expression carries none). */
  _sqlNow(what) {
    if (Object.keys(this._params).length) throw new Error(`${what} takes a frame without parameters: its SQL goes inside an expression, which carries none`);
    if ([this._query, ...this._ctes.values()].some(isPromise)) {
      throw new Error(`${what} takes a frame whose SQL is known now, and this one's waits on the node (a step that reads its columns): await frame.sql() first and write the IN with sqlExpr`);
    }
    return this._known();
  }

  /** The statement, where every part of it is text already. */
  _known() { return stepped(this._query, [...this._ctes].map(([name, q]) => `${name} AS (${q})`)); }

  /** Is this a statement rather than a query (`EXPLAIN …`, `SHOW …`)? It runs as it is. */
  _statement() {
    return !this._ctes.size && typeof this._query === "string" && STATEMENT.test(this._query);
  }

  _first(n) { return this._statement() || this._measures() === "cut" ? this : this.limit(n); }

  /** Is this one SELECT with measures and an ORDER BY of its own (`… AS MEASURE m … ORDER BY m`)? The node takes its LIMIT in
   * it alone, not around it (a view with measures has neither). "sorted", or "cut" where it has a LIMIT already. */
  _measures() { return this._ctes.size || typeof this._query !== "string" ? null : sortedMeasures(this._query); }

  /** Its columns and their types: `[{ name, type }]`, the types as Arrow names them (`Int64`, `Utf8`). */
  schema() { return this._probe(); }

  /** Its column names. */
  columns() { return this._names(); }

  /** The rows behind this frame's numbers: `WITH q AS (<this query>) SELECT * FROM pondra.rows_behind(q.*)`, the cell's
   * columns and `where` as its WHERE, `limit` as its LIMIT (as Python's `Frame.rows_behind`). */
  async rowsBehind(cell = {}, { where, limit } = {}) {
    const text = await this.sql();
    const conditions = Object.entries(cell ?? {}).map(([k, v]) => cellCondition(k, v));
    if (where !== undefined) conditions.push(`(${where})`);
    let sql = `WITH q AS (${text})\nSELECT * FROM pondra.rows_behind(q.*)`;
    if (conditions.length) sql += ` WHERE ${conditions.join(" AND ")}`;
    if (limit !== undefined) sql += ` LIMIT ${Math.trunc(Number(limit))}`;
    return this._con.sql(sql, this._params);
  }

  _probe() {
    if (!this._types) this._types = handled((this._statement() ? this : this._step((r) => `SELECT * FROM ${r} LIMIT 0`))._typed());
    return this._types;
  }

  _names() { return then(this._probe(), (ts) => ts.map((t) => t.name)); }

  async _typed() {
    const text = await this.sql();
    const answer = await (await this._con._send(text, this._params, "typed")).json();
    return answer.columns.map(({ name, type }) => ({ name, type }));
  }

  toString() { return "<pondra Frame>"; }

  // building (frame.py's `_with`, `_as_rel`, `_step`, `_kept`, `_joined`)

  _with(query, ctes = this._ctes, { order = null, rel = null, params = this._params } = {}) {
    return new Frame(this._con, query, { ctes, rel, params, order });
  }

  /** A name for this frame in the next step (a new CTE, unless it is one already). */
  _asRel(ctes) {
    if (this._rel) return this._rel;
    const name = `_${nextId()}`;
    ctes.set(name, this._query);
    return name;
  }

  /** The next step: `build(rel)`, then the sort it keeps (`order`: SQL puts it in each step again),
   * then `tail` (a LIMIT). `build` gives text, or a promise of it. */
  _step(build, order = null, tail = "") {
    const ctes = new Map(this._ctes);
    const rel = this._asRel(ctes);
    const q = build(rel);
    const text = later([q, order], ([s, ord]) => `${s}${ord && ord.length ? ` ORDER BY ${ord.map(([o]) => o).join(", ")}` : ""}${tail}`);
    // (a sort alone is its input read in order: the next step reads that input, in that order)
    const keepRel = typeof q === "string" && q === `SELECT * FROM ${rel}` && !tail;
    return this._with(text, ctes, { order, rel: keepRel ? rel : null });
  }

  /** The sort, if every column it names is still there (`names`: the step's columns; undefined: all). */
  _kept(names) {
    return later([this._order, names], ([order, ns]) => (order && (ns === undefined || order.every(([, n]) => ns.has(n))) ? order : null));
  }

  /** Both frames' steps, parameters and promises, for a step that reads both. */
  _joined(other) {
    for (const [k, v] of Object.entries(other._params)) {
      if (k in this._params && this._params[k] !== v) throw new Error(`$${k} has two values`);
    }
    return { ctes: new Map([...this._ctes, ...other._ctes]), params: { ...this._params, ...other._params } };
  }

  // rows and columns

  /** Some columns, as expressions: `select("a", col("b").add(1), { total: "a + b" })`. */
  select(...args) {
    const [items, aliases] = takeNamed(args);
    const es = [...exprs(flat(items)), ...aliases.map(([k, v]) => expr(v, true).alias(k))];
    const keep = this._kept(es.some((e) => e.sql === "*") ? undefined : new Set(es.map((e) => e.name)));
    return this._step((r) => later([this._order], ([o]) => firsts(`SELECT ${es.map(named).join(", ")} FROM ${r}`, o)), keep);
  }

  /** New columns, or new values of old ones where they are. SQL snippets need `AS name`, or a name
   * as the object's key: `withColumns(col("qty").mul(col("price")).alias("total"), { total: "qty * price" })`. */
  withColumns(...args) {
    const [items, aliases] = takeNamed(args);
    const es = [...flat(items).map((e) => expr(e, true)), ...aliases.map(([k, v]) => expr(v, true).alias(k))];
    if (es.some((e) => !e.name)) throw new Error("withColumns: each expression needs a name (.alias(…), or AS name in SQL)");
    const have = this._names().then((names) => new Map(names.map((c) => [c.toLowerCase(), c]))); // (Python's `have`)
    return this._step((r) => later([have], ([h]) => {
      const replace = es.filter((e) => h.has(e.name.toLowerCase())).map((e) => `${e.sql} AS ${quote(h.get(e.name.toLowerCase()))}`);
      const added = es.filter((e) => !h.has(e.name.toLowerCase())).map((e) => `${e.sql} AS ${quote(e.name)}`);
      const star = replace.length ? `* REPLACE (${replace.join(", ")})` : "*";
      return `SELECT ${[star, ...added].join(", ")} FROM ${r}`;
    }), this._kept());
  }

  withColumn(...args) { return this.withColumns(...args); }

  filter(...predicates) {
    const conds = flat(predicates).map((p) => expr(p, true).sql);
    return this._step((r) => `SELECT * FROM ${r} WHERE ${conds.join(" AND ")}`, this._kept());
  }

  where(...predicates) { return this.filter(...predicates); }

  drop(...columns) {
    const gone = flat(columns);
    const keep = later([this._order], ([order]) => (order && !order.some(([, n]) => gone.includes(n)) ? order : null));
    return this._step((r) => `SELECT * EXCLUDE (${gone.map((c) => quote(c)).join(", ")}) FROM ${r}`, keep);
  }

  /** Columns renamed: `rename({ qty: "n" })`. */
  rename(mapping) {
    const renamed = new Map(Object.entries(mapping));
    const have = this._names();
    const kept = later([have], ([names]) => new Set(names.filter((c) => !renamed.has(c))));
    return this._step((r) => later([have], ([names]) => {
      const cols = names.map((c) => (renamed.has(c) ? `${quote(c)} AS ${quote(renamed.get(c))}` : quote(c)));
      return `SELECT ${cols.join(", ")} FROM ${r}`;
    }), this._kept(kept));
  }

  /** Columns cast: `cast({ n: "Float64" })`, or SQL types (`{ n: "DOUBLE" }`). */
  cast(dtypes) {
    const casts = Object.entries(dtypes).map(([c, t]) => `${castSql(quote(c), sqlType(t))} AS ${quote(c)}`).join(", ");
    return this._step((r) => `SELECT * REPLACE (${casts}) FROM ${r}`, this._kept());
  }

  /** Sorted: `sort("total", "id", { descending: [true, false], nullsLast: true })`. */
  sort(by, ...more) {
    const options = isPlain(more[more.length - 1]) ? more.pop() : {};
    const { descending = false, nullsLast = false } = options;
    const keys = exprs(flat([by, ...more]));
    const desc = Array.isArray(descending) ? descending : keys.map(() => descending);
    const last = Array.isArray(nullsLast) ? nullsLast : keys.map(() => nullsLast);
    const order = keys.slice(0, Math.min(keys.length, desc.length, last.length)).map((k, i) => [
      `${k.sql} ${desc[i] ? "DESC" : "ASC"} NULLS ${last[i] ? "LAST" : "FIRST"}`, k.name,
    ]);
    return this._step((r) => `SELECT * FROM ${r}`, order);
  }

  limit(n = 5) {
    if (this._measures() === "sorted") {
      return new Frame(this._con, `${this._query.trimEnd()}\nLIMIT ${Math.trunc(n)}`, { params: this._params, order: this._order });
    }
    return this._step((r) => `SELECT * FROM ${r}`, this._kept(), ` LIMIT ${Math.trunc(n)}`);
  }

  head(n = 5) { return this.limit(n); }

  /** The last rows of a sorted frame, in its order. */
  tail(n = 5) {
    const order = later([this._order], ([o]) => {
      if (!o) throw new Error("tail: a frame has no last row until it is sorted (sort it first)");
      return o;
    });
    const last = this._step((r) => `SELECT * FROM ${r}`, later([order], ([o]) => reversedOrder(o)), ` LIMIT ${Math.trunc(n)}`);
    return last._step((r) => `SELECT * FROM ${r}`, order);
  }

  /** Groups by the keys and by each shorter list of them, down to one row for everything (`GROUP BY ROLLUP`). */
  rollup(...keys) { return new GroupBy(this, exprs(flat(keys)), "ROLLUP"); }

  /** Groups by every choice of the keys (`GROUP BY CUBE`). */
  cube(...keys) { return new GroupBy(this, exprs(flat(keys)), "CUBE"); }

  /** A column for each value of `on`, a row for each of `index`, and in the cells `aggregateFunction` of `values` ("sum",
   * "mean", "min", "max", "median" or "count"): `pivot("item", { index: "city", values: "qty", aggregateFunction: "sum" })`.
   * `index` is every other column unless given. The columns are `on`'s values now, which this asks for, or the ones you
   * name in `onColumns`. A cell with no rows is null, a sum too, and 0 for a count. */
  pivot(on, { index = null, values = null, aggregateFunction = null, onColumns = null, ...other } = {}) {
    known("pivot", other);
    const fn = PIVOTS[aggregateFunction];
    if (!fn) throw new Error(`pivot({ aggregateFunction: ${JSON.stringify(aggregateFunction)} }): one of ${Object.keys(PIVOTS).join(", ")}, for the rows that share a cell`);
    const given = values === null ? null : flat([values]);
    const names = index !== null && given ? [] : this._names();
    const keys = later([names], ([ns]) => (index !== null ? flat([index]) : ns.filter((c) => c !== on && !given?.includes(c))));
    const cells = later([names, keys], ([ns, ks]) => given ?? ns.filter((c) => c !== on && !ks.includes(c)));
    // (each value and the name of its column: the text SQL makes of it, so Python's columns have the same names)
    const across = onColumns?.map((x) => [x, String(x)]) ?? handled(this.select(`${quote(on)} AS v`, `CAST(${quote(on)} AS VARCHAR) AS n`)
      .filter("v IS NOT NULL").unique().sort("v").rows().then((rows) => rows.map((r) => [r.v, r.n])));
    return this._step((r) => later([keys, cells, across], ([ks, cs, xs]) => {
      const picked = cs.flatMap((v) => xs.map(([x, n]) => `${fn}(${quote(v)}) FILTER (WHERE ${quote(on)} = ${literal(x)}) AS ${quote(cs.length === 1 ? n : `${v}_${n}`)}`));
      return `SELECT ${[...ks.map(quote), ...picked].join(", ")} FROM ${r}${ks.length ? ` GROUP BY ${ks.map(quote).join(", ")}` : ""}`;
    }));
  }

  /** The columns `on` as rows, one a column: its name in `variableName` and its value in `valueName`, beside the `index`
   * columns. `on` is every column that isn't in `index` unless given. */
  unpivot(on = null, { index = null, variableName = "variable", valueName = "value", ...other } = {}) {
    known("unpivot", other);
    const keys = index === null ? [] : flat([index]);
    const cols = on === null ? then(this._names(), (names) => names.filter((c) => !keys.includes(c))) : flat([on]);
    const row = (c, r) => `SELECT ${[...keys.map(quote), `${literal(c)} AS ${quote(variableName)}`, `${quote(c)} AS ${quote(valueName)}`].join(", ")} FROM ${r}`;
    return this._step((r) => later([cols], ([cs]) => cs.map((c) => row(c, r)).join(" UNION ALL ")));
  }

  /** A row for each item of a list column (SQL's `unnest`), several of them side by side. A row whose list is null
   * stays, with a null; one whose list is empty goes. */
  explode(...columns) {
    const items = flat(columns).map(quote).map((c) => `unnest(CASE WHEN ${c} IS NULL THEN [NULL] ELSE ${c} END) AS ${c}`);
    return this._step((r) => `SELECT * REPLACE (${items.join(", ")}) FROM ${r}`);
  }

  /** The distinct rows, or, with `subset`, one row per distinct value of those columns. `keep`: "any" (the
   * engine's pick), "first" or "last" (the row of each value first or last in the sort), or "none" (only the
   * values that occur once). `first`, `last` and `maintainOrder` need a sorted frame: a frame has no first or
   * last row until it is sorted. */
  unique(subset = null, { keep = "any", maintainOrder = false } = {}) {
    if (!["any", "first", "last", "none"].includes(keep)) throw new Error(`unique({ keep: '${keep}' }): any, first, last or none`);
    if (keep === "any" && !maintainOrder) { // (the engine's pick, as it always was)
      if (subset === null || subset === undefined) return this._step((r) => `SELECT DISTINCT * FROM ${r}`);
      const keys = exprs(subset).map((e) => e.sql).join(", ");
      return this._step((r) => `SELECT DISTINCT ON (${keys}) * FROM ${r}`);
    }
    // (after a rename the sort is a promise: the check waits for it, and a frame that isn't sorted refuses then)
    const order = later([this._order], ([o]) => {
      if (!o && (keep === "first" || keep === "last")) throw new Error(`unique({ keep: '${keep}' }): a frame has no row order until it is sorted (sort it first, or keep: 'any')`);
      if (!o && maintainOrder) throw new Error("unique({ maintainOrder: true }): a frame has no row order until it is sorted (sort it first)");
      return o;
    });
    const keys = subset === null || subset === undefined
      ? then(this._names(), (names) => names.map((c) => quote(c)).join(", "))
      : exprs(subset).map((e) => e.sql).join(", ");
    // (a window keeps one row of each value: DISTINCT ON wants its ORDER BY to begin with its keys,
    // which a sort by other columns doesn't, so a sorted frame takes each value's row in its sort)
    return this._step((r) => later([keys, order], ([ks, o]) => {
      if (keep === "none") return `SELECT * EXCLUDE (__pondra_n) FROM (SELECT *, count(*) OVER (PARTITION BY ${ks}) AS __pondra_n FROM ${r}) WHERE __pondra_n = 1`;
      const by = keep === "last" ? reversedOrder(o) : o;
      return `SELECT * EXCLUDE (__pondra_n) FROM (SELECT *, row_number() OVER (PARTITION BY ${ks} ORDER BY ${by.map(([s]) => s).join(", ")}) AS __pondra_n FROM ${r}) WHERE __pondra_n = 1`;
    }), this._kept());
  }

  /** `{ n }` rows, or about `fraction` of them, at random; with a `seed`, the same ones every time
   * (chosen by a hash of the seed and each row's values). */
  sample({ n = null, fraction = null, seed = null } = {}) {
    const names = seed === null ? null : this._names(); // (asked now, as frame.py asks for the columns now)
    const pick = seed === null ? "random()" : later([names], ([cs]) => `md5(concat_ws('|', ${literal(String(seed))}, ${cs.map((c) => `CAST(${quote(c)} AS VARCHAR)`).join(", ")}))`);
    if (n !== null) return this._step((r) => later([pick], ([p]) => `SELECT * FROM ${r} ORDER BY ${p} LIMIT ${Math.trunc(n)}`));
    if (seed === null) return this._step((r) => `SELECT * FROM ${r} WHERE random() < ${pyFloat(fraction)}`, this._kept());
    const cut = Math.min(Math.trunc(fraction * 16 ** 8), 16 ** 8 - 1).toString(16).padStart(8, "0"); // (the hash's first 8 hex digits, below the fraction)
    return this._step((r) => later([pick], ([p]) => `SELECT * FROM ${r} WHERE substr(${p}, 1, 8) < ${literal(cut)}`), this._kept());
  }

  /** Nulls in every column of the value's kind (numbers, text, true/false, dates) become it. */
  fillNull(value) {
    const kind = fillKind(value);
    const types = this.schema();
    return this._step((r) => later([types], ([ts]) => {
      const cols = ts.filter((t) => kindOf(t.type, kind)).map((t) => t.name);
      if (!cols.length) return `SELECT * FROM ${r}`; // (frame.py returns the frame as it is: no column to fill)
      return `SELECT * REPLACE (${cols.map((c) => `coalesce(${quote(c)}, ${literal(value)}) AS ${quote(c)}`).join(", ")}) FROM ${r}`;
    }), this._kept());
  }

  /** The rows without a null in these columns (all of them, if none are named). */
  dropNulls(subset = null) {
    const cols = subset === null || subset === undefined ? this._names() : flat([subset]);
    return this._step((r) => later([cols], ([cs]) => `SELECT * FROM ${r} WHERE ${cs.map((c) => `${quote(c)} IS NOT NULL`).join(" AND ")}`), this._kept());
  }

  /** The groups by these keys. `{ maintainOrder: true }` as the last argument is refused: a GROUP BY promises no order. */
  groupBy(...args) {
    const { maintainOrder = false } = isPlain(args[args.length - 1]) ? args.pop() : {};
    if (maintainOrder) throw new Error("groupBy({ maintainOrder: true }): groups come in no particular order here; sort the result by its keys (.sort(...))");
    return new GroupBy(this, exprs(flat(args)));
  }

  /** Polars' join: the key once (inner, left, right), both kept (full), the right side's other columns
   * with `suffix` where names clash. `how`: inner, left, right, full, cross, semi, anti. */
  join(other, { on = null, how: asked = "inner", leftOn = null, rightOn = null, suffix = "_right" } = {}) {
    const how = asked === "outer" ? "full" : asked; // (its other name)
    const { ctes, params } = this._joined(other);
    const lr = this._asRel(ctes);
    const rr = other._asRel(ctes);
    const lk = flat([leftOn || on || []]);
    const rk = flat([rightOn || on || []]);
    const n = nextId();
    const l = `_l${n}`;
    const r = `_r${n}`;
    const pairs = lk.slice(0, rk.length).map((a, i) => `${l}.${quote(a)} = ${r}.${quote(rk[i])}`);
    const cond = pairs.join(" AND ") || "TRUE";
    if (how === "semi" || how === "anti") {
      return this._with(`SELECT ${l}.* FROM ${lr} AS ${l} LEFT ${how.toUpperCase()} JOIN ${rr} AS ${r} ON ${cond}`, ctes, { params });
    }
    const kinds = new Map(Object.entries({ inner: "JOIN", left: "LEFT JOIN", right: "RIGHT JOIN", full: "FULL JOIN", cross: "CROSS JOIN" }));
    if (!kinds.has(how)) throw new Error(`how: ${how}: inner, left, right, full, cross, semi or anti`);
    const lcols = this._names();
    const rcols = other._names();
    const onText = how === "cross" ? "" : ` ON ${cond}`;
    const text = later([lcols, rcols], ([lc, rc]) => {
      let left;
      let right;
      if (how === "right") { // (the right side's keys, the left's other columns first)
        left = lc.filter((c) => !lk.includes(c)).map((c) => `${l}.${quote(c)}`);
        right = rc.map((c) => `${r}.${quote(c)} AS ${quote(lc.includes(c) && !rk.includes(c) ? c + suffix : c)}`);
      } else {
        left = [`${l}.*`];
        const keep = rc.filter((c) => how === "full" || how === "cross" || !rk.includes(c));
        right = keep.map((c) => `${r}.${quote(c)} AS ${quote(lc.includes(c) ? c + suffix : c)}`);
      }
      return `SELECT ${[...left, ...right].join(", ")} FROM ${lr} AS ${l} ${kinds.get(how)} ${rr} AS ${r}${onText}`;
    });
    return this._with(text, ctes, { params });
  }

  /** The rows of both, each once (SQL's UNION); `{ distinct: false }` keeps repeats (UNION ALL). */
  union(other, { distinct = true } = {}) { return this._set(other, distinct ? "UNION" : "UNION ALL"); }
  intersect(other) { return this._set(other, "INTERSECT"); }
  except(other) { return this._set(other, "EXCEPT"); }

  _set(other, op) {
    const { ctes, params } = this._joined(other);
    const lr = this._asRel(ctes);
    const rr = other._asRel(ctes);
    return this._with(`SELECT * FROM ${lr} ${op} SELECT * FROM ${rr}`, ctes, { params });
  }

  /** Each row with the right side's nearest earlier (backward) or later (forward) row by `on`, within
   * `by` (SQL's ASOF JOIN). */
  joinAsof(other, { on = null, leftOn = null, rightOn = null, by = null, byLeft = null, byRight = null, strategy = "backward", suffix = "_right" } = {}) {
    const { ctes, params } = this._joined(other);
    const lr = this._asRel(ctes);
    const rr = other._asRel(ctes);
    const lo = leftOn || on;
    const ro = rightOn || on;
    const bl = flat([byLeft || by || []]);
    const br = flat([byRight || by || []]);
    const n = nextId();
    const l = `_l${n}`;
    const r = `_r${n}`;
    const ops = new Map([["backward", ">="], ["forward", "<="]]);
    if (!ops.has(strategy)) throw new Error(`strategy: ${strategy}: backward or forward`);
    const lcols = this._names();
    const ocols = other._names();
    const text = later([lcols, ocols], ([lc, oc]) => {
      const right = oc.filter((c) => !br.includes(c) && c !== ro).map((c) => `${r}.${quote(c)} AS ${quote(lc.includes(c) ? c + suffix : c)}`);
      const onText = bl.length ? ` ON ${bl.slice(0, br.length).map((a, i) => `${l}.${quote(a)} = ${r}.${quote(br[i])}`).join(" AND ")}` : "";
      return `SELECT ${[`${l}.*`, ...right].join(", ")} FROM ${lr} AS ${l} ASOF JOIN ${rr} AS ${r} MATCH_CONDITION (${l}.${quote(lo)} ${ops.get(strategy)} ${r}.${quote(ro)})${onText}`;
    });
    return this._with(text, ctes, { params });
  }

  // results

  /** Run it: its rows, as the node's JSON gives them (a null is left out). */
  async rows() {
    return fromJson(await (await this._con._send(await this.sql(), this._params)).text());
  }

  /** Awaiting a frame is its rows. */
  then(resolve, reject) { return this.rows().then(resolve, reject); }
  catch(reject) { return this.rows().catch(reject); }
  finally(fn) { return this.rows().finally(fn); }

  /** The one value of a one-row, one-column answer. */
  async item() {
    const rows = await this.rows();
    if (!rows.length) throw new Error("item(): the answer has no rows");
    return Object.values(rows[0])[0] ?? null;
  }

  /** Run it: an Apache Arrow table (needs the optional `apache-arrow` package). */
  async toArrow() {
    const arrow = await loadArrow();
    const r = await this._con._send(await this.sql(), this._params, "arrow");
    return arrow.tableFromIPC(new Uint8Array(await r.arrayBuffer()));
  }

  collect() { return this.toArrow(); }

  /** Its first `n` rows, as a text table. */
  async show(n = 20) {
    const first = this._first(n); // (its step is made now, as frame.py's is)
    console.log(await (await this._con._send(await first.sql(), first._params, "table")).text());
  }

  /** Pondra's plan for it, and whether it would spread over the nodes. */
  async explain() {
    const plan = this._statement() ? this : new Frame(this._con, `EXPLAIN ${await this.sql()}`, { params: this._params });
    return (await plan.rows()).map((r) => r.plan).join("\n");
  }

  /** What each column holds, a row a column: its type, least and greatest value, nulls and more (SQL's `SUMMARIZE`). */
  async summarize() { return new Frame(this._con, `SUMMARIZE ${await this.sql()}`, { params: this._params }).rows(); }

  /** A table's new rows as they commit (`db.watch`). */
  watch() {
    if (!this._table) throw new Error("watch() follows a table or a materialized view: db.table(name).watch()");
    return this._con.watch(this._table);
  }

  // back to SQL, and writes

  /** A view others read by name, made now (`CREATE VIEW`; `materialized`: kept up to date; `temporary`:
   * this connection's only, and never materialized). `replace: false` refuses to replace one that exists;
   * a materialized one is replaced with `replace: true` only. `if_not_exists: true`: one that is there stays as it is.
   * Resolves to the node's answer for the CREATE; a refusal rejects here, naming what the node refused.
   * Read the view with `db.table(name)`: a frame is a query, and awaiting one reads its rows. */
  async toView(name, { temporary = false, materialized = false, replace = null, ifNotExists = false, if_not_exists = ifNotExists, ...options } = {}) {
    if (if_not_exists && replace) throw new Error("if_not_exists and replace: one or the other");
    if (temporary && materialized) throw new Error("temporary and materialized: a temporary view is this connection's alone, and the lake keeps a materialized one");
    const opts = Object.entries(options);
    if (opts.length && !materialized) throw new Error(`${opts.map(([k]) => k).join(", ")}: options of a materialized view ({ materialized: true })`);
    const withs = opts.length ? ` WITH (${opts.map(([k, v]) => `${k} = ${literal(v)}`).join(", ")})` : "";
    const unless = if_not_exists ? "IF NOT EXISTS " : "";
    const head = materialized ? `CREATE ${replace ? "OR REPLACE " : ""}MATERIALIZED VIEW ${unless}${name}${withs} AS`
      : `CREATE ${replace === false || if_not_exists ? "" : "OR REPLACE "}${temporary ? "TEMP " : ""}VIEW ${unless}${name} AS`;
    const text = await this.sql();
    return this._con.sql(`${head} ${text}`, this._params);
  }

  /** Its rows into a table: `create` (CREATE TABLE … AS), `append` (INSERT: each column into the
   * table's of its name, whatever order the frame has them in, a column left out taking its default) or `overwrite`
   * (a new table in its place, in one commit, so a query that fails leaves the old table as it was), as Python's
   * `write_table`. */
  async writeTable(name, { mode = "create" } = {}) {
    const text = await this.sql();
    const table = tableName(name);
    const into = mode === "append" || mode === "upsert" ? `${table} (${(await this.columns()).map(quote).join(", ")})` : table;
    const bodies = new Map([
      ["create", `CREATE TABLE ${table} AS ${text}`],
      ["append", `INSERT INTO ${into} ${text}`],
      ["upsert", `INSERT OR REPLACE INTO ${into} ${text}`], // (into a keyed table: a row whose key is there changes it)
      ["overwrite", `CREATE OR REPLACE TABLE ${table} AS ${text}`],
    ]);
    if (!bodies.has(mode)) throw new Error(`mode ${mode}: create, append, overwrite or upsert`);
    return this._con.sql(bodies.get(mode), this._params);
  }

  writeParquet(path, { partitionBy = null, mode = null } = {}) { return this._sink(path, "parquet", partitionBy, mode); }
  writeCsv(path, { separator = null, includeHeader = true, partitionBy = null, mode = null } = {}) {
    return this._sink(path, "csv", partitionBy, mode, { header: includeHeader, delimiter: separator });
  }
  writeJson(path, { partitionBy = null, mode = null } = {}) { return this._sink(path, "json", partitionBy, mode); }
  writeNdjson(path, options) { return this.writeJson(path, options); }
  writeDelta(target, { mode = "error" } = {}) { return this._tableTo(target, "delta", mode); }
  writeIceberg(target, { mode = "error" } = {}) { return this._tableTo(target, "iceberg", mode); }

  async _tableTo(target, format, mode) {
    if (!["error", "append", "overwrite", "ignore"].includes(mode)) throw new Error(`mode ${mode}: error, append, overwrite or ignore`);
    try {
      return await this._sink(String(target), format, null, mode === "error" || mode === "ignore" ? null : mode);
    } catch (e) {
      if (mode === "ignore" && /is there already/.test(e.message)) return null;
      throw e;
    }
  }

  async _sink(path, format, partitionBy, mode, options = {}) {
    if (mode !== null && !["append", "overwrite"].includes(mode)) throw new Error(`mode ${mode}: append or overwrite (none: a folder must be empty)`);
    const cols = typeof partitionBy === "string" ? [partitionBy] : [...(partitionBy || [])];
    const given = [`FORMAT ${format}`];
    if (cols.length) given.push(`PARTITION_BY (${cols.map((c) => quote(c)).join(", ")})`);
    if (mode) given.push(mode.toUpperCase());
    for (const [k, v] of Object.entries(options)) if (v !== null && v !== undefined) given.push(`${k.toUpperCase()} ${literal(v)}`);
    const text = await this.sql();
    return this._con.sql(`COPY (${text}) TO ${literal(String(path))} (${given.join(", ")})`, this._params);
  }

  _target(what) {
    if (!this._table) throw new Error(`${what} changes a table: db.table(name).${what}(…)`);
    return this._table;
  }

  /** `UPDATE` the table: `update({ qty: 0, note: "DEFAULT" }, col("qty").isNull())`; "DEFAULT" is the column's own value.
   * `returning`: the changed rows' columns to answer with ("*", a name or an expression, or an array). */
  update(set, where = null, { returning = null } = {}) {
    return this._con.sql(`UPDATE ${this._target("update")} SET ${assigned(set)}${filtered(where)}${returned(returning)}`);
  }

  /** `DELETE` the table's rows where `where` holds; `returning` as `update`'s: the rows that went. */
  delete(where = null, { returning = null } = {}) {
    return this._con.sql(`DELETE FROM ${this._target("delete")}${filtered(where)}${returned(returning)}`);
  }

  /** `MERGE`, with Delta Lake's builder names: `whenMatchedUpdate({…})`, `whenNotMatchedInsert()`,
   * `whenNotMatchedBySourceDelete()`, then `run()`. */
  merge(source, on, { sourceAlias = "s", targetAlias = "t" } = {}) {
    return new Merge(this, source, on, sourceAlias, targetAlias);
  }
}

/** A statement with each of its strings and comments blank, every other character where it was. */
const masked = (sql, text = " ") => sql.replace(/"(?:[^"]|"")*"|'(?:[^']|'')*'|--[^\n]*|\/\*[\s\S]*?\*\/|\$(\w*)\$[\s\S]*?\$\1\$/g, (m) => (m[0] === '"' ? m : (/^['$]/.test(m) ? text : " ").repeat(m.length)));

/** A query as it goes inside another: no `;` at its end, and a comment there closed by a line's end. */
export function inner(sql) {
  const code = masked(sql, "x");
  const end = code.replace(/[\s;]+$/, "").length;
  if (code.slice(end).includes(";")) return sql.slice(0, end);
  return sql.slice(end).trim() ? `${sql}\n` : sql;
}

const NAME = '"(?:[^"]|"")+"|\\w+';
// An item of a SELECT with a name of its own, `AS` or not (`a + b`, `x AND y` and `NOT a` have none).
const NAMED = new RegExp(`(?:\\bAS\\s+|(?<=[\\w)\\]"])(?<!\\b(?:AND|OR|NOT|IS|IN|LIKE|FROM|DIV))\\s+)(${NAME})$`, "is");
const nameOf = (word) => (word.startsWith('"') ? word.slice(1, -1).replaceAll('""', '"') : word.toLowerCase());

/** The sort a query ends with (`ORDER BY tier DESC`), for the steps after it to say again, or null: where it sorts by
 * anything but its own output columns, which is all a step after it can name. (The node keeps an inner query's order as far
 * as it can; said again, it is sure.) As Python's `trailing_order`. */
export function trailingOrder(sql) {
  const code = outermost(masked(sql));
  const top = []; // (the words of its outermost level, each with its place)
  let depth = 0;
  for (const m of code.matchAll(/"(?:[^"]|"")*"|[()]|\b(?:SELECT|FROM|JOIN|UNION|INTERSECT|EXCEPT|ORDER\s+BY)\b/gi)) {
    depth += m[0] === "(" ? 1 : m[0] === ")" ? -1 : 0;
    if (depth === 0 && !'()"'.includes(m[0][0])) top.push({ word: m[0].toUpperCase().split(/\s/)[0], start: m.index, to: m.index + m[0].length });
  }
  const last = top.map((t) => t.word).lastIndexOf("ORDER");
  if (last < 0) return null;
  const known = output(code, top.slice(0, last), top[last].start);
  const out = [];
  for (const item of itemsOf(code.slice(top[last].to).split(/\b(?:LIMIT|OFFSET)\b|;/i)[0])) {
    const m = new RegExp(`^\\s*((?:\\w+\\.)?(${NAME}))\\s*(ASC|DESC)?\\s*(NULLS\\s+(?:FIRST|LAST))?\\s*$`, "is").exec(item);
    // (a position, an expression, or a column the query doesn't give)
    if (!m || /^\d+$/.test(m[2]) || m[1].toUpperCase() === "ALL" || !known(m[1], nameOf(m[2]))) return null;
    const way = (m[3] || "ASC").toUpperCase();
    const nulls = m[4] ? m[4].toUpperCase().replace(/\s+/g, " ") : way === "ASC" ? "NULLS LAST" : "NULLS FIRST";
    out.push([`${quote(nameOf(m[2]))} ${way} ${nulls}`, nameOf(m[2])]);
  }
  return out;
}

/** "cut" for a SELECT with measures and a LIMIT, OFFSET or FETCH, "sorted" for one with an ORDER BY alone, else null. */
function sortedMeasures(sql) {
  if (!/measure/i.test(sql)) return null;
  const code = outermost(masked(sql));
  if (!/\bAS\s+MEASURE\s+[\w"]/i.test(code)) return null;
  return /\b(?:LIMIT|OFFSET|FETCH)\b/i.test(code) ? "cut" : /\bORDER\s+BY\b/i.test(code) ? "sorted" : null;
}

/** A list's items, as they are written (a name in quotes whole, whatever stands in it). */
const itemsOf = (listed) => listed.match(/(?:"(?:[^"]|"")*"|[^,])+/g) ?? [];

/** A step over a sorted frame, with each first_value and last_value of a group taken in that sort: as Python's `_firsts`. */
const firsts = (sql, order) => {
  if (!order) return sql;
  const code = masked(sql).replace(/"(?:[^"]|"")*"/g, (name) => '"'.repeat(name.length)); // (a bracket in a name closes nothing)
  let out = "", at = 0;
  for (const m of code.matchAll(/\b(?:first|last)_value\(/gi)) {
    const from = m.index + m[0].length;
    let end = from;
    for (let depth = 1; depth && end < code.length; end++) depth += code[end] === "(" ? 1 : code[end] === ")" ? -1 : 0;
    if (/\bORDER\s+BY\b/i.test(code.slice(from, end)) || /^\s*(?:(?:IGNORE|RESPECT)\s+NULLS\s+)?OVER\b/i.test(code.slice(end))) continue;
    out += `${sql.slice(at, end - 1)} ORDER BY ${order.map(([o]) => o).join(", ")}`;
    at = end - 1;
  }
  return out + sql.slice(at);
};

/** `masked`'s text with what stands inside brackets blank too: its outermost level. */
function outermost(code) {
  let depth = 0;
  return code.split(/("(?:[^"]|"")*"|[()[\]{}])/).map((part) => {
    if (/^[)\]}]$/.test(part)) depth--;
    const shown = depth && !/^[()[\]{}]$/.test(part) ? " ".repeat(part.length) : part;
    if (/^[([{]$/.test(part)) depth++;
    return shown;
  }).join("");
}

/** Whether what a query sorts by, as written and as a name, is surely the output column of that name: the words of its
 * outermost level say what it selects. */
function output(code, top, end) {
  const words = top.map((t) => t.word);
  if (top.some(({ word, to }) => word === "UNION" || word === "INTERSECT" || (word === "EXCEPT" && !code.slice(to).trimStart().startsWith("(")))) {
    return (written) => !written.includes("."); // (a set operation is sorted by its output columns alone)
  }
  const at = words.lastIndexOf("SELECT");
  if (at < 0 && words[0] !== "FROM") return () => false;
  const listed = at < 0 ? "*" : code.slice(top[at].to, top.slice(at).find((t) => t.word === "FROM")?.start ?? end).replace(/^\s*DISTINCT\b(?!\s+ON\b)/i, "");
  const items = itemsOf(listed).map((i) => i.trim());
  const tables = code.slice(top.find((t) => t.word === "FROM")?.to ?? end, end).split(/\b(?:WHERE|GROUP)\b/i)[0];
  const whole = items.some((i) => /^(?:\w+\.)?\*$/.test(i)) && !words.includes("JOIN") && !tables.includes(",");
  const plain = new Set(items.filter((i) => new RegExp(`^(?:\\w+\\.)*(?:${NAME})$`).test(i)).map((i) => i.replace(/("(?:[^"]|"")*")|\s/g, "$1")));
  const alias = new Set(items.map((i) => NAMED.exec(i)).filter(Boolean).map((m) => nameOf(m[1])));
  const names = new Set([...plain].map((p) => nameOf(new RegExp(`(?:${NAME})$`).exec(p)[0])));
  return (written, name) => (written.includes(".") // (the table's column, which an alias of its name hides in the output)
    ? !alias.has(name) && (whole || plain.has(written))
    : whole || names.has(name) || alias.has(name));
}

/** A sort turned around, for `unique`'s `keep: "last"`: each key's direction and nulls side flipped. */
function reversedOrder(order) {
  return order.map(([sql, name]) => [sql.replace(/(ASC|DESC) NULLS (FIRST|LAST)$/, (_, way, nulls) => `${way === "ASC" ? "DESC" : "ASC"} NULLS ${nulls === "FIRST" ? "LAST" : "FIRST"}`), name]);
}

/** `groupBy(...)`: its `agg(...)` steps, and `len()`. */
/** An option a method doesn't have is refused by name, never dropped. */
function known(method, other) {
  const [name] = Object.keys(other);
  if (name) throw new TypeError(`${method}({ ${name} }): not an option here`);
}

const PIVOTS = { sum: "sum", mean: "avg", min: "min", max: "max", median: "median", count: "count" };

class GroupBy {
  constructor(frame, keys, sets = "") {
    this.frame = frame;
    this.keys = keys;
    this.sets = sets; // (ROLLUP or CUBE of the keys)
  }

  agg(...args) {
    const [items, aliases] = takeNamed(args);
    const es = [...flat(items).map((a) => expr(a, true)), ...aliases.map(([k, v]) => expr(v, true).alias(k))];
    const cols = [...this.keys.map(named), ...es.map(named)];
    const places = this.keys.map((_, i) => i + 1).join(", ");
    const group = this.sets && places ? `${this.sets} (${places})` : places;
    return this.frame._step((r) => later([this.frame._order], ([o]) => firsts(`SELECT ${cols.join(", ")} FROM ${r}${group ? ` GROUP BY ${group}` : ""}`, o)));
  }

  len(name = "len") { return this.agg(len().alias(name)); }
}

/** `MERGE INTO t USING (source) s ON …`, built as delta-rs and Delta on Spark build it. */
export class Merge {
  constructor(target, source, on, s, t) {
    this.target = target;
    this.source = source;
    this.s = s;
    this.t = t;
    this.whens = [];
    if (on instanceof Expr || (typeof on === "string" && !WORD.test(on))) this.on = expr(on, true).sql; // (a condition)
    else this.on = flat([on]).map((k) => `${t}.${quote(k)} = ${s}.${quote(k)}`).join(" AND "); // (key columns)
  }

  _add(clause) {
    this.whens.push(clause);
    return this;
  }

  whenMatchedUpdate(set, { predicate = null } = {}) {
    return this._add(`WHEN MATCHED${and(predicate)} THEN UPDATE SET ${assigned(set)}`);
  }

  /** The target's columns the source has, in the target's order (a promise). */
  _common() {
    return later([this.target._names(), this._source()._names()], ([tc, sc]) => tc.filter((c) => sc.includes(c)));
  }

  whenMatchedUpdateAll({ predicate = null } = {}) {
    return this._add(later([this._common()], ([cs]) => `WHEN MATCHED${and(predicate)} THEN UPDATE SET ${assigned(Object.fromEntries(cs.map((c) => [c, col(`${this.s}.${c}`)])))}`));
  }

  whenMatchedDelete({ predicate = null } = {}) {
    return this._add(`WHEN MATCHED${and(predicate)} THEN DELETE`);
  }

  whenMatchedDoNothing({ predicate = null } = {}) { return this._add(`WHEN MATCHED${and(predicate)} THEN DO NOTHING`); }

  /** Insert these values (`{ col: expr }`), or, without them, every column the source has. */
  whenNotMatchedInsert(values = null, { predicate = null } = {}) {
    const insert = (vs) => `WHEN NOT MATCHED${and(predicate)} THEN INSERT (${vs.map(([c]) => quote(c)).join(", ")}) VALUES (${vs.map(([, v]) => valued(v)).join(", ")})`;
    if (values !== null) return this._add(insert(Object.entries(values)));
    return this._add(later([this._common()], ([cs]) => insert(cs.map((c) => [c, col(`${this.s}.${c}`)]))));
  }

  whenNotMatchedInsertAll({ predicate = null } = {}) { return this.whenNotMatchedInsert(null, { predicate }); }

  whenNotMatchedDoNothing({ predicate = null } = {}) { return this._add(`WHEN NOT MATCHED${and(predicate)} THEN DO NOTHING`); }

  whenNotMatchedBySourceUpdate(set, { predicate = null } = {}) {
    return this._add(`WHEN NOT MATCHED BY SOURCE${and(predicate)} THEN UPDATE SET ${assigned(set)}`);
  }

  whenNotMatchedBySourceDoNothing({ predicate = null } = {}) {
    return this._add(`WHEN NOT MATCHED BY SOURCE${and(predicate)} THEN DO NOTHING`);
  }

  whenNotMatchedBySourceDelete({ predicate = null } = {}) {
    return this._add(`WHEN NOT MATCHED BY SOURCE${and(predicate)} THEN DELETE`);
  }

  _source() {
    if (!(this.source instanceof Frame)) throw new Error("merge's source is a frame (db.table, db.sql, a read_* call): write rows with db.writeTable first");
    return this.source;
  }

  async run() {
    const src = this._source();
    const whens = await Promise.all(this.whens);
    const text = await src.sql();
    if (!this.target._table) throw new Error("merge changes a table: db.table(name).merge(…)");
    const sql = `MERGE INTO ${this.target._table} AS ${this.t} USING (${text}) AS ${this.s} ON ${this.on} ${whens.join(" ")}`;
    return this.target._con.sql(sql, src._params);
  }

  execute() { return this.run(); }
}

/** A value a write gives a column: an expression, or `DEFAULT`, which is a word of SQL's and no expression. */
export const valued = (v) => (typeof v === "string" && /^\s*default\s*$/i.test(v) ? "DEFAULT" : expr(v, true).sql);
const assigned = (values) => Object.entries(values).map(([c, v]) => `${quote(c)} = ${valued(v)}`).join(", ");
const filtered = (where) => (where === null || where === undefined ? "" : ` WHERE ${expr(where, true).sql}`);
const returned = (columns) => (columns === null || columns === undefined ? "" : ` RETURNING ${exprs(columns).map(named).join(", ")}`);

const and = (predicate) => (predicate === null || predicate === undefined ? "" : ` AND ${expr(predicate, true).sql}`);

/** Frames one after another: by position (`vertical`), or by name, missing columns null (`diagonal`). */
export function concat(frames, { how = "vertical" } = {}) {
  let out = frames[0];
  const ctes = new Map(out._ctes);
  const rels = [out._asRel(ctes)];
  for (const f of frames.slice(1)) {
    const more = out._joined(f);
    for (const [k, v] of more.ctes) ctes.set(k, v);
    rels.push(f._asRel(ctes));
    out = out._with(out._query, ctes, { params: more.params });
  }
  const glue = how === "diagonal" ? " UNION ALL BY NAME " : " UNION ALL ";
  return out._with(rels.map((r) => `SELECT * FROM ${r}`).join(glue), ctes);
}

// ---------------------------------------------------------------- files, and a node's Arrow

/** Reader options named as frame.py's read_* take them (camelCase), and SQL's own names: the
 * first are SQL's `read_csv`'s names, and win if both are given (as Polars' do in frame.py). */
const SCAN_NAMES = new Map([["hivePartitioning", "hive_partitioning"], ["separator", "delim"], ["hasHeader", "header"], ["snapshotId", "snapshot_from_id"], ["allowMovedPaths", "allow_moved_paths"]]);

function scanOptions(options) {
  const out = {};
  for (const [k, v] of Object.entries(options)) if (!SCAN_NAMES.has(k)) out[k] = v;
  for (const [k, v] of Object.entries(options)) if (SCAN_NAMES.has(k)) out[SCAN_NAMES.get(k)] = v;
  return out;
}

/** Files as a frame (SQL's `read_*`): a path, a URL, a folder, a glob, or a list of them, read where
 * the node runs each time the frame runs. */
export function scan(con, fn, source, options = {}) {
  const paths = typeof source === "string" ? [source] : [...source].map(String);
  const where = paths.length === 1 ? literal(paths[0]) : `[${paths.map((p) => literal(p)).join(", ")}]`;
  const args = Object.entries(scanOptions(options)).filter(([, v]) => v !== null && v !== undefined).map(([k, v]) => `, ${k} => ${literal(v)}`);
  return new Frame(con, `SELECT * FROM ${fn}(${where}${args.join("")})`);
}

/** Apache Arrow, if the optional package is installed (`npm install apache-arrow`). */
async function loadArrow() {
  try {
    return await import("apache-arrow");
  } catch {
    throw new Error("toArrow() and collect() need the apache-arrow package: npm install apache-arrow (rows() and await work without it)");
  }
}
