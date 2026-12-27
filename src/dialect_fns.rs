//! Other databases' names for what Pondra's functions do, each written as the SQL it means (`call`, from
//! `friendly::expression`, so every door and every form reads them alike):
//! - Snowflake's `IFF`, `ZEROIFNULL`, `DECODE(x, a, ra, b, rb, …, else)`, `ARRAY_CONSTRUCT`, `ARRAY_SIZE`, `OBJECT_CONSTRUCT`;
//! - SQL Server's `IIF`, `ISNULL(a, b)`, `CHARINDEX(sub, s)`, `TRY_CONVERT(type, 'text')`, `GETDATE()`, `EOMONTH(d)`, `DATEPART(part, d)`;
//! - MySQL's `CURDATE()`, `UNIX_TIMESTAMP([ts])`, `STR_TO_DATE(s, '%m/%d/%Y')`, `DATE_FORMAT(ts, '%Y-%m-%d %H:%i')` (its
//!   `FROM_UNIXTIME(n)` is Pondra's own);
//! - Spark's `date_format(ts, 'yyyy-MM-dd HH:mm')`, Java's letters (a `%` in the format is MySQL's, as above);
//! - BigQuery's `DATE(ts)`, `DATE_TRUNC(d, MONTH)`, `TIMESTAMP_TRUNC(ts, HOUR)`,
//!   `TIMESTAMP_DIFF(a, b, HOUR)`, `FORMAT_DATE(fmt, d)`, `PARSE_DATE(fmt, s)`, `UNIX_SECONDS(ts)`, `TIMESTAMP_SECONDS(n)`;
//! - DuckDB's and Spark's `GROUPING_ID(a, b)` (`grouping_id`, which Spark's front and F's `grouping_id` write too).
//!
//! BigQuery's `SAFE_DIVIDE(a, b)` answers in a type its arguments decide, so it is a function of its own (`register`).
//!
//! A name Pondra already has keeps its own meaning where its arguments say so: `decode(bytes, 'hex')`, `date_trunc('month',
//! ts)`. MySQL's `TIMESTAMPDIFF` counts whole units and Snowflake's counts part boundaries, so it is refused by name with
//! `date_diff`, which counts boundaries as DuckDB does.
//!
//! Another database's name for a function Pondra doesn't have is refused by name, with what to write (`OURS`). So is SQL
//! Server's `FORMAT(value, 'pattern')`, which Postgres's `format` takes the other way round.
use crate::friendly::{part_word, quote, string_of as string}; // (`string`: a string literal's text)
use crate::refusals::{Named, RefusedName};
use anyhow::Result;
use std::sync::LazyLock;
use datafusion::sql::sqlparser::ast::{DataType as SqlType, Expr, TimezoneInfo, Value, ValueWithSpan};

/// Other databases' functions Pondra doesn't have, each refused by name with what to write (`{}` the name). `call`
/// refuses each, `friendly`'s look (its `forms` pass) looks for them, and the refusals section lists them
/// (`pondra.functions`), so the list is kept in one place.
pub(crate) static OURS: &[RefusedName] = &[
    ours("parse_json", "{} is Snowflake's: write JSON is text here: payload->>'a', json_extract(payload, '$.a.b')"),
    ours("try_parse_json", "{} is Snowflake's: write JSON is text here: payload->>'a', json_extract(payload, '$.a.b')"),
    ours("json_unquote", "{} is MySQL's: write payload->>'$.a' or json_extract_string(payload, '$.a')"),
    ours("try_to_number", "{} is Snowflake's: write TRY_CAST(s AS DECIMAL(38, 0))"),
    ours("try_to_decimal", "{} is Snowflake's: write TRY_CAST(s AS DECIMAL(38, 0))"),
    ours("try_to_numeric", "{} is Snowflake's: write TRY_CAST(s AS DECIMAL(38, 0))"),
    ours("try_to_double", "{} is Snowflake's: write TRY_CAST(s AS DOUBLE)"),
    ours("try_to_date", "{} is Snowflake's: write TRY_CAST(s AS DATE)"),
    ours("try_to_timestamp", "{} is Snowflake's: write TRY_CAST(s AS TIMESTAMP)"),
    ours("regexp_contains", "{} is BigQuery's: write regexp_like(s, re)"),
    ours("timestamp_sub", "{} is BigQuery's: write ts - INTERVAL 1 HOUR"),
    ours("timestamp_add", "{} is BigQuery's: write ts + INTERVAL 1 HOUR"),
    ours("percentile_approx", "{} is Spark's: write approx_percentile_cont(x, p)"),
    ours("months_between", "{} is Spark's: write date_diff('month', a, b) (whole month boundaries; Spark's is fractional)"),
    ours("datalength", "{} is SQL Server's: write octet_length(s)"),
    ours("stuff", "{} is SQL Server's: write overlay(s PLACING x FROM start FOR n)"),
    ours("patindex", "{} is SQL Server's: write regexp_instr(s, re), a regular expression in place of LIKE's % and _"),
    ours("datename", "{} is SQL Server's: write to_char(d, '%B') for a month's name, or dayname(d) for a weekday's"),
];

/// A planning error that names a function the session hasn't, with Pondra's hint in place of DataFusion's (pcli1202 C3):
/// the one of `names` `text::nearest` takes it for, or none, where DataFusion's bare edit distance said `ln` for `len`
/// and `now` for `nope`. Other databases' names come first, before planning: translated or refused by name (`call`,
/// `OURS`). An Arrow type's name in a cast (`Utf8`) is hinted with the SQL name CAST takes (`VARCHAR`). Where the call
/// stood stays, and any other error is as it was.
pub fn hinted<'a>(e: datafusion::error::DataFusionError, names: impl IntoIterator<Item = &'a str>) -> datafusion::error::DataFusionError {
    use datafusion::{common::{Column, Diagnostic, SchemaError}, error::DataFusionError};
    let placed = |plain: DataFusionError| match e.diagnostic().cloned() {
        Some(d) => plain.with_diagnostic(d),
        None => plain,
    };
    // (an Arrow type's name in a cast, `CAST(x AS Utf8)`: its one name, which CAST takes, `text`; another type name is as it was)
    let arrow = match e.find_root() {
        DataFusionError::NotImplemented(said) => said.strip_prefix("Unsupported SQL type "),
        _ => None,
    };
    if let Some(t) = arrow {
        let named = crate::type_names::named(t);
        if named == t {
            return e;
        }
        let plain = DataFusionError::Plan(format!("type \"{t}\" does not exist: write {named} ({t} is Arrow's name for it)"));
        return placed(plain);
    }
    // (a column named alone that isn't there: the ones that are, and the one it may have meant, named as a query writes
    // them, `category` and not `s.category`, where no other has that name)
    if let DataFusionError::SchemaError(s, _) = e.find_root() {
        let SchemaError::FieldNotFound { field, valid_fields } = s.as_ref() else { return e };
        if matches!(field.name.as_str(), "window_start" | "window_end") {
            return placed(windows_place("42703", s.to_string()));
        }
        // (a file's columns keep its name, which says what was read: `rights::said_to` writes it as SQL does)
        let file = |c: &Column| c.relation.as_ref().is_some_and(|r| r.table().starts_with("ext:") || r.table().contains(['/', '.']));
        let alone = |c: &Column| !file(c) && valid_fields.iter().filter(|o| o.name == c.name).count() == 1;
        if field.relation.is_some() || !valid_fields.iter().any(|c| c.relation.is_some() && alone(c)) {
            return e;
        }
        let valid_fields = valid_fields.iter().map(|c| if alone(c) { Column::new_unqualified(&c.name) } else { c.clone() }).collect();
        let plain = DataFusionError::SchemaError(Box::new(SchemaError::FieldNotFound { field: field.clone(), valid_fields }), Box::new(None));
        return placed(plain);
    }
    let DataFusionError::Plan(said) = e.find_root() else { return e };
    // (a column beside a GROUP BY that doesn't have it: Postgres's words, where DataFusion's speak of a wildcard)
    if let Some((column, _)) = said.split_once(": While expanding wildcard, column \"").and_then(|(_, r)| r.split_once("\" must appear in the GROUP BY clause")) {
        let plain = DataFusionError::Plan(format!("column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function (any_value({column}) takes one row's value)"));
        return placed(plain);
    }
    // (`@x`, a variable of MySQL's and SQL Server's; Postgres reads the absolute value of a column x)
    if let Some((x, _)) = said.strip_prefix("variable [\"@").and_then(|r| r.split_once('"')) {
        let x = x.trim_start_matches('@');
        return placed(crate::codes::refused("42703", format!("@{x} names no variable: a script's is ${x} (DECLARE ${x} = value), and the absolute value of a column {x} is abs({x})")));
    }
    let Some((name, _)) = said.strip_prefix("Invalid function '").and_then(|r| r.split_once('\'')) else { return e };
    let name = name.to_string();
    if matches!(name.as_str(), "hop" | "session") {
        return placed(windows_place("0A000", format!("{}(…) isn't taken here.", name.to_uppercase())));
    }
    // (a function the spark set adds, in a build without it: refused by name, not hinted; `kept::spark_function`)
    if let Some(why) = crate::kept::spark_function(&name, cfg!(feature = "spark")) {
        return crate::codes::for_datafusion(crate::codes::coded("0A000", why));
    }
    let near = crate::text::nearest(&name, names.into_iter().filter(|n| !n.starts_with("__")));
    let mut diagnostic = Diagnostic::new_error(format!("Invalid function '{name}'"), e.diagnostic().and_then(|d| d.span));
    let text = match near {
        Some(n) => {
            diagnostic.add_note(format!("Possible function '{n}'"), None);
            format!("Invalid function '{name}'.\nDid you mean '{n}'?")
        }
        None => format!("Invalid function '{name}'."),
    };
    DataFusionError::Plan(text).with_diagnostic(diagnostic)
}

/// `said`, and where a sliding window and a session are taken, for a query that names one elsewhere (`once` reads them there).
fn windows_place(code: &'static str, said: String) -> datafusion::error::DataFusionError {
    let why = "HOP(ts, slide, size) and SESSION(ts, gap), with their window_start and window_end, are the GROUP BY of a materialized view that ends EMIT FINAL: \
               CREATE MATERIALIZED VIEW v AS SELECT window_start, count(*) AS n FROM t GROUP BY HOP(ts, INTERVAL '1 minute', INTERVAL '5 minutes') EMIT FINAL; \
               any query groups by a bucket of time, date_bin(INTERVAL '1 minute', ts)";
    crate::codes::for_datafusion(crate::codes::coded(code, format!("{said} {why}")))
}

/// One of `OURS`: a name a call spells, refused with 42883 as Postgres refuses a function it hasn't.
const fn ours(name: &'static str, says: &'static str) -> RefusedName {
    RefusedName { kind: Named::Function, name, says, code: "42883", extension: "engine" }
}

/// The names `call` writes out, in the order its arms take them: each a trigger of the front's rewrite (`friendly`), which
/// reads this list, so a name `call` takes is never missed by the look that decides whether it runs (12-07 audit M8).
/// `every_name_call_takes_is_listed` checks the two agree.
pub const NAMES: &[&str] = &[
    "iff", "iif", "lcase", "ucase", "mid", "locate", "position", "replicate", "square", "truncate", "newid", "generate_uuid",
    "uuid_string", "startswith", "endswith", "rlike", "editdistance", "editdist3", "to_varchar", "div0", "dayname",
    "n_unique", "weighted_avg", "wavg", "xor", "zeroifnull", "dayofweek", "weekday", "array_intersect", "dayofyear",
    "days_in_month", "make_timestamptz", "current_localtime", "localtime", "get_current_time", "current_localtimestamp", "localtimestamp",
    "current_timestamp", "current_time",
    "get_current_timestamp", "transaction_timestamp", "statement_timestamp", "ago", "add", "subtract", "multiply", "fdiv",
    "fmod", "hive_partition_component", "from_hex", "bin", "encode", "decode", "generate_subscripts",
    "map_contains_value", "map_contains_entry", "array_construct", "array_fill", "array_size",
    "object_construct", "isnull", "ifnull", "nvl", "nvl2", "charindex", "try_convert", "getdate", "sysdatetime", "eomonth", "date_part",
    "datepart", "date_trunc", "datetrunc", "date_diff", "datediff", "date_sub", "datesub", "curdate",
    "unix_timestamp", "unix_seconds", "timestamp_seconds", "str_to_date", "date_format", "format", "timestampdiff",
    "isodow", "regexp_full_match", "make_timestamp", "time_bucket", "list_aggregate",
    "list_aggr", "array_aggregate", "array_aggr", "aggregate", "list_count", "json_group_structure", "list_unique",
    "array_unique", "list_reverse_sort", "array_reverse_sort", "like_escape", "not_like_escape", "ilike_escape",
    "not_ilike_escape", "constant_or_null", "array_slice", "list_slice", "list_first", "list_last", "array_push_front", "list_string_agg",
    "list_select", "array_select", "list_where", "array_where", "list_grade_up", "array_grade_up", "grade_up", "age",
    "date", "timestamp_trunc", "datetime_trunc", "timestamp_diff", "datetime_diff", "format_date",
    "format_timestamp", "format_datetime", "parse_date", "parse_timestamp", "parse_datetime", "grouping_id",
    "strlen", "even", "prefix", "suffix", "unicode", "ord", "dayofmonth", "weekofyear", "yearweek",
    "to_years", "to_months", "to_weeks", "to_days", "to_hours", "to_minutes", "to_seconds", "to_milliseconds",
    "to_microseconds", "to_decades", "to_centuries", "to_millennia", "geomean", "geometric_mean", "list_sort",
    "array_sort", "to_base64", "base64", "from_base64", "monthname", "timezone", "num_nulls",
    "num_nonnulls",
];

/// The units of an interval: as `INTERVAL (n) UNIT` names each, DuckDB's function of a number of them, and one of them as an
/// INTERVAL's text (`to_quarters` is one of `duck_dates`).
const UNITS: [(&str, &str, &str); 13] = [
    ("year", "to_years", "1 year"), ("quarter", "", "3 months"), ("month", "to_months", "1 month"), ("week", "to_weeks", "1 week"), ("day", "to_days", "1 day"),
    ("hour", "to_hours", "1 hour"), ("minute", "to_minutes", "1 minute"), ("second", "to_seconds", "1 second"), ("millisecond", "to_milliseconds", "1 millisecond"),
    ("microsecond", "to_microseconds", "1 microsecond"), ("decade", "to_decades", "10 years"), ("century", "to_centuries", "100 years"), ("millennium", "to_millennia", "1000 years"),
];

/// One `unit` as an INTERVAL's text, and whether an `INTERVAL (n) UNIT` takes whole ones alone, as DuckDB's does: all but a
/// second and a millisecond.
pub(crate) fn one_of(unit: &str) -> Option<(&'static str, bool)> {
    UNITS.iter().find(|(name, ..)| *name == unit).map(|(name, _, one)| (*one, !matches!(*name, "second" | "millisecond")))
}

/// The items of an array written in the call, each as its text: of an `ARRAY[2, 3]`, or of a `'{2,3}'` whose items are whole
/// numbers, cast or not. None for anything else.
fn items_written(e: &Expr) -> Option<Vec<String>> {
    match e {
        Expr::Array(d) => Some(d.elem.iter().map(|e| e.to_string()).collect()),
        Expr::Nested(e) | Expr::Cast { expr: e, .. } => items_written(e),
        Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(s), .. }) => {
            let items = s.trim().strip_prefix('{')?.strip_suffix('}')?;
            items.split(',').map(|i| i.trim().parse::<i64>().ok().map(|i| i.to_string())).collect()
        }
        _ => None,
    }
}

/// The text `name(args)` is, or None: not one of these, or not with these arguments.
pub fn call(name: &str, a: &[&Expr]) -> Result<Option<String>> {
    // (a plain call of any arity: the name is refused, with what to write)
    if let Some(refused) = OURS.iter().find(|f| f.name == name) {
        return Err(refused.error());
    }
    // (a name no arm takes: no arguments printed for it, as `friendly` asks this of every plain call)
    if !NAMES.contains(&name) {
        return Ok(None);
    }
    // (each argument as SQL text, as `text::print` writes it: the arms below put them in SQL)
    let t: Vec<String> = a.iter().map(|e| crate::text::print(*e)).collect();
    let epoch = |x: &str| format!("date_part('epoch', {x})");
    let digits = |x: &str| matches!(x.as_bytes(), [b'0'..=b'6']); // (how many a TIMESTAMP keeps past the second)
    // (BigQuery's WEEK is WEEK(SUNDAY): the Sunday on or before, at midnight)
    let sunday = |x: &str| format!("date_trunc('day', {x}) - CAST(date_part('dow', {x}) AS BIGINT) * INTERVAL '1 day'");
    Ok(Some(match (name, a.len()) {
        ("iff" | "iif", 3) => format!("CASE WHEN {} THEN {} ELSE {} END", t[0], t[1], t[2]),
        // (other databases' names for what Pondra's functions do, word for word: pcli1202 C3)
        // (`len` is a function of its own, a list's values or a string's characters, as DuckDB has it: `duck::len`)
        ("lcase", 1) => format!("lower({})", t[0]),
        ("ucase", 1) => format!("upper({})", t[0]),
        // (MySQL's: a start below 0 counts from the end, `mid('Sakila', -3)` is 'ila'; one before the first character, or 0,
        // gives ''; a length below 0 gives '' too. Postgres's substr reads a start below 1 as cutting the length: 12-05 audit M7)
        // (MySQL answers NULL when any argument is NULL: `mid(s, NULL)`, `mid(NULL, -3)`, `mid('abc', 1, NULL)`; greatest
        // skips a NULL length, so the lead WHEN is what makes it NULL, 12-06 audit M1)
        ("mid", 2 | 3) => {
            let (s, p) = (&t[0], &t[1]);
            let take = |from: String| match t.get(2) {
                Some(n) => format!("substr({s}, {from}, greatest({n}, 0))"),
                None => format!("substr({s}, {from})"),
            };
            let null = match t.get(2) {
                Some(n) => format!("{s} IS NULL OR {p} IS NULL OR {n} IS NULL"),
                None => format!("{s} IS NULL OR {p} IS NULL"),
            };
            format!("CASE WHEN {null} THEN NULL WHEN {p} > 0 THEN {} WHEN -({p}) <= char_length({s}) AND {p} < 0 THEN {} ELSE '' END", take(p.to_string()), take(format!("char_length({s}) + ({p}) + 1")))
        }
        ("locate", 2) => format!("strpos({}, {})", t[1], t[0]),
        // (`position(x IN s)` is one of SQL's own forms. With a comma Spark's looks for its first argument and ClickHouse's for its second,
        // so neither Postgres nor DuckDB reads it, and DataFusion's strpos found `position('b', 'abcb')` nowhere)
        ("position", 2) => return Err(crate::codes::coded("42601", format!("position takes IN, not a comma: write position({} IN {}), or strpos(text, what)", t[0], t[1]))),
        ("replicate", 2) => format!("repeat({}, {})", t[0], t[1]),
        ("square", 1) => format!("power({}, 2)", t[0]),
        ("truncate", 2) => format!("trunc({}, {})", t[0], t[1]),
        ("newid" | "generate_uuid" | "uuid_string", 0) => "uuid()".into(),
        ("startswith", 2) => format!("starts_with({}, {})", t[0], t[1]),
        ("endswith", 2) => format!("ends_with({}, {})", t[0], t[1]),
        ("rlike", 2) => format!("regexp_like({}, {})", t[0], t[1]),
        ("editdistance" | "editdist3", 2) => format!("levenshtein({}, {})", t[0], t[1]),
        ("to_varchar", 1) => format!("CAST({} AS VARCHAR)", t[0]),
        // (Snowflake's `/` divides whole numbers exactly, so `div0(1, 2)` is 0.5: the dividend as a double, 12-05 audit M7)
        ("div0", 2) => format!("CASE WHEN {1} = 0 THEN 0 ELSE CAST({0} AS DOUBLE) / {1} END", t[0], t[1]),
        ("dayname", 1) => format!("to_char({}, '%A')", t[0]),
        ("n_unique", 1) => format!("count(DISTINCT {})", t[0]),
        // (the weighted mean over the rows where both are not NULL, as a DOUBLE; weights that sum to 0 are NaN, as the division is)
        ("weighted_avg" | "wavg", 2) => format!("(sum(CASE WHEN {0} IS NOT NULL AND {1} IS NOT NULL THEN CAST({0} AS DOUBLE) * CAST({1} AS DOUBLE) END) / sum(CASE WHEN {0} IS NOT NULL AND {1} IS NOT NULL THEN CAST({1} AS DOUBLE) END))", t[0], t[1]),
        // (DuckDB's bitwise XOR as the operator generic reads, which Postgres's `#` is written as too, `friendly::xor_read`)
        ("xor", 2) => format!("(({}) XOR ({}))", t[0], t[1]),
        ("zeroifnull", 1) => format!("coalesce({}, 0)", t[0]),
        // (DuckDB's names, as the SQL they mean: the dates' by DuckDB's counts, Sunday 0; the clocks; the arithmetic by name, with
        // the operators' own types; DOUBLEs' floor of a quotient and the remainder with the divisor's sign; a hex text, odd
        // length with a 0 in front, as DuckDB reads it)
        ("dayofweek" | "weekday", 1) => format!("CAST(date_part('dow', {}) AS BIGINT)", t[0]), // (DuckDB's weekday: 0 is Sunday; Spark's door keeps its own)
        ("array_intersect", 2) => format!("list_intersect({}, {})", t[0], t[1]), // (DuckDB's: no NULL items; `duck_lists`, where array_intersect stays Spark's)
        ("dayofyear", 1) => format!("CAST(date_part('doy', {}) AS BIGINT)", t[0]),
        ("days_in_month", 1) => format!("CAST(date_part('day', date_trunc('month', {0}) + INTERVAL '1 month' - INTERVAL '1 day') AS BIGINT)", t[0]),
        ("make_timestamptz", 6) => format!("CAST({} AS TIMESTAMP(6) WITH TIME ZONE)", call("make_timestamp", &a[..6])?.unwrap_or_default()),
        // (`pondra_at_time_zone`, not `AT TIME ZONE`: the text a rewrite writes is not read again, and Postgres's answer is its)
        ("make_timestamptz", 7) => format!("pondra_at_time_zone({}, {})", call("make_timestamp", &a[..6])?.unwrap_or_default(), t[6]),
        // (DuckDB's timezone(zone, x) is Postgres's `x AT TIME ZONE zone`; its one-argument form is duck_dates')
        ("timezone", 2) => format!("pondra_at_time_zone({}, {})", t[1], t[0]),
        ("current_localtime" | "localtime" | "get_current_time", 0) => "current_time()".into(),
        ("current_localtimestamp" | "localtimestamp", 0) => "CAST(now() AS TIMESTAMP(6))".into(),
        // (Postgres's digits past the second: rounded to them as Postgres rounds a moment, not cut, `meant::ROUNDED`; a TIME too)
        ("localtimestamp", 1) if digits(t[0].as_str()) => format!("{}(CAST(now() AS TIMESTAMP(6)), {})", crate::meant::ROUNDED, t[0]),
        ("current_timestamp", 1) if digits(t[0].as_str()) => format!("{}(CAST(now() AS TIMESTAMP(6) WITH TIME ZONE), {})", crate::meant::ROUNDED, t[0]),
        ("current_time" | "localtime", 1) if digits(t[0].as_str()) => format!("{}(current_time(), {})", crate::meant::ROUNDED, t[0]),
        // (`now()` is the statement's start here, so it is Postgres's statement_timestamp() exactly)
        ("get_current_timestamp" | "transaction_timestamp" | "statement_timestamp", 0) => "now()".into(),
        ("ago", 1) => format!("(now() - CAST({} AS INTERVAL))", t[0]),
        ("add", 2) => format!("({} + {})", t[0], t[1]),
        ("add", 1) => format!("({})", t[0]),
        ("subtract", 2) => format!("({} - {})", t[0], t[1]),
        ("subtract", 1) => format!("(-({}))", t[0]),
        ("multiply", 2) => format!("({} * {})", t[0], t[1]),
        ("fdiv", 2) => format!("floor(CAST({0} AS DOUBLE) / CAST({1} AS DOUBLE))", t[0], t[1]),
        ("fmod", 2) => format!("(CAST({0} AS DOUBLE) - CAST({1} AS DOUBLE) * floor(CAST({0} AS DOUBLE) / CAST({1} AS DOUBLE)))", t[0], t[1]),
        // (DuckDB's: a hive partition's folder, `name=value`, each escaped as url_encode escapes it; a NULL value is Hive's
        // default partition, and a NULL name is written NULL, as DuckDB 2.0 writes both)
        ("hive_partition_component", 2) => format!(
            "(url_encode(coalesce(CAST({0} AS VARCHAR), 'NULL')) || '=' || coalesce(url_encode(CAST({1} AS VARCHAR)), '__HIVE_DEFAULT_PARTITION__'))",
            t[0], t[1]
        ),
        ("from_hex", 1) => format!("decode(CASE WHEN length({0}) % 2 = 1 THEN '0' || {0} ELSE {0} END, 'hex')", t[0]),
        // (DuckDB's bin of a text is its bytes' bits, as to_binary writes them; encode of a text is its UTF-8 bytes, and decode
        // of bytes the text they spell, refused where they are not UTF-8 (Postgres's `convert_to` and `convert_from`; the
        // two-argument forms are Postgres's own, `pg_bytea`))
        ("bin", 1) => format!("to_binary({})", t[0]),
        ("encode", 1) => format!("convert_to(CAST({} AS VARCHAR), 'UTF8')", t[0]),
        ("decode", 1) => format!("convert_from({}, 'UTF8')", t[0]),
        // (a set of rows, as unnest: the positions of a list from 1, dimension 1; the pieces of a split, an empty text one row)
        ("generate_subscripts", 2) if a[1].to_string() == "1" => format!("unnest(generate_series(1, array_length({}, 1)))", t[0]),
        // (a NULL map is NULL; a key's value is compared as IS NOT DISTINCT FROM, so a NULL value matches a NULL one)
        ("map_contains_value", 2) => format!("array_has(map_values({}), {})", t[0], t[1]),
        ("map_contains_entry", 3) => format!(
            "CASE WHEN {0} IS NULL THEN NULL ELSE map_contains({0}, {1}) AND map_extract_value({0}, {1}) IS NOT DISTINCT FROM {2} END",
            t[0], t[1], t[2]
        ),
        // (NULL matches NULL in DECODE, as Snowflake and Oracle have it)
        ("decode", n) if n >= 3 => {
            let pairs: Vec<String> = t[1..].chunks(2).filter(|c| c.len() == 2).map(|c| format!("WHEN {} IS NOT DISTINCT FROM {} THEN {}", t[0], c[0], c[1])).collect();
            let other = if n % 2 == 0 { format!(" ELSE {}", t[n - 1]) } else { String::new() };
            format!("CASE {}{other} END", pairs.join(" "))
        }
        ("array_construct", _) => format!("make_array({})", list(a)),
        // (Postgres's array of an array's dimensions, each an argument: how deep the answer nests is in the call)
        ("array_fill", 2 | 3) => {
            // (where its places begin, the third argument: every array here begins at 1)
            if a.get(2).is_some_and(|from| !items_written(from).is_some_and(|b| b.iter().all(|b| b == "1"))) {
                return Err(crate::codes::coded("0A000", "array_fill's lower bounds are all 1 here, written in the call: leave them out"));
            }
            match items_written(a[1]).filter(|d| !d.is_empty()) {
                Some(d) => format!("pondra_array_fill({}, {})", t[0], d.join(", ")),
                None => format!("pondra_array_fill({}, {})", t[0], t[1]),
            }
        }
        ("array_size", 1) => format!("array_length({})", t[0]),
        // (a pair whose value is NULL is left out, as Snowflake leaves it)
        ("object_construct", n) if n % 2 == 0 => format!("json_strip_nulls(json_build_object({}))", list(a)),
        // (DataFusion's nvl and ifnull answer text for a date, an interval or a list, and its nvl2 takes the tested value's type)
        ("isnull" | "ifnull" | "nvl", 2) => format!("coalesce({}, {})", t[0], t[1]),
        ("nvl2", 3) => format!("CASE WHEN {} IS NOT NULL THEN {} ELSE {} END", t[0], t[1], t[2]),
        ("charindex", 2) => format!("strpos({}, {})", t[1], t[0]),
        ("try_convert", 2) => format!("TRY_CAST({} AS {})", t[1], t[0]), // (a literal's: `TRY_CONVERT(INT, x)` is `friendly`'s refusal)
        ("getdate" | "sysdatetime", 0) => "CAST(now() AS TIMESTAMP(6))".into(),
        ("eomonth", 1) => format!("CAST(date_trunc('month', {}) + INTERVAL '1 month' - INTERVAL '1 day' AS DATE)", t[0]),
        // (Postgres's: how many of the values are NULL, or aren't)
        ("num_nulls" | "num_nonnulls", 1..) => {
            let is = if name == "num_nulls" { "IS NULL" } else { "IS NOT NULL" };
            format!("({})", t.iter().map(|x| format!("CAST(({x}) {is} AS INT)")).collect::<Vec<_>>().join(" + "))
        }
        // (a unit in the plural, as Postgres and DuckDB read it)
        ("date_trunc" | "datetrunc", 2) if string(a[0]).is_some_and(|p| plural(p).is_some()) => format!("date_trunc({}, {})", quote(string(a[0]).and_then(plural).unwrap_or_default()), t[1]),
        // (a literal NULL part is a NULL answer, typed as DuckDB types it: date_part's a DOUBLE, date_trunc's a TIMESTAMP, the
        // differences' a BIGINT; a NULL part that is a column is DuckDB's, not taken here)
        ("date_part" | "datepart", 2) if is_null(a[0]) => "CAST(NULL AS DOUBLE)".into(),
        // (a unit that is no literal, a column or an expression, is `pondra_date_part`: a DOUBLE whatever the unit, as `Seconds`
        // answers each text of it)
        ("date_part", 2) if string(a[0]).is_none() && !matches!(a[0], Expr::Array(_)) => format!("pondra_date_part({}, {})", t[0], t[1]),
        ("date_trunc" | "datetrunc", 2) if is_null(a[0]) => "CAST(NULL AS TIMESTAMP(6))".into(),
        // (Postgres's zone: the moment is a TIMESTAMPTZ and cut by the zone's local time. The guard keeps the written CAST from
        // matching this arm again, as the text a rewrite writes is read again where its nodes are)
        ("date_trunc" | "datetrunc", 3) if !matches!(a[1], Expr::Cast { data_type: SqlType::Timestamp(_, TimezoneInfo::Tz | TimezoneInfo::WithTimeZone), .. }) => {
            format!("date_trunc({}, CAST({} AS TIMESTAMPTZ), {})", t[0], t[1], t[2])
        }
        ("date_diff" | "datediff" | "date_sub" | "datesub", 3) if is_null(a[0]) => "CAST(NULL AS BIGINT)".into(),
        // (SQL Server's, the part a bare word; `datepart('month', d)` is Pondra's own)
        ("datepart", 2) => match word(a[0]).as_deref() {
            None if string(a[0]).is_some() => return Ok(None),
            None => format!("pondra_date_part({}, {})", t[0], t[1]),
            Some("weekday" | "dw") => format!("CAST(date_part('dow', {}) + 1 AS INT)", t[1]), // (1 is Sunday, as SQL Server's default)
            Some("dayofyear" | "dy") => format!("CAST(date_part('doy', {}) AS INT)", t[1]),
            Some("isowk" | "isoww" | "iso_week") => format!("CAST(date_part('week', {}) AS INT)", t[1]),
            Some(_) => match part_word(a[0], name)? {
                // (SQL Server's weeks start on Sunday, 1 January in week 1; ISO's, `date_part('week')`, on Monday)
                Some("week") => format!("CAST((CAST(date_part('doy', {0}) AS BIGINT) + CAST(date_part('dow', date_trunc('year', {0})) AS BIGINT) + 6) / 7 AS INT)", t[1]),
                // (the milliseconds or microseconds within the second; `date_part`'s count the seconds too)
                Some("millisecond") => format!("CAST(CAST(date_part('millisecond', {}) AS BIGINT) % 1000 AS INT)", t[1]),
                Some("microsecond") => format!("CAST(CAST(date_part('microsecond', {}) AS BIGINT) % 1000000 AS INT)", t[1]),
                Some(p) => format!("CAST(date_part('{p}', {}) AS INT)", t[1]),
                None => format!("pondra_date_part({}, {})", t[0], t[1]), // (no part: a column)
            },
        },
        ("curdate", 0) => "current_date".into(),
        ("unix_timestamp", 0) => "CAST(floor(date_part('epoch', now())) AS BIGINT)".into(),
        ("unix_timestamp" | "unix_seconds", 1) => format!("CAST(floor({}) AS BIGINT)", epoch(t[0].as_str())),
        ("timestamp_seconds", 1) => format!("from_unixtime({})", t[0]), // (MySQL's FROM_UNIXTIME is Pondra's own)
        ("str_to_date", 2) => {
            let Some(f) = string(a[1]) else { return Ok(None) };
            let (chrono, time) = mysql_format(f)?;
            format!("{}({}, {})", if time { "to_timestamp" } else { "to_date" }, t[0], quote(&chrono))
        }
        // (`date_format` is DataFusion's own name for `to_char`, with chrono's codes: a format with `%` is MySQL's only when
        // it holds MySQL's `%i` (minutes), which chrono hasn't; one with a code the two read apart is refused, and one with
        // only codes they share is DataFusion's, as written. With no `%` it is Spark's; a column of formats is DataFusion's.
        // A format with no code in it (only literal text, as `'''Q'''`) is that text, not Pondra's `to_char` template, where
        // Q is a quarter)
        ("date_format", 2) => {
            let Some(f) = string(a[1]) else { return Ok(None) };
            if f.contains('%') && !mysqls(f) {
                return match apart(f) {
                    Some(k) => Err(crate::codes::coded("22023", format!("date_format(ts, '{f}'): %{k} is one thing in MySQL's DATE_FORMAT and another in DataFusion's date_format (chrono's codes), so it isn't guessed: write strftime(ts, '…') with DuckDB's codes (%M the minutes, %B a month's name, %S the seconds, %A a weekday's name)"))),
                    None => Ok(None),
                };
            }
            let chrono = if f.contains('%') { mysql_format(f)?.0 } else { java_format(f)? };
            if chrono.contains('%') {
                format!("to_char({}, {})", t[0], quote(&chrono))
            } else {
                format!("CASE WHEN {0} IS NULL THEN NULL ELSE {1} END", t[0], quote(&chrono))
            }
        }
        // (SQL Server's FORMAT(value, pattern): a value first, a pattern second, where Postgres's format reads the pattern first)
        // (only a pattern as SQL Server writes one, `'yyyy-MM-dd'` or `'N2'`, after a value that is no text of any kind:
        // `format(E'%s\n', 'x')` and `format(pattern_col, 'x')` are Postgres's)
        ("format", 2) => match (texts(a[0]), string(a[1])) {
            (false, Some(p)) if dotnet(p) => return Err(crate::codes::coded("0A000", format!("FORMAT(value, '{p}') is SQL Server's (Postgres's format takes its pattern first): write strftime(ts, '%Y-%m-%d') or to_char(ts, 'YYYY-MM-DD') for a date, printf('%.2f', x) for a number"))),
            _ => return Ok(None),
        },
        ("timestampdiff", 3) => {
            return Err(crate::codes::coded("42883", format!("TIMESTAMPDIFF counts whole units in MySQL and part boundaries in Snowflake, so it isn't taken: date_diff('{}', {}, {}) counts the boundaries, as DuckDB does", a[0].to_string().to_lowercase(), a[1], a[2])));
        }
        // (DuckDB's: ISO's day of the week, Monday 1 to Sunday 7; a whole match of a pattern; a moment from its parts,
        // the seconds with a fraction, or from microseconds since 1970)
        ("isodow", 1) => format!("CAST((CAST(date_part('dow', {}) AS BIGINT) + 6) % 7 + 1 AS BIGINT)", t[0]),
        // (the whole text, `\A` to `\z`: `^` and `$` would be a line's in multi-line mode, 12-05 audit L8)
        // (the pattern anchored at both ends; one that isn't a literal joined with `||`, where `concat` would read a NULL
        // pattern as '': a NULL pattern is a NULL answer)
        ("regexp_full_match", 2 | 3) => {
            let whole = match string(a[1]) {
                Some(p) => quote(&format!("\\A(?:{p})\\z")),
                None => format!("'\\A(?:' || ({}) || ')\\z'", t[1]),
            };
            format!("regexp_like({}, {whole}{})", t[0], a.get(2).map(|f| format!(", {}", crate::text::print(*f))).unwrap_or_default())
        }
        ("make_timestamp", 1) => format!("to_timestamp_micros({})", t[0]),
        // (DuckDB's make_timestamptz(n): n microseconds after 1970-01-01 UTC, as a TIMESTAMPTZ; the same moment as make_timestamp's)
        ("make_timestamptz", 1) => format!("CAST(to_timestamp_micros({}) AS TIMESTAMP(6) WITH TIME ZONE)", t[0]),
        ("make_timestamp", 6) => format!(
            "(CAST(make_date({}, {}, {}) AS TIMESTAMP(6)) + CAST({} AS BIGINT) * INTERVAL '1 hour' + CAST({} AS BIGINT) * INTERVAL '1 minute' + CAST(round(CAST({} AS DOUBLE) * 1000000) AS BIGINT) * INTERVAL '1 microsecond')",
            t[0], t[1], t[2], t[3], t[4], t[5]
        ),
        // (DuckDB's time_bucket(width, ts [, origin or offset]): date_bin from DuckDB's origin, a Monday (2000-01-03) for a
        // width of days or less, 2000-01-01 for one of months or years; a DATE's bucket a DATE. A width of months or years
        // cuts a given origin to the first of its month, as DuckDB does, so the buckets fall on the first of a month. A third
        // value that is text is DuckDB's time zone, which date_bin hasn't: the name is left to say it isn't one of Pondra's)
        ("time_bucket", 2 | 3) => {
            let width = a[0].to_string().to_lowercase();
            let months = ["mon", "year", "quarter", "decade", "centur", "millen"].iter().any(|m| width.contains(m));
            let origin = match months {
                true => "TIMESTAMP '2000-01-01 00:00:00'",
                false => "TIMESTAMP '2000-01-03 00:00:00'",
            };
            let origin = match a.get(2) {
                None => origin.to_string(),
                Some(o) if crate::friendly::an_interval(o) => format!("({origin} + {})", t[2]),
                Some(o) if texts(o) => return Ok(None),
                Some(o) if months => format!("date_trunc('month', {})", crate::text::print(*o)),
                Some(o) => crate::text::print(*o),
            };
            match dated(a[1]) {
                true => format!("CAST(date_bin({}, CAST({} AS TIMESTAMP(6)), {origin}) AS DATE)", t[0], t[1]),
                false => format!("date_bin({}, {}, {origin})", t[0], t[1]),
            }
        }
        // (DuckDB's list_aggregate(list, 'name' [, value]): the list function of that aggregate's)
        ("list_aggregate" | "list_aggr" | "array_aggregate" | "array_aggr" | "aggregate", 2 | 3) => {
            let Some(agg) = string(a[1]) else {
                // (Spark's aggregate(array, zero, merge) is another function: left as it was written)
                if name == "aggregate" {
                    return Ok(None);
                }
                return Err(crate::codes::coded("0A000", format!("{name}(list, name): the aggregate's name is a literal, such as 'sum'")));
            };
            let l = t[0].as_str();
            match (agg.to_lowercase().as_str(), a.len()) {
                ("sum", 2) => format!("array_sum({l})"),
                ("min", 2) => format!("array_min({l})"),
                ("max", 2) => format!("array_max({l})"),
                ("avg" | "mean", 2) => format!("array_avg({l})"),
                ("product", 2) => format!("array_product({l})"),
                ("count", 2) => count_of(l),
                ("first", 2) => format!("array_element({l}, 1)"),
                ("last", 2) => format!("array_element({l}, -1)"),
                ("string_agg" | "group_concat", 2) => joined(l, "','"),
                ("string_agg" | "group_concat", 3) => joined(l, t[2].as_str()),
                (other, 2) if crate::duck_list_aggs::takes(other) => format!("list_{other}({l})"),
                (other, _) => return Err(crate::codes::coded("42883", format!("{name}(list, '{other}'): the aggregates a list takes by name are sum, min, max, avg, product, count, first, last and string_agg; unnest(list) in a subquery takes any"))),
            }
        }
        ("list_count", 1) => count_of(t[0].as_str()),
        // (DuckDB's json_group_structure(x), its macro: the structure of the group's values, as one JSON array's item)
        ("json_group_structure", 1) => format!("(json_structure(json_group_array({})) -> 0)", t[0]),
        // (DuckDB's distinct values of a list that aren't NULL, a BIGINT; its values sorted descending, NULLs last)
        ("list_unique" | "array_unique", 1) => format!("CAST(array_length(array_filter(array_distinct({}), __v -> __v IS NOT NULL)) AS BIGINT UNSIGNED)", t[0]), // (a UBIGINT, as DuckDB's)
        ("list_reverse_sort" | "array_reverse_sort", 1) => format!("array_sort({}, 'DESC', 'NULLS LAST')", t[0]),
        // (DuckDB's LIKE, ILIKE and their negations with an escape character: `s LIKE p ESCAPE e`. DataFusion's LIKE
        // escapes with a backslash only, so a literal pattern's own escape is written as one, its backslashes doubled)
        ("like_escape" | "not_like_escape" | "ilike_escape" | "not_ilike_escape", 3) => {
            let op = name.trim_end_matches("_escape").replace('_', " ").to_uppercase();
            match (string(a[1]), string(a[2]).filter(|e| e.chars().count() == 1)) {
                (Some(p), Some(e)) => {
                    let (e, mut out, mut chars) = (e.chars().next().unwrap_or('\\'), String::new(), p.chars());
                    while let Some(c) = chars.next() {
                        match c {
                            c if c == e => out.extend(std::iter::once('\\').chain(chars.next())),
                            '\\' => out.push_str("\\\\"),
                            c => out.push(c),
                        }
                    }
                    format!("({} {op} {})", t[0], quote(&out))
                }
                _ => format!("({} {op} {} ESCAPE {})", t[0], t[1], t[2]),
            }
        }
        // (NULL where any of the b's is NULL, else a)
        ("constant_or_null", n) if n >= 2 => format!("CASE WHEN {} THEN NULL ELSE {} END", t[1..].iter().map(|b| format!("{b} IS NULL")).collect::<Vec<_>>().join(" OR "), t[0]),
        // (DuckDB's whole parts from a to b, the part first, truncated toward zero: 23 hours is 0 days)
        ("datesub" | "date_sub", 3) => {
            let part = part_word(a[0], name)?; // (None: a column of parts)
            format!("pondra_date_sub({}, {}, {})", part.map_or_else(|| t[0].to_string(), quote), t[1], t[2])
        }
        // (DuckDB's array_slice and list_slice take a string too, a slice of its characters, as its subscript does: the call
        // is the subscript, `x[from:to]`, which plans either, engine.rs's `Substrings`)
        ("array_slice" | "list_slice", 3) => format!("({})[{}:{}]", t[0], t[1], t[2]),
        ("array_slice" | "list_slice", 4) => format!("({})[{}:{}:{}]", t[0], t[1], t[2], t[3]),
        // (DuckDB's list_last, which takes the last item as it is, NULL or not, and list_string_agg, which takes no separator)
        ("list_last", 1) => format!("array_element({}, -1)", t[0]),
        // (DuckDB's list_first of one argument is its first item, as list_last's is its last; DuckDB's array_push_front takes the list
        // first, where array_prepend takes the element first)
        ("list_first", 1) => format!("array_element({}, 1)", t[0]),
        ("array_push_front", 2) => format!("array_prepend({}, {})", t[1], t[0]),
        ("list_string_agg", 1) => joined(t[0].as_str(), "','"),
        // (DuckDB's list_select(list, indices): the list's items at the indices, a NULL where an index is outside the list
        // (0, or a negative one, which `[i]` would count from the end) and NULL where the list is NULL; a NULL index is NULL)
        ("list_select" | "array_select", 2) => format!("CASE WHEN ({0}) IS NULL THEN NULL ELSE array_transform({1}, __i -> CASE WHEN __i BETWEEN 1 AND array_length({0}) THEN array_element({0}, __i) END) END", t[0], t[1]),
        // (DuckDB's list_where(list, mask): the items whose mask item is true, in order. A NULL in the mask is read as false,
        // where DuckDB refuses it; a mask longer than the list gives NULL items past its end, as DuckDB does)
        ("list_where" | "array_where", 2) => format!("CASE WHEN ({0}) IS NULL OR ({1}) IS NULL THEN NULL ELSE array_transform(array_filter(arrays_zip({0}, {1}), __p -> __p['2']), __p -> __p['1']) END", t[0], t[1]),
        // (DuckDB's list_grade_up(list[, 'ASC'|'DESC'[, 'NULLS FIRST'|'NULLS LAST']]): the positions that sort it, NULLs last)
        ("list_grade_up" | "array_grade_up" | "grade_up", 1..=3) => {
            let desc = match (a.len() > 1).then(|| a.get(1).copied().and_then(string).map(|d| d.to_uppercase())) {
                None => false,
                Some(Some(d)) if d == "ASC" => false,
                Some(Some(d)) if d == "DESC" => true,
                Some(_) => return Err(crate::codes::coded("0A000", format!("{name}(list, direction): the direction is 'ASC' or 'DESC', as a literal"))),
            };
            let nulls_first = match (a.len() > 2).then(|| a.get(2).copied().and_then(string).map(|n| n.to_uppercase())) {
                None => false,
                Some(Some(n)) if n == "NULLS FIRST" => true,
                Some(Some(n)) if n == "NULLS LAST" => false,
                Some(_) => return Err(crate::codes::coded("0A000", format!("{name}(list, direction, nulls): the nulls are 'NULLS FIRST' or 'NULLS LAST', as a literal"))),
            };
            grade_up(t[0].as_str(), desc, nulls_first)
        }
        // (a quoted moment is one, as Postgres reads it)
        ("age", 1 | 2) if a.iter().any(|x| string(x).is_some()) => {
            format!("age({})", a.iter().zip(t).map(|(x, t)| if string(x).is_some() { format!("CAST({t} AS TIMESTAMP(6))") } else { t.clone() }).collect::<Vec<_>>().join(", "))
        }
        ("age", 1) => format!("age(CAST(current_date AS TIMESTAMP(6)), {})", t[0]), // (Postgres's: from today's midnight)
        ("date", 1) => format!("CAST({} AS DATE)", t[0]),
        ("date", 3) => format!("make_date({}, {}, {})", t[0], t[1], t[2]),
        // (BigQuery's order, the part a word after the value; `date_trunc('month', d)` is Pondra's own)
        ("date_trunc", 2) if string(a[0]).is_none() => match bare_part(a[1]) {
            Some("week") => format!("CAST({} AS DATE)", sunday(t[0].as_str())),
            Some(p) => format!("CAST(date_trunc('{}', {}) AS DATE)", iso(p), t[0]),
            None => return Ok(None),
        },
        ("timestamp_trunc" | "datetime_trunc", 2) => match bare_part(a[1]) {
            Some("week") => sunday(t[0].as_str()),
            Some(p) => format!("date_trunc('{}', {})", iso(p), t[0]),
            None => return Ok(None),
        },
        // (BigQuery's, a day or shorter: TIMESTAMP_DIFF the whole parts from `b` to `a` (a DAY is 24 hours),
        // DATETIME_DIFF the part's boundaries crossed (559 days from 2008-12-25 15:30 to 2010-07-07 10:20))
        ("timestamp_diff" | "datetime_diff", 3) => {
            let Some(p) = bare_part(a[2]) else { return Ok(None) };
            match (name, p) {
                ("timestamp_diff", "day") => format!("(pondra_date_sub('hour', {}, {}) / 24)", t[1], t[0]),
                (_, "day" | "hour" | "minute" | "second" | "millisecond" | "microsecond") => {
                    let f = if name == "timestamp_diff" { "pondra_date_sub" } else { "pondra_date_diff" };
                    format!("{f}('{p}', {}, {})", t[1], t[0])
                }
                ("datetime_diff", "month" | "quarter" | "year") => format!("pondra_date_diff('{p}', {}, {})", t[1], t[0]),
                _ => return Ok(None),
            }
        }
        ("format_date" | "format_timestamp" | "format_datetime", 2) => format!("to_char({}, {})", t[1], t[0]),
        ("parse_date", 2) => format!("to_date({}, {})", t[1], t[0]),
        ("parse_timestamp" | "parse_datetime", 2) => format!("to_timestamp({}, {})", t[1], t[0]),
        ("grouping_id", n) if n >= 1 => grouping_id(&list(a)),
        // (DuckDB's functions as Pondra's own texts, each checked against DuckDB 2.0: NULL in gives NULL out)
        ("strlen", 1) => format!("CAST(octet_length({}) AS BIGINT)", t[0]), // (bytes, as DuckDB counts them, a BIGINT as its answer)
        ("even", 1) => format!("CASE WHEN CAST({0} AS DOUBLE) >= 0 THEN ceil(CAST({0} AS DOUBLE) / 2) * 2 ELSE floor(CAST({0} AS DOUBLE) / 2) * 2 END", t[0]),
        ("prefix", 2) => format!("starts_with({}, {})", t[0], t[1]),
        ("suffix", 2) => format!("ends_with({}, {})", t[0], t[1]),
        // (a code point, and -1 for the empty text, as DuckDB's unicode gives it)
        ("unicode" | "ord", 1) => format!("CAST(CASE WHEN {0} = '' THEN -1 ELSE ascii({0}) END AS INTEGER)", t[0]),
        ("dayofmonth", 1) => format!("CAST(date_part('day', {}) AS BIGINT)", t[0]),
        ("weekofyear", 1) => format!("CAST(date_part('week', {}) AS BIGINT)", t[0]),
        // (the ISO year and week as one number: 2027-01-01 is week 53 of 2026, 202653)
        ("yearweek", 1) => format!("CAST(date_part('isoyear', {0}) * 100 + date_part('week', {0}) AS BIGINT)", t[0]),
        // (a number of units as an interval; a fraction is taken where Pondra's intervals take one, which DuckDB's years, months, weeks and days refuse;
        // the number read as a DOUBLE, as interval_mul reads it, so a NULL is a NULL interval; past what an interval holds is refused, 22008)
        (name, 1) if UNITS.iter().any(|(_, f, _)| *f == name) => {
            let one = UNITS.iter().find(|(_, f, _)| *f == name).map_or("", |(.., one)| one);
            format!("(CAST({} AS DOUBLE) * INTERVAL '{one}')", t[0])
        }
        ("geomean" | "geometric_mean", 1) => format!("exp(avg(ln({})))", t[0]),
        // (DuckDB's lists sort their NULLs last by default; a third argument of list_sort is left as written)
        ("list_sort" | "array_sort", 1) => format!("array_sort({}, 'ASC', 'NULLS LAST')", t[0]),
        ("list_sort" | "array_sort", 2) => format!("array_sort({}, {}, 'NULLS LAST')", t[0], t[1]),
        ("list_reverse_sort" | "array_reverse_sort", 2) => format!("array_sort({}, 'DESC', {})", t[0], t[1]),
        ("to_base64" | "base64", 1) => format!("encode({}, 'base64')", t[0]),
        ("from_base64", 1) => format!("decode({}, 'base64')", t[0]),
        ("monthname", 1) => format!("to_char({}, '%B')", t[0]),
        // (DuckDB's date_part of a list of part names: a struct with one field per part; any other date_part is Pondra's own)
        ("date_part", 2) => {
            let Expr::Array(arr) = a[0] else { return Ok(None) };
            let parts: Option<Vec<&str>> = arr.elem.iter().map(|p| string(p)).collect();
            match parts {
                Some(parts) if !parts.is_empty() => {
                    let fields: Vec<String> = parts.iter().map(|p| format!("{}, CAST(date_part({}, {}) AS BIGINT)", quote(p), quote(p), t[1])).collect();
                    format!("named_struct({})", fields.join(", "))
                }
                _ => return Ok(None),
            }
        }
        _ => return Ok(None),
    }))
}

/// `grouping_id(columns)`: a grouped row's bits, one a column it is not grouped by, the first column the highest (`grouping`'s),
/// as a BIGINT, as DuckDB and Spark give it.
pub(crate) fn grouping_id(columns: &str) -> String {
    format!("CAST(grouping({columns}) AS BIGINT)")
}

fn list(a: &[&Expr]) -> String { a.iter().map(|e| crate::text::print(*e)).collect::<Vec<_>>().join(", ") }

/// A list's values that aren't NULL, counted, as DuckDB's list_count counts them.
fn count_of(l: &str) -> String { format!("array_length(array_filter({l}, __v -> __v IS NOT NULL))") }

/// DuckDB's string_agg of a list's items: joined by `sep`, NULLs passed over, and NULL when no item is there to join.
fn joined(l: &str, sep: &str) -> String { format!("CASE WHEN {} > 0 THEN array_to_string({l}, {sep}) END", count_of(l)) }
/// DuckDB's list_grade_up(list, direction, nulls): the 1-based positions that sort `l`, a tie in order, a NULL where
/// `nulls_first` says (last by default). It sorts (key, item, position) structs, which `array_sort` compares field by
/// field, and reads the position back: the key is 1 where a NULL sorts last, so a NULL item lands where the nulls go; DESC
/// negates the position, so that a tie keeps its order.
fn grade_up(l: &str, desc: bool, nulls_first: bool) -> String {
    let key = if desc == nulls_first { "__v IS NULL" } else { "__v IS NOT NULL" };
    let (dir, position, out) = if desc {
        ("DESC", format!("array_transform(range(1, array_length({l}) + 1), __i -> -__i)"), "-__s['3']")
    } else {
        ("ASC", format!("range(1, array_length({l}) + 1)"), "__s['3']")
    };
    format!("array_transform(array_sort(arrays_zip(array_transform({l}, __v -> {key}), {l}, {position}), '{dir}'), __s -> {out})")
}

/// Is `e` written as a DATE: a DATE literal, or a cast to DATE?
fn dated(e: &Expr) -> bool {
    use datafusion::sql::sqlparser::ast::DataType;
    match e {
        Expr::TypedString(t) => matches!(t.data_type, DataType::Date),
        Expr::Cast { data_type, .. } => matches!(data_type, DataType::Date),
        Expr::Nested(e) => dated(e),
        _ => false,
    }
}


/// A part `date_trunc` takes, of its name in the plural.
fn plural(part: &str) -> Option<&'static str> {
    ["year", "quarter", "month", "week", "day", "hour", "minute", "second", "millisecond", "microsecond"].into_iter().find(|one| part.trim().to_lowercase().strip_suffix('s') == Some(one))
}

/// A bare word's text, in lower case (`weekday`, `MONTH`).
fn word(e: &Expr) -> Option<String> {
    match e {
        Expr::Identifier(i) if i.quote_style.is_none() => Some(i.value.to_lowercase()),
        _ => None,
    }
}

/// The literal NULL, written in the call (a column that holds NULL is not).
fn is_null(e: &Expr) -> bool { matches!(e, Expr::Value(ValueWithSpan { value: Value::Null, .. })) }

/// Is `e` text written in any of SQL's ways (`'…'`, `E'…'`, `$$…$$`, `N'…'`)?
fn texts(e: &Expr) -> bool { matches!(e, Expr::Value(ValueWithSpan { value: v, .. }) if v.clone().into_string().is_some()) }

/// Does `p` look like a pattern of .NET's, as SQL Server's FORMAT takes: a standard one (`N2`, `C`, `X`; a lower-case
/// letter alone, as `'x'`, is a value as likely), or one made of a date's or a number's placeholders (`yyyy-MM-dd`,
/// `#,##0.00`)?
fn dotnet(p: &str) -> bool {
    static STANDARD: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"^(?:[CDEFGNPRX]\d{0,2}|[cdefgnprx]\d{1,2})$").expect("a regex"));
    static CUSTOM: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"yy|MM|dd|HH|hh|mm|ss|#|0[.,]0").expect("a regex"));
    !p.contains('%') && (STANDARD.is_match(p) || CUSTOM.is_match(p))
}

/// The codes of a `%` format (`%%` is a `%`).
fn codes(f: &str) -> impl Iterator<Item = char> + '_ {
    let mut chars = f.chars();
    std::iter::from_fn(move || loop {
        match chars.next()? {
            '%' => return chars.next(),
            _ => continue,
        }
    })
}

/// Does a `%` format hold MySQL's own `%i` (its minutes), which chrono hasn't?
fn mysqls(f: &str) -> bool { codes(f).any(|k| k == 'i') }

/// A code a `%` format holds that MySQL's DATE_FORMAT and chrono read apart (`%M` a month's name or the minutes, `%s`
/// the seconds or the epoch, …), if any.
fn apart(f: &str) -> Option<char> { codes(f).find(|k| "MshWceklxvfDVXu".contains(*k)) }

/// The part `date_trunc` takes for one of BigQuery's: ISOWEEK is ISO's week, from Monday.
fn iso(p: &str) -> &str { if p == "isoweek" { "week" } else { p } }

/// A part written as BigQuery writes it, a whole bare word (`MONTH`; not `m` or `d`, which may be a column's name).
fn bare_part(e: &Expr) -> Option<&'static str> {
    Some(match word(e)?.as_str() {
        "year" => "year",
        "quarter" => "quarter",
        "month" => "month",
        "week" => "week",
        "isoweek" => "isoweek",
        "day" => "day",
        "hour" => "hour",
        "minute" => "minute",
        "second" => "second",
        "millisecond" => "millisecond",
        "microsecond" => "microsecond",
        _ => return None,
    })
}

/// MySQL's date format as chrono's (`%i` minutes, `%s` seconds, `%M` a month's name, …), and whether it reads a time. A
/// code Pondra has none for (`%D`, `%V`, `%X`) is refused by name; a letter MySQL doesn't list is written as itself.
fn mysql_format(f: &str) -> Result<(String, bool)> {
    let (mut out, mut time, mut chars) = (String::new(), false, f.chars());
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        let Some(k) = chars.next() else {
            out.push_str("%%");
            break;
        };
        let (s, t) = match k {
            'i' => ("%M", true),
            's' | 'S' => ("%S", true),
            'M' => ("%B", false),
            'W' => ("%A", false),
            'c' => ("%-m", false),
            'e' => ("%-d", false),
            'h' | 'I' => ("%I", true),
            'k' => ("%-H", true),
            'l' => ("%-I", true),
            'H' => ("%H", true),
            'p' => ("%p", true),
            'f' => ("%6f", true),
            'r' => ("%I:%M:%S %p", true),
            'T' => ("%H:%M:%S", true),
            'Y' => ("%Y", false),
            'y' => ("%y", false),
            'm' => ("%m", false),
            'd' => ("%d", false),
            'b' => ("%b", false),
            'a' => ("%a", false),
            'j' => ("%j", false),
            'U' => ("%U", false),
            'u' => return Err(crate::codes::coded("22023", "MySQL's %u (weeks from Monday, week 1 the first with four days of the year, days before it week 0) isn't taken: write %v for ISO's week, with %x its year")),
            'v' => ("%V", false),
            'x' => ("%G", false),
            'w' => ("%w", false),
            'D' | 'V' | 'X' => return Err(crate::codes::coded("22023", format!("MySQL's %{k} isn't taken: Pondra has no code for it (write it apart with CASE)"))),
            '%' => ("%%", false),
            _ => {
                out.push(k);
                continue;
            }
        };
        out.push_str(s);
        time |= t;
    }
    Ok((out, time))
}

/// Spark's date pattern (Java's letters) as chrono's, which `to_char` reads: `yyyy-MM-dd HH:mm:ss.SSS` is
/// `%Y-%m-%d %H:%M:%S.%3f`. A run of one letter is one field; `'text'` is literal text and `''` one quote. Another
/// letter or count is refused by name.
pub(crate) fn java_format(f: &str) -> Result<String> {
    let (mut out, mut quoted, mut chars) = (String::new(), false, f.chars().peekable());
    while let Some(c) = chars.next() {
        if c == '\'' {
            if chars.peek() == Some(&'\'') {
                chars.next();
                push_text(&mut out, '\'');
            } else {
                quoted = !quoted;
            }
        } else if quoted || !c.is_ascii_alphabetic() {
            push_text(&mut out, c);
        } else {
            let mut n = 1;
            while chars.peek() == Some(&c) {
                chars.next();
                n += 1;
            }
            out.push_str(java_field(c, n)?);
        }
    }
    Ok(out)
}

/// A literal character in chrono's format: `%` is `%%`.
fn push_text(out: &mut String, c: char) {
    if c == '%' {
        out.push_str("%%");
    } else {
        out.push(c);
    }
}

/// One of Java's fields, a letter `c` written `n` times, as chrono's code.
fn java_field(c: char, n: usize) -> Result<&'static str> {
    Ok(match (c, n) {
        ('y', 2) => "%y",
        ('y', _) => "%Y",
        ('M', 1) => "%-m",
        ('M', 2) => "%m",
        ('M', 3) => "%b",
        ('M', 4) => "%B",
        ('d', 1) => "%-d",
        ('d', 2) => "%d",
        ('H', 1) => "%-H",
        ('H', 2) => "%H",
        ('h', 1) => "%-I",
        ('h', 2) => "%I",
        ('m', 1) => "%-M",
        ('m', 2) => "%M",
        ('s', 1) => "%-S",
        ('s', 2) => "%S",
        ('S', 3) => "%3f",
        ('S', 6) => "%6f",
        ('S', 9) => "%9f",
        ('a', _) => "%p",
        ('E', 1..=3) => "%a",
        ('E', 4) => "%A",
        ('D', 1) => "%-j",
        ('D', 3) => "%j",
        _ => return Err(crate::codes::coded("22023", format!("date_format's pattern letter {c} isn't taken: yyyy MM dd HH mm ss SSS a EEE are, or write strftime(ts, '%Y-%m-%d')"))),
    })
}

/// BigQuery's `SAFE_DIVIDE(a, b)`, a function in every session: `a / b`, NULL where `b` is 0 (either zero). It answers
/// in the type BigQuery does, so it is typed by its arguments, which text alone doesn't know: two integers divide into a
/// DOUBLE (BigQuery's FLOAT64, where Postgres's `/` keeps whole numbers), and anything else as `/` does, so a NUMERIC
/// stays a NUMERIC (11-03 audit L8: it went through DOUBLE), with `/`'s places (`divide.rs`). The same cast, zero check and division in every plan
/// and every expression planned alone (a CHECK, a DEFAULT).
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    ctx.register_udf(divide::safe_divide());
    ctx.register_udf(duck::len());
    ctx.register_udf(duck::epoch_ms());
    for how in [duck::How::Text, duck::How::Regex, duck::How::Postgres] {
        ctx.register_udf(duck::split(how));
    }
    ctx.register_udf(duck::age(crate::zones::elsewhere(ctx.copied_config().options())));
    ctx.register_udaf(duck::product());
    ctx.register_udaf(duck::histogram());
    ctx.register_udaf(duck::moments4(duck::Which::Skewness));
    ctx.register_udaf(duck::moments4(duck::Which::Kurtosis));
    ctx.register_udaf(duck::moments4(duck::Which::KurtosisPop));
    ctx.register_udaf(duck::entropy());
    ctx.register_udf(duck::struct_insert());
    crate::duck_types::register(ctx);
    crate::duck_text::register(ctx);
    crate::duck_dates::register(ctx);
    crate::duck_structs::register(ctx);
    ctx.register_udf(duck::bit_not()); // pondra_bit_not(x): Postgres's and DuckDB's `~x` (`friendly`)
    ctx.register_udf(bit_xor()); // pondra_bit_xor(a, b): Postgres's `a # b` (`engine::NullConcat`)
    ctx.register_udf(duck::like_pattern()); // pondra_like_pattern(p, esc): a column's LIKE pattern with its ESCAPE (`friendly`)
    crate::duck_math::register(ctx);
    crate::date_bins::register(ctx); // date_bin of any year, in microseconds (`date_bins.rs`)
    crate::letter_case::register(ctx); // upper, lower and initcap: each letter on its own, as Postgres maps it
    ctx.register_udf(crate::div::udf()); // div(y, x): Postgres's whole quotient
    crate::radix::register(ctx); // pondra_whole_text(x): what `radix::WholeTexts` puts under a text's cast to an integer
    crate::first_values::register(ctx); // first_value and last_value of each group, by packed keys (`arg_max`)
    crate::quantiles::register(ctx);
    ctx.register_udaf(crate::modes::mode()); // spark_mode(x): the most frequent value, `mode` of every door
    crate::duck_aggs::register(ctx);
    crate::duck_names::register(ctx);
    crate::tried::register(ctx); // pondra_try(NULL, __tried -> (x)): DuckDB's TRY(x), NULL where x fails
    crate::unnest_deep::register(ctx);
    crate::list_reduce::register(ctx); // list_reduce(l, (acc, x) -> …): a list folded by a lambda of two
    crate::sort_by::register(ctx); // spark_sort_by(l, (left, right) -> …): a list merge-sorted by a comparator, its calls batched
    crate::duck_scalars::register(ctx);
    crate::duck_lists::register(ctx);
    crate::duck_misc::register(ctx);
    crate::duck_list_aggs::register(ctx); // list_median(l), list_var_pop(l)…: each list aggregate, the session's own, one answer per row
}

pub(crate) use duck::bit_xor;

/// DuckDB's functions that its arguments' types decide (`len`, a list's or a string's; `epoch_ms`, both ways), or that DataFusion hasn't:
/// `string_split`, `string_split_regex` and Postgres's `regexp_split_to_array` (`split`), and the aggregates `product`, `histogram`, `skewness`, `kurtosis`,
/// `kurtosis_pop` and `entropy`.
mod duck {
    use datafusion::arrow::compute::kernels::length::length;
    use datafusion::functions::unicode::character_length;
    use datafusion::arrow::array::{make_comparator, new_empty_array, new_null_array, Array, ArrayRef, AsArray, Int64Array, ListBuilder, MapArray, StringBuilder, StructArray, UInt64Array};
    use datafusion::arrow::compute::{cast, SortOptions};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::UInt64Type;
    use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
    use datafusion::logical_expr::{Operator, ReturnFieldArgs};
    use std::collections::HashMap;
    use datafusion::arrow::array::IntervalMonthDayNanoArray;
    use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float32Type, Float64Type, Int64Type, IntervalMonthDayNano, IntervalUnit, TimeUnit, TimestampMicrosecondType};
    use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
    use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
    use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
    use std::sync::Arc;
    use pondra_base::columnar;
    use crate::codes::refused;

    pub(super) fn len() -> ScalarUDF { ScalarUDF::new_from_impl(Len(Signature::any(1, Volatility::Immutable))) }

    pub(super) fn epoch_ms() -> ScalarUDF { ScalarUDF::new_from_impl(EpochMs(Signature::any(1, Volatility::Immutable))) }

    /// Which cut a split makes: DuckDB's `string_split` cuts at a text, DuckDB's `string_split_regex` at a pattern's matches,
    /// and Postgres's `regexp_split_to_array` at a pattern's matches as Postgres cuts them.
    #[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
    pub(super) enum How {
        Text,
        Regex,
        Postgres,
    }

    impl How {
        fn name(self) -> &'static str {
            match self {
                How::Text => "string_split",
                How::Regex => "string_split_regex",
                How::Postgres => "regexp_split_to_array",
            }
        }
    }

    /// The split `how` makes, as a function, with DuckDB's short name for it (`str_split`, `str_split_regex`).
    pub(super) fn split(how: How) -> ScalarUDF {
        let aliases = match how {
            How::Text => vec!["str_split".to_string()],
            How::Regex => vec!["str_split_regex".to_string()],
            How::Postgres => vec![],
        };
        ScalarUDF::new_from_impl(Split { how, signature: Signature::string(2, Volatility::Immutable), aliases })
    }

    pub(super) fn histogram() -> AggregateUDF {
        AggregateUDF::from(Histogram(Signature::one_of(vec![TypeSignature::Any(1), TypeSignature::Any(2)], Volatility::Immutable)))
    }

    pub(super) fn bit_not() -> ScalarUDF { ScalarUDF::new_from_impl(BitNot(Signature::any(1, Volatility::Immutable))) }
    pub fn bit_xor() -> ScalarUDF { ScalarUDF::new_from_impl(BitXor(Signature::user_defined(Volatility::Immutable))) }

    pub(super) fn like_pattern() -> ScalarUDF { ScalarUDF::new_from_impl(LikePattern(Signature::any(2, Volatility::Immutable))) }

    pub(super) fn struct_insert() -> ScalarUDF { ScalarUDF::new_from_impl(StructInsert(Signature::variadic_any(Volatility::Immutable))) }

    pub(super) fn age(zone: Option<String>) -> ScalarUDF { ScalarUDF::new_from_impl(Age { zone, signature: Signature::any(2, Volatility::Immutable) }) }

    pub(super) fn product() -> AggregateUDF { AggregateUDF::from(Product(Signature::numeric(1, Volatility::Immutable))) }

    pub(super) fn moments4(which: Which) -> AggregateUDF {
        AggregateUDF::from(Moments4 { which, signature: Signature::user_defined(Volatility::Immutable) })
    }

    pub(super) fn entropy() -> AggregateUDF { AggregateUDF::from(Entropy(Signature::any(1, Volatility::Immutable))) }

    /// A stamp's microseconds as whole milliseconds, the nearest, a half away from zero: DuckDB's rounding, where a cut
    /// would take `.999500` to `.999`.
    fn nearest_ms(us: &ArrayRef) -> Result<ArrayRef> {
        let ms = us.as_primitive::<Int64Type>().try_unary::<_, Int64Type, _>(|v| match v.checked_add(500 * v.signum()) {
            Some(r) => Ok(r / 1000),
            None => exec_err!("epoch_ms of {v} microseconds is out of range"),
        })?;
        Ok(Arc::new(ms))
    }

    /// `epoch_ms(moment)`, its milliseconds since 1970 (a BIGINT), and `epoch_ms(n)`, the moment n milliseconds after
    /// (a TIMESTAMP), as DuckDB has both.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct EpochMs(Signature);

    fn moment(t: &DataType) -> bool { matches!(t, DataType::Timestamp(..) | DataType::Date32 | DataType::Date64) }

    impl ScalarUDFImpl for EpochMs {
        fn name(&self) -> &str { "epoch_ms" }
        fn signature(&self) -> &Signature { &self.0 }
        fn return_type(&self, args: &[DataType]) -> Result<DataType> {
            match args {
                [t] if moment(t) || matches!(t, DataType::Time64(_) | DataType::Interval(_)) => Ok(DataType::Int64),
                [t] if t.is_integer() || t.is_null() => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
                [t] => plan_err!("epoch_ms takes a moment (its milliseconds since 1970) or a whole number of milliseconds (the moment they make), not {t}"),
                _ => plan_err!("epoch_ms takes one value"),
            }
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            columnar::answered(args, |args| {
                let [x] = &args.args[..] else { return exec_err!("epoch_ms takes one value") };
                let ms = |zone| DataType::Timestamp(TimeUnit::Millisecond, zone);
                match x.data_type() {
                    // (a stamp's microseconds, as a cast gives them, then the nearest millisecond: `nearest_ms`)
                    DataType::Timestamp(_, zone) => nearest_ms(&x.cast_to(&DataType::Timestamp(TimeUnit::Microsecond, zone), None)?.cast_to(&DataType::Int64, None)?.into_array(args.number_rows)?),
                    // (a TIME's and an INTERVAL's milliseconds: `duck_dates::epoch_of`)
                    DataType::Time64(_) | DataType::Interval(_) => crate::duck_dates::epoch_of(x, args.number_rows, 1_000_000),
                    t if moment(&t) => x.cast_to(&ms(None), None)?.cast_to(&DataType::Int64, None)?.into_array(args.number_rows),
                    _ => x.cast_to(&DataType::Int64, None)?.cast_to(&ms(None), None)?.cast_to(args.return_field.data_type(), None)?.into_array(args.number_rows),
                }
            })
        }
    }

    /// `string_split(s, sep)`, `string_split_regex(s, pattern)` or `regexp_split_to_array(s, pattern)` (see `How`): `s` cut
    /// into a list of the pieces. A NULL `s` gives a NULL. A NULL separator or pattern gives `s` whole, as DuckDB's splits
    /// do, or a NULL, as Postgres's does.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Split {
        how: How,
        signature: Signature,
        aliases: Vec<String>,
    }

    impl ScalarUDFImpl for Split {
        fn name(&self) -> &str { self.how.name() }
        fn aliases(&self) -> &[String] { &self.aliases }
        fn signature(&self) -> &Signature { &self.signature }
        fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)))) }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            columnar::answered(args, |args| {
                let [s, p] = &args.args[..] else { return exec_err!("{} takes a string and a pattern", self.name()) };
                let (s, p) = (s.cast_to(&DataType::Utf8, None)?.into_array(args.number_rows)?, p.cast_to(&DataType::Utf8, None)?.into_array(args.number_rows)?);
                let (s, p) = (s.as_string::<i32>(), p.as_string::<i32>());
                let mut out = ListBuilder::new(StringBuilder::new());
                let mut compiled: Option<(String, regex::Regex)> = None; // (the last row's pattern, compiled once for rows that share it)
                for i in 0..s.len() {
                    if s.is_null(i) || (p.is_null(i) && self.how == How::Postgres) {
                        out.append(false);
                        continue;
                    }
                    let text = s.value(i);
                    let pattern = (!p.is_null(i)).then(|| p.value(i)); // (None: DuckDB's splits keep the whole string)
                    let cut = match (self.how, pattern) {
                        (How::Text, pattern) => {
                            split_text(text, pattern, |piece| out.values().append_value(piece));
                            out.append(true);
                            continue;
                        }
                        (_, None) => vec![text],
                        (_, Some(pattern)) => {
                            let re = match compiled.take() {
                                Some((q, re)) if q == pattern => re,
                                _ => pondra_base::pg_matches::regex(pattern, "")?,
                            };
                            let cut = pieces(&re, text, self.how == How::Regex);
                            compiled = Some((pattern.to_string(), re));
                            cut
                        }
                    };
                    for piece in cut {
                        out.values().append_value(piece);
                    }
                    out.append(true);
                }
                let array: ArrayRef = Arc::new(out.finish());
                Ok(array)
            })
        }
    }

    /// `s` cut at each match of `re`. A match of nothing at the start or the end cuts nothing. Postgres's
    /// regexp_split_to_array (`after_match` false) also cuts nothing at a match of nothing right after another match;
    /// DuckDB's (`after_match` true) cuts there.
    pub(super) fn pieces<'a>(re: &regex::Regex, s: &'a str, after_match: bool) -> Vec<&'a str> {
        let (mut out, mut from, mut after) = (Vec::new(), 0, None);
        if after_match {
            // (DuckDB's, as its search loop cuts: an empty match where a search starts takes one character as a piece, any
            // other match cuts before it, and the text's end is one more piece only right after such a cut, or for an
            // empty text; 41 cases checked against DuckDB 2.0, 12-06)
            let (mut at, mut cut) = (0, true);
            while at < s.len() {
                match re.find_at(s, at) {
                    None => {
                        out.push(&s[at..]);
                        (at, cut) = (s.len(), false);
                    }
                    Some(m) if m.is_empty() && m.start() == at => {
                        let next = at + s[at..].chars().next().map_or(1, char::len_utf8);
                        out.push(&s[at..next]);
                        (at, cut) = (next, false);
                    }
                    Some(m) => {
                        out.push(&s[at..m.start()]);
                        (at, cut) = (m.end(), true);
                    }
                }
            }
            if cut {
                out.push(&s[at..]);
            }
            return out;
        }
        for m in re.find_iter(s) {
            if m.is_empty() && (m.start() == 0 || m.start() == s.len() || (!after_match && after == Some(m.start()))) {
                continue;
            }
            out.push(&s[from..m.start()]);
            (from, after) = (m.end(), Some(m.end()));
        }
        out.push(&s[from..]);
        out
    }

    /// `s` cut at each `sep`, as DuckDB's string_split cuts it: whole when `sep` is NULL, a character each when it is empty
    /// (an empty `s` is one empty piece), else at each occurrence of `sep`. `to` takes the pieces.
    pub(super) fn split_text(s: &str, sep: Option<&str>, mut to: impl FnMut(&str)) {
        let mut letters = sep.unwrap_or_default().chars();
        match (sep, letters.next(), letters.next()) {
            (None, ..) => to(s),
            (Some(_), None, _) if s.is_empty() => to(s),
            (Some(_), None, _) => s.char_indices().for_each(|(i, c)| to(&s[i..i + c.len_utf8()])),
            (_, Some(one), None) => s.split(one).for_each(to), // (one letter is searched for by its byte, several by a search that sets up for each text)
            (Some(sep), ..) => s.split(sep).for_each(to),
        }
    }

    /// Postgres's `age(a, b)`, DuckDB's too: `a - b` in years, months and days and a time, as the two moments' calendar
    /// fields differ (`age(ts)` is from today's midnight, `dialect_fns::call`): a zoned one's in the session's zone (`zone`,
    /// where it isn't UTC).
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Age {
        zone: Option<String>,
        signature: Signature,
    }

    impl ScalarUDFImpl for Age {
        fn name(&self) -> &str { "age" }
        fn signature(&self) -> &Signature { &self.signature }
        fn return_type(&self, args: &[DataType]) -> Result<DataType> {
            match args {
                [a, b] if [a, b].iter().all(|t| moment(t) || t.is_null()) => Ok(DataType::Interval(IntervalUnit::MonthDayNano)),
                _ => Err(crate::codes::refused("42883", "age takes two moments, TIMESTAMPs or DATEs: age(a, b) is a - b in years, months, days and a time")),
            }
        }
        fn with_updated_config(&self, config: &datafusion::common::config::ConfigOptions) -> Option<ScalarUDF> { Some(age(crate::zones::elsewhere(config))) }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            columnar::answered(args, |args| {
                let [a, b] = &args.args[..] else { return exec_err!("age takes two moments") };
                let clock = |x: &ColumnarValue| crate::zones::clock(&x.to_array(args.number_rows)?, self.zone.as_deref());
                let (a, b) = (clock(a)?, clock(b)?);
                let (a, b) = (a.as_primitive::<TimestampMicrosecondType>(), b.as_primitive::<TimestampMicrosecondType>());
                let out: IntervalMonthDayNanoArray = a.iter().zip(b.iter()).map(|(a, b)| between(a?, b?)).collect();
                Ok(Arc::new(out))
            })
        }
    }

    /// `a - b` as Postgres's age counts it (`timestamp_age`): field by field, each short field borrowing from the next, a
    /// borrowed month the earlier moment's month's days; negative when `a` is before `b`. None past chrono's years.
    pub(super) fn between(a: i64, b: i64) -> Option<IntervalMonthDayNano> {
        use chrono::{Datelike, NaiveDate, Timelike};
        let at = |us: i64| chrono::DateTime::from_timestamp_micros(us).map(|d| d.naive_utc());
        let (sign, late, early) = if a >= b { (1, at(a)?, at(b)?) } else { (-1, at(b)?, at(a)?) };
        let field = |l: u32, e: u32| l as i64 - e as i64;
        let mut micros = field(late.nanosecond() / 1000, early.nanosecond() / 1000);
        let (mut sec, mut min, mut hour) = (field(late.second(), early.second()), field(late.minute(), early.minute()), field(late.hour(), early.hour()));
        let (mut day, mut month, mut year) = (field(late.day(), early.day()), field(late.month(), early.month()), (late.year() - early.year()) as i64);
        let days_in = |d: chrono::NaiveDateTime| {
            let first = NaiveDate::from_ymd_opt(d.year(), d.month(), 1)?;
            Some(first.checked_add_months(chrono::Months::new(1))?.signed_duration_since(first).num_days())
        };
        if micros < 0 {
            (micros, sec) = (micros + 1_000_000, sec - 1);
        }
        if sec < 0 {
            (sec, min) = (sec + 60, min - 1);
        }
        if min < 0 {
            (min, hour) = (min + 60, hour - 1);
        }
        if hour < 0 {
            (hour, day) = (hour + 24, day - 1);
        }
        if day < 0 {
            (day, month) = (day + days_in(early)?, month - 1);
        }
        if month < 0 {
            (month, year) = (month + 12, year - 1);
        }
        let nanos = ((hour * 3600 + min * 60 + sec) * 1_000_000 + micros) * 1000;
        Some(IntervalMonthDayNano::new((sign * (year * 12 + month)) as i32, (sign * day) as i32, sign * nanos))
    }

    /// DuckDB's `histogram(x)`: a MAP of each value to how many rows hold it, the values in order, NULLs left out; NULL
    /// over no value. `histogram(x, bins)` counts the values in bins instead (`Binned`).
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Histogram(Signature);

    /// A histogram's MAP entries: the value, and its count.
    fn entries(key: &DataType) -> FieldRef {
        let pair = vec![Field::new("key", key.clone(), false), Field::new("value", DataType::UInt64, true)];
        Arc::new(Field::new("entries", DataType::Struct(pair.into()), false))
    }

    impl AggregateUDFImpl for Histogram {
        fn name(&self) -> &str { "histogram" }
        fn signature(&self) -> &Signature { &self.0 }
        fn return_type(&self, args: &[DataType]) -> Result<DataType> {
            let Some(t) = args.first() else { return plan_err!("histogram takes a value, and its bins if it has them") };
            Ok(DataType::Map(entries(t), false))
        }
        fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            let DataType::Map(entries, _) = args.return_field.data_type() else { return exec_err!("histogram's answer is a MAP") };
            let DataType::Struct(pair) = entries.data_type() else { return exec_err!("histogram's entries are pairs") };
            let key = pair[0].data_type().clone();
            if args.exprs.len() == 2 {
                let raw = crate::duck_aggs::literal_bins(&args, "histogram")?;
                return Ok(Box::new(Binned::new(&key, &raw, args.expr_fields[0].clone())?));
            }
            Ok(Box::new(Counted { key, field: args.expr_fields[0].clone(), counts: HashMap::new() }))
        }
        fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
            if args.input_fields.len() == 2 {
                // (the counts of the bins and of the values past them, as a list, which partial counts merge by)
                let counts = DataType::List(Arc::new(Field::new_list_field(DataType::UInt64, true)));
                return Ok(vec![Arc::new(Field::new(format!("{}[counts]", args.name), counts, true))]);
            }
            Ok(counted_fields(args.name, args.input_fields[0].data_type()))
        }
    }

    /// A count-by-value's state, its values and their counts as two lists (`Counted` merges them): the one state
    /// `histogram` and `entropy` keep.
    fn counted_fields(name: &str, key: &DataType) -> Vec<FieldRef> {
        let list = |t: &DataType| DataType::List(Arc::new(Field::new_list_field(t.clone(), true)));
        vec![
            Arc::new(Field::new(format!("{name}[keys]"), list(key), true)),
            Arc::new(Field::new(format!("{name}[counts]"), list(&DataType::UInt64), true)),
        ]
    }

    /// `histogram(x, bins)`'s accumulator, DuckDB's: each bin of the list counts the values above the bin before it and at or
    /// under it, the bins in order and with no repeats; the values past the last bin count under the greatest value of the type
    /// (`greatest`). A value that is NaN is in the first bin. Its state is the counts, so partial counts merge.
    #[derive(Debug)]
    struct Binned {
        key: DataType,
        field: FieldRef,
        bins: Vec<ScalarValue>,
        bin_keys: ArrayRef,
        greatest: ScalarValue,
        counts: Vec<u64>,
    }

    impl Binned {
        /// The bins over `raw` (the list's values as they are): cast to x's type, a fraction rounded to the nearest whole number
        /// half away from zero where that type is an integer (DuckDB's cast), sorted, without repeats. A NULL bin is 22004.
        fn new(key: &DataType, raw: &ArrayRef, field: FieldRef) -> Result<Self> {
            let whole = key.is_integer() && (raw.data_type().is_floating() || raw.data_type().is_decimal());
            let raw = match whole {
                true => {
                    let f = cast(raw, &DataType::Float64)?;
                    Arc::new(f.as_primitive::<Float64Type>().unary::<_, Float64Type>(f64::round)) as ArrayRef
                }
                false => raw.clone(),
            };
            let bins = crate::order_keys::zeroed(&cast(&raw, key)?);
            if bins.null_count() > 0 {
                return Err(refused("22004", "histogram's bin cannot be NULL"));
            }
            let mut sorted: Vec<ScalarValue> = (0..bins.len()).map(|i| ScalarValue::try_from_array(&bins, i)).collect::<Result<_>>()?;
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            sorted.dedup();
            let bin_keys = match sorted.is_empty() {
                true => new_empty_array(key),
                false => ScalarValue::iter_to_array(sorted.clone())?,
            };
            let counts = vec![0; sorted.len() + 1];
            Ok(Binned { key: key.clone(), field, bins: sorted, bin_keys, greatest: greatest(key)?, counts })
        }
    }

    /// The key of the values past the last bin: the greatest value of the type, which a DATE's and a TIMESTAMP's is their
    /// infinity (as DuckDB has it), and `largest`'s for the other types (`histogram_exact`'s).
    fn greatest(t: &DataType) -> Result<ScalarValue> {
        Ok(match t {
            DataType::Date32 => ScalarValue::Date32(Some(i32::MAX)),
            DataType::Timestamp(TimeUnit::Second, tz) => ScalarValue::TimestampSecond(Some(i64::MAX), tz.clone()),
            DataType::Timestamp(TimeUnit::Millisecond, tz) => ScalarValue::TimestampMillisecond(Some(i64::MAX), tz.clone()),
            DataType::Timestamp(TimeUnit::Microsecond, tz) => ScalarValue::TimestampMicrosecond(Some(i64::MAX), tz.clone()),
            DataType::Timestamp(TimeUnit::Nanosecond, tz) => ScalarValue::TimestampNanosecond(Some(i64::MAX), tz.clone()),
            _ => crate::duck_aggs::largest(t).map_err(|_| refused("42883", format!("histogram takes a whole number, a DOUBLE, a DATE, a TIMESTAMP or text, not {t}")))?,
        })
    }

    /// Whether `a`'s value at `i` is a NaN (a float's only; any other type's values are never).
    fn is_nan(a: &ArrayRef, i: usize) -> bool {
        match a.data_type() {
            DataType::Float64 => a.as_primitive::<Float64Type>().value(i).is_nan(),
            DataType::Float32 => a.as_primitive::<Float32Type>().value(i).is_nan(),
            _ => false,
        }
    }

    impl Accumulator for Binned {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
            // (a value and a bin compare by their keys: `1 month` is `30 days`, `-0.0` is `0.0`)
            let x = &crate::sql_order::order_key(&self.field, &values[0])?;
            let cmp = make_comparator(x, &crate::sql_order::order_key(&self.field, &self.bin_keys)?, SortOptions::default())?;
            let bins = self.bins.len();
            for i in (0..x.len()).filter(|&i| x.is_valid(i)) {
                // (the first bin that is at or over the value, found by halves; past them all, the values past the last bin)
                let (mut low, mut high) = (0, if is_nan(x, i) { 0 } else { bins });
                while low < high {
                    let mid = (low + high) / 2;
                    if cmp(i, mid) == std::cmp::Ordering::Greater { low = mid + 1 } else { high = mid }
                }
                self.counts[low] += 1;
            }
            Ok(())
        }
        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
            let lists = states[0].as_list::<i32>();
            for row in (0..lists.len()).filter(|&r| lists.is_valid(r)) {
                let counts = lists.value(row);
                for (c, n) in self.counts.iter_mut().zip(counts.as_primitive::<UInt64Type>().values().iter()) {
                    *c += *n;
                }
            }
            Ok(())
        }
        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            let items: Vec<ScalarValue> = self.counts.iter().map(|n| ScalarValue::UInt64(Some(*n))).collect();
            Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(&items, &DataType::UInt64))])
        }
        fn evaluate(&mut self) -> Result<ScalarValue> {
            if self.counts.iter().all(|c| *c == 0) {
                return ScalarValue::try_from(&DataType::Map(entries(&self.key), false));
            }
            let n = self.bins.len();
            let mut tally: Vec<(ScalarValue, u64)> = self.bins.iter().cloned().zip(self.counts.iter().copied()).collect();
            if self.counts[n] > 0 {
                tally.push((self.greatest.clone(), self.counts[n]));
            }
            let len = tally.len() as i32;
            let (keys, counts): (Vec<ScalarValue>, Vec<u64>) = tally.into_iter().unzip();
            let entries = entries(&self.key);
            let DataType::Struct(pair) = entries.data_type() else { return exec_err!("histogram's entries are pairs") };
            let columns: Vec<ArrayRef> = vec![ScalarValue::iter_to_array(keys)?, Arc::new(UInt64Array::from(counts))];
            let pairs = StructArray::try_new(pair.clone(), columns, None)?;
            let map = MapArray::try_new(entries.clone(), OffsetBuffer::new(vec![0, len].into()), pairs, None, false)?;
            Ok(ScalarValue::Map(Arc::new(map)))
        }
        fn size(&self) -> usize {
            size_of_val(self) + ScalarValue::size_of_vec(&self.bins) + self.bin_keys.get_array_memory_size() + self.counts.capacity() * size_of::<u64>()
        }
    }

    #[derive(Debug)]
    struct Counted {
        key: DataType,
        field: FieldRef,
        /// Each value's count, under its key (`sql_order::order_key`), with the first value seen of the key.
        counts: HashMap<ScalarValue, (ScalarValue, u64)>,
    }

    impl Counted {
        /// Each value of `values`, `times` of its place more; values that are one by their key (`1 month` and `30 days`, `-0.0`
        /// and `0.0`) are one.
        fn add(&mut self, values: &ArrayRef, times: impl Fn(usize) -> u64) -> Result<()> {
            let keys = crate::sql_order::order_key(&self.field, values)?;
            let same = Arc::ptr_eq(&keys, values); // (a key that is the value is not held twice)
            for i in (0..values.len()).filter(|&i| values.is_valid(i)) {
                let key = ScalarValue::try_from_array(&keys, i)?;
                let n = times(i);
                if let Some((_, count)) = self.counts.get_mut(&key) {
                    *count += n;
                } else {
                    let value = if same { key.clone() } else { ScalarValue::try_from_array(values, i)? };
                    self.counts.insert(key, (value, n));
                }
            }
            Ok(())
        }

        /// The values in order of their keys, and their counts.
        fn sorted(&self) -> (Vec<ScalarValue>, Vec<u64>) {
            let mut all: Vec<(&ScalarValue, &(ScalarValue, u64))> = self.counts.iter().collect();
            all.sort_by(|a, b| a.0.partial_cmp(b.0).unwrap_or(std::cmp::Ordering::Equal));
            all.into_iter().map(|(_, (v, n))| (v.clone(), *n)).unzip()
        }
    }

    impl Accumulator for Counted {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.add(&values[0], |_| 1) }
        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
            let (keys, counts) = (states[0].as_list::<i32>(), states[1].as_list::<i32>());
            for row in (0..keys.len()).filter(|&r| keys.is_valid(r)) {
                let n = counts.value(row);
                let n = n.as_primitive::<UInt64Type>();
                self.add(&keys.value(row), |i| n.value(i))?;
            }
            Ok(())
        }
        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            let (keys, counts) = self.sorted();
            let counts: Vec<ScalarValue> = counts.into_iter().map(|n| ScalarValue::UInt64(Some(n))).collect();
            Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(&keys, &self.key)), ScalarValue::List(ScalarValue::new_list_nullable(&counts, &DataType::UInt64))])
        }
        fn evaluate(&mut self) -> Result<ScalarValue> {
            let entries = entries(&self.key);
            if self.counts.is_empty() {
                return ScalarValue::try_from(&DataType::Map(entries, false));
            }
            let (keys, counts) = self.sorted();
            let DataType::Struct(pair) = entries.data_type() else { return exec_err!("histogram's entries are pairs") };
            let n = keys.len() as i32;
            let columns: Vec<ArrayRef> = vec![ScalarValue::iter_to_array(keys)?, Arc::new(UInt64Array::from(counts))];
            let pairs = StructArray::try_new(pair.clone(), columns, None)?;
            let map = MapArray::try_new(entries, OffsetBuffer::new(vec![0, n].into()), pairs, None, false)?;
            Ok(ScalarValue::Map(Arc::new(map)))
        }
        fn size(&self) -> usize { size_of::<Self>() + self.counts.iter().map(|(k, (v, _))| k.size() + v.size() + 8).sum::<usize>() }
    }

    /// Which of the moments DuckDB's `skewness(x)`, `kurtosis(x)` and `kurtosis_pop(x)` answer: the sample's skewness,
    /// and the sample's and the population's kurtosis.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(super) enum Which {
        Skewness,
        Kurtosis,
        KurtosisPop,
    }

    impl Which {
        fn name(self) -> &'static str {
            match self {
                Which::Skewness => "skewness",
                Which::Kurtosis => "kurtosis",
                Which::KurtosisPop => "kurtosis_pop",
            }
        }
    }

    /// DuckDB's `skewness(x)`, `kurtosis(x)` and `kurtosis_pop(x)`, as DuckDB 2.0 answers them
    /// (src/core_functions/aggregate/distributive/{skew,kurtosis}.cpp): a DOUBLE of any number, NULLs left out, and NULL
    /// where DuckDB's answer is NULL. The sums it keeps merge by adding.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Moments4 {
        which: Which,
        signature: Signature,
    }

    impl AggregateUDFImpl for Moments4 {
        fn name(&self) -> &str { self.which.name() }
        fn signature(&self) -> &Signature { &self.signature }
        fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
            let n = self.which.name();
            match types {
                [t] if t.is_numeric() || t.is_null() => Ok(vec![DataType::Float64]),
                [t] => plan_err!("{n}(x): x is a number, not {t}"),
                _ => plan_err!("{n} takes one value: {n}(x)"),
            }
        }
        fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Float64) }
        fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            Ok(Box::new(Moments { which: self.which, sums: Sums::default() }))
        }
        fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
            Ok(["n", "first", "sum", "sum_sqr", "sum_cub", "sum_four"]
                .iter()
                .map(|s| Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, s), DataType::Float64, false)))
                .collect())
        }
    }

    /// DuckDB's sums for a skewness or a kurtosis: the count, and the sums of the values, their squares, cubes and fourth
    /// powers (`n`, `sum`, `sum_sqr`, `sum_cub` and `sum_four` in DuckDB's source), here of the values past the first of them:
    /// a time in seconds since 1970 to the fourth power has no digit left for what tells two of them apart.
    #[derive(Debug, Default, Clone, Copy, PartialEq)]
    struct Sums {
        n: f64,
        first: f64,
        sum: f64,
        sum_sqr: f64,
        sum_cub: f64,
        sum_four: f64,
    }

    impl Sums {
        fn add(self, x: f64) -> Sums { self.merge(Sums { n: 1.0, first: x, ..Sums::default() }) }

        /// Both, `o`'s values told past this one's first as they are past its own.
        fn merge(self, o: Sums) -> Sums {
            if self.n == 0.0 {
                return o;
            }
            let (n, d) = (o.n, o.first - self.first);
            Sums {
                n: self.n + n,
                first: self.first,
                sum: self.sum + o.sum + n * d,
                sum_sqr: self.sum_sqr + o.sum_sqr + d * (2.0 * o.sum + n * d),
                sum_cub: self.sum_cub + o.sum_cub + d * (3.0 * o.sum_sqr + d * (3.0 * o.sum + n * d)),
                sum_four: self.sum_four + o.sum_four + d * (4.0 * o.sum_cub + d * (6.0 * o.sum_sqr + d * (4.0 * o.sum + n * d))),
            }
        }

        /// DuckDB's answer for `which`: None where DuckDB's is NULL (too few values, or no spread). An answer that isn't
        /// finite is the caller's error.
        fn answer(self, which: Which) -> Option<f64> {
            let Sums { n, sum, sum_sqr, sum_cub, sum_four, .. } = self;
            if n == 0.0 {
                return None;
            }
            let temp = 1.0 / n;
            // (the second central moment is `m2` times n: zero where every value is the same)
            let spread = sum_sqr - sum * sum * temp;
            match which {
                Which::Skewness => {
                    if n <= 2.0 {
                        return None;
                    }
                    let p = (temp * spread).powi(3);
                    if p < 0.0 {
                        return None;
                    }
                    let div = p.sqrt();
                    if div == 0.0 {
                        return None;
                    }
                    let temp1 = (n * (n - 1.0)).sqrt() / (n - 2.0);
                    Some(temp1 * temp * (sum_cub - 3.0 * sum_sqr * sum * temp + 2.0 * sum.powi(3) * temp * temp) / div)
                }
                Which::Kurtosis | Which::KurtosisPop => {
                    // (the sample's kurtosis needs four values; the population's answers from two, as DuckDB's does)
                    if which == Which::Kurtosis && n <= 3.0 {
                        return None;
                    }
                    if spread == 0.0 {
                        return None;
                    }
                    let m4 = temp * (sum_four - 4.0 * sum_cub * sum * temp + 6.0 * sum_sqr * sum * sum * temp * temp - 3.0 * sum.powi(4) * temp.powi(3));
                    let m2 = temp * spread;
                    if m2 <= 0.0 {
                        return None;
                    }
                    match which {
                        Which::Kurtosis => Some((n - 1.0) * ((n + 1.0) * m4 / (m2 * m2) - 3.0 * (n - 1.0)) / ((n - 2.0) * (n - 3.0))),
                        _ => Some(m4 / (m2 * m2) - 3.0),
                    }
                }
            }
        }
    }

    /// One group's sums, and the moment they answer.
    #[derive(Debug)]
    struct Moments {
        which: Which,
        sums: Sums,
    }

    impl Accumulator for Moments {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
            for x in values[0].as_primitive::<Float64Type>().iter().flatten() {
                self.sums = self.sums.add(x);
            }
            Ok(())
        }
        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
            let [n, first, sum, sum_sqr, sum_cub, sum_four] = [0, 1, 2, 3, 4, 5].map(|i| states[i].as_primitive::<Float64Type>());
            for r in 0..n.len() {
                let other = Sums { n: n.value(r), first: first.value(r), sum: sum.value(r), sum_sqr: sum_sqr.value(r), sum_cub: sum_cub.value(r), sum_four: sum_four.value(r) };
                self.sums = self.sums.merge(other);
            }
            Ok(())
        }
        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            let s = self.sums;
            Ok([s.n, s.first, s.sum, s.sum_sqr, s.sum_cub, s.sum_four].map(|v| ScalarValue::Float64(Some(v))).to_vec())
        }
        fn evaluate(&mut self) -> Result<ScalarValue> {
            let Some(answer) = self.sums.answer(self.which) else { return Ok(ScalarValue::Float64(None)) };
            if !answer.is_finite() {
                return Err(crate::codes::for_datafusion(crate::codes::coded("22003", format!("{} is out of range", self.which.name()))));
            }
            Ok(ScalarValue::Float64(Some(answer)))
        }
        fn size(&self) -> usize { size_of::<Self>() }
    }

    /// DuckDB's `entropy(x)`: the base-2 entropy of x's values, the sum of `(c/n) * log2(n/c)` over the distinct values,
    /// c each one's count and n the count of all, NULLs left out; 0 over no value. It keeps the counts `histogram` does.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Entropy(Signature);

    impl AggregateUDFImpl for Entropy {
        fn name(&self) -> &str { "entropy" }
        fn signature(&self) -> &Signature { &self.0 }
        fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Float64) }
        fn default_value(&self, _: &DataType) -> Result<ScalarValue> { Ok(ScalarValue::Float64(Some(0.0))) } // (what a join gives a row with no value)
        fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            let key = args.expr_fields.first().map_or(DataType::Null, |f| f.data_type().clone());
            let field = args.expr_fields.first().cloned().unwrap_or_else(|| Arc::new(Field::new("", DataType::Null, true)));
            Ok(Box::new(Bits(Counted { key, field, counts: HashMap::new() })))
        }
        fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> { Ok(counted_fields(args.name, args.input_fields[0].data_type())) }
    }

    /// Entropy's accumulator: the counts `Counted` keeps, read as the entropy of their values.
    #[derive(Debug)]
    struct Bits(Counted);

    impl Accumulator for Bits {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.0.update_batch(values) }
        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> { self.0.merge_batch(states) }
        fn state(&mut self) -> Result<Vec<ScalarValue>> { self.0.state() }
        fn evaluate(&mut self) -> Result<ScalarValue> {
            // (the values in order, so the sum is the same whatever order the groups were counted in)
            let (_, counts) = self.0.sorted();
            let total: u64 = counts.iter().sum();
            if total == 0 {
                return Ok(ScalarValue::Float64(Some(0.0)));
            }
            let n = total as f64;
            let bits = counts.iter().fold(0.0, |bits, &c| {
                let c = c as f64;
                bits + (c / n) * (n / c).log2()
            });
            Ok(ScalarValue::Float64(Some(bits)))
        }
        fn size(&self) -> usize { self.0.size() }
    }

    /// DuckDB's `struct_insert(s, b := 2)`, which `friendly` writes `struct_insert(s, 'b', 2)`: `s` with more fields.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct StructInsert(Signature);

    impl ScalarUDFImpl for StructInsert {
        fn name(&self) -> &str { "struct_insert" }
        fn signature(&self) -> &Signature { &self.0 }
        fn return_type(&self, _: &[DataType]) -> Result<DataType> { exec_err!("struct_insert's type is its fields'") }
        fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
            let Some(DataType::Struct(old)) = args.arg_fields.first().map(|f| f.data_type()) else {
                return plan_err!("struct_insert(s, name := value, …): s is a STRUCT");
            };
            if args.arg_fields.len() < 3 || args.arg_fields.len() % 2 == 0 {
                return plan_err!("struct_insert(s, name := value, …): each field a name and a value");
            }
            let mut fields: Vec<FieldRef> = old.iter().cloned().collect();
            for i in (1..args.arg_fields.len()).step_by(2) {
                let Some(Some(ScalarValue::Utf8(Some(n)) | ScalarValue::Utf8View(Some(n)) | ScalarValue::LargeUtf8(Some(n)))) = args.scalar_arguments.get(i) else {
                    return plan_err!("struct_insert(s, name := value, …): a field's name is written in the call");
                };
                fields.push(Arc::new(Field::new(n, args.arg_fields[i + 1].data_type().clone(), true)));
            }
            Ok(Arc::new(Field::new(self.name(), DataType::Struct(fields.into()), true)))
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            columnar::answered(args, |args| {
                let DataType::Struct(fields) = args.return_field.data_type() else { return exec_err!("struct_insert's answer is a STRUCT") };
                let arrays = args.args.iter().map(|a| a.to_array(args.number_rows)).collect::<Result<Vec<_>>>()?;
                let s = arrays[0].as_struct();
                let mut columns: Vec<ArrayRef> = s.columns().to_vec();
                columns.extend(arrays.iter().skip(2).step_by(2).cloned());
                let out: ArrayRef = Arc::new(StructArray::try_new(fields.clone(), columns, s.nulls().cloned())?);
                Ok(out)
            })
        }
    }

    /// DuckDB's `product(x)`: the values multiplied, a DOUBLE; NULL over none.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Product(Signature);

    impl AggregateUDFImpl for Product {
        fn name(&self) -> &str { "product" }
        fn signature(&self) -> &Signature { &self.0 }
        fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Float64) }
        fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> { Ok(Box::new(Multiplied(None))) }
        fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> { Ok(vec![Arc::new(Field::new(format!("{}[product]", args.name), DataType::Float64, true))]) }
    }

    #[derive(Debug)]
    struct Multiplied(Option<f64>);

    impl Multiplied {
        fn take(&mut self, values: &ArrayRef) -> Result<()> {
            let values = datafusion::arrow::compute::cast(values, &DataType::Float64)?;
            for v in values.as_primitive::<Float64Type>().iter().flatten() {
                self.0 = Some(self.0.unwrap_or(1.0) * v);
            }
            Ok(())
        }
    }

    impl Accumulator for Multiplied {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.take(&values[0]) }
        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> { self.take(&states[0]) }
        fn state(&mut self) -> Result<Vec<ScalarValue>> { Ok(vec![ScalarValue::Float64(self.0)]) }
        fn evaluate(&mut self) -> Result<ScalarValue> { Ok(ScalarValue::Float64(self.0)) }
        fn size(&self) -> usize { size_of::<Self>() }
    }

    /// `pondra_bit_not(x)`: `~x`, Postgres's and DuckDB's bitwise NOT, each bit of a whole number flipped, in its own type
    /// (DataFusion's SQL has no `~`: the front writes it as this call). Anything else is refused as Postgres refuses it.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct BitNot(Signature);

    impl ScalarUDFImpl for BitNot {
        fn name(&self) -> &str { "pondra_bit_not" }
        fn signature(&self) -> &Signature { &self.0 }
        fn return_type(&self, args: &[DataType]) -> Result<DataType> {
            match args {
                [t] if t.is_integer() => Ok(t.clone()),
                [t] if t.is_null() => Ok(DataType::Int64),
                [t] => Err(crate::codes::for_datafusion(crate::codes::coded("42883", format!("operator does not exist: ~ {}", crate::type_names::name(t))))),
                _ => plan_err!("~ takes one value"),
            }
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            columnar::answered(args, |args| {
                use datafusion::arrow::compute::kernels::bitwise::bitwise_not;
                use datafusion::arrow::datatypes::{Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type, UInt8Type};
                let [x] = &args.args[..] else { return exec_err!("~ takes one value") };
                let a = x.to_array(args.number_rows)?;
                let out: ArrayRef = match a.data_type() {
                    DataType::Int8 => Arc::new(bitwise_not(a.as_primitive::<Int8Type>())?),
                    DataType::Int16 => Arc::new(bitwise_not(a.as_primitive::<Int16Type>())?),
                    DataType::Int32 => Arc::new(bitwise_not(a.as_primitive::<Int32Type>())?),
                    DataType::Int64 => Arc::new(bitwise_not(a.as_primitive::<Int64Type>())?),
                    DataType::UInt8 => Arc::new(bitwise_not(a.as_primitive::<UInt8Type>())?),
                    DataType::UInt16 => Arc::new(bitwise_not(a.as_primitive::<UInt16Type>())?),
                    DataType::UInt32 => Arc::new(bitwise_not(a.as_primitive::<UInt32Type>())?),
                    DataType::UInt64 => Arc::new(bitwise_not(a.as_primitive::<UInt64Type>())?),
                    _ => Arc::new(Int64Array::new_null(a.len())), // (a NULL)
                };
                Ok(out)
            })
        }
    }

    /// `pondra_bit_xor(a, b)`: `a # b` (`xor(a, b)`, Spark's `a ^ b`), in the type DataFusion's own operator takes the two to.
    /// That operator isn't used: DataFusion writes `a ^ 3 ^ a` as 3 and `a ^ a` as 0, where a NULL is NULL.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct BitXor(Signature);

    impl ScalarUDFImpl for BitXor {
        fn name(&self) -> &str { "pondra_bit_xor" }
        fn signature(&self) -> &Signature { &self.0 }
        fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
            let [a, b] = args else { return plan_err!("# takes two values") };
            let (a, b) = BinaryTypeCoercer::new(a, &Operator::BitwiseXor, b).get_input_types()?;
            Ok(vec![a, b])
        }
        fn return_type(&self, args: &[DataType]) -> Result<DataType> { Ok(args[0].clone()) }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            columnar::answered(args, |args| {
                use datafusion::arrow::array::downcast_integer;
                use datafusion::arrow::compute::kernels::bitwise::bitwise_xor;
                let [a, b] = &args.args[..] else { return exec_err!("# takes two values") };
                let (a, b) = (a.to_array(args.number_rows)?, b.to_array(args.number_rows)?);
                macro_rules! xor {
                    ($t:ty) => { Arc::new(bitwise_xor(a.as_primitive::<$t>(), b.as_primitive::<$t>())?) as ArrayRef }
                }
                Ok(downcast_integer! {
                    a.data_type() => (xor),
                    t => new_null_array(t, a.len()), // (two NULLs)
                })
            })
        }
    }

    /// `pondra_like_pattern(p, '/')`: each row's LIKE pattern, written with the escape `/`, as one with backslash, LIKE's own
    /// (`friendly::backslash_pattern`): `x LIKE p ESCAPE '/'` where `p` isn't written out, a column's. '' turns escapes
    /// off; a pattern ending in its escape is refused, as Postgres refuses it (22025). NULL is NULL.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct LikePattern(Signature);

    impl ScalarUDFImpl for LikePattern {
        fn name(&self) -> &str { "pondra_like_pattern" }
        fn signature(&self) -> &Signature { &self.0 }
        fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            columnar::answered(args, |args| {
                let [p, ColumnarValue::Scalar(e)] = &args.args[..] else { return exec_err!("pondra_like_pattern takes a pattern and its escape, written out") };
                let esc = match e.cast_to(&DataType::Utf8)? {
                    ScalarValue::Utf8(Some(e)) => e.chars().next(),
                    _ => None,
                };
                let a = datafusion::arrow::compute::cast(&p.to_array(args.number_rows)?, &DataType::Utf8)?;
                let out: datafusion::arrow::array::StringArray = a
                    .as_string::<i32>()
                    .iter()
                    .map(|v| v.map(|s| crate::friendly::backslash_pattern(s, esc)).transpose())
                    .collect::<anyhow::Result<_>>()
                    .map_err(crate::codes::for_datafusion)?;
                let out: ArrayRef = Arc::new(out);
                Ok(out)
            })
        }
    }

    /// `len(x)`: a list's number of values, or a string's number of characters, as DuckDB has both.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Len(Signature);

    fn listed(t: &DataType) -> bool { matches!(t, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)) }

    impl ScalarUDFImpl for Len {
        fn name(&self) -> &str { "len" }
        fn signature(&self) -> &Signature { &self.0 }
        fn return_type(&self, args: &[DataType]) -> Result<DataType> {
            match args {
                [t] if listed(t) || matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8) || t.is_null() => Ok(DataType::Int64),
                [t] => plan_err!("len takes a list (its number of values) or text (its number of characters), not {t}"),
                _ => plan_err!("len takes one value"),
            }
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            columnar::answered(args, |args| {
                let [x] = &args.args[..] else { return exec_err!("len takes one value") };
                let (rows, a) = (args.number_rows, x.to_array(args.number_rows)?);
                let n = match a.data_type() {
                    DataType::Null => a,
                    t if listed(t) => length(&a)?,
                    _ => character_length().invoke_with_args(args)?.to_array(rows)?,
                };
                Ok(cast(&n, &DataType::Int64)?)
            })
        }
    }
}

mod divide {
    use datafusion::arrow::array::{new_null_array, ArrayRef, AsArray};
    use pondra_base::columnar;
    use datafusion::arrow::compute::{cast_with_options, concat, kernels::numeric::div, nullif, CastOptions};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::arrow::error::ArrowError;
    use datafusion::common::{exec_err, DataFusionError, Result, ScalarValue};
    use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
    use datafusion::logical_expr::{ColumnarValue, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
    use datafusion::physical_expr_common::datum::{apply, apply_cmp};

    pub(super) fn safe_divide() -> ScalarUDF { ScalarUDF::new_from_impl(SafeDivide(Signature::any(2, Volatility::Immutable))) }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct SafeDivide(Signature);

    /// What `a` and `b` are cast to before dividing: `/`'s own types, but two integers (or NULLs) as DOUBLEs.
    fn halves(a: &DataType, b: &DataType) -> Result<(DataType, DataType)> {
        let whole = |t: &DataType| t.is_integer() || t.is_null();
        let a = if whole(a) && whole(b) { &DataType::Float64 } else { a };
        BinaryTypeCoercer::new(a, &Operator::Divide, b).get_input_types()
    }

    impl ScalarUDFImpl for SafeDivide {
        fn name(&self) -> &str { "safe_divide" }
        fn signature(&self) -> &Signature { &self.0 }
        fn return_type(&self, args: &[DataType]) -> Result<DataType> {
            let [a, b] = args else { return exec_err!("safe_divide takes two values") };
            let (a, b) = halves(a, b)?;
            match crate::divide::quotient_type(&a, &b, false) {
                Some(t) => Ok(t), // (two DECIMALs: `/`'s places, `divide.rs`)
                None => BinaryTypeCoercer::new(&a, &Operator::Divide, &b).get_result_type(),
            }
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            let [a, b] = &args.args[..] else { return exec_err!("safe_divide takes two values") };
            let (to_a, to_b) = halves(&a.data_type(), &b.data_type())?;
            if crate::divide::quotient_type(&to_a, &to_b, false).is_some() {
                let (a, b) = (a.cast_to(&to_a, None)?, b.cast_to(&to_b, None)?);
                return crate::divide::divided(&a, &b, args.number_rows, args.return_field.data_type(), true); // (NULL for a zero divisor and for an overflow, row by row)
            }
            columnar::answered(args, |args| {
                let [a, b] = &args.args[..] else { return exec_err!("safe_divide takes two values") };
                let (to_a, to_b) = halves(&a.data_type(), &b.data_type())?;
                let (a, b) = (a.cast_to(&to_a, None)?, b.cast_to(&to_b, None)?);
                let to = args.return_field.data_type();
                // (`=`'s comparison, which takes -0.0 as 0 too, where arrow's kernels compare bits)
                let zero = apply_cmp(Operator::Eq, &b, &ColumnarValue::Scalar(ScalarValue::new_zero(&to_b)?))?;
                let b = match (b, zero) {
                    (ColumnarValue::Array(b), ColumnarValue::Array(zero)) => ColumnarValue::Array(nullif(&b, zero.as_boolean())?),
                    (ColumnarValue::Scalar(_), ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))) => ColumnarValue::Scalar(ScalarValue::try_from(&to_b)?),
                    (b, _) => b,
                };
                match apply(&a, &b, div) {
                    Ok(q) => q.cast_to(to, None)?.into_array(args.number_rows), // (the type `/` gives: no change)
                    Err(DataFusionError::ArrowError(e, _)) if matches!(*e, ArrowError::ArithmeticOverflow(_)) => by_row(&a, &b, args.number_rows, to),
                    Err(e) => Err(e),
                }
            })
        }
    }

    /// Each row's quotient on its own, NULL where it overflows: BigQuery's SAFE_ answers NULL for a row's error, where
    /// `/` fails the statement (11-06 audit L2: a NUMERIC whose quotient is past its precision failed every row).
    /// Taken only once the whole division has overflowed.
    fn by_row(a: &ColumnarValue, b: &ColumnarValue, rows: usize, to: &DataType) -> Result<ArrayRef> {
        let (a, b) = (a.to_array(rows)?, b.to_array(rows)?);
        let safe = CastOptions { safe: true, ..Default::default() };
        let parts = (0..a.len())
            .map(|i| match div(&a.slice(i, 1), &b.slice(i, 1)) {
                Ok(q) => Ok(cast_with_options(&q, to, &safe)?),
                Err(ArrowError::ArithmeticOverflow(_)) => Ok(new_null_array(to, 1)),
                Err(e) => Err(e.into()),
            })
            .collect::<Result<Vec<_>>>()?;
        let all = concat(&parts.iter().map(|p| p.as_ref()).collect::<Vec<_>>())?;
        Ok(all)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};

    /// Every function answers a batch of no rows whose arguments are each one value, as a scalar subquery's value is: a batch
    /// a join or a CASE left empty. An error is an answer; a panic ends the page's engine.
    #[test]
    fn no_function_panics_over_no_rows() {
        use datafusion::arrow::datatypes::{DataType, Field, Fields, IntervalMonthDayNano};
        use datafusion::common::{config::ConfigOptions, scalar::ScalarStructBuilder, ScalarValue};
        use datafusion::logical_expr::{type_coercion::functions::fields_with_udf, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs};
        use std::panic::{catch_unwind, AssertUnwindSafe};
        use std::sync::Arc;
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let entry = ScalarStructBuilder::new().with_scalar(Field::new("key", DataType::Utf8, false), ScalarValue::from("a")).with_scalar(Field::new("value", DataType::Int64, true), ScalarValue::from(1i64)).build().unwrap();
        let entries = entry.to_array().unwrap();
        let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        let map = datafusion::arrow::array::MapArray::new(field, datafusion::arrow::buffer::OffsetBuffer::from_lengths([1]), datafusion::arrow::array::AsArray::as_struct(&entries).clone(), None, false);
        let values = [
            ScalarValue::from("a"),
            ScalarValue::from(2i64),
            ScalarValue::from(1.5f64),
            ScalarValue::Decimal128(Some(150), 10, 2),
            ScalarValue::from(true),
            ScalarValue::Date32(Some(20_000)),
            ScalarValue::TimestampMicrosecond(Some(1_704_164_645_500_000), None),
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(1, 2, 3))),
            ScalarValue::Binary(Some(vec![1, 2])),
            ScalarValue::List(ScalarValue::new_list_nullable(&[ScalarValue::from(1i64), ScalarValue::Int64(None)], &DataType::Int64)),
            ScalarValue::try_from(DataType::Struct(Fields::from(vec![Field::new("p", DataType::Int64, true)]))).unwrap(),
            ScalarValue::Map(Arc::new(map)),
            ScalarValue::Null,
        ];
        let mut calls: Vec<Vec<&ScalarValue>> = vec![vec![]];
        for a in &values {
            calls.push(vec![a]);
            for b in &values {
                calls.extend([vec![a, b], vec![a, b, b], vec![a, b, &values[1]], vec![a, b, &values[0]]]);
            }
        }
        let (mut answered, mut panicked) = (0, std::collections::BTreeMap::new());
        for (name, f) in ctx.state().scalar_functions() {
            if name != f.name() || name.starts_with("pg_sleep") {
                continue;
            }
            for call in &calls {
                let fields: Vec<_> = call.iter().map(|v| Arc::new(Field::new("a", v.data_type(), true))).collect();
                let Ok(Ok(arg_fields)) = catch_unwind(AssertUnwindSafe(|| fields_with_udf(&fields, f.as_ref()))) else { continue };
                let Ok(args) = call.iter().zip(&arg_fields).map(|(v, f)| v.cast_to(f.data_type())).collect::<datafusion::common::Result<Vec<_>>>() else { continue };
                let given: Vec<_> = args.iter().map(Some).collect();
                let Ok(return_field) = f.return_field_from_args(ReturnFieldArgs { arg_fields: &arg_fields, scalar_arguments: &given }) else { continue };
                let args = args.iter().cloned().map(ColumnarValue::Scalar).collect();
                let given = ScalarFunctionArgs { args, arg_fields, number_rows: 0, return_field, config_options: Arc::new(ConfigOptions::default()) };
                match catch_unwind(AssertUnwindSafe(|| f.invoke_with_args(given))) {
                    Ok(_) => answered += 1,
                    Err(_) => { panicked.entry(name.clone()).or_insert_with(|| format!("{call:?}")); }
                }
            }
        }
        assert!(panicked.is_empty(), "{} functions panic over no rows: {panicked:#?}", panicked.len());
        assert!(answered > 5_000, "only {answered} calls were tried");
    }

    /// An unknown function's hint is `text::nearest`'s among the session's names, or none, and where it stood stays; a
    /// column named alone is hinted as a query writes it.
    #[test]
    fn an_unknown_name_is_hinted_as_meant_or_not_at_all() {
        use datafusion::common::{Column, Diagnostic, SchemaError, Span, Location};
        use datafusion::error::DataFusionError;
        let names = ["ln", "length", "now", "count", "cot"];
        let span = Some(Span::new(Location { line: 1, column: 8 }, Location { line: 1, column: 11 }));
        let unknown = |n: &str| DataFusionError::Plan(format!("Invalid function '{n}'.\nDid you mean 'x'?")).with_diagnostic(Diagnostic::new_error(format!("Invalid function '{n}'"), span));
        let said = |n: &str| hinted(unknown(n), names).to_string();
        assert!(said("len").ends_with("Invalid function 'len'.\nDid you mean 'length'?"), "{}", said("len"));
        assert!(said("nope").ends_with("Invalid function 'nope'."), "{}", said("nope"));
        assert_eq!(hinted(unknown("len"), names).diagnostic().and_then(|d| d.span), span, "where it stood");
        let field = |r: Option<&str>, n: &str| match r { Some(r) => Column::new(Some(datafusion::common::TableReference::bare(r)), n), None => Column::new_unqualified(n) };
        let missing = |r: &str, f: Column| DataFusionError::SchemaError(Box::new(SchemaError::FieldNotFound { field: Box::new(f), valid_fields: vec![field(Some(r), "id"), field(Some(r), "category")] }), Box::new(None));
        let plain = hinted(missing("s", field(None, "categry")), names).to_string();
        assert!(plain.contains("Did you mean 'category'?") && plain.contains("Valid fields are id, category."), "{plain}");
        let qualified = hinted(missing("s", field(Some("s"), "categry")), names).to_string();
        assert!(qualified.contains("s.category"), "named qualified, hinted so: {qualified}");
        for file in ["'foods.csv'", "ext:9f2c"] {
            let named = hinted(missing(file, field(None, "categry")), names).to_string();
            assert!(named.contains(file) && !named.contains("are id, category"), "a file's columns keep its name: {named}");
        }
    }

    /// An Arrow type's name in a cast is hinted with its one name, which CAST takes; any other type name is left as it was.
    #[test]
    fn an_arrow_type_name_is_hinted_as_cast_takes_it() {
        use datafusion::error::DataFusionError;
        let names = ["length"];
        let said = |t: &str| hinted(DataFusionError::NotImplemented(format!("Unsupported SQL type {t}")), names).to_string();
        assert!(said("Utf8").contains("type \"Utf8\" does not exist: write text"), "{}", said("Utf8"));
        assert!(said("Decimal128(10, 2)").contains("write numeric(10,2)"), "{}", said("Decimal128(10, 2)"));
        let plain = DataFusionError::NotImplemented("Unsupported SQL type foo".into()).to_string();
        assert_eq!(said("foo"), plain, "not an Arrow name: as it was");
    }

    fn said(sql: &str) -> Option<String> { try_said(sql).unwrap() }

    /// The call's text, or its refusal.
    fn try_said(sql: &str) -> Result<Option<String>> {
        let e = Parser::new(&GenericDialect {}).try_with_sql(sql).unwrap().parse_expr().unwrap();
        let Expr::Function(f) = &e else { panic!("{sql}") };
        let name = f.name.to_string().to_lowercase();
        let args: Vec<&Expr> = match &f.args {
            datafusion::sql::sqlparser::ast::FunctionArguments::List(l) => l.args.iter().filter_map(|a| match a {
                datafusion::sql::sqlparser::ast::FunctionArg::Unnamed(datafusion::sql::sqlparser::ast::FunctionArgExpr::Expr(e)) => Some(e),
                _ => None,
            }).collect(),
            _ => vec![],
        };
        call(&name, &args)
    }

    #[test]
    fn age_is_postgres_fields_apart() {
        let us = |s: &str| {
            let n: Vec<u32> = s.split(['-', ' ', ':']).map(|p| p.parse().unwrap()).collect();
            chrono::NaiveDate::from_ymd_opt(n[0] as i32, n[1], n[2]).unwrap().and_hms_opt(n[3], n[4], n[5]).unwrap().and_utc().timestamp_micros()
        };
        let age = |a: &str, b: &str| super::duck::between(us(a), us(b)).map(|i| (i.months, i.days, i.nanoseconds / 1_000_000_000));
        assert_eq!(age("2026-12-01 00:00:00", "2026-01-01 00:00:00"), Some((11, 0, 0)));
        assert_eq!(age("2026-12-01 10:00:00", "2026-01-15 12:00:00"), Some((10, 16, 22 * 3600))); // (January's 31 days borrowed)
        assert_eq!(age("2026-01-15 12:00:00", "2026-12-01 10:00:00"), Some((-10, -16, -22 * 3600)));
        assert_eq!(age("2024-03-01 00:00:00", "2024-02-29 00:00:00"), Some((0, 1, 0)));
        assert_eq!(age("2024-03-30 00:00:00", "2024-02-29 01:00:00"), Some((1, 0, 23 * 3600)));
    }

    #[test]
    fn a_regex_cuts_a_string_as_postgres_cuts_it() {
        let cut = |s: &str, p: &str| super::duck::pieces(&regex::Regex::new(p).unwrap(), s, false).join("|");
        assert_eq!(cut("a1b2c", "[0-9]"), "a|b|c");
        assert_eq!(cut("abc", ""), "a|b|c"); // (a match of nothing at either end cuts nothing)
        assert_eq!(cut("a, b,c", r",\s*"), "a|b|c");
        assert_eq!(cut("", ","), "");
        assert_eq!(cut(",a,", ","), "|a|");
        assert_eq!(cut("a  b", " *"), "a|b"); // (Postgres: no cut right after the match of two spaces)
    }

    #[test]
    fn a_regex_cuts_a_string_as_duckdb_cuts_it_after_a_match_too() {
        let cut = |s: &str, p: &str| super::duck::pieces(&regex::Regex::new(p).unwrap(), s, true).join("|");
        assert_eq!(cut("a  b", " *"), "a||b"); // (an empty match right after another match cuts)
        assert_eq!(cut("abc", ""), "a|b|c");
        assert_eq!(cut("abc", "x*"), "a|b|c");
        assert_eq!(cut(",a,", ","), "|a|");
        assert_eq!(cut("", ","), "");
        assert_eq!(cut("a1b22c", "[0-9]*"), "a||b||c"); // (DuckDB 2.0's, checked 12-06)
        assert_eq!(cut("aXXb", "X"), "a||b");
        assert_eq!(cut("a ", " *"), "a||");
        assert_eq!(cut(" ab ", r"\b"), " |a|b| ");
        assert_eq!(cut("ab cd", r"\b"), "a|b| |c|d|");
        assert_eq!(cut("abc", "$"), "abc|");
        assert_eq!(cut("éa", ""), "é|a");
    }

    #[test]
    fn a_text_is_cut_at_each_separator_or_into_characters() {
        let cut = |s, sep| {
            let mut pieces = Vec::new();
            super::duck::split_text(s, sep, |piece| pieces.push(piece.to_owned()));
            pieces
        };
        assert_eq!(cut(",a,", Some(",")), ["", "a", ""]);
        assert_eq!(cut("a,,b", Some(",")), ["a", "", "b"]);
        assert_eq!(cut("a, b", Some(", ")), ["a", "b"]); // (a separator of several characters cuts at each)
        assert_eq!(cut("a,b", Some("")), ["a", ",", "b"]);
        assert_eq!(cut("héllo", Some("")), ["h", "é", "l", "l", "o"]);
        assert_eq!(cut("", Some("")), [""]);
        assert_eq!(cut("", Some(",")), [""]);
        assert_eq!(cut("abc", None), ["abc"]); // (a NULL separator keeps the whole string)
    }

    #[test]
    fn date_format_is_mysqls_or_sparks() {
        assert_eq!(said("DATE_FORMAT(ts, '%Y-%m-%d %H:%i:%s %M %W')").unwrap(), "to_char(ts, '%Y-%m-%d %H:%M:%S %B %A')");
        assert_eq!(said("date_format(ts, 'yyyy-MM-dd HH:mm:ss.SSS')").unwrap(), "to_char(ts, '%Y-%m-%d %H:%M:%S.%3f')");
        assert_eq!(said("date_format(ts, 'dd MMM yyyy ''at'' h a')").unwrap(), "to_char(ts, '%d %b %Y at %-I %p')");
        assert_eq!(said("date_format(ts, '''Q''')").unwrap(), "CASE WHEN ts IS NULL THEN NULL ELSE 'Q' END"); // (Q is literal here, not a quarter)
        assert_eq!(said("date_format(ts, fmt)"), None); // (a column of formats is DataFusion's)
        let refusal = try_said("date_format(ts, 'G')").unwrap_err();
        assert!(crate::codes::of(&refusal) == "22023" && refusal.to_string().contains("pattern letter G"), "{refusal:#}");
        let refusal = try_said("DATE_FORMAT(ts, '%D %i')").unwrap_err();
        assert!(crate::codes::of(&refusal) == "22023" && refusal.to_string().contains("MySQL's %D"), "{refusal:#}");
        // (without MySQL's %i: a code the two read apart is refused, codes they share are DataFusion's as written)
        let refusal = try_said("date_format(ts, '%Y %M')").unwrap_err();
        assert!(crate::codes::of(&refusal) == "22023" && refusal.to_string().contains("%M is one thing"), "{refusal:#}");
        assert_eq!(said("date_format(ts, '%Y-%m-%d %H:%S')"), None);
    }

    #[test]
    fn sql_server_format_and_other_databases_names_are_refused() {
        // (FORMAT(value, pattern) is refused; Postgres's format, its pattern first, is not)
        let refusal = try_said("format(ts, 'yyyy')").unwrap_err();
        assert!(crate::codes::of(&refusal) == "0A000" && refusal.to_string().contains("FORMAT(value, 'yyyy') is SQL Server's"), "{refusal:#}");
        assert_eq!(said("format('%s', x)"), None);
        assert_eq!(said("format(E'%s\\n', 'x')"), None); // (Postgres's: its pattern an escaped string, or a column of them)
        assert_eq!(said("format(pattern, 'x')"), None);
        assert!(try_said("FORMAT(amount, 'N2')").is_err() && try_said("FORMAT(d, 'dd/MM/yyyy')").is_err());
        // (a name of OURS is refused by name, with what to write, whatever its arguments)
        let refusal = try_said("PARSE_JSON(p)").unwrap_err();
        assert!(crate::codes::of(&refusal) == "42883" && refusal.to_string().contains("PARSE_JSON is Snowflake's") && refusal.to_string().contains("payload->>'a'"), "{refusal:#}");
        let refusal = try_said("MONTHS_BETWEEN(a, b)").unwrap_err();
        assert!(crate::codes::of(&refusal) == "42883" && refusal.to_string().contains("date_diff('month', a, b)"), "{refusal:#}");
        assert_eq!(said("approx_percentile_cont(x, 0.5)"), None); // (Pondra's own name is not refused)
    }

    /// MySQL's mid is NULL when any argument is (12-06 audit M1): the lead WHEN tests each argument, not greatest's skip.
    #[test]
    fn mid_is_null_when_an_argument_is() {
        for sql in ["mid(s, NULL)", "mid(NULL, -3)", "mid('abc', 1, NULL)"] {
            assert!(said(sql).unwrap().starts_with("CASE WHEN ") && said(sql).unwrap().contains(" THEN NULL WHEN "), "{sql}");
        }
        assert_eq!(said("mid(s, 2)").unwrap().matches(" IS NULL").count(), 2);
        assert_eq!(said("mid(s, 2, 3)").unwrap().matches(" IS NULL").count(), 3);
    }

    #[test]
    fn duckdbs_list_functions_written_as_pondras() {
        assert_eq!(said("list_select(l, i)").unwrap(), "CASE WHEN (l) IS NULL THEN NULL ELSE array_transform(i, __i -> CASE WHEN __i BETWEEN 1 AND array_length(l) THEN array_element(l, __i) END) END");
        assert_eq!(said("array_slice('DuckDB', 0, -3)").unwrap(), "('DuckDB')[0:-3]");
        assert_eq!(said("list_slice(l, 1, 5, 2)").unwrap(), "(l)[1:5:2]");
        assert_eq!(said("list_where(l, m)").unwrap(), "CASE WHEN (l) IS NULL OR (m) IS NULL THEN NULL ELSE array_transform(array_filter(arrays_zip(l, m), __p -> __p['2']), __p -> __p['1']) END");
        assert_eq!(said("list_grade_up(l)").unwrap(), "array_transform(array_sort(arrays_zip(array_transform(l, __v -> __v IS NULL), l, range(1, array_length(l) + 1)), 'ASC'), __s -> __s['3'])");
        assert_eq!(said("grade_up(l, 'desc', 'nulls first')").unwrap(), "array_transform(array_sort(arrays_zip(array_transform(l, __v -> __v IS NULL), l, array_transform(range(1, array_length(l) + 1), __i -> -__i)), 'DESC'), __s -> -__s['3'])");
        assert_eq!(said("array_grade_up(l, 'ASC', 'NULLS FIRST')").unwrap(), "array_transform(array_sort(arrays_zip(array_transform(l, __v -> __v IS NOT NULL), l, range(1, array_length(l) + 1)), 'ASC'), __s -> __s['3'])");
        assert!(try_said("list_grade_up(l, d)").is_err(), "a direction is a literal");
        assert!(try_said("list_grade_up(l, 'SIDEWAYS')").is_err(), "a direction DuckDB doesn't take");
        assert_eq!(said("list_select_all(l, i)"), None); // (not a DuckDB name: left as it is)
    }

    #[test]
    fn other_databases_names_as_pondras() {
        assert_eq!(said("IFF(a > 1, a, 0)").unwrap(), "CASE WHEN a > 1 THEN a ELSE 0 END");
        assert_eq!(said("DECODE(c, 'US', 'America', 'UK', 'Britain', 'other')").unwrap(), "CASE WHEN c IS NOT DISTINCT FROM 'US' THEN 'America' WHEN c IS NOT DISTINCT FROM 'UK' THEN 'Britain' ELSE 'other' END");
        assert_eq!(said("DECODE(c, 1, 'one')").unwrap(), "CASE WHEN c IS NOT DISTINCT FROM 1 THEN 'one' END");
        assert_eq!(said("decode(b, 'hex')"), None); // (Pondra's own)
        assert_eq!(said("CHARINDEX('@', email)").unwrap(), "strpos(email, '@')");
        assert_eq!(said("GROUPING_ID(a, b)").unwrap(), "CAST(grouping(a, b) AS BIGINT)");
        assert_eq!(said("TRY_CONVERT(date, '2026-03-01')").unwrap(), "TRY_CAST('2026-03-01' AS date)");
        assert_eq!(said("DATEPART(weekday, d)").unwrap(), "CAST(date_part('dow', d) + 1 AS INT)");
        assert_eq!(said("DATEPART(month, d)").unwrap(), "CAST(date_part('month', d) AS INT)");
        assert_eq!(said("STR_TO_DATE('03/01/2026', '%m/%d/%Y')").unwrap(), "to_date('03/01/2026', '%m/%d/%Y')");
        assert_eq!(said("STR_TO_DATE(s, '%d.%m.%Y %H:%i:%s')").unwrap(), "to_timestamp(s, '%d.%m.%Y %H:%M:%S')");
        assert_eq!(said("UNIX_TIMESTAMP()").unwrap(), "CAST(floor(date_part('epoch', now())) AS BIGINT)");
        assert_eq!(said("DATE_TRUNC(d, MONTH)").unwrap(), "CAST(date_trunc('month', d) AS DATE)");
        assert_eq!(said("date_trunc('month', d)"), None); // (Pondra's own)
        assert_eq!(said("date_trunc(unit, d)"), None); // (a column of parts, and `d` a column)
        assert_eq!(said("datepart('month', d)"), None); // (Pondra's own)
        assert_eq!(said("FROM_UNIXTIME(n)"), None); // (Pondra's own)
        assert_eq!(said("TIMESTAMP_DIFF(a, b, HOUR)").unwrap(), "pondra_date_sub('hour', b, a)");
        assert_eq!(said("TIMESTAMP_DIFF(a, b, DAY)").unwrap(), "(pondra_date_sub('hour', b, a) / 24)");
        assert_eq!(said("DATETIME_DIFF(a, b, DAY)").unwrap(), "pondra_date_diff('day', b, a)");
        assert_eq!(said("DATETIME_DIFF(a, b, MONTH)").unwrap(), "pondra_date_diff('month', b, a)");
        assert_eq!(said("TIMESTAMP_DIFF(a, b, MONTH)"), None);
        assert_eq!(said("SAFE_DIVIDE(clicks, views)"), None); // (a function of its own, typed by its arguments: `register`)
        assert_eq!(said("DATEPART(week, d)").unwrap(), "CAST((CAST(date_part('doy', d) AS BIGINT) + CAST(date_part('dow', date_trunc('year', d)) AS BIGINT) + 6) / 7 AS INT)");
        assert_eq!(said("DATEPART(isowk, d)").unwrap(), "CAST(date_part('week', d) AS INT)");
        assert_eq!(said("DATEPART(ms, d)").unwrap(), "CAST(CAST(date_part('millisecond', d) AS BIGINT) % 1000 AS INT)");
        assert_eq!(said("TIMESTAMP_TRUNC(ts, WEEK)").unwrap(), "date_trunc('day', ts) - CAST(date_part('dow', ts) AS BIGINT) * INTERVAL '1 day'");
        assert_eq!(said("DATE_TRUNC(d, ISOWEEK)").unwrap(), "CAST(date_trunc('week', d) AS DATE)");
        assert_eq!(crate::codes::of(&try_said("DATE_FORMAT(d, '%u')").unwrap_err()), "22023");
        assert!(call("timestampdiff", &[&Expr::Identifier("hour".into()), &Expr::Identifier("a".into()), &Expr::Identifier("b".into())]).unwrap_err().to_string().contains("date_diff('hour', a, b)"));
    }

    /// `weighted_avg` and `wavg` are the one rewrite (`call`), so each says the same text.
    #[test]
    fn weighted_avg_and_wavg_are_one_rewrite() {
        let rewrite = "(sum(CASE WHEN x IS NOT NULL AND w IS NOT NULL THEN CAST(x AS DOUBLE) * CAST(w AS DOUBLE) END) / sum(CASE WHEN x IS NOT NULL AND w IS NOT NULL THEN CAST(w AS DOUBLE) END))";
        assert_eq!(said("weighted_avg(x, w)").unwrap(), rewrite);
        assert_eq!(said("wavg(x, w)").unwrap(), rewrite);
    }

    /// `NAMES` is every name an arm of `call` takes, and no other (an arm is a line `("name" | …, arity)` at the match's depth).
    #[test]
    fn every_name_call_takes_is_listed() {
        let src = include_str!("dialect_fns.rs");
        let start = src.find("pub fn call(name: &str").unwrap();
        let body = &src[start..start + src[start..].find("\n}\n").unwrap()];
        let arm = regex::Regex::new(r#"(?m)^        \(((?:"[a-z_0-9]+"\s*\|\s*)*"[a-z_0-9]+")\s*,"#).unwrap();
        let word = regex::Regex::new(r#""([a-z_0-9]+)""#).unwrap();
        let mut taken: Vec<&str> = arm.captures_iter(body).flat_map(|c| word.captures_iter(c.get(1).unwrap().as_str()).map(|w| w.get(1).unwrap().as_str()).collect::<Vec<_>>()).collect();
        taken.extend(UNITS.iter().map(|(_, name, _)| *name).filter(|n| !n.is_empty())); // (`to_days(n)`, of one arm's guard)
        taken.sort_unstable();
        taken.dedup();
        let mut listed = NAMES.to_vec();
        listed.sort_unstable();
        assert_eq!(taken, listed, "dialect_fns::NAMES and call's arms differ");
    }

    /// DuckDB's functions that are other functions' text: one call of each, written as Pondra's own names write it.
    #[test]
    fn duckdbs_names_written_as_pondras() {
        assert_eq!(said("sign(x)"), None, "sign is its own function, Postgres's (duck_math)");
        assert_eq!(said("strlen(s)").unwrap(), "CAST(octet_length(s) AS BIGINT)");
        assert_eq!(said("even(x)").unwrap(), "CASE WHEN CAST(x AS DOUBLE) >= 0 THEN ceil(CAST(x AS DOUBLE) / 2) * 2 ELSE floor(CAST(x AS DOUBLE) / 2) * 2 END");
        assert_eq!(said("prefix(s, 'a')").unwrap(), "starts_with(s, 'a')");
        assert_eq!(said("suffix(s, 'c')").unwrap(), "ends_with(s, 'c')");
        assert_eq!(said("unicode(s)").unwrap(), "CAST(CASE WHEN s = '' THEN -1 ELSE ascii(s) END AS INTEGER)");
        assert_eq!(said("ord(s)").unwrap(), "CAST(CASE WHEN s = '' THEN -1 ELSE ascii(s) END AS INTEGER)");
        assert_eq!(said("dayofmonth(d)").unwrap(), "CAST(date_part('day', d) AS BIGINT)");
        assert_eq!(said("weekofyear(d)").unwrap(), "CAST(date_part('week', d) AS BIGINT)");
        assert_eq!(said("yearweek(d)").unwrap(), "CAST(date_part('isoyear', d) * 100 + date_part('week', d) AS BIGINT)");
        assert_eq!(said("num_nulls(a, 1)").unwrap(), "(CAST((a) IS NULL AS INT) + CAST((1) IS NULL AS INT))");
        // (the moments are microseconds, TIMESTAMP(6), as DuckDB's; a literal NULL part is a NULL of the type DuckDB gives it)
        assert_eq!(said("current_localtimestamp()").unwrap(), "CAST(now() AS TIMESTAMP(6))");
        assert_eq!(said("getdate()").unwrap(), "CAST(now() AS TIMESTAMP(6))");
        assert_eq!(said("localtimestamp").unwrap(), "CAST(now() AS TIMESTAMP(6))");
        assert_eq!(said("current_timestamp(3)").unwrap(), "pondra_in_places(CAST(now() AS TIMESTAMP(6) WITH TIME ZONE), 3)");
        assert_eq!(said("localtimestamp(0)").unwrap(), "pondra_in_places(CAST(now() AS TIMESTAMP(6)), 0)", "rounded, not cut: 09.55 is 10");
        assert_eq!(said("current_time(0)").unwrap(), "pondra_in_places(current_time(), 0)");
        assert_eq!(said("localtime(2)").unwrap(), "pondra_in_places(current_time(), 2)");
        assert_eq!(said("current_timestamp(7)"), None); // (more digits than a TIMESTAMPTZ holds)
        assert_eq!(said("statement_timestamp()").unwrap(), "now()");
        // (each name of the clock's is one that makes an answer move, `app::moves`, where it stands as written: `t AT (…)`)
        #[cfg(feature = "lake")]
        for call in super::NAMES.iter().map(|n| format!("{n}()")).chain(["ago(d)".to_string()]) {
            if try_said(&call).ok().flatten().is_some_and(|s| s.contains("now()") || s.contains("current_")) {
                assert!(crate::app::moves(&call), "{call}");
            }
        }
        assert_eq!(said("age(d)").unwrap(), "age(CAST(current_date AS TIMESTAMP(6)), d)");
        assert_eq!(said("age(d, '2024-01-01')").unwrap(), "age(d, CAST('2024-01-01' AS TIMESTAMP(6)))");
        assert_eq!(said("make_timestamptz(n)").unwrap(), "CAST(to_timestamp_micros(n) AS TIMESTAMP(6) WITH TIME ZONE)");
        assert_eq!(said("aggregate(l, 0, (acc, x) -> acc + x)"), None); // (Spark's: left as written)
        assert_eq!(said("aggregate(l, 'max')").unwrap(), "array_max(l)");
        assert_eq!(said("date_part(NULL, d)").unwrap(), "CAST(NULL AS DOUBLE)");
        assert_eq!(said("date_trunc(NULL, d)").unwrap(), "CAST(NULL AS TIMESTAMP(6))");
        assert_eq!(said("date_diff(NULL, a, b)").unwrap(), "CAST(NULL AS BIGINT)");
        assert_eq!(said("date_part('year', d)"), None); // (Pondra's own)
        assert_eq!(said("to_days(3)").unwrap(), "(CAST(3 AS DOUBLE) * INTERVAL '1 day')");
        assert_eq!(said("to_centuries(2)").unwrap(), "(CAST(2 AS DOUBLE) * INTERVAL '100 years')");
        assert_eq!(said("geomean(x)").unwrap(), "exp(avg(ln(x)))");
        assert_eq!(said("geometric_mean(x)").unwrap(), "exp(avg(ln(x)))");
        assert_eq!(said("list_sort(l)").unwrap(), "array_sort(l, 'ASC', 'NULLS LAST')");
        assert_eq!(said("array_sort(l, 'DESC')").unwrap(), "array_sort(l, 'DESC', 'NULLS LAST')");
        assert_eq!(said("list_sort(l, 'ASC', 'NULLS FIRST')"), None); // (three arguments: left as written)
        assert_eq!(said("list_reverse_sort(l)").unwrap(), "array_sort(l, 'DESC', 'NULLS LAST')");
        assert_eq!(said("list_reverse_sort(l, 'NULLS FIRST')").unwrap(), "array_sort(l, 'DESC', 'NULLS FIRST')");
        assert_eq!(said("to_base64(b)").unwrap(), "encode(b, 'base64')");
        assert_eq!(said("base64(b)").unwrap(), "encode(b, 'base64')");
        assert_eq!(said("from_base64(s)").unwrap(), "decode(s, 'base64')");
        assert_eq!(said("monthname(d)").unwrap(), "to_char(d, '%B')");
        assert_eq!(said("date_part(['year', 'month'], d)").unwrap(), "named_struct('year', CAST(date_part('year', d) AS BIGINT), 'month', CAST(date_part('month', d) AS BIGINT))");
        assert_eq!(said("date_part('year', d)"), None); // (Pondra's own)
    }

    /// DuckDB's skewness, kurtosis, kurtosis_pop and entropy, as DuckDB 2.0 answers them.
    #[test]
    fn duckdbs_moments_and_entropy() {
        use super::duck::Which;
        use datafusion::arrow::array::{ArrayRef, Float64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::function::AccumulatorArgs;
        use std::sync::Arc;
        // (one accumulator of `udf`, over a column of `typ`, fed `values` once, and its answer: a DOUBLE or NULL)
        let answer = |udf: datafusion::logical_expr::AggregateUDF, typ: DataType, values: ArrayRef| -> Option<f64> {
            let column = Arc::new(Field::new("x", typ, true));
            let schema = Schema::empty();
            let args = AccumulatorArgs {
                return_field: Arc::new(Field::new("x", DataType::Float64, true)),
                schema: &schema,
                ignore_nulls: false,
                order_bys: &[],
                is_reversed: false,
                name: "x",
                is_distinct: false,
                exprs: &[],
                expr_fields: std::slice::from_ref(&column),
            };
            let mut acc = udf.accumulator(args).unwrap();
            acc.update_batch(&[values]).unwrap();
            match acc.evaluate().unwrap() {
                ScalarValue::Float64(v) => v,
                other => panic!("a DOUBLE, not {other:?}"),
            }
        };
        let floats = |xs: &[Option<f64>]| -> ArrayRef { Arc::new(Float64Array::from(xs.to_vec())) };
        let close = |got: Option<f64>, want: f64| got.is_some_and(|g| (g - want).abs() < 1e-9);
        let four = || floats(&[Some(1.0), Some(2.0), Some(4.0), Some(9.0)]);
        assert!(close(answer(super::duck::moments4(Which::Skewness), DataType::Float64, four()), 1.3309377322476703), "skewness");
        assert!(close(answer(super::duck::moments4(Which::Kurtosis), DataType::Float64, four()), 1.5000000000000033), "kurtosis");
        assert!(close(answer(super::duck::moments4(Which::KurtosisPop), DataType::Float64, four()), -0.9999999999999996), "kurtosis_pop");
        let with_null = floats(&[Some(1.0), None, Some(2.0), Some(4.0), Some(9.0)]);
        assert!(close(answer(super::duck::moments4(Which::Skewness), DataType::Float64, with_null), 1.3309377322476703), "NULLs are skipped");
        assert_eq!(answer(super::duck::moments4(Which::Skewness), DataType::Float64, floats(&[Some(1.0), Some(2.0)])), None, "skewness of two values");
        assert_eq!(answer(super::duck::moments4(Which::Kurtosis), DataType::Float64, floats(&[Some(1.0); 4])), None, "kurtosis of no spread");
        assert!(close(answer(super::duck::moments4(Which::KurtosisPop), DataType::Float64, floats(&[Some(1.0), Some(2.0)])), -2.0), "kurtosis_pop of two");
        assert!(close(answer(super::duck::entropy(), DataType::Float64, four()), 2.0), "entropy of four values");
        let letters: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), Some("a"), Some("b"), None]));
        assert!(close(answer(super::duck::entropy(), DataType::Utf8, letters), 0.9182958340544894), "entropy of text, NULL left out");
        let none: ArrayRef = Arc::new(StringArray::from(Vec::<Option<&str>>::new()));
        assert_eq!(answer(super::duck::entropy(), DataType::Utf8, none), Some(0.0), "entropy of no value");
        assert_eq!(said("xor(5, 3)").unwrap(), "((5) XOR (3))");
        assert_eq!(said("XOR(-5, 3)").unwrap(), "((-5) XOR (3))");
    }

    #[tokio::test]
    async fn epoch_ms_of_a_stamp_rounds_to_the_nearest_millisecond() {
        // (DuckDB rounds a stamp's microseconds to the nearest millisecond, a half away from zero: 0.5 ms is 1, -0.5 ms is -1,
        // -1.5 ms is -2; a stamp of 999999 microseconds is the next millisecond, not 999)
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        for (sql, want) in [
            ("SELECT epoch_ms(TIMESTAMP '1999-12-31 23:59:59.999999')", "946684800000"),
            ("SELECT epoch_ms(TIMESTAMP '1970-01-01 00:00:00.000500')", "1"),
            ("SELECT epoch_ms(TIMESTAMP '1970-01-01 00:00:00.000499')", "0"),
            ("SELECT epoch_ms(TIMESTAMP '1969-12-31 23:59:59.999500')", "-1"),
            ("SELECT epoch_ms(TIMESTAMP '1969-12-31 23:59:59.998500')", "-2"),
        ] {
            let batches = crate::engine::sql(&ctx, sql).await.unwrap().collect().await.unwrap();
            assert_eq!(datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap(), want, "{sql}");
        }
    }

    /// The first column's first value as text, over one engine's session.
    async fn first_text(sql: &str) -> String {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.unwrap().collect().await.unwrap();
        datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap()
    }

    /// DuckDB's `histogram(x, bins)`: a bin counts the values above the one before it and at or under it, the bins cast to x's
    /// type (1.5 is 2 for an INTEGER), sorted, repeats dropped; the values past the last bin count under the type's greatest
    /// value; a value that is NaN is in the first bin; no value at all is NULL.
    #[tokio::test]
    async fn histogram_counts_each_bin_and_the_values_past_them() {
        // (DuckDB 2.0: {1=2, 2=1, 5=2, 2147483647=1}; the VALUES' plain numbers are BIGINTs here)
        let ints = "FROM (VALUES (CAST(0 AS INTEGER)), (1), (2), (3), (5), (6)) t(x)";
        assert_eq!(first_text(&format!("SELECT map_keys(histogram(x, [1, 2, 5])) {ints}")).await, "[1, 2, 5, 9223372036854775807]");
        assert_eq!(first_text(&format!("SELECT map_values(histogram(x, [1, 2, 5])) {ints}")).await, "[2, 1, 2, 1]");
        // (DuckDB: {2=3, 5=2, 2147483647=1}: 1.5 is 2 for an INTEGER, and the repeat of 2 goes)
        assert_eq!(first_text(&format!("SELECT map_values(histogram(x, [1.5, 2, 5])) {ints}")).await, "[3, 2, 1]");
        // (DuckDB: {1=1, 2=1, 5=2, 2147483647=1}: the bins sorted, the repeat of 2 dropped)
        assert_eq!(first_text("SELECT map_values(histogram(x, [5, 2, 2, 1])) FROM (VALUES (1), (2), (3), (5), (6)) t(x)").await, "[1, 1, 2, 1]");
        // (DuckDB: {2020-01-02=2, 2020-01-05=0, infinity=1})
        let dates = "FROM (VALUES (DATE '2020-01-01'), (DATE '2020-01-09'), (DATE '2020-01-02')) t(x)";
        assert_eq!(first_text(&format!("SELECT map_values(histogram(x, [DATE '2020-01-02', DATE '2020-01-05'])) {dates}")).await, "[2, 0, 1]");
        // (DuckDB: {'1'=1, '2'=2, '5'=0, ''=1}: strings compare as text, and the greatest text is the empty one)
        let texts = "FROM (VALUES ('1'), ('10'), ('2'), ('abc')) t(x)";
        assert_eq!(first_text(&format!("SELECT map_values(histogram(x, ['1', '2', '5'])) {texts}")).await, "[1, 2, 0, 1]");
        // (DuckDB: {1=0, 2=0, 2147483647=1} for 3)
        assert_eq!(first_text("SELECT map_values(histogram(x, [1, 2])) FROM (VALUES (3)) t(x)").await, "[0, 0, 1]");
        assert_eq!(first_text("SELECT map_keys(histogram(x, [0, 2])) FROM (VALUES (0), (-1), (2)) t(x)").await, "[0, 2]");
        assert_eq!(first_text("SELECT map_values(histogram(x, [])) FROM (VALUES (1), (2)) t(x)").await, "[2]");
        let no_value = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let batches = crate::engine::sql(&no_value, "SELECT histogram(x, [1, 2]) FROM (SELECT 1 AS x WHERE false) t").await.unwrap().collect().await.unwrap();
        assert!(batches[0].column(0).is_null(0));
        let refusal = match crate::engine::sql(&no_value, "SELECT histogram(x, [1, NULL, 5]) FROM (VALUES (1)) t(x)").await {
            Err(e) => format!("{e:#}"),
            Ok(df) => df.collect().await.unwrap_err().to_string(),
        };
        assert!(refusal.contains("histogram's bin cannot be NULL"), "{refusal}");
    }

    #[tokio::test]
    async fn safe_divide_answers_in_the_type_its_arguments_say() {
        // (11-03 audit L8: a NUMERIC went through DOUBLE. Each row: what is divided, the type its answer must be, and
        // whether two integers' DOUBLE is meant; the answer's type and text are `/`'s, NULL where `b` is either zero;
        // once over literals, folded, and once over a table's columns; `/` with Pondra's analyzer, so a DECIMAL quotient
        // has `divide.rs`'s places)
        let state = datafusion::execution::SessionStateBuilder::new().with_default_features().with_analyzer_rules(crate::optimize::analyzer_rules()).build();
        let ctx = datafusion::prelude::SessionContext::new_with_state(state);
        register(&ctx);
        let rows = [
            ("7, 2", "Float64", true),
            ("CAST(7 AS SMALLINT), CAST(0 AS BIGINT)", "Float64", true),
            ("NULL, 2", "Float64", true),
            ("CAST(7 AS DECIMAL(10, 2)), 2", "Decimal128(", false),
            ("CAST(1 AS DECIMAL(10, 2)), CAST(3 AS DECIMAL(10, 2))", "Decimal128(", false),
            ("CAST(1 AS DECIMAL(10, 2)), CAST(0 AS DECIMAL(10, 2))", "Decimal128(", false),
            ("CAST(1.5 AS DOUBLE), CAST('-0.0' AS DOUBLE)", "Float64", false),
            ("CAST(1.5 AS DOUBLE), 3", "Float64", false),
        ];
        let answer = |sql: String| {
            let ctx = ctx.clone();
            async move {
                let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
                let column = batches[0].column(0).clone();
                let text = datafusion::arrow::util::display::ArrayFormatter::try_new(column.as_ref(), &Default::default()).unwrap().value(0).to_string();
                (column.data_type().to_string(), text)
            }
        };
        for (args, typed, whole) in rows {
            let divided = if whole { "CAST(a AS DOUBLE) / b" } else { "a / b" };
            for from in [format!("(SELECT {args}) AS t(a, b)"), format!("(VALUES ({args})) AS t(a, b)")] {
                let ours = answer(format!("SELECT safe_divide(a, b) AS r FROM {from}")).await;
                let theirs = answer(format!("SELECT CASE WHEN b = 0 THEN NULL ELSE {divided} END AS r FROM {from}")).await;
                assert_eq!(ours, theirs, "{args}");
                assert!(ours.0.starts_with(typed), "{args}: {}", ours.0);
            }
        }
        // (11-06 audit L2: a NUMERIC quotient past its precision is NULL for its row, as BigQuery's SAFE_ answers an
        // error, and the other rows keep theirs; `/` fails, and so did this, for every row)
        let big = "(VALUES (CAST(1e27 AS DECIMAL(38, 10)), CAST(0.001 AS DECIMAL(38, 10))), (CAST(5 AS DECIMAL(38, 10)), CAST(2 AS DECIMAL(38, 10))), (CAST(5 AS DECIMAL(38, 10)), CAST(0 AS DECIMAL(38, 10)))) AS t(a, b)";
        assert!(ctx.sql(&format!("SELECT a / b AS r FROM {big}")).await.unwrap().collect().await.is_err(), "`/` overflows");
        let batches = ctx.sql(&format!("SELECT safe_divide(a, b) AS r FROM {big}")).await.unwrap().collect().await.unwrap();
        let rows = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string();
        let r = batches[0].column(0);
        assert!(r.data_type().to_string().starts_with("Decimal128("), "{rows}");
        assert!(r.is_null(0) && !r.is_null(1) && r.is_null(2) && rows.contains("2.5"), "{rows}");
        let one = ctx.sql("SELECT safe_divide(CAST(1e27 AS DECIMAL(38, 10)), CAST(0.001 AS DECIMAL(38, 10))) AS r").await.unwrap().collect().await.unwrap();
        assert!(one[0].column(0).is_null(0), "a folded overflow is NULL too");
    }

    /// The first row's cut as a list of text, or None for a NULL list.
    async fn cuts(ctx: &datafusion::prelude::SessionContext, sql: &str) -> Option<Vec<String>> {
        use datafusion::arrow::array::{Array, AsArray};
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let c = batches[0].column(0);
        if c.is_null(0) {
            return None;
        }
        Some(c.as_list::<i32>().value(0).as_string::<i32>().iter().map(|s| s.unwrap().to_string()).collect())
    }

    #[tokio::test]
    async fn string_split_answers_as_duckdb_and_postgres_name_it() {
        // (DuckDB 2.0's string_split and string_split_regex, with their NULLs and empty pieces; Postgres's
        // regexp_split_to_array keeps its cuts and its NULL pattern)
        let ctx = datafusion::prelude::SessionContext::new();
        register(&ctx);
        let cases: Vec<(&str, Option<Vec<&str>>)> = vec![
            ("SELECT string_split(NULL, ',')", None),
            ("SELECT string_split(NULL, NULL)", None),
            ("SELECT string_split('abc', NULL)", Some(vec!["abc"])),
            ("SELECT string_split('a,b', '')", Some(vec!["a", ",", "b"])),
            ("SELECT str_split('héllo', '')", Some(vec!["h", "é", "l", "l", "o"])),
            ("SELECT string_split('', ',')", Some(vec![""])),
            ("SELECT string_split('', '')", Some(vec![""])),
            ("SELECT string_split(',a,', ',')", Some(vec!["", "a", ""])),
            ("SELECT string_split('a,,b', ',')", Some(vec!["a", "", "b"])),
            ("SELECT string_split_regex(NULL, NULL)", None),
            ("SELECT str_split_regex('abc', NULL)", Some(vec!["abc"])),
            ("SELECT string_split_regex('', NULL)", Some(vec![""])),
            ("SELECT string_split_regex('abc', '')", Some(vec!["a", "b", "c"])),
            ("SELECT string_split_regex('abc', 'x*')", Some(vec!["a", "b", "c"])),
            ("SELECT string_split_regex(',a,', ',')", Some(vec!["", "a", ""])),
            ("SELECT string_split_regex('', ',')", Some(vec![""])),
            ("SELECT string_split_regex('a  b', ' *')", Some(vec!["a", "", "b"])),
            ("SELECT regexp_split_to_array('a  b', ' *')", Some(vec!["a", "b"])),
            ("SELECT regexp_split_to_array(NULL, ',')", None),
            ("SELECT regexp_split_to_array('abc', NULL)", None),
        ];
        for (sql, want) in cases {
            let got = cuts(&ctx, sql).await;
            let got: Option<Vec<&str>> = got.as_ref().map(|v| v.iter().map(String::as_str).collect());
            assert_eq!(got, want, "{sql}");
        }
    }
}
