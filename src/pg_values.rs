//! A Postgres wire value as a request's parameter (`param`: the JSON a client sends `POST /sql`, which the door's Bind
//! hands the run, `pg::values_of`; a text the door writes values into gets each as `routines::written_in` writes it, `pg::bound`),
//! and the TIME and INTERVAL text Postgres prints (`pg::PgTime`, `pg::PgInterval`).
//! Pure, with no portal and no pgwire encoder, so the unit tests at the end run alone.

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Date32Type, IntervalMonthDayNanoType, IntervalUnit, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType};
use pgwire::api::Type;
use postgres_types::Kind;
use std::borrow::Cow;
use crate::type_names::VECTOR;
use crate::pg_bytea;
use crate::pg_text::{interval_text, time_text};

// A parameter comes as its bytes, text or binary as the client chose. Binary is first written as the
// text Postgres would have sent (`binary_text`); then `read` reads that text strictly and writes
// the literal, so nothing reaches the SQL unless it parsed as its type. Dates, times and intervals
// become the forms DataFusion reads (`DATE '…'`, `TIMESTAMPTZ '…Z'`, `INTERVAL '… months … days …
// microseconds'`), numbers bare (a negative one in brackets, so `5 -$1` stays a subtraction), floats
// `CAST('…' AS DOUBLE)`, and a string, or a type with no literal of its own, a text: a JSON string to the run, quoted in a
// text (`routines::written_in`).

/// Parameter `raw` (None: NULL) of type `t` as the value a client sends `POST /sql` for it (`routines::Request::params`),
/// so the run binds it as it binds that one, typed in the plan where it can (`routines::typed`): NULL `null`; a text
/// (`Read::Text`: a string type, JSON, a jsonb as jsonb writes it, an enum, a UUID, UNKNOWN's non-number, or any type with no literal of its own
/// here) a JSON string, which binds as the same
/// untyped `'…'` its literal is; an integer or a boolean JSON's own; an array the list of its values (`list`); any other its
/// literal as an expression, `{"sql": …}` (a float's CAST, `DATE '…'`, a
/// number bare). Read as text or, binary, by its type (`text_of`).
pub(crate) fn param(t: &Type, raw: Option<&[u8]>, binary: bool) -> anyhow::Result<serde_json::Value> {
    let Some(raw) = raw else { return Ok(serde_json::Value::Null) };
    match (t, t.kind()) {
        (&(Type::INT2 | Type::INT4 | Type::INT8 | Type::OID), _) => return Ok(integer(t, raw, binary)?.into()), // (from its bytes: pgbench binds one each run)
        (&Type::BOOL, _) => return Ok(boolean(raw, binary)?.into()),
        (_, Kind::Array(e)) => return list(e, raw, binary),
        _ => {}
    }
    let text = text_of(t, raw, binary)?;
    Ok(match read(t, &text)? {
        Read::Text(s) => serde_json::Value::String(s),
        Read::Sql(s) => serde_json::json!({"sql": s}),
    })
}

/// An integer parameter of type `t` (an int2, an int4, an int8 or an oid), refused as Postgres refuses one: a text that is no
/// integer (22P02), one past its type's range (22003), a binary value of another width (22P03).
fn integer(t: &Type, raw: &[u8], binary: bool) -> anyhow::Result<i64> {
    let (name, least, most, width) = match *t {
        Type::INT2 => ("smallint", i16::MIN.into(), i16::MAX.into(), 2),
        Type::INT4 => ("integer", i32::MIN.into(), i32::MAX.into(), 4),
        Type::OID => ("oid", 0, u32::MAX.into(), 4),
        _ => ("bigint", i64::MIN, i64::MAX, 8),
    };
    if binary {
        let negative = least < 0 && raw.first().is_some_and(|b| *b >= 0x80);
        return match raw.len() == width {
            true => Ok(raw.iter().fold(if negative { -1 } else { 0 }, |n, b| n << 8 | i64::from(*b))),
            false => Err(misshapen()),
        };
    }
    let within = |n: &i64| (least..=most).contains(n);
    if let Some(n) = std::str::from_utf8(raw).ok().and_then(|s| s.trim().parse().ok()).filter(within) {
        return Ok(n); // (nearly every one: no text is made of it)
    }
    let text = utf8(raw)?;
    let digits = text.trim().trim_start_matches(['+', '-']);
    Err(match !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        true => crate::codes::coded("22003", format!("value \"{text}\" is out of range for type {name}")),
        false => crate::codes::coded("22P02", format!("invalid input syntax for type {name}: \"{text}\"")),
    })
}

/// The refusal of a binary value of another width than its type's.
fn misshapen() -> anyhow::Error { crate::codes::coded("22P03", "incorrect binary data format in bind parameter") }

/// A boolean parameter: a byte, or one of Postgres's words for one in any case (`t`, `yes`, `on`, `1`, and any start of
/// `true`, `false`, `yes` and `no`).
fn boolean(raw: &[u8], binary: bool) -> anyhow::Result<bool> {
    if binary {
        return match raw {
            [b] => Ok(*b != 0),
            _ => Err(misshapen()),
        };
    }
    let text = utf8(raw)?;
    let word = text.trim().to_ascii_lowercase();
    let starts = |whole: &str| !word.is_empty() && whole.starts_with(&word);
    match word.as_str() {
        "1" | "on" => Ok(true),
        "0" | "of" | "off" => Ok(false),
        _ if starts("true") || starts("yes") => Ok(true),
        _ if starts("false") || starts("no") => Ok(false),
        _ => Err(crate::codes::coded("22P02", format!("invalid input syntax for type boolean: \"{text}\""))),
    }
}

/// An array parameter whose elements are of type `e` (`{1,2}`, or Postgres's binary form), as the list of its values, each
/// read as a parameter of its own type is (`param`). One with no value to say its type is cast to it (`CAST([] AS TEXT[])`).
/// Floats go as one text of numbers (an embedding's hundreds, for vector search: not a tree each), each quoted and the list
/// cast to their type, as a float alone is (`float_literal`): bare, they are decimals, and whole ones bigints.
fn list(e: &Type, raw: &[u8], binary: bool) -> anyhow::Result<serde_json::Value> {
    let (e, items) = elements(e, raw, binary)?;
    if items.iter().all(Option::is_none) {
        let nulls = vec!["NULL"; items.len()].join(", ");
        return Ok(serde_json::json!({"sql": named(&e).map_or(format!("[{nulls}]"), |name| format!("CAST([{nulls}] AS {name}[])"))}));
    }
    if matches!(e, Type::FLOAT4 | Type::FLOAT8) {
        let number = |x: &Option<Cow<[u8]>>| -> anyhow::Result<String> {
            let Some(x) = x else { return Ok("NULL".into()) };
            Ok(format!("'{}'", float(&text_of(&e, x, binary)?, &e)?.0))
        };
        let numbers = items.iter().map(number).collect::<anyhow::Result<Vec<_>>>()?.join(", ");
        return Ok(serde_json::json!({"sql": format!("CAST([{numbers}] AS {}[])", named(&e).unwrap_or("DOUBLE"))}));
    }
    items.iter().map(|x| param(&e, x.as_deref(), binary)).collect::<anyhow::Result<Vec<_>>>().map(Into::into)
}

/// An array parameter's elements, each its bytes (None: NULL), and their type: `e`, or what its binary form says they are,
/// which is never an array's own: read as one, an array in an array in an array … goes as deep as its sender likes, past the
/// stack's end.
fn elements<'a>(e: &Type, raw: &'a [u8], binary: bool) -> anyhow::Result<(Type, Vec<Option<Cow<'a, [u8]>>>)> {
    if binary {
        let (oid, items) = binary_items(raw)?;
        let of = Type::from_oid(oid).unwrap_or_else(|| e.clone());
        if matches!(of.kind(), Kind::Array(_)) {
            return Err(crate::codes::coded("42804", format!("binary data has array element type {oid} ({}) instead of expected {} ({})", of.name(), e.oid(), e.name())));
        }
        return Ok((of, items.into_iter().map(|x| x.map(Cow::from)).collect()));
    }
    let items = crate::casts::list_literal(&utf8(raw)?)?;
    Ok((e.clone(), items.into_iter().map(|x| x.map(|x| Cow::from(x.into_bytes()))).collect()))
}

/// An array parameter as the text Postgres writes it in (`{a,"b,c",NULL}`), each element read as its type is: what its column
/// reads in an INSERT's row (`rules::fit`), and what Postgres keeps of it in a text column. None for any other parameter, and
/// for an array whose elements have literals of their own (`read`), whose texts a column may read another way than a Bind does,
/// one with no value too: another row's of the type is a list (`list`).
pub(crate) fn list_text(t: &Type, raw: &[u8], binary: bool) -> anyhow::Result<Option<String>> {
    use serde_json::Value;
    let Kind::Array(e) = t.kind() else { return Ok(None) };
    if matches!(*e, Type::NUMERIC | Type::DATE | Type::TIME | Type::TIMESTAMP | Type::TIMESTAMPTZ | Type::INTERVAL | Type::BYTEA | Type::INET) {
        return Ok(None);
    }
    let (e, items) = elements(e, raw, binary)?;
    let mut texts: Vec<Option<String>> = Vec::with_capacity(items.len());
    for x in &items {
        texts.push(match x {
            None => None,
            Some(x) if matches!(e, Type::FLOAT4 | Type::FLOAT8) => Some(float(&text_of(&e, x, binary)?, &e)?.0),
            Some(x) => match param(&e, Some(&**x), binary)? {
                Value::String(s) => Some(s),
                Value::Number(n) => Some(n.to_string()),
                Value::Bool(b) => Some(if b { "t" } else { "f" }.to_string()),
                _ => return Ok(None),
            },
        });
    }
    let texts: ArrayRef = std::sync::Arc::new(StringArray::from(texts));
    Ok(Some(crate::casts::array_out(&texts)?))
}

/// A field of a binary COPY FROM, whose column is told as type `t`, as the text Postgres writes its value in, which the column
/// reads as it reads a text COPY's (`pg_copy::typed`): decoded as a Bind's value is. One of another size than its type's is
/// refused as Postgres refuses it, too short 08P01 and too long 22P03.
pub(crate) fn field_text(t: &Type, raw: &[u8]) -> anyhow::Result<String> {
    let misshapen = || crate::codes::coded("22P03", "incorrect binary data format");
    let size = match *t {
        Type::BOOL => 1,
        Type::INT2 => 2,
        Type::INT4 | Type::OID | Type::FLOAT4 | Type::DATE => 4,
        Type::INT8 | Type::FLOAT8 | Type::TIME | Type::TIMESTAMP | Type::TIMESTAMPTZ => 8,
        Type::UUID | Type::INTERVAL => 16,
        _ => raw.len(),
    };
    if raw.len() < size {
        return Err(crate::codes::coded("08P01", "insufficient data left in message"));
    }
    if raw.len() > size {
        return Err(misshapen());
    }
    let text = match (t, t.kind()) {
        (&(Type::INT2 | Type::INT4 | Type::INT8 | Type::OID), _) => integer(t, raw, true).map(|n| n.to_string()),
        (&Type::BOOL, _) => boolean(raw, true).map(|b| if b { "t" } else { "f" }.to_string()),
        // (with its exponent, so 1e300 isn't 301 digits; Rust writes the fewest that read back to it)
        (&Type::FLOAT4, _) => <[u8; 4]>::try_from(raw).map(|b| brief(f32::from_be_bytes(b))).map_err(|_| misshapen()),
        (&Type::FLOAT8, _) => <[u8; 8]>::try_from(raw).map(|b| brief(f64::from_be_bytes(b))).map_err(|_| misshapen()),
        // (a VECTOR's column is told as real[], and pgvector's clients send it as a `vector`, whose first two bytes, how many
        // numbers it has, are never both 0; an array's, the first half of how many dimensions it has, always are)
        (&Type::FLOAT4_ARRAY, _) if raw.get(..2).is_some_and(|n| n != [0, 0]) => vector_text(raw),
        // (no column holds more than 76 digits, so what comes after the 80th rounds none: a few bytes may say 16,383 of them)
        (&Type::NUMERIC, _) => numeric_text(raw, 80),
        (_, Kind::Array(e)) => array_text(e, raw),
        _ => binary_text(t, raw),
    };
    // (a Bind's words for a malformed value are about a parameter; an inet's and a numeric's are Postgres's own)
    text.map_err(|e| if crate::codes::of(&e) == "22P03" && e.to_string().contains("parameter") { misshapen() } else { e })
}

/// A binary COPY's array as Postgres writes it (`{1,2,NULL}`), each element read by the type the array says it is of, as a
/// Bind's is (`elements`), or else of `e`.
fn array_text(e: &Type, raw: &[u8]) -> anyhow::Result<String> {
    let (e, items) = elements(e, raw, true)?;
    let texts = items.iter().map(|x| x.as_deref().map(|x| field_text(&e, x)).transpose()).collect::<anyhow::Result<Vec<_>>>()?;
    let texts: ArrayRef = std::sync::Arc::new(StringArray::from(texts));
    Ok(crate::casts::array_out(&texts)?)
}

/// A float as the shortest text that reads back to it, with an exponent.
fn brief<F: std::fmt::LowerExp + Into<f64> + Copy>(x: F) -> String {
    let wide: f64 = x.into();
    match wide.is_infinite() {
        true if wide > 0.0 => "Infinity".into(),
        true => "-Infinity".into(),
        false => format!("{x:e}"),
    }
}

/// The elements of an array in Postgres's binary form, and their type's oid: its dimensions, whether it holds a NULL and
/// the oid (an int4 each), its length and lower bound, then each element's length (-1: NULL) and bytes, and nothing after
/// them. One of more than one dimension is refused, as its text is (`casts::list_literal`).
fn binary_items(raw: &[u8]) -> anyhow::Result<(u32, Vec<Option<&[u8]>>)> {
    fn word(raw: &mut &[u8]) -> Option<i32> {
        let (word, rest) = raw.split_first_chunk::<4>()?;
        *raw = rest;
        Some(i32::from_be_bytes(*word))
    }
    fn item<'a>(raw: &mut &'a [u8]) -> Option<Option<&'a [u8]>> {
        let len = word(raw)?;
        if len == -1 {
            return Some(None);
        }
        let (item, rest) = raw.split_at_checked(usize::try_from(len).ok()?)?;
        *raw = rest;
        Some(Some(item))
    }
    let malformed = || crate::codes::coded("22P03", "the binary value of an array parameter is malformed");
    let mut rest = raw;
    let (dims, _nulls, oid) = (word(&mut rest).ok_or_else(malformed)?, word(&mut rest).ok_or_else(malformed)?, word(&mut rest).ok_or_else(malformed)?);
    let count = match dims {
        0 => 0,
        1 => word(&mut rest).filter(|_| word(&mut rest).is_some()).ok_or_else(malformed)?, // (then its lower bound)
        _ => return Err(crate::codes::coded("0A000", "an array parameter of more than one dimension isn't supported yet: write it as ARRAY[ARRAY[…], ARRAY[…]]")),
    };
    let items = (0..count).map(|_| item(&mut rest)).collect::<Option<Vec<_>>>().filter(|_| rest.is_empty()).ok_or_else(malformed)?;
    Ok((oid as u32, items))
}

/// A type a parameter is read as, by its name in SQL as a cast says it: None for one read as a text, whatever its type.
fn named(t: &Type) -> Option<&'static str> {
    Some(match *t {
        Type::BOOL => "BOOLEAN",
        Type::INT2 => "SMALLINT",
        Type::INT4 => "INT",
        Type::INT8 => "BIGINT",
        Type::NUMERIC => "DECIMAL",
        Type::FLOAT4 => "REAL",
        Type::FLOAT8 => "DOUBLE",
        Type::DATE => "DATE",
        Type::TIME => "TIME",
        Type::TIMESTAMP => "TIMESTAMP",
        Type::TIMESTAMPTZ => "TIMESTAMPTZ",
        Type::INTERVAL => "INTERVAL",
        Type::BYTEA => "BYTEA",
        Type::INET => "INET",
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UUID | Type::JSON | Type::JSONB => "TEXT",
        _ => return None,
    })
}

/// The type of a list of `e`s (`INT4`: `INT4_ARRAY`), of the types a parameter is read as.
pub(crate) fn list_of(e: &Type) -> Option<Type> {
    Some(match *e {
        Type::BOOL => Type::BOOL_ARRAY,
        Type::INT2 => Type::INT2_ARRAY,
        Type::INT4 => Type::INT4_ARRAY,
        Type::INT8 => Type::INT8_ARRAY,
        Type::OID => Type::OID_ARRAY,
        Type::NUMERIC => Type::NUMERIC_ARRAY,
        Type::FLOAT4 => Type::FLOAT4_ARRAY,
        Type::FLOAT8 => Type::FLOAT8_ARRAY,
        Type::DATE => Type::DATE_ARRAY,
        Type::TIME => Type::TIME_ARRAY,
        Type::TIMESTAMP => Type::TIMESTAMP_ARRAY,
        Type::TIMESTAMPTZ => Type::TIMESTAMPTZ_ARRAY,
        Type::INTERVAL => Type::INTERVAL_ARRAY,
        Type::BYTEA => Type::BYTEA_ARRAY,
        Type::INET => Type::INET_ARRAY,
        Type::TEXT | Type::UNKNOWN => Type::TEXT_ARRAY,
        Type::VARCHAR => Type::VARCHAR_ARRAY,
        Type::UUID => Type::UUID_ARRAY,
        Type::JSON => Type::JSON_ARRAY,
        Type::JSONB => Type::JSONB_ARRAY,
        _ => return None,
    })
}

/// A value of type `t` to describe a statement with where a parameter of it stands, read as one sent is (`param`): so the
/// plan that says the columns' types is made of the same expressions as the run's. None (NULL) for a type read as a text,
/// whose text may be read further (`CAST($1 AS date)`).
pub(crate) fn sample(t: &Type) -> Option<&'static str> {
    Some(match *t {
        Type::INT2 | Type::INT4 | Type::INT8 | Type::NUMERIC | Type::FLOAT4 | Type::FLOAT8 => "1",
        Type::BOOL => "t",
        Type::DATE => "2000-01-01",
        Type::TIME => "00:00:00",
        Type::TIMESTAMP | Type::TIMESTAMPTZ => "2000-01-01 00:00:00",
        Type::INTERVAL => "1 day",
        Type::BYTEA => "",
        Type::INET => "0.0.0.0", // (its bytes are no text: an answer told as one couldn't be sent)
        _ if matches!(t.kind(), Kind::Array(_)) => "{}",
        _ => return None,
    })
}

/// `v`, an integer's, a whole numeric's or a NULL's value (`param`), cast to its type `t`, for where that type decides what is
/// worked out: `i + $1` is an int4 for an int4, and `$1 / 2` a numeric for a numeric, while a literal's digits alone are a
/// bigint. A list's numerics each so. Any other value says its type itself.
pub(crate) fn exact(t: &Type, v: serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    let v = match v {
        Value::Array(items) if *t == Type::NUMERIC_ARRAY => return items.into_iter().map(|x| if x.is_null() { x } else { exact(&Type::NUMERIC, x) }).collect(),
        v => v,
    };
    let sql = match (t, &v) {
        (_, Value::Null) => match t.kind() {
            Kind::Array(e) => named(e).map(|name| format!("CAST(NULL AS {name}[])")), // (`unnest` reads no bare NULL)
            _ => sample(t).and_then(|_| named(t)).map(|name| format!("CAST(NULL AS {name})")),
        },
        (&Type::INT2, Value::Number(n)) => Some(format!("CAST({n} AS SMALLINT)")),
        (&Type::INT4, Value::Number(n)) => Some(format!("CAST({n} AS INT)")),
        (&Type::NUMERIC, Value::Object(o)) => o.get("sql").and_then(Value::as_str).and_then(|n| {
            let digits = n.bytes().filter(u8::is_ascii_digit).count();
            (!n.contains('.') && digits <= 38).then(|| format!("CAST({n} AS DECIMAL({digits}, 0))"))
        }),
        _ => None,
    };
    sql.map_or(v, |sql| serde_json::json!({"sql": sql}))
}

/// Parameter `raw` of type `t` as the text it is read from: binary decoded by its type, text as it is.
fn text_of(t: &Type, raw: &[u8], binary: bool) -> anyhow::Result<String> {
    match binary {
        true => binary_text(t, raw),
        false => utf8(raw),
    }
}

fn utf8(raw: &[u8]) -> anyhow::Result<String> {
    crate::pg_bytea::utf8(raw).map_err(|e| crate::codes::coded(e.code, e.message))
}

/// A value read as its type (`read`): a text, whose literal is a quoted string, or a literal of its own.
enum Read {
    Text(String),
    Sql(String),
}

/// The value `text` of type `t` reads as: a text (quoted in its literal) or a literal of its own, as Postgres writes it.
/// A typed value that doesn't read as its type is refused by name; anything else is a text.
fn read(t: &Type, text: &str) -> anyhow::Result<Read> {
    let bad = |what: &str, code: &'static str| crate::codes::coded(code, format!("invalid input syntax for type {what}: \"{text}\""));
    Ok(match *t {
        Type::NUMERIC => Read::Sql(sql_number(text).ok_or_else(|| bad("numeric", "22P02"))?),
        Type::UNKNOWN => sql_number(text).map_or_else(|| Read::Text(text.to_string()), Read::Sql), // (a number bare, anything else a text)
        Type::BYTEA => Read::Sql(pg_bytea::sql(&pg_bytea::parse(text).map_err(|e| crate::codes::coded(e.code, e.message))?)),
        Type::DATE => Read::Sql(format!("DATE '{}'", date_of(text).ok_or_else(|| bad("date", "22007"))?.format("%Y-%m-%d"))),
        Type::TIME => Read::Sql(format!("TIME '{}'", time_of(text).ok_or_else(|| bad("time", "22007"))?.format("%H:%M:%S%.f"))),
        Type::TIMESTAMP => Read::Sql(format!("TIMESTAMP '{}'", timestamp_of(text).ok_or_else(|| bad("timestamp", "22007"))?.format("%Y-%m-%d %H:%M:%S%.f"))),
        Type::TIMESTAMPTZ => Read::Sql(format!("TIMESTAMPTZ '{}'", instant_of(text).ok_or_else(|| bad("timestamp with time zone", "22007"))?.format("%Y-%m-%dT%H:%M:%S%.fZ"))),
        Type::FLOAT4 | Type::FLOAT8 => Read::Sql(float_literal(text, t)?),
        Type::UUID => Read::Text(uuid::Uuid::parse_str(text).map_err(|_| bad("uuid", "22P02"))?.hyphenated().to_string()),
        // (as jsonb writes it, which a jsonb column holds and its string is read as (`pg_trace`); one that isn't JSON refused here)
        Type::JSONB => Read::Text(crate::pg_json_make::jsonb_text(text).map_err(anyhow::Error::from)?),
        // (read here, so a bad one is refused at its Bind in Postgres's words; sent on as the INET it is, typed where nothing beside it says)
        Type::INET => Read::Sql(format!("CAST('{}' AS INET)", crate::column_types::inet::text(&crate::column_types::inet::bytes(text)?))),
        Type::INTERVAL => {
            let (months, days, micros) = interval_of(text).ok_or_else(|| bad("interval", "22007"))?;
            Read::Sql(format!("INTERVAL '{months} months {days} days {micros} microseconds'"))
        }
        ref t if t.oid() == VECTOR => Read::Sql(vector_literal(text)?),
        _ => Read::Text(text.to_string()),
    })
}


/// A float as Postgres reads it (`2.5`, `-1e-3`, `NaN`, `inf`, `-Infinity`, any case), as a SQL literal
/// of Postgres's float type: `CAST('2.5' AS DOUBLE)`, or REAL for a float4. The number is quoted, so the
/// cast reads it as the float it is (a bare decimal would go through DECIMAL and round again). A value
/// past the type's range is refused (22003), as Postgres refuses it.
fn float_literal(text: &str, t: &Type) -> anyhow::Result<String> { float(text, t).map(|(shown, sql)| format!("CAST('{shown}' AS {sql})")) }

/// A float's digits as its literal has them (or `NaN`, `Infinity`, `-Infinity`), and its type's name (`float_literal`).
fn float(text: &str, t: &Type) -> anyhow::Result<(String, &'static str)> {
    let text = text.trim();
    let bad = || crate::codes::coded("22P02", format!("invalid input syntax for type {}: \"{text}\"", t.name()));
    let (sql, name, shown) = match *t {
        Type::FLOAT4 => ("REAL", "real", text.parse::<f32>().map_err(|_| bad())?.to_string()),
        _ => ("DOUBLE", "double precision", text.parse::<f64>().map_err(|_| bad())?.to_string()), // (Rust's text of the value: `inf`, `NaN`, or the digits)
    };
    let mantissa = text.split(['e', 'E']).next().unwrap_or_default();
    let named_infinity = text.trim_start_matches(['+', '-']).to_ascii_lowercase().starts_with("inf");
    let overflow = shown.contains("inf") && !named_infinity;
    let underflow = shown.bytes().all(|b| matches!(b, b'0' | b'.' | b'-')) && mantissa.bytes().any(|b| (b'1'..=b'9').contains(&b));
    if overflow || underflow {
        return Err(crate::codes::coded("22003", format!("\"{text}\" is out of range for type {name}")));
    }
    let shown = match shown.as_str() {
        "inf" => "Infinity".to_string(),
        "-inf" => "-Infinity".to_string(),
        _ => shown,
    };
    Ok((shown, sql))
}

/// A number as SQL reads it: plain digits and a point, the exponent worked out (`1.5E+3` is 1500),
/// a negative one in brackets. None for anything else (`NaN`, `1; DROP TABLE t`).
fn sql_number(text: &str) -> Option<String> {
    let (negative, body) = match text.strip_prefix('-') {
        Some(b) => (true, b),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(at) => (&body[..at], body[at + 1..].parse::<i64>().ok()?),
        None => (body, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{int}{frac}");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) || exponent.abs() > 4096 {
        return None;
    }
    let point = int.len() as i64 + exponent;
    let plain = if point <= 0 {
        format!("0.{}{digits}", "0".repeat((-point) as usize))
    } else if point as usize >= digits.len() {
        format!("{digits}{}", "0".repeat(point as usize - digits.len()))
    } else {
        format!("{}.{}", &digits[..point as usize], &digits[point as usize..])
    };
    let plain = match plain.trim_start_matches('0') {
        t if t.is_empty() || t.starts_with('.') => format!("0{t}"), // (0.5 keeps its digit, 000 is 0)
        t => t.to_string(),
    };
    Some(if negative { format!("(-{plain})") } else { plain })
}

// (each reads the form the drivers send first; any other as a string written into a column of that type is read (`written`):
// `20240105`, `2024-01-01 10:00`, `2026-01-31T10:11:12Z`, whose zone a type with none drops, pgjdbc's `2026-01-31 +00`)
fn date_of(text: &str) -> Option<chrono::NaiveDate> {
    chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").ok().or_else(|| written(text, DataType::Date32)?.as_primitive::<Date32Type>().value_as_date(0))
}

fn time_of(text: &str) -> Option<chrono::NaiveTime> {
    chrono::NaiveTime::parse_from_str(text, "%H:%M:%S%.f").ok().or_else(|| written(text, DataType::Time64(TimeUnit::Microsecond))?.as_primitive::<Time64MicrosecondType>().value_as_time(0))
}

/// A wall-clock time, with a space or a `T` between the date and the time (psycopg sends a space).
fn timestamp_of(text: &str) -> Option<chrono::NaiveDateTime> {
    wall_clock(text).or_else(|| written(text, DataType::Timestamp(TimeUnit::Microsecond, None))?.as_primitive::<TimestampMicrosecondType>().value_as_datetime(0))
}

fn wall_clock(text: &str) -> Option<chrono::NaiveDateTime> {
    ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"].iter().find_map(|f| chrono::NaiveDateTime::parse_from_str(text, f).ok())
}

/// `text` as a string written into a column of type `t` is read (`rules::fit::strict`): None where it is refused.
fn written(text: &str, t: DataType) -> Option<ArrayRef> {
    let one: ArrayRef = std::sync::Arc::new(StringArray::from(vec![text.trim()]));
    crate::rules::fit::strict(&one, &t).ok().filter(|v| v.is_valid(0))
}

/// An instant: with its zone (`+00:00`, `+01`, `Z`), or without one, in the session's (`set::clock`), as Postgres reads it.
fn instant_of(text: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(text)
        .ok()
        .or_else(|| ["%Y-%m-%d %H:%M:%S%.f%#z", "%Y-%m-%dT%H:%M:%S%.f%#z"].iter().find_map(|f| chrono::DateTime::parse_from_str(text, f).ok()))
        .map(|t| t.with_timezone(&chrono::Utc))
        .or_else(|| match crate::set::clock() {
            Some(zone) => chrono::DateTime::parse_from_rfc3339(&crate::zones::text_in(text, &zone)).ok().map(|t| t.with_timezone(&chrono::Utc)),
            None => wall_clock(text).map(|t| t.and_utc()),
        })
        .or_else(|| written(text, DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())))?.as_primitive::<TimestampMicrosecondType>().value_as_datetime(0).map(|t| t.and_utc())) // (a date alone, a zone by its name)
}

/// An interval as Postgres reads one, as months, days and microseconds: in the form it writes (`interval_words`), else as a
/// string written into an INTERVAL column is read (`P1D`, `1.5 months`).
fn interval_of(text: &str) -> Option<(i64, i64, i64)> {
    interval_words(text).or_else(|| {
        let v = written(text, DataType::Interval(IntervalUnit::MonthDayNano))?.as_primitive::<IntervalMonthDayNanoType>().value(0);
        Some((v.months.into(), v.days.into(), v.nanoseconds / 1000))
    })
}

/// An interval as Postgres writes it (`1 year 2 mons 3 days 04:05:06.000004`, `1 day 0:00:03`) or in
/// its unit words (`+1 day +3 second`): months, days and microseconds. None for anything else.
fn interval_words(text: &str) -> Option<(i64, i64, i64)> {
    let (mut months, mut days, mut micros) = (0i64, 0i64, 0i64);
    let mut words = text.split_whitespace().map(|w| w.trim_end_matches(','));
    while let Some(word) = words.next() {
        if word.contains(':') {
            micros = micros.checked_add(clock_micros(word)?)?;
            continue;
        }
        let n: i64 = word.parse().ok()?;
        let (m, d, us): (i64, i64, i64) = match words.next()?.to_ascii_lowercase().trim_end_matches('s') {
            "year" => (12, 0, 0),
            "mon" | "month" => (1, 0, 0),
            "week" => (0, 7, 0),
            "day" => (0, 1, 0),
            "hour" => (0, 0, 3_600_000_000),
            "min" | "minute" => (0, 0, 60_000_000),
            "sec" | "second" => (0, 0, 1_000_000),
            "microsecond" => (0, 0, 1),
            _ => return None,
        };
        months = months.checked_add(n.checked_mul(m)?)?;
        days = days.checked_add(n.checked_mul(d)?)?;
        micros = micros.checked_add(n.checked_mul(us)?)?;
    }
    Some((months, days, micros))
}

/// `[-]h:mm[:ss[.ffffff]]` as microseconds (a sign before it too).
fn clock_micros(word: &str) -> Option<i64> {
    let (negative, body) = match word.strip_prefix('-') {
        Some(b) => (true, b),
        None => (false, word.strip_prefix('+').unwrap_or(word)),
    };
    let mut parts = body.split(':');
    let hours: i64 = parts.next()?.parse().ok()?;
    let minutes: i64 = parts.next()?.parse().ok()?;
    let (seconds, fraction) = match parts.next() {
        None => (0, 0),
        Some(s) => {
            let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
            if frac.len() > 6 || !frac.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            (whole.parse::<i64>().ok()?, if frac.is_empty() { 0 } else { format!("{frac:0<6}").parse::<i64>().ok()? })
        }
    };
    if parts.next().is_some() {
        return None;
    }
    let total = ((hours * 60 + minutes) * 60 + seconds) * 1_000_000 + fraction;
    Some(if negative { -total } else { total })
}

/// A timestamp as Postgres writes it in ISO style: `2026-01-01 00:00:00`, `…12:34:56.5`, and `+00` after
/// an instant (always in UTC here).
pub(crate) fn stamp_text(at: chrono::NaiveDateTime, zoned: bool) -> String {
    let micros = at.time().signed_duration_since(chrono::NaiveTime::MIN).num_microseconds().unwrap_or(0);
    format!("{} {}{}", at.format("%Y-%m-%d"), time_text(micros), if zoned { "+00" } else { "" })
}

/// Postgres's binary NUMERIC as its decimal text: base-10000 digits from weight, a sign and the
/// display scale, each refused as Postgres refuses one it never writes. NaN and the infinities are refused by name, and
/// a number of more than `most` digits before its point (its weight says up to 131,072 of them in 10 bytes); those past
/// `most` after it are left out.
fn numeric_text(raw: &[u8], most: i64) -> anyhow::Result<String> {
    let bad = || crate::codes::coded("22P03", "the binary value of a numeric parameter is malformed");
    let word = |at: usize| -> anyhow::Result<i64> {
        let bytes: [u8; 2] = raw.get(at..at + 2).ok_or_else(bad)?.try_into().map_err(|_| bad())?;
        Ok(i16::from_be_bytes(bytes).into())
    };
    let (count, weight, sign, scale) = (word(0)?, word(2)?, word(4)? as u16, word(6)?);
    if count < 0 || raw.len() as i64 != 8 + 2 * count {
        return Err(bad());
    }
    let special = match sign {
        0xC000 => Some("NaN"),
        0xD000 => Some("Infinity"),
        0xF000 => Some("-Infinity"),
        _ => None,
    };
    if let Some(s) = special {
        return Err(crate::codes::coded("22P02", format!("invalid input syntax for type numeric: \"{s}\"")));
    }
    let nth = |k: i64| word(8 + 2 * k as usize).unwrap_or(0);
    let wrong = [("sign", !matches!(sign, 0 | 0x4000)), ("scale", !(0..=0x3FFF).contains(&scale)), ("digit", (0..count).any(|k| !(0..10_000).contains(&nth(k))))];
    if let Some((what, _)) = wrong.into_iter().find(|(_, wrong)| *wrong) {
        return Err(crate::codes::coded("22P03", format!("invalid {what} in external \"numeric\" value")));
    }
    let first = (0..count).find(|&k| nth(k) != 0).map_or(-1, |k| weight - k); // (its first digit's place, zeros before it passed over)
    if (first + 1) * 4 > most {
        return Err(crate::codes::coded("22003", "value overflows numeric format"));
    }
    let scale = scale.min(most);
    // the base-10000 digit whose place is 10000^e
    let digit = |e: i64| match weight - e {
        k if (0..count).contains(&k) => nth(k),
        _ => 0,
    };
    let mut int = String::new();
    for e in (0..=first).rev() {
        int.push_str(&format!("{:04}", digit(e)));
    }
    let int = match int.trim_start_matches('0') {
        "" => "0".to_string(),
        s => s.to_string(),
    };
    let mut frac = String::new();
    for e in (-((scale + 3) / 4)..0).rev() {
        frac.push_str(&format!("{:04}", digit(e)));
    }
    frac.truncate(scale as usize); // (its digits past its scale are none of it, as Postgres reads one)
    let mut text = int;
    if scale > 0 {
        text.push('.');
        text.push_str(&frac);
    }
    if sign == 0x4000 && text.bytes().any(|b| (b'1'..=b'9').contains(&b)) {
        text.insert(0, '-');
    }
    Ok(text)
}

/// Microseconds since midnight as a time; None past a day.
fn micros_time(us: i64) -> Option<chrono::NaiveTime> {
    if !(0..86_400_000_000).contains(&us) {
        return None;
    }
    chrono::NaiveTime::from_num_seconds_from_midnight_opt((us / 1_000_000) as u32, (us % 1_000_000 * 1000) as u32)
}

/// Postgres's own epoch for dates and times in binary: 2000-01-01.
fn pg_epoch() -> chrono::NaiveDate { chrono::NaiveDate::from_ymd_opt(2000, 1, 1).expect("2000-01-01 is a date") }

/// Parameter `raw` of type `t` in binary, written as the text Postgres would have sent.
fn binary_text(t: &Type, raw: &[u8]) -> anyhow::Result<String> {
    let short = || crate::codes::coded("22P03", format!("the binary value of a {} parameter has the wrong length", t.name()));
    let out_of_range = || crate::codes::coded("22008", format!("{} out of range", if *t == Type::TIMESTAMPTZ { "timestamp" } else { t.name() }));
    let eight = || -> anyhow::Result<i64> { Ok(i64::from_be_bytes(raw.try_into().map_err(|_| short())?)) };
    let four = || -> anyhow::Result<i64> { Ok(i32::from_be_bytes(raw.try_into().map_err(|_| short())?).into()) };
    Ok(match *t {
        // bytea's bytes as Postgres writes them, which the literal reads back
        Type::BYTEA => pg_bytea::text(raw),
        Type::NUMERIC => numeric_text(raw, 16_384)?, // (as many as Postgres keeps after the point)
        // a float's bits, read as the text Rust writes it (which reads back to the same value)
        Type::FLOAT8 => f64::from_bits(eight()? as u64).to_string(),
        Type::FLOAT4 => f32::from_bits(four()? as u32).to_string(),
        Type::DATE => pg_epoch().checked_add_signed(chrono::TimeDelta::days(four()?)).ok_or_else(out_of_range)?.format("%Y-%m-%d").to_string(),
        Type::TIME => micros_time(eight()?).ok_or_else(out_of_range)?.format("%H:%M:%S%.f").to_string(),
        Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            // microseconds since 2000-01-01; a zone-less one is the instant in UTC
            let us = eight()?;
            let at = pg_epoch().and_hms_opt(0, 0, 0).and_then(|t| t.checked_add_signed(chrono::TimeDelta::microseconds(us))).ok_or_else(out_of_range)?;
            match *t {
                Type::TIMESTAMP => at.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
                _ => at.and_utc().format("%Y-%m-%dT%H:%M:%S%.fZ").to_string(),
            }
        }
        Type::UUID => uuid::Uuid::from_slice(raw).map_err(|_| short())?.to_string(),
        // a JSONB's first byte is its version: 1, then the text
        Type::JSONB => match raw.split_first() {
            Some((&1, text)) => utf8(text)?,
            _ => return Err(crate::codes::coded("22P03", "the binary value of a jsonb parameter has no version 1 first")),
        },
        Type::JSON | Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => utf8(raw)?,
        // time (microseconds), days, months: Postgres's order
        Type::INTERVAL => {
            let b: [u8; 16] = raw.try_into().map_err(|_| short())?;
            let micros = i64::from_be_bytes(b[0..8].try_into().map_err(|_| short())?);
            let days = i32::from_be_bytes(b[8..12].try_into().map_err(|_| short())?);
            let months = i32::from_be_bytes(b[12..16].try_into().map_err(|_| short())?);
            interval_text(months.into(), days.into(), micros)
        }
        ref t if t.oid() == VECTOR => vector_text(raw)?,
        ref t if matches!(t.kind(), Kind::Enum(_)) => utf8(raw)?, // (its label)
        Type::INET => inet_text(raw)?,
        _ => return Err(crate::codes::coded("0A000", format!("a {} parameter in binary isn't taken: send it as text", t.name()))),
    })
}

/// pgvector's `vector` (`type_names::VECTOR`): a parameter's type when the client names it by its oid (`types`).
pub(crate) fn vector_type() -> Type { Type::new("vector".into(), VECTOR, Kind::Simple, "public".into()) }

/// A Parse's parameter types, as the client gave them, with pgvector's `vector` among them: pgwire knows Postgres's own
/// types by their oids, and none of an extension's, which pgvector's drivers send theirs with (`register_vector`).
pub(crate) fn types(given: &mut [Option<Type>], oids: &[u32]) {
    for (t, _) in given.iter_mut().zip(oids).filter(|(t, oid)| t.is_none() && **oid == VECTOR) {
        *t = Some(vector_type());
    }
}

/// A `vector` in pgvector's text form, `[1,2,3]`, as a list of reals, each the float4 pgvector keeps: `CAST([1, 2,
/// 0.10000000149011612] AS REAL[])` (a float4 written as the float8 it is exactly, so the cast gives it back). A list of
/// the wrong length for a VECTOR(n) column is refused where it is written (22000). Refused as pgvector refuses it: what
/// isn't a list of numbers (22P02), no element or more than 16000 (22000, 54000), NaN or an infinite one (22000).
fn vector_literal(text: &str) -> anyhow::Result<String> {
    let bad = || crate::codes::coded("22P02", format!("invalid input syntax for type vector: \"{text}\""));
    let items = crate::casts::list_literal(text).map_err(|_| bad())?;
    let floats = items.iter().map(|x| x.as_deref().and_then(|x| x.trim().parse::<f32>().ok()).ok_or_else(bad)).collect::<anyhow::Result<Vec<f32>>>()?;
    let refused = |code: &'static str, m: &str| Err(crate::codes::coded(code, m.to_string()));
    match floats.len() {
        0 => return refused("22000", "vector must have at least 1 dimension"),
        n if n > 16000 => return refused("54000", "vector cannot have more than 16000 dimensions"),
        _ => {}
    }
    if floats.iter().any(|x| x.is_nan()) {
        return refused("22000", "NaN not allowed in vector");
    }
    if floats.iter().any(|x| x.is_infinite()) {
        return refused("22000", "infinite value not allowed in vector");
    }
    Ok(format!("CAST([{}] AS REAL[])", floats.iter().map(|x| f64::from(*x).to_string()).collect::<Vec<_>>().join(", ")))
}

/// A `vector` in pgvector's binary form, as its text form: its dimensions (int16), an int16 kept 0, then each element, a
/// float4, all big-endian.
fn vector_text(raw: &[u8]) -> anyhow::Result<String> {
    let wrong = || crate::codes::coded("22P03", "the binary value of a vector parameter has the wrong length");
    let (head, rest) = raw.split_at_checked(4).ok_or_else(wrong)?;
    let (dim, unused) = (u16::from_be_bytes([head[0], head[1]]) as usize, u16::from_be_bytes([head[2], head[3]]));
    if unused != 0 {
        return Err(crate::codes::coded("22023", format!("expected unused to be 0, not {unused}")));
    }
    if rest.len() != dim * 4 {
        return Err(wrong());
    }
    let floats = rest.chunks_exact(4).map(|b| f32::from_be_bytes([b[0], b[1], b[2], b[3]]).to_string()); // (Rust's text of a float reads back to it)
    Ok(format!("[{}]", floats.collect::<Vec<_>>().join(",")))
}

/// Postgres's binary `inet`: its family (2 IPv4, 3 IPv6: `PGSQL_AF_INET`, `PGSQL_AF_INET6`), its mask's bits, whether it
/// is a cidr (0), its address's length in bytes, then the address.
const INET4: u8 = 2;
const INET6: u8 = 3;

/// An INET's bytes (`column_types::inet`: its family, then its address) in Postgres's binary form, a host's full mask.
pub(crate) fn inet_binary(stored: &[u8]) -> Vec<u8> {
    match crate::column_types::inet::address(stored) {
        std::net::IpAddr::V4(v4) => [&[INET4, 32, 0, 4][..], &v4.octets()].concat(),
        std::net::IpAddr::V6(v6) => [&[INET6, 128, 0, 16][..], &v6.octets()].concat(),
    }
}

/// An `inet` in Postgres's binary form, as its text form (`10.0.0.1`, `10.0.0.0/8`: what the INET then takes or refuses).
fn inet_text(raw: &[u8]) -> anyhow::Result<String> {
    let wrong = || crate::codes::coded("22P03", "invalid length in external \"inet\" value");
    let [family, bits, cidr, n, address @ ..] = raw else { return Err(wrong()) };
    let (ip, host): (std::net::IpAddr, u8) = match (*family, *n, address.len()) {
        (INET4, 4, 4) => (<[u8; 4]>::try_from(address).map_err(|_| wrong())?.into(), 32),
        (INET6, 16, 16) => (<[u8; 16]>::try_from(address).map_err(|_| wrong())?.into(), 128),
        (INET4 | INET6, ..) => return Err(wrong()),
        _ => return Err(crate::codes::coded("22P03", "invalid address family in external \"inet\" value")),
    };
    if *bits > host {
        return Err(crate::codes::coded("22P03", "invalid bits in external \"inet\" value"));
    }
    if *cidr != 0 {
        return Err(crate::codes::coded("0A000", format!("{ip}/{bits}: an INET holds one address, a host: write the host alone, as {ip}; a network comes with CIDR, later")));
    }
    Ok(if *bits == host { ip.to_string() } else { format!("{ip}/{bits}") })
}

/// `sql` with `$1`, `$2`… replaced by `values` (their literals, in order) where each stands outside its strings, quoted
/// names and comments (`text::numbered`), each replaced once: a value that contains `$1` stays as written. A `$n` with no
/// value is left as it is.
pub(crate) fn substitute(sql: &str, values: &[String]) -> String {
    let edits = crate::text::numbered(sql).into_iter().filter_map(|(r, n)| Some((r.start, r.end, values.get(n.checked_sub(1)?)?.clone()))).collect();
    crate::text::spliced(sql, edits).unwrap_or_else(|| sql.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    // (a parameter's value as its literal's text: a text quoted, a literal of its own as `read` wrote it; a text it goes into
    // gets it put and printed, `routines::written_in`)
    fn shown(v: &serde_json::Value) -> String {
        use serde_json::Value;
        match v {
            Value::Null => "NULL".into(),
            Value::String(s) => format!("'{}'", s.replace('\'', "''")),
            Value::Object(o) => o.get("sql").and_then(Value::as_str).unwrap_or("NULL").to_string(),
            v => v.to_string(), // (a boolean, a number: as written)
        }
    }

    fn lit(t: Type, text: &str) -> String { param(&t, Some(text.as_bytes()), false).map(|v| shown(&v)).unwrap_or_else(|e| format!("ERR {}: {e}", crate::codes::of(&e))) }

    fn bin(t: Type, raw: &[u8]) -> String { param(&t, Some(raw), true).map(|v| shown(&v)).unwrap_or_else(|e| format!("ERR {}: {e}", crate::codes::of(&e))) }

    #[test]
    fn numeric_is_a_bare_number_and_refuses_what_is_not_one() {
        assert_eq!(lit(Type::NUMERIC, "15.7563"), "15.7563");
        assert_eq!(lit(Type::NUMERIC, "-4.24"), "(-4.24)");
        assert_eq!(lit(Type::NUMERIC, "1.5E+3"), "1500");
        assert_eq!(lit(Type::NUMERIC, "1E-3"), "0.001");
        assert_eq!(lit(Type::NUMERIC, ".5"), "0.5");
        assert_eq!(lit(Type::NUMERIC, "000.50"), "0.50");
        assert_eq!(lit(Type::NUMERIC, "1; DROP TABLE t"), "ERR 22P02: invalid input syntax for type numeric: \"1; DROP TABLE t\"");
        assert!(lit(Type::NUMERIC, "NaN").starts_with("ERR 22P02"));
        assert!(lit(Type::NUMERIC, "Infinity").starts_with("ERR 22P02"));
        assert!(lit(Type::NUMERIC, "1.2.3").starts_with("ERR 22P02"));
    }

    #[test]
    fn a_binary_copys_field_is_its_values_text_or_refused_as_postgres_refuses_it() {
        let text = |t: Type, raw: &[u8]| field_text(&t, raw).unwrap_or_else(|e| format!("ERR {}: {e}", crate::codes::of(&e)));
        assert_eq!(text(Type::INT4, &(-7_i32).to_be_bytes()), "-7");
        assert_eq!(text(Type::BOOL, &[1]), "t");
        assert_eq!(text(Type::FLOAT8, &1e300_f64.to_be_bytes()), "1e300"); // (not its 301 digits)
        assert_eq!(text(Type::FLOAT4, &f32::NEG_INFINITY.to_be_bytes()), "-Infinity");
        assert_eq!(text(Type::JSONB, b"\x01{}"), "{}");
        assert_eq!(text(Type::BYTEA, &[0, 0xff]), "\\x00ff");
        // (an array: one dimension, a NULL in it, of int4s, two of them from the first; pgvector's own form of a VECTOR's numbers)
        let array: Vec<u8> = [1, 1, 23, 2, 1, 4, 9, -1].iter().flat_map(|n: &i32| n.to_be_bytes()).collect();
        assert_eq!(text(Type::INT4_ARRAY, &array), "{9,NULL}");
        assert_eq!(text(Type::FLOAT4_ARRAY, &[0, 2, 0, 0, 0x3f, 0xc0, 0, 0, 0xc0, 0, 0, 0]), "[1.5,-2]");
        assert_eq!(text(Type::INT4, &[0, 1]), "ERR 08P01: insufficient data left in message");
        for (t, raw) in [(Type::INT4, vec![0; 8]), (Type::NUMERIC, vec![0, 1]), (Type::JSONB, vec![2]), (Type::INT4_ARRAY, vec![0, 0])] {
            assert_eq!(text(t.clone(), &raw), "ERR 22P03: incorrect binary data format", "{t}");
        }
        assert_eq!(text(Type::TEXT, &[b'a', 0]), "ERR 22021: invalid byte sequence for encoding \"UTF8\": 0x00");
        let mood = Type::new("enum".into(), 70_000, Kind::Enum(vec![]), String::new());
        assert_eq!(text(mood, b"happy"), "happy");
        assert_eq!(text(Type::TIMESTAMPTZ, &(i64::MAX - 1).to_be_bytes()), "ERR 22008: timestamp out of range");
    }

    /// An array's binary form holds its elements and nothing more, none of them an array: one nested a million deep was read a
    /// level on the stack at a time, and the process went with it.
    #[test]
    fn a_binary_arrays_elements_are_all_it_holds_and_no_arrays() {
        let words = |ws: &[i32]| ws.iter().flat_map(|w| w.to_be_bytes()).collect::<Vec<u8>>();
        let mut deep = words(&[1, 0, 23, 1, 1, 4, 9]);
        for _ in 0..200 {
            deep = [words(&[1, 0, 1007, 1, 1, deep.len() as i32]), deep].concat();
        }
        let refused = "ERR 42804: binary data has array element type 1007 (_int4) instead of expected 23 (int4)";
        let copied = |raw: &[u8]| field_text(&Type::INT4_ARRAY, raw).unwrap_or_else(|e| format!("ERR {}: {e}", crate::codes::of(&e)));
        assert_eq!((bin(Type::INT4_ARRAY, &deep), copied(&deep)), (refused.to_string(), refused.to_string()));
        assert_eq!(copied(&words(&[0, 0, 23])), "{}");
        for wrong in [&[1, 0, 23, 1, 1, 4, 9, 0][..], &[0, 0, 23, 0], &[1, 0, 23, 1, 1, -2]] {
            assert_eq!(copied(&words(wrong)), "ERR 22P03: incorrect binary data format", "{wrong:?}");
            assert!(bin(Type::INT4_ARRAY, &words(wrong)).starts_with("ERR 22P03"), "{wrong:?}");
        }
    }

    /// A binary numeric says what Postgres writes or is refused in its words, and a few bytes of one make no long text: its
    /// weight says up to 131,072 digits before its point, its scale up to 16,383 after it.
    #[test]
    fn a_binary_numeric_is_one_postgres_writes() {
        let number = |head: [i32; 3], digits: &[i32]| [&[digits.len() as i32][..], &head, digits].concat().iter().flat_map(|w| (*w as u16).to_be_bytes()).collect::<Vec<u8>>();
        let copied = |raw: &[u8]| field_text(&Type::NUMERIC, raw).unwrap_or_else(|e| format!("ERR {}: {e}", crate::codes::of(&e)));
        for (raw, words) in [
            (number([0, 0, 0], &[10_000]), "invalid digit in external \"numeric\" value"),
            (number([0, 0, 0], &[-1]), "invalid digit in external \"numeric\" value"),
            (number([0, 1, 0], &[1]), "invalid sign in external \"numeric\" value"),
            (number([0, 0, -1], &[1]), "invalid scale in external \"numeric\" value"),
        ] {
            assert_eq!((copied(&raw), bin(Type::NUMERIC, &raw)), (format!("ERR 22P03: {words}"), format!("ERR 22P03: {words}")));
        }
        assert_eq!(copied(&number([0, 0, 1], &[1, 5678])), "1.5"); // (a digit past its scale is none of it)
        assert_eq!(copied(&number([32_767, 0, 1], &[0, 0])), "0.0");
        assert_eq!(copied(&number([19, 0, 0], &[1])).len(), 77);
        assert_eq!(copied(&number([32_767, 0, 0], &[1])), "ERR 22003: value overflows numeric format");
        assert_eq!(copied(&number([-32_768, 0, 16_383], &[1])).len(), 82);
        assert!(bin(Type::NUMERIC, &number([100, 0, 0], &[1])).starts_with("1000"), "a double holds one of 400 digits, near enough");
    }

    #[test]
    fn bytea_reads_both_of_postgres_forms() {
        assert_eq!(lit(Type::BYTEA, "\\xff0001"), "X'ff0001'");
        assert_eq!(lit(Type::BYTEA, "\\x"), "X''");
        assert_eq!(lit(Type::BYTEA, "\\xFF"), "X'ff'");
        // (no `\x`: the escape form, so the text's own bytes)
        assert_eq!(lit(Type::BYTEA, "ff00"), "X'66663030'");
        assert!(lit(Type::BYTEA, "\\x0").starts_with("ERR 22023"));
        assert!(lit(Type::BYTEA, "a\\b").starts_with("ERR 22P02"));
    }

    #[test]
    fn dates_and_times_as_psycopg_and_postgres_write_them() {
        assert_eq!(lit(Type::DATE, "2020-01-01"), "DATE '2020-01-01'");
        assert!(lit(Type::DATE, "2020-13-01").starts_with("ERR 22007"));
        assert_eq!(lit(Type::TIME, "12:34:56.789000"), "TIME '12:34:56.789'");
        assert_eq!(lit(Type::TIME, "12:34:56"), "TIME '12:34:56'");
        assert_eq!(lit(Type::TIMESTAMP, "2020-01-01 12:00:00"), "TIMESTAMP '2020-01-01 12:00:00'");
        assert_eq!(lit(Type::TIMESTAMP, "2020-01-01T12:00:00.5"), "TIMESTAMP '2020-01-01 12:00:00.500'");
        assert_eq!(lit(Type::TIMESTAMPTZ, "2020-01-01 12:00:00+00:00"), "TIMESTAMPTZ '2020-01-01T12:00:00Z'");
        assert_eq!(lit(Type::TIMESTAMPTZ, "2020-01-01 13:00:00+01"), "TIMESTAMPTZ '2020-01-01T12:00:00Z'");
        assert_eq!(lit(Type::TIMESTAMPTZ, "2020-01-01T12:00:00.123456Z"), "TIMESTAMPTZ '2020-01-01T12:00:00.123456Z'");
        assert_eq!(lit(Type::TIMESTAMPTZ, "2020-01-01 12:00:00"), "TIMESTAMPTZ '2020-01-01T12:00:00Z'");
    }

    #[test]
    fn an_inet_is_read_in_postgres_text_and_binary_forms_and_sent_in_its_binary_one() {
        assert_eq!(lit(Type::INET, "10.0.0.1/32"), "CAST('10.0.0.1' AS INET)");
        assert_eq!(lit(Type::INET, "2001:DB8::1"), "CAST('2001:db8::1' AS INET)");
        assert!(lit(Type::INET, "10.0.0.256").starts_with("ERR 22P02: invalid input syntax for type inet: \"10.0.0.256\""));
        assert!(lit(Type::INET, "10.0.0.0/8").starts_with("ERR 0A000"));
        assert_eq!(bin(Type::INET, &[2, 32, 0, 4, 10, 0, 0, 1]), "CAST('10.0.0.1' AS INET)");
        let v6 = [&[3, 128, 0, 16][..], &"2001:db8::1".parse::<std::net::Ipv6Addr>().unwrap().octets()].concat();
        assert_eq!(bin(Type::INET, &v6), "CAST('2001:db8::1' AS INET)");
        assert!(bin(Type::INET, &[2, 8, 0, 4, 10, 0, 0, 0]).starts_with("ERR 0A000"), "a network");
        assert!(bin(Type::INET, &[2, 32, 1, 4, 10, 0, 0, 1]).starts_with("ERR 0A000"), "a cidr");
        assert!(bin(Type::INET, &[2, 33, 0, 4, 10, 0, 0, 1]).starts_with("ERR 22P03"));
        assert!(bin(Type::INET, &[2, 32, 0, 16, 10, 0, 0, 1]).starts_with("ERR 22P03"));
        assert!(bin(Type::INET, &[9, 32, 0, 4, 10, 0, 0, 1]).starts_with("ERR 22P03: invalid address family"));
        assert!(bin(Type::INET, &[2, 32]).starts_with("ERR 22P03"));
        for given in ["10.0.0.1", "::1", "2001:db8::1", "1.2.3.4", "::ffff:1.2.3.4"] {
            let stored = crate::column_types::inet::bytes(given).unwrap();
            assert_eq!(inet_text(&inet_binary(&stored)).unwrap(), given, "sent and read back");
        }
        assert_eq!(inet_binary(&crate::column_types::inet::bytes("10.0.0.1").unwrap()), [2, 32, 0, 4, 10, 0, 0, 1]);
    }

    #[test]
    fn a_vector_is_read_in_pgvectors_text_and_binary_forms_and_refused_as_it_refuses() {
        let v = vector_type();
        assert_eq!(lit(v.clone(), "[1,2, 3]"), "CAST([1, 2, 3] AS REAL[])");
        assert_eq!(lit(v.clone(), "[0.1,-2.5e3]"), "CAST([0.10000000149011612, -2500] AS REAL[])"); // (the float4, exactly)
        let binary = |dim: u16, unused: u16, xs: &[f32]| [dim.to_be_bytes(), unused.to_be_bytes()].concat().into_iter().chain(xs.iter().flat_map(|x| x.to_be_bytes())).collect::<Vec<u8>>();
        assert_eq!(bin(v.clone(), &binary(3, 0, &[1.0, 0.1, -3.5])), "CAST([1, 0.10000000149011612, -3.5] AS REAL[])");
        assert!(bin(v.clone(), &binary(3, 0, &[1.0, 2.0])).starts_with("ERR 22P03"), "fewer elements than it says");
        assert!(bin(v.clone(), &binary(1, 7, &[1.0])).starts_with("ERR 22023: expected unused to be 0, not 7"));
        assert!(bin(v.clone(), &[0, 1]).starts_with("ERR 22P03"));
        assert!(bin(v.clone(), &binary(1, 0, &[f32::NAN])).starts_with("ERR 22000: NaN not allowed in vector"));
        assert!(lit(v.clone(), "[1,inf]").starts_with("ERR 22000: infinite value not allowed in vector"));
        assert!(lit(v.clone(), "[]").starts_with("ERR 22000: vector must have at least 1 dimension"));
        assert!(lit(v.clone(), &format!("[{}]", vec!["1"; 16001].join(","))).starts_with("ERR 54000"));
        for bad in ["[1,a]", "[1,NULL]", "1,2", "[1,2"] {
            assert!(lit(v.clone(), bad).starts_with("ERR 22P02: invalid input syntax for type vector"), "{bad}");
        }
        let mut given = vec![None, Some(Type::INT4), None];
        types(&mut given, &[VECTOR, 23, 0]);
        assert_eq!(given.iter().map(|t| t.as_ref().map(|t| t.oid())).collect::<Vec<_>>(), [Some(VECTOR), Some(23), None]);
    }

    #[test]
    fn uuids_and_text_are_quoted_and_checked() {
        assert_eq!(lit(Type::UUID, "12345678-1234-5678-1234-567812345678"), "'12345678-1234-5678-1234-567812345678'");
        assert!(lit(Type::UUID, "not a uuid").starts_with("ERR 22P02"));
        assert_eq!(lit(Type::JSON, "{\"a\": \"it's\"}"), "'{\"a\": \"it''s\"}'");
        assert_eq!(lit(Type::TEXT, "it's"), "'it''s'");
        assert_eq!(lit(Type::UNKNOWN, "5"), "5");
        assert_eq!(lit(Type::UNKNOWN, "-5"), "(-5)");
        assert_eq!(lit(Type::UNKNOWN, "NaN"), "'NaN'");
    }

    #[test]
    fn intervals_read_postgres_text_and_units() {
        assert_eq!(lit(Type::INTERVAL, "1 day 0:00:03.000004"), "INTERVAL '0 months 1 days 3000004 microseconds'");
        assert_eq!(lit(Type::INTERVAL, "1 year 2 mons 3 days 04:05:06.000004"), "INTERVAL '14 months 3 days 14706000004 microseconds'");
        assert_eq!(lit(Type::INTERVAL, "-1 day 23:59:56.999996"), "INTERVAL '0 months -1 days 86396999996 microseconds'");
        assert_eq!(lit(Type::INTERVAL, "+1 day +3 second +4 microsecond"), "INTERVAL '0 months 1 days 3000004 microseconds'");
        assert_eq!(lit(Type::INTERVAL, "00:00:00"), "INTERVAL '0 months 0 days 0 microseconds'");
        assert!(lit(Type::INTERVAL, "1 fortnight").starts_with("ERR 22007"));
    }

    #[test]
    fn binary_values_are_decoded_by_their_type() {
        assert_eq!(bin(Type::BYTEA, &[0xff, 0x00, 0x01]), "X'ff0001'");
        // 15.7563: two base-10000 digits (15, 7563), weight 0, positive, scale 4
        assert_eq!(bin(Type::NUMERIC, &[0, 2, 0, 0, 0, 0, 0, 4, 0, 15, 0x1d, 0x8b]), "15.7563");
        // -4.24 and 0.0001
        assert_eq!(bin(Type::NUMERIC, &[0, 2, 0, 0, 0x40, 0, 0, 2, 0, 4, 0x09, 0x60]), "(-4.24)");
        assert_eq!(bin(Type::NUMERIC, &[0, 1, 0xff, 0xff, 0, 0, 0, 4, 0, 1]), "0.0001");
        assert!(bin(Type::NUMERIC, &[0, 0, 0, 0, 0xc0, 0, 0, 0]).starts_with("ERR 22P02"));
        // 2020-01-01 is 7305 days after 2000-01-01
        assert_eq!(bin(Type::DATE, &7305i32.to_be_bytes()), "DATE '2020-01-01'");
        // 12:34:56.789, and 2020-01-01 12:00 as a timestamp (631195200 seconds after the epoch)
        assert_eq!(bin(Type::TIME, &45_296_789_000i64.to_be_bytes()), "TIME '12:34:56.789'");
        let noon = 631_195_200_000_000i64;
        assert_eq!(bin(Type::TIMESTAMP, &noon.to_be_bytes()), "TIMESTAMP '2020-01-01 12:00:00'");
        assert_eq!(bin(Type::TIMESTAMPTZ, &noon.to_be_bytes()), "TIMESTAMPTZ '2020-01-01T12:00:00Z'");
        assert!(bin(Type::DATE, &[0, 0]).starts_with("ERR 22P03"));
        assert_eq!(bin(Type::UUID, &[0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x56, 0x78]), "'12345678-1234-5678-1234-567812345678'");
        let mut jsonb = vec![1u8];
        jsonb.extend_from_slice(b"{}");
        assert_eq!(bin(Type::JSONB, &jsonb), "'{}'");
        assert!(bin(Type::JSONB, b"{}").starts_with("ERR 22P03"));
        let mut interval = 3_000_004i64.to_be_bytes().to_vec();
        interval.extend_from_slice(&1i32.to_be_bytes());
        interval.extend_from_slice(&0i32.to_be_bytes());
        assert_eq!(bin(Type::INTERVAL, &interval), "INTERVAL '0 months 1 days 3000004 microseconds'");
        assert_eq!(bin(Type::TEXT, b"abc"), "'abc'");
    }

    #[test]
    fn a_binary_type_without_a_decoder_is_refused_by_name_never_read_as_text() {
        let e = param(&Type::POINT, Some(&[10, 0, 0, 1]), true).unwrap_err();
        assert_eq!(crate::codes::of(&e), "0A000");
        assert!(e.to_string().contains("a point parameter in binary isn't taken: send it as text"));
        assert_eq!(param(&Type::POINT, Some(&b"(1,2)"[..]), false).unwrap(), "(1,2)");
        assert_eq!(param(&Type::TEXT, None, true).unwrap(), serde_json::Value::Null);
    }

    #[test]
    fn stamp_text_cuts_the_fraction_and_marks_a_zone_as_postgres_does() {
        let at = |s: &str| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f").unwrap();
        assert_eq!(stamp_text(at("2026-01-01 00:00:00"), false), "2026-01-01 00:00:00");
        assert_eq!(stamp_text(at("2026-01-07 13:05:09.5"), false), "2026-01-07 13:05:09.5");
        assert_eq!(stamp_text(at("2026-01-07 13:05:09.123456"), true), "2026-01-07 13:05:09.123456+00");
        assert_eq!(stamp_text(at("2026-01-01 00:00:00"), true), "2026-01-01 00:00:00+00");
    }

    #[test]
    fn floats_are_cast_from_quoted_text_as_rust_reads_them() {
        assert_eq!(lit(Type::FLOAT8, "2.5"), "CAST('2.5' AS DOUBLE)");
        assert_eq!(lit(Type::FLOAT8, "-2.5"), "CAST('-2.5' AS DOUBLE)");
        assert_eq!(lit(Type::FLOAT8, "1e-3"), "CAST('0.001' AS DOUBLE)");
        assert_eq!(lit(Type::FLOAT8, "0.0"), "CAST('0' AS DOUBLE)");
        assert_eq!(lit(Type::FLOAT8, "NaN"), "CAST('NaN' AS DOUBLE)");
        assert_eq!(lit(Type::FLOAT8, "Infinity"), "CAST('Infinity' AS DOUBLE)");
        assert_eq!(lit(Type::FLOAT8, "-inf"), "CAST('-Infinity' AS DOUBLE)");
        assert_eq!(lit(Type::FLOAT4, "0.1"), "CAST('0.1' AS REAL)");
        assert!(lit(Type::FLOAT8, "1e400").starts_with("ERR 22003"));
        assert!(lit(Type::FLOAT8, "1e-400").starts_with("ERR 22003"));
        assert!(lit(Type::FLOAT8, "2.5x").starts_with("ERR 22P02"));
        // a negative float after a minus stays a subtraction: the number is quoted
        assert_eq!(substitute("SELECT 5 - $1", &[lit(Type::FLOAT8, "-2.5")]), "SELECT 5 - CAST('-2.5' AS DOUBLE)");
        assert_eq!(bin(Type::FLOAT8, &(-2.5f64).to_be_bytes()), "CAST('-2.5' AS DOUBLE)");
        assert_eq!(bin(Type::FLOAT8, &f64::INFINITY.to_be_bytes()), "CAST('Infinity' AS DOUBLE)");
        assert_eq!(bin(Type::FLOAT8, &f64::NAN.to_be_bytes()), "CAST('NaN' AS DOUBLE)");
        assert_eq!(bin(Type::FLOAT4, &1.5f32.to_be_bytes()), "CAST('1.5' AS REAL)");
        assert_eq!(bin(Type::FLOAT4, &f32::NEG_INFINITY.to_be_bytes()), "CAST('-Infinity' AS REAL)");
    }

    #[test]
    fn an_integer_or_a_boolean_is_its_own_and_refused_in_postgres_words() {
        assert_eq!((lit(Type::INT2, "-7"), lit(Type::INT4, " 7 "), lit(Type::INT8, "+7"), lit(Type::OID, "4294967295")), ("-7".into(), "7".into(), "7".into(), "4294967295".into()));
        assert_eq!(lit(Type::INT2, "32768"), "ERR 22003: value \"32768\" is out of range for type smallint");
        assert_eq!(lit(Type::INT4, "-2147483649"), "ERR 22003: value \"-2147483649\" is out of range for type integer");
        assert_eq!(lit(Type::INT8, "9223372036854775808"), "ERR 22003: value \"9223372036854775808\" is out of range for type bigint");
        assert_eq!(lit(Type::INT4, "1.5"), "ERR 22P02: invalid input syntax for type integer: \"1.5\"");
        assert_eq!(lit(Type::INT4, ""), "ERR 22P02: invalid input syntax for type integer: \"\"");
        assert_eq!((bin(Type::INT2, &(-7i16).to_be_bytes()), bin(Type::INT4, &i32::MIN.to_be_bytes()), bin(Type::INT8, &i64::MAX.to_be_bytes())), ("-7".into(), i32::MIN.to_string(), i64::MAX.to_string()));
        assert_eq!(bin(Type::OID, &u32::MAX.to_be_bytes()), "4294967295", "an oid has no sign");
        // (an int4 sent where the statement has an int8, untyped: refused, never read as other digits)
        assert!(bin(Type::INT8, &7i32.to_be_bytes()).starts_with("ERR 22P03"));
        for (text, want) in [("t", "true"), ("TRUE", "true"), ("yes", "true"), ("on", "true"), ("1", "true"), ("f", "false"), ("n", "false"), ("off", "false"), ("0", "false")] {
            assert_eq!(lit(Type::BOOL, text), want, "{text}");
        }
        assert_eq!(lit(Type::BOOL, "2"), "ERR 22P02: invalid input syntax for type boolean: \"2\"");
        assert!(lit(Type::BOOL, "o").starts_with("ERR 22P02"), "on or off");
        assert_eq!((bin(Type::BOOL, &[1]), bin(Type::BOOL, &[0])), ("true".into(), "false".into()));
        assert!(bin(Type::BOOL, &[]).starts_with("ERR 22P03"));
    }

    /// An array of `items` (None: NULL) of the type `oid` in Postgres's binary form.
    fn array(oid: u32, items: &[Option<&[u8]>]) -> Vec<u8> {
        let dims = i32::from(!items.is_empty());
        let mut raw = [dims, i32::from(items.contains(&None)), oid as i32].map(i32::to_be_bytes).concat();
        if dims == 1 {
            raw.extend([items.len() as i32, 1].map(i32::to_be_bytes).concat());
        }
        for x in items {
            raw.extend(x.map_or(-1, |x| x.len() as i32).to_be_bytes());
            raw.extend(x.unwrap_or_default());
        }
        raw
    }

    #[test]
    fn an_array_of_any_type_is_the_list_of_its_values_in_both_forms() {
        assert_eq!(lit(Type::INT4_ARRAY, "{1,NULL,-3}"), "[1,null,-3]");
        assert_eq!(lit(Type::TEXT_ARRAY, "{a,\"b,c\",NULL,\"NULL\"}"), r#"["a","b,c",null,"NULL"]"#);
        assert_eq!(lit(Type::BOOL_ARRAY, "{t,f}"), "[true,false]");
        assert_eq!(lit(Type::NUMERIC_ARRAY, "{1.50}"), r#"[{"sql":"1.50"}]"#);
        assert_eq!(lit(Type::DATE_ARRAY, "{2026-01-31}"), r#"[{"sql":"DATE '2026-01-31'"}]"#);
        assert_eq!(lit(Type::UUID_ARRAY, "{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}"), r#"["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"]"#);
        assert!(lit(Type::INT4_ARRAY, "{1,x}").starts_with("ERR 22P02"), "each read as its type is");
        assert_eq!(bin(Type::INT4_ARRAY, &array(23, &[Some(&1i32.to_be_bytes()), None])), "[1,null]");
        assert_eq!(bin(Type::TEXT_ARRAY, &array(25, &[Some(b"a"), Some(b"it's")])), r#"["a","it's"]"#);
        assert_eq!(bin(Type::BOOL_ARRAY, &array(16, &[Some(&[1])])), "[true]");
        assert_eq!(bin(Type::DATE_ARRAY, &array(1082, &[Some(&7305i32.to_be_bytes())])), r#"[{"sql":"DATE '2020-01-01'"}]"#);
        assert_eq!(bin(Type::TIMESTAMPTZ_ARRAY, &array(1184, &[Some(&631_195_200_000_000i64.to_be_bytes())])), r#"[{"sql":"TIMESTAMPTZ '2020-01-01T12:00:00Z'"}]"#);
        // (the bytes say their own type: a varchar[]'s elements are a varchar's, whatever the array was declared)
        assert_eq!(bin(Type::TEXT_ARRAY, &array(1043, &[Some(b"a")])), r#"["a"]"#);
        // no value says the type: the cast does
        assert_eq!((lit(Type::TEXT_ARRAY, "{}"), bin(Type::INT4_ARRAY, &array(23, &[]))), ("CAST([] AS TEXT[])".into(), "CAST([] AS INT[])".into()));
        assert_eq!(lit(Type::DATE_ARRAY, "{NULL,NULL}"), "CAST([NULL, NULL] AS DATE[])");
        // floats: numbers in one text, floats whatever their digits
        assert_eq!(lit(Type::FLOAT8_ARRAY, "{1.5,-2,NULL,NaN,-Infinity}"), "CAST(['1.5', '-2', NULL, 'NaN', '-Infinity'] AS DOUBLE[])");
        assert_eq!(bin(Type::FLOAT4_ARRAY, &array(700, &[Some(&0.5f32.to_be_bytes()), Some(&f32::INFINITY.to_be_bytes())])), "CAST(['0.5', 'Infinity'] AS REAL[])");
        // what is no array of one dimension is refused
        assert!(lit(Type::INT4_ARRAY, "{{1},{2}}").starts_with("ERR 0A000"));
        assert!(bin(Type::INT4_ARRAY, &[2, 0, 23].map(i32::to_be_bytes).concat()).starts_with("ERR 0A000"));
        assert!(lit(Type::INT4_ARRAY, "1,2").starts_with("ERR 22P02"));
        let whole = array(23, &[Some(&1i32.to_be_bytes())]);
        for cut in [0, 4, 12, 20, 24, 27] {
            assert!(bin(Type::INT4_ARRAY, &whole[..cut]).starts_with("ERR 22P03"), "{cut} of its bytes");
        }
        let mut counts = whole;
        counts[12..16].copy_from_slice(&i32::MAX.to_be_bytes());
        assert!(bin(Type::INT4_ARRAY, &counts).starts_with("ERR 22P03"), "more elements than it has");
    }

    /// In an INSERT's row an array is the text Postgres writes it in, its elements read, and refused, as their type is; one
    /// whose elements have literals of their own stays a list.
    #[test]
    fn a_rows_array_is_its_text() {
        let text = |t: Type, raw: &str| list_text(&t, raw.as_bytes(), false).map_err(|e| crate::codes::of(&e).to_string());
        let said = |s: &str| -> Result<Option<String>, String> { Ok(Some(s.to_string())) };
        assert_eq!(text(Type::TEXT_ARRAY, r#"{a,"b,c", "d\"e\\f" ,NULL,"NULL",""}"#), said(r#"{a,"b,c","d\"e\\f",NULL,"NULL",""}"#));
        assert_eq!((text(Type::TEXT_ARRAY, "{}"), text(Type::INT4_ARRAY, "{NULL}")), (said("{}"), said("{NULL}")));
        assert_eq!((text(Type::INT4_ARRAY, "{+1, 2}"), text(Type::BOOL_ARRAY, "{yes,0}"), text(Type::FLOAT8_ARRAY, "{1.50,inf}")), (said("{1,2}"), said("{t,f}"), said("{1.5,Infinity}")));
        assert_eq!(list_text(&Type::INT4_ARRAY, &array(23, &[Some(&7i32.to_be_bytes()), None]), true).unwrap(), Some("{7,NULL}".to_string()));
        assert_eq!(text(Type::INT4_ARRAY, "{1,x}"), Err("22P02".to_string()));
        for (t, raw) in [(Type::DATE_ARRAY, "{2026-01-31}"), (Type::DATE_ARRAY, "{}"), (Type::NUMERIC_ARRAY, "{1.5}"), (Type::BYTEA_ARRAY, r#"{"\\\\xff"}"#), (Type::TEXT, "a"), (Type::INT4, "1")] {
            assert_eq!(text(t.clone(), raw), Ok(None), "{t}");
        }
    }

    /// A date's, a time's, a timestamp's and an interval's texts are read as a literal of the type is, past the forms the
    /// drivers write: a zone that the type has no place for is dropped, as Postgres drops it.
    #[tokio::test]
    async fn a_typed_text_is_read_as_its_types_literal_is() {
        for text in ["2026-01-31 +00", "2026-01-31 10:11:12", "2026-01-31T23:11:12-02:00", "20260131"] {
            assert_eq!(lit(Type::DATE, text), "DATE '2026-01-31'", "{text}");
        }
        for text in ["10:11:12+00", "10:11:12-05:30", "10:11:12Z"] {
            assert_eq!(lit(Type::TIME, text), "TIME '10:11:12'", "{text}");
        }
        assert_eq!(lit(Type::TIME, "10:11"), "TIME '10:11:00'");
        for text in ["2026-01-31T10:11:12Z", "2026-01-31 10:11:12+02", "2026-01-31 10:11:12 America/New_York"] {
            assert_eq!(lit(Type::TIMESTAMP, text), "TIMESTAMP '2026-01-31 10:11:12'", "{text}");
        }
        assert_eq!((lit(Type::TIMESTAMP, "2026-01-31 10:11"), lit(Type::TIMESTAMP, "2026-01-31")), ("TIMESTAMP '2026-01-31 10:11:00'".into(), "TIMESTAMP '2026-01-31 00:00:00'".into()));
        assert_eq!((lit(Type::TIMESTAMPTZ, "2026-01-31"), lit(Type::TIMESTAMPTZ, "2026-01-31 10:11+02")), ("TIMESTAMPTZ '2026-01-31T00:00:00Z'".into(), "TIMESTAMPTZ '2026-01-31T08:11:00Z'".into()));
        // (one with no zone is in the session's; one that names its own is that instant in any: Postgres 16)
        let there = |z: &str, text: &'static str| crate::set::in_zone(Some(z.to_string()), async move { lit(Type::TIMESTAMPTZ, text) });
        assert_eq!(there("Asia/Karachi", "2024-03-01 00:00:00").await, "TIMESTAMPTZ '2024-02-29T19:00:00Z'");
        assert_eq!(there("Asia/Karachi", "2024-03-01").await, "TIMESTAMPTZ '2024-02-29T19:00:00Z'");
        assert_eq!(there("Asia/Karachi", "2024-03-01 00:00:00+00").await, "TIMESTAMPTZ '2024-03-01T00:00:00Z'");
        assert_eq!(there("America/New_York", "2024-03-10 02:30:00").await, "TIMESTAMPTZ '2024-03-10T07:30:00Z'", "a time its clock skips");
        assert_eq!(lit(Type::INTERVAL, "P1DT2H"), "INTERVAL '0 months 1 days 7200000000 microseconds'");
        assert_eq!(lit(Type::INTERVAL, "1.5 hours"), "INTERVAL '0 months 0 days 5400000000 microseconds'");
        for (t, text) in [(Type::DATE, "2026-02-30"), (Type::DATE, "soon"), (Type::TIME, "25:00"), (Type::TIMESTAMP, "2026-01-31 +zz"), (Type::INTERVAL, "soon")] {
            assert!(lit(t.clone(), text).starts_with("ERR 22007"), "{t} {text}");
        }
    }

    /// What a Describe plans with: a sample of each type that has a literal of its own, exact in the type that says what an
    /// arithmetic answers.
    #[test]
    fn a_sample_is_read_as_a_value_sent_and_exact_where_its_type_counts() {
        let exactly = |t: Type| shown(&exact(&t, param(&t, sample(&t).map(str::as_bytes), false).unwrap()));
        assert_eq!((exactly(Type::INT2), exactly(Type::INT4), exactly(Type::INT8)), ("CAST(1 AS SMALLINT)".into(), "CAST(1 AS INT)".into(), "1".into()));
        assert_eq!((exactly(Type::NUMERIC), exactly(Type::FLOAT8)), ("CAST(1 AS DECIMAL(1, 0))".into(), "CAST('1' AS DOUBLE)".into()));
        assert_eq!((exactly(Type::TEXT), exactly(Type::UNKNOWN), exactly(Type::INT4_ARRAY)), ("NULL".into(), "NULL".into(), "CAST([] AS INT[])".into()));
        let null = |t: Type| shown(&exact(&t, serde_json::Value::Null));
        assert_eq!((null(Type::INT4), null(Type::DATE), null(Type::TEXT)), ("CAST(NULL AS INT)".into(), "CAST(NULL AS DATE)".into(), "NULL".into()));
        assert_eq!((null(Type::INT4_ARRAY), null(Type::UUID_ARRAY)), ("CAST(NULL AS INT[])".into(), "CAST(NULL AS TEXT[])".into()));
        assert_eq!(shown(&exact(&Type::NUMERIC, serde_json::json!({"sql": "1.5"}))), "1.5", "a point says its scale");
        assert_eq!((exactly(Type::INTERVAL), null(Type::INTERVAL)), ("INTERVAL '0 months 1 days 0 microseconds'".into(), "CAST(NULL AS INTERVAL)".into()));
        assert_eq!((exactly(Type::INET), null(Type::INET)), ("CAST('0.0.0.0' AS INET)".into(), "CAST(NULL AS INET)".into()));
        let list = exact(&Type::NUMERIC_ARRAY, param(&Type::NUMERIC_ARRAY, Some(b"{1,NULL,2.5}"), false).unwrap());
        assert_eq!(list, serde_json::json!([{"sql": "CAST(1 AS DECIMAL(1, 0))"}, null, {"sql": "2.5"}]));
    }

    #[test]
    fn substitution_is_one_pass_and_reads_whole_numbers() {
        assert_eq!(substitute("SELECT $1, $2", &["'$2'".into(), "'z'".into()]), "SELECT '$2', 'z'");
        let ten: Vec<String> = (1..=10).map(|i| format!("{i}")).collect();
        assert_eq!(substitute("SELECT $10 + $1", &ten), "SELECT 10 + 1");
        assert_eq!(substitute("SELECT $3, $0, $x, $", &ten[..2]), "SELECT $3, $0, $x, $");
        assert_eq!(substitute("SELECT '$1' AS a, $1 AS b -- $1", &["'x'".into()]), "SELECT '$1' AS a, 'x' AS b -- $1", "a $1 in a string or a comment is its own");
    }

    #[test]
    fn a_parameter_is_the_json_a_client_sends_for_it() {
        fn par(t: Type, text: &str) -> serde_json::Value { param(&t, Some(text.as_bytes()), false).unwrap() }
        assert_eq!(param(&Type::TEXT, None, false).unwrap(), serde_json::Value::Null);
        assert_eq!(par(Type::TEXT, "it's"), "it's");
        assert_eq!(par(Type::VARCHAR, "it's"), "it's");
        assert_eq!(par(Type::BPCHAR, "it's"), "it's");
        assert_eq!(par(Type::NAME, "it's"), "it's");
        assert_eq!(par(Type::JSON, "{\"a\": 1}"), "{\"a\": 1}");
        assert_eq!(par(Type::JSONB, "{ \"b\" : 1, \"a\":2 }"), "{\"a\": 2, \"b\": 1}");
        assert_eq!(crate::codes::of(&param(&Type::JSONB, Some(b"{nope"), false).unwrap_err()), "22P02");
        let mood = Type::new("mood".into(), 90001, postgres_types::Kind::Enum(vec!["ok".into()]), "public".into());
        assert_eq!(par(mood, "ok"), "ok");
        assert_eq!(par(Type::UUID, "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"), "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
        let bad = param(&Type::UUID, Some(b"nope"), false).unwrap_err();
        assert_eq!(crate::codes::of(&bad), "22P02");
        assert_eq!(par(Type::INT8, "42"), 42);
        assert_eq!(par(Type::BOOL, "t"), true);
        assert_eq!(par(Type::UNKNOWN, "abc"), "abc");
        assert_eq!(par(Type::UNKNOWN, "12"), serde_json::json!({"sql": lit(Type::UNKNOWN, "12")}));
        assert_eq!(par(Type::UNKNOWN, "-3"), serde_json::json!({"sql": lit(Type::UNKNOWN, "-3")}));
        for (t, text) in [
            (Type::NUMERIC, "1.5"),
            (Type::FLOAT8, "2.5"),
            (Type::FLOAT4, "2.5"),
            (Type::DATE, "2026-01-02"),
            (Type::TIMESTAMP, "2026-01-02 03:04:05"),
            (Type::TIMESTAMPTZ, "2026-01-02 03:04:05+00"),
            (Type::INTERVAL, "1 day"),
            (Type::BYTEA, "\\x0102"),
            (Type::INET, "10.0.0.1"),
        ] {
            assert_eq!(par(t.clone(), text), serde_json::json!({"sql": lit(t, text)}));
        }
        let id = uuid::Uuid::parse_str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11").unwrap();
        assert_eq!(param(&Type::UUID, Some(id.as_bytes()), true).unwrap(), "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
        assert_eq!(lit(Type::TEXT, "it's"), "'it''s'");
        assert_eq!(lit(Type::UUID, "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"), "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'");
    }

    /// An array's binary form holds its elements and nothing more, none of them an array: one nested a million deep was read a
    /// level on the stack at a time, and the process went with it.
    #[test]
    fn a_binary_arrays_elements_are_all_it_holds_and_no_arrays() {
        let words = |ws: &[i32]| ws.iter().flat_map(|w| w.to_be_bytes()).collect::<Vec<u8>>();
        let mut deep = words(&[1, 0, 23, 1, 1, 4, 9]);
        for _ in 0..200 {
            deep = [words(&[1, 0, 1007, 1, 1, deep.len() as i32]), deep].concat();
        }
        assert_eq!(bin(Type::INT4_ARRAY, &deep), "ERR 42804: binary data has array element type 1007 (_int4) instead of expected 23 (int4)");
        for wrong in [&[1, 0, 23, 1, 1, 4, 9, 0][..], &[0, 0, 23, 0], &[1, 0, 23, 1, 1, -2]] {
            assert!(bin(Type::INT4_ARRAY, &words(wrong)).starts_with("ERR 22P03"), "{wrong:?}");
        }
    }
}
