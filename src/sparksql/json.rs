//! Spark's `from_json`, `to_json` and `schema_of_json`, as `spark_from_json`, `spark_to_json` and `spark_schema_of_json`
//! (Pondra's own `to_json` and `from_json` are DuckDB's, and keep their names; Spark SQL's calls are these, through
//! `Spark::names`). As Spark's `JacksonParser`, `JacksonGenerator` and `JsonInferSchema` do, with their defaults:
//! - `from_json` reads the text as the schema says (a DDL string, a literal): a struct's field that is missing or NULL, that is
//!   no value of its type, or that is of another shape, is NULL; a text that is no JSON object (no JSON at all, a number, an
//!   array: a malformed record) is a struct of NULL fields, a blank text or JSON's `null` a NULL row. A MAP<STRING, T> reads an
//!   object as a map from its keys to its values as T, and an ARRAY<T> an array's elements as T; anything else is a NULL row.
//!   A MAP given a key twice makes the text a malformed record, a NULL, as Spark's default map key policy (EXCEPTION) does;
//!   under LAST_WIN (`spark_from_json_last_win`) the key keeps its first place and its last value.
//! - `to_json` writes a struct as an object, its NULL fields left out, an array as an array, and a map as an object of its
//!   keys as text (a struct key as `[1]`, its fields in turn). A timestamp is in ISO form, or its `timestampFormat`.
//! - `schema_of_json` infers a literal text's schema: whole numbers BIGINT, other numbers DOUBLE, text STRING, true and false
//!   BOOLEAN, an object STRUCT with its fields sorted by name, an array ARRAY of its elements' merged type (BIGINT with
//!   DOUBLE is DOUBLE; two other types that differ are STRING).
//!
//! The options: `timestampFormat` (a timestamp's pattern, Java's letters), `timeZone` (the zone of a timestamp that names
//! none), `allowNumericLeadingZeros` (`01` is read as 1), `allowUnquotedFieldNames` (`{a:1}` is read as `{"a":1}`) and
//! `dateFormat` (a date's pattern, `yyyy-MM-dd` where none is given); any other is refused by name.
use pondra_base::sorts::Sorts;
use super::csv::java;
use super::xml::{options_type, pairs_of, signature, text, timestamp_text, typed_null, Ddl};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, MapArray, StringArray, StructArray};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, FieldRef, Float32Type, Float64Type, TimeUnit, TimestampMicrosecondType};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::scalar::ScalarStructBuilder;
use datafusion::common::{exec_datafusion_err, exec_err, internal_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature};
use serde_json::Value;
use std::sync::Arc;

/// A day in microseconds.
const MICROS_A_DAY: i64 = 86_400_000_000;

/// The options these read and write, defaulted as Spark's `JSONOptions` are.
#[derive(Debug, Clone, Default)]
struct Options {
    /// `timestampFormat`, a chrono pattern: a TIMESTAMP is read and written in it.
    pattern: Option<String>,
    /// `timeZone`: the zone a TIMESTAMP with none of its own is in (UTC where none is given).
    zone: Option<Tz>,
    /// `allowNumericLeadingZeros`: a number may have leading zeros.
    leading_zeros: bool,
    /// `allowUnquotedFieldNames`: a field name may be written without its quotes.
    unquoted_names: bool,
    /// `dateFormat`, a chrono pattern: a DATE is read and written in it (`yyyy-MM-dd` where None).
    date_pattern: Option<String>,
    /// The session's map key policy is LAST_WIN (`spark_from_json_last_win`): a MAP given a key twice keeps the key's first
    /// place and its last value. Under Spark's default, EXCEPTION, such a text is a malformed record (`key_twice`).
    last_win: bool,
}

/// A true or false option's value, in any case.
fn flag(k: &str, v: &str) -> std::result::Result<bool, String> {
    match v.to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(format!("the option {k} is true or false, not {v}")),
    }
}

impl Options {
    /// The options of their pairs, by Spark's names in any case.
    fn of(pairs: &[(String, String)]) -> std::result::Result<Options, String> {
        let mut o = Options::default();
        for (k, v) in pairs {
            match k.to_ascii_lowercase().as_str() {
                "timestampformat" => o.pattern = Some(crate::dialect_fns::java_format(v).map_err(|e| format!("the option timestampFormat: {e}"))?),
                "timezone" => o.zone = Some(super::zones::zone(v).map_err(|_| format!("the option timeZone is a zone, not {v}"))?),
                "dateformat" => o.date_pattern = Some(crate::dialect_fns::java_format(v).map_err(|e| format!("the option dateFormat: {e}"))?),
                "allownumericleadingzeros" => o.leading_zeros = flag(k, v)?,
                "allowunquotedfieldnames" => o.unquoted_names = flag(k, v)?,
                _ => return Err(format!("the option {k} isn't read here: timestampFormat, timeZone, allowNumericLeadingZeros, allowUnquotedFieldNames and dateFormat are")),
            }
        }
        Ok(o)
    }

    fn tz(&self) -> Tz {
        self.zone.unwrap_or_else(super::zones::utc)
    }
}

/// The options argument: a literal map of text to text, or none.
fn options(arg: Option<&ColumnarValue>, name: &str) -> Result<Options> {
    let pairs = match arg {
        None => vec![],
        Some(ColumnarValue::Scalar(ScalarValue::Map(m))) => pairs_of(m)?,
        Some(ColumnarValue::Scalar(s)) if s.is_null() => vec![],
        Some(_) => return exec_err!("{name}: the options are a literal map, as Spark's"),
    };
    Options::of(&pairs).map_err(|e| exec_datafusion_err!("{name}: {e}"))
}

/// A JSON text with each field name written without its quotes quoted (`{a:1, b_$: 2}` is `{"a":1, "b_$": 2}`), for
/// `allowUnquotedFieldNames`. A name is a letter, `_` or `$` and then letters, digits, `_` or `$`, after `{` or `,` and before a
/// `:`, outside a string; any other text is as it is (`[true, x]` keeps its words).
fn with_quoted_names(doc: &str) -> String {
    let mut out = String::with_capacity(doc.len() + 8);
    let (mut quoted, mut escaped, mut prev) = (false, false, ' ');
    let mut chars = doc.chars().peekable();
    while let Some(c) = chars.next() {
        if quoted {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                quoted = false;
            }
            out.push(c);
            continue;
        }
        if (c.is_ascii_alphabetic() || matches!(c, '_' | '$')) && matches!(prev, '{' | ',') {
            let mut name = String::from(c);
            while let Some(&d) = chars.peek().filter(|d| d.is_ascii_alphanumeric() || matches!(d, '_' | '$')) {
                name.push(d);
                chars.next();
            }
            let mut ahead = chars.clone();
            while ahead.peek().is_some_and(|d| d.is_whitespace()) {
                ahead.next();
            }
            if ahead.peek() == Some(&':') {
                out.push_str(&format!("\"{name}\""));
            } else {
                out.push_str(&name);
            }
            prev = 'a';
            continue;
        }
        if c == '"' {
            quoted = true;
        }
        if !c.is_whitespace() {
            prev = c;
        }
        out.push(c);
    }
    out
}

/// A JSON text with the leading zeros of its numbers taken off (`[01]` is `[1]`, `0.5` and `0` stay), for
/// `allowNumericLeadingZeros`. A zero run of a number (after `:`, `[`, `,` or `-`) is cut where a digit follows it; text in quotes
/// is as it is.
fn without_leading_zeros(doc: &str) -> String {
    let mut out = String::with_capacity(doc.len());
    let (mut quoted, mut escaped, mut prev) = (false, false, ' ');
    let mut chars = doc.chars().peekable();
    while let Some(c) = chars.next() {
        if quoted {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                quoted = false;
            }
            out.push(c);
            continue;
        }
        if c == '0' && matches!(prev, ':' | '[' | ',' | '-') {
            while chars.peek() == Some(&'0') {
                chars.next();
            }
            if !chars.peek().is_some_and(char::is_ascii_digit) {
                out.push('0'); // (a zero with no digit after it: as it was)
            }
            prev = '0';
            continue;
        }
        if c == '"' {
            quoted = true;
        }
        if !c.is_whitespace() {
            prev = c;
        }
        out.push(c);
    }
    out
}

/// A JSON value read as `t`, NULL where it doesn't read as it (Spark's PERMISSIVE mode): a struct's fields by their names in
/// any case, an array's elements, a text as it is (a number or a nested value as its JSON), a timestamp in the options' form.
fn read(o: &Options, v: &Value, t: &DataType) -> ScalarValue {
    match (t, v) {
        (_, Value::Null) => typed_null(t),
        (DataType::Struct(fields), Value::Object(map)) => {
            let mut b = ScalarStructBuilder::new();
            for f in fields.iter() {
                let got = match map.iter().find(|(k, _)| k.eq_ignore_ascii_case(f.name())) {
                    Some((_, x)) => read(o, x, f.data_type()),
                    None => typed_null(f.data_type()),
                };
                b = b.with_scalar(f.clone(), got);
            }
            b.build().unwrap_or_else(|_| typed_null(t))
        }
        (DataType::List(e), Value::Array(xs)) => {
            let items = xs.iter().map(|x| read(o, x, e.data_type())).collect::<Vec<_>>();
            ScalarValue::List(ScalarValue::new_list_nullable(&items, e.data_type()))
        }
        (DataType::Map(entry, _), Value::Object(map)) => map_of(o, map, entry).unwrap_or_else(|| typed_null(t)),
        (DataType::Struct(_) | DataType::List(_) | DataType::Map(..), _) => typed_null(t),
        (DataType::Utf8, Value::String(s)) => ScalarValue::Utf8(Some(s.clone())),
        (DataType::Utf8, x) => ScalarValue::Utf8(Some(x.to_string())),
        (DataType::Boolean, Value::Bool(b)) => ScalarValue::Boolean(Some(*b)),
        (DataType::Timestamp(..), Value::String(s)) => super::zones::field_timestamp(s, &o.tz(), o.pattern.as_deref()).unwrap_or_else(|| typed_null(t)),
        (DataType::Date32, Value::String(s)) if o.date_pattern.is_some() => field_date(s, o.date_pattern.as_deref()).unwrap_or_else(|| typed_null(t)),
        (DataType::Float64, Value::Number(n)) => n.as_f64().map_or_else(|| typed_null(t), |x| ScalarValue::Float64(Some(x))),
        (DataType::Float32, Value::Number(n)) => n.as_f64().map_or_else(|| typed_null(t), |x| ScalarValue::Float32(Some(x as f32))),
        (t, Value::Number(n)) if t.is_integer() => n.as_i64().and_then(|i| ScalarValue::Int64(Some(i)).cast_to(t).ok()).unwrap_or_else(|| typed_null(t)),
        _ => {
            let text = v.as_str().map_or_else(|| v.to_string(), str::to_string);
            ScalarValue::Utf8(Some(text)).cast_to(t).unwrap_or_else(|_| typed_null(t))
        }
    }
}

/// A DATE read from its text in `pattern` (a chrono pattern, `dateFormat`): its day in UTC, NULL where the text is no date in it.
fn field_date(text: &str, pattern: Option<&str>) -> Option<ScalarValue> {
    match super::zones::field_timestamp(text, &super::zones::utc(), pattern)? {
        ScalarValue::TimestampMicrosecond(Some(us), _) => Some(ScalarValue::Date32(Some(us.div_euclid(MICROS_A_DAY) as i32))),
        _ => None,
    }
}

/// A JSON object read as a MAP of `entry` (its key and value fields): each key as its text, each value read as the value type.
fn map_of(o: &Options, object: &serde_json::Map<String, Value>, entry: &FieldRef) -> Option<ScalarValue> {
    let DataType::Struct(kv) = entry.data_type() else { return None };
    let value_type = kv[1].data_type();
    let keys = StringArray::from(object.keys().map(String::as_str).collect::<Vec<_>>());
    let values = match object.values().map(|x| read(o, x, value_type)).collect::<Vec<_>>() {
        xs if xs.is_empty() => datafusion::arrow::array::new_empty_array(value_type),
        xs => ScalarValue::iter_to_array(xs).ok()?,
    };
    let entries = StructArray::try_new(kv.clone(), vec![Arc::new(keys) as ArrayRef, values], None).ok()?;
    let map = MapArray::try_new(entry.clone(), OffsetBuffer::from_lengths([object.len()]), entries, None, false).ok()?;
    Some(ScalarValue::Map(Arc::new(map)))
}

/// A NULL of `t`: a struct's NULL fields, and the type's NULL else.
fn null_of(t: &DataType) -> ScalarValue {
    match t {
        DataType::Struct(fields) => ScalarStructBuilder::new_null(fields.clone()),
        _ => typed_null(t),
    }
}

/// Spark's `from_json` of one text as `t` (a struct, a MAP or an ARRAY), as its PERMISSIVE mode reads one: a blank text or
/// JSON's `null` is NULL; a struct of anything but an object (text that is no JSON, a number, an array: a malformed record)
/// is a struct of NULL fields, Spark's `{NULL}`; a MAP reads an object and an ARRAY an array, and anything else is NULL.
fn from_one(o: &Options, doc: &str, t: &DataType) -> ScalarValue {
    if doc.trim().is_empty() {
        return null_of(t);
    }
    let doc = if o.unquoted_names { with_quoted_names(doc) } else { doc.to_string() };
    let doc = if o.leading_zeros { without_leading_zeros(&doc) } else { doc };
    match (t, serde_json::from_str::<Value>(&doc)) {
        (_, Ok(Value::Null)) => null_of(t),
        (DataType::Map(..), Ok(Value::Object(_))) if !o.last_win && key_twice(&doc) => null_of(t), // (a malformed record: `key_twice`)
        (DataType::Struct(_) | DataType::Map(..), Ok(v @ Value::Object(_))) | (DataType::List(_), Ok(v @ Value::Array(_))) => read(o, &v, t),
        (DataType::Struct(_), _) => read(o, &Value::Object(Default::default()), t),
        _ => null_of(t),
    }
}

/// Whether a JSON object's text gives a key twice: Spark's map builder raises on it under its default map key policy,
/// EXCEPTION, and `from_json` then reads the text as a malformed record. (serde_json's `Value` keeps one entry of a key, so
/// the text is read again here, its keys alone; a MAP is read at the top only, `Ddl::top`, so its keys are the object's.)
fn key_twice(doc: &str) -> bool {
    use serde::de::{Deserializer, IgnoredAny, MapAccess, Visitor};
    struct Keys;
    impl<'de> Visitor<'de> for Keys {
        type Value = bool;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a JSON object")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<bool, A::Error> {
            let (mut seen, mut twice) = (std::collections::HashSet::new(), false);
            while let Some(k) = map.next_key::<String>()? {
                twice |= !seen.insert(k);
                map.next_value::<IgnoredAny>()?;
            }
            Ok(twice)
        }
    }
    serde_json::Deserializer::from_str(doc).deserialize_map(Keys).unwrap_or(false)
}

/// Spark's `from_json(json, schema[, options])`: the schema a DDL string given as a literal, a struct (`a INT, b DOUBLE`, `STRUCT<…>`),
/// a `MAP<STRING, T>` or an `ARRAY<T>`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkFromJson {
    signature: Signature,
    last_win: bool, // (`spark_from_json_last_win`, under the session's LAST_WIN policy: `Options::last_win`)
}

impl SparkFromJson {
    pub(super) fn new(last_win: bool) -> Self {
        SparkFromJson { signature: signature(), last_win }
    }
}

impl ScalarUDFImpl for SparkFromJson {
    fn name(&self) -> &str {
        if self.last_win { "spark_from_json_last_win" } else { "spark_from_json" }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x, s] if text(x) && text(s) => Ok(vec![DataType::Utf8, DataType::Utf8]),
            [x, s, m] if text(x) && text(s) => Ok(vec![DataType::Utf8, DataType::Utf8, options_type("from_json", m)?]),
            [x, s, ..] if types.len() <= 3 => plan_err!("from_json(json, schema): json and schema are strings, not {} and {}", super::functions::spark_type(x), super::functions::spark_type(s)),
            _ => plan_err!("from_json takes two or three arguments: from_json(json, schema[, options])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!("from_json's type is its schema's: return_field_from_args")
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let ddl = match args.scalar_arguments.get(1) {
            Some(Some(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)))) => s,
            _ => return plan_err!("from_json(json, schema): the schema is a literal, as Spark's: a DDL string (STRUCT<a: BIGINT>, or a BIGINT)"),
        };
        let t = Ddl::top(ddl).map_err(|e| datafusion::error::DataFusionError::Plan(format!("from_json(json, schema): {e}")))?;
        if let DataType::Map(entry, _) = &t {
            if let DataType::Struct(kv) = entry.data_type() {
                if kv[0].data_type() != &DataType::Utf8 {
                    return plan_err!("from_json(json, schema): a MAP's key is a STRING, not {}", super::functions::spark_type(kv[0].data_type()));
                }
            }
        }
        Ok(Arc::new(Field::new(self.name(), t, true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let t = args.return_field.data_type().clone();
        let o = Options { last_win: self.last_win, ..options(args.args.get(2), "from_json")? };
        let n = args.number_rows;
        let json = args.args[0].to_array(n)?;
        let json = json.as_string::<i32>();
        let rows = (0..n).map(|r| if json.is_null(r) { null_of(&t) } else { from_one(&o, json.value(r), &t) }).collect::<Vec<_>>();
        Ok(ColumnarValue::Array(ScalarValue::iter_to_array(rows)?))
    }
}

/// A map key's text: a text as it is, a struct or an array as `[a,b]` of its fields' texts (`null` where NULL), else as
/// Arrow prints the value.
fn key_text(a: &ArrayRef, i: usize) -> Result<String> {
    Ok(match a.data_type() {
        DataType::Utf8 => a.as_string::<i32>().value(i).to_string(),
        DataType::Struct(_) => {
            let parts = a.as_struct().columns().iter().map(|c| if c.is_null(i) { Ok("null".to_string()) } else { key_text(c, i) }).collect::<Result<Vec<_>>>()?;
            format!("[{}]", parts.join(","))
        }
        DataType::List(_) => {
            let values = a.as_list::<i32>().value(i);
            let parts = (0..values.len()).map(|j| if values.is_null(j) { Ok("null".to_string()) } else { key_text(&values, j) }).collect::<Result<Vec<_>>>()?;
            format!("[{}]", parts.join(","))
        }
        _ => array_value_to_string(a, i)?,
    })
}

/// A JSON string of `s`.
fn quoted(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\""))
}

/// A scalar's JSON at row `r` (not NULL): a number as it is, a text quoted, a timestamp in ISO form or its `timestampFormat`.
fn scalar(o: &Options, a: &ArrayRef, r: usize) -> Result<String> {
    Ok(match a.data_type() {
        DataType::Null => "null".into(),
        DataType::Utf8 => quoted(a.as_string::<i32>().value(r)),
        DataType::LargeUtf8 => quoted(a.as_string::<i64>().value(r)),
        DataType::Utf8View => quoted(a.as_string_view().value(r)),
        DataType::Boolean => a.as_boolean().value(r).to_string(),
        DataType::Float32 => java(a.as_primitive::<Float32Type>().value(r)),
        DataType::Float64 => java(a.as_primitive::<Float64Type>().value(r)),
        DataType::Date32 => match &o.date_pattern {
            Some(p) => {
                let micros = i64::from(a.as_primitive::<Date32Type>().value(r)) * MICROS_A_DAY;
                quoted(&super::zones::pattern_text(micros, &super::zones::utc(), p).ok_or_else(|| exec_datafusion_err!("to_json: {micros} microseconds since 1970 is no date"))?)
            }
            None => quoted(&array_value_to_string(a, r)?),
        },
        DataType::Timestamp(..) => {
            let micros = datafusion::arrow::compute::cast(a, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
            let micros = micros.as_primitive::<TimestampMicrosecondType>().value(r);
            match &o.pattern {
                Some(p) => quoted(&super::zones::pattern_text(micros, &o.tz(), p).ok_or_else(|| exec_datafusion_err!("to_json: {micros} microseconds since 1970 is no timestamp"))?),
                None => quoted(&timestamp_text(micros, o.zone.as_ref())?),
            }
        }
        _ => match a.data_type() {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 | DataType::Decimal128(..) => array_value_to_string(a, r)?,
            other => return exec_err!("to_json of a {other}: Spark writes it its own way, not matched here"),
        },
    })
}

/// A value in `a` at row `r` as JSON: an object, an array, or a scalar; the caller has seen it is not NULL.
fn write(o: &Options, a: &ArrayRef, r: usize, out: &mut String) -> Result<()> {
    match a.data_type() {
        DataType::Struct(fields) => {
            out.push('{');
            let mut first = true;
            for (f, c) in fields.iter().zip(a.as_struct().columns()) {
                if c.is_null(r) {
                    continue; // (Spark's ignoreNullFields: a NULL field is left out)
                }
                if !first {
                    out.push(',');
                }
                first = false;
                out.push_str(&quoted(f.name()));
                out.push(':');
                element(o, c, r, out)?;
            }
            out.push('}');
        }
        DataType::List(_) => {
            let list = a.as_list::<i32>();
            let (offsets, values) = (list.value_offsets(), list.values());
            out.push('[');
            for (k, i) in (offsets[r] as usize..offsets[r + 1] as usize).enumerate() {
                if k > 0 {
                    out.push(',');
                }
                element(o, values, i, out)?;
            }
            out.push(']');
        }
        DataType::Map(..) => {
            let m = a.as_map();
            let (offsets, keys, values) = (m.value_offsets(), m.keys(), m.values());
            out.push('{');
            for (k, i) in (offsets[r] as usize..offsets[r + 1] as usize).enumerate() {
                if k > 0 {
                    out.push(',');
                }
                out.push_str(&quoted(&key_text(keys, i)?));
                out.push(':');
                element(o, values, i, out)?;
            }
            out.push('}');
        }
        _ => out.push_str(&scalar(o, a, r)?),
    }
    Ok(())
}

/// `write` of the value at row `r` of `a`, or `null` where it is NULL (a list's element, a map's value, a struct's field).
fn element(o: &Options, a: &ArrayRef, r: usize, out: &mut String) -> Result<()> {
    if a.is_null(r) {
        out.push_str("null");
        return Ok(());
    }
    write(o, a, r, out)
}

/// Spark's `to_json(value[, options])`, of a struct, an array or a map.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkToJson {
    signature: Signature,
}

impl SparkToJson {
    pub(super) fn new() -> Self {
        SparkToJson { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkToJson {
    fn name(&self) -> &str {
        "spark_to_json"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [s @ (DataType::Struct(_) | DataType::List(_) | DataType::Map(..))] => Ok(vec![s.clone()]),
            [s @ (DataType::Struct(_) | DataType::List(_) | DataType::Map(..)), m] => Ok(vec![s.clone(), options_type("to_json", m)?]),
            [t, ..] if types.len() <= 2 => plan_err!("to_json(value[, options]) takes a struct, an array or a map, not {}", super::functions::spark_type(t)),
            _ => plan_err!("to_json takes one or two arguments: to_json(value[, options])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let o = options(args.args.get(1), "to_json")?;
        let n = args.number_rows;
        let value = args.args[0].to_array(n)?;
        let out = (0..n)
            .map(|r| -> Result<Option<String>> {
                if value.is_null(r) {
                    return Ok(None);
                }
                let mut out = String::new();
                write(&o, &value, r, &mut out)?;
                Ok(Some(out))
            })
            .collect::<Result<StringArray>>()?;
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// Spark's inferred type of a JSON value, as `JsonInferSchema` has it: a NULL (no value yet) is STRING in the end.
#[derive(Clone, Debug, PartialEq)]
enum Ty {
    Null,
    Long,
    Double,
    Boolean,
    Text,
    Array(Box<Ty>),
    Struct(Vec<(String, Ty)>),
}

fn infer(v: &Value) -> Ty {
    match v {
        Value::Null => Ty::Null,
        Value::Bool(_) => Ty::Boolean,
        Value::Number(n) if n.as_i64().is_some() => Ty::Long,
        Value::Number(_) => Ty::Double,
        Value::String(_) => Ty::Text,
        Value::Array(xs) => Ty::Array(Box::new(xs.iter().map(infer).fold(Ty::Null, merge))),
        Value::Object(m) => {
            let mut fields: Vec<(String, Ty)> = m.iter().map(|(k, x)| (k.clone(), infer(x))).collect();
            fields.order_by(|a, b| a.0.cmp(&b.0));
            Ty::Struct(fields)
        }
    }
}

/// Two inferred types merged: a NULL takes the other, BIGINT with DOUBLE is DOUBLE, arrays and structs merge their parts
/// (a struct's fields by name, sorted), and any other two types that differ are STRING.
fn merge(a: Ty, b: Ty) -> Ty {
    match (a, b) {
        (Ty::Null, x) | (x, Ty::Null) => x,
        (Ty::Long, Ty::Double) | (Ty::Double, Ty::Long) => Ty::Double,
        (Ty::Array(x), Ty::Array(y)) => Ty::Array(Box::new(merge(*x, *y))),
        (Ty::Struct(mut x), Ty::Struct(y)) => {
            for (name, t) in y {
                match x.iter().position(|(n, _)| *n == name) {
                    Some(i) => {
                        let was = std::mem::replace(&mut x[i].1, Ty::Null);
                        x[i].1 = merge(was, t);
                    }
                    None => x.push((name, t)),
                }
            }
            x.order_by(|a, b| a.0.cmp(&b.0));
            Ty::Struct(x)
        }
        (a, b) if a == b => a,
        _ => Ty::Text,
    }
}

/// A type as Spark's DDL writes it: `BIGINT`, `DOUBLE`, `STRING`, `BOOLEAN`, `ARRAY<…>`, `STRUCT<name: …, …>`.
fn ddl(t: &Ty) -> String {
    match t {
        Ty::Null | Ty::Text => "STRING".into(),
        Ty::Long => "BIGINT".into(),
        Ty::Double => "DOUBLE".into(),
        Ty::Boolean => "BOOLEAN".into(),
        Ty::Array(e) => format!("ARRAY<{}>", ddl(e)),
        Ty::Struct(fields) => format!("STRUCT<{}>", fields.iter().map(|(n, t)| format!("{n}: {}", ddl(t))).collect::<Vec<_>>().join(", ")),
    }
}

/// `schema_of_json(text[, options])`'s answer for a text: the DDL of its inferred type.
fn schema_of(doc: &str, o: &Options) -> Result<String> {
    let doc = if o.leading_zeros { without_leading_zeros(doc) } else { doc.to_string() };
    let v: Value = serde_json::from_str(&doc).map_err(|e| exec_datafusion_err!("schema_of_json: the text isn't JSON ({e})"))?;
    Ok(ddl(&infer(&v)))
}

/// Spark's `schema_of_json(json[, options])`, of a literal text.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkSchemaOfJson {
    signature: Signature,
}

impl SparkSchemaOfJson {
    pub(super) fn new() -> Self {
        SparkSchemaOfJson { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkSchemaOfJson {
    fn name(&self) -> &str {
        "spark_schema_of_json"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x] if text(x) => Ok(vec![DataType::Utf8]),
            [x, m] if text(x) => Ok(vec![DataType::Utf8, options_type("schema_of_json", m)?]),
            _ => plan_err!("schema_of_json(json[, options]) takes a text, a literal: schema_of_json('[{{\"a\":1}}]')"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let o = options(args.args.get(1), "schema_of_json")?;
        match &args.args[0] {
            ColumnarValue::Scalar(ScalarValue::Utf8(doc)) => Ok(ColumnarValue::Scalar(ScalarValue::Utf8(doc.as_deref().map(|d| schema_of(d, &o)).transpose()?))),
            _ => exec_err!("schema_of_json: the text is a literal, as Spark's schema is set when the query is planned; a column has no one schema"),
        }
    }
}

/// A JSON number as Spark's JSON writer writes it: a whole number as its integer (`-0` is `0`, a BIGINT-range one as is, a
/// longer one as its digits); a number with a fraction or an exponent as Java's `Double.toString` of its value (`1.10` is
/// `1.1`, `1e2` is `100.0`, `1E7` is `1.0E7`).
fn json_number(n: &str) -> String {
    if n.contains(['.', 'e', 'E']) {
        return n.parse::<f64>().map_or_else(|_| n.to_string(), |x| java(x));
    }
    n.parse::<i64>().map_or_else(|_| n.to_string(), |i| i.to_string())
}

/// A JSON text without the white space outside its strings, each number in it written as `json_number` writes it; a string
/// is as it is, escapes and all.
fn compact(doc: &str) -> String {
    let mut out = String::with_capacity(doc.len());
    let mut chars = doc.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                out.push(c);
                let mut escaped = false;
                for d in chars.by_ref() {
                    out.push(d);
                    if escaped {
                        escaped = false;
                    } else if d == '\\' {
                        escaped = true;
                    } else if d == '"' {
                        break;
                    }
                }
            }
            c if c.is_whitespace() => {}
            '-' | '0'..='9' => {
                let mut token = String::from(c);
                while let Some(&d) = chars.peek() {
                    if !(d.is_ascii_digit() || matches!(d, '+' | '-' | '.' | 'e' | 'E')) {
                        break;
                    }
                    token.push(d);
                    chars.next();
                }
                out.push_str(&json_number(&token));
            }
            c => out.push(c),
        }
    }
    out
}

/// Spark's text of a JSON value (`json_tuple`'s and `get_json_object`'s): a string unquoted, JSON's null NULL, and any other
/// value as Spark's writer writes it (`compact`: true and false as they are, a number re-written, an object or an array
/// compact). Text that is no JSON value of this shape is as it is.
fn spark_text(raw: &str) -> Option<String> {
    let t = raw.trim();
    if t == "null" {
        return None;
    }
    if t.starts_with('"') {
        return Some(serde_json::from_str::<String>(t).unwrap_or_else(|_| t.to_string()));
    }
    Some(compact(t))
}

/// `spark_json_text(raw)`: a JSON value's text as Spark gives it (`spark_text`), NULL for NULL. Pondra's `json_tuple` and
/// `get_json_object` read a value with it, so a number is Spark's, not the text as written.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkJsonText {
    signature: Signature,
}

impl SparkJsonText {
    pub(super) fn new() -> Self {
        SparkJsonText { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkJsonText {
    fn name(&self) -> &str {
        "spark_json_text"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x] if text(x) => Ok(vec![DataType::Utf8]),
            _ => plan_err!("spark_json_text(json) takes one JSON text"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let array = args.args[0].to_array(n)?;
        let raw = array.as_string::<i32>();
        let out: StringArray = (0..n).map(|r| if raw.is_null(r) { None } else { spark_text(raw.value(r)) }).collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Int32Array, StructArray, TimestampMicrosecondArray};
    use datafusion::arrow::datatypes::{Int32Type, TimestampMicrosecondType};

    fn opts(pairs: &[(&str, &str)]) -> Options {
        Options::of(&pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Vec<_>>()).unwrap()
    }

    #[test]
    fn schema_of_json_infers_as_spark_does() {
        let none = Options::default();
        assert_eq!(schema_of(r#"[{"col":0}]"#, &none).unwrap(), "ARRAY<STRUCT<col: BIGINT>>"); // (PySpark's docstring)
        assert_eq!(schema_of(r#"[{"col":01}]"#, &opts(&[("allowNumericLeadingZeros", "true")])).unwrap(), "ARRAY<STRUCT<col: BIGINT>>");
        assert_eq!(schema_of(r#"{"b":[1, 2.5], "a":"x", "c":null, "d":true}"#, &none).unwrap(), "STRUCT<a: STRING, b: ARRAY<DOUBLE>, c: STRING, d: BOOLEAN>");
        assert_eq!(schema_of(r#"[1, "a"]"#, &none).unwrap(), "ARRAY<STRING>");
        assert_eq!(schema_of(r#"[{"a":1}, {"b":"x"}]"#, &none).unwrap(), "ARRAY<STRUCT<a: BIGINT, b: STRING>>");
        assert_eq!(schema_of("[]", &none).unwrap(), "ARRAY<STRING>");
        assert!(schema_of("[{", &none).is_err());
    }

    #[test]
    fn leading_zeros_come_off_numbers_only() {
        assert_eq!(without_leading_zeros(r#"[{"col":01}, 0, 0.5, "a,01", -00]"#), r#"[{"col":1}, 0, 0.5, "a,01", -0]"#);
    }

    /// `from_json(doc, ddl[, options])` of one text, as a one-row array.
    fn read_one(ddl: &str, doc: &str, pairs: &[(&str, &str)]) -> ArrayRef {
        let t = Ddl::top(ddl).unwrap();
        ScalarValue::iter_to_array(vec![from_one(&opts(pairs), doc, &t)]).unwrap()
    }

    /// A one-row array's value as `to_json` writes it (NULL fields left out, as Spark's writer does).
    fn json_of(a: &ArrayRef) -> String {
        let mut out = String::new();
        write(&Options::default(), a, 0, &mut out).unwrap();
        out
    }

    #[test]
    fn from_json_reads_a_ddl_schema_and_a_timestamp_in_its_format() {
        let fields = Ddl::parse("a INT, b DOUBLE").unwrap();
        let row = |v: ScalarValue| ScalarValue::iter_to_array(vec![v]).unwrap();
        let schema = DataType::Struct(fields.clone());
        let got = row(from_one(&Options::default(), r#"{"a":1, "b":0.8}"#, &schema));
        assert_eq!(got.as_struct().column(0).as_primitive::<Int32Type>().value(0), 1);
        assert_eq!(got.as_struct().column(1).as_primitive::<Float64Type>().value(0), 0.8);
        // (from_json('{"time":"26/08/2015"}', 'time Timestamp', map('timestampFormat', 'dd/MM/yyyy')) is {2015-08-26 00:00:00})
        let stamp = DataType::Struct(Ddl::parse("time Timestamp").unwrap());
        let day = row(from_one(&opts(&[("timestampFormat", "dd/MM/yyyy")]), r#"{"time":"26/08/2015"}"#, &stamp));
        assert_eq!(day.as_struct().column(0).as_primitive::<TimestampMicrosecondType>().value(0), 1_440_547_200_000_000);
        // (text that is no object is a malformed record, a struct of NULL fields; a blank text or JSON's null is NULL)
        for bad in ["[1]", "1", "{a:"] {
            let got = row(from_one(&Options::default(), bad, &schema));
            assert!(!got.is_null(0) && got.as_struct().column(0).is_null(0) && got.as_struct().column(1).is_null(0), "{bad}");
        }
        for none in ["", "  ", "null"] {
            assert!(row(from_one(&Options::default(), none, &schema)).is_null(0), "{none:?}");
        }
    }

    /// Spark's answers for the schemas the examples read: a MAP of text to INT, a MAP of a STRUCT, an ARRAY of INT and of a
    /// STRUCT, and a text of the other shape under each of them (a NULL row).
    #[test]
    fn from_json_reads_a_map_and_an_array_as_spark_does() {
        assert_eq!(json_of(&read_one("MAP<STRING,INT>", r#"{"a": 1}"#, &[])), r#"{"a":1}"#); // (from_json('{"a": 1}', 'MAP<STRING,INT>') is {a -> 1})
        assert_eq!(json_of(&read_one("MAP<STRING, STRUCT<b: INT>>", r#"{"x": {"b": 2}, "y": {"b": 3}}"#, &[])), r#"{"x":{"b":2},"y":{"b":3}}"#);
        assert_eq!(json_of(&read_one("MAP<STRING,INT>", "{}", &[])), "{}");
        assert!(read_one("MAP<STRING,INT>", "[1]", &[]).is_null(0));
        assert!(read_one("MAP<STRING,INT>", "{a:", &[]).is_null(0));
        assert_eq!(json_of(&read_one("ARRAY<INT>", "[1, 2, 3]", &[])), "[1,2,3]");
        assert_eq!(json_of(&read_one("ARRAY<STRUCT<a: INT>>", r#"[{"a": 1}]"#, &[])), r#"[{"a":1}]"#); // (Spark's {1} per element)
        assert!(read_one("ARRAY<INT>", r#"{"a": 1}"#, &[]).is_null(0));
        assert!(read_one("ARRAY<INT>", "1", &[]).is_null(0));
    }

    /// A MAP given a key twice makes the text a malformed record under Spark's default map key policy (EXCEPTION: its
    /// builder raises `DUPLICATED_MAP_KEY`, and the PERMISSIVE reader reads the record as malformed), a NULL; under LAST_WIN
    /// the key keeps its first place and its last value. A struct's field given twice in a value is no MAP's key.
    #[test]
    fn a_map_key_given_twice_is_a_malformed_record() {
        let twice = r#"{"a":1,"b":2,"a":3}"#;
        assert!(read_one("MAP<STRING,INT>", twice, &[]).is_null(0));
        let last = Options { last_win: true, ..Options::default() };
        let kept = ScalarValue::iter_to_array(vec![from_one(&last, twice, &Ddl::top("MAP<STRING,INT>").unwrap())]).unwrap();
        assert_eq!(json_of(&kept), r#"{"a":3,"b":2}"#);
        assert_eq!(json_of(&read_one("MAP<STRING, STRUCT<b: INT>>", r#"{"x": {"b": 1, "b": 2}}"#, &[])), r#"{"x":{"b":2}}"#);
        assert_eq!(json_of(&read_one("MAP<STRING,INT>", r#"{"b":1,"a":2}"#, &[])), r#"{"b":1,"a":2}"#); // (the text's order)
    }

    /// `allowUnquotedFieldNames`: a bare name after `{` or `,` reads as quoted, and without the option it is a malformed record
    /// (a struct of NULL fields, Spark's `{NULL}`). Words of an array are as they are.
    #[test]
    fn from_json_reads_unquoted_field_names_when_the_option_says_so() {
        assert_eq!(json_of(&read_one("a INT", "{a:123}", &[("allowUnquotedFieldNames", "true")])), "{\"a\":123}"); // (from_json('{a:123}', 'a INT', map('allowUnquotedFieldNames', 'true')) is {123})
        let without = read_one("a INT", "{a:123}", &[]);
        assert!(without.as_struct().column(0).is_null(0) && !without.as_struct().is_null(0)); // (Spark's {NULL})
        assert_eq!(json_of(&read_one("b INT", "{ b : 2}", &[("ALLOWUNQUOTEDFIELDNAMES", "True")])), "{\"b\":2}");
        assert_eq!(with_quoted_names("{a:1, b_$ : [true, x], \"c:d\": 2}"), r#"{"a":1, "b_$" : [true, x], "c:d": 2}"#);
    }

    /// `dateFormat`: a DATE is read from its text in the pattern, and written in it (to_json of a DATE, its default
    /// `yyyy-MM-dd`). 2015-08-26 is day 16673, 2022-02-22 day 19045.
    #[test]
    fn dates_are_read_and_written_in_the_date_format() {
        let got = read_one("d DATE", r#"{"d": "26/08/2015"}"#, &[("dateFormat", "dd/MM/yyyy")]);
        assert_eq!(got.as_struct().column(0).as_primitive::<Date32Type>().value(0), 16673);
        assert!(read_one("d DATE", r#"{"d": "2015-08-26"}"#, &[("dateFormat", "dd/MM/yyyy")]).as_struct().column(0).is_null(0));
        let date = Arc::new(Date32Array::from(vec![19045])) as ArrayRef;
        let ints = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
        let pair = StructArray::from(vec![(Arc::new(Field::new("col1", DataType::Date32, true)), date), (Arc::new(Field::new("col2", DataType::Int32, true)), ints)]);
        let pair = Arc::new(pair) as ArrayRef;
        let mut out = String::new();
        write(&opts(&[("dateFormat", "yyyy/MM/dd")]), &pair, 0, &mut out).unwrap();
        assert_eq!(out, r#"{"col1":"2022/02/22","col2":1}"#); // (to_json(named_struct('col1', DATE '2022-02-22', 'col2', 1), map('dateFormat', 'yyyy/MM/dd')))
        let mut out = String::new();
        write(&Options::default(), &pair, 0, &mut out).unwrap();
        assert_eq!(out, r#"{"col1":"2022-02-22","col2":1}"#);
    }

    /// The options refused by name: an unknown one, and a `dateFormat` that is no pattern Java has.
    #[test]
    fn an_unknown_json_option_is_refused_by_name() {
        let e = Options::of(&[("allowComments".to_string(), "true".to_string())]).err().unwrap();
        assert!(e.contains("allowComments") && e.contains("allowUnquotedFieldNames") && e.contains("dateFormat"), "{e}");
        assert!(Options::of(&[("allowUnquotedFieldNames".to_string(), "yes".to_string())]).is_err());
    }

    /// A MAP's key is a STRING: any other key type is refused by name when the query is planned.
    #[tokio::test]
    async fn a_map_key_other_than_string_is_refused() {
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        let err = match ctx.sql("SELECT spark_from_json('{\"1\": 1}', 'MAP<INT, INT>')").await {
            Err(e) => e.to_string(),
            Ok(df) => df.collect().await.unwrap_err().to_string(),
        };
        assert!(err.contains("a MAP's key is a STRING, not"), "{err}");
    }

    #[test]
    fn to_json_writes_a_timestamp_in_its_format_and_a_struct_key_as_spark_does() {
        let stamp = StructArray::from(vec![(Arc::new(Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, None), true)), Arc::new(TimestampMicrosecondArray::from(vec![1_440_547_200_000_000])) as ArrayRef)]);
        let stamp = Arc::new(stamp) as ArrayRef;
        let mut out = String::new();
        write(&opts(&[("timestampFormat", "dd/MM/yyyy")]), &stamp, 0, &mut out).unwrap();
        assert_eq!(out, r#"{"time":"26/08/2015"}"#); // (to_json(named_struct('time', to_timestamp('2015-08-26', 'yyyy-MM-dd')), map('timestampFormat', 'dd/MM/yyyy')))
        let mut out = String::new();
        write(&Options::default(), &stamp, 0, &mut out).unwrap();
        assert_eq!(out, r#"{"time":"2015-08-26T00:00:00.000Z"}"#);
        // (a map key that is a struct is its fields in brackets: to_json(map(named_struct('a', 1), named_struct('b', 2))) is {"[1]":{"b":2}})
        let key = StructArray::from(vec![(Arc::new(Field::new("a", DataType::Int32, true)), Arc::new(Int32Array::from(vec![1])) as ArrayRef)]);
        assert_eq!(key_text(&(Arc::new(key) as ArrayRef), 0).unwrap(), "[1]");
    }

    /// A value's text as Spark's JSON writer gives it (`json_tuple`, `get_json_object`): a number re-written (a fraction as
    /// Java's double, a whole one as its integer), an object or an array compact with its numbers so, a string unquoted,
    /// JSON's null NULL. A look-alike, a string field, is its text, and a text that is no value is as it is.
    #[test]
    fn a_json_value_s_text_is_as_spark_s_writer_gives_it() {
        assert_eq!(spark_text("1.10").as_deref(), Some("1.1"));
        assert_eq!(spark_text("1e2").as_deref(), Some("100.0"));
        assert_eq!(spark_text("1E7").as_deref(), Some("1.0E7"));
        assert_eq!(spark_text("-0.0").as_deref(), Some("-0.0"));
        assert_eq!(spark_text("10").as_deref(), Some("10"));
        assert_eq!(spark_text("-0").as_deref(), Some("0"));
        assert_eq!(spark_text("12345678901234567890").as_deref(), Some("12345678901234567890"));
        assert_eq!(spark_text(r#" { "a" : 1.10, "b": [1e2, "x y", true, null] } "#).as_deref(), Some(r#"{"a":1.1,"b":[100.0,"x y",true,null]}"#));
        assert_eq!(spark_text(r#""a \"b\" c""#).as_deref(), Some(r#"a "b" c"#));
        assert_eq!(spark_text("true").as_deref(), Some("true"));
        assert_eq!(spark_text("null"), None);
    }

    /// `spark_json_text` of a column of values, as the door's `json_tuple` reads them: a text, NULL for NULL and for JSON's null.
    #[tokio::test]
    async fn spark_json_text_reads_a_value_as_spark_does() {
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        for (sql, want) in [("SELECT spark_json_text('{\"a\":1.10}')", r#"{"a":1.1}"#), ("SELECT spark_json_text('1e2')", "100.0"), ("SELECT spark_json_text('\"x\"')", "x")] {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            assert_eq!(datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap(), want, "{sql}");
        }
        let batches = ctx.sql("SELECT spark_json_text(CAST(NULL AS VARCHAR)), spark_json_text('null')").await.unwrap().collect().await.unwrap();
        assert!(batches[0].column(0).is_null(0) && batches[0].column(1).is_null(0));
    }
}
