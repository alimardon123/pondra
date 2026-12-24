//! Spark's `to_csv`, `from_csv` and `schema_of_csv`, as `spark_to_csv`, `spark_from_csv` and `spark_schema_of_csv`
//! (Pondra's own SQL keeps the names free; Spark SQL's and `F`'s are these, through `Spark::names`), so both doors answer
//! by one rule (12-01 audit M2). Each takes Spark's options map (`map('sep', ';')`, or F's dict), with Spark's defaults: a
//! comma between fields, `"` to quote one, `\` to escape a quote inside it.
//!
//! - `to_csv` writes as Spark's writer: a text trimmed of the white space around it, NULL as nothing (the `nullValue`), an
//!   empty text as `""`, a timestamp in its `timestampFormat` (one is needed), and an array, struct or map as Spark's cast
//!   to text writes it (`[1, null]`, `{2, Alice}`, `{a -> 1}`).
//! - `from_csv` reads as Spark's reader, PERMISSIVE: a field that is empty, is the `nullValue`, doesn't read as its type, or
//!   is past the line's end is NULL, and the others keep their values.
//! - `schema_of_csv` types each field as Spark's `CSVInferSchema` does: the first of INT, BIGINT, DECIMAL(p,0) (a whole
//!   number past a BIGINT), DOUBLE (and the `NaN`, `Inf` and `-Inf` options' texts), DATE (`yyyy-MM-dd`), TIMESTAMP
//!   (`yyyy-MM-dd HH:mm:ss`, a `T` for the space, a fraction and a zone or not), BOOLEAN that it is, else STRING (an empty
//!   field too). Spark's lenient timestamp reader takes more forms (`2020-1-5`, `2020-01`, a time alone): those are
//!   STRING here, not matched yet. `xml::fold` writes its answer of a literal in its place, so `from_csv(x, schema_of_csv('…'))` is planned
//!   with its schema, as Spark's is.
use super::xml::{is_date, is_timestamp, options_type, pairs_of, signature, text, typed_null, Ddl};
use super::xpath::Fallible;
use chrono::NaiveDate;
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{new_empty_array, Array, ArrayRef, AsArray, StringArray, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, IntervalMonthDayNano, IntervalUnit};
use datafusion::common::{exec_datafusion_err, exec_err, internal_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature};
use std::sync::Arc;

/// The CSV options these read, defaulted as Spark's `CSVOptions` defaults them. Any other is refused by name, since
/// Spark's would change the answer.
#[derive(Debug, Clone)]
struct Options {
    sep: String,
    /// `ignoreLeadingWhiteSpace` and `ignoreTrailingWhiteSpace` as given: Spark's default is on for writing, off for reading.
    lead: Option<bool>,
    trail: Option<bool>,
    null_value: String,
    nan: String,
    pos_inf: String,
    neg_inf: String,
    /// The `timeZone` option: wall-clock text read as TIMESTAMPs is in it (None: UTC).
    zone: Option<Tz>,
    /// The `timestampFormat` option, a chrono pattern: a TIMESTAMP is read and written in it.
    pattern: Option<String>,
    /// Whether a TIMESTAMP's fraction of a second follows its text (a cast to text's: `2024-01-02 03:04:05.5`).
    fraction: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options { sep: ",".into(), lead: None, trail: None, null_value: String::new(), nan: "NaN".into(), pos_inf: "Inf".into(), neg_inf: "-Inf".into(), zone: None, pattern: None, fraction: false }
    }
}

impl Options {
    /// The options of their pairs, by Spark's names in any case.
    fn of(pairs: &[(String, String)]) -> Fallible<Options> {
        let mut o = Options::default();
        let flag = |k: &str, v: &str| match v.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(format!("the option {k} is true or false, not {v}")),
        };
        for (k, v) in pairs {
            match k.to_ascii_lowercase().as_str() {
                "sep" | "delimiter" => {
                    o.sep = match v.as_str() {
                        "" => return Err("the separator (sep) can't be empty".into()),
                        "\\t" => "\t".into(),
                        s => s.into(),
                    }
                }
                "ignoreleadingwhitespace" => o.lead = Some(flag(k, v)?),
                "ignoretrailingwhitespace" => o.trail = Some(flag(k, v)?),
                "nullvalue" => o.null_value = v.clone(),
                "nanvalue" => o.nan = v.clone(),
                "positiveinf" => o.pos_inf = v.clone(),
                "negativeinf" => o.neg_inf = v.clone(),
                "timezone" => o.zone = Some(super::zones::zone(v).map_err(|_| format!("the option timeZone is a zone, not {v}"))?),
                "timestampformat" => o.pattern = Some(crate::dialect_fns::java_format(v).map_err(|e| format!("the option timestampFormat: {e}"))?),
                "mode" if v.eq_ignore_ascii_case("PERMISSIVE") => {}
                _ => return Err(format!("the option {k} isn't read here: sep, ignoreLeadingWhiteSpace, ignoreTrailingWhiteSpace, nullValue, nanValue, positiveInf, negativeInf, timestampFormat and timeZone are")),
            }
        }
        Ok(o)
    }
}

/// The options argument: a literal map of text to text (`map('sep', ';')`, or F's), or none.
fn options(arg: Option<&ColumnarValue>, name: &str) -> Result<Options> {
    let pairs = match arg {
        None => vec![],
        Some(ColumnarValue::Scalar(ScalarValue::Map(m))) => pairs_of(m)?,
        Some(ColumnarValue::Scalar(s)) if s.is_null() => vec![],
        Some(_) => return exec_err!("{name}: the options are a literal map, as Spark's"),
    };
    Options::of(&pairs).map_err(|e| exec_datafusion_err!("{name}: {e}"))
}

/// A float as Java's `Double.toString` (and `Float.toString`) prints it: plain from 10^-3 up to 10^7, with a `.0` where it
/// is whole, else as `1.0E10`; the shortest digits that read back as the same value.
pub(super) fn java<F: std::fmt::Display + std::fmt::LowerExp + Into<f64> + Copy>(x: F) -> String {
    let v: f64 = x.into();
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if v == 0.0 {
        return if v.is_sign_negative() { "-0.0" } else { "0.0" }.into();
    }
    let dotted = |m: String| if m.contains('.') { m } else { format!("{m}.0") };
    if (1e-3..1e7).contains(&v.abs()) {
        return dotted(format!("{x}"));
    }
    let e = format!("{x:e}");
    let (m, p) = e.split_once('e').unwrap_or((&e, "0"));
    format!("{}E{p}", dotted(m.to_string()))
}

/// The first type in `t` Spark's writer writes its own way, not matched here: a binary, an interval (unless `cast`, the
/// cast to text, which writes an interval as `interval_text` does, and bytes as the text they hold). A timestamp is written in its `timestampFormat`
/// (`texts` refuses one without it).
fn unwritable(t: &DataType, cast: bool) -> Option<&DataType> {
    use DataType::*;
    match t {
        List(f) => unwritable(f.data_type(), cast),
        Map(e, _) => unwritable(e.data_type(), cast),
        Struct(fs) => fs.iter().find_map(|f| unwritable(f.data_type(), cast)),
        Interval(IntervalUnit::MonthDayNano) | Binary | LargeBinary | BinaryView if cast => None,
        Null | Boolean | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Float32 | Float64 | Decimal128(..) | Date32 | Timestamp(..) | Utf8 | LargeUtf8 | Utf8View => None,
        t => Some(t),
    }
}

type Text<'a> = Box<dyn Fn(usize) -> Option<String> + 'a>;

/// A value's text inside an array, a struct or a map: `null` where it is NULL.
fn inner(t: &Text<'_>, i: usize) -> String {
    t(i).unwrap_or_else(|| "null".into())
}

/// Spark's text of an interval, as a cast to STRING writes it, and as it writes one inside a struct, an array or a map:
/// `INTERVAL 'y-m' YEAR TO MONTH` of its months alone, `INTERVAL 'd hh:mm:ss[.ffffff]' DAY TO SECOND` of its days and time
/// alone, else Spark's calendar text (`1 months 1 days 1 minutes 40.000001 seconds`), each part that isn't 0.
fn interval_text(i: IntervalMonthDayNano) -> String {
    const DAY: i128 = 86_400_000_000_000;
    const HOUR: i128 = 3_600_000_000_000;
    const MINUTE: i128 = 60_000_000_000;
    let (months, days, nanos) = (i64::from(i.months), i64::from(i.days), i64::from(i.nanoseconds));
    if days == 0 && nanos == 0 {
        let sign = if months < 0 { "-" } else { "" };
        return format!("INTERVAL '{sign}{}-{}' YEAR TO MONTH", months.abs() / 12, months.abs() % 12);
    }
    if months == 0 {
        let span = i128::from(days) * DAY + i128::from(nanos);
        let (sign, span) = (if span < 0 { "-" } else { "" }, span.abs());
        let rest = span % DAY;
        return format!("INTERVAL '{sign}{} {:02}:{:02}:{:02}{}' DAY TO SECOND", span / DAY, rest / HOUR, rest / MINUTE % 60, rest / 1_000_000_000 % 60, fraction(rest / 1000 % 1_000_000));
    }
    let micros = nanos / 1000;
    let mut out: Vec<String> = [(months / 12, "years"), (months % 12, "months"), (days, "days"), (micros / 3_600_000_000, "hours"), (micros / 60_000_000 % 60, "minutes")]
        .into_iter()
        .filter(|(v, _)| *v != 0)
        .map(|(v, unit)| format!("{v} {unit}"))
        .collect();
    let secs = micros % 60_000_000;
    if secs != 0 {
        let sign = if secs < 0 { "-" } else { "" };
        out.push(format!("{sign}{}{} seconds", secs.abs() / 1_000_000, fraction(i128::from(secs.abs() % 1_000_000))));
    }
    out.join(" ")
}

/// The fraction of a second in micro-seconds, as a text: `.001001`, `.5` (its trailing zeros dropped), or nothing for a whole
/// second.
fn fraction(micros: i128) -> String {
    match micros {
        0 => String::new(),
        m => format!(".{m:06}").trim_end_matches('0').to_string(),
    }
}

/// Each row's text of an array, as Spark's CSV writer has it (None where it is NULL; inside an array, a struct or a map,
/// `null`); a timestamp in the options' `timestampFormat`.
fn texts<'a>(a: &'a ArrayRef, o: &Options) -> Result<Text<'a>> {
    use datafusion::arrow::datatypes::*;
    macro_rules! shown {
        ($t:ty) => {{
            let p = a.as_primitive::<$t>();
            Box::new(move |r| p.is_valid(r).then(|| p.value(r).to_string()))
        }};
    }
    Ok(match a.data_type() {
        DataType::Null => Box::new(|_| None),
        DataType::Boolean => {
            let b = a.as_boolean();
            Box::new(move |r| b.is_valid(r).then(|| b.value(r).to_string()))
        }
        DataType::Int8 => shown!(Int8Type),
        DataType::Int16 => shown!(Int16Type),
        DataType::Int32 => shown!(Int32Type),
        DataType::Int64 => shown!(Int64Type),
        DataType::UInt8 => shown!(UInt8Type),
        DataType::UInt16 => shown!(UInt16Type),
        DataType::UInt32 => shown!(UInt32Type),
        DataType::UInt64 => shown!(UInt64Type),
        DataType::Float32 => {
            let p = a.as_primitive::<Float32Type>();
            Box::new(move |r| p.is_valid(r).then(|| java(p.value(r))))
        }
        DataType::Float64 => {
            let p = a.as_primitive::<Float64Type>();
            Box::new(move |r| p.is_valid(r).then(|| java(p.value(r))))
        }
        DataType::Decimal128(_, _) => {
            let p = a.as_primitive::<Decimal128Type>();
            Box::new(move |r| p.is_valid(r).then(|| p.value_as_string(r)))
        }
        DataType::Date32 => {
            let p = a.as_primitive::<Date32Type>();
            Box::new(move |r| p.is_valid(r).then(|| (NaiveDate::default() + chrono::Duration::days(i64::from(p.value(r)))).format("%Y-%m-%d").to_string()))
        }
        DataType::Utf8 => {
            let s = a.as_string::<i32>();
            Box::new(move |r| s.is_valid(r).then(|| s.value(r).to_string()))
        }
        DataType::LargeUtf8 => {
            let s = a.as_string::<i64>();
            Box::new(move |r| s.is_valid(r).then(|| s.value(r).to_string()))
        }
        DataType::Utf8View => {
            let s = a.as_string_view();
            Box::new(move |r| s.is_valid(r).then(|| s.value(r).to_string()))
        }
        DataType::Timestamp(..) => {
            let Some(pattern) = o.pattern.clone() else {
                return exec_err!("to_csv of a timestamp field: Spark writes it its own way; give it a timestampFormat, or cast it to text first");
            };
            let micros = datafusion::arrow::compute::cast(a, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
            let p = micros.as_primitive::<TimestampMicrosecondType>().clone();
            let tz = o.zone.unwrap_or_else(super::zones::utc);
            let rest = o.fraction;
            Box::new(move |r| {
                let text = p.is_valid(r).then(|| super::zones::pattern_text(p.value(r), &tz, &pattern)).flatten()?;
                Some(if rest { text + &fraction(p.value(r).rem_euclid(1_000_000).into()) } else { text })
            })
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            let b = datafusion::arrow::compute::cast(a, &DataType::Binary)?.as_binary::<i32>().clone();
            Box::new(move |r| b.is_valid(r).then(|| String::from_utf8_lossy(b.value(r)).into_owned()))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let p = a.as_primitive::<IntervalMonthDayNanoType>();
            Box::new(move |r| p.is_valid(r).then(|| interval_text(p.value(r))))
        }
        DataType::List(_) => {
            let l = a.as_list::<i32>();
            let values = texts(l.values(), o)?;
            let offsets = l.value_offsets();
            Box::new(move |r| l.is_valid(r).then(|| format!("[{}]", (offsets[r] as usize..offsets[r + 1] as usize).map(|i| inner(&values, i)).collect::<Vec<_>>().join(", "))))
        }
        DataType::Struct(_) => {
            let s = a.as_struct();
            let fields = s.columns().iter().map(|c| texts(c, o)).collect::<Result<Vec<_>>>()?;
            Box::new(move |r| s.is_valid(r).then(|| format!("{{{}}}", fields.iter().map(|f| inner(f, r)).collect::<Vec<_>>().join(", "))))
        }
        DataType::Map(..) => {
            let m = a.as_map();
            let (keys, values) = (texts(m.keys(), o)?, texts(m.values(), o)?);
            let offsets = m.value_offsets();
            Box::new(move |r| {
                m.is_valid(r).then(|| format!("{{{}}}", (offsets[r] as usize..offsets[r + 1] as usize).map(|i| format!("{} -> {}", inner(&keys, i), inner(&values, i))).collect::<Vec<_>>().join(", ")))
            })
        }
        other => return exec_err!("to_csv of a {} field: Spark writes it its own way, not matched here; cast it to text first", super::functions::spark_type(other)),
    })
}

/// One field's text as Spark's writer puts it in the line: trimmed of the white space around it (unless the options say
/// not), `""` for an empty text, quoted where it holds the separator, a quote or a line break, a quote in it as `\"`.
fn field(text: &str, o: &Options) -> String {
    if text.is_empty() {
        return "\"\"".into();
    }
    let mut t = text;
    if o.lead.unwrap_or(true) {
        t = t.trim_start_matches(|c: char| c <= ' ');
    }
    if o.trail.unwrap_or(true) {
        t = t.trim_end_matches(|c: char| c <= ' ');
    }
    if t.contains(o.sep.as_str()) || t.contains(['"', '\n', '\r']) {
        return format!("\"{}\"", t.replace('"', "\\\""));
    }
    t.to_string()
}

/// Spark's `to_csv(struct[, options])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkToCsv {
    signature: Signature,
}

impl SparkToCsv {
    pub(super) fn new() -> Self {
        SparkToCsv { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkToCsv {
    fn name(&self) -> &str {
        "spark_to_csv"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let types = match types {
            [s @ DataType::Struct(_)] => vec![s.clone()],
            [s @ DataType::Struct(_), m] => vec![s.clone(), options_type("to_csv", m)?],
            [t, ..] if types.len() <= 2 => return plan_err!("to_csv(struct[, options]) takes a struct (named_struct(…), F.struct(…)), not {}", super::functions::spark_type(t)),
            _ => return plan_err!("to_csv takes one or two arguments: to_csv(struct[, options])"),
        };
        if let Some(t) = unwritable(&types[0], false) {
            return plan_err!("to_csv of a {} field: Spark writes it its own way, not matched here; cast it to text first", super::functions::spark_type(t));
        }
        Ok(types)
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let o = options(args.args.get(1), "to_csv")?;
        let row = args.args[0].to_array(n)?;
        let row = row.as_struct();
        let fields = row.columns().iter().map(|c| texts(c, &o)).collect::<Result<Vec<_>>>()?;
        let line = |r: usize| fields.iter().map(|f| f(r).map_or_else(|| o.null_value.clone(), |t| field(&t, &o))).collect::<Vec<_>>().join(&o.sep);
        let out: StringArray = (0..n).map(|r| row.is_valid(r).then(|| line(r))).collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// Spark's `CAST(x AS STRING)` of a nested value or an interval, as `spark_cast_text` inside the cast (`CAST(spark_cast_text(x)
/// AS STRING)`, the turn's): a struct, an array or a map is Spark's text (`texts`, the writer `to_csv` uses: `{1, a}`, `[1,
/// null]`, `{k -> v}`, a timestamp as `2015-08-26 00:00:00`), an interval its `interval_text`; anything else is `x` itself,
/// which `simplify` hands back, so the cast around it is Pondra's own as before (its text casts, its name, its TRY_).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkCastText {
    signature: Signature,
}

impl SparkCastText {
    pub(super) fn new() -> Self {
        SparkCastText { signature: Signature::any(1, datafusion::logical_expr::Volatility::Immutable) }
    }
}

/// Whether a type is one Spark's cast writes as text of its own (`SparkCastText`): bytes, which it reads as UTF-8 (Pondra's
/// cast writes their hex), a date or a timestamp, whose far years are Java's, an interval, or a struct, an array or a map that
/// `unwritable` takes.
fn own_text(t: &DataType) -> bool {
    use DataType::*;
    matches!(t, Struct(_) | List(_) | Map(..) | Interval(IntervalUnit::MonthDayNano) | Binary | LargeBinary | BinaryView | Date32 | Timestamp(_, None)) && unwritable(t, true).is_none()
}

impl ScalarUDFImpl for SparkCastText {
    fn name(&self) -> &str {
        "spark_cast_text"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(types.to_vec())
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(if own_text(&types[0]) { DataType::Utf8 } else { types[0].clone() })
    }
    fn simplify(&self, args: Vec<datafusion::logical_expr::Expr>, info: &datafusion::logical_expr::simplify::SimplifyContext) -> Result<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        use datafusion::logical_expr::simplify::ExprSimplifyResult;
        match args.len() == 1 && info.get_data_type(&args[0]).is_ok_and(|t| !own_text(&t)) {
            true => Ok(ExprSimplifyResult::Simplified(args.into_iter().next().expect("one argument, checked above"))),
            false => Ok(ExprSimplifyResult::Original(args)),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let x = args.args[0].to_array(n)?;
        if !own_text(x.data_type()) {
            return Ok(ColumnarValue::Array(x));
        }
        if let Some(moments) = crate::moment_text::sparks(&x)? {
            return Ok(ColumnarValue::Array(moments));
        }
        // (a timestamp inside as Spark's cast writes it: Java's pattern read as the `timestampFormat` option is)
        let pattern = crate::dialect_fns::java_format("yyyy-MM-dd HH:mm:ss").map_err(|e| datafusion::common::DataFusionError::Internal(e.to_string()))?;
        let shown = texts(&x, &Options { pattern: Some(pattern), fraction: true, ..Options::default() })?;
        let out: StringArray = (0..n).map(|r| shown(r)).collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// A line's fields as Spark's reader cuts them: at the separator, outside quotes; `\"` and `""` in a quoted field are a
/// quote. A field that is empty (not quoted) or is the `nullValue` is None. The options' white space flags trim each
/// field first (both off by default, for reading).
fn cells(line: &str, o: &Options) -> Vec<Option<String>> {
    let (lead, trail, sep) = (o.lead.unwrap_or(false), o.trail.unwrap_or(false), o.sep.as_str());
    let mut out = vec![];
    let mut rest = line;
    loop {
        if lead {
            rest = rest.trim_start_matches(|c: char| c <= ' ');
        }
        let cell = if let Some(quoted) = rest.strip_prefix('"') {
            let mut cell = String::new();
            let mut chars = quoted.char_indices().peekable();
            let mut end = quoted.len();
            while let Some((i, c)) = chars.next() {
                match (c, chars.peek().map(|&(_, n)| n)) {
                    ('\\' | '"', Some('"')) => {
                        cell.push('"');
                        chars.next();
                    }
                    ('"', _) => {
                        end = i + 1;
                        break;
                    }
                    (c, _) => cell.push(c),
                }
            }
            rest = &quoted[end.min(quoted.len())..];
            let stop = rest.find(sep).unwrap_or(rest.len()); // (what follows the closing quote, up to the separator, kept)
            cell.push_str(&rest[..stop]);
            rest = &rest[stop..];
            Some(cell)
        } else {
            let stop = rest.find(sep).unwrap_or(rest.len());
            let mut cell = &rest[..stop];
            rest = &rest[stop..];
            if trail {
                cell = cell.trim_end_matches(|c: char| c <= ' ');
            }
            (!cell.is_empty()).then(|| cell.to_string())
        };
        out.push(cell.filter(|c| *c != o.null_value));
        match rest.strip_prefix(sep) {
            Some(more) => rest = more,
            None => return out,
        }
    }
}

/// Java's `Double.parseDouble` of a text (its white space around trimmed, a `d` or `f` at the end dropped), as Rust reads
/// it; None where Java wouldn't read a number.
fn java_number(text: &str) -> Option<&str> {
    let t = text.trim_matches(|c: char| c <= ' ');
    let t = t.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(t);
    (t.bytes().all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b)) && t.bytes().any(|b| b.is_ascii_digit())).then_some(t)
}

/// The options' `NaN`, `Inf` and `-Inf`, and Java's own `NaN` and `Infinity`.
fn special(text: &str, o: &Options) -> Option<f64> {
    match text {
        _ if text == o.nan => Some(f64::NAN),
        _ if text == o.pos_inf => Some(f64::INFINITY),
        _ if text == o.neg_inf => Some(f64::NEG_INFINITY),
        _ => match text.trim_matches(|c: char| c <= ' ') {
            "NaN" | "+NaN" | "-NaN" => Some(f64::NAN),
            "Infinity" | "+Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            _ => None,
        },
    }
}

/// A DOUBLE as Spark's reader reads it.
fn double(text: &str, o: &Options) -> Option<f64> {
    special(text, o).or_else(|| java_number(text)?.parse().ok())
}

/// A FLOAT as Spark's reader reads it (Java's `parseFloat`: its own nearest float, not a DOUBLE's).
fn float(text: &str, o: &Options) -> Option<f32> {
    special(text, o).map(|x| x as f32).or_else(|| java_number(text)?.parse().ok())
}

/// A whole number as Java's `Integer.parseInt` and `Long.parseLong` read it: a sign, then digits.
fn whole<T: std::str::FromStr>(text: &str) -> Option<T> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then(|| text.strip_prefix('+').unwrap_or(text).parse().ok()).flatten()
}

/// A field's value of type `t`: a typed NULL where there is none or it doesn't read as one (Spark's PERMISSIVE mode).
fn value(cell: Option<&str>, t: &DataType, o: &Options) -> ScalarValue {
    let Some(c) = cell else { return typed_null(t) };
    if let (DataType::Timestamp(..), true) = (t, o.zone.is_some() || o.pattern.is_some()) {
        return super::zones::field_timestamp(c, &o.zone.unwrap_or_else(super::zones::utc), o.pattern.as_deref()).unwrap_or_else(|| typed_null(t));
    }
    let v = match t {
        DataType::Utf8 => Some(ScalarValue::Utf8(Some(c.to_string()))),
        DataType::Int8 => whole(c).map(|x| ScalarValue::Int8(Some(x))),
        DataType::Int16 => whole(c).map(|x| ScalarValue::Int16(Some(x))),
        DataType::Int32 => whole(c).map(|x| ScalarValue::Int32(Some(x))),
        DataType::Int64 => whole(c).map(|x| ScalarValue::Int64(Some(x))),
        DataType::Float32 => float(c, o).map(|x| ScalarValue::Float32(Some(x))),
        DataType::Float64 => double(c, o).map(|x| ScalarValue::Float64(Some(x))),
        DataType::Boolean => match c.to_ascii_lowercase().as_str() {
            "true" => Some(ScalarValue::Boolean(Some(true))),
            "false" => Some(ScalarValue::Boolean(Some(false))),
            _ => None,
        },
        DataType::Decimal128(..) => ScalarValue::Utf8(Some(c.replace(',', ""))).cast_to(t).ok(), // (Spark's decimalParser drops the commas)
        _ => ScalarValue::Utf8(Some(c.to_string())).cast_to(t).ok(),
    };
    v.unwrap_or_else(|| typed_null(t))
}

/// Spark's `from_csv(text, schema[, options])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkFromCsv {
    signature: Signature,
}

impl SparkFromCsv {
    pub(super) fn new() -> Self {
        SparkFromCsv { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkFromCsv {
    fn name(&self) -> &str {
        "spark_from_csv"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x, s] if text(x) && text(s) => Ok(vec![DataType::Utf8, DataType::Utf8]),
            [x, s, m] if text(x) && text(s) => Ok(vec![DataType::Utf8, DataType::Utf8, options_type("from_csv", m)?]),
            [x, s, ..] if types.len() <= 3 => plan_err!("from_csv(csv, schema): csv and schema are strings, not {} and {}", super::functions::spark_type(x), super::functions::spark_type(s)),
            _ => plan_err!("from_csv takes two or three arguments: from_csv(csv, schema[, options])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!("from_csv's type is its schema's: return_field_from_args")
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let ddl = match args.scalar_arguments.get(1) {
            Some(Some(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)))) => s,
            _ => return plan_err!("from_csv(csv, schema): the schema is a literal, as Spark's: a DDL string ('a INT, b STRING'), or schema_of_csv of a literal"),
        };
        let fields = Ddl::parse(ddl).map_err(|e| datafusion::error::DataFusionError::Plan(format!("from_csv(csv, schema): {e}")))?;
        if let Some(f) = fields.iter().find(|f| matches!(f.data_type(), DataType::List(_) | DataType::Struct(_) | DataType::Map(..))) {
            return plan_err!("from_csv(csv, schema): CSV doesn't read the {} field {}, as Spark's doesn't: its fields are numbers, texts, booleans, dates and timestamps", super::functions::spark_type(f.data_type()), f.name());
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Struct(fields), true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let DataType::Struct(fields) = args.return_field.data_type().clone() else { return internal_err!("from_csv gives a struct") };
        let o = options(args.args.get(2), "from_csv")?;
        let n = args.number_rows;
        let text = args.args[0].to_array(n)?;
        let text = text.as_string::<i32>();
        let rows = (0..n).map(|r| text.is_valid(r).then(|| cells(text.value(r), &o))).collect::<Vec<_>>();
        let columns = fields
            .iter()
            .enumerate()
            .map(|(i, f)| -> Result<ArrayRef> {
                if n == 0 {
                    return Ok(new_empty_array(f.data_type()));
                }
                ScalarValue::iter_to_array(rows.iter().map(|row| value(row.as_ref().and_then(|c| c.get(i)?.as_deref()), f.data_type(), &o)))
            })
            .collect::<Result<Vec<_>>>()?;
        let valid = rows.iter().map(Option::is_some).collect::<Vec<_>>();
        Ok(ColumnarValue::Array(Arc::new(StructArray::try_new(fields, columns, Some(valid.into()))?)))
    }
}

/// The precision of a whole number as Java's `BigDecimal` reads it (Spark's `decimalParser`, the commas dropped), where its
/// scale is 0 and it has 38 digits or fewer: Spark infers it a `DECIMAL(p,0)`. None where it isn't one.
fn whole_decimal(text: &str) -> Option<u8> {
    let t = text.replace(',', "");
    let t = t.strip_prefix(['+', '-']).unwrap_or(&t);
    let (m, e) = match t.find(['e', 'E']) {
        Some(i) => (&t[..i], t[i + 1..].parse::<i64>().ok()?),
        None => (t, 0),
    };
    let (int, frac) = m.split_once('.').unwrap_or((m, ""));
    if (int.is_empty() && frac.is_empty()) || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) || frac.len() as i64 != e {
        return None; // (a fraction is a DOUBLE; a negative scale isn't a decimal Spark has)
    }
    let p = format!("{int}{frac}").trim_start_matches('0').len().max(1);
    (p <= 38).then_some(p as u8)
}

/// The type Spark's `CSVInferSchema.inferField` gives one field's text.
fn kind(v: &str, o: &Options) -> String {
    if whole::<i32>(v).is_some() {
        "INT".into()
    } else if whole::<i64>(v).is_some() {
        "BIGINT".into()
    } else if let Some(p) = whole_decimal(v) {
        format!("DECIMAL({p},0)")
    } else if double(v, o).is_some() {
        "DOUBLE".into()
    } else if is_date(v) {
        "DATE".into()
    } else if is_timestamp(v) {
        "TIMESTAMP".into()
    } else if v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("false") {
        "BOOLEAN".into()
    } else {
        "STRING".into()
    }
}

/// Spark's `schema_of_csv` of a line: its fields' types, as `STRUCT<_c0: INT, _c1: STRING>`.
fn schema_of(line: &str, o: &Options) -> String {
    let fields = cells(line, o).iter().enumerate().map(|(i, c)| format!("_c{i}: {}", c.as_deref().map_or_else(|| "STRING".into(), |c| kind(c, o)))).collect::<Vec<_>>();
    format!("STRUCT<{}>", fields.join(", "))
}

/// `schema_of_csv` of a line and its options' pairs (`xml::fold`'s).
pub(super) fn schema_text(line: &str, pairs: &[(String, String)]) -> Fallible<String> {
    Options::of(pairs).map(|o| schema_of(line, &o))
}

/// Spark's `schema_of_csv(csv[, options])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkSchemaOfCsv {
    signature: Signature,
}

impl SparkSchemaOfCsv {
    pub(super) fn new() -> Self {
        SparkSchemaOfCsv { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkSchemaOfCsv {
    fn name(&self) -> &str {
        "spark_schema_of_csv"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x] if text(x) => Ok(vec![DataType::Utf8]),
            [x, m] if text(x) => Ok(vec![DataType::Utf8, options_type("schema_of_csv", m)?]),
            [x, ..] if types.len() <= 2 => plan_err!("schema_of_csv(csv): csv is a string, not {}", super::functions::spark_type(x)),
            _ => plan_err!("schema_of_csv takes one or two arguments: schema_of_csv(csv[, options])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let o = options(args.args.get(1), "schema_of_csv")?;
        let line = match &args.args[0] {
            ColumnarValue::Scalar(ScalarValue::Utf8(x)) => x.clone(),
            ColumnarValue::Scalar(_) => None,
            ColumnarValue::Array(_) => return exec_err!("schema_of_csv(csv): the csv is a literal, as Spark's"),
        };
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(line.map(|l| schema_of(&l, &o)))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(pairs: &[(&str, &str)]) -> Options {
        Options::of(&pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Vec<_>>()).unwrap()
    }

    /// Spark's cast of a struct, an array or a map to text writes its values as `to_csv` does (`{2015-08-26 00:00:00}`,
    /// `[1, null, 3]`, `{a -> 1}`); a number is the text it was, and a text as it is.
    #[tokio::test]
    async fn a_cast_of_a_nested_value_to_text_is_spark_s() {
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        for (sql, want) in [
            ("SELECT spark_cast_text(named_struct('time', TIMESTAMP '2015-08-26 00:00:00'))", "{2015-08-26 00:00:00}"),
            ("SELECT spark_cast_text(make_array(TIMESTAMP '2015-08-26 01:02:03.5', NULL))", "[2015-08-26 01:02:03.5, null]"),
            ("SELECT spark_cast_text(make_array(X'61', X'ff'))", "[a, \u{fffd}]"),
            ("SELECT spark_cast_text(make_array(1, NULL, 3))", "[1, null, 3]"),
            ("SELECT spark_cast_text(map(make_array('a'), make_array(1)))", "{a -> 1}"),
            ("SELECT spark_cast_text(CAST(1 AS INT))", "1"),
            ("SELECT spark_cast_text('x')", "x"),
        ] {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            assert_eq!(datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap(), want, "{sql}");
        }
    }

    /// Spark's text of an interval as a cast writes it: the year-month form, the day-time one and the calendar text, a
    /// negative one with its sign (the INTERVAL forms' sign in front of the years, or of the days), and the same inside an array.
    #[test]
    fn a_cast_of_an_interval_to_text_is_spark_s() {
        let i = |m, d, n| IntervalMonthDayNano::new(m, d, n);
        let sec = 1_000_000_000;
        assert_eq!(interval_text(i(15, 0, 0)), "INTERVAL '1-3' YEAR TO MONTH");
        assert_eq!(interval_text(i(0, 0, 0)), "INTERVAL '0-0' YEAR TO MONTH");
        assert_eq!(interval_text(i(-11, 0, 0)), "INTERVAL '-0-11' YEAR TO MONTH");
        assert_eq!(interval_text(i(-15, 0, 0)), "INTERVAL '-1-3' YEAR TO MONTH");
        assert_eq!(interval_text(i(0, 1, 45_001_001_001_000)), "INTERVAL '1 12:30:01.001001' DAY TO SECOND");
        assert_eq!(interval_text(i(0, 2, 0)), "INTERVAL '2 00:00:00' DAY TO SECOND");
        assert_eq!(interval_text(i(0, -1, -45_001 * sec)), "INTERVAL '-1 12:30:01' DAY TO SECOND");
        assert_eq!(interval_text(i(0, 0, 500 * 1_000_000)), "INTERVAL '0 00:00:00.5' DAY TO SECOND");
        assert_eq!(interval_text(i(1211, 8, 45_001_001_001_000)), "100 years 11 months 8 days 12 hours 30 minutes 1.001001 seconds");
        assert_eq!(interval_text(i(1, 1, 100_000_001_000)), "1 months 1 days 1 minutes 40.000001 seconds");
        assert_eq!(interval_text(i(-1, 0, 0)), "INTERVAL '-0-1' YEAR TO MONTH");
        let list = ScalarValue::List(ScalarValue::new_list_nullable(&[ScalarValue::IntervalMonthDayNano(Some(i(0, 2, 0)))], &DataType::Interval(IntervalUnit::MonthDayNano))).to_array().unwrap();
        assert_eq!(texts(&list, &Options::default()).unwrap()(0).as_deref(), Some("[INTERVAL '2 00:00:00' DAY TO SECOND]"));
        // (a year-month or a day-time interval, and an interval a writer writes, stay as they were)
        assert!(unwritable(&DataType::Interval(IntervalUnit::MonthDayNano), false).is_some() && unwritable(&DataType::Interval(IntervalUnit::MonthDayNano), true).is_none());
        assert!(unwritable(&DataType::Interval(IntervalUnit::YearMonth), true).is_some());
    }

    #[test]
    fn to_csv_writes_as_spark_s_writer() {
        assert_eq!([1.0, 1.5, 1e7, 1e10, 0.001, 1.0e-4, -2.5e-5, 123456.789].map(java), ["1.0", "1.5", "1.0E7", "1.0E10", "0.001", "1.0E-4", "-2.5E-5", "123456.789"]);
        assert_eq!(java(0.1f32), "0.1"); // (a FLOAT's own shortest digits, not a DOUBLE's)
        let o = Options::default();
        assert_eq!(["Alice", "", "x,y", "q\"t", "  a b "].map(|t| field(t, &o)), ["Alice", "\"\"", "\"x,y\"", "\"q\\\"t\"", "a b"]);
        assert_eq!(field("a;b", &opts(&[("SEP", ";")])), "\"a;b\"");
        assert_eq!(field(" a ", &opts(&[("ignoreLeadingWhiteSpace", "false")])), " a");
        // (nested values as Spark's cast to text writes them)
        let row = ScalarValue::List(ScalarValue::new_list_nullable(&[ScalarValue::Int32(Some(1)), ScalarValue::Int32(None)], &DataType::Int32)).to_array().unwrap();
        assert_eq!(texts(&row, &Options::default()).unwrap()(0).as_deref(), Some("[1, null]"));
        // (a timestamp is written in its timestampFormat, which a writer with none refuses)
        let stamp = ScalarValue::TimestampMicrosecond(Some(0), None).to_array().unwrap();
        assert!(texts(&stamp, &Options::default()).is_err());
        assert_eq!(texts(&stamp, &opts(&[("timestampFormat", "dd/MM/yyyy")])).unwrap()(0).as_deref(), Some("01/01/1970"));
        assert!(Options::of(&[("quoteAll".to_string(), "true".to_string())]).is_err() && Options::of(&[("sep".to_string(), String::new())]).is_err());
    }

    #[test]
    fn from_csv_reads_as_spark_s_reader() {
        let s = |v: &[Option<&str>]| v.iter().map(|c| c.map(String::from)).collect::<Vec<_>>();
        let o = Options::default();
        assert_eq!(cells("1,2,3", &o), s(&[Some("1"), Some("2"), Some("3")]));
        assert_eq!(cells("1,2,", &o), s(&[Some("1"), Some("2"), None])); // (PySpark's docstring: the last NULL)
        assert_eq!(cells(r#"1,"x,y","q""t","q\"u""#, &o), s(&[Some("1"), Some("x,y"), Some("q\"t"), Some("q\"u")]));
        assert_eq!(cells("   abc", &opts(&[("ignoreLeadingWhiteSpace", "true")])), s(&[Some("abc")]));
        assert_eq!(cells("1;2", &opts(&[("delimiter", ";")])), s(&[Some("1"), Some("2")]));
        assert_eq!(cells("", &o), s(&[None]));
        assert_eq!(cells("NA,\"\",x ", &opts(&[("nullValue", "NA"), ("ignoreTrailingWhiteSpace", "true")])), s(&[None, Some(""), Some("x")])); // (a quoted empty text isn't the nullValue)
        assert_eq!((whole::<i32>("+7"), whole::<i32>(" 7"), whole::<i32>("3000000000"), whole::<i64>("-3000000000")), (Some(7), None, None, Some(-3_000_000_000)));
        assert_eq!((double(" 1.5 ", &o), double("1e3", &o), double("2d", &o), double("Inf", &o), double("inf", &o), double("x", &o)), (Some(1.5), Some(1000.0), Some(2.0), Some(f64::INFINITY), None, None));
        assert_eq!(float("0.1", &o), Some(0.1f32));
        assert_eq!(value(Some("1,234"), &DataType::Decimal128(10, 0), &o), ScalarValue::Decimal128(Some(1234), 10, 0));
        assert_eq!(value(Some("x"), &DataType::Int32, &o), ScalarValue::Int32(None));
        assert_eq!(value(Some("TRUE"), &DataType::Boolean, &o), ScalarValue::Boolean(Some(true)));
    }

    #[test]
    fn from_csv_reads_a_timestamp_in_the_time_zone_option() {
        let micros = |s: &str| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").unwrap().and_utc().timestamp_micros();
        let ts = DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None);
        let zoned = opts(&[("timeZone", "America/Los_Angeles")]);
        assert_eq!(value(Some("2024-01-01 10:00:00"), &ts, &zoned), ScalarValue::TimestampMicrosecond(Some(micros("2024-01-01 18:00:00")), None)); // (PST, -08:00)
        assert_eq!(value(Some("2024-01-01 10:00:00"), &ts, &opts(&[])), ScalarValue::TimestampMicrosecond(Some(micros("2024-01-01 10:00:00")), None));
        assert_eq!(value(Some("2024-01-01T10:00:00+02:00"), &ts, &zoned), ScalarValue::TimestampMicrosecond(Some(micros("2024-01-01 08:00:00")), None)); // (its own offset)
        assert_eq!(value(Some("x"), &ts, &zoned), ScalarValue::TimestampMicrosecond(None, None));
        // (from_csv('26/08/2015', 'time Timestamp', map('timestampFormat', 'dd/MM/yyyy')) is {2015-08-26 00:00:00})
        assert_eq!(value(Some("26/08/2015"), &ts, &opts(&[("timestampFormat", "dd/MM/yyyy")])), ScalarValue::TimestampMicrosecond(Some(micros("2015-08-26 00:00:00")), None));
        assert_eq!(value(Some("26/08/2015"), &ts, &opts(&[("timestampFormat", "yyyy-MM-dd")])), ScalarValue::TimestampMicrosecond(None, None));
        assert!(Options::of(&[("timeZone".to_string(), "Mars/Olympus".to_string())]).unwrap_err().contains("the option timeZone is a zone, not Mars/Olympus"));
    }

    #[test]
    fn schema_of_csv_infers_as_spark_does() {
        let o = Options::default();
        // (PySpark's docstrings)
        assert_eq!(schema_of("1|a|true", &opts(&[("sep", "|")])), "STRUCT<_c0: INT, _c1: STRING, _c2: BOOLEAN>");
        assert_eq!(schema_of("1||true", &opts(&[("sep", "|")])), "STRUCT<_c0: INT, _c1: STRING, _c2: BOOLEAN>");
        assert_eq!(schema_of("\"1\",\"a\",\"true\"", &o), "STRUCT<_c0: INT, _c1: STRING, _c2: BOOLEAN>");
        // (each step of Spark's inference)
        assert_eq!(schema_of("3000000000,12345678901234567890,1.5,Inf,2020-01-31,2020-01-31 10:00:00,x y", &o),
                   "STRUCT<_c0: BIGINT, _c1: DECIMAL(20,0), _c2: DOUBLE, _c3: DOUBLE, _c4: DATE, _c5: TIMESTAMP, _c6: STRING>");
        assert_eq!(schema_of("NaN;1e3;1.;-Infinity;FALSE;1,000", &opts(&[("sep", ";")])), "STRUCT<_c0: DOUBLE, _c1: DOUBLE, _c2: DECIMAL(1,0), _c3: DOUBLE, _c4: BOOLEAN, _c5: DECIMAL(4,0)>");
        assert_eq!(whole_decimal(&"9".repeat(39)), None);
        assert_eq!(schema_text("1", &[("nope".to_string(), "x".to_string())]).unwrap_err(), "the option nope isn't read here: sep, ignoreLeadingWhiteSpace, ignoreTrailingWhiteSpace, nullValue, nanValue, positiveInf, negativeInf, timestampFormat and timeZone are");
    }
}
