//! Spark's `to_csv` and `from_csv`, as `spark_to_csv` and `spark_from_csv` (Pondra's own SQL keeps the names free; Spark
//! SQL's and `F`'s are these, through `Spark::names`), so both doors answer by one rule (12-01 audit M2), with the
//! defaults Spark's CSV options have: a comma between fields, `"` to quote one, `\` to escape a quote inside it.
use chrono::NaiveDate;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// `to_csv(struct[, sep])`: the struct's fields as one line of CSV, as Spark's writer writes them by default. A NULL field
/// is nothing and an empty text `""`; a text is trimmed of the whitespace around it, and quoted where it holds the
/// separator, a quote or a line break, a quote in it escaped as `\"`. Numbers, booleans and dates are written as Spark
/// writes them (a DOUBLE as Java prints it: `1.0E10`), and an array as `[1, 2, null]`. A NULL struct is NULL. A timestamp,
/// a map or a struct inside is refused by name: Spark writes those its own ways, not matched here.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkToCsv {
    signature: Signature,
}

impl SparkToCsv {
    pub(super) fn new() -> Self {
        SparkToCsv { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

/// A float as Java's `Double.toString` (and `Float.toString`) prints it: plain from 10^-3 up to 10^7, with a `.0` where it
/// is whole, else as `1.0E10`; the shortest digits that read back as the same value.
fn java<F: std::fmt::Display + std::fmt::LowerExp + Into<f64> + Copy>(x: F) -> String {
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

type Text<'a> = Box<dyn Fn(usize) -> Option<String> + 'a>;

/// Each row's text of an array, as Spark's CSV writer has it (None where it is NULL), or why its type isn't matched.
fn texts(a: &ArrayRef) -> Result<Text<'_>> {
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
        DataType::List(_) => {
            let l = a.as_list::<i32>();
            let inner = texts(l.values())?;
            let offsets = l.value_offsets();
            Box::new(move |r| {
                l.is_valid(r).then(|| format!("[{}]", (offsets[r] as usize..offsets[r + 1] as usize).map(|i| inner(i).unwrap_or_else(|| "null".into())).collect::<Vec<_>>().join(", ")))
            })
        }
        other => return plan_err!("to_csv of a {other} field: Spark writes it its own way, not matched here; cast it to text first"),
    })
}

/// One field's text as Spark's writer puts it in the line (`""` for an empty text, quoted and escaped where it must be).
fn field(text: &str, sep: &str) -> String {
    let t = text.trim_matches(|c: char| c <= ' '); // (Spark's ignoreLeadingWhiteSpace and ignoreTrailingWhiteSpace, on for writing)
    if text.is_empty() {
        return "\"\"".into();
    }
    if t.contains(sep) || t.contains(['"', '\n', '\r']) {
        return format!("\"{}\"", t.replace('"', "\\\""));
    }
    t.to_string()
}

/// Why Spark SQL's options map (`map('sep', ';')`) is refused: its CSV options are its own, not matched here.
const OPTIONS: &str = "Spark SQL's CSV options (map(…)) aren't read here: the separator is the call's last argument as a text, as in from_csv(t, 'a INT', ';')";

/// The separator of a call's second (to_csv) or third (from_csv) argument: a literal text, `,` without one.
fn separator(args: &ScalarFunctionArgs, at: usize, name: &str) -> Result<String> {
    match args.args.get(at) {
        None => Ok(",".into()),
        Some(ColumnarValue::Scalar(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)))) if !s.is_empty() => Ok(s.clone()),
        Some(_) => exec_err!("{name}: its separator is a literal text, ',' or ';'"),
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
        match types {
            [DataType::Struct(_)] => Ok(types.to_vec()),
            [DataType::Struct(_), DataType::Map(..)] => plan_err!("{OPTIONS}"),
            [DataType::Struct(_), _] => Ok(vec![types[0].clone(), DataType::Utf8]),
            [t, ..] if !matches!(t, DataType::Struct(_)) => plan_err!("to_csv takes a struct (named_struct(…), F.struct(…)), not {t}"),
            _ => plan_err!("to_csv takes a struct, and a separator: to_csv(struct[, sep])"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let sep = separator(&args, 1, "to_csv")?;
        let row = args.args[0].to_array(n)?;
        let row = row.as_struct();
        let fields = row.columns().iter().map(texts).collect::<Result<Vec<_>>>()?;
        let out: StringArray = (0..n)
            .map(|r| row.is_valid(r).then(|| fields.iter().map(|f| f(r).map_or(String::new(), |t| field(&t, &sep))).collect::<Vec<_>>().join(&sep)))
            .collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// `from_csv(text, schema[, sep[, ignoreLeadingWhiteSpace]])`: a line of CSV as a struct of the schema's fields (a DDL text:
/// `a INT, b STRING`, or `STRUCT<a: INT, b: STRING>`), read as Spark's reader reads it by default. A quoted field keeps its
/// separators, a `\"` or a `""` in it being a quote; an empty field is NULL, and so is one that doesn't read as its type
/// (INT, BIGINT, DOUBLE, BOOLEAN or STRING), or one past the line's end. NULL text is NULL. The schema is a literal.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkFromCsv {
    signature: Signature,
}

impl SparkFromCsv {
    pub(super) fn new() -> Self {
        SparkFromCsv { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

/// A schema's fields, from its DDL text.
fn schema(text: &str) -> Result<Fields> {
    let body = text.trim();
    let body = match body.get(..7) {
        Some(head) if head.eq_ignore_ascii_case("STRUCT<") && body.ends_with('>') => &body[7..body.len() - 1],
        _ => body,
    };
    body.split(',')
        .map(|part| {
            let (name, kind) = match part.split_once(':') {
                Some(pair) => pair,
                None => part.trim().split_once(char::is_whitespace).unwrap_or((part, "")),
            };
            let name = name.trim().trim_matches('`');
            let t = match kind.trim().to_ascii_uppercase().as_str() {
                "INT" | "INTEGER" => DataType::Int32,
                "BIGINT" | "LONG" => DataType::Int64,
                "DOUBLE" => DataType::Float64,
                "BOOLEAN" => DataType::Boolean,
                "STRING" => DataType::Utf8,
                "" => return plan_err!("from_csv(…, '{text}'): a field is a name and a type, as 'a INT'"),
                other => return plan_err!("from_csv(…, '{text}'): the types are INT, BIGINT, DOUBLE, BOOLEAN and STRING; {other} isn't matched here"),
            };
            if name.is_empty() {
                return plan_err!("from_csv(…, '{text}'): a field is a name and a type, as 'a INT'");
            }
            Ok(Arc::new(Field::new(name, t, true)))
        })
        .collect::<Result<Vec<_>>>()
        .map(Fields::from)
}

/// A line's fields as Spark's reader cuts them: at the separator, outside quotes; `\"` and `""` in a quoted field a quote.
/// An empty field is None; `lead` drops each field's leading whitespace first.
fn cells(line: &str, sep: &str, lead: bool) -> Vec<Option<String>> {
    let mut out = vec![];
    let mut rest = line;
    loop {
        if lead {
            rest = rest.trim_start_matches(|c: char| c <= ' ');
        }
        let mut cell = String::new();
        if let Some(quoted) = rest.strip_prefix('"') {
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
        } else {
            let stop = rest.find(sep).unwrap_or(rest.len());
            cell.push_str(&rest[..stop]);
            rest = &rest[stop..];
        }
        out.push((!cell.is_empty()).then_some(cell));
        match rest.strip_prefix(sep) {
            Some(more) => rest = more,
            None => return out,
        }
    }
}

/// A DOUBLE as Java's `Double.parseDouble` reads it, with Spark's `NaN`, `Inf` and `-Inf`.
fn double(text: &str) -> Option<f64> {
    let t = text.trim_matches(|c: char| c <= ' ');
    match t {
        "NaN" => return Some(f64::NAN),
        "Inf" | "Infinity" | "+Infinity" => return Some(f64::INFINITY),
        "-Inf" | "-Infinity" => return Some(f64::NEG_INFINITY),
        _ => {}
    }
    let t = t.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(t);
    (t.bytes().all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b)) && t.bytes().any(|b| b.is_ascii_digit())).then(|| t.parse().ok()).flatten()
}

/// A whole number as Java's `Integer.parseInt` and `Long.parseLong` read it: a sign, then digits.
fn whole<T: std::str::FromStr>(text: &str) -> Option<T> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then(|| text.strip_prefix('+').unwrap_or(text).parse().ok()).flatten()
}

impl ScalarUDFImpl for SparkFromCsv {
    fn name(&self) -> &str {
        "spark_from_csv"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types.len() {
            3 if matches!(types[2], DataType::Map(..)) => plan_err!("{OPTIONS}"),
            2 | 3 => Ok(vec![DataType::Utf8; types.len()]),
            4 => Ok(vec![DataType::Utf8, DataType::Utf8, DataType::Utf8, DataType::Boolean]),
            _ => plan_err!("from_csv takes a text and its schema: from_csv(text, 'a INT, b STRING')"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        plan_err!("from_csv's type is its schema's: return_field_from_args")
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        match args.scalar_arguments.get(1) {
            Some(Some(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)))) => {
                Ok(Arc::new(Field::new(self.name(), DataType::Struct(schema(s)?), true)))
            }
            _ => plan_err!("from_csv(text, schema): the schema is a literal DDL text, 'a INT, b STRING'"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let DataType::Struct(fields) = args.return_field.data_type() else { return exec_err!("from_csv: its schema's struct") };
        let sep = separator(&args, 2, "from_csv")?;
        let lead = match args.args.get(3) {
            Some(ColumnarValue::Scalar(ScalarValue::Boolean(b))) => b.unwrap_or(false),
            None => false,
            Some(_) => return exec_err!("from_csv: ignoreLeadingWhiteSpace is a literal true or false"),
        };
        let text = args.args[0].to_array(n)?;
        let text = text.as_string::<i32>();
        let rows = (0..n).map(|r| text.is_valid(r).then(|| cells(text.value(r), &sep, lead))).collect::<Vec<_>>();
        let cell = |i: usize| rows.iter().map(move |row| row.as_ref().and_then(|c| c.get(i).cloned().flatten()));
        let columns = fields
            .iter()
            .enumerate()
            .map(|(i, f)| -> ArrayRef {
                match f.data_type() {
                    DataType::Int32 => Arc::new(cell(i).map(|c| c.and_then(|c| whole::<i32>(&c))).collect::<Int32Array>()),
                    DataType::Int64 => Arc::new(cell(i).map(|c| c.and_then(|c| whole::<i64>(&c))).collect::<Int64Array>()),
                    DataType::Float64 => Arc::new(cell(i).map(|c| c.and_then(|c| double(&c))).collect::<Float64Array>()),
                    DataType::Boolean => Arc::new(cell(i).map(|c| c.and_then(|c| match c.to_ascii_lowercase().as_str() { "true" => Some(true), "false" => Some(false), _ => None })).collect::<BooleanArray>()),
                    _ => Arc::new(cell(i).collect::<StringArray>()),
                }
            })
            .collect::<Vec<_>>();
        let valid = rows.iter().map(Option::is_some).collect::<Vec<_>>();
        Ok(ColumnarValue::Array(Arc::new(StructArray::try_new(fields.clone(), columns, Some(valid.into()))?)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn to_csv_writes_as_spark_s_writer() {
        assert_eq!([1.0, 1.5, 1e7, 1e10, 0.001, 1.0e-4, -2.5e-5, 123456.789].map(java), ["1.0", "1.5", "1.0E7", "1.0E10", "0.001", "1.0E-4", "-2.5E-5", "123456.789"]);
        assert_eq!(java(0.1f32), "0.1"); // (a FLOAT's own shortest digits, not a DOUBLE's)
        assert_eq!([field("Alice", ","), field("", ","), field("x,y", ","), field("q\"t", ","), field("  a b ", ","), field("a;b", ";")], ["Alice", "\"\"", "\"x,y\"", "\"q\\\"t\"", "a b", "\"a;b\""]);
    }

    #[test]
    fn from_csv_reads_as_spark_s_reader() {
        let s = |v: &[Option<&str>]| v.iter().map(|c| c.map(String::from)).collect::<Vec<_>>();
        assert_eq!(cells("1,2,3", ",", false), s(&[Some("1"), Some("2"), Some("3")]));
        assert_eq!(cells("1,2,", ",", false), s(&[Some("1"), Some("2"), None])); // (PySpark's docstring: the last NULL)
        assert_eq!(cells(r#"1,"x,y","q""t","q\"u""#, ",", false), s(&[Some("1"), Some("x,y"), Some("q\"t"), Some("q\"u")]));
        assert_eq!(cells("   abc", ",", true), s(&[Some("abc")]));
        assert_eq!(cells("1;2", ";", false), s(&[Some("1"), Some("2")]));
        assert_eq!(cells("", ",", false), s(&[None]));
        assert_eq!((whole::<i32>("+7"), whole::<i32>(" 7"), whole::<i32>("3000000000"), whole::<i64>("-3000000000")), (Some(7), None, None, Some(-3_000_000_000)));
        assert_eq!((double(" 1.5 "), double("1e3"), double("2d"), double("Inf"), double("inf"), double("x")), (Some(1.5), Some(1000.0), Some(2.0), Some(f64::INFINITY), None, None));
        let f = schema("STRUCT<_c0: INT, `b`: STRING>").unwrap();
        assert_eq!((f[0].name().as_str(), f[0].data_type(), f[1].name().as_str()), ("_c0", &DataType::Int32, "b"));
        assert_eq!(schema("a int, b Long, c double, d boolean").unwrap().iter().map(|f| f.data_type().clone()).collect::<Vec<_>>(), [DataType::Int32, DataType::Int64, DataType::Float64, DataType::Boolean]);
        assert!(schema("a DATE").is_err() && schema("a").is_err());
    }
}
