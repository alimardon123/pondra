//! A table's partition spec (`partition_by`; ADR-029 §6, step 5 I3): fields separated by commas, each a column as it
//! is or one of Iceberg's transforms of one: `year`, `month`, `day` or `hour` of a time, `bucket(n, c)` (Iceberg's
//! own hash, so a published table and an attached one agree) and `truncate(w, c)`. Its columns are stored names.
//!
//! Each file holds one value of every field: its part (`DataFile::part`), each field's value as text. Several are
//! joined by `/`, each with `%` and `/` escaped; one is as it is, as lakes written before name it.
use anyhow::{anyhow, bail, ensure, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int32Array, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{cast, concat_batches, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Int32Type, Int64Type, Schema, TimeUnit};
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::functions::datetime::expr_fn::date_trunc;
use datafusion::functions::unicode::expr_fn::substring;
use datafusion::logical_expr::execution_props::ExecutionProps;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{lit, ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr::create_physical_expr;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use crate::text::{items, listed, unquoted};

/// What a field takes of its column.
#[derive(Debug, Clone, PartialEq)]
pub enum Transform {
    Identity,
    Time(&'static str), // year, month, day or hour
    Bucket(u32),
    Truncate(u32),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub transform: Transform,
    pub column: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Spec {
    pub fields: Vec<Field>,
}

const WORDS: &str = "PARTITION BY: columns, each as it is, year, month, day or hour(a time), bucket(n, a column) or truncate(w, a number or text column)";

impl Spec {
    pub fn parse(text: &str) -> Result<Spec> {
        let fields = crate::text::items(text).into_iter().map(field).collect::<Result<Vec<_>>>()?;
        ensure!(!fields.is_empty(), "{WORDS}");
        Ok(Spec { fields })
    }

    /// Its columns, each once.
    pub fn columns(&self) -> Vec<&str> {
        let mut out: Vec<&str> = vec![];
        for f in &self.fields {
            if !out.contains(&f.column.as_str()) {
                out.push(&f.column);
            }
        }
        out
    }

    /// Every field names a column of `columns` (name, Arrow type as text) its transform takes, once.
    pub fn check(&self, columns: &[(String, String)]) -> Result<()> {
        for (i, f) in self.fields.iter().enumerate() {
            let t = columns.iter().find(|(n, _)| *n == f.column).map(|(_, t)| t.as_str()).ok_or_else(|| anyhow!("{WORDS}: {} is not a column of the table", f.column))?;
            let (int, time, clock, text, bytes, decimal) = (
                matches!(t, "Int8" | "Int16" | "Int32" | "Int64"),
                t.starts_with("Timestamp") || t.starts_with("Date"),
                t.starts_with("Time32") || t.starts_with("Time64"),
                matches!(t, "Utf8" | "LargeUtf8" | "Utf8View"),
                matches!(t, "Binary" | "LargeBinary" | "BinaryView"),
                t.starts_with("Decimal128"),
            );
            let fits = match f.transform {
                Transform::Identity => !t.starts_with("Struct(") && !t.starts_with("Map("), // (a part is named by its value's text: a FILE's struct has none to name it by)
                Transform::Time(_) => time,
                Transform::Bucket(_) => int || (time && t != "Date64") || clock || text || bytes || decimal, // (a date in milliseconds has no bucket in Iceberg)
                Transform::Truncate(_) => int || text || decimal,
            };
            ensure!(fits, "{WORDS}: {} is a {t}", f.column);
            ensure!(!self.fields[..i].contains(f), "{WORDS}: {} is there twice", text_of(f));
        }
        Ok(())
    }
}

/// `text` with its columns named by `name` (SQL's names to stored ones, or back), as `Spec::parse` reads it.
pub fn renamed(text: &str, name: impl Fn(&str) -> String) -> String { written(text, |c| listed(&name(c))) }

/// `text` with each column written as `name` writes it (`ident`: in quotes where SQL needs them, as SHOW CREATE writes it):
/// `day(ts), bucket(16, id)`. A text that doesn't parse comes back as it is.
pub fn written(text: &str, name: impl Fn(&str) -> String) -> String {
    match Spec::parse(text) {
        Ok(s) => s.fields.into_iter().map(|f| text_of(&Field { column: name(&f.column), ..f })).collect::<Vec<_>>().join(", "),
        Err(_) => text.to_string(),
    }
}

fn field(text: &str) -> Result<Field> {
    // (a call, or a column: a quoted name may hold a parenthesis)
    let Some((name, rest)) = text.split_once('(').filter(|(name, _)| !name.contains('"')) else {
        return Ok(Field { transform: Transform::Identity, column: unquoted(text) });
    };
    let args = items(rest.strip_suffix(')').ok_or_else(|| anyhow!("{WORDS}"))?);
    let width = |n: &str| n.parse::<u32>().ok().filter(|n| (1..=i32::MAX as u32).contains(n)).ok_or_else(|| anyhow!("{WORDS}: {n} is not a positive whole number"));
    let transform = match (name.trim().to_ascii_lowercase().as_str(), args.len()) {
        ("year", 1) => Transform::Time("year"),
        ("month", 1) => Transform::Time("month"),
        ("day", 1) => Transform::Time("day"),
        ("hour", 1) => Transform::Time("hour"),
        ("bucket", 2) => Transform::Bucket(width(args[0])?),
        ("truncate", 2) => Transform::Truncate(width(args[0])?),
        // (Postgres's, which has a table for each partition. LIST's word comes as the aggregate `list` is)
        ("range", _) => bail!("PARTITION BY RANGE is Postgres's, with a table for each range: here one table keeps every row, and its files are parted by PARTITION BY (month(at)), or (at) for each value"),
        ("list" | "array_agg", _) => bail!("PARTITION BY LIST is Postgres's, with a table for each list: here one table keeps every row, and its files are parted by PARTITION BY (region)"),
        ("hash", _) => bail!("PARTITION BY HASH is Postgres's, with a table for each remainder: here one table keeps every row, and its files are parted by PARTITION BY (bucket(16, id))"),
        _ => bail!("{WORDS}: not {text}"),
    };
    Ok(Field { transform, column: unquoted(args[args.len() - 1]) })
}

pub fn text_of(f: &Field) -> String {
    match f.transform {
        Transform::Identity => f.column.clone(),
        Transform::Time(u) => format!("{u}({})", f.column),
        Transform::Bucket(n) => format!("bucket({n}, {})", f.column),
        Transform::Truncate(w) => format!("truncate({w}, {})", f.column),
    }
}

/// A field as an expression over a table of its column of type `t`: the operation each transform names, over the column.
fn expr(f: &Field, t: &DataType) -> Result<Expr> {
    let c = Expr::Column(Column::new_unqualified(&f.column)); // (not `col`: that parses dots and lowers case)
    Ok(match (&f.transform, t) {
        (Transform::Identity, _) => c,
        (Transform::Time(unit), _) => date_trunc(lit(*unit), c),
        (Transform::Bucket(n), _) => bucket(*n, c),
        (Transform::Truncate(w), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => substring(c, lit(1i64), lit(*w as i64)),
        (Transform::Truncate(w), DataType::Decimal128(p, s)) => {
            // (Iceberg's width is of the unscaled value: 50 at two places is 0.50; a negative scale is taken as none)
            truncate(c, width_at(*w, *p, (*s).max(0))?)
        }
        (Transform::Truncate(w), _) => truncate(c, lit(*w as i64)),
    })
}

/// `pondra_bucket(n, c)`: Iceberg's bucket of `c`, `n` an Int64 as a number in SQL is.
fn bucket(n: u32, c: Expr) -> Expr {
    ScalarUDF::new_from_impl(Bucket { signature: Signature::any(2, Volatility::Immutable) }).call(vec![lit(n as i64), c])
}

/// `c` less its remainder by `w`, with the remainder taken non-negative so a negative value rounds down.
fn truncate(c: Expr, w: Expr) -> Expr {
    let remainder = ((c.clone() % w.clone()) + w.clone()) % w;
    c - remainder
}

/// A width as a literal of a decimal column's type (precision `p`, scale `s`). The width is the unscaled value, so it has
/// to fit `p` digits, as in a CAST of it.
fn width_at(w: u32, p: u8, s: i8) -> Result<Expr> {
    ensure!((w as i128) < 10i128.pow(p as u32), "truncate({w}) is wider than DECIMAL({p}, {s})");
    Ok(Expr::Literal(ScalarValue::Decimal128(Some(w as i128), p, s), None))
}

/// What a part says for a NULL.
const NULL: &str = "null";

/// A value's text as its part has it: the text itself, but one that reads as a NULL's (`null`, whatever backslashes stand
/// before it) has a backslash more.
fn named(v: Option<&str>) -> Cow<'_, str> {
    match v {
        None => NULL.into(),
        Some(v) if v.trim_start_matches('\\') == NULL => format!("\\{v}").into(),
        Some(v) => v.into(),
    }
}

/// A file's part: its fields' values as text (`named`), several joined by `/` with `%` and `/` escaped.
fn part(values: &[Option<&str>]) -> String {
    match values {
        [one] => named(*one).into_owned(),
        _ => values.iter().map(|v| named(*v).replace('%', "%25").replace('/', "%2F")).collect::<Vec<_>>().join("/"),
    }
}

/// A part's values, one a field of a spec of `n`, None for a NULL: `part` read back. (A file written before a text of `null` had
/// a name of its own, 0.91, may hold both under a NULL's.)
pub fn values(part: &str, n: usize) -> Vec<Option<String>> {
    let read = |v: &str| match v.strip_prefix('\\') {
        Some(rest) if rest.trim_start_matches('\\') == NULL => Some(rest.to_string()),
        _ => (v != NULL).then(|| v.to_string()),
    };
    match n {
        1 => vec![read(part)],
        _ => part.split('/').map(|v| read(&v.replace("%2F", "/").replace("%25", "%"))).collect(),
    }
}

/// A partitioned table's rows, one group per part (`day(ts)`: the day, `col`: the value).
pub fn split(spec: &str, batches: Vec<RecordBatch>) -> Result<Vec<(String, Vec<RecordBatch>)>> {
    let Some(first) = batches.first() else { return Ok(vec![]) };
    let spec = Spec::parse(spec)?;
    let all = concat_batches(&first.schema(), &batches)?;
    group(&spec, &all, &field_values(&spec, &all)?)
}

/// Each field's value over `all`, one array of its rows: its expression, coerced to its column's type as a query's is and
/// evaluated on the batch. No SQL and no session: a query here would build DataFusion's SQL planner once more in this crate.
fn field_values(spec: &Spec, all: &RecordBatch) -> Result<Vec<ArrayRef>> {
    let df = DFSchema::try_from(all.schema().as_ref().clone())?;
    let simplifier = ExprSimplifier::new(SimplifyContext::builder().with_schema(Arc::new(df.clone())).build());
    spec.fields.iter().map(|f: &Field| -> Result<ArrayRef> {
        let t = all.schema().field_with_name(&f.column)?.data_type().clone();
        let e = simplifier.coerce(expr(f, &t)?, &df)?;
        let physical = create_physical_expr(&e, &df, &ExecutionProps::new(), &Default::default())?;
        Ok(physical.evaluate(all)?.into_array(all.num_rows())?)
    }).collect()
}

/// `all`'s rows in groups by their parts, each field's value (`values`, one array per field) as its text.
fn group(spec: &Spec, all: &RecordBatch, values: &[ArrayRef]) -> Result<Vec<(String, Vec<RecordBatch>)>> {
    // (a value whose storage isn't its text, an INET's bytes, is its part as its type shows it: `column_types::show_of`)
    let shows: Vec<_> = spec.fields.iter().map(|f| match f.transform {
        Transform::Identity => all.schema().field_with_name(&f.column).ok().and_then(crate::column_types::show_of),
        _ => None,
    }).collect();
    let texts = values.iter().zip(&shows).map(|(c, show)| match show {
        Some(show) => show(c),
        None => Ok(cast(c, &DataType::Utf8)?),
    }).collect::<Result<Vec<_>>>()?;
    let mut groups: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    for row in 0..all.num_rows() {
        let each: Vec<Option<&str>> = texts.iter().map(|t| { let t = t.as_string::<i32>(); t.is_valid(row).then(|| t.value(row)) }).collect();
        groups.entry(part(&each)).or_default().push(row as u32);
    }
    groups.into_iter().map(|(p, rows)| Ok((p, vec![take_record_batch(all, &UInt32Array::from(rows))?]))).collect()
}

/// Which parts a scan with `filters` may read, as a test of a file's part. A bucket field whose column the filters pin
/// to values (`c = v`, `c IN (…)`) keeps the parts of those values' buckets. Ranges prune every other field, since a file
/// of one day or one value has narrow ones; a bucket isn't in order with its column, so only the part says. `name`: a
/// stored column's name as the filters and `schema` say it. None: nothing to skip.
pub fn wanted(spec: &str, filters: &[Expr], name: impl Fn(&str) -> Option<String>, schema: &Schema) -> Option<Box<dyn Fn(&str) -> bool + Send + Sync>> {
    let spec = Spec::parse(spec).ok()?;
    let n = spec.fields.len();
    let mut need: Vec<(usize, HashSet<String>)> = vec![];
    for (i, f) in spec.fields.iter().enumerate() {
        let Transform::Bucket(n) = f.transform else { continue };
        let Some(col) = name(&f.column) else { continue };
        let Ok(t) = schema.field_with_name(&col).map(|f| f.data_type().clone()) else { continue };
        let Some(values) = filters.iter().find_map(|e| pinned(e, &col)) else { continue };
        let Ok(b) = ScalarValue::iter_to_array(values).map_err(anyhow::Error::from).and_then(|a| Ok(cast(&a, &t)?)).and_then(|a| buckets(&a, n as i32)) else { continue };
        need.push((i, b.as_primitive::<Int32Type>().iter().flatten().map(|v| v.to_string()).collect()));
    }
    (!need.is_empty()).then(move || -> Box<dyn Fn(&str) -> bool + Send + Sync> {
        Box::new(move |part: &str| {
            let values = values(part, n);
            need.iter().all(|(i, set)| values.get(*i).is_none_or(|v| v.as_ref().is_some_and(|v| set.contains(v))))
        })
    })
}

/// The values a filter pins column `col` to: `col = v`, `v = col`, `col IN (v, …)`; an AND, what either side pins.
fn pinned(e: &Expr, col: &str) -> Option<Vec<ScalarValue>> {
    use datafusion::logical_expr::{expr::InList, BinaryExpr, Operator};
    let is_col = |e: &Expr| matches!(e, Expr::Column(c) if c.name == col);
    let lit = |e: &Expr| match e {
        Expr::Literal(v, _) if !v.is_null() => Some(v.clone()),
        _ => None,
    };
    match e {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) if is_col(left) => lit(right).map(|v| vec![v]),
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) if is_col(right) => lit(left).map(|v| vec![v]),
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::And, right }) => pinned(left, col).or_else(|| pinned(right, col)),
        Expr::InList(InList { expr, list, negated: false }) if is_col(expr) => list.iter().map(lit).collect(),
        _ => None,
    }
}

/// Iceberg's bucket of a value: murmur3 (x86, 32 bits, seed 0) of its bytes as Iceberg's spec gives them (Appendix B),
/// `(hash & i32::MAX) % n`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Bucket {
    signature: Signature,
}

impl ScalarUDFImpl for Bucket {
    fn name(&self) -> &str { "pondra_bucket" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> { Ok(DataType::Int32) }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        let n = match &args.args[0] {
            ColumnarValue::Scalar(v) => match v.cast_to(&DataType::Int64)? {
                ScalarValue::Int64(Some(n)) => i32::try_from(n).unwrap_or(0),
                _ => 0,
            },
            _ => 0,
        };
        if n < 1 {
            return datafusion::common::exec_err!("bucket(n, c): n is a positive whole number");
        }
        let rows = args.number_rows;
        let a = args.args[1].to_array(rows)?;
        Ok(ColumnarValue::Array(buckets(&a, n).map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?))
    }
}

fn buckets(a: &ArrayRef, n: i32) -> Result<ArrayRef> {
    let of = |bytes: &[u8]| (murmur3(bytes) as i32 & i32::MAX) % n;
    let longs = |a: &ArrayRef| -> Result<Int32Array> { Ok(cast(a, &DataType::Int64)?.as_primitive::<Int64Type>().iter().map(|v| v.map(|v| of(&v.to_le_bytes()))).collect()) };
    let out: Int32Array = match a.data_type() {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => longs(a)?,
        DataType::Date32 => longs(&cast(a, &DataType::Int32)?)?, // (days)
        DataType::Time32(_) | DataType::Time64(_) => longs(&cast(a, &DataType::Time64(TimeUnit::Microsecond))?)?,
        DataType::Timestamp(_, tz) => longs(&cast(a, &DataType::Timestamp(TimeUnit::Microsecond, tz.clone()))?)?,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => cast(a, &DataType::Utf8)?.as_string::<i32>().iter().map(|v| v.map(|v| of(v.as_bytes()))).collect(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => cast(a, &DataType::Binary)?.as_binary::<i32>().iter().map(|v| v.map(of)).collect(),
        DataType::Decimal128(_, _) => a.as_primitive::<datafusion::arrow::datatypes::Decimal128Type>().iter().map(|v| v.map(|v| of(&unscaled(v)))).collect(),
        t => bail!("bucket(n, c) of a {t}"),
    };
    Ok(Arc::new(out))
}

/// A decimal's unscaled value as Java's `BigInteger.toByteArray`: big-endian two's complement, its fewest bytes.
fn unscaled(v: i128) -> Vec<u8> {
    let b = v.to_be_bytes();
    let mut i = 0;
    while i < 15 && ((b[i] == 0 && b[i + 1] & 0x80 == 0) || (b[i] == 0xff && b[i + 1] & 0x80 != 0)) {
        i += 1;
    }
    b[i..].to_vec()
}

/// MurmurHash3, x86 32-bit, seed 0: Iceberg's bucket hash, for a bucket read (`Bucket`) and one written (`write_iceberg`).
pub fn murmur3(data: &[u8]) -> u32 {
    let (c1, c2) = (0xcc9e_2d51u32, 0x1b87_3593u32);
    let mut h = 0u32;
    let chunks = data.chunks_exact(4);
    let tail = chunks.remainder();
    for c in chunks {
        let k = u32::from_le_bytes([c[0], c[1], c[2], c[3]]).wrapping_mul(c1).rotate_left(15).wrapping_mul(c2);
        h = (h ^ k).rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64);
    }
    if !tail.is_empty() {
        let k = tail.iter().enumerate().fold(0u32, |k, (i, b)| k ^ ((*b as u32) << (8 * i)));
        h ^= k.wrapping_mul(c1).rotate_left(15).wrapping_mul(c2);
    }
    h ^= data.len() as u32;
    h ^= h >> 16;
    h = h.wrapping_mul(0x85eb_ca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2_ae35);
    h ^ (h >> 16)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Int64Array, StringArray, TimestampMicrosecondArray};

    /// Iceberg's spec, Appendix B: the hash of each type's example value.
    #[test]
    fn hashes_as_iceberg_does() {
        let h = |b: &[u8]| murmur3(b) as i32;
        assert_eq!(h(&34i64.to_le_bytes()), 2017239379, "int and long 34");
        assert_eq!(h(&17486i64.to_le_bytes()), -653330422, "date 2017-11-16");
        assert_eq!(h(&81068000000i64.to_le_bytes()), -662762989, "time 22:31:08");
        assert_eq!(h(&1510871468000000i64.to_le_bytes()), -2047944441, "timestamp 2017-11-16T22:31:08");
        assert_eq!(h(b"iceberg"), 1210000089, "string");
        assert_eq!(h(&[0, 1, 2, 3]), -188683207, "binary");
        assert_eq!(h(&unscaled(1420)), -500754589, "decimal(9, 2) 14.20");
        assert_eq!((unscaled(-1), unscaled(128), unscaled(0)), (vec![0xff], vec![0, 0x80], vec![0]));
    }

    #[test]
    fn buckets_each_type() {
        let n = |a: ArrayRef| buckets(&a, 16).unwrap().as_primitive::<datafusion::arrow::datatypes::Int32Type>().values().to_vec();
        assert_eq!(n(Arc::new(Int64Array::from(vec![34]))), vec![2017239379 % 16]);
        assert_eq!(n(Arc::new(StringArray::from(vec!["iceberg"]))), vec![1210000089 % 16]);
        assert_eq!(n(Arc::new(Date32Array::from(vec![17486]))), vec![(-653330422i32 & i32::MAX) % 16]);
        assert_eq!(n(Arc::new(TimestampMicrosecondArray::from(vec![1510871468000000]))), vec![(-2047944441i32 & i32::MAX) % 16]);
        assert_eq!(n(Arc::new(Decimal128Array::from(vec![1420]).with_precision_and_scale(9, 2).unwrap())), vec![(-500754589i32 & i32::MAX) % 16]);
    }

    /// A one-field spec's part is its value as lakes written before name it; several are escaped and joined.
    #[test]
    fn splits_by_every_field() {
        use datafusion::arrow::datatypes::{Field as F, Schema};
        let schema = Arc::new(Schema::new(vec![F::new("id", DataType::Int64, true), F::new("s", DataType::Utf8, true)]));
        let b = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![Some(1), Some(-1), Some(12), None])), Arc::new(StringArray::from(vec!["a/b", "a%c", "ab", "x"]))]).unwrap();
        let parts = |spec: &str| split(spec, vec![b.clone()]).unwrap().into_iter().map(|(p, r)| (p, r[0].num_rows())).collect::<Vec<_>>();
        assert_eq!(parts("id"), [("-1".into(), 1), ("1".into(), 1), ("12".into(), 1), ("null".into(), 1)]);
        assert_eq!(parts("truncate(10, id), truncate(1, s)"), [("-10/a".into(), 1), ("0/a".into(), 1), ("10/a".into(), 1), ("null/x".into(), 1)]);
        assert_eq!(parts("s"), [("a%c".into(), 1), ("a/b".into(), 1), ("ab".into(), 1), ("x".into(), 1)]);
        assert_eq!(parts("s, id")[..2], [("a%25c/-1".into(), 1), ("a%2Fb/1".into(), 1)]);
        // (a text of `null` is no NULL's part, nor is one that a backslash was put before)
        let words = [Some("null"), None, Some("\\null"), Some("\\nul"), Some("Null"), Some("")];
        let b = RecordBatch::try_new(Arc::new(Schema::new(vec![F::new("s", DataType::Utf8, true), F::new("n", DataType::Int64, true)])), vec![Arc::new(StringArray::from(words.to_vec())), Arc::new(Int64Array::from(vec![None; 6]))]).unwrap();
        for (spec, n) in [("s", 1), ("s, n", 2)] {
            let read = |p: &str| values(p, n)[0].clone();
            let got = split(spec, vec![b.clone()]).unwrap().into_iter().map(|(p, r)| (read(&p), r[0].column(0).as_string::<i32>().iter().map(|v| v.map(String::from)).collect::<Vec<_>>())).collect::<Vec<_>>();
            assert_eq!(got.len(), 6, "{got:?}");
            assert!(got.iter().all(|(value, rows)| rows == std::slice::from_ref(value)), "{got:?}");
        }
        let p = parts("bucket(4, id)");
        assert_eq!(p.iter().map(|(_, n)| n).sum::<usize>(), 4);
        assert!(p.iter().all(|(b, _)| b == "null" || b.parse::<i32>().is_ok_and(|b| (0..4).contains(&b))));
    }

    /// A spec renamed to SQL's names (quoted where SQL needs it) reads back as the same spec; a quoted name reads as SQL does.
    #[test]
    fn postgres_ways_to_part_a_table_say_what_to_write() {
        for (raw, says) in [("range(day)", "PARTITION BY (month(at))"), ("array_agg(region)", "PARTITION BY LIST is Postgres's"), ("hash(id)", "PARTITION BY (bucket(16, id))")] {
            let e = Spec::parse(raw).unwrap_err().to_string();
            assert!(e.contains(says), "{raw}: {e}");
        }
    }

    #[test]
    fn renamed_reads_back_and_quoted_names_read_as_sql() {
        for raw in ["Region", "day(Ts)", "bucket(4, it's)", "truncate(3, a\"b)", "month(order)", "day(ts), id"] {
            assert_eq!(Spec::parse(&written(raw, crate::kinds::ident)).unwrap(), Spec::parse(raw).unwrap(), "{raw}");
        }
        assert_eq!(written("bucket(4, it's)", crate::kinds::ident), r#"bucket(4, "it's")"#);
        assert_eq!(Spec::parse(r#"bucket(4, "a""b")"#).unwrap().fields[0].column, r#"a"b"#);
        assert_eq!(Spec::parse("x\"").unwrap().fields[0].column, "x\"");
        // (a name that holds a comma or a parenthesis, however it is stored)
        for (raw, columns) in [(r#""Reg,ion", bucket(4, "Id, x")"#, ["Reg,ion", "Id, x"]), (r#"day("at (utc)"), "f(x)""#, ["at (utc)", "f(x)"])] {
            let spec = Spec::parse(raw).unwrap();
            assert_eq!(spec.columns(), columns, "{raw}");
            assert_eq!(Spec::parse(&renamed(raw, |c| c.to_string())).unwrap(), spec, "{raw}");
        }
        for wrong in ["", " , ", "bucket(4, id", "day()", "f(x)"] {
            assert!(Spec::parse(wrong).is_err(), "{wrong}");
        }
    }

    /// A field over a table of its column of type `t` as the SQL that names it (`expr` builds what this plans to).
    fn expr_sql(f: &Field, t: &DataType) -> String {
        let c = format!("\"{}\"", f.column.replace('"', "\"\""));
        match (&f.transform, t) {
            (Transform::Identity, _) => c,
            (Transform::Time(unit), _) => format!("date_trunc('{unit}', {c})"),
            (Transform::Bucket(n), _) => format!("pondra_bucket({n}, {c})"),
            (Transform::Truncate(w), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => format!("substr({c}, 1, {w})"),
            (Transform::Truncate(w), DataType::Decimal128(p, s)) => {
                let s = (*s).max(0) as u32;
                let (whole, part) = (*w as u128 / 10u128.pow(s), *w as u128 % 10u128.pow(s));
                let w = if s == 0 { format!("{whole}") } else { format!("{whole}.{part:0width$}", width = s as usize) };
                let w = format!("CAST('{w}' AS DECIMAL({p}, {s}))");
                format!("({c} - ((({c} % {w}) + {w}) % {w}))")
            }
            (Transform::Truncate(w), _) => format!("({c} - ((({c} % {w}) + {w}) % {w}))"),
        }
    }

    /// `spec`'s field values over `all`, by that SQL, planned and run in a session of its own.
    async fn by_sql(spec: &Spec, all: &RecordBatch) -> Result<Vec<ArrayRef>> {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_udf(ScalarUDF::new_from_impl(Bucket { signature: Signature::any(2, Volatility::Immutable) }));
        ctx.register_batch("t", all.clone())?;
        let exprs = spec.fields.iter().map(|f| Ok(expr_sql(f, all.schema().field_with_name(&f.column)?.data_type()))).collect::<Result<Vec<_>>>()?;
        let batches = ctx.sql(&format!("SELECT {} FROM t", exprs.join(", "))).await?.collect().await?;
        (0..spec.fields.len()).map(|i| -> Result<ArrayRef> {
            let cols: Vec<&dyn Array> = batches.iter().map(|b| b.column(i).as_ref()).collect();
            Ok(datafusion::arrow::compute::concat(&cols)?)
        }).collect()
    }

    /// A few values of column type `t`: a null, and negatives where the type takes them.
    fn sample(t: &DataType) -> ArrayRef {
        use datafusion::arrow::array::{BinaryArray, Date32Array, Date64Array, Decimal128Array, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray};
        let ints = vec![Some(-1i64), Some(0), Some(34), None, Some(100)];
        let texts = vec![Some("ab/c"), Some("a%d"), Some(""), None, Some("héllo")];
        let micros = vec![Some(1_709_251_199_123_456i64), Some(-1_000_001), Some(0), None, Some(-2_208_988_800_000_000)];
        match t {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => cast(&Int64Array::from(ints), t).unwrap(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => cast(&StringArray::from(texts), t).unwrap(),
            DataType::Date32 => Arc::new(Date32Array::from(vec![Some(19_782), Some(-1), Some(0), None, Some(-25_567)])),
            DataType::Date64 => Arc::new(Date64Array::from(vec![Some(1_709_164_800_000), Some(-86_400_000), Some(0), None, Some(-2_208_988_800_000)])),
            DataType::Timestamp(_, tz) => cast(&TimestampMicrosecondArray::from(micros).with_timezone_opt(tz.clone()), t).unwrap(),
            DataType::Decimal128(p, s) => Arc::new(Decimal128Array::from(vec![Some(-1234i128), Some(50), Some(0), None, Some(99_999)]).with_precision_and_scale(*p, *s).unwrap()),
            DataType::Time64(_) => Arc::new(Time64MicrosecondArray::from(vec![Some(0i64), Some(45_296_000_000), Some(86_399_999_999), None, Some(1)])),
            DataType::Binary => Arc::new(BinaryArray::from_opt_vec(vec![Some(&b"ab/c"[..]), None, Some(&[0u8, 255, 128][..]), Some(&b""[..]), Some(&b"x"[..])])),
            t => panic!("no sample of {t:?}"),
        }
    }

    /// Each type a partition may be of, with every transform `Spec::check` lets it take: the parts and their rows, the values and
    /// their types are those of the SQL that names them, and a width its decimal can't hold is refused by both.
    #[tokio::test]
    async fn a_part_is_what_the_sql_named() {
        use datafusion::arrow::datatypes::{Field as ArrowField, Schema, TimeUnit};
        let utc: Option<std::sync::Arc<str>> = Some("UTC".into());
        let tokyo: Option<std::sync::Arc<str>> = Some("Asia/Tokyo".into());
        let types = [
            DataType::Int8, DataType::Int16, DataType::Int32, DataType::Int64, DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View,
            DataType::Date32, DataType::Date64,
            DataType::Timestamp(TimeUnit::Second, None), DataType::Timestamp(TimeUnit::Millisecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, None), DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, utc), DataType::Timestamp(TimeUnit::Microsecond, tokyo),
            DataType::Decimal128(10, 2), DataType::Decimal128(38, 0), DataType::Decimal128(5, 3),
            DataType::Time64(TimeUnit::Microsecond), DataType::Binary,
        ];
        let candidates = [
            Transform::Identity, Transform::Time("year"), Transform::Time("month"), Transform::Time("day"), Transform::Time("hour"),
            Transform::Bucket(1), Transform::Bucket(16), Transform::Truncate(1), Transform::Truncate(7), Transform::Truncate(50), Transform::Truncate(1_000_000),
        ];
        let mut refused = vec![];
        for t in types {
            let name = format!("{t:?}");
            let all = RecordBatch::try_new(Arc::new(Schema::new(vec![ArrowField::new("c", t.clone(), true)])), vec![sample(&t)]).unwrap();
            for transform in candidates.iter().cloned() {
                let spec = Spec { fields: vec![Field { transform, column: "c".into() }] };
                if spec.check(&[("c".into(), name.clone())]).is_err() {
                    continue;
                }
                let text = text_of(&spec.fields[0]);
                let new = split(&text, vec![all.clone()]);
                let old = by_sql(&spec, &all).await.and_then(|v| group(&spec, &all, &v));
                match (new, old) {
                    (Ok(new), Ok(old)) => {
                        assert_eq!(new, old, "{text} over {name}");
                        assert_eq!(new.iter().map(|(_, b)| b[0].num_rows()).sum::<usize>(), 5, "{text} over {name}: every row");
                        let (nv, ov) = (field_values(&spec, &all).unwrap(), by_sql(&spec, &all).await.unwrap());
                        assert_eq!(nv[0].data_type(), ov[0].data_type(), "{text} over {name}: the value's type");
                        let scalars = |a: &ArrayRef| (0..a.len()).map(|r| ScalarValue::try_from_array(a, r).unwrap()).collect::<Vec<_>>();
                        assert_eq!(scalars(&nv[0]), scalars(&ov[0]), "{text} over {name}: the values");
                    }
                    (Err(_), Err(_)) => refused.push(format!("{text} over {name}")),
                    (new, old) => panic!("{text} over {name}: new {:?}, old {:?}", new.map(|_| ()), old.map(|_| ())),
                }
            }
        }
        assert_eq!(refused, ["truncate(1000000, c) over Decimal128(5, 3)"]);
    }
}
