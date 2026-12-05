//! DuckDB's scalar functions whose names Pondra's SQL had another way (`register`): `list_sum` (`array_sum`), a list's
//! items summed as `sum` sums them (a BIGINT for integers and booleans, a DECIMAL(38, s) for decimals, a DOUBLE for
//! floats; DataFusion's was always a DOUBLE), and `url_encode` and `url_decode`, percent-encoding as DuckDB writes it
//! (`%20` for a space; Spark's, which writes `+`, is `spark_url_encode` in Spark's door).
use datafusion::arrow::array::{new_empty_array, Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::{cast, kernels::aggregate};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, Float64Type, Int64Type};
use datafusion::common::{exec_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// The functions of this module, in a session (`list_sum` in place of DataFusion's).
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    ctx.register_udf(ScalarUDF::new_from_impl(ListSum { signature: Signature::any(1, Volatility::Immutable), aliases: vec!["array_sum".into()] }));
    for decode in [false, true] {
        ctx.register_udf(ScalarUDF::new_from_impl(Url { decode, signature: Signature::string(1, Volatility::Immutable) }));
    }
}

/// `list_sum(l)`: its items that aren't NULL, summed; NULL for a NULL list, an empty one, or one of NULLs only. An integer
/// sum past a BIGINT is refused (22003; DuckDB's is a HUGEINT).
#[derive(Debug, PartialEq, Eq, Hash)]
struct ListSum {
    signature: Signature,
    aliases: Vec<String>,
}

impl ScalarUDFImpl for ListSum {
    fn name(&self) -> &str { "list_sum" }
    fn aliases(&self) -> &[String] { &self.aliases }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let item = item_of(&args[0]).ok_or_else(|| refused("42883", format!("list_sum takes a list of numbers, not a {}", args[0])))?;
        summed(&item).ok_or_else(|| refused("42883", format!("list_sum takes a list of numbers, not of {item}")))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [l] = &args.args[..] else { return exec_err!("list_sum takes one list") };
        let to = args.return_field.data_type().clone();
        let lists = l.to_array(args.number_rows)?;
        let item = item_of(lists.data_type()).unwrap_or(DataType::Null);
        let lists = cast(&lists, &DataType::List(Arc::new(Field::new_list_field(item, true))))?; // (a LargeList's, a FixedSizeList's)
        let lists = lists.as_list::<i32>();
        let sums = (0..lists.len()).map(|i| if lists.is_null(i) { ScalarValue::try_from(&to) } else { sum_of(&lists.value(i), &to) }).collect::<Result<Vec<_>>>()?;
        let out = if sums.is_empty() { new_empty_array(&to) } else { ScalarValue::iter_to_array(sums)? };
        Ok(match l {
            ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            ColumnarValue::Array(_) => ColumnarValue::Array(out),
        })
    }
}

/// A list type's items' type (a NULL's is NULL); None for any other type.
fn item_of(t: &DataType) -> Option<DataType> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f.data_type().clone()),
        DataType::Null => Some(DataType::Null),
        _ => None,
    }
}

/// The type a list of `item`s sums to, as `sum` sums them.
fn summed(item: &DataType) -> Option<DataType> {
    match item {
        t if t.is_integer() || matches!(t, DataType::Boolean | DataType::Null) => Some(DataType::Int64),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => Some(DataType::Float64),
        DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s) => Some(DataType::Decimal128(38, *s)),
        _ => None,
    }
}

/// One list's items summed, as `to`: NULL where none is a value.
fn sum_of(items: &ArrayRef, to: &DataType) -> Result<ScalarValue> {
    let items = cast(items, to)?;
    let past = |e: datafusion::arrow::error::ArrowError| refused("22003", format!("list_sum: the sum is past a {to} ({e})"));
    Ok(match to {
        DataType::Int64 => ScalarValue::Int64(aggregate::sum_checked(items.as_primitive::<Int64Type>()).map_err(past)?),
        DataType::Float64 => ScalarValue::Float64(aggregate::sum(items.as_primitive::<Float64Type>())),
        DataType::Decimal128(p, s) => ScalarValue::Decimal128(aggregate::sum_checked(items.as_primitive::<Decimal128Type>()).map_err(past)?, *p, *s),
        t => return exec_err!("list_sum doesn't sum {t}"),
    })
}

fn refused(code: &'static str, why: String) -> DataFusionError { crate::codes::for_datafusion(crate::codes::coded(code, why)) }

/// `url_encode(s)` and `url_decode(s)`, as DuckDB: each byte but a letter, a digit and `-_.~` written `%XX`, and back.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Url {
    decode: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Url {
    fn name(&self) -> &str {
        if self.decode { "url_decode" } else { "url_encode" }
    }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [s] = &args.args[..] else { return exec_err!("{} takes one string", self.name()) };
        let texts = s.cast_to(&DataType::Utf8, None)?.into_array(args.number_rows)?;
        let out: StringArray = texts.as_string::<i32>().iter().map(|t| t.map(|t| if self.decode { decoded(t) } else { Ok(encoded(t)) }).transpose()).collect::<Result<_>>()?;
        let out: ArrayRef = Arc::new(out);
        Ok(match s {
            ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            ColumnarValue::Array(_) => ColumnarValue::Array(out),
        })
    }
}

/// `s`'s bytes, each but RFC 3986's unreserved ones (a letter, a digit, `-_.~`) as `%XX`.
fn encoded(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            b => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// `s` with each `%XX` its byte; a `%` without two hex digits after it stays, and so does `+` (as DuckDB). Bytes that
/// aren't UTF-8 are refused (22021).
fn decoded(s: &str) -> Result<String> {
    let hex = |c: u8| (c as char).to_digit(16);
    let (b, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0);
    while i < b.len() {
        match (b[i], b.get(i + 1).copied().and_then(hex), b.get(i + 2).copied().and_then(hex)) {
            (b'%', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                i += 3;
            }
            (c, ..) => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| refused("22021", format!("url_decode: \"{s}\" decodes to bytes that aren't UTF-8")))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Each column of `sql`'s one row as text (`NULL` for a NULL), or the error's words.
    async fn row(sql: &str) -> Result<Vec<String>, String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let b = &batches[0];
        Ok(b.columns().iter().map(|c| if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() }).collect())
    }

    #[tokio::test]
    async fn a_lists_sum_keeps_its_items_kind() {
        // (DuckDB 2.0's answers: 3, a HUGEINT there; 3.5 a DOUBLE; 1.25 a DECIMAL(38,2); 2 for two trues; NULL for [], NULLs, NULL)
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT list_sum([1, 2]), arrow_typeof(list_sum([CAST(1 AS INT)])), array_sum([1.5, 2])").await.unwrap(), ok(&["3", "Int64", "3.5"]));
        assert_eq!(row("SELECT list_sum([CAST(1.25 AS DECIMAL(5,2))]), arrow_typeof(list_sum([CAST(1.25 AS DECIMAL(5,2))])), list_sum([true, true, NULL])").await.unwrap(), ok(&["1.25", "Decimal128(38, 2)", "2"]));
        assert_eq!(row("SELECT list_sum(CAST([] AS INT[])), list_sum([CAST(NULL AS INT)]), list_sum(CAST(NULL AS INT[])), list_aggregate([4, 5], 'sum')").await.unwrap(), ok(&["NULL", "NULL", "NULL", "9"]));
        let past = row("SELECT list_sum([9223372036854775807, 1])").await.unwrap_err();
        assert!(past.contains("list_sum: the sum is past a Int64"), "{past}");
        let text = row("SELECT list_sum(['a'])").await.unwrap_err();
        assert!(text.contains("list_sum takes a list of numbers"), "{text}");
    }

    #[tokio::test]
    async fn urls_are_percent_encoded_as_duckdb_writes_them() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT url_encode('a b/c?é~'), url_decode('a%20b+c%2F'), url_decode('a%zzb%'), url_decode('%c3%a9'), url_encode(NULL)").await.unwrap(), ok(&["a%20b%2Fc%3F%C3%A9~", "a b+c/", "a%zzb%", "é", "NULL"]));
        let bad = row("SELECT url_decode('%C3')").await.unwrap_err();
        assert!(bad.contains("decodes to bytes that aren't UTF-8"), "{bad}");
    }
}
