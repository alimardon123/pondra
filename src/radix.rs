//! Whole numbers written as Postgres 16 reads them: in hexadecimal, octal or binary (`0x1F`, `0o17`, `0b101`, any case of
//! the letter) and with an underscore between digit groups (`1_000`, `0xFF_FF`). A literal is written as the decimal it is
//! as the statement arrives (`friendly::radix_numbers`: the tokenizer read `0x1F` as MySQL's binary string `X'1F'`, and
//! `0b101` as `0 AS b101`). A text cast to an integer, as a query writes it or as type coercion adds it, is read the same way
//! (`read`, in `casts::Rounds`, and `pondra_whole_text`): `CAST('0x1F' AS INT)` is 31, `CAST(' -0x10 ' AS INT)` -16, `CAST('1_000' AS INT)`
//! 1000, as in Postgres (DuckDB takes `0x` and `_` too, and refuses the other two). A text that isn't one of these forms
//! goes to the cast as it is (`1__0`, `_1`, `1_` are refused there, as Postgres refuses them).
use datafusion::arrow::array::{Array, ArrayRef, AsArray, LargeStringArray, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::borrow::Cow;
use std::sync::{Arc, LazyLock};

/// The decimal digits of a whole number written after its `0`: `x1F` (31), `o17` (15), `b101` (5), an underscore allowed
/// between two digits. None for anything else, or a number past 128 bits.
pub fn decimal(after_zero: &str) -> Option<String> {
    let mut chars = after_zero.chars();
    let radix = match chars.next()? {
        'x' | 'X' => 16,
        'o' | 'O' => 8,
        'b' | 'B' => 2,
        _ => return None,
    };
    let digits = chars.as_str();
    grouped(digits, radix).then(|| u128::from_str_radix(&digits.replace('_', ""), radix).ok().map(|v| v.to_string()))?
}

/// Whether `digits` are digits of `radix`, at least one, with an underscore only between two of them.
fn grouped(digits: &str, radix: u32) -> bool {
    let b = digits.as_bytes();
    !b.is_empty()
        && b.iter().enumerate().all(|(i, &c)| match c {
            b'_' => i > 0 && i + 1 < b.len() && b[i - 1] != b'_' && b[i + 1] != b'_',
            c => char::from(c).is_digit(radix),
        })
}

/// A text as the decimal whole number it writes, for a cast to an integer to read: `0x1F` and ` -0x10 ` as `31` and `-16`,
/// `1_000` as `1000`. Any other text is as it is (the cast reads it, or refuses it).
pub fn whole_text(s: &str) -> Cow<'_, str> {
    if !needs(s) {
        return Cow::Borrowed(s);
    }
    let t = s.trim();
    let (sign, unsigned) = match t.as_bytes().first() {
        Some(b'-') => ("-", &t[1..]),
        Some(b'+') => ("", &t[1..]),
        _ => ("", t),
    };
    let digits = match unsigned.strip_prefix('0').and_then(decimal) {
        Some(d) => d,
        None if grouped(unsigned, 10) => unsigned.replace('_', ""),
        None => return Cow::Borrowed(s),
    };
    Cow::Owned(format!("{sign}{digits}"))
}

/// Whether `s` may be one of `whole_text`'s forms: it has an underscore, or a `0` and a radix letter after its sign.
fn needs(s: &str) -> bool {
    let t = s.trim_start().trim_start_matches(['+', '-']).as_bytes();
    (t.len() > 2 && t[0] == b'0' && matches!(t[1], b'x' | b'X' | b'o' | b'O' | b'b' | b'B')) || s.as_bytes().contains(&b'_')
}

/// `pondra_whole_text(x)`: `whole_text` of each text (`read` puts it under a cast to an integer). An array none of
/// whose texts need it is returned as it was.
static WHOLE_TEXT: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(WholeText(Signature::any(1, Volatility::Immutable)))));

/// Registers `pondra_whole_text` in a session, for plans that name it.
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    ctx.register_udf(WHOLE_TEXT.as_ref().clone());
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct WholeText(Signature);

impl ScalarUDFImpl for WholeText {
    fn name(&self) -> &str { "pondra_whole_text" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[0].clone()) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let map = |v: Option<&str>| v.map(|s| whole_text(s).into_owned());
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(v) => ColumnarValue::Scalar(match v {
                ScalarValue::Utf8(s) => ScalarValue::Utf8(map(s.as_deref())),
                ScalarValue::LargeUtf8(s) => ScalarValue::LargeUtf8(map(s.as_deref())),
                ScalarValue::Utf8View(s) => ScalarValue::Utf8View(map(s.as_deref())),
                v => v.clone(),
            }),
            ColumnarValue::Array(a) => ColumnarValue::Array(texts(a)),
        })
    }
}

/// `whole_text` of each text in `a`, or `a` itself when none needs it.
fn texts(a: &ArrayRef) -> ArrayRef {
    let any = |mut v: Box<dyn Iterator<Item = Option<&str>> + '_>| v.any(|s| s.is_some_and(needs));
    match a.data_type() {
        DataType::Utf8 if any(Box::new(a.as_string::<i32>().iter())) => Arc::new(a.as_string::<i32>().iter().map(|s| s.map(whole_text)).collect::<StringArray>()),
        DataType::LargeUtf8 if any(Box::new(a.as_string::<i64>().iter())) => Arc::new(a.as_string::<i64>().iter().map(|s| s.map(whole_text)).collect::<LargeStringArray>()),
        DataType::Utf8View if any(Box::new(a.as_string_view().iter())) => Arc::new(a.as_string_view().iter().map(|s| s.map(whole_text)).collect::<StringViewArray>()),
        _ => a.clone(),
    }
}

/// The value `e` casts to an integer, if it is such a cast.
fn to_integer(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) if field.data_type().is_integer() => Some(expr),
        _ => None,
    }
}

/// A cast (or `TRY_CAST`) of a text to an integer as a cast of its `pondra_whole_text`; anything else, and Spark SQL's
/// casts, as it is. In
/// `casts::Rounds`'s walk, after type coercion, so the casts coercion adds (`int_column = '0x1F'`) read the text so too.
pub(crate) fn read(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Some(value) = to_integer(&e) else { return Ok(Transformed::no(e)) };
    let text = value.get_type(schema).is_ok_and(|t| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View));
    // (`pondra_truncate` marks a cast Spark SQL wrote (`sparksql.rs`): Spark refuses `CAST('0x1F' AS INT)` and `'1_000'`,
    // so its casts read the text as the cast does)
    let done = matches!(value, Expr::ScalarFunction(f) if matches!(f.func.name(), "pondra_whole_text" | "pondra_truncate"));
    if !text || done {
        return Ok(Transformed::no(e));
    }
    let read = |v: Expr| Box::new(WHOLE_TEXT.call(vec![v]));
    Ok(Transformed::yes(match e {
        Expr::Cast(c) => Expr::Cast(Cast::new_from_field(read(*c.expr), c.field)),
        Expr::TryCast(c) => Expr::TryCast(TryCast::new_from_field(read(*c.expr), c.field)),
        e => e,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    #[test]
    fn a_whole_number_is_read_in_its_radix() {
        for (after, want) in [("x1F", Some("31")), ("X1f", Some("31")), ("o17", Some("15")), ("b101", Some("5")), ("xFF_FF", Some("65535")), ("x", None), ("x_1", None), ("x1_", None), ("x1__0", None), ("b102", None), ("o8", None), ("y1", None)] {
            assert_eq!(decimal(after).as_deref(), want, "{after}");
        }
        for (text, want) in [("0x1F", "31"), (" 0x1F ", "31"), ("-0x10", "-16"), ("+0b101", "5"), ("0o17", "15"), ("1_000", "1000"), ("-1_000_000", "-1000000"), ("1__0", "1__0"), ("_1", "_1"), ("1_", "1_"), ("12", "12"), ("0x", "0x"), ("abc_d", "abc_d")] {
            assert_eq!(whole_text(text), want, "{text}");
        }
    }

    /// A text cast to an integer reads the radix and the digit groups, a written cast and a coerced one alike, and refuses what
    /// Postgres refuses.
    #[tokio::test]
    async fn a_text_cast_to_an_integer_reads_them() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (sql, want) in [
            ("SELECT CAST('0x1F' AS INT)", "31"),
            ("SELECT CAST(' -0x10 ' AS BIGINT)", "-16"),
            ("SELECT CAST('0b101' AS SMALLINT)", "5"),
            ("SELECT CAST('0o17' AS INT)", "15"),
            ("SELECT CAST('1_000_000' AS BIGINT)", "1000000"),
            ("SELECT TRY_CAST('0x1F' AS INT)", "31"),
            ("SELECT CAST('12' AS INT)", "12"),
            ("SELECT count(*) FROM (VALUES (31), (5)) v(x) WHERE x = '0x1F'", "1"),
            ("SELECT CAST(x AS INT) FROM (VALUES ('0x1F'), ('7')) v(x) ORDER BY 1 LIMIT 1", "7"),
        ] {
            let batches = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(array_value_to_string(batches[0].column(0), 0).unwrap(), want, "{sql}");
        }
        // (Spark SQL's casts, `pondra_truncate` under them, read the text as Spark does: it refuses these)
        for sql in ["SELECT CAST('1__0' AS INT)", "SELECT CAST('_1' AS INT)", "SELECT CAST('0x' AS INT)", "SELECT CAST(pondra_truncate('0x1F') AS INT)", "SELECT CAST(pondra_truncate('1_000') AS INT)"] {
            let refused = match ctx.sql(sql).await {
                Ok(df) => df.collect().await.is_err(),
                Err(_) => true,
            };
            assert!(refused, "{sql}");
        }
    }
}
