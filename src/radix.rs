//! Whole numbers written as Postgres 16 reads them: in hexadecimal, octal or binary (`0x1F`, `0o17`, `0b101`, any case of
//! the letter) and with an underscore between digit groups (`1_000`, `0xFF_FF`). A literal is written as the decimal it is
//! as the statement arrives (`friendly::radix_numbers`: the tokenizer read `0x1F` as MySQL's binary string `X'1F'`, and
//! `0b101` as `0 AS b101`). A text cast to an integer, as a query writes it or as type coercion adds it, is read the same way
//! (`read`, in `casts::Rounds`, and `pondra_whole_text`): `CAST('0x1F' AS INT)` is 31, `CAST(' -0x10 ' AS INT)` -16, `CAST('1_000' AS INT)`
//! 1000, as in Postgres (DuckDB takes `0x` and `_` too, and refuses the other two). A text cast to a DECIMAL is read so too, and
//! with an exponent (`1e2`, `2.5E-3`, as pandas and Excel write them), which Arrow's cast refuses. A value written into a column
//! goes the same way (`texts`, `leaves::cast_as`). A text that isn't one of these forms
//! goes to the cast as it is (`1__0`, `_1`, `1_` are refused there, as Postgres refuses them).
use datafusion::arrow::array::{Array, ArrayRef, AsArray, LargeStringArray, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use pondra_base::columnar::function;
use std::borrow::Cow;
use std::sync::Arc;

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

/// Whether `text` is a decimal number's digits, with `.`, `e`, `E` and signs beside them, whose underscores each stand between
/// two digits (`1_000.5_5`, `1e1_0`). Read for a DECIMAL only: an integer's cast would be handed the text
/// without its underscores, and refuse `1_0.5` as `10.5`, where Postgres quotes the text as written.
fn grouped_decimal(text: &str) -> bool {
    let b = text.as_bytes();
    b.iter().any(u8::is_ascii_digit)
        && b.iter().enumerate().all(|(i, &c)| match c {
            b'_' => i > 0 && i + 1 < b.len() && b[i - 1].is_ascii_digit() && b[i + 1].is_ascii_digit(),
            b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-' => true,
            _ => false,
        })
}

/// A text as the decimal number it writes, for a cast to read. To an integer (`for_decimal` false): `0x1F` and ` -0x10 ` as `31`
/// and `-16`, `1_000` as `1000`. To a DECIMAL also a decimal's digits with underscores between them (`1_000.5_5` as `1000.55`), and
/// an exponent (`2.5e-3` as `0.0025`). Any other text is as it is (the cast reads it, or refuses it).
pub(crate) fn written(s: &str, for_decimal: bool) -> Cow<'_, str> {
    if !needs(s, for_decimal) {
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
        None if grouped(unsigned, 10) || for_decimal && grouped_decimal(unsigned) => {
            let digits = unsigned.replace('_', "");
            if for_decimal { spread(&digits).unwrap_or(digits) } else { digits }
        }
        None => return Cow::Borrowed(s),
    };
    Cow::Owned(format!("{sign}{digits}"))
}

/// `2.5e3` with its point where its exponent puts it: `2500`. None where it has no exponent, is no number, or its point would be more
/// than `FAR` places away on the left of its digits: no DECIMAL holds that, and the refusal says the text as it is written.
fn spread(number: &str) -> Option<String> {
    const FAR: i64 = 80;
    let (digits, power) = number.split_once(['e', 'E'])?;
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    let power = power.parse::<i64>().ok()?.clamp(-FAR * 1_000, FAR * 1_000);
    let figures = format!("{whole}{part}");
    if figures.is_empty() || !figures.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if figures.bytes().all(|b| b == b'0') {
        return Some("0".into());
    }
    let point = whole.len() as i64 + power; // (how many figures stand before the point)
    Some(match usize::try_from(point) {
        Ok(point) if point >= figures.len() => match point - figures.len() {
            zeros if zeros as i64 > FAR => return None,
            zeros => figures + &"0".repeat(zeros),
        },
        Ok(point) => format!("0{}.{}", &figures[..point], &figures[point..]),
        // (past any DECIMAL's places its digits are none)
        Err(_) if -point > FAR => "0".into(),
        Err(_) => format!("0.{}{figures}", "0".repeat(-point as usize)),
    })
}

/// Whether `s` may be one of `written`'s forms: it has an underscore, a `0` and a radix letter after its sign, or, `for_decimal`, an exponent.
fn needs(s: &str, for_decimal: bool) -> bool {
    // (every letter and the underscore have the bit 0x40, no digit, sign, point or space has it: most texts are told here)
    if s.bytes().fold(0, |all, b| all | b) & 0x40 == 0 {
        return false;
    }
    let t = s.trim_start().trim_start_matches(['+', '-']).as_bytes();
    (t.len() > 2 && t[0] == b'0' && matches!(t[1], b'x' | b'X' | b'o' | b'O' | b'b' | b'B')) || s.bytes().any(|b| b == b'_' || for_decimal && b | 0x20 == b'e')
}

/// `pondra_whole_text(x)` (`decimal` false) or `pondra_decimal_text(x)` (`decimal` true): `written` of each
/// text (`read` puts it under a cast to an integer or a DECIMAL). An array none of whose texts need it is returned as it was.
fn text_udf(decimal: bool) -> ScalarUDF {
    ScalarUDF::new_from_impl(WholeText { decimal, signature: Signature::any(1, Volatility::Immutable) })
}

/// `pondra_unread(x)`: `x` as it is. Spark SQL's casts to a DECIMAL wrap their value in it (`sparksql.rs`), as they wrap a
/// whole number's in `pondra_truncate`: `read` leaves a text under it as it is, so Spark refuses `CAST('1_000' AS DECIMAL)`.
/// It cuts nothing, as `pondra_truncate` would cut a decimal's fraction.
fn unread_udf() -> ScalarUDF {
    function("pondra_unread", Signature::any(1, Volatility::Immutable), |t| t[0].clone(), |a, _| Ok(a[0].clone()))
}

/// Registers `pondra_whole_text`, `pondra_decimal_text` and `pondra_unread` in a session, for plans that name them.
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    ctx.register_udf(text_udf(false));
    ctx.register_udf(text_udf(true));
    ctx.register_udf(unread_udf());
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct WholeText {
    decimal: bool,
    signature: Signature,
}

impl ScalarUDFImpl for WholeText {
    fn name(&self) -> &str { if self.decimal { "pondra_decimal_text" } else { "pondra_whole_text" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[0].clone()) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let map = |v: Option<&str>| v.map(|s| written(s, self.decimal).into_owned());
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(v) => ColumnarValue::Scalar(match v {
                ScalarValue::Utf8(s) => ScalarValue::Utf8(map(s.as_deref())),
                ScalarValue::LargeUtf8(s) => ScalarValue::LargeUtf8(map(s.as_deref())),
                ScalarValue::Utf8View(s) => ScalarValue::Utf8View(map(s.as_deref())),
                v => v.clone(),
            }),
            ColumnarValue::Array(a) => ColumnarValue::Array(texts(a, self.decimal)),
        })
    }
}

/// `written` of each text in `a`, or `a` itself when none needs it.
pub(crate) fn texts(a: &ArrayRef, decimal: bool) -> ArrayRef {
    let any = |mut texts: &mut dyn Iterator<Item = Option<&str>>| Iterator::any(&mut texts, |s| s.is_some_and(|s| needs(s, decimal)));
    let read = |s: Option<&str>| s.map(|s| written(s, decimal).into_owned());
    match a.data_type() {
        DataType::Utf8 if any(&mut a.as_string::<i32>().iter()) => Arc::new(a.as_string::<i32>().iter().map(read).collect::<StringArray>()),
        DataType::LargeUtf8 if any(&mut a.as_string::<i64>().iter()) => Arc::new(a.as_string::<i64>().iter().map(read).collect::<LargeStringArray>()),
        DataType::Utf8View if any(&mut a.as_string_view().iter()) => Arc::new(a.as_string_view().iter().map(read).collect::<StringViewArray>()),
        _ => a.clone(),
    }
}

/// The value `e` casts to an integer or to a decimal, if it is such a cast: the casts `read` reads. `casts::Rounds` asks it
/// too (`rounds_at`), as a literal's cast to a decimal is none of the rounding's and reaches `read` only this way.
pub(crate) fn to_number(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) if field.data_type().is_integer() || field.data_type().is_decimal() => Some(expr),
        _ => None,
    }
}

/// A cast (or `TRY_CAST`) of a text to an integer or a decimal as a cast of its `pondra_whole_text`; anything else, and Spark
/// SQL's casts, as it is. In `casts::Rounds`'s walk, after type coercion, so the casts coercion adds (`int_column = '0x1F'`)
/// read the text so too.
pub(crate) fn read(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Some(value) = to_number(&e) else { return Ok(Transformed::no(e)) };
    let text = value.get_type(schema).is_ok_and(|t| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View));
    // (`pondra_unread` over a value that is no text: `sparksql.rs` marks a column's cast without its type. The mark goes, so a
    // filter on the cast of a number's column is one on the column again, which files and row groups are left out by)
    if !text && matches!(value, Expr::ScalarFunction(f) if f.func.name() == "pondra_unread") {
        let unmarked = |v: Expr| match v {
            Expr::ScalarFunction(mut f) => Box::new(f.args.remove(0)),
            v => Box::new(v),
        };
        return Ok(Transformed::yes(match e {
            Expr::Cast(c) => Expr::Cast(Cast::new_from_field(unmarked(*c.expr), c.field)),
            Expr::TryCast(c) => Expr::TryCast(TryCast::new_from_field(unmarked(*c.expr), c.field)),
            e => e,
        }));
    }
    // (`pondra_truncate` and `pondra_unread` mark a cast Spark SQL wrote (`sparksql.rs`): Spark refuses `CAST('0x1F' AS INT)`
    // and `CAST('1_000' AS DECIMAL)`, so its casts read the text as the cast does)
    let done = matches!(value, Expr::ScalarFunction(f) if matches!(f.func.name(), "pondra_whole_text" | "pondra_decimal_text" | "pondra_truncate" | "pondra_unread"));
    // (a DECIMAL's text reads its decimal form, an integer's its whole form)
    let decimal = match &e {
        Expr::Cast(c) => c.field.data_type().is_decimal(),
        Expr::TryCast(c) => c.field.data_type().is_decimal(),
        _ => false,
    };
    // (a literal none of whose digits need reading: its cast stays the constant's own, for the plan to fold and to prune by)
    let plain = matches!(value, Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _) if !needs(s, decimal));
    if !text || done || plain {
        return Ok(Transformed::no(e));
    }
    let function = text_udf(decimal);
    let read = |v: Expr| Box::new(function.call(vec![v]));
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
        for (text, want) in [("0x1F", "31"), (" 0x1F ", "31"), ("-0x10", "-16"), ("+0b101", "5"), ("0o17", "15"), ("1_000", "1000"), ("-1_000_000", "-1000000"), ("1__0", "1__0"), ("_1", "_1"), ("1_", "1_"), ("12", "12"), ("0x", "0x"), ("abc_d", "abc_d"), ("1_000.5", "1_000.5"), ("1_0.5", "1_0.5"), ("1_0e1", "1_0e1"), ("1e1_0", "1e1_0")] {
            assert_eq!(written(text, false), want, "{text}");
        }
        // (a DECIMAL's text: a decimal's digits with their underscores between digits go, and nothing else)
        for (text, want) in [
            ("1e2", "100"), (" -1.5E+3 ", "-1500"), ("2.5e-3", "0.0025"), ("1e-05", "0.00001"), ("12.345e1", "0123.45"), (".5e1", "5"), ("5.e0", "5"), ("0e999999999", "0"), ("3e-200", "0"), ("1e200", "1e200"),
            ("1e", "1e"), ("e5", "e5"), (".e5", ".e5"), ("1e5.0", "1e5.0"), ("1e2e3", "1e2e3"), ("one", "one"),
        ] {
            assert_eq!(written(text, true), want, "{text}");
        }
        for (text, want) in [("1_000.5", "1000.5"), ("1_000.5_5", "1000.55"), ("-1_000.5", "-1000.5"), ("1e1_0", "10000000000"), ("1_0e1", "100"), ("0x1F", "31"), ("1_000", "1000"), ("1_.5", "1_.5"), ("1._5", "1._5"), ("1_000e", "1000e"), ("1_0x1", "1_0x1"), ("1_000,5", "1_000,5"), ("1__0", "1__0"), ("1_", "1_")] {
            assert_eq!(written(text, true), want, "{text}");
        }
    }

    /// The mark Spark SQL's cast to a DECIMAL puts on a column goes where the column is no text, so a filter on the cast is one
    /// on the column again, by which files are left out. A text's stays.
    #[tokio::test]
    async fn a_numbers_cast_loses_sparks_mark() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (values, marked) in [("(1), (7)", false), ("(1.5), (7.5)", false), ("(1.5::DOUBLE)", false), ("('1.5')", true)] {
            for cast in ["CAST", "TRY_CAST"] {
                let sql = format!("SELECT x FROM (VALUES {values}) v(x) WHERE {cast}(pondra_unread(x) AS DECIMAL(12,2)) > 5");
                let plan = ctx.sql(&sql).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
                assert_eq!(plan.contains("pondra_unread"), marked, "{sql}: {plan}");
                assert!(values != "(1), (7)" || plan.contains("Int64(5)"), "the filter is on the column: {plan}");
            }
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
            ("SELECT CAST('1_000' AS NUMERIC(10,2))", "1000.00"),
            ("SELECT CAST('1_000.5_5' AS DECIMAL(10,2))", "1000.55"),
            ("SELECT CAST('0x1F' AS NUMERIC(10,2))", "31.00"),
            ("SELECT CAST(x AS NUMERIC(10,2)) FROM (VALUES ('1.005e0'), ('7e2')) v(x) ORDER BY 1 LIMIT 1", "1.01"),
            ("SELECT count(*) FROM (VALUES (1.5), (5)) v(x) WHERE x = '15e-1'", "1"),
            ("SELECT CAST(' 1_000 ' AS DECIMAL(10,1))", "1000.0"),
            ("SELECT TRY_CAST('1_000' AS DECIMAL(10,2))", "1000.00"),
            ("SELECT CAST(x AS NUMERIC(10,2)) FROM (VALUES ('1_000'), ('7')) v(x) ORDER BY 1 LIMIT 1", "7.00"),
            ("SELECT TRY_CAST('0x1F' AS INT)", "31"),
            ("SELECT CAST('12' AS INT)", "12"),
            ("SELECT count(*) FROM (VALUES (31), (5)) v(x) WHERE x = '0x1F'", "1"),
            ("SELECT CAST(x AS INT) FROM (VALUES ('0x1F'), ('7')) v(x) ORDER BY 1 LIMIT 1", "7"),
        ] {
            let batches = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(array_value_to_string(batches[0].column(0), 0).unwrap(), want, "{sql}");
        }
        // (Spark SQL's casts, `pondra_truncate` under them, read the text as Spark does: it refuses these)
        for sql in [
            "SELECT CAST('1__0' AS INT)",
            "SELECT CAST('_1' AS INT)",
            "SELECT CAST('0x' AS INT)",
            "SELECT CAST(pondra_truncate('0x1F') AS INT)",
            "SELECT CAST(pondra_truncate('1_000') AS INT)",
            "SELECT CAST('1_.5' AS NUMERIC(10,2))",
            "SELECT CAST('1__0' AS NUMERIC(10,2))",
            "SELECT CAST(pondra_unread('1_000') AS DECIMAL(10,2))",
            "SELECT CAST(pondra_unread('0x1F') AS DECIMAL(10,2))",
        ] {
            let refused = match ctx.sql(sql).await {
                Ok(df) => df.collect().await.is_err(),
                Err(_) => true,
            };
            assert!(refused, "{sql}");
        }
    }
}
