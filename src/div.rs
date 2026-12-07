//! `div(y, x)`: the integer quotient of two numbers, cut toward zero, as a NUMERIC with no places, as Postgres's `div` gives.
//! Whole numbers and DECIMALs only: Postgres has no `div` of DOUBLEs, so a FLOAT is a plan error here too.
use datafusion::arrow::array::{ArrayRef, AsArray, PrimitiveArray};
use datafusion::arrow::datatypes::{DataType, Decimal128Type};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// The function `div(y, x)`, ready to register in a session.
pub fn udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Div { signature: Signature::user_defined(Volatility::Immutable) })
}

/// `div(y, x)`: `y / x` cut toward zero, as a DECIMAL(38, 0). Both arguments are read at the larger of their two scales, so
/// `div(7.5, 2)` divides 75 by 20 and gives 3.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Div {
    signature: Signature,
}

/// The DECIMAL128 type a `div` argument of type `t` is read as: whole numbers as DECIMAL(20, 0), a DECIMAL at its own
/// precision and scale.
fn whole(t: &DataType) -> Result<DataType> {
    Ok(match t {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => DataType::Decimal128(20, 0),
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 | DataType::Null => DataType::Decimal128(20, 0),
        DataType::Decimal128(p, s) => DataType::Decimal128(*p, *s),
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => DataType::Decimal128(*p, *s),
        DataType::Decimal256(..) => return plan_err!("div takes DECIMALs of up to 38 digits, not {t}"),
        other => return plan_err!("div takes whole numbers or DECIMALs, not {other}: trunc(a / b) divides two DOUBLEs"),
    })
}

/// 10^k as an i128, or None where it doesn't fit.
fn power_of_ten(k: i32) -> Option<i128> {
    u32::try_from(k).ok().and_then(|k| 10i128.checked_pow(k))
}

/// `y / x` of two values already scaled to the same scale (by `fy` and `fx`, None where the factor doesn't fit), cut toward
/// zero. A zero divisor, a scaling that doesn't fit and a quotient past 38 digits are errors.
fn quotient(y: i128, x: i128, fy: Option<i128>, fx: Option<i128>) -> Result<i128> {
    let scaled = |v: i128, f: Option<i128>| f.and_then(|f| v.checked_mul(f));
    let (Some(a), Some(b)) = (scaled(y, fy), scaled(x, fx)) else {
        return exec_err!("numeric field overflow");
    };
    if b == 0 {
        return exec_err!("division by zero");
    }
    match a.checked_div(b) {
        Some(q) if q.unsigned_abs() < 10u128.pow(38) => Ok(q),
        _ => exec_err!("numeric field overflow"),
    }
}

impl ScalarUDFImpl for Div {
    fn name(&self) -> &str {
        "div"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [y, x] = types else {
            return plan_err!("div takes two numbers: div(y, x)");
        };
        Ok(vec![whole(y)?, whole(x)?])
    }

    /// Always a NUMERIC with no places, as Postgres's `div` returns.
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Decimal128(38, 0))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [y, x] = args.args.as_slice() else {
            return exec_err!("div takes two numbers: div(y, x)");
        };
        let (DataType::Decimal128(_, sy), DataType::Decimal128(_, sx)) = (y.data_type(), x.data_type()) else {
            return exec_err!("div takes DECIMAL128 arguments after coercion, not {} and {}", y.data_type(), x.data_type());
        };
        let s = i32::from(sy.max(sx));
        let (fy, fx) = (power_of_ten(s - i32::from(sy)), power_of_ten(s - i32::from(sx)));

        let rows = args.number_rows;
        let (ya, xa) = (y.to_array(rows)?, x.to_array(rows)?);
        let (ya, xa) = (ya.as_primitive::<Decimal128Type>(), xa.as_primitive::<Decimal128Type>());
        let values = ya
            .iter()
            .zip(xa.iter())
            .map(|(y, x)| match (y, x) {
                (Some(y), Some(x)) => quotient(y, x, fy, fx).map(Some),
                _ => Ok(None),
            })
            .collect::<Result<Vec<Option<i128>>>>()?;
        let out = PrimitiveArray::<Decimal128Type>::from(values).with_precision_and_scale(38, 0)?;

        if args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?));
        }
        let out: ArrayRef = Arc::new(out);
        Ok(ColumnarValue::Array(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::prelude::SessionContext;

    /// Each value of a statement's result, in order, as text (`NULL` for a NULL).
    async fn values(ctx: &SessionContext, sql: &str) -> Result<Vec<String>> {
        let mut out = Vec::new();
        for batch in ctx.sql(sql).await?.collect().await? {
            for column in batch.columns() {
                for i in 0..column.len() {
                    out.push(if column.is_null(i) { "NULL".to_string() } else { array_value_to_string(column.as_ref(), i)? });
                }
            }
        }
        Ok(out)
    }

    #[tokio::test]
    async fn div_is_postgres_s() {
        let ctx = SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().set_bool("datafusion.sql_parser.parse_float_as_decimal", true)); // (7.5 is a DECIMAL, as in a Pondra session)
        ctx.register_udf(udf());
        let cases: Vec<(&str, Vec<&str>)> = vec![
            ("SELECT div(7, 2)", vec!["3"]),
            ("SELECT div(-7, 2)", vec!["-3"]),
            ("SELECT div(7.5, 2)", vec!["3"]),
            ("SELECT div(-7.5, 2)", vec!["-3"]),
            ("SELECT div(7.5, 2.5)", vec!["3"]),
            ("SELECT div(10, 3.3)", vec!["3"]),
            ("SELECT div(-9223372036854775808, -1)", vec!["9223372036854775808"]),
            ("SELECT div(CAST(7 AS SMALLINT), CAST(2 AS SMALLINT))", vec!["3"]),
            ("SELECT div(NULL, 2)", vec!["NULL"]),
            ("SELECT arrow_typeof(div(7, 2))", vec!["Decimal128(38, 0)"]),
            ("SELECT div(a, b) FROM (VALUES (7, 2), (-7, 2), (NULL, 1)) v(a, b)", vec!["3", "-3", "NULL"]),
        ];
        for (sql, want) in cases {
            assert_eq!(values(&ctx, sql).await.unwrap(), want, "{sql}");
        }
    }

    #[tokio::test]
    async fn div_refuses_a_zero_divisor_and_a_double() {
        let ctx = SessionContext::new();
        ctx.register_udf(udf());
        let err = values(&ctx, "SELECT div(7, 0)").await.unwrap_err().to_string();
        assert!(err.contains("division by zero"), "{err}");
        let err = values(&ctx, "SELECT div(CAST(7 AS DOUBLE), 2)").await.unwrap_err().to_string();
        assert!(err.contains("div takes whole numbers"), "{err}");
    }
}
