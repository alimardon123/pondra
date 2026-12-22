//! A cast of a decimal to one of fewer decimals (`CAST(d AS DECIMAL(9, 0))`), as a function of its own (`pondra_narrowed`): it
//! rounds, and a filter on it has to ask for the values that round there. DataFusion moves a cast over to the literal it is
//! compared with (`CAST(d AS DECIMAL(9, 0)) = 0` as `d = 0.0`), which is right only for a cast that loses nothing: 0.1 and
//! 0.4 were not found, and a DELETE by such a filter missed them. The function says which values give an answer
//! (`preimage`), so the filter is `d >= -0.4 AND d < 0.5`, right, and still read from a file's statistics.
use pondra_base::columnar::answered;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use std::sync::{Arc, LazyLock};

/// `pondra_narrowed(x, NULL::DECIMAL(p, s))`: x cast to that decimal, refused where it doesn't fit; `pondra_try_narrowed`
/// (`lenient`, under a TRY_CAST) gives NULL for it instead.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Narrowed {
    lenient: bool,
    signature: Signature,
}

static NARROWED: LazyLock<[Arc<ScalarUDF>; 2]> = LazyLock::new(|| [false, true].map(|lenient| Arc::new(ScalarUDF::new_from_impl(Narrowed { lenient, signature: Signature::any(2, Volatility::Immutable) }))));

pub fn register(ctx: &SessionContext) {
    for f in NARROWED.iter() {
        ctx.register_udf(f.as_ref().clone());
    }
}

/// A decimal's scale (128 bits or fewer: `preimage` counts in i128).
fn scale(t: &DataType) -> Option<i8> {
    match t {
        DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s) => Some(*s),
        _ => None,
    }
}

impl ScalarUDFImpl for Narrowed {
    fn name(&self) -> &str { if self.lenient { "pondra_try_narrowed" } else { "pondra_narrowed" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[1].clone()) }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let to = args.return_field.data_type().clone();
        // (the second argument is one value, only its type is read: a column of rows is never made of it)
        let args = ScalarFunctionArgs { args: args.args.into_iter().take(1).collect(), ..args };
        answered(args, |a| crate::leaves::cast_as(&a.args[0].to_array(a.number_rows)?, &to, self.lenient))
    }

    /// The values that round to `lit`, from the first up to (not with) the one after the last: half a unit to each side, a
    /// value halfway rounding away from zero. A TRY_CAST's, NULL where a value doesn't fit, says none: its filter keeps the
    /// function.
    fn preimage(&self, args: &[Expr], lit: &Expr, info: &SimplifyContext) -> Result<PreimageResult> {
        let (Expr::Literal(answer, _), false) = (lit, self.lenient) else { return Ok(PreimageResult::None) };
        let from = info.get_data_type(&args[0])?;
        Ok(match rounding_to(answer, &from) {
            Some((first, after)) => PreimageResult::Range { expr: args[0].clone(), interval: Box::new(Interval::try_new(first, after)?) },
            None => PreimageResult::None,
        })
    }
}

/// The values of type `from` that round to the decimal `answer`: the first, and the one after the last. None where they
/// can't be counted.
fn rounding_to(answer: &ScalarValue, from: &DataType) -> Option<(ScalarValue, ScalarValue)> {
    let n = match answer {
        ScalarValue::Decimal32(Some(n), ..) => i128::from(*n),
        ScalarValue::Decimal64(Some(n), ..) => i128::from(*n),
        ScalarValue::Decimal128(Some(n), ..) => *n,
        _ => return None,
    };
    let dropped = u32::try_from(i32::from(scale(from)?) - i32::from(scale(&answer.data_type())?)).ok().filter(|d| *d > 0)?;
    let unit = 10i128.checked_pow(dropped)?;
    let (middle, half) = (n.checked_mul(unit)?, unit / 2);
    // (halfway rounds away from zero: below zero the half on the near side is in, above it the one on the near side)
    let first = middle.checked_sub(half)?.checked_add((n <= 0) as i128)?;
    let after = middle.checked_add(half)?.checked_add((n < 0) as i128)?;
    let value = |v: i128| Some(match from {
        DataType::Decimal32(p, s) => ScalarValue::Decimal32(Some(i32::try_from(v).ok()?), *p, *s),
        DataType::Decimal64(p, s) => ScalarValue::Decimal64(Some(i64::try_from(v).ok()?), *p, *s),
        DataType::Decimal128(p, s) => ScalarValue::Decimal128(Some(v), *p, *s),
        _ => return None,
    });
    Some((value(first)?, value(after)?))
}

/// Whether `e` casts something but a constant to a decimal: what `read` may change.
pub(crate) fn to_decimal(e: &Expr) -> bool {
    matches!(e, Expr::Cast(Cast { field, expr, .. }) | Expr::TryCast(TryCast { field, expr, .. }) if scale(field.data_type()).is_some() && !matches!(expr.as_ref(), Expr::Literal(..)))
}

/// A cast of a decimal to one of fewer decimals as its `pondra_narrowed` (in `casts::Rounds`).
pub(crate) fn read(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (value, to, lenient) = match &e {
        Expr::Cast(c) if to_decimal(&e) => (&c.expr, c.field.data_type(), false),
        Expr::TryCast(c) if to_decimal(&e) => (&c.expr, c.field.data_type(), true),
        _ => return Ok(Transformed::no(e)),
    };
    let loses = |from: DataType| scale(&from).zip(scale(to)).is_some_and(|(from, to)| from > to);
    if !value.get_type(schema).is_ok_and(loses) {
        return Ok(Transformed::no(e));
    }
    let to = Expr::Literal(ScalarValue::try_from(to)?, None);
    Ok(Transformed::yes(match e {
        Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) => NARROWED[lenient as usize].call(vec![*expr, to]),
        e => e,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The range says of every value what the cast itself does: for each value near each answer, in the range or not.
    #[test]
    fn a_filter_asks_for_the_values_that_round_there() {
        for (from, to) in [(DataType::Decimal128(9, 1), DataType::Decimal128(9, 0)), (DataType::Decimal128(9, 3), DataType::Decimal128(6, 1)), (DataType::Decimal64(12, 2), DataType::Decimal64(12, -1))] {
            let raw = |v: i64| match &from {
                DataType::Decimal64(p, s) => ScalarValue::Decimal64(Some(v), *p, *s),
                DataType::Decimal128(p, s) => ScalarValue::Decimal128(Some(v.into()), *p, *s),
                _ => unreachable!(),
            };
            let whole = 10i64.pow((scale(&from).unwrap() - scale(&to).unwrap()) as u32);
            for v in -3 * whole..=3 * whole {
                let given = raw(v);
                let rounds_to = ScalarValue::try_from_array(&crate::casts::into(&given.to_array().unwrap(), &to).unwrap(), 0).unwrap();
                for answer in -2i64..=2 {
                    let answer = match &to {
                        DataType::Decimal64(p, s) => ScalarValue::Decimal64(Some(answer), *p, *s),
                        DataType::Decimal128(p, s) => ScalarValue::Decimal128(Some(answer.into()), *p, *s),
                        _ => unreachable!(),
                    };
                    let (first, after) = rounding_to(&answer, &from).unwrap();
                    assert_eq!(first <= given && given < after, rounds_to == answer, "{given} of {from} to {answer} of {to}: {first} up to {after}");
                }
            }
        }
    }

    #[test]
    fn a_range_that_cant_be_counted_is_none() {
        let last = ScalarValue::Decimal128(Some(10i128.pow(38) - 1), 38, 0);
        assert_eq!(rounding_to(&last, &DataType::Decimal128(38, 2)), None);
        assert_eq!(rounding_to(&ScalarValue::Decimal128(Some(1), 9, 2), &DataType::Decimal128(9, 2)), None, "nothing is dropped");
        assert_eq!(rounding_to(&ScalarValue::Decimal128(None, 9, 0), &DataType::Decimal128(9, 2)), None);
    }
}
