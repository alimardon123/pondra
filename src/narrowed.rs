//! A cast that gives a value less than it had, as a function of its own (`pondra_narrowed`): a decimal's to fewer decimals
//! (`CAST(d AS DECIMAL(9, 0))`), one's of 16 digits or more to a float, and a timestamp's to a TIME or a DATE.
//!
//! - A filter on it has to ask for the values that round there. DataFusion moves a cast over to the literal it is compared with
//!   (`CAST(d AS DECIMAL(9, 0)) = 0` as `d = 0.0`), which is right only for a cast that loses nothing: 0.1 and 0.4 were not
//!   found, and a DELETE by such a filter missed them. The function says which values give an answer (`preimage`), so the
//!   filter is `d >= -0.4 AND d < 0.5`, right, and still read from a file's statistics.
//! - A decimal is the float nearest to it (`nearest`), as Postgres, DuckDB and the float's own text have it. Arrow divides the
//!   digits by their scale, which rounds twice past 15 digits: `0.12345678901234567`, a DOUBLE's shortest text, was stored as
//!   the DOUBLE beside it, and a row was not found by its own digits, one time in ten.
//! - A float is the decimal its text shows (`decimals`), as Postgres has it: Arrow multiplies it by ten to the scale in DOUBLEs,
//!   so `1.005` went to `1.00`, where its text is `1.01`. Postgres keeps 15 digits of a DOUBLE (6 of a REAL); here every digit the text shows is kept.
//! - A timestamp's time of day starts again each day. DataFusion reads any cast of one time to another as keeping the order,
//!   so a file whose timestamps went from 22:00 to 01:00 of the next day was skipped for `ts::time > '23:00'`, and rows in
//!   the order of a timestamp were taken for sorted by its time.
//! - A timestamp's DATE is asked of the timestamp too: `ts::date = '2026-04-09'` is `ts >= '2026-04-09' AND ts < '2026-04-10'`, by the
//!   clock of its zone, so files, pages and batches are passed over by it, and no row's day is worked out. A day beside anything but a
//!   constant (a join's, a top N's, a subquery's) is a plain cast again (`DaysCast`): files are passed over by a cast, not by a function.
use crate::file_numbers::units;
use pondra_base::columnar::answered;
use pondra_base::date_trunc::{days_asked_of, is_day_of};
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{ArrowPrimitiveType, DataType, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, DecimalType, Float32Type, Float64Type};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::prelude::SessionContext;
use std::cell::RefCell;
use std::fmt::Write;
use std::sync::{Arc, LazyLock};

/// `pondra_narrowed(x, NULL::t)`: x cast to t, a decimal, a float, a TIME or a DATE, refused where it doesn't fit; `pondra_try_narrowed`
/// (`lenient`, under a TRY_CAST) gives NULL for it instead. (A float's cast to a decimal is its text's, `decimals`, in `cast_as`.)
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

/// The powers of ten a DOUBLE holds exactly.
const TENS: [f64; 23] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22];

/// A moment's day that no constant was beside, as the cast it was written as: DataFusion skips files and row groups by
/// `CAST(ts AS DATE) = 5`, which a join's or a top N's filter asks as the query runs, and by no function. (After the simplifier, which
/// asked the constants' of the moment itself.)
#[derive(Debug)]
pub(crate) struct DaysCast;

impl OptimizerRule for DaysCast {
    fn name(&self) -> &str { "pondra_days_cast" }
    fn apply_order(&self) -> Option<ApplyOrder> { Some(ApplyOrder::BottomUp) }
    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        crate::optimize::rewrite_typed(plan, |e| day_of(e).is_some(), |e, _| day_of(e))
    }
}

/// The cast that `e`, a `pondra_narrowed` to a DATE, came from (`rounded`).
fn day_of(e: &Expr) -> Option<Expr> {
    let Expr::ScalarFunction(f) = e else { return None };
    let ([x, Expr::Literal(ScalarValue::Date32(None), _)], Some(narrowed)) = (&f.args[..], f.func.inner().downcast_ref::<Narrowed>()) else { return None };
    let x = Box::new(x.clone());
    Some(if narrowed.lenient { Expr::TryCast(TryCast::new(x, DataType::Date32)) } else { Expr::Cast(Cast::new(x, DataType::Date32)) })
}

/// Whether Arrow's cast of a `from` to a `to` gives another value than the text does: a decimal to a float it may miss the float
/// nearest to (it is right where both the digits and the power of ten they are divided by are exact, and, for a REAL, their
/// quotient's second rounding has no tie to miss), and a float to a decimal always (Arrow multiplies it in DOUBLEs).
pub(crate) fn misses(from: &DataType, to: &DataType) -> bool {
    if from.is_floating() {
        return to.is_decimal();
    }
    // (a whole number or a text into a decimal of negative scale: Arrow cuts it where the digits are to round, half away from zero)
    if (from.is_integer() || from.is_string()) && matches!(to, DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s) | DataType::Decimal256(_, s) if *s < 0) {
        return true;
    }
    let (DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) | DataType::Decimal256(p, s)) = from else { return false };
    match to {
        DataType::Float64 => *p > 15 || !(0..=22).contains(s),
        DataType::Float32 => *p > 7 || !(0..=8).contains(s),
        _ => false,
    }
}

/// A column of a type Arrow's cast to `to` `misses`, as `to`: a float's text at the decimal's scale, a whole number's or a text's
/// rounded to a negative scale (`decimals`), or the float
/// nearest to a decimal (`nearest`).
pub(crate) fn told(c: &ArrayRef, to: &DataType) -> Result<ArrayRef> { if to.is_decimal() { decimals(c, to) } else { nearest(c, to) } }

/// The DOUBLE nearest to `digits` at scale `s`: one division where both are exact, two where they tell it (`quotient`), else as the text
/// is read.
fn double(digits: i128, s: i8) -> f64 {
    let at = usize::try_from(s).ok();
    match at.and_then(|s| TENS.get(s)) {
        Some(ten) if digits.unsigned_abs() <= 1 << f64::MANTISSA_DIGITS => digits as f64 / ten,
        _ => at.and_then(|s| WHOLE_TENS.get(s)).and_then(|ten| quotient(digits, *ten)).unwrap_or_else(|| read(digits, s)),
    }
}

/// Ten to each scale a decimal has, as a float and what that is off by, itself a float.
const WHOLE_TENS: [(f64, f64); 39] = {
    let mut tens = [(1.0, 0.0); 39];
    let (mut ten, mut s) = (1i128, 0);
    while s < 39 {
        let near = ten as f64;
        tens[s] = (near, (ten - near as i128) as f64);
        s += 1;
        if s < 39 {
            ten *= 10;
        }
    }
    tens
};

/// The float nearest to `digits` over `ten` (of `WHOLE_TENS`), by the division of floats and by what that leaves: long division, with
/// a float for a digit. None where the two floats beside it are as near as this can tell, as a whole number of 17 digits may lie.
fn quotient(digits: i128, ten: (f64, f64)) -> Option<f64> {
    // (what 53 digits of a float leave of the `digits`)
    let high = digits as f64;
    let low = (digits - high as i128) as f64;
    let over = high / ten.0;
    // (`over * ten.0` and what that is off by, exactly: each in halves of 26 digits, whose products are exact: Dekker, 1971)
    let halves = |x: f64| {
        let up = x * 134_217_729.0;
        let first = up - (up - x);
        (first, x - first)
    };
    let (product, (a, b), (c, d)) = (over * ten.0, halves(over), halves(ten.0));
    let off = ((a * c - product) + a * d + b * c) + b * d;
    let more = ((high - product) - off + low - over * ten.1) / ten.0;
    // (every step after the first division is off by less than 2^-100 of `over`)
    let doubt = over.abs() * f64::from_bits((1023 - 90) << 52);
    let (least, most) = (over + (more - doubt), over + (more + doubt));
    (least == most).then_some(least)
}

/// The float nearest to `digits` at scale `s`, by its text.
fn read<F: std::str::FromStr<Err = std::num::ParseFloatError>>(digits: impl std::fmt::Display, s: i8) -> F { format!("{digits}e{}", -i32::from(s)).parse().expect("digits and an exponent") }

/// A column of decimals as the floats nearest to them (`to`: DOUBLE or REAL).
fn nearest(c: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let real = *to == DataType::Float32;
    if let DataType::Decimal256(_, s) = *c.data_type() {
        let c = c.as_primitive::<Decimal256Type>();
        return Ok(if real { Arc::new(c.unary::<_, Float32Type>(|v| read(v, s))) } else { Arc::new(c.unary::<_, Float64Type>(|v| read(v, s))) });
    }
    let s = scale(c.data_type()).unwrap_or_default();
    let c = cast(c, &DataType::Decimal128(38, s))?;
    let c = c.as_primitive::<Decimal128Type>();
    Ok(if real { Arc::new(c.unary::<_, Float32Type>(|v| read(v, s))) } else { Arc::new(c.unary::<_, Float64Type>(|v| double(v, s))) })
}

/// A decimal's scale (128 bits or fewer: `preimage` counts in i128).
fn scale(t: &DataType) -> Option<i8> {
    match t {
        DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s) => Some(*s),
        _ => None,
    }
}

/// A DOUBLE or a REAL, the floats a decimal is read from: what each holds, and how its quotients round.
trait Float: Copy + PartialEq + std::fmt::LowerExp {
    /// The float as a DOUBLE (exact for a REAL).
    fn wide(self) -> f64;
    /// `d` over ten to the `k`, rounded as this float is: the float the decimal of `d` at `k` places is.
    fn over(d: f64, k: usize) -> Self;
    /// Whether this is a number (not NaN, not an infinity).
    fn finite(self) -> bool;
    /// How far a value may be from the number its text shows once it is multiplied, as a share of it (a little over the two
    /// roundings, half a unit in the last place each).
    const EPS: f64;
    /// Digits below this, over ten to at most this many places, are divided exactly rounded: both are exact, and a REAL's
    /// quotient rounds twice (as a DOUBLE, then as a REAL) without a tie to miss.
    const LIMIT: f64;
    const PLACES: usize;
}

impl Float for f64 {
    fn wide(self) -> f64 { self }
    fn over(d: f64, k: usize) -> f64 { d / TENS[k] }
    fn finite(self) -> bool { self.is_finite() }
    const EPS: f64 = 5e-16;
    const LIMIT: f64 = 1e15;
    const PLACES: usize = 22;
}

impl Float for f32 {
    fn wide(self) -> f64 { f64::from(self) }
    fn over(d: f64, k: usize) -> f32 { (d / TENS[k]) as f32 }
    fn finite(self) -> bool { self.is_finite() }
    const EPS: f64 = 1.3e-7;
    const LIMIT: f64 = 16_777_216.0;
    const PLACES: usize = 10;
}

/// The decimal of `v` at scale `s`, half away from zero, by one of two quick ways to the float's own text. None where neither
/// tells: then the text does (`decimals`).
fn at_scale<F: Float>(v: F, s: i8) -> Option<i128> {
    let s = usize::try_from(s).ok().filter(|s| *s <= 22)?;
    let x = v.wide();
    // (the first way: the product is near enough to the text's value that its rounding is the text's, unless it is near a tie)
    let y = x * TENS[s];
    if y.abs() < 1e15 && (y.abs().fract() - 0.5).abs() > y.abs() * F::EPS {
        return Some(y.round() as i128);
    }
    // (the second: the first number of places k whose digits, divided back, are the float; those digits are the text's)
    for k in 0..=s.min(F::PLACES) {
        let d = (x * TENS[k]).round();
        if d.abs() >= F::LIMIT {
            break;
        }
        if F::over(d, k) == v {
            return Some(d as i128 * 10i128.pow((s - k) as u32));
        }
    }
    None
}

/// A Float32 or Float64 column (a Float16 goes through a Float32) as the decimal type `to`: each value the decimal its text shows
/// at the scale, half away from zero (`at_scale`, else the text). NULL where a value isn't a number or doesn't fit. A whole number's
/// or a text's column into a decimal of negative scale is the decimal of its digits, rounded to `to` (half away from zero).
fn decimals(c: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    Ok(match (c.data_type(), to) {
        (DataType::Float16, _) => return decimals(&cast(c, &DataType::Float32)?, to),
        (DataType::Float32, DataType::Decimal32(p, s)) => column::<Float32Type, Decimal32Type>(c, *p, *s)?,
        (DataType::Float32, DataType::Decimal64(p, s)) => column::<Float32Type, Decimal64Type>(c, *p, *s)?,
        (DataType::Float32, DataType::Decimal128(p, s)) => column::<Float32Type, Decimal128Type>(c, *p, *s)?,
        (DataType::Float32, DataType::Decimal256(p, s)) => column::<Float32Type, Decimal256Type>(c, *p, *s)?,
        (DataType::Float64, DataType::Decimal32(p, s)) => column::<Float64Type, Decimal32Type>(c, *p, *s)?,
        (DataType::Float64, DataType::Decimal64(p, s)) => column::<Float64Type, Decimal64Type>(c, *p, *s)?,
        (DataType::Float64, DataType::Decimal128(p, s)) => column::<Float64Type, Decimal128Type>(c, *p, *s)?,
        (DataType::Float64, DataType::Decimal256(p, s)) => column::<Float64Type, Decimal256Type>(c, *p, *s)?,
        // (a whole number or a text is first the decimal of its digits, a text's with 38 places, and that is rounded to `to`)
        (from, to) if to.is_decimal() && (from.is_integer() || from.is_string()) => {
            let digits = if from.is_string() { DataType::Decimal256(76, 38) } else { DataType::Decimal128(38, 0) };
            return Ok(cast(&cast(c, &digits)?, to)?);
        }
        (from, to) => return Err(DataFusionError::Internal(format!("{from} as {to}: not a float to a decimal"))),
    })
}

/// A float column as the decimals of `T`, `p` digits at scale `s` (`decimals`).
fn column<A, T>(c: &ArrayRef, p: u8, s: i8) -> Result<ArrayRef>
where
    A: ArrowPrimitiveType,
    A::Native: Float,
    T: DecimalType,
    T::Native: TryFrom<i128>,
{
    // (past 38 digits every i128 is under the precision, so the bound is none)
    let bound = 10i128.checked_pow(u32::from(p)).unwrap_or(i128::MAX);
    // (one buffer for the whole column: a text is written only where neither quick way tells)
    let text = RefCell::new(String::new());
    let values = c.as_primitive::<A>().unary_opt::<_, T>(|v| {
        if !v.finite() {
            return None;
        }
        match at_scale(v, s).filter(|n| n.abs() < bound) {
            Some(n) => T::Native::try_from(n).ok(),
            None => {
                let mut buf = text.borrow_mut();
                buf.clear();
                write!(buf, "{v:e}").ok()?;
                units::<T>(&buf, p, s).ok()
            }
        }
    });
    Ok(Arc::new(values.with_precision_and_scale(p, s)?))
}

impl ScalarUDFImpl for Narrowed {
    fn name(&self) -> &str { if self.lenient { "pondra_try_narrowed" } else { "pondra_narrowed" } }
    fn signature(&self) -> &Signature { &self.signature }
    /// The type asked for, one of a negative scale as the whole numbers it rounds to (`optimize::whole_casts` casts it on to those):
    /// DataFusion reads the constant beside a cast at its inner type's scale, and divides by zero where that is negative.
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(crate::type_names::whole_type(&types[1]).unwrap_or_else(|| types[1].clone())) }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (to, whole) = (args.arg_fields[1].data_type().clone(), args.return_field.data_type().clone());
        // (the second argument is one value, only its type is read: a column of rows is never made of it)
        let args = ScalarFunctionArgs { args: args.args.into_iter().take(1).collect(), ..args };
        answered(args, |a| {
            let rounded = crate::leaves::cast_as(&a.args[0].to_array(a.number_rows)?, &to, self.lenient)?;
            Ok(if to == whole { rounded } else { cast(&rounded, &whole)? })
        })
    }

    /// The values that round to `lit`, from the first up to (not with) the one after the last: half a unit to each side, a
    /// value halfway rounding away from zero. A TRY_CAST's, NULL where a value doesn't fit, says none: its filter keeps the
    /// function.
    fn preimage(&self, args: &[Expr], lit: &Expr, info: &SimplifyContext) -> Result<PreimageResult> {
        if let Expr::Literal(ScalarValue::Date32(Some(day)), _) = lit {
            return days_asked_of(&args[0], *day, *day, info);
        }
        let (Expr::Literal(answer, _), false) = (lit, self.lenient) else { return Ok(PreimageResult::None) };
        if crate::type_names::whole_type(&info.get_data_type(&args[1])?).is_some() {
            return Ok(PreimageResult::None); // (rounded to tens: `answer`'s own unit isn't what it was rounded to)
        }
        let from = info.get_data_type(&args[0])?;
        Ok(match rounding_to(answer, &from) {
            Some((first, after)) => PreimageResult::Range { expr: args[0].clone(), interval: Box::new(Interval::try_new(first, after)?) },
            None => PreimageResult::None,
        })
    }
}

/// The values of type `from` that round to `answer`, a decimal or a float: the first, and the one after the last (the same
/// where none does: each is then the first above it). None where they can't be counted.
fn rounding_to(answer: &ScalarValue, from: &DataType) -> Option<(ScalarValue, ScalarValue)> {
    let value = |v: i128| Some(match from {
        DataType::Decimal32(p, s) => ScalarValue::Decimal32(Some(i32::try_from(v).ok()?), *p, *s),
        DataType::Decimal64(p, s) => ScalarValue::Decimal64(Some(i64::try_from(v).ok()?), *p, *s),
        DataType::Decimal128(p, s) => ScalarValue::Decimal128(Some(v), *p, *s),
        _ => return None,
    });
    let (DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s)) = *from else { return None };
    let last = 10i128.checked_pow(p.into())? - 1;
    // (a greater decimal is never a lesser float: the first past a point is found by halves)
    let first = |past: &dyn Fn(i128) -> bool| {
        let (mut lo, mut hi) = (-last, last + 1);
        while lo < hi {
            let middle = lo / 2 + hi / 2 + (lo % 2 + hi % 2).div_euclid(2);
            if past(middle) { hi = middle } else { lo = middle + 1 }
        }
        (lo <= last).then_some(lo)
    };
    match answer {
        ScalarValue::Float64(Some(f)) if f.is_finite() => return Some((value(first(&|v| double(v, s) >= *f)?)?, value(first(&|v| double(v, s) > *f)?)?)),
        ScalarValue::Float32(Some(f)) if f.is_finite() => return Some((value(first(&|v| read::<f32>(v, s) >= *f)?)?, value(first(&|v| read::<f32>(v, s) > *f)?)?)),
        _ => {}
    }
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
    Some((value(first)?, value(after)?))
}

/// Whether a cast of a `from` to a `to` starts again each day: a timestamp's time.
fn daily(from: &DataType, to: &DataType) -> bool { matches!((from, to), (DataType::Timestamp(..), DataType::Time32(_) | DataType::Time64(_))) }

/// Whether `e` casts something to a decimal (a constant is as Arrow rounds it, unless it is a float: its text is read), to a float,
/// to a TIME or to a DATE: what `rounded` may change.
pub(crate) fn may_round(e: &Expr) -> bool {
    matches!(e, Expr::Cast(Cast { field, expr, .. }) | Expr::TryCast(TryCast { field, expr, .. })
        if matches!(field.data_type(), DataType::Float32 | DataType::Float64 | DataType::Time32(_) | DataType::Time64(_) | DataType::Date32)
            || field.data_type().is_decimal() && !matches!(expr.as_ref(), Expr::Literal(v, _) if !misses(&v.data_type(), field.data_type())))
}

/// A cast of a decimal to one of fewer decimals, or to a float Arrow may miss, or of a float to a decimal, or of a timestamp to a
/// TIME or a DATE, as its `pondra_narrowed` (in `casts::Rounds`); a constant's as the value it is, for what reads a literal.
pub(crate) fn rounded(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (value, to, lenient) = match &e {
        Expr::Cast(c) if may_round(&e) => (&c.expr, c.field.data_type(), false),
        Expr::TryCast(c) if may_round(&e) => (&c.expr, c.field.data_type(), true),
        _ => return Ok(Transformed::no(e)),
    };
    let loses = |from: DataType| misses(&from, to) || daily(&from, to) || is_day_of(&from, to) || scale(&from).zip(scale(to)).is_some_and(|(from, to)| from > to);
    if !value.get_type(schema).is_ok_and(loses) {
        return Ok(Transformed::no(e));
    }
    if let Expr::Literal(v, m) = value.as_ref() {
        return Ok(Transformed::yes(Expr::Literal(ScalarValue::try_from_array(&crate::leaves::cast_as(&v.to_array()?, to, lenient)?, 0)?, m.clone())));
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

    /// Two divisions give the float that the decimal's text is read as, whatever its digits and scale, but for the few they leave to it;
    /// halfway between two floats they always do.
    #[test]
    fn a_long_decimal_is_divided_to_the_float_its_text_is() {
        let (mut seed, mut left) = (7u64, 0);
        for i in 0..400_000usize {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let digits = (i128::from(seed) * 1_000_003 * i128::from(seed >> 33) + i128::from(seed >> 40)) % 10i128.pow(17 + (i % 22) as u32);
            let s = (i / 22 % 39) as i8;
            match quotient(digits, WHOLE_TENS[s as usize]) {
                Some(x) => assert_eq!(x.to_bits(), read::<f64>(digits, s).to_bits(), "{digits}e-{s}"),
                None => left += 1,
            }
            assert_eq!(double(-digits, s).to_bits(), read::<f64>(-digits, s).to_bits(), "-{digits}e-{s}");
        }
        assert!(left < 1_000, "{left} of 400,000 left to their text");
        for halfway in [(1i128 << 53) + 1, (1 << 60) + (1 << 7), 5 * ((1 << 54) + 2)] {
            let s = i8::from(halfway % 5 == 0);
            assert_eq!(quotient(halfway, WHOLE_TENS[s as usize]), None, "{halfway}e-{s}");
            assert_eq!(double(halfway, s), read::<f64>(halfway, s));
        }
    }

    /// Every decimal is the float its text is, and the range of a float holds the decimals that are it and no others.
    #[test]
    fn a_decimal_is_the_float_nearest_to_it() {
        let mut seed = 7u64;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            i128::from(seed >> 1) * 1_000_003 + i128::from(seed >> 40)
        };
        for (p, s) in [(17u8, 17i8), (18, 2), (26, 26), (38, 10), (38, 0), (30, 25)] {
            let from = DataType::Decimal128(p, s);
            assert!(misses(&from, &DataType::Float64) && misses(&from, &DataType::Float32));
            let digits: Vec<i128> = (0..200).map(|i| next() % 10i128.pow(1 + i % u32::from(p)) * if i % 2 == 0 { 1 } else { -1 }).collect();
            let c: ArrayRef = Arc::new(datafusion::arrow::array::Decimal128Array::from(digits.clone()).with_precision_and_scale(p, s).unwrap());
            let (double, real) = (nearest(&c, &DataType::Float64).unwrap(), nearest(&c, &DataType::Float32).unwrap());
            for (i, v) in digits.iter().enumerate() {
                let text = <Decimal128Type as datafusion::arrow::datatypes::DecimalType>::format_decimal(*v, p, s);
                assert_eq!(double.as_primitive::<Float64Type>().value(i), text.parse::<f64>().unwrap(), "{text}");
                assert_eq!(real.as_primitive::<Float32Type>().value(i), text.parse::<f32>().unwrap(), "{text}");
                let value = |v: i128| ScalarValue::Decimal128(Some(v), p, s);
                for floats in [&double, &real] {
                    let Some((first, after)) = rounding_to(&ScalarValue::try_from_array(floats, i).unwrap(), &from) else { continue };
                    assert!(first <= value(*v) && value(*v) < after, "{text}: {first} up to {after}");
                    let is = |v: &ScalarValue| nearest(&v.to_array().unwrap(), floats.data_type()).unwrap().as_ref() == floats.slice(i, 1).as_ref();
                    let before = |v: &ScalarValue| if let ScalarValue::Decimal128(Some(n), ..) = v { value(n - 1) } else { unreachable!() };
                    assert!(is(&first) && !is(&after) && !is(&before(&first)) && is(&before(&after)), "{text}: {first} up to {after}");
                }
            }
        }
        assert!(!misses(&DataType::Decimal128(15, 2), &DataType::Float64) && !misses(&DataType::Int64, &DataType::Float64));
        let none = rounding_to(&ScalarValue::Float64(Some(0.1)), &DataType::Decimal128(20, 0)).unwrap();
        assert_eq!(none, (ScalarValue::Decimal128(Some(1), 20, 0), ScalarValue::Decimal128(Some(1), 20, 0)), "no whole number is 0.1: the first above it");
        assert_eq!(rounding_to(&ScalarValue::Float64(Some(f64::NAN)), &DataType::Decimal128(20, 0)), None);
        assert_eq!(rounding_to(&ScalarValue::Float64(Some(1e300)), &DataType::Decimal128(20, 0)), None);
    }

    #[test]
    fn a_range_that_cant_be_counted_is_none() {
        let last = ScalarValue::Decimal128(Some(10i128.pow(38) - 1), 38, 0);
        assert_eq!(rounding_to(&last, &DataType::Decimal128(38, 2)), None);
        assert_eq!(rounding_to(&ScalarValue::Decimal128(Some(1), 9, 2), &DataType::Decimal128(9, 2)), None, "nothing is dropped");
        assert_eq!(rounding_to(&ScalarValue::Decimal128(None, 9, 0), &DataType::Decimal128(9, 2)), None);
    }

    /// A float at a scale is the decimal its text shows, one value a case, through the column function.
    #[test]
    fn a_float_at_a_scale_is_the_decimal_its_text_shows() {
        let at = |v: f64, s: i8| {
            let c: ArrayRef = Arc::new(datafusion::arrow::array::Float64Array::from(vec![v]));
            let out = decimals(&c, &DataType::Decimal128(38, s)).unwrap();
            (!out.is_null(0)).then(|| out.as_primitive::<Decimal128Type>().value(0))
        };
        for (v, s, want) in [
            (1.005, 2, Some(101)),
            (8.325, 2, Some(833)),
            (2.675, 2, Some(268)),
            (-1.005, 2, Some(-101)),
            (1e15, 10, Some(10i128.pow(25))),
            (0.1, 20, Some(10i128.pow(19))),
            (0.30000000000000004, 20, Some(30000000000000004000)),
            (123456789.123, 8, Some(12345678912300000)),
            (1e-7, 2, Some(0)),
            (5e-3, 2, Some(1)),
            (4.9e-324, 10, Some(0)),
            (1e300, 0, None),
            (f64::NAN, 2, None),
            (f64::INFINITY, 2, None),
            (f64::NEG_INFINITY, 2, None),
        ] {
            assert_eq!(at(v, s), want, "{v} at {s}");
        }
    }

    /// A REAL at a scale is the decimal of its own text (a REAL's 1.1 is 1.1, not 1.1000000238).
    #[test]
    fn a_real_at_a_scale_is_the_decimal_of_its_own_text() {
        let at = |v: f32, s: i8| {
            let c: ArrayRef = Arc::new(datafusion::arrow::array::Float32Array::from(vec![v]));
            let out = decimals(&c, &DataType::Decimal128(38, s)).unwrap();
            (!out.is_null(0)).then(|| out.as_primitive::<Decimal128Type>().value(0))
        };
        for (v, s, want) in [(1.1, 10, Some(11000000000)), (1234.567, 3, Some(1234567)), (16777216.0, 2, Some(1677721600)), (1.005, 2, Some(101))] {
            assert_eq!(at(v, s), want, "{v} at {s}");
        }
    }

    /// Where the quick ways tell, they are the text's digits: 20,000 values from a seeded generator (a multiplier, no crate), each
    /// at a scale of 0 to 10, as a DOUBLE and as a REAL.
    #[test]
    fn the_quick_ways_are_the_text_over_many_values() {
        let mut seed = 99u64;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as i64
        };
        let mut told = 0;
        for n in 0..20_000 {
            let i = next() % 2_000_001 - 1_000_000;
            let v = match n % 3 {
                0 => i as f64 * 0.001,
                1 => i as f64 / 7.0,
                _ => (2 * i + 1) as f64 * 0.005, // (halves: the ties)
            };
            let s = (next() % 11) as i8;
            if let Some(got) = at_scale(v, s) {
                told += 1;
                let text = format!("{v:e}");
                assert_eq!(units::<Decimal128Type>(&text, 38, s).ok(), Some(got), "{text} at {s}");
            }
            let w = v as f32;
            if let Some(got) = at_scale(w, s) {
                told += 1;
                let text = format!("{w:e}");
                assert_eq!(units::<Decimal128Type>(&text, 38, s).ok(), Some(got), "{text} at {s}");
            }
        }
        assert!(told > 1000, "{told} answers from the quick ways");
    }

    #[test]
    fn a_float_to_a_decimal_is_misread_by_arrow() {
        for from in [DataType::Float16, DataType::Float32, DataType::Float64] {
            assert!(misses(&from, &DataType::Decimal32(9, 2)) && misses(&from, &DataType::Decimal256(76, 10)));
        }
        assert!(!misses(&DataType::Float64, &DataType::Int64) && !misses(&DataType::Int64, &DataType::Decimal128(10, 2)));
    }
}
