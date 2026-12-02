//! Spark's `bround(…)` and `mode(…)`, as `spark_bround` and `spark_mode` (Pondra's own SQL keeps the names free; Spark
//! SQL's and `F.bround`, `F.mode` are these, through `Spark::names`).
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, ListArray};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Float32Type, Float64Type, Int64Type};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use std::collections::HashMap;
use std::sync::Arc;

/// `v / f` rounded half even: a remainder of exactly half goes to the even quotient.
fn div_half_even(v: i128, f: i128) -> i128 {
    let (q, r) = (v / f, v % f);
    let twice = r.unsigned_abs() * 2; // (|r| < f ≤ 10^38, so twice fits a u128)
    if twice > f.unsigned_abs() || (twice == f.unsigned_abs() && q % 2 != 0) { q + v.signum() } else { q }
}

/// A whole number rounded half even to `scale` places: a negative scale rounds to tens (-1), hundreds (-2), …; None
/// where the answer passes an i128.
fn half_even_whole(v: i128, scale: i64) -> Option<i128> {
    if scale >= 0 {
        return Some(v);
    }
    match u32::try_from(-scale).ok().and_then(|k| 10i128.checked_pow(k)) {
        Some(f) => div_half_even(v, f).checked_mul(f),
        None => Some(0), // (a place past i128's digits: every value here is below half of it)
    }
}

/// A DECIMAL's unscaled `v` at `s` places, rounded half even to `scale` places, unscaled at `to` places (`to` is `scale`
/// or more); None where it passes an i128.
fn half_even_unscaled(v: i128, s: i64, scale: i64, to: i64) -> Option<i128> {
    if scale >= s {
        return 10i128.checked_pow(u32::try_from(to - s).ok()?)?.checked_mul(v);
    }
    let q = match u32::try_from(s - scale).ok().and_then(|k| 10i128.checked_pow(k)) {
        Some(f) => div_half_even(v, f),
        None => 0,
    };
    10i128.checked_pow(u32::try_from(to - scale).ok()?)?.checked_mul(q)
}

/// A float's shortest decimal (`shown`, its `{:e}`: the digits that read back as it, as Java's `toString` writes them)
/// rounded half even to `scale` places, as Spark's `BigDecimal(v.toString).setScale(scale, HALF_EVEN)` rounds it, not its
/// binary value: 2.675 is 2.68 to 2 places, where 2.675 × 100 is 267.49999…. The answer's text (`d…e…`), or None where
/// nothing is past the place.
fn half_even_text(shown: &str, scale: i64) -> Option<String> {
    let (mantissa, exp) = shown.split_once('e')?;
    let exp: i64 = exp.parse().ok()?;
    let digits: Vec<u8> = mantissa.bytes().filter(u8::is_ascii_digit).map(|b| b - b'0').collect();
    let keep = exp + 1 + scale; // (the value is 0.d1d2… × 10^(exp + 1): the digits up to the scale's place)
    if keep >= digits.len() as i64 {
        return None;
    }
    let k = keep.max(0) as usize;
    let mut kept = digits[..k].to_vec();
    let rest = &digits[k..]; // (with keep below 0, zeros come before these: the answer is 0)
    let up = keep >= 0 && (rest[0] > 5 || (rest[0] == 5 && (rest[1..].iter().any(|&d| d > 0) || kept.last().is_some_and(|d| d % 2 == 1))));
    if up {
        let mut at = kept.len();
        loop {
            if at == 0 {
                kept.insert(0, 1);
                break;
            }
            at -= 1;
            if kept[at] == 9 {
                kept[at] = 0;
            } else {
                kept[at] += 1;
                break;
            }
        }
    }
    let whole: String = if kept.is_empty() { "0".into() } else { kept.iter().map(|&d| char::from(b'0' + d)).collect() };
    let sign = if mantissa.starts_with('-') { "-" } else { "" };
    Some(format!("{sign}{whole}e{}", exp + 1 - k as i64))
}

/// A DOUBLE rounded as Spark's `bround`; 0 is never -0, as a Java BigDecimal has none.
fn bround_f64(v: f64, scale: i64) -> f64 {
    if !v.is_finite() {
        return v;
    }
    let out = half_even_text(&format!("{v:e}"), scale).and_then(|t| t.parse().ok()).unwrap_or(v);
    if out == 0.0 { 0.0 } else { out }
}

/// A FLOAT rounded as Spark's `bround`: widened to a DOUBLE first (Spark's `BigDecimal(f.toDouble)`), so 2.675 as a FLOAT,
/// which is 2.67499995…, rounds to 2.67 (12-02 audit L16).
fn bround_f32(v: f32, scale: i64) -> f32 {
    bround_f64(f64::from(v), scale) as f32
}

/// The type of `bround(x, scale)`, as Spark's `RoundBase` types it: a whole number or a float keeps its type; a
/// DECIMAL(p, s) is DECIMAL(p - s + 1 + min(s, scale), min(s, scale)), one more whole digit for a carry (9.9 is 10), or
/// at a negative scale DECIMAL(max(p - s + 1, 1 - scale), 0), at most 38 digits.
fn bround_type(t: &DataType, scale: i64) -> DataType {
    match t {
        DataType::Decimal128(p, s) => {
            let (p, s) = (i64::from(*p), i64::from(*s));
            let whole = p - s + 1;
            match scale < 0 {
                true => DataType::Decimal128(whole.max(1 - scale).min(38) as u8, 0),
                false => {
                    let to = s.min(scale);
                    DataType::Decimal128((whole + to).min(38) as u8, to as i8)
                }
            }
        }
        t => t.clone(),
    }
}

/// A literal scale's value (None: a NULL scale), or an error for a scale that isn't a literal whole number.
fn scale_of(v: Option<&ScalarValue>) -> Result<Option<i64>> {
    match v.map(|v| v.cast_to(&DataType::Int64)) {
        None => plan_err!("bround(x, scale): the scale is a whole number written in the call, as Spark takes it, not a column"),
        Some(Ok(ScalarValue::Int64(s))) => Ok(s),
        Some(_) => plan_err!("bround(x, scale): the scale is a whole number"),
    }
}

/// Spark's `bround(x[, scale])` as `spark_bround`: `x` rounded half even (2.5 is 2, 3.5 is 4, -2.5 is -2) to `scale`
/// places (0 without one; a negative one rounds to tens, hundreds, …). A whole number or a float keeps its type, and a
/// DECIMAL's type is Spark's (`bround_type`); a DOUBLE rounds on its shortest decimal, as Spark's does (`half_even_text`),
/// and a whole number that passes its type is an error, as Spark's ANSI mode has it.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkBround {
    signature: Signature,
}

impl SparkBround {
    pub(super) fn new() -> SparkBround {
        SparkBround { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for SparkBround {
    fn name(&self) -> &str {
        "spark_bround"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        use DataType::*;
        let value = |t: &DataType| -> Result<DataType> {
            Ok(match t {
                Int8 | Int16 | Int32 | Int64 | Float32 | Float64 | Decimal128(..) => t.clone(),
                UInt8 | UInt16 | UInt32 => Int64,
                Float16 => Float32,
                Null | Utf8 | LargeUtf8 | Utf8View => Float64, // (Spark reads text as a DOUBLE here)
                Decimal32(p, s) | Decimal64(p, s) => Decimal128(*p, *s),
                Decimal256(p, s) if *p <= 38 => Decimal128(*p, *s),
                other => return plan_err!("bround(x, scale) takes a number, not {}", super::functions::spark_type(other)),
            })
        };
        let whole = |t: &DataType| matches!(t, Null | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64);
        match types {
            [x] => Ok(vec![value(x)?]),
            [x, s] if whole(s) => Ok(vec![value(x)?, s.clone()]), // (the scale as it is: a literal stays one, for the type)
            [_, s] => plan_err!("bround(x, scale): the scale is a whole number, not {}", super::functions::spark_type(s)),
            _ => plan_err!("bround takes 1 or 2 arguments: bround(x[, scale])"),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone()) // (`return_field_from_args` has the scale's)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let scale = match args.scalar_arguments.get(1) {
            Some(v) => scale_of(*v)?.unwrap_or(0),
            None => 0,
        };
        Ok(Arc::new(Field::new(self.name(), bround_type(args.arg_fields[0].data_type(), scale), true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let to = args.return_field.data_type().clone();
        let scale = match args.args.get(1) {
            Some(ColumnarValue::Scalar(v)) => scale_of(Some(v))?,
            Some(_) => return exec_err!("bround(x, scale): the scale is a whole number written in the call, not a column"),
            None => Some(0),
        };
        let Some(scale) = scale else {
            return Ok(ColumnarValue::Array(new_null_array(&to, n))); // (a NULL scale: NULL, as Spark's)
        };
        let x = args.args[0].to_array(n)?;
        let out: ArrayRef = match x.data_type() {
            DataType::Float64 => Arc::new(x.as_primitive::<Float64Type>().unary::<_, Float64Type>(|v| bround_f64(v, scale))),
            DataType::Float32 => Arc::new(x.as_primitive::<Float32Type>().unary::<_, Float32Type>(|v| bround_f32(v, scale))),
            DataType::Decimal128(_, s) => {
                let (s, DataType::Decimal128(p2, s2)) = (i64::from(*s), &to) else { return exec_err!("bround: a DECIMAL's answer is a DECIMAL") };
                let limit = 10i128.pow(u32::from(*p2));
                let d = x.as_primitive::<Decimal128Type>().try_unary::<_, Decimal128Type, datafusion::arrow::error::ArrowError>(|v| {
                    half_even_unscaled(v, s, scale, i64::from(*s2))
                        .filter(|r| r.unsigned_abs() < limit as u128)
                        .ok_or_else(|| datafusion::arrow::error::ArrowError::ComputeError(format!("bround of a DECIMAL passes DECIMAL({p2}, {s2})")))
                })?;
                Arc::new(d.with_precision_and_scale(*p2, *s2)?)
            }
            whole @ (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64) => {
                let (lo, hi): (i128, i128) = match whole {
                    DataType::Int8 => (i8::MIN.into(), i8::MAX.into()),
                    DataType::Int16 => (i16::MIN.into(), i16::MAX.into()),
                    DataType::Int32 => (i32::MIN.into(), i32::MAX.into()),
                    _ => (i64::MIN.into(), i64::MAX.into()),
                };
                let wide = datafusion::arrow::compute::cast(&x, &DataType::Int64)?;
                let r = wide.as_primitive::<Int64Type>().try_unary::<_, Int64Type, datafusion::arrow::error::ArrowError>(|v| {
                    half_even_whole(i128::from(v), scale)
                        .filter(|r| (lo..=hi).contains(r))
                        .map(|r| r as i64)
                        .ok_or_else(|| datafusion::arrow::error::ArrowError::ComputeError(format!("bround({v}, {scale}) passes {}", super::functions::spark_type(whole))))
                })?;
                datafusion::arrow::compute::cast(&r, whole)?
            }
            other => return exec_err!("bround of {other} isn't written here"),
        };
        Ok(ColumnarValue::Array(out))
    }
}

/// Spark's `mode(x)` as `spark_mode`: the most frequent value of the group, NULLs passed over (NULL where there is none);
/// a tie goes to the smallest of the tied values, as Spark's `mode(x, true)` picks (its `mode(x)` may pick any of them, so
/// this one is an answer it may give too).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkMode {
    signature: Signature,
}

impl SparkMode {
    pub(super) fn udaf() -> datafusion::logical_expr::AggregateUDF {
        datafusion::logical_expr::AggregateUDF::new_from_impl(SparkMode { signature: Signature::user_defined(Volatility::Immutable) })
    }
}

impl AggregateUDFImpl for SparkMode {
    fn name(&self) -> &str {
        "spark_mode"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x] => Ok(vec![x.clone()]),
            [x, DataType::Boolean | DataType::Null] => Ok(vec![x.clone(), DataType::Boolean]), // (Spark's `deterministic`: the smallest of a tie either way)
            [_, d] => plan_err!("mode(x, deterministic): deterministic is a boolean, not {}", super::functions::spark_type(d)),
            _ => plan_err!("mode takes 1 or 2 arguments: mode(x[, deterministic])"),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(Counts { of: args.return_field.data_type().clone(), counts: HashMap::new() }))
    }
    // (the state is the values seen and how often, as two lists)
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let of = args.return_field.data_type().clone();
        let list = |t: DataType| DataType::List(Arc::new(Field::new_list_field(t, true)));
        Ok(vec![
            Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "values"), list(of), true)),
            Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "counts"), list(DataType::Int64), true)),
        ])
    }
}

/// Each value seen and how often.
#[derive(Debug)]
struct Counts {
    of: DataType,
    counts: HashMap<ScalarValue, i64>,
}

impl Counts {
    fn add(&mut self, values: &ArrayRef, times: impl Fn(usize) -> i64) -> Result<()> {
        for r in (0..values.len()).filter(|&r| !values.is_null(r)) {
            *self.counts.entry(ScalarValue::try_from_array(values, r)?).or_insert(0) += times(r);
        }
        Ok(())
    }
}

impl Accumulator for Counts {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], |_| 1)
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (values, counts): (&ListArray, &ListArray) = (states[0].as_list::<i32>(), states[1].as_list::<i32>());
        for r in (0..values.len()).filter(|&r| !values.is_null(r)) {
            let (v, c) = (values.value(r), counts.value(r));
            let c = c.as_primitive::<Int64Type>();
            self.add(&v, |i| c.value(i))?;
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (values, counts): (Vec<_>, Vec<_>) = self.counts.iter().map(|(v, c)| (v.clone(), ScalarValue::Int64(Some(*c)))).unzip();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&values, &self.of)),
            ScalarValue::List(ScalarValue::new_list_nullable(&counts, &DataType::Int64)),
        ])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let most = self.counts.values().copied().max();
        let tied = self.counts.iter().filter(|(_, c)| Some(**c) == most).map(|(v, _)| v);
        match tied.min_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)) {
            Some(v) => Ok(v.clone()),
            None => ScalarValue::try_from(&self.of),
        }
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.counts.keys().map(ScalarValue::size).sum::<usize>() + self.counts.len() * std::mem::size_of::<i64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bround_is_spark_s() {
        assert_eq!(bround_f64(2.5, 0), 2.0);
        assert_eq!(bround_f64(3.5, 0), 4.0);
        assert_eq!(bround_f64(-2.5, 0), -2.0);
        assert_eq!(bround_f64(2.1267, 2), 2.13);
        assert_eq!(bround_f64(2.675, 2), 2.68); // (its shortest decimal is 2.675, exactly half: 8 is even)
        assert_eq!(bround_f64(2.665, 2), 2.66);
        assert_eq!(bround_f64(9.96, 1), 10.0);
        assert_eq!(bround_f64(125.0, -1), 120.0);
        assert_eq!(bround_f64(135.0, -1), 140.0);
        assert_eq!(bround_f64(0.4, 0).to_bits(), 0.0f64.to_bits());
        assert_eq!(bround_f64(-0.4, 0).to_bits(), 0.0f64.to_bits());
        assert_eq!(bround_f64(0.5, 0), 0.0);
        assert_eq!(bround_f64(1.5, 0), 2.0);
        assert_eq!(bround_f64(0.004, 1), 0.0);
        assert_eq!(bround_f64(1e300, -400), 0.0);
        assert_eq!(bround_f64(1.25e-10, 11), 1.2e-10);
        assert!(bround_f64(f64::NAN, 0).is_nan());
        assert_eq!(bround_f32(2.5, 0), 2.0);
        assert_eq!(bround_f32(2.675, 2), 2.67); // (PySpark 4.0.1: bround(CAST(2.675 AS FLOAT), 2) is 2.67, not its shortest decimal's 2.68)
        assert_eq!(half_even_whole(25, -1), Some(20));
        assert_eq!(half_even_whole(35, -1), Some(40));
        assert_eq!(half_even_whole(-25, -1), Some(-20));
        assert_eq!(half_even_whole(-26, -1), Some(-30));
        assert_eq!(half_even_whole(42, 2), Some(42));
        assert_eq!(half_even_unscaled(2345, 3, 2, 2), Some(234)); // (2.345 to 2.34: 4 is even)
        assert_eq!(half_even_unscaled(2355, 3, 2, 2), Some(236));
        assert_eq!(half_even_unscaled(250, 2, -1, 0), Some(0)); // (2.50 to tens)
        assert_eq!(half_even_unscaled(1500, 0, -3, 0), Some(2000));
        assert_eq!(half_even_unscaled(25, 1, 3, 1), Some(25)); // (nothing to round: the scale stays the input's)
        assert_eq!(bround_type(&DataType::Decimal128(5, 3), 2), DataType::Decimal128(5, 2));
        assert_eq!(bround_type(&DataType::Decimal128(5, 3), -1), DataType::Decimal128(3, 0));
        assert_eq!(bround_type(&DataType::Decimal128(5, 3), 4), DataType::Decimal128(6, 3));
    }
}
