//! Spark's `bround(…)`, `mode(…)` and `format_number(…)`, as `spark_bround`, `spark_mode` and `spark_format_number` (Pondra's
//! own SQL keeps the names free; Spark SQL's and `F.bround`, `F.mode`, `F.format_number` are these, through `Spark::names`).
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, ListArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Float32Type, Float64Type, Int64Type};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility};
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

/// A whole DECIMAL's unscaled `v` at `s` places, rounded up (or down) to `scale` places, as Spark's `ceil(x, scale)` and
/// `floor(x, scale)` round it: `v` itself where `scale` is `s` or more, else the places kept (0 at a negative scale, the
/// tens or hundreds it rounds to), unscaled as `bround_type` types it. None where it passes an i128.
fn rounded_unscaled(v: i128, s: i64, scale: i64, up: bool) -> Option<i128> {
    if scale >= s {
        return Some(v);
    }
    // (`q` the floor of `v` in places of 10^(s - scale), `r` the rest: a remainder makes a ceiling one more)
    let (q, r) = match u32::try_from(s - scale).ok().and_then(|k| 10i128.checked_pow(k)) {
        Some(d) => (v.div_euclid(d), v.rem_euclid(d)),
        None => (if v < 0 { -1 } else { 0 }, i128::from(v != 0)), // (a place past i128's digits: |v| is below it)
    };
    let k = if up && r != 0 { q + 1 } else { q };
    if scale >= 0 {
        Some(k)
    } else {
        k.checked_mul(10i128.checked_pow(u32::try_from(-scale).ok()?)?)
    }
}

/// A DOUBLE rounded up (or down) to `scale` places, as Spark's `ceil(x, scale)` and `floor(x, scale)` answer it (0 never -0).
fn rounded_f64(v: f64, scale: i64, up: bool) -> f64 {
    if !v.is_finite() {
        return v;
    }
    let round = |x: f64| if up { x.ceil() } else { x.floor() };
    let out = if scale >= 0 {
        let f = 10f64.powi(scale as i32);
        round(v * f) / f
    } else {
        let g = 10f64.powi((-scale) as i32);
        round(v / g) * g
    };
    if out == 0.0 { 0.0 } else { out }
}

/// Spark's `ceil(x[, scale])`, `ceiling(x, scale)` and `floor(x[, scale])` with a scale, as `spark_ceil` and `spark_floor`:
/// `x` rounded up (or down) to `scale` places (a negative one to tens, hundreds, …), its type as `bround_type` gives a
/// DECIMAL's. One argument is the one-argument function it wraps (`inner`), as it was: `functions::add` registers this
/// in its place.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct CeilFloor {
    name: String,
    up: bool,
    inner: Arc<datafusion::logical_expr::ScalarUDF>,
    signature: Signature,
}

impl CeilFloor {
    pub(super) fn new(name: &str, up: bool, inner: Arc<datafusion::logical_expr::ScalarUDF>) -> CeilFloor {
        let signature = Signature::one_of(vec![TypeSignature::Any(1), TypeSignature::Any(2)], Volatility::Immutable);
        CeilFloor { name: name.to_string(), up, inner, signature }
    }
}

impl ScalarUDFImpl for CeilFloor {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        use DataType::*;
        match types {
            [_] => self.inner.coerce_types(types),
            [x, s] => {
                let x = match x {
                    Int8 | Int16 | Int32 | Int64 | Float32 | Float64 | Decimal128(..) => x.clone(),
                    UInt8 | UInt16 | UInt32 => Int64,
                    Null | Utf8 | LargeUtf8 | Utf8View => Float64, // (Spark reads text as a DOUBLE here)
                    Decimal256(p, s) if *p <= 38 => Decimal128(*p, *s),
                    other => return plan_err!("{}(x, scale) takes a number, not {}", self.name, super::functions::spark_type(other)),
                };
                match s {
                    Null | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 => Ok(vec![x, s.clone()]),
                    _ => plan_err!("{}(x, scale): the scale is a whole number, not {}", self.name, super::functions::spark_type(s)),
                }
            }
            _ => plan_err!("{} takes 1 or 2 arguments: {}(x[, scale])", self.name, self.name),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types {
            [_] => self.inner.return_type(types),
            _ => Ok(types[0].clone()), // (`return_field_from_args` has the scale's)
        }
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if args.arg_fields.len() == 1 {
            return self.inner.return_field_from_args(args);
        }
        let scale = match args.scalar_arguments.get(1) {
            Some(v) => scale_of(*v)?.unwrap_or(0),
            None => 0,
        };
        Ok(Arc::new(Field::new(self.name(), bround_type(args.arg_fields[0].data_type(), scale), true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() == 1 {
            return self.inner.invoke_with_args(args);
        }
        let n = args.number_rows;
        let to = args.return_field.data_type().clone();
        let scale = match args.args.get(1) {
            Some(ColumnarValue::Scalar(v)) => scale_of(Some(v))?,
            Some(_) => return exec_err!("{}(x, scale): the scale is a whole number written in the call, not a column", self.name),
            None => Some(0),
        };
        let Some(scale) = scale else {
            return Ok(ColumnarValue::Array(new_null_array(&to, n))); // (a NULL scale: NULL, as Spark's)
        };
        let (up, name) = (self.up, self.name.as_str());
        let x = args.args[0].to_array(n)?;
        let out: ArrayRef = match x.data_type() {
            DataType::Float64 => Arc::new(x.as_primitive::<Float64Type>().unary::<_, Float64Type>(|v| rounded_f64(v, scale, up))),
            DataType::Float32 => Arc::new(x.as_primitive::<Float32Type>().unary::<_, Float32Type>(|v| rounded_f64(f64::from(v), scale, up) as f32)),
            DataType::Decimal128(_, s) => {
                let (s, DataType::Decimal128(p2, s2)) = (i64::from(*s), &to) else { return exec_err!("{name}: a DECIMAL's answer is a DECIMAL") };
                let limit = 10i128.pow(u32::from(*p2));
                let d = x.as_primitive::<Decimal128Type>().try_unary::<_, Decimal128Type, datafusion::arrow::error::ArrowError>(|v| {
                    rounded_unscaled(v, s, scale, up)
                        .filter(|r| r.unsigned_abs() < limit as u128)
                        .ok_or_else(|| datafusion::arrow::error::ArrowError::ComputeError(format!("{name} of a DECIMAL passes DECIMAL({p2}, {s2})")))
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
                    rounded_unscaled(i128::from(v), 0, scale, up)
                        .filter(|r| (lo..=hi).contains(r))
                        .map(|r| r as i64)
                        .ok_or_else(|| datafusion::arrow::error::ArrowError::ComputeError(format!("{name}({v}, {scale}) passes {}", super::functions::spark_type(whole))))
                })?;
                datafusion::arrow::compute::cast(&r, whole)?
            }
            other => return exec_err!("{name} of {other} with a scale isn't written here"),
        };
        Ok(ColumnarValue::Array(out))
    }
}

/// A DECIMAL's unscaled `v` at `s` places, rounded half up (a half goes away from zero) to `d` places, unscaled at `d`
/// (0 <= d < s); None where it passes an i128.
fn half_up_unscaled(v: i128, s: i64, d: i64) -> Option<i128> {
    let f = 10i128.checked_pow(u32::try_from(s - d).ok()?)?;
    let (q, r) = (v / f, v % f);
    Some(if r.unsigned_abs() * 2 >= f.unsigned_abs() { q + v.signum() } else { q }) // (|r| < f, so twice it fits a u128)
}

/// The places a call rounds a DECIMAL to (`RoundDecimal`): its scale, a literal, or 0 where it gives none; None where `x`
/// isn't a DECIMAL or the scale isn't a literal (the function it wraps answers).
fn places(x: &DataType, given: bool, scale: Option<&ScalarValue>) -> Option<i64> {
    let DataType::Decimal128(..) = x else { return None };
    match given {
        false => Some(0),
        true => scale_of(scale).ok()?,
    }
}

/// A DECIMAL's unscaled `v` at scale `s` rounded half up to `d` places, at the scale Spark's answer has (`bround_type`):
/// `d` or more places keep it, fewer cut it, and a negative `d` rounds to tens, hundreds, … at scale 0.
fn rounded_to(v: i128, s: i64, d: i64) -> Option<i128> {
    match d {
        d if d >= s => Some(v),
        d if d >= 0 => half_up_unscaled(v, s, d),
        d => half_up_unscaled(v, s, d)?.checked_mul(10i128.checked_pow(u32::try_from(-d).ok()?)?),
    }
}

/// Spark's `round(x[, scale])` of a DECIMAL, as `spark_round`: rounded half up, and typed as Spark types it (`bround_type`:
/// DECIMAL(p - s + d + 1, d) for 0 <= d < s, DECIMAL(p + 1, s) past its places, scale 0 for a negative `d`). Any other call
/// is the function it wraps (`inner`), as it was.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct RoundDecimal {
    inner: Arc<datafusion::logical_expr::ScalarUDF>,
}

impl RoundDecimal {
    pub(super) fn new(inner: Arc<datafusion::logical_expr::ScalarUDF>) -> RoundDecimal {
        RoundDecimal { inner }
    }
}

impl ScalarUDFImpl for RoundDecimal {
    fn name(&self) -> &str {
        "spark_round"
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(types)
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(types)
    }
    fn simplify(&self, args: Vec<datafusion::logical_expr::Expr>, info: &datafusion::logical_expr::simplify::SimplifyContext) -> Result<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        self.inner.simplify(args, info)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let typed = args.arg_fields.first().and_then(|f| {
            let scale = args.scalar_arguments.get(1).copied().flatten();
            places(f.data_type(), args.arg_fields.len() > 1, scale).map(|d| bround_type(f.data_type(), d))
        });
        match typed {
            Some(t) => Ok(Arc::new(Field::new(self.name(), t, true))),
            None => self.inner.return_field_from_args(args),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scale = match args.args.get(1) {
            Some(ColumnarValue::Scalar(v)) => Some(v),
            _ => None,
        };
        let to_places = args.args.first().map(|x| x.data_type()).and_then(|t| places(&t, args.args.len() > 1, scale));
        let Some(d) = to_places else { return self.inner.invoke_with_args(args) };
        let n = args.number_rows;
        let to = bround_type(&args.args[0].data_type(), d);
        let x = args.args[0].to_array(n)?;
        let (DataType::Decimal128(_, s), DataType::Decimal128(p2, s2)) = (x.data_type(), &to) else {
            return exec_err!("round: a DECIMAL's answer is a DECIMAL");
        };
        let (from, limit) = (i64::from(*s), 10i128.pow(u32::from(*p2)));
        let out = x.as_primitive::<Decimal128Type>().try_unary::<_, Decimal128Type, datafusion::arrow::error::ArrowError>(|v| {
            rounded_to(v, from, d)
                .filter(|r| r.unsigned_abs() < limit as u128)
                .ok_or_else(|| datafusion::arrow::error::ArrowError::ComputeError(format!("round of a DECIMAL passes DECIMAL({p2}, {s2})")))
        })?;
        Ok(ColumnarValue::Array(Arc::new(out.with_precision_and_scale(*p2, *s2)?)))
    }
}

/// The most places `format_number` writes: past them a call would only fill memory.
const MOST_PLACES: i64 = 10_000;

/// `digits` (a whole number's, a sign before them or not) with a comma between each three, as Java's `#,##0` groups them.
fn grouped(digits: &str) -> String {
    let (sign, digits) = digits.strip_prefix('-').map_or(("", digits), |d| ("-", d));
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    format!("{sign}{out}")
}

/// A number's text at `places` places (`whole.fraction`, or `whole` at 0), its whole part grouped by threes.
fn grouped_places(text: &str) -> String {
    match text.split_once('.') {
        Some((whole, fraction)) => format!("{}.{fraction}", grouped(whole)),
        None => grouped(text),
    }
}

/// A DOUBLE as Spark's `format_number` writes it (Java's `DecimalFormat`, HALF_EVEN on the double's exact binary value, as
/// Rust's `{:.N}` rounds it): `-0.001` to 2 places is `-0.00`, as Java's is; NaN is `NaN` and an infinity `∞`.
fn format_f64(v: f64, places: usize) -> String {
    match v {
        v if v.is_nan() => "NaN".into(),
        v if v.is_infinite() => if v > 0.0 { "∞".into() } else { "-∞".into() },
        v => grouped_places(&format!("{v:.places$}")),
    }
}

/// A DECIMAL's unscaled `v` at `s` places as `format_number` writes it at `places` places: rounded HALF_EVEN, or with zeros
/// after it.
fn format_decimal(v: i128, s: i64, places: i64) -> String {
    let (unscaled, at) = match places < s {
        true => (half_even_unscaled(v, s, places, places).unwrap_or(v), places), // (dividing: it never passes an i128)
        false => (v, s),
    };
    let digits = unscaled.unsigned_abs().to_string();
    let at = at.max(0) as usize;
    let digits = if digits.len() <= at { format!("{}{digits}", "0".repeat(at + 1 - digits.len())) } else { digits };
    let (whole, fraction) = digits.split_at(digits.len() - at);
    let sign = if unscaled < 0 || (v < 0 && unscaled == 0) { "-" } else { "" }; // (Java's `-0.00` of a negative number rounded to 0)
    let zeros = "0".repeat((places.max(0) as usize).saturating_sub(at));
    match places {
        0 => format!("{sign}{}", grouped(whole)),
        _ => format!("{sign}{}.{fraction}{zeros}", grouped(whole)),
    }
}

/// Spark's `format_number(x, d)` as `spark_format_number`: `x` as text with a comma between each three whole digits and `d`
/// places, rounded HALF_EVEN, as Spark's `FormatNumber` writes it with Java's `DecimalFormat` (`#,###,##0.00` at 2):
/// `format_number(1234567.891, 2)` is `1,234,567.89`. A negative `d` gives NULL, as Spark's does; text is read as a DOUBLE;
/// a pattern (`format_number(x, '#,##0.00')`) is DecimalFormat's, `pattern_format`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkFormatNumber {
    signature: Signature,
}

impl SparkFormatNumber {
    pub(super) fn new() -> SparkFormatNumber {
        SparkFormatNumber { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for SparkFormatNumber {
    fn name(&self) -> &str {
        "spark_format_number"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        use DataType::*;
        let [x, d] = types else { return plan_err!("format_number takes 2 arguments: format_number(x, d)") };
        let x = match x {
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 => Int64,
            Float32 | Float64 | Decimal128(..) => x.clone(),
            Float16 => Float32,
            Null | Utf8 | LargeUtf8 | Utf8View => Float64, // (Spark reads text as a DOUBLE here)
            Decimal32(p, s) | Decimal64(p, s) => Decimal128(*p, *s),
            Decimal256(p, s) if *p <= 38 => Decimal128(*p, *s),
            other => return plan_err!("format_number(x, d) takes a number, not {}", super::functions::spark_type(other)),
        };
        match d {
            Null | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 => Ok(vec![x, Int64]),
            Utf8 | LargeUtf8 | Utf8View => Ok(vec![x, Utf8]), // (a DecimalFormat pattern, `pattern_format`)
            other => plan_err!("format_number(x, d): d is a whole number of places, not {}", super::functions::spark_type(other)),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let x = args.args[0].to_array(n)?;
        let d = args.args[1].to_array(n)?;
        if let DataType::Utf8 = d.data_type() {
            return pattern_format(&x, d.as_string::<i32>(), n);
        }
        let d = d.as_primitive::<Int64Type>();
        if let Some(most) = d.iter().flatten().find(|p| *p > MOST_PLACES) {
            return exec_err!("format_number(x, {most}): at most {MOST_PLACES} places");
        }
        let places = |i: usize| (d.is_valid(i) && d.value(i) >= 0).then(|| d.value(i)); // (a negative d: NULL, as Spark's)
        let out: StringArray = match x.data_type() {
            DataType::Float64 => {
                let x = x.as_primitive::<Float64Type>();
                (0..n).map(|i| Some(format_f64(x.is_valid(i).then(|| x.value(i))?, places(i)? as usize))).collect()
            }
            DataType::Float32 => {
                let x = x.as_primitive::<Float32Type>(); // (Java's DecimalFormat widens a float to its exact double)
                (0..n).map(|i| Some(format_f64(f64::from(x.is_valid(i).then(|| x.value(i))?), places(i)? as usize))).collect()
            }
            DataType::Int64 => {
                let x = x.as_primitive::<Int64Type>();
                (0..n).map(|i| Some(format_decimal(i128::from(x.is_valid(i).then(|| x.value(i))?), 0, places(i)?))).collect()
            }
            DataType::Decimal128(_, s) => {
                let (x, s) = (x.as_primitive::<Decimal128Type>(), i64::from(*s));
                (0..n).map(|i| Some(format_decimal(x.is_valid(i).then(|| x.value(i))?, s, places(i)?))).collect()
            }
            other => return exec_err!("format_number of {other} isn't written here"),
        };
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// `format_number(x, pattern)`: Java's DecimalFormat of `x`'s plain digits in each row's pattern, as Spark formats it.
fn pattern_format(x: &ArrayRef, patterns: &StringArray, n: usize) -> Result<ColumnarValue> {
    let out = (0..n)
        .map(|i| -> Result<Option<String>> {
            if x.is_null(i) || patterns.is_null(i) {
                return Ok(None);
            }
            let pattern = Pattern::of(patterns.value(i)).map_err(|e| datafusion::common::DataFusionError::Execution(format!("format_number: {e}")))?;
            Ok(Some(pattern.render(&plain(x, i, pattern.max_frac))))
        })
        .collect::<Result<StringArray>>()?;
    Ok(ColumnarValue::Array(Arc::new(out)))
}

/// A number's plain digits (`-12.5`), a DOUBLE's rounded HALF_EVEN to `places` on its exact binary value, as `format_f64` does.
fn plain(x: &ArrayRef, i: usize, places: usize) -> String {
    match x.data_type() {
        DataType::Float64 => plain_double(x.as_primitive::<Float64Type>().value(i), places),
        DataType::Float32 => plain_double(f64::from(x.as_primitive::<Float32Type>().value(i)), places),
        DataType::Decimal128(_, s) => {
            let v = x.as_primitive::<Decimal128Type>().value(i);
            format!("{}{}", if v < 0 { "-" } else { "" }, super::numformat::decimal_plain(v, *s))
        }
        _ => x.as_primitive::<Int64Type>().value(i).to_string(),
    }
}

/// A DOUBLE's plain digits at `places` fraction digits; NaN and infinity as their words.
fn plain_double(v: f64, places: usize) -> String {
    if v.is_nan() { "NaN".into() } else if v.is_infinite() { if v > 0.0 { "∞".into() } else { "-∞".into() } } else { format!("{v:.places$}") }
}

/// A DecimalFormat pattern's digits: the `0`s before the point (least integer digits), the `0`s and `#`s after it (the most
/// fraction digits, and the `0`s of them the least), and the digits after the last `,` before it (a group's size).
struct Pattern {
    min_int: usize,
    min_frac: usize,
    max_frac: usize,
    group: usize,
}

impl Pattern {
    fn of(p: &str) -> std::result::Result<Pattern, String> {
        if let Some(c) = p.chars().find(|c| !matches!(c, '#' | '0' | ',' | '.')) {
            return Err(format!("the pattern '{p}' has {c:?}: # 0 , and . are read here"));
        }
        if p.matches('.').count() > 1 || (p.is_empty()) {
            return Err(format!("the pattern '{p}' isn't one: a point at most, and digits"));
        }
        let (int, frac) = p.split_once('.').unwrap_or((p, ""));
        if frac.contains(',') {
            return Err(format!("the pattern '{p}' groups its fraction: a , goes before the point"));
        }
        Ok(Pattern {
            min_int: int.matches('0').count(),
            min_frac: frac.matches('0').count(),
            max_frac: frac.len(),
            group: int.rfind(',').map_or(0, |at| int[at + 1..].len()),
        })
    }

    /// `plain` (`-12332.123456`) as the pattern writes it: rounded HALF_EVEN to the most fraction digits, the fraction's zeros
    /// past the least left out, the integer part padded to the least digits and grouped. A text that is no number (NaN, ∞)
    /// is as it is.
    fn render(&self, plain: &str) -> String {
        if plain.chars().any(|c| !(c.is_ascii_digit() || c == '-' || c == '.')) {
            return plain.to_string();
        }
        let (neg, body) = match plain.strip_prefix('-') {
            Some(b) => (true, b),
            None => (false, plain),
        };
        let (int, frac) = body.split_once('.').unwrap_or((body, ""));
        let (int, frac) = round_half_even(int, frac, self.max_frac);
        let mut frac = frac;
        while frac.len() > self.min_frac && frac.ends_with('0') {
            frac.pop();
        }
        while frac.len() < self.min_frac {
            frac.push('0');
        }
        let int = format!("{:0>width$}", int.trim_start_matches('0'), width = self.min_int);
        let int = match self.group {
            0 => int,
            g => grouped_by(&int, g),
        };
        let mut out = String::new();
        if neg {
            out.push('-');
        }
        if int.is_empty() && frac.is_empty() {
            out.push('0');
        }
        out.push_str(&int);
        if !frac.is_empty() {
            out.push('.');
            out.push_str(&frac);
        }
        out
    }
}

/// `int` and `frac` (digits) rounded HALF_EVEN to `places` fraction digits: the integer part with any carry, and the fraction.
fn round_half_even(int: &str, frac: &str, places: usize) -> (String, String) {
    if frac.len() <= places {
        return (int.to_string(), frac.to_string());
    }
    let (keep, rest) = frac.split_at(places);
    let last = keep.bytes().last().or(int.bytes().last()).unwrap_or(b'0'); // (the digit the rounding is to: its parity decides a tie)
    let first = rest.as_bytes()[0];
    let up = first > b'5' || (first == b'5' && (rest[1..].bytes().any(|b| b != b'0') || (last - b'0') % 2 == 1));
    let mut digits: Vec<u8> = int.bytes().chain(keep.bytes()).collect();
    if up {
        let mut i = digits.len();
        loop {
            if i == 0 {
                digits.insert(0, b'1');
                break;
            }
            i -= 1;
            if digits[i] == b'9' {
                digits[i] = b'0';
            } else {
                digits[i] += 1;
                break;
            }
        }
    }
    let at = digits.len() - places;
    (String::from_utf8_lossy(&digits[..at]).into_owned(), String::from_utf8_lossy(&digits[at..]).into_owned())
}

/// Digits with a comma each `g` from the right, as a pattern's group.
fn grouped_by(digits: &str, g: usize) -> String {
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % g == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// Spark's `mode(x)` as `spark_mode`: the most frequent value of the group, NULLs passed over (NULL where there is none);
/// a tie goes to the smallest of the tied values, as Spark's `mode(x, true)` picks (its `mode(x)` may pick any of them, so
/// this one is an answer it may give too). Spark's `mode() WITHIN GROUP (ORDER BY x [DESC])` too: x is its value, and a
/// tie goes to the largest with DESC (the order is read, not sorted by: `order_sensitivity`).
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
        let largest = args.order_bys.first().is_some_and(|o| o.options.descending);
        Ok(Box::new(Counts { of: args.return_field.data_type().clone(), counts: HashMap::new(), largest }))
    }
    fn supports_within_group_clause(&self) -> bool {
        true
    }
    fn order_sensitivity(&self) -> datafusion::logical_expr::utils::AggregateOrderSensitivity {
        datafusion::logical_expr::utils::AggregateOrderSensitivity::Insensitive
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

/// Each value seen and how often; `largest`: whether a tie goes to the largest (WITHIN GROUP's DESC), else the smallest.
#[derive(Debug)]
struct Counts {
    of: DataType,
    counts: HashMap<ScalarValue, i64>,
    largest: bool,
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
        let order = |a: &&ScalarValue, b: &&ScalarValue| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal);
        match if self.largest { tied.max_by(order) } else { tied.min_by(order) } {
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

    /// `round` of a DECIMAL to fewer places is HALF_UP and typed DECIMAL(p - s + d + 1, d) (`round(2.5, 0)` is 3, DECIMAL(2,0));
    /// the places it has, or none given, keep the DECIMAL as it was.
    #[tokio::test]
    async fn round_of_a_decimal_to_fewer_places_is_spark_s() -> anyhow::Result<()> {
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        let batches = ctx
            .sql("SELECT spark_round(CAST(2.5 AS DECIMAL(2, 1)), 0) AS a, spark_round(CAST(-2.5 AS DECIMAL(2, 1)), 0) AS b, spark_round(CAST(2.45 AS DECIMAL(3, 2)), 1) AS c, spark_round(CAST(2.5 AS DECIMAL(2, 1)), 1) AS d, spark_round(CAST(99.9 AS DECIMAL(3, 1)), -1) AS e, spark_round(CAST(2.5 AS DECIMAL(2, 1))) AS f")
            .await?
            .collect()
            .await?;
        let batch = &batches[0];
        let want = [("3", DataType::Decimal128(2, 0)), ("-3", DataType::Decimal128(2, 0)), ("2.5", DataType::Decimal128(3, 1)), ("2.5", DataType::Decimal128(3, 1)), ("100", DataType::Decimal128(3, 0)), ("3", DataType::Decimal128(2, 0))];
        for (i, (shown, ty)) in want.into_iter().enumerate() {
            assert_eq!(datafusion::arrow::util::display::array_value_to_string(batch.column(i), 0)?, shown, "column {i}");
            assert_eq!(batch.schema().field(i).data_type(), &ty, "column {i}");
        }
        Ok(())
    }

    #[test]
    fn half_up_and_the_places_a_decimal_rounds_to() {
        assert_eq!(half_up_unscaled(25, 1, 0), Some(3));
        assert_eq!(half_up_unscaled(-25, 1, 0), Some(-3)); // (a half goes away from zero)
        assert_eq!(half_up_unscaled(24, 1, 0), Some(2));
        assert_eq!(half_up_unscaled(245, 2, 1), Some(25));
        let zero = ScalarValue::Int32(Some(0));
        assert_eq!(places(&DataType::Decimal128(2, 1), true, Some(&zero)), Some(0));
        assert_eq!(places(&DataType::Decimal128(2, 1), false, None), Some(0)); // (no places given: 0)
        assert_eq!(places(&DataType::Decimal128(2, 1), true, None), None); // (a scale from a column: the function it wraps)
        assert_eq!(places(&DataType::Int32, true, Some(&zero)), None);
        assert_eq!((rounded_to(25, 1, 1), rounded_to(25, 1, 3), rounded_to(155, 1, -1), rounded_to(-155, 1, -1)), (Some(25), Some(25), Some(20), Some(-20)));
    }

    #[test]
    fn ceil_and_floor_with_a_scale_are_spark_s() {
        // (ceil(3.1411, 3) is 3.142 and floor(3.1411, 3) 3.141, DECIMAL(5, 3); at -3 they are 1000 and 0, DECIMAL(4, 0))
        assert_eq!(rounded_unscaled(31411, 4, 3, true), Some(3142));
        assert_eq!(rounded_unscaled(31411, 4, 3, false), Some(3141));
        assert_eq!(rounded_unscaled(31411, 4, -3, true), Some(1000));
        assert_eq!(rounded_unscaled(31411, 4, -3, false), Some(0));
        assert_eq!(rounded_unscaled(-31411, 4, 3, true), Some(-3141)); // (ceil(-3.1411, 3) is -3.141)
        assert_eq!(rounded_unscaled(-31411, 4, 3, false), Some(-3142));
        assert_eq!(rounded_unscaled(31411, 4, 4, true), Some(31411)); // (a scale past the DECIMAL's keeps it)
        assert_eq!(rounded_unscaled(1, 4, -36, true), Some(10i128.pow(36))); // (a place past i128's digits: a ceiling's one, not 0)
        assert_eq!(bround_type(&DataType::Decimal128(5, 4), 3), DataType::Decimal128(5, 3));
        assert_eq!(bround_type(&DataType::Decimal128(5, 4), -3), DataType::Decimal128(4, 0));
        assert_eq!(rounded_f64(3.1411, 3, true), 3.142);
        assert_eq!(rounded_f64(3.1411, 3, false), 3.141);
        assert_eq!(rounded_f64(3.1411, -3, true), 1000.0);
        assert_eq!(rounded_f64(3.1411, -3, false), 0.0);
        assert_eq!(rounded_f64(-0.5, 0, true).to_bits(), 0.0f64.to_bits()); // (never -0)
    }

    #[test]
    fn format_number_with_a_pattern_is_decimal_format_s() {
        // (format_number(12332.123456, '##################.###') = '12332.123', PySpark's docstring's pattern)
        let shown = |x: f64, p: &str| Pattern::of(p).unwrap().render(&plain_double(x, Pattern::of(p).unwrap().max_frac));
        assert_eq!(shown(12332.123456, "##################.###"), "12332.123");
        assert_eq!(shown(1234567.891, "#,##0.00"), "1,234,567.89");
        assert_eq!(shown(0.125, "0.00"), "0.12"); // (exactly half: 2 is even)
        assert_eq!(shown(12.5, "#,###"), "12"); // (HALF_EVEN)
        assert_eq!(shown(13.5, "#,###"), "14");
        assert_eq!(shown(-1234.5, "0.0"), "-1234.5");
        assert_eq!(shown(f64::NAN, "0.00"), "NaN");
        assert!(Pattern::of("0.0E0").is_err(), "an exponent isn't read here");
        assert!(Pattern::of("#.#.#").is_err());
    }

    #[test]
    fn format_number_is_spark_s() {
        assert_eq!(format_f64(5.0, 4), "5.0000");
        assert_eq!(format_f64(30.612244897959183, 1), "30.6");
        assert_eq!(format_f64(1234567.891, 2), "1,234,567.89");
        assert_eq!(format_f64(-1234567.891, 0), "-1,234,568");
        assert_eq!(format_f64(0.125, 2), "0.12"); // (exactly half: 2 is even)
        assert_eq!(format_f64(2.675, 2), "2.67"); // (its binary value is below 2.675, as Java's DecimalFormat reads it)
        assert_eq!(format_f64(-0.001, 2), "-0.00");
        assert_eq!(format_f64(999.5, 0), "1,000");
        assert_eq!(format_f64(f64::NAN, 2), "NaN");
        assert_eq!(format_f64(f64::NEG_INFINITY, 2), "-∞");
        assert_eq!(format_decimal(5, 0, 4), "5.0000");
        assert_eq!(format_decimal(-1234567, 0, 0), "-1,234,567");
        assert_eq!(format_decimal(123456789, 3, 2), "123,456.79");
        assert_eq!(format_decimal(2345, 3, 2), "2.34");
        assert_eq!(format_decimal(-1, 3, 2), "-0.00");
        assert_eq!(format_decimal(5, 3, 1), "0.0");
        assert_eq!(format_decimal(12, 1, 3), "1.200");
        assert_eq!(format_decimal(1234, 4, 0), "0");
        assert_eq!(grouped("-100000"), "-100,000");
        assert_eq!(grouped("12"), "12");
    }
}
