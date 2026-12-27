//! DuckDB's math, path and uuid functions that Pondra's session names otherwise or doesn't have: `ceil` (`ceiling`) and
//! `floor` whole for a DECIMAL, the other names of `lcm` and `gcd`; `lgamma`, `gamma`, `nextafter`, `signbit`, `sign` (Postgres's types), `bit_count`, `round_even` (`roundbankers`); `md5_number_lower`,
//! `md5_number_upper`, `regexp_escape`, `parse_formatted_bytes`; `path_join` and the `parse_path` family; `uuid_extract_version`
//! and `uuid_extract_timestamp`; `normalized_interval`. And `sqrt` of a negative number: NaN, as DuckDB and Spark answer it, and
//! as `ln(0)` is -inf and `x / 0.0` inf (Postgres refuses all three; DataFusion refused this one alone).
use datafusion::arrow::array::{new_empty_array, ArrayRef, AsArray, Decimal128Array, Float64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Float64Type, Int64Type, IntervalMonthDayNano, IntervalUnit, TimeUnit};
use datafusion::common::{exec_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::prelude::SessionContext;
use md5::{Digest, Md5};
use pondra_base::columnar;
use std::sync::Arc;

/// The functions of this module, in a session (and the other names of DataFusion's `lcm` and `gcd`, and its `ceil` and `floor`
/// made whole for a DECIMAL: `Whole`).
pub fn register(ctx: &SessionContext) {
    for (name, alias) in [("lcm", "least_common_multiple"), ("gcd", "greatest_common_divisor")] {
        if let Ok(f) = ctx.udf(name) {
            ctx.register_udf((*f).clone().with_aliases([alias]));
        }
    }
    for (name, up, aliases) in [("ceil", true, vec!["ceiling".to_string()]), ("floor", false, vec![])] {
        if let Ok(inner) = ctx.udf(name) {
            let signature = Signature::user_defined(inner.signature().volatility);
            ctx.register_udf(ScalarUDF::new_from_impl(Whole { inner, up, signature, aliases }));
        }
    }
    if let Ok(inner) = ctx.udf("trunc") {
        let signature = Signature::user_defined(inner.signature().volatility);
        ctx.register_udf(ScalarUDF::new_from_impl(Trunc { inner, signature }));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(Gamma { log: false, signature: Signature::numeric(1, Volatility::Immutable) }));
    ctx.register_udf(ScalarUDF::new_from_impl(Gamma { log: true, signature: Signature::numeric(1, Volatility::Immutable) }));
    ctx.register_udf(ScalarUDF::new_from_impl(NextAfter(Signature::user_defined(Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(SignBit(Signature::numeric(1, Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(Sign(Signature::user_defined(Volatility::Immutable))));
    if let Ok(inner) = ctx.udf("sqrt") {
        ctx.register_udf(ScalarUDF::new_from_impl(Sqrt { inner }));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(Log { inner: datafusion::functions::math::log() }));
    ctx.register_udf(ScalarUDF::new_from_impl(BitCount(Signature::user_defined(Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(RoundEven(Signature::any(2, Volatility::Immutable))).with_aliases(["roundbankers"]));
    for upper in [false, true] {
        ctx.register_udf(ScalarUDF::new_from_impl(Md5Number { upper, signature: Signature::string(1, Volatility::Immutable) }));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(RegexpEscape(Signature::string(1, Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(FormattedBytes(Signature::string(1, Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(PathJoin(Signature::variadic(vec![DataType::Utf8], Volatility::Immutable))));
    for (part, most) in [(Part::Parts, 2), (Part::Dirname, 2), (Part::Dirpath, 2), (Part::Filename, 3)] {
        ctx.register_udf(ScalarUDF::new_from_impl(ParsePath { part, signature: arity(1..=most) }));
    }
    for timestamp in [false, true] {
        ctx.register_udf(ScalarUDF::new_from_impl(UuidOf { timestamp, signature: Signature::string(1, Volatility::Immutable) }));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(NormalizedInterval(Signature::any(1, Volatility::Immutable))));
}

/// One row at a time: each argument cast to its type in `types` (one per argument), `f` of the row's values, and NULL where
/// any of the first `nulls` arguments is NULL.
fn per_row(args: ScalarFunctionArgs, types: &[DataType], ret: &DataType, nulls: usize, f: impl Fn(&[ScalarValue]) -> Result<ScalarValue>) -> Result<ColumnarValue> {
    columnar::answered(args, |args| {
        let cols = args.args.iter().zip(types).map(|(a, t)| a.cast_to(t, None)?.into_array(args.number_rows)).collect::<Result<Vec<ArrayRef>>>()?;
        let mut out = Vec::with_capacity(args.number_rows);
        for i in 0..args.number_rows {
            let row = cols.iter().map(|c| ScalarValue::try_from_array(c, i)).collect::<Result<Vec<_>>>()?;
            out.push(if row[..nulls].iter().any(|v| v.is_null()) { ScalarValue::try_from(ret)? } else { f(&row)? });
        }
        Ok(if out.is_empty() { new_empty_array(ret) } else { ScalarValue::iter_to_array(out)? })
    })
}

/// The text of the row's `i`th value (`""` for a NULL or no value, which a function reads as its default).
fn text(v: &[ScalarValue], i: usize) -> &str {
    match v.get(i) {
        Some(ScalarValue::Utf8(Some(s))) => s.as_str(),
        _ => "",
    }
}

/// The DOUBLE of the row's value, which `per_row` has cast to one.
fn float(v: &ScalarValue) -> f64 {
    match v {
        ScalarValue::Float64(Some(x)) => *x,
        _ => f64::NAN,
    }
}

fn refused(code: &'static str, why: impl Into<String>) -> DataFusionError { crate::codes::for_datafusion(crate::codes::coded(code, why)) }

fn arity(most: std::ops::RangeInclusive<usize>) -> Signature { Signature::one_of(most.map(TypeSignature::Any).collect(), Volatility::Immutable) }

/// `gamma(x)` and `lgamma(x)`: Γ(x) and ln|Γ(x)|, as C's `tgamma` and `lgamma` (DuckDB's too).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Gamma {
    log: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Gamma {
    fn name(&self) -> &str { if self.log { "lgamma" } else { "gamma" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Float64) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        per_row(args, &[DataType::Float64], &DataType::Float64, 1, |v| {
            let x = float(&v[0]);
            Ok(ScalarValue::Float64(Some(if self.log { libm::lgamma(x) } else { libm::tgamma(x) })))
        })
    }
}

/// `nextafter(x, y)`: the next float after `x` toward `y`, a REAL when `x` is one and `y` is a REAL or a whole number.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NextAfter(Signature);

impl ScalarUDFImpl for NextAfter {
    fn name(&self) -> &str { "nextafter" }
    fn signature(&self) -> &Signature { &self.0 }
    /// Both REAL where one is and the other is a REAL, a whole number or NULL; else both DOUBLE (a DECIMAL, a NULL and a
    /// text as DuckDB 2.0 takes them: `nextafter(NULL, 1.0)` is a NULL DOUBLE, `nextafter('1.5', 2)` a DOUBLE).
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        if args.len() != 2 {
            return plan_err!("nextafter takes two numbers");
        }
        let narrow = |t: &DataType| *t == DataType::Float32 || t.is_integer() || t.is_null();
        let single = args.contains(&DataType::Float32) && args.iter().all(narrow);
        Ok(vec![if single { DataType::Float32 } else { DataType::Float64 }; 2])
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(if args[0] == DataType::Float32 { DataType::Float32 } else { DataType::Float64 })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ret = args.return_field.data_type().clone();
        let single = ret == DataType::Float32;
        per_row(args, &[DataType::Float64, DataType::Float64], &ret, 2, |v| {
            let (x, y) = (float(&v[0]), float(&v[1]));
            let r = if single { libm::nextafterf(x as f32, y as f32) as f64 } else { libm::nextafter(x, y) };
            ScalarValue::Float64(Some(r)).cast_to(&ret)
        })
    }
}

/// `ceil(x)` (`ceiling`) and `floor(x)`: DataFusion's, but a DECIMAL(p, s) answers a DECIMAL(p, 0), as DuckDB 2.0's and
/// Postgres's do: `ceil(1.2)` is 2, not 2.0, and `ceil(0.5)` is 1 (DataFusion's kept the scale, so 1.0 overflowed DECIMAL(1, 1)).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Whole {
    inner: Arc<ScalarUDF>,
    up: bool,
    signature: Signature,
    aliases: Vec<String>,
}

impl ScalarUDFImpl for Whole {
    fn name(&self) -> &str { self.inner.name() }
    fn aliases(&self) -> &[String] { &self.aliases }
    fn signature(&self) -> &Signature { &self.signature }
    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> { self.inner.documentation() }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let fields: Vec<FieldRef> = types.iter().map(|t| Arc::new(Field::new("x", t.clone(), true))).collect();
        Ok(fields_with_udf(&fields, self.inner.as_ref())?.iter().map(|f| f.data_type().clone()).collect())
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types {
            [DataType::Decimal128(p, s)] if *s > 0 => Ok(DataType::Decimal128(*p, 0)),
            _ => self.inner.return_type(types),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let DataType::Decimal128(p, s) = args.args[0].data_type() else { return self.inner.invoke_with_args(args) };
        if s <= 0 {
            return self.inner.invoke_with_args(args);
        }
        columnar::answered(args, |args| {
            let (f, up) = (10i128.pow(s as u32), self.up);
            let whole = |v: i128| v / f + match v % f { r if up && r > 0 => 1, r if !up && r < 0 => -1, _ => 0 };
            let a = args.args[0].to_array(args.number_rows)?;
            let out = a.as_primitive::<Decimal128Type>().unary::<_, Decimal128Type>(whole).with_precision_and_scale(p, 0)?;
            Ok(Arc::new(out))
        })
    }
}

/// `log(x)` and `log(b, x)`: DataFusion's, with each answer worked out so that a whole power comes out whole (`log(1000)` is 3,
/// where `ln(x) / ln(b)` gives 2.9999999999999996). Its types, NULLs and simplification are DataFusion's.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Log {
    inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for Log {
    fn name(&self) -> &str { self.inner.name() }
    fn aliases(&self) -> &[String] { self.inner.aliases() }
    fn signature(&self) -> &Signature { self.inner.signature() }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> { self.inner.coerce_types(types) }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.inner.return_type(types) }
    fn is_strict(&self) -> bool { self.inner.is_strict() }
    fn output_ordering(&self, inputs: &[datafusion::logical_expr::sort_properties::ExprProperties]) -> Result<datafusion::logical_expr::sort_properties::SortProperties> {
        self.inner.output_ordering(inputs)
    }
    fn simplify(&self, args: Vec<datafusion::logical_expr::Expr>, info: &datafusion::logical_expr::simplify::SimplifyContext) -> Result<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        self.inner.simplify(args, info)
    }
    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> { self.inner.documentation() }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.arg_fields.iter().any(|a| a.data_type().is_null()) {
            return self.inner.invoke_with_args(args);
        }
        columnar::answered(args, |args| {
            let (base, number) = match &args.args[..] {
                [x] => (None, x),
                [b, x] => (Some(b), x),
                _ => return exec_err!("log takes a number, or a base and a number"),
            };
            let x = doubles(number, args.number_rows)?;
            let out: Float64Array = match base {
                None => x.unary(|x| Base::Ten.log(x)),
                // (one base is one value: its way is chosen once for the whole column)
                Some(ColumnarValue::Scalar(b)) => match doubles(&ColumnarValue::Scalar(b.clone()), 1)?.iter().next().flatten() {
                    Some(b) => {
                        let way = Base::of(b);
                        x.unary(|x| way.log(x))
                    }
                    None => Float64Array::new_null(x.len()),
                },
                Some(b) => {
                    let b = doubles(b, args.number_rows)?;
                    x.iter().zip(b.iter()).map(|(x, b)| Some(Base::of(b?).log(x?))).collect()
                }
            };
            Ok(cast(&out, args.return_type())?)
        })
    }
}

/// A value as a column of DOUBLEs, one value a row of the call (a DECIMAL's nearest).
fn doubles(c: &ColumnarValue, rows: usize) -> Result<Float64Array> {
    let a = crate::leaves::cast_as(&c.to_array(rows)?, &DataType::Float64, true)?;
    Ok(a.as_primitive::<Float64Type>().clone())
}

/// How `log(b, x)` works out for one base: `log10` and `log2` themselves for their bases, and otherwise `x`'s log10 over
/// `b`'s, with `b`'s own log10 worked out once (`log10_b`).
#[derive(Clone, Copy)]
enum Base {
    Ten,
    Two,
    Other { b: f64, log10_b: f64 },
}

impl Base {
    fn of(b: f64) -> Base {
        if b == 10.0 {
            Base::Ten
        } else if b == 2.0 {
            Base::Two
        } else {
            Base::Other { b, log10_b: b.log10() }
        }
    }

    /// The logarithm of `x` to this base. A whole power comes out whole: a power's own rounding is a few units in its last
    /// place, so a ratio that close to a whole number is that whole number.
    fn log(self, x: f64) -> f64 {
        match self {
            Base::Ten => x.log10(),
            Base::Two => x.log2(),
            Base::Other { b, log10_b } => {
                let r = x.log10() / log10_b;
                let whole = r.round();
                if (r - whole).abs() < 1e-9 && whole.abs() < 1100.0 && (b.powi(whole as i32) - x).abs() <= whole.abs() * f64::EPSILON * x {
                    whole
                } else {
                    r
                }
            }
        }
    }
}

/// `sqrt(x)`: DataFusion's, a negative number's square root NaN (DuckDB's and Spark's answer) where DataFusion's refused it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Sqrt {
    inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for Sqrt {
    fn name(&self) -> &str { self.inner.name() }
    fn signature(&self) -> &Signature { self.inner.signature() }
    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> { self.inner.documentation() }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.inner.return_type(types) }
    fn output_ordering(&self, inputs: &[datafusion::logical_expr::sort_properties::ExprProperties]) -> Result<datafusion::logical_expr::sort_properties::SortProperties> {
        self.inner.output_ordering(inputs)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            use datafusion::arrow::array::Array;
            use datafusion::arrow::datatypes::{Float32Type, Float64Type};
            let a = args.args[0].to_array(args.number_rows)?;
            let out: ArrayRef = match a.data_type() {
                DataType::Float64 => Arc::new(a.as_primitive::<Float64Type>().unary::<_, Float64Type>(f64::sqrt)),
                DataType::Float32 => Arc::new(a.as_primitive::<Float32Type>().unary::<_, Float32Type>(f32::sqrt)),
                other => return exec_err!("sqrt of {other}"),
            };
            Ok(out)
        })
    }
}

/// `trunc(x)` and `trunc(x, n)` over a DECIMAL, as DuckDB's: the precision stays, the scale is `n` places (at most the
/// DECIMAL's own, at least 0, so `trunc(2.5)` is a DECIMAL(4, 0) 2), and the value is cut to it toward zero; a negative `n` cuts
/// whole digits (`trunc(125.75, -1)` is 120). `n` may be a column of whole numbers, as `round`'s is (DuckDB refuses one, Postgres
/// answers it): each row is cut at its own places and keeps the DECIMAL's scale. A constant that is NULL is refused. Any other number
/// is DataFusion's.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Trunc {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

/// `x`, a DECIMAL of scale `s` cut to `n` places: the digits past them cut toward zero, and a negative `n` cuts whole digits
/// (0 where they are past the digits). It stays at the scale `s`.
fn cut_at(x: i128, s: i8, n: i64) -> i128 {
    let drop = i64::from(s).saturating_sub(n);
    if drop <= 0 {
        return x;
    }
    match u32::try_from(drop).ok().and_then(|k| 10i128.checked_pow(k)) {
        Some(u) => x / u * u,
        None => 0,
    }
}

/// The places of `trunc` as a constant: a whole number, not NULL (DuckDB refuses the rest).
fn places(v: &ScalarValue) -> Result<i64> {
    if v.is_null() {
        return plan_err!("The \"precision\" argument in function \"trunc\" must not be NULL");
    }
    if !v.data_type().is_integer() {
        return plan_err!("trunc of a DECIMAL takes an integer precision, not {}", v.data_type());
    }
    match v.cast_to(&DataType::Int64)? {
        ScalarValue::Int64(Some(n)) => Ok(n),
        _ => plan_err!("trunc's precision is out of range"),
    }
}

impl ScalarUDFImpl for Trunc {
    fn name(&self) -> &str { self.inner.name() }
    fn signature(&self) -> &Signature { &self.signature }
    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> { self.inner.documentation() }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [DataType::Decimal128(..), ..] => Ok(types.to_vec()), // (a DECIMAL as it is, so `invoke_with_args` sees it)
            _ => {
                let fields: Vec<FieldRef> = types.iter().map(|t| Arc::new(Field::new("x", t.clone(), true))).collect();
                Ok(fields_with_udf(&fields, self.inner.as_ref())?.iter().map(|f| f.data_type().clone()).collect())
            }
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types {
            [DataType::Decimal128(p, s), ..] => Ok(DataType::Decimal128(*p, *s)),
            _ => self.inner.return_type(types),
        }
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        match args.arg_fields.first().map(|f| f.data_type().clone()) {
            Some(DataType::Decimal128(p, s)) => {
                let n = match args.scalar_arguments.get(1) {
                    None => 0,
                    // (a column of places keeps the DECIMAL's own scale, and its places must be a whole number's)
                    Some(None) => match args.arg_fields.get(1) {
                        Some(f) if !f.data_type().is_integer() => return plan_err!("trunc of a DECIMAL takes an integer precision, not {}", f.data_type()),
                        _ => return Ok(Arc::new(Field::new(self.name(), DataType::Decimal128(p, s), true))),
                    },
                    Some(Some(v)) => places(v)?,
                };
                Ok(Arc::new(Field::new(self.name(), DataType::Decimal128(p, (n.max(0).min(s as i64)) as i8), true)))
            }
            _ => self.inner.return_field_from_args(args),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (DataType::Decimal128(_, s), DataType::Decimal128(p, to)) = (args.args[0].data_type(), args.return_field.data_type().clone()) else {
            return self.inner.invoke_with_args(args);
        };
        columnar::answered(args, |args| {
            let n = match args.args.get(1) {
                None => 0,
                Some(ColumnarValue::Scalar(v)) => places(v)?,
                Some(ColumnarValue::Array(places)) => {
                    // (a column of places: each row cut at its own, and NULL where its value or its places are)
                    let places = cast(places, &DataType::Int64)?;
                    let dec = args.args[0].to_array(args.number_rows)?;
                    let out: Decimal128Array = dec.as_primitive::<Decimal128Type>().iter().zip(places.as_primitive::<Int64Type>()).map(|(x, n)| Some(cut_at(x?, s, n?))).collect();
                    return Ok(Arc::new(out.with_precision_and_scale(p, to)?));
                }
            };
            let cut = move |v: i128| -> i128 {
                if n >= 0 {
                    return v / 10i128.pow((s - to) as u32); // (the digits past `to` places, cut toward zero)
                }
                // (a negative n: the whole digits cut, the last |n| of them, and 0 where |n| is past the digits)
                let units = u32::try_from(n.unsigned_abs()).ok().and_then(|k| 10i128.checked_pow(k));
                units.map_or(0, |u| (v / 10i128.pow(s as u32)) / u * u)
            };
            let a = args.args[0].to_array(args.number_rows)?;
            let out = a.as_primitive::<Decimal128Type>().unary::<_, Decimal128Type>(cut).with_precision_and_scale(p, to)?;
            Ok(Arc::new(out))
        })
    }
}

/// `signbit(x)`: whether the sign bit of `x` is set (a DECIMAL's zero is positive, as its digits are).
#[derive(Debug, PartialEq, Eq, Hash)]
struct SignBit(Signature);

impl ScalarUDFImpl for SignBit {
    fn name(&self) -> &str { "signbit" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        per_row(args, &[DataType::Float64], &DataType::Boolean, 1, |v| Ok(ScalarValue::Boolean(Some(float(&v[0]).is_sign_negative()))))
    }
}

/// `sign(x)`: -1, 0 or 1 as x is below, at or above zero, as Postgres answers it (where DuckDB answers too, Postgres's answer):
/// a DOUBLE for a float or a whole number (Postgres's `sign(double precision)`), a NUMERIC for a DECIMAL (`sign(-3.70)` is -1),
/// and 0 for NaN and -0.0, as both give. DuckDB's TINYINT divided as a whole number under Postgres's `/`: `sign(-2.5) / 2`
/// was 0 where both answer -0.5 (12-07 audit M1).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Sign(Signature);

/// Whether `t` is a DECIMAL of any width.
fn decimal(t: &DataType) -> bool {
    matches!(t, DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..))
}

impl ScalarUDFImpl for Sign {
    fn name(&self) -> &str { "sign" }
    fn signature(&self) -> &Signature { &self.0 }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [t] if t.is_numeric() => Ok(vec![t.clone()]),
            [DataType::Null] => Ok(vec![DataType::Float64]),
            [t] => plan_err!("sign takes a number, not {t}"),
            _ => plan_err!("sign takes one number"),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(if types.first().is_some_and(decimal) { DataType::Decimal128(1, 0) } else { DataType::Float64 })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            use datafusion::arrow::datatypes::Float64Type;
            let [x] = &args.args[..] else { return exec_err!("sign takes one number") };
            let of = |v: f64| if v > 0.0 { 1.0 } else if v < 0.0 { -1.0 } else { 0.0 }; // (NaN and -0.0: 0)
            let a = datafusion::arrow::compute::cast(&x.to_array(args.number_rows)?, &DataType::Float64)?;
            let a = a.as_primitive::<Float64Type>();
            let out: ArrayRef = match decimal(&x.data_type()) {
                true => Arc::new(a.unary::<_, Decimal128Type>(|v| of(v) as i128).with_precision_and_scale(1, 0)?),
                false => Arc::new(a.unary::<_, Float64Type>(of)),
            };
            Ok(out)
        })
    }
}

/// `bit_count(x)`: the bits set in an integer, counted in its own width, a TINYINT (DuckDB's: an INTEGER's -1 has 32; Spark's,
/// an INT, is `spark_bit_count` in Spark SQL's door).
#[derive(Debug, PartialEq, Eq, Hash)]
struct BitCount(Signature);

impl ScalarUDFImpl for BitCount {
    fn name(&self) -> &str { "bit_count" }
    fn signature(&self) -> &Signature { &self.0 }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [t] if t.is_integer() => Ok(vec![t.clone()]),
            [DataType::Null] => Ok(vec![DataType::Int32]),
            [t] => plan_err!("bit_count takes an integer, not {t}"),
            _ => plan_err!("bit_count takes one integer"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Int8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::datatypes::{Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type, UInt64Type, UInt8Type};
        let a = args.args[0].to_array(args.number_rows)?;
        macro_rules! ones {
            ($t:ty) => {
                a.as_primitive::<$t>().unary::<_, Int8Type>(|v| v.count_ones() as i8)
            };
        }
        let out = match a.data_type() {
            DataType::Int8 => ones!(Int8Type),
            DataType::Int16 => ones!(Int16Type),
            DataType::Int32 => ones!(Int32Type),
            DataType::Int64 => ones!(Int64Type),
            DataType::UInt8 => ones!(UInt8Type),
            DataType::UInt16 => ones!(UInt16Type),
            DataType::UInt32 => ones!(UInt32Type),
            DataType::UInt64 => ones!(UInt64Type),
            t => return exec_err!("bit_count takes an integer, not {t}"),
        };
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// `round_even(x, n)` and `roundbankers(x, n)`: `x` rounded to `n` places, a half to the even neighbour. A DECIMAL keeps its
/// precision and takes `n` as its scale (at most its own); any other number answers its own type.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RoundEven(Signature);

impl ScalarUDFImpl for RoundEven {
    fn name(&self) -> &str { "round_even" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { exec_err!("round_even's type depends on its places") }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [x, n] = args.arg_fields else { return plan_err!("round_even takes a number and its places: round_even(x, n)") };
        if !(n.data_type().is_integer() || *n.data_type() == DataType::Null) {
            return plan_err!("round_even's places are a whole number, not {}", n.data_type());
        }
        let t = match x.data_type() {
            DataType::Decimal128(p, s) => {
                let places = match args.scalar_arguments.get(1) {
                    Some(Some(ScalarValue::Int64(Some(k)))) => Some(*k),
                    Some(Some(ScalarValue::Int32(Some(k)))) => Some(i64::from(*k)),
                    _ => None,
                };
                DataType::Decimal128(*p, places.map_or(*s, |k| k.max(0).min(i64::from(*s)) as i8))
            }
            DataType::Null => DataType::Float64,
            t if t.is_numeric() => t.clone(),
            t => return plan_err!("round_even takes a number, not {t}"),
        };
        Ok(Arc::new(Field::new("round_even", t, true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ret = args.return_field.data_type().clone();
        if let (DataType::Decimal128(_, s), DataType::Decimal128(p, out)) = (args.args[0].data_type(), ret.clone()) {
            return per_row(args, &[DataType::Decimal128(p, s), DataType::Int64], &ret, 2, |v| {
                let (ScalarValue::Decimal128(Some(x), ..), ScalarValue::Int64(Some(n))) = (&v[0], &v[1]) else { return ScalarValue::try_from(&ret) };
                Ok(ScalarValue::Decimal128(Some(round_decimal(*x, s, *n, out)?), p, out))
            });
        }
        if ret.is_integer() {
            // (a DOUBLE would hold 15 digits of it)
            return per_row(args, &[DataType::Decimal128(38, 0), DataType::Int64], &ret, 2, |v| {
                let (ScalarValue::Decimal128(Some(x), ..), ScalarValue::Int64(Some(n))) = (&v[0], &v[1]) else { return ScalarValue::try_from(&ret) };
                ScalarValue::Decimal128(Some(round_decimal(*x, 0, *n, 0)?), 38, 0).cast_to(&ret)
            });
        }
        per_row(args, &[DataType::Float64, DataType::Int64], &ret, 2, |v| {
            let (ScalarValue::Float64(Some(x)), ScalarValue::Int64(Some(n))) = (&v[0], &v[1]) else { return ScalarValue::try_from(&ret) };
            ScalarValue::Float64(Some(round_float(*x, *n))).cast_to(&ret)
        })
    }
}

/// A DECIMAL's raw digits `x` at scale `s`, rounded to `n` places and written at scale `out` (at most `s`, and `n`'s own
/// scale when `n` is in range).
fn round_decimal(x: i128, s: i8, n: i64, out: i8) -> Result<i128> {
    let (n, s) = (n.clamp(-40, 40), i64::from(s)); // (a place past 38 digits rounds every DECIMAL to 0, or keeps it)
    let (raw, at) = if n >= s {
        (x, s)
    } else if n >= 0 {
        (half_even(x, (s - n) as u32), n)
    } else {
        (half_even(x, (s - n) as u32) * 10i128.checked_pow((-n) as u32).unwrap_or(0), 0)
    };
    raw.checked_mul(10i128.pow((i64::from(out) - at) as u32)).ok_or_else(|| DataFusionError::Execution("round_even: the result is past a DECIMAL(38)".into()))
}

/// `x` divided by 10^`drop`, rounded half to the even neighbour (0 once 10^`drop` is past 38 digits).
fn half_even(x: i128, drop: u32) -> i128 {
    let Some(d) = 10u128.checked_pow(drop) else { return 0 };
    let (a, r) = (x.unsigned_abs() / d, x.unsigned_abs() % d);
    let q = (a + u128::from(r > d - r || (r == d - r && a % 2 == 1))) as i128;
    if x < 0 { -q } else { q }
}

/// `x` rounded to `n` places as DuckDB rounds a DOUBLE: `x` times 10^`n`, rounded half to even, and divided back. A place
/// past a DOUBLE's digits keeps `x` on the right of the point, and one past its range rounds `x` to 0 on the left.
fn round_float(x: f64, n: i64) -> f64 {
    if n >= 0 {
        let p = 10f64.powi(n.min(400) as i32);
        let y = x * p;
        if y.abs() < 9_007_199_254_740_992.0 { y.round_ties_even() / p } else { x } // (from 2^53 on it holds whole numbers alone)
    } else {
        let q = 10f64.powi(n.unsigned_abs().min(400) as i32);
        let r = (x / q).round_ties_even();
        if q.is_finite() { r * q } else { r * 0.0 }
    }
}

/// `md5_number_lower(s)` and `md5_number_upper(s)`: the last and the first 8 bytes of md5(s), each read little-endian, as the
/// UBIGINTs DuckDB makes of them (its md5_number, a 128-bit number, has no Pondra type).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Md5Number {
    upper: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Md5Number {
    fn name(&self) -> &str { if self.upper { "md5_number_upper" } else { "md5_number_lower" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::UInt64) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        per_row(args, &[DataType::Utf8], &DataType::UInt64, 1, |v| {
            let digest = Md5::digest(text(v, 0).as_bytes());
            let half = if self.upper { &digest.as_slice()[..8] } else { &digest.as_slice()[8..] };
            let mut bytes = [0u8; 8];
            bytes.copy_from_slice(half);
            Ok(ScalarValue::UInt64(Some(u64::from_le_bytes(bytes))))
        })
    }
}

/// `regexp_escape(s)`: `s` with a `\` before each ASCII character but a letter, a digit and `_`, as DuckDB writes it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpEscape(Signature);

impl ScalarUDFImpl for RegexpEscape {
    fn name(&self) -> &str { "regexp_escape" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        per_row(args, &[DataType::Utf8], &DataType::Utf8, 1, |v| {
            let mut out = String::new();
            for c in text(v, 0).chars() {
                if c.is_ascii() && !c.is_ascii_alphanumeric() && c != '_' {
                    out.push('\\');
                }
                out.push(c);
            }
            Ok(ScalarValue::Utf8(Some(out)))
        })
    }
}

/// `parse_formatted_bytes(s)`: the bytes a size stands for, read as DuckDB reads a memory limit: a number, then a unit (the
/// next word; `k`, `kb`, `kilobyte(s)` are 1000s, `kib` 1024s, `b`, `byte(s)` bytes), the number truncated to whole bytes.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FormattedBytes(Signature);

impl ScalarUDFImpl for FormattedBytes {
    fn name(&self) -> &str { "parse_formatted_bytes" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::UInt64) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        per_row(args, &[DataType::Utf8], &DataType::UInt64, 1, |v| Ok(ScalarValue::UInt64(Some(formatted_bytes(text(v, 0))?))))
    }
}

fn formatted_bytes(s: &str) -> Result<u64> {
    let s = s.trim_start();
    let end = s.find(|c: char| !(c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '-'))).unwrap_or(s.len());
    if end == 0 {
        return Err(refused("22023", "Memory must have a number (e.g. 1GB)"));
    }
    let value: f64 = s[..end].parse().map_err(|_| refused("22023", format!("Invalid memory limit: '{}'", &s[..end])))?;
    if value < 0.0 {
        return Err(refused("22023", "Memory cannot be negative"));
    }
    let unit = s[end..].split_whitespace().next().unwrap_or("").to_lowercase();
    let scale = match unit.as_str() {
        "b" | "byte" | "bytes" => 1.0,
        "k" | "kb" | "kilobyte" | "kilobytes" => 1e3,
        "kib" => 1024.0,
        "m" | "mb" | "megabyte" | "megabytes" => 1e6,
        "mib" => 1048576.0,
        "g" | "gb" | "gigabyte" | "gigabytes" => 1e9,
        "gib" => 1073741824.0,
        "t" | "tb" | "terabyte" | "terabytes" => 1e12,
        "tib" => 1099511627776.0,
        _ => return Err(refused("22023", format!("Unknown unit for memory: '{unit}' (expected: KB, MB, GB, TB for 1000^i units or KiB, MiB, GiB, TiB for 1024^i units)"))),
    };
    let bytes = value * scale;
    if bytes < 18446744073709551616.0 { Ok(bytes as u64) } else { Err(refused("22003", "Memory value out of range: value is too large")) }
}

/// `path_join(part, …)`: the parts joined with `/`. Each part is cut at either separator, its `.`s and empty pieces dropped,
/// and its `..` takes back the piece before it (none, for a root). A root (a leading separator) is the first part's only.
/// A trailing separator on the last part is kept. A later part that starts with a separator is refused.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PathJoin(Signature);

impl ScalarUDFImpl for PathJoin {
    fn name(&self) -> &str { "path_join" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.args.len();
        per_row(args, &vec![DataType::Utf8; n], &DataType::Utf8, n, |v| {
            let pieces: Vec<&str> = (0..v.len()).map(|i| text(v, i)).collect();
            let root = pieces.first().is_some_and(|p| p.starts_with(['/', '\\']));
            let mut out: Vec<&str> = Vec::new();
            for (i, p) in pieces.iter().enumerate() {
                if i > 0 && p.starts_with(['/', '\\']) {
                    let so_far = if out.is_empty() { ".".to_string() } else { out.join("/") };
                    return exec_err!("Path: cannot join incompatible paths: \"{p}\" onto \"{so_far}\"");
                }
                for c in p.split(['/', '\\']).filter(|c| !c.is_empty() && *c != ".") {
                    let last = out.last().copied();
                    match (c, last) {
                        ("..", Some(l)) if l != ".." => {
                            out.pop();
                        }
                        ("..", None) if root => {}
                        _ => out.push(c),
                    }
                }
            }
            let mut s = String::new();
            if root {
                s.push('/');
            }
            s.push_str(&out.join("/"));
            if !out.is_empty() && pieces.last().is_some_and(|l| l.ends_with(['/', '\\'])) {
                s.push('/');
            }
            Ok(ScalarValue::Utf8(Some(if s.is_empty() { ".".to_string() } else { s })))
        })
    }
}

/// Which of `parse_path`'s family a function is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Part {
    Parts,
    Dirname,
    Dirpath,
    Filename,
}

/// `parse_path(p[, sep])`, `parse_dirname`, `parse_dirpath` and `parse_filename(p[, trim[, sep]])`: a path's parts (a list),
/// its top directory, its directory path, or its file name (without its extension when `trim`), cut at the separators `sep`
/// names.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ParsePath {
    part: Part,
    signature: Signature,
}

impl ScalarUDFImpl for ParsePath {
    fn name(&self) -> &str {
        match self.part {
            Part::Parts => "parse_path",
            Part::Dirname => "parse_dirname",
            Part::Dirpath => "parse_dirpath",
            Part::Filename => "parse_filename",
        }
    }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.part {
            Part::Parts => DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            _ => DataType::Utf8,
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = if self.part == Part::Filename { vec![DataType::Utf8, DataType::Boolean, DataType::Utf8] } else { vec![DataType::Utf8, DataType::Utf8] };
        let sep = if self.part == Part::Filename { 2 } else { 1 };
        let ret = self.return_type(&[])?;
        let n = args.args.len();
        per_row(args, &types[..n], &ret, 1, |v| {
            let (p, seps) = (text(v, 0), separators(text(v, sep)));
            Ok(match self.part {
                Part::Parts => {
                    let items: Vec<ScalarValue> = parts(p, seps).into_iter().map(|s| ScalarValue::Utf8(Some(s.to_string()))).collect();
                    ScalarValue::List(ScalarValue::new_list(&items, &DataType::Utf8, true))
                }
                Part::Dirname => ScalarValue::Utf8(Some(dirname(p, seps).to_string())),
                Part::Dirpath => ScalarValue::Utf8(Some(dirpath(p, seps).to_string())),
                Part::Filename => ScalarValue::Utf8(Some(filename(p, seps, matches!(v.get(1), Some(ScalarValue::Boolean(Some(true))))).to_string())),
            })
        })
    }
}

/// The separators a path is cut at: `system` and `forward_slash` name `/`, `backslash` names `\`, and any other name (or
/// none, or NULL) is both.
fn separators(name: &str) -> &'static [char] {
    match name {
        "system" | "forward_slash" => &['/'],
        "backslash" => &['\\'],
        _ => &['/', '\\'],
    }
}

/// `p` cut at `seps`, its empty parts dropped; a leading separator is a part of its own (`/`).
fn parts<'a>(p: &'a str, seps: &[char]) -> Vec<&'a str> {
    let mut out: Vec<&str> = p.split(seps).filter(|x| !x.is_empty()).collect();
    if p.starts_with(seps) {
        out.insert(0, &p[..1]);
    }
    out
}

/// `p`'s top directory: its first part when a separator follows it (`/` when the path starts with one), else nothing.
fn dirname<'a>(p: &'a str, seps: &[char]) -> &'a str {
    match p.find(seps) {
        Some(0) => &p[..1],
        Some(i) => &p[..i],
        None => "",
    }
}

/// `p` without its file name: the text before its last separator (nothing when there is none).
fn dirpath<'a>(p: &'a str, seps: &[char]) -> &'a str { p.rfind(seps).map_or("", |i| &p[..i]) }

/// `p`'s file name: the text after its last separator, and without its extension (from its last `.`) when `trim`.
fn filename<'a>(p: &'a str, seps: &[char], trim: bool) -> &'a str {
    let name = p.rfind(seps).map_or(p, |i| &p[i + 1..]);
    match name.rfind('.') {
        Some(i) if trim => &name[..i],
        _ => name,
    }
}

/// `uuid_extract_version(u)`, its version, and `uuid_extract_timestamp(u)`, a version 7's time (its first 48 bits as
/// milliseconds since 1970, read as a signed number). The version's digit is DuckDB's: a letter digit answers its code less
/// `'0'`, so an `a` is 49.
#[derive(Debug, PartialEq, Eq, Hash)]
struct UuidOf {
    timestamp: bool,
    signature: Signature,
}

impl ScalarUDFImpl for UuidOf {
    fn name(&self) -> &str { if self.timestamp { "uuid_extract_timestamp" } else { "uuid_extract_version" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.timestamp {
            true => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false => DataType::UInt32,
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ret = self.return_type(&[])?;
        per_row(args, &[DataType::Utf8], &ret, 1, |v| {
            let s = text(v, 0);
            let u = uuid::Uuid::parse_str(s).map_err(|_| refused("22P02", format!("Could not convert string '{s}' to UUID")))?;
            let b = u.as_bytes();
            let n = u32::from(b[6] >> 4);
            let version = if n < 10 { n } else { n + 39 };
            if !self.timestamp {
                return Ok(ScalarValue::UInt32(Some(version)));
            }
            if version != 7 {
                return Err(refused("22023", format!("Given UUID is with version {version}, not version 7.")));
            }
            let raw = b[..6].iter().fold(0u64, |acc, &x| acc << 8 | u64::from(x));
            let ms = ((raw << 16) as i64) >> 16; // (the 48 bits, sign-extended as DuckDB reads them)
            Ok(ScalarValue::TimestampMicrosecond(Some(ms * 1000), Some("UTC".into())))
        })
    }
}

/// `normalized_interval(i)`: `i` with its hours past 24 made days and its days past 30 made months, as DuckDB makes them
/// (a day is 24 hours and a month 30 days; the carries are floored, so the time and the days stay non-negative).
#[derive(Debug, PartialEq, Eq, Hash)]
struct NormalizedInterval(Signature);

impl ScalarUDFImpl for NormalizedInterval {
    fn name(&self) -> &str { "normalized_interval" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [DataType::Interval(_) | DataType::Null] => Ok(DataType::Interval(IntervalUnit::MonthDayNano)),
            _ => plan_err!("normalized_interval takes an INTERVAL"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ret = DataType::Interval(IntervalUnit::MonthDayNano);
        per_row(args, &[ret.clone()], &ret, 1, |v| {
            let ScalarValue::IntervalMonthDayNano(Some(i)) = &v[0] else { return ScalarValue::try_from(&ret) };
            let day = 86_400_000_000_000i64;
            let days = i64::from(i.days) + i.nanoseconds.div_euclid(day);
            let months = i32::try_from(i64::from(i.months) + days.div_euclid(30)).map_err(|_| refused("22003", "normalized_interval: the months are past an INTERVAL's"))?;
            Ok(ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(months, days.rem_euclid(30) as i32, i.nanoseconds.rem_euclid(day)))))
        })
    }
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

    fn ok(s: &[&str]) -> Vec<String> { s.iter().map(|x| x.to_string()).collect() }

    #[tokio::test]
    async fn trunc_of_a_decimal_takes_its_scale_from_the_places() {
        // (DuckDB 2.0: trunc(2.5 DECIMAL(4,1)) is 2 DECIMAL(4,0); trunc(2.75 DECIMAL(4,2), 1) is 2.7 DECIMAL(4,1); a negative
        // places cuts whole digits, 125.75 DECIMAL(5,2) at -1 being 120 DECIMAL(5,0))
        assert_eq!(row("SELECT trunc(CAST(2.5 AS DECIMAL(4,1))), arrow_typeof(trunc(CAST(2.5 AS DECIMAL(4,1))))").await.unwrap(), ok(&["2", "Decimal128(4, 0)"]));
        assert_eq!(row("SELECT trunc(CAST(2.75 AS DECIMAL(4,2)), 1), arrow_typeof(trunc(CAST(2.75 AS DECIMAL(4,2)), 1))").await.unwrap(), ok(&["2.7", "Decimal128(4, 1)"]));
        assert_eq!(row("SELECT trunc(CAST(2.75 AS DECIMAL(4,2)), 5), trunc(CAST(-2.75 AS DECIMAL(4,2)), 1), trunc(CAST(125.75 AS DECIMAL(5,2)), -1), trunc(CAST(125.75 AS DECIMAL(5,2)), -2)").await.unwrap(), ok(&["2.75", "-2.7", "120", "100"]));
        assert_eq!(row("SELECT trunc(CAST(2.75 AS DECIMAL(4,2)), -1), arrow_typeof(trunc(CAST(2.75 AS DECIMAL(4,2)), -1)), trunc(CAST(NULL AS DECIMAL(4,2)), 1), arrow_typeof(trunc(CAST(NULL AS DECIMAL(4,2)), 1))").await.unwrap(), ok(&["0", "Decimal128(4, 0)", "NULL", "Decimal128(4, 1)"]));
        assert_eq!(row("SELECT trunc(CAST(2.75 AS DECIMAL(4,2)), 0), trunc(CAST(999.99 AS DECIMAL(5,2)), 1)").await.unwrap(), ok(&["2", "999.9"]));
        // (DuckDB refuses a NULL places)
        assert!(row("SELECT trunc(CAST(2.75 AS DECIMAL(4,2)), CAST(NULL AS INTEGER))").await.is_err());
        // (a column of places is each row's own, at the DECIMAL's scale: 2.70, 2.7 as a DOUBLE; DuckDB refuses it, Postgres answers it)
        assert_eq!(row("SELECT CAST(CAST(trunc(CAST(2.75 AS DECIMAL(4,2)), n) AS DOUBLE) AS VARCHAR) FROM (VALUES (1)) v(n)").await.unwrap(), ok(&["2.7"]));
    }

    #[tokio::test]
    async fn log_is_whole_for_a_whole_power() {
        // (DuckDB and Postgres: log(1000) is 3, log(10, 1000) 3, log(3, 243) 5, log(1e15) 15; DataFusion's ln ratio gave 2.99…)
        assert_eq!(row("SELECT log(1000) = 3, log(10, 1000) = 3, log(3, 243) = 5, log(1e15::float8) = 15, floor(log(1000)) = 3, log(5, 125) = 3, log(7, 343) = 3, log(0.5, 8) = -3, log(2, 1024) = 10, log(0.1) = -1, log(0.001) = -3").await.unwrap(), ok(&["true"; 11]));
        assert_eq!(row("SELECT log(3, power(3, 7)) = 7, log(5, 17763568394002504646778106689453125::numeric(38,0)) = 49, log(CAST(1000.00 AS DECIMAL(10,2))) = 3").await.unwrap(), ok(&["true", "true", "true"]));
        assert!(row("SELECT abs(log(2, 10) - 3.321928094887362) < 1e-15").await.unwrap()[0] == "true");
        // (a REAL stays a REAL; 0 is -inf, a negative number NaN, NULL gives NULL)
        assert_eq!(row("SELECT arrow_typeof(log(CAST(1000 AS REAL))), log(CAST(1000 AS REAL)) = 3").await.unwrap(), ok(&["Float32", "true"]));
        assert_eq!(row("SELECT log(0) = CAST('-Infinity' AS DOUBLE), isnan(log(-1)), log(CAST(NULL AS DOUBLE)) IS NULL").await.unwrap(), ok(&["true", "true", "true"]));
        // (a column of bases: one base a value, each base its own way)
        assert_eq!(row("SELECT count(*) FILTER (WHERE log(b, x) = 5), count(log(b, x)) FROM (VALUES (3.0, 243.0), (5.0, 3125.0), (CAST(NULL AS DOUBLE), 243.0), (10.0, 1000.0)) t(b, x)").await.unwrap(), ok(&["2", "3"]));
    }

    #[test]
    fn log_of_every_whole_power_is_that_power() {
        // (a base's whole powers, as DOUBLEs below 1e38, come back as their power)
        for b in 3..=50 {
            let base = super::Base::of(b as f64);
            for p in 0..=120 {
                let x = (b as f64).powi(p);
                if x >= 1e38 {
                    break;
                }
                assert_eq!(base.log(x), p as f64, "log({b}, {x})");
            }
        }
    }

    #[tokio::test]
    async fn the_other_names_and_the_math() {
        // (DuckDB 2.0: lcm(42, 57) 798, gcd(12, 18) 6, lgamma(2) 0.0, gamma(0) inf)
        assert_eq!(row("SELECT ceiling(2.5) = ceil(2.5), least_common_multiple(42, 57), greatest_common_divisor(12, 18), lgamma(2) = 0.0, gamma(0) = CAST('Infinity' AS DOUBLE)").await.unwrap(), ok(&["true", "798", "6", "true", "true"]));
        let gamma = row("SELECT gamma(5.5)").await.unwrap();
        assert!((gamma[0].parse::<f64>().unwrap() - 52.34277778455352).abs() < 1e-9, "{gamma:?}");
        assert_eq!(row("SELECT nextafter(1::real, 2::real), arrow_typeof(nextafter(1::real, 2::real)), signbit(-1.5), signbit(0.5::DOUBLE), signbit(NULL::DOUBLE)").await.unwrap(), ok(&["1.0000001", "Float32", "true", "false", "NULL"]));
        // (DuckDB 2.0: a NULL or a DECIMAL beside a number is a DOUBLE's nextafter, a REAL beside a whole number a REAL's)
        assert_eq!(row("SELECT nextafter(NULL, 1.0), nextafter(1.0, 2.0) > 1.0, arrow_typeof(nextafter(1.5, 2)), arrow_typeof(nextafter(1::real, 0)), arrow_typeof(nextafter(1::real, NULL))").await.unwrap(), ok(&["NULL", "true", "Float64", "Float32", "Float32"]));
    }

    #[tokio::test]
    async fn ceil_and_floor_make_a_decimal_whole() {
        // (DuckDB 2.0: ceil(1.2) 2 DECIMAL(2,0), ceil(0.5) 1, ceil(-0.5) 0, floor(-0.5) -1, ceil(99.99::DECIMAL(4,2)) 100 DECIMAL(4,0))
        let sql = "SELECT CAST(ceil(1.2) AS VARCHAR), CAST(ceiling(0.5) AS VARCHAR), CAST(ceil(-0.5) AS VARCHAR), CAST(floor(-0.5) AS VARCHAR), \
                   CAST(floor(1.7) AS VARCHAR), ceil(CAST(99.99 AS DECIMAL(4, 2))), arrow_typeof(ceil(CAST(99.99 AS DECIMAL(4, 2)))), \
                   floor(CAST(-99.99 AS DECIMAL(4, 2))), ceil(1.5::DOUBLE), ceil(NULL), ceil(CAST(5 AS DECIMAL(4, 0)))";
        assert_eq!(row(sql).await.unwrap(), ok(&["2", "1", "0", "-1", "1", "100", "Decimal128(4, 0)", "-100", "2.0", "NULL", "5"]));
        let col = "SELECT ceil(x) AS c, floor(x) AS f FROM (VALUES (CAST(1.25 AS DECIMAL(5, 2))), (CAST(-1.25 AS DECIMAL(5, 2)))) v(x) ORDER BY c";
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, col).await.unwrap().collect().await.unwrap();
        let shown = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string();
        assert!(shown.contains("| -1 | -2 |") && shown.contains("| 2  | 1  |"), "{shown}");
        assert_eq!(row("SELECT round_even(24.5, 0) AS a, roundbankers(25.5, 0) AS b, round_even(2.345, 2) AS c, arrow_typeof(round_even(2.345, 2)) AS d, round_even(2.345::DOUBLE, 2) AS e, round_even(NULL::DOUBLE, 2) AS f").await.unwrap(), ok(&["24", "26", "2.34", "Decimal128(4, 2)", "2.35", "NULL"]));
        // (a whole number stays one, however many places are asked for or digits it has)
        assert_eq!(row("SELECT round_even(3, 64) AS a, round_even(9007199254740993, 2) AS b, round_even(9007199254740993, 0) AS c, round_even(25, -1) AS d, round_even(-15, -1) AS e, round_even(7, -400) AS f, round_even(0.1::DOUBLE, 300) AS g").await.unwrap(),
            ok(&["3", "9007199254740993", "9007199254740993", "20", "-20", "0", "0.1"]));
    }

    #[tokio::test]
    async fn the_bits_the_digests_and_the_escapes() {
        assert_eq!(row("SELECT encode(unbin('0110'), 'hex'), encode(unbin('100000000'), 'hex'), unbin(NULL)").await.unwrap(), ok(&["06", "0100", "NULL"]));
        let bad = row("SELECT unbin('012')").await.unwrap_err(); // (from_binary's other name, `duck_misc`)
        assert!(bad.contains("'2' is not a binary digit"), "{bad}");
        assert_eq!(row("SELECT md5_number_lower('abc'), md5_number_upper('abc'), md5_number_lower('')").await.unwrap(), ok(&["8250560606382298838", "12704604231530709392", "9098107892288553193"]));
        assert_eq!(row("SELECT regexp_escape('https://duckdb.org'), regexp_escape('a_b é.')").await.unwrap(), ok(&["https\\:\\/\\/duckdb\\.org", "a_b\\ é\\."]));
    }

    #[tokio::test]
    async fn sizes_and_paths_as_duckdb_reads_them() {
        assert_eq!(row("SELECT parse_formatted_bytes('16 KiB'), parse_formatted_bytes('16 KB'), parse_formatted_bytes('1.5 KB'), parse_formatted_bytes('1 GiB'), parse_formatted_bytes(NULL)").await.unwrap(), ok(&["16384", "16000", "1500", "1073741824", "NULL"]));
        assert!(row("SELECT parse_formatted_bytes('100')").await.unwrap_err().contains("Unknown unit for memory"));
        assert!(row("SELECT parse_formatted_bytes('-1 KB')").await.unwrap_err().contains("Memory cannot be negative"));
        assert_eq!(row("SELECT path_join('dir', 'subdir', 'file'), path_join('a/', '../b'), parse_dirname('path/to/file.csv'), parse_dirpath('path/to/file.csv'), parse_filename('path/to/file.csv'), parse_filename('path/to/file.csv', true)").await.unwrap(), ok(&["dir/subdir/file", "b", "path", "path/to", "file.csv", "file"]));
        assert_eq!(row("SELECT parse_path('path/to/file.csv', 'system'), parse_filename('a\\b/c.txt', true, 'backslash'), parse_dirname('a\\b/c.txt', 'backslash')").await.unwrap(), ok(&["[path, to, file.csv]", "b/c", "a"]));
        assert!(row("SELECT path_join('dir', '/file')").await.unwrap_err().contains("cannot join incompatible paths"));
    }

    #[tokio::test]
    async fn uuids_and_intervals() {
        assert_eq!(row("SELECT uuid_extract_version('019482e4-1441-7aad-8127-eec99573b0a0'), uuid_extract_version('019482e41441baad8127eec99573b0a0'), epoch_ms(uuid_extract_timestamp('019482e4-1441-7aad-8127-eec99573b0a0')), uuid_extract_version(NULL)").await.unwrap(), ok(&["7", "50", "1737362773057", "NULL"]));
        assert!(row("SELECT uuid_extract_timestamp('4a9b9e2c-3f1e-4b8a-9c2d-1e2f3a4b5c6d')").await.unwrap_err().contains("Given UUID is with version 4, not version 7"));
        assert_eq!(row("SELECT normalized_interval(INTERVAL '40 days') = INTERVAL '1 month 10 days', normalized_interval(INTERVAL '30 days') = INTERVAL '1 month', normalized_interval(CAST(NULL AS INTERVAL))").await.unwrap(), ok(&["true", "true", "NULL"]));
    }
}
