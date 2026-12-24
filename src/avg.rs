//! `avg` over a DECIMAL as `sum(x) / count(x)` answers it: the same type (`divide::quotient_type`, from DataFusion's
//! `sum`'s type over a BIGINT's) and the same digits, the last place rounded half away from zero. TPC-H's
//! `avg(l_quantity)` was 25.522006 (DataFusion's s + 4 places, here rounded) while `sum(l_quantity) / count(l_quantity)`
//! was 25.522005853257337; now both are the second, which Postgres's 25.5220058532573370 is to 15 places.
//!
//! DataFusion keeps the count and the sum as it does (its accumulators, so every node's partial rows, windows that take
//! values back out, and DISTINCT are its own), and the answer is that sum divided by that count (`divide::divided`):
//! exact, in i256s where the scaled sum doesn't fit an i128. In Spark's dialect `avg` is Spark's (`set::apply`).
//! A DOUBLE's, and an integer's, is the same in any order (`fvar`), integers of 32 bits or fewer summed exactly as they
//! are. An interval's is Postgres's (`interval_math::avg`), an interval. A date's, a timestamp's and a time's is DuckDB's
//! (`moment_type`): their microseconds summed exactly, each mean rounded once to a whole microsecond (`mean_of`).
//!
//! A materialized view's `avg` is finished from the sum and the count it keeps (`finish.rs`), by
//! `pondra_avg_of(sum, count)`, which divides them the same way, so the view and the query agree.
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Decimal128Array, IntervalMonthDayNanoArray, Time64NanosecondArray, TimestampMicrosecondArray,
};
use datafusion::arrow::compute::{cast, cast_with_options, sum, CastOptions};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Field, FieldRef, Int64Type, IntervalMonthDayNanoType, IntervalUnit, TimeUnit, UInt64Type,
};
use datafusion::common::types::logical_date;
use datafusion::common::{exec_datafusion_err, exec_err, not_impl_err, plan_err, Result, ScalarValue};
use datafusion::functions_aggregate::average::Avg;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Coercion, ColumnarValue, Documentation, EmitTo, GroupsAccumulator, ReversedUDAF,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, SetMonotonicity, Signature, TypeSignature, TypeSignatureClass, Volatility,
};
use crate::divide::Scaling;
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Replaces `avg` (and `mean`) in a session, and adds `pondra_avg_of`.
pub fn register(ctx: &SessionContext) {
    let avg = Avg::default();
    let wholes = crate::fvar::with_wholes(avg.signature());
    ctx.register_udaf(AggregateUDF::from(RoundedAvg(avg, with_moments(with_intervals(wholes)))));
    ctx.register_udf(AVG_OF.as_ref().clone());
}

static AVG_OF: std::sync::LazyLock<Arc<ScalarUDF>> = std::sync::LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(AvgOf(Signature::any(2, Volatility::Immutable)))));

/// The type of the average of a DECIMAL whose sum `avg` keeps in `sum` (`quotient_of`): a view's (`fvar::PartsAnswer`).
pub(crate) fn decimal_mean_type(sum: &DataType) -> Option<DataType> { quotient_of(sum) }

/// Each DECIMAL sum over its count into `to`, as `avg` divides it (`Quotient`): a view's averages (`fvar::PartsAnswer`).
pub(crate) fn decimal_means(sums: &ArrayRef, counts: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let &DataType::Decimal128(_, s) = sums.data_type() else { return exec_err!("an average's kept sum is a DECIMAL, not {}", sums.data_type()) };
    Quotient::new(s, to)?.each(sums, counts)
}

/// `pondra_avg_of(sum, count)`: an average from a sum and a count kept apart, as `avg` answers it (`AvgOf`).
pub(crate) fn avg_of(sum: datafusion::logical_expr::Expr, count: datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    datafusion::logical_expr::Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(AVG_OF.clone(), vec![sum, count]))
}

/// A count as `/` divides by it: a BIGINT meeting a DECIMAL is a DECIMAL(20, 0) (`divide.rs`).
const COUNT: DataType = DataType::Decimal128(20, 0);

/// The type of a quotient of a sum of this type by a count (`divide::quotient_type`): an average's. None for a sum that
/// isn't a DECIMAL128.
fn quotient_of(sum: &DataType) -> Option<DataType> {
    crate::divide::quotient_type(sum, &COUNT, false)
}

/// The type of `avg` of a DECIMAL128 of this type: `sum(x) / count(x)`'s, `sum` keeping 10 digits more (DataFusion's,
/// and Spark's). None for any other type (DataFusion's `avg` then).
fn averaged(input: &DataType) -> Option<DataType> {
    let DataType::Decimal128(p, s) = input else { return None };
    quotient_of(&DataType::Decimal128((*p + 10).min(38), *s))
}

/// DataFusion's `avg`, and its signature with integers of 32 bits or fewer taken as they are (`fvar::with_wholes`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct RoundedAvg(Avg, Signature);

/// `signature`, and an interval as it is (`of_intervals`): DataFusion's `avg` takes a Duration only. (An interval and nothing
/// that could be cast to one: the average of a text is refused, as Postgres and DuckDB refuse it.)
fn with_intervals(signature: Signature) -> Signature {
    let interval = TypeSignature::Coercible(vec![Coercion::new_exact(TypeSignatureClass::Interval)]);
    with_more(signature, vec![interval])
}

/// `signature`, and a date, a timestamp and a time as they are (`moment_type`): DataFusion's `avg` takes none of them. Each
/// is a class of its own, so a text stays refused.
fn with_moments(signature: Signature) -> Signature {
    let classes = [TypeSignatureClass::Timestamp, TypeSignatureClass::Native(logical_date()), TypeSignatureClass::Time];
    with_more(signature, classes.into_iter().map(|c| TypeSignature::Coercible(vec![Coercion::new_exact(c)])).collect())
}

/// `signature` with each of `more` as one more signature it takes.
fn with_more(signature: Signature, more: Vec<TypeSignature>) -> Signature {
    match signature.type_signature {
        TypeSignature::OneOf(mut all) => {
            all.extend(more);
            Signature::one_of(all, signature.volatility)
        }
        it => Signature::one_of(std::iter::once(it).chain(more).collect(), signature.volatility),
    }
}

/// The average of values of this type when it is Postgres's of intervals (`interval_math::avg`); None for any other type.
fn of_intervals(input: Option<&DataType>) -> Option<&'static AggregateUDF> {
    static OF_INTERVALS: std::sync::LazyLock<AggregateUDF> = std::sync::LazyLock::new(pondra_base::interval_math::avg);
    matches!(input, Some(DataType::Interval(IntervalUnit::MonthDayNano))).then(|| &*OF_INTERVALS)
}

/// `of_intervals` of what an accumulator is given.
fn over_intervals(args: &AccumulatorArgs) -> Option<&'static AggregateUDF> { of_intervals(args.expr_fields.first().map(|f| f.data_type())) }

/// The type of an average of a date, a timestamp or a time, as DuckDB has it: a TIMESTAMP(6) of a DATE or a TIMESTAMP, the
/// same zone's TIMESTAMP of a TIMESTAMPTZ, a TIME of a TIME, kept as a column keeps it. The values are summed as microseconds (`micros_of`). None for
/// any other type.
pub(crate) fn moment_type(input: &DataType) -> Option<DataType> {
    match input {
        DataType::Timestamp(_, zone) => Some(DataType::Timestamp(TimeUnit::Microsecond, zone.clone())),
        DataType::Date32 | DataType::Date64 => Some(DataType::Timestamp(TimeUnit::Microsecond, None)),
        DataType::Time32(_) | DataType::Time64(_) => Some(DataType::Time64(TimeUnit::Nanosecond)),
        _ => None,
    }
}

/// `moment_type` of what an accumulator is given.
fn moment_of(args: &AccumulatorArgs) -> Option<DataType> { args.expr_fields.first().and_then(|f| moment_type(f.data_type())) }

/// The values of a date, a timestamp or a time as whole microseconds, in Int64s. Cast to `ty` (`moment_type`) without a value
/// that doesn't fit, so a timestamp past the range is an error and not a NULL.
fn micros_of(values: &ArrayRef, ty: &DataType) -> Result<ArrayRef> {
    let safe = CastOptions { safe: false, ..Default::default() };
    let ty = if matches!(ty, DataType::Time64(_)) { &DataType::Time64(TimeUnit::Microsecond) } else { ty };
    let micros = cast_with_options(values, ty, &safe)?;
    Ok(cast_with_options(&micros, &DataType::Int64, &safe)?)
}

/// Means in microseconds (`micros`), as values of the type `ty` (`moment_type`).
fn micros_array(micros: Vec<Option<i64>>, ty: &DataType) -> Result<ArrayRef> {
    Ok(match ty {
        DataType::Timestamp(_, zone) => Arc::new(TimestampMicrosecondArray::from(micros).with_timezone_opt(zone.clone())) as ArrayRef,
        DataType::Time64(_) => Arc::new(micros.into_iter().map(|m| m.map(|m| m * 1_000)).collect::<Time64NanosecondArray>()) as ArrayRef,
        t => return exec_err!("an average of dates or times is not {t}"),
    })
}

/// The mean of `n` microseconds whose sum is `sum`, to a whole microsecond: the sum over the count toward zero, and one more
/// where the remainder is over half the count. (DuckDB's: {0, 3} past a second of 2020 is 1 µs, and of 1960, 2 µs.) `n` is
/// above 0: the callers take a mean of no values as NULL.
pub(crate) fn mean_of(sum: i128, n: i64) -> i64 {
    let n = i128::from(n);
    let (q, r) = (sum / n, sum % n);
    (q + i128::from(r > n / 2)) as i64
}

/// The refusal of `avg(DISTINCT …)` of a date or a time where it isn't a GROUP BY's: beside other aggregates, or in a window.
fn distinct_moments<T>() -> Result<T> {
    not_impl_err!("avg(DISTINCT …) of a date or a time beside other aggregates, or in a window: average them in a query over SELECT DISTINCT")
}

/// One average of dates, timestamps or times (no GROUP BY, and windows: a frame that slides takes values back out). Its state is
/// the count and the exact sum of microseconds, as `fvar`'s state of a mean holds them (`mean_state`), so partial rows merge.
#[derive(Debug)]
struct Moment {
    n: i64,
    sum: i128,
    ty: DataType,
}

impl Moment {
    /// Adds `sign` times each value that isn't NULL.
    fn add(&mut self, values: &ArrayRef, sign: i128) -> Result<()> {
        let micros = micros_of(values, &self.ty)?;
        for v in micros.as_primitive::<Int64Type>().iter().flatten() {
            self.sum += sign * i128::from(v);
            self.n += sign as i64;
        }
        Ok(())
    }
}

impl Accumulator for Moment {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.add(&values[0], 1) }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.add(&values[0], -1) }

    fn supports_retract_batch(&self) -> bool { true }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (counts, sums) = (states[0].as_primitive::<Int64Type>(), states[1].as_primitive::<Decimal128Type>());
        for (n, s) in counts.iter().zip(sums.iter()) {
            if let (Some(n), Some(s)) = (n, s) {
                self.n += n;
                self.sum += s;
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int64(Some(self.n)), ScalarValue::Decimal128(Some(self.sum), 38, 0)])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mean = (self.n > 0).then(|| mean_of(self.sum, self.n));
        Ok(match &self.ty {
            DataType::Timestamp(_, zone) => ScalarValue::TimestampMicrosecond(mean, zone.clone()),
            _ => ScalarValue::Time64Nanosecond(mean.map(|m| m * 1_000)),
        })
    }

    fn size(&self) -> usize { size_of::<Self>() }
}

/// Averages of dates, timestamps or times per group (GROUP BY): the whole-number sums of their microseconds per group
/// (`fvar::wholes`, the states of a mean), each mean rounded once (`mean_of`).
struct Moments {
    sums: Box<dyn GroupsAccumulator>,
    ty: DataType,
}

impl GroupsAccumulator for Moments {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        let micros = [micros_of(&values[0], &self.ty)?];
        self.sums.update_batch(&micros, groups, filter, total)
    }
    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.sums.merge_batch(states, groups, total)
    }
    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> { self.sums.state(emit) }
    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        self.sums.convert_to_state(&[micros_of(&values[0], &self.ty)?], filter)
    }
    fn size(&self) -> usize { self.sums.size() }

    // (the groups `emit` names, as the state takes them; a group of no values is NULL)
    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        match &self.sums.state(emit)?[..] {
            [counts, sums] => {
                let (counts, sums) = (counts.as_primitive::<Int64Type>(), sums.as_primitive::<Decimal128Type>());
                let means: Vec<Option<i64>> = counts.iter().zip(sums.iter())
                    .map(|(n, s)| match (n, s) {
                        (Some(n), Some(s)) if n != 0 => Some(mean_of(s, n)),
                        _ => None,
                    })
                    .collect();
                micros_array(means, &self.ty)
            }
            state => exec_err!("avg of a date or a time kept {} values per group", state.len()),
        }
    }
}

/// How an average is worked out: its sum, at the values' scale, over its count, into the average's type.
#[derive(Debug)]
struct Quotient {
    how: Scaling,
    to: (u8, i8),
}

impl Quotient {
    fn new(sum_scale: i8, to: &DataType) -> Result<Quotient> {
        let &DataType::Decimal128(p, s) = to else { return exec_err!("an average of a DECIMAL is a DECIMAL, not {to}") };
        Ok(Quotient { how: Scaling::new(sum_scale, 0, p, s)?, to: (p, s) })
    }

    /// `sum / count`, rounded at its last place; NULL for no sum or a count of 0 (no values, or all taken back out of a
    /// window's frame).
    fn one(&self, sum: Option<i128>, count: i128) -> Result<ScalarValue> {
        let q = match sum { Some(sum) if count != 0 => Some(self.how.quotient(sum, count)?), _ => None };
        Ok(ScalarValue::Decimal128(q, self.to.0, self.to.1))
    }

    /// Each sum over its count (`one`). A sum DataFusion keeps wider than 38 digits (of values of more than 25) is taken
    /// as the 38 `sum` keeps: one past them is refused, not wrapped.
    fn each(&self, sums: &ArrayRef, counts: &ArrayRef) -> Result<ArrayRef> {
        let (sums, counts) = (in_128(sums)?, cast(counts, &DataType::Int64)?);
        let averages: Decimal128Array = sums.as_primitive::<Decimal128Type>().iter().zip(counts.as_primitive::<Int64Type>().iter())
            .map(|(sum, n)| match (sum, n) {
                (Some(sum), Some(n)) if n != 0 => self.how.quotient(sum, i128::from(n)).map(Some),
                _ => Ok(None),
            })
            .collect::<Result<_, _>>()?;
        Ok(Arc::new(averages.with_precision_and_scale(self.to.0, self.to.1)?))
    }
}

/// DECIMAL values as DECIMAL128s at their scale: a DECIMAL256's refused past 38 digits.
fn in_128(values: &ArrayRef) -> Result<ArrayRef> {
    match values.data_type() {
        DataType::Decimal128(..) => Ok(values.clone()),
        DataType::Decimal256(_, s) => Ok(cast_with_options(values, &DataType::Decimal128(38, *s), &CastOptions { safe: false, ..Default::default() })?),
        t => exec_err!("avg of a DECIMAL kept {t}"),
    }
}

/// A DECIMAL value as an i128 (None: NULL), a DECIMAL256's refused past 38 digits.
fn value_128(v: &ScalarValue) -> Result<Option<i128>> {
    match v {
        ScalarValue::Decimal128(v, ..) => Ok(*v),
        ScalarValue::Decimal256(v, ..) => v.map(|v| v.to_i128().ok_or_else(|| exec_datafusion_err!("Arithmetic overflow in avg"))).transpose(),
        v => exec_err!("avg of a DECIMAL kept {}", v.data_type()),
    }
}

/// When the answer is a DECIMAL sum over a count (`averaged`): DataFusion's arguments, with its own answer's type, for the
/// accumulator that keeps them, and how its sum becomes the answer.
fn keeper<'a>(avg: &Avg, args: AccumulatorArgs<'a>) -> Result<(AccumulatorArgs<'a>, Option<Quotient>)> {
    let input = args.expr_fields[0].data_type().clone();
    match (&input, averaged(&input).filter(|t| t == args.return_type())) {
        (&DataType::Decimal128(_, s), Some(to)) => {
            let field = Field::new(args.return_field.name(), avg.return_type(&[input])?, true);
            Ok((AccumulatorArgs { return_field: Arc::new(field), ..args }, Some(Quotient::new(s, &to)?)))
        }
        _ => Ok((args, None)),
    }
}

impl AggregateUDFImpl for RoundedAvg {
    fn name(&self) -> &str { "avg" }
    fn aliases(&self) -> &[String] { self.0.aliases() }
    fn signature(&self) -> &Signature { &self.1 }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match (types.first().and_then(averaged), of_intervals(types.first())) {
            (Some(t), _) => Ok(t),
            (None, Some(intervals)) => intervals.return_type(types),
            (None, None) => match types.first().and_then(moment_type) {
                Some(t) => Ok(t),
                None => self.0.return_type(types),
            },
        }
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if crate::fvar::steady(&args) {
            return Ok(crate::fvar::mean_accumulator(&args));
        }
        if let Some(intervals) = over_intervals(&args) {
            return match args.is_distinct {
                true => not_impl_err!("avg(DISTINCT …) of intervals beside other aggregates: average them in a query over SELECT DISTINCT"),
                false => intervals.accumulator(args),
            };
        }
        if let Some(ty) = moment_of(&args) {
            return match args.is_distinct {
                true => distinct_moments(),
                false => Ok(Box::new(Moment { n: 0, sum: 0, ty })),
            };
        }
        if args.expr_fields.first().is_some_and(|f| crate::fvar::is_whole(f.data_type())) {
            return crate::fvar::as_double(args, |a| self.0.accumulator(a)); // (DISTINCT)
        }
        let distinct = args.is_distinct;
        match keeper(&self.0, args)? {
            (inner, Some(by)) => match (distinct, inner.expr_fields[0].data_type()) {
                // (DataFusion keeps their sum as a DECIMAL(38, s): `Running` keeps it alike)
                (false, &DataType::Decimal128(p, s)) if p <= 25 => Ok(Box::new(Running { count: 0, sum: None, scale: s, by })),
                _ => Ok(Box::new(Average { inner: self.0.accumulator(inner)?, by, distinct })),
            },
            (args, None) => self.0.accumulator(args),
        }
    }

    // The state is the count and the sum (DataFusion's, whatever the answer's type), or for DISTINCT the values; over
    // DOUBLE, the sum's error too, and over whole numbers the sum exact (`fvar`).
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if let Some(intervals) = of_intervals(args.input_fields.first().map(|f| f.data_type())) {
            return intervals.state_fields(args);
        }
        if args.input_fields.first().and_then(|f| moment_type(f.data_type())).is_some() {
            return match args.is_distinct {
                true => distinct_moments(),
                false => Ok(crate::fvar::mean_state(args.name, true)),
            };
        }
        let double = |f: &FieldRef| f.data_type() == &DataType::Float64;
        let input = |f: &FieldRef| double(f) || crate::fvar::is_whole(f.data_type());
        match !args.is_distinct && double(&args.return_field) && args.input_fields.first().is_some_and(input) {
            true => Ok(crate::fvar::mean_state(args.name, crate::fvar::is_whole(args.input_fields[0].data_type()))),
            false => crate::fvar::as_double_state(args, |a| self.0.state_fields(a)), // (DISTINCT: `as_double`'s)
        }
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        if moment_of(&args).is_some() {
            return !args.is_distinct;
        }
        match over_intervals(&args) {
            Some(_) => !args.is_distinct,
            None => self.0.groups_accumulator_supported(args),
        }
    }

    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        if crate::fvar::steady(&args) {
            return Ok(crate::fvar::mean_groups(&args));
        }
        if let Some(intervals) = over_intervals(&args) {
            return intervals.create_groups_accumulator(args);
        }
        if let Some(ty) = moment_of(&args) {
            return match args.is_distinct {
                true => distinct_moments(),
                false => Ok(Box::new(Moments { sums: crate::fvar::wholes(crate::fvar::Of::Mean), ty })),
            };
        }
        match keeper(&self.0, args)? {
            (inner, Some(by)) => Ok(Box::new(Averages { inner: self.0.create_groups_accumulator(inner)?, by })),
            (args, None) => self.0.create_groups_accumulator(args),
        }
    }

    // (a frame that slides takes values back out: over DOUBLE DataFusion's, in its ORDER BY's order)
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if crate::fvar::steady(&args) { crate::fvar::as_double(args, |a| self.0.accumulator(a)) } else { self.accumulator(args) }
    }

    // The rest as DataFusion's `avg`.
    fn reverse_expr(&self) -> ReversedUDAF { self.0.reverse_expr() }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity { self.0.order_sensitivity() }
    fn documentation(&self) -> Option<&Documentation> { self.0.documentation() }
    fn set_monotonicity(&self, t: &DataType) -> SetMonotonicity { self.0.set_monotonicity(t) }
}

/// One average of DECIMALs of up to 25 digits (no GROUP BY, and windows, which take values back out): the count and the
/// sum kept as DataFusion keeps them (the same state, a DECIMAL(38, s) sum that wraps as `sum`'s does), divided as it is
/// read with nothing built on the way, since a window's frame asks for each row's.
#[derive(Debug)]
struct Running {
    count: u64,
    sum: Option<i128>,
    scale: i8,
    by: Quotient,
}

impl Running {
    fn add(&mut self, values: &ArrayRef, sign: i128) {
        let values = values.as_primitive::<Decimal128Type>();
        if let Some(x) = sum(values) {
            self.sum = Some(self.sum.unwrap_or(0).wrapping_add(x.wrapping_mul(sign)));
        }
    }
}

impl Accumulator for Running {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.count += (values[0].len() - values[0].null_count()) as u64;
        self.add(&values[0], 1);
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.count -= (values[0].len() - values[0].null_count()) as u64;
        self.add(&values[0], -1);
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool { true }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.count += sum(states[0].as_primitive::<UInt64Type>()).unwrap_or(0);
        self.add(&in_128(&states[1])?, 1);
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> { Ok(vec![ScalarValue::UInt64(Some(self.count)), ScalarValue::Decimal128(self.sum, 38, self.scale)]) }
    fn evaluate(&mut self) -> Result<ScalarValue> { self.by.one(self.sum, i128::from(self.count)) }
    fn size(&self) -> usize { size_of::<Self>() }
}

/// One average of wider DECIMALs, or of DISTINCT ones: DataFusion's count and sum (or its values), divided.
#[derive(Debug)]
struct Average {
    inner: Box<dyn Accumulator>,
    by: Quotient,
    /// The state is the distinct values (DataFusion's `avg(DISTINCT …)`), not a count and a sum.
    distinct: bool,
}

impl Accumulator for Average {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.inner.update_batch(values) }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.inner.retract_batch(values) }
    fn supports_retract_batch(&self) -> bool { self.inner.supports_retract_batch() }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> { self.inner.merge_batch(states) }
    fn state(&mut self) -> Result<Vec<ScalarValue>> { self.inner.state() }
    fn size(&self) -> usize { self.inner.size() + size_of::<Self>() }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        match (self.distinct, &self.inner.state()?[..]) {
            (false, [ScalarValue::UInt64(count), sum]) => self.by.one(value_128(sum)?, i128::from(count.unwrap_or(0))),
            (true, [ScalarValue::List(values)]) => {
                let values = in_128(&values.value(0))?;
                let values = values.as_primitive::<Decimal128Type>();
                let sum = values.iter().flatten().try_fold(0i128, i128::checked_add).ok_or_else(|| exec_datafusion_err!("Arithmetic overflow in avg"))?;
                self.by.one(Some(sum), (values.len() - values.null_count()) as i128)
            }
            (_, state) => exec_err!("avg of a DECIMAL kept {} values", state.len()),
        }
    }
}

/// An average per group (GROUP BY): DataFusion's counts and sums, divided.
struct Averages {
    inner: Box<dyn GroupsAccumulator>,
    by: Quotient,
}

impl GroupsAccumulator for Averages {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.inner.update_batch(values, groups, filter, total)
    }
    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.inner.merge_batch(states, groups, total)
    }
    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> { self.inner.state(emit) }
    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        self.inner.convert_to_state(values, filter)
    }
    fn size(&self) -> usize { self.inner.size() }

    // (the state takes the groups `emit` names, as the answer would)
    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        match &self.inner.state(emit)?[..] {
            [counts, sums] => self.by.each(sums, counts),
            state => exec_err!("avg of a DECIMAL kept {} values per group", state.len()),
        }
    }
}

/// An average from its sum and count kept apart, as `avg` answers it: a view's (`finish.rs`), a DECIMAL sum over a count
/// (`Quotient`), in the type the view's query has; and the eager rule's (`eager.rs`), a whole sum (BIGINT, or UBIGINT) of
/// integers of 32 bits or fewer over their count, as a DOUBLE rounded once (`fvar::whole_mean`). An interval's sum over
/// its count is an interval. NULL for no rows.
#[derive(Debug, PartialEq, Eq, Hash)]
struct AvgOf(Signature);

impl ScalarUDFImpl for AvgOf {
    fn name(&self) -> &str { "pondra_avg_of" }
    fn signature(&self) -> &Signature { &self.0 }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match quotient_of(&types[0]) {
            Some(t) => Ok(t),
            None if matches!(types[0], DataType::Int64 | DataType::UInt64) => Ok(DataType::Float64),
            None if of_intervals(types.first()).is_some() => Ok(types[0].clone()),
            None => plan_err!("pondra_avg_of takes a DECIMAL, interval or whole sum, not {}", types[0]),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let [sums, counts] = &arrays[..] else { return exec_err!("pondra_avg_of takes a sum and a count") };
        match sums.data_type() {
            &DataType::Decimal128(_, s) => Ok(ColumnarValue::Array(Quotient::new(s, args.return_field.data_type())?.each(sums, counts)?)),
            DataType::Int64 | DataType::UInt64 => {
                let (sums, counts) = (cast(sums, &DataType::Decimal128(38, 0))?, cast(counts, &DataType::Int64)?); // (a UBIGINT's too, as an i128)
                let means: datafusion::arrow::array::Float64Array = sums.as_primitive::<Decimal128Type>().iter().zip(counts.as_primitive::<Int64Type>().iter())
                    .map(|(s, n)| crate::fvar::whole_mean(s?, n?))
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(means)))
            }
            DataType::Interval(_) => {
                let counts = cast(counts, &DataType::Int64)?;
                let means: IntervalMonthDayNanoArray = sums.as_primitive::<IntervalMonthDayNanoType>().iter().zip(counts.as_primitive::<Int64Type>().iter())
                    .map(|(s, n)| match (s, n) {
                        (Some(s), Some(n)) if n != 0 => pondra_base::interval_math::divided(s, n as f64).map(Some),
                        _ => Ok(None),
                    })
                    .collect::<Result<_>>()?;
                Ok(ColumnarValue::Array(Arc::new(means)))
            }
            t => exec_err!("pondra_avg_of takes a DECIMAL, interval or whole sum, not {t}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    fn decimal(p: u8, s: i8) -> DataType {
        DataType::Decimal128(p, s)
    }

    #[test]
    fn an_average_has_the_type_of_a_sum_over_a_count() {
        assert_eq!(averaged(&decimal(15, 2)), Some(decimal(38, 15)), "TPC-H's l_quantity: sum(l_quantity) / count(l_quantity)'s");
        assert_eq!(averaged(&decimal(10, 2)), Some(decimal(34, 16)), "16 places where the whole digits leave room");
        assert_eq!(averaged(&decimal(38, 10)), Some(decimal(38, 14)), "Arrow's s + 4 at 38 digits");
        assert_eq!(averaged(&DataType::Float64), None);
        assert_eq!(quotient_of(&decimal(25, 2)), averaged(&decimal(15, 2)), "a view's kept sum gives its query's type");
    }

    /// A whole sum over its count (the eager rule's average) is rounded once, as `avg` of the values answers: 2^53 + 1
    /// as a DOUBLE is 2^53, a third of which is a half away from the exact 3,002,399,751,580,331.
    #[tokio::test]
    async fn a_whole_sum_over_its_count_is_rounded_once() -> Result<()> {
        use datafusion::arrow::datatypes::Float64Type;
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let sql = "SELECT pondra_avg_of(CAST(9007199254740993 AS BIGINT), CAST(3 AS BIGINT)) AS a, \
                   pondra_avg_of(arrow_cast(9007199254740993, 'UInt64'), CAST(3 AS BIGINT)) AS u, \
                   pondra_avg_of(CAST(NULL AS BIGINT), CAST(0 AS BIGINT)) AS none, avg(x) AS want FROM (VALUES (3002399751580331)) AS t(x)";
        let got = ctx.sql(sql).await?.collect().await?;
        let col = |i: usize| got[0].column(i).as_primitive::<Float64Type>().clone();
        assert_eq!((col(0).value(0), col(1).value(0)), (3002399751580331.0, 3002399751580331.0), "rounded once");
        assert!(col(2).is_null(0), "no rows: NULL");
        assert_eq!(col(3).value(0), col(0).value(0), "as avg answers");
        Ok(())
    }

    /// `mean_of` rounds once, as DuckDB's average of timestamps does: {0, 3} and {0, 1, 1} and {0, 0, 1} past 2020's second and
    /// 1960's, and the means near 0.
    #[test]
    fn a_mean_of_microseconds_rounds_once() {
        let (y2020, y1960) = (1_577_836_800_000_000i64, -315_619_200_000_000i64);
        let mean = |sum: i64, n: i64| mean_of(i128::from(sum), n);
        assert_eq!(mean(2 * y2020 + 3, 2), y2020 + 1, "[0, 3] past 2020's second is 1 µs");
        assert_eq!(mean(2 * y1960 + 3, 2), y1960 + 2, "[0, 3] of 1960 is 2 µs");
        assert_eq!(mean(3 * y2020 + 2, 3), y2020 + 1, "[0, 1, 1] is 1 µs in 2020");
        assert_eq!(mean(3 * y1960 + 2, 3), y1960 + 1, "[0, 1, 1] is 1 µs in 1960");
        assert_eq!(mean(3 * y2020 + 1, 3), y2020, "[0, 0, 1] is 0 in 2020");
        assert_eq!(mean(3 * y1960 + 1, 3), y1960 + 1, "[0, 0, 1] is 1 in 1960");
        assert_eq!((mean(-2, 3), mean(-3, 2), mean(2, 3), mean(1, 2)), (0, -1, 1, 0), "the means near 0");
    }

    /// Partial states of moments merge to the answer of the whole, one group and per group.
    #[test]
    fn partial_moments_merge_to_the_whole() -> Result<()> {
        let ty = DataType::Timestamp(TimeUnit::Microsecond, None);
        let base = 1_577_836_800_000_000i64;
        let stamps = |v: Vec<Option<i64>>| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(v)) };

        // One group: each part's state is merged into the merged accumulator, and the whole takes the same values.
        let mut whole = Moment { n: 0, sum: 0, ty: ty.clone() };
        let mut merged = Moment { n: 0, sum: 0, ty: ty.clone() };
        for part in [vec![Some(base), None, Some(base + 3)], vec![Some(base + 1)]] {
            let mut p = Moment { n: 0, sum: 0, ty: ty.clone() };
            p.update_batch(&[stamps(part.clone())])?;
            whole.update_batch(&[stamps(part)])?;
            let state = p.state()?.iter().map(|s| s.to_array()).collect::<Result<Vec<ArrayRef>>>()?;
            merged.merge_batch(&state)?;
        }
        assert_eq!(merged.evaluate()?, whole.evaluate()?);
        assert_eq!(whole.evaluate()?, ScalarValue::TimestampMicrosecond(Some(base + 1), None), "base, base + 3 and base + 1: base + 1");

        // Per group: group 1 holds only a NULL, so it is NULL.
        let mut merged = Moments { sums: crate::fvar::wholes(crate::fvar::Of::Mean), ty: ty.clone() };
        for (values, groups) in [(vec![Some(base), None, Some(base + 3)], vec![0usize, 1, 0]), (vec![Some(base + 1)], vec![0usize])] {
            let mut part = Moments { sums: crate::fvar::wholes(crate::fvar::Of::Mean), ty: ty.clone() };
            part.update_batch(&[stamps(values)], &groups, None, 2)?;
            merged.merge_batch(&part.state(EmitTo::All)?, &[0, 1], 2)?;
        }
        let out = merged.evaluate(EmitTo::All)?;
        assert_eq!(out.as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>().iter().collect::<Vec<_>>(), vec![Some(base + 1), None]);
        Ok(())
    }

    /// `avg` of dates, timestamps and times answers as DuckDB's does: per group, over a window (NULLs left out), FILTER, no
    /// rows (NULL), a lone DISTINCT (a GROUP BY) and DISTINCT beside another aggregate (refused).
    #[tokio::test]
    async fn avg_of_moments_answers_as_duckdb() -> Result<()> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let t = "(VALUES (1, 'a', TIMESTAMP '2020-01-01 00:00:00'), (2, 'a', TIMESTAMP '2020-01-01 00:00:00.000003'), \
                 (3, 'b', CAST(NULL AS TIMESTAMP)), (4, 'b', CAST(NULL AS TIMESTAMP)), (5, 'c', TIMESTAMP '1960-01-01 00:00:00'), \
                 (6, 'c', TIMESTAMP '1960-01-01 00:00:00.000003')) t(i, k, x)";
        let one = |sql: String| {
            let ctx = ctx.clone();
            async move {
                let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
                (0..batches[0].num_columns()).map(|c| array_value_to_string(batches[0].column(c), 0).unwrap()).collect::<Vec<_>>()
            }
        };
        // (the means in microseconds from 1970: {0, 3} is 1 past 2020's second, and 2 before 1970)
        assert_eq!(one(format!("SELECT arrow_cast(avg(x), 'Int64') FROM {t} WHERE k = 'a'")).await, ["1577836800000001"]);
        let by = format!("SELECT string_agg(coalesce(CAST(arrow_cast(a, 'Int64') AS VARCHAR), 'NULL'), ' ' ORDER BY k) FROM (SELECT k, avg(x) AS a FROM {t} GROUP BY k) u");
        assert_eq!(one(by).await, ["1577836800000001 NULL -315619199999998"], "per group; a group of no values is NULL");
        let frame = format!(
            "SELECT string_agg(coalesce(CAST(arrow_cast(a, 'Int64') AS VARCHAR), 'NULL'), ' ' ORDER BY i) FROM \
             (SELECT i, avg(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS a FROM {t} WHERE k <> 'c') u"
        );
        assert_eq!(one(frame).await, ["1577836800000000 1577836800000001 1577836800000003 NULL"], "a frame that slides, NULLs left out");
        assert_eq!(one(format!("SELECT arrow_cast(avg(x) OVER (), 'Int64') FROM {t} WHERE k = 'a' LIMIT 1")).await, ["1577836800000001"]);
        assert_eq!(one(format!("SELECT arrow_cast(avg(x) FILTER (WHERE i < 3), 'Int64') FROM {t}")).await, ["1577836800000001"]);
        assert_eq!(one(format!("SELECT avg(x) IS NULL FROM {t} WHERE i > 100")).await, ["true"], "no rows");
        let distinct = "SELECT arrow_cast(avg(DISTINCT x), 'Int64') FROM (VALUES (TIMESTAMP '2020-01-01 00:00:00'), \
                        (TIMESTAMP '2020-01-01 00:00:00.000003'), (TIMESTAMP '2020-01-01 00:00:00.000003')) v(x)";
        assert_eq!(one(distinct.to_string()).await, ["1577836800000001"], "a lone DISTINCT is a GROUP BY's");
        let dates = "SELECT arrow_cast(avg(tm), 'Int64'), arrow_cast(avg(d), 'Int64') FROM (VALUES (TIME '00:00:00', DATE '1969-12-30'), \
                     (TIME '00:00:00.000003', DATE '1969-12-31')) v(tm, d)";
        assert_eq!(one(dates.to_string()).await, ["1000", "-129600000000"], "a time (its nanoseconds), and dates before 1970: -1.5 days");
        let refused = async { ctx.sql(&format!("SELECT avg(DISTINCT x), count(*) FROM {t}")).await?.collect().await }.await;
        assert!(refused.is_err(), "avg(DISTINCT …) of a timestamp beside another aggregate is refused");
        Ok(())
    }

    /// `avg` and `sum / count` answer alike: one value, per group, DISTINCT, over a sliding frame, and none.
    #[tokio::test]
    async fn avg_answers_as_sum_over_count() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let t = "(VALUES (1, CAST(17 AS DECIMAL(15,2))), (1, 36.50), (1, 8.00), (2, -1.25), (2, -1.25), (2, NULL), (3, NULL)) t(k, x)";
        let one = |sql: String| {
            let ctx = ctx.clone();
            async move {
                let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
                (0..batches[0].num_columns()).map(|c| array_value_to_string(batches[0].column(c), 0).unwrap()).collect::<Vec<_>>()
            }
        };
        let [avg, quotient] = [format!("SELECT avg(x), arrow_typeof(avg(x)) FROM {t}"), format!("SELECT sum(x) / count(x), arrow_typeof(sum(x) / count(x)) FROM {t}")];
        assert_eq!(one(avg).await, ["11.800000000000000", "Decimal128(38, 15)"], "59 / 5");
        assert_eq!(one(quotient).await, ["11.800000000000000", "Decimal128(38, 15)"]);
        let by = format!("SELECT string_agg(CAST(a AS VARCHAR), ' ' ORDER BY k) FROM (SELECT k, avg(x) AS a FROM {t} GROUP BY k)");
        assert_eq!(one(by).await, ["20.500000000000000 -1.250000000000000"], "per group; NULL for a group of no values");
        assert_eq!(one(format!("SELECT avg(DISTINCT x) FROM {t} WHERE k = 2")).await, ["-1.250000000000000"]);
        assert_eq!(one(format!("SELECT avg(x) IS NULL FROM {t} WHERE k = 3")).await, ["true"], "no values");
        let thirds = "(VALUES (1, CAST(1 AS DECIMAL(10,2))), (2, 1), (3, 2), (4, 2)) t(i, x)";
        let frame = format!("SELECT string_agg(CAST(a AS VARCHAR), ' ' ORDER BY i) FROM (SELECT i, avg(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS a FROM {thirds})");
        // (a DECIMAL(22, 2), the integers' type and the first value's: 8 places)
        assert_eq!(one(frame).await, ["1.00000000 1.33333333 1.66666667 2.00000000"], "a frame that slides, the last place rounded");
        let wide = format!("SELECT avg(CAST(x AS DECIMAL(38, 2))), avg(DISTINCT CAST(x AS DECIMAL(38, 2))) FROM {t}");
        assert_eq!(one(wide).await, ["11.800000", "15.062500"], "a sum DataFusion keeps in 76 digits, and DISTINCT's values");
    }
}
