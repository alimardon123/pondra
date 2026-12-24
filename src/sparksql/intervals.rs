//! Spark's functions of an interval, which take one as well as what they took before: `date_part` (and `datepart` and
//! `extract`) of its field, `abs` and `sign`, as `spark_date_part`, `spark_abs` and `spark_sign`, and `div` of two intervals,
//! as `spark_interval_div` (Pondra's own SQL keeps the names free; Spark SQL's are these, through `Spark::names` and the
//! turn). An interval is Arrow's MonthDayNano: its months, days and nanoseconds. Spark's YEAR TO MONTH intervals are its
//! months, its DAY TO SECOND ones its days and nanoseconds, and a calendar interval has all three.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, Float64Array, Int32Array, Int64Array, IntervalMonthDayNanoArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit};
use datafusion::common::{exec_err, internal_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::utils::{format_state_name, AggregateOrderSensitivity};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, GroupsAccumulator, ColumnarValue, Expr, ReturnFieldArgs, ReversedUDAF, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use crate::quantiles::{exact, exact_groups};
use std::sync::Arc;

/// The type of an interval.
const INTERVAL: DataType = DataType::Interval(IntervalUnit::MonthDayNano);

/// What an interval function answers: `date_part`'s field, `abs`, or `sign`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Op {
    Field,
    Abs,
    Sign,
}

/// A field of an interval, as Spark's `date_part` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Part {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
}

impl Part {
    /// A field's name, singular or plural, in either case.
    fn named(name: &str) -> Result<Part> {
        let lower = name.to_ascii_lowercase();
        Ok(match lower.strip_suffix('s').unwrap_or(lower.as_str()) {
            "year" => Part::Year,
            "month" => Part::Month,
            "day" => Part::Day,
            "hour" => Part::Hour,
            "minute" => Part::Minute,
            "second" => Part::Second,
            _ => return plan_err!("date_part of an interval takes year(s), month(s), day(s), hour(s), minute(s) or second(s), not {name}"),
        })
    }

    /// The field of an interval as Spark's `IntervalUtils` takes it, toward zero: years and months of its months, its days,
    /// and the hours, minutes and seconds of its nanoseconds within the day, the hour and the minute. A second is its
    /// microseconds within its minute (a DECIMAL(8,6) with its digits).
    fn of(self, i: IntervalMonthDayNano) -> i64 {
        const MINUTE: i64 = 60_000_000_000;
        const HOUR: i64 = 60 * MINUTE;
        match self {
            Part::Year => i64::from(i.months) / 12,
            Part::Month => i64::from(i.months) % 12,
            Part::Day => i64::from(i.days),
            Part::Hour => (i.nanoseconds / HOUR) % 24,
            Part::Minute => (i.nanoseconds / MINUTE) % 60,
            Part::Second => (i.nanoseconds % MINUTE) / 1_000,
        }
    }
}

/// An interval with each part's sign dropped; None where a part overflows (Spark's ANSI `abs` raises that).
fn abs(i: IntervalMonthDayNano) -> Option<IntervalMonthDayNano> {
    Some(IntervalMonthDayNano::new(i.months.checked_abs()?, i.days.checked_abs()?, i.nanoseconds.checked_abs()?))
}

/// An interval's sign, -1, 0 or 1: that of its months, else of its days, else of its nanoseconds. Spark's interval is one
/// span, so a mixed one (`1 month -5 days`) is positive by its months, the first part that is not 0.
fn sign(i: IntervalMonthDayNano) -> f64 {
    [i64::from(i.months), i64::from(i.days), i.nanoseconds].into_iter().find(|&x| x != 0).map_or(0.0, |x| x.signum() as f64)
}

/// Spark's `div` of two intervals: how many whole times `b` goes into `a`, toward zero. Two year-month intervals divide
/// their months, two day-time ones their spans (days and nanoseconds); a mix of the two is refused, and so is a zero divisor.
fn divide(a: IntervalMonthDayNano, b: IntervalMonthDayNano) -> Result<i64> {
    let span = |i: IntervalMonthDayNano| i128::from(i.days) * 86_400_000_000_000 + i128::from(i.nanoseconds);
    let year_month = |i: IntervalMonthDayNano| i.days == 0 && i.nanoseconds == 0;
    let day_time = |i: IntervalMonthDayNano| i.months == 0;
    if day_time(b) && span(b) == 0 {
        return Err(DataFusionError::External(Box::new(crate::codes::Coded("22012", "[DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL instead.".into()))));
    }
    if year_month(a) && year_month(b) {
        return Ok(i64::from(a.months) / i64::from(b.months));
    }
    if day_time(a) && day_time(b) {
        return i64::try_from(span(a) / span(b)).map_err(|_| DataFusionError::Execution("[ARITHMETIC_OVERFLOW] the interval div overflows a BIGINT".into()));
    }
    exec_err!("[DATATYPE_MISMATCH] div: a year-month interval and a day-time one don't divide")
}

/// A function of an interval, as its `Op` says. `date_part` takes the interval second and answers its field (`inner` answers
/// a date, as `spark_date_part` did); `abs` takes an interval or a number (`inner` takes a number, as it did); `sign` of a
/// number is its DOUBLE sign (`invoke_with_args`), and of an interval the sign of its span. `name` is Spark's name for it
/// (`spark_abs`), and `inner` the function it wraps, if any.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct IntervalAware {
    name: String,
    op: Op,
    inner: Option<Arc<ScalarUDF>>,
    signature: Signature,
}

impl IntervalAware {
    pub(super) fn new(name: &str, op: Op, inner: Option<Arc<ScalarUDF>>) -> Self {
        IntervalAware { name: name.to_string(), op, inner, signature: Signature::user_defined(Volatility::Immutable) }
    }

    /// The argument that may be the interval: `date_part`'s second, the first of the others.
    fn at(&self) -> usize {
        usize::from(self.op == Op::Field)
    }
}

/// Whether a field's name, a text literal, is SECOND(S): a DECIMAL(8,6) of any argument.
fn second(v: &ScalarValue) -> bool {
    matches!(v, ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) if Part::named(s).is_ok_and(|p| p == Part::Second))
}

impl ScalarUDFImpl for IntervalAware {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match (self.op, types) {
            (Op::Field, [text, t]) if matches!(t, DataType::Interval(_)) && matches!(text, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null) => Ok(vec![DataType::Utf8, INTERVAL]),
            (Op::Abs, [t]) if matches!(t, DataType::Interval(_)) => Ok(vec![INTERVAL]), // (any interval unit is read as a MonthDayNano)
            (Op::Sign, [_]) => Ok(types.to_vec()),
            _ => match &self.inner {
                Some(inner) => {
                    let fields = types.iter().map(|t| Arc::new(Field::new("", t.clone(), true))).collect::<Vec<FieldRef>>();
                    Ok(fields_with_udf(&fields, inner.as_ref())?.iter().map(|f| f.data_type().clone()).collect())
                }
                None => plan_err!("{} takes one interval or number: {}(x)", self.name, self.name),
            },
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match (self.op, types.first()) {
            (Op::Sign, _) => Ok(DataType::Float64),
            (Op::Abs, Some(t)) => Ok(t.clone()), // (an interval's or a number's own type)
            _ => internal_err!("{}: its return field is its type (return_field_from_args)", self.name),
        }
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        let interval = args.arg_fields.get(self.at()).is_some_and(|f| f.data_type() == &INTERVAL);
        match (self.op, interval) {
            (Op::Sign, _) => Ok(Arc::new(Field::new(&self.name, DataType::Float64, nullable))),
            (Op::Abs, true) => Ok(Arc::new(Field::new(&self.name, INTERVAL, nullable))),
            (Op::Field, true) => {
                // (the field's name is a literal, so the field's type is known: a SECOND is a DECIMAL(8,6), the rest INTs)
                let text = match args.scalar_arguments.first().copied().flatten() {
                    Some(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s))) => s.clone(),
                    _ => return plan_err!("date_part of an interval takes the field's name as a text literal: date_part('days', interval)"),
                };
                let dt = if Part::named(&text)? == Part::Second { DataType::Decimal128(8, 6) } else { DataType::Int32 };
                Ok(Arc::new(Field::new(&self.name, dt, nullable)))
            }
            // (a timestamp's SECOND too: `simplify` writes it as its seconds with their microseconds)
            (Op::Field, false) if args.scalar_arguments.first().copied().flatten().is_some_and(second) => Ok(Arc::new(Field::new(&self.name, DataType::Decimal128(8, 6), nullable))),
            _ => match &self.inner {
                Some(inner) => inner.return_field_from_args(args),
                None => internal_err!("{}: no return field for this argument", self.name),
            },
        }
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        // (an interval is kept as it is, for `invoke_with_args`; a number goes on as the function it wraps, if it has one)
        let interval = args.get(self.at()).is_some_and(|e| info.get_data_type(e).is_ok_and(|t| t == INTERVAL));
        if interval {
            return Ok(ExprSimplifyResult::Original(args));
        }
        // (a timestamp's or a time's SECOND is its seconds with their microseconds, a DECIMAL(8,6): DataFusion's microseconds
        // within the minute, over a million)
        if let (Op::Field, [Expr::Literal(part, _), date]) = (self.op, &args[..]) {
            if second(part) {
                let micros = datafusion::logical_expr::expr::ScalarFunction::new_udf(datafusion::functions::datetime::date_part(), vec![datafusion::logical_expr::lit("microsecond"), date.clone()]);
                let seconds = datafusion::logical_expr::cast(Expr::ScalarFunction(micros), DataType::Float64) / datafusion::logical_expr::lit(1_000_000.0_f64);
                return Ok(ExprSimplifyResult::Simplified(datafusion::logical_expr::cast(seconds, DataType::Decimal128(8, 6))));
            }
        }
        match &self.inner {
            Some(inner) => inner.simplify(args, info),
            None => Ok(ExprSimplifyResult::Original(args)),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let interval = args.arg_fields.get(self.at()).is_some_and(|f| f.data_type() == &INTERVAL);
        if !interval {
            return match (self.op, &self.inner) {
                (_, Some(inner)) => inner.invoke_with_args(args),
                (Op::Sign, None) => {
                    // (a number as a DOUBLE, as `CAST(x AS DOUBLE)` makes it; a zero's sign is 0, and NaN's is NaN)
                    let x = datafusion::arrow::compute::cast(&args.args[0].to_array(n)?, &DataType::Float64)?;
                    let out: Float64Array = x.as_primitive::<Float64Type>().unary(|v| if v == 0.0 { 0.0 } else { v.signum() });
                    Ok(ColumnarValue::Array(Arc::new(out)))
                }
                _ => internal_err!("{}: not a number or an interval it was given", self.name),
            };
        }
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<ArrayRef>>>()?;
        match self.op {
            Op::Field => {
                let part = Part::named(if n > 0 { arrays[0].as_string::<i32>().value(0) } else { "day" })?;
                let ivs = arrays[1].as_primitive::<IntervalMonthDayNanoType>();
                let out: ArrayRef = if part == Part::Second {
                    let seconds: Decimal128Array = ivs.iter().map(|i| i.map(|i| i128::from(part.of(i)))).collect();
                    Arc::new(seconds.with_precision_and_scale(8, 6)?)
                } else {
                    let ints: Int32Array = ivs.iter().map(|i| i.map(|i| part.of(i) as i32)).collect();
                    Arc::new(ints)
                };
                Ok(ColumnarValue::Array(out))
            }
            Op::Abs => {
                let mut out = Vec::with_capacity(n);
                for i in arrays[0].as_primitive::<IntervalMonthDayNanoType>().iter() {
                    out.push(match i {
                        Some(i) => Some(abs(i).ok_or_else(|| DataFusionError::Execution("[ARITHMETIC_OVERFLOW] an interval's abs overflows".into()))?),
                        None => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(IntervalMonthDayNanoArray::from(out))))
            }
            Op::Sign => {
                let out: Float64Array = arrays[0].as_primitive::<IntervalMonthDayNanoType>().iter().map(|i| i.map(sign)).collect();
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
        }
    }
}

/// Spark's `div` of two intervals, as `spark_interval_div` (`divide`): a BIGINT, NULL where either interval is NULL. The turn
/// writes `a DIV b` as this where an operand is an interval literal; numbers keep `pondra_truncate`'s quotient.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct IntervalDiv {
    signature: Signature,
}

impl IntervalDiv {
    pub(super) fn new() -> Self {
        IntervalDiv { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for IntervalDiv {
    fn name(&self) -> &str {
        "spark_interval_div"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [a, b] if [a, b].iter().all(|t| matches!(**t, DataType::Interval(_) | DataType::Null)) => Ok(vec![INTERVAL, INTERVAL]),
            _ => plan_err!("div of intervals takes two intervals, not {}", types.iter().map(|t| t.to_string()).collect::<Vec<_>>().join(", ")),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<ArrayRef>>>()?;
        let (a, b) = (arrays[0].as_primitive::<IntervalMonthDayNanoType>(), arrays[1].as_primitive::<IntervalMonthDayNanoType>());
        let mut out = Vec::with_capacity(n);
        for r in 0..n {
            out.push(if a.is_null(r) || b.is_null(r) { None } else { Some(divide(a.value(r), b.value(r))?) });
        }
        Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
    }
}

/// Spark's percentile and median of an interval column, where DataFusion's `percentile_cont` and `median` take numbers
/// only: `Percentile` wraps DataFusion's as `spark_percentile_cont` and `spark_median` (the Spark door's names for them,
/// `functions::names`; Pondra's own answer intervals as Postgres does, `quantiles::Continuous`) and answers an interval column
/// with `Gathered`, the rest as DataFusion does (its grouped accumulators and its simplification at 0 and 1 too). A column of
/// month-only intervals (YEAR TO MONTH) interpolates their months, toward zero; one of day-time intervals (DAY TO SECOND) its
/// span in microseconds. A column mixing the two kinds is refused by name.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct Percentile {
    name: String,
    inner: AggregateUDF,
    signature: Signature,
}

impl Percentile {
    /// DataFusion's `percentile_cont` or `median` (`inner`) as `spark_` and its name, with its interval values answered here.
    pub(super) fn udaf(inner: AggregateUDF) -> AggregateUDF {
        AggregateUDF::new_from_impl(Percentile { name: format!("spark_{}", inner.name()), inner, signature: Signature::user_defined(Volatility::Immutable) })
    }
}

/// Whether a type is an interval (Arrow's MonthDayNano, Pondra's one).
pub(super) fn is_interval(t: &DataType) -> bool {
    *t == INTERVAL
}

/// What an interval column's `Gathered` answers for a percentile of it: `percentile_cont`'s with two arguments, `median`'s
/// with one; DISTINCT's values once each, and `ORDER BY … DESC`'s percentile from the other end (as DataFusion's is).
fn gathered(args: &AccumulatorArgs) -> Gathered {
    let mut g = Gathered::new(if args.expr_fields.len() == 1 { Of::Median } else { Of::Percentile });
    g.distinct = args.is_distinct;
    g.descending = args.order_bys.first().is_some_and(|s| s.options.descending);
    g
}

impl AggregateUDFImpl for Percentile {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types.first() {
            Some(t) if is_interval(t) => Ok(std::iter::once(INTERVAL).chain(types[1..].iter().map(|_| DataType::Float64)).collect()),
            _ => {
                let fields = types.iter().map(|t| Arc::new(Field::new("", t.clone(), true))).collect::<Vec<FieldRef>>();
                Ok(fields_with_udf(&fields, &self.inner)?.iter().map(|f| f.data_type().clone()).collect())
            }
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types.first() {
            Some(t) if is_interval(t) => Ok(INTERVAL),
            _ => self.inner.inner().return_type(types),
        }
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        match args.expr_fields.first().is_some_and(|f| is_interval(f.data_type())) {
            true => Ok(Box::new(gathered(&args))),
            false if self.inner.name() == "percentile_cont" => exact(self.inner.inner().accumulator(args.clone())?, &args),
            false => self.inner.inner().accumulator(args),
        }
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        match args.input_fields.first().is_some_and(|f| is_interval(f.data_type())) {
            true => Ok(gathered_fields(args.name, if args.input_fields.len() == 1 { Of::Median } else { Of::Percentile })),
            false => self.inner.inner().state_fields(args),
        }
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.expr_fields.first().is_some_and(|f| is_interval(f.data_type())) && self.inner.inner().groups_accumulator_supported(args)
    }
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        if self.inner.name() != "percentile_cont" {
            return self.inner.inner().create_groups_accumulator(args);
        }
        let inner = self.inner.inner().create_groups_accumulator(args.clone())?;
        exact_groups(inner, &args)
    }
    fn simplify(&self) -> Option<AggregateFunctionSimplification> {
        // (DataFusion's turns a percentile at 0 or 1 into min or max: kept for numbers, not for intervals, whose min would
        // answer a column of both kinds that `Gathered` refuses)
        let inner = self.inner.inner().simplify()?;
        Some(Box::new(move |f: AggregateFunction, info: &SimplifyContext| match f.params.args.first().map(|x| info.get_data_type(x)).transpose()? {
            Some(t) if is_interval(&t) => Ok(Expr::AggregateFunction(f)),
            _ => inner(f, info),
        }))
    }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.inner().order_sensitivity()
    }
    fn supports_within_group_clause(&self) -> bool {
        self.inner.inner().supports_within_group_clause()
    }
    fn reverse_expr(&self) -> ReversedUDAF {
        self.inner.inner().reverse_expr()
    }
}

/// What `Gathered` answers: the percentile of its values at `p` (`percentile_cont`'s, or 0.5 for `median`). `try_avg`'s mean
/// keeps running sums instead (`IntervalMean`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Of {
    Percentile,
    Median,
}

/// An interval column's values, kept whole (as a list of intervals in the state, and `p` for a percentile), answered as `Of`
/// says: a percentile interpolated between the two values nearest, a mean summed part by part.
#[derive(Debug)]
pub(super) struct Gathered {
    of: Of,
    p: Option<f64>,
    distinct: bool,
    descending: bool,
    values: Vec<IntervalMonthDayNano>,
}

impl Gathered {
    pub(super) fn new(of: Of) -> Self {
        Gathered { of, p: (of == Of::Median).then_some(0.5), distinct: false, descending: false, values: vec![] }
    }

    /// Whether the values are day-time intervals (else year-month ones, months alone): a calendar interval among them, or
    /// values of both kinds, are refused by name (`what` they'd be: "a percentile", "an average").
    fn day_time(&self, what: &str) -> Result<bool> {
        let (mut months, mut day_time) = (false, false);
        for i in &self.values {
            match (i.months != 0, i.days != 0 || i.nanoseconds != 0) {
                (true, false) => months = true,
                (false, true) => day_time = true,
                (true, true) => return exec_err!("[NOT_SUPPORTED] {what} of a calendar interval (months with days or time) isn't matched: give the column year-month or day-time intervals"),
                (false, false) => {}
            }
        }
        if months && day_time {
            return exec_err!("[NOT_SUPPORTED] {what} of a column mixing year-month and day-time intervals isn't matched: give the column one kind");
        }
        Ok(day_time)
    }

    /// The percentile: NULL where there are no values or no p. Months, or a day-time span in microseconds, interpolated
    /// toward zero, as Spark's are.
    fn percentile(&mut self) -> Result<ScalarValue> {
        let Some(p) = self.p.filter(|_| !self.values.is_empty()) else { return Ok(ScalarValue::IntervalMonthDayNano(None)) };
        if !(0.0..=1.0).contains(&p) {
            return exec_err!("[INVALID_PERCENTILE_VALUE] the percentile must be between 0.0 and 1.0, not {p}");
        }
        let p = if self.descending { 1.0 - p } else { p };
        let day_time = self.day_time("a percentile")?;
        let key = |i: &IntervalMonthDayNano| if day_time { micros(i) } else { i128::from(i.months) };
        self.values.sort_by_key(|i| key(i));
        if self.distinct {
            self.values.dedup_by_key(|i| key(i));
        }
        let pos = p * (self.values.len() - 1) as f64;
        let (lo, hi) = (key(&self.values[pos.floor() as usize]) as f64, key(&self.values[pos.ceil() as usize]) as f64);
        Ok(ScalarValue::IntervalMonthDayNano(Some(made(day_time, (lo + (pos - pos.floor()) * (hi - lo)).trunc() as i128))))
    }
}

/// An interval's day-time span in microseconds (its days and nanoseconds; its months are left out).
fn micros(i: &IntervalMonthDayNano) -> i128 {
    (i128::from(i.days) * 86_400_000_000_000 + i128::from(i.nanoseconds)) / 1000
}

/// An interval of `v` months, or of `v` microseconds as days and nanoseconds (a span too long for nanoseconds alone).
fn made(day_time: bool, v: i128) -> IntervalMonthDayNano {
    const DAY: i128 = 86_400_000_000;
    match day_time {
        true => IntervalMonthDayNano::new(0, (v / DAY) as i32, ((v % DAY) * 1000) as i64),
        false => IntervalMonthDayNano::new(v as i32, 0, 0),
    }
}

/// `try_avg` of an interval column (12-09 audit M9): its running sums, not its values, so it holds four numbers whatever the
/// rows, as Spark's does: the months' sum, the day-time spans' sum in microseconds, the count, and the kinds seen
/// (`YEAR_MONTH`, `DAY_TIME`, `CALENDAR`: a calendar interval, or values of both kinds, are refused at the end, as
/// `Gathered::day_time` refuses them). The mean is the sum divided by the count, rounded half away from zero (Spark's
/// `DivideYMInterval`, `DivideDTInterval`); NULL where the sum passes INT months or BIGINT microseconds (`try_avg`'s overflow).
#[derive(Debug, Default)]
pub(super) struct IntervalMean {
    months: i128,
    micros: i128,
    count: i64,
    kinds: i32,
}

const YEAR_MONTH: i32 = 1;
const DAY_TIME: i32 = 2;
const CALENDAR: i32 = 4;

impl IntervalMean {
    fn add(&mut self, i: &IntervalMonthDayNano) {
        self.kinds |= match (i.months != 0, i.days != 0 || i.nanoseconds != 0) {
            (true, false) => YEAR_MONTH,
            (false, true) => DAY_TIME,
            (true, true) => CALENDAR,
            (false, false) => 0,
        };
        self.months += i128::from(i.months);
        self.micros += micros(i);
        self.count += 1;
    }
}

/// The state fields of `IntervalMean`: the two sums, the count and the kinds seen.
pub(super) fn mean_fields(name: &str) -> Vec<FieldRef> {
    vec![
        Field::new(format_state_name(name, "months"), DataType::Decimal128(38, 0), true).into(),
        Field::new(format_state_name(name, "micros"), DataType::Decimal128(38, 0), true).into(),
        Field::new(format_state_name(name, "count"), DataType::Int64, true).into(),
        Field::new(format_state_name(name, "kinds"), DataType::Int32, true).into(),
    ]
}

impl Accumulator for IntervalMean {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        values[0].as_primitive::<IntervalMonthDayNanoType>().iter().flatten().for_each(|i| self.add(&i));
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (months, micros) = (states[0].as_primitive::<datafusion::arrow::datatypes::Decimal128Type>(), states[1].as_primitive::<datafusion::arrow::datatypes::Decimal128Type>());
        let (count, kinds) = (states[2].as_primitive::<datafusion::arrow::datatypes::Int64Type>(), states[3].as_primitive::<datafusion::arrow::datatypes::Int32Type>());
        for r in 0..states[0].len() {
            self.months += if months.is_valid(r) { months.value(r) } else { 0 };
            self.micros += if micros.is_valid(r) { micros.value(r) } else { 0 };
            self.count += if count.is_valid(r) { count.value(r) } else { 0 };
            self.kinds |= if kinds.is_valid(r) { kinds.value(r) } else { 0 };
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Decimal128(Some(self.months), 38, 0),
            ScalarValue::Decimal128(Some(self.micros), 38, 0),
            ScalarValue::Int64(Some(self.count)),
            ScalarValue::Int32(Some(self.kinds)),
        ])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.count == 0 {
            return Ok(ScalarValue::IntervalMonthDayNano(None));
        }
        if self.kinds & CALENDAR != 0 {
            return exec_err!("[NOT_SUPPORTED] an average of a calendar interval (months with days or time) isn't matched: give the column year-month or day-time intervals");
        }
        if self.kinds == YEAR_MONTH | DAY_TIME {
            return exec_err!("[NOT_SUPPORTED] an average of a column mixing year-month and day-time intervals isn't matched: give the column one kind");
        }
        let day_time = self.kinds & DAY_TIME != 0;
        let sum = match day_time {
            true => i64::try_from(self.micros).ok().map(i128::from),
            false => i32::try_from(self.months).ok().map(i128::from),
        };
        let n = i128::from(self.count);
        Ok(ScalarValue::IntervalMonthDayNano(sum.map(|s| {
            let (q, r) = (s / n, s % n);
            made(day_time, if 2 * r.abs() >= n { q + s.signum() } else { q })
        })))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

/// The state fields of `Gathered`: the values, and for a percentile its `p`.
pub(super) fn gathered_fields(name: &str, of: Of) -> Vec<FieldRef> {
    let mut fields: Vec<FieldRef> = vec![Field::new(format_state_name(name, "values"), DataType::List(Arc::new(Field::new("item", INTERVAL, true))), true).into()];
    if of == Of::Percentile {
        fields.push(Field::new(format_state_name(name, "p"), DataType::Float64, true).into());
    }
    fields
}

impl Accumulator for Gathered {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if self.of == Of::Percentile && self.p.is_none() {
            let p = cast(&values[1], &DataType::Float64)?;
            self.p = p.as_primitive::<Float64Type>().iter().flatten().next();
        }
        self.values.extend(values[0].as_primitive::<IntervalMonthDayNanoType>().iter().flatten());
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for list in states[0].as_list::<i32>().iter().flatten() {
            self.values.extend(list.as_primitive::<IntervalMonthDayNanoType>().iter().flatten());
        }
        if self.of == Of::Percentile {
            self.p = self.p.or(states[1].as_primitive::<Float64Type>().iter().flatten().next());
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let items: Vec<ScalarValue> = self.values.iter().map(|i| ScalarValue::IntervalMonthDayNano(Some(*i))).collect();
        let mut out = vec![ScalarValue::List(ScalarValue::new_list_nullable(&items, &INTERVAL))];
        if self.of == Of::Percentile {
            out.push(ScalarValue::Float64(self.p));
        }
        Ok(out)
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.percentile()
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.values.len() * std::mem::size_of::<IntervalMonthDayNano>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    /// A query's first value as text (`NULL` where it is), or its error.
    async fn text_of(ctx: &SessionContext, sql: &str) -> datafusion::common::Result<String> {
        use datafusion::arrow::array::Array;
        let batches = ctx.sql(sql).await?.collect().await?;
        let c = batches[0].column(0);
        Ok(if c.is_null(0) { "NULL".into() } else { datafusion::arrow::util::display::array_value_to_string(c, 0)? })
    }

    /// A Spark SQL query's first value as its Spark text (`CAST(… AS STRING)` in the query): the interval answers as Spark writes them.
    async fn spark_text(ctx: &SessionContext, spark: &str) -> datafusion::common::Result<String> {
        let mut stmts = crate::sparksql::statements(spark).unwrap();
        super::super::rules::written(&mut stmts).unwrap(); // (the front's pass that writes Spark's rules out: `percentile`)
        text_of(ctx, &stmts.iter().map(|s| s.to_string()).collect::<String>()).await
    }

    /// Spark's median, percentile and percentile_cont of intervals interpolate a year-month column's months toward zero and a
    /// day-time one's microseconds; try_avg of them sums each part and is NULL where a sum passes its INT. A column of both
    /// kinds is refused by name, and numbers keep DataFusion's answers.
    #[tokio::test]
    async fn a_percentile_or_mean_of_intervals_is_spark_s() {
        let ctx = super::super::functions::add(SessionContext::new());
        for (spark, want) in [
            ("SELECT CAST(median(col) AS STRING) AS s FROM VALUES (INTERVAL '0' MONTH), (INTERVAL '10' MONTH) AS tab(col)", "INTERVAL '0-5' YEAR TO MONTH"),
            ("SELECT CAST(percentile(col, 0.5) AS STRING) AS s FROM VALUES (INTERVAL '0' MONTH), (INTERVAL '10' MONTH) AS tab(col)", "INTERVAL '0-5' YEAR TO MONTH"),
            ("SELECT CAST(percentile_cont(0.25) WITHIN GROUP (ORDER BY col) AS STRING) AS s FROM VALUES (INTERVAL '0' MONTH), (INTERVAL '10' MONTH) AS tab(col)", "INTERVAL '0-2' YEAR TO MONTH"),
            ("SELECT CAST(percentile(col, 0.5) AS STRING) AS s FROM VALUES (INTERVAL '0' SECOND), (INTERVAL '10' SECOND) AS tab(col)", "INTERVAL '0 00:00:05' DAY TO SECOND"),
            ("SELECT CAST(percentile(col, array(0.2, 0.5)) AS STRING) AS s FROM VALUES (INTERVAL '0' SECOND), (INTERVAL '10' SECOND) AS tab(col)", "[INTERVAL '0 00:00:02' DAY TO SECOND, INTERVAL '0 00:00:05' DAY TO SECOND]"),
            ("SELECT CAST(try_avg(col) AS STRING) AS s FROM VALUES (interval '2147483647 months'), (interval '1 months') AS tab(col)", "NULL"),
            ("SELECT CAST(try_avg(col) AS STRING) AS s FROM VALUES (interval '1 months'), (interval '3 months') AS tab(col)", "INTERVAL '0-2' YEAR TO MONTH"),
        ] {
            assert_eq!(spark_text(&ctx, spark).await.unwrap(), want, "{spark}");
        }
        let mixed = spark_text(&ctx, "SELECT median(col) AS s FROM VALUES (INTERVAL '1' MONTH), (INTERVAL '1' SECOND) AS tab(col)").await.unwrap_err().to_string();
        assert!(mixed.contains("mixing year-month and day-time intervals"), "{mixed}");
        // (DESC takes the percentile from the other end, DISTINCT each value once; an average rounds half away from zero, a
        // day-time one by its span: a day and none are 12 hours)
        for (spark, want) in [
            ("SELECT CAST(percentile_cont(0.25) WITHIN GROUP (ORDER BY col DESC) AS STRING) AS s FROM VALUES (INTERVAL '0' MONTH), (INTERVAL '10' MONTH) AS tab(col)", "INTERVAL '0-7' YEAR TO MONTH"),
            ("SELECT CAST(median(DISTINCT col) AS STRING) AS s FROM VALUES (INTERVAL '0' MONTH), (INTERVAL '0' MONTH), (INTERVAL '10' MONTH) AS tab(col)", "INTERVAL '0-5' YEAR TO MONTH"),
            ("SELECT CAST(try_avg(col) AS STRING) AS s FROM VALUES (interval '1 months'), (interval '2 months') AS tab(col)", "INTERVAL '0-2' YEAR TO MONTH"),
            ("SELECT CAST(try_avg(col) AS STRING) AS s FROM VALUES (interval '-1 months'), (interval '-2 months') AS tab(col)", "INTERVAL '-0-2' YEAR TO MONTH"),
            ("SELECT CAST(try_avg(col) AS STRING) AS s FROM VALUES (INTERVAL '1' DAY), (INTERVAL '0' DAY) AS tab(col)", "INTERVAL '0 12:00:00' DAY TO SECOND"),
        ] {
            assert_eq!(spark_text(&ctx, spark).await.unwrap(), want, "{spark}");
        }
        // (numbers are DataFusion's, through Spark's names and grouped too; Pondra's own `median` and `percentile_cont` answer
        // numbers as DataFusion does, and are named as it names them: `quantiles::Continuous`)
        assert_eq!(text_of(&ctx, "SELECT spark_median(col) FROM VALUES (1.0), (2.0), (4.0) AS tab(col)").await.unwrap(), "2.0");
        assert_eq!(text_of(&ctx, "SELECT spark_percentile_cont(0.5) WITHIN GROUP (ORDER BY col) FROM VALUES (0.0), (10.0) AS tab(col)").await.unwrap(), "5.0");
        assert_eq!(text_of(&ctx, "SELECT spark_percentile_cont(1.0) WITHIN GROUP (ORDER BY col) FROM VALUES (0.0), (10.0) AS tab(col)").await.unwrap(), "10.0");
        assert_eq!(text_of(&ctx, "SELECT max(m) FROM (SELECT g, spark_median(col) AS m FROM VALUES (1, 1.0), (1, 3.0), (2, 7.0) AS tab(g, col) GROUP BY g)").await.unwrap(), "7.0");
        for name in ["median", "percentile_cont"] {
            assert_eq!(ctx.state().aggregate_functions().get(name).unwrap().name(), name, "{name}");
        }
    }

    /// try_avg of intervals keeps running sums whatever the rows (12-09 audit M9): its state is four numbers after 100,000
    /// values, two states merged give what one accumulator of all the values gives, and a mixed column is still refused.
    #[test]
    fn an_interval_average_holds_sums_not_values() {
        use datafusion::arrow::array::IntervalMonthDayNanoArray;
        let day = |d: i32| IntervalMonthDayNano::new(0, d, 0);
        let (mut a, mut b, mut whole) = (IntervalMean::default(), IntervalMean::default(), IntervalMean::default());
        let firsts: ArrayRef = Arc::new(IntervalMonthDayNanoArray::from((0..100_000).map(|i| Some(day(i % 3))).collect::<Vec<_>>()));
        let seconds: ArrayRef = Arc::new(IntervalMonthDayNanoArray::from(vec![Some(day(5)), None, Some(day(1))]));
        a.update_batch(&[firsts.clone()]).unwrap();
        b.update_batch(&[seconds.clone()]).unwrap();
        whole.update_batch(&[firsts]).unwrap();
        whole.update_batch(&[seconds]).unwrap();
        assert_eq!(a.size(), std::mem::size_of::<IntervalMean>(), "(no value kept)");
        let states: Vec<ArrayRef> = b.state().unwrap().into_iter().map(|v| v.to_array().unwrap()).collect();
        a.merge_batch(&states).unwrap();
        assert_eq!(a.evaluate().unwrap(), whole.evaluate().unwrap());
        let mut mixed = IntervalMean::default();
        mixed.update_batch(&[Arc::new(IntervalMonthDayNanoArray::from(vec![Some(IntervalMonthDayNano::new(1, 0, 0)), Some(day(1))])) as ArrayRef]).unwrap();
        assert!(mixed.evaluate().unwrap_err().to_string().contains("mixing year-month and day-time"));
    }

    /// Spark's fields of an interval, by `date_part`, `datepart` and `extract`'s name (`spark_date_part`): the examples'
    /// values, a negative interval's fields negative (each toward zero), and a name that is no field refused by name.
    #[tokio::test]
    async fn a_field_of_an_interval_is_spark_s() {
        let ctx = super::super::functions::add(SessionContext::new());
        for (sql, want) in [
            ("spark_date_part('days', INTERVAL '5 days 3 hours 7 minutes')", "5"),
            ("spark_date_part('seconds', INTERVAL '5 hours 30 seconds 1 milliseconds 1 microseconds')", "30.001001"),
            ("spark_date_part('MONTH', INTERVAL '2021 years 11 months')", "11"),
            ("spark_date_part('MINUTE', INTERVAL '123 days 23 hours 55 minutes 59.002001 seconds')", "55"),
            ("spark_date_part('year', INTERVAL '-1 years -1 months')", "-1"),
            ("spark_date_part('month', INTERVAL '-1 years -1 months')", "-1"),
            ("spark_date_part('hours', INTERVAL '-5 days -3 hours')", "-3"),
            ("spark_date_part('days', INTERVAL '-5 days -3 hours')", "-5"),
        ] {
            assert_eq!(text_of(&ctx, &format!("SELECT {sql}")).await.unwrap(), want, "{sql}");
        }
        let refused = text_of(&ctx, "SELECT spark_date_part('week', INTERVAL '1 days')").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(refused.contains("year(s), month(s), day(s), hour(s), minute(s) or second(s), not week"), "{refused}");
    }

    /// `abs` of an interval drops each part's sign (13 months here), `sign` is -1.0, 0.0 or 1.0 of a span (by its months,
    /// else its days, else its nanoseconds), and a number's `sign` is what `signum(CAST(x AS DOUBLE))` gives.
    #[tokio::test]
    async fn abs_and_sign_of_an_interval_are_spark_s() {
        let ctx = super::super::functions::add(SessionContext::new());
        for sql in [
            "spark_abs(INTERVAL '-1 years -1 months') = INTERVAL '13 months'",
            "spark_abs(INTERVAL '1 years 1 months') = INTERVAL '13 months'",
            "spark_sign(INTERVAL '-100 years') = -1.0",
            "spark_sign(INTERVAL '2 days -5 hours') = 1.0",
            "spark_sign(INTERVAL '1 months -5 days') = 1.0",
            "spark_sign(INTERVAL '0 days') = 0.0",
        ] {
            assert_eq!(text_of(&ctx, &format!("SELECT {sql}")).await.unwrap(), "true", "{sql}");
        }
        assert_eq!(text_of(&ctx, "SELECT spark_sign(-3)").await.unwrap(), "-1.0");
        assert_eq!(text_of(&ctx, "SELECT spark_sign(0)").await.unwrap(), "0.0");
        assert_eq!(text_of(&ctx, "SELECT spark_abs(-3)").await.unwrap(), "3");
    }

    /// A timestamp's SECONDS are its seconds with their microseconds, a DECIMAL(8,6) (`1.000001`, Spark's answer); its other
    /// fields stay whole.
    #[tokio::test]
    async fn a_timestamp_s_seconds_have_their_microseconds() {
        let ctx = super::super::functions::add(SessionContext::new());
        assert_eq!(text_of(&ctx, "SELECT spark_date_part('SECONDS', TIMESTAMP '2019-10-01 00:00:01.000001')").await.unwrap(), "1.000001");
        assert_eq!(text_of(&ctx, "SELECT spark_date_part('second', TIMESTAMP '2019-10-01 00:01:59.5')").await.unwrap(), "59.500000");
        assert_eq!(text_of(&ctx, "SELECT spark_date_part('MINUTE', TIMESTAMP '2019-10-01 00:01:59.5')").await.unwrap(), "1");
    }

    /// `div` of intervals (Spark's): two year-month ones divide their months, two day-time ones their spans, toward zero; a
    /// zero divisor raises 22012, and a year-month and a day-time interval do not divide.
    #[tokio::test]
    async fn div_of_intervals_is_spark_s() {
        let ctx = super::super::functions::add(SessionContext::new());
        assert_eq!(text_of(&ctx, "SELECT spark_interval_div(INTERVAL '1 years 1 months', INTERVAL '-1 months')").await.unwrap(), "-13");
        assert_eq!(text_of(&ctx, "SELECT spark_interval_div(INTERVAL '1 days', INTERVAL '2 hours')").await.unwrap(), "12");
        assert_eq!(text_of(&ctx, "SELECT spark_interval_div(INTERVAL '-1 days', INTERVAL '5 hours')").await.unwrap(), "-4");
        let zero = text_of(&ctx, "SELECT spark_interval_div(INTERVAL '1 months', INTERVAL '0 months')").await.err().map(|e| anyhow::anyhow!(e));
        let zero = zero.unwrap_or_else(|| anyhow::anyhow!("no error"));
        assert!(zero.to_string().contains("[DIVIDE_BY_ZERO]"), "{zero}");
        assert_eq!(crate::codes::of(&zero), "22012");
        let mixed = text_of(&ctx, "SELECT spark_interval_div(INTERVAL '1 months', INTERVAL '1 days')").await.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(mixed.contains("don't divide"), "{mixed}");
    }
}
