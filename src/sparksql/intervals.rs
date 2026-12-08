//! Spark's functions of an interval, which take one as well as what they took before: `date_part` (and `datepart` and
//! `extract`) of its field, `abs` and `sign`, as `spark_date_part`, `spark_abs` and `spark_sign`, and `div` of two intervals,
//! as `spark_interval_div` (Pondra's own SQL keeps the names free; Spark SQL's are these, through `Spark::names` and the
//! turn). An interval is Arrow's MonthDayNano: its months, days and nanoseconds. Spark's YEAR TO MONTH intervals are its
//! months, its DAY TO SECOND ones its days and nanoseconds, and a calendar interval has all three.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, Float64Array, Int32Array, Int64Array, IntervalMonthDayNanoArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit};
use datafusion::common::{exec_err, internal_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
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

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;

    /// A query's first value as text (`NULL` where it is), or its error.
    async fn text_of(ctx: &SessionContext, sql: &str) -> datafusion::common::Result<String> {
        use datafusion::arrow::array::Array;
        let batches = ctx.sql(sql).await?.collect().await?;
        let c = batches[0].column(0);
        Ok(if c.is_null(0) { "NULL".into() } else { datafusion::arrow::util::display::array_value_to_string(c, 0)? })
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
