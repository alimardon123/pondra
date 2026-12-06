//! Postgres's interval arithmetic (round 31): `n * INTERVAL '37 seconds'`, `INTERVAL '1 month' *
//! 2.5`, `INTERVAL '1 day' / 3`, which DataFusion refuses. An interval scaled as Postgres scales one
//! (`interval_mul`): what a fraction of a month leaves goes to days (30 a month), what a fraction of
//! a day leaves goes to time (24 hours a day). One that no interval holds is refused (22008), as
//! Postgres and DuckDB refuse it: it was the largest interval, silently. And `DATE '…' + INTERVAL '1 hour'`: a TIMESTAMP, as
//! Postgres and DuckDB answer it, where DataFusion kept a DATE and dropped the hour (`on_a_date`).
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, IntervalMonthDayNanoArray};
use datafusion::arrow::datatypes::{DataType, IntervalMonthDayNano, IntervalUnit};
use datafusion::arrow::datatypes::TimeUnit;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{cast, lit, ColumnarValue, Expr, ExprSchemable, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::sql::sqlparser::ast::BinaryOperator;
use std::sync::{Arc, LazyLock};

pub fn planner() -> Arc<dyn ExprPlanner> { Arc::new(Arithmetic) }

#[derive(Debug)]
struct Arithmetic;

impl ExprPlanner for Arithmetic {
    fn plan_binary_op(&self, e: RawBinaryExpr, schema: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        let interval = |x: &Expr| x.get_type(schema).is_ok_and(|t| matches!(t, DataType::Interval(_)));
        let number = |x: &Expr| x.get_type(schema).is_ok_and(|t| t.is_numeric());
        let e = on_a_date(e, schema, &interval);
        let (i, n, divide) = match e.op {
            BinaryOperator::Multiply if interval(&e.left) && number(&e.right) => (&e.left, &e.right, false),
            BinaryOperator::Multiply if number(&e.left) && interval(&e.right) => (&e.right, &e.left, false),
            BinaryOperator::Divide if interval(&e.left) && number(&e.right) => (&e.left, &e.right, true),
            _ => return Ok(PlannerResult::Original(e)),
        };
        let factor = cast(n.clone(), DataType::Float64);
        let factor = if divide { lit(1.0) / factor } else { factor };
        let i = cast(i.clone(), DataType::Interval(IntervalUnit::MonthDayNano));
        Ok(PlannerResult::Planned(Expr::ScalarFunction(ScalarFunction::new_udf(SCALE.clone(), vec![i, factor]))))
    }
}

/// A DATE plus or minus an interval that names hours, minutes or seconds (a literal of one, scaled or not: `INTERVAL '1
/// hour'`, `n * INTERVAL '30 minutes'`), with the date read as a TIMESTAMP at its midnight, as Postgres and DuckDB read it:
/// DataFusion kept a DATE and dropped the time (`DATE '2026-01-01' + INTERVAL '25 hours'` was 2026-01-02). A DATE plus
/// days or months stays a DATE, as before; so does one plus an interval whose time can't be seen as it is planned (a
/// column of intervals, `INTERVAL '1 day' / 3`).
fn on_a_date(mut e: RawBinaryExpr, schema: &DFSchema, interval: &dyn Fn(&Expr) -> bool) -> RawBinaryExpr {
    let date = |x: &Expr| x.get_type(schema).is_ok_and(|t| matches!(t, DataType::Date32 | DataType::Date64));
    let time = |x: &Expr| {
        interval(x)
            && x.exists(|y| Ok(match y {
                Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(v)), _) => v.nanoseconds != 0,
                Expr::Literal(ScalarValue::IntervalDayTime(Some(v)), _) => v.milliseconds != 0,
                _ => false,
            }))
            .unwrap_or(false)
    };
    let at_midnight = |x: Expr| cast(x, DataType::Timestamp(TimeUnit::Microsecond, None)); // (microseconds, as DuckDB keeps them: every DATE has one, where nanoseconds end in 2262)
    match e.op {
        BinaryOperator::Plus | BinaryOperator::Minus if date(&e.left) && time(&e.right) => e.left = at_midnight(e.left),
        BinaryOperator::Plus if time(&e.left) && date(&e.right) => e.right = at_midnight(e.right),
        _ => {}
    }
    e
}

static SCALE: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(Scale(Signature::exact(vec![DataType::Interval(IntervalUnit::MonthDayNano), DataType::Float64], Volatility::Immutable)))));

/// `interval_mul(interval, factor)`, as Postgres has it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Scale(Signature);

impl ScalarUDFImpl for Scale {
    fn name(&self) -> &str { "interval_mul" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Interval(IntervalUnit::MonthDayNano)) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let (i, f): (&IntervalMonthDayNanoArray, &Float64Array) = (arrays[0].as_primitive(), arrays[1].as_primitive());
        let out: IntervalMonthDayNanoArray = (0..n.max(i.len())).map(|r| (!i.is_null(r) && !f.is_null(r)).then(|| scale(i.value(r), f.value(r))).transpose()).collect::<Result<_>>()?;
        Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
    }
}

/// Postgres's `interval_mul`: months, then what a fraction of a month leaves as days (30 a month),
/// then what a fraction of a day leaves as time (24 hours a day), in nanoseconds here. A part past what
/// its field holds (or a factor that isn't a number) is refused: `as` would have kept the largest one.
fn scale(i: IntervalMonthDayNano, f: f64) -> Result<IntervalMonthDayNano> {
    const DAY_NS: f64 = 86_400e9;
    let months = i.months as f64 * f;
    let month_days = (months - months.trunc()) * 30.0;
    let days = i.days as f64 * f;
    let rest = (days - days.trunc() + month_days - month_days.trunc()) * DAY_NS;
    let held = |x: f64, past: f64| (x.is_finite() && x.abs() < past).then_some(x);
    match (held(months.trunc(), 2f64.powi(31)), held(days.trunc() + month_days.trunc(), 2f64.powi(31)), held((i.nanoseconds as f64 * f + rest).round(), 2f64.powi(63))) {
        (Some(m), Some(d), Some(ns)) => Ok(IntervalMonthDayNano::new(m as i32, d as i32, ns as i64)),
        _ => Err(crate::codes::for_datafusion(crate::codes::coded("22008", "interval out of range"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scales_as_postgres() {
        let i = |m, d, s: i64| IntervalMonthDayNano::new(m, d, s * 1_000_000_000);
        let scale = |i, f| scale(i, f).unwrap();
        assert_eq!(scale(i(0, 0, 37), 3.0), i(0, 0, 111)); // 3 * '37 seconds'
        assert_eq!(scale(i(1, 0, 0), 2.5), i(2, 15, 0)); // '1 month' * 2.5 = '2 mons 15 days'
        assert_eq!(scale(i(0, 1, 0), 1.0 / 3.0), i(0, 0, 28_800)); // '1 day' / 3 = '08:00:00'
        assert_eq!(scale(i(1, 1, 0), -1.0), i(-1, -1, 0));
    }

    /// An interval no field holds is refused (Postgres's and DuckDB's "interval out of range"), not kept as the largest one.
    #[test]
    fn an_interval_past_its_fields_is_refused() {
        let i = |m, d, s: i64| IntervalMonthDayNano::new(m, d, s * 1_000_000_000);
        for (x, f) in [(i(0, 0, 3600), 3e6), (i(12, 0, 0), 2e8), (i(0, 1, 0), 3e9), (i(0, 1, 0), f64::NAN), (i(1, 0, 0), f64::INFINITY)] {
            assert!(scale(x, f).unwrap_err().to_string().contains("interval out of range"), "{x:?} * {f}");
        }
        assert_eq!(scale(i(0, 0, 3600), 2e6).unwrap(), i(0, 0, 7_200_000_000)); // 2,000,000 hours: 228 years, held
    }
}
