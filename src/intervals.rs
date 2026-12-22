//! Postgres's interval arithmetic (round 31): `n * INTERVAL '37 seconds'`, `INTERVAL '1 month' *
//! 2.5`, `INTERVAL '1 day' / 3`, which DataFusion refuses. An interval scaled as Postgres scales one
//! (`interval_mul`): what a fraction of a month leaves goes to days (30 a month), what a fraction of
//! a day leaves goes to time (24 hours a day). One that no interval holds is refused (22008), as
//! Postgres and DuckDB refuse it: it was the largest interval, silently. And `DATE '…' + INTERVAL '1 hour'`, `d + i`: a
//! TIMESTAMP, as Postgres and DuckDB answer it, where DataFusion kept a DATE and dropped the hour (`on_a_date`).
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, Float64Array, IntervalMonthDayNanoArray};
use datafusion::arrow::datatypes::{DataType, IntervalMonthDayNano, IntervalUnit};
use datafusion::arrow::datatypes::TimeUnit;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{cast, lit, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::{wants, Looks};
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

/// A DATE plus or minus an interval, with the date read as a TIMESTAMP at its midnight, as Postgres and DuckDB read it:
/// DataFusion kept a DATE and dropped the time (`d + i` of six hours was d, `DATE '2026-01-01' + INTERVAL '25 hours'`
/// 2026-01-02). Only one whose interval is seen to hold no time as it is planned (`whole_days`: `INTERVAL '1 month'`,
/// `n * INTERVAL '1 day'`) stays a DATE, where Postgres and DuckDB answer its midnight.
fn on_a_date(mut e: RawBinaryExpr, schema: &DFSchema, interval: &dyn Fn(&Expr) -> bool) -> RawBinaryExpr {
    let date = |x: &Expr| x.get_type(schema).is_ok_and(|t| matches!(t, DataType::Date32 | DataType::Date64));
    let timed = |x: &Expr| interval(x) && !whole_days(x, schema);
    let at_midnight = |x: Expr| cast(x, DataType::Timestamp(TimeUnit::Microsecond, None)); // (microseconds, as DuckDB keeps them: every DATE has one, where nanoseconds end in 2262)
    match e.op {
        BinaryOperator::Plus | BinaryOperator::Minus if date(&e.left) && timed(&e.right) => e.left = at_midnight(e.left),
        BinaryOperator::Plus if date(&e.right) && timed(&e.left) => e.right = at_midnight(e.right),
        _ => {}
    }
    e
}

/// Is `x`, an interval, seen to hold no hours, minutes or seconds as it is planned? A literal of days or months, one
/// negated, two added, or one times an integer. What a column, a function or a subquery holds is known only as it runs,
/// and a part of a day (`INTERVAL '1 day' / 3`, `1.5 * INTERVAL '1 day'`) is hours.
fn whole_days(x: &Expr, schema: &DFSchema) -> bool {
    match x {
        Expr::Literal(ScalarValue::IntervalYearMonth(Some(_)), _) => true,
        Expr::Literal(ScalarValue::IntervalDayTime(Some(v)), _) => v.milliseconds == 0,
        Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(v)), _) => v.nanoseconds == 0,
        Expr::Cast(c) => match &*c.expr {
            Expr::Literal(v, _) => v.cast_to(c.field.data_type()).is_ok_and(|v| whole_days(&lit(v), schema)), // (`'1 day'::interval`)
            inner => whole_days(inner, schema), // (as `interval_mul` takes one; a cast of anything but an interval is none of these)
        },
        Expr::Negative(x) => whole_days(x, schema),
        Expr::BinaryExpr(b) => matches!(b.op, Operator::Plus | Operator::Minus) && whole_days(&b.left, schema) && whole_days(&b.right, schema),
        Expr::ScalarFunction(f) if f.func.name() == SCALE.name() => {
            let integer = matches!(&f.args[1], Expr::Cast(n) if n.expr.get_type(schema).is_ok_and(|t| t.is_integer()));
            integer && whole_days(&f.args[0], schema)
        }
        _ => false,
    }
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

/// An interval's span: its months as 30 days each, its days as 24 hours each, all in nanoseconds, so that intervals
/// compare as Postgres and DuckDB compare them (`'1 day' = '24 hours'`, `'1 month' = '30 days'`). Only `IntervalSpans`
/// makes it, for comparisons and sort keys; a result or a column still shows the interval.
static SPAN: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(Span(Signature::exact(vec![DataType::Interval(IntervalUnit::MonthDayNano)], Volatility::Immutable)))));

/// `pondra_interval_span(interval)`: the span as a DECIMAL(38, 0), which an i128 holds for any interval; NULL for NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Span(Signature);

impl ScalarUDFImpl for Span {
    fn name(&self) -> &str { "pondra_interval_span" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Decimal128(38, 0)) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let i: &IntervalMonthDayNanoArray = arrays[0].as_primitive();
        let out: Decimal128Array = i.iter().map(|v| v.map(span)).collect();
        Ok(ColumnarValue::Array(Arc::new(out.with_precision_and_scale(38, 0)?) as ArrayRef))
    }
}

/// An interval's span in nanoseconds: a month is 30 days, a day is 24 hours.
fn span(i: IntervalMonthDayNano) -> i128 {
    const DAY_NS: i128 = 86_400_000_000_000;
    (i.months as i128 * 30 + i.days as i128) * DAY_NS + i.nanoseconds as i128
}

/// Comparisons of intervals by their spans, as Postgres and DuckDB make them. Where both sides of `=`, `<>`, `<`, `<=`,
/// `>`, `>=` or IS [NOT] DISTINCT FROM are intervals, both compare their spans; so do the three expressions of a BETWEEN and
/// the expression and each item of an IN list, and an ORDER BY key (its ASC or DESC and NULLS stay). Done after type
/// coercion, which has made both sides one interval type. Not done yet: GROUP BY, DISTINCT, min and max, and joins keep
/// DataFusion's field-by-field equality (Postgres groups '1 day' with '24 hours'; Pondra doesn't yet).
#[derive(Debug)]
pub struct IntervalSpans;

/// Whether `op` is a comparison `spanned` spans the sides of (when both are intervals).
fn compares(op: &Operator) -> bool {
    matches!(op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom)
}

/// Whether a step is one `IntervalSpans` may change (its look, and the rule's skip): a step that may hold an interval
/// (`may_interval`), and a Sort (its keys may be intervals) or one with a comparison, BETWEEN or IN list among its
/// expressions. `may_interval` alone says yes on any step with a function or an aggregate, so a plain GROUP BY would never
/// be skipped without the second part. The rule changes a step only through `spanned` or a Sort's key, so a step with
/// neither comes back as it was.
fn spans(plan: &LogicalPlan) -> bool {
    may_interval(plan)
        && (matches!(plan, LogicalPlan::Sort(_))
            || crate::optimize::any_expr(plan, &mut |e| match e {
                Expr::BinaryExpr(b) => compares(&b.op),
                Expr::Between(_) | Expr::InList(_) => true,
                _ => false,
            }))
}

impl Looks for IntervalSpans {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        spans(step)
    }
}

impl AnalyzerRule for IntervalSpans {
    fn name(&self) -> &str {
        "pondra_interval_spans"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        use crate::optimize::{expr_up, exprs_mapped, plans_up};
        plans_up(plan, &mut |plan| {
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan)); // (most steps of most queries: no interval can meet anything there)
            }
            let mut schema = merge_schema(&plan.inputs());
            if let LogicalPlan::TableScan(ts) = &plan {
                schema.merge(&DFSchema::try_from_qualified_schema(ts.table_name.clone(), &ts.source.schema())?); // (its filters name its own columns)
            }
            let sorted = matches!(plan, LogicalPlan::Sort(_));
            let names = NamePreserver::new(&plan); // (a comparison keeps the name it had; a sort key's name is no output's)
            exprs_mapped(plan, &mut |e| {
                let name = names.save(&e);
                let key = sorted && interval(&e, &schema);
                let e = if key { span_of(e) } else { e };
                let t = expr_up(e, &mut |e| spanned(e, &schema))?;
                let t = if key { Transformed::yes(t.data) } else { t };
                Ok(t.update_data(|e| if sorted { e } else { name.restore(e) }))
            })
        })
    }
}

/// Whether `e` is an interval over `schema`.
fn interval(e: &Expr, schema: &DFSchema) -> bool {
    matches!(e.get_type(schema), Ok(DataType::Interval(IntervalUnit::MonthDayNano)))
}

/// `e` as its span.
fn span_of(e: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(SPAN.clone(), vec![e]))
}

/// `e` with the interval sides of a comparison, a BETWEEN or an IN list spanned (`IntervalSpans`).
fn spanned(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    Ok(match e {
        Expr::BinaryExpr(mut b) if compares(&b.op) && interval(&b.left, schema) && interval(&b.right, schema) => {
            b.left = Box::new(span_of(*b.left));
            b.right = Box::new(span_of(*b.right));
            Transformed::yes(Expr::BinaryExpr(b))
        }
        Expr::Between(mut b) if interval(&b.expr, schema) => {
            b.expr = Box::new(span_of(*b.expr));
            b.low = Box::new(span_of(*b.low));
            b.high = Box::new(span_of(*b.high));
            Transformed::yes(Expr::Between(b))
        }
        Expr::InList(mut l) if interval(&l.expr, schema) => {
            l.expr = Box::new(span_of(*l.expr));
            l.list = l.list.into_iter().map(|x| if interval(&x, schema) { span_of(x) } else { x }).collect();
            Transformed::yes(Expr::InList(l))
        }
        e => Transformed::no(e),
    })
}

/// Whether a step may compare intervals: an input has an interval column (or a scan's filters read one), or an expression
/// has an interval literal or cast, or a function's or subquery's answer might be one. A step with none is left as it is
/// without working out its types, as `FloatsWin` does.
fn may_interval(plan: &LogicalPlan) -> bool {
    let intervals = |s: &DFSchema| s.fields().iter().any(|f| matches!(f.data_type(), DataType::Interval(_)));
    let scanned = match plan {
        LogicalPlan::TableScan(ts) => !ts.filters.is_empty() && ts.source.schema().fields().iter().any(|f| matches!(f.data_type(), DataType::Interval(_))),
        _ => false,
    };
    if scanned || plan.inputs().into_iter().any(|p| intervals(p.schema())) {
        return true;
    }
    crate::optimize::any_expr(plan, &mut |e| match e {
        Expr::Literal(v, _) => matches!(v.data_type(), DataType::Interval(_)),
        Expr::Cast(c) => matches!(c.field.data_type(), DataType::Interval(_)),
        Expr::TryCast(c) => matches!(c.field.data_type(), DataType::Interval(_)),
        Expr::ScalarVariable(f, _) => matches!(f.data_type(), DataType::Interval(_)),
        Expr::ScalarFunction(_) | Expr::AggregateFunction(_) | Expr::WindowFunction(_) | Expr::ScalarSubquery(_) | Expr::Placeholder(_) | Expr::OuterReferenceColumn(..) | Expr::Unnest(_) => true,
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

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

    #[test]
    fn a_span_counts_a_month_as_30_days_and_a_day_as_24_hours() {
        let i = |m, d, ns| IntervalMonthDayNano::new(m, d, ns);
        assert_eq!(span(i(0, 1, 0)), span(i(0, 0, 86_400_000_000_000)));
        assert_eq!(span(i(1, 0, 0)), span(i(0, 30, 0)));
        assert_eq!(span(i(-1, 1, -5)), -2_505_600_000_000_000 - 5); // -29 days, less 5 ns
    }

    /// The first row of `sql`'s answer, each cell as text (`NULL` for a NULL).
    async fn row(sql: &str) -> Vec<String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.unwrap().collect().await.unwrap();
        batches[0].columns().iter().map(|c| if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() }).collect()
    }

    /// The first column of `sql`'s answer, every row, as text.
    async fn column(sql: &str) -> Vec<String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.unwrap().collect().await.unwrap();
        batches.iter().flat_map(|b| (0..b.num_rows()).map(|r| array_value_to_string(b.column(0), r).unwrap())).collect()
    }

    /// A DATE and an interval make a TIMESTAMP, with Postgres's hours, whatever holds the interval; one written as whole days
    /// or months keeps the DATE (`whole_days`; tests/forms/dates_moved.slt).
    #[tokio::test]
    async fn a_date_keeps_the_hours_of_an_interval() {
        let from = "FROM (VALUES (DATE '2024-01-31', INTERVAL '6 hours', 3, 1.5)) v(d, i, n, f)";
        for (sql, want) in [
            ("d + i", "2024-01-31T06:00:00"),
            ("d - i", "2024-01-30T18:00:00"),
            ("i + d", "2024-01-31T06:00:00"),
            ("d + i * 0", "2024-01-31T00:00:00"),
            ("d + n * i", "2024-01-31T18:00:00"),
            ("d + -i", "2024-01-30T18:00:00"),
            ("d + (i + INTERVAL '1 day')", "2024-02-01T06:00:00"),
            ("d + INTERVAL '1 day' + i", "2024-02-01T06:00:00"),
            ("d + coalesce(NULL, i)", "2024-01-31T06:00:00"),
            ("d + (SELECT INTERVAL '6 hours')", "2024-01-31T06:00:00"),
            ("d + '6 hours'::interval", "2024-01-31T06:00:00"),
            ("d + f * INTERVAL '1 day'", "2024-02-01T12:00:00"),
            ("d + INTERVAL '1 day' / 2", "2024-01-31T12:00:00"),
            ("d + INTERVAL '1 day'", "2024-02-01"),
            ("INTERVAL '1 month' + d", "2024-02-29"),
            ("d - INTERVAL '1 month'", "2023-12-31"),
            ("d + -INTERVAL '1 day'", "2024-01-30"),
            ("d + (INTERVAL '1 month' - INTERVAL '2 days')", "2024-02-27"),
            ("d + n * INTERVAL '1 day'", "2024-02-03"),
            ("d + '1 day'::interval", "2024-02-01"),
        ] {
            assert_eq!(row(&format!("SELECT {sql} {from}")).await, [want], "{sql}");
        }
    }

    /// Intervals compare by span in every comparison form, as Postgres does (tests/forms/intervals_compare.slt).
    #[tokio::test]
    async fn intervals_compare_by_their_spans() {
        assert_eq!(
            row("SELECT INTERVAL '1 day' = INTERVAL '24 hours', INTERVAL '1 day' < INTERVAL '25 hours', INTERVAL '1 month' = INTERVAL '30 days', INTERVAL '1 month' > INTERVAL '29 days', INTERVAL '24 hours' BETWEEN INTERVAL '1 day' AND INTERVAL '2 days', INTERVAL '1 day' IN (INTERVAL '24 hours'), INTERVAL '1 day' IS NOT DISTINCT FROM INTERVAL '24 hours', INTERVAL '1 day' <> INTERVAL '24 hours', INTERVAL '1 day' >= INTERVAL '25 hours', CAST(NULL AS INTERVAL) = INTERVAL '1 day'").await,
            ["true", "true", "true", "true", "true", "true", "true", "false", "false", "NULL"]
        );
    }

    /// ORDER BY sorts intervals by span, the keys' ASC or DESC and NULLS kept.
    #[tokio::test]
    async fn intervals_sort_by_their_spans() {
        let values = "FROM (VALUES (INTERVAL '1 month', 'a'), (INTERVAL '29 days', 'b'), (INTERVAL '31 days', 'c'), (INTERVAL '24 hours', 'd'), (INTERVAL '1 day 1 hour', 'e'), (CAST(NULL AS INTERVAL), 'f')) v(i, l)";
        assert_eq!(column(&format!("SELECT l {values} ORDER BY i ASC NULLS LAST")).await, ["d", "e", "b", "a", "c", "f"]);
        assert_eq!(column(&format!("SELECT l {values} ORDER BY i DESC NULLS FIRST")).await, ["f", "c", "a", "b", "e", "d"]);
    }
}
