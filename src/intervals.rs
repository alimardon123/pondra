//! Postgres's interval arithmetic (round 31): `n * INTERVAL '37 seconds'`, `INTERVAL '1 month' *
//! 2.5`, `INTERVAL '1 day' / 3`, which DataFusion refuses. An interval scaled as Postgres scales one
//! (`interval_mul`): what a fraction of a month leaves goes to days (30 a month), what a fraction of
//! a day leaves goes to time (24 hours a day). One that no interval holds is refused (22008), as
//! Postgres and DuckDB refuse it: it was the largest interval, silently. And `DATE '…' + INTERVAL '1 hour'`: a TIMESTAMP, as
//! Postgres and DuckDB answer it, where DataFusion kept a DATE and dropped the hour (`on_a_date`).
use datafusion::arrow::array::{ArrayRef, AsArray, Decimal128Array, IntervalMonthDayNanoArray};
use datafusion::arrow::datatypes::{DataType, IntervalUnit};
use datafusion::arrow::datatypes::TimeUnit;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{cast, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::interval_math::span;
use crate::optimize::{wants, Looks};
use datafusion::sql::sqlparser::ast::BinaryOperator;
use std::sync::{Arc, LazyLock};

pub fn planner() -> Arc<dyn ExprPlanner> { Arc::new(Arithmetic) }

#[derive(Debug)]
struct Arithmetic;

impl ExprPlanner for Arithmetic {
    fn plan_binary_op(&self, e: RawBinaryExpr, schema: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        let interval = |x: &Expr| x.get_type(schema).is_ok_and(|t| matches!(t, DataType::Interval(_)));
        let number = |x: &Expr| x.get_type(schema).is_ok_and(|t| t.is_numeric() || t.is_null()); // (an untyped NULL beside an interval's `*` or `/` is a number's)
        let elapsed = |x: &Expr| x.get_type(schema).is_ok_and(|t| matches!(t, DataType::Duration(_)));
        let span = |x: &Expr| interval(x) || elapsed(x);
        let e = on_a_date(null_interval(e, schema), schema, &interval);
        let (i, n, divide) = match e.op {
            BinaryOperator::Multiply if span(&e.left) && number(&e.right) => (&e.left, &e.right, false),
            BinaryOperator::Multiply if number(&e.left) && span(&e.right) => (&e.right, &e.left, false),
            BinaryOperator::Divide if span(&e.left) && number(&e.right) => (&e.left, &e.right, true),
            _ => return Ok(PlannerResult::Original(e)),
        };
        let factor = cast(n.clone(), DataType::Float64);
        // (the difference of two timestamps is the interval Postgres makes of it: whole days, and the time left)
        let i = match elapsed(i) {
            true => ELAPSED.call(vec![i.clone()]),
            false => cast(i.clone(), DataType::Interval(IntervalUnit::MonthDayNano)),
        };
        let udf = if divide { DIVIDE.clone() } else { SCALE.clone() }; // (`/` is `divided`, not `* (1 / n)`)
        Ok(PlannerResult::Planned(Expr::ScalarFunction(ScalarFunction::new_udf(udf, vec![i, factor]))))
    }
}

/// An untyped NULL added to or taken from a TIMESTAMP, or a TIMESTAMP added to one, is a NULL interval, as Postgres reads it
/// (`+` adds nothing else to a TIMESTAMP): DataFusion read it as another TIMESTAMP and refused the sum.
fn null_interval(mut e: RawBinaryExpr, schema: &DFSchema) -> RawBinaryExpr {
    let is = |x: &Expr, stamp: bool| x.get_type(schema).is_ok_and(|t| if stamp { matches!(t, DataType::Timestamp(..)) } else { t.is_null() });
    let interval = |x: Expr| cast(x, DataType::Interval(IntervalUnit::MonthDayNano));
    match e.op {
        BinaryOperator::Plus if is(&e.left, true) && is(&e.right, false) => e.right = interval(e.right),
        BinaryOperator::Plus if is(&e.left, false) && is(&e.right, true) => e.left = interval(e.left),
        _ => {}
    }
    e
}

/// A DATE plus or minus an interval that may hold hours, minutes or seconds (a literal of them, a column of intervals, a
/// fraction of a day), with the date read as a TIMESTAMP at its midnight, as Postgres and DuckDB read it: DataFusion kept a
/// DATE and dropped the time (`DATE '2026-01-01' + INTERVAL '25 hours'` was 2026-01-02). A DATE plus an interval that is
/// written in days or months (`whole_days`) stays a DATE.
fn on_a_date(mut e: RawBinaryExpr, schema: &DFSchema, interval: &dyn Fn(&Expr) -> bool) -> RawBinaryExpr {
    let date = |x: &Expr| x.get_type(schema).is_ok_and(|t| matches!(t, DataType::Date32 | DataType::Date64));
    let time = |x: &Expr| interval(x) && !whole_days(x, schema);
    let at_midnight = |x: Expr| cast(x, DataType::Timestamp(TimeUnit::Microsecond, None)); // (microseconds, as DuckDB keeps them: every DATE has one, where nanoseconds end in 2262)
    match e.op {
        BinaryOperator::Plus | BinaryOperator::Minus if date(&e.left) && time(&e.right) => e.left = at_midnight(e.left),
        BinaryOperator::Plus if time(&e.left) && date(&e.right) => e.right = at_midnight(e.right),
        _ => {}
    }
    e
}

/// Whether an interval is written in whole days and months: a literal with no time in it, a whole number of them (`n *
/// INTERVAL '1 day'`), and their sums.
fn whole_days(x: &Expr, schema: &DFSchema) -> bool {
    let days = |x: &Expr| whole_days(x, schema);
    match x {
        Expr::Literal(ScalarValue::IntervalMonthDayNano(v), _) => v.is_none_or(|v| v.nanoseconds == 0),
        Expr::Literal(ScalarValue::IntervalDayTime(v), _) => v.is_none_or(|v| v.milliseconds == 0),
        Expr::Literal(ScalarValue::IntervalYearMonth(_), _) => true,
        Expr::Cast(c) => days(&c.expr),
        Expr::Alias(a) => days(&a.expr),
        Expr::Negative(x) => days(x),
        Expr::BinaryExpr(b) => matches!(b.op, Operator::Plus | Operator::Minus) && days(&b.left) && days(&b.right),
        Expr::ScalarFunction(f) if f.func == *SCALE => match &f.args[..] {
            [i, Expr::Cast(n)] => days(i) && n.expr.get_type(schema).is_ok_and(|t| t.is_integer()),
            _ => false,
        },
        _ => false,
    }
}

/// `interval_mul` and `interval_div`: `scale` and `divided`, as Postgres has them (`base`'s `interval_math`; the factor's
/// column is checked there, and a product of two scalars answers one row).
static SCALE: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(crate::interval_math::factor_udf("interval_mul", false)));
static DIVIDE: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(crate::interval_math::factor_udf("interval_div", true)));

/// `pondra_elapsed(duration)`: `of_duration`.
static ELAPSED: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(crate::interval_math::elapsed()));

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
