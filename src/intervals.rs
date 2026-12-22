//! Postgres's interval arithmetic (round 31): `n * INTERVAL '37 seconds'`, `INTERVAL '1 month' *
//! 2.5`, `INTERVAL '1 day' / 3`, which DataFusion refuses. An interval scaled as Postgres scales one
//! (`interval_mul`): what a fraction of a month leaves goes to days (30 a month), what a fraction of
//! a day leaves goes to time (24 hours a day). One that no interval holds is refused (22008), as
//! Postgres and DuckDB refuse it: it was the largest interval, silently. And `DATE '…' + INTERVAL '1 hour'`: a TIMESTAMP, as
//! Postgres and DuckDB answer it, where DataFusion kept a DATE and dropped the hour (`on_a_date`).
use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{cast, Expr, ExprSchemable, Operator, ScalarUDF};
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
