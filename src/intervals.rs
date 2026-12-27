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
        // (a sum of numbers is DataFusion's: each look below asks for a side's type again, which all that is in the side says)
        let of_time = |x: &Expr| x.get_type(schema).is_ok_and(|t| t.is_temporal());
        let looked_at = matches!(e.op, BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply | BinaryOperator::Divide);
        if !looked_at || !of_time(&e.left) && !of_time(&e.right) {
            return Ok(PlannerResult::Original(e));
        }
        let interval = |x: &Expr| x.get_type(schema).is_ok_and(|t| matches!(t, DataType::Interval(_)));
        let number = |x: &Expr| x.get_type(schema).is_ok_and(|t| t.is_numeric() || t.is_null()); // (an untyped NULL beside an interval's `*` or `/` is a number's)
        let elapsed = |x: &Expr| x.get_type(schema).is_ok_and(|t| matches!(t, DataType::Duration(_)));
        let span = |x: &Expr| interval(x) || elapsed(x);
        let e = on_a_date(time_of_day(null_interval(e, schema), schema), schema, &interval);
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

/// A TIME added to a TIMESTAMP or a DATE, or taken from one or from another TIME, is the time since midnight, as Postgres reads it.
/// DataFusion refused one beside a TIMESTAMP, and worked in nanoseconds beside a DATE, which end in 2262.
fn time_of_day(mut e: RawBinaryExpr, schema: &DFSchema) -> RawBinaryExpr {
    let is = |x: &Expr, of: fn(&DataType) -> bool| x.get_type(schema).is_ok_and(|t| of(&t));
    let day = |x: &Expr| is(x, |t| matches!(t, DataType::Date32 | DataType::Date64));
    let moment = |x: &Expr| is(x, |t| matches!(t, DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)));
    let time = |x: &Expr| is(x, |t| matches!(t, DataType::Time32(_) | DataType::Time64(_)));
    let since = |x: Expr| ELAPSED.call(vec![cast(x, DataType::Time64(TimeUnit::Microsecond))]); // (to the microsecond, as both databases keep a TIME)
    let midnight = |x: Expr| if day(&x) { cast(x, DataType::Timestamp(TimeUnit::Microsecond, None)) } else { x };
    match e.op {
        BinaryOperator::Plus | BinaryOperator::Minus if moment(&e.left) && time(&e.right) => (e.left, e.right) = (midnight(e.left), since(e.right)),
        BinaryOperator::Plus if time(&e.left) && moment(&e.right) => (e.left, e.right) = (since(e.left), midnight(e.right)),
        // (the time between two: DataFusion's own way there casts a TIME to a number, which a query may not, `casts::taken`)
        BinaryOperator::Minus if time(&e.left) && time(&e.right) => (e.left, e.right) = (since(e.left), since(e.right)),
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
            // (`INTERVAL (n) DAY`: `trunc` of the number)
            [i, Expr::Cast(n)] => days(i) && (n.expr.get_type(schema).is_ok_and(|t| t.is_integer()) || matches!(&*n.expr, Expr::ScalarFunction(f) if f.func.name() == "trunc")),
            _ => false,
        },
        _ => false,
    }
}

/// `interval_mul` and `interval_div`: `scale` and `divided`, as Postgres has them (`base`'s `interval_math`; the factor's
/// column is checked there, and a product of two scalars answers one row).
static SCALE: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(crate::interval_math::factor_udf("interval_mul", false)));
static DIVIDE: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(crate::interval_math::factor_udf("interval_div", true)));

/// `pondra_elapsed(duration or time)`: `of_duration`.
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

    /// A TIME beside a TIMESTAMP or a DATE is the time since midnight, far from 1970 too.
    #[tokio::test]
    async fn a_time_is_added_to_a_moment() {
        assert_eq!(
            row("SELECT CAST(TIMESTAMP '2024-01-01 01:00' + TIME '03:04' AS TEXT), CAST(TIME '03:04' + TIMESTAMP '2024-01-01' AS TEXT), CAST(TIMESTAMP '2024-01-01 01:00' - TIME '03:04:00.5' AS TEXT), CAST(DATE '9999-12-31' + TIME '23:59:59' AS TEXT), CAST(DATE '2024-01-01' - TIME '01:00' AS TEXT), TIMESTAMP '2024-01-01' + CAST(NULL AS TIME) IS NULL").await,
            ["2024-01-01 04:04:00", "2024-01-01 03:04:00", "2023-12-31 21:55:59.5", "9999-12-31 23:59:59", "2023-12-31 23:00:00", "true"]
        );
        assert_eq!(column("SELECT CAST(d + t AS TEXT) FROM (VALUES (TIMESTAMP '2024-01-01 10:00', TIME '01:30'), (NULL, TIME '01:00')) v(d, t)").await, ["2024-01-01 11:30:00", ""]);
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
