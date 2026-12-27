//! What stands in for a row that `lead` and `lag` don't find, and the type of a constant one (Postgres 16's answers). DataFusion's
//! own lead and lag take only a literal as their default, and cast it to the column's type: a default of another type is cut
//! short (`lead(x, 1, -1.4)` gave -1), and one that reads the row is refused.
//!
//! - A default that reads the row (a column, an outer column, an aggregate, a subquery or a volatile call) is planned here, before
//!   DataFusion sees the call, as `CASE WHEN lead(true, n, false) OVER w THEN lead(x, n) OVER w ELSE d END`. The first call tells
//!   whether there is a row: a value can be NULL in a row that is there. With IGNORE NULLS a value found is never NULL, so the
//!   test is that value's own.
//! - An offset that is a NULL gives NULL of x's type on every row, with a default or without one.
//! - A constant default of another type than x (`fitted`, called by `divide.rs`'s walk): x and the default are cast to the type
//!   both fit.
use crate::leaves::is_text;
use crate::optimize::any_in;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Case, NullTreatment, WindowFunction, WindowFunctionParams};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawWindowExpr};
use datafusion::logical_expr::{lit, Expr, ExprSchemable, Volatility};
use std::sync::Arc;

/// The planner of the two shifts (`session` registers it).
pub(crate) fn planner() -> Arc<dyn ExprPlanner> {
    #[derive(Debug)]
    struct Shifts;
    impl ExprPlanner for Shifts {
        fn plan_window(&self, raw: RawWindowExpr) -> Result<PlannerResult<RawWindowExpr>> {
            // (DataFusion plans these without their arguments, and stops as they run)
            let refused = |said: &str| Err(crate::codes::for_datafusion(crate::codes::coded("42883", said)));
            match (raw.func_def.name(), raw.args.len()) {
                ("nth_value", 0 | 1) => return refused("function nth_value takes a value and which row's: nth_value(price, 2) OVER (ORDER BY day)"),
                (f @ ("first_value" | "last_value"), 0) => return refused(&format!("function {f} takes a value: {f}(price) OVER (ORDER BY day)")),
                _ => {}
            }
            if !is_shift(raw.func_def.name()) || !(2..=3).contains(&raw.args.len()) {
                return Ok(PlannerResult::Original(raw));
            }
            let default = raw.args.get(2);
            if default.is_some_and(|d| any_in(d, &mut |e| matches!(e, Expr::WindowFunction(_)))) {
                return Ok(PlannerResult::Original(raw)); // (a window in the default is refused, as DataFusion refuses it)
            }
            let null_offset = is_null(&raw.args[1]);
            if !null_offset && !default.is_some_and(reads_row) {
                return Ok(PlannerResult::Original(raw));
            }
            // (the name the call has as written: the column keeps it, whatever the rewrite is)
            let name = call(&raw, raw.args.clone(), raw.null_treatment).schema_name().to_string();
            let x = raw.args[0].clone();
            if null_offset {
                let none = Expr::Case(Case { expr: None, when_then_expr: vec![(Box::new(lit(false)), Box::new(x))], else_expr: None });
                return Ok(PlannerResult::Planned(none.alias(name)));
            }
            let (n, d) = (raw.args[1].clone(), raw.args[2].clone());
            let value = call(&raw, vec![x, n.clone()], raw.null_treatment);
            let here = match raw.null_treatment {
                Some(NullTreatment::IgnoreNulls) => value.clone().is_not_null(),
                _ => call(&raw, vec![lit(true), n, lit(false)], None),
            };
            let found = Expr::Case(Case { expr: None, when_then_expr: vec![(Box::new(here), Box::new(value))], else_expr: Some(Box::new(d)) });
            Ok(PlannerResult::Planned(found.alias(name)))
        }
    }
    Arc::new(Shifts)
}

/// `lead` or `lag`.
fn is_shift(name: &str) -> bool { matches!(name, "lead" | "lag") }

/// The window call `raw` is, with other arguments and null treatment, over the same window.
fn call(raw: &RawWindowExpr, args: Vec<Expr>, null_treatment: Option<NullTreatment>) -> Expr {
    Expr::WindowFunction(Box::new(WindowFunction {
        fun: raw.func_def.clone(),
        params: WindowFunctionParams {
            args,
            partition_by: raw.partition_by.clone(),
            order_by: raw.order_by.clone(),
            window_frame: raw.window_frame.clone(),
            filter: raw.filter.clone(),
            null_treatment,
            distinct: raw.distinct,
        },
    }))
}

/// Whether `e` is a NULL, under casts.
fn is_null(e: &Expr) -> bool {
    match e {
        Expr::Literal(v, _) => v.is_null(),
        Expr::Cast(c) => is_null(&c.expr),
        Expr::TryCast(c) => is_null(&c.expr),
        _ => false,
    }
}

/// Whether `e` reads the row it is in, or can give another value each time: a column, an outer column, an aggregate, a
/// subquery or a volatile call. A constant (a literal, a `$1`, a cast of one) doesn't.
fn reads_row(e: &Expr) -> bool {
    any_in(e, &mut |e| match e {
        Expr::Column(_) | Expr::OuterReferenceColumn(..) | Expr::AggregateFunction(_) | Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) => true,
        Expr::ScalarFunction(f) => f.func.signature().volatility == Volatility::Volatile,
        _ => false,
    })
}

/// Whether `e` is a lead or lag with a default, the calls `fitted` looks at (`divide.rs`'s look).
pub(crate) fn has_default(e: &Expr) -> bool {
    matches!(e, Expr::WindowFunction(w) if is_shift(w.fun.name()) && w.params.args.len() == 3)
}

/// `e`, where it is a lead or lag with a constant default of another type than its column: the column and the default cast
/// to the type both fit (`united`), as Postgres gives it. Anything else as it is: a default that is text, NULL or a whole
/// number (`0` is a BIGINT here, which would make an INTEGER column a BIGINT: DataFusion casts such a default to the column's
/// type itself), and a column that is text or doesn't unite with the default.
pub(crate) fn fitted(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let mut w = match e {
        Expr::WindowFunction(w) => w,
        other => return Ok(Transformed::no(other)),
    };
    let Some(to) = fitted_type(&w, schema) else { return Ok(Transformed::no(Expr::WindowFunction(w))) };
    w.params.args[0] = w.params.args[0].clone().cast_to(&to, schema)?;
    w.params.args[2] = cast_default(&w.params.args[2], &to, schema)?;
    Ok(Transformed::yes(Expr::WindowFunction(w)))
}

/// The type a lead or lag's column and default are both cast to, where `fitted` casts them.
fn fitted_type(w: &WindowFunction, schema: &DFSchema) -> Option<DataType> {
    if !is_shift(w.fun.name()) || w.params.args.len() != 3 {
        return None;
    }
    let x = w.params.args[0].get_type(schema).ok()?;
    let d = w.params.args[2].get_type(schema).ok()?;
    if d.is_null() || is_text(&d) || is_text(&x) {
        return None;
    }
    if d.is_integer() {
        // (a whole number that fits the column's type is DataFusion's to cast; one that doesn't takes the narrowest of
        // INTEGER and BIGINT it fits, as Postgres's literal does, united with the column)
        let Expr::Literal(v, _) = &w.params.args[2] else { return None };
        if fits(v, &x) || !x.is_integer() {
            return None;
        }
        let whole = if fits(v, &DataType::Int32) { DataType::Int32 } else { DataType::Int64 };
        let to = crate::united::united(&[x.clone(), whole])?;
        return (to != x).then_some(to);
    }
    let to = wide_decimal(&x, &d).or_else(|| crate::united::united(&[x.clone(), d]))?;
    (to != x).then_some(to)
}

/// Whether the constant `v` is held by a value of type `t`: its cast is not NULL where `v` is not.
fn fits(v: &ScalarValue, t: &DataType) -> bool {
    matches!(v.cast_to(t), Ok(c) if c.is_null() == v.is_null())
}

/// The DECIMAL that holds a column's DECIMAL and a default's DECIMAL where the digits before the point and the scale together
/// are more than 38: 76 digits, past which DataFusion's union would cut the column's values. None where 38 digits do.
fn wide_decimal(x: &DataType, d: &DataType) -> Option<DataType> {
    let (DataType::Decimal128(px, sx), DataType::Decimal128(pd, sd)) = (x, d) else { return None };
    let scale = (*sx).max(*sd);
    let whole = (i16::from(*px) - i16::from(*sx)).max(i16::from(*pd) - i16::from(*sd));
    (whole + i16::from(scale) > 38).then_some(DataType::Decimal256(76, scale))
}

/// A constant default cast to `to`. A literal is cast as a value, so the window reads a literal, which DataFusion's lead and
/// lag require.
fn cast_default(d: &Expr, to: &DataType, schema: &DFSchema) -> Result<Expr> {
    match d {
        Expr::Literal(v, m) => Ok(Expr::Literal(v.cast_to(to)?, m.clone())),
        d => d.clone().cast_to(to, schema),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};

    fn session() -> SessionContext {
        crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()))
    }

    /// The rows of `sql`, each as its cells joined by `|` (`NULL` for a NULL).
    async fn rows(sql: &str) -> std::result::Result<Vec<String>, String> {
        let batches = crate::engine::sql(&session(), sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let mut out = vec![];
        for b in &batches {
            for r in 0..b.num_rows() {
                let cells: Vec<String> = b.columns().iter().map(|c| if c.is_null(r) { "NULL".to_string() } else { array_value_to_string(c, r).unwrap() }).collect();
                out.push(cells.join("|"));
            }
        }
        Ok(out)
    }

    /// Whether `sql` is refused, whether it fails to plan or to run.
    async fn refused(sql: &str) -> bool {
        match crate::engine::sql(&session(), sql).await {
            Err(_) => true,
            Ok(df) => df.collect().await.is_err(),
        }
    }

    /// `(VALUES (1), (2))` as x, a BIGINT.
    const X: &str = "(VALUES (1), (2)) AS t(x)";

    /// Each (query, the rows it gives), checked one by one.
    async fn check(cases: Vec<(String, Vec<&str>)>) {
        for (sql, want) in cases {
            assert_eq!(rows(&sql).await.unwrap(), want, "{sql}");
        }
    }

    #[tokio::test]
    async fn a_constant_default_is_of_the_type_the_column_and_it_fit() {
        check(vec![
            (format!("SELECT lead(x, 1, -1.4) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["2.0", "-1.4"]),
            (format!("SELECT lag(x, 1, 0.5) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["0.5", "1.0"]),
            (format!("SELECT lag(x, 1, 1.0/3) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["0.3333333333333333", "1.0000000000000000"]),
            (format!("SELECT lead(x, 2, 0.5) OVER (ORDER BY x) FROM (VALUES (1), (2), (3)) AS t(x) ORDER BY x"), vec!["3.0", "0.5", "0.5"]),
            (format!("SELECT lead(x, 1, '7') OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["2", "7"]),
            (format!("SELECT lead(x, 1, NULL) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["2", "NULL"]),
            (format!("SELECT lead(s, 1, 'none') OVER (ORDER BY s) FROM (VALUES ('a'), ('b')) AS t(s) ORDER BY s"), vec!["b", "none"]),
            ("SELECT lead(d, 1, TIMESTAMP '2024-01-01 10:00') OVER (ORDER BY d) FROM (VALUES (DATE '2024-01-01'), (DATE '2024-01-02')) AS t(d) ORDER BY d".to_string(), vec!["2024-01-02T00:00:00", "2024-01-01T10:00:00"]),
            (format!("SELECT lag(x, 1, 0.5) OVER w / 3.0 FROM {X} WINDOW w AS (ORDER BY x) ORDER BY x"), vec!["0.1666666666666667", "0.3333333333333333"]),
        ])
        .await;
    }

    #[tokio::test]
    async fn a_default_that_reads_the_row_is_the_rows_own() {
        check(vec![
            (format!("SELECT lead(x, 1, x) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["2", "2"]),
            (format!("SELECT lead(x, 1, x * 1.5) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["2.0", "3.0"]),
            (format!("SELECT lead(x, 0, x) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["1", "2"]),
            (format!("SELECT lead(x, -1, x) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["1", "1"]),
            (format!("SELECT lead(x, 1, x) OVER w FROM {X} WINDOW w AS (ORDER BY x) ORDER BY x"), vec!["2", "2"]),
            ("SELECT lead(x, 1, x) OVER (PARTITION BY g ORDER BY x) FROM (VALUES (1, 'a'), (2, 'a'), (3, 'b')) AS t(x, g) ORDER BY x".to_string(), vec!["2", "2", "3"]),
            (format!("SELECT lag(x, 1, (SELECT max(m.x) FROM (VALUES (1), (2)) AS m(x))) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["2", "1"]),
            (format!("SELECT lead(x, 1, x) OVER (ORDER BY x), lag(x, 1, x * 10) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["2|10", "2|1"]),
        ])
        .await;
    }

    #[tokio::test]
    async fn a_null_offset_finds_nothing() {
        check(vec![
            (format!("SELECT lag(x, NULL) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["NULL", "NULL"]),
            (format!("SELECT lag(x, NULL, 9) OVER (ORDER BY x) FROM {X} ORDER BY x"), vec!["NULL", "NULL"]),
        ])
        .await;
    }

    #[tokio::test]
    async fn a_grouped_query_takes_its_default_per_group() {
        let sql = "SELECT g, lag(sum(x), 1, avg(x)) OVER (ORDER BY g) FROM (VALUES ('a', 1), ('a', 2), ('b', 5)) AS t(g, x) GROUP BY g ORDER BY g";
        assert_eq!(rows(sql).await.unwrap(), ["a|1.5", "b|3.0"]);
    }

    #[tokio::test]
    async fn a_lead_with_a_column_as_its_offset_is_still_refused() {
        assert!(refused(&format!("SELECT lead(x, x) OVER (ORDER BY x) FROM {X}")).await);
    }

    #[tokio::test]
    async fn the_column_keeps_the_name_the_call_has_as_written() {
        let df = crate::engine::sql(&session(), &format!("SELECT lead(x, 1, x) OVER (ORDER BY x) FROM {X}")).await.unwrap();
        let name = df.schema().field(0).name().clone();
        assert!(name.starts_with("lead(t.x,Int64(1),t.x)"), "{name}");
    }

    #[tokio::test]
    async fn a_double_column_keeps_its_type_and_its_plan_has_no_cast_of_it() {
        let sql = "SELECT lag(price, 1, 0.0) OVER (ORDER BY price) FROM (VALUES (CAST(1.5 AS DOUBLE PRECISION)), (2.5)) AS t(price)";
        assert_eq!(rows(sql).await.unwrap(), ["0.0", "1.5"]);
        let stmt = crate::parsed::read(sql).unwrap().remove(0);
        let plan = session().state().statement_to_plan(datafusion::sql::parser::Statement::Statement(Box::new(stmt))).await.unwrap();
        let text = format!("{}", plan.display_indent());
        assert!(!text.contains("CAST(t.price"), "{text}");
    }

    #[tokio::test]
    async fn an_integer_keeps_its_type_with_a_whole_default() {
        let sql = "SELECT arrow_typeof(lag(i, 1, 0) OVER (ORDER BY i)) FROM (VALUES (CAST(1 AS INTEGER)), (CAST(2 AS INTEGER))) AS t(i)";
        assert_eq!(rows(sql).await.unwrap(), ["Int32", "Int32"]);
    }
}
