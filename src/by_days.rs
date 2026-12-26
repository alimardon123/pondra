//! A filter on a moment's date is asked of the moment itself: `ts::DATE = '2026-04-09'` is `ts >= '2026-04-09' AND ts < '2026-04-10'`,
//! as `date_trunc('day', ts) = …` is (`pondra_base::date_trunc::asked_of`). DataFusion turned each row into a date before it compared any, held
//! columns were made wide for it, and a day was counted as one row, whatever joined it. BETWEEN and `>=` of dates are the usual filter of a
//! report, and an IN list of dates a picked week: days in a row are one range, and a list of more than three ranges stays a list.
//!
//! A TIMESTAMPTZ's date is the one its zone's clock shows, and the range goes from midnight to midnight there; where that clock
//! shows a midnight twice, or never, the cast stays.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{BinaryExpr, InList};
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{lit, Expr, LogicalPlan, Operator};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::sync::Arc;

/// The most ranges an IN list of dates is asked as: a row is compared with each, where a list is one look.
const RANGES: usize = 3;

/// Asks a comparison of a moment's date with constants of the moment (the module's doc). It runs after the simplifier, which folds
/// the constants and turns a BETWEEN into two comparisons.
#[derive(Debug)]
pub struct ByDays;

impl OptimizerRule for ByDays {
    fn name(&self) -> &str { "pondra_by_days" }

    fn apply_order(&self) -> Option<ApplyOrder> { Some(ApplyOrder::BottomUp) }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        crate::optimize::rewrite_typed(plan, |e| dated(e).is_some(), asked)
    }
}

/// The moment whose date `e` compares with a constant, or looks up in a list of them.
fn dated(e: &Expr) -> Option<&Expr> {
    let of = match e {
        Expr::BinaryExpr(_) => compared(e)?.0,
        Expr::InList(InList { expr, list, .. }) if list.iter().all(|d| day(d).is_some()) => expr,
        _ => return None,
    };
    match of {
        Expr::Cast(c) if *c.field.data_type() == DataType::Date32 => Some(&c.expr),
        _ => None,
    }
}

/// What `e` compares with a day, and how: `DATE '2026-04-09' > x` as `x < DATE '2026-04-09'`.
fn compared(e: &Expr) -> Option<(&Expr, Operator, i32)> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = e else { return None };
    match (day(left), day(right)) {
        (None, Some(of)) => Some((left, *op, of)),
        (Some(of), None) => Some((right, op.swap()?, of)),
        _ => None,
    }
}

/// A DATE's constant, in days.
fn day(e: &Expr) -> Option<i32> {
    match e.as_literal() {
        Some(ScalarValue::Date32(day)) => *day,
        _ => None,
    }
}

/// `e`, a comparison of a moment's date, as one of the moment: the same for a NULL, which it is one for.
fn asked(e: &Expr, schema: &DFSchema) -> Option<Expr> {
    let x = dated(e)?;
    let info = SimplifyContext::builder().with_schema(Arc::new(schema.clone())).build();
    // (the moment, or the column it is made of, and its bounds: from the first midnight to before the last)
    let range = |first: i32, last: i32| match pondra_base::date_trunc::days_asked_of(x, first, last, &info) {
        Ok(PreimageResult::Range { expr, interval }) => {
            let (from, to) = interval.into_bounds();
            Some((expr, lit(from), lit(to)))
        }
        _ => None,
    };
    let within = |(x, from, to): (Expr, Expr, Expr)| x.clone().gt_eq(from).and(x.lt(to));
    let without = |(x, from, to): (Expr, Expr, Expr)| x.clone().lt(from).or(x.gt_eq(to));
    match e {
        Expr::BinaryExpr(_) => {
            let (_, op, of) = compared(e)?;
            let (x, from, to) = range(of, of)?;
            Some(match op {
                Operator::Eq => within((x, from, to)),
                Operator::NotEq => without((x, from, to)),
                Operator::Lt => x.lt(from),
                Operator::LtEq => x.lt(to),
                Operator::Gt => x.gt_eq(to),
                Operator::GtEq => x.gt_eq(from),
                Operator::IsNotDistinctFrom => x.clone().is_not_null().and(within((x, from, to))),
                Operator::IsDistinctFrom => without((x.clone(), from, to)).or(x.is_null()),
                _ => return None,
            })
        }
        Expr::InList(InList { list, negated, .. }) => {
            let mut days = list.iter().map(day).collect::<Option<Vec<_>>>()?;
            days.sort_unstable();
            days.dedup();
            let runs: Vec<&[i32]> = days.chunk_by(|a, b| a + 1 == *b).collect();
            if runs.len() > RANGES {
                return None;
            }
            let ranges = runs.into_iter().map(|run| range(run[0], *run.last()?)).collect::<Option<Vec<_>>>()?;
            match negated {
                false => ranges.into_iter().map(within).reduce(Expr::or),
                true => ranges.into_iter().map(without).reduce(Expr::and),
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Every comparison of a moment's date with constants, asked of a column (a range of it, as its plan shows) and of the same worked
    /// out (`x + z`, z no time at all: row by row), picks the same rows: in each unit, in zones whose clocks change, with NULLs.
    #[tokio::test]
    async fn a_dates_filter_is_asked_of_the_moment() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let rows = async |sql: &str| crate::engine::sql(&ctx, sql).await.unwrap_or_else(|e| panic!("{e:#}: {sql}")).collect().await.unwrap_or_else(|e| panic!("{e:#}: {sql}"));
        let at = "(TIMESTAMP(6) '2025-10-20' + n * INTERVAL '7 hours')";
        let columns: Vec<String> = ["Timestamp(s)", "Timestamp(ms)", "Timestamp(µs)", "Timestamp(ns)", "Timestamp(µs, \"UTC\")", "Timestamp(µs, \"+05:00\")", "Timestamp(ms, \"America/New_York\")", "Date32"]
            .iter()
            .enumerate()
            .map(|(i, t)| format!("CASE WHEN n % 50 <> 7 THEN arrow_cast({at}, '{t}') END AS c{i}"))
            .collect();
        let seen = rows(&format!("SELECT n, INTERVAL '0 hours' AS z, {} FROM (SELECT value AS n FROM generate_series(0, 400))", columns.join(", "))).await;
        ctx.register_table("seen", Arc::new(datafusion::datasource::MemTable::try_new(seen[0].schema(), vec![seen]).unwrap())).unwrap();
        let mut filters: Vec<String> = vec![];
        for op in ["=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"] {
            // (a day within, the ends of a zone's summer, and before and past every row)
            for day in ["2025-11-05", "2025-11-02", "1960-02-29", "2100-01-01"] {
                filters.push(format!("$ {op} DATE '{day}'"));
            }
        }
        filters.extend(
            [
                "$ BETWEEN '2025-11-01' AND '2025-11-30'",
                "$ NOT BETWEEN '2025-11-01' AND '2025-11-30'",
                "DATE '2025-12-01' > $",
                "$ IN ('2025-11-05', '2025-11-06', '2025-11-04', '2025-11-07', '2025-11-05')",
                "$ NOT IN ('2025-11-05', '2025-12-06', '2025-12-07')",
                "NOT ($ >= '2025-11-05')",
                "($ = '2025-11-05' OR $ = '2025-12-24') IS NULL",
            ]
            .map(String::from),
        );
        for c in 0..8 {
            for f in &filters {
                let picked = |x: String| format!("SELECT count(*) AS n, string_agg(n::VARCHAR, ' ' ORDER BY n) AS all FROM seen WHERE {}", f.replace('$', &format!("{x}::DATE")));
                let (asked, worked) = (picked(format!("c{c}")), picked(format!("(c{c} + z)")));
                let got = pretty_format_batches(&rows(&asked).await).unwrap().to_string();
                assert_eq!(got, pretty_format_batches(&rows(&worked).await).unwrap().to_string(), "{asked}");
                let plan = crate::engine::sql(&ctx, &asked).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
                assert!(!plan.contains("AS Date32)"), "{asked}: {plan}");
            }
        }
        // (four days apart stay a list; a clock that shows no midnight, as Beirut's on 2026-03-29, or a moment worked out, keeps the cast)
        for f in ["c2::DATE IN ('2025-11-05', '2025-11-07', '2025-11-09', '2025-11-11')", "arrow_cast(c2, 'Timestamp(µs, \"Asia/Beirut\")')::DATE = '2026-03-29'", "(c2 + z)::DATE = '2025-11-05'"] {
            let plan = crate::engine::sql(&ctx, &format!("SELECT n FROM seen WHERE {f}")).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
            assert!(plan.contains("AS Date32)"), "{f}: {plan}");
        }
    }
}
