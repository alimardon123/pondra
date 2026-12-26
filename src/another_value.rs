//! Whether a row's key has another value somewhere: `EXISTS (… WHERE y.k = x.k AND y.v <> x.v)`, its NOT EXISTS, and a join on
//! such a condition of which one side alone is asked for (TPC-DS q95's orders sent from more than one warehouse). The join looks
//! at each pair of rows of a key: with twelve rows a key, at twelve times as many as there are.
//!
//! Two values of a key's answer for all of them: some `y.v` isn't `x.v` exactly where the least or the greatest isn't. So `y` is
//! grouped by its key first, to those two, and each row of `x` meets one row. A NULL on either side is no match, before and after.
//!
//! Only where the tables' counts say that it pays: many rows a key, and as many rows in `x` as `y` has keys at least. Fewer would
//! be looked up in `y` one by one, which grouping it would keep from them (TPC-H q21's late suppliers; TPC-DS q94 and q16, whose
//! sales three filtered tables cut first: a join's rows are weighed as the order of joins weighs them, `optimize::weighed`).
use crate::optimize::weighed;
use crate::undecided::safe;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, DFSchema, JoinType, Result};
use datafusion::functions_aggregate::expr_fn::{max, min};
use datafusion::logical_expr::logical_plan::Join;
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::collections::HashSet;
use std::sync::Arc;

/// The rows a key of `y` has, at the least, for them to be grouped first.
const ROWS_A_KEY: u64 = 4;

#[derive(Debug, Default)]
pub(crate) struct AnotherValue {
    /// Whatever the counts say (a test's).
    always: bool,
}

impl OptimizerRule for AnotherValue {
    fn name(&self) -> &str { "another_value" }

    fn apply_order(&self) -> Option<ApplyOrder> { Some(ApplyOrder::BottomUp) }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(join) = &plan else { return Ok(Transformed::no(plan)) };
        Ok(match grouped(join, self.always)? {
            Some(join) => Transformed::yes(join),
            None => Transformed::no(plan),
        })
    }
}

/// `join` with `y` grouped to its keys' least and greatest values, where it is such a join and that pays.
fn grouped(join: &Join, always: bool) -> Result<Option<LogicalPlan>> {
    let Some(Expr::BinaryExpr(BinaryExpr { left, op: Operator::NotEq, right })) = &join.filter else { return Ok(None) };
    if !matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti) || join.null_aware || join.on.is_empty() {
        return Ok(None);
    }
    let (x, y) = (join.left.schema(), join.right.schema());
    let of = |e: &Expr, schema: &DFSchema| {
        let columns = e.column_refs();
        !columns.is_empty() && columns.iter().all(|c| schema.has_column(c)) && !e.is_volatile()
    };
    let (one, other) = match (of(left, x) && of(right, y), of(right, x) && of(left, y)) {
        (true, false) => (left, right),
        (false, true) => (right, left),
        _ => return Ok(None),
    };
    let keys: Vec<Expr> = join.on.iter().map(|(_, k)| k.clone()).collect();
    let apart = keys.iter().collect::<HashSet<_>>().len() == keys.len();
    // (every row of `y` gives its value now, those of a key no row of `x` has too: one that can't fail)
    let whole = safe(other, y) && ordered(other.to_field(y)?.1.as_ref());
    if !apart || !whole || !(always || pays(join, &keys)) {
        return Ok(None);
    }
    let name = |of: &str| format!("__{of}_value");
    let ends = [min(other.as_ref().clone()).alias(name("least")), max(other.as_ref().clone()).alias(name("greatest"))];
    let y = LogicalPlanBuilder::from(join.right.clone()).aggregate(keys, ends)?.build()?;
    let column = |i: usize| Expr::Column(Column::from(y.schema().qualified_field(i)));
    let on: Vec<(Expr, Expr)> = join.on.iter().enumerate().map(|(i, (l, _))| (l.clone(), column(i))).collect();
    let differs = |i: usize| one.as_ref().clone().not_eq(column(i));
    let filter = differs(on.len()).or(differs(on.len() + 1));
    let join = Join::try_new(join.left.clone(), Arc::new(y), on, Some(filter), join.join_type, join.join_constraint, join.null_equality, false)?;
    Ok(Some(LogicalPlan::Join(join)))
}

/// Whether a field's values stand in one order in which only equal ones are neither before nor after (a float's NaN and its zeros
/// of two signs don't in every comparison, nor a jsonb, which is held as a text).
fn ordered(f: &Field) -> bool {
    use DataType::*;
    let t = f.data_type();
    !crate::sql_order::keyed(f) && (t.is_integer() || t.is_decimal() || matches!(t, Date32 | Date64 | Time32(_) | Time64(_) | Timestamp(..) | Utf8 | LargeUtf8 | Utf8View))
}

/// Whether `y`'s rows are many a key, and its keys no more than `x`'s rows.
fn pays(join: &Join, keys: &[Expr]) -> bool {
    let (Some(x), Some(y)) = (weighed(&join.left), weighed(&join.right)) else { return false };
    let values = keys.iter().map(|k| y.of(k)).try_fold(1u64, |all, n| Some(all.saturating_mul(n?)));
    values.is_some_and(|n| n <= x.rows && n.saturating_mul(ROWS_A_KEY) <= y.rows)
}

#[cfg(test)]
mod tests {
    use super::AnotherValue;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// EXISTS, NOT EXISTS and a join asked for one side answer as they did, over keys of one row and of many, NULL keys and values on
    /// both sides, values that are worked out, and every kind of value; and what isn't such a condition stays as it is.
    #[tokio::test]
    async fn the_least_and_the_greatest_answer_for_all_values() {
        let session = || crate::engine::session(SessionConfig::new().with_target_partitions(3).with_batch_size(100), Arc::new(RuntimeEnv::default()));
        let (plain, grouped) = (session(), session());
        grouped.add_optimizer_rule(Arc::new(AnotherValue { always: true }));
        for ctx in [&plain, &grouped] {
            for (table, rows, keys) in [("x", 900, 250), ("y", 1500, 200)] {
                let made = format!(
                    "CREATE TABLE {table} AS SELECT CASE WHEN v % 41 = 0 THEN NULL ELSE v * 7919 % {keys} END AS k, v % 3 AS k2, CASE WHEN v % 17 = 0 OR v * 7919 % {keys} = 5 THEN NULL ELSE (v * 31 + {rows}) % 97 % 3 END AS v,
                        CASE WHEN v % 13 = 0 THEN NULL ELSE 'a value of some length ' || (v * 13 % 101 % 2) END AS s, DATE '2024-01-01' + CAST(v * 11 % 103 % 2 AS INT) AS d, to_jsonb(CAST(CASE WHEN v % 3 = 0 THEN '1.0' WHEN v % 3 = 1 THEN '1.00' ELSE '1.5' END AS DOUBLE)) AS doc, CAST(v * 17 % 107 % 2 AS DECIMAL(9, 2)) AS m, CAST(v * 19 % 109 % 2 AS DOUBLE) AS f
                     FROM generate_series(1, {rows}) s(v)"
                );
                ctx.sql(&made).await.unwrap().collect().await.unwrap();
            }
        }
        async fn run(ctx: &SessionContext, sql: &str) -> (bool, Vec<String>) {
            let plan = ctx.sql(sql).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
            let mut rows = vec![];
            for b in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
                rows.extend((0..b.num_rows()).map(|r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join("|")));
            }
            rows.sort();
            (plan.contains("__least_value"), rows)
        }
        let exists = |on: &str| [format!("SELECT * FROM x WHERE EXISTS (SELECT 1 FROM y WHERE {on})"), format!("SELECT * FROM x WHERE NOT EXISTS (SELECT 1 FROM y WHERE {on})")];
        let mut asked: Vec<(String, bool)> = vec![];
        for (on, is) in [
            ("y.k = x.k AND y.v <> x.v", true),
            ("x.k = y.k AND x.s <> y.s", true),
            ("y.k = x.k AND y.k2 = x.k2 AND y.d <> x.d", true),
            ("y.k = x.k AND y.m <> x.m AND y.k2 = 1", true),
            ("y.k = x.k AND y.m + y.m <> x.v", true),
            ("y.k = x.k AND y.v + 1 <> x.v * 2", false), // (a BIGINT's sum may not fit, on a row no `x` meets)
            ("y.k = x.k AND y.v > 0 AND 10 / y.v <> x.v", false),
            ("y.k = x.k AND y.doc <> x.doc", false),
            ("y.k = x.k AND y.f <> x.f", false),
            ("y.k = x.k AND y.v < x.v", false),
            ("y.k = x.k AND y.v <> x.v AND y.d <> x.d", false),
            ("y.k = x.k AND y.v + x.k2 <> x.v", false),
        ] {
            asked.extend(exists(on).map(|sql| (sql, is)));
        }
        asked.push(("SELECT DISTINCT a.k FROM y a, y b WHERE a.k = b.k AND a.v <> b.v".into(), true));
        asked.push(("SELECT k FROM x WHERE k IN (SELECT a.k FROM y a, y b WHERE a.k = b.k AND a.d <> b.d)".into(), true));
        asked.push(("SELECT count(*) FROM y a, y b WHERE a.k = b.k AND a.v <> b.v".into(), false));
        for (sql, is) in asked {
            let ((was, want), (now, got)) = (run(&plain, &sql).await, run(&grouped, &sql).await);
            assert_eq!((was, now), (false, is), "{sql}");
            assert!(!want.is_empty(), "{sql}");
            assert_eq!(got, want, "{sql}");
        }
    }
}
