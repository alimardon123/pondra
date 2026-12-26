//! A page of joined rows takes its rows first, then joins them: `SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON
//! c.id = o.customer ORDER BY o.id DESC LIMIT 20`, an application's list page. DataFusion joins every order to its customer,
//! reading them all, and then keeps twenty.
//!
//! A LEFT JOIN hands up each row of its kept side, once or more. So where a sort that keeps its first `n` rows goes by the
//! kept side's columns alone, those `n` are made of that side's first `n`: the same sort is put under the join too, down a
//! chain of such joins. The one above stays, as a row may have met several. A RIGHT JOIN is one from its other side, and a
//! JOIN by a FOREIGN KEY that Pondra enforces is one too (`linked.rs`).
//!
//! Only for a page (`MOST`), and not where the kept side is known to be hardly longer: every row would be sorted twice.

use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{Column, JoinType, Result};
use datafusion::logical_expr::expr::Sort as SortExpr;
use datafusion::logical_expr::{Expr, Join, Limit, LogicalPlan, Projection, Sort, SubqueryAlias};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::sync::Arc;

/// The most rows of a page.
const MOST: usize = 10_000;

/// Puts the sort under the join (the module's doc). After the filters are pushed down: a WHERE on the other side makes the
/// LEFT JOIN an inner one, which drops rows.
#[derive(Debug)]
pub(crate) struct PageFirst;

impl OptimizerRule for PageFirst {
    fn name(&self) -> &str { "page_first" }

    fn apply_order(&self) -> Option<ApplyOrder> { Some(ApplyOrder::TopDown) } // (the sort it adds is met next, and goes down again)

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Sort(Sort { expr, input, fetch: Some(n) }) = &plan else { return Ok(Transformed::no(plan)) };
        if *n > MOST {
            return Ok(Transformed::no(plan));
        }
        Ok(match cut(input, expr.clone(), *n)? {
            Some(input) => Transformed::yes(LogicalPlan::Sort(Sort { expr: expr.clone(), input: Arc::new(input), fetch: Some(*n) })),
            None => Transformed::no(plan),
        })
    }
}

/// `plan` with the kept side of its outer join cut to its first `n` rows by `by`, through the steps that hand each row on;
/// None where there is no such join, or nothing to gain.
fn cut(plan: &LogicalPlan, by: Vec<SortExpr>, n: usize) -> Result<Option<LogicalPlan>> {
    Ok(match plan {
        LogicalPlan::Projection(p) => {
            let Some(by) = below(by, plan) else { return Ok(None) };
            cut(&p.input, by, n)?.map(|input| Projection::try_new_with_schema(p.expr.clone(), Arc::new(input), Arc::clone(&p.schema))).transpose()?.map(LogicalPlan::Projection)
        }
        LogicalPlan::SubqueryAlias(a) => {
            let Some(by) = below(by, plan) else { return Ok(None) };
            cut(&a.input, by, n)?.map(|input| SubqueryAlias::try_new(Arc::new(input), a.alias.clone())).transpose()?.map(LogicalPlan::SubqueryAlias)
        }
        LogicalPlan::Join(j) if !crate::asof::marked(j) => {
            let kept = match j.join_type {
                JoinType::Left => &j.left,
                JoinType::Right => &j.right,
                _ => return Ok(None),
            };
            let own = by.iter().all(|k| matches!(&k.expr, Expr::Column(c) if kept.schema().has_column(c)));
            if !own || !crate::optimize::longer(kept, n) {
                return Ok(None);
            }
            let first = Arc::new(LogicalPlan::Sort(Sort { expr: by, input: Arc::clone(kept), fetch: Some(n) }));
            let (left, right) = if j.join_type == JoinType::Left { (first, Arc::clone(&j.right)) } else { (Arc::clone(&j.left), first) };
            Some(LogicalPlan::Join(Join { left, right, ..j.clone() }))
        }
        _ => None,
    })
}

/// `by`, keys that are columns of `plan`'s, as what each is under it (`under`); None where one is none.
fn below(by: Vec<SortExpr>, plan: &LogicalPlan) -> Option<Vec<SortExpr>> {
    by.into_iter().map(|k| Some(SortExpr { expr: Expr::Column(under(plan, k.expr.try_as_col()?)?), ..k })).collect()
}

/// What `c`, a column of `plan`'s, is under it, where `plan` gives columns their names; None where it isn't a column there, or is
/// none here.
pub(crate) fn under(plan: &LogicalPlan, c: &Column) -> Option<Column> {
    let i = plan.schema().maybe_index_of_column(c)?;
    match plan {
        LogicalPlan::Projection(p) => p.expr[i].clone().unalias().try_as_col().cloned(),
        LogicalPlan::SubqueryAlias(a) => Some(Column::from(a.input.schema().qualified_field(i))),
        _ => None,
    }
}

/// Whether a LIMIT keeps a page's rows, as far as it says how many.
#[cfg(feature = "lake")]
pub(crate) fn few(l: &Limit) -> bool {
    use datafusion::logical_expr::{FetchType, SkipType};
    matches!((l.get_skip_type(), l.get_fetch_type()), (Ok(SkipType::Literal(skip)), Ok(FetchType::Literal(Some(n)))) if skip.saturating_add(n) <= MOST)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};

    async fn session(on: bool) -> Result<SessionContext> {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(4), Arc::new(RuntimeEnv::default()));
        let rules = crate::optimize::rules().into_iter().filter(|r| on || r.name() != "page_first").collect();
        let ctx = SessionContext::new_with_state(SessionStateBuilder::new_from_existing(ctx.state()).with_optimizer_rules(rules).build());
        for sql in [
            "CREATE TABLE o AS SELECT v AS id, CASE WHEN v % 9 = 0 THEN NULL ELSE v % 1500 END AS c, v % 50 AS day, v % 3 AS shop FROM generate_series(1, 20000) AS t(v)",
            "CREATE TABLE c AS SELECT v AS id, 'name ' || v AS name, v % 20 AS town FROM generate_series(0, 1200) AS t(v)",
            "CREATE TABLE t AS SELECT v AS id, 'town ' || v AS town FROM generate_series(0, 15) AS t(v)",
            "CREATE TABLE tag AS SELECT v % 700 AS c, v AS tag FROM generate_series(0, 3000) AS t(v)",
        ] {
            ctx.sql(sql).await?.collect().await?;
        }
        Ok(ctx)
    }

    /// How many sorts of `n` rows `sql`'s plan has, and its answer.
    async fn answer(ctx: &SessionContext, sql: &str, n: usize) -> Result<(usize, String)> {
        let df = ctx.sql(sql).await?;
        let sorts = df.clone().into_optimized_plan()?.display_indent().to_string().matches(&format!("fetch={n}")).count();
        Ok((sorts, pretty_format_batches(&df.collect().await?)?.to_string()))
    }

    /// The sort goes under each LEFT JOIN whose kept side its keys are of, and each answer is what it was.
    #[tokio::test]
    async fn a_page_is_taken_before_its_joins() -> Result<()> {
        let (with, without) = (session(true).await?, session(false).await?);
        for (sql, n, sorts) in [
            ("SELECT o.id, c.name FROM o LEFT JOIN c ON c.id = o.c ORDER BY o.id DESC LIMIT 20", 20, 2),
            ("SELECT c.name, o.id AS n FROM o LEFT JOIN c ON c.id = o.c WHERE o.shop = 1 ORDER BY n LIMIT 5 OFFSET 30", 35, 2),
            ("SELECT c.name, o.id FROM c RIGHT JOIN o ON c.id = o.c ORDER BY o.day DESC, o.id LIMIT 7", 7, 2),
            ("SELECT o.id, c.name, t.town FROM o LEFT JOIN c ON c.id = o.c LEFT JOIN t ON t.id = c.town ORDER BY o.day, o.id DESC LIMIT 9", 9, 3),
            ("SELECT o.id FROM o LEFT JOIN tag g ON g.c = o.c ORDER BY o.id DESC LIMIT 11", 11, 2), // (some meet several)
            ("SELECT q.k, q.name FROM (SELECT o.id AS k, c.name FROM o LEFT JOIN c ON c.id = o.c AND c.town > 3) AS q ORDER BY q.k LIMIT 6", 6, 2),
            ("SELECT o.c, o.id FROM o LEFT JOIN c ON c.id = o.c ORDER BY o.c NULLS FIRST, o.id LIMIT 8", 8, 2),
            // (a key of the other side, one worked out, a join that drops rows, a side of no more rows, a long page)
            ("SELECT o.id, c.name FROM o LEFT JOIN c ON c.id = o.c ORDER BY c.name, o.id LIMIT 20", 20, 1),
            ("SELECT o.id, c.name FROM o LEFT JOIN c ON c.id = o.c WHERE c.town = 3 ORDER BY o.id LIMIT 20", 20, 1),
            ("SELECT o.id, c.name FROM o LEFT JOIN c ON c.id = o.c WHERE c.id IS NULL ORDER BY o.id LIMIT 20", 20, 1),
            ("SELECT o.id, c.name FROM o JOIN c ON c.id = o.c ORDER BY o.id LIMIT 20", 20, 1),
            ("SELECT o.id, c.name FROM o FULL JOIN c ON c.id = o.c ORDER BY o.id, c.name LIMIT 20", 20, 1),
            ("SELECT t.id, c.name FROM t LEFT JOIN c ON c.town = t.id ORDER BY t.id, c.name LIMIT 20", 20, 1),
            ("SELECT t.id, o.id AS o FROM (SELECT * FROM t LIMIT 16) t LEFT JOIN o ON o.day = t.id AND o.id < 60 ORDER BY t.id LIMIT 1000", 1000, 1),
            ("SELECT o.id, c.name FROM o LEFT JOIN c ON c.id = o.c ORDER BY o.id LIMIT 10001", 10_001, 1),
        ] {
            let ((found, now), (_, was)) = (answer(&with, sql, n).await?, answer(&without, sql, n).await?);
            assert_eq!(now, was, "{sql}");
            assert_eq!(found, sorts, "{sql}");
        }
        Ok(())
    }
}
