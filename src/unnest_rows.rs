//! A value for each row that `unnest` makes. DataFusion plans `SELECT unnest(ARRAY[1,2,3]) AS u, gen_random_uuid() AS r` as
//! `Projection ← Unnest ← Projection`, and works the other items out in the lower projection, once for each input row: three
//! rows share one uuid, one `random()`, and `nextval('s')` gives 1, 1, 1. Postgres and DuckDB give each row its own. So a
//! volatile item of the lower projection moves above the Unnest, where it is worked out for each row the Unnest makes, and the
//! columns it reads are passed up through the lower projection. The plan's schema is the same as before.
//!
//! The list an Unnest unnests stays below (a volatile call inside it is still drawn once for each input row, as it is in
//! Postgres), and so does an item that a Sort of the same SELECT reads: that one is drawn as it was. A Sort of another SELECT,
//! one over a subquery's rows, reads the items as the rows give them, and does not hold them.

use crate::optimize::{any_step, expr_up, plans_told, Looks};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{Column, Result};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Projection, Unnest};
use datafusion::optimizer::analyzer::AnalyzerRule;
use std::collections::HashSet;

/// The analyzer rule. Runs before type coercion, beside `Lateral`: the moved items are typed with the rest of the plan.
#[derive(Debug)]
pub struct UnnestRows;

impl Looks for UnnestRows {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        matches!(step, LogicalPlan::Unnest(u) if matches!(u.input.as_ref(), LogicalPlan::Projection(p) if p.expr.iter().any(Expr::is_volatile)))
    }
}

impl AnalyzerRule for UnnestRows {
    fn name(&self) -> &str { "pondra_unnest_rows" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        // (most plans have no unnest over a volatile item: they are handed back as they came)
        if !any_step(&plan, &mut |p| self.looks(p, config)) {
            return Ok(plan);
        }
        let sorted = sorted_unnests(&plan);
        plans_told(plan, &mut |plan| match plan {
            LogicalPlan::Unnest(u) => match apart(&u, &sorted)? {
                Some(new) => Ok(Transformed::yes(new)),
                None => Ok(Transformed::no(LogicalPlan::Unnest(u))),
            },
            plan => Ok(Transformed::no(plan)),
        })
        .data()
    }
}

/// Each Unnest of the plan that a sort reads through, with the names the sort reads: the sort is of the same SELECT as the
/// Unnest's projection when it reaches the Unnest through the nodes the planner puts between them, and not through a subquery's
/// alias, which begins a query of its own.
fn sorted_unnests(plan: &LogicalPlan) -> Vec<(Unnest, HashSet<String>)> {
    let mut found = vec![];
    any_step(plan, &mut |p| {
        if let LogicalPlan::Sort(s) = p {
            let names: HashSet<String> = s.expr.iter().flat_map(|sort| sort.expr.column_refs().into_iter().map(|c| c.name.clone())).collect();
            reached(&s.input, &names, &mut found);
        }
        false
    });
    found
}

/// The Unnests `plan` reaches through projections, limits, filters and sorts, each with `names`.
fn reached(plan: &LogicalPlan, names: &HashSet<String>, found: &mut Vec<(Unnest, HashSet<String>)>) {
    match plan {
        LogicalPlan::Unnest(u) => found.push((u.clone(), names.clone())),
        LogicalPlan::Projection(_) | LogicalPlan::Limit(_) | LogicalPlan::Filter(_) | LogicalPlan::Sort(_) => {
            for input in plan.inputs() {
                reached(input, names, found);
            }
        }
        _ => {}
    }
}

/// `u` (an Unnest over a projection) with its volatile items worked out above it, or None where none moves. The new plan has
/// the same schema: a projection over the Unnest gives each of its columns by name, a moved item under its old name. `sorted` is
/// `sorted_unnests`: the names a sort of this Unnest's SELECT reads stay below it.
fn apart(u: &Unnest, sorted: &[(Unnest, HashSet<String>)]) -> Result<Option<LogicalPlan>> {
    let LogicalPlan::Projection(p) = u.input.as_ref() else { return Ok(None) };
    let unnested = |name: &str| u.exec_columns.iter().any(|c| c.name == name);
    let held: Vec<&str> = sorted.iter().filter(|(s, _)| s == u).flat_map(|(_, names)| names.iter().map(String::as_str)).collect();
    let moved: Vec<bool> =
        p.expr.iter().zip(p.schema.fields().iter()).map(|(e, f)| e.is_volatile() && !unnested(f.name()) && !held.contains(&f.name().as_str())).collect();
    if !moved.contains(&true) {
        return Ok(None);
    }
    // (the columns the moved items read: the kept projection passes each on, under a hidden name where it has no such column)
    let mut reads: Vec<Column> = vec![];
    for (e, _) in p.expr.iter().zip(&moved).filter(|(_, m)| **m) {
        for c in e.column_refs() {
            if !reads.contains(c) {
                reads.push(c.clone());
            }
        }
    }
    let mut exprs: Vec<Expr> = p.expr.iter().zip(&moved).filter(|(_, m)| !**m).map(|(e, _)| e.clone()).collect();
    let mut hidden: Vec<(Column, String)> = vec![];
    for (k, c) in reads.iter().enumerate() {
        if !exprs.iter().any(|e| matches!(e, Expr::Column(x) if x == c)) {
            let name = format!("__unnest_row_{k}");
            exprs.push(Expr::Column(c.clone()).alias(name.clone()));
            hidden.push((c.clone(), name));
        }
    }
    let kept = LogicalPlan::Projection(Projection::try_new(exprs, p.input.clone())?);
    let unnest = LogicalPlanBuilder::from(kept).unnest_columns_with_options(u.exec_columns.clone(), u.options.clone())?.build()?;
    // (each moved item, its columns read under the names the kept projection gave them)
    let mut moved_items: Vec<(&str, Expr)> = vec![];
    for (e, f) in p.expr.iter().zip(p.schema.fields().iter()).zip(&moved).filter(|(_, m)| **m).map(|((e, f), _)| (e, f)) {
        moved_items.push((f.name().as_str(), renamed(e.clone(), &hidden)?));
    }
    let mut out = vec![];
    for (qualifier, field) in u.schema.iter() {
        match moved_items.iter().find(|(name, _)| *name == field.name().as_str()) {
            Some((_, e)) => out.push(e.clone().alias_qualified(qualifier.cloned(), field.name().to_string())),
            None => out.push(Expr::Column(Column::new(qualifier.cloned(), field.name().to_string()))),
        }
    }
    let proj = Projection::try_new(out, std::sync::Arc::new(unnest))?;
    if proj.schema != u.schema {
        return Ok(None); // (the plan's schema is kept, or the plan stays as it was)
    }
    Ok(Some(LogicalPlan::Projection(proj)))
}

/// `e` with each column in `hidden` read under its hidden name.
fn renamed(e: Expr, hidden: &[(Column, String)]) -> Result<Expr> {
    if hidden.is_empty() {
        return Ok(e);
    }
    expr_up(e, &mut |x| {
        let found = match &x {
            Expr::Column(c) => hidden.iter().find(|(h, _)| h == c).map(|(_, n)| n.clone()),
            _ => None,
        };
        Ok(match found {
            Some(n) => Transformed::yes(Expr::Column(Column::from_name(n))),
            None => Transformed::no(x),
        })
    })
    .data()
}

#[cfg(test)]
mod tests {
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Each statement and the rows it answers, each row's cells joined by `|` (sorted). `t(a)` = 1, 2.
    const CASES: [(&str, &[&str]); 7] = [
        ("SELECT count(DISTINCT r) FROM (SELECT unnest(ARRAY[1,2,3]) AS u, gen_random_uuid() AS r) s", &["3"]),
        ("SELECT count(DISTINCT r) FROM (SELECT t.a, unnest(ARRAY[1,2,3]) AS u, random() AS r FROM t) s", &["6"]),
        ("SELECT count(*) FROM (SELECT a, unnest(ARRAY[1,2,3]) AS u, random() + a AS r FROM t) s WHERE r >= a", &["6"]),
        ("SELECT count(*) FROM (SELECT a, unnest(ARRAY[1,2,3]) AS u FROM t) s", &["6"]),
        ("SELECT count(*) FROM (SELECT unnest(ARRAY[random(), random()]) AS u FROM t) s", &["4"]),
        ("SELECT u, count(*) FROM (SELECT unnest(ARRAY[1,2]) AS u, random() AS r FROM t ORDER BY r) s GROUP BY u ORDER BY u", &["1|2", "2|2"]),
        ("WITH x AS (SELECT unnest(ARRAY[1,2,3]) AS u, random() AS id), y AS (SELECT * FROM x ORDER BY id LIMIT 3) SELECT count(DISTINCT id) FROM y", &["3"]),
    ];

    /// The rows of one statement as the engine plans it, each row's cells joined by `|`, sorted.
    async fn rows(sql: &str) -> anyhow::Result<Vec<String>> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let view = ctx.sql("SELECT * FROM (VALUES (1), (2)) t(a)").await?;
        ctx.register_table("t", view.into_view())?;
        let plan = crate::engine::planned(&ctx, sql).await?;
        let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
        let mut out = vec![];
        for b in batches {
            for r in 0..b.num_rows() {
                let cells: Vec<String> = b.columns().iter().map(|c| datafusion::arrow::util::display::array_value_to_string(c, r).unwrap_or_default()).collect();
                out.push(cells.join("|"));
            }
        }
        out.sort();
        Ok(out)
    }

    /// A plan with no volatile item beside an unnest is the plan it was: the rule hands it back unchanged, and one with such an
    /// item is changed.
    #[tokio::test]
    async fn a_plan_without_a_volatile_item_beside_an_unnest_is_unchanged() -> anyhow::Result<()> {
        use datafusion::optimizer::analyzer::AnalyzerRule;
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let view = ctx.sql("SELECT * FROM (VALUES (1), (2)) t(a)").await?;
        ctx.register_table("t", view.into_view())?;
        let config = datafusion::common::config::ConfigOptions::default();
        let plain = ctx.sql("SELECT a, unnest(ARRAY[1,2,3]) AS u FROM t").await?.into_unoptimized_plan();
        assert_eq!(super::UnnestRows.analyze(plain.clone(), &config)?, plain);
        let volatile = ctx.sql("SELECT a, unnest(ARRAY[1,2,3]) AS u, random() AS r FROM t").await?.into_unoptimized_plan();
        assert_ne!(super::UnnestRows.analyze(volatile.clone(), &config)?, volatile);
        Ok(())
    }

    #[tokio::test]
    async fn each_row_an_unnest_makes_has_its_own_volatile_value() {
        for (sql, want) in CASES {
            let mut want: Vec<String> = want.iter().map(|s| s.to_string()).collect();
            want.sort();
            assert_eq!(rows(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")), want, "{sql}");
        }
    }
}
