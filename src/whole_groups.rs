//! A GROUP BY groups by what it names. DataFusion's planner adds each column that a plain key tells (one of a table grouped by
//! its PRIMARY KEY) to the GROUP BY, so that a SELECT may name it, and beside ROLLUP, CUBE or GROUPING SETS it adds it to every
//! set: `GROUP BY id, ROLLUP (id, c)` never rolled `c` up, without a word (55.1, 12-22). Here the plain keys are written as
//! one set of their own, `GROUPING SETS ((id)), ROLLUP (id, c)`, which means the same and has nothing added to it.

use crate::text;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, Result};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Aggregate, Expr as Planned, GroupingSet, LogicalPlan};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Expr, GroupByExpr, Select, VisitorMut};
use std::ops::ControlFlow;

/// Whether `sql` may have such a GROUP BY.
pub fn wanted(sql: &str) -> bool { text::has_word_ci(sql, &["rollup", "cube", "grouping"]) }

/// A statement whose GROUP BYs are written so, and the columns that their sets name.
pub struct Whole {
    stmt: Statement,
    in_sets: Vec<String>,
}

/// `stmt` written so, where it has such a GROUP BY.
pub fn whole(stmt: &Statement) -> Option<Whole> {
    let mut stmt = stmt.clone();
    let mut in_sets = InSets::default();
    let mut at = &mut stmt;
    while let Statement::Explain(e) = at {
        at = &mut e.statement;
    }
    if let Statement::Statement(s) = at {
        let _ = crate::walk::visit_mut(s.as_mut(), &mut in_sets);
    }
    (!in_sets.0.is_empty()).then_some(Whole { stmt, in_sets: in_sets.0 })
}

#[derive(Default)]
struct InSets(Vec<String>);

impl VisitorMut for InSets {
    type Break = ();

    fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<()> {
        let GroupByExpr::Expressions(by, _) = &mut s.group_by else { return ControlFlow::Continue(()) };
        let sets = |e: &Expr| matches!(e, Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_));
        // (a position, `GROUP BY 1, ROLLUP (c)`, is read only where it stands plain)
        if !by.iter().any(sets) || by.iter().all(sets) || by.iter().any(|e| matches!(e, Expr::Value(_))) {
            return ControlFlow::Continue(());
        }
        let (sets, plain): (Vec<_>, Vec<_>) = std::mem::take(by).into_iter().partition(sets);
        for e in &sets {
            let (Expr::Rollup(s) | Expr::Cube(s) | Expr::GroupingSets(s)) = e else { continue };
            self.0.extend(s.iter().flatten().filter_map(|e| match e {
                Expr::Identifier(c) => Some(text::ident(c)),
                Expr::CompoundIdentifier(c) => c.last().map(text::ident),
                _ => None,
            }));
        }
        *by = std::iter::once(Expr::GroupingSets(vec![plain])).chain(sets).collect();
        ControlFlow::Continue(())
    }
}

impl Whole {
    /// Its plan. One that names a column beside its GROUP BY, which a key may tell, is planned `as_written`, and refused
    /// where a column of the sets was then added to each of them.
    pub async fn planned(self, state: &SessionState, as_written: Statement) -> Result<LogicalPlan> {
        match state.statement_to_plan(self.stmt).await {
            Err(e) if e.to_string().contains("must appear in the GROUP BY clause") => {}
            plan => return plan,
        }
        let plan = state.statement_to_plan(as_written).await?;
        let mut added = None;
        crate::optimize::steps_seen(&plan, &mut |p| {
            if let LogicalPlan::Aggregate(a) = p {
                added = added_to_each(a, &self.in_sets);
            }
            Ok(if added.is_some() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })?;
        match added {
            None => Ok(plan),
            Some(c) => Err(crate::codes::for_datafusion(crate::codes::coded(
                "0A000",
                format!("a GROUP BY of a key beside ROLLUP, CUBE or GROUPING SETS of a column it tells (\"{c}\"), and a column in neither: name every column of the SELECT in the GROUP BY"),
            ))),
        }
    }
}

/// A column of `in_sets` that stands in each set of `a` and that a key there tells.
fn added_to_each(a: &Aggregate, in_sets: &[String]) -> Option<String> {
    let [Planned::GroupingSet(GroupingSet::GroupingSets(sets))] = &a.group_expr[..] else { return None };
    let schema = a.input.schema();
    let column = |i: &usize| Column::from(schema.qualified_field(*i));
    let in_each = |c: &Column| sets.iter().all(|s| s.iter().any(|e| matches!(e, Planned::Column(of) if of == c)));
    schema.functional_dependencies().iter().filter(|d| d.source_indices.iter().all(|i| in_each(&column(i)))).find_map(|d| {
        d.target_indices.iter().filter(|i| !d.source_indices.contains(i)).map(column).find(|c| in_sets.contains(&c.name) && in_each(c)).map(|c| c.name)
    })
}

#[cfg(test)]
mod tests {
    use datafusion::sql::parser::DFParser;

    #[test]
    fn plain_keys_beside_sets_are_a_set_of_their_own() {
        for (sql, want) in [
            ("SELECT id, c FROM t GROUP BY id, ROLLUP (id, c)", Some("SELECT id, c FROM t GROUP BY GROUPING SETS ((id)), ROLLUP (id, c)")),
            ("SELECT 1 FROM t GROUP BY CUBE (a), b, d + 1", Some("SELECT 1 FROM t GROUP BY GROUPING SETS ((b, d + 1)), CUBE (a)")),
            ("SELECT * FROM (SELECT a FROM t GROUP BY a, GROUPING SETS ((b), ())) q", Some("SELECT * FROM (SELECT a FROM t GROUP BY GROUPING SETS ((a)), GROUPING SETS ((b), ())) q")),
            ("SELECT id, c FROM t GROUP BY ROLLUP (id, c)", None),
            ("SELECT id, c FROM t GROUP BY 1, ROLLUP (c)", None),
            ("SELECT id, c FROM t GROUP BY id, c", None),
        ] {
            let made = super::whole(&DFParser::parse_sql(sql).unwrap().pop_front().unwrap());
            assert_eq!(made.map(|w| w.stmt.to_string().replace(" AS q", " q")).as_deref(), want, "{sql}");
        }
    }
}
