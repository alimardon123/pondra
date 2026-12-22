//! `FROM t AS v (a)` and `WITH w (a) AS (…)`: a list of column names may be shorter than what it names, and the columns past
//! it keep the names they have, as Postgres and DuckDB have it. DataFusion wants a name for each.

use crate::codes::refused;
use crate::text;
use datafusion::common::Result;
use datafusion::logical_expr::{Expr as Planned, LogicalPlan, LogicalPlanBuilder};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Query, SelectItem, SetExpr, TableAlias, TableAliasColumnDef, TableFactor, TableWithJoins, VisitorMut, WildcardAdditionalOptions};
use std::ops::ControlFlow;

/// The names a table's or a subquery's alias lists, taken off it: `true_keys::Relations` plans it without them.
pub fn taken(relation: &mut TableFactor) -> Vec<TableAliasColumnDef> {
    match relation {
        TableFactor::Table { args: None, alias: Some(alias), .. } | TableFactor::Derived { alias: Some(alias), .. } => std::mem::take(&mut alias.columns),
        _ => vec![],
    }
}

/// `plan`, a relation under its alias, with its first columns under the `names` listed.
pub fn named(plan: LogicalPlan, names: Vec<String>) -> Result<LogicalPlan> {
    let LogicalPlan::SubqueryAlias(under) = plan else { return Ok(plan) };
    let columns = under.input.schema().columns();
    if names.len() > columns.len() {
        return Err(refused("42P10", format!("table \"{}\" has {} columns available but {} columns specified", under.alias, columns.len(), names.len())));
    }
    let mut names = names.into_iter();
    let list = columns.into_iter().map(Planned::Column).map(|c| match names.next() {
        Some(name) => c.alias(name),
        None => c,
    });
    LogicalPlanBuilder::from(under.input).project(list)?.alias(under.alias)?.build()
}

/// Whether `sql` may name a WITH's columns.
pub fn wanted(sql: &str) -> bool { text::has_word_ci(sql, &["with"]) }

/// Each `WITH w (a) AS (q)` of `stmt` that may name fewer columns than `q` has, as `WITH w AS (SELECT * FROM (q) AS w (a))`.
pub fn made(stmt: &mut Statement) {
    match stmt {
        Statement::Statement(s) => {
            let _ = crate::walk::visit_mut(s.as_mut(), &mut Withs);
        }
        Statement::Explain(e) => made(&mut e.statement),
        _ => {}
    }
}

struct Withs;

impl VisitorMut for Withs {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        // (a recursive one's own terms read it by the names listed)
        for cte in q.with.iter_mut().filter(|w| !w.recursive).flat_map(|w| &mut w.cte_tables) {
            if cte.alias.columns.is_empty() || width(&cte.query.body) == Some(cte.alias.columns.len()) {
                continue;
            }
            let alias = TableAlias { columns: std::mem::take(&mut cte.alias.columns), ..cte.alias.clone() };
            let all = SelectItem::Wildcard(WildcardAdditionalOptions::default());
            let under = std::mem::replace(&mut *cte.query, text::query_of(text::select_of(vec![], vec![], None)));
            let from = TableWithJoins { relation: TableFactor::Derived { lateral: false, subquery: Box::new(under), alias: Some(alias), sample: None }, joins: vec![] };
            *cte.query = text::query_of(text::select_of(vec![all], vec![from], None));
        }
        ControlFlow::Continue(())
    }
}

/// How many columns a query's body has, where it says so itself: no `*` in its list.
fn width(body: &SetExpr) -> Option<usize> {
    match body {
        SetExpr::Select(s) => s.projection.iter().all(|i| matches!(i, SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. })).then_some(s.projection.len()),
        SetExpr::SetOperation { left, .. } => width(left),
        SetExpr::Query(q) => width(&q.body),
        SetExpr::Values(v) => v.rows.first().map(|r| r.len()),
        _ => None,
    }
}
