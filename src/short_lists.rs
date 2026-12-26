//! `FROM t AS v (a)` and `WITH w (a) AS (…)`: a list of column names may be shorter than what it names, and the columns past
//! it keep the names they have, as Postgres and DuckDB have it. DataFusion wants a name for each, and no name twice: a column
//! past the list whose name the list gives another is `a_1`, as DuckDB names it.

use crate::codes::refused;
use crate::text;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{Expr as Planned, LogicalPlan, LogicalPlanBuilder};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Cte, Expr, Ident, Query, SelectItem, SetExpr, TableAlias, TableAliasColumnDef, TableFactor, TableWithJoins, VisitorMut, WildcardAdditionalOptions};
use std::ops::ControlFlow;

/// The names a table's or a subquery's alias lists, taken off it: `true_keys::Relations` plans it without them.
pub fn taken(relation: &mut TableFactor) -> Vec<TableAliasColumnDef> {
    match relation {
        TableFactor::Table { args: None, alias: Some(alias), .. } | TableFactor::Derived { alias: Some(alias), .. } => std::mem::take(&mut alias.columns),
        _ => vec![],
    }
}

/// The lists a statement's own text has (a write's, a table function's), by the name of what they name: each is as long as
/// that, or a value would be left out unsaid. With what one that isn't is refused as, from the names' number and the columns'.
const WHOLE: [(&str, fn(usize, usize) -> DataFusionError); 3] = [
    (crate::rules::rows::GIVEN, crate::rules::rows::planned_width_refused),
    (crate::rules::said::WHOLE, crate::rules::said::planned_width_refused),
    (crate::expander::ROWS, crate::expander::width_refused),
];

/// `plan`, a relation under its alias, with its first columns under the `names` listed.
pub fn named(plan: LogicalPlan, names: Vec<String>) -> Result<LogicalPlan> {
    let LogicalPlan::SubqueryAlias(under) = plan else { return Ok(plan) };
    let columns = under.input.schema().columns();
    let whole = WHOLE.iter().find(|(name, _)| under.alias.table() == *name);
    if let Some((_, refused)) = whole.filter(|_| names.len() != columns.len()) {
        return Err(refused(names.len(), columns.len()));
    }
    if names.len() > columns.len() {
        return Err(refused("42P10", format!("table \"{}\" has {} columns available but {} columns specified", under.alias, columns.len(), names.len())));
    }
    let past: Vec<String> = columns[names.len()..].iter().map(|c| c.name.clone()).collect();
    let taken = |n: &String| names.contains(n);
    let own = past.iter().map(|n| match taken(n) {
        true => (1..).map(|k| format!("{n}_{k}")).find(|n| !taken(n) && !past.contains(n)).expect("a free name"),
        false => n.clone(),
    });
    let all = names.iter().cloned().chain(own);
    let list: Vec<Planned> = columns.iter().cloned().zip(all).map(|(c, name)| if c.name == name { Planned::Column(c) } else { Planned::Column(c).alias(name) }).collect();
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
        let Some(with) = &mut q.with else { return ControlFlow::Continue(()) };
        for cte in &mut with.cte_tables {
            if cte.alias.columns.is_empty() || width(&cte.query.body) == Some(cte.alias.columns.len()) {
                continue;
            }
            // (one that reads itself does so by the names listed, so they are listed whole)
            if with.recursive && reads_itself(cte) {
                let past: Option<Vec<Ident>> = names(&cte.query.body).into_iter().skip(cte.alias.columns.len()).collect();
                cte.alias.columns.extend(past.unwrap_or_default().into_iter().map(|name| TableAliasColumnDef { name, data_type: None }));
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

fn reads_itself(cte: &Cte) -> bool {
    crate::walk::visit_relations(&cte.query, |r| match r.0.last().and_then(|p| p.as_ident()) {
        Some(i) if r.0.len() == 1 && i.value.eq_ignore_ascii_case(&cte.alias.name.value) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break()
}

/// The names of the columns of a query's body, its first SELECT's: a column's, or an item's AS.
fn names(body: &SetExpr) -> Vec<Option<Ident>> {
    match body {
        SetExpr::Select(s) => s.projection.iter().map(|i| match i {
            SelectItem::ExprWithAlias { alias, .. } => Some(alias.clone()),
            SelectItem::UnnamedExpr(Expr::Identifier(name)) => Some(name.clone()),
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(path)) => path.last().cloned(),
            _ => None,
        }).collect(),
        SetExpr::SetOperation { left, .. } => names(left),
        SetExpr::Query(q) => names(&q.body),
        _ => vec![],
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
