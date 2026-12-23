//! An outer query's total inside a subquery: `SELECT (SELECT max(o.v)) FROM o` is one row, the table's maximum, as Postgres and
//! DuckDB answer it, where a row for each row of `o` would be silently wrong. Such a total is refused by name. `asked` finds the
//! user's aggregates that stand in a subquery and read a column; `checked` refuses a plan's aggregate of outer columns alone
//! that is one of them. The engine's own aggregates over outer columns are written with a quoted name (`array_query`,
//! `pg_catalog`, `expander`), so they are not asked for and still answer.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use datafusion::common::Result;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{self, ObjectNamePart, Visitor};

use crate::optimize;

/// The user's aggregate calls that stand in a subquery of an expression: each one's name and the last names of the columns
/// it reads.
pub(crate) struct Asked(Vec<(String, BTreeSet<String>)>);

/// Whether `sql` may hold such a total: its word `select` twice, one for the subquery and one for the outer query.
pub(crate) fn wanted(sql: &str) -> bool {
    sql.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).filter(|w| w.eq_ignore_ascii_case("select")).take(2).count() == 2
}

/// The user's aggregates of `stmt` that stand in a subquery and read a column, each with its canonical name (`is_aggregate`
/// gives it: `mean` is `avg`). `None` when there are none, and the plan needn't be walked.
pub(crate) fn asked(stmt: &Statement, is_aggregate: &dyn Fn(&str) -> Option<String>) -> Option<Asked> {
    let mut looks = Looks { depth: 0, is_aggregate, found: vec![] };
    if let Some(tree) = inner(stmt) {
        let _ = crate::walk::visit(tree, &mut looks);
    }
    (!looks.found.is_empty()).then_some(Asked(looks.found))
}

/// The SQL statement `stmt` holds, or an EXPLAIN's, as `untyped::tree` reads them (but read only).
fn inner(stmt: &Statement) -> Option<&ast::Statement> {
    match stmt {
        Statement::Statement(s) => Some(s.as_ref()),
        Statement::Explain(e) => inner(&e.statement),
        _ => None,
    }
}

/// Whether `e` is a subquery expression: `(SELECT …)`, EXISTS and IN; `x = ANY (SELECT …)` holds one as its right side.
fn subquery(e: &ast::Expr) -> bool {
    matches!(e, ast::Expr::Subquery(_) | ast::Expr::Exists { .. } | ast::Expr::InSubquery { .. })
}

/// The walk of `asked`: `depth` counts the subqueries the walk is inside of.
struct Looks<'a> {
    depth: usize,
    is_aggregate: &'a dyn Fn(&str) -> Option<String>,
    found: Vec<(String, BTreeSet<String>)>,
}

impl Looks<'_> {
    /// The aggregate `f` is, with the last names of the columns it reads; `None` for a call that reads no column, a window call,
    /// a quoted name (the engine's own) or a function that isn't an aggregate.
    fn total(&self, f: &ast::Function) -> Option<(String, BTreeSet<String>)> {
        let [ObjectNamePart::Identifier(name)] = f.name.0.as_slice() else { return None };
        if name.quote_style.is_some() || f.over.is_some() {
            return None;
        }
        let canonical = (self.is_aggregate)(&name.value.to_lowercase())?;
        let mut cols = BTreeSet::new();
        let mut take = |x: &ast::Expr| {
            match x {
                ast::Expr::Identifier(i) => {
                    cols.insert(i.value.to_lowercase());
                }
                ast::Expr::CompoundIdentifier(p) => {
                    if let Some(last) = p.last() {
                        cols.insert(last.value.to_lowercase());
                    }
                }
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        };
        let _ = crate::walk::visit_expressions(&f.args, &mut take);
        let _ = crate::walk::visit_expressions(&f.filter, &mut take);
        let _ = crate::walk::visit_expressions(&f.within_group, &mut take);
        (!cols.is_empty()).then(|| (canonical, cols))
    }
}

impl Visitor for Looks<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &ast::Expr) -> ControlFlow<()> {
        if subquery(e) {
            self.depth += 1;
        }
        if let (ast::Expr::Function(f), true) = (e, self.depth > 0) {
            if let Some(total) = self.total(f) {
                self.found.push(total);
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &ast::Expr) -> ControlFlow<()> {
        if subquery(e) {
            self.depth -= 1;
        }
        ControlFlow::Continue(())
    }
}

/// A column as the user would write it: `relation.name`, or its name where it has no relation.
fn qualified(c: &datafusion::common::Column) -> String {
    match &c.relation {
        Some(r) => format!("{r}.{}", c.name),
        None => c.name.clone(),
    }
}

impl Asked {
    /// Refuses a plan's aggregate that is one of the asked totals: one whose arguments, FILTER and ORDER BY read outer columns
    /// alone and no subquery, in a subquery of the plan (`optimize::any_step` walks those too).
    pub(crate) fn checked(&self, plan: &LogicalPlan) -> Result<()> {
        let mut refused = None;
        optimize::any_step(plan, &mut |p| {
            if !matches!(p, LogicalPlan::Aggregate(_)) {
                return false;
            }
            optimize::any_expr(p, &mut |e: &Expr| match self.refusal(e) {
                Some(message) => {
                    refused = Some(message);
                    true
                }
                None => false,
            })
        });
        match refused {
            Some(message) => Err(crate::codes::refused("0A000", message)),
            None => Ok(()),
        }
    }

    /// The refusal for `e`, where `e` is one of the asked totals; `None` for any other expression.
    fn refusal(&self, e: &Expr) -> Option<String> {
        let Expr::AggregateFunction(f) = e else { return None };
        let (mut reads, mut printed, mut barred) = (BTreeSet::new(), BTreeSet::new(), false);
        let args = f.params.args.iter().chain(f.params.filter.as_deref()).chain(f.params.order_by.iter().map(|s| &s.expr));
        for a in args {
            optimize::any_in(a, &mut |x: &Expr| {
                match x {
                    Expr::OuterReferenceColumn(_, c) => {
                        reads.insert(c.name.to_lowercase());
                        printed.insert(qualified(c));
                    }
                    Expr::Column(_) | Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) => barred = true,
                    _ => {}
                }
                false
            });
        }
        if barred || reads.is_empty() {
            return None;
        }
        let name = f.func.name();
        let asked = self.0.iter().any(|(n, cols)| n == name && *cols == reads);
        asked.then(|| {
            let columns: Vec<String> = printed.into_iter().collect();
            format!(
                "{name}({}) in a subquery is a total of the outer query's rows, which is not supported there: work it out in the \
                 outer query's FROM (a WITH query or a derived table) and read its column in the subquery",
                columns.join(", ")
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The aggregates `asked` finds in `sql`: each name and its columns, as they print.
    fn looked(sql: &str) -> Vec<(String, Vec<String>)> {
        let parsed = crate::parsed::generic(sql).expect("the input parses");
        let stmt = Statement::Statement(Box::new(parsed.into_iter().next().expect("a statement")));
        let is_aggregate = |n: &str| ["count", "sum", "max", "avg", "array_agg"].contains(&n).then(|| n.to_string());
        match asked(&stmt, &is_aggregate) {
            Some(Asked(found)) => found.into_iter().map(|(n, cols)| (n, cols.into_iter().collect())).collect(),
            None => vec![],
        }
    }

    fn one(name: &str, col: &str) -> Vec<(String, Vec<String>)> {
        vec![(name.to_string(), vec![col.to_string()])]
    }

    #[test]
    fn asked_finds_the_totals_of_subqueries() {
        assert_eq!(looked("SELECT (SELECT max(o.v)) FROM o"), one("max", "v"));
        assert_eq!(looked("SELECT (SELECT sum(v) FROM ob) FROM oa"), one("sum", "v"));
        assert_eq!(looked("SELECT k FROM oa WHERE v = (SELECT max(oa.v))"), one("max", "v"));
        let both = vec!["v".to_string(), "w".to_string()];
        assert_eq!(looked("SELECT (SELECT max(oa.v + ob.w) FROM ob) FROM oa"), vec![("max".to_string(), both)]);
        assert_eq!(
            looked("SELECT oa.k FROM oa HAVING EXISTS (SELECT 1 FROM ob HAVING max(ob.w) > sum(oa.v))"),
            vec![("max".to_string(), vec!["w".to_string()]), ("sum".to_string(), vec!["v".to_string()])]
        );
    }

    #[test]
    fn asked_leaves_out_outer_aggregates_quoted_names_windows_and_counts_of_nothing() {
        assert!(looked("SELECT max(o.v) FROM o").is_empty());
        assert!(looked("SELECT (SELECT count(*) FROM ob WHERE ob.w > oa.v) FROM oa").is_empty());
        assert!(looked("SELECT (SELECT \"max\"(oa.v)) FROM oa").is_empty());
        assert!(looked("SELECT (SELECT max(oa.v) OVER ()) FROM oa").is_empty());
        assert!(looked("SELECT (SELECT sum(1)) FROM oa").is_empty());
    }

    #[test]
    fn asked_reads_a_column_as_its_last_name_in_lower_case() {
        assert_eq!(looked("SELECT (SELECT Sum(T.V)) FROM t"), one("sum", "v"));
    }

    #[test]
    fn wanted_needs_two_selects() {
        assert!(wanted("SELECT (SELECT max(oa.v)) FROM oa"));
        assert!(!wanted("SELECT max(oa.v) FROM oa"));
        assert!(!wanted("SELECT preselect FROM oa"));
    }
}
