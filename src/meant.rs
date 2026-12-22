//! Forms DataFusion takes and answers wrongly, written as ones it answers as Postgres does: a window that copies a named one
//! (`named_windows`), row values compared (`row_values`) and `ARRAY(SELECT …)` (`array_query`). Each is a rewrite of the
//! statement's tree in the base crate; this module is where the front runs them: after the casts (a JSON call's rows are an
//! `unnest` by then) and before DuckDB's forms. One DataFusion refuses is here too: an ORDER BY position of an item with an
//! aggregate inside it (`placed`). And two in an aggregate's call: `every`, Postgres's name for `bool_and`, and a number in
//! its own ORDER BY, which is a constant there and no position (`string_agg(name, ',' ORDER BY 1)` was in the order of the
//! table's first column).
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{Expr, FunctionArgumentClause, FunctionArguments, GroupByExpr, Ident, ObjectName, OrderBy, OrderByKind, Query, SelectItem, SetExpr, Statement, Value, VisitorMut};
use regex::Regex;
use std::ops::ControlFlow;
use std::sync::LazyLock;

/// The front's look for the three, by the text: true for every text that has one of them, and for few others.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass {
        name: "meant.forms",
        order: 32,
        words: vec!["window", "array", "row", "group", "order", "every"],
        // (a row compared, with a row or a query on the other side, and one that `IS NULL`)
        marks: vec![&[")", "="], &[")", "<"], &[")", ">"], &[")", "!"], &[")", "is"], &[")", "in"], &[")", "not"], &[")", "between"]],
        literals: false,
        run: crate::passes::Run::Wants(wants),
    }
}

fn wants(sql: &str) -> bool {
    // (a right side that opens a parenthesis: a comparison of rows whatever its items hold, or one with a subquery)
    static FORMS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"(?i)\bwindow\b|\brow\s*\(|\barray\s*\(\s*(?:select|with|values|table|from|\()",
            r"|\)\s*(?:<>|!=|[<>]=?|=|is\s+(?:not\s+)?distinct\s+from\b|(?:not\s+)?between\b)\s*\(",
            r"|\)\s*(?:not\s+)?in\s*\(\s*(?:\(|(?:select|with|values|table|from)\b)",
            r"|\bevery\s*\(",
            r"|\border\s+by\b(?:[^()]*,)?\s*\d+(?:\s+(?:asc|desc)\b)?(?:\s+nulls\s+\w+)?\s*(?:,(?:[^()]|\([^()]*\))*)?\)",
            r"|\bgroup\s+by\b[\s\S]*\border\s+by\b(?:[^()]*,)?\s*\d+\s*(?:$|[,);]|(?:asc|desc|nulls|limit|offset|fetch|for)\b)",
        ))
        .expect("a regex")
    });
    // (`(a, b) IS NULL`: a test after a parenthesis, and a parenthesis that no call opens)
    static NULL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\)\s*is\s+(?:not\s+)?null\b").expect("a regex"));
    static OPEN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?i)(?:^|[^\w"\s]|\b(?:select|distinct|where|and|or|not|on|when|having|then|else|by))\s*\("#).expect("a regex"));
    FORMS.is_match(sql) || (NULL.is_match(sql) && OPEN.is_match(sql))
}

pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "meant.rewrite", order: 55, looks: &["meant.forms"], run: tree } }

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let mut changed = false;
        for s in stmts.iter_mut().filter(|s| !crate::friendly::kept_text(s)) {
            changed |= rewrite(s)?;
        }
        Ok(changed)
    })
}

/// `ORDER BY 2` where a grouped SELECT's second item is an expression around an aggregate and has no name (`round(avg(x), 2)`):
/// DataFusion refuses to read it back from the answer, so the key is the item's expression itself. An item that is a column, an
/// aggregate alone or named is read back, and is left as written.
struct Placed(bool);

impl VisitorMut for Placed {
    type Break = ();

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        let Expr::Function(f) = e else { return ControlFlow::Continue(()) };
        if crate::text::object(&f.name) == "every" {
            f.name = ObjectName::from(vec![Ident::new("bool_and")]);
            self.0 = true;
        }
        let FunctionArguments::List(args) = &mut f.args else { return ControlFlow::Continue(()) };
        for clause in args.clauses.iter_mut() {
            let FunctionArgumentClause::OrderBy(keys) = clause else { continue };
            let before = keys.len();
            keys.retain(|k| !matches!(&k.expr, Expr::Value(v) if matches!(v.value, Value::Number(..))));
            self.0 |= keys.len() < before;
        }
        args.clauses.retain(|c| !matches!(c, FunctionArgumentClause::OrderBy(keys) if keys.is_empty()));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        let (SetExpr::Select(s), Some(OrderBy { kind: OrderByKind::Expressions(keys), .. })) = (&*q.body, &mut q.order_by) else { return ControlFlow::Continue(()) };
        if matches!(&s.group_by, GroupByExpr::Expressions(by, mods) if by.is_empty() && mods.is_empty()) {
            return ControlFlow::Continue(());
        }
        for k in keys {
            let Expr::Value(v) = &k.expr else { continue };
            let Value::Number(n, _) = &v.value else { continue };
            // (the items before it one column each: no `*`, no DuckDB's COLUMNS(…))
            let Some(items) = n.parse::<usize>().ok().filter(|n| *n > 0).and_then(|n| s.projection.get(..n)) else { continue };
            let one = |i: &SelectItem| match i {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => !calls(e, &|n| n == "columns"),
                _ => false,
            };
            let Some(SelectItem::UnnamedExpr(e)) = items.last().filter(|_| items.iter().all(one)) else { continue };
            let aggregate = |n: &str| n == "grouping" || crate::measure_views::is_aggregate(n);
            if !matches!(e, Expr::Function(f) if aggregate(&crate::text::object(&f.name))) && calls(e, &aggregate) {
                k.expr = Expr::Nested(Box::new(e.clone()));
                self.0 = true;
            }
        }
        ControlFlow::Continue(())
    }
}

/// Whether `e` calls a function `named` says yes to, by its lower-cased name.
fn calls(e: &Expr, named: &dyn Fn(&str) -> bool) -> bool {
    crate::walk::visit_expressions(e, |x| match x {
        Expr::Function(f) if named(&crate::text::object(&f.name)) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

fn placed(s: &mut Statement) -> bool {
    let mut p = Placed(false);
    let _ = crate::walk::visit_mut(s, &mut p);
    p.0
}

/// `s` with each form written out, an item of a SELECT list with no name keeping the one it was written with; whether any was.
fn rewrite(s: &mut Statement) -> Result<bool> {
    let mut failed = None;
    let changed = crate::text::names_kept(s, |s| {
        written(s).unwrap_or_else(|e| {
            failed = Some(e);
            false
        })
    });
    failed.map_or(Ok(changed), Err)
}

fn written(s: &mut Statement) -> Result<bool> {
    let mut changed = crate::named_windows::rewrite(s)?;
    changed |= crate::row_values::rewrite(s)?;
    changed |= crate::array_query::rewrite(s, &crate::measure_views::is_aggregate)?;
    Ok(placed(s) | changed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_look_finds_each_form() {
        for sql in [
            "SELECT sum(x) OVER (w ORDER BY id) FROM t WINDOW w AS (PARTITION BY g)",
            "SELECT (1, 2) = (1, NULL)",
            "SELECT * FROM t WHERE (lower(trim(a)), b) <= (f(g(h(1))), 2)",
            "SELECT * FROM t WHERE (a, b)\n  IN\n((1, 2), (3, 4))",
            "SELECT * FROM t WHERE (a, b) not in (select x, y from u)",
            "SELECT * FROM t WHERE (a, b) IS NOT DISTINCT FROM (1, 2)",
            "SELECT * FROM t WHERE (a, b) NOT BETWEEN (1, 2) AND (3, 4)",
            "SELECT * FROM t WHERE (a, f(g(h(b)))) IS NOT NULL",
            "SELECT ROW(a) IS NULL FROM t",
            "SELECT ARRAY(SELECT x FROM t)",
            "SELECT array ( (SELECT 1) UNION SELECT 2)",
            "SELECT g, round(avg(x), 2) FROM t GROUP BY g ORDER BY g, 2 DESC LIMIT 3",
            "SELECT every (x > 1) FROM t",
            "SELECT string_agg(s, ',' ORDER BY 1) FROM t",
            "SELECT array_agg(s ORDER BY s, 2 DESC NULLS LAST, lower(u)) FROM t",
        ] {
            assert!(wants(sql), "{sql}");
        }
        for sql in ["SELECT count(*) = 1 FROM t WHERE lower(a) = 'x' AND f(a, b) IS NULL", "SELECT ARRAY[1, 2], arrays(1)", "SELECT max(a) < 3 FROM t WHERE upper(a) IN ('A', 'B')", "SELECT g, count(*) AS n FROM t GROUP BY g ORDER BY n LIMIT 10"] {
            assert!(!wants(sql), "{sql}");
        }
    }

    #[test]
    fn an_unnamed_item_keeps_its_name() {
        let mut stmts = crate::parsed::generic("SELECT (1, 2) = (x, 3), ARRAY(SELECT y FROM u) AS l FROM t").expect("parses");
        assert!(rewrite(&mut stmts[0]).expect("rewritten"));
        assert_eq!(crate::text::sql(&stmts[0]), "SELECT (1 = x AND 2 = 3) AS \"(1, 2) = (x, 3)\", coalesce((SELECT array_agg(y) FROM u), make_array()) AS l FROM t");
    }

    #[test]
    fn a_number_in_an_aggregates_order_is_no_position() {
        let mut stmts = crate::parsed::generic("SELECT string_agg(s, ',' ORDER BY 1) AS a, array_agg(s ORDER BY s DESC, 2) AS b, every(x > 1) AS c FROM t ORDER BY 1").expect("parses");
        assert!(rewrite(&mut stmts[0]).expect("rewritten"));
        assert_eq!(crate::text::sql(&stmts[0]), "SELECT string_agg(s, ',') AS a, array_agg(s ORDER BY s DESC) AS b, bool_and(x > 1) AS c FROM t ORDER BY 1");
    }

    #[test]
    fn a_position_reads_an_expression_around_an_aggregate() {
        let read = |sql: &str| {
            let mut stmts = crate::parsed::generic(sql).expect("parses");
            rewrite(&mut stmts[0]).expect("rewritten").then(|| crate::text::sql(&stmts[0]))
        };
        assert_eq!(read("SELECT g, sum(x) + 1 FROM t GROUP BY g ORDER BY 2 DESC, 1").as_deref(), Some("SELECT g, sum(x) + 1 FROM t GROUP BY g ORDER BY (sum(x) + 1) DESC, 1"));
        assert_eq!(read("SELECT g, round(avg(x), 2) FROM t GROUP BY g ORDER BY 2").as_deref(), Some("SELECT g, round(avg(x), 2) FROM t GROUP BY g ORDER BY (round(avg(x), 2))"));
        for sql in ["SELECT g, sum(x) FROM t GROUP BY g ORDER BY 2", "SELECT g, sum(x) + 1 AS s FROM t GROUP BY g ORDER BY 2", "SELECT *, sum(x) + 1 FROM t GROUP BY ALL ORDER BY 2", "SELECT upper(g) || 'x', 1 FROM t GROUP BY g ORDER BY 1"] {
            assert_eq!(read(sql), None, "{sql}");
        }
    }
}
