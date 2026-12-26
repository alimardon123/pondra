//! A lookup written in steps, as the one SELECT it is: a frame's (`WITH _1 AS (SELECT * FROM kv WHERE id = 5) SELECT "v" FROM _1`), and what a BI tool
//! makes of a query (`SELECT * FROM (SELECT …) q LIMIT 1000`). `plan_of` then reads it as it reads any other.

use crate::text::ident;
use datafusion::sql::sqlparser::ast::*;
use std::ops::ControlFlow;

/// `stmt` as one SELECT, where it reads one step after another, each no more than columns of rows that meet a condition. None: it has no
/// steps, or more in one, or a step is read twice, never, or by a statement that a name of its columns says something else to.
pub(super) fn merged(stmt: &Statement) -> Option<Statement> {
    let Statement::Query(q) = stmt else { return None };
    if q.with.is_none() && !matches!(from(q)?, TableFactor::Derived { .. }) {
        return None; // (most statements: nothing copied)
    }
    let mut q = q.as_ref().clone();
    let mut steps = match q.with.take() {
        Some(w) if w.recursive => return None,
        Some(w) => w.cte_tables.into_iter().map(|c| (c.from.is_none() && c.materialized.is_none() && bare(&c.alias)).then_some((c.alias.name, *c.query))).collect::<Option<Vec<_>>>()?,
        None => vec![],
    };
    if steps.iter().enumerate().any(|(i, (n, _))| steps[..i].iter().any(|(m, _)| ident(m) == ident(n))) {
        return None; // (refused)
    }
    let mut any = false;
    while let Some((name, step)) = read(&q, &mut steps) {
        write_in(&mut q, name.as_ref(), step)?;
        any = true;
    }
    (any && steps.is_empty()).then(|| Statement::Query(Box::new(q)))
}

fn bare(a: &TableAlias) -> bool { a.columns.is_empty() && a.at.is_none() }

/// The one thing a SELECT reads.
fn from(q: &Query) -> Option<&TableFactor> {
    match q.body.as_ref() {
        SetExpr::Select(s) => match s.from.as_slice() { [one] if one.joins.is_empty() => Some(&one.relation), _ => None },
        _ => None,
    }
}

/// The step `q` reads, and its name there: a query in its FROM, or the last of `steps`, which is taken off (one sees only those before it, so
/// the rest is what the step itself may read). None: a table.
fn read(q: &Query, steps: &mut Vec<(Ident, Query)>) -> Option<(Option<Ident>, Query)> {
    match from(q)? {
        TableFactor::Derived { lateral: false, subquery, alias, sample: None } if alias.as_ref().is_none_or(bare) => Some((alias.as_ref().map(|a| a.name.clone()), subquery.as_ref().clone())),
        f @ TableFactor::Table { name, alias, .. } if alias.as_ref().is_none_or(bare) => {
            let [part] = name.0.as_slice() else { return None };
            let called = alias.as_ref().map(|a| format!(" {a}")).unwrap_or_default();
            if steps.last().is_none_or(|(n, _)| part.as_ident().is_none_or(|p| ident(p) != ident(n))) || f.to_string() != format!("{name}{called}") {
                return None;
            }
            let (n, step) = steps.pop()?;
            Some((Some(alias.as_ref().map_or(n, |a| a.name.clone())), step))
        }
        _ => None,
    }
}

/// Writes `step`, which `q` reads as `called`, into it.
fn write_in(q: &mut Query, called: Option<&Ident>, step: Query) -> Option<()> {
    let printed = step.to_string();
    let SetExpr::Select(step) = *step.body else { return None };
    let filter = step.selection.as_ref().map(|f| format!(" WHERE {f}")).unwrap_or_default();
    let [from] = step.from.as_slice() else { return None };
    // (nothing else in it: no DISTINCT, GROUP BY, ORDER BY, LIMIT, or whatever a SELECT may come to have)
    if !from.joins.is_empty() || printed != format!("SELECT {} FROM {from}{filter}", step.projection.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(", ")) {
        return None;
    }
    let columns = Columns { called: called.map(ident), of: columns(&step.projection)? };
    let SetExpr::Select(s) = q.body.as_mut() else { return None };
    let renamed = columns.of.iter().flatten().any(|(name, e)| last(e).is_none_or(|c| ident(c) != ident(name)));
    // (names that change are followed through columns, conditions and a sort by an answer's column: what else there is may show or mean them)
    if renamed && (s.distinct.is_some() || s.having.is_some() || !matches!(&s.group_by, GroupByExpr::Expressions(by, more) if by.is_empty() && more.is_empty())) {
        return None;
    }
    let mut items = vec![];
    for i in std::mem::take(&mut s.projection) {
        match (i, &columns.of) {
            (SelectItem::Wildcard(o), None) => items.push(SelectItem::Wildcard(o)),
            (SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o), None) if columns.names(&n) => items.push(SelectItem::Wildcard(o)),
            (SelectItem::Wildcard(o), Some(of)) if o.to_string().is_empty() => items.extend(of.iter().map(|(name, e)| shown(name.clone(), e.clone()))),
            (SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o), Some(of)) if columns.names(&n) && o.to_string().is_empty() => {
                items.extend(of.iter().map(|(name, e)| shown(name.clone(), e.clone())))
            }
            (SelectItem::UnnamedExpr(mut e), _) => match last(&e).cloned() {
                Some(name) => {
                    columns.put(&mut e)?;
                    items.push(shown(name, e));
                }
                // (its text may be its name)
                None => {
                    let text = e.to_string();
                    columns.put(&mut e)?;
                    items.push(SelectItem::UnnamedExpr(e));
                    if items.last()?.to_string() != text {
                        return None;
                    }
                }
            },
            (SelectItem::ExprWithAlias { mut expr, alias }, _) => {
                columns.put(&mut expr)?;
                items.push(SelectItem::ExprWithAlias { expr, alias });
            }
            _ => return None,
        }
    }
    s.projection = items;
    columns.put(&mut s.distinct)?;
    columns.put(&mut s.selection)?;
    columns.put(&mut s.group_by)?;
    columns.put(&mut s.having)?;
    // A sort by an answer's column stays so, and any other is by a column read, unless an answer that is something else then has its name.
    let named = |e: &Expr, other: bool| {
        let Expr::Identifier(c) = e else { return false };
        s.projection.iter().any(|i| match i {
            SelectItem::UnnamedExpr(e) => !other && last(e).is_some_and(|e| ident(e) == ident(c)),
            SelectItem::ExprWithAlias { expr, alias } => ident(alias) == ident(c) && !(other && last(expr).is_some_and(|e| ident(e) == ident(c))),
            _ => false,
        })
    };
    match q.order_by.as_mut() {
        Some(OrderBy { kind: OrderByKind::Expressions(by), .. }) => {
            for o in by.iter_mut().filter(|o| !named(&o.expr, false)) {
                columns.put(&mut o.expr)?;
                if renamed || named(&o.expr, true) {
                    return None;
                }
            }
        }
        Some(_) if renamed => return None,
        _ => {}
    }
    s.selection = match (step.selection, s.selection.take()) {
        (Some(a), Some(b)) => Some(Expr::BinaryOp { left: Box::new(whole(a)), op: BinaryOperator::And, right: Box::new(whole(b)) }),
        (a, b) => a.or(b),
    };
    s.from = step.from;
    Some(())
}

/// A condition as one side of an AND.
fn whole(e: Expr) -> Expr {
    match e {
        Expr::BinaryOp { op: BinaryOperator::Or | BinaryOperator::Xor, .. } => Expr::Nested(Box::new(e)),
        e => e,
    }
}

/// The name of the column that `e` is.
fn last(e: &Expr) -> Option<&Ident> {
    match e {
        Expr::Identifier(c) => Some(c),
        Expr::CompoundIdentifier(parts) => parts.last(),
        _ => None,
    }
}

/// A column of the answer called `name`.
fn shown(name: Ident, e: Expr) -> SelectItem {
    if last(&e).is_some_and(|c| ident(c) == ident(&name)) { SelectItem::UnnamedExpr(e) } else { SelectItem::ExprWithAlias { expr: e, alias: name } }
}

/// The columns a step gives, each a column of what it reads: `None` for all of them, as they are.
fn columns(items: &[SelectItem]) -> Option<Option<Vec<(Ident, Expr)>>> {
    if matches!(items, [SelectItem::Wildcard(o)] if o.to_string().is_empty()) {
        return Some(None);
    }
    let of = items.iter().map(|i| match i {
        SelectItem::UnnamedExpr(e) => Some((last(e)?.clone(), e.clone())),
        SelectItem::ExprWithAlias { expr, alias } => last(expr).map(|_| (alias.clone(), expr.clone())),
        _ => None,
    }).collect::<Option<Vec<_>>>()?;
    let once = of.iter().map(|(n, _)| ident(n)).collect::<std::collections::HashSet<_>>().len() == of.len();
    once.then_some(Some(of))
}

/// What the names in a statement mean that reads a step.
struct Columns {
    called: Option<String>,
    of: Option<Vec<(Ident, Expr)>>,
}

impl Columns {
    fn names(&self, n: &ObjectName) -> bool { matches!(n.0.as_slice(), [p] if p.as_ident().map(ident) == self.called && self.called.is_some()) }

    /// Puts the column of what the step reads in the place of each of the step's that `of` names. None: it names something else, or holds a query.
    fn put<V: VisitMut>(&self, of: &mut V) -> Option<()> { of.visit(&mut Put(self)).is_continue().then_some(()) }

    fn column(&self, c: &Ident) -> Option<Expr> {
        let name = ident(c);
        match &self.of {
            Some(of) => of.iter().find(|(n, _)| ident(n) == name).map(|(_, e)| e.clone()),
            // (a row's number and version, which `*` doesn't give, and the whole row, by the step's name)
            None if crate::text::NAMES.contains(&name.as_str()) || self.called.as_ref() == Some(&name) => None,
            None => Some(Expr::Identifier(c.clone())),
        }
    }
}

struct Put<'a>(&'a Columns);

impl VisitorMut for Put<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> { ControlFlow::Break(()) }

    // (after what is in it: a column put in is not looked at again)
    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        let column = match &*e {
            Expr::Identifier(c) => self.0.column(c),
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [by, c] if self.0.called.as_ref() == Some(&ident(by)) => self.0.column(c),
                _ => None,
            },
            _ => return ControlFlow::Continue(()),
        };
        match column {
            Some(c) => {
                *e = c;
                ControlFlow::Continue(())
            }
            None => ControlFlow::Break(()),
        }
    }
}

#[cfg(test)]
mod tests {
    /// Each statement of steps, and the one it is; those that aren't one stay as they are.
    #[test]
    fn steps_are_written_into_one_select() {
        let one = |sql: &str| super::merged(&crate::parsed::generic(sql).unwrap().pop().unwrap()).map(|s| s.to_string());
        for (steps, wanted) in [
            // as a frame writes them
            (r#"WITH _1 AS (SELECT * FROM kv WHERE (id = 5)) SELECT "v" FROM _1"#, r#"SELECT "v" FROM kv WHERE (id = 5)"#),
            (r#"WITH _1 AS (SELECT * FROM kv WHERE (id = 5)), _2 AS (SELECT "id", "v" FROM _1) SELECT * FROM _2 LIMIT 1"#, r#"SELECT "id", "v" FROM kv WHERE (id = 5) LIMIT 1"#),
            (r#"WITH _1 AS (SELECT "id", "v" FROM kv) SELECT * FROM _1 WHERE (id = 5)"#, r#"SELECT "id", "v" FROM kv WHERE ("id" = 5)"#),
            ("WITH _1 AS (SELECT * FROM kv WHERE id = 5 OR id = 6) SELECT * FROM _1 WHERE v = 'a'", "SELECT * FROM kv WHERE (id = 5 OR id = 6) AND v = 'a'"),
            // as a tool does
            ("SELECT * FROM (SELECT id, v FROM s.kv WHERE id = $1) q LIMIT 1000", "SELECT id, v FROM s.kv WHERE id = $1 LIMIT 1000"),
            (r#"SELECT "q"."v" AS "x", q.* FROM (SELECT * FROM kv AS k WHERE k.id = 5) AS "q" ORDER BY "q"."id""#, r#"SELECT "v" AS "x", * FROM kv AS k WHERE k.id = 5 ORDER BY "id""#),
            ("SELECT count(*) AS n, max(q.v) AS m FROM (SELECT * FROM kv WHERE g = 5) q GROUP BY q.h", "SELECT count(*) AS n, max(v) AS m FROM kv WHERE g = 5 GROUP BY h"),
            // a step's names are its own
            ("WITH a AS (SELECT id AS v, v AS id FROM kv WHERE id = 5) SELECT v FROM a WHERE id = 3", "SELECT id AS v FROM kv WHERE id = 5 AND v = 3"),
            ("WITH a AS (SELECT id AS v, v AS id FROM kv WHERE id = 5) SELECT * FROM a ORDER BY id", "SELECT id AS v, v AS id FROM kv WHERE id = 5 ORDER BY id"),
            (r#"WITH a AS (SELECT id AS "Id" FROM kv WHERE id = 5) SELECT "Id" AS b, a."Id" FROM a"#, r#"SELECT id AS b, id AS "Id" FROM kv WHERE id = 5"#),
            ("WITH kv AS (SELECT * FROM kv WHERE id = 5) SELECT V FROM kv", "SELECT V FROM kv WHERE id = 5"),
        ] {
            assert_eq!(one(steps).as_deref(), Some(wanted), "{steps}");
        }
        for sql in [
            "SELECT v FROM kv WHERE id = 5",
            "SELECT * FROM (SELECT * FROM kv WHERE id = 5 LIMIT 1) q",
            "SELECT * FROM (SELECT DISTINCT v FROM kv WHERE id = 5) q",
            "SELECT * FROM (SELECT v FROM kv WHERE id = 5 ORDER BY v) q",
            "SELECT * FROM (SELECT count(*) AS n FROM kv WHERE id = 5) q",
            "SELECT * FROM (SELECT v + 1 AS w FROM kv WHERE id = 5) q",
            "SELECT * FROM (SELECT v, v FROM kv WHERE id = 5) q",
            "SELECT * FROM (SELECT v FROM kv WHERE id = 5) q (w)",
            "SELECT * FROM LATERAL (SELECT v FROM kv WHERE id = 5) q",
            "WITH a (w) AS (SELECT v FROM kv WHERE id = 5) SELECT w FROM a",
            "WITH a AS MATERIALIZED (SELECT v FROM kv WHERE id = 5) SELECT v FROM a",
            "WITH RECURSIVE a AS (SELECT v FROM kv WHERE id = 5) SELECT v FROM a",
            // a step read twice, never, or after another of its name
            "WITH a AS (SELECT * FROM kv WHERE id = 5) SELECT * FROM a, a AS b",
            "WITH a AS (SELECT * FROM kv WHERE id = 5) SELECT * FROM a WHERE v IN (SELECT v FROM a)",
            "WITH a AS (SELECT * FROM nowhere) SELECT * FROM kv WHERE id = 5",
            "WITH a AS (SELECT * FROM nowhere), b AS (SELECT * FROM kv WHERE id = 5) SELECT * FROM b",
            "WITH a AS (SELECT * FROM kv), a AS (SELECT * FROM kv WHERE id = 5) SELECT * FROM a",
            // a column that the step has not, or that is another there
            "SELECT id FROM (SELECT v FROM kv WHERE id = 5) q",
            "SELECT v FROM (SELECT v FROM kv WHERE id = 5) q WHERE id = 5",
            "SELECT _row_id FROM (SELECT * FROM kv WHERE id = 5) q",
            "SELECT q FROM (SELECT * FROM kv WHERE id = 5) q",
            "SELECT kv.v FROM (SELECT * FROM kv WHERE id = 5) q",
            "SELECT id AS v FROM (SELECT * FROM kv WHERE id = 5) q ORDER BY q.v",
            "SELECT v FROM (SELECT id AS v, v AS id FROM kv WHERE id = 5) q ORDER BY id",
            "SELECT v AS id, count(*) AS n FROM (SELECT v FROM kv WHERE id = 5) q GROUP BY id",
            // a name that its text gives it
            "SELECT q.v + 1 FROM (SELECT v FROM kv WHERE id = 5) q",
            "SELECT * EXCLUDE (v) FROM (SELECT id, v FROM kv WHERE id = 5) q",
        ] {
            assert_eq!(one(sql), None, "{sql}");
        }
    }
}
