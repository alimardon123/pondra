//! What stands beside an `unnest` in a SELECT list and has the name of a column: `SELECT unnest(l), upper(t) AS t FROM h`,
//! `SELECT unnest(l), sum(x)::int FROM h GROUP BY l`.
//!
//! DataFusion works out the items beside the call under it, in one step with every column they read. So an item named as such a
//! column was refused ("Schema contains qualified field name h.t and unqualified field name t which would be ambiguous"), and a
//! cast, which has the name of what it casts, was taken for that where it is no column of a table (a total, a comparison): the
//! cast was lost without a word (12-24).
//!
//! Such a query is said in two: its items under names no column has, and over them a SELECT that gives each its own (`split`).
//! `SELECT __pondra_beside_1 AS t, … FROM (SELECT upper(t) AS __pondra_beside_1, … FROM h) AS __pondra_beside`. The rows' own
//! call has no name there, since a struct's is a column for each field: `* EXCLUDE (…)` stands for it.
use crate::headings::called;
use crate::text::ident;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::*;
use std::ops::ControlFlow;

/// What the items are called in the inner query, numbered, and that query.
const BESIDE: &str = "__pondra_beside";

/// After the passes that write a call as `unnest` (`meant.rewrite`, `friendly.rewrite`) and those that name items alike.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "beside_rows.split", order: 85, looks: &[], run: tree } }

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    let mut changed = false;
    for s in stmts.iter_mut().filter(|s| !crate::friendly::kept_text(s)) {
        changed |= rewrite(s);
    }
    Box::pin(std::future::ready(Ok(changed)))
}

/// Splits each query of `s` that needs it. Whether one did.
fn rewrite(s: &mut Statement) -> bool {
    struct Queries(bool);
    impl VisitorMut for Queries {
        type Break = ();
        fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
            self.0 |= if matches!(*q.body, SetExpr::Select(_)) { split(q) } else { branches(&mut q.body) };
            ControlFlow::Continue(())
        }
    }
    let mut queries = Queries(false);
    let _ = crate::walk::visit_mut(s, &mut queries);
    queries.0
}

/// The SELECTs of a UNION and its like, each a query of its own here: the ORDER BY is the whole's.
fn branches(body: &mut SetExpr) -> bool {
    match body {
        SetExpr::SetOperation { left, right, .. } => branches(left) | branches(right),
        SetExpr::Select(s) if beside(s) => {
            let mut q = of_rows(vec![]);
            std::mem::swap(&mut *q.body, body);
            let changed = split(&mut q);
            std::mem::swap(&mut *q.body, body);
            changed
        }
        _ => false,
    }
}

/// `SELECT items FROM (SELECT 1) AS __pondra_beside`.
fn of_rows(items: Vec<SelectItem>) -> Query {
    let sql = format!("SELECT 1 FROM (SELECT 1) AS {BESIDE}");
    let mut q = *crate::parsed::query(&sql).expect("a query of a query");
    if let SetExpr::Select(s) = &mut *q.body {
        s.projection = items;
    }
    q
}

/// `keys`, each an item of `items` by its name, its place or its expression, as what `outer` has for that item. None where one is
/// no item, or behind an `unnest` with no name: a struct's is as many columns as it has fields.
fn said_above<'a>(items: &[SelectItem], outer: &[SelectItem], keys: impl Iterator<Item = &'a mut Expr>) -> Option<()> {
    for key in keys {
        let named = |i: &SelectItem| matches!((&*key, i), (Expr::Identifier(n), SelectItem::ExprWithAlias { alias, .. }) if ident(n) == ident(alias));
        let is = |i: &SelectItem| matches!(i, SelectItem::UnnamedExpr(item) | SelectItem::ExprWithAlias { expr: item, .. } if *item == *key);
        let at = match crate::meant::place(key) {
            Some(at) => at,
            None => items.iter().position(named).or_else(|| items.iter().position(is))?,
        };
        // (`outer` has an item for each up to the first of those)
        match outer.get(at).filter(|_| !outer[..at].iter().any(|i| matches!(i, SelectItem::Wildcard(_))))? {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => *key = e.clone(),
            _ => *key = Expr::value(Value::Number((at + 1).to_string(), false)), // (that `unnest`, by its place)
        }
    }
    Some(())
}

/// Says `q`, a SELECT, in two where an item beside an `unnest` has a column's name. Its ORDER BY and LIMIT stay with its rows.
/// A DISTINCT ON is said of the rows an `unnest` made, which no plan did (12-24), and its ORDER BY and LIMIT with it.
fn split(q: &mut Query) -> bool {
    let SetExpr::Select(s) = &mut *q.body else { return false };
    let on = matches!(s.distinct, Some(Distinct::On(_))) && s.projection.iter().any(|i| read(i).rows);
    if !q.locks.is_empty() || s.into.is_some() || !(on || beside(s)) {
        return false;
    }
    let Some((inner, outer)) = parted(&s.projection, on) else { return false };
    let mut above = (None, None, None, None);
    if let (true, Some(Distinct::On(keys))) = (on, &s.distinct) {
        let (mut keys, mut by) = (keys.clone(), q.order_by.clone());
        let sorted = match &mut by {
            Some(OrderBy { kind: OrderByKind::Expressions(keys), .. }) => said_above(&s.projection, &outer, keys.iter_mut().map(|k| &mut k.expr)),
            Some(_) => None,
            None => Some(()),
        };
        // (a place in a DISTINCT ON would be read as a number)
        if said_above(&s.projection, &outer, keys.iter_mut()).and(sorted).is_none() || keys.iter().any(|k| matches!(k, Expr::Value(_))) {
            return false; // (refused, as it was)
        }
        q.order_by = None;
        s.distinct = None;
        above = (Some(Distinct::On(keys)), by, q.limit_clause.take(), q.fetch.take());
    }
    // (a key that names such an item, or says it again, reads the inner query's name for it)
    let renamed: Vec<(Expr, Ident, Ident)> = s.projection.iter().zip(&inner).filter_map(|(was, now)| match (was, now) {
        (SelectItem::ExprWithAlias { expr, alias }, SelectItem::ExprWithAlias { alias: new, .. }) if alias != new => Some((expr.clone(), alias.clone(), new.clone())),
        (SelectItem::UnnamedExpr(e), SelectItem::ExprWithAlias { alias: new, .. }) => Some((e.clone(), called_as(e), new.clone())),
        _ => None,
    }).collect();
    let key = |e: &mut Expr| {
        let named = |name: &Ident| matches!(&*e, Expr::Identifier(i) if ident(i) == ident(name));
        if let Some((_, _, new)) = renamed.iter().find(|(_, name, _)| named(name)).or_else(|| renamed.iter().find(|(item, _, _)| item == e)) {
            *e = Expr::Identifier(new.clone());
        }
    };
    if let Some(OrderBy { kind: OrderByKind::Expressions(keys), .. }) = &mut q.order_by {
        keys.iter_mut().for_each(|k| key(&mut k.expr));
    }
    s.projection = inner;
    let mut over = of_rows(outer);
    if let SetExpr::Select(o) = &mut *over.body {
        if let Some(TableFactor::Derived { subquery: rows, .. }) = o.from.first_mut().map(|f| &mut f.relation) {
            std::mem::swap(&mut rows.body, &mut q.body);
            (rows.order_by, rows.limit_clause, rows.fetch) = (q.order_by.take(), q.limit_clause.take(), q.fetch.take());
        }
    }
    if let (true, SetExpr::Select(o)) = (on, &mut *over.body) {
        (o.distinct, q.order_by, q.limit_clause, q.fetch) = above;
    }
    q.body = over.body;
    true
}

/// Does an item of `s` beside an `unnest` have the name of a column the list reads, or of what it casts?
fn beside(s: &Select) -> bool {
    let read: Vec<Read> = s.projection.iter().map(read).collect();
    if !read.iter().any(|r| r.rows) {
        return false;
    }
    s.projection.iter().zip(&read).any(|(item, r)| !r.rows && match item {
        SelectItem::ExprWithAlias { expr, alias } => named_as_a_column(expr, alias, &read),
        SelectItem::UnnamedExpr(e) => casts(e).is_some_and(|of| !matches!(of, Expr::Value(_) | Expr::UnaryOp { .. })),
        _ => false,
    })
}

/// Does `expr AS alias` have the name of a column the list `read`s? `a AS a` (what `COLUMNS('a|b')` writes too) is that column, and
/// so is `t.a AS a`, where no other item reads an `a`: it may be a struct's field then.
fn named_as_a_column(expr: &Expr, alias: &Ident, read: &[Read]) -> bool {
    let name = ident(alias);
    let of = read.iter().filter(|r| r.columns.contains(&name)).count();
    of > 0 && !(crate::text::column_of(expr).is_some_and(|c| ident(c) == name) && (of == 1 || matches!(expr, Expr::Identifier(_))))
}

/// What an item reads outside the arguments of an `unnest`, not a subquery's own: does it make rows, and the columns' names.
#[derive(Default)]
struct Read {
    rows: bool,
    columns: Vec<String>,
    inside: usize,
}

impl Visitor for Read {
    type Break = ();
    fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.inside += 1;
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.inside -= 1;
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        if makes_rows(e) {
            self.rows |= self.inside == 0;
            self.inside += 1;
        } else if let (0, Some(name)) = (self.inside, crate::text::column_of(e)) {
            self.columns.push(ident(name));
        }
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        self.inside -= usize::from(makes_rows(e));
        ControlFlow::Continue(())
    }
}

fn read(item: &SelectItem) -> Read {
    let mut read = Read::default();
    let _ = crate::walk::visit(item, &mut read);
    read
}

/// Is `e` an `unnest(x, recursive := true)`, as the front writes it (`friendly::expression`)?
fn every_level(e: &Expr) -> bool {
    match e {
        Expr::Nested(e) => every_level(e),
        Expr::Function(Function { args: FunctionArguments::List(l), .. }) if makes_rows(e) => {
            matches!(l.args.as_slice(), [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Function(f)))] if called(f, "pondra_unnest_deep"))
        }
        _ => false,
    }
}

fn makes_rows(e: &Expr) -> bool { matches!(e, Expr::Function(f) if called(f, "unnest")) }

/// What `e` casts, where it is a cast.
fn casts(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::Nested(e) => casts(e),
        Expr::Cast { expr, .. } => Some(casts(expr).unwrap_or(expr)),
        _ => None,
    }
}

/// The items a `*` over the inner query stands for: the first `*` with what stands together with it, or an `unnest` with no name,
/// or (not under a DISTINCT ON, whose keys go by names) one with a name, which a struct's fields don't take. The other `unnest`s
/// have a name, so they are a list's. None: there is a `*` past them.
fn starred(items: &[SelectItem], on: bool) -> Option<std::ops::Range<usize>> {
    let needs: Vec<u8> = items.iter().map(|item| match item {
        SelectItem::ExprWithAlias { expr, .. } => u8::from(!on && crate::headings::unnests(expr)),
        SelectItem::UnnamedExpr(e) => 2 * u8::from(crate::headings::unnests(e)),
        _ => 3,
    }).collect();
    let most = needs.iter().max().copied().filter(|n| *n > 0);
    let Some(at) = most.and_then(|most| needs.iter().position(|n| *n == most)) else { return Some(0..0) };
    let start = at - needs[..at].iter().rev().take_while(|n| **n > 0).count();
    let end = at + needs[at..].iter().take_while(|n| **n > 0).count();
    (!needs[end..].contains(&3)).then_some(start..end)
}

/// The inner query's items and the outer's. An item with a name no column has, and a column, are the inner's as they are; what is
/// `starred` is one `*` of the outer's, past the others.
fn parted(items: &[SelectItem], on: bool) -> Option<(Vec<SelectItem>, Vec<SelectItem>)> {
    let read: Vec<Read> = items.iter().map(read).collect();
    let star = starred(items, on)?;
    let (mut inner, mut outer, mut rest) = (vec![], vec![], vec![]);
    let new = |name: &Ident, rest: &[Ident]| !rest.iter().any(|r| ident(r) == ident(name)); // (an item given twice has a name of its own)
    for (i, item) in items.iter().enumerate() {
        let hidden = Ident::new(format!("{BESIDE}_{i}"));
        let (e, name) = match item {
            _ if star.contains(&i) => {
                inner.push(item.clone());
                if i == star.start {
                    outer.push(SelectItem::Wildcard(WildcardAdditionalOptions::default()));
                }
                continue;
            }
            SelectItem::ExprWithAlias { expr, .. } if every_level(expr) => return None, // (a struct's fields, or a list's items)
            SelectItem::ExprWithAlias { expr, alias } if (read[i].rows || !named_as_a_column(expr, alias, &read)) && new(alias, &rest) => {
                inner.push(item.clone());
                outer.push(SelectItem::UnnamedExpr(Expr::Identifier(alias.clone())));
                rest.push(alias.clone());
                continue;
            }
            SelectItem::ExprWithAlias { expr, alias } => (expr, alias.clone()),
            SelectItem::UnnamedExpr(Expr::Identifier(name)) if new(name, &rest) => {
                inner.push(item.clone());
                outer.push(SelectItem::UnnamedExpr(Expr::Identifier(name.clone())));
                rest.push(name.clone());
                continue;
            }
            SelectItem::UnnamedExpr(e) if crate::headings::unnests(e) => (e, Ident::with_quote('"', format!("UNNEST({})", crate::text::print(e)))),
            // (`t.c` too: it may be a struct's field, which the inner query names by its whole path)
            SelectItem::UnnamedExpr(e) => (e, called_as(e)),
            _ => return None,
        };
        inner.push(SelectItem::ExprWithAlias { expr: e.clone(), alias: hidden.clone() });
        outer.push(SelectItem::ExprWithAlias { expr: Expr::Identifier(hidden.clone()), alias: name });
        rest.push(hidden);
    }
    if !rest.is_empty() {
        for item in &mut outer {
            if let SelectItem::Wildcard(o) = item {
                o.opt_exclude = Some(ExcludeSelectItem::Multiple(rest.iter().map(|i| ObjectName::from(vec![i.clone()])).collect()));
            }
        }
    }
    Some((inner, outer))
}

/// The name of an item with none: the column's it casts, or its text.
fn called_as(e: &Expr) -> Ident {
    let of = casts(e).unwrap_or(e);
    let mut bare = of;
    while let Expr::Nested(e) = bare {
        bare = e;
    }
    crate::text::column_of(bare).cloned().unwrap_or_else(|| Ident::with_quote('"', crate::text::print(of)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;

    fn said(sql: &str) -> String {
        let mut stmts = crate::parsed::once(sql).unwrap();
        stmts.iter_mut().for_each(|s| {
            rewrite(s);
        });
        stmts[0].to_string()
    }

    /// What is said in two, and how; the rest is as it was.
    #[test]
    fn an_item_named_as_a_column_has_a_name_of_its_own_beside_rows() {
        for (sql, want) in [
            ("SELECT unnest(l), upper(t) AS t FROM h", "SELECT * EXCLUDE (__pondra_beside_1), __pondra_beside_1 AS t FROM (SELECT unnest(l), upper(t) AS __pondra_beside_1 FROM h) AS __pondra_beside"),
            (
                "SELECT x::INT, unnest(l) AS n, x + 1 AS y FROM h WHERE x > 1 ORDER BY x::INT, 2 LIMIT 3",
                "SELECT __pondra_beside_0 AS x, * EXCLUDE (__pondra_beside_0, y), y FROM (SELECT x::INT AS __pondra_beside_0, unnest(l) AS n, x + 1 AS y FROM h WHERE x > 1 ORDER BY __pondra_beside_0, 2 LIMIT 3) AS __pondra_beside",
            ),
            (
                "WITH h AS (SELECT 1) SELECT unnest(l), sum(x)::INT, unnest(m), g FROM h GROUP BY l, m, g",
                "WITH h AS (SELECT 1) SELECT * EXCLUDE (__pondra_beside_1, __pondra_beside_2, g), __pondra_beside_1 AS \"sum(x)\", __pondra_beside_2 AS \"UNNEST(unnest(m))\", g FROM \
                 (SELECT unnest(l), sum(x)::INT AS __pondra_beside_1, unnest(m) AS __pondra_beside_2, g FROM h GROUP BY l, m, g) AS __pondra_beside",
            ),
            (
                "SELECT unnest(l) AS a, upper(t) AS t FROM h UNION ALL SELECT 1, 'x' ORDER BY 1",
                "SELECT * EXCLUDE (__pondra_beside_1), __pondra_beside_1 AS t FROM (SELECT unnest(l) AS a, upper(t) AS __pondra_beside_1 FROM h) AS __pondra_beside UNION ALL SELECT 1, 'x' ORDER BY 1",
            ),
            // (a column under its own name is that column; an `unnest` with no name has the `*`, so the other goes by its name)
            (
                "SELECT unnest(l) AS n, t AS t, h.x AS x, (s.f)::TEXT, unnest(s) FROM h",
                "SELECT n, t, x, __pondra_beside_3 AS f, * EXCLUDE (n, t, x, __pondra_beside_3) FROM \
                 (SELECT unnest(l) AS n, t AS t, h.x AS x, (s.f)::TEXT AS __pondra_beside_3, unnest(s) FROM h) AS __pondra_beside",
            ),
            (
                "SELECT DISTINCT ON (x) x, unnest(l) FROM h ORDER BY x, unnest(l) DESC",
                "SELECT DISTINCT ON (x) x, * EXCLUDE (x) FROM (SELECT x, unnest(l) FROM h) AS __pondra_beside ORDER BY x, 2 DESC",
            ),
            (
                "SELECT DISTINCT ON (x::INT) x::INT, unnest(l) AS n FROM h ORDER BY 1 DESC, n LIMIT 3",
                "SELECT DISTINCT ON (__pondra_beside_0) __pondra_beside_0 AS x, n FROM (SELECT x::INT AS __pondra_beside_0, unnest(l) AS n FROM h) AS __pondra_beside ORDER BY __pondra_beside_0 DESC, n LIMIT 3",
            ),
        ] {
            assert_eq!(said(sql), want, "{sql}");
        }
        for sql in [
            "SELECT unnest(l), upper(t) AS u, x FROM h",
            "SELECT unnest(l) AS t, upper(t) FROM h",
            "SELECT unnest(string_to_array(t, ',')) AS x, 1::INT, 'a'::TEXT FROM h",
            "SELECT upper(t) AS t, x::INT FROM h",
            "SELECT DISTINCT unnest(l), x AS x, h.t AS t FROM h ORDER BY x + 1",
            "SELECT unnest(pondra_unnest_deep(s)) AS \"unnest(s, recursive := true)\", x::INT, * FROM h", // (its fields have no place beside the `*`)
            "SELECT (SELECT unnest(l) LIMIT 1), x::INT FROM h",
            // (a key that is no item, or behind an `unnest` with no name: refused as before)
            "SELECT DISTINCT ON (g) unnest(l) FROM h ORDER BY g",
            "SELECT DISTINCT ON (g) unnest(s), g FROM h",
            "SELECT DISTINCT ON (unnest(l)) unnest(l) FROM h",
            "SELECT *, upper(t) AS t, unnest(l), x, h.* FROM h", // (two places for a `*`: refused as before)
        ] {
            assert_eq!(said(sql), crate::parsed::once(sql).unwrap()[0].to_string(), "{sql}");
        }
    }

    /// Their answers: an item of each kind, by group, sorted by such an item, in a UNION, a subquery and a DISTINCT.
    #[tokio::test]
    async fn items_beside_rows_keep_their_values() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let h = "(VALUES ([1, 2], 1.6, 'b'), ([3], 0.4, 'a')) h(l, x, t)";
        for (sql, want) in [
            (format!("SELECT unnest(l), upper(t) AS t, x::int FROM {h} ORDER BY 1"), "1|B|2, 2|B|2, 3|A|0"),
            (format!("SELECT * FROM (SELECT unnest(l) AS n, sum(x)::int AS s, max(t) AS t FROM {h} GROUP BY l ORDER BY sum(x)::int) q ORDER BY s, n"), "3|0|a, 1|2|b, 2|2|b"),
            (format!("SELECT unnest(l) AS n, x::int, h.t, s.f FROM (SELECT *, {{'f': x + 1}} AS s FROM {h}) h ORDER BY n LIMIT 2"), "1|2|b|2.6, 2|2|b|2.6"),
            (format!("SELECT unnest(l) AS n, (x > 1)::int, x FROM {h} ORDER BY n DESC LIMIT 2"), "3|0|0.4, 2|1|1.6"),
            (format!("SELECT DISTINCT unnest(l) > 0 AS p, length(t) AS t FROM {h}"), "true|1"),
            (format!("SELECT DISTINCT ON (t) t, unnest(l) AS n FROM {h} ORDER BY t DESC, n DESC"), "b|2, a|3"),
            (format!("SELECT t || '!', n FROM (SELECT unnest(l) AS n, upper(t) AS t FROM {h}) q ORDER BY n"), "B!|1, B!|2, A!|3"),
            (format!("SELECT unnest(l) AS n, upper(t) AS t FROM {h} UNION ALL SELECT 9, 'z' ORDER BY t DESC, n"), "9|z, 1|B, 2|B, 3|A"),
            ("SELECT unnest({'a': 1, 'b': 2}) AS q, upper(t) AS t, h.x AS x, x + 1 AS y FROM (VALUES (1.6, 'b')) h(x, t)".to_string(), "1|2|B|1.6|2.6"),
            ("SELECT unnest([5]) AS n, upper(t) AS t, x, x, x AS x FROM (VALUES (1.6, 'b')) h(x, t)".to_string(), "5|B|1.6|1.6|1.6"),
            ("SELECT unnest({'a': 1, 'b': 2}), x::int, x + 1 AS y FROM (VALUES (1.6)) h(x)".to_string(), "1|2|2|2.6"),
        ] {
            let batches = crate::engine::sql(&ctx, &said(&sql)).await.unwrap().collect().await.unwrap();
            let line = |b: &datafusion::arrow::array::RecordBatch, i: usize| b.columns().iter().map(|c| array_value_to_string(c, i).unwrap()).collect::<Vec<_>>().join("|");
            let got: Vec<String> = batches.iter().flat_map(|b| (0..b.num_rows()).map(move |i| line(b, i))).collect();
            assert_eq!(got.join(", "), want, "{sql}");
        }
    }
}
