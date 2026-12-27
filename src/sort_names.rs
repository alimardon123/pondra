//! `SELECT -v AS v FROM t ORDER BY v + 1`, `… ORDER BY t.v`, `SELECT g, sum(v) AS v FROM t GROUP BY g ORDER BY sum(v)`: an
//! ORDER BY whose key is more than a name reads the FROM's column `v`, as Postgres and DuckDB have it, though the select list
//! gives another value that name. (A name alone, `ORDER BY v`, is the list's.) DataFusion looks in the list first, so such a
//! key sorted by the wrong value, and a key it had to carry beside the list's `v` was refused as a second column of that name.
//!
//! Such an ORDER BY is said again over the list (`keys`): a key the list has is its column there, by name, and
//! any other is an item of the list with a name of its own, which the answer leaves out: `SELECT * EXCLUDE (k) FROM (SELECT
//! -v AS v, v + 1 AS k FROM t) ORDER BY k`. In the list a name is the FROM's column where it has one, else an alias before it
//! (`friendly.rewrite`), which is just what a key reads. So the FROM's columns are asked for only to tell whether anything
//! is to do: when a key names an alias alone. A key beside DISTINCT that is an item of the list is always said by it (`SELECT
//! DISTINCT upper(s) AS u FROM t ORDER BY upper(s)` sorts by `u`), since DataFusion sorts the rows DISTINCT left, which have
//! the list's columns alone. Left as written: a key beside DISTINCT or GROUP BY ALL that the list doesn't have (both databases
//! refuse the first), and a SELECT that locks its rows.
use crate::asks::{Ask, Asking, Asks};
use crate::text::ident;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::*;
use std::ops::ControlFlow;

/// The front's look, by the text: an ORDER BY of more than names.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "sort_names.forms", order: 34, words: vec!["order"], marks: vec![], literals: false, run: crate::passes::Run::Wants(more_than_names) }
}

/// After a USING's column is written out (`join_using.rewrite`), before the list's aliases are read (`friendly.rewrite`).
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "sort_names.rewrite", order: 57, looks: &["sort_names.forms"], run: tree } }

fn tree<'a>(host: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let mut keys = Keys::default();
        crate::asks::walk(host, stmts, &mut keys).await?;
        Ok(keys.changed)
    })
}

/// Has `sql` an ORDER BY with a key that is no plain name or number (`t.v`, `v + 1`, `sum(v)`)? True where it can't tell.
fn more_than_names(sql: &str) -> bool {
    let word = |s: &str| s.bytes().take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || !b.is_ascii()).count();
    let is = |w: &str, of: &[&str]| of.iter().any(|o| w.eq_ignore_ascii_case(o));
    let after_by = |at: usize| {
        let rest = sql[at + "order".len()..].trim_start();
        is(rest.get(..2)?, &["by"]).then(|| &rest[2..])
    };
    let orders = sql.as_bytes().windows(5).enumerate().filter(|(at, w)| w.eq_ignore_ascii_case(b"order") && !sql[..*at].ends_with(|c: char| c.is_alphanumeric() || c == '_'));
    orders.filter_map(|(at, _)| after_by(at)).any(|mut rest| loop {
        rest = rest.trim_start();
        let name = match rest.strip_prefix('"') {
            Some(quoted) => quoted.find('"').map_or(0, |end| end + 2),
            None => word(rest),
        };
        if name == 0 {
            return true;
        }
        rest = rest[name..].trim_start();
        // (what may follow a name: its direction, or the clause after the ORDER BY)
        let next = loop {
            let next = &rest[..word(rest)];
            if !is(next, &["asc", "desc", "nulls", "first", "last"]) {
                break next;
            }
            rest = rest[next.len()..].trim_start();
        };
        if !next.is_empty() {
            return !is(next, &["limit", "offset", "fetch", "rows", "range", "groups", "for", "union", "intersect", "except"]);
        }
        match rest.chars().next() {
            Some(',') => rest = &rest[1..],
            Some(')' | ';') | None => return false,
            Some(_) => return true,
        }
    })
}

#[derive(Default)]
struct Keys {
    asks: Asks,
    /// Whether each query the walk is inside is one whose ORDER BY is to be said over its list.
    queries: Vec<bool>,
    changed: bool,
}

impl Asking for Keys {
    fn asks(&mut self) -> &mut Asks { &mut self.asks }
}

impl VisitorMut for Keys {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.enter(q);
        let over = match read_twice(q) {
            Twice::No => false,
            Twice::Yes => true,
            Twice::If(names, from) => {
                let ask = self.asks.names(from, true).unwrap_or_else(|| Ask::Maybe(self.asks.over(format!("SELECT * FROM {} LIMIT 0", from.iter().map(crate::text::print).collect::<Vec<_>>().join(", ")))));
                self.asks.ask(|| ask).is_some_and(|cols| cols.iter().any(|c| names.contains(&c.name)))
            }
        };
        self.queries.push(over);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.leave();
        if self.queries.pop() == Some(true) && !self.asks.collecting() {
            if let Err(e) = crate::friendly::top(q) {
                return ControlFlow::Break(e); // (a `TOP n` is the query's, not its list's)
            }
            self.changed |= over_the_list(q);
        }
        ControlFlow::Continue(())
    }
}

/// Does an ORDER BY read a column of the FROM by a name the select list gives another value?
enum Twice<'a> {
    No,
    Yes,
    /// If the FROM has a column of one of these names.
    If(Vec<String>, &'a [TableWithJoins]),
}

fn read_twice(q: &Query) -> Twice<'_> {
    let (SetExpr::Select(s), Some(OrderBy { kind: OrderByKind::Expressions(keys), .. })) = (&*q.body, &q.order_by) else { return Twice::No };
    // (`t.v AS v` is the column itself)
    let is_column = |e: &Expr, name: &str| match e {
        Expr::Identifier(i) => ident(i) == name,
        Expr::CompoundIdentifier(p) => p.last().is_some_and(|i| ident(i) == name),
        _ => false,
    };
    let given: Vec<String> = s.projection.iter().filter_map(|i| match i {
        SelectItem::ExprWithAlias { expr, alias } => Some(ident(alias)).filter(|name| !is_column(expr, name)),
        SelectItem::UnnamedExpr(e) => named_within(e),
        _ => None,
    }).collect();
    if !q.locks.is_empty() || s.into.is_some() {
        return Twice::No;
    }
    if matches!(s.distinct, Some(Distinct::Distinct)) && keys.iter().any(|k| in_the_list(s, bare_key(&k.expr))) {
        return Twice::Yes;
    }
    if keys.iter().any(|k| meets_the_list(s, &k.expr)) {
        return Twice::Yes;
    }
    if given.is_empty() {
        return Twice::No;
    }
    let mut alone = Vec::new();
    for key in keys.iter().map(|k| bare_key(&k.expr)).filter(|k| !matches!(k, Expr::Identifier(_))) {
        let of_a_table = crate::walk::visit_expressions(key, |e: &Expr| {
            match e {
                Expr::Identifier(i) if given.contains(&ident(i)) => alone.push(ident(i)),
                Expr::CompoundIdentifier(p) if p.last().is_some_and(|i| given.contains(&ident(i))) => return ControlFlow::Break(()),
                _ => {}
            }
            ControlFlow::Continue(())
        });
        if of_a_table.is_break() {
            return Twice::Yes;
        }
    }
    match alone.is_empty() || s.from.is_empty() {
        true => Twice::No,
        false => Twice::If(alone, &s.from),
    }
}

/// Has `key` a subquery that the plan can't carry beside `s`'s list: its column has the name of an item given no AS (two `count(*)`),
/// or it has a subquery of its own, which reads this query's row from the list alone?
fn meets_the_list(s: &Select, key: &Expr) -> bool {
    let is_subquery = |e: &Expr| if matches!(e, Expr::Subquery(_)) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) };
    let unnamed = |i: &SelectItem| match i {
        SelectItem::UnnamedExpr(Expr::Identifier(_) | Expr::CompoundIdentifier(_)) => None,
        SelectItem::UnnamedExpr(e) => Some(named_within(e)),
        _ => None,
    };
    crate::walk::visit_expressions(key, |e: &Expr| match e {
        Expr::Subquery(q) if s.projection.iter().filter_map(unnamed).any(|name| name == first_name(q)) || crate::walk::visit_expressions(&**q, is_subquery).is_break() => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break()
}

/// Is `key`, more than a name, an item of `s`'s list?
fn in_the_list(s: &Select, key: &Expr) -> bool {
    !matches!(key, Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Value(_))
        && s.projection.iter().any(|i| matches!(i, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } if bare_key(e) == key))
}

/// Where the list has `key`, an item with no name, counted from 1; None too where an item up to it may be more columns than one.
fn place(s: &Select, key: &Expr) -> Option<usize> {
    let at = s.projection.iter().position(|i| matches!(i, SelectItem::UnnamedExpr(e) if bare_key(e) == key))?;
    let one = |i: &SelectItem| matches!(i, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } if !crate::headings::unnests(e));
    (s.projection[..=at].iter().all(one) && !crate::friendly::has_columns(s)).then_some(at + 1)
}

/// The name an item with no AS has where it is a subquery, or a cast of one: its column's, as the planner names it and as
/// Postgres does (`SELECT (SELECT g.name FROM g WHERE g.id = t.g) FROM t ORDER BY t.name`).
pub(crate) fn named_within(e: &Expr) -> Option<String> {
    match bare_key(e) {
        Expr::Cast { expr, .. } => named_within(expr),
        Expr::Subquery(q) => first_name(q),
        _ => None,
    }
}

/// The name of `q`'s first column (`friendly::item_name`): through a `*` over one derived table too, as a query with a hidden key
/// is written (`over_the_list`).
fn first_name(q: &Query) -> Option<String> {
    let s = crate::friendly::naming_select(q)?;
    match (s.projection.first()?, &s.from[..]) {
        (SelectItem::Wildcard(o), [TableWithJoins { relation: TableFactor::Derived { subquery, alias, .. }, joins }]) if joins.is_empty() && o.opt_rename.is_none() => {
            let listed = alias.as_ref().and_then(|a| a.columns.first()).map(|c| ident(&c.name));
            listed.or_else(|| first_name(subquery)).filter(|name| !crate::pg_trace::excluded(o).contains(name))
        }
        (item, _) => crate::friendly::item_name(item).map(|(name, _)| name),
    }
}

/// The name a key a query doesn't select is selected under, numbered.
const HIDDEN: &str = "__pondra_order";

/// A key without the parentheses around it: `ORDER BY (x)` is `ORDER BY x`.
pub(crate) fn bare_key(mut e: &Expr) -> &Expr {
    while let Expr::Nested(x) = e {
        e = x;
    }
    e
}

/// `hidden` (`keys`) selected by q too, each under its name: what a `*` over q leaves out.
pub(crate) fn hide(q: &mut Query, hidden: Vec<(String, Expr)>) -> Option<ExcludeSelectItem> {
    let SetExpr::Select(s) = q.body.as_mut() else { return None };
    let names = hidden.iter().map(|(name, _)| ObjectName::from(vec![Ident::new(name)])).collect();
    s.projection.extend(hidden.into_iter().map(|(name, expr)| SelectItem::ExprWithAlias { expr, alias: Ident::new(name) }));
    Some(ExcludeSelectItem::Multiple(names))
}

/// q's ORDER BY said over its columns (each key qualified by the derived table's `alias`, if it has one), and the keys to
/// select under a name of their own. None: it has none, or one can't be said outside (a
/// key of a DISTINCT or of a set operation that isn't one of its columns, WITH FILL). `list_reads_aliases`:
/// an item of q's list may still read the alias of one before it (`friendly.rewrite` is yet to come), so a key may too.
pub(crate) fn keys(q: &Query, alias: Option<&Ident>, list_reads_aliases: bool) -> Option<(OrderByKind, Vec<(String, Expr)>)> {
    let order = q.order_by.as_ref()?;
    if order.interpolate.is_some() {
        return None;
    }
    let items = match &order.kind {
        OrderByKind::All(options) => return Some((OrderByKind::All(options.clone()), vec![])), // (every column, in order: the same outside)
        OrderByKind::Expressions(items) => items,
    };
    if items.is_empty() || items.iter().any(|i| i.with_fill.is_some()) {
        return None;
    }
    // (the columns q's own SELECT names for sure: an alias, or a column's own name; a set operation's or a parenthesized
    // query's, none: only a position is said for them)
    let select = match q.body.as_ref() {
        SetExpr::Select(s) => Some(s.as_ref()),
        _ => None,
    };
    let named: Vec<(Ident, Option<&Expr>)> = select.map_or(vec![], |s| s.projection.iter().filter_map(|p| match p {
        SelectItem::ExprWithAlias { expr, alias } => Some((alias.clone(), Some(expr))),
        SelectItem::UnnamedExpr(e @ Expr::Identifier(i)) => Some((i.clone(), Some(e))),
        SelectItem::UnnamedExpr(e @ Expr::CompoundIdentifier(parts)) => parts.last().map(|i| (i.clone(), Some(e))),
        _ => None,
    }).collect());
    let aliases: Vec<&Ident> = select.map_or(vec![], |s| s.projection.iter().filter_map(|p| match p {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias),
        _ => None,
    }).collect());
    // (a hidden key may be selected only beside the rows as q makes them: no DISTINCT, no set operation, no GROUP BY ALL,
    // which would group by it)
    let can_hide = select.is_some_and(|s| s.distinct.is_none() && !matches!(s.group_by, GroupByExpr::All(_)));
    // (a `*` may give a column the name of an item beside it, which outside is then neither: the key is hidden, not named)
    let starred = select.is_some_and(|s| s.projection.iter().any(|p| matches!(p, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..))));
    let by_name = crate::friendly::share_of(q).is_some(); // (`LIMIT 25%` and WITH TIES read their keys as the answer's columns, each by a name)
    let same = |a: &Ident, b: &Ident| ident(a) == ident(b);
    let column = |name: &Ident| match alias {
        Some(alias) => Expr::CompoundIdentifier(vec![alias.clone(), name.clone()]),
        None => Expr::Identifier(name.clone()),
    };
    let (mut said, mut hidden) = (vec![], vec![]);
    for item in items {
        let expr = match bare_key(&item.expr) {
            // (a position, or DuckDB's `#2`, which `friendly.rewrite` makes one: the same column outside, since the hidden keys come
            // after q's own; where a name is asked for and the item has none, a copy of it)
            e if at_place(e).is_some() => match at_place(e).filter(|_| by_name && can_hide && !starred).and_then(|at| unnamed(select?, at)) {
                Some(item) => {
                    let name = format!("{HIDDEN}_{}", hidden.len());
                    hidden.push((name.clone(), item.clone()));
                    column(&Ident::new(name))
                }
                None => crate::friendly::number(at_place(e)?),
            },
            Expr::Identifier(i) if named.iter().any(|(n, _)| same(n, i)) => column(i),
            // (DuckDB's `ORDER BY ALL`, as GenericDialect reads it: a word, which a pass of its own may take; left as it is)
            Expr::Identifier(i) if i.quote_style.is_none() && i.value.eq_ignore_ascii_case("all") => return None,
            e => match (named.iter().find(|(_, x)| x.map(bare_key) == Some(e)).filter(|_| !(starred && can_hide)), select.filter(|_| !by_name).and_then(|s| place(s, e))) {
                (Some((n, _)), _) => column(n),
                (None, Some(at)) => crate::friendly::number(at),
                (None, None) => {
                    let shadows = |e: &Expr| {
                        let mut found = false;
                        let _ = crate::walk::visit_expressions(e, |x: &Expr| {
                            if let Expr::Identifier(i) = x {
                                found |= aliases.iter().any(|a| same(a, i));
                            }
                            ControlFlow::<()>::Continue(())
                        });
                        found
                    };
                    if !can_hide || !list_reads_aliases && shadows(e) {
                        return None;
                    }
                    let name = format!("{HIDDEN}_{}", hidden.len());
                    hidden.push((name.clone(), e.clone()));
                    column(&Ident::new(name))
                }
            },
        };
        said.push(OrderByExpr { expr, options: item.options.clone(), with_fill: None });
    }
    Some((OrderByKind::Expressions(said), hidden))
}

/// The place in the select list a key names: `2`, or DuckDB's `#2`.
fn at_place(key: &Expr) -> Option<usize> {
    match key {
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => n.parse().ok(),
            _ => None,
        },
        e => crate::friendly::position(e),
    }
}

/// `s`'s item at `place` (from 1), where it has no name of its own: `count(*)`.
fn unnamed(s: &Select, place: usize) -> Option<&Expr> {
    match s.projection.get(place.checked_sub(1)?)? {
        SelectItem::UnnamedExpr(e) if !matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) => Some(e),
        _ => None,
    }
}

/// `q`'s ORDER BY said over its select list, as the module says; whether it could be.
fn over_the_list(q: &mut Query) -> bool {
    let Some((keys, hidden)) = keys(q, None, true) else { return false };
    let order = Some(OrderBy { kind: keys, interpolate: None });
    if hidden.is_empty() {
        q.order_by = order;
        return true;
    }
    let mut list = crate::text::query_of(*std::mem::replace(&mut q.body, Box::new(crate::text::select_of(vec![], vec![], None))));
    let exclude = hide(&mut list, hidden);
    let from = TableWithJoins { relation: TableFactor::Derived { lateral: false, subquery: Box::new(list), alias: None, sample: None }, joins: vec![] };
    *q.body = crate::text::select_of(vec![SelectItem::Wildcard(WildcardAdditionalOptions { opt_exclude: exclude, ..Default::default() })], vec![from], None);
    q.order_by = order;
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `sql` said over its lists, where each FROM asked for has these columns; and how many were asked for.
    fn out(sql: &str, cols: &str) -> (String, usize) {
        let mut stmts = crate::parsed::read(sql).unwrap();
        let mut walk = |asks: Asks| {
            let mut k = Keys { asks, ..Default::default() };
            assert!(crate::walk::visit_mut(&mut stmts[0], &mut k).is_continue());
            k.asks
        };
        let asked = walk(Asks::default()).asked().len();
        let col = |c: &str| crate::asks::Column { table: Some("t".into()), name: c.into(), numeric: false, sql_type: String::new(), nullable: true, fields: vec![] };
        walk(Asks::answered(vec![cols.split_whitespace().map(col).collect(); asked]));
        let text = crate::text::print(&stmts[0]);
        assert_eq!(crate::parsed::read(&text).unwrap()[0].to_string(), stmts[0].to_string(), "{text}");
        (text, asked)
    }

    #[test]
    fn a_key_reads_the_froms_column_where_the_list_gives_its_name_another_value() {
        for (sql, want, asked) in [
            // (a key the list has is its column there)
            ("SELECT g, sum(v) AS v FROM t GROUP BY g ORDER BY sum(v) DESC, g", "SELECT g, sum(v) AS v FROM t GROUP BY g ORDER BY v DESC, g", 1),
            ("SELECT DISTINCT -v AS v FROM t ORDER BY -v", "SELECT DISTINCT -v AS v FROM t ORDER BY v", 0),
            ("SELECT DISTINCT (-v) AS q, g FROM t ORDER BY g, (-v) DESC", "SELECT DISTINCT (-v) AS q, g FROM t ORDER BY g, q DESC", 0),
            // (one with no name by its place, where that is known)
            ("SELECT DISTINCT g, -v FROM t ORDER BY -v", "SELECT DISTINCT g, -v FROM t ORDER BY 2", 0),
            ("SELECT g, (SELECT count(*) FROM u) FROM t ORDER BY (SELECT count(*) FROM u) DESC", "SELECT g, (SELECT count(*) FROM u) FROM t ORDER BY 2 DESC", 0),
            // (a subquery's column beside one of the same name, or none, in the list; and one in a subquery)
            ("SELECT g, (SELECT count(*) FROM u) FROM t ORDER BY (SELECT count(*) FROM w)", "SELECT * EXCLUDE (__pondra_order_0) FROM (SELECT g, (SELECT count(*) FROM u), (SELECT count(*) FROM w) AS __pondra_order_0 FROM t) ORDER BY __pondra_order_0", 0),
            ("SELECT g FROM t ORDER BY (SELECT a FROM u WHERE b = (SELECT c FROM w WHERE d = t.g))", "SELECT * EXCLUDE (__pondra_order_0) FROM (SELECT g, (SELECT a FROM u WHERE b = (SELECT c FROM w WHERE d = t.g)) AS __pondra_order_0 FROM t) ORDER BY __pondra_order_0", 0),
            ("SELECT g, (SELECT a FROM u) AS n FROM t ORDER BY (SELECT count(*) FROM w)", "SELECT g, (SELECT a FROM u) AS n FROM t ORDER BY (SELECT count(*) FROM w)", 0),
            // (any other is hidden beside it; one of the table's by its name needs no question)
            ("SELECT -v AS v FROM t ORDER BY v + 1 DESC NULLS LAST LIMIT 2", "SELECT * EXCLUDE (__pondra_order_0) FROM (SELECT -v AS v, v + 1 AS __pondra_order_0 FROM t) ORDER BY __pondra_order_0 DESC NULLS LAST LIMIT 2", 1),
            ("WITH c AS (SELECT 1) SELECT -v AS v FROM t ORDER BY t.v, (v), 1, w", "WITH c AS (SELECT 1) SELECT * EXCLUDE (__pondra_order_0, __pondra_order_1) FROM (SELECT -v AS v, t.v AS __pondra_order_0, w AS __pondra_order_1 FROM t) ORDER BY __pondra_order_0, v, 1, __pondra_order_1", 0),
            ("SELECT * FROM (SELECT -v AS v FROM t ORDER BY abs(v) LIMIT 1) AS q ORDER BY v", "SELECT * FROM (SELECT * EXCLUDE (__pondra_order_0) FROM (SELECT -v AS v, abs(v) AS __pondra_order_0 FROM t) ORDER BY __pondra_order_0 LIMIT 1) AS q ORDER BY v", 1),
        ] {
            assert_eq!(out(sql, "g v w"), (want.to_string(), asked), "{sql}");
        }
        for (sql, asked) in [
            ("SELECT -v AS v FROM t ORDER BY v", 0),
            ("SELECT v AS v, w AS x FROM t ORDER BY v + 1, t.v", 0),
            ("SELECT -v AS a FROM t ORDER BY a + 1", 1), // (no column `a`: the alias)
            ("SELECT -v AS a FROM t ORDER BY v + 1, t.v", 0),
            ("SELECT DISTINCT -v AS v FROM t ORDER BY t.v", 0),
            ("SELECT DISTINCT *, -v FROM t ORDER BY -v", 0),
            ("SELECT DISTINCT unnest(st), -v FROM t ORDER BY -v", 0),
            ("SELECT DISTINCT COLUMNS('v'), -v FROM t ORDER BY -v", 0),
            ("SELECT DISTINCT -v AS q FROM t ORDER BY -v, w", 0),
            ("SELECT DISTINCT v AS q FROM t ORDER BY t.v, 1", 0),
            ("SELECT -v AS v FROM t GROUP BY ALL ORDER BY v + 1", 1),
            ("SELECT -v AS v FROM t UNION SELECT 1 ORDER BY v + 1", 0),
            ("SELECT -v AS v FROM t ORDER BY t.v FOR UPDATE", 0),
        ] {
            assert_eq!(out(sql, "g v w"), (sql.to_string(), asked), "{sql}");
        }
    }

    #[test]
    fn the_look_finds_every_key_that_is_more_than_a_name() {
        for sql in ["SELECT 1 FROM t ORDER BY t.v", "select 1 from t order  by v desc nulls last, sum(v)", "… ORDER BY \"a b\" + 1", "… ORDER BY v::int", "… ORDER BY v IS NULL", "… ORDER BY (v)", "… ORDER BY -v",
            "… ORDER BY CASE WHEN v THEN 1 END", "… OVER (ORDER BY v) … ORDER\nBY v + 1", "… ORDER BY /* x */ v", "… ORDER BY v COLLATE \"C\"", "… ORDER BY 'é'"]
        {
            assert!(more_than_names(sql), "{sql}");
        }
        for sql in ["SELECT 1", "… ORDER BY v", "… ORDER BY 1, v DESC NULLS LAST , \"a b\" ASC;", "… OVER (ORDER BY v ROWS 1 PRECEDING) …", "… OVER (PARTITION BY g ORDER BY v)", "… ORDER BY v LIMIT 3", "reorder by t.v", "border by v+1", "order", "ORDER BY é"] {
            assert!(!more_than_names(sql), "{sql}");
        }
    }
}
