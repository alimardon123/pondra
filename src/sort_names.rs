//! `SELECT -v AS v FROM t ORDER BY v + 1`, `… ORDER BY t.v`, `SELECT g, sum(v) AS v FROM t GROUP BY g ORDER BY sum(v)`: an
//! ORDER BY whose key is more than a name reads the FROM's column `v`, as Postgres and DuckDB have it, though the select list
//! gives another value that name. (A name alone, `ORDER BY v`, is the list's.) DataFusion looks in the list first, so such a
//! key sorted by the wrong value, and a key it had to carry beside the list's `v` was refused as a second column of that name.
//!
//! Such an ORDER BY is said again over the list (`wrap_order::keys`): a key the list has is its column there, by name, and
//! any other is an item of the list with a name of its own, which the answer leaves out: `SELECT * EXCLUDE (k) FROM (SELECT
//! -v AS v, v + 1 AS k FROM t) ORDER BY k`. In the list a name is the FROM's column where it has one, else an alias before it
//! (`friendly.rewrite`), which is just what a key reads. So the FROM's columns are asked for only to tell whether anything
//! is to do: when a key names an alias alone. Left as written: a key beside DISTINCT or GROUP BY ALL that the list doesn't
//! have (both databases refuse the first), and a SELECT that locks its rows.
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
                let probe = self.asks.over(format!("SELECT * FROM {from} LIMIT 0"));
                self.asks.ask(|| Ask::Maybe(probe)).is_some_and(|cols| cols.iter().any(|c| names.contains(&c.name)))
            }
        };
        self.queries.push(over);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.leave();
        if self.queries.pop() == Some(true) && !self.asks.collecting() {
            self.changed |= over_the_list(q);
        }
        ControlFlow::Continue(())
    }
}

/// Does an ORDER BY read a column of the FROM by a name the select list gives another value?
enum Twice {
    No,
    Yes,
    /// If the FROM (this text) has a column of one of these names.
    If(Vec<String>, String),
}

fn read_twice(q: &Query) -> Twice {
    let (SetExpr::Select(s), Some(OrderBy { kind: OrderByKind::Expressions(keys), .. })) = (&*q.body, &q.order_by) else { return Twice::No };
    // (`t.v AS v` is the column itself)
    let is_column = |e: &Expr, name: &str| match e {
        Expr::Identifier(i) => ident(i) == name,
        Expr::CompoundIdentifier(p) => p.last().is_some_and(|i| ident(i) == name),
        _ => false,
    };
    let given: Vec<String> = s.projection.iter().filter_map(|i| match i {
        SelectItem::ExprWithAlias { expr, alias } => Some(ident(alias)).filter(|name| !is_column(expr, name)),
        _ => None,
    }).collect();
    if given.is_empty() || !q.locks.is_empty() || s.into.is_some() {
        return Twice::No;
    }
    let mut alone = Vec::new();
    for key in keys.iter().map(|k| crate::wrap_order::bare_key(&k.expr)).filter(|k| !matches!(k, Expr::Identifier(_))) {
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
        false => Twice::If(alone, s.from.iter().map(crate::text::print).collect::<Vec<_>>().join(", ")),
    }
}

/// `q`'s ORDER BY said over its select list, as the module says; whether it could be.
fn over_the_list(q: &mut Query) -> bool {
    let Some((keys, hidden)) = crate::wrap_order::keys(q, None, true) else { return false };
    let order = Some(OrderBy { kind: keys, interpolate: None });
    if hidden.is_empty() {
        q.order_by = order;
        return true;
    }
    let mut list = crate::text::query_of(*std::mem::replace(&mut q.body, Box::new(crate::text::select_of(vec![], vec![], None))));
    let exclude = crate::wrap_order::hide(&mut list, hidden);
    let over = |q: Query, opt_exclude| {
        let from = TableWithJoins { relation: TableFactor::Derived { lateral: false, subquery: Box::new(q), alias: None, sample: None }, joins: vec![] };
        crate::text::select_of(vec![SelectItem::Wildcard(WildcardAdditionalOptions { opt_exclude, ..Default::default() })], vec![from], None)
    };
    // (`LIMIT 25%` numbers the rows by the keys, so it is taken where they are)
    if crate::friendly::limits_percent(q) {
        let mut some = crate::text::query_of(over(list, None));
        some.limit_clause = q.limit_clause.take();
        some.order_by = order.clone();
        list = some;
    }
    *q.body = over(list, exclude);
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
            ("SELECT DISTINCT -v AS v FROM t ORDER BY -v", "SELECT DISTINCT -v AS v FROM t ORDER BY v", 1),
            // (any other is hidden beside it; one of the table's by its name needs no question)
            ("SELECT -v AS v FROM t ORDER BY v + 1 DESC NULLS LAST LIMIT 2", "SELECT * EXCLUDE (__pondra_order_0) FROM (SELECT -v AS v, v + 1 AS __pondra_order_0 FROM t) ORDER BY __pondra_order_0 DESC NULLS LAST LIMIT 2", 1),
            ("WITH c AS (SELECT 1) SELECT -v AS v FROM t ORDER BY t.v, (v), 1, w", "WITH c AS (SELECT 1) SELECT * EXCLUDE (__pondra_order_0, __pondra_order_1) FROM (SELECT -v AS v, t.v AS __pondra_order_0, w AS __pondra_order_1 FROM t) ORDER BY __pondra_order_0, v, 1, __pondra_order_1", 0),
            // (a share of the rows is taken where the keys are)
            ("SELECT -v AS v FROM t ORDER BY t.v LIMIT pondra_limit_percent(50)", "SELECT * EXCLUDE (__pondra_order_0) FROM (SELECT * FROM (SELECT -v AS v, t.v AS __pondra_order_0 FROM t) ORDER BY __pondra_order_0 LIMIT pondra_limit_percent(50)) ORDER BY __pondra_order_0", 0),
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
