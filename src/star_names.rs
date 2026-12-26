//! `SELECT *, upper(t) AS t FROM h`: an item named as a column that a `*` beside it gives. Postgres and DuckDB answer both; the
//! planner refuses the list ("Schema contains qualified field name h.t and unqualified field name t which would be ambiguous").
//!
//! Only the planner knows what a `*` gives, so a statement is changed once it was refused, by the name the refusal says: the item is
//! `t_1` in the plan, as `friendly::distinct_aliases` names the later of two items alike, and a reference to the name is refused as
//! ambiguous, as Postgres refuses it. The Postgres port sends the names as written.
//!
//! And `SELECT orders.* FROM sales.orders`: the planner finds a star's table by its whole name only, though a column's
//! (`orders.id`) by any part of it. Each such star is written with its table's whole name before the plan (`in_full`), which is
//! the name it has once the search path is on it, too.
use crate::text::{column_of, ident};
use anyhow::Result;
use datafusion::common::{DataFusionError, SchemaError};
use datafusion::sql::sqlparser::ast::*;
use std::collections::HashSet;
use std::ops::ControlFlow;

tokio::task_local! {
    /// Set while the query planned is one a table or a view is made of.
    static MADE: ();
}

/// Plans the query a table's or a view's columns are made of: a name its list gives twice is refused 42701, not named apart.
pub(crate) async fn made<F: std::future::Future>(planning: F) -> F::Output { MADE.scope((), planning).await }

/// What the planner refused: the column's relation and name; or a column given under its own name (`a AS a`), which it doesn't name.
enum Said {
    Column { of: String, name: String },
    Own,
}

fn said(refused: &DataFusionError) -> Option<Said> {
    match refused.find_root() {
        DataFusionError::SchemaError(e, _) => match &**e {
            SchemaError::AmbiguousReference { field } => Some(Said::Column { of: field.relation.as_ref()?.table().to_string(), name: field.name.clone() }),
            _ => None,
        },
        e => e.to_string().contains("require unique expression names").then_some(Said::Own),
    }
}

/// Names apart what `refused`, the planner's words for `stmt`, says is one of a `*`'s columns too. Whether any was; the next refusal
/// may say another. An error where the statement reads such a name. (A MATCH_RECOGNIZE's measure named as a column of its input is
/// refused in words of its own: `pattern::reworded`.)
pub(crate) fn apart(stmt: &mut Statement, refused: &DataFusionError) -> Result<bool> {
    let Some(said) = said(refused).filter(|_| !stmt.to_string().contains("pondra_match")) else { return Ok(false) };
    // (a list with the star's column beside the item is one that gives the name twice)
    let mut told = stmt.clone();
    if !each(&mut told, &said, |s, at, _| s.projection.push(SelectItem::UnnamedExpr(Expr::Identifier(named(&s.projection[at]).expect("a name").clone())))) {
        return Ok(false);
    }
    if let (Ok(()), Statement::Query(q)) = (MADE.try_with(|_| ()), &told) {
        crate::friendly::made_twice(q)?;
    }
    crate::friendly::names_twice(&told)?;
    Ok(each(stmt, &said, |s, at, taken| {
        if let SelectItem::ExprWithAlias { alias, .. } = &mut s.projection[at] {
            let name = ident(alias);
            let fresh = (1..).map(|k| format!("{name}_{k}")).find(|n| !taken.contains(n)).expect("a free name");
            *alias = Ident::with_quote('"', fresh.clone());
            taken.insert(fresh);
        }
    }))
}

fn named(item: &SelectItem) -> Option<&Ident> {
    match item {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias),
        _ => None,
    }
}

/// Does `f` for each item of a list with a `*` that `said` is of, given the list's names. Whether there was one.
fn each(stmt: &mut Statement, said: &Said, f: impl FnMut(&mut Select, usize, &mut HashSet<String>)) -> bool {
    struct Lists<'a, F>(&'a Said, F, bool);
    impl<F: FnMut(&mut Select, usize, &mut HashSet<String>)> VisitorMut for Lists<'_, F> {
        type Break = ();
        fn post_visit_select(&mut self, s: &mut Select) -> ControlFlow<()> {
            if !s.projection.iter().any(|i| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..))) || !from(s, self.0) {
                return ControlFlow::Continue(());
            }
            let mut names: HashSet<String> = s.projection.iter().filter_map(named).map(ident).collect();
            for at in 0..s.projection.len() {
                let SelectItem::ExprWithAlias { expr, alias } = &s.projection[at] else { continue };
                let is = match self.0 {
                    Said::Column { name, .. } => ident(alias) == *name,
                    Said::Own => column_of(expr).is_some_and(|c| ident(c) == ident(alias)),
                };
                if is {
                    (self.1)(s, at, &mut names);
                    self.2 = true;
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut lists = Lists(said, f, false);
    let _ = crate::walk::visit_mut(stmt, &mut lists);
    lists.2
}

/// Is one of the relations `s` reads the one `said` names? One with no name of its own may be.
fn from(s: &Select, said: &Said) -> bool {
    let Said::Column { of, .. } = said else { return true };
    s.from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation))).any(|r| crate::whole_rows::item_name(r).is_none_or(|n| n == *of))
}

/// Whether `sql` may hold a star of one table (`in_full`).
pub(crate) fn of_a_table(sql: &str) -> bool { sql.contains(".*") }

/// Writes each `t.*` that names a table of its select's FROM by a part of its name, or by more than the FROM has, with the name
/// the FROM has: `orders.*` of `sales.orders`, `public.orders.*` of `orders`. `here`: the database that a name without one is in,
/// and the schema that a table's name alone is (`temp::schema_of`). A name that two tables have is refused, as Postgres refuses it; one that none has is left for the plan to refuse.
pub(crate) fn in_full(stmt: &mut Statement, here: (&str, &dyn Fn(&str) -> &'static str)) -> Result<()> {
    struct Stars<'a> {
        here: (&'a str, &'a dyn Fn(&str) -> &'static str),
        froms: Vec<Named>,
    }
    impl Stars<'_> {
        fn star(&self, star: &mut ObjectName) -> ControlFlow<anyhow::Error> {
            let (Some(from), Some(parts)) = (self.froms.last(), parts(star)) else { return ControlFlow::Continue(()) };
            if from.called.contains(&parts) {
                return ControlFlow::Continue(());
            }
            let whole = |name: &[String]| match name {
                [table] => [self.here.0, (self.here.1)(table), table].join("\0"),
                [schema, table] => [self.here.0, schema, table].join("\0"),
                _ => name.join("\0"),
            };
            let is = |name: &[String]| if name.len() > parts.len() { name.ends_with(&parts) } else { whole(name) == whole(&parts) };
            let mut found = from.tables.iter().filter(|(name, _)| is(name));
            if let Some((_, name)) = found.next() {
                if found.next().is_some() {
                    return ControlFlow::Break(crate::codes::coded("42P09", format!("table reference \"{}\" is ambiguous", parts.join("."))));
                }
                *star = name.clone();
            }
            ControlFlow::Continue(())
        }
    }
    impl VisitorMut for Stars<'_> {
        type Break = anyhow::Error;
        fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<anyhow::Error> {
            let mut named = Named::default();
            s.from.iter().for_each(|t| named.add(t));
            self.froms.push(named);
            for item in &mut s.projection {
                if let SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), _) = item {
                    self.star(name)?;
                }
            }
            ControlFlow::Continue(())
        }
        fn post_visit_select(&mut self, _: &mut Select) -> ControlFlow<anyhow::Error> {
            self.froms.pop();
            ControlFlow::Continue(())
        }
        // (`count(orders.*)`)
        fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
            if let Expr::Function(Function { args: FunctionArguments::List(l), .. }) = e {
                for a in &mut l.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(name)) = a {
                        self.star(name)?;
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    match crate::walk::visit_mut(stmt, &mut Stars { here, froms: vec![] }) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// What the items of a FROM are called: each as a star may name it whole, and the tables with no alias, by their names.
#[derive(Default)]
struct Named {
    called: HashSet<Vec<String>>,
    tables: Vec<(Vec<String>, ObjectName)>,
}

impl Named {
    fn add(&mut self, t: &TableWithJoins) {
        for r in std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)) {
            match r {
                TableFactor::NestedJoin { table_with_joins, alias: None } => self.add(table_with_joins),
                TableFactor::Table { name, alias: None, args: None, .. } => {
                    if let Some(parts) = parts(name) {
                        self.called.insert(parts.clone());
                        self.tables.push((parts, name.clone()));
                    }
                }
                r => self.called.extend(crate::whole_rows::item_name(r).map(|n| vec![n])),
            }
        }
    }
}

/// A name's parts, where all of them are words.
pub(crate) fn parts(name: &ObjectName) -> Option<Vec<String>> { name.0.iter().map(|p| p.as_ident().map(ident)).collect() }

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;

    /// The answers, their columns' names, and what is refused.
    #[tokio::test]
    async fn an_item_named_as_a_stars_column_is_answered_beside_it() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let h = "(VALUES (1, 'a'), (2, 'b')) h(n, t)";
        for (sql, names, want) in [
            (format!("SELECT *, upper(t) AS t FROM {h} ORDER BY n"), "n,t,t_1", "1|a|A, 2|b|B"),
            (format!("SELECT upper(t) AS t, h.*, n + 1 AS n FROM {h} ORDER BY h.n"), "t_1,n,t,n_1", "A|1|a|2, B|2|b|3"),
            (format!("SELECT n AS n, * FROM {h} ORDER BY 1"), "n_1,n,t", "1|1|a, 2|2|b"),
            (format!("SELECT * FROM (SELECT *, upper(t) AS t, 0 AS t_1 FROM {h}) q ORDER BY n"), "n,t,t_2,t_1", "1|a|A|0, 2|b|B|0"),
            (format!("WITH u AS (SELECT *, count(*) OVER () AS n FROM {h}) SELECT count(*) AS n FROM u"), "n", "2"),
            ("SELECT x.n + 1 AS n, y.* FROM (SELECT 1 AS n) x JOIN (SELECT 1 AS n) y ON x.n = y.n".to_string(), "n_1,n", "2|1"),
        ] {
            let frame = crate::engine::sql(&ctx, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(frame.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>().join(","), names, "{sql}");
            let batches = frame.collect().await.unwrap();
            let line = |b: &datafusion::arrow::array::RecordBatch, i: usize| b.columns().iter().map(|c| array_value_to_string(c, i).unwrap()).collect::<Vec<_>>().join("|");
            assert_eq!(batches.iter().flat_map(|b| (0..b.num_rows()).map(move |i| line(b, i))).collect::<Vec<_>>().join(", "), want, "{sql}");
        }
        for sql in [
            format!("SELECT *, upper(t) AS t FROM {h} ORDER BY t"),
            format!("SELECT t FROM (SELECT *, upper(t) AS t FROM {h}) q"),
            format!("WITH u AS (SELECT upper(t) AS t, * FROM {h}) SELECT n FROM u WHERE t = 'a'"),
        ] {
            let refused = crate::engine::sql(&ctx, &sql).await.err().unwrap_or_else(|| panic!("{sql}: answered"));
            assert!(refused.to_string().contains("is ambiguous"), "{sql}: {refused}");
        }
        // (a table's or a view's columns are one of each name, though a subquery's needn't be)
        for (sql, answered) in [
            (format!("SELECT *, upper(t) AS t FROM {h}"), false),
            (format!("SELECT * FROM (SELECT *, upper(t) AS t FROM {h}) q"), false),
            (format!("SELECT n FROM (SELECT *, upper(t) AS t FROM {h}) q"), true),
        ] {
            let made = super::made(crate::engine::sql(&ctx, &sql)).await;
            assert_eq!(made.map_err(|e| crate::codes::of(&e.into()).to_string()).map(|_| ()), if answered { Ok(()) } else { Err("42701".to_string()) }, "{sql}");
        }
    }

    /// `t.*` by a part of the table's name, or by more than the FROM has, as its columns are named; an alias is a table's only name.
    #[test]
    fn a_tables_star_is_found_as_its_columns_are() {
        for (sql, want) in [
            ("SELECT orders.* FROM sales.orders", "SELECT sales.orders.* FROM sales.orders"),
            ("SELECT count(orders.*), max(a) FROM sales.orders", "SELECT count(sales.orders.*), max(a) FROM sales.orders"),
            ("SELECT Orders.* FROM (sales.orders JOIN c ON true) JOIN d ON true", "SELECT sales.orders.* FROM (sales.orders JOIN c ON true) JOIN d ON true"),
            ("SELECT public.t.*, lake.public.t.* FROM t", "SELECT t.*, t.* FROM t"),
            ("SELECT t.* FROM lake.public.t", "SELECT lake.public.t.* FROM lake.public.t"),
            ("SELECT (SELECT count(orders.*) FROM sales.orders) FROM hr.orders", "SELECT (SELECT count(sales.orders.*) FROM sales.orders) FROM hr.orders"),
            ("SELECT sales.orders.*, hr.orders.* FROM sales.orders, hr.orders", "SELECT sales.orders.*, hr.orders.* FROM sales.orders, hr.orders"),
            // (left for the plan to answer, or to refuse)
            ("SELECT orders.* FROM sales.orders AS o", "SELECT orders.* FROM sales.orders AS o"),
            ("SELECT orders.* FROM sales.cust AS orders, hr.orders AS o", "SELECT orders.* FROM sales.cust AS orders, hr.orders AS o"),
            ("SELECT hr.orders.* FROM sales.orders", "SELECT hr.orders.* FROM sales.orders"),
            ("SELECT \"Orders\".* FROM sales.orders", "SELECT \"Orders\".* FROM sales.orders"),
        ] {
            let mut stmt = crate::parsed::once(sql).unwrap().remove(0);
            super::in_full(&mut stmt, ("lake", &|_| "public")).unwrap();
            assert_eq!(crate::text::sql(&stmt), want, "{sql}");
        }
        let two = "SELECT orders.* FROM sales.orders JOIN hr.orders ON sales.orders.a = hr.orders.a";
        let refused = super::in_full(&mut crate::parsed::once(two).unwrap()[0], ("lake", &|_| "public")).unwrap_err();
        assert_eq!((crate::codes::of(&refused), refused.to_string().as_str()), ("42P09", "table reference \"orders\" is ambiguous"));
    }
}
