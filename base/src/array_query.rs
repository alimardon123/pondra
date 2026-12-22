//! `ARRAY(SELECT …)`: the query's values as a list, in its ORDER BY's order, NULLs kept, and an empty list (not NULL) when it
//! has no rows. DataFusion answers the form as `[]` whatever the query holds, so `of_query` writes each one as
//! `coalesce((…), make_array())` around one of two queries:
//!
//! - **Plain**: one SELECT with no GROUP BY, HAVING, QUALIFY, WINDOW, LIMIT, OFFSET, FETCH or `DISTINCT ON`, and no
//!   aggregate, window call or `unnest`/`generate_series` in its item or its ORDER BY. The item becomes the aggregate in
//!   place, so a WHERE on the outer row still plans (a derived table of such a query can't: `grouping.rs` has the same form).
//! - **Anything else**: a derived table, `SELECT array_agg(__v …) FROM (…) AS __q (__v, __k1, …)`. Its columns are named
//!   there, not by an alias inside, so the item keeps its expression and its alias, and each ORDER BY key that isn't the
//!   item is one more column of the query (`__k1`, …). The query keeps its own ORDER BY and LIMIT, so LIMIT takes the same rows.
//!
//! The aggregate of no rows is NULL, so it is coalesced to an empty list. The session's aggregates are passed in: base has
//! no list of them.

use crate::codes::coded;
use datafusion::sql::sqlparser::ast::{
    self, helpers::attached_token::AttachedToken, Distinct, DuplicateTreatment, Expr, FunctionArgumentClause,
    FunctionArgumentList, FunctionArguments, GroupByExpr, OrderByExpr, OrderByKind, Select, SelectFlavor, SelectItem,
    SetExpr, Statement, TableAliasColumnDef, TableFactor, TableWithJoins,
};
use std::ops::ControlFlow;

/// `stmt` rewritten in place: each `ARRAY(query)` in it is `of_query`'s list. True when one was; an error (a SQLSTATE) when a
/// query is one Postgres refuses. A statement without the form is walked once and not changed.
pub fn rewrite(stmt: &mut Statement, aggregate: &dyn Fn(&str) -> bool) -> anyhow::Result<bool> {
    let mut changed = false;
    let broke = crate::walk::visit_expressions_mut(stmt, |e| {
        let Expr::Function(f) = e else { return ControlFlow::Continue(()) };
        if !is_array(&f.name) {
            return ControlFlow::Continue(());
        }
        let ast::FunctionArguments::Subquery(q) = &f.args else { return ControlFlow::Continue(()) };
        match of_query(q, aggregate) {
            Ok(list) => {
                *e = list;
                changed = true;
                ControlFlow::Continue(())
            }
            Err(err) => ControlFlow::Break(err),
        }
    });
    match broke {
        ControlFlow::Break(err) => Err(err),
        ControlFlow::Continue(()) => Ok(changed),
    }
}

/// `ARRAY(q)` as the whole replacement expression: `coalesce((…), make_array())` around the plain or the derived query.
pub fn of_query(q: &ast::Query, aggregate: &dyn Fn(&str) -> bool) -> anyhow::Result<Expr> {
    let width = match first_of(&q.body)? {
        First::Select(s) => s.projection.len(),
        First::Values(v) => v.rows.first().map_or(1, |r| r.content.len()),
    };
    if width > 1 {
        return Err(coded("42601", "subquery must return only one column"));
    }
    let list = match q.body.as_ref() {
        SetExpr::Select(select) => match plain(q, select, aggregate)? {
            Some(list) => list,
            None => derived(q)?,
        },
        _ => derived(q)?,
    };
    Ok(crate::text::function("coalesce", vec![Expr::Subquery(Box::new(list)), crate::text::function("make_array", vec![])]))
}

/// `ARRAY`, unquoted, as a whole function name.
fn is_array(name: &ast::ObjectName) -> bool {
    matches!(name.0.as_slice(), [part] if part.as_ident().is_some_and(|i| i.quote_style.is_none() && i.value.eq_ignore_ascii_case("array")))
}

/// A function's last name, lower-cased (`pg_catalog.array_agg` is `array_agg`).
fn last_name(name: &ast::ObjectName) -> String {
    name.0.last().and_then(|p| p.as_ident()).map(|i| i.value.to_lowercase()).unwrap_or_default()
}

/// The first SELECT or VALUES of a query's body: the one whose column a set operation's ORDER BY names.
enum First<'a> {
    Select(&'a Select),
    Values(&'a ast::Values),
}

fn first_of(body: &SetExpr) -> anyhow::Result<First<'_>> {
    match body {
        SetExpr::Select(s) => Ok(First::Select(s.as_ref())),
        SetExpr::Values(v) => Ok(First::Values(v)),
        SetExpr::SetOperation { left, .. } => first_of(left),
        SetExpr::Query(q) => first_of(&q.body),
        _ => Err(coded("0A000", "ARRAY(SELECT …): the query must return rows")),
    }
}

/// The one column of a SELECT item that a list can name: its expression, and its alias if it has one.
struct Column<'a> {
    expr: &'a Expr,
    alias: Option<&'a ast::Ident>,
}

fn column(item: &SelectItem) -> Option<Column<'_>> {
    match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAliases { expr, .. } => Some(Column { expr, alias: None }),
        SelectItem::ExprWithAlias { expr, alias } => Some(Column { expr, alias: Some(alias) }),
        _ => None,
    }
}

/// The name a set operation's (or VALUES') column has, as its ORDER BY may name it: the alias, or the column's own name.
fn column_name(item: &SelectItem) -> Option<String> {
    match item {
        SelectItem::ExprWithAlias { alias, .. } => Some(crate::text::ident(alias)),
        SelectItem::UnnamedExpr(Expr::Identifier(i)) => Some(crate::text::ident(i)),
        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => parts.last().map(crate::text::ident),
        SelectItem::UnnamedExpr(Expr::Function(f)) => Some(last_name(&f.name)),
        _ => None,
    }
}

/// The position an ORDER BY key names (`ORDER BY 2`), when it is a number.
fn position(key: &Expr) -> Option<i64> {
    match key {
        Expr::Value(v) => match &v.value {
            ast::Value::Number(n, _) => n.parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

/// Whether an ORDER BY key of a one-column SELECT is that column: its position (1), its alias, or the expression itself.
/// A bare name is the alias first, as Postgres reads it: an output column before an input one.
fn stands(key: &Expr, col: &Column<'_>) -> anyhow::Result<bool> {
    if let Some(n) = position(key) {
        return if n == 1 { Ok(true) } else { Err(coded("42P10", format!("ORDER BY position {n} is not in select list"))) };
    }
    let alias = matches!((key, col.alias), (Expr::Identifier(i), Some(a)) if crate::text::ident(i) == crate::text::ident(a));
    Ok(alias || crate::text::print(key) == crate::text::print(col.expr))
}

/// A key of a set operation or VALUES: a position (its one column), or that column's name. Anything else is refused.
fn check_set_key(key: &Expr, name: Option<&str>) -> anyhow::Result<()> {
    if let Some(n) = position(key) {
        return if n == 1 { Ok(()) } else { Err(coded("42P10", format!("ORDER BY position {n} is not in select list"))) };
    }
    match key {
        Expr::Identifier(i) if name.is_some_and(|n| n == crate::text::ident(i)) => Ok(()),
        Expr::Identifier(i) => Err(coded("42703", format!("column \"{}\" does not exist", i.value))),
        _ => Err(coded("0A000", "invalid UNION/INTERSECT/EXCEPT ORDER BY clause")),
    }
}

/// Whether `e` holds what a plain query can't: an aggregate, a window call, or a call that makes rows.
fn needs_derived(e: &Expr, aggregate: &dyn Fn(&str) -> bool) -> bool {
    let mut found = false;
    let _ = crate::walk::visit_expressions(e, |x| {
        if let Expr::Function(f) = x {
            let name = last_name(&f.name);
            if f.over.is_some() || aggregate(&name) || matches!(name.as_str(), "unnest" | "generate_series") {
                found = true;
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    });
    found
}

fn order_keys(q: &ast::Query) -> anyhow::Result<Vec<OrderByExpr>> {
    match q.order_by.as_ref().map(|o| &o.kind) {
        None => Ok(vec![]),
        Some(OrderByKind::Expressions(keys)) => Ok(keys.clone()),
        Some(OrderByKind::All(_)) => Err(coded("0A000", "ARRAY(SELECT … ORDER BY ALL): name the keys")),
    }
}

/// `array_agg(arg …)`, with DISTINCT and ORDER BY where they are asked for.
fn aggregate_of(args: Vec<Expr>, distinct: bool, order: Vec<OrderByExpr>) -> Expr {
    Expr::Function(ast::Function {
        name: ast::ObjectName::from(vec![ast::Ident::new("array_agg")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: distinct.then_some(DuplicateTreatment::Distinct),
            args: args.into_iter().map(|a| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(a))).collect(),
            clauses: if order.is_empty() { vec![] } else { vec![FunctionArgumentClause::OrderBy(order)] },
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// The plain form, or None when the query needs a derived table.
fn plain(q: &ast::Query, select: &Select, aggregate: &dyn Fn(&str) -> bool) -> anyhow::Result<Option<ast::Query>> {
    let shape = matches!(select.distinct, None | Some(Distinct::All) | Some(Distinct::Distinct))
        && matches!(&select.group_by, GroupByExpr::Expressions(by, mods) if by.is_empty() && mods.is_empty())
        && select.having.is_none()
        && select.qualify.is_none()
        && select.named_window.is_empty()
        && q.limit_clause.is_none()
        && q.fetch.is_none();
    let Some(col) = select.projection.first().and_then(column) else { return Ok(None) };
    if !shape || needs_derived(col.expr, aggregate) {
        return Ok(None);
    }
    // (DISTINCT's aggregate takes its ORDER BY over the item alone, so every key must be the item)
    let distinct = matches!(select.distinct, Some(Distinct::Distinct));
    let mut order = Vec::new();
    for key in order_keys(q)? {
        if needs_derived(&key.expr, aggregate) {
            return Ok(None);
        }
        let item = stands(&key.expr, &col)?;
        if distinct && !item {
            return Err(coded("42P10", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"));
        }
        let expr = if item { col.expr.clone() } else { key.expr };
        order.push(OrderByExpr { expr, options: key.options, with_fill: None });
    }
    let mut out = q.clone();
    out.order_by = None;
    if let SetExpr::Select(s) = out.body.as_mut() {
        s.distinct = None;
        s.projection = vec![SelectItem::UnnamedExpr(aggregate_of(vec![col.expr.clone()], distinct, order))];
    }
    Ok(Some(out))
}

/// The derived-table form: the query as it is, its columns named `__v` (the item) and `__k1`, … (the keys that aren't),
/// and the aggregate over them.
fn derived(q: &ast::Query) -> anyhow::Result<ast::Query> {
    let select = match q.body.as_ref() {
        SetExpr::Select(s) => Some(s.as_ref()),
        _ => None,
    };
    let star = select.is_some_and(|s| matches!(s.projection.first(), Some(SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..))));
    let distinct = select.is_some_and(|s| matches!(s.distinct, Some(Distinct::Distinct)));
    let set_name = match first_of(&q.body)? {
        First::Values(_) => Some("column1".to_string()),
        First::Select(s) => s.projection.first().and_then(column_name),
    };
    let mut appended: Vec<Expr> = Vec::new();
    let mut order = Vec::new();
    for key in order_keys(q)? {
        let name = match select {
            // (`*` is one column; its key is that column, a position or a bare name, the table alias's whole row)
            Some(_) if star => {
                if position(&key.expr) != Some(1) && !matches!(key.expr, Expr::Identifier(_)) {
                    return Err(coded("0A000", "ARRAY(SELECT * … ORDER BY …): name the column in the select list"));
                }
                "__v".to_string()
            }
            Some(s) => {
                let col = s.projection.first().and_then(column).ok_or_else(|| coded("0A000", "ARRAY(SELECT …): no column"))?;
                if stands(&key.expr, &col)? {
                    "__v".to_string()
                } else {
                    if distinct {
                        return Err(coded("42P10", "for SELECT DISTINCT, ORDER BY expressions must appear in select list"));
                    }
                    appended.push(key.expr);
                    format!("__k{}", appended.len())
                }
            }
            None => {
                check_set_key(&key.expr, set_name.as_deref())?;
                "__v".to_string()
            }
        };
        order.push(OrderByExpr { expr: Expr::Identifier(ast::Ident::new(name)), options: key.options, with_fill: None });
    }
    let appended_count = appended.len();
    let mut inner = q.clone();
    if let SetExpr::Select(s) = inner.body.as_mut() {
        for (i, expr) in appended.into_iter().enumerate() {
            s.projection.push(SelectItem::ExprWithAlias { expr, alias: ast::Ident::new(format!("__k{}", i + 1)) });
        }
    }
    let mut columns = vec![TableAliasColumnDef { name: ast::Ident::new("__v"), data_type: None }];
    columns.extend((1..=appended_count).map(|i| TableAliasColumnDef { name: ast::Ident::new(format!("__k{i}")), data_type: None }));
    let source = TableWithJoins {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(inner),
            alias: Some(ast::TableAlias { explicit: true, name: ast::Ident::new("__q"), columns, at: None }),
            sample: None,
        },
        joins: vec![],
    };
    let agg = aggregate_of(vec![Expr::Identifier(ast::Ident::new("__v"))], false, order);
    Ok(ast::Query {
        with: None,
        body: Box::new(SetExpr::Select(Box::new(select_of(vec![SelectItem::UnnamedExpr(agg)], vec![source])))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: vec![],
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: vec![],
    })
}

/// A SELECT with only a list and a FROM: every other clause empty, as `SELECT` without them reads.
fn select_of(projection: Vec<SelectItem>, from: Vec<TableWithJoins>) -> Select {
    Select {
        select_token: AttachedToken::empty(),
        optimizer_hints: vec![],
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection,
        exclude: None,
        into: None,
        from,
        lateral_views: vec![],
        prewhere: None,
        selection: None,
        connect_by: vec![],
        group_by: GroupByExpr::Expressions(vec![], vec![]),
        cluster_by: vec![],
        distribute_by: vec![],
        sort_by: vec![],
        having: None,
        named_window: vec![],
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        flavor: SelectFlavor::Standard,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};

    fn agg(n: &str) -> bool { ["count", "sum", "max", "median"].contains(&n) }

    /// `sql`'s one statement rewritten: its text, which must read back to the same tree.
    fn rewritten(sql: &str) -> String {
        let mut stmts = crate::parsed::generic(sql).expect("the input parses");
        assert!(rewrite(&mut stmts[0], &agg).expect("it rewrites"), "{sql}");
        let text = crate::text::sql(&stmts[0]);
        assert!(crate::parsed::reads_back(&stmts[0]), "{text}");
        let back = Parser::parse_sql(&GenericDialect {}, &text).expect("the text parses");
        assert_eq!(back.len(), 1, "{text}");
        assert_eq!(back[0].to_string(), stmts[0].to_string(), "{text}");
        text
    }

    /// Each row: the input, and the text it rewrites to. The expected text must itself print as it is.
    fn table(rows: &[(&str, &str)]) {
        for (sql, out) in rows {
            assert_eq!(rewritten(sql), *out, "{sql}");
            let parsed = Parser::parse_sql(&GenericDialect {}, out).expect("the expected text parses");
            assert_eq!(crate::text::sql(&parsed[0]), *out, "{out}");
        }
    }

    /// The SQLSTATE and the message of the refusal of `sql`.
    fn refused(sql: &str) -> (&'static str, String) {
        let mut stmts = crate::parsed::generic(sql).expect("the input parses");
        let e = rewrite(&mut stmts[0], &agg).expect_err(sql);
        (crate::codes::of(&e), e.to_string())
    }

    #[test]
    fn plain_queries_aggregate_their_item_in_place() {
        table(&[
            ("SELECT ARRAY(SELECT x FROM t) FROM u", "SELECT coalesce((SELECT array_agg(x) FROM t), make_array()) FROM u"),
            (
                "SELECT ARRAY(SELECT x FROM t ORDER BY k DESC NULLS LAST, j) FROM u",
                "SELECT coalesce((SELECT array_agg(x ORDER BY k DESC NULLS LAST, j) FROM t), make_array()) FROM u",
            ),
            (
                "SELECT ARRAY(SELECT x FROM t ORDER BY 1 DESC) FROM u",
                "SELECT coalesce((SELECT array_agg(x ORDER BY x DESC) FROM t), make_array()) FROM u",
            ),
            (
                "SELECT ARRAY(SELECT -id AS id FROM t ORDER BY id) FROM u",
                "SELECT coalesce((SELECT array_agg(-id ORDER BY -id) FROM t), make_array()) FROM u",
            ),
            (
                "SELECT o.id, ARRAY(SELECT v FROM t WHERE t.oid = o.id ORDER BY v) AS vs FROM o",
                "SELECT o.id, coalesce((SELECT array_agg(v ORDER BY v) FROM t WHERE t.oid = o.id), make_array()) AS vs FROM o",
            ),
            (
                "SELECT ARRAY(SELECT DISTINCT x FROM t ORDER BY x) FROM u",
                "SELECT coalesce((SELECT array_agg(DISTINCT x ORDER BY x) FROM t), make_array()) FROM u",
            ),
            ("SELECT ARRAY(SELECT DISTINCT x FROM t) FROM u", "SELECT coalesce((SELECT array_agg(DISTINCT x) FROM t), make_array()) FROM u"),
            (
                "SELECT ARRAY(WITH c AS (SELECT 1 AS v) SELECT v FROM c ORDER BY v)",
                "SELECT coalesce((WITH c AS (SELECT 1 AS v) SELECT array_agg(v ORDER BY v) FROM c), make_array())",
            ),
            (
                "SELECT ARRAY(SELECT ARRAY(SELECT y FROM u ORDER BY y) FROM t)",
                "SELECT coalesce((SELECT array_agg(coalesce((SELECT array_agg(y ORDER BY y) FROM u), make_array())) FROM t), make_array())",
            ),
            (
                "SELECT x FROM t WHERE x = ANY(ARRAY(SELECT y FROM u WHERE u.k = t.k))",
                "SELECT x FROM t WHERE x = ANY(coalesce((SELECT array_agg(y) FROM u WHERE u.k = t.k), make_array()))",
            ),
        ]);
    }

    #[test]
    fn other_queries_become_a_derived_table_with_named_columns() {
        table(&[
            (
                "SELECT ARRAY(SELECT count(*) FROM t) FROM u",
                "SELECT coalesce((SELECT array_agg(__v) FROM (SELECT count(*) FROM t) AS __q (__v)), make_array()) FROM u",
            ),
            (
                "SELECT ARRAY(SELECT row_number() OVER (ORDER BY x) FROM t)",
                "SELECT coalesce((SELECT array_agg(__v) FROM (SELECT row_number() OVER (ORDER BY x) FROM t) AS __q (__v)), make_array())",
            ),
            (
                "SELECT ARRAY(SELECT unnest(a) FROM t)",
                "SELECT coalesce((SELECT array_agg(__v) FROM (SELECT unnest(a) FROM t) AS __q (__v)), make_array())",
            ),
            (
                "SELECT ARRAY(SELECT g FROM t GROUP BY g ORDER BY count(*))",
                "SELECT coalesce((SELECT array_agg(__v ORDER BY __k1) \
                    FROM (SELECT g, count(*) AS __k1 FROM t GROUP BY g ORDER BY count(*)) AS __q (__v, __k1)), make_array())",
            ),
            (
                "SELECT ARRAY(SELECT g FROM t GROUP BY g HAVING count(*) > 1 ORDER BY g)",
                "SELECT coalesce((SELECT array_agg(__v ORDER BY __v) \
                    FROM (SELECT g FROM t GROUP BY g HAVING count(*) > 1 ORDER BY g) AS __q (__v)), make_array())",
            ),
            (
                "SELECT ARRAY(SELECT x FROM t ORDER BY k LIMIT 2)",
                "SELECT coalesce((SELECT array_agg(__v ORDER BY __k1) \
                    FROM (SELECT x, k AS __k1 FROM t ORDER BY k LIMIT 2) AS __q (__v, __k1)), make_array())",
            ),
            (
                "SELECT ARRAY(SELECT -id AS id FROM t LIMIT 2)",
                "SELECT coalesce((SELECT array_agg(__v) FROM (SELECT -id AS id FROM t LIMIT 2) AS __q (__v)), make_array())",
            ),
            (
                "SELECT ARRAY(SELECT DISTINCT ON (g) x FROM t ORDER BY g, x)",
                "SELECT coalesce((SELECT array_agg(__v ORDER BY __k1, __v) \
                    FROM (SELECT DISTINCT ON (g) x, g AS __k1 FROM t ORDER BY g, x) AS __q (__v, __k1)), make_array())",
            ),
            (
                "SELECT ARRAY(SELECT a FROM t UNION ALL SELECT b FROM u ORDER BY 1 DESC)",
                "SELECT coalesce((SELECT array_agg(__v ORDER BY __v DESC) \
                    FROM (SELECT a FROM t UNION ALL SELECT b FROM u ORDER BY 1 DESC) AS __q (__v)), make_array())",
            ),
            (
                "SELECT ARRAY(VALUES (1), (2) ORDER BY column1 DESC)",
                "SELECT coalesce((SELECT array_agg(__v ORDER BY __v DESC) FROM (VALUES (1), (2) ORDER BY column1 DESC) AS __q (__v)), make_array())",
            ),
            (
                "SELECT ARRAY(SELECT * FROM t ORDER BY 1 DESC)",
                "SELECT coalesce((SELECT array_agg(__v ORDER BY __v DESC) FROM (SELECT * FROM t ORDER BY 1 DESC) AS __q (__v)), make_array())",
            ),
            (
                "SELECT ARRAY(SELECT * FROM t g ORDER BY g)",
                "SELECT coalesce((SELECT array_agg(__v ORDER BY __v) FROM (SELECT * FROM t g ORDER BY g) AS __q (__v)), make_array())",
            ),
        ]);
    }

    #[test]
    fn refusals_carry_the_sqlstate_postgres_gives() {
        let rows = [
            ("SELECT ARRAY(SELECT a, b FROM t)", "42601", "subquery must return only one column"),
            ("SELECT ARRAY(SELECT a, b FROM t UNION SELECT c, d FROM u)", "42601", "subquery must return only one column"),
            ("SELECT ARRAY(SELECT x FROM t ORDER BY 2)", "42P10", "ORDER BY position 2 is not in select list"),
            ("SELECT ARRAY(SELECT x FROM t UNION SELECT y FROM u ORDER BY 2)", "42P10", "ORDER BY position 2 is not in select list"),
            (
                "SELECT ARRAY(SELECT DISTINCT x FROM t ORDER BY y)",
                "42P10",
                "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
            ),
            (
                "SELECT ARRAY(SELECT DISTINCT x FROM t ORDER BY y LIMIT 1)",
                "42P10",
                "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
            ),
            ("SELECT ARRAY(SELECT x FROM t UNION SELECT y FROM u ORDER BY id)", "42703", "column \"id\" does not exist"),
            ("SELECT ARRAY(SELECT x FROM t UNION SELECT y FROM u ORDER BY x + 1)", "0A000", "invalid UNION/INTERSECT/EXCEPT ORDER BY clause"),
            ("SELECT ARRAY(SELECT * FROM t ORDER BY id + 1)", "0A000", "name the column in the select list"),
        ];
        for (sql, code, words) in rows {
            let (got, message) = refused(sql);
            assert_eq!(got, code, "{sql}");
            assert!(message.contains(words), "{sql}: {message}");
        }
    }

    #[test]
    fn a_statement_without_the_form_is_left_alone() {
        for sql in ["SELECT ARRAY[1, 2], arrays(1) FROM t", "SELECT x FROM t WHERE x IN (SELECT y FROM u)"] {
            let mut stmts = crate::parsed::generic(sql).expect("the input parses");
            let before = crate::text::sql(&stmts[0]);
            assert!(!rewrite(&mut stmts[0], &agg).expect("no refusal"), "{sql}");
            assert_eq!(crate::text::sql(&stmts[0]), before, "{sql}");
        }
    }
}
