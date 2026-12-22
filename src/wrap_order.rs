//! A statement that is one query wrapped whole, `SELECT * FROM (q) AS s` or `SELECT * FROM (q) AT (…) AS s` with
//! nothing else around it, answers in q's order, as Postgres gives it.
//!
//! DataFusion drops a derived table's ORDER BY when it has no LIMIT (`sql_parser.enable_subquery_sort_elimination`), and
//! a sort that nothing above asks for is planned away, so such a statement came back in whatever order the rows came. The
//! doors wrap a statement this way to read it at a version (`db.at(…)`, `--at`, the console's), and a view that is one
//! query with an ORDER BY is read this way when it is named alone. So when the outer query is that bare `SELECT *`, its
//! order is q's: q's ORDER BY is said again outside, over q's columns. A key q selects is named by its column (its alias,
//! or a column's own name); a position stays a position; any other key (`ORDER BY t.x` with x not selected, `lower(n)`) is
//! selected too, under a name of its own, and left out of what the statement answers (`* EXCLUDE (…)`). q keeps its own
//! ORDER BY, so a LIMIT in it takes the same rows. Left as it is when that can't be said outside: a key in a DISTINCT or a
//! set operation (UNION …) that isn't one of its columns, a key that names one of q's own aliases inside an expression, an
//! ORDER BY with WITH FILL or INTERPOLATE, a derived table that renames its columns.

use datafusion::sql::sqlparser::ast;

/// The name a key q doesn't select is selected under, numbered.
const HIDDEN: &str = "__pondra_order";

/// The front's tree pass of this module (`front::Trees`): after the expander (a view named alone is its query by then),
/// before `past_names.queries` names a subquery read at a moment by its text, which then holds the hidden keys.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "wrap_order.outside", order: 85, looks: &[], run: tree } }

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [ast::Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, anyhow::Result<bool>> {
    Box::pin(async move {
        // (cheap: a statement with no ORDER BY in it has nothing to say again)
        if !crate::text::mentions(facts.sql, "order") && !facts.expands() {
            return Ok(false);
        }
        let mut changed = false;
        for s in stmts.iter_mut() {
            if let ast::Statement::Query(q) = s {
                changed |= outside(q);
            }
        }
        Ok(changed)
    })
}

/// `q` as the module says, if it is that bare `SELECT *` over one query with an ORDER BY: true when it was rewritten.
pub(crate) fn outside(outer: &mut ast::Query) -> bool {
    let plain = outer.with.is_none() && outer.order_by.is_none() && outer.limit_clause.is_none() && outer.fetch.is_none() && outer.locks.is_empty()
        && outer.for_clause.is_none() && outer.settings.is_none() && outer.format_clause.is_none() && outer.pipe_operators.is_empty();
    if !plain {
        return false;
    }
    let ast::SetExpr::Select(select) = outer.body.as_mut() else { return false };
    if !bare(select) {
        return false;
    }
    let [ast::TableWithJoins { relation, joins }] = select.from.as_mut_slice() else { return false };
    if !joins.is_empty() {
        return false;
    }
    let (alias, inner) = match relation {
        ast::TableFactor::Derived { lateral: false, subquery, alias: Some(alias), sample: None } => (alias.clone(), subquery.as_mut()),
        ast::TableFactor::Table { name, args: Some(args), alias: Some(alias), .. } if crate::text::object(name) == "pondra_at" => match args.args.first_mut() {
            Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr::Subquery(q)))) => (alias.clone(), q.as_mut()),
            _ => return false,
        },
        _ => return false,
    };
    if !alias.columns.is_empty() {
        return false; // (its columns renamed: q's names aren't the statement's)
    }
    let Some((keys, hidden)) = keys(inner, Some(&alias.name), false) else { return false };
    if !hidden.is_empty() {
        let [ast::SelectItem::Wildcard(w)] = select.projection.as_mut_slice() else { return false };
        w.opt_exclude = hide(inner, hidden);
    }
    outer.order_by = Some(ast::OrderBy { kind: keys, interpolate: None });
    true
}

/// A `SELECT *` (no EXCLUDE, REPLACE …) with no filter, grouping, DISTINCT or anything else beside its one FROM.
fn bare(s: &ast::Select) -> bool {
    let all = matches!(s.projection.as_slice(), [ast::SelectItem::Wildcard(w)] if w.opt_ilike.is_none() && w.opt_exclude.is_none()
        && w.opt_except.is_none() && w.opt_replace.is_none() && w.opt_rename.is_none() && w.opt_alias.is_none());
    let grouped = !matches!(&s.group_by, ast::GroupByExpr::Expressions(e, m) if e.is_empty() && m.is_empty());
    all && !grouped && s.distinct.is_none() && s.top.is_none() && s.select_modifiers.is_none() && s.exclude.is_none() && s.into.is_none()
        && s.lateral_views.is_empty() && s.prewhere.is_none() && s.selection.is_none() && s.connect_by.is_empty() && s.cluster_by.is_empty()
        && s.distribute_by.is_empty() && s.sort_by.is_empty() && s.having.is_none() && s.named_window.is_empty() && s.qualify.is_none()
        && s.value_table_mode.is_none()
}

/// A key without the parentheses around it: `ORDER BY (x)` is `ORDER BY x`.
pub(crate) fn bare_key(mut e: &ast::Expr) -> &ast::Expr {
    while let ast::Expr::Nested(x) = e {
        e = x;
    }
    e
}

/// `hidden` (`keys`) selected by q too, each under its name: what a `*` over q leaves out.
pub(crate) fn hide(q: &mut ast::Query, hidden: Vec<(String, ast::Expr)>) -> Option<ast::ExcludeSelectItem> {
    let ast::SetExpr::Select(s) = q.body.as_mut() else { return None };
    let names = hidden.iter().map(|(name, _)| ast::ObjectName::from(vec![ast::Ident::new(name)])).collect();
    s.projection.extend(hidden.into_iter().map(|(name, expr)| ast::SelectItem::ExprWithAlias { expr, alias: ast::Ident::new(name) }));
    Some(ast::ExcludeSelectItem::Multiple(names))
}

/// q's ORDER BY said over its columns (each key qualified by the derived table's `alias`, if it has one), and the keys to
/// select under a name of their own. None: it has none, or one can't be said outside (the module's doc). `list_reads_aliases`:
/// an item of q's list may still read the alias of one before it (`friendly.rewrite` is yet to come), so a key may too.
pub(crate) fn keys(q: &ast::Query, alias: Option<&ast::Ident>, list_reads_aliases: bool) -> Option<(ast::OrderByKind, Vec<(String, ast::Expr)>)> {
    let order = q.order_by.as_ref()?;
    if order.interpolate.is_some() {
        return None;
    }
    let items = match &order.kind {
        ast::OrderByKind::All(options) => return Some((ast::OrderByKind::All(options.clone()), vec![])), // (every column, in order: the same outside)
        ast::OrderByKind::Expressions(items) => items,
    };
    if items.is_empty() || items.iter().any(|i| i.with_fill.is_some()) {
        return None;
    }
    // (the columns q's own SELECT names for sure: an alias, or a column's own name; a set operation's or a parenthesized
    // query's, none: only a position is said for them)
    let select = match q.body.as_ref() {
        ast::SetExpr::Select(s) => Some(s.as_ref()),
        _ => None,
    };
    let named: Vec<(ast::Ident, Option<&ast::Expr>)> = select.map_or(vec![], |s| s.projection.iter().filter_map(|p| match p {
        ast::SelectItem::ExprWithAlias { expr, alias } => Some((alias.clone(), Some(expr))),
        ast::SelectItem::UnnamedExpr(e @ ast::Expr::Identifier(i)) => Some((i.clone(), Some(e))),
        ast::SelectItem::UnnamedExpr(e @ ast::Expr::CompoundIdentifier(parts)) => parts.last().map(|i| (i.clone(), Some(e))),
        _ => None,
    }).collect());
    let aliases: Vec<&ast::Ident> = select.map_or(vec![], |s| s.projection.iter().filter_map(|p| match p {
        ast::SelectItem::ExprWithAlias { alias, .. } => Some(alias),
        _ => None,
    }).collect());
    // (a hidden key may be selected only beside the rows as q makes them: no DISTINCT, no set operation, no GROUP BY ALL,
    // which would group by it)
    let can_hide = select.is_some_and(|s| s.distinct.is_none() && !matches!(s.group_by, ast::GroupByExpr::All(_)));
    let same = |a: &ast::Ident, b: &ast::Ident| crate::text::ident(a) == crate::text::ident(b);
    let column = |name: &ast::Ident| match alias {
        Some(alias) => ast::Expr::CompoundIdentifier(vec![alias.clone(), name.clone()]),
        None => ast::Expr::Identifier(name.clone()),
    };
    let (mut said, mut hidden) = (vec![], vec![]);
    for item in items {
        let expr = match bare_key(&item.expr) {
            // (a position: the same column outside, since the hidden keys come after q's own)
            e @ ast::Expr::Value(v) if matches!(v.value, ast::Value::Number(..)) => e.clone(),
            // (DuckDB's `#2`, which `friendly.rewrite` makes one)
            e if crate::friendly::position(e).is_some() => crate::friendly::number(crate::friendly::position(e)?),
            ast::Expr::Identifier(i) if named.iter().any(|(n, _)| same(n, i)) => column(i),
            // (DuckDB's `ORDER BY ALL`, as GenericDialect reads it: a word, which a pass of its own may take; left as it is)
            ast::Expr::Identifier(i) if i.quote_style.is_none() && i.value.eq_ignore_ascii_case("all") => return None,
            e => match named.iter().find(|(_, x)| *x == Some(e)) {
                Some((n, _)) => column(n),
                None => {
                    let shadows = |e: &ast::Expr| {
                        let mut found = false;
                        let _ = crate::walk::visit_expressions(e, |x: &ast::Expr| {
                            if let ast::Expr::Identifier(i) = x {
                                found |= aliases.iter().any(|a| same(a, i));
                            }
                            std::ops::ControlFlow::<()>::Continue(())
                        });
                        found
                    };
                    if !can_hide || !list_reads_aliases && shadows(e) {
                        return None;
                    }
                    let name = format!("{HIDDEN}_{}", hidden.len());
                    hidden.push((name.clone(), e.clone()));
                    column(&ast::Ident::new(name))
                }
            },
        };
        said.push(ast::OrderByExpr { expr, options: item.options.clone(), with_fill: None });
    }
    Some((ast::OrderByKind::Expressions(said), hidden))
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser};

    /// `sql` as the pass leaves it: Some(rewritten), or None when it is left as it is.
    fn said(sql: &str) -> Option<String> {
        let ast::Statement::Query(mut q) = Parser::parse_sql(&GenericDialect {}, sql).unwrap().remove(0) else { panic!("{sql}") };
        super::outside(&mut q).then(|| q.to_string())
    }

    #[test]
    fn a_query_wrapped_whole_keeps_its_order_outside() {
        // (a key q selects: by its column; a position stays one; DESC and NULLS kept)
        assert_eq!(said("SELECT * FROM (SELECT id, v AS w FROM a ORDER BY id DESC, w NULLS FIRST, 2) AS q").as_deref(),
            Some("SELECT * FROM (SELECT id, v AS w FROM a ORDER BY id DESC, w NULLS FIRST, 2) AS q ORDER BY q.id DESC, q.w NULLS FIRST, 2"));
        // (a table-qualified key q selects; an expression q selects under an alias)
        assert_eq!(said("SELECT * FROM (SELECT a.id, b.w + 1 AS s FROM a JOIN b ON a.id = b.id ORDER BY a.id, b.w + 1) AS q").as_deref(),
            Some("SELECT * FROM (SELECT a.id, b.w + 1 AS s FROM a JOIN b ON a.id = b.id ORDER BY a.id, b.w + 1) AS q ORDER BY q.id, q.s"));
        // (a key q doesn't select: selected under a name of its own, and left out of the answer)
        assert_eq!(said("SELECT * FROM (SELECT id FROM a ORDER BY a.v DESC, lower(n)) AS q").as_deref(),
            Some("SELECT * EXCLUDE (__pondra_order_0, __pondra_order_1) FROM (SELECT id, a.v AS __pondra_order_0, lower(n) AS __pondra_order_1 FROM a ORDER BY a.v DESC, lower(n)) AS q ORDER BY q.__pondra_order_0 DESC, q.__pondra_order_1"));
        // (a LIMIT stays in q, with its ORDER BY: the same rows, in its order)
        assert_eq!(said("SELECT * FROM (SELECT id FROM a ORDER BY id DESC LIMIT 2) AS q").as_deref(),
            Some("SELECT * FROM (SELECT id FROM a ORDER BY id DESC LIMIT 2) AS q ORDER BY q.id DESC"));
        // (read at a moment, as `past_names` writes it before naming it)
        assert_eq!(said("SELECT * FROM pondra_at((SELECT id FROM a ORDER BY id DESC), version => 3) AS q").as_deref(),
            Some("SELECT * FROM pondra_at((SELECT id FROM a ORDER BY id DESC), version => 3) AS q ORDER BY q.id DESC"));
        // (a set operation's position)
        assert_eq!(said("SELECT * FROM (SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY 1 DESC) AS q").as_deref(),
            Some("SELECT * FROM (SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY 1 DESC) AS q ORDER BY 1 DESC"));
    }

    #[test]
    fn anything_else_is_left_as_it_is() {
        for sql in [
            "SELECT * FROM (SELECT id FROM a) AS q",                                             // (no ORDER BY)
            "SELECT * FROM (SELECT id FROM a ORDER BY id) AS q WHERE id > 1",                    // (a filter outside)
            "SELECT * FROM (SELECT id FROM a ORDER BY id) AS q ORDER BY id DESC",                 // (its own order)
            "SELECT * FROM (SELECT id FROM a ORDER BY id) AS q LIMIT 3",                          // (its own limit)
            "SELECT id FROM (SELECT id FROM a ORDER BY id) AS q",                                 // (not `*`)
            "SELECT DISTINCT * FROM (SELECT id FROM a ORDER BY id) AS q",                         // (DISTINCT outside)
            "SELECT * FROM (SELECT id FROM a ORDER BY id) AS q JOIN b ON q.id = b.id",            // (a join)
            "SELECT * FROM (SELECT id FROM a ORDER BY id) AS q, b",                               // (another FROM item)
            "SELECT * FROM (SELECT id FROM a ORDER BY id) AS q (x)",                              // (its columns renamed)
            "SELECT * FROM (SELECT DISTINCT id FROM a ORDER BY id + 1) AS q",                     // (a hidden key beside DISTINCT)
            "SELECT * FROM (SELECT id FROM a UNION SELECT id FROM b ORDER BY id + 1) AS q",       // (and beside a UNION)
            "SELECT * FROM (SELECT v AS w FROM a ORDER BY w + 1) AS q",                           // (q's alias inside a key)
            "WITH c AS (SELECT 1 AS id) SELECT * FROM (SELECT id FROM c ORDER BY id) AS q",       // (a WITH outside)
            "SELECT * FROM LATERAL (SELECT id FROM a ORDER BY id) AS q",                          // (LATERAL)
            "SELECT * FROM (SELECT id, v FROM a ORDER BY ALL DESC) AS q",                         // (ORDER BY ALL, a word to GenericDialect)
        ] {
            assert_eq!(said(sql), None, "{sql}");
        }
    }
}
