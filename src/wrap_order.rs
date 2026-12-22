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

use crate::sort_names::{hide, keys};
use datafusion::sql::sqlparser::ast;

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
