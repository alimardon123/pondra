//! `generate_series` in a SELECT list makes rows, as Postgres has it: `SELECT generate_series(1, 3)` is three rows. DuckDB
//! answers one row holding a list, and DataFusion's call is that list too, so here each call Postgres makes rows of is
//! written `unnest(generate_series(…))`, which DataFusion answers as rows (`unnest` in a list makes them already).
//! Only a call on the way down from an item counts: the item itself, or an operand of an operator, a cast, a test for NULL,
//! or an argument of a function that takes numbers, texts or dates. Anywhere else the call keeps the list (inside any other
//! function, an aggregate's or a window's argument, a subscript, `ARRAY[…]`, CASE), as Postgres refuses it there and DuckDB
//! answers the list. A subquery's own items follow the same rule in their own SELECT.
use datafusion::sql::sqlparser::ast::{BinaryOperator, DataType, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, Select, SelectItem, Statement, Value, VisitorMut};
use std::ops::ControlFlow;

/// The functions that take numbers, texts or dates: a call under one of them makes rows where its argument does. Sorted, for
/// `binary_search`.
const VALUES_IN: [&str; 26] = [
    "abs", "ceil", "chr", "date_part", "date_trunc", "floor", "greatest", "least", "left", "length", "lower", "lpad", "make_date",
    "make_interval", "md5", "mod", "power", "repeat", "right", "round", "rpad", "sqrt", "substr", "substring", "to_char", "upper",
];

/// Writes each `generate_series` in `s`'s SELECT lists that Postgres makes rows of as `unnest(generate_series(…))`. Whether
/// one was. A statement with none is walked and not changed.
pub(crate) fn rewrite(s: &mut Statement) -> bool {
    let mut rows = Rows(false);
    let _ = crate::walk::visit_mut(s, &mut rows);
    rows.0
}

struct Rows(bool);

impl VisitorMut for Rows {
    type Break = ();

    // (each SELECT's items only: a subquery in an item is a SELECT of its own, and the walk comes to it)
    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        for item in select.projection.iter_mut() {
            if matches!(item, SelectItem::ExprWithAlias { alias, .. } if alias.value.starts_with(crate::lateral::LIST)) {
                continue;
            }
            let bare = matches!(item, SelectItem::UnnamedExpr(e) if is_series(e));
            let (SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) = item else { continue };
            if !rows(e) {
                continue;
            }
            self.0 = true;
            // (an item that is the call has no name of its own: it is named as the call, `generate_series`, as Postgres names it)
            if bare {
                let expr = std::mem::replace(e, Expr::value(Value::Null));
                *item = SelectItem::ExprWithAlias { expr, alias: Ident::new("generate_series") };
            }
        }
        ControlFlow::Continue(())
    }
}

/// Whether `e` is a call of `generate_series` that makes rows: `is_series`.
fn is_series(e: &Expr) -> bool { matches!(e, Expr::Function(f) if series(f)) }

/// Whether `f` is `generate_series` (or `pg_catalog.generate_series`) with two or three arguments, and nothing else: no FILTER,
/// OVER, lambda, DISTINCT or ORDER BY inside it.
fn series(f: &Function) -> bool {
    let FunctionArguments::List(list) = &f.args else { return false };
    let plain = f.over.is_none() && f.filter.is_none() && f.null_treatment.is_none() && f.within_group.is_empty();
    let args_plain = list.duplicate_treatment.is_none() && list.clauses.is_empty();
    matches!(crate::text::object(&f.name).as_str(), "generate_series" | "pg_catalog.generate_series")
        && plain
        && args_plain
        && matches!(list.args.len(), 2 | 3)
        && list.args.iter().all(|a| matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) if !matches!(e, Expr::Lambda(_))))
}

/// Whether `e` is a call `f` named by a function of `VALUES_IN`, a plain one (no OVER, no FILTER).
fn values_in(f: &Function) -> bool {
    let name = crate::text::object(&f.name);
    f.over.is_none() && f.filter.is_none() && VALUES_IN.binary_search(&name.as_str()).is_ok()
}

/// Whether a cast's type is a list, which `generate_series` answers as a list too.
fn list_type(t: &DataType, array: bool) -> bool { array || matches!(t, DataType::Array(_)) }

/// Whether an operator reads a list as a whole: containment and overlap, which Postgres has for arrays only.
fn list_operator(op: &BinaryOperator) -> bool { matches!(op, BinaryOperator::AtArrow | BinaryOperator::ArrowAt | BinaryOperator::PGOverlap) }

/// Whether `e` is an `ARRAY[…]` or a list literal, which makes the operator on its other side a list one.
fn list_literal(e: &Expr) -> bool { matches!(e, Expr::Array(_)) }

/// Writes `e`'s `generate_series` calls that make rows (`unnest`), where `e` is one or holds one on the way down; whether any
/// was. Only what is listed is looked into: a function, a subscript, a CASE or a subquery is left whole.
fn rows(e: &mut Expr) -> bool {
    if let Expr::Function(f) = e {
        if series(f) {
            let call = std::mem::replace(e, Expr::value(Value::Null));
            *e = crate::text::function("unnest", vec![call]);
            return true;
        }
    }
    match e {
        Expr::Nested(x) | Expr::IsNull(x) | Expr::IsNotNull(x) | Expr::UnaryOp { expr: x, .. } | Expr::Extract { expr: x, .. } => rows(x),
        Expr::Cast { expr, data_type, array, .. } if !list_type(data_type, *array) => rows(expr),
        Expr::AtTimeZone { timestamp, .. } => rows(timestamp),
        Expr::BinaryOp { left, op, right } => {
            if list_operator(op) || list_literal(left) || list_literal(right) {
                return false;
            }
            // (both sides, so each call in them is written: `|`, not `||`)
            rows(left) | rows(right)
        }
        Expr::Between { expr, low, high, .. } => rows(expr) | rows(low) | rows(high),
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => rows(expr) | rows(pattern),
        Expr::Function(f) if values_in(f) => match &mut f.args {
            FunctionArguments::List(list) => list.args.iter_mut().fold(false, |any, a| match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => rows(x) | any,
                _ => any,
            }),
            _ => false,
        },
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `sql` with its generate_series calls written as the pass writes them, or None where it writes none.
    fn written(sql: &str) -> Option<String> {
        let mut stmts = crate::parsed::generic(sql).expect("parses");
        rewrite(&mut stmts[0]).then(|| crate::text::sql(&stmts[0]))
    }

    #[test]
    fn a_call_that_makes_rows_is_written_as_unnest() {
        for (sql, want) in [
            ("SELECT generate_series(1, 3)", "SELECT unnest(generate_series(1, 3)) AS generate_series"),
            ("SELECT generate_series(1, 3) AS g, 'x'", "SELECT unnest(generate_series(1, 3)) AS g, 'x'"),
            ("SELECT generate_series(1, 3) * 2", "SELECT unnest(generate_series(1, 3)) * 2"),
            ("SELECT 'n' || generate_series(1, 3)", "SELECT 'n' || unnest(generate_series(1, 3))"),
            ("SELECT pg_catalog.generate_series(1, 3)", "SELECT unnest(pg_catalog.generate_series(1, 3)) AS generate_series"),
            ("SELECT (generate_series(1, 2)), generate_series(1, 2) IS NULL FROM t", "SELECT (unnest(generate_series(1, 2))), unnest(generate_series(1, 2)) IS NULL FROM t"),
            ("SELECT abs(generate_series(-2, 0)), upper(generate_series(1, 2) || 'x') FROM t", "SELECT abs(unnest(generate_series(-2, 0))), upper(unnest(generate_series(1, 2)) || 'x') FROM t"),
            ("SELECT max(a) + generate_series(1, 2) FROM t", "SELECT max(a) + unnest(generate_series(1, 2)) FROM t"),
            ("SELECT count(*) FROM (SELECT generate_series(1, 1000)) s", "SELECT count(*) FROM (SELECT unnest(generate_series(1, 1000)) AS generate_series) s"),
            ("SELECT u IN (SELECT generate_series(1, 3)) FROM t", "SELECT u IN (SELECT unnest(generate_series(1, 3)) AS generate_series) FROM t"),
            ("SELECT ARRAY(SELECT generate_series(1, 3))", "SELECT ARRAY(SELECT unnest(generate_series(1, 3)) AS generate_series)"),
        ] {
            assert_eq!(written(sql).as_deref(), Some(want), "{sql}");
        }
    }

    #[test]
    fn a_call_elsewhere_keeps_its_list() {
        for sql in [
            "VALUES (generate_series(1, 2))",
            "SELECT len(generate_series(1, 3))",
            "SELECT list_transform(generate_series(1, 3), x -> x * 2)",
            "SELECT generate_series(1, 3)[2]",
            "SELECT generate_series(1, 3) @> ARRAY[1]",
            "SELECT generate_series(1, 3) = ARRAY[1, 2]",
            "SELECT generate_series(1, 3) FILTER (WHERE true) FROM t",
            "SELECT sum(generate_series(1, 3)) FROM t",
            "SELECT CASE WHEN true THEN generate_series(1, 3) END",
            "SELECT COALESCE(generate_series(1, 3), 1)",
            "SELECT ARRAY[generate_series(1, 3)]",
            "SELECT range(1, 4)",
            "SELECT generate_series(1)",
            "SELECT unnest(generate_series(1, 3))",
            "SELECT unnest(__list1) AS x FROM (SELECT generate_series(1, 3) || generate_series(5, 6) AS __list1) AS __l",
        ] {
            assert_eq!(written(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_name_is_kept_for_a_call_of_another_shape() {
        assert_eq!(written("SELECT generate_series(1, 2) AS g FROM t").as_deref(), Some("SELECT unnest(generate_series(1, 2)) AS g FROM t"));
        assert_eq!(written("SELECT generate_series FROM (SELECT generate_series(1, 2)) s").as_deref(), Some("SELECT generate_series FROM (SELECT unnest(generate_series(1, 2)) AS generate_series) s"));
    }

    #[test]
    fn the_names_of_the_closed_list_are_sorted() {
        assert!(VALUES_IN.windows(2).all(|w| w[0] < w[1]));
    }
}
