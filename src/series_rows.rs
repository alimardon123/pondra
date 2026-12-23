//! `generate_series` in a SELECT list makes rows, as Postgres has it: `SELECT generate_series(1, 3)` is three rows. DuckDB
//! answers one row holding a list, and DataFusion's call is that list too, so here each call Postgres makes rows of is
//! written `unnest(generate_series(…))`, which DataFusion answers as rows (`unnest` in a list makes them already).
//! Only a call on the way down from an item counts: the item itself, an operand of an operator, a cast, a test for NULL, or an
//! argument of one of Postgres's functions of numbers, texts and dates. Anywhere else the call keeps the list (inside any other
//! function, an aggregate's or a window's argument, a subscript, `ARRAY[…]`, CASE), as Postgres refuses it there and DuckDB
//! answers the list. A subquery's own items follow the same rule in their own SELECT. An ORDER BY or DISTINCT ON key that is such
//! a call is the item it is written as; one that is no item is refused, as its rows would be a list.
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, DataType, Distinct, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, OrderByKind, Query,
    Select, SelectItem, SetExpr, Statement, Value, VisitorMut,
};
use std::ops::ControlFlow;

/// Postgres's functions of numbers, texts and dates: a call under one of them makes rows where its argument does. Sorted, for
/// `binary_search`.
const VALUES_IN: [&str; 87] = [
    "abs", "acos", "ascii", "asin", "atan", "atan2", "bit_length", "btrim", "cbrt", "ceil", "ceiling", "char_length", "character_length",
    "chr", "concat", "concat_ws", "cos", "cot", "date_bin", "date_part", "date_trunc", "degrees", "div", "encode", "exp", "factorial",
    "floor", "format", "gcd", "greatest", "initcap", "json_build_array", "json_build_object", "jsonb_build_array", "jsonb_build_object",
    "lcm", "least", "left", "length", "ln", "log", "lower", "lpad", "ltrim", "make_date", "make_interval", "make_time",
    "make_timestamp", "make_timestamptz", "md5", "mod", "nullif", "octet_length", "pow", "power", "quote_ident", "quote_literal",
    "quote_nullable", "radians", "repeat", "replace", "reverse", "right", "round", "rpad", "rtrim", "scale", "sign", "sin",
    "split_part", "sqrt", "starts_with", "strpos", "substr", "substring", "tan", "to_char", "to_date", "to_hex", "to_json",
    "to_jsonb", "to_number", "to_timestamp", "translate", "trunc", "upper", "width_bucket",
];

/// The ones of them that DuckDB gives a list in the first place, where Postgres has no function of a number there: the call itself
/// is that list (`length(generate_series(1, 3))` is 3).
const LISTS_TOO: [&str; 4] = ["char_length", "character_length", "length", "repeat"];

/// Writes each `generate_series` in `s` that makes rows as `unnest(generate_series(…))`, and each ORDER BY or DISTINCT ON key
/// that is a call of a SELECT list as that item's place or name. Whether one was. A statement with none is walked and not changed.
pub(crate) fn rewrite(s: &mut Statement) -> anyhow::Result<bool> {
    let mut rows = Rows(false);
    match crate::walk::visit_mut(s, &mut rows) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(rows.0),
    }
}

struct Rows(bool);

impl VisitorMut for Rows {
    type Break = anyhow::Error;

    // (a query's keys are read before its items are written, so each is still the call its item was)
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        match sorted_keys(q) {
            Ok(()) => ControlFlow::Continue(()),
            Err(e) => ControlFlow::Break(e),
        }
    }

    // (each SELECT's items only: a subquery in an item is a SELECT of its own, and the walk comes to it)
    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<anyhow::Error> {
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

/// Whether `f` is a call of a function of `VALUES_IN`, a plain one (no OVER, no FILTER).
fn values_in(f: &Function) -> bool {
    let name = crate::text::object(&f.name);
    f.over.is_none() && f.filter.is_none() && VALUES_IN.binary_search(&name.as_str()).is_ok()
}

/// Whether `f`'s first argument is a `generate_series` that `f` takes as a list (`LISTS_TOO`).
fn list_first(f: &Function, args: &[FunctionArg]) -> bool {
    let direct = matches!(args.first(), Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) if is_series(e));
    direct && LISTS_TOO.contains(&crate::text::object(&f.name).as_str())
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
        Expr::Ceil { expr, .. } | Expr::Floor { expr, .. } | Expr::Trim { expr, .. } => rows(expr),
        Expr::Substring { expr, substring_from, substring_for, .. } => {
            [Some(expr), substring_from.as_mut(), substring_for.as_mut()].into_iter().flatten().fold(false, |any, x| rows(x) | any)
        }
        Expr::Function(f) if values_in(f) => {
            let FunctionArguments::List(list) = &f.args else { return false };
            let kept = usize::from(list_first(f, &list.args));
            let FunctionArguments::List(list) = &mut f.args else { return false };
            list.args.iter_mut().skip(kept).fold(false, |any, a| match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => rows(x) | any,
                _ => any,
            })
        }
        _ => false,
    }
}

/// `q`'s ORDER BY and DISTINCT ON keys, of its SELECT's calls that make rows, each written as the item it is: its place, or its
/// name where the list has a `*` (a place would count the `*`'s columns wrongly). A DISTINCT ON key is written by name, as the
/// list gives it.
fn sorted_keys(q: &mut Query) -> anyhow::Result<()> {
    let SetExpr::Select(select) = &mut *q.body else { return Ok(()) };
    let wild = select.projection.iter().any(|item| matches!(item, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)));
    // (each call that makes rows, with its place in the list and its name, if it has one)
    let items: Vec<(Expr, usize, Option<Ident>)> = select
        .projection
        .iter()
        .enumerate()
        .filter_map(|(place, item)| {
            let (e, name) = match item {
                SelectItem::UnnamedExpr(e) => (e, is_series(e).then(|| Ident::new("generate_series"))),
                SelectItem::ExprWithAlias { expr, alias } if !alias.value.starts_with(crate::lateral::LIST) => (expr, Some(alias.clone())),
                _ => return None,
            };
            let mut probe = e.clone();
            rows(&mut probe).then(|| (e.clone(), place, name))
        })
        .collect();
    if let Some(order) = q.order_by.as_mut() {
        if let OrderByKind::Expressions(keys) = &mut order.kind {
            for key in keys.iter_mut() {
                same_item(&mut key.expr, &items, wild, false)?;
            }
        }
    }
    if let Some(Distinct::On(keys)) = select.distinct.as_mut() {
        for key in keys.iter_mut() {
            same_item(key, &items, wild, true)?;
        }
    }
    Ok(())
}

/// `key`, an ORDER BY key (or a DISTINCT ON key, `on`), written as the item of `items` it is, where it makes rows. A key that is
/// no item is refused: its rows would be a list here.
fn same_item(key: &mut Expr, items: &[(Expr, usize, Option<Ident>)], wild: bool, on: bool) -> anyhow::Result<()> {
    let mut probe = key.clone();
    if !rows(&mut probe) {
        return Ok(());
    }
    let refuse = |message: &str| anyhow::Error::from(crate::codes::refused("0A000", message.to_string()));
    let Some((_, place, name)) = items.iter().find(|(call, ..)| *call == *key) else {
        return Err(refuse(
            "a set-returning call in ORDER BY or DISTINCT ON must be a call of the SELECT list: write it in the list, and sort by it",
        ));
    };
    *key = match (on, wild, name) {
        (false, false, _) => Expr::value(Value::Number((place + 1).to_string(), false)),
        (_, _, Some(name)) => Expr::Identifier(name.clone()),
        _ => return Err(refuse("a call of the SELECT list with no name can't be a key here: name it with AS")),
    };
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `sql` with its generate_series calls written as the pass writes them, or None where it writes none.
    fn written(sql: &str) -> Option<String> {
        let mut stmts = crate::parsed::generic(sql).expect("parses");
        rewrite(&mut stmts[0]).expect("a statement the pass takes").then(|| crate::text::sql(&stmts[0]))
    }

    /// The refusal the pass gives `sql`, as its message.
    fn refusal(sql: &str) -> String {
        let mut stmts = crate::parsed::generic(sql).expect("parses");
        rewrite(&mut stmts[0]).expect_err(sql).to_string()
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
            ("SELECT concat('a', generate_series(1, 3))", "SELECT concat('a', unnest(generate_series(1, 3)))"),
            ("SELECT format('a%s', generate_series(1, 3))", "SELECT format('a%s', unnest(generate_series(1, 3)))"),
            ("SELECT length(generate_series(1, 3)::text)", "SELECT length(unnest(generate_series(1, 3))::TEXT)"),
            ("SELECT repeat('a', generate_series(1, 3))", "SELECT repeat('a', unnest(generate_series(1, 3)))"),
            ("SELECT floor(generate_series(1, 3))", "SELECT FLOOR(unnest(generate_series(1, 3)))"),
        ] {
            assert_eq!(written(sql).as_deref(), Some(want), "{sql}");
        }
    }

    #[test]
    fn an_order_by_key_that_is_an_item_is_its_place_or_name() {
        assert_eq!(
            written("SELECT generate_series(1, 3) ORDER BY generate_series(1, 3) DESC").as_deref(),
            Some("SELECT unnest(generate_series(1, 3)) AS generate_series ORDER BY 1 DESC"),
        );
        assert_eq!(
            written("SELECT 'x', generate_series(1, 2) AS g ORDER BY generate_series(1, 2)").as_deref(),
            Some("SELECT 'x', unnest(generate_series(1, 2)) AS g ORDER BY 2"),
        );
        assert_eq!(
            written("SELECT *, generate_series(1, 2) AS g FROM t ORDER BY generate_series(1, 2)").as_deref(),
            Some("SELECT *, unnest(generate_series(1, 2)) AS g FROM t ORDER BY g"),
        );
        assert!(refusal("SELECT generate_series(1, 2) ORDER BY generate_series(1, 3)").contains("SELECT list"));
    }

    #[test]
    fn a_call_elsewhere_keeps_its_list() {
        for sql in [
            "VALUES (generate_series(1, 2))",
            "SELECT len(generate_series(1, 3))",
            "SELECT length(generate_series(1, 3))",
            "SELECT cardinality(generate_series(1, 3))",
            "SELECT array_length(generate_series(1, 3), 1)",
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
        assert_eq!(
            written("SELECT generate_series FROM (SELECT generate_series(1, 2)) s").as_deref(),
            Some("SELECT generate_series FROM (SELECT unnest(generate_series(1, 2)) AS generate_series) s"),
        );
    }

    #[test]
    fn the_names_of_the_closed_list_are_sorted() {
        assert!(VALUES_IN.windows(2).all(|w| w[0] < w[1]));
    }
}
