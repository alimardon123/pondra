//! Row values compared as Postgres compares them. A row is `(a, b)` (two items or more), `ROW(a, b)` or `ROW(a)`. DataFusion
//! reads `(1, 2) = (1, NULL)` as false and `(NULL, 2) < (1, 3)` as true, where Postgres (whose answer is taken) gives NULL for
//! both. Each comparison is rewritten into the AND and OR of its items, `(a = c AND b = d)`, `(a < c OR (a = c AND b < d))`,
//! and the three-valued logic of those ANDs and ORs gives Postgres's NULLs.
//!
//! - **Rows inside rows** compare as values, NULLs equal, under `=` and `<>`: their items are compared by `IS [NOT] DISTINCT
//!   FROM`, as both databases have it. Under an ordering they are refused, as the ordering of a row inside a row is not one
//!   either database gives.
//! - **An `IN` list of more than 16 rows** is also tested by a set of its first items: the engine answers that `IN` with a
//!   hash set, and the NULLs come out as the ORs' do.

use crate::codes::coded;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, Expr, UnaryOperator};
use std::ops::ControlFlow;

/// The comparison a row value is under. Items of a row inside a row take the `IS [NOT] DISTINCT FROM` of their `=` or `<>`.
#[derive(Clone, Copy)]
enum Cmp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    NotDistinct,
    Distinct,
}

/// The longest `IN` list whose rows are tested by their ORs alone; a longer one is first tested by its first items.
const SET_OVER: usize = 16;

/// Rewrites each row comparison in `stmt` in place: true when one was. A refusal (a mismatch of items, an ordering of rows
/// inside rows) is an error, and the walk stops there.
pub fn rewrite(stmt: &mut ast::Statement) -> anyhow::Result<bool> {
    let mut changed = false;
    // (the walk is in post-order: an expression's operands are rewritten before it, so the new one is built from them)
    let flow = crate::walk::visit_expressions_mut(stmt, |e| match rewritten(e) {
        Ok(Some(new)) => {
            *e = new;
            changed = true;
            ControlFlow::Continue(())
        }
        Ok(None) => ControlFlow::Continue(()),
        Err(err) => ControlFlow::Break(err),
    });
    match flow {
        ControlFlow::Break(err) => Err(err),
        ControlFlow::Continue(()) => Ok(changed),
    }
}

/// The rewrite of one expression, or None when it is no row comparison (or a row against something that isn't one).
fn rewritten(e: &Expr) -> Result<Option<Expr>> {
    match e {
        Expr::BinaryOp { left, op, right } => match comparison(op) {
            Some(cmp) => rows2(left, right).map(|(l, r)| compare(cmp, &l, &r)).transpose(),
            None => Ok(None),
        },
        Expr::IsDistinctFrom(l, r) => rows2(l, r).map(|(l, r)| joined(Cmp::Distinct, &l, &r)).transpose(),
        Expr::IsNotDistinctFrom(l, r) => rows2(l, r).map(|(l, r)| joined(Cmp::NotDistinct, &l, &r)).transpose(),
        Expr::InList { expr, list, negated } => in_list(expr, list, *negated),
        Expr::Between { expr, negated, low, high } => between(expr, low, high, *negated),
        Expr::IsNull(x) => Ok(null_test(x, true)),
        Expr::IsNotNull(x) => Ok(null_test(x, false)),
        _ => Ok(None),
    }
}

fn comparison(op: &BinaryOperator) -> Option<Cmp> {
    Some(match op {
        BinaryOperator::Eq => Cmp::Eq,
        BinaryOperator::NotEq => Cmp::Ne,
        BinaryOperator::Lt => Cmp::Lt,
        BinaryOperator::LtEq => Cmp::Le,
        BinaryOperator::Gt => Cmp::Gt,
        BinaryOperator::GtEq => Cmp::Ge,
        _ => return None,
    })
}

/// Both operands' items, when both are rows at the same shape (a row against a plain value is left alone).
fn rows2<'a>(l: &'a Expr, r: &'a Expr) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
    let (a, b) = (row(l)?, row(r)?);
    (!stray(&a, &b)).then_some((a, b))
}

/// A row value's items: `(a, b)` (two or more, maybe Nested), or an unquoted `ROW(…)` with plain arguments.
fn row(e: &Expr) -> Option<Vec<&Expr>> {
    match e {
        Expr::Nested(inner) => row(inner),
        Expr::Tuple(items) if items.len() >= 2 => Some(items.iter().collect()),
        Expr::Function(f) => row_call(f),
        _ => None,
    }
}

fn row_call(f: &ast::Function) -> Option<Vec<&Expr>> {
    let [ast::ObjectNamePart::Identifier(name)] = f.name.0.as_slice() else { return None };
    let ast::FunctionArguments::List(list) = &f.args else { return None };
    let plain = name.quote_style.is_none()
        && name.value.eq_ignore_ascii_case("row")
        && !f.uses_odbc_syntax
        && matches!(f.parameters, ast::FunctionArguments::None)
        && list.duplicate_treatment.is_none()
        && list.clauses.is_empty()
        && f.filter.is_none()
        && f.null_treatment.is_none()
        && f.over.is_none()
        && f.within_group.is_empty();
    let items = list
        .args
        .iter()
        .map(|a| match a {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
            _ => None,
        })
        .collect::<Option<Vec<&Expr>>>()?;
    (plain && !items.is_empty()).then_some(items)
}

/// Whether a pair of operands at one level has a row on one side and not the other, or rows of different shapes inside: the
/// comparison is then left alone.
fn stray(l: &[&Expr], r: &[&Expr]) -> bool {
    l.iter().zip(r).any(|(a, b)| match (row(a), row(b)) {
        (Some(x), Some(y)) => stray(&x, &y),
        (None, None) => false,
        _ => true,
    })
}

fn check_len(l: &[&Expr], r: &[&Expr]) -> Result<()> {
    if l.len() == r.len() {
        Ok(())
    } else {
        Err(coded("42601", "unequal number of entries in row expressions"))
    }
}

/// `=`, `<>` and `IS [NOT] DISTINCT FROM` of two rows: the AND (or OR) of the items' comparisons. A pair of rows inside them
/// is compared as a value (`inner`: `IS NOT DISTINCT FROM` under `=`, `IS DISTINCT FROM` under `<>`), item by item.
fn joined(cmp: Cmp, l: &[&Expr], r: &[&Expr]) -> Result<Expr> {
    check_len(l, r)?;
    let inner = match cmp {
        Cmp::Eq => Cmp::NotDistinct,
        Cmp::Ne => Cmp::Distinct,
        other => other,
    };
    let mut parts = Vec::with_capacity(l.len());
    for (a, b) in l.iter().zip(r) {
        parts.push(match (row(a), row(b)) {
            (Some(x), Some(y)) => joined(inner, &x, &y)?,
            _ => scalar(cmp, a, b),
        });
    }
    let op = match cmp {
        Cmp::Eq | Cmp::NotDistinct => BinaryOperator::And,
        _ => BinaryOperator::Or,
    };
    let all = parts.into_iter().reduce(|acc, p| binary(op.clone(), acc, p));
    Ok(nested(all.ok_or_else(|| coded("42601", "unequal number of entries in row expressions"))?))
}

/// An ordering of two rows, from the last item back: `(a < c OR (a = c AND b <= d))`. Only the last pair takes the
/// comparison itself; the others are strict, with equality going on to the next item.
fn ordering(cmp: Cmp, l: &[&Expr], r: &[&Expr]) -> Result<Expr> {
    check_len(l, r)?;
    if l.iter().zip(r).any(|(a, b)| row(a).is_some() && row(b).is_some()) {
        return Err(coded("0A000", "rows inside rows compare with = and <> only"));
    }
    let strict = match cmp {
        Cmp::Lt | Cmp::Le => Cmp::Lt,
        _ => Cmp::Gt,
    };
    let pairs: Vec<(&Expr, &Expr)> = l.iter().copied().zip(r.iter().copied()).collect();
    let Some((&(la, ra), head)) = pairs.split_last() else {
        return Err(coded("42601", "unequal number of entries in row expressions"));
    };
    let mut acc = scalar(cmp, la, ra);
    for &(a, b) in head.iter().rev() {
        let lt = scalar(strict, a, b);
        let eq = scalar(Cmp::Eq, a, b);
        acc = nested(binary(BinaryOperator::Or, lt, nested(binary(BinaryOperator::And, eq, acc))));
    }
    Ok(nested(acc))
}

fn compare(cmp: Cmp, l: &[&Expr], r: &[&Expr]) -> Result<Expr> {
    match cmp {
        Cmp::Lt | Cmp::Le | Cmp::Gt | Cmp::Ge => ordering(cmp, l, r),
        _ => joined(cmp, l, r),
    }
}

/// One pair of values as a comparison: plain, or `IS [NOT] DISTINCT FROM` nested (it is one under an AND or OR).
fn scalar(cmp: Cmp, a: &Expr, b: &Expr) -> Expr {
    let (l, r) = (Box::new(operand(a)), Box::new(operand(b)));
    let op = match cmp {
        Cmp::Eq => BinaryOperator::Eq,
        Cmp::Ne => BinaryOperator::NotEq,
        Cmp::Lt => BinaryOperator::Lt,
        Cmp::Le => BinaryOperator::LtEq,
        Cmp::Gt => BinaryOperator::Gt,
        Cmp::Ge => BinaryOperator::GtEq,
        Cmp::NotDistinct => return nested(Expr::IsNotDistinctFrom(l, r)),
        Cmp::Distinct => return nested(Expr::IsDistinctFrom(l, r)),
    };
    Expr::BinaryOp { left: l, op, right: r }
}

/// `r IN (r1, r2, …)` as the ORs of the equalities, a balanced tree; NOT IN is NOT of it. Over `SET_OVER` rows, the first
/// items' own list comes first, ANDed in: the engine answers that with a set.
fn in_list(expr: &Expr, list: &[Expr], negated: bool) -> Result<Option<Expr>> {
    let (Some(x), Some(items)) = (row(expr), list.iter().map(row).collect::<Option<Vec<_>>>()) else { return Ok(None) };
    if items.iter().any(|it| stray(&x, it)) {
        return Ok(None);
    }
    let mut parts = Vec::with_capacity(items.len());
    for it in &items {
        parts.push(joined(Cmp::Eq, &x, it)?);
    }
    let Some(ors) = balanced(parts) else { return Ok(None) };
    let body = match in_set(&x, &items) {
        Some(set) => binary(BinaryOperator::And, set, nested(ors)),
        None => ors,
    };
    Ok(Some(if negated { negate(body) } else { nested(body) }))
}

/// The ORs of `parts` as a balanced tree: each half Nested, so that the text reads back as this tree and not a left-deep one.
fn balanced(mut parts: Vec<Expr>) -> Option<Expr> {
    if parts.len() < 2 {
        return parts.pop();
    }
    let right = parts.split_off(parts.len() / 2);
    Some(binary(BinaryOperator::Or, nested(balanced(parts)?), nested(balanced(right)?)))
}

/// `r`'s first item IN the lists' first items, ahead of the ORs of a list over `SET_OVER` rows. None for a shorter list, or
/// when a first item is a row itself (then the test is left to the ORs).
fn in_set(x: &[&Expr], items: &[Vec<&Expr>]) -> Option<Expr> {
    let head = *x.first()?;
    let firsts = items.iter().map(|it| it.first().copied()).collect::<Option<Vec<&Expr>>>()?;
    if items.len() <= SET_OVER || row(head).is_some() || firsts.iter().any(|f| row(f).is_some()) {
        return None;
    }
    Some(Expr::InList { expr: Box::new(operand(head)), list: firsts.into_iter().cloned().collect(), negated: false })
}

/// `r BETWEEN r1 AND r2` as `(r >= r1 AND r <= r2)`, each rewritten; NOT BETWEEN is NOT of it.
fn between(expr: &Expr, low: &Expr, high: &Expr, negated: bool) -> Result<Option<Expr>> {
    let (Some(x), Some(lo), Some(hi)) = (row(expr), row(low), row(high)) else { return Ok(None) };
    if stray(&x, &lo) || stray(&x, &hi) {
        return Ok(None);
    }
    let both = binary(BinaryOperator::And, ordering(Cmp::Ge, &x, &lo)?, ordering(Cmp::Le, &x, &hi)?);
    Ok(Some(if negated { negate(both) } else { nested(both) }))
}

/// `r IS NULL` (`null`) or `r IS NOT NULL`: each item tested, a row inside a row the same way, all of them ANDed.
fn null_test(e: &Expr, null: bool) -> Option<Expr> {
    let items = row(e)?;
    test_items(items, null).map(nested)
}

fn test_items(items: Vec<&Expr>, null: bool) -> Option<Expr> {
    let mut tests = Vec::with_capacity(items.len());
    for item in items {
        tests.push(test_item(item, null)?);
    }
    tests.into_iter().reduce(|acc, t| binary(BinaryOperator::And, acc, t))
}

fn test_item(e: &Expr, null: bool) -> Option<Expr> {
    match row(e) {
        Some(items) => test_items(items, null).map(nested),
        None => {
            let x = Box::new(operand(e));
            Some(if null { Expr::IsNull(x) } else { Expr::IsNotNull(x) })
        }
    }
}

/// An operand as the text keeps it: a name, a literal, a call or a Nested is written as it is; anything else is nested, so
/// the comparison reads back with its operand whole.
fn operand(e: &Expr) -> Expr {
    match e {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Value(_) | Expr::Function(_) | Expr::Nested(_) => e.clone(),
        other => Expr::Nested(Box::new(other.clone())),
    }
}

fn nested(e: Expr) -> Expr {
    if matches!(e, Expr::Nested(_)) {
        e
    } else {
        Expr::Nested(Box::new(e))
    }
}

fn binary(op: BinaryOperator, left: Expr, right: Expr) -> Expr { Expr::BinaryOp { left: Box::new(left), op, right: Box::new(right) } }

fn negate(e: Expr) -> Expr { nested(Expr::UnaryOp { op: UnaryOperator::Not, expr: Box::new(nested(e)) }) }

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::GenericDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn one(sql: &str) -> ast::Statement { Parser::parse_sql(&GenericDialect {}, sql).expect(sql).remove(0) }

    /// `sql` rewritten: its text is `want`, it reads back as its tree, and the text parses to that tree.
    fn check(sql: &str, want: &str) {
        let mut stmt = one(sql);
        assert!(rewrite(&mut stmt).expect(sql), "{sql} is changed");
        let text = crate::text::sql(&stmt);
        assert_eq!(text, want, "{sql}");
        assert!(crate::parsed::reads_back(&stmt), "{text} reads back");
        assert_eq!(one(&text), stmt, "{text} parses to its tree");
    }

    fn refused(sql: &str, code: &str) {
        let mut stmt = one(sql);
        let e = rewrite(&mut stmt).expect_err(sql);
        assert_eq!(crate::codes::of(&e), code, "{sql}");
    }

    fn untouched(sql: &str) {
        let mut stmt = one(sql);
        let before = stmt.clone();
        assert!(!rewrite(&mut stmt).expect(sql), "{sql} is left alone");
        assert_eq!(stmt, before, "{sql}");
    }

    #[test]
    fn comparisons_of_two_and_three_items() {
        let table = [
            ("SELECT * FROM t WHERE (a, b) = (1, 2)", "SELECT * FROM t WHERE (a = 1 AND b = 2)"),
            ("SELECT * FROM t WHERE (a, b) <> (1, 2)", "SELECT * FROM t WHERE (a <> 1 OR b <> 2)"),
            ("SELECT * FROM t WHERE (a, b) != (1, 2)", "SELECT * FROM t WHERE (a <> 1 OR b <> 2)"),
            ("SELECT * FROM t WHERE (a, b) < (1, 2)", "SELECT * FROM t WHERE (a < 1 OR (a = 1 AND b < 2))"),
            ("SELECT * FROM t WHERE (a, b) <= (1, 2)", "SELECT * FROM t WHERE (a < 1 OR (a = 1 AND b <= 2))"),
            ("SELECT * FROM t WHERE (a, b) > (1, 2)", "SELECT * FROM t WHERE (a > 1 OR (a = 1 AND b > 2))"),
            ("SELECT * FROM t WHERE (a, b) >= (1, 2)", "SELECT * FROM t WHERE (a > 1 OR (a = 1 AND b >= 2))"),
            ("SELECT * FROM t WHERE (a, b, c) = (1, 2, 3)", "SELECT * FROM t WHERE (a = 1 AND b = 2 AND c = 3)"),
            ("SELECT * FROM t WHERE (a, b, c) <> (1, 2, 3)", "SELECT * FROM t WHERE (a <> 1 OR b <> 2 OR c <> 3)"),
            ("SELECT * FROM t WHERE (a, b, c) < (1, 2, 3)", "SELECT * FROM t WHERE (a < 1 OR (a = 1 AND (b < 2 OR (b = 2 AND c < 3))))"),
            ("SELECT * FROM t WHERE (a, b, c) >= (1, 2, 3)", "SELECT * FROM t WHERE (a > 1 OR (a = 1 AND (b > 2 OR (b = 2 AND c >= 3))))"),
            ("SELECT * FROM t WHERE ROW(a, b) = (1, 2)", "SELECT * FROM t WHERE (a = 1 AND b = 2)"),
            ("SELECT * FROM t WHERE (a, b) = ROW(1, 2)", "SELECT * FROM t WHERE (a = 1 AND b = 2)"),
            ("SELECT * FROM t WHERE ROW(a) = ROW(1)", "SELECT * FROM t WHERE (a = 1)"),
            ("SELECT (1, 2) = (1, NULL)", "SELECT (1 = 1 AND 2 = NULL)"),
            ("SELECT (NULL, 2) < (1, 3)", "SELECT (NULL < 1 OR (NULL = 1 AND 2 < 3))"),
            ("SELECT (a, b) IS DISTINCT FROM (1, 2)", "SELECT ((a IS DISTINCT FROM 1) OR (b IS DISTINCT FROM 2))"),
            ("SELECT (a, b) IS NOT DISTINCT FROM (1, 2)", "SELECT ((a IS NOT DISTINCT FROM 1) AND (b IS NOT DISTINCT FROM 2))"),
            ("SELECT * FROM t WHERE (a, b) IS NULL", "SELECT * FROM t WHERE (a IS NULL AND b IS NULL)"),
            ("SELECT * FROM t WHERE (a, b) IS NOT NULL", "SELECT * FROM t WHERE (a IS NOT NULL AND b IS NOT NULL)"),
            ("SELECT * FROM t WHERE (a + 1, b) = (2, 2)", "SELECT * FROM t WHERE ((a + 1) = 2 AND b = 2)"),
        ];
        for (sql, want) in table {
            check(sql, want);
        }
    }

    #[test]
    fn in_and_between() {
        let table = [
            ("SELECT (a, b) IN ((1, 2), (3, 4))", "SELECT ((a = 1 AND b = 2) OR (a = 3 AND b = 4))"),
            ("SELECT (a, b) NOT IN ((1, 2), (3, 4))", "SELECT (NOT ((a = 1 AND b = 2) OR (a = 3 AND b = 4)))"),
            ("SELECT (a, b) IN ((1, 2), (NULL, 4))", "SELECT ((a = 1 AND b = 2) OR (a = NULL AND b = 4))"),
            ("SELECT (a, b) IN ((1, 2), (3, 4), (5, 6))", "SELECT ((a = 1 AND b = 2) OR ((a = 3 AND b = 4) OR (a = 5 AND b = 6)))"),
            ("SELECT (a, b) BETWEEN (1, 2) AND (3, 4)", "SELECT ((a > 1 OR (a = 1 AND b >= 2)) AND (a < 3 OR (a = 3 AND b <= 4)))"),
            ("SELECT (a, b) NOT BETWEEN (1, 2) AND (3, 4)", "SELECT (NOT ((a > 1 OR (a = 1 AND b >= 2)) AND (a < 3 OR (a = 3 AND b <= 4))))"),
            ("SELECT ROW(a) BETWEEN ROW(1) AND ROW(3)", "SELECT ((a >= 1) AND (a <= 3))"),
        ];
        for (sql, want) in table {
            check(sql, want);
        }
    }

    #[test]
    fn in_lists_of_more_than_sixteen_rows_test_the_first_items_first() {
        let rows: Vec<String> = (1..=17).map(|i| format!("({i}, {})", i * 2)).collect();
        let sql = format!("SELECT * FROM t WHERE (a, b) IN ({})", rows.join(", "));
        let mut stmt = one(&sql);
        assert!(rewrite(&mut stmt).expect(&sql));
        let text = crate::text::sql(&stmt);
        assert!(text.starts_with("SELECT * FROM t WHERE (a IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17) AND ("), "{text}");
        assert!(crate::parsed::reads_back(&stmt), "{text} reads back");
        assert_eq!(one(&text), stmt, "{text} parses to its tree");
        // (NULLs among the rows and the first items are kept as the ORs keep them)
        let mut with_null = one(&format!("SELECT (a, b) IN ({}, (NULL, 0))", rows.join(", ")));
        assert!(rewrite(&mut with_null).expect("NULL row"));
        assert!(crate::text::sql(&with_null).contains("(a IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, NULL) AND ("));
    }

    #[test]
    fn rows_inside_rows_compare_as_values() {
        let table = [
            ("SELECT ((1, NULL), 3) = ((1, NULL), 3)", "SELECT (((1 IS NOT DISTINCT FROM 1) AND (NULL IS NOT DISTINCT FROM NULL)) AND 3 = 3)"),
            ("SELECT ((a, b), c) = ((1, 2), 3)", "SELECT (((a IS NOT DISTINCT FROM 1) AND (b IS NOT DISTINCT FROM 2)) AND c = 3)"),
            ("SELECT ((a, b), c) <> ((1, 2), 3)", "SELECT (((a IS DISTINCT FROM 1) OR (b IS DISTINCT FROM 2)) OR c <> 3)"),
        ];
        for (sql, want) in table {
            check(sql, want);
        }
        refused("SELECT ((a, b), c) < ((1, 2), 3)", "0A000");
        refused("SELECT ((a, b), c) <= ((1, 2), 3)", "0A000");
        refused("SELECT * FROM t WHERE ((a, b), c) BETWEEN ((1, 2), 3) AND ((1, 2), 4)", "0A000");
    }

    #[test]
    fn mismatched_items_are_refused() {
        refused("SELECT (a, b) = (1, 2, 3)", "42601");
        refused("SELECT (a, b) <> (1, 2, 3)", "42601");
        refused("SELECT (a, b) < (1, 2, 3)", "42601");
        refused("SELECT (a, b) IS DISTINCT FROM (1, 2, 3)", "42601");
        refused("SELECT (a, b) IN ((1, 2, 3))", "42601");
        refused("SELECT (a, b) BETWEEN (1, 2, 3) AND (1, 2)", "42601");
    }

    #[test]
    fn what_is_left_alone() {
        untouched("SELECT (a, b) = (SELECT 1, 2) FROM t");
        untouched("SELECT * FROM t WHERE (a, b) IN (SELECT x, y FROM u)");
        untouched("SELECT (a, b) FROM t");
        untouched("SELECT * FROM t GROUP BY (a, b)");
        untouched("SELECT * FROM t WHERE s = (1, 2)");
        untouched("SELECT (a) = (1) FROM t");
        untouched("SELECT (a, b) = c FROM t");
        untouched("SELECT ((a, b), c) = ((1), 3) FROM t");
        untouched("SELECT \"row\"(a, b) = (1, 2) FROM t");
        untouched("VALUES ((1, 2))");
        untouched("SELECT ARRAY[1, 2], arrays(1, 2) FROM t");
        untouched("SELECT x FROM t WHERE x IN (1, 2)");
    }

    #[test]
    fn comparisons_in_each_place_a_statement_holds_one() {
        check("SELECT * FROM t JOIN u ON (t.a, t.b) = (u.a, u.b)", "SELECT * FROM t JOIN u ON (t.a = u.a AND t.b = u.b)");
        check("CREATE TABLE t (a INT, b INT, CHECK ((a, b) <> (0, 0)))", "CREATE TABLE t (a INT, b INT, CHECK ((a <> 0 OR b <> 0)))");
        check("UPDATE t SET x = 1 WHERE (a, b) = (1, 2)", "UPDATE t SET x = 1 WHERE (a = 1 AND b = 2)");
    }
}
