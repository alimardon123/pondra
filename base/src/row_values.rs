//! Row values compared as Postgres compares them. A row is `(a, b)` (two items or more), `ROW(a, b)` or `ROW(a)`. DataFusion
//! reads `(1, 2) = (1, NULL)` as false and `(NULL, 2) < (1, 3)` as true, where Postgres (whose answer is taken) gives NULL for
//! both. Each comparison is rewritten into the AND and OR of its items, `(a = c AND b = d)`, `(a < c OR (a = c AND b < d))`,
//! and the three-valued logic of those ANDs and ORs gives Postgres's NULLs.
//!
//! - **Rows inside rows** compare as values, NULLs equal, under `=` and `<>`: their items are compared by `IS [NOT] DISTINCT
//!   FROM`, as both databases have it. Under an ordering they are refused, because their NULLs order as values, which isn't
//!   written here (`((1, 2), 3) < ((1, 2), 4)` is true in both databases).
//! - **An `IN` list of more than 16 rows** is also tested by a set of its first items: the engine answers that `IN` with a
//!   hash set, and the NULLs come out as the ORs' do. ORs cost the planner their number squared, so over 200 rows of literals
//!   of one kind per column, in a query's WHERE, are a subquery's VALUES instead.
//! - **`(a, b) IN (SELECT …)`** is an EXISTS in a WHERE, where NULL and false drop a row alike: a join by hash. NOT IN there
//!   keeps the rows no row of the subquery may equal. Anywhere else (a select list, under an OR), the answer has its NULLs.
//!   `= ANY` and `<> ALL` of a subquery are the same; a row against a subquery's row is refused.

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

/// The longest `IN` list of literals written as ORs in a query's WHERE; a longer one is joined as a subquery's VALUES.
const JOIN_OVER: usize = 200;

/// Rewrites each row comparison in `stmt` in place: true when one was. A refusal (a mismatch of items, an ordering of rows
/// inside rows) is an error, and the walk stops there.
pub fn rewrite(stmt: &mut ast::Statement) -> anyhow::Result<bool> {
    let mut rows = Rows { reads: matches!(stmt, ast::Statement::Query(_)), changed: false };
    match crate::walk::visit_mut(stmt, &mut rows) {
        ControlFlow::Break(err) => Err(err),
        ControlFlow::Continue(()) => Ok(rows.changed),
    }
}

/// The walk: a WHERE's own conditions first, where a row that isn't true is dropped, then every expression in post-order
/// (an expression's operands are rewritten before it, so the new one is built from them).
struct Rows {
    /// Whether the statement is a query: a view's or a table's keeps its ORs, which a change's own rows are read through.
    reads: bool,
    changed: bool,
}

impl ast::VisitorMut for Rows {
    type Break = anyhow::Error;

    fn pre_visit_statement(&mut self, s: &mut ast::Statement) -> ControlFlow<anyhow::Error> {
        match s {
            ast::Statement::Delete(ast::Delete { selection: Some(w), .. }) | ast::Statement::Update(ast::Update { selection: Some(w), .. }) => self.condition(w),
            _ => ControlFlow::Continue(()),
        }
    }

    fn pre_visit_select(&mut self, s: &mut ast::Select) -> ControlFlow<anyhow::Error> { s.selection.as_mut().map_or(ControlFlow::Continue(()), |w| self.condition(w)) }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        let new = rewritten(e);
        self.put(e, new)
    }
}

impl Rows {
    fn put(&mut self, e: &mut Expr, new: Result<Option<Expr>>) -> ControlFlow<anyhow::Error> {
        match new {
            Ok(Some(new)) => {
                *e = new;
                self.changed = true;
                ControlFlow::Continue(())
            }
            Ok(None) => ControlFlow::Continue(()),
            Err(err) => ControlFlow::Break(err),
        }
    }

    /// A WHERE, or one of the conditions its ANDs join: `(a, b) IN (…)` that only has to be true or not.
    fn condition(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        match e {
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
                self.condition(left)?;
                self.condition(right)
            }
            Expr::Nested(inner) => self.condition(inner),
            Expr::InSubquery { expr, subquery, negated } => {
                let new = items_of(expr).map(|x| exists(subquery, &x, *negated, *negated));
                self.put(e, Ok(new))
            }
            Expr::AnyOp { left, compare_op: BinaryOperator::Eq, right, .. } => {
                let new = in_where(left, right, false);
                self.put(e, Ok(new))
            }
            Expr::AllOp { left, compare_op: BinaryOperator::NotEq, right } => {
                let new = in_where(left, right, true);
                self.put(e, Ok(new))
            }
            Expr::InList { expr, list, negated: false } if self.reads && list.len() > JOIN_OVER => {
                let new = joined_list(expr, list);
                self.put(e, new)
            }
            _ => ControlFlow::Continue(()),
        }
    }
}

/// The items of the row `e`, none of them a row itself; None for anything else.
fn items_of(e: &Expr) -> Option<Vec<&Expr>> { row(e).filter(|items| items.iter().all(|i| row(i).is_none())) }

/// Whether a row of `q` equals the row `x`: `EXISTS (SELECT 1 FROM (q) AS __in (__c1, __c2) WHERE __in.__c1 = a AND …)`. With
/// `maybe`, whether one equals it or may, a NULL on either side being any value: `(__in.__c1 = a) IS NOT FALSE`.
fn exists(q: &ast::Query, x: &[&Expr], maybe: bool, negated: bool) -> Expr {
    let column = |k: usize| ast::Ident::new(format!("__c{}", k + 1));
    let same = x.iter().enumerate().map(|(k, item)| {
        let theirs = Expr::CompoundIdentifier(vec![ast::Ident::new("__in"), column(k)]);
        let eq = binary(BinaryOperator::Eq, theirs, operand(item));
        if maybe { Expr::IsNotFalse(Box::new(nested(eq))) } else { eq }
    });
    let from = crate::text::derived(q.clone(), "__in", (0..x.len()).map(column).collect());
    let one = ast::SelectItem::UnnamedExpr(Expr::value(ast::Value::Number("1".into(), false)));
    let select = crate::text::select_of(vec![one], vec![from], same.reduce(|acc, p| binary(BinaryOperator::And, acc, p)));
    Expr::Exists { subquery: Box::new(crate::text::query_of(select)), negated }
}

/// `r IN (SELECT …)` as a value: true, NULL where a NULL might be the row looked for, or false. NOT IN is NOT of it.
fn in_subquery(expr: &Expr, q: &ast::Query, negated: bool) -> Option<Expr> {
    let x = items_of(expr)?;
    let said = |b: bool| Expr::value(ast::Value::Boolean(b));
    let when = |condition: Expr, result: Expr| ast::CaseWhen { condition, result };
    let value = Expr::Case {
        case_token: ast::helpers::attached_token::AttachedToken::empty(),
        end_token: ast::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: vec![when(exists(q, &x, false, false), said(true)), when(exists(q, &x, true, false), Expr::value(ast::Value::Null))],
        else_result: Some(Box::new(said(false))),
    };
    Some(if negated { negate(value) } else { value })
}

/// `r = ANY (SELECT …)` or `r <> ALL (SELECT …)` as a WHERE's condition, which is what `IN` or NOT IN is there: see `condition`.
fn in_where(left: &Expr, right: &Expr, negated: bool) -> Option<Expr> {
    let (x, q) = (items_of(left)?, subquery(right)?);
    Some(exists(q, &x, negated, negated))
}

/// A long `r IN (r1, r2, …)` of a query's WHERE, every item a literal: the first items' own set, then the rows as VALUES a
/// join reads. None for a list the ORs answer: one whose literals of a column are not of one kind.
fn joined_list(expr: &Expr, list: &[Expr]) -> Result<Option<Expr>> {
    let (Some(x), Some(items)) = (items_of(expr), list.iter().map(items_of).collect::<Option<Vec<_>>>()) else { return Ok(None) };
    if !items.iter().flatten().all(|i| literal(i)) {
        return Ok(None);
    }
    for it in &items {
        check_len(&x, it)?;
    }
    if !one_kind(&items, x.len()) {
        return Ok(None);
    }
    let Some(set) = in_set(&x, &items) else { return Ok(None) };
    let rows = items.iter().map(|it| ast::Parens::with_empty_span(it.iter().map(|&i| i.clone()).collect())).collect();
    let values = ast::SetExpr::Values(ast::Values { explicit_row: false, value_keyword: false, rows });
    Ok(Some(nested(binary(BinaryOperator::And, set, exists(&crate::text::query_of(values), &x, false, false)))))
}

/// A number, a string, a boolean or NULL, a sign before it or not.
fn literal(e: &Expr) -> bool {
    match e {
        Expr::Value(v) => !matches!(v.value, ast::Value::Placeholder(_)),
        Expr::UnaryOp { op: UnaryOperator::Minus | UnaryOperator::Plus, expr } => literal(expr),
        Expr::Nested(inner) => literal(inner),
        _ => false,
    }
}

/// The kind of a literal's value, which a VALUES column takes its type from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lit {
    Num,
    Text,
    Bool,
    Null,
}

/// A literal's kind: a number (a sign before it or not), a string, a boolean or NULL. None for anything else, a sign before a
/// string among it.
fn kind(e: &Expr) -> Option<Lit> {
    match e {
        Expr::Value(v) => match &v.value {
            ast::Value::Number(..) => Some(Lit::Num),
            ast::Value::SingleQuotedString(_) => Some(Lit::Text),
            ast::Value::Boolean(_) => Some(Lit::Bool),
            ast::Value::Null => Some(Lit::Null),
            _ => None,
        },
        Expr::UnaryOp { op: UnaryOperator::Minus | UnaryOperator::Plus, expr } => (kind(expr)? == Lit::Num).then_some(Lit::Num),
        Expr::Nested(inner) => kind(inner),
        _ => None,
    }
}

/// Whether the literals of each of the `width` columns of `items` are of one kind, NULLs aside. A VALUES takes a column's type
/// from its literals, so a column of numbers and `'NaN'` would not be one that a join can read.
fn one_kind(items: &[Vec<&Expr>], width: usize) -> bool {
    (0..width).all(|k| {
        let mut first = None;
        items.iter().all(|it| match kind(it[k]) {
            Some(Lit::Null) => true,
            Some(c) => *first.get_or_insert(c) == c,
            None => false,
        })
    })
}

/// The rewrite of one expression, or None when it is no row comparison (or a row against something that isn't one).
fn rewritten(e: &Expr) -> Result<Option<Expr>> {
    match e {
        Expr::BinaryOp { left, op, right } => match comparison(op) {
            Some(_) if row_and_subquery(left, right) => Err(coded("0A000", "a row can't be compared with a subquery's row: write (a, b) IN (SELECT …)")),
            Some(cmp) => rows2(left, right).map(|(l, r)| compare(cmp, &l, &r)).transpose(),
            None => Ok(None),
        },
        Expr::IsDistinctFrom(l, r) => rows2(l, r).map(|(l, r)| joined(Cmp::Distinct, &l, &r)).transpose(),
        Expr::IsNotDistinctFrom(l, r) => rows2(l, r).map(|(l, r)| joined(Cmp::NotDistinct, &l, &r)).transpose(),
        Expr::InList { expr, list, negated } => in_list(expr, list, *negated),
        Expr::InSubquery { expr, subquery, negated } => Ok(in_subquery(expr, subquery, *negated)),
        Expr::AnyOp { left, compare_op, right, .. } => any_all(left, compare_op, right, false),
        Expr::AllOp { left, compare_op, right } => any_all(left, compare_op, right, true),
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

/// A subquery's query, its parens (a Nested) aside.
fn subquery(e: &Expr) -> Option<&ast::Query> {
    match e {
        Expr::Subquery(q) => Some(&**q),
        Expr::Nested(inner) => subquery(inner),
        _ => None,
    }
}

/// A row on one side of a comparison and a subquery on the other: Postgres compares those as rows, which this does not.
fn row_and_subquery(l: &Expr, r: &Expr) -> bool { (row(l).is_some() && subquery(r).is_some()) || (subquery(l).is_some() && row(r).is_some()) }

/// `r = ANY (SELECT …)` is `r IN (SELECT …)`, and `r <> ALL (SELECT …)` is its NOT IN. Any other operator of a row against a
/// subquery is refused; a plain value against one is left alone.
fn any_all(left: &Expr, op: &BinaryOperator, right: &Expr, all: bool) -> Result<Option<Expr>> {
    let (Some(_), Some(q)) = (row(left), subquery(right)) else { return Ok(None) };
    match (op, all) {
        (BinaryOperator::Eq, false) => Ok(in_subquery(left, q, false)),
        (BinaryOperator::NotEq, true) => Ok(in_subquery(left, q, true)),
        _ => Err(coded("0A000", "a row and ANY or ALL (SELECT …) compare with = ANY and <> ALL only")),
    }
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

/// `r IS NULL` (`null`) or `r IS NOT NULL`: each item tested, all of them ANDed. A row inside the row is a value whatever its
/// items are, as Postgres has it: never NULL.
fn null_test(e: &Expr, null: bool) -> Option<Expr> {
    let tests = row(e)?.into_iter().map(|item| match (row(item), Box::new(operand(item))) {
        (Some(_), _) => Expr::value(ast::Value::Boolean(!null)),
        (None, x) if null => Expr::IsNull(x),
        (None, x) => Expr::IsNotNull(x),
    });
    tests.reduce(|acc, t| binary(BinaryOperator::And, acc, t)).map(nested)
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

    /// `sql` rewritten, as its text.
    fn text_of(sql: &str) -> String {
        let mut stmt = one(sql);
        rewrite(&mut stmt).expect(sql);
        crate::text::sql(&stmt)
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

    /// `r = ANY (SELECT …)` and `r <> ALL (SELECT …)` are IN and NOT IN, in a WHERE and in a select list alike; other operators
    /// of a row against a subquery are refused, and so is a row against a subquery's row under any comparison.
    #[test]
    fn rows_against_any_and_all() {
        let table = [
            ("SELECT * FROM t WHERE c = 1 AND (a, b) = ANY (SELECT x, y FROM u)", "SELECT * FROM t WHERE c = 1 AND (a, b) IN (SELECT x, y FROM u)"),
            ("SELECT * FROM t WHERE (a, b) <> ALL (SELECT x, y FROM u)", "SELECT * FROM t WHERE (a, b) NOT IN (SELECT x, y FROM u)"),
            ("SELECT (a, b) = ANY (SELECT x, y FROM u) AS v FROM t", "SELECT (a, b) IN (SELECT x, y FROM u) AS v FROM t"),
            ("SELECT (a, b) <> ALL (SELECT x, y FROM u) AS v FROM t", "SELECT (a, b) NOT IN (SELECT x, y FROM u) AS v FROM t"),
        ];
        for (any, is_in) in table {
            let mut stmt = one(any);
            assert!(rewrite(&mut stmt).expect(any), "{any} is changed");
            assert_eq!(crate::text::sql(&stmt), text_of(is_in), "{any}");
        }
        untouched("SELECT * FROM t WHERE a = ANY (SELECT x FROM u)");
        untouched("SELECT * FROM t WHERE a <> ALL (SELECT x FROM u)");
        refused("SELECT * FROM t WHERE (a, b) < ANY (SELECT x, y FROM u)", "0A000");
        refused("SELECT (a, b) <> ANY (SELECT x, y FROM u) FROM t", "0A000");
        refused("SELECT * FROM t WHERE (a, b) = ALL (SELECT x, y FROM u)", "0A000");
        refused("SELECT (a, b) >= ALL (SELECT x, y FROM u) FROM t", "0A000");
        refused("SELECT (a, b) = (SELECT 1, 2) FROM t", "0A000");
        refused("SELECT (a, b) <> (SELECT 1, 2) FROM t", "0A000");
        refused("SELECT * FROM t WHERE (SELECT 1, 2) <> (a, b)", "0A000");
        refused("SELECT (a, b) < (SELECT 1, 2) FROM t", "0A000");
        refused("SELECT ROW(a, b) >= (SELECT 1, 2) FROM t", "0A000");
    }

    #[test]
    fn what_is_left_alone() {
        untouched("SELECT * FROM t WHERE a IN (SELECT x FROM u) AND (a) NOT IN (SELECT x FROM u)");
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

    /// `(a, b) IN (SELECT …)`: a WHERE's own condition is a join by hash, its NOT IN keeps what no row may equal, and anywhere
    /// else the answer has its NULLs.
    #[test]
    fn rows_in_a_subquery() {
        let same = "(SELECT 1 FROM (SELECT x, y FROM u) AS __in (__c1, __c2) WHERE __in.__c1 = a AND __in.__c2 = b)";
        let maybe = "(SELECT 1 FROM (SELECT x, y FROM u) AS __in (__c1, __c2) WHERE (__in.__c1 = a) IS NOT FALSE AND (__in.__c2 = b) IS NOT FALSE)";
        let value = format!("CASE WHEN EXISTS {same} THEN true WHEN EXISTS {maybe} THEN NULL ELSE false END");
        let sub = "(a, b) IN (SELECT x, y FROM u)";
        let not_sub = "(a, b) NOT IN (SELECT x, y FROM u)";
        check(&format!("SELECT * FROM t WHERE c = 1 AND {sub}"), &format!("SELECT * FROM t WHERE c = 1 AND EXISTS {same}"));
        check(&format!("SELECT * FROM t WHERE ({not_sub})"), &format!("SELECT * FROM t WHERE (NOT EXISTS {maybe})"));
        check(&format!("DELETE FROM t WHERE {sub}"), &format!("DELETE FROM t WHERE EXISTS {same}"));
        check(&format!("UPDATE t SET c = 1 WHERE {sub}"), &format!("UPDATE t SET c = 1 WHERE EXISTS {same}"));
        check(&format!("SELECT {sub} AS v FROM t"), &format!("SELECT {value} AS v FROM t"));
        check(&format!("SELECT {not_sub} AS v FROM t"), &format!("SELECT (NOT ({value})) AS v FROM t"));
        check(&format!("SELECT * FROM t WHERE c = 1 OR {sub}"), &format!("SELECT * FROM t WHERE c = 1 OR {value}"));
        check("SELECT * FROM t WHERE ROW(a, b) IN (VALUES (1, 2))", "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM (VALUES (1, 2)) AS __in (__c1, __c2) WHERE __in.__c1 = a AND __in.__c2 = b)");
        untouched("SELECT * FROM t WHERE ((a, b), c) IN (SELECT x, y FROM u)");
    }

    /// A list of over 200 rows of literals is VALUES in a query's WHERE, and stays ORs elsewhere: under NOT, beside an OR, in a
    /// view, with an item that isn't a literal, or with a column whose literals are of two kinds (a number and `'NaN'`).
    #[test]
    fn a_long_list_of_literals_is_joined() {
        let list = |n: usize| (0..n).map(|i| format!("({i}, -{i})")).collect::<Vec<_>>().join(", ");
        let firsts = (0..201).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
        let long = list(201);
        let want = format!("SELECT * FROM t WHERE (a IN ({firsts}) AND EXISTS (SELECT 1 FROM (VALUES {long}) AS __in (__c1, __c2) WHERE __in.__c1 = a AND __in.__c2 = b))");
        check(&format!("SELECT * FROM t WHERE (a, b) IN ({long})"), &want);
        for sql in [
            format!("SELECT * FROM t WHERE (a, b) IN ({})", list(200)),
            format!("SELECT * FROM t WHERE (a, b) NOT IN ({long})"),
            format!("SELECT * FROM t WHERE c = 1 OR (a, b) IN ({long})"),
            format!("CREATE VIEW v AS SELECT * FROM t WHERE (a, b) IN ({long})"),
            format!("SELECT * FROM t WHERE (a, b) IN ({long}, (c, 1))"),
            format!("SELECT * FROM t WHERE (a, b) IN ({long}, ('NaN', 3))"),
        ] {
            let mut stmt = one(&sql);
            assert!(rewrite(&mut stmt).expect("rewritten"));
            assert!(!crate::text::sql(&stmt).contains("EXISTS"), "{}", &sql[..60]);
        }
        refused(&format!("SELECT * FROM t WHERE (a, b) IN ({long}, (1, 2, 3))"), "42601");
    }

    #[test]
    fn a_row_inside_a_row_is_never_null() {
        check("SELECT * FROM t WHERE (a, (b, c)) IS NULL", "SELECT * FROM t WHERE (a IS NULL AND false)");
        check("SELECT * FROM t WHERE (a, (b, c)) IS NOT NULL", "SELECT * FROM t WHERE (a IS NOT NULL AND true)");
    }
}
