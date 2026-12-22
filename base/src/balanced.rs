//! How deep a statement's tree goes. A chain of operators parses to a tree as deep as it is long, and each walk of it, the
//! planner's and the evaluator's too, goes that deep: a few thousand terms, which programs do write, overflowed a worker's
//! stack, and that ends the process. So every parse is `settled`: a long chain of ORs, or of UNIONs, whose order of
//! grouping changes nothing, is held as a balanced tree (5,000 terms are 13 deep), and a tree that stays too deep
//! (`x + x + …`, casts of casts) is refused, as Postgres refuses one past its own depth (54001). A balanced tree prints as
//! the chain it was written as, whose parse is balanced again the same way.
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, Expr, Query, SetExpr, SetOperator, SetQuantifier, UnaryOperator, Value, Values, VisitorMut};
use datafusion::sql::sqlparser::parser::ParserError;
use std::ops::ControlFlow;

/// The longest chain left as it is parsed.
pub const LONG: usize = 64;
/// How deep a tree may go, an operator one level. A release build's 8 MB stack held 2,500, and 1,000 of a cast or an `IS`
/// test, which count twice (12-22). A chain of ANDs counts whole: DataFusion takes a filter's apart and chains them again.
const DEEPEST: usize = 2000;
/// And how many set operations of different kinds one after the other (1,500 held).
const DEEPEST_SETS: usize = 1000;

/// What a refusal's words start with, Postgres's (`codes.rs` reads it).
pub(crate) const REFUSED: &str = "stack depth limit exceeded";

/// The chains of a tree that was put together otherwise than its text parses (`grouping`), as `settle` holds them.
pub(crate) fn rechain<V: ast::VisitMut>(tree: &mut V) { let _ = crate::walk::visit_mut(tree, &mut Settle { any_depth: true, ..Default::default() }); }

/// A tree as the front holds it (above); an error for one too deep to run.
pub(crate) fn settle<V: ast::VisitMut>(tree: &mut V) -> Result<(), ParserError> {
    match crate::walk::visit_mut(tree, &mut Settle::default()) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break((what, most)) => Err(ParserError::ParserError(format!("{REFUSED}: a statement nests more than {most} {what} deep; write a long list as IN (…) or VALUES"))),
    }
}

/// Whether a text may parse to a tree `settle` changes or refuses: a chain of `LONG` takes at least three characters a term.
pub(crate) fn may_be_long(sql: &str) -> bool { sql.len() > 3 * LONG }

#[derive(Default)]
struct Settle {
    any_depth: bool,
    /// How deep the expression being visited is, and for each around it its weight and whether it is an OR.
    depth: usize,
    around: Vec<(usize, bool)>,
    /// How many expressions down the left side the last count has covered: the walk goes there first.
    counted: usize,
}

impl VisitorMut for Settle {
    type Break = (&'static str, usize);

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Self::Break> {
        if ors(e).is_some() && !self.around.last().is_some_and(|(_, or)| *or) {
            chain_ors(e);
        }
        // (NOT of ORs is planned as ANDs of NOTs)
        if let Expr::UnaryOp { op: UnaryOperator::Not, expr } = &*e {
            let mut ors = &**expr;
            while let Expr::Nested(x) = ors {
                ors = x;
            }
            if !self.any_depth && terms(ors).0 > DEEPEST {
                return too_deep(e);
            }
        }
        match self.counted.checked_sub(1) {
            Some(left) => self.counted = left,
            None => {
                let (n, deep) = chained(e, left).fold((0, 0), |(n, deep), e| (n + 1, deep + weight(e)));
                if !self.any_depth && self.depth + deep > DEEPEST {
                    return too_deep(e);
                }
                self.counted = n - 1;
            }
        }
        self.depth += weight(e);
        self.around.push((weight(e), ors(e).is_some()));
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &mut Expr) -> ControlFlow<Self::Break> {
        self.depth -= self.around.pop().map_or(0, |(weight, _)| weight);
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<Self::Break> {
        let mut sets = vec![&mut *q.body];
        while let Some(s) = sets.pop() {
            if let SetExpr::SetOperation { op: op @ SetOperator::Union, set_quantifier: every @ (SetQuantifier::All | SetQuantifier::Distinct | SetQuantifier::None), .. } = &*s {
                let (op, every) = (*op, *every);
                let same = |s: &SetExpr| matches!(s, SetExpr::SetOperation { op: o, set_quantifier: q, .. } if *o == op && *q == every);
                if chained(&*s, |s| left_set(s).filter(|_| same(s))).nth(LONG).is_some() {
                    let mut arms = split(std::mem::replace(s, nothing()), |s| match s {
                        SetExpr::SetOperation { left, right, .. } if same(&s) => Ok((*left, *right)),
                        s => Err(s),
                    });
                    *s = balanced(&mut arms, &|l, r| SetExpr::SetOperation { op, set_quantifier: every, left: Box::new(l), right: Box::new(r) });
                }
            }
            if !self.any_depth && chained(&*s, left_set).nth(DEEPEST_SETS).is_some() {
                while let SetExpr::SetOperation { left, .. } = std::mem::replace(s, nothing()) {
                    *s = *left;
                }
                return ControlFlow::Break(("set operations", DEEPEST_SETS));
            }
            if let SetExpr::SetOperation { left, right, .. } = s {
                sets.extend([&mut **left, &mut **right]);
            }
        }
        ControlFlow::Continue(())
    }
}

/// The refusal of `e`, which is taken apart here: a tree too deep to walk is too deep to drop.
fn too_deep(e: &mut Expr) -> ControlFlow<(&'static str, usize)> {
    while left(e).is_some() {
        let mut under = Expr::value(Value::Null);
        match std::mem::replace(e, Expr::value(Value::Null)) {
            Expr::Cast { expr, .. } | Expr::Collate { expr, .. } | Expr::AtTimeZone { timestamp: expr, .. } => under = *expr,
            e => drop(crate::grouping::map_first(e, |x| std::mem::replace(&mut under, x))),
        }
        *e = under;
    }
    ControlFlow::Break(("operators", DEEPEST))
}

/// `e`, then what is at the left of it, and so on down, with no recursion.
fn chained<'a, T>(e: &'a T, left: impl Fn(&'a T) -> Option<&'a T> + 'a) -> impl Iterator<Item = &'a T> { std::iter::successors(Some(e), move |e| left(e)) }

/// An OR's two sides.
fn ors(e: &Expr) -> Option<(&Expr, &Expr)> {
    match e {
        Expr::BinaryOp { left, op: BinaryOperator::Or, right } => Some((left, right)),
        _ => None,
    }
}

/// How many terms the ORs at the top of `e` join, and whether they are grouped from the left, as a parser groups them.
fn terms(e: &Expr) -> (usize, bool) {
    let (mut n, mut from_the_left, mut rest) = (0, true, vec![e]);
    while let Some(e) = rest.pop() {
        match ors(e) {
            Some((l, r)) => {
                from_the_left &= ors(r).is_none();
                rest.extend([l, r]);
            }
            None => n += 1,
        }
    }
    (n, from_the_left)
}

/// The ORs at the top of `e` grouped from the left, or as a balanced tree where they are many.
fn chain_ors(e: &mut Expr) {
    let (n, from_the_left) = terms(e);
    if n <= LONG && from_the_left {
        return;
    }
    let mut terms = split(std::mem::replace(e, Expr::value(Value::Null)), |e| match e {
        Expr::BinaryOp { left, op: BinaryOperator::Or, right } => Ok((*left, *right)),
        e => Err(e),
    });
    let or = |l, r| Expr::BinaryOp { left: Box::new(l), op: BinaryOperator::Or, right: Box::new(r) };
    *e = if n > LONG { balanced(&mut terms, &or) } else { terms.reduce(or).expect("two terms at least") };
}

fn left_set(s: &SetExpr) -> Option<&SetExpr> {
    match s {
        SetExpr::SetOperation { left, .. } => Some(left),
        _ => None,
    }
}

/// What a tree's walk goes into first below an operator, a predicate or a cast.
fn left(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::Cast { expr, .. } | Expr::Collate { expr, .. } | Expr::AtTimeZone { timestamp: expr, .. } => Some(expr),
        e => crate::grouping::first(e),
    }
}

fn weight(e: &Expr) -> usize {
    match e {
        Expr::BinaryOp { .. } => 1,
        e => 2 * usize::from(left(e).is_some()),
    }
}

/// The terms of a chain, in order: `pair` takes one of its nodes apart, or gives a term back.
fn split<T>(e: T, pair: impl Fn(T) -> Result<(T, T), T>) -> std::vec::IntoIter<T> {
    let (mut terms, mut rest) = (vec![], vec![e]);
    while let Some(e) = rest.pop() {
        match pair(e) {
            Ok((l, r)) => rest.extend([l, r]), // (the right one first, so the terms come backwards)
            Err(term) => terms.push(term),
        }
    }
    terms.reverse();
    terms.into_iter()
}

/// `terms` in order, two halves joined at each level.
pub fn balanced<T>(terms: &mut dyn ExactSizeIterator<Item = T>, join: &dyn Fn(T, T) -> T) -> T {
    fn half<T>(terms: &mut dyn ExactSizeIterator<Item = T>, n: usize, join: &dyn Fn(T, T) -> T) -> T {
        if n < 2 {
            return terms.next().expect("a term");
        }
        let left = half(terms, n - n / 2, join);
        join(left, half(terms, n / 2, join))
    }
    let n = terms.len();
    half(terms, n, join)
}

fn nothing() -> SetExpr { SetExpr::Values(Values { explicit_row: false, value_keyword: false, rows: vec![] }) }

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parsed::generic;

    /// A test's threads have a small stack, and an unoptimized build's walks large frames: a deep tree is walked on a big one.
    fn on_a_big_stack(test: impl FnOnce() + Send + 'static) { std::thread::Builder::new().stack_size(256 << 20).spawn(test).unwrap().join().unwrap() }

    fn many(n: usize, term: impl Fn(usize) -> String, by: &str) -> String { (0..n).map(term).collect::<Vec<_>>().join(by) }

    /// The deepest an expression of a statement is, each its own level.
    fn deep(sql: &str) -> usize {
        struct Deep(usize, usize);
        impl VisitorMut for Deep {
            type Break = ();
            fn pre_visit_expr(&mut self, _: &mut Expr) -> ControlFlow<()> {
                self.0 += 1;
                self.1 = self.1.max(self.0);
                ControlFlow::Continue(())
            }
            fn post_visit_expr(&mut self, _: &mut Expr) -> ControlFlow<()> {
                self.0 -= 1;
                ControlFlow::Continue(())
            }
        }
        let mut d = Deep(0, 0);
        let _ = crate::walk::visit_mut(&mut generic(sql).unwrap(), &mut d);
        d.1
    }

    #[test]
    fn a_long_chain_of_ors_or_unions_is_shallow_and_prints_as_written() {
        let ors = format!("SELECT * FROM t WHERE {}", many(20_000, |i| format!("(a = {i} AND b = 'x')"), " OR "));
        assert!(deep(&ors) < 25, "{}", deep(&ors));
        let mixed = format!("SELECT * FROM t WHERE a = 1 AND b = 2 OR {} AND c", many(100, |i| format!("a = {i}"), " OR "));
        let unions = many(20_000, |i| format!("SELECT {i}"), " UNION ALL ");
        let two = format!("{} UNION {} EXCEPT SELECT 2 UNION ALL SELECT 3", many(200, |i| format!("SELECT {i}"), " UNION ALL "), many(200, |i| format!("SELECT {i}"), " UNION "));
        for sql in [&ors, &mixed, &unions, &two] {
            let tree = generic(sql).unwrap();
            assert_eq!(tree[0].to_string(), **sql);
            assert_eq!(generic(&tree[0].to_string()).unwrap(), tree, "its print is it again");
        }
        // (one regrouped, its terms moved, is the text's own parse too, as the engine takes it: `parsed::keep`)
        for n in [3, LONG - 1, LONG, LONG + 1, 1000, 20_000] {
            for sql in [
                format!("SELECT * FROM t WHERE x = 1 AND a IS DISTINCT FROM b OR {}", many(n, |i| format!("a = {i}"), " OR ")),
                format!("SELECT * FROM t WHERE {} OR a IS DISTINCT FROM b AND c OR {}", many(n, |i| format!("a = {i}"), " OR "), many(n, |i| format!("doc ->> 'a' = '{i}'"), " OR ")),
            ] {
                let mut tree = generic(&sql).unwrap();
                assert!(crate::grouping::regroup(&mut tree));
                assert_eq!(generic(&tree[0].to_string()).unwrap(), tree, "{n} terms");
            }
        }
        // (a short chain is as sqlparser parses it)
        let short = format!("SELECT {}", many(LONG, |i| format!("a = {i}"), " OR "));
        assert_eq!(deep(&short), LONG + 1);
    }

    #[test]
    fn a_tree_too_deep_is_refused_and_one_at_the_edge_is_not() {
        on_a_big_stack(|| {
            let refused = |sql: &str| generic(sql).err().map(|e| crate::codes::of(&anyhow::Error::from(e)));
            let sum = |n: usize| format!("SELECT {} FROM t", many(n, |_| "x".into(), " + "));
            assert_eq!(refused(&sum(DEEPEST)), None);
            assert_eq!(refused(&sum(DEEPEST + 2)).as_deref(), Some("54001"));
            assert_eq!(refused(&sum(1_000_000)).as_deref(), Some("54001"));
            assert_eq!(refused(&format!("SELECT x{}", "::int".repeat(1500))).as_deref(), Some("54001"));
            assert_eq!(refused(&format!("SELECT * FROM t WHERE {}", many(3000, |i| format!("a <> {i}"), " AND "))).as_deref(), Some("54001"));
            assert_eq!(refused(&format!("SELECT * FROM t WHERE NOT ({})", many(3000, |i| format!("a = {i}"), " OR "))).as_deref(), Some("54001"));
            // (one chain at the end of another: the two add up)
            assert_eq!(refused(&format!("SELECT f({}) FROM t", many(1500, |_| "x".into(), " + ")).replace("f(x", &format!("f(({})", many(1500, |_| "y".into(), " + ")))).as_deref(), Some("54001"));
            assert_eq!(refused(&many(3000, |i| format!("SELECT {i}"), " EXCEPT ")).as_deref(), Some("54001"));
        });
    }
}
