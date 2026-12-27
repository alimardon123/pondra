//! How deep a statement's tree goes. A chain of operators parses to a tree as deep as it is long, and each walk of it, the
//! planner's and the evaluator's too, goes that deep: a few thousand terms, which programs do write, overflowed a worker's
//! stack, and that ends the process. So every parse is `settled`: a long chain of ORs, or of UNIONs, whose order of
//! grouping changes nothing, is held as a balanced tree (5,000 terms are 13 deep), and a tree that stays too deep
//! (`x + x + …`, casts of casts) is refused, as Postgres refuses one past its own depth (54001). A balanced tree prints as
//! the chain it was written as, whose parse is balanced again the same way.
//! What the front writes may be deeper than what it read (`x ^ 2 ^ 2 …` is a call in a call, a function's body stands in the
//! call of another), so a tree is held to the same limit again when a function is written into it, and before it is planned.
//! A recursive CTE's last arm stays apart: it is the right side of the top union, which the planner takes as the recursive term,
//! so only the arms before it are regrouped.
use datafusion::sql::parser::{CopyToSource, CopyToStatement, Statement as Theirs};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, Expr, Query, SetExpr, SetOperator, SetQuantifier, UnaryOperator, Value, Values, VisitorMut};
use datafusion::sql::sqlparser::parser::ParserError;
use std::ops::ControlFlow;

/// The longest chain left as it is parsed.
pub const LONG: usize = 64;
/// How deep a tree may go, an operator one level (`weight`), and how many set operations of different kinds may follow each
/// other. A release build's 8 MB stack held 2,500 operators, 1,000 of a cast or an `IS` test, 1,000 of JSON's, 590 calls and
/// 1,500 sets (12-22, 12-27). A chain of ANDs counts whole: DataFusion takes a filter's apart and chains them again.
const DEEPEST: (usize, usize) = (2000, 1000);
/// The same on a machine of one loop, a page: its stack is an eighth of that, and held 620, 220 and 140.
const DEEPEST_ON_A_LOOP: (usize, usize) = (400, 100);

/// What is too deep in a tree of functions, CASEs, lists or subqueries.
const CALLS: &str = "calls";

/// What a refusal's words start with, Postgres's (`codes.rs` reads it).
pub(crate) const REFUSED: &str = "stack depth limit exceeded";

/// The chains of a tree that was put together otherwise than its text parses (`grouping`), as `settle` holds them.
pub(crate) fn rechain<V: ast::VisitMut>(tree: &mut V) { let _ = crate::walk::visit_mut(tree, &mut Settle::to((usize::MAX, usize::MAX))); }

/// A tree as the front holds it (above); an error for one too deep to run.
pub fn settle<V: ast::VisitMut>(tree: &mut V) -> Result<(), ParserError> {
    let mut settle = Settle::to(deepest());
    let _ = crate::walk::visit_mut(tree, &mut settle);
    settle.too_deep.map_or(Ok(()), |(what, most)| Err(refusal(what, most)))
}

fn deepest() -> (usize, usize) { if crate::machine::process().one_loop() { DEEPEST_ON_A_LOOP } else { DEEPEST } }

fn refusal(what: &str, most: usize) -> ParserError {
    let write = if what == CALLS { "name the inner ones in a WITH" } else { "write a long list as IN (…) or VALUES" };
    ParserError::ParserError(format!("{REFUSED}: a statement nests more than {most} {what} deep; {write}"))
}

/// An error for a left side too deep to be copied, which is what a hook of the parser does with it at each `^` or `#`
/// (`dialect::Fallback`), before `settle` has the whole.
pub(crate) fn copied(left: &Expr) -> Result<(), ParserError> {
    struct Deep(usize, usize);
    fn level(e: &Expr) -> usize { if matches!(e, Expr::Function(_)) { CALL } else { 1 } }
    impl ast::Visitor for Deep {
        type Break = ();
        fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            self.0 += level(e);
            if self.0 > self.1 { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        }
        fn post_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            self.0 -= level(e);
            ControlFlow::Continue(())
        }
    }
    let most = deepest().0;
    match crate::walk::visit(left, &mut Deep(0, most)).is_break() {
        true => Err(refusal(CALLS, most / CALL)),
        false => Ok(()),
    }
}

/// `settle` on a statement DataFusion's own parser made.
pub fn settle_theirs(stmt: &mut Theirs) -> Result<(), ParserError> {
    match stmt {
        Theirs::Statement(s) => settle(s.as_mut()),
        Theirs::Explain(e) => settle_theirs(&mut e.statement),
        Theirs::CopyTo(CopyToStatement { source: CopyToSource::Query(q), .. }) => settle(q.as_mut()),
        _ => Ok(()),
    }
}

/// Whether a text may parse to a tree `settle` changes or refuses: a chain of `LONG` takes at least three characters a term.
pub fn may_be_long(sql: &str) -> bool { sql.len() > 3 * LONG }

#[derive(Default)]
struct Settle {
    deepest: usize,
    most_sets: usize,
    /// How deep the expression being visited is, and for each around it its weight and whether it is an OR.
    depth: usize,
    around: Vec<(usize, bool)>,
    /// How many expressions down the left side the last count has covered: the walk goes there first.
    counted: usize,
    /// What is too deep, and how deep it may be. The walk goes on, and takes each such chain apart: a tree too deep to walk
    /// is too deep to drop.
    too_deep: Option<(&'static str, usize)>,
}

impl Settle {
    fn to((deepest, most_sets): (usize, usize)) -> Self { Settle { deepest, most_sets, ..Default::default() } }

    /// `e` is too deep in the tree, or the chain at its left, each level of `weight`: said of the first one met.
    fn refuse(&mut self, e: &mut Expr, weight: usize) {
        self.too_deep.get_or_insert((if weight == CALL { CALLS } else { "operators" }, self.deepest / weight.max(1)));
        while let Some(x) = left(e) {
            *e = std::mem::replace(x, Expr::value(Value::Null));
        }
        *e = Expr::value(Value::Null); // (a call has no left side: what is in it isn't walked on)
    }

    /// The set operations of one query's body: a chain of more than `longest` UNIONs of one kind is regrouped as a balanced
    /// tree, and a chain of too many set operations is cut short and refused.
    fn sets(&mut self, body: &mut SetExpr, longest: usize) {
        let mut sets = vec![body];
        while let Some(s) = sets.pop() {
            if let SetExpr::SetOperation { op: op @ SetOperator::Union, set_quantifier: every @ (SetQuantifier::All | SetQuantifier::Distinct | SetQuantifier::None), .. } = &*s {
                let (op, every) = (*op, *every);
                let same = |s: &SetExpr| matches!(s, SetExpr::SetOperation { op: o, set_quantifier: q, .. } if *o == op && *q == every);
                if chained(&*s, |s| left_set(s).filter(|_| same(s))).nth(longest).is_some() {
                    let mut arms = split(std::mem::replace(s, nothing()), |s| match s {
                        SetExpr::SetOperation { left, right, .. } if same(&s) => Ok((*left, *right)),
                        s => Err(s),
                    });
                    *s = balanced(&mut arms, &|l, r| SetExpr::SetOperation { op, set_quantifier: every, left: Box::new(l), right: Box::new(r) });
                }
            }
            if chained(&*s, left_set).nth(self.most_sets).is_some() {
                while let SetExpr::SetOperation { left, .. } = std::mem::replace(s, nothing()) {
                    *s = *left;
                }
                self.too_deep = Some(("set operations", self.most_sets));
            }
            if let SetExpr::SetOperation { left, right, .. } = s {
                sets.extend([&mut **left, &mut **right]);
            }
        }
    }
}

impl VisitorMut for Settle {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if ors(e).is_some() && !self.around.last().is_some_and(|(_, or)| *or) {
            chain_ors(e);
        }
        // (NOT of ORs is planned as ANDs of NOTs)
        if let Expr::UnaryOp { op: UnaryOperator::Not, expr } = &*e {
            let mut ors = &**expr;
            while let Expr::Nested(x) = ors {
                ors = x;
            }
            if terms(ors).0 > self.deepest {
                self.refuse(e, 1);
            }
        }
        let own = weight(e);
        match self.counted.checked_sub(1) {
            Some(left) => self.counted = left,
            None => {
                let (mut n, mut deep, mut at) = (0, own, &mut *e);
                while let Some(x) = left(at) {
                    (n, deep, at) = (n + 1, deep + weight(x), x);
                }
                self.counted = n;
                if self.depth + deep > self.deepest {
                    self.refuse(e, own);
                    self.counted = 0;
                }
            }
        }
        let own = weight(e); // (its left side may be gone)
        self.depth += own;
        self.around.push((own, ors(e).is_some()));
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &mut Expr) -> ControlFlow<()> {
        self.depth -= self.around.pop().map_or(0, |(weight, _)| weight);
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        // (a recursive CTE's left side is regrouped first, when it has more than LONG arms, so that the chain from the top
        // below is never longer than LONG: its last arm stays the top union's right side, which the planner reads as the
        // recursive term; a left of LONG arms or fewer is left as it is)
        if let Some(with) = q.with.as_mut().filter(|w| w.recursive) {
            for cte in with.cte_tables.iter_mut() {
                if let SetExpr::SetOperation { left, .. } = &mut *cte.query.body {
                    self.sets(left, LONG - 1);
                }
            }
        }
        self.sets(&mut *q.body, LONG);
        ControlFlow::Continue(())
    }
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
fn left(e: &mut Expr) -> Option<&mut Expr> {
    use Expr as X;
    match e {
        X::BinaryOp { left: x, .. } | X::AnyOp { left: x, .. } | X::AllOp { left: x, .. } | X::IsDistinctFrom(x, _) | X::IsNotDistinctFrom(x, _) => Some(x),
        X::IsNull(x) | X::IsNotNull(x) | X::IsTrue(x) | X::IsFalse(x) | X::IsNotTrue(x) | X::IsNotFalse(x) | X::IsUnknown(x) | X::IsNotUnknown(x) => Some(x),
        X::Between { expr: x, .. } | X::Like { expr: x, .. } | X::ILike { expr: x, .. } | X::SimilarTo { expr: x, .. } | X::RLike { expr: x, .. } => Some(x),
        X::InList { expr: x, .. } | X::InSubquery { expr: x, .. } | X::InUnnest { expr: x, .. } | X::IsNormalized { expr: x, .. } => Some(x),
        X::Cast { expr: x, .. } | X::Collate { expr: x, .. } | X::AtTimeZone { timestamp: x, .. } => Some(x),
        X::MemberOf(m) => Some(&mut m.value),
        _ => None,
    }
}

/// What a call takes of the stack, in operators (`weight`).
const CALL: usize = 5;

/// What a level takes of the stack as it is planned and run, in operators: `x + 1` one, a cast or a test two, an operator that is
/// planned as a call (JSON's, and `*` and `/` of an interval) three, a call, a CASE, a list or a subquery `CALL`, a name or a value none.
fn weight(e: &mut Expr) -> usize {
    use BinaryOperator as O;
    use Expr as X;
    match &*e {
        // (`j - 'key'` is JSON's; which of the two `a - b` is, its columns say)
        X::BinaryOp { op: O::Minus, right, .. } => if matches!(&**right, X::Value(v) if matches!(v.value, Value::Number(..))) { 1 } else { 3 },
        X::BinaryOp { op: O::Plus | O::StringConcat | O::And | O::Or | O::Xor | O::BitwiseAnd | O::BitwiseOr, .. } => 1,
        X::BinaryOp { op: O::Eq | O::NotEq | O::Lt | O::LtEq | O::Gt | O::GtEq | O::Spaceship, .. } => 1,
        X::BinaryOp { .. } => 3,
        X::Identifier(_) | X::CompoundIdentifier(_) | X::Value(_) | X::TypedString(_) | X::Interval(_) | X::Wildcard(_) | X::QualifiedWildcard(..) => 0,
        X::Nested(_) | X::UnaryOp { .. } => 2,
        _ => if left(e).is_some() { 2 } else { CALL },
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
    fn a_recursive_ctes_last_arm_stays_the_right_side_of_the_top_union() {
        on_a_big_stack(|| {
            for union in [" UNION ALL ", " UNION "] {
                for n in [63, 64, 65, 70, 1000] {
                    let sql = format!("WITH RECURSIVE r (n) AS ({}{union}SELECT n + 1 FROM r WHERE n < 100) SELECT count(*) FROM r", many(n, |i| format!("SELECT {i}"), union));
                    let tree = generic(&sql).unwrap();
                    assert_eq!(tree[0].to_string(), sql, "{n}");
                    let body = match &tree[0] {
                        ast::Statement::Query(q) => &q.with.as_ref().unwrap().cte_tables[0].query.body,
                        other => panic!("{n}: {other}"),
                    };
                    match &**body {
                        SetExpr::SetOperation { right, .. } => assert_eq!(right.to_string(), "SELECT n + 1 FROM r WHERE n < 100", "{n}"),
                        other => panic!("{n}: {other}"),
                    }
                    assert_eq!(generic(&tree[0].to_string()).unwrap(), tree, "{n}: its print is it again");
                }
            }
        });
    }

    #[test]
    fn a_tree_too_deep_is_refused_and_one_at_the_edge_is_not() {
        on_a_big_stack(|| {
            let refused = |sql: &str| generic(sql).err().map(|e| crate::codes::of(&anyhow::Error::from(e)));
            let sum = |n: usize| format!("SELECT {} FROM t", many(n, |_| "x".into(), " + "));
            assert_eq!(refused(&sum(DEEPEST.0)), None);
            assert_eq!(refused(&sum(DEEPEST.0 + 2)).as_deref(), Some("54001"));
            assert_eq!(refused(&sum(1_000_000)).as_deref(), Some("54001"));
            assert_eq!(refused(&format!("SELECT x{}", "::int".repeat(1500))).as_deref(), Some("54001"));
            assert_eq!(refused(&format!("SELECT * FROM t WHERE {}", many(3000, |i| format!("a <> {i}"), " AND "))).as_deref(), Some("54001"));
            assert_eq!(refused(&format!("SELECT * FROM t WHERE NOT ({})", many(3000, |i| format!("a = {i}"), " OR "))).as_deref(), Some("54001"));
            // (what is planned as a call takes more of the stack, and a call, which only the front writes so deep, the most)
            assert_eq!(refused(&format!("SELECT j{}", " -> 'a'".repeat(600))), None);
            assert_eq!(refused(&format!("SELECT j{}", " - 'a'".repeat(700))).as_deref(), Some("54001"));
            assert_eq!(refused(&format!("SELECT i{}", " * 2".repeat(700))).as_deref(), Some("54001"));
            let settled = |n: usize| {
                let mut calls = (0..n).fold(Expr::value(Value::Null), |x, _| Expr::Extract { field: ast::DateTimeField::Day, syntax: ast::ExtractSyntax::From, expr: Box::new(x) });
                settle(&mut calls).map_err(|e| e.to_string())
            };
            assert_eq!(settled(DEEPEST.0 / CALL), Ok(()));
            assert!(settled(DEEPEST.0 / CALL + 1).is_err_and(|e| e.contains("more than 400 calls deep") && e.contains("in a WITH")));
            assert!(settled(20_000).is_err_and(|e| e.contains("more than 400 calls deep"))); // (the first said, not what is in it)
            // (one chain at the end of another: the two add up)
            assert_eq!(refused(&format!("SELECT f({}) FROM t", many(1500, |_| "x".into(), " + ")).replace("f(x", &format!("f(({})", many(1500, |_| "y".into(), " + ")))).as_deref(), Some("54001"));
            assert_eq!(refused(&many(3000, |i| format!("SELECT {i}"), " EXCEPT ")).as_deref(), Some("54001"));
            // (each kind of chain; two at once, each taken apart; and what DataFusion's own parser made)
            for after in [" IS NULL", " AT TIME ZONE 'UTC'", " LIKE 'x'", " IN (1)", " RLIKE 'x'", " IS NORMALIZED", " = ANY (a)", " BETWEEN 1 AND 2"] {
                assert_eq!(refused(&format!("SELECT x{}", after.repeat(1500))).as_deref(), Some("54001"), "{after}");
            }
            let (deep, many_ors) = (many(200_000, |_| "x".into(), " + "), many(20_000, |i| format!("a = {i}"), " OR "));
            assert_eq!(refused(&format!("SELECT {deep}, {deep}")).as_deref(), Some("54001"));
            let theirs = |sql: &str| settle_theirs(datafusion::sql::parser::DFParser::parse_sql(sql).unwrap().front_mut().unwrap()).is_err();
            for (sql, too_deep) in [(&deep, true), (&many_ors, false)] {
                for around in [format!("SELECT {sql} FROM t"), format!("EXPLAIN SELECT {sql} FROM t"), format!("COPY (SELECT {sql} FROM t) TO 'x.csv'")] {
                    assert_eq!(theirs(&around), too_deep, "{}", &around[..30]);
                }
            }
        });
    }
}
