//! The walk of a statement's scopes, a query at a time: a WITH's queries first, then the body: a select's FROM, its items from
//! the left (each join's sides), then all that reads it; a set operation's terms; a subquery as a query of its own. What the
//! items show, and what reads them, is the walk's user's: the methods without a body. `using::Rewrite` is one.
use datafusion::sql::sqlparser::ast::{self, Cte, Join, OrderBy, OrderByExpr, OrderByKind, Query, Select, SetExpr, SetQuantifier, Statement, TableAlias, TableFactor, TableWithJoins};

/// A column of a relation: its name ("" for an expression, which has none here), and its type's (`type_names`; "" where it
/// isn't known here).
pub(crate) type Col = (String, String);

/// What is in scope at the walk's place.
pub(crate) struct State<S> {
    /// The CTEs in scope, innermost last.
    pub(crate) ctes: Vec<(String, Option<Vec<Col>>)>,
    /// What each select around this place shows, innermost last: a subquery reads the FROMs around it too.
    pub(crate) scopes: Vec<Vec<S>>,
}

/// A walk of a statement's scopes, a query at a time (`state` is what it keeps).
pub(crate) trait Scopes: crate::friendly::Names + Sized {
    /// What one item of a FROM shows.
    type Shown: Clone;
    fn state(&mut self) -> &mut State<Self::Shown>;
    /// A relation whose columns aren't known.
    fn untold(&self) -> Self::Shown;
    /// A select, and its query's ORDER BY: its FROM first, then all that reads it. Its columns, where they are known.
    fn select(&mut self, s: &mut Select, order: &mut [OrderByExpr]) -> Option<Vec<Col>>;
    /// Every factor but a query's and a nested join: its arguments read the items `before` it.
    fn table(&mut self, f: &mut TableFactor, before: &[Self::Shown]) -> Vec<Self::Shown>;
    /// A new alias (a WITH query's, a subquery's, a nested join's, a table's), before it is shown: its name and columns as written.
    fn named(&mut self, _: &mut TableAlias) {}
    /// What a query's ORDER BY reads as the answer of a set operation or of a query in parentheses: `cols`, where they are known.
    fn answer(&self, _: &Option<Vec<Col>>) -> Self::Shown { self.untold() }
    /// The columns of a set operation of a side with the columns `first` and of `right`, with `then`: the first side's, and BY
    /// NAME those that only the second has after them.
    fn united(&mut self, _: &mut SetExpr, by_name: bool, first: Option<Vec<Col>>, then: Option<Vec<Col>>) -> Option<Vec<Col>> {
        let mut cols = first?;
        if by_name {
            let more: Vec<Col> = then?.into_iter().filter(|(c, _)| !cols.iter().any(|(a, _)| a == c)).collect();
            cols.extend(more);
        }
        Some(cols)
    }
    /// A subquery's rows, under its alias.
    fn derived(&mut self, alias: Option<&TableAlias>, cols: Option<Vec<Col>>) -> Self::Shown;
    /// A nested join's items, under its alias.
    fn nested(&mut self, alias: &TableAlias, shown: Vec<Self::Shown>) -> Self::Shown;
    /// What two sides show once joined.
    fn join(&mut self, left: Vec<Self::Shown>, right: Vec<Self::Shown>, j: &mut Join) -> Vec<Self::Shown>;
    /// Pushes a CTE, under its name and its columns.
    fn cte(&mut self, alias: &TableAlias, cols: Option<Vec<Col>>);
    /// A write under a WITH (`WITH t AS (…) INSERT INTO …`). Its RETURNING's columns, where they are known.
    fn write(&mut self, s: &mut Statement) -> Option<Vec<Col>> {
        self.reads(s);
        None
    }
    /// Notes that the walk wrote something.
    fn changed(&mut self);
    /// Runs `walk`, one query's: what its user keeps for a query, it puts back here.
    fn within<T>(&mut self, walk: impl FnOnce(&mut Self) -> T) -> T { walk(self) }
    /// Every name in `node`, as the walk's user reads it (`Names`), which walks a subquery as a query of its own (`query`).
    fn reads<N: ast::VisitMut>(&mut self, node: &mut N) {
        if crate::friendly::read_names(node, self) {
            self.changed();
        }
    }

    /// Walks a query, and gives its columns.
    fn query(&mut self, q: &mut Query) -> Option<Vec<Col>> { self.query_of(q, None) }

    /// `query`; `itself`: the name a recursive CTE's own query reads it by.
    fn query_of(&mut self, q: &mut Query, itself: Option<&TableAlias>) -> Option<Vec<Col>> {
        self.within(|s| {
            let outside = s.state().ctes.len();
            if let Some(with) = &mut q.with {
                for Cte { alias, query, .. } in &mut with.cte_tables {
                    s.named(alias);
                    let cols = s.query_of(query, with.recursive.then_some(&*alias));
                    s.cte(alias, cols);
                }
            }
            let order: &mut [OrderByExpr] = match &mut q.order_by {
                Some(OrderBy { kind: OrderByKind::Expressions(terms), .. }) => terms.as_mut_slice(),
                _ => &mut [],
            };
            let cols = s.body(&mut q.body, order, itself);
            if let Some(limit) = &mut q.limit_clause {
                s.reads(limit);
            }
            s.state().ctes.truncate(outside);
            cols
        })
    }

    fn body(&mut self, body: &mut SetExpr, order: &mut [OrderByExpr], itself: Option<&TableAlias>) -> Option<Vec<Col>> {
        if let SetExpr::Select(s) = body {
            return self.select(s, order);
        }
        let cols = match body {
            SetExpr::Query(q) => self.query_of(q, itself),
            SetExpr::SetOperation { left, right, set_quantifier, .. } => {
                let by_name = matches!(set_quantifier, SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName);
                let cols = self.body(left, &mut [], None);
                if let Some(alias) = itself {
                    self.cte(alias, cols.clone()); // (the terms after its first read it, by that one's columns)
                }
                let then = self.body(right, &mut [], None);
                self.united(right, by_name, cols, then)
            }
            SetExpr::Values(v) => {
                self.reads(v);
                Some((1..=v.rows.first().map_or(0, |row| row.len())).map(|i| (format!("column{i}"), String::new())).collect())
            }
            SetExpr::Insert(s) | SetExpr::Update(s) | SetExpr::Delete(s) | SetExpr::Merge(s) => self.write(s),
            _ => None,
        };
        // (the ORDER BY of a UNION, or of a query in parentheses, reads the answer's own columns)
        let answer = self.answer(&cols);
        self.state().scopes.push(vec![answer]);
        order.iter_mut().for_each(|o| self.reads(o));
        self.state().scopes.pop();
        cols
    }

    /// What one item of a FROM shows, its joins made from the left; `before` is what the items before it show, which a
    /// LATERAL reads.
    fn joined(&mut self, t: &mut TableWithJoins, before: &[Self::Shown]) -> Vec<Self::Shown> {
        let mut left = self.factor(&mut t.relation, before);
        for j in &mut t.joins {
            let right = self.factor(&mut j.relation, &[before, &left[..]].concat());
            left = self.join(left, right, j);
        }
        left
    }

    /// Whether a FROM's subquery sees the items before it with no LATERAL too: after all that is around the query.
    fn sees_before(&self) -> bool { false }
    /// Sees each item of a FROM before it is walked.
    fn enter(&mut self, _: &mut TableFactor) {}

    /// What one item of a FROM shows: a subquery's rows and a nested join's, and each other factor by `table`. `before` is what
    /// the items before it show, which a LATERAL reads.
    fn factor(&mut self, f: &mut TableFactor, before: &[Self::Shown]) -> Vec<Self::Shown> {
        self.enter(f);
        match f {
            TableFactor::Derived { lateral, subquery, alias, .. } => {
                let at = if *lateral { Some(self.state().scopes.len()) } else { self.sees_before().then_some(0) };
                if let Some(at) = at {
                    self.state().scopes.insert(at, before.to_vec());
                }
                let cols = Scopes::query(self, subquery);
                if let Some(at) = at {
                    self.state().scopes.remove(at);
                }
                if let Some(alias) = alias.as_mut() {
                    self.named(alias);
                }
                vec![self.derived(alias.as_ref(), cols)]
            }
            TableFactor::NestedJoin { table_with_joins, alias } => {
                let shown = self.joined(table_with_joins, before);
                match alias {
                    None => shown,
                    Some(alias) => {
                        self.named(alias);
                        vec![self.nested(alias, shown)]
                    }
                }
            }
            other => self.table(other, before),
        }
    }
}
