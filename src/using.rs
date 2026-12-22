//! The one column a join makes of two (`JOIN … USING (k)`, NATURAL JOIN), as Postgres reads its bare name: the left side's
//! where the join keeps every row of the left or only matches (INNER, LEFT), the right's for a RIGHT join, and the first
//! that isn't NULL for a FULL one, `COALESCE(l.k, r.k)`; and in `*` it stands once, first.
//!
//! DataFusion keeps both sides' columns and reads the bare name as the left's, which is NULL in a row only the right side
//! has; in a WHERE, or past a second join by the same name, it refuses the name as ambiguous. So the front writes the name
//! as the column it is, before anything is planned (`Rewrite`): `k` is `l.k`, `r.k` or the COALESCE wherever a query can
//! write it, and a join whose own key is such a column says so in an ON. An INNER or LEFT join's is a plain column, so its
//! plan is the one `l.k` has: a filter on it reaches both scans. A name that isn't a join's is left as it is, with
//! what it refuses.
use datafusion::sql::sqlparser::ast::{
    self, BinaryOperator, Cte, Distinct, ExcludeSelectItem, Expr, Ident, JoinConstraint, JoinOperator, ObjectName, OrderBy, OrderByExpr, OrderByKind, Query, ReplaceSelectItem, Select,
    SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement, TableAlias, TableFactor, TableWithJoins, Visitor, VisitorMut, WildcardAdditionalOptions,
};
use std::collections::HashSet;
use std::ops::ControlFlow;

use crate::friendly::lambda_params;
use crate::pg_trace::{by_names, excluded, Known};
use crate::rules::alter::ident_for;
use crate::text::{ident, object};

/// The front's look (`passes.rs`): a join by its columns' names.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "using.joins", order: 75, words: vec!["using", "natural"], marks: vec![], literals: false, run: crate::passes::Run::Wants(wanted) }
}

fn wanted(sql: &str) -> bool {
    static BY_NAMES: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)\bnatural\b|\bjoin\b[\s\S]*\busing\b").expect("a regex"));
    BY_NAMES.is_match(sql)
}

/// The front's tree pass (`front::Trees`), once `friendly`'s has written its own forms out (GROUP BY ALL's columns, `*`'s
/// options), and before a rollup is looked for.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "using.rewrite", order: 70, looks: &["using.joins"], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, anyhow::Result<bool>> {
    Box::pin(async move {
        let mut changed = false;
        for s in stmts.iter_mut() {
            if !crate::friendly::kept_text(s) && looks(s) {
                // (its columns named as they are written, as a text no pass changes has them: `k + 1` twice, `k::TEXT`)
                changed |= !facts.expands() && crate::expander::names_apart(std::slice::from_mut(s));
                let known = crate::pg_trace::known(front, s).await;
                changed |= rewrite(s, &known);
            }
        }
        Ok(changed)
    })
}

/// Whether a select of `s` joins by names, which asks the catalog nothing.
fn looks(s: &Statement) -> bool {
    struct Look;
    impl Visitor for Look {
        type Break = ();
        fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<()> { if s.from.iter().any(shares) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) } }
    }
    crate::walk::visit(s, &mut Look).is_break()
}

/// Writes each name a join makes of two columns as the column it is, over the relations `known` describes. Whether any was.
fn rewrite(s: &mut Statement, known: &Known) -> bool {
    let mut r = Rewrite { known, ctes: vec![], scopes: vec![], made: 0, changed: false };
    r.reads(s);
    r.changed
}

/// Which side's column a join's shared name is.
#[derive(Clone, Copy, PartialEq)]
enum Whose {
    Left,
    Right,
    /// The first that isn't NULL (FULL).
    Both,
    /// The left's own columns are all the join shows (SEMI, ANTI).
    Kept,
}

/// A join's side and its condition. None: a join read by other rules (ASOF's are `asof.rs`'s).
fn sides(op: &mut JoinOperator) -> Option<(Whose, &mut JoinConstraint)> {
    use JoinOperator as Op;
    match op {
        Op::Join(c) | Op::Inner(c) | Op::CrossJoin(c) | Op::Left(c) | Op::LeftOuter(c) => Some((Whose::Left, c)),
        Op::Right(c) | Op::RightOuter(c) => Some((Whose::Right, c)),
        Op::FullOuter(c) => Some((Whose::Both, c)),
        Op::Semi(c) | Op::LeftSemi(c) | Op::Anti(c) | Op::LeftAnti(c) => Some((Whose::Kept, c)),
        _ => None,
    }
}

/// Whether a join of `t`, or of one in parentheses in it, is by names.
fn shares(t: &TableWithJoins) -> bool {
    let nested = |f: &TableFactor| matches!(f, TableFactor::NestedJoin { table_with_joins, .. } if shares(table_with_joins));
    nested(&t.relation) || t.joins.iter().any(|j| by_names(&j.join_operator) || nested(&j.relation))
}

/// What a FROM shows, an item each, in the order `*` has them.
#[derive(Clone)]
enum Shown {
    /// A name a join made one column, and the columns it is the first non-NULL of.
    Shared(String, Vec<Expr>),
    Own(Relation),
}

/// A relation of a FROM.
#[derive(Clone)]
struct Relation {
    /// What its columns are qualified by: its alias, or its name as the FROM has it. Empty: none that can be written.
    name: Vec<Ident>,
    /// None: they aren't known here (a file, a function's rows).
    cols: Option<Vec<String>>,
    /// Its columns a join shares, which are its own only by its name (`l.k`).
    shared: Vec<String>,
}

/// A relation nothing is known of, not even a name: a bare name that no other has may be its column, and is left as it is.
fn untold() -> Shown { relation(vec![], None, None) }

fn relation(name: Vec<Ident>, alias: Option<&TableAlias>, cols: Option<Vec<String>>) -> Shown {
    Shown::Own(match alias {
        Some(a) => Relation { name: vec![a.name.clone()], cols: renamed(cols, a), shared: vec![] },
        None => Relation { name, cols, shared: vec![] },
    })
}

/// `cols` under the names an alias gives the first of them (`AS x(a, b)`): all there are of a relation whose own aren't known.
fn renamed(cols: Option<Vec<String>>, alias: &TableAlias) -> Option<Vec<String>> {
    let given = alias.columns.iter().map(|c| ident(&c.name));
    match cols {
        Some(cols) => Some(given.chain(cols.into_iter().skip(alias.columns.len())).collect()),
        None => (!alias.columns.is_empty()).then(|| given.collect()),
    }
}

/// Where a bare name is found among what a FROM shows.
enum Found {
    At(usize),
    /// In none that is known, and one relation's columns aren't: it is that one's, or nobody's.
    Maybe(usize),
    /// In two (Postgres refuses it as ambiguous), or in one of several that aren't known.
    Untold,
    No,
}

fn find(shown: &[Shown], name: &str) -> Found {
    let (mut at, mut maybe) = (vec![], vec![]);
    for (i, s) in shown.iter().enumerate() {
        match s {
            Shown::Shared(k, _) if k == name => at.push(i),
            Shown::Own(r) if !r.shared.iter().any(|k| k == name) => match &r.cols {
                Some(cols) if cols.iter().any(|c| c == name) => at.push(i),
                Some(_) => {}
                None => maybe.push(i),
            },
            _ => {}
        }
    }
    match (&at[..], &maybe[..]) {
        ([i], _) => Found::At(*i),
        ([], [i]) if matches!(&shown[*i], Shown::Own(r) if !r.name.is_empty()) => Found::Maybe(*i),
        ([], []) => Found::No,
        _ => Found::Untold,
    }
}

/// The columns a join's key `name` is read from on one side of it, and whether a join before shared it already. That side
/// shows it no longer: the join does, first.
fn take(side: &mut Vec<Shown>, name: &str) -> Option<(Vec<Expr>, bool)> {
    let (Found::At(i) | Found::Maybe(i)) = find(side, name) else { return None };
    match &mut side[i] {
        Shown::Own(r) if r.name.is_empty() => None,
        Shown::Own(r) => {
            r.shared.push(name.to_string());
            Some((vec![Expr::CompoundIdentifier(r.name.iter().cloned().chain([ident_for(name)]).collect())], false))
        }
        Shown::Shared(_, values) => {
            let values = std::mem::take(values);
            side.remove(i);
            Some((values, true))
        }
    }
}

/// The first non-NULL of `columns`: the column itself where there is one.
fn value(columns: &[Expr]) -> Expr {
    match columns {
        [column] => column.clone(),
        columns => crate::text::function("COALESCE", columns.to_vec()),
    }
}

fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr { Expr::BinaryOp { left: Box::new(left), op, right: Box::new(right) } }

/// The names of the columns `*` gives, in its order. None: a relation's aren't known.
fn columns(shown: &[Shown]) -> Option<Vec<String>> {
    let mut all = vec![];
    for s in shown {
        match s {
            Shown::Shared(k, _) => all.push(k.clone()),
            Shown::Own(r) => all.extend(r.cols.as_ref()?.iter().filter(|c| !r.shared.contains(c)).cloned()),
        }
    }
    Some(all)
}

/// The name of one part that `n` is.
fn single(n: &ObjectName) -> Option<String> {
    match &n.0[..] {
        [part] => part.as_ident().map(ident),
        _ => None,
    }
}

/// The bare name an item of a SELECT list is: `k`, `(k)`. (A cast of one has its name by now: `expander::names_apart`.)
fn bare(e: &Expr) -> Option<String> {
    match e {
        Expr::Identifier(i) => Some(ident(i)),
        Expr::Nested(e) => bare(e),
        _ => None,
    }
}

/// The names a SELECT list's columns have in a query around it ("" for an expression, which has none here). None: a `*`'s
/// aren't known.
fn names(items: &[SelectItem], shown: &[Shown]) -> Option<Vec<String>> {
    let plain = |o: &WildcardAdditionalOptions| *o == WildcardAdditionalOptions::default();
    let mut names = vec![];
    for item in items {
        match item {
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => names.extend(parts.last().map(ident)),
            SelectItem::UnnamedExpr(e) => names.push(bare(e).unwrap_or_default()),
            SelectItem::ExprWithAlias { alias, .. } => names.push(ident(alias)),
            SelectItem::Wildcard(o) if plain(o) => names.extend(columns(shown)?),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) if plain(o) => {
                let last = n.0.last()?.as_ident().map(ident);
                names.extend(shown.iter().find_map(|s| match s {
                    Shown::Own(r) if r.name.last().map(ident) == last => r.cols.clone(),
                    _ => None,
                })?)
            }
            _ => return None,
        }
    }
    Some(names)
}

/// What `*` over `shown` is, written out: each shared column once, then each relation's others, less what an EXCLUDE names
/// and with a REPLACE's in their places. None where it can't be written so (a relation with no name, an EXCLUDE of a
/// column none has, which DataFusion refuses): it stays a `*`.
fn star(o: &WildcardAdditionalOptions, shown: &[Shown], label: &dyn Fn(&str) -> Ident) -> Option<Vec<SelectItem>> {
    if o.opt_ilike.is_some() || o.opt_rename.is_some() || o.opt_alias.is_some() {
        return None;
    }
    let mut without = excluded(o);
    without.extend(o.opt_except.iter().flat_map(|e| std::iter::once(&e.first_element).chain(&e.additional_elements)).map(ident));
    let replaced: Vec<_> = o.opt_replace.iter().flat_map(|r| &r.items).map(|e| (ident(&e.column_name), e)).collect();
    if !without.is_empty() || !replaced.is_empty() {
        let all = columns(shown)?;
        if !without.iter().chain(replaced.iter().map(|(n, _)| n)).all(|n| all.contains(n)) {
            return None;
        }
    }
    let mut items = vec![];
    for s in shown {
        match s {
            Shown::Shared(k, _) if without.contains(k) => {}
            Shown::Shared(k, columns) => {
                let expr = replaced.iter().find(|(n, _)| n == k).map_or_else(|| value(columns), |(_, e)| e.expr.clone());
                items.push(match expr {
                    Expr::CompoundIdentifier(column) if column.last().map(ident).as_ref() == Some(k) => SelectItem::UnnamedExpr(Expr::CompoundIdentifier(column)),
                    expr => SelectItem::ExprWithAlias { expr, alias: label(k) },
                });
            }
            Shown::Own(r) if r.name.is_empty() => return None,
            Shown::Own(r) => {
                let own = |n: &String| !r.shared.contains(n) && r.cols.as_ref().is_some_and(|c| c.contains(n));
                let out: Vec<_> = r.shared.iter().chain(without.iter().filter(|n| own(n))).map(|n| ObjectName::from(vec![ident_for(n)])).collect();
                let theirs: Vec<_> = replaced.iter().filter(|(n, _)| own(n)).map(|(_, e)| (*e).clone()).collect();
                let options = WildcardAdditionalOptions {
                    opt_exclude: (!out.is_empty()).then(|| ExcludeSelectItem::Multiple(out)),
                    opt_replace: (!theirs.is_empty()).then(|| ReplaceSelectItem { items: theirs }),
                    ..Default::default()
                };
                items.push(SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(ObjectName::from(r.name.clone())), options));
            }
        }
    }
    Some(items)
}

/// The rewrite's walk of one statement, a query at a time: what its FROM shows, then every name read over it.
struct Rewrite<'k> {
    known: &'k Known,
    /// The CTEs in scope, innermost last.
    ctes: Vec<(String, Option<Vec<String>>)>,
    /// What each select around this place shows, innermost last: a subquery reads the FROMs around it too.
    scopes: Vec<Vec<Shown>>,
    /// How many subqueries were given a name (`name`).
    made: usize,
    changed: bool,
}

impl Rewrite<'_> {
    /// Every bare name in `node` that a join of a FROM in scope shares, written as its column; a subquery as a query of its
    /// own (`query`).
    fn reads<N: ast::VisitMut>(&mut self, node: &mut N) { let _ = crate::walk::visit_mut(node, &mut Reads { over: self, depth: 0, params: vec![] }); }

    /// What the bare name `name` is here where a join shares it: in the innermost FROM that has it.
    fn read(&self, name: &str) -> Option<Expr> {
        for shown in self.scopes.iter().rev() {
            match find(shown, name) {
                Found::No => {}
                Found::At(i) => {
                    return match &shown[i] {
                        Shown::Shared(_, columns) => Some(value(columns)),
                        Shown::Own(_) => None,
                    }
                }
                _ => return None,
            }
        }
        None
    }

    /// Rewrites a query, and gives its columns' names (`names`).
    fn query(&mut self, q: &mut Query) -> Option<Vec<String>> {
        let outside = self.ctes.len();
        if let Some(with) = &mut q.with {
            for Cte { alias, query, .. } in &mut with.cte_tables {
                let (at, name) = (self.ctes.len(), ident(&alias.name));
                if with.recursive {
                    self.ctes.push((name.clone(), renamed(None, alias))); // (its own query reads it)
                }
                let cols = self.query(query);
                self.ctes.truncate(at);
                self.ctes.push((name, renamed(cols, alias)));
            }
        }
        let order: &mut [OrderByExpr] = match &mut q.order_by {
            Some(OrderBy { kind: OrderByKind::Expressions(terms), .. }) => terms.as_mut_slice(),
            _ => &mut [],
        };
        let cols = self.body(&mut q.body, order);
        if let Some(limit) = &mut q.limit_clause {
            self.reads(limit);
        }
        self.ctes.truncate(outside);
        cols
    }

    fn body(&mut self, body: &mut SetExpr, order: &mut [OrderByExpr]) -> Option<Vec<String>> {
        if let SetExpr::Select(s) = body {
            return self.select(s, order);
        }
        // (the ORDER BY of a UNION, or of a query in parentheses, reads the answer's own columns)
        self.scopes.push(vec![untold()]);
        order.iter_mut().for_each(|o| self.reads(o));
        self.scopes.pop();
        match body {
            SetExpr::Query(q) => self.query(q),
            SetExpr::SetOperation { left, right, .. } => {
                let cols = self.body(left, &mut []);
                self.body(right, &mut []);
                cols
            }
            SetExpr::Values(v) => {
                self.reads(v);
                Some((1..=v.rows.first().map_or(0, |row| row.len())).map(|i| format!("column{i}")).collect())
            }
            SetExpr::Insert(s) | SetExpr::Update(s) | SetExpr::Delete(s) | SetExpr::Merge(s) => {
                self.reads(s);
                None
            }
            _ => None,
        }
    }

    /// Rewrites a select, and its query's ORDER BY: its FROM first, then all that reads it.
    fn select(&mut self, s: &mut Select, order: &mut [OrderByExpr]) -> Option<Vec<String>> {
        let mut from = std::mem::take(&mut s.from);
        if from.iter().any(shares) {
            from.iter_mut().for_each(|t| self.name(t));
        }
        let mut shown: Vec<Shown> = vec![];
        for t in &mut from {
            let item = self.joined(t, &shown);
            shown.extend(item);
        }
        if !s.lateral_views.is_empty() {
            shown.push(untold()); // (Hive's LATERAL VIEW adds columns of its own)
        }
        let names = names(&s.projection, &shown);
        let shared = shown.iter().any(|s| matches!(s, Shown::Shared(..)));
        let stars = s.projection.iter().any(|i| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)));
        // (an answer can't have a column `k` of no table beside the `t.k` a `t.*` gives, in DataFusion: it is `k_1` there, as a
        // second `k` is anywhere)
        let label = |k: &str| match stars && names.iter().flatten().filter(|n| *n == k).count() > 1 {
            true => ident_for(&format!("{k}_1")),
            false => ident_for(k),
        };
        // (Postgres reads a bare name in ORDER BY as the answer's column first, and as the FROM's inside an expression; the
        // terms of a DISTINCT ON are the ON's own, so there only an AS makes it another column)
        let on = matches!(s.distinct, Some(Distinct::On(_)));
        let aliased: Vec<String> = s.projection.iter().filter_map(|i| if let SelectItem::ExprWithAlias { alias, .. } = i { Some(ident(alias)) } else { None }).collect();
        let answers = |k: &String| if on { aliased.contains(k) } else { names.as_ref().is_none_or(|n| n.contains(k)) };
        if shared {
            for item in std::mem::take(&mut s.projection) {
                let written = if let SelectItem::Wildcard(o) = &item { star(o, &shown, &label) } else { None };
                self.changed |= written.is_some();
                s.projection.extend(written.unwrap_or_else(|| vec![item]));
            }
        }
        self.scopes.push(shown);
        for item in &mut s.projection {
            let SelectItem::UnnamedExpr(e) = item else { continue };
            if let Some(k) = bare(e).filter(|k| matches!(self.read(k), Some(Expr::Function(_)))) {
                *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: label(&k) }; // (a COALESCE goes by its own name)
            }
        }
        self.reads(s);
        for o in order {
            if !matches!(&o.expr, Expr::Identifier(i) if answers(&ident(i))) {
                self.reads(o);
            }
        }
        self.scopes.pop();
        if shared {
            crate::friendly::distinct_aliases(s);
        }
        s.from = from;
        names
    }

    /// Names each subquery of a FROM that has no name (Postgres 16 takes one), so that a column of it can be written.
    fn name(&mut self, t: &mut TableWithJoins) {
        for f in std::iter::once(&mut t.relation).chain(t.joins.iter_mut().map(|j| &mut j.relation)) {
            match f {
                TableFactor::Derived { alias: alias @ None, .. } => {
                    self.made += 1;
                    *alias = Some(TableAlias { explicit: true, name: Ident::new(format!("__pondra_from_{}", self.made)), columns: vec![], at: None });
                    self.changed = true;
                }
                TableFactor::NestedJoin { table_with_joins, alias: None } => self.name(table_with_joins),
                _ => {}
            }
        }
    }

    /// What one item of a FROM shows, its joins made from the left; `before` is what the items before it show, which a
    /// LATERAL reads.
    fn joined(&mut self, t: &mut TableWithJoins, before: &[Shown]) -> Vec<Shown> {
        let mut left = self.factor(&mut t.relation, before);
        for j in &mut t.joins {
            let right = self.factor(&mut j.relation, &[before, &left[..]].concat());
            left = self.join(left, right, &mut j.join_operator);
        }
        left
    }

    fn factor(&mut self, f: &mut TableFactor, before: &[Shown]) -> Vec<Shown> {
        // (a join by names under a name of its own shows the one column alone, `j.k`: a subquery's `*`)
        if let TableFactor::NestedJoin { table_with_joins, alias: Some(alias) } = f {
            if shares(table_with_joins) {
                if let Ok(mut all) = crate::expander::parse_query("SELECT *") {
                    if let SetExpr::Select(s) = &mut *all.body {
                        s.from = vec![(**table_with_joins).clone()];
                    }
                    *f = TableFactor::Derived { lateral: false, subquery: Box::new(all), alias: Some(alias.clone()), sample: None };
                    self.changed = true;
                }
            }
        }
        match f {
            TableFactor::Table { name, alias, args: None, .. } => {
                // (a file's name, `'x.parquet'`, is an identifier's before a column)
                let part = |i: &Ident| if i.quote_style == Some('\'') { Ident::with_quote('"', &i.value) } else { i.clone() };
                let parts = name.0.iter().map(|p| p.as_ident().map(part)).collect::<Option<Vec<_>>>().unwrap_or_default();
                vec![relation(parts, alias.as_ref(), self.columns_of(&object(name)))]
            }
            TableFactor::Derived { lateral, subquery, alias, .. } => {
                if *lateral {
                    self.scopes.push(before.to_vec());
                }
                let cols = self.query(subquery);
                if *lateral {
                    self.scopes.pop();
                }
                vec![relation(vec![], alias.as_ref(), cols)]
            }
            TableFactor::NestedJoin { table_with_joins, alias } => {
                let shown = self.joined(table_with_joins, before);
                match alias {
                    None => shown,
                    alias => vec![relation(vec![], alias.as_ref(), columns(&shown))],
                }
            }
            other => {
                // (a function's rows, whose arguments read the items before it; a PIVOT and the like read their own table)
                let (scope, alias) = match &*other {
                    TableFactor::Table { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::UNNEST { alias, .. } | TableFactor::TableFunction { alias, .. } => (before.to_vec(), alias.clone()),
                    _ => (vec![untold()], None),
                };
                self.scopes.push(scope);
                self.reads(other);
                self.scopes.pop();
                vec![relation(vec![], alias.as_ref(), None)]
            }
        }
    }

    /// The columns of the CTE, table or view `name`.
    fn columns_of(&self, name: &str) -> Option<Vec<String>> {
        if let Some((_, cols)) = self.ctes.iter().rev().find(|(n, _)| n == name) {
            return cols.clone();
        }
        let cols: Vec<String> = self.known.get(name)?.as_ref()?.iter().map(|(c, ..)| c.clone()).collect();
        // (one named twice: the trace of a view's query has the names as written, where the view named the second apart)
        (cols.iter().collect::<HashSet<_>>().len() == cols.len()).then_some(cols)
    }

    /// What two sides show once joined: the columns the join shares, in its order, then the left's others and the right's.
    fn join(&mut self, mut left: Vec<Shown>, mut right: Vec<Shown>, op: &mut JoinOperator) -> Vec<Shown> {
        let apart = [&left[..], &right[..]].concat();
        let Some((whose, on)) = sides(op) else { return [apart, vec![untold()]].concat() };
        let keys: Option<Vec<String>> = match on {
            JoinConstraint::On(e) => {
                self.scopes.push(apart.clone());
                self.reads(e);
                self.scopes.pop();
                Some(vec![])
            }
            JoinConstraint::None => Some(vec![]),
            JoinConstraint::Using(names) => names.iter().map(single).collect(),
            JoinConstraint::Natural => columns(&left).zip(columns(&right)).map(|(l, r)| l.into_iter().filter(|c| !c.is_empty() && r.contains(c)).collect()),
        };
        let Some(keys) = keys else { return [apart, vec![untold()]].concat() };
        let kept = (whose == Whose::Kept).then(|| left.clone());
        let mut taken = vec![];
        for k in keys {
            let (Some(l), Some(r)) = (take(&mut left, &k), take(&mut right, &k)) else { return [apart, vec![untold()]].concat() };
            taken.push((k, l, r));
        }
        // (a key a join before shares isn't one column of a side, so the join is by its value: USING names a side's own)
        if taken.iter().any(|(_, (_, l), (_, r))| *l || *r) {
            let equal = taken.iter().map(|(_, (l, _), (r, _))| binary(value(l), BinaryOperator::Eq, value(r)));
            *on = equal.reduce(|a, b| binary(a, BinaryOperator::And, b)).map_or(JoinConstraint::None, JoinConstraint::On);
            self.changed = true;
        }
        if let Some(kept) = kept {
            return kept;
        }
        let shared = taken.into_iter().map(|(k, (l, _), (r, _))| {
            let columns = match whose {
                Whose::Right => r,
                Whose::Both => [l, r].concat(),
                _ => l,
            };
            Shown::Shared(k, columns)
        });
        shared.chain(left).chain(right).collect()
    }
}

/// A walk that writes the shared names it meets as their columns (`Rewrite::reads`). A query in it is rewritten whole, over
/// the scopes it stands in, so the walk leaves what is inside it alone.
struct Reads<'r, 'k> {
    over: &'r mut Rewrite<'k>,
    depth: usize,
    /// The parameters of the lambdas around this place, which no FROM has.
    params: Vec<String>,
}

impl VisitorMut for Reads<'_, '_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        if self.depth == 0 {
            self.over.query(q);
        }
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Expr::Lambda(l) = e {
            self.params.extend(lambda_params(l));
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        match e {
            Expr::Lambda(l) => self.params.truncate(self.params.len().saturating_sub(lambda_params(l).len())),
            Expr::Identifier(i) if self.depth == 0 && !self.params.contains(&i.value.to_lowercase()) => {
                if let Some(column) = self.over.read(&ident(i)) {
                    *e = column;
                    self.over.changed = true;
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn known() -> Known {
        let listed = |cols: &str| Some(cols.split(' ').map(|c| (c.to_string(), None, None)).collect());
        [("l", listed("a k x")), ("r", listed("b k y")), ("c", listed("k z m")), ("d", listed("m w")), ("s.t", listed("k v")), ("f", None)].into_iter().map(|(n, cols)| (n.to_string(), cols)).collect()
    }

    /// The one column a join by names makes is the side's Postgres reads, everywhere a query writes it; `l.k` and `r.k` stay
    /// each side's own, and a name that isn't the join's stays as it is. (Each rewrite's answer is the original's at
    /// Postgres 16: `tests/forms/using.slt`.)
    #[test]
    fn a_shared_name_is_the_column_postgres_reads() {
        let known = known();
        for (sql, want) in [
            // (INNER and LEFT: the left's, a plain column, so their plans are `l.k`'s)
            ("SELECT k, a FROM l JOIN r USING (k) WHERE k = 1 GROUP BY k, a HAVING max(k) > 0 ORDER BY k", "SELECT l.k, a FROM l JOIN r USING(k) WHERE l.k = 1 GROUP BY l.k, a HAVING max(l.k) > 0 ORDER BY k"),
            ("SELECT k, v FROM s.t LEFT JOIN r AS q USING (k)", "SELECT s.t.k, v FROM s.t LEFT JOIN r AS q USING(k)"),
            // (RIGHT: the right's; FULL: the first that isn't NULL, by its own name)
            ("SELECT k, sum(b) OVER (PARTITION BY k ORDER BY k + 1) FROM l RIGHT JOIN r USING (k) ORDER BY -k", "SELECT r.k, sum(b) OVER (PARTITION BY r.k ORDER BY r.k + 1) FROM l RIGHT JOIN r USING(k) ORDER BY -r.k"),
            ("SELECT K, k + 1, (k) FROM l FULL JOIN r USING (k) WHERE k > 0", "SELECT COALESCE(l.k, r.k) AS k, COALESCE(l.k, r.k) + 1, (COALESCE(l.k, r.k)) AS \"k_1\" FROM l FULL JOIN r USING(k) WHERE COALESCE(l.k, r.k) > 0"),
            ("SELECT l.k, r.k FROM l FULL JOIN r USING (k)", "SELECT l.k, r.k FROM l FULL JOIN r USING(k)"),
            // (a chain: a join whose key is already one column of two is by its value)
            ("SELECT k FROM l JOIN r USING (k) JOIN c USING (k) WHERE k > 1", "SELECT l.k FROM l JOIN r USING(k) JOIN c ON l.k = c.k WHERE l.k > 1"),
            ("SELECT k FROM l JOIN r USING (k) FULL JOIN c USING (k)", "SELECT COALESCE(l.k, c.k) AS k FROM l JOIN r USING(k) FULL JOIN c ON l.k = c.k"),
            ("SELECT k FROM l FULL JOIN r USING (k) RIGHT JOIN c USING (k)", "SELECT c.k FROM l FULL JOIN r USING(k) RIGHT JOIN c ON COALESCE(l.k, r.k) = c.k"),
            ("SELECT k FROM l FULL JOIN (r FULL JOIN c USING (k)) USING (k)", "SELECT COALESCE(l.k, r.k, c.k) AS k FROM l FULL JOIN (r FULL JOIN c USING(k)) ON l.k = COALESCE(r.k, c.k)"),
            ("SELECT 1 FROM l FULL JOIN r USING (k) JOIN d ON k = m", "SELECT 1 FROM l FULL JOIN r USING(k) JOIN d ON COALESCE(l.k, r.k) = m"),
            // (`*`: the shared column first, once)
            ("SELECT * FROM l JOIN r USING (k)", "SELECT l.k, l.* EXCLUDE (k), r.* EXCLUDE (k) FROM l JOIN r USING(k)"),
            ("SELECT * FROM l NATURAL FULL JOIN r", "SELECT COALESCE(l.k, r.k) AS k, l.* EXCLUDE (k), r.* EXCLUDE (k) FROM l NATURAL FULL JOIN r"),
            ("SELECT * EXCLUDE (k, a) REPLACE (b + k AS b) FROM l RIGHT JOIN r USING (k)", "SELECT l.* EXCLUDE (k, a), r.* EXCLUDE (k) REPLACE (b + r.k AS b) FROM l RIGHT JOIN r USING(k)"),
            ("SELECT l.*, k FROM l FULL JOIN r USING (k)", "SELECT l.*, COALESCE(l.k, r.k) AS k_1 FROM l FULL JOIN r USING(k)"),
            ("SELECT * FROM l JOIN (SELECT k, b AS v FROM r) USING (k)", "SELECT l.k, l.* EXCLUDE (k), __pondra_from_1.* EXCLUDE (k) FROM l JOIN (SELECT k, b AS v FROM r) AS __pondra_from_1 USING(k)"),
            ("SELECT j.k, * FROM (l FULL JOIN r USING (k)) AS j", "SELECT j.k, * FROM (SELECT COALESCE(l.k, r.k) AS k, l.* EXCLUDE (k), r.* EXCLUDE (k) FROM l FULL JOIN r USING(k)) AS j"),
            // (ORDER BY reads the answer's column first, and the FROM's inside an expression or by a DISTINCT ON)
            ("SELECT b AS k FROM l RIGHT JOIN r USING (k) ORDER BY k, k + 1", "SELECT b AS k FROM l RIGHT JOIN r USING(k) ORDER BY k, r.k + 1"),
            ("SELECT DISTINCT ON (k) k, b FROM l RIGHT JOIN r USING (k) ORDER BY k, b DESC", "SELECT DISTINCT ON (r.k) r.k, b FROM l RIGHT JOIN r USING(k) ORDER BY r.k, b DESC"),
            ("SELECT k FROM l FULL JOIN r USING (k) UNION SELECT k FROM c ORDER BY k", "SELECT COALESCE(l.k, r.k) AS k FROM l FULL JOIN r USING(k) UNION SELECT k FROM c ORDER BY k"),
            // (a subquery reads the FROM around it where its own hasn't the name)
            ("SELECT b FROM l RIGHT JOIN r USING (k) WHERE EXISTS (SELECT 1 FROM d WHERE m = k) AND b > (SELECT max(m) FROM c WHERE k = 1)", "SELECT b FROM l RIGHT JOIN r USING(k) WHERE EXISTS (SELECT 1 FROM d WHERE m = r.k) AND b > (SELECT max(m) FROM c WHERE k = 1)"),
            ("SELECT v FROM l RIGHT JOIN r USING (k), LATERAL (SELECT k * 2 AS v) q", "SELECT v FROM l RIGHT JOIN r USING(k), LATERAL (SELECT r.k * 2 AS v) q"),
            ("WITH q AS (SELECT k, a FROM l), l AS (SELECT k AS n FROM r) SELECT k, n FROM q RIGHT JOIN c USING (k), l", "WITH q AS (SELECT k, a FROM l), l AS (SELECT k AS n FROM r) SELECT c.k, n FROM q RIGHT JOIN c USING(k), l"),
            ("INSERT INTO d SELECT k, b FROM l RIGHT JOIN r USING (k)", "INSERT INTO d SELECT r.k, b FROM l RIGHT JOIN r USING(k)"),
            // (a relation whose columns aren't known here has the key it is joined by)
            ("SELECT * FROM l RIGHT JOIN f USING (k) WHERE k = 1", "SELECT f.k, l.* EXCLUDE (k), f.* EXCLUDE (k) FROM l RIGHT JOIN f USING(k) WHERE f.k = 1"),
            // (left as they are: two relations have the name, a side's columns aren't known, a join that shows its left alone)
            ("SELECT k FROM l JOIN r USING (k), c", "SELECT k FROM l JOIN r USING(k), c"),
            ("SELECT k FROM l NATURAL JOIN f", "SELECT k FROM l NATURAL JOIN f"),
            ("SELECT k FROM l SEMI JOIN r USING (k)", "SELECT k FROM l SEMI JOIN r USING(k)"),
        ] {
            let mut stmt = crate::pg_trace::one(sql).unwrap_or_else(|| panic!("{sql}: a statement"));
            let written = stmt.clone();
            assert!(looks(&stmt) && wanted(sql), "{sql}: found");
            let changed = rewrite(&mut stmt, &known);
            assert_eq!(stmt.to_string(), want);
            assert_eq!(changed, stmt != written, "{sql}: said");
            assert!(!rewrite(&mut stmt, &known), "{want}: nothing more to write");
        }
        assert!(!looks(&crate::pg_trace::one("SELECT k FROM l JOIN r ON l.k = r.k, (SELECT 1) q").unwrap()));
    }
}
