//! A subquery that reads the outer row, run once for all of the outer rows: `Rows::push` writes the subquery's plan so
//! that it gives, for each different value of the outer columns it reads, the rows it would give for an outer row that
//! holds them, those columns beside its own (its keys). `correlated` joins that to the outer rows. Each step has one way
//! to keep the values apart:
//! - a WHERE's `u.k = t.k` gives the value itself: `u.k` is the key (`given`), and the outer rows aren't read here at all.
//!   Anything else a step reads of the outer row (`u.y < t.x`, `t.x + 1` in a select list) is joined in: the different
//!   values of those columns, read from the outer rows again (`with`);
//! - an aggregate and a DISTINCT group by the keys too, a window counts within them, a LIMIT numbers its rows within them
//!   in the order of the ORDER BY under it (`limited`), a join matches them, a UNION's branches all hold them;
//! - an aggregate with no GROUP BY answers a row for no rows too (`count(*)` is 0), and no row holds the keys there. It
//!   says what that row would be (`Pushed::empty`), and the step that needs it adds it (`whole`), the outer rows' join last.
//!
//! `outer_rows` says what tells one outer row from another where the values read don't.
//!
//! What it can't write (a recursive query, a step it doesn't know) is None, and the subquery stays as it was.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::cell::Cell;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{Column, ExprSchema, JoinConstraint, JoinType, NullEquality, Result, ScalarValue};
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::functions_aggregate::expr_fn::first_value;
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::expr::GroupingSet;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::logical_plan::{Aggregate, Distinct, DistinctOn, FetchType, Join, Limit, Projection, SkipType, SubqueryAlias, Unnest, Window};
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{lit, when, BinaryExpr, Expr, ExprFunctionExt, ExprSchemable, Filter, LogicalPlan, LogicalPlanBuilder, Operator, SortExpr, Subquery, Union};

use crate::optimize::{expr_seen, expr_up, exprs_seen};
use crate::outer_rows::{loose, used, volatile, Outer};

/// What a statement's plan is written with.
pub(crate) struct Names {
    /// What each hidden column is numbered by.
    given: Cell<usize>,
    /// Whether it has a recursive query, each of whose rounds reads its rows again: none are held there (`named_once::held`).
    pub rounds: bool,
}

impl Names {
    pub fn of(plan: &LogicalPlan) -> Names { Names { given: Cell::new(0), rounds: crate::optimize::any_step(plan, &mut |p| matches!(p, LogicalPlan::RecursiveQuery(_))) } }
}

/// A name no other column of the statement has.
pub(crate) fn name(names: &Names, of: &str) -> String {
    names.given.set(names.given.get() + 1);
    format!("__{of}_{}", names.given.get())
}

/// The outer rows a subquery runs for.
pub(crate) struct Rows<'a> {
    /// What gives them.
    pub outer: &'a Outer,
    /// The columns of theirs the subquery reads, and those that tell them apart.
    pub cols: Vec<(Column, FieldRef)>,
    /// Which of `cols` are those that tell them (`Outer::tells`).
    tells: BTreeSet<usize>,
    /// Which of `cols` the subquery needs as they are, and not by an equal value.
    exact: BTreeSet<usize>,
    pub names: &'a Names,
    /// Whether they are read again under the subquery.
    pub again: Cell<bool>,
}

/// A key: one of `Rows::cols` in a plan. A `strict` one came of an `=`, so its rows whose key is NULL are no outer row's:
/// whatever matches it, matches by `=`.
#[derive(Clone, Debug)]
pub(crate) struct Key {
    pub column: Column,
    pub strict: bool,
}

/// A subquery's step written to run once.
pub(crate) struct Pushed {
    /// Its own columns, by the names they had, with its keys and whatever else it needs beside them.
    pub plan: LogicalPlan,
    pub keys: BTreeMap<usize, Key>,
    /// The order its rows came in, by columns of `plan`.
    order: Vec<SortExpr>,
    /// Some: values of the keys with no rows here have one row, of these values of its own columns (the outer row's, as
    /// `OuterReferenceColumn`, among them).
    pub empty: Option<Vec<(Column, Expr)>>,
}

/// The subquery an expression is, whichever kind.
pub(crate) fn subquery(e: &Expr) -> Option<&LogicalPlan> {
    match e {
        Expr::ScalarSubquery(s) => Some(&s.subquery),
        Expr::Exists(x) => Some(&x.subquery.subquery),
        Expr::InSubquery(x) => Some(&x.subquery.subquery),
        Expr::SetComparison(x) => Some(&x.subquery.subquery),
        _ => None,
    }
}

/// The subquery a join's right side is, when it is LATERAL (as DataFusion plans one: under its alias, or bare).
pub(crate) fn lateral(right: &LogicalPlan) -> Option<&LogicalPlan> {
    match right {
        LogicalPlan::Subquery(s) => Some(&s.subquery),
        LogicalPlan::SubqueryAlias(a) => match a.input.as_ref() {
            LogicalPlan::Subquery(s) => Some(&s.subquery),
            _ => None,
        },
        _ => None,
    }
}

/// `plan`, a LATERAL item of a FROM, marked as one (`lateral`). The planner marks one whose own steps read the rows beside
/// it, and none that a subquery inside it reads them in alone.
pub(crate) fn marked(plan: LogicalPlan) -> Result<LogicalPlan> {
    if !plan.all_out_ref_exprs().is_empty() || open(&plan)?.is_empty() {
        return Ok(plan);
    }
    let mark = |p: Arc<LogicalPlan>| LogicalPlan::Subquery(Subquery { subquery: p, outer_ref_columns: vec![], spans: Default::default() });
    Ok(match plan {
        LogicalPlan::SubqueryAlias(a) => LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(Arc::new(mark(a.input)), a.alias)?),
        plan => mark(Arc::new(plan)),
    })
}

/// `plan`, an item of a FROM under its alias, with each column that is one of the rows outside it under that one's name:
/// `(SELECT t.n, u.y FROM u) x` has `x.n`. The planner calls it `outer_ref(t.n)`.
pub(crate) fn outer_named(plan: LogicalPlan) -> Result<LogicalPlan> {
    /// The outer column that the `i`th column of `p` is.
    fn outer(p: &LogicalPlan, i: usize) -> Option<&Column> {
        match p {
            LogicalPlan::Projection(p) => match p.expr.get(i)? {
                Expr::OuterReferenceColumn(_, c) => Some(c),
                _ => None,
            },
            LogicalPlan::Union(u) => outer(u.inputs.first()?, i),
            LogicalPlan::Sort(_) | LogicalPlan::Limit(_) | LogicalPlan::Distinct(Distinct::All(_)) => outer(p.inputs().first()?, i),
            _ => None,
        }
    }
    let LogicalPlan::SubqueryAlias(a) = &plan else { return Ok(plan) };
    let read: Vec<_> = (0..a.schema.fields().len()).map(|i| outer(&a.input, i)).collect();
    if read.iter().all(Option::is_none) {
        return Ok(plan);
    }
    let names = read.into_iter().zip(a.schema.fields()).map(|(c, f)| c.map_or_else(|| f.name().clone(), |c| c.name.clone())).collect();
    crate::short_lists::named(plan, names)
}

/// Whether a sort orders `plan`'s rows, through steps that keep them so.
fn sorted(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort(_) => true,
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Limit(_) => plan.inputs().into_iter().all(sorted),
        _ => false,
    }
}

/// The columns `plan` reads of the queries around it, each once: not those a step of its own gives a subquery inside it.
pub(crate) fn open(plan: &LogicalPlan) -> Result<Vec<(Column, FieldRef)>> {
    fn walk<'a>(plan: &'a LogicalPlan, inside: &mut Vec<&'a LogicalPlan>, out: &mut Vec<(Column, FieldRef)>) -> Result<()> {
        exprs_seen(plan, &mut |e| {
            expr_seen(e, &mut |e| {
                if let Expr::OuterReferenceColumn(f, c) = e {
                    if !inside.iter().any(|p| p.inputs().iter().any(|i| i.schema().has_column(c))) && !out.iter().any(|(o, _)| o == c) {
                        out.push((c.clone(), f.clone()));
                    }
                } else if let Some(s) = subquery(e) {
                    inner(s, plan, inside, out)?;
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        if let LogicalPlan::Join(j) = plan {
            if let Some(s) = lateral(&j.right) {
                walk(&j.left, inside, out)?;
                return inner(s, plan, inside, out); // (it may read the left side)
            }
        }
        plan.inputs().into_iter().try_for_each(|i| walk(i, inside, out))
    }
    /// A subquery `s` of `step`, whose inputs' columns it may read.
    fn inner<'a>(s: &LogicalPlan, step: &'a LogicalPlan, inside: &mut Vec<&'a LogicalPlan>, out: &mut Vec<(Column, FieldRef)>) -> Result<()> {
        // (a walk of its own borrows for less long than the plan around it: the steps it is inside go with it)
        let mut within: Vec<&LogicalPlan> = inside.iter().copied().chain([step]).collect();
        walk(s, &mut within, out)
    }
    let mut out = vec![];
    walk(plan, &mut vec![], &mut out)?;
    Ok(out)
}

/// `e` with each column written as `by` says.
fn written(e: Expr, by: &HashMap<Column, Expr>) -> Result<Expr> {
    crate::optimize::expr_up(e, &mut |e| match &e {
        Expr::Column(c) => Ok(by.get(c).map_or(Transformed::no(e.clone()), |w| Transformed::yes(w.clone()))),
        _ => Ok(Transformed::no(e)),
    })
    .data()
}

/// All of `plan`'s columns.
fn all(plan: &LogicalPlan) -> Vec<Expr> { plan.schema().columns().into_iter().map(Expr::Column).collect() }

/// `exprs` of `plan`'s columns.
pub(crate) fn project(plan: LogicalPlan, exprs: Vec<Expr>) -> Result<LogicalPlan> { Ok(LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(plan))?)) }

fn filter(plan: LogicalPlan, by: Option<Expr>) -> Result<LogicalPlan> {
    Ok(match by {
        Some(by) => LogicalPlan::Filter(Filter::try_new(by, Arc::new(plan))?),
        None => plan,
    })
}

/// `l` joined to `r` on `on`, all of it a filter as the planner writes one: the optimizer finds the keys.
pub(crate) fn join(l: LogicalPlan, r: LogicalPlan, kind: JoinType, on: Vec<Expr>) -> Result<LogicalPlan> {
    // (an outer join on nothing is `ON true`)
    let on = conjunction(on).or_else(|| (kind != JoinType::Inner).then(|| lit(true)));
    Ok(LogicalPlan::Join(Join::try_new(Arc::new(l), Arc::new(r), vec![], on, kind, JoinConstraint::On, NullEquality::NullEqualsNothing, false)?))
}

/// That `l`, one side's value of a key, is `r`, the other's.
pub(crate) fn matched(l: Expr, r: Expr, strict: bool) -> Expr {
    let op = if strict { Operator::Eq } else { Operator::IsNotDistinctFrom };
    Expr::BinaryExpr(BinaryExpr::new(Box::new(l), op, Box::new(r)))
}

/// One row of no columns: what a SELECT with no FROM reads.
fn one_row(plan: &LogicalPlan) -> bool { matches!(plan, LogicalPlan::EmptyRelation(e) if e.produce_one_row && e.schema.fields().is_empty()) }

/// Whether two types hold one value alike, so a value of one is the other's key: `Some(whether every value of `from` fits)`.
pub(crate) fn holds(from: &DataType, to: &DataType) -> Option<bool> {
    use DataType::*;
    let width = |t: &DataType| match t {
        Int8 => Some(1),
        Int16 => Some(2),
        Int32 => Some(4),
        Int64 => Some(8),
        _ => None,
    };
    match (from, to) {
        (Interval(_), _) | (Null, _) => None, // (a month is thirty days to `=`, and not to every step that groups)
        (a, b) if a == b => Some(true),
        (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View) => Some(true),
        (a, b) => Some(width(a)? <= width(b)?),
    }
}

impl Pushed {
    /// A plan that reads no key.
    fn closed(plan: LogicalPlan) -> Pushed { Pushed { plan, keys: BTreeMap::new(), order: vec![], empty: None } }

    /// The keys, and what `order` sorts by: what a projection keeps beside its own columns.
    fn carried(&self) -> Vec<Expr> {
        let mut exprs = self.key_columns();
        exprs.extend(self.order.iter().map(|o| o.expr.clone()));
        exprs
    }

    pub fn key_columns(&self) -> Vec<Expr> { self.keys.values().map(|k| Expr::Column(k.column.clone())).collect() }
}

impl<'a> Rows<'a> {
    /// The rows of `outer`, for the subquery `s`.
    pub fn of(s: &LogicalPlan, outer: &'a Outer, names: &'a Names) -> Result<Rows<'a>> {
        let schema = outer.plan.schema();
        let mut cols: Vec<_> = open(s)?.into_iter().filter(|(c, _)| schema.has_column(c)).collect();
        let used = used(s)?;
        let exact = cols.iter().enumerate().filter(|(_, (c, f))| used.contains(c) && loose(f)).map(|(i, _)| i).collect();
        let mut tells = BTreeSet::new();
        for c in outer.tells.iter().flatten() {
            tells.insert(match cols.iter().position(|(o, _)| o == c) {
                Some(i) => i,
                None => {
                    cols.push((c.clone(), schema.field_from_column(c)?.clone()));
                    cols.len() - 1
                }
            });
        }
        Ok(Rows { outer, cols, tells, exact, names, again: Cell::new(false) })
    }

    /// Those of a plan's keys that it matches another's rows by: where it holds what tells the outer rows, those, and a key
    /// that came of an `=` since. (A value beside them is the outer row's, and may be another when that row is read again.)
    pub fn matches<'k>(&self, keys: &'k BTreeMap<usize, Key>) -> BTreeMap<usize, &'k Key> {
        let told = !self.tells.is_empty() && self.tells.iter().all(|i| keys.contains_key(i));
        keys.iter().filter(|(i, k)| k.strict || !told || self.tells.contains(i)).map(|(i, k)| (*i, k)).collect()
    }

    /// That two plans' keys are the same, of those both have.
    fn same(&self, l: &BTreeMap<usize, Key>, r: &BTreeMap<usize, Key>) -> Vec<Expr> {
        let (by_l, by_r) = (self.matches(l), self.matches(r));
        let both = l.iter().filter_map(|(i, l)| Some((l, r.get(i).filter(|_| by_l.contains_key(i) || by_r.contains_key(i))?)));
        both.map(|(l, r)| matched(Expr::Column(l.column.clone()), Expr::Column(r.column.clone()), l.strict || r.strict)).collect()
    }

    /// The outer columns `e` reads, by number, and what tells each row where `e` gives another value each time; None where
    /// a subquery inside it reads one, which stays as it was.
    fn reads<'e>(&self, exprs: impl IntoIterator<Item = &'e Expr>) -> Result<Option<BTreeSet<usize>>> {
        let (mut out, mut nested) = (BTreeSet::new(), false);
        for e in exprs {
            if self.outer.each && e.is_volatile() {
                out.extend(&self.tells);
            }
            expr_seen(e, &mut |e| {
                if let Expr::OuterReferenceColumn(_, c) = e {
                    out.extend(self.number(c));
                } else if let Some(s) = subquery(e) {
                    nested |= self.reads_any(s)?;
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok((!nested).then_some(out))
    }

    /// `p`'s keys that its rows are told apart by (as `matches` has them: a key that came of an `=` is the subquery's own column,
    /// and many of its values may stand beside one outer row still), and the others, which are one value for each of those: a
    /// GROUP BY of a DOUBLE's own value writes -0.0 as 0.0.
    fn apart(&self, p: &Pushed) -> (Vec<Expr>, Vec<Column>) {
        let by = self.matches(&p.keys);
        let (by, rest): (Vec<_>, Vec<_>) = p.keys.iter().partition(|(i, _)| by.contains_key(*i));
        (by.into_iter().map(|(_, k)| Expr::Column(k.column.clone())).collect(), rest.into_iter().map(|(_, k)| k.column.clone()).collect())
    }

    fn number(&self, c: &Column) -> Option<usize> { self.cols.iter().position(|(o, _)| o == c) }

    /// Whether `plan` reads one of the outer columns, or runs for each outer row though it reads none.
    fn reads_any(&self, plan: &LogicalPlan) -> Result<bool> { Ok(open(plan)?.iter().any(|(c, _)| self.number(c).is_some()) || self.outer.each && volatile(plan)) }

    /// `e` with each outer column read from its key, and named as it was.
    fn bound(&self, e: Expr, keys: &BTreeMap<usize, Key>) -> Result<Expr> {
        crate::optimize::expr_up(e, &mut |e| match &e {
            Expr::OuterReferenceColumn(_, c) => Ok(match self.number(c).and_then(|i| keys.get(&i)) {
                Some(k) => Transformed::yes(Expr::Column(k.column.clone())),
                None => Transformed::no(e), // (a query further out gives it: the rule is there next)
            }),
            _ => Ok(Transformed::no(e)),
        })
        .data()
    }

    /// `bound`, for the columns of a step's schema: each keeps its name.
    fn named(&self, exprs: &[Expr], keys: &BTreeMap<usize, Key>) -> Result<Vec<Expr>> {
        let names = NamePreserver::new_for_projection();
        exprs.iter().map(|e| Ok(names.save(e).restore(self.bound(e.clone(), keys)?))).collect()
    }

    /// The different values the outer rows hold of `cols`, a row each, and what tells them.
    fn values(&self, mut cols: BTreeSet<usize>) -> Result<(LogicalPlan, BTreeMap<usize, Key>)> {
        self.again.set(true);
        cols.extend(&self.tells);
        let mut keys = BTreeMap::new();
        let mut named = |i: usize| {
            let named = name(self.names, "outer");
            keys.insert(i, Key { column: Column::new_unqualified(&named), strict: false });
            (Expr::Column(self.cols[i].0.clone()), named)
        };
        let outer = self.outer.plan.clone();
        let plan = if self.outer.each || self.tells.is_empty() {
            let plan = project(outer, cols.into_iter().map(|i| { let (e, n) = named(i); e.alias(n) }).collect())?;
            if self.outer.each { plan } else { LogicalPlan::Distinct(Distinct::All(Arc::new(plan))) }
        } else {
            // (what tells them is the values' bytes: the values are any row's of a group, as in `apart`)
            let (by, rest): (Vec<_>, Vec<_>) = cols.into_iter().map(|i| (self.tells.contains(&i), named(i))).partition(|(tells, _)| *tells);
            let of = |all: Vec<(bool, (Expr, String))>, f: &dyn Fn(Expr) -> Expr| all.into_iter().map(|(_, (e, n))| f(e).alias(n)).collect::<Vec<_>>();
            LogicalPlan::Aggregate(Aggregate::try_new(Arc::new(outer), of(by, &|e| e), of(rest, &|e| first_value(e, vec![])))?)
        };
        Ok((plan, keys))
    }

    /// `p` with the keys `need` among its own: a row for each of the outer rows' values of those it lacks, that go with
    /// those it has.
    fn with(&self, p: Pushed, need: &BTreeSet<usize>) -> Result<Pushed> {
        if need.iter().all(|i| p.keys.contains_key(i)) {
            return Ok(p);
        }
        if p.empty.is_some() {
            return self.whole_with(p, need);
        }
        let (rows, keys) = self.values(p.keys.keys().chain(need).copied().collect())?;
        let plan = match one_row(&p.plan) {
            true => rows,
            false => join(p.plan, rows, JoinType::Inner, self.same(&p.keys, &keys))?,
        };
        Ok(Pushed { plan, keys, ..p })
    }

    /// `p` with the row an aggregate gives for no rows, for each of the outer rows' values that have none.
    pub fn whole(&self, p: Pushed) -> Result<Pushed> { if p.empty.is_some() { self.whole_with(p, &BTreeSet::new()) } else { Ok(p) } }

    fn whole_with(&self, mut p: Pushed, need: &BTreeSet<usize>) -> Result<Pushed> {
        let empty = p.empty.take().unwrap_or_default();
        let mut need: BTreeSet<usize> = need.union(&p.keys.keys().copied().collect()).copied().collect();
        need.extend(self.reads(empty.iter().map(|(_, e)| e))?.unwrap_or_default());
        let (rows, keys) = self.values(need)?;
        let there = name(self.names, "there");
        let on = self.same(&p.keys, &keys);
        let held = project(p.plan.clone(), all(&p.plan).into_iter().chain([lit(true).alias(&there)]).collect())?;
        let plan = join(rows, held, JoinType::Left, on)?;
        let mut exprs = empty.into_iter().map(|(c, e)| Ok(or_empty(&there, &c, self.bound(e, &keys)?)?.alias_qualified(c.relation.clone(), &c.name))).collect::<Result<Vec<_>>>()?;
        exprs.extend(keys.values().map(|k| Expr::Column(k.column.clone())));
        Ok(Pushed { plan: project(plan, exprs)?, keys, order: vec![], empty: None })
    }

    /// `plan`, once for all of the outer rows.
    pub fn push(&self, plan: &LogicalPlan) -> Result<Option<Pushed>> {
        // (rows sorted are taken apart though no step of theirs reads the outer row: a LIMIT over them may, and needs their order)
        if !self.reads_any(plan)? && !sorted(plan) {
            return Ok(Some(Pushed::closed(plan.clone())));
        }
        // (a step's one input, written so)
        macro_rules! below {
            ($input:expr) => {
                match self.push($input)? {
                    Some(p) => p,
                    None => return Ok(None),
                }
            };
        }
        macro_rules! reads {
            ($exprs:expr) => {
                match self.reads($exprs)? {
                    Some(r) => r,
                    None => return Ok(None),
                }
            };
        }
        Ok(Some(match plan {
            LogicalPlan::Filter(f) => {
                let p = below!(&f.input);
                return self.filtered(self.whole(p)?, f.predicate.clone());
            }
            LogicalPlan::Projection(pr) => {
                let p = self.with(below!(&pr.input), &reads!(&pr.expr))?;
                let empty = match &p.empty {
                    Some(empty) => {
                        let by: HashMap<Column, Expr> = empty.iter().cloned().collect();
                        Some(pr.schema.columns().into_iter().zip(&pr.expr).map(|(c, e)| Ok((c, written(e.clone().unalias(), &by)?))).collect::<Result<_>>()?)
                    }
                    None => None,
                };
                let exprs = self.named(&pr.expr, &p.keys)?.into_iter().chain(p.carried()).collect();
                Pushed { plan: project(p.plan, exprs)?, empty, ..p }
            }
            LogicalPlan::Subquery(s) => return self.push(&s.subquery), // (a FROM's one item that is a function's rows)
            LogicalPlan::SubqueryAlias(a) => {
                let p = below!(&a.input);
                let own = |c: &Column| Column::new(Some(a.alias.clone()), c.name.clone());
                let keys = p.keys.into_iter().map(|(i, k)| (i, Key { column: own(&k.column), ..k })).collect();
                let order = p.order.into_iter().map(|o| match &o.expr {
                    Expr::Column(c) => SortExpr { expr: Expr::Column(own(c)), ..o },
                    _ => o,
                });
                let empty = p.empty.map(|e| a.schema.columns().into_iter().zip(e).map(|(c, (_, e))| (c, e)).collect());
                Pushed { plan: LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(Arc::new(p.plan), a.alias.clone())?), keys, order: order.collect(), empty }
            }
            LogicalPlan::Aggregate(a) => {
                let p = below!(&a.input);
                let p = self.with(self.whole(p)?, &reads!(a.group_expr.iter().chain(&a.aggr_expr)))?;
                return self.grouped(a, p).map(Some);
            }
            LogicalPlan::Distinct(Distinct::All(input)) => {
                let p = below!(input);
                if p.empty.is_some() {
                    return Ok(Some(p)); // (one row)
                }
                let exprs = input.schema().columns().into_iter().map(Expr::Column).chain(p.key_columns()).collect();
                Pushed { plan: LogicalPlan::Distinct(Distinct::All(Arc::new(project(p.plan, exprs)?))), order: vec![], ..p }
            }
            LogicalPlan::Distinct(Distinct::On(d)) => {
                let sorts = d.sort_expr.iter().flatten().map(|o| &o.expr);
                let need = reads!(d.on_expr.iter().chain(&d.select_expr).chain(sorts));
                let p = below!(&d.input);
                let p = self.with(self.whole(p)?, &need)?;
                let keys = p.key_columns();
                let on = keys.iter().cloned().map(Ok).chain(d.on_expr.iter().map(|e| self.bound(e.clone(), &p.keys))).collect::<Result<_>>()?;
                let select = self.named(&d.select_expr, &p.keys)?.into_iter().chain(keys.iter().cloned()).collect();
                let sort = match &d.sort_expr {
                    Some(sort) => Some(keys.iter().map(|k| Ok(k.clone().sort(true, false))).chain(sort.iter().map(|o| Ok(SortExpr { expr: self.bound(o.expr.clone(), &p.keys)?, ..o.clone() }))).collect::<Result<_>>()?),
                    None => None,
                };
                Pushed { plan: LogicalPlan::Distinct(Distinct::On(DistinctOn::try_new(on, select, sort, Arc::new(p.plan))?)), order: vec![], ..p }
            }
            LogicalPlan::Window(w) => {
                let p = below!(&w.input);
                let p = self.with(self.whole(p)?, &reads!(&w.window_expr))?;
                let (keys, names) = (self.apart(&p).0, NamePreserver::new_for_projection());
                let exprs = w.window_expr.iter().map(|e| {
                    let within = expr_up(self.bound(e.clone(), &p.keys)?, &mut |e| match e {
                        Expr::WindowFunction(mut f) => {
                            f.params.partition_by.extend(keys.iter().cloned());
                            Ok(Transformed::yes(Expr::WindowFunction(f)))
                        }
                        e => Ok(Transformed::no(e)),
                    });
                    Ok(names.save(e).restore(within.data()?))
                });
                Pushed { plan: LogicalPlan::Window(Window::try_new(exprs.collect::<Result<_>>()?, Arc::new(p.plan))?), ..p }
            }
            LogicalPlan::Sort(s) => {
                let p = below!(&s.input);
                if p.empty.is_some() {
                    return Ok(Some(p)); // (one row)
                }
                // (its keys as columns of their own, which the steps over it keep: a LIMIT, or an aggregate in this order)
                let p = self.with(p, &reads!(s.expr.iter().map(|o| &o.expr)))?;
                let (mut exprs, mut order) = (all(&p.plan), vec![]);
                for o in &s.expr {
                    let named = name(self.names, "order");
                    exprs.push(self.bound(o.expr.clone(), &p.keys)?.alias(&named));
                    order.push(SortExpr { expr: Expr::Column(Column::new_unqualified(named)), ..o.clone() });
                }
                let p = Pushed { plan: project(p.plan, exprs)?, order, ..p };
                match s.fetch {
                    Some(n) => self.numbered(p, None, Some(lit(n as u64)))?,
                    None => p,
                }
            }
            LogicalPlan::Limit(l) => {
                let p = below!(&l.input);
                return self.limited(l, p);
            }
            LogicalPlan::Values(v) => {
                let need = reads!(v.values.iter().flatten());
                let one = LogicalPlan::EmptyRelation(datafusion::logical_expr::EmptyRelation { produce_one_row: true, schema: Arc::new(datafusion::common::DFSchema::empty()) });
                let which = name(self.names, "row");
                let rows = match v.values.len() {
                    1 => one,
                    n => {
                        let rows = LogicalPlanBuilder::values((0..n).map(|i| vec![lit(i as i64)]).collect())?.build()?;
                        let first = all(&rows).swap_remove(0);
                        project(rows, vec![first.alias(&which)])?
                    }
                };
                let p = self.with(Pushed::closed(rows), &need)?;
                let row = || Expr::Column(Column::new_unqualified(&which));
                let mut exprs = vec![];
                for (i, field) in v.schema.fields().iter().enumerate() {
                    let cell = |r: usize| -> Result<Expr> {
                        let e = self.bound(v.values[r][i].clone(), &p.keys)?;
                        Ok(if e.get_type(p.plan.schema())? == *field.data_type() { e } else { e.cast_to(field.data_type(), p.plan.schema())? })
                    };
                    let last = v.values.len() - 1;
                    let e = match last {
                        0 => cell(0)?,
                        _ => {
                            let mut cases = when(row().eq(lit(0i64)), cell(0)?);
                            for r in 1..last {
                                cases = cases.when(row().eq(lit(r as i64)), cell(r)?);
                            }
                            cases.otherwise(cell(last)?)?
                        }
                    };
                    exprs.push(e.alias(field.name()));
                }
                let order = if v.values.len() > 1 { vec![row().sort(true, false)] } else { vec![] };
                let p = Pushed { order, ..p };
                exprs.extend(p.carried());
                Pushed { plan: project(p.plan, exprs)?, ..p }
            }
            LogicalPlan::Union(u) => {
                let mut inputs = vec![];
                for i in &u.inputs {
                    let p = below!(i);
                    inputs.push((i, self.whole(p)?));
                }
                let need: BTreeSet<usize> = inputs.iter().flat_map(|(_, p)| p.keys.keys().copied()).collect();
                let keys: BTreeMap<usize, Key> = need.iter().map(|i| {
                    let strict = inputs.iter().all(|(_, p)| p.keys.get(i).is_some_and(|k| k.strict));
                    (*i, Key { column: Column::new_unqualified(name(self.names, "outer")), strict })
                }).collect();
                let mut parts = vec![];
                for (i, p) in inputs {
                    let p = self.strictly(self.with(p, &need)?, &keys)?;
                    let own = i.schema().columns().into_iter().zip(u.schema.iter()).map(|(c, (q, f))| match c.name == *f.name() {
                        true => Expr::Column(c),
                        false => Expr::Column(c).alias_qualified(q.cloned(), f.name()),
                    });
                    let exprs = own.chain(keys.iter().map(|(i, k)| Expr::Column(p.keys[i].column.clone()).alias(&k.column.name))).collect();
                    parts.push(Arc::new(project(p.plan, exprs)?));
                }
                Pushed { plan: LogicalPlan::Union(Union::try_new_with_loose_types(parts)?), keys, order: vec![], empty: None }
            }
            LogicalPlan::Join(j) => {
                let (l, r) = (below!(&j.left), below!(&j.right));
                return self.joined(j, self.whole(l)?, self.whole(r)?);
            }
            LogicalPlan::Unnest(u) => {
                let p = below!(&u.input);
                let p = self.whole(p)?;
                // (its list columns and dependencies are worked out again from the new input)
                Pushed { plan: LogicalPlan::Unnest(Unnest::try_new(Arc::new(p.plan), u.exec_columns.clone(), u.options.clone())?), ..p }
            }
            _ => return Ok(None),
        }))
    }

    /// `p`, whose keys `keys` says aren't all strict, without the rows whose strict keys are NULL where it says so.
    fn strictly(&self, p: Pushed, keys: &BTreeMap<usize, Key>) -> Result<Pushed> {
        let no_row = p.keys.iter().filter(|(i, k)| k.strict && keys.get(i).is_some_and(|k| !k.strict)).map(|(_, k)| Expr::Column(k.column.clone()).is_not_null());
        let by = conjunction(no_row.collect::<Vec<_>>());
        Ok(Pushed { plan: filter(p.plan, by)?, ..p })
    }

    /// `p`'s rows that pass `predicate`. An `=` of an outer column gives its key where `p` has none yet.
    fn filtered(&self, p: Pushed, predicate: Expr) -> Result<Option<Pushed>> {
        let Some(_) = self.reads([&predicate])? else { return Ok(None) };
        let (mut p, mut rest, mut own) = (p, vec![], vec![]);
        for c in split_conjunction_owned(predicate) {
            match self.given(&c, &p)? {
                Some((i, e)) if !own.iter().any(|(j, _, _)| *j == i) => own.push((i, e, name(self.names, "outer"))),
                _ => rest.push(c),
            }
        }
        if !own.is_empty() {
            let exprs = all(&p.plan).into_iter().chain(own.iter().map(|(_, e, named)| e.clone().alias(named))).collect();
            p.plan = project(p.plan, exprs)?;
            p.keys.extend(own.into_iter().map(|(i, _, named)| (i, Key { column: Column::new_unqualified(named), strict: true })));
        }
        let need = self.reads(&rest)?.unwrap_or_default();
        let mut p = self.with(p, &need)?;
        let by = rest.into_iter().map(|c| self.bound(c, &p.keys)).collect::<Result<Vec<_>>>()?;
        p.plan = filter(p.plan, conjunction(by))?;
        Ok(Some(p))
    }

    /// The outer column a term says `p`'s rows hold the value of (`u.k = t.k`), and that value in the column's own type.
    fn given(&self, term: &Expr, p: &Pushed) -> Result<Option<(usize, Expr)>> {
        let Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) = term else { return Ok(None) };
        let (outer, e) = match (left.as_ref(), right.as_ref()) {
            (Expr::OuterReferenceColumn(_, c), e) | (e, Expr::OuterReferenceColumn(_, c)) => (c, e),
            _ => return Ok(None),
        };
        let Some(i) = self.number(outer).filter(|i| !p.keys.contains_key(i) && !self.exact.contains(i)) else { return Ok(None) };
        let plain = e.any_column_refs() && !e.is_volatile() && !crate::optimize::any_in(e, &mut |e| matches!(e, Expr::OuterReferenceColumn(..)) || subquery(e).is_some());
        if !plain {
            return Ok(None);
        }
        let (from, to) = (e.get_type(p.plan.schema())?, self.cols[i].1.data_type());
        Ok(holds(&from, to).map(|fits| {
            let e = match (from == *to, fits) {
                (true, _) => e.clone(),
                (_, true) => datafusion::logical_expr::cast(e.clone(), to.clone()),
                // (a number the outer column's type can't hold is no outer row's)
                (_, false) => datafusion::logical_expr::try_cast(e.clone(), to.clone()),
            };
            (i, e)
        }))
    }

    /// An aggregate over `p`, by its keys too.
    fn grouped(&self, a: &Aggregate, p: Pushed) -> Result<Pushed> {
        let sorted = |e: Expr| -> Result<Expr> {
            // (an aggregate that reads its rows in order reads them in the subquery's, which the grouping may not keep)
            crate::optimize::expr_up(e, &mut |e| match e {
                Expr::AggregateFunction(mut f) if !p.order.is_empty() && f.params.order_by.is_empty() && !f.func.order_sensitivity().is_insensitive() => {
                    f.params.order_by = p.order.clone();
                    Ok(Transformed::yes(Expr::AggregateFunction(f)))
                }
                e => Ok(Transformed::no(e)),
            })
            .data()
        };
        let names = NamePreserver::new_for_projection();
        let mut aggr = a.aggr_expr.iter().map(|e| Ok(names.save(e).restore(sorted(self.bound(e.clone(), &p.keys)?)?))).collect::<Result<Vec<_>>>()?;
        let (keys, rest) = self.apart(&p);
        aggr.extend(rest.into_iter().map(|c| first_value(Expr::Column(c.clone()), vec![]).alias_qualified(c.relation, c.name)));
        let sets = match a.group_expr.as_slice() {
            [Expr::GroupingSet(s)] => Some(s),
            _ => None,
        };
        // (keys first: `grouping()` counts a grouping's columns from its last)
        let group = keys.into_iter().chain(match sets {
            Some(_) => a.group_expr.iter().map(|e| self.bound(e.clone(), &p.keys)).collect::<Result<Vec<_>>>()?,
            None => self.named(&a.group_expr, &p.keys)?,
        });
        let mut plan = LogicalPlan::Aggregate(Aggregate::try_new(Arc::new(p.plan.clone()), group.collect(), aggr)?);
        // (more columns may give the grouping's number a wider type)
        let types = |s: &datafusion::common::DFSchema| s.iter().map(|(q, f)| (Column::new(q.cloned(), f.name()), f.data_type().clone())).collect::<HashMap<_, _>>();
        let (now, was) = (types(plan.schema()), types(&a.schema));
        let grouping = Column::new_unqualified(Aggregate::INTERNAL_GROUPING_ID);
        if now.get(&grouping) != was.get(&grouping) {
            let exprs = all(&plan).into_iter().map(|e| match (&e, was.get(&grouping)) {
                (Expr::Column(c), Some(t)) if *c == grouping => datafusion::logical_expr::cast(e, t.clone()).alias(Aggregate::INTERNAL_GROUPING_ID),
                _ => e,
            });
            plan = project(plan, exprs.collect())?;
        }
        // Over no rows, `()` gives its one row: every GROUP BY column NULL, and each aggregate of nothing.
        let groups = a.schema.fields().len() - a.aggr_expr.len();
        let nothing = |i: usize| -> Result<(Column, Expr)> {
            let (q, f) = a.schema.qualified_field(i);
            let c = Column::new(q.cloned(), f.name());
            let v = match i.checked_sub(groups) {
                Some(i) => match a.aggr_expr[i].clone().unalias() {
                    Expr::AggregateFunction(g) => g.func.default_value(f.data_type())?,
                    _ => ScalarValue::try_from(f.data_type())?,
                },
                None if c == grouping => ScalarValue::Int64(Some((1i64 << (groups - 1)) - 1)).cast_to(f.data_type())?,
                None => ScalarValue::try_from(f.data_type())?,
            };
            Ok((c, Expr::Literal(v, None)))
        };
        let alone = match sets {
            None => usize::from(a.group_expr.is_empty()),
            Some(GroupingSet::GroupingSets(s)) => s.iter().filter(|s| s.is_empty()).count(),
            Some(_) => 1,
        };
        if alone > 1 {
            return datafusion::common::not_impl_err!("GROUPING SETS with () more than once, in a subquery that reads the outer row: name it once");
        }
        let empty = (alone == 1).then(|| (0..a.schema.fields().len()).map(nothing).collect::<Result<_>>()).transpose()?;
        Ok(Pushed { plan, keys: p.keys, order: vec![], empty })
    }

    /// A LIMIT and an OFFSET, of each value's rows.
    fn limited(&self, l: &Limit, p: Pushed) -> Result<Option<Pushed>> {
        let Some(need) = self.reads(l.skip.iter().chain(&l.fetch).map(|e| e.as_ref()))? else { return Ok(None) };
        // (one read from the outer row may be NULL there: no OFFSET, or no LIMIT)
        let number = |e: &Expr, n: Option<usize>, none: u64, p: &Pushed| match n {
            Some(n) => Ok(lit(n as u64)),
            None => Ok::<_, datafusion::error::DataFusionError>(coalesce(vec![datafusion::logical_expr::cast(self.bound(e.clone(), &p.keys)?, DataType::UInt64), lit(none)])),
        };
        let (skip, fetch) = (l.get_skip_type()?, l.get_fetch_type()?);
        let one = matches!(skip, SkipType::Literal(0)) && matches!(fetch, FetchType::Literal(n) if n.is_none_or(|n| n > 0));
        if one && (p.empty.is_some() || crate::one_row::single(&l.input)) {
            return Ok(Some(p)); // (one row, or none)
        }
        let p = self.with(self.whole(p)?, &need)?;
        let skip = match (&l.skip, skip) {
            (None, _) | (_, SkipType::Literal(0)) => None,
            (Some(e), SkipType::Literal(n)) => Some(number(e, Some(n), 0, &p)?),
            (Some(e), _) => Some(number(e, None, 0, &p)?),
        };
        let fetch = match (&l.fetch, fetch) {
            (None, _) | (_, FetchType::Literal(None)) => None,
            (Some(e), FetchType::Literal(n)) => Some(number(e, n, 0, &p)?),
            (Some(e), _) => Some(number(e, None, i64::MAX as u64, &p)?),
        };
        self.numbered(p, skip, fetch).map(Some)
    }

    /// `p`'s rows after the first `skip` of each value's, and no more than `fetch` of them.
    fn numbered(&self, p: Pushed, skip: Option<Expr>, fetch: Option<Expr>) -> Result<Pushed> {
        if skip.is_none() && fetch.is_none() {
            return Ok(p);
        }
        // (nothing below read the outer row, nor do they: the first few of one order)
        let count = |n: &Option<Expr>| match n {
            None => Some(None),
            Some(Expr::Literal(ScalarValue::UInt64(Some(n)), _)) => usize::try_from(*n).ok().map(Some),
            Some(_) => None,
        };
        if let (true, Some(skip), Some(fetch)) = (p.keys.is_empty(), count(&skip), count(&fetch)) {
            let rows = LogicalPlanBuilder::from(p.plan);
            let rows = if p.order.is_empty() { rows } else { rows.sort(p.order.clone())? };
            return Ok(Pushed { plan: rows.limit(skip.unwrap_or(0), fetch)?.build()?, ..p });
        }
        let named = name(self.names, "row");
        let number = row_number().partition_by(self.apart(&p).0);
        // (an ORDER BY of nothing is another frame than none)
        let number = if p.order.is_empty() { number.build()? } else { number.order_by(p.order.clone()).build()? }.alias(&named);
        let plan = LogicalPlan::Window(Window::try_new(vec![number], Arc::new(p.plan))?);
        let row = || Expr::Column(Column::new_unqualified(&named));
        let mut by = vec![];
        if let Some(skip) = &skip {
            by.push(row().gt(skip.clone()));
        }
        if let Some(fetch) = fetch {
            by.push(row().lt_eq(match (skip, fetch) {
                (Some(Expr::Literal(ScalarValue::UInt64(Some(s)), _)), Expr::Literal(ScalarValue::UInt64(Some(f)), _)) => lit(s.saturating_add(f)),
                (Some(skip), fetch) => skip + fetch,
                (None, fetch) => fetch,
            }));
        }
        Ok(Pushed { plan: filter(plan, conjunction(by))?, ..p })
    }

    /// A join of two sides, each written so: their keys are one row's.
    fn joined(&self, j: &Join, l: Pushed, r: Pushed) -> Result<Option<Pushed>> {
        let on = j.on.iter().flat_map(|(l, r)| [l, r]);
        let (Some(need), Some(none)) = (self.reads(&j.filter)?, self.reads(on)?) else { return Ok(None) };
        if j.null_aware || !none.is_empty() {
            return Ok(None);
        }
        let make = |l: LogicalPlan, r: LogicalPlan, by: Vec<Expr>| -> Result<LogicalPlan> {
            Ok(LogicalPlan::Join(Join::try_new(Arc::new(l), Arc::new(r), j.on.clone(), conjunction(by), j.join_type, j.join_constraint, j.null_equality, false)?))
        };
        // The ON's terms and the keys', the outer columns read from one side's keys.
        let on = |keys: &BTreeMap<usize, Key>, both: Vec<Expr>| -> Result<Vec<Expr>> { j.filter.iter().map(|f| self.bound(f.clone(), keys)).chain(both.into_iter().map(Ok)).collect() };
        let with = |need: BTreeSet<usize>, of: &Pushed| need.into_iter().chain(of.keys.keys().copied()).collect::<BTreeSet<usize>>();
        Ok(Some(match j.join_type {
            JoinType::Inner => {
                let both = self.same(&l.keys, &r.keys);
                let mut keys = r.keys;
                keys.extend(l.keys);
                let p = Pushed { plan: make(l.plan, r.plan, both)?, keys, order: vec![], empty: None };
                return match &j.filter {
                    Some(f) => self.filtered(p, f.clone()),
                    None => Ok(Some(p)),
                };
            }
            // (a row of the kept side is one row for each value of the keys that the other side's rows, or the ON, hang on)
            JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                let l = self.with(l, &with(need, &r))?;
                let by = on(&l.keys, self.same(&l.keys, &r.keys))?;
                Pushed { plan: make(l.plan, r.plan, by)?, keys: l.keys, order: vec![], empty: None }
            }
            JoinType::Right | JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                let r = self.with(r, &with(need, &l))?;
                let by = on(&r.keys, self.same(&l.keys, &r.keys))?;
                Pushed { plan: make(l.plan, r.plan, by)?, keys: r.keys, order: vec![], empty: None }
            }
            JoinType::Full => {
                let need = with(with(need, &r), &l);
                let keys: BTreeMap<usize, Key> = need.iter().map(|i| (*i, Key { column: Column::new_unqualified(name(self.names, "outer")), strict: false })).collect();
                let (l, r) = (self.strictly(self.with(l, &need)?, &keys)?, self.strictly(self.with(r, &need)?, &keys)?);
                let by = on(&l.keys, self.same(&l.keys, &r.keys))?;
                let plan = make(l.plan, r.plan, by)?;
                let either = keys.iter().map(|(i, k)| coalesce(vec![Expr::Column(l.keys[i].column.clone()), Expr::Column(r.keys[i].column.clone())]).alias(&k.column.name));
                let exprs = j.schema.columns().into_iter().map(Expr::Column).chain(either).collect();
                Pushed { plan: project(plan, exprs)?, keys, order: vec![], empty: None }
            }
        }))
    }
}

/// `c`, or `empty` where no row was there to match (`there`, true in every row that was).
pub(crate) fn or_empty(there: &str, c: &Column, empty: Expr) -> Result<Expr> {
    match &empty {
        Expr::Literal(v, _) if v.is_null() => Ok(Expr::Column(c.clone())),
        _ => when(Expr::Column(Column::new_unqualified(there)).is_not_null(), Expr::Column(c.clone())).otherwise(empty),
    }
}
