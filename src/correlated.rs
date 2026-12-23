//! Subqueries that read the outer row, of any shape: `(SELECT max(y) FROM u WHERE u.y < t.x)`, `EXISTS (SELECT … OFFSET
//! 1)`, `x NOT IN (SELECT …)`, `CROSS JOIN LATERAL (SELECT … UNION ALL SELECT t.x)`. Postgres and DuckDB run each. DataFusion
//! makes a join of one whose WHERE is all it reads the outer row in, by equalities under an aggregate, and leaves any other
//! for the physical planner, which refuses it; a few it takes and answers wrong (an EXISTS over `count(*)`, which has a row
//! even when no row matched).
//!
//! `Correlated` (an analyzer rule) takes each that DataFusion doesn't (`stock` says which it does, and those keep their
//! plans): `pushed::Rows` writes the subquery to run once for all of the outer rows, and a join gives each outer row its
//! own (`attach` a value, `matching` a WHERE's EXISTS, IN, ANY or ALL, `beside` a LATERAL's rows). The innermost first, so a
//! subquery that reads a row two queries out is a step of the one between by the time that one's turn comes. `OuterTypes`: the
//! types of what those left to DataFusion read of the outer row.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::FieldRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{not_impl_err, Column, DataFusionError, DFSchema, DFSchemaRef, JoinType, NullEquality, Result};
use datafusion::functions_aggregate::expr_fn::{bool_or, count};
use datafusion::logical_expr::expr::{Case, SetQuantifier};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::logical_plan::{Distinct, DistinctOn, FetchType, Join, SkipType};
use datafusion::logical_expr::utils::{conjunction, split_conjunction};
use datafusion::logical_expr::{lit, not, when, BinaryExpr, Expr, ExprSchemable, Filter, LogicalPlan, LogicalPlanBuilder, Operator, SortExpr, Subquery};
use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;
use datafusion::optimizer::analyzer::AnalyzerRule;

use crate::optimize::{any_expr, any_in, any_step, expr_down, expr_up, exprs_mapped, plans_told, settled as settled_step, subqueries_mapped, Looks};
use crate::pushed::{join, lateral, matched, name, open, or_empty, project, subquery, Names, Pushed, Rows};
use crate::steady::steady;

/// The analyzer rule. Runs before type coercion, so what it writes is typed as the planner's own is, and after `OneRow`,
/// which gives one row to a scalar subquery that may have more.
#[derive(Debug)]
pub struct Correlated;

impl Looks for Correlated {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool { matches!(step, LogicalPlan::Join(j) if lateral(&j.right).is_some()) }

    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        subquery(e).is_some_and(|s| any_step(s, &mut |p| any_expr(p, &mut |e| matches!(e, Expr::OuterReferenceColumn(..)))))
    }

    fn analyze_told(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        let names = Names::default();
        plans_told(plan, &mut |p| {
            // (what a subquery reads of the outer row, told again where one inside it became a step of its own)
            if let LogicalPlan::Subquery(s) = &p {
                let reads = s.subquery.all_out_ref_exprs();
                if reads != s.outer_ref_columns {
                    return Ok(Transformed::yes(LogicalPlan::Subquery(Subquery { outer_ref_columns: reads, ..s.clone() })));
                }
                return Ok(Transformed::no(p));
            }
            Ok(match step(&p, &names)? {
                Some(p) => Transformed::yes(p),
                None => Transformed::no(p),
            })
        })
    }
}

/// An outer row's column that a subquery still reads (one left to DataFusion), typed as the outer step gives it once type
/// coercion has settled that step. The planner types it before: of `CASE WHEN a THEN an_int ELSE -0.5 END AS v` it says the
/// first value's INT, the step then gives a DECIMAL, and `EXISTS (SELECT 1 FROM c WHERE c.big > q.v)` compared with `v` cut to a
/// whole number, or was refused. Last of the rules before type coercion, which reads the types this one says.
#[derive(Debug)]
pub struct OuterTypes;

impl Looks for OuterTypes {
    fn looks(&self, step: &LogicalPlan, config: &ConfigOptions) -> bool { Correlated.looks(step, config) }

    fn looks_in(&self, e: &Expr, config: &ConfigOptions) -> bool { Correlated.looks_in(e, config) }

    fn analyze_told(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        plan.transform_up(|p| {
            if !crate::optimize::wants(self, &p, config) {
                return Ok(Transformed::no(p));
            }
            // (a LATERAL reads the join's left side, any other subquery what its step reads)
            let outer: Vec<&LogicalPlan> = match &p {
                LogicalPlan::Join(j) if lateral(&j.right).is_some() => vec![&j.left],
                p => p.inputs(),
            };
            let settled = |o: &LogicalPlan| TypeCoercion::new().analyze(o.clone(), config).map(|o| o.schema().clone());
            let Ok(types) = outer.into_iter().filter(|o| makes(o)).map(settled).collect::<Result<_>>().map(Types) else {
                return Ok(Transformed::no(p)); // (type coercion's to refuse, in its turn)
            };
            let read = |s: LogicalPlan| -> Result<Transformed<LogicalPlan>> {
                let t = types.told(s)?;
                let known = t.transformed;
                let mut t = self.analyze_told(t.data, config)?; // (and the subqueries inside it, of its own steps)
                t.transformed |= known;
                Ok(t)
            };
            match p {
                LogicalPlan::Join(mut j) if lateral(&j.right).is_some() => {
                    let right = read(j.right.as_ref().clone())?;
                    if !right.transformed {
                        return Ok(Transformed::no(LogicalPlan::Join(j)));
                    }
                    j.right = Arc::new(right.data);
                    LogicalPlan::Join(j).recompute_schema().map(Transformed::yes)
                }
                p => {
                    let t = subqueries_mapped(p, &mut |s| read(s))?;
                    if t.transformed { t.map_data(settled_step) } else { Ok(t) }
                }
            }
        })
    }
}

impl AnalyzerRule for OuterTypes {
    fn name(&self) -> &str { "pondra_outer_types" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> { self.analyze_told(plan, config).data() }
}

/// Whether a step of `p` makes columns, whose types type coercion may change; a table's own stay as they are.
fn makes(p: &LogicalPlan) -> bool {
    let keeps = |p: &LogicalPlan| matches!(p, LogicalPlan::TableScan(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Filter(_) | LogicalPlan::Join(_) | LogicalPlan::Sort(_) | LogicalPlan::Limit(_));
    p.exists(|p| Ok(!keeps(p))).unwrap_or(true)
}

/// The outer row's columns, with the types they have.
struct Types(Vec<DFSchemaRef>);

impl Types {
    /// The column a subquery's reads, as it is; None where it is known as that already, or isn't one of these.
    fn other(&self, f: &FieldRef, c: &Column) -> Option<FieldRef> {
        let t = self.0.iter().find_map(|s| Some(s.field(s.maybe_index_of_column(c)?).data_type()))?;
        (t != f.data_type()).then(|| Arc::new(f.as_ref().clone().with_data_type(t.clone())))
    }

    /// `s`, a subquery, with each of these columns that it reads as it is, those a subquery inside it reads too.
    fn told(&self, s: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let stale = any_step(&s, &mut |p| any_expr(p, &mut |e| matches!(e, Expr::OuterReferenceColumn(f, c) if self.other(f, c).is_some())));
        if !stale {
            return Ok(Transformed::no(s));
        }
        s.transform_up_with_subqueries(|p| {
            let p = exprs_mapped(p, &mut |e| {
                expr_up(e, &mut |e| match &e {
                    Expr::OuterReferenceColumn(f, c) => Ok(match self.other(f, c) {
                        Some(f) => Transformed::yes(Expr::OuterReferenceColumn(f, c.clone())),
                        None => Transformed::no(e),
                    }),
                    _ => Ok(Transformed::no(e)),
                })
            })?.data;
            Ok(Transformed::yes(match p {
                LogicalPlan::Subquery(s) => LogicalPlan::Subquery(Subquery { outer_ref_columns: s.subquery.all_out_ref_exprs(), ..s }),
                p => settled_step(p)?,
            }))
        })
    }
}

impl AnalyzerRule for Correlated {
    fn name(&self) -> &str { "pondra_correlated" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> { self.analyze_told(plan, config).data() }
}

/// What asks for a subquery's rows.
#[derive(Clone, Copy, PartialEq)]
enum Asks {
    /// EXISTS, and ANY and ALL, which DataFusion writes as EXISTS.
    Exists,
    In,
    Value,
    Lateral,
}

/// Where a subquery stands, by what becomes of one there that isn't this rule's.
#[derive(Clone, Copy, PartialEq)]
enum At {
    /// It is a whole term of a WHERE, under a NOT or not (`true`): DataFusion makes a semi or an anti join of it.
    Term(bool),
    /// In an expression, whose rows each have a mark of it (`optimize::SubqueriesMarked`, and DataFusion under an OR).
    Value,
    /// In a join's ON or a DISTINCT ON, where DataFusion takes none.
    Never,
}

impl At {
    /// Where what `e`, an expression there, is made of stands.
    fn under(self, e: &Expr) -> At {
        match (self, e) {
            (At::Term(not), Expr::Not(_)) => At::Term(!not),
            (At::Term(_), _) => At::Value,
            (at, _) => at,
        }
    }
}

/// `p` with its subqueries that are this rule's gone; None where it has none, or one that stays as it was.
fn step(p: &LogicalPlan, names: &Names) -> Result<Option<LogicalPlan>> {
    if let LogicalPlan::Join(j) = p {
        // (the planner marks one whose own steps read the left side, not one that a subquery inside it reads it in alone)
        let marked = lateral(&j.right);
        let s = marked.unwrap_or(&j.right);
        if marked.is_some() || open(s)?.iter().any(|(c, _)| j.left.schema().has_column(c)) {
            let filtered = filtered(j)?;
            let j = filtered.as_ref().unwrap_or(j);
            return match marked.is_some() && stock(Asks::Lateral, s, j.left.schema())? {
                true => Ok(filtered.map(LogicalPlan::Join)),
                false => beside(j, s, names),
            };
        }
    }
    let scope: Vec<&DFSchema> = p.inputs().iter().map(|i| i.schema().as_ref()).collect();
    let mut any = false;
    p.apply_expressions(|e| {
        any = match p {
            LogicalPlan::Filter(_) => terms(e).iter().try_fold(false, |any, e| Ok::<_, DataFusionError>(any || ours(e, &scope, At::Term(false))?))?,
            p => ours(e, &scope, value_at(p))?,
        };
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    match p {
        _ if !any => Ok(None),
        LogicalPlan::Filter(f) => kept(f, names),
        LogicalPlan::Join(j) => joined(j, names),
        _ => valued(p, names),
    }
}

/// `j`, a join to a LATERAL, with its keys as terms of its ON: USING and NATURAL make keys of theirs, which DataFusion's
/// rewrite of a LATERAL drops. None where it has none.
fn filtered(j: &Join) -> Result<Option<Join>> {
    if j.on.is_empty() {
        return Ok(None);
    }
    let strict = j.null_equality == NullEquality::NullEqualsNothing;
    let keys = j.on.iter().map(|(l, r)| matched(l.clone(), r.clone(), strict));
    let filter = conjunction(keys.chain(j.filter.clone()));
    Join::try_new(j.left.clone(), j.right.clone(), vec![], filter, j.join_type, j.join_constraint, j.null_equality, j.null_aware).map(Some)
}

/// The terms of a WHERE that must each hold: `NOT (a OR b)` is two, as DataFusion's simplifier makes them before it plans a
/// subquery among them.
fn terms(by: &Expr) -> Vec<Expr> {
    fn walk(e: &Expr, negated: bool, out: &mut Vec<Expr>) {
        match e {
            Expr::Not(e) => walk(e, !negated, out),
            Expr::BinaryExpr(b) if b.op == if negated { Operator::Or } else { Operator::And } => [&b.left, &b.right].into_iter().for_each(|e| walk(e, negated, out)),
            e => out.push(if negated { not(e.clone()) } else { e.clone() }),
        }
    }
    let mut out = vec![];
    walk(by, false, &mut out);
    out
}

/// Where the expressions of `p`, a step that isn't a WHERE, stand.
fn value_at(p: &LogicalPlan) -> At { if matches!(p, LogicalPlan::Join(_) | LogicalPlan::Distinct(_)) { At::Never } else { At::Value } }

/// Whether `e`, which stands at `at` in a step whose inputs have `scope`, holds a subquery this rule takes.
fn ours(e: &Expr, scope: &[&DFSchema], at: At) -> Result<bool> {
    let (mut at, mut any) = (at, false);
    e.apply(|e| {
        any = mine(e, scope, at)?;
        at = at.under(e);
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(any)
}

/// Whether `e` is a subquery this rule takes.
fn mine(e: &Expr, scope: &[&DFSchema], at: At) -> Result<bool> {
    let asks = match e {
        Expr::Exists(_) | Expr::SetComparison(_) => Asks::Exists,
        Expr::InSubquery(_) => Asks::In,
        Expr::ScalarSubquery(_) => Asks::Value,
        _ => return Ok(false),
    };
    let Some(s) = subquery(e) else { return Ok(false) };
    if open(s)?.is_empty() {
        return Ok(false);
    }
    let none = DFSchema::empty();
    let scope = scope.first().copied();
    let mut cast = false;
    if let Expr::InSubquery(x) = e {
        let reads = scope.unwrap_or(&none);
        // (DataFusion's anti join minds NULLs on one key alone)
        if matches!(at, At::Term(not) if x.negated != not) && (x.expr.nullable(reads).unwrap_or(true) || s.schema().fields().iter().any(|f| f.is_nullable())) {
            return Ok(true);
        }
        cast = x.expr.get_type(reads).map_or(true, |t| t != *s.schema().field(0).data_type());
    }
    let Some(below) = scope.filter(|_| at != At::Never).map(|scope| carried(asks, s, scope)).transpose()?.flatten() else { return Ok(true) };
    // (DataFusion casts an IN's value under its column's name, and carries the column up beside it: one name twice)
    Ok(cast && below.cols.contains(&column(s)))
}

/// What a subquery's step hands up to `carried`.
struct Below {
    /// The columns the terms that read the outer row compare, which DataFusion carries up to the join it makes.
    cols: BTreeSet<Column>,
    /// Whether each such term is an `=` of one column, all an aggregate lets past it.
    plain: bool,
    /// Whether an aggregate with no GROUP BY is under it.
    lone: bool,
}

/// Whether DataFusion makes a join of `plan`, a subquery of a step that reads `scope`, and gives it its answers (`carried`).
fn stock(asks: Asks, plan: &LogicalPlan, scope: &DFSchema) -> Result<bool> { Ok(carried(asks, plan, scope)?.is_some()) }

/// What DataFusion carries up from `plan`, a subquery of a step that reads `scope`, to the join it makes of it: it reads the
/// outer row in WHEREs alone, which every step over them lets past (its `PullUpCorrelatedExpr`). None: the subquery is one
/// that it refuses, or answers wrong; the shapes are tried in `tests/forms/correlated.slt`.
fn carried(asks: Asks, plan: &LogicalPlan, scope: &DFSchema) -> Result<Option<Below>> {
    if !open(plan)?.iter().all(|(c, _)| scope.has_column(c)) {
        return Ok(None); // (it reads a row further out)
    }
    fn walk(p: &LogicalPlan, asks: Asks) -> Result<Option<Below>> {
        if open(p)?.is_empty() {
            return Ok(Some(Below { cols: BTreeSet::new(), plain: true, lone: false }));
        }
        let reads = |e: &Expr| e.exists(|e| Ok(matches!(e, Expr::OuterReferenceColumn(..)) || subquery(e).map(open).transpose()?.is_some_and(|o| !o.is_empty())));
        if !matches!(p, LogicalPlan::Filter(_)) {
            for e in p.expressions() {
                if reads(&e)? {
                    return Ok(None);
                }
            }
        }
        Ok(match p {
            LogicalPlan::Filter(f) => {
                let Some(mut below) = walk(&f.input, asks)? else { return Ok(None) };
                for c in split_conjunction(&f.predicate) {
                    if !reads(c)? {
                        continue;
                    }
                    if below.lone || c.exists(|e| Ok(subquery(e).is_some()))? {
                        return Ok(None);
                    }
                    below.cols.extend(c.column_refs().into_iter().cloned());
                    below.plain &= matches!(c, Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) if [(left, right), (right, left)].iter().any(|(l, r)| {
                        matches!(l.as_ref(), Expr::Column(_)) && !r.any_column_refs()
                    }));
                }
                // (a HAVING of a LATERAL's, or of an EXISTS's: the row an empty group has is lost, or kept)
                (!below.lone || asks == Asks::Value).then_some(below)
            }
            LogicalPlan::Projection(x) => walk(&x.input, asks)?.filter(|b| !hides(p, &b.cols)),
            LogicalPlan::SubqueryAlias(x) => {
                let Some(below) = walk(&x.input, asks)? else { return Ok(None) };
                // (the alias keeps the columns it had: one its input gained isn't seen past it)
                if asks == Asks::Lateral && !below.cols.is_empty() {
                    return Ok(None);
                }
                let has = x.input.schema();
                let cols = below.cols.iter().map(|c| has.has_column(c).then(|| Column::new(Some(x.alias.clone()), &c.name))).collect::<Option<_>>();
                cols.map(|cols| Below { cols, ..below })
            }
            LogicalPlan::Aggregate(x) => {
                let lone = x.group_expr.is_empty();
                let below = walk(&x.input, asks)?.filter(|b| !b.lone && b.plain && !hides(p, &b.cols) && !x.group_expr.iter().any(|e| matches!(e, Expr::GroupingSet(_))));
                below.filter(|_| !lone || matches!(asks, Asks::Value | Asks::Lateral)).map(|b| Below { lone, ..b })
            }
            LogicalPlan::Distinct(Distinct::All(x)) => walk(x, asks)?.filter(|b| !b.lone && (b.plain || matches!(asks, Asks::Exists | Asks::In))),
            LogicalPlan::Limit(l) => {
                let some = matches!(l.get_skip_type()?, SkipType::Literal(0)) && matches!(l.get_fetch_type()?, FetchType::Literal(n) if n.is_none_or(|n| n > 0));
                match some && asks == Asks::Exists {
                    true => walk(&l.input, asks)?.filter(|b| !b.lone),
                    false => None,
                }
            }
            LogicalPlan::Join(j) if lateral(&j.right).is_none() => {
                let (l, r) = (walk(&j.left, asks)?, walk(&j.right, asks)?);
                let (Some(l), Some(r)) = (l, r) else { return Ok(None) };
                let one_side = matches!(j.join_type, JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti) && open(&j.right)?.is_empty();
                (!l.lone && !r.lone && (j.join_type == JoinType::Inner || one_side)).then(|| Below { cols: l.cols.into_iter().chain(r.cols).collect(), plain: l.plain && r.plain, lone: false })
            }
            _ => None, // (a sort, a window, a union, VALUES, a function's rows)
        })
    }
    // (it names what it carries up by the bare names: `a.id` and `b.id` were both the first of the two)
    let names = |b: &Below| b.cols.iter().map(|c| &c.name).collect::<BTreeSet<_>>().len() == b.cols.len();
    Ok(walk(plan, asks)?.filter(names))
}

/// Whether `p` gives a column of its own the bare name of one of `cols`, which is then ambiguous where DataFusion carries it
/// up: `(SELECT max(u.w) AS n FROM u WHERE u.n = o.x)`.
fn hides(p: &LogicalPlan, cols: &BTreeSet<Column>) -> bool {
    p.schema().iter().zip(p.expressions()).any(|((of, f), e)| of.is_none() && cols.iter().any(|c| c.name == *f.name() && !matches!(&e, Expr::Column(own) if own == c)))
}

/// Whether `plan` gives at most one row, whatever it reads.
fn single(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(a) if a.group_expr.is_empty() => true,
        LogicalPlan::Limit(l) => matches!(l.get_fetch_type(), Ok(FetchType::Literal(Some(0 | 1)))) || single(&l.input),
        LogicalPlan::EmptyRelation(_) => true,
        LogicalPlan::Values(v) => v.values.len() <= 1,
        LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Filter(_) | LogicalPlan::Sort(_) | LogicalPlan::Window(_) | LogicalPlan::Distinct(_) => plan.inputs().into_iter().all(single),
        LogicalPlan::Join(j) if lateral(&j.right).is_none() => match j.join_type {
            JoinType::Inner | JoinType::Left => single(&j.left) && single(&j.right),
            JoinType::LeftSemi | JoinType::LeftAnti => single(&j.left),
            _ => false,
        },
        _ => false,
    }
}

/// The outer rows for `s`, a subquery of a step that reads `base`.
fn rows<'a>(s: &LogicalPlan, base: &'a LogicalPlan, names: &'a Names) -> Result<Rows<'a>> {
    let cols = open(s)?.into_iter().filter(|(c, _)| base.schema().has_column(c)).collect();
    Ok(Rows { base, cols, names, again: Cell::new(false) })
}

impl Rows<'_> {
    /// `push`, where the outer rows are the same each time it reads them.
    fn once(&self, s: &LogicalPlan) -> Result<Option<Pushed>> {
        let p = self.push(s)?;
        self.sure().map(|_| p)
    }

    /// Refuses outer rows that are read again and may be others then (`steady`): an answer could miss them.
    fn sure(&self) -> Result<()> {
        if !self.again.get() || steady(self.base, &self.cols.iter().map(|(c, _)| c.clone()).collect())? {
            return Ok(());
        }
        let cols = self.cols.iter().map(|(c, _)| c.flat_name()).collect::<Vec<_>>().join(", ");
        not_impl_err!("a subquery reads {cols} of rows that a LIMIT, a window function or a sum of floats may give otherwise each time they are read: order those rows by a column that tells them apart, or keep them in a table first")
    }

    /// That an outer row's columns are `p`'s keys.
    fn mine(&self, p: &Pushed) -> Vec<Expr> { p.keys.iter().map(|(i, k)| matched(Expr::Column(self.cols[*i].0.clone()), Expr::Column(k.column.clone()), k.strict)).collect() }

    /// `e`, a value of the subquery's in the outer row's columns.
    fn outside(&self, e: Expr) -> Result<Expr> {
        expr_up(e, &mut |e| {
            Ok(match e {
                Expr::OuterReferenceColumn(_, c) if self.cols.iter().any(|(o, _)| *o == c) => Transformed::yes(Expr::Column(c)),
                e => Transformed::no(e),
            })
        })
        .data()
    }
}

/// `s`'s one column.
fn column(s: &LogicalPlan) -> Column { s.schema().columns().swap_remove(0) }

/// `now` with the one value `s` gives each of its rows, and the value. `now` is `base` with others beside it.
fn attach(now: LogicalPlan, base: &LogicalPlan, s: &LogicalPlan, names: &Names) -> Result<Option<(LogicalPlan, Expr)>> {
    if !single(s) || s.schema().fields().len() != 1 {
        return Ok(None);
    }
    let rows = rows(s, base, names)?;
    let Some(p) = rows.once(s)? else { return Ok(None) };
    let (value, there) = (name(names, "value"), name(names, "there"));
    let mut exprs = vec![Expr::Column(column(s)).alias(&value), lit(true).alias(&there)];
    exprs.extend(p.key_columns());
    let on = rows.mine(&p);
    let c = Column::new_unqualified(value);
    let e = match p.empty.as_ref().and_then(|e| e.first()) {
        Some((_, empty)) => or_empty(&there, &c, rows.outside(empty.clone())?)?,
        None => Expr::Column(c),
    };
    Ok(Some((join(now, project(p.plan, exprs)?, JoinType::Left, on)?, e)))
}

/// `e`, a column of `base`, as a subquery of a step over it reads it.
fn outer(e: &Expr, base: &DFSchema) -> Result<Expr> {
    e.clone()
        .transform_up(|e| {
            Ok(match e {
                Expr::Column(c) => {
                    let (q, f) = base.qualified_field_from_column(&c)?;
                    Transformed::yes(Expr::OuterReferenceColumn(f.clone(), Column::new(q.cloned(), f.name())))
                }
                e => Transformed::no(e),
            })
        })
        .data()
}

/// `e`, an EXISTS, an IN, an ANY or an ALL whose subquery is this rule's, as the one value it is: a subquery's of its own.
fn as_value(e: &Expr, base: &DFSchema) -> Result<Option<LogicalPlan>> {
    let ask = |s: &LogicalPlan, left: &Expr, op: Operator, all: bool| -> Result<Option<LogicalPlan>> {
        if left.exists(|e| Ok(subquery(e).is_some()))? {
            return Ok(None);
        }
        let is = Expr::BinaryExpr(BinaryExpr::new(Box::new(outer(left, base)?), op, Box::new(Expr::Column(column(s)))));
        // (ALL holds while no row says false, ANY where one says true; a NULL among the rest leaves it unknown)
        let decides = if all { not(is.clone()) } else { is.clone() };
        let plan = LogicalPlanBuilder::from(s.clone()).aggregate(Vec::<Expr>::new(), vec![bool_or(decides).alias("__decided"), bool_or(is.is_null()).alias("__unknown")])?;
        let (decided, unknown) = (Expr::Column(Column::new_unqualified("__decided")), Expr::Column(Column::new_unqualified("__unknown")));
        let value = when(decided.is_true(), lit(!all)).when(unknown.is_true(), Expr::Literal(datafusion::common::ScalarValue::Boolean(None), None)).otherwise(lit(all))?;
        Ok(Some(plan.project(vec![value.alias("__is")])?.build()?))
    };
    match e {
        Expr::Exists(x) => {
            let plan = LogicalPlanBuilder::from(x.subquery.subquery.as_ref().clone()).aggregate(Vec::<Expr>::new(), vec![count(lit(1i64)).alias("__n")])?;
            let n = Expr::Column(Column::new_unqualified("__n"));
            Ok(Some(plan.project(vec![if x.negated { n.eq(lit(0i64)) } else { n.gt(lit(0i64)) }.alias("__is")])?.build()?))
        }
        Expr::InSubquery(x) => match x.negated {
            false => ask(&x.subquery.subquery, &x.expr, Operator::Eq, false),
            true => ask(&x.subquery.subquery, &x.expr, Operator::NotEq, true),
        },
        Expr::SetComparison(x) => ask(&x.subquery.subquery, &x.expr, x.op, x.quantifier == SetQuantifier::All),
        _ => Ok(None),
    }
}

/// The rows a step reads, as its subqueries' values are put beside them.
struct Values<'a> {
    base: &'a LogicalPlan,
    now: LogicalPlan,
    names: &'a Names,
    /// Each subquery whose value is there, and the value.
    done: Vec<(Expr, Expr)>,
}

impl<'a> Values<'a> {
    fn new(base: &'a LogicalPlan, names: &'a Names) -> Self { Values { base, now: base.clone(), names, done: vec![] } }

    /// `e`, which stands at `at`, with the value of each subquery of this rule's in its place; None where one stays as it was.
    fn of(&mut self, e: Expr, at: At) -> Result<Option<Expr>> {
        let (mut stays, mut at) = (false, at);
        let e = expr_down(e, &mut |e| {
            if stays {
                return Ok(Transformed::no(e));
            }
            let here = at;
            at = at.under(&e);
            if !(matches!(e, Expr::Case(_)) && asks(&e)) && !mine(&e, &[self.base.schema()], here)? {
                return Ok(Transformed::no(e));
            }
            let value = match &e {
                Expr::Case(c) => self.case(c, at)?,
                e => self.value(e)?,
            };
            Ok(match value {
                Some(value) => Transformed::new(value, true, TreeNodeRecursion::Jump),
                None => {
                    stays = true;
                    Transformed::no(e)
                }
            })
        })?;
        Ok((!stays).then_some(e.data))
    }

    /// The value of `e`, a subquery, for each row.
    fn value(&mut self, e: &Expr) -> Result<Option<Expr>> {
        if let Some((_, value)) = self.done.iter().find(|(s, _)| s == e) {
            return Ok(Some(value.clone()));
        }
        let s = match e {
            Expr::ScalarSubquery(s) => Some(s.subquery.as_ref().clone()),
            e => as_value(e, self.base.schema())?,
        };
        let Some(s) = s else { return Ok(None) };
        let Some((now, value)) = attach(self.now.clone(), self.base, &s, self.names)? else { return Ok(None) };
        self.now = now;
        // (one written twice is worked out once, as DISTINCT ON's in its ORDER BY has to be; a volatile one each time)
        if !any_step(&s, &mut |p| any_expr(p, &mut |e| e.is_volatile_node())) {
            self.done.push((e.clone(), value.clone()));
        }
        Ok(Some(value))
    }

    /// A CASE: a subquery in one of its parts runs for the rows that come to that part, as Postgres runs it: `CASE WHEN t.d
    /// <> 0 THEN (SELECT max(u.x / t.d) FROM u) END` divides by no zero.
    fn case(&mut self, c: &Case, at: At) -> Result<Option<Expr>> {
        // Of the rows that come to the CASE, those no arm before `i` takes, and, for that arm's THEN, that it does.
        let come = |i: usize, taken: bool| {
            let arms = &c.when_then_expr[..i + usize::from(taken)];
            let told = !arms.is_empty() && !c.expr.iter().chain(arms.iter().map(|(when, _)| when)).any(|e| asks(e) || e.is_volatile());
            let arms = arms.iter().enumerate().map(|(at, (when, _))| (when.clone(), Box::new(lit(at == i)))).collect();
            told.then(|| Expr::Case(Case::new(c.expr.clone(), arms, Some(Box::new(lit(!taken))))))
        };
        let part = |values: &mut Self, e: &Expr, by: Option<Expr>| -> Result<Option<Box<Expr>>> {
            let Some(by) = by.filter(|_| asks(e)) else { return Ok(values.of(e.clone(), at)?.map(Box::new)) };
            let base = LogicalPlan::Filter(Filter::try_new(by, Arc::new(values.base.clone()))?);
            let mut own = Values { base: &base, now: values.now.clone(), names: values.names, done: values.done.clone() };
            let e = own.of(e.clone(), at)?;
            values.now = own.now;
            Ok(e.map(Box::new))
        };
        let of = match &c.expr {
            Some(e) => match part(self, e, None)? {
                Some(e) => Some(e),
                None => return Ok(None),
            },
            None => None,
        };
        let mut arms = vec![];
        for (i, (when, then)) in c.when_then_expr.iter().enumerate() {
            let (Some(when), Some(then)) = (part(self, when, come(i, false))?, part(self, then, come(i, true))?) else { return Ok(None) };
            arms.push((when, then));
        }
        let rest = match &c.else_expr {
            Some(e) => match part(self, e, come(arms.len(), false))? {
                Some(e) => Some(e),
                None => return Ok(None),
            },
            None => None,
        };
        Ok(Some(Expr::Case(Case::new(of, arms, rest))))
    }
}

/// Whether `e` holds a subquery.
fn asks(e: &Expr) -> bool { any_in(e, &mut |e| subquery(e).is_some()) }

/// `plan` with `schema`'s columns alone.
fn only(plan: LogicalPlan, schema: &DFSchema) -> Result<LogicalPlan> {
    match plan.schema().fields().len() == schema.fields().len() {
        true => Ok(plan),
        false => project(plan, schema.columns().into_iter().map(Expr::Column).collect()),
    }
}

/// A step that isn't a WHERE: each subquery's value is worked out beside what it reads.
fn valued(p: &LogicalPlan, names: &Names) -> Result<Option<LogicalPlan>> {
    let inputs = p.inputs();
    let [base] = inputs.as_slice() else { return Ok(None) };
    let mut values = Values::new(base, names);
    let (saved, mut exprs) = (NamePreserver::new(p), vec![]);
    for e in p.expressions() {
        let named = saved.save(&e);
        let Some(e) = values.of(e, value_at(p))? else { return Ok(None) };
        exprs.push(named.restore(e));
    }
    let made = match p {
        // (`with_new_exprs` takes none for this step)
        LogicalPlan::Distinct(Distinct::On(d)) => {
            let mut exprs = exprs.into_iter();
            let (on, list) = (exprs.by_ref().take(d.on_expr.len()).collect(), exprs.by_ref().take(d.select_expr.len()).collect());
            let sort = d.sort_expr.as_ref().map(|s| s.iter().zip(exprs).map(|(s, e)| SortExpr { expr: e, ..s.clone() }).collect());
            LogicalPlan::Distinct(Distinct::On(DistinctOn::try_new(on, list, sort, Arc::new(values.now))?))
        }
        p => p.with_new_exprs(exprs, vec![values.now])?,
    };
    only(made, p.schema()).map(Some)
}

/// A WHERE: its other terms first, so a subquery runs for the rows they keep; then each that is an EXISTS, an IN, an ANY or
/// an ALL as a join that keeps the rows it holds for, and the rest by their values.
fn kept(f: &Filter, names: &Names) -> Result<Option<LogicalPlan>> {
    let scope = [f.input.schema().as_ref()];
    let (mut plain, mut mine, mut rest) = (vec![], vec![], vec![]);
    for c in terms(&f.predicate) {
        match c {
            c if ours(&c, &scope, At::Term(false))? => mine.push(c),
            c if c.exists(|e| Ok(subquery(e).is_some()))? || c.is_volatile() => rest.push(c),
            c => plain.push(c),
        }
    }
    let base = match conjunction(plain) {
        Some(by) => LogicalPlan::Filter(Filter::try_new(by, Arc::clone(&f.input))?),
        None => f.input.as_ref().clone(),
    };
    let mut values = Values::new(&base, names);
    for c in mine {
        if let Some(now) = matching(&values.now, &base, &c, names)? {
            values.now = now;
            continue;
        }
        let Some(c) = values.of(c, At::Term(false))? else { return Ok(None) };
        rest.push(c);
    }
    let plan = match conjunction(rest) {
        Some(by) => LogicalPlan::Filter(Filter::try_new(by, Arc::new(values.now))?),
        None => values.now,
    };
    only(plan, f.input.schema()).map(Some)
}

/// `now`'s rows that a WHERE's term `c` holds for, where it is an EXISTS, an IN, an ANY or an ALL, or a NOT of one.
fn matching(now: &LogicalPlan, base: &LogicalPlan, c: &Expr, names: &Names) -> Result<Option<LogicalPlan>> {
    let (mut c, mut negated) = (c, false);
    while let Expr::Not(e) = c {
        (c, negated) = (e, !negated);
    }
    // The term that says of one of the subquery's rows that the outer row stays, or, where none may, that it goes.
    let is = |left: &Expr, op: Operator, value: &Column| Expr::BinaryExpr(BinaryExpr::new(Box::new(left.clone()), op, Box::new(Expr::Column(value.clone()))));
    let value = Column::new_unqualified(name(names, "value"));
    let (s, stays, by) = match c {
        Expr::Exists(x) => (&x.subquery, x.negated == negated, None),
        Expr::InSubquery(x) if x.negated == negated => (&x.subquery, true, Some(is(&x.expr, Operator::Eq, &value))),
        Expr::InSubquery(x) => (&x.subquery, false, Some(is(&x.expr, Operator::Eq, &value).is_not_false())),
        Expr::SetComparison(x) => match (x.quantifier == SetQuantifier::Any, negated) {
            (true, false) => (&x.subquery, true, Some(is(&x.expr, x.op, &value))),
            (true, true) => (&x.subquery, false, Some(is(&x.expr, x.op, &value).is_not_false())),
            (false, false) => (&x.subquery, false, Some(is(&x.expr, x.op, &value).is_not_true())),
            (false, true) => (&x.subquery, true, Some(is(&x.expr, x.op, &value).is_false())),
        },
        _ => return Ok(None),
    };
    if by.as_ref().map(|by| by.exists(|e| Ok(subquery(e).is_some()))).transpose()?.unwrap_or(false) {
        return Ok(None);
    }
    let s = s.subquery.as_ref();
    let rows = rows(s, base, names)?;
    let Some(p) = rows.once(s)? else { return Ok(None) };
    if p.empty.is_some() {
        // (it has a row for every outer row: an EXISTS holds, and what else asks reads the row as a value)
        return match by {
            None => Ok(Some(LogicalPlan::Filter(Filter::try_new(lit(stays), Arc::new(now.clone()))?))),
            Some(_) => Ok(None),
        };
    }
    let mut on = rows.mine(&p);
    let mut exprs = p.key_columns();
    if let Some(by) = by {
        exprs.push(Expr::Column(column(s)).alias(&value.name));
        on.push(by);
    }
    if exprs.is_empty() {
        exprs.push(lit(true).alias(&value.name));
    }
    join(now.clone(), project(p.plan, exprs)?, if stays { JoinType::LeftSemi } else { JoinType::LeftAnti }, on).map(Some)
}

/// A join whose ON holds a subquery. An inner join's is a WHERE over it; an outer join's is worked out beside the side it
/// reads, where it reads one alone.
fn joined(j: &Join, names: &Names) -> Result<Option<LogicalPlan>> {
    let Some(on) = &j.filter else { return Ok(None) };
    let bare = |filter: Option<Expr>, l: LogicalPlan, r: LogicalPlan| -> Result<LogicalPlan> {
        Ok(LogicalPlan::Join(Join::try_new(Arc::new(l), Arc::new(r), j.on.clone(), filter, j.join_type, j.join_constraint, j.null_equality, j.null_aware)?))
    };
    if j.join_type == JoinType::Inner {
        let pairs = bare(None, j.left.as_ref().clone(), j.right.as_ref().clone())?;
        return kept(&Filter::try_new(on.clone(), Arc::new(pairs))?, names);
    }
    if !matches!(j.join_type, JoinType::Left | JoinType::Right) {
        return Ok(None);
    }
    let (mut l, mut r) = (Values::new(&j.left, names), Values::new(&j.right, names));
    let scope = [j.left.schema().as_ref(), j.right.schema().as_ref()];
    let mut terms = vec![];
    for c in split_conjunction(on) {
        if !ours(c, &scope, At::Never)? {
            terms.push(c.clone());
            continue;
        }
        let mut of = vec![];
        c.apply(|e| {
            if let Some(s) = subquery(e) {
                of.extend(open(s)?.into_iter().map(|(c, _)| c));
                if !matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_)) {
                    of.extend(e.column_refs().into_iter().cloned());
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let on_one = |side: &DFSchema| of.iter().all(|c| side.has_column(c));
        let c = match (on_one(scope[0]), on_one(scope[1])) {
            (true, _) => l.of(c.clone(), At::Never)?,
            (_, true) => r.of(c.clone(), At::Never)?,
            _ => None,
        };
        let Some(c) = c else { return Ok(None) };
        terms.push(c);
    }
    only(bare(conjunction(terms), l.now, r.now)?, &j.schema).map(Some)
}

/// A join to a LATERAL subquery's rows.
fn beside(j: &Join, s: &LogicalPlan, names: &Names) -> Result<Option<LogicalPlan>> {
    let scope = [j.left.schema().as_ref(), j.right.schema().as_ref()];
    let asks = j.filter.as_ref().map(|f| ours(f, &scope, At::Never)).transpose()?.unwrap_or(false);
    if !matches!(j.join_type, JoinType::Inner | JoinType::Left) || asks {
        return Ok(None);
    }
    let rows = rows(s, &j.left, names)?;
    let Some(p) = rows.once(s)? else { return Ok(None) };
    // (an ON may drop the row an aggregate has for no rows: it has to be there to be dropped)
    let on_all = matches!(j.filter, None | Some(Expr::Literal(datafusion::common::ScalarValue::Boolean(Some(true)), _)));
    let p = if j.join_type == JoinType::Left && !on_all { rows.whole(p)? } else { p };
    rows.sure()?;
    let there = name(names, "there");
    let own = s.schema().columns().into_iter().zip(j.right.schema().iter()).map(|(c, (q, f))| Expr::Column(c).alias_qualified(q.cloned(), f.name()));
    let exprs = own.chain(p.key_columns()).chain(p.empty.iter().map(|_| lit(true).alias(&there))).collect();
    let mut on = rows.mine(&p);
    let right = project(p.plan, exprs)?;
    let plan = match p.empty {
        None => {
            on.extend(j.filter.clone().filter(|_| !on_all));
            join(j.left.as_ref().clone(), right, j.join_type, on)?
        }
        Some(empty) => {
            let plan = join(j.left.as_ref().clone(), right, JoinType::Left, on)?;
            let mut exprs: Vec<Expr> = j.left.schema().columns().into_iter().map(Expr::Column).collect();
            for (c, (_, empty)) in j.right.schema().columns().into_iter().zip(empty) {
                exprs.push(or_empty(&there, &c, rows.outside(empty)?)?.alias_qualified(c.relation.clone(), &c.name));
            }
            let plan = project(plan, exprs)?;
            match j.filter.clone().filter(|_| !on_all) {
                Some(by) => LogicalPlan::Filter(Filter::try_new(by, Arc::new(plan))?),
                None => plan,
            }
        }
    };
    only(plan, &j.schema).map(Some)
}
