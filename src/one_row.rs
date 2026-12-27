//! A scalar subquery that reads the outer row and isn't aggregated: `(SELECT c.price FROM changes c WHERE c.id = p.id)`,
//! in a SELECT, a WHERE or an UPDATE's SET. Postgres and DuckDB take it, and raise 21000 only when a row's subquery gives
//! more than one row. DataFusion turns a scalar subquery that reads the outer row into a join on the columns it reads, which
//! takes one row for each of their values, so it refuses one it can't prove gives at most one ("must be aggregated").
//!
//! `OneRow` (an analyzer rule) makes each into one DataFusion runs:
//! - One that may give more than one row (`many`): the subquery gives, for each value it is joined on, its rows' count and the first one's value, as a
//!   struct, and `pondra_one_row` outside takes the value, or raises 21000 for a row whose value gave more than one. The
//!   check is outside, in the row that asks, because the join works out every value's count, and a value no outer row
//!   asks for (one the WHERE outside leaves out) must raise nothing.
//! - With no FROM (`(SELECT z.n + 1)`, `(SELECT [z.n])`, `(SELECT z.n WHERE z.n > 1)`): its one expression, written in
//!   the outer row's columns, under `CASE WHEN p THEN … END` for a WHERE p. DataFusion's decorrelation reads an outer
//!   row only in a filter it can make a join's keys, so one in the select list stayed a subquery no physical plan runs.
//!   Only one that reads the outer row: one that doesn't is worked out once a statement, and `(SELECT random())` must
//!   give every row one value. One whose outer columns aren't all in its step's inputs (read two levels out) is left as
//!   it is, and one inside another's expression is taken with it, once its columns are in scope (`inlined`).
//!   `EXISTS (SELECT … [WHERE p])` with no FROM is `p IS TRUE` (true with no WHERE), and `NOT EXISTS` its negation.
//!
//! - One that may give no row, of a column that never is NULL (`(SELECT 1 FROM t WHERE …)`, `coalesce(v, 0)`): `pondra_or_null`
//!   of it, which says it may be (`bared`: not where that changes nothing). DataFusion takes the subquery's value for as sure as its column is, so an `IS NULL` of it was
//!   false whatever the rows, and its NULL was refused.
//!
//! A subquery that reads no outer row, or is aggregated to one group, or gives at most one row by its shape (`single`), is
//! left as it is. (Not one whose WHERE takes the first of a `row_number()`: DataFusion takes a number for a key of the
//! table's, and joins the subquery to the outer rows by it, once every row of the table is numbered.) What
//! DataFusion still can't join (one row by a table's key, a LIMIT, `c.day <= p.day`) is `correlated`'s, the rule after this
//! one.
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::compute::{is_null, nullif};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{exec_err, plan_err, Column, Dependency, JoinType, Result};
use datafusion::functions_aggregate::expr_fn::{first_value, sum};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::logical_plan::{Aggregate, FetchType, SkipType};
use datafusion::common::DFSchemaRef;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{lit, when, BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Subquery, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use crate::optimize::{wants, Looks};
use pondra_base::columnar;
use std::sync::Arc;

/// What a row whose subquery gave more than one row says (21000 by these words, `codes::by_words`): Postgres's words, and
/// what to write instead.
pub const MANY: &str = "more than one row returned by a subquery used as an expression: its WHERE matched more than one row for one row outside it. Pick one: an aggregate (max(…)), or ORDER BY … LIMIT 1";

/// The analyzer rule. Runs before type coercion, so what it adds is typed as the planner's own is.
#[derive(Debug)]
pub struct OneRow;

/// Whether an expression is a subquery `OneRow` rewrites (its look, and the rule's skip).
fn finds(e: &Expr) -> bool {
    matches!(e, Expr::ScalarSubquery(s) if many(s) || unsaid(s)) || outer_fromless(e).is_some()
}

/// The subquery of a scalar subquery or an EXISTS.
fn sub(e: &Expr) -> Option<&Subquery> {
    match e {
        Expr::ScalarSubquery(s) => Some(s),
        Expr::Exists(x) => Some(&x.subquery),
        _ => None,
    }
}

/// `e`'s FROM-less subquery (`fromless`), scalar or EXISTS, when it reads the outer row.
fn outer_fromless(e: &Expr) -> Option<(Expr, Option<Expr>)> {
    fromless(sub(e)?).filter(|(v, p)| reads_outer(v) || p.as_ref().is_some_and(reads_outer))
}

impl Looks for OneRow {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        finds(e)
    }
}

impl AnalyzerRule for OneRow {
    fn name(&self) -> &str { "pondra_one_row" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        // (most plans have no such subquery: they are handed back as they came, never rebuilt)
        let mut any = false;
        crate::optimize::steps_seen(&plan, &mut |p| {
            any = wants(self, p, config);
            Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })?;
        if !any {
            return Ok(plan);
        }
        crate::optimize::plans_told(plan, &mut |plan| {
            let scope: Vec<DFSchemaRef> = plan.inputs().iter().map(|i| Arc::clone(i.schema())).collect(); // (what the step's expressions read)
            let keeps = matches!(plan, LogicalPlan::Filter(_) | LogicalPlan::Join(_)); // (its condition keeps the rows it is true for)
            crate::optimize::named_exprs(plan, &mut |e| {
                let e = inlined(e, &scope, NESTED)?;
                let e = e.transform_data(|e| {
                    crate::optimize::expr_up(e, &mut |e| match e {
                        Expr::ScalarSubquery(s) if many(&s) => Ok(Transformed::yes(counted(s)?)),
                        Expr::ScalarSubquery(s) if unsaid(&s) => Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(or_null(), vec![Expr::ScalarSubquery(s)])))),
                        e => Ok(Transformed::no(e)),
                    })
                })?;
                if keeps { e.transform_data(bared) } else { Ok(e) }
            })
        })
        .data()
    }
}

/// Whether `s` may give an outer row more than one row: not where it reads none, gives more than one column (DataFusion's
/// error says so), or gives at most one row (`single`).
fn many(s: &Subquery) -> bool {
    s.subquery.schema().fields().len() == 1 && !single(&s.subquery) && crate::pushed::open(&s.subquery).is_ok_and(|o| !o.is_empty())
}

/// Whether `s` may give no row, which is NULL, though its one column says it never is.
fn unsaid(s: &Subquery) -> bool {
    matches!(s.subquery.schema().fields().as_ref(), [f] if !f.is_nullable()) && !some(&s.subquery)
}

/// `by`, a condition that keeps the rows it is true for, with a subquery as it was where `unsaid` changes nothing: a side of a
/// comparison that is a whole term of it. A NULL makes that no less false, and a scan finds rows by a key, and skips files, by a
/// bare subquery. (Not one written twice: DataFusion works it out once, in a column that says it holds no NULL.)
fn bared(by: Expr) -> Result<Transformed<Expr>> {
    let mut told: Vec<Expr> = vec![];
    crate::optimize::any_in(&by, &mut |e| {
        told.extend(told_null(e).map(|_| e.clone()));
        false
    });
    let once = |e: &Expr| told.iter().filter(|t| *t == e).count() == 1;
    let bare = |e: &mut Box<Expr>| match told_null(e).filter(|_| once(e)) {
        Some(s) => {
            **e = s.clone();
            true
        }
        None => false,
    };
    crate::optimize::expr_down(by, &mut |mut e| {
        let changed = match &mut e {
            Expr::BinaryExpr(b) if b.op == Operator::And => return Ok(Transformed::no(e)),
            Expr::Not(n) if matches!(n.as_ref(), Expr::BinaryExpr(b) if compares(b.op)) => return Ok(Transformed::no(e)),
            Expr::BinaryExpr(b) if compares(b.op) => bare(&mut b.left) | bare(&mut b.right),
            Expr::Between(b) if !b.negated => bare(&mut b.low) | bare(&mut b.high),
            _ => false,
        };
        Ok(Transformed::new(e, changed, TreeNodeRecursion::Jump))
    })
}

/// Whether `op` compares two values, and says NULL where one is.
fn compares(op: Operator) -> bool { matches!(op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq) }

/// The subquery that `e` is `pondra_or_null` of.
fn told_null(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::ScalarFunction(f) if f.func.inner().is::<OrNull>() => f.args.first(),
        _ => None,
    }
}

/// Whether `plan` gives a row whatever it reads.
fn some(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(a) => a.group_expr.is_empty(),
        LogicalPlan::EmptyRelation(r) => r.produce_one_row,
        LogicalPlan::Values(v) => !v.values.is_empty(),
        LogicalPlan::Limit(l) => matches!(l.get_skip_type(), Ok(SkipType::Literal(0))) && matches!(l.get_fetch_type(), Ok(FetchType::Literal(None | Some(1..)))) && some(&l.input),
        LogicalPlan::Sort(s) if s.fetch == Some(0) => false,
        LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Sort(_) | LogicalPlan::Window(_) | LogicalPlan::Distinct(_) => plan.inputs().into_iter().all(some),
        _ => false,
    }
}

/// Whether `plan` gives at most one row, whatever it reads.
pub(crate) fn single(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(a) => one_group(a, false),
        LogicalPlan::Limit(l) => matches!(l.get_fetch_type(), Ok(FetchType::Literal(Some(0 | 1)))) || single(&l.input),
        LogicalPlan::Sort(s) if matches!(s.fetch, Some(0 | 1)) => true, // (a LIMIT over a sort is the sort's own)
        LogicalPlan::EmptyRelation(_) => true,
        LogicalPlan::Values(v) => v.values.len() <= 1,
        LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Sort(_) | LogicalPlan::Window(_) | LogicalPlan::Distinct(_) => plan.inputs().into_iter().all(single),
        LogicalPlan::Filter(_) | LogicalPlan::Join(_) => found(plan),
        _ => false,
    }
}

/// A column, and what a row's `=` says it is.
type Asked<'a> = (Column, &'a Expr);

/// The columns that the `=`s among the terms of `by` say a value of.
fn equals(by: &Expr) -> impl Iterator<Item = Asked<'_>> {
    split_conjunction(by).into_iter().flat_map(|t| match t {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) => equal(left, right).collect(),
        _ => vec![],
    })
}

/// What `l = r` says of each side that is a column.
fn equal<'a>(l: &'a Expr, r: &'a Expr) -> impl Iterator<Item = Asked<'a>> { [(l, r), (r, l)].into_iter().filter_map(|(c, v)| Some((c.try_as_col()?.clone(), v))) }

/// A relation that WHEREs and joins read, and the `=`s that choose its rows.
struct Read<'a> {
    relation: &'a LogicalPlan,
    asked: Vec<Asked<'a>>,
    /// Those (by their places) of the side that each outer join it is on the other side of keeps.
    after: Vec<std::ops::Range<usize>>,
}

/// Whether WHEREs and joins give at most one row: each relation under them gives one, or is asked for one by its key, with
/// what is no column's (a constant, the outer row's) or a column's of a relation found so already: `FROM orders o JOIN
/// customers c ON c.id = o.customer WHERE o.id = 7`. One that an outer join fills with NULLs is found only once all it keeps
/// is: whether its row is there goes by the row beside it, so a value of it isn't one before that (`FROM l LEFT JOIN r ON r.id = 5
/// AND l.flag WHERE l.id = coalesce(r.x, 7)`).
fn found(plan: &LogicalPlan) -> bool {
    let mut all = vec![];
    if !relations(plan, vec![], &mut all) {
        return false;
    }
    let mut is = vec![false; all.len()];
    let mut told: Vec<&DFSchemaRef> = vec![];
    while is.contains(&false) {
        let next = all.iter().enumerate().position(|(i, Read { relation, asked, after })| {
            !is[i] && after.iter().cloned().flatten().all(|k| is[k]) && (by_key(relation, asked.clone(), &told) || !matches!(relation, LogicalPlan::Join(_)) && single(relation))
        });
        let Some(i) = next else { return false };
        is[i] = true;
        told.push(all[i].relation.schema());
    }
    true
}

/// Puts in `out` each relation that `plan`, WHEREs and joins of them, reads, with the `=`s that choose its rows: those of
/// `asked`, which are `plan`'s own, and of what is over it there. False where a join may give a relation's row more than once
/// whatever the `=`s.
fn relations<'a>(plan: &'a LogicalPlan, mut asked: Vec<Asked<'a>>, out: &mut Vec<Read<'a>>) -> bool {
    match plan {
        LogicalPlan::Filter(f) => {
            asked.extend(equals(&f.predicate));
            relations(&f.input, asked, out)
        }
        LogicalPlan::Join(j) if crate::pushed::lateral(&j.right).is_none() => {
            let on = || j.on.iter().flat_map(|(l, r)| equal(l, r)).chain(j.filter.iter().flat_map(equals)).chain(asked.iter().cloned()).collect::<Vec<_>>();
            let (kept, filled) = match j.join_type {
                JoinType::Inner => return relations(&j.left, on(), out) && relations(&j.right, on(), out),
                JoinType::LeftSemi | JoinType::LeftAnti => return relations(&j.left, asked, out),
                JoinType::Left => (&j.left, &j.right),
                JoinType::Right => (&j.right, &j.left),
                _ => return false,
            };
            // (its ON chooses the filled side's rows alone)
            let (on, from) = (on(), out.len());
            if !relations(kept, asked, out) {
                return false;
            }
            let to = out.len();
            let both = relations(filled, on, out);
            out[to..].iter_mut().for_each(|r| r.after.push(from..to));
            both
        }
        relation => {
            out.push(Read { relation, asked, after: vec![] });
            true
        }
    }
}

/// Whether `asked` asks `relation` for one row by a key it, or the table it reads under other names, tells (`true_keys::Relations`):
/// each column of the key equal to one value, that one key alone can equal: not `id = 9007199254740993.0`, which more than one
/// is as a DOUBLE, nor `id::text = …`, whose column isn't the key. (Not by a `row_number()`, the module's doc.)
fn by_key(relation: &LogicalPlan, asked: Vec<Asked>, told: &[&DFSchemaRef]) -> bool {
    let schema = relation.schema();
    let one = |v: &Expr, own: &Field| {
        let from = match v.column_refs() {
            read if read.is_empty() => schema,
            read => match told.iter().find(|t| read.iter().all(|c| t.has_column(c))) {
                Some(t) => t,
                None => return false,
            },
        };
        let steady = !v.is_volatile() && !crate::optimize::any_in(v, &mut |e| crate::pushed::subquery(e).is_some());
        steady && !crate::outer_rows::loose(own) && v.get_type(from.as_ref()).is_ok_and(|t| crate::pushed::holds(&t, own.data_type()).is_some())
    };
    let is = |i: &usize| {
        let (own, column) = (schema.field(*i), Column::from(schema.qualified_field(*i)));
        asked.iter().any(|(c, v)| *c == column && one(v, own))
    };
    if schema.functional_dependencies().iter().any(|d| d.mode == Dependency::Single && !d.nullable && !d.source_indices.is_empty() && d.source_indices.iter().all(is)) {
        return !crate::optimize::any_step(relation, &mut |p| matches!(p, LogicalPlan::Window(_)));
    }
    // (a projection tells a key of its columns by one name of each alone, and none where a step over it takes another)
    let below = |of: &dyn Fn(usize) -> Option<Column>| asked.iter().filter_map(|(c, v)| Some((of(schema.maybe_index_of_column(c)?)?, *v))).collect();
    match relation {
        LogicalPlan::Projection(p) => by_key(&p.input, below(&|i| p.expr[i].clone().unalias().try_as_col().cloned()), told),
        LogicalPlan::SubqueryAlias(a) => by_key(&a.input, below(&|i| Some(Column::from(a.input.schema().qualified_field(i)))), told),
        LogicalPlan::Filter(f) => by_key(&f.input, asked, told),
        _ => false,
    }
}

/// Whether `a` has one group: no GROUP BY, or one of columns that the WHERE under it has equal to a value each: one read of
/// the outer row's columns (`outer`), or a constant too.
pub(crate) fn one_group(a: &Aggregate, outer: bool) -> bool {
    let (mut told, mut p) = (vec![], a.input.as_ref());
    while let LogicalPlan::Filter(f) = p {
        for c in split_conjunction(&f.predicate) {
            if let Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) = c {
                let one = |e: &Expr| !e.any_column_refs() && !e.is_volatile() && (!outer || reads_outer(e));
                told.extend([(left, right), (right, left)].into_iter().filter(|(_, by)| one(by)).map(|(e, _)| e.as_ref()));
            }
        }
        p = &f.input;
    }
    a.group_expr.iter().all(|g| told.contains(&g))
}

/// How many FROM-less subqueries, one inside another's expression, `inlined` takes at once.
const NESTED: usize = 8;

/// A FROM-less scalar subquery's one expression and its WHERE: `SELECT v [WHERE p] [LIMIT n]` over no table (DataFusion's
/// one-row relation), `n` at least 1 and no OFFSET. None for any other plan, or a `v` or `p` that aggregates, holds a
/// window, or holds a subquery that isn't itself such a one (`(SELECT max(z.n))` aggregates in the outer query: not this).
fn fromless(s: &Subquery) -> Option<(Expr, Option<Expr>)> {
    let mut p = s.subquery.as_ref();
    let x = loop {
        p = match p {
            LogicalPlan::SubqueryAlias(x) => x.input.as_ref(),
            LogicalPlan::Limit(l) if matches!(l.get_skip_type(), Ok(SkipType::Literal(0))) && matches!(l.get_fetch_type(), Ok(FetchType::Literal(None | Some(1..)))) => l.input.as_ref(),
            LogicalPlan::Projection(x) if x.expr.len() == 1 => break x,
            _ => return None,
        };
    };
    let one_row = |p: &LogicalPlan| matches!(p, LogicalPlan::EmptyRelation(r) if r.produce_one_row);
    let p = match x.input.as_ref() {
        r if one_row(r) => None,
        LogicalPlan::Filter(f) if one_row(&f.input) => Some(f.predicate.clone()),
        _ => return None,
    };
    let v = x.expr[0].clone().unalias();
    let plain = |e: &Expr| {
        !crate::optimize::any_in(e, &mut |e| match sub(e) {
            Some(n) => fromless(n).is_none(),
            None => matches!(e, Expr::AggregateFunction(_) | Expr::WindowFunction(_) | Expr::InSubquery(_)),
        })
    };
    (plain(&v) && p.as_ref().is_none_or(plain)).then_some((v, p))
}

/// Does `e` read the outer row: an outer column of its own, or of a FROM-less subquery inside it (`fromless`'s, which
/// `inlined` takes with it).
fn reads_outer(e: &Expr) -> bool {
    crate::optimize::any_in(e, &mut |e| matches!(e, Expr::OuterReferenceColumn(..)) || outer_fromless(e).is_some())
}

/// `e` with each FROM-less subquery that reads the outer row (`fromless`, `reads_outer`) written in place: its expression,
/// each outer column of its own a column of the step that holds it, under `CASE WHEN p THEN … END` for a WHERE p (no row:
/// NULL); an EXISTS as `p IS TRUE` (true with no WHERE), negated for NOT EXISTS. One whose own outer columns aren't all
/// in `scope` (the step's inputs' schemas: a column read two levels out) is left as it is. What is written in place is
/// looked at again, `depth` more times: a FROM-less subquery inside its expression reads the outer row too, and its
/// columns are in scope now.
fn inlined(e: Expr, scope: &[DFSchemaRef], depth: usize) -> Result<Transformed<Expr>> {
    crate::optimize::expr_up(e, &mut |e| {
        let Some((v, p)) = outer_fromless(&e) else { return Ok(Transformed::no(e)) };
        let mut own = vec![]; // (its own outer columns: those of a subquery inside it are that one's)
        for x in std::iter::once(&v).chain(p.as_ref()) {
            crate::optimize::expr_seen(x, &mut |x| {
                if let Expr::OuterReferenceColumn(_, c) = x {
                    own.push(c.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        if !own.iter().all(|c| scope.iter().any(|s| s.has_column(c))) {
            return Ok(Transformed::no(e));
        }
        let here = |x: Expr| crate::optimize::expr_up(x, &mut |x| match x {
            Expr::OuterReferenceColumn(_, c) => Ok(Transformed::yes(Expr::Column(c))),
            x => Ok(Transformed::no(x)),
        }).data();
        let one = match (&e, p) {
            (Expr::Exists(x), None) => lit(!x.negated),
            (Expr::Exists(x), Some(p)) if x.negated => here(p)?.is_not_true(),
            (Expr::Exists(_), Some(p)) => here(p)?.is_true(),
            (_, None) => here(v)?,
            (_, Some(p)) => when(here(p)?, here(v)?).end()?,
        };
        Ok(Transformed::yes(match depth {
            0 => one,
            _ => inlined(one, scope, depth - 1)?.data,
        }))
    })
}

/// What the count and the first value are called in the aggregate `counted` adds, and the struct of both over it.
const COUNT: &str = "__pondra_one_row_n";
const VALUE: &str = "__pondra_one_row_v";
const ONE: &str = "__pondra_one_row";

/// `s`, a subquery that may give more than one row, as one that gives its rows' count and first value, under
/// `pondra_one_row`: `(SELECT named_struct('n', sum(1), 'v', first_value(x)) FROM (s))`. `sum(1)` and not `count(*)`: no
/// row gives NULL, as the join gives a row outside nothing matched, and DataFusion's count of an empty group is a case
/// of its own. Either way `pondra_one_row` of it is NULL.
fn counted(s: Subquery) -> Result<Expr> {
    let inner = Arc::unwrap_or_clone(s.subquery);
    let (qualifier, field) = inner.schema().qualified_field(0);
    let (value, of) = (Expr::Column(Column::from((qualifier, field))), Arc::clone(field));
    let plan = LogicalPlanBuilder::from(inner)
        .aggregate(Vec::<Expr>::new(), vec![sum(lit(1i64)).alias(COUNT), first_value(value, vec![]).alias(VALUE)])?
        .project(vec![datafusion::functions::core::expr_fn::named_struct(vec![lit("n"), Expr::Column(Column::from_name(COUNT)), lit("v"), Expr::Column(Column::from_name(VALUE))]).alias(ONE)])? // (a name of its own: the join DataFusion makes groups it by the columns it reads from the outer row, and one of the same name beside them would be one twice)
        .build()?;
    let counted = Expr::ScalarSubquery(Subquery { subquery: Arc::new(plan), outer_ref_columns: s.outer_ref_columns, spans: s.spans });
    Ok(Expr::ScalarFunction(ScalarFunction::new_udf(udf(of), vec![counted])))
}

/// `pondra_one_row`, built for each plan that needs it. Not registered in any session, as `pondra_divide` isn't: no SQL
/// names it (a plan goes to another node as its text, planned there again), and a name would be a function users could
/// call.
fn udf(of: FieldRef) -> Arc<ScalarUDF> { Arc::new(ScalarUDF::new_from_impl(Pick { signature: Signature::any(1, Volatility::Immutable), of })) }

/// `pondra_one_row(s)`: `s`'s value, a struct of a subquery's count and first value (`counted`); NULL when it is NULL (no
/// row matched); 21000 when its count is more than one.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Pick {
    signature: Signature,
    /// The subquery's column: what it says of its values beside their Arrow type, a jsonb or a uuid, is the value's too (the struct
    /// between them says none of it, so a jsonb sorted and compared as its text).
    of: FieldRef,
}

impl ScalarUDFImpl for Pick {
    fn name(&self) -> &str { "pondra_one_row" }

    fn signature(&self) -> &Signature { &self.signature }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match &args[0] {
            DataType::Struct(fields) if fields.len() == 2 => Ok(fields[1].data_type().clone()),
            t => plan_err!("pondra_one_row takes a subquery's count and value, not {t}"),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let held = self.return_type(&[args.arg_fields[0].data_type().clone()])?;
        Ok(Arc::new(Field::new(self.name(), held, true).with_metadata(self.of.metadata().clone())))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let a = args.args[0].to_array(args.number_rows)?;
            let s = a.as_struct();
            let n = s.column(0).as_primitive::<Int64Type>();
            if (0..s.len()).any(|i| s.is_valid(i) && n.is_valid(i) && n.value(i) > 1) {
                return exec_err!("{MANY}");
            }
            let v = match s.null_count() {
                0 => s.column(1).clone(),
                _ => nullif(s.column(1), &is_null(&a)?)?,
            };
            Ok(v)
        })
    }
}

/// `pondra_or_null`, built for each plan that needs it, and named in no session, as `udf`.
pub(crate) fn or_null() -> Arc<ScalarUDF> { Arc::new(ScalarUDF::new_from_impl(OrNull { signature: Signature::any(1, Volatility::Immutable) })) }

/// Whether `e` is a `pondra_or_null`, which hands its value on as it is.
pub(crate) fn or_null_of(e: &Arc<dyn PhysicalExpr>) -> bool { e.downcast_ref::<ScalarFunctionExpr>().is_some_and(|f| f.fun().inner().is::<OrNull>()) }

/// `pondra_or_null(x)`: `x`, which may be NULL whatever it says of itself (`unsaid`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct OrNull {
    signature: Signature,
}

impl ScalarUDFImpl for OrNull {
    fn name(&self) -> &str { "pondra_or_null" }

    fn signature(&self) -> &Signature { &self.signature }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> { Ok(args[0].clone()) }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> { Ok(Arc::new(args.arg_fields[0].as_ref().clone().with_nullable(true))) }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> { Ok(args.args[0].clone()) }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// A session as a node's (`engine::session`), with `products` (1, 2, 3, 4) and `changes`: product 1 changed once, 2
    /// twice (20 on day 1, 21 on day 2), 3 never, and 4 three times (41, 42 and 43 on days 1, 3 and 2).
    async fn session() -> SessionContext {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (name, sql) in [
            ("products", "SELECT * FROM (VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'a'), (4, 40, 'b')) AS x(product_id, list_price, cat)"),
            ("changes", "SELECT * FROM (VALUES (1, 11, 1), (2, 20, 1), (2, 21, 2), (4, 41, 1), (4, 42, 3), (4, 43, 2)) AS y(product_id, list_price, day)"),
        ] {
            ctx.sql(&format!("CREATE TABLE {name} AS {sql}")).await.unwrap().collect().await.unwrap(); // (a table scanned, as a node's are)
        }
        ctx
    }

    /// The rows of `sql`, each as its columns' text joined by commas, sorted; or the error's words.
    async fn rows(ctx: &SessionContext, sql: &str) -> Result<Vec<String>, String> {
        let batches = async { ctx.sql(sql).await?.collect().await }.await.map_err(|e| crate::codes::words(&e.into()))?;
        let mut out = vec![];
        for b in batches {
            for r in 0..b.num_rows() {
                out.push(b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join(","));
            }
        }
        out.sort();
        Ok(out)
    }

    fn want(rows: &[&str]) -> Result<Vec<String>, String> { Ok(rows.iter().map(|s| s.to_string()).collect()) }

    /// A subquery that reads the outer row and isn't aggregated answers each row's one value, NULL where none matched,
    /// in a select list, a WHERE and inside an expression; a value the outer WHERE leaves out may match many and raises
    /// nothing.
    /// `pondra_one_row` is the rule's, as `pondra_divide` is: no session knows it by name, so no user calls it.
    #[tokio::test]
    async fn no_session_names_its_functions() {
        use datafusion::execution::FunctionRegistry;
        let ctx = session().await;
        for name in ["pondra_one_row", "pondra_or_null", crate::divide::NAME] {
            assert!(ctx.udf(name).is_err(), "{name} is in the session");
            assert!(ctx.sql(&format!("SELECT {name}(1)")).await.is_err(), "{name} is called by name");
        }
    }

    #[tokio::test]
    async fn a_subquery_of_the_outer_row_gives_its_one_row() {
        let ctx = session().await;
        let one = "(SELECT c.list_price FROM changes c WHERE c.product_id = p.product_id)";
        assert_eq!(rows(&ctx, &format!("SELECT p.product_id, {one} AS np FROM products p WHERE p.product_id IN (1, 3)")).await, want(&["1,11", "3,"]));
        assert_eq!(rows(&ctx, &format!("SELECT p.product_id FROM products p WHERE p.product_id IN (1, 3) AND {one} > 10")).await, want(&["1"]));
        assert_eq!(rows(&ctx, &format!("SELECT p.product_id, coalesce({one}, p.list_price) + 1 AS np FROM products p WHERE p.product_id < 2 OR p.product_id = 3")).await, want(&["1,12", "3,31"]));
        // (a second column of the outer row, in an expression, and the subquery's own expression)
        let two = "(SELECT c.list_price * 2 FROM changes c WHERE c.product_id = p.product_id AND c.list_price = p.list_price + 1)";
        assert_eq!(rows(&ctx, &format!("SELECT p.product_id, {two} AS d FROM products p")).await, want(&["1,22", "2,42", "3,", "4,82"]));
        assert_eq!(rows(&ctx, "SELECT p.product_id, (SELECT c.product_id FROM changes c WHERE c.product_id = p.product_id) AS v FROM products p WHERE p.product_id IN (1, 3)").await, want(&["1,1", "3,"]));
        // (DataFusion's own forms, as before: aggregated, and reading no outer row)
        assert_eq!(rows(&ctx, "SELECT p.product_id, (SELECT max(c.list_price) FROM changes c WHERE c.product_id = p.product_id) AS m FROM products p").await, want(&["1,11", "2,21", "3,", "4,43"]));
        assert_eq!(rows(&ctx, "SELECT (SELECT c.list_price FROM changes c WHERE c.product_id = 1) AS v").await, want(&["11"]));
    }

    /// A subquery with no FROM that reads the outer row is its expression, in the outer row's columns: NULL where its WHERE
    /// fails or its column is NULL, under a LIMIT, one inside another, in a WHERE, and an array of the outer column. One
    /// that reads no outer row is DataFusion's, worked out once: `(SELECT random())` gives every row one value.
    #[tokio::test]
    async fn a_subquery_with_no_from_is_its_expression() {
        let ctx = session().await;
        let z = "FROM (VALUES (1), (2), (NULL)) AS z(n)";
        for (sql, want_rows) in [
            ("SELECT z.n, (SELECT z.n + 1) AS a", &[",", "1,2", "2,3"][..]),
            ("SELECT z.n, (SELECT z.n WHERE z.n > 1) AS a", &[",", "1,", "2,2"]),
            ("SELECT z.n, (SELECT z.n + 1 LIMIT 1) AS a", &[",", "1,2", "2,3"]),
            ("SELECT z.n, (SELECT (SELECT z.n + 1)) AS a", &[",", "1,2", "2,3"]),
            ("SELECT z.n, (SELECT (SELECT z.n * 10 WHERE z.n > 1) + 1) AS a", &[",", "1,", "2,21"]),
        ] {
            assert_eq!(rows(&ctx, &format!("{sql} {z}")).await, want(want_rows), "{sql}");
        }
        assert_eq!(rows(&ctx, &format!("SELECT z.n {z} WHERE (SELECT z.n) > 1")).await, want(&["2"]));
        // (`make_array`, as Pondra's front writes `[z.n]` and `ARRAY[z.n]`: DataFusion's own planner of an array literal loses the
        // outer query's columns, so a bare session can't plan it; tests/forms/fromless_subqueries.slt has both spellings)
        assert_eq!(rows(&ctx, "SELECT z.n, (SELECT make_array(z.n)) AS a FROM (VALUES (1), (2)) AS z(n)").await, want(&["1,[1]", "2,[2]"]));
        assert_eq!(rows(&ctx, "SELECT p.product_id, (SELECT p.list_price + c.day) AS a FROM products p JOIN changes c ON c.product_id = p.product_id WHERE p.product_id = 2").await, want(&["2,21", "2,22"]));
        assert_eq!(rows(&ctx, "SELECT count(DISTINCT r) AS n FROM (SELECT (SELECT random()) AS r FROM generate_series(1, 3)) t").await, want(&["1"]));
        // (EXISTS with no FROM: true with no WHERE, its WHERE IS TRUE with one, negated by NOT)
        for (sql, want_rows) in [
            ("SELECT z.n, EXISTS (SELECT z.n) AS a", &[",true", "1,true", "2,true"][..]),
            ("SELECT z.n, EXISTS (SELECT 1 WHERE z.n > 1) AS a", &[",false", "1,false", "2,true"]),
            ("SELECT z.n, NOT EXISTS (SELECT 1 WHERE z.n > 1) AS a", &[",true", "1,true", "2,false"]),
            ("SELECT z.n, (SELECT z.n WHERE EXISTS (SELECT 1 WHERE z.n > 1)) AS a", &[",", "1,", "2,2"]),
        ] {
            assert_eq!(rows(&ctx, &format!("{sql} {z}")).await, want(want_rows), "{sql}");
        }
        assert_eq!(rows(&ctx, &format!("SELECT z.n {z} WHERE EXISTS (SELECT 1 WHERE z.n > 1)")).await, want(&["2"]));
    }

    /// A subquery that gives no row is NULL though its column never is one: read, tested, and under a function, whether it reads
    /// the outer row or not; one that always has a row keeps its word.
    #[tokio::test]
    async fn no_row_is_null_whatever_the_column_says() {
        let ctx = session().await;
        for (value, gives) in [
            ("(SELECT 1 FROM changes c WHERE c.product_id = 9)", ""),
            ("(SELECT coalesce(c.list_price, 0) FROM changes c WHERE c.product_id = 9 LIMIT 1)", ""),
            ("(SELECT count(*) FROM changes c HAVING count(*) > 100)", ""),
            ("(SELECT 1 FROM changes c WHERE c.product_id = p.product_id)", ""),
            ("(SELECT count(*) FROM changes c WHERE c.product_id = p.product_id HAVING count(*) > 0)", ""),
            ("(SELECT 1 FROM changes c WHERE c.product_id = 1)", "1"),
            ("(SELECT count(*) FROM changes c WHERE c.product_id = 9)", "0"),
            ("(SELECT 7)", "7"),
        ] {
            let (none, or) = (gives.is_empty(), if gives.is_empty() { "-5" } else { gives });
            assert_eq!(rows(&ctx, &format!("SELECT {value} AS v, {value} IS NULL AS n, coalesce({value}, -5) AS c FROM products p WHERE p.product_id = 3")).await, want(&[&format!("{gives},{none},{or}")]), "{value}");
            assert_eq!(rows(&ctx, &format!("SELECT p.product_id FROM products p WHERE p.product_id = 3 AND {value} IS NULL")).await, want(if none { &["3"] } else { &[] }), "{value}");
        }
        assert!(!ctx.sql("SELECT (SELECT count(*) FROM changes) AS n").await.unwrap().schema().field(0).is_nullable());
    }

    /// A subquery compared with in a WHERE's own terms stays bare: a scan finds its rows by one.
    #[tokio::test]
    async fn a_where_compares_with_a_bare_subquery() {
        let ctx = session().await;
        let (one, two) = ("(SELECT 1 FROM changes c WHERE c.product_id = 1)", "(SELECT 2 FROM changes c WHERE c.product_id = 9)");
        for (by, bare, gives) in [
            (format!("p.product_id = {one}"), true, want(&["1"])),
            (format!("p.list_price > 0 AND {one} <= p.product_id AND p.product_id < 3"), true, want(&["1", "2"])),
            (format!("p.product_id BETWEEN {one} AND 2"), true, want(&["1", "2"])),
            (format!("p.product_id <> {two}"), true, want(&[])),
            (format!("NOT p.product_id = {two}"), true, want(&[])), // (`<>`, as DataFusion reads it)
            (format!("(p.product_id = {two}) IS NULL AND p.product_id < 3"), false, want(&["1", "2"])),
            (format!("p.product_id = {two} OR p.product_id = 3"), false, want(&["3"])),
            (format!("p.product_id = {two} AND p.list_price = {two}"), false, want(&[])),
            (format!("{two} = {two}"), false, want(&[])),
            (format!("{one} = {one} AND p.product_id = 2"), false, want(&["2"])),
        ] {
            let sql = format!("SELECT p.product_id FROM products p WHERE {by} ORDER BY 1");
            assert_eq!(rows(&ctx, &sql).await, gives, "{by}");
            let plan = ctx.sql(&sql).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
            assert_eq!(!plan.contains("pondra_or_null"), bare, "{by}: {plan}");
        }
    }

    /// A row whose subquery gives more than one row raises 21000 in Postgres's words, whether it reads the outer row or not.
    #[tokio::test]
    async fn more_than_one_row_is_21000() {
        let ctx = session().await;
        for sql in [
            "SELECT p.product_id, (SELECT c.list_price FROM changes c WHERE c.product_id = p.product_id) FROM products p",
            "SELECT p.product_id FROM products p WHERE (SELECT c.list_price FROM changes c WHERE c.product_id = p.product_id) > 0",
            "SELECT (SELECT c.list_price FROM changes c) AS v",
        ] {
            let e = rows(&ctx, sql).await.unwrap_err();
            assert!(e.starts_with("more than one row returned by a subquery used as an expression"), "{sql}: {e}");
            assert_eq!(crate::codes::of(&anyhow::anyhow!(e.clone())), "21000", "{sql}: {e}");
        }
    }

    /// `LIMIT 1` in a subquery of the outer row: its first row in the ORDER BY (on a column the select list has or not, in
    /// either direction), or its one row with no ORDER BY.
    #[tokio::test]
    async fn limit_1_gives_the_first_row_in_its_order() {
        let ctx = session().await;
        let latest = |order: &str| format!("SELECT p.product_id, (SELECT c.list_price FROM changes c WHERE c.product_id = p.product_id ORDER BY {order} LIMIT 1) AS v FROM products p");
        assert_eq!(rows(&ctx, &latest("c.day DESC")).await, want(&["1,11", "2,21", "3,", "4,42"]));
        assert_eq!(rows(&ctx, &latest("c.day")).await, want(&["1,11", "2,20", "3,", "4,41"]));
        assert_eq!(rows(&ctx, &latest("c.list_price DESC")).await, want(&["1,11", "2,21", "3,", "4,43"]));
        assert_eq!(rows(&ctx, "SELECT p.product_id, (SELECT c.list_price FROM changes c WHERE c.product_id = p.product_id LIMIT 1) AS v FROM products p WHERE p.product_id IN (1, 3)").await, want(&["1,11", "3,"]));
        assert_eq!(rows(&ctx, "SELECT p.product_id FROM products p WHERE (SELECT c.day FROM changes c WHERE c.product_id = p.product_id ORDER BY c.list_price DESC LIMIT 1) = 2").await, want(&["2", "4"]));
        // (the column it is joined on, given back, and an expression over two of its columns)
        assert_eq!(rows(&ctx, "SELECT p.product_id, (SELECT c.product_id FROM changes c WHERE c.product_id = p.product_id ORDER BY c.day LIMIT 1) AS v FROM products p").await, want(&["1,1", "2,2", "3,", "4,4"]));
        assert_eq!(rows(&ctx, "SELECT p.product_id, (SELECT c.list_price * 10 + c.day FROM changes c WHERE c.product_id = p.product_id ORDER BY c.day DESC LIMIT 1) AS v FROM products p").await, want(&["1,111", "2,212", "3,", "4,423"]));
    }
}
