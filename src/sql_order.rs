//! Values compared, sorted and grouped as Postgres and DuckDB do it, where DataFusion's own order or equality of their type
//! is another one (`base`'s `order_keys` says which and makes the keys):
//! - a STRUCT, a list or a MAP that holds a NULL: an inner NULL is the greatest, whatever NULLS FIRST or LAST says of the
//!   whole value, where DataFusion's `<` put it first and its ORDER BY moved it with NULLS;
//! - an INTERVAL: `1 day` is `24 hours` and `1 month` is `30 days` (its span), where DataFusion compared its fields;
//! - a REAL or DOUBLE that is sorted by: -0.0 and 0.0 tie and every NaN is the greatest, where a sort (Arrow's total order of
//!   the bits) put -0.0 first (`ORDER BY x, l LIMIT 1` gave the -0.0 row though the 0.0 one's `l` came first, and a window's
//!   PARTITION BY made two partitions of them: `random_sql.py --seed 11`, 12-06).
//!
//! `SqlOrder` puts `pondra_order_key(x)` around such a value wherever a query orders by it (ORDER BY, a window's keys, an
//! aggregate's ORDER BY, DISTINCT ON), compares it (`<` and the rest, BETWEEN, IN, `= ANY`, CASE x WHEN, NULLIF, greatest and least)
//! or takes two for one (GROUP BY, DISTINCT, UNION, `count(DISTINCT x)`, a join's key). The rows keep their values and every
//! column its name. min and max keep such values by their keys themselves (`extremes`). An aggregate no order can change
//! (`count(x ORDER BY y)`) sorts nothing (`UNORDERED`).
//!
//! Not done: a ROLLUP, CUBE or GROUPING SETS over an interval, and `list(DISTINCT x)` of one, group by its fields.

use pondra_base::nested::holds;
use crate::optimize::{any_expr, expr_up, named_exprs, plans_told, wants, Looks};
use crate::casts::external;
use crate::order_keys::keyed;
use datafusion::arrow::datatypes::{DataType, IntervalUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{internal_err, DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{AggregateFunction, Case, GroupingSet, ScalarFunction, Sort as SortKey};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::type_coercion::is_datetime;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{when, Aggregate, AggregateUDF, Distinct, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator, Projection, ScalarUDF, Subquery, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use std::sync::{Arc, LazyLock};

static KEY: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(crate::order_keys::function()));
static GREATEST: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(crate::order_keys::best("pondra_greatest", true)));
static LEAST: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(crate::order_keys::best("pondra_least", false)));
/// max and min of a type that has keys, under names of their own: DataFusion gives an aggregate named `max` or `min` a filter
/// that skips what its own order puts behind the best so far (`AggregateExec::init_dynamic_filter`).
static MAX: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| Arc::new(crate::extremes::max("pondra_max")));
static MIN: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| Arc::new(crate::extremes::min("pondra_min")));

/// max and min in a session, over DataFusion's (a NaN or an infinity in a group), and what the rule writes, by name: a
/// cluster's members read a plan's functions so.
pub fn register(ctx: &SessionContext) {
    [&KEY, &GREATEST, &LEAST].into_iter().for_each(|f| ctx.register_udf(f.as_ref().clone()));
    [crate::extremes::max("max"), crate::extremes::min("min"), MAX.as_ref().clone(), MIN.as_ref().clone(), ONCE[0].as_ref().clone(), ONCE[1].as_ref().clone()].into_iter().for_each(|f| ctx.register_udaf(f));
}

/// `sum(DISTINCT …)` and `avg(DISTINCT …)` of an interval (`interval_math::once`).
static ONCE: LazyLock<[Arc<AggregateUDF>; 2]> = LazyLock::new(|| pondra_base::interval_math::once().map(Arc::new));

/// `SqlOrder` (the module's doc). Done after type coercion, which has made two compared values one type.
#[derive(Debug)]
pub struct SqlOrder;

fn float(t: &DataType) -> bool { matches!(t, DataType::Float32 | DataType::Float64) }

/// Whether two values of `t` may be one in SQL and not to DataFusion's `=`: an interval, or a nested type that holds a float or
/// an interval.
fn split(t: &DataType) -> bool { keyed(t) && holds(t, &|t| float(t) || matches!(t, DataType::Float16 | DataType::Interval(IntervalUnit::MonthDayNano))) }

/// Whether two types differ at most in the names and the nullability of their fields: their keys compare.
fn alike(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::List(a), DataType::List(b)) | (DataType::LargeList(a), DataType::LargeList(b)) | (DataType::Map(a, _), DataType::Map(b, _)) => alike(a.data_type(), b.data_type()),
        (DataType::FixedSizeList(a, n), DataType::FixedSizeList(b, m)) => n == m && alike(a.data_type(), b.data_type()),
        (DataType::Struct(a), DataType::Struct(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| alike(a.data_type(), b.data_type())),
        _ => a == b,
    }
}

fn is_key(e: &Expr) -> bool { matches!(e, Expr::ScalarFunction(f) if f.func == *KEY) }

fn key(e: Expr) -> Expr { Expr::ScalarFunction(ScalarFunction::new_udf(KEY.clone(), vec![e])) }

/// The key an ORDER BY sorts `e` by, when its type's own order isn't SQL's.
fn sort_key(e: &Expr, schema: &DFSchema) -> Option<Expr> {
    let ours = !is_key(e) && e.get_type(schema).is_ok_and(|t| float(&t) || keyed(&t));
    ours.then(|| key(e.clone()))
}

/// Each key of an ORDER BY as `sort_key` makes it.
fn sort_keys(keys: &mut [SortKey], schema: &DFSchema) {
    for k in keys {
        if let Some(e) = sort_key(&k.expr, schema) {
            k.expr = e;
        }
    }
}

/// Whether both `a` and `b` are of a type `of` holds for, and compare by their keys.
fn both(a: &Expr, b: &Expr, schema: &DFSchema, of: fn(&DataType) -> bool) -> bool {
    a.get_type(schema).is_ok_and(|t| of(&t) && b.get_type(schema).is_ok_and(|u| alike(&t, &u)))
}

/// What a comparison asks of a type before its sides become keys: an order, or an equality. None for any other operator.
fn asks(op: &Operator) -> Option<fn(&DataType) -> bool> {
    match op {
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => Some(keyed),
        Operator::Eq | Operator::NotEq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom => Some(split),
        _ => None,
    }
}

/// Whether a window's frame counts its rows by an offset of its key (`RANGE BETWEEN INTERVAL '1 day' PRECEDING …`), which a key
/// of another type can't take.
fn offset(f: &WindowFrame) -> bool {
    let counts = |b: &WindowFrameBound| matches!(b, WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v) if !v.is_null());
    f.units == WindowFrameUnits::Range && (counts(&f.start_bound) || counts(&f.end_bound))
}

/// The aggregates whose answer is the same in whatever order their rows come (a float's sum but for its last digit).
const UNORDERED: &[&str] = &["count", "min", "max", "sum", "avg", "bit_and", "bit_or", "bit_xor", "bool_and", "bool_or", "median"];

/// Whether `f` is given an order it doesn't read (`count(x ORDER BY y)`). DataFusion hands a grouped one its sort columns as
/// arguments, which these take none of.
fn needless(f: &AggregateFunction) -> bool { !f.params.order_by.is_empty() && UNORDERED.contains(&f.func.name()) }

/// Whether `wanted` may say yes to `e`, by its shape alone.
fn may(e: &Expr) -> bool {
    match e {
        Expr::BinaryExpr(b) => asks(&b.op).is_some(),
        Expr::Between(_) | Expr::InList(_) | Expr::InSubquery(_) | Expr::SetComparison(_) | Expr::Case(Case { expr: Some(_), .. }) => true,
        Expr::ScalarFunction(f) => matches!((f.func.name(), f.args.len()), ("nullif", 2) | ("greatest" | "least", 2..)),
        Expr::AggregateFunction(f) => !f.params.order_by.is_empty() || f.params.distinct || matches!(f.func.name(), "max" | "min"),
        Expr::WindowFunction(f) => !f.params.partition_by.is_empty() || !f.params.order_by.is_empty() || matches!(f.fun.name(), "max" | "min"),
        _ => false,
    }
}

/// Whether `e` compares, orders by or counts as one value something `keyed_in` makes a key of.
fn wanted(e: &Expr, schema: &DFSchema) -> bool {
    let is = |e: &Expr, of: fn(&DataType) -> bool| e.get_type(schema).is_ok_and(|t| of(&t));
    let rows = |s: &Subquery, x: &Expr, of: fn(&DataType) -> bool| x.get_type(schema).is_ok_and(|t| of(&t) && alike(&t, s.subquery.schema().field(0).data_type()));
    let sorts = |keys: &[SortKey]| keys.iter().any(|k| sort_key(&k.expr, schema).is_some());
    match e {
        Expr::BinaryExpr(b) => asks(&b.op).is_some_and(|of| both(&b.left, &b.right, schema, of)),
        Expr::Between(b) => both(&b.expr, &b.low, schema, keyed) && both(&b.expr, &b.high, schema, keyed),
        Expr::InList(l) => !l.list.is_empty() && l.list.iter().all(|x| both(&l.expr, x, schema, split)),
        Expr::InSubquery(q) => rows(&q.subquery, &q.expr, split),
        Expr::SetComparison(q) => asks(&q.op).is_some_and(|of| rows(&q.subquery, &q.expr, of)),
        // (a volatile value is left as it is, since it would be worked out twice)
        Expr::Case(Case { expr: Some(x), when_then_expr, .. }) => !x.is_volatile() && when_then_expr.iter().all(|(w, _)| both(x, w, schema, split)),
        Expr::ScalarFunction(f) => match (f.func.name(), &f.args[..]) {
            ("nullif", [x, y]) => !x.is_volatile() && both(x, y, schema, split),
            ("greatest" | "least", [x, rest @ ..]) => !rest.is_empty() && rest.iter().all(|y| both(x, y, schema, keyed)),
            _ => false,
        },
        Expr::AggregateFunction(f) => needless(f) || sorts(&f.params.order_by) || counted_once(f, schema) || once(f, schema).is_some() || extreme(f.func.name(), f.params.args.first(), schema).is_some(),
        Expr::WindowFunction(f) => {
            let keys = !(offset(&f.params.window_frame) && f.params.order_by.iter().any(|k| is(&k.expr, keyed)));
            keys && (sorts(&f.params.order_by) || f.params.partition_by.iter().any(|p| sort_key(p, schema).is_some())) || extreme(f.fun.name(), f.params.args.first(), schema).is_some()
        }
        _ => false,
    }
}

/// Whether a DISTINCT aggregate takes two spellings of one value for two: any aggregate over a float (its key is the value,
/// -0.0 as 0.0), a count over the rest (whose keys are of another type).
fn counted_once(f: &AggregateFunction, schema: &DFSchema) -> bool {
    match &f.params.args[..] {
        [x] if f.params.distinct && !is_key(x) => x.get_type(schema).is_ok_and(|t| float(&t) || f.func.name() == "count" && split(&t)),
        _ => false,
    }
}

/// A `sum(DISTINCT x)` or an `avg(DISTINCT x)` of an interval as the function that is one.
fn once(f: &AggregateFunction, schema: &DFSchema) -> Option<Arc<AggregateUDF>> {
    let own = match f.func.name() {
        "sum" => &ONCE[0],
        "avg" => &ONCE[1],
        _ => return None,
    };
    (f.params.distinct && f.params.args.first()?.get_type(schema).is_ok_and(|t| t == DataType::Interval(IntervalUnit::MonthDayNano))).then(|| own.clone())
}

/// `subquery`'s one column as its key.
fn keyed_rows(subquery: Subquery) -> Result<Subquery> {
    let column = Expr::Column(subquery.subquery.schema().columns().remove(0));
    let plan = LogicalPlanBuilder::from(subquery.subquery.as_ref().clone()).project([key(column)])?.build()?;
    Ok(subquery.with_plan(Arc::new(plan)))
}

/// `e`, which is `wanted`, with what it compares, orders by or counts as one value made keys. The names of the plan's columns
/// are the caller's to keep.
fn keyed_in(e: Expr, schema: &DFSchema) -> Result<Expr> {
    let boxed = |e: Box<Expr>| Box::new(key(*e));
    Ok(match e {
        Expr::BinaryExpr(mut b) => {
            (b.left, b.right) = (boxed(b.left), boxed(b.right));
            Expr::BinaryExpr(b)
        }
        Expr::Between(mut b) => {
            (b.expr, b.low, b.high) = (boxed(b.expr), boxed(b.low), boxed(b.high));
            Expr::Between(b)
        }
        Expr::InList(mut l) => {
            l.expr = boxed(l.expr);
            l.list = l.list.into_iter().map(key).collect();
            Expr::InList(l)
        }
        Expr::InSubquery(mut q) => {
            (q.expr, q.subquery) = (boxed(q.expr), keyed_rows(q.subquery)?);
            Expr::InSubquery(q)
        }
        Expr::SetComparison(mut q) => {
            (q.expr, q.subquery) = (boxed(q.expr), keyed_rows(q.subquery)?);
            Expr::SetComparison(q)
        }
        // (what SQL defines a CASE's operand and NULLIF as, as `zeros_in` writes a float's)
        Expr::Case(Case { expr: Some(x), when_then_expr, else_expr }) => {
            let x = key(*x);
            let whens = when_then_expr.into_iter().map(|(w, then)| (Box::new(x.clone().eq(key(*w))), then)).collect();
            Expr::Case(Case::new(None, whens, else_expr))
        }
        Expr::ScalarFunction(mut f) if f.func.name() == "nullif" => {
            let null = Expr::Literal(ScalarValue::try_from(&f.args[0].get_type(schema)?)?, None);
            let (y, x) = (f.args.remove(1), f.args.remove(0));
            let same = key(x.clone()).eq(key(y));
            Expr::Case(Case::new(None, vec![(Box::new(same), Box::new(null))], Some(Box::new(x))))
        }
        Expr::ScalarFunction(mut f) => {
            f.func = if f.func.name() == "greatest" { GREATEST.clone() } else { LEAST.clone() };
            Expr::ScalarFunction(f)
        }
        Expr::AggregateFunction(mut f) => {
            match needless(&f) {
                true => f.params.order_by.clear(),
                false => sort_keys(&mut f.params.order_by, schema),
            }
            if counted_once(&f, schema) {
                f.params.args = f.params.args.into_iter().map(key).collect();
            }
            if let Some(own) = once(&f, schema) {
                (f.func, f.params.distinct) = (own, false);
            }
            f.func = extreme(f.func.name(), f.params.args.first(), schema).unwrap_or(f.func);
            Expr::AggregateFunction(f)
        }
        Expr::WindowFunction(mut f) => {
            if !(offset(&f.params.window_frame) && f.params.order_by.iter().any(|k| k.expr.get_type(schema).is_ok_and(|t| keyed(&t)))) {
                sort_keys(&mut f.params.order_by, schema);
                for p in &mut f.params.partition_by {
                    *p = sort_key(p, schema).unwrap_or_else(|| p.clone());
                }
            }
            if let Some(own) = extreme(f.fun.name(), f.params.args.first(), schema) {
                f.fun = WindowFunctionDefinition::AggregateUDF(own);
            }
            Expr::WindowFunction(f)
        }
        e => e,
    })
}

/// Everything in `e` that is `wanted`, from the inside out.
fn rewritten(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    expr_up(e, &mut |e| Ok(if wanted(&e, schema) { Transformed::yes(keyed_in(e, schema)?) } else { Transformed::no(e) }))
}

/// `max` or `min` of a value that has keys, under its own name (`MAX`).
fn extreme(name: &str, x: Option<&Expr>, schema: &DFSchema) -> Option<Arc<AggregateUDF>> {
    let own = match name {
        "max" => &MAX,
        "min" => &MIN,
        _ => return None,
    };
    x?.get_type(schema).is_ok_and(|t| keyed(&t)).then(|| (*own).clone())
}

/// Whether a GROUP BY's key `g`, or one of a ROLLUP's, a CUBE's or a GROUPING SETS's, needs a key of ours to group by.
fn groups_by_key(g: &Expr, input: &DFSchema) -> bool {
    match g {
        Expr::GroupingSet(set) => set.distinct_expr().into_iter().any(|g| groups_by_key(g, input)),
        g => !is_key(g) && g.get_type(input).is_ok_and(|t| split(&t)),
    }
}

/// A GROUP BY some of whose keys' types are `split`: grouped by their keys, each group shown by one of its values (Postgres
/// shows the first it meets), NULL in a row that rolls the key up, every column under the name it had.
fn regrouped(a: Aggregate) -> Result<LogicalPlan> {
    let (sets, keys) = match &a.group_expr[..] {
        [Expr::GroupingSet(set)] => (true, set.distinct_expr().into_iter().cloned().collect()),
        keys => (false, keys.to_vec()),
    };
    let ours: Vec<bool> = keys.iter().map(|g| groups_by_key(g, a.input.schema())).collect();
    let mut groups: Vec<Expr> = keys.iter().zip(&ours).enumerate().map(|(i, (g, ours))| match ours {
        true if sets => key(g.clone()),
        true => key(g.clone().unalias()).alias(format!("__key_{i}")),
        false => g.clone(),
    }).collect();
    if let [Expr::GroupingSet(set)] = &a.group_expr[..] {
        let of = |g: &Expr| keys.iter().position(|k| k == g).map_or_else(|| g.clone(), |i| groups[i].clone());
        let all = |set: &[Expr]| set.iter().map(of).collect();
        groups = vec![Expr::GroupingSet(match set {
            GroupingSet::Rollup(set) => GroupingSet::Rollup(all(set)),
            GroupingSet::Cube(set) => GroupingSet::Cube(all(set)),
            GroupingSet::GroupingSets(sets) => GroupingSet::GroupingSets(sets.iter().map(|set| all(set)).collect()),
        })];
    }
    let shown = keys.iter().zip(&ours).enumerate().filter(|(_, (_, ours))| **ours).map(|(i, (g, _))| {
        Expr::AggregateFunction(AggregateFunction::new_udf(MIN.clone(), vec![g.clone().unalias()], false, None, vec![], None)).alias(format!("__shown_{i}"))
    });
    let grouped = LogicalPlan::Aggregate(Aggregate::try_new(a.input, groups, a.aggr_expr.into_iter().chain(shown).collect())?);
    let columns: Vec<Expr> = grouped.schema().columns().into_iter().map(Expr::Column).collect();
    let mut shown = a.schema.fields().len()..; // (where the shown values stand, one after another)
    let out = a.schema.iter().enumerate().map(|(i, (q, f))| {
        let from = if ours.get(i) == Some(&true) { shown.next().unwrap_or(i) } else { i };
        let value = match from != i && sets {
            true => when(columns[i].clone().is_not_null(), columns[from].clone()).end()?,
            false => columns[from].clone(),
        };
        Ok(value.alias_qualified(q.cloned(), f.name()))
    });
    let out = out.collect::<Result<Vec<_>>>()?;
    Ok(LogicalPlan::Projection(Projection::try_new(out, Arc::new(grouped))?))
}

/// An aggregation whose DISTINCT aggregates read keys and keep their names: the names given by a projection above it, since
/// DataFusion makes a GROUP BY of a `count(DISTINCT x)` (and of an `approx_median(DISTINCT x)`, which can't run as one) only
/// where the aggregates stand bare.
fn named_above(a: Aggregate) -> Result<LogicalPlan> {
    let bare = Aggregate::try_new(a.input, a.group_expr, a.aggr_expr.into_iter().map(Expr::unalias).collect())?;
    let out = bare.schema.columns().into_iter().zip(a.schema.iter()).map(|(c, (q, f))| match c.name == *f.name() {
        true => Expr::Column(c),
        false => Expr::Column(c).alias_qualified(q.cloned(), f.name()),
    });
    let out = out.collect();
    Ok(LogicalPlan::Projection(Projection::try_new(out, Arc::new(LogicalPlan::Aggregate(bare)))?))
}

/// Whether a step takes two of its rows' values for one and one's type is `split`: a GROUP BY's keys, DISTINCT's columns, a
/// join's keys; or sorts its rows by a key of ours.
fn step_of_ours(plan: &LogicalPlan) -> bool {
    let of = |e: &Expr, s: &DFSchema| e.get_type(s).is_ok_and(|t| split(&t));
    match plan {
        LogicalPlan::Sort(s) => s.expr.iter().any(|k| sort_key(&k.expr, s.input.schema()).is_some()),
        LogicalPlan::Aggregate(a) => a.group_expr.iter().any(|g| groups_by_key(g, a.input.schema())),
        LogicalPlan::Distinct(Distinct::All(i)) => i.schema().fields().iter().any(|f| split(f.data_type())),
        LogicalPlan::Distinct(Distinct::On(d)) => d.on_expr.iter().any(|e| sort_key(e, d.input.schema()).is_some()) || d.sort_expr.iter().flatten().any(|k| sort_key(&k.expr, d.input.schema()).is_some()),
        LogicalPlan::Join(j) => j.on.iter().any(|(l, r)| of(l, j.left.schema()) && of(r, j.right.schema())),
        _ => false,
    }
}

/// Whether a step may meet a value whose type has a key: a column of an input (a scan's own, where it has filters), a literal,
/// a cast, or a function's, a subquery's or a parameter's answer. A step with none is left as it is without its types being
/// worked out.
fn may_meet(plan: &LogicalPlan) -> bool {
    let of = |t: &DataType| float(t) || keyed(t);
    let meets = |s: &DFSchema| s.fields().iter().any(|f| of(f.data_type()));
    let scanned = matches!(plan, LogicalPlan::TableScan(ts) if !ts.filters.is_empty() && ts.source.schema().fields().iter().any(|f| of(f.data_type())));
    scanned
        || plan.inputs().into_iter().any(|p| meets(p.schema()))
        || any_expr(plan, &mut |e| match e {
            Expr::Literal(v, _) => of(&v.data_type()),
            Expr::Cast(c) => of(c.field.data_type()),
            Expr::TryCast(c) => of(c.field.data_type()),
            Expr::ScalarVariable(f, _) => of(f.data_type()),
            Expr::ScalarFunction(_) | Expr::AggregateFunction(_) | Expr::WindowFunction(_) | Expr::ScalarSubquery(_) | Expr::Placeholder(_) | Expr::OuterReferenceColumn(..) | Expr::Unnest(_) => true,
            _ => false,
        })
}

/// What `plan`'s own expressions read: its inputs' columns, a scan's own for its filters.
fn read_by(plan: &LogicalPlan) -> Result<DFSchema> {
    let mut schema = merge_schema(&plan.inputs());
    if let LogicalPlan::TableScan(ts) = plan {
        schema.merge(&DFSchema::try_from_qualified_schema(ts.table_name.clone(), &ts.source.schema())?); // (its filters name its own columns)
    }
    Ok(schema)
}

impl Looks for SqlOrder {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        let compares = || any_expr(step, &mut may) && may_meet(step);
        step_of_ours(step) || compares() && read_by(step).map_or(true, |schema| any_expr(step, &mut |e| may(e) && wanted(e, &schema)))
    }

    fn analyze_told(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        let mut regroups = false; // (a group's shown value may be NULL to the plan, so the steps above it are typed again)
        plans_told(plan, &mut |plan| {
            let plan = if regroups { plan.recompute_schema()? } else { plan };
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan)); // (most steps of most queries)
            }
            let schema = read_by(&plan)?;
            Ok(Transformed::yes(match plan {
                // (a sort's keys are no columns, so they need no name)
                LogicalPlan::Sort(mut s) => {
                    for k in &mut s.expr {
                        k.expr = rewritten(std::mem::take(&mut k.expr), &schema)?.data;
                    }
                    sort_keys(&mut s.expr, &schema);
                    LogicalPlan::Sort(s)
                }
                LogicalPlan::Distinct(Distinct::On(mut d)) => {
                    let names = NamePreserver::new_for_projection();
                    d.select_expr = d.select_expr.into_iter().map(|e| Ok(names.save(&e).restore(rewritten(e, &schema)?.data))).collect::<Result<_>>()?;
                    d.on_expr = d.on_expr.into_iter().map(|e| rewritten(e, &schema).map(|t| sort_key(&t.data, &schema).unwrap_or(t.data))).collect::<Result<_>>()?;
                    for k in d.sort_expr.iter_mut().flatten() {
                        k.expr = rewritten(std::mem::take(&mut k.expr), &schema)?.data;
                    }
                    d.sort_expr.iter_mut().for_each(|keys| sort_keys(keys, &schema));
                    LogicalPlan::Distinct(Distinct::On(d))
                }
                LogicalPlan::Distinct(Distinct::All(input)) if input.schema().fields().iter().any(|f| split(f.data_type())) => {
                    let columns = input.schema().columns().into_iter().map(Expr::Column).collect();
                    regroups = true;
                    regrouped(Aggregate::try_new(input, columns, vec![])?)?
                }
                LogicalPlan::Join(_) => {
                    let LogicalPlan::Join(mut j) = named_exprs(plan, &mut |e| rewritten(e, &schema))?.data else { return internal_err!("a join stays one") };
                    for (l, r) in &mut j.on {
                        if l.get_type(j.left.schema()).is_ok_and(|t| split(&t) && r.get_type(j.right.schema()).is_ok_and(|u| alike(&t, &u))) {
                            (*l, *r) = (key(std::mem::take(l)), key(std::mem::take(r)));
                        }
                    }
                    LogicalPlan::Join(j)
                }
                plan => match named_exprs(plan, &mut |e| rewritten(e, &schema))?.data {
                    LogicalPlan::Aggregate(a) if a.group_expr.iter().any(|g| groups_by_key(g, a.input.schema())) => {
                        regroups = true;
                        regrouped(a)?
                    }
                    LogicalPlan::Aggregate(a) if a.aggr_expr.iter().any(|e| matches!(e, Expr::Alias(x) if matches!(&*x.expr, Expr::AggregateFunction(f) if f.params.distinct))) => named_above(a)?,
                    plan => plan,
                },
            }))
        })
    }
}

/// A window's RANGE frame over a key of a type DataFusion gives no range (an interval, a STRUCT, a BYTEA) as a GROUPS one, which
/// type coercion lets pass: with no offset the two are one frame, up to the last row that ties. The frame a query leaves out is a
/// RANGE one, so `rank() OVER (ORDER BY took)` was refused. And a number of a DATE's RANGE as that many days (`day_bounds`).
/// Done before type coercion.
#[derive(Debug)]
pub struct Peers;

/// `RANGE BETWEEN 2 PRECEDING …` over a DATE, whose number is days, as in DuckDB (Postgres takes an interval alone): each such
/// bound of `w` as an interval's text. Type coercion read the bare number as an interval of months. None where there is none.
fn day_bounds(w: &Expr, schema: &DFSchema) -> Option<[WindowFrameBound; 2]> {
    let Expr::WindowFunction(w) = w else { return None };
    let (frame, key) = (&w.params.window_frame, w.params.order_by.first()?);
    let days = |b: &WindowFrameBound| {
        let text = |v: &ScalarValue| v.try_as_str().flatten().filter(|t| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit())).map(|n| ScalarValue::from(format!("{n} days")));
        match b {
            WindowFrameBound::Preceding(v) => text(v).map(WindowFrameBound::Preceding),
            WindowFrameBound::Following(v) => text(v).map(WindowFrameBound::Following),
            WindowFrameBound::CurrentRow => None,
        }
    };
    let bounds = [days(&frame.start_bound), days(&frame.end_bound)];
    if frame.units != WindowFrameUnits::Range || bounds.iter().all(Option::is_none) || !matches!(key.expr.get_type(schema), Ok(DataType::Date32 | DataType::Date64)) {
        return None;
    }
    let [start, end] = bounds;
    Some([start.unwrap_or_else(|| frame.start_bound.clone()), end.unwrap_or_else(|| frame.end_bound.clone())])
}

/// Whether `w` is such a window.
fn unranged(w: &Expr, schema: &DFSchema) -> bool {
    let Expr::WindowFunction(w) = w else { return false };
    let ranges = |t: &DataType| match t {
        DataType::Dictionary(_, t) => t.is_numeric() || t.is_string() || is_datetime(t),
        t => t.is_numeric() || t.is_string() || t.is_null() || is_datetime(t) || matches!(t, DataType::Boolean | DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)),
    };
    w.params.window_frame.units == WindowFrameUnits::Range && w.params.order_by.first().is_some_and(|k| k.expr.get_type(schema).is_ok_and(|t| !ranges(&t)))
}

impl Looks for Peers {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        matches!(step, LogicalPlan::Window(w) if w.window_expr.iter().any(|e| e.exists(|e| Ok(unranged(e, w.input.schema()) || day_bounds(e, w.input.schema()).is_some())).unwrap_or(true)))
    }

    fn analyze_told(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        plans_told(plan, &mut |plan| {
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan));
            }
            let schema = read_by(&plan)?;
            named_exprs(plan, &mut |e| {
                expr_up(e, &mut |e| match e {
                    e if !unranged(&e, &schema) => match (day_bounds(&e, &schema), e) {
                        (Some([start, end]), Expr::WindowFunction(mut w)) => {
                            w.params.window_frame = WindowFrame::new_bounds(WindowFrameUnits::Range, start, end);
                            Ok(Transformed::yes(Expr::WindowFunction(w)))
                        }
                        (_, e) => Ok(Transformed::no(e)),
                    },
                    Expr::WindowFunction(mut w) => {
                        let frame = &w.params.window_frame;
                        if offset(frame) {
                            let t = w.params.order_by[0].expr.get_type(&schema)?;
                            return Err(external(format!("RANGE with an offset over {} isn't supported: count rows (ROWS) or ties (GROUPS), or order by a number, a date or a time", crate::answer::type_name(&t)), "0A000"));
                        }
                        w.params.window_frame = WindowFrame::new_bounds(WindowFrameUnits::Groups, frame.start_bound.clone(), frame.end_bound.clone());
                        Ok(Transformed::yes(Expr::WindowFunction(w)))
                    }
                    e => Ok(Transformed::no(e)),
                })
            })
        })
    }
}

impl AnalyzerRule for Peers {
    fn name(&self) -> &str { "pondra_window_peers" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> { self.analyze_told(plan, config).map(|t| t.data) }
}

impl AnalyzerRule for SqlOrder {
    fn name(&self) -> &str { "pondra_sql_order" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> { self.analyze_told(plan, config).map(|t| t.data) }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A DISTINCT aggregate over a DOUBLE is the GROUP BY DataFusion makes of one over any other type, its keys beside its
    /// name: a hash table of all the values in one accumulator is slower, and `approx_median(DISTINCT x)` can't run as one.
    #[tokio::test]
    async fn a_distinct_aggregate_of_a_double_stays_a_group_by() {
        let ctx = crate::engine::session(Default::default(), Default::default());
        ctx.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1, 0.0::double), (1, -0.0::double), (2, 1.5::double)) t(k, x)").await.unwrap();
        for (sql, want) in [
            ("SELECT count(DISTINCT x) FROM t", vec!["2"]),
            ("SELECT approx_median(DISTINCT x) FROM t", vec!["0.75"]),
            ("SELECT k, count(DISTINCT x) AS n, sum(x) AS s FROM t GROUP BY k ORDER BY k", vec!["1", "1", "0.0", "2", "1", "1.5"]),
        ] {
            let df = ctx.sql(sql).await.unwrap();
            let plan = df.clone().into_optimized_plan().unwrap();
            let distinct = plan.exists(|p| Ok(any_expr(p, &mut |e| matches!(e, Expr::AggregateFunction(f) if f.params.distinct)))).unwrap();
            assert!(!distinct, "{sql}: {}", plan.display_indent());
            let rows = df.collect().await.unwrap();
            let text = |b: &datafusion::arrow::array::RecordBatch, r, c| datafusion::arrow::util::display::array_value_to_string(b.column(c), r).unwrap();
            let got: Vec<String> = rows.iter().flat_map(|b| (0..b.num_rows()).flat_map(move |r| (0..b.num_columns()).map(move |c| text(b, r, c)))).collect();
            assert_eq!(got, want, "{sql}");
        }
    }
}
