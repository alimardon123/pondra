//! Whole-number and DECIMAL arithmetic that refuses to overflow (22003), as Postgres's and DuckDB's does. DataFusion's `+`, `-` and
//! `*` wrap round (the largest BIGINT plus 1 was the smallest), its `sum` of BIGINTs too, and its simplifier folds a
//! constant's the same way. `Checked` marks each `+`, `-` and `*` the plan's nodes work out as checked (`BinaryExpr`'s
//! `fail_on_overflow`, which DataFusion's planner never sets: a DECIMAL's product, a date's sum too); `Constants` writes a
//! constant's that overflows as a call that refuses where it is worked out (`CASE WHEN false THEN …` isn't), before the
//! simplifier folds it; `sum` is DataFusion's (or `fsum`'s) with a BIGINT's and a UBIGINT's added exactly (a 64-bit sum that wraps,
//! and a count of its wraps, in each group) and its answer checked (`sparksql::sums` is Spark's, in Spark's words).
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, ArrowPrimitiveType, AsArray, BooleanArray, Decimal128Array, Int64Array, PrimitiveArray, UInt64Array};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::arrow::compute::kernels::numeric;
use datafusion::arrow::datatypes::{i256, DataType, Decimal128Type, Field, FieldRef, Int64Type, Schema, UInt64Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{AggregateFunction, ScalarFunction};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{format_state_name, AggregateOrderSensitivity};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Case, ColumnarValue, Documentation, EmitTo, Expr, ExprSchemable, GroupsAccumulator, LogicalPlan, Operator,
    ReversedUDAF, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, SetMonotonicity, Signature, StatisticsArgs, Volatility,
};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::logical_plan::Aggregate;
use datafusion::logical_expr::sort_properties::ExprProperties;
use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
use datafusion::optimizer::{optimizer::ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_expr_common::datum::apply;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, NegativeExpr};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_expr::window::{PlainAggregateWindowExpr, StandardWindowExpr};
use datafusion::physical_expr::{create_physical_expr, LexOrdering, PhysicalSortExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, PhysicalGroupBy};
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, NestedLoopJoinExecBuilder};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec, WindowExpr};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use crate::decimal_sums;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

type Exprs = Vec<Arc<dyn PhysicalExpr>>;

/// 10³⁸: a DECIMAL(38, s)'s values and sums have fewer digits than this, or are refused.
pub(crate) const MOST: u128 = 10u128.pow(38);

/// Marks the `+`, `-` and `*` of each node that works out expressions as checked: a projection's, a filter's, an
/// aggregate's (its groups, arguments and filters), a sort's, a window's and a join's. First of the physical rules, so
/// every rule after it moves the checked ones.
#[derive(Debug)]
pub struct Checked;

impl PhysicalOptimizerRule for Checked {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::optimize::execs_up(plan, &mut |p| node(p, config)).data()
    }

    fn name(&self) -> &str {
        "checked_arithmetic"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `e` planned alone over `schema` (`create_physical_expr`, which runs none of the physical rules), its arithmetic checked as
/// `Checked` checks a query's: a CHECK's, a DEFAULT's, a keyed UPDATE's and an upsert's SET, a time bucket's, a row rule's
/// filter and a MATCH_RECOGNIZE DEFINE's. Every expression worked out outside a plan is planned here (12-07 audit H1: a
/// keyed UPDATE by its key and a CHECK wrapped round where a query refused).
pub(crate) fn physical(session: &dyn datafusion::catalog::Session, e: Expr, schema: &DFSchema) -> Result<Arc<dyn PhysicalExpr>> {
    Ok(checked(&session.create_physical_expr(e, schema)?, schema.as_arrow(), false)?.data)
}

/// `e` with each `+`, `-` and `*` in it checked, and each negation (a column's `-x`, whose BIGINT -9223372036854775808
/// DataFusion's negation wraps round to itself), over `schema`'s rows. Where DataFusion proved `e` never NULL and can't
/// prove the checked one (a CASE's proof sees through a `NegativeExpr` only: `CASE WHEN x IS NOT NULL THEN -x ELSE 0
/// END`), the checked one is `Proven`. And each AND's and OR's parts are worked out on the rows the others leave, where one may
/// fail (`undecided::in_turn`; `keeps`: only the rows `e` is true on count). A function that makes JSON is told here which of
/// its arguments are JSON (`pg_json_make::told`), before a file's reader can put a constant in a column's place.
fn checked(e: &Arc<dyn PhysicalExpr>, schema: &Schema, keeps: bool) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    let t = arithmetic_checked(e, schema)?.transform_data(|e| crate::undecided::in_turn(e, schema, keeps))?;
    if t.transformed && !e.nullable(schema)? && t.data.nullable(schema)? {
        return Ok(Transformed::yes(Arc::new(Proven(t.data))));
    }
    Ok(t)
}

fn arithmetic_checked(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    crate::optimize::values_up(Arc::clone(e), &mut |x| {
        if let Some(f) = x.downcast_ref::<ScalarFunctionExpr>() {
            return Ok(crate::pg_json_make::told(f, schema)?.map_or_else(|| Transformed::no(Arc::clone(&x)), Transformed::yes));
        }
        if let Some(b) = x.downcast_ref::<BinaryExpr>().filter(|b| matches!(b.op(), Operator::Plus | Operator::Minus | Operator::Multiply)) {
            let b = BinaryExpr::new(Arc::clone(b.left()), *b.op(), Arc::clone(b.right())).with_fail_on_overflow(true);
            return Ok(Transformed::yes(Arc::new(Fast(b)) as Arc<dyn PhysicalExpr>));
        }
        match x.downcast_ref::<NegativeExpr>() {
            Some(n) => Ok(Transformed::yes(Arc::new(Negated(NegativeExpr::new(Arc::clone(n.arg())))) as Arc<dyn PhysicalExpr>)),
            None => Ok(Transformed::no(x)),
        }
    })
}

/// A checked negation (DataFusion's `NegativeExpr`, whose kernel wraps round): a whole number's least value is refused
/// (22003, arrow's checked kernel says which), and every other value is negated as fast as before. A constant's
/// negation is checked already. Its bounds, statistics and ordering are the `NegativeExpr`'s.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Negated(NegativeExpr);

impl std::fmt::Display for Negated {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Whether `a` holds its whole-number type's least value, which has no negation in it.
fn holds_least(a: &dyn Array) -> bool {
    use datafusion::arrow::compute::min;
    use datafusion::arrow::datatypes::{Int16Type, Int32Type, Int8Type};
    match a.data_type() {
        DataType::Int8 => min(a.as_primitive::<Int8Type>()) == Some(i8::MIN),
        DataType::Int16 => min(a.as_primitive::<Int16Type>()) == Some(i16::MIN),
        DataType::Int32 => min(a.as_primitive::<Int32Type>()) == Some(i32::MIN),
        DataType::Int64 => min(a.as_primitive::<Int64Type>()) == Some(i64::MIN),
        _ => false,
    }
}

impl PhysicalExpr for Negated {
    fn data_type(&self, schema: &Schema) -> Result<DataType> {
        self.0.data_type(schema)
    }
    fn nullable(&self, schema: &Schema) -> Result<bool> {
        self.0.nullable(schema)
    }
    fn return_field(&self, schema: &Schema) -> Result<FieldRef> {
        self.0.return_field(schema)
    }
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        Ok(match self.0.arg().evaluate(batch)? {
            ColumnarValue::Array(a) if holds_least(&a) => ColumnarValue::Array(numeric::neg(&a)?),
            // (floats and DECIMALs have no least value to refuse; an interval's parts and a duration's may: checked)
            ColumnarValue::Array(a) if a.data_type().is_numeric() => ColumnarValue::Array(numeric::neg_wrapping(&a)?),
            ColumnarValue::Array(a) => ColumnarValue::Array(numeric::neg(&a)?),
            ColumnarValue::Scalar(s) => ColumnarValue::Scalar(s.arithmetic_negate()?),
        })
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.0.children()
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        let [arg]: [Arc<dyn PhysicalExpr>; 1] = children.try_into().map_err(|_| datafusion::common::DataFusionError::Internal("a negation has one child".into()))?;
        Ok(Arc::new(Negated(NegativeExpr::new(arg))))
    }
    fn evaluate_bounds(&self, children: &[&Interval]) -> Result<Interval> {
        self.0.evaluate_bounds(children)
    }
    fn propagate_constraints(&self, interval: &Interval, children: &[&Interval]) -> Result<Option<Vec<Interval>>> {
        self.0.propagate_constraints(interval, children)
    }
    fn get_properties(&self, children: &[ExprProperties]) -> Result<ExprProperties> {
        self.0.get_properties(children)
    }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt_sql(f)
    }
}

/// An expression DataFusion proved never NULL before its arithmetic was checked: the checked one gives the same values (or
/// refuses), so it is never NULL either, which its plan's schema says. Otherwise it is its expression, which it shows.
#[derive(Debug, Eq)]
struct Proven(Arc<dyn PhysicalExpr>);

impl PartialEq for Proven {
    fn eq(&self, other: &Self) -> bool {
        self.0.eq(&other.0)
    }
}

impl std::hash::Hash for Proven {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state)
    }
}

impl std::fmt::Display for Proven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl PhysicalExpr for Proven {
    fn data_type(&self, schema: &Schema) -> Result<DataType> {
        self.0.data_type(schema)
    }
    fn nullable(&self, _: &Schema) -> Result<bool> {
        Ok(false)
    }
    fn return_field(&self, schema: &Schema) -> Result<FieldRef> {
        Ok(Arc::new(self.0.return_field(schema)?.as_ref().clone().with_nullable(false)))
    }
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        self.0.evaluate(batch)
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.0]
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        let [e]: [Arc<dyn PhysicalExpr>; 1] = children.try_into().map_err(|_| datafusion::common::DataFusionError::Internal("a proven expression has one child".into()))?;
        Ok(Arc::new(Proven(e)))
    }
    fn evaluate_bounds(&self, children: &[&Interval]) -> Result<Interval> {
        Ok(children[0].clone())
    }
    fn propagate_constraints(&self, interval: &Interval, children: &[&Interval]) -> Result<Option<Vec<Interval>>> {
        Ok(interval.intersect(children[0])?.map(|i| vec![i]))
    }
    fn get_properties(&self, children: &[ExprProperties]) -> Result<ExprProperties> {
        Ok(children[0].clone())
    }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt_sql(f)
    }
}

/// `l` and `r` by DataFusion's checked kernel.
fn slow(l: &ColumnarValue, r: &ColumnarValue, op: Operator) -> Result<ColumnarValue> {
    match op {
        Operator::Plus => apply(l, r, numeric::add),
        Operator::Minus => apply(l, r, numeric::sub),
        _ => apply(l, r, numeric::mul),
    }
}

/// A checked `+`, `-` or `*` (DataFusion's `BinaryExpr`, `fail_on_overflow`), BIGINTs' as fast as a wrapping one, and a sum's or a
/// difference's of two DECIMALs: each answer and whether it overflowed in one loop, the BIGINTs' vectorized, where DataFusion's
/// checked kernels take six times a wrapping one's time (a `Result` a value). Only where one overflowed (or a value under a NULL did) do they decide.
/// Its bounds, statistics and orderings are the `BinaryExpr`'s, which other rules read.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Fast(BinaryExpr);

impl std::fmt::Display for Fast {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl PhysicalExpr for Fast {
    fn data_type(&self, schema: &Schema) -> Result<DataType> {
        self.0.data_type(schema)
    }
    fn nullable(&self, schema: &Schema) -> Result<bool> {
        self.0.nullable(schema)
    }
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let schema = batch.schema_ref();
        let (l, r, op) = (self.0.left(), self.0.right(), *self.0.op());
        let answer = match (l.data_type(schema)?, r.data_type(schema)?, op) {
            (DataType::Int64, DataType::Int64, _) => {
                let (l, r) = (l.evaluate(batch)?, r.evaluate(batch)?);
                // (each its own loop, with no call in it)
                let fast = bigint(&l).zip(bigint(&r)).and_then(|(l, r)| match op {
                    Operator::Plus => fast::<Int64Type>(l, r, i64::overflowing_add),
                    Operator::Minus => fast(l, r, i64::overflowing_sub),
                    _ => fast(l, r, i64::overflowing_mul),
                });
                return fast.map_or_else(|| slow(&l, &r, op), |answer| Ok(ColumnarValue::Array(Arc::new(answer))));
            }
            (x @ DataType::Decimal128(..), y @ DataType::Decimal128(..), Operator::Plus | Operator::Minus) => {
                let (l, r) = (l.evaluate(batch)?, r.evaluate(batch)?);
                let of = BinaryTypeCoercer::new(&x, &op, &y).get_result_type()?;
                let fast = decimal(&l, scale_of(&of)).zip(decimal(&r, scale_of(&of))).and_then(|(l, r)| match op {
                    Operator::Plus => fast::<Decimal128Type>(l, r, i128::overflowing_add),
                    _ => fast(l, r, i128::overflowing_sub),
                });
                fast.map_or_else(|| slow(&l, &r, op), |answer| Ok(ColumnarValue::Array(Arc::new(answer.with_data_type(of)))))?
            }
            _ => self.0.evaluate(batch)?,
        };
        if digits_fit(&answer) { Ok(answer) } else { Err(crate::codes::for_datafusion(crate::codes::coded("22003", TOO_WIDE))) }
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.0.children()
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        let [l, r]: [Arc<dyn PhysicalExpr>; 2] = children.try_into().map_err(|_| datafusion::common::DataFusionError::Internal("a binary expression has two children".into()))?;
        Ok(Arc::new(Fast(BinaryExpr::new(l, *self.0.op(), r).with_fail_on_overflow(true))))
    }
    fn evaluate_bounds(&self, children: &[&Interval]) -> Result<Interval> {
        self.0.evaluate_bounds(children)
    }
    fn propagate_constraints(&self, interval: &Interval, children: &[&Interval]) -> Result<Option<Vec<Interval>>> {
        self.0.propagate_constraints(interval, children)
    }
    fn get_properties(&self, children: &[ExprProperties]) -> Result<ExprProperties> {
        self.0.get_properties(children)
    }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt_sql(f)
    }
}

pub(crate) const TOO_WIDE: &str = "numeric field overflow: a DECIMAL holds 38 digits";

/// The OR of each value's absolute value, over all of `xs`'s slots: never less than the largest of them.
pub(crate) fn magnitude(xs: &Decimal128Array) -> u128 {
    xs.values().iter().fold(0, |all, x| all | x.unsigned_abs())
}

/// Whether each value of a DECIMAL(38, s) has 38 digits or fewer: an i128 holds 39-digit ones too, which arrow's checked
/// kernels answer and the type's text and casts cut. Any other type's values do.
pub(crate) fn digits_fit(v: &ColumnarValue) -> bool {
    match v {
        ColumnarValue::Array(a) if matches!(a.data_type(), DataType::Decimal128(38, _)) => {
            let a = a.as_primitive::<Decimal128Type>();
            // (below `MOST` in the OR, every value is; else each is looked at)
            magnitude(a) < MOST || a.iter().flatten().all(|x| x.unsigned_abs() < MOST)
        }
        ColumnarValue::Scalar(ScalarValue::Decimal128(Some(x), 38, _)) => x.unsigned_abs() < MOST,
        _ => true,
    }
}

/// One side of a `+`, a `-` or a `*`: a column's values, or the constant every row has.
enum Side<'a, T> {
    Each(&'a [T], Option<&'a NullBuffer>),
    One(T),
}

fn bigint(v: &ColumnarValue) -> Option<Side<'_, i64>> {
    match v {
        ColumnarValue::Array(a) => Some(Side::Each(a.as_primitive::<Int64Type>().values(), a.nulls())),
        ColumnarValue::Scalar(ScalarValue::Int64(Some(x))) => Some(Side::One(*x)),
        _ => None,
    }
}

/// A DECIMAL side in units of 10⁻ˢ: a column that is held so, or a constant.
fn decimal(v: &ColumnarValue, s: i8) -> Option<Side<'_, i128>> {
    match v {
        ColumnarValue::Array(a) if matches!(a.data_type(), DataType::Decimal128(_, of) if *of == s) => Some(Side::Each(a.as_primitive::<Decimal128Type>().values(), a.nulls())),
        ColumnarValue::Scalar(ScalarValue::Decimal128(Some(x), _, of)) => Some(Side::One(x.checked_mul(10i128.checked_pow(s.checked_sub(*of)?.try_into().ok()?)?)?)),
        _ => None,
    }
}

/// `f` of two sides, or None where any overflowed (a value under a NULL too) or both are constants, for DataFusion's checked
/// kernel to decide.
fn fast<T: ArrowPrimitiveType>(l: Side<T::Native>, r: Side<T::Native>, f: impl Fn(T::Native, T::Native) -> (T::Native, bool)) -> Option<PrimitiveArray<T>> {
    let mut over = false;
    let mut each = |x: T::Native, y: T::Native| {
        let (v, o) = f(x, y);
        over |= o;
        v
    };
    let (values, nulls): (Vec<T::Native>, _) = match (l, r) {
        (Side::Each(a, n), Side::Each(b, m)) => (a.iter().zip(b).map(|(&x, &y)| each(x, y)).collect(), NullBuffer::union(n, m)),
        (Side::Each(a, nulls), Side::One(y)) => (a.iter().map(|&x| each(x, y)).collect(), nulls.cloned()),
        (Side::One(x), Side::Each(b, nulls)) => (b.iter().map(|&y| each(x, y)).collect(), nulls.cloned()),
        (Side::One(_), Side::One(_)) => return None,
    };
    (!over).then(|| PrimitiveArray::new(values.into(), nulls))
}

/// Each of `es` checked over `schema`'s rows, and whether any had arithmetic to check.
fn all<'a>(es: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>, schema: &Schema, any: &mut bool) -> Result<Exprs> {
    es.into_iter()
        .map(|e| {
            let t = checked(e, schema, false)?;
            *any |= t.transformed;
            Ok(t.data)
        })
        .collect()
}

/// A filter's condition, checked as `all`'s are: only the rows it is true on count.
fn condition(e: &Arc<dyn PhysicalExpr>, schema: &Schema, any: &mut bool) -> Result<Arc<dyn PhysicalExpr>> {
    let t = checked(e, schema, true)?;
    *any |= t.transformed;
    Ok(t.data)
}

/// `p` rebuilt with its expressions checked, where it has any arithmetic: a node with nothing to check comes back as `p` itself,
/// before anything is built (a node of a kind not listed is left as it is).
fn node(p: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let mut any = false;
    let new: Arc<dyn ExecutionPlan> = if let Some(x) = p.downcast_ref::<ProjectionExec>() {
        let es = all(x.expr().iter().map(|e| &e.expr), &x.input().schema(), &mut any)?;
        if !any {
            return Ok(Transformed::no(p));
        }
        let named = es.into_iter().zip(x.expr()).map(|(e, old)| ProjectionExpr::new(e, old.alias.clone()));
        Arc::new(ProjectionExec::try_new_with_schema_metadata(named, Arc::clone(x.input()), &x.schema())?)
    } else if let Some(x) = p.downcast_ref::<FilterExec>() {
        let e = condition(x.predicate(), &x.input().schema(), &mut any)?;
        if !any {
            return Ok(Transformed::no(p));
        }
        Arc::new(FilterExecBuilder::from(x).with_predicate(e).build()?)
    } else if let Some(x) = p.downcast_ref::<AggregateExec>() {
        let (g, rows, input) = (x.group_expr(), x.input().schema(), x.input_schema());
        let groups = all(g.expr().iter().map(|(e, _)| e), &rows, &mut any)?;
        let filters: Vec<Option<Arc<dyn PhysicalExpr>>> = x.filter_expr().iter().map(|f| f.as_ref().map(|f| condition(f, &input, &mut any)).transpose()).collect::<Result<_>>()?;
        let aggregates = x
            .aggr_expr()
            .iter()
            .zip(&filters)
            .map(|(a, filter)| {
                let mut here = false;
                let parts = a.all_expressions();
                // (an argument that may fail is worked out for the rows the FILTER keeps only, as Postgres works each out: `sum(10 / x)
                // FILTER (WHERE x <> 0)` refuses no row it leaves out; a volatile FILTER is drawn for each row, so its arguments stay as they are)
                let args = parts
                    .args
                    .iter()
                    .map(|e| {
                        let t = checked(e, &input, false)?;
                        let kept = filter.as_ref().filter(|f| (t.transformed || crate::undecided::may_fail(&t.data, &input)) && !is_volatile(f));
                        here |= t.transformed || kept.is_some();
                        Ok(match kept {
                            Some(f) => Arc::new(CaseExpr::try_new(None, vec![(Arc::clone(f), t.data)], None)?) as Arc<dyn PhysicalExpr>,
                            None => t.data,
                        })
                    })
                    .collect::<Result<Exprs>>()?;
                let order = all(&parts.order_by_exprs, &input, &mut here)?;
                any |= here;
                Ok(match here.then(|| remade(a, args, order)).flatten() {
                    Some(new) => Arc::new(new),
                    None => Arc::clone(a),
                })
            })
            .collect::<Result<_>>()?;
        if !any {
            return Ok(Transformed::no(p));
        }
        let groups = PhysicalGroupBy::new(groups.into_iter().zip(g.expr()).map(|(e, (_, n))| (e, n.clone())).collect(), g.null_expr().to_vec(), g.groups().to_vec(), g.has_grouping_set());
        Arc::new(AggregateExec::try_new(*x.mode(), groups, aggregates, filters, Arc::clone(x.input()), x.input_schema())?)
    } else if let Some(x) = p.downcast_ref::<SortExec>() {
        let es = all(x.expr().iter().map(|s| &s.expr), &x.input().schema(), &mut any)?;
        if !any {
            return Ok(Transformed::no(p));
        }
        let Some(order) = LexOrdering::new(es.into_iter().zip(x.expr().iter()).map(|(expr, s)| PhysicalSortExpr { expr, options: s.options })) else {
            return Ok(Transformed::no(p));
        };
        Arc::new(SortExec::new(order, Arc::clone(x.input())).with_fetch(x.fetch()).with_preserve_partitioning(x.preserve_partitioning()))
    } else if let Some(x) = p.downcast_ref::<BoundedWindowAggExec>() {
        let ws = windows(x.window_expr(), &x.input().schema(), &mut any)?;
        if !any {
            return Ok(Transformed::no(p));
        }
        Arc::new(BoundedWindowAggExec::try_new(ws, Arc::clone(x.input()), x.input_order_mode.clone(), repartitions(config))?)
    } else if let Some(x) = p.downcast_ref::<WindowAggExec>() {
        let ws = windows(x.window_expr(), &x.input().schema(), &mut any)?;
        if !any {
            return Ok(Transformed::no(p));
        }
        Arc::new(WindowAggExec::try_new(ws, Arc::clone(x.input()), repartitions(config))?)
    } else if let Some(x) = p.downcast_ref::<HashJoinExec>() {
        let (left, right) = (x.left().schema(), x.right().schema());
        let on = x.on().iter().map(|(l, r)| Ok((all([l], &left, &mut any)?.remove(0), all([r], &right, &mut any)?.remove(0)))).collect::<Result<_>>()?;
        let filter = x.filter().map(|f| join_filter(f, &mut any)).transpose()?;
        if !any {
            return Ok(Transformed::no(p));
        }
        x.builder().with_on(on).with_filter(filter).build_exec()?
    } else if let Some(x) = p.downcast_ref::<NestedLoopJoinExec>() {
        let filter = x.filter().map(|f| join_filter(f, &mut any)).transpose()?;
        if !any {
            return Ok(Transformed::no(p));
        }
        Arc::new(NestedLoopJoinExecBuilder::from(x).with_filter(filter).build()?)
    } else {
        return Ok(Transformed::no(p));
    };
    Ok(Transformed::yes(new))
}

/// `a` with new arguments and a new order. DataFusion's own (`with_new_expressions`) forgets that a function was reversed, as
/// `array_agg(x * 2 ORDER BY id DESC)` is over rows sorted by `id`: it then gave them in the opposite order. A reversed one is
/// turned back, changed and reversed again.
fn remade(a: &AggregateFunctionExpr, args: Exprs, order: Exprs) -> Option<AggregateFunctionExpr> {
    match a.is_reversed() {
        false => a.with_new_expressions(args, order),
        true => a.reverse_expr()?.with_new_expressions(args, order)?.reverse_expr(),
    }
}

/// A window function's `is_reversed` and `ignore_nulls`, which DataFusion doesn't show but its `{:?}` text ends with. Read from the
/// end only: the arguments come first in the text, and a string argument may spell the flags (`lag(s, 1, 'is_reversed: true')`).
pub(crate) fn window_flags(u: &datafusion::physical_plan::windows::WindowUDFExpr) -> Option<(bool, bool)> {
    let shown = format!("{u:?}");
    [(false, false), (false, true), (true, false), (true, true)].into_iter().find(|(r, i)| shown.ends_with(&format!("is_reversed: {r}, ignore_nulls: {i} }}")))
}

/// Whether a window's aggregate has no FILTER, which DataFusion doesn't show either: its `{:?}` text ends with it.
pub(crate) fn unfiltered(a: &dyn WindowExpr) -> bool { format!("{a:?}").ends_with("filter: None }") }

/// A window's functions with their arguments, partitions and orders checked, over `input`'s rows. DataFusion rebuilds a
/// sliding aggregate's (`with_new_expressions`, its FILTER kept); a plain aggregate's is made again from its parts where it has
/// no FILTER (`unfiltered`), and a function's of its own (`lag(x + 1)`) from its
/// arguments, with IGNORE NULLS as it was (which DataFusion shows only in its Debug text). A function reversed by a rule
/// before this one (none is: this is the first) is left as it is. An aggregate's FILTER isn't reachable from here (its
/// trait is DataFusion's own), so `x * 2` in one still wraps round.
fn windows(ws: &[Arc<dyn WindowExpr>], input: &Schema, any: &mut bool) -> Result<Vec<Arc<dyn WindowExpr>>> {
    use datafusion::physical_plan::windows::{create_udwf_window_expr, WindowUDFExpr};
    ws.iter()
        .map(|w| {
            let mut here = false;
            let parts = w.all_expressions();
            let (args, by, sorts) = (all(&parts.args, input, &mut here)?, all(&parts.partition_by_exprs, input, &mut here)?, all(&parts.order_by_exprs, input, &mut here)?);
            let order: Vec<PhysicalSortExpr> = sorts.iter().zip(w.order_by()).map(|(e, s)| PhysicalSortExpr { expr: Arc::clone(e), options: s.options }).collect();
            let frame = Arc::clone(w.get_window_frame());
            let new: Option<Arc<dyn WindowExpr>> = if let Some(p) = w.as_any().downcast_ref::<PlainAggregateWindowExpr>() {
                let a = p.get_aggregate_expr();
                let a_sorts = all(a.order_bys().iter().map(|s| &s.expr), input, &mut here)?;
                remade(a, args, a_sorts).filter(|_| unfiltered(p)).map(|a| Arc::new(PlainAggregateWindowExpr::new(Arc::new(a), &by, &order, frame, None)) as _)
            } else if let Some(s) = w.as_any().downcast_ref::<StandardWindowExpr>() {
                let func = s.get_standard_func_expr();
                let made = match func.as_any().downcast_ref::<WindowUDFExpr>() {
                    Some(u) => {
                        let args = all(u.args(), input, &mut here)?;
                        match window_flags(u) {
                            Some((false, ignore_nulls)) => Some(create_udwf_window_expr(u.fun(), &args, input, func.name().to_string(), ignore_nulls)?),
                            _ => None,
                        }
                    }
                    None => None,
                };
                Some(Arc::new(StandardWindowExpr::new(made.unwrap_or_else(|| Arc::clone(func)), &by, &order, frame)))
            } else {
                w.with_new_expressions(args, by, sorts)
            };
            *any |= here;
            Ok(new.filter(|_| here).unwrap_or_else(|| Arc::clone(w)))
        })
        .collect()
}

/// A window may repartition its rows as DataFusion's planner decided it (`can_repartition`, which it doesn't show).
fn repartitions(config: &ConfigOptions) -> bool {
    config.execution.target_partitions > 1 && config.optimizer.repartition_windows
}

fn join_filter(f: &JoinFilter, any: &mut bool) -> Result<JoinFilter> {
    let e = condition(f.expression(), f.schema(), any)?;
    Ok(JoinFilter::new(e, f.column_indices().to_vec(), Arc::clone(f.schema())))
}

/// A constant's `+`, `-` or `*` (or `-x`) of whole numbers or DECIMALs whose answer is past its type, as a call that refuses
/// where it is worked out (`Overflowed`): the simplifier, which runs next, would fold it wrapped. Each side is the simplifier's
/// own folding of it (one that overflows is already such a call, so has none), a CASE's and a COALESCE's that name a column
/// too: `CASE WHEN true THEN 9223372036854775807 ELSE n END + 1` is folded at once.
#[derive(Debug)]
pub struct Constants;

impl OptimizerRule for Constants {
    fn name(&self) -> &str {
        "pondra_checked_constants"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        crate::optimize::rewrite_typed(plan, arithmetic, overflowed)
    }
}

/// A value two aggregates share, each under its own FILTER, is worked out only for the rows one of those FILTERs keeps. With
/// `100 / x` written twice, DataFusion's `common_sub_expression_eliminate` takes it into a projection below, for every row,
/// and a row every FILTER drops refuses (x = 0). So such a value becomes `CASE WHEN f1 OR f2 THEN 100 / x END` in each
/// aggregate, one CASE that is still worked out once. Only a division, a modulo, a cast or a scalar function is
/// looked at: a `+`, `-` or `*` stays one product (a sum of products over twelve FILTERs stays one).
#[derive(Debug)]
pub struct SharedArguments;

impl OptimizerRule for SharedArguments {
    fn name(&self) -> &str {
        "pondra_shared_arguments"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        match plan {
            LogicalPlan::Aggregate(a) => match shared_args(&a)? {
                Some(aggr) => Ok(Transformed::yes(LogicalPlan::Aggregate(Aggregate::try_new(a.input, a.group_expr, aggr)?))),
                None => Ok(Transformed::no(LogicalPlan::Aggregate(a))),
            },
            plan => Ok(Transformed::no(plan)),
        }
    }
}

/// The aggregate call `e` is, through an alias; None for any other expression.
fn call(e: &Expr) -> Option<&AggregateFunction> {
    match e {
        Expr::Alias(a) => match a.expr.as_ref() {
            Expr::AggregateFunction(f) => Some(f),
            _ => None,
        },
        Expr::AggregateFunction(f) => Some(f),
        _ => None,
    }
}

/// `a`'s aggregates with each shared value in its CASE over the filters that want it; None where nothing changes.
fn shared_args(a: &Aggregate) -> Result<Option<Vec<Expr>>> {
    let calls: Vec<&AggregateFunction> = a.aggr_expr.iter().filter_map(call).collect();
    if !calls.iter().any(|f| f.params.filter.is_some()) || calls.iter().any(|f| f.params.filter.as_deref().is_some_and(|w| w.is_volatile())) {
        return Ok(None);
    }
    let schema = a.input.schema();
    // (one `create_physical_expr` can't make isn't breakable)
    let breakable = |e: &Expr| {
        let kind = match e {
            Expr::BinaryExpr(b) => matches!(b.op, Operator::Divide | Operator::Modulo),
            Expr::Cast(_) => true,
            Expr::ScalarFunction(f) => f.func.name() != "pondra_order_key",
            _ => false,
        };
        kind && create_physical_expr(e, schema, &Default::default(), &Default::default()).is_ok_and(|p| crate::undecided::may_fail(&p, schema.as_arrow()))
    };
    // (each breakable value: the times it is written, and whether one of them is outside every FILTER)
    let mut uses: HashMap<Expr, (usize, bool)> = HashMap::new();
    let mut note = |e: &Expr, outside: bool| {
        crate::optimize::expr_seen(e, &mut |x: &Expr| {
            if breakable(x) {
                let u = uses.entry(x.clone()).or_insert((0, false));
                *u = (u.0 + 1, u.1 || outside);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map(|_| ())
    };
    for g in &a.group_expr {
        note(g, true)?;
    }
    for f in &calls {
        let outside = f.params.filter.is_none();
        for e in f.params.args.iter().chain(f.params.order_by.iter().map(|s| &s.expr)) {
            note(e, outside)?;
        }
    }
    let shared: HashSet<Expr> = uses.into_iter().filter(|(_, (n, outside))| *n > 1 && !*outside).map(|(e, _)| e).collect();
    if shared.is_empty() {
        return Ok(None);
    }
    let holds = |e: &Expr| crate::optimize::any_in(e, &mut |x| shared.contains(x));
    // (the distinct filters of the calls that hold one, ORed: the rows that need it)
    let mut filters: Vec<Expr> = vec![];
    for f in &calls {
        if let Some(w) = f.params.filter.as_deref() {
            if f.params.args.iter().chain(f.params.order_by.iter().map(|s| &s.expr)).any(|e| holds(e)) && !filters.contains(w) {
                filters.push(w.clone());
            }
        }
    }
    let Some(guard) = filters.into_iter().reduce(Expr::or) else { return Ok(None) };
    let names = NamePreserver::new_for_projection();
    let mut changed = false;
    // (the shared value alone goes in the CASE, not all of the argument: a `sum` and an `avg` of one division cast it apart)
    let mut guarded = |e: Expr| -> Result<Expr> {
        let t = crate::optimize::expr_down(e, &mut |x| match &x {
            Expr::Case(c) if c.when_then_expr.first().is_some_and(|(w, _)| **w == guard) => Ok(Transformed::new(x, false, TreeNodeRecursion::Jump)), // (done in an earlier pass)
            // (a CASE has no metadata: a jsonb would lose its mark)
            _ if shared.contains(&x) && x.to_field(schema)?.1.metadata().is_empty() => {
                let when = vec![(Box::new(guard.clone()), Box::new(x))];
                Ok(Transformed::new(Expr::Case(Case { expr: None, when_then_expr: when, else_expr: None }), true, TreeNodeRecursion::Jump))
            }
            _ => Ok(Transformed::no(x)),
        })?;
        changed |= t.transformed;
        Ok(t.data)
    };
    let mut aggr = Vec::with_capacity(a.aggr_expr.len());
    for e in &a.aggr_expr {
        let name = names.save(e);
        let mut new = e.clone();
        if let Expr::AggregateFunction(f) = match &mut new {
            Expr::Alias(al) => &mut *al.expr,
            other => other,
        } {
            for it in f.params.args.iter_mut().chain(f.params.order_by.iter_mut().map(|s| &mut s.expr)) {
                *it = guarded(std::mem::take(it))?;
            }
        }
        aggr.push(name.restore(new));
    }
    Ok(changed.then_some(aggr))
}

/// An arithmetic expression of constants, the only ones `Constants` looks at.
fn arithmetic(e: &Expr) -> bool {
    match e {
        Expr::BinaryExpr(b) => matches!(b.op, Operator::Plus | Operator::Minus | Operator::Multiply) && settled(&b.right) && settled(&b.left), // (a long sum's right side is the short one)
        Expr::Negative(x) => settled(x),
        _ => false,
    }
}

/// Whether the simplifier may find `e` a constant: it names no column, or picks among values by what may be known before a row is
/// read. Most CASEs and COALESCEs ask each row (`asks`), and a sum of hundreds of them is looked at once for each `+`.
fn settled(e: &Expr) -> bool {
    let picks = &mut |e: &Expr| match e {
        Expr::Case(c) => match (&c.expr, c.when_then_expr.first()) {
            (Some(of), Some((value, _))) => !(column(of) && known(value)),
            (None, Some((when, _))) => !asks(when),
            _ => true,
        },
        Expr::ScalarFunction(f) if matches!(f.name(), "coalesce" | "nvl" | "ifnull") => !f.args.first().is_some_and(column),
        Expr::ScalarFunction(f) => f.func.short_circuits(),
        _ => false,
    };
    !e.any_column_refs() || crate::optimize::any_in(e, picks)
}

/// Whether `when` compares a column with a value, or is an AND or an OR of such: true of one row and not of another.
fn asks(when: &Expr) -> bool {
    match when {
        Expr::BinaryExpr(b) if matches!(b.op, Operator::And | Operator::Or) => asks(&b.left) && asks(&b.right),
        Expr::BinaryExpr(b) if matches!(b.op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq) => (column(&b.left) && known(&b.right)) || (known(&b.left) && column(&b.right)),
        Expr::InList(l) => column(&l.expr) && !l.list.is_empty() && l.list.iter().all(known),
        _ => false,
    }
}

/// A column, as a cast may read it.
fn column(e: &Expr) -> bool {
    match e {
        Expr::Cast(c) => column(&c.expr),
        _ => matches!(e, Expr::Column(_)),
    }
}

/// A value written down, and no NULL.
fn known(e: &Expr) -> bool { matches!(e, Expr::Literal(v, _) if !v.is_null()) }

/// `e` as the call that refuses, where it is a constant's arithmetic past its type; None otherwise.
pub(crate) fn overflowed(e: &Expr, schema: &DFSchema) -> Option<Expr> {
    if !arithmetic(e) {
        return None; // (every expression of a plan that has one comes here: a `/` of two constants is no overflow)
    }
    let t = e.get_type(schema).ok()?;
    let value = |x: &Expr| crate::optimize::constant_over(x, schema);
    if let (DataType::Decimal128(38, _), Expr::BinaryExpr(b)) = (&t, e) {
        let (l, r) = (ColumnarValue::Scalar(value(&b.left)?), ColumnarValue::Scalar(value(&b.right)?));
        let answer = match b.op {
            Operator::Plus => apply(&l, &r, numeric::add),
            Operator::Minus => apply(&l, &r, numeric::sub),
            _ => apply(&l, &r, numeric::mul),
        };
        return if digits_fit(&answer.ok()?) { None } else { refusal(TOO_WIDE.into(), &t) }; // (arrow refuses one past an i128)
    }
    let (lo, hi) = bounds(&t)?;
    let value = |x: &Expr| value(x).and_then(|v| whole(&v));
    let (answer, text) = match e {
        Expr::BinaryExpr(b) => {
            let (l, r) = (value(&b.left)?, value(&b.right)?);
            let answer = match b.op {
                Operator::Plus => l + r,
                Operator::Minus => l - r,
                _ => l.checked_mul(r)?,
            };
            (answer, format!("{l} {} {r}", b.op))
        }
        Expr::Negative(x) => {
            let v = value(x)?;
            (-v, format!("-({v})"))
        }
        _ => return None,
    };
    if (lo..=hi).contains(&answer) {
        return None;
    }
    refusal(format!("{} out of range: {text}", crate::type_names::name(&t)), &t)
}

/// The call that refuses with `why` in the place of a value of type `t`.
fn refusal(why: String, t: &DataType) -> Option<Expr> {
    let null = ScalarValue::try_from(t).ok()?;
    let call = ScalarUDF::new_from_impl(Overflowed(Signature::any(2, Volatility::Volatile)));
    Some(Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(call), vec![Expr::Literal(ScalarValue::Utf8(Some(why)), None), Expr::Literal(null, None)])))
}

/// The least and greatest value of a whole-number type.
fn bounds(t: &DataType) -> Option<(i128, i128)> {
    Some(match t {
        DataType::Int8 => (i8::MIN.into(), i8::MAX.into()),
        DataType::Int16 => (i16::MIN.into(), i16::MAX.into()),
        DataType::Int32 => (i32::MIN.into(), i32::MAX.into()),
        DataType::Int64 => (i64::MIN.into(), i64::MAX.into()),
        DataType::UInt8 => (0, u8::MAX.into()),
        DataType::UInt16 => (0, u16::MAX.into()),
        DataType::UInt32 => (0, u32::MAX.into()),
        DataType::UInt64 => (0, u64::MAX.into()),
        _ => return None,
    })
}

/// A whole number's value.
fn whole(v: &ScalarValue) -> Option<i128> {
    Some(match v {
        ScalarValue::Int8(Some(x)) => (*x).into(),
        ScalarValue::Int16(Some(x)) => (*x).into(),
        ScalarValue::Int32(Some(x)) => (*x).into(),
        ScalarValue::Int64(Some(x)) => (*x).into(),
        ScalarValue::UInt8(Some(x)) => (*x).into(),
        ScalarValue::UInt16(Some(x)) => (*x).into(),
        ScalarValue::UInt32(Some(x)) => (*x).into(),
        ScalarValue::UInt64(Some(x)) => (*x).into(),
        _ => return None,
    })
}

/// `pondra_overflowed(why, NULL of the type)`: refuses with `why` (22003) where it is worked out over any row; the type's
/// NULL otherwise. Volatile, so the simplifier leaves it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Overflowed(Signature);

impl ScalarUDFImpl for Overflowed {
    fn name(&self) -> &str {
        "pondra_overflowed"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[1].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_null_array(args.return_field.data_type(), 0)));
        }
        let why = match &args.args[0] {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(why))) => why.clone(),
            _ => "out of range".to_string(),
        };
        Err(crate::codes::for_datafusion(crate::codes::coded("22003", why)))
    }
}

/// `sum`, a sum (DataFusion's, or `fsum`'s, which adds DOUBLEs as DataFusion's adds the rest), named `name`, with a
/// BIGINT's and a UBIGINT's sum checked, `sum(DISTINCT …)`'s too: past its range it refuses (22003) in `words` (a
/// UBIGINT's in its own), where DataFusion's wraps round. A DECIMAL(38, s)'s sum is checked too (`decimal_sums`: past 38 digits
/// it refuses), and so is its `sum(DISTINCT …)`. A DECIMAL of fewer digits would need 10^10 rows to pass its digits, so it stays
/// DataFusion's, as does a DOUBLE's and an interval's, and an Arrow Decimal32 or Decimal64 (which no table holds).
pub fn sum(name: &'static str, words: &'static str, sum: AggregateUDF) -> AggregateUDF {
    AggregateUDF::new_from_impl(CheckedSum { name, words, sum, half: None })
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CheckedSum {
    name: &'static str,
    words: &'static str,
    sum: AggregateUDF,
    half: Option<Half>,
}

/// One of the two sums that one is split into (`in_two`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Half {
    /// Of BIGINTs or UBIGINTs, or of other such sums: its answer is what a partial sum's state is (`WIDE`), and never refused.
    First,
    /// Of those: a BIGINT or a UBIGINT, refused past its range as the one sum is.
    Second(DataType),
}

/// `sum`, the query's own over values of this type, as two functions, one over the other's answers: a grouping put below the query's
/// (`eager.rs`) adds up rows that a join above it may drop, so a BIGINT's sum there is no refusal yet, however big. A DECIMAL's are
/// `sum` both times. None for another's sum.
pub(crate) fn in_two(sum: &Arc<AggregateUDF>, of: &DataType) -> Option<[Arc<AggregateUDF>; 2]> {
    let checked = sum.inner().downcast_ref::<CheckedSum>().filter(|s| s.half.is_none())?;
    let half = |half| Arc::new(AggregateUDF::new_from_impl(CheckedSum { half: Some(half), ..checked.clone() }));
    Some(match of {
        DataType::Int64 | DataType::UInt64 => [half(Half::First), half(Half::Second(of.clone()))],
        _ => [sum.clone(), sum.clone()],
    })
}

/// Which sum an answer's type asks for: a BIGINT's or a UBIGINT's (each integer is summed as one), a DECIMAL(38, s)'s
/// (`decimal_sums`), the `sum(DISTINCT …)` of either, or DataFusion's own. (A lone DISTINCT is planned as a sum over a GROUP BY;
/// `Distinct` is one beside another DISTINCT, or in a window's frame.)
#[derive(Clone, Copy, PartialEq, Eq)]
enum Which {
    Integers,
    Decimals,
    Distinct,
    Other,
}

impl CheckedSum {
    fn which(&self, args: &AccumulatorArgs) -> Which {
        match self.half {
            Some(_) => Which::Integers,
            None => which(args),
        }
    }

    fn answer(&self, args: &AccumulatorArgs) -> Answer { Answer { words: self.words, unsigned: args.return_field.data_type() == &DataType::UInt64, wide: self.half == Some(Half::First) } }
}

fn which(args: &AccumulatorArgs) -> Which {
    match (args.is_distinct, args.return_field.data_type()) {
        (false, DataType::Int64 | DataType::UInt64) => Which::Integers,
        (false, DataType::Decimal128(38, _)) => Which::Decimals,
        (true, DataType::Int64 | DataType::UInt64 | DataType::Decimal128(38, _)) => Which::Distinct,
        _ => Which::Other,
    }
}

/// The scale of a DECIMAL's type (a DECIMAL(38, s) answer's s).
fn scale_of(t: &DataType) -> i8 {
    match t {
        DataType::Decimal128(_, s) => *s,
        _ => 0,
    }
}

impl AggregateUDFImpl for CheckedSum {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        self.sum.inner().signature()
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match self.half {
            Some(_) => Ok(types.to_vec()), // (made of values coerced already)
            None => self.sum.inner().coerce_types(types),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match &self.half {
            Some(Half::First) => Ok(WIDE),
            Some(Half::Second(whole)) => Ok(whole.clone()),
            None => self.sum.inner().return_type(types),
        }
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        match self.half.is_some() || !args.is_distinct && matches!(args.return_type(), DataType::Int64 | DataType::UInt64) {
            true => Ok(vec![Field::new(format_state_name(args.name, "sum"), WIDE, true).into()]), // (NULL where there is none)
            false => self.sum.inner().state_fields(args),
        }
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        match self.which(&args) {
            Which::Integers => Ok(Box::new(Total { answer: self.answer(&args), ..Default::default() })),
            Which::Decimals => Ok(Box::new(decimal_sums::Total::new(scale_of(args.return_field.data_type())))),
            Which::Distinct => Ok(Box::new(Distinct::new(self.words, args.return_field.data_type().clone()))),
            Which::Other => self.sum.inner().accumulator(args),
        }
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.half.is_some() || self.sum.inner().groups_accumulator_supported(args)
    }
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        match self.which(&args) {
            Which::Integers => Ok(Box::new(Sums { answer: self.answer(&args), ..Default::default() })),
            Which::Decimals => {
                let scale = scale_of(args.return_field.data_type());
                Ok(Box::new(decimal_sums::Groups::new(self.sum.inner().create_groups_accumulator(args)?, scale)))
            }
            Which::Distinct | Which::Other => self.sum.inner().create_groups_accumulator(args),
        }
    }
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        match self.which(&args) {
            Which::Integers => Ok(Box::new(Total { answer: self.answer(&args), ..Default::default() })),
            Which::Decimals => Ok(Box::new(decimal_sums::Total::new(scale_of(args.return_field.data_type())))),
            Which::Distinct => Ok(Box::new(Distinct::new(self.words, args.return_field.data_type().clone()))),
            Which::Other => self.sum.inner().create_sliding_accumulator(args),
        }
    }
    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.sum.inner().order_sensitivity()
    }
    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.sum.inner().set_monotonicity(data_type)
    }
    // (`sum(x + 1)` as `sum(x) + count(x)`, and a sum read from a file's statistics, as DataFusion's: ClickBench's 90 sums)
    fn simplify_expr_op_literal(&self, agg: &AggregateFunction, arg: &Expr, op: Operator, lit: &Expr, arg_is_left: bool) -> Result<Option<Expr>> {
        match (&self.half, lit) {
            (Some(_), _) => Ok(None),
            (None, Expr::Literal(ScalarValue::Decimal128(Some(v), ..), _)) if v.unsigned_abs() < 10u128.pow(18) => Ok(of_its_sum(agg, arg, op, lit, arg_is_left)),
            (None, Expr::Literal(ScalarValue::Decimal128(..), _)) => Ok(None),
            (None, Expr::Literal(l, _)) if matches!(l.data_type(), DataType::Interval(_) | DataType::Duration(_)) => Ok(None), // (a count times it has no type)
            _ => self.sum.inner().simplify_expr_op_literal(agg, arg, op, lit, arg_is_left),
        }
    }
    fn value_from_stats(&self, args: &StatisticsArgs) -> Option<ScalarValue> {
        self.half.is_none().then(|| self.sum.inner().value_from_stats(args)).flatten()
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.sum.inner().documentation()
    }
}

/// A sum of `arg` and a DECIMAL constant, `arg <op> lit` (`lit <op> arg` where `arg` isn't on the left), as one made of `sum(arg)`: DECIMALs
/// add up exactly in any order, and 18 digits by a count stay within 38. (Not a BIGINT's `sum(x - c)`: that may be asked just because `sum(x)` is past a BIGINT.)
fn of_its_sum(agg: &AggregateFunction, arg: &Expr, op: Operator, lit: &Expr, arg_is_left: bool) -> Option<Expr> {
    let mut sum = agg.clone();
    sum.params.args = vec![arg.clone()];
    let sum = Expr::AggregateFunction(sum);
    let each = || lit.clone() * datafusion::logical_expr::cast(datafusion::functions_aggregate::count::count(arg.clone()), DataType::Decimal128(20, 0));
    match op {
        Operator::Plus => Some(sum + each()),
        Operator::Minus if arg_is_left => Some(sum - each()),
        Operator::Minus => Some(each() - sum),
        Operator::Multiply => Some(sum * lit.clone()),
        _ => None,
    }
}

/// A BIGINT's or a UBIGINT's sum's partial state: the sum so far, past their range if it must be (only the whole sum is refused).
const WIDE: DataType = DataType::Decimal128(38, 0);

/// A UBIGINT sum past its range refuses in these words (the way out is a cast).
const UBIGINT_WORDS: &str = "ubigint out of range: a sum past a ubigint (cast its values to DECIMAL(38, 0) to sum past it)";

pub(crate) fn over(words: &'static str) -> datafusion::error::DataFusionError {
    crate::codes::for_datafusion(crate::codes::coded("22003", words))
}

/// What a sum answers with: a UBIGINT (`unsigned`) or a BIGINT, past whose range it refuses (22003), or `wide`, a partial sum's state.
#[derive(Clone, Copy, Debug, Default)]
struct Answer {
    words: &'static str,
    unsigned: bool,
    wide: bool,
}

impl Answer {
    fn past(&self) -> datafusion::error::DataFusionError { over(if self.unsigned { UBIGINT_WORDS } else { self.words }) }

    /// One sum's (NULL for none).
    fn scalar(&self, sum: Option<i128>) -> Result<ScalarValue> {
        Ok(match self {
            Answer { wide: true, .. } => ScalarValue::Decimal128(sum, 38, 0),
            Answer { unsigned: true, .. } => ScalarValue::UInt64(sum.map(u64::try_from).transpose().map_err(|_| self.past())?),
            _ => ScalarValue::Int64(sum.map(i64::try_from).transpose().map_err(|_| self.past())?),
        })
    }

    /// Each group's.
    fn array(&self, sums: impl Iterator<Item = i128>, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
        Ok(match self {
            Answer { wide: true, .. } => Arc::new(Decimal128Array::new(sums.collect(), nulls).with_precision_and_scale(38, 0)?),
            Answer { unsigned: true, .. } => Arc::new(UInt64Array::new(sums.map(u64::try_from).collect::<std::result::Result<Vec<u64>, _>>().map_err(|_| self.past())?.into(), nulls)),
            _ => Arc::new(Int64Array::new(sums.map(i64::try_from).collect::<std::result::Result<Vec<i64>, _>>().map_err(|_| self.past())?.into(), nulls)),
        })
    }
}

/// The rows of `xs` that count, as one bitmap: valid, and kept by `filter` where there is one (a NULL there keeps none).
pub(crate) fn counted(xs: &dyn Array, filter: Option<&BooleanArray>) -> BooleanBuffer {
    let filter = filter.map(|f| match f.nulls() {
        Some(n) => f.values() & n.inner(),
        None => f.values().clone(),
    });
    match (xs.nulls(), filter) {
        (Some(n), Some(f)) => n.inner() & &f,
        (Some(n), None) => n.inner().clone(),
        (None, Some(f)) => f,
        (None, None) => BooleanBuffer::new_set(xs.len()),
    }
}

/// A BIGINT's values, or partial sums' (`WIDE`), each with whether it is there (not NULL, and kept by the filter).
fn each<'a, T: ArrowPrimitiveType>(xs: &'a PrimitiveArray<T>, filter: Option<&'a BooleanArray>) -> impl Iterator<Item = Option<i128>> + 'a
where
    T::Native: Into<i128>,
{
    (0..xs.len()).map(move |r| (xs.is_valid(r) && filter.is_none_or(|f| f.is_valid(r) && f.value(r))).then(|| xs.value(r).into()))
}

/// One sum (no GROUP BY, or a window's frame): the BIGINTs (or UBIGINTs) added in 128 bits, so only an answer past their
/// range is refused, whatever the rows' order, and how many were added, for a frame whose rows have all left it (NULL then,
/// as a sum of none is).
#[derive(Debug, Default)]
struct Total {
    answer: Answer,
    sum: i128,
    count: u64,
}

impl Total {
    fn add(&mut self, xs: &ArrayRef, sign: i128) {
        let n = (xs.len() - xs.null_count()) as u64;
        let part: i128 = match xs.data_type() {
            DataType::Decimal128(..) => each(xs.as_primitive::<Decimal128Type>(), None).flatten().sum(),
            DataType::UInt64 => match xs.as_primitive::<UInt64Type>() {
                xs if xs.null_count() == 0 => xs.values().iter().map(|&x| i128::from(x)).sum(),
                xs => each(xs, None).flatten().sum(),
            },
            _ => match xs.as_primitive::<Int64Type>() {
                // (the common case, in half the time of arrow's `sum_checked`, whose `Result` a value doesn't vectorize)
                xs if xs.null_count() == 0 => xs.values().iter().map(|&x| i128::from(x)).sum(),
                xs => each(xs, None).flatten().sum(),
            },
        };
        self.sum += sign * part;
        self.count = if sign == 1 { self.count + n } else { self.count.saturating_sub(n) };
    }
}

impl Accumulator for Total {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], 1);
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.add(&states[0], 1); // (each partial sum counts as one: only whether there is any is read)
        Ok(())
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], -1);
        Ok(())
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Decimal128((self.count > 0).then_some(self.sum), 38, 0)])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.answer.scalar((self.count > 0).then_some(self.sum))
    }
    fn size(&self) -> usize {
        size_of::<Self>()
    }
}

/// A `sum(DISTINCT …)` of BIGINTs, UBIGINTs or DECIMAL(38, s)s (one, or a window's frame): each distinct value with how many rows
/// hold it, so a row leaving the frame takes its value out only with its last, and their sum in 256 bits. `typ` is the answer's type.
#[derive(Debug)]
struct Distinct {
    words: &'static str,
    typ: DataType,
    held: std::collections::HashMap<i128, usize>,
    sum: i256,
}

impl Distinct {
    fn new(words: &'static str, typ: DataType) -> Self {
        Distinct { words, typ, held: Default::default(), sum: i256::ZERO }
    }
    /// The answer as its scalar, NULL for `None`: a DECIMAL(38, s)'s checked (`decimal_sums::answer`), a BIGINT's or a UBIGINT's
    /// refused past its range.
    fn scalar(&self, sum: Option<i256>) -> Result<ScalarValue> {
        if let DataType::Decimal128(38, scale) = self.typ {
            return Ok(ScalarValue::Decimal128(sum.map(decimal_sums::answer).transpose()?, 38, scale));
        }
        let answer = Answer { words: self.words, unsigned: self.typ == DataType::UInt64, wide: false };
        answer.scalar(sum.map(|s| s.to_i128().ok_or_else(|| answer.past())).transpose()?)
    }
}

/// A batch's values, BIGINTs, UBIGINTs or DECIMALs, as 128 bits (NULLs left out).
fn wide_values(xs: &ArrayRef) -> Vec<i128> {
    match xs.data_type() {
        DataType::UInt64 => xs.as_primitive::<UInt64Type>().iter().flatten().map(i128::from).collect(),
        DataType::Decimal128(..) => xs.as_primitive::<Decimal128Type>().iter().flatten().collect(),
        _ => xs.as_primitive::<Int64Type>().iter().flatten().map(i128::from).collect(),
    }
}

impl Accumulator for Distinct {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for x in wide_values(&values[0]) {
            let n = self.held.entry(x).or_default();
            if *n == 0 {
                self.sum += i256::from_i128(x);
            }
            *n += 1;
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for values in states[0].as_list::<i32>().iter().flatten() {
            self.update_batch(&[values])?; // (another part's distinct values: a row each)
        }
        Ok(())
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for x in wide_values(&values[0]) {
            if let std::collections::hash_map::Entry::Occupied(mut n) = self.held.entry(x) {
                *n.get_mut() -= 1;
                if *n.get() == 0 {
                    n.remove();
                    self.sum -= i256::from_i128(x);
                }
            }
        }
        Ok(())
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values = self.held.keys().map(|x| self.scalar(Some(i256::from_i128(*x)))).collect::<Result<Vec<ScalarValue>>>()?;
        Ok(vec![ScalarValue::List(ScalarValue::new_list(&values, &self.typ, true))])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.scalar((!self.held.is_empty()).then_some(self.sum))
    }
    fn size(&self) -> usize {
        size_of::<Self>() + self.held.capacity() * size_of::<(i128, usize)>()
    }
}

/// A sum per group, exact as `Total`'s: `sums` is each group's sum modulo 2⁶⁴ (it wraps), `carry` is how many times that
/// has wrapped past it (the sum is `carry · 2⁶⁴ + sums`), and `seen` is whether the group has a value. Only `evaluate` and
/// `state` read the sum whole.
///
/// `seen` is kept only once a batch has a NULL or a filtered row (`gaps`). Until then every group has a value, as each
/// was made for a row of a batch with none, so the common batch writes nothing per row but the sum (DataFusion's
/// `SeenValues::All`).
#[derive(Debug, Default)]
struct Sums {
    answer: Answer,
    sums: Vec<i64>,
    carry: Vec<i64>,
    seen: Vec<bool>,
    gaps: bool,
}

/// A group's exact sum, from its wrapping low 64 bits and its carry of 2⁶⁴s.
fn exact(lo: i64, carry: i64) -> i128 {
    ((carry as i128) << 64) + lo as i128
}

impl Sums {
    /// Adds `lo + hi · 2⁶⁴` to group `g`: `lo` into its wrapping `sums`, where a wrap moves `carry` by one (the way `lo`
    /// goes: up for a positive `lo`, down for a negative one), and `hi` into `carry`.
    fn put(&mut self, g: usize, lo: i64, hi: i64) {
        let (s, o) = self.sums[g].overflowing_add(lo);
        self.sums[g] = s;
        self.carry[g] += hi;
        if o {
            self.carry[g] += if lo < 0 { -1 } else { 1 };
        }
        if self.gaps {
            self.seen[g] = true;
        }
    }
    /// The first groups' sums, as `answer` gives them, taken out.
    fn take(&mut self, groups: EmitTo, answer: Answer) -> Result<ArrayRef> {
        let sums = groups.take_needed(&mut self.sums);
        let carry = groups.take_needed(&mut self.carry);
        let nulls = self.gaps.then(|| NullBuffer::from(groups.take_needed(&mut self.seen)));
        answer.array(sums.iter().zip(&carry).map(|(&lo, &c)| exact(lo, c)), nulls)
    }
    /// Adds a 128-bit `x` to group `g`, split into its low 64 bits and the rest.
    fn put_wide(&mut self, g: usize, x: i128) {
        let lo = x as i64;
        self.put(g, lo, ((x - lo as i128) >> 64) as i64);
    }
    /// Adds each row's value to its group (`groups`'s entry), where there is one (NULLs and filtered rows are `None`).
    fn put_each(&mut self, groups: &[usize], xs: impl Iterator<Item = Option<i128>>) {
        for (&g, x) in groups.iter().zip(xs) {
            if let Some(x) = x {
                self.put_wide(g, x);
            }
        }
    }
    fn add(&mut self, xs: &ArrayRef, groups: &[usize], filter: Option<&BooleanArray>, total: usize) {
        let whole = xs.null_count() == 0 && filter.is_none();
        if !whole && !self.gaps {
            // (the first batch with a NULL or a filtered row: every group so far has a value)
            self.seen = vec![true; self.sums.len()];
            self.gaps = true;
        }
        self.sums.resize(total, 0);
        self.carry.resize(total, 0);
        if self.gaps {
            self.seen.resize(total, false);
        }
        match xs.data_type() {
            DataType::Decimal128(..) => self.put_each(groups, each(xs.as_primitive::<Decimal128Type>(), filter)),
            DataType::UInt64 => self.put_each(groups, each(xs.as_primitive::<UInt64Type>(), filter)),
            _ if whole => {
                // (the common case: the loop works on slices, with no call that borrows `self` per row, and writes only
                // the sum, a carry where it wraps)
                let values: &[i64] = xs.as_primitive::<Int64Type>().values();
                let (sums, carry) = (&mut self.sums[..], &mut self.carry[..]);
                for (&g, &x) in groups.iter().zip(values.iter()) {
                    let (s, o) = sums[g].overflowing_add(x);
                    sums[g] = s;
                    if o {
                        carry[g] += if x < 0 { -1 } else { 1 };
                    }
                }
                if self.gaps {
                    for &g in groups {
                        self.seen[g] = true;
                    }
                }
            }
            _ => {
                // (a BIGINT with NULLs or a filter: only the rows that count, found 64 at a time in one bitmap, their i64
                // values as they are, on slices as in the common case; `gaps` is set here, so each marks its group seen)
                let xs = xs.as_primitive::<Int64Type>();
                let (values, rows) = (xs.values(), counted(xs, filter));
                let (sums, carry, seen) = (&mut self.sums[..], &mut self.carry[..], &mut self.seen[..]);
                for r in rows.set_indices() {
                    let (g, x) = (groups[r], values[r]);
                    let (s, o) = sums[g].overflowing_add(x);
                    sums[g] = s;
                    if o {
                        carry[g] += if x < 0 { -1 } else { 1 };
                    }
                    seen[g] = true;
                }
            }
        }
    }
}

impl GroupsAccumulator for Sums {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.add(&values[0], groups, filter, total);
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.add(&states[0], groups, None, total);
        Ok(())
    }
    /// Each row its own group's state (a partial aggregate that stops grouping): its BIGINT (UBIGINT), NULL where the filter drops it.
    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        let wide: Decimal128Array = match values[0].data_type() {
            DataType::Decimal128(..) => each(values[0].as_primitive::<Decimal128Type>(), filter).collect(),
            DataType::UInt64 => each(values[0].as_primitive::<UInt64Type>(), filter).collect(),
            _ => each(values[0].as_primitive::<Int64Type>(), filter).collect(),
        };
        Ok(vec![Arc::new(wide.with_precision_and_scale(38, 0)?)])
    }
    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> { self.take(emit_to, self.answer) }
    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> { Ok(vec![self.take(emit_to, Answer { wide: true, ..self.answer })?]) }
    fn size(&self) -> usize {
        (self.sums.capacity() + self.carry.capacity()) * size_of::<i64>() + self.seen.capacity()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    fn session() -> SessionContext {
        crate::engine::session(SessionConfig::new().with_target_partitions(4), Arc::new(RuntimeEnv::default()))
    }

    /// `sql`'s rows, each its columns' text joined by commas (`NULL` for a NULL).
    pub(crate) async fn rows(ctx: &SessionContext, sql: &str) -> anyhow::Result<Vec<String>> {
        let batches = crate::engine::sql(ctx, sql).await?.collect().await?;
        let text = |c: &dyn datafusion::arrow::array::Array, r| if c.is_null(r) { "NULL".to_string() } else { array_value_to_string(c, r).unwrap() };
        Ok(batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| b.columns().iter().map(|c| text(c.as_ref(), r)).collect::<Vec<_>>().join(","))).collect())
    }

    /// A CASE or a COALESCE that asks each row is no constant, and isn't simplified to see whether it is, once for each `+` of a
    /// long sum; one whose answer may be known before a row is read is.
    #[test]
    fn only_what_may_be_a_constant_is_looked_at() {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::functions::core::expr_fn::coalesce;
        use datafusion::logical_expr::Expr;
        use datafusion::prelude::{cast, col, in_list, lit, when};
        let picks = |w: Expr| when(w, lit(1i64)).otherwise(col("b")).unwrap();
        let null = || lit(ScalarValue::Int64(None));
        for (e, may) in [
            (picks(col("a").eq(lit(3i64))), false),
            (picks(cast(col("a"), DataType::Int64).gt(lit(3i64)).and(lit(5i64).not_eq(col("b")))), false),
            (picks(in_list(col("a"), vec![lit(3i64), lit(4i64)], false)), false),
            (coalesce(vec![col("a"), lit(0i64)]), false),
            (col("a"), false),
            (picks(lit(true)), true),
            (picks(col("a").is_null()), true), // (never so of a NOT NULL column)
            (picks(col("a").eq(null())), true),
            (coalesce(vec![null(), lit(5i64), col("a")]), true),
            (lit(3i64), true),
        ] {
            assert_eq!(super::settled(&e), may, "{e}");
            assert_eq!(super::arithmetic(&(e.clone() + lit(1i64))), may, "{e} + 1");
        }
    }

    /// Sums of one DECIMAL column and constants are made of the column's one sum (`of_its_sum`), and each has the value and the type it
    /// has alone: with NULLs, of no row, of groups with neither.
    #[tokio::test]
    async fn sums_of_a_column_and_constants_are_made_of_its_sum() {
        let ctx = session();
        ctx.sql("CREATE TABLE t AS SELECT x % 7 k, CASE WHEN x % 7 > 1 OR x % 7 = 1 AND x % 2 = 0 THEN CAST(x % 1000 AS DECIMAL(15, 2)) / 8 - 50 END::DECIMAL(15, 3) q FROM generate_series(1, 5000) s(x)").await.unwrap().collect().await.unwrap();
        let sums = ["sum(q)", "sum(q + 1)", "sum(2 + q)", "sum(q - 2.5)", "sum(0.0001 - q)", "sum(q * 1.25)", "sum(-3 * q)", "sum(q * 0)"];
        for from in ["FROM t", "FROM t WHERE k > 7", "FROM t WHERE k = 0", "FROM t GROUP BY k ORDER BY k", "FROM t WHERE k > 7 GROUP BY k ORDER BY k"] {
            let of = async |list: &str| {
                let df = ctx.sql(&format!("SELECT {list} {from}")).await.unwrap();
                let (types, plan) = (df.schema().fields().iter().map(|f| f.data_type().clone()).collect::<Vec<_>>(), format!("{}", df.clone().into_optimized_plan().unwrap().display_indent()));
                let schema = df.schema().inner().clone();
                (types, plan, datafusion::arrow::compute::concat_batches(&schema, &df.collect().await.unwrap()).unwrap())
            };
            let (types, plan, all) = of(&sums.join(", ")).await;
            let aggregate = plan.lines().find(|l| l.trim_start().starts_with("Aggregate:")).unwrap();
            assert_eq!(aggregate.matches("sum(").count(), 1, "{plan}");
            for (i, sum) in sums.iter().enumerate() {
                let (alone, _, one) = of(sum).await;
                assert_eq!((&types[i], all.column(i)), (&alone[0], one.column(0)), "{sum} {from}");
            }
        }
    }

    /// Past a whole number's range, `+`, `-`, `*` and a sum's answer refuse (22003), where DataFusion's wrapped round: in each node
    /// that works them out, and in a constant the simplifier would have folded. Floats, DECIMALs and answers in range are
    /// as they were, and a constant's overflow where it isn't worked out (`CASE WHEN false`) is not refused.
    #[tokio::test]
    async fn whole_numbers_refuse_to_overflow() {
        let ctx = session();
        let one = "(VALUES (CAST(9223372036854775807 AS BIGINT), CAST(2147483647 AS INT), 1))";
        let big = format!("{one} v(x, i, k)");
        let mut wrong = Vec::new(); // (every case's mismatch, at once)
        for sql in [
            format!("SELECT x + 1 FROM {big}"),
            format!("SELECT -2 - x FROM {big}"),
            format!("SELECT x * 2 FROM {big}"),
            format!("SELECT -x - 2 FROM {big}"),
            format!("SELECT i + i FROM {big}"), // (an INT and an INT; `i + 1` is a BIGINT here, as a whole literal is one)
            format!("SELECT k FROM {big} WHERE x + k > 0"),
            format!("SELECT k FROM {big} ORDER BY x + k"),
            format!("SELECT k + x, count(*) FROM {big} GROUP BY k + x"),
            format!("SELECT sum(x + k) FROM {big}"),
            format!("SELECT sum(x + k) OVER (ORDER BY k) FROM {big}"),
            format!("SELECT sum(x + k) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM {big}"),
            format!("SELECT row_number() OVER (PARTITION BY x + k) FROM {big}"),
            format!("SELECT max(k) OVER (ORDER BY x * 2) FROM {big}"),
            format!("SELECT a.k FROM {one} AS a(x, i, k) JOIN {one} AS b(x, i, k) ON a.x + a.k = b.x"),
            "SELECT sum(x) FROM (VALUES (9223372036854775807), (1)) v(x)".to_string(),
            "SELECT k, sum(x) FROM (VALUES (1, 9223372036854775807), (1, 1), (2, 5)) v(k, x) GROUP BY k".to_string(),
            // (`sum(DISTINCT …)` beside another DISTINCT, and in a window's frame: DataFusion's distinct sum wrapped round)
            "SELECT sum(DISTINCT x), count(DISTINCT k) FROM (VALUES (9223372036854775807, 1), (1, 2), (1, 3)) v(x, k)".to_string(),
            "SELECT sum(DISTINCT x) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (9223372036854775807, 1), (1, 2)) v(x, k)".to_string(),
            "SELECT 9223372036854775807 + 1".to_string(),
            "SELECT CAST(2147483647 AS INT) * CAST(2 AS INT)".to_string(),
            "SELECT -(-9223372036854775807 - 1)".to_string(),
        ] {
            match rows(&ctx, &sql).await {
                Ok(r) => wrong.push(format!("{sql}: answered {r:?}")),
                Err(e) if crate::codes::of(&e) != "22003" => wrong.push(format!("{sql}: {e:#}")),
                Err(_) => {}
            }
        }
        for (sql, want) in [
            (format!("SELECT x - 1, i - 1, k * 3 FROM {big}"), "9223372036854775806,2147483646,3"),
            ("SELECT CASE WHEN k > 1 THEN 9223372036854775807 + 1 ELSE 0 END FROM (VALUES (1)) v(k)".to_string(), "0"),
            ("SELECT 1 + 2, sum(x), sum(x + 1) FROM (VALUES (1), (2)) v(x)".to_string(), "3,3,5"),
            // (a sum is what it is by itself, whatever sums are beside it: not one made of theirs that passes a BIGINT on its way, adds
            // up to another last digit or multiplies an interval by an interval)
            ("SELECT sum(x), sum(x + 6000000000000000000) FROM (VALUES (-4500000000000000000), (-4500000000000000000)) v(x)".to_string(), "-9000000000000000000,3000000000000000000"),
            ("SELECT sum(d) > 0, sum(d + CAST(0.1 AS DOUBLE)) FROM (VALUES (CAST(0.1 AS DOUBLE)), (0.2), (0.3)) v(d)".to_string(), "true,0.9000000000000001"),
            ("SELECT sum(i) = INTERVAL '3 hours', sum(i + INTERVAL '1 day') = INTERVAL '2 days 3 hours', sum(i + INTERVAL '2 days') = INTERVAL '4 days 3 hours' FROM (VALUES (INTERVAL '1 hour'), (INTERVAL '2 hours')) v(i)".to_string(), "true,true,true"),
            ("SELECT sum(d + 0.5), sum(d + 1.5) FROM (VALUES (CAST(10.50 AS DECIMAL(15, 2))), (2.25)) v(d)".to_string(), "13.75,15.75"),
            ("SELECT sum(DISTINCT x), count(DISTINCT k) FROM (VALUES (1, 1), (1, 2), (2, 2)) v(x, k)".to_string(), "3,2"),
            // (a sum past BIGINT's range on its way that ends in it answers, in any order: only the answer is checked)
            ("SELECT sum(x) FROM (VALUES (9223372036854775807), (1), (-5)) v(x)".to_string(), "9223372036854775803"),
            ("SELECT k, sum(x) FROM (VALUES (1, 9223372036854775807), (1, 1), (1, -5)) v(k, x) GROUP BY k".to_string(), "1,9223372036854775803"),
            ("SELECT max(s) FROM (SELECT sum(x) OVER () AS s FROM (VALUES (9223372036854775807), (1), (-5)) v(x))".to_string(), "9223372036854775803"),
            ("SELECT x * 10 > CAST('1e308' AS DOUBLE) FROM (VALUES (CAST('1e308' AS DOUBLE))) v(x)".to_string(), "true"),
            // (a constant's division beside a constant's sum: BigQuery's DATETIME_DIFF(…, DAY) of two literals)
            ("SELECT (CAST(48297600000000 AS BIGINT) - 0) / 86400000000".to_string(), "559"),
            ("SELECT sum(p * (1 - d)) FROM (VALUES (CAST(10.50 AS DECIMAL(15, 2)), CAST(0.10 AS DECIMAL(15, 2)))) v(p, d)".to_string(), "9.4500"),
        ] {
            match rows(&ctx, &sql).await {
                Ok(r) if r == [want] => {}
                got => wrong.push(format!("{sql}: {got:?}, not {want}")),
            }
        }
        // (a window aggregate's FILTER is kept: one with arithmetic in it is left as DataFusion planned it)
        let sql = "SELECT sum(x + 1) FILTER (WHERE x > 1) OVER (ORDER BY x) FROM (VALUES (1), (2), (3)) v(x)";
        match rows(&ctx, sql).await {
            Ok(r) if r == ["NULL", "3", "7"] => {}
            got => wrong.push(format!("{sql}: {got:?}")),
        }
        // (a BIGINT's column against a column, a constant either side, and a NULL: each row's own answer)
        let sql = "SELECT x + k, x - 1, 5 * k, x * NULL FROM (VALUES (1, NULL), (NULL, 2), (-9223372036854775807, 4)) v(x, k)";
        match rows(&ctx, sql).await {
            Ok(r) if r == ["NULL,0,NULL,NULL", "NULL,NULL,10,NULL", "-9223372036854775803,-9223372036854775808,20,NULL"] => {}
            got => wrong.push(format!("{sql}: {got:?}")),
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// A `+` and a `-` of two DECIMALs are DataFusion's own, and refused where they are: two columns, a column and a constant on
    /// either side, of one scale and of two, with NULLs, and values that pass 38 digits or an i128.
    #[test]
    fn a_decimals_sum_is_datafusions() {
        use super::*;
        use datafusion::physical_expr::expressions::{Column, Literal};
        let column = |p: u8, s: i8, f: &dyn Fn(i128) -> Option<i128>| Arc::new((0..100).map(f).collect::<Decimal128Array>().with_precision_and_scale(p, s).unwrap()) as ArrayRef;
        let most = 10i128.pow(38) - 1;
        let columns = [
            column(15, 2, &|i| Some(i * 7_919 - 300_000)),
            column(15, 2, &|i| (i % 7 != 3).then_some(i * i * 101)),
            column(9, 4, &|i| Some(i * 13 - 500)),
            column(38, 2, &|i| Some(if i == 60 { most } else { i })),
            column(38, 2, &|i| (i != 61).then_some(if i == 60 { -most } else { -i })),
        ];
        let fields: Vec<Field> = columns.iter().enumerate().map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true)).collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns.to_vec()).unwrap();
        let mut sides: Vec<Arc<dyn PhysicalExpr>> = (0..columns.len()).map(|i| Arc::new(Column::new(&format!("c{i}"), i)) as _).collect();
        for (x, p, s) in [(Some(100), 3, 2), (Some(1), 1, 0), (Some(12_345), 9, 4), (Some(most), 38, 2), (None, 15, 2)] {
            sides.push(Arc::new(Literal::new(ScalarValue::Decimal128(x, p, s))));
        }
        let mut refused = 0;
        for (l, r) in sides.iter().flat_map(|l| sides.iter().map(move |r| (l, r))) {
            for op in [Operator::Plus, Operator::Minus] {
                let own = BinaryExpr::new(l.clone(), op, r.clone()).with_fail_on_overflow(true);
                let answer = |v: Result<ColumnarValue>| v.ok().filter(digits_fit).map(|v| v.into_array(100).unwrap());
                let (fast, own) = (answer(Fast(own.clone()).evaluate(&batch)), answer(own.evaluate(&batch)));
                refused += usize::from(own.is_none());
                assert_eq!(fast.as_ref().map(|a| a.data_type()), own.as_ref().map(|a| a.data_type()), "{l} {op} {r}");
                assert_eq!(fast.as_ref(), own.as_ref(), "{l} {op} {r}");
            }
        }
        assert!((5..60).contains(&refused), "{refused} refused");
    }

    /// A UBIGINT's sum is checked as a BIGINT's (`arrow_cast`: the bare session has no UBIGINT name, the front's passes give it): past its range it refuses (22003), where DataFusion's wrapped round, and its
    /// answer is a UBIGINT. Its GROUP BY and a `sum(DISTINCT …)` beside another DISTINCT are checked too.
    #[tokio::test]
    async fn a_ubigint_sum_refuses_past_its_range() {
        let ctx = session();
        let mut wrong = Vec::new(); // (every case's mismatch, at once)
        for sql in [
            "SELECT sum(x) FROM (VALUES (arrow_cast(18446744073709551615, 'UInt64')), (arrow_cast(1, 'UInt64'))) v(x)",
            "SELECT k, sum(x) FROM (VALUES (1, arrow_cast(18446744073709551615, 'UInt64')), (1, arrow_cast(1, 'UInt64'))) v(k, x) GROUP BY k",
            "SELECT sum(DISTINCT x), count(DISTINCT y) FROM (VALUES (arrow_cast(18446744073709551615, 'UInt64'), 1), (arrow_cast(1, 'UInt64'), 2)) v(x, y)",
        ] {
            match rows(&ctx, sql).await {
                Ok(r) => wrong.push(format!("{sql}: answered {r:?}")),
                Err(e) if crate::codes::of(&e) != "22003" => wrong.push(format!("{sql}: {e:#}")),
                Err(_) => {}
            }
        }
        for (sql, want) in [
            ("SELECT sum(x), arrow_typeof(sum(x)) FROM (VALUES (arrow_cast(18446744073709551614, 'UInt64')), (arrow_cast(1, 'UInt64'))) v(x)", "18446744073709551615,UInt64"),
            ("SELECT sum(x) FROM (VALUES (arrow_cast(1, 'UInt64'))) v(x) WHERE false", "NULL"),
        ] {
            match rows(&ctx, sql).await {
                Ok(r) if r == [want] => {}
                got => wrong.push(format!("{sql}: {got:?}, not {want}")),
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// A plain aggregate's FILTER keeps a row it drops from refusing (audit M5): `sum(x * 2) FILTER (WHERE x < 10)` over
    /// BIGINT's MAX and 3 answers 6 as Postgres does, where the MAX row's `x * 2` used to refuse; a kept row that overflows still
    /// refuses (22003), and a `count(*)` FILTER and a GROUP BY one answer as before.
    #[tokio::test]
    async fn a_plain_aggregates_filter_keeps_a_dropped_row_from_refusing() {
        let ctx = session();
        let big = "(VALUES (9223372036854775807), (3)) v(x)";
        let mut wrong = Vec::new(); // (every case's mismatch, at once)
        for (sql, want) in [
            (format!("SELECT sum(x * 2) FILTER (WHERE x < 10) FROM {big}"), "6"),
            (format!("SELECT count(*) FILTER (WHERE x < 10) FROM {big}"), "1"),
            ("SELECT k, sum(x * 2) FILTER (WHERE x < 10) FROM (VALUES (1, 9223372036854775807), (1, 3), (2, 4)) v(k, x) GROUP BY k ORDER BY k".to_string(), "1,6;2,8"),
        ] {
            match rows(&ctx, &sql).await {
                Ok(r) if r.join(";") == want => {}
                got => wrong.push(format!("{sql}: {got:?}, not {want}")),
            }
        }
        // (a kept row's overflow still refuses)
        let sql = format!("SELECT sum(x * 2) FILTER (WHERE x > 0) FROM {big}");
        match rows(&ctx, &sql).await {
            Err(e) if crate::codes::of(&e) == "22003" => {}
            got => wrong.push(format!("{sql}: {got:?}, not 22003")),
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// A value two aggregates share, each under its own FILTER, is worked out for the rows one of those FILTERs keeps (Postgres
    /// answers 30 and 15 for the first query); a share outside every FILTER, or under a FILTER that keeps the 0, still refuses
    /// (22012). A `*` is not breakable, so `x * 2` in two FILTERs has no CASE. A window's `sum(s::int)` FILTER is worked out
    /// for the rows its FILTER keeps too.
    #[tokio::test]
    async fn a_value_two_aggregates_share_is_worked_out_for_the_rows_their_filters_keep() {
        let ctx = session();
        let zero = "(VALUES (0), (5), (10)) v(x)";
        let mut wrong = Vec::new(); // (every case's mismatch, at once)
        for (sql, want) in [
            (format!("SELECT sum(100 / x) FILTER (WHERE x <> 0) AS a, avg(100 / x) FILTER (WHERE x <> 0) AS b FROM {zero}"), "30,15.0"),
            ("SELECT sum(100 / x) FILTER (WHERE x > 0), sum(100 / x) FILTER (WHERE x < 0) FROM (VALUES (0), (5), (-10)) v(x)".to_string(), "20,-10"),
            (format!("SELECT count(DISTINCT 100 / x) FILTER (WHERE x <> 0), count(100 / x) FILTER (WHERE x <> 0) FROM {zero}"), "2,2"),
            (format!("SELECT array_agg(100 / x ORDER BY 100 / x) FILTER (WHERE x <> 0) FROM {zero}"), "[10, 20]"),
            ("SELECT sum(s::int) FILTER (WHERE s <> 'x'), max(s::int) FILTER (WHERE s <> 'x') FROM (VALUES ('x'), ('5')) v(s)".to_string(), "5,5"),
            ("SELECT sum(s::int) FILTER (WHERE s <> 'x') OVER () FROM (VALUES ('x'), ('5')) v(s)".to_string(), "5;5"),
        ] {
            match rows(&ctx, &sql).await {
                Ok(r) if r.join(";") == want => {}
                got => wrong.push(format!("{sql}: {got:?}, not {want}")),
            }
        }
        for sql in [
            format!("SELECT sum(100 / x) FILTER (WHERE x >= 0), avg(100 / x) FILTER (WHERE x >= 0) FROM {zero}"),
            format!("SELECT sum(100 / x) FILTER (WHERE x <> 0), max(100 / x) FROM {zero}"),
        ] {
            match rows(&ctx, &sql).await {
                Err(e) if crate::codes::of(&e) == "22012" => {}
                got => wrong.push(format!("{sql}: {got:?}, not 22012")),
            }
        }
        // (the plans: the division once, under a CASE over the filter; `*` not at all)
        let shared = crate::engine::sql(&ctx, &format!("SELECT sum(100 / x) FILTER (WHERE x <> 0), avg(100 / x) FILTER (WHERE x <> 0) FROM {zero}")).await.unwrap();
        let shared = shared.into_optimized_plan().unwrap().display_indent().to_string();
        let worked_out: usize = shared.lines().filter(|l| l.trim_start().starts_with("Projection")).map(|l| l.matches(" / ").count()).sum(); // (an aggregate's name holds one too)
        assert_eq!(worked_out, 1, "{shared}");
        assert!(shared.contains("CASE WHEN"), "{shared}");
        let product = crate::engine::sql(&ctx, &format!("SELECT sum(x * 2) FILTER (WHERE x > 0), max(x * 2) FILTER (WHERE x > 1) FROM {zero}")).await.unwrap();
        let product = product.into_optimized_plan().unwrap().display_indent().to_string();
        assert!(!product.contains("CASE"), "{product}");
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// A plan with nothing to check comes back as the same `Arc` at every node: a filter, two aggregates, a sort and a projection
    /// with no `+`, `-` or `*` (`Checked` builds nothing). With them, the plan is rebuilt once, and running `Checked` on that
    /// again returns it as it is (a checked `+` is a `Fast`, which it doesn't check again).
    #[tokio::test]
    async fn a_plan_with_nothing_to_check_comes_back_as_the_same_plan() -> anyhow::Result<()> {
        use super::Checked;
        use datafusion::physical_optimizer::PhysicalOptimizerRule;
        let ctx = SessionContext::new(); // (a bare session: none of Pondra's rules)
        let from = "(VALUES (1, 2), (1, 3), (2, 4)) v(k, x)";
        let plain = ctx.sql(&format!("SELECT k, count(*), sum(x) FROM {from} WHERE x > 1 GROUP BY k ORDER BY k")).await?.create_physical_plan().await?;
        let same = Checked.optimize(plain.clone(), ctx.state().config_options())?;
        assert!(Arc::ptr_eq(&plain, &same), "a plan with nothing to check was rebuilt");

        let arithmetic = ctx.sql(&format!("SELECT k, count(*), sum(x + 1) FROM {from} WHERE x > 1 GROUP BY k ORDER BY k * 2")).await?.create_physical_plan().await?;
        let checked = Checked.optimize(arithmetic.clone(), ctx.state().config_options())?;
        assert!(!Arc::ptr_eq(&arithmetic, &checked), "a plan with `+` and `*` was not rebuilt");
        let again = Checked.optimize(checked.clone(), ctx.state().config_options())?;
        assert!(Arc::ptr_eq(&checked, &again), "a plan with nothing left to check was rebuilt");
        Ok(())
    }

    /// A CASE DataFusion proved never NULL stays so with its arithmetic checked: `THEN -x` was refused as the plan's schema
    /// changing (the CASE's proof sees through a `NegativeExpr` only), in a projection, under a cast and in a group; its
    /// checked negation still refuses the least BIGINT (22003).
    #[tokio::test]
    async fn a_case_proved_never_null_stays_so_checked() -> anyhow::Result<()> {
        let ctx = session();
        let t = "(VALUES (CAST(1 AS BIGINT)), (NULL), (3)) t(x)";
        let case = "CASE WHEN x IS NOT NULL THEN -x ELSE 0 END";
        assert_eq!(rows(&ctx, &format!("SELECT {case} AS e FROM {t} ORDER BY e")).await?, ["-3", "-1", "0"]);
        assert_eq!(rows(&ctx, &format!("SELECT CASE WHEN x IS NOT NULL THEN CAST(-x AS DOUBLE) ELSE 0 END AS e FROM {t} ORDER BY e")).await?, ["-3.0", "-1.0", "0.0"]);
        assert_eq!(rows(&ctx, &format!("SELECT {case} AS e, count(*) FROM {t} GROUP BY e ORDER BY e")).await?, ["-3,1", "-1,1", "0,1"]);
        let plan = crate::engine::sql(&ctx, &format!("SELECT {case} AS e FROM {t}")).await?.create_physical_plan().await?;
        assert!(!plan.schema().field(0).is_nullable(), "the checked CASE is said to be NULL somewhere");
        let least = rows(&ctx, &format!("SELECT {case} FROM (VALUES (CAST(NULL AS BIGINT)), (-9223372036854775807 - 1)) t(x)")).await;
        assert_eq!(least.as_ref().map_err(crate::codes::of).err(), Some("22003"), "{least:?}");
        Ok(())
    }

    /// A group's sum past BIGINT on its way answers, and one that ends past it refuses (22003). `range(0, 20000)` by
    /// `value % 4`, with M = 9223372036854775807 and each row 0 unless listed (the other rows of each group are 0):
    /// - group 0 (values 0, 4, 8, 12, 16 as M, M, -M, -M, 5): running sums M, 2M (past i64::MAX), M, 0, 5. Answers 5.
    /// - group 1 (values 1, 5, 9, 13, 17 as -M, -M, M, M, 2): running sums -M, -2M (past i64::MIN), -M, 0, 2. Answers 2.
    /// - group 2 (values 2, 6 as M, 1): M + 1 = 2^63, past i64::MAX at the end. Refuses (asked alone: a refusal refuses the statement).
    /// - group 3 as a UBIGINT (values 3, 7, 11 as M, M, 1): 2M + 1 = 2^64 - 1 = 18446744073709551615, past i64::MAX on
    ///   its way and within UBIGINT's range. Answers that.
    #[tokio::test]
    async fn a_group_sum_past_bigint_on_its_way_answers_and_one_that_ends_past_refuses() {
        let ctx = session();
        let (m, n) = ("CAST(9223372036854775807 AS BIGINT)", "CAST(-9223372036854775807 AS BIGINT)");
        let v = format!(
            "(SELECT value % 4 AS k, CASE value WHEN 0 THEN {m} WHEN 4 THEN {m} WHEN 8 THEN {n} WHEN 12 THEN {n} WHEN 16 THEN 5 \
             WHEN 1 THEN {n} WHEN 5 THEN {n} WHEN 9 THEN {m} WHEN 13 THEN {m} WHEN 17 THEN 2 \
             WHEN 2 THEN {m} WHEN 6 THEN 1 ELSE 0 END AS x FROM range(0, 20000)) v"
        );
        let mut wrong = Vec::new(); // (every case's mismatch, at once)
        let sql = format!("SELECT k, sum(x) FROM {v} WHERE k <> 2 GROUP BY k ORDER BY k");
        match rows(&ctx, &sql).await {
            Ok(r) if r.join(";") == "0,5;1,2;3,0" => {}
            got => wrong.push(format!("{sql}: {got:?}, not 0,5;1,2;3,0")),
        }
        let sql = format!("SELECT k, sum(x) FROM {v} WHERE k = 2 GROUP BY k");
        match rows(&ctx, &sql).await {
            Err(e) if crate::codes::of(&e) == "22003" => {}
            got => wrong.push(format!("{sql}: {got:?}, not 22003")),
        }
        // (grouped, so it is `Sums`'s: a sum with no GROUP BY is `Total`'s; one group, k = 3. A searched CASE: sqlparser's
        // generic dialect reads `CASE value WHEN` inside a call's parentheses as no expression)
        let sql = "SELECT k, sum(x), arrow_typeof(sum(x)) FROM (SELECT 3 AS k, arrow_cast(CASE WHEN value IN (3, 7) \
            THEN 9223372036854775807 WHEN value = 11 THEN 1 ELSE 0 END, 'UInt64') AS x FROM range(0, 20000)) v GROUP BY k";
        match rows(&ctx, sql).await {
            Ok(r) if r == ["3,18446744073709551615,UInt64"] => {}
            got => wrong.push(format!("{sql}: {got:?}, not 3,18446744073709551615,UInt64")),
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// `Sums` itself, with its rows in a known order (a query's partitions may meet them in any): a group's sum that passes
    /// BIGINT's MAX on its way and one that passes its MIN answer exactly, through `state` and `merge_batch` as a final
    /// aggregate reads them, and one that ends past MAX refuses (22003). A UBIGINT's wraps past i64's range as its low 64
    /// bits do and answers its MAX.
    #[test]
    fn a_groups_sum_carries_past_bigint_and_back() {
        use super::{Answer, Sums};
        use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, UInt64Array};
        use datafusion::arrow::datatypes::{Int64Type, UInt64Type};
        use datafusion::logical_expr::{EmitTo, GroupsAccumulator};
        let m = i64::MAX;
        let mut partial = Sums::default();
        let xs: ArrayRef = Arc::new(Int64Array::from(vec![m, m, -m, -m, 5, -m, -m, m, m, 2, m, 1]));
        partial.update_batch(&[xs], &[0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 2, 2], None, 3).unwrap();
        let mut last = Sums::default();
        last.merge_batch(&partial.state(EmitTo::All).unwrap(), &[0, 1, 2], 3).unwrap();
        let first = last.evaluate(EmitTo::First(2)).unwrap();
        assert_eq!(first.as_primitive::<Int64Type>().values().to_vec(), vec![5, 2]);
        let e = last.evaluate(EmitTo::All).unwrap_err();
        assert_eq!(crate::codes::of(&anyhow::Error::from(e)), "22003");

        let u = m as u64;
        let mut partial = Sums { answer: Answer { unsigned: true, ..Default::default() }, ..Default::default() };
        let xs: ArrayRef = Arc::new(UInt64Array::from(vec![u, u, 1]));
        partial.update_batch(&[xs], &[0, 0, 0], None, 1).unwrap();
        let mut last = Sums { answer: Answer { unsigned: true, ..Default::default() }, ..Default::default() };
        last.merge_batch(&partial.state(EmitTo::All).unwrap(), &[0], 1).unwrap();
        assert_eq!(last.evaluate(EmitTo::All).unwrap().as_primitive::<UInt64Type>().values().to_vec(), vec![u64::MAX]);

        // (a batch with no NULL keeps no `seen`; the first with a NULL or a filtered row starts it, every group so far
        // with a value: a group whose only row is NULL, or filtered, answers NULL, in `evaluate` and in `state`)
        let mut s = Sums::default();
        s.update_batch(&[Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef], &[0, 1], None, 2).unwrap();
        s.update_batch(&[Arc::new(Int64Array::from(vec![Some(3), None])) as ArrayRef], &[0, 2], None, 3).unwrap();
        let keep = datafusion::arrow::array::BooleanArray::from(vec![true, false]);
        s.update_batch(&[Arc::new(Int64Array::from(vec![4, 5])) as ArrayRef], &[1, 3], Some(&keep), 4).unwrap();
        let state = s.state(EmitTo::First(2)).unwrap();
        let state = state[0].as_primitive::<datafusion::arrow::datatypes::Decimal128Type>();
        assert_eq!((state.value(0), state.value(1), state.null_count()), (4, 6, 0));
        let rest = s.evaluate(EmitTo::All).unwrap();
        let rest = rest.as_primitive::<Int64Type>();
        assert_eq!((rest.len(), rest.is_null(0), rest.is_null(1)), (2, true, true), "a group with only a NULL, and one with only a filtered row");

        // (a BIGINT with a NULL adds its other rows in i64 with the carry, as the common case does: past MAX and back)
        let mut s = Sums::default();
        let xs: ArrayRef = Arc::new(Int64Array::from(vec![Some(m), None, Some(m), Some(-m), Some(m)]));
        s.update_batch(&[xs], &[0, 0, 0, 0, 1], None, 2).unwrap();
        assert_eq!(s.evaluate(EmitTo::All).unwrap().as_primitive::<Int64Type>().values().to_vec(), vec![m, m]);

        // (a slice of a column, its bitmap starting inside a byte: rows None, 1, None, 2, 3; then with a filter whose NULL
        // keeps no row, so group 0 has none left)
        let column = Int64Array::from(vec![Some(100), None, Some(1), None, Some(2), Some(3)]);
        let mut s = Sums::default();
        s.update_batch(&[Arc::new(column.slice(1, 5)) as ArrayRef], &[0, 0, 1, 1, 0], None, 2).unwrap();
        assert_eq!(s.evaluate(EmitTo::All).unwrap().as_primitive::<Int64Type>().values().to_vec(), vec![4, 2]);
        let keep = datafusion::arrow::array::BooleanArray::from(vec![Some(true), None, Some(true), Some(true), Some(false)]);
        let mut s = Sums::default();
        s.update_batch(&[Arc::new(column.slice(1, 5)) as ArrayRef], &[0, 0, 1, 1, 0], Some(&keep), 2).unwrap();
        let sums = s.evaluate(EmitTo::All).unwrap();
        let sums = sums.as_primitive::<Int64Type>();
        assert_eq!((sums.is_null(0), sums.value(1)), (true, 2));
    }

    /// What checking costs: the same sums and products with DataFusion's wrapping ones (its `sum`, no `checked_arithmetic`)
    /// and checked, each the best of three. `[LINEITEM=…] cargo test --release --lib checked_costs -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore]
    async fn checked_costs() {
        let checked = session();
        let rules = checked.state().physical_optimizers().iter().filter(|r| r.name() != "checked_arithmetic").cloned().collect();
        let wrapping = SessionContext::new_with_state(SessionStateBuilder::new_from_existing(checked.state()).with_physical_optimizer_rules(rules).build());
        wrapping.register_udaf(datafusion::functions_aggregate::sum::sum_udaf().as_ref().clone());
        let mut queries = vec![
            "SELECT sum(value * 3 + 1), sum(value - 7) FROM range(100000000)",
            "SELECT sum(value), sum(-value) FROM range(100000000)",
            "SELECT max(value * 3 + 1), min(value - 7) FROM range(100000000)",
            "SELECT value % 1000 AS k, sum(value * 2) FROM range(100000000) GROUP BY k ORDER BY k LIMIT 1",
            // (INT and SMALLINT arithmetic, which takes DataFusion's checked kernels, not `Fast`'s loop; a DECIMAL's `+`)
            "SELECT sum(CAST(value AS INT) * 3 + 1), sum(CAST(value AS INT) - 7) FROM range(100000000)",
            "SELECT sum(CAST(value % 10000 AS SMALLINT) * 3 + 1) FROM range(100000000)",
            "SELECT sum(CAST(value AS DECIMAL(15, 2)) + CAST(0.05 AS DECIMAL(15, 2))) FROM range(20000000)",
            "SELECT sum(CAST(value AS DECIMAL(15, 2)) * (1 - CAST(0.05 AS DECIMAL(15, 2))) * (1 + CAST(0.08 AS DECIMAL(15, 2)))) FROM range(20000000)",
        ];
        if let Ok(path) = std::env::var("LINEITEM") {
            // (TPC-H's q1 too, over a lineitem in Parquet: `LINEITEM=lineitem.parquet`)
            checked.register_parquet("lineitem", &path, Default::default()).await.unwrap(); // (the wrapping session shares its catalog)
            queries.push("SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice), sum(l_extendedprice * (1 - l_discount)), \
                sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)), avg(l_quantity), avg(l_extendedprice), avg(l_discount), count(*) FROM lineitem \
                WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus");
        }
        for sql in queries {
            let mut best = [f64::MAX; 2];
            for _ in 0..3 {
                for (i, ctx) in [&wrapping, &checked].into_iter().enumerate() {
                    let at = std::time::Instant::now();
                    rows(ctx, sql).await.unwrap();
                    best[i] = best[i].min(at.elapsed().as_secs_f64() * 1000.0);
                }
            }
            println!("{:>8.1} ms wrapping, {:>8.1} ms checked ({:+.1}%): {sql}", best[0], best[1], (best[1] / best[0] - 1.0) * 100.0);
        }
    }
}
