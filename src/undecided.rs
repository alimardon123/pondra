//! A part of an AND or an OR that fails on a row the others have settled doesn't fail the query: `WHERE d <> 0 AND 10 / d > 4`,
//! `s ~ '^[0-9]+$' AND s::int > 10`, `d = 0 OR 10 / d > 4`, and a CASE of conditions, which DataFusion's simplifier writes as
//! ANDs and ORs. Postgres works the parts out from the left and DuckDB each on the rows the one before leaves, so both answer.
//! DataFusion works each out on all of a batch's rows (but for a few it can do without), in the order its rules left them,
//! which isn't the written one: it said "Divide by zero" (12-22).
//!
//! `in_turn` finds each AND and OR with a part that may fail (`may_fail`), as `checked.rs` reads a plan's expressions. Each such
//! part of a condition's own AND is an `Undecided` in its place, so that a filter still works its conditions out one after
//! another (`in_turn.rs`); an OR's are one, and so are those of an AND inside another. It works its part out as before, and only where that fails, each of the AND's or OR's parts
//! on the rows the others leave undecided, whichever order they come in: a part that fails there too waits for the ones after
//! it. So a query that answered costs what it did. Where only the rows count that the condition is true on (a filter, a CASE's
//! WHEN), a NULL settles an AND as a false does.
use pondra_base::sorts::Sorts;
use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::compute::{and_kleene, or_kleene};
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::cast::as_boolean_array;
use datafusion::common::config::ConfigOptions;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, Operator};
use datafusion::physical_expr::create_physical_expr;
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr, Literal, NotExpr, TryCastExpr};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::split_conjunction;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use crate::balanced;
use crate::in_turn::trues;
use crate::optimize::{any_exec, any_value, execs_up, number, PhysicalLooks, Size};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

type Exprs = Vec<Arc<dyn PhysicalExpr>>;

/// The most parts of an AND that are each an `Undecided` of its own: each holds the others too, and more are one. (An AND inside
/// a part has one: with two at each level, `a::int > 1 OR (a::int = 1 AND (b::int > 2 OR (…)))` doubled with each column.)
const EACH: usize = 4;

/// `e`, over `schema`'s rows, with each AND and OR in it that has a part which may fail written so that its parts fail on no row
/// the others settle. `keeps`: only the rows it is true on count (the module's doc).
pub(crate) fn in_turn(e: Arc<dyn PhysicalExpr>, schema: &Schema, keeps: bool) -> Result<Transformed<Arc<dyn PhysicalExpr>>> { written(e, schema, keeps, EACH) }

fn written(e: Arc<dyn PhysicalExpr>, schema: &Schema, keeps: bool, each: usize) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    if !may_fail(&e, schema) {
        return Ok(Transformed::no(e)); // (most conditions)
    }
    let Some(op) = joins(&e) else {
        // (a CASE's children: each WHEN and its answer, and the ELSE)
        let whens = e.downcast_ref::<CaseExpr>().filter(|c| c.expr().is_none()).map_or(0, |c| 2 * c.when_then_expr().len());
        let mut at = 0;
        return e.map_children(|c| {
            at += 1;
            written(c, schema, at < whens && at % 2 == 1, 1)
        });
    };
    // (a volatile part is drawn once a row, so it stays as it is, and settles none for the others)
    let parts: Vec<(Arc<dyn PhysicalExpr>, bool, bool)> = parts(&e, op).into_iter().map(|p| {
        let (fails, drawn) = (may_fail(&p, schema), is_volatile(&p));
        Ok((written(p, schema, keeps, 1).data()?, fails && !drawn, drawn))
    }).collect::<Result<_>>()?;
    let failing = parts.iter().filter(|(_, fails, _)| *fails).count();
    if failing == 0 || parts.iter().filter(|(.., drawn)| !drawn).count() < 2 {
        return Ok(Transformed::yes(all(parts.into_iter().map(|(p, ..)| p).collect(), op)));
    }
    let settling = |but: Option<usize>| parts.iter().enumerate().filter(|(i, (_, fails, drawn))| !drawn && but.map_or(!fails, |but| *i != but)).map(|(_, (p, ..))| Arc::clone(p)).collect::<Exprs>();
    let undecided = |parts: Exprs, beside: Exprs| Arc::new(Undecided::new(op, parts, beside, keeps)) as Arc<dyn PhysicalExpr>;
    let told = match op == Operator::And && failing <= each {
        true => parts.iter().enumerate().map(|(i, (p, fails, _))| if *fails { undecided(vec![Arc::clone(p)], settling(Some(i))) } else { Arc::clone(p) }).collect(),
        false => {
            let failing = parts.iter().filter(|(_, fails, _)| *fails).map(|(p, ..)| Arc::clone(p)).collect();
            parts.iter().filter(|(_, fails, _)| !fails).map(|(p, ..)| Arc::clone(p)).chain([undecided(failing, settling(None))]).collect()
        }
    };
    Ok(Transformed::yes(all(told, op)))
}

/// Filters that came to be one as DataFusion pushed them down to each other: a query's, its view's, and the one that leaves a changed
/// table's old rows out (`old_rows.rs`). `checked.rs` wrote each while it stood alone, so a part that may fail knew none of the
/// others': `WHERE a::int = 5` failed on the text of a row that was deleted, or updated since. Written again as the one AND they are.
#[derive(Debug)]
pub(crate) struct Together;

/// The filter `p` whose conditions `Together` writes again: its AND, each part as it was. None where no part may fail, or each that may
/// knows of all the others.
fn joined(p: &Arc<dyn ExecutionPlan>) -> Option<(&FilterExec, Exprs)> {
    let f = p.downcast_ref::<FilterExec>()?;
    let all = split_conjunction(f.predicate());
    if all.len() < 2 {
        return None;
    }
    let schema = f.input().schema();
    let others = std::cell::LazyCell::new(|| all.iter().filter(|e| !is_volatile(e)).count() - 1);
    let told = |e: &Arc<dyn PhysicalExpr>| e.downcast_ref::<Undecided>().is_some_and(|u| u.op == Operator::And && u.beside.len() == *others);
    let alone = all.iter().any(|e| !told(e) && may_fail(e, &schema) && !is_volatile(e));
    alone.then(|| (f, all.into_iter().map(|e| Arc::clone(tried(e))).collect()))
}

impl PhysicalLooks for Together {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { any_exec(plan, &mut |p| joined(p).is_some()) }
}

impl PhysicalOptimizerRule for Together {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_up(plan, &mut |p| {
            let Some((f, parts)) = joined(&p) else { return Ok(Transformed::no(p)) };
            let told = in_turn(all(parts, Operator::And), &f.input().schema(), true)?.data;
            Ok(Transformed::yes(Arc::new(FilterExecBuilder::from(f).with_predicate(told).build()?) as Arc<dyn ExecutionPlan>))
        })
        .data()
    }

    fn name(&self) -> &str { "filters_together" }

    fn schema_check(&self) -> bool { true }
}

/// What a condition works out first, and nearly always alone: an `Undecided`'s parts, joined; any other itself. What reads a
/// condition for what it says reads this.
pub(crate) fn tried(e: &Arc<dyn PhysicalExpr>) -> &Arc<dyn PhysicalExpr> { e.downcast_ref::<Undecided>().map_or(e, |u| &u.whole) }

/// AND or OR, where `e` is one.
fn joins(e: &Arc<dyn PhysicalExpr>) -> Option<Operator> { e.downcast_ref::<BinaryExpr>().map(|b| *b.op()).filter(|op| matches!(op, Operator::And | Operator::Or)) }

/// What `op` joins in `e`, from the left.
fn parts(e: &Arc<dyn PhysicalExpr>, op: Operator) -> Exprs {
    let (mut parts, mut left) = (vec![], vec![e]); // (no recursion: a chain is as deep as it is long)
    while let Some(e) = left.pop() {
        match e.downcast_ref::<BinaryExpr>().filter(|b| *b.op() == op) {
            Some(b) => left.extend([b.right(), b.left()]),
            None => parts.push(Arc::clone(e)),
        }
    }
    parts
}

/// `parts` joined by `op`: a long chain by halves, or a walk of it would be as deep as it is long.
fn all(parts: Exprs, op: Operator) -> Arc<dyn PhysicalExpr> {
    let join = |l, r| Arc::new(BinaryExpr::new(l, op, r)) as Arc<dyn PhysicalExpr>;
    match parts.len() > balanced::LONG {
        true => balanced::balanced(&mut parts.into_iter(), &join),
        false => parts.into_iter().reduce(join).expect("a part"),
    }
}

/// Whether an expression gives a value for every row of `schema`, whatever is in it, so that it may be worked out for rows that the
/// query as written doesn't ask it of: an aggregate's FILTER, where `checked.rs` works it out as a condition (`a > 0 AND 100 / b > 2`
/// over (NULL, 0) is no error there), a CASE's branch, a join's rows before the join drops them.
pub(crate) fn safe(e: &Expr, schema: &DFSchema) -> bool { safe_by(e, schema, &|_| None) }

/// `safe`, where a column's values are no bigger than `most` says of its name.
fn safe_by(e: &Expr, schema: &DFSchema, most: &dyn Fn(&str) -> Option<f64>) -> bool {
    create_physical_expr(e, schema, &Default::default(), &Default::default()).is_ok_and(|p| !fails(&p, &Rows { schema: schema.as_arrow(), most }))
}

/// Whether `e`, an aggregate's argument, may be worked out before the query's joins, for rows they drop too (`adds`: and added up),
/// and fails on none: by its types (`safe`), or by what `counts`, those rows' own, say of its columns, and then whether it rests on
/// them (true). None where it may fail. TPC-DS q99's `ship_date - sold_date` are BIGINTs, whose difference may pass 64 bits; but
/// their table's lie between 2,450,815 and 2,453,005. Counts are near the truth, not the truth (a row in the log isn't in them): so
/// only a first try goes by them (`frugal::rest`).
pub(crate) fn safe_early<'a>(e: &Expr, schema: &DFSchema, counts: &dyn Fn() -> Option<&'a Size>, adds: bool) -> Option<bool> {
    let safe = safe(e, schema);
    if safe && (!adds || sums(e, schema)) {
        return Some(false);
    }
    let most = |name: &str| counts()?.bound(name).map(|(least, greatest)| 2.0 * least.abs().max(greatest.abs()) + 1.0); // (as much again for rows to come)
    (crate::frugal::runs_again() && (safe || safe_by(e, schema, &most))).then_some(true)
}

/// Whether no sum of 2^32 values of `e`, or of fewer, is past its type, by the types alone. A whole number's is kept in 128 bits
/// (`checked::in_two`).
fn sums(e: &Expr, schema: &DFSchema) -> bool {
    let sum = datafusion::functions_aggregate::expr_fn::sum(e.clone()).get_type(schema);
    let e = create_physical_expr(e, schema, &Default::default(), &Default::default()).ok();
    let size = e.and_then(|e| size(&e, &Rows { schema: schema.as_arrow(), most: &|_| None }, 32));
    match sum {
        Ok(t @ DataType::Decimal128(..)) => size.zip(room(&t)).is_some_and(|(size, room)| size * 2f64.powi(32) <= room),
        t => t.is_ok(),
    }
}

/// The rows an expression is asked of: their types, and how big each column's values are at the most, their signs aside, where more is
/// known of that than its type says.
struct Rows<'a> {
    schema: &'a Schema,
    most: &'a dyn Fn(&str) -> Option<f64>,
}

/// Whether `e` may fail on some row: whatever isn't known here to answer on every one (a division, a cast that not every value
/// fits, a function). A subquery's value is there before any row is read, and a scan skips files by it where it stands alone.
pub(crate) fn may_fail(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool { fails(e, &Rows { schema, most: &|_| None }) }

fn fails(e: &Arc<dyn PhysicalExpr>, rows: &Rows) -> bool {
    use Operator::*;
    let itself = |e: &Arc<dyn PhysicalExpr>| match e.downcast_ref::<BinaryExpr>() {
        Some(b) => match b.op() {
            Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom | And | Or => false,
            Divide | Modulo => !divides(b.right()),
            Plus | Minus | Multiply => !fits(e, rows),
            _ => true,
        },
        None => match e.downcast_ref::<CastExpr>() {
            Some(c) => !c.expr().data_type(rows.schema).is_ok_and(|from| answers(&from, c.cast_type())),
            None if crate::divide::sides(e).is_some() => !fits(e, rows),
            None => !(e.is::<Column>() || e.is::<Literal>() || e.is::<IsNullExpr>() || e.is::<IsNotNullExpr>() || e.is::<ScalarSubqueryExpr>() || crate::one_row::or_null_of(e) || crate::optimize::stands(e) || e.is::<NotExpr>() || e.is::<InListExpr>() || e.is::<LikeExpr>() || e.is::<CaseExpr>() || e.is::<TryCastExpr>()),
        },
    };
    any_value(e, &mut |e| itself(e))
}

/// Whether a sum, a difference, a product or a DECIMAL's quotient has room in its type whatever its columns hold: `price * (1 - discount)`
/// has, a sum of two BIGINTs hasn't.
fn fits(e: &Arc<dyn PhysicalExpr>, rows: &Rows) -> bool {
    let room = e.data_type(rows.schema).ok().and_then(|t| room(&t));
    size(e, rows, 32).zip(room).is_some_and(|(size, room)| size < room * 0.999) // (a double is only near)
}

/// What the values of a type of signed whole numbers or DECIMALs are all smaller than, their signs aside.
fn room(t: &DataType) -> Option<f64> {
    use DataType::*;
    match t {
        Int8 | Int16 | Int32 | Int64 => Some(2f64.powi(t.primitive_width()? as i32 * 8 - 1)),
        Decimal128(digits, places) => Some(10f64.powi(i32::from(*digits) - i32::from(*places))),
        _ => None,
    }
}

/// How big a whole number or a DECIMAL of `e` may be, its sign aside, by what is known of its columns and its constants; None where that isn't
/// known, or it is a sum of more than `deep` steps.
fn size(e: &Arc<dyn PhysicalExpr>, rows: &Rows, deep: usize) -> Option<f64> {
    let deep = deep.checked_sub(1)?;
    let (of, constant) = (|e| size(e, rows, deep), |e: &Arc<dyn PhysicalExpr>| number(e.downcast_ref::<Literal>()?.value()).map(f64::abs));
    let most = room(&e.data_type(rows.schema).ok()?)?;
    if let Some(b) = e.downcast_ref::<BinaryExpr>() {
        return match b.op() {
            Operator::Plus | Operator::Minus => Some(of(b.left())? + of(b.right())?),
            Operator::Multiply => Some(of(b.left())? * of(b.right())?),
            _ => Some(most),
        };
    }
    if let Some((a, b)) = crate::divide::sides(e) {
        return Some(of(a)? / constant(b).filter(|b| *b > 0.0)?);
    }
    if let Some(c) = e.downcast_ref::<CaseExpr>() {
        return c.when_then_expr().iter().map(|(_, then)| then).chain(c.else_expr()).try_fold(0.0, |most: f64, e| Some(most.max(of(e)?)));
    }
    if let Some(c) = e.downcast_ref::<Column>() {
        return Some((rows.most)(c.name()).map_or(most, |known| known.min(most)));
    }
    match e.downcast_ref::<CastExpr>() {
        Some(c) if crate::casts::widens(&c.expr().data_type(rows.schema).ok()?, c.cast_type()) => of(c.expr()),
        _ => Some(constant(e).unwrap_or(most)),
    }
}

/// Whether any whole number is divided by `e`: a constant that is neither 0 nor -1 (the least number has no negation).
fn divides(e: &Arc<dyn PhysicalExpr>) -> bool {
    e.downcast_ref::<Literal>().is_some_and(|l| l.value().data_type().is_integer() && l.value().cast_to(&DataType::Int64).is_ok_and(|v| !matches!(v, ScalarValue::Int64(None | Some(0 | -1)))))
}

/// Whether a cast from `from` to `to` answers on every value there is: one that `widens`, and others that lose a part of it. A
/// condition over one stays as it is, which a scan's files and rows are skipped by (`ts::date = DATE '2024-01-01'`).
fn answers(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    crate::casts::widens(from, to)
        || match (from, to) {
            (Date32, Timestamp(..)) | (Timestamp(..), Date32 | Date64 | Time32(_) | Time64(_)) => true,
            (Timestamp(a, _), Timestamp(b, _)) => b <= a,
            (from, Float32 | Float64) => from.is_numeric(),
            (from, Utf8 | LargeUtf8 | Utf8View) => from.is_primitive() || from == &Boolean,
            _ => false,
        }
}

/// A part of an AND or an OR that may fail, or all of those (the module's doc). The others (`beside`) settle rows for it.
#[derive(Debug)]
struct Undecided {
    op: Operator,
    parts: Exprs,
    beside: Exprs,
    keeps: bool,
    whole: Arc<dyn PhysicalExpr>, // (`parts`, joined: what is tried first)
    turns: Exprs,                 // (all of them as they're tried one by one: those with an `Undecided` inside last, which cost the most)
    failed: AtomicBool,           // (a batch's rows had one fail, so the next batch's aren't tried together)
}

impl Undecided {
    fn new(op: Operator, parts: Exprs, beside: Exprs, keeps: bool) -> Undecided {
        let whole = all(parts.clone(), op);
        let mut turns: Exprs = beside.iter().chain(&parts).cloned().collect();
        turns.order_by_key(|p| any_value(p, &mut |e| e.is::<Undecided>()));
        Undecided { op, parts, beside, keeps, whole, turns, failed: AtomicBool::new(false) }
    }

    /// Each part on the rows that no other settles, and what the rows settled by `beside` have too: `op`'s own of both.
    fn one_by_one(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let settles = self.op == Operator::Or; // (a true settles an OR, a false an AND)
        let rows = batch.num_rows();
        let mut answer = BooleanArray::from(vec![!settles; rows]);
        // (each with the rows that were open when it failed: it's tried again once the others have settled one of them)
        let mut left: Vec<(&Arc<dyn PhysicalExpr>, usize)> = self.turns.iter().map(|p| (p, usize::MAX)).collect();
        let mut refused = None;
        while !left.is_empty() {
            let (mut later, mut tried) = (vec![], false);
            for (part, failed) in left {
                let open: BooleanArray = answer.iter().map(|a| Some(a != Some(settles))).collect();
                let rows_open = open.true_count();
                if rows_open == 0 {
                    return Ok(ColumnarValue::Array(Arc::new(answer)));
                }
                if rows_open == failed {
                    later.push((part, failed));
                    continue;
                }
                tried = true;
                let said = part.evaluate_selection(batch, &open).and_then(|v| match self.keeps {
                    true => Ok(BooleanArray::new(trues(v, rows)?, None)),
                    false => Ok(as_boolean_array(&v.into_array(rows)?)?.clone()),
                });
                match said {
                    Ok(said) => answer = if settles { or_kleene(&answer, &said)? } else { and_kleene(&answer, &said)? },
                    Err(e) => {
                        refused.get_or_insert(e);
                        later.push((part, rows_open));
                    }
                }
            }
            match refused.take() {
                Some(e) if !tried => return Err(e),
                e => refused = e,
            }
            left = later;
        }
        Ok(ColumnarValue::Array(Arc::new(answer)))
    }
}

impl PartialEq for Undecided {
    fn eq(&self, other: &Self) -> bool { (self.op, self.keeps) == (other.op, other.keeps) && self.parts == other.parts && self.beside == other.beside }
}
impl Eq for Undecided {}
impl std::hash::Hash for Undecided {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) { (self.op, self.keeps, &self.parts, &self.beside).hash(state) }
}

impl std::fmt::Display for Undecided {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.op == Operator::Or && self.parts.len() > 1 {
            true => write!(f, "({})", self.whole),
            false => write!(f, "{}", self.whole),
        }
    }
}

impl PhysicalExpr for Undecided {
    fn data_type(&self, schema: &Schema) -> Result<DataType> { self.whole.data_type(schema) }
    fn nullable(&self, schema: &Schema) -> Result<bool> { self.whole.nullable(schema) }
    fn return_field(&self, schema: &Schema) -> Result<FieldRef> { self.whole.return_field(schema) }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        if !self.failed.load(Ordering::Relaxed) {
            match self.whole.evaluate(batch) {
                Err(_) if batch.num_rows() > 0 => self.failed.store(true, Ordering::Relaxed),
                answer => return answer,
            }
        }
        self.one_by_one(batch)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> { self.parts.iter().chain(&self.beside).collect() }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        let beside = children.split_off(self.parts.len());
        Ok(Arc::new(Undecided::new(self.op, children, beside, self.keeps)))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.whole.fmt_sql(f) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, TimeUnit};
    use datafusion::logical_expr::physical_planning_context::{ScalarSubqueryResults, SubqueryIndex};
    use datafusion::physical_expr::expressions::{cast, col, lit};

    fn op(l: Arc<dyn PhysicalExpr>, op: Operator, r: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> { Arc::new(BinaryExpr::new(l, op, r)) }

    /// `d` is 2, 0, 1, 0 and NULL, `s` a number's text where `d` isn't 0.
    fn rows() -> RecordBatch {
        let d: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), Some(0), Some(1), Some(0), None]));
        let s: ArrayRef = Arc::new(StringArray::from(vec![Some("12"), Some("no"), Some("7"), Some(""), None]));
        RecordBatch::try_from_iter_with_nullable([("d", d, true), ("s", s, true)]).unwrap()
    }

    fn said(e: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> Result<Vec<Option<bool>>> {
        Ok(e.evaluate(batch)?.into_array(batch.num_rows())?.as_boolean().iter().collect())
    }

    /// A filter that two became one in, one part of which may fail: it is asked of the rows the other leaves, and is then left as it is.
    #[test]
    fn filters_that_came_together_are_one_and() -> Result<()> {
        let schema = rows().schema();
        let number = || cast(col("s", &schema).unwrap(), &schema, DataType::Int64).unwrap();
        let (fails, keeps) = (op(number(), Operator::Gt, lit(10_i64)), op(col("d", &schema)?, Operator::Gt, lit(0_i64)));
        let kept = |plan: &Arc<dyn ExecutionPlan>| said(plan.downcast_ref::<FilterExec>().unwrap().predicate(), &rows());
        let filter = |e| Ok::<_, datafusion::error::DataFusionError>(Arc::new(FilterExec::try_new(e, Arc::new(datafusion::physical_plan::empty::EmptyExec::new(schema.clone())))?) as Arc<dyn ExecutionPlan>);
        let (alone, together) = (filter(Arc::clone(&fails))?, filter(op(fails, Operator::And, keeps))?);
        assert!(kept(&together).is_err(), "'no' is no number, though its row isn't kept");
        let told = Together.optimize(Arc::clone(&together), &ConfigOptions::new())?;
        assert_eq!(kept(&told)?.iter().map(|k| *k == Some(true)).collect::<Vec<_>>(), [true, false, false, false, false]);
        assert!(joined(&together).is_some() && joined(&told).is_none() && joined(&alone).is_none());
        Ok(())
    }

    /// `x > (SELECT max(y) FROM t)` beside a part that may fail stays as it is: a scan skips files by it. Nor does one fail that a
    /// function says may be NULL (`one_row`).
    #[test]
    fn a_subquerys_value_doesnt_fail() -> Result<()> {
        let schema = rows().schema();
        let value = Arc::new(ScalarSubqueryExpr::new(DataType::Int64, true, SubqueryIndex::new(0), ScalarSubqueryResults::new(1))) as Arc<dyn PhysicalExpr>;
        let null = datafusion::physical_expr::ScalarFunctionExpr::try_new(crate::one_row::or_null(), vec![Arc::clone(&value)], &schema, Default::default())?;
        assert!(!may_fail(&op(col("d", &schema)?, Operator::Eq, Arc::new(null)), &schema));
        let more = op(col("d", &schema)?, Operator::Gt, value);
        assert!(!may_fail(&more, &schema));
        let number = op(cast(col("s", &schema)?, &schema, DataType::Int64)?, Operator::Gt, lit(10_i64));
        let told = in_turn(op(number, Operator::And, Arc::clone(&more)), &schema, true)?;
        assert!(told.transformed && parts(&told.data, Operator::And).iter().any(|p| p == &more));
        Ok(())
    }

    /// A DECIMAL's sum, product or quotient by a number has room for every value, but for one whose digits were cut to 38 and one by 0; so
    /// has one of numbers cast to a wider type.
    #[test]
    fn a_decimals_sum_doesnt_fail() -> Result<()> {
        use datafusion::arrow::datatypes::Field;
        let schema = Schema::new(vec![Field::new("d", DataType::Decimal128(7, 2), true), Field::new("n", DataType::Int64, true), Field::new("long", DataType::Decimal128(15, 2), true), Field::new("few", DataType::Int32, true)]);
        let (d, n) = (|| col("d", &schema).unwrap(), || col("n", &schema).unwrap());
        let (long, few) = (|| col("long", &schema).unwrap(), || col("few", &schema).unwrap());
        let wide = || cast(few(), &schema, DataType::Int64).unwrap();
        let over = |a, b| Arc::new(datafusion::physical_expr::ScalarFunctionExpr::try_new(Arc::clone(&crate::divide::DIVIDE), vec![a, b], &schema, Default::default()).unwrap()) as Arc<dyn PhysicalExpr>;
        let number = |v: i128| lit(ScalarValue::Decimal128(Some(v), 20, 0));
        let sum = || op(op(d(), Operator::Minus, d()), Operator::Plus, op(d(), Operator::Multiply, d()));
        let product = || op(sum(), Operator::Multiply, op(sum(), Operator::Multiply, sum()));
        for (e, fails) in [
            (sum(), false),
            (op(long(), Operator::Multiply, op(number(1), Operator::Minus, long())), false),
            (op(long(), Operator::Multiply, op(long(), Operator::Multiply, long())), true),
            (over(sum(), number(2)), false),
            (over(sum(), number(0)), true),
            (over(sum(), d()), true),
            (product(), true),
            (op(n(), Operator::Plus, n()), true),
            (op(few(), Operator::Plus, few()), true),
            (op(wide(), Operator::Multiply, wide()), false),
            (op(wide(), Operator::Plus, op(wide(), Operator::Multiply, wide())), false),
            (op(n(), Operator::Plus, lit(1_i64)), true),
            (op(wide(), Operator::Plus, lit(i64::MAX)), true),
        ] {
            assert_eq!(may_fail(&e, &schema), fails, "{e}");
        }
        Ok(())
    }

    /// Each part on the rows the others leave, whichever is written first; a row that none settles still fails; and a batch
    /// after one that failed answers too.
    #[test]
    fn a_part_that_fails_is_worked_out_on_the_rows_the_others_leave() {
        let rows = rows();
        let schema = rows.schema();
        let d = || col("d", &schema).unwrap();
        let number = || cast(col("s", &schema).unwrap(), &schema, DataType::Int64).unwrap();
        let over = || op(op(lit(10_i64), Operator::Divide, d()), Operator::Gt, lit(6_i64)); // (10 / d > 6)
        let big = || op(number(), Operator::Gt, lit(10_i64)); // (s::int > 10)
        let none = || op(d(), Operator::NotEq, lit(0_i64));
        let zero = || op(d(), Operator::Eq, lit(0_i64));
        let (yes, no) = (Some(true), Some(false));
        for (e, wanted) in [
            (op(none(), Operator::And, over()), vec![no, no, yes, no, None]),
            (op(over(), Operator::And, none()), vec![no, no, yes, no, None]),
            (op(zero(), Operator::Or, over()), vec![no, yes, yes, yes, None]),
            (op(over(), Operator::Or, op(big(), Operator::Or, zero())), vec![yes, yes, yes, yes, None]),
            (op(op(big(), Operator::And, over()), Operator::And, none()), vec![no, no, no, no, None]),
            // (an OR in an AND, and an AND in an OR)
            (op(none(), Operator::And, op(big(), Operator::Or, over())), vec![yes, no, yes, no, None]),
            (op(zero(), Operator::Or, op(none(), Operator::And, big())), vec![yes, yes, no, yes, None]),
        ] {
            assert!(said(&e, &rows).is_err(), "{e} is refused as DataFusion works it out");
            let ours = in_turn(Arc::clone(&e), &schema, false).unwrap();
            assert!(ours.transformed, "{e}");
            for time in ["first", "second"] {
                assert_eq!(said(&ours.data, &rows).unwrap(), wanted, "{e}, a {time} batch");
            }
            assert_eq!(said(&ours.data, &rows.slice(0, 0)).unwrap(), vec![], "{e}, no rows");
        }
        let alone = in_turn(op(op(d(), Operator::GtEq, lit(0_i64)), Operator::And, over()), &schema, false).unwrap().data;
        assert!(said(&alone, &rows).unwrap_err().to_string().contains("ivide by zero"));
    }

    /// A NULL leaves the other part's failure to be told, but where only the rows count that the condition is true on: a filter's,
    /// and a CASE's in any expression.
    #[test]
    fn a_null_settles_what_only_true_keeps() {
        let ints = |v: [Option<i64>; 3]| Arc::new(Int64Array::from(v.to_vec())) as ArrayRef;
        let rows = RecordBatch::try_from_iter_with_nullable([("d", ints([Some(0), Some(2), Some(0)]), true), ("n", ints([None, Some(1), Some(7)]), true)]).unwrap();
        let schema = rows.schema();
        let c = |n: &str| col(n, &schema).unwrap();
        let both = op(op(c("n"), Operator::Eq, lit(1_i64)), Operator::And, op(op(lit(10_i64), Operator::Divide, c("d")), Operator::Gt, lit(4_i64)));
        assert!(said(&in_turn(Arc::clone(&both), &schema, false).unwrap().data, &rows).is_err());
        let kept = said(&in_turn(Arc::clone(&both), &schema, true).unwrap().data, &rows).unwrap();
        assert_eq!(kept.into_iter().map(|b| b == Some(true)).collect::<Vec<_>>(), [false, true, false]);
        let case: Arc<dyn PhysicalExpr> = Arc::new(CaseExpr::try_new(None, vec![(both, lit(true))], Some(lit(false))).unwrap());
        assert_eq!(said(&in_turn(case, &schema, false).unwrap().data, &rows).unwrap(), [Some(false), Some(true), Some(false)]);
    }

    /// A chain of hundreds of parts answers too, and one of ten thousand, as a program writes.
    #[test]
    fn a_long_chain_answers() {
        let rows = rows();
        let schema = rows.schema();
        let d = || col("d", &schema).unwrap();
        let over = |i: i64| op(op(lit(i), Operator::Divide, d()), Operator::GtEq, lit(0_i64));
        for n in [300, 10_000] {
            let e = all(std::iter::once(op(d(), Operator::NotEq, lit(0_i64))).chain((0..n).map(over)).collect(), Operator::And);
            let ours = in_turn(e, &schema, false).unwrap().data;
            assert_eq!(said(&ours, &rows).unwrap(), vec![Some(true), Some(false), Some(true), Some(false), None]);
        }
        let any = all(std::iter::once(op(d(), Operator::Eq, lit(0_i64))).chain((0..10_000).map(|i| op(over(i), Operator::Eq, lit(false)))).collect(), Operator::Or);
        assert_eq!(said(&in_turn(any, &schema, false).unwrap().data, &rows).unwrap(), vec![Some(false), Some(true), Some(false), Some(true), None]);
    }

    /// A page's filter over columns that are cast, each inside the one before (`a > 1 OR (a = 1 AND (b > 2 OR (…)))`): each level
    /// adds a few parts, and isn't worked out twice as often as the one around it.
    #[test]
    fn a_part_in_a_part_adds_to_it() {
        let rows = rows();
        let schema = rows.schema();
        let over = |of: Operator, n: i64| op(op(lit(10_i64), Operator::Divide, col("d", &schema).unwrap()), of, lit(n)); // (10 / d > n)
        let nest = |levels: i64| (0..levels).fold(over(Operator::Gt, 6), |inner, i| op(over(Operator::Gt, 100 + i), Operator::Or, op(over(Operator::Lt, 100 + i), Operator::And, inner)));
        let parts = |e: &Arc<dyn PhysicalExpr>| {
            let mut parts = 0;
            e.apply(|_| {
                parts += 1;
                Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
            })
            .unwrap();
            parts
        };
        let ours = |levels: i64| in_turn(nest(levels), &schema, false).unwrap().data;
        assert!(parts(&ours(8)) < 3 * parts(&ours(4)), "{} and {}", parts(&ours(4)), parts(&ours(8)));
        let deep = in_turn(op(nest(40), Operator::And, op(col("d", &schema).unwrap(), Operator::NotEq, lit(0_i64))), &schema, false).unwrap().data;
        assert_eq!(said(&deep, &rows).unwrap(), vec![Some(false), Some(false), Some(true), Some(false), None]);
        for _ in ["first", "second"] {
            assert!(said(&ours(40), &rows).unwrap_err().to_string().contains("ivide by zero"));
        }
    }

    /// What answers on every row is left as the optimizer wrote it: a scan skips files by it.
    #[test]
    fn a_condition_that_cannot_fail_stays_as_it_is() {
        let us = DataType::Timestamp(TimeUnit::Microsecond, None);
        let schema = Schema::new(vec![Field::new("d", DataType::Int64, true), Field::new("ts", us, true)]);
        let c = |n: &str| col(n, &schema).unwrap();
        let day = op(cast(c("ts"), &schema, DataType::Date32).unwrap(), Operator::Eq, lit(datafusion::common::ScalarValue::Date32(Some(19_723))));
        let text = op(cast(c("d"), &schema, DataType::Utf8).unwrap(), Operator::NotEq, lit("7"));
        let float = op(cast(c("d"), &schema, DataType::Float64).unwrap(), Operator::Gt, lit(1.5_f64));
        let e = all(vec![day, text, float, op(c("d"), Operator::Lt, lit(5_i64))], Operator::And);
        assert!(!in_turn(e, &schema, false).unwrap().transformed);
        for (from, to) in [(DataType::Int64, DataType::Int32), (DataType::Utf8, DataType::Date32), (DataType::Binary, DataType::Utf8), (DataType::Timestamp(TimeUnit::Second, None), DataType::Timestamp(TimeUnit::Nanosecond, None))] {
            assert!(!answers(&from, &to), "{from} to {to}");
        }
    }
}
