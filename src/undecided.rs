//! A part of an AND or an OR that fails on a row the others have settled doesn't fail the query: `WHERE d <> 0 AND 10 / d > 4`,
//! `s ~ '^[0-9]+$' AND s::int > 10`, `d = 0 OR 10 / d > 4`, and a CASE of conditions, which DataFusion's simplifier writes as
//! ANDs and ORs. Postgres works the parts out from the left and DuckDB each on the rows the one before leaves, so both answer.
//! DataFusion works each out on all of a batch's rows (but for a few it can do without), in the order its rules left them,
//! which isn't the written one: it said "Divide by zero" (12-22).
//!
//! `in_turn` finds each AND and OR with a part that may fail (`may_fail`), as `checked.rs` reads a plan's expressions. The parts
//! that can't stand first, as they were, where the rules after it read them; the rest are one `Undecided`. That works them out
//! as before, and only where that fails, each on the rows the others leave undecided, whichever order they come in: a part
//! that fails there too waits for the ones after it. So a query that answered costs what it did.
use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::compute::{and_kleene, or_kleene};
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::cast::as_boolean_array;
use datafusion::common::Result;
use datafusion::logical_expr::{ColumnarValue, Operator};
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr, Literal, NotExpr, TryCastExpr};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_plan::PhysicalExpr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

type Exprs = Vec<Arc<dyn PhysicalExpr>>;

/// `e`, over `schema`'s rows, with each AND and OR in it that has a part which may fail written so that its parts fail on no row
/// the others settle.
pub(crate) fn in_turn(e: Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    if !may_fail(&e, schema) {
        return Ok(Transformed::no(e)); // (most conditions)
    }
    e.transform_down(|x| {
        let Some(op) = joins(&x) else { return Ok(Transformed::no(x)) };
        let parts = parts(&x, op);
        if !parts.iter().any(|p| may_fail(p, schema)) || is_volatile(&x) {
            return Ok(Transformed::new(x, false, TreeNodeRecursion::Jump));
        }
        let (fail, plain): (Exprs, Exprs) = parts.into_iter().partition(|p| may_fail(p, schema));
        let fail = fail.into_iter().map(|p| in_turn(p, schema).data()).collect::<Result<Exprs>>()?;
        let undecided: Arc<dyn PhysicalExpr> = Arc::new(Undecided::new(op, fail, plain.clone()));
        Ok(Transformed::new(all(plain.into_iter().chain([undecided]), op), true, TreeNodeRecursion::Jump))
    })
}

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

fn all(parts: impl IntoIterator<Item = Arc<dyn PhysicalExpr>>, op: Operator) -> Arc<dyn PhysicalExpr> {
    parts.into_iter().reduce(|l, r| Arc::new(BinaryExpr::new(l, op, r))).expect("a part")
}

/// Whether `e` may fail on some row: whatever isn't known here to answer on every one (a division, a cast that not every value
/// fits, a function).
fn may_fail(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    use Operator::*;
    let itself = |e: &Arc<dyn PhysicalExpr>| match e.downcast_ref::<BinaryExpr>() {
        Some(b) => !matches!(b.op(), Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom | And | Or),
        None => match e.downcast_ref::<CastExpr>() {
            Some(c) => !c.expr().data_type(schema).is_ok_and(|from| answers(&from, c.cast_type())),
            None => !(e.is::<Column>() || e.is::<Literal>() || e.is::<IsNullExpr>() || e.is::<IsNotNullExpr>() || e.is::<NotExpr>() || e.is::<InListExpr>() || e.is::<LikeExpr>() || e.is::<CaseExpr>() || e.is::<TryCastExpr>()),
        },
    };
    e.exists(|e| Ok(itself(e))).unwrap_or(true)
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

/// The parts of an AND or an OR that may fail (the module's doc). The others (`beside`) stand before it, and settle rows for it.
#[derive(Debug)]
struct Undecided {
    op: Operator,
    parts: Exprs,
    beside: Exprs,
    whole: Arc<dyn PhysicalExpr>, // (`parts`, joined: what is tried first)
    failed: AtomicBool,           // (a batch's rows had one fail, so the next batch's aren't tried together)
}

impl Undecided {
    fn new(op: Operator, parts: Exprs, beside: Exprs) -> Undecided {
        let whole = all(parts.iter().cloned(), op);
        Undecided { op, parts, beside, whole, failed: AtomicBool::new(false) }
    }

    /// Each part on the rows that no other settles, and what the rows settled by `beside` have too: `op`'s own of both.
    fn one_by_one(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let settles = self.op == Operator::Or; // (a true settles an OR, a false an AND)
        let mut answer = BooleanArray::from(vec![!settles; batch.num_rows()]);
        let mut left: Vec<&Arc<dyn PhysicalExpr>> = self.beside.iter().chain(&self.parts).collect();
        while !left.is_empty() {
            let (mut later, mut refused) = (vec![], None);
            for part in &left {
                let open: BooleanArray = answer.iter().map(|a| Some(a != Some(settles))).collect();
                if open.true_count() == 0 {
                    return Ok(ColumnarValue::Array(Arc::new(answer)));
                }
                match part.evaluate_selection(batch, &open).and_then(|v| v.into_array(batch.num_rows())) {
                    Ok(said) if settles => answer = or_kleene(&answer, as_boolean_array(&said)?)?,
                    Ok(said) => answer = and_kleene(&answer, as_boolean_array(&said)?)?,
                    Err(e) => {
                        refused.get_or_insert(e);
                        later.push(*part);
                    }
                }
            }
            match refused {
                Some(e) if later.len() == left.len() => return Err(e), // (no part settled a row more)
                _ => left = later,
            }
        }
        Ok(ColumnarValue::Array(Arc::new(answer)))
    }
}

impl PartialEq for Undecided {
    fn eq(&self, other: &Self) -> bool { self.op == other.op && self.parts == other.parts && self.beside == other.beside }
}
impl Eq for Undecided {}
impl std::hash::Hash for Undecided {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) { (self.op, &self.parts, &self.beside).hash(state) }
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
        Ok(Arc::new(Undecided::new(self.op, children, beside)))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.whole.fmt_sql(f) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, TimeUnit};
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
            let ours = in_turn(Arc::clone(&e), &schema).unwrap();
            assert!(ours.transformed, "{e}");
            for time in ["first", "second"] {
                assert_eq!(said(&ours.data, &rows).unwrap(), wanted, "{e}, a {time} batch");
            }
            assert_eq!(said(&ours.data, &rows.slice(0, 0)).unwrap(), vec![], "{e}, no rows");
        }
        let alone = in_turn(op(op(d(), Operator::GtEq, lit(0_i64)), Operator::And, over()), &schema).unwrap().data;
        assert!(said(&alone, &rows).unwrap_err().to_string().contains("ivide by zero"));
    }

    /// A chain of hundreds of parts answers too.
    #[test]
    fn a_long_chain_answers() {
        let rows = rows();
        let schema = rows.schema();
        let d = || col("d", &schema).unwrap();
        let parts = (0..300_i64).map(|i| op(op(lit(i), Operator::Divide, d()), Operator::GtEq, lit(0_i64)));
        let e = all(std::iter::once(op(d(), Operator::NotEq, lit(0_i64))).chain(parts), Operator::And);
        let ours = in_turn(e, &schema).unwrap().data;
        assert_eq!(said(&ours, &rows).unwrap(), vec![Some(true), Some(false), Some(true), Some(false), None]);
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
        let e = all([day, text, float, op(c("d"), Operator::Lt, lit(5_i64))], Operator::And);
        assert!(!in_turn(e, &schema).unwrap().transformed);
        for (from, to) in [(DataType::Int64, DataType::Int32), (DataType::Utf8, DataType::Date32), (DataType::Binary, DataType::Utf8), (DataType::Timestamp(TimeUnit::Second, None), DataType::Timestamp(TimeUnit::Nanosecond, None))] {
            assert!(!answers(&from, &to), "{from} to {to}");
        }
    }
}
