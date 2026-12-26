//! What a query works out of one DATE or whole-number column alone (`strftime(day, '%Y-%m')`, `day::text`, `coalesce(k, 0)`,
//! `CASE status WHEN 1 THEN …`) is worked out once for each value the rows hold, not once for each row, where they hold few.
//! Such a column's values lie close: three years of days are 1,096 values under any number of rows. So the answers stand in a
//! table from the least value to the greatest, with a NULL's after them, and a row's is looked up.
//!
//! It costs no query anything to speak of: the values worked out for tables are at most one for each `PAID` rows met, and one for
//! two rows that were looked up, never more than `MOST` in a table, and none for what takes less than a look-up does (`+`, `abs`),
//! which the first batches' clock tells; and a column whose values lie far apart is asked ever more seldom (`MISSED`). A value that no row has may be refused (`10 / (k - 5)` at 5): then each row's is worked out, as before.
use crate::checked::{Fast, Negated};
use datafusion::arrow::array::{Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, UInt32Array};
use datafusion::arrow::compute::{max, min, take};
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, FieldRef, Int16Type, Int32Type, Int64Type, Int8Type, Schema, UInt16Type, UInt32Type, UInt8Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::Result;
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::sort_properties::ExprProperties;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr, Literal, NotExpr, TryCastExpr};
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_plan::PhysicalExpr;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

/// The most values a table holds: past this a look-up leaves the processor's own caches.
const MOST: i64 = 1 << 16;
/// The rows met that pay for a value's place in a table, where no row was looked up yet.
const PAID: usize = 32;
/// A batch of fewer rows is worked out row by row.
const FEW: usize = 512;
/// The batches not looked up, one after another, that are all asked: after them the sixteenth, the thirty-second, and so on. (Some
/// at once, since each core has its own.)
const MISSED: u32 = 8;
/// The batches looked up whose quickest says whether it is worth it (one may have waited for the processor).
const JUDGED: u32 = 4;

/// `e` with each part of it that is worked out of one such column, and takes more than a look-up, as a `PerValue`. A condition's
/// parts are looked at one by one: what reads a plan's conditions finds them as they were.
pub(crate) fn once(e: Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    let condition = e.is::<NotExpr>() || e.is::<IsNullExpr>() || e.is::<IsNotNullExpr>() || e.is::<InListExpr>();
    let condition = condition || e.downcast_ref::<BinaryExpr>().is_some_and(|b| b.op().supports_propagation() || b.op().is_logic_operator());
    if !condition && slow(&e, schema) {
        if let Some(over) = PerValue::of(&e).filter(|p| schema.fields().get(p.column).is_some_and(|f| counted(f.data_type()))) {
            return Ok(Transformed::yes(Arc::new(over)));
        }
    }
    if e.children().is_empty() || e.is::<PerValue>() {
        return Ok(Transformed::no(e));
    }
    let mut any = false;
    let parts = e.children().into_iter().map(|c| once(Arc::clone(c), schema).map(|t| (any |= t.transformed, t.data).1)).collect::<Result<Vec<_>>>()?;
    Ok(if any { Transformed::yes(e.with_new_children(parts)?) } else { Transformed::no(e) })
}

/// Whether `e` calls a function, reads or writes a text, or has a CASE: only those may take longer than a look-up.
fn slow(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    let text = |e: &Arc<dyn PhysicalExpr>| e.data_type(schema).is_ok_and(|t| t.is_string());
    crate::optimize::any_value(e, &mut |x| {
        x.is::<ScalarFunctionExpr>() || x.is::<CaseExpr>() || x.is::<LikeExpr>() || (x.is::<CastExpr>() || x.is::<TryCastExpr>()) && (text(x) || x.children().iter().any(|c| text(c)))
    })
}

/// `e`, worked out of one column, once for each of its values where they are few (this file's words).
#[derive(Debug)]
struct PerValue {
    e: Arc<dyn PhysicalExpr>,
    /// The column, and `e` over that column alone.
    column: usize,
    over: Arc<dyn PhysicalExpr>,
    /// No table: a look-up takes longer than working a row out, or a value no row has is refused.
    off: AtomicBool,
    met: Mutex<Met>,
}

/// What the batches so far said.
#[derive(Debug, Default)]
struct Met {
    /// The rows met, those looked up, and the values worked out for a table.
    rows: usize,
    found: usize,
    made: usize,
    /// The batches since the last that was looked up.
    missed: u32,
    /// The nanoseconds a row took worked out row by row; None before the first batch.
    each: Option<f64>,
    /// How many batches were looked up, and the least nanoseconds a row took of it.
    looks: u32,
    look: f64,
    table: Option<Arc<Table>>,
}

/// The answers for the values from `first` on, and a NULL's last.
#[derive(Debug)]
struct Table {
    first: i64,
    answers: ArrayRef,
}

impl Table {
    /// Its greatest value (a NULL's answer is after it).
    fn last(&self) -> i64 { self.first + self.answers.len() as i64 - 2 }
}

/// Does `$body` with `$t` the arrow type of a DATE or whole-number column of type `$of`, or gives None.
macro_rules! typed {
    ($of:expr, $t:ident => $body:expr) => {
        match $of {
            DataType::Date32 => { type $t = Date32Type; $body }
            DataType::Int8 => { type $t = Int8Type; $body }
            DataType::Int16 => { type $t = Int16Type; $body }
            DataType::Int32 => { type $t = Int32Type; $body }
            DataType::Int64 => { type $t = Int64Type; $body }
            DataType::UInt8 => { type $t = UInt8Type; $body }
            DataType::UInt16 => { type $t = UInt16Type; $body }
            DataType::UInt32 => { type $t = UInt32Type; $body }
            _ => None,
        }
    };
}

/// Whether a column of type `t` is a DATE or a whole number a table counts by.
fn counted(t: &DataType) -> bool { typed!(t, T => Some(T::DATA_TYPE)).is_some() }

/// The least and the greatest value of such a column, None where it has none.
fn bounds(a: &ArrayRef) -> Option<(i64, i64)> {
    #[allow(clippy::unnecessary_cast)]
    typed!(a.data_type(), T => { let a = a.as_primitive::<T>(); Some((min(a)? as i64, max(a)? as i64)) })
}

/// The values `first` to `last`, then a NULL, as a column of type `t`.
#[allow(clippy::unnecessary_cast)]
fn values(t: &DataType, first: i64, last: i64) -> Option<ArrayRef> {
    typed!(t, T => Some(Arc::new((first..=last).map(|v| Some(v as <T as ArrowPrimitiveType>::Native)).chain([None]).collect::<PrimitiveArray<T>>()) as ArrayRef))
}

/// Where each row's answer stands in `table`.
#[allow(clippy::unnecessary_cast)]
fn places(a: &ArrayRef, table: &Table) -> Option<UInt32Array> {
    let (first, null) = (table.first, table.answers.len() as u32 - 1);
    typed!(a.data_type(), T => {
        let a = a.as_primitive::<T>();
        let at = |v: &<T as ArrowPrimitiveType>::Native| (*v as i64).wrapping_sub(first) as u32;
        Some(match a.nulls().filter(|n| n.null_count() > 0) {
            None => UInt32Array::from_iter_values(a.values().iter().map(at)),
            Some(n) => UInt32Array::from_iter_values(a.values().iter().zip(n.iter()).map(|(v, valid)| if valid { at(v) } else { null })),
        })
    })
}

impl PerValue {
    /// `e` as one, if it is worked out of one column and constants, the same each time.
    fn of(e: &Arc<dyn PhysicalExpr>) -> Option<PerValue> {
        let mut column: Option<Column> = None;
        let mut known = true;
        let _ = crate::optimize::values_seen(e, &mut |x| {
            known &= match x.downcast_ref::<Column>() {
                Some(c) => c.index() == column.get_or_insert_with(|| c.clone()).index(),
                None => match x.downcast_ref::<ScalarFunctionExpr>() {
                    // (what waits for an answer from elsewhere is no function of its arguments)
                    Some(f) => f.fun().signature().volatility != Volatility::Volatile && f.fun().as_async().is_none(),
                    None => {
                        x.is::<Literal>() || x.is::<BinaryExpr>() || x.is::<Fast>() || x.is::<Negated>() || x.is::<CastExpr>() || x.is::<TryCastExpr>() || x.is::<CaseExpr>()
                            || x.is::<LikeExpr>() || x.is::<NotExpr>() || x.is::<IsNullExpr>() || x.is::<IsNotNullExpr>() || x.is::<InListExpr>()
                    }
                },
            };
            Ok(if known { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
        });
        let column = column.filter(|_| known)?;
        let over = crate::optimize::values_up(Arc::clone(e), &mut |x| {
            Ok(match x.downcast_ref::<Column>() {
                Some(c) => Transformed::yes(Arc::new(Column::new(c.name(), 0)) as Arc<dyn PhysicalExpr>),
                None => Transformed::no(x),
            })
        });
        Some(PerValue { e: Arc::clone(e), column: column.index(), over: over.ok()?.data, off: AtomicBool::new(false), met: Mutex::default() })
    }

    /// Notes a batch of `rows`, and says whether it is one to ask of (`looked_up`), or whose work the clock is to take.
    fn asked(&self, rows: usize) -> bool {
        self.met.lock().is_ok_and(|mut met| {
            met.rows += rows;
            met.missed += 1;
            met.missed <= MISSED || met.missed.is_power_of_two()
        })
    }

    /// The answers for the rows of `batch`, looked up; None where they are to be worked out row by row.
    fn looked_up(&self, batch: &RecordBatch) -> Option<ArrayRef> {
        let a = batch.column(self.column);
        let each = self.met.lock().ok()?.each?; // (the other cores' batches don't wait for this one's)
        let start = crate::clock::now();
        let (least, greatest) = bounds(a)?;
        let (table, judged) = {
            let mut met = self.met.lock().ok()?;
            let table = match &met.table {
                Some(t) if t.first <= least && greatest <= t.last() => Arc::clone(t),
                _ => {
                    // (the values of the table there is too, if the rows met pay for them; else this batch's)
                    let both = met.table.as_ref().map(|t| (t.first.min(least), t.last().max(greatest)));
                    let many = |(first, last): &(i64, i64)| last.checked_sub(*first).filter(|n| *n < MOST).map_or(usize::MAX / 4, |n| n as usize + 1);
                    let paid = met.rows / PAID + met.found.saturating_sub(met.made) / 2;
                    let (first, last) = both.into_iter().chain([(least, greatest)]).find(|b| met.made + many(b) <= paid)?;
                    met.made += many(&(first, last));
                    let Some(answers) = self.answers(a.data_type(), first, last) else {
                        self.off.store(true, Relaxed);
                        return None;
                    };
                    met.table.insert(Arc::new(Table { first, answers })).clone()
                }
            };
            met.found += a.len();
            met.missed = 0;
            (table, met.looks)
        };
        let found = take(&table.answers, &places(a, &table)?, None).ok()?;
        if judged < JUDGED {
            let took = start.elapsed().as_nanos() as f64 / a.len() as f64;
            let mut met = self.met.lock().ok()?;
            met.look = if met.looks == 0 { took } else { met.look.min(took) };
            met.looks += 1;
            if met.looks == JUDGED && met.look > each {
                self.off.store(true, Relaxed);
            }
        }
        Some(found)
    }

    /// The answers for the values `first` to `last` and a NULL; None where one is refused.
    fn answers(&self, t: &DataType, first: i64, last: i64) -> Option<ArrayRef> {
        let one = Schema::new(vec![Field::new("value", t.clone(), true)]);
        let batch = RecordBatch::try_new(Arc::new(one), vec![values(t, first, last)?]).ok()?;
        self.over.evaluate(&batch).ok()?.into_array(batch.num_rows()).ok()
    }
}

impl PartialEq for PerValue {
    fn eq(&self, other: &Self) -> bool { self.e.eq(&other.e) }
}
impl Eq for PerValue {}
impl std::hash::Hash for PerValue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) { self.e.hash(state) }
}

impl std::fmt::Display for PerValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.e.fmt(f) }
}

impl PhysicalExpr for PerValue {
    fn data_type(&self, schema: &Schema) -> Result<DataType> { self.e.data_type(schema) }
    fn nullable(&self, schema: &Schema) -> Result<bool> { self.e.nullable(schema) }
    fn return_field(&self, schema: &Schema) -> Result<FieldRef> { self.e.return_field(schema) }
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        if batch.num_rows() < FEW || self.off.load(Relaxed) || !self.asked(batch.num_rows()) {
            return self.e.evaluate(batch);
        }
        if let Some(found) = self.looked_up(batch) {
            return Ok(ColumnarValue::Array(found));
        }
        let start = crate::clock::now();
        let answer = self.e.evaluate(batch)?;
        if let Ok(mut met) = self.met.lock() {
            let each = start.elapsed().as_nanos() as f64 / batch.num_rows() as f64;
            met.each = Some(met.each.map_or(each, |least| least.min(each)));
        }
        Ok(answer)
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> { vec![&self.e] }
    /// Over another expression it may be no such part any more, and is then that expression.
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        let [e]: [Arc<dyn PhysicalExpr>; 1] = children.try_into().map_err(|_| datafusion::common::DataFusionError::Internal("a PerValue has one child".into()))?;
        Ok(match PerValue::of(&e) {
            Some(part) => Arc::new(part),
            None => e,
        })
    }
    fn evaluate_bounds(&self, children: &[&Interval]) -> Result<Interval> { Ok(children[0].clone()) }
    fn propagate_constraints(&self, interval: &Interval, children: &[&Interval]) -> Result<Option<Vec<Interval>>> { Ok(interval.intersect(children[0])?.map(|i| vec![i])) }
    fn get_properties(&self, children: &[ExprProperties]) -> Result<ExprProperties> { Ok(children[0].clone()) }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.e.fmt_sql(f) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Int64Array};
    use datafusion::prelude::SessionContext;

    /// A day in the year 9909.
    const FAR: i32 = 2_900_001;

    /// `sql`, over `day` (a DATE) and `k` (a BIGINT), as a query's plan has it, and as it is worked out row by row.
    async fn both(sql: &str, schema: &Arc<Schema>) -> (Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>) {
        let ctx = crate::engine::session(Default::default(), Arc::new(Default::default()));
        let df = datafusion::common::DFSchema::try_from(schema.as_ref().clone()).unwrap();
        let e = crate::parsed::expression(sql).unwrap();
        let e = ctx.state().create_logical_expr(&e.to_string(), &df).unwrap();
        let e = ctx.state().create_physical_expr(e, &df).unwrap();
        (once(Arc::clone(&e), schema).unwrap().data, e)
    }

    fn batch(schema: &Arc<Schema>, days: Vec<Option<i32>>, ks: Vec<Option<i64>>) -> RecordBatch {
        RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(Date32Array::from(days)), Arc::new(Int64Array::from(ks))]).unwrap()
    }

    #[tokio::test]
    async fn each_rows_answer_is_the_one_worked_out_for_it() {
        let schema = Arc::new(Schema::new(vec![Field::new("day", DataType::Date32, true), Field::new("k", DataType::Int64, true)]));
        // (batches of few days, of the same days again, of others beside them, of days far apart, of NULLs alone, of few rows)
        let day = |of: &dyn Fn(i32) -> Option<i32>, n: i32| (0..n).map(of).collect::<Vec<_>>();
        let batches: Vec<Vec<Option<i32>>> = vec![
            day(&|i| Some(19_000 + i % 300), 2048), day(&|i| (i % 7 != 0).then_some(19_000 + i % 400), 2048), day(&|i| Some(18_900 + i % 500), 2048),
            day(&|i| Some(i * 700 - 600_000), 2048), day(&|_| None, 2048), day(&|i| Some(19_000 + i % 5), 100), day(&|i| Some(FAR - i % 3), 2048), day(&|i| Some(19_100 + i % 90), 2048),
        ];
        for sql in [
            "to_char(day, '%Y-%m')", "date_part('month', day)", "extract(year FROM day) * 100 + extract(month FROM day)", "upper(CAST(day AS VARCHAR))",
            "CASE WHEN day IS NULL THEN 'none' WHEN date_part('dow', day) IN (0, 6) THEN 'weekend' ELSE 'week' END", "CAST(k AS VARCHAR)", "CASE WHEN k IS NULL THEN 0 ELSE k END", "CASE k WHEN 1 THEN 'one' WHEN 2 THEN 'two' END",
            // (a value no row has is refused: 1000 is not in the rows, though between them)
            "CASE WHEN k > 0 THEN 100 / (k - 1000) END",
        ] {
            let (ours, plain) = both(sql, &schema).await;
            assert!(ours.is::<PerValue>(), "{sql}: {ours:?}");
            for days in std::iter::repeat_n(&batches[0], 12).chain(&batches) {
                let ks = days.iter().map(|d| d.map(|d| if d % 1000 == 0 { 7 } else { i64::from(d % 5000) * if d == FAR { i64::MAX / 5000 } else { 1 } }).filter(|k| *k != 1000)).collect();
                let b = batch(&schema, days.clone(), ks);
                let of = |e: &Arc<dyn PhysicalExpr>| e.evaluate(&b).unwrap().into_array(b.num_rows()).unwrap();
                assert_eq!(&of(&ours), &of(&plain), "{sql}");
            }
        }
    }

    #[tokio::test]
    async fn a_table_is_made_for_few_values_and_for_no_condition() {
        let schema = Arc::new(Schema::new(vec![Field::new("day", DataType::Date32, true), Field::new("k", DataType::Int64, true)]));
        let (e, _) = both("to_char(day, '%A %d %B %Y')", &schema).await;
        let of = |e: &Arc<dyn PhysicalExpr>, days: Vec<Option<i32>>| e.evaluate(&batch(&schema, days.clone(), vec![None; days.len()])).unwrap().into_array(days.len()).unwrap();
        for _ in 0..4 {
            of(&e, (0..4096).map(|i| Some(i % 100)).collect());
        }
        let made = |e: &Arc<dyn PhysicalExpr>| e.downcast_ref::<PerValue>().unwrap().met.lock().unwrap().made;
        assert_eq!(made(&e), 100);
        // (each day once, which no table saves anything of)
        let (e, _) = both("to_char(day, '%A %d %B %Y')", &schema).await;
        for n in 0..100 {
            of(&e, (0..4096).map(|i| Some(n * 4096 + i)).collect());
        }
        assert!(made(&e) <= 100 * 4096 / PAID, "{}", made(&e));
        // (the parts of a condition are apart, and what reads a column alone or two columns is left)
        for sql in ["day >= DATE '2024-01-01' AND date_part('month', day) = 3", "day", "concat(CAST(k AS VARCHAR), CAST(day AS VARCHAR))", "random() + k", "k + 1"] {
            let (e, plain) = both(sql, &schema).await;
            assert!(!e.is::<PerValue>(), "{sql}: {e:?}");
            assert_eq!(e.to_string(), plain.to_string());
        }
    }
}
