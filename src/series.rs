//! The moments of a `generate_series` or `range`: the list the function makes and the table a FROM reads. Each is the one before
//! it moved by the step, as Postgres and DuckDB count (a month from the 31st of January is the 29th of February, then the 29th
//! of March), in the zone's own days where they have one. They are counted in microseconds, as every moment here is. DataFusion
//! counts nanoseconds, which end in the year 2262: its list past that was empty, and its table was refused.
use crate::duck_lists::no_step;
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, PrimitiveArray, RecordBatch};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{
    DataType, Field, IntervalMonthDayNano, IntervalMonthDayNanoType, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType as Micros,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, TableType};
use datafusion::physical_expr::{expressions::Column, PhysicalSortExpr};
use datafusion::physical_plan::memory::{LazyBatchGenerator, LazyMemoryExec};
use datafusion::physical_plan::ExecutionPlan;
use parking_lot::RwLock;
use std::sync::Arc;

/// The moments from one to another by a step, as an iterator.
#[derive(Debug, Clone)]
struct Moments {
    /// The next one; None past the last there can be.
    at: Option<i64>,
    stop: i64,
    /// Whether the stop itself is one of them (`generate_series`; a `range` ends before it).
    stops: bool,
    step: IntervalMonthDayNano,
    back: bool,
    zone: Tz,
}

impl Moments {
    /// Refused for a step that goes nowhere, as every series is.
    fn new(name: &str, (start, stop): (i64, i64), step: IntervalMonthDayNano, zone: Tz) -> Result<Self> {
        let next = Micros::add_month_day_nano(start, step, zone);
        if next == Some(start) {
            return Err(no_step());
        }
        // (no moment at all on that side: one step is past the end)
        let back = next.map_or(stop < start, |next| next < start);
        Ok(Self { at: Some(start), stop, stops: name != "range", step, back, zone })
    }
}

impl Iterator for Moments {
    type Item = i64;
    fn next(&mut self) -> Option<i64> {
        let at = self.at?;
        let left = if self.back { at > self.stop } else { at < self.stop };
        self.at = if left { Micros::add_month_day_nano(at, self.step, self.zone) } else { None };
        (left || self.stops && at == self.stop).then_some(at)
    }
}

/// Moments as a column of them, in their zone.
fn column(moments: Vec<i64>, zone: &Option<Arc<str>>) -> ArrayRef { Arc::new(PrimitiveArray::<Micros>::from(moments).with_timezone_opt(zone.clone())) }

/// A zone by its name; UTC where there is none.
fn zone(name: &Option<Arc<str>>) -> Result<Tz> { Ok(name.as_deref().unwrap_or("+00:00").parse()?) }

/// The list of the moments that `name` makes of each row's start, stop and step; NULL where one of them is. What the lists come
/// to in all is looked at before (`duck_lists::fits`).
pub(crate) fn listed(name: &str, args: &[ColumnarValue], n: usize) -> Result<ArrayRef> {
    let n = if args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) { 1 } else { n }; // (built once for them all)
    let a = args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
    let [start, stop, step] = &a[..] else { return exec_err!("{name} of moments takes a start, a stop and a step") };
    let DataType::Timestamp(TimeUnit::Microsecond, named) = start.data_type() else { return exec_err!("{name} counts no {}", start.data_type()) };
    let (tz, start, stop, step) = (zone(named)?, start.as_primitive::<Micros>(), stop.as_primitive::<Micros>(), step.as_primitive::<IntervalMonthDayNanoType>());
    let valid = NullBuffer::union_many([start.nulls(), stop.nulls(), step.nulls()]);
    let (mut out, mut offsets) = (vec![], vec![0i32]);
    for row in 0..n {
        if valid.as_ref().is_none_or(|v| v.is_valid(row)) {
            out.extend(Moments::new(name, (start.value(row), stop.value(row)), step.value(row), tz)?);
        }
        offsets.push(out.len() as i32);
    }
    let items = column(out, named);
    let field = Arc::new(Field::new_list_field(items.data_type().clone(), true));
    Ok(Arc::new(ListArray::try_new(field, OffsetBuffer::new(offsets.into()), items, valid)?))
}

/// The table a FROM reads of a series of moments, made as it is read. It has no rows where the start, the stop or the step is
/// NULL.
#[derive(Debug)]
pub(crate) struct Table {
    name: &'static str,
    schema: SchemaRef,
    zone: Option<Arc<str>>,
    moments: Option<Moments>,
}

impl Table {
    /// The table of `name(start, stop, step)`; None where these are no moments and a step by an interval.
    pub(crate) fn of(name: &'static str, args: &[Expr]) -> Result<Option<Arc<dyn TableProvider>>> {
        let [Expr::Literal(start, _), Expr::Literal(stop, _), Expr::Literal(step, _)] = args else { return Ok(None) };
        let Some(DataType::Timestamp(_, named)) = [start, stop].iter().map(|v| v.data_type()).find(|t| matches!(t, DataType::Timestamp(..))) else { return Ok(None) };
        let of = DataType::Timestamp(TimeUnit::Microsecond, named.clone());
        let moment = |v: &ScalarValue| -> Result<Option<i64>> { Ok(match v.cast_to(&of)? { ScalarValue::TimestampMicrosecond(at, _) => at, _ => None }) };
        let step = match step {
            ScalarValue::Null => None,
            ScalarValue::IntervalMonthDayNano(step) => *step,
            _ => return Ok(None),
        };
        let moments = match (moment(start)?, moment(stop)?, step) {
            (Some(start), Some(stop), Some(step)) => Some(Moments::new(name, (start, stop), step, zone(&named)?)?),
            _ => None,
        };
        let schema = Arc::new(Schema::new(vec![Field::new("value", of, false)]));
        Ok(Some(Arc::new(Self { name, schema, zone: named, moments })))
    }
}

#[async_trait::async_trait]
impl TableProvider for Table {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Base }
    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, _: &[Expr], _: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        let rows = state.config_options().execution.batch_size.get();
        let made = Made { name: self.name, schema: self.schema.clone(), zone: self.zone.clone(), from: self.moments.clone(), left: self.moments.clone(), rows };
        let mut plan = LazyMemoryExec::try_new(self.schema.clone(), vec![Arc::new(RwLock::new(made))])?.with_projection(projection.cloned());
        if let (Some(moments), false) = (&self.moments, plan.schema().fields().is_empty()) {
            let order = SortOptions { descending: moments.back, nulls_first: false };
            plan.add_ordering([PhysicalSortExpr::new(Arc::new(Column::new("value", 0)), order)]);
        }
        Ok(Arc::new(plan))
    }
}

/// A series' rows, a batch at a time.
#[derive(Debug, Clone)]
struct Made {
    name: &'static str,
    schema: SchemaRef,
    zone: Option<Arc<str>>,
    from: Option<Moments>,
    left: Option<Moments>,
    rows: usize,
}

impl std::fmt::Display for Made {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match &self.from {
            Some(m) => write!(f, "{}: start={}, end={}, batch_size={}", self.name, m.at.unwrap_or(m.stop), m.stop, self.rows),
            None => write!(f, "{}: empty", self.name),
        }
    }
}

impl LazyBatchGenerator for Made {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn generate_next_batch(&mut self) -> Result<Option<RecordBatch>> {
        let batch: Vec<i64> = self.left.iter_mut().flatten().take(self.rows).collect();
        if batch.is_empty() {
            return Ok(None);
        }
        Ok(Some(RecordBatch::try_new(self.schema.clone(), vec![column(batch, &self.zone)])?))
    }
    fn reset_state(&self) -> Arc<RwLock<dyn LazyBatchGenerator>> { Arc::new(RwLock::new(Self { left: self.from.clone(), ..self.clone() })) }
}
