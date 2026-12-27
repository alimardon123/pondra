//! The moments of a `generate_series` or `range`: the list the function makes and the table a FROM reads. Each is the one before
//! it moved by the step, as Postgres and DuckDB count (a month from the 31st of January is the 29th of February, then the 29th
//! of March), in the zone's own days where they have one, as `+` moves each (`zones::Shifted`): a time that the clock skips or
//! has twice ends no series. They are counted in microseconds, as every moment here is. DataFusion counts nanoseconds, which
//! end in the year 2262: its list past that was empty, and its table was refused; its `range` of dates by months could lack
//! the last, and a step's hours over dates were left out.
use crate::{codes::refused, duck_lists::no_step, zones::Shifted};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, PrimitiveArray, RecordBatch};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{cast, SortOptions};
use datafusion::arrow::datatypes::{
    DataType, Field, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType as Micros,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, TableType};
use datafusion::physical_expr::{expressions::Column, PhysicalSortExpr};
use datafusion::physical_plan::memory::{LazyBatchGenerator, LazyMemoryExec};
use datafusion::physical_plan::ExecutionPlan;
use parking_lot::RwLock;
use std::sync::Arc;

/// The moments from one to another by a step.
#[derive(Debug, Clone, Copy)]
struct Moments {
    /// The next one; None past the last there can be.
    at: Option<i64>,
    stop: i64,
    /// Whether the stop itself is one of them (`generate_series`; a `range` ends before it).
    stops: bool,
    step: IntervalMonthDayNano,
    back: bool,
}

impl Moments {
    /// Refused for a step that goes nowhere, as every series is.
    fn new(name: &str, (start, stop): (i64, i64), step: IntervalMonthDayNano, zone: &mut Shifted) -> Result<Self> {
        let next = zone.of(start, step).ok();
        if next == Some(start) {
            return Err(no_step());
        }
        // (no moment at all on that side: one step is past the end)
        let back = next.map_or(stop < start, |next| next < start);
        Ok(Self { at: Some(start), stop, stops: name != "range", step, back })
    }

    /// The next one, moved on the clock of their zone.
    fn next(&mut self, zone: &mut Shifted) -> Option<i64> {
        let ahead = |from: i64, to: i64| if self.back { from > to } else { from < to };
        let at = self.at?;
        let left = ahead(at, self.stop);
        // (`1 day -24 hours` moves over a clock change alone: where it goes nowhere, nothing is to come)
        self.at = if left { zone.of(at, self.step).ok().filter(|next| ahead(at, *next)) } else { None };
        (left || self.stops && at == self.stop).then_some(at)
    }
}

/// Moments as a column of them, in their zone.
fn column(moments: Vec<i64>, zone: &Option<Arc<str>>) -> ArrayRef { Arc::new(PrimitiveArray::<Micros>::from(moments).with_timezone_opt(zone.clone())) }

/// The list of the moments, each `of` that type, that `name` makes of each row's start, stop and step; NULL where one of them
/// is. Dates are counted as their midnights. What the lists come to in all is looked at before (`duck_lists::fits`).
pub(crate) fn listed(name: &str, args: &[ColumnarValue], n: usize, of: &DataType) -> Result<ArrayRef> {
    let n = if args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) { 1 } else { n }; // (built once for them all)
    let a = args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
    let [start, stop, step] = &a[..] else { return exec_err!("{name} of moments takes a start, a stop and a step") };
    let named = match of {
        DataType::Date32 => None,
        DataType::Timestamp(TimeUnit::Microsecond, named) => named.clone(),
        t => return exec_err!("{name} counts no {t}"),
    };
    let moment = DataType::Timestamp(TimeUnit::Microsecond, named.clone());
    let (start, stop, step) = (cast(start, &moment)?, cast(stop, &moment)?, cast(step, &DataType::Interval(IntervalUnit::MonthDayNano))?);
    let (mut zone, start, stop, step) = (Shifted::in_zone(named.as_deref())?, start.as_primitive::<Micros>(), stop.as_primitive::<Micros>(), step.as_primitive::<IntervalMonthDayNanoType>());
    let valid = NullBuffer::union_many([start.nulls(), stop.nulls(), step.nulls()]);
    let (mut out, mut offsets) = (vec![], vec![0i32]);
    for row in 0..n {
        if valid.as_ref().is_none_or(|v| v.is_valid(row)) {
            if *of == DataType::Date32 && step.value(row).nanoseconds != 0 {
                return Err(refused("22023", format!("{name} of dates by a step of hours that a column gives: cast the first date to TIMESTAMP")));
            }
            let mut moments = Moments::new(name, (start.value(row), stop.value(row)), step.value(row), &mut zone)?;
            out.extend(std::iter::from_fn(|| moments.next(&mut zone)));
        }
        offsets.push(out.len() as i32);
    }
    let items = cast(&column(out, &named), of)?;
    let field = Arc::new(Field::new_list_field(of.clone(), true));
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
            (Some(start), Some(stop), Some(step)) => Some(Moments::new(name, (start, stop), step, &mut Shifted::in_zone(named.as_deref())?)?),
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
        let made = Made { name: self.name, schema: self.schema.clone(), zone: self.zone.clone(), shift: Shifted::in_zone(self.zone.as_deref())?, from: self.moments, left: self.moments, rows };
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
    shift: Shifted,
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
        let mut batch = vec![];
        if let Some(moments) = &mut self.left {
            batch.extend(std::iter::from_fn(|| moments.next(&mut self.shift)).take(self.rows));
        }
        if batch.is_empty() {
            return Ok(None);
        }
        Ok(Some(RecordBatch::try_new(self.schema.clone(), vec![column(batch, &self.zone)])?))
    }
    fn reset_state(&self) -> Arc<RwLock<dyn LazyBatchGenerator>> { Arc::new(RwLock::new(Self { left: self.from, ..self.clone() })) }
}
