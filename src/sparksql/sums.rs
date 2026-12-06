//! Spark's `sum`, as `spark_sum` (Spark SQL's `sum` and F's `sum` call it): DataFusion's `sum` but for a sum of whole
//! numbers, a BIGINT, which raises 22003 where it overflows, as Spark 4's does with ANSI mode on (12-04 audit M5).
//! DataFusion's adds wrapping round, so `sum` of the largest BIGINT and 1 was the smallest, and so did its `sum(DISTINCT …)`
//! (`Distinct` here). A DOUBLE's or a DECIMAL's sum and an interval's are DataFusion's own.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, FieldRef, Int64Type};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, ReversedUDAF, SetMonotonicity, Signature};
use std::sync::Arc;

/// The name Spark's `sum` is called by here.
pub(super) const NAME: &str = "spark_sum";

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkSum(Sum);

impl SparkSum {
    pub(super) fn udaf() -> AggregateUDF {
        AggregateUDF::new_from_impl(SparkSum(Sum::new()))
    }
}

/// Spark's words for a sum past a BIGINT (22003).
fn overflow() -> DataFusionError {
    DataFusionError::External(Box::new(crate::codes::Coded("22003", "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_add' to tolerate overflow and return NULL instead.".to_string())))
}

/// Whether a sum of this type is checked here: a BIGINT's (each signed integer is summed as one).
fn checked(args: &AccumulatorArgs) -> bool {
    !args.is_distinct && args.return_field.data_type() == &DataType::Int64
}

/// Whether a DISTINCT sum is of BIGINTs (`Distinct`).
fn distinct_bigint(args: &AccumulatorArgs) -> bool {
    args.is_distinct && args.return_field.data_type() == &DataType::Int64
}

impl AggregateUDFImpl for SparkSum {
    fn name(&self) -> &str {
        NAME
    }
    fn signature(&self) -> &Signature {
        self.0.signature()
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        self.0.coerce_types(types)
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.0.return_type(types)
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.0.state_fields(args) // (a BIGINT's is its sum so far, NULL where there is none: `Sums` keeps that one too)
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        match checked(&args) {
            true => Ok(Box::new(Total::default())),
            false if distinct_bigint(&args) => Ok(Box::new(Distinct::default())),
            false => self.0.accumulator(args),
        }
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.0.groups_accumulator_supported(args)
    }
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        match checked(&args) {
            true => Ok(Box::new(Sums::default())),
            false => self.0.create_groups_accumulator(args),
        }
    }
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        match checked(&args) {
            true => Ok(Box::new(Total::default())),
            false if distinct_bigint(&args) => Ok(Box::new(Distinct::default())),
            false => self.0.create_sliding_accumulator(args),
        }
    }
    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.0.order_sensitivity()
    }
    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.0.set_monotonicity(data_type)
    }
}

/// One sum (no GROUP BY, or a window's frame): the BIGINTs added, checked, and how many were, for a frame whose rows have
/// all left it (NULL then, as a sum of none is).
#[derive(Debug, Default)]
struct Total {
    sum: i64,
    count: u64,
}

impl Total {
    fn add(&mut self, xs: &ArrayRef, sign: i64) -> Result<()> {
        let xs = xs.as_primitive::<Int64Type>();
        let n = (xs.len() - xs.null_count()) as u64;
        if n == 0 {
            return Ok(());
        }
        let part = datafusion::arrow::compute::sum_checked(xs).map_err(|_| overflow())?.unwrap_or(0);
        self.sum = match sign {
            1 => self.sum.checked_add(part),
            _ => self.sum.checked_sub(part),
        }
        .ok_or_else(overflow)?;
        self.count = if sign == 1 { self.count + n } else { self.count.saturating_sub(n) };
        Ok(())
    }
    fn value(&self) -> ScalarValue {
        ScalarValue::Int64((self.count > 0).then_some(self.sum))
    }
}

impl Accumulator for Total {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], 1)
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.add(&states[0], 1) // (each partial sum counts as one: only whether there is any is read)
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], -1)
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.value()])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.value())
    }
    fn size(&self) -> usize {
        size_of::<Self>()
    }
}

/// A DISTINCT sum of BIGINTs, checked (audit 12-06 L5: DataFusion's wraps): each distinct value with how many rows hold it,
/// and their sum in 128 bits, read as a BIGINT or 22003 where it is past one, so the order the values come in doesn't count.
/// A row entering or leaving a window's frame costs one step. Its state is DataFusion's: a list of the distinct values.
#[derive(Debug, Default)]
struct Distinct {
    held: std::collections::HashMap<i64, usize>,
    sum: i128,
}

impl Accumulator for Distinct {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for x in values[0].as_primitive::<Int64Type>().iter().flatten() {
            let n = self.held.entry(x).or_default();
            if *n == 0 {
                self.sum += i128::from(x);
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
        for x in values[0].as_primitive::<Int64Type>().iter().flatten() {
            if let std::collections::hash_map::Entry::Occupied(mut n) = self.held.entry(x) {
                *n.get_mut() -= 1;
                if *n.get() == 0 {
                    n.remove();
                    self.sum -= i128::from(x);
                }
            }
        }
        Ok(())
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values: Vec<ScalarValue> = self.held.keys().map(|x| ScalarValue::Int64(Some(*x))).collect();
        Ok(vec![ScalarValue::List(ScalarValue::new_list(&values, &DataType::Int64, true))])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        match self.held.is_empty() {
            true => Ok(ScalarValue::Int64(None)),
            false => Ok(ScalarValue::Int64(Some(i64::try_from(self.sum).map_err(|_| overflow())?))),
        }
    }
    fn size(&self) -> usize {
        size_of::<Self>() + self.held.capacity() * size_of::<(i64, usize)>()
    }
}

/// A sum per group, checked: each group's BIGINT so far, and whether it has one.
#[derive(Debug, Default)]
struct Sums {
    sums: Vec<i64>,
    seen: Vec<bool>,
}

impl Sums {
    fn add(&mut self, xs: &ArrayRef, groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.sums.resize(total, 0);
        self.seen.resize(total, false);
        let xs = xs.as_primitive::<Int64Type>();
        for (r, &g) in groups.iter().enumerate() {
            if xs.is_null(r) || filter.is_some_and(|f| !f.is_valid(r) || !f.value(r)) {
                continue;
            }
            self.sums[g] = self.sums[g].checked_add(xs.value(r)).ok_or_else(overflow)?;
            self.seen[g] = true;
        }
        Ok(())
    }
}

impl GroupsAccumulator for Sums {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.add(&values[0], groups, filter, total)
    }
    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.add(&states[0], groups, None, total)
    }
    /// Each row its own group's state (a partial aggregate that stops grouping): its BIGINT, NULL where the filter drops it.
    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        use datafusion::arrow::compute::{not, nullif, prep_null_mask_filter};
        Ok(vec![match filter {
            None => values[0].clone(),
            Some(f) => nullif(&values[0], &not(&prep_null_mask_filter(f))?)?,
        }])
    }
    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let sums = emit_to.take_needed(&mut self.sums);
        let seen = emit_to.take_needed(&mut self.seen);
        Ok(Arc::new(Int64Array::new(sums.into(), Some(NullBuffer::from(seen)))))
    }
    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.evaluate(emit_to)?])
    }
    fn size(&self) -> usize {
        self.sums.capacity() * size_of::<i64>() + self.seen.capacity()
    }
}
