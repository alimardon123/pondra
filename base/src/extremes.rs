//! `max` and `min` that order as SQL does (`order_keys.rs`). DataFusion's own answer is kept wherever its order is SQL's (an
//! integer, a string); elsewhere: a float's NaN is the greatest (per group, and in a moving frame, by passing each batch
//! through `one_nan`), an interval and a nested value compare by their keys: per group, a nested value's best row is kept
//! as its key's bytes and its value's row bytes; in one answer or a moving frame, as ScalarValues. A type that isn't told by
//! its Arrow type (a JSONB is a text) brings its own keys (`max_by`).

use crate::interval_math::span;
use crate::order_keys::{keyed, keys, one_nan};
use crate::type_names::MARK;
use datafusion::arrow::array::{new_null_array, Array, ArrayAccessor, ArrayRef, AsArray, BooleanArray, PrimitiveArray, UInt32Array};
use datafusion::arrow::compute::{cast, nullif, take, SortOptions};
use datafusion::arrow::datatypes::{ArrowPrimitiveType, DataType, Field, FieldRef, Float16Type, Float32Type, Float64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, EmitTo, GroupsAccumulator, ReversedUDAF, SetMonotonicity, Signature, StatisticsArgs};
use datafusion::physical_expr::NullState;
use std::collections::VecDeque;
use std::mem::{size_of, size_of_val};
use std::sync::Arc;

/// `max(x)`, ordered as SQL orders it (the module's doc), under the name `name`.
pub fn max(name: &'static str) -> AggregateUDF { AggregateUDF::from(Extreme { name, inner: max_udaf(), desc: true, by: None }) }

/// `min(x)`, ordered as SQL orders it (the module's doc), under the name `name`.
pub fn min(name: &'static str) -> AggregateUDF { AggregateUDF::from(Extreme { name, inner: min_udaf(), desc: false, by: None }) }

/// Makes the keys a column's values go by: bytes or DECIMALs, NULL for NULL.
pub type Keys = fn(&ArrayRef) -> Result<ArrayRef>;

/// `max(x)` by `keys`, whatever `x`'s type is, under the name `name`.
pub fn max_by(name: &'static str, keys: Keys) -> AggregateUDF { AggregateUDF::from(Extreme { name, inner: max_udaf(), desc: true, by: Some(keys) }) }

/// `min(x)` by `keys`, whatever `x`'s type is, under the name `name`.
pub fn min_by(name: &'static str, keys: Keys) -> AggregateUDF { AggregateUDF::from(Extreme { name, inner: min_udaf(), desc: false, by: Some(keys) }) }

/// The field of an aggregate `f` that answers one of its first argument's values: a jsonb where that is one, which compares and
/// sorts as one then (DataFusion's own has the type alone).
pub fn of_its_kind(f: &impl AggregateUDFImpl, args: &[FieldRef]) -> Result<FieldRef> {
    let types = args.iter().map(|a| a.data_type().clone()).collect::<Vec<_>>();
    let jsonb = args.first().and_then(|a| a.metadata().get_key_value(MARK)).filter(|(_, mark)| *mark == "jsonb");
    let field = Field::new(f.name(), f.return_type(&types)?, f.is_nullable());
    Ok(Arc::new(field.with_metadata(jsonb.map(|(k, v)| (k.clone(), v.clone())).into_iter().collect())))
}

/// DataFusion's `max` (`desc`) or `min`, with the types whose order differs taken over.
#[derive(Debug)]
struct Extreme {
    name: &'static str,
    inner: Arc<AggregateUDF>,
    desc: bool,
    by: Option<Keys>,
}

// (its name says its keys)
impl PartialEq for Extreme {
    fn eq(&self, other: &Self) -> bool { (self.name, self.desc) == (other.name, other.desc) }
}

impl Eq for Extreme {}

impl std::hash::Hash for Extreme {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) { (self.name, self.desc).hash(state) }
}

impl Extreme {
    /// What makes the keys that values of type `t` go by, where DataFusion's own order of them isn't SQL's.
    fn keys(&self, t: &DataType) -> Option<Keys> { self.by.or_else(|| keyed(t).then_some(keys as Keys)) }
}

fn float(t: &DataType) -> bool {
    matches!(t, DataType::Float16 | DataType::Float32 | DataType::Float64)
}

/// `a` beats `b`: the greater for a max, the lesser for a min. Of equals, neither beats the other.
fn beats<T: PartialOrd + ?Sized>(a: &T, b: &T, desc: bool) -> bool {
    if desc { a > b } else { a < b }
}

/// The row of the best key among the non-NULL keys: the first of equals.
fn pick<A: ArrayAccessor + Array>(keys: A, desc: bool) -> Option<usize>
where
    A::Item: PartialOrd,
{
    let mut best: Option<(usize, A::Item)> = None;
    for i in 0..keys.len() {
        if keys.is_null(i) {
            continue;
        }
        let k = keys.value(i);
        match &best {
            Some((_, b)) if !beats(&k, b, desc) => {}
            _ => best = Some((i, k)),
        }
    }
    best.map(|(i, _)| i)
}

impl AggregateUDFImpl for Extreme {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.inner.inner().return_type(types)
    }

    fn return_field(&self, args: &[FieldRef]) -> Result<FieldRef> { of_its_kind(self, args) }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let t = args.return_field.data_type().clone();
        if float(&t) {
            return Ok(Box::new(AsOneNan(self.inner.inner().accumulator(args)?)));
        }
        if let Some(keys) = self.keys(&t) {
            return Ok(Box::new(Best { desc: self.desc, dt: t, keys, best: None }));
        }
        self.inner.inner().accumulator(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        let ours = {
            let t = args.return_field.data_type();
            float(t) || self.keys(t).is_some()
        };
        ours || self.inner.inner().groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        let t = args.return_field.data_type().clone();
        let src = args.expr_fields.first().map_or_else(|| t.clone(), |f| f.data_type().clone());
        let desc = self.desc;
        if let Some(keys) = self.by {
            return Ok(Box::new(Nested::new(src, t, desc, keys)?));
        }
        match &t {
            DataType::Float16 => Ok(floats::<Float16Type>(&t, desc, <Float16Type as ArrowPrimitiveType>::Native::NEG_INFINITY, <Float16Type as ArrowPrimitiveType>::Native::NAN)),
            DataType::Float32 => Ok(floats::<Float32Type>(&t, desc, f32::NEG_INFINITY, f32::NAN)),
            DataType::Float64 => Ok(floats::<Float64Type>(&t, desc, f64::NEG_INFINITY, f64::NAN)),
            DataType::Interval(IntervalUnit::MonthDayNano) => Ok(intervals(&t, desc)),
            _ if keyed(&t) => Ok(Box::new(Nested::new(src, t, desc, keys)?)),
            _ => self.inner.inner().create_groups_accumulator(args),
        }
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let t = args.return_field.data_type().clone();
        if float(&t) {
            return Ok(Box::new(AsOneNan(self.inner.inner().create_sliding_accumulator(args)?)));
        }
        if let Some(keys) = self.keys(&t) {
            return Ok(Box::new(Frame { desc: self.desc, dt: t, keys, deque: VecDeque::new(), arrived: 0, gone: 0 }));
        }
        self.inner.inner().create_sliding_accumulator(args)
    }

    fn is_descending(&self) -> Option<bool> {
        if self.by.is_some() {
            return None; // (read by a plan that keeps the best few in DataFusion's order)
        }
        self.inner.inner().is_descending()
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.inner().order_sensitivity()
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.inner().coerce_types(types)
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        self.inner.inner().reverse_expr()
    }

    fn value_from_stats(&self, statistics_args: &StatisticsArgs) -> Option<ScalarValue> {
        if self.keys(statistics_args.return_type).is_some() {
            return None; // (a file's bounds are in DataFusion's order)
        }
        self.inner.inner().value_from_stats(statistics_args)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        match self.keys(data_type) {
            Some(_) => SetMonotonicity::NotMonotonic, // (it goes up in their keys' order, not in DataFusion's)
            None => self.inner.inner().set_monotonicity(data_type),
        }
    }
}

/// The per-group accumulator of a float: its values as `Kept`, NaN the greatest (`max` starts at -inf and takes a NaN;
/// `min` starts at NaN and takes a NaN only before a number).
fn floats<T: ArrowPrimitiveType + Send>(dt: &DataType, desc: bool, neg_inf: T::Native, nan: T::Native) -> Box<dyn GroupsAccumulator>
where
    T::Native: Send + Sync,
{
    if desc {
        Box::new(Kept::<T, _>::new(dt, neg_inf, |c: &mut T::Native, n: T::Native| {
            if n > *c || n != n {
                *c = n
            }
        }))
    } else {
        Box::new(Kept::<T, _>::new(dt, nan, |c: &mut T::Native, n: T::Native| {
            if n < *c || *c != *c {
                *c = n
            }
        }))
    }
}

/// The per-group accumulator of an interval: its values as `Kept`, compared by their spans (of equals, the first stays).
fn intervals(dt: &DataType, desc: bool) -> Box<dyn GroupsAccumulator> {
    if desc {
        Box::new(Kept::<IntervalMonthDayNanoType, _>::new(dt, IntervalMonthDayNano::MIN, |c: &mut IntervalMonthDayNano, n: IntervalMonthDayNano| {
            if span(n) > span(*c) {
                *c = n
            }
        }))
    } else {
        Box::new(Kept::<IntervalMonthDayNanoType, _>::new(dt, IntervalMonthDayNano::MAX, |c: &mut IntervalMonthDayNano, n: IntervalMonthDayNano| {
            if span(n) < span(*c) {
                *c = n
            }
        }))
    }
}

/// A group's values under `f` (which keeps the better of the two), in the shape of DataFusion's `PrimitiveGroupsAccumulator`:
/// `NullState` tracks the NULLs, and a batch costs no more than its rows.
struct Kept<T: ArrowPrimitiveType, F> {
    values: Vec<T::Native>,
    dt: DataType,
    start: T::Native,
    nulls: NullState,
    f: F,
}

impl<T: ArrowPrimitiveType, F> Kept<T, F> {
    fn new(dt: &DataType, start: T::Native, f: F) -> Self {
        Self { values: vec![], dt: dt.clone(), start, nulls: NullState::new(), f }
    }
}

impl<T, F> GroupsAccumulator for Kept<T, F>
where
    T: ArrowPrimitiveType + Send,
    F: Fn(&mut T::Native, T::Native) + Send + Sync + 'static,
{
    fn update_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], opt_filter: Option<&BooleanArray>, total_num_groups: usize) -> Result<()> {
        self.values.resize(total_num_groups, self.start);
        self.nulls.accumulate(group_indices, values[0].as_primitive::<T>(), opt_filter, total_num_groups, |g, v| (self.f)(&mut self.values[g], v));
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let values = emit_to.take_needed(&mut self.values);
        let nulls = self.nulls.build(emit_to);
        Ok(Arc::new(PrimitiveArray::<T>::new(values.into(), nulls).with_data_type(self.dt.clone())))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.evaluate(emit_to)?])
    }

    fn merge_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], total_num_groups: usize) -> Result<()> {
        self.update_batch(values, group_indices, None, total_num_groups)
    }

    fn convert_to_state(&self, values: &[ArrayRef], opt_filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        Ok(vec![to_state(&values[0], opt_filter)?])
    }

    fn size(&self) -> usize {
        self.values.capacity() * size_of::<T::Native>() + self.nulls.size()
    }
}

/// A state of rows as they are: a row whose filter isn't true is NULL (as an aggregate leaves it out).
fn to_state(a: &ArrayRef, filter: Option<&BooleanArray>) -> Result<ArrayRef> {
    match filter {
        None => Ok(a.clone()),
        Some(f) => {
            let off: BooleanArray = f.iter().map(|b| Some(b != Some(true))).collect();
            Ok(nullif(a.as_ref(), &off)?)
        }
    }
}

/// Per group, the best row's key bytes and its value as row bytes, of a RowConverter over the column as it is (the answer
/// keeps -0.0 and '1 month' as they were written). A batch finds each group's winner first, by row, in `winner`, which
/// only the groups it touched reset; then only the winners that beat the kept key are taken and converted.
struct Nested {
    desc: bool,
    keys: Keys,
    src: DataType,
    dt: DataType,
    conv: RowConverter,
    best: Vec<Option<(Vec<u8>, Vec<u8>)>>,
    winner: Vec<Option<usize>>,
    bytes: usize,
}

impl Nested {
    fn new(src: DataType, dt: DataType, desc: bool, keys: Keys) -> Result<Self> {
        let conv = RowConverter::new(vec![SortField::new_with_options(src.clone(), SortOptions { descending: false, nulls_first: false })])?;
        Ok(Self { desc, keys, src, dt, conv, best: vec![], winner: vec![], bytes: 0 })
    }

    /// The answer of each group, as its value's type: the row bytes read back, a NULL group the NULL row.
    fn answers(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let taken = emit_to.take_needed(&mut self.best);
        for (k, v) in taken.iter().flatten() {
            self.bytes -= k.len() + v.len();
        }
        let null = self.conv.convert_columns(&[new_null_array(&self.src, 1)])?.row(0).as_ref().to_vec();
        let parser = self.conv.parser();
        let bytes: Vec<Vec<u8>> = taken.into_iter().map(|b| b.map_or_else(|| null.clone(), |(_, v)| v)).collect();
        let rows = bytes.iter().map(|b| parser.parse(b)).collect::<Vec<_>>();
        let out = self.conv.convert_rows(rows)?.remove(0);
        Ok(if out.data_type() == &self.dt { out } else { cast(&out, &self.dt)? })
    }
}

impl GroupsAccumulator for Nested {
    fn update_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], opt_filter: Option<&BooleanArray>, total_num_groups: usize) -> Result<()> {
        let v = &values[0];
        let k = (self.keys)(v)?;
        let k = k.as_binary::<i32>();
        self.best.resize(total_num_groups, None);
        self.winner.resize(total_num_groups, None);
        let mut touched = vec![];
        for (row, &g) in group_indices.iter().enumerate() {
            if opt_filter.is_some_and(|f| !(f.is_valid(row) && f.value(row))) || k.is_null(row) {
                continue;
            }
            match self.winner[g] {
                None => {
                    self.winner[g] = Some(row);
                    touched.push(g);
                }
                Some(w) if beats(k.value(row), k.value(w), self.desc) => self.winner[g] = Some(row),
                Some(_) => {}
            }
        }
        let (mut won, mut groups) = (vec![], vec![]);
        for g in touched {
            let Some(w) = self.winner[g].take() else { continue };
            let beats_kept = match &self.best[g] {
                None => true,
                Some((kept, _)) => beats(k.value(w), kept.as_slice(), self.desc),
            };
            if beats_kept {
                won.push(w as u32);
                groups.push(g);
            }
        }
        if !won.is_empty() {
            let taken = take(v.as_ref(), &UInt32Array::from(won.clone()), None)?;
            let rows = self.conv.convert_columns(&[taken])?;
            for (j, (&w, &g)) in won.iter().zip(&groups).enumerate() {
                let entry = (k.value(w as usize).to_vec(), rows.row(j).as_ref().to_vec());
                self.bytes += entry.0.len() + entry.1.len();
                if let Some((ok, ov)) = self.best[g].replace(entry) {
                    self.bytes -= ok.len() + ov.len();
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        self.answers(emit_to)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.answers(emit_to)?])
    }

    fn merge_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], total_num_groups: usize) -> Result<()> {
        self.update_batch(values, group_indices, None, total_num_groups)
    }

    fn convert_to_state(&self, values: &[ArrayRef], opt_filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        Ok(vec![to_state(&values[0], opt_filter)?])
    }

    fn size(&self) -> usize {
        self.bytes + self.best.capacity() * size_of::<Option<(Vec<u8>, Vec<u8>)>>() + self.winner.capacity() * size_of::<Option<usize>>()
    }
}

/// One answer of a key-ordered column: the best value and its key as ScalarValues (NULL before the first).
#[derive(Debug)]
struct Best {
    desc: bool,
    dt: DataType,
    keys: Keys,
    best: Option<(ScalarValue, ScalarValue)>,
}

impl Accumulator for Best {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let k = (self.keys)(&values[0])?;
        let Some(i) = pick_keys(&k, self.desc) else { return Ok(()) };
        let key = ScalarValue::try_from_array(k.as_ref(), i)?;
        if self.best.as_ref().is_none_or(|(kept, _)| beats(&key, kept, self.desc)) {
            let (mut key, mut value) = (key, ScalarValue::try_from_array(values[0].as_ref(), i)?);
            key.compact();
            value.compact();
            self.best = Some((key, value));
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(match &self.best {
            Some((_, v)) => v.clone(),
            None => ScalarValue::try_from(&self.dt)?,
        })
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.best.as_ref().map_or(0, |(k, v)| k.size() + v.size())
    }
}

/// `pick` over a key array of either kind (a decimal or bytes).
fn pick_keys(k: &ArrayRef, desc: bool) -> Option<usize> {
    match k.data_type() {
        DataType::Binary => pick(k.as_binary::<i32>(), desc),
        _ => pick(k.as_primitive::<datafusion::arrow::datatypes::Decimal128Type>(), desc),
    }
}

/// A moving frame over a key-ordered column: a deque of (arrival, key, value), keeping only the rows no later one beats (of
/// equals, the first answers). A retract takes out the rows that arrived first.
#[derive(Debug)]
struct Frame {
    desc: bool,
    dt: DataType,
    keys: Keys,
    deque: VecDeque<(usize, ScalarValue, ScalarValue)>,
    arrived: usize,
    gone: usize,
}

impl Accumulator for Frame {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let k = (self.keys)(&values[0])?;
        for i in 0..k.len() {
            if k.is_null(i) {
                continue;
            }
            let key = ScalarValue::try_from_array(k.as_ref(), i)?;
            while self.deque.back().is_some_and(|(_, b, _)| beats(&key, b, self.desc)) {
                self.deque.pop_back();
            }
            let (mut key, mut value) = (key, ScalarValue::try_from_array(values[0].as_ref(), i)?);
            key.compact();
            value.compact();
            self.deque.push_back((self.arrived + i, key, value));
        }
        self.arrived += k.len();
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.gone += values[0].len();
        while self.deque.front().is_some_and(|(a, _, _)| *a < self.gone) {
            self.deque.pop_front();
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(match self.deque.front() {
            Some((_, _, v)) => v.clone(),
            None => ScalarValue::try_from(&self.dt)?,
        })
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.deque.iter().map(|(_, k, v)| k.size() + v.size()).sum::<usize>()
    }
}

/// DataFusion's accumulator of a float, each batch passed through `one_nan`: its order puts a NaN with its sign bit set
/// below every number.
#[derive(Debug)]
struct AsOneNan(Box<dyn Accumulator>);

impl Accumulator for AsOneNan {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.0.update_batch(&[one_nan(&values[0])])
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.0.retract_batch(&[one_nan(&values[0])])
    }

    fn supports_retract_batch(&self) -> bool {
        self.0.supports_retract_batch()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.0.merge_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.0.state()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.0.evaluate()
    }

    fn size(&self) -> usize {
        self.0.size() + size_of::<Self>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Float64Array, ListArray};
    use datafusion::arrow::datatypes::{Float64Type, Int64Type};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// DataFusion's collect needs a Tokio runtime.
    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(f)
    }

    fn ctx() -> SessionContext {
        let ctx = SessionContext::new();
        ctx.register_udaf(max("max"));
        ctx.register_udaf(min("min"));
        ctx
    }

    fn batches(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
        block_on(block_on(ctx.sql(sql)).unwrap().collect()).unwrap()
    }

    /// The first column of `sql`, all its batches as one array.
    fn one(ctx: &SessionContext, sql: &str) -> ArrayRef {
        let a = batches(ctx, sql).iter().map(|b| b.column(0).clone()).collect::<Vec<_>>();
        let cols: Vec<&dyn Array> = a.iter().map(|c| c.as_ref()).collect();
        datafusion::arrow::compute::concat(&cols).unwrap()
    }

    /// The key of row `i` of a value column.
    fn key_of(v: &ArrayRef, i: usize) -> ScalarValue {
        ScalarValue::try_from_array(keys(v).unwrap().as_ref(), i).unwrap()
    }

    /// The greatest (or least) key among the non-NULL rows of a value column, as its key (the first of equals).
    fn extreme_key(c: &ArrayRef, desc: bool) -> ScalarValue {
        let k = keys(c).unwrap();
        let mut best: Option<ScalarValue> = None;
        for i in (0..k.len()).filter(|&i| !k.is_null(i)) {
            let v = ScalarValue::try_from_array(k.as_ref(), i).unwrap();
            if best.as_ref().is_none_or(|b| beats(&v, b, desc)) {
                best = Some(v);
            }
        }
        best.unwrap()
    }

    #[test]
    fn an_integer_and_a_string_are_datafusions_own() {
        let ctx = ctx();
        assert_eq!(one(&ctx, "select max(x) from (values (1), (7), (3)) as t(x)").as_primitive::<Int64Type>().value(0), 7);
        assert_eq!(one(&ctx, "select min(x) from (values ('b'), ('a')) as t(x)").as_string::<i32>().value(0), "a");
    }

    #[test]
    fn a_struct_with_a_null_field_orders_the_null_greatest() {
        let ctx = ctx();
        let rows = "(named_struct('x', 1, 'y', CAST(NULL AS VARCHAR))), (named_struct('x', CAST(NULL AS BIGINT), 'y', 'b'))";
        let mx = one(&ctx, &format!("select max(v) from (values {rows}) as t(v)"));
        assert!(mx.as_struct().column(0).is_null(0), "the second, whose x is NULL");
        let mn = one(&ctx, &format!("select min(v) from (values {rows}) as t(v)"));
        assert_eq!(mn.as_struct().column(0).as_primitive::<Int64Type>().value(0), 1, "the first");
    }

    #[test]
    fn floats_with_nans_and_infinities_per_group_over_three_batches_and_four_partitions() {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
        ctx.register_udaf(max("max"));
        ctx.register_udaf(min("min"));
        let batch = |vs: &str| format!("select * from (values {vs}) as t(g, v)");
        let sql = format!(
            "select g, max(v), min(v), count(*) from ({} union all {} union all {}) as u group by g order by g",
            batch("(1, 1.0::double), (1, 4.0::double)"),
            batch("(1, 'NaN'::double), (2, 'inf'::double)"),
            batch("(2, -('NaN'::double)), (3, CAST(NULL AS DOUBLE))")
        );
        let b = batches(&ctx, &sql);
        let (mx, mn) = (b[0].column(1).as_primitive::<Float64Type>(), b[0].column(2).as_primitive::<Float64Type>());
        assert!(mx.value(0).is_nan() && mn.value(0) == 1.0, "max(1, 4, NaN) is NaN; min is 1");
        assert!(mx.value(1).is_nan() && mn.value(1) == f64::INFINITY, "max('inf', -NaN) is NaN; min is inf");
        assert!(mx.is_null(2) && mn.is_null(2), "all NULL");
    }

    #[test]
    fn a_nan_is_the_greatest_in_one_answer_and_a_frame() {
        let ctx = ctx();
        let a = one(&ctx, "select max(v) from (values (-('NaN'::double)), (5.0::double)) as t(v)");
        assert!(a.as_primitive::<Float64Type>().value(0).is_nan());
        let b = one(&ctx, "select min(v) from (values (-('NaN'::double)), (5.0::double)) as t(v)");
        assert_eq!(b.as_primitive::<Float64Type>().value(0), 5.0);
        let f = one(&ctx, "select max(v) over (order by o rows between 1 preceding and 1 following) from (values (1, 2.0::double), (2, 'NaN'::double), (3, 'inf'::double)) as t(o, v)");
        let f = f.as_primitive::<Float64Type>();
        assert!(f.value(0).is_nan() && f.value(1).is_nan() && f.value(2).is_nan(), "a frame with the NaN answers NaN");
    }

    #[test]
    fn intervals_compare_by_span() {
        let ctx = ctx();
        let vals = "(INTERVAL '1 month'), (INTERVAL '29 days'), (INTERVAL '1 day')";
        let mx = one(&ctx, &format!("select max(v) from (values {vals}) as t(v)"));
        assert_eq!(mx.as_primitive::<IntervalMonthDayNanoType>().value(0), IntervalMonthDayNano::new(1, 0, 0), "1 month is 30 days");
        assert_eq!(key_of(&mx, 0), extreme_key(&one(&ctx, &format!("select v from (values {vals}) as t(v)")), true));
        let mn = one(&ctx, "select min(v) from (values (INTERVAL '1 day'), (INTERVAL '24 hours')) as t(v)");
        assert_eq!(key_of(&mn, 0), key_of(&one(&ctx, "select INTERVAL '1 day'"), 0), "1 day = 24 hours");
    }

    #[test]
    fn nested_values_per_group_match_the_first_key_of_their_rows() {
        let ctx = ctx();
        let sql = "select g, max(v), min(v) from (values (1, make_array(1)), (1, make_array(1, CAST(NULL AS BIGINT))), (2, make_array(2)), (2, make_array(2, 0)), (3, CAST(NULL AS BIGINT[]))) as t(g, v) group by g order by g";
        let b = batches(&ctx, sql);
        let (mx, mn) = (b[0].column(1), b[0].column(2));
        let g1 = one(&ctx, "select v from (values (make_array(1)), (make_array(1, CAST(NULL AS BIGINT)))) as t(v)");
        let g2 = one(&ctx, "select v from (values (make_array(2)), (make_array(2, 0))) as t(v)");
        assert_eq!(key_of(&mx.slice(0, 1), 0), extreme_key(&g1, true));
        assert_eq!(key_of(&mn.slice(0, 1), 0), extreme_key(&g1, false));
        assert_eq!(key_of(&mx.slice(1, 1), 0), extreme_key(&g2, true));
        assert!(mx.is_null(2) && mn.is_null(2), "an all-NULL group is NULL");
    }

    #[test]
    fn a_window_over_a_frame_and_partitions_of_nested_values() {
        let ctx = ctx();
        let w = one(&ctx, "select max(v) over (partition by g order by o rows between 1 preceding and 1 following) from (values (1, 1, make_array(1)), (1, 2, make_array(1, CAST(NULL AS BIGINT))), (2, 1, make_array(5))) as t(g, o, v)");
        let want = one(&ctx, "select make_array(1, CAST(NULL AS BIGINT))");
        assert_eq!(w.len(), 3);
        assert_eq!(key_of(&w, 0), key_of(&want, 0), "[1] and [1, NULL]: the greater");
        assert_eq!(key_of(&w, 1), key_of(&want, 0));
        assert_eq!(key_of(&w, 2), key_of(&one(&ctx, "select make_array(5)"), 0), "a partition of one row");
    }

    #[test]
    fn a_filter_and_a_grouped_three_batch_merge() {
        let ctx = ctx();
        let sql = "select g, max(v) filter (where v < 9), min(v) from (select 1 as g, 3 as v union all select 1, 8 union all select 1, 9 union all select 2, 4) as t group by g order by g";
        let b = batches(&ctx, sql);
        assert_eq!(b[0].column(1).as_primitive::<Int64Type>().value(0), 8);
        assert_eq!(b[0].column(2).as_primitive::<Int64Type>().value(0), 3);
        let s = one(&ctx, "select max(v) from (values (named_struct('a', 1)), (named_struct('a', 3))) as t(v)");
        assert_eq!(s.as_struct().column(0).as_primitive::<Int64Type>().value(0), 3);
    }

    #[test]
    fn a_plain_check_of_the_nested_and_float_groups_accumulators() {
        // The nested per-group accumulator by hand: three batches, EmitTo::First in between, a filter with a NULL.
        let list = |v: &[i64]| Some(v.iter().map(|x| Some(*x)).collect::<Vec<_>>());
        let lists = |rows: Vec<Option<Vec<Option<i64>>>>| Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(rows)) as ArrayRef;
        let ty = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
        let mut nested = Nested::new(ty.clone(), ty.clone(), true, super::keys).unwrap();
        nested.update_batch(&[lists(vec![list(&[1]), None])], &[0, 1], None, 2).unwrap();
        let first = nested.evaluate(EmitTo::First(1)).unwrap();
        assert_eq!(first.as_list::<i32>().value(0).as_primitive::<Int64Type>().value(0), 1);
        nested.update_batch(&[lists(vec![list(&[2, 2]), list(&[9])])], &[0, 1], Some(&BooleanArray::from(vec![true, false])), 2).unwrap();
        assert!(nested.size() > 0);
        let rest = nested.evaluate(EmitTo::All).unwrap();
        assert_eq!(rest.len(), 2);
        // After EmitTo::First(1), the old group 1 (one NULL row) is group 0: the filter keeps [2, 2] of the batch.
        assert_eq!(rest.as_list::<i32>().value(0).as_primitive::<Int64Type>().values().to_vec(), vec![2, 2]);
        assert!(rest.is_null(1), "the new group 1's only row was filtered out");

        // Kept over floats with a filter holding a NULL: a NULL filter row is out.
        let mut kept = floats::<Float64Type>(&DataType::Float64, true, f64::NEG_INFINITY, f64::NAN);
        let v = Arc::new(Float64Array::from(vec![1.0, 9.0, 3.0])) as ArrayRef;
        let filter = BooleanArray::from(vec![Some(true), None, Some(true)]);
        let state = kept.convert_to_state(&[v.clone()], Some(&filter)).unwrap();
        assert_eq!(state[0].null_count(), 1, "the NULL filter row is NULL");
        kept.update_batch(&[v], &[0, 0, 1], None, 2).unwrap();
        let out = kept.evaluate(EmitTo::All).unwrap();
        assert_eq!(out.as_primitive::<Float64Type>().value(0), 9.0, "update_batch had no filter: the max of 1 and 9");
        assert_eq!(out.as_primitive::<Float64Type>().value(1), 3.0);
    }

    #[test]
    fn a_moving_frame_over_intervals() {
        let mut f = Frame { desc: true, dt: DataType::Decimal128(38, 0), keys: super::keys, deque: VecDeque::new(), arrived: 0, gone: 0 };
        let a = Arc::new(datafusion::arrow::array::IntervalMonthDayNanoArray::from(vec![Some(IntervalMonthDayNano::new(0, 3, 0)), None, Some(IntervalMonthDayNano::new(0, 1, 0)), Some(IntervalMonthDayNano::new(0, 2, 0))])) as ArrayRef;
        f.update_batch(&[a]).unwrap();
        let want = datafusion::arrow::array::IntervalMonthDayNanoArray::from(vec![Some(IntervalMonthDayNano::new(0, 3, 0))]);
        assert_eq!(f.evaluate().unwrap(), ScalarValue::try_from_array(&want, 0).unwrap());
        // Two rows leave (the 3 days and the NULL): the 2 days answer.
        let gone = Arc::new(datafusion::arrow::array::IntervalMonthDayNanoArray::from(vec![Some(IntervalMonthDayNano::new(0, 3, 0)), None])) as ArrayRef;
        f.retract_batch(&[gone]).unwrap();
        let want = datafusion::arrow::array::IntervalMonthDayNanoArray::from(vec![Some(IntervalMonthDayNano::new(0, 2, 0))]);
        assert_eq!(f.evaluate().unwrap(), ScalarValue::try_from_array(&want, 0).unwrap());
    }
}
