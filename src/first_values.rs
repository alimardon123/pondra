//! `first_value(x ORDER BY …)` and `last_value(x ORDER BY …)` of each group, which `arg_max`, `arg_min` and `max_by` are written
//! as (`friendly`): over keys told as numbers (`packed_sort::places`, 127 bits of them in all) a group is a number, the place of
//! its best row, and where that row's value is. DataFusion's compares boxed keys, and looks at every group there is for every
//! batch: with half a million groups that was most of the statement, and it grew with their square.
//!
//! The rows that are the best of their group in a batch are copied out of it, one for each group, and those that a later one beat
//! are let go of once they are most of what is held. The state is DataFusion's, the value, the keys and whether there is a row,
//! so either merges the other's. What isn't told as numbers, and what has no ORDER BY, is DataFusion's.
use crate::packed_sort::{placed, places, Places};
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, BooleanArray, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{interleave, take, SortOptions};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion::common::{internal_err, Result, ScalarValue};
use datafusion::functions_aggregate::first_last::{first_value_udaf, last_value_udaf};
use datafusion::logical_expr::function::{AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, EmitTo, GroupsAccumulator, ReversedUDAF, SetMonotonicity, Signature};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// DataFusion's two under their names, their groups held here where they can be.
pub(crate) fn register(ctx: &SessionContext) { [first(), last()].into_iter().for_each(|f| ctx.register_udaf(f)) }

fn over(f: &AggregateUDF) -> AggregateUDF { AggregateUDF::from(Ordered(f.clone())) }

pub(crate) fn first() -> AggregateUDF { over(&first_value_udaf()) }

pub(crate) fn last() -> AggregateUDF { over(&last_value_udaf()) }

/// `first_value` or `last_value`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Ordered(AggregateUDF);

impl AggregateUDFImpl for Ordered {
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool { keys_of(&args).is_some() || self.0.groups_accumulator_supported(args) }

    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        let Some(keys) = keys_of(&args) else { return self.0.create_groups_accumulator(args) };
        let last = match self.0.name() {
            "first_value" => false,
            "last_value" => true,
            other => return internal_err!("{other} is neither the first nor the last value"),
        };
        Ok(Box::new(Best::new(keys, last, args.ignore_nulls, args.return_field.data_type())))
    }

    fn with_beneficial_ordering(self: Arc<Self>, sorted: bool) -> Result<Option<Arc<dyn AggregateUDFImpl>>> {
        Ok(self.0.clone().with_beneficial_ordering(sorted)?.map(|f| Arc::new(Ordered(f)) as _))
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        match self.0.inner().reverse_expr() {
            ReversedUDAF::Reversed(f) => ReversedUDAF::Reversed(Arc::new(over(&f))),
            same => same,
        }
    }

    // The rest as DataFusion has it.
    fn name(&self) -> &str { self.0.name() }
    fn aliases(&self) -> &[String] { self.0.aliases() }
    fn signature(&self) -> &Signature { self.0.signature() }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.0.return_type(types) }
    fn return_field(&self, args: &[FieldRef]) -> Result<FieldRef> { self.0.return_field(args) }
    fn is_nullable(&self) -> bool { self.0.is_nullable() }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> { self.0.accumulator(args) }
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> { self.0.create_sliding_accumulator(args) }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> { self.0.state_fields(args) }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity { self.0.order_sensitivity() }
    fn simplify(&self) -> Option<AggregateFunctionSimplification> { self.0.simplify() }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> { self.0.coerce_types(types) }
    fn default_value(&self, t: &DataType) -> Result<ScalarValue> { self.0.default_value(t) }
    fn supports_null_handling_clause(&self) -> bool { self.0.supports_null_handling_clause() }
    fn supports_within_group_clause(&self) -> bool { self.0.supports_within_group_clause() }
    fn documentation(&self) -> Option<&Documentation> { self.0.documentation() }
    fn set_monotonicity(&self, t: &DataType) -> SetMonotonicity { self.0.inner().set_monotonicity(t) }
}

/// One key of the ORDER BY as a part of a row's number: a bit for a NULL, and as many as its type has above its least place.
#[derive(Debug, Clone)]
struct Key {
    of: DataType,
    places: Places,
    least: u64,
    bits: u32,
    options: SortOptions,
}

/// The ORDER BY's keys, where all of them make one number below `NONE`.
fn keys_of(args: &AccumulatorArgs) -> Option<Vec<Key>> {
    let key = |k: &datafusion::physical_expr::PhysicalSortExpr| {
        let of = k.expr.data_type(args.schema).ok()?;
        let bits = match &of {
            DataType::Decimal128(..=18, _) => 64,
            DataType::Decimal128(..) => return None,
            t => 8 * t.primitive_width()? as u32,
        };
        let least = if of.is_unsigned_integer() { 0 } else { (1 << 63) - (1 << (bits - 1)) };
        Some(Key { places: places(&of)?, of, least, bits, options: k.options })
    };
    let keys = args.order_bys.iter().map(key).collect::<Option<Vec<_>>>()?;
    (!keys.is_empty() && keys.iter().map(|k| k.bits + 1).sum::<u32>() < u128::BITS).then_some(keys)
}

impl Key {
    /// Adds each of `values`' places to the numbers of their rows, the least first in the order.
    fn add(&self, values: &ArrayRef, told: &mut Vec<u64>, rows: &mut [u128]) -> Result<()> {
        told.clear();
        if values.data_type() != &self.of || !(self.places)(values, told) {
            return internal_err!("a key's place is past 64 bits");
        }
        let (valued, null) = if self.options.nulls_first { (1, 0) } else { (0, 1 << self.bits) };
        let turned = if self.options.descending { (1 << self.bits) - 1 } else { 0 };
        for (i, (row, place)) in rows.iter_mut().zip(told).enumerate() {
            let own = if values.is_valid(i) { valued << self.bits | (u128::from(*place - self.least) ^ turned) } else { null };
            *row = *row << (self.bits + 1) | own;
        }
        Ok(())
    }

    /// The key's values out of the rows' numbers, `above` the bits of those after it; NULL where there is no row.
    fn values(&self, rows: &[u128], above: u32) -> Result<ArrayRef> {
        let turned = if self.options.descending { (1 << self.bits) - 1 } else { 0 };
        let place = |row: &u128| {
            let own = row >> above;
            let valued = (own >> self.bits & 1 == 1) == self.options.nulls_first;
            (*row != NONE && valued).then(|| ((own & ((1 << self.bits) - 1)) ^ turned) as u64 + self.least)
        };
        Ok(placed(&self.of, rows.iter().map(place))?)
    }
}

/// The number of a group that has no row yet: greater than any row's.
const NONE: u128 = u128::MAX;

/// Each group's best row: its number, and where its value is among those held.
struct Best {
    keys: Vec<Key>,
    /// The bits a row's number takes, all turned round where the last row is the best.
    turned: u128,
    ignore_nulls: bool,
    rows: Vec<u128>,
    at: Vec<(u32, u32)>,
    /// A NULL, and then the best rows' values of each batch.
    held: Vec<ArrayRef>,
    lens: usize,
    bytes: usize,
}

/// The pieces of values held at most, and the values beaten ones may add up to beside a group each.
const PIECES: usize = 1024;
const SPARE: usize = 16 * 1024;

impl Best {
    fn new(keys: Vec<Key>, last: bool, ignore_nulls: bool, of: &DataType) -> Self {
        let bits = keys.iter().map(|k| k.bits + 1).sum::<u32>();
        let turned = if last { (1 << bits) - 1 } else { 0 };
        Best { keys, turned, ignore_nulls, rows: vec![], at: vec![], held: vec![new_null_array(of, 1)], lens: 0, bytes: 0 }
    }

    /// Takes in rows, with their keys and groups: those for which `some` is true, or all.
    fn take(&mut self, values: &ArrayRef, keys: &[ArrayRef], groups: &[usize], some: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.rows.resize(total, NONE);
        self.at.resize(total, (0, 0));
        let (mut numbers, mut told) = (vec![0; groups.len()], vec![]);
        for (key, values) in self.keys.iter().zip(keys) {
            key.add(values, &mut told, &mut numbers)?;
        }
        let (piece, mut best) = (self.held.len() as u32, Vec::<u32>::new());
        let counts = |row: usize| some.is_none_or(|some| some.is_valid(row) && some.value(row)) && !(self.ignore_nulls && values.is_null(row));
        for (row, (number, group)) in numbers.iter().zip(groups).enumerate() {
            let number = number ^ self.turned;
            if number >= self.rows[*group] || !counts(row) {
                continue;
            }
            self.rows[*group] = number;
            match self.at[*group] {
                (of, n) if of == piece => best[n as usize] = row as u32, // (the best of this batch so far)
                _ => {
                    self.at[*group] = (piece, best.len() as u32);
                    best.push(row as u32);
                }
            }
        }
        if !best.is_empty() {
            self.lens += best.len();
            self.hold(take(values, &UInt32Array::from(best), None)?);
        }
        if self.lens > 2 * total + SPARE || self.held.len() > PIECES {
            let all = self.values(total)?;
            self.held.truncate(1);
            (self.lens, self.bytes) = (total, 0);
            self.hold(all);
            (0..).zip(&mut self.at).for_each(|(n, at)| *at = (1, n));
        }
        Ok(())
    }

    /// Holds a piece of values, without what else its buffers hold.
    fn hold(&mut self, piece: ArrayRef) {
        let schema = Arc::new(Schema::new(vec![Field::new("v", piece.data_type().clone(), true)]));
        let piece = match RecordBatch::try_new(schema, vec![Arc::clone(&piece)]) {
            Ok(b) => crate::answer::compact(b).column(0).clone(),
            Err(_) => piece,
        };
        self.bytes += piece.get_array_memory_size();
        self.held.push(piece);
    }

    /// The first `n` groups' values, NULL where a group has no row.
    fn values(&self, n: usize) -> Result<ArrayRef> {
        let held = self.held.iter().map(|a| a.as_ref()).collect::<Vec<_>>();
        let at = self.at[..n].iter().map(|(piece, row)| (*piece as usize, *row as usize)).collect::<Vec<_>>();
        Ok(interleave(&held, &at)?)
    }

    /// The groups `emit_to` says: their values, and their rows' numbers. They are held no longer.
    fn given(&mut self, emit_to: EmitTo) -> Result<(ArrayRef, Vec<u128>)> {
        let n = match emit_to {
            EmitTo::All => self.rows.len(),
            EmitTo::First(n) => n,
        };
        let values = self.values(n)?;
        self.at.drain(..n);
        if self.at.is_empty() {
            self.held.truncate(1);
            (self.lens, self.bytes) = (0, 0);
        }
        Ok((values, emit_to.take_needed(&mut self.rows)))
    }
}

impl GroupsAccumulator for Best {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> { self.take(&values[0], &values[1..], groups, filter, total) }

    fn merge_batch(&mut self, state: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        let [values, keys @ .., some] = state else { return internal_err!("a first value's state is a value, its keys and whether there is one") };
        self.take(values, keys, groups, Some(some.as_boolean()), total)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> { Ok(self.given(emit_to)?.0) }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let (values, mut rows) = self.given(emit_to)?;
        let some = BooleanArray::from_iter(rows.iter().map(|row| Some(*row != NONE)));
        rows.iter_mut().filter(|row| **row != NONE).for_each(|row| *row ^= self.turned);
        let mut above = self.keys.iter().map(|k| k.bits + 1).sum::<u32>();
        let mut state = vec![values];
        for key in &self.keys {
            above -= key.bits + 1;
            state.push(key.values(&rows, above)?);
        }
        state.push(Arc::new(some));
        Ok(state)
    }

    // (where rows are about a group each, they are sent on as they are)
    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        let some = match filter {
            Some(f) => f.iter().map(|f| Some(f == Some(true))).collect(),
            None => BooleanArray::from(vec![true; values[0].len()]),
        };
        Ok(values.iter().cloned().chain([Arc::new(some) as ArrayRef]).collect())
    }

    fn size(&self) -> usize { self.rows.capacity() * size_of::<u128>() + self.at.capacity() * size_of::<(u32, u32)>() + self.held.capacity() * size_of::<ArrayRef>() + self.bytes }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Float64Array, Int16Array, Int64Array, ListArray, StringViewArray};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionConfig;

    /// `t` with `rows` rows in batches of `batch`: `g` (about a third as many groups), `f` (both zeros, NaNs and infinities among
    /// others), `n`, `d` (a DATE) and `m` (a DECIMAL) that tie, `id` that doesn't, and the values `s` (texts of any length), `v` and `l`;
    /// all but `id` a tenth NULL.
    fn table(rows: usize, batch: usize) -> MemTable {
        let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
        let mut next = move |of: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % of
        };
        let mut some = |of: u64| (0..rows).map(|_| (next(10) > 0).then(|| next(of) as i64)).collect::<Vec<Option<i64>>>();
        const FLOATS: [f64; 8] = [f64::NAN, -f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, -0.0, 1.5, -2.5];
        let (g, v) = (some(rows as u64 / 3), some(1000));
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("g", Arc::new(Int64Array::from(g))),
            ("f", Arc::new(some(8).into_iter().map(|v| v.map(|v| FLOATS[v as usize])).collect::<Float64Array>())),
            ("n", Arc::new(some(5).into_iter().map(|v| v.map(|v| v as i16 - 2)).collect::<Int16Array>())),
            ("d", Arc::new(some(9).into_iter().map(|v| v.map(|v| v as i32 * 5000 - 20_000)).collect::<Date32Array>())),
            ("m", Arc::new(some(7).into_iter().map(|v| v.map(|v| i128::from(v) - 3)).collect::<Decimal128Array>().with_precision_and_scale(12, 2).unwrap())),
            ("id", Arc::new(Int64Array::from_iter_values((0..rows as i64).map(|i| i * 7919 % 1_000_003)))),
            ("s", Arc::new(StringViewArray::from_iter(v.iter().map(|v| v.map(|v| "x".repeat(v as usize % 40) + &v.to_string()))))),
            ("v", Arc::new(Int64Array::from(v.clone()))),
            ("l", Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(v.iter().map(|v| v.map(|v| vec![Some(v), None]))))),
        ];
        let all = RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, c)| (n, c, true))).unwrap();
        MemTable::try_new(all.schema(), vec![(0..rows).step_by(batch).map(|at| all.slice(at, batch.min(rows - at))).collect()]).unwrap()
    }

    /// `sql`'s rows, in a session with this module's functions or DataFusion's, over `parts` partitions.
    async fn rows(sql: &str, ours: bool, size: (usize, usize), parts: usize) -> Vec<String> {
        let config = SessionConfig::new().with_target_partitions(parts).with_batch_size(size.1);
        let ctx = SessionContext::new_with_config(config);
        if ours {
            register(&ctx);
        }
        ctx.register_table("t", Arc::new(table(size.0, size.1))).unwrap();
        let mut out = vec![];
        for b in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
            out.extend((0..b.num_rows()).map(|r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join("|")));
        }
        out
    }

    /// Every key and value, ties too, first and last, with NULLs first and last, a FILTER, IGNORE NULLS and two keys, beside other
    /// aggregates: DataFusion's answers, whole and from partial states.
    #[tokio::test]
    async fn the_answers_are_datafusions() {
        let calls = [
            "first_value(s ORDER BY n)", "last_value(s ORDER BY n)", "first_value(v ORDER BY f DESC NULLS LAST)", "last_value(l ORDER BY m DESC NULLS FIRST)", "first_value(l ORDER BY d DESC)",
            "first_value(v ORDER BY id DESC) FILTER (WHERE v % 3 = 0)", "first_value(s ORDER BY n DESC, d NULLS FIRST)", "last_value(s ORDER BY d, n DESC, m)", "first_value(v ORDER BY id) IGNORE NULLS",
            "first_value(id ORDER BY n, d)", "count(*)", "max(v)",
        ];
        let list = calls.join(", ");
        for size in [(30_000, 8192), (700, 7), (40_000, 100)] {
            // (one partition: rows that tie come in one order)
            let sql = format!("SELECT g, {list} FROM t GROUP BY g ORDER BY g");
            assert!(rows(&sql, true, size, 1).await == rows(&sql, false, size, 1).await, "{size:?}");
            // (sorted by the group: groups are given out as they end; and in partial states, over keys that don't tie)
            let sql = format!("SELECT g, {list} FROM (SELECT * FROM t ORDER BY g, id) GROUP BY g ORDER BY g");
            assert!(rows(&sql, true, size, 1).await == rows(&sql, false, size, 1).await, "{size:?}, sorted");
            let sql = "SELECT g, first_value(s ORDER BY n, id), last_value(l ORDER BY m, id), first_value(f ORDER BY f, id), last_value(d ORDER BY d DESC, id) FILTER (WHERE n > 0) FROM (SELECT * FROM t UNION ALL SELECT * FROM t WHERE id % 2 = 0) GROUP BY g ORDER BY g";
            assert!(rows(sql, true, size, 4).await == rows(sql, false, size, 4).await, "{size:?}, in parts");
        }
    }
}
