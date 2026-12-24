//! `mode(x)` (`spark_mode` in the engine): the most frequent value. Each value is counted once for each group in one table of all
//! the groups' values, found by its key as DataFusion's GROUP BY finds a group: some tens of bytes a value, where a value of
//! its own in a map of each group's took hundreds.

use std::cmp::Ordering;
use std::mem::{size_of_val, take as taken};
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::{make_comparator, new_empty_array, Array, ArrayRef, AsArray, BooleanArray, Int64Array, ListArray, RecordBatch, UInt32Array};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::{cast, concat, take, SortOptions};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, Schema, UInt32Type};
use datafusion::common::{plan_err, HashMap, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{format_state_name, AggregateOrderSensitivity};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility};
use datafusion::physical_plan::aggregates::group_values::{new_group_values, GroupValues};
use datafusion::physical_plan::aggregates::order::GroupOrdering;

use crate::sql_order::{keyed, order_key};

/// `mode(x)` as `spark_mode`, Spark's and DuckDB's (`friendly` names Pondra's SQL's `mode` this, and `list_mode` is it:
/// `duck_list_aggs`; a build without Spark SQL has it too): the most frequent value of the group, NULLs passed over (NULL where there is none);
/// a tie goes to the smallest of the tied values, as Spark's `mode(x, true)` picks (its `mode(x)` may pick any of them, so
/// this one is an answer it may give too). Spark's `mode() WITHIN GROUP (ORDER BY x [DESC])` too: x is its value, and a
/// tie goes to the largest with DESC (the order is read, not sorted by: `order_sensitivity`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Mode {
    signature: Signature,
}

pub(crate) fn mode() -> AggregateUDF { AggregateUDF::new_from_impl(Mode { signature: Signature::user_defined(Volatility::Immutable) }) }

/// A type's name in a message: the session's language's (`set::type_name`), where there is a lake and so a session.
#[cfg(feature = "lake")]
fn type_name(t: &DataType) -> String { crate::set::type_name(t) }

#[cfg(not(feature = "lake"))]
fn type_name(t: &DataType) -> String { crate::type_names::name(t) }

fn largest(args: &AccumulatorArgs) -> bool { args.order_bys.first().is_some_and(|o| o.options.descending) }

fn list(t: &DataType) -> DataType { DataType::List(Arc::new(Field::new_list_field(t.clone(), true))) }

impl AggregateUDFImpl for Mode {
    fn name(&self) -> &str { "spark_mode" }
    fn signature(&self) -> &Signature { &self.signature }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x] => Ok(vec![x.clone()]),
            [x, DataType::Boolean | DataType::Null] => Ok(vec![x.clone(), DataType::Boolean]), // (Spark's `deterministic`: the smallest of a tie either way)
            [_, d] => plan_err!("mode(x, deterministic): deterministic is a boolean, not {}", type_name(d)),
            _ => plan_err!("mode takes 1 or 2 arguments: mode(x[, deterministic])"),
        }
    }
    fn return_field(&self, args: &[FieldRef]) -> Result<FieldRef> { pondra_base::extremes::of_its_kind(self, args) }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[0].clone()) }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(One { few: Counts::new(&args), many: None }))
    }
    // (a window's frame that rows leave)
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> { Ok(Box::new(Counts::new(&args))) }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool { key_type(&args.expr_fields[0]).is_ok_and(|t| !t.is_nested()) }
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(Modes { met: Met::new(&args.expr_fields[0], largest(&args), true)?, groups: 0 }))
    }
    fn supports_within_group_clause(&self) -> bool { true }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity { AggregateOrderSensitivity::Insensitive }
    // (the state is the values seen and how often, as two lists)
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let state = |name: &str, of: &DataType| Arc::new(Field::new(format_state_name(args.name, name), list(of), true));
        Ok(vec![state("values", args.return_field.data_type()), state("counts", &DataType::Int64)])
    }
}

/// The type of the keys a value of `field` is counted by.
fn key_type(field: &Field) -> Result<DataType> { Ok(order_key(field, &new_empty_array(field.data_type()))?.data_type().clone()) }

/// Values to count, none of them NULL: each one's group, and how many times it is there.
struct Rows {
    values: ArrayRef,
    groups: Option<UInt32Array>,
    times: Option<Int64Array>,
}

impl Rows {
    /// The rows of `values` that hold one and that `filter` keeps.
    fn of(values: &ArrayRef, groups: Option<&[usize]>, filter: Option<&BooleanArray>) -> Result<Rows> {
        let group = |g: &usize| *g as u32;
        let nulls = values.logical_nulls().filter(|n| n.null_count() > 0);
        if nulls.is_none() && filter.is_none() {
            return Ok(Rows { values: values.clone(), groups: groups.map(|g| UInt32Array::from_iter_values(g.iter().map(group))), times: None });
        }
        let kept = |r: &usize| nulls.as_ref().is_none_or(|n| n.is_valid(*r)) && filter.is_none_or(|f| f.is_valid(*r) && f.value(*r));
        let rows = UInt32Array::from_iter_values((0..values.len()).filter(kept).map(|r| r as u32));
        let groups = groups.map(|g| UInt32Array::from_iter_values(rows.values().iter().map(|&r| group(&g[r as usize]))));
        Ok(Rows { values: take(values, &rows, None)?, groups, times: None })
    }

    /// Those of a state: each row's list of values, and its list of how often each was met.
    fn of_state(state: &[ArrayRef], groups: Option<&[usize]>, filter: Option<&BooleanArray>) -> Result<Rows> {
        let (values, times): (&ListArray, &ListArray) = (state[0].as_list(), state[1].as_list());
        let (mut at, mut times_at, mut of) = (vec![], vec![], vec![]);
        for r in (0..values.len()).filter(|&r| values.is_valid(r) && filter.is_none_or(|f| f.is_valid(r) && f.value(r))) {
            let ends = |l: &ListArray| l.value_offsets()[r] as u32..l.value_offsets()[r + 1] as u32;
            at.extend(ends(values));
            times_at.extend(ends(times));
            of.resize(at.len(), groups.map_or(0, |g| g[r] as u32));
        }
        let times = take(times.values(), &UInt32Array::from(times_at), None)?;
        Ok(Rows { values: take(values.values(), &UInt32Array::from(at), None)?, groups: groups.map(|_| of.into()), times: Some(times.as_primitive::<Int64Type>().clone()) })
    }
}

/// The values met, each once for its group, and how often each was.
struct Met {
    field: FieldRef,
    grouped: bool,
    /// By a value's group and its key (`sql_order::order_key`: `1 month` and `30 days` are one value, as are `0.0` and `-0.0`);
    /// by its key alone where there is one group.
    /// (A lock for the type's sake, an accumulator must be `Sync`: none but its owner asks.)
    found: Mutex<Box<dyn GroupValues>>,
    counts: Vec<i64>,
    /// The first value met of each key, in the order of `counts`, where a value may be written otherwise than its key.
    firsts: Option<Vec<ArrayRef>>,
    firsts_size: usize,
    /// Which one of `counts` each row of the last batch is.
    ids: Vec<usize>,
    /// Which way a value beats another met as often.
    beats: Ordering,
}

/// All of `Met`'s, taken out: a value a row.
struct Out {
    groups: Option<UInt32Array>,
    keys: ArrayRef,
    values: ArrayRef,
    counts: Vec<i64>,
}

impl Met {
    fn new(field: &FieldRef, largest: bool, grouped: bool) -> Result<Met> {
        let firsts = (keyed(field) || field.data_type().is_floating()).then(Vec::new);
        let beats = if largest { Ordering::Greater } else { Ordering::Less };
        Ok(Met { field: field.clone(), grouped, found: Mutex::new(Met::table(field, grouped)?), counts: vec![], firsts, firsts_size: 0, ids: vec![], beats })
    }

    fn table(field: &Field, grouped: bool) -> Result<Box<dyn GroupValues>> {
        let group = grouped.then(|| Field::new("group", DataType::UInt32, false));
        let columns: Vec<Field> = group.into_iter().chain([Field::new("key", key_type(field)?, true)]).collect();
        new_group_values(Arc::new(Schema::new(columns)), &GroupOrdering::None)
    }

    /// Counts `rows`; their keys.
    fn add(&mut self, rows: &Rows) -> Result<ArrayRef> {
        let keys = order_key(&self.field, &rows.values)?;
        let columns: Vec<ArrayRef> = rows.groups.iter().map(|g| Arc::new(g.clone()) as ArrayRef).chain([keys.clone()]).collect();
        let found = self.found.get_mut().unwrap_or_else(PoisonError::into_inner);
        found.intern(&columns, &mut self.ids)?;
        let before = self.counts.len();
        self.counts.resize(found.len(), 0);
        if let Some(firsts) = self.firsts.as_mut().filter(|_| self.counts.len() > before) {
            let mut first = vec![0_u32; self.counts.len() - before]; // (each new one's first row)
            self.ids.iter().enumerate().rev().filter(|(_, &id)| id >= before).for_each(|(r, &id)| first[id - before] = r as u32);
            let first = own(take(&rows.values, &UInt32Array::from(first), None)?)?;
            self.firsts_size += first.get_array_memory_size();
            firsts.push(first);
            // (a window that grows a row at a time adds one: those few are kept in one array, each copied ten times at most)
            while let [.., a, b] = firsts.as_slice() {
                if b.len() > 512 || a.len() > 2 * b.len() {
                    break;
                }
                let both = concat(&[a, b])?;
                self.firsts_size = self.firsts_size + both.get_array_memory_size() - a.get_array_memory_size() - b.get_array_memory_size();
                firsts.truncate(firsts.len() - 2);
                firsts.push(both);
            }
        }
        match &rows.times {
            None => self.ids.iter().for_each(|&id| self.counts[id] += 1),
            Some(times) => self.ids.iter().zip(times.values()).for_each(|(&id, n)| self.counts[id] += n),
        }
        Ok(keys)
    }

    /// The value of `counts[id]` as it was first met, where that isn't its key alone.
    fn first(&self, mut id: usize) -> Option<ArrayRef> {
        self.firsts.iter().flatten().find_map(|f| match id.checked_sub(f.len()) {
            None => Some(f.slice(id, 1)),
            Some(past) => {
                id = past;
                None
            }
        })
    }

    fn out(&mut self) -> Result<Out> {
        let found = self.found.get_mut().unwrap_or_else(PoisonError::into_inner);
        let mut found = std::mem::replace(found, Met::table(&self.field, self.grouped)?);
        let counts = taken(&mut self.counts);
        let (keys, groups) = match counts.is_empty() {
            true => (new_empty_array(&key_type(&self.field)?), None),
            false => {
                let mut columns = found.emit(EmitTo::All)?;
                (columns.pop().expect("a key"), columns.pop().map(|g| g.as_primitive::<UInt32Type>().clone()))
            }
        };
        self.firsts_size = 0;
        let values = match self.firsts.as_mut().map(taken) {
            Some(firsts) if !firsts.is_empty() => concat(&firsts.iter().map(|f| f.as_ref()).collect::<Vec<_>>())?,
            _ if keys.is_empty() => new_empty_array(self.field.data_type()), // (its keys may be of a type none of its values is read from)
            _ if keys.data_type() == self.field.data_type() => keys.clone(),
            _ => cast(&keys, self.field.data_type())?,
        };
        Ok(Out { groups: groups.or_else(|| self.grouped.then(|| UInt32Array::from(Vec::<u32>::new()))), keys, values, counts })
    }

    fn size(&self) -> usize {
        self.found.lock().unwrap_or_else(PoisonError::into_inner).size() + self.counts.capacity() * size_of::<i64>() + self.ids.capacity() * size_of::<usize>() + self.firsts_size
    }
}

/// `a` with none of another's bytes held: a text's of a page it is a few rows of.
fn own(a: ArrayRef) -> Result<ArrayRef> { Ok(crate::answer::compact(RecordBatch::try_from_iter([("value", a)])?).column(0).clone()) }

/// `n` values, which a state's lists count in an i32.
fn countable(n: usize) -> Result<i32> {
    i32::try_from(n).map_err(|_| crate::codes::for_datafusion(crate::codes::coded("54000", format!("mode: {n} different values are more than a state holds"))))
}

/// `values`, `ends` telling where each row's end, as a list a row.
fn lists(values: ArrayRef, ends: Vec<i32>) -> ArrayRef {
    Arc::new(ListArray::new(Arc::new(Field::new_list_field(values.data_type().clone(), true)), OffsetBuffer::new(ends.into()), values, None))
}

/// The values one group counts in a map of its own (`Counts`): a window over many small partitions makes a `One` for each, and
/// a table costs more to make than so few rows to count.
const FEW: usize = 16;

/// The mode of one group: its values counted in a map, and in a table once they may be more than `FEW`.
#[derive(Debug)]
struct One {
    few: Counts,
    many: Option<Box<Many>>, // (a pointer: a window over many small partitions makes as many of these)
}

impl One {
    /// Counts `rows` more rows: by `few` in the map, or, where that may take too many, `rest` in the table.
    fn add(&mut self, rows: usize, few: impl FnOnce(&mut Counts) -> Result<()>, rest: impl FnOnce() -> Result<Rows>) -> Result<()> {
        if self.many.is_none() {
            if self.few.counts.len() + rows <= FEW || key_type(&self.few.field)?.is_nested() {
                return few(&mut self.few); // (few, or of a type no table of values takes)
            }
            let mut many = Box::new(Many { met: Met::new(&self.few.field, self.few.largest, false)?, best: None });
            let state = self.few.state()?.iter().map(|s| s.to_array()).collect::<Result<Vec<_>>>()?;
            many.add(&Rows::of_state(&state, None, None)?)?;
            self.few.counts = HashMap::new();
            self.many = Some(many);
        }
        self.many.as_mut().expect("made just now").add(&rest()?)
    }
}

impl Accumulator for One {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.add(values[0].len(), |few| few.update_batch(values), || Rows::of(&values[0], None, None)) }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.add(states[0].as_list::<i32>().values().len(), |few| few.merge_batch(states), || Rows::of_state(states, None, None))
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let Some(mut many) = self.many.take() else { return self.few.state() };
        let out = many.met.out()?;
        let ends = vec![0, countable(out.counts.len())?];
        let one = |values: ArrayRef| ScalarValue::List(Arc::new(lists(values, ends.clone()).as_list::<i32>().clone()));
        Ok(vec![one(out.values), one(Arc::new(Int64Array::from(out.counts)))])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        match self.many.as_ref().and_then(|m| m.best.as_ref()) {
            Some(b) => ScalarValue::try_from_array(&b.value, 0),
            None => self.few.evaluate(),
        }
    }
    fn size(&self) -> usize { size_of_val(self) + self.few.size() + self.many.as_ref().map_or(0, |m| m.met.size()) }
}

/// One group's values in a table, and the most frequent of them so far.
struct Many {
    met: Met,
    best: Option<Best>,
}

/// The most frequent value so far: which one of `Met::counts` it is, its key and itself, each in an array of one.
struct Best {
    id: usize,
    key: ArrayRef,
    value: ArrayRef,
}

impl std::fmt::Debug for Many {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.debug_struct("Many").field("values", &self.met.counts.len()).finish() }
}

impl Many {
    fn add(&mut self, rows: &Rows) -> Result<()> {
        if rows.values.is_empty() {
            return Ok(());
        }
        let keys = self.met.add(rows)?;
        let (ids, counts, beats) = (&self.met.ids, &self.met.counts, self.met.beats);
        // (a count only grows, so the best is the best so far or one of these rows')
        let among = make_comparator(&keys, &keys, SortOptions::default())?;
        let before = self.best.as_ref().map(|b| make_comparator(&keys, &b.key, SortOptions::default())).transpose()?;
        let (mut most, mut id) = self.best.as_ref().map_or((0, usize::MAX), |b| (counts[b.id], b.id));
        let mut at = None;
        for (r, &i) in ids.iter().enumerate() {
            let count = counts[i];
            let tie = |at: Option<usize>| at.map_or_else(|| before.as_ref().map(|c| c(r, 0)), |a| Some(among(r, a)));
            if i != id && (count > most || (count == most && tie(at) == Some(beats))) {
                (most, id, at) = (count, i, Some(r));
            }
        }
        if let Some(r) = at {
            let one = |a: &ArrayRef| own(take(a, &UInt32Array::from(vec![r as u32]), None)?);
            let value = self.met.first(id).map_or_else(|| one(&rows.values), own)?;
            self.best = Some(Best { id, key: one(&keys)?, value });
        }
        Ok(())
    }
}

/// The mode of each of many groups.
struct Modes {
    met: Met,
    groups: usize,
}

impl Modes {
    /// The values of the groups given out, and how many groups those are; the others are numbered from 0 again.
    fn out(&mut self, emit: EmitTo) -> Result<(usize, UInt32Array, Out)> {
        let mut out = self.met.out()?;
        let mut groups = out.groups.take().expect("grouped");
        let n = match emit {
            EmitTo::All => self.groups,
            EmitTo::First(n) => n,
        };
        self.groups -= n;
        if self.groups > 0 {
            let side = |later: bool| UInt32Array::from_iter_values((0..groups.len() as u32).filter(|&i| (groups.value(i as usize) as usize >= n) == later));
            let (now, later) = (side(false), side(true));
            let counts = |rows: &UInt32Array| rows.values().iter().map(|&i| out.counts[i as usize]).collect::<Vec<i64>>();
            let of = UInt32Array::from_iter_values(later.values().iter().map(|&i| groups.value(i as usize) - n as u32));
            self.met.add(&Rows { values: take(&out.values, &later, None)?, groups: Some(of), times: Some(counts(&later).into()) })?;
            groups = take(&groups, &now, None)?.as_primitive::<UInt32Type>().clone();
            out = Out { groups: None, keys: take(&out.keys, &now, None)?, values: take(&out.values, &now, None)?, counts: counts(&now) };
        }
        Ok((n, groups, out))
    }
}

impl GroupsAccumulator for Modes {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.groups = total;
        self.met.add(&Rows::of(&values[0], Some(groups), filter)?).map(|_| ())
    }

    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.groups = total;
        self.met.add(&Rows::of_state(states, Some(groups), None)?).map(|_| ())
    }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        let (n, groups, out) = self.out(emit)?;
        let by_key = make_comparator(&out.keys, &out.keys, SortOptions::default())?;
        let mut best: Vec<Option<u32>> = vec![None; n];
        for (i, &g) in groups.values().iter().enumerate() {
            let best = &mut best[g as usize];
            let wins = best.is_none_or(|b| {
                let (count, most) = (out.counts[i], out.counts[b as usize]);
                count > most || (count == most && by_key(i, b as usize) == self.met.beats)
            });
            if wins {
                *best = Some(i as u32);
            }
        }
        Ok(take(&out.values, &UInt32Array::from(best), None)?)
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        let (n, groups, out) = self.out(emit)?;
        // (each group's values together: how many it has, then where the next of each goes)
        countable(groups.len())?;
        let mut ends = vec![0_i32; n + 1];
        groups.values().iter().for_each(|&g| ends[g as usize + 1] += 1);
        (0..n).for_each(|g| ends[g + 1] += ends[g]);
        let (mut next, mut rows) = (ends.clone(), vec![0_u32; groups.len()]);
        for (i, &g) in groups.values().iter().enumerate() {
            rows[next[g as usize] as usize] = i as u32;
            next[g as usize] += 1;
        }
        let counts = Int64Array::from_iter_values(rows.iter().map(|&i| out.counts[i as usize]));
        Ok(vec![lists(take(&out.values, &UInt32Array::from(rows), None)?, ends.clone()), lists(Arc::new(counts), ends)])
    }

    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        let each: Vec<usize> = (0..values[0].len()).collect();
        let rows = Rows::of(&values[0], Some(&each), filter)?;
        let mut ends = vec![0_i32; each.len() + 1];
        rows.groups.iter().flat_map(|g| g.values()).for_each(|&r| ends[r as usize + 1] = 1);
        (0..each.len()).for_each(|r| ends[r + 1] += ends[r]);
        let ones = Int64Array::from(vec![1; rows.values.len()]);
        Ok(vec![lists(rows.values, ends.clone()), lists(Arc::new(ones), ends)])
    }

    fn size(&self) -> usize { size_of_val(self) + self.met.size() }
}

/// Each value seen and how often, by its key (`sql_order::order_key` of `field`: `1 month` and `30 days` are one value, as are
/// `0.0` and `-0.0`), with the first value seen of the key; `largest`: whether a tie goes to the largest (WITHIN GROUP's DESC),
/// else the smallest, by the keys. For a frame that rows leave, a few rows, and a type `Met` doesn't take.
#[derive(Debug)]
struct Counts {
    of: DataType,
    field: FieldRef,
    counts: HashMap<ScalarValue, (ScalarValue, i64)>,
    largest: bool,
}

impl Counts {
    fn new(args: &AccumulatorArgs) -> Counts {
        Counts { of: args.return_field.data_type().clone(), field: args.expr_fields[0].clone(), counts: HashMap::new(), largest: largest(args) }
    }

    /// Takes `times(r)` off the count of each non-NULL value of `values` at row `r`, under the row's key; a count at 0 goes.
    fn take(&mut self, values: &ArrayRef, times: impl Fn(usize) -> i64) -> Result<()> {
        let keys = order_key(&self.field, values)?;
        for r in (0..values.len()).filter(|&r| !values.is_null(r)) {
            let key = ScalarValue::try_from_array(&keys, r)?;
            let gone = match self.counts.get_mut(&key) {
                Some((_, count)) => {
                    *count -= times(r);
                    *count <= 0
                }
                None => false,
            };
            if gone {
                self.counts.remove(&key);
            }
        }
        Ok(())
    }

    /// Adds `times(r)` to the count of each non-NULL value of `values` at row `r`, under the row's key.
    fn add(&mut self, values: &ArrayRef, times: impl Fn(usize) -> i64) -> Result<()> {
        let keys = order_key(&self.field, values)?;
        let same = Arc::ptr_eq(&keys, values); // (a key that is the value is not held twice)
        for r in (0..values.len()).filter(|&r| !values.is_null(r)) {
            let key = ScalarValue::try_from_array(&keys, r)?;
            let n = times(r);
            if let Some((_, count)) = self.counts.get_mut(&key) {
                *count += n;
            } else {
                let value = if same { key.clone() } else { ScalarValue::try_from_array(values, r)? };
                self.counts.insert(key, (value, n));
            }
        }
        Ok(())
    }
}

impl Accumulator for Counts {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], |_| 1)
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.take(&values[0], |_| 1)
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (values, counts): (&ListArray, &ListArray) = (states[0].as_list::<i32>(), states[1].as_list::<i32>());
        for r in (0..values.len()).filter(|&r| !values.is_null(r)) {
            let (v, c) = (values.value(r), counts.value(r));
            let c = c.as_primitive::<Int64Type>();
            self.add(&v, |i| c.value(i))?;
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (values, counts): (Vec<_>, Vec<_>) = self.counts.values().map(|(v, c)| (v.clone(), ScalarValue::Int64(Some(*c)))).unzip();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&values, &self.of)),
            ScalarValue::List(ScalarValue::new_list_nullable(&counts, &DataType::Int64)),
        ])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let most = self.counts.values().map(|(_, c)| *c).max();
        let tied = self.counts.iter().filter(|(_, (_, c))| Some(*c) == most).map(|(key, (value, _))| (key, value));
        let order = |a: &(&ScalarValue, &ScalarValue), b: &(&ScalarValue, &ScalarValue)| a.0.partial_cmp(b.0).unwrap_or(Ordering::Equal);
        match if self.largest { tied.max_by(order) } else { tied.min_by(order) } {
            Some((_, value)) => Ok(value.clone()),
            None => ScalarValue::try_from(&self.of),
        }
    }
    fn size(&self) -> usize {
        size_of_val(self) + self.counts.iter().map(|(k, (v, _))| k.size() + v.size()).sum::<usize>() + self.counts.len() * size_of::<i64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Float64Array;
    use std::collections::BTreeMap;

    const GROUPS: usize = 40;

    /// Row `i`'s group, and its value: a small number, or none.
    fn row(i: usize) -> (usize, Option<i64>) { (i * 7919 % GROUPS, (i % 13 > 0).then_some((i * i % 11) as i64 - 5)) }

    /// Rows `at` as a column of `t` and their groups.
    fn rows(at: std::ops::Range<usize>, t: &DataType) -> (ArrayRef, Vec<usize>) {
        let (groups, values): (Vec<_>, Vec<_>) = at.map(row).unzip();
        (cast(&(Arc::new(Int64Array::from(values)) as ArrayRef), t).unwrap(), groups)
    }

    /// The mode of each group of the rows `at`, counted one by one, as a column of `t`.
    fn by_hand(at: impl Iterator<Item = usize>, largest: bool, t: &DataType) -> ArrayRef {
        let mut counts: Vec<BTreeMap<i64, i64>> = vec![BTreeMap::new(); GROUPS];
        at.map(row).filter_map(|(g, v)| Some((g, v?))).for_each(|(g, v)| *counts[g].entry(v).or_default() += 1);
        let mode = |c: &BTreeMap<i64, i64>| c.iter().max_by_key(|(v, n)| (**n, if largest { **v } else { -**v })).map(|(v, _)| *v);
        cast(&(Arc::new(Int64Array::from(counts.iter().map(mode).collect::<Vec<_>>())) as ArrayRef), t).unwrap()
    }

    fn modes(t: &DataType, largest: bool) -> Modes { Modes { met: Met::new(&Arc::new(Field::new("x", t.clone(), true)), largest, true).unwrap(), groups: 0 } }

    /// Groups given out some at a time, states merged, and rows made states one by one: each group's mode is of all its rows.
    #[test]
    fn a_groups_mode_is_of_all_its_rows_however_they_come() {
        for t in [DataType::Int64, DataType::Float64, DataType::Decimal128(10, 2)] {
            for largest in [false, true] {
                let (mut a, mut b) = (modes(&t, largest), modes(&t, largest));
                for from in (0..3000).step_by(500) {
                    let (values, groups) = rows(from..from + 500, &t);
                    if from % 1000 == 0 { &mut a } else { &mut b }.update_batch(&[values], &groups, None, GROUPS).unwrap();
                }
                // (a third of these rows are kept, each a state of its own)
                let (values, groups) = rows(3000..3600, &t);
                let third = BooleanArray::from_iter((3000..3600).map(|i| Some(i % 3 == 0)));
                b.merge_batch(&a.convert_to_state(&[values], Some(&third)).unwrap(), &groups, GROUPS).unwrap();
                let each: Vec<usize> = (0..GROUPS).collect();
                // (the first seven groups' state, then the others')
                for part in [each[..7].to_vec(), each[7..].to_vec()] {
                    let state = a.state(EmitTo::First(part.len())).unwrap();
                    b.merge_batch(&state, &part, GROUPS).unwrap();
                }
                let (first, last) = (b.evaluate(EmitTo::First(9)).unwrap(), b.evaluate(EmitTo::All).unwrap());
                let got = concat(&[first.as_ref(), last.as_ref()]).unwrap();
                assert_eq!(&got, &by_hand((0..3000).chain((3000..3600).filter(|i| i % 3 == 0)), largest, &t), "{t}, largest: {largest}");
            }
        }
    }

    /// One group's: its best so far is right after every batch, and after a merge.
    #[test]
    fn one_groups_mode_is_right_after_every_batch() {
        for (t, largest) in [(DataType::Int64, false), (DataType::Int64, true), (DataType::Float64, false), (DataType::Float64, true)] {
            let field: FieldRef = Arc::new(Field::new("x", t.clone(), true));
            let one = || One { few: Counts { of: t.clone(), field: field.clone(), counts: HashMap::new(), largest }, many: None };
            let expected = |n: usize| {
                let mut counts = BTreeMap::new();
                (0..n).filter_map(|i| row(i).1).for_each(|v| *counts.entry(v).or_insert(0) += 1);
                ScalarValue::Int64(counts.into_iter().max_by_key(|(v, n)| (*n, if largest { *v } else { -*v })).map(|(v, _)| v)).cast_to(&t).unwrap()
            };
            let (mut a, mut b) = (one(), one());
            assert_eq!(a.evaluate().unwrap(), ScalarValue::try_new_null(&t).unwrap());
            for i in 0..200 {
                a.update_batch(&[rows(i..i + 1, &t).0]).unwrap();
                assert_eq!(a.evaluate().unwrap(), expected(i + 1), "{i}, {t}, largest: {largest}");
            }
            let firsts = a.many.as_ref().and_then(|m| m.met.firsts.as_ref()).map(|f| f.len());
            assert!(firsts.is_none_or(|n| n < 10), "values met one by one are kept in few arrays: {firsts:?}");
            b.update_batch(&[rows(200..900, &t).0]).unwrap();
            let state: Vec<ArrayRef> = a.state().unwrap().iter().map(|s| s.to_array().unwrap()).collect();
            b.merge_batch(&state).unwrap();
            assert_eq!(b.evaluate().unwrap(), expected(900), "merged, {t}, largest: {largest}");
        }
        // (a value written two ways is as it was first met)
        let field: FieldRef = Arc::new(Field::new("x", DataType::Float64, true));
        let mut a = One { few: Counts { of: DataType::Float64, field, counts: HashMap::new(), largest: false }, many: None };
        for batch in [(1..100).map(f64::from).chain([-0.0]).collect::<Vec<_>>(), vec![0.0, 0.0]] {
            a.update_batch(&[Arc::new(Float64Array::from(batch)) as ArrayRef]).unwrap();
        }
        let ScalarValue::Float64(Some(zero)) = a.evaluate().unwrap() else { panic!("a number") };
        assert!(zero == 0.0 && zero.is_sign_negative());
    }
}
