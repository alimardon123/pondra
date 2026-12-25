//! Distinct counts of one column under several FILTERs share one set. `SELECT g, count(DISTINCT x), count(DISTINCT x) FILTER
//! (WHERE a), count(DISTINCT x) FILTER (WHERE b) … GROUP BY g` (Nexmark Q15 and Q16, and most dashboards) kept one hash set of
//! (group, value) for each count: a value that three filters keep was held four times, probed four times, and sent four times
//! from the partial step to the final one. Here one set holds each (group, value) once, with a word of bits: bit i says that
//! filter i's rows have had that value in that group. `CountsBy` is the aggregate, and `OneSet` the rule that writes it.

use crate::hashes::fold;
use crate::hll::filter_to_nulls;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, LargeBinaryArray, StructArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Int64Type, UInt64Type};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{exec_err, plan_err, Column, DFSchema, ExprSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    lit, Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, EmitTo, Expr, ExprSchemable, GroupsAccumulator, LogicalPlan,
    Projection, Signature, Volatility,
};
use datafusion::optimizer::{optimizer::ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::create_physical_expr;
use datafusion::functions::core::expr_fn::get_field;
use hashbrown::hash_table::{Entry, HashTable};
use std::mem::size_of;
use std::sync::Arc;

/// The aggregate's name: the rule writes it, and no session registers it.
pub(crate) const NAME: &str = "count_distinct_by";
/// The rule's name, as the optimizer lists it.
const RULE: &str = "pondra_one_set";
/// The names of the sets' aggregates in the plan: `__one_set_0`, `__one_set_1`, … (with more underscores where a column has such a name)
const SET: &str = "__one_set_";
/// The fewest counts that share a set. Four are level or gain. Of two or three whose FILTERs keep a row in a hundred, all but one
/// keep next to nothing, and over 100,000 groups one set for them took 4 to 7% more CPU than one for each.
const LEAST: usize = 4;
/// The most FILTERs a set holds: a row's bits are one u32.
const MAX_FILTERS: usize = 32;
/// The golden ratio's odd constant: how far apart a value of two neighbouring groups lies.
const GROUP_MUL: u64 = 0x9E37_79B9_7F4A_7C15;
/// What a value is mixed with, so that 0 hashes too. One for all sets, as DataFusion's own have: a final step's set takes a
/// partial step's values in the order of its own slots, front to back (`Counts::merge_batch`).
const SEED: u64 = 0x2D35_8DCC_AA6C_78A5;
/// How many of a run's first values say how much of it is new to a set.
const SAMPLE: usize = 1024;

/// The aggregate over `x, f1, …, fn`: field i of its answer is `count(DISTINCT x) FILTER (WHERE f(i+1))`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CountsBy {
    signature: Signature,
}

/// The aggregate, as a function the rule can call.
fn udaf() -> AggregateUDF {
    AggregateUDF::from(CountsBy { signature: Signature::variadic_any(Volatility::Immutable) })
}

/// How many FILTERs an argument list of `args` values carries: 1 to 32 (the first is x), else a plan error.
fn filters(args: usize) -> Result<usize> {
    let n = args.saturating_sub(1);
    if (1..=MAX_FILTERS).contains(&n) {
        return Ok(n);
    }
    plan_err!("{} takes a value and 1 to {} filters, not {} arguments", NAME, MAX_FILTERS, args)
}

/// The answer's fields: `c0` … `c(n-1)`, each a BIGINT that is never NULL.
fn answers(n: usize) -> Fields {
    (0..n).map(|i| Field::new(format!("c{i}"), DataType::Int64, false)).collect()
}

/// The bytes a state holds a value in: the value and its word, little-endian. A state is a run of these a group, as one
/// LargeBinary: with many groups a state is moved a row at a time between the steps, and bytes are what Arrow moves with the
/// least work (a list of structs took a tenth more of the whole query). The large kind, since a few groups may hold over 2 GB.
const ENTRY: usize = 12;

fn entry(value: i64, word: u32) -> [u8; ENTRY] {
    let mut entry = [0; ENTRY];
    entry[..8].copy_from_slice(&value.to_le_bytes());
    entry[8..].copy_from_slice(&word.to_le_bytes());
    entry
}

fn read(entry: &[u8; ENTRY]) -> (i64, u32) {
    (i64::from_le_bytes(std::array::from_fn(|i| entry[i])), u32::from_le_bytes(std::array::from_fn(|i| entry[8 + i])))
}

/// Whether a count holds values of `t`: each value is held as an i64 (`as_i64`), and two of one type are equal where their
/// i64s are. A decimal, a float or a string is not: the rule leaves those counts where they are.
fn held(t: &DataType) -> bool {
    matches!(t, DataType::Int32 | DataType::Int64 | DataType::UInt32 | DataType::UInt64 | DataType::Date32 | DataType::Timestamp(_, _))
}

/// `a`'s values as i64s, NULLs kept. A UInt64 is read by its bits: arrow's cast would make a value past i64::MAX a NULL. Any
/// other held type goes through arrow's cast, which keeps each value and copies nothing for an Int64 or a timestamp.
fn as_i64(a: &ArrayRef) -> Result<Int64Array> {
    if a.data_type() == &DataType::UInt64 {
        return Ok(a.as_primitive::<UInt64Type>().unary::<_, Int64Type>(|v| v as i64));
    }
    Ok(cast(a.as_ref(), &DataType::Int64)?.as_primitive::<Int64Type>().clone())
}

/// Each row's word, into `out`: 0 for a row whose x is NULL or that `opt_filter` drops, else bit i for each filter i that is
/// true (not NULL) on the row. Only the rows a filter keeps are looked at: a narrow one costs next to nothing.
fn row_words(values: &[ArrayRef], opt_filter: Option<&BooleanArray>, out: &mut Vec<u32>) {
    let rows = values[0].len();
    out.clear();
    out.resize(rows, 0);
    let outer = opt_filter.map(filter_to_nulls);
    let live = NullBuffer::union(outer.as_ref(), values[0].logical_nulls().as_ref());
    for (i, f) in values[1..].iter().enumerate() {
        match NullBuffer::union(Some(&filter_to_nulls(f.as_boolean())), live.as_ref()).filter(|kept| kept.null_count() > 0) {
            None => out.iter_mut().for_each(|word| *word |= 1 << i),
            Some(kept) => kept.valid_indices().for_each(|row| out[row] |= 1 << i),
        }
    }
}

/// A slot's tag: its group, above the word of the filters that kept its value there (a bit each). 32 bits hold both for a few
/// filters of any usual number of groups (268 million of four); 64 always do.
trait Tag: Copy + Into<u64> {
    fn of(tag: u64) -> Self;
}

impl Tag for u32 {
    fn of(tag: u64) -> u32 { tag as u32 } // (`Table::fits` says that none is cut)
}

impl Tag for u64 {
    fn of(tag: u64) -> u64 { tag }
}

/// One value of one group: 12 bytes, or 16 where its tag takes 64 bits.
#[derive(Clone, Copy)]
#[repr(C, packed(4))]
struct Slot<T> {
    value: i64,
    tag: T,
}

impl<T: Tag> Slot<T> {
    fn tag(&self) -> u64 {
        let tag = self.tag; // (a copy: the field may lie at any multiple of 4 bytes)
        tag.into()
    }
}

/// The hash of a group's value: the value's own, moved on by the group. Two steps number a group each in its own way, and so its
/// values, in order in the one's set, are in order in the other's too, from another place round the table. (Mixed in with the
/// value, a group's number scattered them: each was a wait for memory, and 20 groups' counts took a tenth longer than apart.)
fn hash(value: i64, group: u64) -> u64 { fold(value as u64 ^ SEED, SEED.rotate_left(32) | 1).wrapping_add(group.wrapping_mul(GROUP_MUL)) }

/// The set of (group, value) pairs. A hashbrown table, as the set of one plain distinct count is: a table of our own that looks
/// at a slot at a time took over twice as long for a new value, since each look waits for the memory the one before it asked for.
struct Set<T> {
    slots: HashTable<Slot<T>>,
    filters: usize,
}

impl<T: Tag> Set<T> {
    /// An empty set of `filters` FILTERs with room for `n` values.
    fn with_room(filters: usize, n: usize) -> Self { Set { slots: HashTable::with_capacity(n), filters } }

    /// Makes room for `n` more values.
    fn reserve(&mut self, n: usize) {
        let filters = self.filters;
        self.slots.reserve(n, |s| hash(s.value, s.tag() >> filters));
    }

    /// Adds a row: the filters of `word` kept `value` in `group`. A word of 0 is no filter's row: nothing is stored. `new` is told
    /// the group of each value that a filter keeps there for the first time, and those filters.
    #[inline(always)]
    fn add(&mut self, value: i64, group: u32, word: u32, new: &mut impl FnMut(u32, u32)) {
        if word == 0 {
            return;
        }
        let (filters, to, bits) = (self.filters, u64::from(group), u64::from(word));
        let group_of = |s: &Slot<T>| s.tag() >> filters;
        let same = |s: &Slot<T>| { s.value } == value && group_of(s) == to;
        match self.slots.entry(hash(value, to), same, |s| hash(s.value, group_of(s))) {
            Entry::Vacant(free) => {
                free.insert(Slot { value, tag: T::of(to << filters | bits) });
                new(group, word);
            }
            Entry::Occupied(held) => {
                let held = held.into_mut();
                let tag = held.tag();
                if bits & !tag != 0 {
                    held.tag = T::of(tag | bits);
                    new(group, word & !tag as u32);
                }
            }
        }
    }

    /// Its (value, group, word)s.
    fn rows(&self) -> impl Iterator<Item = (i64, u32, u32)> + '_ {
        let filters = self.filters;
        self.slots.iter().map(move |s| {
            let tag = s.tag();
            (s.value, (tag >> filters) as u32, (tag & ((1 << filters) - 1)) as u32)
        })
    }
}

/// A set in its narrowest slots.
enum Table {
    Narrow(Set<u32>),
    Wide(Set<u64>),
}

/// `$set`'s set, whichever its slots, as `$s` in `$do`.
macro_rules! of_either {
    ($set:expr, $s:ident => $do:expr) => {
        match $set {
            Table::Narrow($s) => $do,
            Table::Wide($s) => $do,
        }
    };
}

impl std::fmt::Debug for Table {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "{} values", self.len()) }
}

impl Table {
    /// Whether 32 bits hold every tag of `groups` groups.
    fn fits(filters: usize, groups: usize) -> bool { (groups as u64) << filters <= 1 << 32 }

    /// An empty set for `groups` groups and `filters` FILTERs, with room for `n` values.
    fn with_room(filters: usize, groups: usize, n: usize) -> Table {
        match Table::fits(filters, groups) {
            true => Table::Narrow(Set::with_room(filters, n)),
            false => Table::Wide(Set::with_room(filters, n)),
        }
    }

    /// How many values it has.
    fn len(&self) -> usize { of_either!(self, s => s.slots.len()) }

    /// The set, grown to `groups` groups: in wide slots from where narrow ones can't tell them apart.
    fn grown(&mut self, groups: usize) {
        if let Table::Narrow(old) = self {
            if !Table::fits(old.filters, groups) {
                let mut wide = Set::with_room(old.filters, old.slots.len());
                old.rows().for_each(|(value, group, word)| wide.add(value, group, word, &mut |_, _| ()));
                *self = Table::Wide(wide);
            }
        }
    }
}

/// The groups accumulator: one set for all the groups, `filters` FILTERs wide.
#[derive(Debug)]
struct Counts {
    filters: usize,
    /// The answer, `filters` numbers a group, kept as its rows come. (Counted at the end, by a walk over the set, each value's
    /// group would be one more wait for memory.)
    counts: Vec<i64>,
    seen: Table,
    words: Vec<u32>, // (a batch's scratch, a word a row)
}

/// A total of groups past u32::MAX is an error: a group is kept as a u32 in the set, and a wrapped number would merge groups.
fn check_total(total: usize) -> Result<()> {
    if u32::try_from(total).is_err() {
        return exec_err!("{} groups: a distinct count keeps each group in 32 bits, so 4,294,967,295 groups at most", total);
    }
    Ok(())
}

/// How many values of each of the groups that `counts` are of `set` has: as many as a filter that keeps them all counted (a
/// count without a FILTER, which most queries have beside the others), or as a walk over it says.
fn sizes(counts: &[i64], set: &Table, filters: usize) -> Vec<usize> {
    let of = |i: usize| counts.iter().skip(i).step_by(filters).map(|&n| n as usize);
    if let Some(all) = (0..filters).find(|&i| of(i).sum::<usize>() == set.len()) {
        return of(all).collect();
    }
    let mut sizes = vec![0; counts.len() / filters];
    of_either!(set, s => s.rows().for_each(|(_, group, _)| {
        if let Some(n) = sizes.get_mut(group as usize) {
            *n += 1;
        }
    }));
    sizes
}

/// What counts a value new to some filters (`Set::add`) in `counts`, `filters` a group.
fn counted(counts: &mut [i64], filters: usize) -> impl FnMut(u32, u32) + '_ {
    move |group, mut new| {
        let counts = &mut counts[group as usize * filters..][..filters];
        while new != 0 {
            counts[new.trailing_zeros() as usize] += 1;
            new &= new - 1;
        }
    }
}

/// A state: a run a group (or a row), `sizes` long, of `entries`.
fn state_of(sizes: impl ExactSizeIterator<Item = usize>, entries: Vec<[u8; ENTRY]>) -> Result<Vec<ArrayRef>> {
    let mut offsets = Vec::with_capacity(sizes.len() + 1);
    offsets.push(0i64);
    let mut at = 0;
    offsets.extend(sizes.map(|n| {
        at += (n * ENTRY) as i64;
        at
    }));
    Ok(vec![Arc::new(LargeBinaryArray::try_new(OffsetBuffer::new(offsets.into()), entries.into_flattened().into(), None)?)])
}

impl Counts {
    fn new(filters: usize) -> Self { Counts { filters, counts: Vec::new(), seen: Table::with_room(filters, 0, 0), words: Vec::new() } }

    /// The set's groups are now `total`.
    fn grown(&mut self, total: usize) -> Result<()> {
        check_total(total)?;
        self.counts.resize((total * self.filters).max(self.counts.len()), 0);
        self.seen.grown(total);
        Ok(())
    }

    /// The groups `emit_to` takes (the first `n` of them, or all), as their counts, with the set they were in. What stays moves
    /// down by the number taken, into a set of its own room: the old set's size would walk all its empty slots at each emit, and
    /// ordered input emits at each batch.
    fn take_groups(&mut self, emit_to: EmitTo) -> (Vec<i64>, Table) {
        let filters = self.filters;
        let taken: Vec<i64> = match emit_to {
            EmitTo::All => std::mem::take(&mut self.counts),
            EmitTo::First(n) => self.counts.drain(..(n * filters).min(self.counts.len())).collect(),
        };
        let take = (taken.len() / filters) as u32;
        let stays = |s: &(i64, u32, u32)| s.1 >= take;
        let left = if self.counts.is_empty() { 0 } else { of_either!(&self.seen, s => s.rows().filter(stays).count()) };
        let mut kept = Table::with_room(filters, self.counts.len() / filters, left);
        if left > 0 {
            of_either!(&self.seen, s => {
                let stay = s.rows().filter(stays);
                of_either!(&mut kept, k => stay.for_each(|(value, group, word)| k.add(value, group - take, word, &mut |_, _| ())))
            });
        }
        (taken, std::mem::replace(&mut self.seen, kept))
    }
}

impl GroupsAccumulator for Counts {
    fn update_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], opt_filter: Option<&BooleanArray>, total_num_groups: usize) -> Result<()> {
        self.grown(total_num_groups)?;
        row_words(values, opt_filter, &mut self.words);
        let xs = as_i64(&values[0])?;
        let new = &mut counted(&mut self.counts, self.filters);
        of_either!(&mut self.seen, s => for ((&x, &g), &w) in xs.values().iter().zip(group_indices).zip(&self.words) {
            s.add(x, g as u32, w, new);
        });
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let (counts, _) = self.take_groups(emit_to);
        let filters = self.filters;
        let of = |i: usize| Int64Array::from_iter_values(counts.iter().skip(i).step_by(filters).copied());
        let arrays: Vec<ArrayRef> = (0..filters).map(|i| Arc::new(of(i)) as ArrayRef).collect();
        let answer: ArrayRef = Arc::new(StructArray::try_new(answers(filters), arrays, None)?);
        Ok(answer)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let (counts, old) = self.take_groups(emit_to);
        let sizes = sizes(&counts, &old, self.filters);
        // (each group's run starts where the one before it ends; each value goes to its group's cursor)
        let mut total = 0;
        let mut next: Vec<usize> = sizes
            .iter()
            .map(|&n| {
                total += n;
                total - n
            })
            .collect();
        let mut entries = vec![[0; ENTRY]; total];
        of_either!(&old, s => s.rows().for_each(|(value, group, word)| {
            if let Some(at) = next.get_mut(group as usize) {
                entries[*at] = entry(value, word);
                *at += 1;
            }
        }));
        state_of(sizes.into_iter(), entries)
    }

    fn merge_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], total_num_groups: usize) -> Result<()> {
        self.grown(total_num_groups)?;
        let states = values[0].as_binary::<i64>();
        let new = &mut counted(&mut self.counts, self.filters);
        // (one loop, all in it inlined: with many groups a run is a value or two, and each value is a wait for memory, which the
        // next ones' should start within)
        of_either!(&mut self.seen, s => for (row, &group) in group_indices.iter().enumerate().filter(|(row, _)| states.is_valid(*row)) {
            let (run, had) = (states.value(row).as_chunks().0, s.slots.len());
            for (i, entry) in run.iter().enumerate() {
                // (a long run comes in the order of the set it was in, which is this one's: it fills this one from the front to the
                // back, as fast as memory gives it. Room for all of it that is new has to be there first, or the front is full while
                // the back is empty, and each value that finds no place there looks for one through all of it. How much is new its
                // first values say, since they are any of it)
                if i == SAMPLE {
                    s.reserve((run.len() - SAMPLE) * (s.slots.len() - had) / SAMPLE);
                }
                let (value, word) = read(entry);
                s.add(value, group as u32, word, new);
            }
        });
        Ok(())
    }

    fn convert_to_state(&self, values: &[ArrayRef], opt_filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        let mut words = Vec::new();
        row_words(values, opt_filter, &mut words);
        let xs = as_i64(&values[0])?;
        // (a row's run is its value, or empty)
        let entries = xs.values().iter().zip(&words).filter(|(_, &w)| w != 0).map(|(&x, &w)| entry(x, w)).collect();
        state_of(words.iter().map(|&w| usize::from(w != 0)), entries)
    }

    fn size(&self) -> usize {
        of_either!(&self.seen, s => s.slots.allocation_size()) + self.words.capacity() * size_of::<u32>() + self.counts.capacity() * size_of::<i64>()
    }
}

/// The accumulator, with no GROUP BY: the same set with one group, 0, which every row goes to.
#[derive(Debug)]
struct One {
    counts: Counts,
    zeros: Vec<usize>,
}

impl One {
    fn new(filters: usize) -> Self {
        // (the one group is there before any row: with no row, its answer is zeros and its state is empty)
        One { counts: Counts { counts: vec![0; filters], ..Counts::new(filters) }, zeros: Vec::new() }
    }
}

/// `rows` zeros, the group index of each row for the one group, kept in `zeros` and grown as needed.
fn zeros_for(zeros: &mut Vec<usize>, rows: usize) -> &[usize] {
    if zeros.len() < rows {
        zeros.resize(rows, 0);
    }
    &zeros[..rows]
}

impl Accumulator for One {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let zeros = zeros_for(&mut self.zeros, values[0].len());
        self.counts.update_batch(values, zeros, None, 1)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let zeros = zeros_for(&mut self.zeros, states[0].len());
        self.counts.merge_batch(states, zeros, 1)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let answer = self.counts.evaluate(EmitTo::All)?;
        self.counts.counts = vec![0; self.counts.filters];
        ScalarValue::try_from_array(answer.as_ref(), 0)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let arrays = self.counts.state(EmitTo::All)?;
        self.counts.counts = vec![0; self.counts.filters];
        arrays.iter().map(|a| ScalarValue::try_from_array(a.as_ref(), 0)).collect()
    }

    fn size(&self) -> usize {
        self.counts.size() + self.zeros.capacity() * size_of::<usize>()
    }
}

impl AggregateUDFImpl for CountsBy {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let n = filters(args.len())?;
        if !held(&args[0]) {
            return plan_err!("{} counts values of {} as i64s, which only integers and dates are", NAME, args[0]);
        }
        if let Some(t) = args[1..].iter().find(|t| **t != DataType::Boolean) {
            return plan_err!("{} takes BOOLEAN filters, not {}", NAME, t);
        }
        Ok(DataType::Struct(answers(n)))
    }

    fn is_nullable(&self) -> bool {
        false
    }

    /// What the aggregate answers over no rows: each count 0, never NULL (a subquery decorrelated later reads it).
    fn default_value(&self, t: &DataType) -> Result<ScalarValue> {
        let DataType::Struct(fields) = t else {
            return plan_err!("{} answers a struct, not {}", NAME, t);
        };
        let zeros: Vec<ArrayRef> = fields.iter().map(|_| Arc::new(Int64Array::from(vec![0i64])) as ArrayRef).collect();
        let answer = StructArray::try_new(fields.clone(), zeros, None)?;
        ScalarValue::try_from_array(&answer, 0)
    }

    /// The plan's text as `display_name` writes it. The default drops a cast's type and the brackets an expression needs, and
    /// `reuse.rs` runs two subplans of one text only once: two UNION ALL branches with different FILTERs would share one answer.
    fn human_display(&self, params: &AggregateFunctionParams) -> Result<String> {
        self.display_name(params)
    }

    /// The state: each group's values and their words (`state_of`).
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(format_state_name(args.name, "values"), DataType::LargeBinary, false))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(One::new(filters(args.exprs.len())?)))
    }

    fn groups_accumulator_supported(&self, _: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(Counts::new(filters(args.exprs.len())?)))
    }
}

/// `count(DISTINCT x)` with an optional FILTER: the value's column, and the FILTER (`lit(true)` for none).
struct Count {
    x: Column,
    keep: Expr,
}

/// The counts of one column, each as its aggregate's index in the plan and its FILTER, in the order they come.
struct Shared {
    x: Column,
    members: Vec<(usize, Expr)>,
}

/// Whether a FILTER can be worked out for every row without an error. `checked.rs` works a FILTER out as a condition, where
/// a NULL settles an AND: `a > 0 AND 100 / b > 2` over (NULL, 0) is no error there. An argument of the set is worked out for
/// every row, and there it would say "Divide by zero", so a FILTER that may fail stays where it is.
fn safe(f: &Expr, schema: &DFSchema) -> bool {
    create_physical_expr(f, schema, &Default::default(), &Default::default()).is_ok_and(|p| !crate::undecided::may_fail(&p, schema.as_arrow()))
}

/// `e` as a count that can share a set: `count(DISTINCT x)` over a plain column of a held type, no ORDER BY and no null
/// treatment, and a FILTER (if any) that isn't volatile, is of type BOOLEAN and is `safe`. None for any other expression.
fn candidate(e: &Expr, schema: &DFSchema) -> Option<Count> {
    let e = match e {
        Expr::Alias(a) => a.expr.as_ref(),
        e => e,
    };
    let Expr::AggregateFunction(AggregateFunction { func, params }) = e else { return None };
    if func.name() != "count" || !params.distinct || !params.order_by.is_empty() || params.null_treatment.is_some() {
        return None;
    }
    let [Expr::Column(x)] = &params.args[..] else { return None };
    if !held(schema.field_from_column(x).ok()?.data_type()) {
        return None;
    }
    let keep = match &params.filter {
        None => lit(true),
        Some(f) => {
            if f.is_volatile() || f.get_type(schema).ok()? != DataType::Boolean || !safe(f, schema) {
                return None;
            }
            (**f).clone()
        }
    };
    Some(Count { x: x.clone(), keep })
}

/// The plan with its sets, or None when no counts of one column share one. The aggregate's answers keep their names,
/// types and order: the new aggregate's untouched answers are as they were, and a projection above it reads each count
/// from its set's struct.
fn shared_plan(a: &Aggregate) -> Result<Option<LogicalPlan>> {
    // (no GROUP BY shares nothing: see the rule's doc)
    if a.aggr_expr.len() < LEAST || a.group_expr.is_empty() || a.group_expr.iter().any(|e| matches!(e, Expr::GroupingSet(_))) {
        return Ok(None);
    }
    let schema: &DFSchema = a.input.schema();
    let mut sets: Vec<Shared> = Vec::new();
    for (i, e) in a.aggr_expr.iter().enumerate() {
        let Some(c) = candidate(e, schema) else { continue };
        match sets.iter().position(|s| s.x == c.x && s.members.len() < MAX_FILTERS) {
            Some(j) => sets[j].members.push((i, c.keep)),
            None => sets.push(Shared { x: c.x, members: vec![(i, c.keep)] }),
        }
    }
    sets.retain(|s| s.members.len() >= LEAST);
    if sets.is_empty() {
        return Ok(None);
    }
    // (where each aggregate of the plan goes: which set, and its field `c{k}` there)
    let mut place: Vec<Option<(usize, usize)>> = vec![None; a.aggr_expr.len()];
    for (j, s) in sets.iter().enumerate() {
        for (k, (i, _)) in s.members.iter().enumerate() {
            place[*i] = Some((j, k));
        }
    }
    let mut set = SET.to_string();
    while a.schema.fields().iter().any(|f| f.name().starts_with(&set)) {
        set.insert(0, '_');
    }
    let mut aggregates: Vec<Expr> = a.aggr_expr.iter().zip(&place).filter(|(_, p)| p.is_none()).map(|(e, _)| e.clone()).collect();
    for (j, s) in sets.into_iter().enumerate() {
        let args: Vec<Expr> = std::iter::once(Expr::Column(s.x)).chain(s.members.into_iter().map(|(_, keep)| keep)).collect();
        aggregates.push(udaf().call(args).alias(format!("{set}{j}")));
    }
    let new = Aggregate::try_new(a.input.clone(), a.group_expr.clone(), aggregates)?;
    // (the old answers in their order: a group and an untouched aggregate read as they were, a count from its set's field)
    let groups = a.schema.fields().len() - a.aggr_expr.len();
    let mut out: Vec<Expr> = Vec::with_capacity(a.schema.fields().len());
    for (idx, (q, f)) in a.schema.iter().enumerate() {
        out.push(match idx.checked_sub(groups).and_then(|i| place[i]) {
            Some((j, k)) => get_field(Expr::Column(Column::from_name(format!("{set}{j}"))), format!("c{k}")).alias_qualified(q.cloned(), f.name()),
            None => Expr::Column(Column::new(q.cloned(), f.name())),
        });
    }
    Ok(Some(LogicalPlan::Projection(Projection::try_new_with_schema(out, Arc::new(LogicalPlan::Aggregate(new)), a.schema.clone())?)))
}

/// Counts of one column under several FILTERs share one set (the module's doc). A count of a plain column over a held type,
/// with a FILTER that can't fail, joins the set of its column. It runs near the end of the rules, after
/// `single_distinct_aggregation_to_group_by` has turned the only count of a query into a GROUP BY, and before `AsyncBelow`.
///
/// With no GROUP BY nothing is shared: each count's own set takes 5 to 9 bytes a slot where ours take 16, so two counts, one of
/// them selective, would hold more. The one-group accumulator is still needed, since a later pass may drop a GROUP BY of a constant.
#[derive(Debug)]
pub struct OneSet;

impl OptimizerRule for OneSet {
    fn name(&self) -> &str {
        RULE
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(a) = &plan else { return Ok(Transformed::no(plan)) };
        match shared_plan(a)? {
            Some(shared) => Ok(Transformed::yes(shared)),
            None => Ok(Transformed::no(plan)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checked::tests::rows;
    use datafusion::arrow::array::{Date32Array, Int32Array, TimestampMicrosecondArray, UInt32Array, UInt64Array};
    use datafusion::arrow::datatypes::{Schema, SchemaRef, TimeUnit};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::{cast as cast_expr, col};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::collections::HashMap;

    /// The xorshift step, so the same numbers come every run (as matcher.rs's tests draw theirs).
    fn xorshift(x: &mut u64) -> u64 {
        *x ^= *x << 13;
        *x ^= *x >> 7;
        *x ^= *x << 17;
        *x
    }

    /// The model: each (group, value) with the bits of the filters that kept it.
    type Model = HashMap<(usize, i64), u32>;

    /// One batch of random rows: x (a few values or many, the extremes, NULLs), three filters (with NULLs), groups below
    /// `groups`, and an outer filter (with NULLs) when `with_outer`.
    struct Batch {
        values: Vec<ArrayRef>,
        outer: Option<BooleanArray>,
        groups: Vec<usize>,
    }

    fn batch(x: &mut u64, rows: usize, groups: usize, few: bool, with_outer: bool) -> Batch {
        let (mut xs, mut gs, mut outer_v) = (Vec::new(), Vec::new(), Vec::new());
        let mut flags: Vec<Vec<Option<bool>>> = vec![Vec::new(); 3];
        for _ in 0..rows {
            let v = match xorshift(x) % 8 {
                0 => i64::MIN,
                1 => -1,
                2 => 0,
                3 => i64::MAX,
                _ if few => (xorshift(x) % 5) as i64,
                _ => (xorshift(x) % 100_000) as i64,
            };
            xs.push((xorshift(x) % 10 != 0).then_some(v));
            for f in flags.iter_mut() {
                f.push(match xorshift(x) % 8 {
                    0 => None,
                    r => Some(r % 2 == 0),
                });
            }
            gs.push((xorshift(x) % groups as u64) as usize);
            outer_v.push(match xorshift(x) % 8 {
                0 => None,
                r => Some(r % 3 != 0),
            });
        }
        let values: Vec<ArrayRef> = std::iter::once(Arc::new(Int64Array::from(xs)) as ArrayRef)
            .chain(flags.into_iter().map(|f| Arc::new(BooleanArray::from(f)) as ArrayRef))
            .collect();
        Batch { values, outer: with_outer.then(|| BooleanArray::from(outer_v)), groups: gs }
    }

    /// Adds the rows the model keeps: x not NULL, the outer filter true, and each filter's bit where it is true; `groups` are
    /// the rows' groups as the set is fed them.
    fn model_add(m: &mut Model, values: &[ArrayRef], groups: &[usize], outer: Option<&BooleanArray>) {
        let xs = values[0].as_primitive::<Int64Type>();
        for (row, &g) in groups.iter().enumerate() {
            if xs.is_null(row) || outer.is_some_and(|o| !(o.is_valid(row) && o.value(row))) {
                continue;
            }
            let mut bits = 0u32;
            for (i, f) in values[1..].iter().enumerate() {
                let f = f.as_boolean();
                if f.is_valid(row) && f.value(row) {
                    bits |= 1 << i;
                }
            }
            if bits != 0 {
                *m.entry((g, xs.value(row))).or_insert(0) |= bits;
            }
        }
    }

    /// The model's answer: for each group below `groups`, each filter's count of values.
    fn expect(m: &Model, groups: usize, filters: usize) -> Vec<Vec<i64>> {
        let mut out = vec![vec![0i64; filters]; groups];
        for (&(g, _), &bits) in m {
            if g < groups {
                for (i, count) in out[g].iter_mut().enumerate() {
                    if ((bits >> i) & 1) == 1 {
                        *count += 1;
                    }
                }
            }
        }
        out
    }

    /// The model with the groups below `n` taken away and the rest moved down by `n` (as `EmitTo::First(n)` moves them).
    fn shifted(m: &Model, n: usize) -> Model {
        m.iter().filter(|(k, _)| k.0 >= n).map(|(&(g, v), &b)| ((g - n, v), b)).collect()
    }

    /// An answer (a struct of counts, a row a group) as rows of counts.
    fn got(arr: &ArrayRef, groups: usize, filters: usize) -> Vec<Vec<i64>> {
        let s = arr.as_struct();
        (0..groups).map(|g| (0..filters).map(|i| s.column(i).as_primitive::<Int64Type>().value(g)).collect()).collect()
    }

    /// Feeds a batch to a set, with its group indices (its own or remapped) and `total` groups.
    fn apply(c: &mut Counts, b: &Batch, groups: &[usize], total: usize) -> Result<()> {
        c.update_batch(&b.values, groups, b.outer.as_ref(), total)
    }

    /// The groups of a batch, each taken below `n` (the groups after an emit of `n`).
    fn remapped(b: &Batch, n: usize) -> Vec<usize> {
        b.groups.iter().map(|g| g % n).collect()
    }

    /// Every answer of the set, as a model says: `evaluate(All)`, the states of two halves merged (each half's states cut in
    /// two by `slice` before they merge), the states from `convert_to_state` merged, `evaluate(First(n))` and `state(First(n))`
    /// half way with more rows after, a set used again after `All`, and the one-group accumulator (no row, then rows, its
    /// state merged into another).
    #[test]
    fn the_set_counts_as_a_model_does() -> anyhow::Result<()> {
        let mut x = 0x2545_F491_4F6C_DD1D;
        let batches: Vec<Batch> = (0..8).map(|k| batch(&mut x, 300, 40, k % 2 == 0, k % 3 != 0)).collect();
        let (left, right) = batches.split_at(batches.len() / 2);
        let mut model = Model::new();
        for b in &batches {
            model_add(&mut model, &b.values, &b.groups, b.outer.as_ref());
        }
        let want = expect(&model, 40, 3);

        // evaluate(All), then the same set used again: the groups start over
        let mut all = Counts::new(3);
        for b in &batches {
            apply(&mut all, b, &b.groups, 40)?;
        }
        assert_eq!(got(&all.evaluate(EmitTo::All)?, 40, 3), want, "evaluate(All)");
        let mut again = Model::new();
        for b in &batches {
            apply(&mut all, b, &b.groups, 40)?;
            model_add(&mut again, &b.values, &b.groups, b.outer.as_ref());
        }
        assert_eq!(got(&all.evaluate(EmitTo::All)?, 40, 3), expect(&again, 40, 3), "a set used again after All");

        // the states of two halves, each cut in two by slice, merged into a third
        let (mut a, mut b) = (Counts::new(3), Counts::new(3));
        for bt in left {
            apply(&mut a, bt, &bt.groups, 40)?;
        }
        for bt in right {
            apply(&mut b, bt, &bt.groups, 40)?;
        }
        let (sa, sb) = (a.state(EmitTo::All)?, b.state(EmitTo::All)?);
        let mut merged = Counts::new(3);
        let idx: Vec<usize> = (0..40).collect();
        for (from, len) in [(0usize, 20usize), (20, 20)] {
            let cut = |s: &[ArrayRef]| -> Vec<ArrayRef> { s.iter().map(|c| c.slice(from, len)).collect() };
            merged.merge_batch(&cut(&sa), &idx[from..from + len], 40)?;
            merged.merge_batch(&cut(&sb), &idx[from..from + len], 40)?;
        }
        assert_eq!(got(&merged.evaluate(EmitTo::All)?, 40, 3), want, "states of halves, merged");

        // the states from convert_to_state, one batch at a time, merged
        let proto = Counts::new(3);
        let mut converted = Counts::new(3);
        for bt in &batches {
            let states = proto.convert_to_state(&bt.values, bt.outer.as_ref())?;
            converted.merge_batch(&states, &bt.groups, 40)?;
        }
        assert_eq!(got(&converted.evaluate(EmitTo::All)?, 40, 3), want, "convert_to_state, merged");

        // evaluate(First(20)) half way, more rows (their groups moved down by 20), then All
        let (mut d, mut pre) = (Counts::new(3), Model::new());
        for bt in left {
            apply(&mut d, bt, &bt.groups, 40)?;
            model_add(&mut pre, &bt.values, &bt.groups, bt.outer.as_ref());
        }
        let below: Model = pre.iter().filter(|(k, _)| k.0 < 20).map(|(&k, &v)| (k, v)).collect();
        assert_eq!(got(&d.evaluate(EmitTo::First(20))?, 20, 3), expect(&below, 20, 3), "evaluate(First(20))");
        let mut rest = shifted(&pre, 20);
        for bt in right {
            let groups = remapped(bt, 20);
            apply(&mut d, bt, &groups, 20)?;
            model_add(&mut rest, &bt.values, &groups, bt.outer.as_ref());
        }
        assert_eq!(got(&d.evaluate(EmitTo::All)?, 20, 3), expect(&rest, 20, 3), "evaluate(First(20)), rows, then All");

        // state(First(20)) half way: its groups merged into a target of their own, then more rows, then All
        let mut e = Counts::new(3);
        for bt in left {
            apply(&mut e, bt, &bt.groups, 40)?;
        }
        let st = e.state(EmitTo::First(20))?;
        let mut target = Counts::new(3);
        target.merge_batch(&st, &(0..20).collect::<Vec<usize>>(), 40)?;
        assert_eq!(got(&target.evaluate(EmitTo::All)?, 40, 3), expect(&below, 40, 3), "state(First(20)), merged");
        for bt in right {
            apply(&mut e, bt, &remapped(bt, 20), 20)?;
        }
        assert_eq!(got(&e.evaluate(EmitTo::All)?, 20, 3), expect(&rest, 20, 3), "state(First(20)), rows, then All");

        // the one-group accumulator: no row first (zeros, an empty state), then rows, its state merged into another
        let mut one = One::new(3);
        let empty = one.state()?;
        assert_eq!(empty, vec![ScalarValue::LargeBinary(Some(vec![]))], "an empty state with no row");
        assert_eq!(got(&one.evaluate()?.to_array()?, 1, 3), vec![vec![0, 0, 0]], "zeros with no row");
        let mut one_model = Model::new();
        for _ in 0..3 {
            let bt = batch(&mut x, 200, 1, true, false);
            let zeros = vec![0usize; bt.values[0].len()];
            one.update_batch(&bt.values)?;
            model_add(&mut one_model, &bt.values, &zeros, None);
        }
        let mut other = Counts::new(3);
        let state = one.state()?;
        let arrays: Vec<ArrayRef> = state.iter().map(|s| s.to_array()).collect::<Result<_>>()?;
        other.merge_batch(&arrays, &[0], 1)?;
        assert_eq!(got(&other.evaluate(EmitTo::All)?, 1, 3), expect(&one_model, 1, 3), "the one-group state, merged");

        // as_i64 keeps u64::MAX and i64::MAX + 1 apart, and never makes a value NULL
        let big: ArrayRef = Arc::new(UInt64Array::from(vec![Some(u64::MAX), Some(i64::MAX as u64 + 1), None]));
        let held_big = as_i64(&big)?;
        assert_eq!((held_big.value(0), held_big.value(1)), (-1, i64::MIN));
        assert!(held_big.is_null(2));
        Ok(())
    }

    /// 30 filters leave a narrow slot 2 bits for its group: a fifth group moves the set to wide slots, with what it held, and so
    /// does a set that starts with more. Of 4 filters, 268 million groups are held in narrow ones.
    #[test]
    fn a_set_goes_to_wide_slots_before_two_groups_look_alike() -> anyhow::Result<()> {
        assert_eq!([(30, 4), (30, 5), (32, 1), (4, 1 << 28), (4, (1 << 28) + 1)].map(|(f, g)| Table::fits(f, g)), [true, false, true, true, false]);
        assert_eq!((size_of::<Slot<u32>>(), size_of::<Slot<u64>>()), (12, 16));
        let mut x = 0x9E37_79B9_7F4A_7C15;
        let mut wide = |groups: usize| {
            let mut b = batch(&mut x, 500, groups, true, true);
            for _ in 3..30 {
                b.values.push(Arc::new(BooleanArray::from_iter((0..500).map(|_| Some(xorshift(&mut x) % 9 == 0)))));
            }
            b
        };
        let (mut c, mut model) = (Counts::new(30), Model::new());
        for groups in [4, 9, 3] {
            let b = wide(groups);
            let total = groups.max(c.counts.len() / 30);
            apply(&mut c, &b, &b.groups, total)?;
            model_add(&mut model, &b.values, &b.groups, b.outer.as_ref());
            assert_eq!(matches!(c.seen, Table::Wide(_)), groups != 4, "{groups} groups");
        }
        let mut merged = Counts::new(30);
        merged.merge_batch(&c.state(EmitTo::All)?, &(0..9).collect::<Vec<_>>(), 9)?;
        assert_eq!(got(&merged.evaluate(EmitTo::All)?, 9, 30), expect(&model, 9, 30));
        Ok(())
    }

    /// A state's run comes in the order of the set it was in, which is the merging set's too. Two runs that share no value are
    /// merged as fast in that order as in any other: without room made first, the front of the set is full while its back is empty
    /// (10 million values took 30 times as long).
    #[test]
    fn a_run_in_the_sets_own_order_finds_no_crowd() -> anyhow::Result<()> {
        const N: i64 = 680_000; // (65% of the slots of its set: two such runs crowd a set of that size the most)
        let run = |from: i64| -> Result<Vec<[u8; ENTRY]>> {
            let x: ArrayRef = Arc::new(Int64Array::from_iter_values((from..from + N).map(|v| v * 7919 + 13)));
            let keep: ArrayRef = Arc::new(BooleanArray::from(vec![true; N as usize]));
            let mut c = Counts::new(1);
            c.update_batch(&[x, keep], &vec![0; N as usize], None, 1)?;
            Ok(c.state(EmitTo::All)?[0].as_binary::<i64>().value(0).as_chunks().0.to_vec())
        };
        let own = [run(0)?, run(N)?];
        let mixed = own.clone().map(|mut run| {
            run.sort_unstable_by_key(|e| read(e).0.wrapping_mul(GROUP_MUL as i64));
            run
        });
        let least = |runs: &[Vec<[u8; ENTRY]>; 2]| -> Result<std::time::Duration> {
            let mut least = std::time::Duration::MAX;
            for _ in 0..3 {
                let mut c = Counts::new(1);
                let states: Vec<_> = runs.iter().map(|run| state_of(std::iter::once(run.len()), run.clone())).collect::<Result<_>>()?;
                let began = std::time::Instant::now();
                states.iter().try_for_each(|state| c.merge_batch(state, &[0], 1))?;
                least = least.min(began.elapsed());
                assert_eq!(got(&c.evaluate(EmitTo::All)?, 1, 1), vec![vec![2 * N]]);
            }
            Ok(least)
        };
        let (own, mixed) = (least(&own)?, least(&mixed)?);
        // (a third of the time, and without the room made first three times it)
        assert!(own < mixed, "{own:?} in the set's own order, {mixed:?} in another");
        Ok(())
    }

    /// A group's values lie in one order in every set, whatever number it has there, and the values of few groups and of many
    /// spread over a set about as evenly as chance would.
    #[test]
    fn a_groups_number_only_moves_its_values_on() {
        let place = |v: i64, g: u64, slots: u64| hash(v, g) & (slots - 1);
        let mut vs: Vec<i64> = (0..10_000).collect();
        vs.sort_unstable_by_key(|&v| place(v, 3, 1 << 20));
        for g in [0, 4, 19, 99_999, u64::from(u32::MAX)] {
            let back = vs.windows(2).filter(|w| place(w[0], g, 1 << 20) > place(w[1], g, 1 << 20)).count();
            assert!(back <= 1, "group {g}'s values go back {back} times");
        }
        for (groups, step) in [(1, 1), (20, 1), (316, 1), (5_000, 1), (100_000, 1), (20, 1 << 20), (5_000, 1 << 20)] {
            let mut held = vec![0; 1 << 13]; // (100,000 values in 131,072 slots, by the 16 a look takes: 12 each, and by chance up to 30)
            (0..100_000 / groups).flat_map(|v| (0..groups as u64).map(move |g| (v * step, g))).for_each(|(v, g)| held[(place(v, g, 1 << 17) >> 4) as usize] += 1);
            let most = held.iter().max().copied().unwrap_or(0);
            assert!(most < 48, "{most} values in 16 slots, of {groups} groups");
        }
    }

    /// A session with the rule, or without it (as eager.rs's tests make theirs), over 4 partitions.
    fn session(with_rule: bool) -> SessionContext {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(4), Arc::new(RuntimeEnv::default()));
        let rules = crate::optimize::rules().into_iter().filter(|r| with_rule || r.name() != RULE).collect();
        SessionContext::new_with_state(SessionStateBuilder::new_from_existing(ctx.state()).with_optimizer_rules(rules).build())
    }

    /// The column of `data_type` from `vals` (None for NULL), of one of the held types.
    fn column(data_type: &DataType, vals: &[Option<i64>]) -> ArrayRef {
        match data_type {
            DataType::Int32 => Arc::new(Int32Array::from(vals.iter().map(|v| v.map(|v| v as i32)).collect::<Vec<_>>())) as ArrayRef,
            DataType::Int64 => Arc::new(Int64Array::from(vals.to_vec())) as ArrayRef,
            DataType::UInt32 => Arc::new(UInt32Array::from(vals.iter().map(|v| v.map(|v| v as u32)).collect::<Vec<_>>())) as ArrayRef,
            DataType::UInt64 => Arc::new(UInt64Array::from(vals.iter().map(|v| v.map(|v| v as u64)).collect::<Vec<_>>())) as ArrayRef,
            DataType::Date32 => Arc::new(Date32Array::from(vals.iter().map(|v| v.map(|v| v as i32)).collect::<Vec<_>>())) as ArrayRef,
            DataType::Timestamp(_, _) => Arc::new(TimestampMicrosecondArray::from(vals.to_vec())) as ArrayRef,
            t => panic!("{t} is not a held type"),
        }
    }

    /// A column of i64s, from each row's value.
    fn ints(vs: &[i64], f: impl Fn(i64) -> i64) -> ArrayRef {
        Arc::new(Int64Array::from(vs.iter().map(|&v| Some(f(v))).collect::<Vec<_>>()))
    }

    /// A column of booleans, from each row's value.
    fn bools(vs: &[i64], f: impl Fn(i64) -> Option<bool>) -> ArrayRef {
        Arc::new(BooleanArray::from(vs.iter().map(|&v| f(v)).collect::<Vec<_>>()))
    }

    /// The table's schema: keys g and h, x and z of `t`, y, and the filters a, b and c.
    fn schema(t: &DataType) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("g", DataType::Int64, false),
            Field::new("h", DataType::Int64, false),
            Field::new("x", t.clone(), true),
            Field::new("y", DataType::Int64, false),
            Field::new("z", t.clone(), true),
            Field::new("a", DataType::Boolean, true),
            Field::new("b", DataType::Boolean, true),
            Field::new("c", DataType::Boolean, true),
        ]))
    }

    /// The rows `vs` as a batch: g is `v % groups`, x is over `domain` (with NULLs), z over 40, and the filters have NULLs.
    fn record(schema: &SchemaRef, t: &DataType, vs: &[i64], groups: i64, domain: i64) -> anyhow::Result<RecordBatch> {
        let x: Vec<Option<i64>> = vs.iter().map(|&v| (v % 9 != 0).then_some((v * 37) % domain)).collect();
        let z: Vec<Option<i64>> = vs.iter().map(|&v| (v % 13 != 0).then_some((v * 11) % 40)).collect();
        let columns = vec![
            ints(vs, |v| v % groups),
            ints(vs, |v| (v / 7) % 3),
            column(t, &x),
            ints(vs, |v| v),
            column(t, &z),
            bools(vs, |v| match v % 5 {
                0 => None,
                1 | 2 => Some(true),
                _ => Some(false),
            }),
            bools(vs, |v| match v % 4 {
                0 => None,
                1 => Some(true),
                _ => Some(false),
            }),
            bools(vs, |v| (v % 6 != 0).then_some(v % 3 == 0)),
        ];
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }

    /// The table `t` for a type: 4 partitions of 3 batches each, 3000 rows in all.
    fn partitions(t: &DataType, groups: i64, domain: i64) -> anyhow::Result<(SchemaRef, Vec<Vec<RecordBatch>>)> {
        let schema = schema(t);
        let mut parts = Vec::new();
        for p in 0..4i64 {
            let vs: Vec<i64> = (0..3000i64).filter(|v| v % 4 == p).collect();
            let batches = vs.chunks(vs.len() / 3 + 1).map(|chunk| record(&schema, t, chunk, groups, domain)).collect::<anyhow::Result<Vec<_>>>()?;
            parts.push(batches);
        }
        Ok((schema, parts))
    }

    /// Registers the table `t` in a session.
    async fn register(ctx: &SessionContext, t: &DataType, groups: i64, domain: i64) -> anyhow::Result<()> {
        let (schema, parts) = partitions(t, groups, domain)?;
        ctx.register_table("t", Arc::new(MemTable::try_new(schema, parts)?))?;
        Ok(())
    }

    /// The answers the shared tests ask: five counts of x, four of z, and two that share nothing.
    const COUNTS: [&str; 11] = [
        "count(DISTINCT x)",
        "count(DISTINCT x) FILTER (WHERE a)",
        "count(DISTINCT x) FILTER (WHERE b OR c IS NULL)",
        "count(DISTINCT x) FILTER (WHERE y % 100 = 1)",
        "count(*)",
        "sum(y)",
        "count(DISTINCT z)",
        "count(DISTINCT z) FILTER (WHERE a)",
        "count(DISTINCT z) FILTER (WHERE NOT b)",
        "count(DISTINCT z) FILTER (WHERE y < 0)",
        "count(DISTINCT x) FILTER (WHERE a AND b)",
    ];

    /// `SELECT keys, counts FROM t filter GROUP BY keys ORDER BY keys` (no keys: a plain aggregate over all rows).
    fn query(keys: &[&str], counts: &[&str], filter: &str) -> String {
        let select: Vec<&str> = keys.iter().copied().chain(counts.iter().copied()).collect();
        let group = if keys.is_empty() { String::new() } else { format!(" GROUP BY {} ORDER BY {}", keys.join(", "), keys.join(", ")) };
        format!("SELECT {} FROM t{}{}", select.join(", "), filter, group)
    }

    /// The counts asked together answer as each asked alone does, row for row; a plan with keys holds exactly two sets
    /// (x's and z's), and no aggregate in it is DISTINCT any longer (the names still say DISTINCT, so the text can't tell).
    async fn check_shared(ctx: &SessionContext, keys: &[&str], filter: &str) -> anyhow::Result<()> {
        let together = query(keys, &COUNTS, filter);
        if !keys.is_empty() {
            let plan = crate::engine::sql(ctx, &together).await?.into_optimized_plan()?;
            let text = plan.display_indent().to_string();
            assert_eq!(text.matches("count_distinct_by(").count(), 2, "{together}\n{text}");
            let distinct = crate::optimize::any_step(&plan, &mut |p| {
                crate::optimize::any_expr(p, &mut |e| matches!(e, Expr::AggregateFunction(f) if f.params.distinct))
            });
            assert!(!distinct, "{together}\n{text}");
        }
        let all = rows(ctx, &together).await?;
        for (i, count) in COUNTS.iter().enumerate() {
            let alone = rows(ctx, &query(keys, &[*count], filter)).await?;
            let mine: Vec<String> = all.iter().map(|r| r.split(',').nth(keys.len() + i).unwrap_or_default().to_string()).collect();
            let want: Vec<String> = alone.iter().map(|r| r.rsplit(',').next().unwrap_or_default().to_string()).collect();
            assert_eq!(mine, want, "{count} by {keys:?}{filter}");
        }
        Ok(())
    }

    /// Counts of one column under several FILTERs answer, for each held type, as they do one query each: with one key, with
    /// two keys, over no rows (grouped, and as a plain aggregate), and with many groups and the partial step's skip, which
    /// makes the partial step send its states by `convert_to_state`.
    #[tokio::test]
    async fn counts_under_filters_share_a_set() -> anyhow::Result<()> {
        for t in [
            DataType::Int32,
            DataType::Int64,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Date32,
            DataType::Timestamp(TimeUnit::Microsecond, None),
        ] {
            let ctx = session(true);
            register(&ctx, &t, 7, 50).await?;
            check_shared(&ctx, &["g"], "").await?;
            check_shared(&ctx, &["g", "h"], "").await?;
            check_shared(&ctx, &["g"], " WHERE g < 0").await?;
            check_shared(&ctx, &[], " WHERE g < 0").await?;

            let many = session(true);
            many.sql("SET datafusion.execution.skip_partial_aggregation_probe_rows_threshold = 100").await?;
            register(&many, &t, 3000, 5000).await?;
            check_shared(&many, &["g"], "").await?;
        }
        Ok(())
    }

    /// The table `w` for the cases that must not share: a row with x 0 and b 0, a row with a NULL, a string and a NULL.
    async fn setup_w(ctx: &SessionContext) -> anyhow::Result<()> {
        ctx.sql(
            "CREATE TABLE w AS SELECT * FROM (VALUES \
             (CAST(1 AS BIGINT), CAST(0 AS BIGINT), CAST(NULL AS BIGINT), CAST(0 AS BIGINT), 'p', true), \
             (CAST(1 AS BIGINT), CAST(5 AS BIGINT), CAST(3 AS BIGINT), CAST(2 AS BIGINT), 'q', false), \
             (CAST(2 AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(4 AS BIGINT), CAST(NULL AS VARCHAR), CAST(NULL AS BOOLEAN))\
             ) AS v(g, x, a, b, s, f)",
        )
        .await?
        .collect()
        .await?;
        Ok(())
    }

    /// Counts that the rule must leave alone: no GROUP BY, fewer than four of a column, a string, a volatile FILTER, a FILTER
    /// that may fail, and ROLLUP. The plan has no `count_distinct_by`, and the answers are those a session without the rule gives.
    #[tokio::test]
    async fn what_does_not_share() -> anyhow::Result<()> {
        let (with, without) = (session(true), session(false));
        for ctx in [&with, &without] {
            setup_w(ctx).await?;
        }
        // (four counts of `x`, the last one under `keep`)
        let four = |x: &str, keep: &str| format!("count(DISTINCT {x}), count(DISTINCT {x}) FILTER (WHERE f), count(DISTINCT {x}) FILTER (WHERE a > 0), count(DISTINCT {x}) FILTER (WHERE {keep})");
        let shared = format!("SELECT g, {} FROM w GROUP BY g", four("x", "b > 0"));
        assert!(crate::engine::sql(&with, &shared).await?.into_optimized_plan()?.display_indent().to_string().contains("count_distinct_by("), "{shared}");
        let cases = [
            format!("SELECT {} FROM w", four("x", "b > 0")),
            "SELECT g, count(DISTINCT x) FROM w GROUP BY g".to_string(),
            "SELECT g, count(DISTINCT x), count(DISTINCT x) FILTER (WHERE f), count(DISTINCT x) FILTER (WHERE a > 0), count(DISTINCT b), count(DISTINCT b) FILTER (WHERE f) FROM w GROUP BY g".to_string(),
            format!("SELECT g, {} FROM w GROUP BY g", four("s", "b > 0")),
            format!("SELECT g, {} FROM w GROUP BY g", four("x", "random() < 2.0")),
            format!("SELECT g, {} FROM w GROUP BY g", four("x", "a > 0 AND 100 / b > 2")),
            format!("SELECT g, {} FROM w GROUP BY ROLLUP (g)", four("x", "b > 0")),
        ];
        for sql in &cases {
            let plan = crate::engine::sql(&with, sql).await?.into_optimized_plan()?.display_indent().to_string();
            assert!(!plan.contains("count_distinct_by("), "{sql}\n{plan}");
            let (mut mine, mut theirs) = (rows(&with, sql).await?, rows(&without, sql).await?);
            mine.sort();
            theirs.sort();
            assert_eq!(mine, theirs, "{sql}");
        }
        Ok(())
    }

    /// An argument that fails on the rows every FILTER drops shares a set without failing: it is a column by the time the rule
    /// runs, worked out where one of the FILTERs holds.
    #[tokio::test]
    async fn an_argument_the_filters_guard_shares() -> anyhow::Result<()> {
        let (with, without) = (session(true), session(false));
        for ctx in [&with, &without] {
            setup_w(ctx).await?;
        }
        let counts = (0..4).map(|over| format!("count(DISTINCT 100 / x) FILTER (WHERE x > {over})")).collect::<Vec<_>>().join(", ");
        let sql = &format!("SELECT g, {counts} FROM w GROUP BY g ORDER BY g");
        let plan = crate::engine::sql(&with, sql).await?.into_optimized_plan()?.display_indent().to_string();
        assert!(plan.contains("count_distinct_by("), "{plan}");
        assert_eq!(rows(&with, sql).await?, rows(&without, sql).await?);
        Ok(())
    }

    /// Two grouped queries alike but for FILTER (WHERE (a OR b) AND c) and FILTER (WHERE a OR (b AND c)), in a UNION ALL, give
    /// each branch its own counts (the rows where they differ decide it), and the two calls' human displays differ, as those
    /// of CAST(y AS INT) = 1 and CAST(y AS BIGINT) = 1 do.
    #[tokio::test]
    async fn two_sets_of_other_filters_are_two() -> anyhow::Result<()> {
        let ctx = session(true);
        register(&ctx, &DataType::Int64, 7, 50).await?;
        let counts = "count(DISTINCT x), count(DISTINCT x) FILTER (WHERE a), count(DISTINCT x) FILTER (WHERE b)";
        let one = &format!("SELECT g, {counts}, count(DISTINCT x) FILTER (WHERE (a OR b) AND c) FROM t GROUP BY g");
        let two = &format!("SELECT g, {counts}, count(DISTINCT x) FILTER (WHERE a OR (b AND c)) FROM t GROUP BY g");
        let both = format!("{one} UNION ALL {two}");
        let mut want = rows(&ctx, one).await?;
        want.extend(rows(&ctx, two).await?);
        want.sort();
        let mut got = rows(&ctx, &both).await?;
        got.sort();
        assert_eq!(got, want, "each branch's own counts");
        let plan = crate::engine::sql(&ctx, &both).await?.into_optimized_plan()?.display_indent().to_string();
        assert_eq!(plan.matches("count_distinct_by(").count(), 2, "one set a branch\n{plan}");

        let call = |keep: Expr| udaf().call(vec![col("x"), keep]).human_display().to_string();
        let (p, q) = (col("a").or(col("b")).and(col("c")), col("a").or(col("b").and(col("c"))));
        assert_ne!(call(p), call(q), "the two sets' human displays");
        let as_type = |t: DataType| call(cast_expr(col("y"), t).eq(lit(1i64)));
        assert_ne!(as_type(DataType::Int32), as_type(DataType::Int64), "the casts' types are told");
        Ok(())
    }

    /// A subquery's and a HAVING's counts answer as they do without the rule, with the same names and types; a correlated
    /// scalar subquery that adds two such counts answers 0 (not NULL) for a key with no rows.
    #[tokio::test]
    async fn subqueries_and_having_answer_as_without_the_rule() -> anyhow::Result<()> {
        let (with, without) = (session(true), session(false));
        for ctx in [&with, &without] {
            register(ctx, &DataType::Int64, 7, 50).await?;
            ctx.sql("CREATE TABLE k AS SELECT v AS g FROM generate_series(0, 8) AS s(v)").await?.collect().await?;
        }
        let cases = [
            "SELECT g, count(DISTINCT x) FILTER (WHERE a) * 2 AS d, count(DISTINCT x) FILTER (WHERE b) AS e, count(DISTINCT x) - count(DISTINCT x) FILTER (WHERE c) AS f FROM t GROUP BY g ORDER BY d, g",
            "SELECT g, count(DISTINCT x) FILTER (WHERE a) AS p FROM t GROUP BY g HAVING count(DISTINCT x) > count(DISTINCT x) FILTER (WHERE a) \
             AND count(DISTINCT x) FILTER (WHERE b) + count(DISTINCT x) FILTER (WHERE c) > 0 ORDER BY g",
            "SELECT k.g, (SELECT count(DISTINCT x) FILTER (WHERE a) + count(DISTINCT x) FILTER (WHERE b) + count(DISTINCT x) FILTER (WHERE c) + count(DISTINCT x) FROM t WHERE t.g = k.g) AS s FROM k ORDER BY k.g",
        ];
        for sql in cases {
            let plan = crate::engine::sql(&with, sql).await?.into_optimized_plan()?.display_indent().to_string();
            assert!(plan.contains("count_distinct_by("), "{sql}\n{plan}");
            let (mine, theirs) = (answer(&with, sql).await?, answer(&without, sql).await?);
            assert_eq!(mine, theirs, "{sql}");
        }
        let (_, empty_keys) = answer(&with, cases[2]).await?;
        assert!(empty_keys.contains(&"7,0".to_string()) && empty_keys.contains(&"8,0".to_string()), "{empty_keys:?}");
        Ok(())
    }

    /// A query's column names and types, then its rows (sorted as the query gives them).
    async fn answer(ctx: &SessionContext, sql: &str) -> anyhow::Result<(Vec<String>, Vec<String>)> {
        let df = crate::engine::sql(ctx, sql).await?;
        let shape: Vec<String> = df.schema().fields().iter().map(|f| format!("{}:{}", f.name(), f.data_type())).collect();
        Ok((shape, rows(ctx, sql).await?))
    }
}
