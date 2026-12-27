//! A join that leaves rows out by their key, run as a look at the keys alone.
//!
//! A query of a table with a primary key reads its newest rows: those of the log, and those of its files whose key no newer
//! row has. The second is a join (`HashJoinExec`, `RightAnti`) of the whole table with the few keys that came since, and at a
//! thousand of them it cost a sum over 4 million rows three times the sum itself: each key made wide, hashed and looked up,
//! each batch copied for the row or two it loses, columns nobody reads of it too. `NOT EXISTS (SELECT … WHERE k = t.k)` with
//! few rows asked for is the same join.
//!
//! So where the key is a whole number, such a join reads its build side as before, and keeps its keys least first
//! (`LeftOut`). Of a batch of the other side it asks which of them lie between the batch's least and greatest key: mostly
//! none or a few. A batch none lies in goes up as it is, uncopied. A batch in the key's order, as a keyed table's files are,
//! is searched for each of the few; in any other order each row's key is looked up in a small table of bits first, and only
//! then among the keys. The rest of the rows go up in slices.
//!
//! Where the other side's rows come from columns held in memory, their scan does it (`hot::leaves`), by the ranges it knows of
//! each batch: the key's column isn't even read where they settle it, and the rest is still narrow. The join then has
//! nothing left to do for those partitions, and they wait for its keys; any other partition starts at once, and is cut here.
//!
//! What the join says beside its key (`__part < __part`: which of a table's files is newer) is settled once for each input of a
//! union, where that input has one value for all its rows: which build rows count for it. A condition of any other kind, a key
//! of another type, two keys, a NOT IN: DataFusion's join, as before. A NULL key meets nothing, so its row stays.
//!
//! The plan shows the join it was (`shown`). A copy of it over other inputs reads the same build side once with it (`Build`); a
//! plan run again from the start, as a recursive query's step is each round, is DataFusion's join.
use crate::in_turn::Kept;
use crate::kept_keys::{below, column, numbers, told};
use crate::narrow::Base;
use crate::nested_rows::ForAll;
use crate::row_keys::{self, RowKeys};
use crate::shown::{Runs, ShownExec};
use crate::unread::{Cell, Unread};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions, UInt32Array};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use datafusion::common::{internal_err, HashSet, JoinSide, JoinType, NullEquality, Result, ScalarValue};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::equivalence::AcrossPartitions;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, PhysicalExpr, SendableRecordBatchStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};

/// The keys whose rows are left out, once they are known: a join's above, which tells them as it has read them (a scan that leaves
/// them out shares them with it), or those of `of`.
#[derive(Debug, Default)]
pub(crate) struct LeftOut {
    keys: OnceLock<Vec<KeySet>>,
    off: AtomicBool, // (its scan leaves nothing out any more: the join above does)
    of: Vec<KeysOf>,
    takes: Takes,
}

/// Which rows a scan told keys to leave out gives.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub(crate) enum Takes {
    /// Those of no such key; one with no key is one: a NULL meets nothing.
    #[default]
    Rest,
    /// Those of no such key that have one, where a NULL is a key as any other (a GROUP BY's).
    Apart,
    /// The others: those of such a key, and those with none.
    Theirs,
}

/// Some rows' keys: whole numbers or dates, or any others, of one column or several.
#[derive(Debug, Clone)]
pub(crate) enum KeySet {
    Numbers(Arc<Keys>),
    Rows(Arc<RowKeys>),
}

impl KeySet {
    /// May any lie there? (Only of whole numbers is it known.)
    pub(crate) fn any_between(&self, ends: Option<(i64, i64)>) -> bool {
        match (self, ends) {
            (KeySet::Numbers(keys), Some(ends)) => !keys.between(ends).is_empty(),
            _ => true,
        }
    }

    fn numbers(&self) -> Option<&Keys> { if let KeySet::Numbers(keys) = self { Some(keys) } else { None } }
}

/// The keys of some rows, for all that leave them out.
#[derive(Debug, Clone)]
pub(crate) enum KeysOf {
    Known(KeySet),
    Read(Arc<KeysRead>),
}

/// The keys a plan's rows are, read once as the first scan that leaves them out runs.
#[derive(Debug)]
pub(crate) struct KeysRead {
    plan: Arc<dyn ExecutionPlan>,
    keys: ForAll<KeySet>,
}

impl KeysRead {
    pub(crate) fn of(plan: Arc<dyn ExecutionPlan>) -> KeysOf { KeysOf::Read(Arc::new(KeysRead { plan, keys: ForAll::default() })) }

    fn get(&self, ctx: &Arc<TaskContext>) -> impl Future<Output = Result<KeySet>> + Send + 'static {
        let (plan, ctx) = (self.plan.clone(), ctx.clone());
        self.keys.get(move || async move {
            let room = MemoryConsumer::new("KeysLeftOut").register(ctx.memory_pool());
            let number = row_keys::is_number(plan.schema().fields().iter().map(|f| f.data_type()));
            let mut rows = crate::in_task::rows(plan, ctx)?;
            let (mut keys, mut batches, mut size) = (vec![], vec![], RecordBatchMemoryCounter::new());
            while let Some(b) = rows.try_next().await? {
                if number {
                    room.try_grow(b.num_rows() * 8)?;
                    keys.extend(whole(b.column(0))?.into_iter().flatten());
                } else if b.num_rows() > 0 {
                    room.try_grow(size.count_batch(&b) + b.num_rows() * RowKeys::BYTES)?;
                    batches.push(b.columns().to_vec());
                }
            }
            Ok(match number {
                true => KeySet::Numbers(Arc::new(Keys::new(keys, Some(room))?)),
                false => KeySet::Rows(Arc::new(RowKeys::of(batches, Some(room))?)),
            })
        }.boxed())
    }
}

/// Some rows' keys.
#[derive(Debug)]
pub(crate) struct Keys {
    least_first: Vec<i64>, // (each once)
    look: OnceLock<Look>,  // (made for a batch that isn't in the key's order)
    _room: Option<MemoryReservation>, // (none: another's count has them)
}

/// The keys as a row in no order is looked up among them.
#[derive(Debug)]
enum Look {
    /// A bit for each number from the least key on: keys that lie close.
    Close(Vec<u64>),
    /// A bit for each key, its place the high bits of the key times a big odd number, so most rows that have none of them are told by it; and the keys.
    Apart(Vec<u64>, HashSet<i64>),
}

impl Look {
    /// The bits a key takes: of keys that lie close at most so many, of others at least; one row in as many has a key's bit and not the key.
    const CLOSE: u64 = 128;
    const APART: usize = 16;

    fn of(keys: &[i64]) -> Look {
        let set = |bits: &mut Vec<u64>, at: usize| bits[at / 64] |= 1 << (at % 64);
        let span = keys.first().zip(keys.last()).map_or(0, |(least, most)| most.abs_diff(*least));
        if span < keys.len() as u64 * Look::CLOSE {
            let mut bits = vec![0; span as usize / 64 + 1];
            keys.iter().for_each(|k| set(&mut bits, k.abs_diff(keys[0]) as usize));
            return Look::Close(bits);
        }
        let mut bits = vec![0; (keys.len() * Look::APART / 64).next_power_of_two()];
        let words = bits.len();
        keys.iter().for_each(|k| set(&mut bits, place(*k, words)));
        Look::Apart(bits, keys.iter().copied().collect())
    }
}

/// The place of a key's bit among those of `words` words.
fn place(key: i64, words: usize) -> usize { ((key as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - (words * 64).trailing_zeros())) as usize }

impl Keys {
    /// What a key takes, about: itself, its bits, and in a set.
    pub(crate) const BYTES: usize = 8 + 4 + 20;

    pub(crate) fn new(mut keys: Vec<i64>, room: Option<MemoryReservation>) -> Result<Keys> {
        room.iter().try_for_each(|room| room.try_resize(keys.len() * Keys::BYTES))?;
        keys.sort(); // (in order already, or lists in order one after another, which are joined and not sorted)
        keys.dedup();
        Ok(Keys { least_first: keys, look: OnceLock::new(), _room: room })
    }

    /// These and `more`.
    pub(crate) fn and(&self, more: Vec<i64>) -> Result<Keys> { Keys::new([&self.least_first[..], &more[..]].concat(), None) }

    /// Those of them from the one of `ends` to the other.
    fn between(&self, ends: (i64, i64)) -> &[i64] {
        let all = &self.least_first;
        &all[all.partition_point(|k| *k < ends.0)..all.partition_point(|k| *k <= ends.1)]
    }
}

#[cfg(test)]
impl PartialEq<Vec<i64>> for Keys {
    fn eq(&self, all: &Vec<i64>) -> bool { self.least_first == *all }
}

/// The rows of a batch that stay: those `takes` says of the keys of `sets`. `held` are their keys less `less`; `ends`: the least and
/// greatest, where known.
fn rest<T: Copy + Ord + Into<i64>>(sets: &[KeySet], held: &[T], less: i64, nulls: Option<&NullBuffer>, ends: Option<(i64, i64)>, takes: Takes) -> Kept {
    let key = |of: T| Into::<i64>::into(of).wrapping_add(less); // (a null's slot holds any number)
    let Some(ends) = ends.or_else(|| Some((key(*held.iter().min()?), key(*held.iter().max()?)))) else { return Kept::All };
    let (mut stay, mut in_order) = (vec![], None);
    for keys in sets.iter().filter_map(KeySet::numbers) {
        let own = keys.between(ends);
        if own.is_empty() {
            continue;
        }
        if stay.is_empty() {
            stay = vec![u64::MAX; held.len().div_ceil(64)];
        }
        // (no early end: compared all at once it is a tenth of a nanosecond a row)
        if *in_order.get_or_insert_with(|| nulls.is_none() && held.windows(2).fold(true, |so, two| so & (two[0] <= two[1]))) {
            let mut at = 0;
            for &k in own {
                at += before(&held[at..], |of| key(of) < k);
                while at < held.len() && key(held[at]) == k {
                    stay[at / 64] &= !(1 << (at % 64));
                    at += 1;
                }
            }
        } else {
            match keys.look.get_or_init(|| Look::of(&keys.least_first)) {
                Look::Close(bits) => {
                    let least = keys.least_first[0];
                    cut(&mut stay, held, |of| {
                        let at = key(of).wrapping_sub(least) as u64;
                        usize::try_from(at / 64).ok().and_then(|at| bits.get(at)).map_or(0, |word| word >> (at % 64) & 1)
                    }, |_| true)
                }
                Look::Apart(bits, all) => cut(&mut stay, held, |of| {
                    let at = place(key(of), bits.len());
                    bits[at / 64] >> (at % 64) & 1
                }, |of| all.contains(&key(of))),
            }
        }
    }
    let stay = (!stay.is_empty()).then(|| BooleanBuffer::new(stay.into(), 0, held.len()));
    let stay = match (stay, nulls, takes) {
        (None, None, _) | (None, _, Takes::Rest) => None,
        (Some(stay), None, _) => Some(stay),
        (Some(stay), Some(nulls), Takes::Rest) => Some(&stay | &!nulls.inner()),
        (Some(stay), Some(nulls), _) => Some(&stay & nulls.inner()),
        (None, Some(nulls), _) => Some(nulls.inner().clone()),
    };
    match (stay, takes) {
        (None, Takes::Theirs) => Kept::At(Vec::<u32>::new().into()),
        (Some(stay), Takes::Theirs) => Kept::of(!&stay),
        (Some(stay), _) if stay.count_set_bits() < held.len() => Kept::of(stay),
        _ => Kept::All,
    }
}

/// The same by keys that are no numbers, `key` a batch's columns of them.
fn others(sets: &[KeySet], key: &[ArrayRef], takes: Takes) -> Result<Kept> {
    let rows = |set: &'_ KeySet| match set {
        KeySet::Rows(keys) => Ok(Arc::clone(keys)),
        KeySet::Numbers(_) => internal_err!("rows whose key is no number are left out by numbers"),
    };
    let sets = sets.iter().map(rows).collect::<Result<Vec<_>>>()?;
    let met = row_keys::met_by(&sets.iter().map(|keys| &**keys).collect::<Vec<_>>(), key, takes != Takes::Rest)?;
    Ok(match takes {
        Takes::Theirs => Kept::of(met),
        _ if met.count_set_bits() == 0 => Kept::All,
        _ => Kept::of(!&met),
    })
}

/// Takes from `stay`, a bit a row, the rows of `held` that `maybe` (1 or 0) and then `is` say are to go.
fn cut<T: Copy>(stay: &mut [u64], held: &[T], maybe: impl Fn(T) -> u64, is: impl Fn(T) -> bool) {
    for (word, some) in stay.iter_mut().zip(held.chunks(64)) {
        let mut left = some.iter().rev().fold(0, |all, of| all << 1 | maybe(*of));
        while left != 0 {
            let i = left.trailing_zeros();
            left &= left - 1;
            if is(some[i as usize]) {
                *word &= !(1 << i);
            }
        }
    }
}

/// How many of `all`, which are in order, come before the first that isn't `so`: looked for in steps that double, as it is near.
fn before<T: Copy>(all: &[T], so: impl Fn(T) -> bool) -> usize {
    let mut step = 1;
    while step < all.len() && so(all[step]) {
        step *= 2;
    }
    let from = step / 2;
    from + all[from..all.len().min(step + 1)].partition_point(|of| so(*of))
}

impl LeftOut {
    /// The keys of `of`, which are read once a scan needs them.
    pub(crate) fn of(of: Vec<KeysOf>) -> LeftOut {
        let known = of.iter().map(|k| match k { KeysOf::Known(keys) => Some(keys.clone()), KeysOf::Read(_) => None }).collect::<Option<Vec<_>>>();
        let out = LeftOut { of, ..LeftOut::default() };
        known.into_iter().for_each(|keys| _ = out.keys.set(keys));
        out
    }

    /// The same keys, for a scan that gives the rows `takes` says.
    pub(crate) fn taking(self, takes: Takes) -> LeftOut { LeftOut { takes, ..self } }

    /// What a plan says of it: how many reads the keys it finds out itself are of, and which rows are given.
    pub(crate) fn said(&self) -> String {
        match (self.of.len(), self.takes) {
            (0, _) => String::new(),
            (sets, Takes::Theirs) => format!(", shared={sets}"),
            (sets, _) => format!(", newer={sets}"),
        }
    }

    /// Has a read of the keys failed?
    pub(crate) fn failed(&self) -> bool { self.of.iter().any(|k| matches!(k, KeysOf::Read(read) if read.keys.failed())) }

    /// Reads the keys; None where they are known, or are for a join to tell.
    pub(crate) fn ready(self: &Arc<Self>, ctx: &Arc<TaskContext>) -> Option<impl Future<Output = Result<()>> + Send + 'static> {
        if self.of.is_empty() || self.keys.get().is_some() {
            return None;
        }
        let reads: Vec<_> = self.of.iter().map(|k| match k {
            KeysOf::Known(keys) => std::future::ready(Ok(keys.clone())).boxed(),
            KeysOf::Read(read) => read.get(ctx).boxed(),
        }).collect();
        let to = self.clone();
        Some(async move {
            _ = to.keys.set(futures::future::try_join_all(reads).await?); // (another scan may have: the same)
            Ok(())
        })
    }

    /// The rows of a batch that stay, for a scan: all of them where a join above leaves them out, which told no keys or whose scan
    /// this is no more (`rest`).
    pub(crate) fn scanned(&self, key: &mut [Cell], ends: Option<(i64, i64)>) -> Result<Kept> {
        if self.off() || self.of.is_empty() && self.keys.get().is_none() { Ok(Kept::All) } else { self.rest(key, ends) }
    }

    /// Are its keys found by a hash? It takes longer than most filters: they go first (`unread::Sifted`).
    pub(crate) fn by_hash(&self) -> bool { matches!(self.keys.get().and_then(|keys| keys.first()), Some(KeySet::Rows(_))) }

    /// Those of the rows `kept` that stay, of a batch whose key's columns are `key`.
    pub(crate) fn among(&self, key: &mut [Cell], kept: Kept) -> Result<Kept> {
        let rows = key.first().map_or(0, |c| c.array.len());
        let at = match kept {
            Kept::All => return self.scanned(key, None),
            Kept::At(at) => at,
            Kept::Some(mask) => mask.set_indices().map(|i| i as u32).collect(),
        };
        let mut some = key.iter().map(|c| c.at(&at)).collect::<Result<Vec<_>>>()?;
        let stay: UInt32Array = match self.scanned(&mut some, None)? {
            Kept::All => at,
            Kept::At(of) => of.values().iter().map(|&i| at.value(i as usize)).collect(),
            Kept::Some(mask) => mask.set_indices().map(|i| at.value(i)).collect(),
        };
        if stay.len() * 5 <= rows {
            return Ok(Kept::At(stay));
        }
        let mut mask = vec![0u64; rows.div_ceil(64)];
        stay.values().iter().for_each(|&row| mask[row as usize / 64] |= 1 << (row % 64));
        Ok(Kept::Some(BooleanBuffer::new(mask.into(), 0, rows)))
    }

    /// The rows of a batch that stay, by `key`, its key's columns as they are held; `ends`: a number's least and greatest, where known.
    fn rest(&self, key: &mut [Cell], ends: Option<(i64, i64)>) -> Result<Kept> {
        let Some(keys) = self.keys.get() else { return internal_err!("rows are left out by keys that weren't read") };
        let [key] = key else { return others(keys, &wide(key)?, self.takes) };
        if matches!(keys.first(), Some(KeySet::Rows(_))) {
            return others(keys, &wide(std::slice::from_mut(key))?, self.takes);
        }
        let less = match key.from {
            Base::Itself => 0,
            Base::Least(least) => least as i64,
            Base::Counts { .. } => return internal_err!("a key held as a count of steps"),
        };
        let held = key.array.to_data();
        Ok(numbers!(held, |all| rest(keys, &all[..key.array.len()], less, held.nulls(), ends, self.takes), return internal_err!("a key of the type {}", key.of)))
    }

    fn off(&self) -> bool { self.off.load(Relaxed) }
}

/// A key's columns as a query reads them.
fn wide(key: &mut [Cell]) -> Result<Vec<ArrayRef>> { key.iter_mut().map(|c| c.read(None)).collect() }

/// The build side of such a join, read once for all its copies.
#[derive(Debug)]
struct Build {
    plan: Arc<dyn ExecutionPlan>,
    read: ForAll<Arc<Read>>,
}

impl Build {
    fn of(j: &HashJoinExec) -> Arc<Build> { Arc::new(Build { plan: j.left().clone(), read: ForAll::default() }) }
}

/// Its rows: the columns the join's condition reads, and each key, the least first, with its batch and place there (a NULL is none).
#[derive(Debug)]
struct Read {
    beside: Vec<RecordBatch>,
    keys: Vec<(i64, u32, u32)>,
    _room: MemoryReservation,
}

/// One input of the union that the join's other side is, or that side itself.
#[derive(Debug, Clone)]
struct Input {
    partitions: usize,
    key: usize,                  // (its column's place)
    given: Arc<[Option<ScalarValue>]>, // the value of each column of the join's condition that is its own: one for all its rows
    out: Arc<LeftOut>,
    scans: bool, // (its scans leave them out)
}

/// How such a join runs (the module's doc).
#[derive(Debug)]
struct Without {
    build: Arc<Build>,
    inputs: Vec<Input>,
    ready: ForAll<()>,
    metrics: ExecutionPlanMetricsSet,
}

/// `plan`, as such a join.
fn asked(plan: &Arc<dyn ExecutionPlan>) -> Option<&HashJoinExec> {
    let j = plan.downcast_ref::<HashJoinExec>()?;
    let one = j.on().len() == 1 && j.fetch().is_none() && !j.null_aware && j.null_equality() == NullEquality::NullEqualsNothing;
    let few = *j.join_type() == JoinType::RightAnti && *j.partition_mode() == PartitionMode::CollectLeft && j.left().output_partitioning().partition_count() == 1;
    (one && few).then_some(j)
}

/// The inputs of the join's other side, and whether they are read ahead.
fn inputs(probe: &Arc<dyn ExecutionPlan>) -> (Vec<Arc<dyn ExecutionPlan>>, &Arc<dyn ExecutionPlan>) {
    let of = if probe.is::<BufferExec>() { probe.children()[0] } else { probe };
    (of.downcast_ref::<UnionExec>().map_or_else(|| vec![of.clone()], |u| u.inputs().clone()), of)
}

impl Without {
    /// How `j` runs so; None where it can't.
    fn over(j: &HashJoinExec) -> Option<Without> {
        let [(key, probed)] = j.on() else { return None };
        let at = column(probed)?;
        if !told(&key.data_type(&j.left().schema()).ok()?) || !told(j.right().schema().field(at).data_type()) {
            return None;
        }
        // (it is asked of every build row here, and by the join of those alone whose key the other side has)
        if j.filter().is_some_and(|f| crate::undecided::may_fail(f.expression(), f.schema())) {
            return None;
        }
        let given = |input: &Arc<dyn ExecutionPlan>| {
            let own = j.filter().into_iter().flat_map(|f| f.column_indices());
            own.map(|c| match c.side {
                JoinSide::Right => {
                    let e = Arc::new(Column::new(input.schema().field(c.index).name(), c.index)) as Arc<dyn PhysicalExpr>;
                    match input.equivalence_properties().is_expr_constant(&e)? {
                        AcrossPartitions::Uniform(Some(value)) => Some(Some(value)),
                        _ => None,
                    }
                }
                _ => Some(None),
            }).collect::<Option<Vec<_>>>()
        };
        let inputs = inputs(j.right()).0;
        let inputs = inputs.iter().map(|i| Some(Input { partitions: i.output_partitioning().partition_count(), key: at, given: given(i)?.into(), out: Arc::default(), scans: false }));
        Some(Without { build: Build::of(j), inputs: inputs.collect::<Option<_>>()?, ready: ForAll::default(), metrics: ExecutionPlanMetricsSet::new() })
    }

    /// Reads the build side and tells each input's keys.
    fn ready(&self, j: &HashJoinExec, ctx: &Arc<TaskContext>) -> impl Future<Output = Result<()>> + Send + 'static {
        let (plan, key, filter) = (self.build.plan.clone(), j.on()[0].0.clone(), j.filter().cloned());
        let beside: Vec<usize> = filter.iter().flat_map(|f| f.column_indices()).filter(|c| c.side == JoinSide::Left).map(|c| c.index).collect();
        let with = ctx.clone();
        let read = self.build.read.get(move || async move {
            let mut rows = plan.execute(0, with.clone())?;
            let room = MemoryConsumer::new("KeysLeftOut").register(with.memory_pool());
            let (mut keys, mut held, mut counter) = (vec![], vec![], RecordBatchMemoryCounter::new());
            while let Some(b) = rows.try_next().await? {
                let own = whole(&key.evaluate(&b)?.into_array(b.num_rows())?)?;
                let beside = b.project(&beside)?;
                room.try_grow(own.len() * size_of::<(i64, u32, u32)>() + counter.count_batch(&beside))?;
                keys.extend(own.into_iter().enumerate().filter_map(|(i, k)| Some((k?, held.len() as u32, i as u32))));
                held.push(beside);
            }
            keys.sort_unstable(); // (once, for all the inputs)
            Ok(Arc::new(Read { beside: held, keys, _room: room }))
        }.boxed());
        let to: Vec<_> = self.inputs.iter().map(|i| (i.given.clone(), i.out.clone())).collect();
        let pool = ctx.memory_pool().clone();
        self.ready.get(move || async move {
            let read = read.await?;
            for (given, out) in to {
                let counts = filter.as_ref().map(|f| read.beside.iter().map(|b| counts(f, &given, b)).collect::<Result<Vec<_>>>()).transpose()?;
                let mine = read.keys.iter().filter(|(_, b, i)| counts.as_ref().is_none_or(|c| c[*b as usize].value(*i as usize)));
                let keys = mine.map(|(k, ..)| *k).collect();
                let room = MemoryConsumer::new("KeysLeftOut").register(&pool);
                _ = out.keys.set(vec![KeySet::Numbers(Arc::new(Keys::new(keys, Some(room))?))]); // (a copy of the join may have: the same)
            }
            Ok(())
        }.boxed())
    }
}

/// The rows of `beside`, a build side's, that the join's condition is true of beside an input's rows (`given`).
fn counts(filter: &JoinFilter, given: &[Option<ScalarValue>], beside: &RecordBatch) -> Result<BooleanBuffer> {
    let n = beside.num_rows();
    let mut own = beside.columns().iter();
    let columns = given.iter().map(|value| match value {
        Some(value) => value.to_array_of_size(n),
        None => own.next().cloned().map_or_else(|| internal_err!("a condition of more columns than were read"), Ok),
    });
    let b = RecordBatch::try_new_with_options(filter.schema().clone(), columns.collect::<Result<_>>()?, &RecordBatchOptions::new().with_row_count(Some(n)))?;
    let is = filter.expression().evaluate(&b)?.into_array(n)?;
    let is = is.as_boolean();
    Ok(is.nulls().map_or_else(|| is.values().clone(), |valid| is.values() & valid.inner()))
}

/// The whole numbers of an array.
pub(crate) fn whole(of: &ArrayRef) -> Result<Vec<Option<i64>>> {
    let held = of.to_data();
    let nulls = held.nulls();
    let valid = |i: usize| nulls.is_none_or(|n| n.is_valid(i));
    Ok(numbers!(held, |all| all[..of.len()].iter().enumerate().map(|(i, &k)| valid(i).then_some(k.into())).collect(), return internal_err!("a key of the type {}", of.data_type())))
}

impl Runs for Without {
    /// (Another plan of the same rows: what each input is given stands, and its keys.)
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        let Some(j) = asked(plan) else { return Ok(None) };
        let now = inputs(j.right()).0;
        if now.len() != self.inputs.len() {
            return Ok(None);
        }
        let inputs = now.iter().zip(&self.inputs).map(|(plan, i)| {
            let scans = below(plan, i.key, &|scan, c| crate::unread::leaves(scan, c, &i.out), true)?.is_some();
            Ok(Input { partitions: plan.output_partitioning().partition_count(), scans, ..i.clone() })
        });
        let build = if Arc::ptr_eq(j.left(), &self.build.plan) { self.build.clone() } else { Build::of(j) };
        Ok(Some(Arc::new(Without { build, inputs: inputs.collect::<Result<_>>()?, ready: ForAll::default(), metrics: self.metrics.clone() })))
    }

    /// (Its build side's rows may be others now.)
    fn reset(&self, _: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        self.inputs.iter().for_each(|i| i.out.off.store(true, Relaxed));
        Ok(None)
    }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let Some(j) = shown.downcast_ref::<HashJoinExec>() else { return internal_err!("a join leaves rows out, not {}", shown.name()) };
        let ready = self.ready(j, &ctx);
        let mut before = partition;
        let Some(input) = self.inputs.iter().find(|i| before < i.partitions || { before -= i.partitions; false }) else { return internal_err!("no partition {partition}") };
        let (key, out) = (input.key, input.out.clone());
        let columns = j.projection.as_ref().map(|c| c.to_vec());
        let schema = shown.schema();
        let time = BaselineMetrics::new(&self.metrics, partition);
        let scans = input.scans && !out.off();
        let (probe, to) = (j.right().clone(), schema.clone());
        // (one whose scan waits for the keys isn't read ahead)
        let rows = if scans { None } else { Some(probe.execute(partition, ctx.clone())?) };
        let cut = async move {
            ready.await?;
            let rows = match rows {
                Some(rows) => rows,
                None => inputs(&probe).1.execute(partition, ctx)?,
            };
            Ok::<_, datafusion::common::DataFusionError>(rows.map(move |b| {
                let _time = time.elapsed_compute().timer();
                let mut b = Unread::from(b?);
                let kept = if scans && !out.off() { Kept::All } else { out.rest(&mut b.cells[key..=key], None)? }; // (a scan that stopped meanwhile: the rest are left out here)
                let b = b.kept(kept, columns.as_deref())?.whole(&to)?;
                time.record_output(b.num_rows());
                Ok(b)
            }).try_filter(|b| std::future::ready(b.num_rows() > 0)))
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, cut.into_stream().try_flatten())))
    }

    fn metrics(&self) -> Option<MetricsSet> { Some(self.metrics.clone_inner()) }
}

/// Has such joins run so (the module's doc). After the rules that go by where the joins, their filters and their scans are, but
/// for `best_pages`, which reads one it finds in two runs; and as `kept_keys::KeysInScan`, not on a spread query's slices as they are planned, and on each step's own plan as it runs.
#[derive(Debug, Default)]
pub struct LeavesOut {
    step: bool,
}

impl LeavesOut {
    pub fn in_step() -> Self { LeavesOut { step: true } }
}

impl crate::optimize::PhysicalLooks for LeavesOut {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { crate::optimize::any_exec(plan, &mut |p| asked(p).is_some()) }
}

impl PhysicalOptimizerRule for LeavesOut {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !self.step && crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        crate::optimize::execs_up(plan, &mut |p| {
            let Some(j) = asked(&p).filter(|_| ShownExec::as_is(&p)) else { return Ok(Transformed::no(p)) };
            let (Some(at), (all, of)) = (column(&j.on()[0].1), inputs(j.right())) else { return Ok(Transformed::no(p)) };
            let Some(runs) = Without::over(j) else { return Ok(Transformed::no(p)) };
            let now = all.iter().zip(&runs.inputs).map(|(input, i)| {
                Ok(below(input, at, &|scan, c| crate::unread::leaving(scan, c, &i.out), true)?.unwrap_or_else(|| input.clone()))
            });
            let mut now = now.collect::<Result<Vec<_>>>()?;
            let of = if of.is::<UnionExec>() { replace_children_if_necessary(of.clone(), now)? } else { now.remove(0) };
            let probe = if j.right().is::<BufferExec>() { replace_children_if_necessary(j.right().clone(), vec![of])? } else { of };
            let join = replace_children_if_necessary(p.clone(), vec![j.left().clone(), probe])?;
            let runs = runs.again(&join)?;
            Ok(Transformed::yes(ShownExec::over(join, runs)))
        })
        .data()
    }

    fn name(&self) -> &str { "leaves_out" }

    fn schema_check(&self) -> bool { true }
}

#[cfg(all(test, feature = "lake"))]
mod tests {
    use super::*;
    use crate::unread::tests::{held, ran, rows_of, session_of};
    use datafusion::arrow::array::{Date32Array, Int16Array, Int32Array, Int64Array, Int8Array, StringArray, UInt32Array};
    use datafusion::prelude::SessionContext;

    /// The keys, as a join told them.
    fn out(keys: &[i64]) -> LeftOut {
        // (as two sets of them, which overlap)
        let set = |keys: &[i64]| KeysOf::Known(KeySet::Numbers(Arc::new(Keys::new(keys.to_vec(), None).unwrap())));
        LeftOut::of(vec![set(&keys[..keys.len() * 2 / 3]), set(&keys[keys.len() / 3..])])
    }

    fn picked(kept: Kept, rows: usize) -> Vec<usize> {
        match kept {
            Kept::All => (0..rows).collect(),
            Kept::Some(mask) => mask.set_indices().collect(),
            Kept::At(at) => at.values().iter().map(|&i| i as usize).collect(),
        }
    }

    /// Of a batch in order, in no order, with nulls and with a key on many rows, held wide or narrow, in each type, those rows
    /// stay whose key isn't one of the keys, whether or not the batch's ends are known; and where a NULL is a key as any other,
    /// those that have one, and all the others.
    #[test]
    fn the_rows_that_stay_are_those_of_no_key() {
        let orders: [(&str, Vec<Option<i64>>); 6] = [
            ("in order", (0..3000).map(|i| Some(i * 3 - 4000)).collect()),
            ("in order, each key often", (0..3000).map(|i| Some(i / 40)).collect()),
            ("in no order", (0..3000).map(|i| Some(i * 7919 % 3001 - 500)).collect()),
            ("with nulls", (0..3000).map(|i| (i % 5 != 0).then_some(i)).collect()),
            ("one row", vec![Some(7)]),
            ("none", vec![]),
        ];
        let sets: [Vec<i64>; 6] = [vec![], vec![7], vec![-4000, -1, 0, 1, 2, 4997, i64::MAX, i64::MIN], (0..3000).step_by(2).collect(), (-5000..5000).collect(), vec![7, 7, 100_000]];
        for (order, rows) in &orders {
            let arrays: [ArrayRef; 4] = [
                Arc::new(Int64Array::from(rows.clone())),
                Arc::new(Int32Array::from_iter(rows.iter().map(|k| k.map(|k| k as i32)))),
                Arc::new(Int16Array::from_iter(rows.iter().map(|k| k.map(|k| k as i16)))),
                Arc::new(Date32Array::from_iter(rows.iter().map(|k| k.map(|k| k as i32)))),
            ];
            for keys in &sets {
                let asked: [(Takes, &dyn Fn(Option<i64>) -> bool); 3] = [
                    (Takes::Rest, &|k| k.is_none_or(|k| !keys.contains(&k))),
                    (Takes::Apart, &|k| k.is_some_and(|k| !keys.contains(&k))),
                    (Takes::Theirs, &|k| k.is_none_or(|k| keys.contains(&k))),
                ];
                let asked = asked.map(|(takes, stays)| (out(keys).taking(takes), (0..rows.len()).filter(|&i| stays(rows[i])).collect::<Vec<_>>()));
                let known = rows.iter().flatten().fold(None, |ends: Option<(i64, i64)>, &k| Some(ends.map_or((k, k), |(a, b)| (a.min(k), b.max(k)))));
                for a in &arrays {
                    for (cell, ends) in [(Cell::from(a.clone()), None), (Cell::from(a.clone()), known), (held(a.clone()), None), (held(a.clone()), known)] {
                        for (out, want) in &asked {
                            let got = picked(out.rest(&mut [cell.clone()], ends).unwrap(), rows.len());
                            assert_eq!(got, *want, "{order}, {} as {}, {:?} of keys {:?}, ends {ends:?}", a.data_type(), cell.array.data_type(), out.takes, &keys[..keys.len().min(8)]);
                        }
                    }
                }
            }
        }
    }

    /// 40 batches of 1,000 rows of a key `k`, in order, `u` the same numbers in no order, `v`, and a text; `few` keys, `none`
    /// of them, some with a NULL, and texts.
    fn session(without: &str) -> SessionContext {
        let batches: Vec<RecordBatch> = (0..40i64).map(|b| {
            let of = move || b * 1000..b * 1000 + 1000;
            let columns: [(&str, ArrayRef); 7] = [
                ("k", Arc::new(Int64Array::from_iter_values(of()))),
                ("u", Arc::new(Int64Array::from_iter(of().map(|i| (i % 11 != 0).then_some(i * 7919 % 40_000))))),
                ("d", Arc::new(Date32Array::from_iter_values(of().map(|i| (i % 900) as i32)))),
                ("v", Arc::new(Int64Array::from_iter_values(of().map(|i| i % 100)))),
                ("w", Arc::new(UInt32Array::from_iter_values(of().map(|i| 3_000_000_000 + i as u32)))),
                ("tiny", Arc::new(Int8Array::from_iter_values(of().map(|i| (i % 100) as i8)))),
                ("s", Arc::new(StringArray::from_iter_values(of().map(|i| format!("text {i}"))))),
            ];
            RecordBatch::try_from_iter(columns).unwrap()
        }).collect();
        let ctx = session_of(&batches, without);
        let few = RecordBatch::try_from_iter([
            ("k", Arc::new(Int64Array::from(vec![Some(7), Some(3001), None, Some(39_999), Some(7), Some(50_000)])) as ArrayRef),
            ("part", Arc::new(Int64Array::from(vec![0, 1, 0, 2, 1, 0])) as ArrayRef),
            ("i", Arc::new(Int32Array::from(vec![7, 8, 9, 10, 11, 12])) as ArrayRef),
            ("w", Arc::new(Int64Array::from_iter_values((0..6).map(|i| 3_000_000_005 + i * 7))) as ArrayRef),
            ("d", Arc::new(Date32Array::from(vec![1, 2, 3, 899, 900, 901])) as ArrayRef),
            ("s", Arc::new(StringArray::from(vec!["text 1", "text 2", "x", "y", "z", ""])) as ArrayRef),
        ]).unwrap();
        ctx.register_batch("none", few.slice(0, 0)).unwrap();
        ctx.register_batch("few", few).unwrap();
        ctx
    }

    /// Such a join gives the rows DataFusion's gives, over columns held in memory and over rows that come any other way, and
    /// runs so where it can; the plan reads as it did.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_join_that_leaves_rows_out_gives_the_joins_own_rows() {
        let (now, plain) = (session(""), session("leaves_out"));
        let whole = "SELECT count(*), sum(v), min(k), max(u), max(s) FROM t WHERE NOT EXISTS";
        // (the text, whether it runs so, and in how many of its scans)
        for (sql, so, scans) in [
            (format!("{whole} (SELECT 1 FROM few WHERE few.k = t.k)"), true, 1),
            (format!("{whole} (SELECT 1 FROM few WHERE few.k = t.u)"), true, 1),
            (format!("{whole} (SELECT 1 FROM few WHERE few.d = t.d)"), true, 1),
            (format!("{whole} (SELECT 1 FROM few WHERE few.i = t.k)"), true, 1),
            (format!("{whole} (SELECT 1 FROM none WHERE none.k = t.k)"), true, 1),
            (format!("{whole} (SELECT 1 FROM t b WHERE b.k = t.k AND b.v < 90)"), true, 1),
            (format!("{whole} (SELECT 1 FROM few WHERE few.k = t.k) AND v > 50 AND s LIKE '%7'"), true, 1),
            // (two such joins of one scan)
            (format!("{whole} (SELECT 1 FROM few WHERE few.k = t.k) AND NOT EXISTS (SELECT 1 FROM few WHERE few.part = t.v)"), true, 2),
            // (a condition with one value for each input of the union, as a keyed table's files)
            ("SELECT p, count(*), sum(v) FROM (SELECT k, v, 0 AS p FROM t WHERE v < 9 UNION ALL SELECT k, v, 1 AS p FROM t UNION ALL SELECT k, v, 2 AS p FROM t) x WHERE NOT EXISTS (SELECT 1 FROM few WHERE few.k = x.k AND few.part < x.p) GROUP BY p".into(), true, 3),
            // (a column held as another type than it is joined as: its scan leaves none out, the join does)
            (format!("{whole} (SELECT 1 FROM few WHERE few.w = t.w)"), true, 0),
            (format!("{whole} (SELECT 1 FROM few WHERE few.k = t.tiny)"), true, 0),
            // (a condition that fails on a row whose key the other side doesn't have, which no join asks it of)
            ("SELECT p, count(*), sum(v) FROM (SELECT k, v, 0 AS p FROM t UNION ALL SELECT k, v, 1 AS p FROM t) x WHERE NOT EXISTS (SELECT 1 FROM few WHERE few.k = x.k AND 7 / (few.k - 50000) < x.p) GROUP BY p ORDER BY p".into(), false, 0),
            // (no value for all its rows; another type; two keys; a NOT IN)
            ("SELECT count(*), sum(v) FROM t WHERE NOT EXISTS (SELECT 1 FROM few WHERE few.k = t.k AND few.part < t.v)".into(), false, 0),
            (format!("{whole} (SELECT 1 FROM few WHERE few.s = t.s)"), false, 0),
            (format!("{whole} (SELECT 1 FROM few WHERE few.k = t.k AND few.part = t.v)"), false, 0),
            ("SELECT count(*) FROM t WHERE k NOT IN (SELECT k FROM few WHERE k IS NOT NULL)".into(), false, 0),
            // (rows of a join, and rows a step has worked on: no scan of their own)
            ("SELECT count(*), sum(x.v) FROM (SELECT DISTINCT k + 1 AS k, v FROM t) x WHERE NOT EXISTS (SELECT 1 FROM few WHERE few.k = x.k)".into(), true, 0),
        ] {
            let ((plan, rows), (before, want)) = (ran(&now, &sql).await, ran(&plain, &sql).await);
            assert_eq!(rows, want, "{sql}");
            let text = |p: &Arc<dyn ExecutionPlan>| datafusion::physical_plan::displayable(p.as_ref()).indent(true).to_string();
            assert_eq!(text(&plan), text(&before), "{sql}");
            let said = format!("{plan:?}");
            assert_eq!(said.contains("Without {"), so, "{sql}\n{}", text(&plan));
            assert_eq!(said.matches("scans: true").count(), scans, "{sql}\n{}", text(&plan));
            // (run again, as a recursive query runs its step: made ready anew each time)
            for _ in 0..2 {
                let anew = datafusion::physical_plan::execution_plan::reset_plan_states(plan.clone()).unwrap();
                assert_eq!(rows_of(&now, anew).await, want, "{sql}, run again");
            }
        }
    }
}
