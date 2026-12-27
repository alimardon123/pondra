//! An aggregate over a frame of the rows around each, for `windows_by_batch`: where each row's frame starts and ends, and the
//! aggregate over it. The rows come sorted by group and order, so both ends only move forward within a group: the rows a frame
//! takes in are added, and those it leaves are taken out.
//!
//! A count, a sum of whole numbers or DECIMALs and an average of them need no adding and taking out (`Exact`): with each row's
//! total of all the rows before it, a frame's sum is the difference of two. The aggregate then finishes them all at once, from
//! the partial states it would merge from another node, so a sum past a BIGINT is refused in its own words. A max or a min of
//! numbers, dates and moments keeps the values that may yet be a frame's (`Best`). A sum, an average, a variance or a correlation
//! of DOUBLEs reads its rows itself (`slides::ByRow`). Any other aggregate is DataFusion's own accumulator, given the same rows as DataFusion's window gives it (`Fold::Each`).
use crate::answer::values_size;
use crate::checked::unfiltered;
use crate::order_keys::one_nan;
use crate::packed_sort::{placed, places, Places};
use crate::slides::{self, ByRow};
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, Decimal128Array, Float64Array, Int64Array, RecordBatch, Scalar, UInt32Array, UInt64Array};
use datafusion::arrow::compute::{cast, take, SortOptions};
use datafusion::arrow::compute::kernels::numeric::{add, sub};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Int64Type, Schema};
use datafusion::common::{internal_err, Result, ScalarValue};
use datafusion::logical_expr::{Accumulator, EmitTo, WindowFrameBound, WindowFrameUnits};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::window::{PlainAggregateWindowExpr, SlidingAggregateWindowExpr, WindowExpr};
use datafusion::physical_expr::PhysicalSortExpr;
use std::collections::VecDeque;
use std::iter::repeat_n;
use std::sync::Arc;

/// Where a frame starts, or ends.
#[derive(Debug, Clone)]
enum Edge {
    /// At its group's first row (a start only).
    Group,
    /// So many rows after the row at hand, or before it below 0.
    Row(i64),
    /// With the row's peers.
    Peer,
    /// RANGE: where the key has come so far from the row's.
    Far(Far),
}

/// How far a RANGE frame's edge is from a row, by its key.
#[derive(Debug, Clone)]
struct Far {
    by: ScalarValue,
    /// Whether the edge is before the row, and whether its key is less there (greater, in a DESC order).
    before: bool,
    less: bool,
}

/// The one key a RANGE frame is told by, or a max or a min picks by, and how its values' places in the order are told.
#[derive(Debug, Clone)]
struct Key {
    of: PhysicalSortExpr,
    told: Told,
}

/// How a type's values are told as numbers that compare as they do.
#[derive(Debug, Clone, Copy)]
enum Told {
    /// By a place of 64 bits (`packed_sort::places`).
    Place(Places),
    /// A DECIMAL's are its own, which may take more: a sum of DECIMALs has 19 digits and more.
    Decimal,
}

/// The place of a NULL that comes before every value, or after: no value's, nor an edge's past them all (`Key::edges`).
const FIRST: i128 = i128::MIN + 1;
const LAST: i128 = i128::MAX - 1;

/// How an aggregate over a frame is worked out (`Fold`).
#[derive(Debug, Clone)]
enum How {
    Exact,
    /// The greatest of the argument by this key, and the argument's type.
    Best(Key, DataType),
    Each,
}

/// An aggregate over a frame, as it is planned.
#[derive(Debug, Clone)]
pub(crate) struct Framed {
    of: Arc<AggregateFunctionExpr>,
    from: Edge,
    to: Edge,
    key: Option<Key>,
    how: How,
}

impl Framed {
    /// `w`, over rows of `schema`, or None where DataFusion keeps it: no aggregate, one with a FILTER, GROUPS so many away, a
    /// frame to its group's end, or a key whose values aren't told as numbers.
    pub(crate) fn of(w: &Arc<dyn WindowExpr>, schema: &Schema) -> Option<Framed> {
        let of = match w.as_any().downcast_ref::<PlainAggregateWindowExpr>() {
            Some(a) => a.get_aggregate_expr(),
            None => w.as_any().downcast_ref::<SlidingAggregateWindowExpr>()?.get_aggregate_expr(),
        };
        if !unfiltered(w.as_ref()) {
            return None;
        }
        let frame = w.get_window_frame();
        let edge = |bound: &WindowFrameBound, start: bool| {
            let (by, before) = match bound {
                WindowFrameBound::CurrentRow if frame.units == WindowFrameUnits::Rows => return Some(Edge::Row(0)),
                WindowFrameBound::CurrentRow => return Some(Edge::Peer),
                WindowFrameBound::Preceding(v) if v.is_null() => return start.then_some(Edge::Group),
                WindowFrameBound::Following(v) if v.is_null() => return None,
                WindowFrameBound::Preceding(v) => (v, true),
                WindowFrameBound::Following(v) => (v, false),
            };
            match (frame.units, w.order_by()) {
                (WindowFrameUnits::Rows, _) => {
                    let ScalarValue::Int64(Some(n)) = by.cast_to(&DataType::Int64).ok()? else { return None };
                    Some(Edge::Row(if before { -n } else { n }))
                }
                (WindowFrameUnits::Range, [key]) => Some(Edge::Far(Far { by: by.clone(), before, less: before != key.options.descending })),
                _ => None,
            }
        };
        let (from, to) = (edge(&frame.start_bound, true)?, edge(&frame.end_bound, false)?);
        let key = match [&from, &to].into_iter().any(|e| matches!(e, Edge::Far(_))) {
            true => Some(key_of(w.order_by(), schema, &[&from, &to])?),
            false => None,
        };
        let how = match exact(of, schema) {
            true => How::Exact,
            false => best(of, schema).unwrap_or(How::Each),
        };
        Some(Framed { from, to, key, how, of: Arc::new(of.clone()) })
    }

    /// Whether an edge is told by where the ties are.
    pub(crate) fn peers(&self) -> bool { [&self.from, &self.to].into_iter().any(|e| matches!(e, Edge::Peer)) }

    /// Whether a row is answered once its last peer is there.
    pub(crate) fn to_peers(&self) -> bool { matches!(self.to, Edge::Peer) }

    /// How many rows past the one at hand the frame reaches, where they are counted.
    pub(crate) fn ahead(&self) -> u64 { if let Edge::Row(n) = self.to { n.max(0) as u64 } else { 0 } }
}

/// The key of `order`, where each edge's distance added to a value of it, or taken from it, has a place among its values.
fn key_of(order: &[PhysicalSortExpr], schema: &Schema, edges: &[&Edge]) -> Option<Key> {
    let [of] = order else { return None };
    let t = of.expr.data_type(schema).ok()?;
    let nothing = new_null_array(&t, 1);
    let has_places = edges.iter().all(|e| {
        let Edge::Far(far) = e else { return true };
        match (moved(&nothing, far).map(|m| m.data_type().clone()), &t) {
            (Ok(DataType::Decimal128(_, scale)), DataType::Decimal128(_, s)) => scale == *s, // (a sum has a digit more)
            (Ok(m), t) => m == *t && !t.is_unsigned_integer(), // (below 0 it has none)
            _ => false,
        }
    });
    Some(Key { of: of.clone(), told: Told::of(&t).filter(|_| has_places)? })
}

/// Each of `keys` as far away as `far` says. An error where one is past its type's range.
fn moved(keys: &ArrayRef, far: &Far) -> Result<ArrayRef> {
    let by = Scalar::new(far.by.to_array()?);
    Ok(if far.less { sub(keys, &by)? } else { add(keys, &by)? })
}

/// Whether `of` is a count, or a sum or an average of whole numbers or DECIMALs whose sum fits in 38 digits: it is finished from
/// how many values there are and their sum (`finished`).
fn exact(of: &AggregateFunctionExpr, schema: &Schema) -> bool {
    let (Ok(state), [x]) = (of.state_fields(), &of.expressions()[..]) else { return false };
    let small = || matches!(x.data_type(schema), Ok(DataType::Decimal128(p, _)) if p <= 19); // (so many rows as there can be add 19 digits)
    let state: Vec<&DataType> = state.iter().map(|f| f.data_type()).collect();
    let field = of.field();
    let kept = match (of.fun().name(), &state[..], field.data_type()) {
        ("count", [DataType::Int64], DataType::Int64) | ("sum", [DataType::Decimal128(..)], DataType::Int64) => true,
        ("sum", [DataType::Decimal128(p, _)], DataType::Decimal128(..)) => *p < 38,
        ("avg", [DataType::Int64 | DataType::UInt64, DataType::Decimal128(..)], DataType::Float64) => true,
        ("avg", [DataType::Int64 | DataType::UInt64, DataType::Decimal128(..)], DataType::Decimal128(..)) => small(),
        _ => false,
    };
    kept && !of.is_distinct() && of.groups_accumulator_supported()
}

/// How `of` picks one of its argument's values, where it is a max or a min and those are told as numbers.
fn best(of: &AggregateFunctionExpr, schema: &Schema) -> Option<How> {
    let (descending, [x]) = (of.fun().name() == "min", &of.expressions()[..]) else { return None };
    let t = x.data_type(schema).ok()?;
    let picks = matches!(of.fun().name(), "max" | "min") && *of.field().data_type() == t && t != DataType::Boolean;
    let key = PhysicalSortExpr::new(Arc::clone(x), SortOptions { descending, nulls_first: true }); // (the best is the last in this order)
    Some(How::Best(Key { of: key, told: Told::of(&t).filter(|_| picks)? }, t))
}

/// Where a run of tied rows stands: its rows, the first of its group and the first past what is known of it, and its first and
/// first past its last tie. `n` is the run's first row in its batch.
pub(crate) struct Ties {
    pub(crate) rows: (u64, u64),
    pub(crate) group: (u64, u64),
    pub(crate) ties: (u64, u64),
    pub(crate) n: usize,
    /// Whether a group starts here.
    pub(crate) first: bool,
}

/// A framed aggregate at work: what of the rows it still needs, and the frame it is at.
pub(crate) struct Frame {
    plan: Framed,
    /// The rows of the frame at hand, which are folded.
    from: u64,
    to: u64,
    fold: Fold,
    /// The places of the rows' keys from row `keys_at`, and the places each batch taken in and not answered has its edges at.
    keys: VecDeque<i128>,
    keys_at: u64,
    edges: VecDeque<[Vec<i128>; 2]>,
}

enum Fold {
    Exact(Exact),
    Best(Best),
    /// The frame, which has the rows from `at` on still to come, its answer now and the batch at hand's, and what no rows answer.
    ByRow { frame: Box<dyn ByRow>, at: u64, said: Option<f64>, out: Vec<Option<f64>>, none: Option<f64> },
    /// The accumulator over the frame at hand, the arguments of the rows still to be added or taken out, what the accumulator said
    /// last, and the values for the batch at hand.
    Each { all: Option<Box<dyn Accumulator>>, rows: VecDeque<Kept>, said: ScalarValue, out: Vec<ScalarValue> },
}

/// How many values and their sum before row `at`, before the next, and so on to the last taken in; the group's first row's, for a
/// frame that starts there; and those of the batch at hand's frames. (Sums wrap round: the difference of two is right.)
#[derive(Default)]
struct Exact {
    at: u64,
    before: VecDeque<(i64, i128)>,
    first: (i64, i128),
    counts: Vec<i64>,
    sums: Vec<i128>,
}

/// The places of the rows that may be the best of a frame yet to come, each better than those after it; those of the rows from `at`
/// on, which no frame has taken in; and the best of each of the batch at hand's frames.
struct Best {
    key: Key,
    of: DataType,
    at: u64,
    places: VecDeque<i128>,
    stand: VecDeque<(u64, i128)>,
    picks: Vec<Option<i128>>,
}

impl Best {
    /// Takes in the rows up to `to`. Where no frame leaves a row out (`slides`), only the best of them stands.
    fn take_in(&mut self, to: u64, slides: bool) {
        for (row, place) in (self.at..to).zip(self.places.drain(..(to - self.at) as usize)) {
            if place == FIRST || !slides && self.stand.front().is_some_and(|(_, best)| *best >= place) {
                continue; // (a NULL is no value)
            }
            while self.stand.back().is_some_and(|(_, last)| *last <= place) {
                self.stand.pop_back();
            }
            self.stand.push_back((row, place));
        }
        self.at = to;
    }
}

impl Exact {
    fn before(&self, row: u64) -> (i64, i128) { self.before[(row - self.at) as usize] }
}

impl Frame {
    pub(crate) fn new(plan: Framed) -> Self {
        let fold = match &plan.how {
            How::Exact => Fold::Exact(Exact { before: VecDeque::from([(0, 0)]), ..Default::default() }),
            How::Best(key, of) => Fold::Best(Best { key: key.clone(), of: of.clone(), at: 0, places: VecDeque::new(), stand: VecDeque::new(), picks: vec![] }),
            How::Each => by_row(&plan).unwrap_or_else(|| Fold::Each { all: None, rows: VecDeque::new(), said: ScalarValue::Null, out: vec![] }),
        };
        Frame { plan, from: 0, to: 0, fold, keys: VecDeque::new(), keys_at: 0, edges: VecDeque::new() }
    }

    /// Takes in `batch`, whose first row is row `at`.
    pub(crate) fn take(&mut self, batch: &RecordBatch, at: u64) -> Result<()> {
        let n = batch.num_rows();
        let args: Vec<ArrayRef> = self.plan.of.expressions().iter().map(|e| e.evaluate(batch)?.into_array(n)).collect::<Result<_>>()?;
        match &mut self.fold {
            Fold::Each { rows, .. } => rows.push_back(Kept::new(at, args, batch)),
            Fold::Best(best) => best.places.extend(best.key.of_values(&one_nan(&args[0]))?),
            Fold::ByRow { frame, .. } => frame.take(&args.iter().map(|x| cast(x, &DataType::Float64)).collect::<Result<Vec<_>, _>>()?)?,
            Fold::Exact(exact) => {
                let (mut count, mut sum) = *exact.before.back().unwrap_or(&(0, 0));
                let mut put = |v: Option<i128>| {
                    if let Some(v) = v {
                        (count, sum) = (count + 1, sum.wrapping_add(v));
                    }
                    exact.before.push_back((count, sum));
                };
                let x = &args[0];
                match x.data_type() {
                    _ if self.plan.of.fun().name() == "count" => (0..n).for_each(|i| put(x.is_valid(i).then_some(0))),
                    DataType::Decimal128(..) => x.as_primitive::<Decimal128Type>().iter().for_each(put),
                    _ => cast(x, &DataType::Int64)?.as_primitive::<Int64Type>().iter().for_each(|v| put(v.map(i128::from))),
                }
            }
        }
        if let Some(key) = &self.plan.key {
            let values = key.of.expr.evaluate(batch)?.into_array(n)?;
            self.keys.extend(key.of_values(&values)?);
            let edges = |e: &Edge| if let Edge::Far(far) = e { key.edges(&values, far) } else { Ok(vec![]) };
            self.edges.push_back([edges(&self.plan.from)?, edges(&self.plan.to)?]);
        }
        Ok(())
    }

    /// Whether the oldest batch's last row has its frame's last row among the rows taken in, by its key, or ends otherwise.
    pub(crate) fn reached(&self) -> bool {
        let last = self.edges.front().and_then(|[_, to]| to.last());
        last.is_none_or(|edge| self.keys.back().is_some_and(|k| k > edge))
    }

    /// Answers the rows of a run of ties, or notes one answer for them all where they have one frame: how many rows the last answer
    /// is for goes to `lens`.
    pub(crate) fn answer(&mut self, at: &Ties, lens: &mut Vec<usize>) -> Result<()> {
        let (group, next) = at.group;
        if at.first {
            (self.from, self.to) = (group, group);
            match &mut self.fold {
                Fold::Exact(exact) => exact.first = exact.before(group),
                Fold::Best(best) => {
                    best.stand.clear();
                    best.places.drain(..(group - best.at) as usize); // (rows no frame of the group before took in)
                    best.at = group;
                }
                Fold::ByRow { frame, at, said, none, .. } => {
                    frame.restart((group - *at) as usize);
                    (*at, *said) = (group, *none);
                }
                Fold::Each { all, .. } => *all = None,
            }
        }
        let one = !matches!((&self.plan.from, &self.plan.to), (Edge::Row(_) | Edge::Far(_), _) | (_, Edge::Row(_) | Edge::Far(_)));
        let (rows, len) = if one { (at.rows.0..at.rows.0 + 1, (at.rows.1 - at.rows.0) as usize) } else { (at.rows.0..at.rows.1, 1) };
        for row in rows {
            let near = |n: i64| (row as i128 + i128::from(n)).clamp(group.into(), next.into()) as u64;
            let n = at.n + (row - at.rows.0) as usize;
            let place = |edges: usize| self.edges.front().map(|e| e[edges][n]);
            let from = match &self.plan.from {
                Edge::Group => group,
                Edge::Row(n) => near(*n),
                Edge::Peer => at.ties.0,
                Edge::Far(_) => self.past(self.from, next, |k| Some(k) < place(0)),
            };
            let to = match &self.plan.to {
                Edge::Row(n) => near(n.saturating_add(1)),
                Edge::Far(_) => self.past(self.to, next, |k| Some(k) <= place(1)),
                Edge::Peer | Edge::Group => at.ties.1,
            };
            self.fold_to(from, to.max(from))?;
            lens.push(len);
        }
        Ok(())
    }

    /// The first row from `row` on, before `end`, whose key's place isn't `short` of the edge.
    fn past(&self, row: u64, end: u64, short: impl Fn(i128) -> bool) -> u64 {
        let mut row = row;
        while row < end && short(self.keys[(row - self.keys_at) as usize]) {
            row += 1;
        }
        row
    }

    /// Moves the frame to `from..to`, and notes the aggregate over it.
    fn fold_to(&mut self, from: u64, to: u64) -> Result<()> {
        let (of, slides) = (&self.plan.of, !matches!(self.plan.from, Edge::Group));
        match &mut self.fold {
            Fold::Exact(exact) => {
                let (a, b) = (if slides { exact.before(from) } else { exact.first }, exact.before(to));
                exact.counts.push(b.0 - a.0);
                exact.sums.push(b.1.wrapping_sub(a.1));
            }
            Fold::Best(best) => {
                best.take_in(to.max(best.at), slides);
                while slides && best.stand.front().is_some_and(|(row, _)| *row < from) {
                    best.stand.pop_front();
                }
                best.picks.push(best.stand.front().map(|(_, place)| *place));
            }
            Fold::ByRow { frame, at, said, out, none } => {
                if (from, to) != (self.from, self.to) {
                    let answer = frame.moved((to - self.to) as usize, (from - self.from) as usize)?;
                    (*at, *said) = (to, if from == to { *none } else { answer });
                }
                out.push(*said);
            }
            Fold::Each { all, rows, said, out } => {
                let moved = all.is_none() || (from, to) != (self.from, self.to);
                let all = match all {
                    Some(all) => all,
                    None => all.insert(if slides { of.create_sliding_accumulator()? } else { of.create_accumulator()? }),
                };
                if moved && from == to {
                    // (as DataFusion's: nothing is left in it, and the answer is that of no rows)
                    each_part(rows, self.from, self.to, &mut |some| all.retract_batch(some))?;
                    *said = of.default_value(of.field().data_type())?;
                } else if moved {
                    each_part(rows, self.to, to, &mut |some| all.update_batch(some))?;
                    each_part(rows, self.from, from, &mut |some| all.retract_batch(some))?;
                    *said = all.evaluate()?;
                }
                out.push(said.clone());
            }
        }
        (self.from, self.to) = (from, to);
        Ok(())
    }

    /// The answers noted for a batch, now that all its rows have theirs, up to row `next`, and lets go of the rows no frame still to
    /// come reads.
    pub(crate) fn answers(&mut self, next: u64) -> Result<ArrayRef> {
        let need = if matches!(self.plan.from, Edge::Group) { self.to } else { self.from };
        self.edges.pop_front();
        if self.plan.key.is_some() {
            self.keys.drain(..(need - self.keys_at) as usize);
            self.keys_at = need;
        }
        match &mut self.fold {
            Fold::Exact(exact) => {
                exact.before.drain(..(need - exact.at) as usize);
                exact.at = need;
                finished(&self.plan.of, std::mem::take(&mut exact.counts), std::mem::take(&mut exact.sums))
            }
            Fold::Best(best) => {
                let least = best.key.of.options.descending;
                let picks = best.picks.drain(..).map(|p| p.map(|p| if least { !p } else { p }));
                Ok(match best.of {
                    DataType::Decimal128(digits, scale) => Arc::new(picks.collect::<Decimal128Array>().with_precision_and_scale(digits, scale)?),
                    _ => placed(&best.of, picks.map(|p| p.map(|p| p as u64)))?,
                })
            }
            Fold::ByRow { out, .. } => Ok(Arc::new(Float64Array::from(std::mem::take(out)))),
            Fold::Each { rows, out, .. } => {
                let_go(rows, need, next)?;
                ScalarValue::iter_to_array(std::mem::take(out))
            }
        }
    }

    /// The bytes held beside those of the batches from row `queued` on.
    pub(crate) fn size(&self, queued: u64) -> usize {
        let keys = self.keys.capacity() + self.edges.iter().flatten().map(Vec::capacity).sum::<usize>();
        keys * size_of::<i128>() + match &self.fold {
            Fold::Exact(exact) => exact.before.capacity() * size_of::<(i64, i128)>(),
            Fold::Best(best) => best.places.capacity() * size_of::<i128>() + best.stand.capacity() * size_of::<(u64, i128)>(),
            Fold::ByRow { frame, .. } => frame.held(),
            Fold::Each { rows, .. } => rows.iter().map(|k| k.bytes(queued)).sum(),
        }
    }
}

/// `plan`'s aggregate over DOUBLEs, where it has a frame that reads its rows itself. (One whose first row stays only as a sum or an
/// average: the others' own accumulators over it aren't those of a moving frame.)
fn by_row(plan: &Framed) -> Option<Fold> {
    let stays = matches!(plan.from, Edge::Group);
    let none = plan.of.default_value(&DataType::Float64).ok()?;
    let (ScalarValue::Float64(none), DataType::Float64) = (none, plan.of.field().data_type()) else { return None };
    let all = crate::fvar::over_doubles(plan.of.create_sliding_accumulator().ok()?);
    let frame = match slides::by_row::<crate::fsum::Exact>(all, stays) {
        Ok(frame) => frame,
        Err(_) if stays => return None,
        Err(all) => slides::by_row::<crate::pairs::Pairs>(all, stays).or_else(|all| slides::by_row::<crate::fvar::Moments>(all, stays)).ok()?,
    };
    Some(Fold::ByRow { frame, at: 0, said: none, out: vec![], none })
}

impl Told {
    fn of(t: &DataType) -> Option<Told> {
        match t {
            DataType::Decimal128(..) => Some(Told::Decimal),
            t => places(t).map(Told::Place),
        }
    }
}

impl Key {
    /// Each of `values`' place in the order, a NULL's before or after them all.
    fn of_values(&self, values: &ArrayRef) -> Result<Vec<i128>> {
        let (nulls, order) = (values.nulls(), self.of.options);
        let null = if order.nulls_first { FIRST } else { LAST };
        let place = |(i, v): (usize, i128)| match nulls.is_some_and(|n| n.is_null(i)) {
            true => null,
            // (a key that a frame's offset moved past 38 digits is still not past the NULLs; `!` turns the order round, below 0 too)
            false => (if order.descending { !v } else { v }).clamp(FIRST + 1, LAST - 1),
        };
        match self.told {
            Told::Decimal => Ok(values.as_primitive::<Decimal128Type>().values().iter().copied().enumerate().map(place).collect()),
            Told::Place(places) => {
                let mut told = vec![];
                if !places(values, &mut told) {
                    return internal_err!("a key's place is past 64 bits");
                }
                Ok(told.into_iter().map(i128::from).enumerate().map(place).collect())
            }
        }
    }

    /// Where the frame of each of `values`' rows has its edge: past every row before it, or after it, where the key there would be past
    /// its type's range.
    fn edges(&self, values: &ArrayRef, far: &Far) -> Result<Vec<i128>> {
        if let Ok(at) = moved(values, far) {
            return self.of_values(&at);
        }
        let past = if far.before { i128::MIN } else { i128::MAX };
        (0..values.len()).map(|i| moved(&values.slice(i, 1), far).map_or(Ok(past), |at| Ok(self.of_values(&at)?[0]))).collect()
    }
}

/// The columns a function reads of the rows from `at` on, which may stay when the batch they came with is answered, and their bytes:
/// `all`, and `more`, those of the columns that aren't the batch's own.
pub(crate) struct Kept {
    pub(crate) at: u64,
    pub(crate) columns: Vec<ArrayRef>,
    all: usize,
    more: usize,
}

impl Kept {
    pub(crate) fn new(at: u64, columns: Vec<ArrayRef>, batch: &RecordBatch) -> Kept {
        let sizes: Vec<(usize, bool)> = columns.iter().map(|c| (values_size(c), batch.columns().iter().any(|own| Arc::ptr_eq(own, c)))).collect();
        let of = |theirs: bool| sizes.iter().filter(|(_, own)| theirs || !own).map(|(bytes, _)| bytes).sum();
        Kept { at, all: of(true), more: of(false), columns }
    }

    /// The row after its last.
    pub(crate) fn end(&self) -> u64 { self.at + self.columns.first().map_or(0, |c| c.len() as u64) }

    /// What it adds to the bytes of the batches from row `queued` on.
    pub(crate) fn bytes(&self, queued: u64) -> usize { if self.at < queued { self.all } else { self.more } }
}

/// Lets go of the rows before `need`, where the batches up to row `next` are answered. Of the oldest batch that stays, a few rows
/// are copied out (the one row a `lag(x)` still reads), so that the others' strings go.
pub(crate) fn let_go(kept: &mut VecDeque<Kept>, need: u64, next: u64) -> Result<()> {
    while kept.front().is_some_and(|k| k.end() <= need) {
        kept.pop_front();
    }
    if let Some(k) = kept.front_mut().filter(|k| k.at < need && k.end() <= next && (k.end() - need) * 4 <= k.end() - k.at) {
        let rows = UInt64Array::from_iter_values(need - k.at..k.end() - k.at);
        for c in &mut k.columns {
            let few = take(c, &rows, None)?;
            *c = match few.data_type() {
                DataType::Utf8View => Arc::new(few.as_string_view().gc()),
                DataType::BinaryView => Arc::new(few.as_binary_view().gc()),
                _ => few,
            };
        }
        (k.at, k.all) = (need, k.columns.iter().map(values_size).sum());
    }
    Ok(())
}

/// Hands `f` the arguments of rows `from..to`, a batch's part at a time.
fn each_part(rows: &VecDeque<Kept>, from: u64, to: u64, f: &mut dyn FnMut(&[ArrayRef]) -> Result<()>) -> Result<()> {
    if from >= to {
        return Ok(());
    }
    for k in rows.range(rows.partition_point(|k| k.at <= from).saturating_sub(1)..) {
        let (a, b) = (from.max(k.at), to.min(k.end()));
        if a < b {
            f(&k.columns.iter().map(|x| x.slice((a - k.at) as usize, (b - a) as usize)).collect::<Vec<_>>())?;
        }
        if k.end() >= to {
            return Ok(());
        }
    }
    internal_err!("a frame's row is not held")
}

/// The answers of `of` over so many values and their sums: each a group of its own, merged from a partial state.
fn finished(of: &AggregateFunctionExpr, counts: Vec<i64>, sums: Vec<i128>) -> Result<ArrayRef> {
    let (n, mut sums) = (counts.len(), Some(sums));
    let mut state: Vec<ArrayRef> = vec![];
    for f in of.state_fields()? {
        state.push(match f.data_type() {
            DataType::Decimal128(p, s) => {
                let sums = sums.take().unwrap_or_default().into_iter().zip(&counts).map(|(sum, count)| (*count > 0).then_some(sum));
                Arc::new(sums.collect::<Decimal128Array>().with_precision_and_scale(*p, *s)?)
            }
            t => cast(&(Arc::new(Int64Array::from(counts.clone())) as ArrayRef), t)?,
        });
    }
    let mut all = of.create_groups_accumulator()?;
    all.merge_batch(&state, &(0..n).collect::<Vec<_>>(), n)?;
    all.evaluate(EmitTo::All)
}

/// Each of `values` as many times as `lens` says.
pub(crate) fn repeated(values: ArrayRef, lens: &[usize]) -> Result<ArrayRef> {
    if lens.iter().all(|len| *len == 1) {
        return Ok(values);
    }
    let rows = UInt32Array::from_iter_values(lens.iter().enumerate().flat_map(|(i, len)| repeat_n(i as u32, *len)));
    Ok(take(&values, &rows, None)?)
}
