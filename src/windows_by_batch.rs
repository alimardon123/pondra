//! Window functions over rows that come sorted by their group, answered a batch at a time: `row_number()`, `rank()`,
//! `dense_rank()`, `lag()`, `lead()`, `first_value()`, and any aggregate over a frame (`window_frames`: a running sum, the last 7 days).
//! DataFusion's window cuts each batch's columns at every group, looks the group up in a hash map, makes an evaluator for it and
//! joins the pieces again: about 2 microseconds a group, most of the time where the groups are small. Here one pass over a
//! batch's key columns finds its groups and ties, and each function answers its column in loops. Anything else stays DataFusion's:
//! `Kind::of` answers None for it, and the rule leaves that window as it is.
//!
//! The answers are DataFusion's. A lead and a frame wait for the rows they read ahead of a batch (`Run::pop_ready`); a lag keeps
//! the `x` arrays of the batches it may still read (`Slot::entries`), and a frame what of its rows it still needs. All of it
//! is counted (`held::Room`).

use crate::checked::window_flags;
use crate::held::Room;
use crate::optimize::execs_up;
use crate::window_frames::{let_go, repeated, Frame, Framed, Kept, Ties};
use datafusion::arrow::array::{Array, ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::compute::{interleave, partition};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::utils::get_row_at_idx;
use datafusion::common::{internal_err, DataFusionError, Result, ScalarValue, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::WindowFrameBound;
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr::window::{StandardWindowExpr, WindowExpr};
use datafusion::physical_expr::{Distribution, OrderingRequirements, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput, Time};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowUDFExpr};
use datafusion::physical_plan::{ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, InputOrderMode, PlanProperties, StatisticsArgs};
use futures::StreamExt;
use std::collections::VecDeque;
use std::iter::{once, repeat_n};
use std::sync::Arc;

/// Puts `ByBatchExec` in the place of each window over rows sorted by group whose functions `Kind::of` knows, and has one whose
/// functions read whole groups answer many of them at a time where they can (`windows_whole`).
#[derive(Debug)]
pub struct WindowsByBatch;

impl PhysicalOptimizerRule for WindowsByBatch {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = execs_up(plan, &mut |p| {
            let by_batch = p.downcast_ref::<BoundedWindowAggExec>().filter(|w| streams(w)).map(|w| ByBatchExec::new(w.clone())).transpose()?;
            Ok(match by_batch {
                Some(b) => Transformed::yes(Arc::new(b) as Arc<dyn ExecutionPlan>),
                None => Transformed::no(p),
            })
        })
        .data()?;
        crate::shown::each(plan, &crate::windows_whole::by_groups)
    }

    fn name(&self) -> &str { "windows_by_batch" }

    fn schema_check(&self) -> bool { true }
}

/// The window functions of `plan`, where it is this step.
pub(crate) fn functions(plan: &Arc<dyn ExecutionPlan>) -> Option<&[Arc<dyn WindowExpr>]> { plan.downcast_ref::<ByBatchExec>().map(|b| b.win.window_expr()) }

/// Whether `w` is over rows that come sorted by group, and each of its functions is one `Kind::of` knows.
fn streams(w: &BoundedWindowAggExec) -> bool { matches!(w.input_order_mode, InputOrderMode::Sorted) && w.window_expr().iter().all(|e| Kind::of(e, &w.input().schema()).is_some()) }

/// A window function this step answers, with what it reads. A lag or a lead has row `i` take row `i - shift`'s `x` where that is
/// in its own group, else `default`; `shift` 0 is `x` itself. A `first_value` takes its group's first row's `x`.
#[derive(Debug, Clone)]
enum Kind {
    Number,
    Rank,
    Dense,
    Shift { x: Arc<dyn PhysicalExpr>, shift: i64, default: ScalarValue },
    First(Arc<dyn PhysicalExpr>),
    Framed(Framed),
}

impl Kind {
    /// The kind of `w`'s function, or None where DataFusion keeps it: IGNORE NULLS, a NULL-typed `x`, a rank not of BIGINT (a session
    /// without `ranks.rs`), an argument that isn't a literal, a frame `first_value` doesn't read its first row from, an aggregate
    /// `Framed::of` leaves. The window's rows are of `schema`.
    fn of(w: &Arc<dyn WindowExpr>, schema: &Schema) -> Option<Kind> {
        if let Some(framed) = Framed::of(w, schema) {
            return Some(Kind::Framed(framed));
        }
        let f = w.as_any().downcast_ref::<StandardWindowExpr>()?.get_standard_func_expr().as_any().downcast_ref::<WindowUDFExpr>()?;
        let (reversed, ignore_nulls) = window_flags(f)?;
        let t = w.field().ok()?.data_type().clone();
        if ignore_nulls || t.is_null() {
            return None;
        }
        match f.fun().name() {
            "row_number" if t == DataType::Int64 => Some(Kind::Number),
            "rank" if t == DataType::Int64 => Some(Kind::Rank),
            "dense_rank" if t == DataType::Int64 => Some(Kind::Dense),
            name @ ("lag" | "lead") => shifting(f.args(), name == "lead", reversed, &t),
            "first_value" => {
                let frame = w.get_window_frame();
                let starts = matches!(&frame.start_bound, WindowFrameBound::Preceding(v) if v.is_null());
                let ends = matches!(frame.end_bound, WindowFrameBound::CurrentRow | WindowFrameBound::Following(_));
                match f.args() {
                    [x] if starts && ends => Some(Kind::First(Arc::clone(x))),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    /// The argument `x` this kind reads, if it reads one.
    fn x(&self) -> Option<&Arc<dyn PhysicalExpr>> {
        match self {
            Kind::Shift { x, .. } | Kind::First(x) => Some(x),
            _ => None,
        }
    }

    /// Whether this kind reads where the ties are.
    fn ties(&self) -> bool {
        match self {
            Kind::Rank | Kind::Dense => true,
            Kind::Framed(f) => f.peers(),
            _ => false,
        }
    }

    /// How many rows past the one at hand this kind reads.
    fn ahead(&self) -> u64 {
        match self {
            Kind::Shift { shift, .. } => shift.min(&0).unsigned_abs(),
            Kind::Framed(f) => f.ahead(),
            _ => 0,
        }
    }
}

/// A lag (or a lead, `lead`) over `args`: `[x]`, `[x, n]` or `[x, n, default]`, n and the default literals. As DataFusion
/// reads them: n is 1 where absent and 0 where NULL, the shift a lead's negated, and negated again where the function is
/// reversed; the default is of `x`'s type, NULL where absent or NULL.
fn shifting(args: &[Arc<dyn PhysicalExpr>], lead: bool, reversed: bool, t: &DataType) -> Option<Kind> {
    let [x, rest @ ..] = args else { return None };
    if rest.len() > 2 {
        return None;
    }
    let n = match rest.first() {
        None => 1,
        Some(e) => {
            let v = literal(e)?;
            if v.is_null() {
                0
            } else if v.data_type().is_integer() {
                match v.cast_to(&DataType::Int64).ok()? {
                    ScalarValue::Int64(Some(n)) => n,
                    _ => return None,
                }
            } else {
                return None;
            }
        }
    };
    let shift = if lead { n.wrapping_neg() } else { n };
    let shift = if reversed { shift.wrapping_neg() } else { shift };
    let default = match rest.get(1).map(literal) {
        Some(Some(v)) if !v.data_type().is_null() => v.cast_to(t).ok()?,
        Some(None) => return None,
        _ => ScalarValue::try_from(t).ok()?,
    };
    Some(Kind::Shift { x: Arc::clone(x), shift, default })
}

/// The value of a literal argument.
fn literal(e: &Arc<dyn PhysicalExpr>) -> Option<ScalarValue> { e.downcast_ref::<Literal>().map(|l| l.value().clone()) }

/// `win`, answered a batch at a time as this file's head says. It shows itself as DataFusion's window, and holds its input.
#[derive(Debug)]
pub(crate) struct ByBatchExec {
    win: BoundedWindowAggExec,
    kinds: Vec<Kind>,
    metrics: ExecutionPlanMetricsSet,
}

impl ByBatchExec {
    fn new(win: BoundedWindowAggExec) -> Result<Self> {
        let unknown = || DataFusionError::Internal("a window function this step does not answer".into());
        let schema = win.input().schema();
        let kinds = win.window_expr().iter().map(|e| Kind::of(e, &schema).ok_or_else(unknown)).collect::<Result<_>>()?;
        Ok(ByBatchExec { win, kinds, metrics: ExecutionPlanMetricsSet::new() })
    }
}

impl DisplayAs for ByBatchExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result { self.win.fmt_as(t, f) }
}

impl ExecutionPlan for ByBatchExec {
    fn name(&self) -> &str { "BoundedWindowAggExec" }

    fn properties(&self) -> &Arc<PlanProperties> { self.win.properties() }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { self.win.children() }

    fn required_input_distribution(&self) -> Vec<Distribution> { self.win.required_input_distribution() }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> { self.win.required_input_ordering() }

    fn maintains_input_order(&self) -> Vec<bool> { self.win.maintains_input_order() }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> { self.win.benefits_from_input_partitioning() }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> { self.win.apply_expressions(f) }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> { self.win.child_stats_requests(partition) }

    fn statistics_from_inputs(&self, input: &[Arc<Statistics>], args: &StatisticsArgs) -> Result<Arc<Statistics>> { self.win.statistics_from_inputs(input, args) }

    fn cardinality_effect(&self) -> CardinalityEffect { self.win.cardinality_effect() }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let w = &self.win;
        let win = BoundedWindowAggExec::try_new(w.window_expr().to_vec(), children.swap_remove(0), w.input_order_mode.clone(), !w.partition_keys().is_empty())?;
        Ok(Arc::new(ByBatchExec::new(win.with_state_observer(w.state_observer().cloned())?)?))
    }

    fn metrics(&self) -> Option<MetricsSet> { Some(self.metrics.clone_inner()) }

    fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        // (a `row_number()` alone holds a batch and takes part all the same: a sort alone in the pool fills it, and has no room
        // left to merge what it spilled. The sorts below merge fewer spilled runs at once too: `store::window_sorts`)
        let room = Room::new(format!("WindowsByBatch[{p}]"), ctx.memory_pool(), false);
        let input = self.win.input().execute(p, crate::store::window_sorts(ctx))?;
        let window = self.win.window_expr();
        let ties = self.kinds.iter().any(Kind::ties);
        let order: Vec<Arc<dyn PhysicalExpr>> = if ties { window[0].order_by().iter().map(|s| Arc::clone(&s.expr)).collect() } else { vec![] };
        // (a lead reads that many rows past a batch before the batch is answered)
        let look = self.kinds.iter().map(Kind::ahead).max().unwrap_or(0);
        let baseline = BaselineMetrics::new(&self.metrics, p);
        let run = Run {
            schema: self.win.schema(),
            groups: window[0].partition_by().to_vec(),
            order,
            ties_read: ties,
            slots: self.kinds.iter().map(Slot::new).collect(),
            look,
            peers: self.kinds.iter().any(|k| matches!(k, Kind::Framed(f) if f.to_peers())),
            queue: VecDeque::new(),
            queued: 0,
            last: None,
            received: 0,
            group_at: 0,
            tie_at: 0,
            ties: 0,
            done: false,
            room,
            elapsed: baseline.elapsed_compute().clone(),
            baseline,
        };
        let stream = futures::stream::try_unfold((input, run), |(input, run)| pull(input, run));
        Ok(make_cooperative(Box::pin(RecordBatchStreamAdapter::new(self.win.schema(), stream))))
    }
}

/// The next batch the window hands up: input is read until one of the queued batches can be answered.
async fn pull(mut input: SendableRecordBatchStream, mut run: Run) -> Result<Option<(RecordBatch, (SendableRecordBatchStream, Run))>> {
    loop {
        if let Some(p) = run.pop_ready() {
            let batch = run.answer(p)?;
            return Ok(Some((batch, (input, run))));
        }
        if run.done {
            return Ok(None);
        }
        match input.next().await {
            Some(batch) => run.take(batch?)?,
            None => run.done = true,
        }
    }
}

/// One function of the window: its kind, and for a lag or a lead the `x` arrays of the batches it may still read, oldest first; for a `first_value`, the first `x` of the group the last batch was in; for an aggregate, its
/// frame.
struct Slot {
    kind: Kind,
    entries: VecDeque<Kept>,
    kept: Option<ArrayRef>,
    frame: Option<Frame>,
}

impl Slot {
    fn new(kind: &Kind) -> Self {
        let frame = if let Kind::Framed(f) = kind { Some(Frame::new(f.clone())) } else { None };
        Slot { kind: kind.clone(), entries: VecDeque::new(), kept: None, frame }
    }
}

/// A batch taken in and not answered yet: the row it starts at, its functions' `x` arrays, where its groups start, and where its
/// ties start (rows local to the batch; the first row starts one only where it differs from the row before).
struct Pending {
    at: u64,
    batch: RecordBatch,
    bytes: usize,
    xs: Vec<Option<ArrayRef>>,
    starts: Vec<usize>,
    ties: Vec<usize>,
}

/// What one function answers for the rows of a batch: row numbers, the picks of an `interleave`, or for how many rows each of a
/// frame's answers is.
#[derive(Default)]
struct Out {
    ints: Vec<i64>,
    picks: Vec<(usize, usize)>,
    /// A `first_value`'s pick for the rows of its group: (1, the group's first row) where the group starts in this batch.
    pick: (usize, usize),
    last: Option<usize>,
    lens: Vec<usize>,
}

/// One partition's run of the window: the batches not answered yet, and what the answers carry from one batch to the next.
struct Run {
    schema: SchemaRef,
    groups: Vec<Arc<dyn PhysicalExpr>>,
    order: Vec<Arc<dyn PhysicalExpr>>,
    /// Whether a function reads where the ties are.
    ties_read: bool,
    slots: Vec<Slot>,
    /// The rows a lead reads past a batch: its answer waits until that many have come.
    look: u64,
    /// Whether an aggregate reads the peers of a batch's last row: its answer waits until the last of them has come.
    peers: bool,
    queue: VecDeque<Pending>,
    /// The bytes of the batches in the queue.
    queued: usize,
    /// The group and order keys of the last row taken in.
    last: Option<Vec<ScalarValue>>,
    /// The rows taken in.
    received: u64,
    /// The row a group, and a tie, began at, and how many ties the group has had (its dense rank).
    group_at: u64,
    tie_at: u64,
    ties: u64,
    done: bool,
    room: Room,
    elapsed: Time,
    baseline: BaselineMetrics,
}

impl Run {
    /// Takes in a batch of rows: where its groups and ties start, and its functions' `x` arrays.
    fn take(&mut self, batch: RecordBatch) -> Result<()> {
        let elapsed = self.elapsed.clone();
        let _timer = elapsed.timer();
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        let (groups, order) = (columns(&self.groups, &batch)?, columns(&self.order, &batch)?);
        let ties: Vec<ArrayRef> = groups.iter().chain(&order).cloned().collect();
        let (first, last) = (get_row_at_idx(&ties, 0)?, get_row_at_idx(&ties, n - 1)?);
        let g = groups.len();
        let new_group = self.last.as_ref().map_or(true, |l| l[..g] != first[..g]);
        let new_tie = self.last.as_ref().map_or(true, |l| *l != first);
        let starts = breaks(&groups, new_group)?;
        let ties_at = if self.ties_read { breaks(&ties, new_tie)? } else { starts.clone() };
        let mut xs = vec![];
        for slot in &mut self.slots {
            let x = match slot.kind.x() {
                Some(x) => Some(x.evaluate(&batch)?.into_array(n)?),
                None => None,
            };
            if let Some(frame) = &mut slot.frame {
                frame.take(&batch, self.received)?;
            }
            if let (Kind::Shift { shift, .. }, Some(x)) = (&slot.kind, &x) {
                if *shift != 0 {
                    slot.entries.push_back(Kept::new(self.received, vec![Arc::clone(x)], &batch));
                }
            }
            xs.push(x);
        }
        self.last = Some(last);
        let bytes = crate::answer::size(&batch);
        self.room.came(bytes);
        self.queued += bytes;
        self.queue.push_back(Pending { at: self.received, bytes, xs, starts, ties: ties_at, batch });
        self.received += n as u64;
        self.reserve()
    }

    /// The oldest batch, if it can be answered now: its lead's rows are in (`look` rows came past it), or the group its last row is
    /// in has ended, or the input has; and so are its last row's peers and the last row of its frames, where they are read.
    fn pop_ready(&mut self) -> Option<Pending> {
        let front = self.queue.front()?;
        let end = front.at + front.batch.num_rows() as u64;
        let come = |at: fn(&Pending) -> &Vec<usize>| self.queue.iter().skip(1).any(|p| !at(p).is_empty());
        let framed = || (!self.peers || come(|p| &p.ties)) && self.slots.iter().all(|s| s.frame.as_ref().is_none_or(Frame::reached));
        if self.done || come(|p| &p.starts) || self.received - end >= self.look && framed() {
            self.queue.pop_front()
        } else {
            None
        }
    }

    /// `p`'s answer: its columns, then one per function. The rows are answered in runs: each from a tie's start (or the batch's
    /// first row) to the next tie's. A run is in one group, which starts where the last group start was and ends at `next`.
    fn answer(&mut self, p: Pending) -> Result<RecordBatch> {
        let elapsed = self.elapsed.clone();
        let _timer = elapsed.timer();
        let (n, base) = (p.batch.num_rows(), p.at);
        let end = base + n as u64;
        self.queued -= p.bytes;
        let later = |at: fn(&Pending) -> &Vec<usize>| self.queue.iter().find_map(|q| at(q).first().map(|s| q.at + *s as u64)).unwrap_or(self.received);
        let (beyond, tied) = (later(|q| &q.starts), later(|q| &q.ties));
        let mut outs: Vec<Out> = self.slots.iter().map(|_| Out::default()).collect();
        let bounds: Vec<usize> = once(0).chain(p.ties.iter().copied()).chain(once(n)).collect();
        let (mut starts, mut ties) = (p.starts.iter().copied().peekable(), p.ties.iter().copied().peekable());
        for w in bounds.windows(2).filter(|w| w[0] < w[1]) {
            let (from, to) = (w[0], w[1]);
            let (group, tie) = (starts.next_if_eq(&from).is_some(), ties.next_if_eq(&from).is_some());
            if group {
                self.group_at = base + from as u64;
                self.ties = 0;
            }
            if tie {
                self.tie_at = base + from as u64;
                self.ties += 1;
            }
            let (r0, r1, len) = (base + from as u64, base + to as u64, to - from);
            let next = starts.peek().map_or(beyond, |&s| base + s as u64);
            let tie_end = ties.peek().map_or(tied, |&s| base + s as u64);
            for (slot, out) in self.slots.iter_mut().zip(outs.iter_mut()) {
                match &slot.kind {
                    Kind::Number => out.ints.extend((r0 - self.group_at + 1) as i64..(r1 - self.group_at + 1) as i64),
                    Kind::Rank => out.ints.extend(repeat_n((self.tie_at - self.group_at + 1) as i64, len)),
                    Kind::Dense => out.ints.extend(repeat_n(self.ties as i64, len)),
                    Kind::Shift { shift: 0, .. } => {}
                    Kind::Shift { shift, .. } => shift_picks(slot, out, *shift, (r0, r1), (self.group_at, next))?,
                    Kind::First(_) => {
                        if group {
                            out.pick = (1, from);
                            out.last = Some(from);
                        }
                        out.picks.extend(repeat_n(out.pick, len));
                    }
                    Kind::Framed(_) => {
                        let Some(frame) = &mut slot.frame else { return internal_err!("an aggregate's frame is missing") };
                        frame.answer(&Ties { rows: (r0, r1), group: (self.group_at, next), ties: (self.tie_at, tie_end), n: from, first: group }, &mut out.lens)?;
                    }
                }
            }
        }
        let mut cols = p.batch.columns().to_vec();
        for (j, (slot, out)) in self.slots.iter_mut().zip(outs).enumerate() {
            let col: ArrayRef = match (&slot.kind, &p.xs[j]) {
                (Kind::Number | Kind::Rank | Kind::Dense, _) => Arc::new(Int64Array::from(out.ints)),
                (Kind::Shift { shift: 0, .. }, Some(x)) => Arc::clone(x),
                (Kind::Shift { default, .. }, _) => {
                    let fill = default.to_array()?;
                    let arrays: Vec<&dyn Array> = slot.entries.iter().map(|k| k.columns[0].as_ref()).chain(once(fill.as_ref())).collect();
                    interleave(&arrays, &out.picks)?
                }
                (Kind::First(_), Some(x)) => {
                    let kept = slot.kept.clone().unwrap_or_else(|| x.slice(0, 1));
                    interleave(&[kept.as_ref(), x.as_ref()], &out.picks)?
                }
                (Kind::Framed(_), _) => match &mut slot.frame {
                    Some(frame) => repeated(frame.answers(end)?, &out.lens)?,
                    None => return internal_err!("an aggregate's frame is missing"),
                },
                _ => return internal_err!("a window function's input is missing"),
            };
            cols.push(col);
            if let (Kind::First(_), Some(x), Some(at)) = (&slot.kind, &p.xs[j], out.last) {
                slot.kept = Some(ScalarValue::try_from_array(x.as_ref(), at)?.to_array()?);
            }
            if let Kind::Shift { shift, .. } = &slot.kind {
                // (row `end`, the next to be answered, reads the one so many before it)
                let_go(&mut slot.entries, (i128::from(end) - i128::from(*shift)).max(0) as u64, end)?;
            }
        }
        self.reserve()?;
        Ok(RecordBatch::try_new(self.schema.clone(), cols)?.record_output(&self.baseline))
    }

    /// Counts what the queue, the lags' arrays and the frames hold (`Room`).
    fn reserve(&mut self) -> Result<()> {
        let queued = self.queue.front().map_or(self.received, |p| p.at);
        let slot = |s: &Slot| s.entries.iter().map(|k| k.bytes(queued)).sum::<usize>() + s.frame.as_ref().map_or(0, |f| f.size(queued));
        self.room.hold(self.queued + self.slots.iter().map(slot).sum::<usize>())
    }
}

/// The picks of rows `r0..r1` of a lag or lead by `shift`, in a group that is `gb..ge`: each row's `x` at `i - shift` where that
/// is in the group, else the default, which is the last array the `interleave` has.
fn shift_picks(slot: &Slot, out: &mut Out, shift: i64, (r0, r1): (u64, u64), (gb, ge): (u64, u64)) -> Result<()> {
    let s = shift as i128;
    let lo = (r0 as i128).max(gb as i128 + s);
    let hi = (r1 as i128).min(ge as i128 + s);
    let (a, b) = if lo < hi { (lo, hi) } else { (r0 as i128, r0 as i128) };
    let default = (slot.entries.len(), 0);
    out.picks.extend(repeat_n(default, (a - r0 as i128) as usize));
    if a < b {
        lookup(&slot.entries, (a - s) as u64, (b - s) as u64, &mut out.picks)?;
    }
    out.picks.extend(repeat_n(default, (r1 as i128 - b) as usize));
    Ok(())
}

/// Picks rows `from..to` from `entries`' arrays, each starting at its row: the array's index and the row in it.
fn lookup(entries: &VecDeque<Kept>, from: u64, to: u64, picks: &mut Vec<(usize, usize)>) -> Result<()> {
    let mut at = from;
    while at < to {
        let held = entries.partition_point(|k| k.at <= at).checked_sub(1).map(|i| (i, &entries[i]));
        let Some((i, k)) = held.filter(|(_, k)| at < k.end()) else { return internal_err!("a row's `x` is not held") };
        let stop = k.end().min(to);
        picks.extend((at..stop).map(|t| (i, (t - k.at) as usize)));
        at = stop;
    }
    Ok(())
}

/// The rows of a batch where a key starts: where `cols` change, and the first row when `first` says it starts one.
pub(crate) fn breaks(cols: &[ArrayRef], first: bool) -> Result<Vec<usize>> {
    let mut at: Vec<usize> = if cols.is_empty() { vec![] } else { partition(cols)?.ranges().iter().skip(1).map(|r| r.start).collect() };
    if first {
        at.insert(0, 0);
    }
    Ok(at)
}

/// The values of `exprs` over `batch`, one array each.
pub(crate) fn columns(exprs: &[Arc<dyn PhysicalExpr>], batch: &RecordBatch) -> Result<Vec<ArrayRef>> { exprs.iter().map(|e| e.evaluate(batch)?.into_array(batch.num_rows())).collect() }

#[cfg(test)]
mod tests {
    use super::*;
    use crate::optimize::any_exec;
    use datafusion::arrow::array::{Decimal128Array, Float64Array, Int32Array, Int64Array, ListArray, StringViewArray};
    use datafusion::arrow::datatypes::{Field, Int32Type, Schema};
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::datasource::MemTable;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// Deterministic numbers: xorshift64, from a seed that is not 0.
    fn xorshift(s: &mut u64) -> u64 {
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        *s
    }

    /// `rows` rows: `g` the group (runs of 1 to 5 rows, one of 20,000 among them, every 11th group's key NULL), `t` the order
    /// (rising by 0 to 2, so ties come), `id` unique, and the values `i` (Int32), `f` (Float64: NaNs, both zeros, infinities),
    /// `s5` and `s40` (texts), `dec` (DECIMAL(12,2)), `wide` (DECIMAL(30,2), most past 64 bits) and `l` (a list), each a tenth NULL. Cut into batches of `batch` rows,
    /// dealt over `partitions`.
    fn table(rows: usize, batch: usize, partitions: usize) -> MemTable {
        let mut s: u64 = 0x2545_f491_4f6c_dd1d;
        let (mut group, mut left, mut t) = (0i32, 0usize, 0i64);
        let (big, mut g, mut ts) = (rows / 6..rows * 5 / 6, vec![], vec![]);
        for r in 0..rows {
            if left == 0 {
                group += 1;
                left = if big.contains(&r) { rows * 5 / 6 - r } else { 1 + (xorshift(&mut s) % 5) as usize };
                t = 0;
            }
            left -= 1;
            t += (xorshift(&mut s) % 3) as i64;
            g.push((group % 11 != 3).then_some(group));
            ts.push(t);
        }
        let null = |s: &mut u64| xorshift(s) % 10 == 0;
        let i = Int32Array::from_iter((0..rows).map(|_| (!null(&mut s)).then(|| (xorshift(&mut s) % 100) as i32 - 50)));
        let specials = [f64::NAN, -0.0, 0.0, -1.5, f64::INFINITY, 2.5];
        let f = Float64Array::from_iter((0..rows).map(|_| (!null(&mut s)).then(|| specials[(xorshift(&mut s) % 6) as usize])));
        let text = |s: &mut u64, n: usize| (0..n).map(|_| (b'a' + (xorshift(s) % 26) as u8) as char).collect::<String>();
        let s5 = StringViewArray::from_iter((0..rows).map(|_| (!null(&mut s)).then(|| text(&mut s, 5))));
        let s40 = StringViewArray::from_iter((0..rows).map(|_| (!null(&mut s)).then(|| text(&mut s, 40))));
        let dec = Decimal128Array::from_iter((0..rows).map(|_| (!null(&mut s)).then(|| (xorshift(&mut s) % 2_000_000) as i128 - 1_000_000)))
            .with_precision_and_scale(12, 2)
            .unwrap();
        let wide = Decimal128Array::from_iter((0..rows).map(|_| (!null(&mut s)).then(|| (xorshift(&mut s) % 200) as i128 * 7_000_000_000_000_000_000_000_000_000 - 700_000_000_000_000_000_000_000_000_000)))
            .with_precision_and_scale(30, 2)
            .unwrap();
        let l = ListArray::from_iter_primitive::<Int32Type, _, _>((0..rows).map(|_| {
            (!null(&mut s)).then(|| (0..xorshift(&mut s) % 4).map(|_| Some((xorshift(&mut s) % 9) as i32)).collect::<Vec<_>>())
        }));
        let id = Int64Array::from_iter_values(0..rows as i64);
        let columns: Vec<(&str, DataType, ArrayRef)> = vec![
            ("g", DataType::Int32, Arc::new(Int32Array::from(g)) as ArrayRef),
            ("t", DataType::Int64, Arc::new(Int64Array::from(ts)) as ArrayRef),
            ("id", DataType::Int64, Arc::new(id) as ArrayRef),
            ("i", DataType::Int32, Arc::new(i) as ArrayRef),
            ("f", DataType::Float64, Arc::new(f) as ArrayRef),
            ("s5", DataType::Utf8View, Arc::new(s5) as ArrayRef),
            ("s40", DataType::Utf8View, Arc::new(s40) as ArrayRef),
            ("dec", dec.data_type().clone(), Arc::new(dec) as ArrayRef),
            ("wide", wide.data_type().clone(), Arc::new(wide) as ArrayRef),
            ("l", l.data_type().clone(), Arc::new(l) as ArrayRef),
        ];
        let schema = Arc::new(Schema::new(columns.iter().map(|(n, t, _)| Field::new(*n, t.clone(), true)).collect::<Vec<_>>()));
        let full = RecordBatch::try_new(Arc::clone(&schema), columns.into_iter().map(|(_, _, a)| a).collect()).unwrap();
        let mut parts = vec![vec![]; partitions];
        for (b, start) in (0..rows).step_by(batch).enumerate() {
            parts[b % partitions].push(full.slice(start, batch.min(rows - start)));
        }
        MemTable::try_new(schema, parts).unwrap()
    }

    /// Two sessions over the table `t`: the engine's, and the engine's without `WindowsByBatch`, which gives DataFusion's windows.
    /// Both sort the same way, so their rows that tie are in the same order.
    fn sessions(rows: usize, batch: usize, partitions: usize, pool: Option<usize>) -> (SessionContext, SessionContext) {
        let config = SessionConfig::new().with_target_partitions(partitions).with_batch_size(batch).with_sort_spill_reservation_bytes(1 << 20);
        let runtime = match pool {
            Some(bytes) => RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(bytes))).build_arc().unwrap(),
            None => Arc::new(RuntimeEnv::default()),
        };
        let ours = crate::engine::session(config, runtime);
        let rules = ours.state().physical_optimizers().iter().filter(|r| r.name() != "windows_by_batch").cloned().collect();
        let plain = SessionContext::new_with_state(SessionStateBuilder::new_from_existing(ours.state()).with_physical_optimizer_rules(rules).build());
        ours.register_table("t", Arc::new(table(rows, batch, partitions))).unwrap(); // (the two share their catalog)
        (ours, plain)
    }

    /// Each row of `batches` as its cells joined by `|`, in order: floats by their text (NaN and -0.0 among them).
    fn cells(batches: &[RecordBatch]) -> Vec<String> {
        batches
            .iter()
            .flat_map(|b| (0..b.num_rows()).map(move |r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join("|")))
            .collect()
    }

    /// Runs `sql` in both sessions and asserts the same rows in the same order. Returns the rows, and whether the first plan
    /// holds a `ByBatchExec` (the second never does).
    async fn same(sql: &str, rows: usize, batch: usize, partitions: usize, pool: Option<usize>) -> (Vec<String>, bool) {
        let (ours, plain) = sessions(rows, batch, partitions, pool);
        let (a, b) = (ours.sql(sql).await.unwrap(), plain.sql(sql).await.unwrap());
        let (pa, pb) = (a.clone().create_physical_plan().await.unwrap(), b.clone().create_physical_plan().await.unwrap());
        assert!(!any_exec(&pb, &mut |p| p.is::<ByBatchExec>()), "{sql}: the plain session has a ByBatchExec");
        let by_batch = any_exec(&pa, &mut |p| p.is::<ByBatchExec>());
        let (x, y) = (cells(&a.collect().await.unwrap()), cells(&b.collect().await.unwrap()));
        assert_eq!(x.len(), y.len(), "{sql}: rows");
        assert!(x == y, "{sql}: first difference at {:?}", x.iter().zip(&y).position(|(a, b)| a != b));
        (x, by_batch)
    }

    /// Every function, over every type of `x`, ASC and DESC, with a partition and an order that tie; and with none.
    #[tokio::test]
    async fn every_function_over_every_type() {
        for (batch, rows) in [(8192, 30_000), (7, 3000)] {
            for x in ["i", "f", "s5", "s40", "dec", "wide", "l"] {
                for order in ["t", "t DESC"] {
                    let sql = format!("SELECT g, t, {x}, row_number() OVER w, rank() OVER w, dense_rank() OVER w, lag({x}) OVER w, lead({x}) OVER w, first_value({x}) OVER w FROM t WINDOW w AS (PARTITION BY g ORDER BY {order})");
                    let (_, by_batch) = same(&sql, rows, batch, 1, None).await;
                    assert!(by_batch, "{sql}");
                }
            }
            for sql in [
                "SELECT t, row_number() OVER (ORDER BY t), rank() OVER (ORDER BY t DESC), lag(i) OVER (ORDER BY t) FROM t",
                "SELECT g, rank() OVER (PARTITION BY g), dense_rank() OVER (PARTITION BY g), lead(s40) OVER (PARTITION BY g) FROM t",
                "SELECT rank() OVER (), row_number() OVER (), lag(i) OVER () FROM t",
            ] {
                let (_, by_batch) = same(sql, rows, batch, 1, None).await;
                assert!(by_batch, "{sql}");
            }
        }
    }

    /// lag and lead with n of 0, 1, 7, -2, 9,000 and 1,000,000, with and without a default (a text default that spells the flags
    /// is one of them: the flags are read from the end of the text only).
    #[tokio::test]
    async fn lags_and_leads_by_any_shift() {
        for (batch, rows) in [(8192, 30_000), (7, 3000)] {
            for n in ["0", "1", "7", "-2", "9000", "1000000"] {
                for (x, default) in [("i", ""), ("i", ", -7"), ("s40", ", 'is_reversed: true, ignore_nulls: true }'"), ("s5", ", 'none'")] {
                    let sql = format!("SELECT g, t, lag({x}, {n}{default}) OVER w, lead({x}, {n}{default}) OVER w FROM t WINDOW w AS (PARTITION BY g ORDER BY t, id)");
                    let (_, by_batch) = same(&sql, rows, batch, 1, None).await;
                    assert!(by_batch, "{sql}");
                }
            }
        }
    }

    /// Two functions of one window; reversed and plain windows over one sort, side by side; and one that finds its groups by a
    /// text the window below only sorts by (`held::Windows` keeps the views of its keys).
    #[tokio::test]
    async fn two_functions_and_reversed_windows() {
        let (rows, batch) = (30_000, 8192);
        for sql in [
            "SELECT lag(i) OVER (PARTITION BY g ORDER BY t DESC) a, lag(i) OVER (PARTITION BY g ORDER BY t) b, lead(i, 3) OVER (PARTITION BY g ORDER BY t DESC) c FROM t",
            "SELECT row_number() OVER (PARTITION BY g ORDER BY t DESC) a, lead(f) OVER (PARTITION BY g ORDER BY t DESC) b FROM t",
            "SELECT s5, s40, sum(i) OVER (PARTITION BY s5 ORDER BY s40, id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) a, row_number() OVER (PARTITION BY s5, s40) b FROM t",
        ] {
            let (_, by_batch) = same(sql, rows, batch, 1, None).await;
            assert!(by_batch, "{sql}");
        }
    }

    /// Aggregates over frames: from the group's start to a row or its last peer, so many rows around each, and as far as a key
    /// comes (RANGE), whichever way it goes and over NULLs, with frames that are empty; ties that run through many batches.
    #[tokio::test]
    async fn aggregates_over_frames() {
        let aggregates = [
            "sum(i)", "sum(f)", "sum(dec)", "avg(i)", "avg(f)", "avg(dec)", "count(*)", "count(s5)", "min(f)", "max(f)", "max(CAST(-f AS REAL))", "max(s40)", "max(i)", "min(i)",
            "min(dec)", "min(wide)", "max(wide)", "max(t)", "sum(i * 1000000000000)", "stddev(i)", "count(DISTINCT i)",
        ];
        let frames = [
            "ORDER BY t", "ORDER BY t ROWS UNBOUNDED PRECEDING", "ORDER BY t, id ROWS 6 PRECEDING", "ORDER BY t, id ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING",
            "ORDER BY t, id ROWS BETWEEN 5 PRECEDING AND 3 PRECEDING", "ORDER BY t, id ROWS BETWEEN 2 FOLLOWING AND 4 FOLLOWING", "ORDER BY t RANGE 3 PRECEDING",
            "ORDER BY t DESC RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING", "ORDER BY t RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING", "ORDER BY t RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING",
            "ORDER BY f RANGE BETWEEN 1.0 PRECEDING AND CURRENT ROW", "ORDER BY i NULLS FIRST RANGE BETWEEN 7 PRECEDING AND 7 FOLLOWING", "ORDER BY dec DESC RANGE BETWEEN 1.5 PRECEDING AND 2 FOLLOWING",
            "ORDER BY wide RANGE BETWEEN 80000000000000000000000000.5 PRECEDING AND 1 FOLLOWING",
            "ORDER BY t RANGE BETWEEN CURRENT ROW AND 9223372036854775807 FOLLOWING", "ORDER BY t RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING",
        ];
        for (batch, rows) in [(8192, 12_000), (7, 700)] {
            for f in frames {
                let columns = aggregates.iter().enumerate().map(|(n, a)| format!("{a} OVER w a{n}")).collect::<Vec<_>>().join(", ");
                let sql = format!("SELECT g, id, {columns}, row_number() OVER w n FROM t WINDOW w AS (PARTITION BY g {f})");
                let (_, by_batch) = same(&sql, rows, batch, 1, None).await;
                assert!(by_batch, "{sql}");
            }
            for sql in [
                "SELECT sum(i) OVER (ORDER BY t), lead(i, 20) OVER (ORDER BY t), rank() OVER (ORDER BY t) FROM t",
                "SELECT count(*) OVER (ORDER BY i % 2), sum(i) OVER (ORDER BY i % 2 GROUPS UNBOUNDED PRECEDING) FROM t",
                "SELECT max(f) OVER (PARTITION BY g ORDER BY t DESC, id), sum(i + 1) OVER (PARTITION BY g ORDER BY t DESC, id) FROM t",
                "SELECT string_agg(left(s5, 1), ',') OVER (PARTITION BY g ORDER BY t, id ROWS UNBOUNDED PRECEDING) FROM t WHERE g % 11 < 3 AND id % 7 = 0",
            ] {
                let (_, by_batch) = same(sql, rows, batch, 1, None).await;
                assert!(by_batch, "{sql}");
            }
        }
    }

    /// A frame that ends as far as 128 bits go, past every DECIMAL's 38 digits, still leaves out the NULLs beside them.
    #[tokio::test]
    async fn a_frame_past_38_digits_has_no_nulls() {
        let (nines, room) = ("9".repeat(38), i128::MAX - (10i128.pow(38) - 1)); // (so far may a key of 38 nines go)
        for far in [room - 2, room - 1, room, room + 1, 0] {
            for order in ["", " DESC"] {
                for nulls in ["FIRST", "LAST"] {
                    let rows = format!("(VALUES (CAST('{nines}' AS DECIMAL(38, 0))), (CAST('-{nines}' AS DECIMAL(38, 0))), (NULL), (0)) v(d)");
                    let over = |frame: &str| format!("OVER (ORDER BY d{order} NULLS {nulls} RANGE BETWEEN {frame})");
                    let (after, before) = (over(&format!("CURRENT ROW AND {far} FOLLOWING")), over(&format!("{far} PRECEDING AND CURRENT ROW")));
                    let sql = format!("SELECT d, count(*) {after}, max(d) {after}, count(*) {before}, min(d) {before} FROM {rows}");
                    let (_, by_batch) = same(&sql, 1, 8192, 1, None).await;
                    assert!(by_batch, "{sql}");
                }
            }
        }
    }

    /// Windows that stay DataFusion's: IGNORE NULLS, an aggregate with a FILTER or of so many GROUPS, and a `row_number` beside one.
    #[tokio::test]
    async fn stands_aside_where_it_must() {
        let (rows, batch) = (30_000, 8192);
        for sql in [
            "SELECT lag(i) IGNORE NULLS OVER (PARTITION BY g ORDER BY t) FROM t",
            "SELECT sum(i) FILTER (WHERE i > 0) OVER (PARTITION BY g ORDER BY t) FROM t",
            "SELECT sum(i) OVER (PARTITION BY g ORDER BY t GROUPS 3 PRECEDING) FROM t",
            "SELECT row_number() OVER w, sum(i) FILTER (WHERE i > 0) OVER w FROM t WINDOW w AS (PARTITION BY g ORDER BY t)",
        ] {
            let (_, by_batch) = same(sql, rows, batch, 1, None).await;
            assert!(!by_batch, "{sql}");
        }
    }

    /// A row is counted once while its batch waits for its answers, and of an answered batch only the rows a lag still reads stay.
    #[test]
    fn a_lag_keeps_the_rows_it_reads() {
        let text: ArrayRef = Arc::new((0..1000).map(|i| Some(format!("{i:0100}"))).collect::<StringViewArray>());
        let other: ArrayRef = Arc::new((0..1000).map(|i| Some(format!("{i:0200}"))).collect::<StringViewArray>());
        let batch = RecordBatch::try_from_iter([("t", Arc::clone(&text))]).unwrap();
        let size = crate::answer::size(&batch);
        let kept = |x: &ArrayRef| Kept::new(5000, vec![Arc::clone(x)], &batch);
        assert_eq!((kept(&text).bytes(5000), kept(&text).bytes(6000)), (0, size));
        assert!(kept(&other).bytes(5000) > 200_000);
        let mut all = VecDeque::from([Kept::new(4000, vec![Arc::clone(&text)], &batch), kept(&text)]);
        let_go(&mut all, 5999, 5000).unwrap(); // (its batch is not answered: copying its rows would only add to it)
        assert_eq!((all.len(), all[0].at), (1, 5000));
        let_go(&mut all, 5500, 6000).unwrap();
        assert_eq!(all[0].at, 5000);
        let_go(&mut all, 5998, 6000).unwrap();
        assert_eq!((all[0].at, all[0].end(), all[0].columns[0].as_ref()), (5998, 6000, text.slice(998, 2).as_ref()));
        assert!(all[0].bytes(6000) < 300 && all[0].columns[0].get_array_memory_size() < 1000);
    }

    /// Four partitions, a unique order and an outer ORDER BY; a lead over a sort that spills in a small pool.
    #[tokio::test]
    async fn partitions_and_a_spilling_sort() {
        let sql = "SELECT id, g, lead(i, 9000) OVER (PARTITION BY g ORDER BY id) FROM t ORDER BY id";
        let (_, by_batch) = same(sql, 30_000, 8192, 4, None).await;
        assert!(by_batch, "{sql}");
        let sql = "SELECT id, g, lead(s40, 2000) OVER (PARTITION BY g ORDER BY t, id), row_number() OVER (PARTITION BY g ORDER BY t, id) FROM t ORDER BY id";
        let (_, by_batch) = same(sql, 30_000, 8192, 1, Some(16 << 20)).await;
        assert!(by_batch, "{sql}");
    }

    /// What a lag's literals give, and that a default which spells the flags leaves them as they are.
    #[test]
    fn shifts_read_their_literals_and_flags() {
        let x: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let text = Arc::new(Literal::new(ScalarValue::Utf8(Some("is_reversed: true, ignore_nulls: true }".into())))) as Arc<dyn PhysicalExpr>;
        let kind = shifting(&[x.clone(), Arc::new(Literal::new(ScalarValue::Int64(Some(2)))), text], false, false, &DataType::Utf8);
        assert!(matches!(kind, Some(Kind::Shift { shift: 2, .. })));
        let reversed = shifting(&[x.clone()], true, true, &DataType::Int32);
        assert!(matches!(reversed, Some(Kind::Shift { shift: 1, .. })), "a reversed lead of 1 is a lag of 1");
        let column: Arc<dyn PhysicalExpr> = Arc::new(datafusion::physical_expr::expressions::Column::new("c", 0));
        assert!(shifting(&[x.clone(), column], false, false, &DataType::Int32).is_none(), "a column is not a literal n");
    }
}
