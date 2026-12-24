//! Window functions over rows that come sorted by their group, answered a batch at a time: `row_number()`, `rank()`,
//! `dense_rank()`, `lag()`, `lead()`, `first_value()`, and any aggregate from its group's start to the row at hand (a running sum).
//! DataFusion's window cuts each batch's columns at every group, looks the group up in a hash map, makes an evaluator for it and
//! joins the pieces again: about 2 microseconds a group, most of the time where the groups are small. Here one pass over a
//! batch's key columns finds its groups and ties, and each function answers its column in loops; an aggregate's accumulator is
//! DataFusion's own, given its rows as DataFusion gives them. Anything else stays DataFusion's: `Kind::of` answers None for it,
//! and the rule leaves that window as it is.
//!
//! The answers are DataFusion's. A lead waits for the rows it reads ahead of a batch, and an aggregate over a row's peers for the
//! last of them (`Run::pop_ready`); a lag keeps the `x` arrays of the batches it may still read (`Slot::entries`). The memory
//! reservation counts both.

use crate::checked::{unfiltered, window_flags};
use crate::held::refusal;
use crate::optimize::{any_exec, execs_up};
use datafusion::arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{interleave, partition, take};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::utils::get_row_at_idx;
use datafusion::common::{internal_err, DataFusionError, Result, ScalarValue, Statistics};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder, TaskContext};
use datafusion::logical_expr::{Accumulator, WindowFrameBound, WindowFrameUnits};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::window::{PlainAggregateWindowExpr, StandardWindowExpr, WindowExpr};
use datafusion::physical_expr::{Distribution, OrderingRequirements, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, Time};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowUDFExpr};
use datafusion::physical_plan::{ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, InputOrderMode, PlanProperties, StatisticsArgs};
use futures::StreamExt;
use std::collections::VecDeque;
use std::iter::{once, repeat_n};
use std::sync::Arc;

/// Puts `ByBatchExec` in the place of each window over rows sorted by group whose functions `Kind::of` knows.
#[derive(Debug)]
pub struct WindowsByBatch;

impl PhysicalOptimizerRule for WindowsByBatch {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_up(plan, &mut |p| {
            let by_batch = p.downcast_ref::<BoundedWindowAggExec>().filter(|w| streams(w)).map(|w| ByBatchExec::new(w.clone())).transpose()?;
            Ok(match by_batch {
                Some(b) => Transformed::yes(Arc::new(b) as Arc<dyn ExecutionPlan>),
                None => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str { "windows_by_batch" }

    fn schema_check(&self) -> bool { true }
}

/// The window functions of `plan`, where it is this step.
pub(crate) fn functions(plan: &Arc<dyn ExecutionPlan>) -> Option<&[Arc<dyn WindowExpr>]> { plan.downcast_ref::<ByBatchExec>().map(|b| b.win.window_expr()) }

/// Whether `w` is over rows that come sorted by group, and each of its functions is one `Kind::of` knows.
fn streams(w: &BoundedWindowAggExec) -> bool { matches!(w.input_order_mode, InputOrderMode::Sorted) && w.window_expr().iter().all(|e| Kind::of(e).is_some()) }

/// A window function this step answers, with what it reads. A lag or a lead has row `i` take row `i - shift`'s `x` where that is
/// in its own group, else `default`; `shift` 0 is `x` itself. A `first_value` takes its group's first row's `x`. A `Running`
/// aggregate is worked out over its group's rows up to this one, and with `peers` over those that tie with it too.
#[derive(Debug, Clone)]
enum Kind {
    Number,
    Rank,
    Dense,
    Shift { x: Arc<dyn PhysicalExpr>, shift: i64, default: ScalarValue },
    First(Arc<dyn PhysicalExpr>),
    Running { of: Arc<AggregateFunctionExpr>, peers: bool },
}

impl Kind {
    /// The kind of `w`'s function, or None where DataFusion keeps it: IGNORE NULLS, a NULL-typed `x`, a rank not of BIGINT (a session
    /// without `ranks.rs`), an argument that isn't a literal, a frame `first_value` doesn't read its first row from, an aggregate
    /// with a FILTER or of another frame.
    fn of(w: &Arc<dyn WindowExpr>) -> Option<Kind> {
        let frame = w.get_window_frame();
        let starts = matches!(&frame.start_bound, WindowFrameBound::Preceding(v) if v.is_null());
        if let Some(a) = w.as_any().downcast_ref::<PlainAggregateWindowExpr>() {
            let running = starts && matches!(frame.end_bound, WindowFrameBound::CurrentRow) && unfiltered(a);
            return running.then(|| Kind::Running { of: Arc::new(a.get_aggregate_expr().clone()), peers: frame.units != WindowFrameUnits::Rows });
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
                let ends = matches!(frame.end_bound, WindowFrameBound::CurrentRow | WindowFrameBound::Following(_));
                match f.args() {
                    [x] if starts && ends => Some(Kind::First(Arc::clone(x))),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    /// The arguments this kind reads, over `batch`.
    fn args(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        match self {
            Kind::Shift { x, .. } | Kind::First(x) => columns(std::slice::from_ref(x), batch),
            Kind::Running { of, .. } => columns(&of.expressions(), batch),
            _ => Ok(vec![]),
        }
    }

    /// Whether this kind reads where the ties are.
    fn ties(&self) -> bool { matches!(self, Kind::Rank | Kind::Dense) || self.peers() }

    /// Whether this kind answers a row once its last peer is there.
    fn peers(&self) -> bool { matches!(self, Kind::Running { peers: true, .. }) }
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
        let kinds = win.window_expr().iter().map(|e| Kind::of(e).ok_or_else(unknown)).collect::<Result<_>>()?;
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
        let input = self.win.input().execute(p, Arc::clone(&ctx))?;
        let pool = Arc::clone(ctx.memory_pool());
        let holds = self.kinds.iter().any(|k| matches!(k, Kind::Shift { .. }) || k.peers());
        let reservation = holds.then(|| MemoryConsumer::new(format!("WindowsByBatch[{p}]")).with_can_spill(true).register(&pool));
        let window = self.win.window_expr();
        let ties = self.kinds.iter().any(Kind::ties);
        let order: Vec<Arc<dyn PhysicalExpr>> = if ties { window[0].order_by().iter().map(|s| Arc::clone(&s.expr)).collect() } else { vec![] };
        // (a lead reads that many rows past a batch before the batch is answered)
        let look = self.kinds.iter().filter_map(|k| match k { Kind::Shift { shift, .. } if *shift < 0 => Some(shift.unsigned_abs()), _ => None }).max().unwrap_or(0);
        let baseline = BaselineMetrics::new(&self.metrics, p);
        let run = Run {
            schema: self.win.schema(),
            groups: window[0].partition_by().to_vec(),
            order,
            ties_read: ties,
            slots: self.kinds.iter().map(|k| Slot { kind: k.clone(), entries: VecDeque::new(), kept: None, running: None }).collect(),
            look,
            peers: self.kinds.iter().any(Kind::peers),
            queue: VecDeque::new(),
            last: None,
            received: 0,
            group_at: 0,
            tie_at: 0,
            ties: 0,
            done: false,
            reservation,
            pool,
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

/// One function of the window: its kind, and for a lag or a lead the `x` arrays of the batches it may still read, each with the
/// row it starts at, oldest first; for a `first_value`, the first `x` of the group the last batch was in; for an aggregate, its
/// accumulator over the group so far and what it said last.
struct Slot {
    kind: Kind,
    entries: VecDeque<(u64, ArrayRef)>,
    kept: Option<ArrayRef>,
    running: Option<(Box<dyn Accumulator>, ScalarValue)>,
}

/// A batch taken in and not answered yet: the row it starts at, its functions' arguments, where its groups start, and where its
/// ties start (rows local to the batch; the first row starts one only where it differs from the row before).
struct Pending {
    at: u64,
    batch: RecordBatch,
    xs: Vec<Vec<ArrayRef>>,
    starts: Vec<usize>,
    ties: Vec<usize>,
}

/// What one function answers for the rows of a batch: row numbers, the picks of an `interleave`, or an aggregate's values and
/// how many rows have each.
#[derive(Default)]
struct Out {
    ints: Vec<i64>,
    picks: Vec<(usize, usize)>,
    /// A `first_value`'s pick for the rows of its group: (1, the group's first row) where the group starts in this batch.
    pick: (usize, usize),
    last: Option<usize>,
    values: Vec<ScalarValue>,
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
    /// The group and order keys of the last row taken in.
    last: Option<Vec<ScalarValue>>,
    /// The rows taken in.
    received: u64,
    /// The row a group, and a tie, began at, and how many ties the group has had (its dense rank).
    group_at: u64,
    tie_at: u64,
    ties: u64,
    done: bool,
    reservation: Option<MemoryReservation>,
    pool: Arc<dyn MemoryPool>,
    elapsed: Time,
    baseline: BaselineMetrics,
}

impl Run {
    /// Takes in a batch of rows: where its groups and ties start, and its functions' `x` arrays.
    fn take(&mut self, batch: RecordBatch) -> Result<()> {
        let _timer = self.elapsed.timer();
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
            let x = slot.kind.args(&batch)?;
            if let (Kind::Shift { shift, .. }, [x]) = (&slot.kind, &x[..]) {
                if *shift != 0 {
                    slot.entries.push_back((self.received, Arc::clone(x)));
                }
            }
            xs.push(x);
        }
        self.last = Some(last);
        self.queue.push_back(Pending { at: self.received, xs, starts, ties: ties_at, batch });
        self.received += n as u64;
        self.reserve()
    }

    /// The oldest batch, if it can be answered now: its lead's rows are in (`look` rows came past it), or the group its last row is
    /// in has ended, or the input has; and so have its last row's peers, where they are read.
    fn pop_ready(&mut self) -> Option<Pending> {
        let front = self.queue.front()?;
        let end = front.at + front.batch.num_rows() as u64;
        let led = self.received - end >= self.look || self.queue.iter().skip(1).any(|p| !p.starts.is_empty());
        let met = !self.peers || self.queue.iter().skip(1).any(|p| !p.ties.is_empty());
        if self.done || led && met {
            self.queue.pop_front()
        } else {
            None
        }
    }

    /// `p`'s answer: its columns, then one per function. The rows are answered in runs: each from a tie's start (or the batch's
    /// first row) to the next tie's. A run is in one group, which starts where the last group start was and ends at `next`.
    fn answer(&mut self, p: Pending) -> Result<RecordBatch> {
        let _timer = self.elapsed.timer();
        let (n, base) = (p.batch.num_rows(), p.at);
        let beyond = self.queue.iter().find_map(|q| q.starts.first().map(|s| q.at + *s as u64)).unwrap_or(self.received);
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
            for (j, (slot, out)) in self.slots.iter_mut().zip(outs.iter_mut()).enumerate() {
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
                    Kind::Running { of, peers } => {
                        if group {
                            slot.running = Some((of.create_accumulator()?, ScalarValue::Null));
                        }
                        let Some((all, said)) = &mut slot.running else { return internal_err!("an aggregate's group has not begun") };
                        if !peers {
                            for i in from..to {
                                all.update_batch(&slices(&p.xs[j], i, 1))?;
                                out.values.push(all.evaluate()?);
                                out.lens.push(1);
                            }
                            continue;
                        }
                        if tie {
                            all.update_batch(&slices(&p.xs[j], from, len))?;
                            // (the peers of a batch's last row that later batches hold: `pop_ready` waited for the last)
                            for q in self.queue.iter().take_while(|_| to == n) {
                                let more = q.ties.first().copied().unwrap_or(q.batch.num_rows());
                                if more > 0 {
                                    all.update_batch(&slices(&q.xs[j], 0, more))?;
                                }
                                if !q.ties.is_empty() {
                                    break;
                                }
                            }
                            *said = all.evaluate()?;
                        }
                        out.values.push(said.clone());
                        out.lens.push(len);
                    }
                }
            }
        }
        let mut cols = p.batch.columns().to_vec();
        for (j, (slot, out)) in self.slots.iter_mut().zip(outs).enumerate() {
            let x = p.xs[j].first();
            let col: ArrayRef = match (&slot.kind, x) {
                (Kind::Number | Kind::Rank | Kind::Dense, _) => Arc::new(Int64Array::from(out.ints)),
                (Kind::Shift { shift: 0, .. }, Some(x)) => Arc::clone(x),
                (Kind::Shift { default, .. }, _) => {
                    let fill = default.to_array()?;
                    let arrays: Vec<&dyn Array> = slot.entries.iter().map(|(_, a)| a.as_ref()).chain(once(fill.as_ref())).collect();
                    interleave(&arrays, &out.picks)?
                }
                (Kind::First(_), Some(x)) => {
                    let kept = slot.kept.clone().unwrap_or_else(|| x.slice(0, 1));
                    interleave(&[kept.as_ref(), x.as_ref()], &out.picks)?
                }
                (Kind::Running { .. }, _) => {
                    let values = ScalarValue::iter_to_array(out.values)?;
                    if values.len() == n {
                        values
                    } else {
                        take(&values, &UInt32Array::from_iter_values(out.lens.iter().enumerate().flat_map(|(i, len)| repeat_n(i as u32, *len))), None)?
                    }
                }
                _ => return internal_err!("a window function's input is missing"),
            };
            cols.push(col);
            if let (Kind::First(_), Some(x), Some(at)) = (&slot.kind, x, out.last) {
                slot.kept = Some(ScalarValue::try_from_array(x.as_ref(), at)?.to_array()?);
            }
            if let Kind::Shift { shift, .. } = &slot.kind {
                // (an array no row still to come can reach: its last row plus the shift is behind the next row)
                let next = (base + n as u64) as i128;
                while slot.entries.front().is_some_and(|(at, a)| *at as i128 + a.len() as i128 + *shift as i128 <= next) {
                    slot.entries.pop_front();
                }
            }
        }
        self.baseline.record_output(n);
        self.reserve()?;
        Ok(RecordBatch::try_new(self.schema.clone(), cols)?)
    }

    /// Sets the reservation to what the queue and the lags' arrays hold; where the pool refuses it, the statement is out of memory.
    fn reserve(&self) -> Result<()> {
        let Some(r) = &self.reservation else { return Ok(()) };
        let queued: usize = self.queue.iter().map(|p| crate::answer::size(&p.batch)).sum();
        let arrays: usize = self.slots.iter().flat_map(|s| s.entries.iter()).map(|(_, a)| crate::answer::values_size(a)).sum();
        r.try_resize(queued + arrays).map_err(|_| refusal(self.pool.as_ref(), false))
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
fn lookup(entries: &VecDeque<(u64, ArrayRef)>, from: u64, to: u64, picks: &mut Vec<(usize, usize)>) -> Result<()> {
    let mut at = from;
    while at < to {
        let i = entries.partition_point(|(start, _)| *start <= at);
        let held = i.checked_sub(1).and_then(|i| entries.get(i).map(|(start, arr)| (i, *start, arr.len() as u64)));
        let Some((i, start, len)) = held.filter(|(_, start, len)| at < start + len) else { return internal_err!("a row's `x` is not held") };
        let stop = (start + len).min(to);
        picks.extend((at..stop).map(|t| (i, (t - start) as usize)));
        at = stop;
    }
    Ok(())
}

/// The rows of a batch where a key starts: where `cols` change, and the first row when `first` says it starts one.
fn breaks(cols: &[ArrayRef], first: bool) -> Result<Vec<usize>> {
    let mut at: Vec<usize> = if cols.is_empty() { vec![] } else { partition(cols)?.ranges().iter().skip(1).map(|r| r.start).collect() };
    if first {
        at.insert(0, 0);
    }
    Ok(at)
}

/// `len` rows of each array, from row `from`.
fn slices(arrays: &[ArrayRef], from: usize, len: usize) -> Vec<ArrayRef> { arrays.iter().map(|a| a.slice(from, len)).collect() }

/// The values of `exprs` over `batch`, one array each.
fn columns(exprs: &[Arc<dyn PhysicalExpr>], batch: &RecordBatch) -> Result<Vec<ArrayRef>> { exprs.iter().map(|e| e.evaluate(batch)?.into_array(batch.num_rows())).collect() }

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Decimal128Array, Float64Array, Int32Array, Int64Array, ListArray, StringViewArray};
    use datafusion::arrow::datatypes::{Field, Int32Type, Schema};
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::datasource::MemTable;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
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
    /// `s5` and `s40` (texts), `dec` (DECIMAL(12,2)) and `l` (a list), each a tenth NULL. Cut into batches of `batch` rows,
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
            for x in ["i", "f", "s5", "s40", "dec", "l"] {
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

    /// Aggregates from their group's start: over a row's peers and row by row, over ties that run through many batches, beside a
    /// `row_number`, with a DISTINCT, and over no order at all.
    #[tokio::test]
    async fn running_aggregates() {
        let aggregates = [
            "sum(i)", "sum(f)", "sum(dec)", "avg(i)", "avg(f)", "avg(dec)", "count(*)", "count(s5)", "min(f)", "max(s40)", "max(i)", "bool_or(i > 3)", "stddev(i)", "count(DISTINCT i)",
            "string_agg(left(s5, 1), ',')",
        ];
        for (batch, rows) in [(8192, 30_000), (7, 700)] {
            for a in aggregates {
                if batch == 8192 && a.starts_with("string_agg") {
                    continue; // (a text as long as its group for each of 20,000 rows)
                }
                let sql = format!(
                    "SELECT g, t, {a} OVER (PARTITION BY g ORDER BY t) p, {a} OVER (PARTITION BY g ORDER BY t ROWS UNBOUNDED PRECEDING) r, row_number() OVER (PARTITION BY g ORDER BY t) n FROM t"
                );
                let (_, by_batch) = same(&sql, rows, batch, 1, None).await;
                assert!(by_batch, "{sql}");
            }
            for sql in [
                "SELECT sum(i) OVER (ORDER BY t), lead(i, 20) OVER (ORDER BY t), rank() OVER (ORDER BY t) FROM t",
                "SELECT count(*) OVER (ORDER BY i % 2), sum(i) OVER (ORDER BY i % 2 GROUPS UNBOUNDED PRECEDING) FROM t",
                "SELECT max(f) OVER (PARTITION BY g ORDER BY t DESC, id), sum(i + 1) OVER (PARTITION BY g ORDER BY t DESC, id) FROM t",
            ] {
                let (_, by_batch) = same(sql, rows, batch, 1, None).await;
                assert!(by_batch, "{sql}");
            }
        }
    }

    /// Windows that stay DataFusion's: IGNORE NULLS, an aggregate with a FILTER or a frame that slides, and a `row_number` beside one.
    #[tokio::test]
    async fn stands_aside_where_it_must() {
        let (rows, batch) = (30_000, 8192);
        for sql in [
            "SELECT lag(i) IGNORE NULLS OVER (PARTITION BY g ORDER BY t) FROM t",
            "SELECT sum(i) FILTER (WHERE i > 0) OVER (PARTITION BY g ORDER BY t) FROM t",
            "SELECT sum(i) OVER (PARTITION BY g ORDER BY t ROWS 3 PRECEDING) FROM t",
            "SELECT row_number() OVER w, sum(i) OVER (PARTITION BY g ORDER BY t ROWS 3 PRECEDING) FROM t WINDOW w AS (PARTITION BY g ORDER BY t)",
        ] {
            let (_, by_batch) = same(sql, rows, batch, 1, None).await;
            assert!(!by_batch, "{sql}");
        }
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
