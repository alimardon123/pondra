//! What a window holds counts in the query memory (invariant 414). DataFusion's windows keep the rows they still need
//! with no memory reservation, so `count(*) OVER ()` over 60 M rows grew a node until the OS killed it. Each window sits
//! between `HeldInExec` (counts each batch going in) and `HeldOutExec` (lets go of each batch as its rows come out), which
//! share one reservation per partition. A window that streams copies its string columns plain (`plain_below`), so the
//! strings its views point into are no longer uncounted; still uncounted: what DataFusion keeps inside a window beyond
//! those rows (a frame's rows behind those given out, `WindowAggExec`'s concatenation, the view columns a partition key
//! or a function reads, which stay views). Every streaming window gets this pair, but one `windows_by_batch` takes, which holds
//! a few rows and counts them itself (its refusal is `refusal`, as this one's).
//! `LeanExec` is the other operator here: a sort's output of strings holds only its own rows' strings (`LeanSorts`), and so
//! does a join's whose rows another join gathers (`LeanBuilds`).
use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{cast, CastExpr, Column};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::execution_plan::{replace_children_if_necessary, CardinalityEffect};
use datafusion::physical_plan::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties, StatisticsArgs};
use futures::StreamExt;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

/// One partition's bytes in a window: the reservation, and the (rows, bytes) of each batch that went in whose rows haven't
/// come out yet, oldest first.
#[derive(Debug)]
struct Held {
    reservation: MemoryReservation,
    batches: VecDeque<(usize, usize)>, // (rows, bytes) of each batch in, oldest first
}

/// Each partition's `Held`, from its `HeldOutExec`'s execute to its `HeldInExec`'s. Copies of a plan share it
/// (`with_new_children`), and each partition of a plan runs one execution at a time.
#[derive(Debug, Default)]
struct Slots(Mutex<HashMap<usize, Arc<Mutex<Held>>>>);

/// The window's output side: lets go of each batch's bytes as the window hands its rows out.
#[derive(Debug)]
pub struct HeldOutExec {
    input: Arc<dyn ExecutionPlan>,
    slots: Arc<Slots>,
    props: Arc<PlanProperties>,
}

/// The window's input side: counts each batch going into the window against the query memory. `whole`: the window is a
/// `WindowAggExec` over whole partitions, which the frugal retry answers (its refusal says so: `query::exhausted`).
#[derive(Debug)]
pub struct HeldInExec {
    input: Arc<dyn ExecutionPlan>,
    slots: Arc<Slots>,
    props: Arc<PlanProperties>,
    extra: usize,
    whole: bool,
}

/// The bytes a batch's rows hold in a window: their own (a slice of a bigger batch counts its own rows: `answer::size`),
/// and the window's own columns for them.
fn bytes(b: &RecordBatch, extra: usize) -> usize { crate::answer::size(b) + b.num_rows() * extra }

/// Lets go of the bytes of the oldest batches whose rows have come out: `rows` rows of them, in order.
fn release(h: &mut Held, mut rows: usize) {
    let mut freed = 0;
    while rows > 0 {
        let Some(&(n, b)) = h.batches.front() else { break };
        if n <= rows {
            h.batches.pop_front();
            (rows, freed) = (rows - n, freed + b);
        } else {
            let part = b * rows / n;
            h.batches[0] = (n - rows, b - part);
            (rows, freed) = (0, freed + part);
        }
    }
    h.reservation.shrink(freed.min(h.reservation.size())); // (`shrink` panics past what it holds)
}

/// Plans every window between its counting pair. The last physical rule that moves anything (`optimize::physical_rules`):
/// nothing after it moves a window (only `few_groups::FewGroups` comes after, wrapping a partial aggregate where it is).
#[derive(Debug)]
pub struct Windows;

impl PhysicalOptimizerRule for Windows {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let keys = key_columns(&plan)?;
        crate::optimize::execs_up(plan, &mut |node| {
            // (one that runs another way counts its own rows: `windows_whole`)
            let window = crate::shown::ShownExec::as_is(&node) && (node.is::<WindowAggExec>() || node.is::<BoundedWindowAggExec>());
            let counted = node.children().first().is_some_and(|c| c.is::<HeldInExec>()); // (the rule may meet a plan twice)
            if !window || node.children().len() != 1 || counted {
                return Ok(Transformed::no(node));
            }
            let child = node.children()[0].clone();
            let child_fields = child.schema().fields().len();
            let extra: usize = node.schema().fields()[child_fields..].iter().map(|f| f.data_type().primitive_width().unwrap_or(16)).sum(); // (the window's own columns, a value a row each)
            // (`WindowAggExec` concatenates once at the end and is counted whole: only a streaming window is changed)
            let streams = node.downcast_ref::<BoundedWindowAggExec>().is_some_and(|w| !reads_view(w, &child.schema()));
            let whole = node.is::<WindowAggExec>();
            let input = if streams { plain_below(&child, &keys)? } else { child.clone() };
            let uncast = !Arc::ptr_eq(&input, &child);
            let slots = Arc::new(Slots::default());
            let kid: Arc<dyn ExecutionPlan> = Arc::new(HeldInExec { props: input.properties().clone(), input, slots: slots.clone(), extra, whole });
            let w = replace_children_if_necessary(node, vec![kid])?; // (`with_new_children` is deprecated in DataFusion 55.1: the repo's own call, as in `optimize.rs`)
            let out: Arc<dyn ExecutionPlan> = Arc::new(HeldOutExec { props: w.properties().clone(), input: w, slots });
            Ok(Transformed::yes(if uncast { views_back(&out, &child.schema())? } else { out }))
        })
        .data()
    }

    fn name(&self) -> &str {
        "held_windows"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The plain type a view column is held as, or None for every other type.
fn plain(t: &DataType) -> Option<DataType> {
    match t {
        DataType::Utf8View => Some(DataType::Utf8),
        DataType::BinaryView => Some(DataType::Binary),
        _ => None,
    }
}

/// The names of the columns the windows of `plan`, streaming or not, read as partition keys. A key stays a view: a projection that casts it
/// hides the ordering the window finds its partitions by (`get_partition_by_sort_exprs`), and the window fails. The other
/// columns of an ordering pass through a projection as they are, so an expression of them keeps its order.
fn key_columns(plan: &Arc<dyn ExecutionPlan>) -> Result<HashSet<String>> {
    let mut names = HashSet::new();
    crate::optimize::execs_seen(plan, &mut |node| {
        let streams = node.downcast_ref::<BoundedWindowAggExec>().map(|w| w.window_expr());
        let windows = streams.or_else(|| node.downcast_ref::<WindowAggExec>().map(|w| w.window_expr())).or_else(|| crate::windows_by_batch::functions(node));
        for key in windows.unwrap_or_default().iter().flat_map(|w| w.partition_by()) {
            names.extend(collect_columns(key).into_iter().map(|c| c.name().to_string()));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(names)
}

/// Whether a window function reads a view column of its input as an argument. The function's output takes that column's
/// type, so such a window keeps its input as it is.
fn reads_view(window: &BoundedWindowAggExec, input: &Schema) -> bool {
    window.window_expr().iter().flat_map(|w| w.expressions()).any(|arg| {
        collect_columns(&arg).iter().any(|c| input.fields().get(c.index()).is_some_and(|f| plain(f.data_type()).is_some()))
    })
}

/// `input` with each column cast to the type `types` gives it, or `input` itself when no type changes. A column keeps its
/// name, its nullability and its mark: a cast by type alone takes a jsonb's extension name off it, and the plan is refused.
fn recast(input: &Arc<dyn ExecutionPlan>, types: impl Fn(usize, &Field) -> DataType) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let mut exprs = vec![];
    let mut changed = false;
    for (i, f) in schema.fields().iter().enumerate() {
        let to = types(i, f);
        let mut column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(f.name(), i));
        if to != *f.data_type() {
            column = Arc::new(CastExpr::new_with_target_field(column, Arc::new(f.as_ref().clone().with_data_type(to)), None));
            changed = true;
        }
        exprs.push((column, f.name().clone()));
    }
    if !changed {
        return Ok(Arc::clone(input));
    }
    Ok(Arc::new(ProjectionExec::try_new(exprs, Arc::clone(input))?))
}

/// A streaming window's input with its string columns plain: each view column that no partition key reads is cast to its
/// plain type. The window holds the plain copies, so the view buffers of the rows it has let go are not kept (a window
/// concatenates its partition's batches, and concatenating views keeps every batch's buffers).
fn plain_below(input: &Arc<dyn ExecutionPlan>, keys: &HashSet<String>) -> Result<Arc<dyn ExecutionPlan>> {
    recast(input, |_, f| match plain(f.data_type()) {
        Some(to) if !keys.contains(f.name()) => to,
        _ => f.data_type().clone(),
    })
}

/// A window's output with its columns from the input back in the types they had, so everything above sees the schema it
/// was planned with.
fn views_back(out: &Arc<dyn ExecutionPlan>, input: &Schema) -> Result<Arc<dyn ExecutionPlan>> {
    recast(out, |i, f| if i < input.fields().len() { input.field(i).data_type().clone() } else { f.data_type().clone() })
}

impl DisplayAs for HeldOutExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "HeldOutExec")
    }
}

impl DisplayAs for HeldInExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "HeldInExec")
    }
}

fn one_input(mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
    match children.len() {
        1 => Ok(children.swap_remove(0)),
        n => Err(DataFusionError::Internal(format!("this operator has one input, not {n}"))),
    }
}

impl ExecutionPlan for HeldOutExec {
    fn name(&self) -> &str {
        "HeldOutExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let input = one_input(children)?;
        Ok(Arc::new(HeldOutExec { props: input.properties().clone(), input, slots: self.slots.clone() }))
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(&self, input_stats: &[Arc<Statistics>], _: &StatisticsArgs) -> Result<Arc<Statistics>> {
        Ok(input_stats[0].clone())
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let held = Arc::new(Mutex::new(Held {
            // (A window never spills: its rows wait for the partition's end. It is spillable so the pool gives it a fair
            // share beside the sorts that feed it. `FairSpillPool` refuses an unspillable grow whenever the sorts' shares are
            // full, though the window holds little; a spillable one is checked against its own share, and refused past it.)
            reservation: MemoryConsumer::new(format!("Window[{p}]")).with_can_spill(true).register(ctx.memory_pool()),
            batches: VecDeque::new(),
        }));
        self.slots.0.lock().unwrap().insert(p, held.clone());
        let s = self.input.execute(p, ctx); // (the window executes its input at once: that is how HeldInExec finds `held`)
        self.slots.0.lock().unwrap().remove(&p);
        let s = s?;
        let schema = s.schema();
        let out = s.map(move |item| -> Result<RecordBatch> {
            let batch = item?;
            release(&mut held.lock().unwrap(), batch.num_rows());
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, out)))
    }
}

impl ExecutionPlan for HeldInExec {
    fn name(&self) -> &str {
        "HeldInExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let input = one_input(children)?;
        Ok(Arc::new(HeldInExec { props: input.properties().clone(), input, slots: self.slots.clone(), extra: self.extra, whole: self.whole }))
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(&self, input_stats: &[Arc<Statistics>], _: &StatisticsArgs) -> Result<Arc<Statistics>> {
        Ok(input_stats[0].clone())
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let held = self.slots.0.lock().unwrap().get(&p).cloned();
        let pool = Arc::clone(ctx.memory_pool());
        // (the sorts feeding the window merge fewer spilled runs at once, so the pool keeps room for it: `store::window_sorts`)
        let ctx = crate::store::window_sorts(ctx);
        let s = self.input.execute(p, ctx)?;
        let Some(held) = held else { return Ok(s) }; // (run without its HeldOutExec: the input as it is)
        let schema = s.schema();
        let (extra, whole) = (self.extra, self.whole);
        let out = s.map(move |item| -> Result<RecordBatch> {
            let batch = item?;
            if batch.num_rows() == 0 {
                return Ok(batch);
            }
            let b = bytes(&batch, extra);
            let mut h = held.lock().unwrap();
            h.reservation.try_grow(b).map_err(|_| refusal(pool.as_ref(), whole))?;
            h.batches.push_back((batch.num_rows(), b));
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, out)))
    }
}

/// The refusal of a window's batch that `pool` can't take: `ResourcesExhausted` where the window is over whole partitions (the
/// frugal retry answers it), else a plain error. Both give 53200 on every door, by the message's words.
pub(crate) fn refusal(pool: &dyn MemoryPool, whole: bool) -> DataFusionError {
    let figure = match pool.memory_limit() {
        MemoryLimit::Finite(bytes) => format!(" ({} MB)", bytes >> 20),
        _ => String::new(),
    };
    let message = format!("out of memory: a window holds more rows than this node's memory for queries{figure}: partition it by more columns, or {}", crate::env::raise_memory());
    // ("Resources exhausted" is what starts the frugal retry (`query::exhausted`): a window over whole partitions is answered
    // there as a GROUP BY. A streaming window's retry would run out the same way, so its refusal is a plain error.)
    match whole {
        true => DataFusionError::ResourcesExhausted(message),
        false => DataFusionError::Execution(message),
    }
}

/// The memory of a window's step. It takes part in the pool from its start, whatever it holds: a sort alone in the pool fills it, and
/// then its own merge finds no room (a `row_number()` over a million rows was refused under a user's 16 MB). It counts what is held
/// past two batches: no step of DataFusion's counts those in its hand, and beside a sort's merge there may be no room for them (a lead
/// over 700,000 rows was refused at 200 MB).
pub(crate) struct Room {
    pool: Arc<dyn MemoryPool>,
    whole: bool,
    hand: usize,
    taken: MemoryReservation,
}

impl Room {
    /// For the step `name`, over whole partitions or not (`refusal`).
    pub(crate) fn new(name: String, pool: &Arc<dyn MemoryPool>, whole: bool) -> Self {
        Room { pool: Arc::clone(pool), whole, hand: 0, taken: MemoryConsumer::new(name).with_can_spill(true).register(pool) }
    }

    /// A batch of so many bytes came in.
    pub(crate) fn came(&mut self, bytes: usize) { self.hand = self.hand.max(2 * bytes); }

    /// The step holds so many bytes now: refused where the pool has no room for them.
    pub(crate) fn hold(&self, bytes: usize) -> Result<()> {
        self.taken.try_resize(bytes.saturating_sub(self.hand)).map_err(|_| refusal(self.pool.as_ref(), self.whole))
    }
}

/// Hands up each batch with only its own rows' strings (`answer::compact`). A sort reads a string column as views into
/// its input's buffers, and `take` and the merge's `interleave` copy the views but keep those buffers: a batch of
/// 8,192 rows then points into every batch of the runs it merges. The merge above counts each batch's buffers whole,
/// so 4 partitions of a 10 M-row sort of md5 strings counted 66 MB for about 2 MB of rows, and a 256 MB pool refused
/// it (`SortPreservingMergeExec`). Passing the batches through `compact` costs a copy only where they are wasteful.
///
/// What it does to a batch is `Lean`'s: rows a join hands to one that gathers them need less (why: `LeanBuilds`), and those
/// a MIN's bound is read from something else (why: `optimize::MinMaxBounds`), and those that only say which keys are there one
/// of each key (why: `keys_once`).
#[derive(Debug)]
pub struct LeanExec {
    input: Arc<dyn ExecutionPlan>,
    how: Lean,
}

/// What a `LeanExec` does to each batch.
#[derive(Debug, Clone)]
enum Lean {
    /// It holds only its own rows' strings (`answer::compact`).
    Own,
    /// It names few buffers, each once (`answer::few_names`).
    Named,
    /// It is as it was, and left out when no row has a value of this column: a look at its count of NULLs.
    Valued(usize),
    /// Its rows but those whose key was handed up already, about (why: `keys_once`).
    EachKey(Arc<crate::keys_once::EachKey>),
}

impl LeanExec {
    /// `input` without its batches of no rows, and those whose every row is NULL in `column`.
    pub(crate) fn with_values(input: Arc<dyn ExecutionPlan>, column: usize) -> LeanExec {
        LeanExec { input, how: Lean::Valued(column) }
    }

    /// `input`'s rows, each key of them about once.
    pub(crate) fn each_key(input: Arc<dyn ExecutionPlan>, keys: crate::keys_once::EachKey) -> LeanExec { LeanExec { input, how: Lean::EachKey(Arc::new(keys)) } }

    /// How it hands up each key about once, if it does.
    pub(crate) fn each(&self) -> Option<&crate::keys_once::EachKey> { if let Lean::EachKey(each) = &self.how { Some(each) } else { None } }
}

impl DisplayAs for LeanExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "LeanExec")?;
        match &self.how {
            Lean::Own => Ok(()),
            Lean::Named => write!(f, ": few string buffers"),
            Lean::Valued(c) => write!(f, ": batches with a value of {}", self.input.schema().field(*c).name()),
            Lean::EachKey(each) => {
                write!(f, ": each [{}] about once", each.keys.iter().map(|k| k.to_string()).collect::<Vec<_>>().join(", "))?;
                let Some(apart) = &each.apart else { return Ok(()) };
                let what = match apart.enough {
                    crate::keys_once::Enough::Two => "two values of",
                    crate::keys_once::Enough::Least => "its least",
                    crate::keys_once::Enough::Greatest => "its greatest",
                };
                write!(f, ", {what} {}", apart.of)
            }
        }
    }
}

impl ExecutionPlan for LeanExec {
    fn name(&self) -> &str {
        "LeanExec"
    }

    // (no properties of its own: it hands up what its input does, in the same order and partitions)
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        match &self.how {
            Lean::EachKey(each) => {
                let roots: Vec<Arc<dyn PhysicalExpr>> = each.keys.iter().chain(each.apart.as_ref().map(|a| &a.of)).cloned().collect();
                datafusion::physical_plan::apply_expression_roots(&roots, f)
            }
            _ => Ok(TreeNodeRecursion::Continue),
        }
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(LeanExec { input: one_input(children)?, how: self.how.clone() }))
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    // (the rows are the input's, so its statistics are too, but for those of each key once: `guard` and the history read them above a sort)
    fn statistics_from_inputs(&self, input_stats: &[Arc<Statistics>], args: &StatisticsArgs) -> Result<Arc<Statistics>> {
        Ok(match &self.how {
            Lean::EachKey(each) => Arc::new(each.expected(&input_stats[0], args.partition().map_or(self.input.properties().output_partitioning().partition_count(), |_| 1))),
            _ => input_stats[0].clone(),
        })
    }

    // (a filter of the join above, on its keys, goes on down: a key is there without the rows it drops or it isn't asked for)
    fn gather_filters_for_pushdown(&self, _: FilterPushdownPhase, filters: Vec<Arc<dyn PhysicalExpr>>, _: &ConfigOptions) -> Result<FilterDescription> {
        match self.how {
            Lean::EachKey(_) => FilterDescription::from_children(filters, &self.children()),
            _ => Ok(FilterDescription::all_unsupported(&filters, &self.children())),
        }
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        match self.how {
            Lean::Valued(_) | Lean::EachKey(_) => CardinalityEffect::LowerEqual,
            Lean::Own | Lean::Named => CardinalityEffect::Equal,
        }
    }

    fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let s = self.input.execute(p, Arc::clone(&ctx))?;
        let schema = s.schema();
        Ok(match self.how {
            Lean::EachKey(ref each) => Arc::clone(each).of(s, p, &ctx)?,
            Lean::Own => Box::pin(RecordBatchStreamAdapter::new(schema, s.map(|item| item.map(crate::answer::compact)))),
            Lean::Named => Box::pin(RecordBatchStreamAdapter::new(schema, s.map(|item| item.map(crate::answer::few_names)))),
            Lean::Valued(c) => {
                let out = s.filter(move |item| std::future::ready(item.as_ref().map_or(true, |b| b.column(c).logical_null_count() < b.num_rows())));
                Box::pin(RecordBatchStreamAdapter::new(schema, out))
            }
        })
    }
}

/// Puts a `LeanExec` above each sort that keeps all its rows and sorts strings (why: `LeanExec`). A top-N keeps a few
/// rows, so it is left alone. A second run wraps nothing again: a `LeanExec` over a `LeanExec` becomes the inner one.
#[derive(Debug)]
pub struct LeanSorts;

impl PhysicalOptimizerRule for LeanSorts {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::optimize::execs_up(plan, &mut |node| {
            if let Some(lean) = node.downcast_ref::<LeanExec>() {
                if matches!(lean.how, Lean::Own) && lean.input.is::<LeanExec>() {
                    return Ok(Transformed::yes(lean.input.clone()));
                }
                return Ok(Transformed::no(node));
            }
            let all_rows = node.downcast_ref::<SortExec>().is_some_and(|s| s.fetch().is_none());
            if all_rows && has_views(&node) {
                let lean: Arc<dyn ExecutionPlan> = Arc::new(LeanExec { input: node, how: Lean::Own });
                return Ok(Transformed::yes(lean));
            }
            Ok(Transformed::no(node))
        })
        .data()
    }

    fn name(&self) -> &str {
        "lean_sorts"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Puts a `LeanExec` above each join whose rows a join above it gathers as its build side, and above those of a recursive
/// query, whose next round gathers them. A join puts its build side's batches end to end, and each batch it hands up names
/// every buffer of every string batch in there; gathered again, once for each batch. So the buffers a batch names grew by
/// the build side's batches with each join: with 200,000 rows on the build side (25 batches), five joins took 0.6 s, six
/// ran past 8 s and ten ran a node out of memory. The one next below the gathering join is enough (it hands up the columns
/// of those below it too), and an aggregate's strings are its own.
#[derive(Debug)]
pub struct LeanBuilds;

impl LeanBuilds {
    /// `node` with what it says done below it, and on it. `gathered`: rows that `node` hands up are gathered above.
    fn below(node: Arc<dyn ExecutionPlan>, gathered: bool) -> Result<Arc<dyn ExecutionPlan>> {
        // (the input a join puts end to end)
        let gathers = match () {
            _ if node.is::<HashJoinExec>() || node.is::<NestedLoopJoinExec>() || node.is::<CrossJoinExec>() => Some(0),
            _ if node.is::<crate::asof::AsOfJoinExec>() => Some(1),
            _ => None,
        };
        let lean = node.is::<AggregateExec>() || node.downcast_ref::<LeanExec>().is_some_and(|l| matches!(l.how, Lean::Own | Lean::Named));
        let above = |i: usize| match gathers {
            Some(input) => i == input,
            None => (gathered && !lean) || node.is::<RecursiveQueryExec>(),
        };
        let inputs = node.children().into_iter().enumerate().map(|(i, input)| LeanBuilds::below(input.clone(), above(i))).collect::<Result<Vec<_>>>()?;
        let node = if inputs.is_empty() { node } else { replace_children_if_necessary(node, inputs)? };
        Ok(match gathers.is_some() && gathered && has_views(&node) {
            true => Arc::new(LeanExec { input: node, how: Lean::Named }),
            false => node,
        })
    }
}

impl PhysicalOptimizerRule for LeanBuilds {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> { LeanBuilds::below(plan, false) }
    fn name(&self) -> &str { "lean_builds" }
    fn schema_check(&self) -> bool { true }
}

/// Whether `node` hands up a column of views, which name the buffers its strings are in.
fn has_views(node: &Arc<dyn ExecutionPlan>) -> bool { node.schema().fields().iter().any(|f| crate::answer::holds_views(f.data_type())) }

/// An aggregate that keeps every value of its group to pick from them (`keeps_every_value`: a median) is
/// planned in one step: its rows go to their group's partition (`SinglePartitioned`) or, with no GROUP BY,
/// to one (`Single`), and each group's values are held there once. DataFusion plans every aggregate in two steps, a partial
/// one on each partition and a final one: for these the partial step's state is a copy of all its values, which the final
/// step copies again, so the same values were held two or three times over and the copying took most of the time (a median
/// of 60 M values in 3 groups: 8.2 s on four partitions, 2.0 s on one; past 2 GB of memory only on its frugal retry).
/// Before `EnsureRequirements`, which then sends the rows where the one step asks for them, as it does for one partition.
#[derive(Debug)]
pub struct HeldOnce;

/// Whether an aggregate keeps every value it was given to pick from them, so a partial step saves nothing: its DISTINCT form
/// keeps each value once, and a partial step can save much there, so it is left as it is. (`array_agg` and `string_agg` keep
/// every value too, as their answer: they are left as they are until measured. `percentile_cont` keeps every value as well,
/// but measured it was slower in one step than in two: 1.3 s against 1.1 s, a p90 of 60 M values in 3 groups.) A median of
/// anything but numbers (an interval, a date) is not one of these: its values are not the chunked median's, so it is left as it is.
fn keeps_every_value(a: &datafusion::physical_expr::aggregate::AggregateFunctionExpr, schema: &datafusion::arrow::datatypes::Schema) -> bool {
    let numeric = a.expressions().first().is_some_and(|x| x.data_type(schema).is_ok_and(|t| t.is_numeric()));
    !a.is_distinct() && a.fun().name() == "median" && numeric
}

/// A median held in chunks (`median::ChunkedMedian`): the pool counts what it holds. Of a DECIMAL that fits in 64 bits
/// (precision 18 or less, as TPC-H's prices) over the same values as 64-bit decimals: it holds each in 8 bytes, not 16, and
/// its middle value is the same number (the mean of two middle values too: their sum fits in 64 bits, and both halve it the
/// same way). The answer is cast back to the column's type (`recast`). Any other aggregate as it is.
fn held_median(a: &Arc<datafusion::physical_expr::aggregate::AggregateFunctionExpr>, schema: &datafusion::arrow::datatypes::SchemaRef) -> Result<Arc<datafusion::physical_expr::aggregate::AggregateFunctionExpr>> {
    let [arg] = &a.expressions()[..] else { return Ok(Arc::clone(a)) };
    if !keeps_every_value(a, schema) || !a.order_bys().is_empty() {
        return Ok(Arc::clone(a));
    }
    let arg = match arg.data_type(schema)? {
        DataType::Decimal128(precision, scale) if precision <= 18 => cast(Arc::clone(arg), schema, DataType::Decimal64(precision, scale))?,
        _ => Arc::clone(arg),
    };
    let chunked = Arc::new(datafusion::logical_expr::AggregateUDF::new_from_impl(crate::median::ChunkedMedian::default()));
    let built = datafusion::physical_expr::aggregate::AggregateExprBuilder::new(chunked, vec![arg]).schema(Arc::clone(schema)).alias(a.name()).build()?;
    Ok(Arc::new(built))
}

impl PhysicalOptimizerRule for HeldOnce {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
        crate::optimize::execs_down(plan, &mut |node| {
            let Some(last) = node.downcast_ref::<AggregateExec>() else { return Ok(Transformed::no(node)) };
            let mode = match last.mode() {
                AggregateMode::Final => AggregateMode::Single,
                AggregateMode::FinalPartitioned => AggregateMode::SinglePartitioned,
                _ => return Ok(Transformed::no(node)),
            };
            let Some(first) = last.input().downcast_ref::<AggregateExec>() else { return Ok(Transformed::no(node)) };
            // (a grouping set's partial step makes its groups: left as it is)
            if *first.mode() != AggregateMode::Partial || !first.group_expr().is_single() || !first.aggr_expr().iter().any(|a| keeps_every_value(a, &first.input_schema())) {
                return Ok(Transformed::no(node));
            }
            let input_schema = first.input_schema();
            let aggregates = first.aggr_expr().iter().map(|a| held_median(a, &input_schema)).collect::<Result<Vec<_>>>()?;
            let one: Arc<dyn ExecutionPlan> = Arc::new(
                AggregateExec::try_new(mode, first.group_expr().clone(), aggregates, first.filter_expr().to_vec(), first.input().clone(), input_schema)?.with_limit_options(last.limit_options()),
            );
            let wanted = node.schema();
            if one.schema().fields().len() != wanted.fields().len() {
                return Ok(Transformed::no(node)); // (never seen: the one step answers what the two did)
            }
            let out = recast(&one, |i, _| wanted.field(i).data_type().clone())?; // (a narrowed median's answer, back in its type)
            if out.schema().fields() != wanted.fields() {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(out))
        })
        .data()
    }

    fn name(&self) -> &str {
        "held_once"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// An aggregate that keeps every value of its group (`keeps_every_value`) runs with no disk to spill to, so DataFusion
/// counts what it holds as memory that can't spill, and the pool lets it take what the query memory has free; past
/// that it is refused at once, and answered on the frugal retry's sort (invariant 424). Its spill helps nothing: a
/// median's group needs all its values back at once, and spilling its state copied them twice over first. As memory
/// that may spill, the pool (DataFusion's `FairSpillPool`) gave it an even share with every other operator that may
/// spill, the idle ones too: a median over 3 groups of 60 M values, 480 MB, had an eighth of a 683 MB pool on four
/// partitions (half of it on one, the sort above it taking the other half), so it was refused and answered on the
/// retry under a 2 GB cap, in 19-40 s (DuckDB 2.0.0: 2.8-3.3 s; this way, in chunks, `median::ChunkedMedian`, 0.8-1.2 s). `HeldValuesExec` above the aggregate runs it so; `HeldValuesInExec`
/// below it runs its input in the query's own context again, so the exchange and scan below spill as before. Last
/// (`optimize::physical_rules`), after the exchanges are in.
#[derive(Debug)]
pub struct HeldValues;

impl PhysicalOptimizerRule for HeldValues {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
        crate::optimize::execs_up(plan, &mut |node| {
            let Some(agg) = node.downcast_ref::<AggregateExec>() else { return Ok(Transformed::no(node)) };
            let one_step = matches!(agg.mode(), AggregateMode::Single | AggregateMode::SinglePartitioned) && !agg.group_expr().is_empty();
            if !one_step || !agg.aggr_expr().iter().any(|a| keeps_every_value(a, &agg.input().schema())) || agg.input().is::<HeldValuesInExec>() {
                return Ok(Transformed::no(node)); // (with no GROUP BY its memory can't spill already)
            }
            let input: Arc<dyn ExecutionPlan> = Arc::new(HeldValuesInExec { input: agg.input().clone() });
            let held: Arc<dyn ExecutionPlan> = Arc::new(HeldValuesExec { input: replace_children_if_necessary(node.clone(), vec![input])? });
            Ok(Transformed::yes(held))
        })
        .data()
    }

    fn name(&self) -> &str {
        "held_values"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The query's own context, kept in the one `HeldValuesExec` hands its aggregate, for `HeldValuesInExec` to give back.
#[derive(Debug)]
struct QueryContext(Arc<TaskContext>);

/// Above an aggregate that keeps every value: runs it with no disk to spill to (`HeldValues`).
#[derive(Debug)]
pub struct HeldValuesExec {
    input: Arc<dyn ExecutionPlan>,
}

/// Below that aggregate: runs its input in the query's own context again (`HeldValues`).
#[derive(Debug)]
pub struct HeldValuesInExec {
    input: Arc<dyn ExecutionPlan>,
}

impl DisplayAs for HeldValuesExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "HeldValuesExec")
    }
}

impl DisplayAs for HeldValuesInExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "HeldValuesInExec")
    }
}

/// The `ExecutionPlan` of an operator that hands up its input's rows as they are (in the same order and partitions,
/// with the same statistics), and runs it in the context `context` makes of the one it is given.
macro_rules! passing {
    ($exec:ident, $context:expr) => {
        impl ExecutionPlan for $exec {
            fn name(&self) -> &str {
                stringify!($exec)
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                self.input.properties()
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![&self.input]
            }

            fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }

            fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
                Ok(Arc::new($exec { input: one_input(children)? }))
            }

            fn maintains_input_order(&self) -> Vec<bool> {
                vec![true]
            }

            fn benefits_from_input_partitioning(&self) -> Vec<bool> {
                vec![false]
            }

            fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
                vec![ChildStats::At(partition)]
            }

            fn statistics_from_inputs(&self, input_stats: &[Arc<Statistics>], _: &StatisticsArgs) -> Result<Arc<Statistics>> {
                Ok(input_stats[0].clone())
            }

            fn cardinality_effect(&self) -> CardinalityEffect {
                CardinalityEffect::Equal
            }

            fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
                let context: fn(Arc<TaskContext>) -> Arc<TaskContext> = $context;
                self.input.execute(p, context(ctx))
            }
        }
    };
}

passing!(HeldValuesExec, |ctx| {
    use datafusion::execution::disk_manager::{DiskManager, DiskManagerMode};
    let Ok(no_disk) = DiskManager::builder().with_mode(DiskManagerMode::Disabled).build() else { return ctx };
    let runtime = Arc::new(datafusion::execution::runtime_env::RuntimeEnv { disk_manager: Arc::new(no_disk), ..ctx.runtime_env().as_ref().clone() });
    let config = ctx.session_config().clone().with_extension(Arc::new(QueryContext(ctx.clone())));
    Arc::new(TaskContext::new(ctx.task_id(), ctx.session_id(), config, ctx.scalar_functions().clone(), ctx.higher_order_functions().clone(), ctx.aggregate_functions().clone(), ctx.window_functions().clone(), runtime))
});

passing!(HeldValuesInExec, |ctx| ctx.session_config().get_extension::<QueryContext>().map_or(ctx, |own| own.0.clone()));

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::tree_node::TreeNode;
    use anyhow::Result as AnyResult;
    use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, StringViewArray};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{Field, Int64Type, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    fn small_session() -> AnyResult<SessionContext> {
        let rt = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(GreedyMemoryPool::new(4 << 20))).build_arc()?;
        let mut config = SessionConfig::new().with_target_partitions(1);
        config.options_mut().execution.sort_spill_reservation_bytes = 1 << 20; // (the default 10 MB is more than the pool)
        let mut rules = PhysicalOptimizer::new().rules;
        rules.push(Arc::new(Windows));
        Ok(SessionContext::new_with_state(SessionStateBuilder::new().with_config(config).with_runtime_env(rt).with_default_features().with_physical_optimizer_rules(rules).build()))
    }

    async fn answer(ctx: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>> {
        ctx.sql(sql).await?.collect().await
    }

    /// The one number a query answers, as an integer whatever its type.
    async fn number(ctx: &SessionContext, sql: &str) -> AnyResult<i64> {
        let batches = answer(ctx, sql).await?;
        let column = cast(batches[0].column(0), &DataType::Int64)?;
        Ok(column.as_primitive::<Int64Type>().value(0))
    }

    /// The error a query is refused with, or None when it answers.
    async fn refusal(ctx: &SessionContext, sql: &str) -> Option<anyhow::Error> {
        answer(ctx, sql).await.err().map(anyhow::Error::from)
    }

    /// Whether the query is refused with SQLSTATE 53200 (out of memory), found anywhere in its error's chain.
    async fn refused(ctx: &SessionContext, sql: &str) -> AnyResult<bool> {
        Ok(refusal(ctx, sql).await.is_some_and(|e| crate::codes::of(&e) == "53200"))
    }

    #[tokio::test]
    async fn a_window_over_every_row_is_refused_past_the_pool() -> AnyResult<()> {
        let ctx = small_session()?;
        assert!(refused(&ctx, "SELECT max(v + n) AS m FROM (SELECT value AS v, count(*) OVER () AS n FROM generate_series(1, 2000000))").await?);
        assert!(refused(&ctx, "SELECT max(n) AS n FROM (SELECT count(*) OVER () AS n FROM generate_series(1, 2000000))").await?); // (it reads no column: the window's own column counts)
        Ok(())
    }

    #[cfg(feature = "lake")] // (`query::exhausted` is a node's)
    #[tokio::test]
    async fn a_streaming_window_refused_past_the_pool_is_not_retried_frugally() -> AnyResult<()> {
        let ctx = small_session()?;
        // Every row is a peer of `c`, so the window holds them all until its input ends: a streaming window, which a frugal
        // run would not help. Its refusal must not start that retry (`query::exhausted`); a window over whole partitions must.
        let streaming = "SELECT max(s) AS m FROM (SELECT sum(id) OVER (ORDER BY c) AS s FROM (SELECT value AS id, 'a' AS c FROM generate_series(1, 2000000)))";
        assert!(planned(&ctx, streaming).await?.contains("BoundedWindowAggExec"), "not a streaming window");
        let e = refusal(&ctx, streaming).await.expect("refused past the pool");
        assert!(!crate::query::exhausted(&e), "{e:#}");
        assert_eq!(crate::codes::of(&e), "53200", "{e:#}");
        let whole = refusal(&ctx, "SELECT max(n) AS n FROM (SELECT count(*) OVER () AS n FROM generate_series(1, 2000000))").await.expect("refused past the pool");
        assert!(crate::query::exhausted(&whole), "{whole:#}");
        Ok(())
    }

    #[tokio::test]
    async fn a_window_that_lets_rows_go_answers_past_the_pool() -> AnyResult<()> {
        let ctx = small_session()?;
        assert_eq!(number(&ctx, "SELECT max(r) AS r FROM (SELECT row_number() OVER (ORDER BY value DESC) AS r FROM generate_series(1, 2000000))").await?, 2000000); // (the sort spills; the window streams)
        assert_eq!(number(&ctx, "SELECT max(r + length(p)) AS m FROM (SELECT row_number() OVER () AS r, p FROM (SELECT CASE WHEN value > 1000000 THEN repeat('x', 100) ELSE 'x' END AS p FROM generate_series(1, 2000000)))").await?, 2000100); // (rows widen as they stream: each batch released as it goes out)
        Ok(())
    }

    #[tokio::test]
    async fn explain_puts_the_counting_pair_around_the_window() -> AnyResult<()> {
        let ctx = small_session()?;
        let batches = answer(&ctx, "EXPLAIN SELECT max(v + n) AS m FROM (SELECT value AS v, count(*) OVER () AS n FROM generate_series(1, 2000000))").await?;
        let plan = batches.iter().flat_map(|b| b.column(1).as_string::<i32>().iter().flatten().map(str::to_string)).collect::<Vec<_>>().join("\n");
        let out = plan.find("HeldOutExec").expect("HeldOutExec in the plan");
        let window = plan.find("WindowAggExec").expect("a window in the plan");
        let inside = plan.find("HeldInExec").expect("HeldInExec in the plan");
        assert!(out < window && window < inside, "{plan}");
        Ok(())
    }

    #[test]
    fn a_batch_of_strings_counts_their_buffers() -> AnyResult<()> {
        let strings: Vec<String> = (0..1000).map(|i| format!("{i:0>50}")).collect();
        let array = StringViewArray::from(strings);
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(array)])?;
        assert!(bytes(&batch, 0) >= 50_000, "{}", bytes(&batch, 0));
        Ok(())
    }

    /// Nothing after it moves a window: `few_groups::FewGroups` wraps a step where it is,
    /// `packed_sort::PackedSorts` stands in a sort's place, `nans::NanBounds` marks a scan's filter, `kept_keys::KeysInScan` and
    /// `keys_first::KeysFirst` wrap a join's build side and give a scan its keys, `left_out::LeavesOut` runs a join another way over scans that do its work,
    /// `best_pages::BestPages` and `from_last::FromLast` have a top-N's scan read its rows another way, `word_lists::WordLists` has a scan ask its files,
    /// `any_groups::AnyGroups` puts a step between a grouping and its input, and `reuse::Onces` puts a held WITH's copy where its leaf stands.
    #[test]
    fn the_window_rule_is_the_last_physical_rule() {
        let names: Vec<String> = crate::optimize::physical_rules().iter().map(|r| r.name().to_string()).collect();
        let at = names.iter().position(|n| n == "held_windows").expect("held_windows");
        assert_eq!(names[at + 1..], ["few_groups", "nan_bounds", "range_joins", "nested_rows", "packed_sorts", "keys_once_sent", "keys_in_scan", "keys_first", "leaves_out", "best_pages", "word_lists", "from_last", "any_groups", "Onces"], "{names:?}");
        assert!(["lean_sorts", "lean_builds"].iter().all(|r| names.iter().any(|n| n == r)), "{names:?}");
    }

    /// DataFusion's own physical rules, plus `LeanSorts` when `lean`, and `Windows` last as `physical_rules` ends
    /// with it. No small pool: these tests are about what a sort hands up, not about refusals.
    fn session(partitions: usize, lean: bool) -> SessionContext {
        let mut rules = PhysicalOptimizer::new().rules;
        if lean {
            rules.push(Arc::new(LeanSorts));
        }
        rules.push(Arc::new(Windows));
        let config = SessionConfig::new().with_target_partitions(partitions).with_batch_size(1024);
        SessionContext::new_with_state(SessionStateBuilder::new().with_config(config).with_default_features().with_physical_optimizer_rules(rules).build())
    }

    /// `n` strings of 20 to 40 letters from a fixed seed, so every run sorts the same ones.
    fn letters(n: usize) -> Vec<String> {
        let mut x: u64 = 0x2545_F491_4F6C_DD1D; // (xorshift: the seed)
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        (0..n)
            .map(|_| {
                let len = 20 + (next() % 21) as usize;
                (0..len).map(|_| char::from(b'a' + (next() % 26) as u8)).collect()
            })
            .collect()
    }

    /// A table of `n` rows (`id`, `k`), `k` a string column of type `kind`, in batches of 1,000 dealt over `partitions`.
    fn table(partitions: usize, n: usize, kind: DataType) -> AnyResult<MemTable> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("k", kind.clone(), false)]));
        let mut parts = vec![vec![]; partitions];
        for (b, strings) in letters(n).chunks(1000).enumerate() {
            let ids = Int64Array::from_iter_values((b * 1000) as i64..(b * 1000 + strings.len()) as i64);
            let k = cast(&StringViewArray::from(strings.to_vec()), &kind)?;
            parts[b % partitions].push(RecordBatch::try_new(schema.clone(), vec![Arc::new(ids) as ArrayRef, k])?);
        }
        Ok(MemTable::try_new(schema, parts)?)
    }

    /// The (string, id) rows of an answer to `SELECT k, id`, in order.
    fn rows(batches: &[RecordBatch]) -> Vec<(String, i64)> {
        batches
            .iter()
            .flat_map(|b| {
                let (k, id) = (b.column(0).as_string_view(), b.column(1).as_primitive::<Int64Type>());
                (0..b.num_rows()).map(|i| (k.value(i).to_string(), id.value(i))).collect::<Vec<_>>()
            })
            .collect()
    }

    /// Whether a batch's string buffers hold no more than its views use, as `compact` judges (twice, plus 8 KB).
    fn lean_batch(b: &RecordBatch) -> bool {
        let k = b.column(0).as_string_view(); // (`SELECT k, id`: k first)
        let held: usize = k.data_buffers().iter().map(|buf| buf.len()).sum();
        held <= 2 * k.total_buffer_bytes_used() + (8 << 10)
    }

    /// The physical plan of `sql`, as indented text.
    async fn planned(ctx: &SessionContext, sql: &str) -> AnyResult<String> {
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        let text = displayable(plan.as_ref()).indent(true).to_string();
        Ok(text)
    }

    #[tokio::test]
    async fn a_sort_of_strings_gets_a_lean_exec_above_it() -> AnyResult<()> {
        let ctx = session(1, true);
        ctx.register_table("t", Arc::new(table(1, 2000, DataType::Utf8View)?))?;
        ctx.register_table("u", Arc::new(table(1, 2000, DataType::Utf8)?))?;
        let sorted = planned(&ctx, "SELECT k FROM t ORDER BY k").await?;
        assert!(sorted.find("LeanExec").is_some_and(|l| sorted.find("SortExec").is_some_and(|s| l < s)), "{sorted}");
        let plain = planned(&ctx, "SELECT k FROM u ORDER BY k").await?;
        assert!(!plain.contains("LeanExec"), "{plain}"); // (strings as Utf8 hold no views)
        let top = planned(&ctx, "SELECT k FROM t ORDER BY k LIMIT 5").await?;
        assert!(!top.contains("LeanExec"), "{top}"); // (a top-N keeps few rows)
        Ok(())
    }

    #[tokio::test]
    async fn a_second_run_wraps_nothing_again() -> AnyResult<()> {
        let ctx = session(4, true);
        ctx.register_table("t", Arc::new(table(4, 20_000, DataType::Utf8View)?))?;
        let plan = ctx.sql("SELECT k FROM t ORDER BY k").await?.create_physical_plan().await?;
        let twice = LeanSorts.optimize(plan, &ConfigOptions::new())?;
        let text = displayable(twice.as_ref()).indent(true).to_string();
        assert_eq!(text.matches("LeanExec").count(), 1, "{text}");
        Ok(())
    }

    /// The lists of texts a grouping by many keys makes name few buffers, however many groups there are: each group's comes in one
    /// of its own, and whatever takes a group's list out of them copies the names of all (4,000 groups took seconds, by the square).
    #[tokio::test]
    async fn a_groupings_lists_of_texts_name_few_buffers() -> AnyResult<()> {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(2), Arc::new(RuntimeEnv::default()));
        ctx.register_table("t", Arc::new(table(2, 3000, DataType::Utf8View)?))?;
        for list in ["array_agg(DISTINCT repeat(k, 3))", "array_agg(repeat(k, 3)) FILTER (WHERE id >= 0)", "array_agg(repeat(k, 3) ORDER BY id)"] {
            let grouped = format!("SELECT id, k, {list} AS l FROM t GROUP BY id, k");
            let named = |b: &RecordBatch| b.column(2).as_list::<i32>().values().as_string_view().data_buffers().len();
            let most = answer(&ctx, &grouped).await?.iter().map(named).max().unwrap();
            assert!(most <= 32, "{list}: {most} buffers for 3,000 groups");
            assert_eq!(number(&ctx, &format!("SELECT count(*) FROM ({grouped}) WHERE array_length(l) = 1 AND l[1] = repeat(k, 3)")).await?, 3000, "{list}");
        }
        Ok(())
    }

    /// Joins that gather each other's rows (the left side's, as written: DataFusion's rule that turns them is left out) name
    /// a string's buffer a few times in each batch, not once a batch for each join below: each but the last hands up its
    /// rows lean, once however often the rule runs. The answer is the same without it.
    #[tokio::test]
    async fn joins_that_gather_joins_name_each_buffer_a_few_times() -> AnyResult<()> {
        let session = |lean: bool| {
            let mut rules = PhysicalOptimizer::new().rules;
            rules.retain(|r| r.name() != "join_selection");
            if lean {
                rules.push(Arc::new(LeanBuilds));
            }
            let config = SessionConfig::new().with_target_partitions(1).with_batch_size(64);
            SessionContext::new_with_state(SessionStateBuilder::new().with_config(config).with_default_features().with_physical_optimizer_rules(rules).build())
        };
        let joins = "SELECT a.k, a.id FROM t a JOIN t b ON b.id = a.id JOIN t c ON c.id = b.id JOIN t d ON d.id = c.id";
        let most = |batches: &[RecordBatch]| batches.iter().map(|b| b.column(0).as_string_view().data_buffers().len()).max().unwrap();
        let mut answers = vec![];
        for lean in [true, false] {
            let ctx = session(lean);
            ctx.register_table("t", Arc::new(table(1, 640, DataType::Utf8View)?))?;
            let batches = answer(&ctx, joins).await?;
            let named = most(&batches); // (each build side is 10 batches of 64 rows, and the table's strings are in two buffers or so;
            assert!(named <= 50, "lean: {lean}, {named} buffers"); // batches put end to end name one they share once, which alone is enough here)
            let mut found = rows(&batches);
            found.sort();
            answers.push(found);
        }
        assert_eq!((answers[0].len(), &answers[0]), (640, &answers[1]));
        let ctx = session(true);
        ctx.register_table("t", Arc::new(table(1, 640, DataType::Utf8View)?))?;
        let plan = ctx.sql(joins).await?.create_physical_plan().await?;
        let twice = LeanBuilds.optimize(plan, &ConfigOptions::new())?;
        let text = displayable(twice.as_ref()).indent(true).to_string();
        assert_eq!((text.matches("HashJoinExec").count(), text.matches("LeanExec").count()), (3, 2), "{text}");
        let grouped = planned(&ctx, "SELECT x.k FROM (SELECT a.k FROM t a JOIN t b ON b.id = a.id GROUP BY a.k) x JOIN t y ON y.k = x.k").await?;
        assert!(!grouped.contains("LeanExec"), "{grouped}"); // (an aggregate's strings are its own)
        let probed = planned(&ctx, "SELECT x.k FROM t y JOIN (SELECT a.k, a.id FROM t a JOIN t b ON b.id = a.id) x ON y.id = x.id").await?;
        assert!(!probed.contains("LeanExec"), "{probed}"); // (nothing gathers the rows a join probes with)
        for (sql, lean) in [
            ("SELECT x.k FROM (SELECT a.k, a.id FROM t a CROSS JOIN t b) x JOIN t y ON y.id = x.id", 1),
            ("SELECT x.k FROM (SELECT a.k, a.id FROM t a JOIN t b ON b.id > a.id) x JOIN t y ON y.id = x.id", 1),
            ("WITH RECURSIVE r AS (SELECT id, k FROM t WHERE id < 5 UNION ALL SELECT t.id, r.k FROM r JOIN t ON t.id = r.id + 1) SELECT count(k) FROM r", 1),
        ] {
            let text = planned(&ctx, sql).await?;
            assert_eq!(text.matches("LeanExec: few string buffers").count(), lean, "{sql}: {text}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_sort_of_strings_answers_the_same_with_or_without_it() -> AnyResult<()> {
        let (lean, plain) = (session(4, true), session(4, false));
        for ctx in [&lean, &plain] {
            ctx.register_table("t", Arc::new(table(4, 20_000, DataType::Utf8View)?))?;
        }
        for (sql, descending) in [("SELECT k, id FROM t ORDER BY k", false), ("SELECT k, id FROM t ORDER BY k DESC, id", true)] {
            let (a, b) = (rows(&answer(&lean, sql).await?), rows(&answer(&plain, sql).await?));
            assert_eq!(a.len(), 20_000, "{sql}");
            assert_eq!(a, b, "{sql}");
            let in_order = a.windows(2).all(|w| if descending { w[0].0 >= w[1].0 } else { w[0].0 <= w[1].0 });
            assert!(in_order, "{sql}: sorted by k");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_sort_on_one_partition_hands_up_its_own_strings() -> AnyResult<()> {
        let sql = "SELECT k, id FROM t ORDER BY k";
        let lean = session(1, true);
        lean.register_table("t", Arc::new(table(1, 20_000, DataType::Utf8View)?))?;
        let batches = answer(&lean, sql).await?;
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 20_000);
        assert!(batches.iter().all(lean_batch), "a batch points into other batches' strings");
        let plain = session(1, false); // (without the rule, the test bites: some batch points into many)
        plain.register_table("t", Arc::new(table(1, 20_000, DataType::Utf8View)?))?;
        assert!(answer(&plain, sql).await?.iter().any(|b| !lean_batch(b)), "the test would not catch the buffers");
        Ok(())
    }

    /// `session` without the window rule: the answers the rule must give back.
    fn session_plain(partitions: usize) -> SessionContext {
        let config = SessionConfig::new().with_target_partitions(partitions).with_batch_size(1024);
        SessionContext::new_with_state(SessionStateBuilder::new().with_config(config).with_default_features().build())
    }

    /// A table of `n` rows in batches of 1,000 dealt over `partitions`: `id`, `k` (`id % 3`), and two string views of
    /// random letters, `s` and `v` (`v` the reverse of `s`), 20 to 40 letters each, so each has buffers of its own.
    fn wide(partitions: usize, n: usize) -> AnyResult<MemTable> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
            Field::new("v", DataType::Utf8View, false),
        ]));
        let s = letters(n);
        let v: Vec<String> = s.iter().rev().cloned().collect();
        let mut parts = vec![vec![]; partitions];
        for (b, (ss, vv)) in s.chunks(1000).zip(v.chunks(1000)).enumerate() {
            let start = (b * 1000) as i64;
            let end = start + ss.len() as i64;
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values(start..end)),
                Arc::new(Int64Array::from_iter_values((start..end).map(|i| i % 3))),
                Arc::new(StringViewArray::from(ss.to_vec())),
                Arc::new(StringViewArray::from(vv.to_vec())),
            ];
            parts[b % partitions].push(RecordBatch::try_new(schema.clone(), columns)?);
        }
        Ok(MemTable::try_new(schema, parts)?)
    }

    /// The (id, number) rows of an answer whose first column is `id` and last a number, in order.
    fn pairs(batches: &[RecordBatch]) -> AnyResult<Vec<(i64, i64)>> {
        let mut out = vec![];
        for b in batches {
            let id = b.column(0).as_primitive::<Int64Type>();
            let n = cast(b.column(b.num_columns() - 1), &DataType::Int64)?;
            let n = n.as_primitive::<Int64Type>();
            out.extend((0..b.num_rows()).map(|i| (id.value(i), n.value(i))));
        }
        Ok(out)
    }

    #[tokio::test]
    async fn a_streaming_window_gets_plain_strings_and_its_views_back() -> AnyResult<()> {
        let ctx = session(1, false);
        ctx.register_table("t", Arc::new(wide(1, 2000)?))?;
        let plan = planned(&ctx, "SELECT id, k, s, rank() OVER (PARTITION BY k ORDER BY s) AS r FROM t").await?;
        let below = plan.find("CAST(s@2 AS Utf8)").expect(&plan);
        let window = plan.find("BoundedWindowAggExec").expect(&plan);
        let back = plan.find("CAST(s@2 AS Utf8View)").expect(&plan);
        assert!(back < window && window < below, "{plan}"); // (the cast back above the window, the plain cast below it)
        assert!(plan.contains("mode=[Sorted]"), "{plan}"); // (no sort added: the key's ordering survives the projection)
        Ok(())
    }

    #[tokio::test]
    async fn a_window_reading_a_view_argument_keeps_its_views() -> AnyResult<()> {
        let ctx = session(1, false);
        ctx.register_table("t", Arc::new(wide(1, 2000)?))?;
        let plan = planned(&ctx, "SELECT id, first_value(s) OVER (PARTITION BY k ORDER BY s) AS f FROM t").await?;
        assert!(!plan.contains("CAST("), "{plan}");
        Ok(())
    }

    #[tokio::test]
    async fn a_view_key_stays_a_view_and_its_window_stays_sorted() -> AnyResult<()> {
        let sql = "SELECT id, v, rank() OVER (PARTITION BY s ORDER BY k) AS r FROM t ORDER BY id";
        let (on, off) = (session(1, false), session_plain(1));
        for ctx in [&on, &off] {
            ctx.register_table("t", Arc::new(wide(1, 4000)?))?;
        }
        let plan = planned(&on, sql).await?;
        assert!(plan.contains("CAST(v@") && !plan.contains("CAST(s@"), "{plan}"); // (`v` is cast, the key `s` is not)
        assert!(plan.contains("mode=[Sorted]"), "{plan}");
        assert_eq!(pairs(&answer(&on, sql).await?)?, pairs(&answer(&off, sql).await?)?);
        Ok(())
    }

    #[tokio::test]
    async fn stacked_windows_keep_the_keys_the_lower_one_orders() -> AnyResult<()> {
        // (the upper window partitions by `s`, which the lower one orders: `s` must stay a view, or the upper one fails.
        // The second's upper window reads whole partitions, so it is a `WindowAggExec`)
        let two = "SELECT id, CAST(r AS BIGINT) + count(*) OVER (PARTITION BY k, s) AS c FROM (SELECT id, k, s, rank() OVER (PARTITION BY k ORDER BY s) AS r FROM t) ORDER BY id";
        let whole = "SELECT id, CAST(r AS BIGINT) + count(*) OVER (PARTITION BY s) AS c FROM (SELECT id, s, rank() OVER (ORDER BY s) AS r FROM t) ORDER BY id";
        for sql in [two, whole] {
            let (on, off) = (session(1, false), session_plain(1));
            for ctx in [&on, &off] {
                ctx.register_table("t", Arc::new(wide(1, 4000)?))?;
            }
            let plan = planned(&on, sql).await?;
            assert!(plan.contains(" BoundedWindowAggExec") && plan.contains(" WindowAggExec"), "{plan}");
            assert_eq!(pairs(&answer(&on, sql).await?)?, pairs(&answer(&off, sql).await?)?, "{sql}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_streaming_window_answers_as_it_did_without_the_rule() -> AnyResult<()> {
        let sql = "SELECT id, rank() OVER (PARTITION BY k ORDER BY s) AS r FROM t ORDER BY id";
        let (on, off) = (session(4, false), session_plain(4));
        for ctx in [&on, &off] {
            ctx.register_table("t", Arc::new(wide(4, 20_000)?))?; // (20 batches of 1,000 rows)
        }
        let (a, b) = (pairs(&answer(&on, sql).await?)?, pairs(&answer(&off, sql).await?)?);
        assert_eq!(a.len(), 20_000);
        assert_eq!(a, b);
        Ok(())
    }

    #[tokio::test]
    async fn a_second_run_wraps_a_window_once() -> AnyResult<()> {
        let ctx = session(1, false);
        ctx.register_table("t", Arc::new(wide(1, 2000)?))?;
        let plan = ctx.sql("SELECT id, rank() OVER (PARTITION BY k ORDER BY s) AS r FROM t").await?.create_physical_plan().await?;
        let twice = Windows.optimize(plan, &ConfigOptions::new())?;
        let text = displayable(twice.as_ref()).indent(true).to_string();
        assert_eq!(text.matches("HeldInExec").count(), 1, "{text}");
        assert_eq!(text.matches("HeldOutExec").count(), 1, "{text}");
        assert_eq!(text.matches("CAST(s@2 AS Utf8)").count(), 1, "{text}");
        Ok(())
    }

    /// A session of `partitions` with DataFusion's physical rules, and `HeldOnce` before `EnsureRequirements` when `once`.
    fn aggregating(partitions: usize, once: bool) -> SessionContext {
        let mut rules = PhysicalOptimizer::new().rules;
        if once {
            let at = rules.iter().position(|r| r.name() == "EnsureRequirements").expect("DataFusion's EnsureRequirements");
            rules.insert(at, Arc::new(HeldOnce));
        }
        let config = SessionConfig::new().with_target_partitions(partitions).with_batch_size(1024);
        SessionContext::new_with_state(SessionStateBuilder::new().with_config(config).with_default_features().with_physical_optimizer_rules(rules).build())
    }

    /// 40,000 rows over four partitions: a group `g` of 3 (and NULL), an integer, a decimal, a float with NULLs, a string.
    fn measured() -> AnyResult<MemTable> {
        use datafusion::arrow::array::{Decimal128Array, Float64Array, StringArray};
        let schema = Arc::new(Schema::new(vec![
            Field::new("g", DataType::Int64, true),
            Field::new("i", DataType::Int64, false),
            Field::new("d", DataType::Decimal128(15, 2), false),
            Field::new("f", DataType::Float64, true),
            Field::new("s", DataType::Utf8, false),
        ]));
        let mut parts = vec![vec![]; 4];
        for b in 0..40 {
            let ids: Vec<i64> = (b * 1000..b * 1000 + 1000).map(|n| (n * 7919) % 40_009).collect();
            let g = ids.iter().map(|n| (n % 7 != 6).then_some(n % 3));
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter(g)),
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(Decimal128Array::from_iter_values(ids.iter().map(|n| (*n as i128) * 37 % 1_000_003)).with_precision_and_scale(15, 2)?),
                Arc::new(Float64Array::from_iter(ids.iter().map(|n| (n % 5 != 0).then_some(*n as f64 / 8.0)))),
                Arc::new(StringArray::from_iter_values(ids.iter().map(|n| format!("s{}", n % 50)))),
            ];
            parts[(b % 4) as usize].push(RecordBatch::try_new(schema.clone(), columns)?);
        }
        Ok(MemTable::try_new(schema, parts)?)
    }

    /// An answer as text, row by row, in the order it came.
    async fn shown(ctx: &SessionContext, sql: &str) -> AnyResult<Vec<String>> {
        let batches = answer(ctx, sql).await?;
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches)?.to_string();
        Ok(text.lines().map(str::to_string).collect())
    }

    #[tokio::test]
    async fn an_aggregate_that_keeps_every_value_is_planned_in_one_step() -> AnyResult<()> {
        let ctx = aggregating(4, true);
        ctx.register_table("m", Arc::new(measured()?))?;
        let grouped = planned(&ctx, "SELECT g, median(i) AS m FROM m GROUP BY g").await?;
        assert!(grouped.contains("mode=SinglePartitioned") && !grouped.contains("mode=Partial"), "{grouped}");
        assert!(grouped.contains("RepartitionExec: partitioning=Hash([g@0], 4)"), "each group's rows go to one partition: {grouped}");
        // (a DECIMAL(15, 2)'s median holds 64-bit values, and its answer is cast back above the aggregate)
        let priced = ctx.sql("SELECT g, median(d) AS m FROM m GROUP BY g").await?.create_physical_plan().await?;
        let mut held = vec![];
        priced.apply(|n| {
            if let Some(a) = n.downcast_ref::<datafusion::physical_plan::aggregates::AggregateExec>() {
                held.extend(a.schema().fields().iter().skip(1).map(|f| f.data_type().clone()));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(held, [DataType::Decimal64(15, 2)], "{}", displayable(priced.as_ref()).indent(true));
        assert_eq!(priced.schema().field(1).data_type(), &DataType::Decimal128(15, 2));
        let whole = planned(&ctx, "SELECT median(i) AS m, sum(i) AS s FROM m").await?;
        assert!(whole.contains("mode=Single,") || whole.contains("mode=Single "), "{whole}");
        assert!(!whole.contains("mode=Partial"), "{whole}");
        for (sql, why) in [
            ("SELECT g, sum(i) AS s FROM m GROUP BY g", "a sum's partial step saves its work"),
            ("SELECT g, median(DISTINCT i) AS m FROM m GROUP BY g", "a DISTINCT keeps each value once"),
            ("SELECT g, i % 2 AS r, median(i) AS m FROM m GROUP BY ROLLUP (g, i % 2)", "a grouping set's partial step makes its groups"),
            ("SELECT g, array_agg(i) AS a FROM m GROUP BY g", "array_agg is left as it is"),
        ] {
            let plan = planned(&ctx, sql).await?;
            assert!(plan.contains("mode=Partial"), "{why}: {plan}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn an_aggregate_in_one_step_answers_as_in_two() -> AnyResult<()> {
        let (once, twice) = (aggregating(4, true), aggregating(4, false));
        for ctx in [&once, &twice] {
            ctx.register_table("m", Arc::new(measured()?))?;
        }
        for sql in [
            "SELECT g, median(i) AS mi, median(d) AS md, median(f) AS mf, count(*) AS n FROM m GROUP BY g ORDER BY g",
            "SELECT median(i) AS mi, median(d) AS md, median(f) AS mf, sum(d) AS s, count(f) AS n FROM m",
            "SELECT g, i % 4 AS r, median(i) AS m, avg(f) AS a FROM m GROUP BY g, i % 4 ORDER BY g, r",
            "SELECT g, median(i) FILTER (WHERE i % 2 = 0) AS even, median(i) AS every FROM m GROUP BY g ORDER BY g",
            "SELECT g FROM m GROUP BY g HAVING median(i) > 20000 ORDER BY g",
            "SELECT g, percentile_cont(0.9) WITHIN GROUP (ORDER BY f) AS p FROM m GROUP BY g ORDER BY g",
            "SELECT g, array_agg(i ORDER BY i DESC) AS top FROM m WHERE i < 400 GROUP BY g ORDER BY g",
            "SELECT g, string_agg(s, ',' ORDER BY s, i) AS all_s FROM m WHERE i < 300 GROUP BY g ORDER BY g",
            "SELECT array_length(array_agg(s), 1) AS n FROM m",
            "SELECT g, median(i) AS m FROM m WHERE i < 0 GROUP BY g",
            "SELECT median(i) AS m FROM m WHERE i < 0",
            "SELECT k, median(i) AS m FROM (SELECT g % 2 AS k, i FROM m) GROUP BY k ORDER BY k LIMIT 1",
        ] {
            assert_eq!(shown(&once, sql).await?, shown(&twice, sql).await?, "{sql}");
        }
        Ok(())
    }

    /// A session over a `FairSpillPool` of `pool` bytes on four partitions, its medians in one step (`HeldOnce`), and their
    /// values held as memory that can't spill when `held` (`HeldValues`).
    fn fair_session(pool: usize, held: bool) -> AnyResult<SessionContext> {
        use datafusion::execution::memory_pool::FairSpillPool;
        let rt = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(pool))).build_arc()?;
        let mut rules = PhysicalOptimizer::new().rules;
        let at = rules.iter().position(|r| r.name() == "EnsureRequirements").expect("DataFusion's EnsureRequirements");
        rules.insert(at, Arc::new(HeldOnce));
        if held {
            rules.push(Arc::new(HeldValues));
        }
        let mut config = SessionConfig::new().with_target_partitions(4);
        config.options_mut().execution.sort_spill_reservation_bytes = 1 << 20; // (the sort's merge reserves 10 MB by default)
        Ok(SessionContext::new_with_state(SessionStateBuilder::new().with_config(config).with_runtime_env(rt).with_default_features().with_physical_optimizer_rules(rules).build()))
    }

    #[tokio::test]
    async fn a_median_over_few_big_groups_takes_what_the_pool_has_free() -> AnyResult<()> {
        // 3 groups of 200,000 values: 2 MB each held, 6 MB in all, in a 12 MB pool. As memory that may spill each of the
        // aggregates, exchanges and sorts here had an even share of it, less than a group's 2 MB.
        let sql = "SELECT g, median(v) AS m, count(*) AS n FROM (SELECT value % 3 AS g, value AS v FROM generate_series(1, 600000)) GROUP BY g ORDER BY g";
        let roomy = shown(&fair_session(512 << 20, false)?, sql).await?;
        let held = fair_session(12 << 20, true)?;
        let plan = planned(&held, sql).await?;
        let at = |s: &str| plan.find(s).unwrap_or_else(|| panic!("no {s}: {plan}"));
        assert!(at("HeldValuesExec") < at("AggregateExec: mode=SinglePartitioned") && at("AggregateExec: mode=SinglePartitioned") < at("HeldValuesInExec") && at("HeldValuesInExec") < at("RepartitionExec: partitioning=Hash"), "{plan}");
        assert_eq!(shown(&held, sql).await?, roomy);
        assert!(refusal(&fair_session(12 << 20, false)?, sql).await.is_some(), "an even share for its values is too little");
        assert!(!planned(&held, "SELECT g, sum(v) AS s FROM (SELECT value % 3 AS g, value AS v FROM generate_series(1, 9)) GROUP BY g").await?.contains("HeldValues"), "a sum's values may spill");
        Ok(())
    }

    #[test]
    fn held_once_is_before_the_exchanges() {
        let names: Vec<String> = crate::optimize::physical_rules().iter().map(|r| r.name().to_string()).collect();
        let (held, exchanges) = (names.iter().position(|n| n == "held_once"), names.iter().position(|n| n == "EnsureRequirements"));
        assert!(held.is_some() && exchanges.is_some() && held < exchanges, "{names:?}");
    }
}
