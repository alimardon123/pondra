//! A hash join's keys cut the rows that an aggregate on its probe side groups. TPC-H q20 grouped 909,000 lineitems into
//! 543,000 groups (117 ms of its 150 ms of aggregating) for a semi join that kept the 5,830 whose keys its 8,510 rows
//! have. The join's dynamic filter (DataFusion's: its build side's key ranges and hash table) can pass down through the
//! aggregate, since a filter on grouping columns only drops whole groups. But below it, nothing took the filter: a scan
//! of hot columns skips batches by their ranges and takes no row filter (`hot::HotSource`), so the join never built it.
//! `KeysExec`, put between such an aggregate and its input, takes the dynamic filters that come down to it and that
//! nothing below filters rows by, and filters its input's rows by them; they still go on down, for a Parquet scan to
//! skip row groups by. In-process at SF1, q20 then groups 97,000 rows' groups instead of 543,000: 71 ms became 37 ms
//! (DuckDB 2.0: 31 ms), and no other TPC-H plan changes; TPC-DS q59 128 ms became 90 ms
//! (`logs/round36/keys-below-2026-11-02.txt`).
//!
//! A filter on a join's probe side works out its conditions on every row, and then the join drops most of them. TPC-H
//! q19's lineitem filter (a string compared, three ranges ORed, two strings ORed: nine conditions) ran on all 6 million
//! rows, 171 ms of CPU for a query of 56 ms on 4 cores, to pass 128,000 rows of which the join kept 121. A `KeysExec`
//! under such a filter checks the join's keys first: 45 ms for the 6 million rows (a range and a hash lookup, 7.5 ns a
//! row), and the filter then works on the 14,300 it keeps. q19 took 31 ms (DuckDB 2.0, its own tables: 37 ms on this machine).
//! A condition costs 2 to 4.5 ns a row there, a key's check 7.5: under a filter of `COSTLY` (five) conditions or more,
//! checking keys first costs less while they keep under about half the rows, and past `KEPT` a `KeysExec` stops. The
//! conditions are counted as the filter will run them, its ORs of one column's ranges as one range (`or_ranges`): TPC-DS
//! q13's store_sales filter is twelve as written and four as it runs, and four joins' keys checked under it first made
//! q13 1.29x slower. In a node at SF1, B/A: TPC-H q19 0.39, TPC-DS q13 0.84 (its customer_demographics filter), q48 0.79,
//! q85 0.85; no other plan of TPC-H's 22 or TPC-DS's 99 changes, and every answer is the same
//! (`logs/round36/keys-under-filters-2026-12-01.txt`).
//!
//! The filter is DataFusion's, so it keeps what the join would: no row whose keys could match is dropped. Until the
//! join's build side is in, the filter is `true`. An aggregate that `optimize::EarlyProbes` starts while the build runs
//! met it only once the build was done, and every row before passed unchecked: in TPC-H q20 at SF10 (4 cores), 5.6 to
//! 7.3 million of the 9.1 million lineitems it cuts to about 98,000, so the aggregate above grouped 4 to 4.8 million
//! keys, 650 to 790 ms of CPU. Reading that side only once the build is in loses the time the two overlap (TPC-DS q31,
//! q38, q58 and q75 1.34 to 1.38x slower at SF1). So a `KeysExec` holds the rows that come before the keys of the joins
//! it filters by that build in parts, up to `HOLD` bytes a partition counted against the query's memory, and checks
//! them once the keys are in (its input all in, it waits); past that, they go on as they come. A join builds in parts
//! from a million rows on (`optimize::SharedBuilds`), long enough that most of its other side comes before its keys. A
//! collected build is in sooner, and holding the rows before it only put their work after it: TPC-DS q01, q02 and q38
//! ran 6 to 12% slower at SF1, where every such join collects. (`KeysUnused` names the joins; a TopK's filter, done
//! only once its input is, is never waited for.) In a node at SF10, TPC-H q20 took 0.71x and TPC-DS q39 0.71x, the only
//! TPC-H plan that holds and one of the three TPC-DS ones (q38 and q75 as before); at SF1 none holds
//! (`logs/round36/keys-held-2026-12-01.txt`). A filter that keeps most rows costs its checks and saves nothing, the
//! more so where an aggregate groups few keys or a join below already dropped the rows. So each filter, once it has
//! checked `TRIAL` rows, stops checking if it kept more than `KEPT` of them; the others go on. The keys of a build in
//! parts are one table of bits, asked once a row (ADR-192: TPC-DS q38 at SF5, whose rows are held so, 0.77x).
//!
//! `KeysBelow` puts one under each grouping aggregate reached from a hash join's probe side through operators that pass
//! rows as they are (projections, exchanges, filters), or where there is none, under the first such filter of `COSTLY`
//! conditions or more, and runs just before DataFusion's `FilterPushdown(Post)`.
//! `KeysUnused`, just after it, takes away each `KeysExec` that no filter came down to, so other plans are as before.
//! Neither runs on a spread query's slices as they are planned (as `EarlyProbes`): `KeysExec` is no operator their
//! analysis knows, and a join's filter would reach a scan of an earlier step, whose rows it never sees. A step of a
//! shuffled query runs them on its own plan (`KeysBelow::in_step`), whose exchanges are leaves by then
//! (`spmd::received`): a join's keys there cut only rows its own step reads. A step runs all its partitions at once
//! (`spmd::drain`, `scatter`), so a `KeysExec` holding rows till one of its joins is built waits on no partition that
//! nothing runs.
//!
//! A plan reset to run again (`reset_plan_states`: `fresh` keeps a streaming task's plan over a run's new rows, and
//! runs it over the next run's) has joins that make no filter again, DataFusion's. A `KeysExec` kept the filters it
//! had, holding the last run's keys, so a task joining on an aggregate's keys dropped every group whose key the first
//! run's build side hadn't held, from the second run on. A reset `KeysExec` takes none: its rows pass as they are.
//!
//! DataFusion's filter keeps a probe row whose key is NULL, under NULL-equals-NULL (INTERSECT, EXCEPT, IS NOT DISTINCT
//! FROM), only when its build side's keys hold a NULL, and it asks each key array's `null_count`, which is 0 for an
//! array of type Null: its nulls aren't stored. So a key that was a bare NULL on both sides dropped every probe row
//! once the build was in, and `SELECT NULL AS e, k … INTERSECT SELECT NULL AS e, k …` gave its rows or none, by which
//! side ended first (found by `tools/random_sql.py`). `TypedNulls`, before the joins' sides are picked, gives such a
//! key a type, BOOLEAN, on both sides: its nulls are then stored, and the join matches as it did.

use crate::first_rows::FirstRowsExec;
use crate::in_turn::{Kept, Term};
use crate::unread::{Rows, Unread};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::{DataFusionError, NullEquality, Result, ScalarValue, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr::expressions::{cast, BinaryExpr, DynamicFilterPhysicalExpr, Literal, NotExpr};
use datafusion::physical_expr::DynamicFilterTracking;
use datafusion::physical_expr_common::physical_expr::{snapshot_generation, snapshot_physical_expr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{replace_children_if_necessary, CardinalityEffect};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{ChildFilterDescription, ChildFilterPushdownResult, ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation, PushedDown};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::{BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, RecordOutput};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::logical_expr::Operator;
use datafusion::physical_plan::{ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties, StatisticsArgs};
use futures::{FutureExt, Stream, StreamExt};
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{ready, Context, Poll};

/// Rows each of a `KeysExec`'s filters checks before it is judged (`KEPT`).
const TRIAL: u64 = 1 << 15;

/// The share of the rows checked that, kept, makes a filter not worth its checks.
const KEPT: f64 = 0.5;

/// The conditions a filter checks a row by from which a `KeysExec` under it costs less than it saves (the module's doc).
const COSTLY: usize = 5;

/// The bytes of rows a `KeysExec` partition holds while the joins it filters by build (the module's doc).
const HOLD: usize = 64 << 20;

/// The batches a holding `KeysExec` takes in one go before it lets the other tasks on its thread run.
const TURN: usize = 64;

/// Filters its input's rows by the dynamic filters that come down to it (the module's doc).
#[derive(Debug)]
pub struct KeysExec {
    input: Arc<dyn ExecutionPlan>,
    filters: Vec<Arc<dyn PhysicalExpr>>,
    joins: Vec<Arc<dyn PhysicalExpr>>, // (the hash joins' dynamic filters in `filters`: rows are held till they're built)
    seen: Arc<[Tally]>, // (one a filter)
    metrics: ExecutionPlanMetricsSet,
}

/// The rows a filter of a `KeysExec` checked and kept, over its partitions, and whether it stopped checking.
#[derive(Debug, Default)]
struct Tally {
    checked: AtomicU64,
    kept: AtomicU64,
    off: AtomicBool,
}

impl KeysExec {
    fn new(input: Arc<dyn ExecutionPlan>, filters: Vec<Arc<dyn PhysicalExpr>>) -> KeysExec {
        let seen = filters.iter().map(|_| Tally::default()).collect();
        KeysExec { input, filters, joins: vec![], seen, metrics: ExecutionPlanMetricsSet::new() }
    }
}

impl DisplayAs for KeysExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let filters: Vec<String> = self.filters.iter().map(|e| e.to_string()).collect();
        write!(f, "KeysExec: {}", filters.join(" AND "))?;
        match self.joins.len() {
            0 => Ok(()),
            n => write!(f, ", rows held till {n} join(s) built"),
        }
    }
}

impl ExecutionPlan for KeysExec {
    fn name(&self) -> &str {
        "KeysExec"
    }

    // (the input's partitions and order: rows are only dropped)
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    // (shown, so the join that makes a filter here builds it: DataFusion looks for it in the plan below the join)
    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        for e in &self.filters {
            if f(e)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let [input]: [Arc<dyn ExecutionPlan>; 1] = children.try_into().map_err(|c: Vec<_>| DataFusionError::Internal(format!("KeysExec has one input, not {}", c.len())))?;
        Ok(Arc::new(KeysExec { joins: self.joins.clone(), ..KeysExec::new(input, self.filters.clone()) }))
    }

    // (with none: the filters here would keep the last run's keys, the module's doc)
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(KeysExec::new(self.input.clone(), vec![])))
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

    // (the planner sized the plan before the filters came: what it was sized as stands)
    fn statistics_from_inputs(&self, input_stats: &[Arc<Statistics>], _: &StatisticsArgs) -> Result<Arc<Statistics>> {
        Ok(input_stats[0].clone())
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::LowerEqual
    }

    // (they go on down too: a Parquet scan below skips row groups by them, or filters its rows by them itself)
    fn gather_filters_for_pushdown(&self, _: FilterPushdownPhase, parent_filters: Vec<Arc<dyn PhysicalExpr>>, _: &ConfigOptions) -> Result<FilterDescription> {
        Ok(FilterDescription::new().with_child(ChildFilterDescription::from_child(&parent_filters, &self.input)?))
    }

    // (takes the dynamic ones that nothing below filters rows by; any other stays with the operator above, which
    // already evaluates it)
    fn handle_child_pushdown_result(&self, phase: FilterPushdownPhase, child: ChildPushdownResult, _: &ConfigOptions) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if phase != FilterPushdownPhase::Post {
            return Ok(FilterPushdownPropagation::if_all(child));
        }
        let mine = |f: &&ChildFilterPushdownResult| matches!(f.all(), PushedDown::No) && DynamicFilterTracking::classify(&f.filter).contains_dynamic_filter();
        let taken: Vec<PushedDown> = child.parent_filters.iter().map(|f| if mine(&f) { PushedDown::Yes } else { f.all() }).collect();
        let new: Vec<Arc<dyn PhysicalExpr>> = child.parent_filters.iter().filter(mine).map(|f| f.filter.clone()).collect();
        if new.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(taken));
        }
        let filters = self.filters.iter().cloned().chain(new).collect();
        let node: Arc<dyn ExecutionPlan> = Arc::new(KeysExec::new(self.input.clone(), filters));
        Ok(FilterPushdownPropagation::with_parent_pushdown_result(taken).with_updated_node(node))
    }

    fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let input = crate::unread::stream(&self.input, p, ctx.clone())?;
        let schema = self.input.schema();
        let memory = MemoryConsumer::new(format!("KeysExec[{p}]")).register(ctx.memory_pool());
        let held = MetricBuilder::new(&self.metrics).counter("held_rows", p);
        let keyed = Keyed::new(input, schema.clone(), self.filters.clone(), self.joins.clone(), self.seen.clone(), memory, HOLD, BaselineMetrics::new(&self.metrics, p), held);
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, keyed)))
    }

    // (EXPLAIN ANALYZE: the rows kept)
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// A `KeysExec` partition's rows: held while the joins it filters by build, up to `most` bytes, then checked (the
/// module's doc).
struct Keyed {
    input: Rows,
    schema: SchemaRef,
    filters: Vec<Arc<dyn PhysicalExpr>>,
    joins: Vec<Arc<dyn PhysicalExpr>>,
    seen: Arc<[Tally]>,
    now: Vec<Option<Now>>, // (one a filter)
    built: Option<Pin<Box<dyn Future<Output = ()> + Send>>>, // (while some join builds and rows are held: done when all are)
    held: VecDeque<(Unread, usize)>, // (and the bytes of it counted in `memory`)
    /// Subscribed from the first: a filter marked done while no one is subscribed is missed by whoever subscribes after,
    /// and `wait_complete` subscribes once it has looked (DataFusion's).
    _watch: Vec<DynamicFilterTracking>,
    memory: MemoryReservation,
    most: usize,
    ended: bool,
    metrics: BaselineMetrics,
    held_rows: Count,
}

impl Keyed {
    #[allow(clippy::too_many_arguments)]
    fn new(input: Rows, schema: SchemaRef, filters: Vec<Arc<dyn PhysicalExpr>>, joins: Vec<Arc<dyn PhysicalExpr>>, seen: Arc<[Tally]>,
           memory: MemoryReservation, most: usize, metrics: BaselineMetrics, held_rows: Count) -> Keyed {
        let _watch = joins.iter().map(DynamicFilterTracking::classify).collect();
        let waits = joins.clone();
        let built: Option<Pin<Box<dyn Future<Output = ()> + Send>>> = match joins.is_empty() {
            true => None,
            false => Some(Box::pin(async move {
                for w in &waits {
                    if let Some(d) = w.downcast_ref::<DynamicFilterPhysicalExpr>() {
                        d.wait_complete().await;
                    }
                }
            })),
        };
        let now = filters.iter().map(|_| None).collect();
        Keyed { input, schema, filters, joins, seen, now, built, held: VecDeque::new(), _watch, memory, most, ended: false, metrics, held_rows }
    }

    /// Whether every join it waits for is built.
    fn all_built(&self) -> bool {
        self.joins.iter().all(|w| w.downcast_ref::<DynamicFilterPhysicalExpr>().is_none_or(|d| d.wait_complete().now_or_never().is_some()))
    }
}

impl Stream for Keyed {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<RecordBatch>>> {
        let this = &mut *self;
        let mut took = 0;
        while let Some(built) = this.built.as_mut() {
            if built.as_mut().poll(cx).is_ready() || this.all_built() {
                this.built = None;
                break;
            }
            if this.ended {
                return Poll::Pending; // (its input all in, it waits for the keys: `built` wakes it)
            }
            if took == TURN {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            match ready!(this.input.poll_next_unpin(cx)) {
                Some(Ok(b)) => {
                    took += 1;
                    this.held_rows.add(b.rows);
                    let bytes = b.bytes();
                    let room = this.memory.size() + bytes <= this.most && this.memory.try_grow(bytes).is_ok();
                    this.held.push_back((b, if room { bytes } else { 0 }));
                    if !room {
                        this.built = None; // (as much as it may hold: these go on, and the rest as they come)
                    }
                }
                Some(Err(e)) => return Poll::Ready(Some(Err(e))),
                None => this.ended = true,
            }
        }
        loop {
            let b = match this.held.pop_front() {
                Some((b, bytes)) => {
                    this.memory.shrink(bytes);
                    b
                }
                None if this.ended => return Poll::Ready(None),
                None => match ready!(this.input.poll_next_unpin(cx)) {
                    Some(Ok(b)) => b,
                    Some(Err(e)) => return Poll::Ready(Some(Err(e))),
                    None => return Poll::Ready(None),
                },
            };
            let kept = {
                let _time = this.metrics.elapsed_compute().timer();
                keep(b, &this.schema, &this.filters, &this.seen, &mut this.now).and_then(|b| b.whole(&this.schema))
            };
            match kept {
                Ok(b) if b.num_rows() == 0 => continue,
                Ok(b) => return Poll::Ready(Some(Ok(b.record_output(&this.metrics)))),
                Err(e) => return Poll::Ready(Some(Err(e))),
            }
        }
    }
}

/// A filter as it stood at one of its generations.
struct Now {
    generation: u64,
    keys: Option<(Term, SchemaRef)>, // (and the columns it reads; None: it keeps every row, its build not in yet)
}

impl Now {
    /// `f` as it stands: `was`, until it changes.
    fn of<'a>(f: &Arc<dyn PhysicalExpr>, schema: &SchemaRef, was: &'a mut Option<Now>) -> Result<Option<&'a (Term, SchemaRef)>> {
        let generation = snapshot_generation(f);
        if was.as_ref().is_none_or(|n| n.generation != generation) {
            let now = snapshot_physical_expr(f.clone())?;
            let every = now.downcast_ref::<Literal>().is_some_and(|l| l.value() == &ScalarValue::Boolean(Some(true)));
            let keys = match every {
                true => None,
                false => {
                    let t = Term::new(now)?;
                    let reads = Arc::new(schema.project(&t.reads)?);
                    Some((t, reads))
                }
            };
            *was = Some(Now { generation, keys });
        }
        Ok(was.as_ref().and_then(|n| n.keys.as_ref()))
    }
}

/// `batch`'s rows that `filters` keep as they stand now (a filter whose build isn't in yet is `true`), each filter
/// with its tally in `seen`, and as it stood at the last batch in `now`. A filter reads its keys' columns alone (`unread`).
fn keep(mut batch: Unread, schema: &SchemaRef, filters: &[Arc<dyn PhysicalExpr>], seen: &[Tally], now: &mut [Option<Now>]) -> Result<Unread> {
    for ((f, seen), now) in filters.iter().zip(seen).zip(now) {
        if batch.rows == 0 {
            break;
        }
        if seen.off.load(Ordering::Relaxed) {
            continue;
        }
        let Some((keys, reads)) = Now::of(f, schema, now)? else { continue };
        let before = batch.rows as u64;
        let mask = batch.trues(keys, reads, None)?;
        batch = batch.kept(Kept::Some(mask), None)?;
        let checked = seen.checked.fetch_add(before, Ordering::Relaxed) + before;
        let kept = seen.kept.fetch_add(batch.rows as u64, Ordering::Relaxed) + batch.rows as u64;
        if checked >= TRIAL && kept as f64 > KEPT * checked as f64 {
            seen.off.store(true, Ordering::Relaxed); // (keeps most rows: not worth checking)
        }
    }
    Ok(batch)
}

/// Puts a `KeysExec` under each grouping aggregate on a hash join's probe side (the module's doc).
#[derive(Debug, Default)]
pub struct KeysBelow {
    step: bool,
}

impl KeysBelow {
    /// For one step of a shuffled query, its plan its own (the module's doc): it runs though the plan is spread.
    pub fn in_step() -> Self {
        KeysBelow { step: true }
    }
}

impl PhysicalOptimizerRule for KeysBelow {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.enable_join_dynamic_filter_pushdown || !self.step && crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        crate::optimize::execs_up(plan, &mut |p| {
            let Some(j) = p.downcast_ref::<HashJoinExec>() else { return Ok(Transformed::no(p)) };
            let (build, probe) = (j.left().clone(), j.right().clone()); // (DataFusion's probe side is the right)
            let probe = match under_aggregate(&probe)? {
                Some(probe) => Some(probe),
                None => under_filter(&probe)?,
            };
            match probe {
                Some(probe) => Ok(Transformed::yes(replace_children_if_necessary(p, vec![build, probe])?)),
                None => Ok(Transformed::no(p)),
            }
        })
        .data()
    }

    fn name(&self) -> &str {
        "keys_below"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Whether `plan` passes its input's rows as they are, for the search down a join's probe side: a member's share of a
/// table too (`spmd::ShareExec`), which a spread step's scans sit under (`KeysBelow::in_step`).
fn passes(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<ProjectionExec>() || plan.is::<BufferExec>() || plan.is::<CoalescePartitionsExec>() || plan.is::<RepartitionExec>() || plan.is::<FilterExec>()
        || plan.is::<crate::spmd::ShareExec>() || plan.is::<crate::held::LeanExec>()
}

/// A `KeysExec` over an aggregate's rows, and one below that under the next aggregate they come from: the keys that are both's
/// groups go down to the lowest, before any row is grouped (a pivot's two groupings, TPC-DS q59: `pivoted`), and the rest stay.
fn keys_over(rows: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let rows = under_aggregate(rows)?.unwrap_or_else(|| rows.clone());
    Ok(Arc::new(KeysExec::new(rows, vec![])))
}

/// `plan` with a `KeysExec` under the first grouping aggregate reached through operators that pass rows as they
/// are; None when there is none.
fn under_aggregate(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(a) = plan.downcast_ref::<AggregateExec>() {
        if a.group_expr().expr().is_empty() || a.input().is::<KeysExec>() {
            return Ok(None);
        }
        match a.mode() {
            AggregateMode::Final | AggregateMode::FinalPartitioned => return under_partial(plan, a.input()),
            AggregateMode::Single | AggregateMode::SinglePartitioned => {}
            _ => return Ok(None),
        }
        return Ok(Some(replace_children_if_necessary(plan.clone(), vec![keys_over(a.input())?])?));
    }
    if let Some(first) = plan.downcast_ref::<FirstRowsExec>().filter(|f| f.whole()) {
        return under_partial(plan, first.children()[0]);
    }
    if !passes(plan) {
        return Ok(None);
    }
    let [child] = plan.children()[..] else { return Ok(None) };
    Ok(match under_aggregate(child)? {
        Some(child) => Some(replace_children_if_necessary(plan.clone(), vec![child])?),
        None => None,
    })
}

/// `plan` with a `KeysExec` under the first filter of `COSTLY` conditions or more, counted as it will run (its ORs of one
/// column's ranges as one range), reached through operators that pass rows as they are; None when there is none.
fn under_filter(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(f) = plan.downcast_ref::<FilterExec>() {
        let runs = crate::or_ranges::merged(f.predicate().clone(), &f.input().schema())?.data; // (as it will run: `or_ranges::RangesOnce` comes after)
        if conditions(&runs) >= COSTLY && !f.input().is::<KeysExec>() {
            let keys: Arc<dyn ExecutionPlan> = Arc::new(KeysExec::new(f.input().clone(), vec![]));
            return Ok(Some(replace_children_if_necessary(plan.clone(), vec![keys])?));
        }
    }
    if !passes(plan) {
        return Ok(None);
    }
    let [child] = plan.children()[..] else { return Ok(None) };
    Ok(match under_filter(child)? {
        Some(child) => Some(replace_children_if_necessary(plan.clone(), vec![child])?),
        None => None,
    })
}

/// The conditions `e` checks a row by: its comparisons, IN lists and other tests, under its ANDs, ORs and NOTs.
fn conditions(e: &Arc<dyn PhysicalExpr>) -> usize {
    let e = crate::undecided::tried(e);
    if let Some(b) = e.downcast_ref::<BinaryExpr>() {
        if matches!(b.op(), Operator::And | Operator::Or) {
            return conditions(b.left()) + conditions(b.right());
        }
    }
    match e.downcast_ref::<NotExpr>() {
        Some(n) => conditions(n.arg()),
        None => 1,
    }
}

/// A final aggregate `plan` (or the last step of a group's first row) with a `KeysExec` under its partial step, which `input`
/// reaches through exchanges.
fn under_partial(plan: &Arc<dyn ExecutionPlan>, input: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let partial = input.downcast_ref::<AggregateExec>().map(|a| a.mode() == &AggregateMode::Partial).or_else(|| input.downcast_ref::<FirstRowsExec>().map(|f| !f.whole()));
    let below = if let Some(partial) = partial {
        let rows = input.children()[0];
        if !partial || rows.is::<KeysExec>() {
            return Ok(None);
        }
        replace_children_if_necessary(input.clone(), vec![keys_over(rows)?])?
    } else if input.is::<RepartitionExec>() || input.is::<CoalescePartitionsExec>() {
        let [child] = input.children()[..] else { return Ok(None) };
        match under_partial(input, child)? {
            Some(child) => child,
            None => return Ok(None),
        }
    } else {
        return Ok(None);
    };
    Ok(Some(replace_children_if_necessary(plan.clone(), vec![below])?))
}

/// Takes away each `KeysExec` that no filter came down to (the module's doc).
#[derive(Debug)]
pub struct KeysUnused;

/// It changes a `KeysExec` and nothing else.
impl crate::optimize::PhysicalLooks for KeysUnused {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| p.downcast_ref::<KeysExec>().is_some())
    }
}

impl PhysicalOptimizerRule for KeysUnused {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        // (the filters of the joins that build in parts, which are done once their builds are: a TopK's isn't; the module's doc)
        let mut joins = HashSet::new();
        crate::optimize::execs_seen(&plan, &mut |p| {
            if p.downcast_ref::<HashJoinExec>().is_some_and(|j| *j.partition_mode() == PartitionMode::Partitioned) {
                joins.extend(p.dynamic_expressions_produced().iter().filter_map(|e| e.expression_id()));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        crate::optimize::execs_up(plan, &mut |p| match p.downcast_ref::<KeysExec>() {
            Some(k) if k.filters.is_empty() => Ok(Transformed::yes(k.input.clone())),
            Some(k) => {
                let mut waits = vec![];
                for f in &k.filters {
                    crate::optimize::values_seen(f, &mut |e| {
                        if e.is::<DynamicFilterPhysicalExpr>() && e.expression_id().is_some_and(|i| joins.contains(&i)) {
                            waits.push(e.clone());
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })?;
                }
                Ok(Transformed::yes(Arc::new(KeysExec { joins: waits, ..KeysExec::new(k.input.clone(), k.filters.clone()) }) as Arc<dyn ExecutionPlan>))
            }
            None => Ok(Transformed::no(p)),
        })
        .data()
    }

    fn name(&self) -> &str {
        "keys_unused"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Gives a hash join's bare-NULL keys a type where NULL matches NULL (the module's doc).
#[derive(Debug)]
pub struct TypedNulls;

/// It changes a join whose NULLs meet and nothing else.
impl crate::optimize::PhysicalLooks for TypedNulls {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| p.downcast_ref::<HashJoinExec>().is_some_and(|j| j.null_equality() == NullEquality::NullEqualsNull))
    }
}

impl PhysicalOptimizerRule for TypedNulls {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::optimize::execs_up(plan, &mut |p| {
            let Some(j) = p.downcast_ref::<HashJoinExec>().filter(|j| j.null_equality() == NullEquality::NullEqualsNull) else { return Ok(Transformed::no(p)) };
            let (l, r) = (j.left().schema(), j.right().schema());
            let null = |e: &Arc<dyn PhysicalExpr>, s: &Schema| e.data_type(s).is_ok_and(|t| t == DataType::Null);
            let bare = |(a, b): &(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)| null(a, &l) && null(b, &r);
            if !j.on().iter().any(bare) {
                return Ok(Transformed::no(p));
            }
            let typed = |e: &Arc<dyn PhysicalExpr>, s: &Schema| cast(e.clone(), s, DataType::Boolean);
            let on = j.on().iter().map(|k| if bare(k) { Ok((typed(&k.0, &l)?, typed(&k.1, &r)?)) } else { Ok(k.clone()) }).collect::<Result<_>>()?;
            Ok(Transformed::yes(j.builder().with_on(on).build_exec()?))
        })
        .data()
    }

    fn name(&self) -> &str {
        "typed_nulls"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use datafusion::common::tree_node::TreeNode;
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// A session with Pondra's rules, as the engine has them, without the physical ones named.
    pub(crate) fn session(without: &[&str]) -> SessionContext {
        with_config(crate::optimize::config(SessionConfig::new().with_target_partitions(4)), without)
    }

    /// As `session`, with every join building in parts, as a join of a million rows or more does (`SharedBuilds`).
    fn split(without: &[&str]) -> SessionContext {
        let mut config = crate::optimize::config(SessionConfig::new().with_target_partitions(4));
        config.options_mut().optimizer.hash_join_single_partition_threshold = 0;
        config.options_mut().optimizer.hash_join_single_partition_threshold_rows = 0;
        with_config(config, without)
    }

    fn with_config(config: SessionConfig, without: &[&str]) -> SessionContext {
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(crate::optimize::rules())
            .with_physical_optimizer_rules(crate::optimize::physical_rules().into_iter().filter(|r| !without.contains(&r.name())).collect())
            .build();
        SessionContext::new_with_state(state)
    }

    /// `few`: 3 keys of the 1,000 that `many`'s 200,000 rows have (and a value each); `many`: (k, v).
    fn tables(ctx: &SessionContext) {
        let two = |a: Vec<i64>, b: Vec<i64>| {
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false), Field::new("v", DataType::Int64, false)]));
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(a)) as ArrayRef, Arc::new(Int64Array::from(b))]).unwrap()
        };
        ctx.register_batch("few", two(vec![7, 300, 999], vec![1, 2, 3])).unwrap();
        ctx.register_batch("many", two((0..200_000).map(|i| (i * 7919) % 1000).collect(), (0..200_000).collect())).unwrap();
    }

    async fn plan_and_rows(ctx: &SessionContext, sql: &str) -> (String, String) {
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await.unwrap();
        (text, datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string())
    }

    /// A join on an aggregate's grouping keys filters the rows the aggregate groups, by its build side's keys, with
    /// the same answer as without; a join on an aggregated value, which can't, leaves the plan as it was.
    #[tokio::test]
    async fn a_join_on_grouping_keys_cuts_the_rows_grouped() {
        let (ctx, plain) = (session(&[]), session(&["keys_below", "keys_unused"]));
        tables(&ctx);
        tables(&plain);
        let on_keys = "SELECT few.k, s.total FROM few JOIN (SELECT k, sum(v) AS total FROM many GROUP BY k) s ON few.k = s.k ORDER BY few.k";
        let (text, rows) = plan_and_rows(&ctx, on_keys).await;
        let (plain_text, plain_rows) = plan_and_rows(&plain, on_keys).await;
        assert!(text.contains("KeysExec: DynamicFilter"), "{text}");
        assert!(!text.contains("rows held"), "a collected build's keys aren't waited for: {text}");
        assert!(!plain_text.contains("KeysExec"), "{plain_text}");
        assert_eq!(rows, plain_rows);
        assert_eq!(rows.lines().count(), 3 + 4, "three keys and the table's frame: {rows}");
        let semi = "SELECT k FROM few WHERE k IN (SELECT k FROM many GROUP BY k HAVING sum(v) > 0) ORDER BY k";
        assert_eq!(plan_and_rows(&ctx, semi).await.1, plan_and_rows(&plain, semi).await.1);
        let on_value = "SELECT few.k, s.k FROM few JOIN (SELECT k, sum(v) AS total FROM many GROUP BY k) s ON few.v = s.total ORDER BY 1";
        let ((text, rows), (_, plain_rows)) = (plan_and_rows(&ctx, on_value).await, plan_and_rows(&plain, on_value).await);
        assert!(!text.contains("KeysExec"), "no filter comes down through an aggregated value: {text}");
        assert_eq!(rows, plain_rows);
    }

    /// Of two groupings, one of the other's groups, the join's keys cut the rows the first one groups where they are both's
    /// keys, and its groups where only the second groups by them.
    #[tokio::test]
    async fn the_keys_of_two_groupings_go_below_both() {
        let (ctx, plain) = (session(&[]), session(&["keys_below", "keys_unused"]));
        tables(&ctx);
        tables(&plain);
        let of = |text: &str, step: &str| text.lines().enumerate().filter(|(_, l)| l.trim_start().starts_with(step)).map(|(n, _)| n).collect::<Vec<_>>();
        for (sql, below) in [
            ("SELECT few.k, s.n, s.total FROM few JOIN (SELECT k, count(*) AS n, sum(part) AS total FROM (SELECT k, v % 10 AS t, sum(v) AS part FROM many GROUP BY k, v % 10) p GROUP BY k) s ON few.k = s.k ORDER BY few.k", true),
            ("SELECT few.k, s.n FROM few JOIN (SELECT part, count(*) AS n FROM (SELECT k, count(*) + 100 AS part FROM many GROUP BY k) p GROUP BY part) s ON few.k = s.part ORDER BY few.k", false),
        ] {
            let ((text, rows), (_, plain_rows)) = (plan_and_rows(&ctx, sql).await, plan_and_rows(&plain, sql).await);
            assert_eq!(rows, plain_rows, "{sql}");
            let (keys, groupings) = (of(&text, "KeysExec: DynamicFilter"), of(&text, "AggregateExec"));
            assert_eq!((keys.len(), of(&text, "KeysExec").len(), keys[0] > *groupings.last().unwrap()), (1, 1, below), "{text}");
        }
    }

    /// A spread plan (here every scan a table's share, `spmd::ShareExec`) takes no `KeysExec` as it is planned, and
    /// does as a step's own plan (`KeysBelow::in_step`).
    #[cfg(feature = "lake")]
    #[tokio::test]
    async fn a_step_of_a_spread_plan_takes_keys_below() {
        let plain = session(&["keys_below", "keys_unused"]);
        tables(&plain);
        let sql = "SELECT few.k, s.total FROM few JOIN (SELECT k, sum(v) AS total FROM many GROUP BY k) s ON few.k = s.k";
        let plan = plain.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let share = |p: Arc<dyn ExecutionPlan>| -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
            match p.children().is_empty() {
                true => Ok(Transformed::yes(Arc::new(crate::spmd::ShareExec::new(p, "t", 1, None, None)?) as Arc<dyn ExecutionPlan>)),
                false => Ok(Transformed::no(p)),
            }
        };
        let shared = plan.clone().transform_up(share).data().unwrap();
        let config = ConfigOptions::clone(plain.state().config_options());
        let keys = |p: Arc<dyn ExecutionPlan>| p.exists(|p| Ok(p.name() == "KeysExec")).unwrap();
        assert!(keys(KeysBelow::default().optimize(plan, &config).unwrap()), "one node's plan");
        assert!(!keys(KeysBelow::default().optimize(shared.clone(), &config).unwrap()), "a spread plan as it is planned");
        assert!(keys(KeysBelow::in_step().optimize(shared, &config).unwrap()), "a step's own plan");
    }

    /// Rows that come before the keys of a join it waits for are held, and checked once the keys are in, its input all in
    /// or not; past what it may hold, they go on as they come. A join that builds in parts is waited for; a TopK's
    /// filter, done only once its input is, is not.
    #[tokio::test]
    async fn rows_wait_for_the_keys() -> Result<()> {
        use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
        use datafusion::physical_expr::expressions::{col, lit};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from((0..1000).collect::<Vec<i64>>())) as ArrayRef])?;
        let k = col("k", &schema)?;
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        for most in [usize::MAX, 1] {
            let join = Arc::new(DynamicFilterPhysicalExpr::new(vec![k.clone()], lit(true)));
            let (tx, rx) = futures::channel::mpsc::unbounded::<Result<RecordBatch>>();
            let input: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(schema.clone(), rx));
            let filters: Vec<Arc<dyn PhysicalExpr>> = vec![join.clone()];
            let set = ExecutionPlanMetricsSet::new();
            let memory = MemoryConsumer::new("test").register(&pool);
            let tally: Arc<[Tally]> = Arc::new([Tally::default()]);
            let mut keyed = Keyed::new(crate::unread::rows(input), schema.clone(), filters.clone(), filters, tally, memory, most, BaselineMetrics::new(&set, 0), MetricBuilder::new(&set).counter("held_rows", 0));
            tx.unbounded_send(Ok(batch.clone())).unwrap();
            tx.unbounded_send(Ok(batch.clone())).unwrap();
            let first = keyed.next().now_or_never();
            if most == 1 {
                assert_eq!(first.flatten().map(|b| b.map(|b| b.num_rows()).unwrap()), Some(1000), "past what it may hold: on as they come");
                continue;
            }
            assert!(first.is_none(), "held while the join builds");
            assert_eq!(pool.reserved(), 2 * batch.get_array_memory_size(), "counted against the query's memory");
            join.update(Arc::new(BinaryExpr::new(k.clone(), Operator::Lt, lit(10i64))))?;
            join.mark_complete();
            assert_eq!(keyed.next().await.unwrap()?.num_rows(), 10, "checked by the keys once they're in");
            assert_eq!(keyed.next().await.unwrap()?.num_rows(), 10);
            assert_eq!(pool.reserved(), 0);
            tx.unbounded_send(Ok(batch.clone())).unwrap();
            drop(tx);
            assert_eq!(keyed.next().await.unwrap()?.num_rows(), 10);
            assert!(keyed.next().await.is_none());
        }
        let join = Arc::new(DynamicFilterPhysicalExpr::new(vec![k.clone()], lit(true)));
        let filters: Vec<Arc<dyn PhysicalExpr>> = vec![join.clone()];
        let input: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(schema.clone(), futures::stream::iter([Ok(batch.clone())])));
        let set = ExecutionPlanMetricsSet::new();
        let tally: Arc<[Tally]> = Arc::new([Tally::default()]);
        let memory = MemoryConsumer::new("test").register(&pool);
        let mut keyed = Keyed::new(crate::unread::rows(input), schema.clone(), filters.clone(), filters, tally, memory, usize::MAX, BaselineMetrics::new(&set, 0), MetricBuilder::new(&set).counter("held_rows", 0));
        assert!(keyed.next().now_or_never().is_none(), "its input all in before the keys: it waits for them");
        join.update(Arc::new(BinaryExpr::new(k.clone(), Operator::Lt, lit(10i64))))?;
        join.mark_complete();
        assert_eq!(keyed.next().await.unwrap()?.num_rows(), 10);
        assert!(keyed.next().await.is_none());
        let (ctx, plain) = (split(&[]), session(&["keys_below", "keys_unused"]));
        tables(&ctx);
        tables(&plain);
        let top = "SELECT s.k, s.total FROM few JOIN (SELECT k, sum(v) AS total FROM many GROUP BY k) s ON few.k = s.k ORDER BY s.k LIMIT 2";
        let (text, rows) = plan_and_rows(&ctx, top).await;
        let line = text.lines().find(|l| l.contains("KeysExec")).unwrap_or_else(|| panic!("{text}"));
        assert!(line.contains("rows held till 1 join(s) built"), "{text}");
        assert_eq!(rows, plan_and_rows(&plain, top).await.1);
        Ok(())
    }

    /// A join's keys filter the rows under a probe-side filter of `COSTLY` conditions or more, before it works them out,
    /// with the same answer as without; a filter of fewer conditions as it runs is left as it was.
    #[tokio::test]
    async fn a_costly_filter_works_on_the_rows_the_keys_keep() {
        let (ctx, plain) = (session(&[]), session(&["keys_below", "keys_unused"]));
        tables(&ctx);
        tables(&plain);
        let costly = "SELECT count(*) AS n, sum(many.v) AS s FROM few JOIN many ON few.k = many.k \
                      WHERE many.v > 5 AND many.v < 190000 AND (many.v % 2 = 0 OR many.v % 3 = 0 OR many.v % 5 = 0)";
        let (text, rows) = plan_and_rows(&ctx, costly).await;
        let lines: Vec<&str> = text.lines().collect();
        let at = lines.iter().position(|l| l.contains("KeysExec: DynamicFilter")).unwrap_or_else(|| panic!("{text}"));
        assert!(lines[at - 1].contains("FilterExec"), "under the filter: {text}");
        assert_eq!(rows, plan_and_rows(&plain, costly).await.1);
        let cheap = "SELECT count(*) AS n FROM few JOIN many ON few.k = many.k WHERE many.v > 5 AND many.v < 190000";
        let ranges = "SELECT count(*) AS n FROM few JOIN many ON few.k = many.k \
                      WHERE many.v >= 1 AND many.v <= 10 OR many.v >= 5 AND many.v <= 20 OR many.v >= 15 AND many.v <= 30";
        for sql in [cheap, ranges] {
            let (text, rows) = plan_and_rows(&ctx, sql).await;
            assert!(!text.contains("KeysExec"), "fewer than COSTLY as it runs (six ranged conditions run as two): {text}");
            assert_eq!(rows, plan_and_rows(&plain, sql).await.1);
        }
    }

    /// A key that is a bare NULL on both sides of a join where NULL matches NULL (INTERSECT, EXCEPT) is given a type
    /// (`TypedNulls`), so the join's dynamic filter keeps the probe rows it matches. It dropped them all once the build
    /// was in, so an INTERSECT gave its rows or none by which side ended first; with `EarlyProbes` left out the probe
    /// waits for the build, and the filter is always in.
    #[tokio::test]
    async fn a_bare_null_key_keeps_the_rows_it_matches() {
        let sql = "SELECT count(*) AS n FROM (SELECT NULL AS e, k FROM many WHERE v < 100000 INTERSECT SELECT NULL AS e, k FROM few)";
        for without in [&[][..], &["EarlyProbes"]] {
            let ctx = session(without);
            tables(&ctx);
            let (text, rows) = plan_and_rows(&ctx, sql).await;
            assert!(rows.contains("| 3 |"), "the three keys of `few`, without {without:?}: {rows}\n{text}");
            assert!(text.contains("(CAST(e@0 AS Boolean), CAST(e@0 AS Boolean))"), "{text}");
        }
    }

    /// Rows pass as they are while a filter isn't built (`true`), and a filter whose checks keep most rows stops, while
    /// one that drops most goes on.
    #[test]
    fn an_unbuilt_or_unselective_filter_keeps_every_row() {
        use datafusion::physical_expr::expressions::{col, lit, BinaryExpr};
        use datafusion::logical_expr::Operator;
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from((0..1000).collect::<Vec<i64>>())) as ArrayRef]).unwrap();
        let keep = |b: RecordBatch, filters: &[Arc<dyn PhysicalExpr>], seen: &[Tally]| super::keep(b.into(), &schema, filters, seen, &mut filters.iter().map(|_| None).collect::<Vec<_>>()).map(|b| b.rows);
        let one = [Tally::default()];
        assert_eq!(keep(batch.clone(), &[lit(true)], &one).unwrap(), 1000);
        assert_eq!(one[0].checked.load(Ordering::Relaxed), 0, "an unbuilt filter checks nothing");
        let cmp = |op, v: i64| -> Arc<dyn PhysicalExpr> { Arc::new(BinaryExpr::new(col("k", &schema).unwrap(), op, lit(v))) };
        let (most, tenth) = (cmp(Operator::GtEq, 10), cmp(Operator::Lt, 100));
        let filters = [most, tenth];
        let two = [Tally::default(), Tally::default()];
        assert_eq!(keep(batch.clone(), &filters, &two).unwrap(), 90);
        while !two[0].off.load(Ordering::Relaxed) {
            keep(batch.clone(), &filters, &two).unwrap();
        }
        assert!(two[0].checked.load(Ordering::Relaxed) >= TRIAL);
        assert!(!two[1].off.load(Ordering::Relaxed), "the filter that drops most rows goes on");
        assert_eq!(keep(batch.clone(), &filters, &two).unwrap(), 100, "the first is off: its rows pass unchecked");
        assert_eq!(keep(batch, &filters[..1], &two[..1]).unwrap(), 1000);
    }
}
