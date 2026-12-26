//! A nested loop join's held side, read once.
//!
//! DataFusion's `NestedLoopJoinExec` holds one side whole. Where the memory for it is refused, it runs that side's plan a
//! second time, writes it to disk, and compares the other side with a part of it after the other. That gave wrong rows (12-25):
//! where the join hands up held rows by whether they were met (a LEFT JOIN, `EXISTS`, `NOT EXISTS`, `x OR EXISTS`), each
//! partition of the other side handed them up by the rows it had met itself, so `count(*)` said 2,100 for 1,470. (A FULL JOIN
//! was refused there.) And the second run failed where a `RepartitionExec` lay below, which runs once ("partition not used yet").
//!
//! So that side is read here, once: into memory, or to disk from the batch on whose memory is refused. The join is then handed
//! rows it may read as often as it likes; from disk, one that hands up held rows reads its other side as one partition.

use crate::shown::{each, Runs};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use datafusion::common::{DataFusionError, JoinType, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, SpillFile, TaskContext};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet, SpillMetrics};
use datafusion::physical_plan::spill::SpillManager;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ChildrenPropertiesMode, EmptyRecordBatchStream, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions};
use futures::future::{BoxFuture, FutureExt};
use futures::{StreamExt, TryStreamExt};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, TryLockError};
use std::task::{Context, Poll, Wake, Waker};

/// Puts it in every nested loop join.
#[derive(Debug)]
pub struct Rule;

impl PhysicalOptimizerRule for Rule {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        each(plan, &|p| Ok(p.is::<NestedLoopJoinExec>().then(|| Arc::new(Nested::default()) as _)))
    }

    fn name(&self) -> &str { "nested_rows" }

    fn schema_check(&self) -> bool { true }
}

#[derive(Debug, Default)]
struct Nested(ForAll<Way>);

impl Runs for Nested {
    fn again(&self, _: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(Some(Arc::new(Nested::default()))) }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (join, with) = (shown.clone(), ctx.clone());
        let way = self.0.get(move || async move { Way::over(&join, read(join.children()[0], &with).await?) }.boxed());
        let out = futures::stream::once(async move { way.await?.execute(partition, ctx) }).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(shown.schema(), out)))
    }

    fn metrics(&self) -> Option<MetricsSet> { self.0.known()?.join.metrics() }
}

/// What every partition of a step waits for, worked out once. Whoever asks runs it on, where no other is doing so, and all
/// are woken as it can go on: one that goes away halfway leaves it to the others, and one that stays but is never asked
/// again holds up none of them. (A hash join's build side is one: its future stays in the plan when the join is dropped
/// before it is built. `futures`' own `Shared` isn't enough: who asks while another runs the work, and after the work was
/// woken, is told by nobody once that other goes away.)
pub(crate) struct ForAll<T>(OnceLock<Arc<Work<T>>>);

struct Work<T> {
    run: Mutex<Option<BoxFuture<'static, Result<T>>>>, // (none once it is done)
    done: OnceLock<Result<T, Arc<DataFusionError>>>,
    waiting: Arc<Waiting>,
}

/// Who waits for the work: what it wakes. (Apart from the work, which holds its own waker: it would never be let go.)
#[derive(Default)]
struct Waiting {
    wakers: Mutex<Vec<Waker>>,
    woken: AtomicBool, // (since it was last run)
}

impl Waiting {
    fn wake_all(&self) {
        let all = std::mem::take(&mut *self.wakers.lock().unwrap_or_else(PoisonError::into_inner));
        all.into_iter().for_each(Waker::wake);
    }
}

impl Wake for Waiting {
    fn wake(self: Arc<Self>) {
        self.woken.store(true, SeqCst);
        self.wake_all();
    }
}

impl<T: Clone> Work<T> {
    fn poll(&self, cx: &mut Context) -> Poll<Result<T>> {
        let done = || self.done.get().map(|r| Poll::Ready(r.clone().map_err(DataFusionError::Shared)));
        if let Some(done) = done() {
            return done;
        }
        // (it waits before it looks: whoever runs the work now wakes who waits once it stops)
        let mut wakers = self.waiting.wakers.lock().unwrap_or_else(PoisonError::into_inner);
        if !wakers.iter().any(|w| w.will_wake(cx.waker())) {
            wakers.push(cx.waker().clone());
        }
        drop(wakers);
        let run = match self.run.try_lock() {
            Ok(run) => Some(run),
            Err(TryLockError::Poisoned(run)) => Some(run.into_inner()), // (it panicked: so does whoever asks for it again)
            Err(TryLockError::WouldBlock) => None,
        };
        if let Some(mut run) = run {
            self.waiting.woken.store(false, SeqCst);
            let gave = run.as_mut().map(|work| work.as_mut().poll(&mut Context::from_waker(&self.waiting.clone().into())));
            let ends = matches!(gave, Some(Poll::Ready(_)));
            if let Some(Poll::Ready(gave)) = gave {
                let _ = self.done.set(gave.map_err(Arc::new));
                *run = None;
            }
            drop(run);
            // (once it is done, whatever `woken` says: another who asks just now sets that back, and has nothing to run on)
            if ends || self.waiting.woken.load(SeqCst) {
                self.waiting.wake_all();
            }
        }
        done().unwrap_or(Poll::Pending)
    }
}

impl<T> Default for ForAll<T> {
    fn default() -> Self { ForAll(OnceLock::new()) }
}

impl<T> std::fmt::Debug for ForAll<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "ForAll") }
}

impl<T: Clone + Send + Sync + 'static> ForAll<T> {
    pub(crate) fn get(&self, work: impl FnOnce() -> BoxFuture<'static, Result<T>>) -> impl Future<Output = Result<T>> + Send + 'static {
        let work = self.0.get_or_init(|| Arc::new(Work { run: Mutex::new(Some(work())), done: OnceLock::new(), waiting: Arc::default() })).clone();
        std::future::poll_fn(move |cx| work.poll(cx))
    }

    pub(crate) fn known(&self) -> Option<&T> { self.0.get()?.done.get()?.as_ref().ok() }

    /// Did it fail? (Then so does all that waits for it.)
    pub(crate) fn failed(&self) -> bool { self.0.get().and_then(|work| work.done.get()).is_some_and(|r| r.is_err()) }
}

/// The join over the rows read.
#[derive(Debug, Clone)]
pub(crate) struct Way {
    pub(crate) join: Arc<dyn ExecutionPlan>,
    one: bool, // (its first partition gives all of its rows)
}

impl Way {
    pub(crate) fn over(join: &Arc<dyn ExecutionPlan>, held: Side) -> Result<Way> {
        let [left, right] = join.children()[..] else { return datafusion::common::internal_err!("a join of two sides") };
        let kind = join.downcast_ref::<NestedLoopJoinExec>().map(|j| *j.join_type());
        let hands_up = matches!(kind, Some(JoinType::Left | JoinType::Full | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark));
        let one = hands_up && matches!(held, Side::Disk(..)) && right.output_partitioning().partition_count() > 1;
        let right = if one { Arc::new(CoalescePartitionsExec::new(right.clone())) } else { right.clone() };
        let held = Arc::new(Again { schema: left.schema(), side: held });
        let left = StreamingTableExec::try_new(held.schema.clone(), vec![held], None, vec![], false, None)?;
        let join = join.clone().replace_children(vec![Arc::new(left), right], ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))?;
        Ok(Way { join, one })
    }

    pub(crate) fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        match self.one && partition > 0 {
            true => Ok(Box::pin(EmptyRecordBatchStream::new(self.join.schema()))),
            false => self.join.execute(partition, ctx),
        }
    }
}

/// The side a join holds, once read: in memory, counted until the join counts it, or on disk.
pub(crate) enum Side {
    Memory(Mutex<Option<(RecordBatch, MemoryReservation)>>),
    Disk(Arc<dyn SpillFile>, SpillManager),
}

impl Side {
    /// Its rows, where they are in memory.
    pub(crate) fn rows(&self) -> Option<RecordBatch> {
        let Side::Memory(rows) = self else { return None };
        rows.lock().unwrap_or_else(PoisonError::into_inner).as_ref().map(|(rows, _)| rows.clone())
    }
}

impl std::fmt::Debug for Side {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str(if matches!(self, Side::Memory(_)) { "in memory" } else { "on disk" }) }
}

/// All rows of `side`'s one partition.
pub(crate) async fn read(side: &Arc<dyn ExecutionPlan>, ctx: &Arc<TaskContext>) -> Result<Side> {
    let memory = MemoryConsumer::new("NestedLoopJoin").register(ctx.memory_pool());
    let (mut input, mut batches) = (side.execute(0, ctx.clone())?, vec![]);
    let (mut fits, mut counter) = (true, RecordBatchMemoryCounter::new());
    while fits {
        let Some(batch) = input.next().await.transpose()? else { break };
        fits = memory.try_grow(counter.count_batch(&batch)).is_ok();
        batches.push(batch);
    }
    if fits {
        // (one batch, as the join makes of them, and a bit for each row: what it counts of them)
        let rows = concat_batches(&input.schema(), &batches)?;
        if memory.try_resize(rows.get_array_memory_size() + rows.num_rows().div_ceil(8)).is_ok() {
            return Ok(Side::Memory(Mutex::new(Some((rows, memory)))));
        }
    }
    let spills = SpillManager::new(ctx.runtime_env(), SpillMetrics::new(&ExecutionPlanMetricsSet::new(), 0), input.schema())
        .with_compression_type(ctx.session_config().options().execution.spill_compression);
    let mut file = spills.create_in_progress_file("NestedLoopJoin")?;
    for batch in batches {
        file.append_batch(&batch)?;
    }
    drop(memory);
    while let Some(batch) = input.next().await.transpose()? {
        file.append_batch(&batch)?;
    }
    match file.finish()? {
        Some(file) => Ok(Side::Disk(file, spills)),
        None => datafusion::common::internal_err!("no rows to write, and no memory for them"),
    }
}

/// A side's rows, as a plan's only partition.
#[derive(Debug)]
struct Again {
    schema: SchemaRef,
    side: Side,
}

impl PartitionStream for Again {
    fn schema(&self) -> &SchemaRef { &self.schema }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let rows = match &self.side {
            // (the join counts them as it takes them. Were that memory gone in between, it would ask a second time: refused, not less)
            Side::Memory(rows) => match rows.lock().unwrap_or_else(PoisonError::into_inner).take() {
                Some((rows, memory)) => futures::stream::once(async move {
                    drop(memory);
                    Ok(rows)
                })
                .boxed(),
                None => futures::stream::once(async { datafusion::common::resources_err!("the memory a join's rows were read into was taken by another step") }).boxed(),
            },
            Side::Disk(file, spills) => match spills.read_spill_as_stream(file.clone(), None) {
                Ok(rows) => return rows,
                Err(e) => futures::stream::once(async { Err(e) }).boxed(),
            },
        };
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), rows))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// Who asks for the work while another runs it is woken when the work was woken in between, though that other, woken
    /// too, never asks again (a task dropped just then); and once the work is done, all have what it gave.
    #[test]
    fn one_who_asks_while_another_runs_it_is_woken() {
        use super::*;
        use std::sync::atomic::AtomicUsize;
        #[derive(Default)]
        struct Told(AtomicUsize);
        impl Wake for Told {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, SeqCst);
            }
        }
        let asks = |told: &Arc<Told>, of: &mut (dyn Future<Output = Result<i32>> + Unpin)| Pin::new(of).poll(&mut Context::from_waker(&told.clone().into()));
        let (all, second) = (Arc::new(ForAll::<i32>::default()), Arc::new(Told::default()));
        let (within, told) = (all.clone(), second.clone());
        let mut runs = 0;
        let work = std::future::poll_fn(move |cx| {
            runs += 1;
            if runs == 2 {
                return Poll::Ready(Ok(7));
            }
            cx.waker().wake_by_ref();
            assert!(asks(&told, &mut within.get(|| unreachable!("asked for once"))).is_pending(), "the first runs it");
            Poll::Pending
        });
        let first = Arc::new(Told::default());
        assert!(asks(&first, &mut all.get(|| work.boxed())).is_pending());
        assert_eq!((first.0.load(SeqCst), second.0.load(SeqCst)), (1, 1), "both are told that it can go on");
        for told in [&second, &first] {
            assert!(matches!(asks(told, &mut all.get(|| unreachable!("asked for once"))), Poll::Ready(Ok(7))));
        }
    }

    /// However threads meet in it, each has the work's answer: none is left asleep.
    #[test]
    fn everyone_who_asks_at_once_is_answered() {
        use super::*;
        let (to, from) = std::sync::mpsc::channel();
        for _ in 0..if cfg!(debug_assertions) { 2_000 } else { 10_000 } {
            let all = Arc::new(ForAll::<i32>::default());
            for _ in 0..4 {
                let (all, to) = (all.clone(), to.clone());
                std::thread::spawn(move || {
                    let mut again = 2;
                    let work = std::future::poll_fn(move |cx| {
                        again -= 1;
                        cx.waker().wake_by_ref();
                        if again > 0 { Poll::Pending } else { Poll::Ready(Ok(7)) }
                    });
                    to.send(futures::executor::block_on(all.get(|| work.boxed())).unwrap()).unwrap();
                });
            }
            for _ in 0..4 {
                assert_eq!(from.recv_timeout(std::time::Duration::from_secs(20)), Ok(7), "one was left asleep");
            }
        }
    }

    async fn asked(ctx: &SessionContext, sql: &str) -> (String, String, usize) {
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let rows = collect(plan.clone(), ctx.task_ctx()).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let mut spilled = 0;
        crate::optimize::any_exec(&plan, &mut |p| {
            spilled += p.metrics().filter(|_| matches!(p.name(), "NestedLoopJoinExec" | "RangeJoinExec")).and_then(|m| m.spill_count()).unwrap_or(0);
            false
        });
        let said = displayable(plan.as_ref()).indent(false).to_string();
        (pretty_format_batches(&rows).unwrap().to_string(), said, spilled)
    }

    /// Every kind of join gives the rows it gives in memory where the side it holds goes to disk, and that side's plan runs once.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_join_goes_on_from_disk_with_the_same_rows() {
        let config = || SessionConfig::new().with_target_partitions(4).with_batch_size(1000);
        let limited = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(12 << 20))).build_arc().unwrap();
        let (free, tight) = (crate::engine::session(config(), Default::default()), crate::engine::session(config(), limited));
        // (dealt out in turn below: an exchange, whose partitions are read once)
        let held = "(SELECT i AS id, i / 50 AS n, repeat('y', 250) || i AS t FROM generate_series(1, 60000) g(i)) l";
        // (many rows by its estimate, so that it isn't the one held)
        let asks = "(SELECT i % 100 AS k, i FROM generate_series(1, 400000) g(i) WHERE i % 10000 < 1) r";
        let of = "count(*), sum(length(l.t)), sum(l.id), sum(l.n)";
        let mut went = 0;
        for (join, on) in [("NestedLoopJoinExec", "(l.id % 1000 = r.k + r.i / 10000 OR l.id = r.i)"), ("RangeJoinExec", "l.id % 1000 < r.k + r.i / 10000 AND l.n > r.i / 100000")] {
            for sql in [
                format!("SELECT {of}, sum(r.i) FROM {held} JOIN {asks} ON {on}"),
                format!("SELECT {of}, sum(r.i) FROM {held} LEFT JOIN {asks} ON {on}"),
                format!("SELECT {of}, sum(r.i) FROM {held} RIGHT JOIN {asks} ON {on}"),
                format!("SELECT {of}, sum(r.i) FROM {held} FULL JOIN {asks} ON {on}"),
                format!("SELECT {of} FROM {held} WHERE EXISTS (SELECT 1 FROM {asks} WHERE {on})"),
                format!("SELECT {of} FROM {held} WHERE NOT EXISTS (SELECT 1 FROM {asks} WHERE {on})"),
                format!("SELECT {of} FROM {held} WHERE l.id % 7 = 1 OR EXISTS (SELECT 1 FROM {asks} WHERE {on})"),
            ] {
                let (want, _, spilled) = asked(&free, &sql).await;
                assert_eq!(spilled, 0, "{sql}");
                let (got, plan, spilled) = asked(&tight, &sql).await;
                assert!(plan.contains(join), "{sql}\n{plan}");
                assert_eq!(got, want, "{sql}\n{plan}");
                went += (spilled > 0) as usize;
            }
        }
        assert!(went >= 10, "{went} went to disk");
    }
}
