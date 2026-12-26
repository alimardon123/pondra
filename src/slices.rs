//! A query over one table sent with its request keeps the table's order, and still runs on every core (ADR-132).
//!
//! DataFusion deals a table's batches out over the cores and merges what comes first, so `con.sql("SELECT x, y * 2 FROM df")`
//! gives `df`'s rows shuffled from 8,192 rows on. A client that puts the answer beside its frame (`df["z"] = result["z"]`) then
//! gives each row another row's value. SQL promises no order, but a sent table's rows are a frame's, and they should come back
//! as they went in. So a query that only filters and computes over such a table is planned over one partition, where
//! DataFusion adds no exchange (`keep_order`). Its steps then run over slices of the table, each on a core, and the slices'
//! rows are handed on in order (`BySlices`). The query stays parallel, and the order holds.

use crate::numbers_in_order::numbers;
use crate::query;
use crate::undecided::may_fail;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::{ConfigExtension, ConfigOptions};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{extensions_options, internal_err, DataFusionError, Result, TableReference};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::datasource::{source_as_provider, MemTable};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SessionState, TaskContext};
use datafusion::logical_expr::{LogicalPlan, TableScan};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::async_func::AsyncFuncExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::limit::{GlobalLimitExec, LimitStream};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties, SendableRecordBatchStream};
use futures::{StreamExt, TryStreamExt};
use std::fmt;
use std::sync::Arc;
use tokio::sync::Semaphore;

extensions_options! {
    /// How many cores a sent table's query runs its slices on (`keep_order` sets it, `BySlices` reads it).
    pub struct Slices {
        /// The session's partitions before `keep_order` made it one.
        pub parts: usize, default = 0
    }
}

impl ConfigExtension for Slices {
    const PREFIX: &'static str = "pondra_slices";
}

/// Plans a query over a sent table with one partition, and records how many cores its slices run on. Only a query that is
/// nothing but steps over that table (`only_sent`) is planned so. Called by `App::run_query` after the optimizer.
pub fn keep_order(state: &mut SessionState, plan: &LogicalPlan) {
    let parts = state.config().options().execution.target_partitions;
    if !query::sent() || parts <= 1 || !only_sent(plan) {
        return;
    }
    let options = state.config_mut().options_mut();
    options.execution.target_partitions = 1;
    options.extensions.insert(Slices { parts, ..Default::default() });
}

/// Whether `plan` (through `EXPLAIN` and `EXPLAIN ANALYZE`) is nothing but steps over one table sent with the request, the
/// steps of its subqueries counted too. A join, a sort, an aggregate, a union or a window needs DataFusion's own partitions.
fn only_sent(plan: &LogicalPlan) -> bool {
    let plan = match plan {
        LogicalPlan::Explain(explain) => return only_sent(&explain.plan),
        LogicalPlan::Analyze(analyze) => return only_sent(&analyze.input),
        plan => plan,
    };
    let mut scans = 0;
    let found = plan.apply_with_subqueries(|p| {
        let steps = match p {
            LogicalPlan::TableScan(scan) => {
                scans += 1;
                sent_table(scan)
            }
            LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Limit(_) | LogicalPlan::Unnest(_) => true,
            _ => false,
        };
        Ok(if steps { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
    });
    matches!(found, Ok(TreeNodeRecursion::Continue)) && scans == 1
}

/// Whether `scan` reads a table of the request's, as `query::SENT` names them, from memory.
fn sent_table(scan: &TableScan) -> bool {
    let Ok(provider) = source_as_provider(&scan.source) else { return false };
    // (a name is read as its registration reads it: `DF` is `df`)
    let named = |name: &String| TableReference::from(name.as_str()).table() == scan.table_name.table();
    provider.is::<MemTable>() && query::SENT.try_with(|sent| sent.iter().any(|(name, _)| named(name))).unwrap_or(false)
}

/// The rule that runs a sent table's steps over slices. It is the last rule before the sanity check, so the steps it sees
/// are the ones that run. It does nothing unless `keep_order` set the slices.
#[derive(Debug)]
pub struct BySlices;

impl PhysicalOptimizerRule for BySlices {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        match config.extensions.get::<Slices>().map_or(0, |s| s.parts) {
            parts if parts > 1 => walk(plan, parts, config.execution.batch_size.get()),
            _ => Ok(plan),
        }
    }

    fn name(&self) -> &str { "by_slices" }

    fn schema_check(&self) -> bool { true }
}

/// The rows a part leaves out or cuts once the slices' rows are in order: `skip` first, then at most `fetch` of the rest.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct Cut {
    skip: usize,
    fetch: Option<usize>,
}

/// The cut of `first`, then `second` on what `first` leaves.
fn then(first: Cut, second: Cut) -> Cut {
    let room = first.fetch.map(|f| f.saturating_sub(second.skip));
    let fetch = match (room, second.fetch) { (Some(a), Some(b)) => Some(a.min(b)), (a, b) => a.or(b) };
    Cut { skip: first.skip + second.skip, fetch }
}

/// `plan` with its top-most part that can run over slices made into a `SlicesExec`; a part that can't is walked down to
/// its children. A table alone stays as it is: it has no step to share out.
fn walk(plan: Arc<dyn ExecutionPlan>, parts: usize, batch: usize) -> Result<Arc<dyn ExecutionPlan>> {
    if table(&plan).is_some() {
        return Ok(plan);
    }
    if let Some((input, cut)) = sliced(&plan, parts, batch)? {
        return Ok(Arc::new(SlicesExec::new(input, cut, parts)));
    }
    let children = plan.children().into_iter().map(|child| walk(child.clone(), parts, batch)).collect::<Result<Vec<_>>>()?;
    replace_children_if_necessary(plan, children)
}

/// The table that `plan` reads and which of its rows, where it has no step but a LIMIT or an OFFSET. None for any other plan.
fn table(plan: &Arc<dyn ExecutionPlan>) -> Option<(&DataSourceExec, Cut)> {
    if let Some(source) = plan.downcast_ref::<DataSourceExec>() {
        return Some((source, Cut { skip: 0, fetch: source.data_source().fetch() }));
    }
    let limit = plan.downcast_ref::<GlobalLimitExec>().map(|l| Cut { skip: l.skip(), fetch: l.fetch() });
    if limit.is_none() && plan.name() != "CooperativeExec" {
        return None;
    }
    let (source, rows) = table(plan.children().first()?)?;
    Some((source, then(rows, limit.unwrap_or_default())))
}

/// `plan` over the slices of its table, one partition a slice, and the cut still to make of their rows. None where `plan`
/// can't run so.
fn sliced(plan: &Arc<dyn ExecutionPlan>, parts: usize, batch: usize) -> Result<Option<(Arc<dyn ExecutionPlan>, Cut)>> {
    if let Some((source, rows)) = table(plan) {
        return Ok(in_slices(source, rows, parts, batch)?.map(|input| (input, Cut::default())));
    }
    let (limit, name) = (plan.downcast_ref::<GlobalLimitExec>(), plan.name());
    let step = matches!(name, "FilterExec" | "UnnestExec" | "CoalesceBatchesExec" | "ProjectionExec" | "CooperativeExec")
        || plan.is::<AsyncFuncExec>() && !numbers(plan);
    let children = plan.children();
    let [child] = children.as_slice() else { return Ok(None) };
    if limit.is_none() && !step {
        return Ok(None);
    }
    let Some((input, below)) = sliced(child, parts, batch)? else { return Ok(None) };
    if let Some(l) = limit {
        return Ok(Some((input, then(below, Cut { skip: l.skip(), fetch: l.fetch() })))); // (cut once the slices are in order, so it leaves the plan)
    }
    // (over rows still to be cut, a step would run on some that the query leaves out: a filter would count them, a cast could fail
    // on one, a call to a model is paid for. So it stays above the cut, but for one that only picks columns or can't fail)
    let harmless = |p: &ProjectionExec| p.fetch().is_none() && !p.expr().iter().any(|e| may_fail(&e.expr, &child.schema()));
    if below != Cut::default() && !plan.downcast_ref::<ProjectionExec>().is_some_and(harmless) {
        return Ok(None);
    }
    // (a step's own fetch stays on it, for each slice, and is the cut's fetch)
    let cut = then(below, Cut { skip: 0, fetch: plan.fetch() });
    Ok(Some((replace_children_if_necessary(plan.clone(), vec![input])?, cut)))
}

/// The table's rows that `rows` keeps, in slices, about 16 a core, so that no core waits long where the work lies in one part of
/// the table: each of whole batches. None where that is one slice, or the table isn't held as one part.
fn in_slices(source: &DataSourceExec, rows: Cut, parts: usize, batch: usize) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(memory) = source.data_source().downcast_ref::<MemorySourceConfig>() else { return Ok(None) };
    let [batches] = memory.partitions() else { return Ok(None) };
    let left = batches.iter().map(|b| b.num_rows()).sum::<usize>().saturating_sub(rows.skip);
    let count = rows.fetch.map_or(left, |fetch| fetch.min(left));
    let len = (count / (16 * parts)).max(batch).div_ceil(batch) * batch;
    if count <= len {
        return Ok(None);
    }
    let input = MemorySourceConfig::try_new_exec(&slices_of(batches, rows.skip, count, len), memory.original_schema(), memory.projection().clone())?;
    Ok(Some(input as Arc<dyn ExecutionPlan>))
}

/// `count` rows of `batches` after the first `skip`, cut into slices of `len` rows (the last one shorter), each a list of batches.
fn slices_of(batches: &[RecordBatch], mut skip: usize, count: usize, len: usize) -> Vec<Vec<RecordBatch>> {
    let (mut slices, mut room, mut left) = (vec![], 0, count);
    for b in batches {
        let mut at = skip.min(b.num_rows());
        skip -= at;
        let end = b.num_rows().min(at + left);
        left -= end - at;
        while at < end {
            if room == 0 {
                slices.push(vec![]);
                room = len;
            }
            let take = room.min(end - at);
            if let Some(slice) = slices.last_mut() {
                slice.push(b.slice(at, take));
            }
            (at, room) = (at + take, room - take);
        }
    }
    slices
}

/// The slices of a sent table's steps, one partition a slice: each runs in a task of its own, `at_once` of them at a time, and
/// their rows are handed on in order, cut by `cut`. Those of four slices a core may be done and wait while one before them runs
/// on, so a slow slice leaves no core idle.
#[derive(Debug)]
pub struct SlicesExec {
    input: Arc<dyn ExecutionPlan>,
    cut: Cut,
    at_once: usize,
    props: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl SlicesExec {
    fn new(input: Arc<dyn ExecutionPlan>, cut: Cut, at_once: usize) -> Self {
        // (one partition out, as the coalesce it stands for: the plan above sees the same schema and partitioning)
        let props = CoalescePartitionsExec::new(input.clone()).properties().clone();
        SlicesExec { input, cut, at_once, props, metrics: ExecutionPlanMetricsSet::new() }
    }
}

impl DisplayAs for SlicesExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SlicesExec: slices={}", self.input.output_partitioning().partition_count())?;
        if self.cut.skip > 0 {
            write!(f, ", skip={}", self.cut.skip)?;
        }
        self.cut.fetch.map_or(Ok(()), |fetch| write!(f, ", fetch={fetch}"))
    }
}

impl ExecutionPlan for SlicesExec {
    fn name(&self) -> &str { "SlicesExec" }

    fn properties(&self) -> &Arc<PlanProperties> { &self.props }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![&self.input] }

    fn metrics(&self) -> Option<MetricsSet> { Some(self.metrics.clone_inner()) }

    // (no expressions of its own, as the coalesce it stands for)
    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else { return internal_err!("SlicesExec takes one child, not {}", children.len()) };
        Ok(Arc::new(SlicesExec::new(input.clone(), self.cut, self.at_once)))
    }

    fn execute(&self, partition: usize, task: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("SlicesExec has one partition, not {partition}");
        }
        let (input, slices) = (self.input.clone(), self.input.output_partitioning().partition_count());
        let cores = Arc::new(Semaphore::new(self.at_once));
        // (each slice is spawned as `buffered` pulls it: a LIMIT that is met starts no more)
        let kept = futures::stream::iter(0..slices).map(move |i| {
            let slice = SpawnedTask::spawn(keep(input.clone(), i, task.clone(), cores.clone()));
            async move { slice.join_unwind().await.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e))).and_then(|kept| kept) }
        });
        let rows = kept.buffered(4 * self.at_once).map_ok(|(batches, reserved)| {
            futures::stream::iter(batches.into_iter().map(move |b| {
                reserved.shrink(crate::answer::size(&b)); // (a batch handed on is no longer kept)
                Ok(b)
            }))
        });
        let rows = Box::pin(RecordBatchStreamAdapter::new(self.input.schema(), rows.try_flatten()));
        Ok(Box::pin(LimitStream::new(rows, self.cut.skip, self.cut.fetch, BaselineMetrics::new(&self.metrics, partition))))
    }
}

/// Slice `i` of `input`, run in this task once one of the query's `cores` is free. Its batches are counted against the pool as they
/// come, and the count goes on with them, so the rows kept in order are the pool's until they are handed on.
async fn keep(input: Arc<dyn ExecutionPlan>, i: usize, task: Arc<TaskContext>, cores: Arc<Semaphore>) -> Result<(Vec<RecordBatch>, MemoryReservation)> {
    let _core = cores.acquire().await;
    let reserved = MemoryConsumer::new("rows kept in order").register(task.memory_pool());
    let mut stream = input.execute(i, task)?;
    let mut batches = vec![];
    while let Some(batch) = stream.try_next().await? {
        reserved.try_grow(crate::answer::size(&batch))?;
        batches.push(batch);
    }
    Ok((batches, reserved))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
    use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
    use datafusion::physical_plan::{displayable, execute_stream};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use crate::query::SENT;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::time::{sleep, Duration};

    /// 100,000 rows: `x` 0..100,000 and `y` = x * 0.5, cut into batches of `sizes` rows (a batch of none is kept).
    fn batches(sizes: &[usize]) -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false), Field::new("y", DataType::Float64, false)]));
        let mut at = 0i64;
        sizes
            .iter()
            .map(|&n| {
                let x: Vec<i64> = (at..at + n as i64).collect();
                let y: Vec<f64> = x.iter().map(|&v| v as f64 * 0.5).collect();
                at += n as i64;
                let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(x)), Arc::new(Float64Array::from(y))];
                RecordBatch::try_new(schema.clone(), columns).unwrap()
            })
            .collect()
    }

    /// One batch: the table as `run_query` would send it.
    const ONE: [usize; 1] = [100_000];
    /// 13 batches, uneven, one of no rows.
    const UNEVEN: [usize; 13] = [1, 0, 3000, 7, 12000, 100, 4999, 20000, 2, 15000, 9000, 31000, 4891];

    /// A session as the engine's: `optimize::config`, 100-row batches, `parts` partitions, memory in `runtime`.
    fn session(parts: usize, runtime: Arc<RuntimeEnv>) -> SessionContext {
        let config = crate::optimize::config(SessionConfig::new().with_target_partitions(parts).with_batch_size(100));
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_default_features()
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(crate::optimize::rules())
            .with_physical_optimizer_rules(crate::optimize::physical_rules())
            .build();
        SessionContext::new_with_state(state)
    }

    /// Each row of `batches` as its cells joined by `|`, in order.
    fn cells(batches: &[RecordBatch]) -> Vec<String> {
        batches
            .iter()
            .flat_map(|b| (0..b.num_rows()).map(move |r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join("|")))
            .collect()
    }

    /// `sql` run as `run_query` runs it, over `ctx` with the table `t` of `sizes`: sent with the request (`sent`), or not. Its
    /// rows, and its physical plan as text.
    async fn run_in(ctx: &SessionContext, sql: &str, sizes: &[usize], sent: bool) -> Result<(Vec<String>, String)> {
        let table = batches(sizes);
        ctx.deregister_table("t")?; // (as `run_query` does: a request's table wins)
        ctx.register_table("t", Arc::new(MemTable::try_new(table[0].schema(), vec![table.clone()])?))?;
        let steps = async {
            let mut state = ctx.state();
            let logical = state.create_logical_plan(sql).await?;
            let logical = state.optimize(&logical)?;
            keep_order(&mut state, &logical);
            let plan = state.query_planner().create_physical_plan(&logical, &state).await?;
            let text = displayable(plan.as_ref()).indent(false).to_string();
            let out: Vec<RecordBatch> = execute_stream(plan, state.task_ctx())?.try_collect().await?;
            Ok::<_, DataFusionError>((cells(&out), text))
        };
        match sent {
            true => SENT.scope(Arc::new(vec![("t".to_string(), table)]), steps).await,
            false => steps.await,
        }
    }

    /// `sql` run over `parts` partitions, as `run_in` in a session of its own.
    async fn run(sql: &str, sizes: &[usize], sent: bool, parts: usize) -> Result<(Vec<String>, String)> {
        let ctx = session(parts, Arc::new(RuntimeEnv::default()));
        run_in(&ctx, sql, sizes, sent).await
    }

    /// `sql` over the sent table in slices gives the rows one partition gives, in the same order, and its plan holds `SlicesExec`
    /// (unless `slices` says it doesn't). Returns the plan.
    async fn in_order(sql: &str, sizes: &[usize], slices: bool) -> String {
        let (sliced, plan) = run(sql, sizes, true, 4).await.unwrap();
        let (one, _) = run(sql, sizes, false, 1).await.unwrap();
        assert_eq!(plan.contains("SlicesExec"), slices, "{sql}:\n{plan}");
        assert_eq!(sliced.len(), one.len(), "{sql}: rows");
        assert!(sliced == one, "{sql}: first difference at {:?}", sliced.iter().zip(&one).position(|(a, b)| a != b));
        plan
    }

    /// Filters and computations over the table, in its order.
    const STEPS: [&str; 4] = [
        "SELECT x, y * 2 FROM t",
        "SELECT x, y FROM t WHERE x % 3 = 0",
        "SELECT unnest([x, x]) FROM t",
        "SELECT x, z FROM (SELECT x, y + 1 AS z FROM t) WHERE z > 5",
    ];

    #[tokio::test(flavor = "multi_thread")]
    async fn steps_over_slices_keep_the_order() {
        for sizes in [&ONE[..], &UNEVEN[..]] {
            for sql in STEPS {
                in_order(sql, sizes, true).await;
            }
            // (a bare table is one partition, in order already: it has no slices to share out)
            in_order("SELECT * FROM t", sizes, false).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn limits_keep_the_order() {
        for sql in [
            "SELECT x, y FROM t WHERE x % 3 = 0 LIMIT 20000",
            "SELECT x, y FROM t WHERE x % 3 = 0 LIMIT 20000 OFFSET 1000",
            "SELECT x * 2 FROM (SELECT * FROM t LIMIT 30000 OFFSET 7)",
            "SELECT x, y FROM (SELECT * FROM t LIMIT 30000) WHERE x % 2 = 0",
        ] {
            in_order(sql, &UNEVEN, true).await;
        }
        for sql in ["SELECT * FROM t LIMIT 5", "SELECT * FROM t LIMIT 5 OFFSET 50000", "SELECT * FROM t LIMIT 0"] {
            in_order(sql, &UNEVEN, false).await; // (some of the table's rows as they lie: nothing to share out)
        }
    }

    /// A step over rows that a LIMIT or an OFFSET leaves out could fail on one, or pay for it: it runs on the rows kept alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_step_runs_on_the_rows_kept_alone() {
        // (the first row skipped, as a header is: cut from the table itself, so the step runs over slices)
        in_order("SELECT x, 10 / x FROM (SELECT x FROM t OFFSET 1)", &UNEVEN, true).await;
        // (10 / 0 on the row after the last one kept, and on the one skipped)
        for sql in ["SELECT x, 10 / (x - 6) FROM t WHERE x > 0 LIMIT 5", "SELECT x, 10 / (x - 1) FROM (SELECT x FROM t WHERE x > 0 OFFSET 1)"] {
            let plan = in_order(sql, &UNEVEN, true).await;
            assert!(plan.starts_with("ProjectionExec"), "{sql}:\n{plan}");
        }
        static ASKED: AtomicUsize = AtomicUsize::new(0);
        /// A function that counts the rows it is asked for, as a call to a model is paid by them.
        #[derive(Debug, PartialEq, Eq, Hash)]
        struct Paid(Signature);
        impl ScalarUDFImpl for Paid {
            fn name(&self) -> &str { "paid" }
            fn signature(&self) -> &Signature { &self.0 }
            fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Int64) }
            fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> { internal_err!("paid runs apart") }
        }
        #[async_trait::async_trait]
        impl AsyncScalarUDFImpl for Paid {
            async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                ASKED.fetch_add(args.number_rows, Ordering::Relaxed);
                Ok(args.args[0].clone())
            }
        }
        let ctx = session(4, Arc::new(RuntimeEnv::default()));
        let paid = Paid(Signature::exact(vec![DataType::Int64], Volatility::Volatile));
        ctx.register_udf(AsyncScalarUDF::new(Arc::new(paid)).into_scalar_udf());
        for (sql, rows, slices) in [
            ("SELECT paid(x) FROM t WHERE x % 3 = 0 LIMIT 5", 5, true),
            ("SELECT paid(x) FROM t LIMIT 5", 5, false),
            ("SELECT paid(x) FROM t", 100_000, true),
        ] {
            ASKED.store(0, Ordering::Relaxed);
            let (out, plan) = run_in(&ctx, sql, &UNEVEN, true).await.unwrap();
            assert_eq!((out.len(), ASKED.load(Ordering::Relaxed), plan.contains("SlicesExec")), (rows, rows, slices), "{sql}:\n{plan}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn heavy_rows_in_one_slice_keep_the_order() {
        let plan = in_order("SELECT x, y FROM t WHERE x >= 90000", &UNEVEN, true).await;
        let lines: Vec<&str> = plan.lines().collect();
        let at = lines.iter().position(|l| l.trim_start().starts_with("SlicesExec")).unwrap();
        assert!(lines[at + 1].trim_start().starts_with("FilterExec"), "{plan}");
        assert!(!plan.contains("RepartitionExec"), "{plan}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn other_plans_stay_as_they_are() {
        for sql in [
            "SELECT x, y FROM t ORDER BY y DESC",
            "SELECT x % 10, count(*) FROM t GROUP BY x % 10",
            "SELECT count(*) FROM t",
            "SELECT a.x FROM t a JOIN t b ON a.x = b.x WHERE a.x < 100",
            "SELECT x FROM t UNION ALL SELECT x FROM t",
            "SELECT x, row_number() OVER () FROM t",
            "SELECT x FROM t WHERE x IN (SELECT x FROM t WHERE x < 10)",
            "SELECT x, (SELECT max(x) FROM t) FROM t",
        ] {
            let (sent, plan) = run(sql, &UNEVEN, true, 4).await.unwrap();
            assert!(!plan.contains("SlicesExec"), "{sql}:\n{plan}");
            let (one, _) = run(sql, &UNEVEN, false, 1).await.unwrap();
            assert_eq!(sent.len(), one.len(), "{sql}: rows");
            if !sql.contains("row_number") {
                let (mut a, mut b) = (sent, one);
                a.sort();
                b.sort();
                assert!(a == b, "{sql}: rows differ");
            }
            let (_, plan) = run(sql, &UNEVEN, false, 4).await.unwrap();
            assert!(!plan.contains("SlicesExec"), "{sql}: no SENT:\n{plan}");
            let (_, plan) = run(sql, &UNEVEN, true, 1).await.unwrap();
            assert!(!plan.contains("SlicesExec"), "{sql}: one partition:\n{plan}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_error_in_a_slice_is_the_querys() {
        let err = run("SELECT 1 / (x - 50000) FROM t", &UNEVEN, true, 4).await.unwrap_err();
        assert!(err.to_string().to_lowercase().contains("zero"), "{err}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_stream_ends_its_slices() {
        let ctx = session(4, Arc::new(RuntimeEnv::default()));
        let table = batches(&ONE);
        ctx.register_table("t", Arc::new(MemTable::try_new(table[0].schema(), vec![table]).unwrap())).unwrap();
        let runtime = tokio::runtime::Handle::current();
        SENT.scope(Arc::new(vec![("t".to_string(), batches(&ONE))]), async {
            let before = runtime.metrics().num_alive_tasks();
            let mut state = ctx.state();
            let logical = state.optimize(&state.create_logical_plan("SELECT x, y * 2 FROM t").await.unwrap()).unwrap();
            keep_order(&mut state, &logical);
            let plan = state.query_planner().create_physical_plan(&logical, &state).await.unwrap();
            assert!(displayable(plan.as_ref()).indent(false).to_string().contains("SlicesExec"));
            let mut stream = execute_stream(plan, state.task_ctx()).unwrap();
            stream.try_next().await.unwrap();
            drop(stream);
            for _ in 0..500 {
                if runtime.metrics().num_alive_tasks() <= before {
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
            panic!("the slices' tasks went on after the stream was dropped");
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_pool_refuses_the_rows_kept_in_order() {
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(GreedyMemoryPool::new(1 << 20))).build_arc().unwrap();
        let ctx = session(4, runtime);
        let err = run_in(&ctx, "SELECT x, repeat('z', 1000) || CAST(x AS VARCHAR) AS s FROM t", &ONE, true).await.unwrap_err();
        assert!(err.to_string().contains("Resources exhausted"), "{err}");
    }
}
