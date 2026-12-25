//! A scan of files finds the rows a join above it keeps by their keys first, where they are few, and unpacks the other
//! columns of those rows alone.
//!
//! A hash join reads its build side whole before a row of the other, and tells that side's scans the keys it has
//! (DataFusion's dynamic filter). A scan skips the files and row groups in whose span of keys none of them is; but keys
//! from all over a table are in every span, and 100 rows joined to 10 million had every column of all 10 million
//! unpacked: 0.3 to 0.5 s and up to 2 CPU-seconds for 100 rows. So had a MERGE of them, an UPDATE … FROM them, and each small
//! change of a table in a view that joins it to a big one.
//!
//! A file's format may filter a scan's rows as it unpacks them (`TableFileFormat::filtering`; Parquet's own filter): the
//! filter's columns first, and of the others the pages with a row it keeps. That is slower where many rows are kept, for a
//! page is then unpacked in bits, so DataFusion's setting for it is off and nothing is to get slower here. `KeysFirst`,
//! planning, gives such a scan both ways of being read. Which one it is, is found as it begins (`Finds`): the build side is
//! read by then, so the rows it has are known (`Counted`), with the key's distinct values the share of the scan's rows they
//! stand for, and the pages of the scan's largest file say what is left to unpack of its columns when that share is kept
//! (`TableFileFormat::left`). At up to `LEFT` of the work it is read by its keys first.
//!
//! Most scans begin once the build side is read, for a join asks its other side for nothing before. One that is read ahead
//! (`EarlyProbes`) waits for it only where the build side reads next to nothing (`SOON`): it would have read a megabyte.
//!
//! No row the join would keep is left out: the filter is the join's own, and the join still looks up each row it gets. A
//! filter that may fail on some row isn't worked out in a scan (`undecided::may_fail`): a condition below the join may be
//! what keeps that row from it. The plan's text is as it was (`shown`). A plan run again from the start, as a recursive
//! query's step is each round, is read as it was.
use crate::file_formats::TableFileFormat;
use crate::optimize::{any_exec, any_value, rows};
use crate::shown::{Runs, ShownExec};
use datafusion::arrow::datatypes::Schema;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::Result;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::{CastExpr, Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::split_conjunction;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, PhysicalExpr, SendableRecordBatchStream};
use futures::channel::oneshot;
use futures::future::{FutureExt, Shared};
use futures::{StreamExt, TryStreamExt};
use std::sync::{Arc, Mutex};
use std::task::Poll;

/// The most that may be left of a read's work for finding its rows by their keys first to be quicker: at up to this it took
/// 0.12 to 0.8 of the time, from a half on up to 1.26 (5 M rows, one number to a long text beside the key, 1 to 250 keys).
pub(crate) const LEFT: f64 = 0.45;

/// The rows of a scan for each it is to keep, at least: with more, every page holds one, and nothing is asked.
pub(crate) const APART: usize = 1_000;

/// The rows of a scan for each its join's build side reads, at least, for the scan to wait for it.
const SOON: usize = 64;

/// A join's build side read to its end: the rows it had. (Dropped before, it says nothing.)
type Told = Shared<oneshot::Receiver<usize>>;

/// A join whose keys may be few, as planning finds it.
struct Asks {
    filter: Arc<DynamicFilterPhysicalExpr>,
    told: Told,
    tells: Option<oneshot::Sender<usize>>, // (taken by its build side, once a scan goes by it)
    reads: Option<usize>,                  // the rows its build side reads, where known
    used: bool,
}

/// A join a scan goes by.
#[derive(Debug)]
struct Few {
    filter: Arc<DynamicFilterPhysicalExpr>,
    told: Told,
    columns: Vec<String>, // its key's, in the scan's files
    distinct: usize,      // the values the scan's rows have of it
    soon: bool,
}

/// A scan, and the same scan finding its rows by its filter's columns first: read as the latter once a join has few keys.
#[derive(Debug)]
struct Finds {
    scan: Arc<dyn ExecutionPlan>,
    first: Arc<dyn ExecutionPlan>,
    format: &'static dyn TableFileFormat,
    by: Vec<Few>,
    found: tokio::sync::OnceCell<bool>, // (its partitions are read one way: they share the files)
}

impl Finds {
    /// Whether the rows to keep are few enough.
    async fn few(&self, ctx: &TaskContext) -> bool {
        let Some(scan) = self.scan.downcast_ref::<DataSourceExec>() else { return false };
        for few in &self.by {
            // (one that isn't read yet, and won't be soon, isn't waited for)
            let told = if few.soon { Some(few.told.clone().await) } else { few.told.clone().now_or_never() };
            let Some(Ok(keys)) = told.filter(|t| t.as_ref().is_ok_and(|&n| n > 0 && n.saturating_mul(APART) <= few.distinct)) else { continue };
            crate::join_filters::complete(&few.filter).await; // (the join says its keys right after it has read them)
            if self.format.left(scan, ctx, &few.columns, keys as f64 / few.distinct as f64).await.is_some_and(|left| left <= LEFT) {
                return true;
            }
        }
        false
    }
}

/// A scan with what it goes by; shared with the streams it gives.
#[derive(Debug)]
struct First(Arc<Finds>);

impl Runs for First {
    /// (A scan changed after planning is read as it is.)
    fn again(&self, _: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(None) }

    fn execute(&self, scan: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let finds = self.0.clone();
        let read = async move {
            let few = *finds.found.get_or_init(|| finds.few(&ctx)).await;
            (if few { &finds.first } else { &finds.scan }).execute(partition, ctx)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(scan.schema(), futures::stream::once(read).try_flatten())))
    }

    fn metrics(&self) -> Option<MetricsSet> { (if self.0.found.get() == Some(&true) { &self.0.first } else { &self.0.scan }).metrics() }
}

/// A join's build side, its rows counted as the join reads them.
#[derive(Debug)]
struct Counted {
    build: Arc<dyn ExecutionPlan>,
    tells: Arc<Mutex<Option<oneshot::Sender<usize>>>>,
}

impl Runs for Counted {
    fn again(&self, build: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(Some(Arc::new(Counted { build: build.clone(), tells: self.tells.clone() }))) }

    fn reset(&self, _: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(None) }

    fn execute(&self, build: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let mut rows = build.execute(partition, ctx)?;
        let mut tells = self.tells.lock().unwrap().take().filter(|_| build.output_partitioning().partition_count() == 1); // (as `kept_keys::Tells`)
        let schema = rows.schema();
        let mut n = 0;
        let counted = futures::stream::poll_fn(move |cx| {
            let got = std::task::ready!(rows.poll_next_unpin(cx));
            match &got {
                Some(Ok(b)) => n += b.num_rows(),
                Some(Err(_)) => tells = None,
                None => _ = tells.take().map(|t| t.send(n)),
            }
            Poll::Ready(got)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, counted)))
    }

    fn metrics(&self) -> Option<MetricsSet> { self.build.metrics() }
}

/// The scans of files below a join read by its keys first, where those turn out few (the module's doc). Last, as
/// `kept_keys::KeysInScan` and where that is: it goes by the filters in the scans.
#[derive(Debug, Default)]
pub struct KeysFirst {
    step: bool,
}

impl KeysFirst {
    pub fn in_step() -> Self { KeysFirst { step: true } }
}

impl crate::optimize::PhysicalLooks for KeysFirst {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> bool {
        config.optimizer.enable_join_dynamic_filter_pushdown && any_exec(plan, &mut |p| p.is::<HashJoinExec>()) && any_exec(plan, &mut |p| p.is::<DataSourceExec>())
    }
}

impl PhysicalOptimizerRule for KeysFirst {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.enable_join_dynamic_filter_pushdown || !self.step && crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        let mut joins = vec![];
        any_exec(&plan, &mut |p| {
            joins.extend(asks(p));
            false
        });
        if joins.is_empty() {
            return Ok(plan);
        }
        crate::optimize::execs_up(plan, &mut |p| {
            if p.is::<DataSourceExec>() {
                return Ok(match finds(&p, &mut joins) {
                    Some(finds) => Transformed::yes(ShownExec::over(p, Some(Arc::new(First(Arc::new(finds)))))),
                    None => Transformed::no(p),
                });
            }
            // (after the scans below it)
            let Some(j) = p.downcast_ref::<HashJoinExec>() else { return Ok(Transformed::no(p)) };
            let id = told(j).and_then(|f| f.expression_id());
            let Some(tells) = joins.iter_mut().find(|a| a.used && a.filter.expression_id() == id).and_then(|a| a.tells.take()) else { return Ok(Transformed::no(p)) };
            let (build, probe) = (j.left().clone(), j.right().clone());
            let counted = Counted { build: build.clone(), tells: Arc::new(Mutex::new(Some(tells))) };
            Ok(Transformed::yes(replace_children_if_necessary(p.clone(), vec![ShownExec::over(build, Some(Arc::new(counted))), probe])?))
        })
        .data()
    }

    fn name(&self) -> &str { "keys_first" }

    fn schema_check(&self) -> bool { true }
}

/// `p` as a join whose keys a scan may go by: one that tells them, all at once.
fn asks(p: &Arc<dyn ExecutionPlan>) -> Option<Asks> {
    let j = p.downcast_ref::<HashJoinExec>().filter(|j| *j.partition_mode() == PartitionMode::CollectLeft)?;
    let filter = told(j)?;
    let (tells, told) = oneshot::channel();
    Some(Asks { filter, told: told.shared(), tells: Some(tells), reads: read(j.left()), used: false })
}

/// The filter `j` tells its other side's scans its keys by.
fn told(j: &HashJoinExec) -> Option<Arc<DynamicFilterPhysicalExpr>> {
    j.dynamic_expressions_produced().into_iter().find_map(|e| Arc::downcast(e as Arc<dyn std::any::Any + Send + Sync>).ok())
}

/// The rows `plan`'s own scans read, where all of them say.
fn read(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    match &plan.children()[..] {
        [] => rows(plan),
        inputs => inputs.iter().try_fold(0usize, |n, c| Some(n.saturating_add(read(c)?))),
    }
}

/// The two ways `plan`, a scan, may be read, where one of `joins` tells it its keys.
fn finds(plan: &Arc<dyn ExecutionPlan>, joins: &mut [Asks]) -> Option<Finds> {
    let scan = plan.downcast_ref::<DataSourceExec>().filter(|_| ShownExec::as_is(plan))?;
    let config = scan.data_source().downcast_ref::<FileScanConfig>().filter(|c| c.limit.is_none())?;
    let filter = config.file_source().filter()?;
    let told: Vec<(&Arc<dyn PhysicalExpr>, usize)> =
        split_conjunction(&filter).into_iter().filter_map(|c| Some((c, joins.iter().position(|a| c.expression_id().is_some_and(|id| a.filter.expression_id() == Some(id)))?))).collect();
    if told.is_empty() {
        return None;
    }
    let (stats, schema) = (config.statistics(), config.file_source().table_schema().table_schema());
    let all = *stats.num_rows.get_value().filter(|&&n| n >= crate::kept_keys::LONG)?;
    if split_conjunction(&filter).into_iter().any(|c| fails(c, schema)) {
        return None;
    }
    let mut by = vec![];
    for (keys, join) in told {
        let distinct = keys.children().into_iter().filter_map(|k| stats.column_statistics.get(column(k, schema)?)?.distinct_count.get_value().copied()).max();
        let Some(distinct) = distinct.filter(|&d| d >= APART) else { continue };
        let mut columns = vec![];
        any_value(keys, &mut |e| {
            columns.extend(e.downcast_ref::<Column>().map(|c| c.name().to_string()));
            false
        });
        let join = &mut joins[join];
        join.used = true;
        let soon = join.reads.is_some_and(|n| n.saturating_mul(SOON) <= all);
        by.push(Few { filter: join.filter.clone(), told: join.told.clone(), columns, distinct, soon });
    }
    if by.is_empty() {
        return None;
    }
    let (format, first) = crate::file_formats::all().find_map(|f| Some((f, f.filtering(scan)?)))?;
    Some(Finds { scan: plan.clone(), first, format, by, found: Default::default() })
}

/// Whether working `e` out may fail on some row: a dynamic filter does where one of its keys may.
fn fails(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    match e.downcast_ref::<DynamicFilterPhysicalExpr>() {
        Some(keys) => keys.children().into_iter().any(|k| crate::undecided::may_fail(k, schema)),
        None => crate::undecided::may_fail(e, schema),
    }
}

/// The column whose values `key` holds, as they are or in a wider type.
fn column(key: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<usize> {
    let key = match key.downcast_ref::<CastExpr>() {
        Some(c) if c.expr().data_type(schema).is_ok_and(|from| crate::casts::widens(&from, c.cast_type())) => c.expr(),
        _ => key,
    };
    key.downcast_ref::<Column>().map(|c| c.index())
}
