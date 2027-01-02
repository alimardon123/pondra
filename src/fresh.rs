//! A view's plan over a flush's new rows, made once (`run`). Every flush runs each inline view over
//! the rows it brings, and planning that query was most of what a view cost (a GROUP BY of a
//! flush's 4,000 rows: 0.9 ms planning, 0.4 ms running). So a view that reads nothing but those
//! rows keeps its physical plan, and each flush puts its rows in it (invariant 200). So does one that
//! meets other tables by their keys: their rows are found by those and put in it too (`looked_up`).
use crate::store::Lake;
use anyhow::Result;
use datafusion::arrow::{array::ArrayRef, datatypes::{Fields, Schema, SchemaRef}, record_batch::{RecordBatch, RecordBatchOptions}};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{tree_node::{Transformed, TreeNodeRecursion}, Statistics};
use datafusion::datasource::{memory::MemorySourceConfig, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlan, Volatility};
use datafusion::physical_plan::{execution_plan::*, memory::MemoryStream, ExecutionPlan, Partitioning, PlanProperties, PhysicalExpr};
use datafusion::prelude::SessionContext;
use crate::ledger::{ByteLru, Charged};
use crate::looked_up::{beside, found, met, Found, Met, Table};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

type Plan = (Arc<dyn ExecutionPlan>, Arc<TaskContext>, usize); // (and about the memory it holds: `bytes_of`)

/// What a lake keeps for its flushes (invariant 301): each query's plans over a flush's new rows, kept to run again
/// (`keep`), by `Key`. A cache on the lake's line (`cache`): at most 512 keys
/// and `MOST` bytes, the least recently used going first, and the memory watch takes it back as it takes the others.
pub struct Plans(Kept);

/// Plans kept to run again, by `Key`.
pub(crate) type Kept = Mutex<ByteLru<Key, Planned>>;

/// What is kept of a key: the tables its query reads beside the new rows and how their rows are found (None: they aren't, and it
/// reads the tables, by a plan made at each run), and its plans, each free to run.
pub(crate) struct Planned {
    beside: Arc<Vec<Table>>,
    met: Option<Arc<Vec<Met>>>,
    plans: Vec<Plan>,
}

/// None kept yet, and at most 512 keys and `MOST` bytes ever.
pub(crate) fn kept() -> Kept { Mutex::new(ByteLru::new(MOST).with_count(512)) }

/// A kept plan's key: its kind, query, partitions and the functions' fingerprint, and its rows' fields, compared field by
/// field (`query::Form`: a printed field's metadata comes in an order of its own each time).
type Key = (String, Fields);

/// The most the kept plans hold, a lake's: some 1,000 plans (`SELECT sum(x)`'s is charged 34 KB, most of it its task's table
/// of functions).
const MOST: usize = 32 << 20;

impl crate::lake_state::LakeState for Plans {
    const NAME: &'static str = "fresh";
    const ABOUT: &'static str = "the plans of its views' and feeds' queries over a flush's new rows, kept to run again";
    fn make() -> Self {
        Plans(kept())
    }
    fn cache(self: Arc<Self>) -> Option<Arc<dyn Charged>> {
        Some(self)
    }
}

impl Charged for Plans {
    fn held(&self) -> usize { self.0.held() }
    fn give_back(&self, bytes: usize) -> usize { self.0.give_back(bytes) }
    fn gives_back(&self) -> bool { true }
}

/// `sql` with table `source` standing for just `rows` (as columns `s`), `prepare` given its logical
/// plan first (a row-by-row view carries its ids through it; `kind` names what it does). Another
/// table it reads other than by its key (`looked_up`), or a function that may answer otherwise next
/// time (`now()`), plans it afresh.
pub async fn run(lake: &Lake, source: &str, s: SchemaRef, rows: &[RecordBatch], sql: &str, kind: &str, prepare: impl FnOnce(LogicalPlan) -> Result<LogicalPlan>) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    run_in(&lake.state::<Plans>()?.0, lake, source, (s, rows), sql, kind, prepare).await
}

/// `run`, its plan kept in `plans`.
pub(crate) async fn run_in(plans: &Kept, lake: &Lake, source: &str, (s, rows): (SchemaRef, &[RecordBatch]), sql: &str, kind: &str, prepare: impl FnOnce(LogicalPlan) -> Result<LogicalPlan>) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    // (the rows are converted only in the columns the plan reads: a value that can't be read in a column nobody reads goes
    // unseen. The rows passed their table's rules before (`rules::fit`), so a query that does read it refuses it, as the table would)
    let parts = if rows.iter().map(|b| b.num_rows()).sum::<usize>() < 1 << 17 { 1 } else { lake.partitions() }; // (a flush's rows: one; a view's filling: every core)
    let functions = lake.cat.scan_raw("f/", "f0").await?; // (a function replaced is planned again)
    let key = (format!("{kind}\0{sql}\0{parts}\0{:x}", fingerprint(&functions)), s.fields().clone());
    // (how its query reads the tables beside the rows, from the last time, unless one of them has another shape now)
    let mut known = plans.lock().unwrap().get(&key).map(|p| (p.beside.clone(), p.met.clone()));
    let mut given = None; // (each table's rows: the new ones, and those they meet)
    if let Some((beside, met)) = &known {
        match found(lake, beside, met.as_deref(), rows).await? {
            Found::Rows(rows) => given = Some(rows),
            Found::Unread => {}
            Found::Reshaped => {
                let gone = plans.lock().unwrap().pop(&key);
                drop(gone); // (after the lock)
                known = None;
            }
        }
    }
    if let (Some((beside, met)), Some(given)) = (&known, &given) {
        // (a kept plan is taken out while it runs, so two runs at once never share its operators' state, a window's held
        // rows among it: a run that finds none plans afresh. Taken out here, not cloned: the lock is not held while it runs)
        let taken = plans.lock().unwrap().get_mut(&key).and_then(|p| p.plans.pop());
        if let Some((plan, task, bytes)) = taken {
            let renewed = renew(&plan, given)?;
            let schema = renewed.schema();
            let out = datafusion::physical_plan::collect(renewed, task.clone()).await?;
            keep(plans, key, beside, met, Some((plan, task, bytes))); // (the plan taken out, not the copy that ran: that one holds these rows; a run that failed keeps none)
            return Ok((schema, out));
        }
    }
    #[cfg(test)]
    PLANNED.lock().unwrap().push(format!("{}/{sql}", lake.url));
    // (planned as the node's own work: a view's, a task's or a feed's rows, which read what its definition reads, whoever
    // wrote them; and a plan kept here is taken by every run, so it is one scope's)
    let scope = crate::auth::Principal::node().scope.upkeep();
    let mut ctx = crate::query::session_for(lake, sql, source, None, &scope).await?;
    let tables = match &known {
        Some((beside, _)) => given.is_some().then(|| beside.clone()),
        None if registered(&ctx) == 0 => Some(Default::default()),
        None => beside(lake, sql, source).await?.filter(|t| registered(&ctx) == t.len() && t.iter().all(|t| ctx.table_exist(crate::query::table_ref(&t.name)).unwrap_or(false))).map(Arc::new),
    };
    let mut reads = (Default::default(), None); // (how it reads the tables beside the rows, for the next time)
    if let Some(tables) = tables {
        {
            let state = ctx.state_ref();
            let mut state = state.write();
            state.config_mut().options_mut().execution.target_partitions = parts;
        }
        ctx.register_table(crate::query::table_ref(source), Arc::new(Fresh { table: 0, schema: s.clone() }))?;
        for (i, t) in tables.iter().enumerate() {
            ctx.deregister_table(crate::query::table_ref(&t.name))?;
            ctx.register_table(crate::query::table_ref(&t.name), Arc::new(Fresh { table: i + 1, schema: Arc::new(Schema::new(t.columns.clone())) }))?;
        }
        // (a query that doesn't plan over these columns reads the tables themselves, whose system columns it may name)
        let plan = crate::engine::sql(&ctx, sql).await.ok().map(|q| q.into_unoptimized_plan());
        let (alone, steady) = (tables.is_empty(), plan.as_ref().is_some_and(steady));
        let met = match (&known, &plan) {
            (Some((_, met)), _) => met.clone(),
            (None, None) => None,
            (None, Some(_)) if alone => Some(Default::default()),
            (None, Some(plan)) => met(plan, &tables, &place).filter(|_| steady).map(Arc::new),
        };
        if let (None, Some(met)) = (&given, &met) {
            if let Found::Rows(rows) = found(lake, &tables, Some(met), rows).await? {
                given = Some(rows);
            }
        }
        if let (Some(plan), Some(met), Some(given)) = (plan, &met, &given) {
            let physical = ctx.state().create_physical_plan(&prepare(plan)?).await?;
            let (task, ran) = (ctx.task_ctx(), renew(&physical, given)?);
            let out = datafusion::physical_plan::collect(ran.clone(), task.clone()).await?;
            traced(source, &ran);
            // (a held copy keeps the rows of its first run, which a kept plan would give again: `named_once`)
            if steady && !crate::reuse::holds(&physical) {
                let task = kept_task(&task); // (kept only now that its run succeeded: it holds none of these rows, nor its lake)
                let bytes = bytes_of(&physical, &task);
                keep(plans, key, &tables, &Some(met.clone()), Some((physical, task, bytes)));
            }
            return Ok((ran.schema(), out));
        }
        if met.is_some() {
            reads = (tables, met); // (looked up the next time: these rows were too many, or others were written all the while)
        }
        ctx = crate::query::session_for(lake, sql, source, None, &scope).await?; // (its tables as the lake has them)
    }
    if known.is_none() {
        keep(plans, key, &reads.0, &reads.1, None); // (what it reads is told once)
    }
    ctx.register_table(crate::query::table_ref(source), changed(s.clone(), rows.to_vec()))?;
    let plan = prepare(crate::engine::sql(&ctx, sql).await?.into_unoptimized_plan())?;
    let physical = ctx.state().create_physical_plan(&plan).await?;
    let out = datafusion::physical_plan::collect(physical.clone(), ctx.task_ctx()).await?;
    traced(source, &physical);
    Ok((physical.schema(), out))
}

/// The queries planned here, each `{lake.url}/{sql}`, for the tests that a plan is kept.
#[cfg(test)]
pub(crate) static PLANNED: Mutex<Vec<String>> = Mutex::new(vec![]);

/// Prints a run's operators, where they are asked for (`PONDRA_TRACE_RERUN`).
fn traced(source: &str, plan: &Arc<dyn ExecutionPlan>) {
    if crate::env::is_set("PONDRA_TRACE_RERUN") {
        eprintln!("fresh: {source}\n{}", datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(plan.as_ref()).indent(true));
    }
}

/// The table, by its place among a query's (0: the new rows), that `p` scans.
fn place(p: &LogicalPlan) -> Option<usize> {
    let LogicalPlan::TableScan(s) = p else { return None };
    datafusion::datasource::source_as_provider(&s.source).ok()?.downcast_ref::<Fresh>().map(|f| f.table)
}

/// Keeps how a key's query reads `beside` (`met`), and a plan for its next run, at most 8 a key (writes packed side by side each find one, and plan
/// nothing), charged what its plans hold. (A plan taken out to run leaves its key's charge as it was until it is kept
/// again: a moment's count too high, never too low.)
fn keep(plans: &Kept, key: Key, beside: &Arc<Vec<Table>>, met: &Option<Arc<Vec<Met>>>, plan: Option<Plan>) {
    let gone = {
        let mut plans = plans.lock().unwrap();
        let had = plans.pop(&key).filter(|p| p.beside == *beside);
        let mut of_key = had.unwrap_or_else(|| Planned { beside: beside.clone(), met: met.clone(), plans: vec![] });
        if of_key.plans.len() < 8 {
            of_key.plans.extend(plan);
        }
        let bytes = key.0.len() + beside.iter().map(|t| 128 * (1 + t.columns.len())).sum::<usize>() + of_key.plans.iter().map(|(_, _, b)| b).sum::<usize>();
        plans.put(key, of_key, bytes)
    };
    drop(gone); // (the plans that left, let go of after the lock is)
}

/// About the memory a kept plan holds, to charge it (`Plans`), as `ledger::json_bytes` does for JSON: each operator's own
/// struct and 128 bytes for each of its columns and expressions, and its task's settings and table of functions. Neither
/// exact nor costly: one walk over the plan, when it is first kept.
fn bytes_of(plan: &Arc<dyn ExecutionPlan>, task: &TaskContext) -> usize {
    let mut bytes = 4096 + 64 * task.scalar_functions().len();
    let _ = crate::optimize::execs_seen(plan, &mut |p| {
        bytes += std::mem::size_of_val(p.as_ref()) + 128 * p.schema().fields().len();
        p.apply_expressions(&mut |_| {
            bytes += 128;
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(TreeNodeRecursion::Continue)
    });
    bytes
}

/// `task` as a kept plan runs in it: with only the functions that always answer alike. One that may answer otherwise can
/// hold its lake (`file_read`, `nextval`: `Lake::session_with`), and a kept plan is its lake's state (`Plans`), so the
/// lake would keep itself. (A kept plan calls none of them: `steady`.)
fn kept_task(task: &TaskContext) -> Arc<TaskContext> {
    let scalar = task.scalar_functions().iter().filter(|(_, f)| f.signature().volatility == Volatility::Immutable).map(|(k, f)| (k.clone(), f.clone())).collect();
    let config = task.session_config().clone().with_extension(Arc::new(crate::readings::Reading::none())); // (it reads a flush's rows, no file: its statement's reading ends with it)
    Arc::new(TaskContext::new(task.task_id(), task.session_id(), config, scalar, task.higher_order_functions().clone(),
                              task.aggregate_functions().clone(), task.window_functions().clone(), task.runtime_env()))
}

fn fingerprint(raw: &BTreeMap<String, bytes::Bytes>) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    raw.hash(&mut h);
    h.finish()
}

/// How many tables of the lake, files and attached lakes' tables the session registered. None: the SQL reads the new rows
/// alone (a word that only looks like a table's name plans it afresh every time, which is merely slower).
fn registered(ctx: &SessionContext) -> usize {
    ctx.catalog_names().iter().filter_map(|c| ctx.catalog(c)).map(|c| {
        c.schema_names().iter().filter(|s| *s != "information_schema").filter_map(|s| c.schema(s)).map(|s| s.table_names().len()).sum::<usize>()
    }).sum()
}

/// Every function in it gives the same answer for the same rows: `now()` is folded into the plan
/// as it is made, and a kept plan would keep that time.
fn steady(plan: &LogicalPlan) -> bool {
    let mut changing = |e: &Expr| matches!(e, Expr::ScalarFunction(f) if f.func.signature().volatility != Volatility::Immutable);
    !crate::optimize::any_step(plan, &mut |p| crate::optimize::any_expr(p, &mut changing))
}

/// `plan` over `rows`, each table's: its leaves holding them, every other operator's state reset, as
/// DataFusion runs a recursive query's plan again (`reset_plan_states`).
fn renew(plan: &Arc<dyn ExecutionPlan>, rows: &[Vec<RecordBatch>]) -> Result<Arc<dyn ExecutionPlan>> {
    let renewed = crate::optimize::execs_up(plan.clone(), &mut |p| {
        Ok(Transformed::yes(match p.downcast_ref::<FreshExec>() {
            Some(f) => Arc::new(FreshExec { rows: rows[f.table].clone(), ..f.clone() }),
            None => p.reset_state()?,
        }))
    })?;
    Ok(renewed.data)
}

/// The new rows (0), or those of a table beside them, as a table that holds none yet (`renew`) and reports no statistics: a
/// plan kept for the next flush must not have been made from a count of rows (DataFusion answers `count(*)` from exact ones).
#[derive(Debug)]
struct Fresh {
    table: usize,
    schema: SchemaRef,
}

#[async_trait::async_trait]
impl TableProvider for Fresh {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Temporary }
    async fn scan(&self, _: &dyn Session, projection: Option<&Vec<usize>>, _: &[Expr], _: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let projected = Arc::new(self.schema.project(projection.unwrap_or(&all))?);
        let props = PlanProperties::new(datafusion::physical_expr::EquivalenceProperties::new(projected), Partitioning::UnknownPartitioning(1), EmissionType::Incremental, Boundedness::Bounded);
        Ok(Arc::new(FreshExec { table: self.table, rows: vec![], props: Arc::new(props) }))
    }
}

/// The new rows, as a `MemTable` of them would read (the same plan, exact statistics), for a query that joins them with a
/// table of the lake: that plan is not kept, so its statistics may be the rows' own. Each column a query reads is converted
/// once, and its arrays kept in `read` by the column's place in the schema: a query that reads the rows twice (a self join)
/// reads the same arrays, which `reuse.rs` tells two alike scans by.
#[derive(Debug)]
pub(crate) struct New {
    schema: SchemaRef,
    rows: Vec<RecordBatch>,
    read: Mutex<BTreeMap<usize, Vec<ArrayRef>>>,
    stats: OnceLock<Statistics>, // (asked for many times a plan)
}

/// A change's rows as a table to join with the lake's (`New`).
pub(crate) fn changed(schema: SchemaRef, rows: Vec<RecordBatch>) -> Arc<dyn TableProvider> {
    Arc::new(New { schema, rows, read: Default::default(), stats: OnceLock::new() })
}

#[async_trait::async_trait]
impl TableProvider for New {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Base }
    /// How many its rows are and which columns hold few values, by which the joins are ordered (`optimize::JoinOrder`): without it
    /// a change's joins ran in the order the view was written in, and each flush of TPC-H's lines hashed every customer to
    /// meet a few thousand orders. (With the count alone, new customers met every supplier of their nation first.)
    fn statistics(&self) -> Option<Statistics> { Some(self.stats.get_or_init(|| crate::sketch::statistics(&self.schema, &self.rows)).clone()) }
    async fn scan(&self, _: &dyn Session, projection: Option<&Vec<usize>>, _: &[Expr], _: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let cols = projection.unwrap_or(&all);
        let projected = Arc::new(self.schema.project(cols)?);
        let arrays = { // (the lock is not held past this block: it is taken for the converting only)
            let mut read = self.read.lock().unwrap();
            cols.iter().map(|&i| match read.get(&i) {
                Some(done) => Ok(done.clone()),
                None => {
                    let done = self.convert(i).map_err(external)?;
                    read.insert(i, done.clone());
                    Ok(done)
                }
            }).collect::<datafusion::error::Result<Vec<_>>>()?
        };
        let batches = self.rows.iter().enumerate().map(|(j, b)| {
            let columns = arrays.iter().map(|column| column[j].clone()).collect();
            // (onto no columns the count of the rows is kept, as `count(*)` reads it)
            Ok(RecordBatch::try_new_with_options(projected.clone(), columns, &RecordBatchOptions::new().with_row_count(Some(b.num_rows())))?)
        }).collect::<datafusion::error::Result<Vec<_>>>()?;
        let exec: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(&[batches], projected, None)?;
        Ok(exec)
    }
}

impl New {
    /// Column `i` of each batch, as the table's type for it (`query::conform`, one column at a time).
    fn convert(&self, i: usize) -> Result<Vec<ArrayRef>> {
        let one: SchemaRef = Arc::new(Schema::new(vec![self.schema.field(i).clone()]));
        self.rows.iter().map(|b| Ok(crate::query::conform(b, &one)?.column(0).clone())).collect()
    }
}

/// A conversion's error as a query's: the plan's stream or scan fails with it.
fn external(e: anyhow::Error) -> datafusion::error::DataFusionError { datafusion::error::DataFusionError::External(e.into()) }

#[derive(Debug, Clone)]
struct FreshExec {
    table: usize,
    rows: Vec<RecordBatch>,
    props: Arc<PlanProperties>,
}

impl datafusion::physical_plan::DisplayAs for FreshExec {
    fn fmt_as(&self, _: datafusion::physical_plan::DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "FreshExec") }
}

impl ExecutionPlan for FreshExec {
    fn name(&self) -> &str { "FreshExec" }
    fn properties(&self) -> &Arc<PlanProperties> { &self.props }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![] }
    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>) -> datafusion::error::Result<TreeNodeRecursion> { Ok(TreeNodeRecursion::Continue) }
    fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> { Ok(self) }
    fn execute(&self, _: usize, _: Arc<TaskContext>) -> datafusion::error::Result<SendableRecordBatchStream> {
        // Each row is converted to the columns the plan reads (its own schema), never the others.
        let schema = self.schema();
        let rows = self.rows.iter().map(|b| crate::query::conform(b, &schema).map_err(external)).collect::<datafusion::error::Result<Vec<_>>>()?;
        Ok(Box::pin(MemoryStream::try_new(rows, schema, None)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    /// A plan kept for a lake's flushes is its lake's state, charged to its line, and the lake still goes with its last
    /// handle: what is kept holds none of the functions that hold their lake (`kept_task`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_kept_plan_keeps_not_its_lake() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-fresh-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let s: SchemaRef = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let rows = [RecordBatch::try_new(s.clone(), vec![Arc::new(Int64Array::from(vec![1, 2, 3]))])?];
        let (_, out) = run(&lake, "t", s.clone(), &rows, "SELECT sum(x) AS n FROM t", "", Ok).await?;
        assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        assert_eq!(lake.state::<Plans>()?.0.lock().unwrap().len(), 1, "the plan is kept");
        let charged = lake.ledger().map(|l| l.held_by_name()).unwrap_or_default();
        assert!(charged.iter().any(|(name, bytes)| *name == "fresh" && *bytes > 4096), "the kept plan is charged to the lake's line: {charged:?}");
        lake.cat.close().await?;
        let gone = Arc::downgrade(&lake);
        drop(lake);
        for _ in 0..100 {
            if gone.upgrade().is_none() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(gone.upgrade().is_none(), "the lake is still held");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A kept plan that joins on an aggregate's keys, whose rows a join's keys filter (`keys_below`), filters each run's
    /// rows by that run's keys. It kept the first run's, and a streaming task's second run lost key 2's group.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_kept_plan_filters_by_its_own_runs_keys() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-fresh-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let s: SchemaRef = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("v", DataType::Int64, true)]));
        let rows = |k: [i64; 4], v: [i64; 4]| -> Result<Vec<RecordBatch>> {
            Ok(vec![RecordBatch::try_new(s.clone(), vec![Arc::new(Int64Array::from(k.to_vec())), Arc::new(Int64Array::from(v.to_vec()))])?])
        };
        let sql = "SELECT g.k, g.n FROM (SELECT k FROM t WHERE v > 100) f JOIN (SELECT k, count(*) AS n FROM t GROUP BY k) g ON f.k = g.k";
        let runs = [([1, 2, 3, 1], [500, 0, 0, 0], (1, 2)), ([1, 2, 3, 2], [0, 500, 0, 0], (2, 2)), ([3, 2, 3, 3], [900, 0, 0, 0], (3, 3))];
        for (k, v, (key, n)) in runs {
            let (_, out) = run(&lake, "t", s.clone(), &rows(k, v)?, sql, "", Ok).await?;
            let got: Vec<(i64, i64)> = out.iter().flat_map(|b| {
                let (k, n) = (b.column(0).as_any().downcast_ref::<Int64Array>().unwrap(), b.column(1).as_any().downcast_ref::<Int64Array>().unwrap());
                (0..b.num_rows()).map(|i| (k.value(i), n.value(i))).collect::<Vec<_>>()
            }).collect();
            assert_eq!(got, vec![(key, n)], "the run whose filtered key is {key}");
        }
        let plans = lake.state::<Plans>()?;
        let kept = plans.0.lock().unwrap().iter().flat_map(|(_, p)| p.plans.iter().map(|(plan, _, _)| datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string())).collect::<Vec<_>>();
        assert!(kept.iter().any(|p| p.contains("KeysExec")), "the kept plan has the join's keys filter the grouped rows: {kept:?}");
        lake.cat.close().await?;
        drop(lake);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A plan that holds rows for two steps of it (`named_once`) isn't kept: its next run would give the first run's again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_plan_that_holds_rows_is_planned_each_run() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-fresh-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let s: SchemaRef = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let sql = "SELECT max(q.n) AS n FROM (SELECT o.x, (SELECT max(g.value) FROM generate_series(1, 9) g WHERE g.value <= o.x) AS n FROM (SELECT x FROM t LIMIT 5) o) q";
        for x in [3, 7, 5] {
            let rows = [RecordBatch::try_new(s.clone(), vec![Arc::new(Int64Array::from(vec![x]))])?];
            let (_, out) = run(&lake, "t", s.clone(), &rows, sql, "", Ok).await?;
            assert_eq!(out[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), x);
        }
        assert_eq!(lake.state::<Plans>()?.0.lock().unwrap().len(), 0, "no plan is kept");
        lake.cat.close().await?;
        drop(lake);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// The `run` of `sql` over `rows` (table `t`), its first column's values.
    async fn answer(lake: &Lake, s: &SchemaRef, rows: &[RecordBatch], sql: &str) -> Result<Vec<i64>> {
        let (_, out) = run(lake, "t", s.clone(), rows, sql, "", Ok).await?;
        Ok(out.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()).collect())
    }

    /// A change's joins start from its rows, however the view was written (ADR-101): a hundred lines meet their orders first, and
    /// those their customers, where the view joins every customer to every order and then the lines. But new customers still meet
    /// their orders before the suppliers of their nation, of whom each has eight hundred, as the view says; and so do they where
    /// the customers are a table with a changed row beside it.
    #[tokio::test]
    async fn a_changes_joins_start_from_its_rows() -> Result<()> {
        // (`rows` rows: a number of its own, and one of `of`)
        let table = |names: [&str; 2], rows: i64, of: i64| {
            let s: SchemaRef = Arc::new(Schema::new(names.map(|n| Field::new(n, DataType::Int64, true)).to_vec()));
            let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..rows)), Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i % of)))];
            changed(s.clone(), vec![RecordBatch::try_new(s, columns).unwrap()])
        };
        let by_lines = "SELECT c_nation, sum(l_price) AS s FROM customers JOIN orders ON c_id = o_customer JOIN lines ON l_order = o_id GROUP BY c_nation";
        let by_nation = "SELECT c_nation, count(*) AS n FROM customers JOIN orders ON c_id = o_customer JOIN suppliers ON c_nation = s_nation GROUP BY c_nation";
        for (what, view, first) in [("a hundred lines", by_lines, ["lines", "orders"]), ("customers", by_nation, ["customers", "orders"]), ("a changed customer", by_nation, ["customers", "orders"])] {
            let ctx = crate::engine::session(Default::default(), Default::default());
            let customers = table(["c_id", "c_nation"], 15_000, 25);
            match what {
                "a changed customer" => {
                    let one = ctx.read_table(table(["c_id", "c_nation"], 1, 1))?;
                    ctx.register_table("customers", ctx.read_table(customers)?.union(one)?.into_view())?;
                }
                _ => drop(ctx.register_table("customers", customers)?),
            }
            ctx.register_table("orders", table(["o_id", "o_customer"], 150_000, 15_000))?;
            ctx.register_table("suppliers", table(["s_id", "s_nation"], 20_000, 25))?;
            ctx.register_table("lines", table(["l_order", "l_price"], 100, 100))?;
            let plan = ctx.sql(view).await?.into_optimized_plan()?.display_indent().to_string();
            // (what the lowest join meets: the first two tables, a union's two as one)
            let mut met: Vec<&str> = plan.lines().filter_map(|l| l.trim().strip_prefix("TableScan: ")?.split(' ').next()).map(|t| if t == "?table?" { "customers" } else { t }).collect();
            met.dedup();
            met.truncate(2);
            met.sort();
            assert_eq!(met, first, "{what}: joined first\n{plan}");
        }
        Ok(())
    }

    /// A query converts only the columns its plan reads of the new rows: `v` holds text that can't be read as the table's BIGINT,
    /// so a query that reads `v` is refused, and one that doesn't answers, `count(*)` counting the rows alone or joined with a
    /// table of the lake. A kept plan answers its second run's rows; a self join of the new rows counts its pairs, alone and
    /// beside the lake's table (two scans of the same rows).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_query_converts_only_the_columns_it_reads() -> Result<()> {
        use crate::store::{json, table_key, TableMeta};
        use datafusion::arrow::array::StringArray;
        let dir = std::env::temp_dir().join(format!("pondra-fresh-columns-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "o", r#"{"columns": [["id", "Int64"]]}"#).await?;
        let ctx = lake.session();
        let files = crate::write::write_rows(&lake, &ctx, "o", ctx.sql("SELECT CAST(1 AS BIGINT) AS id UNION ALL SELECT CAST(2 AS BIGINT)").await?, None).await?.files;
        let mut meta = lake.cat.get::<TableMeta>(&table_key("o")).await?.unwrap();
        meta.files.extend(files);
        lake.cat.commit(vec![(table_key("o"), json(&meta))], &[]).await?;
        let s: SchemaRef = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("v", DataType::Int64, true)]));
        let text = |ids: Vec<i64>| -> Result<Vec<RecordBatch>> {
            let v: Vec<String> = ids.iter().map(|i| format!("x{i}")).collect();
            let t = Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("v", DataType::Utf8, true)]);
            Ok(vec![RecordBatch::try_new(Arc::new(t), vec![Arc::new(Int64Array::from(ids)), Arc::new(StringArray::from(v))])?])
        };
        let rows = text(vec![1, 2, 3])?;
        assert_eq!(answer(&lake, &s, &rows, "SELECT count(*) AS n FROM t").await?, vec![3], "count(*) counts the rows");
        assert_eq!(answer(&lake, &s, &rows, "SELECT sum(id) AS n FROM t").await?, vec![6], "a column the plan reads is read");
        assert!(answer(&lake, &s, &rows, "SELECT sum(v) AS n FROM t").await.is_err(), "a text column the plan reads is refused");
        assert_eq!(answer(&lake, &s, &rows, "SELECT count(*) AS n FROM t JOIN o ON t.id = o.id").await?, vec![2], "joined with the lake's table");
        assert_eq!(answer(&lake, &s, &rows, "SELECT count(*) AS n FROM t, o").await?, vec![6], "a join's count(*) counts its rows too");
        assert!(answer(&lake, &s, &rows, "SELECT sum(t.v) AS n FROM t JOIN o ON t.id = o.id").await.is_err(), "refused in a join too");
        assert_eq!(answer(&lake, &s, &text(vec![1, 2, 3, 4, 5])?, "SELECT count(*) AS n FROM t").await?, vec![5], "a kept plan answers the second run's rows");
        let pairs = text(vec![1, 1, 2])?;
        assert_eq!(answer(&lake, &s, &pairs, "SELECT count(*) AS n FROM t a JOIN t b ON a.id = b.id").await?, vec![5], "a self join's pairs");
        assert_eq!(answer(&lake, &s, &pairs, "SELECT count(*) AS n FROM t a JOIN t b ON a.id = b.id, o").await?, vec![10], "a self join beside the lake's table");
        lake.cat.close().await?;
        drop(lake);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
