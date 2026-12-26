//! A keyed table's newest rows, read as one scan (ADR-147).
//!
//! A table with a primary key keeps older versions of its rows until a merge drops them: its log holds the last ones that came, and
//! each time the log was put away left a generation of files, which holds a key once. A query reads each key's newest version. That
//! was a query of its own under each: a GROUP BY of the log, the keys of every part but the oldest grouped again, and a join that
//! left those rows out of the parts before. Planning it took more than running most of what is asked of a table, and the log was
//! grouped anew by every query.
//!
//! Here it is a scan (`Newest`), planned as an append table's is (`query::plain_scan`): the log's rows, and the files', those in
//! memory as one read whatever their generation. What a scan leaves out it is told by key (`left_out::LeftOut`): the log's keys,
//! known as it is planned, and those of the newer generations, read once when the first scan runs that needs them, and only where
//! their keys and an older one's overlap.
//!
//! Which of the log's rows are the newest is kept with the log's rows themselves (`Replaced`): for each row the place of the next
//! one of its key. It grows with the log, so a query pays for the rows that came since the last one; and it answers for the log as
//! of any commit, since a row is the newest there when the next of its key came later.
//!
//! For a table whose key is one whole number or date. Another's is read by the query it was (`query::newest_frame`), and so is this
//! one where a run was out of memory and is tried again (`frugal::KeyedByJoin`): a join goes to disk, the keys held here don't.
use crate::hot::{HotFiles, Known};
use crate::kept_keys::told;
use crate::left_out::{whole, Keys, KeysOf, KeysRead, LeftOut};
use crate::log_rows::{Lazy, LogRows};
use crate::query::{Facts, Tail};
use crate::store::{DataFile, Lake, TableMeta};
use crate::unread::Unread;
use anyhow::Result;
use datafusion::arrow::array::{Array, AsArray, BooleanArray, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ScalarValue, Statistics};
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::{DataFusionError, Result as Ran};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlan, TableProviderFilterPushDown};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties};
use futures::{StreamExt, TryFutureExt, TryStreamExt};
use std::collections::{hash_map::Entry, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

/// Which rows of a table's log a later row of their key replaced: kept with the log's rows (`query::Tail`), one for all its copies.
#[derive(Default)]
pub(crate) struct Replaced(Mutex<State>);

#[derive(Default)]
struct State {
    /// For each row, by its place among the log's, the place of the next one of its key; `NONE`: none came yet.
    next: Vec<u32>,
    /// Each key's last row, by its place. (NULL is a key as any other.)
    last: datafusion::common::HashMap<Option<i64>, u32>,
    keys: Option<(usize, Arc<Keys>)>, // (those of the first so many rows)
}

const NONE: u32 = u32::MAX;

impl Replaced {
    /// What a row takes here, about: its place, its key's in the table, and in the list of keys.
    pub(crate) const BYTES: usize = 4 + 32 + Keys::BYTES;

    /// Of the first `upto` rows of a log, `rows` the `had` this node has of it, which are the newest of their `key`, a column's
    /// place; and their keys. (A log only grows: what is noted of its first rows holds for all of its copies, longer or shorter.)
    pub(crate) fn newest(&self, rows: &[RecordBatch], had: usize, key: usize, upto: usize) -> Result<(BooleanBuffer, Arc<Keys>)> {
        let mut s = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let s = &mut *s;
        if had > s.next.len() {
            anyhow::ensure!(had < NONE as usize, "a log of {had} rows");
            for k in keys(rows, key, s.next.len(), had)? {
                let at = s.next.len() as u32;
                if let Some(before) = s.last.insert(k, at) {
                    s.next[before as usize] = at;
                }
                s.next.push(NONE);
            }
        }
        let newest = BooleanBuffer::collect_bool(upto, |i| s.next[i] as usize >= upto);
        let known = s.keys.as_ref().filter(|(of, _)| *of <= upto);
        let known = match known {
            Some((of, known)) if *of == upto => known.clone(),
            known => {
                let more = keys(rows, key, known.map_or(0, |k| k.0), upto)?.into_iter().flatten().collect();
                let all = Arc::new(match known {
                    Some((_, known)) => known.and(more)?,
                    None => Keys::new(more, None)?,
                });
                if s.keys.as_ref().is_none_or(|(of, _)| *of < upto) {
                    s.keys = Some((upto, all.clone()));
                }
                all
            }
        };
        Ok((newest, known))
    }
}

/// The values of column `key` in the rows from place `from` to `to` of `rows`.
fn keys(rows: &[RecordBatch], key: usize, from: usize, to: usize) -> Result<Vec<Option<i64>>> {
    let (mut out, mut at) = (Vec::with_capacity(to - from), 0);
    for b in rows {
        let (first, end) = (from.max(at), to.min(at + b.num_rows()));
        if first < end {
            out.extend(whole(&b.column(key).slice(first - at, end - first))?);
        }
        at += b.num_rows();
    }
    Ok(out)
}

/// A table's log past its files, as a scan of the table reads it.
struct Log {
    tail: Arc<Tail>,
    rows: Vec<RecordBatch>, // (every version)
    bounds: Vec<Option<Lazy>>,
    newest: BooleanBuffer, // (of all of them, one after another)
    keys: Arc<Keys>,
}

/// A keyed table as a statement reads it: each key's newest row, deleted ones among the files' too (`query::live` is asked above).
pub(crate) struct Newest {
    lake: Arc<Lake>,
    name: String,
    meta: TableMeta,
    schema: SchemaRef,
    key: usize,
    facts: Arc<Facts>,
    known: Arc<HashMap<String, Known>>,
    log: Option<Log>,
    generations: Vec<Vec<DataFile>>, // the newest first
    /// What each generation's scans leave out, by the filters on the key they were asked with: every scan of a statement that asks
    /// the same shares it.
    out: Mutex<HashMap<String, Vec<Option<Arc<LeftOut>>>>>,
    /// The log's rows as its scans gave them, by the columns and batches they read: two alike give the same arrays, and are run
    /// once (`reuse`).
    logged: Mutex<HashMap<(Vec<usize>, Option<Vec<bool>>), Vec<RecordBatch>>>,
}

impl std::fmt::Debug for Newest {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Newest({})", self.name) }
}

/// Is a table read so? (One key, of a type looked up by its number; its newest version wins whole; its files are the lake's own.)
pub(crate) fn reads(lake: &Lake, meta: &TableMeta) -> bool {
    let [key] = &meta.key[..] else { return false };
    let whole = || meta.columns().find(|(c, _)| c == key).is_some_and(|(_, t)| crate::answer::dtype(t).is_ok_and(|t| told(&t)));
    meta.merge.is_empty() && meta.order.is_none() && !meta.resets && meta.ext.is_none() && crate::hot::of(lake).on() && whole()
}

impl Newest {
    /// Table `name` with its log up to segment `upto` (`query::tail_bounded`); `meta` has the system columns where they are asked for.
    pub(crate) async fn of(lake: &Lake, name: &str, meta: &TableMeta, facts: Arc<Facts>, upto: Option<u64>) -> Result<Newest> {
        let schema = facts.schema.clone();
        let key = schema.index_of(&meta.key[0])?;
        let log = match crate::query::whole_log(lake, name, meta, upto).await? {
            None => None,
            Some((rows, bounds, tail)) => {
                let upto = rows.iter().map(|b| b.num_rows()).sum();
                let (newest, keys) = tail.newest(key, upto)?;
                Some(Log { tail, rows, bounds, newest, keys })
            }
        };
        let mut by_ord: std::collections::BTreeMap<u64, Vec<DataFile>> = Default::default();
        for f in &meta.files {
            by_ord.entry(f.ord).or_default().push(f.clone());
        }
        let known = crate::hot::each_once(facts.known.clone(), &meta.key[0]);
        Ok(Newest { lake: lake.arc(), name: name.into(), meta: meta.clone(), schema, key, facts, known, log, generations: by_ord.into_values().rev().collect(), out: Default::default(), logged: Default::default() })
    }

    /// One generation's files as a table.
    fn files(&self, generation: &[DataFile]) -> HotFiles { crate::query::hot_files(&self.lake, generation.to_vec(), &self.meta, &self.schema, self.known.clone(), None, vec![]) }

    /// A generation's least and greatest key, where its files say.
    fn ends(&self, generation: &[DataFile]) -> Option<(i64, i64)> {
        use crate::bounds::Ranged;
        let field = self.schema.field(self.key);
        generation.iter().try_fold((i64::MAX, i64::MIN), |ends, f| {
            let (lo, hi) = f.range(field.name(), field.data_type())?;
            let of = |v: ScalarValue| match v {
                ScalarValue::Int16(v) => v.map(i64::from),
                ScalarValue::Int32(v) | ScalarValue::Date32(v) => v.map(i64::from),
                ScalarValue::Int64(v) => v,
                _ => None,
            };
            Some((ends.0.min(of(lo)?), ends.1.max(of(hi)?)))
        })
    }

    /// What each generation's scans leave out for a query with `filters`. Those on the key alone cut the keys read too: a row they
    /// keep has a key they keep.
    async fn left_out(&self, state: &dyn Session, filters: &[Expr]) -> Ran<Vec<Option<Arc<LeftOut>>>> {
        let name = self.schema.field(self.key).name();
        let on_key = |f: &&Expr| {
            let asks = f.column_refs();
            !asks.is_empty() && asks.iter().all(|c| c.name == *name) && !f.is_volatile()
        };
        let filters: Vec<Expr> = filters.iter().filter(on_key).cloned().collect();
        let said = format!("{filters:?}");
        // (keys that weren't read, for want of memory or a request that failed, are read again)
        let known = |said: &str| {
            let mut known = self.out.lock().unwrap_or_else(PoisonError::into_inner);
            known.retain(|_, out| !out.iter().flatten().any(|out| out.failed()));
            known.get(said).cloned()
        };
        if let Some(known) = known(&said) {
            return Ok(known);
        }
        let ends: Vec<_> = self.generations.iter().map(|g| self.ends(g)).collect();
        let meet = |a: Option<(i64, i64)>, b: Option<(i64, i64)>| a.zip(b).is_none_or(|(a, b)| a.0 <= b.1 && b.0 <= a.1);
        let mut read: Vec<Option<KeysOf>> = vec![None; ends.len()];
        let mut out = vec![];
        for (i, own) in ends.iter().enumerate() {
            let mut of = vec![];
            of.extend(self.log.as_ref().filter(|log| own.is_none_or(|ends| log.keys.any_between(ends))).map(|log| KeysOf::Known(log.keys.clone())));
            for (j, newer) in ends[..i].iter().enumerate().filter(|(_, newer)| meet(**newer, *own)) {
                _ = newer;
                if read[j].is_none() {
                    let plan = self.files(&self.generations[j]).scan(state, Some(&vec![self.key]), &filters, None).await?;
                    read[j] = Some(KeysRead::of(plan));
                }
                of.extend(read[j].clone());
            }
            out.push((!of.is_empty()).then(|| Arc::new(LeftOut::of(of))));
        }
        // (another scan of the statement may have been as quick: one of them for all)
        Ok(self.out.lock().unwrap_or_else(PoisonError::into_inner).entry(said).or_insert(out).clone())
    }

    /// The same rows as a query, whose join goes to disk where memory is short: the keys of newer files are held here (`frugal`).
    /// None where there are none.
    pub(crate) fn by_join(&self) -> Result<Option<LogicalPlan>> {
        if self.generations.len() < 2 {
            return Ok(None);
        }
        let (ctx, mut parts) = (self.lake.session(), vec![]);
        if let Some(log) = &self.log {
            let mut at = 0;
            let newest = log.rows.iter().map(|b| {
                at += b.num_rows();
                filter_record_batch(b, &BooleanArray::new(log.newest.slice(at - b.num_rows(), b.num_rows()), None))
            });
            parts.push(ctx.read_table(Arc::new(MemTable::try_new(log.rows[0].schema(), vec![newest.collect::<Result<_, _>>()?])?))?);
        }
        for generation in &self.generations {
            parts.push(ctx.read_table(Arc::new(self.files(generation)))?);
        }
        Ok(Some(crate::query::newest_of(&self.meta, parts)?.into_unoptimized_plan()))
    }

    /// The log's newest rows that are not deleted, of the columns `asked`: those of its batches `filters` don't rule out.
    fn logged(&self, asked: &[usize], filters: &[Expr]) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(log) = &self.log else { return Ok(None) };
        let held = log.rows[0].schema();
        let may = crate::query::held_by_bounds(&log.rows, &log.bounds, filters, &held);
        let mut known = self.logged.lock().unwrap_or_else(PoisonError::into_inner);
        let rows = match known.entry((asked.to_vec(), may)) {
            Entry::Occupied(rows) => rows.get().clone(),
            Entry::Vacant(to) => {
                let rows = log.newest_live(asked, to.key().1.as_deref())?;
                to.insert(rows).clone()
            }
        };
        if rows.is_empty() {
            return Ok(None);
        }
        let projected = Arc::new(held.project(asked)?);
        Ok(Some(LogRows { schema: held, batches: rows, tail: log.tail.clone(), known: self.known.clone() }.read_projected(projected)?))
    }
}

impl Log {
    /// Its newest rows that are not deleted, of the columns `asked` and the batches `may` names (None: all).
    fn newest_live(&self, asked: &[usize], may: Option<&[bool]>) -> Result<Vec<RecordBatch>> {
        let deleted = self.rows[0].schema().index_of("_deleted").ok();
        let (mut at, mut rows) = (0, vec![]);
        for (i, b) in self.rows.iter().enumerate() {
            let mut stay = self.newest.slice(at, b.num_rows());
            at += b.num_rows();
            if may.is_some_and(|may| !may[i]) {
                continue;
            }
            if let Some(gone) = deleted.map(|d| b.column(d).as_boolean()).filter(|d| d.true_count() > 0) {
                let gone = gone.nulls().map_or_else(|| gone.values().clone(), |valid| gone.values() & valid.inner());
                stay = &stay & &!&gone;
            }
            let b = b.project(asked)?;
            match stay.count_set_bits() {
                0 => continue,
                n if n == b.num_rows() => rows.push(b),
                _ => rows.push(filter_record_batch(&b, &BooleanArray::new(stay, None))?),
            }
        }
        Ok(rows)
    }
}

#[async_trait::async_trait]
impl TableProvider for Newest {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Base }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Ran<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()]) // (they choose files and batches; rows are filtered above)
    }

    /// How big it is, about: every version its files hold, and the log's newest.
    fn statistics(&self) -> Option<Statistics> {
        let mut stats = self.facts.count.clone();
        let logged = self.log.as_ref().map_or(0, |log| log.newest.count_set_bits());
        stats.num_rows = Precision::Inexact(stats.num_rows.get_value().map_or(0, |n| *n) + logged);
        Some(stats)
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], _: Option<usize>) -> Ran<Arc<dyn ExecutionPlan>> {
        let asked = projection.cloned().unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let out = self.left_out(state, filters).await?;
        // (a scan that leaves rows out reads their key too: after the columns asked for, where it isn't one)
        let mut read = asked.clone();
        let key = asked.iter().position(|c| *c == self.key).unwrap_or(asked.len());
        if key == asked.len() && out.iter().any(Option::is_some) {
            read.push(self.key);
        }
        let mut parts: Vec<Arc<dyn ExecutionPlan>> = self.logged(&asked, filters).map_err(|e| DataFusionError::External(e.into()))?.into_iter().collect();
        for (generation, out) in self.generations.iter().zip(out) {
            let plan = self.files(generation).scan(state, Some(&read), filters, None).await?;
            let scans = plan.downcast_ref::<UnionExec>().map_or_else(|| vec![plan.clone()], |u| u.inputs().clone());
            for scan in scans.into_iter().filter(|s| !s.is::<EmptyExec>()) {
                parts.push(match &out {
                    Some(out) => match crate::hot::leaving(&scan, key, out) {
                        Some(scan) => scan,
                        None => Arc::new(NewestExec::new(scan, key, out.clone(), asked.len())?),
                    },
                    None if crate::hot::holds(&scan) => scan,
                    None => first_columns(scan, asked.len())?,
                });
            }
        }
        let parts = crate::hot::together(parts, asked.len(), state.config().target_partitions().max(1))?;
        Ok(match parts.is_empty() {
            true => Arc::new(EmptyExec::new(Arc::new(self.schema.project(&asked)?))),
            false => UnionExec::try_new(parts)?,
        })
    }
}

/// The first `keep` columns of `scan`.
fn first_columns(scan: Arc<dyn ExecutionPlan>, keep: usize) -> Ran<Arc<dyn ExecutionPlan>> {
    let schema = scan.schema();
    if schema.fields().len() == keep {
        return Ok(scan);
    }
    let columns = schema.fields()[..keep].iter().enumerate().map(|(i, f)| ProjectionExpr { expr: Arc::new(Column::new(f.name(), i)), alias: f.name().clone() });
    Ok(Arc::new(ProjectionExec::try_new(columns.collect::<Vec<_>>(), scan)?))
}

/// The rows of a scan of files that no newer row of the table replaces, their first columns (`keep`): what a scan of columns held in
/// memory does itself (`hot::leaving`).
#[derive(Debug)]
pub(crate) struct NewestExec {
    input: Arc<dyn ExecutionPlan>,
    key: usize,
    out: Arc<LeftOut>,
    keep: usize,
    props: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl NewestExec {
    fn new(input: Arc<dyn ExecutionPlan>, key: usize, out: Arc<LeftOut>, keep: usize) -> Ran<NewestExec> {
        let schema = input.schema();
        let schema = Arc::new(Schema::new_with_metadata(schema.fields()[..keep].to_vec(), schema.metadata().clone()));
        let props = Arc::new(input.properties().as_ref().clone().with_eq_properties(EquivalenceProperties::new(schema)));
        Ok(NewestExec { input, key, out, keep, props, metrics: ExecutionPlanMetricsSet::new() })
    }
}

impl DisplayAs for NewestExec {
    fn fmt_as(&self, how: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "NewestExec: key={}, newer={}", self.input.schema().field(self.key).name(), self.out.sets())?;
        // (whose keys: two tables may share a file, and `reuse` tells two scans apart by this line)
        if matches!(how, DisplayFormatType::Verbose) { write!(f, ", of={:p}", Arc::as_ptr(&self.out)) } else { Ok(()) }
    }
}

impl ExecutionPlan for NewestExec {
    fn name(&self) -> &str { "NewestExec" }

    fn properties(&self) -> &Arc<PlanProperties> { &self.props }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![&self.input] }

    fn maintains_input_order(&self) -> Vec<bool> { vec![true] }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> { vec![false] }

    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Ran<TreeNodeRecursion>) -> Ran<TreeNodeRecursion> { Ok(TreeNodeRecursion::Continue) }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Ran<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(NewestExec::new(children.swap_remove(0), self.key, self.out.clone(), self.keep)?))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> { vec![ChildStats::At(partition)] }

    fn statistics_from_inputs(&self, input: &[Arc<Statistics>], _: &StatisticsArgs) -> Ran<Arc<Statistics>> {
        let mut stats = input[0].as_ref().clone().to_inexact();
        stats.column_statistics.truncate(self.keep);
        Ok(Arc::new(stats))
    }

    /// (Its columns are its input's first ones, and which rows it leaves out goes by their keys alone: a filter may go before.)
    fn gather_filters_for_pushdown(&self, _: FilterPushdownPhase, filters: Vec<Arc<dyn PhysicalExpr>>, _: &ConfigOptions) -> Ran<FilterDescription> {
        FilterDescription::from_children(filters, &self.children())
    }

    fn cardinality_effect(&self) -> CardinalityEffect { CardinalityEffect::LowerEqual }

    fn metrics(&self) -> Option<MetricsSet> { Some(self.metrics.clone_inner()) }

    fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Ran<SendableRecordBatchStream> {
        let schema = self.schema();
        let (key, out, keep, to) = (self.key, self.out.clone(), (0..self.keep).collect::<Vec<_>>(), schema.clone());
        let time = BaselineMetrics::new(&self.metrics, p);
        let ready = out.ready(&ctx);
        let rows = self.input.execute(p, ctx)?;
        let cut = async move {
            if let Some(ready) = ready {
                ready.await?;
            }
            Ok::<_, DataFusionError>(rows.map(move |b| {
                let _time = time.elapsed_compute().timer();
                let b = Unread::from(b?);
                let stay = out.scanned(&b.cells[key], None)?;
                let b = b.kept(stay, Some(&keep))?.whole(&to)?;
                time.record_output(b.num_rows());
                Ok(b)
            }).try_filter(|b| std::future::ready(b.num_rows() > 0)))
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, cut.try_flatten_stream())))
    }
}

#[cfg(all(test, feature = "doors"))]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array};

    /// As a log grows, asked now and then and as of any row of it, those rows are the newest that no later one has the key of; and
    /// the keys are all those rows' keys.
    #[test]
    fn the_newest_rows_of_a_log_are_known_as_it_grows() {
        let mut dice = 11u64;
        let mut next = |n: u64| {
            dice = dice.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (dice >> 33) % n
        };
        let all: Vec<Option<i64>> = (0..5000).map(|i| (next(50) > 0).then(|| if i % 3 == 0 { i as i64 - 2500 } else { next(700) as i64 })).collect();
        let kept = Replaced::default();
        for (had, cut) in [(0, 1), (1, 1), (700, 64), (300, 100), (2100, 64), (5000, 1000)] {
            let rows: Vec<RecordBatch> = all[..had].chunks(cut).map(|c| RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(c.to_vec())) as ArrayRef)]).unwrap()).collect();
            for upto in [had, had / 2, had, had.saturating_sub(1), 0, had / 3] {
                let (newest, keys) = kept.newest(&rows, had, 0, upto).unwrap();
                let want: Vec<bool> = (0..upto).map(|i| !all[i + 1..upto].contains(&all[i])).collect();
                assert_eq!(newest.iter().collect::<Vec<_>>(), want, "{upto} of {had} rows");
                let mut own: Vec<i64> = all[..upto].iter().flatten().copied().collect();
                own.sort();
                own.dedup();
                assert_eq!(*keys, own, "the keys of {upto} of {had} rows");
            }
        }
    }
}
