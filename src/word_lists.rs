//! A scan of files reads only the rows whose word lists may hold what the scan's filter asks of them.
//!
//! `WHERE c LIKE '%rare%'` over a table whose text column `c` has word lists (`CREATE INDEX … USING gin (c gin_trgm_ops)`) reads
//! each file's lists: for each stretch of its rows, the words the stretch holds (`file_formats::words`). A file's answer is the rows
//! whose stretch may hold each word the filter asks: `LIKE`, `ILIKE`, `contains`, `starts_with`, `ends_with`, `regexp_like` and `~`
//! over a plain pattern, with AND, and OR where both sides ask (`ask`). The filter stays above the scan, so this may only leave out
//! rows that can't match.
//!
//! The scan runs as `Asked`: one `DataSourceExec` over the same files, whose source wraps the scan's (`Asking`). Each file's planner
//! (`Morsels`) asks the file's lists and plans the file as the format narrowed to the rows kept (`TableFileFormat::only`), or whole,
//! or not at all. A file under 1 MB, or with no lists in its `RangesOfRows`, is planned as it was, and so is a file read in part
//! (it has no lists here). A file whose lists are damaged, or whose segments' rows don't add up to its rows, is read as it was.
//! After four files asked, if more than 3/4 of their rows stayed, no more are asked.
//!
//! What isn't asked: a dynamic filter (a join's), a NOT, a LIKE with NOT. A file read through a `ListingTable` (from before an
//! ADD COLUMN) carries no `RangesOfRows`: it is read whole.
use crate::file_formats::words::{Needle, Segment};
use crate::file_formats::{Listed, TableFileFormat};
use crate::nested_rows::ForAll;
use crate::optimize::{any_exec, PhysicalLooks};
use crate::scan::RangesOfRows;
use crate::shown::{Runs, ShownExec};
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::pruning::PrunableStatistics;
use datafusion::common::{Result, ScalarValue};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileOpener, FileScanConfig, FileScanConfigBuilder, FileSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::object_store::ObjectStore;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, LikeExpr, Literal};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion_datasource::morsel::{MorselPlan, MorselPlanner, Morselizer};
use futures::FutureExt;
use std::collections::HashMap;
use std::fmt::Debug;
use std::ops::Range;
use std::sync::{atomic::{AtomicUsize, Ordering}, Arc, Mutex, OnceLock, PoisonError};

/// The least bytes of a file whose lists are read (a test's are all small).
const LEAST: u64 = if cfg!(test) { 0 } else { 1 << 20 };

/// Files asked before the rest are read as they are, once more than 3/4 of their rows stayed.
const FEW: usize = 4;

/// What a filter asks of the word lists of a table's text columns (`ask`).
#[derive(Debug)]
pub enum Ask {
    /// The rows whose stretch may hold what `needle` asks of `column`.
    Word { column: String, needle: Arc<Needle> },
    /// Each of these asks, both: the rows all of them keep.
    All(Vec<Ask>),
    /// One of these asks: the rows any of them keeps.
    Any(Vec<Ask>),
}

impl Ask {
    /// The distinct columns this asks of.
    fn columns(&self) -> Vec<String> {
        fn push(a: &Ask, out: &mut Vec<String>) {
            match a {
                Ask::Word { column, .. } => {
                    if !out.contains(column) {
                        out.push(column.clone());
                    }
                }
                Ask::All(list) | Ask::Any(list) => list.iter().for_each(|a| push(a, out)),
            }
        }
        let mut out = vec![];
        push(self, &mut out);
        out
    }
}

/// What `e`, a filter over a scan whose table has `schema`, asks of word lists. None: it asks nothing the lists can answer, and
/// a side of an AND that can't be asked is left out (one side is enough); an OR needs both.
pub fn ask(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<Ask> {
    if let Some(b) = e.downcast_ref::<BinaryExpr>() {
        return match b.op() {
            Operator::And => {
                let mut asks: Vec<Ask> = [b.left(), b.right()].into_iter().filter_map(|s| ask(s, schema)).collect();
                match asks.len() {
                    0 => None,
                    1 => asks.pop(),
                    _ => Some(Ask::All(asks)),
                }
            }
            Operator::Or => Some(Ask::Any(vec![ask(b.left(), schema)?, ask(b.right(), schema)?])),
            Operator::RegexMatch => regex_word(b.left(), b.right(), false, schema),
            Operator::RegexIMatch => regex_word(b.left(), b.right(), true, schema),
            _ => None,
        };
    }
    if let Some(like) = e.downcast_ref::<LikeExpr>() {
        if like.negated() {
            return None;
        }
        return word(like.expr(), like.pattern(), schema, |p| Needle::like(p, like.case_insensitive()));
    }
    let f = e.downcast_ref::<ScalarFunctionExpr>()?;
    let args = f.args();
    if crate::duck_lists::is_contains(f.fun()) && args.len() == 2 {
        return word(&args[0], &args[1], schema, |p| Needle::text(p, false));
    }
    if ScalarFunctionExpr::try_downcast_func::<datafusion::functions::string::ends_with::EndsWithFunc>(e.as_ref()).is_some() && args.len() == 2 {
        // (a text that ends with `p` holds `p`: the rows that hold it are a superset of the answer)
        return word(&args[0], &args[1], schema, |p| Needle::text(p, false));
    }
    if base_regexp_like(f) && (args.len() == 2 || args.len() == 3) {
        let flags = match args.get(2) {
            None => false,
            Some(flag) => match literal_text(flag)? {
                "" => false,
                "i" => true,
                _ => return None,
            },
        };
        return word(&args[0], &args[1], schema, |p| Needle::text(p, flags));
    }
    None
}

/// Whether `f` is Postgres's `regexp_like` (`pg_matches`).
fn base_regexp_like(f: &ScalarFunctionExpr) -> bool { pondra_base::pg_matches::is_regexp_like(f.fun()) }

/// `column ~ pattern` (or `~*`), over a pattern with no regular expression in it: its text, as a plain word.
fn regex_word(column: &Arc<dyn PhysicalExpr>, pattern: &Arc<dyn PhysicalExpr>, fold: bool, schema: &Schema) -> Option<Ask> {
    word(column, pattern, schema, |p| if p.chars().any(|c| "\\.^$|?*+()[]{}".contains(c)) { None } else { Needle::text(p, fold) })
}

/// The text of a literal, if `e` is one.
fn literal_text(e: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    match e.downcast_ref::<Literal>()?.value() {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// `column` (a text column of the table, a cast between the text types allowed) against a literal `pattern` (not NULL), as `needle`
/// says. A JSON column is text in a file: its lists are not asked.
fn word(column: &Arc<dyn PhysicalExpr>, pattern: &Arc<dyn PhysicalExpr>, schema: &Schema, needle: impl FnOnce(&str) -> Option<Needle>) -> Option<Ask> {
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    let inner = match column.downcast_ref::<CastExpr>() {
        Some(c) if text(c.cast_type()) => c.expr(),
        Some(_) => return None,
        None => column,
    };
    let col = inner.downcast_ref::<Column>()?;
    let field = schema.field_with_name(col.name()).ok()?;
    if !text(field.data_type()) || crate::pg_json_make::is_json_field(field) {
        return None;
    }
    let p = literal_text(pattern)?;
    Some(Ask::Word { column: col.name().to_string(), needle: Arc::new(needle(p)?) })
}

/// The rows of a sorted list of ranges that both `a` and `b` have.
fn both(a: &[Range<usize>], b: &[Range<usize>]) -> Vec<Range<usize>> {
    let (mut out, mut i, mut j) = (vec![], 0, 0);
    while i < a.len() && j < b.len() {
        let (lo, hi) = (a[i].start.max(b[j].start), a[i].end.min(b[j].end));
        if lo < hi {
            out.push(lo..hi);
        }
        if a[i].end < b[j].end {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}

/// The rows of two sorted lists of ranges, either's; touching ones joined.
fn either(a: &[Range<usize>], b: &[Range<usize>]) -> Vec<Range<usize>> {
    let mut all: Vec<Range<usize>> = a.iter().chain(b).filter(|r| !r.is_empty()).cloned().collect();
    all.sort_by_key(|r| r.start);
    let mut out: Vec<Range<usize>> = vec![];
    for r in all {
        match out.last_mut() {
            Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
            _ => out.push(r),
        }
    }
    out
}

/// `ranges`, moved on by `by` rows.
fn moved(ranges: Vec<Range<usize>>, by: usize) -> Vec<Range<usize>> { ranges.into_iter().map(|r| r.start + by..r.end + by).collect() }

/// The rows covered by `ranges`.
fn covered(ranges: &[Range<usize>]) -> usize { ranges.iter().map(|r| r.len()).sum() }

/// One text column's lists in a file: its segments' places in the file's bytes, and those decoded so far, from the first.
#[derive(Default)]
struct Col {
    ranges: Vec<Range<u64>>,
    segs: Vec<Segment>,
}

impl Col {
    fn rows(&self) -> usize { self.segs.iter().map(Segment::rows).sum() }
    fn complete(&self) -> bool { self.segs.len() == self.ranges.len() }
}

/// The rows of a file `ask` may keep, from the lists loaded: a column not listed keeps all, and one whose first segment keeps more
/// than 3/4 of its rows is read as a whole too. A column whose lists are not all loaded is noted in `need` (its rows then keep all).
fn keep(ask: &Ask, cols: &HashMap<String, Col>, rows: usize, need: &mut Vec<String>) -> Vec<Range<usize>> {
    match ask {
        Ask::Word { column, needle } => match cols.get(column) {
            None => vec![0..rows],
            Some(col) => {
                let Some(first) = col.segs.first() else {
                    need.push(column.clone());
                    return vec![0..rows];
                };
                if 4 * covered(&first.may(needle)) > 3 * first.rows() {
                    return vec![0..rows];
                }
                if !col.complete() {
                    need.push(column.clone());
                    return vec![0..rows];
                }
                let (mut out, mut at) = (vec![], 0);
                for s in &col.segs {
                    out = either(&out, &moved(s.may(needle), at));
                    at += s.rows();
                }
                out
            }
        },
        Ask::All(list) => list.iter().fold(vec![0..rows], |acc, a| both(&acc, &keep(a, cols, rows, need))),
        Ask::Any(list) => list.iter().fold(vec![], |acc, a| either(&acc, &keep(a, cols, rows, need))),
    }
}

/// A file's answer: its rows, and the ranges of them the filter may keep (sorted, disjoint), read by `format`.
#[derive(Clone)]
struct Kept {
    format: &'static dyn TableFileFormat,
    rows: usize,
    ranges: Vec<Range<usize>>,
}

impl Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "WordListsRun") }
}

/// The state of one run of a scan: each file's answer once (by path), and how many files were asked, and their rows and kept rows.
#[derive(Default)]
struct Shared {
    ctx: Mutex<Option<Arc<TaskContext>>>,
    answers: Mutex<HashMap<String, Arc<ForAll<Option<Kept>>>>>,
    asked: AtomicUsize,
    rows: AtomicUsize,
    kept: AtomicUsize,
}

impl Shared {
    /// Whether the files asked so far keep so much that no more are asked.
    fn stopped(&self) -> bool {
        let (rows, kept) = (self.rows.load(Ordering::Relaxed), self.kept.load(Ordering::Relaxed));
        self.asked.load(Ordering::Relaxed) >= FEW && 4 * kept > 3 * rows
    }
}

/// The scan's files' config, if it is a scan of files.
fn config(scan: &Arc<dyn ExecutionPlan>) -> Option<&FileScanConfig> { scan.downcast_ref::<DataSourceExec>()?.data_source().downcast_ref() }

/// The rows of `file` the ask may keep, from its lists, read by the formats that have them (`TableFileFormat::words`). None: the file
/// is read as it is.
async fn lists(ask: &Ask, scan: &Arc<dyn ExecutionPlan>, ctx: &Arc<TaskContext>, file: &PartitionedFile) -> Option<Kept> {
    let exec = scan.downcast_ref::<DataSourceExec>()?;
    let store = ctx.runtime_env().object_store(&config(scan)?.object_store_url).ok()?;
    let mut format = None;
    let mut found: Vec<(String, Listed)> = vec![];
    for column in ask.columns() {
        for f in crate::file_formats::all() {
            if let Some(listed) = f.words(exec, ctx, file, &column).await {
                format.get_or_insert(f);
                found.push((column.clone(), listed));
                break;
            }
        }
    }
    let format = format?;
    let rows = found.first()?.1.rows;
    if found.iter().any(|(_, l)| l.rows != rows) {
        return None;
    }
    let mut cols: HashMap<String, Col> = found.into_iter().map(|(name, l)| (name, Col { ranges: l.segments, segs: vec![] })).collect();
    load(&store, file, rows, &mut cols, false).await?;
    let mut need = vec![];
    let first = keep(ask, &cols, rows, &mut need);
    let ranges = if need.is_empty() {
        first
    } else {
        load(&store, file, rows, &mut cols, true).await?;
        for col in cols.values() {
            if col.complete() && col.rows() != rows {
                return None; // (the segments' rows don't add up to the file's)
            }
        }
        need.clear();
        keep(ask, &cols, rows, &mut need)
    };
    let ranges: Vec<Range<usize>> = ranges.into_iter().filter(|r| !r.is_empty() && r.end <= rows).collect();
    Some(Kept { format, rows, ranges: either(&[], &ranges) })
}

/// Loads the lists of `cols` that aren't loaded yet: each column's first segment, or all of them (`all`), read together and decoded
/// off the async threads. None when a read or a decode fails, or a column's segments hold more rows than the file's `rows`.
async fn load(store: &Arc<dyn ObjectStore>, file: &PartitionedFile, rows: usize, cols: &mut HashMap<String, Col>, all: bool) -> Option<()> {
    let mut asks: Vec<(String, Range<u64>)> = vec![];
    for (name, col) in cols.iter() {
        let upto = if all { col.ranges.len() } else { col.ranges.len().min(1) };
        for r in col.ranges.get(col.segs.len()..upto).unwrap_or(&[]) {
            asks.push((name.clone(), r.clone()));
        }
    }
    if asks.is_empty() {
        return Some(());
    }
    let places: Vec<Range<u64>> = asks.iter().map(|(_, r)| r.clone()).collect();
    let bytes = store.get_ranges(&file.object_meta.location, &places).await.ok()?;
    let decoded = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<(String, Segment)>> {
        asks.into_iter().zip(bytes).map(|((name, _), b)| Ok((name, Segment::of(&b)?))).collect()
    })
    .await
    .ok()?
    .ok()?;
    for (name, seg) in decoded {
        cols.get_mut(&name)?.segs.push(seg);
    }
    cols.values().all(|c| c.rows() <= rows).then_some(())
}

/// Whether the filter `predicate` rules `file` out on its statistics (as DataFusion's own file pruning does).
fn pruned(predicate: &Option<Arc<dyn PhysicalExpr>>, schema: &SchemaRef, file: &PartitionedFile) -> bool {
    let (Some(predicate), Some(stats)) = (predicate, file.statistics.as_ref()) else { return false };
    if stats.column_statistics.len() != schema.fields().len() {
        return false;
    }
    let Some(may) = PruningPredicateBuilder::new().with_file_schema(schema.clone()).build(Arc::clone(predicate)) else { return false };
    may.prune(&PrunableStatistics::new(vec![stats.clone()], schema.clone())).ok().is_some_and(|m| m.first() == Some(&false))
}

/// The state every file of one partition's planner shares, with the counters of that partition.
struct Parts {
    inner: Arc<dyn Morselizer>,
    filter: Option<Arc<dyn PhysicalExpr>>,
    schema: SchemaRef,
    ask: Arc<Ask>,
    scan: Arc<dyn ExecutionPlan>,
    shared: Arc<Shared>,
    files: Count,
    skipped: Count,
}

impl Parts {
    /// The answer for `file`, asked once a run: None where it is read as it is.
    async fn answer(self: &Arc<Self>, file: &PartitionedFile) -> Option<Kept> {
        let ctx = self.shared.ctx.lock().unwrap_or_else(PoisonError::into_inner).clone()?;
        let cell = {
            let mut answers = self.shared.answers.lock().unwrap_or_else(PoisonError::into_inner);
            answers.entry(file.object_meta.location.as_ref().to_string()).or_default().clone()
        };
        let parts = self.clone();
        let file = file.clone();
        let work = move || {
            async move {
                let kept = lists(&parts.ask, &parts.scan, &ctx, &file).await;
                if let Some(k) = &kept {
                    let kept_rows = covered(&k.ranges);
                    parts.shared.asked.fetch_add(1, Ordering::Relaxed);
                    parts.shared.rows.fetch_add(k.rows, Ordering::Relaxed);
                    parts.shared.kept.fetch_add(kept_rows, Ordering::Relaxed);
                    parts.files.add(1);
                    parts.skipped.add(k.rows - kept_rows);
                }
                Ok(kept)
            }
            .boxed()
        };
        cell.get(work).await.ok().flatten()
    }
}

/// The planner's own file source's morselizer: each file asked, or planned by the inner one as it is (the module's doc).
pub struct Morsels(Arc<Parts>);

impl Debug for Morsels {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "WordLists") }
}

impl Morselizer for Morsels {
    fn plan_file(&self, file: PartitionedFile) -> Result<Box<dyn MorselPlanner>> {
        let listed = file.range.is_none() && file.object_meta.size >= LEAST && file.extension::<RangesOfRows>().is_some_and(|r| !r.words.is_empty());
        if !listed {
            return self.0.inner.plan_file(file);
        }
        Ok(Box::new(Planner(self.0.clone(), file)))
    }
}

/// A file's planner: its answer, pending until its lists are read (`MorselPlan::with_pending_planner`).
struct Planner(Arc<Parts>, PartitionedFile);

impl Debug for Planner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "WordListsPlanner") }
}

/// A planner for a file with no row left: it plans nothing.
#[derive(Debug)]
struct Nothing;

impl MorselPlanner for Nothing {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> { Ok(None) }
}

impl MorselPlanner for Planner {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        let Planner(parts, file) = *self;
        if pruned(&parts.filter, &parts.schema, &file) || parts.shared.stopped() {
            return parts.inner.plan_file(file)?.plan();
        }
        let mut plan = MorselPlan::new();
        plan.set_pending_planner(async move {
            match parts.answer(&file).await {
                None => parts.inner.plan_file(file),
                Some(k) if k.ranges.is_empty() => Ok(Box::new(Nothing) as Box<dyn MorselPlanner>),
                Some(k) if covered(&k.ranges) == k.rows => parts.inner.plan_file(file),
                Some(k) => match k.format.only(file.clone(), &k.ranges, k.rows) {
                    Some(narrowed) => parts.inner.plan_file(narrowed),
                    None => parts.inner.plan_file(file),
                },
            }
        });
        Ok(Some(plan))
    }
}

/// The source of a scan's files: its own (`inner`) for everything, with `Morsels` in place of its morselizer.
struct Asking {
    inner: Arc<dyn FileSource>,
    ask: Arc<Ask>,
    scan: Arc<dyn ExecutionPlan>,
    shared: Arc<Shared>,
}

impl Debug for Asking {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "WordLists") }
}

impl Asking {
    /// `inner`, as a source of the same kind asking the same.
    fn wrap(&self, inner: Arc<dyn FileSource>) -> Arc<dyn FileSource> { Arc::new(Asking { inner, ask: self.ask.clone(), scan: self.scan.clone(), shared: self.shared.clone() }) }
}

impl FileSource for Asking {
    fn create_file_opener(&self, store: Arc<dyn ObjectStore>, conf: &FileScanConfig, partition: usize) -> Result<Arc<dyn FileOpener>> { self.inner.create_file_opener(store, conf, partition) }

    fn create_morselizer(&self, store: Arc<dyn ObjectStore>, conf: &FileScanConfig, partition: usize) -> Result<Box<dyn Morselizer>> {
        let inner: Arc<dyn Morselizer> = Arc::from(self.inner.create_morselizer(store, conf, partition)?);
        let metrics = self.inner.metrics();
        Ok(Box::new(Morsels(Arc::new(Parts {
            inner,
            filter: self.inner.filter(),
            schema: self.inner.table_schema().table_schema().clone(),
            ask: self.ask.clone(),
            scan: self.scan.clone(),
            shared: self.shared.clone(),
            files: MetricBuilder::new(metrics).counter("word_lists_files", partition),
            skipped: MetricBuilder::new(metrics).counter("word_lists_rows_skipped", partition),
        }))))
    }

    fn table_schema(&self) -> &TableSchema { self.inner.table_schema() }
    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> { self.wrap(self.inner.with_batch_size(batch_size)) }
    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> { self.inner.filter() }
    fn projection(&self) -> Option<&ProjectionExprs> { self.inner.projection() }
    fn metrics(&self) -> &ExecutionPlanMetricsSet { self.inner.metrics() }
    fn file_type(&self) -> &str { self.inner.file_type() }
    fn fmt_extra(&self, t: datafusion::physical_plan::DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result { self.inner.fmt_extra(t, f) }
    fn supports_repartitioning(&self) -> bool { self.inner.supports_repartitioning() }
    fn try_pushdown_projection(&self, projection: &ProjectionExprs) -> Result<Option<Arc<dyn FileSource>>> { Ok(self.inner.try_pushdown_projection(projection)?.map(|inner| self.wrap(inner))) }
    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<datafusion::common::tree_node::TreeNodeRecursion>) -> Result<datafusion::common::tree_node::TreeNodeRecursion> { self.inner.apply_expressions(f) }
}

/// A scan run with its files' word lists asked (the module's doc): shown as the scan, run over the same files.
#[derive(Debug)]
pub struct Asked {
    scan: Arc<dyn ExecutionPlan>,
    ask: Arc<Ask>,
    shared: Arc<Shared>,
    once: OnceLock<Arc<dyn ExecutionPlan>>,
}

impl Asked {
    /// `scan` run asked, if it is a scan of files whose filter asks what the lists of one of its files carry: `above`, the predicate
    /// of the filter over it (`FilterExec`: it stays there), else the scan's own filter.
    fn of(scan: &Arc<dyn ExecutionPlan>, above: Option<&Arc<dyn PhysicalExpr>>) -> Option<Asked> {
        let files = config(scan)?;
        if files.limit.is_some() {
            return None;
        }
        let source = files.file_source();
        let filter = match above {
            Some(predicate) => predicate.clone(),
            None => source.filter()?,
        };
        let ask = Arc::new(ask(&filter, source.table_schema().table_schema())?);
        let columns = ask.columns();
        let listed = files.file_groups.iter().flat_map(|g| g.iter()).any(|f| f.extension::<RangesOfRows>().is_some_and(|r| r.words.iter().any(|w| columns.contains(w))));
        listed.then(|| Asked { scan: scan.clone(), ask, shared: Arc::default(), once: OnceLock::new() })
    }

    /// The scan over the same files, whose source asks.
    fn build(&self) -> Result<Arc<dyn ExecutionPlan>> {
        let files = config(&self.scan).ok_or_else(|| datafusion::common::internal_datafusion_err!("word lists: no scan of files"))?;
        let asking: Arc<dyn FileSource> = Arc::new(Asking { inner: files.file_source().clone(), ask: self.ask.clone(), scan: self.scan.clone(), shared: self.shared.clone() });
        Ok(DataSourceExec::from_data_source(FileScanConfigBuilder::from(files.clone()).with_source(asking).build()))
    }
}

impl Runs for Asked {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(Asked::of(plan, None).map(|a| Arc::new(a) as Arc<dyn Runs>)) }

    /// A fresh run asks again: the answers of the last run are its own.
    fn reset(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { self.again(plan) }

    fn execute(&self, _shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        *self.shared.ctx.lock().unwrap_or_else(PoisonError::into_inner) = Some(ctx.clone());
        let plan = match self.once.get() {
            Some(plan) => plan.clone(),
            None => {
                let built = self.build()?;
                self.once.get_or_init(|| built).clone()
            }
        };
        plan.execute(partition, ctx)
    }

    fn metrics(&self) -> Option<MetricsSet> { self.once.get().and_then(|p| p.metrics()).or_else(|| self.scan.metrics()) }
}

/// `scan`, as it runs when its files' lists may be asked: shown as itself, asked where its filter and files allow (`Asked`).
pub fn over(scan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    match Asked::of(scan, None) {
        Some(asked) => ShownExec::over(scan.clone(), Some(Arc::new(asked))),
        None => scan.clone(),
    }
}

/// The rule (the module's doc): each scan that runs as it is gets `Asked`, in the plan as it is after `best_pages`.
#[derive(Debug)]
pub struct WordLists {
    /// Within a spread step (`spmd::filtered`), where the plan of a step is the rule's own; else the plan's walk skips a spread.
    pub step: bool,
}

impl WordLists {
    /// The rule as a spread step runs it.
    pub fn in_step() -> Self { WordLists { step: true } }
}

impl PhysicalLooks for WordLists {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { any_exec(plan, &mut |p| p.is::<DataSourceExec>()) }
}

impl PhysicalOptimizerRule for WordLists {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !self.step && crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        crate::optimize::execs_down(plan, &mut |p| {
            // (a filter over a scan: its predicate is what the scan asks, and the filter stays where it is)
            if let Some(filter) = p.downcast_ref::<FilterExec>() {
                let child = p.children()[0].clone();
                if child.is::<DataSourceExec>() && ShownExec::as_is(&child) {
                    if let Some(asked) = Asked::of(&child, Some(filter.predicate())) {
                        let child = ShownExec::over(child, Some(Arc::new(asked)));
                        return Ok(Transformed::yes(replace_children_if_necessary(p.clone(), vec![child])?));
                    }
                }
            }
            let asked = if p.is::<DataSourceExec>() && ShownExec::as_is(&p) { Asked::of(&p, None) } else { None };
            Ok(match asked {
                Some(asked) => Transformed::yes(ShownExec::over(p, Some(Arc::new(asked)))),
                None => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str { "word_lists" }

    fn schema_check(&self) -> bool { true }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A bitmap of the rows in `ranges` (of `n`).
    fn bits(ranges: &[Range<usize>], n: usize) -> Vec<bool> { (0..n).map(|i| ranges.iter().any(|r| r.contains(&i))).collect() }

    /// Sorted, disjoint ranges of `n` rows, from a xorshift stream.
    fn random(state: &mut u64, n: usize) -> Vec<Range<usize>> {
        let mut next = || {
            *state ^= *state << 13;
            *state ^= *state >> 7;
            *state ^= *state << 17;
            *state
        };
        let mut out = vec![];
        let mut at = 0;
        while at < n {
            let from = at + (next() as usize % 4);
            let to = (from + 1 + next() as usize % 5).min(n);
            if from < to {
                out.push(from..to);
            }
            at = to + 1;
        }
        out
    }

    /// `both` and `either` are the intersection and the union of the rows, sorted, disjoint and joined where they touch.
    #[test]
    fn both_and_either_are_the_rows_either_holds() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        for _ in 0..500 {
            let n = 60;
            let (a, b) = (random(&mut state, n), random(&mut state, n));
            let (x, y) = (bits(&a, n), bits(&b, n));
            let and = both(&a, &b);
            let or = either(&a, &b);
            assert_eq!(bits(&and, n), (0..n).map(|i| x[i] && y[i]).collect::<Vec<_>>(), "{a:?} {b:?}");
            assert_eq!(bits(&or, n), (0..n).map(|i| x[i] || y[i]).collect::<Vec<_>>(), "{a:?} {b:?}");
            for list in [&and, &or] {
                assert!(list.windows(2).all(|w| w[0].end < w[1].start), "sorted and disjoint: {list:?}");
            }
        }
    }
}
