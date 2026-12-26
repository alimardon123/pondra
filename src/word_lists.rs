//! A scan of files reads only the rows whose word lists may hold what the scan's filter asks of them.
//!
//! `WHERE c LIKE '%rare%'` over a table whose text column `c` has word lists (`CREATE INDEX … USING gin (c gin_trgm_ops)`) reads
//! each file's lists: for each stretch of its rows, the words the stretch holds (`file_formats::words`), the common words' first (`lists`). A file's answer is the rows
//! whose stretch may hold each word the filter asks: `LIKE`, `ILIKE`, `contains`, `starts_with`, `ends_with`, `regexp_like` and `~`
//! over a plain pattern, with AND, and OR where both sides ask (`ask`). The filter stays above the scan, so this may only leave out
//! rows that can't match.
//!
//! The scan runs as `Asked`: one `DataSourceExec` over the same files, whose source wraps the scan's (`Asking`). Each file's planner
//! (`Morsels`) asks the file's lists and plans the file as the format narrowed to the rows kept (`TableFileFormat::only`), or whole,
//! or not at all. A file under 4 MB, or with no lists in its `RangesOfRows`, is planned as it was. A file whose lists are damaged, or whose segments' rows don't add up to its rows, is read as it was.
//! After four files asked, if more than 3/4 of their rows stayed, no more are asked.
//!
//! What isn't asked: a dynamic filter (a join's), a NOT, a LIKE with NOT. A file read through a `ListingTable` (from before an
//! ADD COLUMN) carries no `RangesOfRows`: it is read whole.
use crate::file_formats::words::{Needle, Segment};
use crate::file_formats::{both, Listed, TableFileFormat};
use crate::nested_rows::ForAll;
use crate::optimize::{any_exec, PhysicalLooks};
use crate::scan::RangesOfRows;
use crate::shown::{Runs, ShownExec};
use datafusion::common::tree_node::{Transformed, TransformedResult};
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
use datafusion::object_store::{path::Path, ObjectStore};
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, LikeExpr, Literal};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion_datasource::morsel::{MorselPlan, MorselPlanner, Morselizer};
use futures::{FutureExt, StreamExt};
use datafusion::functions::string::ends_with::EndsWithFunc;
use std::collections::HashMap;
use std::fmt::Debug;
use tokio::sync::Semaphore;
use std::ops::Range;
use std::sync::{atomic::{AtomicUsize, Ordering}, Arc, Mutex, OnceLock, PoisonError};

/// The least bytes of a file whose lists are read (a test's are all small): a bucket sends a smaller one about as soon as its lists.
const LEAST: u64 = if cfg!(test) { 0 } else { 4 << 20 };

/// The least rows a scan reads of a file whose lists are read: of fewer (another condition left them), the text is read sooner.
const LITTLE: usize = if cfg!(test) { 1 } else { 64 << 10 };

/// Files asked before the rest are read as they are, once more than 3/4 of their rows stayed.
const FEW: usize = 4;

/// What a filter asks of word lists (`ask`): its words, each of a column of the table, and how AND and OR put their answers together.
#[derive(Debug, Default)]
struct Ask {
    words: Vec<Word>,
    how: How,
}

/// What `needle` asks of `column`.
#[derive(Debug)]
struct Word {
    column: String,
    needle: Needle,
}

/// How the answers of an `Ask`'s words, by their places in it, make the whole one.
#[derive(Debug)]
enum How {
    Word(usize),
    All(Vec<How>),
    Any(Vec<How>),
}

impl Default for How {
    fn default() -> Self { How::All(vec![]) }
}

impl How {
    /// The rows of a file of `rows` that may match, where `of` says each word's.
    fn rows(&self, rows: usize, of: &dyn Fn(usize) -> Vec<Range<usize>>) -> Vec<Range<usize>> {
        match self {
            How::Word(i) => of(*i),
            How::All(list) => list.iter().fold(vec![0..rows], |kept, h| both(&kept, &h.rows(rows, of))),
            How::Any(list) => list.iter().fold(vec![], |kept, h| either(&kept, &h.rows(rows, of))),
        }
    }
}

/// What `filter`, a scan's own over its table's columns (`schema`), asks of word lists. None: nothing they can answer.
fn ask(filter: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<Ask> {
    let mut words = vec![];
    let how = asks(filter, schema, &mut words)?;
    Some(Ask { words, how })
}

/// How `e` asks, its words put in `words`. A side of an AND that asks nothing is left out (one is enough); an OR needs both.
fn asks(e: &Arc<dyn PhysicalExpr>, schema: &Schema, words: &mut Vec<Word>) -> Option<How> {
    let mut word = |column, pattern, needle: &dyn Fn(&str) -> Option<Needle>| {
        words.push(word(column, pattern, schema, needle)?);
        Some(How::Word(words.len() - 1))
    };
    if let Some(b) = e.downcast_ref::<BinaryExpr>() {
        return match b.op() {
            Operator::And => {
                let sides: Vec<How> = [b.left(), b.right()].into_iter().filter_map(|s| asks(s, schema, words)).collect();
                (!sides.is_empty()).then_some(How::All(sides))
            }
            Operator::Or => {
                let had = words.len();
                let sides = asks(b.left(), schema, words).and_then(|l| Some(How::Any(vec![l, asks(b.right(), schema, words)?])));
                if sides.is_none() {
                    words.truncate(had); // (the side that did ask is read for nothing)
                }
                sides
            }
            Operator::RegexMatch => word(b.left(), b.right(), &|p| plain(p, false)),
            Operator::RegexIMatch => word(b.left(), b.right(), &|p| plain(p, true)),
            _ => None,
        };
    }
    if let Some(like) = e.downcast_ref::<LikeExpr>() {
        return if like.negated() { None } else { word(like.expr(), like.pattern(), &|p| Needle::like(p, like.case_insensitive())) };
    }
    let f = e.downcast_ref::<ScalarFunctionExpr>()?;
    match f.args() {
        // (a text that ends with one holds it)
        [column, text] if crate::duck_lists::is_contains(f.fun()) || ScalarFunctionExpr::try_downcast_func::<EndsWithFunc>(f).is_some() => word(column, text, &|p| Needle::text(p, false)),
        [column, pattern, flags @ ..] if pondra_base::pg_matches::is_regexp_like(crate::duck_lists::plain(f.fun())) => {
            let fold = match flags {
                [] => false,
                [flags] => match literal_text(flags)? {
                    "" => false,
                    "i" => true,
                    _ => return None,
                },
                _ => return None,
            };
            word(column, pattern, &|p| plain(p, fold))
        }
        _ => None,
    }
}

/// What a regular expression that is plain text asks. None: it is more than that.
fn plain(pattern: &str, fold: bool) -> Option<Needle> { if pattern.contains(|c| "\\.^$|?*+()[]{}".contains(c)) { None } else { Needle::text(pattern, fold) } }

/// The text of a literal, if `e` is one.
fn literal_text(e: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    match e.downcast_ref::<Literal>()?.value() {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// `column` (a text column of the table, a cast between the text types allowed) against a literal `pattern` (not NULL), as `needle`
/// says. A JSON column is text in a file: its lists are not asked.
fn word(column: &Arc<dyn PhysicalExpr>, pattern: &Arc<dyn PhysicalExpr>, schema: &Schema, needle: &dyn Fn(&str) -> Option<Needle>) -> Option<Word> {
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
    Some(Word { column: col.name().to_string(), needle: needle(p)? })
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


/// The rows covered by `ranges`.
fn covered(ranges: &[Range<usize>]) -> usize { ranges.iter().map(|r| r.len()).sum() }

/// Do so many of `rows` rows stay that finding them isn't worth it? (A read of rows here and there costs more a row than one of
/// them all, and leaves DataFusion no row group to rule out as a bound comes.)
fn most(kept: usize, rows: usize) -> bool { 4 * kept > 3 * rows }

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
struct Shared {
    ctx: Mutex<Option<Arc<TaskContext>>>,
    answers: Mutex<HashMap<String, Arc<ForAll<Option<Kept>>>>>,
    asked: AtomicUsize,
    rows: AtomicUsize,
    kept: AtomicUsize,
    decodes: Semaphore,
}

impl Default for Shared {
    fn default() -> Self { Shared { ctx: Default::default(), answers: Default::default(), asked: Default::default(), rows: Default::default(), kept: Default::default(), decodes: Semaphore::new(DECODED) } }
}

impl Shared {
    /// Whether the files asked so far keep so much that no more are asked.
    fn stopped(&self) -> bool {
        let (rows, kept) = (self.rows.load(Ordering::Relaxed), self.kept.load(Ordering::Relaxed));
        self.asked.load(Ordering::Relaxed) >= FEW && most(kept, rows)
    }
}

/// The scan's files' config, if it is a scan of files.
fn config(scan: &Arc<dyn ExecutionPlan>) -> Option<&FileScanConfig> { scan.downcast_ref::<DataSourceExec>()?.data_source().downcast_ref() }

/// The rows of `file` that `ask` leaves, as its lists say, and the format that reads them (`TableFileFormat::words`): every row, where they
/// say nothing. None: it has no lists.
async fn lists(ask: &Arc<Ask>, scan: &Arc<dyn ExecutionPlan>, ctx: &Arc<TaskContext>, file: &PartitionedFile, read: &Count, decodes: &Semaphore) -> Option<Kept> {
    let exec = scan.downcast_ref::<DataSourceExec>()?;
    let store = ctx.runtime_env().object_store(&config(scan)?.object_store_url).ok()?;
    let mut columns: Vec<Lists> = vec![];
    let mut by = None;
    for w in &ask.words {
        if columns.iter().any(|c| c.name == w.column) {
            continue;
        }
        for format in crate::file_formats::all() {
            if let Some(l) = format.words(exec, ctx, file, &w.column).await {
                by.get_or_insert((format, l.rows));
                columns.push(Lists::of(ask, &w.column, l));
                break;
            }
        }
    }
    let (format, rows) = by?;
    let from = Source { store: store.as_ref(), path: &file.object_meta.location, read, decodes };
    let ranges = kept(ask, &mut columns, rows, &from).await.unwrap_or_else(|| vec![0..rows]);
    Some(Kept { format, rows, ranges })
}

/// Where a file's lists are read from, the count of their bytes, and how many are decoded at once in a run (one of a big file's holds tens of MB).
struct Source<'a> {
    store: &'a dyn ObjectStore,
    path: &'a Path,
    read: &'a Count,
    decodes: &'a Semaphore,
}

/// Lists decoded at once in a run of a scan.
const DECODED: usize = 4;

/// The rows of a file of `rows` rows that `ask` leaves. None: every one, for the lists say nothing (one is damaged, or can't be read), or leave
/// most, or the scan reads too few rows to ask for. The common words are asked first, one short read, then two of the lists: where either
/// leaves most of the rows the scan reads, the others aren't read.
async fn kept(ask: &Arc<Ask>, columns: &mut [Lists], rows: usize, from: &Source<'_>) -> Option<Vec<Range<usize>>> {
    let left = columns.first()?.listed.left.clone();
    let of = covered(&left);
    if of < LITTLE {
        return None;
    }
    // (every row, for a word of a column the file has no lists of)
    let mut found: Vec<Vec<Range<usize>>> = ask.words.iter().map(|_| vec![0..rows]).collect();
    let worth = |found: &[Vec<Range<usize>>]| {
        let ranges = ask.how.rows(rows, &|i| found[i].clone());
        (!most(covered(&both(&ranges, &left)), of)).then_some(ranges)
    };
    for c in columns.iter_mut() {
        c.common(ask, from).await?.into_iter().for_each(|(i, ranges)| found[i] = ranges);
    }
    worth(&found)?;
    // (a text that most rows of both have, each in a word of its own, isn't worth the others)
    for c in columns.iter_mut() {
        let ends: Vec<usize> = c.wanted.first().into_iter().chain(c.wanted.last()).copied().collect();
        c.ask(ask, &ends, from).await?;
        for (n, i) in c.words.iter().enumerate() {
            let (kept, of) = c.said.iter().flatten().fold((0, 0), |(kept, of), s| (kept + covered(&s.words[n]), of + s.rows));
            found[*i] = if most(kept, of) { vec![0..rows] } else { vec![] };
        }
    }
    worth(&found)?;
    for c in columns.iter_mut() {
        c.ask(ask, &c.wanted.clone(), from).await?;
        // (a segment not asked keeps its rows)
        let all = c.said.iter().zip(&c.rows).map(|(said, rows)| said.clone().unwrap_or_else(|| Said { rows: *rows, words: c.words.iter().map(|_| vec![0..*rows]).collect() }));
        together(&c.words, all, rows)?.into_iter().for_each(|(i, ranges)| found[i] = ranges);
    }
    worth(&found)
}

/// What a segment says: its rows, and those that each word asked of its column may be in.
#[derive(Clone)]
struct Said {
    rows: usize,
    words: Vec<Vec<Range<usize>>>,
}

/// A column's lists in a file as they are asked.
struct Lists {
    name: String,
    words: Vec<usize>, // which of the ask's words are its, by their places
    listed: Listed,
    rows: Vec<usize>,   // each segment's (`common` says)
    wanted: Vec<usize>, // the segments with rows enough that the scan reads
    bytes: Vec<Option<bytes::Bytes>>, // the segments that came with the common words, till they are decoded
    said: Vec<Option<Said>>,
}

/// A file's lists of fewer bytes in all come with its common words, in one request: sooner than a second one, from a bucket.
const TOGETHER: u64 = 1 << 20;

impl Lists {
    fn of(ask: &Ask, name: &str, listed: Listed) -> Lists {
        let words = (0..ask.words.len()).filter(|i| ask.words[*i].column == name).collect();
        let n = listed.segments.len();
        Lists { name: name.into(), words, listed, rows: vec![], wanted: vec![], bytes: vec![None; n], said: vec![None; n] }
    }

    /// What the file's common words say of each word: some of the rows it is in, maybe not all. (They lie one after another: one short read.)
    async fn common(&mut self, ask: &Ask, from: &Source<'_>) -> Option<Vec<(usize, Vec<Range<usize>>)>> {
        let (places, segments) = (&self.listed.common, &self.listed.segments);
        let start = places.first()?.start;
        let mut read = vec![start..places.last()?.end];
        if segments.iter().map(|s| s.end - s.start).sum::<u64>() <= TOGETHER {
            read.extend(segments.iter().cloned());
        }
        let mut came = from.get(&read).await?.into_iter();
        let bytes = came.next()?;
        self.bytes.iter_mut().zip(came).for_each(|(to, b)| *to = Some(b));
        let said: Vec<Said> = places.iter().map(|p| said(ask, &self.words, &bytes[(p.start - start) as usize..(p.end - start) as usize])).collect::<Option<_>>()?;
        self.rows = said.iter().map(|s| s.rows).collect();
        let mut at = 0;
        for (i, rows) in self.rows.iter().enumerate() {
            // (reading a list costs about what a twentieth of its rows' text does)
            let read = covered(&both(&self.listed.left, std::slice::from_ref(&(at..at + rows))));
            if 8 * read >= *rows {
                self.wanted.push(i);
            }
            at += rows;
        }
        together(&self.words, said, self.listed.rows)
    }

    /// Reads the segments `at` that aren't read yet. None: one is damaged, or can't be read.
    async fn ask(&mut self, ask: &Arc<Ask>, at: &[usize], from: &Source<'_>) -> Option<()> {
        let mut at: Vec<usize> = at.iter().copied().filter(|i| self.said[*i].is_none()).collect();
        at.dedup(); // (a file's one segment is its first and its last)
        let missing: Vec<usize> = at.iter().copied().filter(|i| self.bytes[*i].is_none()).collect();
        let places: Vec<Range<u64>> = missing.iter().map(|i| self.listed.segments[*i].clone()).collect();
        if !places.is_empty() {
            missing.into_iter().zip(from.get(&places).await?).for_each(|(i, b)| self.bytes[i] = Some(b));
        }
        let decoded = at.iter().map(|i| {
            let (bytes, ask, words) = (self.bytes[*i].take(), ask.clone(), self.words.clone());
            async move {
                let _one = from.decodes.acquire().await.ok()?;
                tokio::task::spawn_blocking(move || said(&ask, &words, &bytes?)).await.ok()?
            }
        });
        let decoded: Vec<Option<Said>> = futures::stream::iter(decoded.collect::<Vec<_>>()).buffered(DECODED).collect().await;
        for (i, said) in at.into_iter().zip(decoded) {
            self.said[i] = Some(said?);
        }
        Some(())
    }
}

impl Source<'_> {
    async fn get(&self, places: &[Range<u64>]) -> Option<Vec<bytes::Bytes>> {
        let bytes = self.store.get_ranges(self.path, places).await.ok()?;
        self.read.add(bytes.iter().map(|b| b.len()).sum());
        Some(bytes)
    }
}

/// What the segment `bytes` says of `ask`'s words `words`. None: it is damaged.
fn said(ask: &Ask, words: &[usize], bytes: &[u8]) -> Option<Said> {
    let segment = Segment::of(bytes).ok()?;
    Some(Said { rows: segment.rows(), words: words.iter().map(|i| segment.may(&ask.words[*i].needle)).collect() })
}

/// The rows of the file that each of `words` may be in, as all its segments say. None: they don't say of every row (`rows`), so they say nothing.
fn together(words: &[usize], said: impl IntoIterator<Item = Said>, rows: usize) -> Option<Vec<(usize, Vec<Range<usize>>)>> {
    let (mut out, mut at): (Vec<_>, _) = (words.iter().map(|i| (*i, vec![])).collect(), 0);
    for s in said {
        for ((_, all), ranges) in out.iter_mut().zip(&s.words) {
            all.extend(ranges.iter().map(|r| r.start + at..r.end + at));
        }
        at += s.rows;
    }
    (at == rows).then(|| out.into_iter().map(|(i, ranges)| (i, either(&ranges, &[]))).collect())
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
    read: Count, // (the lists' bytes)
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
                let kept = lists(&parts.ask, &parts.scan, &ctx, &file, &parts.read, &parts.shared.decodes).await;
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
        let listed = file.object_meta.size >= LEAST && file.extension::<RangesOfRows>().is_some_and(|r| !r.words.is_empty());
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
            read: MetricBuilder::new(metrics).counter("word_lists_bytes", partition),
            skipped: MetricBuilder::new(metrics).counter("word_lists_rows_skipped", partition),
        }))))
    }

    fn table_schema(&self) -> &TableSchema { self.inner.table_schema() }
    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> { self.wrap(self.inner.with_batch_size(batch_size)) }
    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> { self.inner.filter() }
    fn reorder_files(&self, files: Vec<PartitionedFile>) -> Vec<PartitionedFile> { self.inner.reorder_files(files) }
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
    /// `scan` run asked, if it is a scan of files, some with word lists, whose own filter (the plan's, which stays above it) asks something of them.
    /// (Which column a file lists is asked as it is read: a renamed one has its old name there.)
    fn of(scan: &Arc<dyn ExecutionPlan>) -> Option<Asked> {
        let files = config(scan).filter(|c| c.limit.is_none())?;
        if !files.file_groups.iter().flat_map(|g| g.iter()).any(|f| f.extension::<RangesOfRows>().is_some_and(|r| !r.words.is_empty())) {
            return None;
        }
        let source = files.file_source();
        let ask = Arc::new(ask(&source.filter()?, source.table_schema().table_schema())?);
        Some(Asked { scan: scan.clone(), ask, shared: Arc::default(), once: OnceLock::new() })
    }

    /// The scan over the same files, whose source asks.
    fn build(&self) -> Result<Arc<dyn ExecutionPlan>> {
        let files = config(&self.scan).ok_or_else(|| datafusion::common::internal_datafusion_err!("word lists: no scan of files"))?;
        let asking: Arc<dyn FileSource> = Arc::new(Asking { inner: files.file_source().clone(), ask: self.ask.clone(), scan: self.scan.clone(), shared: self.shared.clone() });
        Ok(DataSourceExec::from_data_source(FileScanConfigBuilder::from(files.clone()).with_source(asking).build()))
    }
}

impl Runs for Asked {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(Asked::of(plan).map(|a| Arc::new(a) as Arc<dyn Runs>)) }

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
    match Asked::of(scan) {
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
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { any_exec(plan, &mut |p| ShownExec::as_is(p) && Asked::of(p).is_some()) }
}

impl PhysicalOptimizerRule for WordLists {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !self.step && crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        crate::optimize::execs_down(plan, &mut |p| {
            let asked = if ShownExec::as_is(&p) { Asked::of(&p) } else { None };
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
    use datafusion::arrow::datatypes::Field;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::execution::FunctionRegistry;
    use datafusion::physical_expr::expressions::{col, NotExpr};
    use datafusion::prelude::{SessionConfig, SessionContext};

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

    /// What `ask` gives, as it can be compared: each word's column and its needle's Debug (`Needle` has no equality; its Debug is its
    /// shape), and how the words are put together.
    type Shape = Option<(Vec<(String, String)>, String)>;

    fn shown(a: Option<Ask>) -> Shape {
        a.map(|a| (a.words.iter().map(|w| (w.column.clone(), format!("{:?}", w.needle))).collect(), format!("{:?}", a.how)))
    }

    /// The shape of the words `(column, needle)` put together as `how` says (`Word(0)`, `All([…])`, `Any([…])`).
    fn want(words: Vec<(&str, String)>, how: &str) -> Shape {
        Some((words.into_iter().map(|(c, n)| (c.to_string(), n)).collect(), how.to_string()))
    }

    /// The shape of a LIKE or ILIKE (`fold`) needle of `pattern`, and of a `contains` or plain regular expression's, as built here.
    fn like_of(pattern: &str, fold: bool) -> String { format!("{:?}", Needle::like(pattern, fold).expect("a needle")) }
    fn text_of(literal: &str, fold: bool) -> String { format!("{:?}", Needle::text(literal, fold).expect("a needle")) }

    /// The columns the filters are over: two texts, an integer, and a text marked as JSON (its lists are not asked).
    fn schema() -> Schema {
        let json = Field::new("j", DataType::Utf8, true).with_metadata(HashMap::from([(crate::pg_functions::MARK.to_string(), "json".to_string())]));
        Schema::new(vec![Field::new("c", DataType::Utf8, true), Field::new("l", DataType::LargeUtf8, true), Field::new("n", DataType::Int64, true), json])
    }

    fn column(name: &str) -> Arc<dyn PhysicalExpr> { col(name, &schema()).expect("a column of the schema") }

    fn string(s: Option<&str>) -> Arc<dyn PhysicalExpr> { Arc::new(Literal::new(ScalarValue::Utf8(s.map(String::from)))) }

    fn int(v: i64) -> Arc<dyn PhysicalExpr> { Arc::new(Literal::new(ScalarValue::Int64(Some(v)))) }

    fn binary(a: Arc<dyn PhysicalExpr>, op: Operator, b: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> { Arc::new(BinaryExpr::new(a, op, b)) }

    /// `e LIKE pattern` (`NOT LIKE` when `negated`, ILIKE when `fold`).
    fn like(e: Arc<dyn PhysicalExpr>, pattern: Arc<dyn PhysicalExpr>, negated: bool, fold: bool) -> Arc<dyn PhysicalExpr> { Arc::new(LikeExpr::new(negated, fold, e, pattern)) }

    /// `column LIKE pattern` over a column of the schema, the pattern a text (NULL when None).
    fn like_column(name: &str, pattern: Option<&str>, negated: bool, fold: bool) -> Arc<dyn PhysicalExpr> { like(column(name), string(pattern), negated, fold) }

    /// `CAST(column AS to)`, with no options.
    fn cast(name: &str, to: DataType) -> Arc<dyn PhysicalExpr> { Arc::new(CastExpr::new(column(name), to, None)) }

    /// A call of the function `name` of `ctx`'s session (as the engine's SQL plans it), over `args`.
    fn call(ctx: &SessionContext, name: &str, args: Vec<Arc<dyn PhysicalExpr>>) -> Arc<dyn PhysicalExpr> {
        let fun = ctx.udf(name).expect("a function of the session");
        Arc::new(ScalarFunctionExpr::new(name, fun, args, Arc::new(Field::new(name, DataType::Boolean, true)), Arc::new(ConfigOptions::default())))
    }

    /// Each filter the scan's planner gives, with what `ask` must say of it (None: nothing to ask).
    #[test]
    fn what_a_filter_asks() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let (rare, big) = ("%rarewordxyz%", 5);
        let cases: Vec<(&str, Arc<dyn PhysicalExpr>, Shape)> = vec![
            // LIKE and ILIKE, a column each way: a text, a large text
            ("c LIKE '%rarewordxyz%'", like_column("c", Some(rare), false, false), want(vec![("c", like_of(rare, false))], "Word(0)")),
            ("c ILIKE '%RAREWORDXYZ%'", like_column("c", Some("%RAREWORDXYZ%"), false, true), want(vec![("c", like_of("%RAREWORDXYZ%", true))], "Word(0)")),
            ("l LIKE '%rarewordxyz%' (a large text)", like_column("l", Some(rare), false, false), want(vec![("l", like_of(rare, false))], "Word(0)")),
            // what asks nothing: NOT LIKE, a needle too short to list, a NULL pattern, an integer, a JSON text, a pattern that is a column
            ("c NOT LIKE '%rarewordxyz%'", like_column("c", Some(rare), true, false), None),
            ("c LIKE '%ab%' (no word of three)", like_column("c", Some("%ab%"), false, false), None),
            ("c LIKE NULL", like_column("c", None, false, false), None),
            ("n LIKE '%rarewordxyz%' (an integer)", like_column("n", Some(rare), false, false), None),
            ("j LIKE '%rarewordxyz%' (a JSON column)", like_column("j", Some(rare), false, false), None),
            ("c LIKE l (a column as the pattern)", like(column("c"), column("l"), false, false), None),
            ("NOT c LIKE '%rarewordxyz%'", Arc::new(NotExpr::new(like_column("c", Some(rare), false, false))), None),
            // AND: a side that asks nothing is left out; both sides that ask are both kept
            (
                "n > 5 AND c LIKE '%rarewordxyz%'",
                binary(binary(column("n"), Operator::Gt, int(big)), Operator::And, like_column("c", Some(rare), false, false)),
                want(vec![("c", like_of(rare, false))], "All([Word(0)])"),
            ),
            (
                "c LIKE '%rarewordxyz%' AND n > 5",
                binary(like_column("c", Some(rare), false, false), Operator::And, binary(column("n"), Operator::Gt, int(big))),
                want(vec![("c", like_of(rare, false))], "All([Word(0)])"),
            ),
            (
                "c LIKE '%rarewordxyz%' AND l LIKE '%otherword%'",
                binary(like_column("c", Some(rare), false, false), Operator::And, like_column("l", Some("%otherword%"), false, false)),
                want(vec![("c", like_of(rare, false)), ("l", like_of("%otherword%", false))], "All([Word(0), Word(1)])"),
            ),
            // OR: both sides must ask
            (
                "c LIKE '%alphaxx%' OR c LIKE '%betaxx%'",
                binary(like_column("c", Some("%alphaxx%"), false, false), Operator::Or, like_column("c", Some("%betaxx%"), false, false)),
                want(vec![("c", like_of("%alphaxx%", false)), ("c", like_of("%betaxx%", false))], "Any([Word(0), Word(1)])"),
            ),
            (
                "c LIKE '%rarewordxyz%' OR n > 5 (one side asks nothing)",
                binary(like_column("c", Some(rare), false, false), Operator::Or, binary(column("n"), Operator::Gt, int(big))),
                None,
            ),
            // nested: the words of a failed OR are dropped, the AND keeps the rest
            (
                "(c LIKE '%aaaa%' OR c LIKE '%bbbb%') AND l LIKE '%cccc%'",
                binary(
                    binary(like_column("c", Some("%aaaa%"), false, false), Operator::Or, like_column("c", Some("%bbbb%"), false, false)),
                    Operator::And,
                    like_column("l", Some("%cccc%"), false, false),
                ),
                want(vec![("c", like_of("%aaaa%", false)), ("c", like_of("%bbbb%", false)), ("l", like_of("%cccc%", false))], "All([Any([Word(0), Word(1)]), Word(2)])"),
            ),
            (
                "(c LIKE '%aaaa%' OR n > 5) AND l LIKE '%cccc%'",
                binary(
                    binary(like_column("c", Some("%aaaa%"), false, false), Operator::Or, binary(column("n"), Operator::Gt, int(big))),
                    Operator::And,
                    like_column("l", Some("%cccc%"), false, false),
                ),
                want(vec![("l", like_of("%cccc%", false))], "All([Word(0)])"),
            ),
            // a CAST between the text types asks the text's column; a CAST of an integer does not
            ("CAST(c AS LargeUtf8) LIKE '%rarewordxyz%'", like(cast("c", DataType::LargeUtf8), string(Some(rare)), false, false), want(vec![("c", like_of(rare, false))], "Word(0)")),
            ("CAST(n AS VARCHAR) LIKE '%rarewordxyz%'", like(cast("n", DataType::Utf8), string(Some(rare)), false, false), None),
            // `~`: a plain pattern asks, one with a metacharacter does not; `~*` folds
            ("c ~ 'rareword'", binary(column("c"), Operator::RegexMatch, string(Some("rareword"))), want(vec![("c", text_of("rareword", false))], "Word(0)")),
            ("c ~ 'rare.word'", binary(column("c"), Operator::RegexMatch, string(Some("rare.word"))), None),
            ("c ~ '^rareword'", binary(column("c"), Operator::RegexMatch, string(Some("^rareword"))), None),
            ("c ~* 'rareword'", binary(column("c"), Operator::RegexIMatch, string(Some("rareword"))), want(vec![("c", text_of("rareword", true))], "Word(0)")),
            // regexp_like: no flags, '' and 'i' ask; 'x' asks nothing
            ("regexp_like(c, 'rareword')", call(&ctx, "regexp_like", vec![column("c"), string(Some("rareword"))]), want(vec![("c", text_of("rareword", false))], "Word(0)")),
            ("regexp_like(c, 'rareword', '')", call(&ctx, "regexp_like", vec![column("c"), string(Some("rareword")), string(Some(""))]), want(vec![("c", text_of("rareword", false))], "Word(0)")),
            ("regexp_like(c, 'rareword', 'i')", call(&ctx, "regexp_like", vec![column("c"), string(Some("rareword")), string(Some("i"))]), want(vec![("c", text_of("rareword", true))], "Word(0)")),
            ("regexp_like(c, 'rareword', 'x')", call(&ctx, "regexp_like", vec![column("c"), string(Some("rareword")), string(Some("x"))]), None),
            ("regexp_like(c, 'rare.word')", call(&ctx, "regexp_like", vec![column("c"), string(Some("rare.word"))]), None),
            // contains and ends_with: the text is the needle, whole
            ("contains(c, 'rareword')", call(&ctx, "contains", vec![column("c"), string(Some("rareword"))]), want(vec![("c", text_of("rareword", false))], "Word(0)")),
            ("ends_with(c, 'rareword')", call(&ctx, "ends_with", vec![column("c"), string(Some("rareword"))]), want(vec![("c", text_of("rareword", false))], "Word(0)")),
        ];
        // (every case is checked, and the wrong ones are all named together)
        let wrong: Vec<String> = cases
            .into_iter()
            .filter_map(|(label, filter, expected)| {
                let got = shown(ask(&filter, &schema()));
                (got != expected).then(|| format!("{label}: asked {got:?}, want {expected:?}"))
            })
            .collect();
        assert!(wrong.is_empty(), "{} filters ask otherwise:\n{}", wrong.len(), wrong.join("\n"));
    }
}
