//! A top N over files reads the best pages of the file it begins with first.
//!
//! `SELECT * FROM logs ORDER BY ts DESC LIMIT 10` over a file of a million rows that isn't in memory yet read all of it: 160 to
//! 250 ms, where DuckDB takes 4. The files come best first already (`hot::TopFirst`), and DataFusion leaves out the files and
//! row groups that the top N's bound, a filter it puts in its scans, rules out. But a file written in bulk is one row group of up
//! to a million rows, and which of its pages to read is settled once, as it is opened: before there is a bound.
//!
//! So each partition reads its first file in two goes. First the pages with the best values of the first key, `ROWS` rows of them.
//! Those rows go up to the sort, which has its bound by then, and what is left of the file is read by it: the pages that may
//! still hold a row it keeps, most often none. Where the keys lie in no order nearly every page may, so a file whose pages
//! say so is read whole, as it was. The other files are read as they were too, from the one queue the partitions share.
//!
//! A filter over the scan hands its rows on 8,192 at a time, or at its input's end. So the goes are the filter's: each is a run of
//! its own, over the pages of that go, and what passes of the first go is with the sort before the next begins.
//!
//! The rows come in another order, and the sort above puts them in theirs. Not for a REAL or DOUBLE key: a page's greatest value
//! says nothing of a NaN.
use crate::file_formats::{Page, Pages, TableFileFormat};
use crate::optimize::any_exec;
use crate::shown::{Runs, ShownExec};
use datafusion::arrow::compute::SortOptions;
use datafusion::common::config::ConfigOptions;
use datafusion::common::pruning::PrunableStatistics;
use datafusion::common::stats::{ColumnStatistics, Precision, Statistics};
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{internal_datafusion_err, internal_err, JoinType, Result, ScalarValue};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::split_conjunction;
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use futures::TryStreamExt;
use std::cmp::Ordering;
use std::sync::{Arc, Mutex};

/// The least bytes of a file worth two goes. (A test's are all small.)
const LEAST: u64 = if cfg!(test) { 0 } else { 4 << 20 };

/// The rows of the first go, and at least those the sort keeps.
const ROWS: usize = if cfg!(test) { 2_000 } else { 32_768 };

/// The rule (the module's doc).
#[derive(Debug)]
pub struct BestPages;

impl crate::optimize::PhysicalLooks for BestPages {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        any_exec(plan, &mut |p| p.downcast_ref::<SortExec>().is_some_and(|s| s.fetch().is_some())) && any_exec(plan, &mut |p| p.is::<DataSourceExec>())
    }
}

impl PhysicalOptimizerRule for BestPages {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.execution.enable_file_stream_work_stealing || crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        crate::optimize::execs_down(plan, &mut |p| {
            let Some(top) = p.downcast_ref::<SortExec>().and_then(Top::of) else { return Ok(Transformed::no(p)) };
            Ok(match under(p.children()[0], &top)? {
                Some(input) => Transformed::yes(replace_children_if_necessary(p.clone(), vec![input])?),
                None => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str { "best_pages" }

    fn schema_check(&self) -> bool { true }
}

/// What a top N asks of its scans: its bound's id, how its first key is sorted, the rows it keeps.
struct Top {
    bound: u64,
    order: SortOptions,
    keeps: usize,
}

impl Top {
    fn of(sort: &SortExec) -> Option<Top> {
        let bound = sort.dynamic_expressions_produced().iter().find_map(|e| e.expression_id())?;
        Some(Top { bound, order: sort.expr().first().options, keeps: sort.fetch()? })
    }
}

/// `plan` with the scans of files that `top`'s bound came down to run this way, through what hands its rows on as they come; None:
/// it has none.
fn under(plan: &Arc<dyn ExecutionPlan>, top: &Top) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(best) = Best::of(plan, top) {
        return Ok(Some(ShownExec::over(plan.clone(), Some(Arc::new(First(Arc::new(best)))))));
    }
    // (the rows of a file that newer ones in the log have changed: few, and what is left goes on as it comes)
    let hides = plan.downcast_ref::<HashJoinExec>().is_some_and(|j| *j.join_type() == JoinType::RightAnti);
    if !(hides || plan.is::<ProjectionExec>() || plan.is::<UnionExec>() || plan.is::<RepartitionExec>() || plan.is::<CoalescePartitionsExec>() || plan.is::<BufferExec>()) {
        return Ok(None);
    }
    let old: Vec<_> = plan.children().into_iter().cloned().collect();
    let new = old.iter().map(|input| if hides && !Arc::ptr_eq(input, &old[1]) { Ok(None) } else { under(input, top) }).collect::<Result<Vec<_>>>()?;
    if new.iter().all(Option::is_none) {
        return Ok(None);
    }
    replace_children_if_necessary(plan.clone(), new.into_iter().zip(old).map(|(new, old)| new.unwrap_or(old)).collect()).map(Some)
}

/// A scan of files read by its best pages first.
#[derive(Debug)]
struct Best {
    scan: Arc<dyn ExecutionPlan>,
    /// The filters and projections over it that run with it, the highest first, and those of each go, whose rows are told together.
    over: Vec<Arc<dyn ExecutionPlan>>,
    ran: Mutex<Vec<Arc<dyn ExecutionPlan>>>,
    key: String,
    order: SortOptions,
    rows: usize, // (of the first go, at least)
    /// The file each partition begins with, the best of all of them; and the others, in the queue the partitions share.
    firsts: Vec<PartitionedFile>,
    others: Option<Arc<dyn ExecutionPlan>>,
}

/// What a partition reads next.
enum Go {
    First,
    Left(PartitionedFile, &'static dyn TableFileFormat, Pages),
    Others,
    End,
}

impl Best {
    fn of(plan: &Arc<dyn ExecutionPlan>, top: &Top) -> Option<Best> {
        let (mut scan, mut over) = (plan, vec![]);
        while scan.is::<FilterExec>() || scan.is::<ProjectionExec>() {
            over.push(scan.clone());
            scan = scan.children().into_iter().next()?;
        }
        let files = config(scan).filter(|c| ShownExec::as_is(scan) && c.limit.is_none() && !c.preserve_order && c.output_ordering.is_empty() && c.output_partitioning.is_none())?;
        let (source, parts) = (files.file_source(), files.file_groups.len());
        let filter = source.filter()?;
        let bound = split_conjunction(&filter).into_iter().find(|c| c.expression_id() == Some(top.bound))?;
        let key = bound.children().first()?.downcast_ref::<Column>()?.name().to_string();
        if source.table_schema().file_schema().field_with_name(&key).ok()?.data_type().is_floating() {
            return None;
        }
        let mut firsts = source.reorder_files(files.file_groups.iter().flat_map(|g| g.iter().cloned()).collect());
        let mut others = firsts.split_off(parts.min(firsts.len()));
        if !firsts.iter().any(|f| f.effective_size() >= LEAST) {
            return None;
        }
        let groups = (0..parts).rev().map(|i| FileGroup::new(others.split_off(i * others.len() / (i + 1)))).collect::<Vec<_>>().into_iter().rev().collect::<Vec<_>>();
        let mut best = Best { scan: scan.clone(), over, ran: Mutex::default(), key, order: top.order, rows: ROWS.max(top.keeps), firsts, others: None };
        if groups.iter().any(|g| !g.is_empty()) {
            best.others = Some(best.read(files, groups).ok()?);
        }
        Some(best)
    }

    /// The scan `files` over `groups` in place of its own files, under what is over it. (It counts its rows where that one does: they
    /// share a source.)
    fn read(&self, files: &FileScanConfig, groups: Vec<FileGroup>) -> Result<Arc<dyn ExecutionPlan>> {
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(FileScanConfigBuilder::from(files.clone()).with_file_groups(groups).build());
        let plan = self.over.iter().rev().try_fold(scan, |input, p| replace_children_if_necessary(p.clone(), vec![input]))?;
        if !self.over.is_empty() {
            self.ran.lock().unwrap().push(plan.clone());
        }
        Ok(plan)
    }

    /// What partition `p` reads at `go`, and what it reads after that.
    async fn next(&self, go: Go, p: usize, ctx: &Arc<TaskContext>) -> Result<Option<(SendableRecordBatchStream, Go)>> {
        let file = match go {
            Go::First => match self.firsts.get(p) {
                Some(file) => Some(self.first(file, ctx).await.unwrap_or_else(|| (file.clone(), Go::Others))),
                None => None,
            },
            Go::Left(file, format, left) => self.left(file, format, left)?.map(|file| (file, Go::Others)),
            Go::Others => None,
            Go::End => return Ok(None),
        };
        if let (Some((file, then)), Some(files)) = (file, config(&self.scan)) {
            return Ok(Some((self.read(files, vec![FileGroup::new(vec![file])])?.execute(0, ctx.clone())?, then)));
        }
        self.others.as_ref().map(|others| Ok((others.execute(p, ctx.clone())?, Go::End))).transpose()
    }

    /// `file`'s best pages, where the rest may not be needed, and what is left for the next go. None: it is read whole.
    async fn first(&self, file: &PartitionedFile, ctx: &Arc<TaskContext>) -> Option<(PartitionedFile, Go)> {
        let scan = self.scan.downcast_ref::<DataSourceExec>().filter(|_| file.effective_size() >= LEAST)?;
        for format in crate::file_formats::all() {
            let Some(Pages { rows, pages }) = format.pages(scan, ctx, file, &self.key).await else { continue };
            let mut pages = self.may(pages)?;
            pages.sort_by(|a, b| order(&ends(a, self.order).0, &ends(b, self.order).0, self.order));
            let mut n = 0; // (of rows the sort takes before its NULLs)
            let best = pages.iter().position(|p| {
                n += p.rows.len() - if self.order.nulls_first { 0 } else { p.nulls };
                n >= self.rows
            })?;
            let left = pages.split_off(best + 1);
            // (the bound is no worse than the worst value of the first go: a page that begins past it goes unread)
            let worst = pages.iter().map(|p| ends(p, self.order).1).max_by(|a, b| order(a, b, self.order))?;
            let may: usize = left.iter().filter(|p| order(&ends(p, self.order).0, &worst, self.order).is_lt()).map(|p| p.rows.len()).sum();
            if left.is_empty() || 2 * may > pages.iter().chain(&left).map(|p| p.rows.len()).sum() {
                return None;
            }
            return Some((only(format, file, &pages, rows)?, Go::Left(file.clone(), format, Pages { rows, pages: left })));
        }
        None
    }

    /// `file` read for those of its pages `left` that may still hold a row the sort keeps. None: none may.
    fn left(&self, file: PartitionedFile, format: &'static dyn TableFileFormat, left: Pages) -> Result<Option<PartitionedFile>> {
        let Some(pages) = self.may(left.pages) else { return internal_err!("a scan of files is another now") };
        if pages.is_empty() {
            return Ok(None);
        }
        only(format, &file, &pages, left.rows).map(Some).ok_or_else(|| internal_datafusion_err!("{} was read by its pages once, and can't be again", file.object_meta.location))
    }

    /// Those of `pages` that may hold a row the scan's filter, with its bound as it is now, lets by.
    fn may(&self, mut pages: Vec<Page>) -> Option<Vec<Page>> {
        let source = config(&self.scan)?.file_source();
        let schema = source.table_schema().table_schema();
        let known = |p: &Page| {
            let mut stats = Statistics::new_unknown(schema);
            stats.num_rows = Precision::Exact(p.rows.len());
            if let Ok(key) = schema.index_of(&self.key) {
                let (min_value, max_value) = (Precision::Exact(p.min.clone()), Precision::Exact(p.max.clone()));
                stats.column_statistics[key] = ColumnStatistics { null_count: Precision::Exact(p.nulls), min_value, max_value, ..ColumnStatistics::new_unknown() };
            }
            Arc::new(stats)
        };
        let may = PruningPredicateBuilder::new().with_file_schema(schema.clone()).build(source.filter()?);
        if let Some(may) = may.and_then(|m| m.prune(&PrunableStatistics::new(pages.iter().map(known).collect(), schema.clone())).ok()) {
            let mut may = may.into_iter();
            pages.retain(|_| may.next().unwrap_or(true));
        }
        Some(pages)
    }
}

/// A scan of files' own config.
fn config(scan: &Arc<dyn ExecutionPlan>) -> Option<&FileScanConfig> { scan.downcast_ref::<DataSourceExec>()?.data_source().downcast_ref() }

/// `file` read for `pages` of it alone; it has `rows` rows.
fn only(format: &dyn TableFileFormat, file: &PartitionedFile, pages: &[Page], rows: usize) -> Option<PartitionedFile> {
    let mut ranges: Vec<_> = pages.iter().map(|p| p.rows.clone()).collect();
    ranges.sort_by_key(|r| r.start);
    format.only(file.clone(), &ranges, rows)
}

/// The best and the worst of a page's values, sorted by `o`: its best is NULL where it has one and those come first. (Where they
/// come last they aren't counted: a top N gets to them after every value.)
fn ends(p: &Page, o: SortOptions) -> (ScalarValue, ScalarValue) {
    let (best, worst) = if o.descending { (&p.max, &p.min) } else { (&p.min, &p.max) };
    (if p.nulls > 0 && o.nulls_first { ScalarValue::Null } else { best.clone() }, worst.clone())
}

/// How `a` and `b` are sorted by `o`.
fn order(a: &ScalarValue, b: &ScalarValue, o: SortOptions) -> Ordering {
    let of = |o: Ordering, turned: bool| if turned { o.reverse() } else { o };
    match (a.is_null(), b.is_null()) {
        (false, false) => of(a.partial_cmp(b).unwrap_or(Ordering::Equal), o.descending),
        (a, b) => of(a.cmp(&b), o.nulls_first), // (false is before true: a NULL last)
    }
}

/// A partition's goes, one after the other: the next is asked for once the rows of the one before are taken.
#[derive(Debug)]
struct First(Arc<Best>);

impl Runs for First {
    /// (A scan changed after planning, or run again from the start, is read as it is.)
    fn again(&self, _: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(None) }

    fn execute(&self, scan: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let best = self.0.clone();
        let goes = futures::stream::try_unfold(Go::First, move |go| {
            let (best, ctx) = (best.clone(), ctx.clone());
            async move { best.next(go, partition, &ctx).await }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(scan.schema(), goes.try_flatten())))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        if self.0.over.is_empty() {
            return self.0.scan.metrics();
        }
        let mut all = MetricsSet::new();
        self.0.ran.lock().unwrap().iter().filter_map(|p| p.metrics()).flatten().for_each(|m| all.push(m));
        Some(all)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sorted(descending: bool, nulls_first: bool) -> SortOptions { SortOptions { descending, nulls_first } }

    /// NULLs come where the sort puts them, whichever way the values go.
    #[test]
    fn a_pages_ends_are_the_sorts() {
        let page = Page { rows: 0..10, min: ScalarValue::from(3i64), max: ScalarValue::from(8i64), nulls: 1 };
        let (three, eight, null) = (ScalarValue::from(3i64), ScalarValue::from(8i64), ScalarValue::Null);
        assert_eq!(ends(&page, sorted(true, false)), (eight.clone(), three.clone()));
        assert_eq!(ends(&page, sorted(true, true)), (null.clone(), three.clone()));
        assert_eq!(ends(&page, sorted(false, false)), (three.clone(), eight.clone()));
        for down in [false, true] {
            assert_eq!(order(&three, &eight, sorted(down, true)), if down { Ordering::Greater } else { Ordering::Less });
            assert_eq!(order(&null, &eight, sorted(down, true)), Ordering::Less);
            assert_eq!(order(&null, &eight, sorted(down, false)), Ordering::Greater);
            assert_eq!(order(&null, &null, sorted(down, false)), Ordering::Equal);
        }
    }
}
