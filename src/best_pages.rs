//! A top N over files reads the best pages of the best file first.
//!
//! `SELECT * FROM logs ORDER BY ts DESC LIMIT 10` over a file of a million rows that isn't in memory yet read all of it: 160 to
//! 250 ms, where DuckDB takes 4. The files come best first already (`hot::TopFirst`), and DataFusion leaves out the files, row
//! groups and pages that the top N's bound, a filter it puts in its scans, rules out. But it settles which as a file is opened:
//! the first ones are opened before there is a bound, and a file written in bulk may have a million rows.
//!
//! So the sort runs twice. First over the pages with the best values of its first key alone, `ROWS` rows of them, through the
//! steps between it and the scan (filters, projections, the join that hides what newer rows in the log changed): each of those
//! says of every row by itself whether it stays, so the rows may come in two parts. Its N rows give the bound. Then the sort
//! runs as planned over all the rest, which most often is nothing: every page and file is past the bound. The N rows and what
//! the second run found are sorted once more.
//!
//! Where the keys lie in no order nearly every page may hold a row to keep: a file whose pages say so is read as it was, in one
//! run. Not for a REAL or DOUBLE key: a page's greatest value says nothing of a NaN.
use crate::few_groups::Rest;
use crate::file_formats::{Page, Pages, TableFileFormat};
use crate::nested_rows::ForAll;
use crate::newest::NewestExec;
use crate::optimize::any_exec;
use crate::shown::{Runs, ShownExec};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::SortOptions;
use datafusion::common::config::ConfigOptions;
use datafusion::common::pruning::PrunableStatistics;
use datafusion::common::stats::{ColumnStatistics, Precision, Statistics};
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{internal_datafusion_err, JoinType, Result, ScalarValue};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::split_conjunction;
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::{Metric, MetricValue, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{collect, ExecutionPlan, PhysicalExpr, SendableRecordBatchStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::cmp::Ordering;
use std::sync::{Arc, OnceLock};

/// The least bytes of a scan worth two runs, unless it has eight times the rows of the first. (A test's are all small.)
const LEAST: u64 = if cfg!(test) { 0 } else { 4 << 20 };

/// The rows of the first run, and the most of a top N that has one; and the bytes of them in the file, where its rows are wide.
const ROWS: usize = if cfg!(test) { 3_000 } else { 32_768 };
const BYTES: u64 = 16 << 20;

/// The rule (the module's doc).
#[derive(Debug)]
pub struct BestPages;

impl crate::optimize::PhysicalLooks for BestPages {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        any_exec(plan, &mut |p| p.downcast_ref::<SortExec>().is_some_and(|s| s.fetch().is_some())) && any_exec(plan, &mut |p| p.is::<DataSourceExec>())
    }
}

impl PhysicalOptimizerRule for BestPages {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        crate::optimize::execs_down(plan, &mut |p| {
            Ok(match Best::of(&p) {
                Some(best) => {
                    let best = Arc::new(best);
                    let left = ShownExec::over(best.scan.clone(), Some(Arc::new(Left(best.clone(), OnceLock::new()))));
                    let sort = replace_children_if_necessary(p.clone(), vec![swapped(p.children()[0], &best.way, &left, false)?])?;
                    Transformed::yes(ShownExec::over(sort.clone(), Some(Arc::new(Twice { best, sort, rows: ForAll::default(), last: Arc::default() }))))
                }
                None => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str { "best_pages" }

    fn schema_check(&self) -> bool { true }
}

/// The way down from `plan` to a scan of files `asked` takes, a child's place a step, through what says of each row by itself
/// whether it stays, and what it becomes.
fn way<T>(plan: &Arc<dyn ExecutionPlan>, asked: &dyn Fn(&Arc<dyn ExecutionPlan>) -> Option<T>) -> Option<(Vec<usize>, T)> {
    if let Some(found) = asked(plan) {
        return Some((vec![], found));
    }
    // (a join that hides the rows of a file that newer ones in the log have changed, which it holds, once for both runs; a keyed
    // table's scan leaves them out itself, `NewestExec`)
    let hides = |j: &HashJoinExec| *j.join_type() == JoinType::RightAnti && *j.partition_mode() == PartitionMode::CollectLeft;
    let from = match plan.downcast_ref::<HashJoinExec>() {
        Some(join) if hides(join) => 1,
        None if plan.is::<FilterExec>() || plan.is::<NewestExec>() || plan.is::<ProjectionExec>() || plan.is::<UnionExec>() || plan.is::<RepartitionExec>() || plan.is::<CoalescePartitionsExec>() || plan.is::<BufferExec>() => 0,
        _ => return None,
    };
    // (a filter says of each row by itself whether it stays, whichever way it runs, and so does that join)
    if plan.fetch().is_some() || !(ShownExec::as_is(plan) || plan.is::<FilterExec>() || plan.is::<HashJoinExec>()) {
        return None;
    }
    plan.children().into_iter().enumerate().skip(from).find_map(|(i, input)| {
        let (mut steps, found) = way(input, asked)?;
        steps.insert(0, i);
        Some((steps, found))
    })
}

/// `plan` with `scan` at the end of `way`; `alone`: and no rows of a union's other inputs.
fn swapped(plan: &Arc<dyn ExecutionPlan>, way: &[usize], scan: &Arc<dyn ExecutionPlan>, alone: bool) -> Result<Arc<dyn ExecutionPlan>> {
    let Some((&at, way)) = way.split_first() else { return Ok(scan.clone()) };
    let inputs = plan.children().into_iter().enumerate().map(|(i, input)| {
        Ok(match i == at {
            true => swapped(input, way, scan, alone)?,
            false if alone && plan.is::<UnionExec>() => Arc::new(EmptyExec::new(input.schema()).with_partitions(input.properties().partitioning.partition_count())),
            false => input.clone(),
        })
    });
    replace_children_if_necessary(plan.clone(), inputs.collect::<Result<_>>()?)
}

/// A top N and the scan of files whose best pages it reads first.
#[derive(Debug)]
struct Best {
    scan: Arc<dyn ExecutionPlan>,
    way: Vec<usize>, // (to it from the sort's input)
    /// The sort's first key, as the scan names it, how it is sorted, and how many rows are kept.
    key: String,
    order: SortOptions,
    keeps: usize,
    /// The scan of what the first run left, once it has run.
    left: OnceLock<Arc<dyn ExecutionPlan>>,
}

impl Best {
    fn of(plan: &Arc<dyn ExecutionPlan>) -> Option<Best> {
        let sort = plan.downcast_ref::<SortExec>().filter(|s| ShownExec::as_is(plan) && s.fetch().is_some_and(|n| n <= ROWS))?;
        let bound = bound(sort)?.expression_id()?;
        let (way, (scan, key)) = way(sort.input(), &|scan| {
            let files = config(scan).filter(|c| ShownExec::as_is(scan) && c.limit.is_none() && !c.preserve_order && c.output_ordering.is_empty() && c.output_partitioning.is_none())?;
            let filter = files.file_source().filter()?;
            let bound = split_conjunction(&filter).into_iter().find(|c| c.expression_id() == Some(bound))?;
            let key = bound.children().first()?.downcast_ref::<Column>()?.name().to_string();
            let floating = files.file_source().table_schema().file_schema().field_with_name(&key).ok()?.data_type().is_floating();
            let bytes: u64 = files.file_groups.iter().flat_map(|g| g.iter()).map(|f| f.effective_size()).sum();
            let big = bytes >= LEAST || crate::optimize::rows(scan).is_some_and(|n| n >= 8 * ROWS);
            (!floating && big).then(|| (scan.clone(), key))
        })?;
        Some(Best { scan, way, key, order: sort.expr().first().options, keeps: sort.fetch()?, left: OnceLock::new() })
    }

    /// The first run: `sort` over the best pages of the best file alone, its rows and its bound in `sort`'s own. None: there are no
    /// such pages, or too many may be needed.
    async fn first(&self, sort: &SortExec, ctx: &Arc<TaskContext>) -> Result<Vec<RecordBatch>> {
        let Some(Found { format, rows: of, blocks, pieces, best, left }) = self.found(ctx).await else { return Ok(vec![]) };
        let whole = pieces.first().map(|p| PartitionedFile { range: None, ..p.clone() });
        let Some((files, best)) = config(&self.scan).zip(whole.and_then(|f| only(format, &f, best.iter(), of))) else { return Ok(vec![]) };
        let mut groups = vec![FileGroup::new(vec![]); files.file_groups.len()];
        groups[0] = FileGroup::new(vec![best]);
        let input = swapped(sort.input(), &self.way, &read(files, groups), true)?;
        let input = Rest::over(crate::in_task::stream(input, ctx.clone())?); // (in this task: a page has no other)
        let top = SortExec::new(sort.expr().clone(), input).with_fetch(Some(self.keeps));
        let (found, top) = (bound(&top), Arc::new(top));
        let rows = collect(top, ctx.clone()).await?;
        if rows.iter().map(RecordBatch::num_rows).sum::<usize>() == self.keeps {
            if let (Some(to), Some(found)) = (bound(sort), found) {
                to.downcast_ref::<DynamicFilterPhysicalExpr>().zip(found.downcast_ref::<DynamicFilterPhysicalExpr>()).map(|(to, found)| to.update(found.current()?)).transpose()?;
            }
        } else if blocks > 1 {
            return Ok(vec![]); // (no bound yet: a file read whole leaves out row groups as the bound comes, one read by its pages doesn't)
        }
        // (the file's other pages go on in the piece they are in, those the bound now rules out left out)
        let left = self.may(left);
        let mut pieces = pieces.into_iter().enumerate().map(|(i, piece)| {
            let mut left = left.iter().filter(|(of, _)| *of == i).map(|(_, p)| p).peekable();
            let rest = match left.peek() {
                Some(_) => Some(only(format, &piece, left, of).ok_or_else(|| internal_datafusion_err!("{} was read by its pages once, and can't be again", piece.object_meta.location))?),
                None => None,
            };
            Ok((piece, rest))
        }).collect::<Result<Vec<_>>>()?;
        // (each piece once: a file listed twice is read twice)
        let mut rest = |f: &PartitionedFile| match pieces.iter().position(|(p, _)| p.object_meta.location == f.object_meta.location && p.range == f.range) {
            Some(i) => pieces.swap_remove(i).1,
            None => Some(f.clone()),
        };
        let groups = files.file_groups.iter().map(|g| FileGroup::new(g.iter().filter_map(&mut rest).collect())).collect();
        self.left.set(read(files, groups)).ok();
        Ok(rows)
    }

    /// The best pages of the best file with enough rows.
    async fn found(&self, ctx: &Arc<TaskContext>) -> Option<Found> {
        let (scan, files) = (self.scan.downcast_ref::<DataSourceExec>()?, config(&self.scan)?);
        let few = |f: &PartitionedFile| f.statistics.as_ref().and_then(|s| s.num_rows.get_value().copied()).is_some_and(|n| n < self.keeps);
        let file = files.file_source().reorder_files(files.file_groups.iter().flat_map(|g| g.iter().cloned()).collect()).into_iter().find(|f| !few(f))?;
        // (a big file is read in pieces, each a range of its bytes; of a file listed twice, one copy's)
        let mut pieces: Vec<PartitionedFile> = vec![];
        let apart = |a: &PartitionedFile, b: &PartitionedFile| a.range.as_ref().zip(b.range.as_ref()).is_some_and(|(a, b)| a.end <= b.start || b.end <= a.start);
        for f in files.file_groups.iter().flat_map(|g| g.iter()).filter(|f| f.object_meta.location == file.object_meta.location) {
            if pieces.iter().all(|p| apart(p, f)) {
                pieces.push(f.clone());
            }
        }
        let (format, rows, blocks, pages) = self.pages(scan, ctx, &pieces).await?;
        let a_row = pieces.iter().map(|p| p.effective_size()).sum::<u64>() / pages.iter().map(|(_, p)| p.rows.len() as u64).sum::<u64>().max(1);
        let enough = self.keeps.max(ROWS.min((BYTES / a_row.max(1)) as usize));
        let mut best = self.may(pages);
        best.sort_by(|(_, a), (_, b)| order(&ends(a, self.order).0, &ends(b, self.order).0, self.order));
        let mut n = 0; // (of rows the sort takes before its NULLs)
        let last = best.iter().position(|(_, p)| {
            n += p.rows.len() - if self.order.nulls_first { 0 } else { p.nulls };
            n >= enough
        });
        let left = last.map_or(vec![], |last| best.split_off(last + 1));
        // (the bound is no worse than the worst value of the first run: a page that begins past it goes unread)
        let worst = best.iter().map(|(_, p)| ends(p, self.order).1).max_by(|a, b| order(a, b, self.order))?;
        let may: usize = left.iter().filter(|(_, p)| order(&ends(p, self.order).0, &worst, self.order).is_lt()).map(|(_, p)| p.rows.len()).sum();
        let all: usize = best.iter().chain(&left).map(|(_, p)| p.rows.len()).sum();
        (n >= self.keeps && 2 * may <= all).then(|| Found { format, rows, blocks, pieces, best: best.into_iter().map(|(_, p)| p).collect(), left })
    }

    /// The pages of a file's `pieces`, each with its piece's place among them; and the file's format, its rows in all and the blocks
    /// they read of it.
    async fn pages(&self, scan: &DataSourceExec, ctx: &Arc<TaskContext>, pieces: &[PartitionedFile]) -> Option<(&'static dyn TableFileFormat, usize, usize, Vec<(usize, Page)>)> {
        for format in crate::file_formats::all() {
            let (mut of, mut in_all, mut all) = (0, 0, vec![]);
            for (i, piece) in pieces.iter().enumerate() {
                let Some(Pages { rows, blocks, pages }) = format.pages(scan, ctx, piece, &self.key).await else { break };
                (of, in_all) = (rows, in_all + blocks);
                all.push(pages.into_iter().map(move |p| (i, p)));
            }
            if all.len() == pieces.len() {
                return Some((format, of, in_all, all.into_iter().flatten().collect()));
            }
        }
        None
    }

    /// Those of `pages` that may hold a row the scan's filter, with its bound as it is now, lets by.
    fn may(&self, mut pages: Vec<(usize, Page)>) -> Vec<(usize, Page)> {
        let Some(source) = config(&self.scan).map(|c| c.file_source().clone()) else { return pages };
        let schema = source.table_schema().table_schema();
        let known = |(_, p): &(usize, Page)| {
            let mut stats = Statistics::new_unknown(schema);
            stats.num_rows = Precision::Exact(p.rows.len());
            if let Ok(key) = schema.index_of(&self.key) {
                let (min_value, max_value) = (Precision::Exact(p.min.clone()), Precision::Exact(p.max.clone()));
                stats.column_statistics[key] = ColumnStatistics { null_count: Precision::Exact(p.nulls), min_value, max_value, ..ColumnStatistics::new_unknown() };
            }
            Arc::new(stats)
        };
        let may = source.filter().and_then(|filter| PruningPredicateBuilder::new().with_file_schema(schema.clone()).build(filter));
        if let Some(may) = may.and_then(|m| m.prune(&PrunableStatistics::new(pages.iter().map(known).collect(), schema.clone())).ok()) {
            let mut may = may.into_iter();
            pages.retain(|_| may.next().unwrap_or(true));
        }
        pages
    }
}

/// What the first run reads, and what it leaves.
struct Found {
    format: &'static dyn TableFileFormat,
    rows: usize, // (the file's)
    blocks: usize, // (that are read of it)
    /// The best file, in the pieces the scan reads it in.
    pieces: Vec<PartitionedFile>,
    best: Vec<Page>,
    /// Its other pages, each with its piece's place.
    left: Vec<(usize, Page)>,
}

/// The bound a top N puts in its scans.
fn bound(sort: &SortExec) -> Option<Arc<dyn PhysicalExpr>> { sort.dynamic_expressions_produced().into_iter().next() }

/// The scan `files` over `groups` in place of its own files. (It counts its rows where that one does: they share a source.)
fn read(files: &FileScanConfig, groups: Vec<FileGroup>) -> Arc<dyn ExecutionPlan> {
    DataSourceExec::from_data_source(FileScanConfigBuilder::from(files.clone()).with_file_groups(groups).build())
}

/// A scan of files' own config.
fn config(scan: &Arc<dyn ExecutionPlan>) -> Option<&FileScanConfig> { scan.downcast_ref::<DataSourceExec>()?.data_source().downcast_ref() }

/// `file` read for `pages` of it alone; it has `rows` rows.
fn only<'a>(format: &dyn TableFileFormat, file: &PartitionedFile, pages: impl Iterator<Item = &'a Page>, rows: usize) -> Option<PartitionedFile> {
    let mut ranges: Vec<_> = pages.map(|p| p.rows.clone()).collect();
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

/// The top N, run twice.
#[derive(Debug)]
struct Twice {
    best: Arc<Best>,
    sort: Arc<dyn ExecutionPlan>,
    rows: ForAll<Arc<[RecordBatch]>>, // (the first run's: it holds `best`, which so can't hold it)
    last: Arc<OnceLock<Arc<dyn ExecutionPlan>>>, // (what sorts both runs' rows)
}

impl Runs for Twice {
    /// (A sort changed after planning, or run again from the start, runs as it is.)
    fn again(&self, _: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(None) }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (best, plan, with) = (self.best.clone(), shown.clone(), ctx.clone());
        let first = self.rows.get(move || {
            async move {
                let Some(sort) = plan.downcast_ref::<SortExec>() else { return Ok(vec![].into()) };
                best.first(sort, &with).await.map(Into::into)
            }
            .boxed()
        });
        let (plan, last) = (shown.clone(), self.last.clone());
        let out = async move {
            let (first, rest) = (first.await?, plan.execute(partition, ctx.clone())?);
            let Some(sort) = plan.downcast_ref::<SortExec>().filter(|_| partition == 0 && !first.is_empty()) else { return Ok(rest) };
            // (a sort of its own: a row that ties with the bound the first run gave the other one is let go of there)
            let rows = futures::stream::iter((0..first.len()).map(move |i| Ok(first[i].clone()))).chain(rest);
            let rows = Rest::over(Box::pin(RecordBatchStreamAdapter::new(plan.schema(), rows)));
            last.get_or_init(|| Arc::new(SortExec::new(sort.expr().clone(), rows).with_fetch(sort.fetch()))).execute(0, ctx)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(shown.schema(), futures::stream::once(out).try_flatten())))
    }

    /// (The rows of the partition that sorts both runs' are counted as they leave it.)
    fn metrics(&self) -> Option<MetricsSet> {
        let (mut all, last) = (MetricsSet::new(), self.last.get().and_then(|p| p.metrics()));
        let twice = |m: &Metric| last.is_some() && m.partition() == Some(0) && matches!(m.value(), MetricValue::OutputRows(_));
        self.sort.metrics()?.into_iter().filter(|m| !twice(m)).chain(last.clone().into_iter().flatten()).for_each(|m| all.push(m));
        Some(all)
    }
}

/// The scan in the second run: what the first left, read with its word lists asked (`word_lists::over`), built once.
#[derive(Debug)]
struct Left(Arc<Best>, OnceLock<Arc<dyn ExecutionPlan>>);

impl Runs for Left {
    fn again(&self, _: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(None) }

    fn execute(&self, _: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let plan = self.1.get_or_init(|| crate::word_lists::over(self.0.left.get().unwrap_or(&self.0.scan))).clone();
        plan.execute(partition, ctx)
    }

    fn metrics(&self) -> Option<MetricsSet> { self.0.scan.metrics() }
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
