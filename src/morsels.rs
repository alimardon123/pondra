//! A scan's files cut into morsels, which its partitions take from one queue as each gets free.
//!
//! DataFusion reads a file scan's ranges from one queue that every partition takes from (`enable_file_stream_work_stealing`),
//! but it cuts the files into only as many ranges as there are partitions, one each. A partition whose range holds more
//! of the work then finishes last while the other cores wait: when a filter keeps a stretch of a file sorted by date,
//! one range holds all of it. Cut into a few morsels a partition, a partition that gets free takes the next one, as
//! DuckDB's and Velox's threads take row groups. At SF10 on 4 cores (11-09, main 43359c6, interleaved runs): TPC-DS
//! 83.0 s to 80.0 s, q72 1.02 to 0.55 s, q22 4.10 to 2.58 s, q99 0.37 to 0.15 s (each half idle before); TPC-H, whose
//! dates are spread through its files, as it was.
//!
//! And DataFusion cuts no scan of under 1 MB of files: one core reads it. Numbers packed (ADR-097, ADR-129) make a table of millions
//! of rows as small as that, so a scan of many rows is cut whatever its bytes, where its files' entries say they have row groups to
//! share (`SmallFiles`).
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::Result;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

/// Morsels a partition's share is cut into, at most, of files cut by their bytes. Finer leaves less for the last core, but each is
/// opened, and one that no row group starts in for nothing: at 16 a partition TPC-DS q88, eight scans of store_sales, ran 11% slower
/// (12-01, when an open also copied a file's footer); at 4, within its noise.
const PER_PARTITION: usize = 4;

/// The least a morsel holds, in file bytes: a small file isn't worth the opens.
const LEAST: u64 = 16 << 20;

/// The same where a file's entry or footer says where its row groups start (`by_groups`): a morsel is whole row groups then and none is
/// empty, so they are finer. (A bucket is asked no more often: a reader asks for each row group's columns by themselves.) Not where the
/// rows leave the plan as they are read (`in_order`): each row group of a table made of a sorted file holds as many morsels of it as
/// fit, on four cores every fourth one, and the finer those are the less a range of its values skips.
const PER_PARTITION_GROUPS: usize = 16;
const LEAST_GROUPS: u64 = 4 << 20;

/// The least of a CSV's or a JSON file's on this machine, whose bytes take a core several times as long as a Parquet file's: a
/// load of 116 MB was seven morsels for four cores, one or two of them with nothing left to take for its last quarter. (Of a
/// bucket each range is a request more.)
const LEAST_TEXT: u64 = 2 << 20;

fn least(files: &FileScanConfig) -> u64 {
    let text = matches!(files.file_source.file_type(), "csv" | "json");
    if text && files.object_store_url.as_str().starts_with("file:") { LEAST_TEXT } else { LEAST }
}

/// The least rows of a scan that is cut however few bytes it reads (`SmallFiles`): two row groups of 65,000 rows read as fast by two
/// cores as by one, and from there on faster (12-25, 4 cores: 250,000 rows filtered 6.8 to 5.7 ms, 500,000 grouped 14.3 to 12.6).
const MANY: usize = 1 << 17;

/// The rule (`optimize::physical_rules`, after the exchanges and DataFusion's own ranges are in place).
#[derive(Debug)]
pub struct Morsels;

/// It changes a scan of files and nothing else (a hot scan is none).
impl crate::optimize::PhysicalLooks for Morsels {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| files(p).is_some())
    }
}

impl PhysicalOptimizerRule for Morsels {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        // (a spread query's slices are planned alike on every node, its scans' shares by the spread analysis)
        if !config.execution.enable_file_stream_work_stealing || !config.optimizer.repartition_file_scans || crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        let mut kept = vec![];
        in_order(&plan, &mut kept);
        crate::optimize::execs_up(plan, &mut |p| {
            let Some(files) = files(&p) else { return Ok(Transformed::no(p)) };
            Ok(match finer(files, kept.contains(&Arc::as_ptr(&p).cast())) {
                Some(groups) => Transformed::yes(scan(files, groups)),
                None => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str { "Morsels" }

    fn schema_check(&self) -> bool { true }
}

/// The scans whose rows leave `plan` in the order they are read, by where each step is: a table or a file made of them is written so.
fn in_order(plan: &Arc<dyn ExecutionPlan>, scans: &mut Vec<*const ()>) {
    if files(plan).is_some() {
        scans.push(Arc::as_ptr(plan).cast());
    }
    let keeps = plan.maintains_input_order();
    plan.children().into_iter().zip(keeps).filter(|(_, keeps)| *keeps).for_each(|(child, _)| in_order(child, scans));
}

/// The files `p` scans, if it is a scan of files.
fn files(p: &Arc<dyn ExecutionPlan>) -> Option<&FileScanConfig> {
    p.downcast_ref::<DataSourceExec>()?.data_source().downcast_ref()
}

/// The scan `files` with `groups` for its own.
fn scan(files: &FileScanConfig, groups: Vec<FileGroup>) -> Arc<dyn ExecutionPlan> {
    DataSourceExec::from_data_source(FileScanConfigBuilder::from(files.clone()).with_file_groups(groups).build())
}

/// The rule for scans of few bytes and many rows (`shared`), which cuts them as DataFusion cuts a bigger one, right before it places
/// its exchanges, so they and the sorts are placed the same. (A scan that is the whole plan it leaves alone, as DataFusion does: its
/// rows come in the file's order.)
#[derive(Debug)]
pub struct SmallFiles;

impl crate::optimize::PhysicalLooks for SmallFiles {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| files(p).is_some_and(|f| shared(f, config).is_some()))
    }
}

impl PhysicalOptimizerRule for SmallFiles {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let cut = |p: &Arc<dyn ExecutionPlan>| files(p).and_then(|f| Some(scan(f, shared(f, config)?)));
        crate::optimize::execs_up(plan, &mut |p| {
            let cuts: Vec<_> = p.children().into_iter().map(cut).collect();
            if cuts.iter().all(Option::is_none) {
                return Ok(Transformed::no(p));
            }
            let children = cuts.into_iter().zip(p.children()).map(|(cut, was)| cut.unwrap_or_else(|| was.clone())).collect();
            Ok(Transformed::yes(datafusion::physical_plan::replace_children_if_necessary(p, children)?))
        })
        .data()
    }

    fn name(&self) -> &str { "SmallFiles" }

    fn schema_check(&self) -> bool { true }
}

/// A scan of too few bytes for DataFusion to cut (`repartition_file_min_size`), its files' row groups dealt out to the cores by their
/// rows, each core's side by side. (Not cut evenly by bytes: of so small a file the footer is a good part.) `None` where it is of too
/// few rows (`MANY`), or has a partition for each core or row group already, or its order or partitioning is asked for.
/// (A file read with a selection of its own, a table's with deleted rows, is dealt too: the selection is of the whole file, and each
/// range reads its own row groups' part of it, as where DataFusion cuts a bigger one.)
fn shared(files: &FileScanConfig, config: &ConfigOptions) -> Option<Vec<FileGroup>> {
    let all = || files.file_groups.iter().flat_map(FileGroup::iter);
    if !config.optimizer.repartition_file_scans || files.preserve_order || files.output_partitioning.is_some() || !files.output_ordering.is_empty() {
        return None;
    }
    if all().map(|f| f.effective_size()).sum::<u64>() >= config.optimizer.repartition_file_min_size as u64 {
        return None;
    }
    let rows_of = |f: &PartitionedFile| f.statistics.as_ref().and_then(|s| s.num_rows.get_value().copied()).unwrap_or(0);
    let rows: usize = all().map(rows_of).sum();
    if rows.min(files.limit.unwrap_or(rows)) < MANY {
        return None;
    }
    // (each row group's rows and bytes; a file whose entry doesn't list them, or that is read in part, is one piece)
    let mut pieces = vec![];
    for f in all() {
        match f.extension::<crate::scan::RangesOfRows>().map(|r| r.starts.as_slice()) {
            Some(starts) if starts.len() > 1 && f.range.is_none() => {
                let ends = starts[1..].iter().copied().chain([f.object_meta.size]);
                pieces.extend(starts.iter().zip(ends).map(|(from, to)| f.clone().with_range(*from as i64, to as i64)).map(|piece| (piece, rows_of(f) / starts.len())));
            }
            _ => pieces.push((f.clone(), rows_of(f))),
        }
    }
    let parts = pieces.len().min(config.execution.target_partitions);
    let (each, mut before, mut dealt) = (rows.div_ceil(parts.max(1)), 0, vec![vec![]; parts]);
    for (piece, n) in pieces {
        dealt[((before + n / 2) / each).min(parts - 1)].push(piece);
        before += n;
    }
    let dealt: Vec<_> = dealt.into_iter().filter(|d| !d.is_empty()).map(|d| FileGroup::new(joined(d))).collect();
    (dealt.len() > files.file_groups.len()).then_some(dealt)
}

/// Neighbouring ranges of one file as one: each range read opens the file.
fn joined(pieces: Vec<PartitionedFile>) -> Vec<PartitionedFile> {
    let mut out: Vec<PartitionedFile> = vec![];
    for piece in pieces {
        if let (Some(last), Some(range)) = (out.last_mut(), &piece.range) {
            if let Some(before) = last.range.as_mut().filter(|before| before.end == range.start && last.object_meta.location == piece.object_meta.location) {
                before.end = range.end;
                continue;
            }
        }
        out.push(piece);
    }
    out
}

/// The scan's ranges cut finer, as many groups as it had (its partitions), each a run of neighbouring morsels (the
/// queue is the groups one after another, so the files are read in order); or `None` where its partitions may not
/// share: a scan that keeps its files' order, or whose groups are the plan's partitioning, or a file read with a
/// selection of its own (a table's deletes), or one too small to be worth it. The files' own source cuts them, as it
/// cuts DataFusion's own ranges, so a file it reads only from its start stays whole: a compressed CSV or JSON file, a
/// CSV with newlines in its values, an Arrow stream (each refused its ranges at the read, the 11-10 audit's H2). `kept`: its rows leave
/// the plan as they are read.
fn finer(files: &FileScanConfig, kept: bool) -> Option<Vec<FileGroup>> {
    let parts = files.file_groups.len();
    if parts < 2 || files.preserve_order || files.output_partitioning.is_some() || !files.output_ordering.is_empty() {
        return None;
    }
    let all: Vec<_> = files.file_groups.iter().flat_map(FileGroup::iter).collect();
    // (a mark of its ranges is no selection, and every file of a table's has it)
    if all.iter().any(|f| f.extensions.len() > usize::from(f.extensions.contains::<crate::scan::RangesOfRows>())) {
        return None;
    }
    let bytes: u64 = all.iter().map(|f| f.effective_size()).sum();
    let whole_groups = || by_groups(&all, LEAST_GROUPS.max(bytes / (parts * PER_PARTITION_GROUPS) as u64));
    let pieces = (!kept).then(whole_groups).flatten().filter(|cut| cut.len() >= parts);
    let cut = match pieces {
        // (as many as there were, yet each whole row groups: DataFusion's ranges of a file with a row group for each core are a little
        // longer than those, so one of them held two and another none)
        Some(cut) if cut.len() > all.len() || all.iter().any(|f| f.range.is_some()) => cut,
        Some(_) => return None,
        None => {
            let morsels = usize::try_from(bytes / least(files)).unwrap_or(usize::MAX).min(parts * PER_PARTITION);
            if morsels <= all.len() {
                return None;
            }
            let cut = files.file_source.repartitioned(morsels, 0, None, files).ok()??.file_groups.into_iter().flat_map(FileGroup::into_inner).collect::<Vec<_>>();
            if cut.len() < parts.max(all.len() + 1) {
                return None;
            }
            cut
        }
    };
    Some((0..parts).map(|i| FileGroup::new(cut[i * cut.len() / parts..(i + 1) * cut.len() / parts].to_vec())).collect())
}

/// `files` cut where row groups of theirs start, each piece of `least` bytes or more but a file's last; `None` where one doesn't say where.
fn by_groups(files: &[&PartitionedFile], least: u64) -> Option<Vec<PartitionedFile>> {
    let mut pieces = vec![];
    for file in joined(files.iter().map(|f| (*f).clone()).collect()) {
        let starts = &file.extension::<crate::scan::RangesOfRows>()?.starts;
        if starts.is_empty() {
            return None;
        }
        let (from, end) = file.range.as_ref().map_or((0, file.object_meta.size), |r| (r.start as u64, r.end as u64));
        pieces.extend(crate::scan::at_groups(starts, from, end, least).into_iter().map(|(from, to)| file.clone().with_range(from as i64, to as i64)));
    }
    Some(pieces)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::physical_plan::FileSource;
    use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
    use datafusion::datasource::physical_plan::{ArrowSource, CsvSource, ParquetSource};
    use datafusion::execution::object_store::ObjectStoreUrl;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false)]))
    }

    fn scan(groups: Vec<Vec<PartitionedFile>>) -> FileScanConfig {
        scan_of(Arc::new(ParquetSource::new(schema())), FileCompressionType::UNCOMPRESSED, groups)
    }

    fn scan_of(source: Arc<dyn FileSource>, compression: FileCompressionType, groups: Vec<Vec<PartitionedFile>>) -> FileScanConfig {
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source).with_file_compression_type(compression).with_file_groups(groups.into_iter().map(FileGroup::new).collect()).build()
    }

    fn cut_finer(files: &FileScanConfig) -> Option<Vec<FileGroup>> {
        finer(files, false)
    }

    /// Each file's ranges, in the order the queue holds them.
    fn ranges(groups: &[FileGroup]) -> Vec<(String, i64, i64)> {
        groups.iter().flat_map(FileGroup::iter).map(|f| {
            let r = f.range.clone().expect("a range");
            (f.object_meta.location.to_string(), r.start, r.end)
        }).collect()
    }

    #[test]
    fn a_big_file_in_four_ranges_becomes_four_groups_of_four_neighbouring_morsels() {
        let size = 1u64 << 30;
        let quarter = (size / 4) as i64;
        let file = PartitionedFile::new("a.parquet", size);
        let groups = (0..4).map(|i| vec![file.clone().with_range(i * quarter, (i + 1) * quarter)]).collect();
        let cut = cut_finer(&scan(groups)).expect("cut finer");
        assert_eq!(cut.len(), 4, "as many partitions as before");
        assert!(cut.iter().all(|g| g.len() == 4), "{:?}", cut.iter().map(FileGroup::len).collect::<Vec<_>>());
        let r = ranges(&cut);
        assert_eq!(r.first().map(|r| r.1), Some(0));
        assert_eq!(r.last().map(|r| r.2), Some(size as i64));
        assert!(r.windows(2).all(|w| w[0].2 == w[1].1), "neighbouring and whole: {r:?}");
    }

    #[test]
    fn many_files_are_cut_across_their_ends_and_none_is_lost() {
        let files: Vec<_> = (0..3).map(|i| PartitionedFile::new(format!("f{i}.parquet"), 300 << 20)).collect();
        let cut = cut_finer(&scan(vec![vec![files[0].clone(), files[1].clone()], vec![files[2].clone()]])).expect("cut finer");
        assert_eq!(cut.len(), 2);
        let r = ranges(&cut);
        assert!(r.len() > 3 && r.len() <= 2 * PER_PARTITION + 3, "{r:?}");
        for f in ["f0.parquet", "f1.parquet", "f2.parquet"] {
            let total: i64 = r.iter().filter(|x| x.0.ends_with(f)).map(|x| x.2 - x.1).sum();
            assert_eq!(total, 300 << 20, "{f}: {r:?}");
        }
    }

    /// Files that say where their row groups start are cut there, into pieces of 4 MB and more: each group read once, by one piece, and
    /// no piece with none; one group bigger than that is a piece, and where one file doesn't say, all are cut by their bytes.
    #[test]
    fn a_file_is_cut_where_its_row_groups_start() {
        let file = |name: &str, group: u64, groups: u64| {
            let starts: Vec<u64> = (0..groups).map(|g| 4 + g * group).collect();
            (PartitionedFile::new(name, 4 + group * groups + (100 << 10)).with_extension(crate::scan::RangesOfRows { starts: starts.clone(), words: vec![] }), starts)
        };
        let read = |files: &[(PartitionedFile, Vec<u64>)]| {
            // (as DataFusion cuts them: four ranges by their bytes)
            let all = scan(files.iter().map(|(f, _)| vec![f.clone()]).collect());
            let four = all.file_source.repartitioned(4, 0, None, &all).unwrap().unwrap();
            let cut = cut_finer(&four)?;
            assert_eq!(cut.len(), 4);
            let groups: Vec<usize> = ranges(&cut).iter().map(|(name, from, to)| {
                let starts = &files.iter().find(|(f, _)| f.object_meta.location.as_ref() == name).unwrap().1;
                starts.iter().filter(|s| (*from..*to).contains(&(**s as i64))).count()
            }).collect();
            assert_eq!(groups.iter().sum::<usize>(), files.iter().map(|(_, s)| s.len()).sum::<usize>());
            Some(groups)
        };
        assert_eq!(read(&[file("a", 5 << 19, 90)]), Some(vec![2; 45]), "2.5 MB each");
        assert_eq!(read(&[file("a", 40 << 20, 6)]), Some(vec![1; 6]));
        assert_eq!(read(&[file("a", 3 << 20, 9), file("b", 9 << 20, 5)]), Some(vec![2, 2, 2, 2, 1, 1, 1, 1, 1, 1]));
        assert_eq!(read(&[file("a", 1 << 20, 1_000)]).map(|r| (r.len(), r[0])), Some((63, 16)), "sixteen a core at most");
        assert_eq!(read(&[file("a", 1 << 20, 4)]), None, "one piece");
        // (where its rows leave the plan as they are read: as few pieces as of a file that says nothing)
        let leaf = |file: PartitionedFile| {
            let all = scan(vec![vec![file]]);
            super::scan(&all, all.file_source.repartitioned(4, 0, None, &all).unwrap().unwrap().file_groups)
        };
        let (says, silent) = (leaf(file("a", 20 << 20, 36).0), leaf(PartitionedFile { extensions: Default::default(), ..file("a", 20 << 20, 36).0 }));
        let pieces = |plan: Arc<dyn ExecutionPlan>| {
            let mut config = ConfigOptions::default();
            config.execution.enable_file_stream_work_stealing = true;
            let mut plan = Morsels.optimize(plan, &config).unwrap();
            while files(&plan).is_none() {
                plan = plan.children()[0].clone();
            }
            files(&plan).unwrap().file_groups.iter().map(FileGroup::len).sum::<usize>()
        };
        let limited = |p| Arc::new(datafusion::physical_plan::limit::LocalLimitExec::new(p, 9)) as Arc<dyn ExecutionPlan>;
        let gathered = |p| Arc::new(datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec::new(p)) as Arc<dyn ExecutionPlan>;
        let few = pieces(gathered(silent));
        assert!(few < 20, "{few}");
        assert_eq!([pieces(says.clone()), pieces(limited(says.clone())), pieces(gathered(limited(says)))], [few, few, 36]);
        // (a group for each core, whose quarters by their bytes are a little longer than the groups: one of those held two, and one none)
        assert_eq!(read(&[file("a", 40 << 20, 4)]), Some(vec![1; 4]), "one each");
        let starts = vec![4, 10 << 20, 20 << 20];
        let uneven = PartitionedFile::new("a", 300 << 20).with_extension(crate::scan::RangesOfRows { starts: starts.clone(), words: vec![] });
        let most = read(&[(uneven, starts)]).unwrap();
        assert!(most.len() > 4 && most.iter().all(|n| *n <= 2), "fewer groups than cores: by their bytes, as the rest {most:?}");
        let (whole, (plain, _)) = (file("a", 5 << 19, 90), file("b", 1, 0));
        let cut = cut_finer(&scan(vec![vec![whole.0], vec![PartitionedFile { object_meta: PartitionedFile::new("b", 300 << 20).object_meta, ..plain }]])).unwrap();
        assert!(ranges(&cut).len() <= 2 * PER_PARTITION + 2, "by their bytes: {:?}", ranges(&cut));
    }

    #[test]
    fn small_ordered_or_selected_scans_are_left_as_they_are() {
        let small = (0..4).map(|i| vec![PartitionedFile::new(format!("s{i}.parquet"), 4 << 20)]).collect();
        assert!(cut_finer(&scan(small)).is_none(), "16 MB in all: no morsel worth an open");
        let one = scan(vec![vec![PartitionedFile::new("a.parquet", 1 << 30)]]);
        assert!(cut_finer(&one).is_none(), "one partition has no one to share with");
        let text = |size: u64| cut_finer(&scan_of(Arc::new(CsvSource::new(schema())), FileCompressionType::UNCOMPRESSED, (0..4).map(|i| vec![PartitionedFile::new(format!("t{i}.csv"), size)]).collect()));
        assert_eq!(text(4 << 20).map(|cut| cut.iter().map(FileGroup::len).sum()), Some(8), "16 MB of text on this machine: 2 MB each");
        assert!(text(2 << 20).is_none());
        let mut ordered = scan(vec![vec![PartitionedFile::new("a.parquet", 1 << 30)], vec![PartitionedFile::new("b.parquet", 1 << 30)]]);
        ordered.preserve_order = true;
        assert!(cut_finer(&ordered).is_none(), "a scan that keeps its order");
        let mut selected = PartitionedFile::new("a.parquet", 1 << 30);
        selected.extensions.insert(1u8);
        let beside = |f: PartitionedFile| cut_finer(&scan(vec![vec![f], vec![PartitionedFile::new("b.parquet", 1 << 30)]]));
        assert!(beside(selected.clone()).is_none(), "a file read with its own selection");
        assert!(beside(selected.with_extension(crate::scan::RangesOfRows::default())).is_none(), "and marked");
        assert!(beside(PartitionedFile::new("a.parquet", 1 << 30).with_extension(crate::scan::RangesOfRows::default())).is_some(), "a table's file, marked and nothing else");
    }

    /// Three big files, each a group: what a scan of a compressed CSV or JSON folder looks like on 3 cores.
    fn three() -> Vec<Vec<PartitionedFile>> {
        (0..3).map(|i| vec![PartitionedFile::new(format!("f{i}"), 300 << 20)]).collect()
    }

    #[test]
    fn files_read_only_from_their_start_stay_whole() {
        assert!(cut_finer(&scan_of(Arc::new(CsvSource::new(schema())), FileCompressionType::UNCOMPRESSED, three())).is_some(), "a plain CSV is cut");
        assert!(cut_finer(&scan_of(Arc::new(CsvSource::new(schema())), FileCompressionType::GZIP, three())).is_none(), "a gzipped CSV");
        assert!(cut_finer(&scan_of(Arc::new(ArrowSource::new_file_source(schema())), FileCompressionType::UNCOMPRESSED, three())).is_some(), "an Arrow file is cut");
        assert!(cut_finer(&scan_of(Arc::new(ArrowSource::new_stream_file_source(schema())), FileCompressionType::UNCOMPRESSED, three())).is_none(), "an Arrow stream");
    }

    /// A plan over a scan of one file of `rows` rows, `groups` row groups of 30 KB each (0: its entry doesn't say) and a footer to fill
    /// `bytes`, and the row groups each partition reads by the rule, or `None` where it leaves the scan as it is.
    fn read_by(bytes: u64, rows: usize, groups: u64, change: impl Fn(&mut FileScanConfig)) -> Option<Vec<usize>> {
        use crate::optimize::PhysicalLooks;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        let starts: Vec<u64> = (0..groups).map(|g| 4 + g * (30 << 10)).collect();
        let stats = datafusion::common::Statistics { num_rows: datafusion::common::stats::Precision::Exact(rows), ..datafusion::common::Statistics::new_unknown(&schema()) };
        let file = PartitionedFile::new("a.parquet", bytes).with_statistics(Arc::new(stats)).with_extension(crate::scan::RangesOfRows { starts: starts.clone(), words: vec![] });
        let mut config = scan(vec![vec![file]]);
        change(&mut config);
        let mut options = ConfigOptions::default();
        options.execution.target_partitions = 4;
        let alone = DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>;
        assert_eq!(files(&SmallFiles.optimize(alone.clone(), &options).unwrap()).unwrap().file_groups.len(), 1, "a scan that is the whole plan keeps its order");
        let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(alone));
        if !SmallFiles.looks(&plan, &options) {
            return None;
        }
        let plan = SmallFiles.optimize(plan, &options).unwrap();
        let groups = &files(plan.children()[0]).unwrap().file_groups;
        assert!(groups.iter().all(|g| g.len() == 1), "one range each: neighbours are joined");
        // (a range reads the row groups that start in it)
        let read: Vec<usize> = ranges(groups).iter().map(|(_, from, to)| starts.iter().filter(|&&s| (*from..*to).contains(&(s as i64))).count()).collect();
        assert_eq!(read.iter().sum::<usize>(), starts.len(), "each row group once");
        Some(read)
    }

    #[test]
    fn a_small_file_of_many_rows_is_shared_by_its_row_groups() {
        let small = 700 << 10;
        let as_is = |_: &mut FileScanConfig| {};
        assert_eq!(read_by(small, 2_000_000, 16, as_is), Some(vec![4; 4]), "as many each, though the last quarter of its bytes is its footer");
        assert_eq!(read_by(small, 2_000_000, 5, as_is), Some(vec![1, 1, 2, 1]));
        assert_eq!(read_by(small, 2_000_000, 2, as_is), Some(vec![1, 1]), "two row groups");
        assert_eq!(read_by(small, 2_000_000, 1, as_is), None, "one row group");
        assert_eq!(read_by(small, 2_000_000, 0, as_is), None, "a file that may be one row group");
        assert_eq!(read_by(small, 100_000, 16, as_is), None, "few rows");
        assert_eq!(read_by(1 << 20, 2_000_000, 16, as_is), None, "DataFusion's to cut");
        assert_eq!(read_by(small, 2_000_000, 16, |f| f.limit = Some(10)), None, "ten rows are read");
        assert_eq!(read_by(small, 2_000_000, 16, |f| f.preserve_order = true), None, "a scan that keeps its order");
    }

    /// A small file a third of whose rows are deleted, read by four cores and by one: the same rows, none of the deleted, each with its
    /// place in the file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_small_file_with_deleted_rows_answers_the_same_shared() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
        use datafusion::common::{stats::Precision, Statistics};
        use datafusion::prelude::{SessionConfig, SessionContext};
        const ROWS: i64 = 200_000;
        let of = |from: i64| RecordBatch::try_from_iter([("i", Arc::new(Int64Array::from_iter_values(from..from + ROWS / 8)) as ArrayRef)]).unwrap();
        let mut w = crate::file_formats::parquet::writer(of(0).schema(), &[], &[of(0)])?;
        for from in (0..ROWS).step_by(ROWS as usize / 8) {
            w.write(&of(from))?;
            w.flush()?;
        }
        let footer = w.finish()?;
        let bytes = std::mem::take(w.inner_mut());
        let path = std::env::temp_dir().join(format!("pondra-shared-{}.parquet", uuid::Uuid::new_v4()));
        std::fs::write(&path, &bytes)?;
        let file = crate::scan::File {
            key: path.to_str().unwrap().trim_start_matches('/').to_string(), size: bytes.len() as u64, rows: ROWS as u64, partition: vec![],
            deleted: Some(Arc::new((0..ROWS as u64).step_by(3).collect())), range: None, only: None, bytes: None,
            stats: Arc::new(Statistics { num_rows: Precision::Inexact(ROWS as usize), ..Statistics::new_unknown(&of(0).schema()) }),
            modified: None, format: &crate::file_formats::parquet::PARQUET, groups: crate::manifest::split_offsets(&footer), words: vec![],
        };
        assert_eq!(file.groups.len(), 8);
        let table = Arc::new(crate::scan::Files { store: ObjectStoreUrl::local_filesystem(), file_schema: of(0).schema(), partition: vec![], files: vec![file], adapter: None, row: Some(crate::file_formats::place("place")) });
        let answers = async |cores: usize, sql: &str| {
            let state = datafusion::execution::SessionStateBuilder::new().with_config(SessionConfig::new().with_target_partitions(cores)).with_default_features();
            let ctx = SessionContext::new_with_state(state.with_physical_optimizer_rules(crate::optimize::physical_rules()).build());
            ctx.register_table("t", table.clone())?;
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            let shared = format!("{cores} groups");
            let shown = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
            anyhow::ensure!(cores == 1 || shown.contains(&shared), "{shown}");
            Ok(datafusion::arrow::util::pretty::pretty_format_batches(&datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?)?.to_string())
        };
        let kept = || (0..ROWS).filter(|i| i % 3 != 0);
        for (sql, has) in [
            ("SELECT count(*), sum(i), sum(place) FROM t WHERE place = i", format!("| {} | {1} | {1} |", kept().count(), kept().sum::<i64>())),
            ("SELECT count(i), min(i), max(i) FROM t WHERE i % 7 = 3", format!("| {} | 10 | {} |", kept().filter(|i| i % 7 == 3).count(), kept().filter(|i| i % 7 == 3).max().unwrap())),
            ("SELECT place, i FROM t WHERE i % 25000 = 1 ORDER BY i", "| 25001 | 25001 |".to_string()),
        ] {
            let four = answers(4, sql).await?;
            assert_eq!(four, answers(1, sql).await?, "{sql}");
            let packed = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(packed(&four).contains(&has), "{sql}: {four}, not {has}");
        }
        std::fs::remove_file(&path)?;
        Ok(())
    }
}
