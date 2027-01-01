//! Parquet's entry: the format every table's files are in today, and the default.

use super::{BlockIndex, Blocks, Columns, FileStats, Finished, Indexed, Listed, OpenFile, Page, Pages, Parts, Rows, Stored, TableFileFormat, TableWriter, Take};
use anyhow::Context;
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use datafusion::parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::file::statistics::Statistics;
use futures::TryStreamExt;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::parquet::{PagePruningAccessPlanFilter, ParquetAccessPlan, ParquetFileMetrics, ParquetRowSelection, RowGroupAccess};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::parquet::file::metadata::PageIndexPolicy;
use datafusion::physical_plan::ExecutionPlan;
use futures::future::{BoxFuture, FutureExt};
use datafusion::catalog::Session;
use datafusion::datasource::file_format::{parquet::ParquetFormat, FileFormat};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use datafusion::common::tree_node::TreeNode;
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::physical_expr::expressions::{CastExpr, Column, IsNotNullExpr, IsNullExpr};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_expr::{split_conjunction, PhysicalExpr, ScalarFunctionExpr};
use std::sync::{Arc, Mutex};
use anyhow::{anyhow, Result};
use datafusion::arrow::array::{Array, Int64Array};
use datafusion::arrow::datatypes::{ArrowNativeType, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::parquet::arrow::arrow_writer::{compute_leaves, ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::writer::SerializedFileWriter;
use datafusion::parquet::basic::{Compression, Encoding, Type as Physical, ZstdLevel};
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::errors::ParquetError;
use datafusion::parquet::file::reader::{ChunkReader, Length};
use datafusion::parquet::file::page_index::column_index::{ColumnIndex, ColumnIndexMetaData};
use datafusion::parquet::file::page_index::offset_index::PageLocation;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::schema::types::ColumnPath;
use std::collections::{BTreeMap, VecDeque};
use {super::words, datafusion::parquet::file::metadata::KeyValue, serde::{Deserialize, Serialize}};
use std::ops::Range;
use datafusion::arrow::datatypes::DataType;
use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::physical_expr_adapter::{DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory};

#[derive(Debug)]
pub struct Parquet;

/// The entry (the engine registers it: `engine.rs`).
pub const PARQUET: Parquet = Parquet;

impl TableFileFormat for Parquet {
    fn name(&self) -> &'static str { "parquet" }
    fn ending(&self) -> &'static str { "parquet" }
    fn about(&self) -> &'static str { "the default: columnar files, which other engines read too, that a table's data is written in unless it names another format" }
    fn writer(&self, schema: SchemaRef, keys: &[String], indexed: &Indexed) -> Result<Box<dyn TableWriter>> {
        let words = words_of(&schema, &indexed.words);
        Ok(Box::new(Writer { keys: keys.to_vec(), blooms: indexed.blooms.clone(), words, first: vec![], waits: (0, 0), w: None, schema }))
    }
    fn reader(&self, state: &dyn Session) -> Arc<dyn FileFormat> { Arc::new(ParquetFormat::default().with_options(state.default_table_options().parquet)) }
    /// (Parquet's row selection: the pages and row groups no selected row is in are skipped unread)
    fn select(&self, file: PartitionedFile, rows: &Rows) -> Option<PartitionedFile> {
        Some(file.with_extension(ParquetRowSelection::new(selection(rows))))
    }
    fn take(&self) -> Option<&dyn Take> { Some(self) }
    fn filtering(&self, scan: &DataSourceExec) -> Option<Arc<dyn ExecutionPlan>> {
        let (config, parquet) = scan.downcast_to_file_source::<ParquetSource>()?;
        if parquet.table_parquet_options().global.pushdown_filters {
            return None;
        }
        let parquet = parquet.clone().with_pushdown_filters(true).with_reorder_filters(true);
        Some(DataSourceExec::from_data_source(FileScanConfigBuilder::from(config.clone()).with_source(Arc::new(parquet)).build()))
    }
    fn worth<'a>(&self, scan: &'a DataSourceExec, ctx: &'a Arc<TaskContext>, keys: u64, kept: f64, most: f64) -> BoxFuture<'a, bool> {
        async move { worth(scan, ctx, keys, kept, most).await.unwrap_or(false) }.boxed()
    }
    fn pages<'a>(&self, scan: &'a DataSourceExec, ctx: &'a Arc<TaskContext>, file: &'a PartitionedFile, column: &'a str) -> BoxFuture<'a, Option<Pages>> {
        async move { pages_of(scan, ctx, file, column).await }.boxed()
    }
    fn words<'a>(&self, scan: &'a DataSourceExec, ctx: &'a Arc<TaskContext>, file: &'a PartitionedFile, column: &'a str) -> BoxFuture<'a, Option<Listed>> {
        async move { words_in_file(scan, ctx, file, column).await }.boxed()
    }
    /// (A file's rows read by a selection of its pages: the rows its deletes leave are kept out too, as `select` keeps them.)
    fn only(&self, file: PartitionedFile, ranges: &[Range<usize>], rows: usize) -> Option<PartitionedFile> {
        if file.extensions.contains::<ParquetAccessPlan>() {
            return None;
        }
        let mut selection = RowSelection::from_consecutive_ranges(ranges.iter().cloned(), rows);
        if let Some(have) = file.extensions.get::<ParquetRowSelection>() {
            selection = have.selection().intersection(&selection);
        }
        Some(file.with_extension(ParquetRowSelection::new(selection)))
    }
    /// (DataFusion's reader takes a condition that reads a list when it asks something of a list or whether anything is NULL
    /// (`asks`), going by the table's schema. A file answers part of a condition first: with no column `extra`, `tags[1] > 5
    /// OR extra IS NOT NULL` is `tags[1] > 5` there, which it no longer takes, and leaves out without a word.)
    fn applies(&self, filter: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
        split_conjunction(filter).into_iter().all(|c| lists_asked(c, schema) || !c.exists(|e| Ok(asks(e))).unwrap_or(true))
    }
    fn blocks(&self) -> Option<&dyn Blocks> { Some(self) }
    fn columns(&self) -> Option<&dyn Columns> { Some(self) }
    fn numbers(&self) -> bool { true }
    fn ranges(&self) -> bool { true }
}

/// Does `e` ask what DataFusion's reader reads a list for (its `supports_list_predicates`)?
fn asks(e: &Arc<dyn PhysicalExpr>) -> bool {
    e.is::<IsNullExpr>() || e.is::<IsNotNullExpr>() || e.downcast_ref::<ScalarFunctionExpr>().is_some_and(|f| matches!(f.name(), "array_has" | "array_has_all" | "array_has_any"))
}

/// Is every list that `e` reads, a column or a struct's field, read inside such a question (`asks`)? Then no part of `e`
/// a file answers first can take the question away and leave the list.
fn lists_asked(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    let reads = e.is::<Column>() || ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(e.as_ref()).is_some();
    asks(e) || !(reads && e.data_type(schema).map_or(true, |t| t.is_list())) && e.children().into_iter().all(|c| lists_asked(c, schema))
}

/// A file's blocks are its row groups, its index its footer: a row group's min and max say whether it may hold a key.
impl Blocks for Parquet {
    fn index<'a>(&'a self, file: &'a Stored) -> BoxFuture<'a, Result<Arc<dyn BlockIndex>>> {
        async move { Ok(Arc::new(Footer::of(ArrowReaderMetadata::load_async(&mut Reader::of(file), ArrowReaderOptions::new()).await?)) as Arc<dyn BlockIndex>) }.boxed()
    }
}

/// A file's footer, as a lookup keeps it. Its page index (where each page is, and its min and max) is read the first time
/// a big block's key or row is looked up (`paged`): a lookup that keeps its blocks whole never holds one.
/// Its bytes in memory are counted as it is read and as its page index is (`bytes`): every request's start asks a node's
/// caches what they hold (`ledger::note`), and walking every kept footer's metadata each time would cost each request.
struct Footer(ArrowReaderMetadata, tokio::sync::OnceCell<ArrowReaderMetadata>, std::sync::atomic::AtomicUsize);

impl Footer {
    fn of(meta: ArrowReaderMetadata) -> Self {
        let bytes = meta.metadata().memory_size();
        Footer(meta, Default::default(), bytes.into())
    }

    /// The footer with its page index, read the first time it is asked for (once only: `read_rows`, `read_column_rows` and
    /// `load_pages` all go through here).
    async fn paged(&self, file: &Stored) -> Result<&ArrowReaderMetadata> {
        self.1
            .get_or_try_init(|| async {
                let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional); // (where its pages are, and their bounds)
                let paged = ArrowReaderMetadata::load_async(&mut Reader::of(file), options).await?;
                self.2.fetch_add(paged.metadata().memory_size(), std::sync::atomic::Ordering::Relaxed);
                Ok::<_, datafusion::parquet::errors::ParquetError>(paged)
            })
            .await
            .map_err(anyhow::Error::from)
    }

    /// Row group `b`'s rows at `places`, its columns `columns` (None: every one), read together by the pages that hold them.
    async fn at(&self, file: &Stored, b: usize, places: &[(usize, usize)], columns: Option<&[&str]>) -> Result<RecordBatch> {
        let paged = self.paged(file).await?;
        let rows = self.rows(b).context("no such row group")?;
        let only = RowSelection::from_consecutive_ranges(places.iter().map(|&(from, n)| from.min(rows)..(from + n).min(rows)), rows);
        let mask = columns.map_or(Ok(ProjectionMask::all()), |c| projection(paged, file, c))?;
        rows_of(paged, file, b, mask, Some(only)).await
    }
}

impl BlockIndex for Footer {
    fn holding(&self, column: &str, key: &ScalarValue) -> Result<Vec<usize>> {
        let meta = self.0.metadata();
        let col = leaf(meta, column).context("key column not in file")?;
        Ok((0..meta.num_row_groups()).filter(|g| may_hold(meta.row_group(*g).column(col).statistics(), key)).collect())
    }

    fn read<'a>(&'a self, file: &'a Stored, b: usize) -> BoxFuture<'a, Result<RecordBatch>> { rows_of(&self.0, file, b, ProjectionMask::all(), None).boxed() }

    fn decoded(&self, b: usize) -> Option<u64> { u64::try_from(self.0.metadata().row_group(b).total_byte_size()).ok() }

    fn read_columns<'a>(&'a self, file: &'a Stored, b: usize, columns: &'a [&'a str]) -> BoxFuture<'a, Result<RecordBatch>> {
        async move { rows_of(&self.0, file, b, projection(&self.0, file, columns)?, None).await }.boxed()
    }

    fn rows(&self, b: usize) -> Option<usize> { usize::try_from(self.0.metadata().row_group(b).num_rows()).ok() }

    fn read_rows<'a>(&'a self, file: &'a Stored, b: usize, places: &'a [(usize, usize)]) -> BoxFuture<'a, Result<RecordBatch>> { self.at(file, b, places, None).boxed() }

    fn pages_holding(&self, b: usize, column: &str, key: &ScalarValue) -> Option<Vec<(usize, usize)>> {
        let meta = self.1.get()?.metadata();
        let col = leaf(meta, column)?;
        let index = meta.column_index()?.get(b)?.get(col)?;
        let locations = meta.offset_index()?.get(b)?.get(col)?.page_locations();
        let pages = page_rows(locations, usize::try_from(meta.row_groups().get(b)?.num_rows()).ok()?)?;
        match (index, key) {
            (ColumnIndexMetaData::INT64(c), ScalarValue::Int64(Some(k))) => pages_within(&pages, &**c, |p| (c.min_value(p), c.max_value(p)), k),
            (ColumnIndexMetaData::INT32(c), ScalarValue::Int32(Some(k))) => pages_within(&pages, &**c, |p| (c.min_value(p), c.max_value(p)), k),
            (ColumnIndexMetaData::BYTE_ARRAY(c), ScalarValue::Utf8(Some(k))) => pages_within(&pages, &**c, |p| (c.min_value(p), c.max_value(p)), k.as_bytes()),
            _ => None,
        }
    }

    fn read_column_rows<'a>(&'a self, file: &'a Stored, b: usize, columns: &'a [&'a str], pages: &'a [(usize, usize)]) -> BoxFuture<'a, Result<RecordBatch>> { self.at(file, b, pages, Some(columns)).boxed() }

    fn load_pages<'a>(&'a self, file: &'a Stored) -> BoxFuture<'a, Result<()>> { async move { self.paged(file).await.map(|_| ()) }.boxed() }

    fn pages_loaded(&self) -> bool { self.1.get().is_some() }

    fn share_of(&self, by: &[&str], rows: usize) -> Option<f64> {
        let meta = self.1.get()?.metadata();
        work_left(meta, by, None, rows as f64 / meta.file_metadata().num_rows().max(1) as f64)
    }

    fn bytes(&self) -> usize { self.2.load(std::sync::atomic::Ordering::Relaxed) }
}

/// The work of unpacking a file's columns `read` (None: all) that is left where its rows are found by the columns `by` first and the
/// share `kept` of them is kept, lying anywhere: `by` whole, and of the others the pages those rows fall in. None: it has no page index.
fn work_left(meta: &ParquetMetaData, by: &[&str], read: Option<&[&str]>, kept: f64) -> Option<f64> {
    let (places, n) = (meta.offset_index()?, meta.file_metadata().num_rows() as f64);
    let (mut some, mut all) = (0.0, 0.0);
    for (i, c) in meta.file_metadata().schema_descr().columns().iter().enumerate() {
        let name = c.path().parts()[0].as_str();
        if crate::text::NAMES.contains(&name) || !(by.contains(&name) || read.is_none_or(|r| r.contains(&name))) {
            continue; // (a system column's runs of one value cost next to nothing)
        }
        // (a value costs what about eight bytes do, however few it is packed in)
        let cost = 8.0 * n + meta.row_groups().iter().map(|g| g.column(i).uncompressed_size()).sum::<i64>() as f64;
        let pages: usize = places.iter().map(|g| g.get(i).map_or(0, |p| p.page_locations().len())).sum();
        // (of `pages` pages, those that so many rows drawn evenly fall in)
        some += cost * if by.contains(&name) { 1.0 } else { 1.0 - (-(kept * n) / pages.max(1) as f64).exp() };
        all += cost;
    }
    (all > 0.0).then(|| some / all)
}

/// `Parquet::pages`: the pages of `column` (a table's column) in the row groups that `file`'s range reads, as the file's own
/// column says them. None where the file lacks the column, has NULLs it doesn't count or bounds it can't give, or has no page
/// index (a page's bounds are then taken for what they aren't).
async fn pages_of(scan: &DataSourceExec, ctx: &Arc<TaskContext>, file: &PartitionedFile, column: &str) -> Option<Pages> {
    if file.extensions.contains::<ParquetAccessPlan>() {
        return None;
    }
    let (files, parquet) = scan.downcast_to_file_source::<ParquetSource>()?;
    let meta = paged(ctx, files, file).await.ok()?;
    let range = file.range.as_ref().map_or((0, u64::MAX), |r| (r.start.max(0) as u64, r.end.max(0) as u64));
    let groups = groups_within(&meta, &[range]);
    let descr = meta.file_metadata().schema_descr();
    let file_schema = parquet_to_arrow_schema(descr, meta.file_metadata().key_value_metadata()).ok()?;
    let table = parquet.table_schema().table_schema();
    let name = file_column(files, table, &file_schema, column)?;
    let (key, theirs) = (table.field_with_name(column).ok()?, file_schema.field_with_name(&name).ok()?);
    if !same_type(theirs.data_type(), key.data_type()) {
        return None;
    }
    let (ci, oi) = (meta.column_index()?, meta.offset_index()?);
    let converter = StatisticsConverter::try_new(&name, &file_schema, descr).ok()?;
    let (mins, maxes, nulls) = (converter.data_page_mins(ci, oi, &groups).ok()?, converter.data_page_maxes(ci, oi, &groups).ok()?, converter.data_page_null_counts(ci, oi, &groups).ok()?);
    let (leaf, mut base, mut spans) = (leaf(&meta, &name)?, 0, vec![]);
    for (i, group) in meta.row_groups().iter().enumerate() {
        let rows = usize::try_from(group.num_rows()).ok()?;
        if groups.contains(&i) {
            spans.extend(page_rows(oi.get(i)?.get(leaf)?.page_locations(), rows)?.into_iter().map(|(from, n)| (base + from, n)));
        }
        base += rows;
    }
    if nulls.null_count() > 0 || [mins.len(), maxes.len(), nulls.len()].iter().any(|&n| n != spans.len()) {
        return None; // (a NULL count not known is 0 to nothing: NULLS FIRST would lose its rows)
    }
    let mut pages = Vec::with_capacity(spans.len());
    for (i, &(from, n)) in spans.iter().enumerate() {
        let (min, max) = (ScalarValue::try_from_array(mins.as_ref(), i).ok()?, ScalarValue::try_from_array(maxes.as_ref(), i).ok()?);
        let nulls = nulls.value(i) as usize;
        if nulls > n || (nulls < n && (min.is_null() || max.is_null())) {
            return None; // (a page of values with no bounds: it can't be ordered)
        }
        pages.push(Page { rows: from..from + n, min, max, nulls });
    }
    Some(Pages { rows: meta.file_metadata().num_rows().max(0) as usize, blocks: groups.len(), pages })
}

/// `Parquet::words`: `column`'s word lists in `file`'s footer (`word_lists`), where the column is text in the file and in the table. (Of
/// the whole file, whatever part of it is read here.)
async fn words_in_file(scan: &DataSourceExec, ctx: &Arc<TaskContext>, file: &PartitionedFile, column: &str) -> Option<Listed> {
    if file.extensions.contains::<ParquetAccessPlan>() {
        return None; // (`only` can't narrow it)
    }
    let (files, parquet) = scan.downcast_to_file_source::<ParquetSource>()?;
    let meta = paged(ctx, files, file).await.ok()?;
    let file_schema = parquet_to_arrow_schema(meta.file_metadata().schema_descr(), meta.file_metadata().key_value_metadata()).ok()?;
    let table = parquet.table_schema().table_schema();
    let name = file_column(files, table, &file_schema, column)?;
    if !same_type(file_schema.field_with_name(&name).ok()?.data_type(), table.field_with_name(column).ok()?.data_type()) {
        return None;
    }
    let listed = word_lists(&meta, &name, file.object_meta.size)?;
    Some(Listed { left: left(files, parquet, &meta, file_schema, file), ..listed })
}

/// The rows of `file` that `files`, a scan by `parquet`, reads: those of the byte ranges of it that it lists, in the pages that the scan's filter
/// may keep, as their bounds say, and in the selection it has.
fn left(files: &FileScanConfig, parquet: &ParquetSource, meta: &ParquetMetaData, schema: Schema, file: &PartitionedFile) -> Vec<Range<usize>> {
    let (table, schema) = (parquet.table_schema().table_schema(), Arc::new(schema));
    let same = files.file_groups.iter().flat_map(|g| g.iter()).filter(|f| f.object_meta.location == file.object_meta.location);
    let ranges: Vec<(u64, u64)> = same.map(|f| f.range.as_ref().map_or((0, u64::MAX), |r| (r.start.max(0) as u64, r.end.max(0) as u64))).collect();
    let mut access = ParquetAccessPlan::new_none(meta.num_row_groups());
    groups_within(meta, &ranges).into_iter().for_each(|g| access.scan(g));
    // (a condition alone is the one that asks for words: its pages' bounds say nothing)
    let filter = parquet.filter().filter(|f| split_conjunction(f).len() > 1).and_then(|f| adapter(files, table, &schema)?.rewrite(f).ok());
    if let Some(filter) = filter {
        let counted = ParquetFileMetrics::new(0, "", &ExecutionPlanMetricsSet::new()); // (its own: the scan's count what it prunes itself)
        access = PagePruningAccessPlanFilter::new(&filter, schema.clone()).prune_plan_with_page_index(access, &schema, meta.file_metadata().schema_descr(), meta, &counted);
    }
    let (mut out, mut base) = (vec![], 0);
    for (group, access) in meta.row_groups().iter().zip(access.inner()) {
        let rows = group.num_rows().max(0) as usize;
        match access {
            RowGroupAccess::Skip => {}
            RowGroupAccess::Scan => out.push(base..base + rows),
            RowGroupAccess::Selection(s) => out.extend(chosen_rows(s, base)),
        }
        base += rows;
    }
    match file.extension::<ParquetRowSelection>() {
        Some(s) => super::both(&out, &chosen_rows(s.selection(), 0)),
        None => out,
    }
}

/// The rows a selection takes, the first of its own being row `base`.
fn chosen_rows(s: &RowSelection, mut base: usize) -> Vec<Range<usize>> {
    let mut out = vec![];
    for r in s.iter() {
        if !r.skip {
            out.push(base..base + r.row_count);
        }
        base += r.row_count;
    }
    out
}

/// How the scan `files` reads a file of columns `file` as its table's (`table`).
fn adapter(files: &FileScanConfig, table: &SchemaRef, file: &SchemaRef) -> Option<Arc<dyn PhysicalExprAdapter>> {
    let default: Arc<dyn PhysicalExprAdapterFactory> = Arc::new(DefaultPhysicalExprAdapterFactory);
    files.expr_adapter_factory.clone().unwrap_or(default).create(table.clone(), file.clone()).ok()
}

/// The name of the file's column that the table's column `column` is, as the scan's adapter reads it (a lake's files name a renamed
/// column their own way, by field id). None for one it lacks. (Its cast is of any two fields that differ, by their ids alone too:
/// `same_type` says whether the values do.)
fn file_column(files: &FileScanConfig, table: &SchemaRef, file: &Schema, column: &str) -> Option<String> {
    let index = table.index_of(column).ok()?;
    let found = adapter(files, table, &Arc::new(file.clone()))?.rewrite(Arc::new(Column::new(column, index))).ok()?;
    let read = found.downcast_ref::<CastExpr>().map_or(&found, |c| c.expr());
    Some(read.downcast_ref::<Column>()?.name().to_string())
}

/// Whether a column of the file of type `file` holds what the table's `key` type compares as (the three string types are one).
fn same_type(file: &DataType, key: &DataType) -> bool {
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    file == key || (text(file) && text(key))
}

/// The rows of a file a filter is tried on. (A page or a few of its columns: a millisecond.)
const TRIED: usize = 1 << 15;

/// `Parquet::worth`. None: the file has no page index, or can't be read (the read itself says what is wrong).
async fn worth(scan: &DataSourceExec, ctx: &Arc<TaskContext>, keys: u64, kept: f64, most: f64) -> Option<bool> {
    let (files, parquet) = scan.downcast_to_file_source::<ParquetSource>()?;
    let largest = files.file_groups.iter().flat_map(|g| g.iter()).max_by_key(|f| f.object_meta.size)?;
    let schema = parquet.table_schema().table_schema();
    let names = |at: Vec<usize>| at.into_iter().map(|i| schema.field(i).name().as_str()).collect::<Vec<_>>();
    let read = names(parquet.projection().map_or_else(|| (0..schema.fields().len()).collect(), |p| p.column_indices()));
    let meta = paged(ctx, files, largest).await.ok()?;
    // Its conditions are worked out one after another, those of the smallest columns first (`build_row_filter`): the columns of
    // each that comes before the keys' are unpacked whole, as theirs are. (One that comes after, as the bound of a top N or a `max` over the
    // join may, is asked of the rows the keys left.)
    let filter = parquet.filter()?;
    let conditions = split_conjunction(&filter).into_iter().map(|c| {
        let columns = names(collect_columns(c).iter().map(|c| c.index()).collect());
        let leaves = meta.file_metadata().schema_descr().columns().iter().enumerate().filter(|(_, l)| columns.contains(&l.path().parts()[0].as_str())).map(|(i, _)| i);
        (leaves.flat_map(|i| meta.row_groups().iter().map(move |g| g.column(i).compressed_size())).sum::<i64>(), columns, c.expression_id() == Some(keys))
    });
    let conditions: Vec<_> = conditions.collect();
    let keys = conditions.iter().find(|(.., told)| *told)?.0;
    let by: Vec<&str> = conditions.into_iter().filter(|(size, ..)| *size <= keys).flat_map(|(_, columns, _)| columns).collect();
    let left = |kept| Some(work_left(&meta, &by, Some(&read), kept)? <= most);
    if !left(kept)? {
        return Some(false);
    }
    let rows = meta.file_metadata().num_rows() as usize;
    let share = keeps(files, parquet, ctx, largest.clone(), rows).await.ok()?;
    left(kept.max(share))
}

/// The share of the rows that `parquet`'s filter keeps of `TRIED` in the middle of `file`, one of `files`, of `rows` rows. (A filter by few keys
/// may still keep many: one product may have a third of the sales.)
async fn keeps(files: &FileScanConfig, parquet: &ParquetSource, ctx: &Arc<TaskContext>, file: PartitionedFile, rows: usize) -> datafusion::error::Result<f64> {
    let (from, n) = (rows.saturating_sub(TRIED) / 2, rows.min(TRIED));
    // (a source of its own, for `parquet`'s clones count into its metrics)
    let mut source = ParquetSource::new(parquet.table_schema().clone()).with_table_parquet_options(parquet.table_parquet_options().clone());
    if let Some(p) = parquet.filter() {
        source = source.with_predicate(p);
    }
    let only = RowSelection::from_consecutive_ranges(std::iter::once(from..from + n), rows);
    let found = chosen(files.clone(), file, only).with_source(Arc::new(source)).with_projection_indices(Some(vec![]))?.build();
    let mut found = DataSourceExec::from_data_source(found).execute(0, ctx.clone())?;
    let mut kept = 0;
    while let Some(b) = found.try_next().await? {
        kept += b.num_rows();
    }
    Ok(kept as f64 / n.max(1) as f64)
}

/// `files` with the rows `only` of `file` alone.
fn chosen(files: FileScanConfig, file: PartitionedFile, only: RowSelection) -> FileScanConfigBuilder {
    let mut file = file.with_extension(ParquetRowSelection::new(only));
    file.range = None;
    FileScanConfigBuilder::from(files).with_file_groups(vec![FileGroup::new(vec![file])])
}

/// A scan's file `file`'s footer with its page index, in the cache once read (scans read it from there).
async fn paged(ctx: &TaskContext, files: &FileScanConfig, file: &PartitionedFile) -> datafusion::error::Result<Arc<ParquetMetaData>> {
    let store = ctx.runtime_env().object_store(&files.object_store_url)?;
    let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    let hint = ctx.session_config().options().execution.parquet.metadata_size_hint; // (one read, as a scan's own)
    DFParquetMetadata::new(store.as_ref(), &file.object_meta).with_metadata_size_hint(hint).with_file_metadata_cache(Some(cache)).with_page_index_policy(Some(PageIndexPolicy::Optional)).fetch_metadata().await
}

/// The projection of `columns` (names) in a file's footer `meta`: their leaves, in the file's order of columns.
fn projection(meta: &ArrowReaderMetadata, file: &Stored, columns: &[&str]) -> Result<ProjectionMask> {
    let fields = meta.schema().fields();
    let at = columns.iter().map(|c| fields.iter().position(|f| f.name() == c).with_context(|| format!("{}: no column {c}", file.path))).collect::<Result<Vec<_>>>()?;
    Ok(ProjectionMask::roots(meta.metadata().file_metadata().schema_descr(), at))
}

/// Row group `b`'s columns `mask` of a file whose footer is `meta`, its rows `only` (all: None), in one batch. With the
/// file's page index in `meta`, a row selection reads only the pages that hold its rows.
async fn rows_of(meta: &ArrowReaderMetadata, file: &Stored, b: usize, mask: ProjectionMask, only: Option<RowSelection>) -> Result<RecordBatch> {
    let rows = meta.metadata().row_group(b).num_rows() as usize;
    let mut read = ParquetRecordBatchStreamBuilder::new_with_metadata(Reader::of(file), meta.clone()).with_row_groups(vec![b]).with_projection(mask).with_batch_size(rows.max(1));
    if let Some(only) = only {
        read = read.with_row_selection(only);
    }
    let read = read.build()?;
    let schema = read.schema().clone();
    let batches: Vec<RecordBatch> = read.try_collect().await?;
    Ok(datafusion::arrow::compute::concat_batches(&schema, &batches)?)
}

/// The position of the leaf that is the top-level column named `column` in `meta`'s schema (the page index counts
/// columns this way too): by its whole path, so a struct's own field of that name (`s.id` beside `id`) is not it.
pub(crate) fn leaf(meta: &ParquetMetaData, column: &str) -> Option<usize> { meta.file_metadata().schema_descr().columns().iter().position(|c| matches!(c.path().parts(), [p] if p == column)) }

/// Whether a range of values can hold `k`: `min` is at most `k` and `max` at least `k`, each where it is known (None: any).
fn within<T: PartialOrd + ?Sized>(min: Option<&T>, max: Option<&T>, k: &T) -> bool { min.is_none_or(|m| m <= k) && max.is_none_or(|m| k <= m) }

/// Whether a row group's min/max can contain `key` (unknown types and missing statistics: yes).
fn may_hold(stats: Option<&Statistics>, key: &ScalarValue) -> bool {
    match (stats, key) {
        (Some(Statistics::Int64(s)), ScalarValue::Int64(Some(k))) => within(s.min_opt(), s.max_opt(), k),
        (Some(Statistics::Int32(s)), ScalarValue::Int32(Some(k))) => within(s.min_opt(), s.max_opt(), k),
        (Some(Statistics::ByteArray(s)), ScalarValue::Utf8(Some(k))) => within(s.min_opt().map(|m| m.data()), s.max_opt().map(|m| m.data()), k.as_bytes()),
        _ => true,
    }
}

/// The pages of a column's offset index, as `(first_row, rows)` each, if `locations` are what `keep_load` holds an index to
/// be: the first page at row 0, each page's first row past the last one's, all within the row group's `group_rows`. None
/// otherwise (an index that lies: the block is read whole instead).
fn page_rows(locations: &[PageLocation], group_rows: usize) -> Option<Vec<(usize, usize)>> {
    let firsts = locations.iter().map(|p| usize::try_from(p.first_row_index).ok()).collect::<Option<Vec<usize>>>()?;
    let (first, last) = (*firsts.first()?, *firsts.last()?);
    if first != 0 || last >= group_rows || !firsts.windows(2).all(|w| w[0] < w[1]) {
        return None;
    }
    Some(firsts.iter().enumerate().map(|(p, &from)| (from, firsts.get(p + 1).copied().unwrap_or(group_rows) - from)).collect())
}

/// The pages `(first_row, rows)` of `pages` that may hold `k`, by each page's bounds (`bounds`: its min and max, None where
/// the index has none). A null page holds nothing, and a page whose bound is missing may hold any. None unless `index` has
/// a page for each of `pages`.
fn pages_within<'a, T: PartialOrd + ?Sized + 'a>(pages: &[(usize, usize)], index: &ColumnIndex, bounds: impl Fn(usize) -> (Option<&'a T>, Option<&'a T>), k: &T) -> Option<Vec<(usize, usize)>> {
    if index.num_pages() as usize != pages.len() {
        return None;
    }
    let mut out = vec![];
    for (p, &page) in pages.iter().enumerate() {
        let (min, max) = bounds(p);
        if !index.is_null_page(p) && within(min, max, k) {
            out.push(page);
        }
    }
    Some(out)
}

/// A file, read by byte range where it is.
struct Reader(Arc<dyn datafusion::object_store::ObjectStore>, datafusion::object_store::path::Path, u64);

impl Reader {
    fn of(f: &Stored) -> Self { Reader(f.store.clone(), f.path.clone(), f.bytes) }
}

impl AsyncFileReader for Reader {
    fn get_bytes(&mut self, range: std::ops::Range<u64>) -> BoxFuture<'_, datafusion::parquet::errors::Result<bytes::Bytes>> {
        use datafusion::object_store::ObjectStoreExt;
        async move { self.0.get_range(&self.1, range).await.map_err(|e| datafusion::parquet::errors::ParquetError::External(Box::new(e))) }.boxed()
    }

    /// Ranges of the file together (a row's pages, one per column): the store merges near ones and fetches the rest at
    /// once (`ObjectStore::get_ranges`), where parquet's own default awaits each in turn, a round trip apiece.
    fn get_byte_ranges(&mut self, ranges: Vec<std::ops::Range<u64>>) -> BoxFuture<'_, datafusion::parquet::errors::Result<Vec<bytes::Bytes>>> {
        async move { self.0.get_ranges(&self.1, &ranges).await.map_err(|e| datafusion::parquet::errors::ParquetError::External(Box::new(e))) }.boxed()
    }

    /// The footer as `options` ask for it, with the page index they name, as Parquet's own readers read it: without it a
    /// row read by its place (`read_rows`) reads its row group's every column whole.
    fn get_metadata<'a>(&'a mut self, options: Option<&'a ArrowReaderOptions>) -> BoxFuture<'a, datafusion::parquet::errors::Result<Arc<ParquetMetaData>>> {
        let size = self.2;
        let read = datafusion::parquet::file::metadata::ParquetMetaDataReader::new();
        let read = match options {
            Some(o) => read.with_metadata_options(Some(o.metadata_options().clone())).with_column_index_policy(o.column_index_policy()).with_offset_index_policy(o.offset_index_policy()),
            None => read,
        };
        async move { Ok(Arc::new(read.load_and_finish(self, size).await?)) }.boxed()
    }
}

/// A file's columns are read from its bytes as the table is read: strings straight to views (see `read_schema`).
impl Columns for Parquet {
    fn open(&self, parts: Parts) -> Result<Box<dyn OpenFile>> {
        use datafusion::arrow::datatypes::DataType;
        let file = ParquetRecordBatchReaderBuilder::try_new(parts.clone())?.schema().clone();
        let views = file.fields().iter().map(|f| match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => Arc::new(f.as_ref().clone().with_data_type(DataType::Utf8View)),
            _ => f.clone(),
        });
        let hint = Arc::new(Schema::new_with_metadata(views.collect::<Vec<_>>(), file.metadata().clone()));
        let meta = ArrowReaderMetadata::load(&parts, ArrowReaderOptions::new().with_schema(hint))?;
        Ok(Box::new(Open(parts, meta, None)))
    }

    fn fetch<'a>(&'a self, file: &'a Stored, e_tag: &'a str, columns: &'a [&'a str], within: Option<&'a [(u64, u64)]>) -> BoxFuture<'a, Result<Parts>> { fetched(file, e_tag, columns, within).boxed() }
}

impl Length for Parts {
    fn len(&self) -> u64 { self.size() }
}

impl ChunkReader for Parts {
    type T = bytes::buf::Reader<bytes::Bytes>;

    fn get_read(&self, start: u64) -> datafusion::parquet::errors::Result<Self::T> { self.at(start).map(bytes::Buf::reader).ok_or_else(|| unread(start)) }

    fn get_bytes(&self, start: u64, length: usize) -> datafusion::parquet::errors::Result<bytes::Bytes> { self.at(start).filter(|b| b.len() >= length).map(|b| b.slice(..length)).ok_or_else(|| unread(start)) }
}

fn unread(start: u64) -> ParquetError { ParquetError::EOF(format!("the bytes from {start} on weren't read of this file")) }

/// What one request of a file's tail asks for, in which its footer nearly always is.
const TAIL: u64 = 64 << 10;
/// The bytes between two column chunks that one request reads past rather than two be made, and the most one asks for.
const PAST: u64 = 1 << 20;
const TOGETHER: u64 = 16 << 20;
/// How many of those requests are out at once.
const AT_ONCE: usize = 4;

/// `Columns::fetch` of a Parquet file: its footer, and the named columns' chunks.
async fn fetched(file: &Stored, e_tag: &str, columns: &[&str], within: Option<&[(u64, u64)]>) -> Result<Parts> {
    use futures::StreamExt;
    let tail = |n: u64| file.part(e_tag, Some(file.bytes.saturating_sub(n)..file.bytes));
    let mut end = tail(TAIL).await?;
    let told = end.len().checked_sub(8).with_context(|| format!("{}: no Parquet file is this short", file.path))?;
    let footer = 8 + u64::from(u32::from_le_bytes(end[told..told + 4].try_into()?));
    if footer > end.len() as u64 {
        anyhow::ensure!(footer <= file.bytes, "{}: its footer says it is longer than the file", file.path);
        end = tail(footer).await?;
    }
    let meta = datafusion::parquet::file::metadata::ParquetMetaDataReader::decode_metadata(&end[end.len() - footer as usize..end.len() - 8])?;
    let groups = within.map(|w| groups_within(&meta, w));
    let groups = meta.row_groups().iter().enumerate().filter(|(i, _)| groups.as_ref().is_none_or(|g| g.contains(i)));
    let chunks = groups.flat_map(|(_, g)| g.columns()).filter(|c| c.column_path().parts().first().is_some_and(|root| columns.contains(&root.as_str())));
    let here = file.bytes - end.len() as u64;
    let mut chunks: Vec<(u64, u64)> = chunks.map(|c| c.byte_range()).filter(|&(at, _)| at < here).collect(); // (a small file came whole)
    chunks.sort_unstable();
    let mut asked: Vec<std::ops::Range<u64>> = vec![];
    for (at, n) in chunks {
        match asked.last_mut() {
            Some(last) if at <= last.end + PAST && at + n - last.start <= TOGETHER => last.end = last.end.max(at + n),
            _ => asked.push(at..at + n),
        }
    }
    let read = futures::stream::iter(asked).map(|r| async move { anyhow::Ok((r.start, file.part(e_tag, Some(r)).await?)) }).buffer_unordered(AT_ONCE);
    let mut parts: Vec<_> = read.try_collect().await?;
    parts.push((here, end));
    Ok(Parts::of(file.bytes, parts))
}

/// A file's bytes and their footer, and the row groups read of it (None: all).
struct Open(Parts, ArrowReaderMetadata, Option<Vec<usize>>);

impl OpenFile for Open {
    fn schema(&self) -> SchemaRef { self.1.schema().clone() }

    fn estimate(&self, columns: &[usize]) -> usize { estimate(self.1.metadata(), &ProjectionMask::roots(self.1.parquet_schema(), columns.iter().copied()), self.2.as_deref()) }

    fn read(&self, columns: &[usize], batch: usize) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> {
        let b = ParquetRecordBatchReaderBuilder::new_with_metadata(self.0.clone(), self.1.clone());
        let mask = ProjectionMask::roots(b.parquet_schema(), columns.iter().copied());
        let b = match &self.2 {
            Some(groups) => b.with_row_groups(groups.clone()),
            None => b,
        };
        Ok(Box::new(b.with_projection(mask).with_batch_size(batch).build()?.map(|b| b.map_err(anyhow::Error::from))))
    }

    fn within(&mut self, ranges: &[(u64, u64)]) -> Result<()> {
        self.2 = Some(groups_within(self.1.metadata(), ranges));
        Ok(())
    }
}

/// Where row group `g` starts, as a range of a file is asked which row groups are its own (`groups_within`, and DataFusion's reader).
pub(crate) fn start(g: &datafusion::parquet::file::metadata::RowGroupMetaData) -> u64 {
    let c = g.column(0);
    c.dictionary_page_offset().unwrap_or_else(|| c.data_page_offset()).max(0) as u64
}

/// The row groups a scan of `ranges` of a file reads: those whose first page (its first column's dictionary page, or
/// else its first data page) starts in one of them, as DataFusion's Parquet reader picks them for a file's byte range
/// (`prune_by_range`), so a split read from memory (`hot.rs`) holds the rows its read from the file would.
pub(crate) fn groups_within(meta: &ParquetMetaData, ranges: &[(u64, u64)]) -> Vec<usize> {
    meta.row_groups().iter().enumerate().filter(|(_, g)| ranges.iter().any(|&(from, to)| (from..to).contains(&start(g)))).map(|(i, _)| i).collect()
}

/// About the bytes the columns `mask` takes decode to, from the file's footer: each column chunk's uncompressed bytes,
/// and at least its rows times what a value takes once decoded (a dictionary's indices decode to whole values; a string
/// to a 16-byte view beside its bytes). `groups`: of those row groups only.
fn estimate(meta: &ParquetMetaData, mask: &ProjectionMask, groups: Option<&[usize]>) -> usize {
    use datafusion::parquet::basic::Type;
    let columns = meta.file_metadata().schema_descr().columns();
    let mut bytes = 0usize;
    for (_, g) in meta.row_groups().iter().enumerate().filter(|(i, _)| groups.is_none_or(|gs| gs.contains(i))) {
        let rows = g.num_rows().max(0) as usize;
        for (i, c) in columns.iter().enumerate().filter(|(i, _)| mask.leaf_included(*i)) {
            let raw = g.column(i).uncompressed_size().max(0) as usize;
            bytes += match c.physical_type() {
                Type::BYTE_ARRAY => raw + rows * 16,
                Type::BOOLEAN => raw.max(rows / 8),
                Type::INT32 | Type::FLOAT => raw.max(rows * 4),
                Type::INT64 | Type::DOUBLE => raw.max(rows * 8),
                Type::INT96 => raw.max(rows * 16), // (read as a timestamp of 8 bytes, or 12 kept: the larger)
                Type::FIXED_LEN_BYTE_ARRAY => raw.max(rows * c.type_length().max(1) as usize),
            };
        }
    }
    bytes
}

impl Take for Parquet {
    fn again(&self, scan: &DataSourceExec) -> Option<(FileScanConfig, Arc<dyn ExecutionPlan>)> {
        let (files, parquet) = scan.downcast_to_file_source::<ParquetSource>()?;
        if files.file_groups.iter().flat_map(|g| g.files()).any(|f| f.extension::<ParquetAccessPlan>().is_some()) {
            return None; // (a row selection could not join a file's own access plan)
        }
        let all = DataSourceExec::from_data_source(FileScanConfigBuilder::from(files.clone()).with_source(Arc::new(parquet.with_predicate(datafusion::physical_expr::expressions::lit(true)))).build());
        Some((files.clone(), all))
    }

    fn at(&self, ctx: Arc<TaskContext>, files: FileScanConfig, file: PartitionedFile, rows: Vec<usize>) -> BoxFuture<'static, datafusion::error::Result<Arc<dyn ExecutionPlan>>> {
        async move {
            let meta = paged(&ctx, &files, &file).await?; // (so only the rows' pages are read)
            let selection = RowSelection::from_consecutive_ranges(rows.iter().map(|r| *r..*r + 1), meta.file_metadata().num_rows() as usize);
            Ok(DataSourceExec::from_data_source(chosen(files, file, selection).build()) as Arc<dyn ExecutionPlan>)
        }
        .boxed()
    }
}

/// `rows` as a Parquet row selection.
fn selection(rows: &Rows) -> RowSelection {
    if let Some(at) = rows.only {
        return RowSelection::from_consecutive_ranges(at.iter().filter(|p| **p < rows.count).map(|p| *p as usize..*p as usize + 1), rows.count as usize);
    }
    let kept = kept(rows.gone, rows.count);
    match rows.range {
        Some((from, to)) => kept.intersection(&RowSelection::from_consecutive_ranges(std::iter::once(from as usize..to.min(rows.count) as usize), rows.count as usize)),
        None => kept,
    }
}

/// The rows a file keeps, as a row selection: all of its `rows` but the positions `gone`.
fn kept(gone: &[u64], rows: u64) -> RowSelection {
    let (mut out, mut at) = (vec![], 0u64);
    for &g in gone.iter().filter(|g| **g < rows) {
        if g > at {
            out.push(RowSelector::select((g - at) as usize));
        }
        if g >= at {
            out.push(RowSelector::skip(1));
            at = g + 1;
        }
    }
    if rows > at {
        out.push(RowSelector::select((rows - at) as usize));
    }
    out.into()
}

/// A text column whose word lists the file carries (`Indexed::words`): its lists as its rows are written, and where each
/// segment went in the file (`at`: offset and length), in the order written.
struct WordsOf {
    column: usize,
    name: String,
    lists: words::Lists,
    at: Vec<(u64, u64)>,
    common: Vec<Vec<u8>>, // (each segment's common words, written together at the file's end)
    held: usize, // the lists' bytes so far, as a reader goes through them, and their text's
    text: usize,
    off: bool, // (too many words for its text: the file has no lists of it)
}

/// A column whose lists hold more than a `DENSE`th of its text's bytes, once there are `JUDGED` of it, gets none: it is of ids or hashes, each row's
/// its own, and asking such lists takes longer than reading the text (five million hashes: 325 ms, not 150).
const DENSE: usize = 8;
const JUDGED: usize = 1 << 20;

impl WordsOf {
    /// Adds the column of `rows` to its lists.
    fn add(&mut self, rows: &[RecordBatch]) -> Result<()> {
        if self.off {
            return Ok(());
        }
        rows.iter().try_for_each(|b| self.lists.add(b.column(self.column)))
    }

    /// Writes `segments` where the file is now, unless the column's lists turn out too big for its text: then it has none.
    fn put(&mut self, segments: Vec<words::Encoded>, w: &mut SerializedFileWriter<Vec<u8>>) -> Result<()> {
        for s in segments {
            (self.held, self.text) = (self.held + s.held, self.text + s.text);
            if self.text >= JUDGED && self.held * DENSE > self.text {
                (self.off, self.lists, self.at, self.common) = (true, words::Lists::new(), vec![], vec![]);
                break;
            }
            self.at.push(put(w, &s.whole)?);
            self.common.push(s.common);
        }
        Ok(())
    }
}

/// Where a column's lists are in the file: its segments', and their common words' (`words::Encoded`).
#[derive(Serialize, Deserialize)]
struct Placed {
    segments: Vec<(u64, u64)>,
    common: Vec<(u64, u64)>,
}

/// The footer's key for the word lists (`WORDS`): each column's lists' offsets and lengths. One struct for writing and reading.
#[derive(Serialize, Deserialize)]
struct WordsKey {
    v: u64,
    columns: BTreeMap<String, Placed>,
    /// The columns asked for that got no lists: of ids or hashes (`DENSE`), or with no text at all. A file that names one here
    /// lacks nothing (`lacks`), so a REINDEX doesn't write it again (invariant 604).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    none: Vec<String>,
}

/// The footer's key that says where a file's word lists are.
const WORDS: &str = "pondra.words";

/// The word lists to carry: each of `names` that the schema holds at its top level as text (Utf8, LargeUtf8 or Utf8View). One
/// left out, a name not there or of another type, is left out without an error, as the Bloom filters are.
fn words_of(schema: &Schema, names: &[String]) -> Vec<WordsOf> {
    names
        .iter()
        .filter_map(|name| {
            let column = schema.index_of(name).ok()?;
            let text = matches!(schema.field(column).data_type(), datafusion::arrow::datatypes::DataType::Utf8 | datafusion::arrow::datatypes::DataType::LargeUtf8 | datafusion::arrow::datatypes::DataType::Utf8View);
            text.then(|| WordsOf { column, name: name.clone(), lists: words::Lists::new(), at: vec![], common: vec![], held: 0, text: 0, off: false })
        })
        .collect()
}

/// A file being written. It begins once it has the rows its columns are judged by (`LOOKED`), or at its end.
struct Writer {
    schema: SchemaRef,
    keys: Vec<String>,
    blooms: Vec<String>, // (the index's columns: a Bloom filter each, `indexed_writer`)
    words: Vec<WordsOf>, // (the index's text columns: their word lists, `put_lists`)
    first: Vec<RecordBatch>,
    waits: (usize, usize), // their rows and bytes
    w: Option<File>,
}

/// A file being written: `ArrowWriter`'s own steps, with the columns of the row group under way in hand, so that several threads can encode them.
struct File {
    w: SerializedFileWriter<Vec<u8>>,
    factory: ArrowRowGroupWriterFactory,
    schema: SchemaRef,
    parts: Vec<usize>,     // how many of the file's columns each of the schema's is (a struct's are several)
    group: Vec<Vec<ArrowColumnWriter>>, // the row group under way, the parts of each column (empty: none is under way)
    rows: usize,           // the rows in it
}

impl File {
    /// Each column's bytes encoded so far, in the row group under way (not `memory_size`: a file is cut by these, as `ArrowWriter` cuts it).
    fn estimate(&self) -> usize { self.group.iter().flatten().map(|c| c.get_estimated_total_bytes()).sum() }
    fn bytes(&self) -> usize { self.w.bytes_written() + self.estimate() }
    /// How many more rows the row group under way takes: `ArrowWriter::write`'s cut (parquet 59.3.0, `arrow_writer/mod.rs`).
    fn room(&self) -> usize {
        let props = self.w.properties();
        let rows = props.max_row_group_row_count().unwrap_or(usize::MAX).saturating_sub(self.rows);
        match props.max_row_group_bytes() {
            Some(max) if self.rows > 0 => {
                let estimate = self.estimate();
                let bytes = if estimate >= max { 0 } else { (max - estimate).checked_div(estimate / self.rows).unwrap_or(usize::MAX) };
                rows.min(bytes)
            }
            _ => rows,
        }
    }
    /// Starts the row group under way: its column writers, as `ArrowWriter` makes them, split into each column's parts.
    fn begin_group(&mut self) -> Result<()> {
        let mut columns = self.factory.create_column_writers(self.w.flushed_row_groups().len())?.into_iter();
        self.group = self.parts.iter().map(|&n| columns.by_ref().take(n).collect()).collect();
        Ok(())
    }
    /// Writes `rows` in order, cutting them into row groups as `ArrowWriter` does. With more than one thread a cut is
    /// several batches, so that each column of it is encoded on a thread of its own (the same bytes: a column is one thread's).
    fn write(&mut self, rows: &[RecordBatch], threads: usize) -> Result<()> {
        let mut todo: VecDeque<RecordBatch> = rows.iter().filter(|b| b.num_rows() > 0).cloned().collect();
        while !todo.is_empty() {
            if self.group.is_empty() {
                self.begin_group()?;
            }
            let room = self.room();
            if room == 0 {
                self.end_group(threads)?;
                continue;
            }
            // (the first cut of a group takes one batch: there is no mean yet to cut the next by, and a batch may be all of it)
            let empty = self.rows == 0;
            let (mut cut, mut taken, mut cut_bytes) = (vec![], 0, 0);
            while taken < room {
                let Some(b) = todo.pop_front() else { break };
                let want = room - taken;
                let head = if b.num_rows() > want {
                    todo.push_front(b.slice(want, b.num_rows() - want));
                    b.slice(0, want)
                } else {
                    b
                };
                taken += head.num_rows();
                cut_bytes += crate::answer::size(&head);
                cut.push(head);
                // (it ends after the batch that passes a row group's bytes, so a group passes them by one cut at most)
                if threads <= 1 || empty || cut_bytes >= ROW_GROUP_BYTES {
                    break;
                }
            }
            let fields = self.schema.fields().clone();
            let cut = &cut;
            let bytes = self.bytes();
            crate::spawns::share(threads, self.group.iter_mut().zip(fields.iter().enumerate()), bytes, |(parts, (i, field))| {
                for b in cut {
                    let leaves = compute_leaves(field.as_ref(), b.column(i))?;
                    for (w, leaf) in parts.iter_mut().zip(&leaves) {
                        w.write(leaf)?;
                    }
                }
                Ok(())
            })?;
            self.rows += taken;
            if self.room() == 0 {
                self.end_group(threads)?;
            }
        }
        Ok(())
    }
    /// Closes the row group under way: each column's chunks (on `threads` threads), appended in order as one row group.
    fn end_group(&mut self, threads: usize) -> Result<()> {
        if self.group.is_empty() {
            return Ok(());
        }
        let group = std::mem::take(&mut self.group);
        let bytes = self.bytes();
        let closed: Vec<Mutex<Vec<ArrowColumnChunk>>> = group.iter().map(|_| Mutex::new(vec![])).collect();
        crate::spawns::share(threads, group.into_iter().enumerate(), bytes, |(i, parts)| {
            let chunks = parts.into_iter().map(|c| Ok(c.close()?)).collect::<Result<Vec<_>>>()?;
            *closed[i].lock().map_err(|_| anyhow!("a column's chunks were lost"))? = chunks; // (each slot is set once, by its own column)
            Ok(())
        })?;
        let mut row_group = self.w.next_row_group()?;
        for chunk in closed.into_iter().flat_map(|c| c.into_inner().unwrap_or_else(|poisoned| poisoned.into_inner())) {
            chunk.append_to_row_group(&mut row_group)?;
        }
        row_group.close()?;
        self.rows = 0;
        Ok(())
    }
}

impl Writer {
    /// Begins the file with the rows that waited.
    fn begin(&mut self) -> Result<()> {
        let first = std::mem::take(&mut self.first);
        let (w, factory) = indexed_writer(self.schema.clone(), &self.keys, &first, &self.blooms)?.into_serialized_writer()?;
        let mut parts = vec![0; self.schema.fields().len()];
        for leaf in 0..w.schema_descr().num_columns() {
            parts[w.schema_descr().get_column_root_idx(leaf)] += 1;
        }
        let mut f = File { w, factory, schema: self.schema.clone(), parts, group: vec![], rows: 0 };
        for b in &first {
            f.write(std::slice::from_ref(b), 1)?;
        }
        self.w = Some(f);
        Ok(())
    }

    /// Writes the segments the lists have finished into the file, where it is now: between two row groups, since a row group is
    /// written whole when it is closed. `write_all` counts the bytes, so the footer's offsets hold. Nothing until the file has begun.
    fn put_lists(&mut self) -> Result<()> {
        let Some(f) = self.w.as_mut() else { return Ok(()) };
        for x in &mut self.words {
            let done = x.lists.done();
            x.put(done, &mut f.w)?;
        }
        Ok(())
    }

    /// At the file's end: its last row group closed, the lists' rest written beside the footer, then every segment's common words
    /// (one short read), and the key that says where they are.
    fn end_lists(&mut self) -> Result<()> {
        let f = self.w.as_mut().expect("begun");
        f.end_group(1)?; // (the group under way first: `SerializedFileWriter::finish` doesn't)
        let (mut columns, mut none) = (BTreeMap::new(), vec![]);
        for x in &mut self.words {
            let rest = std::mem::take(&mut x.lists).finish();
            x.put(rest, &mut f.w)?;
            let common = std::mem::take(&mut x.common).iter().map(|c| put(&mut f.w, c)).collect::<Result<_>>()?;
            match x.at.is_empty() {
                true => none.push(x.name.clone()),
                false => drop(columns.insert(x.name.clone(), Placed { segments: x.at.clone(), common })),
            }
        }
        if !columns.is_empty() || !none.is_empty() {
            f.w.append_key_value_metadata(KeyValue::new(WORDS.into(), serde_json::to_string(&WordsKey { v: 1, columns, none })?));
        }
        Ok(())
    }

    /// The columns whose word lists the file carries: those with a segment written.
    fn words_kept(&self) -> Vec<String> { self.words.iter().filter(|x| !x.at.is_empty()).map(|x| x.name.clone()).collect() }
}

/// `bytes` written where the file is now: their place in it.
fn put(w: &mut SerializedFileWriter<Vec<u8>>, bytes: &[u8]) -> Result<(u64, u64)> {
    let at = w.bytes_written() as u64;
    w.write_all(bytes)?;
    Ok((at, bytes.len() as u64))
}

impl TableWriter for Writer {
    fn write(&mut self, b: &RecordBatch) -> Result<()> {
        if self.w.is_some() {
            return self.write_apart(std::slice::from_ref(b), 1);
        }
        // (the lists of the rows that wait are the file's too)
        for x in &mut self.words {
            x.add(std::slice::from_ref(b))?;
        }
        self.first.push(b.clone());
        self.waits = (self.waits.0 + b.num_rows(), self.waits.1 + crate::answer::size(b));
        if self.waits.0 >= LOOKED {
            self.begin()?;
        }
        Ok(())
    }
    fn write_apart(&mut self, rows: &[RecordBatch], threads: usize) -> Result<()> {
        let mut at = 0;
        while at < rows.len() && self.w.is_none() {
            self.write(&rows[at])?;
            at += 1;
        }
        let (Some(f), rows) = (&mut self.w, &rows[at..]) else { return Ok(()) };
        if rows.is_empty() {
            return Ok(());
        }
        if self.words.is_empty() || threads <= 1 {
            self.words.iter_mut().try_for_each(|x| x.add(rows))?;
            f.write(rows, threads)?;
            return self.put_lists();
        }
        // (one of the threads lists the words, the others encode: both are over before an error is returned)
        let (words, bytes) = (&mut self.words, f.bytes());
        let (listed, written) = std::thread::scope(|s| {
            let listing = s.spawn(|| crate::machine::own_work(bytes, || words.iter_mut().try_for_each(|x| x.add(rows))));
            let written = f.write(rows, threads - 1);
            (listing.join().unwrap_or_else(|_| Err(anyhow!("the thread that listed a file's words panicked"))), written)
        });
        listed.and(written)?;
        self.put_lists()
    }
    fn end_apart(&mut self, threads: usize) -> Result<()> { self.w.as_mut().map_or(Ok(()), |f| f.end_group(threads)) }
    fn bytes(&self) -> usize { self.w.as_ref().map_or(self.waits.1, |f| f.bytes()) }
    // (the writer only appends, and counts what it wrote itself: what reached its sink is final; what its own buffer
    // still holds reaches the emptied sink after it)
    fn written(&mut self, at_least: usize) -> Vec<u8> {
        match &mut self.w {
            Some(f) if f.w.inner().len() >= at_least.max(1) => std::mem::take(f.w.inner_mut()),
            _ => vec![],
        }
    }
    fn finish(mut self: Box<Self>) -> Result<Finished> {
        if self.w.is_none() {
            self.begin()?;
        }
        self.end_lists()?;
        let words = self.words_kept();
        let mut f = self.w.take().expect("begun");
        let footer = f.w.finish()?; // (its statistics: the file's min and max, without a second pass)
        Ok(Finished { bytes: std::mem::take(f.w.inner_mut()), stats: Box::new(footer), words })
    }
}

/// Does a file, whose footer is `md`, lack some of what `want` asks of a file written now? A Bloom filter that a row group hasn't,
/// or word lists its key neither places nor says it has `none` of (`WordsKey`). A column the file doesn't hold (added to the
/// table since) is no lack: its rows there are all alike.
pub fn lacks(md: &ParquetMetaData, want: &super::Indexed) -> bool {
    let schema = md.file_metadata().schema_descr();
    let place = |name: &String| (0..schema.num_columns()).find(|i| schema.column(*i).path().parts() == [name.as_str()]);
    let filtered = |i: usize| md.row_groups().iter().all(|g| g.column(i).bloom_filter_offset().is_some());
    let key = md.file_metadata().key_value_metadata().and_then(|kvs| kvs.iter().find(|kv| kv.key == WORDS));
    let key: Option<WordsKey> = key.and_then(|kv| serde_json::from_str(kv.value.as_deref()?).ok());
    let listed = |name: &String| key.as_ref().is_some_and(|k| k.columns.contains_key(name) || k.none.contains(name));
    want.blooms.iter().any(|b| place(b).is_some_and(|i| !filtered(i))) || want.words.iter().any(|w| place(w).is_some() && !listed(w))
}

/// Where column `column`'s word lists are in a file of `bytes` bytes, whose footer is `md`, as `end_lists` wrote it
/// (`words::Segment::of` reads one). None when the file has no lists for it, or its key can't be understood (not JSON, another
/// version, a range empty, past the file, overflowing, or overlapping or before the one before it, or the common words not together): such a file is read whole,
/// never an error.
pub fn word_lists(md: &ParquetMetaData, column: &str, bytes: u64) -> Option<Listed> {
    let kv = md.file_metadata().key_value_metadata()?.iter().find(|kv| kv.key == WORDS)?;
    let key: WordsKey = serde_json::from_str(kv.value.as_deref()?).ok()?;
    let placed = key.columns.get(column).filter(|p| key.v == 1 && !p.segments.is_empty() && p.segments.len() == p.common.len())?;
    let ranges = |spans: &[(u64, u64)]| {
        let mut out: Vec<Range<u64>> = Vec::with_capacity(spans.len());
        for &(at, len) in spans {
            let end = at.checked_add(len)?;
            if len == 0 || end > bytes || out.last().is_some_and(|p| at < p.end) {
                return None;
            }
            out.push(at..end);
        }
        Some(out)
    };
    let rows = md.file_metadata().num_rows().max(0) as usize;
    Some(Listed { rows, left: vec![0..rows], segments: ranges(&placed.segments)?, common: ranges(&placed.common).filter(|c| c.windows(2).all(|c| c[0].end == c[1].start))? })
}

/// A footer's statistics (`manifest::from_footer`, `manifest::sizes`, `manifest::split_offsets`).
impl FileStats for ParquetMetaData {
    fn range(&self, schema: &Schema, name: &str) -> Option<(ScalarValue, ScalarValue)> { crate::manifest::from_footer(self, schema, name) }
    fn sizes(&self) -> BTreeMap<String, u64> { crate::manifest::sizes(self) }
    fn split_offsets(&self) -> Vec<u64> { crate::manifest::split_offsets(self) }
}

/// A row group at most, as the writer counts it (`writer`).
pub const ROW_GROUP_BYTES: usize = 64 << 20;

/// A keyed table's data and dictionary pages at most, as the writer counts them (encoded, before the codec). A lookup
/// reads its row's page of each column and that column's dictionary page (`BlockIndex::read_rows`): at Parquet's 1 MB
/// each, P1's 26-column spans decoded about 5 MB for one row, 17.5 ms P50; at 64 KB, 8.3 ms, with the bench's scans,
/// the write cost and the files' size within 1% (16 KB: 7.1 ms, files 4.5% bigger).
const KEYED_PAGE: usize = 64 << 10;

/// Any other table's data pages at most, counted the same way. A read of a few rows (a top-N's other columns, the rows a view's
/// run touches) unpacks the pages they are in. A quarter of Parquet's 1 MB: a thousand rows anywhere in ten million of 130
/// bytes take half the time, and scans as long as they did (TPC-H and TPC-DS from files level, files 1.4% bigger); at 64 KB
/// scans took 6-10% longer, files 5% bigger.
const PAGE: usize = 256 << 10;

/// Parquet writer. Keyed tables are written for lookups as well as scans — sorted by key (see
/// `latest_sql`), with a bloom filter per key column, and in small row groups and pages (`KEYED_PAGE`), so reading
/// one key touches one page instead of a million rows. A key of one column has no dictionary: its values are unique in
/// a file, so the dictionary would be the column again, read whole by every lookup of the file.
///
/// Every table's row groups hold at most `ROW_GROUP_BYTES` as the writer counts them (about 40 MB
/// written): a scan holds a row group's columns while it decodes it, so a million rows of a wide
/// table held hundreds of MB a partition (ClickBench's 105 columns on four cores: a top-10 of every
/// column peaked at 1.9 GB, and a node in a 1.6 GB container was killed; 1.0 GB in groups of this
/// size, and faster). A narrower table's million rows stay one group (TPC-H's lineitem: 34 MB).
///
/// `first` is what the file begins with, which its columns of numbers are encoded by (`packs`).
pub fn writer(schema: SchemaRef, keys: &[String], first: &[RecordBatch]) -> Result<ArrowWriter<Vec<u8>>> { indexed_writer(schema, keys, first, &[]) }

/// `writer`, and a Bloom filter (at `BLOOM_FPP`) for each of `blooms` that the schema holds at its top level with a type
/// `blooms_for` allows, and that no key has (a key's filter is above). One left out, a name not in the schema or a type it
/// can't take, is left out without an error: the writer decides from its own schema. With none, the same bytes as `writer`.
pub fn indexed_writer(schema: SchemaRef, keys: &[String], first: &[RecordBatch], blooms: &[String]) -> Result<ArrowWriter<Vec<u8>>> {
    let mut props = WriterProperties::builder().set_compression(codec()).set_max_row_group_bytes(Some(ROW_GROUP_BYTES)).set_data_page_size_limit(PAGE);
    if !keys.is_empty() {
        props = props.set_max_row_group_row_count(Some(256 << 10)).set_data_page_size_limit(KEYED_PAGE).set_dictionary_page_size_limit(KEYED_PAGE);
    }
    for k in keys {
        props = props.set_column_bloom_filter_enabled(k.as_str().into(), true);
    }
    if let [k] = keys {
        props = props.set_column_dictionary_enabled(k.as_str().into(), false);
    }
    for b in blooms.iter().filter(|b| !keys.contains(*b)) {
        if schema.field_with_name(b).is_ok_and(|f| blooms_for(f.data_type())) {
            props = props.set_column_bloom_filter_enabled(b.as_str().into(), true).set_column_bloom_filter_fpp(b.as_str().into(), BLOOM_FPP);
        }
    }
    for path in packed(&schema, first)? {
        props = props.set_column_dictionary_enabled(path.clone(), false).set_column_encoding(path, Encoding::DELTA_BINARY_PACKED);
    }
    // System columns: row ids count up, deltas of a few bits each; versions and times repeat per
    // commit, and plain values the codec squeezes are what costs least to write (the files come
    // out the size they were without them). A version is packed when the file's first one is (`versions`).
    let version = first.iter().find_map(|b| b.column_by_name(crate::text::VERSION)?.as_any().downcast_ref::<Int64Array>()?.iter().flatten().next());
    for c in crate::text::NAMES.iter().filter(|c| schema.index_of(c).is_ok()) {
        let path: ColumnPath = (*c).into();
        let encoding = match *c {
            crate::text::ROW_ID => Encoding::DELTA_BINARY_PACKED,
            crate::text::VERSION => versions(version),
            _ => Encoding::PLAIN,
        };
        props = props.set_column_dictionary_enabled(path.clone(), false).set_column_encoding(path, encoding);
    }
    Ok(ArrowWriter::try_new_with_options(vec![], schema, plain(props.build()))?)
}

/// The false-positive rate of an index's Bloom filter: one lookup in a hundred of an absent value reads a row group it needn't.
pub const BLOOM_FPP: f64 = 0.01;

/// The types an index's Bloom filter is written for: text, binary, whole numbers of 32 and 64 bits and decimals. Not dates,
/// times, floats or booleans: a range already skips a file or a row group by a date or a time, and the others hold so few
/// values, or `=` on them is so rare, that a filter wouldn't skip more than the range does. Not 8 or 16 bits either (few
/// values), nor nested types.
pub fn blooms_for(t: &datafusion::arrow::datatypes::DataType) -> bool {
    use datafusion::arrow::datatypes::DataType::*;
    matches!(t, Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView | FixedSizeBinary(_) | Decimal128(..) | Int32 | Int64 | UInt32 | UInt64)
}

/// The encoding of a file's `_version` column, by the first version it holds (`first`, none: PLAIN). Commits are a few
/// bytes of a number, and one byte that isn't zero is what ZSTD's fastest level packs worst: a million rows of commit 5
/// (`05 00 00 00 00 00 00 00`) take 340 KB and 27 ms written, of commit 1,234 4 KB and 5 ms. DELTA_BINARY_PACKED takes 4 KB
/// and 9 ms whatever the number, so it is used for one byte that isn't zero; a number of two or more is PLAIN, as it was.
pub fn versions(first: Option<i64>) -> Encoding {
    match first {
        Some(v) if (v as u64).to_le_bytes().iter().filter(|b| **b != 0).count() == 1 => Encoding::DELTA_BINARY_PACKED,
        _ => Encoding::PLAIN,
    }
}

/// How many of a file's first rows its columns of numbers are judged by (`packs`).
const LOOKED: usize = 4096;

/// The columns of whole numbers (integers, dates, times, decimals of up to 18 digits) that a file beginning with `first` holds
/// bit-packed: `packs`, by what they hold there. (One inside a list or a struct is left as it is.)
fn packed(schema: &Schema, first: &[RecordBatch]) -> Result<Vec<ColumnPath>> {
    let file = datafusion::parquet::arrow::ArrowSchemaConverter::new().convert(schema)?;
    let numbers = file.columns().iter().filter(|c| matches!(c.physical_type(), Physical::INT32 | Physical::INT64) && c.path().parts().len() == 1);
    let mut out = vec![];
    for c in numbers {
        let mut values = vec![];
        for a in first.iter().filter_map(|b| b.column_by_name(c.name())) {
            add_numbers(a.slice(0, a.len().min(LOOKED)).as_ref(), &mut values);
        }
        if packs(&values, if c.physical_type() == Physical::INT32 { 32 } else { 64 }) {
            out.push(c.path().clone());
        }
    }
    Ok(out)
}

/// `a`'s numbers, its NULLs left out. (Of a type of fewer than 32 bits, none: it has few values, as a dictionary likes.)
fn add_numbers(a: &dyn Array, to: &mut Vec<i64>) {
    fn add<T: ArrowNativeType>(a: &dyn Array, to: &mut Vec<i64>, number: impl Fn(T) -> i64) {
        let data = a.to_data();
        to.extend(data.buffer::<T>(0).iter().take(a.len()).enumerate().filter(|(i, _)| a.is_valid(*i)).map(|(_, v)| number(*v)));
    }
    match a.data_type().primitive_width() {
        Some(4) => add::<i32>(a, to, i64::from),
        Some(8) => add::<i64>(a, to, |v| v),
        Some(16) => add::<i128>(a, to, |v| v as i64), // (a decimal the file holds in 64 bits)
        _ => {}
    }
}

/// A dictionary of more values than this in a row group is hardly worth it: the page they are in is read whole first, and
/// each value is then a jump into it.
const DICTIONARY: usize = 64 << 10;

/// Is a column that begins with `values` best held as each value's distance from the one before, in as few bits as a
/// stretch of them needs (DELTA_BINARY_PACKED), and not as places in a dictionary, which Parquet's writer begins every
/// column with and leaves for plain values once it is full? It is when its distances take fewer bits than the places would
/// (keys in order, times, counters), or when so few values come twice that a row group holds more of them than a
/// dictionary should (`DICTIONARY`: prices, a big table's keys in another), unless its distances are as wide as its values
/// (`width` bits: hashes). TPC-H's order keys take 1.3 MB so, not 6.4, its prices 18 and not 21, and both are read three
/// times as fast (ADR-097).
fn packs(values: &[i64], width: usize) -> bool {
    let bits = |n: u64| (u64::BITS - n.leading_zeros()) as usize;
    let mut apart = values.to_vec();
    apart.sort_unstable();
    apart.dedup();
    let (n, twice) = (values.len(), values.len() - apart.len());
    let steps: Vec<i64> = values.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();
    let wide = |s: &[i64]| s.iter().max().zip(s.iter().min()).map_or(0, |(max, min)| bits(max.wrapping_sub(*min) as u64)) * s.len();
    // (the encoder's stretches: 64 values; the mean rounded up: a tie is the dictionary's)
    let step = steps.chunks(64).map(wide).sum::<usize>().div_ceil(steps.len().max(1));
    let many = n > 0 && twice * 2 * DICTIONARY < n * n; // (of N values drawn evenly, n draws give about n²/2N twice)
    step < bits(apart.len().saturating_sub(1) as u64) || many && step < width
}

/// Are the numbers of a column that another writer wrote plain better bit-packed (`packs`)? By the first of `plain`, a page's
/// numbers as Parquet holds them, each INT32 or INT64 (`physical`).
pub fn packs_page(plain: &[u8], physical: Physical) -> bool {
    match physical {
        Physical::INT32 => packs(&plain.chunks_exact(4).take(LOOKED).map(|v| i32::from_le_bytes(v.try_into().unwrap()).into()).collect::<Vec<_>>(), 32),
        Physical::INT64 => packs(&plain.chunks_exact(8).take(LOOKED).map(|v| i64::from_le_bytes(v.try_into().unwrap())).collect::<Vec<_>>(), 64),
        _ => false,
    }
}

/// Writer options with the Parquet file's own types only: no Arrow schema in its footer, which would
/// have other engines' Arrow read strings as views (`string_view`), which PyArrow can't yet take
/// rows of — PyIceberg applying a position delete, say.
pub fn plain(props: WriterProperties) -> datafusion::parquet::arrow::arrow_writer::ArrowWriterOptions {
    datafusion::parquet::arrow::arrow_writer::ArrowWriterOptions::new().with_properties(props).with_skip_arrow_metadata(true)
}

/// The codec data files are written with (`PONDRA_CODEC`). ZSTD at level 1 by default: every engine
/// that reads our tables reads it (Trino and Athena don't read LZ4_RAW), its files are about a quarter
/// smaller than LZ4's or Snappy's (TPC-H SF1: 247 MB against 337), and a read from a bucket, which
/// waits on bytes, came out 9% faster than LZ4's. Decoding costs more CPU: from local files with the
/// hot tier off, TPC-H ran 16% slower, and the hot tier keeps decoded columns, which no codec slows.
/// `lz4` (LZ4_RAW) where CPU costs more than storage and other engines needn't read the files;
/// `snappy` or `none` also work (ADR-078).
pub fn codec() -> Compression {
    match crate::env::get("PONDRA_CODEC").unwrap_or_default().to_lowercase().as_str() {
        "lz4" => Compression::LZ4_RAW,
        "snappy" => Compression::SNAPPY,
        "none" => Compression::UNCOMPRESSED,
        _ => Compression::ZSTD(ZstdLevel::try_new(1).expect("a valid level")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A small file's entry lists where its row groups start (`manifest::split_offsets`), and stays short: some of very many, 32 at the
    /// most, the first among them. A file of one has nothing to list.
    #[test]
    fn a_small_files_entry_lists_its_row_groups_and_stays_short() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        let batch = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from_iter_values(0..10)) as ArrayRef)]).unwrap();
        let of = |groups: usize| {
            let mut w = writer(batch.schema(), &[], &[]).unwrap();
            for _ in 0..groups {
                w.write(&batch).unwrap();
                w.flush().unwrap();
            }
            let md = w.finish().unwrap();
            // (another writer's footer may list them in any order: a range between two of them would be another's too)
            let turned = ParquetMetaData::new(md.file_metadata().clone(), md.row_groups().iter().rev().cloned().collect());
            assert_eq!(crate::manifest::starts(&turned, 32), crate::manifest::starts(&md, 32));
            (crate::manifest::split_offsets(&md), md.row_groups().iter().map(|g| g.column(0).byte_range().0).collect::<Vec<_>>())
        };
        assert_eq!(of(1).0, Vec::<u64>::new());
        let (listed, all) = of(5);
        assert_eq!(listed, all);
        let (listed, all) = of(1000);
        assert_eq!(listed, all.iter().step_by(32).copied().collect::<Vec<_>>());
        assert_eq!(listed.len(), 32);
    }

    /// A file whose bytes are taken out as it is written (`written`, a streamed put) is the same file, byte for byte, as one
    /// put whole: the bytes taken, then `finish`'s. Nothing comes out until a row group is written (keyed: 256k rows).
    #[test]
    fn a_file_taken_out_as_it_is_written_is_the_same_file() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field};
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let keys = ["id".to_string()];
        let (mut whole, mut taken) = (PARQUET.writer(schema.clone(), &keys, &Indexed::default()).unwrap(), PARQUET.writer(schema.clone(), &keys, &Indexed::default()).unwrap());
        let (mut out, mut early) = (vec![], 0);
        for k in 0..60i64 {
            let b = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(k * 10_000..(k + 1) * 10_000)) as ArrayRef]).unwrap();
            whole.write(&b).unwrap();
            taken.write(&b).unwrap();
            let got = taken.written(1);
            early += usize::from(!got.is_empty());
            out.extend(got);
        }
        assert!(early >= 2, "two row groups of 256k rows were written before the end: {early}");
        assert!(taken.written(usize::MAX).is_empty(), "none while it holds fewer than asked");
        let (whole, rest) = (whole.finish().unwrap().bytes, taken.finish().unwrap().bytes);
        out.extend(rest);
        assert_eq!(out, whole);
    }

    /// An index adds a Bloom filter to the columns it names and nothing else. A file with no index is the bytes `writer` wrote
    /// before indexes: its length and FNV-1a pinned (1000 rows of a whole number and a text, from the writer before this
    /// change; no index changes nothing), and with `blooms: ["s"]` only s's column chunks carry a filter, which still reads back.
    #[test]
    fn an_index_adds_a_bloom_filter_and_nothing_else() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        const PINNED: (usize, u64) = (2827, 2791288708465987708);
        let fnv = |b: &[u8]| b.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, x| (h ^ u64::from(*x)).wrapping_mul(0x0100_0000_01b3));
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true), Field::new("s", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int64Array::from_iter_values(0..1000)) as ArrayRef,
            Arc::new(StringArray::from_iter_values((0..1000).map(|k| format!("s{}", k * 7)))),
        ])?;
        let write = |blooms: &[&str]| -> anyhow::Result<Vec<u8>> {
            let indexed = Indexed { blooms: blooms.iter().map(|b| b.to_string()).collect(), words: vec![] };
            let mut w = PARQUET.writer(schema.clone(), &[], &indexed)?;
            w.write(&batch)?;
            Ok(w.finish()?.bytes)
        };
        let before = {
            let mut w = writer(schema.clone(), &[], std::slice::from_ref(&batch))?;
            w.write(&batch)?;
            w.finish()?;
            w.inner().clone()
        };
        let plain = write(&[])?;
        assert_eq!(plain, before, "no index: the bytes the writer wrote before indexes");
        assert_eq!((plain.len(), fnv(&plain)), PINNED, "the pinned length and checksum, as printed");
        let with = write(&["s", "no_such_column", "i_not_text"])?;
        let meta = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(with.clone()))?.metadata().clone();
        assert_eq!(meta.file_metadata().num_rows(), 1000);
        for rg in meta.row_groups() {
            assert!(rg.column(0).bloom_filter_offset().is_none(), "i has none: no index names it as a Bloom column");
            assert!(rg.column(1).bloom_filter_offset().is_some(), "s has its filter");
        }
        assert_ne!(with, plain);
        Ok(())
    }

    /// A file's rows by their places, as Parquet's row selection: those its deletes leave in its range, or those at places.
    #[test]
    fn rows_by_their_places_are_a_row_selection() {
        let picked = |gone: &[u64], range: Option<(u64, u64)>, only: Option<&[u64]>| {
            let s = selection(&Rows { count: 10, gone, range, only });
            s.iter().fold((0, vec![]), |(at, mut out), r| {
                if !r.skip {
                    out.extend(at..at + r.row_count);
                }
                (at + r.row_count, out)
            }).1
        };
        assert_eq!(picked(&[2, 5], Some((1, 8)), None), vec![1, 3, 4, 6, 7]);
        assert_eq!(picked(&[3, 12], None, None), vec![0, 1, 2, 4, 5, 6, 7, 8, 9]);
        assert_eq!(picked(&[], None, Some(&[0, 9, 12])), vec![0, 9], "a place past its rows is none of them");
    }

    /// A keyed table's files are written for lookups: pages of `KEYED_PAGE` at most, and no dictionary of a one-column key;
    /// a table without a key keeps Parquet's pages.
    #[test]
    fn a_keyed_tables_pages_are_small_and_its_key_has_no_dictionary() -> anyhow::Result<()> {
        use datafusion::arrow::array::StringArray;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::basic::Encoding;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false), Field::new("body", DataType::Utf8, true)]));
        let rows = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(StringArray::from_iter_values((0..5_000).map(|i| format!("id-{i:06}")))),
            Arc::new(StringArray::from_iter_values((0..5_000).map(|i| format!("{i:0200}")))),
        ])?;
        let pages = |keys: &[String]| -> anyhow::Result<(usize, bool)> {
            let mut w = writer(schema.clone(), keys, &[])?;
            w.write(&rows)?;
            let bytes = bytes::Bytes::from(w.into_inner()?);
            let read = ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required))?;
            let meta = read.metadata();
            let body = meta.offset_index().context("pages' places")?[0][1].page_locations().len();
            let key_dict = meta.row_group(0).column(0).encodings().any(|e| matches!(e, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY));
            Ok((body, key_dict))
        };
        let (keyed, key_dict) = pages(&["id".to_string()])?;
        assert!(keyed >= 10, "1 MB of bodies in {keyed} pages");
        assert!(!key_dict, "a one-column key has no dictionary");
        let (plain, id_dict) = pages(&[])?;
        assert!(plain < keyed / 4 && id_dict, "a table without a key: {plain} pages, a dictionary of id {id_dict}");
        Ok(())
    }

    /// A column of whole numbers is bit-packed when its values lie close to the ones before them, or hardly one comes twice;
    /// one of few values keeps its dictionary, hashes stay as they are, and what a list holds isn't judged. Its first rows are
    /// waited for: batches of 100 are judged together. Each reads back as it was written, a file of three rows and one of
    /// none too.
    #[test]
    fn a_column_of_numbers_is_packed_by_what_its_first_rows_hold() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Date32Array, Decimal128Array, Int16Array, Int32Array, Int64Array, ListArray, TimestampMicrosecondArray};
        use datafusion::arrow::datatypes::Int64Type;
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        const N: i64 = 20_000;
        let hash = |i: i64| (i + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64).rotate_left(31).wrapping_mul(0x94D0_49BB_1331_11EB_u64 as i64);
        let some = |i: i64, of: i64| hash(i).rem_euclid(of);
        let columns: Vec<(&str, bool, ArrayRef)> = vec![
            ("order", true, Arc::new(Int64Array::from_iter_values((0..N).map(|i| i / 4 * 3)))),
            ("price", true, Arc::new(Decimal128Array::from_iter_values((0..N).map(|i| some(i, 10_000_000) as i128)).with_precision_and_scale(15, 2)?)),
            ("part", true, Arc::new(Int32Array::from_iter((0..N).map(|i| (i % 7 != 0).then(|| some(i, 2_000_000) as i32))))),
            ("at", true, Arc::new(TimestampMicrosecondArray::from_iter_values((0..N).map(|i| 1_700_000_000_000_000 + i * 1_000_000 + some(i, 900_000))))),
            ("supplier", false, Arc::new(Int64Array::from_iter_values((0..N).map(|i| some(i, 1_000))))),
            ("day", false, Arc::new(Date32Array::from_iter_values((0..N).map(|i| 9_000 + some(i, 2_500) as i32)))),
            ("line", false, Arc::new(Int32Array::from_iter_values((0..N).map(|i| (i % 7) as i32)))),
            ("small", false, Arc::new(Int16Array::from_iter_values((0..N).map(|i| i as i16)))),
            ("user", false, Arc::new(Int64Array::from_iter_values((0..N).map(|i| hash(some(i, 3_000)))))),
            ("hash", false, Arc::new(Int64Array::from_iter_values((0..N).map(hash)))),
            ("nothing", false, Arc::new(Int64Array::new_null(N as usize))),
            ("list", false, Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>((0..N).map(|i| Some(vec![Some(i), Some(i + 1)]))))),
        ];
        let whole = RecordBatch::try_from_iter_with_nullable(columns.iter().map(|(name, _, a)| (*name, a.clone(), true)))?;
        for rows in [N as usize, 3, 0] {
            let of = whole.slice(0, rows);
            let mut w = PARQUET.writer(of.schema(), &[], &Indexed::default())?;
            for from in (0..rows).step_by(100) {
                w.write(&of.slice(from, 100.min(rows - from)))?;
            }
            let file = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(w.finish()?.bytes))?;
            if rows == N as usize {
                for ((name, packed, _), c) in columns.iter().zip(file.metadata().row_group(0).columns()) {
                    assert_eq!(c.encodings().any(|e| e == Encoding::DELTA_BINARY_PACKED), *packed, "{name}: {:?}", c.encodings().collect::<Vec<_>>());
                    assert!(!packed || c.dictionary_page_offset().is_none(), "{name}: no dictionary beside it");
                }
            }
            let back = file.build()?.collect::<std::result::Result<Vec<_>, _>>()?;
            assert_eq!(datafusion::arrow::compute::concat_batches(&of.schema(), &back)?, of, "{rows} rows");
        }
        Ok(())
    }

    /// A row read by its place reads the pages that hold it: its footer is read again with where its pages are (the
    /// offset index), which the reader is asked for, and it is that row.
    #[tokio::test]
    async fn a_row_read_by_its_place_knows_where_its_pages_are() -> anyhow::Result<()> {
        use datafusion::arrow::array::{AsArray, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
        use datafusion::object_store::{memory::InMemory, path::Path, ObjectStoreExt};
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("body", DataType::Utf8, true)]));
        let props = WriterProperties::builder().set_data_page_row_count_limit(64).set_write_batch_size(64).build();
        let mut w = ArrowWriter::try_new(vec![], schema.clone(), Some(props))?;
        w.write(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..1_000)), Arc::new(StringArray::from_iter_values((0..1_000).map(|i| format!("{i:0500}"))))])?)?;
        let bytes = w.into_inner()?;
        let store: Arc<dyn datafusion::object_store::ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("t/a.parquet");
        store.put(&path, bytes.clone().into()).await?;
        let file = Stored { store, path, bytes: bytes.len() as u64 };
        let footer = Footer::of(ArrowReaderMetadata::load_async(&mut Reader::of(&file), ArrowReaderOptions::new()).await?);
        assert!(footer.0.metadata().offset_index().is_none(), "a lookup's index is the footer alone");
        let row = footer.read_rows(&file, 0, &[(637, 1)]).await?;
        assert_eq!((row.num_rows(), row.column(0).as_primitive::<Int64Type>().value(0)), (1, 637));
        assert_eq!(row.column(1).as_string::<i32>().value(0), format!("{:0500}", 637));
        let paged = footer.1.get().expect("read again for its pages");
        let pages = &paged.metadata().offset_index().expect("its pages' places")[0][1];
        assert!(pages.page_locations().len() > 10, "{} pages", pages.page_locations().len());
        Ok(())
    }

    /// A lookup's key is the top-level column of its name, not a struct's own field named as it (`s.id`, the file's first
    /// leaf, beside the key `id`): row groups and pages are kept by the key's own bounds (audit 12-13 L5).
    #[tokio::test]
    async fn a_key_is_found_by_its_whole_path_not_a_structs_field_of_its_name() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StructArray};
        use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
        use datafusion::object_store::{memory::InMemory, path::Path, ObjectStoreExt};
        let inner = Fields::from(vec![Field::new("id", DataType::Int64, false)]);
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Struct(inner.clone()), false), Field::new("id", DataType::Int64, false)]));
        let props = WriterProperties::builder().set_max_row_group_row_count(Some(500)).set_data_page_row_count_limit(64).set_write_batch_size(64).build();
        let mut w = ArrowWriter::try_new(vec![], schema.clone(), Some(props))?;
        let s: ArrayRef = Arc::new(StructArray::new(inner, vec![Arc::new(Int64Array::from_iter_values(1_000_000..1_001_000)) as ArrayRef], None));
        w.write(&RecordBatch::try_new(schema, vec![s, Arc::new(Int64Array::from_iter_values(0..1_000))])?)?;
        let bytes = w.into_inner()?;
        let store: Arc<dyn datafusion::object_store::ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("t/a.parquet");
        store.put(&path, bytes.clone().into()).await?;
        let file = Stored { store, path, bytes: bytes.len() as u64 };
        let footer = Footer::of(ArrowReaderMetadata::load_async(&mut Reader::of(&file), ArrowReaderOptions::new()).await?);
        let key = ScalarValue::Int64(Some(637));
        assert_eq!(footer.holding("id", &key)?, vec![1], "id 637's row group (by s.id's bounds: none)");
        footer.load_pages(&file).await?;
        let pages = footer.pages_holding(1, "id", &key).context("id's pages")?;
        assert!(matches!(pages[..], [(from, n)] if from <= 137 && 137 < from + n), "the one page holding its group's row 137: {pages:?}");
        Ok(())
    }

    /// A store that counts the reads it is asked (`get_opts`: a range, a whole object, a HEAD), each `delay` late as a bucket's.
    #[derive(Debug)]
    struct Asked(Arc<dyn datafusion::object_store::ObjectStore>, std::sync::atomic::AtomicUsize, std::time::Duration);

    impl std::fmt::Display for Asked {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { std::fmt::Display::fmt(&self.0, f) }
    }

    #[async_trait::async_trait]
    impl datafusion::object_store::ObjectStore for Asked {
        async fn put_opts(&self, at: &datafusion::object_store::path::Path, body: datafusion::object_store::PutPayload, opts: datafusion::object_store::PutOptions) -> datafusion::object_store::Result<datafusion::object_store::PutResult> {
            self.0.put_opts(at, body, opts).await
        }
        async fn put_multipart_opts(&self, at: &datafusion::object_store::path::Path, opts: datafusion::object_store::PutMultipartOptions) -> datafusion::object_store::Result<Box<dyn datafusion::object_store::MultipartUpload>> {
            self.0.put_multipart_opts(at, opts).await
        }
        async fn get_opts(&self, at: &datafusion::object_store::path::Path, opts: datafusion::object_store::GetOptions) -> datafusion::object_store::Result<datafusion::object_store::GetResult> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tokio::time::sleep(self.2).await;
            self.0.get_opts(at, opts).await
        }
        fn delete_stream(&self, at: futures::stream::BoxStream<'static, datafusion::object_store::Result<datafusion::object_store::path::Path>>) -> futures::stream::BoxStream<'static, datafusion::object_store::Result<datafusion::object_store::path::Path>> {
            self.0.delete_stream(at)
        }
        fn list(&self, prefix: Option<&datafusion::object_store::path::Path>) -> futures::stream::BoxStream<'static, datafusion::object_store::Result<datafusion::object_store::ObjectMeta>> {
            self.0.list(prefix)
        }
        fn list_with_offset(&self, prefix: Option<&datafusion::object_store::path::Path>, offset: &datafusion::object_store::path::Path) -> futures::stream::BoxStream<'static, datafusion::object_store::Result<datafusion::object_store::ObjectMeta>> {
            self.0.list_with_offset(prefix, offset)
        }
        async fn list_with_delimiter(&self, prefix: Option<&datafusion::object_store::path::Path>) -> datafusion::object_store::Result<datafusion::object_store::ListResult> {
            self.0.list_with_delimiter(prefix).await
        }
        async fn copy_opts(&self, from: &datafusion::object_store::path::Path, to: &datafusion::object_store::path::Path, opts: datafusion::object_store::CopyOptions) -> datafusion::object_store::Result<()> {
            self.0.copy_opts(from, to, opts).await
        }
    }

    /// A row read by its place asks for its pages together: one round trip for near pages, not one per column's page (lnk1209/R1).
    #[tokio::test]
    async fn a_rows_pages_are_fetched_together() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
        use datafusion::object_store::{memory::InMemory, path::Path, ObjectStoreExt};
        use std::sync::atomic::Ordering::Relaxed;
        let fields = std::iter::once(Field::new("id", DataType::Int64, false)).chain((0..25).map(|j| Field::new(format!("c{j}"), DataType::Utf8, true))).collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(fields));
        let props = WriterProperties::builder().set_data_page_row_count_limit(64).set_write_batch_size(64).build();
        let mut w = ArrowWriter::try_new(vec![], schema.clone(), Some(props))?;
        let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..1_000))];
        columns.extend((0..25).map(|j| Arc::new(StringArray::from_iter_values((0..1_000).map(|i| format!("{j}-{}", i % 50)))) as ArrayRef));
        w.write(&RecordBatch::try_new(schema, columns)?)?;
        let bytes = w.into_inner()?;
        let inner: Arc<dyn datafusion::object_store::ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("t/a.parquet");
        inner.put(&path, bytes.clone().into()).await?;
        let asked = Arc::new(Asked(inner, 0.into(), std::time::Duration::from_millis(20)));
        let file = Stored { store: asked.clone(), path, bytes: bytes.len() as u64 };
        let footer = Footer::of(ArrowReaderMetadata::load_async(&mut Reader::of(&file), ArrowReaderOptions::new()).await?);
        footer.read_rows(&file, 0, &[(637, 1)]).await?; // (its footer's pages, read once)
        let before = asked.1.load(Relaxed);
        let t = std::time::Instant::now();
        let row = footer.read_rows(&file, 0, &[(637, 1)]).await?;
        let asked_now = asked.1.load(Relaxed) - before;
        eprintln!("a row's read: {asked_now} requests, {:?}", t.elapsed());
        assert_eq!((row.num_rows(), row.column(0).as_primitive::<Int64Type>().value(0)), (1, 637));
        assert_eq!(row.column(4).as_string::<i32>().value(0), "3-37"); // (`c3`: after `id`, `c0`..`c2`)
        assert!(asked_now <= 3, "a row's pages in {asked_now} requests (one per page was 26 or more)");
        Ok(())
    }

    /// A load of a file outside the lake (invariant 695) asks for its footer and its columns' bytes alone, each where the file has
    /// them, and every answer is of the version named: a file that changed is refused.
    #[tokio::test]
    async fn what_a_load_asks_of_a_file_is_its_columns_of_one_version() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::object_store::{memory::InMemory, path::Path, ObjectStoreExt};
        const ROWS: i64 = 160_000; // (a column's chunk is over `PAST`, so the one between two asked for isn't read past)
        let schema = Arc::new(Schema::new(["a", "b", "c", "d"].map(|c| Field::new(c, DataType::Int64, true)).to_vec()));
        let any = |i: i64, c: i64| i.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(c);
        let group = |g: i64| -> anyhow::Result<RecordBatch> { Ok(RecordBatch::try_new(schema.clone(), (0..4).map(|c| Arc::new(Int64Array::from_iter_values((0..ROWS).map(|i| any(g * ROWS + i, c)))) as ArrayRef).collect())?) };
        let props = WriterProperties::builder().set_dictionary_enabled(false).set_max_row_group_row_count(Some(ROWS as usize)).build();
        let mut w = ArrowWriter::try_new(vec![], schema.clone(), Some(props))?;
        (0..2).try_for_each(|g| anyhow::Ok(w.write(&group(g)?)?))?;
        let bytes = bytes::Bytes::from(w.into_inner()?);
        let (store, path) = (Arc::new(InMemory::new()), Path::from("x/a.parquet"));
        store.put(&path, bytes.clone().into()).await?;
        let e_tag = store.head(&path).await?.e_tag.context("a tag")?;
        let file = Stored { store: store.clone(), path: path.clone(), bytes: bytes.len() as u64 };
        let meta = ArrowReaderMetadata::load(&bytes, ArrowReaderOptions::new())?;
        let (second, at) = (meta.metadata().row_group(1), |g: usize, c: usize| meta.metadata().row_group(g).column(c).byte_range());
        for (columns, within) in [(vec!["a", "c"], None), (vec!["b"], Some(vec![(start(second), bytes.len() as u64)])), (vec![], None)] {
            let got = PARQUET.fetch(&file, &e_tag, &columns, within.as_deref()).await?;
            assert_eq!(got.size(), bytes.len() as u64);
            for (g, c) in (0..2).flat_map(|g| (0..4).map(move |c| (g, c))) {
                let (from, n) = at(g, c);
                let asked = columns.contains(&schema.field(c).name().as_str()) && (g == 1 || within.is_none());
                assert_eq!(got.get_bytes(from, n as usize).ok(), asked.then(|| bytes.slice(from as usize..(from + n) as usize)), "{columns:?} group {g} column {c}");
            }
            let mut open = PARQUET.open(got)?;
            if let Some(w) = &within {
                open.within(w)?;
            }
            let places: Vec<usize> = columns.iter().map(|c| schema.index_of(c)).collect::<std::result::Result<_, _>>()?;
            let read: usize = open.read(&places, 8192)?.map(|b| Ok(b?.num_rows())).sum::<anyhow::Result<usize>>()?;
            assert_eq!(read as i64, if within.is_some() { ROWS } else { 2 * ROWS });
        }
        store.put(&path, bytes.clone().into()).await?;
        assert!(PARQUET.fetch(&file, &e_tag, &["a"], None).await.is_err(), "the same bytes written again are another version");
        assert!(file.part("another", Some(0..8)).await.is_err());
        Ok(())
    }

    /// A `_version` of commit 5 or of commit 1,234, 100,000 rows of it: its chunk is under 4 KB (`versions`), and it reads back.
    #[test]
    fn a_version_of_one_byte_is_packed_into_a_few() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
        for version in [5i64, 1_234] {
            let schema = Arc::new(Schema::new(vec![Field::new(crate::text::VERSION, DataType::Int64, false)]));
            let of = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_value(version, 100_000)) as ArrayRef])?;
            let mut w = writer(schema.clone(), &[], std::slice::from_ref(&of))?;
            w.write(&of)?;
            w.finish()?;
            let bytes = bytes::Bytes::from(std::mem::take(w.inner_mut()));
            let chunk = SerializedFileReader::new(bytes.clone())?.metadata().row_group(0).column(0).compressed_size();
            assert!(chunk < 4 << 10, "version {version}: its chunk is {chunk} bytes");
            let back = ParquetRecordBatchReaderBuilder::try_new(bytes)?.build()?.collect::<std::result::Result<Vec<_>, _>>()?;
            assert_eq!(datafusion::arrow::compute::concat_batches(&schema, &back)?, of, "version {version}");
        }
        Ok(())
    }

    /// The table `write_apart`'s tests write: each kind of column a file holds, and the system columns.
    fn mixed_schema() -> SchemaRef {
        use datafusion::arrow::datatypes::{DataType, Field};
        let text = |name: &str| Field::new(name, DataType::Utf8, true);
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("float", DataType::Float64, true),
            text("few"),
            text("many"),
            Field::new("part", DataType::Struct(part_fields()), true),
            Field::new("list", DataType::List(Arc::new(Field::new("item", DataType::Int64, true))), true),
            Field::new("gap", DataType::Int32, true),
            Field::new("price", DataType::Decimal128(15, 2), true),
            Field::new("day", DataType::Date32, true),
            Field::new(crate::text::ROW_ID, DataType::Int64, true),
            Field::new(crate::text::VERSION, DataType::Int64, true),
            Field::new(crate::text::CREATED, DataType::Int64, true),
            Field::new(crate::text::UPDATED, DataType::Int64, true),
        ]))
    }

    fn part_fields() -> datafusion::arrow::datatypes::Fields {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};
        Fields::from(vec![Field::new("a", DataType::Int32, true), Field::new("b", DataType::Utf8, true)])
    }

    /// `n` rows of `mixed_schema`, from row `from` on.
    fn mixed(schema: &SchemaRef, from: i64, n: usize) -> Result<RecordBatch> {
        use datafusion::arrow::array::{ArrayRef, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array, ListArray, StringArray, StructArray};
        use datafusion::arrow::datatypes::Int64Type;
        let at = |i: usize| from + i as i64;
        let hash = |x: i64| (x + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64).rotate_left(31);
        let part = StructArray::try_new(
            part_fields(),
            vec![
                Arc::new(Int32Array::from_iter((0..n).map(|i| (i % 4 != 0).then_some(i as i32)))) as ArrayRef,
                Arc::new(StringArray::from_iter((0..n).map(|i| Some(format!("b{}", i % 13))))),
            ],
            None,
        )?;
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>((0..n).map(|i| (i % 9 != 0).then(|| vec![Some(at(i)), None])));
        let price = Decimal128Array::from_iter((0..n).map(|i| (i % 5 != 0).then(|| hash(at(i)).rem_euclid(10_000_000) as i128))).with_precision_and_scale(15, 2)?;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values((0..n).map(at))),
            Arc::new(Float64Array::from_iter((0..n).map(|i| Some(if i % 7 == 0 { f64::NAN } else { hash(at(i)) as f64 / 1e9 })))),
            Arc::new(StringArray::from_iter((0..n).map(|i| (i % 11 != 0).then(|| format!("f{}", i % 5))))),
            Arc::new(StringArray::from_iter_values((0..n).map(|i| format!("many-{}-{}", at(i), hash(at(i)) & 0xffff_ffff)))),
            Arc::new(part),
            Arc::new(list),
            Arc::new(Int32Array::from_iter((0..n).map(|i| (i % 3 != 0).then_some(i as i32)))),
            Arc::new(price),
            Arc::new(Date32Array::from_iter_values((0..n).map(|i| 9_000 + (at(i) % 2_500) as i32))),
            Arc::new(Int64Array::from_iter_values((0..n).map(|i| at(i) + 1))),
            Arc::new(Int64Array::from_value(7, n)),
            Arc::new(Int64Array::from_iter_values((0..n).map(|i| 1_700_000_000_000_000 + at(i)))),
            Arc::new(Int64Array::from_value(1_700_000_000_000_000, n)),
        ];
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }

    /// Batches of `sizes` rows each, one after another, of `mixed_schema`.
    fn batches_of(schema: &SchemaRef, sizes: &[usize]) -> Result<Vec<RecordBatch>> {
        let mut from = 0;
        sizes
            .iter()
            .map(|&n| {
                let b = mixed(schema, from, n)?;
                from += n as i64;
                Ok(b)
            })
            .collect()
    }

    /// The file `ArrowWriter` makes of `batches`, begun with the batches its columns are judged by (`Writer` begins alike).
    fn arrow_writers_file(batches: &[RecordBatch], keys: &[String]) -> Result<Vec<u8>> {
        let mut seen = 0;
        let judged = batches.iter().position(|b| {
            seen += b.num_rows();
            seen >= LOOKED
        });
        let mut w = writer(batches[0].schema(), keys, &batches[..judged.map_or(batches.len(), |i| i + 1)])?;
        for b in batches {
            w.write(b)?;
        }
        w.finish()?;
        Ok(std::mem::take(w.inner_mut()))
    }

    /// The file `write_apart` makes of `batches` on `threads` threads, with some of its bytes taken out by `written` first.
    fn apart_file(batches: &[RecordBatch], keys: &[String], threads: usize) -> Result<Vec<u8>> {
        let mut w = PARQUET.writer(batches[0].schema(), keys, &Indexed::default())?;
        w.write_apart(batches, threads)?;
        w.end_apart(threads)?;
        let mut out = w.written(1);
        out.extend(w.finish()?.bytes);
        Ok(out)
    }

    /// `write_apart` at 1, 2, 3 and 8 threads makes `ArrowWriter`'s file of the same batches, byte for byte.
    fn assert_the_same_file(batches: &[RecordBatch], keys: &[String]) -> Result<()> {
        let want = arrow_writers_file(batches, keys)?;
        for threads in [1, 2, 3, 8] {
            let got = apart_file(batches, keys, threads)?;
            assert!(got == want, "{threads} threads: {} bytes, ArrowWriter's {}", got.len(), want.len());
        }
        Ok(())
    }

    /// Small batches of every column type, uneven ones, and a keyed table: each file is `ArrowWriter`'s, byte for byte.
    #[test]
    fn write_apart_writes_arrow_writers_bytes_in_small_uneven_batches() -> Result<()> {
        let schema = mixed_schema();
        let uneven = [1, 5_000, 3, 20_000, 9_000, 1, 8_192, 70, 4_095, 4_097, 12_000];
        assert_the_same_file(&batches_of(&schema, &[8_192; 40])?, &[])?;
        assert_the_same_file(&batches_of(&schema, &uneven)?, &[])?;
        assert_the_same_file(&batches_of(&schema, &uneven)?, &["id".to_string()])
    }

    /// A keyed file past a row group of 256k rows: its groups are cut as `ArrowWriter` cuts them.
    #[test]
    fn write_apart_cuts_a_keyed_file_into_row_groups_as_arrow_writer_does() -> Result<()> {
        let schema = mixed_schema();
        assert_the_same_file(&batches_of(&schema, &[8_192; 73])?, &["id".to_string()])
    }

    /// A file of exactly one row group's rows (1,048,576: no empty group after it), and one with a row more.
    #[test]
    fn write_apart_writes_no_empty_row_group_at_a_row_groups_end() -> Result<()> {
        let schema = mixed_schema();
        assert_the_same_file(&batches_of(&schema, &[8_192; 128])?, &[])?;
        let mut more = vec![8_192; 128];
        more.push(1);
        assert_the_same_file(&batches_of(&schema, &more)?, &[])
    }

    /// Wide text, past `ROW_GROUP_BYTES` a row group: one thread writes `ArrowWriter`'s bytes, four read back the same rows in
    /// order, and each row group is within a thousand rows of the reference's.
    #[test]
    fn a_wide_table_past_a_row_group_is_split_within_a_thousand_rows_of_arrow_writers() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
        let schema = Arc::new(Schema::new((0..4).map(|c| Field::new(format!("t{c}"), DataType::Utf8, false)).collect::<Vec<_>>()));
        let wide = |row: usize, col: usize| -> String {
            let mut x = (row * 4 + col) as u64 + 1;
            (0..250)
                .map(|_| {
                    x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                    char::from(b'a' + ((x >> 33) % 16) as u8)
                })
                .collect()
        };
        let batches = (0..200)
            .map(|k| {
                let columns = (0..4).map(|c| Arc::new(StringArray::from_iter_values((k * 1_000..(k + 1) * 1_000).map(|r| wide(r, c)))) as ArrayRef).collect();
                Ok(RecordBatch::try_new(schema.clone(), columns)?)
            })
            .collect::<Result<Vec<_>>>()?;
        let want = arrow_writers_file(&batches, &[])?;
        assert_eq!(apart_file(&batches, &[], 1)?, want, "one thread: ArrowWriter's bytes");
        let groups = |bytes: &[u8]| -> Result<Vec<i64>> {
            let file = SerializedFileReader::new(bytes::Bytes::copy_from_slice(bytes))?;
            Ok(file.metadata().row_groups().iter().map(|g| g.num_rows()).collect())
        };
        let (reference, got) = (groups(&want)?, apart_file(&batches, &[], 4)?);
        assert!(reference.len() >= 2, "past a row group: {reference:?}");
        let split = groups(&got)?;
        assert_eq!(split.len(), reference.len(), "{split:?} against {reference:?}");
        for (s, r) in split.iter().zip(&reference) {
            assert!((s - r).abs() <= 1_000, "a row group of {s} rows against {r}");
        }
        let back = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(got))?.build()?.collect::<std::result::Result<Vec<_>, _>>()?;
        assert_eq!(datafusion::arrow::compute::concat_batches(&schema, &back)?, datafusion::arrow::compute::concat_batches(&schema, &batches)?);
        Ok(())
    }

    /// A column all NULL (of no bytes a row) doesn't divide by zero; and rows of 100 KB at a file's start, written apart on four
    /// threads, stay in row groups under two `ROW_GROUP_BYTES`.
    #[test]
    fn a_null_column_does_not_divide_by_zero_and_rows_of_100_kb_stay_small_groups() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
        let nulls = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let batches = (0..131).map(|_| Ok(RecordBatch::try_new(nulls.clone(), vec![Arc::new(Int64Array::new_null(8_192)) as ArrayRef])?)).collect::<Result<Vec<_>>>()?;
        assert_the_same_file(&batches, &[])?;
        let big = Arc::new(Schema::new(vec![Field::new("t", DataType::Utf8, false)]));
        let batches = (0..100)
            .map(|k| {
                let text = (0..10).map(|r| format!("{}-{}", k * 10 + r, "a".repeat(100_000)));
                Ok(RecordBatch::try_new(big.clone(), vec![Arc::new(StringArray::from_iter_values(text)) as ArrayRef])?)
            })
            .collect::<Result<Vec<_>>>()?;
        let file = SerializedFileReader::new(bytes::Bytes::from(apart_file(&batches, &[], 4)?))?;
        for g in file.metadata().row_groups() {
            assert!(g.total_byte_size() < 2 * ROW_GROUP_BYTES as i64, "a row group of {} bytes", g.total_byte_size());
        }
        Ok(())
    }

    /// `rows` rows of text: a few random words from a small set, NULL in one row of seven, and from row 20,000 on, `zebra` too
    /// (no row before it has that word).
    fn words_rows(rows: usize) -> Vec<Option<String>> {
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut pick = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % 5) as usize
        };
        const SET: [&str; 5] = ["alpha", "beta", "gamma", "delta", "eps"];
        (0..rows)
            .map(|k| {
                if k % 7 == 3 {
                    return None;
                }
                let mut t = format!("{} {}", SET[pick()], SET[pick()]);
                if k >= 20_000 {
                    t.push_str(" zebra");
                }
                Some(t)
            })
            .collect()
    }

    /// `text` as a batch per size in `sizes` in turn (uneven): an `i` of the row numbers beside the text `s`.
    fn text_batches(schema: &SchemaRef, text: &[Option<String>], sizes: &[usize]) -> Result<Vec<RecordBatch>> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        let (mut out, mut at) = (vec![], 0);
        for k in 0.. {
            if at >= text.len() {
                break;
            }
            let n = sizes[k % sizes.len()].min(text.len() - at);
            let i = Int64Array::from_iter_values((at as i64)..((at + n) as i64));
            let s = StringArray::from_iter(text[at..at + n].iter().map(|t| t.as_deref()));
            out.push(RecordBatch::try_new(schema.clone(), vec![Arc::new(i) as ArrayRef, Arc::new(s)])?);
            at += n;
        }
        Ok(out)
    }

    /// A file's word lists: its text column `s` is listed, the other names (`gone` is no column, `i` is a number) are not; a
    /// segment of each stretch of rows reads back, the rows add up to the file's, a needle for the late word leaves the first
    /// rows out, and the file reads back row for row. Taken out as it is written, it is the same file.
    #[test]
    fn a_file_carries_its_words() -> anyhow::Result<()> {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use super::words::{Needle, Segment};
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false), Field::new("s", DataType::Utf8, true)]));
        let text = words_rows(30_000);
        let batches = text_batches(&schema, &text, &[1, 4999, 37, 8192, 2000])?;
        let write = |names: &[&str]| -> Result<Finished> {
            let indexed = Indexed { blooms: vec![], words: names.iter().map(|n| n.to_string()).collect() };
            let mut w = PARQUET.writer(schema.clone(), &[], &indexed)?;
            for b in &batches {
                w.write(b)?;
            }
            w.finish()
        };
        let done = write(&["s", "gone", "i"])?;
        assert_eq!(done.words, ["s"], "s is text; gone is no column; i is a whole number");
        assert_eq!(write(&["gone", "i"])?.bytes, write(&[])?.bytes, "names the file doesn't hold as text change nothing");
        let bytes = done.bytes;
        let md = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone()))?.metadata().clone();
        let Listed { segments: ranges, common, .. } = word_lists(&md, "s", bytes.len() as u64).context("s's lists")?;
        assert_eq!(common.len(), ranges.len(), "each segment's common words");
        assert!(common[0].start >= ranges.last().context("a segment")?.end, "together, after the lists");
        for (c, r) in common.iter().zip(&ranges) {
            let of = |r: &Range<u64>| super::words::Segment::of(&bytes[r.start as usize..r.end as usize]);
            assert_eq!(of(c)?.rows(), of(r)?.rows());
        }
        assert!(word_lists(&md, "i", bytes.len() as u64).is_none(), "i has none");
        let mut segs = vec![];
        for r in &ranges {
            segs.push(Segment::of(&bytes[r.start as usize..r.end as usize])?);
        }
        assert_eq!(segs.iter().map(Segment::rows).sum::<usize>(), md.file_metadata().num_rows() as usize, "the segments' rows are the file's");
        let zebra = Needle::text("zebra", false).context("a needle")?;
        let (mut at, mut hits) = (0, vec![]);
        for seg in &segs {
            hits.extend(seg.may(&zebra).into_iter().map(|r| r.start + at..r.end + at));
            at += seg.rows();
        }
        assert_eq!(hits.first().map(|r| r.start), Some(16_384), "the stretch of row 20,000 starts the rows that may match: the first rows are left out");
        assert_eq!(hits.last().map(|r| r.end), Some(30_000));
        let mut got = vec![];
        let mut rows = 0;
        for b in ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone()))?.build()? {
            let b = b?;
            let s = b.column(1).as_string::<i32>();
            rows += b.num_rows();
            got.extend((0..s.len()).map(|k| (!s.is_null(k)).then(|| s.value(k).to_string())));
        }
        assert_eq!(rows, 30_000);
        assert_eq!(got, text, "the file reads back row for row");
        // (the same file, its bytes taken out after each batch as a big file is sent)
        let mut w = PARQUET.writer(schema.clone(), &[], &Indexed { blooms: vec![], words: vec!["s".into(), "gone".into(), "i".into()] })?;
        let mut out = vec![];
        for b in &batches {
            w.write(b)?;
            out.extend(w.written(1));
        }
        out.extend(w.finish()?.bytes);
        assert_eq!(out, bytes, "taken as it is written: the same bytes");
        Ok(())
    }

    /// A file sent as it is written carries its lists too: 800,000 short rows, four row groups of 256k. The first segment (64
    /// stretches of 8,192 rows, ended at row 524,288) goes in while the file is written, before the last row group; the rest, at the
    /// end. Taken out as it went, the bytes are the file written whole, and each segment decodes where it is.
    #[test]
    fn a_big_files_lists_are_written_as_it_goes() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use super::words::Segment;
        const ROWS: usize = 800_000;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("s", DataType::Utf8, false)]));
        let keys = ["id".to_string()];
        let indexed = Indexed { blooms: vec![], words: vec!["s".into()] };
        let batch = |from: usize| -> Result<RecordBatch> {
            let ids = Int64Array::from_iter_values((from..from + 50_000).map(|k| k as i64));
            let s = StringArray::from_iter_values((from..from + 50_000).map(|k| format!("row {}", k / 100)));
            Ok(RecordBatch::try_new(schema.clone(), vec![Arc::new(ids) as ArrayRef, Arc::new(s)])?)
        };
        let (mut whole, mut taken) = (PARQUET.writer(schema.clone(), &keys, &indexed)?, PARQUET.writer(schema.clone(), &keys, &indexed)?);
        let (mut out, mut early) = (vec![], 0);
        for k in 0..ROWS / 50_000 {
            let b = batch(k * 50_000)?;
            whole.write(&b)?;
            taken.write(&b)?;
            let got = taken.written(1);
            early += usize::from(!got.is_empty());
            out.extend(got);
        }
        assert!(early >= 2, "row groups went out before the end: {early}");
        let whole = whole.finish()?;
        let rest = taken.finish()?;
        assert_eq!(rest.words, ["s"]);
        out.extend(rest.bytes);
        assert_eq!(out, whole.bytes, "taken as it went, the same file");
        let bytes = whole.bytes;
        let md = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone()))?.metadata().clone();
        let Listed { segments: ranges, common, .. } = word_lists(&md, "s", bytes.len() as u64).context("s's lists")?;
        assert_eq!(common.len(), ranges.len(), "each segment's common words");
        assert!(common[0].start >= ranges.last().context("a segment")?.end, "together, after the lists");
        for (c, r) in common.iter().zip(&ranges) {
            let of = |r: &Range<u64>| super::words::Segment::of(&bytes[r.start as usize..r.end as usize]);
            assert_eq!(of(c)?.rows(), of(r)?.rows());
        }
        assert_eq!(ranges.len(), 2, "one segment at row 524,288, one at the end: {ranges:?}");
        let last_group = md.row_groups().last().context("a row group")?.column(0).byte_range().0;
        assert!(ranges[0].start < last_group, "the first went in before the last row group: {ranges:?} vs {last_group}");
        let mut rows = 0;
        for r in &ranges {
            rows += Segment::of(&bytes[r.start as usize..r.end as usize])?.rows();
        }
        assert_eq!(rows, ROWS, "each segment decodes where it is, and the rows add up");
        Ok(())
    }

    /// A column of hashes, a word a row, gets no lists once there is text enough to judge it by, and one with a hash in a long line keeps them.
    #[test]
    fn a_column_of_hashes_has_no_lists() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, StringArray};
        use datafusion::arrow::datatypes::Field;
        let schema = Arc::new(Schema::new(vec![Field::new("hash", DataType::Utf8, false), Field::new("line", DataType::Utf8, false)]));
        let mut w = PARQUET.writer(schema.clone(), &[], &Indexed { blooms: vec![], words: vec!["hash".into(), "line".into()] })?;
        let hash = |k: usize| format!("{:032x}", (k as u128 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835));
        for from in (0..300_000).step_by(10_000) {
            let hashes = StringArray::from_iter_values((from..from + 10_000).map(hash));
            let lines = StringArray::from_iter_values((from..from + 10_000).map(|k| format!("{} {}", "all is well here ".repeat(24), hash(k))));
            w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(hashes) as ArrayRef, Arc::new(lines)])?)?;
        }
        assert_eq!(w.finish()?.words, ["line"]);
        Ok(())
    }

    /// A key that doesn't read as a file's lists reads as none: a file is then read whole, never an error. A good one reads.
    #[test]
    fn a_broken_key_reads_as_no_lists() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..100)) as ArrayRef])?;
        let file = |key: Option<&str>| -> Result<Vec<u8>> {
            let mut w = ArrowWriter::try_new(vec![], schema.clone(), None)?;
            w.write(&batch)?;
            if let Some(k) = key {
                w.append_key_value_metadata(KeyValue::new(WORDS.into(), k.to_string()));
            }
            w.finish()?;
            Ok(w.inner().clone())
        };
        let check = |key: Option<&str>| -> Result<Option<Listed>> {
            let bytes = file(key)?;
            let md = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone()))?.metadata().clone();
            Ok(word_lists(&md, "s", bytes.len() as u64))
        };
        let good = r#"{"v":1,"columns":{"s":{"segments":[[4,10]],"common":[[14,3]]}}}"#;
        assert_eq!(check(Some(good))?, Some(Listed { rows: 100, segments: vec![4..14], common: vec![14..17], left: vec![0..100] }), "a good key reads");
        assert_eq!(check(None)?, None, "no key");
        for key in [
            "not json",
            r#"{"columns":{"s":{"segments":[[4,10]],"common":[[20,3]]}}}"#,
            r#"{"v":2,"columns":{"s":{"segments":[[4,10]],"common":[[20,3]]}}}"#,
            r#"{"v":1,"columns":{"s":{"segments":[[4,10],[8,10]],"common":[[20,3],[23,3]]}}}"#,
            r#"{"v":1,"columns":{"s":{"segments":[[10,10],[4,3]],"common":[[20,3],[23,3]]}}}"#,
            r#"{"v":1,"columns":{"s":{"segments":[[4,0]],"common":[[20,3]]}}}"#,
            r#"{"v":1,"columns":{"s":{"segments":[[18446744073709551615,10]],"common":[[20,3]]}}}"#,
            r#"{"v":1,"columns":{"s":{"segments":[[4,1000000]],"common":[[20,3]]}}}"#,
            r#"{"v":1,"columns":{"s":{"segments":[],"common":[[20,3]]}}}"#,
            r#"{"v":1,"columns":{"s":{"segments":[[4,10]],"common":[]}}}"#,
            r#"{"v":1,"columns":{"s":{"segments":[[4,10],[14,10]],"common":[[24,3],[28,3]]}}}"#,
            r#"{"v":1,"columns":{"s":{"segments":[[4,10]],"common":[[4,1000000]]}}}"#,
            r#"{"v":1,"columns":{"s":[[4,10]]}}"#,
        ] {
            assert_eq!(check(Some(key))?, None, "{key}");
        }
        Ok(())
    }
}
