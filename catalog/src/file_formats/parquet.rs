//! Parquet's entry: the format every table's files are in today, and the default.

use super::{BlockIndex, Blocks, Columns, FileStats, Finished, Indexed, Listed, OpenFile, Page, Pages, Rows, Stored, TableFileFormat, TableWriter, Take};
use anyhow::Context;
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use datafusion::parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::file::statistics::Statistics;
use futures::TryStreamExt;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, ParquetRowSelection};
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
use datafusion::physical_expr::{split_conjunction, PhysicalExpr, ScalarFunctionExpr};
use std::sync::Arc;
use anyhow::Result;
use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::{ArrowNativeType, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, Encoding, Type as Physical, ZstdLevel};
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::page_index::column_index::{ColumnIndex, ColumnIndexMetaData};
use datafusion::parquet::file::page_index::offset_index::PageLocation;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::schema::types::ColumnPath;
use std::collections::BTreeMap;
use {super::words, datafusion::parquet::file::metadata::KeyValue, serde::{Deserialize, Serialize}};
use std::ops::Range;
use datafusion::arrow::datatypes::DataType;
use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::physical_expr_adapter::{DefaultPhysicalExprAdapterFactory, PhysicalExprAdapterFactory};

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

/// `Parquet::words`: `column`'s word lists in `file`'s footer (`word_lists`), where the column is text in the file and in the table. A file
/// read by part of its bytes, or by the places of its rows, has none: it is read as it is.
async fn words_in_file(scan: &DataSourceExec, ctx: &Arc<TaskContext>, file: &PartitionedFile, column: &str) -> Option<Listed> {
    if file.range.is_some() || file.extensions.contains::<ParquetAccessPlan>() {
        return None;
    }
    let (files, parquet) = scan.downcast_to_file_source::<ParquetSource>()?;
    let meta = paged(ctx, files, file).await.ok()?;
    let file_schema = parquet_to_arrow_schema(meta.file_metadata().schema_descr(), meta.file_metadata().key_value_metadata()).ok()?;
    let table = parquet.table_schema().table_schema();
    let name = file_column(files, table, &file_schema, column)?;
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    if !text(file_schema.field_with_name(&name).ok()?.data_type()) || !text(table.field_with_name(column).ok()?.data_type()) {
        return None;
    }
    let segments = word_lists(&meta, &name, file.object_meta.size)?;
    Some(Listed { rows: meta.file_metadata().num_rows().max(0) as usize, segments })
}

/// The name of the file's column that the table's column `column` is, as the scan's adapter reads it (a lake's files name a renamed
/// column their own way, by field id). None for one it lacks. (Its cast is of any two fields that differ, by their ids alone too:
/// `same_type` says whether the values do.)
fn file_column(files: &FileScanConfig, table: &SchemaRef, file: &Schema, column: &str) -> Option<String> {
    let index = table.index_of(column).ok()?;
    let default: Arc<dyn PhysicalExprAdapterFactory> = Arc::new(DefaultPhysicalExprAdapterFactory);
    let adapter = files.expr_adapter_factory.clone().unwrap_or(default);
    let found = adapter.create(table.clone(), Arc::new(file.clone())).ok()?.rewrite(Arc::new(Column::new(column, index))).ok()?;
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
    DFParquetMetadata::new(store.as_ref(), &file.object_meta).with_file_metadata_cache(Some(cache)).with_page_index_policy(Some(PageIndexPolicy::Optional)).fetch_metadata().await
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
    fn open(&self, bytes: bytes::Bytes) -> Result<Box<dyn OpenFile>> {
        use datafusion::arrow::datatypes::DataType;
        let file = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())?.schema().clone();
        let views = file.fields().iter().map(|f| match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => Arc::new(f.as_ref().clone().with_data_type(DataType::Utf8View)),
            _ => f.clone(),
        });
        let hint = Arc::new(Schema::new_with_metadata(views.collect::<Vec<_>>(), file.metadata().clone()));
        Ok(Box::new(Open(bytes.clone(), ArrowReaderMetadata::load(&bytes, ArrowReaderOptions::new().with_schema(hint))?, None)))
    }
}

/// A file's bytes and their footer, and the row groups read of it (None: all).
struct Open(bytes::Bytes, ArrowReaderMetadata, Option<Vec<usize>>);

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

/// The row groups a scan of `ranges` of a file reads: those whose first page (its first column's dictionary page, or
/// else its first data page) starts in one of them, as DataFusion's Parquet reader picks them for a file's byte range
/// (`prune_by_range`), so a split read from memory (`hot.rs`) holds the rows its read from the file would.
pub(crate) fn groups_within(meta: &ParquetMetaData, ranges: &[(u64, u64)]) -> Vec<usize> {
    let starts = |g: &datafusion::parquet::file::metadata::RowGroupMetaData| {
        let c = g.column(0);
        c.dictionary_page_offset().unwrap_or_else(|| c.data_page_offset()).max(0) as u64
    };
    meta.row_groups().iter().enumerate().filter(|(_, g)| ranges.iter().any(|&(from, to)| (from..to).contains(&starts(g)))).map(|(i, _)| i).collect()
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
}

/// The footer's key for the word lists (`WORDS`): each column's segments' offsets and lengths. One struct for writing and reading.
#[derive(Serialize, Deserialize)]
struct WordsKey {
    v: u64,
    columns: BTreeMap<String, Vec<(u64, u64)>>,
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
            text.then(|| WordsOf { column, name: name.clone(), lists: words::Lists::new(), at: vec![] })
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
    w: Option<ArrowWriter<Vec<u8>>>,
}

impl Writer {
    /// Begins the file with the rows that waited.
    fn begin(&mut self) -> Result<()> {
        let first = std::mem::take(&mut self.first);
        let mut w = indexed_writer(self.schema.clone(), &self.keys, &first, &self.blooms)?;
        for b in &first {
            w.write(b)?;
        }
        self.w = Some(w);
        Ok(())
    }

    /// Adds `b`'s rows to each word list, also while the first rows wait (their lists are the file's too).
    fn add_lists(&mut self, b: &RecordBatch) -> Result<()> {
        for x in &mut self.words {
            x.lists.add(b.column(x.column))?;
        }
        Ok(())
    }

    /// Writes the segments the lists have finished into the file, where it is now: between two row groups, since a row group is
    /// written whole when it is flushed. `write_all` counts the bytes, so the footer's offsets hold. `rest`: the lists' last
    /// segments too. Nothing until the file has begun.
    fn put_lists(&mut self, rest: bool) -> Result<()> {
        let Some(w) = self.w.as_mut() else { return Ok(()) };
        for x in &mut self.words {
            let segments = if rest { std::mem::take(&mut x.lists).finish() } else { x.lists.done() };
            for s in segments {
                x.at.push((w.bytes_written() as u64, s.len() as u64));
                w.write_all(&s)?;
            }
        }
        Ok(())
    }

    /// At the file's end: its last row group flushed, the lists' rest written beside the footer, and the key that says where they
    /// are. A file with no word lists is not touched.
    fn end_lists(&mut self) -> Result<()> {
        if self.words.is_empty() {
            return Ok(());
        }
        self.w.as_mut().expect("begun").flush()?;
        self.put_lists(true)?;
        let columns: BTreeMap<String, Vec<(u64, u64)>> = self.words.iter().filter(|x| !x.at.is_empty()).map(|x| (x.name.clone(), x.at.clone())).collect();
        if !columns.is_empty() {
            let key = serde_json::to_string(&WordsKey { v: 1, columns })?;
            self.w.as_mut().expect("begun").append_key_value_metadata(KeyValue::new(WORDS.into(), key));
        }
        Ok(())
    }

    /// The columns whose word lists the file carries: those with a segment written.
    fn words_kept(&self) -> Vec<String> { self.words.iter().filter(|x| !x.at.is_empty()).map(|x| x.name.clone()).collect() }
}

impl TableWriter for Writer {
    fn write(&mut self, b: &RecordBatch) -> Result<()> {
        self.add_lists(b)?;
        if let Some(w) = &mut self.w {
            w.write(b)?;
        } else {
            self.first.push(b.clone());
            self.waits = (self.waits.0 + b.num_rows(), self.waits.1 + crate::answer::size(b));
            if self.waits.0 >= LOOKED {
                self.begin()?;
            }
        }
        self.put_lists(false)
    }
    fn bytes(&self) -> usize { self.w.as_ref().map_or(self.waits.1, |w| w.bytes_written() + w.in_progress_size()) }
    // (the writer only appends, and counts what it wrote itself: what reached its sink is final; what its own buffer
    // still holds reaches the emptied sink after it)
    fn written(&mut self, at_least: usize) -> Vec<u8> {
        match &mut self.w {
            Some(w) if w.inner().len() >= at_least.max(1) => std::mem::take(w.inner_mut()),
            _ => vec![],
        }
    }
    fn finish(mut self: Box<Self>) -> Result<Finished> {
        if self.w.is_none() {
            self.begin()?;
        }
        self.end_lists()?;
        let words = self.words_kept();
        let mut w = self.w.take().expect("begun");
        let footer = w.finish()?; // (its statistics: the file's min and max, without a second pass)
        Ok(Finished { bytes: std::mem::take(w.inner_mut()), stats: Box::new(footer), words })
    }
}

/// The byte ranges of column `column`'s word lists in a file of `bytes` bytes, whose footer is `md`: each segment's place, as
/// `put_lists` wrote it (`words::Segment::of` reads one). None when the file has no lists for it, or its key can't be understood
/// (not JSON, another version, a range empty, past the file, overflowing, or overlapping or before the one before it): such a
/// file is read whole, never an error.
pub fn word_lists(md: &ParquetMetaData, column: &str, bytes: u64) -> Option<Vec<std::ops::Range<u64>>> {
    let kv = md.file_metadata().key_value_metadata()?.iter().find(|kv| kv.key == WORDS)?;
    let key: WordsKey = serde_json::from_str(kv.value.as_deref()?).ok()?;
    let spans = key.columns.get(column).filter(|s| key.v == 1 && !s.is_empty())?;
    let mut out: Vec<std::ops::Range<u64>> = Vec::with_capacity(spans.len());
    for &(at, len) in spans {
        let end = at.checked_add(len)?;
        if len == 0 || end > bytes || out.last().is_some_and(|p| at < p.end) {
            return None;
        }
        out.push(at..end);
    }
    Some(out)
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
    // out the size they were without them).
    for c in crate::text::NAMES.iter().filter(|c| schema.index_of(c).is_ok()) {
        let path: ColumnPath = (*c).into();
        let encoding = if *c == crate::text::ROW_ID { Encoding::DELTA_BINARY_PACKED } else { Encoding::PLAIN };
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
    fn batches_of(schema: &SchemaRef, text: &[Option<String>], sizes: &[usize]) -> Result<Vec<RecordBatch>> {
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
        let batches = batches_of(&schema, &text, &[1, 4999, 37, 8192, 2000])?;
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
        let ranges = word_lists(&md, "s", bytes.len() as u64).context("s's lists")?;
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
            let s = StringArray::from_iter_values((from..from + 50_000).map(|k| format!("row {k}")));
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
        let ranges = word_lists(&md, "s", bytes.len() as u64).context("s's lists")?;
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
        let check = |key: Option<&str>| -> Result<Option<Vec<std::ops::Range<u64>>>> {
            let bytes = file(key)?;
            let md = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone()))?.metadata().clone();
            Ok(word_lists(&md, "s", bytes.len() as u64))
        };
        assert_eq!(check(Some(r#"{"v":1,"columns":{"s":[[4,10]]}}"#))?, Some(vec![4..14]), "a good key reads");
        assert_eq!(check(None)?, None, "no key");
        for key in [
            "not json",
            r#"{"columns":{"s":[[4,10]]}}"#,
            r#"{"v":2,"columns":{"s":[[4,10]]}}"#,
            r#"{"v":1,"columns":{"s":[[4,10],[8,10]]}}"#,
            r#"{"v":1,"columns":{"s":[[10,10],[4,3]]}}"#,
            r#"{"v":1,"columns":{"s":[[4,0]]}}"#,
            r#"{"v":1,"columns":{"s":[[18446744073709551615,10]]}}"#,
            r#"{"v":1,"columns":{"s":[[4,1000000]]}}"#,
            r#"{"v":1,"columns":{"s":[]}}"#,
        ] {
            assert_eq!(check(Some(key))?, None, "{key}");
        }
        Ok(())
    }
}
