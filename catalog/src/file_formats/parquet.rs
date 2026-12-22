//! Parquet's entry: the format every table's files are in today, and the default.

use super::{BlockIndex, Blocks, Columns, FileStats, Finished, OpenFile, Rows, Stored, TableFileFormat, TableWriter, Take};
use anyhow::Context;
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use datafusion::parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::file::statistics::Statistics;
use futures::TryStreamExt;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, ParquetRowSelection};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder, ParquetSource};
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
use datafusion::physical_expr::expressions::{Column, IsNotNullExpr, IsNullExpr};
use datafusion::physical_expr::{split_conjunction, PhysicalExpr, ScalarFunctionExpr};
use std::sync::Arc;
use anyhow::Result;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::page_index::column_index::{ColumnIndex, ColumnIndexMetaData};
use datafusion::parquet::file::page_index::offset_index::PageLocation;
use datafusion::parquet::file::properties::WriterProperties;
use std::collections::BTreeMap;

#[derive(Debug)]
pub struct Parquet;

/// The entry (the engine registers it: `engine.rs`).
pub const PARQUET: Parquet = Parquet;

impl TableFileFormat for Parquet {
    fn name(&self) -> &'static str { "parquet" }
    fn ending(&self) -> &'static str { "parquet" }
    fn about(&self) -> &'static str { "the default: columnar files, which other engines read too, that a table's data is written in unless it names another format" }
    fn writer(&self, schema: SchemaRef, keys: &[String]) -> Result<Box<dyn TableWriter>> { Ok(Box::new(Writer(writer(schema, keys)?))) }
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

    fn read_rows<'a>(&'a self, file: &'a Stored, b: usize, from: usize, n: usize) -> BoxFuture<'a, Result<RecordBatch>> {
        async move {
            let paged = self.paged(file).await?;
            let n = n.min(self.rows(b).unwrap_or(usize::MAX).saturating_sub(from));
            let only = RowSelection::from(vec![RowSelector::skip(from), RowSelector::select(n)]);
            rows_of(paged, file, b, ProjectionMask::all(), Some(only)).await
        }
        .boxed()
    }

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

    fn read_column_rows<'a>(&'a self, file: &'a Stored, b: usize, columns: &'a [&'a str], pages: &'a [(usize, usize)]) -> BoxFuture<'a, Result<RecordBatch>> {
        async move {
            let paged = self.paged(file).await?;
            let rows = self.rows(b).context("no such row group")?;
            let only = RowSelection::from_consecutive_ranges(pages.iter().map(|&(from, n)| from..from + n), rows);
            rows_of(paged, file, b, projection(paged, file, columns)?, Some(only)).await
        }
        .boxed()
    }

    fn load_pages<'a>(&'a self, file: &'a Stored) -> BoxFuture<'a, Result<()>> { async move { self.paged(file).await.map(|_| ()) }.boxed() }

    fn pages_loaded(&self) -> bool { self.1.get().is_some() }

    fn bytes(&self) -> usize { self.2.load(std::sync::atomic::Ordering::Relaxed) }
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
            let store = ctx.runtime_env().object_store(&files.object_store_url)?;
            let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
            // (with its page index, so only the rows' pages are read: in the cache once read)
            let meta = DFParquetMetadata::new(store.as_ref(), &file.object_meta).with_file_metadata_cache(Some(cache)).with_page_index_policy(Some(PageIndexPolicy::Optional)).fetch_metadata().await?;
            let selection = RowSelection::from_consecutive_ranges(rows.iter().map(|r| *r..*r + 1), meta.file_metadata().num_rows() as usize);
            let mut file = file.with_extension(ParquetRowSelection::new(selection));
            file.range = None;
            Ok(DataSourceExec::from_data_source(FileScanConfigBuilder::from(files).with_file_groups(vec![FileGroup::new(vec![file])]).build()) as Arc<dyn ExecutionPlan>)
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

struct Writer(ArrowWriter<Vec<u8>>);

impl TableWriter for Writer {
    fn write(&mut self, b: &RecordBatch) -> Result<()> { Ok(self.0.write(b)?) }
    fn bytes(&self) -> usize { self.0.bytes_written() + self.0.in_progress_size() }
    // (the writer only appends, and counts what it wrote itself: what reached its sink is final; what its own buffer
    // still holds reaches the emptied sink after it)
    fn written(&mut self, at_least: usize) -> Vec<u8> {
        match self.0.inner().len() >= at_least.max(1) {
            true => std::mem::take(self.0.inner_mut()),
            false => vec![],
        }
    }
    fn finish(mut self: Box<Self>) -> Result<Finished> {
        let footer = self.0.finish()?; // (its statistics: the file's min and max, without a second pass)
        Ok(Finished { bytes: std::mem::take(self.0.inner_mut()), stats: Box::new(footer) })
    }
}

/// A footer's statistics (`manifest::from_footer`, `manifest::sizes`).
impl FileStats for ParquetMetaData {
    fn range(&self, schema: &Schema, name: &str) -> Option<(ScalarValue, ScalarValue)> { crate::manifest::from_footer(self, schema, name) }
    fn sizes(&self) -> BTreeMap<String, u64> { crate::manifest::sizes(self) }
}

/// A row group at most, as the writer counts it (`writer`).
pub const ROW_GROUP_BYTES: usize = 64 << 20;

/// A keyed table's data and dictionary pages at most, as the writer counts them (encoded, before the codec). A lookup
/// reads its row's page of each column and that column's dictionary page (`BlockIndex::read_rows`): at Parquet's 1 MB
/// each, P1's 26-column spans decoded about 5 MB for one row, 17.5 ms P50; at 64 KB, 8.3 ms, with the bench's scans,
/// the write cost and the files' size within 1% (16 KB: 7.1 ms, files 4.5% bigger).
const KEYED_PAGE: usize = 64 << 10;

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
pub fn writer(schema: SchemaRef, keys: &[String]) -> Result<ArrowWriter<Vec<u8>>> {
    let mut props = WriterProperties::builder().set_compression(codec()).set_max_row_group_bytes(Some(ROW_GROUP_BYTES));
    if !keys.is_empty() {
        props = props.set_max_row_group_row_count(Some(256 << 10)).set_data_page_size_limit(KEYED_PAGE).set_dictionary_page_size_limit(KEYED_PAGE);
    }
    for k in keys {
        props = props.set_column_bloom_filter_enabled(k.as_str().into(), true);
    }
    if let [k] = keys {
        props = props.set_column_dictionary_enabled(k.as_str().into(), false);
    }
    // System columns: row ids count up, deltas of a few bits each; versions and times repeat per
    // commit, and plain values the codec squeezes are what costs least to write (the files come
    // out the size they were without them).
    for c in crate::text::NAMES.iter().filter(|c| schema.index_of(c).is_ok()) {
        let path: datafusion::parquet::schema::types::ColumnPath = (*c).into();
        let encoding = if *c == crate::text::ROW_ID { datafusion::parquet::basic::Encoding::DELTA_BINARY_PACKED } else { datafusion::parquet::basic::Encoding::PLAIN };
        props = props.set_column_dictionary_enabled(path.clone(), false).set_column_encoding(path, encoding);
    }
    Ok(ArrowWriter::try_new_with_options(vec![], schema, plain(props.build()))?)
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

    /// A file whose bytes are taken out as it is written (`written`, a streamed put) is the same file, byte for byte, as one
    /// put whole: the bytes taken, then `finish`'s. Nothing comes out until a row group is written (keyed: 256k rows).
    #[test]
    fn a_file_taken_out_as_it_is_written_is_the_same_file() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field};
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let keys = ["id".to_string()];
        let (mut whole, mut taken) = (Box::new(Writer(writer(schema.clone(), &keys).unwrap())), Box::new(Writer(writer(schema.clone(), &keys).unwrap())));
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
            let mut w = writer(schema.clone(), keys)?;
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
        let row = footer.read_rows(&file, 0, 637, 1).await?;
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
        footer.read_rows(&file, 0, 637, 1).await?; // (its footer's pages, read once)
        let before = asked.1.load(Relaxed);
        let t = std::time::Instant::now();
        let row = footer.read_rows(&file, 0, 637, 1).await?;
        let asked_now = asked.1.load(Relaxed) - before;
        eprintln!("a row's read: {asked_now} requests, {:?}", t.elapsed());
        assert_eq!((row.num_rows(), row.column(0).as_primitive::<Int64Type>().value(0)), (1, 637));
        assert_eq!(row.column(4).as_string::<i32>().value(0), "3-37"); // (`c3`: after `id`, `c0`..`c2`)
        assert!(asked_now <= 3, "a row's pages in {asked_now} requests (one per page was 26 or more)");
        Ok(())
    }
}
