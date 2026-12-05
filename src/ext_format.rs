//! A file format an installed extension adds (step 15-6, designs: l2-wip/step15-6-design.md): DataFusion's `FileFormat` over
//! the extension's part, so its files are read as Parquet's and CSV's are, by the one listing and reader (`ext_names`):
//! a path, a glob, a folder, `read_<format>(…)`, `CREATE EXTERNAL TABLE … STORED AS <format>`, at every door. Its columns
//! come from the first file's head (`infer`), and each file is read whole, in pieces of `PIECE` bytes pushed through one
//! instance of the part (`wasm::Reading`): a read holds a piece and a row, whatever the file's size. `COPY … TO` writes
//! the format's files through DataFusion's own COPY (`write`), so a file, a folder and `PARTITION_BY` folders are as for
//! CSV: each file by one instance of the part (`wasm::Writing`), a batch's bytes at a time, put as one object.
use crate::wasm::{Limits, Loaded};
use anyhow::Result;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, GetExt, Statistics};
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::file_format::write::demux::DemuxedStreamReceiver;
use datafusion::datasource::file_format::{format_as_file_type, FileFormat, FileFormatFactory};
use datafusion::datasource::physical_plan::{FileSink, FileSinkConfig};
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::object_store::buffered::BufWriter;
use datafusion::physical_expr::LexRequirement;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileOpenFuture, FileOpener, FileScanConfig, FileSource};
use datafusion::datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExprs;
use datafusion::physical_plan::ExecutionPlan;
use futures::{StreamExt, TryStreamExt};
use std::collections::BTreeMap;
use std::sync::Arc;

/// The bytes of a file pushed to the part at once: a read holds one piece (and a row it cuts) in the part's memory.
const PIECE: u64 = 8 << 20;

/// The bytes of a file's head its columns are inferred from: the whole file up to this, else its first this many.
const HEAD: u64 = 1 << 20;

/// DataFusion's format of `added`, an extension's file format in `part`, for a read with `given` (the format's own options,
/// as the caller wrote them: `delim => ';'`). An option the format doesn't take is refused before the part is asked.
pub fn format(part: Arc<Loaded>, added: &crate::extension::FormatAdded, given: &BTreeMap<String, String>) -> Result<Arc<dyn FileFormat>> {
    if let Some(k) = given.keys().find(|k| !added.options.contains(k)) {
        return Err(crate::codes::coded("22023", format!("{} files have no option {k}: {}", added.name, added.options.join(", "))));
    }
    let options = serde_json::to_string(given)?;
    let ending = added.suffixes.first().cloned().unwrap_or_else(|| added.name.clone());
    Ok(Arc::new(ExtensionFormat { read: Read { part, format: added.name.clone(), options }, ending }))
}

/// What a read of the format needs: the part, the format's name, and the read's options as JSON.
#[derive(Clone)]
struct Read {
    part: Arc<Loaded>,
    format: String,
    options: String,
}

impl std::fmt::Debug for Read {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}'s {}", self.part.name, self.format) }
}

/// An anyhow error for DataFusion, its SQLSTATE kept (`codes::for_datafusion`).
fn df(e: anyhow::Error) -> DataFusionError { crate::codes::for_datafusion(e) }

/// One call of the part off the async threads, waiting its turn among the node's extension calls (`extension::calling`).
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> datafusion::error::Result<T> {
    tokio::task::spawn_blocking(move || crate::extension::calling(f)).await.map_err(|e| DataFusionError::External(Box::new(e)))?.map_err(df)
}

#[derive(Debug)]
struct ExtensionFormat {
    read: Read,
    ending: String,
}

#[async_trait::async_trait]
impl FileFormat for ExtensionFormat {
    fn get_ext(&self) -> String { self.ending.clone() }

    fn get_ext_with_compression(&self, c: &FileCompressionType) -> datafusion::error::Result<String> { Ok(format!("{}{}", self.ending, c.get_ext())) }

    fn compression_type(&self) -> Option<FileCompressionType> { None }

    /// The first file's columns, from its head: every file of a read has the first's (a file of other columns fails its read).
    async fn infer_schema(&self, _: &dyn Session, store: &Arc<dyn ObjectStore>, objects: &[ObjectMeta]) -> datafusion::error::Result<SchemaRef> {
        let Some(first) = objects.first() else { return Ok(Arc::new(Schema::empty())) };
        let head = store.get_range(&first.location, 0..first.size.min(HEAD)).await?;
        let read = self.read.clone();
        Ok(Arc::new(blocking(move || read.part.infer(&read.format, &head, &read.options, Limits::now())).await?))
    }

    async fn infer_stats(&self, _: &dyn Session, _: &Arc<dyn ObjectStore>, table: SchemaRef, _: &ObjectMeta) -> datafusion::error::Result<Statistics> { Ok(Statistics::new_unknown(&table)) }

    async fn create_physical_plan(&self, _: &dyn Session, conf: FileScanConfig) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> { Ok(DataSourceExec::from_data_source(conf)) }

    async fn create_writer_physical_plan(&self, input: Arc<dyn ExecutionPlan>, _: &dyn Session, config: FileSinkConfig, order: Option<LexRequirement>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        if config.insert_op != datafusion::logical_expr::dml::InsertOp::Append {
            return Err(df(crate::codes::coded("0A000", format!("{} files are written new (COPY … TO), not replaced in place", self.read.format))));
        }
        Ok(Arc::new(DataSinkExec::new(input, Arc::new(Sink { read: self.read.clone(), config }), order)))
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        Arc::new(Source { read: self.read.clone(), projection: SplitProjection::unprojected(&table_schema), table_schema, metrics: ExecutionPlanMetricsSet::new() })
    }
}

/// The format's files in a scan: each read whole, by one instance of the part (no byte ranges: a row's end is the
/// extension's to find).
#[derive(Clone)]
struct Source {
    read: Read,
    table_schema: TableSchema,
    projection: SplitProjection,
    metrics: ExecutionPlanMetricsSet,
}

impl FileSource for Source {
    fn create_file_opener(&self, store: Arc<dyn ObjectStore>, _: &FileScanConfig, _: usize) -> datafusion::error::Result<Arc<dyn FileOpener>> {
        let schema = self.table_schema.file_schema().clone();
        let columns = self.projection.file_indices.clone();
        let opener: Arc<dyn FileOpener> = Arc::new(Opener { read: self.read.clone(), store, schema, columns });
        ProjectionOpener::try_new(self.projection.clone(), opener, self.table_schema.file_schema())
    }

    fn table_schema(&self) -> &TableSchema { &self.table_schema }

    fn with_batch_size(&self, _: usize) -> Arc<dyn FileSource> { Arc::new(self.clone()) } // (a batch is the rows a piece completes)

    fn try_pushdown_projection(&self, projection: &ProjectionExprs) -> datafusion::error::Result<Option<Arc<dyn FileSource>>> {
        let merged = self.projection.source.try_merge(projection)?;
        Ok(Some(Arc::new(Source { projection: SplitProjection::new(self.table_schema.file_schema(), &merged), ..self.clone() })))
    }

    fn projection(&self) -> Option<&ProjectionExprs> { Some(&self.projection.source) }

    fn metrics(&self) -> &ExecutionPlanMetricsSet { &self.metrics }

    fn file_type(&self) -> &str { &self.read.format }

    fn supports_repartitioning(&self) -> bool { false }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>) -> datafusion::error::Result<TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(self.projection.source.iter(), f)
    }
}

/// A query's rows written to `to` in an extension's format (`format`, as `ext_names::file_format` made it for the write's
/// options), by DataFusion's COPY: one file, or a folder of them (`single`: false), in `partition` folders by value. Its
/// answer: how many rows, as the built-in formats' COPY gives it.
pub async fn write(df: datafusion::prelude::DataFrame, format: Arc<dyn FileFormat>, to: &str, single: bool, partition: Vec<String>) -> anyhow::Result<Vec<RecordBatch>> {
    let (state, plan) = df.into_parts();
    let single = std::collections::HashMap::from([("single_file_output".to_string(), single.to_string())]);
    let plan = datafusion::logical_expr::LogicalPlanBuilder::copy_to(plan, to.to_string(), format_as_file_type(Arc::new(Factory(format))), single, partition)?.build()?;
    Ok(datafusion::prelude::DataFrame::new(state, plan).collect().await?)
}

/// The write's format for DataFusion's COPY, made already (its options are the write's).
#[derive(Debug)]
struct Factory(Arc<dyn FileFormat>);

impl GetExt for Factory {
    fn get_ext(&self) -> String { self.0.get_ext() }
}

impl FileFormatFactory for Factory {
    fn create(&self, _: &dyn Session, _: &std::collections::HashMap<String, String>) -> datafusion::error::Result<Arc<dyn FileFormat>> { Ok(self.0.clone()) }

    fn default(&self) -> Arc<dyn FileFormat> { self.0.clone() }
}

/// A COPY's files of the format: each written by one instance of the part, its batches' bytes in order, put as one object
/// (in parts, as it grows) once the part gives its last bytes. A file whose write fails isn't put.
#[derive(Debug)]
struct Sink {
    read: Read,
    config: FileSinkConfig,
}

impl DisplayAs for Sink {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{:?} to {}", self.read, self.config.original_url) }
}

#[async_trait::async_trait]
impl DataSink for Sink {
    fn schema(&self) -> &SchemaRef { self.config.output_schema() }

    async fn write_all(&self, data: SendableRecordBatchStream, context: &Arc<TaskContext>) -> datafusion::error::Result<u64> { FileSink::write_all(self, data, context).await }
}

#[async_trait::async_trait]
impl FileSink for Sink {
    fn config(&self) -> &FileSinkConfig { &self.config }

    async fn spawn_writer_tasks_and_join(&self, _: &Arc<TaskContext>, demux: SpawnedTask<datafusion::error::Result<()>>, mut files: DemuxedStreamReceiver, store: Arc<dyn ObjectStore>) -> datafusion::error::Result<u64> {
        // (every file at once: the demux fills each file's channel as its rows come, and waits on one that is full)
        let mut writes = tokio::task::JoinSet::new();
        while let Some((path, batches)) = files.recv().await {
            writes.spawn(file(self.read.clone(), BufWriter::new(store.clone(), path), batches));
        }
        let mut rows = 0;
        while let Some(written) = writes.join_next().await {
            rows += written.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
        }
        demux.join_unwind().await.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
        Ok(rows)
    }
}

/// One file of a COPY: its batches through one instance of the part (opened with the first's columns: the demux sends
/// every file one, empty when the query has no rows), the bytes to `out`. How many rows.
async fn file(read: Read, mut out: BufWriter, mut batches: tokio::sync::mpsc::Receiver<RecordBatch>) -> datafusion::error::Result<u64> {
    use tokio::io::AsyncWriteExt;
    let Some(first) = batches.recv().await else { return Ok(0) };
    let written = async {
        let columns = first.schema();
        let mut w = blocking(move || read.part.write(&read.format, columns, &read.options, Limits::now())).await?;
        let (mut rows, mut next) = (0, Some(first));
        while let Some(batch) = next {
            rows += batch.num_rows() as u64;
            let (bytes, back) = blocking(move || {
                let mut w = w;
                Ok((w.batch(&batch)?, w))
            })
            .await?;
            w = back;
            out.write_all(&bytes).await?;
            next = batches.recv().await;
        }
        out.write_all(&blocking(move || w.finish()).await?).await?;
        Ok::<_, DataFusionError>(rows)
    }
    .await;
    match written {
        Ok(rows) => {
            out.shutdown().await?;
            Ok(rows)
        }
        Err(e) => {
            let _ = out.abort().await; // (a part put so far goes)
            Err(e)
        }
    }
}

/// Opens one file: the part reads it as `schema` (the file's columns), and the scan keeps `columns` of them.
struct Opener {
    read: Read,
    store: Arc<dyn ObjectStore>,
    schema: SchemaRef,
    columns: Vec<usize>,
}

impl FileOpener for Opener {
    fn open(&self, file: PartitionedFile) -> datafusion::error::Result<FileOpenFuture> {
        let (read, store, schema, columns) = (self.read.clone(), self.store.clone(), self.schema.clone(), self.columns.clone());
        Ok(Box::pin(async move {
            let (path, size) = (file.object_meta.location.clone(), file.object_meta.size);
            let reading = blocking(move || read.part.read(&read.format, schema, &read.options, Limits::now())).await?;
            // (each piece in turn, its rows as the part completes them; the last piece ends the read)
            let pieces = futures::stream::try_unfold(Some((reading, 0u64)), move |at| {
                let (store, path) = (store.clone(), path.clone());
                async move {
                    let Some((mut reading, from)) = at else { return Ok(None) };
                    let to = (from + PIECE).min(size);
                    let bytes = if to > from { store.get_range(&path, from..to).await? } else { bytes::Bytes::new() };
                    let last = to == size;
                    let (batches, reading) = blocking(move || {
                        let batches = reading.chunk(&bytes, last)?;
                        Ok((batches, reading))
                    })
                    .await?;
                    Ok::<_, DataFusionError>(Some((batches, (!last).then_some((reading, to)))))
                }
            });
            let rows = pieces.map_ok(|batches| futures::stream::iter(batches.into_iter().map(Ok))).try_flatten();
            Ok(rows.and_then(move |b: RecordBatch| futures::future::ready(b.project(&columns).map_err(DataFusionError::from))).boxed())
        }))
    }
}
