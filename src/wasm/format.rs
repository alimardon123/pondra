//! A file format an installed extension adds (step 15-6, designs: l2-wip/step15-6-design.md): DataFusion's `FileFormat` over
//! the extension's part, so its files are read as Parquet's and CSV's are, by the one listing and reader (`ext_names`):
//! a path, a glob, a folder, `read_<format>(…)`, `CREATE EXTERNAL TABLE … STORED AS <format>`, at every door. Its columns
//! come from the first file's head (`infer`), and each file is read whole, in pieces of `PIECE` bytes pushed through one
//! instance of the part (`wasm::Reading`): a read holds a piece and a row, whatever the file's size. `COPY … TO` writes
//! the format's files through DataFusion's own COPY (`copy::write_as`), so a file, a folder and `PARTITION_BY` folders are as for
//! CSV: each file by one instance of the part (`wasm::Writing`), a batch's bytes at a time, put as one object, at most `MOST_OPEN`
//! files at once.
use crate::wasm::{Limits, Loaded, Writing};
use anyhow::Result;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, GetExt, Statistics};
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::file_format::write::demux::DemuxedStreamReceiver;
use datafusion::datasource::file_format::FileFormat;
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
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExprs;
use datafusion::physical_plan::ExecutionPlan;
use futures::{StreamExt, TryStreamExt};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

/// The bytes of a file pushed to the part at once: a read holds one piece (and a row it cuts) in the part's memory.
const PIECE: u64 = 8 << 20;

/// The bytes of a file's head its columns are inferred from: the whole file up to this, else its first this many.
const HEAD: u64 = 1 << 20;

/// The most files of a COPY written at once, an instance of the part each: past it, the file written to least lately is
/// finished, and its partition's later rows go to a file of their own beside it (`_1`, `_2`, …), as DuckDB's
/// partitioned_write_max_open_files (audit 12-06 M9).
const MOST_OPEN: usize = if cfg!(test) { 2 } else { 100 };

/// DataFusion's format of `added`, an extension's file format in `part`, for a read with `given` (the format's own options,
/// as the caller wrote them: `delim => ';'`). An option the format doesn't take is refused before the part is asked.
pub fn format(part: Arc<Loaded>, added: &crate::ext_names::FormatAdded, given: &BTreeMap<String, String>) -> Result<Arc<dyn FileFormat>> {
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
        // (every file at once, as the demux sends it: the demux fills each file's channel as its rows come, and waits on one that
        // is full; a file past MOST_OPEN waits for a room, which another file's finished part gives it)
        let open = Arc::new(Open { room: Arc::new(Semaphore::new(MOST_OPEN)), files: Mutex::new(BTreeMap::new()), tick: AtomicU64::new(0) });
        let mut writes = tokio::task::JoinSet::new();
        let mut me = 0;
        while let Some((path, batches)) = files.recv().await {
            writes.spawn(file(self.read.clone(), store.clone(), path, open.clone(), me, batches));
            me += 1;
        }
        let mut rows = 0;
        while let Some(written) = writes.join_next().await {
            rows += written.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
        }
        demux.join_unwind().await.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
        Ok(rows)
    }
}

/// The files of one COPY, for at most `MOST_OPEN` of them to have an open part: each file's tick (when it was last written,
/// the least recent is finished first) and the signal that finishes its part.
struct Open {
    room: Arc<Semaphore>,
    files: Mutex<BTreeMap<usize, (u64, Arc<Notify>)>>,
    tick: AtomicU64,
}

impl Open {
    /// Records file `me` as just written.
    fn wrote(&self, me: usize, finish: &Arc<Notify>) {
        let tick = self.tick.fetch_add(1, Ordering::Relaxed);
        self.files.lock().unwrap().insert(me, (tick, finish.clone()));
    }

    /// Forgets file `me`, its part finished.
    fn closed(&self, me: usize) { self.files.lock().unwrap().remove(&me); }

    /// A permit for a part of file `me`: while none is free, the file written to least lately is asked to finish its part.
    async fn room(&self, me: usize) -> OwnedSemaphorePermit {
        loop {
            if let Ok(permit) = self.room.clone().try_acquire_owned() {
                return permit;
            }
            let least = self.files.lock().unwrap().iter().filter(|(id, _)| **id != me).min_by_key(|(_, (tick, _))| *tick).map(|(_, (_, finish))| finish.clone());
            if let Some(finish) = least {
                finish.notify_one();
            }
            // (asks again every so often: the file asked may be busy, and a signal it doesn't take yet is kept)
            tokio::select! {
                permit = self.room.clone().acquire_owned() => return permit.expect("the room is never closed"),
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
        }
    }
}

/// One open part of a file: its writer (out of it while a batch or the end is in the part's hands), the object its bytes
/// go to, and the room it holds, given back with it.
struct Part {
    w: Option<Writing>,
    out: BufWriter,
    _room: OwnedSemaphorePermit,
}

/// Finishes a file's open part: its last bytes, then its object put, and its room given back.
async fn finish_part(part: &mut Option<Part>, open: &Open, me: usize) -> datafusion::error::Result<()> {
    use tokio::io::AsyncWriteExt;
    let Some(p) = part.as_mut() else { return Ok(()) };
    let w = p.w.take().expect("an open part has its writer");
    p.out.write_all(&blocking(move || w.finish()).await?).await?;
    p.out.shutdown().await?;
    *part = None;
    open.closed(me);
    Ok(())
}

/// One file of a COPY: its batches through instances of the part, one open at a time, each part's bytes to an object of its
/// own (`named`). A part opens with the batch's columns when the file has none, once it has a room (the demux sends every
/// file a first batch, empty when the query has no rows, so the first part is always written); it is finished when asked,
/// or at the end. How many rows.
async fn file(read: Read, store: Arc<dyn ObjectStore>, path: Path, open: Arc<Open>, me: usize, mut batches: tokio::sync::mpsc::Receiver<RecordBatch>) -> datafusion::error::Result<u64> {
    use tokio::io::AsyncWriteExt;
    let Some(first) = batches.recv().await else { return Ok(0) };
    let finish = Arc::new(Notify::new());
    let mut part: Option<Part> = None;
    let mut first = Some(first);
    let written = async {
        let (mut rows, mut parts) = (0u64, 0usize);
        loop {
            let batch = match first.take() {
                Some(batch) => batch,
                None => tokio::select! {
                    biased;
                    _ = finish.notified(), if part.is_some() => {
                        finish_part(&mut part, &open, me).await?;
                        continue;
                    }
                    batch = batches.recv() => match batch {
                        Some(batch) => batch,
                        None => break,
                    },
                },
            };
            if part.is_none() {
                let room = open.room(me).await;
                let at = named(&path, parts);
                parts += 1;
                let (r, columns) = (read.clone(), batch.schema());
                let w = blocking(move || r.part.write(&r.format, columns, &r.options, Limits::now())).await?;
                part = Some(Part { w: Some(w), out: BufWriter::new(store.clone(), at), _room: room });
            }
            rows += batch.num_rows() as u64;
            let p = part.as_mut().expect("a part is open");
            let w = p.w.take().expect("an open part has its writer");
            let (bytes, w) = blocking(move || {
                let mut w = w;
                Ok((w.batch(&batch)?, w))
            })
            .await?;
            p.w = Some(w);
            p.out.write_all(&bytes).await?;
            open.wrote(me, &finish);
        }
        finish_part(&mut part, &open, me).await?;
        Ok::<_, DataFusionError>(rows)
    }
    .await;
    match written {
        Ok(rows) => Ok(rows),
        Err(e) => {
            if let Some(p) = part.as_mut() {
                let _ = p.out.abort().await; // (a part put so far goes)
            }
            open.closed(me);
            Err(e)
        }
    }
}

/// The path of a file's `k`th part: `path` for the first, else its name with `_{k}` before its last `.` (DataFusion names a
/// partition's file `{write_id}_{part}.{ext}`, so `abc_0.csvw` is `abc_0_1.csvw` for the second).
fn named(path: &Path, k: usize) -> Path {
    if k == 0 {
        return path.clone();
    }
    let whole: &str = path.as_ref();
    let at = whole.rfind('/').map_or(0, |i| i + 1);
    let (dir, name) = whole.split_at(at);
    let name = match name.rfind('.') {
        Some(i) => format!("{}_{k}{}", &name[..i], &name[i..]),
        None => format!("{name}_{k}"),
    };
    Path::from(format!("{dir}{name}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_later_part_is_a_file_beside_the_first() {
        let first = Path::from("thirds/third=0/abc_0.csvw");
        assert_eq!(named(&first, 0).as_ref(), "thirds/third=0/abc_0.csvw");
        assert_eq!(named(&first, 1).as_ref(), "thirds/third=0/abc_0_1.csvw");
        assert_eq!(named(&Path::from("out/abc"), 2).as_ref(), "out/abc_2");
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
