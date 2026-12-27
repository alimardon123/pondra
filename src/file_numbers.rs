//! Numbers of CSV and JSON files, read from their own text (`Number`): exact, however many digits one has and wherever its exponent
//! puts them, and rounded at the column's scale as a cast rounds. Arrow's readers parse a decimal in an integer that wraps past 38
//! digits when the number has an exponent, and cut what is past the scale.
//!
//! `ext_names::read_files` reads such a column as text and takes `Number` of it. DataFusion's CSV scan gives a cell's text as it is; its
//! JSON scan refuses a number where text is asked for, so a JSON file is read by `Json`: the same scan, with Arrow's reader told to give it.
use datafusion::arrow::array::{Array, ArrayRef, ArrowNativeTypeOp, AsArray, BooleanArray, PrimitiveBuilder, StringArray};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, DecimalType, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::reader::{infer_json_schema, Decoder};
use datafusion::arrow::json::ReaderBuilder;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::config::CsvOptions;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::Statistics;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::DEFAULT_SCHEMA_INFER_MAX_RECORD;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::json::{JsonDecoder, JsonFormat};
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{CsvSource, FileOpenFuture, FileOpener, FileScanConfig, FileScanConfigBuilder, FileSinkConfig, FileSource};
use datafusion::datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::LexRequirement;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{DisplayFormatType, ExecutionPlan, PhysicalExpr};
use datafusion_datasource::boundary_stream::AlignedBoundaryStream;
use datafusion_datasource::decoder::{deserialize_stream, DecoderDeserializer};
use crate::codes::Coded;
use crate::file_shape::{kept_columns, lines_of, look, read_at, syntax_of, Cut, Look, Records};
use crate::file_refusals::{further, Files, Said, Unread, LINES_IN_VALUES};
use crate::json_lines::{lines, whole_rows, Ends, Pieces, Rows};
use crate::unpacked::unpacked;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryFutureExt, TryStreamExt};
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

/// `pondra_number(text)`: a file's number as a decimal or an integer.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Number {
    signature: Signature,
    to: DataType,
    column: String,
}

impl Number {
    /// The numbers of the file's column `column`, whose name a refusal says.
    pub fn of(column: &str, to: &DataType) -> Number { Number { signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable), to: to.clone(), column: column.to_string() } }

    /// The refusal of the first of `text` that is no number of the type, in the words of its column's.
    fn refused(&self, text: &StringArray) -> Option<DataFusionError> {
        let at = (0..text.len()).find(|&i| numbers(&text.slice(i, 1), &self.to).is_err())?;
        Some(Unread::of(text.value(at), &self.to, &self.column, None).into())
    }
}

impl ScalarUDFImpl for Number {
    fn name(&self) -> &str { "pondra_number" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(self.to.clone()) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let text = args.args[0].to_array(args.number_rows)?;
        let text = text.as_string();
        Ok(ColumnarValue::Array(numbers(text, &self.to).map_err(|e| self.refused(text).unwrap_or(e))?))
    }
}

fn numbers(text: &StringArray, to: &DataType) -> Result<ArrayRef> {
    Ok(match *to {
        DataType::Decimal32(p, s) => decimals::<Decimal32Type>(text, p, s)?,
        DataType::Decimal64(p, s) => decimals::<Decimal64Type>(text, p, s)?,
        DataType::Decimal128(p, s) => decimals::<Decimal128Type>(text, p, s)?,
        DataType::Decimal256(p, s) => decimals::<Decimal256Type>(text, p, s)?,
        _ => crate::casts::into(&decimals::<Decimal128Type>(text, 38, 0)?, to)?, // (an integer)
    })
}

fn decimals<T: DecimalType>(text: &StringArray, precision: u8, scale: i8) -> Result<ArrayRef, ArrowError> {
    let mut out = PrimitiveBuilder::<T>::with_capacity(text.len()).with_precision_and_scale(precision, scale)?;
    for v in text {
        out.append_option(v.map(|v| units::<T>(v, precision, scale)).transpose()?);
    }
    Ok(Arc::new(out.finish()))
}

/// A number's text in units of its scale, rounded half away from zero. A text that is no number, or one too big for its precision, is
/// refused (`Number::refused` says it in Postgres's words).
pub(crate) fn units<T: DecimalType>(text: &str, precision: u8, scale: i8) -> Result<T::Native, ArrowError> {
    let none = || ArrowError::ParseError(format!("can't parse the string value {text} to decimal"));
    let big = || ArrowError::ParseError(format!("parse decimal overflow ({text})"));
    let (negative, unsigned) = match text.trim() {
        t if t.starts_with('-') => (true, &t[1..]),
        t => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let (digits, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], power(&unsigned[at + 1..]).ok_or_else(none)?),
        None => (unsigned, 0),
    };
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    let figures = || whole.bytes().chain(part.bytes());
    if digits.len() == digits.matches('.').count() || !figures().all(|b| b.is_ascii_digit()) {
        return Err(none());
    }
    let kept = whole.len() as i64 + exponent + scale as i64; // (how many of the digits are units or above; past the last one, zeros)
    let (mut v, mut held, mut up) = (T::Native::ZERO, 0i64, false);
    for (at, b) in figures().enumerate() {
        if at as i64 >= kept {
            up = at as i64 == kept && b >= b'5';
            break;
        }
        if held > 0 || b != b'0' {
            held += 1;
            if held > precision as i64 {
                return Err(big());
            }
            v = v.mul_wrapping(T::Native::usize_as(10)).add_wrapping(T::Native::usize_as((b - b'0') as usize));
        }
    }
    let zeros = (kept - (whole.len() + part.len()) as i64).max(0);
    if held > 0 && held + zeros > precision as i64 {
        return Err(big());
    }
    if held > 0 {
        (0..zeros).for_each(|_| v = v.mul_wrapping(T::Native::usize_as(10)));
    }
    if up {
        v = v.add_wrapping(T::Native::ONE);
        T::validate_decimal_precision(v, precision, scale).map_err(|_| big())?; // (999.5 of three digits)
    }
    Ok(if negative { v.neg_wrapping() } else { v })
}

/// An exponent (`5`, `+05`, `-3`); one of more digits than a number has any use for is as large as matters.
fn power(text: &str) -> Option<i64> {
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n = digits.parse::<i64>().unwrap_or(i64::MAX).min(1 << 40);
    Some(if text.starts_with('-') { -n } else { n })
}

/// DataFusion's JSON format (a row a line), its files read by `JsonText`. `guessed`: its columns come from a sample of its
/// first rows, not from what the query or the table declares, so a key the sample lacked is refused when every column is read.
/// `whole`: the files' objects aren't one a line (a list, or objects over lines), so each is read through `json_lines::lines`.
#[derive(Debug)]
pub struct Json {
    pub format: JsonFormat,
    pub guessed: bool,
    pub whole: bool,
    pub said: Said,
}

#[async_trait::async_trait]
impl FileFormat for Json {
    fn get_ext(&self) -> String { self.format.get_ext() }

    fn get_ext_with_compression(&self, c: &FileCompressionType) -> Result<String> { self.format.get_ext_with_compression(c) }

    fn compression_type(&self) -> Option<FileCompressionType> { self.format.compression_type() }

    /// The columns of the files, as what is looked at of each shows them (`file_shape::look`).
    async fn infer_schema(&self, state: &dyn Session, store: &Arc<dyn ObjectStore>, objects: &[ObjectMeta]) -> Result<SchemaRef> {
        let compression = self.format.compression_type().unwrap_or(FileCompressionType::UNCOMPRESSED);
        let most = self.format.options().schema_infer_max_rec.unwrap_or(DEFAULT_SCHEMA_INFER_MAX_RECORD);
        let mut each = vec![];
        for object in objects {
            let how = format!("{:?} {} {}", self.format.options(), self.whole, objects.len());
            each.push(kept_columns(state, object, how, async move {
                // (as many as were asked for; no place of a compressed file can be read by itself)
                let look = match compression == FileCompressionType::UNCOMPRESSED && self.format.options().schema_infer_max_rec.is_none() {
                    true => look(object.size, objects.len(), !self.whole),
                    false => Look::default(),
                };
                let first = first_objects(store, object, compression, self.whole, most, look.whole);
                let places = async { read_at(store, &object.location, &look.places).await.map_err(|e| DataFusionError::ObjectStore(Box::new(e))) };
                let (first, places) = futures::try_join!(first, places)?;
                let more = lines_of(places, object.size, 0, |b| b == b'\n');
                let more = more.iter().filter_map(|lines| crate::json_guess::guess(lines, usize::MAX));
                Ok::<_, DataFusionError>(crate::file_types::guessed([first].into_iter().chain(more).collect()))
            }));
        }
        Ok(Arc::new(crate::file_types::guessed(futures::future::try_join_all(each).await?)))
    }

    async fn infer_stats(&self, state: &dyn Session, store: &Arc<dyn ObjectStore>, schema: SchemaRef, object: &ObjectMeta) -> Result<Statistics> { self.format.infer_stats(state, store, schema, object).await }

    async fn create_physical_plan(&self, state: &dyn Session, conf: FileScanConfig) -> Result<Arc<dyn ExecutionPlan>> { self.format.create_physical_plan(state, conf).await }

    fn file_source(&self, table: TableSchema) -> Arc<dyn FileSource> {
        Arc::new(JsonText { projection: SplitProjection::unprojected(&table), table, rows: 8192, metrics: ExecutionPlanMetricsSet::new(), guessed: self.guessed, whole: self.whole, said: self.said.clone() })
    }
}

/// DataFusion's `JsonSource`, but a number (or true, or false) in a text column is read as its text.
#[derive(Clone)]
struct JsonText {
    table: TableSchema,
    projection: SplitProjection,
    rows: usize,
    metrics: ExecutionPlanMetricsSet,
    guessed: bool,
    whole: bool,
    said: Said,
}

impl FileSource for JsonText {
    fn create_file_opener(&self, store: Arc<dyn ObjectStore>, conf: &FileScanConfig, _: usize) -> Result<Arc<dyn FileOpener>> {
        let file = self.table.file_schema();
        // (Arrow refuses a key no column has, at any depth, so only when every column is read: a query that names some of them
        // is never refused for a key it doesn't read, and a declared table leaves out what it leaves out on purpose)
        let strict = self.guessed && !file.fields().is_empty() && self.projection.file_indices.len() == file.fields().len();
        let columns = Arc::new(file.project(&self.projection.file_indices)?);
        let files = Files { function: "read_json", columns, said: self.said.clone() };
        let opener = Arc::new(Opener { store, files, rows: self.rows, compression: conf.file_compression_type, strict, whole: self.whole, reads: Beside::of(conf) });
        ProjectionOpener::try_new(self.projection.clone(), opener, file)
    }

    fn table_schema(&self) -> &TableSchema { &self.table }

    /// A file read whole is never cut into ranges of its bytes: a range's first object can't be found from its start.
    fn supports_repartitioning(&self) -> bool { !self.whole }

    fn with_batch_size(&self, rows: usize) -> Arc<dyn FileSource> { Arc::new(JsonText { rows, ..self.clone() }) }

    fn try_pushdown_projection(&self, projection: &ProjectionExprs) -> Result<Option<Arc<dyn FileSource>>> {
        let projection = SplitProjection::new(self.table.file_schema(), &self.projection.source.try_merge(projection)?);
        Ok(Some(Arc::new(JsonText { projection, ..self.clone() })))
    }

    fn projection(&self) -> Option<&ProjectionExprs> { Some(&self.projection.source) }

    fn metrics(&self) -> &ExecutionPlanMetricsSet { &self.metrics }

    fn file_type(&self) -> &str { "json" }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(self.projection.source.iter(), f)
    }
}

/// What the name of a column begins with that says of each row whether its object lacks a key, the rest of the name: a BOOLEAN that COPY
/// INTO asks for beside the key itself (`copy::Reading::query`), so that the rows without it take its column's DEFAULT and a null stays one.
pub(crate) const LACKS: &str = "\u{1}lacks ";

/// `rows`, read from `piece`, with the columns of `columns` that say which of them lack a key (`LACKS`).
fn lacking(rows: Vec<Result<RecordBatch>>, piece: &[u8], columns: &SchemaRef) -> Result<Vec<Result<RecordBatch>>> {
    let rows = rows.into_iter().collect::<Result<Vec<_>>>()?;
    let keys = columns.fields().iter().filter_map(|f| f.name().strip_prefix(LACKS)).collect::<Vec<_>>();
    let lack = crate::json_rows::absent(&rows, piece, &keys);
    let mut from = 0;
    Ok(rows.into_iter().map(|b| {
        let (mut read, mut lack, n) = (b.columns().iter(), lack.iter(), b.num_rows());
        let of = |lack: &Option<BooleanBuffer>| Arc::new(BooleanArray::new(lack.as_ref().map_or_else(|| BooleanBuffer::new_unset(n), |l| l.slice(from, n)), None)) as ArrayRef;
        let all = columns.fields().iter().filter_map(|f| if f.name().starts_with(LACKS) { lack.next().map(&of) } else { read.next().cloned() }).collect();
        from += n;
        Ok(RecordBatch::try_new(columns.clone(), all)?)
    }).collect())
}

struct Opener {
    store: Arc<dyn ObjectStore>,
    files: Files,
    rows: usize,
    compression: FileCompressionType,
    strict: bool,
    whole: bool,
    reads: Beside,
}

impl FileOpener for Opener {
    /// A file, or the lines that start in a range of its bytes (never a range of a file read whole).
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        if self.whole && file.range.is_some() {
            return Err(DataFusionError::Internal("a JSON file read whole is never read by a range of its bytes".to_string()));
        }
        let (store, files, compression, whole) = (self.store.clone(), self.files.clone(), self.compression, self.whole);
        let (strict, rows, reads) = (self.strict, self.rows, self.reads);
        Ok(Box::pin(async move {
            let (at, size, name) = (file.object_meta.location.clone(), file.object_meta.size, name_of(&file));
            let bytes = match file.range {
                Some(r) => AlignedBoundaryStream::new(store, at, r.start as u64, r.end as u64, size, b'\n').await?.boxed(),
                None => crate::buckets::streamed(store.get(&at).await?),
            };
            let bytes = unpacked(compression, bytes.map_err(DataFusionError::from).boxed(), &name)?;
            let asked = files.columns.clone();
            let lacks = asked.fields().iter().any(|f| f.name().starts_with(LACKS));
            let columns = match lacks {
                true => Arc::new(Schema::new(asked.fields().iter().filter(|f| !f.name().starts_with(LACKS)).cloned().collect::<Vec<_>>())),
                false => asked.clone(),
            };
            let decoder = move || ReaderBuilder::new(columns.clone()).with_coerce_primitive(true).with_strict_mode(strict).with_batch_size(rows).build_decoder();
            let rows = match whole || lacks || compression != FileCompressionType::UNCOMPRESSED {
                // (one object a line is what the file's first ones show: a later one may lie anyhow)
                true => read_beside(whole_rows(bytes, Ends::Object(Rows::new()), reads.piece), reads.at_once, move |_, piece| {
                    let (decoder, asked) = (decoder.clone(), asked.clone());
                    async move {
                        let read = |piece: Bytes| decoder().map_or_else(|e| vec![Err(e.into())], |decoder| decoded(piece, decoder));
                        match lacks {
                            true => lacking(read(piece.clone()), &piece, &asked).unwrap_or_else(|e| vec![Err(e)]),
                            false => read(piece),
                        }
                    }
                }),
                false => deserialize_stream(bytes.fuse(), DecoderDeserializer::new(JsonDecoder::new(decoder()?))).map_err(DataFusionError::from).boxed(),
            };
            Ok(rows.map_err(move |e| files.refused(e, &name, false)).boxed())
        }))
    }
}

/// How a file is read whose text can only be gone through from its start: a list, a compressed file, or a CSV file whose values hold
/// line ends.
#[derive(Clone, Copy)]
struct Beside {
    /// The bytes read together, at least.
    piece: usize,
    /// How many pieces are read at once.
    at_once: usize,
}

impl Beside {
    /// The files a scan has open at the same time share the cores: a piece's rows are held until those before it are taken. A query of
    /// so many rows and no more is better off with the first ones alone.
    fn of(scan: &FileScanConfig) -> Beside {
        let cores = crate::env::cores();
        match scan.limit {
            Some(_) => Beside { piece: 1 << 16, at_once: 1 },
            None => Beside { piece: 1 << 20, at_once: (2 * cores / scan.file_groups.len().max(1)).clamp(cores.min(2), cores) },
        }
    }
}

/// The rows `read` finds in `pieces`, each some whole rows of a file, in their order. Whoever goes through the file's text is one core,
/// so the pieces are read on the others. The rows before a refused one are given, then the refusal.
fn read_beside<F>(pieces: Pieces, at_once: usize, read: impl Fn(usize, Bytes) -> F + Send + 'static) -> BoxStream<'static, Result<RecordBatch>>
where
    F: Future<Output = Vec<Result<RecordBatch>>> + Send + 'static,
{
    let read = pieces.enumerate().map(move |(at, piece)| {
        let rows = piece.map(|piece| match crate::machine::process().one_loop() {
            true => read(at, piece).map(Ok).boxed(), // (a page: no other core, and no task can start)
            false => SpawnedTask::spawn(read(at, piece)).join_unwind().boxed(),
        });
        async move {
            let rows = match rows {
                Ok(rows) => rows.await.unwrap_or_else(|e| vec![Err(DataFusionError::External(Box::new(e)))]),
                Err(e) => vec![Err(e)],
            };
            futures::stream::iter(rows)
        }
    });
    read.buffered(at_once).flatten().boxed()
}

/// The rows of `piece`, some whole objects, up to one that is refused.
fn decoded(mut piece: Bytes, mut decoder: Decoder) -> Vec<Result<RecordBatch>> {
    let mut rows = vec![];
    loop {
        let next = decoder.decode(&piece).and_then(|used| {
            bytes::Buf::advance(&mut piece, used);
            decoder.flush()
        });
        match next {
            Ok(Some(batch)) => rows.push(Ok(batch)),
            Ok(None) => return rows,
            Err(e) => {
                rows.push(Err(e.into()));
                return rows;
            }
        }
    }
}

/// DataFusion's CSV format, its files read by `CsvText`: the same reads, with each range of a file read through `Checked`.
#[derive(Debug)]
pub struct Csv {
    pub format: CsvFormat,
    pub said: Said,
}

/// The CSV format a file format is, DataFusion's or `Csv` around it.
pub fn csv_format(format: &dyn FileFormat) -> Option<&CsvFormat> {
    format.downcast_ref::<CsvFormat>().or_else(|| format.downcast_ref::<Csv>().map(|c| &c.format))
}

#[async_trait::async_trait]
impl FileFormat for Csv {
    fn get_ext(&self) -> String { self.format.get_ext() }

    fn get_ext_with_compression(&self, c: &FileCompressionType) -> Result<String> { self.format.get_ext_with_compression(c) }

    fn compression_type(&self) -> Option<FileCompressionType> { self.format.compression_type() }

    async fn infer_schema(&self, state: &dyn Session, store: &Arc<dyn ObjectStore>, objects: &[ObjectMeta]) -> Result<SchemaRef> { self.format.infer_schema(state, store, objects).await }

    async fn infer_stats(&self, state: &dyn Session, store: &Arc<dyn ObjectStore>, schema: SchemaRef, object: &ObjectMeta) -> Result<Statistics> { self.format.infer_stats(state, store, schema, object).await }

    /// CSV's plan is DataFusion's, over `CsvText`'s own source: its opener is DataFusion's, given the checked store.
    async fn create_physical_plan(&self, state: &dyn Session, conf: FileScanConfig) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(text) = conf.file_source.downcast_ref::<CsvText>().cloned() else {
            return Err(DataFusionError::Internal("a CSV file is scanned by CsvText".to_string()));
        };
        let plan = self.format.create_physical_plan(state, FileScanConfigBuilder::from(conf).with_source(text.inner.clone()).build()).await?;
        let Some(scan) = plan.downcast_ref::<DataSourceExec>() else {
            return Err(DataFusionError::Internal("a CSV scan is a DataSourceExec".to_string()));
        };
        let Some(files) = scan.data_source().downcast_ref::<FileScanConfig>() else {
            return Err(DataFusionError::Internal("a CSV scan's files are a FileScanConfig".to_string()));
        };
        let source = text.wrap(files.file_source.clone());
        Ok(DataSourceExec::from_data_source(FileScanConfigBuilder::from(files.clone()).with_source(source).build()))
    }

    async fn create_writer_physical_plan(&self, input: Arc<dyn ExecutionPlan>, state: &dyn Session, conf: FileSinkConfig, order: Option<LexRequirement>) -> Result<Arc<dyn ExecutionPlan>> {
        self.format.create_writer_physical_plan(input, state, conf, order).await
    }

    fn file_source(&self, table: TableSchema) -> Arc<dyn FileSource> { Arc::new(CsvText { inner: self.format.file_source(table), options: self.format.options().clone(), said: self.said.clone() }) }
}

/// A CSV file's `FileSource`: DataFusion's (`inner`, a `CsvSource`) for each method it has, but a range of a file is read through
/// `Checked`, and a file that has no ranges in pieces (`CsvRanges::pieces`).
#[derive(Clone)]
struct CsvText {
    inner: Arc<dyn FileSource>,
    options: CsvOptions,
    said: Said,
}

impl CsvText {
    fn wrap(&self, inner: Arc<dyn FileSource>) -> Arc<dyn FileSource> { Arc::new(CsvText { inner, options: self.options.clone(), said: self.said.clone() }) }
}

impl FileSource for CsvText {
    fn create_file_opener(&self, store: Arc<dyn ObjectStore>, conf: &FileScanConfig, partition: usize) -> Result<Arc<dyn FileOpener>> {
        let whole = self.inner.create_file_opener(store.clone(), conf, partition)?;
        let compression = conf.file_compression_type;
        // (a query of so many rows and no more is better off with the first ones alone)
        let pieces = conf.limit.is_none() && (compression.is_compressed() || !self.inner.supports_repartitioning());
        let reads = Beside::of(conf);
        // (of the settings the opener reads the compression alone, and neither a range nor a piece has one: the scan's list of files isn't
        // copied for it)
        let conf = FileScanConfigBuilder::new(conf.object_store_url.clone(), conf.file_source.clone()).build();
        let files = Files { function: "read_csv", columns: self.inner.table_schema().file_schema().clone(), said: self.said.clone() };
        Ok(Arc::new(CsvRanges { source: self.clone(), store, conf: Arc::new(conf), partition, whole, pieces: pieces.then_some(compression), reads, files }))
    }

    fn table_schema(&self) -> &TableSchema { self.inner.table_schema() }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> { self.wrap(self.inner.with_batch_size(batch_size)) }

    fn projection(&self) -> Option<&ProjectionExprs> { self.inner.projection() }

    fn metrics(&self) -> &ExecutionPlanMetricsSet { self.inner.metrics() }

    fn file_type(&self) -> &str { self.inner.file_type() }

    fn fmt_extra(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result { self.inner.fmt_extra(t, f) }

    fn supports_repartitioning(&self) -> bool { self.inner.supports_repartitioning() }

    fn try_pushdown_projection(&self, projection: &ProjectionExprs) -> Result<Option<Arc<dyn FileSource>>> { Ok(self.inner.try_pushdown_projection(projection)?.map(|inner| self.wrap(inner))) }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> { self.inner.apply_expressions(f) }
}

/// A file's own name, which a refusal says.
fn name_of(file: &PartitionedFile) -> String { file.object_meta.location.filename().unwrap_or_default().to_string() }

/// Whether a file is read by a range of its bytes that ends before the file does.
fn cut(file: &PartitionedFile) -> bool { file.range.as_ref().is_some_and(|r| (r.end as u64) < file.object_meta.size) }

/// Opens a CSV scan's files as DataFusion does (`whole`), one that is `cut` through a store of its own, `Checked`, and one that can't
/// be cut before its text is gone through in `pieces`, with the compression its bytes have.
struct CsvRanges {
    source: CsvText,
    store: Arc<dyn ObjectStore>,
    conf: Arc<FileScanConfig>,
    partition: usize,
    whole: Arc<dyn FileOpener>,
    pieces: Option<FileCompressionType>,
    reads: Beside,
    files: Files,
}

impl CsvRanges {
    /// The rows of a file whose records' ends are known only by going through its text from its start. One core does, and the others read
    /// what lies between them, each piece as a file of its own, of which the first alone has the header.
    fn pieces(&self, file: PartitionedFile, compression: FileCompressionType) -> Result<FileOpenFuture> {
        let Some(first) = self.source.inner.downcast_ref::<CsvSource>() else {
            return Err(DataFusionError::Internal("a CSV file is read by a CsvSource".to_string()));
        };
        let header = first.has_header();
        let later = first.clone().with_csv_options(CsvOptions { has_header: Some(false), ..self.source.options.clone() });
        let sources: [Arc<dyn FileSource>; 2] = [self.source.inner.clone(), Arc::new(later)];
        let ends = Records::new(&syntax_of(&self.source.options), true).cuts();
        let (store, conf, partition, reads, files, name) = (self.store.clone(), self.conf.clone(), self.partition, self.reads, self.files.clone(), name_of(&file));
        Ok(Box::pin(async move {
            let bytes = crate::buckets::streamed(store.get(&file.object_meta.location).await?);
            let bytes = unpacked(compression, bytes.map_err(DataFusionError::from).boxed(), &name)?;
            let rows = read_beside(whole_rows(bytes, ends, reads.piece), reads.at_once, move |at, piece| {
                let (source, conf, mut file, store) = (sources[at.min(1)].clone(), conf.clone(), file.clone(), InMemory::new());
                (file.object_meta.size, file.range) = (piece.len() as u64, None);
                let read = async move {
                    store.put(&file.object_meta.location, piece.into()).await?;
                    source.create_file_opener(Arc::new(store), &conf, partition)?.open(file)?.await?.try_collect::<Vec<_>>().await
                };
                // (all of a piece's rows or its refusal: that counts its lines from the piece's start)
                read.map(|rows| rows.map_or_else(|e: DataFusionError| vec![Err(e)], |rows| rows.into_iter().map(Ok).collect()))
            });
            // (Arrow counts the lines of a piece from its start: those before it are added)
            let mut lines = 0;
            Ok(rows
                .map(move |rows| match rows {
                    Ok(rows) => {
                        lines += rows.num_rows() + usize::from(header && lines == 0);
                        Ok(rows)
                    }
                    Err(e) => Err(files.refused(further(e, lines), &name, false)),
                })
                .boxed())
        }))
    }
}

impl FileOpener for CsvRanges {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        let (files, name, inside) = (self.files.clone(), name_of(&file), file.range.as_ref().is_some_and(|r| r.start > 0));
        let open = match file.range.as_ref().filter(|r| cut(&file) && r.start < r.end) {
            Some(r) => {
                let range = Arc::new(Mutex::new(Cut::new(&syntax_of(&self.source.options), r.start as u64, r.end as u64)));
                self.source.inner.create_file_opener(Arc::new(Checked { inner: self.store.clone(), range }), &self.conf, self.partition)?.open(file)?
            }
            None => match self.pieces {
                Some(compression) => return self.pieces(file, compression),
                None => self.whole.open(file)?,
            },
        };
        Ok(open.map_ok(move |rows| rows.map_err(move |e| files.refused(e, &name, inside)).boxed()).boxed())
    }
}

/// The store one range of a CSV file is read through: its bytes come as they are, one read after another (the range, then the rest of
/// its last line), and the read is refused where the range ends inside a quoted value (`Cut`): half of a row is no row.
#[derive(Debug)]
struct Checked {
    inner: Arc<dyn ObjectStore>,
    range: Arc<Mutex<Cut>>,
}

impl std::fmt::Display for Checked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}", self.inner) }
}

#[async_trait::async_trait]
impl ObjectStore for Checked {
    async fn put_opts(&self, at: &Path, payload: PutPayload, options: PutOptions) -> datafusion::object_store::Result<PutResult> { self.inner.put_opts(at, payload, options).await }

    async fn put_multipart_opts(&self, at: &Path, options: PutMultipartOptions) -> datafusion::object_store::Result<Box<dyn MultipartUpload>> { self.inner.put_multipart_opts(at, options).await }

    async fn get_opts(&self, at: &Path, options: GetOptions) -> datafusion::object_store::Result<GetResult> {
        let got = self.inner.get_opts(at, options).await?;
        let (meta, bytes, attributes) = (got.meta.clone(), got.range.clone(), got.attributes.clone());
        let (range, name) = (self.range.clone(), at.filename().unwrap_or_default().to_string());
        let read = crate::buckets::streamed(got).and_then(move |chunk| {
            let passes = range.lock().unwrap_or_else(PoisonError::into_inner).passes(&chunk);
            let words = || format!("a quoted value of {name} holds line ends: {LINES_IN_VALUES}");
            futures::future::ready(if passes { Ok(chunk) } else { Err(datafusion::object_store::Error::Generic { store: "csv", source: Box::new(Coded("22P04", words())) }) })
        });
        Ok(GetResult { payload: GetResultPayload::Stream(read.boxed()), meta, range: bytes, attributes })
    }

    async fn get_ranges(&self, at: &Path, ranges: &[Range<u64>]) -> datafusion::object_store::Result<Vec<bytes::Bytes>> { self.inner.get_ranges(at, ranges).await }

    fn delete_stream(&self, locations: BoxStream<'static, datafusion::object_store::Result<Path>>) -> BoxStream<'static, datafusion::object_store::Result<Path>> { self.inner.delete_stream(locations) }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, datafusion::object_store::Result<ObjectMeta>> { self.inner.list(prefix) }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> datafusion::object_store::Result<ListResult> { self.inner.list_with_delimiter(prefix).await }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> datafusion::object_store::Result<()> { self.inner.copy_opts(from, to, options).await }
}

/// A file's columns from its first `most` objects, or from `all` of them where nothing past those is wrong. `whole`: they aren't one a
/// line (`json_lines::lines`).
async fn first_objects(store: &Arc<dyn ObjectStore>, object: &ObjectMeta, compression: FileCompressionType, whole: bool, most: usize, all: bool) -> Result<Schema> {
    let bytes = crate::buckets::streamed(store.get(&object.location).await?);
    let bytes = unpacked(compression, bytes.map_err(DataFusionError::from).boxed(), object.location.filename().unwrap_or_default())?;
    let mut pieces = if whole { lines(bytes) } else { bytes };
    let (mut head, mut objects, mut blank) = (vec![], 0, true);
    while all || objects < most {
        let Some(piece) = pieces.next().await.transpose()? else { break };
        for b in &piece {
            if *b == b'\n' {
                objects += usize::from(!std::mem::replace(&mut blank, true)); // (a line with nothing on it holds no object)
            } else {
                blank &= b.is_ascii_whitespace();
            }
        }
        head.extend_from_slice(&piece);
    }
    match all.then(|| crate::json_guess::guess(&head, usize::MAX)).flatten().or_else(|| crate::json_guess::guess(&head, most)) {
        Some(guess) => Ok(guess),
        None => Ok(infer_json_schema(head.as_slice(), Some(most))?.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A number's text, exact at any length and with any exponent, rounded half away from zero; what is no number and what doesn't fit is refused.
    #[test]
    fn a_files_number_is_read_whole() {
        let read = |text: &str, p: u8, s: i8| units::<Decimal128Type>(text, p, s).map_err(|e| e.to_string());
        for (text, p, s, want) in [
            ("1.5000000000000000000000000000000000000000e0", 10, 2, 150),
            ("1.23456789012345678901234567890123456789012e2", 10, 2, 12346),
            ("0.000000000000000000000000000000000000000000000000015e50", 10, 2, 150),
            ("150000000000000000000000000000000000000000000000000e-50", 10, 2, 150),
            ("0e0", 10, 2, 0),
            ("0e999999999999999999999", 10, 2, 0),
            ("1e-999999999999999999999", 10, 2, 0),
            (" 2.5", 10, 2, 250),
            ("+1", 10, 2, 100),
            ("-1.005", 10, 2, -101),
            ("1.0049999999999999999999999999999999999999999", 10, 2, 100),
            (".5", 10, 0, 1),
            ("5.", 10, 0, 5),
            ("0.5e0", 10, 0, 1),
            ("0.05", 10, 0, 0),
            ("0.05e1", 10, 0, 1),
            ("1E+3", 10, 2, 100_000),
            ("1234", 10, -2, 12),
            ("1250", 10, -2, 13),
            ("99999999999999999999999999999999999999", 38, 0, 10i128.pow(38) - 1),
        ] {
            assert_eq!(read(text, p, s), Ok(want), "{text} as DECIMAL({p}, {s})");
        }
        for text in ["", " ", ".", "-", "+-1", "abc", "1,5", "1.2.3", "1e", "1e+", "e5", "0x10", "1_000", "NaN", "Infinity", "1 2"] {
            assert!(read(text, 10, 2).unwrap_err().contains(&format!("can't parse the string value {text} to decimal")), "{text}");
        }
        for (text, p, s) in [("123456789.5", 10, 2), ("999.5", 3, 0), ("1e400", 38, 0), ("100000000000000000000000000000000000000", 38, 0)] {
            assert!(read(text, p, s).unwrap_err().contains(&format!("parse decimal overflow ({text})")), "{text}");
        }
    }

    #[test]
    fn a_files_whole_number_is_rounded_into_an_integer() {
        let text = StringArray::from(vec![Some("5.0"), Some("1.9"), Some("-2.5"), Some("1.4999999999999999999999999999999999999999999"), None, Some("9007199254740993"), Some("1e3")]);
        let got = numbers(&text, &DataType::Int64).unwrap();
        assert_eq!(got.as_primitive::<datafusion::arrow::datatypes::Int64Type>().iter().collect::<Vec<_>>(), [Some(5), Some(2), Some(-3), Some(1), None, Some(9007199254740993), Some(1000)]);
        assert!(numbers(&StringArray::from(vec!["300"]), &DataType::Int8).is_err());
    }
}
