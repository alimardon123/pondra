//! Numbers of CSV and JSON files, read from their own text (`Number`): exact, however many digits one has and wherever its exponent
//! puts them, and rounded at the column's scale as a cast rounds. Arrow's readers parse a decimal in an integer that wraps past 38
//! digits when the number has an exponent, and cut what is past the scale.
//!
//! `ext_names::read_files` reads such a column as text and takes `Number` of it. DataFusion's CSV scan gives a cell's text as it is; its
//! JSON scan refuses a number where text is asked for, so a JSON file is read by `Json`: the same scan, with Arrow's reader told to give it.
use bytes::Bytes;
use datafusion::arrow::array::{Array, ArrayRef, ArrowNativeTypeOp, AsArray, PrimitiveBuilder, StringArray};
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, DecimalType, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::reader::infer_json_schema;
use datafusion::arrow::json::ReaderBuilder;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::Statistics;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::DEFAULT_SCHEMA_INFER_MAX_RECORD;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::json::{JsonDecoder, JsonFormat};
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileOpenFuture, FileOpener, FileScanConfig, FileScanConfigBuilder, FileSinkConfig, FileSource};
use datafusion::datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion::object_store::path::Path;
use datafusion::object_store::{CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::LexRequirement;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{DisplayFormatType, ExecutionPlan, PhysicalExpr};
use datafusion_datasource::boundary_stream::AlignedBoundaryStream;
use datafusion_datasource::decoder::{deserialize_stream, DecoderDeserializer};
use crate::codes::Coded;
use crate::file_shape::{kept_columns, lines_of, look, read_at, syntax_of, Cut, Look, Syntax};
use crate::json_lines::lines;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryFutureExt, TryStreamExt};
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

/// `pondra_number(text)`: a file's number as a decimal or an integer.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Number {
    signature: Signature,
    to: DataType,
}

impl Number {
    pub fn of(to: &DataType) -> Number { Number { signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable), to: to.clone() } }
}

impl ScalarUDFImpl for Number {
    fn name(&self) -> &str { "pondra_number" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(self.to.clone()) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let text = args.args[0].to_array(args.number_rows)?;
        Ok(ColumnarValue::Array(numbers(text.as_string(), &self.to)?))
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
/// refused in Arrow's reader's words, which `casts::parse_refusal` knows.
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
        Arc::new(JsonText { projection: SplitProjection::unprojected(&table), table, rows: 8192, metrics: ExecutionPlanMetricsSet::new(), guessed: self.guessed, whole: self.whole })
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
}

impl FileSource for JsonText {
    fn create_file_opener(&self, store: Arc<dyn ObjectStore>, conf: &FileScanConfig, _: usize) -> Result<Arc<dyn FileOpener>> {
        let file = self.table.file_schema();
        // (Arrow refuses a key no column has, at any depth, so only when every column is read: a query that names some of them
        // is never refused for a key it doesn't read, and a declared table leaves out what it leaves out on purpose)
        let strict = self.guessed && !file.fields().is_empty() && self.projection.file_indices.len() == file.fields().len();
        let columns = Arc::new(file.project(&self.projection.file_indices)?);
        let opener = Arc::new(Opener { store, columns, rows: self.rows, compression: conf.file_compression_type, strict, whole: self.whole });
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

struct Opener {
    store: Arc<dyn ObjectStore>,
    columns: SchemaRef,
    rows: usize,
    compression: FileCompressionType,
    strict: bool,
    whole: bool,
}

impl FileOpener for Opener {
    /// A file, or the lines that start in a range of its bytes (never a range of a file read whole).
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        if self.whole && file.range.is_some() {
            return Err(DataFusionError::Internal("a JSON file read whole is never read by a range of its bytes".to_string()));
        }
        let (store, compression, whole) = (self.store.clone(), self.compression, self.whole);
        let reader = ReaderBuilder::new(self.columns.clone()).with_coerce_primitive(true).with_strict_mode(self.strict).with_batch_size(self.rows);
        Ok(Box::pin(async move {
            let (at, size) = (file.object_meta.location, file.object_meta.size);
            let bytes = match file.range {
                Some(r) => AlignedBoundaryStream::new(store, at, r.start as u64, r.end as u64, size, b'\n').await?.boxed(),
                None => crate::buckets::streamed(store.get(&at).await?),
            };
            let bytes = compression.convert_stream(bytes.map_err(DataFusionError::from).boxed())?;
            let bytes = (if whole { lines(bytes) } else { bytes }).fuse();
            Ok(deserialize_stream(bytes, DecoderDeserializer::new(JsonDecoder::new(reader.build_decoder()?))).map_err(late_key).boxed())
        }))
    }
}

/// DataFusion's CSV format, its files read by `CsvText`: the same reads, with each range of a file read through `Checked`.
#[derive(Debug)]
pub struct Csv {
    pub format: CsvFormat,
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
        let Some((inner, syntax)) = conf.file_source.downcast_ref::<CsvText>().map(|t| (t.inner.clone(), t.syntax.clone())) else {
            return Err(DataFusionError::Internal("a CSV file is scanned by CsvText".to_string()));
        };
        let plan = self.format.create_physical_plan(state, FileScanConfigBuilder::from(conf).with_source(inner).build()).await?;
        let Some(scan) = plan.downcast_ref::<DataSourceExec>() else {
            return Err(DataFusionError::Internal("a CSV scan is a DataSourceExec".to_string()));
        };
        let Some(files) = scan.data_source().downcast_ref::<FileScanConfig>() else {
            return Err(DataFusionError::Internal("a CSV scan's files are a FileScanConfig".to_string()));
        };
        let source: Arc<dyn FileSource> = Arc::new(CsvText { inner: files.file_source.clone(), syntax });
        Ok(DataSourceExec::from_data_source(FileScanConfigBuilder::from(files.clone()).with_source(source).build()))
    }

    async fn create_writer_physical_plan(&self, input: Arc<dyn ExecutionPlan>, state: &dyn Session, conf: FileSinkConfig, order: Option<LexRequirement>) -> Result<Arc<dyn ExecutionPlan>> {
        self.format.create_writer_physical_plan(input, state, conf, order).await
    }

    fn file_source(&self, table: TableSchema) -> Arc<dyn FileSource> { Arc::new(CsvText { inner: self.format.file_source(table), syntax: syntax_of(&self.format) }) }
}

/// A CSV file's `FileSource`: DataFusion's (`inner`, a `CsvSource`) for each method it has, but a range of a file is read through `Checked`.
#[derive(Clone)]
struct CsvText {
    inner: Arc<dyn FileSource>,
    syntax: Syntax,
}

impl CsvText {
    fn wrap(&self, inner: Arc<dyn FileSource>) -> Arc<dyn FileSource> { Arc::new(CsvText { inner, syntax: self.syntax.clone() }) }
}

impl FileSource for CsvText {
    fn create_file_opener(&self, store: Arc<dyn ObjectStore>, conf: &FileScanConfig, partition: usize) -> Result<Arc<dyn FileOpener>> {
        let whole = self.inner.create_file_opener(store.clone(), conf, partition)?;
        // (of the settings the opener reads the compression alone: the scan's list of files isn't copied for it)
        let conf = FileScanConfigBuilder::new(conf.object_store_url.clone(), conf.file_source.clone()).with_file_compression_type(conf.file_compression_type).build();
        Ok(Arc::new(CsvRanges { source: self.clone(), store, conf, partition, whole }))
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

/// Whether a file is read by a range of its bytes that ends before the file does.
fn cut(file: &PartitionedFile) -> bool { file.range.as_ref().is_some_and(|r| (r.end as u64) < file.object_meta.size) }

/// What a reader is told of a file whose quoted values hold line ends.
const LINES_IN_VALUES: &str = "read it with newlines_in_values => true";

/// `open`'s rows of a range of `file`, a row that doesn't parse told with what may be behind it: a range begins at a line's end, and one
/// inside a quoted value begins with half of a row. (The range before it, which ends there, is refused; the two are read at once.)
fn begun(open: FileOpenFuture, file: &str) -> FileOpenFuture {
    let hint = format!("(if a quoted value of {file} holds line ends, {LINES_IN_VALUES})");
    let told = move |e| match e {
        DataFusionError::ArrowError(e, trace) => match *e {
            ArrowError::CsvError(words) => DataFusionError::ArrowError(Box::new(ArrowError::CsvError(format!("{words} {hint}"))), trace),
            e => DataFusionError::ArrowError(Box::new(e), trace),
        },
        e => e,
    };
    open.map_ok(|rows| rows.map_err(told).boxed()).boxed()
}

/// Opens a CSV scan's files as DataFusion does (`whole`), and one that is `cut` through a store of its own, `Checked`.
struct CsvRanges {
    source: CsvText,
    store: Arc<dyn ObjectStore>,
    conf: FileScanConfig,
    partition: usize,
    whole: Arc<dyn FileOpener>,
}

impl FileOpener for CsvRanges {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        let name = file.range.as_ref().filter(|r| r.start > 0).map(|_| file.object_meta.location.filename().unwrap_or_default().to_string());
        let open = match file.range.as_ref().filter(|r| cut(&file) && r.start < r.end) {
            Some(r) => {
                let range = Arc::new(Mutex::new(Cut::new(&self.source.syntax, r.start as u64, r.end as u64)));
                self.source.inner.create_file_opener(Arc::new(Checked { inner: self.store.clone(), range }), &self.conf, self.partition)?.open(file)?
            }
            None => self.whole.open(file)?,
        };
        Ok(match name {
            Some(name) => begun(open, &name),
            None => open,
        })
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
    let bytes = compression.convert_stream(bytes.map_err(DataFusionError::from).boxed())?;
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

/// A key no column has, which the strict reader refuses (`column 'k' missing from schema`, with `whilst decoding field 'o': `
/// before it for each object it is in): named, with the way out, as a query reads it. The sample is the first rows, so a key
/// that comes later is the file's, not a fault of the query. Any other error as it is.
fn late_key(e: ArrowError) -> DataFusionError {
    let ArrowError::JsonError(text) = &e else { return e.into() };
    let (mut rest, mut objects) = (text.as_str(), vec![]);
    while let Some(after) = rest.strip_prefix("whilst decoding field '") {
        let Some((field, tail)) = after.split_once("': ") else { return e.into() };
        objects.push(field);
        rest = tail;
    }
    let Some(key) = rest.strip_prefix("column '").and_then(|r| r.strip_suffix("' missing from schema")) else { return e.into() };
    let words = match objects.first() {
        None => format!("{key}: a key the first rows don't have: name it, read_json(…, types => {{'{key}': 'VARCHAR'}}), or every column you want, columns => {{…}}, or leave such keys out, union_by_name => true"),
        Some(top) => format!("{}.{key}: a key the first rows don't have: name {top}'s type, read_json(…, types => {{'{top}': 'STRUCT(…)'}}) (STRUCT(…)[] for a list of them), or every column you want, columns => {{…}}, or leave such keys out, union_by_name => true", objects.join(".")),
    };
    DataFusionError::External(Box::new(crate::codes::Violation(words, "22P02")))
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

    /// The rows Arrow's reader reads of `text` with `schema`, strict or not: the error it gives as it gives it.
    fn decode(schema: SchemaRef, strict: bool, text: &str) -> Result<usize, ArrowError> {
        let reader = ReaderBuilder::new(schema).with_strict_mode(strict).build(text.as_bytes())?;
        Ok(reader.collect::<Result<Vec<_>, ArrowError>>()?.iter().map(|b| b.num_rows()).sum())
    }

    #[test]
    fn a_key_no_column_has_is_refused_by_name_when_every_column_is_read() {
        use datafusion::arrow::datatypes::{Field, Schema};
        let id = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let late = "{\"id\": 1, \"late\": 2}\n{\"id\": 2}\n";
        // (the whole file's columns, `id` alone: the strict reader refuses `late`; with `strict` off it is left out, as a partial read has it)
        assert_eq!(decode(id.clone(), false, late).ok(), Some(2));
        let Err(e) = decode(id.clone(), true, late) else { panic!("a key no column has is read") };
        assert_eq!(e.to_string(), "Json error: column 'late' missing from schema");
        let DataFusionError::External(v) = late_key(e) else { panic!("refused as a value, not as a read") };
        let v = v.downcast_ref::<crate::codes::Violation>().expect("a violation");
        assert_eq!((v.0.as_str(), v.1), ("late: a key the first rows don't have: name it, read_json(…, types => {'late': 'VARCHAR'}), or every column you want, columns => {…}, or leave such keys out, union_by_name => true", "22P02"));
        // (a key the schema has is read, so a whole file's keys that all have a column are fine)
        assert_eq!(decode(Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("late", DataType::Int64, true)])), true, late).ok(), Some(2));
    }

    #[test]
    fn a_nested_key_no_column_has_is_named_by_its_object() {
        use datafusion::arrow::datatypes::{Field, Schema};
        let o = |fields: Vec<Field>| Field::new_struct("o", fields, true);
        let whole = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), o(vec![Field::new("a", DataType::Int64, true)])]));
        let text = "{\"id\": 1, \"o\": {\"a\": 1, \"b\": 2}}\n";
        let Err(e) = decode(whole.clone(), true, text) else { panic!("a nested key no column has is read") };
        assert_eq!(e.to_string(), "Json error: whilst decoding field 'o': column 'b' missing from schema");
        let DataFusionError::External(v) = late_key(e) else { panic!("refused as a value, not as a read") };
        let v = v.downcast_ref::<crate::codes::Violation>().expect("a violation");
        assert_eq!(v.1, "22P02");
        assert!(v.0.starts_with("o.b: a key the first rows don't have: name o's type, read_json(…, types => {'o': 'STRUCT(…)'}) (STRUCT(…)[] for a list of them), or every column you want"), "{}", v.0);
        // (every key of the object has a field: read)
        let all = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), o(vec![Field::new("a", DataType::Int64, true), Field::new("b", DataType::Int64, true)])]));
        assert_eq!(decode(all, true, text).ok(), Some(1));
    }

    #[test]
    fn any_other_reader_error_is_as_it_was() {
        let e = late_key(ArrowError::JsonError("expected string got 1".to_string()));
        assert!(!matches!(e, DataFusionError::External(_)), "{e}");
        assert!(!matches!(late_key(ArrowError::ParseError("x".to_string())), DataFusionError::External(_)));
    }

    #[test]
    fn a_files_whole_number_is_rounded_into_an_integer() {
        let text = StringArray::from(vec![Some("5.0"), Some("1.9"), Some("-2.5"), Some("1.4999999999999999999999999999999999999999999"), None, Some("9007199254740993"), Some("1e3")]);
        let got = numbers(&text, &DataType::Int64).unwrap();
        assert_eq!(got.as_primitive::<datafusion::arrow::datatypes::Int64Type>().iter().collect::<Vec<_>>(), [Some(5), Some(2), Some(-3), Some(1), None, Some(9007199254740993), Some(1000)]);
        assert!(numbers(&StringArray::from(vec!["300"]), &DataType::Int8).is_err());
    }
}
