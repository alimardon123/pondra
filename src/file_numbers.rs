//! Numbers of CSV and JSON files, read from their own text (`Number`): exact, however many digits one has and wherever its exponent
//! puts them, and rounded at the column's scale as a cast rounds. Arrow's readers parse a decimal in an integer that wraps past 38
//! digits when the number has an exponent, and cut what is past the scale.
//!
//! `ext_names::read_files` reads such a column as text and takes `Number` of it. DataFusion's CSV scan gives a cell's text as it is; its
//! JSON scan refuses a number where text is asked for, so a JSON file is read by `Json`: the same scan, with Arrow's reader told to give it.
use bytes::Bytes;
use datafusion::arrow::array::{Array, ArrayRef, ArrowNativeTypeOp, AsArray, PrimitiveBuilder, StringArray};
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, DecimalType, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::ReaderBuilder;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::Statistics;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::json::{JsonDecoder, JsonFormat};
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileOpenFuture, FileOpener, FileScanConfig, FileSource};
use datafusion::datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion::object_store::path::Path;
use datafusion::object_store::{GetResultPayload, ObjectMeta, ObjectStore, ObjectStoreExt};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use datafusion_datasource::boundary_stream::AlignedBoundaryStream;
use datafusion_datasource::decoder::{deserialize_stream, DecoderDeserializer};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use std::sync::Arc;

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
fn units<T: DecimalType>(text: &str, precision: u8, scale: i8) -> Result<T::Native, ArrowError> {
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

/// DataFusion's JSON format (a row a line), its files read by `JsonText`.
#[derive(Debug)]
pub struct Json(pub JsonFormat);

#[async_trait::async_trait]
impl FileFormat for Json {
    fn get_ext(&self) -> String { self.0.get_ext() }

    fn get_ext_with_compression(&self, c: &FileCompressionType) -> Result<String> { self.0.get_ext_with_compression(c) }

    fn compression_type(&self) -> Option<FileCompressionType> { self.0.compression_type() }

    async fn infer_schema(&self, state: &dyn Session, store: &Arc<dyn ObjectStore>, objects: &[ObjectMeta]) -> Result<SchemaRef> { self.0.infer_schema(state, store, objects).await }

    async fn infer_stats(&self, state: &dyn Session, store: &Arc<dyn ObjectStore>, schema: SchemaRef, object: &ObjectMeta) -> Result<Statistics> { self.0.infer_stats(state, store, schema, object).await }

    async fn create_physical_plan(&self, state: &dyn Session, conf: FileScanConfig) -> Result<Arc<dyn ExecutionPlan>> { self.0.create_physical_plan(state, conf).await }

    fn file_source(&self, table: TableSchema) -> Arc<dyn FileSource> {
        Arc::new(JsonText { projection: SplitProjection::unprojected(&table), table, rows: 8192, metrics: ExecutionPlanMetricsSet::new() })
    }
}

/// DataFusion's `JsonSource`, but a number (or true, or false) in a text column is read as its text.
#[derive(Clone)]
struct JsonText {
    table: TableSchema,
    projection: SplitProjection,
    rows: usize,
    metrics: ExecutionPlanMetricsSet,
}

impl FileSource for JsonText {
    fn create_file_opener(&self, store: Arc<dyn ObjectStore>, conf: &FileScanConfig, _: usize) -> Result<Arc<dyn FileOpener>> {
        let columns = Arc::new(self.table.file_schema().project(&self.projection.file_indices)?);
        let opener = Arc::new(Opener { store, columns, rows: self.rows, compression: conf.file_compression_type });
        ProjectionOpener::try_new(self.projection.clone(), opener, self.table.file_schema())
    }

    fn table_schema(&self) -> &TableSchema { &self.table }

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
}

impl FileOpener for Opener {
    /// A file, or the lines that start in a range of its bytes.
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        let (store, compression) = (self.store.clone(), self.compression);
        let reader = ReaderBuilder::new(self.columns.clone()).with_coerce_primitive(true).with_batch_size(self.rows);
        Ok(Box::pin(async move {
            let (at, size) = (file.object_meta.location, file.object_meta.size);
            let bytes = match file.range {
                Some(r) => AlignedBoundaryStream::new(store, at, r.start as u64, r.end as u64, size, b'\n').await?.boxed(),
                None => match store.get(&at).await? {
                    got if matches!(got.payload, GetResultPayload::Stream(_)) => got.into_stream(),
                    _ => pieces(store, at, size), // (a local file: its own stream comes 8 KB a step)
                },
            };
            let bytes = compression.convert_stream(bytes.map_err(DataFusionError::from).boxed())?.fuse();
            Ok(deserialize_stream(bytes, DecoderDeserializer::new(JsonDecoder::new(reader.build_decoder()?))).map_err(DataFusionError::from).boxed())
        }))
    }
}

/// A file read 4 MB at a time.
fn pieces(store: Arc<dyn ObjectStore>, at: Path, size: u64) -> BoxStream<'static, datafusion::object_store::Result<Bytes>> {
    const PIECE: u64 = 4 << 20;
    futures::stream::iter((0..size).step_by(PIECE as usize)).then(move |from| {
        let (store, at) = (store.clone(), at.clone());
        async move { store.get_range(&at, from..size.min(from + PIECE)).await }
    }).boxed()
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
