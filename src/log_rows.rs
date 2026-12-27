//! A table's rows still in its log, as a query's scan reads them: rows in memory, with what the planner asks of a
//! table's columns, as its files' scan gives it (`hot::HotSource`): each number's, date's and time's least and greatest
//! value (`Ranges`), and the distinct values the catalog knows.
//!
//! DataFusion's source of rows in memory knows none of it, and a union knows of a column only what all its parts do. One
//! row in the log then hid what the files knew of every column: a key was taken for as many values as the table has rows,
//! a star join of 200,000 rows for the 1,000 of its dimension, and each join after held the big side in memory (six joins:
//! over 8 s, against 0.03 s with the row in a file).
use crate::hot::Known;
use crate::query::Tail;
use crate::scan::Bounds;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ScalarValue, Statistics};
use datafusion::catalog::Session;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::Result;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr};
use datafusion::physical_plan::execution_plan::SchedulingType;
use datafusion::physical_plan::{DisplayFormatType, ExecutionPlan, Partitioning};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

/// One batch's columns' bounds (`scan::bounds`), each worked out the first time a scan asks for that column (its filters,
/// `query::kept_by_bounds`, or the planner) and kept with the batch: a commit, and a scan that asks for none, pays nothing.
pub(crate) type Lazy = Arc<[OnceLock<Option<Bounds>>]>;

/// Column `i`'s bounds in `b`, from its slot in `kept`.
pub(crate) fn bounds_of(b: &RecordBatch, kept: &Lazy, i: usize) -> Option<Bounds> { kept.get(i)?.get_or_init(|| crate::scan::bounds(std::slice::from_ref(b.columns().get(i)?))).clone() }

/// Each column's least and greatest value in a table's kept log rows (`query::Tail`), as far as a plan has asked: the rows
/// that came since are looked at when the next one asks, so a query pays for what is new, however many batches are kept.
/// Shared by the copies of one tail, which hold the same rows in the same order: a scan as of an older commit is told the
/// range of the newer rows with its own.
#[derive(Default)]
pub(crate) struct Ranges(Mutex<HashMap<usize, (usize, Option<(ScalarValue, ScalarValue)>)>>); // (by column: the rows looked at, and what they hold; none: only NULLs)

impl Ranges {
    /// Column `i`'s, over `rows` (their bounds beside them); none for a type that has none (a float, a string: `scan::bounds`).
    pub fn of(&self, i: usize, rows: &[RecordBatch], bounds: &[Lazy]) -> Option<(ScalarValue, ScalarValue)> {
        let mut columns = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let (looked, range) = columns.entry(i).or_default();
        let mut end = 0;
        for (b, kept) in rows.iter().zip(bounds) {
            end += b.num_rows();
            if end <= *looked {
                continue;
            }
            let ends = bounds_of(b, kept, i)?;
            let (least, most) = (ScalarValue::try_from_array(&ends[0], 0).ok()?, ScalarValue::try_from_array(&ends[1], 0).ok()?);
            *looked = end;
            if least.is_null() || most.is_null() {
                continue; // (a batch of NULLs)
            }
            *range = Some(match range.take() {
                Some((lo, hi)) => (if lo <= least { lo } else { least }, if hi >= most { hi } else { most }),
                None => (least, most),
            });
        }
        range.clone()
    }
}

/// A log's rows and what is known of their columns.
#[derive(Clone)]
pub(crate) struct LogRows {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    pub tail: Arc<Tail>,                    // (what they are of: its columns' ranges)
    pub known: Arc<HashMap<String, Known>>, // (what the catalog knows of the table's columns, by name)
}

impl LogRows {
    /// The rows as one read, of the columns `projection` keeps.
    pub fn read(self, projection: Option<&Vec<usize>>) -> Result<Arc<dyn ExecutionPlan>> {
        let rows = MemorySourceConfig::try_new(std::slice::from_ref(&self.batches), self.schema.clone(), projection.cloned())?;
        Ok(DataSourceExec::from_data_source(Source { rows, of: Arc::new(self) }))
    }

    /// The rows as one read, where `batches` are of the columns `projected` already.
    pub fn read_projected(self, projected: SchemaRef) -> Result<Arc<dyn ExecutionPlan>> {
        let rows = MemorySourceConfig::try_new(std::slice::from_ref(&self.batches), projected, None)?;
        Ok(DataSourceExec::from_data_source(Source { rows, of: Arc::new(self) }))
    }
}

impl std::fmt::Debug for LogRows {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "LogRows({} batches)", self.batches.len()) }
}

/// As a table of its own, for the reads that are planned as a query (`query::sources`).
#[async_trait::async_trait]
impl TableProvider for LogRows {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Base }

    async fn scan(&self, _: &dyn Session, projection: Option<&Vec<usize>>, _: &[Expr], _: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> { self.clone().read(projection) }
}

/// The scan's source: DataFusion's own of rows in memory, whose statistics say what is known of their columns.
#[derive(Clone)]
struct Source {
    rows: MemorySourceConfig,
    of: Arc<LogRows>,
}

impl Source {
    fn with(&self, rows: Option<Arc<dyn DataSource>>) -> Option<Arc<dyn DataSource>> {
        let rows = rows?.downcast_ref::<MemorySourceConfig>()?.clone();
        Some(Arc::new(Source { rows, of: self.of.clone() }))
    }
}

/// The rows in memory that a source reads, a log's or any other; None for a source of another kind.
pub(crate) fn in_memory(source: &dyn DataSource) -> Option<&MemorySourceConfig> {
    source.downcast_ref::<Source>().map(|s| &s.rows).or_else(|| source.downcast_ref::<MemorySourceConfig>())
}

impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { self.of.fmt(f) }
}

impl DataSource for Source {
    fn open(&self, partition: usize, context: Arc<datafusion::execution::TaskContext>) -> Result<datafusion::execution::SendableRecordBatchStream> { self.rows.open(partition, context) }
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result { self.rows.fmt_as(t, f) }
    fn repartitioned(&self, partitions: usize, min_size: usize, ordering: Option<LexOrdering>) -> Result<Option<Arc<dyn DataSource>>> { Ok(self.with(self.rows.repartitioned(partitions, min_size, ordering)?)) }
    fn output_partitioning(&self) -> Partitioning { self.rows.output_partitioning() }
    fn eq_properties(&self) -> EquivalenceProperties { self.rows.eq_properties() }
    fn scheduling_type(&self) -> SchedulingType { self.rows.scheduling_type() }
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn DataSource>> { self.with(self.rows.with_fetch(limit)) }
    fn fetch(&self) -> Option<usize> { self.rows.fetch() }
    fn try_swapping_with_projection(&self, projection: &ProjectionExprs) -> Result<Option<Arc<dyn DataSource>>> { Ok(self.with(self.rows.try_swapping_with_projection(projection)?)) }
    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> { self.rows.apply_expressions(f) }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let mut stats = Statistics::clone(&*self.rows.partition_statistics(partition)?);
        for (c, field) in stats.column_statistics.iter_mut().zip(self.rows.eq_properties().schema().fields()) {
            if let Some((lo, hi)) = self.of.schema.index_of(field.name()).ok().and_then(|i| self.of.tail.range(i)) {
                (c.min_value, c.max_value) = (Precision::Inexact(lo), Precision::Inexact(hi));
            }
            if let (Some(k), Some(&rows)) = (self.of.known.get(field.name()), stats.num_rows.get_value()) {
                k.count(c, rows);
            }
        }
        Ok(Arc::new(stats))
    }
}
