//! The file format template. Its register line goes in `engine::ENGINE` (src/engine.rs), beside the Parquet and Vortex
//! entries. Copy this file to `catalog/src/file_formats/<name>.rs` (where those two are), add its `pub mod` line in
//! catalog/src/file_formats.rs, and rename what it names.
use crate::file_formats::parquet::PARQUET;
use crate::file_formats::{Blocks, Columns, Indexed, Pages, Rows, TableFileFormat, TableWriter, Take};
use anyhow::Result;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use futures::future::BoxFuture;
use std::ops::Range;
use std::sync::Arc;

/// What the docs say the format is, in one line (`pondra.file_formats`' `about`).
pub const ABOUT: &str = "a template: Parquet's files under the name and ending `template`, to copy and rename";

/// The template format: Parquet's files, under another name and ending.
#[derive(Debug)]
pub struct TemplateFormat;

/// The entry (`TEMPLATES`, in mod.rs, registers it).
pub const TEMPLATE: TemplateFormat = TemplateFormat;

impl TableFileFormat for TemplateFormat {
    fn name(&self) -> &'static str { "template" }
    fn ending(&self) -> &'static str { "template" }
    fn about(&self) -> &'static str { ABOUT }
    fn writer(&self, schema: SchemaRef, keys: &[String], indexed: &Indexed) -> Result<Box<dyn TableWriter>> { PARQUET.writer(schema, keys, indexed) }
    fn reader(&self, state: &dyn Session) -> Arc<dyn FileFormat> { PARQUET.reader(state) }
    fn select(&self, file: PartitionedFile, rows: &Rows) -> Option<PartitionedFile> { PARQUET.select(file, rows) }
    fn take(&self) -> Option<&dyn Take> { PARQUET.take() }
    fn filtering(&self, scan: &DataSourceExec) -> Option<Arc<dyn ExecutionPlan>> { PARQUET.filtering(scan) }
    fn worth<'a>(&self, scan: &'a DataSourceExec, ctx: &'a Arc<TaskContext>, keys: u64, kept: f64, most: f64) -> BoxFuture<'a, bool> { PARQUET.worth(scan, ctx, keys, kept, most) }
    fn pages<'a>(&self, scan: &'a DataSourceExec, ctx: &'a Arc<TaskContext>, file: &'a PartitionedFile, column: &'a str) -> BoxFuture<'a, Option<Pages>> { PARQUET.pages(scan, ctx, file, column) }
    fn only(&self, file: PartitionedFile, ranges: &[Range<usize>], rows: usize) -> Option<PartitionedFile> { PARQUET.only(file, ranges, rows) }
    fn applies(&self, filter: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool { PARQUET.applies(filter, schema) }
    fn blocks(&self) -> Option<&dyn Blocks> { PARQUET.blocks() }
    fn columns(&self) -> Option<&dyn Columns> { PARQUET.columns() }
    fn numbers(&self) -> bool { false } // (Parquet's reader does: here to show what a format does without)
    fn ranges(&self) -> bool { PARQUET.ranges() }
}
