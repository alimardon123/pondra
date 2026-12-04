//! One name for each type, wherever a column's type is printed (pcli1202 pick C2, step 8's one vocabulary): `DESCRIBE`,
//! `SHOW COLUMNS` and `information_schema.columns` say a column's type as an agent's answer, `SHOW CREATE` and MCP's
//! `list_tables` do, in the words `CAST` takes (`answer::sql_name`: `VARCHAR`, `BIGINT`, `TIMESTAMP WITH TIME ZONE`, `DECIMAL(10, 2)`), not
//! Arrow's (`Utf8View`, `Int64`, `Timestamp(µs, "+00:00")`, `Decimal128(10, 2)`). A string column read from a file and the
//! same column of a table say one name, where Arrow's said `Utf8` and `Utf8View`; an agent that reads `DESCRIBE` writes the
//! cast it saw, and it runs.
//!
//! DataFusion writes those tables' rows itself, from each column's Arrow type: this rule, first among the analyzer's,
//! lays the name over them. A `DESCRIBE` becomes its rows, in the same columns; a read of `information_schema.columns`
//! (which `SHOW COLUMNS` is) reads its `data_type` through `NAMED`. What the lake records stays Arrow's
//! (`answer::type_name`): that is storage, not what a person reads. DuckDB's `SUMMARIZE` keeps DuckDB's words
//! (`INTEGER`, `BLOB`), as its answer is DuckDB's; Postgres's catalog over its port keeps Postgres's (`pg_catalog.rs`).

use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Column, Result, ScalarValue};
use datafusion::logical_expr::{lit, ColumnarValue, DescribeTable, Expr, LogicalPlan, LogicalPlanBuilder, ScalarUDF, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use std::sync::{Arc, LazyLock};

/// What lays the SQL names over DataFusion's tables of columns.
#[derive(Debug)]
pub struct SqlNames;

impl AnalyzerRule for SqlNames {
    fn name(&self) -> &str { "pondra_sql_names" }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up(|p| match p {
            LogicalPlan::DescribeTable(d) => described(&d).map(|rows| Transformed::yes(rows.unwrap_or(LogicalPlan::DescribeTable(d)))),
            LogicalPlan::TableScan(s) if s.table_name.schema() == Some("information_schema") && s.table_name.table() == "columns" => {
                let scan = LogicalPlan::TableScan(s);
                let exprs = scan.schema().columns().into_iter().map(|c| match c.name.as_str() {
                    "data_type" => NAMED.call(vec![Expr::Column(c.clone())]).alias_qualified(c.relation.clone(), "data_type"),
                    _ => Expr::Column(c),
                });
                Ok(Transformed::yes(LogicalPlanBuilder::from(scan).project(exprs)?.build()?))
            }
            p => Ok(Transformed::no(p)),
        })
        .data()
    }
}

/// A `DESCRIBE`'s rows as DataFusion's are (a column's name, its type, `YES` or `NO`), each type by its SQL name. None for
/// a table of no columns (no rows to write: DataFusion's own answer, which has none either).
fn described(d: &DescribeTable) -> Result<Option<LogicalPlan>> {
    if d.schema.fields().is_empty() {
        return Ok(None);
    }
    let rows = d.schema.fields().iter().map(|f| vec![lit(f.name().as_str()), lit(crate::answer::sql_name(f.data_type())), lit(if f.is_nullable() { "YES" } else { "NO" })]).collect();
    let values = LogicalPlanBuilder::values(rows)?.build()?;
    let names = d.output_schema.fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    let exprs = values.schema().columns().into_iter().zip(names).map(|(c, n)| Expr::Column(Column::from_name(c.name)).alias(n));
    Ok(Some(LogicalPlanBuilder::from(values).project(exprs)?.build()?))
}

/// `information_schema.columns`' `data_type` (Arrow's text, as DataFusion writes it) by its SQL name. A text that isn't
/// an Arrow type's stays as it is, so a name read twice reads the same.
static NAMED: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    Arc::new(datafusion::logical_expr::create_udf("pondra_sql_type", vec![DataType::Utf8], DataType::Utf8, Volatility::Immutable, Arc::new(|args: &[ColumnarValue]| {
        Ok(match &args[0] {
            ColumnarValue::Scalar(s) => ColumnarValue::Scalar(ScalarValue::Utf8(match s {
                ScalarValue::Utf8(t) | ScalarValue::Utf8View(t) | ScalarValue::LargeUtf8(t) => t.as_deref().map(crate::answer::sql_named),
                _ => None,
            })),
            ColumnarValue::Array(a) => {
                let a = datafusion::arrow::compute::cast(a, &DataType::Utf8)?;
                ColumnarValue::Array(Arc::new(a.as_string::<i32>().iter().map(|t| t.map(crate::answer::sql_named)).collect::<StringArray>()) as ArrayRef)
            }
        })
    })))
});
