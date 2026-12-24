//! A float column's range in a Parquet footer leaves NaN out, so a filter a NaN satisfies (`d > 5`: NaN sorts last) would
//! drop the file, row group or page that holds it. Our own files' entries give a range that counts NaN (`RangesOfRows`),
//! and every other file's footer doesn't. So a scan's filter marks each float column that may hold a NaN no footer shows:
//! pruning can't read a mark and keeps the container. Where no NaN can satisfy a condition (`d < 5`), the column stays
//! bare and prunes as before.

use crate::optimize::{any_exec, PhysicalLooks};
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::Schema;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::expressions::{lit, Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::utils::{collect_columns, conjunction, split_conjunction};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use std::{collections::HashMap, sync::Arc};

/// `nan` some: a float column whose files may hold a NaN no footer shows. Pruning can't read it, so it keeps every container.
/// `nan` none: a dynamic filter over such columns, which pruning reads as it then stands (`snapshot`), bare where it leaves NaN out.
#[derive(Debug, Eq)]
struct Unsure {
    of: Arc<dyn PhysicalExpr>,
    nan: Option<ScalarValue>,
}

impl PartialEq for Unsure {
    fn eq(&self, other: &Self) -> bool { self.of.eq(&other.of) && self.nan == other.nan }
}

impl std::hash::Hash for Unsure {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.of, state);
        std::hash::Hash::hash(&self.nan, state);
    }
}

impl std::fmt::Display for Unsure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { std::fmt::Display::fmt(&self.of, f) }
}

impl PhysicalExpr for Unsure {
    fn data_type(&self, schema: &Schema) -> Result<datafusion::arrow::datatypes::DataType> { self.of.data_type(schema) }
    fn nullable(&self, schema: &Schema) -> Result<bool> { self.of.nullable(schema) }
    fn return_field(&self, schema: &Schema) -> Result<datafusion::arrow::datatypes::FieldRef> { self.of.return_field(schema) }
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> { self.of.evaluate(batch) }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> { vec![&self.of] }
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        let [of]: [Arc<dyn PhysicalExpr>; 1] = children.try_into().map_err(|_| datafusion::error::DataFusionError::Internal("an unsure column has one child".into()))?;
        Ok(Arc::new(Unsure { of, nan: self.nan.clone() }))
    }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.of.fmt_sql(f) }
    fn snapshot(&self) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        match self.nan { Some(_) => Ok(None), None => bared(self.of.clone()).map(Some) } // (DataFusion snapshots the children first)
    }
}

/// `p` with a marked column bare where one of `p`'s conditions, naming no other column, isn't true of a NaN (`d < 5`): no row `p` keeps has a NaN there.
fn bared(p: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
    let mut capped: Vec<Arc<dyn PhysicalExpr>> = vec![];
    for c in split_conjunction(&p) {
        if c.is::<Unsure>() {
            continue; // (a filter that changes as it runs: what it is now says nothing of what it will be)
        }
        let mut named: Vec<Arc<dyn PhysicalExpr>> = vec![];
        let at_nan = crate::optimize::values_down(Arc::clone(c), &mut |e| Ok(match e.downcast_ref::<Unsure>() {
            Some(Unsure { of, nan: Some(nan) }) => {
                if !named.contains(of) {
                    named.push(of.clone());
                }
                Transformed::yes(lit(nan.clone()))
            }
            _ => Transformed::no(e),
        })).data()?;
        if let [one] = &named[..] {
            if collect_columns(&at_nan).is_empty() && !holds(&at_nan).unwrap_or(true) {
                capped.push(one.clone());
            }
        }
    }
    if capped.is_empty() {
        return Ok(p);
    }
    crate::optimize::values_down(p, &mut |e| Ok(match e.downcast_ref::<Unsure>() {
        Some(Unsure { of, nan: Some(_) }) if capped.contains(of) => Transformed::yes(of.clone()),
        _ => Transformed::no(e),
    })).data()
}

/// Whether `e`, which names no column, is true.
fn holds(e: &Arc<dyn PhysicalExpr>) -> Result<bool> {
    let row = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &RecordBatchOptions::new().with_row_count(Some(1)))?;
    let v = match e.evaluate(&row)? {
        ColumnarValue::Scalar(v) => v,
        ColumnarValue::Array(a) => ScalarValue::try_from_array(&a, 0)?,
    };
    Ok(!matches!(v, ScalarValue::Boolean(Some(false) | None) | ScalarValue::Null))
}

/// `predicate` with the float `columns` (each with its type's NaN) marked, but where it leaves a NaN out (`bared`). A scan with a limit keeps
/// every mark: DataFusion stops at the row groups all of whose rows match, found by the inverse of the predicate, where a NaN hides again.
fn marked(predicate: &Arc<dyn PhysicalExpr>, columns: &HashMap<String, ScalarValue>, limited: bool) -> Result<Arc<dyn PhysicalExpr>> {
    // (from the top, stopping at a mark: a filter that came down since the scan was first marked is marked beside the marks there are)
    let each = split_conjunction(predicate).into_iter().map(|c| {
        let c = crate::optimize::values_down(c.clone(), &mut |e| Ok(match e.downcast_ref::<Column>().and_then(|c| columns.get(c.name())) {
            Some(nan) => Transformed::new(Arc::new(Unsure { nan: Some(nan.clone()), of: e }) as Arc<dyn PhysicalExpr>, true, TreeNodeRecursion::Jump),
            None if e.is::<Unsure>() => Transformed::new(e, false, TreeNodeRecursion::Jump),
            None => Transformed::no(e),
        })).data()?;
        Ok(match !limited && !c.is::<Unsure>() && crate::optimize::any_value(&c, &mut |e| e.is::<DynamicFilterPhysicalExpr>()) {
            true => Arc::new(Unsure { of: c, nan: None }) as Arc<dyn PhysicalExpr>,
            false => c,
        })
    }).collect::<Result<Vec<_>>>()?;
    let all = conjunction(each);
    if limited { Ok(all) } else { bared(all) }
}

/// Whether a float column's range in `f`'s own entry, with no NULL or NaN bound, is the whole of its rows' (`RangesOfRows`).
fn sure(f: &PartitionedFile, i: usize) -> bool {
    f.extension::<crate::scan::RangesOfRows>().is_some()
        && f.statistics.as_ref().and_then(|s| s.column_statistics.get(i)).is_some_and(|c| [&c.min_value, &c.max_value].into_iter().all(|v| v.get_value().is_some_and(|v| !v.is_null() && !is_nan(v))))
}

fn is_nan(v: &ScalarValue) -> bool {
    matches!(v, ScalarValue::Float16(Some(x)) if x.is_nan()) || matches!(v, ScalarValue::Float32(Some(x)) if x.is_nan()) || matches!(v, ScalarValue::Float64(Some(x)) if x.is_nan())
}

/// The parquet scan `p` is, with its config and source.
fn parquet(p: &Arc<dyn ExecutionPlan>) -> Option<(&FileScanConfig, &ParquetSource)> {
    p.downcast_ref::<DataSourceExec>()?.downcast_to_file_source::<ParquetSource>()
}

/// The float columns of `p`'s parquet scan that may hold a NaN no footer shows, each with its NaN; None where there are
/// none. A column is left out where every file of the scan gives its range (`sure`).
fn unsure(p: &Arc<dyn ExecutionPlan>) -> Option<HashMap<String, ScalarValue>> {
    let (config, source) = parquet(p)?;
    let predicate = source.filter()?;
    let schema = config.file_schema();
    if !schema.fields().iter().any(|f| f.data_type().is_floating()) {
        return None;
    }
    let mut columns = HashMap::new();
    for c in collect_columns(&predicate) {
        let Some((i, field)) = schema.column_with_name(c.name()) else { continue }; // (a partition column: its value is known)
        if !field.data_type().is_floating() {
            continue;
        }
        if config.file_groups.iter().flat_map(|g| g.iter()).all(|f| sure(f, i)) {
            continue;
        }
        columns.insert(c.name().to_string(), ScalarValue::Float64(Some(f64::NAN)).cast_to(field.data_type()).ok()?);
    }
    (!columns.is_empty()).then_some(columns)
}

/// The rule: a parquet scan whose filter has float columns that may hold a NaN no footer shows gets them marked (`marked`).
#[derive(Debug)]
pub struct NanBounds;

impl PhysicalLooks for NanBounds {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        any_exec(plan, &mut |p| unsure(p).is_some())
    }
}

impl PhysicalOptimizerRule for NanBounds {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::optimize::execs_up(plan, &mut |p| match rewritten(&p)? {
            Some(new) => Ok(Transformed::yes(new)),
            None => Ok(Transformed::no(p)),
        })
        .data()
    }

    fn name(&self) -> &str {
        "nan_bounds"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `p` as a scan whose filter marks its NaN columns, where `unsure` finds some.
fn rewritten(p: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(columns) = unsure(p) else { return Ok(None) };
    let Some((config, source)) = parquet(p) else { return Ok(None) };
    let Some(predicate) = source.filter() else { return Ok(None) };
    let new = marked(&predicate, &columns, config.limit.is_some())?;
    let scan = FileScanConfigBuilder::from(config.clone()).with_source(Arc::new(source.with_predicate(new))).build();
    Ok(Some(DataSourceExec::from_data_source(scan) as Arc<dyn ExecutionPlan>))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{col, BinaryExpr, IsNullExpr, NotExpr};
    use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;

    fn schema() -> Schema {
        Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("d", DataType::Float64, true)])
    }

    /// `c op v` for a column of `schema()`.
    fn cmp(c: &str, op: Operator, v: ScalarValue) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(col(c, &schema()).unwrap(), op, lit(v)))
    }

    fn and(a: Arc<dyn PhysicalExpr>, b: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(a, Operator::And, b))
    }

    fn or(a: Arc<dyn PhysicalExpr>, b: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(a, Operator::Or, b))
    }

    fn columns() -> HashMap<String, ScalarValue> {
        HashMap::from([("d".to_string(), ScalarValue::Float64(Some(f64::NAN)))])
    }

    /// Whether a file of `schema()` is pruned by the marked predicate `m`.
    fn prunes_marked(m: &Arc<dyn PhysicalExpr>) -> bool {
        !PruningPredicateBuilder::new().with_file_schema(Arc::new(schema())).try_build(m.clone()).unwrap().always_true()
    }

    /// Whether a file of `schema()` is pruned by `e`, marked as a scan of a file whose `d` may hold a NaN.
    fn prunes(e: Arc<dyn PhysicalExpr>, limited: bool) -> bool {
        prunes_marked(&marked(&e, &columns(), limited).unwrap())
    }

    #[test]
    fn a_float_prunes_only_where_no_nan_can_match() {
        let f = |x: f64| ScalarValue::Float64(Some(x));
        let i = |x: i64| ScalarValue::Int64(Some(x));
        let is_null_d = || Arc::new(IsNullExpr::new(col("d", &schema()).unwrap())) as Arc<dyn PhysicalExpr>;
        let prune = [
            cmp("d", Operator::Lt, f(5.0)),
            cmp("d", Operator::Eq, f(5.0)),
            and(cmp("d", Operator::GtEq, f(1.0)), cmp("d", Operator::LtEq, f(2.0))),
            or(is_null_d(), cmp("d", Operator::Lt, f(5.0))),
            and(cmp("id", Operator::Gt, i(3)), cmp("d", Operator::Gt, f(5.0))),
        ];
        for e in prune {
            assert!(prunes(e, false));
        }
        let keep = [
            cmp("d", Operator::Gt, f(5.0)),
            cmp("d", Operator::NotEq, f(5.0)),
            Arc::new(NotExpr::new(cmp("d", Operator::Lt, f(5.0)))) as Arc<dyn PhysicalExpr>,
            or(is_null_d(), cmp("d", Operator::Gt, f(5.0))),
            or(cmp("id", Operator::Gt, i(3)), cmp("d", Operator::Gt, f(5.0))),
        ];
        for e in keep {
            assert!(!prunes(e, false));
        }
        // with a limit the marks stay: `d < 5` keeps the containers it would prune
        assert!(!prunes(cmp("d", Operator::Lt, f(5.0)), true));

        // a dynamic filter is read as it stands when pruning reads it
        let schema_ = schema();
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(vec![col("d", &schema_).unwrap()], lit(true)));
        let m = marked(&(dynamic.clone() as Arc<dyn PhysicalExpr>), &columns(), false).unwrap();
        dynamic.update(cmp("d", Operator::Gt, f(7.0))).unwrap();
        assert!(!prunes_marked(&m));
        dynamic.update(cmp("d", Operator::Lt, f(7.0))).unwrap();
        assert!(prunes_marked(&m));

        // one that comes down to a scan whose filter is marked already is marked too, its marks as they were (a spread query's step)
        let late = Arc::new(DynamicFilterPhysicalExpr::new(vec![col("d", &schema_).unwrap()], cmp("d", Operator::Eq, f(100.0))));
        let m = marked(&and(marked(&cmp("d", Operator::Gt, f(5.0)), &columns(), false).unwrap(), late.clone()), &columns(), false).unwrap();
        assert!(prunes_marked(&m));
        late.update(cmp("d", Operator::GtEq, f(100.0))).unwrap();
        assert!(!prunes_marked(&m));
        assert_eq!(marked(&m, &columns(), false).unwrap().to_string(), m.to_string(), "marked once");
    }
}
