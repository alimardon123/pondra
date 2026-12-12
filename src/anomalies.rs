//! `pondra.anomalies` (step 12, Q2: reviews/data-quality-governance-2026-11-08.md): what looks unusual about each table
//! now, found by the one built-in seasonal detector (`seasonal.rs`) in its versions as `pondra.table_metrics` tells them,
//! the ones the monitors kept before (`monitors.rs`), and its columns in each version kept. Nothing is stored and nothing
//! is set up: a row is a finding, and only an alert sends one. Each asker sees the tables and columns
//! `pondra.table_metrics` shows it.
use crate::rights::Scope;
use crate::seasonal::{Column, Version};
use crate::store::Lake;
use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Int64Type, SchemaRef, TimeUnit, TimestampMicrosecondType};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

/// Does `sql` name `pondra.anomalies`?
pub(crate) fn mentioned(sql: &str) -> bool { crate::find::names(sql, "pondra", "anomalies") }

/// `pondra.anomalies`, worked out when a query reads it, of only the tables its filters name (`table_name = 'x'`, `IN (…)`),
/// as `pondra.table_metrics` is (audit M1, 12-12: before, every table's findings were worked out for any query, and
/// `pondra.health` reads them for every one).
struct Anomalies {
    lake: Arc<Lake>,
    scope: Scope,
    kept: Option<Arc<dyn TableProvider>>, // (`pondra$monitors` as `query::table_view` reads it, when it is there)
}

impl std::fmt::Debug for Anomalies {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "pondra.anomalies") }
}

#[async_trait::async_trait]
impl TableProvider for Anomalies {
    fn schema(&self) -> SchemaRef { schema() }
    fn table_type(&self) -> TableType { TableType::Base }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters.iter().map(|f| match crate::table_metrics::named_tables(f) {
            Some(_) => TableProviderFilterPushDown::Inexact, // (each still applied: the scan works out only the tables named)
            None => TableProviderFilterPushDown::Unsupported,
        }).collect())
    }
    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let wanted = filters.iter().filter_map(crate::table_metrics::named_tables).reduce(|a, b| a.intersection(&b).cloned().collect::<HashSet<String>>()); // (None: every table)
        let failed = |e: anyhow::Error| DataFusionError::External(e.into());
        let Some(sess) = state.as_any().downcast_ref::<SessionState>() else { return datafusion::common::plan_err!("pondra.anomalies is read in a query's session") };
        let found = Box::pin(found(&self.lake, sess, self.kept.clone(), &self.scope, wanted.as_ref())).await.map_err(failed)?;
        let mem = MemTable::try_new(schema(), vec![vec![batch(&found).map_err(failed)?]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

/// `pondra.anomalies` as `scope` may read it: the provider, worked out when a query reads it (`kept`: `pondra$monitors` as
/// `query::table_view` reads it, when it is there).
pub(crate) async fn table(lake: &Lake, kept: Option<Arc<dyn TableProvider>>, scope: &Scope) -> Result<Arc<dyn TableProvider>> {
    Ok(Arc::new(Anomalies { lake: lake.arc(), scope: scope.clone(), kept }))
}

/// What looks unusual now in the tables `wanted` names (None: every one) that `scope` may read (`kept` as `table`).
async fn found(lake: &Lake, state: &SessionState, kept: Option<Arc<dyn TableProvider>>, scope: &Scope, wanted: Option<&HashSet<String>>) -> Result<Vec<(String, crate::seasonal::Finding)>> {
    let (metrics, shown) = Box::pin(crate::table_metrics::read(lake, state, kept, scope, wanted)).await?;
    let mut tables: BTreeMap<String, BTreeMap<i64, Version>> = BTreeMap::new(); // (each table's versions, by version)
    let mut types: BTreeMap<String, BTreeMap<String, (Option<DataType>, String)>> = BTreeMap::new(); // (each table's columns' types and stored names, as read)
    for b in metrics {
        let [table, change, column, min, max] = ["table_name", "change", "column_name", "min", "max"].map(|c| text(&b, c));
        let [version, rows] = ["version", "rows"].map(|c| b.column_by_name(c).map(|a| a.as_primitive::<Int64Type>().clone()));
        let (Ok(table), Ok(change), Ok(column), Ok(min), Ok(max), Some(version), Some(rows)) = (table, change, column, min, max, version, rows) else { continue };
        let at = b.column_by_name("at").map(|a| a.as_primitive::<TimestampMicrosecondType>().clone());
        let nulls = b.column_by_name("has_nulls").map(|a| a.as_boolean().clone());
        let (Some(at), Some(nulls)) = (at, nulls) else { continue };
        for i in (0..b.num_rows()).filter(|&i| !version.is_null(i) && !at.is_null(i) && !table.is_null(i)) {
            let name = table.value(i).to_string();
            let v = tables.entry(name.clone()).or_default().entry(version.value(i)).or_default();
            v.at_ms = at.value(i) / 1000;
            match column.is_null(i) {
                true => (v.rows, v.change) = (rows.value(i), change.value(i).to_string()),
                false => {
                    if !types.contains_key(&name) {
                        types.insert(name.clone(), column_types(lake, &name).await?);
                    }
                    let t = types[&name].get(column.value(i)).and_then(|(t, _)| t.as_ref());
                    let end = |a: &StringArray| (!a.is_null(i)).then(|| a.value(i)).and_then(|s| Some((number(s, t?)?, s.to_string())));
                    let has_nulls = (!nulls.is_null(i)).then(|| nulls.value(i));
                    v.columns.push(Column { name: column.value(i).to_string(), min: end(&min), max: end(&max), has_nulls });
                }
            }
        }
    }
    let kept = kept_columns(&shown)?;
    let now = crate::log::now_ms() as i64;
    let mut found = vec![];
    for (name, versions) in tables {
        let mut versions: Vec<Version> = versions.into_values().collect();
        versions.sort_by_key(|v| v.at_ms);
        let names = types.get(&name); // (each live column's stored name, by name)
        let current: Vec<(String, String)> = versions.last().map(|v| v.columns.iter().map(|c| (names.and_then(|m| m.get(&c.name)).map_or_else(|| c.name.clone(), |(_, s)| s.clone()), c.name.clone())).collect()).unwrap_or_default();
        let none = vec![];
        found.extend(crate::seasonal::find(&versions, kept.get(&name).unwrap_or(&none), &current, now).into_iter().map(|f| (name.clone(), f)));
    }
    Ok(found)
}

/// A text column of `b`, as plain text (a scan's may come as views).
fn text(b: &RecordBatch, column: &str) -> Result<StringArray> {
    let a = b.column_by_name(column).ok_or_else(|| anyhow::anyhow!("no column {column}"))?;
    Ok(datafusion::arrow::compute::cast(a, &DataType::Utf8)?.as_string::<i32>().clone())
}

/// The types `table`'s live columns are read as, by their names, each with its stored name.
async fn column_types(lake: &Lake, table: &str) -> Result<BTreeMap<String, (Option<DataType>, String)>> {
    let Some(meta) = lake.cat.meta(&crate::store::table_key(table)).await? else { return Ok(BTreeMap::new()) };
    Ok(meta.live().map(|(stored, name, t)| (name.to_string(), (crate::answer::dtype(t).ok(), stored.to_string()))).collect())
}

/// A least or greatest value, as `pondra.table_metrics` writes it, as a number: a number's own, a moment's or a date's
/// microseconds or days; None for text and the rest, which have no distance to measure a range by.
fn number(text: &str, t: &DataType) -> Option<f64> {
    if t.is_numeric() {
        return text.parse().ok();
    }
    if !t.is_temporal() {
        return None;
    }
    match ScalarValue::Utf8(Some(text.to_string())).cast_to(t).ok()?.cast_to(&DataType::Int64).ok()? {
        ScalarValue::Int64(Some(n)) => Some(n as f64),
        _ => None,
    }
}

/// The columns of each version the monitors kept, by table, oldest first, each as its stored name and its name then: the
/// rows of `shown` (`table_metrics::read`'s second batches).
fn kept_columns(shown: &[RecordBatch]) -> Result<BTreeMap<String, Vec<(i64, Vec<(String, String)>)>>> {
    let mut by: BTreeMap<String, BTreeMap<i64, (i64, Vec<(String, String)>)>> = BTreeMap::new();
    for b in shown {
        let (table, column, stored) = (text(b, "table_name")?, text(b, "column_name")?, text(b, "stored")?);
        let (Some(version), Some(at)) = (b.column_by_name("version"), b.column_by_name("at")) else { continue };
        let (version, at) = (version.as_primitive::<Int64Type>(), at.as_primitive::<TimestampMicrosecondType>());
        for i in (0..b.num_rows()).filter(|&i| !table.is_null(i) && !column.is_null(i) && !stored.is_null(i) && !version.is_null(i) && !at.is_null(i)) {
            let v = by.entry(table.value(i).to_string()).or_default().entry(version.value(i)).or_insert_with(|| (at.value(i) / 1000, vec![]));
            v.1.push((stored.value(i).to_string(), column.value(i).to_string()));
        }
    }
    Ok(by.into_iter().map(|(t, vs)| {
        let mut vs: Vec<(i64, Vec<(String, String)>)> = vs.into_values().collect();
        vs.sort_by_key(|v| v.0);
        (t, vs)
    }).collect())
}

/// The schema of `pondra.anomalies`: a row per finding.
fn schema() -> SchemaRef {
    let ts = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
        datafusion::arrow::datatypes::Field::new("table_name", DataType::Utf8, false),
        datafusion::arrow::datatypes::Field::new("column_name", DataType::Utf8, true),
        datafusion::arrow::datatypes::Field::new("kind", DataType::Utf8, false),
        datafusion::arrow::datatypes::Field::new("at", ts, false),
        datafusion::arrow::datatypes::Field::new("observed", DataType::Utf8, false),
        datafusion::arrow::datatypes::Field::new("expected", DataType::Utf8, false),
        datafusion::arrow::datatypes::Field::new("what", DataType::Utf8, false),
        datafusion::arrow::datatypes::Field::new("samples", DataType::Int64, false),
    ]))
}

/// The findings as one batch, in `schema()`.
fn batch(found: &[(String, crate::seasonal::Finding)]) -> Result<RecordBatch> {
    let text = |f: &dyn Fn(&(String, crate::seasonal::Finding)) -> Option<String>| Arc::new(found.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let at = TimestampMicrosecondArray::from(found.iter().map(|(_, f)| f.at_ms * 1000).collect::<Vec<_>>()).with_timezone("UTC");
    let rows = RecordBatch::try_new(schema(), vec![
        text(&|(t, _)| Some(t.clone())),
        text(&|(_, f)| f.column.clone()),
        text(&|(_, f)| Some(f.kind.to_string())),
        Arc::new(at) as ArrayRef,
        text(&|(_, f)| Some(f.observed.clone())),
        text(&|(_, f)| Some(f.expected.clone())),
        text(&|(_, f)| Some(f.what.clone())),
        Arc::new(found.iter().map(|(_, f)| f.samples).collect::<Int64Array>()) as ArrayRef,
    ])?;
    Ok(rows)
}
