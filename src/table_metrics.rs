//! `pondra.table_metrics` (step 12, Q2's first half: reviews/data-quality-governance-2026-11-08.md): each table's versions
//! as its files tell them, with no store of its own. A table's record tells its versions (lake format 17, `stamps.rs`): the
//! newest `stamps::MOMENTS` commits that changed its files, each with its time. A version's files are those it held then
//! (`stamps::files_at`, and its sealed manifests' files held then), each as it was then, and each file keeps its rows, its
//! bytes, its columns' least and greatest values and which of them hold a NULL. So each version has a row (`column_name`
//! NULL) with its rows, files and bytes and how it changed the table, and a row for each of its columns with their least
//! and greatest values and whether a NULL is there. Rows still in the log tail are in no file yet: they show from the tier
//! round that writes them. A table whose record isn't stamped yet has one row, its files now, with no version.
//!
//! A table is listed to whoever may read it (`ddl::listed_for`), a column to whoever may read that column. A table a grant's
//! filter shows only some rows of tells none of its numbers, as no listing does (`Listed::filtered`).
//!
//! A version older than the ones its record tells is kept by the monitors' sweep (`monitors.rs`): each hour, the newest
//! version of each table changed since, the same rows, in `pondra$monitors`. They are read with the ones the record tells,
//! each from where the record's oldest leaves off, back to when the table was made (`TableMeta::stamped`), for
//! `PONDRA_MONITOR_DAYS`.
use crate::bounds::Ranged;
use crate::data_file::DataFile;
use crate::rights::Scope;
use crate::store::{Lake, TableMeta};
use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{col, lit, SessionContext};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Does `sql` name `pondra.table_metrics`?
pub(crate) fn mentioned(sql: &str) -> bool { crate::find::names(sql, "pondra", "table_metrics") }

/// One row: a version's (`column` None), or one of its columns'.
#[derive(Default)]
pub(crate) struct Row {
    table: String,
    version: Option<i64>,
    at: Option<i64>,
    change: Option<&'static str>,
    column: Option<String>,
    pub(crate) stored: Option<String>, // (a column's stored name, which a rename doesn't change: `pondra$monitors` keeps it)
    rows: Option<i64>,
    files: Option<i64>,
    bytes: Option<i64>,
    min: Option<String>,
    max: Option<String>,
    has_nulls: Option<bool>,
}

/// `pondra.table_metrics`, made when a query reads it, of only the tables its filters name (`table_name = 'x'`, `IN (…)`):
/// before, every table's versions were worked out for any query (audit M8, 12-10).
struct Metrics {
    lake: Arc<Lake>,
    scope: Scope,
    schema: SchemaRef,
    kept: Option<Arc<dyn TableProvider>>, // (`pondra$monitors` as `query::table_view` reads it, when it is there)
}

/// Of a table the asker may read, what `pondra.table_metrics` shows of its kept rows: from the version the table was made
/// at (`since`, `TableMeta::stamped`) to the oldest its record tells (`until`, None: it tells none), its live columns the
/// asker may read by stored name (`columns`: stored name -> name now), and whether it may read every column (`whole`).
struct Shown {
    since: i64,
    until: Option<i64>,
    columns: HashMap<String, String>,
    /// Its dropped columns' names, each to its stored name (`stored_name`).
    dropped: HashMap<String, String>,
    whole: bool,
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "pondra.table_metrics") }
}

#[async_trait::async_trait]
impl TableProvider for Metrics {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Base }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> { Ok(pushdown(filters)) }
    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let wanted = wanted(filters);
        let failed = |e: anyhow::Error| DataFusionError::External(e.into());
        let (rows, shown) = Box::pin(rows(&self.lake, &self.scope, wanted.as_ref())).await.map_err(failed)?;
        let mut batches = vec![record_batch(&rows).map_err(failed)?];
        if let Some(kept) = &self.kept {
            let Some(state) = state.as_any().downcast_ref::<SessionState>() else { return datafusion::common::plan_err!("pondra.table_metrics is read in a query's session") };
            for (b, older, _) in Box::pin(kept_rows(state, kept.clone(), &self.schema, &shown, wanted.as_ref())).await.map_err(failed)? {
                batches.push(datafusion::arrow::compute::filter_record_batch(&b, &older)?); // (the ones its record tells are told)
            }
        }
        let mem = MemTable::try_new(self.schema.clone(), vec![batches])?;
        mem.scan(state, projection, filters, limit).await
    }
}

/// How the `pondra.table_metrics`-style providers (`table_metrics`, `anomalies`, `health`'s keys) take a query's filters: one
/// that names tables (`named_tables`) is `Inexact` (each still applied: the scan reads only the tables named), any other is
/// left to DataFusion.
pub(crate) fn pushdown(filters: &[&Expr]) -> Vec<TableProviderFilterPushDown> {
    filters.iter().map(|f| match named_tables(f) {
        Some(_) => TableProviderFilterPushDown::Inexact,
        None => TableProviderFilterPushDown::Unsupported,
    }).collect()
}

/// The tables a query's filters name, ANDed: `Some` of the names the scan reads (an empty set: none), None for every table
/// (no filter names any).
pub(crate) fn wanted(filters: &[Expr]) -> Option<HashSet<String>> {
    filters.iter().filter_map(named_tables).reduce(|a, b| a.intersection(&b).cloned().collect::<HashSet<String>>())
}

/// The table names a filter names: `table_name = 'x'` (either side of the `=`) and `table_name IN ('a', 'b')`. None for any
/// other filter, and for a NOT IN (every table stays). An OR of such filters names the tables of both sides.
pub(crate) fn named_tables(e: &Expr) -> Option<HashSet<String>> {
    let is_col = |e: &Expr| matches!(e, Expr::Column(c) if c.name == "table_name");
    let text = |e: &Expr| match e {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => Some(s.clone()),
        _ => None,
    };
    match e {
        // (DataFusion turns a short IN list into ORs of `=` before pushdown: the names of both sides, when both name tables)
        Expr::BinaryExpr(b) if matches!(b.op, datafusion::logical_expr::Operator::Or) => match (named_tables(&b.left), named_tables(&b.right)) {
            (Some(l), Some(r)) => Some(l.union(&r).cloned().collect()),
            _ => None,
        },
        Expr::BinaryExpr(b) if matches!(b.op, datafusion::logical_expr::Operator::Eq) => match (is_col(&b.left), text(&b.right), is_col(&b.right), text(&b.left)) {
            (true, Some(s), ..) | (.., true, Some(s)) => Some(HashSet::from([s])),
            _ => None,
        },
        Expr::InList(l) if !l.negated && is_col(&l.expr) => l.list.iter().map(text).collect(),
        _ => None,
    }
}

/// `pondra.table_metrics` as `scope` may read it: the provider, its schema taken from an empty batch. Beside the versions
/// each table's record tells, the older ones the monitors' sweep kept (`kept`: `pondra$monitors` as `query::table_view` reads
/// it, when it is there).
pub(crate) async fn table(lake: &Lake, kept: Option<Arc<dyn TableProvider>>, scope: &Scope) -> Result<Arc<dyn TableProvider>> {
    let schema = record_batch(&[])?.schema();
    Ok(Arc::new(Metrics { lake: lake.arc(), scope: scope.clone(), schema, kept }))
}

/// Every row `pondra.table_metrics` shows `scope` of the tables `wanted` names (None: every one): the versions each table's
/// record tells, and the older ones the monitors' sweep kept, and beside them the kept rows it may read, as
/// `pondra.anomalies` reads them (`kept_rows`).
pub(crate) async fn read(lake: &Lake, state: &SessionState, kept: Option<Arc<dyn TableProvider>>, scope: &Scope, wanted: Option<&HashSet<String>>) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let (rows, shown) = Box::pin(rows(lake, scope, wanted)).await?;
    let mut metrics = vec![record_batch(&rows)?];
    let Some(kept) = kept else { return Ok((metrics, vec![])) };
    let schema = metrics[0].schema();
    let mut all = vec![];
    for (b, older, a) in Box::pin(kept_rows(state, kept, &schema, &shown, wanted)).await? {
        metrics.push(datafusion::arrow::compute::filter_record_batch(&b, &older)?);
        all.push(a);
    }
    Ok((metrics, all))
}

/// What one row of a kept batch is, to `kept_rows`: whether `pondra.table_metrics` shows it, and whether `pondra.anomalies`
/// reads it; whether it is older than the oldest version its record tells; a shown column's name now; its stored name.
#[derive(Default)]
struct Plan {
    metric: bool,
    all: bool,
    older: bool,
    name: Option<String>,
    stored: Option<String>,
}

/// The rows the monitors' sweep kept (`kept`) that `shown` lets the asker read, of the tables `wanted` names (None: every
/// one), as `schema`'s batches. Each is what `pondra.table_metrics` shows (a shown column's name is the one it has now,
/// and `older` says which rows the record doesn't tell), and what `pondra.anomalies` reads: the same rows, the names they
/// were kept under, and a last column, `stored`, with each column's stored name. A column keeps its history through a rename,
/// and one dropped and added again has a new stored name, so it starts anew. The query's own session reads them (no name
/// registered: its catalog is the query's).
async fn kept_rows(state: &SessionState, kept: Arc<dyn TableProvider>, schema: &SchemaRef, shown: &HashMap<String, Shown>, wanted: Option<&HashSet<String>>) -> Result<Vec<(RecordBatch, BooleanArray, RecordBatch)>> {
    if wanted.is_some_and(|w| w.is_empty()) {
        return Ok(vec![]); // (no table named: nothing read, and no `IN ()`)
    }
    let has_stored = kept.schema().field_with_name("stored").is_ok(); // (rows kept before stored names have none: NULL)
    let names: Vec<String> = columns().into_iter().map(|(c, _)| c).chain(has_stored.then(|| "stored".to_string())).collect();
    let mut read = SessionContext::new_with_state(state.clone()).read_table(kept)?.filter(col("fact").is_null())?;
    if let Some(w) = wanted {
        read = read.filter(col("table_name").in_list(w.iter().map(|t| lit(t.as_str())).collect(), false))?;
    }
    let anomalies_schema: SchemaRef = {
        let mut fields = schema.fields().to_vec();
        fields.push(Arc::new(Field::new("stored", DataType::Utf8, true)));
        Arc::new(Schema::new(fields))
    };
    let mut batches = vec![];
    for raw in read.select_columns(&names.iter().map(String::as_str).collect::<Vec<_>>())?.collect().await? {
        let stored = match has_stored {
            true => Some(datafusion::arrow::compute::cast(raw.column(schema.fields().len()), &DataType::Utf8)?),
            false => None,
        };
        let stored = stored.as_ref().map(|s| s.as_string::<i32>());
        let columns = raw.columns().iter().zip(schema.fields()).map(|(c, f)| datafusion::arrow::compute::cast(c, f.data_type())).collect::<Result<Vec<_>, _>>()?;
        let b = RecordBatch::try_new(schema.clone(), columns)?;
        let (table, column) = (b.column(0).as_string::<i32>(), b.column(4).as_string::<i32>());
        let version = b.column(1).as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        let plan: Vec<Plan> = (0..b.num_rows()).map(|i| {
            let Some(s) = shown.get(table.value(i)).filter(|s| !version.is_null(i) && version.value(i) >= s.since) else { return Plan::default() };
            let older = s.until.is_none_or(|u| version.value(i) < u);
            if column.is_null(i) {
                return Plan { metric: true, all: true, older, ..Plan::default() }; // (the version's own row)
            }
            let st = stored_name(stored.filter(|a| a.is_valid(i)).map(|a| a.value(i)), column.value(i), &s.columns, &s.dropped);
            let now = s.columns.get(&st).cloned();
            Plan { metric: now.is_some(), all: now.is_some() || s.whole, older, name: now, stored: Some(st) }
        }).collect();
        let metric: BooleanArray = plan.iter().map(|p| Some(p.metric)).collect();
        let older: BooleanArray = plan.iter().filter(|p| p.metric).map(|p| Some(p.older)).collect();
        let all: BooleanArray = plan.iter().map(|p| Some(p.all)).collect();
        let names_now: StringArray = plan.iter().enumerate().map(|(i, p)| p.name.clone().or_else(|| column.is_valid(i).then(|| column.value(i).to_string()))).collect();
        let mut shown_columns = b.columns().to_vec();
        shown_columns[4] = Arc::new(names_now) as ArrayRef; // (a shown column's name now; a dropped column's is the one it had)
        let named = RecordBatch::try_new(schema.clone(), shown_columns)?;
        let stored_all: StringArray = plan.iter().map(|p| p.stored.clone()).collect();
        let mut kept_columns = b.columns().to_vec();
        kept_columns.push(Arc::new(stored_all));
        let kept_all = RecordBatch::try_new(anomalies_schema.clone(), kept_columns)?;
        batches.push((datafusion::arrow::compute::filter_record_batch(&named, &metric)?, older, datafusion::arrow::compute::filter_record_batch(&kept_all, &all)?));
    }
    Ok(batches)
}

/// The stored name a column row of a kept version is kept under: its own (`stored`), or for a row kept before stored names
/// (NULL), the stored name of the live column that has its name now (`columns`: stored name -> name now), else its name. Where
/// a dropped column had that name too (`dropped`: name -> stored name), as one dropped and added again before stored names were
/// kept, which of the two a row was of is unknown: it is the dropped one's, so the live one's history holds no row of the
/// other's (12-13 audit L4), and starts at its rows kept with stored names.
fn stored_name(stored: Option<&str>, name: &str, columns: &HashMap<String, String>, dropped: &HashMap<String, String>) -> String {
    match stored {
        Some(s) => s.to_string(),
        None => match dropped.get(name) {
            Some(s) => s.clone(),
            None => columns.iter().find(|(_, now)| now.as_str() == name).map_or_else(|| name.to_string(), |(s, _)| s.clone()),
        },
    }
}

/// The rows of each table `scope` may read that `wanted` names (None: every one), and of each, what the asker may read of
/// the versions the monitors' sweep kept (`Shown`).
async fn rows(lake: &Lake, scope: &Scope, wanted: Option<&HashSet<String>>) -> Result<(Vec<Row>, HashMap<String, Shown>)> {
    let me = crate::naming::lake_name(lake);
    let (mut rows, mut shown) = (vec![], HashMap::new());
    for o in Box::pin(crate::ddl::listed_named(lake, scope, wanted)).await? { // (boxed: a big future; only the tables named, when a filter names some)
        if o.lake != me || o.kind != "table" || o.filtered {
            continue; // (another lake's records are its own; a view keeps no files; a filtered one tells nothing)
        }
        let name = crate::text::join(&o.schema, &o.name);
        let Some(meta) = lake.cat.meta(&crate::store::table_key(&name)).await? else { continue };
        rows.extend(versions(&name, &meta, &sealed(lake, &meta).await?, o.shown.as_ref()));
        // (the kept rows it may read: its own and its columns', from when it was made to the oldest its record tells)
        let until = told(&meta).first().map(|&(c, _)| c as i64);
        let columns: HashMap<String, String> = meta.live().filter(|(_, c, _)| o.shown.as_ref().is_none_or(|s| s.contains(*c))).map(|(stored, c, _)| (stored.to_string(), c.to_string())).collect();
        let dropped = meta.list().columns.iter().filter(|c| c.dropped).map(|c| (c.name.clone(), c.stored_name().to_string())).collect();
        shown.insert(name, Shown { since: meta.stamped as i64, until, columns, dropped, whole: o.shown.is_none() });
    }
    Ok((rows, shown))
}

/// A table's sealed files: every manifest's (none while it has none).
pub(crate) async fn sealed(lake: &Lake, meta: &TableMeta) -> Result<Vec<DataFile>> {
    let mut all = vec![];
    if meta.sealed.is_some() {
        for m in crate::manifest::list(lake, meta).await? {
            all.extend(crate::manifest::files(lake, &m).await?);
        }
    }
    Ok(all)
}

/// The versions a table's record tells, oldest first: each moment whose files it can tell (`stamps::files_at`), with its time.
fn told(meta: &TableMeta) -> Vec<(u64, u64)> { meta.moments.iter().copied().filter(|&(c, _)| crate::stamps::files_at(meta, c).is_some()).collect() }

/// Each file's range of a column, parsed once for all the versions that hold it (by path and column).
type Ranges = HashMap<(String, String), Option<(ScalarValue, ScalarValue)>>;

/// A table's rows: each version its record tells, oldest first, else its files now.
fn versions(name: &str, meta: &TableMeta, sealed: &[DataFile], shown: Option<&std::collections::HashSet<String>>) -> Vec<Row> {
    let (told, mut ranges) = (told(meta), Ranges::new());
    match told.is_empty() {
        true => one(name, meta, None, &meta.files.iter().chain(sealed).map(Cow::Borrowed).collect::<Vec<_>>(), shown, &mut ranges),
        false => told.into_iter().flat_map(|v| at(name, meta, sealed, v, shown, &mut ranges)).collect(),
    }
}

/// The rows of the newest version a table's record tells (every column's), with its commit: what the monitors' sweep keeps.
pub(crate) fn newest(name: &str, meta: &TableMeta, sealed: &[DataFile]) -> Option<(u64, Vec<Row>)> {
    told(meta).last().map(|&v| (v.0, at(name, meta, sealed, v, None, &mut Ranges::new())))
}

/// A version's rows: the files it held then, each as it was then.
fn at(name: &str, meta: &TableMeta, sealed: &[DataFile], (c, ms): (u64, u64), shown: Option<&std::collections::HashSet<String>>, ranges: &mut Ranges) -> Vec<Row> {
    let mut files: Vec<Cow<'_, DataFile>> = crate::stamps::files_at(meta, c).into_iter().flatten().collect();
    files.extend(sealed.iter().filter(|f| crate::stamps::held_at(f, c)).map(|f| crate::stamps::as_of(f, c)));
    one(name, meta, Some((c, ms)), &files, shown, ranges)
}

/// One version's rows: the version's, then each column's it may read, in the table's order.
fn one(name: &str, meta: &TableMeta, version: Option<(u64, u64)>, files: &[Cow<'_, DataFile>], shown: Option<&std::collections::HashSet<String>>, ranges: &mut Ranges) -> Vec<Row> {
    let change = version.map(|(c, _)| match () {
        _ if meta.moved.contains(&c) => "rewrite", // (only rewrote files: a compaction, a merge)
        _ if meta.took.contains(&c) => "delete",   // (took rows out)
        _ => "write",
    });
    let at = |r: Row| Row { table: name.to_string(), version: version.map(|(c, _)| c as i64), at: version.map(|(_, ms)| ms as i64 * 1000), change, ..r };
    let mut rows = vec![at(Row {
        rows: Some(files.iter().map(|f| f.rows.saturating_sub(f.deleted) as i64).sum()),
        files: Some(files.len() as i64),
        bytes: Some(files.iter().map(|f| f.bytes as i64).sum()),
        ..Row::default()
    })];
    for (stored, column, dtype) in meta.live() {
        if shown.is_some_and(|s| !s.contains(column)) {
            continue; // (a column it may not read: not even its range)
        }
        let range = crate::answer::dtype(dtype).ok().filter(crate::manifest::orderable).map(|t| range(files, stored, &t, ranges));
        let (min, max) = range.flatten().map_or((None, None), |(lo, hi)| (crate::data_file::text(&lo), crate::data_file::text(&hi)));
        // (a file keeps which columns hold a NULL, not how many; one written before it kept them doesn't say)
        let has_nulls = files.iter().try_fold(false, |any, f| f.nulls.as_ref().map(|n| any || n.iter().any(|c| c == stored)));
        rows.push(at(Row { column: Some(column.to_string()), stored: Some(stored.to_string()), min, max, has_nulls, ..Row::default() }));
    }
    rows
}

/// The least and greatest of a column's values over `files`, as they keep them (a file that keeps none adds none). Each
/// file's range is read once (`ranges`: by path and column, as its statistics don't change from one version to the next).
fn range(files: &[Cow<'_, DataFile>], stored: &str, t: &DataType, ranges: &mut Ranges) -> Option<(ScalarValue, ScalarValue)> {
    files.iter().filter_map(|f| ranges.entry((f.path.clone(), stored.to_string())).or_insert_with(|| f.range(stored, t)).clone()).reduce(|(lo, hi), (l, h)| {
        let lo = if l.partial_cmp(&lo) == Some(std::cmp::Ordering::Less) { l } else { lo };
        let hi = if h.partial_cmp(&hi) == Some(std::cmp::Ordering::Greater) { h } else { hi };
        (lo, hi)
    })
}

/// Its columns, as `pondra$monitors` keeps them too.
pub(crate) fn columns() -> Vec<(String, String)> {
    use datafusion::arrow::datatypes::TimeUnit;
    let ts = crate::answer::type_name(&DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())));
    let (text, int) = (|n: &str| (n.to_string(), "Utf8".to_string()), |n: &str| (n.to_string(), "Int64".to_string()));
    vec![text("table_name"), int("version"), ("at".into(), ts), text("change"), text("column_name"), int("rows"), int("files"), int("bytes"), text("min"), text("max"),
         ("has_nulls".into(), crate::answer::type_name(&DataType::Boolean))]
}

/// The rows as one batch, in `columns()`' order. Every column is nullable, so the schema is the same for no rows as for
/// some (a table's provider takes its schema from an empty batch).
pub(crate) fn record_batch(rows: &[Row]) -> Result<RecordBatch> {
    let text = |f: &dyn Fn(&Row) -> Option<&str>| Arc::new(rows.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let int = |f: &dyn Fn(&Row) -> Option<i64>| Arc::new(rows.iter().map(f).collect::<Int64Array>()) as ArrayRef;
    Ok(RecordBatch::try_from_iter_with_nullable(vec![
        ("table_name", text(&|r| Some(r.table.as_str())), true),
        ("version", int(&|r| r.version), true),
        ("at", Arc::new(rows.iter().map(|r| r.at).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef, true),
        ("change", text(&|r| r.change), true),
        ("column_name", text(&|r| r.column.as_deref()), true),
        ("rows", int(&|r| r.rows), true),
        ("files", int(&|r| r.files), true),
        ("bytes", int(&|r| r.bytes), true),
        ("min", text(&|r| r.min.as_deref()), true),
        ("max", text(&|r| r.max.as_deref()), true),
        ("has_nulls", Arc::new(rows.iter().map(|r| r.has_nulls).collect::<BooleanArray>()) as ArrayRef, true),
    ])?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, rows: u64, since: u64, gone: u64, lo: i64, hi: i64, nulls: &[&str]) -> DataFile {
        let mut stats = crate::data_file::Stats::new();
        stats.insert("x".into(), (lo.to_string(), hi.to_string()));
        DataFile { path: path.into(), rows, bytes: rows * 10, since, gone, stats, nulls: Some(nulls.iter().map(|s| s.to_string()).collect()), ..Default::default() }
    }

    /// A column row kept before stored names (NULL) is the live column's of its name, unless a dropped column had that name
    /// too: then the dropped one's, as a row of either may be (12-13 audit L4). A row with its stored name is that one's.
    #[test]
    fn a_row_kept_before_stored_names_is_no_column_added_again_under_a_dropped_ones_name() {
        let live: HashMap<String, String> = [("c_2".to_string(), "c".to_string()), ("d".to_string(), "e".to_string())].into();
        let dropped: HashMap<String, String> = [("c".to_string(), "c".to_string())].into();
        assert_eq!(stored_name(None, "e", &live, &dropped), "d", "renamed: the live column of its name now");
        assert_eq!(stored_name(None, "c", &live, &dropped), "c", "dropped and added again: the dropped one's");
        assert_eq!(stored_name(None, "c", &live, &HashMap::new()), "c_2", "with none dropped: the live one's");
        assert_eq!(stored_name(Some("c_2"), "c", &live, &dropped), "c_2", "its own stored name");
        assert_eq!(stored_name(None, "gone", &live, &dropped), "gone", "else its name");
    }

    /// Each version its record tells: its files then (a file let go still counts for the versions that held it), their
    /// rows less those deleted, how it changed the table, and each column's range and NULLs; a column the asker may not
    /// read isn't there; a record from before stamps is its files now, with no version.
    #[test]
    fn each_version_says_what_its_files_held() {
        let mut meta = TableMeta::with_columns(vec![("x".into(), "Int64".into()), ("y".into(), "Utf8".into())]);
        let mut gone = file("a", 10, 1, 3, 1, 5, &[]);
        gone.deleted = 0;
        meta.files = vec![file("b", 20, 2, 0, 4, 9, &["x"]), file("c", 5, 3, 0, 0, 2, &[])];
        meta.replaced = vec![gone];
        (meta.stamped, meta.moments, meta.moved, meta.at) = (1, vec![(1, 1000), (2, 2000), (3, 3000)], vec![3], 3);
        let rows = versions("t", &meta, &[], None);
        let table: Vec<_> = rows.iter().filter(|r| r.column.is_none()).map(|r| (r.version, r.at, r.change, r.rows, r.files, r.bytes)).collect();
        assert_eq!(table, [(Some(1), Some(1_000_000), Some("write"), Some(10), Some(1), Some(100)), (Some(2), Some(2_000_000), Some("write"), Some(30), Some(2), Some(300)),
            (Some(3), Some(3_000_000), Some("rewrite"), Some(25), Some(2), Some(250))]);
        let x: Vec<_> = rows.iter().filter(|r| r.column.as_deref() == Some("x")).map(|r| (r.version, r.min.clone(), r.max.clone(), r.has_nulls)).collect();
        assert_eq!(x, [(Some(1), Some("1".into()), Some("5".into()), Some(false)), (Some(2), Some("1".into()), Some("9".into()), Some(true)), (Some(3), Some("0".into()), Some("9".into()), Some(true))]);
        assert!(rows.iter().any(|r| r.column.as_deref() == Some("y") && r.min.is_none()), "a column no file keeps a range of: none");
        let shown: std::collections::HashSet<String> = ["y".to_string()].into();
        assert!(versions("t", &meta, &[], Some(&shown)).iter().all(|r| r.column.as_deref() != Some("x")), "a column it may not read: no row");
        meta.stamped = 0;
        meta.moments.clear();
        let now: Vec<_> = versions("t", &meta, &[], None).iter().filter(|r| r.column.is_none()).map(|r| (r.version, r.rows, r.files)).collect();
        assert_eq!(now, [(None, Some(25), Some(2))], "not stamped: its files now, with no version");
    }

    /// The tables a filter names: `table_name = 'x'` (either side), `IN ('a', 'b')`; a NOT IN, or any other filter, names none.
    #[test]
    fn a_filter_names_the_tables_read() {
        use datafusion::prelude::{col, lit};
        let set = |v: &[&str]| Some(v.iter().map(|s| s.to_string()).collect::<HashSet<String>>());
        assert_eq!(named_tables(&col("table_name").eq(lit("t"))), set(&["t"]));
        assert_eq!(named_tables(&lit("t").eq(col("table_name"))), set(&["t"]));
        assert_eq!(named_tables(&col("table_name").in_list(vec![lit("a"), lit("b")], false)), set(&["a", "b"]));
        assert_eq!(named_tables(&col("table_name").in_list(vec![lit("a"), lit("b")], true)), None);
        assert_eq!(named_tables(&col("rows").gt(lit(5))), None);
    }
}
