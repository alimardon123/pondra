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
use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use std::borrow::Cow;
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
    rows: Option<i64>,
    files: Option<i64>,
    bytes: Option<i64>,
    min: Option<String>,
    max: Option<String>,
    has_nulls: Option<bool>,
}

/// `pondra.table_metrics` as `scope` may read it: the versions each table's record tells, and before them the ones the
/// monitors' sweep kept (`kept`: `pondra$monitors` as `query::table_view` reads it, when it is there).
pub(crate) async fn table(lake: &Lake, ctx: &SessionContext, kept: Option<Arc<dyn TableProvider>>, scope: &Scope) -> Result<Arc<dyn TableProvider>> {
    Ok(Box::pin(read(lake, ctx, kept, scope)).await?.0)
}

/// `table`'s, and beside it every kept row `scope` may read, the ones the record tells too (None: none kept), with the
/// oldest version its table's record tells (`until`): `pondra.anomalies` reads the columns each kept version had.
pub(crate) async fn read(lake: &Lake, ctx: &SessionContext, kept: Option<Arc<dyn TableProvider>>, scope: &Scope) -> Result<(Arc<dyn TableProvider>, Option<Arc<dyn TableProvider>>)> {
    let me = crate::naming::lake_name(lake);
    let (mut rows, mut shown) = (vec![], vec![]);
    for o in Box::pin(crate::ddl::listed_for(lake, scope)).await? { // (boxed: a big future)
        if o.lake != me || o.kind != "table" || o.filtered {
            continue; // (another lake's records are its own; a view keeps no files; a filtered one tells nothing)
        }
        let name = crate::text::join(&o.schema, &o.name);
        let Some(meta) = lake.cat.meta(&crate::store::table_key(&name)).await? else { continue };
        rows.extend(versions(&name, &meta, &sealed(lake, &meta).await?, o.shown.as_ref()));
        // (the kept rows it may read: its own and its columns', from when it was made to the oldest its record tells)
        let until = told(&meta).first().map(|&(c, _)| c as i64);
        let columns = meta.live().map(|(_, c, _)| c).filter(|c| o.shown.as_ref().is_none_or(|s| s.contains(*c)));
        shown.extend(std::iter::once("").chain(columns).map(|c| (name.clone(), c.to_string(), meta.stamped as i64, until)));
    }
    let told = Arc::new(MemTable::try_new(crate::answer::schema(&columns())?, vec![vec![batch(&rows)?]])?);
    let Some(kept) = kept else { return Ok((told, None)) };
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
        datafusion::arrow::datatypes::Field::new("table_name", datafusion::arrow::datatypes::DataType::Utf8, false),
        datafusion::arrow::datatypes::Field::new("column_name", datafusion::arrow::datatypes::DataType::Utf8, false),
        datafusion::arrow::datatypes::Field::new("since", datafusion::arrow::datatypes::DataType::Int64, false),
        datafusion::arrow::datatypes::Field::new("until", datafusion::arrow::datatypes::DataType::Int64, true),
    ]));
    let shown = RecordBatch::try_new(schema.clone(), vec![
        Arc::new(shown.iter().map(|s| Some(s.0.as_str())).collect::<StringArray>()) as ArrayRef,
        Arc::new(shown.iter().map(|s| Some(s.1.as_str())).collect::<StringArray>()),
        Arc::new(shown.iter().map(|s| Some(s.2)).collect::<Int64Array>()),
        Arc::new(shown.iter().map(|s| s.3).collect::<Int64Array>()),
    ])?;
    let aux = SessionContext::new_with_state(ctx.state());
    // (its catalog is the query's: a query naming pondra.table_metrics and pondra.anomalies reads this twice, each view
    // planned against its own tables, so the names are made again)
    for name in ["__told", "__kept", "__shown", "__shown_kept"] {
        aux.deregister_table(name)?;
    }
    aux.register_table("__told", told)?;
    aux.register_table("__kept", kept)?;
    aux.register_table("__shown", Arc::new(MemTable::try_new(schema, vec![vec![shown]])?))?;
    let names = |of: &str| columns().iter().map(|(c, _)| format!("{of}\"{c}\"")).collect::<Vec<_>>().join(", ");
    let shown = format!("SELECT {}, s.until FROM __kept k JOIN __shown s ON k.table_name = s.table_name AND coalesce(k.column_name, '') = s.column_name WHERE k.fact IS NULL AND k.version >= s.since", names("k."));
    let shown = crate::engine::sql(&aux, &shown).await?.into_view();
    aux.register_table("__shown_kept", shown.clone())?;
    let sql = format!("SELECT * FROM __told UNION ALL SELECT {} FROM __shown_kept WHERE until IS NULL OR version < until", names(""));
    Ok((crate::engine::sql(&aux, &sql).await?.into_view(), Some(shown)))
}

/// A table's sealed files: every manifest's (none while it has none).
pub(crate) async fn sealed(lake: &Lake, meta: &TableMeta) -> Result<Vec<DataFile>> {
    let mut all = vec![];
    for m in crate::manifest::list(lake, meta).await? {
        all.extend(crate::manifest::files(lake, &m).await?);
    }
    Ok(all)
}

/// The versions a table's record tells, oldest first: each moment whose files it can tell (`stamps::files_at`), with its time.
fn told(meta: &TableMeta) -> Vec<(u64, u64)> { meta.moments.iter().copied().filter(|&(c, _)| crate::stamps::files_at(meta, c).is_some()).collect() }

/// A table's rows: each version its record tells, oldest first, else its files now.
fn versions(name: &str, meta: &TableMeta, sealed: &[DataFile], shown: Option<&std::collections::HashSet<String>>) -> Vec<Row> {
    let told = told(meta);
    match told.is_empty() {
        true => one(name, meta, None, &meta.files.iter().chain(sealed).map(Cow::Borrowed).collect::<Vec<_>>(), shown),
        false => told.into_iter().flat_map(|v| at(name, meta, sealed, v, shown)).collect(),
    }
}

/// The rows of the newest version a table's record tells (every column's), with its commit: what the monitors' sweep keeps.
pub(crate) fn newest(name: &str, meta: &TableMeta, sealed: &[DataFile]) -> Option<(u64, Vec<Row>)> { told(meta).last().map(|&v| (v.0, at(name, meta, sealed, v, None))) }

/// A version's rows: the files it held then, each as it was then.
fn at(name: &str, meta: &TableMeta, sealed: &[DataFile], (c, ms): (u64, u64), shown: Option<&std::collections::HashSet<String>>) -> Vec<Row> {
    let mut files: Vec<Cow<'_, DataFile>> = crate::stamps::files_at(meta, c).into_iter().flatten().collect();
    files.extend(sealed.iter().filter(|f| crate::stamps::held_at(f, c)).map(|f| crate::stamps::as_of(f, c)));
    one(name, meta, Some((c, ms)), &files, shown)
}

/// One version's rows: the version's, then each column's it may read, in the table's order.
fn one(name: &str, meta: &TableMeta, version: Option<(u64, u64)>, files: &[Cow<'_, DataFile>], shown: Option<&std::collections::HashSet<String>>) -> Vec<Row> {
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
        let range = crate::answer::dtype(dtype).ok().filter(crate::manifest::orderable).map(|t| range(files, stored, &t));
        let (min, max) = range.flatten().map_or((None, None), |(lo, hi)| (crate::data_file::text(&lo), crate::data_file::text(&hi)));
        // (a file keeps which columns hold a NULL, not how many; one written before it kept them doesn't say)
        let has_nulls = files.iter().try_fold(false, |any, f| f.nulls.as_ref().map(|n| any || n.iter().any(|c| c == stored)));
        rows.push(at(Row { column: Some(column.to_string()), min, max, has_nulls, ..Row::default() }));
    }
    rows
}

/// The least and greatest of a column's values over `files`, as they keep them (a file that keeps none adds none).
fn range(files: &[Cow<'_, DataFile>], stored: &str, t: &datafusion::arrow::datatypes::DataType) -> Option<(ScalarValue, ScalarValue)> {
    files.iter().filter_map(|f| f.range(stored, t)).reduce(|(lo, hi), (l, h)| {
        let lo = if l.partial_cmp(&lo) == Some(std::cmp::Ordering::Less) { l } else { lo };
        let hi = if h.partial_cmp(&hi) == Some(std::cmp::Ordering::Greater) { h } else { hi };
        (lo, hi)
    })
}

/// Its columns, as `pondra$monitors` keeps them too.
pub(crate) fn columns() -> Vec<(String, String)> {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    let ts = crate::answer::type_name(&DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())));
    let (text, int) = (|n: &str| (n.to_string(), "Utf8".to_string()), |n: &str| (n.to_string(), "Int64".to_string()));
    vec![text("table_name"), int("version"), ("at".into(), ts), text("change"), text("column_name"), int("rows"), int("files"), int("bytes"), text("min"), text("max"),
         ("has_nulls".into(), crate::answer::type_name(&DataType::Boolean))]
}

pub(crate) fn batch(rows: &[Row]) -> Result<RecordBatch> {
    let text = |f: &dyn Fn(&Row) -> Option<&str>| Arc::new(rows.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let int = |f: &dyn Fn(&Row) -> Option<i64>| Arc::new(rows.iter().map(f).collect::<Int64Array>()) as ArrayRef;
    Ok(RecordBatch::try_new(crate::answer::schema(&columns())?, vec![
        text(&|r| Some(r.table.as_str())),
        int(&|r| r.version),
        Arc::new(rows.iter().map(|r| r.at).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef,
        text(&|r| r.change),
        text(&|r| r.column.as_deref()),
        int(&|r| r.rows),
        int(&|r| r.files),
        int(&|r| r.bytes),
        text(&|r| r.min.as_deref()),
        text(&|r| r.max.as_deref()),
        Arc::new(rows.iter().map(|r| r.has_nulls).collect::<BooleanArray>()) as ArrayRef,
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
}
