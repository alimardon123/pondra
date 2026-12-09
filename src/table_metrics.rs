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
use crate::bounds::Ranged;
use crate::data_file::DataFile;
use crate::rights::Scope;
use crate::store::{Lake, TableMeta};
use anyhow::Result;
use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use std::borrow::Cow;
use std::sync::Arc;

/// Does `sql` name `pondra.table_metrics`?
pub(crate) fn mentioned(sql: &str) -> bool { crate::find::names(sql, "pondra", "table_metrics") }

/// One row: a version's (`column` None), or one of its columns'.
#[derive(Default)]
struct Row {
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

/// `pondra.table_metrics` as `scope` may read it.
pub(crate) async fn table(lake: &Lake, scope: &Scope) -> Result<Arc<dyn TableProvider>> {
    let me = crate::naming::lake_name(lake);
    let mut rows = vec![];
    for o in Box::pin(crate::ddl::listed_for(lake, scope)).await? { // (boxed: a big future)
        if o.lake != me || o.kind != "table" || o.filtered {
            continue; // (another lake's records are its own; a view keeps no files; a filtered one tells nothing)
        }
        let name = crate::text::join(&o.schema, &o.name);
        let Some(meta) = lake.cat.meta(&crate::store::table_key(&name)).await? else { continue };
        let sealed = match meta.sealed.is_some() {
            true => {
                let mut all = vec![];
                for m in crate::manifest::list(lake, &meta).await? {
                    all.extend(crate::manifest::files(lake, &m).await?);
                }
                all
            }
            false => vec![],
        };
        rows.extend(versions(&name, &meta, &sealed, o.shown.as_ref()));
    }
    batch(&rows)
}

/// A table's rows: each version its record tells, oldest first, else its files now.
fn versions(name: &str, meta: &TableMeta, sealed: &[DataFile], shown: Option<&std::collections::HashSet<String>>) -> Vec<Row> {
    let told: Vec<(u64, u64)> = meta.moments.iter().copied().filter(|&(c, _)| crate::stamps::files_at(meta, c).is_some()).collect();
    let mut rows = vec![];
    if told.is_empty() {
        let files: Vec<Cow<'_, DataFile>> = meta.files.iter().chain(sealed).map(Cow::Borrowed).collect();
        rows.extend(one(name, meta, None, &files, shown));
    }
    for (c, ms) in told {
        let mut files: Vec<Cow<'_, DataFile>> = crate::stamps::files_at(meta, c).into_iter().flatten().collect();
        files.extend(sealed.iter().filter(|f| crate::stamps::held_at(f, c)).map(|f| crate::stamps::as_of(f, c)));
        rows.extend(one(name, meta, Some((c, ms)), &files, shown));
    }
    rows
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

fn batch(rows: &[Row]) -> Result<Arc<dyn TableProvider>> {
    let text = |f: &dyn Fn(&Row) -> Option<&str>| Arc::new(rows.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let int = |f: &dyn Fn(&Row) -> Option<i64>| Arc::new(rows.iter().map(f).collect::<Int64Array>()) as ArrayRef;
    let batch = RecordBatch::try_from_iter(vec![
        ("table_name", text(&|r| Some(r.table.as_str()))),
        ("version", int(&|r| r.version)),
        ("at", Arc::new(rows.iter().map(|r| r.at).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef),
        ("change", text(&|r| r.change)),
        ("column_name", text(&|r| r.column.as_deref())),
        ("rows", int(&|r| r.rows)),
        ("files", int(&|r| r.files)),
        ("bytes", int(&|r| r.bytes)),
        ("min", text(&|r| r.min.as_deref())),
        ("max", text(&|r| r.max.as_deref())),
        ("has_nulls", Arc::new(rows.iter().map(|r| r.has_nulls).collect::<BooleanArray>()) as ArrayRef),
    ])?;
    Ok(Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?))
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
