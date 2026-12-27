//! A lake's own files read with their lineage and deletes (`scan.rs` is the reader under them).
use crate::scan::{field, gone, key_of, statistics, url_of, ById, Delete, File, Files};
use anyhow::{Context, Result};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::execution::object_store::ObjectStoreUrl;
use std::sync::Arc;

/// A lake's files as another engine wrote them, recorded where they are (ADR-029 §1), read as
/// `schema` (stored names; the system columns too, if it has them): the table's columns matched by
/// field id (a stored column's place, as the table's Iceberg schema numbers them) or else by name;
/// the system columns from each file's lineage: `_row_id` its first id plus the row's place in the
/// file (Parquet's row number, right under skipped row groups and pages), `_version` and the times
/// its commit's. A file `cuts` names is read by its byte ranges there (`scan::cut`).
pub async fn adopted(lake: &crate::store::Lake, ctx: &datafusion::prelude::SessionContext, files: &[&crate::store::DataFile], meta: &crate::store::TableMeta, schema: &SchemaRef, cuts: Option<&Cuts>) -> Result<datafusion::prelude::DataFrame> {
    // (files that hold their rows' places beside files that are asked for them, in a table whose format was altered: read apart)
    let (held, asked): (Vec<_>, Vec<_>) = files.iter().copied().partition(|f| holds_places(f));
    match held.is_empty() || asked.is_empty() {
        true => adopted_in(lake, ctx, files, meta, schema, Pick::All, cuts).await,
        false => Ok(adopted_in(lake, ctx, &held, meta, schema, Pick::All, cuts).await?.union(adopted_in(lake, ctx, &asked, meta, schema, Pick::All, cuts).await?)?),
    }
}

/// Whether `f` holds its rows' places as a column (`file_formats::PLACE`): a bulk write's, in a format that doesn't number its rows.
fn holds_places(f: &crate::store::DataFile) -> bool { f.lineage.is_some_and(|l| l.ours) && crate::file_formats::of(f).is_ok_and(|format| !format.numbers()) }

/// The byte ranges a spread query's member reads of some files, by path (`scan::Ranges`).
type Cuts = std::collections::HashMap<String, Vec<(u64, u64)>>;

/// Which of a file's rows a read takes: all (but those deleted), a range of them, or those at
/// some places (by their place in the file, deleted or not).
#[derive(Clone)]
pub enum Pick {
    All,
    Range(u64, u64),
    At(Arc<Vec<u64>>),
}

impl Pick {
    fn of(&self) -> (Option<(u64, u64)>, Option<Arc<Vec<u64>>>) {
        match self {
            Pick::All => (None, None),
            Pick::Range(a, b) => (Some((*a, *b)), None),
            Pick::At(at) => (None, Some(at.clone())),
        }
    }
}

/// `adopted`, only the rows `pick` names of each file.
async fn adopted_in(lake: &crate::store::Lake, ctx: &datafusion::prelude::SessionContext, files: &[&crate::store::DataFile], meta: &crate::store::TableMeta, schema: &SchemaRef, pick: Pick, cuts: Option<&Cuts>) -> Result<datafusion::prelude::DataFrame> {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::prelude::{cast, ident};
    let first = files.first().context("no files")?;
    let url = url_of(&lake.full(&first.path))?;
    let store = ObjectStoreUrl::parse(&url[..url::Position::BeforePath])?;
    let (mut ids, mut mapping) = (std::collections::BTreeMap::new(), std::collections::HashMap::new());
    let list = meta.column_list();
    let own = list.all().iter().filter(|c| !crate::text::NAMES.contains(&c.stored.as_str()));
    for c in own.clone() {
        ids.insert(c.stored.clone(), c.id as i64); // (`iceberg::fields`)
        mapping.insert(c.stored.clone(), c.id as i64); // (Pondra's own files carry the stored name…)
    }
    for c in own {
        mapping.insert(c.name.clone(), c.id as i64); // (…others' the name SQL knows, which wins)
    }
    let held = holds_places(first).then(|| field(crate::file_formats::PLACE, DataType::Int64));
    let row = held.is_none().then(|| crate::file_formats::place(crate::file_formats::PLACE));
    let file_schema = Arc::new(Schema::new(schema.fields().iter().filter(|f| ids.contains_key(f.name())).cloned().chain(held).collect::<Vec<_>>())); // (the ids go to `ById`)
    let time = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    const SAID: [&str; 3] = ["\u{1}first", "\u{1}version", "\u{1}at"]; // (what its lineage says, by names as `PLACE`'s)
    let [first_id, version, at] = SAID;
    let partition = vec![field(first_id, DataType::Int64), field(version, DataType::Int64), field(at, time.clone())];
    let mut out = vec![];
    for (f, deleted) in files.iter().zip(lake_gone(lake, ctx, files).await?) {
        let l = f.lineage.context("a file without lineage")?;
        let values = vec![ScalarValue::Int64(Some(l.first)), ScalarValue::Int64(Some(l.version as i64)), ScalarValue::TimestampMicrosecond(Some(l.ms as i64 * 1000), Some("UTC".into()))];
        let stats = Arc::new(statistics(f, f.rows, true, deleted.as_ref().map_or(0, |d| d.len()), true, &file_schema));
        let (range, only) = pick.of();
        out.push(File { key: key_of(&lake.full(&f.path), &url)?, size: f.bytes, rows: f.rows, partition: values, deleted, range, only, bytes: None, stats, modified: None, format: crate::file_formats::of(f)?, groups: f.split_offsets.clone(), words: f.words.clone() });
    }
    let adapter = Some(Arc::new(ById { ids, mapping: crate::scan::Mapping { columns: mapping, ..Default::default() }, nested: Default::default() }) as _);
    let out = Files { store, file_schema, partition, files: out, adapter, row };
    let out = match cuts {
        Some(cuts) => crate::scan::cut(out, files, cuts),
        None => out,
    };
    let df = ctx.read_table(Arc::new(out))?;
    Ok(df.select(schema.fields().iter().map(|f| match f.name().as_str() {
        crate::text::ROW_ID => (ident(first_id) + ident(crate::file_formats::PLACE)).alias(f.name()),
        crate::text::VERSION => ident(version).alias(f.name()),
        crate::text::CREATED | crate::text::UPDATED => ident(at).alias(f.name()),
        n => cast(ident(n), f.data_type().clone()).alias(n),
    }).collect::<Vec<_>>())?)
}

/// One of a lake's own files as `schema` (stored names), each row with its place in the file
/// (`file_formats::PLACE`), the rows deleted by position skipped unread.
pub async fn placed(lake: &crate::store::Lake, ctx: &datafusion::prelude::SessionContext, f: &crate::store::DataFile, schema: &SchemaRef) -> Result<datafusion::prelude::DataFrame> {
    let url = url_of(&lake.full(&f.path))?;
    let store = ObjectStoreUrl::parse(&url[..url::Position::BeforePath])?;
    let deleted = lake_gone(lake, ctx, &[f]).await?.pop().flatten();
    let stats = Arc::new(statistics(f, f.rows, true, deleted.as_ref().map_or(0, |d| d.len()), true, schema));
    let file = File { key: key_of(&lake.full(&f.path), &url)?, size: f.bytes, rows: f.rows, partition: vec![], deleted, range: None, only: None, bytes: None, stats, modified: None, format: crate::file_formats::of(f)?, groups: f.split_offsets.clone(), words: f.words.clone() };
    let row = crate::file_formats::place(crate::file_formats::PLACE); // (its places: a format that doesn't number its rows is refused, naming it)
    Ok(ctx.read_table(Arc::new(Files { store, file_schema: schema.clone(), partition: vec![], files: vec![file], adapter: None, row: Some(row) }))?)
}

/// A lake's own files that hold their rows' system columns, some of their rows deleted by
/// position (`DataFile::deletes`), read as `schema` (stored names): those rows skipped unread.
pub async fn with_deletes(lake: &crate::store::Lake, ctx: &datafusion::prelude::SessionContext, files: &[&crate::store::DataFile], schema: &SchemaRef) -> Result<datafusion::prelude::DataFrame> {
    let first = files.first().context("no files")?;
    let url = url_of(&lake.full(&first.path))?;
    let store = ObjectStoreUrl::parse(&url[..url::Position::BeforePath])?;
    let mut out = vec![];
    for (f, deleted) in files.iter().zip(lake_gone(lake, ctx, files).await?) {
        let stats = Arc::new(statistics(f, f.rows, true, deleted.as_ref().map_or(0, |d| d.len()), true, schema));
        out.push(File { key: key_of(&lake.full(&f.path), &url)?, size: f.bytes, rows: f.rows, partition: vec![], deleted, range: None, only: None, bytes: None, stats, modified: None, format: crate::file_formats::of(f)?, groups: f.split_offsets.clone(), words: f.words.clone() });
    }
    Ok(ctx.read_table(Arc::new(Files { store, file_schema: schema.clone(), partition: vec![], files: out, adapter: None, row: None }))?)
}

/// A lake's files' deleted rows (positions), from their deletes (whose paths are in the lake).
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn lake_gone<'a>(lake: &'a crate::store::Lake, ctx: &'a datafusion::prelude::SessionContext, files: &'a [&'a crate::store::DataFile]) -> futures::future::BoxFuture<'a, Result<Vec<Option<Arc<Vec<u64>>>>>> {
    Box::pin(lake_gone_body(lake, ctx, files))
}

/// `lake_gone`'s body, as its box polls it.
async fn lake_gone_body(lake: &crate::store::Lake, ctx: &datafusion::prelude::SessionContext, files: &[&crate::store::DataFile]) -> Result<Vec<Option<Arc<Vec<u64>>>>> {
    let full = |d: &Delete| match d {
        Delete::Positions { path, file, rows, bytes } => Delete::Positions { path: lake.full(path), file: file.clone(), rows: *rows, bytes: *bytes },
        Delete::Blob { path, offset, size } => Delete::Blob { path: lake.full(path), offset: *offset, size: *size },
        Delete::Vector { path, offset, size } => Delete::Vector { path: lake.full(path), offset: *offset, size: *size },
        d => d.clone(),
    };
    gone(ctx, &files.iter().map(|f| f.deletes.iter().map(full).collect()).collect::<Vec<_>>()).await
}

/// Rows `from..to` (by their place) of one of a lake's own files, as `schema` (stored names, the
/// system columns too): from its lineage (`adopted`), or from the file itself. What the log's
/// readers read of a file commit, a piece at a time (a Kafka fetch of a big one).
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub fn file_rows<'a>(lake: &'a crate::store::Lake, ctx: &'a datafusion::prelude::SessionContext, f: &'a crate::store::DataFile, meta: &'a crate::store::TableMeta, schema: &'a SchemaRef, pick: Pick) -> futures::future::BoxFuture<'a, Result<datafusion::prelude::DataFrame>> {
    Box::pin(file_rows_body(lake, ctx, f, meta, schema, pick))
}

/// `file_rows`'s body, as its box polls it.
async fn file_rows_body(lake: &crate::store::Lake, ctx: &datafusion::prelude::SessionContext, f: &crate::store::DataFile, meta: &crate::store::TableMeta, schema: &SchemaRef, pick: Pick) -> Result<datafusion::prelude::DataFrame> {
    let f = &crate::store::DataFile { deletes: vec![], ..f.clone() }; // (rows by their place: deleted since or not)
    if f.lineage.is_some() {
        return adopted_in(lake, ctx, &[f], meta, schema, pick, None).await;
    }
    let url = url_of(&lake.full(&f.path))?;
    let store = ObjectStoreUrl::parse(&url[..url::Position::BeforePath])?;
    let stats = Arc::new(datafusion::common::Statistics::new_unknown(schema));
    let (range, only) = pick.of();
    let file = File { key: key_of(&lake.full(&f.path), &url)?, size: f.bytes, rows: f.rows, partition: vec![], deleted: None, range, only, bytes: None, stats, modified: None, format: crate::file_formats::of(f)?, groups: f.split_offsets.clone(), words: f.words.clone() };
    Ok(ctx.read_table(Arc::new(Files { store, file_schema: schema.clone(), partition: vec![], files: vec![file], adapter: None, row: None }))?)
}

/// A lake's file's deleted rows (positions, sorted), from its deletes.
pub async fn deleted_rows(lake: &crate::store::Lake, f: &crate::store::DataFile) -> Result<Vec<u64>> {
    let gone = lake_gone(lake, &lake.session(), &[f]).await?;
    Ok(gone.into_iter().flatten().next().map(|g| g.to_vec()).unwrap_or_default())
}
