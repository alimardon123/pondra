//! INSERT into other engines' tables (ADR-026), and into the tables this lake keeps in another format (I9d): into a table
//! attached `(TYPE delta | iceberg)`, the rows are written from the node that ran the statement as Parquet files in the
//! table's folder — its columns as the table names, types and numbers them, a file per partition — then the table's next
//! version is committed the way its format says (its part's `table_formats::Write`: `write_delta`, `write_iceberg`). Both
//! are put-if-absent: a writer that loses the race reads what won and tries the next version. A statement retried with its
//! job id is applied once (Delta's `txn`, an Iceberg snapshot's `pondra.job`). What a table needs of its writers that isn't
//! done here is refused by name. The engine's: the rows, the files and their fit; each format's commit is its part's, so a
//! build may leave a format out (step 16, the optional parts).
use crate::store::Lake;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{Array, RecordBatch, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::parquet::arrow::ArrowWriter;
use futures::StreamExt;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

const FILE_BYTES: usize = 128 << 20; // (a file this big is closed, and another started)

/// INSERT INTO `table` (a table of files: `ext_names::attached_table`; SQL names it `name`) the rows of `query`, into the
/// columns `names` lists (`INSERT INTO t (b, a) …`), or into each column in turn. `scope`: whom the query plans for (its
/// statement's asker).
pub async fn insert(lake: &Lake, table: &str, name: &str, names: Option<Vec<String>>, query: &str, job: &str, scope: &crate::rights::Scope) -> Result<Value> {
    let spec = crate::ext_names::spec(table).context("not another engine's table")?;
    crate::ext::check(lake, &spec, scope).await?; // (written by whoever may read it: a secret covering it, or the node's owner)
    crate::table_formats::may(name, &spec.format, crate::table_formats::Ability::Insert)?; // (refused in its format's words)
    let rows = Rows::Insert { name: name.to_string(), names, query: query.to_string() };
    (write_of(&spec.format)?.rows)(lake, &spec, rows, job, false, scope).await
}

/// The writer of a format's tables (its part's), or why this build has none: its part left out of this build, or a format
/// Pondra only reads (the formats it writes named from the registry).
fn write_of(format: &str) -> Result<&'static crate::table_formats::Write> {
    let Some(f) = crate::table_formats::named(format) else {
        return Err(crate::codes::coded("0A000", format!("this build writes no {format} table: {}", crate::codes::IN_THE_STANDARD_BUILD)));
    };
    f.write.ok_or_else(|| crate::codes::coded("0A000", format!("Pondra reads {format} tables and writes none: write to a table of {}", crate::table_formats::writers())))
}

/// The rows a write here takes: a query planned already (COPY … TO's), or an INSERT's, planned once its writer has read the
/// table's schema. A column list is placed in that schema (`rows_for`: the columns it leaves out are NULL, as the format
/// keeps no DEFAULT, and a NOT NULL one is refused by `Fit`), the one the rows are written by: read apart from it, a column
/// another engine moved or dropped in between would take another's values. A guest's INSERT, through the inbox, is placed
/// where it is sent (`write::run`, `columns`), planned for the INSERT's asker.
pub enum Rows {
    Planned(datafusion::prelude::DataFrame),
    Insert { name: String, names: Option<Vec<String>>, query: String },
    /// None: TRUNCATE's (an own table's snapshot of no files, I9d).
    Nothing,
}

impl Rows {
    /// The rows, as a query of the table's columns in its order (`columns`, as SQL names them).
    pub(crate) async fn frame(self, lake: &Lake, columns: &[String], scope: &crate::rights::Scope) -> Result<datafusion::prelude::DataFrame> {
        let (name, names, query) = match self {
            Rows::Planned(df) => return Ok(df),
            Rows::Nothing => bail!("no rows to plan: a TRUNCATE writes none"),
            Rows::Insert { name, names, query } => (name, names, query),
        };
        let query = match names {
            Some(names) => crate::rules::rows::rows_for(&name, columns, &names, &query, &|_| None, scope)?,
            None => query,
        };
        let query = crate::routines::expand(lake, &query, scope).await?;
        crate::engine::sql(&crate::query::session_for(lake, &query, "", None, scope).await?, &query).await
    }
}

/// The columns of another engine's table (`ext_names` spec `target`), as SQL names them, in the table's order: what a guest's
/// INSERT that names some of them fills the rest of with NULL (`write::run`'s column list), as its format keeps no DEFAULT.
pub async fn columns(lake: &Lake, target: &str, scope: &crate::rights::Scope) -> Result<Vec<String>> {
    let spec = crate::ext_names::spec(target).context("not another engine's table")?;
    crate::ext::check(lake, &spec, scope).await?; // (its columns are read by whoever may write it, as its rows are: `insert`)
    crate::table_formats::may(target, &spec.format, crate::table_formats::Ability::Insert)?;
    (write_of(&spec.format)?.columns)(lake, &spec, scope).await
}

/// `COPY … TO '<folder>' (FORMAT delta | iceberg)` (ADR-028): a table of that format there, made
/// if the folder holds none; one that is there takes APPEND (rows added) or OVERWRITE (its rows
/// replaced), as a folder of files does. Polars' `write_delta` and Spark's `format("delta")`. `job` names the commit, so a
/// try of the same statement again finds it and answers a duplicate (`query::frugally`'s retry).
#[allow(clippy::too_many_arguments)]
pub async fn copy_table(lake: &Lake, ctx: &datafusion::prelude::SessionContext, df: datafusion::prelude::DataFrame, to: &str, format: &str, append: bool, overwrite: bool, job: &str, scope: &crate::rights::Scope) -> Result<Value> {
    let write = write_of(format)?;
    let root = crate::ddl::full(to)?; // (a folder named relatively: from where the node runs; Iceberg's location is absolute)
    let root = root.as_str();
    let (store, dir) = crate::ext::store(lake, &format!("{root}/"), scope).await?;
    let there: Vec<object_store_df::ObjectMeta> = match futures::TryStreamExt::try_collect(store.list(Some(&dir))).await {
        Err(object_store_df::Error::NotFound { .. }) => vec![],
        r => r?,
    };
    let table = there.iter().any(|o| o.location.as_ref().contains(write.marker));
    match table {
        true => ensure!(append || overwrite, "COPY … TO {to}: a {format} table is there already: APPEND adds to it, OVERWRITE replaces its rows"),
        false => {
            ensure!(there.is_empty(), "COPY … TO {to}: the folder holds files that aren't a {format} table");
            let fields = crate::zones::kept(crate::query::run_schema(ctx, df.logical_plan())?.fields().to_vec(), crate::set::clock().as_deref());
            let columns: Vec<(String, String)> = fields.iter().map(|f| (f.name().clone(), crate::answer::type_name(&crate::answer::stored(f.data_type())))).collect(); // (the types as the query runs, not as the planner first typed them)
            let name = root.rsplit('/').next().unwrap_or("table");
            let made = (write.make)(lake, root, name, &columns, scope).await.with_context(|| format!("COPY … TO {to}"))?;
            ensure!(made, "COPY … TO {to}: another writer made a table there at the same time");
        }
    }
    let replace = table && overwrite;
    let spec = crate::ext_names::Spec { urls: vec![root.to_string()], format: format.into(), options: Default::default() };
    (write.rows)(lake, &spec, Rows::Planned(df), job, replace, scope).await
}

/// An own table's write (I9d): an INSERT's rows into `name` (the columns `names` lists), or none in place of its rows (`query`
/// None: TRUNCATE), as its next snapshot, through the writer of the format that keeps it (`table_formats::Write::own`). With
/// `base` (I9t: in a transaction, the metadata its last INSERT wrote), on top of that one, its pointer left where it is.
pub async fn own(app: &crate::app::App, name: &str, names: Option<Vec<String>>, query: Option<&str>, job: &str, scope: &crate::rights::Scope, base: Option<&str>) -> Result<Value> {
    let entry = app.lake.cat.meta(&crate::store::table_key(name)).await?.with_context(|| format!("no table {name}"))?;
    let Some(format) = entry.kept_by() else {
        return Err(crate::codes::coded("0A000", format!("{name}: not a table this lake keeps in another format")));
    };
    crate::table_formats::may(name, format, crate::table_formats::Ability::Insert)?; // (TRUNCATE too: its snapshot is this writer's replace, as COPY … TO's OVERWRITE)
    let own = write_of(format)?.own.ok_or_else(|| crate::codes::coded("0A000", format!("{name}: this build writes no table it keeps in {format}")))?;
    own(app, name, &entry, names, query, job, scope, base).await
}

/// A value as a Hive folder names it (Spark's escaping, spaces too).
pub(crate) fn hive_escape(v: &str) -> String {
    v.chars().map(|c| match c {
        '"' | '#' | '%' | '\'' | '*' | '/' | ':' | '=' | '?' | '\\' | '\x7f' | '{' | '[' | ']' | '^' | ' ' => format!("%{:02X}", c as u32),
        c if (c as u32) < 0x20 => format!("%{:02X}", c as u32),
        c => c.to_string(),
    }).collect()
}

// ---------------------------------------------------------------- the files

/// A partition's rows of a batch: its folder, the rows, its values (as the format records them).
pub struct Part {
    pub folder: String,
    pub rows: UInt32Array,
    pub values: Value,
}

/// A file written.
pub struct Written {
    pub path: String, // relative to the table's folder
    pub bytes: u64,
    pub rows: u64,
    pub values: Value,
    pub ranges: Vec<(String, (ScalarValue, ScalarValue))>, // columns' min and max (by the names in the file)
    pub nulls: Vec<(String, u64)>,
}

/// The rows as Parquet files under `root` (in `dir`, then each partition's folder): the columns
/// `keep` of each batch, as `schema`; files closed at `FILE_BYTES`.
pub async fn write_files(lake: &Lake, root: &str, dir: &str, df: datafusion::prelude::DataFrame, fit: &Fit, schema: SchemaRef, keep: &[usize], parts: &(dyn Fn(&RecordBatch) -> Result<Vec<Part>> + Send + Sync), scope: &crate::rights::Scope) -> Result<Vec<Written>> {
    use datafusion::parquet::basic::Compression;
    use datafusion::parquet::file::properties::WriterProperties;
    let props = || WriterProperties::builder().set_compression(Compression::SNAPPY).build(); // (read by every engine)
    let mut open: HashMap<String, (ArrowWriter<Vec<u8>>, u64, Value)> = HashMap::new();
    let mut out = vec![];
    let mut stream = df.execute_stream().await?;
    while let Some(b) = stream.next().await.transpose()? {
        let b = fit.fit(b)?; // (cast and checked before any of it is written)
        for p in parts(&b)? {
            let cols = keep.iter().map(|&i| Ok(datafusion::arrow::compute::take(b.column(i), &p.rows, None)?)).collect::<Result<Vec<_>>>()?;
            let piece = RecordBatch::try_new(schema.clone(), cols)?;
            let w = match open.entry(p.folder.clone()) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => e.insert((ArrowWriter::try_new_with_options(vec![], schema.clone(), crate::file_formats::parquet::plain(props()))?, 0, p.values)),
            };
            w.0.write(&piece)?;
            w.1 += piece.num_rows() as u64;
            if w.0.bytes_written() + w.0.in_progress_size() > FILE_BYTES {
                let (writer, rows, values) = open.remove(&p.folder).expect("open");
                out.push(finish(lake, root, &format!("{dir}{}", p.folder), writer, rows, values, &schema, scope).await?);
            }
        }
    }
    for (folder, (writer, rows, values)) in open {
        out.push(finish(lake, root, &format!("{dir}{folder}"), writer, rows, values, &schema, scope).await?);
    }
    Ok(out)
}

async fn finish(lake: &Lake, root: &str, folder: &str, w: ArrowWriter<Vec<u8>>, rows: u64, values: Value, schema: &SchemaRef, scope: &crate::rights::Scope) -> Result<Written> {
    use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
    let mut w = w;
    let footer = w.finish()?;
    let buf = std::mem::take(w.inner_mut()); // (finished: its buffer is the whole file)
    let md = datafusion::parquet::file::metadata::ParquetMetaData::new(footer.file_metadata().clone(), footer.row_groups().to_vec());
    let mut ranges = vec![];
    let mut nulls = vec![];
    for f in schema.fields() {
        if let Some(r) = crate::manifest::from_footer(&md, schema, f.name()).filter(|_| !f.data_type().is_floating()) {
            ranges.push((f.name().clone(), r));
        }
        if let Ok(c) = StatisticsConverter::try_new(f.name(), schema, md.file_metadata().schema_descr()) {
            if let Ok(n) = c.row_group_null_counts(md.row_groups().iter()) {
                nulls.push((f.name().clone(), n.iter().flatten().sum::<u64>()));
            }
        }
    }
    let path = format!("{folder}pondra-{}.parquet", uuid::Uuid::new_v4());
    let bytes = buf.len() as u64;
    ensure!(put_new(lake, &format!("{root}/{path}"), buf, scope).await?, "{root}/{path} is there already");
    Ok(Written { path, bytes, rows, values, ranges, nulls })
}

/// The table's columns, as a query's rows go into them by position. Each value is cast as a value written into a lake
/// table is (`fit::strict`, the one rule: Postgres's rounding and words, a bytea's text as Postgres reads it), and a NULL
/// in a column the table's format says is NOT NULL (Delta's `nullable: false`, Iceberg's `required`) is refused with 23502,
/// as a lake table refuses it. These are `rules::shape`'s steps for a table whose rules are its format's: it has no DEFAULT
/// (Delta's column defaults are a writer feature not written here, and Iceberg v2 has none) and no CHECK (a Delta table
/// with one is refused by name, `delta_writable`). An own table's rows also meet its held types and enum labels, as a lake
/// table's do (`rules` is its rules; `None` for another engine's table, which has none here).
pub struct Fit {
    target: SchemaRef,
    cast: Vec<DataType>, // (each column's type as SQL reads it: the target's, but for a mapped Delta table's struct names)
    not_null: Vec<Option<String>>, // (a NOT NULL column's name, as SQL names it)
    table: String,
    rules: Option<Arc<crate::rules::Table>>, // (an own table's: its held types and enum labels; another engine's table has none here)
    zone: Option<String>, // (its statement's session's, where it isn't UTC: a text for a TIMESTAMPTZ is read there, `zones::given_in`)
}

impl Fit {
    pub(crate) fn new(df: &datafusion::prelude::DataFrame, target: &[Field], cast: Vec<DataType>, not_null: Vec<Option<String>>, table: &str, rules: Option<Arc<crate::rules::Table>>) -> Result<Fit> {
        let have = df.schema().fields().len();
        ensure!(have == target.len(), "INSERT into {table}: the query gives {have} columns, the table has {} ({})", target.len(), target.iter().map(|f| f.name().as_str()).collect::<Vec<_>>().join(", "));
        Ok(Fit { target: Arc::new(Schema::new(target.to_vec())), cast, not_null, table: table.to_string(), rules, zone: crate::set::clock() })
    }

    pub(crate) fn fit(&self, b: RecordBatch) -> Result<RecordBatch> {
        let cast = |c: &datafusion::arrow::array::ArrayRef, t: &DataType| match &self.zone {
            Some(z) => crate::rules::fit::strict(&crate::zones::given_in(c, z, t)?, t),
            None => crate::rules::fit::strict(&crate::zones::in_utc(c, t)?, t),
        };
        let cols = b.columns().iter().zip(&self.cast).zip(self.target.fields()).map(|((c, t), f)| Ok(crate::answer::relabeled(&cast(c, t)?, f.data_type())?)).collect::<Result<Vec<_>>>()?;
        if let Some(name) = cols.iter().zip(&self.not_null).find_map(|(c, n)| n.as_ref().filter(|_| c.null_count() > 0)) {
            return Err(crate::codes::coded("23502", format!("{}: column {name} is NOT NULL, and a row gives it no value", self.table)));
        }
        let b = RecordBatch::try_new(self.target.clone(), cols)?;
        match &self.rules {
            // (an own table's rows meet its held types and enum labels as a lake table's do: `rules::logged`, 12-13 audit M1)
            Some(t) => crate::rules::logged(t, &self.table, b),
            None => Ok(b),
        }
    }
}

/// Write an object only if nothing is there: false if something is (another writer won).
pub async fn put_new(lake: &Lake, url: &str, body: Vec<u8>, scope: &crate::rights::Scope) -> Result<bool> {
    if let Some(path) = crate::ext::kept_path(lake, url) {
        // (an own table's file, I9d: the lake's own client writes the lake, create-only as `Lake::put` is: a name another writer
        // took first answers false, as the bucket's below does, and the writer redoes on top of it; L3's #1683 review)
        return match lake.put(&path, body).await {
            Ok(()) => Ok(true),
            Err(e) if matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. })) => Ok(false),
            Err(e) => Err(e.context(format!("writing {url}"))),
        };
    }
    let (store, path) = crate::ext::store(lake, url, scope).await?;
    let opts = object_store_df::PutOptions { mode: object_store_df::PutMode::Create, ..Default::default() };
    match store.put_opts(&path, body.into(), opts).await {
        Ok(_) => Ok(true),
        Err(object_store_df::Error::AlreadyExists { .. } | object_store_df::Error::Precondition { .. }) => Ok(false),
        Err(e) => Err(e).with_context(|| format!("writing {url}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Step 9's third meaning fix (designs/redesign/redesign.md, the write path): an INSERT into another engine's table
    /// refuses a row with a NULL in a column its format says is NOT NULL (Delta's `nullable: false`, Iceberg's `required`)
    /// with 23502, as a lake table refuses it, before any of the batch is written; a batch with none passes, its column
    /// held not null as the table's schema says.
    #[tokio::test]
    async fn a_null_in_a_column_its_format_holds_not_null_is_refused_23502() {
        let ctx = datafusion::prelude::SessionContext::new();
        let target = [Field::new("k", DataType::Int64, false), Field::new("v", DataType::Int64, true)];
        let fit_of = |df: &datafusion::prelude::DataFrame| Fit::new(df, &target, vec![DataType::Int64, DataType::Int64], vec![Some("k".into()), None], "other.t", None).unwrap();
        let df = ctx.sql("SELECT * FROM (VALUES (CAST(1 AS BIGINT), CAST(2 AS BIGINT)), (CAST(NULL AS BIGINT), CAST(3 AS BIGINT))) AS t(k, v)").await.unwrap();
        let fit = fit_of(&df);
        let batch = datafusion::arrow::compute::concat_batches(&df.schema().inner().clone(), &df.collect().await.unwrap()).unwrap();
        let e = fit.fit(batch).expect_err("a NULL k");
        assert_eq!((crate::codes::of(&e), crate::codes::words(&e)), ("23502", "other.t: column k is NOT NULL, and a row gives it no value".to_string()));
        let df = ctx.sql("SELECT * FROM (VALUES (CAST(1 AS BIGINT), CAST(NULL AS BIGINT))) AS t(k, v)").await.unwrap();
        let fit = fit_of(&df);
        let batch = datafusion::arrow::compute::concat_batches(&df.schema().inner().clone(), &df.collect().await.unwrap()).unwrap();
        let fitted = fit.fit(batch).expect("no NULL k: a NULL v is the table's to hold");
        assert!(!fitted.schema().field(0).is_nullable() && fitted.column(1).is_null(0), "{fitted:?}");
    }
}
