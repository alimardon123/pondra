//! `COPY … TO` (ADR-026): a query's rows written outside the lake — one file, a folder of files,
//! Hive-style folders by `PARTITION_BY`, or a Kafka topic. A folder written from a big table is
//! written by every node at once, each its own share's files (`spmd::copy`): nothing crosses
//! between the nodes but how many rows each wrote.
use crate::ext::{covering, list, owner, register, uncovered};
use crate::ext_names::{compression_in, compression_named, compression_of, format_of, name_options, scheme, NULL_FOLDER};
use crate::log::{forget_producers, now_ms};
use crate::app::App;
use crate::store::{json, producer_key, table_key, Lake, TableMeta, QUIET};
use crate::file_numbers::LACKS;
use crate::file_refusals::Unread;
use crate::write::Stmt;
use std::sync::Arc;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::Statistics;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::write::demux::DemuxedStreamReceiver;
use datafusion::datasource::file_format::write::{orchestration::spawn_writer_tasks_and_join, BatchSerializer};
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::datasource::physical_plan::{FileScanConfig, FileSink, FileSinkConfig, FileSource};
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::object_store::{ObjectMeta, ObjectStore};
use datafusion::physical_expr::LexRequirement;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use datafusion::prelude::DataFrame;
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const KNOWN: &[&str] = &["format", "partition_by", "header", "delimiter", "delim", "sep", "compression", "row_group_size", "overwrite", "append", "overwrite_or_ignore", "key"];

/// The options of a COPY's own, whatever its format: how the files are named and put.
const COPYING: &[&str] = &["format", "partition_by", "overwrite", "append", "overwrite_or_ignore"];

/// Where a COPY writes, and how, checked once: every node writing a share of it writes alike.
#[derive(Serialize, Deserialize, Clone)]
pub struct Target {
    pub to: String,
    pub format: String,
    pub partition: Vec<String>,
    pub options: BTreeMap<String, String>,
    /// What the names of its files begin with, in a folder: this try's own, on every node that writes a share of it
    /// (`Named`), so a try that failed is taken away whole (`undo`), and no other statement's files with it.
    #[serde(default)]
    pub tag: String,
}

/// A new try's `Target::tag`.
fn tag() -> String { format!("{}_", &uuid::Uuid::new_v4().simple().to_string()[..12]) }

impl Target {
    /// A folder of files (a name ending in `/`, or folders by value), not one file.
    pub fn folder(&self) -> bool { self.to.ends_with('/') || !self.partition.is_empty() }
}

/// `COPY … TO` a file or folder outside the lake: Parquet, CSV, JSON lines, Arrow or an installed extension's format
/// (`ext_format`), by `FORMAT` or the name's extension. A name ending in `/` is a folder of files; otherwise one file, replaced if it
/// is there. A folder that holds files already takes `OVERWRITE` (replace them) or `APPEND`
/// (DuckDB's). With the secret covering it (an admin's statement anyway: `rights::may_write`), or, on
/// the node's machine, from its owner. `over`: the cluster's members it may spread over, `me` among them.
pub async fn copy_to(lake: &Lake, query: &str, to: &str, options: &BTreeMap<String, String>, over: &crate::spmd::Over, me: &str, scope: &crate::rights::Scope) -> Result<serde_json::Value> {
    let formats = crate::ext_names::installed_formats(lake).await?; // (the file formats installed extensions add, their options and endings: step 15-6)
    let theirs = |k: &str| formats.iter().any(|f| f.options.iter().any(|o| o == k));
    if let Some(k) = options.iter().find(|(k, v)| !KNOWN.contains(&k.as_str()) && writer(k, v).is_none() && !theirs(k)) {
        bail!(crate::codes::coded("22023", format!("COPY … TO has no option {}: {} (or DataFusion's writers' own: 'format.data_page_row_count_limit', …)", k.0, KNOWN.join(", "))));
    }
    let on = |k: &str| options.get(k).is_some_and(|v| !v.eq_ignore_ascii_case("false"));
    let lakes: Vec<String> = std::iter::once(lake.url.clone()).chain(lake.attached.read().unwrap().iter().map(|(_, o)| o.url.clone())).collect();
    let full = crate::ddl::full(to).unwrap_or_else(|_| to.to_string());
    if let Some(l) = lakes.iter().find(|l| full.trim_end_matches('/') == l.as_str() || full.starts_with(&format!("{l}/"))) {
        bail!(crate::codes::coded("22023", format!("COPY … TO {to}: that's inside the lake at {l}, whose files are its own (write beside it, or INSERT into a table)")));
    }
    if !owner() && crate::lake_files::relative("", to).is_some() {
        bail!(crate::codes::coded("42501", format!("COPY … TO {to}: a client's relative name is a file of the lake's own (PUT /files/…), which COPY doesn't write: write to a bucket (s3://, gs://, az://), or PUT the file")));
    }
    let remote = !crate::ext::on_disk(to);
    match remote {
        false => ensure!(owner(), crate::codes::coded("42501", format!("COPY … TO {to}: a path on the server's own disk, which a client writes only through a node it started itself (the `pondra` shell, `pondra sql`, `connect()` of a lake): write it there, or to a bucket (s3://, gs://, az://)"))),
        true => {
            if !owner() {
                crate::ext::in_its_folder(to)?;
            }
            match crate::connections::named_in(to) {
                Some(_) => crate::ext::through(to, "WRITE", scope)?, // ('@drop/out/': the connection's, which lends its secret)
                None => ensure!(owner() || covering(&list(lake).await?, to, scope).is_some(), crate::codes::coded("42501", uncovered(to))),
            }
            register(lake, to, scope).await?;
        }
    }
    let query = crate::routines::expand(lake, query, scope).await?; // (the files, macros and FROM-first queries it reads)
    if let Some(copy_to) = crate::ext::sink(to) {
        let df = crate::engine::sql(&crate::query::session_for(lake, &query, "", None, scope).await?, &query).await?;
        return copy_to(lake, df, to, options, scope).await; // (rows as records: a topic's; not retried, as records sent are sent)
    }
    ensure!(!options.contains_key("key"), crate::codes::coded("22023", "KEY is a Kafka topic's (COPY … TO 'kafka://brokers/topic')"));
    let (format, named) = match options.get("format") {
        Some(f) => (f.to_lowercase(), BTreeMap::new()),
        None => format_of(to.trim_end_matches('/'), &formats).with_context(|| format!("COPY … TO {to}: which FORMAT? (parquet, csv, json, delta, iceberg, or a format an installed extension adds)"))?,
    };
    if crate::table_formats::is(&format) {
        crate::table_formats::may(to.trim_end_matches('/'), &format, crate::table_formats::Ability::CopyTo)?; // (11-14 audit L8)
        ensure!(!options.contains_key("partition_by"), crate::codes::coded("0A000", format!("COPY … TO as {format}: PARTITION_BY (a partitioned {format} table): not yet")));
        let ctx = crate::query::session_for(lake, &query, "", None, scope).await?;
        let (append, overwrite) = (on("append"), on("overwrite"));
        // (one job for both tries: a first try the memory watch stopped while its commit was in flight may have committed, and
        // its retry then finds that commit by the job and answers it a duplicate, rather than appending the rows again)
        let job = uuid::Uuid::new_v4().to_string();
        return crate::query::frugally(&lake.node, &ctx, |ctx| {
            let (query, format, job) = (&query, &format, &job);
            async move {
                let df = crate::engine::sql(&ctx, query).await?;
                // (a new table's first version is put before its rows, so a try that failed left an empty table: its retry adds to it)
                crate::write_outside::copy_table(lake, &ctx, df, to, format, append || crate::query::retrying(), overwrite, job, scope).await
            }
        }).await; // (a table, not files: ADR-028)
    }
    let added = formats.iter().find(|f| f.name == format); // (an extension's: its own options, and its files as they are)
    ensure!(["parquet", "csv", "json", "arrow"].contains(&format.as_str()) || added.is_some(), crate::codes::coded("22023", format!("COPY … TO as {format}: parquet, csv, json, arrow, delta, iceberg, or a format an installed extension adds")));
    let text = matches!(format.as_str(), "csv" | "json"); // (the formats a compression is written in as well as Parquet)
    match added {
        Some(a) => {
            if let Some(k) = options.keys().find(|k| !COPYING.contains(&k.as_str()) && !a.options.contains(k)) {
                bail!(crate::codes::coded("22023", format!("COPY … TO as {format}: {k} isn't {format}'s option ({})", a.options.join(", "))));
            }
            ensure!(options.contains_key("format") || compression_of(to).is_none(), crate::codes::coded("22023", format!("COPY … TO {to}: {format} files are written as they are, not compressed: name the file without its compression's ending")));
        }
        None => {
            ensure!(format == "parquet" || !options.contains_key("row_group_size") && (text || !options.contains_key("compression")), "COPY … TO as {format}: COMPRESSION and ROW_GROUP_SIZE are Parquet's (CSV and JSON take COMPRESSION gzip, zstd, bzip2 or xz)");
            if let Some((k, _)) = options.iter().find(|(k, v)| !KNOWN.contains(&k.as_str()) && writer(k, v) != Some(format.as_str())) {
                bail!(crate::codes::coded("22023", format!("COPY … TO as {format}: {k} isn't {format}'s option")));
            }
        }
    }
    // A CSV or JSON file is compressed as COMPRESSION says, or as the name's ending says (`out.csv.gz`). Named here, before a
    // folder that holds files is emptied, so a name the writer can't take is refused with the folder as it was.
    let mut options = options.clone();
    // (a name ending .tsv is read by tabs (`format_of`), so its file is written by them, unless the statement names a delimiter)
    if let Some(tab) = named.get("delim").filter(|_| !to.ends_with('/') && !["partition_by", "delimiter", "delim", "sep"].iter().any(|k| options.contains_key(*k))) {
        options.insert("delim".into(), tab.clone());
    }
    if text {
        if let Some(c) = options.get("compression").cloned().or_else(|| compression_of(to).map(String::from)) {
            compression_named(&c)?;
            options.insert("compression".into(), c);
        }
    }
    let partition: Vec<String> = options.get("partition_by").map(|p| crate::text::names(p)).unwrap_or_default();
    let target = Target { to: crate::ext_names::target(to)?, format, partition, options, tag: tag() };
    ensure!(target.folder() || !on("append"), crate::codes::coded("0A000", format!("COPY … TO {to} (APPEND): a single file is written whole; write COPY … TO 'folder/' (APPEND), which adds a file to those there")));
    let mut stopped: Vec<String> = vec![]; // (the tags of the tries that failed)
    if target.folder() {
        // What is there: kept and added to, replaced, or a mistake (Spark's and DuckDB's default).
        let there = listed(lake, &target.to).await?;
        if !there.is_empty() && !on("append") && !on("overwrite_or_ignore") {
            ensure!(on("overwrite"), crate::codes::coded("55000", format!("COPY … TO {to}: the folder holds files already: OVERWRITE replaces them, APPEND adds to them")));
            delete(lake, &target.to, there).await?;
        }
        // A folder from a big table, on remote storage: every node writes its own share's files. Not for a scope with
        // grants, which is planned here only (`App::here_only_for`): a node plans its share as the node's own work, which
        // reads every row and column (step 6 piece 5: before role options let a user export).
        if remote && scope.whole() {
            match crate::spmd::copy(lake, over, me, &query, &target, scope).await {
                Ok(Some(rows)) => return Ok(serde_json::json!({"copied": rows, "to": to})),
                Ok(None) => {}
                Err(e) => {
                    // What the nodes wrote goes, and this node writes it all, unless one of them may be writing still.
                    undo(lake, &target.to, std::slice::from_ref(&target.tag)).await?;
                    if crate::codes::of(&e) == "40003" {
                        return Err(e);
                    }
                    eprintln!("COPY … TO {to} across the nodes failed, writing it from here: {e:#}");
                    stopped.push(target.tag.clone());
                }
            }
        }
    }
    let ctx = crate::query::session_for(lake, &query, "", None, scope).await?; // (made once: a try that runs out of memory retries on a copy of it)
    crate::ext_names::formats_into(lake, &ctx, &target.format).await?; // (an extension's format: its part, for `write`)
    let tries = std::sync::Mutex::new(stopped); // (each try's tag as it starts: the last one's files stay)
    let rows = crate::query::frugally(&lake.node, &ctx, |ctx| {
        let (query, tries, target) = (&query, &tries, Target { tag: tag(), ..target.clone() });
        async move {
            let failed = {
                let mut tries = tries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                tries.push(target.tag.clone());
                tries[..tries.len() - 1].to_vec()
            };
            if target.folder() {
                undo(lake, &target.to, &failed).await?; // (what a try before it wrote goes)
            }
            write(crate::engine::sql(&ctx, query).await?, &target).await
        }
    }).await?;
    // A file of a try that failed that landed after its undo goes too (audit 11-02 L2: its rows were there twice).
    let mut failed = tries.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner);
    failed.pop();
    if target.folder() {
        undo(lake, &target.to, &failed).await?;
    }
    Ok(serde_json::json!({"copied": rows, "to": to}))
}

/// Deletes the files under `to` that tries of a statement which failed wrote, by their tags (`Target::tag`). By name, never by
/// what the folder held before: a file another COPY put there meanwhile is its own (12-22 hunt D4: two at once into one
/// folder, and the one that ran again took the other's files with it).
async fn undo(lake: &Lake, to: &str, tags: &[String]) -> Result<()> {
    if tags.is_empty() {
        return Ok(());
    }
    let written = listed(lake, to).await?.into_iter().filter(|p| p.filename().is_some_and(|f| tags.iter().any(|t| f.starts_with(t.as_str())))).collect();
    delete(lake, to, written).await
}

/// The files under a folder (none if it isn't there).
async fn listed(lake: &Lake, to: &str) -> Result<Vec<object_store_df::path::Path>> {
    let url = ListingTableUrl::parse(to)?;
    let store = lake.rt.object_store(url.object_store())?;
    match store.list(Some(url.prefix())).map_ok(|o| o.location).try_collect().await {
        Err(object_store_df::Error::NotFound { .. }) => Ok(vec![]),
        r => Ok(r?),
    }
}

async fn delete(lake: &Lake, to: &str, files: Vec<object_store_df::path::Path>) -> Result<()> {
    let store = lake.rt.object_store(ListingTableUrl::parse(to)?.object_store())?;
    store.delete_stream(futures::stream::iter(files.into_iter().map(Ok)).boxed()).try_collect::<Vec<_>>().await?;
    Ok(())
}

/// Which of DataFusion's writers takes this option (`data_page_row_count_limit`, `quote_style`,
/// `content_defined_chunking.enabled`, …): "parquet", "csv" or "json".
fn writer(k: &str, v: &str) -> Option<&'static str> {
    use datafusion::config::{ConfigField, CsvOptions, JsonOptions, TableParquetOptions};
    fn takes<T: ConfigField + Default>(k: &str, v: &str) -> bool { T::default().set(k, v).is_ok() }
    [("parquet", takes::<TableParquetOptions>(k, v)), ("csv", takes::<CsvOptions>(k, v)), ("json", takes::<JsonOptions>(k, v))].into_iter().find(|w| w.1).map(|w| w.0)
}

/// DataFusion's own options for the format's writer, as given.
fn own<T: datafusion::config::ConfigField>(mut o: T, format: &str, options: &BTreeMap<String, String>) -> Result<T> {
    for (k, v) in options.iter().filter(|(k, _)| !KNOWN.contains(&k.as_str())) {
        ensure!(writer(k, v) == Some(format), crate::codes::coded("22023", format!("COPY … TO as {format}: {k} isn't {format}'s option")));
        o.set(k, v)?;
    }
    Ok(o)
}

/// `df`, whose writes name each file they put with `tag` before the name DataFusion gives it (`{random}_{n}.{extension}`).
fn named(df: DataFrame, tag: &str) -> Result<DataFrame> {
    let (state, plan) = df.into_parts();
    let rt = state.runtime_env();
    let stores = Named { inner: rt.object_store_registry.clone(), tag: tag.into() };
    let rt = datafusion::execution::runtime_env::RuntimeEnv { object_store_registry: Arc::new(stores), ..rt.as_ref().clone() };
    Ok(DataFrame::new(datafusion::execution::SessionStateBuilder::new_from_existing(state).with_runtime_env(Arc::new(rt)).build(), plan))
}

/// The stores of a statement whose files are put under names of its own, and each of its stores (`named`): reads go through
/// as they are.
#[derive(Debug)]
struct Named<T: ?Sized> {
    tag: String,
    inner: Arc<T>,
}

impl<T: ?Sized> Named<T> {
    // (its folder as it is: made again from its text, `Path::from` would escape `city=Z%C3%BCrich`'s own escapes)
    fn name(&self, at: &object_store_df::path::Path) -> object_store_df::path::Path {
        at.parent().unwrap_or_default().join(format!("{}{}", self.tag, at.filename().unwrap_or_default()))
    }
}

impl datafusion::execution::object_store::ObjectStoreRegistry for Named<dyn datafusion::execution::object_store::ObjectStoreRegistry> {
    fn register_store(&self, url: &url::Url, store: Arc<dyn object_store_df::ObjectStore>) -> Option<Arc<dyn object_store_df::ObjectStore>> { self.inner.register_store(url, store) }
    fn deregister_store(&self, url: &url::Url) -> datafusion::common::Result<Arc<dyn object_store_df::ObjectStore>> { self.inner.deregister_store(url) }
    fn get_store(&self, url: &url::Url) -> datafusion::common::Result<Arc<dyn object_store_df::ObjectStore>> { Ok(Arc::new(Named { inner: self.inner.get_store(url)?, tag: self.tag.clone() })) }
}

impl std::fmt::Display for Named<dyn object_store_df::ObjectStore> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}", self.inner) }
}

#[async_trait::async_trait]
impl object_store_df::ObjectStore for Named<dyn object_store_df::ObjectStore> {
    async fn put_opts(&self, at: &object_store_df::path::Path, payload: object_store_df::PutPayload, options: object_store_df::PutOptions) -> object_store_df::Result<object_store_df::PutResult> { self.inner.put_opts(&self.name(at), payload, options).await }
    async fn put_multipart_opts(&self, at: &object_store_df::path::Path, options: object_store_df::PutMultipartOptions) -> object_store_df::Result<Box<dyn object_store_df::MultipartUpload>> { self.inner.put_multipart_opts(&self.name(at), options).await }
    async fn get_opts(&self, at: &object_store_df::path::Path, options: object_store_df::GetOptions) -> object_store_df::Result<object_store_df::GetResult> { self.inner.get_opts(at, options).await }
    async fn get_ranges(&self, at: &object_store_df::path::Path, ranges: &[std::ops::Range<u64>]) -> object_store_df::Result<Vec<bytes::Bytes>> { self.inner.get_ranges(at, ranges).await }
    fn delete_stream(&self, at: futures::stream::BoxStream<'static, object_store_df::Result<object_store_df::path::Path>>) -> futures::stream::BoxStream<'static, object_store_df::Result<object_store_df::path::Path>> { self.inner.delete_stream(at) }
    fn list(&self, under: Option<&object_store_df::path::Path>) -> futures::stream::BoxStream<'static, object_store_df::Result<object_store_df::ObjectMeta>> { self.inner.list(under) }
    async fn list_with_delimiter(&self, under: Option<&object_store_df::path::Path>) -> object_store_df::Result<object_store_df::ListResult> { self.inner.list_with_delimiter(under).await }
    async fn copy_opts(&self, from: &object_store_df::path::Path, to: &object_store_df::path::Path, options: object_store_df::CopyOptions) -> object_store_df::Result<()> { self.inner.copy_opts(from, to, options).await }
}

/// A query's rows written to the target, from this node: how many.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub fn write<'a>(df: DataFrame, t: &'a Target) -> futures::future::BoxFuture<'a, Result<u64>> {
    Box::pin(write_body(df, t))
}

/// `write`'s body, as its box polls it.
async fn write_body(mut df: DataFrame, t: &Target) -> Result<u64> {
    if t.folder() && !t.tag.is_empty() {
        df = named(df, &t.tag)?;
    }
    let options = &t.options;
    if !t.partition.is_empty() {
        // A folder a value, as text; NULL's folder as Hive and Spark name it (DataFusion's is empty).
        use datafusion::prelude::{cast, coalesce, ident, lit};
        let names: Vec<String> = df.schema().fields().iter().map(|f| f.name().clone()).collect();
        if let Some(c) = t.partition.iter().find(|c| !names.contains(c)) {
            bail!(crate::codes::coded("42703", format!("PARTITION_BY {c}: no such column ({})", names.join(", "))));
        }
        let text = |c: &String| coalesce(vec![cast(ident(c), datafusion::arrow::datatypes::DataType::Utf8), lit(NULL_FOLDER)]).alias(c);
        df = df.select(names.iter().map(|c| if t.partition.contains(c) { text(c) } else { ident(c) }).collect::<Vec<_>>())?;
    }
    let out = match t.format.as_str() {
        "parquet" => {
            let write = DataFrameWriteOptions::new().with_single_file_output(!t.folder()).with_partition_by(t.partition.clone());
            let df = as_parquet(df)?;
            let mut parquet = own(datafusion::common::config::TableParquetOptions::default(), "parquet", options)?;
            if let Some(c) = options.get("compression") {
                let level = regex::Regex::new(r"^(zstd|gzip|brotli)\(\d+\)$").expect("a regex");
                parquet.global.compression = Some(match c.to_lowercase().as_str() {
                    "zstd" => "zstd(3)".into(),
                    "gzip" => "gzip(6)".into(),
                    "brotli" => "brotli(4)".into(),
                    c @ ("snappy" | "lz4" | "lz4_raw" | "uncompressed") => c.into(),
                    c if level.is_match(c) => c.into(), // (DataFusion's: a level)
                    c => bail!(crate::codes::coded("22023", format!("COMPRESSION {c}: snappy, zstd, gzip, brotli, lz4 or uncompressed (zstd(1…22), gzip(0…9), brotli(0…11) at a level)"))),
                });
            }
            if let Some(n) = options.get("row_group_size") {
                parquet.global.max_row_group_size = n.parse().context("ROW_GROUP_SIZE is a number of rows")?;
            }
            df.write_parquet(&t.to, write, Some(parquet)).await?
        }
        "json" => {
            let mut json = own(datafusion::common::config::JsonOptions::default(), "json", options)?;
            json.compression = compression_in(options)?;
            let level = json.compression_level;
            let of = Arc::new(datafusion::datasource::file_format::json::JsonFormat::default().with_options(json));
            write_as(df, Arc::new(TextFormat { of, rows: Rows::Json, level }), &t.to, !t.folder(), t.partition.clone()).await?
        }
        "csv" => {
            let header = options.get("header").is_none_or(|h| !h.eq_ignore_ascii_case("false"));
            let mut csv = own(datafusion::common::config::CsvOptions::default(), "csv", options)?.with_has_header(header);
            csv.compression = compression_in(options)?;
            if let Some(d) = options.get("delimiter").or(options.get("delim")).or(options.get("sep")) {
                csv = csv.with_delimiter(d.bytes().next().filter(|_| d.len() == 1).context("DELIMITER is one character")?);
            }
            // (the rows as an answer's are written, unless the statement gives DataFusion's CSV options: those are arrow-csv's)
            let ours = options.keys().all(|k| KNOWN.contains(&k.as_str()) || k == "compression_level");
            let rows = match ours {
                true => Rows::Csv { header, delimiter: csv.delimiter },
                false => Rows::Theirs(Box::new(datafusion::common::file_options::csv_writer::CsvWriterOptions::try_from(&csv)?.writer_options)),
            };
            let level = csv.compression_level;
            let of = Arc::new(datafusion::datasource::file_format::csv::CsvFormat::default().with_options(csv));
            write_as(df, Arc::new(TextFormat { of, rows, level }), &t.to, !t.folder(), t.partition.clone()).await?
        }
        "arrow" => {
            // (Arrow's file format, as DataFrame's write_json writes JSON)
            use datafusion::datasource::file_format::{arrow::ArrowFormatFactory, format_as_file_type};
            let single = std::collections::HashMap::from([("single_file_output".to_string(), (!t.folder()).to_string())]);
            let (state, plan) = df.into_parts();
            let plan = datafusion::logical_expr::LogicalPlanBuilder::copy_to(plan, t.to.clone(), format_as_file_type(std::sync::Arc::new(ArrowFormatFactory::new())), single, t.partition.clone())?.build()?;
            DataFrame::new(state, plan).collect().await?
        }
        // (an installed extension's format, which `copy_to` put in the session: DataFusion's COPY, through the part)
        f if df.task_ctx().session_config().get_extension::<crate::ext_names::Formats>().is_some_and(|a| a.0.contains_key(f)) => {
            let (state, plan) = df.into_parts();
            let spec = crate::table_record::Spec { urls: vec![], format: f.to_string(), options: options.clone() };
            let format = crate::ext_names::file_format(&spec, &state)?;
            write_as(DataFrame::new(state, plan), format, &t.to, !t.folder(), t.partition.clone()).await?
        }
        f => bail!(crate::codes::coded("22023", format!("COPY … TO as {f}: parquet, csv, json, arrow, or a format an installed extension adds"))),
    };
    use datafusion::arrow::array::AsArray;
    Ok(out.iter().map(|b| b.column(0).as_primitive::<datafusion::arrow::datatypes::UInt64Type>().iter().flatten().sum::<u64>()).sum())
}

/// `df` with each column a Parquet file can't say as its text: an interval (`answer::storable_type`), and a type whose storage isn't text (an
/// INET's 17 bytes, which no other reader knows). Nearly every query has none, and is as it was.
fn as_parquet(df: DataFrame) -> Result<DataFrame> {
    use datafusion::prelude::{cast, Expr};
    let kept = |f: &datafusion::arrow::datatypes::FieldRef| match crate::column_types::show_of(f).is_some() && !f.data_type().is_nested() {
        true => DataType::Utf8,
        false => crate::answer::storable_type(f.data_type()),
    };
    if df.schema().fields().iter().all(|f| kept(f) == *f.data_type()) {
        return Ok(df);
    }
    let columns: Vec<Expr> = df.schema().iter().map(|(table, f)| match kept(f) {
        t if t == *f.data_type() => Expr::from((table, f)),
        t => cast(Expr::from((table, f)), t).alias(f.name()),
    }).collect();
    Ok(df.select(columns)?)
}

/// A query's rows written to `to` in a format a session makes (an installed extension's: `ext_names::file_format`, made for
/// the write's options, or `TextFormat`), by DataFusion's COPY: one file, or a folder of them (`single`: false), in `partition` folders by value. Its
/// answer: how many rows, as the built-in formats' COPY gives it.
async fn write_as(df: DataFrame, format: Arc<dyn datafusion::datasource::file_format::FileFormat>, to: &str, single: bool, partition: Vec<String>) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
    let (state, plan) = df.into_parts();
    let single = std::collections::HashMap::from([("single_file_output".to_string(), single.to_string())]);
    let plan = datafusion::logical_expr::LogicalPlanBuilder::copy_to(plan, to.to_string(), datafusion::datasource::file_format::format_as_file_type(Arc::new(Factory(format))), single, partition)?.build()?;
    Ok(DataFrame::new(state, plan).collect().await?)
}

/// The write's format for DataFusion's COPY, made already (its options are the write's).
#[derive(Debug)]
struct Factory(Arc<dyn datafusion::datasource::file_format::FileFormat>);

impl datafusion::common::GetExt for Factory {
    fn get_ext(&self) -> String { self.0.get_ext() }
}

impl datafusion::datasource::file_format::FileFormatFactory for Factory {
    fn create(&self, _: &dyn datafusion::catalog::Session, _: &std::collections::HashMap<String, String>) -> datafusion::error::Result<Arc<dyn datafusion::datasource::file_format::FileFormat>> { Ok(self.0.clone()) }

    fn default(&self) -> Arc<dyn datafusion::datasource::file_format::FileFormat> { self.0.clone() }
}

/// How COPY writes the rows of a CSV or JSON file: as an answer's are written (`answer::json_file`, `answer::csv_rows`), or by arrow-csv with
/// its own options, where the statement gives one (QUOTE_STYLE, DATE_FORMAT, NULL_VALUE, …).
#[derive(Clone, Debug)]
enum Rows {
    Json,
    Csv { header: bool, delimiter: u8 },
    Theirs(Box<datafusion::arrow::csv::WriterBuilder>),
}

impl Rows {
    /// A batch's bytes, `first` in its file or not.
    fn written(&self, b: &RecordBatch, first: bool) -> Result<Vec<u8>> {
        use crate::answer::Written;
        let mut out = vec![];
        match self {
            Rows::Json => out = crate::answer::json_file(b)?,
            Rows::Csv { header, delimiter } => crate::answer::csv_rows(b, *delimiter, *header && first, &mut out)?,
            Rows::Theirs(w) => {
                let formats = [w.date_format(), w.datetime_format(), w.timestamp_format(), w.timestamp_tz_format()];
                let to = if formats.iter().any(|f| f.is_some()) { Written::Formatted } else { Written::Text };
                (**w).clone().with_header(w.header() && first).build(&mut out).write(crate::answer::csv_columns(b, to)?.as_ref())?
            }
        }
        Ok(out)
    }
}

impl BatchSerializer for Rows {
    fn serialize(&self, b: RecordBatch, first: bool) -> datafusion::error::Result<bytes::Bytes> { Ok(self.written(&b, first).map_err(crate::codes::for_datafusion)?.into()) }
}

/// DataFusion's CSV or JSON format (`of`: its files' names and compression), with a sink that writes its rows as `rows` says
/// (DataFusion's own writers are not used: they write an empty string and a NULL alike, bytes as bare hex, and a JSON NaN as null).
#[derive(Debug)]
struct TextFormat {
    of: Arc<dyn FileFormat>,
    rows: Rows,
    level: Option<u32>,
}

#[async_trait::async_trait]
impl FileFormat for TextFormat {
    fn get_ext(&self) -> String { self.of.get_ext() }

    fn get_ext_with_compression(&self, c: &FileCompressionType) -> datafusion::error::Result<String> { self.of.get_ext_with_compression(c) }

    fn compression_type(&self) -> Option<FileCompressionType> { self.of.compression_type() }

    async fn infer_schema(&self, state: &dyn Session, store: &Arc<dyn ObjectStore>, objects: &[ObjectMeta]) -> datafusion::error::Result<SchemaRef> { self.of.infer_schema(state, store, objects).await }

    async fn infer_stats(&self, state: &dyn Session, store: &Arc<dyn ObjectStore>, table_schema: SchemaRef, object: &ObjectMeta) -> datafusion::error::Result<Statistics> { self.of.infer_stats(state, store, table_schema, object).await }

    async fn create_physical_plan(&self, state: &dyn Session, conf: FileScanConfig) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> { self.of.create_physical_plan(state, conf).await }

    async fn create_writer_physical_plan(&self, input: Arc<dyn ExecutionPlan>, _: &dyn Session, config: FileSinkConfig, order: Option<LexRequirement>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let compression = self.of.compression_type().unwrap_or(FileCompressionType::UNCOMPRESSED);
        Ok(Arc::new(DataSinkExec::new(input, Arc::new(TextSink { rows: self.rows.clone(), compression, level: self.level, config }), order)))
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> { self.of.file_source(table_schema) }
}

/// A CSV or JSON file's sink: each batch's bytes from `rows`, compressed as `compression` says.
#[derive(Debug)]
struct TextSink {
    rows: Rows,
    compression: FileCompressionType,
    level: Option<u32>,
    config: FileSinkConfig,
}

impl DisplayAs for TextSink {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "text to {}", self.config.original_url) }
}

#[async_trait::async_trait]
impl DataSink for TextSink {
    fn schema(&self) -> &SchemaRef { self.config.output_schema() }

    async fn write_all(&self, data: SendableRecordBatchStream, context: &Arc<TaskContext>) -> datafusion::error::Result<u64> { FileSink::write_all(self, data, context).await }
}

#[async_trait::async_trait]
impl FileSink for TextSink {
    fn config(&self) -> &FileSinkConfig { &self.config }

    async fn spawn_writer_tasks_and_join(&self, context: &Arc<TaskContext>, demux: SpawnedTask<datafusion::error::Result<()>>, files: DemuxedStreamReceiver, store: Arc<dyn ObjectStore>) -> datafusion::error::Result<u64> {
        spawn_writer_tasks_and_join(context, Arc::new(self.rows.clone()), self.compression, self.level, store, demux, files).await // (the free function: DataFusion's own sinks call it so)
    }
}

// ---------------------------------------------------------------- COPY INTO: each file loaded once

/// Where `COPY INTO` reads from: a path (a file, a glob, a folder of the format's files), or a query
/// with one file reference in it, run once for each file that reference lists.
pub enum Source {
    Path(String),
    Query(String),
}

/// The options `COPY INTO` takes: the reader's own (`read_*`'s names) and FORCE.
const LOAD_KNOWN: &[&str] = &["format", "header", "delim", "sep", "delimiter", "quote", "escape", "comment", "new_line", "all_varchar", "newlines_in_values", "compression", "force"];

/// How long a file's load record is kept (a named job's mark, `store::retention_ms`), and so how old a file may be and
/// still be loaded again without FORCE: a file last changed before this window is skipped, as its record may be gone.
pub(crate) use crate::store::retention_ms;

/// A file loaded into a table, as its job names it (`load:` and this JSON). The folder, not the
/// table's name, so that renames, swaps and UNDROP keep the loads with the rows they made; `since` says
/// which of the tables the folder has had (`TableMeta::loads_since`: a CREATE OR REPLACE TABLE's is another);
/// `run` is set by FORCE, so that the job's mark doesn't dedupe the load.
#[derive(Serialize, Deserialize)]
pub struct Load {
    pub folder: String,
    pub file: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
}

/// The record of a file loaded: `ld/{folder}/{sha256 of the file}`, written in the commit that
/// records its rows (`adopt::file`). `job` is the job mark it was loaded by (`p/job:{job}`).
#[derive(Serialize, Deserialize, Clone)]
pub struct Entry {
    pub file: String,
    pub version: String,
    pub rows: u64,
    pub at: u64,
    pub job: String,
}

/// `COPY INTO t FROM 's3://b/x/*.csv' (FORMAT csv, HEADER true)`: every file under the path, glob or
/// folder (or the one file reference of `FROM (SELECT … FROM '…')`) that this table hasn't loaded in
/// that version. Each file is one bulk INSERT whose job names the table's folder, the file and its
/// version, so a retry, a second statement at once or a failover loads it once (`write::on_node_as`).
/// Its record is written in the commit that records its rows (`adopt::file`, `entries`).
///
/// A file loaded is skipped when its record has the same version, or when it was last changed
/// before the retention window and the table is older than that too (its record may be gone: the
/// answer's notice says so); FORCE true loads every file again. A file
/// column the table lacks is refused by name; a table column the file lacks is NULL or its DEFAULT,
/// as INSERT does it. Refused: a view, a keyed table, a table of another lake.
///
/// A CSV file is read as `read_csv` reads it: a line `\.` is data, as DuckDB and Postgres 18 read a file (the end
/// marker is COPY FROM STDIN's); a blank line is no row (Postgres and DuckDB read one as a NULL in a one-column file);
/// a file with no rows loads nothing. Such a file is listed in the answer with 0 rows, and nothing is recorded for it:
/// each later run lists it again with 0 rows, FORCE changes nothing, and `pondra.loads` doesn't show it. A CSV's columns
/// and a JSON file's keys are read as the table's types (`read_as`, `json_as`), as Postgres's COPY reads each value: `007`
/// stays `007`, `2.5` into an integer is refused, where the file's own inferred type would round it, and a DECIMAL keeps
/// its digits. A CSV's times are read a value at a time where the file's own type would move one: a time that names no zone is
/// the session's in a TIMESTAMPTZ, and one that names its zone is the time it writes in a TIMESTAMP. A value that won't go into
/// its column is refused with Postgres's words and SQLSTATE (`casts::into`, `file_refusals`).
///
/// Invariant 337: a file is loaded into a table once a version (`copy::copy_into`, `adopt::file`):
/// its load is a bulk INSERT whose job names the table's folder, the file and its version, so a
/// retry, a second statement at once or a failover records it once; its record (`ld/{folder}/`)
/// is written after the commit that records its rows, follows the rows' folder through renames,
/// swaps and drops, and goes with its job mark after the retention window, when a file older than
/// that isn't loaded again unless FORCE. `harness.py loads`.
///
/// Small files that read alike are loaded together (ADR-159, `Loading::together`): read by one plan with a part for each, and recorded in one
/// commit with each file's mark and record.
pub async fn copy_into(app: &App, table: &str, from: &Source, options: &BTreeMap<String, String>, by: &crate::auth::Principal) -> Result<serde_json::Value> {
    let lake = &app.lake;
    if let Some(k) = options.keys().find(|k| !LOAD_KNOWN.contains(&k.as_str())) {
        bail!(crate::codes::coded("22023", format!("COPY INTO has no option {k}: {} (the reader's options, as read_csv takes them)", LOAD_KNOWN.join(", "))));
    }
    let force = options.get("force").is_some_and(|v| !v.eq_ignore_ascii_case("false"));
    // (a temporary table stands over the lake's of its name, and what is recorded of a file is the lake's table's)
    ensure!(!crate::temp::tabled(table), crate::codes::coded("0A000", format!("COPY INTO {table}: {table} is a temporary table, and COPY INTO keeps which files a table of the lake has: INSERT INTO {table} SELECT * FROM '…'")));
    let (other, name) = crate::ddl::resolve(lake, table).await?;
    ensure!(other.is_none(), crate::codes::coded("0A000", format!("COPY INTO {table}: a table of an attached lake is loaded by that lake's own node")));
    let Some(meta) = lake.cat.get::<TableMeta>(&table_key(&name)).await? else {
        let view = lake.cat.get::<serde_json::Value>(&crate::views::view_key(&name)).await?.is_some() // (a materialized view)
            || lake.cat.get::<serde_json::Value>(&crate::ddl::query_key(&name)).await?.is_some(); // (a view: its stored query)
        bail!("no table {table}{}", if view { ": a view isn't loaded into (COPY INTO loads a table)" } else { "" });
    };
    ensure!(meta.key.is_empty(), crate::codes::coded("42809", format!("{table} is a keyed table: INSERT INTO {table} SELECT … FROM '…' upserts each run")));
    let folder = meta.folder(&name).to_string();
    let (shown, positional, pieces) = plan(lake, from, options, &by.scope).await?;
    let known: BTreeMap<String, Entry> = lake.cat.scan::<Entry>(&format!("ld/{folder}/"), &format!("ld/{folder}0")).await?.into_iter().collect();
    if app.seq.is_some() {
        expire(app, &known).await?; // (the leader keeps the records as far as the retention: the next statement finds them gone)
    }
    let run = force.then(|| uuid::Uuid::new_v4().to_string());
    let now = now_ms();
    let had: std::collections::HashSet<(&str, &str)> = known.values().filter(|e| its_own(meta.loads_since, e)).map(|e| (e.file.as_str(), e.version.as_str())).collect();
    let gone = |ms: u64| ms.saturating_add(retention_ms()) < now; // (a record of then may be)
    let (all, mut unsure) = (pieces.len(), 0);
    let left: Vec<Piece> = pieces.into_iter().filter(|p| {
        let (done, old) = (had.contains(&(&p.url, &p.version)), gone(p.modified) && meta.loads_since.is_none_or(gone));
        unsure += usize::from(!force && !done && old);
        force || !(done || old)
    }).collect();
    let into = Loading { app, table, cols: meta.sql_order(), table_types: meta.logical_columns().into_iter().collect(), name, meta, folder, positional, run, by };
    let (mut left, mut loaded, mut joined) = (&left[..], vec![], into.plain().await?);
    while !left.is_empty() {
        if let Some(alike) = if joined { into.alike(left).await } else { None } {
            let (next, rest) = left.split_at(alike.entry.files.len());
            match into.together(next, alike).await {
                Ok(answers) => {
                    loaded.extend(answers);
                    left = rest;
                    continue;
                }
                // (they may be in: looked for again, each would pass for one loaded before this statement)
                Err(e) if matches!(crate::codes::of(&e), "40003" | "08006" | "57014") => return Err(e),
                Err(_) => joined = false, // (one by one from here, which says which file it was)
            }
        }
        loaded.extend(into.alone(&left[0]).await?);
        left = &left[1..];
    }
    let rows: u64 = loaded.iter().map(|l| l["rows"].as_u64().unwrap_or(0)).sum();
    let mut out = serde_json::json!({"rows": rows, "loaded": loaded});
    if unsure > 0 {
        let days = retention_ms() / (24 * 60 * 60 * 1000);
        out["notice"] = format!("{unsure} of the {all} files under '{shown}' last changed more than {days} days ago, longer than a load is remembered, and may be loaded already: they were left out. FORCE true loads every file").into();
    } else if out["loaded"].as_array().is_some_and(|l| l.is_empty()) {
        out["notice"] = format!("every file under '{shown}' was loaded before; FORCE true loads them again").into();
    }
    Ok(out)
}

/// The most files loaded in one commit (`Loading::together`), the most bytes in one of them, and in all: past them a commit, a plan and a Parquet
/// file are a small part of a load.
const FILES: usize = 1_000;
const FILE_BYTES: u64 = 8 << 20;
const ALL_BYTES: u64 = 64 << 20;

/// The table a COPY INTO loads its files into, and how.
struct Loading<'a> {
    app: &'a App,
    /// As the statement names it, and as the lake does.
    table: &'a str,
    name: String,
    meta: TableMeta,
    folder: String,
    cols: Vec<String>, // (SQL's order: a headerless CSV's columns fill them first to last)
    table_types: BTreeMap<String, String>,
    positional: bool,
    run: Option<String>,
    by: &'a crate::auth::Principal,
}

/// How a file is read for its table: its columns with the types its sample gives them, the table's columns they fill, and the types its
/// reader is told to read some of them as (`reader_query`'s `types`).
struct Reading {
    given: Vec<(String, DataType)>,
    names: Vec<String>,
    types: Vec<(String, String)>,
    /// A JSON file's keys of columns with a DEFAULT, each with its column's type, as SQL writes it, and the DEFAULT.
    defaults: Vec<(String, String, String)>,
}

impl Reading {
    /// The query that reads `files` this way: a row without the key takes its column's DEFAULT, as an INSERT that leaves the column out does
    /// (a `null` is a NULL), and as the column's type (`zip VARCHAR DEFAULT 0` beside a `007` is no number).
    fn query(&self, format: &str, files: &[&str], reader: &BTreeMap<String, String>) -> String {
        let lacks = |c: &str| format!("{LACKS}{c}");
        let types = self.types.iter().cloned().chain(self.defaults.iter().map(|(c, ..)| (lacks(c), "BOOLEAN".into()))).collect::<Vec<_>>();
        let query = reader_query(format, files, reader, &types);
        if self.defaults.is_empty() {
            return query;
        }
        let (asked, given): (Vec<_>, Vec<_>) = self.defaults.iter().map(|(c, to, default)| {
            let (lacks, c) = (crate::text::quoted(&lacks(c)), crate::text::quoted(c));
            let given = format!("CASE WHEN {lacks} THEN CAST({default} AS {to}) ELSE CAST({c} AS {to}) END AS {c}");
            (lacks, given)
        }).unzip();
        query.replacen("SELECT *", &format!("SELECT * EXCLUDE ({}) REPLACE ({})", asked.join(", "), given.join(", ")), 1)
    }

    /// Its columns, each with the type it is read as (`typed_columns`, `json_columns`: a text, or its table column's).
    fn read(&self, table_types: &BTreeMap<String, String>) -> Option<Vec<(&str, DataType)>> {
        self.given.iter().zip(&self.names).map(|((c, inferred), name)| Some((c.as_str(), match self.types.iter().find(|(n, _)| n == c) {
            None => inferred.clone(),
            Some((_, t)) if t == "VARCHAR" => DataType::Utf8,
            Some(_) => crate::answer::dtype(table_types.get(name)?).ok()?,
        }))).collect()
    }

    /// The column of the CSV file `p` whose value `e` refuses, if it was the file's reader that refused it, not INSERT's cast of its text.
    fn unread(&self, p: &Piece, e: &anyhow::Error) -> Option<String> {
        let column = &crate::codes::find::<Unread>(e)?.column;
        let (_, inferred) = self.given.iter().find(|(c, _)| c == column).filter(|_| p.reader.as_ref().is_some_and(|(format, _)| format == "csv"))?;
        let text = self.types.iter().find(|(c, _)| c == column).map_or(inferred.is_string(), |(_, t)| t == "VARCHAR");
        (!text).then(|| column.clone())
    }
}

impl Loading<'_> {
    fn job(&self, p: &Piece) -> String { job_of(&Load { folder: self.folder.clone(), file: p.url.clone(), version: p.version.clone(), since: self.meta.loads_since, run: self.run.clone() }) }

    /// (a headerless CSV's columns fill the table's by this node's order, which the leader checks: a node that hadn't seen a
    /// move yet would fill the old one, as an INSERT without a column list would, `log::placed_for`: 11-07 audit M1)
    fn placed(&self) -> Option<(String, u64)> { self.positional.then(|| (self.name.clone(), self.meta.placed())) }

    fn answer(&self, p: &Piece, rows: u64) -> serde_json::Value { serde_json::json!({"file": shown_file(&self.app.lake, &p.url), "version": p.version, "rows": rows}) }

    /// How `p`, whose reader gives `given`, is read. A CSV's columns and a JSON file's keys are read as the table's types, so the file is
    /// read again with them (none for a CSV when all_varchar reads every column as text already). A JSON key the sample didn't show is
    /// named too, and in the rows without a key a column with a DEFAULT takes that (`defaults`). `beside` other files (`together`): each of a CSV's
    /// columns is told its type, whatever its own sample gave it, and a time is read as text, so files with the same header are read the
    /// same way.
    fn reading(&self, p: &Piece, given: Vec<(String, DataType)>, beside: bool) -> Result<Reading> {
        let mut names = columns_of(&self.app.lake, &given, self.positional, &self.cols, self.table, &p.url)?;
        let mut defaults = vec![];
        let types = match &p.reader {
            Some((format, reader)) if format == "csv" && !reader.get("all_varchar").is_some_and(|v| v != "false") => {
                let sampled = |t: &DataType| if beside { DataType::Null } else { t.clone() };
                typed_columns(&given.iter().map(|(c, t)| (c.clone(), sampled(t))).collect::<Vec<_>>(), &names, &self.table_types, crate::set::clock().is_some())
            }
            Some((format, _)) if format == "json" => json_columns(&given, &mut names, &mut defaults, &self.cols, &self.meta, &self.table_types),
            _ => vec![],
        };
        Ok(Reading { names, types, defaults, given })
    }

    /// `p`'s rows as one bulk INSERT, and its answer: None when it was loaded meanwhile.
    async fn alone(&self, p: &Piece) -> Result<Option<serde_json::Value>> {
        let df = crate::engine::sql(&crate::query::session_for(&self.app.lake, &p.query, "", None, &self.by.scope).await?, &p.query).await?;
        let given = df.schema().fields().iter().map(|f| (f.name().clone(), f.data_type().clone())).collect();
        let mut read = self.reading(p, given, false)?;
        if read.names.is_empty() {
            // (a file with no rows: an empty one, or a CSV of blank lines, which can't be counted, reads no columns; nothing is written or
            // recorded for it. A JSON file whose first rows are all `{}` has rows, though none names a column yet: it goes on with the
            // table's. Where a query reads the file, its rows are refused, never left out)
            let rows = match &p.reader {
                Some((format, _)) if format == "csv" => 0,
                _ => df.count().await?,
            };
            let (table, file) = (self.table, shown_file(&self.app.lake, &p.url));
            ensure!(rows == 0, crate::codes::coded("22P02", format!("{file} has {rows} rows, and the first of them name no column of {table}: name its columns, INSERT INTO {table} (…) SELECT … FROM read_json('…', columns => {{…}})")));
            return Ok(Some(self.answer(p, 0)));
        }
        loop {
            match self.inserted(p, &read).await {
                Ok(out) => return Ok(out["rows"].as_u64().map(|rows| self.answer(p, rows))),
                // (a value past the sample, written as only INSERT's cast reads it, `10:00 PM`, `t` or `0x1F`: its column is read as
                // text, as it is where the sample has such a value)
                Err(e) => match read.unread(p, &e) {
                    Some(column) => {
                        read.types.retain(|(c, _)| *c != column);
                        read.types.push((column, "VARCHAR".to_string()));
                    }
                    None => return Err(self.refused(p, &read, e).await),
                },
            }
        }
    }

    /// What the bulk INSERT of `p`'s rows says, read as `read` has them.
    async fn inserted(&self, p: &Piece, read: &Reading) -> Result<serde_json::Value> {
        let query = match &p.reader {
            Some((format, reader)) if !read.types.is_empty() => crate::routines::expand(&self.app.lake, &read.query(format, &[&p.url], reader), &self.by.scope).await?,
            _ => p.query.clone(),
        };
        let insert = crate::write::on_node_as(self.app, Stmt::InsertInto(self.table.to_string(), read.names.clone(), query), Some(self.job(p)), owner(), self.by);
        crate::log::placed_as(self.placed(), insert).await
    }

    /// The INSERT's error `e`, with where the value it refuses stands in `p`.
    async fn refused(&self, p: &Piece, read: &Reading, e: anyhow::Error) -> anyhow::Error {
        let (lake, scope) = (&self.app.lake, &self.by.scope);
        // (the columns whose texts INSERT's cast reads, each with its table column's type)
        let shown = read.given.iter().map(|(c, inferred)| (c, inferred.is_string()));
        let keys = shown.chain(read.names.iter().skip(read.given.len()).map(|c| (c, false))); // (a JSON file's, those its sample didn't show too)
        let texts: Vec<(usize, DataType)> = keys.zip(&read.names).enumerate().filter_map(|(i, ((c, inferred), name))| {
            let text = read.types.iter().find(|(n, _)| n == c).map_or(inferred, |(_, t)| t == "VARCHAR");
            let to = crate::answer::dtype(self.table_types.get(name)?).ok()?;
            (text && !to.is_string()).then_some((i, to))
        }).collect();
        let dialect = match &p.shaped {
            Some(spec) if crate::codes::of(&e).starts_with("22") => shown_dialect(lake, spec, scope).await, // (a value refused)
            _ => p.dialect.clone(),
        };
        match refused_text(&e, &texts) {
            Some(cell) => {
                let place = place_of(lake, &p.url, dialect, Some(cell), scope).await;
                crate::codes::coded(crate::codes::of(&e), format!("{} ({place})", crate::codes::words(&e)))
            }
            None => refused_at(lake, &p.url, dialect, &read.given, e, scope).await,
        }
    }

    /// Those of `files`, from the first on, that `together` can load at once: small ones, two or more, that read alike.
    async fn alike(&self, files: &[Piece]) -> Option<Alike> {
        let mut bytes = 0;
        let small = files.iter().take(FILES).take_while(|p| {
            bytes += p.bytes;
            p.reader.is_some() && p.bytes <= FILE_BYTES && bytes <= ALL_BYTES
        }).count();
        if small < 2 {
            return None;
        }
        // (the second is looked at before more are begun: files that differ one from the next are each read once)
        let two: Vec<futures::future::BoxFuture<'_, Result<Alike>>> = files[..2].iter().map(|p| self.shown(p)).collect();
        let more: Vec<futures::future::BoxFuture<'_, Result<Alike>>> = files[2..small].iter().map(|p| self.shown(p)).collect(); // (none begun yet)
        let mut shown = futures::stream::iter(two).buffered(2).chain(futures::stream::iter(more).buffered(16));
        let mut all = shown.next().await?.ok().filter(|a| !a.read.names.is_empty() && a.entry.files.len() == 1)?;
        let as_read = all.read.read(&self.table_types)?;
        while let Some(Ok(next)) = shown.next().await {
            let (Some(how), Some(ext)) = (&mut all.entry.ext, &next.entry.ext) else { break };
            // (`newlines_in_values`, which some files' bytes show and others' don't, says a file isn't to be cut: a part reads each whole)
            let shape = |s: &crate::ext_names::Spec| s.options.iter().filter(|(k, _)| *k != "newlines_in_values").map(|(k, v)| (k.clone(), v.clone())).collect::<Vec<_>>();
            let same = next.read.names == all.read.names && next.read.read(&self.table_types).as_ref() == Some(&as_read) && shape(ext) == shape(how);
            if !same || next.entry.files.len() != 1 {
                break;
            }
            how.urls.extend(ext.urls.iter().cloned());
            all.entry.files.extend(next.entry.files);
        }
        Some(all).filter(|a| a.entry.files.len() > 1)
    }

    /// Is the table one that `together` loads into: `plain`, no filter on the rows its writer may insert, and no view over it that names
    /// the load a row it left out came with?
    async fn plain(&self) -> Result<bool> {
        let (lake, name) = (&self.app.lake, &self.name);
        if !plain(&self.meta, name) || !self.app.members.keeps_records() || self.by.scope.rows(&crate::rights::Privilege::Insert, name).is_some() {
            return Ok(false);
        }
        for v in crate::views::inline(lake).await?.by_source.get(name).into_iter().flatten() {
            if lake.cat.get::<crate::views::View>(&crate::views::view_key(v)).await?.is_none_or(|v| !v.expect.is_empty()) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// `p`, by its listing and its sample (`ext::meta`).
    fn shown<'p>(&'p self, p: &'p Piece) -> futures::future::BoxFuture<'p, Result<Alike>> {
        Box::pin(async move {
            let entry = crate::ext::meta(&self.app.lake, &files_of(&p.query)?, &self.by.scope).await?.context("no files")?;
            let given = entry.to_columns().into_iter().map(|(c, t)| Ok((c, crate::answer::dtype(&t)?))).collect::<Result<_>>()?;
            Ok(Alike { read: self.reading(p, given, true)?, entry })
        })
    }

    /// `files`, those `alike` found, as one INSERT in one commit (ADR-159, `write::load_together`): each one's answer, in order.
    async fn together(&self, files: &[Piece], alike: Alike) -> Result<Vec<serde_json::Value>> {
        let (lake, scope) = (&self.app.lake, &self.by.scope);
        let (format, reader) = files[0].reader.as_ref().context("no reader")?;
        let urls: Vec<&str> = files.iter().map(|p| p.url.as_str()).collect();
        // (their listing is each one's, so their store isn't asked again)
        crate::ext::keep(&files_of(&crate::routines::expand(lake, &reader_query(format, &urls, reader, &[]), scope).await?)?, &alike.entry);
        let query = crate::routines::expand(lake, &alike.read.query(format, &urls, reader), scope).await?;
        let loads: Vec<(String, String)> = files.iter().map(|p| (p.url.clone(), self.job(p))).collect();
        let each = crate::log::placed_as(self.placed(), crate::write::load_together(self.app, self.table, &self.name, alike.read.names, query, &loads, self.by)).await?;
        ensure!(each.len() == files.len(), "a file's rows not counted");
        Ok(files.iter().zip(each).map(|(p, rows)| self.answer(p, rows)).collect())
    }
}

/// Is `m`, the table `name`, one whose rows a bulk INSERT writes as files and does no more with: not another engine's, none whose rows go
/// through its leader, and no check that says which load a row it left out came with, or that a row meets by one of the same load?
pub(crate) fn plain(m: &TableMeta, name: &str) -> bool {
    use crate::table_record::OnViolation::Fail;
    let own = |c: &crate::table_record::Constraint| c.references.as_ref().is_some_and(|(parent, _)| parent == name);
    m.kept_by().is_none() && !m.enforced() && !m.looked_up && !m.taken_back && m.expect.is_empty() && m.links().all(|c| c.on == Some(Fail) && !own(c))
}

/// Files a load reads as one table of files (`Loading::alike`): how each of them is read, and all their listings as one, with the options
/// the first one's bytes show (`file_shape::settled`), which are each one's.
struct Alike {
    read: Reading,
    entry: TableMeta,
}

/// The one table of files `query` reads.
fn files_of(query: &str) -> Result<String> {
    match &crate::ext_names::names(query)[..] {
        [files] => Ok(files.clone()),
        _ => bail!("not one read of files"),
    }
}

/// One file a load reads: its URL, its version (its e-tag, else size and time), when it last
/// changed (ms), the query that reads it, expanded, and for a path its reader (format and options), to read it again.
struct Piece {
    url: String,
    bytes: u64,
    version: String,
    modified: u64,
    query: String,
    reader: Option<(String, BTreeMap<String, String>)>,
    dialect: Option<Dialect>, // (how the file's CSV reader splits it, when the cell scan can follow it)
    shaped: Option<crate::ext_names::Spec>, // (a query's own CSV file, read as its shape shows: its dialect is `shown_dialect`'s, asked for only once a value is refused)
}

/// The source's files, as `(what to show, headerless CSV?, the files)`. A path's reader is its
/// FORMAT, else its extension's, with the options given; a query's is its file reference's own.
async fn plan(lake: &Lake, from: &Source, options: &BTreeMap<String, String>, scope: &crate::rights::Scope) -> Result<(String, bool, Vec<Piece>)> {
    let (shown, spec, query_of, dialect) = match from {
        Source::Path(p) => {
            // (a relative path is the owner's folder's, made whole here; a client's is read as `objects` maps it: the lake's files)
            let p = if scheme(p).is_none() && owner() { crate::ddl::full(p)? } else { p.clone() };
            let (format, mut reader) = match options.get("format") {
                Some(f) => (f.to_lowercase(), name_options(&f.to_lowercase(), &p)?),
                None => format_of(p.trim_end_matches('/'), &[]).context("COPY INTO: which FORMAT? (csv, parquet, json or arrow)")?,
            };
            // (a JSON key with no column is left out by a load, as its docs say: not refused as a SELECT's read refuses it)
            if format == "json" {
                reader.insert("union_by_name".to_string(), "true".to_string());
            }
            reader.extend(options.iter().filter(|(k, _)| !matches!(k.as_str(), "format" | "force")).map(|(k, v)| (k.clone(), truth(v))));
            if format == "csv" {
                // (COPY INTO's own reading: a header and a comma unless given, so no file's shape is found behind its back)
                reader.entry("header".to_string()).or_insert_with(|| "true".to_string());
                if !["delim", "sep", "delimiter"].iter().any(|k| reader.contains_key(*k)) {
                    reader.insert("delim".to_string(), ",".to_string());
                }
            }
            let dialect = (format == "csv").then(|| dialect_of(&reader)).flatten();
            let query_of = (format.clone(), reader.clone());
            (p.clone(), crate::ext_names::Spec { urls: vec![p], format, options: reader }, Some(query_of), dialect)
        }
        Source::Query(q) => {
            ensure!(options.keys().all(|k| k == "force"), crate::codes::coded("0A000", "COPY INTO (SELECT …): the reader's options go in the query: read_csv('…', header => true)"));
            let expanded = crate::routines::expand(lake, q, scope).await?;
            let names = crate::ext_names::names(&expanded);
            ensure!(names.len() == 1, crate::codes::coded("0A000", format!("COPY INTO (SELECT …) names {} files: one outside source (FROM 'path'), loaded file by file", names.len())));
            let spec = crate::ext_names::spec(&names[0]).context("COPY INTO (SELECT …): its FROM is a file")?;
            // (only `SELECT * FROM 'file'` reads the file's columns as they are: any other query's column numbers are its own)
            let lit = format!("'{}'", spec.urls[0].replace('\'', "''"));
            let plain = q.trim().trim_end_matches(';').trim_end().eq_ignore_ascii_case(&format!("SELECT * FROM {lit}"));
            let dialect = (spec.format == "csv" && plain).then(|| dialect_of(&spec.options)).flatten();
            (spec.urls[0].clone(), spec, None, dialect)
        }
    };
    let positional = query_of.as_ref().is_some_and(|(f, r)| f == "csv" && r.get("header").is_some_and(|h| h == "false"));
    let listed = crate::ext::objects(lake, &spec, scope).await?;
    ensure!(!listed.is_empty(), crate::codes::coded("42P01", format!("no file matches {shown}")));
    let mut pieces = vec![];
    for (url, o) in listed {
        let query = match (&query_of, from) {
            (Some((format, reader)), _) => reader_query(format, &[&url], reader, &[]),
            (None, Source::Query(q)) => {
                let lit = format!("'{}'", spec.urls[0].replace('\'', "''"));
                ensure!(q.matches(&lit).count() == 1, crate::codes::coded("0A000", format!("COPY INTO (SELECT …): the file reference {lit} must appear once, as written")));
                q.replacen(&lit, &format!("'{}'", crate::scan::as_url(&url).replace('\'', "''")), 1)
            }
            (None, Source::Path(_)) => unreachable!("a path has its reader"),
        };
        let query = crate::routines::expand(lake, &query, scope).await?;
        let version = o.e_tag.clone().unwrap_or_else(|| format!("{}-{}", o.size, o.last_modified.timestamp_millis()));
        let shaped = (query_of.is_none() && dialect.is_some()).then(|| crate::ext_names::Spec { urls: vec![url.clone()], ..spec.clone() });
        pieces.push(Piece { url, bytes: o.size, version, modified: o.last_modified.timestamp_millis().max(0) as u64, query, reader: query_of.clone(), dialect, shaped });
    }
    Ok((shown, positional, pieces))
}

/// The dialect of `spec`'s one file, read as its options settle from the file's shape (`ext::meta`'s): None when no options are settled,
/// or they name no dialect.
async fn shown_dialect(lake: &Lake, spec: &crate::ext_names::Spec, scope: &crate::rights::Scope) -> Option<Dialect> {
    let m = crate::ext::meta(lake, &crate::ext_names::name(spec), scope).await.ok()??;
    dialect_of(&m.ext?.options)
}

/// `SELECT * FROM read_csv('file', header => true)`: one file, or several (`['a', 'b']`), read as a table's reader reads them, with the
/// columns `types` names (their file names and types) read as those types.
fn reader_query(format: &str, files: &[&str], reader: &BTreeMap<String, String>, types: &[(String, String)]) -> String {
    let args: String = reader.iter().map(|(k, v)| {
        let v = if v == "true" || v == "false" || v.parse::<f64>().is_ok() { v.clone() } else { format!("'{}'", v.replace('\'', "''")) };
        format!(", {k} => {v}")
    }).collect();
    let types = match types.is_empty() {
        true => String::new(),
        false => format!(", types => {{{}}}", types.iter().map(|(c, t)| format!("'{}': '{t}'", c.replace('\'', "''"))).collect::<Vec<_>>().join(", ")),
    };
    let files: Vec<String> = files.iter().map(|f| format!("'{}'", crate::scan::as_url(f).replace('\'', "''"))).collect();
    let files = if let [one] = &files[..] { one.clone() } else { format!("[{}]", files.join(", ")) };
    format!("SELECT * FROM read_{format}({files}{args}{types})")
}

/// The type a CSV column is read as, when it isn't the one its file's sample gave: the table's, so that each value is read as
/// Postgres's COPY reads it (`007` stays `007`; `2.5` into an integer is refused). None: as the sample has it, which INSERT casts.
/// A file's times are read as text, each on its own as the write reads it (`zones::given_in`), into a TIMESTAMPTZ in a session
/// that isn't in UTC (`elsewhere`: past the records its type came from, a file's times may name a zone or none), and into a
/// TIMESTAMP where they name their zone, which it drops.
fn read_as(table_type: &str, inferred: &DataType, elsewhere: bool) -> Option<String> {
    use DataType as D;
    let text = || "VARCHAR".to_string(); // (Arrow's CSV reader can't parse LargeUtf8)
    let t = crate::answer::dtype(table_type).ok()?;
    match (&t, inferred) {
        // (a day too: INSERT's cast reads each way Postgres writes one; Arrow's reader refuses `1/5/2024`, and takes `2024-01-05 23:00:00-08` at UTC, a day late)
        (D::Utf8 | D::LargeUtf8 | D::Utf8View | D::Date32, _) => (*inferred != D::Utf8).then(text),
        (D::Timestamp(_, Some(_)), D::Timestamp(..)) => elsewhere.then(text),
        (D::Timestamp(_, None), D::Timestamp(_, Some(_))) => Some(text()),
        (D::Timestamp(..), D::Timestamp(..)) => None,
        (t, _) if t.is_numeric() => (inferred != t).then(|| crate::answer::cast_named(table_type)),
        (t, _) => (inferred != t && *inferred != D::Utf8).then(text), // (a boolean, bytes, a time…: INSERT's cast reads the text)
    }
}

/// The type a JSON key is read as, for its table column: a number as the table's type, exact and rounded as INSERT rounds one
/// (`file_numbers::Number`), or as its own text into a text column; an object or a list into a column of text or JSON as its JSON text.
/// `inferred` is None for a key the sample didn't show, whose type must be said. None: as inferred, which INSERT casts (a key that was
/// null in the whole sample is text).
fn json_as(table_type: &str, inferred: Option<&DataType>) -> Option<String> {
    use DataType as D;
    let t = crate::answer::dtype(table_type).ok()?;
    let asked = match inferred {
        None if t.is_nested() || t == D::Boolean => true,
        None if !t.is_numeric() => return Some("VARCHAR".into()), // (a date, a uuid, bytes: JSON has them as text, which INSERT casts)
        None | Some(D::Int64 | D::Float64) => t.is_numeric() || t.is_string(),
        Some(i) if i.is_nested() && t.is_string() => return Some("VARCHAR".into()), // (an object or a list into text or JSON: its JSON text)
        Some(i) => i.is_string() && t.is_decimal(),
    };
    asked.then(|| crate::answer::cast_named(table_type))
}

/// The columns a JSON file is read with (`read_json`'s `types`): the sample's keys as `json_as` has them, and each column of the table that the
/// sample didn't show, which `names`, the INSERT's columns, gets too. Each with a DEFAULT, or an identity that takes a value, is in
/// `defaults` with it. An identity that always counts is left out: its numbers are its own.
fn json_columns(given: &[(String, DataType)], names: &mut Vec<String>, defaults: &mut Vec<(String, String, String)>, cols: &[String], meta: &TableMeta, table_types: &BTreeMap<String, String>) -> Vec<(String, String)> {
    let mut types: Vec<(String, String)> = given.iter().filter_map(|(c, inferred)| Some((c.clone(), json_as(table_types.get(c)?, Some(inferred))?))).collect();
    let takes = |c: &String| meta.list().columns.iter().any(|m| !m.dropped && m.name == *c && !m.identity.as_ref().is_some_and(|i| i.always));
    for c in cols.iter().filter(|c| !given.iter().any(|(g, _)| g == *c) && takes(*c)) {
        let Some(table_type) = table_types.get(c) else { continue };
        if let Some(t) = json_as(table_type, None) {
            types.push((c.clone(), t)); // (after the others: `read_json` gives the keys it adds in this order, last)
            names.push(c.clone());
        }
    }
    let given = |c: &String| takes(c).then(|| Some((c.clone(), crate::answer::cast_named(table_types.get(c)?), crate::rules::rows::default_sql(meta, c)?)))?;
    defaults.extend(names.iter().filter_map(given));
    types
}

/// A loaded file as a person reads it: the lake's own by its place in the lake (`files/d/a.csv`), another by its URL.
fn shown_file(lake: &Lake, url: &str) -> String { lake.inside(url).filter(|p| p.starts_with("files/")).unwrap_or_else(|| url.to_string()) }

/// The columns a CSV file is read again with (`reader_query`'s `types`), by the file's own names: each whose table column
/// `read_as` says to read as another type.
fn typed_columns(given: &[(String, DataType)], names: &[String], table_types: &BTreeMap<String, String>, elsewhere: bool) -> Vec<(String, String)> {
    given.iter().zip(names).filter_map(|((file, inferred), table)| Some((file.clone(), read_as(table_types.get(table)?, inferred, elsewhere)?))).collect()
}

/// `e`, where it is a value that the reader of `file` refused (`Unread`), with the file and the line its cell starts on (`place_of`); any
/// other as it is. `given`: the file's own columns, in its order.
async fn refused_at(lake: &Lake, file: &str, dialect: Option<Dialect>, given: &[(String, DataType)], e: anyhow::Error, scope: &crate::rights::Scope) -> anyhow::Error {
    let Some(u) = crate::codes::find::<Unread>(&e) else { return e };
    let cell = given.iter().position(|(c, _)| *c == u.column).map(|at| (vec![at], u.value.clone()));
    let place = place_of(lake, file, dialect, cell, scope).await;
    crate::codes::coded(u.why.1, format!("{} ({place})", u.why.0))
}

/// The value that INSERT's cast refused with `e`: its text, and the columns of `texts` whose types
/// refuse that text with those words (the first such cell is a refused one, whichever of them it is in). No column where the words don't quote
/// the text; None for any other error.
fn refused_text(e: &anyhow::Error, texts: &[(usize, DataType)]) -> Option<(Vec<usize>, String)> {
    let words = crate::codes::words(e);
    if !texts.is_empty() && words.starts_with("time zone \"") {
        return Some((vec![], String::new())); // (it quotes the zone, not the text it is in: the file, without a line)
    }
    let value = words.split_once('"')?.1.rsplit_once('"')?.0;
    let one: datafusion::arrow::array::ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from(vec![value]));
    let refuses = |t: &DataType| crate::leaves::cast_as(&one, t, false).is_err_and(|e| crate::codes::words(&e.into()) == words);
    let columns: Vec<usize> = texts.iter().filter(|(_, t)| refuses(t)).map(|(i, _)| *i).collect();
    (!columns.is_empty()).then(|| (columns, value.to_string()))
}

/// Where a refused value is, as a person finds it: its file, and the line of `cell` when the file's bytes show it (`line_of`).
async fn place_of(lake: &Lake, file: &str, dialect: Option<Dialect>, cell: Option<(Vec<usize>, String)>, scope: &crate::rights::Scope) -> String {
    let line = match (dialect, cell) {
        (Some(dialect), Some((columns, value))) => line_of(lake, file, dialect, columns, &value, scope).await,
        _ => None,
    };
    match line {
        Some(line) => format!("{}, line {line}", shown_file(lake, file)),
        None => shown_file(lake, file), // (a refusal with no cell still names its file)
    }
}

/// The line the file's first cell of column `column` (from 0) with the text `value` starts on, found in the file's bytes as
/// they stream from its store; the read stops there. The reader refuses the first such cell in file order (the same text
/// is refused wherever it is), so this is the cell it refused. None for a file that starts with a compression's magic
/// number (the reader doesn't read those), for bytes that can't be read, and for no such cell.
async fn line_of(lake: &Lake, file: &str, dialect: Dialect, columns: Vec<usize>, value: &str, scope: &crate::rights::Scope) -> Option<u64> {
    if value.is_empty() {
        return None; // (an empty value is read as null, never refused)
    }
    let (store, path) = crate::ext::store(lake, &crate::scan::as_url(file), scope).await.ok()?;
    let mut chunks = crate::buckets::streamed(object_store_df::ObjectStoreExt::get(&store, &path).await.ok()?);
    let mut cells = Cells::new(dialect, columns, value);
    let (mut head, mut checked) = (Vec::new(), false);
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.ok()?;
        if checked {
            if let Some(line) = cells.push(&chunk) {
                return Some(line);
            }
            continue;
        }
        head.extend_from_slice(&chunk); // (the first bytes, until a compression's magic number can be told)
        if head.len() < 6 {
            continue;
        }
        checked = true;
        if compressed(&head) {
            return None;
        }
        if let Some(line) = cells.push(&head) {
            return Some(line);
        }
    }
    if !checked {
        if compressed(&head) {
            return None;
        }
        if let Some(line) = cells.push(&head) {
            return Some(line);
        }
    }
    cells.finish()
}

/// The magic numbers of the compressed formats DataFusion reads (gzip, bzip2, xz, zstd): a file that starts with one is not
/// text. (bzip2's is `BZh` and a block size, a digit.)
fn compressed(head: &[u8]) -> bool {
    let magics: [&[u8]; 3] = [&[0x1f, 0x8b], &[0xfd, b'7', b'z', b'X', b'Z', 0x00], &[0x28, 0xb5, 0x2f, 0xfd]];
    magics.iter().any(|m| head.starts_with(m)) || (head.len() >= 4 && head.starts_with(b"BZh") && head[3].is_ascii_digit())
}

/// How a CSV reader splits a file into records and fields: the characters csv-core reads them with, as Arrow's reader gives
/// them (its delimiter, quote, escape, comment and terminator), and whether the first record is a header.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Dialect {
    delim: u8,
    quote: u8,
    escape: Option<u8>,
    comment: Option<u8>,
    terminator: Option<u8>, // (None: CR, LF or CRLF, as the reader's default)
    header: bool,
}

/// A comma-separated file with a header and the reader's default characters.
#[cfg(test)]
const COMMA: Dialect = Dialect { delim: b',', quote: b'"', escape: None, comment: None, terminator: None, header: true };

/// An option's value as the readers compare it: a `FALSE` or `True` in lower case (a query's file reference has it so already).
fn truth(v: &str) -> String {
    if v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("false") { v.to_lowercase() } else { v.to_string() }
}

/// The dialect of a CSV reader's options, as `ext_names::file_format` reads them: a comma unless `delim`, `sep` or `delimiter`
/// gives one character, a header unless `header` is false, and the quote, escape, comment and `new_line` the reader is given.
/// None for an option that isn't one character (or a `new_line` other than the reader's), and for a delimiter that is the quote.
fn dialect_of(reader: &BTreeMap<String, String>) -> Option<Dialect> {
    let o = |k: &str| reader.get(k).map(String::as_str);
    // (a line break is never a delimiter, quote, escape or comment: the line count takes them as breaks)
    let byte = |v: &str| (v.len() == 1 && !matches!(v, "\r" | "\n")).then(|| v.as_bytes()[0]);
    let terminator = match o("new_line") {
        None | Some("\n" | "\r\n" | "\\n" | "\\r\\n") => None,
        Some("\r" | "\\r") => Some(b'\r'),
        Some(_) => return None,
    };
    let delim = match o("delim").or(o("sep")).or(o("delimiter")) {
        None => b',',
        Some(d) => byte(d)?,
    };
    let quote = match o("quote") {
        None => b'"',
        Some(q) => byte(q)?,
    };
    let escape = match o("escape") {
        None => None,
        Some(e) => Some(byte(e)?),
    };
    let comment = match o("comment") {
        None => None,
        Some(c) => Some(byte(c)?),
    };
    (delim != quote).then_some(Dialect { delim, quote, escape, comment, terminator, header: o("header") != Some("false") })
}

/// Finds a CSV cell as the bytes arrive, in any split of them: the line its text starts on, for the first cell of column
/// `column` (from 0) whose text is `value`, outside the header. csv-core reads the fields, as Arrow's reader does, and keeps
/// its state from one piece to the next. What is left here is the line count: every CR, LF and CRLF is a line break, inside
/// quotes too, as an editor counts them. Blank lines and comment lines are skipped before a record, as csv-core skips them,
/// so a field's line is the line its first byte is on.
struct Cells {
    dialect: Dialect,
    columns: Vec<usize>, // (the columns whose cell is looked for: a decimal's text names any of a file's decimal columns)
    value: Vec<u8>,
    reader: csv_core::Reader,
    out: Vec<u8>,       // the field's unquoted text, as csv-core writes it, a piece at a time
    line: u64,          // the line the next byte is on
    cr: bool,           // the last byte counted was a CR, so a LF after it is the same break
    record_start: bool, // no byte of the record yet but its blank and comment lines
    comment: bool,      // in a comment line, to its LF
    field: usize,       // the record's field the next field is
    records: u64,       // the records ended so far (the header is the first)
    fresh: bool,        // no byte of the field read yet
    cell_line: u64,     // the line the field's first byte is on
    fits: bool,         // the field's text so far is the start of `value`
    len: usize,         // the field's text's length so far, one past `value`'s at most
}

impl Cells {
    fn new(dialect: Dialect, columns: Vec<usize>, value: &str) -> Self {
        let terminator = match dialect.terminator {
            None => csv_core::Terminator::CRLF,
            Some(t) => csv_core::Terminator::Any(t),
        };
        let reader = csv_core::ReaderBuilder::new()
            .delimiter(dialect.delim)
            .quote(dialect.quote)
            .escape(dialect.escape)
            .comment(dialect.comment)
            .terminator(terminator)
            .build();
        Cells { dialect, columns, value: value.as_bytes().to_vec(), reader, out: vec![0; 1024], line: 1, cr: false, record_start: true, comment: false, field: 0, records: 0, fresh: true, cell_line: 1, fits: true, len: 0 }
    }

    /// The cell's line, once these bytes show it.
    fn push(&mut self, bytes: &[u8]) -> Option<u64> {
        self.feed(bytes, false)
    }

    /// The cell's line at the end of the bytes, when the last field is the cell.
    fn finish(&mut self) -> Option<u64> {
        self.feed(&[], true)
    }

    /// Reads fields from `input` until the cell is found or the input is used up. An empty input at the end (`end`) is the
    /// end of the file, which csv-core ends the last field at; any other empty input is no more bytes yet.
    fn feed(&mut self, mut input: &[u8], end: bool) -> Option<u64> {
        loop {
            if self.record_start {
                let n = self.skip(input);
                input = &input[n..];
                if self.record_start {
                    return None; // (nothing of the record yet: the rest comes with more input)
                }
            }
            if input.is_empty() && !end {
                return None;
            }
            if self.fresh {
                self.cell_line = self.line;
            }
            let mut out = std::mem::take(&mut self.out);
            let (res, nin, nout) = self.reader.read_field(input, &mut out);
            self.count(&input[..nin]);
            if nin > 0 {
                self.fresh = false;
            }
            input = &input[nin..];
            if self.columns.contains(&self.field) && self.fits {
                for &b in &out[..nout] {
                    self.text(b); // (only the column's cell's text is compared: no other field's)
                }
            }
            self.out = out;
            match res {
                csv_core::ReadFieldResult::OutputFull => {}
                csv_core::ReadFieldResult::Field { record_end } => {
                    let hit = self.end_field();
                    if record_end {
                        self.records += 1;
                        self.field = 0;
                        self.record_start = true;
                    } else {
                        self.field += 1;
                    }
                    self.fresh = true;
                    if hit.is_some() {
                        return hit;
                    }
                }
                csv_core::ReadFieldResult::InputEmpty | csv_core::ReadFieldResult::End => return None,
            }
        }
    }

    /// Skips the blank lines and comment lines csv-core skips at a record's start, in `input`, and clears `record_start` at
    /// the first byte of content. Returns how many bytes it used.
    fn skip(&mut self, input: &[u8]) -> usize {
        let mut i = 0;
        while i < input.len() {
            let b = input[i];
            i += 1;
            if self.comment {
                self.count_byte(b);
                self.comment = b != b'\n'; // (a comment runs to its LF, as csv-core has it)
            } else if Some(b) == self.dialect.comment {
                self.comment = true;
            } else if self.is_term(b) {
                self.count_byte(b); // (a blank line)
            } else {
                self.record_start = false;
                return i - 1;
            }
        }
        i
    }

    fn is_term(&self, b: u8) -> bool {
        match self.dialect.terminator {
            None => b == b'\r' || b == b'\n',
            Some(t) => b == t,
        }
    }

    fn count(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.count_byte(b);
        }
    }

    fn count_byte(&mut self, b: u8) {
        match b {
            b'\r' => {
                self.line += 1;
                self.cr = true;
            }
            b'\n' => {
                if !std::mem::take(&mut self.cr) {
                    self.line += 1; // (a CRLF is one break: its CR counted it)
                }
            }
            _ => self.cr = false,
        }
    }

    /// The field's text ends: its line when it is the cell. The next field starts empty.
    fn end_field(&mut self) -> Option<u64> {
        let header = self.dialect.header && self.records == 0;
        let hit = (self.columns.contains(&self.field) && !header && self.fits && self.len == self.value.len()).then_some(self.cell_line);
        self.fits = true;
        self.len = 0;
        hit
    }

    fn text(&mut self, b: u8) {
        self.fits &= self.value.get(self.len) == Some(&b);
        self.len = (self.len + 1).min(self.value.len() + 1);
    }
}

/// The table's names the columns a file gives (`given`) load into: by name, or by position for a headerless CSV. Refused by name: a
/// column the table lacks, with both ways out.
fn columns_of(lake: &Lake, given: &[(String, DataType)], positional: bool, cols: &[String], table: &str, url: &str) -> Result<Vec<String>> {
    if positional {
        ensure!(given.len() <= cols.len(), crate::codes::coded("42804", format!("{} has {} columns, {table} has {}", shown_file(lake, url), given.len(), cols.len())));
        return Ok(cols[..given.len()].to_vec());
    }
    if let Some((c, _)) = given.iter().find(|(c, _)| !cols.contains(c)) {
        bail!("{table} has no column {c} (in {}): COPY INTO {table} FROM (SELECT … FROM '…') to choose the columns, or ALTER TABLE {table} ADD COLUMN {c} …", shown_file(lake, url));
    }
    Ok(given.iter().map(|(c, _)| c.clone()).collect())
}

/// COPY's records in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: "ld/", owner: "copy", holds: "each file a COPY INTO loaded, by its folder, so it loads once (ld_key)" }];

fn ld_key(folder: &str, since: Option<u64>, file: &str) -> String {
    let named = since.map_or_else(|| file.to_string(), |s| format!("{s} {file}"));
    format!("ld/{folder}/{}", crate::text::hex(&crate::crypto::sha256(named.as_bytes())))
}

fn job_of(load: &Load) -> String { format!("load:{}", serde_json::to_string(load).expect("a load")) }

/// The load a job names, if it is one (`adopt::file` records it).
pub fn load_of(job: &str) -> Option<Load> { crate::from_json::read(job.strip_prefix("load:")?).ok() }

/// Is `e`, a record of its folder, a load of the table whose loads are remembered since `since` (`TableMeta::loads_since`)?
fn its_own(since: Option<u64>, e: &Entry) -> bool { since.is_none() || load_of(&e.job).is_some_and(|l| l.since == since) }

/// Leader, for the commit that records a file's rows (`adopt::file` puts these into its `Filing`):
/// the file's record, and the job mark of the version it replaces, which goes with it. A retry of
/// the same job is answered "loaded already" before the commit, so nothing is written twice.
pub async fn entries(lake: &Lake, load: &Load, job: &str, rows: u64) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    let key = ld_key(&load.folder, load.since, &load.file);
    let old = lake.cat.get::<Entry>(&key).await?.filter(|e| e.job != job);
    let entry = Entry { file: load.file.clone(), version: load.version.clone(), rows, at: now_ms(), job: job.to_string() };
    let marks: Vec<String> = old.iter().map(|e| producer_key(&format!("job:{}", e.job))).collect();
    Ok((vec![(key, json(&entry))], marks))
}

/// Leader: the records a folder keeps past the retention, and their job marks, go in one commit.
async fn expire(app: &App, known: &BTreeMap<String, Entry>) -> Result<()> {
    let cutoff = now_ms().saturating_sub(retention_ms());
    let old: Vec<(&String, &Entry)> = known.iter().filter(|(_, e)| e.at < cutoff).collect();
    if old.is_empty() {
        return Ok(());
    }
    let _guard = app.lock.lock().await;
    let deletes: Vec<String> = old.iter().flat_map(|(k, e)| [(*k).clone(), producer_key(&format!("job:{}", e.job))]).collect();
    app.lake.cat.commit(vec![(QUIET.into(), json(&true))], &deletes).await?;
    forget_producers(&app.lake, old.iter().map(|(_, e)| format!("job:{}", e.job)));
    Ok(())
}

/// Leader, inside a commit that lets folders go (`tier::expire` drops a dropped table kept past its
/// time): the records of folders no table uses any more, and their job marks, as keys to delete.
pub async fn gone(lake: &Lake, folders: &[String]) -> Result<Vec<String>> {
    let (mut keys, mut jobs) = (vec![], vec![]);
    for f in folders {
        for (k, e) in lake.cat.scan::<Entry>(&format!("ld/{f}/"), &format!("ld/{f}0")).await? {
            keys.push(k);
            keys.push(producer_key(&format!("job:{}", e.job)));
            jobs.push(format!("job:{}", e.job));
        }
    }
    forget_producers(lake, jobs);
    Ok(keys)
}

/// `pondra.loads`, a system table (`query.rs`, as `pondra.tables` is): each file loaded into a
/// table the caller may read, with its version and rows and when it was loaded. Named only where
/// the text names it.
pub async fn tables(lake: &Lake, text: &str, scope: &crate::rights::Scope) -> Result<Vec<(&'static str, Arc<dyn datafusion::catalog::TableProvider>)>> {
    use datafusion::arrow::array::{ArrayRef, StringArray, TimestampMillisecondArray, UInt64Array};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    if !text.to_lowercase().contains("pondra.loads") {
        return Ok(vec![]);
    }
    let mut by_folder: BTreeMap<String, Vec<(String, String, Option<u64>)>> = BTreeMap::new();
    for (name, m) in crate::store::TABLES.all(&lake.cat).await? {
        let folder = m.folder(&name).to_string();
        let (schema, table) = crate::text::split(&name);
        by_folder.entry(folder).or_default().push((schema.to_string(), table.to_string(), m.loads_since));
    }
    let (mut schema, mut table, mut file, mut version, mut rows, mut at) = (vec![], vec![], vec![], vec![], vec![], vec![]);
    for (key, e) in lake.cat.scan::<Entry>("ld/", "ld0").await? {
        let folder = key[3..].rsplit_once('/').map_or("", |(f, _)| f);
        for (s, t, since) in by_folder.get(folder).into_iter().flatten() {
            if !its_own(*since, &e) || !scope.sees(crate::rights::Object::Table(&crate::text::join(s, t))) {
                continue;
            }
            schema.push(s.clone());
            table.push(t.clone());
            file.push(shown_file(lake, &e.file));
            version.push(e.version.clone());
            rows.push(e.rows);
            at.push(e.at as i64);
        }
    }
    let text_col = |v: Vec<String>| Arc::new(StringArray::from(v)) as ArrayRef;
    let batch = RecordBatch::try_from_iter(vec![
        ("schema", text_col(schema)),
        ("name", text_col(table)),
        ("file", text_col(file)),
        ("version", text_col(version)),
        ("rows", Arc::new(UInt64Array::from(rows)) as ArrayRef),
        ("loaded_at", Arc::new(TimestampMillisecondArray::from(at)) as ArrayRef),
    ])?;
    let table: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?);
    Ok(vec![("loads", table)])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A CSV column is read as the table's type when the file's inferred type differs: VARCHAR for text, the integer's SQL
    /// type for an integer, one digit more than a DECIMAL keeps, DOUBLE. A day, and a timestamp the file's text can't fit, are text.
    #[test]
    fn a_csv_column_is_read_as_its_table_type() {
        assert_eq!(read_as("Utf8", &DataType::Int64, false), Some("VARCHAR".to_string()));
        assert_eq!(read_as("Utf8", &DataType::Utf8, false), None);
        assert_eq!(read_as("Int32", &DataType::Int64, false), Some("INT".to_string()));
        assert_eq!(read_as("Int64", &DataType::Int64, false), None, "the same type: the same query");
        assert_eq!(read_as("UInt8", &DataType::Float64, false), Some("TINYINT UNSIGNED".to_string()));
        for inferred in [DataType::Float64, DataType::Int64, DataType::Utf8] {
            assert_eq!(read_as("Decimal128(15, 2)", &inferred, false), Some("DECIMAL(15, 2)".to_string()), "every digit, rounded once");
        }
        assert_eq!(read_as("Date32", &DataType::Date32, false), Some("VARCHAR".to_string()), "a later row may be 1/5/2024, or have a zone");
        assert_eq!(read_as("Date32", &DataType::Utf8, false), None, "INSERT's cast reads it");
        assert_eq!(read_as("Float64", &DataType::Int64, false), Some("DOUBLE".to_string()));
        assert_eq!(read_as("Boolean", &DataType::Boolean, false), None);
        assert_eq!(read_as("Boolean", &DataType::Int64, false), Some("VARCHAR".to_string()));
        let stamp = crate::answer::type_name(&DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None));
        assert_eq!(read_as(&stamp, &DataType::Date32, false), Some("VARCHAR".to_string()));
        assert_eq!(read_as(&stamp, &DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None), false), None);
        // (times: each its own text, where the file's type would move one)
        let times = |zone: Option<&str>| DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Second, zone.map(Into::into));
        let (zoned, plain) = (crate::answer::type_name(&times(Some("+00:00"))), crate::answer::type_name(&times(None)));
        for (table, inferred, elsewhere, read) in [
            (&zoned, times(None), true, true),
            (&zoned, times(Some("+00:00")), true, true),
            (&zoned, times(None), false, false),
            (&plain, times(Some("+00:00")), false, true),
            (&plain, times(None), true, false),
            (&"Date32".to_string(), times(Some("+00:00")), false, true),
        ] {
            assert_eq!(read_as(table, &inferred, elsewhere), read.then(|| "VARCHAR".to_string()), "{table} from {inferred}, elsewhere {elsewhere}");
        }
    }

    /// A text that INSERT's cast refused is looked for in the columns of the types that refuse it so: not in a text's or a
    /// BOOLEAN's beside them, nor for an error that quotes no such text.
    #[test]
    fn a_refused_text_is_found_in_the_columns_that_refuse_it() {
        let texts = [(1, DataType::Date32), (2, DataType::Boolean), (4, DataType::Date32)];
        let said = |code, words: &str| refused_text(&crate::codes::coded(code, words), &texts);
        assert_eq!(said("22008", "date/time field value out of range: \"2024-13-45\""), Some((vec![1, 4], "2024-13-45".to_string())));
        assert_eq!(said("22P02", "invalid input syntax for type boolean: \"maybe\""), Some((vec![2], "maybe".to_string())));
        assert_eq!(said("23514", "new row for relation \"t\" violates check constraint \"c\""), None);
        assert_eq!(said("22003", "numeric field overflow"), None);
        assert_eq!(said("22023", "time zone \"mars/base\" not recognized"), Some((vec![], String::new())), "its file alone");
    }

    /// A JSON key is read as its table's type where it holds numbers or the sample didn't show it; other keys are left as inferred.
    #[test]
    fn a_json_key_is_read_as_its_table_type() {
        let named = |t: &str| Some(t.to_string());
        assert_eq!(json_as("Int64", Some(&DataType::Int64)), named("BIGINT"), "1.9 is rounded, not cut");
        assert_eq!(json_as("Decimal128(38, 0)", Some(&DataType::Float64)), named("DECIMAL(38, 0)"));
        assert_eq!(json_as("Float64", Some(&DataType::Int64)), named("DOUBLE"));
        assert_eq!(json_as("Utf8", Some(&DataType::Int64)), named("VARCHAR"), "a number's own text");
        let object = DataType::Struct(vec![datafusion::arrow::datatypes::Field::new("x", DataType::Utf8, true)].into());
        for text in ["Utf8", "JSON", "VARIANT"] {
            assert_eq!(json_as(text, Some(&object)), named("VARCHAR"), "an object's JSON text");
        }
        assert_eq!(json_as(&object.to_string(), Some(&object)), None);
        assert_eq!(json_as("Decimal128(9, 2)", Some(&DataType::Utf8)), named("DECIMAL(9, 2)"));
        assert_eq!(json_as("Int64", Some(&DataType::Utf8)), None, "INSERT refuses '2.5'");
        assert_eq!(json_as("Date32", Some(&DataType::Utf8)), None);
        assert_eq!(json_as("Utf8", None), named("VARCHAR"));
        assert_eq!(json_as("Date32", None), named("VARCHAR"));
        assert_eq!(json_as("Boolean", None), named("BOOLEAN"));
        assert_eq!(json_as("Int64[]", None), named("BIGINT[]"), "a list that first comes after the sample");
    }

    /// The reader's options as they were, and `read_csv`'s `types` as a struct after them when there are some.
    #[test]
    fn the_types_go_to_the_reader_as_a_struct() {
        let reader = BTreeMap::from([("header".to_string(), "true".to_string())]);
        assert_eq!(reader_query("csv", &["/x/a.csv"], &reader, &[]), "SELECT * FROM read_csv('/x/a.csv', header => true)");
        assert_eq!(reader_query("csv", &["/x/a.csv"], &reader, &[("zip".to_string(), "VARCHAR".to_string())]), "SELECT * FROM read_csv('/x/a.csv', header => true, types => {'zip': 'VARCHAR'})");
    }

    /// The line a cell starts on, as the bytes arrive in pieces of `size` bytes.
    fn cell_at(text: &[u8], size: usize, dialect: Dialect, column: usize, value: &str) -> Option<u64> {
        let mut cells = Cells::new(dialect, vec![column], value);
        text.chunks(size).find_map(|c| cells.push(c)).or_else(|| cells.finish())
    }

    /// A cell is found on the line its text starts on, in any split of the bytes: blank lines, CRLF, a lone CR, no final line
    /// break, a quoted line break, doubled quotes, text after a closing quote, a missing field, the header, the first match.
    #[test]
    fn a_cell_is_found_on_its_line_however_the_bytes_arrive() {
        let comma = COMMA;
        let cases: [(&[u8], usize, &str, Option<u64>); 12] = [
            (b"zip,n\n007,1\n\n008,2.5\n", 1, "2.5", Some(4)),
            (b"zip,n\r\n007,1\r\n\r\n008,2.5\r\n", 1, "2.5", Some(4)),
            (b"zip,n\r007,2.5\r", 1, "2.5", Some(2)),
            (b"zip,n\n007,2.5", 1, "2.5", Some(2)),
            (b"zip,n\n\"a\nb\",1\n008,2.5\n", 1, "2.5", Some(4)),
            (b"zip,n\n\"a\nb\",1\n008,2.5\n", 0, "a\nb", Some(2)),
            (b"zip,n\n\"say \"\"008\"\"\",1\n", 0, "say \"008\"", Some(2)),
            (b"zip,n\n\"x\"y,2.5\n", 0, "xy", Some(2)),
            (b"zip,n\n008\n007,2.5\n", 1, "2.5", Some(3)),
            (b"zip,n\n007,2.5\n008,2.5\n", 1, "2.5", Some(2)),
            (b"2.5,n\n007,2.5\n", 0, "2.5", None),
            (b"zip,n\n008,2.5\n", 1, "2.50", None),
        ];
        for (text, column, value, want) in cases {
            for size in 1..=text.len() {
                assert_eq!(cell_at(text, size, comma, column, value), want, "{:?} in pieces of {size}", String::from_utf8_lossy(text));
            }
        }
    }

    /// The dialect decides what a field is: a `;` file has one field a line under `,`; with no header the first record is a cell.
    #[test]
    fn the_dialect_decides_what_a_cell_is() {
        let semi = Dialect { delim: b';', ..COMMA };
        let comma = COMMA;
        let headerless = Dialect { header: false, ..COMMA };
        assert_eq!(cell_at(b"zip;n\n007;2.5\n", 3, semi, 1, "2.5"), Some(2));
        assert_eq!(cell_at(b"zip;n\n007;2.5\n", 3, comma, 1, "2.5"), None, "one field a line under ','");
        assert_eq!(cell_at(b"008,2.5\n", 2, headerless, 1, "2.5"), Some(1), "no header: the first record is a cell");
        assert_eq!(cell_at(b"008,2.5\n", 2, comma, 1, "2.5"), None, "a header is no cell");
    }

    /// The line a cell starts on, with the options csv-core reads (a quote, an escape, a comment, a CR terminator) as Arrow reads them.
    #[test]
    fn the_options_csv_core_reads_give_the_same_cells() {
        let cases: [(&[u8], Dialect, usize, &str, Option<u64>); 4] = [
            (b"zip,n\n'a,b',2.5\n", Dialect { quote: b'\'', ..COMMA }, 0, "a,b", Some(2)),
            (b"zip,n\n\"a\\\"b\",2.5\n", Dialect { escape: Some(b'\\'), ..COMMA }, 0, "a\"b", Some(2)),
            (b"zip,n\n# 007, 2.5\n007,2.5\n", Dialect { comment: Some(b'#'), ..COMMA }, 1, "2.5", Some(3)),
            (b"zip,n\r007,2.5\r", Dialect { terminator: Some(b'\r'), ..COMMA }, 1, "2.5", Some(2)),
        ];
        for (text, dialect, column, value, want) in cases {
            for size in 1..=text.len() {
                assert_eq!(cell_at(text, size, dialect, column, value), want, "{:?} in pieces of {size}", String::from_utf8_lossy(text));
            }
        }
    }

    /// A reader's options give its dialect, or none for an option that isn't a character or a delimiter that is the quote.
    #[test]
    fn a_readers_options_give_its_dialect_or_none() {
        let opts = |kv: &[(&str, &str)]| kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<BTreeMap<_, _>>();
        assert_eq!(dialect_of(&opts(&[])), Some(COMMA));
        assert_eq!([truth("FALSE"), truth("True"), truth("F")], ["false", "true", "F"]);
        assert_eq!(dialect_of(&opts(&[("header", &truth("FALSE"))])), Some(Dialect { header: false, ..COMMA }));
        assert_eq!(dialect_of(&opts(&[("header", "false")])), Some(Dialect { header: false, ..COMMA }));
        assert_eq!(dialect_of(&opts(&[("header", "true"), ("sep", ";")])), Some(Dialect { delim: b';', ..COMMA }));
        assert_eq!(dialect_of(&opts(&[("delimiter", "\t")])), Some(Dialect { delim: b'\t', ..COMMA }));
        assert_eq!(dialect_of(&opts(&[("delim", "ab")])), None, "one character");
        assert_eq!(dialect_of(&opts(&[("delim", "\"")])), None, "a delimiter that is the quote");
        assert_eq!(dialect_of(&opts(&[("quote", "\"")])), Some(COMMA));
        assert_eq!(dialect_of(&opts(&[("quote", "'")])), Some(Dialect { quote: b'\'', ..COMMA }));
        assert_eq!(dialect_of(&opts(&[("escape", "\\")])), Some(Dialect { escape: Some(b'\\'), ..COMMA }));
        assert_eq!(dialect_of(&opts(&[("comment", "#")])), Some(Dialect { comment: Some(b'#'), ..COMMA }));
        assert_eq!(dialect_of(&opts(&[("new_line", "\n")])), Some(COMMA));
        assert_eq!(dialect_of(&opts(&[("new_line", "\r")])), Some(Dialect { terminator: Some(b'\r'), ..COMMA }));
        assert_eq!(dialect_of(&opts(&[("new_line", "x")])), None, "a new_line the reader doesn't take");
    }

    /// The magic numbers the compressed formats start with, and what a text file starts with.
    #[test]
    fn a_compressed_file_is_told_by_its_magic_number() {
        assert!(compressed(&[0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00]), "gzip");
        assert!(compressed(&[0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x00]), "zstd");
        assert!(compressed(&[0xfd, b'7', b'z', b'X', b'Z', 0x00]), "xz");
        assert!(compressed(b"BZh91AY&SY"), "bzip2");
        assert!(!compressed(b"zip,n\n"), "a CSV");
        assert!(!compressed(b"BZhost,n\n"), "a header that starts BZh");
    }
}
