//! Outside the lake (ADR-026): files anywhere — S3 (R2, MinIO), Google Cloud Storage, Azure,
//! HTTPS, and this machine's for the program that started the node — read as tables wherever SQL
//! takes one, with DuckDB's names (`FROM 's3://b/x/*.parquet'`, `read_csv('gs://…', header =>
//! true)`), and spread over the nodes as a table's files are; and the secrets they are read with
//! (`CREATE SECRET`), kept encrypted in the catalog.
//!
//! Where SQL comes in (`routines::expand`), each reference becomes a table named for what it
//! reads (`"ext:<its spec>"`), so every node and every later step sees the same name; `meta`
//! makes that name a table of files — listed, their schema inferred, Parquet footers giving rows
//! and each column's range — which the query engine, the pruning and the spreading treat as any
//! append table's files (with no log).
use crate::store::{json, DataFile, Lake, TableMeta};
use crate::records::Of;
use anyhow::{anyhow, bail, ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::sql::sqlparser::ast::Value;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use crate::ext_names::{attached_table, is, names, spec, Attached, Spec};
use crate::ext_names::{is_blob, scheme};
use crate::rules::rows::GIVEN;
use crate::text::quoted;
use crate::ext_names::{file_format, listed};

tokio::task_local! {
    /// The caller is the program that started this node (the shell, `connect()` of a lake: `statement::owner`),
    /// or another node running its share of a query its coordinator checked: this machine's files,
    /// and URLs no secret covers, read with the node's own credentials.
    static OWNER: bool;
    /// The lake a statement was sent to, its URL and a slash (`rooted`): a client's relative LOCATION is stored as a file of its own,
    /// written whole, so every door reads the same file (`own_file`), the shell and `connect()` too.
    static ROOT: String;
    /// The statement's listing: the files each table of files in it reads, listed once for it (planning asks
    /// several times; each node of a spread query has its coordinator's list), and the `types` each read names,
    /// parsed once. The next statement lists again: a file changed under its name is read as it is now, never by an
    /// old size.
    static LISTED: std::cell::RefCell<Statement>;
    /// An own table's folder, lake-relative (`data/<folder>/`), while `table_formats::current` reads its metadata (I9b), and while its
    /// writer puts its files (I9d, `write_iceberg::Way::kept`, never around a query it plans). The lake's own files under it need no
    /// secret of the caller's (the session checks its SELECT). Only those paths set it: `iceberg_scan('<lake>/data/t/')`
    /// is checked as any URL is.
    static KEPT_FOLDER: String;
}

/// A statement's listing (`LISTED`).
#[derive(Default)]
struct Statement {
    tables: HashMap<String, TableMeta>,
    types: HashMap<String, Vec<(String, datafusion::arrow::datatypes::DataType)>>,
}

/// Run a statement (or a node's share of one) as its caller: `owner` or not, listing each table
/// of files once.
pub async fn scope<F: std::future::Future>(owner: bool, f: F) -> F::Output {
    OWNER.scope(owner, listing(f)).await
}

/// Run `f` reading an own table's metadata in `folder` (`data/<folder>/`, `KEPT_FOLDER`): the URLs it may read are that folder's
/// (`kept_file`), and any other is refused before the owner's shortcut.
pub(crate) fn in_kept_folder<F: std::future::Future>(folder: String, f: F) -> impl std::future::Future<Output = F::Output> { KEPT_FOLDER.scope(folder, f) }

/// Is `u` a file under the folder `KEPT_FOLDER` names (while an own table's metadata is read)? False when none is set.
fn kept_file(lake: &Lake, u: &str) -> bool { KEPT_FOLDER.try_with(|d| lake.inside(u).is_some_and(|p| p.starts_with(d.as_str()))).unwrap_or(false) }

/// `u`'s path in the lake when it is under the folder `KEPT_FOLDER` names: an own table's file, written by the lake's own client
/// while it is written (I9d, `write_outside::put_new`). None when no folder is set, or `u` is outside it.
pub(crate) fn kept_path(lake: &Lake, u: &str) -> Option<String> { KEPT_FOLDER.try_with(|d| lake.inside(u).filter(|p| p.starts_with(d.as_str()))).ok().flatten() }

/// Run `f`, a statement sent to the lake at `url` (`ROOT`): `audit::statement` runs every door's so.
pub async fn rooted<F: std::future::Future>(url: &str, f: F) -> F::Output {
    let root = format!("{}/", url.trim_end_matches('/'));
    ROOT.scope(root, f).await
}

/// Run `f` listing each table of files once (within a statement already doing so: as it is).
/// (not `async`: its future would hold `f` twice, once per arm, and a query's is over 400 KB)
pub fn listing<F: std::future::Future>(f: F) -> impl std::future::Future<Output = F::Output> {
    use futures::future::Either;
    match LISTED.try_with(|_| ()) {
        Ok(()) => Either::Left(f),
        Err(_) => Either::Right(LISTED.scope(Default::default(), f)),
    }
}

pub(crate) fn owner() -> bool { OWNER.try_with(|o| *o).unwrap_or(false) }

/// May this caller read a URL no secret covers? The program that started the node, with the node's own credentials; and where
/// the platform's own rules fence what a read reaches (a page's, `Net::reads_fenced`), anyone, since what its browser's fetch
/// may read is any script's of the page: the browser is its fence (a page has no paths of a machine: its relative names are its
/// lake's files, `for_caller`). `check`, `check_urls` and `check_files` ask it.
fn reads_any_url() -> bool { owner() || crate::net::process().reads_fenced() }

/// Is a place on this machine's own disk (no scheme, or `file://`), rather than a bucket or a server's (`s3://`, `https://`,
/// `kafka://`)? A client may name only the places its secrets reach: a folder here is the node's owner's (`owner`). A scheme
/// `scheme` doesn't name, such as `memory://`, counts as this machine's too, as COPY has always had it.
pub(crate) fn on_disk(place: &str) -> bool { scheme(place).is_none_or(|s| s == "file") }

/// A folder on this machine, and a node's door (`pondra://`, which the nodes open with their admin token), are the node
/// owner's to use (`owner`), as is a lake in this process's memory: `words` is the refusal a client gets for one, saying what
/// it may do instead. A bucket is anyone's, as the statement's role lets it be. BACKUP, RESTORE and SET LOCATION say it so.
pub(crate) fn owners_only(place: &str, words: String) -> Result<()> {
    let owned = match crate::store::place(place)? {
        crate::store::Place::Folder | crate::store::Place::Served | crate::store::Place::Memory => true, // (memory: this process's own lakes)
        crate::store::Place::Bucket => false,
    };
    ensure!(owner() || !owned, crate::codes::coded("42501", words));
    Ok(())
}

/// A blob URL on a native build (a node, the shell, `pondra sql`): refused by name, for the owner and for any client alike.
/// Only a page's tab reads its own blob (`blob_with`, wasm32), so nothing off the page may read one, and no secret covers one.
/// On a page there is nothing to refuse.
fn off_page(u: &str) -> Result<()> {
    ensure!(!(BLOB.get().is_none() && is_blob(u)), crate::codes::coded("0A000", format!("{u}: a blob: URL is a browser tab's own file: only that tab's page reads it; read the file from the page, or give the node a URL it reaches")));
    Ok(())
}

/// A name as a statement wrote it, refused where this form reads nothing by it: a blob URL off the page (`off_page`), and on a page
/// (a build without doors) a path on the machine, since its files are those it was given, by their relative names.
fn read_here(u: &str) -> Result<()> {
    off_page(u)?;
    let on_machine = || crate::lake_files::is_absolute(u) || u.starts_with("file:");
    ensure!(cfg!(feature = "doors") || !on_machine(), crate::codes::coded("0A000", format!("{u}: a page reads no path on this machine: give it the file (PUT /files/name, or a blob: URL), and read it by that name")));
    Ok(())
}

// ---------------------------------------------------------------- what a query reads

/// DataFusion's (and Hive's) `CREATE EXTERNAL TABLE t [(columns)] STORED AS PARQUET | CSV | JSON
/// LOCATION '…' [PARTITIONED BY (…)] [OPTIONS (…)]`: a stored view of the files by that name,
/// `SELECT * FROM read_csv('…', …)` (ADR-032). The columns it declares are the files' — CSV's by
/// position, Parquet's and JSON's by name — each read as the type declared; without them, as the
/// files say. A path on this machine is made whole here, as ATTACH makes it, so each node reads
/// the same files; a folder is its files of that format.
pub fn external(c: &datafusion::sql::parser::CreateExternalTable) -> Result<crate::ddl::Ddl> {
    use datafusion::sql::sqlparser::ast::Value as V;
    let name = crate::text::object(&c.name);
    ensure!(!c.temporary, crate::codes::coded("0A000", format!("CREATE TEMPORARY EXTERNAL TABLE: make a temporary view of the files (CREATE TEMP VIEW {name} AS SELECT * FROM read_parquet('…'))")));
    let stored = c.file_type.to_lowercase();
    let (format, function) = match stored.as_str() {
        "parquet" => ("parquet", "read_parquet".to_string()),
        "csv" => ("csv", "read_csv".to_string()),
        "json" | "ndjson" => ("json", "read_json".to_string()),
        "arrow" => ("arrow", "read_arrow".to_string()),
        // (a format an installed extension adds, read by its `read_<format>(…)`, which names it when none does: step 15-6)
        f if crate::ext_names::word_ok(f) && !["delta", "iceberg", "kafka", "share"].contains(&f) => (f, format!("read_{f}")),
        f => bail!(crate::codes::coded("0A000", format!("files stored as {f}: Pondra reads Parquet, CSV, JSON (objects a line, a list of them, or objects over lines), Arrow, and the formats installed extensions add"))),
    };
    let added = !["parquet", "csv", "json", "arrow"].contains(&format);
    let text = |s: &str| format!("'{}'", s.replace('\'', "''"));
    let mut args: Vec<String> = vec![];
    for (k, v) in &c.options {
        let v = match v {
            V::SingleQuotedString(s) | V::DoubleQuotedString(s) => s.clone(),
            V::Number(n, _) => n.to_string(),
            V::Boolean(b) => b.to_string(),
            v => v.to_string(),
        };
        let lower = k.to_lowercase();
        let key = lower.strip_prefix("format.").unwrap_or(&lower);
        let yes = v.eq_ignore_ascii_case("true");
        match (format, key.split("::").next().unwrap_or(key)) {
            ("csv", "has_header") => args.push(format!("header => {yes}")),
            ("csv", "delimiter") => args.push(format!("delim => {}", text(&v))),
            ("csv", "quote" | "escape" | "comment") => args.push(format!("{key} => {}", text(&v))),
            ("csv", "terminator") => args.push(format!("new_line => {}", text(&v))),
            ("csv", "double_quote") => {} // (how quotes inside quotes are written: read either way)
            ("json", "newline_delimited") if yes => {} // (as Pondra reads them)
            ("json", "newline_delimited") => args.push("format => 'array'".to_string()), // (not one a line: a list, or objects over lines, read whole)
            ("csv" | "json", "compression" | "file_compression_type") => args.push(format!("compression => {}", text(&v))), // (read as its reader reads: `ext_names::compression`)
            (_, k) if added && crate::ext_names::word_ok(k) => args.push(format!("{k} => {}", text(&v))), // (the extension's format's own: checked as `read_<format>(…)` is read)
            (_, k) if WRITING.contains(&k) || (format == "parquet" && (PARQUET_WRITING.contains(&k) || k.starts_with("content_defined_chunking") || PARQUET_TUNING.contains(&k))) => {} // (how files are written, or read faster: not what is read)
            _ => bail!(crate::codes::coded("22023", format!("CREATE EXTERNAL TABLE … OPTIONS ('{k}' …): Pondra doesn't read files with it{}", if format == "csv" { " (CSV takes format.has_header, format.delimiter, format.quote, format.escape, format.comment and format.terminator)" } else { "" }))),
        }
    }
    ensure!(!(c.or_replace && c.if_not_exists), crate::codes::coded("42601", "CREATE OR REPLACE EXTERNAL TABLE … IF NOT EXISTS: one or the other"));
    let urls = c.locations.iter().map(|l| located(l)).collect::<Result<Vec<_>>>()?;
    ensure!(!urls.is_empty(), crate::codes::coded("42601", format!("CREATE EXTERNAL TABLE {name}: where are its files? (LOCATION '…')")));
    let parts: Vec<String> = c.table_partition_cols.iter().map(|p| crate::text::object_of(p)).collect();
    let own = |col: &&datafusion::sql::sqlparser::ast::ColumnDef| !parts.contains(&crate::text::ident(&col.name));
    let typed = |cols: Vec<&datafusion::sql::sqlparser::ast::ColumnDef>| cols.iter().map(|col| format!("{}: {}", text(&crate::text::ident(&col.name)), text(&crate::write::sql_type(&col.data_type)))).collect::<Vec<_>>().join(", ");
    let (in_files, keys): (Vec<_>, Vec<_>) = c.columns.iter().partition(own);
    if !in_files.is_empty() {
        args.push(format!("columns => {{{}}}", typed(in_files)));
    }
    match keys.is_empty() {
        false => args.push(format!("hive_types => {{{}}}", typed(keys))), // (its folders' keys, `day=…/`, as declared)
        true if !parts.is_empty() => args.push("hive_partitioning => true".into()),
        true => {}
    }
    let select = match c.columns.is_empty() {
        true => "*".to_string(),
        false => c.columns.iter().map(|col| quoted(&crate::text::ident(&col.name))).collect::<Vec<_>>().join(", "),
    };
    let files = match &urls[..] {
        [u] => text(u),
        us => format!("[{}]", us.iter().map(|u| text(u)).collect::<Vec<_>>().join(", ")),
    };
    let args = std::iter::once(files).chain(args).collect::<Vec<_>>().join(", ");
    Ok(crate::ddl::Ddl::CreateExternal { name, sql: format!("SELECT {select} FROM {function}({args})"), replace: c.or_replace, if_not_exists: c.if_not_exists })
}

/// A write to a stored view: INSERT into CREATE EXTERNAL TABLE's view of a folder is a new file in
/// the folder (`COPY … TO '…/' (APPEND)`, in its format, its folders' keys as folders), as
/// DataFusion's external tables take it: the query, where, and COPY's options. Any other write to
/// a view is refused (it would make a table by that name). None: not a view.
pub async fn view_write(lake: &Lake, stmt: &crate::write::Stmt, scope: &crate::rights::Scope) -> Result<Option<(String, String, BTreeMap<String, String>)>> {
    use crate::write::Stmt;
    let (Stmt::Insert(t, _) | Stmt::InsertInto(t, ..) | Stmt::Update(t, ..) | Stmt::Delete(t, _) | Stmt::AddColumn(t, ..) | Stmt::AddFilled(t, ..) | Stmt::Retype(t, _)) = stmt else { return Ok(None) };
    let Ok((None, name)) = crate::ddl::resolve(lake, t).await else { return Ok(None) };
    let Some(view) = lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await? else { return Ok(None) };
    ensure!(view.external, "{name} is a view: write to the tables it reads");
    let (query, names) = match stmt {
        Stmt::Insert(_, q) => (q, vec![]),
        Stmt::InsertInto(_, n, q) => (q, n.clone()),
        _ => bail!("{name} is a view of files (CREATE EXTERNAL TABLE): UPDATE, DELETE and ALTER change a lake's tables; INSERT adds a file to a view of a folder"),
    };
    let expanded = crate::routines::expand_stored(lake, &view.sql, scope).await?;
    let spec = match &self::names(&expanded)[..] {
        [one] => spec(one).context("its files")?,
        _ => bail!(crate::codes::coded("42809", format!("{name}: a view of several reads"))),
    };
    let folder = match &spec.urls[..] {
        [u] if u.ends_with('/') => u.clone(),
        _ => bail!(crate::codes::coded("42809", format!("INSERT INTO {name}: it reads {} — a view of a folder takes INSERTs, each a new file in it (LOCATION '…/')", spec.urls.join(", ")))),
    };
    // Its columns, in order and by type: the rows go as the view reads them (the files' order is
    // CSV's, their names Parquet's and JSON's).
    let ctx = crate::query::session_for(lake, &format!("SELECT * FROM {}", crate::write::sql_name(&name)), "", None, scope).await?;
    let fields = ctx.sql(&format!("SELECT * FROM {} LIMIT 0", crate::write::sql_name(&name))).await?.schema().fields().clone();
    let given: Vec<String> = if names.is_empty() { fields.iter().map(|f| f.name().clone()).collect() } else { names };
    if let Some(n) = given.iter().find(|n| !fields.iter().any(|f| f.name() == *n)) {
        bail!("{name} has no column {n}");
    }
    let select = fields.iter().map(|f| {
        let n = quoted(f.name());
        let t = f.data_type().to_string().replace('\'', "''");
        match given.contains(f.name()) {
            true => format!("arrow_cast({GIVEN}.{n}, '{t}') AS {n}"),
            false => format!("arrow_cast(NULL, '{t}') AS {n}"),
        }
    }).collect::<Vec<_>>().join(", ");
    let aliases = given.iter().map(|n| quoted(n)).collect::<Vec<_>>().join(", ");
    let rows = format!("SELECT {select} FROM ({query}) AS {GIVEN}({aliases})");
    let mut options = BTreeMap::from([("format".to_string(), spec.format.clone()), ("append".to_string(), "true".to_string())]);
    if let Some(c) = spec.options.get("compression") {
        options.insert("compression".into(), c.clone()); // (a folder of compressed files gets compressed ones: named as they are read)
    }
    if spec.format == "csv" {
        // (the header and delimiter the folder's files are read with, as they show, `file_shape::settled`: the spec's own when it has none)
        let read_as = meta(lake, &crate::ext_names::name(&spec), scope).await?.and_then(|m| m.ext).unwrap_or(spec.clone());
        options.insert("header".into(), read_as.options.get("header").cloned().unwrap_or_else(|| "true".into()));
        if let Some(d) = read_as.options.get("delim").or(read_as.options.get("sep")).or(read_as.options.get("delimiter")) {
            options.insert("delimiter".into(), d.clone());
        }
    }
    match spec.options.get("hive_types") {
        Some(h) => _ = options.insert("partition_by".into(), crate::text::list_of(&crate::write::declared(h).await?.iter().map(|f| f.name().clone()).collect::<Vec<_>>())), // (its folders' keys: a folder a value)
        None => ensure!(spec.options.get("hive_partitioning").is_none_or(|v| v == "false"), crate::codes::coded("22023", format!("INSERT INTO {name}: its folders' keys aren't declared (CREATE EXTERNAL TABLE {name} (…, day DATE) … PARTITIONED BY (day))"))),
    }
    Ok(Some((rows, folder, options)))
}

/// How files are written, not read: options CREATE EXTERNAL TABLE takes for DataFusion's INSERT
/// and COPY, which don't change what a query reads.
const WRITING: [&str; 12] = ["quote_style", "null_value", "date_format", "datetime_format", "timestamp_format", "timestamp_tz_format", "time_format",
    "ignore_leading_whitespace", "ignore_trailing_whitespace", "compression", "compression_level", "write_batch_size"];
const PARQUET_WRITING: [&str; 19] = ["max_row_group_size", "data_page_row_count_limit", "data_pagesize_limit", "dictionary_enabled", "dictionary_page_size_limit",
    "statistics_enabled", "max_statistics_size", "created_by", "column_index_truncate_length", "statistics_truncate_length", "bloom_filter_on_write",
    "bloom_filter_fpp", "bloom_filter_ndv", "writer_version", "encoding", "allow_single_file_parallelism", "maximum_parallel_row_group_writers",
    "maximum_buffered_record_batches_per_stream", "skip_arrow_metadata"];
/// How DataFusion reads Parquet faster: Pondra decides these itself.
const PARQUET_TUNING: [&str; 8] = ["pushdown_filters", "reorder_filters", "enable_page_index", "pruning", "skip_metadata", "metadata_size_hint", "bloom_filter_on_read", "schema_force_view_types"];

/// A LOCATION as a read takes it: a URL as written; a path on this machine made whole, and a
/// folder there ending in `/` (its files). A client over the network has no folder on the server,
/// so its relative name stays as written and is read where it reads every relative name, in the
/// lake's files (`for_caller`), as a view over `'x.csv'` is; one that leaves them is refused here.
fn located(l: &str) -> Result<String> {
    read_here(l)?;
    if let Some(through) = crate::connections::place(l) {
        return Ok(through); // (a connection's files: '@drop/sales/')
    }
    if scheme(l).is_some() {
        return Ok(l.to_string());
    }
    if let Some(relative) = crate::lake_files::relative("", l).filter(|_| !owner()) {
        return relative.and_then(|_| ROOT.try_with(|root| crate::lake_files::relative(root, l)).ok().flatten().unwrap_or_else(|| Ok(l.to_string())));
    }
    let whole = crate::ddl::full(l)?;
    Ok(match l.ends_with('/') || std::path::Path::new(&whole).is_dir() {
        true => format!("{whole}/"),
        false => whole,
    })
}

// ---------------------------------------------------------------- the table they make

pub use crate::codes::said;

/// Run `f`, a statement of a script, with a listing of its own: a file the one before it wrote is there.
pub fn anew<F: std::future::Future>(f: F) -> impl std::future::Future<Output = F::Output> { LISTED.scope(Default::default(), f) }

/// Does this table read files only the node's machine has: a path its owner gave, or a share's links (as its node got
/// them)? Such a query stays on it. The lake's own files, which a reader's relative name reads (`for_caller`), every node
/// reads, so a query of them spreads as one of its tables does.
pub fn local(lake: &Lake, table: &str) -> bool {
    spec(table).is_some_and(|s| s.format == "share" || for_caller(lake, s).map_or(true, |s| s.urls.iter().any(|u| scheme(u).is_none_or(|s| s == "file") && !own_file(lake, u))))
}

/// A table by name: this lake's, or the files an `ext:` name reads (checked: see `check`).
pub async fn meta(lake: &Lake, table: &str, scope: &crate::rights::Scope) -> Result<Option<TableMeta>> {
    if !is(table) {
        let Some(m) = lake.cat.meta(&crate::store::table_key(table)).await? else { return Ok(None) };
        return own(lake, table, m, scope).await.map(Some);
    }
    let spec = for_caller(lake, spec(table).context("not a table of files")?)?;
    check(lake, &spec, scope).await?;
    if let Ok(Some(m)) = LISTED.try_with(|l| l.borrow().tables.get(table).cloned()) {
        return Ok(Some(m));
    }
    let m = match retyped_meta(&spec).await? {
        Some(m) => m,
        None => resolve(lake, &spec, scope).await?,
    };
    keep(table, &m);
    Ok(Some(m))
}

/// This lake's table `m`, as its entry says it: an own table's metadata as its current metadata lists it (`table_formats::current`).
async fn own(lake: &Lake, table: &str, m: Arc<TableMeta>, scope: &crate::rights::Scope) -> Result<TableMeta> {
    Ok(Arc::unwrap_or_clone(match m.kept_by() {
        Some(_) => crate::table_formats::current(lake, table, &m, scope).await?,
        None => m,
    }))
}

/// Each of `tables` there is, as `meta` reads it, and the log's end: this lake's entries and the end are of one commit
/// (`Lake::get_ended`), so tables that one commit wrote show it together.
pub async fn metas(lake: &Lake, tables: &[String], scope: &crate::rights::Scope) -> Result<(Vec<(String, TableMeta)>, u64)> {
    let keys: Vec<String> = tables.iter().filter(|t| !is(t)).map(|t| crate::store::table_key(t)).collect();
    let (found, end) = lake.get_ended(&keys).await?;
    let mut found = keys.iter().zip(found);
    let mut out = vec![];
    for t in tables {
        let m = match is(t) {
            true => meta(lake, t, scope).await?,
            false => match found.next().and_then(|(k, raw)| Some((k, raw?))) {
                Some((k, raw)) => Some(own(lake, t, lake.cat.parsed(k, &raw)?, scope).await?),
                None => None,
            },
        };
        out.extend(m.map(|m| (t.clone(), m)));
    }
    Ok((out, end))
}

/// `table`'s listing, for the rest of the statement.
pub(crate) fn keep(table: &str, m: &TableMeta) { _ = LISTED.try_with(|l| l.borrow_mut().tables.insert(table.to_string(), m.clone())); }

/// The coordinator's list of the tables of files among `tables`, for its slices.
pub async fn of(lake: &Lake, tables: &[String], scope: &crate::rights::Scope) -> Result<Vec<(String, TableMeta)>> {
    let (mut out, files) = (vec![], tables.iter().filter(|t| is(t)).cloned().collect::<Vec<_>>());
    for t in files {
        let m = meta(lake, &t, scope).await?.expect("files");
        out.push((t, m));
    }
    Ok(out)
}

/// A node's share of a spread query: its coordinator's list, and the stores to read them through.
pub async fn prime(lake: &Lake, tables: &[(String, TableMeta)], scope: &crate::rights::Scope) -> Result<()> {
    for (t, m) in tables {
        for u in m.ext.as_ref().map(|s| s.urls.clone()).unwrap_or_default() {
            OWNER.scope(true, register(lake, &u, scope)).await?;
        }
        if let Some((s, prime)) = m.ext.as_ref().and_then(|s| Some((s, crate::table_formats::named(&s.format)?.prime?))) {
            OWNER.scope(true, prime(lake, s, m, scope)).await?;
        }
        keep(t, m);
    }
    Ok(())
}

/// The spec's names as this caller reads them. The program that started the node reads its own folder, relative names
/// too, as DuckDB does, so its names stay as they are. A client over the network has no folder on the server, so its
/// relative names are read where a page reads them: in the lake's files (`lake_files::relative`, `PUT /files/…`'s
/// place). A URL with a scheme, or an absolute path, stays as it is, and `check` decides it.
fn for_caller(lake: &Lake, spec: Spec) -> Result<Spec> {
    spec.urls.iter().try_for_each(|u| read_here(u))?; // (before `lake_files::relative` could make a blob URL a lake's file)
    if owner() {
        return Ok(spec);
    }
    let root = format!("{}/", lake.url.trim_end_matches('/'));
    let urls = spec.urls.iter().map(|u| crate::lake_files::relative(&root, u).unwrap_or_else(|| Ok(u.clone()))).collect::<Result<Vec<_>>>()?;
    Ok(Spec { urls, ..spec })
}

/// May this caller read these files? A path on this machine: only the program that started the
/// node. A URL: with the secret whose scope covers it (an admin made it: the grant), or, if none
/// does, only that program again, with the node's own credentials.
pub async fn check(lake: &Lake, spec: &Spec, scope: &crate::rights::Scope) -> Result<()> {
    spec.urls.iter().try_for_each(|u| off_page(u))?;
    if reads_any_url() {
        return Ok(());
    }
    spec.urls.iter().try_for_each(|u| shown_file(lake, u, scope))?;
    if spec.urls.iter().all(|u| own_file(lake, u) || own_stage(lake, u, scope)) {
        return Ok(()); // (the lake's own files, or the caller's own staged rows: whoever reads the lake reads them, as GET /files/… does)
    }
    if let (Some(c), Some(name), [url]) = (Catalogs::get(), spec.options.get("catalog"), &spec.urls[..]) {
        if (c.signed)(lake, name, url, scope).await? {
            return Ok(()); // (an AWS catalog: whoever may use its attachment's secret)
        }
    }
    let secrets = list(lake).await?;
    spec.urls.iter().try_for_each(|u| allowed(&secrets, u, scope))
}

/// Is `u` in the lake's own files (`PUT /files/…`, `files()`)? Written out whole, with no `..`. `leaves` also takes
/// `%2E%2E`: the url crate and DataFusion collapse an escaped `..` as they do a plain one, so without it a name read
/// through `files/%2E%2E/` would reach past the grants on the lake's tables.
fn own_file(lake: &Lake, u: &str) -> bool {
    let area = format!("{}/files/", lake.url.trim_end_matches('/'));
    let u = if area.starts_with('/') { u.strip_prefix("file://").unwrap_or(u) } else { u }; // (a local lake's URL is a bare path; a file listed in it, as COPY INTO reads it again, is `file:///…`)
    u.starts_with(&area) && !crate::lake_files::leaves(&u[area.len()..])
}

/// `files::shown` of a file or a folder `u` names in the lake's own files. Its name is the one its listing reads (`listing_url`: a
/// URL's escapes decoded, a glob's folder), so no spelling of a URL is another name here than there.
fn shown_file(lake: &Lake, u: &str, scope: &crate::rights::Scope) -> Result<()> {
    if !own_file(lake, u) || scope.shows_code() {
        return Ok(());
    }
    let of = |u: &str| anyhow::Ok(crate::ext_names::listing_url(u)?.prefix().to_string());
    let (name, files) = (of(u)?, of(&format!("{}/files/", lake.url.trim_end_matches('/')))?);
    match name.strip_prefix(&files) {
        Some(rest) => crate::files::shown(&format!("files{rest}"), scope),
        None => Ok(()), // (`own_file` holds it in `files/`)
    }
}

/// Where a file of a name is kept (`ext_names::listed`'s `places`): one of the lake's own (`files/<name>` under its root) as
/// `store::spellings` gives it (as it is put, and as it was escaped before 12-22), any other at its path (`ext_names::outside`).
/// A name that leaves the lake's files is none, as `own_file` refuses it.
fn lake_places(lake: &Lake) -> impl Fn(&str) -> Vec<object_store_df::path::Path> + Sync + '_ {
    let root = root_of(&lake.url);
    move |raw| {
        let prefix = if root.is_empty() { String::new() } else { format!("{root}/") };
        let Some(rest) = raw.strip_prefix(&prefix).filter(|r| r.starts_with("files/")) else { return crate::ext_names::outside(raw) };
        if crate::lake_files::leaves(rest) {
            return vec![];
        }
        let (now, before) = crate::store::spellings(rest);
        let other = (before != now).then_some(before); // (most names have one spelling: a folder is listed once)
        std::iter::once(now).chain(other).filter_map(|p| object_store_df::path::Path::parse(format!("{prefix}{p}")).ok()).collect()
    }
}

/// A lake's root in its store, as a path: the folder after a bucket's name (`s3://b/x` is `x`), or a disk's path without its `/`.
fn root_of(url: &str) -> String {
    let path = match url.split_once("://") {
        Some((_, rest)) => rest.split_once('/').map_or("", |(_, p)| p),
        None => url,
    };
    path.trim_matches('/').to_string()
}

/// Is `u` in the caller's own staged rows (`stage/<its slug>/`, `auth::page_creates`): the folder a joined page stages its
/// INSERT's files in, which only its own user's staged INSERT reads (`writer::insert_staged`)? Nobody else's slug is read, and
/// no `..` either. A caller with no slug reads none (`Scope::slug`).
fn own_stage(lake: &Lake, u: &str, scope: &crate::rights::Scope) -> bool {
    let Some(me) = scope.slug() else { return false };
    let area = format!("{}/stage/{me}/", lake.url.trim_end_matches('/'));
    u.starts_with(&area) && !crate::lake_files::leaves(&u[area.len()..])
}

/// May the caller read `url`, a file a catalog named (a REST table's metadata), as `check` asks of a
/// spec's own URLs? A catalog that vouches for its files' credentials is asked nothing here.
pub async fn check_url(lake: &Lake, url: &str, scope: &crate::rights::Scope) -> Result<()> {
    check_urls(lake, &[url], scope).await
}

/// May the caller read `urls`, files a table's own metadata names by their whole URL (an Iceberg table's manifest list and
/// manifests, a Delta checkpoint's sidecars), before the node reads them with its own credentials? Asked as `check_url`
/// asks, with the secrets read once. A file under the location a catalog vouched for (`catalogs::scoped`) needs none.
pub async fn check_urls(lake: &Lake, urls: &[&str], scope: &crate::rights::Scope) -> Result<()> {
    urls.iter().try_for_each(|u| off_page(u))?; // (as `check` does: before anything is listed, for the owner too)
    if KEPT_FOLDER.try_with(|_| ()).is_ok() {
        // (before any shortcut: what the resolver caches for an own table never depends on who resolved it first)
        if let Some(u) = urls.iter().find(|u| !kept_file(lake, u)) {
            return Err(crate::codes::coded("0A000", format!("{u} is outside the folder of the table whose metadata names it: use a path inside that folder")));
        }
    }
    if reads_any_url() {
        return Ok(());
    }
    urls.iter().try_for_each(|u| shown_file(lake, u, scope))?;
    let asked: Vec<&str> = urls.iter().copied().filter(|u| !own_file(lake, u) && !kept_file(lake, u) && delegated(u).is_none()).collect();
    if asked.is_empty() {
        return Ok(());
    }
    let secrets = list(lake).await?;
    asked.into_iter().try_for_each(|u| allowed(&secrets, u, scope))
}

/// Refuses a URL with a `..` in its path: the url crate collapses it, which would leave the folder that a secret's SCOPE, a
/// connection or a lake names, each compared by its letters (`within`).
pub(crate) fn in_its_folder(u: &str) -> Result<()> {
    ensure!(!crate::lake_files::leaves(u), crate::codes::coded("42501", format!("{u}: write the path as it is, with no `.` or `..` in it")));
    Ok(())
}

fn allowed(secrets: &[(String, Secret)], u: &str, scope: &crate::rights::Scope) -> Result<()> {
    off_page(u)?;
    if scheme(u).is_some_and(|s| s != "file") {
        in_its_folder(u)?;
    }
    if crate::connections::named_in(u).is_some() {
        return through(u, "READ", scope);
    }
    match scheme(u).filter(|s| *s != "file") {
        None => return Err(crate::codes::coded("42501", format!("{u} is a path on the server's own disk, which a client reads only through a node it started itself (the `pondra` shell, `pondra sql`, `connect()` of a lake): read it there, or from a bucket (s3://, gs://, az://, https://)"))),
        Some(_) => match covering(secrets, u, scope) {
            None => return Err(crate::codes::coded("42501", uncovered(u))),
            Some((_, s)) if s.temporary && !s.trusted => crate::net::check(&url::Url::parse(u)?)?, // (`register` holds its store to the public internet)
            Some(_) => {}
        },
    }
    Ok(())
}

/// May the caller use the connection `u` is read or written through (`cn://drop/…`, `'@drop/…'`) for `privilege`, READ or
/// WRITE? Granted to it, a role of its or public; a token's and a superuser's, always. Its secret is the connection's to
/// lend: the caller needs no USAGE on it.
pub(crate) fn through(u: &str, privilege: &str, scope: &crate::rights::Scope) -> Result<()> {
    let name = crate::connections::named_in(u).unwrap_or_default();
    ensure!(owner() || scope.may_use("connection", name, &crate::rights::Privilege::of(privilege)),
        crate::codes::coded("42501", format!("'@{name}/…': {privilege} on connection {name} isn't granted to this user (an admin grants it: GRANT {privilege} ON CONNECTION {name} TO …)")));
    Ok(())
}

/// Another engine's table names its files wherever it likes (Iceberg's by their whole URL):
/// each must be one this caller may read, as the table is. A folder under `vouched` (a catalog's
/// table's location, whose credentials its catalog vouched for) needs no secret.
async fn check_files(lake: &Lake, m: &TableMeta, vouched: Option<&str>, scope: &crate::rights::Scope) -> Result<()> {
    if reads_any_url() {
        return Ok(());
    }
    let secrets = list(lake).await?;
    let mut folders: Vec<&str> = m.files.iter().flat_map(|f| {
        let deletes = f.outside.iter().flat_map(|o| o.deletes.iter()).filter_map(|d| match d {
            crate::scan::Delete::Vector { path, .. } | crate::scan::Delete::Blob { path, .. } | crate::scan::Delete::Positions { path, .. } | crate::scan::Delete::Equality { path, .. } => Some(path.as_str()),
            crate::scan::Delete::Inline { .. } => None,
        });
        std::iter::once(f.path.as_str()).chain(deletes)
    }).map(|p| &p[..p.rfind('/').unwrap_or(p.len())])
    .filter(|d| !vouched.is_some_and(|v| format!("{}/", d.replacen("s3a://", "s3://", 1)).starts_with(v))) // (`v` ends in `/`: a folder beside the location isn't in it)
    .collect();
    folders.sort_unstable();
    folders.dedup();
    // (a data folder the client put in the lake's files is the lake's, as its files are: `own_file` says so, and only
    // a name that stays in `files/` passes it, so a table there reads as a page reads it)
    folders.iter().try_for_each(|d| shown_file(lake, &format!("{d}/"), scope))?;
    folders.into_iter().filter(|d| !own_file(lake, &format!("{d}/"))).try_for_each(|d| allowed(&secrets, &format!("{d}/"), scope))
}

/// What to do about a URL no secret covers: the statement that would, for its store.
pub(crate) fn uncovered(u: &str) -> String {
    let (kind, keys) = match scheme(u) {
        Some("gs" | "gcs") => ("gcs", "SERVICE_ACCOUNT_KEY '…'"),
        Some("az" | "azure" | "abfs" | "abfss") => ("azure", "CONNECTION_STRING '…'"),
        Some("http" | "https") => ("http", "BEARER_TOKEN '…'"),
        Some("kafka") => ("kafka", "SECURITY_PROTOCOL 'SASL_SSL', USERNAME '…', PASSWORD '…'"),
        _ => ("s3", "KEY_ID '…', SECRET '…'"),
    };
    format!("no secret covers {u}: an admin makes one (CREATE SECRET name (TYPE {kind}, {keys}, SCOPE '{}'))", root(u).unwrap_or_default())
}

/// A URL as a refusal names it: a lake's own file as `files/orders.csv`, never the lake's URL in front of it (a page
/// names its files the same way).
fn shown<'a>(lake: &Lake, u: &'a str) -> &'a str {
    u.strip_prefix(&format!("{}/", lake.url.trim_end_matches('/'))).unwrap_or(u)
}

/// The `types` a spec's read names (`read_csv`'s, kept as `"zip" VARCHAR, …`): each column and the type it is read as.
/// A statement parses each text once (`declared` builds a session of its own for it): every file a statement reads
/// with the same `types` gets the same answer, and the settings it reads them under don't change within the statement.
async fn types_of(spec: &Spec) -> Result<Option<Vec<(String, datafusion::arrow::datatypes::DataType)>>> {
    let Some(t) = spec.options.get("types") else { return Ok(None) };
    if let Ok(Some(hit)) = LISTED.try_with(|l| l.borrow().types.get(t).cloned()) {
        return Ok(Some(hit));
    }
    let types: Vec<(String, datafusion::arrow::datatypes::DataType)> = crate::write::declared(t).await?.iter().map(|f| (f.name().clone(), f.data_type().clone())).collect();
    _ = LISTED.try_with(|l| l.borrow_mut().types.insert(t.clone(), types.clone()));
    Ok(Some(types))
}

/// A typed read's metadata (`read_csv`'s `types`), from the plain spec's listing in this statement (`columns_of` plans
/// the plain read first): the same files, and the schema `resolve` gives, with the same `retyped`. None (`resolve` does
/// it) when the plain table isn't listed, or has no files, or its files are in folders (their keys are `resolve`'s).
async fn retyped_meta(spec: &Spec) -> Result<Option<TableMeta>> {
    let Some(types) = types_of(spec).await? else { return Ok(None) };
    let plain = Spec { options: spec.options.iter().filter(|(k, _)| k.as_str() != "types").map(|(k, v)| (k.clone(), v.clone())).collect(), ..spec.clone() };
    let Ok(Some(listed)) = LISTED.try_with(|l| l.borrow().tables.get(&crate::ext_names::name(&plain)).cloned()) else { return Ok(None) };
    if listed.files.is_empty() || listed.files.iter().any(|f| !f.part.is_empty()) {
        return Ok(None);
    }
    let Ok(schema) = listed.schema() else { return Ok(None) };
    let schema = crate::ext_names::retyped(&schema, &types, spec.format == "json")?;
    // (with the options the plain listing found in the files, `file_shape::settled`, and the types)
    let options = listed.ext.iter().flat_map(|e| &e.options).chain(&spec.options).map(|(k, v)| (k.clone(), v.clone())).collect();
    Ok(Some({ let mut entry = TableMeta::with_columns(crate::ext_names::named(schema.fields())); entry.files = listed.files; entry.ext = Some(Spec { options, ..spec.clone() }); entry }))
}

/// What an `ext:` table reads that is neither files nor another engine's table, under its connection type's name: a Kafka
/// topic, a Delta Sharing share. Its extension adds it (`Sources`).
pub struct Source {
    pub format: &'static str,
    /// The table as it is now: its files (a topic's partitions, a share's links: the provider's, ADR-046) and columns.
    pub resolve: for<'a> fn(&'a Lake, &'a Spec, &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<TableMeta>>,
    /// Its rows, read its own way (a topic's records); None: as another engine's table's files are (`scan::read`).
    #[allow(clippy::type_complexity)]
    pub read: Option<for<'a> fn(&'a Lake, &'a datafusion::prelude::SessionContext, &'a [&'a DataFile], &'a datafusion::arrow::datatypes::SchemaRef, &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<datafusion::prelude::DataFrame>>>,
    /// The options ATTACH keeps, from those it was given (a share's token kept as a secret).
    #[allow(clippy::type_complexity)]
    pub accept: Option<for<'a> fn(&'a Lake, &'a str, &'a str, BTreeMap<String, String>, &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<BTreeMap<String, String>>>>,
    /// COPY … TO a URL that starts with this (`kafka://`): the rows written there.
    #[allow(clippy::type_complexity)]
    pub copy_to: Option<(&'static str, for<'a> fn(&'a Lake, datafusion::prelude::DataFrame, &'a str, &'a BTreeMap<String, String>, &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<serde_json::Value>>)>,
}

/// The registry's sources (`Source`).
#[derive(Default)]
pub struct Sources(Vec<&'static Source>);

impl crate::registry::Section for Sources {
    const NAME: &'static str = "sources";

    fn check(&self, _: &crate::registry::Registry) -> Result<(), String> {
        let mut seen = std::collections::HashSet::new();
        match self.0.iter().find(|s| !seen.insert(s.format)) {
            Some(s) => Err(format!("{}: two sources of one name", s.format)),
            None => Ok(()),
        }
    }
}

impl Sources {
    pub fn add(&mut self, s: &'static Source) { self.0.push(s) }
}

/// The source of `format`, if an extension adds one.
pub fn source(format: &str) -> Option<&'static Source> { crate::registry::get().find::<Sources>()?.0.iter().copied().find(|s| s.format == format) }

/// The writer of COPY … TO `to`, when a source's URL starts it (`kafka://`).
#[allow(clippy::type_complexity)]
pub fn sink(to: &str) -> Option<for<'a> fn(&'a Lake, datafusion::prelude::DataFrame, &'a str, &'a BTreeMap<String, String>, &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<serde_json::Value>>> {
    crate::registry::get().find::<Sources>()?.0.iter().find_map(|s| s.copy_to.filter(|(at, _)| to.starts_with(at)).map(|(_, f)| f))
}

/// The files, their schema, and (Parquet) each file's rows and column ranges from its footer.
async fn resolve(lake: &Lake, spec: &Spec, scope: &crate::rights::Scope) -> Result<TableMeta> {
    if let Some(s) = source(&spec.format) {
        let mut entry = (s.resolve)(lake, spec, scope).await?;
        entry.ext = Some(spec.clone());
        return Ok(entry);
    }
    if let Some(f) = crate::table_formats::named(&spec.format) {
        if f.past.iter().any(|o| spec.options.contains_key(*o)) {
            crate::table_formats::may(&crate::ext_names::readable(&crate::ext_names::name(spec)), &spec.format, crate::table_formats::Ability::AsOf)?; // (11-14 audit L8)
        }
        let r = (f.resolve)(lake, spec, scope).await?; // (another engine's table: its format's entry)
        check_files(lake, &r.meta, r.vouched.as_deref(), scope).await?;
        let mut entry = r.meta;
        if let Some(then) = r.then {
            then(&mut entry);
        }
        entry.ext = Some(spec.clone());
        return Ok(entry);
    }
    let ctx = lake.session();
    crate::ext_names::formats_into(lake, &ctx, &spec.format).await?; // (a format an installed extension adds: its part, step 15-6)
    let state = ctx.state();
    file_format(spec, &state)?; // (a format or an option no file is read by is refused before anything is registered)
    let mut opened = vec![]; // (each store's root, and what this caller's was opened with)
    for u in &spec.urls {
        opened.push((root(u), register(lake, u, scope).await?));
    }
    let undeclared = !spec.options.contains_key("columns");
    let found = crate::ext_names::listed(&state, spec, &lake_places(lake), |u| undeclared.then(|| crate::codes::coded("42P01", format!("no file matches {}", shown(lake, u))))).await?;
    // (an extension's format may read the same bytes another way from its next version on; and a type written out is read by the
    // caller's settings: a TIMESTAMPTZ is in its time zone)
    let typed = ["columns", "hive_types", "types"].iter().any(|o| spec.options.contains_key(*o)) && (crate::set::any() || crate::set::zone().is_some());
    let kept = (!typed && state.config().get_extension::<crate::ext_names::Formats>().is_none()).then(|| lake.state::<crate::seen_files::Kept>()).transpose()?;
    // (what one caller's keys found isn't told to another's, who may list the files and not read them)
    let name = opened.iter().fold(crate::ext_names::name(spec), |name, (_, word)| name + " " + word);
    let (columns, files, settled) = match kept.as_ref().and_then(|k| k.of(&name, &found)) {
        Some(table) => table,
        None => {
            let (listed, asked) = (found.iter().map(|f| f.object.clone()).collect(), found.iter().map(|f| f.asked).min().unwrap_or(0));
            let mut table = found_to_be(&state, spec, found).await?;
            for f in &mut table.1 {
                let store = root(&f.path);
                if let (Some(v), Some((_, word))) = (&mut f.version, opened.iter().rfind(|(root, _)| *root == store)) {
                    v.store = word.clone();
                }
            }
            kept.inspect(|k| k.put(name, listed, asked, &table));
            table
        }
    };
    Ok({ let mut entry = TableMeta::with_columns(columns); entry.files = files; entry.ext = Some(settled); entry }) // (what the files show: the rows are read with it)
}

/// The table that a spec's files, listed as `found`, are read as.
async fn found_to_be(state: &datafusion::execution::SessionState, spec: &Spec, found: Vec<crate::ext_names::Found>) -> Result<crate::ext_names::Table> {
    // Columns declared (`columns => {'id': 'BIGINT', …}`, CREATE EXTERNAL TABLE's): the table's.
    let declared = match spec.options.get("columns") {
        Some(c) => Some(crate::write::declared(c).await?),
        None => None,
    };
    // The folders' keys' types (`hive_types => {'day': 'DATE'}`, DuckDB's): typed as declared, and
    // columns even before a folder has files.
    let hive_types = match spec.options.get("hive_types") {
        Some(c) => crate::write::declared(c).await?,
        None => vec![],
    };
    crate::ext_names::table_of(state, spec, found, declared, &hive_types, types_of(spec).await?.as_deref()).await
}

/// The files a spec's path names, as `resolve` lists them (a glob, or a folder's files of the
/// format): each one's full URL and its listing (its e-tag, size and time), sorted by name. Checked
/// as a table's files are: a path of this machine only for the program that started the node.
pub(crate) async fn objects(lake: &Lake, spec: &Spec, scope: &crate::rights::Scope) -> Result<Vec<(String, object_store_df::ObjectMeta)>> {
    let spec = for_caller(lake, spec.clone())?;
    check(lake, &spec, scope).await?;
    let u = &spec.urls[0];
    register(lake, u, scope).await?;
    let state = lake.session().state();
    let first = Spec { urls: vec![u.clone()], ..spec.clone() };
    let found = listed(&state, &first, &lake_places(lake), |_| None).await?;
    Ok(found.into_iter().map(|f| (f.full(), f.object)).collect())
}

/// Whether `read` reads a spec's files with `scan::read`, which reads a member's splits of them by byte ranges
/// (`scan::Ranges`, step 11.9): another engine's table, a share, a Parquet file table. Other readers read files whole.
pub fn ranged(spec: &Spec) -> bool { crate::table_formats::is(&spec.format) || matches!(spec.format.as_str(), "share" | "parquet") }

/// `files` of an `ext:` table as a table that the statement's own plan scans (`scan::plain`); None: `read` plans their rows.
pub fn plain(files: &[&DataFile], schema: &datafusion::arrow::datatypes::SchemaRef, spec: &Spec, table: Option<&crate::scan::Table>, cuts: Option<&crate::scan::Ranges>) -> Result<Option<crate::scan::Files>> {
    match ranged(spec) && source(&spec.format).is_none_or(|s| s.read.is_none()) {
        true => crate::scan::plain(files, schema, table, cuts),
        false => Ok(None),
    }
}

/// The rows of `files` of an `ext:` table, as `schema`: DataFusion's own readers, without the hot
/// columns (outside the lake, a file may change under the same name). Parquet and the other files
/// are read by `ext_names::read`, the reader a page shares.
pub async fn read(lake: &Lake, ctx: &datafusion::prelude::SessionContext, files: &[&DataFile], schema: &datafusion::arrow::datatypes::SchemaRef, spec: &Spec, table: Option<&crate::scan::Table>, scope: &crate::rights::Scope) -> Result<datafusion::prelude::DataFrame> {
    let source = source(&spec.format);
    if let Some(read) = source.and_then(|s| s.read) {
        return read(lake, ctx, files, schema, scope).await; // (a topic)
    }
    if crate::table_formats::is(&spec.format) || source.is_some() {
        return crate::scan::read(ctx, files, schema, table).await; // (another engine's table, or a share: its partition values, its deletes)
    }
    crate::ext_names::formats_into(lake, ctx, &spec.format).await?; // (a format an installed extension adds: its part, step 15-6)
    crate::ext_names::read(ctx, files, schema, spec).await
}

// ---------------------------------------------------------------- where they are

/// A URL's store root: scheme and bucket (or container, or host).
fn root(url: &str) -> Option<String> {
    let u = url::Url::parse(url).ok()?;
    Some(format!("{}://{}", u.scheme(), &u[url::Position::BeforeUsername..url::Position::AfterPort]))
}

/// DataFusion reads `url` through a store for its bucket, made with the secret covering it (or,
/// for the node's owner, the node's own credentials). The lake's own bucket keeps its store. Gives what that store was opened
/// with, as a word of its own (`word`; "": a store that is every caller's).
pub(crate) async fn register(lake: &Lake, url: &str, scope: &crate::rights::Scope) -> Result<String> {
    if is_blob(url) {
        return register_blob(lake, url).await.map(|()| String::new()); // (before any secret is listed or covers it)
    }
    if crate::connections::named_in(url).is_some() {
        return connected(lake, url).await;
    }
    let Some(root) = root(url).filter(|_| scheme(url).is_some_and(|s| s != "file" && s != "kafka")) else { return Ok(String::new()) }; // (this machine's: DataFusion's own; a topic: a Kafka client's)
    let lake_root = self::root(&lake.url);
    let attached: Vec<Option<String>> = lake.attached.read().unwrap().iter().map(|(_, o)| self::root(&o.url)).collect();
    if lake_root.as_deref() == Some(root.as_str()) || attached.iter().any(|a| a.as_deref() == Some(root.as_str())) {
        return Ok(String::new()); // (a lake's bucket: its store, the SSD tier's)
    }
    let secrets = list(lake).await?;
    let secret = covering(&secrets, url, scope);
    if secret.is_none() {
        crate::own_keys::look(&root, None).await;
    }
    let made_with = match &secret {
        Some((n, s)) => format!("{n}:{}", s.sealed),
        None => crate::own_keys::made_with(scheme(url)),
    };
    // (a store made with a session's own secret is that session's alone: in the lake's runtime it would be read through by whoever
    // reads the bucket at the time, and theirs by it)
    let (lakes, own) = (lake.state::<Stores>()?, crate::temp::stores());
    let temporary = secret.as_ref().is_some_and(|(_, s)| s.temporary);
    let stores = if temporary { own.as_ref().with_context(|| format!("{url}: the secret it was to be read with was dropped meanwhile"))? } else { &lakes };
    if let Some(own) = own.as_ref().filter(|_| !temporary) {
        own.let_go(&root); // (its statement reads the bucket as the lake does from here)
    }
    let word = word(&made_with);
    if stores.with(&root).as_ref() == Some(&made_with) {
        return Ok(word);
    }
    let params = secret.as_ref().map(|(n, s)| open(n, s)).transpose()?;
    let to = if secret.as_ref().is_some_and(|(_, s)| s.temporary && !s.trusted) { For::Public } else { For::Files };
    if params.is_some() {
        crate::own_keys::look(&root, params.as_ref()).await;
    }
    let store = build(&url::Url::parse(&root)?, params.as_ref(), to)?;
    let store: Arc<dyn object_store_df::ObjectStore> = Arc::new(crate::cache::CachedStore::files(store)); // (a file's ranges kept by its version)
    if !temporary {
        lake.rt.register_object_store(&url::Url::parse(&root)?, store.clone());
    }
    stores.made(root, made_with, store);
    Ok(word)
}

/// Each store of files by its root, with what it was made with: a bucket's (`register`), and a connection's (`connected`), made again
/// when its secret or its definition changes. A lake's (`lake_state.rs`) are registered in its runtime; a session's are those it made
/// with a TEMPORARY SECRET, which its own statements read through alone (`over`).
#[derive(Default)]
pub struct Stores(Mutex<HashMap<String, (String, Arc<dyn object_store_df::ObjectStore>)>>);

impl crate::lake_state::LakeState for Stores {
    const NAME: &'static str = "file_stores";
    const ABOUT: &'static str = "what each store of the lake's files was made with (its secret, or its connection), so it is made again when that changes";
    fn make() -> Self {
        Stores::default()
    }
}

impl Stores {
    /// What the store at `root` was made with, if it was made.
    fn with(&self, root: &str) -> Option<String> { self.at(root).map(|(with, _)| with) }

    fn at(&self, root: &str) -> Option<(String, Arc<dyn object_store_df::ObjectStore>)> { self.held().get(root).cloned() }

    fn held(&self) -> std::sync::MutexGuard<'_, HashMap<String, (String, Arc<dyn object_store_df::ObjectStore>)>> { self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) }

    /// The store at `root` is `store`, made with `with`.
    fn made(&self, root: String, with: String, store: Arc<dyn object_store_df::ObjectStore>) { _ = self.held().insert(root, (with, store)); }

    fn let_go(&self, root: &str) { _ = self.held().remove(root); }

    /// `rt`, a lake's, for the statements of the session these are: a bucket one of these is of is read through it.
    pub(crate) fn over(self: Arc<Self>, rt: &datafusion::execution::runtime_env::RuntimeEnv) -> Arc<datafusion::execution::runtime_env::RuntimeEnv> {
        let stores = Over { own: self, lakes: rt.object_store_registry.clone() };
        Arc::new(datafusion::execution::runtime_env::RuntimeEnv { object_store_registry: Arc::new(stores), ..rt.clone() })
    }
}

/// A session's own stores before its lake's (`Stores::over`).
struct Over {
    own: Arc<Stores>,
    lakes: Arc<dyn datafusion::execution::object_store::ObjectStoreRegistry>,
}

impl std::fmt::Debug for Over {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "a session's stores over {:?}", self.lakes) }
}

impl datafusion::execution::object_store::ObjectStoreRegistry for Over {
    fn register_store(&self, url: &url::Url, store: Arc<dyn object_store_df::ObjectStore>) -> Option<Arc<dyn object_store_df::ObjectStore>> { self.lakes.register_store(url, store) }
    fn deregister_store(&self, url: &url::Url) -> datafusion::common::Result<Arc<dyn object_store_df::ObjectStore>> { self.lakes.deregister_store(url) }
    fn get_store(&self, url: &url::Url) -> datafusion::common::Result<Arc<dyn object_store_df::ObjectStore>> {
        match root(url.as_str()).and_then(|r| self.own.at(&r)) {
            Some((_, store)) => Ok(store),
            None => self.lakes.get_store(url),
        }
    }
}

/// The store `url` is read through, for the statement running here: its session's own, or the lake's.
pub(crate) fn opened(lake: &Lake, url: &ListingTableUrl) -> Result<Arc<dyn object_store_df::ObjectStore>> {
    match crate::temp::stores() {
        Some(own) => Ok(own.over(&lake.rt).object_store(url)?),
        None => lake.object_store(url),
    }
}

/// What a store was made with, as the word it goes by where what its files hold is kept (`hot::key`, `seen_files.rs`): no secret's own text.
fn word(made_with: &str) -> String { crate::users::sha256(made_with)[..16].to_string() }

/// The store that `url` is read through, if it is still the one that goes by `opened` (`register`'s word): what is read for a statement
/// later than in it asks for it so, as the secret may be another by then. None is found for what a session read with a secret of its own.
pub(crate) fn opened_as(lake: &Lake, url: &str, opened: &str) -> Result<Arc<dyn object_store_df::ObjectStore>> {
    match root(url).map(|r| anyhow::Ok(lake.state::<Stores>()?.at(&r))).transpose()?.flatten() {
        Some((with, store)) if word(&with) == opened => Ok(store),
        None if opened.is_empty() => lake.object_store(&crate::scan::listed(url)?),
        _ => anyhow::bail!("{url}: another caller's store is in its place"),
    }
}

/// The store a connection's files are read and written through, `cn://drop`, made from its definition: its type's store for
/// its url, signed with the secret it names, whose settings never leave the node (the caller needs no USAGE on it: the
/// connection lends it, after READ or WRITE, `through`). Made again when the definition or the secret changes.
async fn connected(lake: &Lake, url: &str) -> Result<String> {
    use crate::connections::{find, key, Definition};
    let name = crate::connections::named_in(url).unwrap_or_default();
    let made = || format!("CREATE CONNECTION {name} TYPE s3 WITH (url = 's3://bucket/folder')");
    let d: Definition = lake.cat.get(&key(name)).await?.ok_or_else(|| crate::codes::coded("42704", format!("no connection {name}: '@{name}/…' reads a connection's files ({})", made())))?;
    if d.waiting {
        return Err(crate::branch::connection_waits(name));
    }
    let t = find(&d.ty).ok_or_else(|| crate::codes::coded("0A000", format!("connection {name} is of TYPE {}, which this node's build doesn't have", d.ty)))?;
    let opener = t.open.ok_or_else(|| crate::codes::coded("0A000", match t.holds {
        crate::connections::Holds::Files => format!("'@{name}/…': files are read through a TYPE {} connection in a later step", t.name),
        holds => format!("connection {name} holds {}, not files: '@{name}/…' reads files", holds.word()),
    }))?;
    let secret = match d.options.get("secret").and_then(|s| s.as_str()) {
        Some(s) => Some(list(lake).await?.into_iter().find(|(n, _)| n == s).ok_or_else(|| crate::codes::coded("42704", format!("connection {name} signs in with secret {s}, which isn't there (CREATE SECRET {s} (…))")))?),
        None => None,
    };
    let made_with = format!("{}:{}", serde_json::to_string(&d)?, secret.as_ref().map_or("", |(_, s)| s.sealed.as_str()));
    let root = format!("{}://{name}", crate::connections::SCHEME);
    let stores = lake.state::<Stores>()?;
    let word = word(&made_with);
    if stores.with(&root).as_ref() == Some(&made_with) {
        return Ok(word);
    }
    let params = secret.as_ref().map(|(n, s)| open(n, s)).transpose()?;
    let at = d.options.get("url").and_then(|u| u.as_str()).with_context(|| format!("connection {name} has no url ({})", made()))?;
    let store = opener(at, params.as_ref())?;
    let store: Arc<dyn object_store_df::ObjectStore> = Arc::new(crate::cache::CachedStore::files(store));
    lake.rt.register_object_store(&url::Url::parse(&root)?, store.clone());
    stores.made(root, made_with, store);
    Ok(word)
}

/// A blob URL's store, registered under `blob://` bare, which every blob's stand-in (`ext_names::stand_in`) is read through.
/// Nothing is listed, covered or unsealed for it, and the store is not wrapped in `CachedStore` (which keeps ranges up to
/// 512 MB, a second copy of a file the tab holds already): `bridge::Bridge` offers it to DataFusion, uncached. Off the page
/// it is refused by name (`off_page`): no page gave a store there (`blob_with`).
async fn register_blob(lake: &Lake, url: &str) -> Result<()> {
    off_page(url)?;
    let store = BLOB.get().with_context(|| format!("{url}: no blob store is set for this page"))?;
    lake.rt.register_object_store(&url::Url::parse("blob://")?, Arc::new(crate::bridge::Bridge::outside(store.clone())));
    Ok(())
}

/// The store `url` is read through (made as `register` makes it), and its path there.
pub async fn store(lake: &Lake, url: &str, scope: &crate::rights::Scope) -> Result<(Arc<dyn object_store_df::ObjectStore>, object_store_df::path::Path)> {
    store_following(lake, url, scope, true).await
}

/// What the Iceberg part's catalogs do for the lake's reads (`catalogs.rs`): one, or none. Without it no catalog is attached.
pub struct Catalog {
    /// The delegated store for `url`, while a catalog's table under it is read or written (`catalogs::scoped`).
    pub scoped: fn(&str) -> Option<(Arc<dyn object_store_df::ObjectStore>, object_store_df::path::Path)>,
    /// Is `url` the endpoint of the AWS catalog attached as `name`, signed with a secret this caller may use (`catalogs::signed`)?
    pub signed: for<'a> fn(&'a Lake, &'a str, &'a str, &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<bool>>,
    /// ATTACH of an AWS catalog (its ENDPOINT_TYPE): its service checked, its secret's keys read and its endpoint added to
    /// `options` when none is given (`catalogs::aws_attach`).
    pub aws_attach: for<'a> fn(&'a Lake, &'a mut BTreeMap<String, String>, &'a str, &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<()>>,
}

/// The registry's catalogs part: one, or none.
#[derive(Default)]
pub struct Catalogs(Option<&'static Catalog>);

impl crate::registry::Section for Catalogs {
    const NAME: &'static str = "catalogs";
}

impl Catalogs {
    pub fn set(&mut self, c: &'static Catalog) { self.0 = Some(c) }
    /// This build's catalogs part, if it has one.
    pub fn get() -> Option<&'static Catalog> { crate::registry::get().find::<Catalogs>().and_then(|c| c.0) }
}

/// The delegated store for `url`, if a catalog's table under it is being read or written (`Catalog::scoped`).
fn delegated(url: &str) -> Option<(Arc<dyn object_store_df::ObjectStore>, object_store_df::path::Path)> { Catalogs::get().and_then(|c| (c.scoped)(url)) }

/// `store`, a web address's redirects followed or not. An extension's read of a web address (`pondra:files`, `ext_host::call::Caller`)
/// follows none (audit 12-08 M3): its grant names the place it reads, and a redirect could lead anywhere, with the secret
/// covering the URL. Its web address's store is made for the read alone, with that secret as `register` chooses it, and
/// never registered: SQL's own reads keep theirs.
/// (A bucket's store signs each request for its own host and path, so a redirect carries nothing: it is made as `store` makes it.)
pub async fn store_following(lake: &Lake, url: &str, scope: &crate::rights::Scope, follow: bool) -> Result<(Arc<dyn object_store_df::ObjectStore>, object_store_df::path::Path)> {
    if let Some(found) = delegated(url) { return Ok(found); } // (a catalog's table's location, while it is read or written: its delegated store)
    if !follow && url::Url::parse(url).is_ok_and(|u| matches!(u.scheme(), "http" | "https")) {
        let secrets = list(lake).await?;
        let secret = covering(&secrets, url, scope);
        let params = secret.as_ref().map(|(n, s)| open(n, s)).transpose()?;
        let to = if secret.as_ref().is_some_and(|(_, s)| s.temporary && !s.trusted) { For::Public } else { For::Files };
        let root = root(url).context("no host in the URL")?;
        let made = build_following(&url::Url::parse(&root)?, params.as_ref(), to, false)?;
        return Ok((Arc::new(crate::bridge::Bridge::outside(made)), ListingTableUrl::parse(url)?.prefix().clone()));
    }
    register(lake, url, scope).await?;
    let u = ListingTableUrl::parse(crate::ext_names::address(url))?;
    Ok((opened(lake, &u)?, u.prefix().clone()))
}

/// A node reads another engine's files through its lake's stores and its own session (`reach.rs`), for whoever asks: each
/// file is the asker's to read (`scope`), as the table's own files are (`store`, `check_urls`).
pub struct Asking<'a> {
    pub lake: &'a Lake,
    pub scope: &'a crate::rights::Scope,
}

impl crate::reach::Reach for Asking<'_> {
    fn store(&self, url: &str) -> impl std::future::Future<Output = Result<(Arc<dyn object_store_df::ObjectStore>, object_store_df::path::Path)>> + Send {
        store(self.lake, url, self.scope)
    }
    fn session(&self) -> datafusion::prelude::SessionContext { Lake::session(self.lake) }
    fn named(&self, urls: &[&str]) -> impl std::future::Future<Output = Result<()>> + Send { check_urls(self.lake, urls, self.scope) }
    fn state<P: crate::lake_state::LakeState>(&self) -> Option<Arc<P>> { Lake::state::<P>(self.lake).ok() }
}

impl crate::keep_load::Source for Asking<'_> {
    fn listed(&self, name: &str) -> impl std::future::Future<Output = Result<Option<TableMeta>>> + Send { meta(self.lake, name, self.scope) }
    fn store(&self, url: &str) -> impl std::future::Future<Output = Result<(Arc<dyn object_store_df::ObjectStore>, object_store_df::path::Path)>> + Send {
        store(self.lake, url, self.scope)
    }
}

/// A table as another engine's log says it at a version (`read_delta`): its columns (name and type), the names of its
/// renamed columns, and its files. A node makes its own table from it (`table_meta`).
pub struct Found {
    /// (physical name, the files' type), as `TableMeta::made` takes them.
    pub columns: Vec<(String, String)>,
    pub names: BTreeMap<String, String>,
    /// A column's type as SQL reads it, where its files hold another: a mapped table's struct, its fields under their
    /// physical names in the files (`Col::sql_type`).
    pub logical_types: BTreeMap<String, String>,
    pub files: Vec<DataFile>,
}

/// A table read from another engine's log, as a node's table (its columns, names and files; the rest is the
/// catalog's own and empty).
pub(crate) fn table_meta(found: Found) -> TableMeta {
    { let mut entry = TableMeta::made(crate::store::Made { columns: found.columns, names: found.names, logical_types: found.logical_types, ..Default::default() }); entry.files = found.files; entry }
}

/// Whom a store `build` makes is for.
#[derive(Clone)]
pub(crate) enum For {
    /// A lake's own bucket, read as `store::open_store` reads it: idle connections dropped, and every
    /// request through the connector the host gives, a turn of the bucket's budget (invariant 182).
    Lake(crate::net::StoreConnector),
    /// Files outside the lakes, with an admin's secret, a catalog's, or the node's own credentials.
    Files,
    /// Files read with a temporary secret its maker brought: the public internet only (`net::Connector`).
    Public,
}

/// A page's store of its blob URLs, the tab's own files (web/'s `fetch.rs`, `Blob`): one store for every blob, since a blob's
/// stand-in names its URL (`ext_names::blob_of`). Set once per module; off the page none is, and a blob URL is refused.
static BLOB: std::sync::OnceLock<Arc<dyn object_store::ObjectStore>> = std::sync::OnceLock::new();

/// Gives a page the store its blob URLs are read through (`register_blob`). Set once per module; a later call changes nothing.
pub fn blob_with(store: Arc<dyn object_store::ObjectStore>) {
    let _ = BLOB.set(store);
}

/// The KMS key a bucket's writes are encrypted with: its secret's own (`given`), else the environment's for the lake's own
/// bucket on the credential chain (`lakes`), and none for any other bucket.
fn kms_key(given: Option<String>, lakes: bool, from_env: impl FnOnce() -> Option<String>) -> Option<String> {
    given.or_else(|| lakes.then(from_env).flatten())
}

/// A store for a bucket, container or host, with a secret's settings or the environment's.
pub(crate) fn build(url: &url::Url, p: Option<&BTreeMap<String, String>>, to: For) -> Result<Arc<dyn object_store::ObjectStore>> { build_following(url, p, to, true) }

/// `build`, its client following redirects as its policy does, or none (`Net::unfollowed`: an extension's read, `store_following`).
fn build_following(url: &url::Url, p: Option<&BTreeMap<String, String>>, to: For, follow: bool) -> Result<Arc<dyn object_store::ObjectStore>> {
    use object_store::{aws::{AmazonS3Builder, AmazonS3ConfigKey}, azure::MicrosoftAzureBuilder, gcp::GoogleCloudStorageBuilder, http::HttpBuilder};
    let turns = match &to { For::Lake(c) => Some(c.clone()), _ => None };
    let lake = turns.is_some();
    let public = matches!(to, For::Public);
    let get = |k: &str| p.and_then(|p| p.get(k)).cloned();
    // (an endpoint or host written as an address is refused here; a name, as it resolves)
    let reach = |u: &str| if public { crate::net::check(&url::Url::parse(u).with_context(|| format!("endpoint {u}"))?) } else { Ok(()) };
    reach(url.as_str())?;
    // (the store's client, by its policy: a reader's own temporary secret's is `Public`'s, any other the admin's)
    let policy = if public { crate::net::Policy::Public } else { crate::net::Policy::ENDPOINT };
    let connector = |headers: object_store::HeaderMap| match follow {
        true => crate::net::process().connector(policy, headers),
        false => crate::net::process().unfollowed(policy, headers),
    };
    let chain = p.is_none_or(lends_node);
    let nobody = chain && crate::own_keys::none(url.scheme());
    // (half a key, or a value it can't read: whoever set it mends it, where a bucket that isn't reached is asked again for a minute)
    let unmade = |e: object_store::Error| {
        let said = e.to_string();
        crate::codes::coded("22023", format!("{url}: {}{}", said.split_once(" error: ").map_or(said.as_str(), |(_, why)| why), crate::store_says::KEYS))
    };
    let bucket = url.host_str().context("no bucket in the URL")?.to_string();
    let s3 = |endpoint: Option<String>| -> Result<Arc<dyn object_store::ObjectStore>> {
        let mut b = if chain { has_keys(url.as_str())?; crate::own_keys::amazon() } else { AmazonS3Builder::new().with_region(get("region").unwrap_or_else(|| "us-east-1".into())) };
        b = b.with_bucket_name(&bucket);
        if let Some(turns) = &turns {
            b = b.with_config(AmazonS3ConfigKey::Client(object_store::ClientConfigKey::PoolIdleTimeout), "15s").with_http_connector(turns.clone());
        }
        if let Some(e) = endpoint.or_else(|| get("endpoint")) {
            let e = if e.contains("://") { e } else if get("use_ssl").as_deref() == Some("false") { format!("http://{e}") } else { format!("https://{e}") };
            reach(&e)?;
            b = b.with_allow_http(e.starts_with("http://")).with_endpoint(e);
        }
        if !lake {
            b = b.with_http_connector(connector(Default::default()));
        }
        if let Some(r) = get("region").or_else(|| crate::own_keys::region(&bucket)) {
            b = b.with_region(r);
        }
        // (a customer's KMS key: each object written is encrypted with it, SSE-KMS. A secret's own, or for the lake's
        // bucket on the credential chain the environment's: never another bucket's, `store::sse_kms_from_env`)
        b = crate::store::with_kms(b, kms_key(get("kms_key_id"), lake && chain, crate::store::sse_kms_from_env));
        match (get("key_id"), get("secret")) {
            (Some(k), Some(s)) => b = b.with_access_key_id(k).with_secret_access_key(s),
            _ if !chain || nobody => b = b.with_skip_signature(true), // (a secret without keys, or a machine with none: a public bucket)
            _ => {}
        }
        if let Some(t) = get("session_token") {
            b = b.with_token(t);
        }
        Ok(Arc::new(b.with_virtual_hosted_style_request(get("url_style").as_deref() == Some("vhost")).build().map_err(unmade)?))
    };
    Ok(match url.scheme() {
        #[cfg(all(feature = "doors", any(test, feature = "sim")))]
        "sim" => crate::buckets::get().open.context("this form opens no bucket")?(&crate::buckets::At { scheme: "sim", bucket: &bucket, root: url.as_str() }, None)?, // (as a lake's)
        "s3" => s3(None)?,
        "r2" => s3(get("account_id").map(|a| format!("https://{a}.r2.cloudflarestorage.com")))?,
        "gs" | "gcs" if get("key_id").is_some() => s3(Some("https://storage.googleapis.com".into()))?, // (HMAC keys: GCS's S3 interface)
        "gs" | "gcs" => {
            use object_store::gcp::GoogleConfigKey as K;
            let mut b = if chain { has_keys(url.as_str())?; crate::own_keys::google() } else { GoogleCloudStorageBuilder::new() }.with_bucket_name(&bucket);
            match get("service_account_key") {
                Some(k) => b = b.with_service_account_key(k),
                None if !chain || nobody => b = b.with_skip_signature(true), // (as S3's)
                None => {}
            }
            if let Some(e) = get("endpoint") {
                reach(&e)?;
                b = b.with_config(K::Client(object_store::ClientConfigKey::AllowHttp), e.starts_with("http://").to_string()).with_base_url(&e);
            }
            b = match &turns {
                Some(turns) => b.with_config(K::Client(object_store::ClientConfigKey::PoolIdleTimeout), "15s").with_http_connector(turns.clone()),
                None => b.with_http_connector(connector(Default::default())),
            };
            Arc::new(b.build().map_err(unmade)?)
        }
        "az" | "azure" | "abfs" | "abfss" => {
            use object_store::azure::AzureConfigKey as K;
            let mut b = if chain { has_keys(url.as_str())?; crate::own_keys::azure() } else { MicrosoftAzureBuilder::new() }.with_url(url.as_str());
            let conn: BTreeMap<String, String> = get("connection_string").unwrap_or_default().split(';').filter_map(|kv| kv.split_once('=')).map(|(k, v)| (k.to_lowercase(), v.to_string())).collect();
            let endpoint = get("endpoint").or(conn.get("blobendpoint").cloned());
            endpoint.as_deref().map(reach).transpose()?;
            let http = endpoint.as_ref().map(|e| e.starts_with("http://").to_string());
            let key = get("account_key").or(conn.get("accountkey").cloned());
            // (a secret without a key, a SAS token or a client's own secret is anonymous, a public container's: the builder
            // would otherwise sign with the machine's managed identity, which only PROVIDER credential_chain lends)
            let signed = key.is_some() || get("sas_token").is_some() || ["tenant_id", "client_id", "client_secret"].iter().all(|k| get(k).is_some())
                || get("use_emulator").is_some_and(|v| v.eq_ignore_ascii_case("true"));
            if (!chain || nobody) && !signed {
                b = b.with_skip_signature(true);
            }
            for (key, found) in [(K::AccountName, get("account_name").or(conn.get("accountname").cloned())), (K::AccessKey, key),
                                 (K::SasKey, get("sas_token")), (K::AuthorityId, get("tenant_id")), (K::ClientId, get("client_id")), (K::ClientSecret, get("client_secret")),
                                 (K::Endpoint, endpoint), (K::Client(object_store::ClientConfigKey::AllowHttp), http), (K::UseEmulator, get("use_emulator"))] {
                if let Some(v) = found {
                    b = b.with_config(key, v);
                }
            }
            b = match &turns {
                Some(turns) => b.with_config(K::Client(object_store::ClientConfigKey::PoolIdleTimeout), "15s").with_http_connector(turns.clone()),
                None => b.with_http_connector(connector(Default::default())),
            };
            Arc::new(b.build().map_err(unmade)?)
        }
        "http" | "https" => {
            // (a web address with no secret of its own, where the platform reads one itself: a page, through its browser's fetch)
            if let (None, Some(web)) = (get("bearer_token"), crate::net::process().web(policy, &url.origin().ascii_serialization())) {
                return Ok(web);
            }
            let mut options = object_store::ClientOptions::new().with_allow_http(url.scheme() == "http");
            let mut headers = object_store::HeaderMap::new();
            if let Some(t) = get("bearer_token") {
                headers.insert("authorization", format!("Bearer {t}").parse()?);
                options = options.with_default_headers(headers.clone());
            }
            let b = HttpBuilder::new().with_url(url.as_str()).with_client_options(options);
            Arc::new(b.with_http_connector(connector(headers)).build()?)
        }
        "blob" => bail!(crate::codes::coded("0A000", "a blob: URL is a browser tab's own file: only that tab's page reads it; read the file from the page, or give the node a URL it reaches")), // (`register_blob` reads one; no store is built for it)
        s => bail!(crate::codes::coded("0A000", format!("{s}:// isn't read (s3, r2, gs, az, abfss, https)"))),
    })
}

// ---------------------------------------------------------------- other engines' catalogs

fn attached_key(n: &str) -> String { format!("o/{n}") }

/// Other engines' catalogs in this one (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: "o/", owner: "ext", holds: "a database attached from another engine's catalog (attached_key)" }];

/// Every database attached from another engine's catalog (`o/`), by its name: the one way to read them.
pub const ATTACHED: Of<Attached> = Of::new("o/");

/// The attached lakes as the catalog last read them, with its version (`attached`): one lake, one entry.
pub struct AttachedRead(crate::lake_state::ByVersion<Arc<Vec<(String, Attached)>>>);

impl crate::lake_state::LakeState for AttachedRead {
    const NAME: &'static str = "attached_read";
    const ABOUT: &'static str = "the databases attached from other engines' catalogs, as the catalog last read them";
    fn make() -> Self { AttachedRead(Default::default()) }
}

/// The attached databases with their records, as their names here: read again only after a commit (a connection is in the
/// catalog too, so its change is one as well). Every statement asks.
pub async fn attached(lake: &Lake) -> Result<Vec<(String, Attached)>> {
    let kept = lake.state::<AttachedRead>()?;
    Ok(kept.0.get(lake.cat.version(), || async { Ok(Arc::new(read_attached(lake).await?)) }).await?.to_vec())
}

/// `attached`'s read, as the catalog has it now: each attachment's, over a connection with the connection's url and options.
async fn read_attached(lake: &Lake) -> Result<Vec<(String, Attached)>> {
    let mut all: Vec<(String, Attached)> = ATTACHED.all(&lake.cat).await?;
    for (_, a) in all.iter_mut().filter(|(_, a)| a.connection.is_some()) {
        // (attached over a connection: its url and options as the connection has them now, ALTER CONNECTION's too)
        let Some(d) = lake.cat.get::<crate::connections::Definition>(&crate::connections::key(a.connection.as_deref().unwrap_or_default())).await? else { continue };
        a.waiting = d.waiting; // (over a connection a branch waits for, the attachment waits with it)
        let (url, options) = of_connection(&d);
        let declared = crate::connections::find(&d.ty).map(|t| t.option_names()).unwrap_or_default();
        a.url = url.trim_end_matches('/').to_string();
        a.options.retain(|k, _| !declared.contains(&k.as_str())); // (what ATTACH added, a share's token, stays)
        a.options.extend(options);
    }
    Ok(all)
}

/// A connection's url and its other options, as ATTACH takes them (text).
fn of_connection(d: &crate::connections::Definition) -> (String, BTreeMap<String, String>) {
    let text = |v: &serde_json::Value| v.as_str().map_or_else(|| v.to_string(), str::to_string);
    let url = d.options.get("url").map(text).unwrap_or_default();
    (url, d.options.iter().filter(|(k, _)| *k != "url").map(|(k, v)| (k.clone(), text(v))).collect())
}

/// The databases attached over the connection `name` (`ATTACH name`), by their names here.
pub async fn attached_over(lake: &Lake, name: &str) -> Result<Vec<String>> {
    Ok(ATTACHED.all(&lake.cat).await?.into_iter().filter(|(_, a)| a.connection.as_deref() == Some(name)).map(|(n, _)| n).collect())
}

/// Leader: `ATTACH shop [AS name]`, a connection's tables as a database: checked as ATTACH 'url' … (TYPE t, …) is, with the
/// connection's type, url and options, and read through the connection from then on (`attached`).
pub async fn attach_connection(lake: &Lake, name: &str, connection: &str, scope: &crate::rights::Scope) -> Result<serde_json::Value> {
    let d: crate::connections::Definition = lake.cat.get(&crate::connections::key(connection)).await?
        .ok_or_else(|| crate::codes::coded("42704", format!("no connection {connection}: ATTACH {connection} attaches a connection's tables (CREATE CONNECTION {connection} TYPE delta WITH (url = '…'))")))?;
    if d.waiting {
        return Err(crate::branch::connection_waits(connection));
    }
    let (url, options) = of_connection(&d);
    attach_as(lake, name, &url, &d.ty, options, Some(connection), scope).await
}

/// Is this attached as another engine's tables?
pub async fn is_attached(lake: &Lake, name: &str) -> Result<bool> { Ok(lake.cat.get::<Attached>(&attached_key(name)).await?.is_some()) }

/// The table of files a statement's target is, if it names an attached catalog's table.
pub async fn outside_target(lake: &Lake, name: &str) -> Result<Option<String>> {
    let all = attached(lake).await?;
    if all.is_empty() {
        return Ok(None);
    }
    attached_table(&all, &name.split('.').map(str::to_string).collect::<Vec<_>>())
}

/// Leader: keep an attachment of another engine's tables.
pub async fn attach(lake: &Lake, name: &str, url: &str, kind: &str, options: BTreeMap<String, String>, scope: &crate::rights::Scope) -> Result<serde_json::Value> {
    attach_as(lake, name, url, kind, options, None, scope).await
}

async fn attach_as(lake: &Lake, name: &str, url: &str, kind: &str, options: BTreeMap<String, String>, connection: Option<&str>, scope: &crate::rights::Scope) -> Result<serde_json::Value> {
    crate::ddl::check(name)?;
    // (its TYPE and its options are a connection type's, from the registry: ATTACH and CREATE CONNECTION list the same ones)
    use crate::connections::attached as attachable;
    let types = crate::connections::named(attachable);
    let Some(t) = crate::connections::find(kind).filter(|t| attachable(t)) else {
        if matches!(kind, "postgres" | "mysql" | "sqlserver") {
            return Err(crate::codes::coded("0A000", format!("ATTACH … (TYPE {kind}): another database is attached in 1.1 (TYPE postgres, mysql or sqlserver); today TYPE is {types}")));
        }
        return Err(crate::codes::coded("22023", format!("ATTACH … (TYPE {kind}): {types} (or a Pondra lake, with no TYPE)")));
    };
    let at = scheme(url).unwrap_or_default();
    let others = crate::connections::named(|o| attachable(o) && o.schemes.contains(&at));
    ensure!(t.reaches(url) && (others.is_empty() || !t.schemes.is_empty()), crate::codes::coded("22023", match t.schemes.is_empty() {
        true => format!("ATTACH '{url}' … (TYPE {kind}): a {at}:// URL is TYPE {others}'s"),
        false => format!("ATTACH … (TYPE {kind}) takes a {}:// URL: {}", t.schemes.join(":// or "), t.about),
    }));
    let mut options = options;
    if let Some(accept) = source(kind).and_then(|s| s.accept) {
        options = accept(lake, name, url, options, scope).await?; // (a share's token kept as a secret)
    }
    if let Some(k) = options.keys().find(|k| !t.options.iter().any(|o| o.name != "url" && o.name == k.as_str())) {
        let known: Vec<&str> = t.option_names().into_iter().filter(|o| *o != "url").collect();
        let theirs = crate::connections::named(|o| attachable(o) && o.options.iter().any(|x| x.name != "url" && x.name == k.as_str()));
        let theirs = if theirs.is_empty() { String::new() } else { format!(" ({k} is TYPE {theirs}'s)") };
        return Err(crate::codes::coded("22023", format!("ATTACH … (TYPE {kind}) has no option {k}: {}{theirs}", known.join(", "))));
    }
    if let Some(m) = options.get("access_delegation_mode") {
        ensure!(m == "vended_credentials" || m == "none", "ACCESS_DELEGATION_MODE is vended_credentials or none, not {m}");
    }
    // An AWS catalog (Glue, S3 Tables) is signed with a TYPE s3 secret's keys, and its endpoint is AWS's
    // for its region unless one is given (which also checks the type).
    match (Catalogs::get(), options.get("endpoint_type").cloned()) {
        (Some(c), _) => (c.aws_attach)(lake, &mut options, url, scope).await?,
        (None, Some(t)) => return Err(crate::registry::left_out(&format!("ATTACH … (ENDPOINT_TYPE {t}) needs Iceberg's catalogs"))),
        (None, None) => {} // (a REST catalog's ATTACH is the same without it: its reads say what they need)
    }
    ensure!(!lake.attached.read().unwrap().iter().any(|(n, _)| n == name) && name != crate::ddl::lake_name(lake), crate::codes::coded("42710", format!("{name} is a lake's name here: attach under another name")));
    // A REST catalog is reached with the secret whose scope covers it (never one named anywhere else).
    // An AWS catalog's secret covers its buckets, not its endpoint, so it isn't checked against it.
    if let Some(secret) = options.get("secret").filter(|_| !options.contains_key("endpoint_type")) {
        let at = options.get("endpoint").unwrap_or(&url.to_string()).clone();
        let found = list(lake).await?.into_iter().find(|(n, _)| n == secret).ok_or_else(|| crate::codes::coded("42704", format!("no secret {secret}")))?;
        ensure!(covering(&[found.clone()], &at, scope).is_some(), crate::codes::coded("22023", format!("secret {secret}'s SCOPE doesn't cover {at} (CREATE OR REPLACE SECRET {secret} (…, SCOPE '{at}'))")));
    }
    let a = Attached { kind: kind.into(), url: url.trim_end_matches('/').into(), options, connection: connection.map(str::to_string), waiting: false };
    if let Some(had) = lake.cat.get::<Attached>(&attached_key(name)).await?.filter(|h| !h.waiting) { // (a waiting copy is replaced: ATTACH binds it)
        ensure!(had.url == a.url && had.kind == a.kind, crate::codes::coded("42710", format!("{name} is attached already, to {}", had.url)));
        return Ok(serde_json::json!({"attached": name, "unchanged": true}));
    }
    lake.cat.commit(vec![(attached_key(name), json(&a))], &[]).await?;
    Ok(serde_json::json!({"attached": name, "type": kind, "url": a.url}))
}

/// Leader: DETACH one (false: not attached this way).
pub async fn detach(lake: &Lake, name: &str) -> Result<bool> {
    let Some(a) = lake.cat.get::<Attached>(&attached_key(name)).await? else { return Ok(false) };
    let mut gone = vec![attached_key(name)];
    if a.kind == "share" {
        gone.push(secret_key(&format!("share_{name}"))); // (its token, kept when it was attached)
    }
    lake.cat.commit(vec![], &gone).await?;
    Ok(true)
}

/// The settings of the secret covering `url`, for a client of the service it names (Kafka).
pub async fn secret_for(lake: &Lake, url: &str, scope: &crate::rights::Scope) -> Result<Option<BTreeMap<String, String>>> {
    covering(&list(lake).await?, url, scope).map(|(n, s)| open(&n, &s)).transpose()
}

/// How the node reaches `url`, a service a statement names (a REST catalog's endpoint, its token server), for this
/// caller (`net::for_endpoint`): inside the node's network for the program that started it, on a page (`reads_any_url`),
/// and through a secret an admin made (`inside`); through a reader's own temporary secret, the public internet alone.
pub(crate) async fn reach_service(lake: &Lake, url: &str, scope: &crate::rights::Scope) -> Result<crate::net::Policy> {
    let inside = reads_any_url() || covering(&list(lake).await?, url, scope).is_some_and(|(_, s)| inside(&s));
    crate::net::for_endpoint(&url::Url::parse(url).with_context(|| url.to_string())?, inside)
}

/// Does a secret reach inside the node's network? One an admin made, or a temporary one an admin trusts (`register`).
fn inside(s: &Secret) -> bool { !s.temporary || s.trusted }

/// A recipient's token for a Delta Sharing server, from the secret of TYPE share covering it.
pub async fn share_token(lake: &Lake, endpoint: &str, scope: &crate::rights::Scope) -> Result<Option<String>> {
    let all: Vec<(String, Secret)> = list(lake).await?.into_iter().filter(|(_, s)| s.kind == "share").collect();
    let Some((name, secret)) = covering(&all, endpoint, scope) else { return Ok(None) };
    Ok(open(&name, &secret)?.get("token").cloned())
}

/// The token a Pondra server's leader is asked with (ADR-058), from the TYPE pondra secret covering it.
fn pondra_token(secrets: &[(String, Secret)], endpoint: &str, scope: &crate::rights::Scope) -> Result<Option<String>> {
    let found = secrets.iter().filter(|(n, x)| x.kind == "pondra" && usable(n, x, scope))
        .filter(|(_, x)| x.scope.as_deref().is_none_or(|p| within(endpoint, p)))
        .max_by_key(|(_, x)| x.scope.as_ref().map_or(0, |p| p.len() + 1));
    let Some((name, secret)) = found else { return Ok(None) };
    Ok(open(name, secret)?.get("token").cloned())
}

/// Say how a node reaches the lake at `dir` on another server (`reaches::Reach`, kept in its `reaches`): with the
/// bucket secret among `secrets` covering it, and its leader at `endpoint` with the pondra secret covering that.
pub fn reach_with(reaches: &crate::reaches::Reaches, secrets: &[(String, Secret)], dir: &str, read_only: bool, endpoint: Option<&str>, scope: &crate::rights::Scope) -> Result<()> {
    reach_by(reaches, covering(secrets, dir, scope), secrets, dir, read_only, endpoint, scope)
}

/// A branch's base on another server (`branch::load`, `make`), read with the key lent to the branch
/// for it (`lent`): the one use of a lent key, and only for the base's own folder.
pub fn reach_base(reaches: &crate::reaches::Reaches, secrets: &[(String, Secret)], dir: &str, endpoint: Option<&str>, scope: &crate::rights::Scope) -> Result<()> {
    reach_by(reaches, scoped(secrets.iter().filter(|(_, s)| s.lent), dir), secrets, dir, true, endpoint, scope)
}

fn reach_by(reaches: &crate::reaches::Reaches, hit: Option<(String, Secret)>, secrets: &[(String, Secret)], dir: &str, read_only: bool, endpoint: Option<&str>, scope: &crate::rights::Scope) -> Result<()> {
    let params = hit.as_ref().map(|(n, s)| open(n, s)).transpose()?;
    let token = endpoint.map(|e| pondra_token(secrets, e, scope)).transpose()?.flatten();
    let secret = hit.map(|(n, _)| n);
    reaches.by(dir, crate::reaches::Reach { read_only, params, endpoint: endpoint.map(str::to_string), token, secret });
    Ok(())
}

/// The same, with this lake's secrets, for its node.
pub async fn reach(lake: &Lake, dir: &str, read_only: bool, endpoint: Option<&str>, scope: &crate::rights::Scope) -> Result<()> {
    reach_with(&lake.node.reaches, &list(lake).await?, dir, read_only, endpoint, scope)?;
    crate::own_keys::look_at(dir, &lake.node.reaches).await;
    Ok(())
}

/// A place this lake copies itself to or from (a backup's, a restore's: ADR-070), reached with the
/// bucket secret whose SCOPE covers it when one does, else with the environment's credentials. (Only
/// on a hit: a place registered with none would hide a key a broader place was registered with.)
pub async fn reach_place(lake: &Lake, dir: &str, scope: &crate::rights::Scope) -> Result<()> {
    let secrets = list(lake).await?;
    let hit = covering(&secrets, dir, scope);
    not_lent(lake, dir, hit.is_some()).await?;
    if let Some(hit) = hit {
        reach_by(&lake.node.reaches, Some(hit), &secrets, dir, false, None, scope)?;
    }
    crate::own_keys::look_at(dir, &lake.node.reaches).await;
    Ok(())
}

/// A bucket no secret covers is opened with this server's own cloud identity (the environment's credentials), which a
/// database made by CLONE never holds (T3): its maker is its superuser, and BACKUP, RESTORE, SET LOCATION, ATTACH and
/// CREATE DATABASE … LOCATION would point that identity anywhere it reaches. There such a place needs a secret with its
/// own keys whose SCOPE covers it (`covered`), unless it is beside this database, where CREATE DATABASE puts one, or the
/// node's owner names it. A folder or a node's lake is the owner's alone (`owners_only`), not decided here.
pub(crate) async fn not_lent(lake: &Lake, place: &str, covered: bool) -> Result<()> {
    let bucket = matches!(crate::store::place(place), Ok(crate::store::Place::Bucket)); // (any other: refused or allowed where it is named)
    if covered || !bucket || owner() || beside_here(&lake.url, place) || !crate::branch::is_clone(lake).await? {
        return Ok(());
    }
    Err(crate::codes::coded("42501", format!("{place}: no secret here reaches it, and a database made by CLONE never uses this server's own cloud identity: CREATE SECRET … (its own keys: KEY_ID and SECRET, SERVICE_ACCOUNT_KEY, ACCOUNT_KEY or SAS_TOKEN; SCOPE '{place}')")))
}

/// Is `place` a database's folder beside the lake at `url` (`ddl::beside`), as CREATE DATABASE without LOCATION makes one?
fn beside_here(url: &str, place: &str) -> bool {
    let place = place.trim_end_matches('/');
    place.rsplit_once('/').is_some_and(|(_, name)| !name.is_empty() && crate::ddl::beside(url, name) == place)
}

/// The bucket secrets covering `urls` (no temporary ones), for a branch to keep (`branch::make`). Whoever
/// may clone a database attached here lends its key without USAGE on it: the branch can't read its base
/// without it, and CLONE is the grant that says who may (ADR-058). Lent, it reads the base and nothing
/// else (`reach_base`): no statement in the branch uses it, whoever its owner grants it to (`usable`).
pub async fn lent(lake: &Lake, urls: &[String]) -> Result<Vec<(String, Secret)>> {
    let all: Vec<(String, Secret)> = list(lake).await?.into_iter().filter(|(_, s)| !s.temporary).collect();
    let mut found: Vec<(String, Secret)> = vec![];
    for (name, mut secret) in urls.iter().filter_map(|u| scoped(all.iter(), u)) {
        if !found.iter().any(|(n, _)| *n == name) {
            secret.lent = true;
            found.push((name, secret));
        }
    }
    Ok(found)
}

/// The bearer token for a REST catalog, from the secret covering it: its TOKEN, or one its
/// CLIENT_ID and CLIENT_SECRET get (OAuth's client credentials), kept until it expires.
pub async fn rest_token(lake: &Lake, url: &str, scope: &crate::rights::Scope) -> Result<Option<String>> {
    let Some((name, secret)) = covering(&list(lake).await?, url, scope).filter(|(_, s)| s.kind == "iceberg") else { return Ok(None) };
    let p = open(&name, &secret)?;
    if let Some(t) = p.get("token") {
        return Ok(Some(t.clone()));
    }
    let (Some(id), Some(pass)) = (p.get("client_id"), p.get("client_secret")) else { return Ok(None) };
    let key = format!("{name}:{}", secret.sealed);
    let tokens = lake.state::<Tokens>()?;
    if let Some(t) = tokens.live(&key) {
        return Ok(Some(t));
    }
    let at = p.get("oauth2_server_uri").cloned().unwrap_or_else(|| format!("{url}/v1/oauth/tokens"));
    let form = [("grant_type", "client_credentials"), ("client_id", id), ("client_secret", pass), ("scope", p.get("oauth2_scope").map_or("catalog", String::as_str))];
    let body = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(form).finish();
    // (the token server the secret names: inside the network as the secret reaches)
    let policy = crate::net::for_endpoint(&url::Url::parse(&at).with_context(|| at.clone())?, reads_any_url() || inside(&secret))?;
    let ask = lake.node.net.client(policy).post(&at).header("content-type", "application/x-www-form-urlencoded").body(body);
    let r = crate::fetch::send(crate::net::timeout(ask, std::time::Duration::from_secs(60))).await.with_context(|| format!("asking {at} for a token"))?;
    let status = r.status();
    let body: serde_json::Value = r.json().await.unwrap_or_default();
    ensure!(status.is_success(), "{at} gave no token ({status}): {}", body["error_description"].as_str().or(body["error"].as_str()).unwrap_or(""));
    let t = body["access_token"].as_str().context("a token answer without access_token")?.to_string();
    let life = body["expires_in"].as_u64().unwrap_or(3600).saturating_sub(60);
    tokens.got(key, t.clone(), std::time::Duration::from_secs(life));
    Ok(Some(t))
}

/// The tokens a lake's REST catalogs gave for their secrets' client credentials (`rest_token`, `lake_state.rs`), each kept
/// until a minute before it expires, by its secret's name and sealed values (a changed secret asks again).
#[derive(Default)]
pub struct Tokens(Mutex<HashMap<String, (String, crate::clock::Instant)>>);

impl crate::lake_state::LakeState for Tokens {
    const NAME: &'static str = "catalog_tokens";
    const ABOUT: &'static str = "the tokens the lake's REST catalogs gave for its secrets' client credentials, each until it expires";
    fn make() -> Self {
        Tokens::default()
    }
}

impl Tokens {
    /// The token kept for `key`, while it lives.
    fn live(&self, key: &str) -> Option<String> {
        let kept = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        kept.get(key).filter(|(_, until)| crate::clock::Instant::now() < *until).map(|(t, _)| t.clone())
    }

    /// `token` was given for `key`, for `life`.
    fn got(&self, key: String, token: String, life: std::time::Duration) {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(key, (token, crate::clock::Instant::now() + life));
    }
}

// ---------------------------------------------------------------- secrets

/// A secret as the catalog keeps it: its type and scope in the clear, its values sealed with a key
/// of its own (`key`), which the lake's master key wraps (envelope encryption, ADR-035 §3): the
/// master key is never in the lake, and changing it rewraps the keys, never the values. (A secret
/// sealed before round 29 has no key of its own: the master key sealed it.)
#[derive(Serialize, Deserialize, Clone)]
pub struct Secret {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub kind: String,
    pub scope: Option<String>,
    pub sealed: String, // base64 (nonce, AES-256-GCM ciphertext) of its values, as JSON
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>, // its data key, wrapped by the master key (`wrap`)
    #[serde(skip)]
    pub temporary: bool, // (CREATE TEMPORARY SECRET: the session's, in memory: `temp.rs`)
    #[serde(skip)]
    pub trusted: bool, // (a temporary one an admin or the node's owner made: it reaches what they may; anyone else's, the public internet: `net::Policy::Public`)
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub lent: bool, // (a key a branch was lent to read its base with: `reach_base` alone, never a statement: ADR-058)
}

/// A credential sealed in the lake (`Secret`), by name: handed to a procedure, never shown.
pub(crate) const SECRETS: Of<Secret> = Of::new("e/");
pub(crate) fn secret_key(name: &str) -> String { SECRETS.key(name) }

/// Each type's settings (DuckDB's names), and the URL schemes it serves.
fn kind(t: &str) -> Result<(&'static [&'static str], &'static [&'static str])> {
    Ok(match t {
        "s3" | "r2" => (&["key_id", "secret", "region", "kms_key_id", "session_token", "endpoint", "url_style", "use_ssl", "account_id", "provider", "scope"], &["s3", "r2"]),
        "gcs" => (&["key_id", "secret", "service_account_key", "endpoint", "provider", "scope"], &["gs", "gcs"]),
        "azure" => (&["connection_string", "account_name", "account_key", "sas_token", "tenant_id", "client_id", "client_secret", "endpoint", "use_emulator", "provider", "scope"], &["az", "azure", "abfs", "abfss"]),
        "http" => (&["bearer_token", "scope"], &["http", "https"]),
        "iceberg" => (&["token", "client_id", "client_secret", "oauth2_server_uri", "oauth2_scope", "scope"], &["http", "https"]), // (a REST catalog)
        "share" => (&["token", "scope"], &["http", "https"]), // (a Delta Sharing server: a recipient's token)
        "pondra" => (&["token", "scope"], &["http", "https"]), // (a Pondra server's leader, asked with a user's token: ADR-058)
        "git" => (&["token", "provider", "scope"], &["http", "https"]), // (a person's git host token: `git.rs`; never read as a file's secret)
        "kafka" => (&["security_protocol", "sasl_mechanism", "username", "password", "scope"], &["kafka"]),
        "generic" => (&[], &[]), // (any settings: for procedures, `pondra.secret(name)`)
        t => bail!(crate::codes::coded("22023", format!("secrets of TYPE {t}: s3, r2, gcs, azure, http, iceberg, share, kafka, pondra, git or generic"))),
    })
}

/// ATTACH, every form: the statements section's ATTACH entry (`core_statements.rs`). Its walk reads the options and a
/// connection's name (`attach_statement`), and sqlparser's tree `ATTACH [DATABASE] 'dir' AS name` with none, SQLite's
/// words: another lake. What neither reads is refused as DataFusion's planner refused it before: in the parser's words,
/// or as a statement it doesn't take.
pub(crate) fn read_attach(sql: &str) -> Result<crate::write::Stmt> {
    use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, keywords::Keyword, parser::Parser};
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql)?;
    p.expect_keyword(Keyword::ATTACH)?;
    if let Some(s) = attach_statement(&mut p) {
        return Ok(s);
    }
    Ok(match crate::parsed::generic(sql)?.pop() {
        Some(ast::Statement::AttachDatabase { schema_name, database_file_name: ast::Expr::Value(ast::ValueWithSpan { value: ast::Value::SingleQuotedString(dir) | ast::Value::DoubleQuotedString(dir), .. }), .. }) => {
            crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Attach { name: crate::text::ident(&schema_name), dir, read_only: false, endpoint: None }])
        }
        Some(s) => crate::write::Stmt::Refused("0A000", format!("this statement is not supported: {s}")),
        None => bail!(crate::codes::coded("42601", "ATTACH 'dir' AS name")),
    })
}

/// COPY to files, every form but COPY INTO: the statements section's COPY entry. Its walk reads `COPY (query) | t TO
/// 'url' …` and refuses COPY FROM and TO STDIN | STDOUT by name (`copy_statement`). A COPY the walk doesn't place is
/// DataFusion's own (`Stmt::Theirs`), planned as a query is, so its planner words it as before (a table that isn't
/// there, a clause before TO). But one that names no format for its files, which that planner refuses only as an
/// internal error (XX000), is refused here by its form.
pub(crate) fn copy(sql: &str) -> Result<crate::write::Stmt> {
    use datafusion::sql::parser::{CopyToSource, DFParserBuilder, Statement as DF};
    use datafusion::sql::sqlparser::parser::Parser;
    if let Some(s) = Parser::new(&crate::dialect::Generic).try_with_sql(sql).ok().and_then(|mut p| copy_statement(&mut p)) {
        return Ok(s);
    }
    let parsed = DFParserBuilder::new(sql).build().and_then(|mut p| p.parse_statements()).ok();
    if let Some([DF::CopyTo(c)]) = parsed.as_ref().map(|all| all.iter().collect::<Vec<_>>()).as_deref() {
        // (as DataFusion's planner finds it: a format it has after STORED AS, else the path's extension)
        let known = c.stored_as.as_deref().is_some_and(|f| ["parquet", "csv", "json", "arrow", "avro"].iter().any(|k| k.eq_ignore_ascii_case(f)));
        let named = known || std::path::Path::new(&c.target).extension().is_some();
        if !named {
            let what = match &c.source { CopyToSource::Relation(t) => t.to_string(), CopyToSource::Query(q) => format!("({q})") };
            return Ok(crate::write::Stmt::Refused("0A000", format!("COPY {what} TO '{}' names no format for its files: COPY {what} TO '{}' (FORMAT parquet), or STORED AS parquet after the path", c.target, c.target)));
        }
    }
    Ok(crate::write::Stmt::Theirs)
}

/// `COPY INTO t FROM …`: the statements section's COPY INTO entry (`copy_into_statement`).
pub(crate) fn copy_into(sql: &str) -> Result<crate::write::Stmt> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    copy_into_statement(&mut Parser::new(&GenericDialect {}).try_with_sql(sql)?).context("COPY INTO t FROM 'path'")
}

/// `CREATE [OR REPLACE] [PERSISTENT | TEMP] SECRET [IF NOT EXISTS] name (TYPE t, KEY value, …)` and `DROP [PERSISTENT |
/// TEMPORARY] SECRET [IF EXISTS] name [PURGE]`, parsed here: a value is a string, a word or a number. The statements section's
/// SECRET entries read with it (`core_statements.rs`); None: no SECRET statement.
pub fn secret(sql: &str) -> Option<crate::write::Stmt> {
    use crate::ddl::Ddl;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, keywords::Keyword, parser::Parser, tokenizer::Token};
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql).ok()?;
    let invalid = |e: String| Some(crate::write::Stmt::Invalid(e));
    if p.parse_keyword(Keyword::DROP) {
        let _ = p.parse_one_of_keywords(&[Keyword::PERSISTENT, Keyword::TEMPORARY]);
        if !p.parse_keyword(Keyword::SECRET) {
            return None;
        }
        let if_exists = p.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
        return match p.parse_identifier() {
            Ok(n) => Some(crate::write::Stmt::Ddl(vec![Ddl::DropSecret { name: n.value.to_lowercase(), if_exists, purge: p.parse_keyword(Keyword::PURGE) }])),
            Err(e) => invalid(format!("DROP SECRET name: {e}")),
        };
    }
    if !p.parse_keyword(Keyword::CREATE) {
        return None;
    }
    let replace = p.parse_keywords(&[Keyword::OR, Keyword::REPLACE]);
    let temporary = p.parse_one_of_keywords(&[Keyword::TEMPORARY, Keyword::TEMP]).is_some(); // (the session's, in memory: `temp.rs`)
    let _ = p.parse_keyword(Keyword::PERSISTENT);
    if !p.parse_keyword(Keyword::SECRET) {
        return None;
    }
    let usage = "CREATE SECRET name (TYPE s3, KEY_ID '…', SECRET '…', SCOPE 's3://bucket')";
    let if_not_exists = p.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
    if replace && if_not_exists {
        return invalid("CREATE OR REPLACE SECRET … IF NOT EXISTS: one or the other".into());
    }
    let Ok(name) = p.parse_identifier() else { return invalid(format!("which name? {usage}")) };
    if !p.consume_token(&Token::LParen) {
        return invalid(usage.into());
    }
    let mut params = BTreeMap::new();
    loop {
        let (Ok(k), v) = (p.parse_identifier(), p.next_token().token) else { return invalid(usage.into()) };
        let v = match v {
            Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) | Token::Number(s, _) => s,
            Token::Word(w) => w.value,
            t => return invalid(format!("{}: a value, not {t} ({usage})", k.value)),
        };
        params.insert(k.value.to_lowercase(), v);
        if p.consume_token(&Token::RParen) {
            break;
        }
        if !p.consume_token(&Token::Comma) {
            return invalid(usage.into());
        }
    }
    if temporary {
        return Some(crate::write::Stmt::TempSecret(name.value.to_lowercase(), params, replace, if_not_exists));
    }
    Some(crate::write::Stmt::Ddl(vec![Ddl::CreateSecret { name: name.value.to_lowercase(), params, replace, if_not_exists }]))
}

/// `ATTACH [DATABASE] [IF NOT EXISTS] 'url' [AS] name (TYPE delta | iceberg, ENDPOINT '…', …)`:
/// another engine's tables. Another lake (no TYPE, or TYPE pondra) is `ddl::Attach`, with its
/// READ_ONLY and ENDPOINT options (ADR-058). None: an ATTACH with no options, as before.
fn attach_statement(p: &mut datafusion::sql::sqlparser::parser::Parser) -> Option<crate::write::Stmt> {
    use datafusion::sql::sqlparser::{keywords::Keyword, tokenizer::Token};
    let usage = "ATTACH 's3://bucket/tables' AS name (TYPE delta), or ATTACH 'https://catalog' AS name (TYPE iceberg)";
    let _ = p.parse_keyword(Keyword::DATABASE);
    let _ = p.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
    if matches!(p.peek_token().token, Token::Word(_)) {
        // (`ATTACH shop [AS name]`: a connection's tables, by its name)
        let connection = crate::text::ident(&p.parse_identifier().ok()?);
        let name = match p.parse_keyword(Keyword::AS) {
            true => match p.parse_identifier() {
                Ok(n) => crate::text::ident(&n),
                Err(_) => return Some(crate::write::Stmt::Invalid(format!("ATTACH {connection} AS name"))),
            },
            false => connection.clone(),
        };
        if p.parse_keyword(Keyword::AT) {
            // (`ATTACH shop AS shop_nov1 AT (…)`: a database as it was at a moment, `attach_at.rs`)
            return Some(match at_args(p) {
                Some((at, expr)) if name != connection => crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::AttachAt { name, of: connection, at, expr }]),
                Some(_) => crate::write::Stmt::Invalid(format!("ATTACH {connection} AS name AT (…): a name of its own, beside {connection}")),
                None => crate::write::Stmt::Invalid(format!("ATTACH {connection} AS {name} AT (VERSION => n), AT (TIMESTAMP => '…') or AT (OFFSET => -seconds)")),
            });
        }
        while p.consume_token(&Token::SemiColon) {}
        if p.peek_token().token != Token::EOF {
            return Some(crate::write::Stmt::Invalid(format!("ATTACH {connection} [AS name]: a connection's options are its own (ALTER CONNECTION {connection} SET (…))")));
        }
        return Some(crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::AttachOutside { name, url: String::new(), kind: String::new(), options: BTreeMap::new(), connection: Some(connection) }]));
    }
    let url = p.parse_literal_string().ok()?;
    let _ = p.parse_keyword(Keyword::AS);
    let name = p.parse_identifier().ok()?.value.to_lowercase();
    if p.parse_keyword(Keyword::AT) {
        return Some(crate::write::Stmt::Invalid(format!("ATTACH '{url}' AS {name} AT (…): a database is attached at a moment by its name: ATTACH '{url}' AS {name}, then ATTACH {name} AS another_name AT (…)")));
    }
    if !p.consume_token(&Token::LParen) {
        return None;
    }
    let mut options = BTreeMap::new();
    loop {
        let Ok(k) = p.parse_identifier() else { return Some(crate::write::Stmt::Invalid(usage.into())) };
        let v = match p.peek_token().token {
            Token::Comma | Token::RParen => "true".to_string(),
            _ => match p.next_token().token {
                Token::SingleQuotedString(s) | Token::Number(s, _) => s,
                Token::Word(w) => w.value,
                t => return Some(crate::write::Stmt::Invalid(format!("{}: a value, not {t} ({usage})", k.value))),
            },
        };
        options.insert(k.value.to_lowercase(), v);
        if p.consume_token(&Token::RParen) {
            break;
        }
        if !p.consume_token(&Token::Comma) {
            return Some(crate::write::Stmt::Invalid(usage.into()));
        }
    }
    let kind = options.remove("type").unwrap_or_default().to_lowercase();
    if kind.is_empty() || kind == "pondra" {
        let read_only = options.remove("read_only").is_some_and(|v| !v.eq_ignore_ascii_case("false"));
        let endpoint = options.remove("endpoint");
        if let Some(k) = options.keys().next() {
            return Some(crate::write::Stmt::Invalid(format!("ATTACH 'lake' AS name (READ_ONLY, ENDPOINT 'https://…'): {k} isn't an option of a Pondra lake")));
        }
        return Some(crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Attach { name, dir: url, read_only, endpoint }]));
    }
    let mut url = url;
    if kind == "share" && url.trim_start().starts_with('{') {
        // (a profile, as its provider gave it: where the door is, and the token)
        let p: serde_json::Value = match serde_json::from_str(&url) {
            Ok(p) => p,
            Err(e) => return Some(crate::write::Stmt::Invalid(format!("ATTACH '<a share\'s profile>' AS name (TYPE share): its JSON doesn't read ({e})"))),
        };
        let (Some(endpoint), Some(token)) = (p["endpoint"].as_str(), p["bearerToken"].as_str()) else {
            return Some(crate::write::Stmt::Invalid("a share's profile has its endpoint and bearerToken".into()));
        };
        options.insert("token".into(), token.to_string());
        url = endpoint.to_string();
    }
    Some(crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::AttachOutside { name, url, kind, options, connection: None }]))
}

/// `(VERSION | TIMESTAMP | OFFSET => expr)` after `ATTACH … AT`, to its end: (the word, lower-cased; the expression as
/// written). None: not that.
fn at_args(p: &mut datafusion::sql::sqlparser::parser::Parser) -> Option<(String, String)> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    if !p.consume_token(&Token::LParen) {
        return None;
    }
    let at = p.parse_identifier().ok()?.value.to_lowercase();
    if !["version", "timestamp", "offset"].contains(&at.as_str()) || !p.consume_token(&Token::RArrow) {
        return None;
    }
    let expr = crate::text::print(&crate::parsed::next_expression(p).ok()?);
    if !p.consume_token(&Token::RParen) {
        return None;
    }
    while p.consume_token(&Token::SemiColon) {}
    (p.peek_token().token == Token::EOF).then_some((at, expr))
}

/// `COPY (query) TO 'url' (FORMAT parquet, PARTITION_BY (a, b), HEADER true, DELIMITER ';')` or
/// `COPY table TO …`, DuckDB's: a value is a word, a string, a number or a list; an option alone
/// is true. None: not a COPY to a file (`COPY … TO STDOUT` is the Postgres port's).
fn copy_statement(p: &mut datafusion::sql::sqlparser::parser::Parser) -> Option<crate::write::Stmt> {
    use datafusion::sql::sqlparser::{keywords::Keyword, tokenizer::Token};
    if !p.parse_keyword(Keyword::COPY) {
        return None;
    }
    let invalid = |e: String| Some(crate::write::Stmt::Invalid(format!("COPY … TO 'url' (FORMAT parquet, …): {e}")));
    let (query, table) = match p.consume_token(&Token::LParen) {
        true => match crate::parsed::next_query(p).and_then(|q| p.expect_token(&Token::RParen).map(|_| q)) {
            Ok(q) => (crate::text::print(&*q), None),
            Err(e) => return invalid(e.to_string()),
        },
        false => match p.parse_object_name(false) {
            Ok(t) => (format!("SELECT * FROM {t}"), Some(t.to_string())),
            Err(e) => return invalid(e.to_string()),
        },
    };
    // (COPY … FROM STDIN and TO STDOUT are the Postgres port's, which `pg.rs` takes before this; another door has no
    // client stream for them, and Postgres's COPY t FROM 'file' reads its own server's file: each refused by name)
    let refused = |words: String| Some(crate::write::Stmt::Refused("0A000", words));
    if !p.parse_keyword(Keyword::TO) {
        if p.consume_token(&Token::LParen) {
            let _ = p.parse_comma_separated(|p| p.parse_identifier()).and_then(|_| p.expect_token(&Token::RParen)); // (a column list, `t (a, b)`)
        }
        if !p.parse_keyword(Keyword::FROM) {
            return None;
        }
        let t = table.unwrap_or_else(|| "t".into());
        return match p.parse_keyword(Keyword::STDIN) {
            true => refused(format!("COPY {t} FROM STDIN is the Postgres port's (psql, a driver's copy): elsewhere, COPY INTO {t} FROM 'path or URL' loads files, and POST /append/{t} appends rows")),
            false => refused(format!("COPY {t} FROM a file reads a file of Postgres's own server: write COPY INTO {t} FROM 'path or URL'")),
        };
    }
    if p.parse_keyword(Keyword::STDOUT) {
        return refused("COPY … TO STDOUT is the Postgres port's (psql, a driver's copy): elsewhere, run the query as CSV (POST /sql?format=csv), or COPY it TO 's3://…' (FORMAT csv)".into());
    }
    let Ok(to) = p.parse_literal_string() else { return None };
    let to = crate::connections::place(&to).unwrap_or(to); // ('@drop/out/': a connection's files)
    let mut options = BTreeMap::new();
    // DataFusion's words for the same: STORED AS csv, PARTITIONED BY (…), OPTIONS ('format.has_header' 'false', …).
    loop {
        if p.parse_keywords(&[Keyword::STORED, Keyword::AS]) {
            let Ok(f) = p.parse_identifier() else { return invalid("STORED AS parquet, csv, json or arrow".into()) };
            options.insert("format".to_string(), f.value.to_lowercase());
        } else if p.parse_keywords(&[Keyword::PARTITIONED, Keyword::BY]) {
            match p.expect_token(&Token::LParen).and_then(|_| p.parse_comma_separated(|p| p.parse_identifier())).and_then(|l| p.expect_token(&Token::RParen).map(|_| l)) {
                Ok(l) => _ = options.insert("partition_by".to_string(), crate::text::list_of(&l.iter().map(crate::text::ident).collect::<Vec<_>>())),
                Err(e) => return invalid(e.to_string()),
            }
        } else if p.parse_keyword(Keyword::OPTIONS) {
            if p.expect_token(&Token::LParen).is_err() {
                return invalid("OPTIONS ('format.has_header' 'true', …)".into());
            }
            while !p.consume_token(&Token::RParen) {
                let (Ok(k), Ok(v)) = (p.parse_literal_string(), p.parse_value()) else { return invalid("OPTIONS ('key' 'value', …)".into()) };
                let v = match v.value { Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) | Value::EscapedStringLiteral(s) => s, v => v.to_string() };
                let k = k.to_lowercase();
                let k = match k.strip_prefix("format.").unwrap_or(&k) {
                    "has_header" => "header",
                    "max_row_group_size" => "row_group_size",
                    k => k,
                };
                options.insert(k.to_string(), v);
                _ = p.consume_token(&Token::Comma);
            }
        } else {
            break;
        }
    }
    if p.consume_token(&Token::LParen) && !p.consume_token(&Token::RParen) {
        loop {
            let Ok(k) = p.parse_identifier() else { return invalid("an option's name".into()) };
            let v = match p.peek_token().token {
                Token::Comma | Token::RParen => "true".to_string(),
                Token::LParen => match p.expect_token(&Token::LParen).and_then(|_| p.parse_comma_separated(|p| p.parse_identifier())).and_then(|l| p.expect_token(&Token::RParen).map(|_| l)) {
                    Ok(l) => crate::text::list_of(&l.iter().map(crate::text::ident).collect::<Vec<_>>()), // (as SQL reads names)
                    Err(e) => return invalid(e.to_string()),
                },
                _ => match p.next_token().token {
                    Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) | Token::EscapedStringLiteral(s) | Token::Number(s, _) => s,
                    Token::Word(w) => w.value,
                    t => return invalid(format!("{}: a value, not {t}", k.value)),
                },
            };
            options.insert(k.value.to_lowercase(), v);
            if p.consume_token(&Token::RParen) {
                break;
            }
            if !p.consume_token(&Token::Comma) {
                return invalid("options are separated by commas".into());
            }
        }
    }
    Some(crate::write::Stmt::CopyTo(query, to, options))
}

/// Clauses other engines spell for a load, refused by name with Pondra's own spelling (Databricks'
/// FILEFORMAT, FORMAT_OPTIONS and COPY_OPTIONS, Snowflake's FILE_FORMAT and PATTERN).
const LOAD_REFUSED: [(&str, &str); 5] = [
    ("FILEFORMAT", "(FORMAT csv)"),
    ("FORMAT_OPTIONS", "the reader's options by their names: (HEADER true, DELIM ';')"),
    ("COPY_OPTIONS", "(FORCE true), to load every file again"),
    ("FILE_FORMAT", "(FORMAT csv)"),
    ("PATTERN", "a glob in the path: 's3://b/x/*.csv'"),
];

/// `COPY INTO t FROM 's3://b/x/*.csv' (FORMAT csv, HEADER true)` or `COPY INTO t FROM (SELECT … FROM
/// 's3://b/x/*.csv')`: each file loaded once a version (`copy.rs`). None: not a COPY INTO.
fn copy_into_statement(p: &mut datafusion::sql::sqlparser::parser::Parser) -> Option<crate::write::Stmt> {
    use crate::copy::Source;
    use datafusion::sql::sqlparser::{keywords::Keyword, tokenizer::Token};
    if !p.parse_keywords(&[Keyword::COPY, Keyword::INTO]) {
        return None;
    }
    let usage = "COPY INTO t FROM 's3://b/x/*.csv' (FORMAT csv, HEADER true), or FROM (SELECT … FROM 's3://b/x/*.csv')";
    let invalid = |e: String| Some(crate::write::Stmt::Invalid(format!("{usage}: {e}")));
    let table = match p.parse_object_name(false) {
        Ok(t) => crate::text::object(&t),
        Err(e) => return invalid(e.to_string()),
    };
    if !p.parse_keyword(Keyword::FROM) {
        return invalid("FROM is missing".into());
    }
    let from = if p.consume_token(&Token::LParen) {
        match crate::parsed::next_query(p).and_then(|q| p.expect_token(&Token::RParen).map(|_| q)) {
            Ok(q) => Source::Query(crate::text::print(&*q)), // (`text::print`: its values' `''` and `\'` read back as written)
            Err(e) => return invalid(e.to_string()),
        }
    } else {
        let quoted = matches!(p.peek_token().token, Token::SingleQuotedString(_));
        match p.parse_literal_string() {
            Ok(stage) if !quoted && stage.starts_with('@') => {
                // (Snowflake's stage, unquoted: here a connection's files are named in a string)
                let name = stage.trim_start_matches('@');
                return Some(crate::write::Stmt::Invalid(format!(
                    "COPY INTO {table} FROM {stage}: an unquoted stage isn't supported. A connection's files are named in a string, '{stage}/…' (CREATE CONNECTION {name} TYPE s3 WITH (url = 's3://bucket/folder')), or name the files where they are: COPY INTO {table} FROM 's3://bucket/folder/*.csv' (FORMAT csv, HEADER true)"
                )));
            }
            Ok(path) => Source::Path(crate::connections::place(&path).unwrap_or(path)), // ('@drop/in/*.csv': a connection's files)
            Err(_) => return invalid("the path is a string".into()),
        }
    };
    let mut options = BTreeMap::new();
    if let Token::Word(w) = p.peek_token().token {
        // (a clause outside the parentheses: another engine's spelling, or Pondra's options left out)
        let name = w.value.to_uppercase();
        return invalid(match LOAD_REFUSED.iter().find(|(n, _)| *n == name) {
            _ if name == "FORCE" => "FORCE: Pondra writes (FORCE true)".into(),
            Some((n, hint)) => format!("{n}: Pondra writes {hint}"),
            None => format!("{}: the options go in parentheses after the path: (FORMAT csv, HEADER true)", w.value),
        });
    }
    if p.consume_token(&Token::LParen) && !p.consume_token(&Token::RParen) {
        loop {
            let Ok(k) = p.parse_identifier() else { return invalid("an option's name".into()) };
            let name = k.value.to_uppercase();
            if let Some((_, hint)) = LOAD_REFUSED.iter().find(|(n, _)| *n == name) {
                return invalid(format!("{name}: Pondra writes {hint}"));
            }
            let eq = p.consume_token(&Token::Eq); // (Snowflake's FORCE = TRUE: Pondra's is (FORCE true))
            if eq && name == "FORCE" {
                return invalid("FORCE: Pondra writes (FORCE true)".into());
            }
            let v = match p.peek_token().token {
                Token::Comma | Token::RParen => "true".to_string(),
                _ => match p.next_token().token {
                    Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) | Token::EscapedStringLiteral(s) | Token::Number(s, _) => s,
                    Token::Word(w) => w.value,
                    t => return invalid(format!("{}: a value, not {t}", k.value)),
                },
            };
            options.insert(k.value.to_lowercase(), v);
            if p.consume_token(&Token::RParen) {
                break;
            }
            if !p.consume_token(&Token::Comma) {
                return invalid("options are separated by commas".into());
            }
        }
    }
    match p.peek_token().token {
        Token::EOF | Token::SemiColon => {}
        t => return invalid(format!("{t} after the options")),
    }
    Some(crate::write::Stmt::CopyInto(table, from, options))
}

/// Leader: keep a secret, sealed. Its scope's bucket may have no other secret's scope in it:
/// a bucket is read with one secret.
/// A secret's type, scope and values, checked, and sealed (`made`).
fn made(name: &str, mut params: BTreeMap<String, String>) -> Result<Secret> {
    crate::ddl::check(name)?;
    let t = params.remove("type").ok_or_else(|| crate::codes::coded("22023", "which TYPE? (s3, r2, gcs, azure, http or generic)"))?.to_lowercase();
    let (known, schemes) = kind(&t)?;
    if let Some(k) = params.keys().find(|k| !known.is_empty() && !known.contains(&k.as_str())) {
        bail!(crate::codes::coded("22023", format!("a {t} secret has no {k}: {}", known.join(", "))));
    }
    let scope = params.remove("scope");
    ensure!(t != "git" || scope.is_some(), crate::codes::coded("22023", "a git secret says where its token may go: SCOPE 'https://github.com/acme'"));
    if let Some(s) = &scope {
        ensure!(!is_blob(s), crate::codes::coded("0A000", format!("{s}: a blob: URL is a browser tab's own file: only that tab's page reads it, so no secret's SCOPE may be one: give the secret a URL the node reaches")));
        ensure!(!schemes.is_empty(), crate::codes::coded("22023", format!("a {t} secret has no SCOPE: it is sent to no URL by itself, what names it (a procedure's pondra.secret, a connection's or a channel's SECRET) reads its values")));
        ensure!(scheme(s).is_some_and(|x| schemes.contains(&x)), crate::codes::coded("22023", format!("a {t} secret's SCOPE is a URL of {}", schemes.iter().map(|s| format!("{s}://")).collect::<Vec<_>>().join(" or "))));
    }
    let (sealed, key) = seal_new(&serde_json::to_vec(&params)?)?;
    Ok(Secret { object_id: Default::default(), kind: t, scope, sealed, key: Some(key), temporary: false, trusted: false, lent: false })
}

/// Whether a secret's settings lend the node's own cloud identity (`PROVIDER credential_chain`): its environment's keys, or
/// the machine's role. Only a secret that says so does: one without keys is anonymous (`build`), and so is a connection
/// with no secret (`connect::bucket`).
pub(crate) fn lends_node(params: &BTreeMap<String, String>) -> bool {
    params.get("provider").is_some_and(|p| p.eq_ignore_ascii_case("credential_chain"))
}

/// Refuses `at`, a cloud address about to be reached with the environment's keys, where there is no environment: on a page,
/// where merely listing its variables (every `from_env` of object_store's does) panics in std and ends the module, with all
/// the page holds. Asked before each `from_env` that a page's build has.
pub(crate) fn has_keys(at: &str) -> Result<()> {
    // (a build without doors: the page's)
    ensure!(cfg!(feature = "doors"), crate::codes::coded("0A000", format!("{at}: a page has no cloud keys of its own: read a public file by its https:// address or through a connection to its bucket (CREATE CONNECTION), or ask a node for it")));
    Ok(())
}

/// A database made by CLONE keeps only what signs in as itself, never the server's own cloud identity: its maker is its
/// superuser, but a secret made there, lasting or temporary, brings its own keys (T3; a base's secrets stay behind too,
/// `branch::make`). Asked before anything else of the secret is read.
async fn not_in_clone(lake: &Lake, name: &str, params: &BTreeMap<String, String>) -> Result<()> {
    if lends_node(params) && crate::branch::is_clone(lake).await? {
        return Err(crate::codes::coded("42501", format!("secret {name}: PROVIDER credential_chain lends this server's own cloud identity, which a database made by CLONE never holds: give the secret its own keys (KEY_ID and SECRET, SERVICE_ACCOUNT_KEY, ACCOUNT_KEY or SAS_TOKEN)")));
    }
    Ok(())
}

/// `CREATE TEMPORARY SECRET`: a session's own, in this node's memory only (`temp.rs`), used by its
/// queries before the lake's of the same scope, never written anywhere. One made by anyone but an
/// admin or the node's owner reads with its own keys, on the public internet: not with the node's
/// credentials (S37), not a topic (its brokers name others to connect to), and not an address of
/// the node's own network (`net::Policy::Public`, S6).
pub async fn temporary(lake: &Lake, name: &str, params: BTreeMap<String, String>, by: &crate::auth::Principal) -> Result<Secret> {
    not_in_clone(lake, name, &params).await?;
    let trusted = owner() || by.role >= crate::auth::Role::Admin;
    if !trusted {
        ensure!(!lends_node(&params), crate::codes::coded("42501", format!("PROVIDER credential_chain reads with the node's own credentials, which only an admin lends: CREATE SECRET {name} (…, PROVIDER credential_chain, SCOPE '…') and GRANT USAGE ON SECRET {name}")));
        ensure!(!params.get("type").is_some_and(|t| t.eq_ignore_ascii_case("kafka")), crate::codes::coded("42501", "a temporary secret of TYPE kafka is an admin's: a topic's brokers name others to connect to, anywhere"));
    }
    Ok(Secret { temporary: true, trusted, ..made(name, params)? })
}

pub async fn create(lake: &Lake, name: &str, params: BTreeMap<String, String>, replace: bool, if_not_exists: bool) -> Result<serde_json::Value> {
    not_in_clone(lake, name, &params).await?;
    let secret = made(name, params)?;
    let scope = secret.scope.clone();
    if lake.cat.get::<Secret>(&secret_key(name)).await?.is_some() {
        ensure!(replace || if_not_exists, "secret {name} already exists (CREATE OR REPLACE SECRET)");
        if !replace {
            return Ok(serde_json::json!({"secret": name, "unchanged": true}));
        }
    }
    let bucket = |s: &str| root(s);
    if let Some(b) = scope.as_deref().and_then(bucket).filter(|_| secret.kind != "git") { // (git tokens: each person has their own for the same host)
        for (other, s) in list(lake).await? {
            let same = s.kind != "git" && s.scope.as_deref().is_some_and(|o| bucket(o).as_deref() == Some(b.as_str()));
            ensure!(other == name || !same, crate::codes::coded("42710", format!("{b} already has secret {other} for {}: a bucket is read with one secret (one SCOPE in it)", s.scope.unwrap_or_default())));
        }
    }
    lake.cat.commit(vec![(secret_key(name), json(&secret))], &[]).await?;
    Ok(serde_json::json!({"secret": name}))
}

/// `DROP SECRET name`, by `by`: kept sealed, to be undropped. With PURGE, kept nowhere: the copies that earlier drops of the name
/// kept go in the same commit, so a key that leaked leaves the lake's bucket (a dropped name with PURGE lets those go).
pub async fn drop(lake: &Lake, name: &str, if_exists: bool, purge: bool, by: &str) -> Result<serde_json::Value> {
    let kept = if purge { crate::undrop::kept_keys(lake, "secret", name).await? } else { vec![] };
    let here = lake.cat.get::<Secret>(&secret_key(name)).await?.is_some();
    if !here && kept.is_empty() {
        ensure!(if_exists, crate::codes::coded("42704", format!("no secret {name}")));
    }
    let puts = if here && !purge { crate::undrop::aside(lake, "secret", name, &[secret_key(name)], by).await? } else { vec![] };
    let gone: Vec<String> = kept.iter().cloned().chain(here.then(|| secret_key(name))).collect();
    if !gone.is_empty() {
        lake.cat.commit(puts, &gone).await?;
    }
    let mut out = serde_json::json!({"secret": name, "dropped": here});
    if purge {
        out["purged"] = kept.len().into(); // (the copies kept from earlier drops, let go)
    }
    Ok(out)
}

/// The lake's secrets, and the session's temporary ones (which win, by name).
pub async fn list(lake: &Lake) -> Result<Vec<(String, Secret)>> {
    let mut all: Vec<(String, Secret)> = crate::temp::secrets();
    for (name, s) in SECRETS.all(&lake.cat).await? {
        if !all.iter().any(|(n, _)| *n == name) {
            all.push((name, s));
        }
    }
    Ok(all)
}

/// May `scope` (the request being served's) use this secret? Its own temporary one, or one a user is granted
/// USAGE on (`GRANT USAGE ON SECRET`); a token's or a superuser's, any but a key lent to read a base.
pub(crate) fn usable(name: &str, s: &Secret, scope: &crate::rights::Scope) -> bool { !s.lent && (s.temporary || scope.secret(name)) }

/// The secret for a URL: the longest scope that is a prefix of it (no scope: every URL of its
/// type's schemes).
pub(crate) fn covering(secrets: &[(String, Secret)], url: &str, scope: &crate::rights::Scope) -> Option<(String, Secret)> {
    scoped(secrets.iter().filter(|(n, x)| usable(n, x, scope)), url)
}

/// The same among `secrets`, whoever asks.
fn scoped<'a>(secrets: impl Iterator<Item = &'a (String, Secret)>, url: &str) -> Option<(String, Secret)> {
    let s = scheme(url)?;
    secrets.filter(|(_, x)| !matches!(x.kind.as_str(), "pondra" | "git") && kind(&x.kind).is_ok_and(|(_, schemes)| schemes.contains(&s)))
        .filter(|(_, x)| x.scope.as_deref().is_none_or(|p| within(url, p)))
        .max_by_key(|(_, x)| x.scope.as_ref().map_or(0, |p| p.len() + 1)).cloned()
}

/// Is `url` inside `scope`? The scope whole, or followed by a path, a query or a fragment: so
/// `http://127.0.0.1:979` doesn't cover port 9790, nor `s3://data` the bucket `data-other` (S7), nor `s3://data/a` what
/// `s3://data/a/../b` reads (`in_its_folder`).
fn within(url: &str, scope: &str) -> bool {
    url.strip_prefix(scope).is_some_and(|rest| (scope.ends_with('/') || rest.is_empty() || rest.starts_with(['/', '?', '#'])) && !crate::lake_files::leaves(rest))
}

/// A secret's values by its name, for a procedure's code (`auth::lent_secret`): its settings, and
/// `type` and `scope`.
pub async fn reveal(lake: &Lake, name: &str, scope: &crate::rights::Scope) -> Result<BTreeMap<String, String>> {
    let (name, s) = list(lake).await?.into_iter().find(|(n, _)| n == name).ok_or_else(|| crate::codes::coded("42704", format!("no secret {name} (CREATE SECRET {name} (TYPE generic, …))")))?;
    ensure!(usable(&name, &s, scope), "permission denied: USAGE on secret {name} (GRANT USAGE ON SECRET {name} TO …)");
    let mut values = open(&name, &s)?;
    values.entry("type".into()).or_insert(s.kind.clone());
    Ok(values)
}

/// A secret's values, for the catalog that was attached with it (`catalogs.rs`).
pub(crate) fn reveal_secret(name: &str, s: &Secret) -> Result<BTreeMap<String, String>> { open(name, s) }

/// A secret's values: its data key unwrapped by the master key, then its values opened with it.
fn open(name: &str, s: &Secret) -> Result<BTreeMap<String, String>> {
    let damaged = || anyhow!("secret {name} was sealed with another master key: every node needs the same PONDRA_SECRET_KEY, PONDRA_ADMIN_TOKEN or PONDRA_SHARED_KEY_FILE (or PONDRA_KMS_COMMAND)");
    let plain = match &s.key {
        Some(wrapped) => {
            let key = unwrap_key(wrapped).map_err(|e| anyhow!("{}: {e:#}", damaged()))?;
            open_with(&key, &s.sealed).ok_or_else(damaged)?
        }
        None => masters()?.iter().find_map(|m| open_with(m, &s.sealed)).ok_or_else(damaged)?, // (sealed before round 29: by a master key itself)
    };
    Ok(serde_json::from_slice(&plain)?)
}

/// `plain` sealed with a new data key: (the sealed values, the data key wrapped by the master key).
fn seal_new(plain: &[u8]) -> Result<(String, String)> {
    let mut key = [0u8; 32];
    crate::crypto::random(&mut key)?;
    Ok((seal_with(&key, plain)?, wrap_key(&key)?))
}

fn seal_with(key: &[u8], plain: &[u8]) -> Result<String> {
    let mut nonce = [0u8; 12];
    crate::crypto::random(&mut nonce)?;
    let key: &[u8; 32] = key.try_into().map_err(|_| anyhow!("key"))?;
    let mut data = plain.to_vec();
    crate::crypto::seal(key, nonce, &mut data)?;
    Ok(B64.encode([nonce.as_slice(), &data].concat()))
}

fn open_with(key: &[u8], sealed: &str) -> Option<Vec<u8>> {
    let sealed = B64.decode(sealed).ok()?;
    (sealed.len() > 12).then_some(())?;
    let (nonce, data) = sealed.split_at(12);
    let mut data = data.to_vec();
    let key: &[u8; 32] = key.try_into().ok()?;
    crate::crypto::open(key, nonce.try_into().ok()?, &mut data).ok().map(|p| p.to_vec())
}

/// Data keys unwrapped so far (by their wrapped form): a query using a secret again doesn't ask the
/// key service again.
static UNWRAPPED: std::sync::LazyLock<std::sync::Mutex<HashMap<String, Vec<u8>>>> = std::sync::LazyLock::new(Default::default);

/// A data key wrapped by the master key: by `PONDRA_KMS_COMMAND wrap` (a key service: its key never
/// leaves it), or sealed with the local master key (`PONDRA_SECRET_KEY`, else the admin token's, else
/// this machine's).
fn wrap_key(key: &[u8]) -> Result<String> {
    match kms() {
        Some(cmd) => Ok(format!("kms:{}", kms_run(&cmd, "wrap", &B64.encode(key))?)),
        None => seal_with(&master()?, key),
    }
}

/// A data key, unwrapped: by the key service for `kms:…`; else by the master key, or one of the others
/// that may have wrapped it (`masters`) while keys move to a new one (`rewrap`).
fn unwrap_key(wrapped: &str) -> Result<Vec<u8>> {
    if let Some(k) = UNWRAPPED.lock().unwrap_or_else(|e| e.into_inner()).get(wrapped) {
        return Ok(k.clone());
    }
    let key = match wrapped.strip_prefix("kms:") {
        Some(w) => B64.decode(kms_run(&kms().context("this secret's key was wrapped by a key service: set PONDRA_KMS_COMMAND")?, "unwrap", w)?)?,
        None => masters()?.iter().find_map(|m| open_with(m, wrapped)).context("its key was wrapped by another master key: set the PONDRA_SECRET_KEY or PONDRA_ADMIN_TOKEN it was sealed with (or the old one as PONDRA_SECRET_KEY_PREVIOUS / PONDRA_ADMIN_TOKEN_PREVIOUS)")?,
    };
    UNWRAPPED.lock().unwrap_or_else(|e| e.into_inner()).insert(wrapped.to_string(), key.clone());
    Ok(key)
}

fn kms() -> Option<String> { crate::env::get("PONDRA_KMS_COMMAND").filter(|c| !c.trim().is_empty()) }

/// Run the key service's command (`<command> wrap|unwrap`, the input on stdin, the answer on stdout):
/// `aws kms`, `gcloud kms`, `az keyvault key`, `vault write transit/…`, through a short script.
fn kms_run(cmd: &str, what: &str, input: &str) -> Result<String> {
    use std::io::Write;
    let shell = if cfg!(windows) { ("cmd", "/C") } else { ("sh", "-c") };
    let mut child = crate::env::program(shell.0).args([shell.1, &format!("{cmd} {what}")]).stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped()).spawn().context("PONDRA_KMS_COMMAND")?;
    child.stdin.take().context("stdin")?.write_all(input.as_bytes())?;
    let out = child.wait_with_output()?;
    ensure!(out.status.success(), "PONDRA_KMS_COMMAND {what}: {}", String::from_utf8_lossy(&out.stderr).trim());
    Ok(String::from_utf8(out.stdout)?.trim().to_string())
}

/// Is the master key one every node can have: `PONDRA_SECRET_KEY`, the admin token (every node of a
/// cluster with one has the same), a key service, or a file every node is given (`PONDRA_SHARED_KEY_FILE`)?
/// Never only this machine's own (`~/.pondra/secret.key`), which a node on another machine couldn't open with.
pub fn shared_master() -> bool {
    kms().is_some() || ["PONDRA_SECRET_KEY", "PONDRA_ADMIN_TOKEN", "PONDRA_SHARED_KEY_FILE"].iter().any(|v| crate::env::is_set(v))
}

/// `plain` sealed with a data key of its own, which the master key wraps: (the sealed bytes, the
/// wrapped key). The lake's own keys are kept this way (`users::Kept`), as a secret's values are.
pub fn seal(plain: &[u8]) -> Result<(String, String)> { seal_new(plain) }

/// What `seal` made, opened: its data key unwrapped by the master key (or the previous one).
pub fn unseal(sealed: &str, wrapped: &str) -> Result<Vec<u8>> { open_with(&unwrap_key(wrapped)?, sealed).context("sealed with another data key") }

/// A data key wrapped again by the master key in use now, when another wrapped it (the previous
/// master key, or the local key before a key service was set); `None` when it needs nothing.
pub fn rewrapped(wrapped: &str) -> Result<Option<String>> {
    if wrapped.starts_with("kms:") == kms().is_some() && (wrapped.starts_with("kms:") || open_with(&master()?, wrapped).is_some()) {
        return Ok(None);
    }
    Ok(Some(wrap_key(&unwrap_key(wrapped)?)?))
}

/// Leader: every secret's data key wrapped by the master key in use now (after it changed: the
/// previous one still set), its values untouched. How many were.
pub async fn rewrap(lake: &Lake) -> Result<usize> {
    let mut puts = vec![];
    for (name, mut s) in SECRETS.all(&lake.cat).await? {
        match s.key.clone() {
            Some(w) => match rewrapped(&w)? {
                Some(again) => s.key = Some(again),
                None => continue,
            },
            None => {
                // (sealed by the master key itself, before round 29: sealed again, with a key of its own)
                let plain = masters()?.iter().find_map(|m| open_with(m, &s.sealed)).with_context(|| format!("secret {name}"))?;
                (s.sealed, s.key) = { let (a, b) = seal_new(&plain)?; (a, Some(b)) };
            }
        }
        puts.push(SECRETS.put(&name, &s));
    }
    let n = puts.len();
    if n > 0 {
        lake.cat.commit(puts, &[]).await?;
    }
    Ok(n)
}

/// The master key, when no key service is set: `PONDRA_SECRET_KEY` (the same on every node of a
/// cluster), else the admin token's (`admin_key`: every node of a cluster with one has it), else the
/// key in `PONDRA_SHARED_KEY_FILE` (a volume every node mounts: Compose's), else one made for this
/// machine (`~/.pondra/secret.key`), enough for nodes that share it.
fn master() -> Result<[u8; 32]> {
    if let Some(k) = crate::env::get("PONDRA_SECRET_KEY") {
        if k.chars().count() < 16 {
            // (as the admin token's: the key opens what the bucket holds sealed, so whoever reads the bucket can try short ones offline)
            static SAID: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
            if !SAID.swap(true, std::sync::atomic::Ordering::Relaxed) {
                eprintln!("PONDRA_SECRET_KEY is short: it guards the lake's keys and secrets (use 32 random characters or more)");
            }
        }
        return Ok(sha256_of(&k));
    }
    if let Some(t) = crate::env::get("PONDRA_ADMIN_TOKEN") {
        return Ok(admin_key(&t));
    }
    if let Some(file) = crate::env::os("PONDRA_SHARED_KEY_FILE") {
        return Ok(sha256_of(&key_file(std::path::Path::new(&file))?));
    }
    Ok(sha256_of(&machine_key()?))
}

/// The master keys before the one in use, which may have wrapped a data key: keys they wrapped still
/// open, and the leader rewraps them with the new one when it starts (`rewrap`). The admin token is
/// one of them when a lake moved from it to `PONDRA_SECRET_KEY`; this machine's key only if an older
/// release made it (`machine_key_if_made`).
fn previous() -> Vec<[u8; 32]> {
    let set = crate::env::get;
    [
        set("PONDRA_SECRET_KEY_PREVIOUS").map(|k| sha256_of(&k)),
        set("PONDRA_ADMIN_TOKEN").map(|t| admin_key(&t)),
        set("PONDRA_ADMIN_TOKEN_PREVIOUS").map(|t| admin_key(&t)),
        machine_key_if_made().map(|k| sha256_of(&k)),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// The master key in use first, then the others (`previous`): what may open a data key.
fn masters() -> Result<Vec<[u8; 32]>> {
    let mut all = vec![master()?];
    all.extend(previous());
    Ok(all)
}

/// The master key an admin token makes: PBKDF2 over the token, so a short token can't be guessed
/// offline from what the bucket holds (the keys sealed by it). Worked out once a process per token.
fn admin_key(token: &str) -> [u8; 32] {
    static KEYS: std::sync::LazyLock<Mutex<HashMap<String, [u8; 32]>>> = std::sync::LazyLock::new(Default::default);
    if let Some(k) = KEYS.lock().unwrap_or_else(|e| e.into_inner()).get(token) {
        return *k;
    }
    if token.chars().count() < 16 {
        eprintln!("the admin token is short: it guards the lake's keys and secrets too (use 32 random characters or more)");
    }
    let mut key = [0u8; 32];
    let rounds = std::num::NonZeroU32::new(100_000).expect("non-zero");
    crate::crypto::pbkdf2_sha256(rounds, b"pondra: the master key from the admin token", token.as_bytes(), &mut key);
    KEYS.lock().unwrap_or_else(|e| e.into_inner()).insert(token.to_string(), key);
    key
}

/// A key's SHA-256: the 32 bytes AES-256 takes.
fn sha256_of(key: &str) -> [u8; 32] { crate::crypto::sha256(key.as_bytes()) }

/// This machine's key if an older release made one (`machine_key`'s file): never made here.
fn machine_key_if_made() -> Option<String> {
    let key = std::fs::read_to_string(crate::env::home()?.join(".pondra").join("secret.key")).ok()?;
    Some(key.trim().to_string()).filter(|k| is_key(k))
}

/// A machine key is 32 random bytes in hex: anything else in its file is refused, never used.
fn is_key(k: &str) -> bool { k.len() == 64 && k.bytes().all(|b| b.is_ascii_hexdigit()) }

fn machine_key() -> Result<String> {
    key_file(&crate::env::home().context("secrets need a key: set PONDRA_SECRET_KEY")?.join(".pondra").join("secret.key"))
}

/// The key in `path`, made there if there is none yet: the machine's, or the one the nodes share.
fn key_file(path: &std::path::Path) -> Result<String> {
    if let Ok(k) = std::fs::read_to_string(path) {
        return checked_key(path, &k);
    }
    std::fs::create_dir_all(path.parent().context("a key file's folder")?)?;
    let mut bytes = [0u8; 32];
    crate::crypto::random(&mut bytes)?;
    let key: String = crate::text::hex(&bytes);
    match link_key(&key, path) {
        Ok(()) => Ok(key),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => checked_key(path, &std::fs::read_to_string(path)?), // (another node, at once: a file is linked only once whole)
        Err(e) => Err(e.into()),
    }
}

/// The key in a machine key file, trimmed: a file that holds less than a key is an error (a crash
/// once left an empty one, and it would have sealed secrets with nothing).
fn checked_key(path: &std::path::Path, text: &str) -> Result<String> {
    let k = text.trim();
    if !is_key(k) {
        bail!("{} is empty or cut short ({} characters, not 64): if no secret was sealed with it, delete it and a new one is made; otherwise restore it from a backup", path.display(), k.len());
    }
    Ok(k.to_string())
}

/// Writes `key` as `path`, whole or not at all: it goes to a file of its own beside `path`, is synced,
/// then hard-linked to `path`, which fails if `path` exists (another node made it first). A crash
/// leaves at most a stray file beside the key, never half a key.
fn link_key(key: &str, path: &std::path::Path) -> std::io::Result<()> {
    let mut salt = [0u8; 8];
    crate::crypto::random(&mut salt).map_err(|_| std::io::Error::other("no randomness"))?;
    let tmp = path.with_file_name(format!("secret.key.{}.{}", std::process::id(), crate::text::hex(&salt)));
    let mut f = std::fs::OpenOptions::new();
    f.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut f, 0o600);
    let linked = f
        .open(&tmp)
        .and_then(|mut file| {
            std::io::Write::write_all(&mut file, key.as_bytes())?;
            file.sync_all()
        })
        .and_then(|()| std::fs::hard_link(&tmp, path));
    let _ = std::fs::remove_file(&tmp); // (the key's name holds the key now, or nothing did)
    linked
}

/// `secrets()`: each secret's name, type and scope — never its values.
pub fn register_secrets(ctx: &datafusion::prelude::SessionContext, lake: std::sync::Weak<Lake>) {
    ctx.register_udtf("secrets", Arc::new(Listing(lake)));
}

#[derive(Debug)]
struct Listing(std::sync::Weak<Lake>); // (in the session the lake keeps: `engine::Tier::Lake`)

impl datafusion::catalog::TableFunctionImpl for Listing {
    fn call(&self, _: &[datafusion::prelude::Expr]) -> datafusion::error::Result<Arc<dyn datafusion::catalog::TableProvider>> {
        Ok(Arc::new(Secrets(crate::store::Lake::of(&self.0)?)))
    }
}

struct Secrets(Arc<Lake>);

impl std::fmt::Debug for Secrets {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "secrets()") }
}

#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for Secrets {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        use datafusion::arrow::datatypes::{DataType::Utf8, Field, Schema};
        Arc::new(Schema::new(vec![Field::new("name", Utf8, false), Field::new("type", Utf8, false), Field::new("scope", Utf8, true)]))
    }
    fn table_type(&self) -> datafusion::datasource::TableType { datafusion::datasource::TableType::View }

    async fn scan(&self, state: &dyn datafusion::catalog::Session, projection: Option<&Vec<usize>>, _: &[datafusion::prelude::Expr], _: Option<usize>) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        use datafusion::arrow::array::StringArray;
        let e = |e: anyhow::Error| datafusion::error::DataFusionError::External(e.into());
        let all = list(&self.0).await.map_err(e)?;
        let columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = vec![
            Arc::new(all.iter().map(|(n, _)| Some(n.as_str())).collect::<StringArray>()),
            Arc::new(all.iter().map(|(_, s)| Some(s.kind.as_str())).collect::<StringArray>()),
            Arc::new(all.iter().map(|(_, s)| s.scope.as_deref()).collect::<StringArray>()),
        ];
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(self.schema(), columns)?;
        datafusion::catalog::MemTable::try_new(self.schema(), vec![vec![batch]])?.scan(state, projection, &[], None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `COPY INTO t FROM (SELECT …)` keeps its query's values as written: `''` and `\'` in a string parse back to the
    /// same query (12-18 audit M2: sqlparser's own print lost a quote, or ended the string early).
    #[test]
    fn a_copy_into_querys_values_stay_in_their_strings() -> Result<()> {
        use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
        let query = r"SELECT 'a''''b' AS s, 'x\''' AS t FROM read_csv('s3://b/x/*.csv')";
        let q = match copy_into(&format!("COPY INTO t FROM ({query})"))? {
            crate::write::Stmt::CopyInto(_, crate::copy::Source::Query(q), _) => q,
            crate::write::Stmt::Invalid(e) => anyhow::bail!("{e}"),
            _ => anyhow::bail!("not a COPY INTO from a query"),
        };
        let parse = |s: &str| Parser::new(&GenericDialect {}).try_with_sql(s).and_then(|mut p| p.parse_query());
        assert_eq!(parse(&q)?, parse(query)?, "{q}");
        Ok(())
    }

    /// `said` names no caller, so it words an error as for one not shown code: a routine's quoted line is cut (S27, M8). A
    /// door that knows its caller words it with `codes::told`.
    #[test]
    fn said_fails_closed() {
        let e = anyhow::anyhow!("ZeroDivisionError: division by zero\n  line 2: total = rate / 0");
        assert_eq!(said(&e), "ZeroDivisionError: division by zero\n  line 2");
    }

    /// A bucket's KMS key (`KMS_KEY_ID`, DuckDB's name, beside `REGION`) encrypts each object written with it: the
    /// write asks the bucket for SSE-KMS with that key. Without one, the write asks for nothing, and the bucket's own
    /// encryption at rest holds.
    #[tokio::test]
    async fn a_kms_key_encrypts_each_object_written_with_it() -> Result<()> {
        use object_store::ObjectStoreExt as _;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let heard = tokio::spawn(async move {
            let mut said = Vec::new();
            while said.len() < 2 {
                let (mut c, _) = listener.accept().await?;
                let mut got = Vec::new();
                while !got.windows(4).any(|w| w == b"\r\n\r\n") {
                    let mut buf = [0; 4096];
                    let n = c.read(&mut buf).await?;
                    anyhow::ensure!(n > 0, "the request ended before its headers did");
                    got.extend_from_slice(&buf[..n]);
                }
                said.push(String::from_utf8_lossy(&got).to_lowercase());
                c.write_all(b"HTTP/1.1 200 OK\r\nETag: \"e\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await?;
            }
            anyhow::Ok(said)
        });
        let key = "arn:aws:kms:eu-west-1:111122223333:key/k1";
        for kms in [Some(key), None] {
            let mut p: BTreeMap<String, String> = [("key_id", "k"), ("secret", "s"), ("region", "eu-west-1"), ("endpoint", endpoint.as_str())].map(|(k, v)| (k.to_string(), v.to_string())).into();
            p.extend(kms.map(|k| ("kms_key_id".to_string(), k.to_string())));
            build(&url::Url::parse("s3://b/lake")?, Some(&p), For::Files)?.put(&object_store::path::Path::from("lake/o"), b"x".to_vec().into()).await?;
        }
        let said = heard.await??;
        assert!(said[0].starts_with("put "), "{}", said[0]);
        assert!(said[0].contains("x-amz-server-side-encryption: aws:kms\r\n"), "{}", said[0]);
        assert!(said[0].contains(&format!("x-amz-server-side-encryption-aws-kms-key-id: {key}\r\n")), "{}", said[0]);
        assert!(!said[1].contains("x-amz-server-side-encryption"), "no key, no header: {}", said[1]);
        assert!(kind("s3")?.0.contains(&"kms_key_id") && kind("r2")?.0.contains(&"kms_key_id"), "a secret takes it");
        Ok(())
    }

    /// The environment's KMS key is the lake's own bucket's, and its alone (11-09 audit H2): the lake's tables, catalog and
    /// backups are written with it, and a bucket the chain reaches otherwise, maybe another account's, is sent only a key
    /// its own secret names.
    #[test]
    fn the_environments_kms_key_is_the_lakes_bucket_alone() {
        use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
        let key = |k: &str| k.parse::<AmazonS3ConfigKey>().unwrap(); // (its encryption keys' type isn't object_store's to name)
        let lakes = "arn:aws:kms:eu-west-1:111122223333:key/lake";
        let env = || Some(lakes.to_string());
        assert_eq!(kms_key(None, true, env).as_deref(), Some(lakes), "the lake's bucket on the chain");
        assert_eq!(kms_key(None, false, env), None, "another bucket on the chain");
        assert_eq!(kms_key(Some("own".into()), true, env).as_deref(), Some("own"), "a secret's own key first");
        assert_eq!(kms_key(Some("own".into()), false, env).as_deref(), Some("own"));
        let b = crate::store::with_kms(AmazonS3Builder::new(), env());
        assert_eq!(b.get_config_value(&key("aws_server_side_encryption")).as_deref(), Some("aws:kms"));
        assert_eq!(b.get_config_value(&key("aws_sse_kms_key_id")).as_deref(), Some(lakes));
        let none = crate::store::with_kms(AmazonS3Builder::new(), None);
        assert_eq!(none.get_config_value(&key("aws_sse_kms_key_id")), None);
    }

    /// COPY's folders, as either wording lists them, keep a column's name that holds a comma (12-22: cut in two).
    #[test]
    fn a_copys_partition_columns_are_the_names_written() {
        for by in [r#"(FORMAT parquet, PARTITION_BY ("Reg,ion (EU)", Day))"#, r#"STORED AS parquet PARTITIONED BY ("Reg,ion (EU)", Day)"#] {
            match crate::write::parse(&format!("COPY t TO 's3://b/out/' {by}")) {
                Some(crate::write::Stmt::CopyTo(_, _, options)) => assert_eq!(crate::text::names(&options["partition_by"]), ["Reg,ion (EU)", "day"], "{by}"),
                _ => panic!("{by}: not a COPY to a file"),
            }
        }
    }

    #[test]
    fn copy_to_stdout_and_from_stdin_off_the_port_are_refused_by_name() {
        let said = |sql: &str| match copy(sql) {
            Ok(crate::write::Stmt::Refused(code, words)) => (code, words),
            _ => panic!("{sql}: not refused"),
        };
        let (code, words) = said("COPY (SELECT id FROM customers) TO STDOUT WITH (FORMAT csv, HEADER true)");
        assert!(code == "0A000" && words.contains("POST /sql?format=csv"), "{words}");
        assert!(said("COPY orders (id, amount) FROM STDIN").1.contains("COPY INTO orders FROM 'path or URL' loads files, and POST /append/orders"));
        assert!(said("COPY orders FROM '/srv/orders.csv'").1.starts_with("COPY orders FROM a file reads a file of Postgres's own server"));
        assert!(matches!(copy("COPY orders TO 's3://b/o.parquet' (FORMAT parquet)"), Ok(crate::write::Stmt::CopyTo(..))), "a COPY to a file is as it was");
    }

    /// `E'\t'` is a tab in a COPY's options (the tokenizer has read its escape; the option's value was refused), in `OPTIONS`
    /// and in `COPY INTO`'s too.
    #[test]
    fn a_copys_escaped_tab_is_a_tab() {
        let options = |sql: &str| match copy(sql) {
            Ok(crate::write::Stmt::CopyTo(_, _, o)) => o,
            _ => panic!("{sql}: not a COPY TO"),
        };
        assert_eq!(options(r"COPY t TO 'x.csv' (DELIMITER E'\t')")["delimiter"], "\t");
        assert_eq!(options(r"COPY t TO 'x.csv' OPTIONS ('format.delimiter' E'\t')")["delimiter"], "\t");
        match copy_into(r"COPY INTO t FROM 'x.txt' (FORMAT csv, DELIM E'\t')") {
            Ok(crate::write::Stmt::CopyInto(_, _, o)) => assert_eq!(o["delim"], "\t"),
            _ => panic!("COPY INTO with E'\\t' is not a COPY INTO"),
        }
    }

    #[test]
    fn a_machine_key_file_is_whole_or_refused() {
        let key = "ab".repeat(32);
        let p = std::path::Path::new("secret.key");
        assert_eq!(checked_key(p, &format!("{key}\n")).unwrap(), key);
        assert!(checked_key(p, "ab").is_err());
        assert!(checked_key(p, "").is_err());
        let dir = std::env::temp_dir().join(format!("pondra-key-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("secret.key");
        let _ = std::fs::remove_file(&path);
        link_key(&key, &path).unwrap();
        assert!(link_key(&"cd".repeat(32), &path).is_err_and(|e| e.kind() == std::io::ErrorKind::AlreadyExists));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), key);
        let shared = dir.join("shared").join("secret.key"); // (PONDRA_SHARED_KEY_FILE's: made by the first node, read by the others)
        let made = key_file(&shared).unwrap();
        assert!(is_key(&made) && key_file(&shared).unwrap() == made);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_scope_covers_its_url_whole_or_followed_by_a_path() {
        assert!(within("http://127.0.0.1:979/x.csv", "http://127.0.0.1:979") && within("http://127.0.0.1:979", "http://127.0.0.1:979"));
        assert!(within("s3://data/a/b.parquet", "s3://data/a/") && within("https://h/x?y=1", "https://h/x"));
        assert!(!within("http://127.0.0.1:9790/x.csv", "http://127.0.0.1:979"), "another port");
        assert!(!within("s3://data-other/x", "s3://data") && !within("https://prod.example.com.evil.net/", "https://prod.example.com"), "another bucket, another host");
        assert!(!within("s3://data/ab/x", "s3://data/a"), "another folder");
        for left in ["s3://data/a/../b/x", "s3://data/a/%2e%2E/b/x", "s3://data/a/.\t./b/x", "s3://data/a/.. "] {
            assert!(!within(left, "s3://data/a") && !within(left, "s3://data/a/"), "{left:?}: another folder, once its `..` is read");
            assert_eq!(crate::codes::of(&in_its_folder(left).unwrap_err()), "42501");
        }
    }

    #[test]
    fn a_name_that_leaves_its_folder_is_any_form_of_dot_dot() {
        for name in ["../t", "d/../t", ".%2e/t", "%2E%2E/t", "d\\..\\t", "d/./t"] {
            assert!(crate::lake_files::leaves(name), "{name}");
        }
        for name in ["a/b.csv", "d/**/*.parquet", "x..y.csv"] {
            assert!(!crate::lake_files::leaves(name), "{name}");
        }
    }

    /// An extension's read of a web address follows no redirect (audit 12-08 M3): its store, made for the read and never
    /// registered, answers a 302 with an error naming where it led, while SQL's store of the same URL still follows it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_extensions_file_read_follows_no_redirect() -> Result<()> {
        use object_store_df::ObjectStoreExt as _;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let root = format!("http://{}", listener.local_addr()?);
        let here = format!("{root}/here");
        let to = here.clone();
        let server = tokio::spawn(async move {
            while let Ok((mut c, _)) = listener.accept().await {
                let mut got = Vec::new();
                while !got.windows(4).any(|w| w == b"\r\n\r\n") {
                    let mut buf = [0; 4096];
                    match c.read(&mut buf).await {
                        Ok(n) if n > 0 => got.extend_from_slice(&buf[..n]),
                        _ => break,
                    }
                }
                let away = String::from_utf8_lossy(&got).split_whitespace().nth(1) == Some("/away");
                let answer = match away {
                    true => format!("HTTP/1.1 302 Found\r\nLocation: {to}?X-Amz-Signature=sealed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                    false => "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n".to_string(),
                };
                let _ = c.write_all(answer.as_bytes()).await;
            }
        });
        let dir = std::env::temp_dir().join(format!("pondra-unfollowed-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let (url, everyone) = (format!("{root}/away"), crate::rights::Scope::everything());
        let (unfollowed, at) = store_following(&lake, &url, &everyone, false).await?;
        let e = unfollowed.head(&at).await.expect_err("an extension's read stops at the redirect");
        let said = format!("{:#}", anyhow::Error::from(e));
        assert!(said.contains(&format!("redirected to {here}:")), "names where it led: {said}");
        assert!(!said.contains("sealed"), "not its query: {said}");
        assert!(lake.state::<Stores>()?.with(&root).is_none(), "made for the read alone: SQL's stores untouched");
        assert!(lake.rt.object_store(&ListingTableUrl::parse(&url)?).is_err(), "and never registered in the lake's runtime");
        let (followed, at) = store(&lake, &url, &everyone).await?;
        assert_eq!(followed.head(&at).await?.size, 2, "SQL's store of the same URL still follows it");
        server.abort();
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// Two lakes in one process each make a bucket's store in their own runtime (`Stores` is the lake's): the second is not
    /// skipped for the first's, as one per-node list of what was made skipped it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_lakes_each_make_a_buckets_store_in_their_own_runtime() -> Result<()> {
        let url = "https://example.com/data/x.csv";
        let mut lakes = vec![];
        for _ in 0..2 {
            let dir = std::env::temp_dir().join(format!("pondra-two-stores-{}", uuid::Uuid::new_v4()));
            let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            register(&lake, url, &crate::rights::Scope::everything()).await?;
            assert!(lake.rt.object_store(&ListingTableUrl::parse(url)?).is_ok(), "the store is in this lake's runtime");
            assert_eq!(lake.state::<Stores>()?.with("https://example.com").as_deref(), Some("the node's own"));
            lakes.push((lake, dir));
        }
        for (lake, dir) in lakes {
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
        }
        Ok(())
    }

    /// A query of files stays on the node only where they are its machine's: a reader's relative name is the lake's files,
    /// which every node reads, so it spreads as a table does; an owner's is a path on the machine, as an absolute path is,
    /// and a share's links are its node's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_files_the_machine_alone_has_keep_a_query_on_it() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-local-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let named = |url: &str, format: &str| crate::ext_names::name(&Spec { urls: vec![url.to_string()], format: format.to_string(), options: Default::default() });
        assert!(!scope(false, async { local(&lake, &named("spread/", "csvw")) }).await, "(a reader's relative name: the lake's files)");
        assert!(scope(true, async { local(&lake, &named("spread/", "csvw")) }).await, "(the owner's: a path on the machine)");
        assert!(scope(false, async { local(&lake, &named("/etc/x.csv", "csv")) }).await, "(an absolute path)");
        assert!(!scope(false, async { local(&lake, &named("s3://b/x.parquet", "parquet")) }).await, "(a bucket's)");
        assert!(scope(false, async { local(&lake, &named("s3://b/x", "share")) }).await, "(a share's links)");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn own_file_takes_no_escaped_dot_dot() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-own-file-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let files = format!("{}/files", lake.url.trim_end_matches('/'));
        assert!(own_file(&lake, &format!("{files}/orders.csv")));
        assert!(!own_file(&lake, &format!("{files}/%2E%2E/catalog")), "an escaped .. reaches past files/");
        assert!(!own_file(&lake, &format!("file://{files}/.\t./catalog")), "a tab in it is nothing to a URL's parser");
        assert!(own_file(&lake, &format!("file://{files}/orders.csv")), "a file listed in the lake, as COPY INTO reads it, is the lake's too");
        assert!(!own_file(&lake, &format!("file://{files}/%2E%2E/catalog")));
        assert!(!own_file(&lake, "file:///elsewhere/files/x"));
        assert!(!own_file(&lake, &format!("{files}/.\t./catalog")), "a tab in it is nothing to a URL's parser: `..` still");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn own_stage_takes_only_the_callers_slug_and_no_escaped_dot_dot() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-own-stage-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let stage = format!("{}/stage", lake.url.trim_end_matches('/'));
        let ali = crate::auth::Principal { name: "ali".into(), role: crate::auth::Role::Write, scope: crate::rights::Scope::everything(), door: "http", from: None, client_name: None, operator: false, epoch: 0, until: None, reads: false, provider: None }.asking();
        let scope = ali.scope;
        assert!(!own_stage(&lake, &format!("{stage}/616c69/j1/*.parquet"), &crate::rights::Scope::nothing()), "with no sign-in, none");
        assert!(own_stage(&lake, &format!("{stage}/616c69/j1/*.parquet"), &scope), "the caller's own staged rows");
        assert!(!own_stage(&lake, &format!("{stage}/626f62/j1/*.parquet"), &scope), "another user's slug");
        assert!(!own_stage(&lake, &format!("{stage}/616c69/%2E%2E/%2E%2E/files/x.parquet"), &scope), "an escaped .. reaches past the slug");
        assert!(!own_stage(&lake, &format!("{stage}/616c69/../../files/x.parquet"), &scope), "a plain .. reaches past the slug");
        assert!(!own_file(&lake, &format!("{stage}/616c69/j1/*.parquet")), "not the lake's files");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// One statement as `pondra sql` runs it (`cli.rs`), for a caller that is the program that started the node or not:
    /// its rows, or its error.
    async fn run(lake: &Lake, owner: bool, sql: &str) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
        let node = &crate::auth::Principal::node().scope;
        let expanded = crate::routines::expand(lake, sql, node).await?;
        let planned = crate::sys::planned(&expanded)?;
        scope(owner, async {
            anyhow::Ok(crate::engine::with_files(crate::query::session_for(lake, &expanded, "", None, node).await?).sql(&planned).await?.collect().await?)
        })
        .await
    }

    /// Each apply's files and a kept plan's are a database's code: every way SQL reads a file refuses them (42501) to a caller who may
    /// not see code, whatever spelling names them, and a pattern above them passes over them for everyone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_applys_files_are_read_by_who_may_see_code_only() -> Result<()> {
        use crate::rights::Scope;
        let dir = std::env::temp_dir().join(format!("pondra-kept-read-{}", uuid::Uuid::new_v4().simple()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        for (at, text) in [("files/.deploys/1/seed.csv", "a\nsecret\n"), ("files/.versions/open.csv/1.csv", "a\nold\n"), ("files/open.csv", "a\nopen\n")] {
            lake.put(at, bytes::Bytes::from(text)).await?;
        }
        let reads = |who: Scope, sql: String| {
            let lake = lake.clone();
            async move {
                let expanded = crate::routines::expand(&lake, &sql, &who).await?;
                let planned = crate::sys::planned(&expanded)?;
                let rows = scope(false, async { anyhow::Ok(crate::engine::with_files(crate::query::session_for(&lake, &expanded, "", None, &who).await?).sql(&planned).await?.collect().await?) }).await?;
                anyhow::Ok(datafusion::arrow::util::pretty::pretty_format_batches(&rows)?.to_string())
            }
        };
        let files = format!("{}/files", lake.url.trim_end_matches('/'));
        for sql in [
            "SELECT decode(file_read('.deploys/1/seed.csv')) AS a".to_string(),
            "SELECT decode(file_read('files//.deploys/1/seed.csv')) AS a".into(),
            "SELECT * FROM read_csv('.deploys/1/seed.csv')".into(),
            "SELECT * FROM '.deploys/*/seed.csv'".into(),
            "SELECT * FROM read_csv('.deploys/**')".into(),
            "SELECT * FROM read_csv(['open.csv', '.deploys/1/seed.csv'])".into(),
            format!("SELECT * FROM read_csv('{files}/.deploys/1/seed.csv')"),
            format!("SELECT * FROM read_csv('file://{files}/%2Edeploys/1/seed.csv')"),
            format!("SELECT * FROM read_csv('file://{files}/.dep\tloys/1/seed.csv')"),
        ] {
            let e = reads(Scope::nothing(), sql.clone()).await.expect_err(&sql);
            assert_eq!(crate::codes::of(&e), "42501", "{sql}: {e:#}");
            assert!(reads(Scope::everything(), sql.clone()).await?.contains("secret"), "{sql}");
        }
        // (a name whose letters are another file's: none is there, so nothing is shown)
        assert!(!reads(Scope::nothing(), "SELECT decode(file_read('%2Edeploys/1/seed.csv')) AS a".into()).await?.contains("secret"));
        for who in [Scope::nothing(), Scope::everything()] {
            for pattern in ["**/*.csv", ".*/**/*.csv", "**"] {
                let seen = reads(who.clone(), format!("SELECT * FROM read_csv('{pattern}')")).await;
                match pattern {
                    ".*/**/*.csv" => assert_eq!(crate::codes::of(&seen.expect_err(pattern)), "42P01", "no file but the kept ones"),
                    _ => assert!(seen.as_ref().is_ok_and(|s| s.contains("open") && !s.contains("secret") && !s.contains("old")), "{pattern}: {seen:?}"),
                }
            }
        }
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// The one integer a query answers (`SELECT sum(…) AS …`).
    fn one_int(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> i64 {
        let column = batches[0].column(0);
        column.as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().expect("an integer").value(0)
    }

    /// A client's relative LOCATION is the lake's files, as its relative names are: stored whole, so the shell and
    /// `connect()` read the same file (written as it was where no lake is named, for `for_caller` to read there), and
    /// refused when it leaves them. The program that started the node has its folder made whole.
    #[tokio::test]
    async fn a_clients_relative_location_is_the_lakes_files() {
        let made = |owner: bool, l: &'static str| rooted("s3://b/lake", scope(owner, async move { located(l) }));
        assert_eq!(made(false, "reports/q1.csv").await.unwrap(), "s3://b/lake/files/reports/q1.csv");
        assert_eq!(made(false, "./ev/").await.unwrap(), "s3://b/lake/files/ev/");
        assert_eq!(scope(false, async { located("reports/q1.csv") }).await.unwrap(), "reports/q1.csv");
        assert_eq!(crate::codes::of(&made(false, "../x.csv").await.unwrap_err()), "0A000");
        assert_eq!(made(false, "s3://b/x.csv").await.unwrap(), "s3://b/x.csv");
        assert!(made(true, "reports/q1.csv").await.unwrap().ends_with("/reports/q1.csv"));
        assert!(std::path::Path::new(&made(true, "reports/q1.csv").await.unwrap()).is_absolute());
    }

    /// A client over the network reads a relative name as a page reads it: a file of the lake's own, as `PUT /files/…`
    /// wrote it. The program that started the node reads its own folder, so the same name is not the lake's file for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_relative_name_is_the_lakes_file_for_a_client_and_the_owners_folder_for_its_program() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-relative-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        lake.put("files/orders.csv", b"id,qty\n1,2\n2,5\n".to_vec()).await?;
        for sql in ["SELECT sum(qty) AS q FROM 'orders.csv'", "SELECT sum(qty) AS q FROM './orders.csv'"] {
            assert_eq!(one_int(&run(&lake, false, sql).await?), 7, "{sql}");
        }
        let mine = format!("{}.csv", uuid::Uuid::new_v4());
        lake.put(&format!("files/{mine}"), b"id,qty\n9,9\n".to_vec()).await?;
        let err = run(&lake, true, &format!("SELECT * FROM '{mine}'")).await.unwrap_err();
        assert_eq!(crate::codes::of(&err), "42P01", "the owner reads its own folder, not the lake's files");

        let err = run(&lake, false, "SELECT * FROM read_csv('/etc/hostname')").await.unwrap_err();
        assert_eq!(crate::codes::of(&err), "42501", "a path on the server's disk");
        let err = run(&lake, false, "SELECT * FROM '../x.csv'").await.unwrap_err();
        assert_eq!(crate::codes::of(&err), "0A000", "a name that leaves files/");
        let escaped = format!("{}/files/%2E%2E/x.csv", lake.url);
        let err = run(&lake, false, &format!("SELECT * FROM '{escaped}'")).await.unwrap_err();
        assert_eq!(crate::codes::of(&err), "42501", "an escaped .. in a whole path");

        let err = run(&lake, false, "SELECT * FROM 'missing.csv'").await.unwrap_err();
        let said = crate::codes::words(&err);
        assert_eq!(crate::codes::of(&err), "42P01");
        assert!(said.contains("files/missing.csv") && !said.contains(&lake.url), "{said}");

        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A blob URL is a tab's own file: off the page, a node refuses it by name, as the owner and as a client alike, before any
    /// lake file or secret is looked at (`off_page`). `LOCATION` and `CREATE SECRET … SCOPE` refuse it the same way.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_blob_url_is_refused_by_name_off_the_page() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-blob-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        for owner in [true, false] {
            for sql in ["SELECT * FROM read_csv('blob:https://o/6f1c')", "SELECT * FROM read_csv('blob:nodedata:6f1c')", "SELECT * FROM read_csv('BLOB:https://o/6f1c')"] {
                let err = run(&lake, owner, sql).await.unwrap_err();
                assert_eq!(crate::codes::of(&err), "0A000", "{sql} as owner {owner}");
                assert!(crate::codes::words(&err).contains("a blob: URL is a browser tab's own file: only that tab's page reads it"), "{}", crate::codes::words(&err));
            }
        }
        assert!(scope(true, async { located("blob:https://o/6f1c") }).await.is_err(), "a LOCATION, as the owner");
        assert!(scope(false, async { located("blob:https://o/6f1c") }).await.is_err(), "a LOCATION, as a client");
        for owner in [true, false] {
            let listed = scope(owner, check_urls(&lake, &["blob:https://o/6f1c"], &crate::rights::Scope::everything())).await.unwrap_err();
            assert_eq!(crate::codes::of(&listed), "0A000", "check_urls as owner {owner}: {listed}");
        }
        let scoped = BTreeMap::from([("type".to_string(), "s3".to_string()), ("scope".to_string(), "blob:https://o/".to_string())]);
        assert!(made("s", scoped).is_err(), "a secret's SCOPE is no blob");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A typed read of a plain table listed in this statement takes its files and its columns retyped (as `resolve`
    /// does); a table not listed, or with no files, is left to `resolve`; a name the files lack is refused as it is.
    #[tokio::test]
    async fn a_typed_read_of_a_listed_table_keeps_its_files_and_retypes_its_columns() {
        let plain = Spec { urls: vec!["file:///d/".into()], format: "csv".into(), options: BTreeMap::new() };
        let mut typed = plain.clone();
        typed.options.insert("types".into(), "\"zip\" VARCHAR".into());
        let file = || DataFile { path: "file:///d/a.csv".into(), bytes: 9, rows: 1, ..Default::default() };
        let listed = { let mut entry = TableMeta::with_columns(vec![("zip".into(), "Int64".into()), ("n".into(), "Int64".into())]); entry.files = vec![file()]; entry.ext = Some(plain.clone()); entry };
        assert!(retyped_meta(&typed).await.unwrap().is_none(), "not listed: resolve reads it");
        LISTED.scope(Default::default(), async {
            keep(&crate::ext_names::name(&plain), &listed);
            let m = retyped_meta(&typed).await.unwrap().expect("listed");
            assert_eq!(m.to_columns(), vec![("zip".to_string(), "Utf8".to_string()), ("n".to_string(), "Int64".to_string())]);
            assert_eq!(m.files.iter().map(|f| f.path.as_str()).collect::<Vec<_>>(), ["file:///d/a.csv"]);
            assert_eq!(m.ext.expect("its spec").options["types"], "\"zip\" VARCHAR");
            let mut nope = plain.clone();
            nope.options.insert("types".into(), "\"nope\" VARCHAR".into());
            let err = retyped_meta(&nope).await.err().expect("refused");
            assert!(err.to_string().starts_with("types names nope, which the files don't have"), "{err}");
            keep(&crate::ext_names::name(&plain), &{ let mut entry = listed.clone(); entry.files = vec![]; entry });
            assert!(retyped_meta(&typed).await.unwrap().is_none(), "no files: resolve reads it");
        })
        .await;
    }

    /// No secret means anonymous, never the machine's identity (T2): a secret without keys signs nothing, and an Azure one
    /// with only an account, or a client's id without its secret, signs nothing either (its builder would sign with the
    /// machine's managed identity). A connection with no secret reads as one without keys (`connect::bucket`).
    #[tokio::test]
    async fn a_secret_without_keys_signs_nothing() -> Result<()> {
        use object_store::ObjectStoreExt as _;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let heard = Arc::new(Mutex::new(Vec::<String>::new()));
        let ears = heard.clone();
        let server = tokio::spawn(async move {
            while let Ok((mut c, _)) = listener.accept().await {
                let mut got = Vec::new();
                while !got.windows(4).any(|w| w == b"\r\n\r\n") {
                    let mut buf = [0; 4096];
                    match c.read(&mut buf).await {
                        Ok(n) if n > 0 => got.extend_from_slice(&buf[..n]),
                        _ => break,
                    }
                }
                ears.lock().unwrap().push(String::from_utf8_lossy(&got).to_lowercase());
                let _ = c.write_all(b"HTTP/1.1 201 Created\r\nETag: \"e\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
            }
        });
        let p = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> { pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect() };
        let e = endpoint.as_str();
        let put = |url: &str, secret: BTreeMap<String, String>| {
            let store = build(&url::Url::parse(url).unwrap(), Some(&secret), For::Files);
            async move { store?.put(&object_store::path::Path::from("o"), b"x".to_vec().into()).await.map_err(anyhow::Error::from) }
        };
        let _ = put("s3://b", p(&[("endpoint", e)])).await;
        let _ = put("az://c", p(&[("account_name", "acct"), ("endpoint", e)])).await;
        let _ = put("az://c", p(&[("account_name", "acct"), ("tenant_id", "t"), ("client_id", "i"), ("endpoint", e)])).await;
        put("s3://b", p(&[("key_id", "k"), ("secret", "s"), ("endpoint", e)])).await?;
        server.abort();
        let said = heard.lock().unwrap().clone();
        assert_eq!(said.len(), 4, "one request each: {said:?}");
        for s in &said[..3] {
            assert!(s.starts_with("put ") && !s.contains("authorization:"), "anonymous: {s}");
        }
        assert!(said[3].contains("authorization:"), "keys sign: {}", said[3]);
        Ok(())
    }

    /// A database made by CLONE never holds the server's own cloud identity (T3): its maker is its superuser there, yet a
    /// secret made in it with PROVIDER credential_chain, lasting or temporary, is refused; one with its own keys is made,
    /// and a database that isn't a clone makes either.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_clone_never_lends_the_servers_identity() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-clone-chain-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let s3 = |scope: &str, extra: &[(&str, &str)]| -> BTreeMap<String, String> {
            [("type", "s3"), ("scope", scope)].iter().chain(extra).map(|(k, v)| (k.to_string(), v.to_string())).collect()
        };
        let node = crate::auth::Principal::node();
        create(&lake, "chain", s3("s3://partner", &[("provider", "credential_chain")]), false, false).await?;
        temporary(&lake, "t", s3("s3://partner", &[("provider", "credential_chain")]), &node).await?;
        assert!(!crate::branch::is_clone(&lake).await?);
        lake.cat.commit(vec![(crate::branch::BASES.to_string(), json(&crate::branch::Bases::default()))], &[]).await?; // (now a clone)
        for case in ["credential_chain", "CREDENTIAL_CHAIN"] {
            let e = create(&lake, "k", s3("s3://other", &[("provider", case)]), false, false).await.expect_err("refused in a clone");
            assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
            assert!(e.to_string().contains("a database made by CLONE never holds"), "{e:#}");
            let Err(e) = temporary(&lake, "t", s3("s3://other", &[("provider", case)]), &node).await else { panic!("a temporary one too, even an admin's") };
            assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
        }
        create(&lake, "own", s3("s3://own", &[("key_id", "k"), ("secret", "s")]), false, false).await?; // (its own keys)
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A database made by CLONE never points the server's own cloud identity at a bucket (T3, 12-08 audit H4): BACKUP,
    /// RESTORE and SET LOCATION's place (`reach_place`), and ATTACH's and CREATE DATABASE … LOCATION's (`branch::door`),
    /// need a secret with its own keys whose SCOPE covers it there; a database that isn't a clone reaches one with the
    /// environment's, as before. Beside the database, where CREATE DATABASE puts one, needs none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_clone_names_no_bucket_its_secrets_dont_reach() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-clone-place-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let everything = crate::rights::Scope::everything();
        reach_place(&lake, "s3://partner/backups/b1", &everything).await?; // (not a clone: the environment's, as before)
        lake.cat.commit(vec![(crate::branch::BASES.to_string(), json(&crate::branch::Bases::default()))], &[]).await?; // (now a clone)
        let e = reach_place(&lake, "s3://partner/backups/b1", &everything).await.expect_err("a bucket no secret reaches");
        assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
        assert!(format!("{e:#}").contains("never uses this server's own cloud identity"), "{e:#}");
        let mut attach = crate::ddl::Ddl::Attach { name: "p".into(), dir: "s3://partner/lake".into(), read_only: true, endpoint: None };
        let e = crate::branch::door(&lake, &mut attach, &crate::auth::Principal::node()).await.expect_err("ATTACH too");
        assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
        let s3: BTreeMap<String, String> = [("type", "s3"), ("scope", "s3://own"), ("key_id", "k"), ("secret", "s")].iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        create(&lake, "own", s3, false, false).await?; // (its own keys)
        reach_place(&lake, "s3://own/backups/b1", &everything).await?;
        assert!(beside_here("s3://srv/dbs/clone", "s3://srv/dbs/new") && beside_here("s3://srv/dbs/clone", "s3://srv/dbs/new/"));
        assert!(!beside_here("s3://srv/dbs/clone", "s3://srv/other/new") && !beside_here("s3://srv/dbs/clone", "s3://srv/dbs/new/deeper"));
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
